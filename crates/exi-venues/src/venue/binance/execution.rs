use super::{BinanceEndpoint, BinanceHttpMethod, BinanceRestScope};
use crate::venue::execution_seam::transfer_client_id;
use crate::venue::execution_seam::unsupported_order_type;
use crate::venue::historical::time_page_size;
use crate::venue::{format_venue_decimal, VenueDecimalError};
use crate::RestWorkClass;
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use std::fmt;
use thiserror::Error;

const BINANCE_PAGE_LIMIT: u32 = 1_000;

/// The largest `size` the universal-transfer history serves.
pub const TRANSFER_HISTORY_PAGE_SIZE: u32 = 100;

/// Binance's universal-transfer types between the two declared wallets, with
/// their source and destination.
pub const TRANSFER_TYPES: [(&str, v1::WalletKind, v1::WalletKind); 2] = [
    (
        "MAIN_UMFUTURE",
        v1::WalletKind::Spot,
        v1::WalletKind::Futures,
    ),
    (
        "UMFUTURE_MAIN",
        v1::WalletKind::Futures,
        v1::WalletKind::Spot,
    ),
];

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum BinanceExecutionCodecError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error("Binance execution request names another venue")]
    WrongVenue,
    #[error("Binance does not support this wallet/market operation: {0}")]
    Unsupported(&'static str),
    #[error("Binance request is missing a field validated as required: {0}")]
    MissingField(&'static str),
    #[error("Binance timestamps must be nonnegative integral milliseconds")]
    InvalidTimestamp,
}

#[derive(Clone, PartialEq, Eq)]
pub struct BinanceRestCall {
    endpoint: BinanceEndpoint,
    method: BinanceHttpMethod,
    parameters: Vec<(String, String)>,
    work_class: RestWorkClass,
}

impl fmt::Debug for BinanceRestCall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BinanceRestCall")
            .field("endpoint", &self.endpoint)
            .field("method", &self.method)
            .field(
                "parameter_names",
                &self
                    .parameters
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
            )
            .field("work_class", &self.work_class)
            .finish()
    }
}

impl BinanceRestCall {
    pub fn new(
        endpoint: BinanceEndpoint,
        method: BinanceHttpMethod,
        parameters: Vec<(String, String)>,
        work_class: RestWorkClass,
    ) -> Self {
        Self {
            endpoint,
            method,
            parameters,
            work_class,
        }
    }

    #[must_use]
    pub const fn endpoint(&self) -> BinanceEndpoint {
        self.endpoint
    }

    #[must_use]
    pub const fn method(&self) -> BinanceHttpMethod {
        self.method
    }

    #[must_use]
    pub fn parameters(&self) -> &[(String, String)] {
        &self.parameters
    }

    #[must_use]
    pub const fn work_class(&self) -> RestWorkClass {
        self.work_class
    }

    #[must_use]
    pub const fn scope(&self) -> BinanceRestScope {
        self.endpoint.scope()
    }

    /// True when this call places a new order, which Binance counts against the
    /// account's order-count budget. Cancels (DELETE) and queries (GET) do not
    /// increment the count. Cancel-replace submits a new order too.
    #[must_use]
    pub const fn consumes_order_count(&self) -> bool {
        matches!(self.method, BinanceHttpMethod::Post)
            && matches!(
                self.endpoint,
                BinanceEndpoint::SpotOrder
                    | BinanceEndpoint::SpotCancelReplace
                    | BinanceEndpoint::FuturesOrder
                    | BinanceEndpoint::FuturesBatchOrders
                    | BinanceEndpoint::FuturesAlgoOrder
                    | BinanceEndpoint::SpotOrderListOco
                    | BinanceEndpoint::SpotOrderListOto
                    | BinanceEndpoint::SpotOrderListOtoco
            )
    }

    /// Binance's published weight of this call against its API's IP limit.
    #[must_use]
    pub fn request_weight(&self) -> u32 {
        self.endpoint.request_weight(self.method, &self.parameters)
    }
}

pub struct BinanceExecutionCodec;

impl BinanceExecutionCodec {
    /// The key's own restrictions, as Binance states them.
    #[must_use]
    pub fn api_restrictions() -> BinanceRestCall {
        read_call(BinanceEndpoint::ApiRestrictions, Vec::new())
    }

    /// The spot account read, for the `uid` of the account the key belongs to.
    #[must_use]
    pub fn account_identity() -> BinanceRestCall {
        read_call(
            BinanceEndpoint::SpotAccount,
            vec![("omitZeroBalances".to_owned(), "true".to_owned())],
        )
    }

    pub fn place_order(
        request: &v1::PlaceOrderRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("instrument"))?;
        require_binance_scope(scope)?;
        require_binance_instrument(instrument)?;
        let family = account_family(scope)?;
        require_family_instrument(family, instrument)?;
        let endpoint = family.order_endpoint();
        let side = order_side(request.side)?;
        let order_type = v1::OrderType::try_from(request.order_type)
            .map_err(|_| BinanceExecutionCodecError::Unsupported("unknown order type"))?;
        // The venue serves one margin mode for the account, so a stated
        // choice is a mode this adapter cannot honour.
        if request.margin_mode != v1::MarginMode::Unspecified as i32 {
            return Err(BinanceExecutionCodecError::Unsupported(
                "explicit margin mode",
            ));
        }
        let mut parameters = vec![
            ("symbol".to_owned(), instrument.venue_symbol.clone()),
            ("side".to_owned(), side.to_owned()),
        ];
        match order_type {
            v1::OrderType::Limit => {
                let constraint =
                    v1::OrderExecutionConstraint::try_from(request.execution_constraint.ok_or(
                        BinanceExecutionCodecError::MissingField("execution_constraint"),
                    )?)
                    .map_err(|_| {
                        BinanceExecutionCodecError::Unsupported("unknown execution constraint")
                    })?;
                if family == AccountFamily::Spot
                    && constraint == v1::OrderExecutionConstraint::PostOnly
                {
                    parameters.push(("type".to_owned(), "LIMIT_MAKER".to_owned()));
                } else {
                    parameters.push(("type".to_owned(), "LIMIT".to_owned()));
                    parameters.push((
                        "timeInForce".to_owned(),
                        time_in_force(constraint, family)?.to_owned(),
                    ));
                }
                parameters.push(("quantity".to_owned(), base_quantity(request.size.as_ref())?));
                parameters.push((
                    "price".to_owned(),
                    format_venue_decimal(
                        request
                            .price
                            .as_ref()
                            .ok_or(BinanceExecutionCodecError::MissingField("price"))?,
                    )?,
                ));
            }
            v1::OrderType::Market => {
                parameters.push(("type".to_owned(), "MARKET".to_owned()));
                let (name, value) = market_size(request.size.as_ref())?;
                parameters.push((name.to_owned(), value));
            }
            unsupported @ (v1::OrderType::OptimalLimitIoc | v1::OrderType::Unspecified) => {
                return Err(BinanceExecutionCodecError::Unsupported(
                    unsupported_order_type(unsupported),
                ));
            }
        }
        parameters.push((
            "newClientOrderId".to_owned(),
            request.client_order_id.clone(),
        ));
        if family == AccountFamily::Spot {
            parameters.push(("newOrderRespType".to_owned(), "RESULT".to_owned()));
        }
        if request.reduce_only {
            parameters.push(("reduceOnly".to_owned(), "true".to_owned()));
        }
        let position_side = v1::PositionSide::try_from(request.position_side)
            .map_err(|_| BinanceExecutionCodecError::Unsupported("unknown position side"))?;
        match position_side {
            v1::PositionSide::Long => {
                parameters.push(("positionSide".to_owned(), "LONG".to_owned()));
            }
            v1::PositionSide::Short => {
                parameters.push(("positionSide".to_owned(), "SHORT".to_owned()));
            }
            v1::PositionSide::OneWay => {}
            v1::PositionSide::Unspecified => {
                return Err(BinanceExecutionCodecError::Unsupported(
                    "unspecified position side",
                ));
            }
        }
        Ok(call(
            endpoint,
            BinanceHttpMethod::Post,
            parameters,
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    pub fn cancel_order(
        request: &v1::CancelOrderRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_contract()?;
        let order = request
            .order
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("order"))?;
        let scope = order
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        let instrument = order
            .instrument
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("instrument"))?;
        require_binance_scope(scope)?;
        require_binance_instrument(instrument)?;
        let family = account_family(scope)?;
        require_family_instrument(family, instrument)?;
        let mut parameters = vec![("symbol".to_owned(), instrument.venue_symbol.clone())];
        push_order_selector(&mut parameters, order)?;
        Ok(call(
            family.order_endpoint(),
            BinanceHttpMethod::Delete,
            parameters,
            RestWorkClass::CancelRiskReduction,
        ))
    }

    pub fn cancel_all_orders(
        request: &v1::CancelAllOrdersRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("instrument"))?;
        require_binance_scope(scope)?;
        require_binance_instrument(instrument)?;
        let family = account_family(scope)?;
        require_family_instrument(family, instrument)?;
        let endpoint = match family {
            AccountFamily::Spot => BinanceEndpoint::SpotOpenOrders,
            AccountFamily::Futures => BinanceEndpoint::FuturesCancelAllOrders,
        };
        Ok(call(
            endpoint,
            BinanceHttpMethod::Delete,
            vec![("symbol".to_owned(), instrument.venue_symbol.clone())],
            RestWorkClass::CancelRiskReduction,
        ))
    }

    pub fn cancel_replace_order(
        request: &v1::CancelReplaceOrderRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_contract()?;
        let order = request
            .canceled_order
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("canceled_order"))?;
        let scope = order
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        let instrument = order
            .instrument
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("instrument"))?;
        require_binance_scope(scope)?;
        require_binance_instrument(instrument)?;
        if account_family(scope)? != AccountFamily::Spot {
            return Err(BinanceExecutionCodecError::Unsupported(
                "atomic cancel-replace is Binance spot-only",
            ));
        }
        let canceled_client_id = match order.order_id.as_ref() {
            Some(v1::order_selector::OrderId::ClientOrderId(value)) => value.clone(),
            Some(v1::order_selector::OrderId::ExchangeOrderId(_)) => {
                return Err(BinanceExecutionCodecError::Unsupported(
                    "Binance cancel-replace requires the original client order ID",
                ));
            }
            None => return Err(BinanceExecutionCodecError::MissingField("order_id")),
        };
        Ok(call(
            BinanceEndpoint::SpotCancelReplace,
            BinanceHttpMethod::Post,
            vec![
                ("symbol".to_owned(), instrument.venue_symbol.clone()),
                (
                    "side".to_owned(),
                    order_side(request.replacement_side)?.to_owned(),
                ),
                ("type".to_owned(), "LIMIT_MAKER".to_owned()),
                (
                    "quantity".to_owned(),
                    base_quantity(request.replacement_size.as_ref())?,
                ),
                (
                    "price".to_owned(),
                    format_venue_decimal(request.replacement_price.as_ref().ok_or(
                        BinanceExecutionCodecError::MissingField("replacement_price"),
                    )?)?,
                ),
                ("cancelOrigClientOrderId".to_owned(), canceled_client_id),
                (
                    "newClientOrderId".to_owned(),
                    request.replacement_client_order_id.clone(),
                ),
                ("cancelReplaceMode".to_owned(), "STOP_ON_FAILURE".to_owned()),
                ("newOrderRespType".to_owned(), "RESULT".to_owned()),
            ],
            RestWorkClass::CancelRiskReduction,
        ))
    }

    pub fn get_order(
        request: &v1::GetOrderRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_venue_read()?;
        let order = request
            .order
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("order"))?;
        let scope = order
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        let instrument = order
            .instrument
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("instrument"))?;
        require_binance_scope(scope)?;
        require_binance_instrument(instrument)?;
        let family = account_family(scope)?;
        require_family_instrument(family, instrument)?;
        let mut parameters = vec![("symbol".to_owned(), instrument.venue_symbol.clone())];
        push_order_selector(&mut parameters, order)?;
        Ok(call(
            family.order_endpoint(),
            BinanceHttpMethod::Get,
            parameters,
            RestWorkClass::Reconciliation,
        ))
    }

    pub fn get_open_orders(
        request: &v1::GetOpenOrdersRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        require_binance_scope(scope)?;
        let family = account_family(scope)?;
        let endpoint = family.open_orders_endpoint();
        let parameters = if let Some(instrument) = &request.instrument {
            require_binance_instrument(instrument)?;
            require_family_instrument(family, instrument)?;
            vec![("symbol".to_owned(), instrument.venue_symbol.clone())]
        } else {
            Vec::new()
        };
        Ok(call(
            endpoint,
            BinanceHttpMethod::Get,
            parameters,
            RestWorkClass::Reconciliation,
        ))
    }

    pub fn get_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        require_binance_scope(scope)?;
        Ok(read_call(
            account_family(scope)?.account_endpoint(),
            Vec::new(),
        ))
    }

    pub fn get_balances(
        request: &v1::GetBalancesRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        require_binance_scope(scope)?;
        Ok(read_call(
            account_family(scope)?.account_endpoint(),
            Vec::new(),
        ))
    }

    pub fn get_positions(
        request: &v1::GetPositionsRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        require_binance_scope(scope)?;
        let endpoint = match account_family(scope)? {
            AccountFamily::Futures => BinanceEndpoint::FuturesPositionRisk,
            AccountFamily::Spot => {
                return Err(BinanceExecutionCodecError::Unsupported(
                    "spot wallets do not expose futures positions",
                ));
            }
        };
        let parameters = if let Some(instrument) = &request.instrument {
            require_binance_instrument(instrument)?;
            vec![("symbol".to_owned(), instrument.venue_symbol.clone())]
        } else {
            Vec::new()
        };
        Ok(read_call(endpoint, parameters))
    }

    pub fn get_fills(
        request: &v1::GetFillsRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("instrument"))?;
        require_binance_scope(scope)?;
        require_binance_instrument(instrument)?;
        let family = account_family(scope)?;
        require_family_instrument(family, instrument)?;
        if request.client_order_id.is_some() && request.exchange_order_id.is_none() {
            return Err(BinanceExecutionCodecError::Unsupported(
                "Binance fill history cannot filter by client order ID",
            ));
        }
        let mut parameters = vec![
            ("symbol".to_owned(), instrument.venue_symbol.clone()),
            ("limit".to_owned(), request.limit.to_string()),
        ];
        if let Some(order_id) = &request.exchange_order_id {
            parameters.push(("orderId".to_owned(), order_id.clone()));
        }
        if let Some(end) = &request.end_time_exclusive {
            parameters.push((
                "endTime".to_owned(),
                timestamp_milliseconds(end)?.to_string(),
            ));
        }
        if let Some(start_time) = &request.start_time {
            parameters.push((
                "startTime".to_owned(),
                timestamp_milliseconds(start_time)?.to_string(),
            ));
        }
        let endpoint = match family {
            AccountFamily::Spot => BinanceEndpoint::SpotFills,
            AccountFamily::Futures => BinanceEndpoint::FuturesFills,
        };
        Ok(read_call(endpoint, parameters))
    }

    pub fn get_funding_income_page(
        request: &v1::GetFundingIncomeRequest,
        page_start_ms: i64,
        income_type: &str,
        boundary_count: usize,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("instrument"))?;
        require_binance_scope(scope)?;
        require_binance_instrument(instrument)?;
        if account_family(scope)? != AccountFamily::Futures {
            return Err(BinanceExecutionCodecError::Unsupported(
                "Binance funding-income history uses the standard futures wallet",
            ));
        }
        let requested_start = timestamp_milliseconds(
            request
                .start_time
                .as_ref()
                .ok_or(BinanceExecutionCodecError::MissingField("start_time"))?,
        )?;
        let end = timestamp_milliseconds(request.end_time_inclusive.as_ref().ok_or(
            BinanceExecutionCodecError::MissingField("end_time_inclusive"),
        )?)?;
        if page_start_ms < requested_start || page_start_ms > end {
            return Err(BinanceExecutionCodecError::InvalidTimestamp);
        }
        Ok(read_call(
            BinanceEndpoint::FuturesFundingIncome,
            vec![
                ("symbol".to_owned(), instrument.venue_symbol.clone()),
                ("incomeType".to_owned(), income_type.to_owned()),
                ("startTime".to_owned(), page_start_ms.to_string()),
                ("endTime".to_owned(), end.to_string()),
                (
                    "limit".to_owned(),
                    time_page_size(BINANCE_PAGE_LIMIT, boundary_count, BINANCE_PAGE_LIMIT)
                        .to_string(),
                ),
            ],
        ))
    }

    pub fn get_fee_rates(
        request: &v1::GetFeeRatesRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("instrument"))?;
        require_binance_scope(scope)?;
        require_binance_instrument(instrument)?;
        let family = account_family(scope)?;
        require_family_instrument(family, instrument)?;
        let endpoint = match family {
            AccountFamily::Spot => BinanceEndpoint::SpotTradeFee,
            AccountFamily::Futures => BinanceEndpoint::FuturesCommissionRate,
        };
        Ok(read_call(
            endpoint,
            vec![("symbol".to_owned(), instrument.venue_symbol.clone())],
        ))
    }

    pub fn get_leverage_brackets(
        request: &v1::GetLeverageBracketsRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("instrument"))?;
        require_binance_scope(scope)?;
        require_binance_instrument(instrument)?;
        require_family_instrument(account_family(scope)?, instrument)?;
        Ok(read_call(
            BinanceEndpoint::FuturesLeverageBracket,
            vec![("symbol".to_owned(), instrument.venue_symbol.clone())],
        ))
    }

    /// USD-M `exchangeInfo`, which states each symbol's liquidation fee rate.
    #[must_use]
    pub fn futures_exchange_info() -> BinanceRestCall {
        read_call(BinanceEndpoint::FuturesExchangeInfo, Vec::new())
    }

    pub fn transfer(
        request: &v1::TransferRequest,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        let transfer_type = transfer_type(request)?;
        let amount = format_venue_decimal(
            request
                .amount
                .as_ref()
                .ok_or(BinanceExecutionCodecError::MissingField("amount"))?,
        )?;
        Ok(call(
            BinanceEndpoint::UniversalTransfer,
            BinanceHttpMethod::Post,
            vec![
                ("type".to_owned(), transfer_type.to_owned()),
                ("asset".to_owned(), request.asset.clone()),
                ("amount".to_owned(), amount),
                (
                    "clientTranId".to_owned(),
                    transfer_client_id(
                        &request
                            .mutation
                            .as_ref()
                            .ok_or(BinanceExecutionCodecError::MissingField("mutation"))?
                            .command_id,
                    ),
                ),
            ],
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    /// One page of the universal-transfer history for one transfer type.
    /// Binance lists transfers by type and page; it has no read by id.
    pub fn get_transfer_page(
        request: &v1::GetTransferRequest,
        transfer_type: &'static str,
        page: u32,
    ) -> Result<BinanceRestCall, BinanceExecutionCodecError> {
        request.validate_contract()?;
        require_binance_account(
            request
                .account
                .as_ref()
                .ok_or(BinanceExecutionCodecError::MissingField("account"))?,
        )?;
        Ok(read_call(
            BinanceEndpoint::UniversalTransfer,
            vec![
                ("type".to_owned(), transfer_type.to_owned()),
                ("current".to_owned(), page.to_string()),
                ("size".to_owned(), TRANSFER_HISTORY_PAGE_SIZE.to_string()),
            ],
        ))
    }

    pub fn get_external_transfers(
        request: &v1::GetExternalTransfersRequest,
    ) -> Result<Vec<BinanceRestCall>, BinanceExecutionCodecError> {
        request.validate_contract()?;
        require_binance_account(
            request
                .account
                .as_ref()
                .ok_or(BinanceExecutionCodecError::MissingField("account"))?,
        )?;
        let kinds = match request.kind {
            Some(value) => vec![v1::ExternalTransferKind::try_from(value).map_err(|_| {
                BinanceExecutionCodecError::Unsupported("unknown external transfer kind")
            })?],
            None => vec![
                v1::ExternalTransferKind::Deposit,
                v1::ExternalTransferKind::Withdrawal,
            ],
        };
        kinds
            .into_iter()
            .map(|kind| {
                let endpoint = match kind {
                    v1::ExternalTransferKind::Deposit => BinanceEndpoint::DepositHistory,
                    v1::ExternalTransferKind::Withdrawal => BinanceEndpoint::WithdrawalHistory,
                    v1::ExternalTransferKind::Unspecified => {
                        return Err(BinanceExecutionCodecError::Unsupported(
                            "unspecified external transfer kind",
                        ));
                    }
                };
                Ok(read_call(
                    endpoint,
                    vec![("limit".to_owned(), request.limit.to_string())],
                ))
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AccountFamily {
    Spot,
    Futures,
}

impl AccountFamily {
    const fn order_endpoint(self) -> BinanceEndpoint {
        match self {
            Self::Spot => BinanceEndpoint::SpotOrder,
            Self::Futures => BinanceEndpoint::FuturesOrder,
        }
    }

    const fn open_orders_endpoint(self) -> BinanceEndpoint {
        match self {
            Self::Spot => BinanceEndpoint::SpotOpenOrders,
            Self::Futures => BinanceEndpoint::FuturesOpenOrders,
        }
    }

    const fn account_endpoint(self) -> BinanceEndpoint {
        match self {
            Self::Spot => BinanceEndpoint::SpotAccount,
            Self::Futures => BinanceEndpoint::FuturesAccount,
        }
    }
}

fn call(
    endpoint: BinanceEndpoint,
    method: BinanceHttpMethod,
    parameters: Vec<(String, String)>,
    work_class: RestWorkClass,
) -> BinanceRestCall {
    BinanceRestCall::new(endpoint, method, parameters, work_class)
}

fn read_call(endpoint: BinanceEndpoint, parameters: Vec<(String, String)>) -> BinanceRestCall {
    call(
        endpoint,
        BinanceHttpMethod::Get,
        parameters,
        RestWorkClass::Reconciliation,
    )
}

fn require_binance_account(
    account: &v1::AccountIdentity,
) -> Result<(), BinanceExecutionCodecError> {
    account.validate_contract()?;
    if account.venue != v1::ExiVenue::Binance as i32 {
        return Err(BinanceExecutionCodecError::WrongVenue);
    }
    Ok(())
}

fn require_binance_scope(
    scope: &v1::ExecutionAccountScope,
) -> Result<(), BinanceExecutionCodecError> {
    scope.validate_contract()?;
    require_binance_account(
        scope
            .account
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("scope.account"))?,
    )
}

fn require_binance_instrument(
    instrument: &v1::InstrumentIdentity,
) -> Result<(), BinanceExecutionCodecError> {
    instrument.validate_contract()?;
    if instrument.venue != v1::ExiVenue::Binance as i32 {
        return Err(BinanceExecutionCodecError::WrongVenue);
    }
    Ok(())
}

fn require_family_instrument(
    family: AccountFamily,
    instrument: &v1::InstrumentIdentity,
) -> Result<(), BinanceExecutionCodecError> {
    let market = v1::MarketType::try_from(instrument.market_type)
        .map_err(|_| BinanceExecutionCodecError::Unsupported("unknown market type"))?;
    let compatible = match family {
        AccountFamily::Spot => market == v1::MarketType::Spot,
        AccountFamily::Futures => market == v1::MarketType::Futures,
    };
    compatible
        .then_some(())
        .ok_or(BinanceExecutionCodecError::Unsupported(
            "Binance account family does not expose this instrument market",
        ))
}

fn account_family(
    scope: &v1::ExecutionAccountScope,
) -> Result<AccountFamily, BinanceExecutionCodecError> {
    match declared_wallet(scope.wallet)? {
        v1::WalletKind::Spot => Ok(AccountFamily::Spot),
        _ => Ok(AccountFamily::Futures),
    }
}

/// Binance's two declared wallets.
fn declared_wallet(value: i32) -> Result<v1::WalletKind, BinanceExecutionCodecError> {
    match wallet(value)? {
        wallet @ (v1::WalletKind::Spot | v1::WalletKind::Futures) => Ok(wallet),
        _ => Err(BinanceExecutionCodecError::Unsupported(
            "Binance serves the spot and futures wallets only",
        )),
    }
}

fn transfer_type(
    request: &v1::TransferRequest,
) -> Result<&'static str, BinanceExecutionCodecError> {
    request.validate_contract()?;
    require_binance_account(
        request
            .account
            .as_ref()
            .ok_or(BinanceExecutionCodecError::MissingField("account"))?,
    )?;
    let source = declared_wallet(request.source_wallet)?;
    let destination = declared_wallet(request.destination_wallet)?;
    TRANSFER_TYPES
        .iter()
        .find(|(_, from, to)| *from == source && *to == destination)
        .map(|(transfer_type, _, _)| *transfer_type)
        .ok_or(BinanceExecutionCodecError::Unsupported(
            "Binance wallet transfer pair",
        ))
}

fn wallet(value: i32) -> Result<v1::WalletKind, BinanceExecutionCodecError> {
    v1::WalletKind::try_from(value)
        .map_err(|_| BinanceExecutionCodecError::Unsupported("unknown wallet kind"))
}

fn order_side(value: i32) -> Result<&'static str, BinanceExecutionCodecError> {
    match v1::OrderSide::try_from(value)
        .map_err(|_| BinanceExecutionCodecError::Unsupported("unknown order side"))?
    {
        v1::OrderSide::Buy => Ok("BUY"),
        v1::OrderSide::Sell => Ok("SELL"),
        v1::OrderSide::Unspecified => Err(BinanceExecutionCodecError::Unsupported(
            "unspecified order side",
        )),
    }
}

fn time_in_force(
    value: v1::OrderExecutionConstraint,
    family: AccountFamily,
) -> Result<&'static str, BinanceExecutionCodecError> {
    match value {
        v1::OrderExecutionConstraint::Gtc => Ok("GTC"),
        v1::OrderExecutionConstraint::Ioc => Ok("IOC"),
        v1::OrderExecutionConstraint::Fok => Ok("FOK"),
        v1::OrderExecutionConstraint::PostOnly if family == AccountFamily::Futures => Ok("GTX"),
        v1::OrderExecutionConstraint::PostOnly => Err(BinanceExecutionCodecError::Unsupported(
            "post-only constraint must use LIMIT_MAKER on spot",
        )),
        v1::OrderExecutionConstraint::Rpi | v1::OrderExecutionConstraint::Gtd => {
            Err(BinanceExecutionCodecError::Unsupported(
                "execution constraint is not supported for order placement",
            ))
        }
        v1::OrderExecutionConstraint::Unspecified => Err(BinanceExecutionCodecError::Unsupported(
            "unspecified execution constraint",
        )),
    }
}

fn base_quantity(size: Option<&v1::OrderSize>) -> Result<String, BinanceExecutionCodecError> {
    match size
        .and_then(|size| size.size.as_ref())
        .ok_or(BinanceExecutionCodecError::MissingField("size"))?
    {
        v1::order_size::Size::BaseQuantity(value) => Ok(format_venue_decimal(value)?),
        v1::order_size::Size::QuoteQuantity(_) => Err(BinanceExecutionCodecError::Unsupported(
            "base quantity is required",
        )),
    }
}

fn market_size(
    size: Option<&v1::OrderSize>,
) -> Result<(&'static str, String), BinanceExecutionCodecError> {
    match size
        .and_then(|size| size.size.as_ref())
        .ok_or(BinanceExecutionCodecError::MissingField("size"))?
    {
        v1::order_size::Size::BaseQuantity(value) => Ok(("quantity", format_venue_decimal(value)?)),
        v1::order_size::Size::QuoteQuantity(value) => {
            Ok(("quoteOrderQty", format_venue_decimal(value)?))
        }
    }
}

fn push_order_selector(
    parameters: &mut Vec<(String, String)>,
    order: &v1::OrderSelector,
) -> Result<(), BinanceExecutionCodecError> {
    match order
        .order_id
        .as_ref()
        .ok_or(BinanceExecutionCodecError::MissingField("order_id"))?
    {
        v1::order_selector::OrderId::ClientOrderId(value) => {
            parameters.push(("origClientOrderId".to_owned(), value.clone()));
        }
        v1::order_selector::OrderId::ExchangeOrderId(value) => {
            parameters.push(("orderId".to_owned(), value.clone()));
        }
    }
    Ok(())
}

fn timestamp_milliseconds(timestamp: &v1::Timestamp) -> Result<i64, BinanceExecutionCodecError> {
    timestamp.validate_contract()?;
    if timestamp.epoch_value < 0 {
        return Err(BinanceExecutionCodecError::InvalidTimestamp);
    }
    let unit = v1::TimeUnit::try_from(timestamp.unit)
        .map_err(|_| BinanceExecutionCodecError::InvalidTimestamp)?;
    match unit {
        v1::TimeUnit::Nanoseconds => (timestamp.epoch_value % 1_000_000 == 0)
            .then_some(timestamp.epoch_value / 1_000_000)
            .ok_or(BinanceExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Microseconds => (timestamp.epoch_value % 1_000 == 0)
            .then_some(timestamp.epoch_value / 1_000)
            .ok_or(BinanceExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Milliseconds => Ok(timestamp.epoch_value),
        v1::TimeUnit::Seconds => timestamp
            .epoch_value
            .checked_mul(1_000)
            .ok_or(BinanceExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Unspecified => Err(BinanceExecutionCodecError::InvalidTimestamp),
    }
}
