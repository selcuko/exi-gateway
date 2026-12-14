use super::catalog::{catalog_lookup, OkxCatalogError, OkxInstrument};
pub(super) use crate::venue::execution_seam::transfer_client_id;
use crate::venue::execution_seam::unsupported_order_type;
use crate::venue::{
    compare_venue_decimals, format_venue_decimal, is_decimal_grid_aligned, CatalogNotRead,
    VenueDecimalError,
};
use crate::RestWorkClass;
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use serde_json::Value;
use std::cmp::Ordering;
use std::fmt;
use thiserror::Error;

const OKX_PAGE_LIMIT: u32 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OkxHttpMethod {
    Get,
    Post,
}

impl OkxHttpMethod {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum OkxEndpoint {
    ServerTime,
    Instruments,
    AccountConfig,
    AccountBalance,
    AssetBalances,
    Positions,
    Order,
    CancelOrder,
    OrdersPending,
    FillsHistory,
    BillsArchive,
    TradeFee,
    LeverageInfo,
    AssetTransfer,
    TransferState,
    DepositHistory,
    WithdrawalHistory,
    SetAccountLevel,
    SetPositionMode,
    SetLeverage,
    AmendOrder,
    BatchOrders,
    CancelBatchOrders,
    AmendBatchOrders,
    OrderAlgo,
    AmendAlgos,
    CancelAlgos,
    OrdersAlgoPending,
    OrdersAlgoHistory,
    OrdersHistoryArchive,
    PositionsHistory,
    AssetBillsHistory,
    MaxWithdrawal,
    SubAccounts,
}

impl OkxEndpoint {
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::ServerTime => "/api/v5/public/time",
            Self::Instruments => "/api/v5/public/instruments",
            Self::AccountConfig => "/api/v5/account/config",
            Self::AccountBalance => "/api/v5/account/balance",
            Self::AssetBalances => "/api/v5/asset/balances",
            Self::Positions => "/api/v5/account/positions",
            Self::Order => "/api/v5/trade/order",
            Self::CancelOrder => "/api/v5/trade/cancel-order",
            Self::OrdersPending => "/api/v5/trade/orders-pending",
            Self::FillsHistory => "/api/v5/trade/fills-history",
            Self::BillsArchive => "/api/v5/account/bills-archive",
            Self::TradeFee => "/api/v5/account/trade-fee",
            Self::LeverageInfo => "/api/v5/account/leverage-info",
            Self::AssetTransfer => "/api/v5/asset/transfer",
            Self::TransferState => "/api/v5/asset/transfer-state",
            Self::DepositHistory => "/api/v5/asset/deposit-history",
            Self::WithdrawalHistory => "/api/v5/asset/withdrawal-history",
            Self::SetAccountLevel => "/api/v5/account/set-account-level",
            Self::SetPositionMode => "/api/v5/account/set-position-mode",
            Self::SetLeverage => "/api/v5/account/set-leverage",
            Self::AmendOrder => "/api/v5/trade/amend-order",
            Self::BatchOrders => "/api/v5/trade/batch-orders",
            Self::CancelBatchOrders => "/api/v5/trade/cancel-batch-orders",
            Self::AmendBatchOrders => "/api/v5/trade/amend-batch-orders",
            Self::OrderAlgo => "/api/v5/trade/order-algo",
            Self::AmendAlgos => "/api/v5/trade/amend-algos",
            Self::CancelAlgos => "/api/v5/trade/cancel-algos",
            Self::OrdersAlgoPending => "/api/v5/trade/orders-algo-pending",
            Self::OrdersAlgoHistory => "/api/v5/trade/orders-algo-history",
            Self::OrdersHistoryArchive => "/api/v5/trade/orders-history-archive",
            Self::PositionsHistory => "/api/v5/account/positions-history",
            Self::AssetBillsHistory => "/api/v5/asset/bills-history",
            Self::MaxWithdrawal => "/api/v5/account/max-withdrawal",
            Self::SubAccounts => "/api/v5/users/subaccount/list",
        }
    }

    #[must_use]
    pub const fn signed(self) -> bool {
        !matches!(self, Self::ServerTime | Self::Instruments)
    }

    #[must_use]
    pub const fn supports_method(self, method: OkxHttpMethod) -> bool {
        match self {
            Self::ServerTime
            | Self::Instruments
            | Self::AccountConfig
            | Self::AccountBalance
            | Self::AssetBalances
            | Self::Positions
            | Self::OrdersPending
            | Self::FillsHistory
            | Self::BillsArchive
            | Self::TradeFee
            | Self::LeverageInfo
            | Self::TransferState
            | Self::DepositHistory
            | Self::OrdersAlgoPending
            | Self::OrdersAlgoHistory
            | Self::OrdersHistoryArchive
            | Self::PositionsHistory
            | Self::AssetBillsHistory
            | Self::MaxWithdrawal
            | Self::SubAccounts
            | Self::WithdrawalHistory => matches!(method, OkxHttpMethod::Get),
            Self::AmendOrder
            | Self::BatchOrders
            | Self::CancelBatchOrders
            | Self::AmendBatchOrders
            | Self::AmendAlgos
            | Self::CancelAlgos
            | Self::CancelOrder
            | Self::AssetTransfer
            | Self::SetAccountLevel
            | Self::SetPositionMode
            | Self::SetLeverage => matches!(method, OkxHttpMethod::Post),
            Self::Order | Self::OrderAlgo => {
                matches!(method, OkxHttpMethod::Get | OkxHttpMethod::Post)
            }
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum OkxParameterValue {
    Text(String),
    Bool(bool),
    Unsigned(u32),
}

impl OkxParameterValue {
    pub fn text(&self) -> String {
        match self {
            Self::Text(value) => value.clone(),
            Self::Bool(value) => value.to_string(),
            Self::Unsigned(value) => value.to_string(),
        }
    }

    pub fn json(&self) -> Value {
        match self {
            Self::Text(value) => Value::String(value.clone()),
            Self::Bool(value) => Value::Bool(*value),
            Self::Unsigned(value) => Value::Number((*value).into()),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct OkxRestCall {
    endpoint: OkxEndpoint,
    method: OkxHttpMethod,
    market_type: v1::MarketType,
    parameters: Vec<(String, OkxParameterValue)>,
    work_class: RestWorkClass,
    body: Option<Value>,
}

impl fmt::Debug for OkxRestCall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OkxRestCall")
            .field("endpoint", &self.endpoint)
            .field("method", &self.method)
            .field("market_type", &self.market_type)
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

impl OkxRestCall {
    pub fn new(
        endpoint: OkxEndpoint,
        method: OkxHttpMethod,
        market_type: v1::MarketType,
        parameters: Vec<(String, OkxParameterValue)>,
        work_class: RestWorkClass,
    ) -> Self {
        Self {
            endpoint,
            method,
            market_type,
            parameters,
            work_class,
            body: None,
        }
    }

    pub(super) fn with_body(mut self, body: Value) -> Self {
        self.body = Some(body);
        self
    }
    pub(super) fn body(&self) -> Option<&Value> {
        self.body.as_ref()
    }

    #[must_use]
    pub const fn endpoint(&self) -> OkxEndpoint {
        self.endpoint
    }

    #[must_use]
    pub const fn method(&self) -> OkxHttpMethod {
        self.method
    }

    #[must_use]
    pub const fn market_type(&self) -> v1::MarketType {
        self.market_type
    }

    #[must_use]
    pub fn parameters(&self) -> &[(String, OkxParameterValue)] {
        &self.parameters
    }

    #[must_use]
    pub const fn work_class(&self) -> RestWorkClass {
        self.work_class
    }
}

#[derive(Debug, Error)]
pub enum OkxExecutionCodecError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Catalog(#[from] OkxCatalogError),
    #[error("OKX execution request names another venue")]
    WrongVenue,
    #[error("OKX catalog has no exact native mapping for this instrument")]
    MissingCatalogInstrument,
    #[error("OKX does not support this operation: {0}")]
    Unsupported(&'static str),
    #[error("OKX request is missing a required field: {0}")]
    MissingField(&'static str),
    #[error("OKX order violates the catalog constraint: {0}")]
    CatalogConstraint(&'static str),
}

pub struct OkxExecutionCodec;

impl OkxExecutionCodec {
    pub fn server_time() -> OkxRestCall {
        read_call(OkxEndpoint::ServerTime, v1::MarketType::Spot, Vec::new())
    }

    /// The public instruments read of one instrument; an unsigned read.
    pub fn instrument_rules(
        instrument: &v1::InstrumentIdentity,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        let mapping = mapping(instrument)?;
        let market = require_okx_instrument(instrument)?;
        let instrument_type = match market {
            v1::MarketType::Spot => "SPOT",
            v1::MarketType::Futures => "SWAP",
            v1::MarketType::Unspecified => {
                return Err(OkxExecutionCodecError::MissingField(
                    "instrument.market_type",
                ))
            }
        };
        Ok(read_call(
            OkxEndpoint::Instruments,
            market,
            vec![
                text("instType", instrument_type),
                text("instId", &mapping.native_instrument_id),
            ],
        ))
    }

    pub fn place_order(
        request: &v1::PlaceOrderRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mapping = mapping(instrument)?;
        let mut parameters = vec![
            text("instId", &mapping.native_instrument_id),
            text("tdMode", trading_mode(request, market)?),
            text("side", side(request.side)?),
        ];
        let order_type = v1::OrderType::try_from(request.order_type)
            .map_err(|_| OkxExecutionCodecError::Unsupported("unknown order type"))?;
        match order_type {
            v1::OrderType::Limit => {
                parameters.push(text("ordType", constraint(request.execution_constraint)?));
                let price = request
                    .price
                    .as_ref()
                    .ok_or(OkxExecutionCodecError::MissingField("price"))?;
                validate_order_price(price, &mapping)?;
                parameters.push(text("px", &format_venue_decimal(price)?));
            }
            v1::OrderType::Market => {
                parameters.push(text("ordType", "market"));
                if market == v1::MarketType::Spot {
                    parameters.push(text("tgtCcy", "base_ccy"));
                }
            }
            v1::OrderType::OptimalLimitIoc => {
                if market != v1::MarketType::Futures {
                    return Err(OkxExecutionCodecError::Unsupported(
                        "optimal-limit IOC on a non-swap instrument",
                    ));
                }
                parameters.push(text("ordType", "optimal_limit_ioc"));
            }
            v1::OrderType::Unspecified => {
                return Err(OkxExecutionCodecError::Unsupported(unsupported_order_type(
                    order_type,
                )));
            }
        }
        parameters.push(text(
            "sz",
            &order_quantity(request.size.as_ref(), &mapping)?,
        ));
        parameters.push(text("clOrdId", &request.client_order_id));
        if request.reduce_only {
            parameters.push(("reduceOnly".to_owned(), OkxParameterValue::Bool(true)));
        }
        require_net_position(request.position_side)?;
        Ok(call(
            OkxEndpoint::Order,
            OkxHttpMethod::Post,
            market,
            parameters,
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    pub fn cancel_order(
        request: &v1::CancelOrderRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_contract()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(OkxExecutionCodecError::MissingField("order"))?;
        let scope = required_scope(selector.account_scope.as_ref())?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mut parameters = vec![text("instId", &mapping(instrument)?.native_instrument_id)];
        push_order_selector(&mut parameters, selector)?;
        Ok(call(
            OkxEndpoint::CancelOrder,
            OkxHttpMethod::Post,
            market,
            parameters,
            RestWorkClass::CancelRiskReduction,
        ))
    }

    pub fn cancel_all_orders(
        request: &v1::CancelAllOrdersRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        Self::cancel_all_orders_page(request, None)
    }

    pub fn cancel_all_orders_page(
        request: &v1::CancelAllOrdersRequest,
        after_order_id: Option<&str>,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mut parameters = vec![
            text("instId", &mapping(instrument)?.native_instrument_id),
            (
                "limit".to_owned(),
                OkxParameterValue::Unsigned(OKX_PAGE_LIMIT),
            ),
        ];
        if let Some(after_order_id) = after_order_id {
            parameters.push(text("after", after_order_id));
        }
        Ok(read_call(OkxEndpoint::OrdersPending, market, parameters))
    }

    pub fn get_cancel_replace_original(
        request: &v1::CancelReplaceOrderRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_contract()?;
        let selector = request
            .canceled_order
            .as_ref()
            .ok_or(OkxExecutionCodecError::MissingField("canceled_order"))?;
        let scope = required_scope(selector.account_scope.as_ref())?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mut parameters = vec![text("instId", &mapping(instrument)?.native_instrument_id)];
        push_order_selector(&mut parameters, selector)?;
        // OKX amend-order cannot assign the replacement clOrdId required by
        // the contract's cancel-replace. Execution therefore starts with
        // this authoritative original-order read and performs explicit cancel
        // and place legs; it never mislabels an amend as a replacement order.
        Ok(read_call(OkxEndpoint::Order, market, parameters))
    }

    pub fn get_order(request: &v1::GetOrderRequest) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(OkxExecutionCodecError::MissingField("order"))?;
        let scope = required_scope(selector.account_scope.as_ref())?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mut parameters = vec![text("instId", &mapping(instrument)?.native_instrument_id)];
        push_order_selector(&mut parameters, selector)?;
        Ok(read_call(OkxEndpoint::Order, market, parameters))
    }

    pub fn get_open_orders(
        request: &v1::GetOpenOrdersRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        Self::get_open_orders_page(request, None)
    }

    pub fn get_open_orders_page(
        request: &v1::GetOpenOrdersRequest,
        after_order_id: Option<&str>,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let mut parameters = vec![(
            "limit".to_owned(),
            OkxParameterValue::Unsigned(OKX_PAGE_LIMIT),
        )];
        let market = match request.instrument.as_ref() {
            Some(instrument) => {
                let market = require_scope(scope, instrument)?;
                parameters.push(text("instId", &mapping(instrument)?.native_instrument_id));
                market
            }
            None if v1::WalletKind::try_from(scope.wallet).ok()
                == Some(v1::WalletKind::Unified) =>
            {
                // Omitting instType is the one authoritative account-wide OKX
                // pending-order query. The call is budgeted in the shared spot
                // REST bucket, but its decoded rows retain their own market.
                v1::MarketType::Spot
            }
            None => {
                let market = market_for_scope(scope)?;
                parameters.push(text("instType", instrument_type(market)));
                market
            }
        };
        if let Some(after_order_id) = after_order_id {
            parameters.push(text("after", after_order_id));
        }
        Ok(read_call(OkxEndpoint::OrdersPending, market, parameters))
    }

    pub fn get_balances(
        request: &v1::GetBalancesRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let account = scope
            .account
            .as_ref()
            .ok_or(OkxExecutionCodecError::MissingField("account"))?;
        require_okx_account(account)?;
        let wallet = v1::WalletKind::try_from(scope.wallet)
            .map_err(|_| OkxExecutionCodecError::Unsupported("unknown wallet"))?;
        let endpoint = match wallet {
            v1::WalletKind::Unified => OkxEndpoint::AccountBalance,
            v1::WalletKind::Funding => OkxEndpoint::AssetBalances,
            _ => {
                return Err(OkxExecutionCodecError::Unsupported(
                    "OKX balances require Unified or Funding wallet scope",
                ));
            }
        };
        let parameters = (!request.assets.is_empty())
            .then(|| text("ccy", &request.assets.join(",")))
            .into_iter()
            .collect();
        Ok(read_call(endpoint, v1::MarketType::Spot, parameters))
    }

    pub fn get_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_venue_read()?;
        require_unified_scope(required_scope(request.account_scope.as_ref())?)?;
        Ok(read_call(
            OkxEndpoint::AccountBalance,
            v1::MarketType::Spot,
            Vec::new(),
        ))
    }

    pub fn get_positions(
        request: &v1::GetPositionsRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let mut parameters = vec![text("instType", "SWAP")];
        if let Some(instrument) = &request.instrument {
            require_scope(scope, instrument)?;
            parameters.push(text("instId", &mapping(instrument)?.native_instrument_id));
        }
        Ok(read_call(
            OkxEndpoint::Positions,
            v1::MarketType::Futures,
            parameters,
        ))
    }

    pub fn get_fills(request: &v1::GetFillsRequest) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mut parameters = vec![
            text("instType", instrument_type(market)),
            text("instId", &mapping(instrument)?.native_instrument_id),
            (
                "limit".to_owned(),
                OkxParameterValue::Unsigned(request.limit.min(OKX_PAGE_LIMIT)),
            ),
        ];
        if request.client_order_id.is_some() && request.exchange_order_id.is_none() {
            return Err(OkxExecutionCodecError::Unsupported(
                "OKX fill history requires an exchange order ID",
            ));
        }
        if let Some(exchange_order_id) = &request.exchange_order_id {
            parameters.push(text("ordId", exchange_order_id));
        }
        if let Some(end) = &request.end_time_exclusive {
            parameters.push(text("end", &timestamp_milliseconds(end)?.to_string()));
        }
        if let Some(start) = &request.start_time {
            parameters.push(text("begin", &timestamp_milliseconds(start)?.to_string()));
        }
        Ok(read_call(OkxEndpoint::FillsHistory, market, parameters))
    }

    pub fn get_funding_income_page(
        request: &v1::GetFundingIncomeRequest,
        after_bill_id: Option<&str>,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        if require_scope(scope, instrument)? != v1::MarketType::Futures {
            return Err(OkxExecutionCodecError::Unsupported(
                "funding income on a non-swap instrument",
            ));
        }
        let mapping = mapping(instrument)?;
        let mut parameters = vec![
            text("instType", "SWAP"),
            text("instId", &mapping.native_instrument_id),
            text("type", "8"),
            text(
                "begin",
                &timestamp_milliseconds(
                    request
                        .start_time
                        .as_ref()
                        .ok_or(OkxExecutionCodecError::MissingField("start_time"))?,
                )?
                .to_string(),
            ),
            text(
                "end",
                &timestamp_milliseconds(
                    request
                        .end_time_inclusive
                        .as_ref()
                        .ok_or(OkxExecutionCodecError::MissingField("end_time_inclusive"))?,
                )?
                .to_string(),
            ),
            (
                "limit".to_owned(),
                OkxParameterValue::Unsigned(OKX_PAGE_LIMIT),
            ),
        ];
        if let Some(after_bill_id) = after_bill_id {
            parameters.push(text("after", after_bill_id));
        }
        Ok(read_call(
            OkxEndpoint::BillsArchive,
            v1::MarketType::Futures,
            parameters,
        ))
    }

    pub fn get_fee_rates(
        request: &v1::GetFeeRatesRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mapping = mapping(instrument)?;
        let mut parameters = vec![text("instType", instrument_type(market))];
        match market {
            v1::MarketType::Spot => {
                parameters.push(text("instId", &mapping.native_instrument_id));
            }
            v1::MarketType::Futures => {
                parameters.push(text(
                    "instFamily",
                    mapping
                        .index_instrument_id
                        .as_deref()
                        .ok_or(OkxExecutionCodecError::MissingCatalogInstrument)?,
                ));
            }
            v1::MarketType::Unspecified => unreachable!(),
        }
        Ok(read_call(OkxEndpoint::TradeFee, market, parameters))
    }

    pub fn transfer(request: &v1::TransferRequest) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_contract()?;
        require_okx_account(
            request
                .account
                .as_ref()
                .ok_or(OkxExecutionCodecError::MissingField("account"))?,
        )?;
        let (from, to) = transfer_accounts(request.source_wallet, request.destination_wallet)?;
        let amount = format_venue_decimal(
            request
                .amount
                .as_ref()
                .ok_or(OkxExecutionCodecError::MissingField("amount"))?,
        )?;
        let mutation = request
            .mutation
            .as_ref()
            .ok_or(OkxExecutionCodecError::MissingField("mutation"))?;
        Ok(call(
            OkxEndpoint::AssetTransfer,
            OkxHttpMethod::Post,
            v1::MarketType::Spot,
            vec![
                text("ccy", &request.asset),
                text("amt", &amount),
                text("from", from),
                text("to", to),
                text("type", "0"),
                text("clientId", &transfer_client_id(&mutation.command_id)),
            ],
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    pub fn get_transfer(
        request: &v1::GetTransferRequest,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_contract()?;
        require_okx_account(
            request
                .account
                .as_ref()
                .ok_or(OkxExecutionCodecError::MissingField("account"))?,
        )?;
        let selector = match request.transfer_id.as_ref() {
            Some(v1::get_transfer_request::TransferId::ExchangeTransferId(transfer_id)) => {
                text("transId", transfer_id)
            }
            None => return Err(OkxExecutionCodecError::MissingField("transfer_id")),
        };
        Ok(read_call(
            OkxEndpoint::TransferState,
            v1::MarketType::Spot,
            vec![text("type", "0"), selector],
        ))
    }

    pub fn get_external_transfer_page(
        request: &v1::GetExternalTransfersRequest,
        kind: v1::ExternalTransferKind,
        after: Option<&str>,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        request.validate_contract()?;
        require_okx_account(
            request
                .account
                .as_ref()
                .ok_or(OkxExecutionCodecError::MissingField("account"))?,
        )?;
        let endpoint = match kind {
            v1::ExternalTransferKind::Deposit => OkxEndpoint::DepositHistory,
            v1::ExternalTransferKind::Withdrawal => OkxEndpoint::WithdrawalHistory,
            v1::ExternalTransferKind::Unspecified => {
                return Err(OkxExecutionCodecError::Unsupported(
                    "unspecified external transfer kind",
                ));
            }
        };
        let mut parameters = vec![(
            "limit".to_owned(),
            OkxParameterValue::Unsigned(request.limit.min(OKX_PAGE_LIMIT)),
        )];
        if let Some(after) = after {
            parameters.push(text("after", after));
        }
        Ok(read_call(endpoint, v1::MarketType::Spot, parameters))
    }

    pub fn get_account_config() -> OkxRestCall {
        read_call(OkxEndpoint::AccountConfig, v1::MarketType::Spot, Vec::new())
    }

    pub fn set_account_futures_mode() -> OkxRestCall {
        call(
            OkxEndpoint::SetAccountLevel,
            OkxHttpMethod::Post,
            v1::MarketType::Futures,
            vec![text("acctLv", "2")],
            RestWorkClass::RiskIncreasingEntry,
        )
    }

    pub fn set_net_position_mode() -> OkxRestCall {
        call(
            OkxEndpoint::SetPositionMode,
            OkxHttpMethod::Post,
            v1::MarketType::Futures,
            vec![text("posMode", "net_mode")],
            RestWorkClass::RiskIncreasingEntry,
        )
    }

    pub fn set_leverage(
        instrument: &v1::InstrumentIdentity,
        leverage: u32,
        margin_mode: v1::MarginMode,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        if leverage == 0 {
            return Err(OkxExecutionCodecError::Unsupported("zero leverage"));
        }
        let market = require_okx_instrument(instrument)?;
        if market != v1::MarketType::Futures {
            return Err(OkxExecutionCodecError::Unsupported(
                "leverage on non-perpetual instrument",
            ));
        }
        Ok(call(
            OkxEndpoint::SetLeverage,
            OkxHttpMethod::Post,
            market,
            vec![
                text("instId", &mapping(instrument)?.native_instrument_id),
                ("lever".to_owned(), OkxParameterValue::Unsigned(leverage)),
                text("mgnMode", margin_mode_token(margin_mode)?),
            ],
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    pub fn get_leverage(
        target: &v1::OkxLeverageTarget,
    ) -> Result<OkxRestCall, OkxExecutionCodecError> {
        target.validate_contract()?;
        let instrument = target
            .instrument
            .as_ref()
            .ok_or(OkxExecutionCodecError::MissingField("instrument"))?;
        if require_okx_instrument(instrument)? != v1::MarketType::Futures {
            return Err(OkxExecutionCodecError::Unsupported(
                "leverage on non-perpetual instrument",
            ));
        }
        let margin_mode = v1::MarginMode::try_from(target.margin_mode)
            .map_err(|_| OkxExecutionCodecError::Unsupported("unknown margin mode"))?;
        Ok(read_call(
            OkxEndpoint::LeverageInfo,
            v1::MarketType::Futures,
            vec![
                text("instId", &mapping(instrument)?.native_instrument_id),
                text("mgnMode", margin_mode_token(margin_mode)?),
            ],
        ))
    }
}

pub(super) fn mapping(
    instrument: &v1::InstrumentIdentity,
) -> Result<std::sync::Arc<OkxInstrument>, OkxExecutionCodecError> {
    let market = require_okx_instrument(instrument)?;
    catalog_lookup(market, &instrument.venue_symbol)?.resolve(
        || OkxCatalogError::from(CatalogNotRead).into(),
        || OkxExecutionCodecError::MissingCatalogInstrument,
    )
}

fn require_okx_account(account: &v1::AccountIdentity) -> Result<(), OkxExecutionCodecError> {
    account.validate_contract()?;
    if account.venue != v1::ExiVenue::Okx as i32 {
        return Err(OkxExecutionCodecError::WrongVenue);
    }
    Ok(())
}

fn require_okx_instrument(
    instrument: &v1::InstrumentIdentity,
) -> Result<v1::MarketType, OkxExecutionCodecError> {
    if instrument.venue != v1::ExiVenue::Okx as i32 {
        return Err(OkxExecutionCodecError::WrongVenue);
    }
    let market = v1::MarketType::try_from(instrument.market_type)
        .map_err(|_| OkxExecutionCodecError::Unsupported("unknown market"))?;
    if !matches!(market, v1::MarketType::Spot | v1::MarketType::Futures) {
        return Err(OkxExecutionCodecError::Unsupported("unknown market"));
    }
    Ok(market)
}

pub(super) fn require_scope(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
) -> Result<v1::MarketType, OkxExecutionCodecError> {
    let account = scope
        .account
        .as_ref()
        .ok_or(OkxExecutionCodecError::MissingField("account"))?;
    if account.venue != v1::ExiVenue::Okx as i32 {
        return Err(OkxExecutionCodecError::WrongVenue);
    }
    let market = require_okx_instrument(instrument)?;
    let wallet = v1::WalletKind::try_from(scope.wallet)
        .map_err(|_| OkxExecutionCodecError::Unsupported("unknown wallet"))?;
    let valid = match market {
        v1::MarketType::Spot => matches!(wallet, v1::WalletKind::Spot | v1::WalletKind::Unified),
        v1::MarketType::Futures => {
            matches!(wallet, v1::WalletKind::Futures | v1::WalletKind::Unified)
        }
        v1::MarketType::Unspecified => false,
    };
    if !valid {
        return Err(OkxExecutionCodecError::Unsupported(
            "wallet does not match instrument market",
        ));
    }
    Ok(market)
}

fn require_unified_scope(scope: &v1::ExecutionAccountScope) -> Result<(), OkxExecutionCodecError> {
    let account = scope
        .account
        .as_ref()
        .ok_or(OkxExecutionCodecError::MissingField("account"))?;
    require_okx_account(account)?;
    if scope.wallet != v1::WalletKind::Unified as i32 {
        return Err(OkxExecutionCodecError::Unsupported(
            "OKX account balances require the Unified wallet scope",
        ));
    }
    Ok(())
}

fn trading_mode(
    request: &v1::PlaceOrderRequest,
    market: v1::MarketType,
) -> Result<&'static str, OkxExecutionCodecError> {
    match market {
        v1::MarketType::Spot => Ok("cash"),
        v1::MarketType::Futures => margin_mode_token(
            v1::MarginMode::try_from(request.margin_mode)
                .map_err(|_| OkxExecutionCodecError::Unsupported("unknown margin mode"))?,
        ),
        v1::MarketType::Unspecified => Err(OkxExecutionCodecError::Unsupported("unknown market")),
    }
}

pub(super) fn market_for_scope(
    scope: &v1::ExecutionAccountScope,
) -> Result<v1::MarketType, OkxExecutionCodecError> {
    match v1::WalletKind::try_from(scope.wallet)
        .map_err(|_| OkxExecutionCodecError::Unsupported("unknown wallet"))?
    {
        v1::WalletKind::Spot => Ok(v1::MarketType::Spot),
        v1::WalletKind::Futures => Ok(v1::MarketType::Futures),
        v1::WalletKind::Unified => Err(OkxExecutionCodecError::Unsupported(
            "unqualified unified-wallet order query",
        )),
        v1::WalletKind::Funding | v1::WalletKind::CrossMargin | v1::WalletKind::Unspecified => Err(
            OkxExecutionCodecError::Unsupported("wallet has no OKX trading market"),
        ),
    }
}

fn margin_mode_token(mode: v1::MarginMode) -> Result<&'static str, OkxExecutionCodecError> {
    match mode {
        v1::MarginMode::Cross => Ok("cross"),
        v1::MarginMode::Isolated => Ok("isolated"),
        _ => Err(OkxExecutionCodecError::Unsupported(
            "OKX perpetual margin mode must be cross or isolated",
        )),
    }
}

pub(super) fn order_quantity(
    size: Option<&v1::OrderSize>,
    mapping: &OkxInstrument,
) -> Result<String, OkxExecutionCodecError> {
    let size = size.ok_or(OkxExecutionCodecError::MissingField("size"))?;
    let quantity = match size.size.as_ref() {
        Some(v1::order_size::Size::BaseQuantity(value)) => value,
        Some(v1::order_size::Size::QuoteQuantity(_)) => {
            return Err(OkxExecutionCodecError::Unsupported("quote-sized OKX order"));
        }
        None => return Err(OkxExecutionCodecError::MissingField("size.size")),
    };
    if !is_decimal_grid_aligned(quantity, &mapping.base_quantity_step)? {
        return Err(OkxExecutionCodecError::CatalogConstraint("quantity_step"));
    }
    if compare_venue_decimals(quantity, &mapping.minimum_base_quantity)? == Ordering::Less {
        return Err(OkxExecutionCodecError::CatalogConstraint(
            "minimum_quantity",
        ));
    }
    if let Some(maximum) = &mapping.maximum_base_quantity {
        if compare_venue_decimals(quantity, maximum)? == Ordering::Greater {
            return Err(OkxExecutionCodecError::CatalogConstraint(
                "maximum_quantity",
            ));
        }
    }
    let wire = mapping.contract_quantity(quantity)?;
    Ok(format_venue_decimal(&wire)?)
}

pub(super) fn validate_order_price(
    price: &v1::ExactDecimal,
    mapping: &OkxInstrument,
) -> Result<(), OkxExecutionCodecError> {
    if !is_decimal_grid_aligned(price, &mapping.price_tick)? {
        return Err(OkxExecutionCodecError::CatalogConstraint("price_tick"));
    }
    Ok(())
}

pub(super) fn transfer_accounts(
    source: i32,
    destination: i32,
) -> Result<(&'static str, &'static str), OkxExecutionCodecError> {
    let source = v1::WalletKind::try_from(source)
        .map_err(|_| OkxExecutionCodecError::Unsupported("unknown source wallet"))?;
    let destination = v1::WalletKind::try_from(destination)
        .map_err(|_| OkxExecutionCodecError::Unsupported("unknown destination wallet"))?;
    match (source, destination) {
        (v1::WalletKind::Funding, v1::WalletKind::Unified) => Ok(("6", "18")),
        (v1::WalletKind::Unified, v1::WalletKind::Funding) => Ok(("18", "6")),
        _ => Err(OkxExecutionCodecError::Unsupported(
            "only OKX Funding and Unified internal transfers are supported",
        )),
    }
}

pub(super) fn timestamp_milliseconds(
    timestamp: &v1::Timestamp,
) -> Result<i64, OkxExecutionCodecError> {
    timestamp.validate_contract()?;
    if timestamp.epoch_value < 0 {
        return Err(OkxExecutionCodecError::Unsupported("negative timestamp"));
    }
    match v1::TimeUnit::try_from(timestamp.unit)
        .map_err(|_| OkxExecutionCodecError::Unsupported("unknown timestamp unit"))?
    {
        v1::TimeUnit::Nanoseconds if timestamp.epoch_value % 1_000_000 == 0 => {
            Ok(timestamp.epoch_value / 1_000_000)
        }
        v1::TimeUnit::Microseconds if timestamp.epoch_value % 1_000 == 0 => {
            Ok(timestamp.epoch_value / 1_000)
        }
        v1::TimeUnit::Milliseconds => Ok(timestamp.epoch_value),
        v1::TimeUnit::Seconds => timestamp
            .epoch_value
            .checked_mul(1_000)
            .ok_or(OkxExecutionCodecError::Unsupported("timestamp overflow")),
        v1::TimeUnit::Nanoseconds | v1::TimeUnit::Microseconds | v1::TimeUnit::Unspecified => {
            Err(OkxExecutionCodecError::Unsupported(
                "timestamp cannot be represented exactly in milliseconds",
            ))
        }
    }
}

fn push_order_selector(
    parameters: &mut Vec<(String, OkxParameterValue)>,
    selector: &v1::OrderSelector,
) -> Result<(), OkxExecutionCodecError> {
    match selector.order_id.as_ref() {
        Some(v1::order_selector::OrderId::ClientOrderId(value)) => {
            parameters.push(text("clOrdId", value));
        }
        Some(v1::order_selector::OrderId::ExchangeOrderId(value)) => {
            parameters.push(text("ordId", value));
        }
        None => return Err(OkxExecutionCodecError::MissingField("order_id")),
    }
    Ok(())
}

fn require_net_position(value: i32) -> Result<(), OkxExecutionCodecError> {
    match v1::PositionSide::try_from(value)
        .map_err(|_| OkxExecutionCodecError::Unsupported("unknown position side"))?
    {
        v1::PositionSide::OneWay => Ok(()),
        v1::PositionSide::Long | v1::PositionSide::Short => Err(
            OkxExecutionCodecError::Unsupported("OKX hedge position mode"),
        ),
        v1::PositionSide::Unspecified => Err(OkxExecutionCodecError::Unsupported(
            "unspecified position side",
        )),
    }
}

fn side(value: i32) -> Result<&'static str, OkxExecutionCodecError> {
    match v1::OrderSide::try_from(value)
        .map_err(|_| OkxExecutionCodecError::Unsupported("unknown side"))?
    {
        v1::OrderSide::Buy => Ok("buy"),
        v1::OrderSide::Sell => Ok("sell"),
        v1::OrderSide::Unspecified => Err(OkxExecutionCodecError::Unsupported("unspecified side")),
    }
}

fn constraint(value: Option<i32>) -> Result<&'static str, OkxExecutionCodecError> {
    match v1::OrderExecutionConstraint::try_from(
        value.ok_or(OkxExecutionCodecError::MissingField("execution_constraint"))?,
    )
    .map_err(|_| OkxExecutionCodecError::Unsupported("unknown execution constraint"))?
    {
        v1::OrderExecutionConstraint::Gtc => Ok("limit"),
        v1::OrderExecutionConstraint::Ioc => Ok("ioc"),
        v1::OrderExecutionConstraint::Fok => Ok("fok"),
        v1::OrderExecutionConstraint::PostOnly => Ok("post_only"),
        v1::OrderExecutionConstraint::Rpi | v1::OrderExecutionConstraint::Gtd => {
            Err(OkxExecutionCodecError::Unsupported(
                "execution constraint is not supported for order placement",
            ))
        }
        v1::OrderExecutionConstraint::Unspecified => Err(OkxExecutionCodecError::Unsupported(
            "unspecified execution constraint",
        )),
    }
}

fn instrument_type(market: v1::MarketType) -> &'static str {
    match market {
        v1::MarketType::Spot => "SPOT",
        v1::MarketType::Futures => "SWAP",
        v1::MarketType::Unspecified => "",
    }
}

fn required_scope(
    scope: Option<&v1::ExecutionAccountScope>,
) -> Result<&v1::ExecutionAccountScope, OkxExecutionCodecError> {
    scope.ok_or(OkxExecutionCodecError::MissingField("account_scope"))
}

fn required_instrument(
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<&v1::InstrumentIdentity, OkxExecutionCodecError> {
    instrument.ok_or(OkxExecutionCodecError::MissingField("instrument"))
}

fn text(name: &str, value: &str) -> (String, OkxParameterValue) {
    (name.to_owned(), OkxParameterValue::Text(value.to_owned()))
}

fn call(
    endpoint: OkxEndpoint,
    method: OkxHttpMethod,
    market: v1::MarketType,
    parameters: Vec<(String, OkxParameterValue)>,
    work_class: RestWorkClass,
) -> OkxRestCall {
    OkxRestCall::new(endpoint, method, market, parameters, work_class)
}

fn read_call(
    endpoint: OkxEndpoint,
    market: v1::MarketType,
    parameters: Vec<(String, OkxParameterValue)>,
) -> OkxRestCall {
    call(
        endpoint,
        OkxHttpMethod::Get,
        market,
        parameters,
        RestWorkClass::Reconciliation,
    )
}
