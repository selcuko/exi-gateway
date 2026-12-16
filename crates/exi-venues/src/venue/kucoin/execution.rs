use super::catalog::{catalog_lookup, KucoinCatalogError, KucoinInstrument};
use crate::venue::execution_seam::transfer_client_id;
use crate::venue::{
    format_venue_decimal, is_decimal_grid_aligned, CatalogNotRead, VenueDecimalError,
};
use crate::RestWorkClass;
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use serde_json::Value;
use std::fmt;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KucoinHttpMethod {
    Get,
    Post,
    Delete,
}

impl KucoinHttpMethod {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Delete => "DELETE",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum KucoinRatePool {
    Public,
    Spot,
    Management,
}

#[derive(Clone, PartialEq, Eq)]
pub enum KucoinParameterValue {
    Text(String),
    Bool(bool),
    Unsigned(u64),
    Signed(i64),
    ExactNumber(String),
    Json(Value),
}

impl KucoinParameterValue {
    pub fn text(&self) -> String {
        match self {
            Self::Text(value) | Self::ExactNumber(value) => value.clone(),
            Self::Bool(value) => value.to_string(),
            Self::Unsigned(value) => value.to_string(),
            Self::Signed(value) => value.to_string(),
            Self::Json(value) => value.to_string(),
        }
    }

    pub fn json(&self) -> Result<Value, KucoinExecutionCodecError> {
        match self {
            Self::Text(value) => Ok(Value::String(value.clone())),
            Self::Bool(value) => Ok(Value::Bool(*value)),
            Self::Unsigned(value) => Ok(Value::Number((*value).into())),
            Self::Signed(value) => Ok(Value::Number((*value).into())),
            Self::Json(value) => Ok(value.clone()),
            Self::ExactNumber(value) => serde_json::from_str(value)
                .map_err(|_| KucoinExecutionCodecError::InvalidExactNumber),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct KucoinRestCall {
    path: String,
    method: KucoinHttpMethod,
    market_type: v1::MarketType,
    parameters: Vec<(String, KucoinParameterValue)>,
    signed: bool,
    rate_pool: KucoinRatePool,
    rate_weight: u32,
    work_class: RestWorkClass,
}

impl fmt::Debug for KucoinRestCall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KucoinRestCall")
            .field("path", &self.path)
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
            .field("signed", &self.signed)
            .field("rate_pool", &self.rate_pool)
            .field("rate_weight", &self.rate_weight)
            .field("work_class", &self.work_class)
            .finish()
    }
}

impl KucoinRestCall {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        path: impl Into<String>,
        method: KucoinHttpMethod,
        market_type: v1::MarketType,
        parameters: Vec<(String, KucoinParameterValue)>,
        signed: bool,
        rate_pool: KucoinRatePool,
        rate_weight: u32,
        work_class: RestWorkClass,
    ) -> Self {
        Self {
            path: path.into(),
            method,
            market_type,
            parameters,
            signed,
            rate_pool,
            rate_weight,
            work_class,
        }
    }

    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    #[must_use]
    pub const fn method(&self) -> KucoinHttpMethod {
        self.method
    }

    #[must_use]
    pub const fn market_type(&self) -> v1::MarketType {
        self.market_type
    }

    #[must_use]
    pub fn parameters(&self) -> &[(String, KucoinParameterValue)] {
        &self.parameters
    }

    #[must_use]
    pub const fn signed(&self) -> bool {
        self.signed
    }

    #[must_use]
    pub const fn rate_pool(&self) -> KucoinRatePool {
        self.rate_pool
    }

    #[must_use]
    pub const fn rate_weight(&self) -> u32 {
        self.rate_weight
    }

    #[must_use]
    pub const fn work_class(&self) -> RestWorkClass {
        self.work_class
    }
}

#[derive(Debug, Error)]
pub enum KucoinExecutionCodecError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Catalog(#[from] KucoinCatalogError),
    #[error("KuCoin execution request names another venue")]
    WrongVenue,
    #[error("KuCoin catalog has no exact native mapping for this instrument")]
    MissingCatalogInstrument,
    #[error("{0}")]
    CatalogNotRead(#[from] CatalogNotRead),
    #[error("KuCoin does not support this operation: {0}")]
    Unsupported(&'static str),
    #[error("KuCoin request is missing a required field: {0}")]
    MissingField(&'static str),
    #[error("KuCoin order violates the catalog constraint: {0}")]
    CatalogConstraint(&'static str),
    #[error("KuCoin path selector contains unsupported characters")]
    InvalidPathSelector,
    #[error("KuCoin exact JSON number is invalid")]
    InvalidExactNumber,
}

pub struct KucoinExecutionCodec;

impl KucoinExecutionCodec {
    #[must_use]
    pub fn api_key_information() -> KucoinRestCall {
        private_call(
            "/api/v1/user/api-key",
            KucoinHttpMethod::Get,
            v1::MarketType::Spot,
            Vec::new(),
            KucoinRatePool::Management,
            20,
            RestWorkClass::Reconciliation,
        )
    }

    #[must_use]
    pub fn server_time(market_type: v1::MarketType) -> KucoinRestCall {
        public_call(
            "/api/v1/timestamp",
            KucoinHttpMethod::Get,
            market_type,
            Vec::new(),
            3,
        )
    }

    pub fn spot_symbol_detail(
        instrument: &v1::InstrumentIdentity,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        let mapping = mapping(instrument)?;
        Ok(public_call(
            &format!("/api/v2/symbols/{}", mapping.native_symbol),
            KucoinHttpMethod::Get,
            v1::MarketType::Spot,
            Vec::new(),
            4,
        ))
    }

    #[must_use]
    pub fn bullet_public(market_type: v1::MarketType) -> KucoinRestCall {
        public_call(
            "/api/v1/bullet-public",
            KucoinHttpMethod::Post,
            market_type,
            Vec::new(),
            10,
        )
    }

    #[must_use]
    pub fn bullet_private() -> KucoinRestCall {
        private_call(
            "/api/v1/bullet-private",
            KucoinHttpMethod::Post,
            v1::MarketType::Spot,
            Vec::new(),
            KucoinRatePool::Spot,
            10,
            RestWorkClass::Reconciliation,
        )
    }

    pub fn place_order(
        request: &v1::PlaceOrderRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mapping = mapping(instrument)?;
        let order_type = v1::OrderType::try_from(request.order_type)
            .map_err(|_| KucoinExecutionCodecError::Unsupported("unknown order type"))?;
        let mut parameters = vec![
            text("clientOid", &request.client_order_id),
            text("symbol", &mapping.native_symbol),
            text("side", order_side(request.side)?),
            text("type", order_type_token(order_type)?),
        ];
        // The venue serves one margin mode for the account, so a stated
        // choice is a mode this adapter cannot honour.
        if request.margin_mode != v1::MarginMode::Unspecified as i32
            && !(scope.wallet == v1::WalletKind::CrossMargin as i32
                && request.margin_mode == v1::MarginMode::Cross as i32)
        {
            return Err(KucoinExecutionCodecError::Unsupported(
                "explicit margin mode",
            ));
        }
        add_spot_size(&mut parameters, request.size.as_ref(), &mapping, order_type)?;
        match order_type {
            v1::OrderType::Limit => {
                let price = request
                    .price
                    .as_ref()
                    .ok_or(KucoinExecutionCodecError::MissingField("price"))?;
                validate_price(price, &mapping)?;
                parameters.push(text("price", &format_venue_decimal(price)?));
                add_execution_constraint(&mut parameters, request.execution_constraint)?;
            }
            v1::OrderType::Market => {}
            _ => {
                return Err(KucoinExecutionCodecError::Unsupported(
                    "order type is not available on KuCoin",
                ))
            }
        }
        if request.position_side != v1::PositionSide::OneWay as i32 {
            return Err(KucoinExecutionCodecError::Unsupported(
                "KuCoin EXI supports one-way positions only",
            ));
        }
        if scope.wallet == v1::WalletKind::CrossMargin as i32 {
            let effect =
                v1::MarginSideEffect::try_from(request.margin_side_effect).map_err(|_| {
                    KucoinExecutionCodecError::Unsupported("unknown margin side effect")
                })?;
            parameters.push(bool_value("isIsolated", false));
            parameters.push(bool_value(
                "autoBorrow",
                matches!(
                    effect,
                    v1::MarginSideEffect::MarginBuy | v1::MarginSideEffect::AutoBorrowRepay
                ),
            ));
            parameters.push(bool_value(
                "autoRepay",
                matches!(
                    effect,
                    v1::MarginSideEffect::AutoRepay | v1::MarginSideEffect::AutoBorrowRepay
                ),
            ));
        } else if request.margin_side_effect != v1::MarginSideEffect::None as i32 {
            return Err(KucoinExecutionCodecError::Unsupported(
                "spot orders have no margin side effect",
            ));
        }
        Ok(private_call(
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                "/api/v3/hf/margin/orders"
            } else {
                "/api/v1/hf/orders"
            },
            KucoinHttpMethod::Post,
            market,
            parameters,
            KucoinRatePool::Spot,
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                3
            } else {
                1
            },
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    pub fn cancel_order(
        request: &v1::CancelOrderRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KucoinExecutionCodecError::MissingField("order"))?;
        cancel_selector(selector, RestWorkClass::CancelRiskReduction)
    }

    pub fn cancel_all_orders(
        request: &v1::CancelAllOrdersRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mapping = mapping(instrument)?;
        Ok(private_call(
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                "/api/v3/hf/margin/orders"
            } else {
                "/api/v1/hf/orders"
            },
            KucoinHttpMethod::Delete,
            market,
            vec![text("symbol", &mapping.native_symbol)],
            KucoinRatePool::Spot,
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                5
            } else {
                2
            },
            RestWorkClass::CancelRiskReduction,
        ))
    }

    pub fn get_order(
        request: &v1::GetOrderRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KucoinExecutionCodecError::MissingField("order"))?;
        order_query(selector)
    }

    pub fn get_cancel_replace_original(
        request: &v1::CancelReplaceOrderRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let selector = request
            .canceled_order
            .as_ref()
            .ok_or(KucoinExecutionCodecError::MissingField("canceled_order"))?;
        order_query(selector)
    }

    pub fn cancel_replace_cancel(
        request: &v1::CancelReplaceOrderRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let selector = request
            .canceled_order
            .as_ref()
            .ok_or(KucoinExecutionCodecError::MissingField("canceled_order"))?;
        cancel_selector(selector, RestWorkClass::CancelRiskReduction)
    }

    /// The placement request of a cancel-replace's replacement leg.
    pub fn cancel_replace_placement(
        request: &v1::CancelReplaceOrderRequest,
        execution_constraint: i32,
    ) -> Result<v1::PlaceOrderRequest, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let selector = request
            .canceled_order
            .as_ref()
            .ok_or(KucoinExecutionCodecError::MissingField("canceled_order"))?;
        let scope = required_scope(selector.account_scope.as_ref())?.clone();
        let instrument = required_instrument(selector.instrument.as_ref())?.clone();
        Ok(v1::PlaceOrderRequest {
            mutation: request.mutation.clone(),
            account_scope: Some(scope),
            instrument: Some(instrument),
            side: request.replacement_side,
            order_type: v1::OrderType::Limit as i32,
            size: request.replacement_size.clone(),
            price: request.replacement_price.clone(),
            execution_constraint: Some(execution_constraint),
            reduce_only: false,
            position_side: v1::PositionSide::OneWay as i32,
            margin_side_effect: v1::MarginSideEffect::None as i32,
            client_order_id: request.replacement_client_order_id.clone(),
            risk_reducing_exit: None,
            margin_mode: v1::MarginMode::Unspecified as i32,
            read_back: false,
        })
    }

    pub fn get_open_orders(
        request: &v1::GetOpenOrdersRequest,
        page: u32,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(KucoinExecutionCodecError::MissingField("instrument"))?;
        let market = require_scope(scope, instrument)?;
        let mapping = mapping(instrument)?;
        Ok(private_call(
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                "/api/v3/hf/margin/orders/active"
            } else {
                "/api/v1/hf/orders/active/page"
            },
            KucoinHttpMethod::Get,
            market,
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                vec![
                    text("symbol", &mapping.native_symbol),
                    text("tradeType", "MARGIN_TRADE"),
                ]
            } else {
                vec![
                    text("symbol", &mapping.native_symbol),
                    unsigned("pageNum", u64::from(page)),
                    unsigned("pageSize", 100),
                ]
            },
            KucoinRatePool::Spot,
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                4
            } else {
                2
            },
            RestWorkClass::Reconciliation,
        ))
    }

    pub fn get_balances(
        request: &v1::GetBalancesRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let wallet = v1::WalletKind::try_from(scope.wallet)
            .map_err(|_| KucoinExecutionCodecError::Unsupported("unknown wallet"))?;
        match wallet {
            v1::WalletKind::Spot | v1::WalletKind::Funding => Ok(private_call(
                "/api/v1/accounts",
                KucoinHttpMethod::Get,
                v1::MarketType::Spot,
                vec![text(
                    "type",
                    if wallet == v1::WalletKind::Spot {
                        "trade"
                    } else {
                        "main"
                    },
                )],
                KucoinRatePool::Management,
                5,
                RestWorkClass::Reconciliation,
            )),
            v1::WalletKind::CrossMargin => Ok(private_call(
                "/api/v3/margin/accounts",
                KucoinHttpMethod::Get,
                v1::MarketType::Spot,
                vec![text("queryType", "ALL")],
                KucoinRatePool::Spot,
                15,
                RestWorkClass::Reconciliation,
            )),
            _ => Err(KucoinExecutionCodecError::Unsupported(
                "wallet has no KuCoin balance authority",
            )),
        }
    }

    pub fn get_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(KucoinExecutionCodecError::MissingField("account_scope"))?;
        Self::get_balances(&v1::GetBalancesRequest {
            context: request.context.clone(),
            account_scope: Some(scope.clone()),
            assets: Vec::new(),
        })
    }

    pub fn get_fills(
        request: &v1::GetFillsRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_scope(scope, instrument)?;
        let mapping = mapping(instrument)?;
        let mut parameters = vec![text("symbol", &mapping.native_symbol)];
        if let Some(order_id) = &request.exchange_order_id {
            parameters.push(text("orderId", order_id));
        } else {
            if let Some(end) = &request.end_time_exclusive {
                parameters.push(signed("endAt", timestamp_ms(end)?));
            }
            if let Some(start) = &request.start_time {
                parameters.push(signed("startAt", timestamp_ms(start)?));
            }
            parameters.push(unsigned("limit", u64::from(request.limit.min(100))));
        }
        Ok(private_call(
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                "/api/v3/hf/margin/fills"
            } else {
                "/api/v1/hf/fills"
            },
            KucoinHttpMethod::Get,
            market,
            parameters,
            KucoinRatePool::Spot,
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                5
            } else {
                2
            },
            RestWorkClass::Reconciliation,
        ))
    }

    pub fn account_fill_history_page(
        continuation: Option<&str>,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        let mut parameters = vec![unsigned("limit", 100)];
        if let Some(cursor) = continuation {
            let value = cursor
                .strip_prefix("last:")
                .filter(|value| !value.is_empty())
                .ok_or(KucoinExecutionCodecError::InvalidPathSelector)?;
            parameters.push(text("lastId", value));
        }
        Ok(private_call(
            "/api/v1/hf/fills",
            KucoinHttpMethod::Get,
            v1::MarketType::Spot,
            parameters,
            KucoinRatePool::Spot,
            2,
            RestWorkClass::Reconciliation,
        ))
    }

    pub fn get_fee_rates(
        request: &v1::GetFeeRatesRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        if require_scope(scope, instrument)? != v1::MarketType::Spot {
            return Err(KucoinExecutionCodecError::Unsupported(
                "KuCoin exposes account-specific fee rates for Spot only",
            ));
        }
        let mapping = mapping(instrument)?;
        Ok(private_call(
            "/api/v1/trade-fees",
            KucoinHttpMethod::Get,
            v1::MarketType::Spot,
            vec![text("symbols", &mapping.native_symbol)],
            KucoinRatePool::Spot,
            3,
            RestWorkClass::Reconciliation,
        ))
    }

    pub fn transfer(
        request: &v1::TransferRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        Ok(private_call(
            "/api/v3/accounts/universal-transfer",
            KucoinHttpMethod::Post,
            v1::MarketType::Spot,
            vec![
                text(
                    "clientOid",
                    &transfer_client_id(mutation_command_id(request.mutation.as_ref())?),
                ),
                text("type", "INTERNAL"),
                text("currency", &request.asset),
                text(
                    "amount",
                    &format_venue_decimal(
                        request
                            .amount
                            .as_ref()
                            .ok_or(KucoinExecutionCodecError::MissingField("amount"))?,
                    )?,
                ),
                text("fromAccountType", wallet_token(request.source_wallet)?),
                text("toAccountType", wallet_token(request.destination_wallet)?),
            ],
            KucoinRatePool::Management,
            4,
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    pub fn external_transfer_page(
        request: &v1::GetExternalTransfersRequest,
        kind: v1::ExternalTransferKind,
        asset: &str,
        page: u32,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let (path, weight) = match kind {
            v1::ExternalTransferKind::Deposit => ("/api/v1/deposits", 5),
            v1::ExternalTransferKind::Withdrawal => ("/api/v1/withdrawals", 20),
            v1::ExternalTransferKind::Unspecified => {
                return Err(KucoinExecutionCodecError::Unsupported(
                    "external transfer kind must be concrete",
                ))
            }
        };
        Ok(private_call(
            path,
            KucoinHttpMethod::Get,
            v1::MarketType::Spot,
            vec![
                text("currency", asset),
                unsigned("currentPage", u64::from(page)),
                unsigned("pageSize", 500),
            ],
            KucoinRatePool::Management,
            weight,
            RestWorkClass::Reconciliation,
        ))
    }

    pub fn mutate_loan(
        request: &v1::LoanMutationRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        if scope.wallet != v1::WalletKind::CrossMargin as i32 {
            return Err(KucoinExecutionCodecError::Unsupported(
                "KuCoin loan mutation requires the Cross Margin wallet",
            ));
        }
        let action = v1::LoanAction::try_from(request.action)
            .map_err(|_| KucoinExecutionCodecError::Unsupported("unknown loan action"))?;
        let mut parameters = vec![
            text("currency", &request.asset),
            exact_number(
                "size",
                &format_venue_decimal(
                    request
                        .amount
                        .as_ref()
                        .ok_or(KucoinExecutionCodecError::MissingField("amount"))?,
                )?,
            ),
        ];
        let (path, weight) = match action {
            v1::LoanAction::Borrow => {
                parameters.push(text("timeInForce", "FOK"));
                ("/api/v3/margin/borrow", 15)
            }
            v1::LoanAction::Repay => ("/api/v3/margin/repay", 10),
            v1::LoanAction::Unspecified => {
                return Err(KucoinExecutionCodecError::Unsupported(
                    "loan action must be concrete",
                ))
            }
        };
        Ok(private_call(
            path,
            KucoinHttpMethod::Post,
            v1::MarketType::Spot,
            parameters,
            KucoinRatePool::Spot,
            weight,
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    pub fn loan_history_page(
        request: &v1::LoanMutationRequest,
        page: u32,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let action = v1::LoanAction::try_from(request.action)
            .map_err(|_| KucoinExecutionCodecError::Unsupported("unknown loan action"))?;
        Ok(private_call(
            match action {
                v1::LoanAction::Borrow => "/api/v3/margin/borrow",
                v1::LoanAction::Repay => "/api/v3/margin/repay",
                v1::LoanAction::Unspecified => {
                    return Err(KucoinExecutionCodecError::Unsupported(
                        "loan action must be concrete",
                    ))
                }
            },
            KucoinHttpMethod::Get,
            v1::MarketType::Spot,
            vec![
                text("currency", &request.asset),
                unsigned("currentPage", u64::from(page)),
                unsigned("pageSize", 500),
            ],
            KucoinRatePool::Spot,
            15,
            RestWorkClass::Reconciliation,
        ))
    }

    pub fn get_borrow_capacity(
        request: &v1::GetBorrowCapacityRequest,
    ) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        if scope.wallet != v1::WalletKind::CrossMargin as i32 {
            return Err(KucoinExecutionCodecError::Unsupported(
                "KuCoin borrow capacity requires the Cross Margin wallet",
            ));
        }
        Ok(private_call(
            "/api/v3/margin/accounts",
            KucoinHttpMethod::Get,
            v1::MarketType::Spot,
            vec![text("queryType", "ALL")],
            KucoinRatePool::Spot,
            15,
            RestWorkClass::Reconciliation,
        ))
    }
}

fn cancel_selector(
    selector: &v1::OrderSelector,
    work_class: RestWorkClass,
) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
    let scope = required_scope(selector.account_scope.as_ref())?;
    let instrument = required_instrument(selector.instrument.as_ref())?;
    let market = require_scope(scope, instrument)?;
    let mapping = mapping(instrument)?;
    let (path, parameters) = match selector.order_id.as_ref() {
        Some(v1::order_selector::OrderId::ExchangeOrderId(value)) => (
            format!(
                "{}/{}",
                if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                    "/api/v3/hf/margin/orders"
                } else {
                    "/api/v1/hf/orders"
                },
                safe_path_selector(value)?
            ),
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                vec![text("symbol", &mapping.native_symbol)]
            } else {
                Vec::new()
            },
        ),
        Some(v1::order_selector::OrderId::ClientOrderId(value)) => (
            format!(
                "{}/client-order/{}",
                if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                    "/api/v3/hf/margin/orders"
                } else {
                    "/api/v1/hf/orders"
                },
                safe_path_selector(value)?
            ),
            vec![text("symbol", &mapping.native_symbol)],
        ),
        None => return Err(KucoinExecutionCodecError::MissingField("order_id")),
    };
    Ok(private_call(
        path,
        KucoinHttpMethod::Delete,
        market,
        parameters,
        KucoinRatePool::Spot,
        if scope.wallet == v1::WalletKind::CrossMargin as i32 {
            2
        } else {
            1
        },
        work_class,
    ))
}

fn order_query(selector: &v1::OrderSelector) -> Result<KucoinRestCall, KucoinExecutionCodecError> {
    let scope = required_scope(selector.account_scope.as_ref())?;
    let instrument = required_instrument(selector.instrument.as_ref())?;
    let market = require_scope(scope, instrument)?;
    let mapping = mapping(instrument)?;
    let (path, parameters) = match selector.order_id.as_ref() {
        Some(v1::order_selector::OrderId::ExchangeOrderId(value)) => (
            format!(
                "{}/{}",
                if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                    "/api/v3/hf/margin/orders"
                } else {
                    "/api/v1/hf/orders"
                },
                safe_path_selector(value)?
            ),
            if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                vec![text("symbol", &mapping.native_symbol)]
            } else {
                Vec::new()
            },
        ),
        Some(v1::order_selector::OrderId::ClientOrderId(value)) => (
            format!(
                "{}/client-order/{}",
                if scope.wallet == v1::WalletKind::CrossMargin as i32 {
                    "/api/v3/hf/margin/orders"
                } else {
                    "/api/v1/hf/orders"
                },
                safe_path_selector(value)?
            ),
            vec![text("symbol", &mapping.native_symbol)],
        ),
        None => return Err(KucoinExecutionCodecError::MissingField("order_id")),
    };
    Ok(private_call(
        path,
        KucoinHttpMethod::Get,
        market,
        parameters,
        KucoinRatePool::Spot,
        if scope.wallet == v1::WalletKind::CrossMargin as i32 {
            5
        } else {
            2
        },
        RestWorkClass::Reconciliation,
    ))
}

pub(super) fn validate_base_quantity(
    quantity: &v1::ExactDecimal,
    mapping: &KucoinInstrument,
    order_type: v1::OrderType,
) -> Result<(), KucoinExecutionCodecError> {
    if !is_decimal_grid_aligned(quantity, &mapping.quantity_step)? {
        return Err(KucoinExecutionCodecError::CatalogConstraint(
            "quantity step",
        ));
    }
    let maximum = if order_type == v1::OrderType::Market {
        mapping.market_max_quantity.as_ref()
    } else {
        mapping.max_quantity.as_ref()
    };
    if let Some(minimum) = &mapping.min_quantity {
        if crate::venue::compare_venue_decimals(quantity, minimum)?.is_lt() {
            return Err(KucoinExecutionCodecError::CatalogConstraint(
                "minimum quantity",
            ));
        }
    }
    if let Some(maximum) = maximum {
        if crate::venue::compare_venue_decimals(quantity, maximum)?.is_gt() {
            return Err(KucoinExecutionCodecError::CatalogConstraint(
                "maximum quantity",
            ));
        }
    }
    Ok(())
}

fn add_spot_size(
    parameters: &mut Vec<(String, KucoinParameterValue)>,
    size: Option<&v1::OrderSize>,
    mapping: &KucoinInstrument,
    order_type: v1::OrderType,
) -> Result<(), KucoinExecutionCodecError> {
    match size.and_then(|size| size.size.as_ref()) {
        Some(v1::order_size::Size::BaseQuantity(quantity)) => {
            validate_base_quantity(quantity, mapping, order_type)?;
            parameters.push(text("size", &format_venue_decimal(quantity)?));
            Ok(())
        }
        Some(v1::order_size::Size::QuoteQuantity(_)) => Err(
            KucoinExecutionCodecError::Unsupported("quote-sized order has no catalog quote grid"),
        ),
        None => Err(KucoinExecutionCodecError::MissingField("size")),
    }
}

fn add_execution_constraint(
    parameters: &mut Vec<(String, KucoinParameterValue)>,
    constraint: Option<i32>,
) -> Result<(), KucoinExecutionCodecError> {
    let constraint = constraint
        .and_then(|value| v1::OrderExecutionConstraint::try_from(value).ok())
        .ok_or(KucoinExecutionCodecError::MissingField(
            "execution_constraint",
        ))?;
    match constraint {
        v1::OrderExecutionConstraint::Gtc => parameters.push(text("timeInForce", "GTC")),
        v1::OrderExecutionConstraint::Ioc => parameters.push(text("timeInForce", "IOC")),
        v1::OrderExecutionConstraint::Fok => parameters.push(text("timeInForce", "FOK")),
        v1::OrderExecutionConstraint::PostOnly => {
            parameters.push(text("timeInForce", "GTC"));
            parameters.push(bool_value("postOnly", true));
        }
        _ => {
            return Err(KucoinExecutionCodecError::Unsupported(
                "execution constraint is unavailable for this KuCoin market",
            ))
        }
    }
    Ok(())
}

pub(super) fn validate_price(
    price: &v1::ExactDecimal,
    mapping: &KucoinInstrument,
) -> Result<(), KucoinExecutionCodecError> {
    if !is_decimal_grid_aligned(price, &mapping.price_tick)? {
        return Err(KucoinExecutionCodecError::CatalogConstraint("price tick"));
    }
    Ok(())
}

pub(super) fn mapping(
    instrument: &v1::InstrumentIdentity,
) -> Result<std::sync::Arc<KucoinInstrument>, KucoinExecutionCodecError> {
    if instrument.venue != v1::ExiVenue::Kucoin as i32 {
        return Err(KucoinExecutionCodecError::WrongVenue);
    }
    let market = v1::MarketType::try_from(instrument.market_type)
        .map_err(|_| KucoinExecutionCodecError::WrongVenue)?;
    catalog_lookup(market, &instrument.venue_symbol)?.resolve(
        || CatalogNotRead.into(),
        || KucoinExecutionCodecError::MissingCatalogInstrument,
    )
}

fn required_scope(
    scope: Option<&v1::ExecutionAccountScope>,
) -> Result<&v1::ExecutionAccountScope, KucoinExecutionCodecError> {
    scope.ok_or(KucoinExecutionCodecError::MissingField("account_scope"))
}

fn required_instrument(
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<&v1::InstrumentIdentity, KucoinExecutionCodecError> {
    instrument.ok_or(KucoinExecutionCodecError::MissingField("instrument"))
}

pub(super) fn require_scope(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
) -> Result<v1::MarketType, KucoinExecutionCodecError> {
    if scope
        .account
        .as_ref()
        .is_none_or(|account| account.venue != v1::ExiVenue::Kucoin as i32)
        || instrument.venue != v1::ExiVenue::Kucoin as i32
    {
        return Err(KucoinExecutionCodecError::WrongVenue);
    }
    let market = v1::MarketType::try_from(instrument.market_type)
        .map_err(|_| KucoinExecutionCodecError::WrongVenue)?;
    let wallet = v1::WalletKind::try_from(scope.wallet)
        .map_err(|_| KucoinExecutionCodecError::WrongVenue)?;
    // KuCoin futures is served for market data only.
    let valid = matches!(
        (market, wallet),
        (
            v1::MarketType::Spot,
            v1::WalletKind::Spot | v1::WalletKind::CrossMargin
        )
    );
    if !valid {
        return Err(KucoinExecutionCodecError::Unsupported(
            "KuCoin executes on the spot and cross-margin wallets of the spot market only",
        ));
    }
    Ok(market)
}

fn timestamp_ms(timestamp: &v1::Timestamp) -> Result<i64, KucoinExecutionCodecError> {
    timestamp.validate_contract()?;
    if timestamp.epoch_value < 0 {
        return Err(KucoinExecutionCodecError::Unsupported("negative timestamp"));
    }
    let unit = v1::TimeUnit::try_from(timestamp.unit)
        .map_err(|_| KucoinExecutionCodecError::Unsupported("timestamp unit"))?;
    match unit {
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
            .ok_or(KucoinExecutionCodecError::Unsupported("timestamp range")),
        _ => Err(KucoinExecutionCodecError::Unsupported(
            "timestamp must be exact milliseconds",
        )),
    }
}

fn mutation_command_id(
    mutation: Option<&v1::MutationIdentity>,
) -> Result<&str, KucoinExecutionCodecError> {
    mutation
        .map(|mutation| mutation.command_id.as_str())
        .filter(|value| !value.is_empty())
        .ok_or(KucoinExecutionCodecError::MissingField(
            "mutation.command_id",
        ))
}

fn order_side(side: i32) -> Result<&'static str, KucoinExecutionCodecError> {
    match v1::OrderSide::try_from(side) {
        Ok(v1::OrderSide::Buy) => Ok("buy"),
        Ok(v1::OrderSide::Sell) => Ok("sell"),
        _ => Err(KucoinExecutionCodecError::Unsupported("order side")),
    }
}

fn order_type_token(order_type: v1::OrderType) -> Result<&'static str, KucoinExecutionCodecError> {
    match order_type {
        v1::OrderType::Limit => Ok("limit"),
        v1::OrderType::Market => Ok("market"),
        _ => Err(KucoinExecutionCodecError::Unsupported("order type")),
    }
}

fn wallet_token(value: i32) -> Result<&'static str, KucoinExecutionCodecError> {
    match v1::WalletKind::try_from(value) {
        Ok(v1::WalletKind::Funding) => Ok("MAIN"),
        Ok(v1::WalletKind::Spot) => Ok("TRADE"),
        Ok(v1::WalletKind::CrossMargin) => Ok("MARGIN"),
        _ => Err(KucoinExecutionCodecError::Unsupported("transfer wallet")),
    }
}

fn safe_path_selector(value: &str) -> Result<&str, KucoinExecutionCodecError> {
    (!value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')))
    .then_some(value)
    .ok_or(KucoinExecutionCodecError::InvalidPathSelector)
}

pub(super) fn public_call(
    path: &str,
    method: KucoinHttpMethod,
    market: v1::MarketType,
    parameters: Vec<(String, KucoinParameterValue)>,
    weight: u32,
) -> KucoinRestCall {
    KucoinRestCall::new(
        path,
        method,
        market,
        parameters,
        false,
        KucoinRatePool::Public,
        weight,
        RestWorkClass::PublicSupplement,
    )
}

#[allow(clippy::too_many_arguments)]
fn private_call(
    path: impl Into<String>,
    method: KucoinHttpMethod,
    market: v1::MarketType,
    parameters: Vec<(String, KucoinParameterValue)>,
    pool: KucoinRatePool,
    weight: u32,
    work_class: RestWorkClass,
) -> KucoinRestCall {
    KucoinRestCall::new(
        path, method, market, parameters, true, pool, weight, work_class,
    )
}

fn text(name: &str, value: &str) -> (String, KucoinParameterValue) {
    (
        name.to_owned(),
        KucoinParameterValue::Text(value.to_owned()),
    )
}

fn bool_value(name: &str, value: bool) -> (String, KucoinParameterValue) {
    (name.to_owned(), KucoinParameterValue::Bool(value))
}

fn unsigned(name: &str, value: u64) -> (String, KucoinParameterValue) {
    (name.to_owned(), KucoinParameterValue::Unsigned(value))
}

fn signed(name: &str, value: i64) -> (String, KucoinParameterValue) {
    (name.to_owned(), KucoinParameterValue::Signed(value))
}

fn exact_number(name: &str, value: &str) -> (String, KucoinParameterValue) {
    (
        name.to_owned(),
        KucoinParameterValue::ExactNumber(value.to_owned()),
    )
}
