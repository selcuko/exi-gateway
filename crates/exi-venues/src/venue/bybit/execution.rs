use crate::venue::execution_seam::unsupported_order_type;
use crate::venue::{format_venue_decimal, VenueDecimalError};
use crate::RestWorkClass;
use exi_contract::v1;
use exi_contract::ContractValidationError;
use sha2::{Digest, Sha256};
use std::fmt;
use thiserror::Error;

const BYBIT_EXECUTION_PAGE_LIMIT: u32 = 100;
const BYBIT_FUNDING_INCOME_PAGE_LIMIT: u32 = 50;
const BYBIT_OPEN_ORDERS_PAGE_LIMIT: u32 = 50;
const BYBIT_ORDER_HISTORY_PAGE_LIMIT: u32 = 50;
const BYBIT_BORROW_HISTORY_PAGE_LIMIT: u32 = 50;
const BYBIT_BORROW_HISTORY_WINDOW_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
const BYBIT_BORROW_HISTORY_MAX_WINDOWS: i64 = 25;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BybitHttpMethod {
    Get,
    Post,
}

impl BybitHttpMethod {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BybitEndpoint {
    OrderCreate,
    OrderAmend,
    OrderCreateBatch,
    OrderCancelBatch,
    OrderAmendBatch,
    PositionHistory,
    FundingAccountHistory,
    TransferBalance,
    SubAccounts,
    DepositHistory,
    InternalDepositHistory,
    WithdrawalHistory,
    OrderCancel,
    OrderCancelAll,
    OrderRealtime,
    OrderHistory,
    PositionList,
    WalletBalance,
    ExecutionList,
    FeeRate,
    AccountTransactionLog,
    ManualBorrow,
    ManualRepayWithoutConversion,
    MaxBorrowable,
    BorrowHistory,
    InterTransfer,
    InterTransferList,
    ApiKeyInformation,
    ServerTime,
    InstrumentsInfo,
    AccountInfo,
    SetLeverage,
    SetMarginMode,
    SwitchPositionMode,
}

impl BybitEndpoint {
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::OrderAmend => "/v5/order/amend",
            Self::OrderCreateBatch => "/v5/order/create-batch",
            Self::OrderCancelBatch => "/v5/order/cancel-batch",
            Self::OrderAmendBatch => "/v5/order/amend-batch",
            Self::FundingAccountHistory => "/v5/asset/fundinghistory",
            Self::PositionHistory => "/v5/position/closed-pnl",
            Self::TransferBalance => "/v5/asset/transfer/query-account-coin-balance",
            Self::SubAccounts => "/v5/user/submembers",
            Self::DepositHistory => "/v5/asset/deposit/query-record",
            Self::InternalDepositHistory => "/v5/asset/deposit/query-internal-record",
            Self::WithdrawalHistory => "/v5/asset/withdraw/query-record",
            Self::OrderCreate => "/v5/order/create",
            Self::OrderCancel => "/v5/order/cancel",
            Self::OrderCancelAll => "/v5/order/cancel-all",
            Self::OrderRealtime => "/v5/order/realtime",
            Self::OrderHistory => "/v5/order/history",
            Self::PositionList => "/v5/position/list",
            Self::WalletBalance => "/v5/account/wallet-balance",
            Self::ExecutionList => "/v5/execution/list",
            Self::FeeRate => "/v5/account/fee-rate",
            Self::AccountTransactionLog => "/v5/account/transaction-log",
            Self::ManualBorrow => "/v5/account/borrow",
            Self::ManualRepayWithoutConversion => "/v5/account/no-convert-repay",
            Self::MaxBorrowable => "/v5/spot-margin-trade/max-borrowable",
            Self::BorrowHistory => "/v5/account/borrow-history",
            Self::InterTransfer => "/v5/asset/transfer/inter-transfer",
            Self::InterTransferList => "/v5/asset/transfer/query-inter-transfer-list",
            Self::ApiKeyInformation => "/v5/user/query-api",
            Self::ServerTime => "/v3/public/time",
            Self::InstrumentsInfo => "/v5/market/instruments-info",
            Self::AccountInfo => "/v5/account/info",
            Self::SetLeverage => "/v5/position/set-leverage",
            Self::SetMarginMode => "/v5/account/set-margin-mode",
            Self::SwitchPositionMode => "/v5/position/switch-mode",
        }
    }

    #[must_use]
    pub const fn signed(self) -> bool {
        !matches!(self, Self::ServerTime | Self::InstrumentsInfo)
    }

    pub const fn supports_method(self, method: BybitHttpMethod) -> bool {
        match self {
            Self::OrderCreate
            | Self::OrderAmend
            | Self::OrderCreateBatch
            | Self::OrderCancelBatch
            | Self::OrderAmendBatch
            | Self::OrderCancel
            | Self::OrderCancelAll
            | Self::ManualBorrow
            | Self::ManualRepayWithoutConversion
            | Self::InterTransfer
            | Self::SetLeverage
            | Self::SetMarginMode
            | Self::SwitchPositionMode => {
                matches!(method, BybitHttpMethod::Post)
            }
            Self::OrderRealtime
            | Self::PositionHistory
            | Self::FundingAccountHistory
            | Self::TransferBalance
            | Self::SubAccounts
            | Self::DepositHistory
            | Self::InternalDepositHistory
            | Self::WithdrawalHistory
            | Self::OrderHistory
            | Self::PositionList
            | Self::WalletBalance
            | Self::ExecutionList
            | Self::FeeRate
            | Self::AccountTransactionLog
            | Self::MaxBorrowable
            | Self::BorrowHistory
            | Self::InterTransferList
            | Self::ApiKeyInformation
            | Self::ServerTime
            | Self::InstrumentsInfo
            | Self::AccountInfo => matches!(method, BybitHttpMethod::Get),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum BybitParameterValue {
    Text(String),
    Bool(bool),
    Unsigned(u32),
    Objects(Vec<Vec<(String, BybitParameterValue)>>),
}

impl BybitParameterValue {
    pub fn query_value(&self) -> String {
        match self {
            Self::Text(value) => value.clone(),
            Self::Bool(value) => value.to_string(),
            Self::Unsigned(value) => value.to_string(),
            Self::Objects(_) => self.json_value().to_string(),
        }
    }

    pub fn json_value(&self) -> serde_json::Value {
        match self {
            Self::Text(value) => serde_json::Value::String(value.clone()),
            Self::Bool(value) => serde_json::Value::Bool(*value),
            Self::Unsigned(value) => serde_json::Value::Number((*value).into()),
            Self::Objects(rows) => serde_json::Value::Array(
                rows.iter()
                    .map(|row| {
                        serde_json::Value::Object(
                            row.iter()
                                .map(|(key, value)| (key.clone(), value.json_value()))
                                .collect(),
                        )
                    })
                    .collect(),
            ),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct BybitRestCall {
    endpoint: BybitEndpoint,
    method: BybitHttpMethod,
    market_type: v1::MarketType,
    parameters: Vec<(String, BybitParameterValue)>,
    work_class: RestWorkClass,
}

impl fmt::Debug for BybitRestCall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BybitRestCall")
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

impl BybitRestCall {
    pub(super) fn new(
        endpoint: BybitEndpoint,
        method: BybitHttpMethod,
        market_type: v1::MarketType,
        parameters: Vec<(String, BybitParameterValue)>,
        work_class: RestWorkClass,
    ) -> Self {
        Self {
            endpoint,
            method,
            market_type,
            parameters,
            work_class,
        }
    }

    #[must_use]
    pub const fn endpoint(&self) -> BybitEndpoint {
        self.endpoint
    }

    #[must_use]
    pub const fn method(&self) -> BybitHttpMethod {
        self.method
    }

    #[must_use]
    pub const fn market_type(&self) -> v1::MarketType {
        self.market_type
    }

    #[must_use]
    pub fn parameters(&self) -> &[(String, BybitParameterValue)] {
        &self.parameters
    }

    #[must_use]
    pub const fn work_class(&self) -> RestWorkClass {
        self.work_class
    }

    #[must_use]
    pub const fn weight(&self) -> u32 {
        1
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum BybitExecutionCodecError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error("Bybit execution request names another venue")]
    WrongVenue,
    #[error("Bybit does not support this wallet/market operation: {0}")]
    Unsupported(&'static str),
    #[error("Bybit request is missing a field validated as required: {0}")]
    MissingField(&'static str),
    #[error("Bybit timestamps must be nonnegative integral milliseconds")]
    InvalidTimestamp,
}

pub struct BybitExecutionCodec;

impl BybitExecutionCodec {
    pub fn get_api_key_information(
        market_type: v1::MarketType,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        if !matches!(market_type, v1::MarketType::Spot | v1::MarketType::Futures) {
            return Err(BybitExecutionCodecError::Unsupported(
                "API-key information requires a concrete market",
            ));
        }
        Ok(read_call(
            BybitEndpoint::ApiKeyInformation,
            market_type,
            Vec::new(),
        ))
    }

    pub fn place_order(
        request: &v1::PlaceOrderRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_compatible_scope(scope, instrument)?;
        let mut parameters = vec![
            text("category", category(market)),
            text("symbol", &instrument.venue_symbol),
            text("side", order_side(request.side)?),
        ];
        let order_type = v1::OrderType::try_from(request.order_type)
            .map_err(|_| BybitExecutionCodecError::Unsupported("unknown order type"))?;
        // The venue serves one margin mode for the account, so a stated
        // choice is a mode this adapter cannot honour.
        if request.margin_mode != v1::MarginMode::Unspecified as i32 {
            return Err(BybitExecutionCodecError::Unsupported(
                "explicit margin mode",
            ));
        }
        match order_type {
            v1::OrderType::Limit => {
                parameters.push(text("orderType", "Limit"));
                parameters.push(text(
                    "timeInForce",
                    execution_constraint(request.execution_constraint)?,
                ));
                parameters.push(text("qty", &base_quantity(request.size.as_ref())?));
                parameters.push(text(
                    "price",
                    &format_venue_decimal(
                        request
                            .price
                            .as_ref()
                            .ok_or(BybitExecutionCodecError::MissingField("price"))?,
                    )?,
                ));
            }
            v1::OrderType::Market => {
                parameters.push(text("orderType", "Market"));
                parameters.push(text("qty", &base_quantity(request.size.as_ref())?));
                if market == v1::MarketType::Spot {
                    parameters.push(text("marketUnit", "baseCoin"));
                }
            }
            unsupported @ (v1::OrderType::OptimalLimitIoc | v1::OrderType::Unspecified) => {
                return Err(BybitExecutionCodecError::Unsupported(
                    unsupported_order_type(unsupported),
                ));
            }
        }
        parameters.push(text("orderLinkId", &request.client_order_id));
        if request.reduce_only {
            if market == v1::MarketType::Spot {
                return Err(BybitExecutionCodecError::Unsupported(
                    "reduce-only spot order",
                ));
            }
            if market == v1::MarketType::Futures {
                parameters.push(("reduceOnly".to_owned(), BybitParameterValue::Bool(true)));
            }
        }
        match position_side(request.position_side)? {
            Some(value) if market == v1::MarketType::Futures => parameters.push((
                "positionIdx".to_owned(),
                BybitParameterValue::Unsigned(value),
            )),
            Some(_) => {
                return Err(BybitExecutionCodecError::Unsupported(
                    "hedge position side on spot",
                ));
            }
            None => {}
        }
        if margin_borrow(scope, request.margin_side_effect)? {
            parameters.push(("isLeverage".to_owned(), BybitParameterValue::Unsigned(1)));
        }
        Ok(call(
            BybitEndpoint::OrderCreate,
            BybitHttpMethod::Post,
            market,
            parameters,
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    pub fn cancel_order(
        request: &v1::CancelOrderRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let order = request
            .order
            .as_ref()
            .ok_or(BybitExecutionCodecError::MissingField("order"))?;
        let scope = required_scope(order.account_scope.as_ref())?;
        let instrument = required_instrument(order.instrument.as_ref())?;
        let market = require_compatible_scope(scope, instrument)?;
        let mut parameters = vec![
            text("category", category(market)),
            text("symbol", &instrument.venue_symbol),
        ];
        push_order_selector(&mut parameters, order)?;
        Ok(call(
            BybitEndpoint::OrderCancel,
            BybitHttpMethod::Post,
            market,
            parameters,
            RestWorkClass::CancelRiskReduction,
        ))
    }

    pub fn cancel_all_orders(
        request: &v1::CancelAllOrdersRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_compatible_scope(scope, instrument)?;
        Ok(call(
            BybitEndpoint::OrderCancelAll,
            BybitHttpMethod::Post,
            market,
            vec![
                text("category", category(market)),
                text("symbol", &instrument.venue_symbol),
            ],
            RestWorkClass::CancelRiskReduction,
        ))
    }

    pub fn get_order(
        request: &v1::GetOrderRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let order = request
            .order
            .as_ref()
            .ok_or(BybitExecutionCodecError::MissingField("order"))?;
        let scope = required_scope(order.account_scope.as_ref())?;
        let instrument = required_instrument(order.instrument.as_ref())?;
        let market = require_compatible_scope(scope, instrument)?;
        let mut parameters = vec![
            text("category", category(market)),
            text("symbol", &instrument.venue_symbol),
        ];
        push_order_selector(&mut parameters, order)?;
        Ok(read_call(BybitEndpoint::OrderRealtime, market, parameters))
    }

    /// The venue's own order history, which retains the terminal orders the
    /// realtime list no longer reports.
    pub fn get_order_history_page(
        request: &v1::GetOrderRequest,
        cursor: Option<&str>,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let order = request
            .order
            .as_ref()
            .ok_or(BybitExecutionCodecError::MissingField("order"))?;
        let scope = required_scope(order.account_scope.as_ref())?;
        let instrument = required_instrument(order.instrument.as_ref())?;
        let market = require_compatible_scope(scope, instrument)?;
        let mut parameters = vec![
            text("category", category(market)),
            text("symbol", &instrument.venue_symbol),
            (
                "limit".to_owned(),
                BybitParameterValue::Unsigned(BYBIT_ORDER_HISTORY_PAGE_LIMIT),
            ),
        ];
        push_order_selector(&mut parameters, order)?;
        if let Some(cursor) = cursor.filter(|value| !value.is_empty()) {
            parameters.push(text("cursor", cursor));
        }
        Ok(read_call(BybitEndpoint::OrderHistory, market, parameters))
    }

    pub fn get_open_orders_page(
        request: &v1::GetOpenOrdersRequest,
        cursor: Option<&str>,
        settlement_asset: Option<&str>,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let market = Self::open_orders_market(request)?;
        let mut parameters = vec![
            text("category", category(market)),
            (
                "limit".to_owned(),
                BybitParameterValue::Unsigned(BYBIT_OPEN_ORDERS_PAGE_LIMIT),
            ),
            ("openOnly".to_owned(), BybitParameterValue::Unsigned(0)),
        ];
        if let Some(instrument) = &request.instrument {
            parameters.push(text("symbol", &instrument.venue_symbol));
        } else if market == v1::MarketType::Futures {
            parameters.push(text(
                "settleCoin",
                settlement_asset.ok_or(BybitExecutionCodecError::MissingField("settleCoin"))?,
            ));
        }
        if let Some(cursor) = cursor.filter(|value| !value.is_empty()) {
            parameters.push(text("cursor", cursor));
        }
        Ok(read_call(BybitEndpoint::OrderRealtime, market, parameters))
    }

    pub fn open_orders_market(
        request: &v1::GetOpenOrdersRequest,
    ) -> Result<v1::MarketType, BybitExecutionCodecError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        market_for_scope_and_optional_instrument(scope, request.instrument.as_ref())
    }

    pub fn get_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        require_supported_wallet(scope)?;
        Ok(read_call(
            BybitEndpoint::WalletBalance,
            market_for_wallet(scope)?,
            vec![text("accountType", "UNIFIED")],
        ))
    }

    pub fn get_balances(
        request: &v1::GetBalancesRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        require_supported_wallet(scope)?;
        let mut parameters = vec![text("accountType", "UNIFIED")];
        if !request.assets.is_empty() {
            parameters.push(text("coin", &request.assets.join(",")));
        }
        Ok(read_call(
            BybitEndpoint::WalletBalance,
            market_for_wallet(scope)?,
            parameters,
        ))
    }

    pub fn validate_positions(
        request: &v1::GetPositionsRequest,
    ) -> Result<(), BybitExecutionCodecError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        if !matches!(
            wallet(scope)?,
            v1::WalletKind::Futures | v1::WalletKind::Unified
        ) {
            return Err(BybitExecutionCodecError::Unsupported(
                "Bybit positions require the futures or unified wallet",
            ));
        }
        if let Some(instrument) = &request.instrument {
            require_instrument_market(instrument, v1::MarketType::Futures)?;
        }
        Ok(())
    }

    pub fn get_positions_page(
        request: &v1::GetPositionsRequest,
        cursor: Option<&str>,
        settlement_asset: Option<&str>,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        Self::validate_positions(request)?;
        let mut parameters = vec![text("category", "linear")];
        if let Some(instrument) = &request.instrument {
            parameters.push(text("symbol", &instrument.venue_symbol));
        } else {
            parameters.push(text(
                "settleCoin",
                settlement_asset.ok_or(BybitExecutionCodecError::MissingField("settleCoin"))?,
            ));
        }
        if let Some(cursor) = cursor {
            parameters.push(text("cursor", cursor));
        }
        Ok(read_call(
            BybitEndpoint::PositionList,
            v1::MarketType::Futures,
            parameters,
        ))
    }

    pub fn get_fills_page(
        request: &v1::GetFillsRequest,
        cursor: Option<&str>,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_compatible_scope(scope, instrument)?;
        let mut parameters = vec![
            text("category", category(market)),
            text("symbol", &instrument.venue_symbol),
            (
                "limit".to_owned(),
                BybitParameterValue::Unsigned(request.limit.min(BYBIT_EXECUTION_PAGE_LIMIT)),
            ),
        ];
        if let Some(order_id) = &request.exchange_order_id {
            parameters.push(text("orderId", order_id));
        }
        if let Some(client_order_id) = &request.client_order_id {
            parameters.push(text("orderLinkId", client_order_id));
        }
        if let Some(end) = &request.end_time_exclusive {
            parameters.push(text("endTime", &timestamp_milliseconds(end)?.to_string()));
        }
        if let Some(start_time) = &request.start_time {
            parameters.push(text(
                "startTime",
                &timestamp_milliseconds(start_time)?.to_string(),
            ));
        }
        if let Some(cursor) = cursor.filter(|value| !value.is_empty()) {
            parameters.push(text("cursor", cursor));
        }
        Ok(read_call(BybitEndpoint::ExecutionList, market, parameters))
    }

    pub fn funding_income_windows(
        request: &v1::GetFundingIncomeRequest,
    ) -> Result<impl Iterator<Item = (i64, i64)>, BybitExecutionCodecError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        if !matches!(
            wallet(scope)?,
            v1::WalletKind::Futures | v1::WalletKind::Unified
        ) {
            return Err(BybitExecutionCodecError::Unsupported(
                "Bybit funding income requires the futures or unified wallet",
            ));
        }
        require_instrument_market(
            required_instrument(request.instrument.as_ref())?,
            v1::MarketType::Futures,
        )?;
        let start_ms = timestamp_milliseconds(
            request
                .start_time
                .as_ref()
                .ok_or(BybitExecutionCodecError::MissingField("start_time"))?,
        )?;
        let end_ms = timestamp_milliseconds(
            request
                .end_time_inclusive
                .as_ref()
                .ok_or(BybitExecutionCodecError::MissingField("end_time_inclusive"))?,
        )?;
        let window_end =
            move |start: i64| start + (end_ms - start).min(super::account_history::WEEK_MS);
        Ok(std::iter::successors(
            Some((start_ms, window_end(start_ms))),
            move |&(_, end)| (end < end_ms).then(|| (end + 1, window_end(end + 1))),
        ))
    }

    pub fn get_funding_income_page(
        settlement_asset: &str,
        start_ms: i64,
        end_ms: i64,
        cursor: Option<&str>,
    ) -> BybitRestCall {
        let mut parameters = vec![
            text("accountType", "UNIFIED"),
            text("category", "linear"),
            text("currency", settlement_asset),
            text("type", "SETTLEMENT"),
            text("startTime", &start_ms.to_string()),
            text("endTime", &end_ms.to_string()),
            (
                "limit".to_owned(),
                BybitParameterValue::Unsigned(BYBIT_FUNDING_INCOME_PAGE_LIMIT),
            ),
        ];
        if let Some(cursor) = cursor.filter(|value| !value.is_empty()) {
            parameters.push(text("cursor", cursor));
        }
        read_call(
            BybitEndpoint::AccountTransactionLog,
            v1::MarketType::Futures,
            parameters,
        )
    }

    /// The public instrument rules of one symbol; an unsigned read.
    pub fn instrument_info(
        instrument: &v1::InstrumentIdentity,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let instrument = required_instrument(Some(instrument))?;
        let market = v1::MarketType::try_from(instrument.market_type)
            .ok()
            .filter(|market| *market != v1::MarketType::Unspecified)
            .ok_or(BybitExecutionCodecError::Unsupported("unknown market type"))?;
        Ok(read_call(
            BybitEndpoint::InstrumentsInfo,
            market,
            vec![
                text("category", category(market)),
                text("symbol", &instrument.venue_symbol),
            ],
        ))
    }

    pub fn linear_catalog_page(cursor: Option<&str>) -> BybitRestCall {
        let mut parameters = vec![
            text("category", "linear"),
            ("limit".to_owned(), BybitParameterValue::Unsigned(1_000)),
        ];
        if let Some(cursor) = cursor.filter(|value| !value.is_empty()) {
            parameters.push(text("cursor", cursor));
        }
        read_call(
            BybitEndpoint::InstrumentsInfo,
            v1::MarketType::Futures,
            parameters,
        )
    }

    pub fn get_fee_rates(
        request: &v1::GetFeeRatesRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_compatible_scope(scope, instrument)?;
        Ok(read_call(
            BybitEndpoint::FeeRate,
            market,
            vec![
                text("category", category(market)),
                text("symbol", &instrument.venue_symbol),
            ],
        ))
    }

    pub fn mutate_loan(
        request: &v1::LoanMutationRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        require_cross_margin_wallet(required_scope(request.account_scope.as_ref())?)?;
        let amount = format_venue_decimal(
            request
                .amount
                .as_ref()
                .ok_or(BybitExecutionCodecError::MissingField("amount"))?,
        )?;
        let action = v1::LoanAction::try_from(request.action)
            .map_err(|_| BybitExecutionCodecError::Unsupported("unknown loan action"))?;
        let (endpoint, mut parameters, work_class) = match action {
            v1::LoanAction::Borrow => (
                BybitEndpoint::ManualBorrow,
                vec![text("coin", &request.asset), text("amount", &amount)],
                RestWorkClass::RiskIncreasingEntry,
            ),
            v1::LoanAction::Repay => (
                BybitEndpoint::ManualRepayWithoutConversion,
                vec![text("coin", &request.asset), text("amount", &amount)],
                RestWorkClass::CancelRiskReduction,
            ),
            v1::LoanAction::Unspecified => {
                return Err(BybitExecutionCodecError::Unsupported(
                    "unspecified loan action",
                ));
            }
        };
        if action == v1::LoanAction::Repay {
            parameters.push(text("repaymentType", "FLEXIBLE"));
        }
        Ok(call(
            endpoint,
            BybitHttpMethod::Post,
            v1::MarketType::Spot,
            parameters,
            work_class,
        ))
    }

    pub fn get_borrow_capacity(
        request: &v1::GetBorrowCapacityRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        require_cross_margin_wallet(required_scope(request.account_scope.as_ref())?)?;
        Ok(read_call(
            BybitEndpoint::MaxBorrowable,
            v1::MarketType::Spot,
            vec![text("currency", &request.asset)],
        ))
    }

    pub fn get_borrow_interest(
        request: &v1::GetBorrowInterestRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        Self::get_borrow_interest_page(request, None)
    }

    pub fn get_borrow_interest_page(
        request: &v1::GetBorrowInterestRequest,
        cursor: Option<&str>,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let windows = Self::borrow_interest_windows(request)?;
        if windows.len() != 1 {
            return Err(BybitExecutionCodecError::Unsupported(
                "Bybit borrow-history pages require a single venue time window",
            ));
        }
        let (start_ms, end_exclusive_ms) = windows[0];
        Self::get_borrow_interest_window_page(request, start_ms, end_exclusive_ms, cursor)
    }

    pub fn borrow_interest_windows(
        request: &v1::GetBorrowInterestRequest,
    ) -> Result<Vec<(i64, i64)>, BybitExecutionCodecError> {
        require_cross_margin_wallet(required_scope(request.account_scope.as_ref())?)?;
        let start_ms = timestamp_milliseconds(
            request
                .start_time
                .as_ref()
                .ok_or(BybitExecutionCodecError::MissingField("start_time"))?,
        )?;
        let end_exclusive_ms = timestamp_milliseconds(
            request
                .end_time_exclusive
                .as_ref()
                .ok_or(BybitExecutionCodecError::MissingField("end_time_exclusive"))?,
        )?;
        if end_exclusive_ms <= start_ms {
            return Err(BybitExecutionCodecError::InvalidTimestamp);
        }
        let range_ms = end_exclusive_ms - start_ms;
        let window_count = ((range_ms - 1) / BYBIT_BORROW_HISTORY_WINDOW_MS) + 1;
        if window_count > BYBIT_BORROW_HISTORY_MAX_WINDOWS {
            return Err(BybitExecutionCodecError::Unsupported(
                "Bybit borrow history exceeds the venue retention range",
            ));
        }
        let mut windows = Vec::with_capacity(
            usize::try_from(window_count)
                .map_err(|_| BybitExecutionCodecError::InvalidTimestamp)?,
        );
        let mut window_start_ms = start_ms;
        while window_start_ms < end_exclusive_ms {
            let window_end_exclusive_ms = window_start_ms
                .saturating_add(BYBIT_BORROW_HISTORY_WINDOW_MS)
                .min(end_exclusive_ms);
            windows.push((window_start_ms, window_end_exclusive_ms));
            window_start_ms = window_end_exclusive_ms;
        }
        Ok(windows)
    }

    pub fn get_borrow_interest_window_page(
        request: &v1::GetBorrowInterestRequest,
        start_ms: i64,
        end_exclusive_ms: i64,
        cursor: Option<&str>,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        let windows = Self::borrow_interest_windows(request)?;
        let exact_window = windows
            .iter()
            .any(|window| *window == (start_ms, end_exclusive_ms));
        if !exact_window {
            return Err(BybitExecutionCodecError::InvalidTimestamp);
        }
        let end_inclusive_ms = end_exclusive_ms
            .checked_sub(1)
            .ok_or(BybitExecutionCodecError::InvalidTimestamp)?;
        let mut parameters = vec![
            text("currency", &request.asset),
            text("startTime", &start_ms.to_string()),
            text("endTime", &end_inclusive_ms.to_string()),
            (
                "limit".to_owned(),
                BybitParameterValue::Unsigned(BYBIT_BORROW_HISTORY_PAGE_LIMIT),
            ),
        ];
        if let Some(cursor) = cursor.filter(|value| !value.is_empty()) {
            parameters.push(text("cursor", cursor));
        }
        Ok(read_call(
            BybitEndpoint::BorrowHistory,
            v1::MarketType::Spot,
            parameters,
        ))
    }

    /// A move between two account types the venue keeps apart. A move inside
    /// the Unified Trading Account crosses no venue account type; Bybit has no
    /// transfer for it and EXI refuses it.
    pub fn transfer(
        request: &v1::TransferRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        require_bybit_account(
            request
                .account
                .as_ref()
                .ok_or(BybitExecutionCodecError::MissingField("account"))?,
        )?;
        let source = v1::WalletKind::try_from(request.source_wallet)
            .map_err(|_| BybitExecutionCodecError::Unsupported("unknown source wallet"))?;
        let destination = v1::WalletKind::try_from(request.destination_wallet)
            .map_err(|_| BybitExecutionCodecError::Unsupported("unknown destination wallet"))?;
        let from_account_type = transfer_account_type(source)
            .ok_or(BybitExecutionCodecError::Unsupported("Bybit source wallet"))?;
        let to_account_type = transfer_account_type(destination).ok_or(
            BybitExecutionCodecError::Unsupported("Bybit destination wallet"),
        )?;
        if from_account_type == to_account_type {
            return Err(BybitExecutionCodecError::Unsupported(
                "both wallets are the Bybit Unified Trading Account",
            ));
        }
        let amount = format_venue_decimal(
            request
                .amount
                .as_ref()
                .ok_or(BybitExecutionCodecError::MissingField("amount"))?,
        )?;
        Ok(call(
            BybitEndpoint::InterTransfer,
            BybitHttpMethod::Post,
            v1::MarketType::Spot,
            vec![
                text(
                    "transferId",
                    &transfer_id(mutation_command_id(request.mutation.as_ref())?),
                ),
                text("coin", &request.asset),
                text("amount", &amount),
                text("fromAccountType", from_account_type),
                text("toAccountType", to_account_type),
            ],
            RestWorkClass::RiskIncreasingEntry,
        ))
    }

    /// One internal transfer of the account's own history, by the venue's
    /// transfer id. The read names no market: it reports the account types the
    /// transfer moved between, which a caller reads as wallets.
    pub fn get_transfer(
        request: &v1::GetTransferRequest,
    ) -> Result<BybitRestCall, BybitExecutionCodecError> {
        require_bybit_account(
            request
                .account
                .as_ref()
                .ok_or(BybitExecutionCodecError::MissingField("account"))?,
        )?;
        let Some(v1::get_transfer_request::TransferId::ExchangeTransferId(transfer_id)) =
            request.transfer_id.as_ref()
        else {
            return Err(BybitExecutionCodecError::MissingField("transfer_id"));
        };
        Ok(read_call(
            BybitEndpoint::InterTransferList,
            v1::MarketType::Spot,
            vec![text("transferId", transfer_id)],
        ))
    }
}

fn call(
    endpoint: BybitEndpoint,
    method: BybitHttpMethod,
    market_type: v1::MarketType,
    parameters: Vec<(String, BybitParameterValue)>,
    work_class: RestWorkClass,
) -> BybitRestCall {
    BybitRestCall::new(endpoint, method, market_type, parameters, work_class)
}

pub(super) fn read_call(
    endpoint: BybitEndpoint,
    market_type: v1::MarketType,
    parameters: Vec<(String, BybitParameterValue)>,
) -> BybitRestCall {
    call(
        endpoint,
        BybitHttpMethod::Get,
        market_type,
        parameters,
        RestWorkClass::Reconciliation,
    )
}

pub(super) fn text(name: &str, value: &str) -> (String, BybitParameterValue) {
    (name.to_owned(), BybitParameterValue::Text(value.to_owned()))
}

pub(super) fn required_scope(
    scope: Option<&v1::ExecutionAccountScope>,
) -> Result<&v1::ExecutionAccountScope, BybitExecutionCodecError> {
    let scope = scope.ok_or(BybitExecutionCodecError::MissingField("account_scope"))?;
    require_bybit_account(
        scope
            .account
            .as_ref()
            .ok_or(BybitExecutionCodecError::MissingField("scope.account"))?,
    )?;
    Ok(scope)
}

pub(super) fn required_instrument(
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<&v1::InstrumentIdentity, BybitExecutionCodecError> {
    let instrument = instrument.ok_or(BybitExecutionCodecError::MissingField("instrument"))?;
    if instrument.venue != v1::ExiVenue::Bybit as i32 {
        return Err(BybitExecutionCodecError::WrongVenue);
    }
    Ok(instrument)
}

fn require_bybit_account(account: &v1::AccountIdentity) -> Result<(), BybitExecutionCodecError> {
    if account.venue != v1::ExiVenue::Bybit as i32 {
        return Err(BybitExecutionCodecError::WrongVenue);
    }
    Ok(())
}

fn wallet(scope: &v1::ExecutionAccountScope) -> Result<v1::WalletKind, BybitExecutionCodecError> {
    v1::WalletKind::try_from(scope.wallet)
        .map_err(|_| BybitExecutionCodecError::Unsupported("unknown wallet kind"))
}

fn require_supported_wallet(
    scope: &v1::ExecutionAccountScope,
) -> Result<(), BybitExecutionCodecError> {
    match wallet(scope)? {
        v1::WalletKind::Spot
        | v1::WalletKind::Futures
        | v1::WalletKind::CrossMargin
        | v1::WalletKind::Unified => Ok(()),
        v1::WalletKind::Funding => Err(BybitExecutionCodecError::Unsupported(
            "Bybit funding wallet",
        )),
        v1::WalletKind::Unspecified => Err(BybitExecutionCodecError::Unsupported(
            "unspecified wallet kind",
        )),
    }
}

fn require_cross_margin_wallet(
    scope: &v1::ExecutionAccountScope,
) -> Result<(), BybitExecutionCodecError> {
    if wallet(scope)? != v1::WalletKind::CrossMargin {
        return Err(BybitExecutionCodecError::Unsupported(
            "Bybit manual loans require the cross-margin wallet",
        ));
    }
    Ok(())
}

pub(super) fn require_compatible_scope(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
) -> Result<v1::MarketType, BybitExecutionCodecError> {
    let market = v1::MarketType::try_from(instrument.market_type)
        .map_err(|_| BybitExecutionCodecError::Unsupported("unknown market type"))?;
    let compatible = match wallet(scope)? {
        v1::WalletKind::Spot | v1::WalletKind::CrossMargin => market == v1::MarketType::Spot,
        v1::WalletKind::Futures => market == v1::MarketType::Futures,
        v1::WalletKind::Unified => matches!(market, v1::MarketType::Spot | v1::MarketType::Futures),
        v1::WalletKind::Funding | v1::WalletKind::Unspecified => false,
    };
    compatible
        .then_some(market)
        .ok_or(BybitExecutionCodecError::Unsupported(
            "Bybit wallet does not expose this instrument market",
        ))
}

fn market_for_scope_and_optional_instrument(
    scope: &v1::ExecutionAccountScope,
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<v1::MarketType, BybitExecutionCodecError> {
    match instrument {
        Some(instrument) => require_compatible_scope(scope, required_instrument(Some(instrument))?),
        None => market_for_wallet(scope),
    }
}

pub(super) fn market_for_wallet(
    scope: &v1::ExecutionAccountScope,
) -> Result<v1::MarketType, BybitExecutionCodecError> {
    match wallet(scope)? {
        v1::WalletKind::Spot | v1::WalletKind::CrossMargin | v1::WalletKind::Unified => {
            Ok(v1::MarketType::Spot)
        }
        v1::WalletKind::Futures => Ok(v1::MarketType::Futures),
        v1::WalletKind::Funding | v1::WalletKind::Unspecified => Err(
            BybitExecutionCodecError::Unsupported("Bybit wallet has no REST market scope"),
        ),
    }
}

fn require_instrument_market(
    instrument: &v1::InstrumentIdentity,
    expected: v1::MarketType,
) -> Result<(), BybitExecutionCodecError> {
    let instrument = required_instrument(Some(instrument))?;
    (instrument.market_type == expected as i32)
        .then_some(())
        .ok_or(BybitExecutionCodecError::Unsupported(
            "Bybit instrument has the wrong market type",
        ))
}

pub(super) fn category(market: v1::MarketType) -> &'static str {
    match market {
        v1::MarketType::Spot => "spot",
        v1::MarketType::Futures => "linear",
        v1::MarketType::Unspecified => unreachable!("validated Bybit market is specified"),
    }
}

fn order_side(value: i32) -> Result<&'static str, BybitExecutionCodecError> {
    match v1::OrderSide::try_from(value)
        .map_err(|_| BybitExecutionCodecError::Unsupported("unknown order side"))?
    {
        v1::OrderSide::Buy => Ok("Buy"),
        v1::OrderSide::Sell => Ok("Sell"),
        v1::OrderSide::Unspecified => Err(BybitExecutionCodecError::Unsupported(
            "unspecified order side",
        )),
    }
}

fn execution_constraint(value: Option<i32>) -> Result<&'static str, BybitExecutionCodecError> {
    match v1::OrderExecutionConstraint::try_from(value.ok_or(
        BybitExecutionCodecError::MissingField("execution_constraint"),
    )?)
    .map_err(|_| BybitExecutionCodecError::Unsupported("unknown execution constraint"))?
    {
        v1::OrderExecutionConstraint::Gtc => Ok("GTC"),
        v1::OrderExecutionConstraint::Ioc => Ok("IOC"),
        v1::OrderExecutionConstraint::Fok => Ok("FOK"),
        v1::OrderExecutionConstraint::PostOnly => Ok("PostOnly"),
        v1::OrderExecutionConstraint::Rpi | v1::OrderExecutionConstraint::Gtd => {
            Err(BybitExecutionCodecError::Unsupported(
                "execution constraint is not supported for order placement",
            ))
        }
        v1::OrderExecutionConstraint::Unspecified => Err(BybitExecutionCodecError::Unsupported(
            "unspecified execution constraint",
        )),
    }
}

pub(super) fn base_quantity(
    size: Option<&v1::OrderSize>,
) -> Result<String, BybitExecutionCodecError> {
    match size
        .and_then(|size| size.size.as_ref())
        .ok_or(BybitExecutionCodecError::MissingField("size"))?
    {
        v1::order_size::Size::BaseQuantity(value) => Ok(format_venue_decimal(value)?),
        v1::order_size::Size::QuoteQuantity(_) => Err(BybitExecutionCodecError::Unsupported(
            "Bybit execution requires base quantity",
        )),
    }
}

fn position_side(value: i32) -> Result<Option<u32>, BybitExecutionCodecError> {
    match v1::PositionSide::try_from(value)
        .map_err(|_| BybitExecutionCodecError::Unsupported("unknown position side"))?
    {
        v1::PositionSide::OneWay => Ok(None),
        v1::PositionSide::Long => Ok(Some(1)),
        v1::PositionSide::Short => Ok(Some(2)),
        v1::PositionSide::Unspecified => Err(BybitExecutionCodecError::Unsupported(
            "unspecified position side",
        )),
    }
}

fn margin_borrow(
    scope: &v1::ExecutionAccountScope,
    value: i32,
) -> Result<bool, BybitExecutionCodecError> {
    let effect = v1::MarginSideEffect::try_from(value)
        .map_err(|_| BybitExecutionCodecError::Unsupported("unknown margin side effect"))?;
    if effect != v1::MarginSideEffect::None && wallet(scope)? != v1::WalletKind::CrossMargin {
        return Err(BybitExecutionCodecError::Unsupported(
            "Bybit UTA margin side effect outside cross-margin compatibility",
        ));
    }
    match effect {
        v1::MarginSideEffect::None => Ok(false),
        v1::MarginSideEffect::MarginBuy => Ok(true),
        v1::MarginSideEffect::AutoRepay | v1::MarginSideEffect::AutoBorrowRepay => {
            Err(BybitExecutionCodecError::Unsupported(
                "Bybit orders have no automatic repayment side effect",
            ))
        }
        v1::MarginSideEffect::Unspecified => Err(BybitExecutionCodecError::Unsupported(
            "unspecified margin side effect",
        )),
    }
}

pub(super) fn push_order_selector(
    parameters: &mut Vec<(String, BybitParameterValue)>,
    order: &v1::OrderSelector,
) -> Result<(), BybitExecutionCodecError> {
    match order
        .order_id
        .as_ref()
        .ok_or(BybitExecutionCodecError::MissingField("order_id"))?
    {
        v1::order_selector::OrderId::ClientOrderId(value) => {
            parameters.push(text("orderLinkId", value));
        }
        v1::order_selector::OrderId::ExchangeOrderId(value) => {
            parameters.push(text("orderId", value));
        }
    }
    Ok(())
}

/// The venue's own account types for the internal-transfer endpoint. The
/// Unified Trading Account holds the spot, derivatives and cross-margin
/// balances EXI's Bybit wallets name, so only the funding account is a
/// different account type at the venue.
pub(super) fn transfer_account_type(wallet: v1::WalletKind) -> Option<&'static str> {
    match wallet {
        v1::WalletKind::Spot
        | v1::WalletKind::Futures
        | v1::WalletKind::CrossMargin
        | v1::WalletKind::Unified => Some("UNIFIED"),
        v1::WalletKind::Funding => Some("FUND"),
        v1::WalletKind::Unspecified => None,
    }
}

fn mutation_command_id(
    mutation: Option<&v1::MutationIdentity>,
) -> Result<&str, BybitExecutionCodecError> {
    Ok(mutation
        .ok_or(BybitExecutionCodecError::MissingField("mutation"))?
        .command_id
        .as_str())
}

/// The caller's transfer identity, in the UUID form the venue requires of
/// `transferId`: the first 16 bytes of the command id's SHA-256, shaped as an
/// RFC 4122 version-4 UUID so the same command always dispatches under one
/// identity.
pub(super) fn transfer_id(command_id: &str) -> String {
    let digest = Sha256::digest(command_id.as_bytes());
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let mut value = String::with_capacity(36);
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            value.push('-');
        }
        use std::fmt::Write as _;
        let _ = write!(value, "{byte:02x}");
    }
    value
}

fn timestamp_milliseconds(timestamp: &v1::Timestamp) -> Result<i64, BybitExecutionCodecError> {
    if timestamp.epoch_value < 0 {
        return Err(BybitExecutionCodecError::InvalidTimestamp);
    }
    let unit = v1::TimeUnit::try_from(timestamp.unit)
        .map_err(|_| BybitExecutionCodecError::InvalidTimestamp)?;
    match unit {
        v1::TimeUnit::Nanoseconds => (timestamp.epoch_value % 1_000_000 == 0)
            .then_some(timestamp.epoch_value / 1_000_000)
            .ok_or(BybitExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Microseconds => (timestamp.epoch_value % 1_000 == 0)
            .then_some(timestamp.epoch_value / 1_000)
            .ok_or(BybitExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Milliseconds => Ok(timestamp.epoch_value),
        v1::TimeUnit::Seconds => timestamp
            .epoch_value
            .checked_mul(1_000)
            .ok_or(BybitExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Unspecified => Err(BybitExecutionCodecError::InvalidTimestamp),
    }
}
