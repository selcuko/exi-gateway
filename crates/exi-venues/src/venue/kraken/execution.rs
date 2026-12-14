use super::catalog::{catalog_lookup, KrakenCatalogError, KrakenInstrument};
use crate::venue::execution_seam::unsupported_order_type;
use crate::venue::{
    compare_venue_decimals, format_venue_decimal, is_decimal_grid_aligned, multiply_venue_decimals,
    parse_venue_decimal, CatalogNotRead,
};
use crate::RestWorkClass;
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use serde_json::Value;
use thiserror::Error;

pub const KRAKEN_SPOT_HISTORY_PAGE_LIMIT: u32 = 100;
pub const KRAKEN_FUTURES_HISTORY_PAGE_LIMIT: u32 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum KrakenEndpoint {
    SpotTime,
    SpotAssetPairs,
    SpotAddOrder,
    SpotAmendOrder,
    SpotAddOrderBatch,
    SpotCancelOrderBatch,
    SpotLedgers,
    SpotCancelOrder,
    SpotOpenOrders,
    SpotClosedOrders,
    SpotQueryOrders,
    SpotBalanceEx,
    SpotTradesHistory,
    SpotTradeVolume,
    SpotWalletTransfer,
    SpotDepositStatus,
    SpotWithdrawStatus,
    SpotApiKeyInfo,
    SpotWebSocketsToken,
    FuturesSendOrder,
    FuturesEditOrder,
    FuturesBatchOrder,
    FuturesTriggers,
    FuturesAccountLog,
    FuturesLeveragePreferences,
    FuturesSubAccounts,
    FuturesCancelOrder,
    FuturesCancelAllOrders,
    FuturesOpenOrders,
    FuturesOrderHistory,
    FuturesAccounts,
    FuturesOpenPositions,
    FuturesExecutions,
    FuturesPositionHistory,
    FuturesTicker,
    FuturesInstruments,
    FuturesApiKeyCheck,
}

impl KrakenEndpoint {
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::SpotTime => "/0/public/Time",
            Self::SpotAssetPairs => "/0/public/AssetPairs",
            Self::SpotAddOrder => "/0/private/AddOrder",
            Self::SpotAmendOrder => "/0/private/AmendOrder",
            Self::SpotAddOrderBatch => "/0/private/AddOrderBatch",
            Self::SpotCancelOrderBatch => "/0/private/CancelOrderBatch",
            Self::SpotLedgers => "/0/private/Ledgers",
            Self::SpotCancelOrder => "/0/private/CancelOrder",
            Self::SpotOpenOrders => "/0/private/OpenOrders",
            Self::SpotClosedOrders => "/0/private/ClosedOrders",
            Self::SpotQueryOrders => "/0/private/QueryOrders",
            Self::SpotBalanceEx => "/0/private/BalanceEx",
            Self::SpotTradesHistory => "/0/private/TradesHistory",
            Self::SpotTradeVolume => "/0/private/TradeVolume",
            Self::SpotWalletTransfer => "/0/private/WalletTransfer",
            Self::SpotDepositStatus => "/0/private/DepositStatus",
            Self::SpotWithdrawStatus => "/0/private/WithdrawStatus",
            Self::SpotApiKeyInfo => "/0/private/GetApiKeyInfo",
            Self::SpotWebSocketsToken => "/0/private/GetWebSocketsToken",
            Self::FuturesSendOrder => "/derivatives/api/v3/sendorder",
            Self::FuturesEditOrder => "/derivatives/api/v3/editorder",
            Self::FuturesBatchOrder => "/derivatives/api/v3/batchorder",
            Self::FuturesTriggers => "/api/history/v3/triggers",
            Self::FuturesAccountLog => "/api/history/v3/account-log",
            Self::FuturesLeveragePreferences => "/derivatives/api/v3/leveragepreferences",
            Self::FuturesSubAccounts => "/derivatives/api/v3/subaccounts",
            Self::FuturesCancelOrder => "/derivatives/api/v3/cancelorder",
            Self::FuturesCancelAllOrders => "/derivatives/api/v3/cancelallorders",
            Self::FuturesOpenOrders => "/derivatives/api/v3/openorders",
            Self::FuturesOrderHistory => "/api/history/v3/orders",
            Self::FuturesAccounts => "/derivatives/api/v3/accounts",
            Self::FuturesOpenPositions => "/derivatives/api/v3/openpositions",
            Self::FuturesExecutions => "/api/history/v3/executions",
            Self::FuturesPositionHistory => "/api/history/v3/positions",
            Self::FuturesTicker => "/derivatives/api/v3/tickers",
            Self::FuturesInstruments => "/derivatives/api/v3/instruments",
            Self::FuturesApiKeyCheck => "/api/auth/v1/api-keys/v3/check",
        }
    }

    #[must_use]
    pub const fn signing_path(self) -> &'static str {
        match self {
            Self::FuturesSendOrder => "/api/v3/sendorder",
            Self::FuturesEditOrder => "/api/v3/editorder",
            Self::FuturesBatchOrder => "/api/v3/batchorder",
            Self::FuturesLeveragePreferences => "/api/v3/leveragepreferences",
            Self::FuturesSubAccounts => "/api/v3/subaccounts",
            Self::FuturesCancelOrder => "/api/v3/cancelorder",
            Self::FuturesCancelAllOrders => "/api/v3/cancelallorders",
            Self::FuturesOpenOrders => "/api/v3/openorders",
            Self::FuturesAccounts => "/api/v3/accounts",
            Self::FuturesOpenPositions => "/api/v3/openpositions",
            Self::FuturesTicker => "/api/v3/tickers",
            _ => self.path(),
        }
    }

    #[must_use]
    pub const fn market_type(self) -> v1::MarketType {
        match self {
            Self::SpotTime
            | Self::SpotAssetPairs
            | Self::SpotAddOrder
            | Self::SpotAmendOrder
            | Self::SpotAddOrderBatch
            | Self::SpotCancelOrderBatch
            | Self::SpotLedgers
            | Self::SpotCancelOrder
            | Self::SpotOpenOrders
            | Self::SpotClosedOrders
            | Self::SpotQueryOrders
            | Self::SpotBalanceEx
            | Self::SpotTradesHistory
            | Self::SpotTradeVolume
            | Self::SpotWalletTransfer
            | Self::SpotDepositStatus
            | Self::SpotWithdrawStatus
            | Self::SpotApiKeyInfo
            | Self::SpotWebSocketsToken => v1::MarketType::Spot,
            _ => v1::MarketType::Futures,
        }
    }

    #[must_use]
    pub const fn signed(self) -> bool {
        !matches!(
            self,
            Self::SpotTime | Self::SpotAssetPairs | Self::FuturesTicker | Self::FuturesInstruments
        )
    }

    #[must_use]
    pub const fn counter_cost(self) -> u32 {
        match self {
            Self::SpotTradesHistory | Self::SpotClosedOrders | Self::SpotLedgers => 2,
            Self::SpotAddOrder
            | Self::SpotCancelOrder
            | Self::SpotAmendOrder
            | Self::SpotAddOrderBatch
            | Self::SpotCancelOrderBatch => 0,
            Self::SpotTime | Self::FuturesTicker => 1,
            Self::FuturesCancelAllOrders => 25,
            Self::FuturesOpenOrders | Self::FuturesAccounts | Self::FuturesOpenPositions => 2,
            Self::FuturesSendOrder
            | Self::FuturesCancelOrder
            | Self::FuturesOrderHistory
            | Self::FuturesExecutions
            | Self::FuturesPositionHistory
            | Self::FuturesApiKeyCheck
            | Self::FuturesEditOrder
            | Self::FuturesBatchOrder
            | Self::FuturesTriggers
            | Self::FuturesAccountLog
            | Self::FuturesLeveragePreferences
            | Self::FuturesSubAccounts => 10,
            _ => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KrakenHttpMethod {
    Get,
    Post,
    Put,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KrakenRestCall {
    endpoint: KrakenEndpoint,
    method: KrakenHttpMethod,
    parameters: Vec<(String, String)>,
    counter_cost: u32,
    spot_json_parameters: Option<Vec<(String, Value)>>,
}

impl KrakenRestCall {
    pub fn new<I, K, V>(
        endpoint: KrakenEndpoint,
        method: KrakenHttpMethod,
        parameters: I,
    ) -> Result<Self, KrakenExecutionCodecError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let parameters = parameters
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect::<Vec<_>>();
        let mut names = std::collections::BTreeSet::new();
        for (name, _) in &parameters {
            if name.is_empty() || !names.insert(name.clone()) {
                return Err(KrakenExecutionCodecError::InvalidParameter);
            }
        }
        Ok(Self {
            endpoint,
            method,
            parameters,
            spot_json_parameters: None,
            counter_cost: if endpoint == KrakenEndpoint::FuturesLeveragePreferences
                && method == KrakenHttpMethod::Get
            {
                2
            } else {
                endpoint.counter_cost()
            },
        })
    }

    pub(super) fn spot_json<I, K>(
        endpoint: KrakenEndpoint,
        parameters: I,
    ) -> Result<Self, KrakenExecutionCodecError>
    where
        I: IntoIterator<Item = (K, Value)>,
        K: Into<String>,
    {
        if endpoint.market_type() != v1::MarketType::Spot || !endpoint.signed() {
            return Err(KrakenExecutionCodecError::InvalidParameter);
        }
        let parameters = parameters
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect::<Vec<_>>();
        let mut names = std::collections::BTreeSet::new();
        if parameters
            .iter()
            .any(|(name, _)| name.is_empty() || !names.insert(name.clone()))
        {
            return Err(KrakenExecutionCodecError::InvalidParameter);
        }
        Ok(Self {
            endpoint,
            method: KrakenHttpMethod::Post,
            parameters: Vec::new(),
            spot_json_parameters: Some(parameters),
            counter_cost: endpoint.counter_cost(),
        })
    }

    fn empty(
        endpoint: KrakenEndpoint,
        method: KrakenHttpMethod,
    ) -> Result<Self, KrakenExecutionCodecError> {
        Self::new(endpoint, method, Vec::<(String, String)>::new())
    }

    pub(super) fn with_counter_cost(mut self, cost: u32) -> Self {
        self.counter_cost = cost;
        self
    }
    pub fn counter_cost(&self) -> u32 {
        self.counter_cost
    }
    pub(super) fn rate_pool(
        &self,
    ) -> Option<&'static crate::rest_authority::AuthenticatedRatePool> {
        matches!(
            self.endpoint,
            KrakenEndpoint::FuturesOrderHistory
                | KrakenEndpoint::FuturesExecutions
                | KrakenEndpoint::FuturesPositionHistory
                | KrakenEndpoint::FuturesTriggers
                | KrakenEndpoint::FuturesAccountLog
        )
        .then_some(&super::declaration::FUTURES_HISTORY_POOL)
    }
    #[must_use]
    pub const fn endpoint(&self) -> KrakenEndpoint {
        self.endpoint
    }

    #[must_use]
    pub const fn method(&self) -> KrakenHttpMethod {
        self.method
    }

    #[must_use]
    pub fn parameters(&self) -> &[(String, String)] {
        &self.parameters
    }

    #[must_use]
    pub fn spot_json_parameters(&self) -> Option<&[(String, Value)]> {
        self.spot_json_parameters.as_deref()
    }

    #[must_use]
    pub const fn work_class(&self) -> RestWorkClass {
        match self.endpoint {
            KrakenEndpoint::SpotTime | KrakenEndpoint::FuturesTicker => {
                RestWorkClass::ClockCorrectness
            }
            KrakenEndpoint::SpotWebSocketsToken => RestWorkClass::PrivateSessionMaintenance,
            KrakenEndpoint::SpotCancelOrder
            | KrakenEndpoint::FuturesCancelOrder
            | KrakenEndpoint::FuturesCancelAllOrders
            | KrakenEndpoint::SpotCancelOrderBatch => RestWorkClass::CancelRiskReduction,
            KrakenEndpoint::SpotAddOrder
            | KrakenEndpoint::FuturesSendOrder
            | KrakenEndpoint::SpotAmendOrder
            | KrakenEndpoint::FuturesEditOrder
            | KrakenEndpoint::SpotAddOrderBatch
            | KrakenEndpoint::FuturesBatchOrder => RestWorkClass::RiskIncreasingEntry,
            _ => RestWorkClass::Reconciliation,
        }
    }
}

#[derive(Debug, Error)]
pub enum KrakenExecutionCodecError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Catalog(#[from] KrakenCatalogError),
    #[error(transparent)]
    Decimal(#[from] crate::venue::VenueDecimalError),
    #[error("Kraken execution request omitted {0}")]
    MissingField(&'static str),
    #[error("Kraken execution request targets the wrong venue or market")]
    WrongScope,
    #[error("Kraken execution request uses unsupported semantics: {0}")]
    Unsupported(&'static str),
    #[error("Kraken execution request contains an invalid parameter")]
    InvalidParameter,
    #[error("Kraken execution request violates catalog field {0}")]
    CatalogFilter(&'static str),
    #[error("Kraken execution timestamp is invalid")]
    InvalidTimestamp,
}

pub struct KrakenExecutionCodec;

impl KrakenExecutionCodec {
    pub(super) fn leverage_preference(
        instrument: &v1::InstrumentIdentity,
        leverage: Option<&v1::ExactDecimal>,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        let metadata = metadata(instrument)?;
        if instrument.market_type != v1::MarketType::Futures as i32
            || metadata.instrument_type != "flexible_futures"
        {
            return Err(KrakenExecutionCodecError::Unsupported(
                "leverage preferences serve multi-collateral futures only",
            ));
        }
        let mut parameters = vec![("symbol", metadata.native_symbol.clone())];
        if let Some(value) = leverage {
            parameters.push(("maxLeverage", format_venue_decimal(value)?));
        }
        KrakenRestCall::new(
            KrakenEndpoint::FuturesLeveragePreferences,
            KrakenHttpMethod::Put,
            parameters,
        )
    }
    pub fn server_time() -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        KrakenRestCall::empty(KrakenEndpoint::SpotTime, KrakenHttpMethod::Get)
    }

    pub fn place_order(
        request: &v1::PlaceOrderRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_contract()?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_instrument(instrument)?;
        require_scope(request.account_scope.as_ref(), market)?;
        let metadata = metadata(instrument)?;
        let symbol = metadata.native_symbol.clone();
        let quantity_value = base_quantity_value(request.size.as_ref())?;
        validate_quantity(&metadata, quantity_value)?;
        let quantity = format_venue_decimal(quantity_value)?;
        let side = order_side(request.side)?;
        let order_type = v1::OrderType::try_from(request.order_type)
            .map_err(|_| KrakenExecutionCodecError::Unsupported("order type"))?;
        if request.margin_side_effect != v1::MarginSideEffect::None as i32 {
            return Err(KrakenExecutionCodecError::Unsupported(
                "explicit margin side effects",
            ));
        }
        // The venue serves one margin mode for the account, so a stated
        // choice is a mode this adapter cannot honour.
        if request.margin_mode != v1::MarginMode::Unspecified as i32 {
            return Err(KrakenExecutionCodecError::Unsupported(
                "explicit margin mode",
            ));
        }
        match market {
            v1::MarketType::Spot => {
                if request.reduce_only {
                    return Err(KrakenExecutionCodecError::Unsupported(
                        "reduce-only Spot order",
                    ));
                }
                let mut parameters = vec![
                    ("pair", symbol),
                    ("type", side.to_owned()),
                    ("volume", quantity),
                    ("cl_ord_id", request.client_order_id.clone()),
                ];
                match order_type {
                    v1::OrderType::Limit => {
                        let price = request
                            .price
                            .as_ref()
                            .ok_or(KrakenExecutionCodecError::MissingField("price"))?;
                        validate_price(&metadata, price, quantity_value)?;
                        parameters.push(("ordertype", "limit".to_owned()));
                        parameters.push(("price", format_venue_decimal(price)?));
                    }
                    v1::OrderType::Market => {
                        if request.price.is_some() {
                            return Err(KrakenExecutionCodecError::Unsupported(
                                "price on market order",
                            ));
                        }
                        parameters.push(("ordertype", "market".to_owned()));
                    }
                    unsupported => {
                        return Err(KrakenExecutionCodecError::Unsupported(
                            unsupported_order_type(unsupported),
                        ));
                    }
                }
                append_spot_execution_constraint(&mut parameters, request.execution_constraint)?;
                KrakenRestCall::new(
                    KrakenEndpoint::SpotAddOrder,
                    KrakenHttpMethod::Post,
                    parameters,
                )
            }
            v1::MarketType::Futures => {
                if request.position_side != v1::PositionSide::OneWay as i32 {
                    return Err(KrakenExecutionCodecError::Unsupported(
                        "hedged position side",
                    ));
                }
                let order_type = futures_order_type(order_type, request.execution_constraint)?;
                let mut parameters = vec![
                    ("orderType", order_type.to_owned()),
                    ("symbol", symbol),
                    ("side", side.to_owned()),
                    ("size", quantity),
                    ("cliOrdId", request.client_order_id.clone()),
                    ("reduceOnly", request.reduce_only.to_string()),
                ];
                if order_type != "mkt" {
                    let price = request
                        .price
                        .as_ref()
                        .ok_or(KrakenExecutionCodecError::MissingField("price"))?;
                    validate_price(&metadata, price, quantity_value)?;
                    parameters.push(("limitPrice", format_venue_decimal(price)?));
                } else if request.price.is_some() {
                    return Err(KrakenExecutionCodecError::Unsupported(
                        "price on market order",
                    ));
                }
                KrakenRestCall::new(
                    KrakenEndpoint::FuturesSendOrder,
                    KrakenHttpMethod::Post,
                    parameters,
                )
            }
            v1::MarketType::Unspecified => unreachable!(),
        }
    }

    pub fn cancel_order(
        request: &v1::CancelOrderRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_contract()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KrakenExecutionCodecError::MissingField("order"))?;
        selector_call(
            selector,
            KrakenEndpoint::SpotCancelOrder,
            KrakenEndpoint::FuturesCancelOrder,
        )
    }

    pub fn get_order(
        request: &v1::GetOrderRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KrakenExecutionCodecError::MissingField("order"))?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        let market = require_instrument(instrument)?;
        require_scope(selector.account_scope.as_ref(), market)?;
        match (market, selector.order_id.as_ref()) {
            (
                v1::MarketType::Spot,
                Some(v1::order_selector::OrderId::ClientOrderId(client_order_id)),
            ) => KrakenRestCall::new(
                KrakenEndpoint::SpotOpenOrders,
                KrakenHttpMethod::Post,
                [("cl_ord_id", client_order_id.clone())],
            ),
            (v1::MarketType::Spot, _) => selector_call(
                selector,
                KrakenEndpoint::SpotQueryOrders,
                KrakenEndpoint::FuturesOrderHistory,
            ),
            (v1::MarketType::Futures, _) => Self::futures_order_history_page(request, None),
            (v1::MarketType::Unspecified, _) => unreachable!(),
        }
    }

    pub fn futures_order_history_page(
        request: &v1::GetOrderRequest,
        continuation: Option<&str>,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KrakenExecutionCodecError::MissingField("order"))?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        if require_instrument(instrument)? != v1::MarketType::Futures {
            return Err(KrakenExecutionCodecError::WrongScope);
        }
        require_scope(selector.account_scope.as_ref(), v1::MarketType::Futures)?;
        let mut parameters = vec![
            ("sort", "desc".to_owned()),
            ("count", KRAKEN_FUTURES_HISTORY_PAGE_LIMIT.to_string()),
            ("tradeable", native_symbol(instrument)?),
        ];
        if let Some(continuation) = continuation {
            let token = continuation
                .strip_prefix("continuation:")
                .filter(|value| !value.is_empty())
                .ok_or(KrakenExecutionCodecError::InvalidParameter)?;
            parameters.push(("continuation_token", token.to_owned()));
        }
        KrakenRestCall::new(
            KrakenEndpoint::FuturesOrderHistory,
            KrakenHttpMethod::Get,
            parameters,
        )
    }

    pub fn closed_order_for_client(
        request: &v1::GetOrderRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KrakenExecutionCodecError::MissingField("order"))?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        if require_instrument(instrument)? != v1::MarketType::Spot {
            return Err(KrakenExecutionCodecError::WrongScope);
        }
        require_scope(selector.account_scope.as_ref(), v1::MarketType::Spot)?;
        let client_order_id = match selector.order_id.as_ref() {
            Some(v1::order_selector::OrderId::ClientOrderId(value)) => value,
            _ => return Err(KrakenExecutionCodecError::InvalidParameter),
        };
        KrakenRestCall::new(
            KrakenEndpoint::SpotClosedOrders,
            KrakenHttpMethod::Post,
            [("cl_ord_id", client_order_id.clone())],
        )
    }

    pub fn spot_query_orders_by_exchange_ids(
        exchange_order_ids: &[String],
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        if exchange_order_ids.is_empty() || exchange_order_ids.len() > 50 {
            return Err(KrakenExecutionCodecError::InvalidParameter);
        }
        if exchange_order_ids
            .iter()
            .any(|value| value.trim().is_empty() || value.contains(','))
        {
            return Err(KrakenExecutionCodecError::InvalidParameter);
        }
        KrakenRestCall::new(
            KrakenEndpoint::SpotQueryOrders,
            KrakenHttpMethod::Post,
            [("txid", exchange_order_ids.join(","))],
        )
    }

    pub fn get_open_orders(
        request: &v1::GetOpenOrdersRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(KrakenExecutionCodecError::MissingField("account_scope"))?;
        let market = market_for_wallet(scope)?;
        if let Some(instrument) = &request.instrument {
            if require_instrument(instrument)? != market {
                return Err(KrakenExecutionCodecError::WrongScope);
            }
        }
        let endpoint = match market {
            v1::MarketType::Spot => KrakenEndpoint::SpotOpenOrders,
            v1::MarketType::Futures => KrakenEndpoint::FuturesOpenOrders,
            v1::MarketType::Unspecified => unreachable!(),
        };
        if market == v1::MarketType::Spot {
            KrakenRestCall::empty(endpoint, KrakenHttpMethod::Post)
        } else {
            KrakenRestCall::empty(endpoint, KrakenHttpMethod::Get)
        }
    }

    pub fn cancel_all_orders(
        request: &v1::CancelAllOrdersRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_contract()?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        if require_instrument(instrument)? != v1::MarketType::Futures {
            return Err(KrakenExecutionCodecError::Unsupported(
                "account-wide Spot cancel-all",
            ));
        }
        require_scope(request.account_scope.as_ref(), v1::MarketType::Futures)?;
        KrakenRestCall::new(
            KrakenEndpoint::FuturesCancelAllOrders,
            KrakenHttpMethod::Post,
            [("symbol", native_symbol(instrument)?)],
        )
    }

    pub fn get_balances(
        request: &v1::GetBalancesRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_venue_read()?;
        let market = require_scope(
            request.account_scope.as_ref(),
            market_from_scope(request.account_scope.as_ref())?,
        )?;
        let endpoint = match market {
            v1::MarketType::Spot => KrakenEndpoint::SpotBalanceEx,
            v1::MarketType::Futures => KrakenEndpoint::FuturesAccounts,
            v1::MarketType::Unspecified => unreachable!(),
        };
        if market == v1::MarketType::Spot {
            KrakenRestCall::empty(endpoint, KrakenHttpMethod::Post)
        } else {
            KrakenRestCall::empty(endpoint, KrakenHttpMethod::Get)
        }
    }

    pub fn get_positions(
        request: &v1::GetPositionsRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_venue_read()?;
        require_scope(request.account_scope.as_ref(), v1::MarketType::Futures)?;
        if let Some(instrument) = &request.instrument {
            if require_instrument(instrument)? != v1::MarketType::Futures {
                return Err(KrakenExecutionCodecError::WrongScope);
            }
        }
        KrakenRestCall::empty(KrakenEndpoint::FuturesOpenPositions, KrakenHttpMethod::Get)
    }

    pub fn get_fills(
        request: &v1::GetFillsRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_venue_read()?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_instrument(instrument)?;
        require_scope(request.account_scope.as_ref(), market)?;
        match market {
            v1::MarketType::Spot => {
                let mut parameters = vec![
                    ("trades", "true".to_owned()),
                    ("pair", native_symbol(instrument)?),
                    (
                        "limit",
                        request
                            .limit
                            .clamp(1, KRAKEN_SPOT_HISTORY_PAGE_LIMIT)
                            .to_string(),
                    ),
                ];
                if let Some(end) = &request.end_time_exclusive {
                    parameters.push(("end", timestamp_seconds(end)?));
                }
                if let Some(start) = &request.start_time {
                    parameters.push(("start", timestamp_seconds(start)?));
                }
                KrakenRestCall::new(
                    KrakenEndpoint::SpotTradesHistory,
                    KrakenHttpMethod::Post,
                    parameters,
                )
            }
            v1::MarketType::Futures => {
                let mut parameters = vec![
                    ("sort", "desc".to_owned()),
                    (
                        "count",
                        request
                            .limit
                            .clamp(1, KRAKEN_FUTURES_HISTORY_PAGE_LIMIT)
                            .to_string(),
                    ),
                    ("tradeable", native_symbol(instrument)?),
                ];
                if let Some(start) = &request.start_time {
                    parameters.push(("since", timestamp_milliseconds(start)?.to_string()));
                }
                KrakenRestCall::new(
                    KrakenEndpoint::FuturesExecutions,
                    KrakenHttpMethod::Get,
                    parameters,
                )
            }
            v1::MarketType::Unspecified => unreachable!(),
        }
    }

    pub fn account_fill_history_page(
        market: v1::MarketType,
        continuation: Option<&str>,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        match market {
            v1::MarketType::Spot => {
                let mut parameters = vec![
                    ("trades", "true".to_owned()),
                    ("limit", KRAKEN_SPOT_HISTORY_PAGE_LIMIT.to_string()),
                ];
                if let Some(cursor) = continuation {
                    let offset = cursor
                        .strip_prefix("ofs:")
                        .ok_or(KrakenExecutionCodecError::InvalidParameter)?;
                    offset
                        .parse::<u64>()
                        .map_err(|_| KrakenExecutionCodecError::InvalidParameter)?;
                    parameters.push(("ofs", offset.to_owned()));
                }
                KrakenRestCall::new(
                    KrakenEndpoint::SpotTradesHistory,
                    KrakenHttpMethod::Post,
                    parameters,
                )
            }
            v1::MarketType::Futures => {
                let mut parameters = vec![
                    ("sort", "desc".to_owned()),
                    ("count", KRAKEN_FUTURES_HISTORY_PAGE_LIMIT.to_string()),
                ];
                if let Some(cursor) = continuation {
                    let token = cursor
                        .strip_prefix("continuation:")
                        .filter(|value| !value.is_empty())
                        .ok_or(KrakenExecutionCodecError::InvalidParameter)?;
                    parameters.push(("continuation_token", token.to_owned()));
                }
                KrakenRestCall::new(
                    KrakenEndpoint::FuturesExecutions,
                    KrakenHttpMethod::Get,
                    parameters,
                )
            }
            v1::MarketType::Unspecified => Err(KrakenExecutionCodecError::WrongScope),
        }
    }

    pub fn futures_fill_totals_page(
        native_symbol: &str,
        since_ms: i64,
        continuation: Option<&str>,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        if since_ms < 0 {
            return Err(KrakenExecutionCodecError::InvalidParameter);
        }
        super::catalog::catalog_lookup_wire(v1::MarketType::Futures, native_symbol)?.resolve(
            || KrakenCatalogError::from(CatalogNotRead).into(),
            || KrakenExecutionCodecError::InvalidParameter,
        )?;
        let mut parameters = vec![
            ("sort", "asc".to_owned()),
            ("count", KRAKEN_FUTURES_HISTORY_PAGE_LIMIT.to_string()),
            ("tradeable", native_symbol.to_owned()),
            ("since", since_ms.to_string()),
        ];
        if let Some(continuation) = continuation {
            let token = continuation
                .strip_prefix("continuation:")
                .filter(|value| !value.is_empty())
                .ok_or(KrakenExecutionCodecError::InvalidParameter)?;
            parameters.push(("continuation_token", token.to_owned()));
        }
        KrakenRestCall::new(
            KrakenEndpoint::FuturesExecutions,
            KrakenHttpMethod::Get,
            parameters,
        )
    }

    pub fn get_funding_income_page(
        request: &v1::GetFundingIncomeRequest,
        continuation: Option<&str>,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_contract()?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        if require_instrument(instrument)? != v1::MarketType::Futures {
            return Err(KrakenExecutionCodecError::WrongScope);
        }
        require_scope(request.account_scope.as_ref(), v1::MarketType::Futures)?;
        let mut parameters = vec![
            (
                "since".to_owned(),
                timestamp_milliseconds(
                    request
                        .start_time
                        .as_ref()
                        .ok_or(KrakenExecutionCodecError::MissingField("start_time"))?,
                )?
                .to_string(),
            ),
            (
                "before".to_owned(),
                timestamp_milliseconds(request.end_time_inclusive.as_ref().ok_or(
                    KrakenExecutionCodecError::MissingField("end_time_inclusive"),
                )?)?
                .checked_add(1)
                .ok_or(KrakenExecutionCodecError::InvalidTimestamp)?
                .to_string(),
            ),
            ("sort".to_owned(), "asc".to_owned()),
            ("funding_realization".to_owned(), "true".to_owned()),
            ("tradeable".to_owned(), native_symbol(instrument)?),
            (
                "count".to_owned(),
                KRAKEN_FUTURES_HISTORY_PAGE_LIMIT.to_string(),
            ),
        ];
        if let Some(continuation) = continuation {
            let token = continuation
                .strip_prefix("continuation:")
                .filter(|value| !value.is_empty())
                .ok_or(KrakenExecutionCodecError::InvalidParameter)?;
            parameters.push(("continuation_token".to_owned(), token.to_owned()));
        }
        KrakenRestCall::new(
            KrakenEndpoint::FuturesPositionHistory,
            KrakenHttpMethod::Get,
            parameters,
        )
    }

    pub fn get_fee_rates(
        request: &v1::GetFeeRatesRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_venue_read()?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let market = require_instrument(instrument)?;
        require_scope(request.account_scope.as_ref(), market)?;
        if market == v1::MarketType::Futures {
            KrakenRestCall::spot_json(
                KrakenEndpoint::SpotTradeVolume,
                [(
                    "pair",
                    serde_json::json!([{
                        "asset": native_symbol(instrument)?,
                        "aclass": "derivatives"
                    }]),
                )],
            )
        } else {
            KrakenRestCall::new(
                KrakenEndpoint::SpotTradeVolume,
                KrakenHttpMethod::Post,
                [("pair", native_symbol(instrument)?)],
            )
        }
    }

    pub fn transfer(
        request: &v1::TransferRequest,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        request.validate_contract()?;
        let account = request
            .account
            .as_ref()
            .ok_or(KrakenExecutionCodecError::MissingField("account"))?;
        if account.venue != v1::ExiVenue::Kraken as i32 {
            return Err(KrakenExecutionCodecError::WrongScope);
        }
        let source = v1::WalletKind::try_from(request.source_wallet)
            .map_err(|_| KrakenExecutionCodecError::WrongScope)?;
        let destination = v1::WalletKind::try_from(request.destination_wallet)
            .map_err(|_| KrakenExecutionCodecError::WrongScope)?;
        let (from, to) = match (source, destination) {
            (v1::WalletKind::Spot, v1::WalletKind::Futures) => ("Spot Wallet", "Futures Wallet"),
            (v1::WalletKind::Futures, v1::WalletKind::Spot) => {
                return Err(KrakenExecutionCodecError::Unsupported(
                    "Futures-to-Spot transfer without an explicit Kraken source wallet",
                ));
            }
            _ => {
                return Err(KrakenExecutionCodecError::Unsupported(
                    "wallet transfer pair",
                ));
            }
        };
        KrakenRestCall::new(
            KrakenEndpoint::SpotWalletTransfer,
            KrakenHttpMethod::Post,
            [
                ("asset", request.asset.clone()),
                ("from", from.to_owned()),
                ("to", to.to_owned()),
                (
                    "amount",
                    format_venue_decimal(
                        request
                            .amount
                            .as_ref()
                            .ok_or(KrakenExecutionCodecError::MissingField("amount"))?,
                    )?,
                ),
            ],
        )
    }

    /// The public read that states one instrument's rules, and the native
    /// symbol its answer names. Spot reads the one pair; futures lists every
    /// instrument.
    pub fn instrument_rules(
        instrument: &v1::InstrumentIdentity,
    ) -> Result<(KrakenRestCall, String), KrakenExecutionCodecError> {
        let native_symbol = native_symbol(instrument)?;
        let call = match require_instrument(instrument)? {
            v1::MarketType::Spot => KrakenRestCall::new(
                KrakenEndpoint::SpotAssetPairs,
                KrakenHttpMethod::Get,
                [("pair", native_symbol.clone())],
            )?,
            _ => KrakenRestCall::empty(KrakenEndpoint::FuturesInstruments, KrakenHttpMethod::Get)?,
        };
        Ok((call, native_symbol))
    }

    pub fn external_transfers(
        kind: v1::ExternalTransferKind,
    ) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        let endpoint = match kind {
            v1::ExternalTransferKind::Deposit => KrakenEndpoint::SpotDepositStatus,
            v1::ExternalTransferKind::Withdrawal => KrakenEndpoint::SpotWithdrawStatus,
            v1::ExternalTransferKind::Unspecified => {
                return Err(KrakenExecutionCodecError::InvalidParameter);
            }
        };
        KrakenRestCall::empty(endpoint, KrakenHttpMethod::Post)
    }

    pub fn spot_api_key_info() -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        KrakenRestCall::empty(KrakenEndpoint::SpotApiKeyInfo, KrakenHttpMethod::Post)
    }

    pub fn futures_api_key_check() -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        KrakenRestCall::empty(KrakenEndpoint::FuturesApiKeyCheck, KrakenHttpMethod::Get)
    }

    pub fn futures_tickers() -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        KrakenRestCall::empty(KrakenEndpoint::FuturesTicker, KrakenHttpMethod::Get)
    }

    pub fn websocket_token() -> Result<KrakenRestCall, KrakenExecutionCodecError> {
        KrakenRestCall::empty(KrakenEndpoint::SpotWebSocketsToken, KrakenHttpMethod::Post)
    }
}

fn selector_call(
    selector: &v1::OrderSelector,
    spot: KrakenEndpoint,
    futures: KrakenEndpoint,
) -> Result<KrakenRestCall, KrakenExecutionCodecError> {
    let instrument = required_instrument(selector.instrument.as_ref())?;
    let market = require_instrument(instrument)?;
    require_scope(selector.account_scope.as_ref(), market)?;
    let order_id = selector
        .order_id
        .as_ref()
        .ok_or(KrakenExecutionCodecError::MissingField("order_id"))?;
    let (name, value) = match (market, order_id) {
        (v1::MarketType::Spot, v1::order_selector::OrderId::ClientOrderId(value)) => {
            ("cl_ord_id", value.clone())
        }
        (v1::MarketType::Spot, v1::order_selector::OrderId::ExchangeOrderId(value)) => {
            ("txid", value.clone())
        }
        (v1::MarketType::Futures, v1::order_selector::OrderId::ClientOrderId(value)) => {
            ("cliOrdId", value.clone())
        }
        (v1::MarketType::Futures, v1::order_selector::OrderId::ExchangeOrderId(value)) => {
            ("order_id", value.clone())
        }
        (v1::MarketType::Unspecified, _) => unreachable!(),
    };
    let endpoint = if market == v1::MarketType::Spot {
        spot
    } else {
        futures
    };
    let method = if endpoint == KrakenEndpoint::SpotQueryOrders
        || endpoint == KrakenEndpoint::SpotCancelOrder
        || endpoint == KrakenEndpoint::FuturesCancelOrder
    {
        KrakenHttpMethod::Post
    } else {
        KrakenHttpMethod::Get
    };
    KrakenRestCall::new(endpoint, method, [(name, value)])
}

fn required_instrument(
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<&v1::InstrumentIdentity, KrakenExecutionCodecError> {
    instrument.ok_or(KrakenExecutionCodecError::MissingField("instrument"))
}

fn require_instrument(
    instrument: &v1::InstrumentIdentity,
) -> Result<v1::MarketType, KrakenExecutionCodecError> {
    instrument.validate_contract()?;
    if instrument.venue != v1::ExiVenue::Kraken as i32 {
        return Err(KrakenExecutionCodecError::WrongScope);
    }
    v1::MarketType::try_from(instrument.market_type)
        .ok()
        .filter(|market| *market != v1::MarketType::Unspecified)
        .ok_or(KrakenExecutionCodecError::WrongScope)
}

fn native_symbol(instrument: &v1::InstrumentIdentity) -> Result<String, KrakenExecutionCodecError> {
    Ok(metadata(instrument)?.native_symbol.clone())
}

pub(super) fn metadata(
    instrument: &v1::InstrumentIdentity,
) -> Result<std::sync::Arc<KrakenInstrument>, KrakenExecutionCodecError> {
    let market = require_instrument(instrument)?;
    catalog_lookup(market, &instrument.venue_symbol)?.resolve(
        || KrakenCatalogError::from(CatalogNotRead).into(),
        || KrakenExecutionCodecError::Unsupported("instrument absent from Kraken catalog"),
    )
}

fn require_scope(
    scope: Option<&v1::ExecutionAccountScope>,
    expected: v1::MarketType,
) -> Result<v1::MarketType, KrakenExecutionCodecError> {
    let scope = scope.ok_or(KrakenExecutionCodecError::MissingField("account_scope"))?;
    scope.validate_contract()?;
    if scope
        .account
        .as_ref()
        .is_none_or(|account| account.venue != v1::ExiVenue::Kraken as i32)
        || market_for_wallet(scope)? != expected
    {
        return Err(KrakenExecutionCodecError::WrongScope);
    }
    Ok(expected)
}

fn market_from_scope(
    scope: Option<&v1::ExecutionAccountScope>,
) -> Result<v1::MarketType, KrakenExecutionCodecError> {
    market_for_wallet(scope.ok_or(KrakenExecutionCodecError::MissingField("account_scope"))?)
}

fn market_for_wallet(
    scope: &v1::ExecutionAccountScope,
) -> Result<v1::MarketType, KrakenExecutionCodecError> {
    match v1::WalletKind::try_from(scope.wallet)
        .map_err(|_| KrakenExecutionCodecError::WrongScope)?
    {
        v1::WalletKind::Spot => Ok(v1::MarketType::Spot),
        v1::WalletKind::Futures => Ok(v1::MarketType::Futures),
        _ => Err(KrakenExecutionCodecError::WrongScope),
    }
}

pub(super) fn base_quantity_value(
    size: Option<&v1::OrderSize>,
) -> Result<&v1::ExactDecimal, KrakenExecutionCodecError> {
    match size
        .and_then(|size| size.size.as_ref())
        .ok_or(KrakenExecutionCodecError::MissingField("size"))?
    {
        v1::order_size::Size::BaseQuantity(quantity) => Ok(quantity),
        v1::order_size::Size::QuoteQuantity(_) => Err(KrakenExecutionCodecError::Unsupported(
            "quote-denominated order size",
        )),
    }
}

pub(super) fn validate_quantity(
    metadata: &KrakenInstrument,
    quantity: &v1::ExactDecimal,
) -> Result<(), KrakenExecutionCodecError> {
    let zero = parse_venue_decimal(b"0")?;
    if compare_venue_decimals(quantity, &zero)? != std::cmp::Ordering::Greater {
        return Err(KrakenExecutionCodecError::CatalogFilter("quantity"));
    }
    if !is_decimal_grid_aligned(quantity, &metadata.quantity_step)? {
        return Err(KrakenExecutionCodecError::CatalogFilter("quantity_step"));
    }
    if let Some(minimum) = metadata.min_quantity.as_ref() {
        if compare_venue_decimals(quantity, minimum)? == std::cmp::Ordering::Less {
            return Err(KrakenExecutionCodecError::CatalogFilter("min_quantity"));
        }
    }
    if let Some(maximum) = metadata.max_quantity.as_ref() {
        if compare_venue_decimals(quantity, maximum)? == std::cmp::Ordering::Greater {
            return Err(KrakenExecutionCodecError::CatalogFilter("max_quantity"));
        }
    }
    Ok(())
}

pub(super) fn validate_price(
    metadata: &KrakenInstrument,
    price: &v1::ExactDecimal,
    quantity: &v1::ExactDecimal,
) -> Result<(), KrakenExecutionCodecError> {
    let zero = parse_venue_decimal(b"0")?;
    if compare_venue_decimals(price, &zero)? != std::cmp::Ordering::Greater {
        return Err(KrakenExecutionCodecError::CatalogFilter("price"));
    }
    if !is_decimal_grid_aligned(price, &metadata.price_tick)? {
        return Err(KrakenExecutionCodecError::CatalogFilter("price_tick"));
    }
    if let Some(minimum) = metadata.min_notional.as_ref() {
        let notional = multiply_venue_decimals(price, quantity)?;
        if compare_venue_decimals(&notional, minimum)? == std::cmp::Ordering::Less {
            return Err(KrakenExecutionCodecError::CatalogFilter("min_notional"));
        }
    }
    Ok(())
}

fn order_side(value: i32) -> Result<&'static str, KrakenExecutionCodecError> {
    match v1::OrderSide::try_from(value) {
        Ok(v1::OrderSide::Buy) => Ok("buy"),
        Ok(v1::OrderSide::Sell) => Ok("sell"),
        _ => Err(KrakenExecutionCodecError::Unsupported("order side")),
    }
}

fn append_spot_execution_constraint(
    parameters: &mut Vec<(&'static str, String)>,
    constraint: Option<i32>,
) -> Result<(), KrakenExecutionCodecError> {
    match constraint
        .map(v1::OrderExecutionConstraint::try_from)
        .transpose()
        .map_err(|_| KrakenExecutionCodecError::Unsupported("execution constraint"))?
    {
        None | Some(v1::OrderExecutionConstraint::Gtc) => {
            parameters.push(("oflags", "fciq".to_owned()));
        }
        Some(v1::OrderExecutionConstraint::Ioc) => {
            parameters.push(("timeinforce", "IOC".to_owned()));
            parameters.push(("oflags", "fciq".to_owned()));
        }
        Some(v1::OrderExecutionConstraint::PostOnly) => {
            parameters.push(("oflags", "post,fciq".to_owned()));
        }
        Some(v1::OrderExecutionConstraint::Fok) => {
            return Err(KrakenExecutionCodecError::Unsupported(
                "fill-or-kill Spot order",
            ));
        }
        Some(
            v1::OrderExecutionConstraint::Rpi
            | v1::OrderExecutionConstraint::Gtd
            | v1::OrderExecutionConstraint::Unspecified,
        ) => {
            return Err(KrakenExecutionCodecError::Unsupported(
                "execution constraint",
            ));
        }
    }
    Ok(())
}

fn futures_order_type(
    order_type: v1::OrderType,
    constraint: Option<i32>,
) -> Result<&'static str, KrakenExecutionCodecError> {
    let constraint = constraint
        .map(v1::OrderExecutionConstraint::try_from)
        .transpose()
        .map_err(|_| KrakenExecutionCodecError::Unsupported("execution constraint"))?;
    match (order_type, constraint) {
        (v1::OrderType::Market, None | Some(v1::OrderExecutionConstraint::Gtc)) => Ok("mkt"),
        (v1::OrderType::Limit, None | Some(v1::OrderExecutionConstraint::Gtc)) => Ok("lmt"),
        (v1::OrderType::Limit, Some(v1::OrderExecutionConstraint::Ioc)) => Ok("ioc"),
        (v1::OrderType::Limit, Some(v1::OrderExecutionConstraint::PostOnly)) => Ok("post"),
        (v1::OrderType::Limit, Some(v1::OrderExecutionConstraint::Fok)) => Ok("fok"),
        _ => Err(KrakenExecutionCodecError::Unsupported(
            "order type and execution constraint",
        )),
    }
}

fn timestamp_milliseconds(timestamp: &v1::Timestamp) -> Result<i64, KrakenExecutionCodecError> {
    timestamp.validate_contract()?;
    if timestamp.epoch_value < 0 {
        return Err(KrakenExecutionCodecError::InvalidTimestamp);
    }
    match v1::TimeUnit::try_from(timestamp.unit)
        .map_err(|_| KrakenExecutionCodecError::InvalidTimestamp)?
    {
        v1::TimeUnit::Nanoseconds => (timestamp.epoch_value % 1_000_000 == 0)
            .then_some(timestamp.epoch_value / 1_000_000)
            .ok_or(KrakenExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Microseconds => (timestamp.epoch_value % 1_000 == 0)
            .then_some(timestamp.epoch_value / 1_000)
            .ok_or(KrakenExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Milliseconds => Ok(timestamp.epoch_value),
        v1::TimeUnit::Seconds => timestamp
            .epoch_value
            .checked_mul(1_000)
            .ok_or(KrakenExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Unspecified => Err(KrakenExecutionCodecError::InvalidTimestamp),
    }
}

pub(super) fn timestamp_seconds(
    timestamp: &v1::Timestamp,
) -> Result<String, KrakenExecutionCodecError> {
    timestamp.validate_contract()?;
    if timestamp.epoch_value < 0 {
        return Err(KrakenExecutionCodecError::InvalidTimestamp);
    }
    let (whole, scale) = match v1::TimeUnit::try_from(timestamp.unit)
        .map_err(|_| KrakenExecutionCodecError::InvalidTimestamp)?
    {
        v1::TimeUnit::Seconds => return Ok(timestamp.epoch_value.to_string()),
        v1::TimeUnit::Milliseconds => (timestamp.epoch_value, 3_usize),
        v1::TimeUnit::Microseconds => (timestamp.epoch_value, 6_usize),
        v1::TimeUnit::Nanoseconds => (timestamp.epoch_value, 9_usize),
        v1::TimeUnit::Unspecified => return Err(KrakenExecutionCodecError::InvalidTimestamp),
    };
    let divisor = 10_i64
        .checked_pow(u32::try_from(scale).map_err(|_| KrakenExecutionCodecError::InvalidTimestamp)?)
        .ok_or(KrakenExecutionCodecError::InvalidTimestamp)?;
    let seconds = whole / divisor;
    let fraction = whole % divisor;
    Ok(format!("{seconds}.{fraction:0scale$}"))
}
