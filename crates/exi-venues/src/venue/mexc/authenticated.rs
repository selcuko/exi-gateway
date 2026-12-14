use super::private_session::json_i64;
use crate::venue::encode_form;
use crate::venue::{authenticated_from_slice, error_chain, hmac_sha256_hex};
use crate::{RestWorkClass, SecretValue, VenueConfig, VenueCredentials};
use exi_contract::v1;
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use url::Url;

const MAX_RECEIVE_WINDOW_MS: u64 = 60_000;
const MAX_CLOCK_OFFSET_MS: i64 = 30_000;
const DEFAULT_IP_CAPACITY: usize = 300;
const DEFAULT_UID_CAPACITY: usize = 500;
const DEFAULT_RATE_WINDOW: Duration = Duration::from_secs(10);
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MexcHttpMethod {
    Get,
    Post,
    Put,
    Delete,
}

impl MexcHttpMethod {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Delete => "DELETE",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MexcEndpoint {
    SpotBatchOrders,
    SpotTradeFee,
    SpotDepositHistory,
    SpotWithdrawalHistory,
    SpotSubAccounts,
    FuturesOrderBatch,
    FuturesOrderHistory,
    FuturesPositionHistory,
    FuturesTransferRecords,
    FuturesFeeRate,
    FuturesPlanCancel,
    FuturesPlanOrders,
    FuturesStopCancel,
    FuturesStopOrders,
    FuturesPositionMode,
    FuturesChangePositionMode,
    FuturesChangeLeverage,
    FuturesLeverage,
    SpotServerTime,
    SpotExchangeInfo,
    SpotAccount,
    SpotUid,
    SpotOrder,
    SpotOpenOrders,
    SpotAllOrders,
    SpotMyTrades,
    SpotTickerPrice,
    SpotBookTicker,
    SpotCapitalTransfer,
    SpotCapitalTransferByTranId,
    SpotUserDataStream,
    FuturesServerTime,
    FuturesContractDetail,
    FuturesTicker,
    FuturesAccountAssets,
    FuturesAccountAsset,
    FuturesOrderSubmit,
    FuturesOrderEdit,
    FuturesOrderCancel,
    FuturesOrderCancelWithExternal,
    FuturesOrderCancelAll,
    FuturesOrderOpen,
    FuturesOrderByExternal,
    FuturesOrderById,
    FuturesOrderDealDetails,
    FuturesOrderDeals,
    FuturesPositionOpen,
    FuturesPositionFundingRecords,
}

impl MexcEndpoint {
    #[must_use]
    pub const fn market_type(self) -> v1::MarketType {
        match self {
            Self::SpotBatchOrders => v1::MarketType::Spot,
            Self::SpotTradeFee => v1::MarketType::Spot,
            Self::SpotDepositHistory => v1::MarketType::Spot,
            Self::SpotWithdrawalHistory => v1::MarketType::Spot,
            Self::SpotSubAccounts => v1::MarketType::Spot,
            Self::FuturesOrderBatch => v1::MarketType::Futures,
            Self::FuturesOrderHistory => v1::MarketType::Futures,
            Self::FuturesPositionHistory => v1::MarketType::Futures,
            Self::FuturesTransferRecords => v1::MarketType::Futures,
            Self::FuturesFeeRate => v1::MarketType::Futures,
            Self::FuturesPlanCancel => v1::MarketType::Futures,
            Self::FuturesPlanOrders => v1::MarketType::Futures,
            Self::FuturesStopCancel => v1::MarketType::Futures,
            Self::FuturesStopOrders => v1::MarketType::Futures,
            Self::FuturesPositionMode => v1::MarketType::Futures,
            Self::FuturesChangePositionMode => v1::MarketType::Futures,
            Self::FuturesChangeLeverage => v1::MarketType::Futures,
            Self::FuturesLeverage => v1::MarketType::Futures,
            Self::SpotServerTime
            | Self::SpotExchangeInfo
            | Self::SpotAccount
            | Self::SpotUid
            | Self::SpotOrder
            | Self::SpotOpenOrders
            | Self::SpotAllOrders
            | Self::SpotMyTrades
            | Self::SpotTickerPrice
            | Self::SpotBookTicker
            | Self::SpotCapitalTransfer
            | Self::SpotCapitalTransferByTranId
            | Self::SpotUserDataStream => v1::MarketType::Spot,
            Self::FuturesServerTime
            | Self::FuturesContractDetail
            | Self::FuturesTicker
            | Self::FuturesAccountAssets
            | Self::FuturesAccountAsset
            | Self::FuturesOrderSubmit
            | Self::FuturesOrderEdit
            | Self::FuturesOrderCancel
            | Self::FuturesOrderCancelWithExternal
            | Self::FuturesOrderCancelAll
            | Self::FuturesOrderOpen
            | Self::FuturesOrderByExternal
            | Self::FuturesOrderById
            | Self::FuturesOrderDealDetails
            | Self::FuturesOrderDeals
            | Self::FuturesPositionOpen
            | Self::FuturesPositionFundingRecords => v1::MarketType::Futures,
        }
    }

    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::SpotBatchOrders => "/api/v3/batchOrders",
            Self::SpotTradeFee => "/api/v3/tradeFee",
            Self::SpotDepositHistory => "/api/v3/capital/deposit/hisrec",
            Self::SpotWithdrawalHistory => "/api/v3/capital/withdraw/history",
            Self::SpotSubAccounts => "/api/v3/sub-account/list",
            Self::FuturesOrderBatch => "/api/v1/private/order/submit_batch",
            Self::FuturesOrderHistory => "/api/v1/private/order/list/history_orders",
            Self::FuturesPositionHistory => "/api/v1/private/position/list/history_positions",
            Self::FuturesTransferRecords => "/api/v1/private/account/transfer_record",
            Self::FuturesFeeRate => "/api/v1/private/account/tiered_fee_rate",
            Self::FuturesPlanCancel => "/api/v1/private/planorder/cancel",
            Self::FuturesPlanOrders => "/api/v1/private/planorder/list/orders",
            Self::FuturesStopCancel => "/api/v1/private/stoporder/cancel",
            Self::FuturesStopOrders => "/api/v1/private/stoporder/list/orders",
            Self::FuturesPositionMode => "/api/v1/private/position/position_mode",
            Self::FuturesChangePositionMode => "/api/v1/private/position/change_position_mode",
            Self::FuturesChangeLeverage => "/api/v1/private/position/change_leverage",
            Self::FuturesLeverage => "/api/v1/private/position/leverage",
            Self::SpotServerTime => "/api/v3/time",
            Self::SpotExchangeInfo => "/api/v3/exchangeInfo",
            Self::SpotAccount => "/api/v3/account",
            Self::SpotUid => "/api/v3/uid",
            Self::SpotOrder => "/api/v3/order",
            Self::SpotOpenOrders => "/api/v3/openOrders",
            Self::SpotAllOrders => "/api/v3/allOrders",
            Self::SpotMyTrades => "/api/v3/myTrades",
            Self::SpotTickerPrice => "/api/v3/ticker/price",
            Self::SpotBookTicker => "/api/v3/ticker/bookTicker",
            Self::SpotCapitalTransfer => "/api/v3/capital/transfer",
            // One transfer of the universal-transfer history, by its venue id.
            Self::SpotCapitalTransferByTranId => "/api/v3/capital/transfer/tranId",
            Self::SpotUserDataStream => "/api/v3/userDataStream",
            Self::FuturesServerTime => "/api/v1/contract/ping",
            Self::FuturesContractDetail => "/api/v1/contract/detail",
            Self::FuturesTicker => "/api/v1/contract/ticker",
            Self::FuturesAccountAssets => "/api/v1/private/account/assets",
            Self::FuturesAccountAsset => "/api/v1/private/account/asset",
            Self::FuturesOrderSubmit => "/api/v1/private/order/submit",
            Self::FuturesOrderEdit => "/api/v1/private/order/change_limit_order",
            Self::FuturesOrderCancel => "/api/v1/private/order/cancel",
            Self::FuturesOrderCancelWithExternal => "/api/v1/private/order/cancel_with_external",
            Self::FuturesOrderCancelAll => "/api/v1/private/order/cancel_all",
            Self::FuturesOrderOpen => "/api/v1/private/order/list/open_orders",
            Self::FuturesOrderByExternal => "/api/v1/private/order/external",
            Self::FuturesOrderById => "/api/v1/private/order/get",
            Self::FuturesOrderDealDetails => "/api/v1/private/order/deal_details",
            Self::FuturesOrderDeals => "/api/v1/private/order/list/order_deals",
            Self::FuturesPositionOpen => "/api/v1/private/position/open_positions",
            Self::FuturesPositionFundingRecords => "/api/v1/private/position/funding_records",
        }
    }

    pub(super) const fn request_weight(self) -> u32 {
        match self {
            Self::SpotTradeFee => 20,
            Self::SpotAllOrders => 10,
            _ => 1,
        }
    }
    #[must_use]
    pub const fn signed(self) -> bool {
        !matches!(
            self,
            Self::SpotServerTime
                | Self::SpotExchangeInfo
                | Self::SpotTickerPrice
                | Self::SpotBookTicker
                | Self::FuturesServerTime
                | Self::FuturesContractDetail
                | Self::FuturesTicker
        )
    }

    const fn supports_method(self, method: MexcHttpMethod) -> bool {
        match self {
            Self::SpotBatchOrders => matches!(method, MexcHttpMethod::Post),
            Self::SpotTradeFee => matches!(method, MexcHttpMethod::Get),
            Self::SpotDepositHistory => matches!(method, MexcHttpMethod::Get),
            Self::SpotWithdrawalHistory => matches!(method, MexcHttpMethod::Get),
            Self::SpotSubAccounts => matches!(method, MexcHttpMethod::Get),
            Self::FuturesOrderBatch => matches!(method, MexcHttpMethod::Post),
            Self::FuturesOrderHistory => matches!(method, MexcHttpMethod::Get),
            Self::FuturesPositionHistory => matches!(method, MexcHttpMethod::Get),
            Self::FuturesTransferRecords => matches!(method, MexcHttpMethod::Get),
            Self::FuturesFeeRate => matches!(method, MexcHttpMethod::Get),
            Self::FuturesPlanCancel => matches!(method, MexcHttpMethod::Post),
            Self::FuturesPlanOrders => matches!(method, MexcHttpMethod::Get),
            Self::FuturesStopCancel => matches!(method, MexcHttpMethod::Post),
            Self::FuturesStopOrders => matches!(method, MexcHttpMethod::Get),
            Self::FuturesPositionMode => matches!(method, MexcHttpMethod::Get),
            Self::FuturesChangePositionMode => matches!(method, MexcHttpMethod::Post),
            Self::FuturesChangeLeverage => matches!(method, MexcHttpMethod::Post),
            Self::FuturesLeverage => matches!(method, MexcHttpMethod::Get),
            Self::SpotServerTime
            | Self::SpotExchangeInfo
            | Self::SpotAccount
            | Self::SpotUid
            | Self::SpotAllOrders
            | Self::SpotMyTrades
            | Self::SpotTickerPrice
            | Self::SpotBookTicker
            | Self::FuturesServerTime
            | Self::FuturesContractDetail
            | Self::FuturesTicker
            | Self::FuturesAccountAssets
            | Self::FuturesAccountAsset
            | Self::FuturesOrderOpen
            | Self::FuturesOrderByExternal
            | Self::FuturesOrderById
            | Self::FuturesOrderDealDetails
            | Self::FuturesOrderDeals
            | Self::FuturesPositionOpen
            | Self::FuturesPositionFundingRecords
            | Self::SpotCapitalTransferByTranId => matches!(method, MexcHttpMethod::Get),
            Self::SpotOrder => matches!(
                method,
                MexcHttpMethod::Get | MexcHttpMethod::Post | MexcHttpMethod::Delete
            ),
            Self::SpotOpenOrders => {
                matches!(method, MexcHttpMethod::Get | MexcHttpMethod::Delete)
            }
            Self::SpotUserDataStream => matches!(
                method,
                MexcHttpMethod::Post | MexcHttpMethod::Put | MexcHttpMethod::Delete
            ),
            Self::SpotCapitalTransfer => {
                matches!(method, MexcHttpMethod::Get | MexcHttpMethod::Post)
            }
            Self::FuturesOrderSubmit
            | Self::FuturesOrderEdit
            | Self::FuturesOrderCancel
            | Self::FuturesOrderCancelWithExternal
            | Self::FuturesOrderCancelAll => matches!(method, MexcHttpMethod::Post),
        }
    }

    fn supports_path(self, path: &str) -> bool {
        match self {
            // The open-orders symbol segment is optional.
            Self::FuturesOrderOpen => {
                path == self.path() || one_safe_path_segment(path, self.path())
            }
            Self::FuturesAccountAsset | Self::FuturesOrderById | Self::FuturesOrderDealDetails => {
                one_safe_path_segment(path, self.path())
            }
            Self::FuturesOrderByExternal => two_safe_path_segments(path, self.path()),
            _ => path == self.path(),
        }
    }

    const fn work_class(self, method: MexcHttpMethod) -> RestWorkClass {
        match (self, method) {
            (Self::SpotServerTime | Self::FuturesServerTime, _) => RestWorkClass::ClockCorrectness,
            (Self::SpotUserDataStream, _) => RestWorkClass::PrivateSessionMaintenance,
            (Self::SpotOrder | Self::SpotOpenOrders, MexcHttpMethod::Delete)
            | (
                Self::FuturesOrderCancel
                | Self::FuturesOrderCancelWithExternal
                | Self::FuturesOrderCancelAll
                | Self::FuturesPlanCancel
                | Self::FuturesStopCancel,
                MexcHttpMethod::Post,
            ) => RestWorkClass::CancelRiskReduction,
            (
                Self::SpotOrder
                | Self::SpotBatchOrders
                | Self::SpotCapitalTransfer
                | Self::FuturesOrderSubmit
                | Self::FuturesOrderEdit
                | Self::FuturesOrderBatch
                | Self::FuturesChangeLeverage
                | Self::FuturesChangePositionMode,
                MexcHttpMethod::Post,
            ) => RestWorkClass::RiskIncreasingEntry,
            (
                Self::SpotTickerPrice
                | Self::SpotBookTicker
                | Self::FuturesContractDetail
                | Self::FuturesTicker,
                _,
            ) => RestWorkClass::Reconciliation,
            _ => RestWorkClass::Reconciliation,
        }
    }
}

fn one_safe_path_segment(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix)
        .and_then(|suffix| suffix.strip_prefix('/'))
        .is_some_and(safe_path_segment)
}

fn two_safe_path_segments(path: &str, prefix: &str) -> bool {
    let Some(suffix) = path
        .strip_prefix(prefix)
        .and_then(|suffix| suffix.strip_prefix('/'))
    else {
        return false;
    };
    let mut segments = suffix.split('/');
    matches!(
        (segments.next(), segments.next(), segments.next()),
        (Some(first), Some(second), None) if safe_path_segment(first) && safe_path_segment(second)
    )
}

fn safe_path_segment(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum MexcRequestError {
    #[error("MEXC connector configuration names another venue")]
    WrongVenueConfig,
    #[error("MEXC receive window must be in 1..60000 milliseconds")]
    InvalidReceiveWindow,
    #[error("MEXC request endpoint belongs to another market")]
    WrongMarket,
    #[error("MEXC endpoint does not support HTTP method {method}")]
    InvalidHttpMethod { method: &'static str },
    #[error("MEXC request path is outside its typed endpoint fence")]
    InvalidEndpointPath,
    #[error("MEXC request parameter name is invalid")]
    InvalidParameterName,
    #[error("MEXC request parameter is duplicated: {0}")]
    DuplicateParameter(String),
    #[error("MEXC request parameter is transport-owned: {0}")]
    ReservedParameter(String),
    #[error("MEXC GET request cannot carry a body")]
    GetBodyNotAllowed,
    #[error("MEXC spot request parameters go in the signed query, never a body")]
    SpotBodyNotAllowed,
    #[error("MEXC authenticated capability has no configured credential")]
    MissingCredentials,
    #[error("MEXC signed timestamp must be nonnegative")]
    InvalidTimestamp,
    #[error("MEXC clock observation is invalid")]
    InvalidClockObservation,
    #[error("MEXC clock offset {observed_ms}ms exceeds the {maximum_ms}ms safety bound")]
    UnsafeClockOffset { observed_ms: i64, maximum_ms: i64 },
}

#[derive(Clone, PartialEq, Eq)]
pub struct MexcRestCall {
    endpoint: MexcEndpoint,
    path: String,
    method: MexcHttpMethod,
    query: Vec<(String, String)>,
    body: Option<String>,
    work_class: RestWorkClass,
}

impl fmt::Debug for MexcRestCall {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MexcRestCall")
            .field("endpoint", &self.endpoint)
            .field("method", &self.method)
            .field(
                "query_parameter_names",
                &self
                    .query
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
            )
            .field("body", &self.body.as_ref().map(|_| "[REDACTED]"))
            .field("work_class", &self.work_class)
            .finish()
    }
}

impl MexcRestCall {
    pub fn new<I, K, V>(
        endpoint: MexcEndpoint,
        method: MexcHttpMethod,
        query: I,
        body: Option<String>,
    ) -> Result<Self, MexcRequestError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        Self::new_with_path(endpoint, endpoint.path(), method, query, body)
    }

    pub fn new_with_path<I, K, V>(
        endpoint: MexcEndpoint,
        path: impl Into<String>,
        method: MexcHttpMethod,
        query: I,
        body: Option<String>,
    ) -> Result<Self, MexcRequestError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        if !endpoint.supports_method(method) {
            return Err(MexcRequestError::InvalidHttpMethod {
                method: method.as_str(),
            });
        }
        if method == MexcHttpMethod::Get && body.is_some() {
            return Err(MexcRequestError::GetBodyNotAllowed);
        }
        // MEXC verifies a spot signature over the query string alone: a body
        // is not signed, and every call that sent one was refused with 700002
        // (observed 2026-10-01). Futures signs its JSON body.
        if endpoint.market_type() == v1::MarketType::Spot && body.is_some() {
            return Err(MexcRequestError::SpotBodyNotAllowed);
        }
        let path = path.into();
        if !endpoint.supports_path(&path) {
            return Err(MexcRequestError::InvalidEndpointPath);
        }
        let query = query
            .into_iter()
            .map(|(name, value)| (name.into(), value.into()))
            .collect::<Vec<_>>();
        validate_parameters(&query)?;
        Ok(Self {
            endpoint,
            path,
            method,
            query,
            body,
            work_class: endpoint.work_class(method),
        })
    }

    #[must_use]
    pub const fn endpoint(&self) -> MexcEndpoint {
        self.endpoint
    }

    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    #[must_use]
    pub const fn method(&self) -> MexcHttpMethod {
        self.method
    }

    #[must_use]
    pub fn query(&self) -> &[(String, String)] {
        &self.query
    }

    #[must_use]
    pub fn body(&self) -> Option<&str> {
        self.body.as_deref()
    }

    #[must_use]
    pub const fn work_class(&self) -> RestWorkClass {
        self.work_class
    }
}

#[derive(Clone)]
struct MexcSigner {
    api_key: SecretValue,
    api_secret: SecretValue,
}

impl fmt::Debug for MexcSigner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MexcSigner([REDACTED])")
    }
}

impl MexcSigner {
    fn new(credentials: &VenueCredentials) -> Self {
        Self {
            api_key: credentials.api_key.clone(),
            api_secret: credentials.api_secret.clone(),
        }
    }

    fn sign(&self, preimage: &str) -> SecretValue {
        SecretValue::new(hmac_sha256_hex(
            self.api_secret.expose_secret().as_bytes(),
            preimage.as_bytes(),
        ))
    }
}

#[derive(Clone)]
pub struct MexcRequestBuilder {
    market_type: v1::MarketType,
    base_url: Url,
    signer: Option<MexcSigner>,
    receive_window_ms: u64,
}

impl fmt::Debug for MexcRequestBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MexcRequestBuilder")
            .field("market_type", &self.market_type)
            .field("origin", &self.base_url.origin().ascii_serialization())
            .field("receive_window_ms", &self.receive_window_ms)
            .field("signer", &self.signer)
            .finish()
    }
}

impl MexcRequestBuilder {
    pub fn new(
        config: &VenueConfig,
        market_type: v1::MarketType,
    ) -> Result<Self, MexcRequestError> {
        if config.venue != v1::ExiVenue::Mexc {
            return Err(MexcRequestError::WrongVenueConfig);
        }
        let (base_url, receive_window_ms) = match market_type {
            v1::MarketType::Spot => (
                config.endpoints().spot_rest.clone(),
                config.http.spot_receive_window_ms,
            ),
            v1::MarketType::Futures => (
                config.endpoints().futures_rest.clone(),
                config.http.futures_receive_window_ms,
            ),
            v1::MarketType::Unspecified => return Err(MexcRequestError::WrongMarket),
        };
        if !(1..=MAX_RECEIVE_WINDOW_MS).contains(&receive_window_ms) {
            return Err(MexcRequestError::InvalidReceiveWindow);
        }
        Ok(Self {
            market_type,
            base_url,
            signer: config.credentials.as_ref().map(MexcSigner::new),
            receive_window_ms,
        })
    }

    #[must_use]
    pub fn has_credentials(&self) -> bool {
        self.signer.is_some()
    }

    pub fn prepare(
        &self,
        call: &MexcRestCall,
        timestamp_ms: i64,
    ) -> Result<PreparedMexcRequest, MexcRequestError> {
        if call.endpoint.market_type() != self.market_type {
            return Err(MexcRequestError::WrongMarket);
        }
        let mut url = self.base_url.clone();
        url.set_path(call.path());
        let mut query = call.query.clone();
        let mut authentication = None;
        if call.endpoint.signed() {
            if timestamp_ms < 0 {
                return Err(MexcRequestError::InvalidTimestamp);
            }
            let signer = self
                .signer
                .as_ref()
                .ok_or(MexcRequestError::MissingCredentials)?;
            authentication = Some(match self.market_type {
                v1::MarketType::Spot => {
                    query.push(("timestamp".to_owned(), timestamp_ms.to_string()));
                    query.push(("recvWindow".to_owned(), self.receive_window_ms.to_string()));
                    let unsigned_query = encode_form(&query);
                    let preimage = match call.body() {
                        Some(body) => format!("{unsigned_query}{body}"),
                        None => unsigned_query,
                    };
                    let signature = signer.sign(&preimage);
                    query.push(("signature".to_owned(), signature.expose_secret().to_owned()));
                    MexcAuthentication::Spot {
                        api_key: signer.api_key.clone(),
                    }
                }
                v1::MarketType::Futures => {
                    let request_parameter = if call.method == MexcHttpMethod::Get {
                        encode_sorted_query(&query)
                    } else {
                        call.body().unwrap_or_default().to_owned()
                    };
                    let preimage = format!(
                        "{}{timestamp_ms}{request_parameter}",
                        signer.api_key.expose_secret()
                    );
                    MexcAuthentication::Futures {
                        api_key: signer.api_key.clone(),
                        request_time_ms: timestamp_ms,
                        signature: signer.sign(&preimage),
                        receive_window_ms: self.receive_window_ms,
                    }
                }
                v1::MarketType::Unspecified => return Err(MexcRequestError::WrongMarket),
            });
        }
        let encoded_query = encode_form(&query);
        url.set_query((!encoded_query.is_empty()).then_some(encoded_query.as_str()));
        Ok(PreparedMexcRequest {
            method: call.method,
            endpoint: call.endpoint,
            url,
            body: call.body.clone(),
            authentication,
        })
    }
}

#[derive(Clone)]
enum MexcAuthentication {
    Spot {
        api_key: SecretValue,
    },
    Futures {
        api_key: SecretValue,
        request_time_ms: i64,
        signature: SecretValue,
        receive_window_ms: u64,
    },
}

pub struct PreparedMexcRequest {
    pub method: MexcHttpMethod,
    pub endpoint: MexcEndpoint,
    pub url: Url,
    pub body: Option<String>,
    authentication: Option<MexcAuthentication>,
}

impl PreparedMexcRequest {
    pub fn spot_api_key(&self) -> Option<&str> {
        match &self.authentication {
            Some(MexcAuthentication::Spot { api_key }) => Some(api_key.expose_secret()),
            _ => None,
        }
    }

    pub fn futures_headers(&self) -> Option<(&str, i64, &str, u64)> {
        match &self.authentication {
            Some(MexcAuthentication::Futures {
                api_key,
                request_time_ms,
                signature,
                receive_window_ms,
            }) => Some((
                api_key.expose_secret(),
                *request_time_ms,
                signature.expose_secret(),
                *receive_window_ms,
            )),
            _ => None,
        }
    }
}

impl fmt::Debug for PreparedMexcRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedMexcRequest")
            .field("method", &self.method)
            .field("endpoint", &self.endpoint)
            .field("origin", &self.url.origin().ascii_serialization())
            .field("path", &self.url.path())
            .field(
                "parameter_names",
                &self
                    .url
                    .query_pairs()
                    .map(|(name, _)| name.into_owned())
                    .collect::<Vec<_>>(),
            )
            .field("body", &self.body.as_ref().map(|_| "[REDACTED]"))
            .field(
                "authentication",
                &self.authentication.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct MexcTimeOffset {
    offset_ms: Arc<AtomicI64>,
}

impl Default for MexcTimeOffset {
    fn default() -> Self {
        Self {
            offset_ms: Arc::new(AtomicI64::new(0)),
        }
    }
}

impl MexcTimeOffset {
    #[must_use]
    pub fn offset_ms(&self) -> i64 {
        self.offset_ms.load(Ordering::Acquire)
    }

    pub fn observe(
        &self,
        server_time_ms: i64,
        local_before_ms: i64,
        local_after_ms: i64,
    ) -> Result<i64, MexcRequestError> {
        if server_time_ms < 0 || local_before_ms < 0 || local_after_ms < local_before_ms {
            return Err(MexcRequestError::InvalidClockObservation);
        }
        let midpoint = local_before_ms
            .checked_add((local_after_ms - local_before_ms) / 2)
            .ok_or(MexcRequestError::InvalidClockObservation)?;
        let observed_ms = server_time_ms
            .checked_sub(midpoint)
            .ok_or(MexcRequestError::InvalidClockObservation)?;
        if observed_ms.unsigned_abs() > MAX_CLOCK_OFFSET_MS as u64 {
            return Err(MexcRequestError::UnsafeClockOffset {
                observed_ms,
                maximum_ms: MAX_CLOCK_OFFSET_MS,
            });
        }
        self.offset_ms.store(observed_ms, Ordering::Release);
        Ok(observed_ms)
    }

    pub fn signed_timestamp_ms(&self, local_time_ms: i64) -> Result<i64, MexcRequestError> {
        if local_time_ms < 0 {
            return Err(MexcRequestError::InvalidTimestamp);
        }
        local_time_ms
            .checked_add(self.offset_ms())
            .filter(|value| *value >= 0)
            .ok_or(MexcRequestError::InvalidTimestamp)
    }
}

pub fn decode_server_time(
    market_type: v1::MarketType,
    body: &[u8],
) -> Result<i64, MexcRequestError> {
    let document: Value =
        authenticated_from_slice(body).map_err(|_| MexcRequestError::InvalidClockObservation)?;
    let server_time_ms = match market_type {
        v1::MarketType::Spot => document.get("serverTime").and_then(Value::as_i64),
        v1::MarketType::Futures => document.get("data").and_then(|data| {
            data.as_i64().or_else(|| {
                data.get("serverTime")
                    .and_then(Value::as_i64)
                    .or_else(|| data.get("serverTime").and_then(Value::as_str)?.parse().ok())
            })
        }),
        v1::MarketType::Unspecified => None,
    };
    server_time_ms
        .filter(|value| *value >= 0)
        .ok_or(MexcRequestError::InvalidClockObservation)
}

pub use crate::venue::dispatch::VenueFailureKind as MexcFailureKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcApiFailure {
    pub market_type: v1::MarketType,
    pub http_status: u16,
    pub api_code: Option<i64>,
    pub message: String,
    pub kind: MexcFailureKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcRawResponse {
    pub http_status: u16,
    pub body: Vec<u8>,
    pub rate_limit: MexcRateLimitSnapshot,
}

#[derive(Debug, Error)]
pub enum MexcRestClientError {
    #[error(transparent)]
    Request(#[from] MexcRequestError),
    #[error(transparent)]
    RateLimit(#[from] MexcRateLimitError),
    #[error("MEXC HTTP client construction failed")]
    ClientBuild,
    #[error("{}", crate::venue::authenticated_failure_text("MEXC", *.maybe_sent, *.phase))]
    Transport {
        maybe_sent: bool,
        phase: crate::venue::AuthenticatedTransportFailurePhase,
        incident: Option<Box<exi_contract::v1::AuthenticatedTransportIncidentRef>>,
    },
    #[error("MEXC returned an API failure: {0:?}")]
    Api(Box<MexcApiFailure>),
    #[error("MEXC returned an invalid response")]
    InvalidResponse,
    #[error("MEXC response exceeded the bounded body limit")]
    ResponseTooLarge,
    #[error("system clock is before the Unix epoch or exceeds the signed timestamp range")]
    SystemClock,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MexcClockObservation {
    pub server_time_ms: i64,
    pub offset_ms: i64,
}

#[derive(Clone)]
pub struct MexcHttpClient {
    market_type: v1::MarketType,
    http: reqwest::Client,
    requests: MexcRequestBuilder,
    limiter: MexcRateLimiter,
    clock: MexcTimeOffset,
}

impl fmt::Debug for MexcHttpClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MexcHttpClient")
            .field("market_type", &self.market_type)
            .field("requests", &self.requests)
            .field("limiter", &self.limiter)
            .field("clock_offset_ms", &self.clock.offset_ms())
            .finish_non_exhaustive()
    }
}

impl MexcHttpClient {
    fn new(
        market_type: v1::MarketType,
        http: reqwest::Client,
        config: &VenueConfig,
        limiter: MexcRateLimiter,
    ) -> Result<Self, MexcRequestError> {
        Ok(Self {
            market_type,
            http,
            requests: MexcRequestBuilder::new(config, market_type)?,
            limiter,
            clock: MexcTimeOffset::default(),
        })
    }

    #[must_use]
    pub const fn market_type(&self) -> v1::MarketType {
        self.market_type
    }

    pub fn base_url(&self) -> &Url {
        &self.requests.base_url
    }

    #[must_use]
    pub fn clock(&self) -> &MexcTimeOffset {
        &self.clock
    }

    #[must_use]
    pub fn has_credentials(&self) -> bool {
        self.requests.has_credentials()
    }

    pub async fn request(
        &self,
        call: &MexcRestCall,
    ) -> Result<MexcRawResponse, MexcRestClientError> {
        crate::venue::answer_timestamp_refusal(
            "mexc",
            self.send_once(call).await,
            |refusal| {
                matches!(
                    refusal,
                    MexcRestClientError::Api(failure)
                        if failure.kind == MexcFailureKind::TimestampRejected
                            && call.endpoint.signed()
                )
            },
            || async { self.synchronize_clock().await.map(drop) },
        )
        .await
    }

    pub async fn synchronize_clock(&self) -> Result<MexcClockObservation, MexcRestClientError> {
        crate::venue_inputs::rest_operation(
            "get_exchange_time",
            async {
                let endpoint = match self.market_type {
                    v1::MarketType::Spot => MexcEndpoint::SpotServerTime,
                    v1::MarketType::Futures => MexcEndpoint::FuturesServerTime,
                    v1::MarketType::Unspecified => return Err(MexcRequestError::WrongMarket.into()),
                };
                let call = MexcRestCall::new(
                    endpoint,
                    MexcHttpMethod::Get,
                    Vec::<(String, String)>::new(),
                    None,
                )?;
                let local_before_ms = current_epoch_ms()?;
                let response = self.send_once(&call).await?;
                let local_after_ms = current_epoch_ms()?;
                let server_time_ms = decode_server_time(self.market_type, &response.body)?;
                let offset_ms =
                    self.clock
                        .observe(server_time_ms, local_before_ms, local_after_ms)?;
                Ok(MexcClockObservation {
                    server_time_ms,
                    offset_ms,
                })
            },
            crate::venue_inputs::read_outcome,
        )
        .await
    }

    async fn send_once(&self, call: &MexcRestCall) -> Result<MexcRawResponse, MexcRestClientError> {
        if call.endpoint.market_type() != self.market_type {
            return Err(MexcRequestError::WrongMarket.into());
        }
        let waiting = crate::venue_inputs::permit_span();
        self.limiter
            .acquire(call.endpoint, call.endpoint.signed())
            .await?;
        drop(waiting);
        let timestamp_ms = self.clock.signed_timestamp_ms(current_epoch_ms()?)?;
        let prepared = self.requests.prepare(call, timestamp_ms)?;
        let method = match prepared.method {
            MexcHttpMethod::Get => reqwest::Method::GET,
            MexcHttpMethod::Post => reqwest::Method::POST,
            MexcHttpMethod::Put => reqwest::Method::PUT,
            MexcHttpMethod::Delete => reqwest::Method::DELETE,
        };
        let mut request = self.http.request(method, prepared.url.clone());
        if let Some(body) = &prepared.body {
            request = request
                .header("Content-Type", "application/json")
                .body(body.clone());
        }
        if let Some(api_key) = prepared.spot_api_key() {
            request = request.header("X-MEXC-APIKEY", api_key);
        }
        if let Some((api_key, request_time_ms, signature, receive_window_ms)) =
            prepared.futures_headers()
        {
            request = request
                .header("ApiKey", api_key)
                .header("Request-Time", request_time_ms)
                .header("Signature", signature)
                .header("Recv-Window", receive_window_ms);
        }
        let venue_request = crate::venue_inputs::RestRequest::start();
        let mut response = request.send().await.map_err(|error| {
            let failure = crate::venue::authenticated_send_failure(&error);
            let maybe_sent = failure.maybe_sent;
            let error_path = error.url().map(|u| u.path().to_owned());
            let is_timeout = error.is_timeout();
            let is_connect = error.is_connect();
            let is_request = error.is_request();
            tracing::warn!(
                maybe_sent,
                // `without_url` keeps the signed query string out of the log.
                error = %error_chain(&error.without_url()),
                timeout = is_timeout,
                connect = is_connect,
                request = is_request,
                error.path = ?error_path,
                "MEXC REST transport error: request could not be dispatched"
            );
            MexcRestClientError::Transport {
                maybe_sent,
                phase: failure.phase,
                incident: None,
            }
        })?;
        venue_request.received(response.status());
        let http_status = response.status().as_u16();
        if response
            .content_length()
            .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
        {
            return Err(MexcRestClientError::ResponseTooLarge);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|error| {
            let is_timeout = error.is_timeout();
            tracing::warn!(
                error = %error_chain(&error.without_url()),
                timeout = is_timeout,
                body_bytes = body.len(),
                "MEXC REST transport error: response body was truncated"
            );
            let failure = crate::venue::authenticated_response_body_failure();
            MexcRestClientError::Transport {
                maybe_sent: failure.maybe_sent,
                phase: failure.phase,
                incident: None,
            }
        })? {
            let next_len = body
                .len()
                .checked_add(chunk.len())
                .ok_or(MexcRestClientError::ResponseTooLarge)?;
            if next_len > MAX_RESPONSE_BYTES {
                return Err(MexcRestClientError::ResponseTooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        if let Some(failure) = response_failure(self.market_type, http_status, &body)? {
            return Err(MexcRestClientError::Api(Box::new(failure)));
        }
        Ok(MexcRawResponse {
            http_status,
            body,
            rate_limit: self.limiter.snapshot(call.endpoint)?,
        })
    }
}

#[derive(Clone)]
pub struct MexcHttpClients {
    spot: MexcHttpClient,
    futures: MexcHttpClient,
}

impl fmt::Debug for MexcHttpClients {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MexcHttpClients")
            .field("spot", &self.spot)
            .field("futures", &self.futures)
            .finish()
    }
}

impl MexcHttpClients {
    pub fn new(config: &VenueConfig) -> Result<Self, MexcRestClientError> {
        let http = config
            .http
            .client()
            .map_err(|_| MexcRestClientError::ClientBuild)?;
        Self::with_http(config, http)
    }

    pub fn with_http(
        config: &VenueConfig,
        http: reqwest::Client,
    ) -> Result<Self, MexcRestClientError> {
        let limiter = MexcRateLimiter::default();
        Ok(Self {
            spot: MexcHttpClient::new(v1::MarketType::Spot, http.clone(), config, limiter.clone())?,
            futures: MexcHttpClient::new(v1::MarketType::Futures, http, config, limiter)?,
        })
    }

    #[must_use]
    pub fn spot(&self) -> &MexcHttpClient {
        &self.spot
    }

    #[must_use]
    pub fn futures(&self) -> &MexcHttpClient {
        &self.futures
    }

    pub async fn preflight(&self) -> MexcPreflightReport {
        let (spot, futures) = tokio::join!(self.spot.preflight(), self.futures.preflight());
        MexcPreflightReport { spot, futures }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MexcAuthenticatedPreflight {
    Ready,
    DisabledMissingCredentials,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MexcSubsystemPreflight {
    pub market_type: v1::MarketType,
    pub server_time_ms: i64,
    pub clock_offset_ms: i64,
    pub authenticated: MexcAuthenticatedPreflight,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MexcPreflightFailureKind {
    InvalidConfiguration,
    Reachability,
    UnsafeClock,
    Authentication,
    Throttled,
    InvalidResponse,
    Upstream,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcPreflightFailure {
    pub market_type: v1::MarketType,
    pub kind: MexcPreflightFailureKind,
    pub detail: String,
}

#[derive(Debug)]
pub struct MexcPreflightReport {
    pub spot: Result<MexcSubsystemPreflight, MexcPreflightFailure>,
    pub futures: Result<MexcSubsystemPreflight, MexcPreflightFailure>,
}

impl MexcHttpClient {
    async fn preflight(&self) -> Result<MexcSubsystemPreflight, MexcPreflightFailure> {
        let observation = self
            .synchronize_clock()
            .await
            .map_err(|error| self.preflight_failure(error))?;
        let authenticated = if self.has_credentials() {
            let endpoint = match self.market_type {
                v1::MarketType::Spot => MexcEndpoint::SpotAccount,
                v1::MarketType::Futures => MexcEndpoint::FuturesAccountAssets,
                v1::MarketType::Unspecified => {
                    return Err(MexcPreflightFailure {
                        market_type: self.market_type,
                        kind: MexcPreflightFailureKind::InvalidConfiguration,
                        detail: "MEXC preflight received an unspecified market".to_owned(),
                    });
                }
            };
            let call = MexcRestCall::new(
                endpoint,
                MexcHttpMethod::Get,
                Vec::<(String, String)>::new(),
                None,
            )
            .map_err(|error| self.preflight_failure(error.into()))?;
            self.request(&call)
                .await
                .map_err(|error| self.preflight_failure(error))?;
            MexcAuthenticatedPreflight::Ready
        } else {
            MexcAuthenticatedPreflight::DisabledMissingCredentials
        };
        Ok(MexcSubsystemPreflight {
            market_type: self.market_type,
            server_time_ms: observation.server_time_ms,
            clock_offset_ms: observation.offset_ms,
            authenticated,
        })
    }

    fn preflight_failure(&self, error: MexcRestClientError) -> MexcPreflightFailure {
        let kind = match &error {
            MexcRestClientError::Request(MexcRequestError::UnsafeClockOffset { .. }) => {
                MexcPreflightFailureKind::UnsafeClock
            }
            MexcRestClientError::Request(_) | MexcRestClientError::ClientBuild => {
                MexcPreflightFailureKind::InvalidConfiguration
            }
            MexcRestClientError::RateLimit(_) => MexcPreflightFailureKind::Throttled,
            MexcRestClientError::Transport { .. } | MexcRestClientError::SystemClock => {
                MexcPreflightFailureKind::Reachability
            }
            MexcRestClientError::Api(failure) => match failure.kind {
                MexcFailureKind::Authentication => MexcPreflightFailureKind::Authentication,
                MexcFailureKind::RateLimited | MexcFailureKind::IpBan => {
                    MexcPreflightFailureKind::Throttled
                }
                MexcFailureKind::TimestampRejected => MexcPreflightFailureKind::UnsafeClock,
                _ => MexcPreflightFailureKind::Upstream,
            },
            MexcRestClientError::InvalidResponse | MexcRestClientError::ResponseTooLarge => {
                MexcPreflightFailureKind::InvalidResponse
            }
        };
        MexcPreflightFailure {
            market_type: self.market_type,
            kind,
            detail: error.to_string(),
        }
    }
}

fn response_failure(
    market_type: v1::MarketType,
    http_status: u16,
    body: &[u8],
) -> Result<Option<MexcApiFailure>, MexcRestClientError> {
    let document: Value =
        authenticated_from_slice(body).map_err(|_| MexcRestClientError::InvalidResponse)?;
    let api_code = document.get("code").and_then(json_i64);
    let message = document
        .get("message")
        .and_then(Value::as_str)
        .or_else(|| document.get("msg").and_then(Value::as_str))
        .unwrap_or("MEXC returned an error without a message");
    let success = document.get("success").and_then(Value::as_bool);
    let success_status = (200..300).contains(&http_status);
    let envelope_success = match market_type {
        v1::MarketType::Spot => api_code.is_none_or(|code| code == 0),
        v1::MarketType::Futures => success != Some(false) && api_code.is_none_or(|code| code == 0),
        v1::MarketType::Unspecified => false,
    };
    if success_status && envelope_success {
        return Ok(None);
    }
    Ok(Some(MexcApiFailure::classify(
        market_type,
        http_status,
        api_code,
        message,
    )))
}

fn current_epoch_ms() -> Result<i64, MexcRestClientError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| MexcRestClientError::SystemClock)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| MexcRestClientError::SystemClock)
}

impl MexcApiFailure {
    #[must_use]
    pub fn classify(
        market_type: v1::MarketType,
        http_status: u16,
        api_code: Option<i64>,
        message: impl AsRef<str>,
    ) -> Self {
        let message = safe_message(message.as_ref());
        let kind = classify_failure(market_type, http_status, api_code);
        // A placement whose client order id the venue already holds is refused
        // under the venue's generic bad-request code, which also carries bad
        // signatures and bad keys. Observed on spot on 2026-10-01: code 400,
        // "duplicate client order id", answered while an order under that id was
        // live. The venue is stating that the state the command wanted already
        // holds, so the caller is not told its key is wrong.
        let kind = if kind == MexcFailureKind::Authentication
            && message
                .to_ascii_lowercase()
                .contains("duplicate client order id")
        {
            MexcFailureKind::IdempotentSuccess
        } else {
            kind
        };
        if kind == MexcFailureKind::UpstreamUnknown {
            tracing::warn!(
                market_type = ?market_type,
                http_status,
                api_code,
                message,
                "MEXC returned an uncatalogued upstream error"
            );
        }
        Self {
            market_type,
            http_status,
            api_code,
            message,
            kind,
        }
    }

    #[must_use]
    pub fn mutation_acceptance_may_be_ambiguous(&self) -> bool {
        (500..=599).contains(&self.http_status)
            || matches!(
                self.kind,
                MexcFailureKind::RetryableUpstream | MexcFailureKind::UpstreamUnknown
            )
    }
}

fn classify_failure(
    market_type: v1::MarketType,
    http_status: u16,
    api_code: Option<i64>,
) -> MexcFailureKind {
    let known = match market_type {
        v1::MarketType::Spot => match api_code {
            Some(400 | 401 | 403 | 602 | 10_072 | 700_001 | 700_002 | 700_006 | 700_007) => {
                Some(MexcFailureKind::Authentication)
            }
            Some(10_073 | 700_003) => Some(MexcFailureKind::TimestampRejected),
            Some(429) => Some(MexcFailureKind::RateLimited),
            Some(500 | 503 | 504 | 10_200 | 10_219 | 20_002) => {
                Some(MexcFailureKind::RetryableUpstream)
            }
            // -2011 answers a cancel that names no order; -2013 answers a read
            // of an order the venue does not hold. Both are the venue stating
            // the order is not there (observed 2026-10-01).
            Some(-2013 | -2011 | 22_222) => Some(MexcFailureKind::NotFound),
            Some(10_101 | 30_004 | 30_005) => Some(MexcFailureKind::InsufficientBalance),
            Some(
                30_000 | 30_001 | 30_002 | 30_003 | 30_010 | 30_014 | 30_016 | 30_018 | 30_019
                | 30_020 | 30_021 | 30_025 | 30_027 | 30_028 | 30_029 | 30_032,
            ) => Some(MexcFailureKind::FilterViolation),
            Some(
                26 | 10_007 | 10_095 | 10_096 | 10_097 | 10_102 | 10_222 | 10_232 | 20_001 | 30_026
                | 30_041 | 33_333 | 44_444 | 700_004 | 700_005 | 700_008 | 730_002,
            ) => Some(MexcFailureKind::InvalidOrder),
            Some(730_000 | 730_001 | 730_003) => Some(MexcFailureKind::UpstreamUnknown),
            Some(0) | None => None,
            Some(_) => Some(MexcFailureKind::UpstreamUnknown),
        },
        v1::MarketType::Futures => match api_code {
            Some(401 | 402 | 406 | 506 | 602 | 701..=704 | 1_000) => {
                Some(MexcFailureKind::Authentication)
            }
            Some(510 | 2_037) => Some(MexcFailureKind::RateLimited),
            // 2042 answers a placement whose external order id the venue
            // already holds, "Duplicate order ID" (observed 2026-10-01). It is
            // the state the command wanted already holding, not a bad request.
            Some(2_042) => Some(MexcFailureKind::IdempotentSuccess),
            Some(513 | 10_073) => Some(MexcFailureKind::TimestampRejected),
            Some(500 | 501 | 9_999 | 511) => Some(MexcFailureKind::RetryableUpstream),
            Some(603) => Some(MexcFailureKind::UpstreamUnknown),
            Some(2_005 | 2_018) => Some(MexcFailureKind::InsufficientBalance),
            Some(1_001 | 2_009 | 5_002) => Some(MexcFailureKind::NotFound),
            Some(
                1_002 | 1_003 | 2_003 | 2_004 | 2_007 | 2_008 | 2_011 | 2_013 | 2_014 | 2_015
                | 2_016 | 2_023 | 2_024 | 2_025 | 2_028 | 2_031 | 2_032 | 2_033 | 2_035 | 2_036
                | 2_038 | 6_001 | 6_002 | 6_005,
            ) => Some(MexcFailureKind::FilterViolation),
            Some(
                600
                | 601
                | 1_004
                | 2_001
                | 2_002
                | 2_006
                | 2_019
                | 2_021
                | 2_022
                | 2_026
                | 2_027
                | 2_029
                | 2_030
                | 3_001..=3_004
                | 4_001
                | 5_001
                | 5_003
                | 5_004
                | 6_003
                | 6_004,
            ) => Some(MexcFailureKind::InvalidOrder),
            Some(0) | None => None,
            Some(_) => Some(MexcFailureKind::UpstreamUnknown),
        },
        v1::MarketType::Unspecified => Some(MexcFailureKind::UpstreamUnknown),
    };
    if let Some(kind) = known {
        return kind;
    }
    match http_status {
        401 | 403 => MexcFailureKind::Authentication,
        404 => MexcFailureKind::NotFound,
        418 => MexcFailureKind::IpBan,
        429 => MexcFailureKind::RateLimited,
        500..=599 => MexcFailureKind::RetryableUpstream,
        200..=299 => MexcFailureKind::TerminalUpstream,
        _ => MexcFailureKind::TerminalUpstream,
    }
}

fn safe_message(message: &str) -> String {
    message
        .chars()
        .filter(|character| !character.is_control())
        .take(512)
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum MexcRateScope {
    Ip,
    Uid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcRateLimitSnapshot {
    pub path: String,
    pub ip_used: usize,
    pub uid_used: usize,
    pub ip_capacity: usize,
    pub uid_capacity: usize,
    pub window_ms: u64,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum MexcRateLimitError {
    #[error("MEXC rate-limit capacity is exhausted")]
    Exhausted { retry_after: Duration },
    #[error("MEXC rate-limit state lock was poisoned")]
    LockPoisoned,
    #[error("MEXC rate-limit configuration is invalid")]
    InvalidConfiguration,
}

struct MexcRateLimiterState {
    counters: BTreeMap<(MexcRateScope, MexcEndpoint), VecDeque<Instant>>,
}

struct MexcRateLimiterInner {
    ip_capacity: usize,
    uid_capacity: usize,
    window: Duration,
    state: Mutex<MexcRateLimiterState>,
}

#[derive(Clone)]
pub struct MexcRateLimiter {
    inner: Arc<MexcRateLimiterInner>,
}

impl fmt::Debug for MexcRateLimiter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MexcRateLimiter")
            .field("ip_capacity", &self.inner.ip_capacity)
            .field("uid_capacity", &self.inner.uid_capacity)
            .field("window", &self.inner.window)
            .finish_non_exhaustive()
    }
}

impl Default for MexcRateLimiter {
    fn default() -> Self {
        Self::with_limits(
            DEFAULT_IP_CAPACITY,
            DEFAULT_UID_CAPACITY,
            DEFAULT_RATE_WINDOW,
        )
        .expect("compiled MEXC rate limits are valid")
    }
}

impl MexcRateLimiter {
    pub fn with_limits(
        ip_capacity: usize,
        uid_capacity: usize,
        window: Duration,
    ) -> Result<Self, MexcRateLimitError> {
        if ip_capacity == 0 || uid_capacity == 0 || window.is_zero() {
            return Err(MexcRateLimitError::InvalidConfiguration);
        }
        Ok(Self {
            inner: Arc::new(MexcRateLimiterInner {
                ip_capacity,
                uid_capacity,
                window,
                state: Mutex::new(MexcRateLimiterState {
                    counters: BTreeMap::new(),
                }),
            }),
        })
    }

    pub async fn acquire(
        &self,
        endpoint: MexcEndpoint,
        authenticated: bool,
    ) -> Result<(), MexcRateLimitError> {
        loop {
            match self.try_acquire(endpoint, authenticated) {
                Ok(()) => return Ok(()),
                Err(MexcRateLimitError::Exhausted { retry_after }) => {
                    tokio::time::sleep(retry_after).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub fn try_acquire(
        &self,
        endpoint: MexcEndpoint,
        authenticated: bool,
    ) -> Result<(), MexcRateLimitError> {
        self.try_acquire_at(endpoint, authenticated, Instant::now())
    }

    fn try_acquire_at(
        &self,
        endpoint: MexcEndpoint,
        authenticated: bool,
        now: Instant,
    ) -> Result<(), MexcRateLimitError> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| MexcRateLimitError::LockPoisoned)?;
        let scopes = if authenticated {
            [Some(MexcRateScope::Ip), Some(MexcRateScope::Uid)]
        } else {
            [Some(MexcRateScope::Ip), None]
        };
        let window = self.window(endpoint);
        let mut retry_after = Duration::ZERO;
        for scope in scopes.into_iter().flatten() {
            let capacity = self.capacity(scope, endpoint);
            let counter = state.counters.entry((scope, endpoint)).or_default();
            evict(counter, now, window);
            if counter.len() >= capacity {
                let next = counter
                    .front()
                    .and_then(|oldest| oldest.checked_add(window))
                    .map(|reset| reset.saturating_duration_since(now))
                    .unwrap_or(window);
                retry_after = retry_after.max(next).max(Duration::from_millis(1));
            }
        }
        if !retry_after.is_zero() {
            return Err(MexcRateLimitError::Exhausted { retry_after });
        }
        for scope in scopes.into_iter().flatten() {
            state
                .counters
                .entry((scope, endpoint))
                .or_default()
                .push_back(now);
        }
        Ok(())
    }

    pub fn snapshot(
        &self,
        endpoint: MexcEndpoint,
    ) -> Result<MexcRateLimitSnapshot, MexcRateLimitError> {
        let now = Instant::now();
        let state = self
            .inner
            .state
            .lock()
            .map_err(|_| MexcRateLimitError::LockPoisoned)?;
        let window = self.window(endpoint);
        let ip_used = counter_len(&state, MexcRateScope::Ip, endpoint, now, window);
        let uid_used = counter_len(&state, MexcRateScope::Uid, endpoint, now, window);
        Ok(MexcRateLimitSnapshot {
            path: endpoint.path().to_owned(),
            ip_used,
            uid_used,
            ip_capacity: self.capacity(MexcRateScope::Ip, endpoint),
            uid_capacity: self.capacity(MexcRateScope::Uid, endpoint),
            window_ms: u64::try_from(window.as_millis()).unwrap_or(u64::MAX),
        })
    }

    fn window(&self, endpoint: MexcEndpoint) -> Duration {
        match endpoint {
            MexcEndpoint::SpotBatchOrders => Duration::from_secs(1),
            MexcEndpoint::FuturesOrderBatch => Duration::from_secs(2),
            _ => self.inner.window,
        }
    }
    fn capacity(&self, scope: MexcRateScope, endpoint: MexcEndpoint) -> usize {
        match endpoint {
            MexcEndpoint::SpotBatchOrders => return 2,
            MexcEndpoint::FuturesOrderBatch => return 1,
            _ => {}
        }

        match scope {
            MexcRateScope::Ip => self.inner.ip_capacity,
            MexcRateScope::Uid => self.inner.uid_capacity,
        }
    }
}

fn counter_len(
    state: &MexcRateLimiterState,
    scope: MexcRateScope,
    endpoint: MexcEndpoint,
    now: Instant,
    window: Duration,
) -> usize {
    state.counters.get(&(scope, endpoint)).map_or(0, |counter| {
        counter
            .iter()
            .filter(|stamp| now.saturating_duration_since(**stamp) < window)
            .count()
    })
}

fn evict(counter: &mut VecDeque<Instant>, now: Instant, window: Duration) {
    while counter
        .front()
        .is_some_and(|stamp| now.saturating_duration_since(*stamp) >= window)
    {
        counter.pop_front();
    }
}

fn validate_parameters(parameters: &[(String, String)]) -> Result<(), MexcRequestError> {
    for (index, (name, _)) in parameters.iter().enumerate() {
        if name.is_empty() || name.trim() != name {
            return Err(MexcRequestError::InvalidParameterName);
        }
        if matches!(name.as_str(), "timestamp" | "recvWindow" | "signature") {
            return Err(MexcRequestError::ReservedParameter(name.clone()));
        }
        if parameters[..index]
            .iter()
            .any(|(existing, _)| existing == name)
        {
            return Err(MexcRequestError::DuplicateParameter(name.clone()));
        }
    }
    Ok(())
}

fn encode_sorted_query(parameters: &[(String, String)]) -> String {
    let mut sorted = parameters.to_vec();
    sorted.sort();
    encode_form(&sorted)
}
