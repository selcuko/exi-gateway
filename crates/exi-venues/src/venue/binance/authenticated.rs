use super::execution::BinanceRestCall;
use crate::venue::encode_form;
use crate::venue::{authenticated_from_slice, error_chain, hmac_sha256_hex};
use crate::{
    AuthenticatedTransportCallOrigin, AuthenticatedTransportRequestKind, RestAuthority,
    RestAuthorityError, RestOrigin, RestWorkClass, SecretValue, VenueCredentials, VenueEndpoints,
};
use exi_contract::v1;
use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use url::Url;

const DEFAULT_RECV_WINDOW_MS: u64 = 5_000;
const MAX_CLOCK_OFFSET_MS: i64 = 10_000;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinanceHttpMethod {
    Get,
    Post,
    Delete,
    Put,
}

impl BinanceHttpMethod {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Delete => "DELETE",
            Self::Put => "PUT",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinanceRestScope {
    Spot,
    Futures,
}

impl BinanceRestScope {
    #[must_use]
    pub const fn market_type(self) -> v1::MarketType {
        match self {
            Self::Spot => v1::MarketType::Spot,
            Self::Futures => v1::MarketType::Futures,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinanceEndpoint {
    SpotAmendKeepPriority,
    SpotAllOrders,
    SpotAllOrderLists,
    SpotOrderList,
    SpotOrderListOco,
    SpotOrderListOto,
    SpotOrderListOtoco,
    SubAccounts,
    FuturesBatchOrders,
    FuturesAllOrders,
    FuturesAlgoOrder,
    FuturesAllAlgoOrders,
    FuturesBalance,

    SpotExchangeInfo,
    SpotOrder,
    SpotCancelReplace,
    SpotOpenOrders,
    SpotAccount,
    SpotFills,
    SpotTradeFee,
    ApiRestrictions,
    UniversalTransfer,
    DepositHistory,
    WithdrawalHistory,
    SpotServerTime,
    FuturesOrder,
    FuturesOpenOrders,
    FuturesCancelAllOrders,
    FuturesPositionRisk,
    FuturesAccount,
    FuturesFills,
    FuturesFundingIncome,
    FuturesCommissionRate,
    FuturesLeverageBracket,
    FuturesServerTime,
    FuturesExchangeInfo,
    FuturesListenKey,
    FuturesAccountConfig,
    FuturesSymbolConfig,
    FuturesLeverage,
    FuturesMarginType,
    FuturesPositionMode,
}

impl BinanceEndpoint {
    #[must_use]
    pub const fn scope(self) -> BinanceRestScope {
        match self {
            Self::SpotAmendKeepPriority => BinanceRestScope::Spot,
            Self::SpotAllOrders => BinanceRestScope::Spot,
            Self::SpotAllOrderLists => BinanceRestScope::Spot,
            Self::SpotOrderList => BinanceRestScope::Spot,
            Self::SpotOrderListOco => BinanceRestScope::Spot,
            Self::SpotOrderListOto => BinanceRestScope::Spot,
            Self::SpotOrderListOtoco => BinanceRestScope::Spot,
            Self::SubAccounts => BinanceRestScope::Spot,
            Self::FuturesBatchOrders => BinanceRestScope::Futures,
            Self::FuturesAllOrders => BinanceRestScope::Futures,
            Self::FuturesAlgoOrder => BinanceRestScope::Futures,
            Self::FuturesAllAlgoOrders => BinanceRestScope::Futures,
            Self::FuturesBalance => BinanceRestScope::Futures,

            Self::SpotExchangeInfo
            | Self::SpotOrder
            | Self::SpotCancelReplace
            | Self::SpotOpenOrders
            | Self::SpotAccount
            | Self::SpotFills
            | Self::SpotTradeFee
            | Self::ApiRestrictions
            | Self::UniversalTransfer
            | Self::DepositHistory
            | Self::WithdrawalHistory
            | Self::SpotServerTime => BinanceRestScope::Spot,
            Self::FuturesOrder
            | Self::FuturesOpenOrders
            | Self::FuturesCancelAllOrders
            | Self::FuturesPositionRisk
            | Self::FuturesAccount
            | Self::FuturesFills
            | Self::FuturesFundingIncome
            | Self::FuturesCommissionRate
            | Self::FuturesLeverageBracket
            | Self::FuturesServerTime
            | Self::FuturesExchangeInfo
            | Self::FuturesListenKey => BinanceRestScope::Futures,
            Self::FuturesAccountConfig
            | Self::FuturesSymbolConfig
            | Self::FuturesLeverage
            | Self::FuturesMarginType
            | Self::FuturesPositionMode => BinanceRestScope::Futures,
        }
    }

    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::SpotAmendKeepPriority => "/api/v3/order/amend/keepPriority",
            Self::SpotAllOrders => "/api/v3/allOrders",
            Self::SpotAllOrderLists => "/api/v3/allOrderList",
            Self::SpotOrderList => "/api/v3/orderList",
            Self::SpotOrderListOco => "/api/v3/orderList/oco",
            Self::SpotOrderListOto => "/api/v3/orderList/oto",
            Self::SpotOrderListOtoco => "/api/v3/orderList/otoco",
            Self::SubAccounts => "/sapi/v1/sub-account/list",
            Self::FuturesBatchOrders => "/fapi/v1/batchOrders",
            Self::FuturesAllOrders => "/fapi/v1/allOrders",
            Self::FuturesAlgoOrder => "/fapi/v1/algoOrder",
            Self::FuturesAllAlgoOrders => "/fapi/v1/allAlgoOrders",
            Self::FuturesBalance => "/fapi/v2/balance",

            Self::SpotExchangeInfo => "/api/v3/exchangeInfo",
            Self::SpotOrder => "/api/v3/order",
            Self::SpotCancelReplace => "/api/v3/order/cancelReplace",
            Self::SpotOpenOrders => "/api/v3/openOrders",
            Self::SpotAccount => "/api/v3/account",
            Self::SpotFills => "/api/v3/myTrades",
            Self::SpotTradeFee => "/sapi/v1/asset/tradeFee",
            Self::ApiRestrictions => "/sapi/v1/account/apiRestrictions",
            Self::UniversalTransfer => "/sapi/v1/asset/transfer",
            Self::DepositHistory => "/sapi/v1/capital/deposit/hisrec",
            Self::WithdrawalHistory => "/sapi/v1/capital/withdraw/history",
            Self::SpotServerTime => "/api/v3/time",
            Self::FuturesOrder => "/fapi/v1/order",
            Self::FuturesOpenOrders => "/fapi/v1/openOrders",
            Self::FuturesCancelAllOrders => "/fapi/v1/allOpenOrders",
            Self::FuturesPositionRisk => "/fapi/v2/positionRisk",
            Self::FuturesAccount => "/fapi/v2/account",
            Self::FuturesFills => "/fapi/v1/userTrades",
            Self::FuturesFundingIncome => "/fapi/v1/income",
            Self::FuturesCommissionRate => "/fapi/v1/commissionRate",
            Self::FuturesLeverageBracket => "/fapi/v1/leverageBracket",
            Self::FuturesServerTime => "/fapi/v1/time",
            Self::FuturesExchangeInfo => "/fapi/v1/exchangeInfo",
            Self::FuturesListenKey => "/fapi/v1/listenKey",
            Self::FuturesAccountConfig => "/fapi/v1/accountConfig",
            Self::FuturesSymbolConfig => "/fapi/v1/symbolConfig",
            Self::FuturesLeverage => "/fapi/v1/leverage",
            Self::FuturesMarginType => "/fapi/v1/marginType",
            Self::FuturesPositionMode => "/fapi/v1/positionSide/dual",
        }
    }

    #[must_use]
    pub const fn signed(self) -> bool {
        !matches!(
            self,
            Self::SpotExchangeInfo
                | Self::SpotServerTime
                | Self::FuturesServerTime
                | Self::FuturesExchangeInfo
                | Self::FuturesListenKey
        )
    }

    /// Binance's published weight of one call against its API's per-minute IP
    /// limit, the count `x-mbx-used-weight-1m` reports. The `/sapi/` endpoints
    /// count against Binance's separate SAPI limits, which EXI does not budget,
    /// and a futures order counts only against the order limits.
    #[must_use]
    pub fn request_weight(self, method: BinanceHttpMethod, parameters: &[(String, String)]) -> u32 {
        let has = |name: &str| parameters.iter().any(|(key, _)| key == name);
        match self {
            Self::SpotAmendKeepPriority => 4,
            Self::SpotAllOrders => 20,
            Self::SpotAllOrderLists => 20,
            Self::SpotOrderList => 1,
            Self::SpotOrderListOco => 1,
            Self::SpotOrderListOto => 1,
            Self::SpotOrderListOtoco => 1,
            Self::SubAccounts => 0,
            Self::FuturesBatchOrders => 5,
            Self::FuturesAllOrders => 5,
            Self::FuturesAlgoOrder if method == BinanceHttpMethod::Post => 0,
            Self::FuturesAlgoOrder => 1,
            Self::FuturesAllAlgoOrders => 5,
            Self::FuturesBalance => 5,

            Self::SpotExchangeInfo | Self::SpotAccount | Self::FuturesCommissionRate => 20,
            Self::SpotOrder if method == BinanceHttpMethod::Get => 4,
            Self::SpotOrder | Self::SpotCancelReplace => 1,
            Self::SpotOpenOrders if method == BinanceHttpMethod::Delete => 1,
            Self::SpotOpenOrders if has("symbol") => 6,
            Self::SpotOpenOrders => 80,
            Self::SpotFills if has("orderId") => 5,
            Self::SpotFills => 20,
            // These /sapi/ paths bill IP/UID weight in Binance's own separate
            // SAPI pools (12,000/min IP, 180,000/min UID), not this IP weight:
            // developers.binance.com/docs/wallet/general-info.
            Self::SpotTradeFee
            | Self::ApiRestrictions
            | Self::UniversalTransfer
            | Self::DepositHistory
            | Self::WithdrawalHistory => 0,
            Self::FuturesOrder
                if matches!(method, BinanceHttpMethod::Post | BinanceHttpMethod::Put) =>
            {
                0
            }
            Self::FuturesOpenOrders if !has("symbol") => 40,
            Self::FuturesPositionRisk
            | Self::FuturesAccount
            | Self::FuturesFills
            | Self::FuturesAccountConfig
            | Self::FuturesSymbolConfig => 5,
            Self::FuturesFundingIncome => 30,
            Self::SpotServerTime
            | Self::FuturesOrder
            | Self::FuturesOpenOrders
            | Self::FuturesCancelAllOrders
            | Self::FuturesLeverageBracket
            | Self::FuturesServerTime
            | Self::FuturesExchangeInfo
            | Self::FuturesListenKey
            | Self::FuturesLeverage
            | Self::FuturesMarginType
            | Self::FuturesPositionMode => 1,
        }
    }

    const fn requires_api_key(self) -> bool {
        !matches!(
            self,
            Self::SpotExchangeInfo
                | Self::SpotServerTime
                | Self::FuturesServerTime
                | Self::FuturesExchangeInfo
        )
    }

    fn supports_method(self, method: BinanceHttpMethod) -> bool {
        match self {
            Self::SpotAmendKeepPriority => method == BinanceHttpMethod::Put,
            Self::SpotAllOrders => method == BinanceHttpMethod::Get,
            Self::SpotAllOrderLists => method == BinanceHttpMethod::Get,
            Self::SpotOrderList => method == BinanceHttpMethod::Delete,
            Self::SpotOrderListOco => method == BinanceHttpMethod::Post,
            Self::SpotOrderListOto => method == BinanceHttpMethod::Post,
            Self::SpotOrderListOtoco => method == BinanceHttpMethod::Post,
            Self::SubAccounts => method == BinanceHttpMethod::Get,
            Self::FuturesBatchOrders => matches!(
                method,
                BinanceHttpMethod::Post | BinanceHttpMethod::Put | BinanceHttpMethod::Delete
            ),
            Self::FuturesAllOrders => method == BinanceHttpMethod::Get,
            Self::FuturesAlgoOrder => matches!(
                method,
                BinanceHttpMethod::Get | BinanceHttpMethod::Post | BinanceHttpMethod::Delete
            ),
            Self::FuturesAllAlgoOrders => method == BinanceHttpMethod::Get,
            Self::FuturesBalance => method == BinanceHttpMethod::Get,

            Self::SpotOrder => matches!(
                method,
                BinanceHttpMethod::Get | BinanceHttpMethod::Post | BinanceHttpMethod::Delete
            ),
            Self::FuturesOrder => matches!(
                method,
                BinanceHttpMethod::Get
                    | BinanceHttpMethod::Post
                    | BinanceHttpMethod::Put
                    | BinanceHttpMethod::Delete
            ),
            Self::SpotOpenOrders => {
                matches!(method, BinanceHttpMethod::Get | BinanceHttpMethod::Delete)
            }
            Self::SpotCancelReplace => method == BinanceHttpMethod::Post,
            Self::UniversalTransfer => {
                matches!(method, BinanceHttpMethod::Get | BinanceHttpMethod::Post)
            }
            Self::FuturesListenKey => matches!(
                method,
                BinanceHttpMethod::Post | BinanceHttpMethod::Put | BinanceHttpMethod::Delete
            ),
            Self::FuturesCancelAllOrders => method == BinanceHttpMethod::Delete,
            Self::FuturesLeverage | Self::FuturesMarginType | Self::FuturesPositionMode => {
                method == BinanceHttpMethod::Post
            }
            Self::SpotExchangeInfo
            | Self::SpotAccount
            | Self::SpotFills
            | Self::SpotTradeFee
            | Self::ApiRestrictions
            | Self::DepositHistory
            | Self::WithdrawalHistory
            | Self::SpotServerTime
            | Self::FuturesOpenOrders
            | Self::FuturesPositionRisk
            | Self::FuturesAccount
            | Self::FuturesFills
            | Self::FuturesFundingIncome
            | Self::FuturesCommissionRate
            | Self::FuturesLeverageBracket
            | Self::FuturesServerTime
            | Self::FuturesExchangeInfo
            | Self::FuturesAccountConfig
            | Self::FuturesSymbolConfig => method == BinanceHttpMethod::Get,
        }
    }
}

#[derive(Clone)]
pub struct BinanceSigner {
    api_key: SecretValue,
    api_secret: SecretValue,
}

impl fmt::Debug for BinanceSigner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BinanceSigner([REDACTED])")
    }
}

impl BinanceSigner {
    #[must_use]
    pub fn new(credentials: &VenueCredentials) -> Self {
        Self {
            api_key: credentials.api_key.clone(),
            api_secret: credentials.api_secret.clone(),
        }
    }

    pub(super) fn ws_api_auth_parameters(&self, timestamp_ms: i64) -> serde_json::Value {
        let query = format!(
            "apiKey={}&timestamp={timestamp_ms}",
            self.api_key.expose_secret()
        );
        serde_json::json!({
            "apiKey": self.api_key.expose_secret(),
            "timestamp": timestamp_ms,
            "signature": self.sign(&query),
        })
    }

    fn sign(&self, query: &str) -> String {
        hmac_sha256_hex(self.api_secret.expose_secret().as_bytes(), query.as_bytes())
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum BinanceRequestError {
    #[error("Binance request parameter names must be nonempty and trimmed")]
    InvalidParameterName,
    #[error("Binance request contains duplicate parameter {0}")]
    DuplicateParameter(String),
    #[error("Binance signed request timestamp must be nonnegative")]
    InvalidTimestamp,
    #[error("Binance recvWindow must be positive")]
    InvalidReceiveWindow,
    #[error("Binance endpoint URL could not be constructed")]
    InvalidEndpointUrl,
    #[error("Binance endpoint does not support HTTP method {method}")]
    InvalidHttpMethod { method: &'static str },
    #[error("Binance rate-limit response header is malformed")]
    InvalidRateLimitHeader,
    #[error("Binance clock observation is invalid")]
    InvalidClockObservation,
    #[error("Binance clock offset exceeds the signed-request safety bound")]
    UnsafeClockOffset { observed_ms: i64, maximum_ms: i64 },
}

#[derive(Clone)]
pub struct BinanceRequestBuilder {
    endpoints: VenueEndpoints,
    signer: BinanceSigner,
    recv_window_ms: u64,
}

impl fmt::Debug for BinanceRequestBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BinanceRequestBuilder")
            .field("endpoints", &self.endpoints)
            .field("signer", &self.signer)
            .field("recv_window_ms", &self.recv_window_ms)
            .finish()
    }
}

impl BinanceRequestBuilder {
    pub fn new(
        endpoints: VenueEndpoints,
        credentials: &VenueCredentials,
        recv_window_ms: u64,
    ) -> Result<Self, BinanceRequestError> {
        if recv_window_ms == 0 {
            return Err(BinanceRequestError::InvalidReceiveWindow);
        }
        Ok(Self {
            endpoints,
            signer: BinanceSigner::new(credentials),
            recv_window_ms,
        })
    }

    #[must_use]
    pub fn with_default_receive_window(
        endpoints: VenueEndpoints,
        credentials: &VenueCredentials,
    ) -> Self {
        Self {
            endpoints,
            signer: BinanceSigner::new(credentials),
            recv_window_ms: DEFAULT_RECV_WINDOW_MS,
        }
    }

    pub fn prepare<I, K, V>(
        &self,
        endpoint: BinanceEndpoint,
        method: BinanceHttpMethod,
        parameters: I,
        timestamp_ms: i64,
    ) -> Result<PreparedBinanceRequest, BinanceRequestError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let mut parameters = parameters
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect::<Vec<_>>();
        if !endpoint.supports_method(method) {
            return Err(BinanceRequestError::InvalidHttpMethod {
                method: method.as_str(),
            });
        }
        validate_parameters(&parameters)?;
        if endpoint.signed() {
            if timestamp_ms < 0 {
                return Err(BinanceRequestError::InvalidTimestamp);
            }
            parameters.push(("timestamp".to_owned(), timestamp_ms.to_string()));
            parameters.push(("recvWindow".to_owned(), self.recv_window_ms.to_string()));
            let unsigned_query = encode_form(&parameters);
            parameters.push(("signature".to_owned(), self.signer.sign(&unsigned_query)));
        }
        let mut url = self.base_url(endpoint.scope()).clone();
        url.set_path(endpoint.path());
        url.set_query(
            (!parameters.is_empty())
                .then(|| encode_form(&parameters))
                .as_deref(),
        );
        Ok(PreparedBinanceRequest {
            method,
            endpoint,
            url,
            api_key: endpoint
                .requires_api_key()
                .then(|| self.signer.api_key.clone()),
        })
    }

    fn base_url(&self, scope: BinanceRestScope) -> &Url {
        match scope {
            BinanceRestScope::Spot => &self.endpoints.spot_rest,
            BinanceRestScope::Futures => &self.endpoints.futures_rest,
        }
    }
}

pub struct PreparedBinanceRequest {
    pub method: BinanceHttpMethod,
    pub endpoint: BinanceEndpoint,
    pub url: Url,
    api_key: Option<SecretValue>,
}

impl PreparedBinanceRequest {
    pub fn api_key(&self) -> Option<&str> {
        self.api_key.as_ref().map(SecretValue::expose_secret)
    }
}

impl fmt::Debug for PreparedBinanceRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedBinanceRequest")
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
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct BinanceTimeOffset {
    offset_ms: Arc<AtomicI64>,
}

impl Default for BinanceTimeOffset {
    fn default() -> Self {
        Self {
            offset_ms: Arc::new(AtomicI64::new(0)),
        }
    }
}

impl BinanceTimeOffset {
    #[must_use]
    pub fn offset_ms(&self) -> i64 {
        self.offset_ms.load(Ordering::Acquire)
    }

    pub fn observe(
        &self,
        server_time_ms: i64,
        local_before_ms: i64,
        local_after_ms: i64,
    ) -> Result<i64, BinanceRequestError> {
        if server_time_ms < 0 || local_before_ms < 0 || local_after_ms < local_before_ms {
            return Err(BinanceRequestError::InvalidClockObservation);
        }
        let local_midpoint = local_before_ms
            .checked_add((local_after_ms - local_before_ms) / 2)
            .ok_or(BinanceRequestError::InvalidClockObservation)?;
        let observed_ms = server_time_ms
            .checked_sub(local_midpoint)
            .ok_or(BinanceRequestError::InvalidClockObservation)?;
        if observed_ms.unsigned_abs() > MAX_CLOCK_OFFSET_MS as u64 {
            return Err(BinanceRequestError::UnsafeClockOffset {
                observed_ms,
                maximum_ms: MAX_CLOCK_OFFSET_MS,
            });
        }
        self.offset_ms.store(observed_ms, Ordering::Release);
        Ok(observed_ms)
    }

    pub fn signed_timestamp_ms(&self, local_time_ms: i64) -> Result<i64, BinanceRequestError> {
        if local_time_ms < 0 {
            return Err(BinanceRequestError::InvalidTimestamp);
        }
        local_time_ms
            .checked_add(self.offset_ms())
            .filter(|value| *value >= 0)
            .ok_or(BinanceRequestError::InvalidTimestamp)
    }
}

pub use crate::venue::dispatch::VenueFailureKind as BinanceFailureKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceApiFailure {
    pub http_status: u16,
    pub api_code: Option<i64>,
    pub message: String,
    pub kind: BinanceFailureKind,
}

impl BinanceApiFailure {
    #[must_use]
    pub fn classify(
        http_status: u16,
        api_code: Option<i64>,
        message: impl Into<String>,
        scope: BinanceRestScope,
    ) -> Self {
        let message = message.into();
        let kind = classify_failure(http_status, api_code, &message, scope);
        Self {
            http_status,
            api_code,
            message,
            kind,
        }
    }

    #[must_use]
    pub fn mutation_acceptance_may_be_ambiguous(&self) -> bool {
        (500..=599).contains(&self.http_status)
            || matches!(self.api_code, Some(-1000 | -1006 | -1007 | -1016))
    }
}

/// Binance's own refusal as evidence for a deferral: its HTTP status, native
/// code, and the message it sent, so a deferral never carries EXI's estimate in
/// that place.
fn binance_deferral_evidence(failure: &BinanceApiFailure) -> String {
    match failure.api_code {
        Some(code) => format!(
            "Binance HTTP {} code {code}: {}",
            failure.http_status, failure.message
        ),
        None => format!("Binance HTTP {}: {}", failure.http_status, failure.message),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BinanceRateLimitObservation {
    pub request_weight_1m: Option<u64>,
    pub sapi_ip_weight_1m: Option<u64>,
    pub sapi_uid_weight_1m: Option<u64>,
    pub retry_after_s: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceRawResponse {
    pub http_status: u16,
    pub body: Vec<u8>,
    pub rate_limit: BinanceRateLimitObservation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceApiErrorContext {
    pub failure: BinanceApiFailure,
    pub rate_limit: BinanceRateLimitObservation,
}

#[derive(Debug, Error)]
pub enum BinanceRestClientError {
    #[error(transparent)]
    Request(#[from] BinanceRequestError),
    #[error("{}", crate::venue::authenticated_failure_text("Binance", *.maybe_sent, *.phase))]
    Transport {
        maybe_sent: bool,
        phase: crate::venue::AuthenticatedTransportFailurePhase,
        incident: Option<Box<exi_contract::v1::AuthenticatedTransportIncidentRef>>,
    },
    #[error("Binance returned an API failure: {0:?}")]
    Api(Box<BinanceApiErrorContext>),
    #[error("Binance returned an invalid response")]
    InvalidResponse,
    #[error("Binance response exceeded the bounded body limit")]
    ResponseTooLarge,
    #[error("system clock is before the Unix epoch or exceeds the signed timestamp range")]
    SystemClock,
}

#[derive(Clone)]
pub struct BinanceRestClient {
    http: reqwest::Client,
    requests: BinanceRequestBuilder,
    clock: BinanceTimeOffset,
}

#[derive(Debug, Error)]
pub enum BinanceScheduledRestError {
    #[error(transparent)]
    Authority(#[from] RestAuthorityError),
    #[error(transparent)]
    Client(#[from] BinanceRestClientError),
}

#[derive(Clone)]
pub struct BinanceScheduledRestClient {
    client: BinanceRestClient,
    authority: RestAuthority,
    client_id: String,
    call_origin: AuthenticatedTransportCallOrigin,
}

impl fmt::Debug for BinanceScheduledRestClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BinanceScheduledRestClient")
            .field("client", &self.client)
            .field("client_id", &self.client_id)
            .field("call_origin", &self.call_origin)
            .finish_non_exhaustive()
    }
}

impl BinanceScheduledRestClient {
    /// The wall clock of the authority that schedules this client.
    pub(super) fn wall_clock(&self) -> crate::clock::WallClock {
        self.authority.wall_clock()
    }

    /// The client a consumer command or read uses: the origin is attempted and
    /// answered with the venue's or transport's actual fact.
    pub fn new(
        client: BinanceRestClient,
        authority: RestAuthority,
        client_id: impl Into<String>,
    ) -> Self {
        Self::with_call_origin(
            client,
            authority,
            client_id,
            AuthenticatedTransportCallOrigin::Consumer,
        )
    }

    /// The client for the work origin the caller declared on its scope: a
    /// consumer command or read, or EXI's own maintenance work.
    pub fn for_work_origin(
        client: BinanceRestClient,
        authority: RestAuthority,
        client_id: impl Into<String>,
        call_origin: AuthenticatedTransportCallOrigin,
    ) -> Self {
        Self::with_call_origin(client, authority, client_id, call_origin)
    }

    /// The client EXI's own private-session upkeep uses: the origin's single
    /// bounded recovery lane paces it.
    pub fn recovery(
        client: BinanceRestClient,
        authority: RestAuthority,
        client_id: impl Into<String>,
    ) -> Self {
        Self::with_call_origin(
            client,
            authority,
            client_id,
            AuthenticatedTransportCallOrigin::ExiRecovery,
        )
    }

    fn with_call_origin(
        client: BinanceRestClient,
        authority: RestAuthority,
        client_id: impl Into<String>,
        call_origin: AuthenticatedTransportCallOrigin,
    ) -> Self {
        let client_id = client_id.into();
        let client_id = crate::client_id::normalize_client_id(&client_id).to_owned();
        Self {
            client,
            authority,
            client_id,
            call_origin,
        }
    }

    pub async fn request(
        &self,
        account: &v1::AccountIdentity,
        call: &BinanceRestCall,
    ) -> Result<BinanceRawResponse, BinanceScheduledRestError> {
        crate::venue::answer_timestamp_refusal(
            "binance",
            self.send_scheduled(account, call).await,
            |refusal| {
                matches!(
                    refusal,
                    BinanceScheduledRestError::Client(BinanceRestClientError::Api(context))
                        if context.failure.api_code == Some(-1021)
                )
            },
            || self.synchronize_clock(account, call.scope()),
        )
        .await
    }

    async fn send_scheduled(
        &self,
        account: &v1::AccountIdentity,
        call: &BinanceRestCall,
    ) -> Result<BinanceRawResponse, BinanceScheduledRestError> {
        let venue = v1::ExiVenue::try_from(account.venue).map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account venue is invalid")
        })?;
        let mut transport_url = self.client.requests.base_url(call.scope()).clone();
        transport_url.set_query(None);
        let origin = RestOrigin::from_url(&transport_url)?;
        let request_kind = if call.method() == BinanceHttpMethod::Get {
            AuthenticatedTransportRequestKind::ReadOnly
        } else {
            AuthenticatedTransportRequestKind::Mutation
        };
        let market_type = call.scope().market_type();
        let consumes_order_count = call.consumes_order_count();
        if call.scope() == BinanceRestScope::Spot && consumes_order_count {
            self.authority
                .check_order_count_deferral(&origin, account, market_type)?;
        }
        let mut transport_permit = match self.call_origin {
            AuthenticatedTransportCallOrigin::Consumer => self
                .authority
                .acquire_authenticated_transport(&origin, request_kind)?,
            AuthenticatedTransportCallOrigin::ExiRecovery => self
                .authority
                .acquire_recovery_transport(&origin, request_kind)?,
        };
        tracing::debug!(
            origin = transport_permit.origin().as_str(),
            probe = transport_permit.is_probe(),
            consumer = transport_permit.is_consumer_attempt(),
            work_class = ?call.work_class(),
            "authenticated REST attempt admitted to transport"
        );
        let weight = call.request_weight();
        let permit = match self.call_origin {
            AuthenticatedTransportCallOrigin::Consumer => self.authority.acquire_authenticated(
                &self.client_id,
                call.work_class(),
                account,
                market_type,
                weight,
            ),
            AuthenticatedTransportCallOrigin::ExiRecovery => {
                self.authority.acquire_recovery_authenticated(
                    &self.client_id,
                    call.work_class(),
                    account,
                    market_type,
                    weight,
                )
            }
        };
        let permit = permit.map_err(BinanceScheduledRestError::from)?;
        let timestamp_ms = self
            .client
            .clock
            .signed_timestamp_ms(current_epoch_ms()?)
            .map_err(BinanceRestClientError::from)?;
        let mut outcome = self
            .client
            .send_once(
                call.endpoint(),
                call.method(),
                call.parameters().to_vec(),
                timestamp_ms,
            )
            .await;
        drop(permit);
        match &mut outcome {
            Ok(_) | Err(BinanceRestClientError::Api(_)) => {
                transport_permit.observe_decoded_reply()?;
            }
            Err(BinanceRestClientError::Transport {
                phase, incident, ..
            }) => {
                *incident = Some(Box::new(transport_permit.observe_failure(*phase)?));
            }
            Err(BinanceRestClientError::InvalidResponse)
            | Err(BinanceRestClientError::ResponseTooLarge) => {
                transport_permit.observe_failure(
                    crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
                )?;
            }
            Err(BinanceRestClientError::Request(_)) | Err(BinanceRestClientError::SystemClock) => {}
        }
        match &outcome {
            Ok(response) => {
                self.authority
                    .observe_rate_feedback(&response.rate_limit.feedback(market_type), venue)?;
            }
            Err(BinanceRestClientError::Api(context)) => {
                self.authority
                    .observe_rate_feedback(&context.rate_limit.feedback(market_type), venue)?;
            }
            _ => {}
        }
        if let Err(BinanceRestClientError::Api(context)) = &outcome {
            if matches!(
                context.failure.kind,
                BinanceFailureKind::RateLimited | BinanceFailureKind::IpBan
            ) {
                let retry_after =
                    Duration::from_secs(context.rate_limit.retry_after_s.unwrap_or(1));
                // The venue's answer is the outcome; a failed bookkeeping write
                // must not replace it.
                // Spot -1015 names the account's new-order count, not the IP's
                // request-weight limit. Reads and cancels may still be sent.
                let order_count = call.scope() == BinanceRestScope::Spot
                    && context.failure.http_status == 429
                    && context.failure.api_code == Some(-1015);
                if context.failure.kind == BinanceFailureKind::IpBan {
                    if let Some(seconds) = context.rate_limit.retry_after_s {
                        self.authority.record_ip_ban(
                            venue,
                            market_type,
                            Duration::from_secs(seconds),
                            &binance_deferral_evidence(&context.failure),
                        )?;
                    }
                } else if let Some(seconds) = context.rate_limit.retry_after_s {
                    let record = if order_count {
                        RestAuthority::record_order_count_deferral
                    } else {
                        RestAuthority::record_venue_deferral
                    };
                    if let Err(error) = record(
                        &self.authority,
                        &origin,
                        account,
                        market_type,
                        Duration::from_secs(seconds),
                        &binance_deferral_evidence(&context.failure),
                    ) {
                        tracing::warn!(%error, "failed to record Binance's own deferral");
                    }
                }
                if !order_count {
                    if let Err(error) = self.authority.throttle_authenticated_scope(
                        account,
                        call.scope().market_type(),
                        retry_after,
                    ) {
                        tracing::warn!(%error, "failed to teach Binance throttling to REST authority");
                    }
                }
            }
        }
        outcome.map_err(Into::into)
    }

    async fn synchronize_clock(
        &self,
        account: &v1::AccountIdentity,
        scope: BinanceRestScope,
    ) -> Result<(), BinanceScheduledRestError> {
        let venue = v1::ExiVenue::try_from(account.venue).map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account venue is invalid")
        })?;
        // Clock repair is EXI's own maintenance work: EXI's own public estimate
        // paces it, and a venue-issued deferral defers it. The permit is taken in
        // the clock read's cell, so its span names the clock read.
        let permit = crate::venue_inputs::rest_operation(
            "get_exchange_time",
            async {
                let _waiting = crate::venue_inputs::permit_span();
                self.authority.acquire_recovery_public(
                    &self.client_id,
                    RestWorkClass::ClockCorrectness,
                    venue,
                    scope.market_type(),
                    1,
                )
            },
            |_| crate::venue_inputs::Outcome::Decoded,
        )
        .await?;
        self.client.synchronize_clock(scope).await?;
        drop(permit);
        Ok(())
    }
}

impl fmt::Debug for BinanceRestClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BinanceRestClient")
            .field("requests", &self.requests)
            .field("clock_offset_ms", &self.clock.offset_ms())
            .finish_non_exhaustive()
    }
}

impl BinanceRestClient {
    pub fn new(
        http: reqwest::Client,
        endpoints: VenueEndpoints,
        credentials: &VenueCredentials,
        recv_window_ms: u64,
    ) -> Result<Self, BinanceRequestError> {
        Ok(Self {
            http,
            requests: BinanceRequestBuilder::new(endpoints, credentials, recv_window_ms)?,
            clock: BinanceTimeOffset::default(),
        })
    }

    #[must_use]
    pub(super) fn public_history_key(&self) -> SecretValue {
        self.requests.signer.api_key.clone()
    }

    pub fn clock(&self) -> &BinanceTimeOffset {
        &self.clock
    }

    /// The URL one endpoint is read from, without query or credentials.
    #[must_use]
    pub fn source_endpoint(&self, endpoint: BinanceEndpoint) -> String {
        let mut url = self.requests.base_url(endpoint.scope()).clone();
        url.set_path(endpoint.path());
        url.set_query(None);
        url.set_fragment(None);
        url.to_string()
    }

    pub async fn synchronize_clock(
        &self,
        scope: BinanceRestScope,
    ) -> Result<i64, BinanceRestClientError> {
        crate::venue_inputs::rest_operation(
            "get_exchange_time",
            async {
                let endpoint = match scope.market_type() {
                    v1::MarketType::Spot => BinanceEndpoint::SpotServerTime,
                    v1::MarketType::Futures => BinanceEndpoint::FuturesServerTime,
                    v1::MarketType::Unspecified => {
                        unreachable!("Binance REST scopes specify a market")
                    }
                };
                let local_before_ms = current_epoch_ms()?;
                let response = self
                    .send_once(
                        endpoint,
                        BinanceHttpMethod::Get,
                        Vec::<(String, String)>::new(),
                        local_before_ms,
                    )
                    .await?;
                let local_after_ms = current_epoch_ms()?;
                let value: serde_json::Value = authenticated_from_slice(&response.body)
                    .map_err(|_| BinanceRestClientError::InvalidResponse)?;
                let server_time_ms = value
                    .get("serverTime")
                    .and_then(serde_json::Value::as_i64)
                    .ok_or(BinanceRestClientError::InvalidResponse)?;
                self.clock
                    .observe(server_time_ms, local_before_ms, local_after_ms)
                    .map_err(Into::into)
            },
            crate::venue_inputs::read_outcome,
        )
        .await
    }

    pub async fn request<I, K, V>(
        &self,
        endpoint: BinanceEndpoint,
        method: BinanceHttpMethod,
        parameters: I,
    ) -> Result<BinanceRawResponse, BinanceRestClientError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let parameters = parameters
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect::<Vec<_>>();
        let timestamp_ms = self.clock.signed_timestamp_ms(current_epoch_ms()?)?;
        crate::venue::answer_timestamp_refusal(
            "binance",
            self.send_once(endpoint, method, parameters, timestamp_ms)
                .await,
            |refusal| {
                matches!(
                    refusal,
                    BinanceRestClientError::Api(context) if context.failure.api_code == Some(-1021)
                )
            },
            || async { self.synchronize_clock(endpoint.scope()).await.map(|_| ()) },
        )
        .await
    }

    async fn send_once(
        &self,
        endpoint: BinanceEndpoint,
        method: BinanceHttpMethod,
        parameters: Vec<(String, String)>,
        timestamp_ms: i64,
    ) -> Result<BinanceRawResponse, BinanceRestClientError> {
        let prepared = self
            .requests
            .prepare(endpoint, method, parameters, timestamp_ms)?;
        let request_method = match method {
            BinanceHttpMethod::Get => reqwest::Method::GET,
            BinanceHttpMethod::Post => reqwest::Method::POST,
            BinanceHttpMethod::Delete => reqwest::Method::DELETE,
            BinanceHttpMethod::Put => reqwest::Method::PUT,
        };
        let mut request = self.http.request(request_method, prepared.url.clone());
        if let Some(api_key) = prepared.api_key() {
            request = request.header("X-MBX-APIKEY", api_key);
        }
        let venue_request = crate::venue_inputs::RestRequest::start();
        let response_result = request.send().await;
        let mut response = response_result.map_err(|error| {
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
                "Binance REST transport error: request could not be dispatched"
            );
            BinanceRestClientError::Transport {
                maybe_sent,
                phase: failure.phase,
                incident: None,
            }
        })?;
        venue_request.received(response.status());
        let http_status = response.status().as_u16();
        let rate_limit =
            BinanceRateLimitObservation::from_headers(response.headers().iter().filter_map(
                |(name, value)| value.to_str().ok().map(|value| (name.as_str(), value)),
            ))?;
        if response
            .content_length()
            .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
        {
            return Err(BinanceRestClientError::ResponseTooLarge);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|error| {
            let is_timeout = error.is_timeout();
            tracing::warn!(
                error = %error_chain(&error.without_url()),
                timeout = is_timeout,
                body_bytes = body.len(),
                "Binance REST transport error: response body was truncated"
            );
            let failure = crate::venue::authenticated_response_body_failure();
            BinanceRestClientError::Transport {
                maybe_sent: failure.maybe_sent,
                phase: failure.phase,
                incident: None,
            }
        })? {
            let next_len = body
                .len()
                .checked_add(chunk.len())
                .ok_or(BinanceRestClientError::ResponseTooLarge)?;
            if next_len > MAX_RESPONSE_BYTES {
                return Err(BinanceRestClientError::ResponseTooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        if (200..300).contains(&http_status)
            || (http_status == 409 && endpoint == BinanceEndpoint::SpotCancelReplace)
        {
            return Ok(BinanceRawResponse {
                http_status,
                body,
                rate_limit,
            });
        }
        let error: serde_json::Value =
            authenticated_from_slice(&body).map_err(|_| BinanceRestClientError::InvalidResponse)?;
        let api_code = error.get("code").and_then(serde_json::Value::as_i64);
        let message = error
            .get("msg")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("Binance returned an error without a message");
        Err(BinanceRestClientError::Api(Box::new(
            BinanceApiErrorContext {
                failure: BinanceApiFailure::classify(
                    http_status,
                    api_code,
                    message,
                    endpoint.scope(),
                ),
                rate_limit,
            },
        )))
    }
}

impl BinanceRateLimitObservation {
    pub fn from_headers<'a, I, K, V>(headers: I) -> Result<Self, BinanceRequestError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str> + 'a,
        V: AsRef<str> + 'a,
    {
        let mut observation = Self::default();
        for (name, value) in headers {
            let name = name.as_ref();
            let target = if name.eq_ignore_ascii_case("x-mbx-used-weight-1m") {
                &mut observation.request_weight_1m
            } else if name.eq_ignore_ascii_case("x-sapi-used-ip-weight-1m") {
                &mut observation.sapi_ip_weight_1m
            } else if name.eq_ignore_ascii_case("x-sapi-used-uid-weight-1m") {
                &mut observation.sapi_uid_weight_1m
            } else if name.eq_ignore_ascii_case("retry-after") {
                &mut observation.retry_after_s
            } else {
                continue;
            };
            *target = Some(
                value
                    .as_ref()
                    .parse::<u64>()
                    .map_err(|_| BinanceRequestError::InvalidRateLimitHeader)?,
            );
        }
        Ok(observation)
    }
}

fn validate_parameters(parameters: &[(String, String)]) -> Result<(), BinanceRequestError> {
    for (index, (name, _)) in parameters.iter().enumerate() {
        if name.is_empty() || name.trim() != name {
            return Err(BinanceRequestError::InvalidParameterName);
        }
        if parameters[..index]
            .iter()
            .any(|(existing, _)| existing == name)
        {
            return Err(BinanceRequestError::DuplicateParameter(name.clone()));
        }
    }
    Ok(())
}

fn classify_failure(
    http_status: u16,
    api_code: Option<i64>,
    message: &str,
    scope: BinanceRestScope,
) -> BinanceFailureKind {
    if http_status == 418 {
        return BinanceFailureKind::IpBan;
    }
    if api_code == Some(-2010) {
        let normalized = message.to_ascii_lowercase();
        return if normalized.contains("insufficient") || normalized.contains("balance") {
            BinanceFailureKind::InsufficientBalance
        } else if normalized.contains("immediately match") {
            // A maker-only order that would take liquidity.
            BinanceFailureKind::InvalidOrder
        } else {
            BinanceFailureKind::InvalidArgument
        };
    }
    if api_code == Some(-1013) {
        return if scope == BinanceRestScope::Futures {
            BinanceFailureKind::InvalidArgument
        } else {
            BinanceFailureKind::FilterViolation
        };
    }
    match api_code {
        Some(-1000 | -1006 | -1007 | -1008 | -1016) => {
            return BinanceFailureKind::RetryableUpstream;
        }
        Some(-1003 | -1015) => return BinanceFailureKind::RateLimited,
        Some(-1022 | -2014 | -2015) => return BinanceFailureKind::Authentication,
        Some(-1111 | -4164 | -5022) => return BinanceFailureKind::FilterViolation,
        Some(-2019) => return BinanceFailureKind::InsufficientBalance,
        Some(-2013 | -2011) => return BinanceFailureKind::NotFound,
        Some(-4046) => return BinanceFailureKind::IdempotentSuccess,
        Some(-2022) => return BinanceFailureKind::ReduceOnlyRejected,
        Some(-1021 | -1100 | -1101 | -1102 | -1117 | -1118 | -1121) => {
            return BinanceFailureKind::InvalidArgument
        }
        _ => {}
    }
    match http_status {
        401 | 403 => BinanceFailureKind::Authentication,
        429 => BinanceFailureKind::RateLimited,
        500..=599 => BinanceFailureKind::RetryableUpstream,
        _ => BinanceFailureKind::TerminalUpstream,
    }
}

fn current_epoch_ms() -> Result<i64, BinanceRestClientError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| BinanceRestClientError::SystemClock)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| BinanceRestClientError::SystemClock)
}

impl BinanceRateLimitObservation {
    /// The answering API's own minute count. A `/sapi/` answer carries only
    /// the separate SAPI counts, which EXI does not budget.
    pub fn feedback(&self, market_type: v1::MarketType) -> crate::rest_authority::RateFeedback {
        crate::rest_authority::RateFeedback {
            request_usage: self.request_weight_1m.map(|used| (market_type, used)),
        }
    }
}
