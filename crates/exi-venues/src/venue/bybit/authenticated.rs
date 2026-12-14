use super::execution::{BybitEndpoint, BybitHttpMethod, BybitParameterValue, BybitRestCall};
use crate::venue::{authenticated_from_slice, error_chain, hmac_sha256_hex};
use crate::{
    AuthenticatedTransportCallOrigin, AuthenticatedTransportRequestKind, RestAuthority,
    RestAuthorityError, RestOrigin, RestWorkClass, SecretValue, VenueCredentials, VenueEndpoints,
};
use exi_contract::v1;
use serde_json::Value;
use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use url::Url;

const DEFAULT_RECV_WINDOW_MS: u64 = 5_000;
const MAX_CLOCK_OFFSET_MS: i64 = 10_000;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
pub(super) const IP_BAN_DURATION: Duration = Duration::from_secs(10 * 60);

#[derive(Clone)]
pub struct BybitSigner {
    api_key: SecretValue,
    api_secret: SecretValue,
}

impl fmt::Debug for BybitSigner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BybitSigner")
            .field("api_key", &"[REDACTED]")
            .field("api_secret", &"[REDACTED]")
            .finish()
    }
}

impl BybitSigner {
    #[must_use]
    pub fn new(credentials: &VenueCredentials) -> Self {
        Self {
            api_key: credentials.api_key.clone(),
            api_secret: credentials.api_secret.clone(),
        }
    }

    fn sign(&self, timestamp_ms: i64, recv_window_ms: u64, payload: &str) -> String {
        let preimage = format!(
            "{timestamp_ms}{}{recv_window_ms}{payload}",
            self.api_key.expose_secret()
        );
        hmac_sha256_hex(
            self.api_secret.expose_secret().as_bytes(),
            preimage.as_bytes(),
        )
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum BybitRequestError {
    #[error("Bybit receive window must be positive")]
    InvalidReceiveWindow,
    #[error("Bybit signed timestamp must be nonnegative")]
    InvalidTimestamp,
    #[error("Bybit endpoint does not support HTTP method {method}")]
    InvalidHttpMethod { method: &'static str },
    #[error("Bybit request parameter name is invalid")]
    InvalidParameterName,
    #[error("Bybit request parameter is duplicated: {0}")]
    DuplicateParameter(String),
    #[error("Bybit rate-limit response header is invalid")]
    InvalidRateLimitHeader,
    #[error("Bybit clock observation is invalid")]
    InvalidClockObservation,
    #[error("Bybit clock offset {observed_ms}ms exceeds the {maximum_ms}ms safety bound")]
    UnsafeClockOffset { observed_ms: i64, maximum_ms: i64 },
}

#[derive(Clone)]
pub struct BybitRequestBuilder {
    endpoints: VenueEndpoints,
    signer: BybitSigner,
    recv_window_ms: u64,
}

impl fmt::Debug for BybitRequestBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BybitRequestBuilder")
            .field(
                "spot_origin",
                &self.endpoints.spot_rest.origin().ascii_serialization(),
            )
            .field(
                "futures_origin",
                &self.endpoints.futures_rest.origin().ascii_serialization(),
            )
            .field("recv_window_ms", &self.recv_window_ms)
            .field("signer", &self.signer)
            .finish()
    }
}

impl BybitRequestBuilder {
    pub fn new(
        endpoints: VenueEndpoints,
        credentials: &VenueCredentials,
        recv_window_ms: u64,
    ) -> Result<Self, BybitRequestError> {
        if recv_window_ms == 0 {
            return Err(BybitRequestError::InvalidReceiveWindow);
        }
        Ok(Self {
            endpoints,
            signer: BybitSigner::new(credentials),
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
            signer: BybitSigner::new(credentials),
            recv_window_ms: DEFAULT_RECV_WINDOW_MS,
        }
    }

    fn prepare(
        &self,
        call: &BybitRestCall,
        timestamp_ms: i64,
    ) -> Result<PreparedBybitRequest, BybitRequestError> {
        if !call.endpoint().supports_method(call.method()) {
            return Err(BybitRequestError::InvalidHttpMethod {
                method: call.method().as_str(),
            });
        }
        validate_parameters(call.parameters())?;
        if call.endpoint().signed() && timestamp_ms < 0 {
            return Err(BybitRequestError::InvalidTimestamp);
        }
        let mut url = self.base_url(call).clone();
        url.set_path(call.endpoint().path());
        let (body, payload) = match call.method() {
            BybitHttpMethod::Get => {
                let query = encode_query(call.parameters());
                url.set_query((!query.is_empty()).then_some(query.as_str()));
                (None, query)
            }
            BybitHttpMethod::Post => {
                let body = encode_json_body(call.parameters());
                (Some(body.clone()), body)
            }
        };
        let authentication = call
            .endpoint()
            .signed()
            .then(|| BybitAuthenticationHeaders {
                api_key: self.signer.api_key.clone(),
                timestamp_ms,
                signature: SecretValue::new(self.signer.sign(
                    timestamp_ms,
                    self.recv_window_ms,
                    &payload,
                )),
                recv_window_ms: self.recv_window_ms,
            });
        Ok(PreparedBybitRequest {
            method: call.method(),
            endpoint: call.endpoint(),
            url,
            body,
            authentication,
        })
    }

    fn base_url(&self, call: &BybitRestCall) -> &Url {
        if call.endpoint() == BybitEndpoint::ServerTime
            || call.market_type() == v1::MarketType::Spot
        {
            &self.endpoints.spot_rest
        } else {
            &self.endpoints.futures_rest
        }
    }
}

#[derive(Clone)]
struct BybitAuthenticationHeaders {
    api_key: SecretValue,
    timestamp_ms: i64,
    signature: SecretValue,
    recv_window_ms: u64,
}

pub struct PreparedBybitRequest {
    method: BybitHttpMethod,
    endpoint: BybitEndpoint,
    url: Url,
    body: Option<String>,
    authentication: Option<BybitAuthenticationHeaders>,
}

impl fmt::Debug for PreparedBybitRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedBybitRequest")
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
pub struct BybitTimeOffset {
    offset_ms: Arc<AtomicI64>,
}

impl Default for BybitTimeOffset {
    fn default() -> Self {
        Self {
            offset_ms: Arc::new(AtomicI64::new(0)),
        }
    }
}

impl BybitTimeOffset {
    #[must_use]
    pub fn offset_ms(&self) -> i64 {
        self.offset_ms.load(Ordering::Acquire)
    }

    pub fn observe(
        &self,
        server_time_ms: i64,
        local_before_ms: i64,
        local_after_ms: i64,
    ) -> Result<i64, BybitRequestError> {
        if server_time_ms < 0 || local_before_ms < 0 || local_after_ms < local_before_ms {
            return Err(BybitRequestError::InvalidClockObservation);
        }
        let midpoint = local_before_ms
            .checked_add((local_after_ms - local_before_ms) / 2)
            .ok_or(BybitRequestError::InvalidClockObservation)?;
        let observed_ms = server_time_ms
            .checked_sub(midpoint)
            .ok_or(BybitRequestError::InvalidClockObservation)?;
        if observed_ms.unsigned_abs() > MAX_CLOCK_OFFSET_MS as u64 {
            return Err(BybitRequestError::UnsafeClockOffset {
                observed_ms,
                maximum_ms: MAX_CLOCK_OFFSET_MS,
            });
        }
        self.offset_ms.store(observed_ms, Ordering::Release);
        Ok(observed_ms)
    }

    pub fn signed_timestamp_ms(&self, local_time_ms: i64) -> Result<i64, BybitRequestError> {
        if local_time_ms < 0 {
            return Err(BybitRequestError::InvalidTimestamp);
        }
        local_time_ms
            .checked_add(self.offset_ms())
            .filter(|value| *value >= 0)
            .ok_or(BybitRequestError::InvalidTimestamp)
    }
}

pub use crate::venue::dispatch::VenueFailureKind as BybitFailureKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BybitApiFailure {
    pub http_status: u16,
    pub return_code: Option<i64>,
    pub message: String,
    pub kind: BybitFailureKind,
}

impl BybitApiFailure {
    #[must_use]
    pub fn classify(
        http_status: u16,
        return_code: Option<i64>,
        message: impl Into<String>,
    ) -> Self {
        let message = message.into();
        Self {
            http_status,
            return_code,
            kind: classify_failure(http_status, return_code, &message),
            message,
        }
    }

    #[must_use]
    pub fn mutation_acceptance_may_be_ambiguous(&self) -> bool {
        matches!(
            self.kind,
            BybitFailureKind::RetryableUpstream | BybitFailureKind::UpstreamUnknown
        )
    }
}

/// Bybit's own refusal as evidence for a deferral: its HTTP status, native
/// return code, and the message it sent.
fn bybit_deferral_evidence(failure: &BybitApiFailure) -> String {
    match failure.return_code {
        Some(code) => format!(
            "Bybit HTTP {} retCode {code}: {}",
            failure.http_status, failure.message
        ),
        None => format!("Bybit HTTP {}: {}", failure.http_status, failure.message),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BybitRateLimitObservation {
    pub limit: Option<u64>,
    pub remaining: Option<u64>,
    pub reset_timestamp_ms: Option<u64>,
    pub retry_after_s: Option<u64>,
}

impl BybitRateLimitObservation {
    pub fn from_headers<'a, I, K, V>(headers: I) -> Result<Self, BybitRequestError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str> + 'a,
        V: AsRef<str> + 'a,
    {
        let mut observation = Self::default();
        for (name, value) in headers {
            let target = if name.as_ref().eq_ignore_ascii_case("x-bapi-limit") {
                &mut observation.limit
            } else if name.as_ref().eq_ignore_ascii_case("x-bapi-limit-status") {
                &mut observation.remaining
            } else if name
                .as_ref()
                .eq_ignore_ascii_case("x-bapi-limit-reset-timestamp")
            {
                &mut observation.reset_timestamp_ms
            } else if name.as_ref().eq_ignore_ascii_case("retry-after") {
                &mut observation.retry_after_s
            } else {
                continue;
            };
            *target = Some(
                value
                    .as_ref()
                    .parse::<u64>()
                    .map_err(|_| BybitRequestError::InvalidRateLimitHeader)?,
            );
        }
        Ok(observation)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BybitRawResponse {
    pub http_status: u16,
    pub body: Vec<u8>,
    pub rate_limit: BybitRateLimitObservation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BybitApiErrorContext {
    pub failure: BybitApiFailure,
    pub rate_limit: BybitRateLimitObservation,
}

#[derive(Debug, Error)]
pub enum BybitRestClientError {
    #[error(transparent)]
    Request(#[from] BybitRequestError),
    #[error("{}", crate::venue::authenticated_failure_text("Bybit", *.maybe_sent, *.phase))]
    Transport {
        maybe_sent: bool,
        phase: crate::venue::AuthenticatedTransportFailurePhase,
        incident: Option<Box<exi_contract::v1::AuthenticatedTransportIncidentRef>>,
    },
    #[error("Bybit returned an API failure: {0:?}")]
    Api(Box<BybitApiErrorContext>),
    #[error("Bybit returned an invalid response")]
    InvalidResponse,
    #[error("Bybit response exceeded the bounded body limit")]
    ResponseTooLarge,
    #[error("system clock is before the Unix epoch or exceeds the signed timestamp range")]
    SystemClock,
}

#[derive(Clone)]
pub struct BybitRestClient {
    http: reqwest::Client,
    requests: BybitRequestBuilder,
    clock: BybitTimeOffset,
}

impl fmt::Debug for BybitRestClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BybitRestClient")
            .field("requests", &self.requests)
            .field("clock_offset_ms", &self.clock.offset_ms())
            .finish_non_exhaustive()
    }
}

impl BybitRestClient {
    pub fn new(
        http: reqwest::Client,
        endpoints: VenueEndpoints,
        credentials: &VenueCredentials,
        recv_window_ms: u64,
    ) -> Result<Self, BybitRequestError> {
        Ok(Self {
            http,
            requests: BybitRequestBuilder::new(endpoints, credentials, recv_window_ms)?,
            clock: BybitTimeOffset::default(),
        })
    }

    #[must_use]
    pub fn clock(&self) -> &BybitTimeOffset {
        &self.clock
    }

    /// One unsigned public read.
    pub async fn public_request(
        &self,
        call: &BybitRestCall,
    ) -> Result<BybitRawResponse, BybitRestClientError> {
        self.send_once(call, current_epoch_ms()?).await
    }

    pub async fn synchronize_clock(&self) -> Result<i64, BybitRestClientError> {
        crate::venue_inputs::rest_operation(
            "get_exchange_time",
            async {
                let call = BybitRestCall::server_time();
                let local_before_ms = current_epoch_ms()?;
                let response = self.send_once(&call, local_before_ms).await?;
                let local_after_ms = current_epoch_ms()?;
                let envelope: Value = authenticated_from_slice(&response.body)
                    .map_err(|_| BybitRestClientError::InvalidResponse)?;
                let server_time_ms = envelope
                    .get("time")
                    .and_then(Value::as_i64)
                    .or_else(|| {
                        envelope
                            .get("result")
                            .and_then(|result| result.get("timeSecond"))
                            .and_then(|value| {
                                value.as_str().and_then(|value| value.parse::<i64>().ok())
                            })
                            .and_then(|seconds| seconds.checked_mul(1_000))
                    })
                    .ok_or(BybitRestClientError::InvalidResponse)?;
                self.clock
                    .observe(server_time_ms, local_before_ms, local_after_ms)
                    .map_err(Into::into)
            },
            crate::venue_inputs::read_outcome,
        )
        .await
    }

    async fn send_once(
        &self,
        call: &BybitRestCall,
        timestamp_ms: i64,
    ) -> Result<BybitRawResponse, BybitRestClientError> {
        let prepared = self.requests.prepare(call, timestamp_ms)?;
        let method = match prepared.method {
            BybitHttpMethod::Get => reqwest::Method::GET,
            BybitHttpMethod::Post => reqwest::Method::POST,
        };
        let mut request = self.http.request(method, prepared.url.clone());
        if let Some(body) = &prepared.body {
            request = request
                .header("Content-Type", "application/json")
                .body(body.clone());
        }
        if let Some(authentication) = &prepared.authentication {
            request = request
                .header("X-BAPI-API-KEY", authentication.api_key.expose_secret())
                .header("X-BAPI-TIMESTAMP", authentication.timestamp_ms)
                .header("X-BAPI-SIGN", authentication.signature.expose_secret())
                .header("X-BAPI-RECV-WINDOW", authentication.recv_window_ms);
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
                "Bybit REST transport error: request could not be dispatched"
            );
            BybitRestClientError::Transport {
                maybe_sent,
                phase: failure.phase,
                incident: None,
            }
        })?;
        venue_request.received(response.status());
        let http_status = response.status().as_u16();
        let rate_limit =
            BybitRateLimitObservation::from_headers(response.headers().iter().filter_map(
                |(name, value)| value.to_str().ok().map(|value| (name.as_str(), value)),
            ))?;
        if response
            .content_length()
            .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
        {
            return Err(BybitRestClientError::ResponseTooLarge);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|error| {
            let is_timeout = error.is_timeout();
            tracing::warn!(
                error = %error_chain(&error.without_url()),
                timeout = is_timeout,
                body_bytes = body.len(),
                "Bybit REST transport error: response body was truncated"
            );
            let failure = crate::venue::authenticated_response_body_failure();
            BybitRestClientError::Transport {
                maybe_sent: failure.maybe_sent,
                phase: failure.phase,
                incident: None,
            }
        })? {
            let next_len = body
                .len()
                .checked_add(chunk.len())
                .ok_or(BybitRestClientError::ResponseTooLarge)?;
            if next_len > MAX_RESPONSE_BYTES {
                return Err(BybitRestClientError::ResponseTooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        let document: Value =
            authenticated_from_slice(&body).map_err(|_| BybitRestClientError::InvalidResponse)?;
        let return_code = document.get("retCode").and_then(Value::as_i64);
        if (200..300).contains(&http_status) && return_code == Some(0) {
            return Ok(BybitRawResponse {
                http_status,
                body,
                rate_limit,
            });
        }
        let message = document
            .get("retMsg")
            .and_then(Value::as_str)
            .or_else(|| document.get("message").and_then(Value::as_str))
            .unwrap_or("Bybit returned an error without a message");
        Err(BybitRestClientError::Api(Box::new(BybitApiErrorContext {
            failure: BybitApiFailure::classify(http_status, return_code, message),
            rate_limit,
        })))
    }
}

#[derive(Debug, Error)]
pub enum BybitScheduledRestError {
    #[error(transparent)]
    Authority(#[from] RestAuthorityError),
    #[error(transparent)]
    Client(#[from] BybitRestClientError),
}

#[derive(Clone)]
pub struct BybitScheduledRestClient {
    client: BybitRestClient,
    authority: RestAuthority,
    client_id: String,
    call_origin: AuthenticatedTransportCallOrigin,
}

impl fmt::Debug for BybitScheduledRestClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BybitScheduledRestClient")
            .field("client", &self.client)
            .field("client_id", &self.client_id)
            .field("call_origin", &self.call_origin)
            .finish_non_exhaustive()
    }
}

impl BybitScheduledRestClient {
    /// The client a consumer command or read uses: the origin is attempted and
    /// answered with the venue's or transport's actual fact.
    pub fn new(
        client: BybitRestClient,
        authority: RestAuthority,
        client_id: impl Into<String>,
    ) -> Self {
        Self::for_work_origin(
            client,
            authority,
            client_id,
            AuthenticatedTransportCallOrigin::Consumer,
        )
    }

    /// The client for the work origin the caller declared on its scope.
    pub fn for_work_origin(
        client: BybitRestClient,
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
        call: &BybitRestCall,
    ) -> Result<BybitRawResponse, BybitScheduledRestError> {
        crate::venue::answer_timestamp_refusal(
            "bybit",
            self.send_scheduled(account, call).await,
            |refusal| {
                matches!(
                    refusal,
                    BybitScheduledRestError::Client(BybitRestClientError::Api(context))
                        if context.failure.kind == BybitFailureKind::TimestampRejected
                )
            },
            || self.synchronize_clock(account, call.market_type()),
        )
        .await
    }

    pub async fn public_request(
        &self,
        call: &BybitRestCall,
    ) -> Result<BybitRawResponse, BybitScheduledRestError> {
        let _permit = self.authority.acquire_public_for_work_origin(
            &self.client_id,
            call.work_class(),
            v1::ExiVenue::Bybit,
            call.market_type(),
            call.weight(),
            self.call_origin,
        )?;
        self.client.public_request(call).await.map_err(Into::into)
    }

    async fn send_scheduled(
        &self,
        account: &v1::AccountIdentity,
        call: &BybitRestCall,
    ) -> Result<BybitRawResponse, BybitScheduledRestError> {
        let origin = RestOrigin::from_url(self.client.requests.base_url(call))?;
        let request_kind = if call.method() == BybitHttpMethod::Get {
            AuthenticatedTransportRequestKind::ReadOnly
        } else {
            AuthenticatedTransportRequestKind::Mutation
        };
        let mut transport_permit = self.authority.acquire_transport_for_work_origin(
            &origin,
            request_kind,
            self.call_origin,
        )?;
        let permit = self.authority.acquire_authenticated_for_work_origin(
            &self.client_id,
            call.work_class(),
            account,
            call.market_type(),
            call.weight(),
            self.call_origin,
        )?;
        let timestamp_ms = self
            .client
            .clock
            .signed_timestamp_ms(current_epoch_ms()?)
            .map_err(BybitRestClientError::from)?;
        let mut outcome = self.client.send_once(call, timestamp_ms).await;
        drop(permit);
        match &mut outcome {
            Ok(_) | Err(BybitRestClientError::Api(_)) => {
                transport_permit.observe_decoded_reply()?;
            }
            Err(BybitRestClientError::Transport {
                phase, incident, ..
            }) => {
                *incident = Some(Box::new(transport_permit.observe_failure(*phase)?));
            }
            Err(BybitRestClientError::InvalidResponse)
            | Err(BybitRestClientError::ResponseTooLarge) => {
                transport_permit.observe_failure(
                    crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
                )?;
            }
            Err(BybitRestClientError::Request(_)) | Err(BybitRestClientError::SystemClock) => {}
        }
        if let Err(BybitRestClientError::Api(context)) = &mut outcome {
            if matches!(
                context.failure.kind,
                BybitFailureKind::RateLimited | BybitFailureKind::IpBan
            ) {
                let retry_after = match context.failure.kind {
                    BybitFailureKind::RateLimited => {
                        let now_epoch_ms = self
                            .authority
                            .wall_clock()
                            .epoch_ms()
                            .ok()
                            .and_then(|now_epoch_ms| u64::try_from(now_epoch_ms).ok())
                            .ok_or(BybitRestClientError::SystemClock);
                        let reset_retry_after = match now_epoch_ms {
                            Ok(now_epoch_ms) => context
                                .rate_limit
                                .reset_timestamp_ms
                                .and_then(|reset| reset.checked_sub(now_epoch_ms))
                                .filter(|retry_after_ms| *retry_after_ms > 0)
                                .map(Duration::from_millis),
                            Err(error) => {
                                tracing::warn!(
                                    %error,
                                    "failed to derive Bybit's rate-limit reset time"
                                );
                                None
                            }
                        };
                        reset_retry_after
                            .or_else(|| context.rate_limit.retry_after_s.map(Duration::from_secs))
                    }
                    BybitFailureKind::IpBan => Some(IP_BAN_DURATION),
                    _ => None,
                };
                context.rate_limit.retry_after_s = retry_after.map(|retry_after| {
                    u64::try_from(retry_after.as_millis().div_ceil(1_000))
                        .expect("Bybit retry-after came from a u64 millisecond value")
                });
                // The venue's answer is the outcome; a failed bookkeeping write
                // must not replace it.
                if let Some(retry_after) = retry_after {
                    if context.failure.kind == BybitFailureKind::IpBan {
                        for (market_type, base_url) in [
                            (
                                v1::MarketType::Spot,
                                &self.client.requests.endpoints.spot_rest,
                            ),
                            (
                                v1::MarketType::Futures,
                                &self.client.requests.endpoints.futures_rest,
                            ),
                        ] {
                            let market_origin = match RestOrigin::from_url(base_url) {
                                Ok(market_origin) => market_origin,
                                Err(error) => {
                                    tracing::warn!(
                                        %error,
                                        "failed to identify Bybit REST origin while recording IP ban"
                                    );
                                    continue;
                                }
                            };
                            if market_origin == origin {
                                if let Err(error) = self.authority.record_ip_ban(
                                    v1::ExiVenue::Bybit,
                                    market_type,
                                    retry_after,
                                    &bybit_deferral_evidence(&context.failure),
                                ) {
                                    tracing::warn!(%error, "failed to record Bybit's IP ban");
                                }
                            }
                        }
                    } else if let Err(error) = self.authority.record_venue_deferral(
                        &origin,
                        account,
                        call.market_type(),
                        retry_after,
                        &bybit_deferral_evidence(&context.failure),
                    ) {
                        tracing::warn!(%error, "failed to record Bybit's own deferral");
                    }
                }
                // A Bybit rate limit is that account's UID limit on one
                // endpoint, so it does not pace the origin's other endpoints.
                if let Err(error) = self.authority.throttle_authenticated_endpoint(
                    account,
                    call.market_type(),
                    retry_after.unwrap_or(Duration::from_secs(1)),
                ) {
                    tracing::warn!(%error, "failed to teach Bybit throttling to REST authority");
                }
            }
        }
        outcome.map_err(Into::into)
    }

    async fn synchronize_clock(
        &self,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
    ) -> Result<(), BybitScheduledRestError> {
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
                    market_type,
                    1,
                )
            },
            |_| crate::venue_inputs::Outcome::Decoded,
        )
        .await?;
        self.client.synchronize_clock().await?;
        drop(permit);
        Ok(())
    }
}

impl BybitRestCall {
    fn server_time() -> Self {
        Self::new_for_transport(
            BybitEndpoint::ServerTime,
            BybitHttpMethod::Get,
            v1::MarketType::Spot,
            Vec::new(),
            RestWorkClass::ClockCorrectness,
        )
    }

    pub fn new_for_transport(
        endpoint: BybitEndpoint,
        method: BybitHttpMethod,
        market_type: v1::MarketType,
        parameters: Vec<(String, BybitParameterValue)>,
        work_class: RestWorkClass,
    ) -> Self {
        Self::new(endpoint, method, market_type, parameters, work_class)
    }
}

fn validate_parameters(
    parameters: &[(String, BybitParameterValue)],
) -> Result<(), BybitRequestError> {
    for (index, (name, _)) in parameters.iter().enumerate() {
        if name.is_empty() || name.trim() != name {
            return Err(BybitRequestError::InvalidParameterName);
        }
        if parameters[..index]
            .iter()
            .any(|(existing, _)| existing == name)
        {
            return Err(BybitRequestError::DuplicateParameter(name.clone()));
        }
    }
    Ok(())
}

fn encode_query(parameters: &[(String, BybitParameterValue)]) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (name, value) in parameters {
        serializer.append_pair(name, &value.query_value());
    }
    serializer.finish()
}

fn encode_json_body(parameters: &[(String, BybitParameterValue)]) -> String {
    let fields = parameters
        .iter()
        .map(|(name, value)| {
            format!(
                "{}:{}",
                serde_json::to_string(name).expect("parameter names are JSON strings"),
                serde_json::to_string(&value.json_value())
                    .expect("Bybit parameter values are JSON serializable")
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("{{{fields}}}")
}

fn classify_failure(http_status: u16, return_code: Option<i64>, message: &str) -> BybitFailureKind {
    match return_code {
        Some(-1 | 10_002) => return BybitFailureKind::TimestampRejected,
        Some(-2015 | 33_004 | 10_003 | 10_004 | 10_005 | 10_007 | 10_010) => {
            return BybitFailureKind::Authentication;
        }
        Some(429 | 10_006 | 10_018) => return BybitFailureKind::RateLimited,
        Some(10_000 | 10_016 | 30_035 | 110_079) => {
            return BybitFailureKind::RetryableUpstream;
        }
        Some(
            176_018 | 176_019 | 176_039 | 34_022_001 | 34_022_003 | 34_022_030 | 34_022_035
            | 34_022_038 | 35_000_011,
        ) => {
            return BybitFailureKind::RetryableUpstream;
        }
        Some(
            10_001 | 10_017 | 10_028 | 10_029 | 100_028 | 110_005 | 110_013 | 110_018 | 110_019
            | 110_024 | 110_028 | 110_029 | 110_031 | 110_032 | 110_036 | 110_038 | 110_049
            | 110_050,
        ) => {
            return BybitFailureKind::InvalidArgument;
        }
        Some(176_017 | 34_022_010 | 34_022_027 | 34_022_047 | 34_022_094) => {
            return BybitFailureKind::InvalidArgument;
        }
        Some(110_001 | 170_213) => return BybitFailureKind::NotFound,
        Some(110_008 | 110_010 | 110_025 | 110_026 | 110_027 | 110_043) => {
            return BybitFailureKind::IdempotentSuccess;
        }
        Some(176_016 | 34_022_041) => return BybitFailureKind::IdempotentSuccess,
        Some(
            110_004 | 110_006 | 110_007 | 110_012 | 110_014 | 110_044 | 110_045 | 110_051 | 110_052
            | 110_053 | 170_131,
        ) => {
            return BybitFailureKind::InsufficientBalance;
        }
        Some(176_015 | 34_022_049) => return BybitFailureKind::InsufficientBalance,
        Some(
            176_005 | 176_008 | 176_009 | 176_010 | 176_011 | 176_022 | 176_023 | 176_027 | 176_028
            | 176_029 | 176_038 | 34_022_031 | 34_022_036 | 34_022_045 | 34_022_048 | 34_022_051
            | 34_022_052 | 34_022_053 | 34_022_107 | 34_022_108,
        ) => return BybitFailureKind::BorrowUnavailable,
        Some(34_022_044 | 34_022_050) => return BybitFailureKind::TerminalUpstream,
        Some(110_023 | 110_042 | 110_137) => return BybitFailureKind::ReduceOnlyRejected,
        Some(
            110_003 | 110_009 | 110_017 | 110_020 | 110_021 | 110_022 | 110_094 | 110_108 | 110_109
            | 110_120 | 110_121 | 170_136 | 170_137 | 170_139 | 170_140,
        ) => {
            return BybitFailureKind::FilterViolation;
        }
        Some(
            176_025 | 176_026 | 176_031 | 176_132 | 34_022_011 | 34_022_014 | 34_022_033
            | 34_022_034,
        ) => return BybitFailureKind::FilterViolation,
        Some(_) => return BybitFailureKind::UpstreamUnknown,
        _ => {}
    }
    match http_status {
        401 => BybitFailureKind::Authentication,
        403 if message.to_ascii_lowercase().contains("access too frequent") => {
            BybitFailureKind::IpBan
        }
        403 => BybitFailureKind::Authentication,
        404 => BybitFailureKind::NotFound,
        429 => BybitFailureKind::RateLimited,
        500..=599 => BybitFailureKind::RetryableUpstream,
        _ => BybitFailureKind::TerminalUpstream,
    }
}

fn current_epoch_ms() -> Result<i64, BybitRestClientError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| BybitRestClientError::SystemClock)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| BybitRestClientError::SystemClock)
}
