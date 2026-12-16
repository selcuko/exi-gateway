use super::execution::{
    KucoinExecutionCodecError, KucoinHttpMethod, KucoinParameterValue, KucoinRatePool,
    KucoinRestCall,
};
use crate::venue::{authenticated_from_slice, hmac_sha256};
use crate::{SecretValue, VenueCredentials, VenueEndpoints};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use exi_contract::v1;
use futures_util::StreamExt;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use url::Url;

const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const RATE_WINDOW: Duration = Duration::from_secs(30);
const API_KEY_VERSION: &str = "2";

#[derive(Clone)]
pub struct KucoinSigner {
    api_key: SecretValue,
    api_secret: SecretValue,
    passphrase_signature: SecretValue,
}

impl fmt::Debug for KucoinSigner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KucoinSigner")
            .field("api_key", &"[REDACTED]")
            .field("api_secret", &"[REDACTED]")
            .field("passphrase_signature", &"[REDACTED]")
            .finish()
    }
}

impl KucoinSigner {
    pub fn new(credentials: &VenueCredentials) -> Result<Self, KucoinRequestError> {
        let passphrase = credentials
            .api_passphrase
            .as_ref()
            .filter(|value| !value.expose_secret().is_empty())
            .ok_or(KucoinRequestError::MissingPassphrase)?;
        let passphrase_signature = STANDARD.encode(hmac_sha256(
            credentials.api_secret.expose_secret().as_bytes(),
            passphrase.expose_secret().as_bytes(),
        ));
        Ok(Self {
            api_key: credentials.api_key.clone(),
            api_secret: credentials.api_secret.clone(),
            passphrase_signature: SecretValue::new(passphrase_signature),
        })
    }

    fn sign(&self, timestamp_ms: i64, method: &str, target: &str, body: &str) -> SecretValue {
        let preimage = format!("{timestamp_ms}{method}{target}{body}");
        SecretValue::new(STANDARD.encode(hmac_sha256(
            self.api_secret.expose_secret().as_bytes(),
            preimage.as_bytes(),
        )))
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum KucoinRequestError {
    #[error("KuCoin credentials require an API passphrase")]
    MissingPassphrase,
    #[error("KuCoin signed request requires credentials")]
    MissingSigner,
    #[error("KuCoin request path is invalid")]
    InvalidPath,
    #[error("KuCoin request parameter name is invalid")]
    InvalidParameterName,
    #[error("KuCoin request parameter is duplicated: {0}")]
    DuplicateParameter(String),
    #[error("KuCoin exact JSON parameter is invalid")]
    InvalidParameterValue,
    #[error("KuCoin signed timestamp is invalid")]
    InvalidTimestamp,
    #[error("KuCoin response body exceeds the configured bound")]
    ResponseTooLarge,
    #[error("KuCoin rate limiter state lock was poisoned")]
    RateLimiterUnavailable,
}

impl From<KucoinExecutionCodecError> for KucoinRequestError {
    fn from(_: KucoinExecutionCodecError) -> Self {
        Self::InvalidParameterValue
    }
}

#[derive(Debug, Clone, Default)]
pub struct KucoinTimeOffset {
    offset_ms: Arc<AtomicI64>,
}

impl KucoinTimeOffset {
    pub fn observe(&self, server_time_ms: i64, local_time_ms: i64) {
        self.offset_ms.store(
            server_time_ms.saturating_sub(local_time_ms),
            Ordering::Relaxed,
        );
    }

    fn signed_time_ms(&self, local_time_ms: i64) -> Result<i64, KucoinRequestError> {
        let adjusted = local_time_ms.saturating_add(self.offset_ms.load(Ordering::Relaxed));
        (adjusted >= 0)
            .then_some(adjusted)
            .ok_or(KucoinRequestError::InvalidTimestamp)
    }
}

#[derive(Clone)]
pub struct KucoinRequestBuilder {
    endpoints: VenueEndpoints,
    signer: Option<KucoinSigner>,
    time_offset: KucoinTimeOffset,
}

impl fmt::Debug for KucoinRequestBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KucoinRequestBuilder")
            .field(
                "spot_origin",
                &self.endpoints.spot_rest.origin().ascii_serialization(),
            )
            .field(
                "futures_origin",
                &self.endpoints.futures_rest.origin().ascii_serialization(),
            )
            .field("authenticated", &self.signer.is_some())
            .finish()
    }
}

impl KucoinRequestBuilder {
    pub fn new(
        endpoints: VenueEndpoints,
        credentials: Option<&VenueCredentials>,
    ) -> Result<Self, KucoinRequestError> {
        Ok(Self {
            endpoints,
            signer: credentials.map(KucoinSigner::new).transpose()?,
            time_offset: KucoinTimeOffset::default(),
        })
    }

    pub fn prepare(
        &self,
        call: &KucoinRestCall,
        local_time_ms: i64,
    ) -> Result<PreparedKucoinRequest, KucoinRequestError> {
        if !call.path().starts_with('/') || call.path().contains('?') {
            return Err(KucoinRequestError::InvalidPath);
        }
        validate_parameters(call.parameters())?;
        let mut url = self.base_url(call.market_type()).clone();
        url.set_path(call.path());
        let (body, target) = match call.method() {
            KucoinHttpMethod::Get | KucoinHttpMethod::Delete => {
                let raw_query = encode_raw_query(call.parameters());
                if raw_query.is_empty() {
                    (None, call.path().to_owned())
                } else {
                    {
                        let mut query = url.query_pairs_mut();
                        for (name, value) in call.parameters() {
                            query.append_pair(name, &value.text());
                        }
                    }
                    (None, format!("{}?{raw_query}", call.path()))
                }
            }
            KucoinHttpMethod::Post => (
                Some(encode_json_body(call.parameters())?),
                call.path().to_owned(),
            ),
        };
        let authentication = if call.signed() {
            let signer = self
                .signer
                .as_ref()
                .ok_or(KucoinRequestError::MissingSigner)?;
            let timestamp_ms = self.time_offset.signed_time_ms(local_time_ms)?;
            Some(KucoinAuthenticationHeaders {
                api_key: signer.api_key.clone(),
                signature: signer.sign(
                    timestamp_ms,
                    call.method().as_str(),
                    &target,
                    body.as_deref().unwrap_or(""),
                ),
                timestamp_ms,
                passphrase_signature: signer.passphrase_signature.clone(),
            })
        } else {
            None
        };
        Ok(PreparedKucoinRequest {
            method: call.method(),
            path: call.path().to_owned(),
            url,
            body,
            authentication,
        })
    }

    fn base_url(&self, market_type: v1::MarketType) -> &Url {
        match market_type {
            v1::MarketType::Futures => &self.endpoints.futures_rest,
            v1::MarketType::Spot | v1::MarketType::Unspecified => &self.endpoints.spot_rest,
        }
    }
}

#[derive(Clone)]
struct KucoinAuthenticationHeaders {
    api_key: SecretValue,
    signature: SecretValue,
    timestamp_ms: i64,
    passphrase_signature: SecretValue,
}

pub struct PreparedKucoinRequest {
    method: KucoinHttpMethod,
    path: String,
    url: Url,
    body: Option<String>,
    authentication: Option<KucoinAuthenticationHeaders>,
}

impl fmt::Debug for PreparedKucoinRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedKucoinRequest")
            .field("method", &self.method)
            .field("path", &self.path)
            .field(
                "parameter_names",
                &self
                    .url
                    .query_pairs()
                    .map(|(key, _)| key)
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
pub struct KucoinRawResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

pub use crate::venue::dispatch::VenueFailureKind as KucoinFailureKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KucoinApiFailure {
    pub http_status: u16,
    pub code: Option<String>,
    pub message: String,
    pub kind: KucoinFailureKind,
    pub retry_after_s: Option<u64>,
}

impl KucoinApiFailure {
    fn classify(
        http_status: u16,
        code: Option<String>,
        message: String,
        retry_after_s: Option<u64>,
    ) -> Self {
        let kind = classify_failure(http_status, code.as_deref(), &message);
        Self {
            http_status,
            code,
            message,
            kind,
            retry_after_s,
        }
    }

    #[must_use]
    pub fn mutation_acceptance_may_be_ambiguous(&self) -> bool {
        matches!(
            self.kind,
            KucoinFailureKind::RetryableUpstream | KucoinFailureKind::UpstreamUnknown
        )
    }
}

#[derive(Debug, Error)]
pub enum KucoinRestClientError {
    #[error(transparent)]
    Request(#[from] KucoinRequestError),
    #[error("{}", crate::venue::authenticated_failure_text("KuCoin", *.maybe_sent, *.phase))]
    Transport {
        maybe_sent: bool,
        phase: crate::venue::AuthenticatedTransportFailurePhase,
        incident: Option<Box<exi_contract::v1::AuthenticatedTransportIncidentRef>>,
    },
    #[error("KuCoin returned an API failure: {0:?}")]
    Api(Box<KucoinApiFailure>),
    #[error("KuCoin response envelope is malformed")]
    InvalidResponse,
    #[error("KuCoin response body exceeds the configured bound")]
    ResponseTooLarge,
}

#[derive(Clone)]
pub struct KucoinRestClient {
    http: reqwest::Client,
    builder: KucoinRequestBuilder,
    limiter: Arc<KucoinPoolLimiter>,
}

impl KucoinRestClient {
    pub fn new(
        http: reqwest::Client,
        endpoints: VenueEndpoints,
        credentials: &VenueCredentials,
    ) -> Result<Self, KucoinRequestError> {
        Self::with_credentials(http, endpoints, Some(credentials))
    }

    pub fn public(
        http: reqwest::Client,
        endpoints: VenueEndpoints,
    ) -> Result<Self, KucoinRequestError> {
        Self::with_credentials(http, endpoints, None)
    }

    fn with_credentials(
        http: reqwest::Client,
        endpoints: VenueEndpoints,
        credentials: Option<&VenueCredentials>,
    ) -> Result<Self, KucoinRequestError> {
        Ok(Self {
            http,
            builder: KucoinRequestBuilder::new(endpoints, credentials)?,
            limiter: Arc::new(KucoinPoolLimiter::default()),
        })
    }

    pub(super) fn endpoints(&self) -> &VenueEndpoints {
        &self.builder.endpoints
    }

    pub fn base_url(&self, market_type: v1::MarketType) -> &Url {
        self.builder.base_url(market_type)
    }

    pub async fn request(
        &self,
        call: &KucoinRestCall,
    ) -> Result<KucoinRawResponse, KucoinRestClientError> {
        let waiting = crate::venue_inputs::permit_span();
        self.limiter
            .acquire(call.rate_pool(), call.rate_weight())
            .await?;
        drop(waiting);
        let local_start_ms = now_ms()?;
        let prepared = self.builder.prepare(call, local_start_ms)?;
        let mut request = match prepared.method {
            KucoinHttpMethod::Get => self.http.get(prepared.url.clone()),
            KucoinHttpMethod::Post => self.http.post(prepared.url.clone()),
            KucoinHttpMethod::Delete => self.http.delete(prepared.url.clone()),
        };
        if let Some(authentication) = &prepared.authentication {
            request = request
                .header("KC-API-KEY", authentication.api_key.expose_secret())
                .header("KC-API-SIGN", authentication.signature.expose_secret())
                .header("KC-API-TIMESTAMP", authentication.timestamp_ms.to_string())
                .header(
                    "KC-API-PASSPHRASE",
                    authentication.passphrase_signature.expose_secret(),
                )
                .header("KC-API-KEY-VERSION", API_KEY_VERSION);
        }
        if let Some(body) = prepared.body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
        }
        let venue_request = crate::venue_inputs::RestRequest::start();
        let response = request.send().await.map_err(|error| {
            let failure = crate::venue::authenticated_send_failure(&error);
            KucoinRestClientError::Transport {
                maybe_sent: failure.maybe_sent,
                phase: failure.phase,
                incident: None,
            }
        })?;
        venue_request.received(response.status());
        let status = response.status().as_u16();
        if response
            .content_length()
            .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
        {
            return Err(KucoinRestClientError::ResponseTooLarge);
        }
        let retry_after_s = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok());
        self.limiter.observe_headers(
            call.rate_pool(),
            response.headers().get("gw-ratelimit-limit"),
            response.headers().get("gw-ratelimit-remaining"),
            response.headers().get("gw-ratelimit-reset"),
        )?;
        let mut body = Vec::with_capacity(
            response
                .content_length()
                .and_then(|length| usize::try_from(length).ok())
                .unwrap_or_default(),
        );
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| {
                let failure = crate::venue::authenticated_response_body_failure();
                KucoinRestClientError::Transport {
                    maybe_sent: failure.maybe_sent,
                    phase: failure.phase,
                    incident: None,
                }
            })?;
            let next_len = body
                .len()
                .checked_add(chunk.len())
                .ok_or(KucoinRestClientError::ResponseTooLarge)?;
            if next_len > MAX_RESPONSE_BYTES {
                return Err(KucoinRestClientError::ResponseTooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        let envelope = response_envelope(&body)?;
        if status >= 400 || envelope.code != "200000" {
            return Err(KucoinRestClientError::Api(Box::new(
                KucoinApiFailure::classify(
                    status,
                    Some(envelope.code),
                    envelope.message,
                    retry_after_s,
                ),
            )));
        }
        if prepared.path == "/api/v1/timestamp" {
            let server_time_ms = server_time_ms(&body)?;
            let local_end_ms = now_ms()?;
            let midpoint = local_start_ms
                .checked_add(local_end_ms)
                .and_then(|value| value.checked_div(2))
                .ok_or(KucoinRequestError::InvalidTimestamp)?;
            self.builder.time_offset.observe(server_time_ms, midpoint);
        }
        Ok(KucoinRawResponse { status, body })
    }
}

struct PoolState {
    window_started: Instant,
    used: u32,
    server_limit: Option<u32>,
    server_remaining: Option<u32>,
    server_reset_at: Option<Instant>,
}

impl PoolState {
    fn new(now: Instant) -> Self {
        Self {
            window_started: now,
            used: 0,
            server_limit: None,
            server_remaining: None,
            server_reset_at: None,
        }
    }
}

#[derive(Default)]
struct KucoinPoolLimiter {
    state: Mutex<BTreeMap<KucoinRatePool, PoolState>>,
}

impl KucoinPoolLimiter {
    async fn acquire(&self, pool: KucoinRatePool, weight: u32) -> Result<(), KucoinRequestError> {
        loop {
            let wait = self.admission_wait(pool, weight, Instant::now())?;
            let Some(wait) = wait else {
                return Ok(());
            };
            tokio::time::sleep(wait).await;
        }
    }

    fn admission_wait(
        &self,
        pool: KucoinRatePool,
        weight: u32,
        now: Instant,
    ) -> Result<Option<Duration>, KucoinRequestError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| KucoinRequestError::RateLimiterUnavailable)?;
        let pool_state = state.entry(pool).or_insert_with(|| PoolState::new(now));
        if now.saturating_duration_since(pool_state.window_started) >= RATE_WINDOW {
            *pool_state = PoolState::new(now);
        }
        if let Some(reset_at) = pool_state.server_reset_at {
            if now >= reset_at {
                pool_state.server_limit = None;
                pool_state.server_remaining = None;
                pool_state.server_reset_at = None;
                pool_state.window_started = now;
                pool_state.used = 0;
            } else if pool_state
                .server_remaining
                .is_some_and(|remaining| remaining < weight)
            {
                return Ok(Some(
                    reset_at
                        .saturating_duration_since(now)
                        .max(Duration::from_millis(1)),
                ));
            }
        }
        let capacity = pool_state
            .server_limit
            .unwrap_or_else(|| pool_capacity(pool));
        if pool_state.used.saturating_add(weight) > capacity {
            return Ok(Some(
                RATE_WINDOW
                    .saturating_sub(now.saturating_duration_since(pool_state.window_started))
                    .max(Duration::from_millis(1)),
            ));
        }
        pool_state.used = pool_state.used.saturating_add(weight);
        if let Some(remaining) = pool_state.server_remaining.as_mut() {
            *remaining = remaining.saturating_sub(weight);
        }
        Ok(None)
    }

    fn observe_headers(
        &self,
        pool: KucoinRatePool,
        limit: Option<&reqwest::header::HeaderValue>,
        remaining: Option<&reqwest::header::HeaderValue>,
        reset: Option<&reqwest::header::HeaderValue>,
    ) -> Result<(), KucoinRequestError> {
        let Some((limit, remaining, reset_ms)) = parse_pool_headers(limit, remaining, reset)?
        else {
            return Ok(());
        };
        let now = Instant::now();
        let mut state = self
            .state
            .lock()
            .map_err(|_| KucoinRequestError::RateLimiterUnavailable)?;
        let pool_state = state.entry(pool).or_insert_with(|| PoolState::new(now));
        pool_state.server_limit = Some(limit);
        pool_state.server_remaining = Some(remaining);
        pool_state.server_reset_at = Some(now + Duration::from_millis(u64::from(reset_ms)));
        Ok(())
    }
}

pub(super) fn parse_pool_headers(
    limit: Option<&reqwest::header::HeaderValue>,
    remaining: Option<&reqwest::header::HeaderValue>,
    reset: Option<&reqwest::header::HeaderValue>,
) -> Result<Option<(u32, u32, u32)>, KucoinRequestError> {
    match (
        parse_header(limit),
        parse_header(remaining),
        parse_header(reset),
    ) {
        (None, None, None) if limit.is_none() && remaining.is_none() && reset.is_none() => Ok(None),
        (Some(limit), Some(remaining), Some(reset_ms)) if remaining <= limit => {
            Ok(Some((limit, remaining, reset_ms)))
        }
        _ => Err(KucoinRequestError::RateLimiterUnavailable),
    }
}

const fn pool_capacity(pool: KucoinRatePool) -> u32 {
    match pool {
        KucoinRatePool::Spot => 4_000,
        KucoinRatePool::Public | KucoinRatePool::Management => 2_000,
    }
}

fn parse_header(value: Option<&reqwest::header::HeaderValue>) -> Option<u32> {
    value?.to_str().ok()?.parse().ok()
}

struct ResponseEnvelope {
    code: String,
    message: String,
}

fn response_envelope(body: &[u8]) -> Result<ResponseEnvelope, KucoinRestClientError> {
    let value: Value =
        authenticated_from_slice(body).map_err(|_| KucoinRestClientError::InvalidResponse)?;
    let object = value
        .as_object()
        .ok_or(KucoinRestClientError::InvalidResponse)?;
    let code = object
        .get("code")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or(KucoinRestClientError::InvalidResponse)?
        .to_owned();
    let message = object
        .get("msg")
        .or_else(|| object.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    Ok(ResponseEnvelope { code, message })
}

fn classify_failure(http_status: u16, code: Option<&str>, message: &str) -> KucoinFailureKind {
    match code {
        Some("400001" | "400003" | "400004" | "400005" | "400007" | "400008") => {
            return KucoinFailureKind::Authentication;
        }
        Some("400006") => return KucoinFailureKind::IpRestricted,
        Some("400002") => return KucoinFailureKind::TimestampRejected,
        Some("429000") => return KucoinFailureKind::RateLimited,
        Some("200004" | "260200" | "300003") => {
            return KucoinFailureKind::InsufficientBalance;
        }
        Some("300001" | "300002" | "400100" | "400200" | "400600") => {
            return KucoinFailureKind::FilterViolation;
        }
        Some("20001" | "404000") => return KucoinFailureKind::NotFound,
        Some("200000") => return KucoinFailureKind::IdempotentSuccess,
        Some("500000" | "503000" | "504000") => return KucoinFailureKind::RetryableUpstream,
        Some(code) if code.starts_with("4") => return KucoinFailureKind::InvalidArgument,
        Some(_) => {}
        None => {}
    }
    let lower = message.to_ascii_lowercase();
    if lower.contains("reduce only") || lower.contains("reduce-only") {
        return KucoinFailureKind::ReduceOnlyRejected;
    }
    if lower.contains("borrow") && (lower.contains("limit") || lower.contains("unavailable")) {
        return KucoinFailureKind::BorrowUnavailable;
    }
    match http_status {
        401 | 403 => KucoinFailureKind::Authentication,
        404 => KucoinFailureKind::NotFound,
        408 | 425 | 500..=599 => KucoinFailureKind::RetryableUpstream,
        429 => KucoinFailureKind::RateLimited,
        400..=499 => KucoinFailureKind::TerminalUpstream,
        _ => KucoinFailureKind::UpstreamUnknown,
    }
}

fn server_time_ms(body: &[u8]) -> Result<i64, KucoinRestClientError> {
    let value: Value =
        authenticated_from_slice(body).map_err(|_| KucoinRestClientError::InvalidResponse)?;
    value
        .get("data")
        .and_then(Value::as_i64)
        .ok_or(KucoinRestClientError::InvalidResponse)
}

fn validate_parameters(
    parameters: &[(String, KucoinParameterValue)],
) -> Result<(), KucoinRequestError> {
    let mut names = BTreeSet::new();
    for (name, value) in parameters {
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(KucoinRequestError::InvalidParameterName);
        }
        if !names.insert(name) {
            return Err(KucoinRequestError::DuplicateParameter(name.clone()));
        }
        if matches!(value, KucoinParameterValue::ExactNumber(number) if serde_json::from_str::<Value>(number).is_err())
        {
            return Err(KucoinRequestError::InvalidParameterValue);
        }
    }
    Ok(())
}

fn encode_raw_query(parameters: &[(String, KucoinParameterValue)]) -> String {
    parameters
        .iter()
        .map(|(name, value)| format!("{name}={}", value.text()))
        .collect::<Vec<_>>()
        .join("&")
}

fn encode_json_body(
    parameters: &[(String, KucoinParameterValue)],
) -> Result<String, KucoinRequestError> {
    let object = parameters
        .iter()
        .map(|(name, value)| Ok((name.clone(), value.json()?)))
        .collect::<Result<serde_json::Map<_, _>, KucoinExecutionCodecError>>()?;
    Ok(Value::Object(object).to_string())
}

fn now_ms() -> Result<i64, KucoinRequestError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| KucoinRequestError::InvalidTimestamp)?;
    i64::try_from(duration.as_millis()).map_err(|_| KucoinRequestError::InvalidTimestamp)
}
