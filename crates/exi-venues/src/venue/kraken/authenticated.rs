use super::execution::{KrakenEndpoint, KrakenHttpMethod, KrakenRestCall};
use crate::venue::encode_form;
use crate::venue::{authenticated_from_slice, error_chain, hmac_sha512};
use crate::{SecretValue, VenueCredentials, VenueEndpoints};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use exi_contract::v1;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use url::Url;

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
static KEY_STATE_REGISTRY: OnceLock<Mutex<BTreeMap<[u8; 32], Weak<KrakenKeyState>>>> =
    OnceLock::new();

#[derive(Debug)]
struct KrakenKeyState {
    nonce: AtomicU64,
    time_offset_ms: AtomicI64,
}

#[derive(Clone)]
struct KrakenCredential {
    api_key: SecretValue,
    decoded_secret: Arc<Vec<u8>>,
}

impl fmt::Debug for KrakenCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KrakenCredential")
            .field("api_key", &"[REDACTED]")
            .field("decoded_secret", &"[REDACTED]")
            .finish()
    }
}

impl KrakenCredential {
    fn new(credentials: &VenueCredentials) -> Result<Self, KrakenRequestError> {
        let decoded_secret = STANDARD
            .decode(credentials.api_secret.expose_secret())
            .map_err(|_| KrakenRequestError::InvalidSecret)?;
        if decoded_secret.is_empty() {
            return Err(KrakenRequestError::InvalidSecret);
        }
        Ok(Self {
            api_key: credentials.api_key.clone(),
            decoded_secret: Arc::new(decoded_secret),
        })
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum KrakenRequestError {
    #[error("Kraken API secret is not valid base64")]
    InvalidSecret,
    #[error("Kraken signed timestamp is invalid")]
    InvalidTimestamp,
    #[error("Kraken request URL cannot be constructed")]
    InvalidUrl,
    #[error("Kraken shared nonce state is unavailable")]
    NonceRegistryUnavailable,
}

pub use crate::venue::dispatch::VenueFailureKind as KrakenFailureKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KrakenApiFailure {
    pub http_status: u16,
    pub code: Option<String>,
    pub message: String,
    pub kind: KrakenFailureKind,
    pub retry_after_s: Option<u64>,
}

impl KrakenApiFailure {
    #[must_use]
    pub fn mutation_acceptance_may_be_ambiguous(&self) -> bool {
        matches!(
            self.kind,
            KrakenFailureKind::RetryableUpstream | KrakenFailureKind::UpstreamUnknown
        )
    }
}

#[derive(Debug, Error)]
pub enum KrakenRestClientError {
    #[error(transparent)]
    Request(#[from] KrakenRequestError),
    #[error("{}", crate::venue::authenticated_failure_text("Kraken", *.maybe_sent, *.phase))]
    Transport {
        maybe_sent: bool,
        phase: crate::venue::AuthenticatedTransportFailurePhase,
        incident: Option<Box<exi_contract::v1::AuthenticatedTransportIncidentRef>>,
    },
    #[error("Kraken returned an API failure: {0:?}")]
    Api(Box<KrakenApiFailure>),
    #[error("Kraken response envelope is malformed")]
    InvalidResponse,
    #[error("Kraken response body exceeds the configured bound")]
    ResponseTooLarge,
}

#[derive(Debug, Clone)]
pub struct KrakenRawResponse {
    pub body: Vec<u8>,
}

#[derive(Clone)]
pub struct KrakenRestClient {
    http: reqwest::Client,
    endpoints: VenueEndpoints,
    spot: KrakenCredential,
    futures: KrakenCredential,
    spot_state: Arc<KrakenKeyState>,
    futures_state: Arc<KrakenKeyState>,
}

impl fmt::Debug for KrakenRestClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KrakenRestClient")
            .field(
                "spot_origin",
                &self.endpoints.spot_rest.origin().ascii_serialization(),
            )
            .field(
                "futures_origin",
                &self.endpoints.futures_rest.origin().ascii_serialization(),
            )
            .finish()
    }
}

impl KrakenRestClient {
    pub fn new(
        http: reqwest::Client,
        endpoints: VenueEndpoints,
        spot_credentials: &VenueCredentials,
        futures_credentials: &VenueCredentials,
    ) -> Result<Self, KrakenRequestError> {
        let spot = KrakenCredential::new(spot_credentials)?;
        let futures = KrakenCredential::new(futures_credentials)?;
        let spot_state = shared_key_state(&spot.api_key)?;
        let futures_state = shared_key_state(&futures.api_key)?;
        Ok(Self {
            http,
            endpoints,
            spot,
            futures,
            spot_state,
            futures_state,
        })
    }

    pub fn base_url(&self, market_type: v1::MarketType) -> &Url {
        match market_type {
            v1::MarketType::Futures => &self.endpoints.futures_rest,
            v1::MarketType::Spot | v1::MarketType::Unspecified => &self.endpoints.spot_rest,
        }
    }

    pub async fn request(
        &self,
        call: &KrakenRestCall,
    ) -> Result<KrakenRawResponse, KrakenRestClientError> {
        let local_start_ms = now_ms()?;
        let (url, body, authentication) = match call.endpoint().market_type() {
            exi_contract::v1::MarketType::Spot => self.prepare_spot(call, local_start_ms)?,
            exi_contract::v1::MarketType::Futures => self.prepare_futures(call, local_start_ms)?,
            exi_contract::v1::MarketType::Unspecified => {
                return Err(KrakenRequestError::InvalidUrl.into());
            }
        };
        let mut request = match call.method() {
            KrakenHttpMethod::Get => self.http.get(url),
            KrakenHttpMethod::Post => self.http.post(url),
            KrakenHttpMethod::Put => self.http.put(url),
        };
        if let Some(authentication) = authentication {
            request = match authentication {
                KrakenAuthentication::Spot { api_key, signature } => request
                    .header("API-Key", api_key.expose_secret())
                    .header("API-Sign", signature.expose_secret()),
                KrakenAuthentication::Futures {
                    api_key,
                    nonce,
                    signature,
                } => request
                    .header("APIKey", api_key.expose_secret())
                    .header("Nonce", nonce)
                    .header("Authent", signature.expose_secret()),
            };
        }
        if let Some(body) = body {
            request = request
                .header(
                    reqwest::header::CONTENT_TYPE,
                    if call.endpoint().market_type() == exi_contract::v1::MarketType::Spot {
                        "application/json"
                    } else {
                        "application/x-www-form-urlencoded"
                    },
                )
                .body(body);
        }
        let venue_request = crate::venue_inputs::RestRequest::start();
        let response = request.send().await.map_err(|error| {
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
                "Kraken REST transport error: request could not be dispatched"
            );
            KrakenRestClientError::Transport {
                maybe_sent,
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
            return Err(KrakenRestClientError::ResponseTooLarge);
        }
        let retry_after_s = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok());
        let body = response.bytes().await.map_err(|error| {
            let is_timeout = error.is_timeout();
            tracing::warn!(
                error = %error_chain(&error.without_url()),
                timeout = is_timeout,
                "Kraken REST transport error: response body was truncated"
            );
            let failure = crate::venue::authenticated_response_body_failure();
            KrakenRestClientError::Transport {
                maybe_sent: failure.maybe_sent,
                phase: failure.phase,
                incident: None,
            }
        })?;
        if body.len() > MAX_RESPONSE_BYTES {
            return Err(KrakenRestClientError::ResponseTooLarge);
        }
        let body = body.to_vec();
        if let Some((code, message)) = response_failure(call.endpoint(), &body)? {
            return Err(KrakenRestClientError::Api(Box::new(KrakenApiFailure {
                http_status: status,
                kind: classify_failure(status, &code),
                retry_after_s: throttled_retry_after_s(&code).or(retry_after_s),
                code: Some(code),
                message,
            })));
        }
        if status >= 400 {
            return Err(KrakenRestClientError::Api(Box::new(KrakenApiFailure {
                http_status: status,
                kind: classify_failure(status, ""),
                code: None,
                message: format!("HTTP {status}"),
                retry_after_s,
            })));
        }
        if call.endpoint() == KrakenEndpoint::SpotTime {
            self.observe_spot_time(&body, local_start_ms, now_ms()?)?;
        } else if call.endpoint() == KrakenEndpoint::FuturesTicker {
            self.observe_futures_time(&body, local_start_ms, now_ms()?)?;
        }
        Ok(KrakenRawResponse { body })
    }

    fn prepare_spot(
        &self,
        call: &KrakenRestCall,
        local_time_ms: i64,
    ) -> Result<(url::Url, Option<String>, Option<KrakenAuthentication>), KrakenRequestError> {
        let mut url = self.endpoints.spot_rest.clone();
        url.set_path(call.endpoint().path());
        if !call.endpoint().signed() {
            let query = encode_form(call.parameters());
            url.set_query((!query.is_empty()).then_some(query.as_str()));
            return Ok((url, None, None));
        }
        let adjusted =
            local_time_ms.saturating_add(self.spot_state.time_offset_ms.load(Ordering::Acquire));
        let nonce = monotonic_nonce(&self.spot_state.nonce, adjusted)?;
        let mut parameters = serde_json::Map::new();
        parameters.insert("nonce".to_owned(), Value::Number(nonce.into()));
        match call.spot_json_parameters() {
            Some(values) => {
                for (name, value) in values {
                    if name == "nonce" || parameters.insert(name.clone(), value.clone()).is_some() {
                        return Err(KrakenRequestError::InvalidUrl);
                    }
                }
            }
            None => {
                for (name, value) in call.parameters() {
                    if name == "nonce"
                        || parameters
                            .insert(name.clone(), Value::String(value.clone()))
                            .is_some()
                    {
                        return Err(KrakenRequestError::InvalidUrl);
                    }
                }
            }
        }
        let post_data = Value::Object(parameters).to_string();
        let mut sha = Sha256::new();
        sha.update(nonce.to_string().as_bytes());
        sha.update(post_data.as_bytes());
        let digest = sha.finalize();
        let mut message = Vec::with_capacity(call.endpoint().path().len() + digest.len());
        message.extend_from_slice(call.endpoint().path().as_bytes());
        message.extend_from_slice(&digest);
        let signature = STANDARD.encode(hmac_sha512(&self.spot.decoded_secret, &message));
        Ok((
            url,
            Some(post_data),
            Some(KrakenAuthentication::Spot {
                api_key: self.spot.api_key.clone(),
                signature: SecretValue::new(signature),
            }),
        ))
    }

    fn prepare_futures(
        &self,
        call: &KrakenRestCall,
        local_time_ms: i64,
    ) -> Result<(url::Url, Option<String>, Option<KrakenAuthentication>), KrakenRequestError> {
        let mut url = self.endpoints.futures_rest.clone();
        url.set_path(call.endpoint().path());
        let post_data = encode_form(call.parameters());
        let body = match call.method() {
            KrakenHttpMethod::Get => {
                url.set_query((!post_data.is_empty()).then_some(post_data.as_str()));
                None
            }
            KrakenHttpMethod::Post | KrakenHttpMethod::Put => Some(post_data.clone()),
        };
        if !call.endpoint().signed() {
            return Ok((url, body, None));
        }
        let adjusted =
            local_time_ms.saturating_add(self.futures_state.time_offset_ms.load(Ordering::Acquire));
        let nonce = monotonic_nonce(&self.futures_state.nonce, adjusted)?;
        let mut sha = Sha256::new();
        sha.update(post_data.as_bytes());
        sha.update(nonce.to_string().as_bytes());
        sha.update(call.endpoint().signing_path().as_bytes());
        let signature = STANDARD.encode(hmac_sha512(&self.futures.decoded_secret, &sha.finalize()));
        Ok((
            url,
            body,
            Some(KrakenAuthentication::Futures {
                api_key: self.futures.api_key.clone(),
                nonce: nonce.to_string(),
                signature: SecretValue::new(signature),
            }),
        ))
    }

    fn observe_spot_time(
        &self,
        body: &[u8],
        local_start_ms: i64,
        local_end_ms: i64,
    ) -> Result<(), KrakenRestClientError> {
        let value: Value =
            authenticated_from_slice(body).map_err(|_| KrakenRestClientError::InvalidResponse)?;
        let server_seconds = value
            .get("result")
            .and_then(|result| result.get("unixtime"))
            .and_then(Value::as_i64)
            .ok_or(KrakenRestClientError::InvalidResponse)?;
        let server_ms = server_seconds
            .checked_mul(1_000)
            .ok_or(KrakenRequestError::InvalidTimestamp)?;
        let midpoint = local_start_ms
            .checked_add(local_end_ms)
            .and_then(|value| value.checked_div(2))
            .ok_or(KrakenRequestError::InvalidTimestamp)?;
        self.spot_state
            .time_offset_ms
            .store(server_ms.saturating_sub(midpoint), Ordering::Release);
        Ok(())
    }

    fn observe_futures_time(
        &self,
        body: &[u8],
        local_start_ms: i64,
        local_end_ms: i64,
    ) -> Result<(), KrakenRestClientError> {
        let value: Value =
            authenticated_from_slice(body).map_err(|_| KrakenRestClientError::InvalidResponse)?;
        let server_time = value
            .get("serverTime")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or(KrakenRestClientError::InvalidResponse)?;
        let server_time_ms = i64::try_from(
            OffsetDateTime::parse(server_time, &Rfc3339)
                .map_err(|_| KrakenRestClientError::InvalidResponse)?
                .unix_timestamp_nanos()
                .div_euclid(1_000_000),
        )
        .map_err(|_| KrakenRequestError::InvalidTimestamp)?;
        let midpoint = local_start_ms
            .checked_add(local_end_ms)
            .and_then(|value| value.checked_div(2))
            .ok_or(KrakenRequestError::InvalidTimestamp)?;
        self.futures_state
            .time_offset_ms
            .store(server_time_ms.saturating_sub(midpoint), Ordering::Release);
        Ok(())
    }
}

fn shared_key_state(api_key: &SecretValue) -> Result<Arc<KrakenKeyState>, KrakenRequestError> {
    let digest: [u8; 32] = Sha256::digest(api_key.expose_secret().as_bytes()).into();
    let registry = KEY_STATE_REGISTRY.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut registry = registry
        .lock()
        .map_err(|_| KrakenRequestError::NonceRegistryUnavailable)?;
    registry.retain(|_, counter| counter.strong_count() > 0);
    if let Some(counter) = registry.get(&digest).and_then(Weak::upgrade) {
        return Ok(counter);
    }
    let state = Arc::new(KrakenKeyState {
        nonce: AtomicU64::new(0),
        time_offset_ms: AtomicI64::new(0),
    });
    registry.insert(digest, Arc::downgrade(&state));
    Ok(state)
}

enum KrakenAuthentication {
    Spot {
        api_key: SecretValue,
        signature: SecretValue,
    },
    Futures {
        api_key: SecretValue,
        nonce: String,
        signature: SecretValue,
    },
}

fn monotonic_nonce(counter: &AtomicU64, local_time_ms: i64) -> Result<u64, KrakenRequestError> {
    let candidate =
        u64::try_from(local_time_ms).map_err(|_| KrakenRequestError::InvalidTimestamp)?;
    let mut current = counter.load(Ordering::Acquire);
    loop {
        let next = candidate.max(
            current
                .checked_add(1)
                .ok_or(KrakenRequestError::InvalidTimestamp)?,
        );
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(next),
            Err(observed) => current = observed,
        }
    }
}

fn response_failure(
    endpoint: KrakenEndpoint,
    body: &[u8],
) -> Result<Option<(String, String)>, KrakenRestClientError> {
    let value: Value =
        authenticated_from_slice(body).map_err(|_| KrakenRestClientError::InvalidResponse)?;
    if let Some(failure) = envelope_failure(&value, endpoint.market_type())? {
        return Ok(Some(failure));
    }
    if value.get("result").and_then(Value::as_str) == Some("success") {
        let status = match endpoint {
            KrakenEndpoint::FuturesSendOrder => value
                .get("sendStatus")
                .and_then(|status| status.get("status"))
                .and_then(Value::as_str)
                .filter(|status| *status != "placed"),
            KrakenEndpoint::FuturesEditOrder => value
                .get("editStatus")
                .and_then(|status| status.get("status"))
                .and_then(Value::as_str)
                .filter(|status| *status != "edited"),
            KrakenEndpoint::FuturesCancelOrder => value
                .get("cancelStatus")
                .and_then(|status| status.get("status"))
                .and_then(Value::as_str)
                .filter(|status| *status != "cancelled"),
            _ => None,
        };
        if let Some(status) = status {
            return Ok(Some((status.to_owned(), status.to_owned())));
        }
    }
    Ok(None)
}

pub(super) fn envelope_failure(
    value: &Value,
    market: exi_contract::v1::MarketType,
) -> Result<Option<(String, String)>, KrakenRestClientError> {
    if market == exi_contract::v1::MarketType::Spot {
        let errors = value
            .get("error")
            .and_then(Value::as_array)
            .ok_or(KrakenRestClientError::InvalidResponse)?;
        let mut failures = Vec::new();
        let mut warnings = 0_usize;
        for error in errors {
            let code = error
                .as_str()
                .filter(|value| !value.is_empty())
                .ok_or(KrakenRestClientError::InvalidResponse)?;
            match code.as_bytes().first() {
                Some(b'E') => failures.push(code.to_owned()),
                Some(b'W') => warnings = warnings.saturating_add(1),
                _ => return Err(KrakenRestClientError::InvalidResponse),
            }
        }
        if warnings > 0 && failures.is_empty() && value.get("result").is_none_or(Value::is_null) {
            return Err(KrakenRestClientError::InvalidResponse);
        }
        return Ok(failures.first().cloned().map(|code| {
            let message = failures.join("; ");
            (code, message)
        }));
    }
    if value.get("result").and_then(Value::as_str) == Some("error") {
        let code = value
            .get("error")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or(KrakenRestClientError::InvalidResponse)?
            .to_owned();
        return Ok(Some((code.clone(), code)));
    }
    Ok(None)
}

/// Kraken Spot codes are `<severity><category>:<message>[:detail]`; the trailing
/// detail is free text, so classification keys on the documented prefix.
fn documented_failure_code(code: &str) -> &str {
    let Some(category_end) = code.find(':') else {
        return code;
    };
    let severity_category = &code[..category_end];
    let documented = severity_category.starts_with(['E', 'W'])
        && severity_category.len() > 1
        && severity_category[1..].chars().all(char::is_alphabetic);
    if !documented {
        return code;
    }
    match code[category_end + 1..].find(':') {
        Some(message_end) => &code[..category_end + 1 + message_end],
        None => code,
    }
}

/// Kraken states an absolute Unix deadline in `EService:Throttled` rather than
/// a relative Retry-After value.
pub(super) fn throttled_retry_after_s(code: &str) -> Option<u64> {
    let deadline_s = code
        .strip_prefix("EService:Throttled:")?
        .parse::<u64>()
        .ok()?;
    let now_s = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    deadline_s.checked_sub(now_s)
}

pub(super) fn classify_failure(http_status: u16, code: &str) -> KrakenFailureKind {
    match documented_failure_code(code) {
        "EAPI:Invalid key"
        | "EAPI:Invalid signature"
        | "EGeneral:Permission denied"
        | "authenticationError"
        | "invalidAccount"
        | "accountInactive" => return KrakenFailureKind::Authentication,
        "EAPI:Rate limit exceeded"
        | "EOrder:Rate limit exceeded"
        | "EService:Throttled"
        | "apiLimitExceeded" => return KrakenFailureKind::RateLimited,
        // Kraken locks the caller out after repeated failed or excess requests.
        "EGeneral:Temporary lockout" => return KrakenFailureKind::IpBan,
        "EAPI:Invalid nonce" | "nonceBelowThreshold" | "nonceDuplicate" => {
            return KrakenFailureKind::TimestampRejected;
        }
        "EOrder:Insufficient funds"
        | "EOrder:Margin allowance exceeded"
        | "EOrder:Margin level too low"
        | "insufficientFunds"
        | "insufficientAvailableFunds" => return KrakenFailureKind::InsufficientBalance,
        "EOrder:Unknown order" | "notFound" => return KrakenFailureKind::NotFound,
        "EOrder:Order minimum not met"
        | "EOrder:Cost minimum not met"
        | "EOrder:Tick size check failed"
        | "EOrder:Invalid price"
        | "EOrder:Invalid volume"
        | "invalidAmount"
        | "invalidUnit"
        | "invalidSize"
        | "invalidPrice"
        | "postWouldExecute"
        | "iocWouldNotExecute" => return KrakenFailureKind::FilterViolation,
        "EGeneral:Invalid arguments"
        | "invalidArgument"
        | "requiredArgumentMissing"
        | "Json Parse Error" => return KrakenFailureKind::InvalidArgument,
        "EService:Unavailable"
        | "EService:Busy"
        | "EGeneral:Internal error"
        | "marketUnavailable"
        | "marketSuspended"
        | "Server Error"
        | "Unavailable" => return KrakenFailureKind::RetryableUpstream,
        "alreadyClosed" | "alreadyCancelled" => return KrakenFailureKind::IdempotentSuccess,
        "EOrder:Reduce only" | "wouldNotReducePosition" | "would_not_reduce_position" => {
            return KrakenFailureKind::ReduceOnlyRejected;
        }
        _ => {}
    }
    if !code.is_empty() {
        return KrakenFailureKind::UpstreamUnknown;
    }
    match http_status {
        401 | 403 => KrakenFailureKind::Authentication,
        404 => KrakenFailureKind::NotFound,
        408 | 425 | 500..=599 => KrakenFailureKind::RetryableUpstream,
        429 => KrakenFailureKind::RateLimited,
        400..=499 => KrakenFailureKind::TerminalUpstream,
        _ => KrakenFailureKind::UpstreamUnknown,
    }
}

fn now_ms() -> Result<i64, KrakenRequestError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| KrakenRequestError::InvalidTimestamp)?;
    i64::try_from(duration.as_millis()).map_err(|_| KrakenRequestError::InvalidTimestamp)
}
