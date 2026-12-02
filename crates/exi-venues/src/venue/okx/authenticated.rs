use super::execution::{OkxEndpoint, OkxHttpMethod, OkxParameterValue, OkxRestCall};
use crate::venue::{authenticated_from_slice, error_chain, hmac_sha256};
use crate::{SecretValue, VenueCredentials, VenueEndpoints};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde_json::Value;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use url::Url;

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone)]
pub struct OkxSigner {
    api_key: SecretValue,
    api_secret: SecretValue,
    passphrase: SecretValue,
}

impl fmt::Debug for OkxSigner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OkxSigner")
            .field("api_key", &"[REDACTED]")
            .field("api_secret", &"[REDACTED]")
            .field("passphrase", &"[REDACTED]")
            .finish()
    }
}

impl OkxSigner {
    pub fn new(credentials: &VenueCredentials) -> Result<Self, OkxRequestError> {
        let passphrase = credentials
            .api_passphrase
            .clone()
            .ok_or(OkxRequestError::MissingPassphrase)?;
        Ok(Self {
            api_key: credentials.api_key.clone(),
            api_secret: credentials.api_secret.clone(),
            passphrase,
        })
    }

    fn sign(&self, timestamp: &str, method: &str, request_target: &str, body: &str) -> String {
        let preimage = format!("{timestamp}{method}{request_target}{body}");
        STANDARD.encode(hmac_sha256(
            self.api_secret.expose_secret().as_bytes(),
            preimage.as_bytes(),
        ))
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum OkxRequestError {
    #[error("OKX credentials require an API passphrase")]
    MissingPassphrase,
    #[error("OKX endpoint does not support HTTP method {method}")]
    InvalidHttpMethod { method: &'static str },
    #[error("OKX request parameter name is invalid")]
    InvalidParameterName,
    #[error("OKX request parameter is duplicated: {0}")]
    DuplicateParameter(String),
    #[error("OKX signed timestamp is invalid")]
    InvalidTimestamp,
    #[error("OKX response body exceeds the configured bound")]
    ResponseTooLarge,
    #[error("OKX endpoint limiter state lock was poisoned")]
    EndpointLimiterUnavailable,
}

#[derive(Debug, Clone, Default)]
pub struct OkxTimeOffset {
    offset_ms: Arc<AtomicI64>,
}

impl OkxTimeOffset {
    pub fn observe(&self, server_time_ms: i64, local_time_ms: i64) {
        self.offset_ms.store(
            server_time_ms.saturating_sub(local_time_ms),
            Ordering::Relaxed,
        );
    }

    fn signed_time_ms(&self, local_time_ms: i64) -> Result<i64, OkxRequestError> {
        let adjusted = local_time_ms.saturating_add(self.offset_ms.load(Ordering::Relaxed));
        (adjusted >= 0)
            .then_some(adjusted)
            .ok_or(OkxRequestError::InvalidTimestamp)
    }
}

#[derive(Clone)]
pub struct OkxRequestBuilder {
    endpoints: VenueEndpoints,
    signer: OkxSigner,
    time_offset: OkxTimeOffset,
}

impl fmt::Debug for OkxRequestBuilder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OkxRequestBuilder")
            .field(
                "origin",
                &self.endpoints.spot_rest.origin().ascii_serialization(),
            )
            .field("signer", &self.signer)
            .finish()
    }
}

impl OkxRequestBuilder {
    pub fn new(
        endpoints: VenueEndpoints,
        credentials: &VenueCredentials,
    ) -> Result<Self, OkxRequestError> {
        Ok(Self {
            endpoints,
            signer: OkxSigner::new(credentials)?,
            time_offset: OkxTimeOffset::default(),
        })
    }

    pub fn prepare(
        &self,
        call: &OkxRestCall,
        local_time_ms: i64,
    ) -> Result<PreparedOkxRequest, OkxRequestError> {
        if !call.endpoint().supports_method(call.method()) {
            return Err(OkxRequestError::InvalidHttpMethod {
                method: call.method().as_str(),
            });
        }
        validate_parameters(call.parameters())?;
        let mut url = self.base_url(call).clone();
        url.set_path(call.endpoint().path());
        let (body, request_target) = match call.method() {
            OkxHttpMethod::Get => {
                let query = encode_query(call.parameters());
                url.set_query((!query.is_empty()).then_some(query.as_str()));
                let target = if query.is_empty() {
                    call.endpoint().path().to_owned()
                } else {
                    format!("{}?{query}", call.endpoint().path())
                };
                (None, target)
            }
            OkxHttpMethod::Post => {
                let body = call
                    .body()
                    .map_or_else(|| encode_json_body(call.parameters()), Value::to_string);
                (Some(body), call.endpoint().path().to_owned())
            }
        };
        let authentication = if call.endpoint().signed() {
            let timestamp = rfc3339_millis(self.time_offset.signed_time_ms(local_time_ms)?)?;
            Some(OkxAuthenticationHeaders {
                api_key: self.signer.api_key.clone(),
                signature: SecretValue::new(self.signer.sign(
                    &timestamp,
                    call.method().as_str(),
                    &request_target,
                    body.as_deref().unwrap_or(""),
                )),
                timestamp,
                passphrase: self.signer.passphrase.clone(),
            })
        } else {
            None
        };
        Ok(PreparedOkxRequest {
            method: call.method(),
            endpoint: call.endpoint(),
            url,
            body,
            authentication,
        })
    }

    fn base_url(&self, call: &OkxRestCall) -> &Url {
        match call.market_type() {
            exi_contract::v1::MarketType::Futures => &self.endpoints.futures_rest,
            _ => &self.endpoints.spot_rest,
        }
    }
}

#[derive(Clone)]
struct OkxAuthenticationHeaders {
    api_key: SecretValue,
    signature: SecretValue,
    timestamp: String,
    passphrase: SecretValue,
}

pub struct PreparedOkxRequest {
    method: OkxHttpMethod,
    endpoint: OkxEndpoint,
    url: Url,
    body: Option<String>,
    authentication: Option<OkxAuthenticationHeaders>,
}

impl fmt::Debug for PreparedOkxRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedOkxRequest")
            .field("method", &self.method)
            .field("endpoint", &self.endpoint)
            .field("path", &self.url.path())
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
pub struct OkxRawResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

pub use crate::venue::dispatch::VenueFailureKind as OkxFailureKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OkxApiFailure {
    pub http_status: u16,
    pub code: Option<String>,
    pub message: String,
    pub kind: OkxFailureKind,
    pub retry_after_s: Option<u64>,
}

impl OkxApiFailure {
    fn classify(
        http_status: u16,
        code: Option<String>,
        message: String,
        retry_after_s: Option<u64>,
    ) -> Self {
        let kind = classify_failure(http_status, code.as_deref());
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
            OkxFailureKind::RetryableUpstream | OkxFailureKind::UpstreamUnknown
        )
    }

    /// OKX's own refusal as evidence for a deferral: its HTTP status, native
    /// code, and the message it sent.
    #[must_use]
    pub fn deferral_evidence(&self) -> String {
        match &self.code {
            Some(code) => format!(
                "OKX HTTP {} code {code}: {}",
                self.http_status, self.message
            ),
            None => format!("OKX HTTP {}: {}", self.http_status, self.message),
        }
    }
}

#[derive(Debug, Error)]
pub enum OkxRestClientError {
    #[error(transparent)]
    Request(#[from] OkxRequestError),
    #[error("{}", crate::venue::authenticated_failure_text("OKX", *.maybe_sent, *.phase))]
    Transport {
        maybe_sent: bool,
        phase: crate::venue::AuthenticatedTransportFailurePhase,
        incident: Option<Box<exi_contract::v1::AuthenticatedTransportIncidentRef>>,
    },
    #[error("OKX returned an API failure: {0:?}")]
    Api(Box<OkxApiFailure>),
    #[error("OKX response envelope is malformed")]
    InvalidResponse,
    #[error("OKX response body exceeds the configured bound")]
    ResponseTooLarge,
}

#[derive(Clone)]
pub struct OkxRestClient {
    http: reqwest::Client,
    builder: OkxRequestBuilder,
    limiter: Arc<OkxEndpointLimiter>,
}

impl OkxRestClient {
    pub fn new(
        http: reqwest::Client,
        endpoints: VenueEndpoints,
        credentials: &VenueCredentials,
    ) -> Result<Self, OkxRequestError> {
        Ok(Self {
            http,
            builder: OkxRequestBuilder::new(endpoints, credentials)?,
            limiter: Arc::new(OkxEndpointLimiter::default()),
        })
    }

    pub fn base_url(&self, call: &OkxRestCall) -> &Url {
        self.builder.base_url(call)
    }

    pub async fn request(&self, call: &OkxRestCall) -> Result<OkxRawResponse, OkxRestClientError> {
        let waiting = crate::venue_inputs::permit_span();
        self.limiter.acquire(call.endpoint()).await?;
        drop(waiting);
        let local_start_ms = now_ms()?;
        let prepared = self.builder.prepare(call, local_start_ms)?;
        let mut request = match prepared.method {
            OkxHttpMethod::Get => self.http.get(prepared.url.clone()),
            OkxHttpMethod::Post => self.http.post(prepared.url.clone()),
        };
        if let Some(authentication) = &prepared.authentication {
            request = request
                .header("OK-ACCESS-KEY", authentication.api_key.expose_secret())
                .header("OK-ACCESS-SIGN", authentication.signature.expose_secret())
                .header("OK-ACCESS-TIMESTAMP", &authentication.timestamp)
                .header(
                    "OK-ACCESS-PASSPHRASE",
                    authentication.passphrase.expose_secret(),
                );
        }
        if let Some(body) = prepared.body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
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
                "OKX REST transport error: request could not be dispatched"
            );
            OkxRestClientError::Transport {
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
            return Err(OkxRestClientError::ResponseTooLarge);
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
                "OKX REST transport error: response body was truncated"
            );
            let failure = crate::venue::authenticated_response_body_failure();
            OkxRestClientError::Transport {
                maybe_sent: failure.maybe_sent,
                phase: failure.phase,
                incident: None,
            }
        })?;
        if body.len() > MAX_RESPONSE_BYTES {
            return Err(OkxRestClientError::ResponseTooLarge);
        }
        let body = body.to_vec();
        let envelope = response_envelope(&body)?;
        let batch = matches!(
            prepared.endpoint,
            OkxEndpoint::BatchOrders
                | OkxEndpoint::CancelBatchOrders
                | OkxEndpoint::AmendBatchOrders
                | OkxEndpoint::CancelAlgos
        );
        if status >= 400
            || (envelope.code != "0" && !(batch && matches!(envelope.code.as_str(), "1" | "2")))
        {
            return Err(OkxRestClientError::Api(Box::new(OkxApiFailure::classify(
                status,
                Some(envelope.code),
                envelope.message,
                retry_after_s,
            ))));
        }
        if let Some(item_failure) = envelope.item_failure.filter(|_| !batch) {
            return Err(OkxRestClientError::Api(Box::new(OkxApiFailure::classify(
                status,
                Some(item_failure.0),
                item_failure.1,
                retry_after_s,
            ))));
        }
        if prepared.endpoint == OkxEndpoint::ServerTime && status < 400 {
            if let Some(server_ms) = okx_server_time_ms(&body) {
                let local_end_ms = now_ms()?;
                let local_midpoint_ms = local_start_ms
                    .checked_add(local_end_ms)
                    .and_then(|value| value.checked_div(2))
                    .ok_or(OkxRequestError::InvalidTimestamp)?;
                self.builder
                    .time_offset
                    .observe(server_ms, local_midpoint_ms);
            }
        }
        Ok(OkxRawResponse { status, body })
    }
}

#[derive(Default)]
struct OkxEndpointLimiter {
    state: Mutex<BTreeMap<OkxEndpoint, VecDeque<std::time::Instant>>>,
}

impl OkxEndpointLimiter {
    async fn acquire(&self, endpoint: OkxEndpoint) -> Result<(), OkxRequestError> {
        loop {
            let wait = self.admission_wait(endpoint, std::time::Instant::now())?;
            let Some(wait) = wait else {
                return Ok(());
            };
            tokio::time::sleep(wait).await;
        }
    }

    fn admission_wait(
        &self,
        endpoint: OkxEndpoint,
        now: std::time::Instant,
    ) -> Result<Option<std::time::Duration>, OkxRequestError> {
        let (limit, window) = endpoint_rate_limit(endpoint);
        let mut state = self
            .state
            .lock()
            .map_err(|_| OkxRequestError::EndpointLimiterUnavailable)?;
        let observations = state.entry(endpoint).or_default();
        while observations
            .front()
            .is_some_and(|observed| now.saturating_duration_since(*observed) >= window)
        {
            observations.pop_front();
        }
        if observations.len() < limit {
            observations.push_back(now);
            return Ok(None);
        }
        let oldest = observations
            .front()
            .copied()
            .ok_or(OkxRequestError::EndpointLimiterUnavailable)?;
        Ok(Some(
            window
                .saturating_sub(now.saturating_duration_since(oldest))
                .max(std::time::Duration::from_millis(1)),
        ))
    }
}

fn endpoint_rate_limit(endpoint: OkxEndpoint) -> (usize, std::time::Duration) {
    match endpoint {
        OkxEndpoint::AssetBillsHistory => (1, std::time::Duration::from_secs(1)),
        OkxEndpoint::AssetTransfer => (2, std::time::Duration::from_secs(1)),
        _ => (5, std::time::Duration::from_secs(2)),
    }
}

struct ResponseEnvelope {
    code: String,
    message: String,
    item_failure: Option<(String, String)>,
}

fn response_envelope(body: &[u8]) -> Result<ResponseEnvelope, OkxRestClientError> {
    let value: Value =
        authenticated_from_slice(body).map_err(|_| OkxRestClientError::InvalidResponse)?;
    let object = value
        .as_object()
        .ok_or(OkxRestClientError::InvalidResponse)?;
    let code = object
        .get("code")
        .and_then(Value::as_str)
        .ok_or(OkxRestClientError::InvalidResponse)?
        .to_owned();
    let message = object
        .get("msg")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let item_failure = object
        .get("data")
        .and_then(Value::as_array)
        .and_then(|rows| {
            rows.iter().find_map(|row| {
                let row = row.as_object()?;
                let item_code = row.get("sCode")?.as_str()?;
                (item_code != "0").then(|| {
                    (
                        item_code.to_owned(),
                        row.get("sMsg")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                    )
                })
            })
        });
    Ok(ResponseEnvelope {
        code,
        message,
        item_failure,
    })
}

pub(super) fn classify_failure(http_status: u16, code: Option<&str>) -> OkxFailureKind {
    match code {
        // 600xx are the private WebSocket login refusals.
        Some(
            "50101" | "50104" | "50106" | "50113" | "50114" | "50115" | "60005" | "60007" | "60009"
            | "60024" | "60032",
        ) => {
            return OkxFailureKind::Authentication;
        }
        Some("50110" | "50111") => return OkxFailureKind::IpRestricted,
        Some("50102" | "50112") => return OkxFailureKind::TimestampRejected,
        Some("50011" | "50040") => return OkxFailureKind::RateLimited,
        Some("50004" | "50013" | "50026" | "50061") => {
            return OkxFailureKind::RetryableUpstream;
        }
        Some("51008" | "51131" | "51140") => return OkxFailureKind::InsufficientBalance,
        Some("51170" | "51171" | "51172") => return OkxFailureKind::ReduceOnlyRejected,
        Some("51400" | "51401" | "51603" | "51604") => return OkxFailureKind::NotFound,
        Some("51402" | "51510") => return OkxFailureKind::IdempotentSuccess,
        Some(
            "51004" | "51005" | "51006" | "51007" | "51020" | "51120" | "51121" | "51122" | "51124"
            | "51126" | "51127",
        ) => return OkxFailureKind::FilterViolation,
        Some("50000" | "50001" | "50005" | "50006" | "51000" | "51001" | "51002") => {
            return OkxFailureKind::InvalidArgument;
        }
        Some(_) => return OkxFailureKind::UpstreamUnknown,
        None => {}
    }
    match http_status {
        401 | 403 => OkxFailureKind::Authentication,
        404 => OkxFailureKind::NotFound,
        408 | 425 | 500..=599 => OkxFailureKind::RetryableUpstream,
        429 => OkxFailureKind::RateLimited,
        400..=499 => OkxFailureKind::TerminalUpstream,
        _ => OkxFailureKind::UpstreamUnknown,
    }
}

fn okx_server_time_ms(body: &[u8]) -> Option<i64> {
    let value: Value = authenticated_from_slice(body).ok()?;
    value
        .get("data")?
        .as_array()?
        .first()?
        .get("ts")?
        .as_str()?
        .parse()
        .ok()
}

fn validate_parameters(parameters: &[(String, OkxParameterValue)]) -> Result<(), OkxRequestError> {
    let mut names = std::collections::BTreeSet::new();
    for (name, _) in parameters {
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(OkxRequestError::InvalidParameterName);
        }
        if !names.insert(name) {
            return Err(OkxRequestError::DuplicateParameter(name.clone()));
        }
    }
    Ok(())
}

fn encode_query(parameters: &[(String, OkxParameterValue)]) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (name, value) in parameters {
        serializer.append_pair(name, &value.text());
    }
    serializer.finish()
}

fn encode_json_body(parameters: &[(String, OkxParameterValue)]) -> String {
    let object = parameters
        .iter()
        .map(|(name, value)| (name.clone(), value.json()))
        .collect::<serde_json::Map<_, _>>();
    Value::Object(object).to_string()
}

fn now_ms() -> Result<i64, OkxRequestError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| OkxRequestError::InvalidTimestamp)?;
    i64::try_from(duration.as_millis()).map_err(|_| OkxRequestError::InvalidTimestamp)
}

fn rfc3339_millis(epoch_ms: i64) -> Result<String, OkxRequestError> {
    if epoch_ms < 0 {
        return Err(OkxRequestError::InvalidTimestamp);
    }
    let seconds = epoch_ms / 1_000;
    let millis = epoch_ms % 1_000;
    let days = seconds / 86_400;
    let day_seconds = seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = day_seconds / 3_600;
    let minute = (day_seconds % 3_600) / 60;
    let second = day_seconds % 60;
    Ok(format!(
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
    ))
}

fn civil_from_days(days_since_epoch: i64) -> (i64, i64, i64) {
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    (year, month, day)
}
