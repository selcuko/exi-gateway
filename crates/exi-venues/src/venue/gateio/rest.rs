use crate::rest_authority::{AuthenticatedTransportRequestKind, RestOrigin};
use crate::venue::dispatch::{
    classify_venue_failure, dependency_failure, rest_authority_failure, transport_failure,
    VenueFailureKind,
};
use crate::venue::language::{CallScope, DispatchFailure, MutationDispatch};
use crate::{RestAuthority, VenueCredentials, VenueEndpoints};
use exi_contract::v1;
use sha2::{Digest, Sha512};

pub fn headers(market: v1::MarketType) -> reqwest::header::HeaderMap {
    let mut headers = reqwest::header::HeaderMap::new();
    if market == v1::MarketType::Futures {
        headers.insert(
            "x-gate-size-decimal",
            reqwest::header::HeaderValue::from_static("1"),
        );
    }
    headers
}

pub struct Plan {
    pub market: v1::MarketType,
    pub method: reqwest::Method,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub body: Option<serde_json::Value>,
    pub weight: u32,
    pub offset_paging: bool,
}

impl Plan {
    pub fn get(market: v1::MarketType, path: impl Into<String>) -> Self {
        Self {
            market,
            method: reqwest::Method::GET,
            path: path.into(),
            query: vec![],
            body: None,
            weight: 1,
            offset_paging: market == v1::MarketType::Futures,
        }
    }
    pub fn write(
        market: v1::MarketType,
        method: reqwest::Method,
        path: impl Into<String>,
        body: Option<serde_json::Value>,
    ) -> Self {
        Self {
            market,
            method,
            path: path.into(),
            query: vec![],
            body,
            weight: 1,
            offset_paging: market == v1::MarketType::Futures,
        }
    }
}

#[derive(Clone)]
pub struct Client {
    pub http: reqwest::Client,
    pub endpoints: VenueEndpoints,
    pub credentials: VenueCredentials,
    pub authority: RestAuthority,
}

pub struct SendFailure {
    pub failure: DispatchFailure,
    pub phase: Option<i32>,
}
impl From<DispatchFailure> for SendFailure {
    fn from(failure: DispatchFailure) -> Self {
        Self {
            failure,
            phase: None,
        }
    }
}
impl Client {
    pub async fn send(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        plan: &Plan,
        mutation: Option<MutationDispatch>,
    ) -> Result<Vec<u8>, DispatchFailure> {
        self.send_with_phase(caller, account, plan, mutation)
            .await
            .map_err(|e| e.failure)
    }
    pub async fn send_with_phase(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        plan: &Plan,
        mutation: Option<MutationDispatch>,
    ) -> Result<Vec<u8>, SendFailure> {
        let mut url = if plan.market == v1::MarketType::Spot {
            self.endpoints.spot_rest.clone()
        } else {
            self.endpoints.futures_rest.clone()
        };
        url.set_path(&plan.path);
        url.query_pairs_mut()
            .clear()
            .extend_pairs(plan.query.iter());
        let body = plan
            .body
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default();
        let timestamp = crate::venue::private_runner::epoch_ms()
            .div_euclid(1_000)
            .to_string();
        let signature = sign(
            &self.credentials,
            plan.method.as_str(),
            url.path(),
            url.query().unwrap_or(""),
            &body,
            &timestamp,
        );
        let request = self
            .http
            .request(plan.method.clone(), url.clone())
            .headers(headers(plan.market))
            .header("KEY", self.credentials.api_key.expose_secret())
            .header("Timestamp", &timestamp)
            .header("SIGN", signature)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .build()
            .map_err(|_| dependency_failure(None))?;
        let origin = RestOrigin::from_url(&url).map_err(|e| rest_authority_failure(e, None))?;
        let mut transport = self
            .authority
            .acquire_transport_for_work_origin(
                &origin,
                if mutation.is_some() {
                    AuthenticatedTransportRequestKind::Mutation
                } else {
                    AuthenticatedTransportRequestKind::ReadOnly
                },
                caller.work_origin(),
            )
            .map_err(|e| rest_authority_failure(e, mutation))?;
        let permit = self
            .authority
            .acquire_authenticated_for_work_origin(
                caller.client_id(),
                match mutation {
                    Some(MutationDispatch::RiskIncreasing) => {
                        crate::RestWorkClass::RiskIncreasingEntry
                    }
                    Some(MutationDispatch::RiskReducing) => {
                        crate::RestWorkClass::CancelRiskReduction
                    }
                    None => crate::RestWorkClass::Reconciliation,
                },
                account,
                plan.market,
                plan.weight,
                caller.work_origin(),
            )
            .map_err(|e| rest_authority_failure(e, mutation))?;
        let venue_request = crate::venue_inputs::RestRequest::start();
        let response = match self.http.execute(request).await {
            Ok(r) => r,
            Err(e) => {
                let failed = crate::venue::authenticated_send_failure(&e);
                let incident = transport
                    .observe_failure(failed.phase)
                    .map_err(|e| rest_authority_failure(e, mutation))?;
                return Err(SendFailure {
                    failure: transport_failure(
                        failed.maybe_sent,
                        mutation,
                        Some(Box::new(incident)),
                    ),
                    phase: Some(if failed.maybe_sent {
                        v1::TransportFailurePhase::WriteOrResponse
                    } else {
                        v1::TransportFailurePhase::PreWriteConnect
                    } as i32),
                });
            }
        };
        drop(permit);
        venue_request.received(response.status());
        let status = response.status();
        let rate_headers = rate_headers(response.headers())
            .map_err(|e| crate::venue::dispatch::decode_error(mutation, Some(&e)))?;
        let retry_after = crate::rest_authority::retry_after_duration(&rate_headers);
        let body = match response.bytes().await {
            Ok(b) => b.to_vec(),
            Err(_) => {
                let incident = transport
                    .observe_failure(crate::venue::AuthenticatedTransportFailurePhase::ResponseBody)
                    .map_err(|e| rest_authority_failure(e, mutation))?;
                return Err(SendFailure {
                    failure: transport_failure(true, mutation, Some(Box::new(incident))),
                    phase: Some(v1::TransportFailurePhase::ResponseBody as i32),
                });
            }
        };
        if !status.is_success() {
            let row: crate::venue::RawObject = super::protocol::decode(&body)
                .map_err(|e| crate::venue::dispatch::decode_error(mutation, Some(&e)))?;
            let label = super::protocol::text(&row, "label")
                .map_err(|e| crate::venue::dispatch::decode_error(mutation, Some(&e)))?;
            let message = super::protocol::text(&row, "message")
                .map_err(|e| crate::venue::dispatch::decode_error(mutation, Some(&e)))?;
            let kind = failure_kind(&label);
            if let Some(delay) = retry_after {
                self.authority
                    .record_venue_deferral(&origin, account, plan.market, delay, &label)
                    .map_err(|e| rest_authority_failure(e, mutation))?;
            }
            transport
                .observe_decoded_reply()
                .map_err(|e| rest_authority_failure(e, mutation))?;
            return Err(classify_venue_failure(
                format!("Gate {label}: {message}"),
                kind,
                retry_after.map(|d| d.as_secs()),
                status.is_server_error(),
                mutation,
            )
            .into());
        }
        transport
            .observe_decoded_reply()
            .map_err(|e| rest_authority_failure(e, mutation))?;
        Ok(body)
    }
}

pub fn failure_kind(label: &str) -> VenueFailureKind {
    match label {
        "INVALID_KEY"
        | "INVALID_SIGNATURE"
        | "MISSING_REQUIRED_HEADER"
        | "FORBIDDEN"
        | "READ_ONLY" => VenueFailureKind::Authentication,
        "IP_FORBIDDEN" => VenueFailureKind::IpRestricted,
        "TOO_MANY_REQUESTS" => VenueFailureKind::RateLimited,
        "REQUEST_EXPIRED" => VenueFailureKind::TimestampRejected,
        "ORDER_NOT_FOUND" | "ORDER_NOT_FOUND_OR_CLOSED" | "NOT_FOUND" => VenueFailureKind::NotFound,
        "BALANCE_NOT_ENOUGH" | "INSUFFICIENT_AVAILABLE" => VenueFailureKind::InsufficientBalance,
        "INVALID_PARAM_VALUE" | "INVALID_ARGUMENT" | "INVALID_REQUEST_BODY" => {
            VenueFailureKind::InvalidArgument
        }
        "INVALID_PRECISION" | "AMOUNT_TOO_LITTLE" | "AMOUNT_TOO_MUCH" | "INVALID_AMOUNT" => {
            VenueFailureKind::FilterViolation
        }
        "REDUCE_ONLY" => VenueFailureKind::ReduceOnlyRejected,
        "INTERNAL" | "SERVER_ERROR" => VenueFailureKind::RetryableUpstream,
        _ => VenueFailureKind::TerminalUpstream,
    }
}

pub fn sign(
    credentials: &VenueCredentials,
    method: &str,
    path: &str,
    query: &str,
    body: &str,
    timestamp: &str,
) -> String {
    let digest = hex(&Sha512::digest(body.as_bytes()));
    hex(&crate::venue::hmac_sha512(
        credentials.api_secret.expose_secret().as_bytes(),
        format!("{method}\n{path}\n{query}\n{digest}\n{timestamp}").as_bytes(),
    ))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::new();
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

pub fn ws_signature(credentials: &VenueCredentials, channel: &str, time: i64) -> String {
    hex(&crate::venue::hmac_sha512(
        credentials.api_secret.expose_secret().as_bytes(),
        format!("channel={channel}&event=subscribe&time={time}").as_bytes(),
    ))
}

pub fn rate_headers(
    headers: &reqwest::header::HeaderMap,
) -> Result<reqwest::header::HeaderMap, crate::venue::historical::HistoricalVenueError> {
    use crate::venue::historical::HistoricalVenueError as E;
    let mut result = headers.clone();
    let number = |key| -> Result<Option<u64>, E> {
        headers
            .get(key)
            .map(|v| {
                v.to_str()
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or(E::MalformedResponse("invalid Gate rate header"))
            })
            .transpose()
    };
    let remaining = number("x-gate-ratelimit-requests-remain")?;
    let reset = number("x-gate-ratelimit-reset-timestamp")?;
    if remaining == Some(0) {
        if let Some(reset) = reset {
            let now = crate::venue::private_runner::epoch_ms().div_euclid(1_000) as u64;
            if reset > now {
                result.insert(
                    reqwest::header::RETRY_AFTER,
                    reqwest::header::HeaderValue::from_str(&(reset - now).to_string())
                        .map_err(|_| E::MalformedResponse("invalid Gate reset time"))?,
                );
            }
        }
    }
    Ok(result)
}
