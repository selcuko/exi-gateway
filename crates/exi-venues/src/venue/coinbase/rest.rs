use exi_contract::v1;
use reqwest::Method;
use serde_json::Value;
use std::sync::Arc;

use crate::rest_authority::{AuthenticatedTransportRequestKind, RestOrigin};
use crate::venue::dispatch::{
    caller_deadline_failure, classify_venue_failure, decode_error, dependency_failure,
    rest_authority_failure, transport_failure, VenueFailureKind,
};
use crate::venue::language::{CallScope, DispatchFailure, MutationDispatch};
use crate::venue::{authenticated_send_failure, bounded_body, AuthenticatedTransportFailurePhase};
use crate::{RestAuthority, VenueEndpoints};

use super::authentication::{CdpSigner, GlobalAccessToken};
use super::protocol::{self, ProtocolError};

pub struct SpotPlan {
    pub method: Method,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub body: Option<Value>,
    pub signed: bool,
    pub work_class: crate::RestWorkClass,
}

impl SpotPlan {
    pub fn get(path: impl Into<String>) -> Self {
        Self {
            method: Method::GET,
            path: path.into(),
            query: Vec::new(),
            body: None,
            signed: true,
            work_class: crate::RestWorkClass::Reconciliation,
        }
    }

    pub fn post(path: impl Into<String>, body: Value) -> Self {
        Self {
            method: Method::POST,
            path: path.into(),
            query: Vec::new(),
            body: Some(body),
            signed: true,
            work_class: crate::RestWorkClass::RiskIncreasingEntry,
        }
    }
}

#[derive(Clone)]
pub struct Client {
    pub http: reqwest::Client,
    pub endpoints: VenueEndpoints,
    pub signer: CdpSigner,
    pub authority: RestAuthority,
    global_token: Arc<tokio::sync::Mutex<Option<GlobalAccessToken>>>,
    pub global_uid: Arc<tokio::sync::OnceCell<String>>,
}

pub struct GlobalPlan {
    pub method: &'static str,
    pub params: crate::venue::RawObject,
    pub work_class: crate::RestWorkClass,
}

impl GlobalPlan {
    pub fn new(method: &'static str) -> Self {
        Self {
            method,
            params: Default::default(),
            work_class: crate::RestWorkClass::Reconciliation,
        }
    }

    pub fn parameter<T: serde::Serialize>(
        &mut self,
        key: &str,
        value: T,
    ) -> Result<(), ProtocolError> {
        self.params.insert(
            key.to_owned(),
            serde_json::value::to_raw_value(&value)
                .map_err(|_| ProtocolError::Malformed("RPC parameter"))?,
        );
        Ok(())
    }

    pub fn decimal(&mut self, key: &str, value: &v1::ExactDecimal) -> Result<(), ProtocolError> {
        let text = crate::venue::format_venue_decimal(value)?;
        self.params.insert(
            key.to_owned(),
            serde_json::value::RawValue::from_string(text)
                .map_err(|_| ProtocolError::Malformed("RPC decimal"))?,
        );
        Ok(())
    }
}

struct SendPlan {
    request: reqwest::Request,
    market: v1::MarketType,
    signed: bool,
    work_class: crate::RestWorkClass,
}

impl Client {
    pub fn new(
        http: reqwest::Client,
        endpoints: VenueEndpoints,
        signer: CdpSigner,
        authority: RestAuthority,
    ) -> Self {
        Self {
            http,
            endpoints,
            signer,
            authority,
            global_token: Arc::new(tokio::sync::Mutex::new(None)),
            global_uid: Arc::new(tokio::sync::OnceCell::new()),
        }
    }

    pub async fn global(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        plan: &GlobalPlan,
        mutation: Option<MutationDispatch>,
    ) -> Result<Vec<u8>, DispatchFailure> {
        let token = self.global_access_token(caller, account).await?;
        self.global_send(caller, account, plan, &token.token, mutation)
            .await
    }

    async fn global_access_token(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
    ) -> Result<GlobalAccessToken, DispatchFailure> {
        let mut cached = self.global_token.lock().await;
        let started = crate::venue::dispatch::now_ms(None)?;
        if let Some(token) = cached.as_ref().filter(|token| started < token.renew_at_ms) {
            return Ok(token.clone());
        }
        let mut url = self.endpoints.futures_rest.clone();
        url.set_path("/api/v2/public/auth");
        let jwt = self
            .signer
            .spot_rest("POST", &url, started.div_euclid(1_000))
            .map_err(|_| dependency_failure(None))?;
        let body = super::authentication::global_token_exchange(&jwt, 1);
        let request = self
            .http
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.expose_secret().to_owned())
            .build()
            .map_err(|_| dependency_failure(None))?;
        let reply = self
            .send(
                caller,
                account,
                SendPlan {
                    request,
                    market: v1::MarketType::Futures,
                    signed: true,
                    work_class: crate::RestWorkClass::PrivateSessionMaintenance,
                },
                None,
            )
            .await?;
        let token =
            GlobalAccessToken::decode(&reply, started, crate::venue::dispatch::now_ms(None)?)
                .map_err(|error| decode_error(None, Some(&error)))?;
        *cached = Some(token.clone());
        Ok(token)
    }

    async fn global_send(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        plan: &GlobalPlan,
        token: &crate::SecretValue,
        mutation: Option<MutationDispatch>,
    ) -> Result<Vec<u8>, DispatchFailure> {
        if !plan.method.starts_with("private/") || plan.method.contains(['?', '#']) {
            return Err(dependency_failure(None));
        }
        let mut url = self.endpoints.futures_rest.clone();
        url.set_path(&format!("/api/v2/{}", plan.method));
        url.set_query(None);
        #[derive(serde::Serialize)]
        struct Request<'a> {
            jsonrpc: &'static str,
            id: u64,
            method: &'a str,
            params: &'a crate::venue::RawObject,
        }
        let body = serde_json::to_string(&Request {
            jsonrpc: "2.0",
            id: 1,
            method: plan.method,
            params: &plan.params,
        })
        .map_err(|_| dependency_failure(None))?;
        if body.len() > 32_768 {
            return Err(dependency_failure(None));
        }
        let request = self
            .http
            .post(url)
            .bearer_auth(token.expose_secret())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .build()
            .map_err(|_| dependency_failure(None))?;
        self.send(
            caller,
            account,
            SendPlan {
                request,
                market: v1::MarketType::Futures,
                signed: true,
                work_class: plan.work_class,
            },
            mutation,
        )
        .await
    }

    pub async fn bind_global_uid(
        &self,
        result: &crate::venue::RawObject,
    ) -> Result<(), ProtocolError> {
        let uid = protocol::integer(result, "id")?;
        if uid <= 0 {
            return Err(ProtocolError::Malformed("global account UID"));
        }
        let uid = uid.to_string();
        if self.global_uid.get_or_init(|| async { uid.clone() }).await != &uid {
            return Err(ProtocolError::Malformed(
                "global account UID changed during credential generation",
            ));
        }
        Ok(())
    }

    pub async fn spot(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        plan: &SpotPlan,
        mutation: Option<MutationDispatch>,
    ) -> Result<Vec<u8>, DispatchFailure> {
        if caller.deadline_elapsed() {
            return Err(caller_deadline_failure());
        }
        if !plan.path.starts_with('/') || plan.path.contains('?') {
            return Err(dependency_failure(None));
        }
        let mut url = self.endpoints.spot_rest.clone();
        url.set_path(&plan.path);
        url.query_pairs_mut()
            .clear()
            .extend_pairs(plan.query.iter());
        let now_ms = crate::venue::dispatch::now_ms(None)?;
        let mut request = self.http.request(plan.method.clone(), url.clone());
        if plan.signed {
            let jwt = self
                .signer
                .spot_rest(plan.method.as_str(), &url, now_ms.div_euclid(1_000))
                .map_err(|_| dependency_failure(None))?;
            request = request.bearer_auth(jwt.expose_secret());
        }
        if let Some(body) = &plan.body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_string());
        }
        // Build before declaring dispatch possible. A signing/build failure
        // cannot become a transport fact saying the venue may have accepted.
        let request = request.build().map_err(|_| dependency_failure(None))?;
        self.send(
            caller,
            account,
            SendPlan {
                request,
                market: v1::MarketType::Spot,
                signed: plan.signed,
                work_class: plan.work_class,
            },
            mutation,
        )
        .await
    }

    async fn send(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        plan: SendPlan,
        mutation: Option<MutationDispatch>,
    ) -> Result<Vec<u8>, DispatchFailure> {
        if caller.deadline_elapsed() {
            return Err(caller_deadline_failure());
        }
        let request = plan.request;
        let url = request.url().clone();
        let origin =
            RestOrigin::from_url(&url).map_err(|error| rest_authority_failure(error, None))?;
        let kind = if mutation.is_some() {
            AuthenticatedTransportRequestKind::Mutation
        } else {
            AuthenticatedTransportRequestKind::ReadOnly
        };
        let mut transport = self
            .authority
            .acquire_transport_for_work_origin(&origin, kind, caller.work_origin())
            .map_err(|error| rest_authority_failure(error, mutation))?;
        let permit = if plan.signed {
            self.authority.acquire_authenticated_for_work_origin(
                caller.client_id(),
                plan.work_class,
                account,
                plan.market,
                1,
                caller.work_origin(),
            )
        } else {
            self.authority.acquire_public_for_work_origin(
                caller.client_id(),
                crate::RestWorkClass::PublicSupplement,
                v1::ExiVenue::Coinbase,
                plan.market,
                1,
                caller.work_origin(),
            )
        }
        .map_err(|error| rest_authority_failure(error, mutation))?;
        let venue_request = crate::venue_inputs::RestRequest::start();
        let response = match self.http.execute(request).await {
            Ok(response) => response,
            Err(error) => {
                let failure = authenticated_send_failure(&error);
                let incident = transport
                    .observe_failure(failure.phase)
                    .map_err(|error| rest_authority_failure(error, mutation))?;
                return Err(transport_failure(
                    failure.maybe_sent,
                    mutation,
                    Some(Box::new(incident)),
                ));
            }
        };
        drop(permit);
        venue_request.received(response.status());
        let status = response.status();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok());
        let body = match bounded_body(response, 16 * 1024 * 1024).await {
            Ok(body) => body,
            Err(error) => {
                let phase = match error {
                    crate::venue::BoundedBodyError::TooLarge => {
                        AuthenticatedTransportFailurePhase::UndecodableResponse
                    }
                    crate::venue::BoundedBodyError::Transport => {
                        AuthenticatedTransportFailurePhase::ResponseBody
                    }
                };
                let incident = transport
                    .observe_failure(phase)
                    .map_err(|error| rest_authority_failure(error, mutation))?;
                return Err(transport_failure(true, mutation, Some(Box::new(incident))));
            }
        };
        let envelope: crate::venue::RawObject = match protocol::decode(&body) {
            Ok(envelope) => envelope,
            Err(error) => {
                transport
                    .observe_failure(AuthenticatedTransportFailurePhase::UndecodableResponse)
                    .map_err(|error| rest_authority_failure(error, mutation))?;
                return Err(decode_error(mutation, Some(&error)));
            }
        };
        transport
            .observe_decoded_reply()
            .map_err(|error| rest_authority_failure(error, mutation))?;
        if plan.market == v1::MarketType::Futures {
            let response_id = protocol::optional::<u64>(&envelope, "id")
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            if response_id.is_some_and(|id| id != 1) {
                return Err(decode_error(
                    mutation,
                    Some(&ProtocolError::Malformed("RPC response ID")),
                ));
            }
            if let Some(error) = protocol::optional::<crate::venue::RawObject>(&envelope, "error")
                .map_err(|error| decode_error(mutation, Some(&error)))?
            {
                let code = protocol::integer(&error, "code")
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
                let message: String = protocol::read(&error, "message")
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
                let kind = match code {
                    13004 | 13005 | 13009 => VenueFailureKind::Authentication,
                    10028 | 10040 => VenueFailureKind::RateLimited,
                    10004 => VenueFailureKind::NotFound,
                    _ => VenueFailureKind::TerminalUpstream,
                };
                return Err(classify_venue_failure(
                    format!("Coinbase global {code}: {message}"),
                    kind,
                    retry_after,
                    false,
                    mutation,
                ));
            }
            if status.is_success() && response_id == Some(1) && envelope.contains_key("result") {
                return Ok(body);
            }
        }
        if !status.is_success()
            || protocol::optional::<bool>(&envelope, "success")
                .map_err(|error| decode_error(mutation, Some(&error)))?
                == Some(false)
        {
            let detail =
                error_detail(&envelope).map_err(|error| decode_error(mutation, Some(&error)))?;
            let kind = match status.as_u16() {
                401 | 403 => VenueFailureKind::Authentication,
                404 => VenueFailureKind::NotFound,
                429 => VenueFailureKind::RateLimited,
                500..=599 | 408 => VenueFailureKind::RetryableUpstream,
                _ => VenueFailureKind::TerminalUpstream,
            };
            if let Some(seconds) = retry_after {
                self.authority
                    .record_venue_deferral(
                        &origin,
                        account,
                        plan.market,
                        std::time::Duration::from_secs(seconds),
                        &detail,
                    )
                    .map_err(|error| rest_authority_failure(error, mutation))?;
            }
            return Err(classify_venue_failure(
                detail,
                kind,
                retry_after,
                status.is_server_error(),
                mutation,
            ));
        }
        Ok(body)
    }
}

fn error_detail(envelope: &crate::venue::RawObject) -> Result<String, ProtocolError> {
    if let Some(errors) = protocol::optional::<Vec<crate::venue::RawObject>>(envelope, "errors")? {
        if !errors.is_empty() {
            return Ok(format!(
                "Coinbase API edit errors: {}",
                serde_json::to_string(&errors)
                    .map_err(|_| ProtocolError::Malformed("native edit errors"))?
            ));
        }
    }
    let error = protocol::optional::<crate::venue::RawObject>(envelope, "error_response")?;
    let row = error.as_ref().unwrap_or(envelope);
    let message = protocol::optional::<String>(row, "message")?
        .or(protocol::optional::<String>(row, "error_details")?)
        .or(protocol::optional::<String>(row, "error")?);
    let code = protocol::optional::<String>(row, "error")?;
    Ok(format!(
        "Coinbase API {}: {}",
        code.as_deref().unwrap_or("no native code"),
        message
            .as_deref()
            .unwrap_or("venue response supplied no message")
    ))
}
