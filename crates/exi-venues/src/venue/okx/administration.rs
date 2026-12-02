//! OKX account administration: the reads and mutations of account mode,
//! position mode and leverage that the contract's `AdministrationService`
//! carries. Every mutation is serialized, preceded by an authoritative read,
//! and followed by a fresh verification read.

use crate::venue::language::{
    authentication_failure, problem, retryable_failure, terminal_failure,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

use exi_contract::v1;
use tokio::sync::Mutex;

use super::{
    OkxExecutionCodec, OkxExecutionCodecError, OkxExecutionResponseDecoder, OkxFailureKind,
    OkxResponseError, OkxRestCall, OkxRestClient, OkxRestClientError,
};
use crate::rest_authority::{
    AuthenticatedTransportRequestKind, RestAuthority, RestAuthorityError, RestOrigin,
};

const ADMINISTRATION_ERROR_BASE: u32 = 7_520;

pub struct OkxAdministration {
    pub client: OkxRestClient,
    pub authority: RestAuthority,
    pub account: v1::AccountIdentity,
    pub venue_account_id: String,
    pub mutation_lock: Mutex<()>,
}

pub struct ObservedConfiguration {
    pub configuration: v1::OkxAccountConfiguration,
    pub account_level: u8,
    pub trading_enabled: bool,
}

enum MutationDispatch {
    Acknowledged,
    Rejected(Box<v1::OperationFailure>),
    Indeterminate,
}

pub enum OkxApplyError {
    Failure(v1::OperationFailure),
}

impl From<v1::OperationFailure> for OkxApplyError {
    fn from(value: v1::OperationFailure) -> Self {
        Self::Failure(value)
    }
}

impl OkxAdministration {
    /// The refusal for a runtime with no configured authenticated OKX account.
    #[must_use]
    pub fn not_configured() -> Box<v1::OperationFailure> {
        Box::new(terminal_failure(problem(
            ADMINISTRATION_ERROR_BASE + 1,
            v1::ProblemCategory::Capability,
            "OKX administration is not configured",
            "the EXI runtime has no configured authenticated OKX account",
            v1::RetryDisposition::Terminal,
        )))
    }

    /// The refusal for a request naming an OKX account UID other than EXI's.
    #[must_use]
    pub fn account_outside_scope() -> Box<v1::OperationFailure> {
        Box::new(terminal_failure(problem(
            ADMINISTRATION_ERROR_BASE + 2,
            v1::ProblemCategory::Capability,
            "OKX account is not declared",
            "the request names an OKX account UID that is not EXI's OKX account",
            v1::RetryDisposition::Terminal,
        )))
    }

    pub async fn apply(
        &self,
        caller: &str,
        request: &v1::ApplyOkxAccountConfigurationRequest,
    ) -> Result<v1::OkxAccountConfiguration, OkxApplyError> {
        let _guard = self.mutation_lock.lock().await;
        let action = v1::OkxAccountAdminAction::try_from(request.action).map_err(|_| {
            OkxApplyError::Failure(terminal_failure(problem(
                ADMINISTRATION_ERROR_BASE + 3,
                v1::ProblemCategory::InvalidArgument,
                "invalid OKX administration action",
                "the requested action is not recognized",
                v1::RetryDisposition::Terminal,
            )))
        })?;
        let target = request.leverage_target.as_ref();
        let before = self
            .read_configuration(caller, target)
            .await
            .map_err(OkxApplyError::Failure)?;
        if action_satisfied(action, request.leverage, &before.configuration) {
            return Ok(before.configuration);
        }
        if !before.trading_enabled {
            return Err(OkxApplyError::Failure(authentication_failure(problem(
                ADMINISTRATION_ERROR_BASE + 4,
                v1::ProblemCategory::Capability,
                "OKX credential cannot administer account settings",
                "the configured API credential does not carry trade permission",
                v1::RetryDisposition::Terminal,
            ))));
        }
        // set-account-level only ever upgrades a level-1 account to level 2. An
        // account already in multi-currency (3) or portfolio (4) margin is
        // futures-capable, so the write would be a downgrade of an operator-chosen
        // margin regime.
        if action == v1::OkxAccountAdminAction::SetFuturesMode && before.account_level != 1 {
            return Err(OkxApplyError::Failure(terminal_failure(
                problem(
                    ADMINISTRATION_ERROR_BASE + 25,
                    v1::ProblemCategory::Capability,
                    "OKX account level is operator-owned",
                    "the account is already past level 1 and its margin regime must not be rewritten by EXI",
                    v1::RetryDisposition::Terminal,
                ),
            )));
        }

        let call =
            mutation_call(action, request).map_err(|failure| OkxApplyError::Failure(*failure))?;
        let dispatch = self.dispatch_mutation(caller, &call).await;
        if let MutationDispatch::Rejected(failure) = dispatch {
            return Err(OkxApplyError::Failure(*failure));
        }

        // A fresh GET is mandatory after every accepted or potentially
        // accepted write. It is the only success authority; the POST
        // acknowledgement alone never proves the requested account state.
        let verified = self.read_configuration(caller, target).await;
        match verified {
            Ok(observed)
                if action_satisfied(action, request.leverage, &observed.configuration) =>
            {
                Ok(observed.configuration)
            }
            Ok(_) | Err(_) => Err(OkxApplyError::Failure(retryable_failure(problem(
                ADMINISTRATION_ERROR_BASE + 22,
                v1::ProblemCategory::Upstream,
                "OKX administration mutation did not prove the requested state",
                "the OKX mutation was dispatched but an exact post-write read did not prove the requested state",
                v1::RetryDisposition::Retryable,
            )))),
        }
    }

    pub async fn read_configuration(
        &self,
        caller: &str,
        leverage_target: Option<&v1::OkxLeverageTarget>,
    ) -> Result<ObservedConfiguration, v1::OperationFailure> {
        let body = self
            .read_call(caller, &OkxExecutionCodec::get_account_config())
            .await?;
        let decoded = OkxExecutionResponseDecoder::decode_account_configuration(&body)
            .map_err(read_decode_failure)?;
        if decoded.account_uid != self.venue_account_id {
            return Err(terminal_failure(problem(
                ADMINISTRATION_ERROR_BASE + 24,
                v1::ProblemCategory::Capability,
                "OKX credential is bound to another account",
                "the authenticated OKX UID differs from EXI's configured OKX account",
                v1::RetryDisposition::Terminal,
            )));
        }
        let leverage = match leverage_target {
            Some(target) => {
                let call = OkxExecutionCodec::get_leverage(target).map_err(codec_failure)?;
                let body = self.read_call(caller, &call).await?;
                Some(
                    OkxExecutionResponseDecoder::decode_leverage(target, &body)
                        .map_err(read_decode_failure)?,
                )
            }
            None => None,
        };
        Ok(ObservedConfiguration {
            configuration: v1::OkxAccountConfiguration {
                account: Some(self.account.clone()),
                futures_mode: decoded.futures_mode,
                net_position_mode: decoded.net_position_mode,
                leverage_target: leverage_target.cloned(),
                leverage,
                observed_at: Some(producer_timestamp().map_err(|failure| *failure)?),
            },
            account_level: decoded.account_level,
            trading_enabled: decoded.trading_enabled,
        })
    }

    async fn read_call(
        &self,
        caller: &str,
        call: &OkxRestCall,
    ) -> Result<Vec<u8>, v1::OperationFailure> {
        let origin =
            RestOrigin::from_url(self.client.base_url(call)).map_err(read_authority_failure)?;
        let mut transport_permit = self
            .authority
            .acquire_authenticated_transport(&origin, AuthenticatedTransportRequestKind::ReadOnly)
            .map_err(read_authority_failure)?;
        let permit = self
            .authority
            .acquire_authenticated(
                caller,
                call.work_class(),
                &self.account,
                call.market_type(),
                1,
            )
            .map_err(read_authority_failure)?;
        let mut result = self.client.request(call).await;
        drop(permit);
        observe_okx_transport(&mut transport_permit, &mut result)
            .map_err(read_authority_failure)?;
        self.observe_upstream_throttle(call, &result);
        result
            .map(|response| response.body)
            .map_err(read_client_failure)
    }

    async fn dispatch_mutation(&self, caller: &str, call: &OkxRestCall) -> MutationDispatch {
        let origin = match RestOrigin::from_url(self.client.base_url(call)) {
            Ok(origin) => origin,
            Err(error) => {
                return MutationDispatch::Rejected(Box::new(mutation_authority_failure(error)));
            }
        };
        let mut transport_permit = match self
            .authority
            .acquire_authenticated_transport(&origin, AuthenticatedTransportRequestKind::Mutation)
        {
            Ok(permit) => permit,
            Err(error) => {
                return MutationDispatch::Rejected(Box::new(mutation_authority_failure(error)));
            }
        };
        let permit = match self.authority.acquire_authenticated(
            caller,
            call.work_class(),
            &self.account,
            call.market_type(),
            1,
        ) {
            Ok(permit) => permit,
            Err(error) => {
                return MutationDispatch::Rejected(Box::new(mutation_authority_failure(error)));
            }
        };
        let mut result = self.client.request(call).await;
        drop(permit);
        if let Err(error) = observe_okx_transport(&mut transport_permit, &mut result) {
            return MutationDispatch::Rejected(Box::new(mutation_authority_failure(error)));
        }
        self.observe_upstream_throttle(call, &result);
        match result {
            Ok(_) => MutationDispatch::Acknowledged,
            Err(OkxRestClientError::Transport {
                maybe_sent: true, ..
            })
            | Err(OkxRestClientError::InvalidResponse)
            | Err(OkxRestClientError::ResponseTooLarge) => MutationDispatch::Indeterminate,
            Err(OkxRestClientError::Api(failure))
                if failure.mutation_acceptance_may_be_ambiguous()
                    || failure.kind == OkxFailureKind::IdempotentSuccess =>
            {
                MutationDispatch::Indeterminate
            }
            Err(error) => MutationDispatch::Rejected(Box::new(mutation_client_failure(error))),
        }
    }

    fn observe_upstream_throttle(
        &self,
        call: &OkxRestCall,
        result: &Result<crate::venue_registry::okx::OkxRawResponse, OkxRestClientError>,
    ) {
        let Err(OkxRestClientError::Api(failure)) = result else {
            return;
        };
        if !matches!(
            failure.kind,
            OkxFailureKind::RateLimited | OkxFailureKind::IpRestricted
        ) {
            return;
        }
        let retry_after = Duration::from_secs(failure.retry_after_s.unwrap_or(1).max(1));
        let Ok(origin) = RestOrigin::from_url(self.client.base_url(call)) else {
            return;
        };
        if let Some(seconds) = failure.retry_after_s {
            if let Err(error) = self.authority.record_venue_deferral(
                &origin,
                &self.account,
                call.market_type(),
                Duration::from_secs(seconds),
                &failure.deferral_evidence(),
            ) {
                tracing::warn!(%error, "failed to record OKX administration's own deferral");
            }
        }
        if let Err(error) = self.authority.throttle_authenticated_scope(
            &self.account,
            call.market_type(),
            retry_after,
        ) {
            tracing::warn!(%error, "failed to teach OKX administration throttling to REST authority");
        }
    }
}

fn observe_okx_transport(
    permit: &mut crate::AuthenticatedTransportPermit,
    result: &mut Result<crate::venue_registry::okx::OkxRawResponse, OkxRestClientError>,
) -> Result<(), RestAuthorityError> {
    match result {
        Ok(_) | Err(OkxRestClientError::Api(_)) => permit.observe_decoded_reply(),
        Err(OkxRestClientError::Transport {
            phase, incident, ..
        }) => {
            *incident = Some(Box::new(permit.observe_failure(*phase)?));
            Ok(())
        }
        Err(OkxRestClientError::InvalidResponse) | Err(OkxRestClientError::ResponseTooLarge) => {
            permit.observe_failure(
                crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
            )?;
            Ok(())
        }
        Err(OkxRestClientError::Request(_)) => Ok(()),
    }
}

fn mutation_call(
    action: v1::OkxAccountAdminAction,
    request: &v1::ApplyOkxAccountConfigurationRequest,
) -> Result<OkxRestCall, Box<v1::OperationFailure>> {
    match action {
        v1::OkxAccountAdminAction::SetFuturesMode => {
            Ok(OkxExecutionCodec::set_account_futures_mode())
        }
        v1::OkxAccountAdminAction::SetNetPositionMode => {
            Ok(OkxExecutionCodec::set_net_position_mode())
        }
        v1::OkxAccountAdminAction::SetLeverage => {
            let target = request.leverage_target.as_ref().ok_or_else(|| {
                Box::new(codec_failure(OkxExecutionCodecError::MissingField(
                    "leverage_target",
                )))
            })?;
            let instrument = target.instrument.as_ref().ok_or_else(|| {
                Box::new(codec_failure(OkxExecutionCodecError::MissingField(
                    "instrument",
                )))
            })?;
            let margin_mode = v1::MarginMode::try_from(target.margin_mode).map_err(|_| {
                Box::new(codec_failure(OkxExecutionCodecError::Unsupported(
                    "unknown margin mode",
                )))
            })?;
            OkxExecutionCodec::set_leverage(
                instrument,
                request.leverage.unwrap_or_default(),
                margin_mode,
            )
            .map_err(|error| Box::new(codec_failure(error)))
        }
        v1::OkxAccountAdminAction::Unspecified => Err(Box::new(codec_failure(
            OkxExecutionCodecError::Unsupported("unspecified administration action"),
        ))),
    }
}

fn action_satisfied(
    action: v1::OkxAccountAdminAction,
    leverage: Option<u32>,
    observed: &v1::OkxAccountConfiguration,
) -> bool {
    match action {
        v1::OkxAccountAdminAction::SetFuturesMode => observed.futures_mode,
        v1::OkxAccountAdminAction::SetNetPositionMode => observed.net_position_mode,
        v1::OkxAccountAdminAction::SetLeverage => {
            leverage.is_some() && observed.leverage == leverage
        }
        v1::OkxAccountAdminAction::Unspecified => false,
    }
}

fn producer_timestamp() -> Result<v1::Timestamp, Box<v1::OperationFailure>> {
    let epoch_value = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .ok_or_else(|| {
            Box::new(retryable_failure(problem(
                ADMINISTRATION_ERROR_BASE + 23,
                v1::ProblemCategory::Dependency,
                "EXI producer clock is unavailable",
                "the OKX configuration observation cannot be timestamped authoritatively",
                v1::RetryDisposition::Retryable,
            )))
        })?;
    Ok(v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Producer as i32,
    })
}

fn read_authority_failure(error: RestAuthorityError) -> v1::OperationFailure {
    match error {
        RestAuthorityError::VenueDeferred { deferral } => throttled_failure(
            problem(
                ADMINISTRATION_ERROR_BASE + 5,
                v1::ProblemCategory::RateLimit,
                "OKX administration read was deferred by the venue",
                &deferral.venue_evidence,
                v1::RetryDisposition::Retryable,
            ),
            deferral.remaining(Instant::now()),
        ),
        RestAuthorityError::RateLimited { retry_after } => throttled_failure(
            problem(
                ADMINISTRATION_ERROR_BASE + 5,
                v1::ProblemCategory::RateLimit,
                "OKX administration read was throttled",
                "the bounded EXI REST authority has no current capacity",
                v1::RetryDisposition::Retryable,
            ),
            retry_after,
        ),
        _ => retryable_failure(problem(
            ADMINISTRATION_ERROR_BASE + 6,
            v1::ProblemCategory::Dependency,
            "OKX administration read could not be scheduled",
            "the bounded EXI REST authority rejected the read before dispatch",
            v1::RetryDisposition::Retryable,
        )),
    }
}

fn mutation_authority_failure(error: RestAuthorityError) -> v1::OperationFailure {
    match error {
        RestAuthorityError::VenueDeferred { deferral } => throttled_failure(
            problem(
                ADMINISTRATION_ERROR_BASE + 7,
                v1::ProblemCategory::RateLimit,
                "OKX administration mutation was deferred by the venue",
                &deferral.venue_evidence,
                v1::RetryDisposition::Retryable,
            ),
            deferral.remaining(Instant::now()),
        ),
        RestAuthorityError::RateLimited { retry_after } => throttled_failure(
            problem(
                ADMINISTRATION_ERROR_BASE + 7,
                v1::ProblemCategory::RateLimit,
                "OKX administration mutation was throttled",
                "the mutation was not dispatched",
                v1::RetryDisposition::Retryable,
            ),
            retry_after,
        ),
        _ => retryable_failure(problem(
            ADMINISTRATION_ERROR_BASE + 8,
            v1::ProblemCategory::Dependency,
            "OKX administration mutation could not be scheduled",
            "the mutation was not dispatched",
            v1::RetryDisposition::Retryable,
        )),
    }
}

fn read_client_failure(error: OkxRestClientError) -> v1::OperationFailure {
    match error {
        OkxRestClientError::Api(failure) => match failure.kind {
            OkxFailureKind::Authentication | OkxFailureKind::IpRestricted => {
                authentication_failure(problem(
                    ADMINISTRATION_ERROR_BASE + 9,
                    v1::ProblemCategory::Capability,
                    "OKX administration authentication failed",
                    "OKX rejected the configured credential or source IP",
                    v1::RetryDisposition::Terminal,
                ))
            }
            OkxFailureKind::RateLimited => throttled_failure(
                problem(
                    ADMINISTRATION_ERROR_BASE + 10,
                    v1::ProblemCategory::RateLimit,
                    "OKX administration read was throttled upstream",
                    "OKX refused the read under its current rate limit",
                    v1::RetryDisposition::Retryable,
                ),
                Duration::from_secs(failure.retry_after_s.unwrap_or(1).max(1)),
            ),
            OkxFailureKind::RetryableUpstream | OkxFailureKind::UpstreamUnknown => {
                retryable_failure(problem(
                    ADMINISTRATION_ERROR_BASE + 11,
                    v1::ProblemCategory::Upstream,
                    "OKX administration read failed upstream",
                    "the authoritative OKX configuration could not be read",
                    v1::RetryDisposition::Retryable,
                ))
            }
            _ => terminal_failure(problem(
                ADMINISTRATION_ERROR_BASE + 12,
                v1::ProblemCategory::Upstream,
                "OKX administration read was rejected",
                "OKX terminally rejected the configuration read",
                v1::RetryDisposition::Terminal,
            )),
        },
        OkxRestClientError::Transport { .. }
        | OkxRestClientError::InvalidResponse
        | OkxRestClientError::ResponseTooLarge => retryable_failure(problem(
            ADMINISTRATION_ERROR_BASE + 13,
            v1::ProblemCategory::Upstream,
            "OKX administration read has no authoritative response",
            "transport or response validation failed",
            v1::RetryDisposition::Retryable,
        )),
        OkxRestClientError::Request(_) => terminal_failure(problem(
            ADMINISTRATION_ERROR_BASE + 14,
            v1::ProblemCategory::Internal,
            "OKX administration request construction failed",
            "EXI could not construct the signed configuration read",
            v1::RetryDisposition::Terminal,
        )),
    }
}

fn mutation_client_failure(error: OkxRestClientError) -> v1::OperationFailure {
    match error {
        OkxRestClientError::Transport {
            maybe_sent: false, ..
        } => retryable_failure(problem(
            ADMINISTRATION_ERROR_BASE + 15,
            v1::ProblemCategory::Upstream,
            "OKX administration mutation was not sent",
            "the connection failed before the request could be sent",
            v1::RetryDisposition::Retryable,
        )),
        OkxRestClientError::Api(failure) => match failure.kind {
            OkxFailureKind::Authentication | OkxFailureKind::IpRestricted => {
                authentication_failure(problem(
                    ADMINISTRATION_ERROR_BASE + 16,
                    v1::ProblemCategory::Capability,
                    "OKX administration authentication failed",
                    "OKX rejected the configured credential or source IP",
                    v1::RetryDisposition::Terminal,
                ))
            }
            OkxFailureKind::RateLimited => throttled_failure(
                problem(
                    ADMINISTRATION_ERROR_BASE + 17,
                    v1::ProblemCategory::RateLimit,
                    "OKX administration mutation was throttled upstream",
                    "OKX rejected the mutation without applying it",
                    v1::RetryDisposition::Retryable,
                ),
                Duration::from_secs(failure.retry_after_s.unwrap_or(1).max(1)),
            ),
            _ => terminal_failure(problem(
                ADMINISTRATION_ERROR_BASE + 18,
                v1::ProblemCategory::Upstream,
                "OKX administration mutation was rejected",
                "OKX returned a terminal mutation rejection",
                v1::RetryDisposition::Terminal,
            )),
        },
        OkxRestClientError::Request(_) => terminal_failure(problem(
            ADMINISTRATION_ERROR_BASE + 19,
            v1::ProblemCategory::Internal,
            "OKX administration request construction failed",
            "EXI could not construct the signed mutation",
            v1::RetryDisposition::Terminal,
        )),
        OkxRestClientError::Transport {
            maybe_sent: true, ..
        }
        | OkxRestClientError::InvalidResponse
        | OkxRestClientError::ResponseTooLarge => {
            unreachable!("ambiguous mutation failures are handled before definite classification")
        }
    }
}

fn codec_failure(error: OkxExecutionCodecError) -> v1::OperationFailure {
    terminal_failure(problem(
        ADMINISTRATION_ERROR_BASE + 20,
        v1::ProblemCategory::InvalidArgument,
        "invalid OKX administration request",
        &error.to_string(),
        v1::RetryDisposition::Terminal,
    ))
}

fn read_decode_failure(error: OkxResponseError) -> v1::OperationFailure {
    retryable_failure(problem(
        ADMINISTRATION_ERROR_BASE + 21,
        v1::ProblemCategory::Upstream,
        "OKX administration response was not authoritative",
        &error.to_string(),
        v1::RetryDisposition::Retryable,
    ))
}

fn throttled_failure(problem: v1::Problem, retry_after: Duration) -> v1::OperationFailure {
    v1::OperationFailure {
        failure: Some(v1::operation_failure::Failure::Throttled(
            v1::ThrottledFailure {
                problem: Some(problem),
                retry_after: Some(v1::Duration {
                    duration_value: retry_after.as_secs().max(1),
                    unit: v1::TimeUnit::Seconds as i32,
                }),
            },
        )),
    }
}

#[derive(Debug, thiserror::Error)]
enum NativeAdministrationBuildError {
    #[error("OKX administration HTTP client construction failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("OKX administration request construction failed: {0}")]
    Request(#[from] super::OkxRequestError),
    #[error("OKX administration requires the native account UID from its credential form")]
    MissingNativeAccount,
}

pub struct AdministrationAdapter {
    okx: Option<OkxAdministration>,
}

impl AdministrationAdapter {
    fn build(
        configuration: Option<(&crate::VenueConfig, RestAuthority)>,
    ) -> Result<Self, NativeAdministrationBuildError> {
        let Some((venue, authority)) = configuration else {
            return Ok(Self { okx: None });
        };
        let (Some(credentials), Some(account)) =
            (venue.credentials.as_ref(), venue.account_identity())
        else {
            return Ok(Self { okx: None });
        };
        let http = venue.http.client()?;
        let client = OkxRestClient::new(http, venue.endpoints(), credentials)?;
        Ok(Self {
            okx: Some(OkxAdministration {
                client,
                authority,
                account,
                venue_account_id: venue
                    .account
                    .as_ref()
                    .and_then(|account| account.venue_account_id.clone())
                    .ok_or(NativeAdministrationBuildError::MissingNativeAccount)?,
                mutation_lock: Mutex::new(()),
            }),
        })
    }

    fn configured_okx(
        &self,
        requested: Option<&v1::AccountIdentity>,
    ) -> Result<&OkxAdministration, Box<v1::OperationFailure>> {
        let okx = self
            .okx
            .as_ref()
            .ok_or_else(OkxAdministration::not_configured)?;
        // An empty UID names the account this owner serves; the runtime
        // selects an owner for it only while the venue serves one account.
        let declared = requested.is_some_and(|account| {
            account.venue == okx.account.venue
                && (account.account_uid.is_empty()
                    || account.account_uid == okx.account.account_uid)
        });
        if !declared {
            return Err(OkxAdministration::account_outside_scope());
        }
        Ok(okx)
    }
}

pub fn administration(
    configuration: Option<(&crate::VenueConfig, RestAuthority)>,
) -> Result<
    Option<Box<dyn crate::venue::administration_seam::VenueAdministration>>,
    crate::venue::administration_seam::AdministrationBuildError,
> {
    AdministrationAdapter::build(configuration)
        .map(|adapter| {
            Some(Box::new(adapter)
                as Box<
                    dyn crate::venue::administration_seam::VenueAdministration,
                >)
        })
        .map_err(crate::venue::administration_seam::AdministrationBuildError::native)
}

pub fn account_configuration(
    configuration: Option<(&crate::VenueConfig, RestAuthority)>,
) -> Result<
    Option<Box<dyn crate::venue::administration_seam::VenueAccountConfiguration>>,
    crate::venue::administration_seam::AdministrationBuildError,
> {
    AdministrationAdapter::build(configuration)
        .map(|adapter| {
            Some(Box::new(adapter)
                as Box<
                    dyn crate::venue::administration_seam::VenueAccountConfiguration,
                >)
        })
        .map_err(crate::venue::administration_seam::AdministrationBuildError::native)
}

impl crate::venue::administration_seam::VenueAccountConfiguration for AdministrationAdapter {
    fn read_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::GetAccountConfigurationRequest,
    ) -> crate::venue::execution_seam::VenueFuture<'a, v1::GetAccountConfigurationResult> {
        Box::pin(async move {
            use v1::get_account_configuration_result::Outcome;

            let read = async {
                let scope = request.account_scope.as_ref().expect("validated scope");
                let okx = self
                    .configured_okx(scope.account.as_ref())
                    .map_err(|e| *e)?;
                let observed = okx.read_configuration(caller, None).await?.configuration;
                Ok(v1::AccountConfiguration {
                    account_scope: request.account_scope.clone(),
                    instrument: request.instrument.clone(),
                    position_mode: Some(if observed.net_position_mode {
                        v1::PositionMode::OneWay as i32
                    } else {
                        v1::PositionMode::Hedge as i32
                    }),
                    position_mode_is_account_wide: Some(true),
                    observed_at: observed.observed_at,
                    // Cross/isolated is selected per order, not an account setting.
                    // https://www.okx.com/docs-v5/trick_en/#cross-isolated-margin-mode
                    source:
                        "GET /api/v5/account/config; margin mode is selected per order by tdMode"
                            .to_owned(),
                    ..Default::default()
                })
            }
            .await;
            v1::GetAccountConfigurationResult {
                outcome: Some(match read {
                    Ok(configuration) => Outcome::Configuration(configuration),
                    Err(failure) => Outcome::Failure(failure),
                }),
            }
        })
    }

    fn apply_account_configuration<'a>(
        &'a self,
        _caller: &'a str,
        _request: &'a v1::ApplyAccountConfigurationRequest,
    ) -> crate::venue::execution_seam::VenueFuture<'a, v1::ApplyAccountConfigurationResult> {
        Box::pin(async {
            v1::ApplyAccountConfigurationResult {
                outcome: Some(v1::apply_account_configuration_result::Outcome::Failure(
                    crate::venue::language::unsupported_failure(
                        v1::ExecutionOperation::DerivativesConfiguration,
                        "OKX neutral account configuration is read-only",
                    ),
                )),
            }
        })
    }
}

impl crate::venue::administration_seam::VenueAdministration for AdministrationAdapter {
    fn read_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::GetOkxAccountConfigurationRequest,
    ) -> crate::venue::execution_seam::VenueFuture<'a, v1::GetOkxAccountConfigurationResult> {
        Box::pin(async move {
            use v1::get_okx_account_configuration_result::Outcome;

            let outcome = match self.configured_okx(request.account.as_ref()) {
                Ok(okx) => match okx
                    .read_configuration(caller, request.leverage_target.as_ref())
                    .await
                {
                    Ok(observed) => Outcome::Configuration(observed.configuration),
                    Err(failure) => Outcome::Failure(failure),
                },
                Err(failure) => Outcome::Failure(*failure),
            };
            v1::GetOkxAccountConfigurationResult {
                outcome: Some(outcome),
            }
        })
    }
    fn apply_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::ApplyOkxAccountConfigurationRequest,
    ) -> crate::venue::execution_seam::VenueFuture<'a, v1::ApplyOkxAccountConfigurationResult> {
        Box::pin(async move {
            use v1::apply_okx_account_configuration_result::Outcome;

            let outcome = match self.configured_okx(request.account.as_ref()) {
                Ok(okx) => match okx.apply(caller, request).await {
                    Ok(configuration) => Outcome::Configuration(configuration),
                    Err(OkxApplyError::Failure(failure)) => Outcome::Failure(failure),
                },
                Err(failure) => Outcome::Failure(*failure),
            };
            v1::ApplyOkxAccountConfigurationResult {
                outcome: Some(outcome),
            }
        })
    }
}
