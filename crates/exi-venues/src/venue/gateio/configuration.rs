use super::protocol::{self as p, Error};
use super::response as r;
use super::rest::{Client, Plan};
use crate::venue::administration_seam::{AdministrationBuildError, VenueAccountConfiguration};
use crate::venue::dispatch::read_failure;
use crate::venue::execution_seam::VenueFuture;
use crate::venue::language::{CallScope, MutationDispatch};
use crate::venue::RawObject;
use crate::{RestAuthority, VenueConfig};
use exi_contract::v1;
use reqwest::Method;
use serde_json::json;

struct Configuration {
    client: Client,
}
pub fn build(
    config: &VenueConfig,
    authority: RestAuthority,
) -> Result<Box<dyn VenueAccountConfiguration>, AdministrationBuildError> {
    let http = config
        .http
        .client()
        .map_err(AdministrationBuildError::native)?;
    Ok(Box::new(Configuration {
        client: super::execution::client(config, http, authority)
            .map_err(AdministrationBuildError::native)?,
    }))
}
impl Configuration {
    async fn read(
        &self,
        caller: &str,
        request: &v1::GetAccountConfigurationRequest,
    ) -> Result<v1::AccountConfiguration, v1::OperationFailure> {
        let failed = super::execution::failed(v1::ExecutionOperation::DerivativesConfiguration);
        let scope = request
            .account_scope
            .as_ref()
            .expect("typed configuration scope");
        let account = scope.account.as_ref().expect("served account");
        if scope.wallet != v1::WalletKind::Futures as i32 {
            return Err(read_failure(failed(
                Error::Unavailable("Gate has no spot derivatives configuration"),
                None,
            )));
        }
        let row: RawObject = p::decode(
            &self
                .client
                .send(
                    CallScope::new(caller, None),
                    account,
                    &Plan::get(v1::MarketType::Futures, "/api/v4/futures/usdt/accounts"),
                    None,
                )
                .await
                .map_err(read_failure)?,
        )
        .map_err(|e| read_failure(failed(e, None)))?;
        if p::optional::<bool>(&row, "enable_credit").map_err(|e| read_failure(failed(e, None)))?
            == Some(true)
        {
            return Err(read_failure(failed(
                Error::Unavailable("Gate unified credit account mode is excluded by O9"),
                None,
            )));
        }
        let mode = p::text(&row, "position_mode").map_err(|e| read_failure(failed(e, None)))?;
        let mode = match mode.as_str() {
            "single" => v1::PositionMode::OneWay,
            "dual" => v1::PositionMode::Hedge,
            _ => {
                return Err(read_failure(failed(
                    Error::Unavailable("Gate split-position mode is outside the admitted lane"),
                    None,
                )))
            }
        };
        let mut result = v1::AccountConfiguration {
            account_scope: Some(scope.clone()),
            instrument: request.instrument.clone(),
            position_mode: Some(mode as i32),
            position_mode_is_account_wide: Some(true),
            observed_at: Some(p::observed()),
            source: "/api/v4/futures/usdt/accounts".to_owned(),
            ..Default::default()
        };
        if let Some(instrument) = &request.instrument {
            let native =
                p::private_instrument(instrument).map_err(|e| read_failure(failed(e, None)))?;
            let dual = mode == v1::PositionMode::Hedge;
            let plan = Plan::get(
                v1::MarketType::Futures,
                p::path(
                    &native,
                    &format!(
                        "{}positions/{}",
                        if dual { "dual_comp/" } else { "" },
                        native.native_symbol
                    ),
                ),
            );
            let body = self
                .client
                .send(CallScope::new(caller, None), account, &plan, None)
                .await
                .map_err(read_failure)?;
            let rows: Vec<RawObject> = if dual {
                p::decode(&body)
            } else {
                p::decode(&body).map(|r| vec![r])
            }
            .map_err(|e| read_failure(failed(e, None)))?;
            for row in rows {
                let position =
                    super::response::position(&row).map_err(|e| read_failure(failed(e, None)))?;
                if let Some(mode) = result.margin_mode {
                    if position.margin_mode != Some(mode) {
                        return Err(read_failure(failed(Error::Unavailable("hedge sides have distinct margin modes that this configuration cannot combine"),None)));
                    }
                }
                result.margin_mode = position.margin_mode;
                result.margin_mode_is_account_wide = Some(false);
                match v1::PositionSide::try_from(position.position_side).expect("decoded side") {
                    v1::PositionSide::Long => result.long_leverage = position.leverage_value,
                    v1::PositionSide::Short => result.short_leverage = position.leverage_value,
                    v1::PositionSide::OneWay => {
                        result.long_leverage = position.leverage_value.clone();
                        result.short_leverage = position.leverage_value;
                    }
                    v1::PositionSide::Unspecified => unreachable!("decoded side"),
                }
            }
            result.source = plan.path;
        }
        Ok(result)
    }
    async fn apply(
        &self,
        caller: &str,
        request: &v1::ApplyAccountConfigurationRequest,
    ) -> Result<v1::AccountConfigurationAcknowledgement, v1::OperationFailure> {
        let failed = super::execution::failed(v1::ExecutionOperation::DerivativesConfiguration);
        let scope = request
            .account_scope
            .as_ref()
            .expect("typed configuration scope");
        let account = scope.account.as_ref().expect("served account");
        if scope.wallet != v1::WalletKind::Futures as i32 {
            return Err(read_failure(failed(
                Error::Unavailable("Gate has no spot derivatives configuration"),
                None,
            )));
        }
        let mut instrument = None;
        let plan = match request.setting.as_ref().expect("typed setting") {
            v1::apply_account_configuration_request::Setting::PositionMode(setting) => {
                if setting.instrument.is_some() {
                    return Err(read_failure(failed(
                        Error::Unavailable("Gate position mode is account-wide"),
                        None,
                    )));
                }
                let mode =
                    match v1::PositionMode::try_from(setting.position_mode).expect("typed mode") {
                        v1::PositionMode::OneWay => "single",
                        v1::PositionMode::Hedge => "dual",
                        _ => unreachable!("typed mode"),
                    };
                let mut plan = Plan::write(
                    v1::MarketType::Futures,
                    Method::POST,
                    "/api/v4/futures/usdt/set_position_mode",
                    None,
                );
                plan.query
                    .push(("position_mode".to_owned(), mode.to_owned()));
                plan
            }
            v1::apply_account_configuration_request::Setting::MarginMode(setting) => {
                let identity = setting.instrument.as_ref().ok_or_else(|| {
                    read_failure(failed(
                        Error::Unavailable("Gate margin mode requires an instrument"),
                        None,
                    ))
                })?;
                instrument = Some(identity.clone());
                let native =
                    p::private_instrument(identity).map_err(|e| read_failure(failed(e, None)))?;
                let mode = match v1::MarginMode::try_from(setting.margin_mode)
                    .expect("typed margin mode")
                {
                    v1::MarginMode::Cross => "CROSS",
                    v1::MarginMode::Isolated => "ISOLATED",
                    _ => unreachable!("typed margin mode"),
                };
                Plan::write(
                    v1::MarketType::Futures,
                    Method::POST,
                    p::path(&native, "positions/cross_mode"),
                    Some(json!({"contract":native.native_symbol,"mode":mode})),
                )
            }
            v1::apply_account_configuration_request::Setting::Leverage(setting) => {
                let identity = setting
                    .instrument
                    .as_ref()
                    .expect("typed leverage instrument");
                instrument = Some(identity.clone());
                if setting.long_leverage != setting.short_leverage {
                    return Err(read_failure(failed(
                        Error::Unavailable(
                            "Gate's classic native leverage endpoint sets both sides together",
                        ),
                        None,
                    )));
                }
                let native =
                    p::private_instrument(identity).map_err(|e| read_failure(failed(e, None)))?;
                let current = self
                    .read(
                        caller,
                        &v1::GetAccountConfigurationRequest {
                            context: None,
                            account_scope: request.account_scope.clone(),
                            instrument: setting.instrument.clone(),
                        },
                    )
                    .await?;
                let mut plan = Plan::write(
                    v1::MarketType::Futures,
                    Method::POST,
                    p::path(
                        &native,
                        &format!(
                            "{}positions/{}/leverage",
                            if current.position_mode == Some(v1::PositionMode::Hedge as i32) {
                                "dual_comp/"
                            } else {
                                ""
                            },
                            native.native_symbol
                        ),
                    ),
                    None,
                );
                let leverage = r::format(setting.long_leverage.as_ref().expect("typed leverage"))
                    .map_err(|e| read_failure(failed(e, None)))?;
                if current.margin_mode == Some(v1::MarginMode::Cross as i32) {
                    plan.query.push(("leverage".to_owned(), "0".to_owned()));
                    plan.query
                        .push(("cross_leverage_limit".to_owned(), leverage));
                } else {
                    plan.query.push(("leverage".to_owned(), leverage));
                }
                plan
            }
        };
        self.client
            .send(
                CallScope::new(caller, None),
                account,
                &plan,
                Some(MutationDispatch::RiskIncreasing),
            )
            .await
            .map_err(read_failure)?;
        Ok(v1::AccountConfigurationAcknowledgement {
            account_scope: Some(scope.clone()),
            instrument,
            observed_at: Some(p::observed()),
            venue_code: None,
            venue_message: None,
        })
    }
}
impl VenueAccountConfiguration for Configuration {
    fn read_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::GetAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::GetAccountConfigurationResult> {
        Box::pin(async move {
            v1::GetAccountConfigurationResult {
                outcome: Some(match self.read(caller, request).await {
                    Ok(value) => {
                        v1::get_account_configuration_result::Outcome::Configuration(value)
                    }
                    Err(failure) => v1::get_account_configuration_result::Outcome::Failure(failure),
                }),
            }
        })
    }
    fn apply_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::ApplyAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::ApplyAccountConfigurationResult> {
        Box::pin(async move {
            v1::ApplyAccountConfigurationResult {
                outcome: Some(match self.apply(caller, request).await {
                    Ok(value) => {
                        v1::apply_account_configuration_result::Outcome::Acknowledged(value)
                    }
                    Err(failure) => {
                        v1::apply_account_configuration_result::Outcome::Failure(failure)
                    }
                }),
            }
        })
    }
}
