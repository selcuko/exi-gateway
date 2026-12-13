//! MEXC's account-wide position mode and per-contract margin mode and leverage.
use super::facts::*;
use super::{MexcEndpoint as E, MexcHttpClients, MexcHttpMethod as M, MexcRestCall};
use crate::venue::administration_seam::{AdministrationBuildError, VenueAccountConfiguration};
use crate::venue::dispatch::{
    decode_error, now_ms, plan_error, producer_timestamp_ms, read_failure,
};
use crate::venue::execution_seam::VenueFuture;
use crate::venue::language::{unsupported_failure, CallScope, MutationDispatch};
use crate::{RestAuthority, VenueConfig};
use exi_contract::v1;
use serde_json::Value;
struct Administration {
    clients: MexcHttpClients,
    authority: RestAuthority,
    account: v1::AccountIdentity,
}
pub(super) fn build(
    config: &VenueConfig,
    authority: RestAuthority,
) -> Result<Box<dyn VenueAccountConfiguration>, AdministrationBuildError> {
    Ok(Box::new(Administration {
        clients: MexcHttpClients::with_http(config, reqwest::Client::new())
            .map_err(AdministrationBuildError::native)?,
        authority,
        account: config
            .account_identity()
            .ok_or(AdministrationBuildError::MissingImplementation)?,
    }))
}
impl Administration {
    async fn send(
        &self,
        caller: &str,
        endpoint: E,
        method: M,
        query: Vec<(&str, String)>,
        body: Option<String>,
    ) -> Result<Value, v1::OperationFailure> {
        let mutation = (method == M::Post).then_some(MutationDispatch::RiskIncreasing);
        let call = MexcRestCall::new(endpoint, method, query, body)
            .map_err(|e| read_failure(plan_error(e.to_string(), mutation)))?;
        let body = super::dispatch::send_mexc(
            self.clients.futures(),
            &self.authority,
            CallScope::new(caller, None),
            &self.account,
            &call,
            mutation,
        )
        .await
        .map_err(|error| read_failure(error.into()))?;
        document(&body)
            .map_err(|d| read_failure(decode_error(mutation, Some(&std::io::Error::other(d)))))
    }
    async fn read(
        &self,
        caller: &str,
        r: &v1::GetAccountConfigurationRequest,
    ) -> Result<v1::AccountConfiguration, v1::OperationFailure> {
        if r.account_scope.as_ref().expect("scope").wallet != v1::WalletKind::Futures as i32 {
            return Err(unsupported_failure(
                v1::ExecutionOperation::DerivativesConfiguration,
                "MEXC spot has no derivatives account configuration",
            ));
        }
        let failure = |d: String| read_failure(decode_error(None, Some(&std::io::Error::other(d))));
        let mode = self
            .send(caller, E::FuturesPositionMode, M::Get, Vec::new(), None)
            .await?;
        let mode = text(payload(&mode).map_err(failure)?).map_err(failure)?;
        let mut configuration = v1::AccountConfiguration {
            account_scope: r.account_scope.clone(),
            instrument: r.instrument.clone(),
            position_mode: Some(match mode.as_str() {
                "1" => v1::PositionMode::Hedge as i32,
                "2" => v1::PositionMode::OneWay as i32,
                _ => return Err(failure("MEXC position mode is not 1 or 2".to_owned())),
            }),
            position_mode_is_account_wide: Some(true),
            source: E::FuturesPositionMode.path().to_owned(),
            ..Default::default()
        };
        if let Some(i) = &r.instrument {
            let answer = self
                .send(
                    caller,
                    E::FuturesLeverage,
                    M::Get,
                    vec![(
                        "symbol",
                        super::coverage::native_symbol(i).map_err(failure)?,
                    )],
                    None,
                )
                .await?;
            for row in rows(payload(&answer).map_err(failure)?).map_err(failure)? {
                // https://www.mexc.com/api-docs/futures/account-and-trading-endpoints/get-position-leverage-multipliers
                let margin_mode = match integer(row, "openType").map_err(failure)? {
                    1 => v1::MarginMode::Isolated as i32,
                    2 => v1::MarginMode::Cross as i32,
                    _ => return Err(failure("MEXC openType is not 1 or 2".to_owned())),
                };
                if configuration
                    .margin_mode
                    .is_some_and(|mode| mode != margin_mode)
                {
                    return Err(unsupported_failure(
                        v1::ExecutionOperation::DerivativesConfiguration,
                        "MEXC position sides have distinct margin modes; the account configuration has one margin mode",
                    ));
                }
                configuration.margin_mode = Some(margin_mode);
                configuration.margin_mode_is_account_wide = Some(false);
                let leverage = amount(row, "leverage").map_err(failure)?;
                match integer(row, "positionType").map_err(failure)? {
                    1 => configuration.long_leverage = Some(leverage),
                    2 => configuration.short_leverage = Some(leverage),
                    _ => {
                        return Err(failure(
                            "MEXC leverage row has an unknown position side".to_owned(),
                        ))
                    }
                }
            }
            configuration.source.push_str("; ");
            configuration.source.push_str(E::FuturesLeverage.path());
        }
        configuration.observed_at =
            Some(producer_timestamp_ms(now_ms(None).map_err(read_failure)?));
        Ok(configuration)
    }
    async fn apply(
        &self,
        caller: &str,
        r: &v1::ApplyAccountConfigurationRequest,
    ) -> Result<v1::AccountConfigurationAcknowledgement, v1::OperationFailure> {
        let fail = |operation: v1::ExecutionOperation, detail: &str| {
            unsupported_failure(operation, detail)
        };
        if r.account_scope.as_ref().expect("scope").wallet != v1::WalletKind::Futures as i32 {
            return Err(fail(
                v1::ExecutionOperation::DerivativesConfiguration,
                "MEXC spot has no derivatives account configuration",
            ));
        }
        let failure = |d: String| {
            read_failure(decode_error(
                Some(MutationDispatch::RiskIncreasing),
                Some(&std::io::Error::other(d)),
            ))
        };
        let instrument=match r.setting.as_ref().expect("validated setting") {
            v1::apply_account_configuration_request::Setting::PositionMode(setting)=>{
                if setting.instrument.is_some(){return Err(fail(
                    v1::ExecutionOperation::DerivativesConfiguration,
                    "MEXC position mode is account-wide; an instrument setting cannot be honored",
                ));}
                let mode=match v1::PositionMode::try_from(setting.position_mode){Ok(v1::PositionMode::Hedge)=>1,Ok(v1::PositionMode::OneWay)=>2,_=>unreachable!("validated mode")};
                let response=self.send(caller,E::FuturesChangePositionMode,M::Post,Vec::new(),Some(serde_json::json!({"positionMode":mode}).to_string())).await?;
                super::coverage::check_success(&response).map_err(failure)?;None
            }
            v1::apply_account_configuration_request::Setting::Leverage(setting)=>{
                let i=setting.instrument.as_ref().expect("validated instrument");
                let response=self.send(caller,E::FuturesPositionOpen,M::Get,vec![("symbol",super::coverage::native_symbol(i).map_err(failure)?)],None).await?;
                let positions=rows(payload(&response).map_err(failure)?).map_err(failure)?;
                let sides = positions.iter().map(|row| integer(row,"positionType")).collect::<Result<Vec<_>,_>>().map_err(failure)?;
                if !sides.contains(&1) || !sides.contains(&2) { return Err(fail(
                    v1::ExecutionOperation::SetLeverage,
                    "MEXC's two-sided leverage setting needs both native position targets; an absent position requires an openType that this setting does not select",
                )); }

                // Build every body before the first mutation so an unsupported target makes no change.
                let bodies=positions.iter().map(|row|{let leverage=match integer(row,"positionType").map_err(failure)?{1=>setting.long_leverage.as_ref().expect("long leverage"),2=>setting.short_leverage.as_ref().expect("short leverage"),_=>return Err(failure("MEXC position side is unknown".to_owned()))};Ok(serde_json::json!({"positionId":field(row,"positionId").map_err(failure)?.clone(),"leverage":serde_json::from_str::<Value>(&crate::venue::format_venue_decimal(leverage).map_err(|e|failure(e.to_string()))?).map_err(|e|failure(e.to_string()))?}).to_string())}).collect::<Result<Vec<_>,v1::OperationFailure>>()?;
                for body in bodies {let response=self.send(caller,E::FuturesChangeLeverage,M::Post,Vec::new(),Some(body)).await?;super::coverage::check_success(&response).map_err(failure)?;}
                Some(i.clone())
            }
            v1::apply_account_configuration_request::Setting::MarginMode(_)=>return Err(fail(
                    v1::ExecutionOperation::SetMarginModel,
                    "MEXC has no native margin-mode configuration route; openType belongs to an order, and change_margin moves position margin",
                )),
        };
        Ok(v1::AccountConfigurationAcknowledgement {
            account_scope: r.account_scope.clone(),
            instrument,
            observed_at: Some(producer_timestamp_ms(now_ms(None).map_err(read_failure)?)),
            venue_code: Some("0".to_owned()),
            venue_message: None,
        })
    }
}
impl VenueAccountConfiguration for Administration {
    fn read_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        r: &'a v1::GetAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::GetAccountConfigurationResult> {
        Box::pin(async move {
            v1::GetAccountConfigurationResult {
                outcome: Some(match self.read(caller, r).await {
                    Ok(c) => v1::get_account_configuration_result::Outcome::Configuration(c),
                    Err(f) => v1::get_account_configuration_result::Outcome::Failure(f),
                }),
            }
        })
    }
    fn apply_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        r: &'a v1::ApplyAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::ApplyAccountConfigurationResult> {
        Box::pin(async move {
            v1::ApplyAccountConfigurationResult {
                outcome: Some(match self.apply(caller, r).await {
                    Ok(a) => v1::apply_account_configuration_result::Outcome::Acknowledged(a),
                    Err(f) => v1::apply_account_configuration_result::Outcome::Failure(f),
                }),
            }
        })
    }
}
