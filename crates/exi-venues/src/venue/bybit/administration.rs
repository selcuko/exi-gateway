//! Linear configuration at Bybit's declared account or symbol scope.

use super::{
    BybitEndpoint, BybitHttpMethod, BybitParameterValue as Parameter, BybitRestCall,
    BybitRestClient, BybitScheduledRestClient,
};
use crate::venue::administration_seam::{AdministrationBuildError, VenueAccountConfiguration};
use crate::venue::dispatch::{
    decode_error, now_ms, plan_error, producer_timestamp_ms, read_failure,
};
use crate::venue::execution_seam::VenueFuture;
use crate::venue::language::MutationDispatch;
use crate::venue::{format_venue_decimal, parse_venue_decimal};
use crate::{RestAuthority, RestWorkClass, VenueConfig};
use exi_contract::{v1, ValidateContract};
use serde_json::Value;

struct Administration {
    client: BybitRestClient,
    authority: RestAuthority,
    account: v1::AccountIdentity,
}

pub fn build(
    config: &VenueConfig,
    authority: RestAuthority,
) -> Result<Box<dyn VenueAccountConfiguration>, AdministrationBuildError> {
    let account = config
        .account_identity()
        .ok_or(AdministrationBuildError::MissingImplementation)?;
    let credentials = config
        .credentials
        .as_ref()
        .ok_or(AdministrationBuildError::MissingImplementation)?;
    let client = BybitRestClient::new(
        reqwest::Client::new(),
        config.endpoints().clone(),
        credentials,
        config.http.spot_receive_window_ms,
    )
    .map_err(AdministrationBuildError::native)?;
    Ok(Box::new(Administration {
        client,
        authority,
        account,
    }))
}

impl Administration {
    async fn request(
        &self,
        caller: &str,
        call: &BybitRestCall,
        mutation: bool,
    ) -> Result<Value, v1::OperationFailure> {
        let body =
            BybitScheduledRestClient::new(self.client.clone(), self.authority.clone(), caller)
                .request(&self.account, call)
                .await
                .map_err(|e| {
                    read_failure(super::dispatch::bybit_error(
                        e,
                        mutation.then_some(MutationDispatch::RiskIncreasing),
                    ))
                })?
                .body;
        serde_json::from_slice(&body).map_err(|e| {
            read_failure(decode_error(
                mutation.then_some(MutationDispatch::RiskIncreasing),
                Some(&e),
            ))
        })
    }

    async fn read(
        &self,
        caller: &str,
        request: &v1::GetAccountConfigurationRequest,
    ) -> Result<v1::AccountConfiguration, v1::OperationFailure> {
        check_scope(request.account_scope.as_ref(), &self.account)
            .map_err(|detail| invalid(&detail))?;
        let answer = self
            .request(
                caller,
                &call(BybitEndpoint::AccountInfo, BybitHttpMethod::Get, Vec::new()),
                false,
            )
            .await?;
        let result = answer
            .get("result")
            .and_then(Value::as_object)
            .ok_or_else(|| invalid("account info omitted its result"))?;
        let mode = result
            .get("marginMode")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("account info omitted marginMode"))?;
        let mut configuration = v1::AccountConfiguration {
            account_scope: request.account_scope.clone(),
            instrument: request.instrument.clone(),
            margin_mode: match mode {
                "REGULAR_MARGIN" => Some(v1::MarginMode::Cross as i32),
                "ISOLATED_MARGIN" => Some(v1::MarginMode::Isolated as i32),
                "PORTFOLIO_MARGIN" => None,
                _ => return Err(invalid("account info stated an unrecognized marginMode")),
            },
            native_margin_mode: Some(mode.to_owned()),
            margin_mode_is_account_wide: Some(true),
            source: "GET /v5/account/info".to_owned(),
            ..Default::default()
        };
        if let Some(instrument) = &request.instrument {
            let answer = self
                .request(
                    caller,
                    &call(
                        BybitEndpoint::PositionList,
                        BybitHttpMethod::Get,
                        symbol_parameters(instrument),
                    ),
                    false,
                )
                .await?;
            let result = answer
                .get("result")
                .and_then(Value::as_object)
                .ok_or_else(|| invalid("position read omitted its result"))?;
            if result.get("category").and_then(Value::as_str) != Some("linear") {
                return Err(invalid(
                    "configuration position read named another category",
                ));
            }
            let rows = result
                .get("list")
                .and_then(Value::as_array)
                .ok_or_else(|| invalid("position read omitted its list"))?;
            let mut seen = std::collections::BTreeSet::new();
            for row in rows {
                if row.get("symbol").and_then(Value::as_str)
                    != Some(instrument.venue_symbol.as_str())
                {
                    return Err(invalid("configuration position read named another symbol"));
                }
                let index = row
                    .get("positionIdx")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| invalid("position read omitted positionIdx"))?;
                if !seen.insert(index) {
                    return Err(invalid("position read repeated a position side"));
                }
                let mode = match index {
                    0 => v1::PositionMode::OneWay,
                    1 | 2 => v1::PositionMode::Hedge,
                    _ => return Err(invalid("position read stated an unrecognized positionIdx")),
                };
                if configuration
                    .position_mode
                    .is_some_and(|prior| prior != mode as i32)
                {
                    return Err(invalid(
                        "position read mixed one-way and hedge configuration",
                    ));
                }
                configuration.position_mode = Some(mode as i32);
                configuration.position_mode_is_account_wide = Some(false);
                let leverage = row
                    .get("leverage")
                    .and_then(Value::as_str)
                    .ok_or_else(|| invalid("position read omitted leverage"))?;
                let leverage = if leverage.is_empty() {
                    None
                } else {
                    Some(
                        parse_venue_decimal(leverage.as_bytes())
                            .map_err(|e| read_failure(decode_error(None, Some(&e))))?,
                    )
                };
                match index {
                    0 => {
                        configuration.long_leverage = leverage.clone();
                        configuration.short_leverage = leverage;
                    }
                    1 => configuration.long_leverage = leverage,
                    2 => configuration.short_leverage = leverage,
                    _ => unreachable!(),
                }
            }
            configuration.source.push_str("; GET /v5/position/list");
        }
        configuration.observed_at =
            Some(producer_timestamp_ms(now_ms(None).map_err(read_failure)?));
        configuration
            .validate_contract()
            .map_err(|e| read_failure(decode_error(None, Some(&e))))?;
        Ok(configuration)
    }

    async fn apply(
        &self,
        caller: &str,
        request: &v1::ApplyAccountConfigurationRequest,
    ) -> Result<v1::AccountConfigurationAcknowledgement, v1::OperationFailure> {
        check_scope(request.account_scope.as_ref(), &self.account)
            .map_err(|detail| invalid(&detail))?;
        use v1::apply_account_configuration_request::Setting;
        let (endpoint, instrument, parameters) = match request
            .setting
            .as_ref()
            .expect("validated setting")
        {
            Setting::Leverage(setting) => {
                let instrument = setting
                    .instrument
                    .as_ref()
                    .expect("validated leverage instrument");
                let mut parameters = symbol_parameters(instrument);
                for (name, leverage) in [
                    ("buyLeverage", &setting.long_leverage),
                    ("sellLeverage", &setting.short_leverage),
                ] {
                    parameters.push((
                        name.to_owned(),
                        Parameter::Text(
                            format_venue_decimal(leverage.as_ref().expect("validated leverage"))
                                .map_err(|e| read_failure(decode_error(None, Some(&e))))?,
                        ),
                    ));
                }
                // Bybit judges mode, margin and risk restrictions. EXI sends
                // both explicit values rather than copying a remembered side.
                (
                    BybitEndpoint::SetLeverage,
                    Some(instrument.clone()),
                    parameters,
                )
            }
            Setting::MarginMode(setting) => {
                if setting.instrument.is_some() {
                    return Err(invalid("Bybit unified margin mode is account-wide; an instrument scope is not admitted"));
                }
                let mode = match v1::MarginMode::try_from(setting.margin_mode) {
                    Ok(v1::MarginMode::Cross) => "REGULAR_MARGIN",
                    Ok(v1::MarginMode::Isolated) => "ISOLATED_MARGIN",
                    _ => return Err(invalid("unsupported margin mode")),
                };
                (
                    BybitEndpoint::SetMarginMode,
                    None,
                    vec![("setMarginMode".to_owned(), Parameter::Text(mode.to_owned()))],
                )
            }
            Setting::PositionMode(setting) => {
                let instrument = setting.instrument.as_ref().ok_or_else(|| invalid("Bybit position mode requires one instrument; EXI does not widen to a settlement coin"))?;
                let mut parameters = symbol_parameters(instrument);
                parameters.push((
                    "mode".to_owned(),
                    Parameter::Unsigned(
                        if setting.position_mode == v1::PositionMode::Hedge as i32 {
                            3
                        } else {
                            0
                        },
                    ),
                ));
                (
                    BybitEndpoint::SwitchPositionMode,
                    Some(instrument.clone()),
                    parameters,
                )
            }
        };
        let answer = self
            .request(
                caller,
                &call(endpoint, BybitHttpMethod::Post, parameters),
                true,
            )
            .await?;
        let result = answer
            .get("result")
            .and_then(Value::as_object)
            .ok_or_else(|| invalid("setting acknowledgement omitted its result"))?;
        if endpoint == BybitEndpoint::SetMarginMode {
            let reasons = result
                .get("reasons")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    read_failure(decode_error(Some(MutationDispatch::RiskIncreasing), None))
                })?;
            if !reasons.is_empty() {
                return Err(crate::venue::language::terminal_failure(
                    crate::venue::language::problem(
                        7_571,
                        v1::ProblemCategory::Upstream,
                        "venue refused the margin-mode change",
                        &reasons
                            .iter()
                            .map(Value::to_string)
                            .collect::<Vec<_>>()
                            .join("; "),
                        v1::RetryDisposition::Terminal,
                    ),
                ));
            }
        }
        Ok(v1::AccountConfigurationAcknowledgement {
            account_scope: request.account_scope.clone(),
            instrument,
            observed_at: Some(producer_timestamp_ms(now_ms(None).map_err(read_failure)?)),
            venue_code: answer
                .get("retCode")
                .and_then(Value::as_i64)
                .map(|v| v.to_string()),
            venue_message: answer
                .get("retMsg")
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty())
                .map(str::to_owned),
        })
    }
}

fn check_scope(
    scope: Option<&v1::ExecutionAccountScope>,
    account: &v1::AccountIdentity,
) -> Result<(), String> {
    let scope = scope.ok_or_else(|| "account scope is absent".to_owned())?;
    if scope.account.as_ref() != Some(account)
        || !matches!(
            v1::WalletKind::try_from(scope.wallet),
            Ok(v1::WalletKind::Futures | v1::WalletKind::Unified)
        )
    {
        return Err(
            "the selected account configuration requires its futures or unified wallet".to_owned(),
        );
    }
    Ok(())
}
fn invalid(detail: &str) -> v1::OperationFailure {
    read_failure(plan_error(detail.to_owned(), None))
}
fn symbol_parameters(instrument: &v1::InstrumentIdentity) -> Vec<(String, Parameter)> {
    vec![
        ("category".to_owned(), Parameter::Text("linear".to_owned())),
        (
            "symbol".to_owned(),
            Parameter::Text(instrument.venue_symbol.clone()),
        ),
    ]
}
fn call(
    endpoint: BybitEndpoint,
    method: BybitHttpMethod,
    parameters: Vec<(String, Parameter)>,
) -> BybitRestCall {
    BybitRestCall::new(
        endpoint,
        method,
        v1::MarketType::Futures,
        parameters,
        if method == BybitHttpMethod::Get {
            RestWorkClass::Reconciliation
        } else {
            RestWorkClass::RiskIncreasingEntry
        },
    )
}

impl VenueAccountConfiguration for Administration {
    fn read_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::GetAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::GetAccountConfigurationResult> {
        Box::pin(async move {
            v1::GetAccountConfigurationResult {
                outcome: Some(match self.read(caller, request).await {
                    Ok(v) => v1::get_account_configuration_result::Outcome::Configuration(v),
                    Err(e) => v1::get_account_configuration_result::Outcome::Failure(e),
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
                    Ok(v) => v1::apply_account_configuration_result::Outcome::Acknowledged(v),
                    Err(e) => v1::apply_account_configuration_result::Outcome::Failure(e),
                }),
            }
        })
    }
}
