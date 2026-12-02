//! USD-M account configuration under the selected account's key and shared REST authority.

use exi_contract::{v1, ValidateContract};
use serde::Deserialize;
use serde_json::value::RawValue;

use super::{
    BinanceEndpoint, BinanceHttpMethod, BinanceRestCall, BinanceRestClient,
    BinanceScheduledRestClient,
};
use crate::venue::administration_seam::{AdministrationBuildError, VenueAccountConfiguration};
use crate::venue::dispatch::{
    decode_error, now_ms, plan_error, producer_timestamp_ms, read_failure,
};
use crate::venue::execution_seam::VenueFuture;
use crate::venue::language::MutationDispatch;
use crate::venue::{compare_venue_decimals, format_venue_decimal, parse_venue_decimal};
use crate::{RestAuthority, RestWorkClass, VenueConfig};

struct Administration {
    client: BinanceRestClient,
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
    let client = BinanceRestClient::new(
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
        call: &BinanceRestCall,
        mutation: bool,
    ) -> Result<Vec<u8>, v1::OperationFailure> {
        BinanceScheduledRestClient::new(self.client.clone(), self.authority.clone(), caller)
            .request(&self.account, call)
            .await
            .map(|r| r.body)
            .map_err(|error| {
                read_failure(super::dispatch::binance_error(
                    error,
                    mutation.then_some(MutationDispatch::RiskIncreasing),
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
        let body = self
            .request(
                caller,
                &call(
                    BinanceEndpoint::FuturesAccountConfig,
                    BinanceHttpMethod::Get,
                    Vec::new(),
                ),
                false,
            )
            .await?;
        let account: AccountConfig = serde_json::from_slice(&body)
            .map_err(|e| read_failure(decode_error(None, Some(&e))))?;
        let mut configuration = v1::AccountConfiguration {
            account_scope: request.account_scope.clone(),
            instrument: request.instrument.clone(),
            position_mode: Some(if account.dual_side_position {
                v1::PositionMode::Hedge
            } else {
                v1::PositionMode::OneWay
            } as i32),
            position_mode_is_account_wide: Some(true),
            multi_assets_margin: account.multi_assets_margin,
            source: "GET /fapi/v1/accountConfig".to_owned(),
            ..Default::default()
        };
        if let Some(instrument) = &request.instrument {
            let body = self
                .request(
                    caller,
                    &call(
                        BinanceEndpoint::FuturesSymbolConfig,
                        BinanceHttpMethod::Get,
                        vec![("symbol".to_owned(), instrument.venue_symbol.clone())],
                    ),
                    false,
                )
                .await?;
            let rows: Vec<SymbolConfig> = serde_json::from_slice(&body)
                .map_err(|e| read_failure(decode_error(None, Some(&e))))?;
            if rows.len() != 1 || rows[0].symbol != instrument.venue_symbol {
                return Err(invalid(
                    "the symbol configuration read did not name exactly the requested instrument",
                ));
            }
            let row = &rows[0];
            let leverage = parse_venue_decimal(row.leverage.get().as_bytes())
                .map_err(|e| read_failure(decode_error(None, Some(&e))))?;
            configuration.long_leverage = Some(leverage.clone());
            configuration.short_leverage = Some(leverage);
            configuration.margin_mode = Some(match row.margin_type.as_str() {
                "CROSSED" => v1::MarginMode::Cross,
                "ISOLATED" => v1::MarginMode::Isolated,
                _ => {
                    return Err(invalid(
                        "the symbol read stated a margin type the contract cannot express",
                    ))
                }
            } as i32);
            configuration.native_margin_mode = Some(row.margin_type.clone());
            configuration.margin_mode_is_account_wide = Some(false);
            configuration.source.push_str("; GET /fapi/v1/symbolConfig");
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
                let long = setting.long_leverage.as_ref().expect("validated leverage");
                let short = setting.short_leverage.as_ref().expect("validated leverage");
                if compare_venue_decimals(long, short)
                    .map_err(|e| read_failure(decode_error(None, Some(&e))))?
                    != std::cmp::Ordering::Equal
                {
                    return Err(invalid(
                        "Binance sets one integer leverage for both position sides",
                    ));
                }
                let leverage = integer_leverage(long).map_err(|detail| invalid(&detail))?;
                let instrument = setting
                    .instrument
                    .as_ref()
                    .expect("validated leverage instrument");
                (
                    BinanceEndpoint::FuturesLeverage,
                    Some(instrument.clone()),
                    vec![
                        ("symbol".to_owned(), instrument.venue_symbol.clone()),
                        ("leverage".to_owned(), leverage.to_string()),
                    ],
                )
            }
            Setting::MarginMode(setting) => {
                let instrument = setting
                    .instrument
                    .as_ref()
                    .ok_or_else(|| invalid("Binance margin type requires one instrument"))?;
                let mode = match v1::MarginMode::try_from(setting.margin_mode) {
                    Ok(v1::MarginMode::Cross) => "CROSSED",
                    Ok(v1::MarginMode::Isolated) => "ISOLATED",
                    _ => return Err(invalid("unsupported margin type")),
                };
                (
                    BinanceEndpoint::FuturesMarginType,
                    Some(instrument.clone()),
                    vec![
                        ("symbol".to_owned(), instrument.venue_symbol.clone()),
                        ("marginType".to_owned(), mode.to_owned()),
                    ],
                )
            }
            Setting::PositionMode(setting) => {
                if setting.instrument.is_some() {
                    return Err(invalid("Binance position mode applies to every symbol; an instrument scope is not admitted"));
                }
                let hedge = setting.position_mode == v1::PositionMode::Hedge as i32;
                (
                    BinanceEndpoint::FuturesPositionMode,
                    None,
                    vec![("dualSidePosition".to_owned(), hedge.to_string())],
                )
            }
        };
        let body = self
            .request(
                caller,
                &call(endpoint, BinanceHttpMethod::Post, parameters),
                true,
            )
            .await?;
        let response: serde_json::Value = serde_json::from_slice(&body).map_err(|e| {
            read_failure(decode_error(
                Some(MutationDispatch::RiskIncreasing),
                Some(&e),
            ))
        })?;
        // Binance's leverage acknowledgement states a symbol and leverage;
        // the other mutations state code/message. Neither is remembered.
        if endpoint == BinanceEndpoint::FuturesLeverage
            && response.get("symbol").and_then(serde_json::Value::as_str)
                != instrument.as_ref().map(|i| i.venue_symbol.as_str())
        {
            return Err(invalid("the setting acknowledgement named another symbol"));
        }
        Ok(v1::AccountConfigurationAcknowledgement {
            account_scope: request.account_scope.clone(),
            instrument,
            observed_at: Some(producer_timestamp_ms(now_ms(None).map_err(read_failure)?)),
            venue_code: response
                .get("code")
                .and_then(serde_json::Value::as_i64)
                .map(|v| v.to_string()),
            venue_message: response
                .get("msg")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
        })
    }
}

fn check_scope(
    scope: Option<&v1::ExecutionAccountScope>,
    account: &v1::AccountIdentity,
) -> Result<(), String> {
    let scope = scope.ok_or_else(|| "account scope is absent".to_owned())?;
    if scope.account.as_ref() != Some(account) || scope.wallet != v1::WalletKind::Futures as i32 {
        return Err("the selected account configuration requires its futures wallet".to_owned());
    }
    Ok(())
}

fn integer_leverage(value: &v1::ExactDecimal) -> Result<u32, String> {
    let text = format_venue_decimal(value).map_err(|e| e.to_string())?;
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    if fraction.bytes().any(|b| b != b'0') {
        return Err("Binance requires integer leverage".to_owned());
    }
    let leverage = whole
        .parse::<u32>()
        .map_err(|_| "Binance leverage is outside its integer range".to_owned())?;
    if leverage == 0 {
        return Err("Binance leverage must be positive".to_owned());
    }
    Ok(leverage)
}

fn invalid(detail: &str) -> v1::OperationFailure {
    read_failure(plan_error(detail.to_owned(), None))
}
fn call(
    endpoint: BinanceEndpoint,
    method: BinanceHttpMethod,
    parameters: Vec<(String, String)>,
) -> BinanceRestCall {
    BinanceRestCall::new(
        endpoint,
        method,
        parameters,
        if method == BinanceHttpMethod::Get {
            RestWorkClass::Reconciliation
        } else {
            RestWorkClass::RiskIncreasingEntry
        },
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountConfig {
    dual_side_position: bool,
    #[serde(default)]
    multi_assets_margin: Option<bool>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SymbolConfig {
    symbol: String,
    margin_type: String,
    leverage: Box<RawValue>,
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
