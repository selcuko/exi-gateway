use crate::trading::{required_account_scope, required_mutation, required_read_context};
use crate::validation::{
    known_nonzero_enum, require_trimmed, validate_positive_decimal,
    validate_required_timestamp_kind,
};
use crate::{v1, ContractValidationError, ValidateContract};

fn configuration_scope<'a>(
    scope: Option<&'a v1::ExecutionAccountScope>,
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<&'a v1::ExecutionAccountScope, ContractValidationError> {
    let scope = required_account_scope("account_configuration.account_scope", scope)?;
    if !matches!(
        v1::WalletKind::try_from(scope.wallet),
        Ok(v1::WalletKind::Futures | v1::WalletKind::Unified)
    ) {
        return Err(ContractValidationError::InvalidValue {
            field: "account_configuration.account_scope.wallet",
        });
    }
    if let Some(instrument) = instrument {
        instrument.validate_contract()?;
        if instrument.market_type != v1::MarketType::Futures as i32
            || scope.account.as_ref().map(|a| a.venue) != Some(instrument.venue)
        {
            return Err(ContractValidationError::InvalidValue {
                field: "account_configuration.instrument",
            });
        }
    }
    Ok(scope)
}

fn leverage(value: Option<&v1::ExactDecimal>) -> Result<(), ContractValidationError> {
    if let Some(value) = value {
        validate_positive_decimal("account_configuration.leverage", value)?;
    }
    Ok(())
}

impl ValidateContract for v1::GetAccountConfigurationRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = configuration_scope(self.account_scope.as_ref(), self.instrument.as_ref())?;
        required_read_context(
            "get_account_configuration.context",
            self.context.as_ref(),
            scope.account.as_ref(),
        )?;
        Ok(())
    }
}

impl ValidateContract for v1::AccountConfiguration {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        configuration_scope(self.account_scope.as_ref(), self.instrument.as_ref())?;
        if let Some(mode) = self.position_mode {
            known_nonzero_enum::<v1::PositionMode>("account_configuration.position_mode", mode)?;
        }
        if let Some(mode) = self.margin_mode {
            known_nonzero_enum::<v1::MarginMode>("account_configuration.margin_mode", mode)?;
        }
        leverage(self.long_leverage.as_ref())?;
        leverage(self.short_leverage.as_ref())?;
        require_trimmed("account_configuration.source", &self.source)?;
        if let Some(mode) = &self.native_margin_mode {
            require_trimmed("account_configuration.native_margin_mode", mode)?;
        }
        validate_required_timestamp_kind(
            "account_configuration.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::ApplyAccountConfigurationRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::apply_account_configuration_request::Setting;
        let instrument =
            match self
                .setting
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "apply_account_configuration.setting",
                })? {
                Setting::Leverage(setting) => {
                    for value in [&setting.long_leverage, &setting.short_leverage] {
                        leverage(Some(value.as_ref().ok_or(
                            ContractValidationError::MissingField {
                                field: "account_leverage_setting.leverage",
                            },
                        )?))?;
                    }
                    Some(setting.instrument.as_ref().ok_or(
                        ContractValidationError::MissingField {
                            field: "account_leverage_setting.instrument",
                        },
                    )?)
                }
                Setting::MarginMode(setting) => {
                    known_nonzero_enum::<v1::MarginMode>(
                        "account_margin_mode_setting.margin_mode",
                        setting.margin_mode,
                    )?;
                    setting.instrument.as_ref()
                }
                Setting::PositionMode(setting) => {
                    known_nonzero_enum::<v1::PositionMode>(
                        "account_position_mode_setting.position_mode",
                        setting.position_mode,
                    )?;
                    setting.instrument.as_ref()
                }
            };
        let scope = configuration_scope(self.account_scope.as_ref(), instrument)?;
        required_mutation(
            "apply_account_configuration.mutation",
            self.mutation.as_ref(),
            scope.account.as_ref(),
        )?;
        Ok(())
    }
}

impl ValidateContract for v1::AccountConfigurationAcknowledgement {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        configuration_scope(self.account_scope.as_ref(), self.instrument.as_ref())?;
        for value in [&self.venue_code, &self.venue_message]
            .into_iter()
            .flatten()
        {
            require_trimmed("account_configuration_acknowledgement.venue_answer", value)?;
        }
        validate_required_timestamp_kind(
            "account_configuration_acknowledgement.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::GetAccountConfigurationResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.outcome.as_ref() {
            Some(v1::get_account_configuration_result::Outcome::Configuration(value)) => {
                value.validate_contract()
            }
            Some(v1::get_account_configuration_result::Outcome::Failure(value)) => {
                value.validate_contract()
            }
            None => Err(ContractValidationError::MissingField {
                field: "get_account_configuration_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::ApplyAccountConfigurationResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.outcome.as_ref() {
            Some(v1::apply_account_configuration_result::Outcome::Acknowledged(value)) => {
                value.validate_contract()
            }
            Some(v1::apply_account_configuration_result::Outcome::Failure(value)) => {
                value.validate_contract()
            }
            None => Err(ContractValidationError::MissingField {
                field: "apply_account_configuration_result.outcome",
            }),
        }
    }
}
