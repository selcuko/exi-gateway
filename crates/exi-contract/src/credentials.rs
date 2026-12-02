use crate::v1;
use crate::validation::{
    known_nonzero_enum, require_nonzero_u64, require_trimmed, validate_required_timestamp_kind,
    validate_timestamp_kind, validate_venue,
};
use crate::{ContractValidationError, ValidateContract};

impl ValidateContract for v1::VenueCredentialForm {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        if self.fields.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "venue_credential_form.fields",
            });
        }
        for field in &self.fields {
            known_nonzero_enum::<v1::CredentialField>("venue_credential_form.fields", *field)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::CredentialMaterial {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_trimmed("credential_material.api_key", &self.api_key)?;
        if self.api_secret.trim().is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "credential_material.api_secret",
            });
        }
        for (field, value) in [
            ("credential_material.api_passphrase", &self.api_passphrase),
            ("credential_material.account_uid", &self.account_uid),
            ("credential_material.futures_api_key", &self.futures_api_key),
            (
                "credential_material.futures_api_secret",
                &self.futures_api_secret,
            ),
        ] {
            if let Some(value) = value {
                require_trimmed(field, value)?;
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::CredentialRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        self.material
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "credential_request.material",
            })?
            .validate_contract()?;
        require_trimmed("credential_request.label", &self.label)?;
        if !self.account_uid.is_empty() {
            require_trimmed("credential_request.account_uid", &self.account_uid)?;
        }
        if let Some(expires_at) = &self.operator_expires_at {
            validate_timestamp_kind(
                "credential_request.operator_expires_at",
                expires_at,
                v1::TimestampKind::Producer,
            )?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::CredentialVenueStatement {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "credential_venue_statement.account",
            })?
            .validate_contract()?;
        for permission in &self.permissions {
            require_trimmed("credential_venue_statement.permissions", permission)?;
        }
        if let Some(venue_account_id) = &self.venue_account_id {
            require_trimmed(
                "credential_venue_statement.venue_account_id",
                venue_account_id,
            )?;
        }
        if let Some(expires_at) = &self.expires_at {
            expires_at.validate_contract()?;
        }
        validate_required_timestamp_kind(
            "credential_venue_statement.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::CredentialGeneration {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        require_nonzero_u64("credential_generation.generation", self.generation)?;
        require_trimmed("credential_generation.label", &self.label)?;
        require_trimmed("credential_generation.key_hint", &self.key_hint)?;
        let statement =
            self.venue_statement
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "credential_generation.venue_statement",
                })?;
        statement.validate_contract()?;
        if statement.account.as_ref().map(|account| account.venue) != Some(self.venue) {
            return Err(ContractValidationError::InvalidValue {
                field: "credential_generation.venue_statement.account",
            });
        }
        if let Some(expires_at) = &self.operator_expires_at {
            validate_timestamp_kind(
                "credential_generation.operator_expires_at",
                expires_at,
                v1::TimestampKind::Producer,
            )?;
        }
        validate_required_timestamp_kind(
            "credential_generation.loaded_at",
            self.loaded_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(retired_at) = &self.retired_at {
            validate_timestamp_kind(
                "credential_generation.retired_at",
                retired_at,
                v1::TimestampKind::Producer,
            )?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::GetCredentialsRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        Ok(())
    }
}

impl ValidateContract for v1::GetCredentialsResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_credentials_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Overview(overview)) => {
                for form in &overview.forms {
                    form.validate_contract()?;
                }
                for generation in &overview.generations {
                    generation.validate_contract()?;
                }
                Ok(())
            }
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "get_credentials_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::ValidateCredentialRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.credential
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "validate_credential_request.credential",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::ValidateCredentialResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::validate_credential_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Statement(statement)) => statement.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "validate_credential_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::ApplyCredentialRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.credential
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "apply_credential_request.credential",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::ApplyCredentialResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::apply_credential_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Applied(generation)) => {
                if generation.retired_at.is_some() {
                    return Err(ContractValidationError::InvalidValue {
                        field: "apply_credential_result.applied.retired_at",
                    });
                }
                generation.validate_contract()
            }
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "apply_credential_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::RetireCredentialRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        require_nonzero_u64("retire_credential_request.generation", self.generation)
    }
}

impl ValidateContract for v1::RetireCredentialResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::retire_credential_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Retired(generation)) => {
                if generation.retired_at.is_none() {
                    return Err(ContractValidationError::MissingField {
                        field: "retire_credential_result.retired.retired_at",
                    });
                }
                generation.validate_contract()
            }
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "retire_credential_result.outcome",
            }),
        }
    }
}
