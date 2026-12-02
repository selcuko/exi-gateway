use crate::v1;
use crate::validation::{require_trimmed, validate_required_timestamp_kind};
use crate::{ContractValidationError, ValidateContract};

impl ValidateContract for v1::BuildIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let version =
            self.contract_version
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "build_identity.contract_version",
                })?;
        if version.major == 0 {
            return Err(ContractValidationError::InvalidValue {
                field: "build_identity.contract_version.major",
            });
        }
        require_git_sha("build_identity.source_git_sha", &self.source_git_sha)?;
        require_trimmed("build_identity.target_triple", &self.target_triple)?;
        validate_required_timestamp_kind(
            "build_identity.built_at",
            self.built_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::IdentityRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        Ok(())
    }
}

impl ValidateContract for v1::IdentityResponse {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.identity
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "identity_response.identity",
            })?
            .validate_contract()
    }
}

fn require_git_sha(field: &'static str, value: &str) -> Result<(), ContractValidationError> {
    if value.len() != 40 || !value.bytes().all(is_lower_hex) {
        return Err(ContractValidationError::InvalidFormat { field });
    }
    Ok(())
}

fn is_lower_hex(byte: u8) -> bool {
    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
}
