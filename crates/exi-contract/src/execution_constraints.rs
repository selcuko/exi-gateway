//! Validation for the surviving execution-constraints surface.
//!
//! The constraints read is a domain operation; these are its messages and
//! their validation.

use crate::trading::require_context_account_match;
use crate::v1;
use crate::validation::{
    require_nonzero_u64, require_sha256, validate_positive_decimal,
    validate_required_timestamp_kind,
};
use crate::{canonical_digest, ContractValidationError, ValidateContract};

impl ValidateContract for v1::ExecutionConstraintsScope {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let account_scope = required(
            "execution_constraints_scope.account_scope",
            self.account_scope.as_ref(),
        )?;
        account_scope.validate_contract()?;
        let instrument = required(
            "execution_constraints_scope.instrument",
            self.instrument.as_ref(),
        )?;
        instrument.validate_contract()?;
        if account_scope.account.as_ref().map(|account| account.venue) != Some(instrument.venue) {
            return Err(ContractValidationError::InvalidValue {
                field: "execution_constraints_scope.instrument.venue",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::InstrumentExecutionConstraints {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(
            "instrument_execution_constraints.scope",
            self.scope.as_ref(),
        )?
        .validate_contract()?;
        let field = "instrument_execution_constraints.price_tick";
        validate_positive_decimal(field, required(field, self.price_tick.as_ref())?)?;
        for step in &self.price_tick_steps {
            step.validate_contract()?;
        }
        for (field, value) in [
            (
                "instrument_execution_constraints.quantity_step",
                self.quantity_step.as_ref(),
            ),
            (
                "instrument_execution_constraints.minimum_quantity",
                self.minimum_quantity.as_ref(),
            ),
            (
                "instrument_execution_constraints.minimum_notional",
                self.minimum_notional.as_ref(),
            ),
            (
                "instrument_execution_constraints.maximum_quantity",
                self.maximum_quantity.as_ref(),
            ),
        ] {
            if let Some(value) = value {
                validate_positive_decimal(field, value)?;
            }
        }
        if self.venue_symbol_live_order_cap == Some(0) {
            return Err(ContractValidationError::InvalidValue {
                field: "instrument_execution_constraints.venue_symbol_live_order_cap",
            });
        }
        if let Some(problem) = &self.refresh_problem {
            problem.validate_contract()?;
        }
        require_nonzero_u64(
            "instrument_execution_constraints.constraints_revision",
            self.constraints_revision,
        )?;
        require_sha256(
            "instrument_execution_constraints.constraints_digest_sha256",
            &self.constraints_digest_sha256,
        )?;
        require_self_digest(
            "instrument_execution_constraints.constraints_digest_sha256",
            &self.constraints_digest_sha256,
            v1::CanonicalDigestDomain::ExecutionConstraints,
            &constraints_digest_material(self),
        )?;
        validate_required_timestamp_kind(
            "instrument_execution_constraints.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::GetExecutionConstraintsRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let context = required(
            "get_execution_constraints_request.context",
            self.context.as_ref(),
        )?;
        context.validate_contract()?;
        let scope = required(
            "get_execution_constraints_request.scope",
            self.scope.as_ref(),
        )?;
        scope.validate_contract()?;
        require_context_account_match(
            "read_context.context.account",
            context.context.as_deref(),
            scope
                .account_scope
                .as_ref()
                .and_then(|account_scope| account_scope.account.as_ref()),
        )
    }
}

impl ValidateContract for v1::GetExecutionConstraintsResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.outcome.as_ref() {
            Some(v1::get_execution_constraints_result::Outcome::Constraints(value)) => {
                value.validate_contract()
            }
            Some(v1::get_execution_constraints_result::Outcome::Failure(value)) => {
                value.validate_contract()
            }
            None => Err(ContractValidationError::MissingField {
                field: "get_execution_constraints_result.outcome",
            }),
        }
    }
}

/// The digested copy: the served constraints without their digest and without
/// the beside-the-copy refresh problem.
pub fn constraints_digest_material(
    constraints: &v1::InstrumentExecutionConstraints,
) -> v1::InstrumentExecutionConstraints {
    v1::InstrumentExecutionConstraints {
        constraints_digest_sha256: Vec::new(),
        refresh_problem: None,
        ..constraints.clone()
    }
}

fn required<'a, T>(
    field: &'static str,
    value: Option<&'a T>,
) -> Result<&'a T, ContractValidationError> {
    value.ok_or(ContractValidationError::MissingField { field })
}

fn require_self_digest<M: prost::Message>(
    field: &'static str,
    actual: &[u8],
    domain: v1::CanonicalDigestDomain,
    material: &M,
) -> Result<(), ContractValidationError> {
    if actual != canonical_digest(domain, material).expect("known canonical digest domain") {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}
