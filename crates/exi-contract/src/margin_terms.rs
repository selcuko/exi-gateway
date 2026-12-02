use crate::trading::{require_scope_instrument_match, required_instrument, required_read_context};
use crate::validation::{known_nonzero_enum, require_trimmed, validate_positive_decimal};
use crate::{v1, ContractValidationError, ValidateContract};

impl ValidateContract for v1::GetMarginTermsRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_read_context(
            "get_margin_terms_request.context",
            self.context.as_ref(),
            self.account_scope
                .as_ref()
                .and_then(|scope| scope.account.as_ref()),
        )?;
        let instrument = required_instrument(
            "get_margin_terms_request.instrument",
            self.instrument.as_ref(),
        )?;
        if instrument.market_type != v1::MarketType::Futures as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "get_margin_terms_request.instrument.market_type",
            });
        }
        if let Some(scope) = &self.account_scope {
            scope.validate_contract()?;
            require_scope_instrument_match(
                "get_margin_terms_request.account_scope",
                scope,
                instrument,
            )?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::MarginTerms {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let table = self
            .table
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "margin_terms.table",
            })?;
        table.validate_contract()?;
        if let Some(scope) = &self.account_scope {
            scope.validate_contract()?;
            require_scope_instrument_match(
                "margin_terms.account_scope",
                scope,
                table
                    .instrument
                    .as_ref()
                    .expect("validated table has an instrument"),
            )?;
        }
        if let Some(coefficient) = &self.notional_coefficient {
            validate_positive_decimal("margin_terms.notional_coefficient", coefficient)?;
        }
        self.method
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "margin_terms.method",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::GetMarginTermsResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_margin_terms_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Terms(terms)) => terms.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "get_margin_terms_result.outcome",
            }),
        }
    }
}

macro_rules! validate_margin_fact {
    ($($fact:ident, $value:ident, $field:literal);+ $(;)?) => {
        $(impl ValidateContract for v1::$fact {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                known_nonzero_enum::<v1::$value>(concat!($field, ".value"), self.value)?;
                require_trimmed(concat!($field, ".documentation_url"), &self.documentation_url)
            }
        })+
    };
}

validate_margin_fact!(
    MarginBooleanFact, MarginBoolean, "margin_boolean_fact";
    MarginClosingFeeFact, MarginClosingFee, "margin_closing_fee_fact";
    MarginInitialBasisFact, MarginInitialBasis, "margin_initial_basis_fact";
    MarginTierExposureFact, MarginTierExposure, "margin_tier_exposure_fact";
    MarginMaintenanceBasisFact, MarginMaintenanceBasis, "margin_maintenance_basis_fact";
    MarginAvailableBalanceFact, MarginAvailableBalance, "margin_available_balance_fact";
    MarginMissingDeductionFact, MarginMissingDeduction, "margin_missing_deduction_fact";
    MarginOpeningBalanceTestFact, MarginOpeningBalanceTest, "margin_opening_balance_test_fact";
);

impl ValidateContract for v1::MarginMethod {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        macro_rules! fact {
            ($($field:ident),+ $(,)?) => {
                $(self.$field.as_ref().ok_or(ContractValidationError::MissingField {
                    field: concat!("margin_method.", stringify!($field)),
                })?.validate_contract()?;)+
            };
        }
        fact!(
            opening_fee_in_order_cost,
            closing_fee,
            initial_margin_basis,
            tier_exposure_basis,
            maintenance_basis,
            resting_order_loss,
            available_balance_basis,
            missing_tier_deduction,
            hedge_close_reduce_only,
            opening_order_balance_test,
        );
        Ok(())
    }
}
