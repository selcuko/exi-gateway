use crate::v1;
use crate::validation::{
    known_nonzero_enum, require_asset, require_trimmed, require_venue_symbol,
    validate_client_order_id, validate_market_type, validate_nonnegative_decimal,
    validate_optional_rebate, validate_positive_decimal, validate_positive_duration,
    validate_required_timestamp_kind, validate_row_refusals, validate_source_or_producer_timestamp,
    validate_source_timestamp, validate_value_origin,
};
use crate::{ContractValidationError, ValidateContract};

const MAX_FILL_PAGE_SIZE: u32 = 1_000;

impl ValidateContract for v1::ExecutionAccountScope {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "execution_account_scope.account",
            })?
            .validate_contract()?;
        known_nonzero_enum::<v1::WalletKind>("execution_account_scope.wallet", self.wallet)?;
        Ok(())
    }
}

impl ValidateContract for v1::ExecutionContext {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "execution_context.account",
            })?
            .validate_contract()?;
        if self.namespace.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "execution_context.namespace",
            });
        }
        validate_namespace(Some(self.namespace.as_str()))?;
        Ok(())
    }
}

/// Validate a venue read after public admission, or an EXI-owned account-wide
/// read. The request's scope and fields use the same checks in both paths.
/// Only an internal whole-account read may omit the caller's execution context.
pub trait ValidateVenueRead {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError>;
}

impl ValidateContract for v1::ReadContext {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_execution_context("read_context.context", self.context.as_deref())?;
        self.validate_venue_read()
    }
}

impl ValidateVenueRead for v1::ReadContext {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError> {
        if self.namespace.is_some() == self.whole_account {
            return Err(ContractValidationError::InvalidValue {
                field: "read_context.owner_selection",
            });
        }
        validate_namespace(self.namespace.as_deref())?;
        if let Some(context) = &self.context {
            context.validate_contract()?;
        } else if !self.whole_account {
            return Err(ContractValidationError::MissingField {
                field: "read_context.context",
            });
        }
        if let (Some(namespace), Some(context)) = (&self.namespace, &self.context) {
            if namespace != &context.namespace {
                return Err(ContractValidationError::InvalidValue {
                    field: "read_context.namespace",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::MutationIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.namespace
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "mutation.namespace",
            })?;
        validate_namespace(self.namespace.as_deref())?;
        require_trimmed("mutation.command_id", &self.command_id)?;
        // Returned movement provenance may lack a live context. Request
        // admission requires it separately in required_mutation.
        if let Some(context) = &self.context {
            context.validate_contract()?;
            if self.namespace.as_deref() != Some(context.namespace.as_str()) {
                return Err(ContractValidationError::InvalidValue {
                    field: "mutation.namespace",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::TerminalFailure {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_problem_disposition(
            "terminal_failure.problem",
            self.problem.as_ref(),
            v1::RetryDisposition::Terminal,
        )
    }
}

impl ValidateContract for v1::RetryableFailure {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_problem_disposition(
            "retryable_failure.problem",
            self.problem.as_ref(),
            v1::RetryDisposition::Retryable,
        )?;
        validate_positive_duration("retryable_failure.retry_after", self.retry_after.as_ref())
    }
}

impl ValidateContract for v1::UnsupportedFailure {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::ExecutionOperation>(
            "unsupported_failure.operation",
            self.operation,
        )?;
        validate_problem_disposition(
            "unsupported_failure.problem",
            self.problem.as_ref(),
            v1::RetryDisposition::Terminal,
        )
    }
}

impl ValidateContract for v1::AuthenticationFailure {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_problem_disposition(
            "authentication_failure.problem",
            self.problem.as_ref(),
            v1::RetryDisposition::Terminal,
        )
    }
}

impl ValidateContract for v1::ThrottledFailure {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_problem_disposition(
            "throttled_failure.problem",
            self.problem.as_ref(),
            v1::RetryDisposition::Retryable,
        )?;
        let retry_after =
            self.retry_after
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "throttled_failure.retry_after",
                })?;
        validate_positive_duration("throttled_failure.retry_after", Some(retry_after))
    }
}

impl ValidateContract for v1::NotFoundFailure {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_problem_disposition(
            "not_found_failure.problem",
            self.problem.as_ref(),
            v1::RetryDisposition::Terminal,
        )
    }
}

impl ValidateContract for v1::OperationFailure {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::operation_failure::Failure;

        match self.failure.as_ref() {
            Some(Failure::Terminal(value)) => value.validate_contract(),
            Some(Failure::Retryable(value)) => value.validate_contract(),
            Some(Failure::Unsupported(value)) => value.validate_contract(),
            Some(Failure::Authentication(value)) => value.validate_contract(),
            Some(Failure::Throttled(value)) => value.validate_contract(),
            Some(Failure::NotFound(value)) => value.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "operation_failure.failure",
            }),
        }
    }
}

impl ValidateContract for v1::OrderSize {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::order_size::Size;

        match self.size.as_ref() {
            Some(Size::BaseQuantity(value)) => {
                validate_positive_decimal("order_size.base_quantity", value)
            }
            Some(Size::QuoteQuantity(value)) => {
                validate_positive_decimal("order_size.quote_quantity", value)
            }
            None => Err(ContractValidationError::MissingField {
                field: "order_size.size",
            }),
        }
    }
}

impl ValidateContract for v1::RiskReducingExitIntent {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_trimmed("risk_reducing_exit_intent.intent_id", &self.intent_id)
    }
}

impl ValidateContract for v1::PlaceOrderRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let mutation = required_mutation(
            "place_order_request.mutation",
            self.mutation.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "place_order_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument =
            required_instrument("place_order_request.instrument", self.instrument.as_ref())?;
        require_scope_instrument_match("place_order_request", scope, instrument)?;
        let side = known_nonzero_enum::<v1::OrderSide>("place_order_request.side", self.side)?;
        let order_type =
            known_nonzero_enum::<v1::OrderType>("place_order_request.order_type", self.order_type)?;
        let size = self
            .size
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "place_order_request.size",
            })?;
        size.validate_contract()?;
        if matches!(
            size.size.as_ref(),
            Some(v1::order_size::Size::QuoteQuantity(_))
        ) && (instrument.market_type != v1::MarketType::Spot as i32
            || order_type != v1::OrderType::Market)
        {
            return Err(ContractValidationError::InvalidValue {
                field: "place_order_request.size.quote_quantity",
            });
        }
        match order_type {
            v1::OrderType::Limit => {
                required_positive_decimal("place_order_request.price", self.price.as_ref())?;
                let constraint =
                    self.execution_constraint
                        .ok_or(ContractValidationError::MissingField {
                            field: "place_order_request.execution_constraint",
                        })?;
                known_nonzero_enum::<v1::OrderExecutionConstraint>(
                    "place_order_request.execution_constraint",
                    constraint,
                )?;
            }
            v1::OrderType::Market | v1::OrderType::OptimalLimitIoc => {
                if self.price.is_some() || self.execution_constraint.is_some() {
                    return Err(ContractValidationError::InvalidValue {
                        field: "place_order_request.market_order_options",
                    });
                }
            }
            v1::OrderType::Unspecified => unreachable!(),
        }
        let position_side = known_nonzero_enum::<v1::PositionSide>(
            "place_order_request.position_side",
            self.position_side,
        )?;
        let margin_side_effect = known_nonzero_enum::<v1::MarginSideEffect>(
            "place_order_request.margin_side_effect",
            self.margin_side_effect,
        )?;
        let market_type =
            v1::MarketType::try_from(instrument.market_type).expect("instrument market validated");
        let margin_mode = v1::MarginMode::try_from(self.margin_mode).map_err(|_| {
            ContractValidationError::InvalidEnum {
                field: "place_order_request.margin_mode",
                value: self.margin_mode,
            }
        })?;
        // A margin mode is a futures choice. Which ones a venue serves is the
        // venue adapter's answer, not a venue list here.
        let valid_margin_mode = match market_type {
            v1::MarketType::Futures => matches!(
                margin_mode,
                v1::MarginMode::Cross | v1::MarginMode::Isolated | v1::MarginMode::Unspecified
            ),
            v1::MarketType::Spot => margin_mode == v1::MarginMode::Unspecified,
            v1::MarketType::Unspecified => unreachable!(),
        };
        if !valid_margin_mode {
            return Err(ContractValidationError::InvalidValue {
                field: "place_order_request.margin_mode",
            });
        }
        if instrument.market_type == v1::MarketType::Spot as i32
            && (self.reduce_only || position_side != v1::PositionSide::OneWay)
        {
            return Err(ContractValidationError::InvalidValue {
                field: "place_order_request.spot_options",
            });
        }
        let wallet = v1::WalletKind::try_from(scope.wallet).expect("scope wallet validated");
        if wallet != v1::WalletKind::CrossMargin && margin_side_effect != v1::MarginSideEffect::None
        {
            return Err(ContractValidationError::InvalidValue {
                field: "place_order_request.margin_side_effect",
            });
        }
        if side == v1::OrderSide::Sell
            && matches!(
                margin_side_effect,
                v1::MarginSideEffect::MarginBuy | v1::MarginSideEffect::AutoBorrowRepay
            )
        {
            return Err(ContractValidationError::InvalidValue {
                field: "place_order_request.margin_side_effect",
            });
        }
        if let Some(exit) = &self.risk_reducing_exit {
            exit.validate_contract()?;
            if instrument.market_type != v1::MarketType::Spot as i32
                || side != v1::OrderSide::Sell
                || matches!(
                    size.size.as_ref(),
                    Some(v1::order_size::Size::QuoteQuantity(_))
                )
                || matches!(
                    margin_side_effect,
                    v1::MarginSideEffect::MarginBuy | v1::MarginSideEffect::AutoBorrowRepay
                )
                || exit.intent_id != mutation.command_id
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "place_order_request.risk_reducing_exit",
                });
            }
        }
        validate_client_order_id(
            "place_order_request.client_order_id",
            &self.client_order_id,
            instrument.venue,
        )
    }
}

impl ValidateContract for v1::OrderReference {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope =
            required_account_scope("order_reference.account_scope", self.account_scope.as_ref())?;
        let instrument =
            required_instrument("order_reference.instrument", self.instrument.as_ref())?;
        require_scope_instrument_match("order_reference", scope, instrument)?;
        if let Some(client_order_id) = &self.client_order_id {
            validate_client_order_id(
                "order_reference.client_order_id",
                client_order_id,
                instrument.venue,
            )?;
        }
        if let Some(exchange_order_id) = &self.exchange_order_id {
            require_trimmed("order_reference.exchange_order_id", exchange_order_id)?;
        }
        if self.client_order_id.is_none() && self.exchange_order_id.is_none() {
            return Err(ContractValidationError::MissingField {
                field: "order_reference.client_order_id",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::PlaceOrderResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        for fill in &self.fills {
            fill.validate_contract()?;
        }
        validate_row_refusals(&self.refused_rows)?;
        for read in &self.identity_reads {
            read.validate_contract()?;
        }
        if let Some(problem) = &self.record_problem {
            problem.validate_contract()?;
        }
        use v1::place_order_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Accepted(value)) => value.validate_contract(),
            Some(Outcome::Acknowledged(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_mutation_failure(value),
            None => missing_outcome("place_order_result.outcome"),
        }
    }
}

impl ValidateContract for v1::OrderAcknowledgement {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let order = self
            .order
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "order_acknowledgement.order",
            })?;
        order.validate_contract()?;
        // An acceptance is the venue naming the order it accepted.
        if order.exchange_order_id.is_none() {
            return Err(ContractValidationError::MissingField {
                field: "order_acknowledgement.order.exchange_order_id",
            });
        }
        if let Some(venue_status) = &self.venue_status {
            require_trimmed("order_acknowledgement.venue_status", venue_status)?;
        }
        validate_required_timestamp_kind(
            "order_acknowledgement.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(source_time) = &self.source_time {
            validate_source_timestamp("order_acknowledgement.source_time", source_time)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::OrderSelector {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope =
            required_account_scope("order_selector.account_scope", self.account_scope.as_ref())?;
        let instrument =
            required_instrument("order_selector.instrument", self.instrument.as_ref())?;
        require_scope_instrument_match("order_selector", scope, instrument)?;
        use v1::order_selector::OrderId;
        match self.order_id.as_ref() {
            Some(OrderId::ClientOrderId(value)) => {
                validate_client_order_id("order_selector.client_order_id", value, instrument.venue)
            }
            Some(OrderId::ExchangeOrderId(value)) => {
                require_trimmed("order_selector.exchange_order_id", value)
            }
            None => Err(ContractValidationError::MissingField {
                field: "order_selector.order_id",
            }),
        }
    }
}

impl ValidateContract for v1::CancelOrderRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_mutation(
            "cancel_order_request.mutation",
            self.mutation.as_ref(),
            selector_account(self.order.as_ref()),
        )?;
        let order = self
            .order
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "cancel_order_request.order",
            })?;
        order.validate_contract()?;
        Ok(())
    }
}

impl ValidateContract for v1::EditOrderRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let order = self
            .order
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "edit_order_request.order",
            })?;
        order.validate_contract()?;
        let account = order
            .account_scope
            .as_ref()
            .and_then(|scope| scope.account.as_ref());
        let mutation = self
            .mutation
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "edit_order_request.mutation",
            })?;
        mutation.validate_contract()?;
        require_context_account_match(
            "edit_order_request.mutation.context.account",
            mutation.context.as_deref(),
            account,
        )?;
        required_positive_decimal("edit_order_request.price", self.price.as_ref())?;
        required_positive_decimal("edit_order_request.quantity", self.quantity.as_ref())
    }
}

impl ValidateContract for v1::EditOrderResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        for fill in &self.fills {
            fill.validate_contract()?;
        }
        validate_row_refusals(&self.refused_rows)?;
        match self.outcome.as_ref() {
            Some(v1::edit_order_result::Outcome::ObservedOrder(order)) => {
                order.validate_contract()?
            }
            Some(v1::edit_order_result::Outcome::Submitted(ack)) => ack.validate_contract()?,
            Some(v1::edit_order_result::Outcome::Failure(failure)) => {
                validate_mutation_failure(failure)?
            }
            None => return missing_outcome("edit_order_result.outcome"),
        }
        if let Some(problem) = &self.record_problem {
            problem.validate_contract()?;
        }
        for read in &self.identity_reads {
            read.validate_contract()?;
        }
        Ok(())
    }
}

fn validate_derivatives_scope(
    scope: Option<&v1::ExecutionAccountScope>,
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<(), ContractValidationError> {
    let scope = required_account_scope("derivatives_configuration.account_scope", scope)?;
    if scope.wallet != v1::WalletKind::Futures as i32 {
        return Err(ContractValidationError::InvalidValue {
            field: "derivatives_configuration.account_scope.wallet",
        });
    }
    if let Some(instrument) = instrument {
        instrument.validate_contract()?;
        if instrument.market_type != v1::MarketType::Futures as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "derivatives_configuration.instrument.market_type",
            });
        }
        require_scope_instrument_match("derivatives_configuration", scope, instrument)?;
    }
    Ok(())
}

impl ValidateContract for v1::GetDerivativesConfigurationRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_venue_read_context(
            "get_derivatives_configuration.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        validate_derivatives_scope(self.account_scope.as_ref(), self.instrument.as_ref())
    }
}

impl ValidateContract for v1::SetLeverageRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_mutation(
            "set_leverage.mutation",
            self.mutation.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        validate_derivatives_scope(self.account_scope.as_ref(), self.instrument.as_ref())?;
        required_instrument("set_leverage.instrument", self.instrument.as_ref())?;
        match self.setting.as_ref() {
            Some(v1::set_leverage_request::Setting::CustomLeverage(value)) => {
                validate_positive_decimal("set_leverage.custom_leverage", value)
            }
            Some(v1::set_leverage_request::Setting::UseDefault(true)) => Ok(()),
            _ => Err(ContractValidationError::InvalidValue {
                field: "set_leverage.setting",
            }),
        }
    }
}

impl ValidateContract for v1::SetMarginModelRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_mutation(
            "set_margin_model.mutation",
            self.mutation.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        validate_derivatives_scope(self.account_scope.as_ref(), None)?;
        known_nonzero_enum::<v1::DerivativesMarginModel>(
            "set_margin_model.margin_model",
            self.margin_model,
        )?;
        Ok(())
    }
}

impl ValidateContract for v1::DerivativesConfiguration {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_derivatives_scope(self.account_scope.as_ref(), self.instrument.as_ref())?;
        if let Some(model) = self.margin_model {
            known_nonzero_enum::<v1::DerivativesMarginModel>(
                "derivatives_configuration.margin_model",
                model,
            )?;
        }
        for (field, value) in [
            (
                "derivatives_configuration.custom_leverage",
                self.custom_leverage.as_ref(),
            ),
            (
                "derivatives_configuration.maximum_leverage",
                self.maximum_leverage.as_ref(),
            ),
        ] {
            if let Some(value) = value {
                validate_positive_decimal(field, value)?;
            }
        }
        if self.instrument.is_none()
            && (self.custom_leverage.is_some() || self.maximum_leverage.is_some())
        {
            return Err(ContractValidationError::InvalidValue {
                field: "derivatives_configuration.instrument",
            });
        }
        validate_required_timestamp_kind(
            "derivatives_configuration.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::DerivativesConfigurationResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.outcome.as_ref() {
            Some(v1::derivatives_configuration_result::Outcome::Configuration(value)) => {
                value.validate_contract()
            }
            Some(v1::derivatives_configuration_result::Outcome::Failure(failure)) => {
                failure.validate_contract()
            }
            None => missing_outcome("derivatives_configuration_result.outcome"),
        }
    }
}

impl ValidateContract for v1::CancelOrderSuccess {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let order = self
            .order
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "cancel_order_success.order",
            })?;
        order.validate_contract()?;
        if order.state != v1::OrderState::Terminal as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "cancel_order_success.order.state",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::CancelOrderResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        for read in &self.identity_reads {
            read.validate_contract()?;
        }
        if let Some(problem) = &self.record_problem {
            problem.validate_contract()?;
        }
        use v1::cancel_order_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Canceled(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_mutation_failure(value),
            Some(Outcome::Submitted(value)) => value.validate_contract(),
            None => missing_outcome("cancel_order_result.outcome"),
        }
    }
}

impl ValidateContract for v1::CancelAllOrdersRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_mutation(
            "cancel_all_orders_request.mutation",
            self.mutation.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "cancel_all_orders_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument = required_instrument(
            "cancel_all_orders_request.instrument",
            self.instrument.as_ref(),
        )?;
        require_scope_instrument_match("cancel_all_orders_request", scope, instrument)
    }
}

impl ValidateContract for v1::CancelAllOrdersSuccess {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        for result in &self.results {
            result.validate_contract()?;
        }
        // A venue count stands only where the venue gave no list.
        if self.venue_canceled_count.is_some() && !self.results.is_empty() {
            return Err(ContractValidationError::InvalidValue {
                field: "cancel_all_orders_success.venue_canceled_count",
            });
        }
        if let Some(freshness) = &self.freshness {
            freshness.validate_contract()?;
        }
        validate_required_timestamp_kind(
            "cancel_all_orders_success.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::CancelAllOrdersResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::cancel_all_orders_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Canceled(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_mutation_failure(value),
            None => missing_outcome("cancel_all_orders_result.outcome"),
        }
    }
}

impl ValidateContract for v1::CancelReplaceOrderRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_mutation(
            "cancel_replace_order_request.mutation",
            self.mutation.as_ref(),
            selector_account(self.canceled_order.as_ref()),
        )?;
        let canceled =
            self.canceled_order
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "cancel_replace_order_request.canceled_order",
                })?;
        canceled.validate_contract()?;
        let scope = canceled
            .account_scope
            .as_ref()
            .expect("order selector scope validated");
        if !matches!(
            v1::WalletKind::try_from(scope.wallet).expect("wallet validated"),
            v1::WalletKind::Spot | v1::WalletKind::Futures
        ) {
            return Err(ContractValidationError::InvalidValue {
                field: "cancel_replace_order_request.canceled_order.account_scope.wallet",
            });
        }
        known_nonzero_enum::<v1::OrderSide>(
            "cancel_replace_order_request.replacement_side",
            self.replacement_side,
        )?;
        let replacement_size =
            self.replacement_size
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "cancel_replace_order_request.replacement_size",
                })?;
        replacement_size.validate_contract()?;
        if !matches!(
            replacement_size.size,
            Some(v1::order_size::Size::BaseQuantity(_))
        ) {
            return Err(ContractValidationError::InvalidValue {
                field: "cancel_replace_order_request.replacement_size",
            });
        }
        required_positive_decimal(
            "cancel_replace_order_request.replacement_price",
            self.replacement_price.as_ref(),
        )?;
        let instrument = canceled
            .instrument
            .as_ref()
            .expect("order selector instrument validated");
        validate_client_order_id(
            "cancel_replace_order_request.replacement_client_order_id",
            &self.replacement_client_order_id,
            instrument.venue,
        )?;
        if matches!(
            &canceled.order_id,
            Some(v1::order_selector::OrderId::ClientOrderId(value))
                if value == &self.replacement_client_order_id
        ) {
            return Err(ContractValidationError::InvalidValue {
                field: "cancel_replace_order_request.replacement_client_order_id",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::CancelReplaceOrderSuccess {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let cancel_status = known_nonzero_enum::<v1::CancelReplaceLegStatus>(
            "cancel_replace_order_success.cancel_status",
            self.cancel_status,
        )?;
        let replacement_status = known_nonzero_enum::<v1::CancelReplaceLegStatus>(
            "cancel_replace_order_success.replacement_status",
            self.replacement_status,
        )?;
        match (&self.cancel_submission_acknowledgement, cancel_status) {
            (Some(ack), v1::CancelReplaceLegStatus::Submitted)
                if self.canceled_order.is_none()
                    && replacement_status == v1::CancelReplaceLegStatus::NotAttempted =>
            {
                ack.validate_contract()?;
            }
            (None, status) if status != v1::CancelReplaceLegStatus::Submitted => {}
            _ => {
                return Err(ContractValidationError::InvalidValue {
                    field: "cancel_replace_order_success.cancel_submission_acknowledgement",
                })
            }
        }
        if replacement_status == v1::CancelReplaceLegStatus::Submitted {
            return Err(ContractValidationError::InvalidValue {
                field: "cancel_replace_order_success.replacement_status",
            });
        }
        if let Some(failure) = &self.replacement_failure {
            if replacement_status != v1::CancelReplaceLegStatus::Failure {
                return Err(ContractValidationError::InvalidValue {
                    field: "cancel_replace_order_success.replacement_failure",
                });
            }
            validate_mutation_failure(failure)?;
        }
        if let Some(canceled) = &self.canceled_order {
            canceled.validate_contract()?;
        } else if cancel_status == v1::CancelReplaceLegStatus::Success {
            return Err(ContractValidationError::MissingField {
                field: "cancel_replace_order_success.canceled_order",
            });
        }
        let replacement_reference =
            match (&self.replacement_order, &self.replacement_acknowledgement) {
                (Some(_), Some(_)) => {
                    return Err(ContractValidationError::InvalidValue {
                        field: "cancel_replace_order_success.replacement_acknowledgement",
                    });
                }
                (Some(replacement), None) => {
                    replacement.validate_contract()?;
                    replacement.order.as_ref()
                }
                (None, Some(acknowledgement)) => {
                    acknowledgement.validate_contract()?;
                    acknowledgement.order.as_ref()
                }
                (None, None) if replacement_status == v1::CancelReplaceLegStatus::Success => {
                    return Err(ContractValidationError::MissingField {
                        field: "cancel_replace_order_success.replacement_order",
                    });
                }
                (None, None) => None,
            };
        if let (Some(canceled), Some(replacement_reference)) =
            (&self.canceled_order, replacement_reference)
        {
            let canceled_reference = canceled.order.as_ref().expect("order fact validated");
            if canceled_reference.account_scope != replacement_reference.account_scope
                || canceled_reference.instrument != replacement_reference.instrument
                || canceled_reference.client_order_id == replacement_reference.client_order_id
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "cancel_replace_order_success.orders",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::CancelReplaceOrderResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        for fill in &self.fills {
            fill.validate_contract()?;
        }
        validate_row_refusals(&self.refused_rows)?;
        for read in &self.identity_reads {
            read.validate_contract()?;
        }
        if let Some(problem) = &self.record_problem {
            problem.validate_contract()?;
        }
        use v1::cancel_replace_order_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Replaced(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_mutation_failure(value),
            None => missing_outcome("cancel_replace_order_result.outcome"),
        }
    }
}

impl ValidateVenueRead for v1::GetOrderRequest {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError> {
        required_venue_read_context(
            "get_order_request.context",
            self.context.as_ref(),
            selector_account(self.order.as_ref()),
        )?;
        self.order
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "get_order_request.order",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::OrderRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(freshness) = &self.freshness {
            freshness.validate_contract()?;
        }
        validate_namespace(self.namespace.as_deref())?;
        let order = self
            .order
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "order_record.order",
            })?;
        order.validate_contract()?;
        if let Some(side) = self.side {
            known_nonzero_enum::<v1::OrderSide>("order_record.side", side)?;
        }
        if let Some(original_size) = &self.original_size {
            original_size.validate_contract()?;
        }
        match self.order_type {
            Some(order_type) => {
                let order_type =
                    known_nonzero_enum::<v1::OrderType>("order_record.order_type", order_type)?;
                match order_type {
                    v1::OrderType::Limit => {
                        required_positive_decimal("order_record.price", self.price.as_ref())?;
                        let constraint = self.execution_constraint.ok_or(
                            ContractValidationError::MissingField {
                                field: "order_record.execution_constraint",
                            },
                        )?;
                        let constraint = known_nonzero_enum::<v1::OrderExecutionConstraint>(
                            "order_record.execution_constraint",
                            constraint,
                        )?;
                        match (constraint, self.expires_at.as_ref()) {
                            (v1::OrderExecutionConstraint::Gtd, Some(expires_at)) => {
                                validate_required_timestamp_kind(
                                    "order_record.expires_at",
                                    Some(expires_at),
                                    v1::TimestampKind::SourceEvent,
                                )?;
                            }
                            (v1::OrderExecutionConstraint::Gtd, None) => {
                                return Err(ContractValidationError::MissingField {
                                    field: "order_record.expires_at",
                                });
                            }
                            (_, Some(_)) => {
                                return Err(ContractValidationError::InvalidValue {
                                    field: "order_record.expires_at",
                                });
                            }
                            (_, None) => {}
                        }
                    }
                    v1::OrderType::Market | v1::OrderType::OptimalLimitIoc => {
                        if self.price.is_some()
                            || self.execution_constraint.is_some()
                            || self.expires_at.is_some()
                        {
                            return Err(ContractValidationError::InvalidValue {
                                field: "order_record.market_order_options",
                            });
                        }
                    }
                    v1::OrderType::Unspecified => unreachable!(),
                }
            }
            None => {
                // A foreign order carries no caller request, so no request-shaped
                // field may appear either.
                if self.side.is_some()
                    || self.original_size.is_some()
                    || self.price.is_some()
                    || self.execution_constraint.is_some()
                    || self.expires_at.is_some()
                    || self.reduce_only.is_some()
                {
                    return Err(ContractValidationError::InvalidValue {
                        field: "order_record.order_type",
                    });
                }
            }
        }
        if let Some(executed) = &self.executed_quantity {
            validate_nonnegative_decimal("order_record.executed_quantity", executed)?;
        }
        if let Some(cumulative) = &self.cumulative_quote_quantity {
            validate_nonnegative_decimal("order_record.cumulative_quote_quantity", cumulative)?;
        }
        validate_value_origin(
            "order_record.cumulative_quote_quantity_origin",
            self.cumulative_quote_quantity.is_some(),
            self.cumulative_quote_quantity_origin,
        )?;
        validate_value_origin(
            "order_record.position_side_origin",
            self.position_side.is_some(),
            self.position_side_origin,
        )?;
        let state = known_nonzero_enum::<v1::OrderState>("order_record.state", self.state)?;
        match state {
            v1::OrderState::Terminal => {
                let reason = self
                    .terminal_reason
                    .ok_or(ContractValidationError::MissingField {
                        field: "order_record.terminal_reason",
                    })?;
                known_nonzero_enum::<v1::TerminalOrderReason>(
                    "order_record.terminal_reason",
                    reason,
                )?;
                match (&self.terminal_at, self.terminal_time_absence) {
                    (Some(time), None) => validate_required_timestamp_kind(
                        "order_record.terminal_at",
                        Some(time),
                        v1::TimestampKind::SourceEvent,
                    )?,
                    (None, Some(absence)) => {
                        known_nonzero_enum::<v1::TerminalTimeAbsence>(
                            "order_record.terminal_time_absence",
                            absence,
                        )?;
                    }
                    _ => {
                        return Err(ContractValidationError::InvalidValue {
                            field: "order_record.terminal_time",
                        });
                    }
                }
            }
            v1::OrderState::Live => {
                if self.terminal_reason.is_some()
                    || self.terminal_at.is_some()
                    || self.terminal_time_absence.is_some()
                {
                    return Err(ContractValidationError::InvalidValue {
                        field: "order_record.terminal_reason",
                    });
                }
            }
            v1::OrderState::Unspecified => unreachable!(),
        }
        if let Some(position_side) = self.position_side {
            known_nonzero_enum::<v1::PositionSide>("order_record.position_side", position_side)?;
        }
        if let Some(venue_status) = &self.venue_status {
            require_trimmed("order_record.venue_status", venue_status)?;
        }
        if let Some(cumulative) = &self.venue_cumulative_filled_quantity {
            validate_nonnegative_decimal(
                "order_record.venue_cumulative_filled_quantity",
                cumulative,
            )?;
        }
        validate_required_timestamp_kind(
            "order_record.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(source_time) = &self.source_time {
            validate_source_timestamp("order_record.source_time", source_time)?;
        }

        Ok(())
    }
}

impl ValidateContract for v1::OrderAbsent {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.order
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "order_absent.order",
            })?
            .validate_contract()?;
        validate_required_timestamp_kind(
            "order_absent.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::GetOrderResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(problem) = &self.record_problem {
            problem.validate_contract()?;
        }
        use v1::get_order_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Order(value)) => value.validate_contract(),
            Some(Outcome::Absent(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_order_result.outcome"),
        }
    }
}

impl ValidateVenueRead for v1::GetOpenOrdersRequest {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError> {
        required_venue_read_context(
            "get_open_orders_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_open_orders_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        if let Some(instrument) = &self.instrument {
            instrument.validate_contract()?;
            require_scope_instrument_match("get_open_orders_request", scope, instrument)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::OrderRecordBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(freshness) = &self.freshness {
            freshness.validate_contract()?;
        }
        validate_row_refusals(&self.refused_rows)?;
        for (index, order) in self.orders.iter().enumerate() {
            order.validate_contract()?;
            if self.orders[..index]
                .iter()
                .any(|previous| previous.order == order.order)
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "order_record_batch.orders",
                });
            }
        }
        validate_required_timestamp_kind(
            "order_record_batch.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

pub fn validate_open_order_batch(
    batch: &v1::OrderRecordBatch,
) -> Result<(), ContractValidationError> {
    batch.validate_contract()?;
    for order in &batch.orders {
        let state = known_nonzero_enum::<v1::OrderState>(
            "get_open_orders_result.batch.orders[].state",
            order.state,
        )?;
        if !matches!(state, v1::OrderState::Live) {
            return Err(ContractValidationError::InvalidValue {
                field: "get_open_orders_result.batch.orders[].state",
            });
        }
    }
    Ok(())
}

impl ValidateContract for v1::GetOpenOrdersResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_open_orders_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Batch(value)) => validate_open_order_batch(value),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_open_orders_result.outcome"),
        }
    }
}

impl ValidateContract for v1::SpotBalance {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_nonnegative_decimal("spot_balance.free", self.free.as_ref())?;
        required_nonnegative_decimal("spot_balance.locked", self.locked.as_ref())?;
        optional_nonnegative_decimal("spot_balance.total_balance", self.total_balance.as_ref())
    }
}

impl ValidateContract for v1::FuturesBalance {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        optional_nonnegative_decimal(
            "futures_balance.wallet_balance",
            self.wallet_balance.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "futures_balance.available_balance",
            self.available_balance.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "futures_balance.margin_balance",
            self.margin_balance.as_ref(),
        )?;
        if let Some(unrealized_profit) = &self.unrealized_profit {
            unrealized_profit.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::CrossMarginBalance {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_nonnegative_decimal("cross_margin_balance.free", self.free.as_ref())?;
        required_nonnegative_decimal("cross_margin_balance.locked", self.locked.as_ref())?;
        required_nonnegative_decimal("cross_margin_balance.borrowed", self.borrowed.as_ref())?;
        required_nonnegative_decimal("cross_margin_balance.interest", self.interest.as_ref())?;
        required_decimal("cross_margin_balance.net_asset", self.net_asset.as_ref())
    }
}

impl ValidateContract for v1::UnifiedBalance {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_nonnegative_decimal(
            "unified_balance.wallet_balance",
            self.wallet_balance.as_ref(),
        )?;
        required_decimal("unified_balance.equity", self.equity.as_ref())?;
        if let Some(available_balance) = &self.available_balance {
            validate_nonnegative_decimal("unified_balance.available_balance", available_balance)?;
        }
        optional_nonnegative_decimal("unified_balance.borrowed", self.borrowed.as_ref())?;
        if let Some(unrealized_profit) = &self.unrealized_profit {
            unrealized_profit.validate_contract()?;
        }
        optional_nonnegative_decimal("unified_balance.spot_borrow", self.spot_borrow.as_ref())?;
        Ok(())
    }
}

impl ValidateContract for v1::FundingBalance {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_nonnegative_decimal(
            "funding_balance.available_balance",
            self.available_balance.as_ref(),
        )?;
        required_nonnegative_decimal(
            "funding_balance.frozen_balance",
            self.frozen_balance.as_ref(),
        )
    }
}

impl ValidateContract for v1::BalanceRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(freshness) = &self.freshness {
            freshness.validate_contract()?;
        }
        require_asset("balance_record.asset", &self.asset)?;
        use v1::balance_record::Balance;
        match self.balance.as_ref() {
            Some(Balance::Spot(value)) => value.validate_contract(),
            Some(Balance::Futures(value)) => value.validate_contract(),
            Some(Balance::CrossMargin(value)) => value.validate_contract(),
            Some(Balance::Unified(value)) => value.validate_contract(),
            Some(Balance::Funding(value)) => value.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "balance_record.balance",
            }),
        }
    }
}

impl ValidateContract for v1::PositionRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(freshness) = &self.freshness {
            freshness.validate_contract()?;
        }
        let instrument =
            required_instrument("position_record.instrument", self.instrument.as_ref())?;
        if instrument.market_type != v1::MarketType::Futures as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "position_record.instrument.market_type",
            });
        }
        known_nonzero_enum::<v1::PositionSide>(
            "position_record.position_side",
            self.position_side,
        )?;
        required_decimal("position_record.quantity", self.quantity.as_ref())?;
        if let Some(entry_price) = &self.entry_price {
            validate_nonnegative_decimal("position_record.entry_price", entry_price)?;
        }
        if let Some(mark_price) = &self.mark_price {
            validate_nonnegative_decimal("position_record.mark_price", mark_price)?;
        }
        if let Some(price) = &self.liquidation_price {
            validate_nonnegative_decimal("position_record.liquidation_price", price)?;
        }
        if let Some(notional) = &self.notional {
            notional.validate_contract()?;
        }
        validate_value_origin(
            "position_record.notional_origin",
            self.notional.is_some(),
            self.notional_origin,
        )?;
        if let Some(unrealized_pnl) = &self.unrealized_pnl {
            unrealized_pnl.validate_contract()?;
        }
        if self.leverage == Some(0) {
            return Err(ContractValidationError::InvalidValue {
                field: "position_record.leverage",
            });
        }
        if let Some(value) = &self.leverage_value {
            validate_positive_decimal("position_record.leverage_value", value)?;
        }
        if let Some(margin_mode) = self.margin_mode {
            known_nonzero_enum::<v1::MarginMode>("position_record.margin_mode", margin_mode)?;
        }
        if let Some(time) = &self.update_time {
            validate_source_timestamp("position_record.update_time", time)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::AccountTotals {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(asset) = &self.asset {
            require_asset("account_totals.asset", asset)?;
        }
        optional_nonnegative_decimal(
            "account_totals.wallet_balance",
            self.wallet_balance.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "account_totals.available_balance",
            self.available_balance.as_ref(),
        )?;
        if let Some(value) = &self.unrealized_profit {
            value.validate_contract()?;
        }
        optional_nonnegative_decimal(
            "account_totals.margin_balance",
            self.margin_balance.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "account_totals.initial_margin",
            self.initial_margin.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "account_totals.maintenance_margin",
            self.maintenance_margin.as_ref(),
        )?;
        optional_nonnegative_decimal("account_totals.margin_ratio", self.margin_ratio.as_ref())
    }
}

impl ValidateContract for v1::AccountPermissions {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        Ok(())
    }
}

impl ValidateContract for v1::AccountSnapshot {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(freshness) = &self.freshness {
            freshness.validate_contract()?;
        }
        let scope = required_account_scope(
            "account_snapshot.account_scope",
            self.account_scope.as_ref(),
        )?;
        validate_required_timestamp_kind(
            "account_snapshot.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(source_update_time) = &self.source_update_time {
            crate::validation::validate_timestamp_kind(
                "account_snapshot.source_update_time",
                source_update_time,
                v1::TimestampKind::SourceTransaction,
            )?;
        }
        self.permissions
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "account_snapshot.permissions",
            })?
            .validate_contract()?;
        if let Some(totals) = &self.totals {
            totals.validate_contract()?;
        }
        validate_row_refusals(&self.refused_rows)?;
        validate_balance_records(scope, &self.balances)?;
        validate_position_records(scope, &self.positions)
    }
}

impl ValidateVenueRead for v1::GetAccountSnapshotRequest {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError> {
        required_venue_read_context(
            "get_account_snapshot_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        required_account_scope(
            "get_account_snapshot_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        Ok(())
    }
}

impl ValidateContract for v1::GetAccountSnapshotResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_account_snapshot_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Snapshot(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_account_snapshot_result.outcome"),
        }
    }
}

impl ValidateVenueRead for v1::GetBalancesRequest {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError> {
        required_venue_read_context(
            "get_balances_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        required_account_scope(
            "get_balances_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        validate_unique_assets("get_balances_request.assets", &self.assets)
    }
}

impl ValidateContract for v1::BalanceBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(freshness) = &self.freshness {
            freshness.validate_contract()?;
        }
        let scope =
            required_account_scope("balance_batch.account_scope", self.account_scope.as_ref())?;
        validate_required_timestamp_kind(
            "balance_batch.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        validate_row_refusals(&self.refused_rows)?;
        validate_balance_records(scope, &self.balances)
    }
}

impl ValidateContract for v1::GetBalancesResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_balances_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Batch(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_balances_result.outcome"),
        }
    }
}

impl ValidateVenueRead for v1::GetPositionsRequest {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError> {
        required_venue_read_context(
            "get_positions_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_positions_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        if !wallet_supports_futures(
            v1::WalletKind::try_from(scope.wallet).expect("wallet validated"),
        ) {
            return Err(ContractValidationError::InvalidValue {
                field: "get_positions_request.account_scope.wallet",
            });
        }
        if let Some(instrument) = &self.instrument {
            instrument.validate_contract()?;
            require_scope_instrument_match("get_positions_request", scope, instrument)?;
            if instrument.market_type != v1::MarketType::Futures as i32 {
                return Err(ContractValidationError::InvalidValue {
                    field: "get_positions_request.instrument.market_type",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::PositionBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(freshness) = &self.freshness {
            freshness.validate_contract()?;
        }
        let scope =
            required_account_scope("position_batch.account_scope", self.account_scope.as_ref())?;
        validate_required_timestamp_kind(
            "position_batch.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        validate_row_refusals(&self.refused_rows)?;
        validate_position_records(scope, &self.positions)
    }
}

impl ValidateContract for v1::GetPositionsResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_positions_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Batch(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_positions_result.outcome"),
        }
    }
}

impl ValidateContract for v1::FillRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_namespace(self.namespace.as_deref())?;
        required_instrument("fill_record.instrument", self.instrument.as_ref())?;
        if !self.client_order_id.is_empty() || self.namespace.as_deref() != Some("foreign") {
            require_trimmed("fill_record.client_order_id", &self.client_order_id)?;
        }
        require_trimmed("fill_record.exchange_order_id", &self.exchange_order_id)?;
        require_trimmed("fill_record.trade_id", &self.trade_id)?;
        if let Some(side) = self.position_side {
            known_nonzero_enum::<v1::PositionSide>("fill_record.position_side", side)?;
        }
        if let Some(kind) = &self.native_execution_type {
            require_trimmed("fill_record.native_execution_type", kind)?;
        }
        if let Some(cause) = self.forced_cause {
            known_nonzero_enum::<v1::ForcedExecutionCause>("fill_record.forced_cause", cause)?;
        }
        known_nonzero_enum::<v1::OrderSide>("fill_record.side", self.side)?;
        required_positive_decimal("fill_record.price", self.price.as_ref())?;
        required_positive_decimal("fill_record.quantity", self.quantity.as_ref())?;
        required_positive_decimal("fill_record.quote_quantity", self.quote_quantity.as_ref())?;
        known_nonzero_enum::<v1::ValueOrigin>(
            "fill_record.quote_quantity_origin",
            self.quote_quantity_origin,
        )?;
        validate_value_origin(
            "fill_record.is_maker_origin",
            self.is_maker.is_some(),
            self.is_maker_origin,
        )?;
        required_nonnegative_decimal("fill_record.commission", self.commission.as_ref())?;
        require_asset("fill_record.commission_asset", &self.commission_asset)?;
        validate_optional_rebate(
            "fill_record.rebate",
            self.rebate.as_ref(),
            "fill_record.rebate_asset",
            self.rebate_asset.as_deref(),
        )?;
        if let Some(amount) = &self.realized_pnl {
            amount.validate_contract()?;
        }
        if let Some(asset) = &self.realized_pnl_asset {
            require_asset("fill_record.realized_pnl_asset", asset)?;
            if self.realized_pnl.is_none() {
                return Err(ContractValidationError::MissingField {
                    field: "fill_record.realized_pnl",
                });
            }
        }
        validate_required_timestamp_kind(
            "fill_record.transact_time",
            self.transact_time.as_ref(),
            v1::TimestampKind::SourceTransaction,
        )
    }
}

/// API-specific identity semantics. A nonunique label proves neither outcome
/// nor absence after dispatch, even when a query returns zero or one match.
///
/// Deprecated: the venue declaration owns the value as
/// `MarketDeclaration::placement_identity_semantics`; this helper remains for
/// consumers that do not depend on `exi-venues`.
#[deprecated(note = "read the venue declaration's placement_identity_semantics")]
#[must_use]
pub const fn placement_identity_semantics(
    venue: v1::ExiVenue,
    market: v1::MarketType,
) -> v1::PlacementIdentitySemantics {
    match (venue, market) {
        (v1::ExiVenue::Unspecified, _) | (_, v1::MarketType::Unspecified) => {
            v1::PlacementIdentitySemantics::Unspecified
        }
        (v1::ExiVenue::Coinbase, v1::MarketType::Futures) => {
            v1::PlacementIdentitySemantics::NonuniqueLabel
        }
        _ => v1::PlacementIdentitySemantics::UniqueClientId,
    }
}

/// Whether this lane can expose only native entries. Individual history
/// batches may still refuse ordinary completeness when adjustments are present.
#[must_use]
pub const fn native_execution_entries_only(_venue: v1::ExiVenue, _market: v1::MarketType) -> bool {
    false
}

impl ValidateContract for v1::CancelSubmissionAcknowledgement {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.order
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "cancel_submission.order",
            })?
            .validate_contract()?;
        if let Some(status) = &self.venue_status {
            require_trimmed("cancel_submission.venue_status", status)?;
        }
        if let Some(time) = &self.source_time {
            validate_source_timestamp("cancel_submission.source_time", time)?;
        }
        validate_required_timestamp_kind(
            "cancel_submission.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::NativeExecutionEntry {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_instrument(
            "native_execution_entry.instrument",
            self.instrument.as_ref(),
        )?;
        require_trimmed("native_execution_entry.entry_id", &self.entry_id)?;
        require_trimmed("native_execution_entry.native_kind", &self.native_kind)?;
        validate_namespace(self.namespace.as_deref())?;
        for (field, value) in [
            ("native_execution_entry.trade_id", &self.trade_id),
            (
                "native_execution_entry.exchange_order_id",
                &self.exchange_order_id,
            ),
            (
                "native_execution_entry.client_order_id",
                &self.client_order_id,
            ),
            (
                "native_execution_entry.native_account_id",
                &self.native_account_id,
            ),
            (
                "native_execution_entry.native_portfolio_id",
                &self.native_portfolio_id,
            ),
        ] {
            if let Some(value) = value {
                require_trimmed(field, value)?;
            }
        }
        if let Some(side) = self.side {
            known_nonzero_enum::<v1::OrderSide>("native_execution_entry.side", side)?;
        }
        for decimal in [&self.price, &self.size, &self.commission]
            .into_iter()
            .flatten()
        {
            decimal.validate_contract()?;
        }
        for asset in [&self.price_asset, &self.size_asset, &self.commission_asset]
            .into_iter()
            .flatten()
        {
            require_asset("native_execution_entry.asset", asset)?;
        }
        for (index, component) in self.components.iter().enumerate() {
            require_trimmed(
                "native_execution_entry.component.native_field",
                &component.native_field,
            )?;
            component
                .value
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "native_execution_entry.component.value",
                })?
                .validate_contract()?;
            if let Some(asset) = &component.asset {
                require_asset("native_execution_entry.component.asset", asset)?;
            }
            if self.components[..index]
                .iter()
                .any(|prior| prior.native_field == component.native_field)
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "native_execution_entry.components",
                });
            }
        }
        if let Some(time) = &self.trade_time {
            validate_required_timestamp_kind(
                "native_execution_entry.trade_time",
                Some(time),
                v1::TimestampKind::SourceTransaction,
            )?;
        }
        if let Some(time) = &self.sequence_time {
            validate_source_timestamp("native_execution_entry.sequence_time", time)?;
        }
        validate_required_timestamp_kind(
            "native_execution_entry.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

fn validate_native_entries(
    scope: &v1::ExecutionAccountScope,
    entries: &[v1::NativeExecutionEntry],
) -> Result<(), ContractValidationError> {
    for (index, entry) in entries.iter().enumerate() {
        entry.validate_contract()?;
        require_scope_instrument_match(
            "native_execution_entries",
            scope,
            entry
                .instrument
                .as_ref()
                .expect("entry instrument validated"),
        )?;
        if entries[..index].iter().any(|previous| {
            previous.instrument == entry.instrument && previous.entry_id == entry.entry_id
        }) {
            return Err(ContractValidationError::InvalidValue {
                field: "native_execution_entries.entry_id",
            });
        }
    }
    Ok(())
}

impl ValidateVenueRead for v1::GetFillsRequest {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError> {
        required_venue_read_context(
            "get_fills_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_fills_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument =
            required_instrument("get_fills_request.instrument", self.instrument.as_ref())?;
        require_scope_instrument_match("get_fills_request", scope, instrument)?;
        if let Some(client_order_id) = &self.client_order_id {
            validate_client_order_id(
                "get_fills_request.client_order_id",
                client_order_id,
                instrument.venue,
            )?;
        }
        if let Some(exchange_order_id) = &self.exchange_order_id {
            require_trimmed("get_fills_request.exchange_order_id", exchange_order_id)?;
        }
        if let Some(start_time) = &self.start_time {
            validate_source_timestamp("get_fills_request.start_time", start_time)?;
        }
        if let Some(end_time) = &self.end_time_exclusive {
            validate_source_timestamp("get_fills_request.end_time_exclusive", end_time)?;
            if self.start_time.is_none() {
                return Err(ContractValidationError::InvalidValue {
                    field: "get_fills_request.window",
                });
            }
        }
        if self.limit == 0 || self.limit > MAX_FILL_PAGE_SIZE {
            return Err(ContractValidationError::InvalidValue {
                field: "get_fills_request.limit",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::FillBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(freshness) = &self.freshness {
            freshness.validate_contract()?;
        }
        let scope =
            required_account_scope("fill_batch.account_scope", self.account_scope.as_ref())?;
        validate_native_entries(scope, &self.native_entries)?;
        if self.native_entries_only && !self.fills.is_empty() {
            return Err(ContractValidationError::InvalidValue {
                field: "execution_history.native_entries_only",
            });
        }
        validate_row_refusals(&self.refused_rows)?;
        for (index, fill) in self.fills.iter().enumerate() {
            fill.validate_contract()?;
            let instrument = fill.instrument.as_ref().expect("fill instrument validated");
            require_scope_instrument_match("fill_batch", scope, instrument)?;
            if self.fills[..index].iter().any(|previous| {
                previous.instrument == fill.instrument && previous.trade_id == fill.trade_id
            }) {
                return Err(ContractValidationError::InvalidValue {
                    field: "fill_batch.fills",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::GetFillsResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_fills_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Batch(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_fills_result.outcome"),
        }
    }
}

impl ValidateContract for v1::GetFundingIncomeRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_read_context(
            "get_funding_income_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_funding_income_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        if !wallet_supports_futures(
            v1::WalletKind::try_from(scope.wallet).expect("wallet validated"),
        ) {
            return Err(ContractValidationError::InvalidValue {
                field: "get_funding_income_request.account_scope.wallet",
            });
        }
        let instrument = required_instrument(
            "get_funding_income_request.instrument",
            self.instrument.as_ref(),
        )?;
        require_scope_instrument_match("get_funding_income_request", scope, instrument)?;
        if instrument.market_type != v1::MarketType::Futures as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "get_funding_income_request.instrument.market_type",
            });
        }
        let start = required_source_transaction_time(
            "get_funding_income_request.start_time",
            self.start_time.as_ref(),
        )?;
        let end = required_source_transaction_time(
            "get_funding_income_request.end_time_inclusive",
            self.end_time_inclusive.as_ref(),
        )?;
        if start > end {
            return Err(ContractValidationError::InvalidValue {
                field: "get_funding_income_request.time_range",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::FundingIncomeRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_namespace(self.namespace.as_deref())?;
        let instrument =
            required_instrument("funding_income_record.instrument", self.instrument.as_ref())?;
        if instrument.market_type != v1::MarketType::Futures as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "funding_income_record.instrument.market_type",
            });
        }
        require_trimmed("funding_income_record.income_type", &self.income_type)?;
        required_decimal("funding_income_record.income", self.income.as_ref())?;
        require_asset("funding_income_record.asset", &self.asset)?;
        if let Some(side) = self.position_side {
            known_nonzero_enum::<v1::PositionSide>("funding_income_record.position_side", side)?;
        }
        validate_value_origin(
            "funding_income_record.position_side_origin",
            self.position_side.is_some(),
            self.position_side_origin,
        )?;
        for value in [
            &self.settlement_position_quantity,
            &self.settlement_side_rate,
            &self.native_trade_price,
        ]
        .into_iter()
        .flatten()
        {
            value.validate_contract()?;
        }
        if let Some(side) = &self.native_side {
            require_trimmed("funding_income_record.native_side", side)?;
        }
        validate_required_timestamp_kind(
            "funding_income_record.transact_time",
            self.transact_time.as_ref(),
            v1::TimestampKind::SourceTransaction,
        )?;
        require_trimmed("funding_income_record.transaction_id", &self.transaction_id)
    }
}

impl ValidateContract for v1::FundingIncomeBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = required_account_scope(
            "funding_income_batch.account_scope",
            self.account_scope.as_ref(),
        )?;
        validate_row_refusals(&self.refused_rows)?;
        for (index, record) in self.records.iter().enumerate() {
            record.validate_contract()?;
            let instrument = record
                .instrument
                .as_ref()
                .expect("funding income instrument validated");
            require_scope_instrument_match("funding_income_batch", scope, instrument)?;
            if self.records[..index].iter().any(|previous| {
                previous.instrument == record.instrument
                    && previous.income_type == record.income_type
                    && previous.transaction_id == record.transaction_id
            }) {
                return Err(ContractValidationError::InvalidValue {
                    field: "funding_income_batch.records",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::FundingIncomeChunk {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_row_refusals(&self.refused_rows)?;
        for (index, record) in self.records.iter().enumerate() {
            record.validate_contract()?;
            if self.records[..index].iter().any(|previous| {
                previous.instrument == record.instrument
                    && previous.income_type == record.income_type
                    && previous.transaction_id == record.transaction_id
            }) {
                return Err(ContractValidationError::InvalidValue {
                    field: "funding_income_chunk.records",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::FundingIncomeCompletion {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = required_account_scope(
            "funding_income_completion.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument = required_instrument(
            "funding_income_completion.instrument",
            self.instrument.as_ref(),
        )?;
        require_scope_instrument_match("funding_income_completion", scope, instrument)?;
        let start = required_source_transaction_time(
            "funding_income_completion.start_time",
            self.start_time.as_ref(),
        )?;
        let end = required_source_transaction_time(
            "funding_income_completion.end_time_inclusive",
            self.end_time_inclusive.as_ref(),
        )?;
        if start > end {
            return Err(ContractValidationError::InvalidValue {
                field: "funding_income_completion.time_range",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::FundingIncomeItem {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::funding_income_item::Item;
        match &self.item {
            Some(Item::Chunk(value)) => value.validate_contract(),
            Some(Item::Completion(value)) => value.validate_contract(),
            Some(Item::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("funding_income_item.item"),
        }
    }
}

impl ValidateContract for v1::GetFundingIncomeResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_funding_income_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Batch(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_funding_income_result.outcome"),
        }
    }
}

impl ValidateVenueRead for v1::GetFeeRatesRequest {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError> {
        required_venue_read_context(
            "get_fee_rates_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_fee_rates_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument =
            required_instrument("get_fee_rates_request.instrument", self.instrument.as_ref())?;
        require_scope_instrument_match("get_fee_rates_request", scope, instrument)
    }
}

impl ValidateContract for v1::FeeRateSnapshot {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = required_account_scope(
            "fee_rate_snapshot.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument =
            required_instrument("fee_rate_snapshot.instrument", self.instrument.as_ref())?;
        require_scope_instrument_match("fee_rate_snapshot", scope, instrument)?;
        required_nonnegative_decimal(
            "fee_rate_snapshot.maker_fee_bps",
            self.maker_fee_bps.as_ref(),
        )?;
        required_nonnegative_decimal(
            "fee_rate_snapshot.taker_fee_bps",
            self.taker_fee_bps.as_ref(),
        )?;
        if let Some(rebate_bps) = &self.maker_rebate_bps {
            validate_positive_decimal("fee_rate_snapshot.maker_rebate_bps", rebate_bps)?;
        }
        if let Some(rebate_bps) = &self.taker_rebate_bps {
            validate_positive_decimal("fee_rate_snapshot.taker_rebate_bps", rebate_bps)?;
        }
        validate_required_timestamp_kind(
            "fee_rate_snapshot.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::GetFeeRatesResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_fee_rates_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Snapshot(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_fee_rates_result.outcome"),
        }
    }
}

impl ValidateVenueRead for v1::GetLeverageBracketsRequest {
    fn validate_venue_read(&self) -> Result<(), ContractValidationError> {
        required_venue_read_context(
            "get_leverage_brackets_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_leverage_brackets_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument = required_instrument(
            "get_leverage_brackets_request.instrument",
            self.instrument.as_ref(),
        )?;
        if instrument.market_type != v1::MarketType::Futures as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "get_leverage_brackets_request.instrument.market_type",
            });
        }
        require_scope_instrument_match("get_leverage_brackets_request", scope, instrument)
    }
}

impl ValidateContract for v1::LeverageBracketSnapshot {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = required_account_scope(
            "leverage_bracket_snapshot.account_scope",
            self.account_scope.as_ref(),
        )?;
        let table = self
            .table
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "leverage_bracket_snapshot.table",
            })?;
        table.validate_contract()?;
        let instrument = required_instrument(
            "leverage_bracket_snapshot.table.instrument",
            table.instrument.as_ref(),
        )?;
        require_scope_instrument_match("leverage_bracket_snapshot", scope, instrument)?;
        if let Some(coefficient) = &self.notional_coefficient {
            validate_positive_decimal(
                "leverage_bracket_snapshot.notional_coefficient",
                coefficient,
            )?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::GetLeverageBracketsResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_leverage_brackets_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Snapshot(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_leverage_brackets_result.outcome"),
        }
    }
}

fn validate_okx_account(
    account: Option<&v1::AccountIdentity>,
) -> Result<(), ContractValidationError> {
    let account = account.ok_or(ContractValidationError::MissingField {
        field: "okx_account_configuration.account",
    })?;
    account.validate_contract()?;
    if account.venue != v1::ExiVenue::Okx as i32 {
        return Err(ContractValidationError::InvalidValue {
            field: "okx_account_configuration.account.venue",
        });
    }
    Ok(())
}

fn validate_okx_leverage_target(
    target: &v1::OkxLeverageTarget,
) -> Result<(), ContractValidationError> {
    let instrument = target
        .instrument
        .as_ref()
        .ok_or(ContractValidationError::MissingField {
            field: "okx_leverage_target.instrument",
        })?;
    instrument.validate_contract()?;
    if instrument.venue != v1::ExiVenue::Okx as i32
        || instrument.market_type != v1::MarketType::Futures as i32
    {
        return Err(ContractValidationError::InvalidValue {
            field: "okx_leverage_target.instrument",
        });
    }
    let margin_mode = known_nonzero_enum::<v1::MarginMode>(
        "okx_leverage_target.margin_mode",
        target.margin_mode,
    )?;
    if !matches!(
        margin_mode,
        v1::MarginMode::Cross | v1::MarginMode::Isolated
    ) {
        return Err(ContractValidationError::InvalidValue {
            field: "okx_leverage_target.margin_mode",
        });
    }
    Ok(())
}

impl ValidateContract for v1::OkxLeverageTarget {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_okx_leverage_target(self)
    }
}

impl ValidateContract for v1::GetOkxAccountConfigurationRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_read_context(
            "get_okx_account_configuration_request.context",
            self.context.as_ref(),
            self.account.as_ref(),
        )?;
        validate_okx_account(self.account.as_ref())?;
        if let Some(target) = &self.leverage_target {
            target.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::ApplyOkxAccountConfigurationRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_mutation(
            "apply_okx_account_configuration_request.mutation",
            self.mutation.as_ref(),
            self.account.as_ref(),
        )?;
        validate_okx_account(self.account.as_ref())?;
        let action = known_nonzero_enum::<v1::OkxAccountAdminAction>(
            "apply_okx_account_configuration_request.action",
            self.action,
        )?;
        match action {
            v1::OkxAccountAdminAction::SetFuturesMode
            | v1::OkxAccountAdminAction::SetNetPositionMode => {
                if self.leverage_target.is_some() || self.leverage.is_some() {
                    return Err(ContractValidationError::InvalidValue {
                        field: "apply_okx_account_configuration_request.action_options",
                    });
                }
            }
            v1::OkxAccountAdminAction::SetLeverage => {
                self.leverage_target
                    .as_ref()
                    .ok_or(ContractValidationError::MissingField {
                        field: "apply_okx_account_configuration_request.leverage_target",
                    })?
                    .validate_contract()?;
                if self.leverage == Some(0) || self.leverage.is_none() {
                    return Err(ContractValidationError::InvalidValue {
                        field: "apply_okx_account_configuration_request.leverage",
                    });
                }
            }
            v1::OkxAccountAdminAction::Unspecified => unreachable!(),
        }
        Ok(())
    }
}

impl ValidateContract for v1::OkxAccountConfiguration {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_okx_account(self.account.as_ref())?;
        match (&self.leverage_target, self.leverage) {
            (Some(target), Some(leverage)) if leverage > 0 => target.validate_contract()?,
            (None, None) => {}
            _ => {
                return Err(ContractValidationError::InvalidValue {
                    field: "okx_account_configuration.leverage",
                });
            }
        }
        validate_required_timestamp_kind(
            "okx_account_configuration.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::GetOkxAccountConfigurationResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_okx_account_configuration_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Configuration(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_okx_account_configuration_result.outcome"),
        }
    }
}

impl ValidateContract for v1::ApplyOkxAccountConfigurationResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::apply_okx_account_configuration_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Configuration(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_mutation_failure(value),
            None => missing_outcome("apply_okx_account_configuration_result.outcome"),
        }
    }
}

impl ValidateContract for v1::TransferRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_mutation(
            "transfer_request.mutation",
            self.mutation.as_ref(),
            self.account.as_ref(),
        )?;
        let account = self
            .account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "transfer_request.account",
            })?;
        account.validate_contract()?;
        let source = known_nonzero_enum::<v1::WalletKind>(
            "transfer_request.source_wallet",
            self.source_wallet,
        )?;
        let destination = known_nonzero_enum::<v1::WalletKind>(
            "transfer_request.destination_wallet",
            self.destination_wallet,
        )?;
        if source == destination {
            return Err(ContractValidationError::InvalidValue {
                field: "transfer_request.wallets",
            });
        }
        require_asset("transfer_request.asset", &self.asset)?;
        required_positive_decimal("transfer_request.amount", self.amount.as_ref())
    }
}

impl ValidateContract for v1::TransferRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_namespace(self.namespace.as_deref())?;
        self.account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "transfer_record.account",
            })?
            .validate_contract()?;
        let source = known_nonzero_enum::<v1::WalletKind>(
            "transfer_record.source_wallet",
            self.source_wallet,
        )?;
        let destination = known_nonzero_enum::<v1::WalletKind>(
            "transfer_record.destination_wallet",
            self.destination_wallet,
        )?;
        if source == destination {
            return Err(ContractValidationError::InvalidValue {
                field: "transfer_record.wallets",
            });
        }
        require_asset("transfer_record.asset", &self.asset)?;
        required_positive_decimal("transfer_record.amount", self.amount.as_ref())?;
        if let Some(exchange_transfer_id) = &self.exchange_transfer_id {
            require_trimmed("transfer_record.exchange_transfer_id", exchange_transfer_id)?;
        }
        if let Some(status) = self.status {
            known_nonzero_enum::<v1::TransferStatus>("transfer_record.status", status)?;
        }
        if let Some(mutation) = &self.mutation {
            mutation.validate_contract()?;
        }
        validate_source_or_producer_timestamp(
            "transfer_record.update_time",
            self.update_time
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "transfer_record.update_time",
                })?,
        )
    }
}

impl ValidateContract for v1::TransferResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(problem) = &self.record_problem {
            problem.validate_contract()?;
        }
        use v1::transfer_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Transfer(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_mutation_failure(value),
            None => missing_outcome("transfer_result.outcome"),
        }
    }
}

impl ValidateContract for v1::GetTransferRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_read_context(
            "get_transfer_request.context",
            self.context.as_ref(),
            self.account.as_ref(),
        )?;
        let account = self
            .account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "get_transfer_request.account",
            })?;
        account.validate_contract()?;
        use v1::get_transfer_request::TransferId;
        match self.transfer_id.as_ref() {
            Some(TransferId::ExchangeTransferId(value)) => {
                require_trimmed("get_transfer_request.exchange_transfer_id", value)
            }
            None => Err(ContractValidationError::MissingField {
                field: "get_transfer_request.transfer_id",
            }),
        }?;
        if let Some(asset) = self.asset.as_deref() {
            require_asset("get_transfer_request.asset", asset)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::GetTransferResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(problem) = &self.record_problem {
            problem.validate_contract()?;
        }
        use v1::get_transfer_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Transfer(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_transfer_result.outcome"),
        }
    }
}

impl ValidateContract for v1::GetExternalTransfersRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_read_context(
            "get_external_transfers_request.context",
            self.context.as_ref(),
            self.account.as_ref(),
        )?;
        let account = self
            .account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "get_external_transfers_request.account",
            })?;
        account.validate_contract()?;
        if let Some(kind) = self.kind {
            known_nonzero_enum::<v1::ExternalTransferKind>(
                "get_external_transfers_request.kind",
                kind,
            )?;
        }
        if self.limit == 0 || self.limit > 1_000 {
            return Err(ContractValidationError::InvalidValue {
                field: "get_external_transfers_request.limit",
            });
        }
        for (index, asset) in self.assets.iter().enumerate() {
            require_asset("get_external_transfers_request.assets", asset)?;
            if self.assets[..index].contains(asset) {
                return Err(ContractValidationError::InvalidValue {
                    field: "get_external_transfers_request.assets",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::ExternalTransferRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_namespace(self.namespace.as_deref())?;
        self.account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "external_transfer_record.account",
            })?
            .validate_contract()?;
        known_nonzero_enum::<v1::ExternalTransferKind>("external_transfer_record.kind", self.kind)?;
        require_asset("external_transfer_record.asset", &self.asset)?;
        required_positive_decimal("external_transfer_record.amount", self.amount.as_ref())?;
        if let Some(status) = self.status {
            known_nonzero_enum::<v1::ExternalTransferStatus>(
                "external_transfer_record.status",
                status,
            )?;
        }
        require_trimmed(
            "external_transfer_record.source_status",
            &self.source_status,
        )?;
        for (field, value) in [
            (
                "external_transfer_record.transaction_id",
                self.transaction_id.as_ref(),
            ),
            ("external_transfer_record.network", self.network.as_ref()),
            ("external_transfer_record.address", self.address.as_ref()),
            (
                "external_transfer_record.exchange_transfer_id",
                self.exchange_transfer_id.as_ref(),
            ),
        ] {
            if let Some(value) = value {
                require_trimmed(field, value)?;
            }
        }
        match (self.fee.as_ref(), self.fee_asset.as_deref()) {
            (Some(fee), Some(asset)) => {
                validate_nonnegative_decimal("external_transfer_record.fee", fee)?;
                require_asset("external_transfer_record.fee_asset", asset)?;
            }
            (None, None) => {}
            (Some(_), None) => {
                return Err(ContractValidationError::MissingField {
                    field: "external_transfer_record.fee_asset",
                });
            }
            (None, Some(_)) => {
                return Err(ContractValidationError::InvalidValue {
                    field: "external_transfer_record.fee_asset",
                });
            }
        }
        validate_required_timestamp_kind(
            "external_transfer_record.update_time",
            self.update_time.as_ref(),
            v1::TimestampKind::SourceTransaction,
        )
    }
}

impl ValidateContract for v1::ExternalTransferBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let account = self
            .account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "external_transfer_batch.account",
            })?;
        account.validate_contract()?;
        validate_row_refusals(&self.refused_rows)?;
        for transfer in &self.transfers {
            transfer.validate_contract()?;
            if transfer.account.as_ref() != Some(account) {
                return Err(ContractValidationError::InvalidValue {
                    field: "external_transfer_batch.transfers",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::GetExternalTransfersResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_external_transfers_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Batch(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_external_transfers_result.outcome"),
        }
    }
}

impl ValidateContract for v1::LoanMutationRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_mutation(
            "loan_mutation_request.mutation",
            self.mutation.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "loan_mutation_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        require_cross_margin_scope("loan_mutation_request.account_scope.wallet", scope)?;
        known_nonzero_enum::<v1::LoanAction>("loan_mutation_request.action", self.action)?;
        require_asset("loan_mutation_request.asset", &self.asset)?;
        required_positive_decimal("loan_mutation_request.amount", self.amount.as_ref())
    }
}

impl ValidateContract for v1::LoanMutationSuccess {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_namespace(self.namespace.as_deref())?;
        known_nonzero_enum::<v1::LoanAction>("loan_mutation_success.action", self.action)?;
        require_asset("loan_mutation_success.asset", &self.asset)?;
        required_positive_decimal("loan_mutation_success.amount", self.amount.as_ref())?;
        if let Some(exchange_transaction_id) = &self.exchange_transaction_id {
            require_trimmed(
                "loan_mutation_success.exchange_transaction_id",
                exchange_transaction_id,
            )?;
        }
        if let Some(mutation) = &self.mutation {
            mutation.validate_contract()?;
        }
        validate_source_or_producer_timestamp(
            "loan_mutation_success.transact_time",
            self.transact_time
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "loan_mutation_success.transact_time",
                })?,
        )
    }
}

impl ValidateContract for v1::LoanMutationResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(problem) = &self.record_problem {
            problem.validate_contract()?;
        }
        use v1::loan_mutation_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Success(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_mutation_failure(value),
            None => missing_outcome("loan_mutation_result.outcome"),
        }
    }
}

impl ValidateContract for v1::GetBorrowCapacityRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_read_context(
            "get_borrow_capacity_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_borrow_capacity_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        require_cross_margin_scope("get_borrow_capacity_request.account_scope.wallet", scope)?;
        require_asset("get_borrow_capacity_request.asset", &self.asset)
    }
}

impl ValidateContract for v1::BorrowCapacity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_asset("borrow_capacity.asset", &self.asset)?;
        required_nonnegative_decimal(
            "borrow_capacity.maximum_borrowable",
            self.maximum_borrowable.as_ref(),
        )?;
        validate_required_timestamp_kind(
            "borrow_capacity.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::GetBorrowCapacityResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_borrow_capacity_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Capacity(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_borrow_capacity_result.outcome"),
        }
    }
}

impl ValidateContract for v1::GetBorrowInterestRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_read_context(
            "get_borrow_interest_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_borrow_interest_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        require_cross_margin_scope("get_borrow_interest_request.account_scope.wallet", scope)?;
        require_asset("get_borrow_interest_request.asset", &self.asset)?;
        let start = self
            .start_time
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "get_borrow_interest_request.start_time",
            })?;
        let end =
            self.end_time_exclusive
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "get_borrow_interest_request.end_time_exclusive",
                })?;
        validate_source_timestamp("get_borrow_interest_request.start_time", start)?;
        validate_source_timestamp("get_borrow_interest_request.end_time_exclusive", end)?;
        if start.unit == end.unit && end.epoch_value <= start.epoch_value {
            return Err(ContractValidationError::InvalidValue {
                field: "get_borrow_interest_request.time_range",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::BorrowInterestRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_namespace(self.namespace.as_deref())?;
        require_asset("borrow_interest_record.asset", &self.asset)?;
        required_nonnegative_decimal("borrow_interest_record.interest", self.interest.as_ref())?;
        required_nonnegative_decimal("borrow_interest_record.principal", self.principal.as_ref())?;
        optional_nonnegative_decimal(
            "borrow_interest_record.interest_rate",
            self.interest_rate.as_ref(),
        )?;
        if let Some(symbol) = &self.isolated_venue_symbol {
            require_venue_symbol("borrow_interest_record.isolated_venue_symbol", symbol)?;
        }
        validate_source_timestamp(
            "borrow_interest_record.timestamp",
            self.timestamp
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "borrow_interest_record.timestamp",
                })?,
        )
    }
}

impl ValidateContract for v1::BorrowInterestBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        for record in &self.records {
            record.validate_contract()?;
        }
        validate_row_refusals(&self.refused_rows)
    }
}

impl ValidateContract for v1::GetBorrowInterestResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_borrow_interest_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Batch(value)) => value.validate_contract(),
            Some(Outcome::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("get_borrow_interest_result.outcome"),
        }
    }
}

impl ValidateContract for v1::GetNextBorrowRateRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_read_context(
            "get_next_borrow_rate_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_next_borrow_rate_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        require_cross_margin_scope("get_next_borrow_rate_request.account_scope.wallet", scope)?;
        require_asset("get_next_borrow_rate_request.asset", &self.asset)
    }
}

impl ValidateContract for v1::NextBorrowRate {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_asset("next_borrow_rate.asset", &self.asset)?;
        if let Some(hourly_rate) = &self.hourly_rate {
            validate_nonnegative_decimal("next_borrow_rate.hourly_rate", hourly_rate)?;
        }
        validate_required_timestamp_kind(
            "next_borrow_rate.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::GetNextBorrowRateResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_next_borrow_rate_result::Outcome;
        match self.outcome.as_ref() {
            Some(Outcome::Rate(rate)) => rate.validate_contract(),
            Some(Outcome::Failure(failure)) => validate_read_failure(failure),
            None => missing_outcome("get_next_borrow_rate_result.outcome"),
        }
    }
}

fn validate_problem_disposition(
    field: &'static str,
    problem: Option<&v1::Problem>,
    expected: v1::RetryDisposition,
) -> Result<(), ContractValidationError> {
    let problem = problem.ok_or(ContractValidationError::MissingField { field })?;
    problem.validate_contract()?;
    if problem.retry_disposition != expected as i32 {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

fn validate_mutation_failure(value: &v1::OperationFailure) -> Result<(), ContractValidationError> {
    value.validate_contract()
}

fn validate_read_failure(value: &v1::OperationFailure) -> Result<(), ContractValidationError> {
    value.validate_contract()
}

fn missing_outcome<T>(field: &'static str) -> Result<T, ContractValidationError> {
    Err(ContractValidationError::MissingField { field })
}

pub(crate) fn required_account_scope<'a>(
    field: &'static str,
    scope: Option<&'a v1::ExecutionAccountScope>,
) -> Result<&'a v1::ExecutionAccountScope, ContractValidationError> {
    let scope = scope.ok_or(ContractValidationError::MissingField { field })?;
    scope.validate_contract()?;
    Ok(scope)
}

pub(crate) fn required_instrument<'a>(
    field: &'static str,
    instrument: Option<&'a v1::InstrumentIdentity>,
) -> Result<&'a v1::InstrumentIdentity, ContractValidationError> {
    let instrument = instrument.ok_or(ContractValidationError::MissingField { field })?;
    instrument.validate_contract()?;
    Ok(instrument)
}

pub(crate) fn required_mutation<'a>(
    field: &'static str,
    mutation: Option<&'a v1::MutationIdentity>,
    account: Option<&v1::AccountIdentity>,
) -> Result<&'a v1::MutationIdentity, ContractValidationError> {
    let mutation = mutation.ok_or(ContractValidationError::MissingField { field })?;
    mutation.validate_contract()?;
    required_execution_context("mutation.context", mutation.context.as_deref())?;
    require_context_account_match(
        "mutation.context.account",
        mutation.context.as_deref(),
        account,
    )?;
    Ok(mutation)
}

pub(crate) fn required_read_context<'a>(
    field: &'static str,
    context: Option<&'a v1::ReadContext>,
    account: Option<&v1::AccountIdentity>,
) -> Result<&'a v1::ReadContext, ContractValidationError> {
    let context = context.ok_or(ContractValidationError::MissingField { field })?;
    context.validate_contract()?;
    require_context_account_match(
        "read_context.context.account",
        context.context.as_deref(),
        account,
    )?;
    Ok(context)
}

fn required_venue_read_context<'a>(
    field: &'static str,
    context: Option<&'a v1::ReadContext>,
    account: Option<&v1::AccountIdentity>,
) -> Result<&'a v1::ReadContext, ContractValidationError> {
    let context = context.ok_or(ContractValidationError::MissingField { field })?;
    context.validate_venue_read()?;
    require_context_account_match(
        "read_context.context.account",
        context.context.as_deref(),
        account,
    )?;
    Ok(context)
}

macro_rules! validate_consumer_read {
    ($($request:ty => $field:literal),+ $(,)?) => {
        $(impl ValidateContract for $request {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                self.context.as_ref()
                    .ok_or(ContractValidationError::MissingField { field: $field })?
                    .validate_contract()?;
                self.validate_venue_read()
            }
        })+
    };
}

validate_consumer_read!(
    v1::GetOrderRequest => "get_order_request.context",
    v1::GetOpenOrdersRequest => "get_open_orders_request.context",
    v1::GetAccountSnapshotRequest => "get_account_snapshot_request.context",
    v1::GetBalancesRequest => "get_balances_request.context",
    v1::GetPositionsRequest => "get_positions_request.context",
    v1::GetFillsRequest => "get_fills_request.context",
    v1::GetFeeRatesRequest => "get_fee_rates_request.context",
    v1::GetLeverageBracketsRequest => "get_leverage_brackets_request.context",
);

/// The explicit `ExecutionContext` replaced the retained session, so every
/// authenticated request carries one.
fn required_execution_context(
    field: &'static str,
    context: Option<&v1::ExecutionContext>,
) -> Result<(), ContractValidationError> {
    context
        .ok_or(ContractValidationError::MissingField { field })?
        .validate_contract()
}

/// The explicit context and the request's own account scope must name the same
/// account; a disagreement is a refusal, not a silent preference. A request
/// may name EXI's one account for a venue by leaving `account_uid` empty, so an
/// empty uid agrees with any uid of the same venue.
pub(crate) fn require_context_account_match(
    field: &'static str,
    context: Option<&v1::ExecutionContext>,
    account: Option<&v1::AccountIdentity>,
) -> Result<(), ContractValidationError> {
    let (Some(context), Some(account)) = (context, account) else {
        return Ok(());
    };
    let named = context
        .account
        .as_ref()
        .expect("execution context was validated before the account match");
    let uids_agree = named.account_uid.is_empty()
        || account.account_uid.is_empty()
        || named.account_uid == account.account_uid;
    if named.venue != account.venue || !uids_agree {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

fn scope_account(scope: Option<&v1::ExecutionAccountScope>) -> Option<&v1::AccountIdentity> {
    scope.and_then(|scope| scope.account.as_ref())
}

fn selector_account(selector: Option<&v1::OrderSelector>) -> Option<&v1::AccountIdentity> {
    scope_account(selector.and_then(|selector| selector.account_scope.as_ref()))
}

fn required_source_transaction_time(
    field: &'static str,
    timestamp: Option<&v1::Timestamp>,
) -> Result<i128, ContractValidationError> {
    let timestamp = timestamp.ok_or(ContractValidationError::MissingField { field })?;
    validate_required_timestamp_kind(field, Some(timestamp), v1::TimestampKind::SourceTransaction)?;
    timestamp_nanos(timestamp)
}

fn timestamp_nanos(timestamp: &v1::Timestamp) -> Result<i128, ContractValidationError> {
    let unit = known_nonzero_enum::<v1::TimeUnit>("timestamp.unit", timestamp.unit)?;
    let multiplier = match unit {
        v1::TimeUnit::Nanoseconds => 1_i128,
        v1::TimeUnit::Microseconds => 1_000_i128,
        v1::TimeUnit::Milliseconds => 1_000_000_i128,
        v1::TimeUnit::Seconds => 1_000_000_000_i128,
        v1::TimeUnit::Unspecified => unreachable!(),
    };
    Ok(i128::from(timestamp.epoch_value) * multiplier)
}

pub(crate) fn require_scope_instrument_match(
    field: &'static str,
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
) -> Result<(), ContractValidationError> {
    let account = scope.account.as_ref().expect("scope account validated");
    if account.venue != instrument.venue {
        return Err(ContractValidationError::InvalidValue { field });
    }
    let wallet = v1::WalletKind::try_from(scope.wallet).expect("scope wallet validated");
    let market = validate_market_type(instrument.market_type)?;
    let compatible = match market {
        v1::MarketType::Spot => wallet_supports_spot(wallet),
        v1::MarketType::Futures => wallet_supports_futures(wallet),
        v1::MarketType::Unspecified => unreachable!(),
    };
    if !compatible {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

fn wallet_supports_spot(wallet: v1::WalletKind) -> bool {
    matches!(
        wallet,
        v1::WalletKind::Spot | v1::WalletKind::CrossMargin | v1::WalletKind::Unified
    )
}

fn wallet_supports_futures(wallet: v1::WalletKind) -> bool {
    matches!(wallet, v1::WalletKind::Futures | v1::WalletKind::Unified)
}

fn require_cross_margin_scope(
    field: &'static str,
    scope: &v1::ExecutionAccountScope,
) -> Result<(), ContractValidationError> {
    if scope.wallet != v1::WalletKind::CrossMargin as i32 {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

fn required_decimal(
    field: &'static str,
    value: Option<&v1::ExactDecimal>,
) -> Result<(), ContractValidationError> {
    value
        .ok_or(ContractValidationError::MissingField { field })?
        .validate_contract()
}

fn required_positive_decimal(
    field: &'static str,
    value: Option<&v1::ExactDecimal>,
) -> Result<(), ContractValidationError> {
    validate_positive_decimal(
        field,
        value.ok_or(ContractValidationError::MissingField { field })?,
    )
}

fn required_nonnegative_decimal(
    field: &'static str,
    value: Option<&v1::ExactDecimal>,
) -> Result<(), ContractValidationError> {
    validate_nonnegative_decimal(
        field,
        value.ok_or(ContractValidationError::MissingField { field })?,
    )
}

fn optional_nonnegative_decimal(
    field: &'static str,
    value: Option<&v1::ExactDecimal>,
) -> Result<(), ContractValidationError> {
    match value {
        Some(value) => validate_nonnegative_decimal(field, value),
        None => Ok(()),
    }
}

fn validate_unique_assets(
    field: &'static str,
    assets: &[String],
) -> Result<(), ContractValidationError> {
    for (index, asset) in assets.iter().enumerate() {
        require_asset(field, asset)?;
        if assets[..index].contains(asset) {
            return Err(ContractValidationError::InvalidValue { field });
        }
    }
    Ok(())
}

fn validate_balance_records(
    scope: &v1::ExecutionAccountScope,
    balances: &[v1::BalanceRecord],
) -> Result<(), ContractValidationError> {
    let wallet = v1::WalletKind::try_from(scope.wallet).expect("scope wallet validated");
    for (index, balance) in balances.iter().enumerate() {
        balance.validate_contract()?;
        let compatible = matches!(
            (wallet, balance.balance.as_ref()),
            (
                v1::WalletKind::Spot,
                Some(v1::balance_record::Balance::Spot(_))
            ) | (
                v1::WalletKind::Spot,
                Some(v1::balance_record::Balance::Unified(_))
            ) | (
                v1::WalletKind::Futures,
                Some(v1::balance_record::Balance::Futures(_))
            ) | (
                v1::WalletKind::Futures,
                Some(v1::balance_record::Balance::Unified(_))
            ) | (
                v1::WalletKind::CrossMargin,
                Some(v1::balance_record::Balance::CrossMargin(_))
            ) | (
                v1::WalletKind::Unified,
                Some(v1::balance_record::Balance::Unified(_))
            ) | (
                v1::WalletKind::Funding,
                Some(v1::balance_record::Balance::Funding(_))
            )
        );
        if !compatible {
            return Err(ContractValidationError::InvalidValue {
                field: "balance_records.wallet",
            });
        }
        if balances[..index]
            .iter()
            .any(|previous| previous.asset == balance.asset)
        {
            return Err(ContractValidationError::InvalidValue {
                field: "balance_records.asset",
            });
        }
    }
    Ok(())
}

fn validate_position_records(
    scope: &v1::ExecutionAccountScope,
    positions: &[v1::PositionRecord],
) -> Result<(), ContractValidationError> {
    let wallet = v1::WalletKind::try_from(scope.wallet).expect("scope wallet validated");
    if !positions.is_empty() && !wallet_supports_futures(wallet) {
        return Err(ContractValidationError::InvalidValue {
            field: "position_records.wallet",
        });
    }
    let account = scope.account.as_ref().expect("scope account validated");
    for (index, position) in positions.iter().enumerate() {
        position.validate_contract()?;
        let instrument = position
            .instrument
            .as_ref()
            .expect("position instrument validated");
        if instrument.venue != account.venue {
            return Err(ContractValidationError::InvalidValue {
                field: "position_records.venue",
            });
        }
        if positions[..index].iter().any(|previous| {
            previous.instrument == position.instrument
                && previous.position_side == position.position_side
        }) {
            return Err(ContractValidationError::InvalidValue {
                field: "position_records.identity",
            });
        }
    }
    Ok(())
}

pub(crate) fn validate_namespace(namespace: Option<&str>) -> Result<(), ContractValidationError> {
    if let Some(namespace) = namespace {
        if namespace.is_empty()
            || namespace.len() > 64
            || !namespace.bytes().all(|value| {
                value.is_ascii_lowercase()
                    || value.is_ascii_digit()
                    || matches!(value, b'_' | b'-' | b'.')
            })
        {
            return Err(ContractValidationError::InvalidValue {
                field: "consumer_namespace",
            });
        }
    }
    Ok(())
}

/// A namespace a consumer registers prefixes for: the namespace grammar, and
/// never the foreign namespace, which holds every ID no prefix covers.
fn validate_registered_namespace(
    field: &'static str,
    namespace: &str,
) -> Result<(), ContractValidationError> {
    if namespace.is_empty() {
        return Err(ContractValidationError::MissingField { field });
    }
    validate_namespace(Some(namespace))?;
    if namespace == crate::FOREIGN_NAMESPACE {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

impl ValidateContract for v1::NamespacePrefix {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_client_order_id("namespace_prefix.prefix", &self.prefix, self.venue)
    }
}

impl ValidateContract for v1::RegisterNamespaceRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_registered_namespace("register_namespace_request.namespace", &self.namespace)?;
        if self.prefixes.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "register_namespace_request.prefixes",
            });
        }
        self.prefixes
            .iter()
            .try_for_each(ValidateContract::validate_contract)
    }
}

impl ValidateContract for v1::RemoveNamespacePrefixRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_registered_namespace(
            "remove_namespace_prefix_request.namespace",
            &self.namespace,
        )?;
        self.prefix
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "remove_namespace_prefix_request.prefix",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::NamespaceRegistration {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_registered_namespace("namespace_registration.namespace", &self.namespace)?;
        self.prefixes
            .iter()
            .try_for_each(ValidateContract::validate_contract)
    }
}

impl ValidateContract for v1::RegisterNamespaceResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.outcome.as_ref() {
            Some(v1::register_namespace_result::Outcome::Registration(registration)) => {
                registration.validate_contract()
            }
            Some(v1::register_namespace_result::Outcome::Failure(failure)) => {
                failure.validate_contract()
            }
            None => Err(ContractValidationError::MissingField {
                field: "register_namespace_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::RemoveNamespacePrefixResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.outcome.as_ref() {
            Some(v1::remove_namespace_prefix_result::Outcome::Registration(registration)) => {
                registration.validate_contract()
            }
            Some(v1::remove_namespace_prefix_result::Outcome::Failure(failure)) => {
                failure.validate_contract()
            }
            None => Err(ContractValidationError::MissingField {
                field: "remove_namespace_prefix_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::AccountFreshness {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        for scope in &self.correction_scopes {
            scope.validate_contract()?;
        }
        for value in &self.values {
            value.validate_contract()?;
        }
        if let Some(timestamp) = &self.last_applied_venue_time {
            validate_source_timestamp("account_freshness.last_applied_venue_time", timestamp)?;
        }
        validate_required_timestamp_kind(
            "account_freshness.last_observed_at",
            self.last_observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(timestamp) = &self.last_corrected_at {
            validate_source_or_producer_timestamp(
                "account_freshness.last_corrected_at",
                timestamp,
            )?;
        }
        // Correction bounds are EXI's own observation times.
        for (field, timestamp) in [
            (
                "account_freshness.correction_start_time",
                self.correction_start_time.as_ref(),
            ),
            (
                "account_freshness.correction_end_time_exclusive",
                self.correction_end_time_exclusive.as_ref(),
            ),
        ] {
            if let Some(timestamp) = timestamp {
                validate_required_timestamp_kind(
                    field,
                    Some(timestamp),
                    v1::TimestampKind::Producer,
                )?;
            }
        }
        if let Some(problem) = &self.record_problem {
            problem.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::FillsCorrectionScope {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = required_account_scope(
            "fills_correction_scope.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument = required_instrument(
            "fills_correction_scope.instrument",
            self.instrument.as_ref(),
        )?;
        require_scope_instrument_match("fills_correction_scope", scope, instrument)
    }
}

impl ValidateContract for v1::GetFillsWindowRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_read_context(
            "get_fills_window_request.context",
            self.context.as_ref(),
            scope_account(self.account_scope.as_ref()),
        )?;
        let scope = required_account_scope(
            "get_fills_window_request.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument = required_instrument(
            "get_fills_window_request.instrument",
            self.instrument.as_ref(),
        )?;
        require_scope_instrument_match("get_fills_window_request", scope, instrument)?;
        let start = required_source_transaction_time(
            "get_fills_window_request.start_time",
            self.start_time.as_ref(),
        )?;
        let end = required_source_transaction_time(
            "get_fills_window_request.end_time_exclusive",
            self.end_time_exclusive.as_ref(),
        )?;
        if start >= end {
            return Err(ContractValidationError::InvalidValue {
                field: "get_fills_window_request.window",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::FillsWindowBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = required_account_scope(
            "fills_window_batch.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument =
            required_instrument("fills_window_batch.instrument", self.instrument.as_ref())?;
        require_scope_instrument_match("fills_window_batch", scope, instrument)?;
        validate_native_entries(scope, &self.native_entries)?;
        if self.native_entries_only && !self.fills.is_empty() {
            return Err(ContractValidationError::InvalidValue {
                field: "execution_history.native_entries_only",
            });
        }
        let start = required_source_transaction_time(
            "fills_window_batch.start_time",
            self.start_time.as_ref(),
        )?;
        let end = required_source_transaction_time(
            "fills_window_batch.end_time_exclusive",
            self.end_time_exclusive.as_ref(),
        )?;
        if start >= end {
            return Err(ContractValidationError::InvalidValue {
                field: "fills_window_batch.window",
            });
        }
        validate_row_refusals(&self.refused_rows)?;
        for entry in &self.native_entries {
            let time = entry
                .trade_time
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "fills_window_batch.native_entry.source_time",
                })?;
            let time = timestamp_nanos(time)?;
            if entry.instrument.as_ref() != Some(instrument) || time < start || time >= end {
                return Err(ContractValidationError::InvalidValue {
                    field: "fills_window_batch.native_entries",
                });
            }
        }
        let mut ids = std::collections::BTreeSet::new();
        for fill in &self.fills {
            fill.validate_contract()?;
            let time = required_source_transaction_time(
                "fills_window_batch.fill.transact_time",
                fill.transact_time.as_ref(),
            )?;
            if fill.instrument.as_ref() != Some(instrument)
                || time < start
                || time >= end
                || !ids.insert(&fill.trade_id)
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "fills_window_batch.fills",
                });
            }
        }
        self.freshness
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "fills_window_batch.freshness",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::FillsWindowChunk {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_row_refusals(&self.refused_rows)?;
        let mut ids = std::collections::BTreeSet::new();
        for fill in &self.fills {
            fill.validate_contract()?;
            if !ids.insert(&fill.trade_id) {
                return Err(ContractValidationError::InvalidValue {
                    field: "fills_window_chunk.fills",
                });
            }
        }
        for (index, entry) in self.native_entries.iter().enumerate() {
            entry.validate_contract()?;
            required_source_transaction_time(
                "fills_window_chunk.native_entry.source_time",
                entry.trade_time.as_ref(),
            )?;
            if self.native_entries[..index].iter().any(|previous| {
                previous.instrument == entry.instrument && previous.entry_id == entry.entry_id
            }) {
                return Err(ContractValidationError::InvalidValue {
                    field: "fills_window_chunk.native_entries",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::FillsWindowCompletion {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = required_account_scope(
            "fills_window_completion.account_scope",
            self.account_scope.as_ref(),
        )?;
        let instrument = required_instrument(
            "fills_window_completion.instrument",
            self.instrument.as_ref(),
        )?;
        require_scope_instrument_match("fills_window_completion", scope, instrument)?;
        let start = required_source_transaction_time(
            "fills_window_completion.start_time",
            self.start_time.as_ref(),
        )?;
        let end = required_source_transaction_time(
            "fills_window_completion.end_time_exclusive",
            self.end_time_exclusive.as_ref(),
        )?;
        if start >= end {
            return Err(ContractValidationError::InvalidValue {
                field: "fills_window_completion.window",
            });
        }
        self.freshness
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "fills_window_completion.freshness",
            })?
            .validate_contract()?;
        if let Some(problem) = &self.read_problem {
            problem.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::FillsWindowItem {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::fills_window_item::Item;
        match &self.item {
            Some(Item::Chunk(value)) => value.validate_contract(),
            Some(Item::Completion(value)) => value.validate_contract(),
            Some(Item::Failure(value)) => validate_read_failure(value),
            None => missing_outcome("fills_window_item.item"),
        }
    }
}

impl ValidateContract for v1::GetFillsWindowResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match &self.outcome {
            Some(v1::get_fills_window_result::Outcome::Batch(batch)) => batch.validate_contract(),
            Some(v1::get_fills_window_result::Outcome::Failure(failure)) => {
                validate_read_failure(failure)
            }
            None => missing_outcome("get_fills_window_result.outcome"),
        }
    }
}

impl ValidateContract for v1::ValueFreshness {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_trimmed("value_freshness.field", &self.field)?;
        if let Some(timestamp) = &self.last_applied_venue_time {
            validate_source_timestamp("value_freshness.last_applied_venue_time", timestamp)?;
        }
        validate_required_timestamp_kind(
            "value_freshness.last_observed_at",
            self.last_observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(timestamp) = &self.last_corrected_at {
            validate_source_or_producer_timestamp("value_freshness.last_corrected_at", timestamp)?;
        }
        Ok(())
    }
}
