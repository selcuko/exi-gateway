//! Native batches and conditional forms; no native execution is emulated.
use crate::account_history::instrument_account;
use crate::history::{invalid, observed, required};
use crate::public_catalog::required_positive_decimal;
use crate::trading::require_context_account_match;
use crate::validation::{known_nonzero_enum, require_trimmed, validate_row_refusals};
use crate::{v1, ContractValidationError, ValidateContract};

pub(crate) fn mutation_account(
    mutation: Option<&v1::MutationIdentity>,
    scope: Option<&v1::ExecutionAccountScope>,
) -> Result<(), ContractValidationError> {
    let mutation = required(mutation, "native_order.mutation")?;
    let scope = required(scope, "native_order.account_scope")?;
    require_context_account_match(
        "native_order.mutation.account",
        mutation.context.as_deref(),
        scope.account.as_ref(),
    )
}
impl ValidateContract for v1::PriceTrigger {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::TriggerReference>("price_trigger.reference", self.reference)?;
        known_nonzero_enum::<v1::TriggerComparator>("price_trigger.comparator", self.comparator)?;
        required_positive_decimal("price_trigger.price", self.price.as_ref())
    }
}
impl ValidateContract for v1::TrailingTrigger {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::TriggerReference>("trailing_trigger.reference", self.reference)?;
        if let Some(p) = &self.activation_price {
            required_positive_decimal("trailing_trigger.activation_price", Some(p))?;
        }
        match self.offset.as_ref() {
            Some(v1::trailing_trigger::Offset::AbsoluteDistance(v))
            | Some(v1::trailing_trigger::Offset::Fraction(v)) => {
                required_positive_decimal("trailing_trigger.offset", Some(v))
            }
            None => Err(invalid("trailing_trigger.offset")),
        }
    }
}
impl ValidateContract for v1::ConditionalOrderLeg {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_trimmed("conditional_leg.client_item_id", &self.client_item_id)?;
        required(self.order.as_ref(), "conditional_leg.order")?;
        match self.trigger.as_ref() {
            Some(v1::conditional_order_leg::Trigger::PriceTrigger(v)) => v.validate_contract()?,
            Some(v1::conditional_order_leg::Trigger::TrailingTrigger(v)) => {
                v.validate_contract()?
            }
            None => (),
        }
        Ok(())
    }
}
fn legs(rows: &[v1::ConditionalOrderLeg]) -> Result<(), ContractValidationError> {
    if rows.is_empty() || rows.len() > 1000 {
        return Err(invalid("conditional_order.legs"));
    }
    for (i, r) in rows.iter().enumerate() {
        r.validate_contract()?;
        if rows[..i]
            .iter()
            .any(|old| old.client_item_id == r.client_item_id)
        {
            return Err(invalid("conditional_order.leg_ids"));
        }
    }
    Ok(())
}
impl ValidateContract for v1::LinkedOrderGroup {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let kind = known_nonzero_enum::<v1::LinkedOrderKind>("linked_order.kind", self.kind)?;
        let expected = if kind == v1::LinkedOrderKind::Otoco {
            3
        } else {
            2
        };
        if self.legs.len() != expected {
            return Err(invalid("linked_order.legs"));
        }
        legs(&self.legs)
    }
}
impl ValidateContract for v1::ConditionalOrderSpecification {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.form.as_ref() {
            Some(v1::conditional_order_specification::Form::PriceTrigger(v)) => {
                v.validate_contract()?;
                legs(&self.triggered_legs)
            }
            Some(v1::conditional_order_specification::Form::TrailingTrigger(v)) => {
                v.validate_contract()?;
                legs(&self.triggered_legs)
            }
            Some(v1::conditional_order_specification::Form::Linked(v)) => {
                v.validate_contract()?;
                if !self.triggered_legs.is_empty() {
                    return Err(invalid("conditional_order.triggered_legs"));
                }
                Ok(())
            }
            None => Err(invalid("conditional_order.form")),
        }
    }
}
impl ValidateContract for v1::ConditionalOrderSelector {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = required(
            self.account_scope.as_ref(),
            "conditional_selector.account_scope",
        )?;
        required(self.instrument.as_ref(), "conditional_selector.instrument")?;
        instrument_account(self.instrument.as_ref(), scope.account.as_ref())?;
        if let Some(kind) = self.kind {
            known_nonzero_enum::<v1::ConditionalOrderSelectorKind>(
                "conditional_selector.kind",
                kind,
            )?;
        }
        match &self.id {
            Some(v1::conditional_order_selector::Id::NativeConditionalId(id))
            | Some(v1::conditional_order_selector::Id::ClientConditionalId(id)) => {
                require_trimmed("conditional_selector.id", id)
            }
            None => Err(invalid("conditional_selector.id")),
        }
    }
}
impl ValidateContract for v1::PlaceConditionalOrderRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        mutation_account(self.mutation.as_ref(), self.account_scope.as_ref())?;
        let scope = self.account_scope.as_ref().expect("validated scope");
        required(self.instrument.as_ref(), "conditional_order.instrument")?;
        instrument_account(self.instrument.as_ref(), scope.account.as_ref())?;
        require_trimmed(
            "conditional_order.client_conditional_id",
            &self.client_conditional_id,
        )?;
        let specification = required(
            self.specification.as_ref(),
            "conditional_order.specification",
        )?;
        let rows = match specification.form.as_ref() {
            Some(v1::conditional_order_specification::Form::Linked(g)) => &g.legs,
            _ => &specification.triggered_legs,
        };
        for leg in rows {
            let order = leg.order.as_ref().expect("validated order leg");
            if order.account_scope != self.account_scope
                || order.instrument != self.instrument
                || order.mutation.as_ref().and_then(|m| m.context.as_ref())
                    != self.mutation.as_ref().and_then(|m| m.context.as_ref())
                || order.mutation.as_ref().and_then(|m| m.namespace.as_ref())
                    != self.mutation.as_ref().and_then(|m| m.namespace.as_ref())
            {
                return Err(invalid("conditional_order.leg.scope"));
            }
        }
        Ok(())
    }
}
impl ValidateContract for v1::ConditionalOrderEdit {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.price_trigger.is_none()
            && self.trailing_trigger.is_none()
            && self.price.is_none()
            && self.size.is_none()
        {
            return Err(invalid("conditional_order.edit"));
        }
        if self.price_trigger.is_some() && self.trailing_trigger.is_some() {
            return Err(invalid("conditional_order.edit.trigger"));
        }
        if let Some(v) = &self.price_trigger {
            v.validate_contract()?;
        }
        if let Some(v) = &self.trailing_trigger {
            v.validate_contract()?;
        }
        if let Some(v) = &self.price {
            required_positive_decimal("conditional_order.edit.price", Some(v))?;
        }
        if let Some(v) = &self.size {
            v.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::EditConditionalOrderRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let selector = required(self.selector.as_ref(), "conditional_order.selector")?;
        mutation_account(self.mutation.as_ref(), selector.account_scope.as_ref())?;
        required(self.edit.as_ref(), "conditional_order.edit")?;
        Ok(())
    }
}
impl ValidateContract for v1::CancelConditionalOrderRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let selector = required(self.selector.as_ref(), "conditional_order.selector")?;
        mutation_account(self.mutation.as_ref(), selector.account_scope.as_ref())
    }
}
macro_rules! conditional_record {
    ($type:ident) => {
        impl ValidateContract for v1::$type {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                let selector = required(self.selector.as_ref(), "conditional_order.selector")?;
                observed(self.observed_at.as_ref())?;
                if let Some(id) = &self.parent_client_conditional_id {
                    require_trimmed("conditional_order.parent_client_conditional_id", id)?;
                }
                if let Some(s) = &self.native_status {
                    require_trimmed("conditional_order.native_status", s)?;
                }
                if let Some(t) = &self.source_time {
                    crate::public_catalog::required_source_event_time(
                        "conditional_order.source_time",
                        Some(t),
                    )?;
                }
                for order in &self.child_orders {
                    order.validate_contract()?;
                    if order.account_scope != selector.account_scope
                        || order.instrument != selector.instrument
                    {
                        return Err(invalid("conditional_order.child.scope"));
                    }
                }
                Ok(())
            }
        }
    };
}
conditional_record!(ConditionalOrderAcknowledgement);
// Records also validate an optional native specification.
impl ValidateContract for v1::ConditionalOrderRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        v1::ConditionalOrderAcknowledgement {
            selector: self.selector.clone(),
            native_status: self.native_status.clone(),
            child_orders: self.child_orders.clone(),
            observed_at: self.observed_at.clone(),
            source_time: self.source_time.clone(),
            venue_assigns_child_client_ids: None,
            parent_client_conditional_id: self.parent_client_conditional_id.clone(),
        }
        .validate_contract()?;
        if let Some(v) = &self.specification {
            v.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::BatchItemTransportRefusal {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.problem.as_ref(), "batch.transport_refusal.problem")?;
        known_nonzero_enum::<v1::TransportFailurePhase>(
            "batch.transport_refusal.phase",
            self.phase,
        )?;
        Ok(())
    }
}
macro_rules! native_batch {
    ($request:ident,$item:ident,$item_result:ident,$success:ident,$result:ident,$item_module:ident,$result_module:ident,$scope:expr) => {
        impl ValidateContract for v1::$item {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                require_trimmed("batch.client_item_id", &self.client_item_id)?;
                required(self.request.as_ref(), "batch.item.request")?;
                Ok(())
            }
        }
        impl ValidateContract for v1::$request {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                mutation_account(self.mutation.as_ref(), self.account_scope.as_ref())?;
                if self.items.is_empty() || self.items.len() > 1000 {
                    return Err(invalid("batch.items"));
                }
                for (i, item) in self.items.iter().enumerate() {
                    item.validate_contract()?;
                    let request = item.request.as_ref().expect("validated item");
                    if ($scope)(request) != self.account_scope
                        || request.mutation.as_ref().and_then(|m| m.context.as_ref())
                            != self.mutation.as_ref().and_then(|m| m.context.as_ref())
                        || request.mutation.as_ref().and_then(|m| m.namespace.as_ref())
                            != self.mutation.as_ref().and_then(|m| m.namespace.as_ref())
                        || self.items[..i]
                            .iter()
                            .any(|old| old.client_item_id == item.client_item_id)
                    {
                        return Err(invalid("batch.item.scope_or_id"));
                    }
                }
                Ok(())
            }
        }
        impl ValidateContract for v1::$item_result {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                require_trimmed("batch.client_item_id", &self.client_item_id)?;
                match self.outcome.as_ref() {
                    Some(v1::$item_module::Outcome::Result(v)) => v.validate_contract(),
                    Some(v1::$item_module::Outcome::TransportRefusal(v)) => v.validate_contract(),
                    None => Err(invalid("batch.item.outcome")),
                }
            }
        }
        impl ValidateContract for v1::$success {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                required(self.account_scope.as_ref(), "batch.account_scope")?;
                observed(self.observed_at.as_ref())?;
                if self.item_results.is_empty() || self.item_results.len() > 1000 {
                    return Err(invalid("batch.item_results"));
                }
                for (i, item) in self.item_results.iter().enumerate() {
                    item.validate_contract()?;
                    if self.item_results[..i]
                        .iter()
                        .any(|old| old.client_item_id == item.client_item_id)
                    {
                        return Err(invalid("batch.result_ids"));
                    }
                }
                if let Some(id) = &self.native_batch_id {
                    require_trimmed("batch.native_batch_id", id)?;
                }
                Ok(())
            }
        }
        impl ValidateContract for v1::$result {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                match self.outcome.as_ref() {
                    Some(v1::$result_module::Outcome::Batch(v)) => v.validate_contract(),
                    Some(v1::$result_module::Outcome::Failure(v)) => v.validate_contract(),
                    None => Err(invalid("batch.outcome")),
                }
            }
        }
    };
}
native_batch!(
    PlaceBatchOrdersRequest,
    BatchPlaceItem,
    BatchPlaceItemResult,
    BatchPlaceSuccess,
    PlaceBatchOrdersResult,
    batch_place_item_result,
    place_batch_orders_result,
    |v: &v1::PlaceOrderRequest| v.account_scope.clone()
);
native_batch!(
    CancelBatchOrdersRequest,
    BatchCancelItem,
    BatchCancelItemResult,
    BatchCancelSuccess,
    CancelBatchOrdersResult,
    batch_cancel_item_result,
    cancel_batch_orders_result,
    |v: &v1::CancelOrderRequest| v.order.as_ref().and_then(|s| s.account_scope.clone())
);
native_batch!(
    EditBatchOrdersRequest,
    BatchEditItem,
    BatchEditItemResult,
    BatchEditSuccess,
    EditBatchOrdersResult,
    batch_edit_item_result,
    edit_batch_orders_result,
    |v: &v1::EditOrderRequest| v.order.as_ref().and_then(|s| s.account_scope.clone())
);
macro_rules! conditional_result {
    ($result:ident,$module:ident) => {
        impl ValidateContract for v1::$result {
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
                match self.outcome.as_ref() {
                    Some(v1::$module::Outcome::Acknowledged(v)) => v.validate_contract(),
                    Some(v1::$module::Outcome::Failure(v)) => v.validate_contract(),
                    None => Err(invalid("conditional_order.outcome")),
                }
            }
        }
    };
}
conditional_result!(PlaceConditionalOrderResult, place_conditional_order_result);
conditional_result!(EditConditionalOrderResult, edit_conditional_order_result);
impl ValidateContract for v1::CancelConditionalOrderResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.outcome.as_ref() {
            Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(v)) => {
                v.validate_contract()
            }
            Some(v1::cancel_conditional_order_result::Outcome::Failure(v)) => v.validate_contract(),
            None => Err(invalid("conditional_order.outcome")),
        }
    }
}
