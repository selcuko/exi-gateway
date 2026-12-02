use exi_contract::{v1, ValidateContract};
use serde_json::json;

use crate::namespaces::Namespaces;
use crate::venue::dispatch::now_ms;
use crate::venue::language::{
    invalid_problem, terminal_failure, unsupported_failure, upstream_problem, CallScope,
    DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch,
};
use crate::venue::RawObject;

use super::execution::{decode_failure, Execution};
use super::protocol::ProtocolError;
use super::rest::{GlobalPlan, SpotPlan};
use super::{catalog, global_execution, global_response, protocol, response};

fn failed(error: ProtocolError, mutation: Option<MutationDispatch>) -> DispatchFailure {
    decode_failure(error, mutation)
}

fn unsupported(operation: v1::ExecutionOperation, detail: &str) -> DispatchFailure {
    DispatchFailure::operation(unsupported_failure(operation, detail))
}

enum Plan {
    Spot(SpotPlan),
    Global(GlobalPlan),
}

pub fn validate(call: &ExecutionCall, namespaces: &Namespaces) -> Result<(), v1::Problem> {
    match call {
        ExecutionCall::PlaceConditionalOrder(request) => {
            if namespaces.owner(
                v1::ExiVenue::Coinbase as i32,
                &request.client_conditional_id,
            ) != request
                .mutation
                .as_ref()
                .expect("validated mutation")
                .namespace
                .as_deref()
                .expect("validated namespace")
            {
                return Err(invalid_problem(
                    "the conditional parent ID does not match the registered namespace",
                ));
            }
            place(request).map_err(|e| crate::venue::dispatch::validation_problem(&e))?;
        }
        ExecutionCall::CancelBatchOrders(request) => {
            // Advanced Trade offers a native batch cancel, not batch place/edit.
            if request
                .account_scope
                .as_ref()
                .expect("validated scope")
                .wallet
                != v1::WalletKind::Spot as i32
            {
                return Err(invalid_problem(
                    "gateway has no native batch cancel by explicit order IDs",
                ));
            }
        }
        ExecutionCall::EditConditionalOrder(request) => {
            let selector = request.selector.as_ref().expect("validated selector");
            let edit = request.edit.as_ref().expect("validated edit");
            if selector
                .account_scope
                .as_ref()
                .expect("validated scope")
                .wallet
                == v1::WalletKind::Spot as i32
            {
                if edit.trailing_trigger.is_some()
                    || edit
                        .price_trigger
                        .as_ref()
                        .is_some_and(|t| t.reference != v1::TriggerReference::Last as i32)
                {
                    return Err(invalid_problem(
                        "Advanced Trade edits only last-price stop triggers",
                    ));
                }
            } else if let Some(trigger) = &edit.trailing_trigger {
                trailing(trigger).map_err(|e| crate::venue::dispatch::validation_problem(&e))?;
            }
        }
        _ => (),
    }
    Ok(())
}

fn legs(specification: &v1::ConditionalOrderSpecification) -> &[v1::ConditionalOrderLeg] {
    match specification.form.as_ref().expect("validated form") {
        v1::conditional_order_specification::Form::Linked(group) => &group.legs,
        _ => &specification.triggered_legs,
    }
}

fn base_size(order: &v1::PlaceOrderRequest) -> Result<&v1::ExactDecimal, ProtocolError> {
    match order
        .size
        .as_ref()
        .expect("validated size")
        .size
        .as_ref()
        .expect("validated size arm")
    {
        v1::order_size::Size::BaseQuantity(value) => Ok(value),
        _ => Err(ProtocolError::Unestablished(
            "conditional orders require native base quantity",
        )),
    }
}

fn trigger_name(reference: i32) -> &'static str {
    match v1::TriggerReference::try_from(reference).expect("validated reference") {
        v1::TriggerReference::Last => "last_price",
        v1::TriggerReference::Mark => "mark_price",
        v1::TriggerReference::Index => "index_price",
        v1::TriggerReference::Unspecified => unreachable!("validated trigger"),
    }
}

fn trailing(trigger: &v1::TrailingTrigger) -> Result<&v1::ExactDecimal, ProtocolError> {
    if trigger.activation_price.is_some() {
        return Err(ProtocolError::Unestablished(
            "gateway trailing orders have no activation-price parameter",
        ));
    }
    match trigger.offset.as_ref().expect("validated offset") {
        v1::trailing_trigger::Offset::AbsoluteDistance(value) => Ok(value),
        _ => Err(ProtocolError::Unestablished(
            "gateway trailing offsets are absolute price distances",
        )),
    }
}

fn global_trigger(
    plan: &mut GlobalPlan,
    order: &v1::PlaceOrderRequest,
    price: Option<&v1::PriceTrigger>,
    trail: Option<&v1::TrailingTrigger>,
) -> Result<(), ProtocolError> {
    if let Some(trigger) = price {
        let stop = (order.side == v1::OrderSide::Buy as i32)
            == (trigger.comparator == v1::TriggerComparator::AtOrAbove as i32);
        let kind = match (stop, order.order_type == v1::OrderType::Limit as i32) {
            (true, true) => "stop_limit",
            (true, false) => "stop_market",
            (false, true) => "take_limit",
            (false, false) => "take_market",
        };
        plan.parameter("type", kind)?;
        plan.parameter("trigger", trigger_name(trigger.reference))?;
        plan.decimal(
            "trigger_price",
            trigger.price.as_ref().expect("validated trigger price"),
        )?;
    }
    if let Some(trigger) = trail {
        if order.order_type != v1::OrderType::Market as i32 {
            return Err(ProtocolError::Unestablished(
                "gateway trailing stop submits a market order",
            ));
        }
        plan.parameter("type", "trailing_stop")?;
        plan.parameter("trigger", trigger_name(trigger.reference))?;
        plan.decimal("trigger_offset", trailing(trigger)?)?;
    }
    Ok(())
}

fn leg_trigger(plan: &mut GlobalPlan, leg: &v1::ConditionalOrderLeg) -> Result<(), ProtocolError> {
    let order = leg.order.as_ref().expect("validated order leg");
    match &leg.trigger {
        Some(v1::conditional_order_leg::Trigger::PriceTrigger(price)) => {
            global_trigger(plan, order, Some(price), None)
        }
        Some(v1::conditional_order_leg::Trigger::TrailingTrigger(trail)) => {
            global_trigger(plan, order, None, Some(trail))
        }
        None => Ok(()),
    }
}

fn place(request: &v1::PlaceConditionalOrderRequest) -> Result<Plan, ProtocolError> {
    let specification = request
        .specification
        .as_ref()
        .expect("validated specification");
    let rows = legs(specification);
    let mut order = rows[0].order.as_ref().expect("validated first leg").clone();
    order
        .client_order_id
        .clone_from(&request.client_conditional_id);
    if request
        .instrument
        .as_ref()
        .expect("validated instrument")
        .market_type
        == v1::MarketType::Spot as i32
    {
        return spot_place(request, &order).map(Plan::Spot);
    }
    let mut plan = global_execution::place_plan(&order)?;
    match specification.form.as_ref().expect("validated form") {
        v1::conditional_order_specification::Form::PriceTrigger(trigger) => {
            if rows.len() != 1 {
                return Err(ProtocolError::Unestablished(
                    "one gateway trigger submits one order",
                ));
            }
            global_trigger(&mut plan, &order, Some(trigger), None)?;
        }
        v1::conditional_order_specification::Form::TrailingTrigger(trigger) => {
            if rows.len() != 1 {
                return Err(ProtocolError::Unestablished(
                    "one gateway trailing stop submits one order",
                ));
            }
            global_trigger(&mut plan, &order, None, Some(trigger))?;
        }
        v1::conditional_order_specification::Form::Linked(group) => {
            leg_trigger(&mut plan, &rows[0])?;
            let name = match v1::LinkedOrderKind::try_from(group.kind).expect("validated group") {
                v1::LinkedOrderKind::Oco => "one_cancels_other",
                v1::LinkedOrderKind::Oto => "one_triggers_other",
                v1::LinkedOrderKind::Otoco => "one_triggers_one_cancels_other",
                v1::LinkedOrderKind::Unspecified => unreachable!("validated group"),
            };
            plan.parameter("linked_order_type", name)?;
            plan.parameter("trigger_fill_condition", "complete_fill")?;
            let mut children = Vec::new();
            for leg in &rows[1..] {
                let child = leg.order.as_ref().expect("validated child");
                let mut child_plan = global_execution::place_plan(child)?;
                leg_trigger(&mut child_plan, leg)?;
                child_plan.params.remove("instrument_name");
                child_plan.params.remove("label");
                child_plan.parameter(
                    "direction",
                    if child.side == v1::OrderSide::Buy as i32 {
                        "buy"
                    } else {
                        "sell"
                    },
                )?;
                children.push(child_plan.params);
            }
            plan.parameter("otoco_config", children)?;
        }
    }
    Ok(Plan::Global(plan))
}

fn spot_stop(
    order: &v1::PlaceOrderRequest,
    trigger: &v1::PriceTrigger,
) -> Result<serde_json::Value, ProtocolError> {
    if trigger.reference != v1::TriggerReference::Last as i32
        || order.order_type != v1::OrderType::Limit as i32
        || order.execution_constraint != Some(v1::OrderExecutionConstraint::Gtc as i32)
    {
        return Err(ProtocolError::Unestablished(
            "Advanced Trade stop-limit uses last price and GTC",
        ));
    }
    Ok(json!({"stop_limit_stop_limit_gtc":{
        "base_size":crate::venue::format_venue_decimal(base_size(order)?)?,
        "limit_price":crate::venue::format_venue_decimal(order.price.as_ref().expect("validated limit price"))?,
        "stop_price":crate::venue::format_venue_decimal(trigger.price.as_ref().expect("validated trigger price"))?,
        "stop_direction":if trigger.comparator == v1::TriggerComparator::AtOrAbove as i32 { "STOP_DIRECTION_STOP_UP" } else { "STOP_DIRECTION_STOP_DOWN" }
    }}))
}

fn bracket(rows: &[v1::ConditionalOrderLeg]) -> Result<serde_json::Value, ProtocolError> {
    let profit = rows[0].order.as_ref().expect("validated profit leg");
    let stop = rows[1].order.as_ref().expect("validated stop leg");
    super::execution::place_plan(stop)?;
    let Some(v1::conditional_order_leg::Trigger::PriceTrigger(trigger)) = &rows[1].trigger else {
        return Err(ProtocolError::Unestablished(
            "Advanced Trade bracket needs a stop-price leg",
        ));
    };
    if rows[0].trigger.is_some()
        || profit.side != stop.side
        || profit.size != stop.size
        || profit.order_type != v1::OrderType::Limit as i32
        || profit.execution_constraint != Some(v1::OrderExecutionConstraint::Gtc as i32)
    {
        return Err(ProtocolError::Unestablished(
            "Advanced Trade bracket legs share side/base size and GTC limits",
        ));
    }
    spot_stop(stop, trigger)?;
    let stop_up = stop.side == v1::OrderSide::Buy as i32;
    if (trigger.comparator == v1::TriggerComparator::AtOrAbove as i32) != stop_up {
        return Err(ProtocolError::Unestablished(
            "Advanced Trade bracket stop direction is fixed by order side",
        ));
    }
    // The native bracket fixes the stop-limit price at 5% beyond the trigger.
    let factor = crate::venue::parse_venue_decimal(if stop_up { b"1.05" } else { b"0.95" })?;
    let native_price = crate::venue::multiply_venue_decimals(
        trigger.price.as_ref().expect("validated price"),
        &factor,
    )?;
    if crate::venue::compare_venue_decimals(
        stop.price.as_ref().expect("validated limit price"),
        &native_price,
    )? != std::cmp::Ordering::Equal
    {
        return Err(ProtocolError::Unestablished(
            "Advanced Trade bracket fixes its stop limit 5% beyond the trigger",
        ));
    }
    Ok(json!({"trigger_bracket_gtc":{
        "base_size":crate::venue::format_venue_decimal(base_size(profit)?)?,
        "limit_price":crate::venue::format_venue_decimal(profit.price.as_ref().expect("validated price"))?,
        "stop_trigger_price":crate::venue::format_venue_decimal(trigger.price.as_ref().expect("validated trigger"))?
    }}))
}

fn spot_place(
    request: &v1::PlaceConditionalOrderRequest,
    order: &v1::PlaceOrderRequest,
) -> Result<SpotPlan, ProtocolError> {
    let mut plan = super::execution::place_plan(order)?;
    let specification = request
        .specification
        .as_ref()
        .expect("validated specification");
    let rows = legs(specification);
    let body = plan.body.as_mut().expect("placement body");
    match specification.form.as_ref().expect("validated form") {
        v1::conditional_order_specification::Form::PriceTrigger(trigger) => {
            if rows.len() != 1 || rows[0].trigger.is_some() {
                return Err(ProtocolError::Unestablished(
                    "Advanced Trade stop-limit has one triggered leg",
                ));
            }
            body["order_configuration"] = spot_stop(order, trigger)?;
        }
        v1::conditional_order_specification::Form::TrailingTrigger(_) => {
            return Err(ProtocolError::Unestablished(
                "Advanced Trade has no trailing-stop order",
            ));
        }
        v1::conditional_order_specification::Form::Linked(group) => {
            match v1::LinkedOrderKind::try_from(group.kind).expect("validated group") {
                v1::LinkedOrderKind::Oco => body["order_configuration"] = bracket(rows)?,
                v1::LinkedOrderKind::Otoco => {
                    if rows[0].trigger.is_some()
                        || rows[1].order.as_ref().expect("validated leg").size != order.size
                        || rows[1].order.as_ref().expect("validated leg").side == order.side
                    {
                        return Err(ProtocolError::Unestablished(
                            "attached bracket inherits parent size and exits the opposite side",
                        ));
                    }
                    let mut attached = bracket(&rows[1..])?;
                    attached["trigger_bracket_gtc"]
                        .as_object_mut()
                        .expect("bracket object")
                        .remove("base_size");
                    body["attached_order_configuration"] = attached;
                }
                _ => {
                    return Err(ProtocolError::Unestablished(
                        "Advanced Trade create attaches only a native bracket",
                    ))
                }
            }
        }
    }
    Ok(plan)
}

pub fn is_conditional(row: &RawObject, global: bool) -> Result<bool, ProtocolError> {
    let kind: String = protocol::read(row, "order_type")?;
    Ok(if global {
        matches!(
            kind.as_str(),
            "stop_limit" | "stop_market" | "take_limit" | "take_market" | "trailing_stop"
        ) || protocol::optional::<Vec<String>>(row, "oto_order_ids")?
            .is_some_and(|ids| !ids.is_empty())
            || protocol::optional::<String>(row, "oco_ref")?.is_some_and(|id| !id.is_empty())
            || protocol::optional::<bool>(row, "is_primary_otoco")? == Some(true)
    } else {
        matches!(kind.as_str(), "STOP" | "STOP_LIMIT" | "BRACKET")
            || protocol::optional::<String>(row, "attached_order_id")?
                .is_some_and(|s| !s.is_empty())
    })
}

pub fn record(
    row: &RawObject,
    scope: &v1::ExecutionAccountScope,
    global: bool,
    observed: i64,
) -> Result<v1::ConditionalOrderRecord, ProtocolError> {
    let native: String = protocol::read(
        row,
        if global {
            "instrument_name"
        } else {
            "product_id"
        },
    )?;
    let instrument = catalog::by_native(
        if global {
            v1::MarketType::Futures
        } else {
            v1::MarketType::Spot
        },
        &native,
    )?;
    let children = if global {
        protocol::optional::<Vec<String>>(row, "oto_order_ids")?.unwrap_or_default()
    } else {
        protocol::optional::<String>(row, "attached_order_id")?
            .filter(|id| !id.is_empty())
            .into_iter()
            .collect()
    };
    let record = v1::ConditionalOrderRecord {
        selector: Some(v1::ConditionalOrderSelector {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.identity()),
            id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                protocol::read(row, "order_id")?,
            )),
            kind: if global && protocol::read::<String>(row, "order_type")? == "trailing_stop" {
                Some(v1::ConditionalOrderSelectorKind::Trailing as i32)
            } else {
                None
            },
        }),
        child_orders: children
            .into_iter()
            .map(|id| v1::OrderReference {
                account_scope: Some(scope.clone()),
                instrument: Some(instrument.identity()),
                client_order_id: None,
                exchange_order_id: Some(id),
            })
            .collect(),
        native_status: protocol::optional(row, if global { "order_state" } else { "status" })?,
        observed_at: Some(response::observed(observed)),
        source_time: if global {
            Some(protocol::timestamp_ms(
                protocol::integer(row, "last_update_timestamp")?,
                v1::TimestampKind::SourceEvent,
            ))
        } else {
            None
        },
        specification: None,
        parent_client_conditional_id: protocol::optional::<String>(
            row,
            if global { "label" } else { "client_order_id" },
        )?
        .filter(|id| !id.is_empty()),
    };
    record.validate_contract()?;
    Ok(record)
}

fn acknowledgement(record: v1::ConditionalOrderRecord) -> v1::ConditionalOrderAcknowledgement {
    v1::ConditionalOrderAcknowledgement {
        selector: record.selector,
        native_status: record.native_status,
        child_orders: record.child_orders,
        observed_at: record.observed_at,
        source_time: record.source_time,
        parent_client_conditional_id: record.parent_client_conditional_id,
        venue_assigns_child_client_ids: Some(true),
    }
}

#[derive(Default)]
struct ReturnedFacts {
    fills: Vec<v1::FillRecord>,
    refused_rows: Vec<v1::RowRefusal>,
    identity_reads: Vec<v1::GetOrderResult>,
}

fn returned_facts(
    result: &RawObject,
    row: &RawObject,
    scope: &v1::ExecutionAccountScope,
    uid: &str,
    observed: i64,
    namespaces: &Namespaces,
) -> Result<ReturnedFacts, ProtocolError> {
    let order = global_response::order(row, scope, uid, observed, namespaces)?;
    let (fills, refused_rows) = global_response::returned_fills(result, uid, &order, namespaces)?;
    Ok(ReturnedFacts {
        fills,
        refused_rows,
        identity_reads: vec![v1::GetOrderResult {
            outcome: Some(v1::get_order_result::Outcome::Order(Box::new(order))),
            ..Default::default()
        }],
    })
}

async fn selected(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    selector: &v1::ConditionalOrderSelector,
) -> Result<RawObject, DispatchFailure> {
    let Some(v1::conditional_order_selector::Id::NativeConditionalId(id)) = &selector.id else {
        return Err(unsupported(
            v1::ExecutionOperation::ConditionalOrders,
            "conditional mutations need the exact native ID; gateway labels are nonunique",
        ));
    };
    let global = selector
        .account_scope
        .as_ref()
        .expect("validated scope")
        .wallet
        == v1::WalletKind::Futures as i32;
    let row = if global {
        let uid = global_execution::bound_uid(&execution.client, caller, account).await?;
        let mut plan = GlobalPlan::new("private/get_order_state");
        plan.parameter("order_id", id)
            .map_err(|e| failed(e, None))?;
        let row = global_response::result(
            &execution
                .client
                .global(caller, account, &plan, None)
                .await?,
        )
        .map_err(|e| failed(e, None))?;
        global_response::check_account(&row, &uid).map_err(|e| failed(e, None))?;
        row
    } else {
        let portfolio = execution.native_portfolio(caller, account).await?;
        let plan = SpotPlan::get(format!("/api/v3/brokerage/orders/historical/{id}"));
        let envelope: RawObject =
            protocol::decode(&execution.client.spot(caller, account, &plan, None).await?)
                .map_err(|e| failed(e, None))?;
        let row: RawObject = protocol::read(&envelope, "order").map_err(|e| failed(e, None))?;
        response::check_portfolio(&row, Some(&portfolio)).map_err(|e| failed(e, None))?;
        row
    };
    let fact = record(
        &row,
        selector.account_scope.as_ref().expect("validated scope"),
        global,
        now_ms(None)?,
    )
    .map_err(|e| failed(e, None))?;
    let native = fact.selector.as_ref().expect("decoded selector");
    if native.instrument != selector.instrument
        || native.id != selector.id
        || selector.kind.is_some_and(|kind| native.kind != Some(kind))
        || !is_conditional(&row, global).map_err(|e| failed(e, None))?
    {
        return Err(failed(
            ProtocolError::Malformed("conditional selector does not match the native order"),
            None,
        ));
    }
    Ok(row)
}

pub async fn execute(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
    mutation: Option<MutationDispatch>,
) -> Result<ExecutionReply, DispatchFailure> {
    match call {
        ExecutionCall::PlaceConditionalOrder(request) => {
            let observed;
            let mut facts = ReturnedFacts::default();
            let ack = match place(request).map_err(|e| failed(e, None))? {
                Plan::Spot(plan) => {
                    let body = execution
                        .client
                        .spot(caller, account, &plan, mutation)
                        .await?;
                    observed = now_ms(None)?;
                    let mut order = legs(
                        request
                            .specification
                            .as_ref()
                            .expect("validated specification"),
                    )[0]
                    .order
                    .as_ref()
                    .expect("validated leg")
                    .clone();
                    order
                        .client_order_id
                        .clone_from(&request.client_conditional_id);
                    let ack = response::acknowledgement(&order, &body, observed)
                        .map_err(|e| failed(e, mutation))?;
                    let reference = ack.order.expect("decoded acknowledgement");
                    v1::ConditionalOrderAcknowledgement {
                        selector: Some(v1::ConditionalOrderSelector {
                            account_scope: request.account_scope.clone(),
                            instrument: request.instrument.clone(),
                            id: reference
                                .exchange_order_id
                                .map(v1::conditional_order_selector::Id::NativeConditionalId),
                            kind: None,
                        }),
                        observed_at: Some(response::observed(observed)),
                        parent_client_conditional_id: reference.client_order_id,
                        venue_assigns_child_client_ids: Some(true),
                        ..Default::default()
                    }
                }
                Plan::Global(plan) => {
                    let uid =
                        global_execution::bound_uid(&execution.client, caller, account).await?;
                    let body = execution
                        .client
                        .global(caller, account, &plan, mutation)
                        .await?;
                    observed = now_ms(None)?;
                    let result = global_response::result(&body).map_err(|e| failed(e, mutation))?;
                    let row: RawObject =
                        protocol::read(&result, "order").map_err(|e| failed(e, mutation))?;
                    global_response::check_account(&row, &uid).map_err(|e| failed(e, mutation))?;
                    let label: String =
                        protocol::read(&row, "label").map_err(|e| failed(e, mutation))?;
                    if label != request.client_conditional_id {
                        return Err(failed(
                            ProtocolError::Malformed("conditional parent label"),
                            mutation,
                        ));
                    }
                    facts = returned_facts(
                        &result,
                        &row,
                        request.account_scope.as_ref().expect("validated scope"),
                        &uid,
                        observed,
                        &execution.namespaces,
                    )
                    .map_err(|e| failed(e, mutation))?;
                    acknowledgement(
                        record(
                            &row,
                            request.account_scope.as_ref().expect("validated scope"),
                            true,
                            observed,
                        )
                        .map_err(|e| failed(e, mutation))?,
                    )
                }
            };
            Ok(ExecutionReply::PlaceConditionalOrder(
                v1::PlaceConditionalOrderResult {
                    outcome: Some(v1::place_conditional_order_result::Outcome::Acknowledged(
                        ack,
                    )),
                    fills: facts.fills,
                    refused_rows: facts.refused_rows,
                    identity_reads: facts.identity_reads,
                    ..Default::default()
                },
            ))
        }
        ExecutionCall::CancelBatchOrders(request) => {
            cancel_batch(execution, caller, account, request, mutation).await
        }
        ExecutionCall::EditConditionalOrder(request) => {
            let selector = request.selector.as_ref().expect("validated selector");
            let row = selected(execution, caller, account, selector).await?;
            check_owner(
                &row,
                request.mutation.as_ref().expect("validated mutation"),
                selector,
                mutation,
                &execution.namespaces,
            )?;
            let edit = request.edit.as_ref().expect("validated edit");
            let global = selector
                .account_scope
                .as_ref()
                .expect("validated scope")
                .wallet
                == v1::WalletKind::Futures as i32;
            let id = protocol::read::<String>(&row, "order_id").map_err(|e| failed(e, None))?;
            let (updated, facts) = if global {
                let uid = global_execution::bound_uid(&execution.client, caller, account).await?;
                let mut plan = GlobalPlan::new("private/edit");
                plan.work_class = crate::RestWorkClass::RiskIncreasingEntry;
                plan.parameter("order_id", id)
                    .map_err(|e| failed(e, None))?;
                for constraint in ["reduce_only", "post_only", "reject_post_only"] {
                    if let Some(value) =
                        protocol::optional::<bool>(&row, constraint).map_err(|e| failed(e, None))?
                    {
                        plan.parameter(constraint, value)
                            .map_err(|e| failed(e, None))?;
                    }
                }
                if let Some(price) = &edit.price {
                    plan.decimal("price", price).map_err(|e| failed(e, None))?;
                }
                if let Some(size) = &edit.size {
                    let Some(v1::order_size::Size::BaseQuantity(q)) = &size.size else {
                        return Err(unsupported(
                            v1::ExecutionOperation::EditConditionalOrder,
                            "gateway edits require base quantity",
                        ));
                    };
                    plan.decimal("amount", q).map_err(|e| failed(e, None))?;
                }
                if let Some(trigger) = &edit.price_trigger {
                    same_global_trigger(&row, trigger).map_err(|e| failed(e, None))?;
                    plan.decimal(
                        "trigger_price",
                        trigger.price.as_ref().expect("validated price"),
                    )
                    .map_err(|e| failed(e, None))?;
                }
                if let Some(trigger) = &edit.trailing_trigger {
                    let native: String =
                        protocol::read(&row, "trigger").map_err(|e| failed(e, None))?;
                    if native != trigger_name(trigger.reference) {
                        return Err(unsupported(
                            v1::ExecutionOperation::EditConditionalOrder,
                            "native edit cannot change trigger reference",
                        ));
                    }
                    plan.decimal(
                        "trigger_offset",
                        trailing(trigger).map_err(|e| failed(e, None))?,
                    )
                    .map_err(|e| failed(e, None))?;
                }
                let result = global_response::result(
                    &execution
                        .client
                        .global(caller, account, &plan, mutation)
                        .await?,
                )
                .map_err(|e| failed(e, mutation))?;
                let updated = protocol::read(&result, "order").map_err(|e| failed(e, mutation))?;
                let facts = returned_facts(
                    &result,
                    &updated,
                    selector.account_scope.as_ref().expect("validated scope"),
                    &uid,
                    now_ms(None)?,
                    &execution.namespaces,
                )
                .map_err(|e| failed(e, mutation))?;
                (updated, facts)
            } else {
                let configuration: RawObject =
                    protocol::read(&row, "order_configuration").map_err(|e| failed(e, None))?;
                let options: RawObject = configuration
                    .values()
                    .next()
                    .ok_or_else(|| failed(ProtocolError::Missing("configuration"), None))
                    .and_then(|raw| {
                        protocol::decode(raw.get().as_bytes()).map_err(|e| failed(e, None))
                    })?;
                let price = edit
                    .price
                    .clone()
                    .map(Ok)
                    .unwrap_or_else(|| protocol::decimal(&options, "limit_price"))
                    .map_err(|e| failed(e, None))?;
                let quantity = match edit.size.as_ref().and_then(|s| s.size.as_ref()) {
                    Some(v1::order_size::Size::BaseQuantity(q)) => q.clone(),
                    Some(_) => {
                        return Err(unsupported(
                            v1::ExecutionOperation::EditConditionalOrder,
                            "Advanced Trade conditional edits require base size",
                        ))
                    }
                    None => {
                        protocol::decimal(&options, "base_size").map_err(|e| failed(e, None))?
                    }
                };
                let mut body = json!({"order_id":id,"price":crate::venue::format_venue_decimal(&price).map_err(|e| failed(e.into(), None))?,
                    "size":crate::venue::format_venue_decimal(&quantity).map_err(|e| failed(e.into(), None))?});
                if let Some(trigger) = &edit.price_trigger {
                    let above = if configuration.contains_key("trigger_bracket_gtc")
                        || configuration.contains_key("trigger_bracket_gtd")
                    {
                        protocol::read::<String>(&row, "side").map_err(|e| failed(e, None))?
                            == "BUY"
                    } else {
                        protocol::read::<String>(&options, "stop_direction")
                            .map_err(|e| failed(e, None))?
                            == "STOP_DIRECTION_STOP_UP"
                    };
                    if above != (trigger.comparator == v1::TriggerComparator::AtOrAbove as i32) {
                        return Err(unsupported(
                            v1::ExecutionOperation::EditConditionalOrder,
                            "native edit cannot change stop direction",
                        ));
                    }
                    body["stop_price"] = json!(crate::venue::format_venue_decimal(
                        trigger.price.as_ref().expect("validated trigger")
                    )
                    .map_err(|e| failed(e.into(), None))?);
                }
                execution
                    .client
                    .spot(
                        caller,
                        account,
                        &SpotPlan::post("/api/v3/brokerage/orders/edit", body),
                        mutation,
                    )
                    .await?;
                // The edit response is only a submission acknowledgement.
                return Ok(ExecutionReply::EditConditionalOrder(
                    v1::EditConditionalOrderResult {
                        outcome: Some(v1::edit_conditional_order_result::Outcome::Acknowledged(
                            v1::ConditionalOrderAcknowledgement {
                                selector: request.selector.clone(),
                                observed_at: Some(response::observed(now_ms(None)?)),
                                parent_client_conditional_id: protocol::optional::<String>(
                                    &row,
                                    "client_order_id",
                                )
                                .map_err(|e| failed(e, mutation))?
                                .filter(|id| !id.is_empty()),
                                venue_assigns_child_client_ids: Some(true),
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    },
                ));
            };
            let ack = acknowledgement(
                record(
                    &updated,
                    selector.account_scope.as_ref().expect("validated scope"),
                    true,
                    now_ms(None)?,
                )
                .map_err(|e| failed(e, mutation))?,
            );
            Ok(ExecutionReply::EditConditionalOrder(
                v1::EditConditionalOrderResult {
                    outcome: Some(v1::edit_conditional_order_result::Outcome::Acknowledged(
                        ack,
                    )),
                    fills: facts.fills,
                    refused_rows: facts.refused_rows,
                    identity_reads: facts.identity_reads,
                    ..Default::default()
                },
            ))
        }
        ExecutionCall::CancelConditionalOrder(request) => {
            let selector = request.selector.as_ref().expect("validated selector");
            let row = selected(execution, caller, account, selector).await?;
            check_owner(
                &row,
                request.mutation.as_ref().expect("validated mutation"),
                selector,
                mutation,
                &execution.namespaces,
            )?;
            let global = selector
                .account_scope
                .as_ref()
                .expect("validated scope")
                .wallet
                == v1::WalletKind::Futures as i32;
            let id: String = protocol::read(&row, "order_id").map_err(|e| failed(e, None))?;
            let ack = if global {
                let mut plan = GlobalPlan::new("private/cancel");
                plan.work_class = crate::RestWorkClass::CancelRiskReduction;
                plan.parameter("order_id", id)
                    .map_err(|e| failed(e, None))?;
                let result = global_response::result(
                    &execution
                        .client
                        .global(caller, account, &plan, mutation)
                        .await?,
                )
                .map_err(|e| failed(e, mutation))?;
                acknowledgement(
                    record(
                        &result,
                        selector.account_scope.as_ref().expect("validated scope"),
                        true,
                        now_ms(None)?,
                    )
                    .map_err(|e| failed(e, mutation))?,
                )
            } else {
                let mut plan = SpotPlan::post(
                    "/api/v3/brokerage/orders/batch_cancel",
                    json!({"order_ids":[id]}),
                );
                plan.work_class = crate::RestWorkClass::CancelRiskReduction;
                let envelope: RawObject = protocol::decode(
                    &execution
                        .client
                        .spot(caller, account, &plan, mutation)
                        .await?,
                )
                .map_err(|e| failed(e, mutation))?;
                let results: Vec<RawObject> =
                    protocol::read(&envelope, "results").map_err(|e| failed(e, mutation))?;
                let result = results
                    .iter()
                    .find(|row| {
                        protocol::read::<String>(*row, "order_id")
                            .is_ok_and(|returned| returned == id)
                    })
                    .ok_or_else(|| {
                        failed(
                            ProtocolError::Malformed("conditional cancel result"),
                            mutation,
                        )
                    })?;
                cancel_status(result, mutation)?;
                v1::ConditionalOrderAcknowledgement {
                    selector: request.selector.clone(),
                    observed_at: Some(response::observed(now_ms(None)?)),
                    parent_client_conditional_id: protocol::optional::<String>(
                        &row,
                        "client_order_id",
                    )
                    .map_err(|e| failed(e, mutation))?
                    .filter(|id| !id.is_empty()),
                    venue_assigns_child_client_ids: Some(true),
                    ..Default::default()
                }
            };
            Ok(ExecutionReply::CancelConditionalOrder(
                v1::CancelConditionalOrderResult {
                    outcome: Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(
                        ack,
                    )),
                },
            ))
        }
        _ => unreachable!("native order dispatch"),
    }
}

fn check_owner(
    row: &RawObject,
    mutation: &v1::MutationIdentity,
    selector: &v1::ConditionalOrderSelector,
    dispatch: Option<MutationDispatch>,
    namespaces: &Namespaces,
) -> Result<(), DispatchFailure> {
    let global = selector
        .account_scope
        .as_ref()
        .expect("validated scope")
        .wallet
        == v1::WalletKind::Futures as i32;
    let label: Option<String> =
        protocol::optional(row, if global { "label" } else { "client_order_id" })
            .map_err(|e| failed(e, dispatch))?;
    if !label.as_deref().is_some_and(|label| {
        mutation.namespace.as_deref().is_some_and(|namespace| {
            namespaces.owner(v1::ExiVenue::Coinbase as i32, label) == namespace
        })
    }) {
        return Err(DispatchFailure::operation(terminal_failure(
            invalid_problem("conditional order belongs to another namespace"),
        )));
    }
    Ok(())
}

fn same_global_trigger(row: &RawObject, trigger: &v1::PriceTrigger) -> Result<(), ProtocolError> {
    let native: String = protocol::read(row, "trigger")?;
    let kind: String = protocol::read(row, "order_type")?;
    let side: String = protocol::read(row, "direction")?;
    let stop = kind.starts_with("stop_");
    let above = (side == "buy") == stop;
    if native != trigger_name(trigger.reference)
        || above != (trigger.comparator == v1::TriggerComparator::AtOrAbove as i32)
    {
        return Err(ProtocolError::Unestablished(
            "native edit cannot change trigger reference/comparator",
        ));
    }
    Ok(())
}

fn cancel_status(
    row: &RawObject,
    mutation: Option<MutationDispatch>,
) -> Result<(), DispatchFailure> {
    if !protocol::read::<bool>(row, "success").map_err(|e| failed(e, mutation))? {
        let reason: String =
            protocol::read(row, "failure_reason").map_err(|e| failed(e, mutation))?;
        return Err(DispatchFailure::operation(terminal_failure(
            upstream_problem(&reason, v1::RetryDisposition::Terminal),
        )));
    }
    Ok(())
}

async fn cancel_batch(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::CancelBatchOrdersRequest,
    mutation: Option<MutationDispatch>,
) -> Result<ExecutionReply, DispatchFailure> {
    let mut selectors = Vec::new();
    for item in &request.items {
        let request = item.request.as_ref().expect("validated item");
        let order = execution
            .order(
                caller,
                account,
                request.order.as_ref().expect("validated selector"),
            )
            .await?;
        if order.namespace
            != request
                .mutation
                .as_ref()
                .expect("validated mutation")
                .namespace
        {
            return Err(DispatchFailure::operation(terminal_failure(
                invalid_problem("batch order belongs to another namespace"),
            )));
        }
        let reference = order.order.expect("decoded reference");
        selectors.push(v1::OrderSelector {
            account_scope: reference.account_scope,
            instrument: reference.instrument,
            order_id: reference
                .exchange_order_id
                .map(v1::order_selector::OrderId::ExchangeOrderId),
        });
    }
    let ids: Vec<_> = selectors
        .iter()
        .map(|s| match s.order_id.as_ref().expect("native selector") {
            v1::order_selector::OrderId::ExchangeOrderId(id) => id,
            _ => unreachable!("resolved selector"),
        })
        .collect();
    let mut plan = SpotPlan::post(
        "/api/v3/brokerage/orders/batch_cancel",
        json!({"order_ids":ids}),
    );
    plan.work_class = crate::RestWorkClass::CancelRiskReduction;
    let body = execution
        .client
        .spot(caller, account, &plan, mutation)
        .await?;
    let envelope: RawObject = protocol::decode(&body).map_err(|e| failed(e, mutation))?;
    let rows: Vec<RawObject> =
        protocol::read(&envelope, "results").map_err(|e| failed(e, mutation))?;
    let mut by_id = std::collections::BTreeMap::new();
    for row in rows {
        let id: String = protocol::read(&row, "order_id").map_err(|e| failed(e, mutation))?;
        if !ids.iter().any(|expected| **expected == id) || by_id.insert(id, row).is_some() {
            return Err(failed(
                ProtocolError::Malformed("batch cancel correlation"),
                mutation,
            ));
        }
    }
    let observed = response::observed(now_ms(None)?);
    let mut item_results = Vec::new();
    for (item, selector) in request.items.iter().zip(selectors) {
        let id = match selector.order_id.as_ref().expect("resolved ID") {
            v1::order_selector::OrderId::ExchangeOrderId(id) => id,
            _ => unreachable!(),
        };
        let outcome = if let Some(row) = by_id.remove(id) {
            let result = match cancel_status(&row, mutation) {
                Ok(()) => v1::CancelOrderResult {
                    outcome: Some(v1::cancel_order_result::Outcome::Submitted(Box::new(
                        v1::CancelSubmissionAcknowledgement {
                            order: Some(selector),
                            observed_at: Some(observed.clone()),
                            venue_status: None,
                            source_time: None,
                        },
                    ))),
                    ..Default::default()
                },
                Err(error) => v1::CancelOrderResult {
                    outcome: Some(v1::cancel_order_result::Outcome::Failure(
                        crate::venue::dispatch::read_failure(error),
                    )),
                    ..Default::default()
                },
            };
            v1::batch_cancel_item_result::Outcome::Result(result)
        } else {
            v1::batch_cancel_item_result::Outcome::TransportRefusal(v1::BatchItemTransportRefusal {
                problem: Some(crate::venue::language::dependency_problem(
                    "native batch reply omitted this order",
                )),
                phase: v1::TransportFailurePhase::UndecodableResponse as i32,
            })
        };
        item_results.push(v1::BatchCancelItemResult {
            client_item_id: item.client_item_id.clone(),
            outcome: Some(outcome),
        });
    }
    Ok(ExecutionReply::CancelBatchOrders(
        v1::CancelBatchOrdersResult {
            outcome: Some(v1::cancel_batch_orders_result::Outcome::Batch(
                v1::BatchCancelSuccess {
                    account_scope: request.account_scope.clone(),
                    item_results,
                    native_batch_id: None,
                    observed_at: Some(observed),
                },
            )),
        },
    ))
}
