//! Native Classic order additions. Unsupported native forms never emulate orders.
use super::execution::{mapping, require_scope, validate_base_quantity, validate_price};
use super::history::{field, text};
use super::{
    KucoinExecutionCodec, KucoinHttpMethod, KucoinParameterValue, KucoinRatePool, KucoinRestCall,
    KucoinRestClient,
};
use crate::venue::dispatch::{decode_error, plan_error, plan_failure, producer_timestamp_ms};
use crate::venue::language::{
    CallScope, DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch,
};
use crate::{RestAuthority, RestWorkClass};
use exi_contract::{v1, ValidateContract};
use serde_json::{value::RawValue, Value};
use std::collections::{BTreeMap, BTreeSet};

type Fields = BTreeMap<String, Box<RawValue>>;
pub(super) fn data(
    body: &[u8],
    mutation: Option<MutationDispatch>,
) -> Result<Box<RawValue>, DispatchFailure> {
    let root: Fields =
        serde_json::from_slice(body).map_err(|e| decode_error(mutation, Some(&e)))?;
    let code = field(&root, "code")
        .and_then(text)
        .map_err(|_| decode_error(mutation, None))?;
    if code != "200000" {
        return Err(decode_error(mutation, None));
    }
    root.into_iter()
        .find(|(k, _)| k == "data")
        .map(|(_, v)| v)
        .ok_or_else(|| decode_error(mutation, None))
}
pub(super) fn string(
    row: &Fields,
    name: &str,
    mutation: Option<MutationDispatch>,
) -> Result<String, DispatchFailure> {
    field(row, name)
        .and_then(text)
        .map_err(|_| decode_error(mutation, None))
}
fn parameter(name: &str, value: impl Into<String>) -> (String, KucoinParameterValue) {
    (name.to_owned(), KucoinParameterValue::Text(value.into()))
}
pub(super) fn call(
    path: &str,
    method: KucoinHttpMethod,
    parameters: Vec<(String, KucoinParameterValue)>,
    weight: u32,
    work: RestWorkClass,
) -> KucoinRestCall {
    KucoinRestCall::new(
        path,
        method,
        v1::MarketType::Spot,
        parameters,
        true,
        KucoinRatePool::Spot,
        weight,
        work,
    )
}
fn edit_plan(r: &v1::EditOrderRequest) -> Result<KucoinRestCall, DispatchFailure> {
    r.validate_contract()
        .map_err(|e| plan_error(e.to_string(), None))?;
    let selector = r
        .order
        .as_ref()
        .ok_or_else(|| plan_error("edit selector missing".into(), None))?;
    let instrument = selector
        .instrument
        .as_ref()
        .ok_or_else(|| plan_error("edit instrument missing".into(), None))?;
    let scope = selector
        .account_scope
        .as_ref()
        .ok_or_else(|| plan_error("edit account missing".into(), None))?;
    require_scope(scope, instrument).map_err(|e| plan_failure(&e, None))?;
    if scope.wallet != v1::WalletKind::Spot as i32 {
        return Err(crate::venue::language::DispatchFailure::operation(
            crate::venue::language::unsupported_failure(
                v1::ExecutionOperation::EditOrder,
                "Classic margin offers no native edit endpoint",
            ),
        ));
    }
    let n = mapping(instrument).map_err(|e| plan_failure(&e, None))?;
    let mut p = vec![parameter("symbol", n.native_symbol.clone())];
    match selector.order_id.as_ref() {
        Some(v1::order_selector::OrderId::ExchangeOrderId(id)) => p.push(parameter("orderId", id)),
        Some(v1::order_selector::OrderId::ClientOrderId(id)) => p.push(parameter("clientOid", id)),
        None => return Err(plan_error("edit identity missing".into(), None)),
    }
    if let Some(price) = &r.price {
        validate_price(price, &n).map_err(|e| plan_failure(&e, None))?;
        p.push(parameter(
            "newPrice",
            crate::venue::format_venue_decimal(price)
                .map_err(|e| plan_error(e.to_string(), None))?,
        ));
    }
    if let Some(size) = &r.quantity {
        validate_base_quantity(size, &n, v1::OrderType::Limit)
            .map_err(|e| plan_failure(&e, None))?;
        p.push(parameter(
            "newSize",
            crate::venue::format_venue_decimal(size)
                .map_err(|e| plan_error(e.to_string(), None))?,
        ));
    }
    Ok(call(
        "/api/v1/hf/orders/alter",
        KucoinHttpMethod::Post,
        p,
        1,
        RestWorkClass::RiskIncreasingEntry,
    ))
}
fn batch_plan(r: &v1::PlaceBatchOrdersRequest) -> Result<KucoinRestCall, DispatchFailure> {
    r.validate_contract()
        .map_err(|e| plan_error(e.to_string(), None))?;
    if r.items.len() > 20
        || r.account_scope
            .as_ref()
            .is_none_or(|s| s.wallet != v1::WalletKind::Spot as i32)
    {
        return Err(DispatchFailure::operation(
            crate::venue::language::unsupported_failure(
                v1::ExecutionOperation::PlaceBatchOrders,
                "Classic spot native batches admit at most 20 orders; margin has no batch endpoint",
            ),
        ));
    }
    let mut ids = BTreeSet::new();
    let mut orders = Vec::new();
    for item in &r.items {
        let request = item
            .request
            .as_ref()
            .ok_or_else(|| plan_error("batch order missing".into(), None))?;
        if request.read_back {
            return Err(unsupported(v1::ExecutionOperation::PlaceBatchOrders,
                "Classic native batch placement returns acknowledgements; per-item read_back is unavailable in this mapping"));
        }
        super::declaration::DECLARATION
            .client_order_id
            .validate(&request.client_order_id)
            .map_err(|e| plan_error(format!("invalid batch client ID: {e:?}"), None))?;
        if !ids.insert(&request.client_order_id) {
            return Err(plan_error(
                "native client order IDs must be distinct".into(),
                None,
            ));
        }
        let plan =
            KucoinExecutionCodec::place_order(request).map_err(|e| plan_failure(&e, None))?;
        let mut fields = serde_json::Map::new();
        for (k, v) in plan.parameters() {
            fields.insert(k.clone(), v.json().map_err(|e| plan_failure(&e, None))?);
        }
        orders.push(Value::Object(fields));
    }
    Ok(call(
        "/api/v1/hf/orders/multi",
        KucoinHttpMethod::Post,
        vec![(
            "orderList".into(),
            KucoinParameterValue::Json(Value::Array(orders)),
        )],
        1,
        RestWorkClass::RiskIncreasingEntry,
    ))
}
fn conditional_plan(
    r: &v1::PlaceConditionalOrderRequest,
) -> Result<KucoinRestCall, DispatchFailure> {
    r.validate_contract()
        .map_err(|e| plan_error(e.to_string(), None))?;
    super::declaration::DECLARATION
        .client_order_id
        .validate(&r.client_conditional_id)
        .map_err(|e| plan_error(format!("invalid conditional client ID: {e:?}"), None))?;
    if !r
        .client_conditional_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(plan_error(
            "conditional client ID contains a byte the native API does not admit".into(),
            None,
        ));
    }
    let spec = r
        .specification
        .as_ref()
        .ok_or_else(|| plan_error("conditional specification missing".into(), None))?;
    let margin = r
        .account_scope
        .as_ref()
        .is_some_and(|s| s.wallet == v1::WalletKind::CrossMargin as i32);
    match spec.form.as_ref() {
        Some(v1::conditional_order_specification::Form::PriceTrigger(trigger)) => {
            if trigger.reference != v1::TriggerReference::Last as i32
                || spec.triggered_legs.len() != 1
            {
                return Err(unsupported(
                    v1::ExecutionOperation::PlaceConditionalOrder,
                    "Classic stop orders require one leg and the last traded price",
                ));
            }
            let leg = &spec.triggered_legs[0];
            if leg.trigger.is_some() {
                return Err(unsupported(
                    v1::ExecutionOperation::PlaceConditionalOrder,
                    "nested stop trigger",
                ));
            }
            let request = leg
                .order
                .as_ref()
                .ok_or_else(|| plan_error("triggered order missing".into(), None))?;
            if request.client_order_id!=r.client_conditional_id {
                return Err(unsupported(v1::ExecutionOperation::PlaceConditionalOrder,"a Classic stop has one clientOid; the leg and conditional client IDs must match"));
            }
            let plan = KucoinExecutionCodec::place_order(request)
                .map_err(|e| plan_failure(&e, None))?;
            let mut p = plan.parameters().to_vec();
            p.retain(|(k, _)| k != "clientOid");
            p.push(parameter("clientOid", &r.client_conditional_id));
            p.push(parameter(
                "stop",
                if trigger.comparator == v1::TriggerComparator::AtOrAbove as i32 {
                    "entry"
                } else {
                    "loss"
                },
            ));
            let n = mapping(
                request
                    .instrument
                    .as_ref()
                    .ok_or_else(|| plan_error("instrument missing".into(), None))?,
            )
            .map_err(|e| plan_failure(&e, None))?;
            validate_price(
                trigger
                    .price
                    .as_ref()
                    .ok_or_else(|| plan_error("stop price missing".into(), None))?,
                &n,
            )
            .map_err(|e| plan_failure(&e, None))?;
            p.push(parameter(
                "stopPrice",
                crate::venue::format_venue_decimal(
                    trigger.price.as_ref().expect("validated price"),
                )
                .map_err(|e| plan_error(e.to_string(), None))?,
            ));
            Ok(call(
                if margin {
                    "/api/v3/hf/margin/stop-order"
                } else {
                    "/api/v1/stop-order"
                },
                KucoinHttpMethod::Post,
                p,
                if margin { 3 } else { 1 },
                RestWorkClass::RiskIncreasingEntry,
            ))
        }
        _ => Err(unsupported(
            v1::ExecutionOperation::PlaceConditionalOrder,
            "Classic OCO accepts one group clientOid and cannot honor the independent client order IDs required by the current leg requests; trailing/OTO/OTOCO forms are also unavailable",
        )),
    }
}
fn unsupported(operation: v1::ExecutionOperation, detail: &str) -> DispatchFailure {
    DispatchFailure::operation(crate::venue::language::unsupported_failure(
        operation, detail,
    ))
}
fn cancel_plan(
    r: &v1::CancelConditionalOrderRequest,
    kind: &str,
) -> Result<KucoinRestCall, DispatchFailure> {
    r.validate_contract()
        .map_err(|e| plan_error(e.to_string(), None))?;
    let selector = r
        .selector
        .as_ref()
        .ok_or_else(|| plan_error("conditional selector missing".into(), None))?;
    let scope = selector
        .account_scope
        .as_ref()
        .ok_or_else(|| plan_error("conditional account missing".into(), None))?;
    let instrument = selector
        .instrument
        .as_ref()
        .ok_or_else(|| plan_error("conditional instrument missing".into(), None))?;
    require_scope(scope, instrument).map_err(|e| plan_failure(&e, None))?;
    let id = match selector.id.as_ref() {
        Some(v1::conditional_order_selector::Id::NativeConditionalId(id)) => id,
        _ => {
            return Err(unsupported(
                v1::ExecutionOperation::CancelConditionalOrder,
                "Classic cancellation requires a native conditional ID",
            ))
        }
    };
    if id.is_empty()
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(plan_error("invalid conditional native ID".into(), None));
    }
    let margin = scope.wallet == v1::WalletKind::CrossMargin as i32;
    let prefix = match (margin, kind) {
        (false, "stop") => "/api/v1/stop-order",
        (true, "stop") => "/api/v3/hf/margin/stop-order",
        (false, "oco") => "/api/v3/oco/order",
        (true, "oco") => "/api/v3/hf/margin/oco-order",
        _ => return Err(plan_error("unknown conditional kind".into(), None)),
    };
    Ok(call(
        &format!("{prefix}/{id}"),
        KucoinHttpMethod::Delete,
        Vec::new(),
        if margin { 3 } else { 1 },
        RestWorkClass::CancelRiskReduction,
    ))
}

fn prove_conditional(
    body: &[u8],
    r: &v1::CancelConditionalOrderRequest,
    kind: &str,
) -> Result<(), DispatchFailure> {
    let row: Fields =
        serde_json::from_str(data(body, None)?.get()).map_err(|e| decode_error(None, Some(&e)))?;
    let selector = r
        .selector
        .as_ref()
        .ok_or_else(|| decode_error(None, None))?;
    let id = match selector.id.as_ref() {
        Some(v1::conditional_order_selector::Id::NativeConditionalId(id)) => id,
        _ => return Err(decode_error(None, None)),
    };
    let n = mapping(
        selector
            .instrument
            .as_ref()
            .ok_or_else(|| decode_error(None, None))?,
    )
    .map_err(|e| plan_failure(&e, None))?;
    if string(&row, if kind == "stop" { "id" } else { "orderId" }, None)? != *id
        || string(&row, "symbol", None)? != n.native_symbol
    {
        return Err(decode_error(None, None));
    }
    Ok(())
}

pub async fn execute(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call_value: &ExecutionCall,
    mutation: Option<MutationDispatch>,
    now: i64,
) -> Result<ExecutionReply, DispatchFailure> {
    match call_value {
        ExecutionCall::EditOrder(r) => {
            let plan = edit_plan(r)?;
            let body =
                super::dispatch::send_kucoin(client, authority, caller, account, &plan, mutation)
                    .await?;
            let row: Fields = serde_json::from_str(data(&body, mutation)?.get())
                .map_err(|e| decode_error(mutation, Some(&e)))?;
            let selector = r.order.as_ref().expect("validated selector");
            let reference = v1::OrderReference {
                account_scope: selector.account_scope.clone(),
                instrument: selector.instrument.clone(),
                client_order_id: Some(string(&row, "clientOid", mutation)?),
                exchange_order_id: Some(string(&row, "newOrderId", mutation)?),
            };
            let acknowledgement = v1::OrderAcknowledgement {
                order: Some(reference),
                venue_status: None,
                observed_at: Some(producer_timestamp_ms(now)),
                source_time: None,
            };
            acknowledgement
                .validate_contract()
                .map_err(|e| decode_error(mutation, Some(&e)))?;
            Ok(ExecutionReply::EditOrder(v1::EditOrderResult {
                outcome: Some(v1::edit_order_result::Outcome::Submitted(Box::new(
                    acknowledgement,
                ))),
                record_problem: None,
                identity_reads: Vec::new(),
                fills: Vec::new(),
                refused_rows: Vec::new(),
            }))
        }
        ExecutionCall::PlaceBatchOrders(r) => {
            let plan = batch_plan(r)?;
            let body =
                super::dispatch::send_kucoin(client, authority, caller, account, &plan, mutation)
                    .await?;
            let rows: Vec<Fields> = serde_json::from_str(data(&body, mutation)?.get())
                .map_err(|e| decode_error(mutation, Some(&e)))?;
            if rows.len() != r.items.len() {
                return Err(decode_error(mutation, None));
            }
            let mut by_client = BTreeMap::new();
            for row in rows {
                if let Some(raw) = row.get("clientOid") {
                    let id = text(raw).map_err(|_| decode_error(mutation, None))?;
                    if by_client.insert(id, row).is_some() {
                        return Err(decode_error(mutation, None));
                    }
                }
            }
            let mut results = Vec::new();
            for item in &r.items {
                let request = item.request.as_ref().expect("validated item");
                let outcome = if let Some(row) = by_client.remove(&request.client_order_id) {
                    let success: bool = serde_json::from_str(
                        field(&row, "success")
                            .map_err(|_| decode_error(mutation, None))?
                            .get(),
                    )
                    .map_err(|e| decode_error(mutation, Some(&e)))?;
                    let result = if success {
                        let ack = v1::OrderAcknowledgement {
                            order: Some(v1::OrderReference {
                                account_scope: r.account_scope.clone(),
                                instrument: request.instrument.clone(),
                                client_order_id: Some(request.client_order_id.clone()),
                                exchange_order_id: Some(string(&row, "orderId", mutation)?),
                            }),
                            venue_status: None,
                            observed_at: Some(producer_timestamp_ms(now)),
                            source_time: None,
                        };
                        v1::PlaceOrderResult {
                            outcome: Some(v1::place_order_result::Outcome::Acknowledged(Box::new(
                                ack,
                            ))),
                            record_problem: None,
                            identity_reads: Vec::new(),
                            fills: Vec::new(),
                            refused_rows: Vec::new(),
                        }
                    } else {
                        v1::PlaceOrderResult {
                            outcome: Some(v1::place_order_result::Outcome::Failure(Box::new(
                                crate::venue::language::terminal_failure(
                                    crate::venue::language::upstream_problem(
                                        &string(&row, "failMsg", mutation)?,
                                        v1::RetryDisposition::Terminal,
                                    ),
                                ),
                            ))),
                            record_problem: None,
                            identity_reads: Vec::new(),
                            fills: Vec::new(),
                            refused_rows: Vec::new(),
                        }
                    };
                    v1::batch_place_item_result::Outcome::Result(result)
                } else {
                    v1::batch_place_item_result::Outcome::TransportRefusal(v1::BatchItemTransportRefusal{problem:Some(crate::venue::language::dependency_problem("native batch row has no client identity; this item's effect cannot be correlated")),phase:v1::TransportFailurePhase::UndecodableResponse as i32})
                };
                results.push(v1::BatchPlaceItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            if !by_client.is_empty() {
                return Err(decode_error(mutation, None));
            }
            Ok(ExecutionReply::PlaceBatchOrders(
                v1::PlaceBatchOrdersResult {
                    outcome: Some(v1::place_batch_orders_result::Outcome::Batch(
                        v1::BatchPlaceSuccess {
                            account_scope: r.account_scope.clone(),
                            item_results: results,
                            native_batch_id: None,
                            observed_at: Some(producer_timestamp_ms(now)),
                        },
                    )),
                },
            ))
        }
        ExecutionCall::PlaceConditionalOrder(r) => {
            let plan = conditional_plan(r)?;
            let body =
                super::dispatch::send_kucoin(client, authority, caller, account, &plan, mutation)
                    .await?;
            let row: Fields = serde_json::from_str(data(&body, mutation)?.get())
                .map_err(|e| decode_error(mutation, Some(&e)))?;
            let ack = v1::ConditionalOrderAcknowledgement {
                venue_assigns_child_client_ids: None,
                parent_client_conditional_id: row
                    .get("clientOid")
                    .map(|id| serde_json::from_str::<Option<String>>(id.get()))
                    .transpose()
                    .map_err(|e| decode_error(mutation, Some(&e)))?
                    .flatten()
                    .filter(|id| !id.is_empty()),
                selector: Some(v1::ConditionalOrderSelector {
                    kind: None,
                    account_scope: r.account_scope.clone(),
                    instrument: r.instrument.clone(),
                    id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                        string(&row, "orderId", mutation)?,
                    )),
                }),
                native_status: None,
                child_orders: Vec::new(),
                observed_at: Some(producer_timestamp_ms(now)),
                source_time: None,
            };
            ack.validate_contract()
                .map_err(|e| decode_error(mutation, Some(&e)))?;
            Ok(ExecutionReply::PlaceConditionalOrder(
                v1::PlaceConditionalOrderResult {
                    outcome: Some(v1::place_conditional_order_result::Outcome::Acknowledged(
                        ack,
                    )),
                    ..Default::default()
                },
            ))
        }
        ExecutionCall::CancelConditionalOrder(r) => {
            let stop = cancel_plan(r, "stop")?;
            let margin = r
                .selector
                .as_ref()
                .and_then(|s| s.account_scope.as_ref())
                .is_some_and(|s| s.wallet == v1::WalletKind::CrossMargin as i32);
            let query = if margin {
                let id = stop
                    .path()
                    .rsplit('/')
                    .next()
                    .ok_or_else(|| decode_error(None, None))?;
                call(
                    "/api/v3/hf/margin/stop-order/orderId",
                    KucoinHttpMethod::Get,
                    vec![parameter("orderId", id)],
                    3,
                    RestWorkClass::Reconciliation,
                )
            } else {
                KucoinRestCall::new(
                    stop.path(),
                    KucoinHttpMethod::Get,
                    v1::MarketType::Spot,
                    stop.parameters().to_vec(),
                    true,
                    KucoinRatePool::Spot,
                    3,
                    RestWorkClass::Reconciliation,
                )
            };
            let plan = match super::dispatch::send_kucoin(
                client, authority, caller, account, &query, None,
            )
            .await
            {
                Ok(body) => {
                    prove_conditional(&body, r, "stop")?;
                    stop
                }
                Err(DispatchFailure::Operation(failure))
                    if matches!(
                        failure.failure.as_ref(),
                        Some(v1::operation_failure::Failure::NotFound(_))
                    ) =>
                {
                    let oco = cancel_plan(r, "oco")?;
                    let query = KucoinRestCall::new(
                        oco.path(),
                        KucoinHttpMethod::Get,
                        v1::MarketType::Spot,
                        oco.parameters().to_vec(),
                        true,
                        KucoinRatePool::Spot,
                        oco.rate_weight(),
                        RestWorkClass::Reconciliation,
                    );
                    let body = super::dispatch::send_kucoin(
                        client, authority, caller, account, &query, None,
                    )
                    .await?;
                    prove_conditional(&body, r, "oco")?;
                    oco
                }
                Err(error) => return Err(error),
            };
            let body =
                super::dispatch::send_kucoin(client, authority, caller, account, &plan, mutation)
                    .await?;
            let row: Fields = serde_json::from_str(data(&body, mutation)?.get())
                .map_err(|e| decode_error(mutation, Some(&e)))?;
            let id = match r.selector.as_ref().and_then(|s| s.id.as_ref()) {
                Some(v1::conditional_order_selector::Id::NativeConditionalId(id)) => id.as_str(),
                _ => return Err(decode_error(mutation, None)),
            };
            let cancelled: Vec<String> = serde_json::from_str(
                field(&row, "cancelledOrderIds")
                    .map_err(|_| decode_error(mutation, None))?
                    .get(),
            )
            .map_err(|e| decode_error(mutation, Some(&e)))?;
            if cancelled.is_empty()
                || (plan.path().contains("stop-order") && !cancelled.iter().any(|v| v == id))
            {
                return Err(decode_error(mutation, None));
            }
            Ok(ExecutionReply::CancelConditionalOrder(
                v1::CancelConditionalOrderResult {
                    outcome: Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(
                        v1::ConditionalOrderAcknowledgement {
                            selector: r.selector.clone(),
                            native_status: None,
                            child_orders: Vec::new(),
                            observed_at: Some(producer_timestamp_ms(now)),
                            source_time: None,
                            ..Default::default()
                        },
                    )),
                },
            ))
        }
        _ => Err(unsupported(
            call_value.operation(),
            "KuCoin has no native batch cancellation, batch edit or conditional edit endpoint",
        )),
    }
}
