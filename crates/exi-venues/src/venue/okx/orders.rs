//! Native order amendments, batches and conditional submissions.
use super::execution::{mapping, order_quantity, require_scope, validate_order_price};
use super::{OkxEndpoint as Endpoint, OkxHttpMethod as Method, OkxRestCall as Plan, OkxRestClient};
use crate::venue::dispatch::{
    decode_error, plan_error, private_failure_problem, producer_timestamp_ms,
};
use crate::venue::language::{
    terminal_failure, upstream_problem, CallScope, DispatchFailure, ExecutionCall as Call,
    ExecutionReply as Reply, MutationDispatch,
};
use crate::{RestAuthority, RestWorkClass};
use exi_contract::{v1, ValidateContract};
use serde_json::{json, Value};
use std::collections::BTreeSet;

fn invalid(detail: &str) -> DispatchFailure {
    plan_error(detail.to_owned(), None)
}
fn required<T>(v: Option<&T>) -> Result<&T, DispatchFailure> {
    v.ok_or_else(|| invalid("missing order request field"))
}
fn object(plan: &Plan) -> Value {
    Value::Object(
        plan.parameters()
            .iter()
            .map(|(k, v)| (k.clone(), v.json()))
            .collect(),
    )
}
fn selector_object(s: &v1::OrderSelector) -> Result<Value, DispatchFailure> {
    let i = required(s.instrument.as_ref())?;
    require_scope(required(s.account_scope.as_ref())?, i).map_err(|e| invalid(&e.to_string()))?;
    let mut v =
        json!({"instId":mapping(i).map_err(|e|invalid(&e.to_string()))?.native_instrument_id});
    match required(s.order_id.as_ref())? {
        v1::order_selector::OrderId::ClientOrderId(id) => v["clOrdId"] = json!(id),
        v1::order_selector::OrderId::ExchangeOrderId(id) => v["ordId"] = json!(id),
    };
    Ok(v)
}
fn plan(
    endpoint: Endpoint,
    market: i32,
    body: Value,
    class: RestWorkClass,
) -> Result<Plan, DispatchFailure> {
    let market = v1::MarketType::try_from(market).map_err(|_| invalid("invalid order market"))?;
    Ok(Plan::new(endpoint, Method::Post, market, Vec::new(), class).with_body(body))
}
fn edit(r: &v1::EditOrderRequest) -> Result<Plan, DispatchFailure> {
    r.validate_contract().map_err(|e| invalid(&e.to_string()))?;
    let s = required(r.order.as_ref())?;
    let i = required(s.instrument.as_ref())?;
    let m = mapping(i).map_err(|e| invalid(&e.to_string()))?;
    let price = required(r.price.as_ref())?;
    validate_order_price(price, &m).map_err(|e| invalid(&e.to_string()))?;
    let size = v1::OrderSize {
        size: Some(v1::order_size::Size::BaseQuantity(
            required(r.quantity.as_ref())?.clone(),
        )),
    };
    let mut body = selector_object(s)?;
    body["newPx"] =
        json!(crate::venue::format_venue_decimal(price).map_err(|e| invalid(&e.to_string()))?);
    body["newSz"] = json!(order_quantity(Some(&size), &m).map_err(|e| invalid(&e.to_string()))?);
    body["cxlOnFail"] = json!(false);
    plan(
        Endpoint::AmendOrder,
        i.market_type,
        body,
        RestWorkClass::RiskIncreasingEntry,
    )
}
fn item_problem(row: &Value) -> Result<Option<v1::OperationFailure>, DispatchFailure> {
    let code = row
        .get("sCode")
        .and_then(Value::as_str)
        .ok_or_else(|| decode_error(None, None))?;
    Ok((code != "0").then(|| {
        terminal_failure(upstream_problem(
            &format!(
                "OKX item {code}: {}",
                row.get("sMsg").and_then(Value::as_str).unwrap_or("")
            ),
            v1::RetryDisposition::Terminal,
        ))
    }))
}
fn ack(
    selector: &v1::OrderSelector,
    row: &Value,
    now: i64,
) -> Result<v1::OrderAcknowledgement, DispatchFailure> {
    let exchange_id = row
        .get("ordId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| decode_error(None, None))?;
    let client_id = row
        .get("clOrdId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    if !matches_selector(selector, row) {
        return Err(decode_error(None, None));
    }
    Ok(v1::OrderAcknowledgement {
        order: Some(v1::OrderReference {
            account_scope: selector.account_scope.clone(),
            instrument: selector.instrument.clone(),
            client_order_id: client_id,
            exchange_order_id: Some(exchange_id.to_owned()),
        }),
        observed_at: Some(producer_timestamp_ms(now)),
        ..Default::default()
    })
}
fn matches_selector(s: &v1::OrderSelector, row: &Value) -> bool {
    match s.order_id.as_ref() {
        Some(v1::order_selector::OrderId::ExchangeOrderId(id)) => {
            row.get("ordId").and_then(Value::as_str) == Some(id)
        }
        Some(v1::order_selector::OrderId::ClientOrderId(id)) => {
            row.get("clOrdId").and_then(Value::as_str) == Some(id)
        }
        None => false,
    }
}
fn transport(
    problem: v1::Problem,
    phase: v1::TransportFailurePhase,
) -> v1::BatchItemTransportRefusal {
    v1::BatchItemTransportRefusal {
        problem: Some(problem),
        phase: phase as i32,
    }
}
async fn batch_send(
    client: &OkxRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    p: &Plan,
    mutation: Option<MutationDispatch>,
) -> Result<Result<Vec<u8>, v1::BatchItemTransportRefusal>, DispatchFailure> {
    let mut phase = None;
    match super::dispatch::send_okx_with_phase(
        client,
        authority,
        caller,
        account,
        p,
        (mutation, Some(&mut phase)),
    )
    .await
    {
        Ok(body) => Ok(Ok(body)),
        Err(e) => match phase {
            Some(phase) => Ok(Err(transport(error_problem(e), phase))),
            None => Err(e),
        },
    }
}

pub(super) fn error_problem(e: DispatchFailure) -> v1::Problem {
    match e {
        DispatchFailure::Ambiguous(p) => p,
        DispatchFailure::Operation(f) | DispatchFailure::RetryableNotApplied { failure: f, .. } => {
            private_failure_problem(*f)
        }
    }
}
fn rows(body: &[u8]) -> Result<(Value, Vec<Value>), DispatchFailure> {
    let v: Value =
        crate::venue::authenticated_from_slice(body).map_err(|e| decode_error(None, Some(&e)))?;
    let rows = v
        .get("data")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| decode_error(None, None))?;
    Ok((v, rows))
}
fn one_row(body: &[u8]) -> Result<Value, DispatchFailure> {
    let (_, mut v) = rows(body)?;
    if v.len() != 1 {
        return Err(decode_error(None, None));
    }
    Ok(v.remove(0))
}
fn take_match(
    rows: &mut Vec<Value>,
    predicate: impl Fn(&Value) -> bool,
) -> Result<Option<Value>, DispatchFailure> {
    let matches = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| predicate(r))
        .map(|(i, _)| i)
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [] => Ok(None),
        [i] => Ok(Some(rows.remove(*i))),
        _ => Err(decode_error(None, None)),
    }
}
fn missing() -> v1::BatchItemTransportRefusal {
    transport(
        crate::venue::language::dependency_problem(
            "OKX batch omitted an exactly correlated item reply",
        ),
        v1::TransportFailurePhase::UndecodableResponse,
    )
}

pub(super) fn validate(call: &Call) -> Result<(), DispatchFailure> {
    match call {
        Call::EditOrder(r) => {
            edit(r)?;
        }
        Call::PlaceBatchOrders(r) => {
            batch_cap(r.items.len())?;
            let mut ids = BTreeSet::new();
            for item in &r.items {
                let r = required(item.request.as_ref())?;
                if !ids.insert(&r.client_order_id) {
                    return Err(invalid("duplicate native batch order identity"));
                }
                super::OkxExecutionCodec::place_order(r).map_err(|e| invalid(&e.to_string()))?;
            }
        }
        Call::CancelBatchOrders(r) => {
            batch_cap(r.items.len())?;
            let mut ids = BTreeSet::new();
            for item in &r.items {
                let p = super::OkxExecutionCodec::cancel_order(required(item.request.as_ref())?)
                    .map_err(|e| invalid(&e.to_string()))?;
                if !ids.insert(object(&p).to_string()) {
                    return Err(invalid("duplicate native batch order selector"));
                }
            }
        }
        Call::EditBatchOrders(r) => {
            batch_cap(r.items.len())?;
            let mut ids = BTreeSet::new();
            for item in &r.items {
                let r = required(item.request.as_ref())?;
                edit(r)?;
                if !ids.insert(selector_object(required(r.order.as_ref())?)?.to_string()) {
                    return Err(invalid("duplicate native batch order selector"));
                }
            }
        }
        Call::PlaceConditionalOrder(r) => {
            conditional_place(r)?;
        }
        Call::EditConditionalOrder(r) => {
            conditional_edit(r)?;
        }
        Call::CancelConditionalOrder(r) => {
            conditional_selector(required(r.selector.as_ref())?)?;
        }
        _ => {}
    }
    Ok(())
}
fn batch_cap(n: usize) -> Result<(), DispatchFailure> {
    if !(1..=20).contains(&n) {
        Err(invalid("OKX native batches require 1–20 items"))
    } else {
        Ok(())
    }
}

pub(super) async fn execute(
    client: &OkxRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &Call,
    mutation: Option<MutationDispatch>,
) -> Result<Option<Reply>, DispatchFailure> {
    match call {
        Call::EditOrder(r) => {
            let body =
                super::dispatch::send_okx(client, authority, caller, account, &edit(r)?, mutation)
                    .await?;
            let now = crate::venue::dispatch::now_ms(mutation)?;
            let row = one_row(&body)?;
            let outcome = if let Some(f) = item_problem(&row)? {
                v1::edit_order_result::Outcome::Failure(Box::new(f))
            } else {
                v1::edit_order_result::Outcome::Submitted(Box::new(ack(
                    required(r.order.as_ref())?,
                    &row,
                    now,
                )?))
            };
            Ok(Some(Reply::EditOrder(v1::EditOrderResult {
                outcome: Some(outcome),
                ..Default::default()
            })))
        }
        Call::PlaceBatchOrders(r) => {
            let plans = r
                .items
                .iter()
                .map(|item| {
                    super::OkxExecutionCodec::place_order(required(item.request.as_ref())?)
                        .map_err(|e| invalid(&e.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let p = plan(
                Endpoint::BatchOrders,
                required(required(r.items.first())?.request.as_ref())?
                    .instrument
                    .as_ref()
                    .ok_or_else(|| invalid("missing instrument"))?
                    .market_type,
                Value::Array(plans.iter().map(object).collect()),
                RestWorkClass::RiskIncreasingEntry,
            )?;
            let acquired = batch_send(client, authority, caller, account, &p, mutation).await?;
            let (root, mut data, failure) = match acquired {
                Ok(body) => {
                    let (root, rows) = rows(&body)?;
                    (root, rows, None)
                }
                Err(e) => (Value::Null, Vec::new(), Some(e)),
            };
            let now = crate::venue::dispatch::now_ms(mutation)?;
            let mut item_results = Vec::new();
            for item in &r.items {
                let request = required(item.request.as_ref())?;
                let result = take_match(&mut data, |v| {
                    v.get("clOrdId").and_then(Value::as_str)
                        == Some(request.client_order_id.as_str())
                })
                .and_then(|row| {
                    row.map(|row| {
                        let result = if let Some(f) = item_problem(&row)? {
                            v1::PlaceOrderResult {
                                outcome: Some(v1::place_order_result::Outcome::Failure(Box::new(
                                    f,
                                ))),
                                ..Default::default()
                            }
                        } else {
                            let source_time =
                                if root.get("inTime").is_some() || root.get("outTime").is_some() {
                                    Some(
                                        super::response::response_source_timestamp(
                                            root.to_string().as_bytes(),
                                        )
                                        .map_err(|e| decode_error(mutation, Some(&e)))?,
                                    )
                                } else {
                                    None
                                };
                            let ack = super::OkxExecutionResponseDecoder::decode_placement_item(
                                request,
                                row.as_object()
                                    .ok_or_else(|| decode_error(mutation, None))?,
                                source_time,
                                now,
                            )
                            .map_err(|e| decode_error(mutation, Some(&e)))?;
                            v1::PlaceOrderResult {
                                outcome: Some(v1::place_order_result::Outcome::Acknowledged(
                                    Box::new(ack),
                                )),
                                ..Default::default()
                            }
                        };
                        Ok(result)
                    })
                    .transpose()
                });
                let outcome = match result {
                    Ok(Some(result)) => v1::batch_place_item_result::Outcome::Result(result),
                    Ok(None) => v1::batch_place_item_result::Outcome::TransportRefusal(
                        failure.clone().unwrap_or_else(missing),
                    ),
                    Err(error) => {
                        v1::batch_place_item_result::Outcome::TransportRefusal(transport(
                            error_problem(error),
                            v1::TransportFailurePhase::UndecodableResponse,
                        ))
                    }
                };
                item_results.push(v1::BatchPlaceItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            Ok(Some(Reply::PlaceBatchOrders(v1::PlaceBatchOrdersResult {
                outcome: Some(v1::place_batch_orders_result::Outcome::Batch(
                    v1::BatchPlaceSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results,
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            })))
        }
        Call::CancelBatchOrders(r) => {
            let plans = r
                .items
                .iter()
                .map(|item| {
                    super::OkxExecutionCodec::cancel_order(required(item.request.as_ref())?)
                        .map_err(|e| invalid(&e.to_string()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let p = plan(
                Endpoint::CancelBatchOrders,
                plans[0].market_type() as i32,
                Value::Array(plans.iter().map(object).collect()),
                RestWorkClass::CancelRiskReduction,
            )?;
            let (mut data, failure) =
                match batch_send(client, authority, caller, account, &p, mutation).await? {
                    Ok(body) => (rows(&body)?.1, None),
                    Err(e) => (Vec::new(), Some(e)),
                };
            let now = crate::venue::dispatch::now_ms(mutation)?;
            let mut item_results = Vec::new();
            for item in &r.items {
                let s = required(required(item.request.as_ref())?.order.as_ref())?;
                let result = take_match(&mut data, |v| matches_selector(s, v)).and_then(|row| {
                    row.map(|row| {
                        let outcome = if let Some(f) = item_problem(&row)? {
                            v1::cancel_order_result::Outcome::Failure(f)
                        } else {
                            v1::cancel_order_result::Outcome::Submitted(Box::new(
                                v1::CancelSubmissionAcknowledgement {
                                    order: Some(s.clone()),
                                    observed_at: Some(producer_timestamp_ms(now)),
                                    ..Default::default()
                                },
                            ))
                        };
                        Ok(v1::CancelOrderResult {
                            outcome: Some(outcome),
                            ..Default::default()
                        })
                    })
                    .transpose()
                });
                let outcome = match result {
                    Ok(Some(result)) => v1::batch_cancel_item_result::Outcome::Result(result),
                    Ok(None) => v1::batch_cancel_item_result::Outcome::TransportRefusal(
                        failure.clone().unwrap_or_else(missing),
                    ),
                    Err(error) => {
                        v1::batch_cancel_item_result::Outcome::TransportRefusal(transport(
                            error_problem(error),
                            v1::TransportFailurePhase::UndecodableResponse,
                        ))
                    }
                };
                item_results.push(v1::BatchCancelItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            Ok(Some(Reply::CancelBatchOrders(
                v1::CancelBatchOrdersResult {
                    outcome: Some(v1::cancel_batch_orders_result::Outcome::Batch(
                        v1::BatchCancelSuccess {
                            account_scope: r.account_scope.clone(),
                            item_results,
                            native_batch_id: None,
                            observed_at: Some(producer_timestamp_ms(now)),
                        },
                    )),
                },
            )))
        }
        Call::EditBatchOrders(r) => {
            let plans = r
                .items
                .iter()
                .map(|item| edit(required(item.request.as_ref())?))
                .collect::<Result<Vec<_>, _>>()?;
            let p = plan(
                Endpoint::AmendBatchOrders,
                plans[0].market_type() as i32,
                Value::Array(
                    plans
                        .iter()
                        .map(|p| p.body().cloned().expect("edit body"))
                        .collect(),
                ),
                RestWorkClass::RiskIncreasingEntry,
            )?;
            let (mut data, failure) =
                match batch_send(client, authority, caller, account, &p, mutation).await? {
                    Ok(body) => (rows(&body)?.1, None),
                    Err(e) => (Vec::new(), Some(e)),
                };
            let now = crate::venue::dispatch::now_ms(mutation)?;
            let mut item_results = Vec::new();
            for item in &r.items {
                let s = required(required(item.request.as_ref())?.order.as_ref())?;
                let result = take_match(&mut data, |v| matches_selector(s, v)).and_then(|row| {
                    row.map(|row| {
                        let outcome = if let Some(f) = item_problem(&row)? {
                            v1::edit_order_result::Outcome::Failure(Box::new(f))
                        } else {
                            v1::edit_order_result::Outcome::Submitted(Box::new(ack(s, &row, now)?))
                        };
                        Ok(v1::EditOrderResult {
                            outcome: Some(outcome),
                            ..Default::default()
                        })
                    })
                    .transpose()
                });
                let outcome = match result {
                    Ok(Some(result)) => v1::batch_edit_item_result::Outcome::Result(result),
                    Ok(None) => v1::batch_edit_item_result::Outcome::TransportRefusal(
                        failure.clone().unwrap_or_else(missing),
                    ),
                    Err(error) => v1::batch_edit_item_result::Outcome::TransportRefusal(transport(
                        error_problem(error),
                        v1::TransportFailurePhase::UndecodableResponse,
                    )),
                };
                item_results.push(v1::BatchEditItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            Ok(Some(Reply::EditBatchOrders(v1::EditBatchOrdersResult {
                outcome: Some(v1::edit_batch_orders_result::Outcome::Batch(
                    v1::BatchEditSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results,
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            })))
        }
        Call::PlaceConditionalOrder(r) => {
            let body = super::dispatch::send_okx(
                client,
                authority,
                caller,
                account,
                &conditional_place(r)?,
                mutation,
            )
            .await?;
            let now = crate::venue::dispatch::now_ms(mutation)?;
            let row = one_row(&body)?;
            if let Some(f) = item_problem(&row)? {
                return Err(DispatchFailure::operation(f));
            }
            let id = row
                .get("algoId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| decode_error(mutation, None))?;
            let selector = v1::ConditionalOrderSelector {
                account_scope: r.account_scope.clone(),
                instrument: r.instrument.clone(),
                id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                    id.to_owned(),
                )),
                ..Default::default()
            };
            if row
                .get("algoClOrdId")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .is_some_and(|id| id != r.client_conditional_id)
            {
                return Err(decode_error(mutation, None));
            }
            Ok(Some(Reply::PlaceConditionalOrder(
                v1::PlaceConditionalOrderResult {
                    outcome: Some(v1::place_conditional_order_result::Outcome::Acknowledged(
                        conditional_ack(&selector, &row, now)?,
                    )),
                    ..Default::default()
                },
            )))
        }
        Call::EditConditionalOrder(r) => {
            let body = super::dispatch::send_okx(
                client,
                authority,
                caller,
                account,
                &native_edit_plan(client, authority, caller, account, r).await?,
                mutation,
            )
            .await?;
            let now = crate::venue::dispatch::now_ms(mutation)?;
            let row = one_row(&body)?;
            if let Some(f) = item_problem(&row)? {
                return Err(DispatchFailure::operation(f));
            }
            Ok(Some(Reply::EditConditionalOrder(
                v1::EditConditionalOrderResult {
                    outcome: Some(v1::edit_conditional_order_result::Outcome::Acknowledged(
                        conditional_ack(required(r.selector.as_ref())?, &row, now)?,
                    )),
                    ..Default::default()
                },
            )))
        }
        Call::CancelConditionalOrder(r) => {
            let s = required(r.selector.as_ref())?;
            let mut selected = s.clone();
            if matches!(
                s.id,
                Some(v1::conditional_order_selector::Id::ClientConditionalId(_))
            ) {
                let row = read_algo(client, authority, caller, account, s).await?;
                selected.id = Some(v1::conditional_order_selector::Id::NativeConditionalId(
                    row.get("algoId")
                        .and_then(Value::as_str)
                        .filter(|v| !v.is_empty())
                        .ok_or_else(|| decode_error(None, None))?
                        .to_owned(),
                ));
            }
            let body = conditional_selector(&selected)?;
            let p = plan(
                Endpoint::CancelAlgos,
                required(s.instrument.as_ref())?.market_type,
                json!([body]),
                RestWorkClass::CancelRiskReduction,
            )?;
            let body =
                super::dispatch::send_okx(client, authority, caller, account, &p, mutation).await?;
            let now = crate::venue::dispatch::now_ms(mutation)?;
            let row = one_row(&body)?;
            if let Some(f) = item_problem(&row)? {
                return Err(DispatchFailure::operation(f));
            }
            Ok(Some(Reply::CancelConditionalOrder(
                v1::CancelConditionalOrderResult {
                    outcome: Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(
                        conditional_ack(&selected, &row, now)?,
                    )),
                },
            )))
        }
        _ => Ok(None),
    }
}
fn conditional_selector(s: &v1::ConditionalOrderSelector) -> Result<Value, DispatchFailure> {
    let i = required(s.instrument.as_ref())?;
    require_scope(required(s.account_scope.as_ref())?, i).map_err(|e| invalid(&e.to_string()))?;
    let mut body =
        json!({"instId":mapping(i).map_err(|e|invalid(&e.to_string()))?.native_instrument_id});
    match required(s.id.as_ref())? {
        v1::conditional_order_selector::Id::NativeConditionalId(id) => body["algoId"] = json!(id),
        v1::conditional_order_selector::Id::ClientConditionalId(id) => {
            body["algoClOrdId"] = json!(id)
        }
    };
    Ok(body)
}
fn conditional_ack(
    s: &v1::ConditionalOrderSelector,
    row: &Value,
    now: i64,
) -> Result<v1::ConditionalOrderAcknowledgement, DispatchFailure> {
    let key = match required(s.id.as_ref())? {
        v1::conditional_order_selector::Id::NativeConditionalId(_) => "algoId",
        v1::conditional_order_selector::Id::ClientConditionalId(_) => "algoClOrdId",
    };
    let expected = match required(s.id.as_ref())? {
        v1::conditional_order_selector::Id::NativeConditionalId(v)
        | v1::conditional_order_selector::Id::ClientConditionalId(v) => v,
    };
    if row.get(key).and_then(Value::as_str) != Some(expected) {
        return Err(decode_error(None, None));
    }
    Ok(v1::ConditionalOrderAcknowledgement {
        selector: Some(s.clone()),
        child_orders: super::response::conditional_child_orders(
            required(s.account_scope.as_ref())?,
            required(s.instrument.as_ref())?,
            row.as_object().ok_or_else(|| decode_error(None, None))?,
        )
        .map_err(|e| decode_error(None, Some(&e)))?,
        observed_at: Some(producer_timestamp_ms(now)),
        ..Default::default()
    })
}
fn reference(reference: i32) -> Result<&'static str, DispatchFailure> {
    match v1::TriggerReference::try_from(reference).ok() {
        Some(v1::TriggerReference::Last) => Ok("last"),
        Some(v1::TriggerReference::Mark) => Ok("mark"),
        Some(v1::TriggerReference::Index) => Ok("index"),
        _ => Err(invalid("invalid trigger reference")),
    }
}
fn conditional_place(r: &v1::PlaceConditionalOrderRequest) -> Result<Plan, DispatchFailure> {
    let spec = required(r.specification.as_ref())?;
    let (legs, linked) = match required(spec.form.as_ref())? {
        v1::conditional_order_specification::Form::Linked(group) => {
            if group.kind != v1::LinkedOrderKind::Oco as i32 {
                return Err(unsupported(
                    v1::ExecutionOperation::PlaceConditionalOrder,
                    "OKX does not offer native OTO/OTOCO in the admitted algo lane",
                ));
            }
            (&group.legs, true)
        }
        _ => (&spec.triggered_legs, false),
    };
    if legs.len() != if linked { 2 } else { 1 } {
        return Err(invalid(
            "conditional submission has an incompatible number of legs",
        ));
    }
    let mut body: Option<Value> = None;
    let mut settings: Option<Value> = None;
    let mut keys = BTreeSet::new();
    for leg in legs {
        let order = required(leg.order.as_ref())?;
        if (!linked && leg.trigger.is_some()) || order.read_back {
            return Err(unsupported(v1::ExecutionOperation::PlaceConditionalOrder,"OKX cannot submit nested triggers or read an ordinary child before the algo triggers"));
        }
        let ordinary =
            super::OkxExecutionCodec::place_order(order).map_err(|e| invalid(&e.to_string()))?;
        let mut common = object(&ordinary);
        // Leg IDs remain local correlation; order-algo accepts the parent ID only.
        for key in ["clOrdId", "px", "ordType"] {
            common.as_object_mut().expect("order object").remove(key);
        }
        // Only a Spot market leg states `tgtCcy`, and the algo body carries one
        // unit for both legs. It belongs to that leg, not to the settings the
        // legs share.
        let tgt_ccy = common
            .as_object_mut()
            .expect("order object")
            .remove("tgtCcy");
        if let Some(current) = &settings {
            let current = current.as_object().expect("order object");
            let common = common.as_object().expect("order object");
            let keys: BTreeSet<&str> = current
                .keys()
                .map(String::as_str)
                .chain(common.keys().map(String::as_str))
                .collect();
            for key in keys {
                if current.get(key) != common.get(key) {
                    return Err(unsupported(
                        v1::ExecutionOperation::PlaceConditionalOrder,
                        "OKX OCO legs must share side, size, margin and position settings",
                    ));
                }
            }
        } else {
            settings = Some(common.clone());
            body = Some(common);
        }
        let body = body.as_mut().expect("first leg creates body");
        if let Some(tgt_ccy) = tgt_ccy {
            body["tgtCcy"] = tgt_ccy;
        }
        let ord_px = if order.order_type == v1::OrderType::Market as i32 {
            "-1".to_owned()
        } else if order.order_type == v1::OrderType::Limit as i32
            && order.execution_constraint == Some(v1::OrderExecutionConstraint::Gtc as i32)
        {
            crate::venue::format_venue_decimal(required(order.price.as_ref())?)
                .map_err(|e| invalid(&e.to_string()))?
        } else {
            return Err(unsupported(
                v1::ExecutionOperation::PlaceConditionalOrder,
                "OKX algos support market or GTC limit children",
            ));
        };
        let price_trigger = if linked {
            match required(leg.trigger.as_ref())? {
                v1::conditional_order_leg::Trigger::PriceTrigger(p) => Some(p),
                _ => {
                    return Err(unsupported(
                        v1::ExecutionOperation::PlaceConditionalOrder,
                        "OKX OCO requires two price triggers",
                    ))
                }
            }
        } else {
            match required(spec.form.as_ref())? {
                v1::conditional_order_specification::Form::PriceTrigger(p) => Some(p),
                _ => None,
            }
        };
        if let Some(trigger) = price_trigger {
            let above = trigger.comparator == v1::TriggerComparator::AtOrAbove as i32;
            let sell = order.side == v1::OrderSide::Sell as i32;
            let key = if above == sell { "tp" } else { "sl" };
            if !keys.insert(key) {
                return Err(unsupported(
                    v1::ExecutionOperation::PlaceConditionalOrder,
                    "OKX OCO requires one take-profit and one stop-loss leg",
                ));
            }
            validate_order_price(
                required(trigger.price.as_ref())?,
                mapping(required(r.instrument.as_ref())?)
                    .map_err(|e| invalid(&e.to_string()))?
                    .as_ref(),
            )
            .map_err(|e| invalid(&e.to_string()))?;
            body["ordType"] = json!(if linked { "oco" } else { "conditional" });
            body[format!("{key}TriggerPx")] = json!(crate::venue::format_venue_decimal(required(
                trigger.price.as_ref()
            )?)
            .map_err(|e| invalid(&e.to_string()))?);
            body[format!("{key}TriggerPxType")] = json!(reference(trigger.reference)?);
            body[format!("{key}OrdPx")] = json!(ord_px);
        } else if let v1::conditional_order_specification::Form::TrailingTrigger(trigger) =
            required(spec.form.as_ref())?
        {
            if trigger.reference != v1::TriggerReference::Last as i32
                || order.order_type != v1::OrderType::Market as i32
            {
                return Err(unsupported(
                    v1::ExecutionOperation::PlaceConditionalOrder,
                    "OKX trailing algos use last price and market execution",
                ));
            }
            body["ordType"] = json!("move_order_stop");
            match required(trigger.offset.as_ref())? {
                v1::trailing_trigger::Offset::AbsoluteDistance(v) => {
                    body["callbackSpread"] = json!(crate::venue::format_venue_decimal(v)
                        .map_err(|e| invalid(&e.to_string()))?)
                }
                v1::trailing_trigger::Offset::Fraction(v) => {
                    body["callbackRatio"] = json!(crate::venue::format_venue_decimal(v)
                        .map_err(|e| invalid(&e.to_string()))?)
                }
            };
            if let Some(v) = &trigger.activation_price {
                body["activePx"] =
                    json!(crate::venue::format_venue_decimal(v)
                        .map_err(|e| invalid(&e.to_string()))?);
            }
        }
    }
    let mut body = body.ok_or_else(|| invalid("missing conditional order body"))?;
    body["algoClOrdId"] = json!(r.client_conditional_id);
    plan(
        Endpoint::OrderAlgo,
        required(r.instrument.as_ref())?.market_type,
        body,
        RestWorkClass::RiskIncreasingEntry,
    )
}
fn unsupported(operation: v1::ExecutionOperation, detail: &str) -> DispatchFailure {
    DispatchFailure::operation(crate::venue::language::unsupported_failure(
        operation, detail,
    ))
}
fn conditional_edit(r: &v1::EditConditionalOrderRequest) -> Result<Plan, DispatchFailure> {
    let s = required(r.selector.as_ref())?;
    let i = required(s.instrument.as_ref())?;
    let e = required(r.edit.as_ref())?;
    if e.trailing_trigger.is_some() {
        return Err(unsupported(
            v1::ExecutionOperation::EditConditionalOrder,
            "OKX does not amend trailing algos",
        ));
    }
    let m = mapping(i).map_err(|e| invalid(&e.to_string()))?;
    let mut body = conditional_selector(s)?;
    body["cxlOnFail"] = json!(false);
    if let Some(size) = &e.size {
        body["newSz"] = json!(order_quantity(Some(size), &m).map_err(|e| invalid(&e.to_string()))?);
    }
    for price in [
        e.price.as_ref(),
        e.price_trigger.as_ref().and_then(|p| p.price.as_ref()),
    ]
    .into_iter()
    .flatten()
    {
        validate_order_price(price, &m).map_err(|e| invalid(&e.to_string()))?;
    }
    plan(
        Endpoint::AmendAlgos,
        i.market_type,
        body,
        RestWorkClass::RiskIncreasingEntry,
    )
}
async fn native_edit_plan(
    client: &OkxRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    r: &v1::EditConditionalOrderRequest,
) -> Result<Plan, DispatchFailure> {
    let mut p = conditional_edit(r)?;
    let s = required(r.selector.as_ref())?;
    let row = read_algo(client, authority, caller, account, s).await?;
    let native = row
        .get("ordType")
        .and_then(Value::as_str)
        .ok_or_else(|| decode_error(None, None))?;
    if !matches!(native, "conditional" | "oco" | "trigger") {
        return Err(unsupported(
            v1::ExecutionOperation::EditConditionalOrder,
            "OKX amends only stop and trigger algos",
        ));
    }
    let e = required(r.edit.as_ref())?;
    let mut body = p
        .body()
        .cloned()
        .ok_or_else(|| invalid("missing amend body"))?;
    if e.price.is_some() || e.price_trigger.is_some() {
        let key = if native == "trigger" {
            ""
        } else {
            let tp = row
                .get("tpTriggerPx")
                .and_then(Value::as_str)
                .is_some_and(|v| !v.is_empty() && v != "0");
            let sl = row
                .get("slTriggerPx")
                .and_then(Value::as_str)
                .is_some_and(|v| !v.is_empty() && v != "0");
            match (tp, sl) {
                (true, false) => "Tp",
                (false, true) => "Sl",
                _ => {
                    return Err(unsupported(
                        v1::ExecutionOperation::EditConditionalOrder,
                        "an OCO price/trigger edit does not select its native leg",
                    ))
                }
            }
        };
        if let Some(trigger) = &e.price_trigger {
            if native != "trigger" {
                let sell = row.get("side").and_then(Value::as_str) == Some("sell");
                let above = trigger.comparator == v1::TriggerComparator::AtOrAbove as i32;
                if (above == sell) != (key == "Tp") {
                    return Err(unsupported(
                        v1::ExecutionOperation::EditConditionalOrder,
                        "amendment would change the native TPSL leg",
                    ));
                }
            }
            if native == "trigger" {
                return Err(unsupported(
                    v1::ExecutionOperation::EditConditionalOrder,
                    "OKX trigger algos do not state a comparator that EXI can preserve",
                ));
            }
            body[format!("new{key}TriggerPx")] = json!(crate::venue::format_venue_decimal(
                required(trigger.price.as_ref())?
            )
            .map_err(|e| invalid(&e.to_string()))?);
            body[format!("new{key}TriggerPxType")] = json!(reference(trigger.reference)?);
        }
        let field = if key.is_empty() {
            "newOrdPx".to_owned()
        } else {
            format!("new{key}OrdPx")
        };
        let old_field = if key == "Tp" {
            "tpOrdPx"
        } else if key == "Sl" {
            "slOrdPx"
        } else {
            "ordPx"
        };
        let value = if let Some(price) = &e.price {
            crate::venue::format_venue_decimal(price).map_err(|e| invalid(&e.to_string()))?
        } else {
            row.get(old_field)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| decode_error(None, None))?
                .to_owned()
        };
        body[field] = json!(value);
    }
    p = p.with_body(body);
    Ok(p)
}

async fn read_algo(
    client: &OkxRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    s: &v1::ConditionalOrderSelector,
) -> Result<Value, DispatchFailure> {
    let details = conditional_selector(s)?;
    let params = details
        .as_object()
        .ok_or_else(|| invalid("missing algo selector"))?
        .iter()
        .filter(|(k, _)| k.as_str() != "instId")
        .map(|(k, v)| {
            v.as_str()
                .map(|v| (k.clone(), super::OkxParameterValue::Text(v.to_owned())))
                .ok_or_else(|| invalid("invalid algo selector"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let read = Plan::new(
        Endpoint::OrderAlgo,
        Method::Get,
        v1::MarketType::try_from(required(s.instrument.as_ref())?.market_type)
            .map_err(|_| invalid("invalid algo market"))?,
        params,
        RestWorkClass::Reconciliation,
    );
    let row = one_row(
        &super::dispatch::send_okx(client, authority, caller, account, &read, None).await?,
    )?;
    conditional_ack(s, &row, crate::venue::dispatch::now_ms(None)?)?;
    if row.get("instId").and_then(Value::as_str) != details.get("instId").and_then(Value::as_str) {
        return Err(decode_error(None, None));
    }
    Ok(row)
}
