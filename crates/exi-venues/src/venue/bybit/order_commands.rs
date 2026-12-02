//! Native amend, batch and price-trigger commands on the existing account lanes.
use super::execution::{
    base_quantity, category, push_order_selector, require_compatible_scope, required_instrument,
    required_scope, text,
};
use super::response::{object, required_array, result_object, stringish, success_document};
use super::{
    BybitEndpoint as Endpoint, BybitExecutionCodec as Codec, BybitExecutionCodecError as Error,
    BybitHttpMethod as Method, BybitParameterValue as Parameter, BybitRestCall, BybitRestClient,
    BybitScheduledRestClient,
};
use crate::venue::dispatch::{
    decode_error, order_state_is_terminal, producer_timestamp_ms, read_failure,
};
use crate::venue::format_venue_decimal;
use crate::venue::language::{
    conditional_order_selector, unsupported_failure, upstream_problem, CallScope, DispatchFailure,
    ExecutionCall, ExecutionReply, MutationDispatch,
};
use crate::{RestAuthority, RestWorkClass};
use exi_contract::{v1, ValidateContract};
use serde_json::{Map, Value};

pub fn handles(call: &ExecutionCall) -> bool {
    matches!(
        call,
        ExecutionCall::EditOrder(_)
            | ExecutionCall::PlaceBatchOrders(_)
            | ExecutionCall::CancelBatchOrders(_)
            | ExecutionCall::EditBatchOrders(_)
            | ExecutionCall::PlaceConditionalOrder(_)
            | ExecutionCall::EditConditionalOrder(_)
            | ExecutionCall::CancelConditionalOrder(_)
    )
}
pub fn validate(call: &ExecutionCall) -> Result<(), v1::Problem> {
    plan(call)
        .map(drop)
        .map_err(|e| super::dispatch::codec_problem(&e))
}
fn missing(name: &'static str) -> Error {
    Error::MissingField(name)
}
fn unsupported(detail: &'static str) -> Error {
    Error::Unsupported(detail)
}
fn edit(request: &v1::EditOrderRequest) -> Result<BybitRestCall, Error> {
    let selector = request.order.as_ref().ok_or_else(|| missing("order"))?;
    let scope = required_scope(selector.account_scope.as_ref())?;
    let i = required_instrument(selector.instrument.as_ref())?;
    let market = require_compatible_scope(scope, i)?;
    let mut params = vec![
        text("category", category(market)),
        text("symbol", &i.venue_symbol),
        text(
            "price",
            &format_venue_decimal(request.price.as_ref().ok_or_else(|| missing("price"))?)?,
        ),
        text(
            "qty",
            &format_venue_decimal(
                request
                    .quantity
                    .as_ref()
                    .ok_or_else(|| missing("quantity"))?,
            )?,
        ),
    ];
    push_order_selector(&mut params, selector)?;
    Ok(BybitRestCall::new(
        Endpoint::OrderAmend,
        Method::Post,
        market,
        params,
        RestWorkClass::RiskIncreasingEntry,
    ))
}
fn trigger(
    params: &mut Vec<(String, Parameter)>,
    t: &v1::PriceTrigger,
    market: v1::MarketType,
) -> Result<(), Error> {
    if market == v1::MarketType::Spot {
        return Err(unsupported("Bybit spot triggers do not state a caller-selected comparator; the exact price-trigger form requires linear futures"));
    }
    params.push(text(
        "triggerPrice",
        &format_venue_decimal(t.price.as_ref().ok_or_else(|| missing("trigger.price"))?)?,
    ));
    params.push(text(
        "triggerBy",
        match v1::TriggerReference::try_from(t.reference)
            .map_err(|_| unsupported("trigger reference"))?
        {
            v1::TriggerReference::Last => "LastPrice",
            v1::TriggerReference::Mark => "MarkPrice",
            v1::TriggerReference::Index => "IndexPrice",
            _ => return Err(unsupported("trigger reference")),
        },
    ));
    params.push((
        "triggerDirection".into(),
        Parameter::Unsigned(
            match v1::TriggerComparator::try_from(t.comparator)
                .map_err(|_| unsupported("trigger comparator"))?
            {
                v1::TriggerComparator::AtOrAbove => 1,
                v1::TriggerComparator::AtOrBelow => 2,
                _ => return Err(unsupported("trigger comparator")),
            },
        ),
    ));
    Ok(())
}
fn conditional_selector(
    s: &v1::ConditionalOrderSelector,
) -> Result<(v1::MarketType, Vec<(String, Parameter)>), Error> {
    let scope = required_scope(s.account_scope.as_ref())?;
    let i = required_instrument(s.instrument.as_ref())?;
    let market = require_compatible_scope(scope, i)?;
    let mut p = vec![
        text("category", category(market)),
        text("symbol", &i.venue_symbol),
    ];
    p.push(
        match s.id.as_ref().ok_or_else(|| missing("conditional ID"))? {
            v1::conditional_order_selector::Id::NativeConditionalId(id) => text("orderId", id),
            v1::conditional_order_selector::Id::ClientConditionalId(id) => text("orderLinkId", id),
        },
    );
    if market == v1::MarketType::Spot {
        p.push(text("orderFilter", "StopOrder"));
    }
    Ok((market, p))
}
fn plan(call: &ExecutionCall) -> Result<BybitRestCall, Error> {
    match call {
        ExecutionCall::EditOrder(r) => edit(r),
        ExecutionCall::PlaceBatchOrders(r) => batch(
            r.items
                .iter()
                .map(|item| {
                    Codec::place_order(
                        item.request
                            .as_ref()
                            .ok_or_else(|| missing("batch.request"))?,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?,
            Endpoint::OrderCreateBatch,
            RestWorkClass::RiskIncreasingEntry,
        ),
        ExecutionCall::CancelBatchOrders(r) => batch(
            r.items
                .iter()
                .map(|item| {
                    Codec::cancel_order(
                        item.request
                            .as_ref()
                            .ok_or_else(|| missing("batch.request"))?,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?,
            Endpoint::OrderCancelBatch,
            RestWorkClass::CancelRiskReduction,
        ),
        ExecutionCall::EditBatchOrders(r) => batch(
            r.items
                .iter()
                .map(|item| {
                    edit(
                        item.request
                            .as_ref()
                            .ok_or_else(|| missing("batch.request"))?,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?,
            Endpoint::OrderAmendBatch,
            RestWorkClass::RiskIncreasingEntry,
        ),
        ExecutionCall::PlaceConditionalOrder(r) => {
            let spec = r
                .specification
                .as_ref()
                .ok_or_else(|| missing("specification"))?;
            let Some(v1::conditional_order_specification::Form::PriceTrigger(t)) =
                spec.form.as_ref()
            else {
                return Err(unsupported("Bybit position-sized trading-stop and linked forms cannot preserve this fixed-leg conditional specification"));
            };
            if spec.triggered_legs.len() != 1 {
                return Err(unsupported(
                    "Bybit native price trigger carries exactly one order",
                ));
            }
            let leg = &spec.triggered_legs[0];
            if leg.trigger.is_some() {
                return Err(unsupported("nested trigger"));
            }
            let mut order = leg
                .order
                .clone()
                .ok_or_else(|| missing("conditional leg"))?;
            if order.client_order_id != r.client_conditional_id {
                return Err(unsupported(
                    "Bybit conditional ID must equal its native orderLinkId",
                ));
            }
            order.mutation = r.mutation.clone();
            let mut plan = Codec::place_order(&order)?;
            let mut params = plan.parameters().to_vec();
            trigger(&mut params, t, plan.market_type())?;
            plan = BybitRestCall::new(
                Endpoint::OrderCreate,
                Method::Post,
                plan.market_type(),
                params,
                plan.work_class(),
            );
            Ok(plan)
        }
        ExecutionCall::EditConditionalOrder(r) => {
            let selector = r.selector.as_ref().ok_or_else(|| missing("selector"))?;
            let (market, mut p) = conditional_selector(selector)?;
            let e = r.edit.as_ref().ok_or_else(|| missing("edit"))?;
            if e.trailing_trigger.is_some() {
                return Err(unsupported(
                    "Bybit position-sized trailing stops have no compatible fixed-leg edit",
                ));
            }
            if let Some(t) = &e.price_trigger {
                trigger(&mut p, t, market)?;
                p.retain(|(name, _)| name != "triggerDirection");
            }
            if let Some(price) = &e.price {
                p.push(text("price", &format_venue_decimal(price)?));
            }
            if let Some(size) = &e.size {
                p.push(text("qty", &base_quantity(Some(size))?));
            }
            Ok(BybitRestCall::new(
                Endpoint::OrderAmend,
                Method::Post,
                market,
                p,
                RestWorkClass::RiskIncreasingEntry,
            ))
        }
        ExecutionCall::CancelConditionalOrder(r) => {
            let (market, p) =
                conditional_selector(r.selector.as_ref().ok_or_else(|| missing("selector"))?)?;
            Ok(BybitRestCall::new(
                Endpoint::OrderCancel,
                Method::Post,
                market,
                p,
                RestWorkClass::CancelRiskReduction,
            ))
        }
        _ => Err(unsupported("not an admitted order command")),
    }
}
fn batch(
    plans: Vec<BybitRestCall>,
    endpoint: Endpoint,
    class: RestWorkClass,
) -> Result<BybitRestCall, Error> {
    let first = plans.first().ok_or_else(|| missing("batch.items"))?;
    let market = first.market_type();
    let cap = if market == v1::MarketType::Spot {
        10
    } else {
        20
    };
    if plans.len() > cap || plans.iter().any(|p| p.market_type() != market) {
        return Err(unsupported(
            "Bybit batch must use one category, at most 10 spot or 20 linear items",
        ));
    }
    let rows = plans
        .into_iter()
        .map(|p| {
            p.parameters()
                .iter()
                .filter(|(k, _)| k != "category")
                .cloned()
                .collect()
        })
        .collect();
    Ok(BybitRestCall::new(
        endpoint,
        Method::Post,
        market,
        vec![
            text("category", category(market)),
            ("request".into(), Parameter::Objects(rows)),
        ],
        class,
    ))
}
fn acknowledgement(
    selector: &v1::OrderSelector,
    result: &Map<String, Value>,
    now: i64,
) -> Result<v1::OrderAcknowledgement, super::BybitResponseDecodeError> {
    let id = stringish(result, "orderId")?;
    let client = stringish(result, "orderLinkId")?;
    match selector.order_id.as_ref() {
        Some(v1::order_selector::OrderId::ExchangeOrderId(expected)) if expected != &id => {
            return Err(super::BybitResponseDecodeError::Missing("matching orderId"))
        }
        Some(v1::order_selector::OrderId::ClientOrderId(expected)) if expected != &client => {
            return Err(super::BybitResponseDecodeError::Missing(
                "matching orderLinkId",
            ))
        }
        _ => {}
    }
    let a = v1::OrderAcknowledgement {
        order: Some(v1::OrderReference {
            account_scope: selector.account_scope.clone(),
            instrument: selector.instrument.clone(),
            client_order_id: (!client.is_empty()).then_some(client),
            exchange_order_id: Some(id),
        }),
        observed_at: Some(producer_timestamp_ms(now)),
        ..Default::default()
    };
    a.validate_contract()?;
    Ok(a)
}
#[allow(clippy::too_many_arguments)]
pub async fn execute(
    client: &BybitRestClient,
    authority: &RestAuthority,
    scheduled: &BybitScheduledRestClient,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
    mutation: Option<MutationDispatch>,
    now: i64,
) -> Result<ExecutionReply, DispatchFailure> {
    let plan =
        plan(call).map_err(|e| super::dispatch::codec_failure(e, call.operation(), mutation))?;
    if let ExecutionCall::EditConditionalOrder(request) = call {
        if let Some(trigger) = request.edit.as_ref().and_then(|e| e.price_trigger.as_ref()) {
            let selector = request
                .selector
                .as_ref()
                .ok_or_else(|| decode_error(None, None))?;
            let (market, parameters) = conditional_selector(selector)
                .map_err(|e| super::dispatch::codec_failure(e, call.operation(), None))?;
            let read = super::execution::read_call(Endpoint::OrderRealtime, market, parameters);
            let raw = scheduled
                .request(account, &read)
                .await
                .map_err(|e| super::dispatch::bybit_error(e, None))?;
            let document = success_document(&raw.body).map_err(|e| decode_error(None, Some(&e)))?;
            let rows = required_array(
                result_object(&document).map_err(|e| decode_error(None, Some(&e)))?,
                "list",
            )
            .map_err(|e| decode_error(None, Some(&e)))?;
            if rows.len() != 1 {
                return Err(DispatchFailure::operation(
                    crate::venue::language::not_found_failure(
                        "Bybit returned no unique conditional record for this selector",
                    ),
                ));
            }
            let row = object(&rows[0], "conditional identity")
                .map_err(|e| decode_error(None, Some(&e)))?;
            acknowledgement(&conditional_order_selector(selector), row, now)
                .map_err(|e| decode_error(None, Some(&e)))?;
            let direction = super::response::i64_stringish(row, "triggerDirection")
                .map_err(|e| decode_error(None, Some(&e)))?;
            let expected = if trigger.comparator == v1::TriggerComparator::AtOrAbove as i32 {
                1
            } else {
                2
            };
            if direction != expected {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "Bybit amend cannot change the native conditional comparator",
                )));
            }
        }
    }
    let response = scheduled.request(account, &plan).await;
    let now = crate::clock::epoch_ms_now().map_err(|e| decode_error(mutation, Some(&e)))?;
    if matches!(
        call,
        ExecutionCall::PlaceBatchOrders(_)
            | ExecutionCall::EditBatchOrders(_)
            | ExecutionCall::CancelBatchOrders(_)
    ) {
        return execute_batch(
            client, authority, caller, account, call, response, mutation, now,
        )
        .await;
    }
    let body = response
        .map_err(|e| super::dispatch::bybit_error(e, mutation))?
        .body;
    let doc = success_document(&body).map_err(|e| decode_error(mutation, Some(&e)))?;
    let result = result_object(&doc).map_err(|e| decode_error(mutation, Some(&e)))?;
    match call {
        ExecutionCall::EditOrder(r) => {
            let selector = r
                .order
                .as_ref()
                .ok_or_else(|| decode_error(mutation, None))?;
            let a = acknowledgement(selector, result, now)
                .map_err(|e| decode_error(mutation, Some(&e)))?;
            let reply = v1::EditOrderResult {
                outcome: Some(v1::edit_order_result::Outcome::Submitted(Box::new(a))),
                ..Default::default()
            };
            Ok(ExecutionReply::EditOrder(reply))
        }
        _ => {
            let selector = match call {
                ExecutionCall::PlaceConditionalOrder(r) => v1::ConditionalOrderSelector {
                    kind: None,
                    account_scope: r.account_scope.clone(),
                    instrument: r.instrument.clone(),
                    id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                        stringish(result, "orderId")
                            .map_err(|e| decode_error(mutation, Some(&e)))?,
                    )),
                },
                ExecutionCall::EditConditionalOrder(r) => r
                    .selector
                    .clone()
                    .ok_or_else(|| decode_error(mutation, None))?,
                ExecutionCall::CancelConditionalOrder(r) => r
                    .selector
                    .clone()
                    .ok_or_else(|| decode_error(mutation, None))?,
                _ => return Err(decode_error(mutation, None)),
            };
            let selected = conditional_order_selector(&selector);
            let order_ack = acknowledgement(&selected, result, now)
                .map_err(|e| decode_error(mutation, Some(&e)))?;
            let a = v1::ConditionalOrderAcknowledgement {
                parent_client_conditional_id: order_ack
                    .order
                    .and_then(|order| order.client_order_id),
                selector: Some(selector),
                observed_at: Some(producer_timestamp_ms(now)),
                ..Default::default()
            };
            if let ExecutionCall::PlaceConditionalOrder(r) = call {
                if stringish(result, "orderLinkId").map_err(|e| decode_error(mutation, Some(&e)))?
                    != r.client_conditional_id
                {
                    return Err(decode_error(mutation, None));
                }
            }
            Ok(match call {
                ExecutionCall::PlaceConditionalOrder(_) => {
                    ExecutionReply::PlaceConditionalOrder(v1::PlaceConditionalOrderResult {
                        outcome: Some(v1::place_conditional_order_result::Outcome::Acknowledged(a)),
                        ..Default::default()
                    })
                }
                ExecutionCall::EditConditionalOrder(_) => {
                    ExecutionReply::EditConditionalOrder(v1::EditConditionalOrderResult {
                        outcome: Some(v1::edit_conditional_order_result::Outcome::Acknowledged(a)),
                        ..Default::default()
                    })
                }
                _ => ExecutionReply::CancelConditionalOrder(v1::CancelConditionalOrderResult {
                    outcome: Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(
                        a,
                    )),
                }),
            })
        }
    }
}
struct BatchReply {
    rows: Vec<Value>,
    statuses: Vec<Value>,
}
fn batch_reply(body: &[u8], count: usize) -> Result<BatchReply, super::BybitResponseDecodeError> {
    let doc = success_document(body)?;
    let rows = required_array(result_object(&doc)?, "list")?.to_vec();
    let statuses = required_array(
        object(
            doc.get("retExtInfo")
                .ok_or(super::BybitResponseDecodeError::Missing("retExtInfo"))?,
            "retExtInfo",
        )?,
        "list",
    )?
    .to_vec();
    if rows.len() != count || statuses.len() != count {
        return Err(super::BybitResponseDecodeError::Missing(
            "one native outcome per batch item",
        ));
    }
    Ok(BatchReply { rows, statuses })
}
fn leg_failure(
    status: &Value,
    operation: v1::ExecutionOperation,
) -> Result<Option<v1::OperationFailure>, super::BybitResponseDecodeError> {
    let row = object(status, "batch status")?;
    let code = super::response::i64_stringish(row, "code")?;
    if code == 0 {
        return Ok(None);
    }
    let message = stringish(row, "msg")?;
    let context = super::BybitApiFailure::classify(200, Some(code), &message);
    let failure = super::BybitScheduledRestError::Client(super::BybitRestClientError::Api(
        Box::new(super::BybitApiErrorContext {
            failure: context,
            rate_limit: super::BybitRateLimitObservation::default(),
        }),
    ));
    let mut f = read_failure(super::dispatch::bybit_error(failure, None));
    if let Some(v1::operation_failure::Failure::Unsupported(u)) = f.failure.as_mut() {
        u.operation = operation as i32;
    }
    Ok(Some(f))
}
#[allow(clippy::too_many_arguments)]
async fn execute_batch(
    client: &BybitRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
    response: Result<super::BybitRawResponse, super::BybitScheduledRestError>,
    mutation: Option<MutationDispatch>,
    now: i64,
) -> Result<ExecutionReply, DispatchFailure> {
    let count = match call {
        ExecutionCall::PlaceBatchOrders(r) => r.items.len(),
        ExecutionCall::CancelBatchOrders(r) => r.items.len(),
        ExecutionCall::EditBatchOrders(r) => r.items.len(),
        _ => return Err(decode_error(mutation, None)),
    };
    let parsed = match response {
        Ok(raw) => match batch_reply(&raw.body, count) {
            Ok(parsed) => parsed,
            Err(_) => {
                return transport_batch(call, v1::TransportFailurePhase::UndecodableResponse, now)
            }
        },
        Err(super::BybitScheduledRestError::Client(super::BybitRestClientError::Transport {
            phase,
            ..
        })) => return transport_batch(call, phase.fact_phase(), now),
        Err(super::BybitScheduledRestError::Client(
            super::BybitRestClientError::InvalidResponse
            | super::BybitRestClientError::ResponseTooLarge,
        )) => return transport_batch(call, v1::TransportFailurePhase::UndecodableResponse, now),
        Err(e) => return Err(super::dispatch::bybit_error(e, mutation)),
    };
    match call {
        ExecutionCall::PlaceBatchOrders(r) => {
            let mut results = Vec::new();
            for (n, item) in r.items.iter().enumerate() {
                let decoded = (|| -> Result<v1::BatchPlaceItemResult, DispatchFailure> {
                    let order = item
                        .request
                        .as_ref()
                        .ok_or_else(|| decode_error(mutation, None))?;
                    let failure =
                        leg_failure(&parsed.statuses[n], v1::ExecutionOperation::PlaceOrder)
                            .map_err(|e| decode_error(mutation, Some(&e)))?;
                    let outcome = if let Some(f) = failure {
                        v1::place_order_result::Outcome::Failure(Box::new(f))
                    } else {
                        let row = object(&parsed.rows[n], "batch placement")
                            .map_err(|e| decode_error(mutation, Some(&e)))?;
                        check_batch_symbol(row, order.instrument.as_ref())?;
                        let id = stringish(row, "orderId")
                            .map_err(|e| decode_error(mutation, Some(&e)))?;
                        let link = stringish(row, "orderLinkId")
                            .map_err(|e| decode_error(mutation, Some(&e)))?;
                        if link != order.client_order_id {
                            return Err(decode_error(mutation, None));
                        }
                        let a = crate::venue::language::placement_acknowledgement(
                            order, link, id, None, None, now,
                        )
                        .map_err(|e| decode_error(mutation, Some(&e)))?;
                        v1::place_order_result::Outcome::Acknowledged(Box::new(a))
                    };
                    Ok(v1::BatchPlaceItemResult {
                        client_item_id: item.client_item_id.clone(),
                        outcome: Some(v1::batch_place_item_result::Outcome::Result(
                            v1::PlaceOrderResult {
                                outcome: Some(outcome),
                                ..Default::default()
                            },
                        )),
                    })
                })();
                results.push(decoded.unwrap_or_else(|_| v1::BatchPlaceItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(v1::batch_place_item_result::Outcome::TransportRefusal(
                        batch_transport_refusal(v1::TransportFailurePhase::UndecodableResponse),
                    )),
                }));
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
        ExecutionCall::EditBatchOrders(r) => {
            let mut results = Vec::new();
            for (n, item) in r.items.iter().enumerate() {
                let decoded = (|| -> Result<v1::BatchEditItemResult, DispatchFailure> {
                    let order = item
                        .request
                        .as_ref()
                        .ok_or_else(|| decode_error(mutation, None))?;
                    let failure =
                        leg_failure(&parsed.statuses[n], v1::ExecutionOperation::EditOrder)
                            .map_err(|e| decode_error(mutation, Some(&e)))?;
                    let outcome = if let Some(f) = failure {
                        v1::edit_order_result::Outcome::Failure(Box::new(f))
                    } else {
                        let row = object(&parsed.rows[n], "batch edit")
                            .map_err(|e| decode_error(mutation, Some(&e)))?;
                        let selector = order
                            .order
                            .as_ref()
                            .ok_or_else(|| decode_error(mutation, None))?;
                        check_batch_symbol(row, selector.instrument.as_ref())?;
                        v1::edit_order_result::Outcome::Submitted(Box::new(
                            acknowledgement(selector, row, now)
                                .map_err(|e| decode_error(mutation, Some(&e)))?,
                        ))
                    };
                    Ok(v1::BatchEditItemResult {
                        client_item_id: item.client_item_id.clone(),
                        outcome: Some(v1::batch_edit_item_result::Outcome::Result(
                            v1::EditOrderResult {
                                outcome: Some(outcome),
                                ..Default::default()
                            },
                        )),
                    })
                })();
                results.push(decoded.unwrap_or_else(|_| v1::BatchEditItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(v1::batch_edit_item_result::Outcome::TransportRefusal(
                        batch_transport_refusal(v1::TransportFailurePhase::UndecodableResponse),
                    )),
                }));
            }
            Ok(ExecutionReply::EditBatchOrders(v1::EditBatchOrdersResult {
                outcome: Some(v1::edit_batch_orders_result::Outcome::Batch(
                    v1::BatchEditSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results: results,
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            }))
        }
        ExecutionCall::CancelBatchOrders(r) => {
            let mut results = Vec::new();
            for (n, item) in r.items.iter().enumerate() {
                let decoded: Result<v1::BatchCancelItemResult, DispatchFailure> = (async {
                let order = item
                    .request
                    .as_ref()
                    .ok_or_else(|| decode_error(mutation, None))?;
                let failure = leg_failure(&parsed.statuses[n], v1::ExecutionOperation::CancelOrder)
                    .map_err(|e| decode_error(mutation, Some(&e)))?;
                let result = if let Some(f) = failure {
                    v1::CancelOrderResult {
                        outcome: Some(v1::cancel_order_result::Outcome::Failure(f)),
                        ..Default::default()
                    }
                } else {
                    let row = object(&parsed.rows[n], "batch cancellation")
                        .map_err(|e| decode_error(mutation, Some(&e)))?;
                    let selector = order
                        .order
                        .as_ref()
                        .ok_or_else(|| decode_error(mutation, None))?;
                    check_batch_symbol(row, selector.instrument.as_ref())?;
                    acknowledgement(selector, row, now)
                        .map_err(|e| decode_error(mutation, Some(&e)))?;
                    let query = crate::venue::dispatch::order_query(
                        selector.clone(),
                        caller.execution_context(),
                    );
                    let read = if caller.deadline_elapsed() {
                        Err(DispatchFailure::Ambiguous(upstream_problem("batch cancellation readback deadline elapsed; acceptance alone states no cancellation",v1::RetryDisposition::Retryable)))
                    } else {
                        super::dispatch::bybit_order_record(
                            client, authority, caller, account, &query, now,
                        )
                        .await
                    };
                    match read {
                        Ok(record) if order_state_is_terminal(record.state) => {
                            v1::CancelOrderResult {
                                outcome: Some(v1::cancel_order_result::Outcome::Canceled(
                                    Box::new(v1::CancelOrderSuccess {
                                        order: Some(record),
                                    }),
                                )),
                                ..Default::default()
                            }
                        }
                        Ok(_) => v1::CancelOrderResult {
                            outcome: Some(v1::cancel_order_result::Outcome::Failure(read_failure(
                                DispatchFailure::Ambiguous(upstream_problem(
                                    "Bybit accepted batch cancellation but the order remains live",
                                    v1::RetryDisposition::Retryable,
                                )),
                            ))),
                            ..Default::default()
                        },
                        Err(e) => v1::CancelOrderResult {
                            outcome: Some(v1::cancel_order_result::Outcome::Failure(read_failure(
                                e,
                            ))),
                            ..Default::default()
                        },
                    }
                };
                Ok(v1::BatchCancelItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(v1::batch_cancel_item_result::Outcome::Result(result)),
                })
                }).await;
                results.push(decoded.unwrap_or_else(|_| v1::BatchCancelItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(v1::batch_cancel_item_result::Outcome::TransportRefusal(
                        batch_transport_refusal(v1::TransportFailurePhase::UndecodableResponse),
                    )),
                }));
            }
            Ok(ExecutionReply::CancelBatchOrders(
                v1::CancelBatchOrdersResult {
                    outcome: Some(v1::cancel_batch_orders_result::Outcome::Batch(
                        v1::BatchCancelSuccess {
                            account_scope: r.account_scope.clone(),
                            item_results: results,
                            native_batch_id: None,
                            observed_at: Some(producer_timestamp_ms(now)),
                        },
                    )),
                },
            ))
        }
        _ => Err(DispatchFailure::operation(unsupported_failure(
            call.operation(),
            "unsupported native batch",
        ))),
    }
}
fn check_batch_symbol(
    row: &Map<String, Value>,
    i: Option<&v1::InstrumentIdentity>,
) -> Result<(), DispatchFailure> {
    if i.is_none_or(|i| row.get("symbol").and_then(Value::as_str) != Some(&i.venue_symbol)) {
        return Err(decode_error(Some(MutationDispatch::RiskIncreasing), None));
    }
    Ok(())
}

fn transport_batch(
    call: &ExecutionCall,
    phase: v1::TransportFailurePhase,
    now: i64,
) -> Result<ExecutionReply, DispatchFailure> {
    let refusal = || batch_transport_refusal(phase);
    Ok(match call {
        ExecutionCall::PlaceBatchOrders(r) => {
            ExecutionReply::PlaceBatchOrders(v1::PlaceBatchOrdersResult {
                outcome: Some(v1::place_batch_orders_result::Outcome::Batch(
                    v1::BatchPlaceSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results: r
                            .items
                            .iter()
                            .map(|i| v1::BatchPlaceItemResult {
                                client_item_id: i.client_item_id.clone(),
                                outcome: Some(
                                    v1::batch_place_item_result::Outcome::TransportRefusal(
                                        refusal(),
                                    ),
                                ),
                            })
                            .collect(),
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            })
        }
        ExecutionCall::CancelBatchOrders(r) => {
            ExecutionReply::CancelBatchOrders(v1::CancelBatchOrdersResult {
                outcome: Some(v1::cancel_batch_orders_result::Outcome::Batch(
                    v1::BatchCancelSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results: r
                            .items
                            .iter()
                            .map(|i| v1::BatchCancelItemResult {
                                client_item_id: i.client_item_id.clone(),
                                outcome: Some(
                                    v1::batch_cancel_item_result::Outcome::TransportRefusal(
                                        refusal(),
                                    ),
                                ),
                            })
                            .collect(),
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            })
        }
        ExecutionCall::EditBatchOrders(r) => {
            ExecutionReply::EditBatchOrders(v1::EditBatchOrdersResult {
                outcome: Some(v1::edit_batch_orders_result::Outcome::Batch(
                    v1::BatchEditSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results:
                            r.items
                                .iter()
                                .map(|i| v1::BatchEditItemResult {
                                    client_item_id: i.client_item_id.clone(),
                                    outcome: Some(
                                        v1::batch_edit_item_result::Outcome::TransportRefusal(
                                            refusal(),
                                        ),
                                    ),
                                })
                                .collect(),
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            })
        }
        _ => return Err(decode_error(None, None)),
    })
}

fn batch_transport_refusal(phase: v1::TransportFailurePhase) -> v1::BatchItemTransportRefusal {
    v1::BatchItemTransportRefusal {
        phase: phase as i32,
        problem: Some(upstream_problem(
            "Bybit batch response did not establish this leg's result; no automatic retry",
            v1::RetryDisposition::Retryable,
        )),
    }
}
