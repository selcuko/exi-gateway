//! Transport orchestration for Kraken's final-shape REST operations.
use super::account_history::{self, Query};
use super::dispatch::{
    ensure_kraken_selector_identity, kraken_order_record, send_kraken, KrakenExecutionContext,
};
use super::execution::{
    metadata, KrakenEndpoint as Endpoint, KrakenExecutionCodecError as PlanError,
    KrakenHttpMethod as Method,
};
use super::orders;
use super::response::{self, KrakenResponseError as DecodeError};
use super::{KrakenExecutionCodec, KrakenRestCall};
use crate::namespaces::Namespaces;
use crate::venue::dispatch::{
    decode_error, decode_rows, now_ms, observe_acknowledgement, plan_failure,
    producer_timestamp_ms, read_failure, row_refusal, row_refusal_for,
};
use crate::venue::language::{
    dependency_problem, placement_acknowledgement, terminal_failure, unsupported_failure,
    DispatchFailure, ExecutionCall, ExecutionReply,
};
use exi_contract::{v1, ValidateContract};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

pub(super) fn handles(call: &ExecutionCall) -> bool {
    matches!(
        call,
        ExecutionCall::EditOrder(_)
            | ExecutionCall::PlaceBatchOrders(_)
            | ExecutionCall::CancelBatchOrders(_)
            | ExecutionCall::EditBatchOrders(_)
            | ExecutionCall::PlaceConditionalOrder(_)
            | ExecutionCall::EditConditionalOrder(_)
            | ExecutionCall::CancelConditionalOrder(_)
            | ExecutionCall::GetConditionalOrders(_)
            | ExecutionCall::GetOrderHistory(_)
            | ExecutionCall::GetPositionHistory(_)
            | ExecutionCall::GetAccountLedger(_)
            | ExecutionCall::GetTransferHistory(_)
            | ExecutionCall::GetTransferLimits(_)
            | ExecutionCall::GetApiKeyInformation(_)
            | ExecutionCall::GetSubAccounts(_)
            | ExecutionCall::GetDerivativesConfiguration(_)
            | ExecutionCall::SetLeverage(_)
    )
}
fn plan(call: &ExecutionCall) -> Result<KrakenRestCall, PlanError> {
    match call {
        ExecutionCall::EditOrder(r) => orders::edit(r),
        ExecutionCall::PlaceBatchOrders(r) => orders::place_batch(r),
        ExecutionCall::CancelBatchOrders(r) => orders::cancel_batch(r),
        ExecutionCall::EditBatchOrders(r) => orders::edit_batch(r),
        ExecutionCall::PlaceConditionalOrder(r) => orders::place_conditional(r),
        ExecutionCall::EditConditionalOrder(r) => orders::edit_conditional(r),
        ExecutionCall::CancelConditionalOrder(r) => orders::cancel_conditional(r),
        ExecutionCall::GetConditionalOrders(_) | ExecutionCall::GetOrderHistory(_) | ExecutionCall::GetPositionHistory(_) | ExecutionCall::GetAccountLedger(_) => account_history::plan(call),
        ExecutionCall::GetApiKeyInformation(r) => {
            if !r.context.as_ref().expect("validated context").whole_account || r.credential_generation.is_some() { return Err(PlanError::Unsupported("Kraken key information reads the active configured pair account-wide; it has no historical-generation selector")); }
            KrakenExecutionCodec::spot_api_key_info()
        }
        ExecutionCall::GetSubAccounts(r) => {
            if !r.context.as_ref().expect("validated context").whole_account { return Err(PlanError::Unsupported("Kraken sub-account inventory requires whole_account")); }
            KrakenRestCall::new(Endpoint::FuturesSubAccounts, Method::Get, Vec::<(String, String)>::new())
        }
        ExecutionCall::GetDerivativesConfiguration(r) => {
            if r.instrument.is_none() { return Err(PlanError::Unsupported("Kraken leverage preferences are per instrument; select an instrument")); }
            if r.account_scope.as_ref().expect("validated scope").wallet != v1::WalletKind::Futures as i32 { return Err(PlanError::Unsupported("leverage preferences belong to the Kraken futures wallet")); }
            KrakenRestCall::new(Endpoint::FuturesLeveragePreferences, Method::Get, Vec::<(String, String)>::new())
        }
        ExecutionCall::SetLeverage(r) => {
            let instrument = r.instrument.as_ref().expect("validated instrument");
            if instrument.market_type != v1::MarketType::Futures as i32 || r.account_scope.as_ref().expect("validated scope").wallet != v1::WalletKind::Futures as i32 { return Err(PlanError::WrongScope); }
            let value = match &r.setting { Some(v1::set_leverage_request::Setting::CustomLeverage(v)) => Some(v), _ => None };
            KrakenExecutionCodec::leverage_preference(instrument, value)
        }
        ExecutionCall::GetTransferHistory(r) => account_history::transfer_plan(r),
        ExecutionCall::GetTransferLimits(_) => Err(PlanError::Unsupported("Kraken publishes no same-account Spot/Futures transfer-limit read in the admitted retail API")),
        _ => unreachable!("final-shape call"),
    }
}
pub(super) fn validate(call: &ExecutionCall) -> Result<(), v1::Problem> {
    plan(call).map(drop).map_err(|error| match error {
        PlanError::Unsupported(detail) => match unsupported_failure(call.operation(), detail)
            .failure
            .expect("unsupported failure")
        {
            v1::operation_failure::Failure::Unsupported(f) => {
                f.problem.expect("unsupported problem")
            }
            _ => unreachable!(),
        },
        error => crate::venue::dispatch::validation_problem(&error),
    })
}
fn planning_failure(
    call: &ExecutionCall,
    error: PlanError,
    mutation: Option<crate::venue::language::MutationDispatch>,
) -> DispatchFailure {
    match error {
        PlanError::Unsupported(detail) => {
            DispatchFailure::operation(unsupported_failure(call.operation(), detail))
        }
        error => plan_failure(&error, mutation),
    }
}
fn decoded<T>(
    result: Result<T, DecodeError>,
    mutation: Option<crate::venue::language::MutationDispatch>,
) -> Result<T, DispatchFailure> {
    result.map_err(|e| decode_error(mutation, Some(&e)))
}
fn upstream_failure(status: &str) -> v1::OperationFailure {
    terminal_failure(crate::venue::language::upstream_problem(
        &format!("Kraken refused batch item: {status}"),
        v1::RetryDisposition::Terminal,
    ))
}
fn missing_item() -> v1::BatchItemTransportRefusal {
    v1::BatchItemTransportRefusal {
        problem: Some(dependency_problem(
            "Kraken batch reply did not answer this item",
        )),
        phase: v1::TransportFailurePhase::UndecodableResponse as i32,
    }
}
fn read_context(c: &KrakenExecutionContext<'_>) -> v1::ReadContext {
    v1::ReadContext {
        namespace: None,
        whole_account: true,
        venue_fresh: None,
        context: c.caller.execution_context().cloned().map(Box::new),
    }
}
fn selector_reference(
    selector: &v1::OrderSelector,
    ids: &BTreeMap<String, String>,
) -> Result<v1::OrderReference, DecodeError> {
    let (client, exchange) = match selector.order_id.as_ref().expect("validated selector") {
        v1::order_selector::OrderId::ExchangeOrderId(id) => {
            (ids.get(id).cloned(), Some(id.clone()))
        }
        v1::order_selector::OrderId::ClientOrderId(id) => (
            Some(id.clone()),
            ids.iter()
                .find(|(_, client)| *client == id)
                .map(|(id, _)| id.clone()),
        ),
    };
    Ok(v1::OrderReference {
        account_scope: selector.account_scope.clone(),
        instrument: selector.instrument.clone(),
        client_order_id: client,
        exchange_order_id: exchange,
    })
}
async fn read_order(
    c: &KrakenExecutionContext<'_>,
    selector: &v1::OrderSelector,
    now: i64,
) -> Result<v1::OrderRecord, DispatchFailure> {
    kraken_order_record(
        c.client,
        c.authority,
        c.order_ids,
        c.caller,
        c.account,
        &v1::GetOrderRequest {
            context: Some(read_context(c)),
            order: Some(selector.clone()),
        },
        now,
    )
    .await
}
fn edit_ack(
    selector: &v1::OrderSelector,
    root: &Map<String, Value>,
    ids: &BTreeMap<String, String>,
    now: i64,
) -> Result<v1::OrderAcknowledgement, DecodeError> {
    let mut reference = selector_reference(selector, ids)?;
    let spot = selector
        .instrument
        .as_ref()
        .expect("validated instrument")
        .market_type
        == v1::MarketType::Spot as i32;
    let (status, source_time) = if spot {
        response::text(
            response::object(response::field(root, "result")?, "result")?,
            "amend_id",
        )?;
        (None, None)
    } else {
        let edit = response::object(response::field(root, "editStatus")?, "editStatus")?;
        if let Some(id) = response::optional_text(edit, "orderId")? {
            reference.exchange_order_id = Some(id.to_owned());
        }
        (
            Some("edited".to_owned()),
            response::optional_text(edit, "receivedTime")?
                .map(|v| response::rfc3339(v, v1::TimestampKind::SourceTransaction))
                .transpose()?,
        )
    };
    let acknowledgement = v1::OrderAcknowledgement {
        order: Some(reference),
        venue_status: status,
        observed_at: Some(producer_timestamp_ms(now)),
        source_time,
    };
    acknowledgement.validate_contract()?;
    Ok(acknowledgement)
}
fn batch_rows(root: &Map<String, Value>, spot: bool) -> Result<&[Value], DecodeError> {
    if spot {
        response::array(
            response::object(response::field(root, "result")?, "result")?,
            "orders",
        )
    } else {
        response::array(root, "batchStatus")
    }
}
fn batch_ack(
    order: &v1::PlaceOrderRequest,
    row: &Map<String, Value>,
    spot: bool,
    now: i64,
) -> Result<v1::OrderAcknowledgement, DecodeError> {
    let id = response::text(row, if spot { "txid" } else { "order_id" })?;
    let source = if spot {
        None
    } else {
        response::optional_text(row, "dateTimeReceived")?
            .map(|v| response::rfc3339(v, v1::TimestampKind::SourceTransaction))
            .transpose()?
    };
    Ok(placement_acknowledgement(
        order,
        order.client_order_id.clone(),
        id.to_owned(),
        (!spot).then_some("placed"),
        source,
        now,
    )?)
}
fn decoded_item_refusal(error: DecodeError) -> v1::BatchItemTransportRefusal {
    v1::BatchItemTransportRefusal {
        problem: Some(dependency_problem(&error.to_string())),
        phase: v1::TransportFailurePhase::UndecodableResponse as i32,
    }
}
fn batch_place_result(
    order: &v1::PlaceOrderRequest,
    row: &Value,
    spot: bool,
    now: i64,
) -> Result<v1::PlaceOrderResult, DecodeError> {
    let row = response::object(row, "batch item")?;
    let failure = if spot {
        response::optional_text(row, "error")?
    } else {
        Some(response::text(row, "status")?).filter(|status| *status != "placed")
    };
    let outcome = if let Some(failure) = failure {
        v1::place_order_result::Outcome::Failure(Box::new(upstream_failure(failure)))
    } else {
        v1::place_order_result::Outcome::Acknowledged(Box::new(batch_ack(order, row, spot, now)?))
    };
    let facts = if spot {
        ReturnedOrderFacts::default()
    } else {
        returned_order_facts(
            order.account_scope.as_ref().expect("validated scope"),
            order.instrument.as_ref().expect("validated instrument"),
            row,
            now,
        )
    };
    Ok(v1::PlaceOrderResult {
        outcome: Some(outcome),
        identity_reads: facts.identity_reads,
        refused_rows: facts.refused_rows,
        ..Default::default()
    })
}
fn matching_batch_row<'a>(
    rows: &'a [Value],
    selector: &v1::OrderSelector,
) -> Option<&'a Map<String, Value>> {
    rows.iter().filter_map(Value::as_object).find(|row| {
        match selector.order_id.as_ref().expect("validated selector") {
            v1::order_selector::OrderId::ClientOrderId(id) => {
                row.get("cliOrdId").and_then(Value::as_str) == Some(id.as_str())
            }
            v1::order_selector::OrderId::ExchangeOrderId(id) => {
                row.get("order_id").and_then(Value::as_str) == Some(id.as_str())
            }
        }
    })
}
fn batch_edit_ack(
    selector: &v1::OrderSelector,
    row: &Map<String, Value>,
    ids: &BTreeMap<String, String>,
    now: i64,
) -> Result<v1::OrderAcknowledgement, DecodeError> {
    let mut reference = selector_reference(selector, ids)?;
    if let Some(id) = response::optional_text(row, "order_id")? {
        reference.exchange_order_id = Some(id.to_owned());
    }
    let ack = v1::OrderAcknowledgement {
        order: Some(reference),
        venue_status: Some("edited".to_owned()),
        observed_at: Some(producer_timestamp_ms(now)),
        source_time: response::optional_text(row, "dateTimeReceived")?
            .map(|t| response::rfc3339(t, v1::TimestampKind::SourceTransaction))
            .transpose()?,
    };
    ack.validate_contract()?;
    Ok(ack)
}
#[derive(Default)]
struct ReturnedOrderFacts {
    orders: Vec<v1::OrderReference>,
    identity_reads: Vec<v1::GetOrderResult>,
    refused_rows: Vec<v1::RowRefusal>,
}

fn returned_order_facts(
    scope: &v1::ExecutionAccountScope,
    expected_instrument: &v1::InstrumentIdentity,
    status: &Map<String, Value>,
    now: i64,
) -> ReturnedOrderFacts {
    let mut facts = ReturnedOrderFacts::default();
    if let Some(events) = status.get("orderEvents").and_then(Value::as_array) {
        for event in events {
            let order = match event.get("type").and_then(Value::as_str) {
                Some("PLACE") => event.get("order"),
                Some("EDIT") => event.get("new"),
                Some("EXECUTION") => {
                    facts.refused_rows.push(row_refusal(event.to_string(), "Kraken REST execution events omit the execution time and commission required by FillRecord"));
                    event.get("orderPriorExecution")
                }
                _ => None,
            };
            if let Some(order) = order {
                let decoded = (|| {
                    let order = response::object(order, "order event")?;
                    let (_, instrument) = response::instrument(
                        v1::MarketType::Futures,
                        response::text(order, "symbol")?,
                    )?;
                    if &instrument != expected_instrument {
                        return Err(DecodeError::IdentityMismatch);
                    }
                    let reference = v1::OrderReference {
                        account_scope: Some(scope.clone()),
                        instrument: Some(instrument),
                        client_order_id: response::optional_text(order, "cliOrdId")?
                            .map(str::to_owned),
                        exchange_order_id: Some(response::text(order, "orderId")?.to_owned()),
                    };
                    reference.validate_contract()?;
                    facts.orders.push(reference.clone());
                    response::futures_mutation_order_record(
                        reference,
                        order,
                        response::text(response::object(event, "order event")?, "type")?,
                        now,
                    )
                })();
                match decoded {
                    Ok(record) => {
                        facts.identity_reads.push(v1::GetOrderResult {
                            outcome: Some(v1::get_order_result::Outcome::Order(Box::new(record))),
                            ..Default::default()
                        });
                    }
                    Err(error) => facts
                        .refused_rows
                        .push(row_refusal_for(event.to_string(), &error)),
                }
            }
        }
    }
    facts
}

type ConditionalReplyFacts = (
    v1::ConditionalOrderAcknowledgement,
    Vec<v1::GetOrderResult>,
    Vec<v1::RowRefusal>,
);

fn conditional_ack(
    selector: v1::ConditionalOrderSelector,
    root: &Map<String, Value>,
    operation: v1::ExecutionOperation,
    now: i64,
) -> Result<ConditionalReplyFacts, DecodeError> {
    let spot = selector
        .instrument
        .as_ref()
        .expect("validated instrument")
        .market_type
        == v1::MarketType::Spot as i32;
    let mut selector = selector;
    let mut source = None;
    let mut children = Vec::new();
    let mut identity_reads = Vec::new();
    let mut refused_rows = Vec::new();
    let mut parent_client_conditional_id = None;
    let native_status = if spot {
        let result = response::object(response::field(root, "result")?, "result")?;
        match operation {
            v1::ExecutionOperation::PlaceConditionalOrder => {
                let ids = response::array(result, "txid")?;
                if ids.len() != 1 {
                    return Err(DecodeError::IdentityMismatch);
                }
                selector.id = Some(v1::conditional_order_selector::Id::NativeConditionalId(
                    ids[0]
                        .as_str()
                        .ok_or(DecodeError::Missing("txid"))?
                        .to_owned(),
                ));
            }
            v1::ExecutionOperation::EditConditionalOrder => {
                response::text(result, "amend_id")?;
            }
            _ => {
                if result.get("count").and_then(Value::as_u64) != Some(1) {
                    return Err(DecodeError::IdentityMismatch);
                }
            }
        }
        None
    } else {
        let (field, expected) = match operation {
            v1::ExecutionOperation::PlaceConditionalOrder => ("sendStatus", "placed"),
            v1::ExecutionOperation::EditConditionalOrder => ("editStatus", "edited"),
            _ => ("cancelStatus", "cancelled"),
        };
        let status = response::object(response::field(root, field)?, "conditional status")?;
        let actual = response::text(status, "status")?;
        if actual != expected {
            return Err(DecodeError::Unsupported {
                field: "conditional status",
                value: actual.to_owned(),
            });
        }
        if let Some(id) = response::optional_text(
            status,
            if field == "editStatus" {
                "orderId"
            } else {
                "order_id"
            },
        )? {
            selector.id = Some(v1::conditional_order_selector::Id::NativeConditionalId(
                id.to_owned(),
            ));
        }
        parent_client_conditional_id =
            response::optional_text(status, "cliOrdId")?.map(str::to_owned);
        source = response::optional_text(status, "receivedTime")?
            .map(|v| response::rfc3339(v, v1::TimestampKind::SourceEvent))
            .transpose()?;
        if let Some(events) = status.get("orderEvents").and_then(Value::as_array) {
            for event in events {
                if let Some(trigger) = event.get("orderTrigger").and_then(Value::as_object) {
                    selector.id = Some(v1::conditional_order_selector::Id::NativeConditionalId(
                        response::text(trigger, "uid")?.to_owned(),
                    ));
                    if let Some(id) = response::optional_text(trigger, "clientId")? {
                        parent_client_conditional_id = Some(id.to_owned());
                    }
                    if let Some(kind) =
                        response::optional_text(trigger, "type")?.and_then(orders::conditional_kind)
                    {
                        selector.kind = Some(kind);
                    }
                }
            }
        }
        let facts = returned_order_facts(
            selector.account_scope.as_ref().expect("validated scope"),
            selector.instrument.as_ref().expect("validated instrument"),
            status,
            now,
        );
        children = facts.orders;
        identity_reads = facts.identity_reads;
        refused_rows = facts.refused_rows;
        Some(actual.to_owned())
    };
    let acknowledgement = v1::ConditionalOrderAcknowledgement {
        selector: Some(selector),
        native_status,
        child_orders: children,
        observed_at: Some(producer_timestamp_ms(now)),
        source_time: source,
        venue_assigns_child_client_ids: Some(super::orders::VENUE_ASSIGNS_CHILD_CLIENT_IDS),
        parent_client_conditional_id,
    };
    acknowledgement.validate_contract()?;
    Ok((acknowledgement, identity_reads, refused_rows))
}

pub(super) async fn execute(
    c: KrakenExecutionContext<'_>,
    call: &ExecutionCall,
) -> Result<ExecutionReply, DispatchFailure> {
    let plan = plan(call).map_err(|e| planning_failure(call, e, c.mutation))?;
    let now = now_ms(c.mutation)?;
    match call {
        ExecutionCall::EditOrder(r) => {
            let selector = r.order.as_ref().expect("validated selector");
            let before = read_order(&c, selector, now).await?;
            // AmendOrder states only amend_id: the identity comes from this native read.
            if let Some(reference) = &before.order {
                if let (Some(id), Some(client)) =
                    (&reference.exchange_order_id, &reference.client_order_id)
                {
                    c.order_ids
                        .lock()
                        .map_err(|_| crate::venue::dispatch::dependency_failure(c.mutation))?
                        .client_order_ids
                        .insert(id.clone(), client.clone());
                }
            }
            let body = send_kraken(
                c.client,
                c.authority,
                c.caller,
                c.account,
                &plan,
                c.mutation,
            )
            .await?;
            let root = decoded(response::root(&body), c.mutation)?;
            let ack = {
                let cache = c
                    .order_ids
                    .lock()
                    .map_err(|_| crate::venue::dispatch::dependency_failure(c.mutation))?;
                decoded(
                    edit_ack(selector, &root, &cache.client_order_ids, now),
                    c.mutation,
                )?
            };
            let facts = if selector
                .instrument
                .as_ref()
                .expect("validated instrument")
                .market_type
                == v1::MarketType::Futures as i32
            {
                returned_order_facts(
                    selector.account_scope.as_ref().expect("validated scope"),
                    selector.instrument.as_ref().expect("validated instrument"),
                    decoded(
                        response::object(
                            decoded(response::field(&root, "editStatus"), c.mutation)?,
                            "editStatus",
                        ),
                        c.mutation,
                    )?,
                    now,
                )
            } else {
                ReturnedOrderFacts::default()
            };
            let result = v1::EditOrderResult {
                outcome: Some(v1::edit_order_result::Outcome::Submitted(Box::new(ack))),
                identity_reads: facts.identity_reads,
                refused_rows: facts.refused_rows,
                ..Default::default()
            };
            Ok(ExecutionReply::EditOrder(result))
        }
        ExecutionCall::PlaceBatchOrders(_)
        | ExecutionCall::CancelBatchOrders(_)
        | ExecutionCall::EditBatchOrders(_) => execute_batch(c, call, plan, now).await,
        ExecutionCall::PlaceConditionalOrder(r) => {
            let body = send_kraken(
                c.client,
                c.authority,
                c.caller,
                c.account,
                &plan,
                c.mutation,
            )
            .await?;
            let root = decoded(response::root(&body), c.mutation)?;
            let selector = v1::ConditionalOrderSelector {
                account_scope: r.account_scope.clone(),
                instrument: r.instrument.clone(),
                id: Some(v1::conditional_order_selector::Id::ClientConditionalId(
                    r.client_conditional_id.clone(),
                )),
                kind: matches!(
                    r.specification
                        .as_ref()
                        .expect("validated specification")
                        .form,
                    Some(v1::conditional_order_specification::Form::TrailingTrigger(
                        _
                    ))
                )
                .then_some(v1::ConditionalOrderSelectorKind::Trailing as i32),
            };
            let (ack, identity_reads, refused_rows) = decoded(
                conditional_ack(selector, &root, call.operation(), now),
                c.mutation,
            )?;
            Ok(ExecutionReply::PlaceConditionalOrder(
                v1::PlaceConditionalOrderResult {
                    outcome: Some(v1::place_conditional_order_result::Outcome::Acknowledged(
                        ack,
                    )),
                    identity_reads,
                    refused_rows,
                    ..Default::default()
                },
            ))
        }
        ExecutionCall::EditConditionalOrder(r) => {
            let body = send_kraken(
                c.client,
                c.authority,
                c.caller,
                c.account,
                &plan,
                c.mutation,
            )
            .await?;
            let root = decoded(response::root(&body), c.mutation)?;
            let (ack, identity_reads, refused_rows) = decoded(
                conditional_ack(
                    r.selector.clone().expect("validated selector"),
                    &root,
                    call.operation(),
                    now,
                ),
                c.mutation,
            )?;
            Ok(ExecutionReply::EditConditionalOrder(
                v1::EditConditionalOrderResult {
                    outcome: Some(v1::edit_conditional_order_result::Outcome::Acknowledged(
                        ack,
                    )),
                    identity_reads,
                    refused_rows,
                    ..Default::default()
                },
            ))
        }
        ExecutionCall::CancelConditionalOrder(r) => {
            let body = send_kraken(
                c.client,
                c.authority,
                c.caller,
                c.account,
                &plan,
                c.mutation,
            )
            .await?;
            let root = decoded(response::root(&body), c.mutation)?;
            let (ack, _, _) = decoded(
                conditional_ack(
                    r.selector.clone().expect("validated selector"),
                    &root,
                    call.operation(),
                    now,
                ),
                c.mutation,
            )?;
            Ok(ExecutionReply::CancelConditionalOrder(
                v1::CancelConditionalOrderResult {
                    outcome: Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(
                        ack,
                    )),
                },
            ))
        }
        ExecutionCall::GetOrderHistory(_)
        | ExecutionCall::GetPositionHistory(_)
        | ExecutionCall::GetAccountLedger(_)
        | ExecutionCall::GetConditionalOrders(_) => {
            let body = send_kraken(c.client, c.authority, c.caller, c.account, &plan, None).await?;
            history_reply(call, &body, now, c.namespaces).map_err(|e| decode_error(None, Some(&e)))
        }
        ExecutionCall::GetTransferHistory(r) => {
            let body = send_kraken(c.client, c.authority, c.caller, c.account, &plan, None).await?;
            let page = decoded(account_history::transfer_history(r, &body, now), None)?;
            Ok(ExecutionReply::GetTransferHistory(
                v1::GetTransferHistoryResult {
                    outcome: Some(v1::get_transfer_history_result::Outcome::Page(page)),
                },
            ))
        }
        ExecutionCall::GetApiKeyInformation(r) => {
            let spot = send_kraken(c.client, c.authority, c.caller, c.account, &plan, None).await?;
            let futures_plan = KrakenExecutionCodec::futures_api_key_check()
                .map_err(|e| planning_failure(call, e, None))?;
            let futures = send_kraken(
                c.client,
                c.authority,
                c.caller,
                c.account,
                &futures_plan,
                None,
            )
            .await?;
            let info = decoded(key_information(r, &spot, &futures, now), None)?;
            Ok(ExecutionReply::GetApiKeyInformation(
                v1::GetApiKeyInformationResult {
                    outcome: Some(v1::get_api_key_information_result::Outcome::Information(
                        info,
                    )),
                },
            ))
        }
        ExecutionCall::GetSubAccounts(r) => {
            let body = send_kraken(c.client, c.authority, c.caller, c.account, &plan, None).await?;
            let page = decoded(subaccounts(r, &body, now), None)?;
            Ok(ExecutionReply::GetSubAccounts(v1::GetSubAccountsResult {
                outcome: Some(v1::get_sub_accounts_result::Outcome::Page(page)),
            }))
        }
        ExecutionCall::GetDerivativesConfiguration(r) => {
            let body = send_kraken(c.client, c.authority, c.caller, c.account, &plan, None).await?;
            let config = decoded(
                configuration(
                    r.account_scope.as_ref().expect("validated scope"),
                    r.instrument.as_ref(),
                    &body,
                    now,
                ),
                None,
            )?;
            Ok(ExecutionReply::GetDerivativesConfiguration(
                v1::DerivativesConfigurationResult {
                    outcome: Some(
                        v1::derivatives_configuration_result::Outcome::Configuration(Box::new(
                            config,
                        )),
                    ),
                },
            ))
        }
        ExecutionCall::SetLeverage(r) => {
            let accepted = send_kraken(
                c.client,
                c.authority,
                c.caller,
                c.account,
                &plan,
                c.mutation,
            )
            .await?;
            decoded(native_success(&accepted), c.mutation)?;
            let read = KrakenRestCall::new(
                Endpoint::FuturesLeveragePreferences,
                Method::Get,
                Vec::<(String, String)>::new(),
            )
            .map_err(|e| planning_failure(call, e, None))?;
            let body = send_kraken(c.client, c.authority, c.caller, c.account, &read, None).await?;
            let config = decoded(
                configuration(
                    r.account_scope.as_ref().expect("validated scope"),
                    r.instrument.as_ref(),
                    &body,
                    now,
                ),
                c.mutation,
            )?;
            Ok(ExecutionReply::SetLeverage(
                v1::DerivativesConfigurationResult {
                    outcome: Some(
                        v1::derivatives_configuration_result::Outcome::Configuration(Box::new(
                            config,
                        )),
                    ),
                },
            ))
        }
        _ => unreachable!("unsupported plans return before dispatch"),
    }
}
async fn cancel_readback(
    c: &KrakenExecutionContext<'_>,
    selector: &v1::OrderSelector,
    now: i64,
) -> v1::batch_cancel_item_result::Outcome {
    let outcome = match read_order(c, selector, now).await {
        Ok(order)
            if crate::venue::dispatch::order_state_is_terminal(order.state)
                && order.terminal_reason == Some(v1::TerminalOrderReason::Canceled as i32) =>
        {
            v1::cancel_order_result::Outcome::Canceled(Box::new(v1::CancelOrderSuccess {
                order: Some(order),
            }))
        }
        Ok(_) => v1::cancel_order_result::Outcome::Failure(terminal_failure(dependency_problem(
            "Kraken cancel readback does not state a canceled order",
        ))),
        Err(error) => v1::cancel_order_result::Outcome::Failure(read_failure(error)),
    };
    v1::batch_cancel_item_result::Outcome::Result(v1::CancelOrderResult {
        outcome: Some(outcome),
        ..Default::default()
    })
}

fn history_reply(
    call: &ExecutionCall,
    body: &[u8],
    now: i64,
    namespaces: &Namespaces,
) -> Result<ExecutionReply, DecodeError> {
    let q = Query::from_call(call);
    let root = account_history::document(body, &q)?;
    let object = response::object(&root, "history")?;
    let mut continuation = if q.futures() {
        account_history::cursor(&root, &q)?
    } else {
        None
    };
    match call {
        ExecutionCall::GetOrderHistory(r) => {
            let mut records = Vec::new();
            let mut refused_rows = Vec::new();
            if q.futures() {
                for element in response::array(object, "elements")? {
                    let result: Result<Option<v1::OrderRecord>, DecodeError> = (|| {
                        let element = response::object(element, "element")?;
                        let time = response::timestamp(
                            response::required_i64(element, "timestamp")?,
                            v1::TimestampKind::SourceEvent,
                        );
                        let event = response::object(response::field(element, "event")?, "event")?;
                        let (kind, _) = event.iter().next().ok_or(DecodeError::Missing("event"))?;
                        if !q.contains(&time) || !q.includes_kind(kind) {
                            return Ok(None);
                        }
                        let Some((row, state, status)) =
                            response::futures_history_order_event(event)?
                        else {
                            return Ok(None);
                        };
                        if !q.owns(response::optional_text(row, "clientId")?, namespaces) {
                            return Ok(None);
                        }
                        if response::text(row, "accountUid")?
                            != response::text(object, "accountUid")?
                        {
                            return Err(DecodeError::IdentityMismatch);
                        }
                        let (_, instrument) = response::instrument(
                            v1::MarketType::Futures,
                            response::text(row, "tradeable")?,
                        )?;
                        if q.instrument.is_some_and(|i| i != &instrument) {
                            return Ok(None);
                        }
                        let selector = v1::OrderSelector {
                            account_scope: Some(q.scope.clone()),
                            instrument: Some(instrument),
                            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                                response::text(row, "uid")?.to_owned(),
                            )),
                        };
                        let record = response::futures_history_order_record(
                            q.scope, &selector, row, state, &status, None, now,
                        )?
                        .ok_or(DecodeError::IdentityMismatch)?;
                        record.validate_contract()?;
                        Ok(Some(record))
                    })(
                    );
                    match result {
                        Ok(Some(row)) => records.push(row),
                        Ok(None) => (),
                        Err(e) => refused_rows.push(account_history::row_problem(element, &e)),
                    }
                }
            } else {
                let page = account_history::spot_page(&root, &q, "closed")?;
                continuation = page.continuation;
                for (id, value) in page.rows {
                    let result: Result<Option<v1::OrderRecord>, DecodeError> = (|| {
                        let row = response::object(value, "closed[]")?;
                        let time = response::unix_seconds_value(
                            response::field(row, "closetm")?,
                            v1::TimestampKind::SourceEvent,
                        )?;
                        if !q.contains(&time)
                            || !q.includes_kind(response::text(row, "status")?)
                            || !q.owns(response::optional_text(row, "cl_ord_id")?, namespaces)
                        {
                            return Ok(None);
                        }
                        let record = response::spot_order_record(q.scope, id, row, now)?;
                        if q.instrument.is_some_and(|i| {
                            record.order.as_ref().and_then(|o| o.instrument.as_ref()) != Some(i)
                        }) {
                            return Ok(None);
                        }
                        record.validate_contract()?;
                        Ok(Some(record))
                    })(
                    );
                    match result {
                        Ok(Some(row)) => records.push(row),
                        Ok(None) => (),
                        Err(e) => refused_rows.push(row_refusal_for(
                            serde_json::json!({id:value}).to_string(),
                            &e,
                        )),
                    }
                }
            }
            Ok(ExecutionReply::GetOrderHistory(v1::GetOrderHistoryResult {
                outcome: Some(v1::get_order_history_result::Outcome::Page(
                    v1::OrderHistoryPage {
                        account_scope: r.account_scope.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(now)),
                        freshness: None,
                        refused_rows,
                    },
                )),
            }))
        }
        ExecutionCall::GetPositionHistory(r) => {
            let (records, refused_rows) =
                decode_rows(response::array(object, "elements")?, |row| {
                    account_history::position_row(
                        &q,
                        response::object(row, "position element")?,
                        response::text(object, "accountUid")?,
                    )
                });
            Ok(ExecutionReply::GetPositionHistory(
                v1::GetPositionHistoryResult {
                    outcome: Some(v1::get_position_history_result::Outcome::Page(
                        v1::PositionHistoryPage {
                            account_scope: r.account_scope.clone(),
                            records,
                            continuation,
                            observed_at: Some(producer_timestamp_ms(now)),
                            freshness: None,
                            refused_rows,
                        },
                    )),
                },
            ))
        }
        ExecutionCall::GetAccountLedger(r) => {
            let mut records = Vec::new();
            let mut refused_rows = Vec::new();
            if q.futures() {
                let rows = response::array(object, "logs")?;
                for row in rows {
                    let row_object = response::object(row, "log")?;
                    let time = response::rfc3339(
                        response::text(row_object, "date")?,
                        v1::TimestampKind::SourceEvent,
                    )?;
                    if q.contains(&time) && q.includes_kind(response::text(row_object, "info")?) {
                        refused_rows.push(row_refusal(row.to_string(), "Kraken account log states old/new balances or positions, not the contract's signed native asset movement"));
                    }
                }
                continuation = if rows.len() == q.page_size as usize {
                    let id = response::required_i64(
                        response::object(rows.last().expect("nonempty full page"), "log")?,
                        "id",
                    )?
                    .checked_add(1)
                    .ok_or(DecodeError::InvalidTimestamp)?;
                    q.next(Some(id.to_string()))?
                } else {
                    None
                };
            } else {
                let page = account_history::spot_page(&root, &q, "ledger")?;
                continuation = page.continuation;
                for (id, value) in page.rows {
                    let decoded =
                        account_history::ledger_row(&q, id, response::object(value, "ledger[]")?);
                    match decoded {
                        Ok(Some(row)) => records.push(row),
                        Ok(None) => (),
                        Err(e) => refused_rows.push(row_refusal_for(
                            serde_json::json!({id:value}).to_string(),
                            &e,
                        )),
                    }
                }
            }
            Ok(ExecutionReply::GetAccountLedger(
                v1::GetAccountLedgerResult {
                    outcome: Some(v1::get_account_ledger_result::Outcome::Page(
                        v1::AccountLedgerPage {
                            account_scope: r.account_scope.clone(),
                            records,
                            continuation,
                            observed_at: Some(producer_timestamp_ms(now)),
                            freshness: None,
                            refused_rows,
                        },
                    )),
                },
            ))
        }
        ExecutionCall::GetConditionalOrders(r) => {
            let (records, refused_rows) = if q.futures() {
                decode_rows(response::array(object, "elements")?, |row| {
                    account_history::conditional_row(
                        &q,
                        response::object(row, "trigger element")?,
                        now,
                        response::text(object, "accountUid")?,
                        namespaces,
                    )
                })
            } else {
                let page = account_history::spot_page(&root, &q, "closed")?;
                continuation = page.continuation;
                let mut records = Vec::new();
                let mut refused = Vec::new();
                for (id, value) in page.rows {
                    let record = (|| {
                        let row = response::object(value, "conditional order")?;
                        let descr = response::object(response::field(row, "descr")?, "descr")?;
                        let kind = response::text(descr, "ordertype")?;
                        if !matches!(
                            kind,
                            "stop-loss"
                                | "stop-loss-limit"
                                | "take-profit"
                                | "take-profit-limit"
                                | "trailing-stop"
                                | "trailing-stop-limit"
                        ) && descr.get("close").is_none()
                        {
                            return Ok(None);
                        }
                        let (_, instrument) = response::instrument(
                            v1::MarketType::Spot,
                            response::text(descr, "pair")?,
                        )?;
                        let time = response::unix_seconds_value(
                            response::field(row, "closetm")?,
                            v1::TimestampKind::SourceEvent,
                        )?;
                        if !q.contains(&time)
                            || !q.includes_kind(kind)
                            || q.instrument.is_some_and(|i| i != &instrument)
                            || !q.owns(response::optional_text(row, "cl_ord_id")?, namespaces)
                        {
                            return Ok(None);
                        }
                        let record = v1::ConditionalOrderRecord {
                            selector: Some(v1::ConditionalOrderSelector {
                                account_scope: Some(q.scope.clone()),
                                instrument: Some(instrument),
                                id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                                    id.clone(),
                                )),
                                kind: orders::conditional_kind(kind),
                            }),
                            parent_client_conditional_id: response::optional_text(
                                row,
                                "cl_ord_id",
                            )?
                            .map(str::to_owned),
                            specification: None,
                            native_status: Some(response::text(row, "status")?.to_owned()),
                            child_orders: vec![],
                            observed_at: Some(producer_timestamp_ms(now)),
                            source_time: Some(time),
                        };
                        record.validate_contract()?;
                        Ok::<_, DecodeError>(Some(record))
                    })();
                    match record {
                        Ok(Some(row)) => records.push(row),
                        Ok(None) => (),
                        Err(e) => refused.push(row_refusal_for(
                            serde_json::json!({id:value}).to_string(),
                            &e,
                        )),
                    }
                }
                (records, refused)
            };
            Ok(ExecutionReply::GetConditionalOrders(
                v1::GetConditionalOrdersResult {
                    outcome: Some(v1::get_conditional_orders_result::Outcome::Page(
                        v1::ConditionalOrderPage {
                            account_scope: r.account_scope.clone(),
                            records,
                            continuation,
                            observed_at: Some(producer_timestamp_ms(now)),
                            freshness: None,
                            refused_rows,
                        },
                    )),
                },
            ))
        }
        _ => unreachable!("history operation"),
    }
}
fn key_information(
    request: &v1::GetApiKeyInformationRequest,
    spot: &[u8],
    futures: &[u8],
    now: i64,
) -> Result<v1::ApiKeyInformation, DecodeError> {
    let spot = response::root(spot)?;
    let result = response::object(response::field(&spot, "result")?, "result")?;
    let mut permissions = Vec::new();
    for name in response::array(result, "permissions")? {
        let name = name.as_str().ok_or(DecodeError::Missing("permission"))?;
        let permission = match name {
            "query-funds"
            | "query-open-trades"
            | "query-closed-trades"
            | "query-ledger"
            | "export-data" => Some(v1::ApiKeyPermission::Read),
            "modify-trades" | "close-trades" => Some(v1::ApiKeyPermission::SpotTrade),
            "withdraw-funds" => Some(v1::ApiKeyPermission::Withdraw),
            _ => None,
        };
        if let Some(permission) = permission {
            permissions.push(v1::ApiKeyPermissionObservation {
                permission: permission as i32,
                enabled: true,
                native_permission: Some(name.to_owned()),
            });
        }
    }
    let futures = response::root(futures)?;
    let native = response::object(response::field(&futures, "permissions")?, "permissions")?;
    for (key, permission) in [
        ("general", v1::ApiKeyPermission::FuturesTrade),
        ("transfer", v1::ApiKeyPermission::Transfer),
    ] {
        let level = response::text(native, key)?;
        permissions.push(v1::ApiKeyPermissionObservation {
            permission: permission as i32,
            enabled: level == "FULL_ACCESS",
            native_permission: Some(format!("futures.{key}={level}")),
        });
    }
    let expires_at = match response::optional_text(result, "valid_until")? {
        Some("0") | None => None,
        Some(seconds) => Some(v1::Timestamp {
            epoch_value: seconds.parse().map_err(|_| DecodeError::InvalidTimestamp)?,
            unit: v1::TimeUnit::Seconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        }),
    };
    let information = v1::ApiKeyInformation {
        account: request.account.clone(),
        permissions,
        native_status: None,
        expires_at,
        observed_at: Some(producer_timestamp_ms(now)),
        native_key_id: None,
    };
    information.validate_contract()?;
    Ok(information)
}
fn subaccounts(
    request: &v1::GetSubAccountsRequest,
    body: &[u8],
    now: i64,
) -> Result<v1::SubAccountPage, DecodeError> {
    let root = response::root(body)?;
    response::text(&root, "masterAccountUid")?;
    let after = request
        .continuation
        .as_ref()
        .map(|p| std::str::from_utf8(&p.native_cursor).map_err(|_| DecodeError::IdentityMismatch))
        .transpose()?;
    let mut records = Vec::new();
    for row in response::array(&root, "subaccounts")? {
        let row = response::object(row, "subaccount")?;
        let uid = response::text(row, "accountUid")?;
        if after.is_some_and(|after| uid <= after) {
            continue;
        }
        records.push(v1::SubAccountRecord {
            account: Some(v1::AccountIdentity {
                venue: v1::ExiVenue::Kraken as i32,
                account_uid: uid.to_owned(),
            }),
            native_status: None,
            created_at: None,
        });
    }
    records.sort_by(|a, b| {
        a.account
            .as_ref()
            .expect("subaccount")
            .account_uid
            .cmp(&b.account.as_ref().expect("subaccount").account_uid)
    });
    let continuation = if records.len() > request.page_size as usize {
        records.truncate(request.page_size as usize);
        Some(v1::SubAccountContinuation {
            native_cursor: records
                .last()
                .expect("nonzero page")
                .account
                .as_ref()
                .expect("account")
                .account_uid
                .as_bytes()
                .to_vec(),
            query_fingerprint_sha256: request.query_fingerprint(),
        })
    } else {
        None
    };
    let page = v1::SubAccountPage {
        master_account: request.master_account.clone(),
        records,
        continuation,
        observed_at: Some(producer_timestamp_ms(now)),
    };
    page.validate_contract()?;
    Ok(page)
}
pub(super) fn native_success(body: &[u8]) -> Result<String, DecodeError> {
    let root = response::root(body)?;
    let result = response::text(&root, "result")?;
    if result != "success" {
        return Err(DecodeError::Unsupported {
            field: "result",
            value: result.to_owned(),
        });
    }
    Ok(result.to_owned())
}
pub(super) fn configuration(
    scope: &v1::ExecutionAccountScope,
    instrument: Option<&v1::InstrumentIdentity>,
    body: &[u8],
    now: i64,
) -> Result<v1::DerivativesConfiguration, DecodeError> {
    let root = response::root(body)?;
    let mut custom_leverage = None;
    if let Some(instrument) = instrument {
        let meta = metadata(instrument).map_err(|_| DecodeError::IdentityMismatch)?;
        for row in response::array(&root, "leveragePreferences")? {
            let row = response::object(row, "leverage preference")?;
            if response::text(row, "symbol")? == meta.native_symbol {
                custom_leverage = Some(response::decimal_field(row, "maxLeverage")?);
            }
        }
    }
    let config = v1::DerivativesConfiguration {
        account_scope: Some(scope.clone()),
        margin_model: None,
        instrument: instrument.cloned(),
        custom_leverage,
        maximum_leverage: None,
        observed_at: Some(producer_timestamp_ms(now)),
    };
    config.validate_contract()?;
    Ok(config)
}

async fn execute_batch(
    c: KrakenExecutionContext<'_>,
    call: &ExecutionCall,
    plan: KrakenRestCall,
    now: i64,
) -> Result<ExecutionReply, DispatchFailure> {
    match call {
        ExecutionCall::CancelBatchOrders(r) => {
            for item in &r.items {
                ensure_kraken_selector_identity(
                    c.client,
                    c.authority,
                    c.order_ids,
                    c.caller,
                    c.account,
                    item.request.as_ref().expect("validated item"),
                    c.mutation,
                )
                .await?;
            }
        }
        ExecutionCall::EditBatchOrders(r) => {
            for item in &r.items {
                read_order(
                    &c,
                    item.request
                        .as_ref()
                        .expect("validated item")
                        .order
                        .as_ref()
                        .expect("validated selector"),
                    now,
                )
                .await?;
            }
        }
        _ => {}
    }
    let body = match send_kraken(
        c.client,
        c.authority,
        c.caller,
        c.account,
        &plan,
        c.mutation,
    )
    .await
    {
        Ok(body) => body,
        Err(error) => {
            if let Some(phase) = error.phase {
                let problem =
                    crate::venue::dispatch::private_failure_problem(read_failure(error.failure));
                return Ok(batch_transport_refusal(call, problem, phase, now));
            }
            return Err(error.failure);
        }
    };
    let root = match response::root(&body) {
        Ok(root) => root,
        Err(error) => {
            return Ok(batch_transport_refusal(
                call,
                dependency_problem(&error.to_string()),
                v1::TransportFailurePhase::UndecodableResponse,
                now,
            ))
        }
    };
    let spot = plan.endpoint().market_type() == v1::MarketType::Spot;
    if !matches!(call, ExecutionCall::CancelBatchOrders(_)) || !spot {
        if let Err(error) = batch_rows(&root, spot) {
            return Ok(batch_transport_refusal(
                call,
                dependency_problem(&error.to_string()),
                v1::TransportFailurePhase::UndecodableResponse,
                now,
            ));
        }
    }
    match call {
        ExecutionCall::PlaceBatchOrders(r) => {
            let spot = r.account_scope.as_ref().expect("validated scope").wallet
                == v1::WalletKind::Spot as i32;
            let rows = decoded(batch_rows(&root, spot), c.mutation)?;
            let mut item_results = Vec::new();
            for (index, item) in r.items.iter().enumerate() {
                let row = if spot {
                    rows.get(index)
                } else {
                    rows.iter().find(|row| {
                        row.get("order_tag").and_then(Value::as_str)
                            == Some(item.client_item_id.as_str())
                    })
                };
                let outcome = match row {
                    None => v1::batch_place_item_result::Outcome::TransportRefusal(missing_item()),
                    Some(row) => {
                        match batch_place_result(
                            item.request.as_ref().expect("validated item"),
                            row,
                            spot,
                            now,
                        ) {
                            Ok(mut result) => {
                                if let Some(v1::place_order_result::Outcome::Acknowledged(ack)) =
                                    &result.outcome
                                {
                                    if let Err(error) =
                                        observe_acknowledgement(c.order_ids, ack, c.mutation)
                                    {
                                        result.record_problem =
                                            Some(crate::venue::dispatch::private_failure_problem(
                                                read_failure(error),
                                            ));
                                    }
                                }
                                v1::batch_place_item_result::Outcome::Result(result)
                            }
                            Err(error) => v1::batch_place_item_result::Outcome::TransportRefusal(
                                decoded_item_refusal(error),
                            ),
                        }
                    }
                };
                item_results.push(v1::BatchPlaceItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            Ok(ExecutionReply::PlaceBatchOrders(
                v1::PlaceBatchOrdersResult {
                    outcome: Some(v1::place_batch_orders_result::Outcome::Batch(
                        v1::BatchPlaceSuccess {
                            account_scope: r.account_scope.clone(),
                            item_results,
                            native_batch_id: None,
                            observed_at: Some(producer_timestamp_ms(now)),
                        },
                    )),
                },
            ))
        }
        ExecutionCall::CancelBatchOrders(r) => {
            let spot = r.account_scope.as_ref().expect("validated scope").wallet
                == v1::WalletKind::Spot as i32;
            let rows = if spot {
                None
            } else {
                Some(decoded(batch_rows(&root, false), c.mutation)?)
            };
            let count_complete = if spot {
                let result = decoded(
                    response::object(
                        decoded(response::field(&root, "result"), c.mutation)?,
                        "result",
                    ),
                    c.mutation,
                )?;
                result
                    .get("count")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| decode_error(c.mutation, None))?
                    == r.items.len() as u64
            } else {
                true
            };
            let mut item_results = Vec::new();
            for item in &r.items {
                let selector = item
                    .request
                    .as_ref()
                    .expect("validated item")
                    .order
                    .as_ref()
                    .expect("validated selector");
                let native = rows.map(|rows| matching_batch_row(rows, selector));
                let outcome = if !count_complete || native == Some(None) {
                    v1::batch_cancel_item_result::Outcome::TransportRefusal(missing_item())
                } else if let Some(Some(row)) = native {
                    match response::text(row, "status") {
                        Err(error) => v1::batch_cancel_item_result::Outcome::TransportRefusal(
                            decoded_item_refusal(error),
                        ),
                        Ok(status) if status != "cancelled" => {
                            v1::batch_cancel_item_result::Outcome::Result(v1::CancelOrderResult {
                                outcome: Some(v1::cancel_order_result::Outcome::Failure(
                                    upstream_failure(status),
                                )),
                                ..Default::default()
                            })
                        }
                        Ok(_) => cancel_readback(&c, selector, now).await,
                    }
                } else {
                    cancel_readback(&c, selector, now).await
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
                            account_scope: r.account_scope.clone(),
                            item_results,
                            native_batch_id: None,
                            observed_at: Some(producer_timestamp_ms(now)),
                        },
                    )),
                },
            ))
        }
        ExecutionCall::EditBatchOrders(r) => {
            let rows = decoded(batch_rows(&root, false), c.mutation)?;
            let mut item_results = Vec::new();
            for item in &r.items {
                let request = item.request.as_ref().expect("validated item");
                let selector = request.order.as_ref().expect("validated selector");
                let row = matching_batch_row(rows, selector);
                let mut outcome = match row {
                    None => v1::batch_edit_item_result::Outcome::TransportRefusal(missing_item()),
                    Some(row) => match response::text(row, "status") {
                        Err(error) => v1::batch_edit_item_result::Outcome::TransportRefusal(
                            decoded_item_refusal(error),
                        ),
                        Ok(status) if status != "edited" => {
                            v1::batch_edit_item_result::Outcome::Result(v1::EditOrderResult {
                                outcome: Some(v1::edit_order_result::Outcome::Failure(Box::new(
                                    upstream_failure(status),
                                ))),
                                ..Default::default()
                            })
                        }
                        Ok(_) => {
                            let acknowledged = {
                                let ids = c.order_ids.lock().map_err(|_| {
                                    crate::venue::dispatch::dependency_failure(c.mutation)
                                })?;
                                batch_edit_ack(selector, row, &ids.client_order_ids, now)
                            };
                            match acknowledged {
                                Err(error) => {
                                    v1::batch_edit_item_result::Outcome::TransportRefusal(
                                        decoded_item_refusal(error),
                                    )
                                }
                                Ok(ack) => {
                                    let result = v1::EditOrderResult {
                                        outcome: Some(v1::edit_order_result::Outcome::Submitted(
                                            Box::new(ack),
                                        )),
                                        ..Default::default()
                                    };
                                    v1::batch_edit_item_result::Outcome::Result(result)
                                }
                            }
                        }
                    },
                };
                if let (Some(row), v1::batch_edit_item_result::Outcome::Result(result)) =
                    (row, &mut outcome)
                {
                    let facts = returned_order_facts(
                        selector.account_scope.as_ref().expect("validated scope"),
                        selector.instrument.as_ref().expect("validated instrument"),
                        row,
                        now,
                    );
                    result.identity_reads = facts.identity_reads;
                    result.refused_rows = facts.refused_rows;
                }
                item_results.push(v1::BatchEditItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            Ok(ExecutionReply::EditBatchOrders(v1::EditBatchOrdersResult {
                outcome: Some(v1::edit_batch_orders_result::Outcome::Batch(
                    v1::BatchEditSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results,
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            }))
        }
        _ => unreachable!("native batch call"),
    }
}
fn batch_transport_refusal(
    call: &ExecutionCall,
    problem: v1::Problem,
    phase: v1::TransportFailurePhase,
    now: i64,
) -> ExecutionReply {
    macro_rules! refused {
        ($r:ident, $item:ident, $module:ident, $success:ident, $result:ident, $result_module:ident, $reply:ident) => {
            ExecutionReply::$reply(v1::$result {
                outcome: Some(v1::$result_module::Outcome::Batch(v1::$success {
                    account_scope: $r.account_scope.clone(),
                    item_results: $r
                        .items
                        .iter()
                        .map(|item| v1::$item {
                            client_item_id: item.client_item_id.clone(),
                            outcome: Some(v1::$module::Outcome::TransportRefusal(
                                v1::BatchItemTransportRefusal {
                                    problem: Some(problem.clone()),
                                    phase: phase as i32,
                                },
                            )),
                        })
                        .collect(),
                    native_batch_id: None,
                    observed_at: Some(producer_timestamp_ms(now)),
                })),
            })
        };
    }
    match call {
        ExecutionCall::PlaceBatchOrders(r) => refused!(
            r,
            BatchPlaceItemResult,
            batch_place_item_result,
            BatchPlaceSuccess,
            PlaceBatchOrdersResult,
            place_batch_orders_result,
            PlaceBatchOrders
        ),
        ExecutionCall::CancelBatchOrders(r) => refused!(
            r,
            BatchCancelItemResult,
            batch_cancel_item_result,
            BatchCancelSuccess,
            CancelBatchOrdersResult,
            cancel_batch_orders_result,
            CancelBatchOrders
        ),
        ExecutionCall::EditBatchOrders(r) => refused!(
            r,
            BatchEditItemResult,
            batch_edit_item_result,
            BatchEditSuccess,
            EditBatchOrdersResult,
            edit_batch_orders_result,
            EditBatchOrders
        ),
        _ => unreachable!("native batch call"),
    }
}
