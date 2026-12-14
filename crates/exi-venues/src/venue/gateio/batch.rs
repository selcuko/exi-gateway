use super::execution::{edit_body, failed, order_body, selector, Execution};
use super::protocol::{self as p, Error};
use super::response as r;
use super::rest::Plan;
use crate::venue::language::{
    invalid_problem, CallScope, DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch,
};
use crate::venue::{dispatch, RawObject};
use exi_contract::v1;
use reqwest::Method;
use serde_json::json;

pub fn validate_place(r: &v1::PlaceBatchOrdersRequest) -> Result<(), v1::Problem> {
    let spot = r.account_scope.as_ref().expect("typed scope").wallet == v1::WalletKind::Spot as i32;
    let mut pairs = std::collections::BTreeMap::new();
    for item in &r.items {
        let request = item.request.as_ref().expect("typed item");
        order_body(request).map_err(|e| crate::venue::dispatch::validation_problem(&e))?;
        *pairs
            .entry(
                request
                    .instrument
                    .as_ref()
                    .expect("typed instrument")
                    .venue_symbol
                    .clone(),
            )
            .or_insert(0) += 1;
    }
    if (spot && (pairs.len() > 4 || pairs.values().any(|&n| n > 10)))
        || (!spot && r.items.len() > 10)
    {
        return Err(invalid_problem("Gate native batch placement accepts four spot pairs with ten orders per pair, or ten perpetual orders"));
    }
    Ok(())
}
pub fn validate_cancel(r: &v1::CancelBatchOrdersRequest) -> Result<(), v1::Problem> {
    if r.items.len() > 20 {
        return Err(invalid_problem(
            "Gate native batch cancellation accepts twenty orders",
        ));
    }
    for item in &r.items {
        selector(
            item.request
                .as_ref()
                .expect("typed item")
                .order
                .as_ref()
                .expect("typed selector"),
        )
        .map_err(|e| crate::venue::dispatch::validation_problem(&e))?;
    }
    Ok(())
}
pub fn validate_edit(r: &v1::EditBatchOrdersRequest) -> Result<(), v1::Problem> {
    let spot = r.account_scope.as_ref().expect("typed scope").wallet == v1::WalletKind::Spot as i32;
    if r.items.len() > if spot { 5 } else { 10 } {
        return Err(invalid_problem(
            "Gate native batch amendment accepts five spot or ten perpetual orders",
        ));
    }
    for item in &r.items {
        edit_body(item.request.as_ref().expect("typed item"))
            .map_err(|e| crate::venue::dispatch::validation_problem(&e))?;
    }
    Ok(())
}

fn refusal(problem: v1::Problem, phase: i32) -> v1::BatchItemTransportRefusal {
    v1::BatchItemTransportRefusal {
        problem: Some(problem),
        phase,
    }
}
fn item_failure(
    row: &RawObject,
    mutation: Option<MutationDispatch>,
    futures: bool,
) -> Result<Option<v1::OperationFailure>, DispatchFailure> {
    if p::read::<bool>(row, "succeeded").map_err(|e| dispatch::decode_error(mutation, Some(&e)))? {
        return Ok(None);
    }
    let label = p::optional::<String>(row, "label")
        .map_err(|e| dispatch::decode_error(mutation, Some(&e)))?;
    let detail = p::optional::<String>(row, if futures { "detail" } else { "message" })
        .map_err(|e| dispatch::decode_error(mutation, Some(&e)))?
        .unwrap_or_else(|| label.clone().unwrap_or_default());
    Ok(Some(dispatch::read_failure(
        dispatch::classify_venue_failure(
            detail,
            label
                .as_deref()
                .map(super::rest::failure_kind)
                .unwrap_or(dispatch::VenueFailureKind::TerminalUpstream),
            None,
            false,
            mutation,
        ),
    )))
}

pub async fn execute(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
    mutation: Option<MutationDispatch>,
) -> Result<ExecutionReply, DispatchFailure> {
    let failed = failed(call.operation());
    match call {
        ExecutionCall::PlaceBatchOrders(request) => {
            let scope = request.account_scope.as_ref().expect("typed scope");
            let spot = scope.wallet == v1::WalletKind::Spot as i32;
            let bodies = request
                .items
                .iter()
                .map(|i| order_body(i.request.as_ref().expect("typed item")))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| failed(e, None))?;
            let mut plan = Plan::write(
                if spot {
                    v1::MarketType::Spot
                } else {
                    v1::MarketType::Futures
                },
                Method::POST,
                if spot {
                    "/api/v4/spot/batch_orders"
                } else {
                    "/api/v4/futures/usdt/batch_orders"
                },
                Some(json!(bodies)),
            );
            plan.weight = request.items.len() as u32;
            let (rows, transport) = response(execution, caller, account, &plan, mutation).await?;
            let mut item_results = Vec::new();
            for (index, item) in request.items.iter().enumerate() {
                let outcome = if let Some((problem, phase)) = &transport {
                    v1::batch_place_item_result::Outcome::TransportRefusal(refusal(
                        problem.clone(),
                        *phase,
                    ))
                } else if rows.len() != request.items.len() {
                    v1::batch_place_item_result::Outcome::TransportRefusal(refusal(
                        crate::venue::language::dependency_problem(
                            "Gate batch response omitted item correlation",
                        ),
                        v1::TransportFailurePhase::UndecodableResponse as i32,
                    ))
                } else {
                    let result = (|| -> Result<_, DispatchFailure> {
                        let row = rows[index]
                            .as_ref()
                            .map_err(|e| dispatch::decode_error(mutation, Some(e)))?;
                        let result = if let Some(failure) = item_failure(row, mutation, !spot)? {
                            v1::PlaceOrderResult {
                                outcome: Some(v1::place_order_result::Outcome::Failure(
                                    failure.into(),
                                )),
                                ..Default::default()
                            }
                        } else {
                            let order =
                                r::order(row, scope, plan.market, &execution.namespaces, &mut None)
                                    .map_err(|e| failed(e, mutation))?;
                            if order
                                .order
                                .as_ref()
                                .and_then(|o| o.client_order_id.as_deref())
                                != Some(
                                    item.request
                                        .as_ref()
                                        .expect("item")
                                        .client_order_id
                                        .as_str(),
                                )
                            {
                                return Err(failed(
                                    Error::Field("batch client ID correlation"),
                                    mutation,
                                ));
                            }
                            v1::PlaceOrderResult {
                                outcome: Some(v1::place_order_result::Outcome::Accepted(
                                    order.into(),
                                )),
                                ..Default::default()
                            }
                        };
                        Ok(result)
                    })();
                    match result {
                        Ok(result) => v1::batch_place_item_result::Outcome::Result(result),
                        Err(failure) => {
                            v1::batch_place_item_result::Outcome::TransportRefusal(refusal(
                                dispatch::private_failure_problem(dispatch::read_failure(failure)),
                                v1::TransportFailurePhase::UndecodableResponse as i32,
                            ))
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
                            account_scope: Some(scope.clone()),
                            item_results,
                            native_batch_id: None,
                            observed_at: Some(p::observed()),
                        },
                    )),
                },
            ))
        }
        ExecutionCall::CancelBatchOrders(request) => {
            let scope = request.account_scope.as_ref().expect("typed scope");
            let spot = scope.wallet == v1::WalletKind::Spot as i32;
            let bodies = request
                .items
                .iter()
                .map(|i| {
                    let (native, id) = selector(
                        i.request
                            .as_ref()
                            .expect("typed item")
                            .order
                            .as_ref()
                            .expect("selector"),
                    )?;
                    Ok(if spot {
                        json!({"currency_pair":native.native_symbol,"id":id,"account":"spot"})
                    } else {
                        json!(id)
                    })
                })
                .collect::<Result<Vec<_>, Error>>()
                .map_err(|e| failed(e, None))?;
            let mut plan = Plan::write(
                if spot {
                    v1::MarketType::Spot
                } else {
                    v1::MarketType::Futures
                },
                Method::POST,
                if spot {
                    "/api/v4/spot/cancel_batch_orders"
                } else {
                    "/api/v4/futures/usdt/batch_cancel_orders"
                },
                Some(json!(bodies)),
            );
            plan.weight = request.items.len() as u32;
            let (rows, transport) = response(execution, caller, account, &plan, mutation).await?;
            let mut item_results = Vec::new();
            for item in &request.items {
                let order = item
                    .request
                    .as_ref()
                    .expect("item")
                    .order
                    .as_ref()
                    .expect("selector");
                let (_, id) = selector(order).map_err(|e| failed(e, None))?;
                let row = rows
                    .iter()
                    .filter_map(|row| row.as_ref().ok())
                    .find(|row| p::text(row, "id").is_ok_and(|native| native == id));
                let outcome = if let Some((problem, phase)) = &transport {
                    v1::batch_cancel_item_result::Outcome::TransportRefusal(refusal(
                        problem.clone(),
                        *phase,
                    ))
                } else if let Some(row) = row {
                    let result = (|| -> Result<_, DispatchFailure> {
                        let result = if let Some(failure) = item_failure(row, mutation, false)? {
                            v1::CancelOrderResult {
                                outcome: Some(v1::cancel_order_result::Outcome::Failure(failure)),
                                ..Default::default()
                            }
                        } else if spot {
                            dispatch::canceled_order_result(
                                r::order(row, scope, plan.market, &execution.namespaces, &mut None)
                                    .map_err(|e| failed(e, mutation))?,
                            )
                        } else {
                            v1::CancelOrderResult {
                                outcome: Some(v1::cancel_order_result::Outcome::Submitted(
                                    Box::new(v1::CancelSubmissionAcknowledgement {
                                        order: Some(order.clone()),
                                        venue_status: None,
                                        observed_at: Some(p::observed()),
                                        source_time: None,
                                    }),
                                )),
                                ..Default::default()
                            }
                        };
                        Ok(result)
                    })();
                    match result {
                        Ok(result) => v1::batch_cancel_item_result::Outcome::Result(result),
                        Err(failure) => {
                            v1::batch_cancel_item_result::Outcome::TransportRefusal(refusal(
                                dispatch::private_failure_problem(dispatch::read_failure(failure)),
                                v1::TransportFailurePhase::UndecodableResponse as i32,
                            ))
                        }
                    }
                } else {
                    v1::batch_cancel_item_result::Outcome::TransportRefusal(refusal(
                        crate::venue::language::dependency_problem(
                            "Gate batch cancellation omitted this native ID",
                        ),
                        v1::TransportFailurePhase::UndecodableResponse as i32,
                    ))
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
                            account_scope: Some(scope.clone()),
                            item_results,
                            native_batch_id: None,
                            observed_at: Some(p::observed()),
                        },
                    )),
                },
            ))
        }
        ExecutionCall::EditBatchOrders(request) => {
            let scope = request.account_scope.as_ref().expect("typed scope");
            let spot = scope.wallet == v1::WalletKind::Spot as i32;
            let mut bodies = Vec::new();
            for item in &request.items {
                let request = item.request.as_ref().expect("item");
                let order = request.order.as_ref().expect("selector");
                let (native, id) = selector(order).map_err(|e| failed(e, None))?;
                let mut body = edit_body(request).map_err(|e| failed(e, None))?;
                if spot {
                    body["currency_pair"] = json!(native.native_symbol);
                    body["account"] = json!("spot");
                    body["order_id"] = json!(id);
                } else {
                    let old = execution
                        .order_operation(caller, account, order, Method::GET, None, None)
                        .await?;
                    if old.side == Some(v1::OrderSide::Sell as i32) {
                        body["size"] =
                            json!(format!("-{}", body["size"].as_str().expect("size string")));
                    }
                    body["order_id"] = json!(id);
                }
                bodies.push(body);
            }
            let mut plan = Plan::write(
                if spot {
                    v1::MarketType::Spot
                } else {
                    v1::MarketType::Futures
                },
                Method::POST,
                if spot {
                    "/api/v4/spot/amend_batch_orders"
                } else {
                    "/api/v4/futures/usdt/batch_amend_orders"
                },
                Some(json!(bodies)),
            );
            plan.weight = request.items.len() as u32;
            let (rows, transport) = response(execution, caller, account, &plan, mutation).await?;
            let mut item_results = Vec::new();
            for (index, item) in request.items.iter().enumerate() {
                let outcome = if let Some((problem, phase)) = &transport {
                    v1::batch_edit_item_result::Outcome::TransportRefusal(refusal(
                        problem.clone(),
                        *phase,
                    ))
                } else if rows.len() != request.items.len() {
                    v1::batch_edit_item_result::Outcome::TransportRefusal(refusal(
                        crate::venue::language::dependency_problem(
                            "Gate batch amendment omitted item correlation",
                        ),
                        v1::TransportFailurePhase::UndecodableResponse as i32,
                    ))
                } else {
                    let result = (|| -> Result<_, DispatchFailure> {
                        let row = rows[index]
                            .as_ref()
                            .map_err(|e| dispatch::decode_error(mutation, Some(e)))?;
                        let result = if let Some(failure) = item_failure(row, mutation, !spot)? {
                            v1::EditOrderResult {
                                outcome: Some(v1::edit_order_result::Outcome::Failure(
                                    failure.into(),
                                )),
                                ..Default::default()
                            }
                        } else {
                            v1::EditOrderResult {
                                outcome: Some(v1::edit_order_result::Outcome::ObservedOrder(
                                    r::order(
                                        row,
                                        scope,
                                        plan.market,
                                        &execution.namespaces,
                                        &mut None,
                                    )
                                    .map_err(|e| failed(e, mutation))?
                                    .into(),
                                )),
                                ..Default::default()
                            }
                        };
                        Ok(result)
                    })();
                    match result {
                        Ok(result) => v1::batch_edit_item_result::Outcome::Result(result),
                        Err(failure) => {
                            v1::batch_edit_item_result::Outcome::TransportRefusal(refusal(
                                dispatch::private_failure_problem(dispatch::read_failure(failure)),
                                v1::TransportFailurePhase::UndecodableResponse as i32,
                            ))
                        }
                    }
                };
                item_results.push(v1::BatchEditItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            Ok(ExecutionReply::EditBatchOrders(v1::EditBatchOrdersResult {
                outcome: Some(v1::edit_batch_orders_result::Outcome::Batch(
                    v1::BatchEditSuccess {
                        account_scope: Some(scope.clone()),
                        item_results,
                        native_batch_id: None,
                        observed_at: Some(p::observed()),
                    },
                )),
            }))
        }
        _ => unreachable!("native batch call"),
    }
}

async fn response(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    plan: &Plan,
    mutation: Option<MutationDispatch>,
) -> Result<(Vec<Result<RawObject, Error>>, Option<(v1::Problem, i32)>), DispatchFailure> {
    match execution
        .client
        .send_with_phase(caller, account, plan, mutation)
        .await
    {
        Ok(body) => match p::decode::<Vec<Box<serde_json::value::RawValue>>>(&body) {
            Ok(rows) => Ok((
                rows.iter()
                    .map(|row| p::decode(row.get().as_bytes()))
                    .collect(),
                None,
            )),
            Err(e) => Ok((
                vec![],
                Some((
                    crate::venue::language::dependency_problem(&e.to_string()),
                    v1::TransportFailurePhase::UndecodableResponse as i32,
                )),
            )),
        },
        Err(e) => {
            if let Some(phase) = e.phase {
                Ok((
                    vec![],
                    Some((
                        dispatch::private_failure_problem(dispatch::read_failure(e.failure)),
                        phase,
                    )),
                ))
            } else {
                Err(e.failure)
            }
        }
    }
}
