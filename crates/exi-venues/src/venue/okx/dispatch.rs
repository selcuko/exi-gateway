//! OKX's execution calls, native replies and failure classification.

use crate::venue::dispatch::cancel_replace_acknowledged;
use std::time::Duration;

use exi_contract::v1;

use super::catalog::decode_instrument_rules;
use super::{
    native_instrument, OkxExecutionCodec, OkxExecutionResponseDecoder, OkxFailureKind,
    OkxRestClient, OkxRestClientError,
};
use crate::config_types::VenueConfig;
use crate::namespaces::Namespaces;
use crate::rest_authority::{AuthenticatedTransportRequestKind, RestAuthority, RestOrigin};
use crate::scheduler::RestWorkClass;
use crate::venue::dispatch::{
    caller_deadline_failure, cancel_all_reply, cancel_leg_result, cancel_replace_observation,
    cancel_replace_reply, decode_error, dependency_failure, now_ms, order_state_is_terminal,
    plan_error, plan_failure, post_acceptance_failure, producer_timestamp_ms, read_failure,
    rest_authority_failure, transport_failure, AuthenticatedFillHistory,
    AuthenticatedHistoryExhaustion, AuthenticatedHistoryUnprovableReason,
};
use crate::venue::error_chain;
use crate::venue::execution_seam::{
    ExecutionBuildError, ExecutionConstraintValues, KeyStatement, ProjectionWallets,
    ResyncInstruments, VenueExecution, VenueFuture,
};
use crate::venue::language::{
    invalid_problem, terminal_failure, unsupported_failure, upstream_problem, CallScope,
    DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch,
};

use crate::venue::paging::{page_history, HistoryPage};

pub fn validate_okx(call: &ExecutionCall) -> Result<(), v1::Problem> {
    super::orders::validate(call).map_err(|e| {
        crate::venue::dispatch::private_failure_problem(crate::venue::dispatch::read_failure(e))
    })?;
    let result = match call {
        ExecutionCall::PlaceOrder(request) => OkxExecutionCodec::place_order(request).map(drop),
        ExecutionCall::CancelOrder(request) => OkxExecutionCodec::cancel_order(request).map(drop),
        ExecutionCall::CancelAllOrders(request) => {
            OkxExecutionCodec::cancel_all_orders(request).map(drop)
        }
        ExecutionCall::CancelReplaceOrder(request) => {
            OkxExecutionCodec::get_cancel_replace_original(request).map(drop)
        }
        ExecutionCall::GetOrder(request) => OkxExecutionCodec::get_order(request).map(drop),
        ExecutionCall::GetOpenOrders(request) => {
            OkxExecutionCodec::get_open_orders(request).map(drop)
        }
        ExecutionCall::GetAccountSnapshot(request) => {
            OkxExecutionCodec::get_account_snapshot(request).map(drop)
        }
        ExecutionCall::GetBalances(request) => OkxExecutionCodec::get_balances(request).map(drop),
        ExecutionCall::GetPositions(request) => OkxExecutionCodec::get_positions(request).map(drop),
        ExecutionCall::GetFills(request) => OkxExecutionCodec::get_fills(request).map(drop),
        ExecutionCall::GetFundingIncome(request) => {
            OkxExecutionCodec::get_funding_income_page(request, None).map(drop)
        }
        ExecutionCall::GetFeeRates(request) => OkxExecutionCodec::get_fee_rates(request).map(drop),
        ExecutionCall::Transfer(request) => OkxExecutionCodec::transfer(request).map(drop),
        ExecutionCall::GetTransfer(request) => OkxExecutionCodec::get_transfer(request).map(drop),
        ExecutionCall::GetExternalTransfers(request) => {
            OkxExecutionCodec::get_external_transfer_page(
                request,
                request
                    .kind
                    .and_then(|value| v1::ExternalTransferKind::try_from(value).ok())
                    .unwrap_or(v1::ExternalTransferKind::Deposit),
                None,
            )
            .map(drop)
        }
        // These operations are deliberately admitted to dispatch so the OKX
        // adapter returns the shared typed UnsupportedFailure rather than
        // misclassifying an unsupported product as an invalid request.
        ExecutionCall::MutateLoan(_)
        | ExecutionCall::GetBorrowCapacity(_)
        | ExecutionCall::GetBorrowInterest(_)
        | ExecutionCall::GetNextBorrowRate(_)
        | ExecutionCall::EditOrder(_)
        | ExecutionCall::GetDerivativesConfiguration(_)
        | ExecutionCall::SetLeverage(_)
        | ExecutionCall::SetMarginModel(_)
        | ExecutionCall::GetLeverageBrackets(_) => Ok(()),
        _ => Ok(()),
    };
    result.map_err(|error| crate::venue::dispatch::validation_problem(&error))
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_okx(
    client: &OkxRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: (&v1::AccountIdentity, &str),
    call: &ExecutionCall,
    mutation: Option<MutationDispatch>,
    fill_history: &mut Option<AuthenticatedFillHistory>,
    namespaces: &Namespaces,
) -> Result<ExecutionReply, DispatchFailure> {
    let (account, venue_account_id) = account;
    let now = now_ms(mutation)?;
    if let Some(reply) =
        super::orders::execute(client, authority, caller, account, call, mutation).await?
    {
        return Ok(reply);
    }
    if let Some(reply) =
        super::account_history::execute(client, authority, caller, account, call, now, namespaces)
            .await?
    {
        return Ok(reply);
    }

    match call {
        ExecutionCall::GetDerivativesConfiguration(_)
        | ExecutionCall::SetLeverage(_)
        | ExecutionCall::SetMarginModel(_)
        | ExecutionCall::GetLeverageBrackets(_) => Err(DispatchFailure::operation(
            unsupported_failure(call.operation(), "operation is not declared for this venue"),
        )),
        ExecutionCall::PlaceOrder(request) => {
            let plan = OkxExecutionCodec::place_order(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body = send_okx(client, authority, caller, account, &plan, mutation).await?;
            let acknowledged =
                OkxExecutionResponseDecoder::decode_order_acknowledgement(request, &body, now)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::PlaceOrder(v1::PlaceOrderResult {
                fills: Vec::new(),
                refused_rows: Vec::new(),
                outcome: Some(v1::place_order_result::Outcome::Acknowledged(Box::new(
                    acknowledged,
                ))),

                identity_reads: Vec::new(),
                record_problem: None,
            }))
        }
        ExecutionCall::CancelOrder(request) => {
            let order =
                okx_cancel(client, authority, caller, account, request, mutation, now).await?;
            Ok(ExecutionReply::CancelOrder(v1::CancelOrderResult {
                outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                    v1::CancelOrderSuccess { order: Some(order) },
                ))),

                identity_reads: Vec::new(),
                record_problem: None,
            }))
        }
        ExecutionCall::CancelAllOrders(request) => {
            let open_request = v1::GetOpenOrdersRequest {
                context: Some(v1::ReadContext {
                    namespace: None,
                    whole_account: true,
                    venue_fresh: None,
                    context: caller.execution_context().cloned().map(Box::new),
                }),
                account_scope: request.account_scope.clone(),
                instrument: request.instrument.clone(),
            };
            let selectors = page_history(
                super::declaration::DECLARATION.history_paging,
                caller,
                None::<String>,
                Vec::new(),
                |after: Option<String>, mut selectors: Vec<_>| {
                    let open_request = &open_request;
                    async move {
                        let pending_plan =
                            OkxExecutionCodec::cancel_all_orders_page(request, after.as_deref())
                                .map_err(|error| plan_failure(&error, None))?;
                        let pending_body =
                            send_okx(client, authority, caller, account, &pending_plan, None)
                                .await?;
                        let page = OkxExecutionResponseDecoder::decode_open_order_selectors(
                            open_request,
                            &pending_body,
                        )
                        .map_err(|error| decode_error(None, Some(&error)))?;
                        let page_len = page.len();
                        selectors.extend(page);
                        if page_len < 100 {
                            return Ok(HistoryPage {
                                state: selectors,
                                next: None,
                            });
                        }
                        let next =
                            OkxExecutionResponseDecoder::continuation_id(&pending_body, "ordId")
                                .map_err(|error| decode_error(None, Some(&error)))?
                                .ok_or_else(|| dependency_failure(None))?;

                        Ok(HistoryPage {
                            state: selectors,
                            next: Some(Some(next)),
                        })
                    }
                },
            )
            .await?;
            // OKX has no cancel-all: every listed order gets its own cancel,
            // and each cancel's answer is reported.
            let mut results = Vec::with_capacity(selectors.len());
            for selector in selectors {
                let cancel = v1::CancelOrderRequest {
                    mutation: request.mutation.clone(),
                    order: Some(selector),
                };
                let outcome =
                    okx_cancel(client, authority, caller, account, &cancel, mutation, now).await;
                results.push(cancel_leg_result(outcome));
            }
            Ok(cancel_all_reply(results, now))
        }
        ExecutionCall::CancelReplaceOrder(request) => {
            let original_plan = OkxExecutionCodec::get_cancel_replace_original(request)
                .map_err(|error| plan_failure(&error, None))?;
            let original_body =
                send_okx(client, authority, caller, account, &original_plan, None).await?;
            let selector = request
                .canceled_order
                .as_ref()
                .ok_or_else(|| plan_error("cancel-replace selector is missing".to_owned(), None))?;
            let query =
                crate::venue::dispatch::order_query(selector.clone(), caller.execution_context());
            let original =
                OkxExecutionResponseDecoder::decode_order_response(&query, &original_body, now)
                    .map_err(|error| decode_error(None, Some(&error)))?;
            if original.side != Some(request.replacement_side)
                || original.order_type != Some(v1::OrderType::Limit as i32)
            {
                return Err(plan_error(
                    "OKX cancel-replace requires the replacement side and limit type to match the original order"
                        .to_owned(),
                    None,
                ));
            }
            let margin_mode = OkxExecutionResponseDecoder::decode_order_margin_mode(&original_body)
                .map_err(|error| decode_error(None, Some(&error)))?;
            let original_reference = original
                .order
                .clone()
                .ok_or_else(|| decode_error(None, None))?;
            if order_state_is_terminal(original.state) {
                let replaced = cancel_replace_observation(
                    Some(original),
                    v1::CancelReplaceLegStatus::Failure,
                    None,
                    v1::CancelReplaceLegStatus::NotAttempted,
                );
                return Ok(cancel_replace_reply(replaced));
            }
            let cancel_request = v1::CancelOrderRequest {
                mutation: request.mutation.clone(),
                order: Some(selector.clone()),
            };
            let cancel_plan = OkxExecutionCodec::cancel_order(&cancel_request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let cancel_body =
                match send_okx(client, authority, caller, account, &cancel_plan, mutation).await {
                    Ok(body) => body,
                    Err(DispatchFailure::Ambiguous(_)) | Err(_) => {
                        return Ok(cancel_replace_reply(cancel_replace_observation(
                            None,
                            v1::CancelReplaceLegStatus::Failure,
                            None,
                            v1::CancelReplaceLegStatus::NotAttempted,
                        )));
                    }
                };
            if OkxExecutionResponseDecoder::decode_cancel_order(&cancel_request, &cancel_body, now)
                .is_err()
            {
                return Ok(cancel_replace_reply(cancel_replace_observation(
                    None,
                    v1::CancelReplaceLegStatus::Failure,
                    None,
                    v1::CancelReplaceLegStatus::NotAttempted,
                )));
            }
            let canceled_body =
                match send_okx(client, authority, caller, account, &original_plan, None).await {
                    Ok(body) => body,
                    Err(_) => {
                        return Ok(cancel_replace_reply(cancel_replace_observation(
                            None,
                            v1::CancelReplaceLegStatus::Failure,
                            None,
                            v1::CancelReplaceLegStatus::NotAttempted,
                        )));
                    }
                };
            let canceled = match OkxExecutionResponseDecoder::decode_order_response(
                &query,
                &canceled_body,
                now,
            ) {
                Ok(order) => order,
                Err(_) => {
                    return Ok(cancel_replace_reply(cancel_replace_observation(
                        None,
                        v1::CancelReplaceLegStatus::Failure,
                        None,
                        v1::CancelReplaceLegStatus::NotAttempted,
                    )));
                }
            };
            if !order_state_is_terminal(canceled.state)
                || canceled.terminal_reason != Some(v1::TerminalOrderReason::Canceled as i32)
            {
                return Ok(cancel_replace_reply(cancel_replace_observation(
                    Some(canceled),
                    v1::CancelReplaceLegStatus::Failure,
                    None,
                    v1::CancelReplaceLegStatus::NotAttempted,
                )));
            }
            let replacement = v1::PlaceOrderRequest {
                mutation: request.mutation.clone(),
                account_scope: original_reference.account_scope.clone(),
                instrument: original_reference.instrument.clone(),
                side: request.replacement_side,
                order_type: v1::OrderType::Limit as i32,
                size: request.replacement_size.clone(),
                price: request.replacement_price.clone(),
                execution_constraint: original.execution_constraint,
                reduce_only: original.reduce_only.ok_or_else(|| {
                    DispatchFailure::operation(terminal_failure(invalid_problem(
                        "OKX cancel-replace target reports no reduce-only flag",
                    )))
                })?,
                position_side: original.position_side.ok_or_else(|| {
                    DispatchFailure::operation(terminal_failure(invalid_problem(
                        "OKX cancel-replace target reports no position side",
                    )))
                })?,
                margin_side_effect: v1::MarginSideEffect::None as i32,
                client_order_id: request.replacement_client_order_id.clone(),
                risk_reducing_exit: None,
                margin_mode: margin_mode as i32,
                read_back: false,
            };
            let replacement_plan = OkxExecutionCodec::place_order(&replacement)
                .map_err(|error| post_acceptance_failure(plan_failure(&error, None), &mutation))?;
            let replacement_body = match send_okx(
                client,
                authority,
                caller,
                account,
                &replacement_plan,
                mutation,
            )
            .await
            {
                Ok(body) => body,
                Err(DispatchFailure::Ambiguous(problem)) => {
                    return Err(DispatchFailure::Ambiguous(problem));
                }
                Err(_) => {
                    let replaced = cancel_replace_observation(
                        Some(canceled),
                        v1::CancelReplaceLegStatus::Success,
                        None,
                        v1::CancelReplaceLegStatus::Failure,
                    );
                    return Ok(cancel_replace_reply(replaced));
                }
            };
            let acknowledged = OkxExecutionResponseDecoder::decode_order_acknowledgement(
                &replacement,
                &replacement_body,
                now,
            )
            .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(cancel_replace_reply(cancel_replace_acknowledged(
                canceled,
                acknowledged,
            )))
        }
        ExecutionCall::GetOrder(request) => {
            let plan = OkxExecutionCodec::get_order(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_okx(client, authority, caller, account, &plan, None).await?;
            let order = OkxExecutionResponseDecoder::decode_order_response(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetOrder(v1::GetOrderResult {
                outcome: Some(v1::get_order_result::Outcome::Order(Box::new(order))),

                record_problem: None,
            }))
        }
        ExecutionCall::GetOpenOrders(request) => {
            let (mut orders, refused_rows) = page_history(
                super::declaration::DECLARATION.history_paging,
                caller,
                None::<String>,
                (Vec::new(), Vec::new()),
                |after: Option<String>, (mut orders, mut refused_rows): (Vec<_>, Vec<_>)| async move {
                    let plan = OkxExecutionCodec::get_open_orders_page(request, after.as_deref())
                        .map_err(|error| plan_failure(&error, None))?;
                    let body = send_okx(client, authority, caller, account, &plan, None).await?;
                    let page = OkxExecutionResponseDecoder::decode_open_orders(request, &body, now)
                        .map_err(|error| decode_error(None, Some(&error)))?;
                    let page_len = OkxExecutionResponseDecoder::row_count(&body)
                        .map_err(|error| decode_error(None, Some(&error)))?;
                    orders.extend(page.orders);
                    refused_rows.extend(page.refused_rows);
                    if page_len < 100 {
                        return Ok(HistoryPage {
                            state: (orders, refused_rows),
                            next: None,
                        });
                    }
                    let next = OkxExecutionResponseDecoder::continuation_id(&body, "ordId")
                        .map_err(|error| decode_error(None, Some(&error)))?
                        .ok_or_else(|| dependency_failure(None))?;

                    Ok(HistoryPage {
                        state: (orders, refused_rows),
                        next: Some(Some(next)),
                    })
                },
            )
            .await?;
            orders.sort_by(|left, right| {
                left.source_time
                    .as_ref()
                    .map(|time| time.epoch_value)
                    .cmp(&right.source_time.as_ref().map(|time| time.epoch_value))
                    .then_with(|| {
                        left.order
                            .as_ref()
                            .and_then(|order| order.exchange_order_id.as_ref())
                            .cmp(
                                &right
                                    .order
                                    .as_ref()
                                    .and_then(|order| order.exchange_order_id.as_ref()),
                            )
                    })
            });
            let batch = v1::OrderRecordBatch {
                orders,
                observed_at: Some(producer_timestamp_ms(now)),

                freshness: None,
                refused_rows,
            };
            Ok(ExecutionReply::GetOpenOrders(v1::GetOpenOrdersResult {
                outcome: Some(v1::get_open_orders_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetAccountSnapshot(request) => {
            let balance_plan = OkxExecutionCodec::get_account_snapshot(request)
                .map_err(|error| plan_failure(&error, None))?;
            let balance_body =
                send_okx(client, authority, caller, account, &balance_plan, None).await?;
            let config_plan = OkxExecutionCodec::get_account_config();
            let config_body =
                send_okx(client, authority, caller, account, &config_plan, None).await?;
            let config = OkxExecutionResponseDecoder::decode_account_configuration(&config_body)
                .map_err(|error| decode_error(None, Some(&error)))?;
            if config.account_uid != venue_account_id {
                return Err(decode_error(None, None));
            }
            let snapshot = OkxExecutionResponseDecoder::decode_account_snapshot(
                request,
                &balance_body,
                v1::AccountPermissions {
                    trading_enabled: Some(config.trading_enabled),
                    borrowing_enabled: None,
                    transfer_in_enabled: Some(config.transfer_enabled),
                    transfer_out_enabled: Some(config.transfer_enabled),
                },
                now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetAccountSnapshot(
                v1::GetAccountSnapshotResult {
                    outcome: Some(v1::get_account_snapshot_result::Outcome::Snapshot(
                        Box::new(snapshot),
                    )),
                },
            ))
        }
        ExecutionCall::GetBalances(request) => {
            let plan = OkxExecutionCodec::get_balances(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_okx(client, authority, caller, account, &plan, None).await?;
            let batch = OkxExecutionResponseDecoder::decode_balances(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetBalances(v1::GetBalancesResult {
                outcome: Some(v1::get_balances_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetPositions(request) => {
            let plan = OkxExecutionCodec::get_positions(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_okx(client, authority, caller, account, &plan, None).await?;
            let batch = OkxExecutionResponseDecoder::decode_positions(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetPositions(v1::GetPositionsResult {
                outcome: Some(v1::get_positions_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetFills(request) => {
            let plan = OkxExecutionCodec::get_fills(request)
                .map_err(|error| plan_failure(&error, None))?;
            let source_identity = plan.endpoint().path().to_owned();
            let body = send_okx(client, authority, caller, account, &plan, None).await?;
            let batch = OkxExecutionResponseDecoder::decode_fills(request, &body)
                .map_err(|error| decode_error(None, Some(&error)))?;
            let page_limit = request.limit.min(100) as usize;
            let page_len = OkxExecutionResponseDecoder::row_count(&body)
                .map_err(|error| decode_error(None, Some(&error)))?;
            let exhaustion = if page_len < page_limit {
                AuthenticatedHistoryExhaustion::Exhausted
            } else {
                OkxExecutionResponseDecoder::continuation_id(&body, "billId")
                    .map_err(|error| decode_error(None, Some(&error)))?
                    .map_or(
                        AuthenticatedHistoryExhaustion::Unprovable {
                            reason: AuthenticatedHistoryUnprovableReason::InvalidPageContract,
                        },
                        |continuation_token| AuthenticatedHistoryExhaustion::Continues {
                            continuation_token,
                        },
                    )
            };
            *fill_history = Some(AuthenticatedFillHistory {
                source_identity,
                page_count: 1,
                exhaustion,
            });
            Ok(ExecutionReply::GetFills(v1::GetFillsResult {
                outcome: Some(v1::get_fills_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetFundingIncome(request) => {
            let (mut records, refused_rows) = page_history(
                super::declaration::DECLARATION.history_paging,
                caller,
                None::<String>,
                (Vec::new(), Vec::new()),
                |after: Option<String>, (mut records, mut refused_rows): (Vec<_>, Vec<_>)| async move {
                    let plan =
                        OkxExecutionCodec::get_funding_income_page(request, after.as_deref())
                            .map_err(|error| plan_failure(&error, None))?;
                    let body = send_okx(client, authority, caller, account, &plan, None).await?;
                    let page =
                        OkxExecutionResponseDecoder::decode_funding_income_page(request, &body)
                            .map_err(|error| decode_error(None, Some(&error)))?;
                    let page_len = OkxExecutionResponseDecoder::row_count(&body)
                        .map_err(|error| decode_error(None, Some(&error)))?;
                    records.extend(page.records);
                    refused_rows.extend(page.refused_rows);
                    if page_len < 100 {
                        return Ok(HistoryPage {
                            state: (records, refused_rows),
                            next: None,
                        });
                    }
                    let next = OkxExecutionResponseDecoder::continuation_id(&body, "billId")
                        .map_err(|error| decode_error(None, Some(&error)))?
                        .ok_or_else(|| dependency_failure(None))?;

                    Ok(HistoryPage {
                        state: (records, refused_rows),
                        next: Some(Some(next)),
                    })
                },
            )
            .await?;
            records.sort_by(|left, right| {
                left.transact_time
                    .as_ref()
                    .map(|time| time.epoch_value)
                    .cmp(&right.transact_time.as_ref().map(|time| time.epoch_value))
                    .then_with(|| left.transaction_id.cmp(&right.transaction_id))
            });
            records.dedup_by(|left, right| {
                left.instrument == right.instrument
                    && left.income_type == right.income_type
                    && left.transaction_id == right.transaction_id
            });
            let batch = v1::FundingIncomeBatch {
                account_scope: request.account_scope.clone(),
                records,
                refused_rows,
            };
            Ok(ExecutionReply::GetFundingIncome(
                v1::GetFundingIncomeResult {
                    outcome: Some(v1::get_funding_income_result::Outcome::Batch(batch)),
                },
            ))
        }
        ExecutionCall::GetFeeRates(request) => {
            let plan = OkxExecutionCodec::get_fee_rates(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_okx(client, authority, caller, account, &plan, None).await?;
            let snapshot = OkxExecutionResponseDecoder::decode_fee_rates(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
                outcome: Some(v1::get_fee_rates_result::Outcome::Snapshot(Box::new(
                    snapshot,
                ))),
            }))
        }
        ExecutionCall::Transfer(request) => {
            let plan = OkxExecutionCodec::transfer(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body = send_okx(client, authority, caller, account, &plan, mutation).await?;
            let accepted_transfer =
                OkxExecutionResponseDecoder::decode_transfer(request, &body, now)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::Transfer(v1::TransferResult {
                outcome: Some(v1::transfer_result::Outcome::Transfer(accepted_transfer)),

                record_problem: None,
            }))
        }
        ExecutionCall::GetExternalTransfers(request) => {
            let kinds = match request.kind {
                Some(value) => vec![v1::ExternalTransferKind::try_from(value)
                    .map_err(|_| plan_error("unknown external transfer kind".to_owned(), None))?],
                None => vec![
                    v1::ExternalTransferKind::Deposit,
                    v1::ExternalTransferKind::Withdrawal,
                ],
            };
            let mut read = (Vec::new(), Vec::new());
            for kind in kinds {
                read = page_history(
                    super::declaration::DECLARATION.history_paging,
                    caller,
                    None::<String>,
                    read,
                    |after: Option<String>, (mut transfers, mut refused_rows): (Vec<_>, Vec<_>)| async move {
                        let plan = OkxExecutionCodec::get_external_transfer_page(
                            request,
                            kind,
                            after.as_deref(),
                        )
                        .map_err(|error| plan_failure(&error, None))?;
                        let body =
                            send_okx(client, authority, caller, account, &plan, None).await?;
                        let (page, refused) =
                            OkxExecutionResponseDecoder::decode_external_transfers(
                                request, kind, &body,
                            )
                            .map_err(|error| decode_error(None, Some(&error)))?;
                        let page_len = OkxExecutionResponseDecoder::row_count(&body)
                            .map_err(|error| decode_error(None, Some(&error)))?;
                        transfers.extend(page);
                        refused_rows.extend(refused);
                        if page_len < request.limit.min(100) as usize
                            || transfers.len() >= request.limit as usize
                        {
                            return Ok(HistoryPage {
                                state: (transfers, refused_rows),
                                next: None,
                            });
                        }
                        let next = OkxExecutionResponseDecoder::continuation_id(&body, "ts")
                            .map_err(|error| decode_error(None, Some(&error)))?
                            .ok_or_else(|| dependency_failure(None))?;

                        Ok(HistoryPage {
                            state: (transfers, refused_rows),
                            next: Some(Some(next)),
                        })
                    },
                )
                .await?;
            }
            let (mut transfers, refused_rows) = read;
            transfers.sort_by(|left, right| {
                left.update_time
                    .as_ref()
                    .map(|time| time.epoch_value)
                    .cmp(&right.update_time.as_ref().map(|time| time.epoch_value))
                    .then_with(|| left.kind.cmp(&right.kind))
                    .then_with(|| left.transaction_id.cmp(&right.transaction_id))
            });
            // Every record read is answered; the core answers the request's
            // limit from the record.
            let batch = v1::ExternalTransferBatch {
                account: request.account.clone(),
                transfers,
                refused_rows,
            };
            Ok(ExecutionReply::GetExternalTransfers(
                v1::GetExternalTransfersResult {
                    outcome: Some(v1::get_external_transfers_result::Outcome::Batch(batch)),
                },
            ))
        }
        ExecutionCall::GetTransfer(request) => {
            let plan = OkxExecutionCodec::get_transfer(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_okx(client, authority, caller, account, &plan, None).await?;
            let transfer = OkxExecutionResponseDecoder::decode_transfer_by_id(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetTransfer(v1::GetTransferResult {
                outcome: Some(v1::get_transfer_result::Outcome::Transfer(transfer)),

                record_problem: None,
            }))
        }
        ExecutionCall::MutateLoan(_) => Err(DispatchFailure::operation(unsupported_failure(
            v1::ExecutionOperation::LoanMutation,
            "OKX borrowing and repayment are unsupported",
        ))),
        ExecutionCall::GetBorrowCapacity(_)
        | ExecutionCall::GetBorrowInterest(_)
        | ExecutionCall::GetNextBorrowRate(_) => Err(DispatchFailure::operation(
            unsupported_failure(call.operation(), "OKX borrowing is unsupported"),
        )),
        _ => Ok(crate::venue::dispatch::dispatch_failure_reply(
            call,
            unsupported_failure(
                call.operation(),
                "operation is not implemented by this venue",
            ),
        )),
    }
}

/// One cancel and the order read that states its outcome.
async fn okx_cancel(
    client: &OkxRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::CancelOrderRequest,
    mutation: Option<MutationDispatch>,
    now: i64,
) -> Result<v1::OrderRecord, DispatchFailure> {
    let plan =
        OkxExecutionCodec::cancel_order(request).map_err(|error| plan_failure(&error, mutation))?;
    let body = send_okx(client, authority, caller, account, &plan, mutation).await?;
    OkxExecutionResponseDecoder::decode_cancel_order(request, &body, now)
        .map_err(|error| decode_error(mutation, Some(&error)))?;
    let selector = request
        .order
        .as_ref()
        .ok_or_else(|| decode_error(mutation, None))?;
    let query = crate::venue::dispatch::order_query(selector.clone(), caller.execution_context());
    let query_plan = OkxExecutionCodec::get_order(&query)
        .map_err(|error| post_acceptance_failure(plan_failure(&error, None), &mutation))?;
    let query_body = send_okx(client, authority, caller, account, &query_plan, None)
        .await
        .map_err(|error| post_acceptance_failure(error, &mutation))?;
    let order = OkxExecutionResponseDecoder::decode_order_response(&query, &query_body, now)
        .map_err(|error| post_acceptance_failure(decode_error(None, Some(&error)), &mutation))?;
    if !order_state_is_terminal(order.state) {
        return Err(DispatchFailure::Ambiguous(upstream_problem(
            "OKX accepted the cancellation but the order is still live",
            v1::RetryDisposition::Retryable,
        )));
    }
    Ok(order)
}

pub(super) async fn send_okx(
    client: &OkxRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &super::OkxRestCall,
    mutation: Option<MutationDispatch>,
) -> Result<Vec<u8>, DispatchFailure> {
    send_okx_with_phase(client, authority, caller, account, call, (mutation, None)).await
}

pub(super) async fn send_okx_with_phase(
    client: &OkxRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &crate::venue_registry::okx::OkxRestCall,
    dispatch: (
        Option<MutationDispatch>,
        Option<&mut Option<v1::TransportFailurePhase>>,
    ),
) -> Result<Vec<u8>, DispatchFailure> {
    let (mutation, mut observed_phase) = dispatch;
    if caller.deadline_elapsed() {
        return Err(caller_deadline_failure());
    }
    let origin = RestOrigin::from_url(client.base_url(call))
        .map_err(|error| rest_authority_failure(error, mutation))?;
    let request_kind = if mutation.is_some() {
        AuthenticatedTransportRequestKind::Mutation
    } else {
        AuthenticatedTransportRequestKind::ReadOnly
    };
    let mut transport_permit = authority
        .acquire_transport_for_work_origin(&origin, request_kind, caller.work_origin())
        .map_err(|error| rest_authority_failure(error, mutation))?;
    let permit = authority
        .acquire_authenticated_for_work_origin(
            caller.client_id(),
            call.work_class(),
            account,
            call.market_type(),
            1,
            caller.work_origin(),
        )
        .map_err(|error| rest_authority_failure(error, mutation))?;
    let mut result = client.request(call).await;
    drop(permit);
    match &mut result {
        Ok(_) | Err(OkxRestClientError::Api(_)) => transport_permit
            .observe_decoded_reply()
            .map_err(|error| rest_authority_failure(error, mutation))?,
        Err(OkxRestClientError::Transport {
            phase, incident, ..
        }) => {
            if let Some(observed) = &mut observed_phase {
                **observed = Some(
                    v1::TransportFailurePhase::try_from(phase.fact_phase() as i32)
                        .expect("known phase"),
                );
            }
            *incident = Some(Box::new(
                transport_permit
                    .observe_failure(*phase)
                    .map_err(|error| rest_authority_failure(error, mutation))?,
            ));
        }
        Err(OkxRestClientError::InvalidResponse) | Err(OkxRestClientError::ResponseTooLarge) => {
            if let Some(observed) = &mut observed_phase {
                **observed = Some(v1::TransportFailurePhase::UndecodableResponse);
            }
            transport_permit
                .observe_failure(
                    crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
                )
                .map_err(|error| rest_authority_failure(error, mutation))?;
        }
        Err(OkxRestClientError::Request(_)) => {}
    }
    if let Err(OkxRestClientError::Api(failure)) = &result {
        if matches!(
            failure.kind,
            OkxFailureKind::RateLimited | OkxFailureKind::IpRestricted
        ) {
            let retry_after = Duration::from_secs(failure.retry_after_s.unwrap_or(1).max(1));
            if let Some(seconds) = failure.retry_after_s {
                if let Err(error) = authority.record_venue_deferral(
                    &origin,
                    account,
                    call.market_type(),
                    Duration::from_secs(seconds),
                    &failure.deferral_evidence(),
                ) {
                    tracing::warn!(%error, "failed to record OKX's own deferral");
                }
            }
            if let Err(error) =
                authority.throttle_authenticated_scope(account, call.market_type(), retry_after)
            {
                tracing::warn!(%error, "failed to teach OKX throttling to REST authority");
            }
        }
    }
    result
        .map(|response| response.body)
        .map_err(|error| okx_error(error, mutation))
}

fn okx_error(error: OkxRestClientError, mutation: Option<MutationDispatch>) -> DispatchFailure {
    // An API answer is logged where it is classified, a malformed one where
    // it is refused.
    if !matches!(
        &error,
        OkxRestClientError::Api(_)
            | OkxRestClientError::InvalidResponse
            | OkxRestClientError::ResponseTooLarge
    ) {
        tracing::warn!(error = %error_chain(&error), "OKX execution request failed");
    }
    match error {
        OkxRestClientError::Transport {
            maybe_sent,
            incident,
            ..
        } => transport_failure(maybe_sent, mutation, incident),
        OkxRestClientError::Api(failure) => {
            let detail = format!(
                "OKX API{}: {}",
                crate::venue::dispatch::venue_code_text(failure.code.as_ref()),
                failure.message
            );

            crate::venue::dispatch::classify_venue_failure(
                detail,
                failure.kind,
                failure.retry_after_s,
                failure.mutation_acceptance_may_be_ambiguous(),
                mutation,
            )
        }
        error @ (OkxRestClientError::InvalidResponse | OkxRestClientError::ResponseTooLarge) => {
            decode_error(mutation, Some(&error))
        }
        OkxRestClientError::Request(_) => dependency_failure(mutation),
    }
}

/// OKX's execution: one REST client on the unified account.
pub struct OkxExecution {
    client: OkxRestClient,
    authority: RestAuthority,
    venue_account_id: String,
    namespaces: Namespaces,
}

pub fn execution(
    config: &VenueConfig,
    http: reqwest::Client,
    authority: RestAuthority,
    namespaces: Namespaces,
) -> Result<Box<dyn VenueExecution>, ExecutionBuildError> {
    let credentials = config
        .credentials
        .as_ref()
        .ok_or(ExecutionBuildError::ClientConstruction)?;
    let client = OkxRestClient::new(http, config.endpoints().clone(), credentials)
        .map_err(|_| ExecutionBuildError::ClientConstruction)?;
    let venue_account_id = config
        .account
        .as_ref()
        .and_then(|account| account.venue_account_id.clone())
        .ok_or(ExecutionBuildError::ClientConstruction)?;
    Ok(Box::new(OkxExecution {
        client,
        authority,
        venue_account_id,
        namespaces,
    }))
}

impl VenueExecution for OkxExecution {
    fn validate(&self, call: &ExecutionCall) -> Result<(), v1::Problem> {
        validate_okx(call)
    }

    fn key_statement<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
    ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>> {
        Box::pin(async move {
            let plan = OkxExecutionCodec::get_account_config();
            let body = send_okx(&self.client, &self.authority, caller, account, &plan, None)
                .await
                .map_err(read_failure)?;
            OkxExecutionResponseDecoder::decode_key_statement(&body)
                .map_err(|error| read_failure(decode_error(None, Some(&error))))
        })
    }

    fn execute<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
        call: &'a ExecutionCall,
        mutation: Option<MutationDispatch>,
        fill_history: &'a mut Option<AuthenticatedFillHistory>,
        _recorded_orders: &'a dyn crate::venue::execution_seam::RecordedOrderIdentities,
    ) -> VenueFuture<'a, Result<ExecutionReply, DispatchFailure>> {
        Box::pin(execute_okx(
            &self.client,
            &self.authority,
            caller,
            (account, &self.venue_account_id),
            call,
            mutation,
            fill_history,
            &self.namespaces,
        ))
    }

    fn projection_wallets(&self, _selected: &[v1::WalletKind]) -> ProjectionWallets {
        ProjectionWallets {
            balances: vec![v1::WalletKind::Unified],
            orders: vec![v1::WalletKind::Unified],
            positions: vec![v1::WalletKind::Unified],
        }
    }

    fn resync_instruments(
        &self,
        _wallet: v1::WalletKind,
    ) -> Result<ResyncInstruments, v1::Problem> {
        Ok(ResyncInstruments::Unfiltered)
    }

    /// The instrument's rules from the public instruments read, in base-asset
    /// units as the catalog states them; no signed read.
    fn execution_constraints<'a>(
        &'a self,
        caller: CallScope<'a>,
        instrument: &'a v1::InstrumentIdentity,
    ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>> {
        Box::pin(async move {
            let call = OkxExecutionCodec::instrument_rules(instrument)
                .map_err(|error| read_failure(plan_failure(&error, None)))?;
            let native_instrument_id = native_instrument(instrument)
                .map_err(|error| read_failure(plan_failure(&error, None)))?
                .native_instrument_id
                .clone();
            let market = call.market_type();
            let _permit = self
                .authority
                .acquire_public_for_work_origin(
                    caller.client_id(),
                    RestWorkClass::Reconciliation,
                    v1::ExiVenue::Okx,
                    market,
                    1,
                    caller.work_origin(),
                )
                .map_err(|error| read_failure(rest_authority_failure(error, None)))?;
            let raw = self
                .client
                .request(&call)
                .await
                .map_err(|error| read_failure(okx_error(error, None)))?;
            let venue = decode_instrument_rules(market, &native_instrument_id, &raw.body)
                .map_err(|error| read_failure(decode_error(None, Some(&error))))?;
            // OKX publishes a quantity minimum, but no ordinary-order notional minimum.
            Ok(ExecutionConstraintValues {
                // https://www.okx.com/docs-v5/en/#public-data-rest-api-get-instruments
                no_minimum_notional: true,
                price_tick_steps: Vec::new(),
                price_tick: venue.price_tick,
                quantity_step: Some(venue.base_quantity_step),
                minimum_quantity: Some(venue.minimum_base_quantity),
                minimum_notional: None,
                maximum_quantity: venue.maximum_base_quantity,
                venue_symbol_live_order_cap: Some(super::declaration::SYMBOL_LIVE_ORDER_CAP),
            })
        })
    }
}
