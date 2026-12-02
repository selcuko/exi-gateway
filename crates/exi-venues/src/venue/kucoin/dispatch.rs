//! KuCoin's execution orchestration: what each call sends, how the reply is
//! read, and how a failure is classified.

use crate::venue::dispatch::cancel_replace_acknowledged;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use exi_contract::v1;
use exi_contract::ValidateContract;

use super::{
    KucoinApiFailure, KucoinExecutionCodec, KucoinExecutionResponseDecoder, KucoinFailureKind,
    KucoinRestClient, KucoinRestClientError,
};
use crate::config_types::VenueConfig;
use crate::namespaces::Namespaces;
use crate::rest_authority::{AuthenticatedTransportRequestKind, RestAuthority, RestOrigin};
use crate::venue::dispatch::{
    account_snapshot_reply, balances_reply, caller_deadline_failure, cancel_all_reply,
    cancel_replace_observation, cancel_replace_reply, decode_error, dependency_failure,
    fills_reply, now_ms, open_orders_reply, order_reply, order_state_is_terminal, plan_error,
    plan_failure, post_acceptance_failure, producer_timestamp_ms, read_failure,
    rest_authority_failure, transport_failure, AuthenticatedFillHistory,
    AuthenticatedHistoryExhaustion, AuthenticatedHistoryUnprovableReason,
};
use crate::venue::execution_seam::{
    ExecutionBuildError, ExecutionConstraintValues, KeyStatement, ProjectionWallets,
    ResyncInstruments, VenueExecution, VenueFuture,
};
use crate::venue::language::{
    unsupported_failure, upstream_problem, CallScope, DispatchFailure, ExecutionCall,
    ExecutionReply, MutationDispatch,
};

use crate::venue::paging::{page_history, HistoryPage};

pub fn validate_kucoin(call: &ExecutionCall) -> Result<(), v1::Problem> {
    let result = match call {
        ExecutionCall::PlaceOrder(request) => KucoinExecutionCodec::place_order(request).map(drop),
        ExecutionCall::CancelOrder(request) => {
            KucoinExecutionCodec::cancel_order(request).map(drop)
        }
        ExecutionCall::CancelAllOrders(request) => {
            KucoinExecutionCodec::cancel_all_orders(request).map(drop)
        }
        ExecutionCall::CancelReplaceOrder(request) => {
            KucoinExecutionCodec::get_cancel_replace_original(request).map(drop)
        }
        ExecutionCall::GetOrder(request) => KucoinExecutionCodec::get_order(request).map(drop),
        ExecutionCall::GetOpenOrders(request) => {
            KucoinExecutionCodec::get_open_orders(request, 1).map(drop)
        }
        ExecutionCall::GetAccountSnapshot(request) => request
            .validate_contract()
            .map_err(crate::venue_registry::kucoin::KucoinExecutionCodecError::from),
        ExecutionCall::GetBalances(request) => request
            .validate_contract()
            .map_err(crate::venue_registry::kucoin::KucoinExecutionCodecError::from),
        ExecutionCall::GetFills(request) => KucoinExecutionCodec::get_fills(request).map(drop),
        ExecutionCall::GetFeeRates(request) => {
            KucoinExecutionCodec::get_fee_rates(request).map(drop)
        }
        ExecutionCall::Transfer(request) => KucoinExecutionCodec::transfer(request).map(drop),
        ExecutionCall::GetExternalTransfers(request) => request
            .validate_contract()
            .map_err(crate::venue_registry::kucoin::KucoinExecutionCodecError::from),
        ExecutionCall::MutateLoan(request) => KucoinExecutionCodec::mutate_loan(request).map(drop),
        ExecutionCall::GetBorrowCapacity(request) => {
            KucoinExecutionCodec::get_borrow_capacity(request).map(drop)
        }
        // An operation KuCoin does not serve passes here so that execution
        // answers it with the typed unsupported failure.
        _ => Ok(()),
    };
    result.map_err(|error| crate::venue::dispatch::validation_problem(&error))
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_kucoin(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
    mutation: Option<MutationDispatch>,
    fill_history: &mut Option<AuthenticatedFillHistory>,
    namespaces: &Namespaces,
) -> Result<ExecutionReply, DispatchFailure> {
    let now = now_ms(mutation)?;
    match call {
        ExecutionCall::EditOrder(_)
        | ExecutionCall::PlaceBatchOrders(_)
        | ExecutionCall::CancelBatchOrders(_)
        | ExecutionCall::EditBatchOrders(_)
        | ExecutionCall::PlaceConditionalOrder(_)
        | ExecutionCall::EditConditionalOrder(_)
        | ExecutionCall::CancelConditionalOrder(_) => {
            return super::orders::execute(client, authority, caller, account, call, mutation, now)
                .await
        }
        ExecutionCall::GetOrderHistory(_)
        | ExecutionCall::GetAccountLedger(_)
        | ExecutionCall::GetTransferHistory(_)
        | ExecutionCall::GetTransferLimits(_)
        | ExecutionCall::GetApiKeyInformation(_)
        | ExecutionCall::GetSubAccounts(_)
        | ExecutionCall::GetConditionalOrders(_)
        | ExecutionCall::GetBorrowInterest(_) => {
            return super::private_history::execute(
                client, authority, caller, account, call, now, namespaces,
            )
            .await
        }
        _ => (),
    }

    match call {
        ExecutionCall::PlaceOrder(request) => {
            let plan = KucoinExecutionCodec::place_order(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body = send_kucoin(client, authority, caller, account, &plan, mutation).await?;
            let acknowledged =
                KucoinExecutionResponseDecoder::decode_order_acknowledgement(request, &body, now)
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
            let selector = request
                .order
                .as_ref()
                .ok_or_else(|| plan_error("cancel selector is missing".to_owned(), None))?;
            let query =
                crate::venue::dispatch::order_query(selector.clone(), caller.execution_context());
            let query_plan = KucoinExecutionCodec::get_order(&query)
                .map_err(|error| plan_failure(&error, None))?;
            let original_body =
                send_kucoin(client, authority, caller, account, &query_plan, None).await?;
            let original =
                KucoinExecutionResponseDecoder::decode_order_response(&query, &original_body, now)
                    .map_err(|error| decode_error(None, Some(&error)))?;
            if order_state_is_terminal(original.state) {
                return Ok(ExecutionReply::CancelOrder(v1::CancelOrderResult {
                    outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                        v1::CancelOrderSuccess {
                            order: Some(original),
                        },
                    ))),

                    identity_reads: Vec::new(),
                    record_problem: None,
                }));
            }
            let plan = KucoinExecutionCodec::cancel_order(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            send_kucoin(client, authority, caller, account, &plan, mutation).await?;
            let confirmed_body = send_kucoin(client, authority, caller, account, &query_plan, None)
                .await
                .map_err(|error| post_acceptance_failure(error, &mutation))?;
            let confirmed =
                KucoinExecutionResponseDecoder::decode_order_response(&query, &confirmed_body, now)
                    .map_err(|error| {
                        post_acceptance_failure(decode_error(None, Some(&error)), &mutation)
                    })?;
            if !order_state_is_terminal(confirmed.state) {
                return Err(DispatchFailure::Ambiguous(upstream_problem(
                    "KuCoin accepted the cancellation but still reports the order live",
                    v1::RetryDisposition::Retryable,
                )));
            }
            Ok(ExecutionReply::CancelOrder(v1::CancelOrderResult {
                outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                    v1::CancelOrderSuccess {
                        order: Some(confirmed),
                    },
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
            let plan = KucoinExecutionCodec::cancel_all_orders(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            // The spot cancel-all answers success and names no order and no count.
            send_kucoin(client, authority, caller, account, &plan, mutation).await?;
            let (remaining, unexpressed) = kucoin_open_orders(
                client,
                authority,
                caller,
                account,
                &open_request,
                Some(&mutation),
                now,
            )
            .await?;
            if !remaining.is_empty() || !unexpressed.is_empty() {
                return Err(DispatchFailure::Ambiguous(upstream_problem(
                    "KuCoin accepted cancel-all but still reports live orders",
                    v1::RetryDisposition::Retryable,
                )));
            }
            // KuCoin answers cancel-all with no order list and no count.
            Ok(cancel_all_reply(Vec::new(), now))
        }
        ExecutionCall::CancelReplaceOrder(request) => {
            let selector = request
                .canceled_order
                .as_ref()
                .ok_or_else(|| plan_error("cancel-replace selector is missing".to_owned(), None))?;
            let query =
                crate::venue::dispatch::order_query(selector.clone(), caller.execution_context());
            let original_plan = KucoinExecutionCodec::get_cancel_replace_original(request)
                .map_err(|error| plan_failure(&error, None))?;
            let original_body =
                send_kucoin(client, authority, caller, account, &original_plan, None).await?;
            let original = KucoinExecutionResponseDecoder::decode_order_from_cancel_replace(
                request,
                &original_body,
                now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            if original.order.is_none() {
                return Err(decode_error(None, None));
            }
            if order_state_is_terminal(original.state) {
                return Ok(cancel_replace_reply(cancel_replace_observation(
                    Some(original),
                    v1::CancelReplaceLegStatus::Failure,
                    None,
                    v1::CancelReplaceLegStatus::NotAttempted,
                )));
            }
            let cancel = KucoinExecutionCodec::cancel_replace_cancel(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            if send_kucoin(client, authority, caller, account, &cancel, mutation)
                .await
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
                match send_kucoin(client, authority, caller, account, &original_plan, None).await {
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
            let canceled =
                KucoinExecutionResponseDecoder::decode_order_response(&query, &canceled_body, now)
                    .map_err(|error| decode_error(None, Some(&error)))?;
            if canceled.terminal_reason != Some(v1::TerminalOrderReason::Canceled as i32) {
                return Ok(cancel_replace_reply(cancel_replace_observation(
                    Some(canceled),
                    v1::CancelReplaceLegStatus::Failure,
                    None,
                    v1::CancelReplaceLegStatus::NotAttempted,
                )));
            }
            let replacement_constraint = original
                .execution_constraint
                .ok_or_else(|| decode_error(None, None))?;
            let replacement =
                KucoinExecutionCodec::cancel_replace_placement(request, replacement_constraint)
                    .map_err(|error| {
                        post_acceptance_failure(plan_failure(&error, None), &mutation)
                    })?;
            let replacement_plan = KucoinExecutionCodec::place_order(&replacement)
                .map_err(|error| post_acceptance_failure(plan_failure(&error, None), &mutation))?;
            let replacement_body = match send_kucoin(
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
                    return Ok(cancel_replace_reply(cancel_replace_observation(
                        Some(canceled),
                        v1::CancelReplaceLegStatus::Success,
                        None,
                        v1::CancelReplaceLegStatus::Failure,
                    )));
                }
            };
            // KuCoin states only the replacement's ids; read_back reads its state.
            let acknowledged = KucoinExecutionResponseDecoder::decode_order_acknowledgement(
                &replacement,
                &replacement_body,
                now,
            )
            .map_err(|error| {
                post_acceptance_failure(decode_error(None, Some(&error)), &mutation)
            })?;
            Ok(cancel_replace_reply(cancel_replace_acknowledged(
                canceled,
                acknowledged,
            )))
        }
        ExecutionCall::GetOrder(request) => {
            let plan = KucoinExecutionCodec::get_order(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_kucoin(client, authority, caller, account, &plan, None).await?;
            let order = KucoinExecutionResponseDecoder::decode_order_response(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(order_reply(order))
        }
        ExecutionCall::GetOpenOrders(request) => {
            let (orders, refused_rows) =
                kucoin_open_orders(client, authority, caller, account, request, None, now).await?;
            let batch = v1::OrderRecordBatch {
                orders,
                observed_at: Some(producer_timestamp_ms(now)),

                freshness: None,
                refused_rows,
            };
            Ok(open_orders_reply(batch))
        }
        ExecutionCall::GetAccountSnapshot(request) => {
            let snapshot =
                kucoin_account_snapshot(client, authority, caller, account, request, now).await?;
            Ok(account_snapshot_reply(snapshot))
        }
        ExecutionCall::GetBalances(request) => {
            let batch = kucoin_balances(client, authority, caller, account, request, now).await?;
            Ok(balances_reply(batch))
        }
        ExecutionCall::GetFills(request) => {
            let plan = KucoinExecutionCodec::get_fills(request)
                .map_err(|error| plan_failure(&error, None))?;
            let source_identity = plan.path().to_owned();
            let body = send_kucoin(client, authority, caller, account, &plan, None).await?;
            let (client_ids, unattributed) = kucoin_fill_client_order_ids(
                client, authority, caller, account, request, &body, now,
            )
            .await?;
            let decoded = KucoinExecutionResponseDecoder::decode_fills_page(
                request,
                &client_ids,
                &unattributed,
                &body,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            let page_limit = request.limit.min(100);
            // Refused rows are rows of the page.
            let row_count =
                u32::try_from(decoded.batch.fills.len() + decoded.batch.refused_rows.len())
                    .map_err(|error| decode_error(None, Some(&error)))?;
            let exhaustion = if row_count < page_limit {
                AuthenticatedHistoryExhaustion::Exhausted
            } else if let Some(next) = decoded.next_spot_id.clone() {
                AuthenticatedHistoryExhaustion::Continues {
                    continuation_token: next,
                }
            } else {
                AuthenticatedHistoryExhaustion::Unprovable {
                    reason: AuthenticatedHistoryUnprovableReason::InvalidPageContract,
                }
            };
            *fill_history = Some(AuthenticatedFillHistory {
                source_identity,
                page_count: 1,
                exhaustion,
            });
            Ok(fills_reply(decoded.batch))
        }
        ExecutionCall::GetFeeRates(request) => {
            let plan = KucoinExecutionCodec::get_fee_rates(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_kucoin(client, authority, caller, account, &plan, None).await?;
            let snapshot = KucoinExecutionResponseDecoder::decode_fee_rates(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
                outcome: Some(v1::get_fee_rates_result::Outcome::Snapshot(Box::new(
                    snapshot,
                ))),
            }))
        }
        ExecutionCall::Transfer(request) => {
            let plan = KucoinExecutionCodec::transfer(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body = send_kucoin(client, authority, caller, account, &plan, mutation).await?;
            let transfer_id = KucoinExecutionResponseDecoder::decode_transfer_id(&body)
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            let record = kucoin_transfer_record(request, transfer_id, now)?;
            Ok(ExecutionReply::Transfer(v1::TransferResult {
                outcome: Some(v1::transfer_result::Outcome::Transfer(record)),

                record_problem: None,
            }))
        }
        ExecutionCall::GetExternalTransfers(request) => {
            let batch =
                kucoin_external_transfers(client, authority, caller, account, request).await?;
            Ok(ExecutionReply::GetExternalTransfers(
                v1::GetExternalTransfersResult {
                    outcome: Some(v1::get_external_transfers_result::Outcome::Batch(batch)),
                },
            ))
        }
        ExecutionCall::MutateLoan(request) => {
            let plan = KucoinExecutionCodec::mutate_loan(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body = send_kucoin(client, authority, caller, account, &plan, mutation).await?;
            let (transaction_id, amount, source_time) =
                KucoinExecutionResponseDecoder::decode_loan_mutation_identity(&body)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            let source_time = match source_time {
                Some(value) => value,
                None => kucoin_loan_source_time(
                    client,
                    authority,
                    caller,
                    account,
                    request,
                    &transaction_id,
                )
                .await
                .map_err(|error| post_acceptance_failure(error, &mutation))?,
            };
            let success = KucoinExecutionResponseDecoder::loan_success(
                request,
                transaction_id,
                amount,
                source_time,
            )
            .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::MutateLoan(v1::LoanMutationResult {
                outcome: Some(v1::loan_mutation_result::Outcome::Success(success)),

                record_problem: None,
            }))
        }
        ExecutionCall::GetBorrowCapacity(request) => {
            let plan = KucoinExecutionCodec::get_borrow_capacity(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_kucoin(client, authority, caller, account, &plan, None).await?;
            let capacity =
                KucoinExecutionResponseDecoder::decode_borrow_capacity(request, &body, now)
                    .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetBorrowCapacity(
                v1::GetBorrowCapacityResult {
                    outcome: Some(v1::get_borrow_capacity_result::Outcome::Capacity(capacity)),
                },
            ))
        }
        // The shared capability gate refuses an operation KuCoin's declaration
        // does not list, before dispatch.
        _ => Err(DispatchFailure::operation(unsupported_failure(
            call.operation(),
            "operation is not supported by KuCoin",
        ))),
    }
}

async fn kucoin_open_orders(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetOpenOrdersRequest,
    accepted_mutation: Option<&Option<MutationDispatch>>,
    observed_at_ms: i64,
) -> Result<(Vec<v1::OrderRecord>, Vec<v1::RowRefusal>), DispatchFailure> {
    let (mut orders, refused_rows) = page_history(
        super::declaration::DECLARATION.history_paging,
        caller,
        1_u32,
        (Vec::new(), Vec::new()),
        |page_number, (mut orders, mut refused_rows): (Vec<_>, Vec<_>)| async move {
            let plan = KucoinExecutionCodec::get_open_orders(request, page_number)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_kucoin(client, authority, caller, account, &plan, None)
                .await
                .map_err(|error| match accepted_mutation {
                    Some(mutation) => post_acceptance_failure(error, mutation),
                    None => error,
                })?;
            let page = KucoinExecutionResponseDecoder::decode_open_orders_page(
                request,
                page_number,
                &body,
                observed_at_ms,
            )
            .map_err(|_| {
                accepted_mutation.map_or_else(
                    || decode_error(None, None),
                    |mutation| post_acceptance_failure(decode_error(None, None), mutation),
                )
            })?;
            let more = page.more;
            orders.extend(page.items);
            refused_rows.extend(page.refused_rows);
            let next = if more {
                Some(
                    page_number
                        .checked_add(1)
                        .ok_or_else(|| dependency_failure(None))?,
                )
            } else {
                None
            };
            Ok(HistoryPage {
                state: (orders, refused_rows),
                next,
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
    orders.dedup_by(|left, right| left.order == right.order);
    Ok((orders, refused_rows))
}

async fn kucoin_balances(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetBalancesRequest,
    observed_at_ms: i64,
) -> Result<v1::BalanceBatch, DispatchFailure> {
    let plan =
        KucoinExecutionCodec::get_balances(request).map_err(|error| plan_failure(&error, None))?;
    let body = send_kucoin(client, authority, caller, account, &plan, None).await?;
    KucoinExecutionResponseDecoder::decode_balances(request, &body, observed_at_ms)
        .map_err(|error| decode_error(None, Some(&error)))
}

async fn kucoin_account_snapshot(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetAccountSnapshotRequest,
    observed_at_ms: i64,
) -> Result<v1::AccountSnapshot, DispatchFailure> {
    let scope = request
        .account_scope
        .as_ref()
        .ok_or_else(|| plan_error("account snapshot scope is missing".to_owned(), None))?;
    let wallet = v1::WalletKind::try_from(scope.wallet)
        .map_err(|_| plan_error("account snapshot wallet is invalid".to_owned(), None))?;
    let permission_plan = KucoinExecutionCodec::api_key_information();
    let permission_body =
        send_kucoin(client, authority, caller, account, &permission_plan, None).await?;
    let permission_set =
        KucoinExecutionResponseDecoder::decode_api_key_permissions(&permission_body)
            .map_err(|error| decode_error(None, Some(&error)))?;
    let permissions = kucoin_account_permissions(wallet, &permission_set);
    let plan = KucoinExecutionCodec::get_account_snapshot(request)
        .map_err(|error| plan_failure(&error, None))?;
    let body = send_kucoin(client, authority, caller, account, &plan, None).await?;
    KucoinExecutionResponseDecoder::decode_account_snapshot(
        request,
        &body,
        permissions,
        observed_at_ms,
    )
    .map_err(|error| decode_error(None, Some(&error)))
}

fn kucoin_account_permissions(
    wallet: v1::WalletKind,
    permissions: &BTreeSet<String>,
) -> v1::AccountPermissions {
    // A key's permission names the spot and margin wallets only.
    let trading_enabled = match wallet {
        v1::WalletKind::Spot => Some(permissions.contains("Spot")),
        v1::WalletKind::CrossMargin => Some(permissions.contains("Margin")),
        _ => None,
    };
    let transfer_enabled = permissions.contains("InnerTransfer")
        || permissions.contains("Transfer")
        || permissions.contains("FlexTransfers");
    v1::AccountPermissions {
        trading_enabled,
        borrowing_enabled: (wallet == v1::WalletKind::CrossMargin)
            .then(|| permissions.contains("Margin")),
        transfer_in_enabled: Some(transfer_enabled),
        transfer_out_enabled: Some(transfer_enabled),
    }
}

async fn kucoin_fill_client_order_ids(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetFillsRequest,
    body: &[u8],
    observed_at_ms: i64,
) -> Result<(BTreeMap<String, String>, BTreeMap<String, String>), DispatchFailure> {
    let order_ids = KucoinExecutionResponseDecoder::fill_order_ids(body)
        .map_err(|error| decode_error(None, Some(&error)))?;
    let mut client_ids = BTreeMap::new();
    // Why each order still lacks a client identity: its read is that order's
    // problem, and the page is answered either way.
    let mut unattributed = BTreeMap::new();
    for order_id in order_ids {
        if request.exchange_order_id.as_deref() == Some(order_id.as_str()) {
            if let Some(client_order_id) = request.client_order_id.as_ref() {
                client_ids.insert(order_id, client_order_id.clone());
                continue;
            }
        }
        if caller.deadline_elapsed() {
            unattributed.insert(
                order_id,
                "the caller's deadline elapsed before the order was read".to_owned(),
            );
            continue;
        }
        match kucoin_fill_order_client_id(
            client,
            authority,
            caller,
            account,
            request,
            &order_id,
            observed_at_ms,
        )
        .await
        {
            Ok(Some(client_order_id)) => {
                client_ids.insert(order_id, client_order_id);
            }
            // A foreign order EXI did not place may carry only the venue's own id.
            Ok(None) => {
                unattributed.insert(
                    order_id,
                    "the venue order carries no client order ID".to_owned(),
                );
            }
            Err(detail) => {
                unattributed.insert(order_id, detail);
            }
        }
    }
    Ok((client_ids, unattributed))
}

/// One order read by its venue id: its client identity, if it has one.
async fn kucoin_fill_order_client_id(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetFillsRequest,
    order_id: &str,
    observed_at_ms: i64,
) -> Result<Option<String>, String> {
    let query = crate::venue::dispatch::order_query(
        v1::OrderSelector {
            account_scope: request.account_scope.clone(),
            instrument: request.instrument.clone(),
            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                order_id.to_owned(),
            )),
        },
        caller.execution_context(),
    );
    let plan = KucoinExecutionCodec::get_order(&query).map_err(|error| error.to_string())?;
    let order_body = send_kucoin(client, authority, caller, account, &plan, None)
        .await
        .map_err(|_| "the order read failed".to_owned())?;
    let order =
        KucoinExecutionResponseDecoder::decode_order_response(&query, &order_body, observed_at_ms)
            .map_err(|error| format!("the order read did not decode: {error}"))?;
    let reference = order.order.ok_or("the order read named no order")?;
    if reference.exchange_order_id.as_deref() != Some(order_id) {
        return Err("the order read named another order".to_owned());
    }
    Ok(reference.client_order_id)
}

fn kucoin_transfer_record(
    request: &v1::TransferRequest,
    exchange_transfer_id: String,
    observed_at_ms: i64,
) -> Result<v1::TransferRecord, DispatchFailure> {
    let record = v1::TransferRecord {
        mutation: request.mutation.clone(),
        account: request.account.clone(),
        source_wallet: request.source_wallet,
        destination_wallet: request.destination_wallet,
        asset: request.asset.clone(),
        amount: request.amount.clone(),
        exchange_transfer_id: Some(exchange_transfer_id),
        status: None,
        update_time: Some(v1::Timestamp {
            epoch_value: observed_at_ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        }),

        namespace: None,
    };
    record
        .validate_contract()
        .map_err(|error| decode_error(None, Some(&error)))?;
    Ok(record)
}

async fn kucoin_external_transfers(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetExternalTransfersRequest,
) -> Result<v1::ExternalTransferBatch, DispatchFailure> {
    if request.assets.is_empty() {
        return Err(plan_error(
            "KuCoin external transfer history requires explicit assets".to_owned(),
            None,
        ));
    }
    let kinds = match request.kind {
        Some(value) => vec![v1::ExternalTransferKind::try_from(value)
            .map_err(|_| plan_error("external transfer kind is invalid".to_owned(), None))?],
        None => vec![
            v1::ExternalTransferKind::Deposit,
            v1::ExternalTransferKind::Withdrawal,
        ],
    };
    let mut read = (Vec::new(), Vec::new());
    for kind in kinds {
        for asset in &request.assets {
            read = page_history(
                super::declaration::DECLARATION.history_paging,
                caller,
                1_u32,
                read,
                |page_number, (mut transfers, mut refused_rows): (Vec<_>, Vec<_>)| async move {
                    let plan = KucoinExecutionCodec::external_transfer_page(
                        request,
                        kind,
                        asset,
                        page_number,
                    )
                    .map_err(|error| plan_failure(&error, None))?;
                    let body = send_kucoin(client, authority, caller, account, &plan, None).await?;
                    let page = KucoinExecutionResponseDecoder::decode_external_transfer_page(
                        account,
                        kind,
                        page_number,
                        &body,
                    )
                    .map_err(|error| decode_error(None, Some(&error)))?;
                    let more = page.more;
                    transfers.extend(page.items);
                    refused_rows.extend(page.refused_rows);
                    let next = if more {
                        Some(
                            page_number
                                .checked_add(1)
                                .ok_or_else(|| dependency_failure(None))?,
                        )
                    } else {
                        None
                    };
                    Ok(HistoryPage {
                        state: (transfers, refused_rows),
                        next,
                    })
                },
            )
            .await?;
        }
    }
    let (mut transfers, refused_rows) = read;
    transfers.sort_by(|left, right| {
        left.update_time
            .as_ref()
            .map(|time| time.epoch_value)
            .cmp(&right.update_time.as_ref().map(|time| time.epoch_value))
            .then_with(|| left.exchange_transfer_id.cmp(&right.exchange_transfer_id))
    });
    transfers.dedup_by(|left, right| {
        left.kind == right.kind
            && left.asset == right.asset
            && left.exchange_transfer_id == right.exchange_transfer_id
            && left.transaction_id == right.transaction_id
    });
    // Every record read is answered; the core answers the request's limit from
    // the record.
    let batch = v1::ExternalTransferBatch {
        account: Some(account.clone()),
        transfers,
        refused_rows,
    };
    Ok(batch)
}

async fn kucoin_loan_history(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::LoanMutationRequest,
) -> Result<Vec<crate::venue_registry::kucoin::KucoinLoanHistoryItem>, DispatchFailure> {
    let action = v1::LoanAction::try_from(request.action)
        .map_err(|_| plan_error("loan action is invalid".to_owned(), None))?;
    let items = page_history(
        super::declaration::DECLARATION.history_paging,
        caller,
        1_u32,
        Vec::new(),
        |page_number, mut items: Vec<_>| async move {
            let plan = KucoinExecutionCodec::loan_history_page(request, page_number)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_kucoin(client, authority, caller, account, &plan, None).await?;
            let page = KucoinExecutionResponseDecoder::decode_loan_history_page(
                page_number,
                &body,
                action,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            let more = page.more;
            items.extend(page.items);
            let next = if more {
                Some(
                    page_number
                        .checked_add(1)
                        .ok_or_else(|| dependency_failure(None))?,
                )
            } else {
                None
            };
            Ok(HistoryPage { state: items, next })
        },
    )
    .await?;
    Ok(items)
}

async fn kucoin_loan_source_time(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::LoanMutationRequest,
    transaction_id: &str,
) -> Result<i64, DispatchFailure> {
    let items = kucoin_loan_history(client, authority, caller, account, request).await?;
    let mut matching = items
        .iter()
        .filter(|item| item.transaction_id == transaction_id);
    let item = matching.next().ok_or_else(|| {
        DispatchFailure::Ambiguous(upstream_problem(
            "KuCoin accepted the loan mutation but history has not exposed it",
            v1::RetryDisposition::Retryable,
        ))
    })?;
    if matching.next().is_some() || item.status != "SUCCESS" {
        return Err(dependency_failure(None));
    }
    Ok(item.created_at_ms)
}

pub async fn send_kucoin(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &crate::venue_registry::kucoin::KucoinRestCall,
    mutation: Option<MutationDispatch>,
) -> Result<Vec<u8>, DispatchFailure> {
    if caller.deadline_elapsed() {
        return Err(caller_deadline_failure());
    }
    let origin = RestOrigin::from_url(client.base_url(call.market_type()))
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
            call.rate_weight(),
            caller.work_origin(),
        )
        .map_err(|error| rest_authority_failure(error, mutation))?;
    let mut result = client.request(call).await;
    drop(permit);
    match &mut result {
        Ok(_) | Err(KucoinRestClientError::Api(_)) => transport_permit
            .observe_decoded_reply()
            .map_err(|error| rest_authority_failure(error, mutation))?,
        Err(KucoinRestClientError::Transport {
            phase, incident, ..
        }) => {
            *incident = Some(Box::new(
                transport_permit
                    .observe_failure(*phase)
                    .map_err(|error| rest_authority_failure(error, mutation))?,
            ));
        }
        Err(KucoinRestClientError::InvalidResponse)
        | Err(KucoinRestClientError::ResponseTooLarge) => {
            transport_permit
                .observe_failure(
                    crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
                )
                .map_err(|error| rest_authority_failure(error, mutation))?;
        }
        Err(KucoinRestClientError::Request(_)) => {}
    }
    if let Err(KucoinRestClientError::Api(failure)) = &result {
        if matches!(
            failure.kind,
            KucoinFailureKind::RateLimited | KucoinFailureKind::IpRestricted
        ) {
            let retry_after = Duration::from_secs(failure.retry_after_s.unwrap_or(1).max(1));
            if let Some(seconds) = failure.retry_after_s {
                if let Err(error) = authority.record_venue_deferral(
                    &origin,
                    account,
                    call.market_type(),
                    Duration::from_secs(seconds),
                    &kucoin_deferral_evidence(failure),
                ) {
                    tracing::warn!(%error, "failed to record KuCoin's own deferral");
                }
            }
            if let Err(error) =
                authority.throttle_authenticated_scope(account, call.market_type(), retry_after)
            {
                tracing::warn!(%error, "failed to teach KuCoin throttling to REST authority");
            }
        }
    }
    result
        .map(|response| response.body)
        .map_err(|error| kucoin_error(error, mutation))
}

/// KuCoin's own refusal as evidence for a deferral: its HTTP status, native
/// code, and the message it sent.
fn kucoin_deferral_evidence(failure: &KucoinApiFailure) -> String {
    match &failure.code {
        Some(code) => format!(
            "KuCoin HTTP {} code {code}: {}",
            failure.http_status, failure.message
        ),
        None => format!("KuCoin HTTP {}: {}", failure.http_status, failure.message),
    }
}

fn kucoin_error(
    error: KucoinRestClientError,
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    // An API answer is logged where it is classified, a malformed one where
    // it is refused.
    if !matches!(
        &error,
        KucoinRestClientError::Api(_)
            | KucoinRestClientError::InvalidResponse
            | KucoinRestClientError::ResponseTooLarge
    ) {
        tracing::warn!(error = %error, "KuCoin execution request failed");
    }
    match error {
        KucoinRestClientError::Transport {
            maybe_sent,
            incident,
            ..
        } => transport_failure(maybe_sent, mutation, incident),
        KucoinRestClientError::Api(failure) => {
            let detail = format!(
                "KuCoin API{}: {}",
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
        error @ (KucoinRestClientError::InvalidResponse
        | KucoinRestClientError::ResponseTooLarge) => decode_error(mutation, Some(&error)),
        KucoinRestClientError::Request(_) => dependency_failure(mutation),
    }
}

async fn kucoin_public_body(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    call: &crate::venue_registry::kucoin::KucoinRestCall,
) -> Result<Vec<u8>, v1::OperationFailure> {
    let _permit = authority
        .acquire_public_for_work_origin(
            caller.client_id(),
            call.work_class(),
            v1::ExiVenue::Kucoin,
            call.market_type(),
            call.rate_weight(),
            caller.work_origin(),
        )
        .map_err(|error| read_failure(rest_authority_failure(error, None)))?;
    client
        .request(call)
        .await
        .map(|response| response.body)
        .map_err(|error| read_failure(kucoin_error(error, None)))
}

/// KuCoin's execution: one REST client; spot execution only.
pub struct KucoinExecution {
    client: KucoinRestClient,
    authority: RestAuthority,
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
    let client = KucoinRestClient::new(http, config.endpoints(), credentials)
        .map_err(|_| ExecutionBuildError::ClientConstruction)?;
    Ok(Box::new(KucoinExecution {
        client,
        authority,
        namespaces,
    }))
}

impl VenueExecution for KucoinExecution {
    fn validate(&self, call: &ExecutionCall) -> Result<(), v1::Problem> {
        validate_kucoin(call)
    }

    fn key_statement<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
    ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>> {
        Box::pin(async move {
            let plan = KucoinExecutionCodec::api_key_information();
            let body = send_kucoin(&self.client, &self.authority, caller, account, &plan, None)
                .await
                .map_err(read_failure)?;
            KucoinExecutionResponseDecoder::decode_key_statement(&body)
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
        Box::pin(execute_kucoin(
            &self.client,
            &self.authority,
            caller,
            account,
            call,
            mutation,
            fill_history,
            &self.namespaces,
        ))
    }

    /// KuCoin executes on the spot market only; no wallet holds positions.
    fn projection_wallets(&self, selected: &[v1::WalletKind]) -> ProjectionWallets {
        ProjectionWallets::selected(selected, |_| false)
    }

    fn resync_instruments(&self, wallet: v1::WalletKind) -> Result<ResyncInstruments, v1::Problem> {
        if wallet != v1::WalletKind::Spot {
            return Ok(ResyncInstruments::Unfiltered);
        }
        let market = v1::MarketType::Spot;
        let instruments = super::catalog::loaded_instruments(market)
            .map_err(|_| {
                crate::venue::language::dependency_problem(
                    "KuCoin catalog is unavailable for private resync",
                )
            })?
            .ok_or_else(crate::venue::catalog_not_discovered_problem)?
            .into_iter()
            .map(|metadata| v1::InstrumentIdentity {
                instrument_id: exi_contract::format_instrument_id(
                    v1::ExiVenue::Kucoin,
                    market,
                    &metadata.canonical_symbol,
                ),
                venue: v1::ExiVenue::Kucoin as i32,
                market_type: market as i32,
                venue_symbol: metadata.canonical_symbol,
            })
            .collect();
        Ok(ResyncInstruments::Instruments(instruments))
    }

    /// The symbol's rules from KuCoin's public symbol detail; no signed read.
    fn execution_constraints<'a>(
        &'a self,
        caller: CallScope<'a>,
        instrument: &'a v1::InstrumentIdentity,
    ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>> {
        Box::pin(async move {
            let symbol_call = KucoinExecutionCodec::spot_symbol_detail(instrument)
                .map_err(|error| read_failure(plan_failure(&error, None)))?;
            let symbol_body =
                kucoin_public_body(&self.client, &self.authority, caller, &symbol_call).await?;
            let venue = KucoinExecutionResponseDecoder::decode_spot_execution_constraints(
                &instrument.venue_symbol,
                &symbol_body,
            )
            .map_err(|error| read_failure(decode_error(None, Some(&error))))?;
            Ok(ExecutionConstraintValues {
                no_minimum_notional: false,
                price_tick_steps: Vec::new(),
                price_tick: venue.price_tick,
                quantity_step: Some(venue.quantity_step),
                minimum_quantity: Some(venue.minimum_quantity),
                minimum_notional: venue.minimum_notional,
                maximum_quantity: Some(venue.maximum_quantity),
                venue_symbol_live_order_cap: Some(super::declaration::SPOT_SYMBOL_LIVE_ORDER_CAP),
            })
        })
    }
}
