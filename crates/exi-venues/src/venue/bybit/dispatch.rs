//! Bybit's execution orchestration: what each call sends, how the reply is
//! read, and how a failure is classified.

use exi_contract::v1;

use super::{
    BybitExecutionCodec, BybitExecutionResponseDecoder, BybitFailureKind,
    BybitLoanMutationResponse, BybitResponseDecodeError, BybitRestClient, BybitRestClientError,
    BybitScheduledRestClient, BybitScheduledRestError,
};
use crate::config_types::VenueConfig;
use crate::namespaces::Namespaces;
use crate::rest_authority::RestAuthority;
use crate::venue::dispatch::{
    cancel_all_count_reply, classified_failure, decode_error, dependency_failure, now_ms,
    order_state_is_terminal, plan_error, post_acceptance_failure, producer_timestamp_ms,
    read_failure, rest_authority_failure, transport_failure, AuthenticatedFillHistory,
    AuthenticatedHistoryExhaustion, FailureClass,
};
use crate::venue::execution_seam::{
    ExecutionBuildError, ExecutionConstraintValues, KeyStatement, ProjectionWallets,
    ResyncInstruments, VenueExecution, VenueFuture,
};
use crate::venue::language::{
    not_found_failure, unsupported_failure, upstream_problem, CallScope, DispatchFailure,
    ExecutionCall, ExecutionReply, MutationDispatch,
};

use crate::venue::paging::{page_history, HistoryPage};

pub fn validate_bybit(call: &ExecutionCall) -> Result<(), v1::Problem> {
    if super::order_commands::handles(call) {
        return super::order_commands::validate(call);
    }
    if super::account_history::handles(call) {
        return super::account_history::validate(call);
    }
    match call {
        ExecutionCall::PlaceOrder(request) => BybitExecutionCodec::place_order(request).map(drop),
        ExecutionCall::CancelOrder(request) => BybitExecutionCodec::cancel_order(request).map(drop),
        ExecutionCall::CancelAllOrders(request) => {
            BybitExecutionCodec::cancel_all_orders(request).map(drop)
        }
        ExecutionCall::GetOrder(request) => BybitExecutionCodec::get_order(request).map(drop),
        ExecutionCall::GetOpenOrders(request) => {
            BybitExecutionCodec::open_orders_market(request).map(drop)
        }
        ExecutionCall::GetAccountSnapshot(request) => {
            BybitExecutionCodec::get_account_snapshot(request).map(drop)
        }
        ExecutionCall::GetBalances(request) => BybitExecutionCodec::get_balances(request).map(drop),
        ExecutionCall::GetPositions(request) => BybitExecutionCodec::validate_positions(request),
        ExecutionCall::GetFills(request) => {
            BybitExecutionCodec::get_fills_page(request, None).map(drop)
        }
        ExecutionCall::GetFundingIncome(request) => {
            BybitExecutionCodec::funding_income_windows(request).map(drop)
        }
        ExecutionCall::GetFeeRates(request) => {
            BybitExecutionCodec::get_fee_rates(request).map(drop)
        }
        ExecutionCall::Transfer(request) => BybitExecutionCodec::transfer(request).map(drop),
        ExecutionCall::GetTransfer(request) => BybitExecutionCodec::get_transfer(request).map(drop),
        ExecutionCall::MutateLoan(request) => BybitExecutionCodec::mutate_loan(request).map(drop),
        ExecutionCall::GetBorrowCapacity(request) => {
            BybitExecutionCodec::get_borrow_capacity(request).map(drop)
        }
        ExecutionCall::GetBorrowInterest(request) => {
            BybitExecutionCodec::get_borrow_interest(request).map(drop)
        }
        // An operation Bybit does not serve passes here so that execution
        // answers it with the typed unsupported failure.
        _ => Ok(()),
    }
    .map_err(|error| crate::venue::language::invalid_problem(&error.to_string()))
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_bybit(
    client: &BybitRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
    mutation: Option<MutationDispatch>,
    fill_history: &mut Option<AuthenticatedFillHistory>,
    namespaces: &Namespaces,
) -> Result<ExecutionReply, DispatchFailure> {
    let scheduled = BybitScheduledRestClient::for_work_origin(
        client.clone(),
        authority.clone(),
        caller.client_id(),
        caller.work_origin(),
    );
    let now = now_ms(mutation)?;
    if super::order_commands::handles(call) {
        return super::order_commands::execute(
            client, authority, &scheduled, caller, account, call, mutation, now,
        )
        .await;
    }
    if super::account_history::handles(call) {
        return super::account_history::execute(&scheduled, account, call, now).await;
    }
    match call {
        ExecutionCall::PlaceOrder(request) => {
            let plan = BybitExecutionCodec::place_order(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| bybit_error(error, mutation))?
                .body;
            let acknowledged =
                BybitExecutionResponseDecoder::decode_order_acknowledgement(request, &body, now)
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
            let plan = BybitExecutionCodec::cancel_order(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| bybit_error(error, mutation))?
                .body;
            BybitExecutionResponseDecoder::decode_cancel_order(request, &body, now)
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            let selector = request
                .order
                .as_ref()
                .ok_or_else(|| decode_error(mutation, None))?;
            let query =
                crate::venue::dispatch::order_query(selector.clone(), caller.execution_context());
            let order = bybit_order_record(client, authority, caller, account, &query, now)
                .await
                .map_err(|error| post_acceptance_failure(error, &mutation))?;
            if !order_state_is_terminal(order.state) {
                return Err(DispatchFailure::Ambiguous(upstream_problem(
                    "Bybit accepted the cancellation but the order is still live",
                    v1::RetryDisposition::Retryable,
                )));
            }
            let canceled = v1::CancelOrderSuccess { order: Some(order) };
            Ok(ExecutionReply::CancelOrder(v1::CancelOrderResult {
                outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                    canceled,
                ))),

                identity_reads: Vec::new(),
                record_problem: None,
            }))
        }
        ExecutionCall::CancelAllOrders(request) => {
            let plan = BybitExecutionCodec::cancel_all_orders(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| bybit_error(error, mutation))?
                .body;
            // Bybit lists the ids of the orders it cancelled and no order
            // facts, so the answer is the count of that list.
            let count = BybitExecutionResponseDecoder::decode_cancel_all_count(&body)
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(cancel_all_count_reply(count, now))
        }
        ExecutionCall::GetOrder(request) => {
            let order =
                bybit_order_record(client, authority, caller, account, request, now).await?;
            Ok(ExecutionReply::GetOrder(v1::GetOrderResult {
                outcome: Some(v1::get_order_result::Outcome::Order(Box::new(order))),

                record_problem: None,
            }))
        }
        ExecutionCall::GetOpenOrders(request) => {
            let batch = read_open_orders(&scheduled, caller, account, request, now).await?;
            Ok(ExecutionReply::GetOpenOrders(v1::GetOpenOrdersResult {
                outcome: Some(v1::get_open_orders_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetAccountSnapshot(request) => {
            let plan = BybitExecutionCodec::get_account_snapshot(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| bybit_error(error, None))?
                .body;
            let mut snapshot =
                BybitExecutionResponseDecoder::decode_account_snapshot(request, &body, now)
                    .map_err(|error| decode_error(None, Some(&error)))?;
            if matches!(
                request.account_scope.as_ref().map(|scope| scope.wallet),
                Some(wallet) if wallet == v1::WalletKind::Futures as i32 || wallet == v1::WalletKind::Unified as i32
            ) {
                let positions = read_positions(
                    &scheduled,
                    caller,
                    account,
                    &v1::GetPositionsRequest {
                        context: request.context.clone(),
                        account_scope: request.account_scope.clone(),
                        instrument: None,
                    },
                    now,
                )
                .await?;
                snapshot.positions = positions.positions;
                snapshot.refused_rows.extend(positions.refused_rows);
            }
            Ok(ExecutionReply::GetAccountSnapshot(
                v1::GetAccountSnapshotResult {
                    outcome: Some(v1::get_account_snapshot_result::Outcome::Snapshot(
                        Box::new(snapshot),
                    )),
                },
            ))
        }
        ExecutionCall::GetBalances(request) => {
            let plan = BybitExecutionCodec::get_balances(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| bybit_error(error, None))?
                .body;
            let batch = BybitExecutionResponseDecoder::decode_balances(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetBalances(v1::GetBalancesResult {
                outcome: Some(v1::get_balances_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetPositions(request) => {
            let batch = read_positions(&scheduled, caller, account, request, now).await?;
            Ok(ExecutionReply::GetPositions(v1::GetPositionsResult {
                outcome: Some(v1::get_positions_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetFills(request) => {
            let paging = super::declaration::DECLARATION.history_paging;
            let (batch, source_identity, page_count) = page_history(
                paging,
                caller,
                None::<String>,
                (
                    v1::FillBatch {
                        account_scope: request.account_scope.clone(),
                        ..Default::default()
                    },
                    None,
                    0_u32,
                ),
                |cursor: Option<String>,
                 (mut batch, mut source_identity, mut page_count): (
                    v1::FillBatch,
                    Option<String>,
                    u32,
                )| {
                    let scheduled = &scheduled;
                    async move {
                        let plan = BybitExecutionCodec::get_fills_page(request, cursor.as_deref())
                            .map_err(|error| plan_error(error.to_string(), None))?;
                        source_identity.get_or_insert_with(|| plan.endpoint().path().to_owned());
                        let body = scheduled
                            .request(account, &plan)
                            .await
                            .map_err(|error| bybit_error(error, None))?
                            .body;
                        let page = BybitExecutionResponseDecoder::decode_fills_page(
                            request, &body, namespaces,
                        )
                        .map_err(|error| decode_error(None, Some(&error)))?;
                        page_count += 1;
                        batch.fills.extend(page.batch.fills);
                        batch.native_entries.extend(page.batch.native_entries);
                        batch.refused_rows.extend(page.batch.refused_rows);
                        Ok(HistoryPage::token(
                            (batch, source_identity, page_count),
                            page.next_page_cursor,
                            paging,
                        ))
                    }
                },
            )
            .await?;
            let exhaustion = AuthenticatedHistoryExhaustion::Exhausted;
            let source_identity = source_identity.ok_or_else(|| dependency_failure(None))?;
            *fill_history = Some(AuthenticatedFillHistory {
                source_identity,
                page_count,
                exhaustion,
            });
            Ok(ExecutionReply::GetFills(v1::GetFillsResult {
                outcome: Some(v1::get_fills_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetFundingIncome(request) => {
            let instrument = request
                .instrument
                .as_ref()
                .expect("validated funding instrument");
            let native = super::account_history::native_instrument(&scheduled, instrument).await?;
            let settlement_asset = super::response::string(&native, "settleCoin")
                .map_err(|error| decode_error(None, Some(&error)))?;
            let windows = BybitExecutionCodec::funding_income_windows(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let (mut records, mut refused_rows) = (Vec::new(), Vec::new());
            for (start_ms, end_ms) in windows {
                (records, refused_rows) = page_history(
                    super::declaration::DECLARATION.history_paging,
                    caller,
                    None::<String>,
                    (records, refused_rows),
                    |cursor: Option<String>, (mut records, mut refused_rows): (Vec<_>, Vec<_>)| {
                        let scheduled = &scheduled;
                        async move {
                            let plan = BybitExecutionCodec::get_funding_income_page(
                                settlement_asset,
                                start_ms,
                                end_ms,
                                cursor.as_deref(),
                            );
                            let body = scheduled
                                .request(account, &plan)
                                .await
                                .map_err(|error| bybit_error(error, None))?
                                .body;
                            let page = BybitExecutionResponseDecoder::decode_funding_income_page(
                                request, &body,
                            )
                            .map_err(|error| decode_error(None, Some(&error)))?;
                            records.extend(page.batch.records);
                            refused_rows.extend(page.batch.refused_rows);
                            Ok(HistoryPage::token(
                                (records, refused_rows),
                                page.next_page_cursor,
                                super::declaration::DECLARATION.history_paging,
                            ))
                        }
                    },
                )
                .await?;
            }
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
            let plan = BybitExecutionCodec::get_fee_rates(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| bybit_error(error, None))?
                .body;
            let snapshot = BybitExecutionResponseDecoder::decode_fee_rates(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
                outcome: Some(v1::get_fee_rates_result::Outcome::Snapshot(Box::new(
                    snapshot,
                ))),
            }))
        }
        ExecutionCall::Transfer(request) => {
            let call = BybitExecutionCodec::transfer(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &call)
                .await
                .map_err(|error| bybit_error(error, mutation))?
                .body;
            let transfer = BybitExecutionResponseDecoder::decode_transfer(request, &body)
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::Transfer(v1::TransferResult {
                outcome: Some(v1::transfer_result::Outcome::Transfer(transfer)),

                record_problem: None,
            }))
        }
        ExecutionCall::GetTransfer(request) => {
            let call = BybitExecutionCodec::get_transfer(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &call)
                .await
                .map_err(|error| bybit_error(error, mutation))?
                .body;
            let transfer = BybitExecutionResponseDecoder::decode_transfer_history(request, &body)
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::GetTransfer(v1::GetTransferResult {
                outcome: Some(v1::get_transfer_result::Outcome::Transfer(transfer)),

                record_problem: None,
            }))
        }
        ExecutionCall::MutateLoan(request) => {
            let call = BybitExecutionCodec::mutate_loan(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &call)
                .await
                .map_err(|error| bybit_error(error, mutation))?
                .body;
            match BybitExecutionResponseDecoder::decode_loan_mutation(request, &body)
                .map_err(|error| decode_error(mutation, Some(&error)))?
            {
                BybitLoanMutationResponse::Succeeded(success) => {
                    Ok(ExecutionReply::MutateLoan(v1::LoanMutationResult {
                        outcome: Some(v1::loan_mutation_result::Outcome::Success(*success)),

                        record_problem: None,
                    }))
                }
                BybitLoanMutationResponse::Processing => {
                    Err(DispatchFailure::Ambiguous(upstream_problem(
                        "Bybit accepted the manual repayment and reports it as processing",
                        v1::RetryDisposition::Retryable,
                    )))
                }
                BybitLoanMutationResponse::Failed => Err(classified_failure(
                    "Bybit manual repayment returned failed status".to_owned(),
                    FailureClass::Terminal,
                    mutation,
                )),
            }
        }
        ExecutionCall::GetBorrowCapacity(request) => {
            let call = BybitExecutionCodec::get_borrow_capacity(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &call)
                .await
                .map_err(|error| bybit_error(error, None))?
                .body;
            let capacity =
                BybitExecutionResponseDecoder::decode_borrow_capacity(request, &body, now)
                    .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetBorrowCapacity(
                v1::GetBorrowCapacityResult {
                    outcome: Some(v1::get_borrow_capacity_result::Outcome::Capacity(capacity)),
                },
            ))
        }
        ExecutionCall::GetBorrowInterest(request) => {
            let mut read = (Vec::new(), Vec::new());
            let windows = BybitExecutionCodec::borrow_interest_windows(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            for (start_ms, end_exclusive_ms) in windows {
                read = page_history(
                    super::declaration::DECLARATION.history_paging,
                    caller,
                    None::<String>,
                    read,
                    |cursor: Option<String>, (mut records, mut refused_rows): (Vec<_>, Vec<_>)| {
                        let scheduled = &scheduled;
                        async move {
                            let call = BybitExecutionCodec::get_borrow_interest_window_page(
                                request,
                                start_ms,
                                end_exclusive_ms,
                                cursor.as_deref(),
                            )
                            .map_err(|error| plan_error(error.to_string(), None))?;
                            let body = scheduled
                                .request(account, &call)
                                .await
                                .map_err(|error| bybit_error(error, None))?
                                .body;
                            let page = BybitExecutionResponseDecoder::decode_borrow_interest_page(
                                request, &body,
                            )
                            .map_err(|error| decode_error(None, Some(&error)))?;
                            records.extend(page.batch.records);
                            refused_rows.extend(page.batch.refused_rows);
                            Ok(HistoryPage::token(
                                (records, refused_rows),
                                page.next_page_cursor,
                                super::declaration::DECLARATION.history_paging,
                            ))
                        }
                    },
                )
                .await?;
            }
            let (mut records, refused_rows) = read;
            records.sort_by(|left, right| {
                left.timestamp
                    .as_ref()
                    .expect("decoded Bybit borrow timestamp")
                    .epoch_value
                    .cmp(
                        &right
                            .timestamp
                            .as_ref()
                            .expect("decoded Bybit borrow timestamp")
                            .epoch_value,
                    )
                    .then_with(|| left.asset.cmp(&right.asset))
            });
            let batch = v1::BorrowInterestBatch {
                records,
                refused_rows,
            };
            Ok(ExecutionReply::GetBorrowInterest(
                v1::GetBorrowInterestResult {
                    outcome: Some(v1::get_borrow_interest_result::Outcome::Batch(batch)),
                },
            ))
        }
        // Bybit states the hourly borrow rate per VIP tier and per borrow
        // record, never for this account's next borrowing, so the rate this
        // call promises is not one the venue states.
        ExecutionCall::GetNextBorrowRate(_) => {
            Err(DispatchFailure::operation(unsupported_failure(
                v1::ExecutionOperation::BorrowInterest,
                "Bybit states no next borrow rate for this account",
            )))
        }
        _ => Err(DispatchFailure::operation(unsupported_failure(
            call.operation(),
            "operation is not supported by Bybit",
        ))),
    }
}

pub(super) fn bybit_error(
    error: BybitScheduledRestError,
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    match error {
        BybitScheduledRestError::Client(error) => match error {
            BybitRestClientError::Transport {
                maybe_sent,
                incident,
                ..
            } => transport_failure(maybe_sent, mutation, incident),
            BybitRestClientError::Api(context) => {
                let detail = format!(
                    "Bybit API{}: {}",
                    crate::venue::dispatch::venue_code_text(context.failure.return_code.as_ref()),
                    context.failure.message
                );

                crate::venue::dispatch::classify_venue_failure(
                    detail,
                    context.failure.kind,
                    context.rate_limit.retry_after_s,
                    context.failure.mutation_acceptance_may_be_ambiguous(),
                    mutation,
                )
            }
            error @ (BybitRestClientError::InvalidResponse
            | BybitRestClientError::ResponseTooLarge) => decode_error(mutation, Some(&error)),
            BybitRestClientError::Request(_) | BybitRestClientError::SystemClock => {
                dependency_failure(mutation)
            }
        },
        BybitScheduledRestError::Authority(error) => rest_authority_failure(error, mutation),
    }
}

async fn read_positions(
    scheduled: &BybitScheduledRestClient,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetPositionsRequest,
    now: i64,
) -> Result<v1::PositionBatch, DispatchFailure> {
    let assets = if request.instrument.is_some() {
        vec![None]
    } else {
        linear_settlement_assets(scheduled, caller)
            .await?
            .into_iter()
            .map(Some)
            .collect()
    };
    let mut positions = Vec::new();
    let mut refused_rows = Vec::new();
    for asset in assets {
        let asset = asset.as_deref();
        let (page_positions, page_refusals) =
            page_history(
                super::declaration::DECLARATION.history_paging,
                caller,
                None::<String>,
                (Vec::new(), Vec::new()),
                |cursor: Option<String>,
                 (mut positions, mut refused_rows): (
                    Vec<v1::PositionRecord>,
                    Vec<v1::RowRefusal>,
                )| async move {
                    let plan =
                        BybitExecutionCodec::get_positions_page(request, cursor.as_deref(), asset)
                            .map_err(|error| plan_error(error.to_string(), None))?;
                    let body = scheduled
                        .request(account, &plan)
                        .await
                        .map_err(|error| bybit_error(error, None))?
                        .body;
                    let page =
                        BybitExecutionResponseDecoder::decode_positions_page(request, &body, now)
                            .map_err(|error| decode_error(None, Some(&error)))?;
                    positions.extend(page.batch.positions);
                    refused_rows.extend(page.batch.refused_rows);
                    Ok(HistoryPage::token(
                        (positions, refused_rows),
                        page.next_page_cursor,
                        super::declaration::DECLARATION.history_paging,
                    ))
                },
            )
            .await?;
        positions.extend(page_positions);
        refused_rows.extend(page_refusals);
    }
    Ok(v1::PositionBatch {
        account_scope: request.account_scope.clone(),
        observed_at: Some(producer_timestamp_ms(now)),
        positions,
        freshness: None,
        refused_rows,
    })
}

/// Every linear settlement asset is discovered through the same paged catalogue
/// decoder as the public catalogue. No incomplete list can prove an account flat.
async fn linear_settlement_assets(
    scheduled: &BybitScheduledRestClient,
    caller: CallScope<'_>,
) -> Result<Vec<String>, DispatchFailure> {
    let bodies = page_history(
        super::declaration::DECLARATION.history_paging,
        caller,
        None::<String>,
        Vec::new(),
        |cursor: Option<String>, mut bodies: Vec<Vec<u8>>| async move {
            let plan = BybitExecutionCodec::linear_catalog_page(cursor.as_deref());
            let body = scheduled
                .public_request(&plan)
                .await
                .map_err(|error| bybit_error(error, None))?
                .body;
            let next = super::next_catalog_cursor(v1::MarketType::Futures, &body)
                .map_err(|error| decode_error(None, Some(&error)))?;
            bodies.push(body);
            Ok(HistoryPage::token(
                bodies,
                next,
                super::declaration::DECLARATION.history_paging,
            ))
        },
    )
    .await?;
    super::catalog::linear_settlement_assets(bodies.iter().map(Vec::as_slice))
        .map_err(|error| decode_error(None, Some(&error)))
}

async fn read_open_orders(
    scheduled: &BybitScheduledRestClient,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetOpenOrdersRequest,
    now: i64,
) -> Result<v1::OrderRecordBatch, DispatchFailure> {
    let market = BybitExecutionCodec::open_orders_market(request)
        .map_err(|error| plan_error(error.to_string(), None))?;
    let assets = if request.instrument.is_some() || market == v1::MarketType::Spot {
        vec![None]
    } else {
        linear_settlement_assets(scheduled, caller)
            .await?
            .into_iter()
            .map(Some)
            .collect()
    };
    let mut orders = Vec::new();
    let mut refused_rows = Vec::new();
    for asset in assets {
        let asset = asset.as_deref();
        let (page_orders, page_refusals) = page_history(
            super::declaration::DECLARATION.history_paging,
            caller,
            None::<String>,
            (Vec::new(), Vec::new()),
            |cursor: Option<String>, (mut orders, mut refused_rows): (Vec<v1::OrderRecord>, Vec<v1::RowRefusal>)| async move {
                let plan = BybitExecutionCodec::get_open_orders_page(request, cursor.as_deref(), asset)
                    .map_err(|error| plan_error(error.to_string(), None))?;
                let body = scheduled.request(account, &plan).await
                    .map_err(|error| bybit_error(error, None))?.body;
                let page = BybitExecutionResponseDecoder::decode_open_orders_page(request, &body, now)
                    .map_err(|error| decode_error(None, Some(&error)))?;
                orders.extend(page.batch.orders);
                refused_rows.extend(page.batch.refused_rows);
                Ok(HistoryPage::token(
                    (orders, refused_rows),
                    page.next_page_cursor,
                    super::declaration::DECLARATION.history_paging,
                ))
            },
        ).await?;
        orders.extend(page_orders);
        refused_rows.extend(page_refusals);
    }
    Ok(v1::OrderRecordBatch {
        orders,
        observed_at: Some(producer_timestamp_ms(now)),
        freshness: None,
        refused_rows,
    })
}

/// One order fact read by its own identity.
///
/// The realtime list holds only live orders, so a terminal order — including one
/// whose placement reply was lost — is resolved from the venue's own order
/// history, paged to exhaustion. An exhausted history is the venue reporting
/// that identity absent.
pub(super) async fn bybit_order_record(
    client: &BybitRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetOrderRequest,
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, DispatchFailure> {
    let scheduled = BybitScheduledRestClient::for_work_origin(
        client.clone(),
        authority.clone(),
        caller.client_id(),
        caller.work_origin(),
    );
    let plan = BybitExecutionCodec::get_order(request)
        .map_err(|error| plan_error(error.to_string(), None))?;
    let realtime = match scheduled.request(account, &plan).await {
        Ok(response) => {
            BybitExecutionResponseDecoder::decode_order(request, &response.body, observed_at_ms)
        }
        Err(error) if bybit_error_reports_absent(&error) => {
            Err(BybitResponseDecodeError::OrderAbsent)
        }
        Err(error) => return Err(bybit_error(error, None)),
    };
    match realtime {
        Ok(order) => return Ok(order),
        Err(BybitResponseDecodeError::OrderAbsent) => {}
        Err(error) => return Err(decode_error(None, Some(&error))),
    }
    let order = page_history(
        super::declaration::DECLARATION.history_paging,
        caller,
        None::<String>,
        None::<v1::OrderRecord>,
        |cursor: Option<String>, _state: Option<v1::OrderRecord>| {
            let scheduled = &scheduled;
            async move {
                let call = BybitExecutionCodec::get_order_history_page(request, cursor.as_deref())
                    .map_err(|error| plan_error(error.to_string(), None))?;
                let body = scheduled
                    .request(account, &call)
                    .await
                    .map_err(|error| bybit_error(error, None))?
                    .body;
                let page = BybitExecutionResponseDecoder::decode_order_history_page(
                    request,
                    &body,
                    observed_at_ms,
                )
                .map_err(|error| decode_error(None, Some(&error)))?;
                if let Some(order) = page.order {
                    return Ok(HistoryPage {
                        state: Some(order),
                        next: None,
                    });
                }
                Ok(HistoryPage::token(
                    None,
                    page.next_page_cursor,
                    super::declaration::DECLARATION.history_paging,
                ))
            }
        },
    )
    .await?;
    if let Some(order) = order {
        return Ok(order);
    }
    Err(DispatchFailure::operation(not_found_failure(
        "Bybit reports no such order in the realtime list or the order history",
    )))
}

/// Whether the venue answered the identity read with its own not-found code.
fn bybit_error_reports_absent(error: &BybitScheduledRestError) -> bool {
    matches!(
        error,
        BybitScheduledRestError::Client(BybitRestClientError::Api(context))
            if context.failure.kind == BybitFailureKind::NotFound
    )
}

/// Bybit's execution: one REST client on the unified account.
pub struct BybitExecution {
    client: BybitRestClient,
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
    let client = BybitRestClient::new(
        http,
        config.endpoints().clone(),
        credentials,
        config.http.spot_receive_window_ms,
    )
    .map_err(|_| ExecutionBuildError::ClientConstruction)?;
    Ok(Box::new(BybitExecution {
        client,
        authority,
        namespaces,
    }))
}

impl VenueExecution for BybitExecution {
    fn validate(&self, call: &ExecutionCall) -> Result<(), v1::Problem> {
        validate_bybit(call)
    }

    fn key_statement<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
    ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>> {
        Box::pin(async move {
            let scheduled = BybitScheduledRestClient::for_work_origin(
                self.client.clone(),
                self.authority.clone(),
                caller.client_id(),
                caller.work_origin(),
            );
            let plan = BybitExecutionCodec::get_api_key_information(v1::MarketType::Spot)
                .map_err(|error| read_failure(plan_error(error.to_string(), None)))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| read_failure(bybit_error(error, None)))?
                .body;
            BybitExecutionResponseDecoder::decode_key_statement(&body)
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
        Box::pin(execute_bybit(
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

    fn projection_wallets(&self, _selected: &[v1::WalletKind]) -> ProjectionWallets {
        ProjectionWallets {
            balances: vec![v1::WalletKind::Unified],
            orders: vec![v1::WalletKind::Spot, v1::WalletKind::Futures],
            positions: vec![v1::WalletKind::Unified],
        }
    }

    fn resync_instruments(
        &self,
        _wallet: v1::WalletKind,
    ) -> Result<ResyncInstruments, v1::Problem> {
        Ok(ResyncInstruments::Unfiltered)
    }

    /// The instrument's rules from the public instruments-info read; no signed
    /// read.
    fn execution_constraints<'a>(
        &'a self,
        caller: CallScope<'a>,
        instrument: &'a v1::InstrumentIdentity,
    ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>> {
        Box::pin(async move {
            let call = BybitExecutionCodec::instrument_info(instrument)
                .map_err(|error| read_failure(plan_error(error.to_string(), None)))?;
            let market = call.market_type();
            let scheduled = BybitScheduledRestClient::for_work_origin(
                self.client.clone(),
                self.authority.clone(),
                caller.client_id(),
                caller.work_origin(),
            );
            let raw = scheduled
                .public_request(&call)
                .await
                .map_err(|error| read_failure(bybit_error(error, None)))?;
            let venue = BybitExecutionResponseDecoder::decode_execution_constraints(
                market,
                &instrument.venue_symbol,
                &raw.body,
            )
            .map_err(|error| read_failure(decode_error(None, Some(&error))))?;
            Ok(ExecutionConstraintValues {
                no_minimum_notional: false,
                price_tick_steps: Vec::new(),
                price_tick: venue.price_tick,
                quantity_step: Some(venue.quantity_step),
                minimum_quantity: venue.minimum_quantity,
                minimum_notional: venue.minimum_notional,
                maximum_quantity: Some(venue.maximum_quantity),
                venue_symbol_live_order_cap: Some(super::declaration::LIVE_ORDER_CAP),
            })
        })
    }
}

pub(super) fn codec_problem(error: &super::BybitExecutionCodecError) -> v1::Problem {
    match error {
        super::BybitExecutionCodecError::Unsupported(detail) => {
            crate::venue::language::unsupported_problem(detail)
        }
        _ => crate::venue::language::invalid_problem(&error.to_string()),
    }
}
pub(super) fn codec_failure(
    error: super::BybitExecutionCodecError,
    operation: v1::ExecutionOperation,
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    match error {
        super::BybitExecutionCodecError::Unsupported(detail) => {
            DispatchFailure::operation(unsupported_failure(operation, detail))
        }
        _ => plan_error(error.to_string(), mutation),
    }
}
