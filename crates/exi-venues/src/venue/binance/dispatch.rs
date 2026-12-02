//! Binance's execution orchestration: what each call sends, how the reply
//! is read, and how a failure is classified.

use std::collections::BTreeMap;
use std::sync::Mutex;

use exi_contract::v1;
use futures_util::stream::{self, StreamExt};

use super::execution::TRANSFER_TYPES;
use super::{
    BinanceEndpoint, BinanceExecutionCodec, BinanceExecutionResponseDecoder, BinanceHttpMethod,
    BinanceRestClient, BinanceRestClientError, BinanceScheduledRestClient,
    BinanceScheduledRestError,
};
use crate::config_types::VenueConfig;
use crate::rest_authority::RestAuthority;
use crate::scheduler::RestWorkClass;
use crate::venue::dispatch::{
    cancel_all_reply, classify_bounded_fill_history, decode_error, dependency_failure, now_ms,
    observe_order, observe_orders, order_state_is_terminal, plan_error, read_failure,
    rest_authority_failure, string_parameter_u32, timestamp_ms, transport_failure,
    AuthenticatedFillHistory, OrderIdCache,
};
use crate::venue::error_chain;
use crate::venue::execution_seam::{
    ExecutionBuildError, ExecutionConstraintValues, KeyStatement, ProjectionWallets,
    ResyncInstruments, VenueExecution, VenueFuture,
};
use crate::venue::language::{
    terminal_failure, unsupported_failure, upstream_problem, CallScope, DispatchFailure,
    ExecutionCall, ExecutionReply, MutationDispatch,
};

use crate::venue::paging::{page_history, HistoryPage};

// Every fill-page order the record does not attribute costs one signed venue
// read on the per-account budget cancels draw from; four run at once.
const MAX_BINANCE_ORDER_ENRICHMENT_CONCURRENCY: usize = 4;

/// Binance's documented request weight of `GET /api/v3/exchangeInfo`.
const SPOT_EXCHANGE_INFO_WEIGHT: u32 = 20;

/// Binance's documented request weight of `GET /fapi/v1/exchangeInfo`.
const FUTURES_EXCHANGE_INFO_WEIGHT: u32 = 1;

pub struct BinanceExecutionContext<'a> {
    pub client: &'a BinanceRestClient,
    pub authority: &'a RestAuthority,
    pub order_ids: &'a Mutex<OrderIdCache>,
    pub recorded_orders: &'a dyn crate::venue::execution_seam::RecordedOrderIdentities,
    pub caller: CallScope<'a>,
    pub account: &'a v1::AccountIdentity,
    pub mutation: Option<MutationDispatch>,
}

pub fn validate_binance(call: &ExecutionCall) -> Result<(), v1::Problem> {
    super::order_commands::validate(call)?;
    super::account_history::validate(call)?;
    match call {
        ExecutionCall::PlaceOrder(request) => BinanceExecutionCodec::place_order(request).map(drop),
        ExecutionCall::CancelOrder(request) => {
            BinanceExecutionCodec::cancel_order(request).map(drop)
        }
        ExecutionCall::CancelAllOrders(request) => {
            BinanceExecutionCodec::cancel_all_orders(request).map(drop)
        }
        ExecutionCall::CancelReplaceOrder(request) => {
            BinanceExecutionCodec::cancel_replace_order(request).map(drop)
        }
        ExecutionCall::GetOrder(request) => BinanceExecutionCodec::get_order(request).map(drop),
        ExecutionCall::GetOpenOrders(request) => {
            BinanceExecutionCodec::get_open_orders(request).map(drop)
        }
        ExecutionCall::GetAccountSnapshot(request) => {
            BinanceExecutionCodec::get_account_snapshot(request).map(drop)
        }
        ExecutionCall::GetBalances(request) => {
            BinanceExecutionCodec::get_balances(request).map(drop)
        }
        ExecutionCall::GetPositions(request) => {
            BinanceExecutionCodec::get_positions(request).map(drop)
        }
        ExecutionCall::GetFills(request) => BinanceExecutionCodec::get_fills(request).map(drop),
        ExecutionCall::GetFundingIncome(request) => BinanceExecutionCodec::get_funding_income_page(
            request,
            timestamp_ms(request.start_time.as_ref().ok_or_else(|| {
                crate::venue::language::invalid_problem("funding start time is missing")
            })?)
            .map_err(|detail| crate::venue::language::invalid_problem(&detail))?,
            "FUNDING_FEE",
            0,
        )
        .map(drop),
        ExecutionCall::GetFeeRates(request) => {
            BinanceExecutionCodec::get_fee_rates(request).map(drop)
        }
        ExecutionCall::GetLeverageBrackets(request) => {
            BinanceExecutionCodec::get_leverage_brackets(request).map(drop)
        }
        ExecutionCall::Transfer(request) => BinanceExecutionCodec::transfer(request).map(drop),
        ExecutionCall::GetTransfer(request) => {
            BinanceExecutionCodec::get_transfer_page(request, TRANSFER_TYPES[0].0, 1).map(drop)
        }
        ExecutionCall::GetExternalTransfers(request) => {
            BinanceExecutionCodec::get_external_transfers(request).map(drop)
        }
        // An operation Binance does not serve passes here so that execution
        // answers it with the typed unsupported failure.
        _ => Ok(()),
    }
    .map_err(|error| crate::venue::language::invalid_problem(&error.to_string()))
}

pub async fn execute_binance(
    context: BinanceExecutionContext<'_>,
    call: &ExecutionCall,
    fill_history: &mut Option<AuthenticatedFillHistory>,
) -> Result<ExecutionReply, DispatchFailure> {
    let BinanceExecutionContext {
        client,
        authority,
        order_ids,
        recorded_orders,
        caller,
        account,
        mutation,
    } = context;
    let scheduled = BinanceScheduledRestClient::for_work_origin(
        client.clone(),
        authority.clone(),
        caller.client_id(),
        caller.work_origin(),
    );
    if let Some(reply) =
        super::order_commands::execute(&scheduled, account, call, mutation, caller).await?
    {
        return Ok(reply);
    }
    if let Some(reply) = super::account_history::execute(&scheduled, account, call, caller).await? {
        return Ok(reply);
    }
    let now = now_ms(mutation)?;
    let operation = call.operation();
    match call {
        ExecutionCall::PlaceOrder(request) => {
            let plan = BinanceExecutionCodec::place_order(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, mutation))?
                .body;
            let accepted =
                BinanceExecutionResponseDecoder::decode_order_acknowledgement(request, &body, now)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            observe_order(order_ids, Some(&accepted), mutation)?;
            Ok(ExecutionReply::PlaceOrder(v1::PlaceOrderResult {
                fills: Vec::new(),
                refused_rows: Vec::new(),
                outcome: Some(v1::place_order_result::Outcome::Accepted(Box::new(
                    accepted,
                ))),

                identity_reads: Vec::new(),
                record_problem: None,
            }))
        }
        ExecutionCall::CancelOrder(request) => {
            let plan = BinanceExecutionCodec::cancel_order(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, mutation))?
                .body;
            let canceled =
                BinanceExecutionResponseDecoder::decode_cancel_order(request, &body, now)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            observe_order(order_ids, canceled.order.as_ref(), mutation)?;
            Ok(ExecutionReply::CancelOrder(v1::CancelOrderResult {
                outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                    canceled,
                ))),

                identity_reads: Vec::new(),
                record_problem: None,
            }))
        }
        ExecutionCall::CancelAllOrders(request) => {
            let plan = BinanceExecutionCodec::cancel_all_orders(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, mutation))?
                .body;
            let results = BinanceExecutionResponseDecoder::decode_cancel_all(request, &body, now)
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            for result in &results {
                if let Some(v1::cancel_order_result::Outcome::Canceled(canceled)) = &result.outcome
                {
                    observe_order(order_ids, canceled.order.as_ref(), mutation)?;
                }
            }
            Ok(cancel_all_reply(results, now))
        }
        ExecutionCall::CancelReplaceOrder(request) => {
            let plan = BinanceExecutionCodec::cancel_replace_order(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, mutation))?
                .body;
            let replaced =
                BinanceExecutionResponseDecoder::decode_cancel_replace(request, &body, now)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            observe_order(order_ids, replaced.canceled_order.as_ref(), mutation)?;
            observe_order(order_ids, replaced.replacement_order.as_ref(), mutation)?;
            Ok(ExecutionReply::CancelReplaceOrder(
                v1::CancelReplaceOrderResult {
                    fills: Vec::new(),
                    refused_rows: Vec::new(),
                    outcome: Some(v1::cancel_replace_order_result::Outcome::Replaced(
                        Box::new(replaced),
                    )),

                    identity_reads: Vec::new(),
                    record_problem: None,
                },
            ))
        }
        ExecutionCall::GetOrder(request) => {
            let plan = BinanceExecutionCodec::get_order(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, None))?
                .body;
            let selector = request.order.as_ref().expect("validated order query");
            let record = BinanceExecutionResponseDecoder::decode_order_record(
                selector
                    .account_scope
                    .as_ref()
                    .expect("validated account scope"),
                selector.instrument.as_ref().expect("validated instrument"),
                &body,
                now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            observe_order(order_ids, Some(&record), None)?;
            Ok(ExecutionReply::GetOrder(v1::GetOrderResult {
                outcome: Some(v1::get_order_result::Outcome::Order(Box::new(record))),

                record_problem: None,
            }))
        }
        ExecutionCall::GetOpenOrders(request) => {
            let plan = BinanceExecutionCodec::get_open_orders(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, None))?
                .body;
            let batch = BinanceExecutionResponseDecoder::decode_open_orders(
                request
                    .account_scope
                    .as_ref()
                    .expect("validated account scope"),
                request.instrument.as_ref(),
                &body,
                now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            observe_orders(order_ids, &batch.orders)?;
            Ok(ExecutionReply::GetOpenOrders(v1::GetOpenOrdersResult {
                outcome: Some(v1::get_open_orders_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetAccountSnapshot(request) => {
            let plan = BinanceExecutionCodec::get_account_snapshot(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, None))?
                .body;
            let snapshot =
                BinanceExecutionResponseDecoder::decode_account_snapshot(request, &body, now)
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
            let plan = BinanceExecutionCodec::get_balances(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, None))?
                .body;
            let batch = BinanceExecutionResponseDecoder::decode_balances(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetBalances(v1::GetBalancesResult {
                outcome: Some(v1::get_balances_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetPositions(request) => {
            let plan = BinanceExecutionCodec::get_positions(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, None))?
                .body;
            let batch = BinanceExecutionResponseDecoder::decode_positions(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetPositions(v1::GetPositionsResult {
                outcome: Some(v1::get_positions_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetFills(request) => {
            let plan = BinanceExecutionCodec::get_fills(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let source_identity = plan.endpoint().path().to_owned();
            let page_limit = string_parameter_u32(plan.parameters(), "limit");
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, None))?
                .body;
            let fill_order_ids =
                BinanceExecutionResponseDecoder::fill_exchange_order_ids(request, &body)
                    .map_err(|error| decode_error(None, Some(&error)))?
                    .into_iter()
                    .collect::<Vec<_>>();
            let account_scope = request
                .account_scope
                .clone()
                .expect("validated fill account scope");
            let instrument = request
                .instrument
                .clone()
                .expect("validated fill instrument");
            // A process restart does not erase the venue identities in the record.
            // Scope this lookup to the returned page; venue order IDs can repeat
            // in another wallet or instrument.
            let mut known = recorded_orders
                .client_order_ids(&account_scope, &instrument, &fill_order_ids)
                .await
                .map_err(DispatchFailure::Ambiguous)?;
            let unattributed_ids = fill_order_ids
                .into_iter()
                .filter(|exchange_order_id| !known.contains_key(exchange_order_id))
                .collect::<Vec<_>>();
            let unattributed = attribute_fill_orders(
                &scheduled,
                caller,
                account,
                request,
                unattributed_ids,
                now,
                order_ids,
                &mut known,
            )
            .await?;
            let batch = BinanceExecutionResponseDecoder::decode_fills(
                request,
                &known,
                &unattributed,
                &body,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            *fill_history = Some(classify_bounded_fill_history(
                source_identity,
                page_limit,
                batch.fills.len() + batch.refused_rows.len(),
            ));
            Ok(ExecutionReply::GetFills(v1::GetFillsResult {
                outcome: Some(v1::get_fills_result::Outcome::Batch(batch)),
            }))
        }
        ExecutionCall::GetFundingIncome(request) => {
            let start = timestamp_ms(
                request
                    .start_time
                    .as_ref()
                    .expect("validated funding start"),
            )
            .map_err(|detail| plan_error(detail, None))?;
            let mut collected = (Vec::new(), Vec::new());
            for income_type in ["FUNDING_FEE", "SPECIAL_FUNDING_FEE"] {
                collected = page_history(
                    super::declaration::DECLARATION.history_paging,
                    caller,
                    (start, Vec::<(i64, String, String)>::new()),
                    collected,
                    |(start, boundary_ids), (mut records, mut refused_rows): (Vec<_>, Vec<_>)| {
                        let scheduled = &scheduled;
                        async move {
                            let plan = BinanceExecutionCodec::get_funding_income_page(
                                request,
                                start,
                                income_type,
                                boundary_ids.len(),
                            )
                            .map_err(|error| plan_error(error.to_string(), None))?;
                            let body = scheduled
                                .request(account, &plan)
                                .await
                                .map_err(|error| binance_error(error, None))?
                                .body;
                            let page = BinanceExecutionResponseDecoder::decode_funding_income_page(
                                request,
                                &body,
                                &boundary_ids,
                                string_parameter_u32(plan.parameters(), "limit")
                                    .expect("funding income request has a limit"),
                            )
                            .map_err(|error| match error {
                                super::BinanceResponseDecodeError::FundingIncomeCannotAdvance => {
                                    DispatchFailure::operation(terminal_failure(upstream_problem(
                                        &error.to_string(),
                                        v1::RetryDisposition::Terminal,
                                    )))
                                }
                                _ => decode_error(None, Some(&error)),
                            })?;
                            records.extend(page.batch.records);
                            refused_rows.extend(page.batch.refused_rows);
                            Ok(HistoryPage {
                                state: (records, refused_rows),
                                next: page.next,
                            })
                        }
                    },
                )
                .await?;
            }
            let (mut records, refused_rows) = collected;
            records.sort_by_key(|record| {
                record
                    .transact_time
                    .as_ref()
                    .expect("decoded income timestamp")
                    .epoch_value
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
            let plan = BinanceExecutionCodec::get_fee_rates(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, None))?
                .body;
            let snapshot = BinanceExecutionResponseDecoder::decode_fee_rates(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
                outcome: Some(v1::get_fee_rates_result::Outcome::Snapshot(Box::new(
                    snapshot,
                ))),
            }))
        }
        ExecutionCall::GetLeverageBrackets(request) => {
            let plan = BinanceExecutionCodec::get_leverage_brackets(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, None))?
                .body;
            // The clearance fee rate is public, in USD-M exchangeInfo.
            let info = BinanceExecutionCodec::futures_exchange_info();
            let info_body = scheduled
                .request(account, &info)
                .await
                .map_err(|error| binance_error(error, None))?
                .body;
            let clearance_fee = BinanceExecutionResponseDecoder::decode_liquidation_fee(
                request
                    .instrument
                    .as_ref()
                    .ok_or_else(|| plan_error("instrument is missing".to_owned(), None))?,
                &info_body,
                client.source_endpoint(info.endpoint()),
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            let snapshot = BinanceExecutionResponseDecoder::decode_leverage_brackets(
                request,
                &body,
                now,
                client.source_endpoint(plan.endpoint()),
                clearance_fee,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetLeverageBrackets(
                v1::GetLeverageBracketsResult {
                    outcome: Some(v1::get_leverage_brackets_result::Outcome::Snapshot(
                        Box::new(snapshot),
                    )),
                },
            ))
        }
        ExecutionCall::Transfer(request) => {
            let plan = BinanceExecutionCodec::transfer(request)
                .map_err(|error| plan_error(error.to_string(), mutation))?;
            let body = scheduled
                .request(account, &plan)
                .await
                .map_err(|error| binance_error(error, mutation))?
                .body;
            let transfer = BinanceExecutionResponseDecoder::decode_transfer(request, &body, now)
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::Transfer(v1::TransferResult {
                outcome: Some(v1::transfer_result::Outcome::Transfer(transfer)),

                record_problem: None,
            }))
        }
        ExecutionCall::GetExternalTransfers(request) => {
            let calls = BinanceExecutionCodec::get_external_transfers(request)
                .map_err(|error| plan_error(error.to_string(), None))?;
            let kinds = match request.kind {
                Some(value) => vec![v1::ExternalTransferKind::try_from(value)
                    .map_err(|_| plan_error("invalid external transfer kind".to_owned(), None))?],
                None => vec![
                    v1::ExternalTransferKind::Deposit,
                    v1::ExternalTransferKind::Withdrawal,
                ],
            };
            // Each kind is its own venue page under the request's limit; every
            // record read is answered, so the merge never drops one.
            let mut transfers = Vec::new();
            let mut refused_rows = Vec::new();
            for (call, kind) in calls.iter().zip(kinds) {
                let body = scheduled
                    .request(account, call)
                    .await
                    .map_err(|error| binance_error(error, None))?
                    .body;
                let (page, refused) = BinanceExecutionResponseDecoder::decode_external_transfers(
                    request, kind, &body,
                )
                .map_err(|error| decode_error(None, Some(&error)))?;
                transfers.extend(page);
                refused_rows.extend(refused);
            }
            transfers.sort_by(|left, right| {
                left.update_time
                    .as_ref()
                    .map(|timestamp| timestamp.epoch_value)
                    .cmp(
                        &right
                            .update_time
                            .as_ref()
                            .map(|timestamp| timestamp.epoch_value),
                    )
                    .then_with(|| left.transaction_id.cmp(&right.transaction_id))
            });
            Ok(ExecutionReply::GetExternalTransfers(
                v1::GetExternalTransfersResult {
                    outcome: Some(v1::get_external_transfers_result::Outcome::Batch(
                        v1::ExternalTransferBatch {
                            account: request.account.clone(),
                            transfers,
                            refused_rows,
                        },
                    )),
                },
            ))
        }
        ExecutionCall::GetTransfer(request) => {
            let Some(v1::get_transfer_request::TransferId::ExchangeTransferId(
                exchange_transfer_id,
            )) = request.transfer_id.as_ref()
            else {
                return Err(plan_error(
                    "Binance transfer reads need the exchange transfer id".to_owned(),
                    None,
                ));
            };
            // Binance has no read by id: each transfer type's history is paged
            // until the row appears.
            for transfer_type in TRANSFER_TYPES {
                let transfer = page_history(
                    super::declaration::DECLARATION.history_paging,
                    caller,
                    1_u32,
                    None,
                    |page, _| {
                        let scheduled = &scheduled;
                        async move {
                            let plan = BinanceExecutionCodec::get_transfer_page(
                                request,
                                transfer_type.0,
                                page,
                            )
                            .map_err(|error| plan_error(error.to_string(), None))?;
                            let body = scheduled
                                .request(account, &plan)
                                .await
                                .map_err(|error| binance_error(error, None))?
                                .body;
                            let decoded = BinanceExecutionResponseDecoder::decode_transfer_page(
                                request,
                                transfer_type,
                                exchange_transfer_id,
                                page,
                                &body,
                            )
                            .map_err(|error| decode_error(None, Some(&error)))?;
                            let next = if decoded.transfer.is_none() && decoded.more {
                                Some(
                                    page.checked_add(1)
                                        .ok_or_else(|| dependency_failure(None))?,
                                )
                            } else {
                                None
                            };
                            Ok(HistoryPage {
                                state: decoded.transfer,
                                next,
                            })
                        }
                    },
                )
                .await?;
                if let Some(transfer) = transfer {
                    return Ok(ExecutionReply::GetTransfer(v1::GetTransferResult {
                        outcome: Some(v1::get_transfer_result::Outcome::Transfer(transfer)),

                        record_problem: None,
                    }));
                }
            }
            // The history read without a start covers only Binance's last seven
            // days, so a miss says nothing about an older transfer.
            Err(DispatchFailure::operation(unsupported_failure(
                v1::ExecutionOperation::TransferQuery,
                &format!(
                    "Binance's universal-transfer history of the last seven days lists no \
                     tranId {exchange_transfer_id}; EXI reads no older transfer by id"
                ),
            )))
        }
        // The shared capability gate refuses an operation Binance's declaration
        // does not list, before dispatch.
        _ => Err(DispatchFailure::operation(unsupported_failure(
            operation,
            "operation is not supported by Binance",
        ))),
    }
}

/// Read each order a fill page names that the record does not attribute. The
/// answer holds, for each order still without a client identity, why: a read
/// that failed is that order's problem, and the page is answered either way.
#[allow(clippy::too_many_arguments)]
async fn attribute_fill_orders(
    scheduled: &BinanceScheduledRestClient,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetFillsRequest,
    mut pending: Vec<String>,
    observed_at_ms: i64,
    order_ids: &Mutex<OrderIdCache>,
    known: &mut BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, DispatchFailure> {
    let mut unattributed = BTreeMap::new();
    while !pending.is_empty() {
        if caller.deadline_elapsed() {
            for exchange_order_id in pending.drain(..) {
                unattributed.insert(
                    exchange_order_id,
                    "the caller's deadline elapsed before the order was read".to_owned(),
                );
            }
            break;
        }
        let taken = pending.len().min(MAX_BINANCE_ORDER_ENRICHMENT_CONCURRENCY);
        let chunk = pending.split_off(pending.len() - taken);
        let reads = stream::iter(chunk.into_iter().map(|exchange_order_id| async move {
            let outcome = read_fill_order(
                scheduled,
                account,
                request,
                &exchange_order_id,
                observed_at_ms,
            )
            .await;
            (exchange_order_id, outcome)
        }))
        .buffer_unordered(MAX_BINANCE_ORDER_ENRICHMENT_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
        for (exchange_order_id, outcome) in reads {
            match outcome {
                Ok((client_order_id, state)) => {
                    order_ids
                        .lock()
                        .map_err(|_| dependency_failure(None))?
                        .observe(
                            &exchange_order_id,
                            client_order_id.as_deref(),
                            order_state_is_terminal(state),
                        );
                    match client_order_id {
                        Some(client_order_id) => {
                            known.insert(exchange_order_id, client_order_id);
                        }
                        None => {
                            unattributed.insert(
                                exchange_order_id,
                                "the venue order carries no client order ID".to_owned(),
                            );
                        }
                    }
                }
                Err(detail) => {
                    unattributed.insert(exchange_order_id, detail);
                }
            }
        }
    }
    Ok(unattributed)
}

/// One order read by its venue id: its client identity and state.
async fn read_fill_order(
    scheduled: &BinanceScheduledRestClient,
    account: &v1::AccountIdentity,
    request: &v1::GetFillsRequest,
    exchange_order_id: &str,
    observed_at_ms: i64,
) -> Result<(Option<String>, i32), String> {
    let account_scope = request
        .account_scope
        .as_ref()
        .ok_or("the fill read names no account scope")?;
    let instrument = request
        .instrument
        .as_ref()
        .ok_or("the fill read names no instrument")?;
    let order_request = v1::GetOrderRequest {
        context: request.context.clone(),
        order: Some(v1::OrderSelector {
            account_scope: Some(account_scope.clone()),
            instrument: Some(instrument.clone()),
            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                exchange_order_id.to_owned(),
            )),
        }),
    };
    let plan =
        BinanceExecutionCodec::get_order(&order_request).map_err(|error| error.to_string())?;
    let body = scheduled
        .request(account, &plan)
        .await
        .map_err(|error| {
            let detail = error_chain(&error);
            tracing::warn!(error = %detail, "Binance fill order read failed");
            format!("the order read failed: {detail}")
        })?
        .body;
    let record = BinanceExecutionResponseDecoder::decode_order_record(
        account_scope,
        instrument,
        &body,
        observed_at_ms,
    )
    .map_err(|error| format!("the order read did not decode: {error}"))?;
    let order = record.order.ok_or("the order read named no order")?;
    if order.exchange_order_id.as_deref() != Some(exchange_order_id) {
        return Err("the order read named another order".to_owned());
    }
    Ok((order.client_order_id, record.state))
}

pub(super) fn binance_error(
    error: BinanceScheduledRestError,
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    // An API answer is logged where it is classified, a malformed one where
    // it is refused.
    if !matches!(
        &error,
        BinanceScheduledRestError::Client(
            BinanceRestClientError::Api(_)
                | BinanceRestClientError::InvalidResponse
                | BinanceRestClientError::ResponseTooLarge
        )
    ) {
        tracing::warn!(error = %error_chain(&error), "Binance execution request failed");
    }
    match error {
        BinanceScheduledRestError::Client(error) => match error {
            BinanceRestClientError::Transport {
                maybe_sent,
                incident,
                ..
            } => transport_failure(maybe_sent, mutation, incident),
            BinanceRestClientError::Api(context) => {
                let detail = format!(
                    "Binance API{}: {}",
                    crate::venue::dispatch::venue_code_text(context.failure.api_code.as_ref()),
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
            error @ (BinanceRestClientError::InvalidResponse
            | BinanceRestClientError::ResponseTooLarge) => decode_error(mutation, Some(&error)),
            BinanceRestClientError::Request(_) | BinanceRestClientError::SystemClock => {
                dependency_failure(mutation)
            }
        },
        BinanceScheduledRestError::Authority(error) => rest_authority_failure(error, mutation),
    }
}

/// Binance's execution: one REST client over the spot and futures endpoints,
/// and the order-id cache its fill attribution needs.
pub struct BinanceExecution {
    client: BinanceRestClient,
    authority: RestAuthority,
    order_ids: Mutex<OrderIdCache>,
}

pub fn execution(
    config: &VenueConfig,
    http: reqwest::Client,
    authority: RestAuthority,
) -> Result<Box<dyn VenueExecution>, ExecutionBuildError> {
    let credentials = config
        .credentials
        .as_ref()
        .ok_or(ExecutionBuildError::ClientConstruction)?;
    let client = BinanceRestClient::new(
        http,
        config.endpoints().clone(),
        credentials,
        config.http.spot_receive_window_ms,
    )
    .map_err(|_| ExecutionBuildError::ClientConstruction)?;
    Ok(Box::new(BinanceExecution {
        client,
        authority,
        order_ids: Mutex::new(OrderIdCache::default()),
    }))
}

impl VenueExecution for BinanceExecution {
    fn conditional_leg_client_ids<'a>(
        &self,
        request: &'a v1::PlaceConditionalOrderRequest,
    ) -> Box<dyn Iterator<Item = &'a str> + 'a> {
        let scope = request.account_scope.as_ref().expect("validated scope");
        let specification = request
            .specification
            .as_ref()
            .expect("validated specification");
        if scope.wallet == v1::WalletKind::Spot as i32 {
            if let Some(v1::conditional_order_specification::Form::Linked(group)) =
                &specification.form
            {
                return Box::new(group.legs.iter().map(|leg| {
                    leg.order
                        .as_ref()
                        .expect("validated leg")
                        .client_order_id
                        .as_str()
                }));
            }
        }
        Box::new(std::iter::empty())
    }

    fn public_history_key(&self) -> Option<crate::SecretValue> {
        Some(self.client.public_history_key())
    }

    fn validate(&self, call: &ExecutionCall) -> Result<(), v1::Problem> {
        validate_binance(call)
    }

    fn key_statement<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
    ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>> {
        Box::pin(async move {
            let scheduled = BinanceScheduledRestClient::for_work_origin(
                self.client.clone(),
                self.authority.clone(),
                caller.client_id(),
                caller.work_origin(),
            );
            let body = scheduled
                .request(account, &BinanceExecutionCodec::api_restrictions())
                .await
                .map_err(|error| read_failure(binance_error(error, None)))?
                .body;
            let mut statement = BinanceExecutionResponseDecoder::decode_key_statement(&body)
                .map_err(|error| read_failure(decode_error(None, Some(&error))))?;
            let body = scheduled
                .request(account, &BinanceExecutionCodec::account_identity())
                .await
                .map_err(|error| read_failure(binance_error(error, None)))?
                .body;
            statement.venue_account_id = BinanceExecutionResponseDecoder::decode_account_uid(&body)
                .map_err(|error| read_failure(decode_error(None, Some(&error))))?;
            Ok(statement)
        })
    }

    fn execute<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
        call: &'a ExecutionCall,
        mutation: Option<MutationDispatch>,
        fill_history: &'a mut Option<AuthenticatedFillHistory>,
        recorded_orders: &'a dyn crate::venue::execution_seam::RecordedOrderIdentities,
    ) -> VenueFuture<'a, Result<ExecutionReply, DispatchFailure>> {
        Box::pin(execute_binance(
            BinanceExecutionContext {
                client: &self.client,
                authority: &self.authority,
                order_ids: &self.order_ids,
                recorded_orders,
                caller,
                account,
                mutation,
            },
            call,
            fill_history,
        ))
    }

    fn projection_wallets(&self, selected: &[v1::WalletKind]) -> ProjectionWallets {
        ProjectionWallets::selected(selected, |wallet| wallet == v1::WalletKind::Futures)
    }

    fn resync_instruments(
        &self,
        _wallet: v1::WalletKind,
    ) -> Result<ResyncInstruments, v1::Problem> {
        Ok(ResyncInstruments::Unfiltered)
    }

    /// The instrument's rules from the market's public exchange information;
    /// no signed read.
    fn execution_constraints<'a>(
        &'a self,
        caller: CallScope<'a>,
        instrument: &'a v1::InstrumentIdentity,
    ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>> {
        Box::pin(async move {
            // Spot answers one symbol; futures answers every symbol.
            let (market, endpoint, weight, parameters) =
                match v1::MarketType::try_from(instrument.market_type) {
                    Ok(v1::MarketType::Spot) => (
                        v1::MarketType::Spot,
                        BinanceEndpoint::SpotExchangeInfo,
                        SPOT_EXCHANGE_INFO_WEIGHT,
                        vec![("symbol", instrument.venue_symbol.as_str())],
                    ),
                    Ok(v1::MarketType::Futures) => (
                        v1::MarketType::Futures,
                        BinanceEndpoint::FuturesExchangeInfo,
                        FUTURES_EXCHANGE_INFO_WEIGHT,
                        Vec::new(),
                    ),
                    _ => {
                        return Err(unsupported_failure(
                            v1::ExecutionOperation::ExecutionConstraints,
                            "instrument market is not spot or futures",
                        ))
                    }
                };
            let _permit = self
                .authority
                .acquire_public_for_work_origin(
                    caller.client_id(),
                    RestWorkClass::Reconciliation,
                    v1::ExiVenue::Binance,
                    market,
                    weight,
                    caller.work_origin(),
                )
                .map_err(|error| read_failure(rest_authority_failure(error, None)))?;
            let raw = self
                .client
                .request(endpoint, BinanceHttpMethod::Get, parameters)
                .await
                .map_err(|error| {
                    read_failure(binance_error(
                        BinanceScheduledRestError::Client(error),
                        None,
                    ))
                })?;
            let venue = BinanceExecutionResponseDecoder::decode_execution_constraints(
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
                minimum_quantity: Some(venue.minimum_quantity),
                minimum_notional: venue.minimum_notional,
                maximum_quantity: Some(venue.maximum_quantity),
                venue_symbol_live_order_cap: venue.venue_symbol_live_order_cap,
            })
        })
    }
}
