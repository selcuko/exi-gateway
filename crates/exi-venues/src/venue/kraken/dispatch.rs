//! Kraken's execution orchestration: what each call sends, how the reply is
//! read, and how a failure is classified.

use crate::venue::dispatch::{cancel_replace_acknowledged, observe_acknowledgement};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use exi_contract::v1;
use exi_contract::ValidateContract;

use super::catalog::decode_instrument_rules;
use super::{
    FuturesFillQuotePage, FuturesFillQuoteRefusal, FuturesFillQuoteRow, FuturesFillTotals,
    FuturesOpenOrderFillScope, FuturesOrderHistoryMatch, KrakenApiFailure, KrakenExecutionCodec,
    KrakenExecutionResponseDecoder, KrakenFailureKind, KrakenResponseError, KrakenRestCall,
    KrakenRestClient, KrakenRestClientError,
};
use crate::config_types::VenueConfig;
use crate::namespaces::Namespaces;
use crate::rest_authority::{AuthenticatedTransportRequestKind, RestAuthority, RestOrigin};
use crate::scheduler::RestWorkClass;
use crate::venue::add_venue_decimals;
use crate::venue::dispatch::{
    account_snapshot_reply, balances_reply, caller_deadline_failure, cancel_all_count_reply,
    cancel_all_reply, cancel_leg_result, decode_error, dependency_failure, fills_reply, now_ms,
    observe_order, open_orders_reply, order_reply, order_state_is_terminal, plan_error,
    plan_failure, positions_reply, post_acceptance_failure, producer_timestamp_ms, read_failure,
    rest_authority_failure, transport_failure, AuthenticatedFillHistory,
    AuthenticatedHistoryExhaustion, OrderIdCache,
};
use crate::venue::execution_seam::{
    ExecutionBuildError, ExecutionConstraintValues, KeyStatement, ProjectionWallets,
    ResyncInstruments, VenueExecution, VenueFuture,
};
use crate::venue::language::{
    invalid_problem, not_found_failure, terminal_failure, unsupported_failure, upstream_problem,
    CallScope, DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch,
};

use crate::venue::paging::{page_history, HistoryPage};

pub struct KrakenExecutionContext<'a> {
    pub client: &'a KrakenRestClient,
    pub authority: &'a RestAuthority,
    pub order_ids: &'a Mutex<OrderIdCache>,
    pub caller: CallScope<'a>,
    pub account: &'a v1::AccountIdentity,
    pub mutation: Option<MutationDispatch>,
    pub namespaces: &'a Namespaces,
}

pub fn validate_kraken(call: &ExecutionCall) -> Result<(), v1::Problem> {
    if super::coverage_dispatch::handles(call) {
        return super::coverage_dispatch::validate(call);
    }
    match call {
        ExecutionCall::PlaceOrder(request) => KrakenExecutionCodec::place_order(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::CancelOrder(request) => KrakenExecutionCodec::cancel_order(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::CancelAllOrders(request) => {
            if request
                .instrument
                .as_ref()
                .is_some_and(|instrument| instrument.market_type == v1::MarketType::Spot as i32)
            {
                request
                    .validate_contract()
                    .map_err(|error| crate::venue::dispatch::validation_problem(&error))
            } else {
                KrakenExecutionCodec::cancel_all_orders(request)
                    .map(drop)
                    .map_err(|error| crate::venue::dispatch::validation_problem(&error))
            }
        }
        ExecutionCall::CancelReplaceOrder(request) => {
            request
                .validate_contract()
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))?;
            request
                .canceled_order
                .as_ref()
                .and_then(|selector| selector.instrument.as_ref())
                .filter(|instrument| instrument.venue == v1::ExiVenue::Kraken as i32)
                .map(|_| ())
                .ok_or_else(|| {
                    crate::venue::language::invalid_problem(
                        "Kraken cancel-replace has the wrong venue",
                    )
                })
        }
        ExecutionCall::GetOrder(request) => KrakenExecutionCodec::get_order(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::GetOpenOrders(request) => KrakenExecutionCodec::get_open_orders(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::GetAccountSnapshot(request) => request
            .validate_contract()
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::GetBalances(request) => KrakenExecutionCodec::get_balances(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::GetPositions(request) => KrakenExecutionCodec::get_positions(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::GetFills(request) => KrakenExecutionCodec::get_fills(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::GetFundingIncome(request) => {
            KrakenExecutionCodec::get_funding_income_page(request, None)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        ExecutionCall::GetFeeRates(request) => KrakenExecutionCodec::get_fee_rates(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::Transfer(request) => KrakenExecutionCodec::transfer(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        ExecutionCall::GetExternalTransfers(request) => request
            .validate_contract()
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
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
    }
}

pub async fn execute_kraken(
    context: KrakenExecutionContext<'_>,
    call: &ExecutionCall,
    fill_history: &mut Option<AuthenticatedFillHistory>,
) -> Result<ExecutionReply, DispatchFailure> {
    if super::coverage_dispatch::handles(call) {
        return super::coverage_dispatch::execute(context, call).await;
    }
    let KrakenExecutionContext {
        client,
        authority,
        order_ids,
        caller,
        account,
        mutation,
        ..
    } = context;
    let now = now_ms(mutation)?;
    match call {
        ExecutionCall::EditOrder(_)
        | ExecutionCall::GetDerivativesConfiguration(_)
        | ExecutionCall::SetLeverage(_)
        | ExecutionCall::SetMarginModel(_)
        | ExecutionCall::GetLeverageBrackets(_) => Err(DispatchFailure::operation(
            unsupported_failure(call.operation(), "operation is not declared for this venue"),
        )),
        ExecutionCall::PlaceOrder(request) => {
            let plan = KrakenExecutionCodec::place_order(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body = send_kraken(client, authority, caller, account, &plan, mutation).await?;
            let acknowledged =
                KrakenExecutionResponseDecoder::decode_order_acknowledgement(request, &body, now)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            observe_acknowledgement(order_ids, &acknowledged, mutation)?;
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
            ensure_kraken_selector_identity(
                client, authority, order_ids, caller, account, request, mutation,
            )
            .await?;
            let canceled = kraken_cancel(
                client, authority, order_ids, caller, account, request, mutation, now,
            )
            .await?;
            Ok(ExecutionReply::CancelOrder(v1::CancelOrderResult {
                outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                    v1::CancelOrderSuccess {
                        order: Some(canceled),
                    },
                ))),

                identity_reads: Vec::new(),
                record_problem: None,
            }))
        }
        ExecutionCall::CancelAllOrders(request) => {
            let instrument = request
                .instrument
                .as_ref()
                .ok_or_else(|| decode_error(mutation, None))?;
            if instrument.market_type == v1::MarketType::Futures as i32 {
                // Futures lists the ids of the orders it cancelled and no order
                // facts, so the answer is the count of that list.
                let plan = KrakenExecutionCodec::cancel_all_orders(request)
                    .map_err(|error| plan_failure(&error, mutation))?;
                let body = send_kraken(client, authority, caller, account, &plan, mutation).await?;
                let count = KrakenExecutionResponseDecoder::decode_cancel_all_count(&body)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
                return Ok(cancel_all_count_reply(count, now));
            }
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
            let open_plan = KrakenExecutionCodec::get_open_orders(&open_request)
                .map_err(|error| plan_failure(&error, None))?;
            let open_body =
                send_kraken(client, authority, caller, account, &open_plan, None).await?;
            let batch = {
                let mut cache = order_ids.lock().map_err(|_| dependency_failure(None))?;
                KrakenExecutionResponseDecoder::decode_open_orders(
                    &open_request,
                    &open_body,
                    &mut cache,
                    None,
                    now,
                )
                .map_err(|error| decode_error(None, Some(&error)))?
            };
            // The spot market has no per-instrument cancel-all: every listed
            // order gets its own cancel, and each cancel's answer is reported.
            // An open order EXI cannot express cannot be cancelled by it and
            // must not block the orders it can express; that row's own refusal
            // is reported beside them, and no cancel is sent for it.
            let mut results =
                Vec::with_capacity(batch.orders.len().saturating_add(batch.refused_rows.len()));
            for order in batch.orders {
                let reference = order.order.ok_or_else(|| decode_error(None, None))?;
                let exchange_order_id = reference
                    .exchange_order_id
                    .ok_or_else(|| decode_error(None, None))?;
                let cancel_request = v1::CancelOrderRequest {
                    mutation: request.mutation.clone(),
                    order: Some(v1::OrderSelector {
                        account_scope: reference.account_scope,
                        instrument: reference.instrument,
                        order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                            exchange_order_id,
                        )),
                    }),
                };
                let outcome = kraken_cancel(
                    client,
                    authority,
                    order_ids,
                    caller,
                    account,
                    &cancel_request,
                    mutation,
                    now,
                )
                .await;
                results.push(cancel_leg_result(outcome));
            }
            for refusal in batch.refused_rows {
                tracing::warn!(row = %refusal.row, "Kraken cancel-all found an open order it cannot express");
                results.push(unexpressible_order_result(refusal));
            }
            Ok(cancel_all_reply(results, now))
        }
        ExecutionCall::CancelReplaceOrder(request) => {
            let selector = request
                .canceled_order
                .clone()
                .ok_or_else(|| decode_error(mutation, None))?;
            let query = v1::GetOrderRequest {
                context: Some(v1::ReadContext {
                    namespace: None,
                    whole_account: true,
                    venue_fresh: None,
                    context: caller.execution_context().cloned().map(Box::new),
                }),
                order: Some(selector.clone()),
            };
            let original =
                kraken_order_record(client, authority, order_ids, caller, account, &query, now)
                    .await?;
            if order_state_is_terminal(original.state) {
                return Err(DispatchFailure::operation(not_found_failure(
                    "Kraken cancel-replace target is already terminal",
                )));
            }
            let cancel = v1::CancelOrderRequest {
                mutation: request.mutation.clone(),
                order: Some(selector.clone()),
            };
            let cancel_plan = KrakenExecutionCodec::cancel_order(&cancel)
                .map_err(|error| plan_failure(&error, mutation))?;
            let cancel_body =
                send_kraken(client, authority, caller, account, &cancel_plan, mutation).await?;
            KrakenExecutionResponseDecoder::decode_cancel_order(&cancel, &cancel_body, now)
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            let canceled =
                kraken_order_record(client, authority, order_ids, caller, account, &query, now)
                    .await
                    .map_err(|error| post_acceptance_failure(error, &mutation))?;
            if !order_state_is_terminal(canceled.state) {
                return Err(DispatchFailure::Ambiguous(upstream_problem(
                    "Kraken accepted the cancellation but the order is still live",
                    v1::RetryDisposition::Retryable,
                )));
            }
            let replacement = v1::PlaceOrderRequest {
                mutation: request.mutation.clone(),
                account_scope: selector.account_scope.clone(),
                instrument: selector.instrument.clone(),
                side: request.replacement_side,
                order_type: v1::OrderType::Limit as i32,
                size: request.replacement_size.clone(),
                price: request.replacement_price.clone(),
                execution_constraint: original.execution_constraint,
                reduce_only: original.reduce_only.ok_or_else(|| {
                    DispatchFailure::operation(terminal_failure(invalid_problem(
                        "Kraken cancel-replace target reports no reduce-only flag",
                    )))
                })?,
                // Kraken places every order one-way.
                position_side: v1::PositionSide::OneWay as i32,
                margin_side_effect: v1::MarginSideEffect::None as i32,
                client_order_id: request.replacement_client_order_id.clone(),
                risk_reducing_exit: None,
                margin_mode: v1::MarginMode::Unspecified as i32,
                read_back: false,
            };
            let replacement_plan = KrakenExecutionCodec::place_order(&replacement)
                .map_err(|error| post_acceptance_failure(plan_failure(&error, None), &mutation))?;
            let replacement_body = send_kraken(
                client,
                authority,
                caller,
                account,
                &replacement_plan,
                mutation,
            )
            .await
            .map_err(|error| post_acceptance_failure(error.into(), &mutation))?;
            let acknowledged = KrakenExecutionResponseDecoder::decode_order_acknowledgement(
                &replacement,
                &replacement_body,
                now,
            )
            .map_err(|error| {
                post_acceptance_failure(decode_error(None, Some(&error)), &mutation)
            })?;
            observe_acknowledgement(order_ids, &acknowledged, mutation)?;
            let result = cancel_replace_acknowledged(canceled, acknowledged);
            result
                .validate_contract()
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::CancelReplaceOrder(
                v1::CancelReplaceOrderResult {
                    fills: Vec::new(),
                    refused_rows: Vec::new(),
                    outcome: Some(v1::cancel_replace_order_result::Outcome::Replaced(
                        Box::new(result),
                    )),

                    identity_reads: Vec::new(),
                    record_problem: None,
                },
            ))
        }
        ExecutionCall::GetOrder(request) => {
            let order =
                kraken_order_record(client, authority, order_ids, caller, account, request, now)
                    .await?;
            Ok(order_reply(order))
        }
        ExecutionCall::GetOpenOrders(request) => {
            let plan = KrakenExecutionCodec::get_open_orders(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_kraken(client, authority, caller, account, &plan, None).await?;
            let fill_totals = if request
                .account_scope
                .as_ref()
                .is_some_and(|scope| scope.wallet == v1::WalletKind::Futures as i32)
            {
                Some(
                    kraken_futures_open_order_fill_totals(
                        client, authority, caller, account, &body,
                    )
                    .await?,
                )
            } else {
                None
            };
            let batch = {
                let mut cache = order_ids.lock().map_err(|_| dependency_failure(None))?;
                KrakenExecutionResponseDecoder::decode_open_orders(
                    request,
                    &body,
                    &mut cache,
                    fill_totals.as_ref(),
                    now,
                )
                .map_err(|error| decode_error(None, Some(&error)))?
            };
            Ok(open_orders_reply(batch))
        }
        ExecutionCall::GetAccountSnapshot(request) => {
            let scope = request
                .account_scope
                .clone()
                .ok_or_else(|| decode_error(None, None))?;
            let balance_request = v1::GetBalancesRequest {
                context: request.context.clone(),
                account_scope: Some(scope.clone()),
                assets: Vec::new(),
            };
            let balance_plan = KrakenExecutionCodec::get_balances(&balance_request)
                .map_err(|error| plan_failure(&error, None))?;
            let balance_body =
                send_kraken(client, authority, caller, account, &balance_plan, None).await?;
            let observed_at = producer_timestamp_ms(now);
            let balances = if scope.wallet == v1::WalletKind::Spot as i32 {
                KrakenExecutionResponseDecoder::decode_spot_balances(
                    &balance_request,
                    &balance_body,
                    observed_at.clone(),
                )
            } else {
                KrakenExecutionResponseDecoder::decode_futures_balances(
                    &balance_request,
                    &balance_body,
                    observed_at.clone(),
                )
            }
            .map_err(|error| decode_error(None, Some(&error)))?;
            let mut refused_rows = balances.refused_rows;
            let positions = if scope.wallet == v1::WalletKind::Futures as i32 {
                let position_request = v1::GetPositionsRequest {
                    context: request.context.clone(),
                    account_scope: Some(scope.clone()),
                    instrument: None,
                };
                let position_plan = KrakenExecutionCodec::get_positions(&position_request)
                    .map_err(|error| plan_failure(&error, None))?;
                let ticker_plan = KrakenExecutionCodec::futures_tickers()
                    .map_err(|error| plan_failure(&error, None))?;
                let (position_body, ticker_body) = tokio::try_join!(
                    send_kraken(client, authority, caller, account, &position_plan, None),
                    send_kraken(client, authority, caller, account, &ticker_plan, None),
                )?;
                let batch = KrakenExecutionResponseDecoder::decode_positions(
                    &position_request,
                    &position_body,
                    &ticker_body,
                    observed_at.clone(),
                )
                .map_err(|error| decode_error(None, Some(&error)))?;
                refused_rows.extend(batch.refused_rows);
                batch.positions
            } else {
                Vec::new()
            };
            let spot_key_plan = KrakenExecutionCodec::spot_api_key_info()
                .map_err(|error| plan_failure(&error, None))?;
            let futures_key_plan = KrakenExecutionCodec::futures_api_key_check()
                .map_err(|error| plan_failure(&error, None))?;
            let (spot_key_body, futures_key_body) = tokio::try_join!(
                send_kraken(client, authority, caller, account, &spot_key_plan, None),
                send_kraken(client, authority, caller, account, &futures_key_plan, None),
            )?;
            let permissions = KrakenExecutionResponseDecoder::decode_permissions(
                &spot_key_body,
                &futures_key_body,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            let snapshot = v1::AccountSnapshot {
                account_scope: Some(scope),
                observed_at: Some(observed_at),
                permissions: Some(permissions),
                totals: None,
                balances: balances.balances,
                positions,
                source_update_time: None,

                freshness: None,

                snapshot_time: None,
                refused_rows,
            };
            Ok(account_snapshot_reply(snapshot))
        }
        ExecutionCall::GetBalances(request) => {
            let plan = KrakenExecutionCodec::get_balances(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_kraken(client, authority, caller, account, &plan, None).await?;
            let observed_at = producer_timestamp_ms(now);
            let batch = if request
                .account_scope
                .as_ref()
                .is_some_and(|scope| scope.wallet == v1::WalletKind::Spot as i32)
            {
                KrakenExecutionResponseDecoder::decode_spot_balances(request, &body, observed_at)
            } else {
                KrakenExecutionResponseDecoder::decode_futures_balances(request, &body, observed_at)
            }
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(balances_reply(batch))
        }
        ExecutionCall::GetPositions(request) => {
            let plan = KrakenExecutionCodec::get_positions(request)
                .map_err(|error| plan_failure(&error, None))?;
            let ticker_plan = KrakenExecutionCodec::futures_tickers()
                .map_err(|error| plan_failure(&error, None))?;
            let (body, tickers) = tokio::try_join!(
                send_kraken(client, authority, caller, account, &plan, None),
                send_kraken(client, authority, caller, account, &ticker_plan, None),
            )?;
            let batch = KrakenExecutionResponseDecoder::decode_positions(
                request,
                &body,
                &tickers,
                producer_timestamp_ms(now),
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(positions_reply(batch))
        }
        ExecutionCall::GetFills(request) => {
            let plan = KrakenExecutionCodec::get_fills(request)
                .map_err(|error| plan_failure(&error, None))?;
            let source_identity = plan.endpoint().path().to_owned();
            let body = send_kraken(client, authority, caller, account, &plan, None).await?;
            let market = request
                .instrument
                .as_ref()
                .and_then(|instrument| v1::MarketType::try_from(instrument.market_type).ok())
                .ok_or_else(|| decode_error(None, None))?;
            let (batch, continuation) = if market == v1::MarketType::Spot {
                let unnamed_orders = enrich_kraken_spot_fill_order_ids(
                    client, authority, order_ids, caller, account, &body,
                )
                .await?;
                let cache = order_ids.lock().map_err(|_| dependency_failure(None))?;
                KrakenExecutionResponseDecoder::decode_spot_fills(
                    request,
                    &body,
                    cache.client_order_ids(),
                    &unnamed_orders,
                )
            } else {
                KrakenExecutionResponseDecoder::decode_futures_fills(request, &body)
            }
            .map_err(|error| decode_error(None, Some(&error)))?;
            *fill_history = Some(AuthenticatedFillHistory {
                source_identity,
                page_count: 1,
                exhaustion: continuation.map_or(
                    AuthenticatedHistoryExhaustion::Exhausted,
                    |continuation_token| AuthenticatedHistoryExhaustion::Continues {
                        continuation_token,
                    },
                ),
            });
            Ok(fills_reply(batch))
        }
        ExecutionCall::GetFundingIncome(request) => {
            let (records, refused_rows) = page_history(
                super::declaration::DECLARATION.history_paging,
                caller,
                None::<String>,
                (BTreeMap::new(), Vec::new()),
                |continuation: Option<String>,
                 (mut records, mut refused_rows): (BTreeMap<String, _>, Vec<_>)| async move {
                    let plan = KrakenExecutionCodec::get_funding_income_page(
                        request,
                        continuation.as_deref(),
                    )
                    .map_err(|error| plan_failure(&error, None))?;
                    let body = send_kraken(client, authority, caller, account, &plan, None).await?;
                    let (page, next) =
                        KrakenExecutionResponseDecoder::decode_funding_income(request, &body)
                            .map_err(|error| decode_error(None, Some(&error)))?;
                    for record in page.records {
                        if let Some(previous) =
                            records.insert(record.transaction_id.clone(), record.clone())
                        {
                            if previous != record {
                                return Err(decode_error(None, None));
                            }
                        }
                    }
                    refused_rows.extend(page.refused_rows);
                    Ok(HistoryPage::token(
                        (records, refused_rows),
                        next,
                        super::declaration::DECLARATION.history_paging,
                    ))
                },
            )
            .await?;
            let batch = v1::FundingIncomeBatch {
                account_scope: request.account_scope.clone(),
                records: records.into_values().collect(),
                refused_rows,
            };
            Ok(ExecutionReply::GetFundingIncome(
                v1::GetFundingIncomeResult {
                    outcome: Some(v1::get_funding_income_result::Outcome::Batch(batch)),
                },
            ))
        }
        ExecutionCall::GetFeeRates(request) => {
            let plan = KrakenExecutionCodec::get_fee_rates(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_kraken(client, authority, caller, account, &plan, None).await?;
            let snapshot = KrakenExecutionResponseDecoder::decode_fee_rates(
                request,
                &body,
                producer_timestamp_ms(now),
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
                outcome: Some(v1::get_fee_rates_result::Outcome::Snapshot(Box::new(
                    snapshot,
                ))),
            }))
        }
        ExecutionCall::Transfer(request) => {
            let plan = KrakenExecutionCodec::transfer(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body = send_kraken(client, authority, caller, account, &plan, mutation).await?;
            let transfer = KrakenExecutionResponseDecoder::decode_transfer(request, &body, now)
                .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::Transfer(v1::TransferResult {
                outcome: Some(v1::transfer_result::Outcome::Transfer(transfer)),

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
            // Every record read is answered, so merging the two kinds never
            // drops one; the core answers the request's limit from the record.
            let mut transfers = Vec::new();
            let mut refused_rows = Vec::new();
            for kind in kinds {
                let plan = KrakenExecutionCodec::external_transfers(kind)
                    .map_err(|error| plan_failure(&error, None))?;
                let body = send_kraken(client, authority, caller, account, &plan, None).await?;
                let (page, refused) =
                    KrakenExecutionResponseDecoder::decode_external_transfers(request, kind, &body)
                        .map_err(|error| decode_error(None, Some(&error)))?;
                transfers.extend(page);
                refused_rows.extend(refused);
            }
            transfers.sort_by_key(|record| {
                record
                    .update_time
                    .as_ref()
                    .map(|timestamp| timestamp.epoch_value)
            });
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
        ExecutionCall::MutateLoan(_) => Err(DispatchFailure::operation(unsupported_failure(
            v1::ExecutionOperation::LoanMutation,
            "Kraken borrowing and repayment are unsupported",
        ))),
        ExecutionCall::GetBorrowCapacity(_)
        | ExecutionCall::GetBorrowInterest(_)
        | ExecutionCall::GetNextBorrowRate(_) => Err(DispatchFailure::operation(
            unsupported_failure(call.operation(), "Kraken borrowing is unsupported"),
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

pub(super) async fn ensure_kraken_selector_identity(
    client: &KrakenRestClient,
    authority: &RestAuthority,
    order_ids: &Mutex<OrderIdCache>,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::CancelOrderRequest,
    mutation: Option<MutationDispatch>,
) -> Result<(), DispatchFailure> {
    let selector = request
        .order
        .as_ref()
        .ok_or_else(|| decode_error(mutation, None))?;
    let Some(v1::order_selector::OrderId::ExchangeOrderId(exchange_id)) =
        selector.order_id.as_ref()
    else {
        return Ok(());
    };
    if order_ids
        .lock()
        .map_err(|_| dependency_failure(mutation))?
        .client_order_ids()
        .contains_key(exchange_id)
    {
        return Ok(());
    }
    let query = v1::GetOrderRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            whole_account: true,
            venue_fresh: None,
            context: caller.execution_context().cloned().map(Box::new),
        }),
        order: Some(selector.clone()),
    };
    kraken_order_record(
        client,
        authority,
        order_ids,
        caller,
        account,
        &query,
        now_ms(mutation)?,
    )
    .await?;
    Ok(())
}

/// One cancel and the order read that states its outcome.
#[allow(clippy::too_many_arguments)]
async fn kraken_cancel(
    client: &KrakenRestClient,
    authority: &RestAuthority,
    order_ids: &Mutex<OrderIdCache>,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::CancelOrderRequest,
    mutation: Option<MutationDispatch>,
    now: i64,
) -> Result<v1::OrderRecord, DispatchFailure> {
    let plan = KrakenExecutionCodec::cancel_order(request)
        .map_err(|error| plan_failure(&error, mutation))?;
    let body = send_kraken(client, authority, caller, account, &plan, mutation).await?;
    KrakenExecutionResponseDecoder::decode_cancel_order(request, &body, now)
        .map_err(|error| decode_error(mutation, Some(&error)))?;
    let query = crate::venue::dispatch::order_query(
        request
            .order
            .clone()
            .ok_or_else(|| decode_error(mutation, None))?,
        caller.execution_context(),
    );
    let canceled = kraken_order_record(client, authority, order_ids, caller, account, &query, now)
        .await
        .map_err(|error| post_acceptance_failure(error, &mutation))?;
    if !order_state_is_terminal(canceled.state) {
        return Err(DispatchFailure::Ambiguous(upstream_problem(
            "Kraken accepted the cancellation but the order is still live",
            v1::RetryDisposition::Retryable,
        )));
    }
    observe_order(order_ids, Some(&canceled), mutation)?;
    Ok(canceled)
}

pub(super) async fn kraken_order_record(
    client: &KrakenRestClient,
    authority: &RestAuthority,
    order_ids: &Mutex<OrderIdCache>,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetOrderRequest,
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, DispatchFailure> {
    let selector = request
        .order
        .as_ref()
        .ok_or_else(|| decode_error(None, None))?;
    let futures_selector = selector
        .instrument
        .as_ref()
        .is_some_and(|instrument| instrument.market_type == v1::MarketType::Futures as i32);
    if futures_selector {
        let order = page_history(
            super::declaration::DECLARATION.history_paging,
            caller,
            None::<String>,
            None::<v1::OrderRecord>,
            |continuation: Option<String>, _state| async move {
                let plan = KrakenExecutionCodec::futures_order_history_page(
                    request,
                    continuation.as_deref(),
                )
                .map_err(|error| plan_failure(&error, None))?;
                let body = send_kraken(client, authority, caller, account, &plan, None).await?;
                let (matched, next) =
                    KrakenExecutionResponseDecoder::futures_order_history_match(request, &body)
                        .map_err(|error| decode_error(None, Some(&error)))?;
                let fill_totals = match matched {
                    FuturesOrderHistoryMatch::NotOnPage => {
                        let Some(next) = next else {
                            return Err(DispatchFailure::operation(not_found_failure(
                                "Kraken Futures order was not found in authenticated history",
                            )));
                        };

                        return Ok(HistoryPage {
                            state: None,
                            next: Some(Some(next)),
                        });
                    }
                    FuturesOrderHistoryMatch::Unfilled => FuturesFillTotals::default(),
                    FuturesOrderHistoryMatch::Filled(scope) => {
                        kraken_futures_fill_totals(
                            client,
                            authority,
                            caller,
                            account,
                            std::slice::from_ref(&scope),
                        )
                        .await?
                    }
                };
                let mut cache = order_ids.lock().map_err(|_| dependency_failure(None))?;
                let (record, _) =
                    KrakenExecutionResponseDecoder::decode_futures_order_history_page(
                        request,
                        &body,
                        &mut cache,
                        &fill_totals,
                        observed_at_ms,
                    )
                    .map_err(|error| decode_error(None, Some(&error)))?;
                Ok(HistoryPage {
                    state: Some(record.ok_or_else(|| decode_error(None, None))?),
                    next: None,
                })
            },
        )
        .await?;
        return order.ok_or_else(|| dependency_failure(None));
    }
    let spot_client_selector = matches!(
        (
            selector
                .instrument
                .as_ref()
                .map(|instrument| instrument.market_type),
            selector.order_id.as_ref(),
        ),
        (
            Some(value),
            Some(v1::order_selector::OrderId::ClientOrderId(_))
        ) if value == v1::MarketType::Spot as i32
    );
    let plan =
        KrakenExecutionCodec::get_order(request).map_err(|error| plan_failure(&error, None))?;
    let body = send_kraken(client, authority, caller, account, &plan, None).await?;
    let decoded = {
        let mut cache = order_ids.lock().map_err(|_| dependency_failure(None))?;
        KrakenExecutionResponseDecoder::decode_order(request, &body, &mut cache, observed_at_ms)
    };
    match decoded {
        Ok(record) => Ok(record),
        Err(KrakenResponseError::OrderNotFound) if spot_client_selector => {
            let closed = KrakenExecutionCodec::closed_order_for_client(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_kraken(client, authority, caller, account, &closed, None).await?;
            let mut cache = order_ids.lock().map_err(|_| dependency_failure(None))?;
            KrakenExecutionResponseDecoder::decode_order(request, &body, &mut cache, observed_at_ms)
                .map_err(|error| decode_error(None, Some(&error)))
        }
        Err(error) => Err(decode_error(None, Some(&error))),
    }
}

/// Read the client order id of every order the trades name that the cache does
/// not hold. Returns the orders Kraken states without one.
async fn enrich_kraken_spot_fill_order_ids(
    client: &KrakenRestClient,
    authority: &RestAuthority,
    order_ids: &Mutex<OrderIdCache>,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    fill_body: &[u8],
) -> Result<BTreeSet<String>, DispatchFailure> {
    let identifiers = KrakenExecutionResponseDecoder::spot_fill_order_ids(fill_body)
        .map_err(|error| decode_error(None, Some(&error)))?;
    let unknown = {
        let cache = order_ids.lock().map_err(|_| dependency_failure(None))?;
        identifiers
            .into_iter()
            .filter(|identifier| !cache.client_order_ids.contains_key(identifier))
            .collect::<Vec<_>>()
    };
    let mut unnamed_orders = BTreeSet::new();
    for chunk in unknown.chunks(50) {
        let plan = KrakenExecutionCodec::spot_query_orders_by_exchange_ids(chunk)
            .map_err(|error| plan_failure(&error, None))?;
        let body = send_kraken(client, authority, caller, account, &plan, None).await?;
        let mut cache = order_ids.lock().map_err(|_| dependency_failure(None))?;
        KrakenExecutionResponseDecoder::remember_spot_query_orders(
            &body,
            &mut cache,
            &mut unnamed_orders,
        )
        .map_err(|error| decode_error(None, Some(&error)))?;
    }
    Ok(unnamed_orders)
}

async fn kraken_futures_open_order_fill_totals(
    client: &KrakenRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    open_orders_body: &[u8],
) -> Result<FuturesFillTotals, DispatchFailure> {
    let scopes = KrakenExecutionResponseDecoder::futures_open_order_fill_scopes(open_orders_body)
        .map_err(|error| decode_error(None, Some(&error)))?;
    kraken_futures_fill_totals(client, authority, caller, account, &scopes).await
}

async fn kraken_futures_fill_totals(
    client: &KrakenRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    scopes: &[FuturesOpenOrderFillScope],
) -> Result<FuturesFillTotals, DispatchFailure> {
    let mut totals = FuturesFillTotals::default();
    let mut seen_executions = BTreeSet::new();
    for scope in scopes {
        (totals, seen_executions) = page_history(
            super::declaration::DECLARATION.history_paging,
            caller,
            None::<String>,
            (totals, seen_executions),
            |continuation: Option<String>, (mut totals, mut seen_executions)| async move {
                let call = KrakenExecutionCodec::futures_fill_totals_page(
                    &scope.native_symbol,
                    scope.since_ms,
                    continuation.as_deref(),
                )
                .map_err(|error| plan_failure(&error, None))?;
                let body = send_kraken(client, authority, caller, account, &call, None).await?;
                let page = KrakenExecutionResponseDecoder::futures_fill_quote_rows_page(&body)
                    .map_err(|error| decode_error(None, Some(&error)))?;
                let FuturesFillQuotePage {
                    rows,
                    refused,
                    continuation,
                } = page;
                accumulate_kraken_fill_quote_rows(
                    &mut totals,
                    &mut seen_executions,
                    rows,
                    refused,
                    &scope.order_ids,
                )?;
                Ok(HistoryPage::token(
                    (totals, seen_executions),
                    continuation,
                    super::declaration::DECLARATION.history_paging,
                ))
            },
        )
        .await?;
    }
    Ok(totals)
}

/// Charge every execution element that did not decode to the orders whose
/// total it could change. An element that names no readable order could
/// belong to any of the scope's orders, so it charges every one of them.
fn accumulate_kraken_fill_quote_rows(
    totals: &mut FuturesFillTotals,
    seen_executions: &mut BTreeSet<String>,
    rows: Vec<FuturesFillQuoteRow>,
    refused: Vec<FuturesFillQuoteRefusal>,
    order_ids: &BTreeSet<String>,
) -> Result<(), DispatchFailure> {
    for (execution_id, order_id, quote) in rows {
        if !order_ids.contains(&order_id) || !seen_executions.insert(execution_id) {
            continue;
        }
        match totals.totals.get_mut(&order_id) {
            Some(total) => {
                *total = add_venue_decimals(total, &quote)
                    .map_err(|error| decode_error(None, Some(&error)))?;
            }
            None => {
                totals.totals.insert(order_id, quote);
            }
        }
    }
    for refusal in refused {
        match refusal.order_id {
            Some(order_id) => {
                if order_ids.contains(&order_id) {
                    totals
                        .refused_orders
                        .entry(order_id)
                        .or_insert(refusal.reason);
                }
            }
            None => {
                for order_id in order_ids {
                    totals
                        .refused_orders
                        .entry(order_id.clone())
                        .or_insert_with(|| refusal.reason.clone());
                }
            }
        }
    }
    Ok(())
}

pub(super) struct KrakenDispatchFailure {
    pub failure: DispatchFailure,
    pub phase: Option<v1::TransportFailurePhase>,
}
impl From<DispatchFailure> for KrakenDispatchFailure {
    fn from(failure: DispatchFailure) -> Self {
        Self {
            failure,
            phase: None,
        }
    }
}
impl From<KrakenDispatchFailure> for DispatchFailure {
    fn from(error: KrakenDispatchFailure) -> Self {
        error.failure
    }
}

pub(super) async fn send_kraken(
    client: &KrakenRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &KrakenRestCall,
    mutation: Option<MutationDispatch>,
) -> Result<Vec<u8>, KrakenDispatchFailure> {
    if caller.deadline_elapsed() {
        return Err(caller_deadline_failure().into());
    }
    let origin = RestOrigin::from_url(client.base_url(call.endpoint().market_type()))
        .map_err(|error| rest_authority_failure(error, mutation))?;
    let request_kind = if mutation.is_some() {
        AuthenticatedTransportRequestKind::Mutation
    } else {
        AuthenticatedTransportRequestKind::ReadOnly
    };
    let mut transport_permit = authority
        .acquire_transport_for_work_origin(&origin, request_kind, caller.work_origin())
        .map_err(|error| rest_authority_failure(error, mutation))?;
    let permit = match call.rate_pool() {
        Some(pool) => authority.acquire_authenticated_pool_for_work_origin(
            caller.client_id(),
            call.work_class(),
            account,
            call.endpoint().market_type(),
            call.counter_cost().max(1),
            caller.work_origin(),
            pool,
        ),
        None => authority.acquire_authenticated_for_work_origin(
            caller.client_id(),
            call.work_class(),
            account,
            call.endpoint().market_type(),
            call.counter_cost().max(1),
            caller.work_origin(),
        ),
    }
    .map_err(|error| rest_authority_failure(error, mutation))?;
    let mut result = client.request(call).await;
    drop(permit);
    match &mut result {
        Ok(_) | Err(KrakenRestClientError::Api(_)) => transport_permit
            .observe_decoded_reply()
            .map_err(|error| rest_authority_failure(error, mutation))?,
        Err(KrakenRestClientError::Transport {
            phase, incident, ..
        }) => {
            *incident = Some(Box::new(
                transport_permit
                    .observe_failure(*phase)
                    .map_err(|error| rest_authority_failure(error, mutation))?,
            ));
        }
        Err(KrakenRestClientError::InvalidResponse)
        | Err(KrakenRestClientError::ResponseTooLarge) => {
            transport_permit
                .observe_failure(
                    crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
                )
                .map_err(|error| rest_authority_failure(error, mutation))?;
        }
        Err(KrakenRestClientError::Request(_)) => {}
    }
    if let Err(KrakenRestClientError::Api(failure)) = &result {
        if matches!(
            failure.kind,
            KrakenFailureKind::RateLimited | KrakenFailureKind::IpBan
        ) {
            let retry_after = Duration::from_secs(failure.retry_after_s.unwrap_or(1).max(1));
            if let Some(seconds) = failure.retry_after_s {
                if let Err(error) = authority.record_venue_deferral(
                    &origin,
                    account,
                    call.endpoint().market_type(),
                    Duration::from_secs(seconds),
                    &kraken_deferral_evidence(failure),
                ) {
                    tracing::warn!(%error, "failed to record Kraken's own deferral");
                }
            }
            if let Err(error) = authority.throttle_authenticated_scope(
                account,
                call.endpoint().market_type(),
                retry_after,
            ) {
                tracing::warn!(%error, "failed to teach Kraken throttling to REST authority");
            }
        }
    }
    result.map(|response| response.body).map_err(|error| {
        let phase = match &error {
            KrakenRestClientError::Transport { phase, .. } => Some(phase.fact_phase()),
            KrakenRestClientError::InvalidResponse | KrakenRestClientError::ResponseTooLarge => {
                Some(v1::TransportFailurePhase::UndecodableResponse)
            }
            KrakenRestClientError::Request(_) => Some(v1::TransportFailurePhase::PreDispatchBuild),
            KrakenRestClientError::Api(_) => None,
        };
        KrakenDispatchFailure {
            failure: kraken_error(error, mutation),
            phase,
        }
    })
}

/// Kraken's own refusal as evidence for a deferral: its HTTP status, native
/// error code, and the message it sent.
fn kraken_deferral_evidence(failure: &KrakenApiFailure) -> String {
    match &failure.code {
        Some(code) => format!(
            "Kraken HTTP {} code {code}: {}",
            failure.http_status, failure.message
        ),
        None => format!("Kraken HTTP {}: {}", failure.http_status, failure.message),
    }
}

pub(super) fn kraken_error(
    error: KrakenRestClientError,
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    match error {
        KrakenRestClientError::Transport {
            maybe_sent,
            incident,
            ..
        } => transport_failure(maybe_sent, mutation, incident),
        KrakenRestClientError::Api(failure) => {
            let detail = format!(
                "Kraken API{}: {}",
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
        error @ (KrakenRestClientError::InvalidResponse
        | KrakenRestClientError::ResponseTooLarge) => decode_error(mutation, Some(&error)),
        KrakenRestClientError::Request(_) => dependency_failure(mutation),
    }
}

/// Kraken's execution: one REST client over both markets and the order-id
/// cache its fill attribution needs.
pub struct KrakenExecution {
    client: KrakenRestClient,
    authority: RestAuthority,
    order_ids: Mutex<OrderIdCache>,
    namespaces: Namespaces,
}

pub fn execution(
    config: &VenueConfig,
    http: reqwest::Client,
    authority: RestAuthority,
    namespaces: Namespaces,
) -> Result<Box<dyn VenueExecution>, ExecutionBuildError> {
    Ok(Box::new(build_execution(
        config, http, authority, namespaces,
    )?))
}

pub(super) fn build_execution(
    config: &VenueConfig,
    http: reqwest::Client,
    authority: RestAuthority,
    namespaces: Namespaces,
) -> Result<KrakenExecution, ExecutionBuildError> {
    let credentials = config
        .credentials
        .as_ref()
        .ok_or(ExecutionBuildError::ClientConstruction)?;
    let client = KrakenRestClient::new(
        http,
        config.endpoints(),
        credentials,
        config
            .settings
            .require::<super::config::Settings>()?
            .futures_credentials
            .as_ref()
            .ok_or(ExecutionBuildError::ClientConstruction)?,
    )
    .map_err(|_| ExecutionBuildError::ClientConstruction)?;
    Ok(KrakenExecution {
        client,
        authority,
        order_ids: Mutex::new(OrderIdCache::default()),
        namespaces,
    })
}

impl VenueExecution for KrakenExecution {
    fn validate(&self, call: &ExecutionCall) -> Result<(), v1::Problem> {
        validate_kraken(call)
    }

    fn key_statement<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
    ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>> {
        Box::pin(async move {
            let spot_plan = KrakenExecutionCodec::spot_api_key_info()
                .map_err(|error| read_failure(plan_failure(&error, None)))?;
            let futures_plan = KrakenExecutionCodec::futures_api_key_check()
                .map_err(|error| read_failure(plan_failure(&error, None)))?;
            let (spot_body, futures_body) = tokio::try_join!(
                send_kraken(
                    &self.client,
                    &self.authority,
                    caller,
                    account,
                    &spot_plan,
                    None
                ),
                send_kraken(
                    &self.client,
                    &self.authority,
                    caller,
                    account,
                    &futures_plan,
                    None
                ),
            )
            .map_err(|error| read_failure(error.failure))?;
            KrakenExecutionResponseDecoder::decode_key_statement(&spot_body, &futures_body)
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
        Box::pin(execute_kraken(
            KrakenExecutionContext {
                client: &self.client,
                authority: &self.authority,
                order_ids: &self.order_ids,
                caller,
                account,
                mutation,
                namespaces: &self.namespaces,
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

    /// The instrument's rules from Kraken's public instrument data: spot
    /// AssetPairs for the one pair, or the futures instrument list.
    fn execution_constraints<'a>(
        &'a self,
        caller: CallScope<'a>,
        instrument: &'a v1::InstrumentIdentity,
    ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>> {
        Box::pin(async move {
            let (call, native_symbol) = KrakenExecutionCodec::instrument_rules(instrument)
                .map_err(|error| read_failure(plan_failure(&error, None)))?;
            let market = call.endpoint().market_type();
            let _permit = self
                .authority
                .acquire_public_for_work_origin(
                    caller.client_id(),
                    RestWorkClass::Reconciliation,
                    v1::ExiVenue::Kraken,
                    market,
                    1,
                    caller.work_origin(),
                )
                .map_err(|error| read_failure(rest_authority_failure(error, None)))?;
            let raw = self
                .client
                .request(&call)
                .await
                .map_err(|error| read_failure(kraken_error(error, None)))?;
            decode_instrument_rules(market, &native_symbol, &raw.body)
                .map_err(|error| read_failure(decode_error(None, Some(&error))))
        })
    }
}

impl crate::venue::administration_seam::VenueAccountConfiguration for KrakenExecution {
    fn read_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::GetAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::GetAccountConfigurationResult> {
        Box::pin(async move {
            let scope = request
                .account_scope
                .as_ref()
                .expect("validated account configuration scope");
            if scope.wallet != v1::WalletKind::Futures as i32 || request.instrument.is_none() {
                return v1::GetAccountConfigurationResult {
                    outcome: Some(v1::get_account_configuration_result::Outcome::Failure(
                        unsupported_failure(
                            v1::ExecutionOperation::DerivativesConfiguration,
                            "Kraken account settings require a futures instrument",
                        ),
                    )),
                };
            }
            let operation = async {
                let plan = KrakenRestCall::new(
                    super::execution::KrakenEndpoint::FuturesLeveragePreferences,
                    super::execution::KrakenHttpMethod::Get,
                    Vec::<(String, String)>::new(),
                )
                .map_err(|e| plan_failure(&e, None))?;
                let now = now_ms(None)?;
                let body = send_kraken(
                    &self.client,
                    &self.authority,
                    CallScope::new(caller, None),
                    scope.account.as_ref().expect("validated account"),
                    &plan,
                    None,
                )
                .await?;
                let config = super::coverage_dispatch::configuration(
                    scope,
                    request.instrument.as_ref(),
                    &body,
                    now,
                )
                .map_err(|e| decode_error(None, Some(&e)))?;
                Ok::<_, DispatchFailure>(v1::AccountConfiguration {
                    account_scope: request.account_scope.clone(),
                    instrument: request.instrument.clone(),
                    // Kraken nets opposite orders on the same contract; hedge mode is not offered.
                    position_mode: Some(v1::PositionMode::OneWay as i32),
                    margin_mode: config
                        .custom_leverage
                        .as_ref()
                        .map(|_| v1::MarginMode::Isolated as i32),
                    margin_mode_is_account_wide: config.custom_leverage.as_ref().map(|_| false),
                    long_leverage: config.custom_leverage.clone(),
                    short_leverage: config.custom_leverage,
                    observed_at: config.observed_at,
                    source: "GET /derivatives/api/v3/leveragepreferences; position mode: https://support.kraken.com/articles/360022829971-what-are-derivatives-other-frequently-asked-questions".to_owned(),
                    native_margin_mode: None,
                    position_mode_is_account_wide: Some(true),
                    multi_assets_margin: None,
                })
            }
            .await;
            let outcome = match operation {
                Ok(config) => v1::get_account_configuration_result::Outcome::Configuration(config),
                Err(e) => v1::get_account_configuration_result::Outcome::Failure(read_failure(e)),
            };
            v1::GetAccountConfigurationResult {
                outcome: Some(outcome),
            }
        })
    }
    fn apply_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::ApplyAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::ApplyAccountConfigurationResult> {
        Box::pin(async move {
            let scope = request
                .account_scope
                .as_ref()
                .expect("validated account configuration scope");
            let operation = async {
                use v1::apply_account_configuration_request::Setting;
                if scope.wallet != v1::WalletKind::Futures as i32 { return Err(DispatchFailure::operation(unsupported_failure(v1::ExecutionOperation::SetLeverage, "Kraken Spot has no compatible account setting command"))); }
                let (instrument, value) = match request.setting.as_ref().expect("validated setting") {
                    Setting::Leverage(setting) => {
                        if crate::venue::compare_venue_decimals(setting.long_leverage.as_ref().expect("validated long leverage"), setting.short_leverage.as_ref().expect("validated short leverage")).map_err(|e| plan_error(e.to_string(), None))? != std::cmp::Ordering::Equal { return Err(DispatchFailure::operation(unsupported_failure(v1::ExecutionOperation::SetLeverage, "Kraken has one leverage preference per instrument, not separate side settings"))); }
                        (setting.instrument.as_ref().expect("validated instrument"), Some(setting.long_leverage.as_ref().expect("validated leverage")))
                    }
                    Setting::MarginMode(setting) if setting.margin_mode == v1::MarginMode::Cross as i32 => (setting.instrument.as_ref().ok_or_else(|| plan_error("Kraken margin preferences require an instrument".to_owned(), None))?, None),
                    _ => return Err(DispatchFailure::operation(unsupported_failure(v1::ExecutionOperation::SetMarginModel, "Kraken has no hedge-mode endpoint; isolated mode requires the explicit leverage setting"))),
                };
                let plan = KrakenExecutionCodec::leverage_preference(instrument, value).map_err(|e| plan_failure(&e, None))?;
                let now = now_ms(None)?;
                let accepted = send_kraken(&self.client, &self.authority, CallScope::new(caller, None).with_execution_context(request.mutation.as_ref().and_then(|m| m.context.as_deref())), scope.account.as_ref().expect("validated account"), &plan, Some(MutationDispatch::RiskIncreasing)).await?;
                let code = super::coverage_dispatch::native_success(&accepted).map_err(|e| decode_error(Some(MutationDispatch::RiskIncreasing), Some(&e)))?;
                Ok::<_, DispatchFailure>(v1::AccountConfigurationAcknowledgement { account_scope: request.account_scope.clone(), instrument: Some(instrument.clone()), observed_at: Some(producer_timestamp_ms(now)), venue_code: Some(code), venue_message: None })
            }.await;
            let outcome = match operation {
                Ok(ack) => v1::apply_account_configuration_result::Outcome::Acknowledged(ack),
                Err(e) => v1::apply_account_configuration_result::Outcome::Failure(read_failure(e)),
            };
            v1::ApplyAccountConfigurationResult {
                outcome: Some(outcome),
            }
        })
    }
}

/// One cancel-all answer for an open order EXI cannot express. The row's own
/// refusal keeps its disposition: a row refused while the catalog is not read
/// stays retryable, so a later cancel-all can cover it, and a row refused for
/// an unsupported shape stays terminal. The row text and the decoder's reason
/// are carried in the problem's detail; no cancel is sent for the row.
fn unexpressible_order_result(refusal: v1::RowRefusal) -> v1::CancelOrderResult {
    let row = refusal.row;
    let mut problem = refusal.problem.unwrap_or_else(|| {
        crate::venue::dispatch::row_refusal(row.clone(), "the open-order decoder stated no reason")
            .problem
            .expect("a row refusal carries a problem")
    });
    problem.detail = format!(
        "Kraken could not express this open order and sent no cancel for it: {row}; {}",
        problem.detail
    );
    let failure = if problem.retry_disposition == v1::RetryDisposition::Retryable as i32 {
        crate::venue::language::retryable_failure_with_command(problem)
    } else {
        terminal_failure(problem)
    };
    v1::CancelOrderResult {
        outcome: Some(v1::cancel_order_result::Outcome::Failure(failure)),
        record_problem: None,
        identity_reads: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::unexpressible_order_result;
    use crate::venue::dispatch::row_refusal_for;
    use crate::venue::CatalogNotRead;
    use exi_contract::v1;
    use exi_contract::ValidateContract;

    /// A row the decoder refused because the catalog it needs has not been
    /// read answers retryable with the catalog problem, so the cancel-all can
    /// be retried once discovery completes.
    #[test]
    fn a_row_refused_before_catalog_discovery_stays_retryable() {
        let refusal = row_refusal_for(
            r#"{"descr":{"pair":"ETHUSDT"}}"#.to_owned(),
            &CatalogNotRead,
        );
        let result = unexpressible_order_result(refusal);
        result
            .validate_contract()
            .expect("the retryable row refusal satisfies the contract");
        let Some(v1::cancel_order_result::Outcome::Failure(failure)) = result.outcome else {
            panic!("the row is answered as a failure")
        };
        let Some(v1::operation_failure::Failure::Retryable(retryable)) = failure.failure else {
            panic!("a catalog-not-read row stays retryable")
        };
        let problem = retryable.problem.expect("a retryable problem");
        assert_eq!(
            (
                problem.error_id,
                problem.retry_disposition,
                problem.category
            ),
            (
                crate::venue::CATALOG_NOT_DISCOVERED_ERROR_ID,
                v1::RetryDisposition::Retryable as i32,
                v1::ProblemCategory::Dependency as i32
            )
        );
        assert!(
            problem.detail.contains("ETHUSDT"),
            "the refusal names the row it could not express: {}",
            problem.detail
        );
    }
}
