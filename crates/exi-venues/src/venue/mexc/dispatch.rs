//! MEXC's execution orchestration, spot and futures: what each call sends,
//! how the reply is read, and how a failure is classified.

use std::collections::BTreeMap;

use exi_contract::v1;

use super::catalog::decode_instrument_filters;
use super::{
    mexc_futures_wire_symbol, MexcCatalogError, MexcEndpoint, MexcFuturesExecutionCodec,
    MexcFuturesExecutionResponseDecoder, MexcHttpClient, MexcHttpClients, MexcHttpMethod,
    MexcRestCall, MexcRestClientError, MexcSpotCancelReplacePlan, MexcSpotExecutionCodec,
    MexcSpotExecutionResponseDecoder,
};
use crate::config_types::VenueConfig;
use crate::namespaces::Namespaces;
use crate::rest_authority::{AuthenticatedTransportRequestKind, RestAuthority, RestOrigin};
use crate::scheduler::RestWorkClass;
use crate::venue::dispatch::{
    account_snapshot_reply, balances_reply, caller_deadline_failure, cancel_all_reply,
    classify_bounded_fill_history, decode_error, dependency_failure, fills_reply, now_ms,
    open_orders_reply, order_reply, plan_error, plan_failure, positions_reply,
    post_acceptance_failure, read_failure, rest_authority_failure, string_parameter_u32,
    transport_failure, AuthenticatedFillHistory,
};
use crate::venue::execution_seam::{
    ExecutionBuildError, ExecutionConstraintValues, KeyStatement, ProjectionWallets,
    ResyncInstruments, VenueExecution, VenueFuture,
};
use crate::venue::language::{
    unsupported_failure, CallScope, DispatchFailure, ExecutionCall, ExecutionReply,
    MutationDispatch,
};

use crate::venue::paging::{page_history, HistoryPage};

pub struct MexcExecutionContext<'a> {
    pub clients: &'a MexcHttpClients,
    pub authority: &'a RestAuthority,
    pub futures: &'a MexcFuturesExecutionCodec,
    pub recorded_orders: &'a dyn crate::venue::execution_seam::RecordedOrderIdentities,
    pub namespaces: &'a Namespaces,
    pub caller: CallScope<'a>,
    pub account: &'a v1::AccountIdentity,
    pub mutation: Option<MutationDispatch>,
}

pub fn validate_mexc(
    futures: &MexcFuturesExecutionCodec,
    call: &ExecutionCall,
) -> Result<(), v1::Problem> {
    if super::coverage::handles(call) {
        return Ok(());
    }
    // The universal-transfer history names no market: it reads the spot wallet
    // surface that serves both wallets, as the transfer itself does.
    if let ExecutionCall::GetTransfer(request) = call {
        return MexcFuturesExecutionCodec::get_transfer(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error));
    }
    let market = call
        .market_type()
        .and_then(|value| v1::MarketType::try_from(value).ok())
        .ok_or_else(|| {
            crate::venue::language::invalid_problem("MEXC execution call has no market")
        })?;
    match (market, call) {
        (v1::MarketType::Spot, ExecutionCall::PlaceOrder(request)) => {
            MexcSpotExecutionCodec::place_order(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::PlaceOrder(request)) => futures
            .place_order(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        (v1::MarketType::Futures, ExecutionCall::EditOrder(_)) => Ok(()),
        (v1::MarketType::Spot, ExecutionCall::CancelOrder(request)) => {
            MexcSpotExecutionCodec::cancel_order(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::CancelOrder(request)) => {
            MexcFuturesExecutionCodec::cancel_order(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Spot, ExecutionCall::CancelAllOrders(request)) => {
            MexcSpotExecutionCodec::cancel_all_orders(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::CancelAllOrders(request)) => {
            MexcFuturesExecutionCodec::cancel_all_orders(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Spot, ExecutionCall::CancelReplaceOrder(request)) => {
            MexcSpotExecutionCodec::cancel_replace_order(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Spot, ExecutionCall::GetOrder(request)) => {
            MexcSpotExecutionCodec::get_order(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::GetOrder(request)) => {
            MexcFuturesExecutionCodec::get_order(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Spot, ExecutionCall::GetOpenOrders(request)) => {
            MexcSpotExecutionCodec::get_open_orders(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::GetOpenOrders(request)) => {
            MexcFuturesExecutionCodec::get_open_orders(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Spot, ExecutionCall::GetAccountSnapshot(request)) => {
            MexcSpotExecutionCodec::get_account_snapshot(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::GetAccountSnapshot(request)) => futures
            .get_account_snapshot(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        (v1::MarketType::Spot, ExecutionCall::GetBalances(request)) => {
            MexcSpotExecutionCodec::get_balances(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::GetBalances(request)) => {
            MexcFuturesExecutionCodec::get_balances(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::GetPositions(request)) => {
            MexcFuturesExecutionCodec::get_positions(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Spot, ExecutionCall::GetFills(request)) => {
            MexcSpotExecutionCodec::get_fills(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::GetFills(request)) => {
            MexcFuturesExecutionCodec::get_fills(request)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (v1::MarketType::Futures, ExecutionCall::GetFundingIncome(request)) => {
            MexcFuturesExecutionCodec::get_funding_income_page(request, 1)
                .map(drop)
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))
        }
        (_, ExecutionCall::Transfer(request)) => MexcFuturesExecutionCodec::transfer(request)
            .map(drop)
            .map_err(|error| crate::venue::dispatch::validation_problem(&error)),
        // An operation MEXC does not serve passes here so that execution answers
        // it with the typed unsupported failure.
        _ => Ok(()),
    }
}

async fn recorded_fill_order_ids(
    recorded_orders: &dyn crate::venue::execution_seam::RecordedOrderIdentities,
    caller: CallScope<'_>,
    request: &v1::GetFillsRequest,
    exchange_order_ids: &[String],
) -> Result<BTreeMap<String, String>, DispatchFailure> {
    if caller.deadline_elapsed() {
        return Err(caller_deadline_failure());
    }
    let scope = request
        .account_scope
        .as_ref()
        .expect("validated fill account scope");
    let instrument = request
        .instrument
        .as_ref()
        .expect("validated fill instrument");
    let lookup = recorded_orders.client_order_ids(scope, instrument, exchange_order_ids);
    let result = match caller.deadline() {
        Some(deadline) => tokio::time::timeout_at(deadline, lookup)
            .await
            .map_err(|_| caller_deadline_failure())?,
        None => lookup.await,
    };
    result.map_err(DispatchFailure::Ambiguous)
}

pub async fn execute_mexc(
    context: MexcExecutionContext<'_>,
    call: &ExecutionCall,
    fill_history: &mut Option<AuthenticatedFillHistory>,
) -> Result<ExecutionReply, DispatchFailure> {
    if super::coverage::handles(call) {
        return context.execute_coverage(call).await;
    }
    let MexcExecutionContext {
        clients,
        authority,
        futures,
        recorded_orders,
        caller,
        account,
        mutation,
        ..
    } = context;
    if let ExecutionCall::GetTransfer(request) = call {
        let plan = MexcFuturesExecutionCodec::get_transfer(request)
            .map_err(|error| plan_failure(&error, mutation))?;
        let body = send_mexc(clients.spot(), authority, caller, account, &plan, mutation).await?;
        let transfer = MexcFuturesExecutionResponseDecoder::decode_transfer_history(request, &body)
            .map_err(|error| decode_error(mutation, Some(&error)))?;
        return Ok(ExecutionReply::GetTransfer(v1::GetTransferResult {
            outcome: Some(v1::get_transfer_result::Outcome::Transfer(transfer)),

            record_problem: None,
        }));
    }
    let market = call
        .market_type()
        .and_then(|value| v1::MarketType::try_from(value).ok())
        .ok_or_else(|| plan_error("MEXC execution call has no market".to_owned(), mutation))?;
    let client = match market {
        v1::MarketType::Spot => clients.spot(),
        v1::MarketType::Futures => clients.futures(),
        v1::MarketType::Unspecified => {
            return Err(plan_error("invalid MEXC market".to_owned(), mutation))
        }
    };
    let now = now_ms(mutation)?;
    match (market, call) {
        (v1::MarketType::Spot, ExecutionCall::PlaceOrder(request)) => {
            let plan = MexcSpotExecutionCodec::place_order(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let submit =
                send_mexc(client, authority, caller, account, plan.submit(), mutation).await?;
            let acknowledged = MexcSpotExecutionResponseDecoder::decode_order_acknowledgement(
                request, &submit, now,
            )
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
        (v1::MarketType::Futures, ExecutionCall::PlaceOrder(request)) => {
            let plan = futures
                .place_order(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let submit =
                send_mexc(client, authority, caller, account, plan.submit(), mutation).await?;
            let acknowledged = MexcFuturesExecutionResponseDecoder::decode_order_acknowledgement(
                request, &submit, now,
            )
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
        (v1::MarketType::Futures, ExecutionCall::EditOrder(request)) => {
            let selector = request.order.as_ref().expect("validated edit selector");
            let query = v1::GetOrderRequest {
                context: Some(v1::ReadContext {
                    context: request.mutation.as_ref().and_then(|m| m.context.clone()),
                    whole_account: true,
                    venue_fresh: Some(true),
                    ..Default::default()
                }),
                order: Some(selector.clone()),
            };
            let read = MexcFuturesExecutionCodec::get_order(&query)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_mexc(client, authority, caller, account, &read, None).await?;
            let original = MexcFuturesExecutionResponseDecoder::decode_order_record(
                selector.account_scope.as_ref().expect("validated edit scope"),
                selector.instrument.as_ref().expect("validated edit instrument"),
                &body,
                now_ms(None)?,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            let order = original.order.expect("decoded order reference");
            let plan = MexcFuturesExecutionCodec::edit_order(
                request,
                order.exchange_order_id.as_deref().expect("decoded native order ID"),
            )
            .map_err(|error| plan_failure(&error, None))?;
            let body = send_mexc(client, authority, caller, account, &plan, mutation).await?;
            let acknowledgement = MexcFuturesExecutionResponseDecoder::decode_edit_acknowledgement(
                order, &body, now_ms(None)?,
            )
            .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::EditOrder(v1::EditOrderResult {
                outcome: Some(v1::edit_order_result::Outcome::Submitted(Box::new(acknowledgement))),
                ..Default::default()
            }))
        }
        (v1::MarketType::Spot, ExecutionCall::CancelOrder(request)) => {
            let plan = MexcSpotExecutionCodec::cancel_order(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body = send_mexc(client, authority, caller, account, &plan, mutation).await?;
            let identity =
                MexcSpotExecutionResponseDecoder::decode_canceled_identity(request, &body)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            let instrument = request
                .order
                .as_ref()
                .and_then(|selector| selector.instrument.as_ref())
                .ok_or_else(|| plan_error("cancel names no instrument".to_owned(), mutation))?;
            let read_body = read_canceled_order(
                client,
                authority,
                caller,
                account,
                instrument,
                &identity.exchange_order_id,
                mutation,
            )
            .await?;
            let canceled = MexcSpotExecutionResponseDecoder::decode_cancel_order(
                request, &body, &read_body, now,
            )
            .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::CancelOrder(v1::CancelOrderResult {
                outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                    canceled,
                ))),

                identity_reads: Vec::new(),
                record_problem: None,
            }))
        }
        (v1::MarketType::Futures, ExecutionCall::CancelOrder(request)) => {
            let plan = MexcFuturesExecutionCodec::cancel_order(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            send_mexc(client, authority, caller, account, plan.cancel(), mutation).await?;
            let reconciliation = send_mexc(
                client,
                authority,
                caller,
                account,
                plan.reconcile(),
                mutation,
            )
            .await
            .map_err(|error| post_acceptance_failure(error.into(), &mutation))?;
            let canceled = MexcFuturesExecutionResponseDecoder::decode_cancel_order(
                request,
                &reconciliation,
                now,
            )
            .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::CancelOrder(v1::CancelOrderResult {
                outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                    canceled,
                ))),

                identity_reads: Vec::new(),
                record_problem: None,
            }))
        }
        (v1::MarketType::Spot, ExecutionCall::CancelAllOrders(request)) => {
            let plan = MexcSpotExecutionCodec::cancel_all_orders(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body = send_mexc(client, authority, caller, account, &plan, mutation).await?;
            let identities =
                MexcSpotExecutionResponseDecoder::decode_cancel_all_identities(request, &body)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            let instrument = request
                .instrument
                .as_ref()
                .ok_or_else(|| plan_error("cancel-all names no instrument".to_owned(), mutation))?;
            let mut read_bodies = Vec::with_capacity(identities.len());
            for identity in &identities {
                read_bodies.push(
                    read_canceled_order(
                        client,
                        authority,
                        caller,
                        account,
                        instrument,
                        &identity.exchange_order_id,
                        mutation,
                    )
                    .await?,
                );
            }
            let results = MexcSpotExecutionResponseDecoder::decode_cancel_all(
                request,
                &identities,
                &read_bodies,
                now,
            )
            .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(cancel_all_reply(results, now))
        }
        (v1::MarketType::Futures, ExecutionCall::CancelAllOrders(request)) => {
            // The futures cancel-all answers success and names no order and no
            // count.
            let plan = MexcFuturesExecutionCodec::cancel_all_orders(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            send_mexc(client, authority, caller, account, &plan, mutation).await?;
            Ok(cancel_all_reply(Vec::new(), now))
        }
        (v1::MarketType::Spot, ExecutionCall::CancelReplaceOrder(request)) => {
            let plan = MexcSpotExecutionCodec::cancel_replace_order(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let cancel_body = send_mexc(
                client,
                authority,
                caller,
                account,
                plan.cancel_call(),
                mutation,
            )
            .await?;
            let submit = match send_mexc(
                client,
                authority,
                caller,
                account,
                plan.replacement().submit(),
                mutation,
            )
            .await.map_err(DispatchFailure::from)
            {
                Ok(body) => body,
                Err(error @ DispatchFailure::Ambiguous(_)) => return Err(error),
                Err(
                    DispatchFailure::Operation(_) | DispatchFailure::RetryableNotApplied { .. },
                ) => {
                    let read_body = read_cancel_replace_canceled(
                        client,
                        authority,
                        caller,
                        account,
                        &plan,
                        &cancel_body,
                        mutation,
                    )
                    .await?;
                    let replaced =
                        MexcSpotExecutionResponseDecoder::decode_cancel_replace_terminal_failure(
                            &plan,
                            Some((&cancel_body, &read_body)),
                            now,
                        )
                        .map_err(|error| decode_error(mutation, Some(&error)))?;
                    return Ok(ExecutionReply::CancelReplaceOrder(
                        v1::CancelReplaceOrderResult {
                            fills: Vec::new(),
                            refused_rows: Vec::new(),
                            outcome: Some(v1::cancel_replace_order_result::Outcome::Replaced(
                                Box::new(replaced),
                            )),

                            identity_reads: Vec::new(),
                            record_problem: None,
                        },
                    ));
                }
            };
            // The replacement goes first; the read only completes the
            // cancelled leg's record.
            let read_body = read_cancel_replace_canceled(
                client,
                authority,
                caller,
                account,
                &plan,
                &cancel_body,
                mutation,
            )
            .await?;
            let replaced = MexcSpotExecutionResponseDecoder::decode_cancel_replace_success(
                &plan,
                &cancel_body,
                &read_body,
                &submit,
                now,
            )
            .map_err(|error| decode_error(mutation, Some(&error)))?;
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
        (v1::MarketType::Spot, ExecutionCall::GetOrder(request)) => {
            let plan = MexcSpotExecutionCodec::get_order(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_mexc(client, authority, caller, account, &plan, None).await?;
            let selector = request.order.as_ref().expect("validated order selector");
            let order = MexcSpotExecutionResponseDecoder::decode_order_record(
                selector
                    .account_scope
                    .as_ref()
                    .expect("validated account scope"),
                selector.instrument.as_ref().expect("validated instrument"),
                &body,
                now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(order_reply(order))
        }
        (v1::MarketType::Futures, ExecutionCall::GetOrder(request)) => {
            let plan = MexcFuturesExecutionCodec::get_order(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_mexc(client, authority, caller, account, &plan, None).await?;
            if MexcFuturesExecutionResponseDecoder::states_no_order(&body)
                .map_err(|error| decode_error(None, Some(&error)))?
            {
                return Err(DispatchFailure::operation(
                    crate::venue::language::not_found_failure(
                        "MEXC futures holds no order for the requested identity",
                    ),
                ));
            }
            let selector = request.order.as_ref().expect("validated order selector");
            let order = MexcFuturesExecutionResponseDecoder::decode_order_record(
                selector
                    .account_scope
                    .as_ref()
                    .expect("validated account scope"),
                selector.instrument.as_ref().expect("validated instrument"),
                &body,
                now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(order_reply(order))
        }
        (v1::MarketType::Spot, ExecutionCall::GetOpenOrders(request)) => {
            let plan = MexcSpotExecutionCodec::get_open_orders(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_mexc(client, authority, caller, account, &plan, None).await?;
            let batch = MexcSpotExecutionResponseDecoder::decode_order_records(
                request
                    .account_scope
                    .as_ref()
                    .expect("validated account scope"),
                request.instrument.as_ref(),
                &body,
                now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(open_orders_reply(batch))
        }
        (v1::MarketType::Futures, ExecutionCall::GetOpenOrders(request)) => {
            let plan = MexcFuturesExecutionCodec::get_open_orders(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_mexc(client, authority, caller, account, &plan, None).await?;
            let batch = MexcFuturesExecutionResponseDecoder::decode_order_records(
                request
                    .account_scope
                    .as_ref()
                    .expect("validated account scope"),
                request.instrument.as_ref(),
                &body,
                now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(open_orders_reply(batch))
        }
        (v1::MarketType::Spot, ExecutionCall::GetAccountSnapshot(request)) => {
            let plan = MexcSpotExecutionCodec::get_account_snapshot(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_mexc(client, authority, caller, account, &plan, None).await?;
            let snapshot =
                MexcSpotExecutionResponseDecoder::decode_account_snapshot(request, &body, now)
                    .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(account_snapshot_reply(snapshot))
        }
        (v1::MarketType::Futures, ExecutionCall::GetAccountSnapshot(request)) => {
            let plan = futures
                .get_account_snapshot(request)
                .map_err(|error| plan_failure(&error, None))?;
            let assets = send_mexc(client, authority, caller, account, plan.assets(), None).await?;
            let positions = send_mexc(
                client,
                authority,
                caller,
                account,
                plan.positions().positions(),
                None,
            )
            .await?;
            let details = send_mexc(
                client,
                authority,
                caller,
                account,
                plan.positions().contract_details(),
                None,
            )
            .await?;
            let tickers = send_mexc(
                client,
                authority,
                caller,
                account,
                plan.positions().tickers(),
                None,
            )
            .await?;
            let snapshot = MexcFuturesExecutionResponseDecoder::decode_account_snapshot(
                request, &assets, &positions, &details, &tickers, now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(account_snapshot_reply(snapshot))
        }
        (v1::MarketType::Spot, ExecutionCall::GetBalances(request)) => {
            let plan = MexcSpotExecutionCodec::get_balances(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_mexc(client, authority, caller, account, &plan, None).await?;
            let batch = MexcSpotExecutionResponseDecoder::decode_balances(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(balances_reply(batch))
        }
        (v1::MarketType::Futures, ExecutionCall::GetBalances(request)) => {
            let plan = MexcFuturesExecutionCodec::get_balances(request)
                .map_err(|error| plan_failure(&error, None))?;
            let body = send_mexc(client, authority, caller, account, &plan, None).await?;
            let batch = MexcFuturesExecutionResponseDecoder::decode_balances(request, &body, now)
                .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(balances_reply(batch))
        }
        (v1::MarketType::Futures, ExecutionCall::GetPositions(request)) => {
            let plan = MexcFuturesExecutionCodec::get_positions(request)
                .map_err(|error| plan_failure(&error, None))?;
            let positions =
                send_mexc(client, authority, caller, account, plan.positions(), None).await?;
            let details = send_mexc(
                client,
                authority,
                caller,
                account,
                plan.contract_details(),
                None,
            )
            .await?;
            let tickers =
                send_mexc(client, authority, caller, account, plan.tickers(), None).await?;
            let batch = MexcFuturesExecutionResponseDecoder::decode_positions(
                request, &positions, &details, &tickers, now,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            Ok(positions_reply(batch))
        }
        (v1::MarketType::Spot, ExecutionCall::GetFills(request)) => {
            let plan = MexcSpotExecutionCodec::get_fills(request)
                .map_err(|error| plan_failure(&error, None))?;
            let source_identity = plan.path().to_owned();
            let page_limit = string_parameter_u32(plan.query(), "limit");
            let body = send_mexc(client, authority, caller, account, &plan, None).await?;
            let rows = MexcSpotExecutionResponseDecoder::parse_fill_rows(request, &body)
                .map_err(|error| decode_error(None, Some(&error)))?;
            let page_ids = MexcSpotExecutionResponseDecoder::fill_exchange_order_ids(&rows)
                .into_iter()
                .collect::<Vec<_>>();
            let known =
                recorded_fill_order_ids(recorded_orders, caller, request, &page_ids).await?;
            let batch = MexcSpotExecutionResponseDecoder::decode_fill_rows(request, &known, &rows)
                .map_err(|error| decode_error(None, Some(&error)))?;
            *fill_history = Some(classify_bounded_fill_history(
                source_identity,
                page_limit,
                batch.fills.len() + batch.refused_rows.len(),
            ));
            Ok(fills_reply(batch))
        }
        (v1::MarketType::Futures, ExecutionCall::GetFills(request)) => {
            let plan = MexcFuturesExecutionCodec::get_fills(request)
                .map_err(|error| plan_failure(&error, None))?;
            let source_identity = plan.path().to_owned();
            let page_limit = string_parameter_u32(plan.query(), "page_size");
            let body = send_mexc(client, authority, caller, account, &plan, None).await?;
            let rows = MexcFuturesExecutionResponseDecoder::parse_fill_rows(request, &body)
                .map_err(|error| decode_error(None, Some(&error)))?;
            let page_ids = MexcFuturesExecutionResponseDecoder::fill_exchange_order_ids(&rows)
                .into_iter()
                .collect::<Vec<_>>();
            let known =
                recorded_fill_order_ids(recorded_orders, caller, request, &page_ids).await?;
            let batch =
                MexcFuturesExecutionResponseDecoder::decode_fill_rows(request, &known, &rows)
                    .map_err(|error| decode_error(None, Some(&error)))?;
            *fill_history = Some(classify_bounded_fill_history(
                source_identity,
                page_limit,
                batch.fills.len() + batch.refused_rows.len(),
            ));
            Ok(fills_reply(batch))
        }
        (v1::MarketType::Futures, ExecutionCall::GetFundingIncome(request)) => {
            let first_plan = MexcFuturesExecutionCodec::get_funding_income_page(request, 1)
                .map_err(|error| plan_failure(&error, None))?;
            let first_body =
                send_mexc(client, authority, caller, account, &first_plan, None).await?;
            let first = MexcFuturesExecutionResponseDecoder::decode_funding_income_page(
                request,
                1,
                &first_body,
            )
            .map_err(|error| decode_error(None, Some(&error)))?;
            let total_pages = first.total_pages;
            let total_count = first.total_count;
            let page_size = first.page_size;
            let mut read = (first.batch.records, first.batch.refused_rows);
            if total_pages > 1 {
                read = page_history(
                    super::declaration::DECLARATION.history_paging,
                    caller,
                    2_u32,
                    read,
                    |page_num, (mut records, mut refused_rows): (Vec<_>, Vec<_>)| async move {
                        let plan =
                            MexcFuturesExecutionCodec::get_funding_income_page(request, page_num)
                                .map_err(|error| plan_failure(&error, None))?;
                        let body =
                            send_mexc(client, authority, caller, account, &plan, None).await?;
                        let page = MexcFuturesExecutionResponseDecoder::decode_funding_income_page(
                            request, page_num, &body,
                        )
                        .map_err(|error| decode_error(None, Some(&error)))?;
                        if page.total_pages != total_pages
                            || page.total_count != total_count
                            || page.page_size != page_size
                        {
                            return Err(decode_error(None, None));
                        }
                        records.extend(page.batch.records);
                        refused_rows.extend(page.batch.refused_rows);
                        Ok(HistoryPage {
                            state: (records, refused_rows),
                            next: if page_num < total_pages {
                                Some(page_num + 1)
                            } else {
                                None
                            },
                        })
                    },
                )
                .await?;
            }
            let (mut records, refused_rows) = read;
            records.sort_by(|left, right| {
                left.transact_time
                    .as_ref()
                    .expect("decoded MEXC funding timestamp")
                    .epoch_value
                    .cmp(
                        &right
                            .transact_time
                            .as_ref()
                            .expect("decoded MEXC funding timestamp")
                            .epoch_value,
                    )
                    .then_with(|| left.transaction_id.cmp(&right.transaction_id))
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
        (_, ExecutionCall::Transfer(request)) => {
            let plan = MexcFuturesExecutionCodec::transfer(request)
                .map_err(|error| plan_failure(&error, mutation))?;
            let body =
                send_mexc(clients.spot(), authority, caller, account, &plan, mutation).await?;
            let transfer =
                MexcFuturesExecutionResponseDecoder::decode_transfer(request, &body, now)
                    .map_err(|error| decode_error(mutation, Some(&error)))?;
            Ok(ExecutionReply::Transfer(v1::TransferResult {
                outcome: Some(v1::transfer_result::Outcome::Transfer(transfer)),

                record_problem: None,
            }))
        }
        (_, ExecutionCall::PlaceConditionalOrder(_)) => Err(DispatchFailure::operation(unsupported_failure(call.operation(), "MEXC plan placement requires a native expiry and has no documented parent client-ID field; the selected conditional request cannot be honored"))),
        (_, ExecutionCall::EditOrder(_) | ExecutionCall::EditBatchOrders(_) | ExecutionCall::EditConditionalOrder(_)) => Err(DispatchFailure::operation(unsupported_failure(call.operation(), "MEXC ordinary amendment is available only for individual futures limit orders"))),
        (_, ExecutionCall::GetTransferLimits(_)) => Err(DispatchFailure::operation(unsupported_failure(call.operation(), "MEXC publishes no same-account transfer-limit read"))),
        (_, ExecutionCall::GetApiKeyInformation(_)) => Err(DispatchFailure::operation(unsupported_failure(call.operation(), "MEXC publishes no information route for the configured key; account permissions and sub-account keys are different facts"))),
        _ => Err(DispatchFailure::operation(unsupported_failure(
            call.operation(),
            "operation is not supported by MEXC",
        ))),
    }
}

/// Read one order a MEXC cancel answer named; that answer states no time and
/// this read does.
#[allow(clippy::too_many_arguments)]
async fn read_canceled_order(
    client: &MexcHttpClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    instrument: &v1::InstrumentIdentity,
    exchange_order_id: &str,
    mutation: Option<MutationDispatch>,
) -> Result<Vec<u8>, DispatchFailure> {
    let read = MexcSpotExecutionCodec::canceled_order_read(instrument, exchange_order_id)
        .map_err(|error| plan_failure(&error, mutation))?;
    send_mexc(client, authority, caller, account, &read, mutation)
        .await
        .map_err(Into::into)
}

/// Read the order a cancel-replace's cancel leg cancelled.
#[allow(clippy::too_many_arguments)]
async fn read_cancel_replace_canceled(
    client: &MexcHttpClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    plan: &MexcSpotCancelReplacePlan,
    cancel_body: &[u8],
    mutation: Option<MutationDispatch>,
) -> Result<Vec<u8>, DispatchFailure> {
    let identity = MexcSpotExecutionResponseDecoder::decode_canceled_identity(
        plan.cancel_request(),
        cancel_body,
    )
    .map_err(|error| decode_error(mutation, Some(&error)))?;
    let instrument = plan
        .cancel_request()
        .order
        .as_ref()
        .and_then(|selector| selector.instrument.as_ref())
        .ok_or_else(|| plan_error("cancel-replace names no instrument".to_owned(), mutation))?;
    read_canceled_order(
        client,
        authority,
        caller,
        account,
        instrument,
        &identity.exchange_order_id,
        mutation,
    )
    .await
}

pub(super) struct MexcDispatchFailure {
    pub failure: DispatchFailure,
    pub phase: Option<v1::TransportFailurePhase>,
}
impl From<DispatchFailure> for MexcDispatchFailure {
    fn from(failure: DispatchFailure) -> Self {
        Self {
            failure,
            phase: None,
        }
    }
}
impl From<MexcDispatchFailure> for DispatchFailure {
    fn from(error: MexcDispatchFailure) -> Self {
        error.failure
    }
}

pub(super) async fn send_mexc(
    client: &MexcHttpClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &MexcRestCall,
    mutation: Option<MutationDispatch>,
) -> Result<Vec<u8>, MexcDispatchFailure> {
    let origin = RestOrigin::from_url(client.base_url())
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
            client.market_type(),
            call.endpoint().request_weight(),
            caller.work_origin(),
        )
        .map_err(|error| rest_authority_failure(error, mutation))?;
    let mut result = client.request(call).await;
    drop(permit);
    match &mut result {
        Ok(_) | Err(MexcRestClientError::Api(_)) => transport_permit
            .observe_decoded_reply()
            .map_err(|error| rest_authority_failure(error, mutation))?,
        Err(MexcRestClientError::Transport {
            phase, incident, ..
        }) => {
            *incident = Some(Box::new(
                transport_permit
                    .observe_failure(*phase)
                    .map_err(|error| rest_authority_failure(error, mutation))?,
            ));
        }
        Err(MexcRestClientError::InvalidResponse) | Err(MexcRestClientError::ResponseTooLarge) => {
            transport_permit
                .observe_failure(
                    crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
                )
                .map_err(|error| rest_authority_failure(error, mutation))?;
        }
        Err(MexcRestClientError::Request(_))
        | Err(MexcRestClientError::RateLimit(_))
        | Err(MexcRestClientError::ClientBuild)
        | Err(MexcRestClientError::SystemClock) => {}
    }
    result.map(|response| response.body).map_err(|error| {
        use crate::venue::AuthenticatedTransportFailurePhase as Phase;
        let phase = match &error {
            MexcRestClientError::Transport { phase, .. } => Some(match phase {
                Phase::PreDispatchBuild => v1::TransportFailurePhase::PreDispatchBuild,
                Phase::PreWriteConnect => v1::TransportFailurePhase::PreWriteConnect,
                Phase::WriteOrResponse => v1::TransportFailurePhase::WriteOrResponse,
                Phase::ResponseBody => v1::TransportFailurePhase::ResponseBody,
                Phase::UndecodableResponse => v1::TransportFailurePhase::UndecodableResponse,
            }),
            MexcRestClientError::InvalidResponse | MexcRestClientError::ResponseTooLarge => {
                Some(v1::TransportFailurePhase::UndecodableResponse)
            }
            MexcRestClientError::Api(_) => None,
            _ => Some(v1::TransportFailurePhase::PreDispatchBuild),
        };
        MexcDispatchFailure {
            phase,
            failure: mexc_error(error, mutation),
        }
    })
}

fn mexc_error(error: MexcRestClientError, mutation: Option<MutationDispatch>) -> DispatchFailure {
    match error {
        MexcRestClientError::Transport {
            maybe_sent,
            incident,
            ..
        } => transport_failure(maybe_sent, mutation, incident),
        MexcRestClientError::Api(failure) => {
            let detail = format!(
                "MEXC API{}: {}",
                crate::venue::dispatch::venue_code_text(failure.api_code.as_ref()),
                failure.message
            );

            crate::venue::dispatch::classify_venue_failure(
                detail,
                failure.kind,
                None,
                failure.mutation_acceptance_may_be_ambiguous(),
                mutation,
            )
        }
        error @ (MexcRestClientError::InvalidResponse | MexcRestClientError::ResponseTooLarge) => {
            decode_error(mutation, Some(&error))
        }
        MexcRestClientError::Request(_)
        | MexcRestClientError::RateLimit(_)
        | MexcRestClientError::ClientBuild
        | MexcRestClientError::SystemClock => dependency_failure(mutation),
    }
}

/// MEXC's execution: the spot and futures clients and the futures codec built
/// from the configured order settings.
pub struct MexcExecution {
    clients: MexcHttpClients,
    authority: RestAuthority,
    futures: MexcFuturesExecutionCodec,
    namespaces: Namespaces,
}

pub fn execution(
    config: &VenueConfig,
    http: reqwest::Client,
    authority: RestAuthority,
    namespaces: Namespaces,
) -> Result<Box<dyn VenueExecution>, ExecutionBuildError> {
    let clients = MexcHttpClients::with_http(config, http)
        .map_err(|_| ExecutionBuildError::ClientConstruction)?;
    let futures = MexcFuturesExecutionCodec::new(
        config
            .settings
            .require::<super::config::Settings>()?
            .futures_order,
    );
    Ok(Box::new(MexcExecution {
        clients,
        authority,
        futures,
        namespaces,
    }))
}

impl VenueExecution for MexcExecution {
    fn validate(&self, call: &ExecutionCall) -> Result<(), v1::Problem> {
        validate_mexc(&self.futures, call)
    }

    fn key_statement<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
    ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>> {
        Box::pin(async move {
            let plan = MexcSpotExecutionCodec::account()
                .map_err(|error| read_failure(plan_failure(&error, None)))?;
            let body = send_mexc(
                self.clients.spot(),
                &self.authority,
                caller,
                account,
                &plan,
                None,
            )
            .await
            .map_err(|failure| read_failure(failure.into()))?;
            let mut statement = MexcSpotExecutionResponseDecoder::decode_key_statement(&body)
                .map_err(|error| read_failure(decode_error(None, Some(&error))))?;
            let plan = MexcSpotExecutionCodec::uid()
                .map_err(|error| read_failure(plan_failure(&error, None)))?;
            let body = send_mexc(
                self.clients.spot(),
                &self.authority,
                caller,
                account,
                &plan,
                None,
            )
            .await
            .map_err(|failure| read_failure(failure.into()))?;
            statement.venue_account_id = MexcSpotExecutionResponseDecoder::decode_uid(&body)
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
        Box::pin(execute_mexc(
            MexcExecutionContext {
                clients: &self.clients,
                authority: &self.authority,
                futures: &self.futures,
                recorded_orders,
                namespaces: &self.namespaces,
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

    /// The instrument's rules from the market's public instrument read, in
    /// base-asset units as the catalog states them; no signed read.
    fn execution_constraints<'a>(
        &'a self,
        caller: CallScope<'a>,
        instrument: &'a v1::InstrumentIdentity,
    ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>> {
        Box::pin(async move {
            let market = v1::MarketType::try_from(instrument.market_type)
                .ok()
                .filter(|market| *market != v1::MarketType::Unspecified)
                .ok_or_else(|| {
                    unsupported_failure(
                        v1::ExecutionOperation::ExecutionConstraints,
                        "instrument market is not spot or futures",
                    )
                })?;
            // Spot answers one symbol; the futures detail read answers every
            // contract, and states no notional floor.
            let (client, call, native_symbol) = if market == v1::MarketType::Spot {
                (
                    self.clients.spot(),
                    MexcRestCall::new(
                        MexcEndpoint::SpotExchangeInfo,
                        MexcHttpMethod::Get,
                        [("symbol", instrument.venue_symbol.clone())],
                        None,
                    ),
                    instrument.venue_symbol.clone(),
                )
            } else {
                (
                    self.clients.futures(),
                    MexcRestCall::new(
                        MexcEndpoint::FuturesContractDetail,
                        MexcHttpMethod::Get,
                        Vec::<(String, String)>::new(),
                        None,
                    ),
                    mexc_futures_wire_symbol(&instrument.venue_symbol).ok_or_else(|| {
                        read_failure(plan_error(
                            "MEXC futures symbol has no wire form".to_owned(),
                            None,
                        ))
                    })?,
                )
            };
            let call = call.map_err(|error| read_failure(plan_failure(&error, None)))?;
            let _permit = self
                .authority
                .acquire_public_for_work_origin(
                    caller.client_id(),
                    RestWorkClass::Reconciliation,
                    v1::ExiVenue::Mexc,
                    market,
                    1,
                    caller.work_origin(),
                )
                .map_err(|error| read_failure(rest_authority_failure(error, None)))?;
            let raw = client
                .request(&call)
                .await
                .map_err(|error| read_failure(mexc_error(error, None)))?;
            let (filters, venue_symbol_live_order_cap) =
                decode_instrument_filters(market, &native_symbol, &raw.body)
                    .map_err(|error| read_failure(decode_error(None, Some(&error))))?;
            let required = |value: Option<v1::ExactDecimal>, field: &str| {
                value.ok_or_else(|| {
                    let error = MexcCatalogError::UnusableInstrument(format!("{field} is absent"));
                    read_failure(decode_error(None, Some(&error)))
                })
            };
            Ok(ExecutionConstraintValues {
                // https://www.mexc.com/api-docs/futures/market-endpoints/get-contract-info
                no_minimum_notional: market == v1::MarketType::Futures,
                price_tick_steps: Vec::new(),
                price_tick: required(filters.tick_size, "tick size")?,
                quantity_step: Some(required(filters.step_size, "step size")?),
                minimum_quantity: filters.min_quantity,
                minimum_notional: match market {
                    v1::MarketType::Spot => filters.min_notional,
                    _ => None,
                },
                maximum_quantity: filters.max_quantity,
                venue_symbol_live_order_cap,
            })
        })
    }
}
