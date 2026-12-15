use std::collections::{BTreeMap, BTreeSet};

use exi_contract::{v1, ValidateContract};
use serde_json::json;

use crate::namespaces::Namespaces;
use crate::venue::dispatch::{
    account_snapshot_reply, balances_reply, cancel_all_reply, decode_error, fills_reply,
    naming_instrument, now_ms, open_orders_reply, order_reply, read_failure, row_refusal,
    row_refusal_for, AuthenticatedFillHistory, AuthenticatedHistoryExhaustion,
    AuthenticatedHistoryUnprovableReason,
};
use crate::venue::execution_seam::{
    ExecutionBuildError, ExecutionConstraintValues, KeyStatement, ProjectionWallets,
    RecordedOrderIdentities, ResyncInstruments, VenueExecution, VenueFuture,
};
use crate::venue::language::{
    dependency_problem, invalid_problem, retryable_failure_with_command, unsupported_failure,
    CallScope, DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch,
};
use crate::venue::paging::{page_history, HistoryPage};
use crate::venue::RawObject;
use crate::{RestAuthority, VenueConfig};

use super::authentication::CdpSigner;
use super::catalog;
use super::protocol::{self, ProtocolError};
use super::response;
use super::rest::{Client, SpotPlan};

pub(super) const PLACEMENT_SOURCES: [&str; 4] = [
    "RETAIL_ADVANCED",
    "RETAIL_SIMPLE",
    "RETAIL_ADMIN",
    "RETAIL_RAISE",
];

pub struct Execution {
    pub(super) client: Client,
    portfolio: tokio::sync::OnceCell<String>,
    pub(super) namespaces: Namespaces,
}

pub fn execution(
    config: &VenueConfig,
    http: reqwest::Client,
    authority: RestAuthority,
    namespaces: Namespaces,
) -> Result<Execution, ExecutionBuildError> {
    let credentials = config
        .credentials
        .as_ref()
        .ok_or(ExecutionBuildError::ClientConstruction)?;
    let signer =
        CdpSigner::new(credentials).map_err(|_| ExecutionBuildError::ClientConstruction)?;
    Ok(Execution {
        client: Client::new(http, config.endpoints(), signer, authority),
        portfolio: tokio::sync::OnceCell::new(),
        namespaces,
    })
}

fn source_unavailable(detail: &str) -> DispatchFailure {
    DispatchFailure::operation(retryable_failure_with_command(dependency_problem(detail)))
}

pub(super) fn decode_failure(
    error: ProtocolError,
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    decode_error(mutation, Some(&error))
}

fn spot_scope(scope: &v1::ExecutionAccountScope) -> Result<(), ProtocolError> {
    if scope.wallet != v1::WalletKind::Spot as i32 {
        return Err(ProtocolError::Malformed("spot wallet"));
    }
    Ok(())
}

pub(super) fn place_plan(request: &v1::PlaceOrderRequest) -> Result<SpotPlan, ProtocolError> {
    let identity = request
        .instrument
        .as_ref()
        .ok_or(ProtocolError::Missing("instrument"))?;
    let market = v1::MarketType::try_from(identity.market_type)
        .map_err(|_| ProtocolError::Malformed("market"))?;
    let instrument = catalog::by_canonical(market, &identity.venue_symbol)?;
    if market != v1::MarketType::Spot {
        return Err(ProtocolError::Unestablished(
            "global authenticated JWT binding and account scope",
        ));
    }
    spot_scope(
        request
            .account_scope
            .as_ref()
            .ok_or(ProtocolError::Missing("account_scope"))?,
    )?;
    if request.reduce_only
        || request.position_side != v1::PositionSide::OneWay as i32
        || request.margin_mode != v1::MarginMode::Unspecified as i32
        || request.margin_side_effect != v1::MarginSideEffect::None as i32
    {
        return Err(ProtocolError::Malformed("spot order options"));
    }
    let size = request
        .size
        .as_ref()
        .and_then(|size| size.size.as_ref())
        .ok_or(ProtocolError::Missing("size"))?;
    let size = match size {
        v1::order_size::Size::BaseQuantity(size) => {
            json!({"base_size":crate::venue::format_venue_decimal(size)?})
        }
        v1::order_size::Size::QuoteQuantity(size) => {
            json!({"quote_size":crate::venue::format_venue_decimal(size)?})
        }
    };
    let side = match v1::OrderSide::try_from(request.side) {
        Ok(v1::OrderSide::Buy) => "BUY",
        Ok(v1::OrderSide::Sell) => "SELL",
        _ => return Err(ProtocolError::Malformed("order side")),
    };
    let configuration = match v1::OrderType::try_from(request.order_type) {
        Ok(v1::OrderType::Market) => json!({"market_market_ioc":size}),
        Ok(v1::OrderType::Limit) => {
            let mut options = size;
            options["limit_price"] = json!(crate::venue::format_venue_decimal(
                request
                    .price
                    .as_ref()
                    .ok_or(ProtocolError::Missing("price"))?
            )?);
            let constraint = request
                .execution_constraint
                .and_then(|constraint| v1::OrderExecutionConstraint::try_from(constraint).ok())
                .ok_or(ProtocolError::Missing("execution_constraint"))?;
            match constraint {
                v1::OrderExecutionConstraint::Gtc => json!({"limit_limit_gtc":options}),
                v1::OrderExecutionConstraint::PostOnly => {
                    options["post_only"] = json!(true);
                    json!({"limit_limit_gtc":options})
                }
                v1::OrderExecutionConstraint::Ioc => json!({"sor_limit_ioc":options}),
                v1::OrderExecutionConstraint::Fok => json!({"limit_limit_fok":options}),
                v1::OrderExecutionConstraint::Rpi | v1::OrderExecutionConstraint::Gtd => {
                    return Err(ProtocolError::Unestablished("unsupported limit constraint"))
                }
                v1::OrderExecutionConstraint::Unspecified => {
                    return Err(ProtocolError::Malformed("limit constraint"))
                }
            }
        }
        _ => {
            return Err(ProtocolError::Unestablished(
                "unsupported order configuration",
            ))
        }
    };
    Ok(SpotPlan::post(
        "/api/v3/brokerage/orders",
        json!({"client_order_id":request.client_order_id,
        "product_id":instrument.native,"side":side,"order_configuration":configuration}),
    ))
}

impl VenueExecution for Execution {
    fn validate(&self, call: &ExecutionCall) -> Result<(), v1::Problem> {
        super::native_orders::validate(call, &self.namespaces)?;
        if let ExecutionCall::PlaceOrder(request) = call {
            request
                .validate_contract()
                .map_err(|error| crate::venue::dispatch::validation_problem(&error))?;
            if request
                .instrument
                .as_ref()
                .is_some_and(|instrument| instrument.market_type == v1::MarketType::Spot as i32)
            {
                place_plan(request)
                    .map_err(|error| crate::venue::dispatch::validation_problem(&error))?;
            } else {
                super::global_execution::place_plan(request)
                    .map_err(|error| crate::venue::dispatch::validation_problem(&error))?;
            }
        }
        Ok(())
    }

    fn execute<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
        call: &'a ExecutionCall,
        mutation: Option<MutationDispatch>,
        fill_history: &'a mut Option<AuthenticatedFillHistory>,
        recorded_orders: &'a dyn RecordedOrderIdentities,
    ) -> VenueFuture<'a, Result<ExecutionReply, DispatchFailure>> {
        Box::pin(async move {
            match call {
                ExecutionCall::PlaceConditionalOrder(_)
                | ExecutionCall::EditConditionalOrder(_)
                | ExecutionCall::CancelConditionalOrder(_)
                | ExecutionCall::CancelBatchOrders(_) => {
                    return super::native_orders::execute(self, caller, account, call, mutation)
                        .await;
                }
                ExecutionCall::GetOrderHistory(_)
                | ExecutionCall::GetConditionalOrders(_)
                | ExecutionCall::GetAccountLedger(_)
                | ExecutionCall::GetSubAccounts(_)
                | ExecutionCall::GetApiKeyInformation(_) => {
                    return super::account_history::execute(self, caller, account, call).await;
                }
                _ => (),
            }
            if let ExecutionCall::CancelReplaceOrder(request) = call {
                return self
                    .cancel_replace(
                        caller,
                        account,
                        request,
                        mutation,
                        fill_history,
                        recorded_orders,
                    )
                    .await;
            }
            if let ExecutionCall::EditOrder(request) = call {
                return self.edit(caller, account, request, mutation).await;
            }
            if let ExecutionCall::Transfer(request) = call {
                return self.transfer(caller, account, request, mutation).await;
            }
            if call.market_type() == Some(v1::MarketType::Futures as i32)
                || call.wallets().contains(&(v1::WalletKind::Futures as i32))
            {
                return super::global_execution::execute(
                    &self.client,
                    caller,
                    account,
                    call,
                    mutation,
                    fill_history,
                    recorded_orders,
                    &self.namespaces,
                )
                .await;
            }
            let observed = now_ms(None)?;
            match call {
                ExecutionCall::PlaceOrder(request) => {
                    let plan = place_plan(request).map_err(|error| decode_failure(error, None))?;
                    let body = self.client.spot(caller, account, &plan, mutation).await?;
                    let acknowledgement = response::acknowledgement(request, &body, now_ms(None)?)
                        .map_err(|error| decode_failure(error, mutation))?;
                    Ok(ExecutionReply::PlaceOrder(v1::PlaceOrderResult {
                        outcome: Some(v1::place_order_result::Outcome::Acknowledged(Box::new(
                            acknowledgement,
                        ))),
                        ..Default::default()
                    }))
                }
                ExecutionCall::GetOrder(request) => {
                    let selector = request
                        .order
                        .as_ref()
                        .ok_or_else(|| source_unavailable("order selector missing"))?;
                    Ok(order_reply(self.order(caller, account, selector).await?))
                }
                ExecutionCall::GetOpenOrders(request) => Ok(open_orders_reply(
                    self.open_orders(caller, account, request).await?,
                )),
                ExecutionCall::CancelOrder(request) => Ok(ExecutionReply::CancelOrder(
                    self.cancel(caller, account, request, mutation).await?,
                )),
                ExecutionCall::CancelAllOrders(request) => {
                    let query = v1::GetOpenOrdersRequest {
                        context: Some(v1::ReadContext {
                            namespace: None,
                            whole_account: true,
                            context: caller.execution_context().cloned().map(Box::new),
                            ..Default::default()
                        }),
                        account_scope: request.account_scope.clone(),
                        instrument: request.instrument.clone(),
                    };
                    let orders = self.open_orders(caller, account, &query).await?;
                    if !orders.refused_rows.is_empty() {
                        return Err(source_unavailable(
                            "Coinbase cancel-all cannot identify every source order",
                        ));
                    }
                    let namespace = request
                        .mutation
                        .as_ref()
                        .and_then(|mutation| mutation.namespace.as_deref());
                    let mut results = Vec::new();
                    for record in orders.orders {
                        if request.whole_account != Some(true)
                            && record.namespace.as_deref() != namespace
                        {
                            continue;
                        }
                        let reference = record
                            .order
                            .ok_or_else(|| source_unavailable("open order has no reference"))?;
                        let cancel = v1::CancelOrderRequest {
                            mutation: request.mutation.clone(),
                            order: Some(v1::OrderSelector {
                                account_scope: reference.account_scope,
                                instrument: reference.instrument,
                                order_id: reference
                                    .exchange_order_id
                                    .map(v1::order_selector::OrderId::ExchangeOrderId),
                            }),
                        };
                        results.push(self.cancel(caller, account, &cancel, mutation).await?);
                    }
                    Ok(cancel_all_reply(results, now_ms(None)?))
                }
                ExecutionCall::GetAccountSnapshot(request) => {
                    let scope = request
                        .account_scope
                        .as_ref()
                        .ok_or_else(|| source_unavailable("account scope missing"))?;
                    let permissions = self.key_permissions(caller, account).await?;
                    let balances = self.balances(caller, account, scope, &[]).await?;
                    let snapshot = v1::AccountSnapshot {
                        account_scope: Some(scope.clone()),
                        observed_at: Some(response::observed(now_ms(None)?)),
                        permissions: Some(v1::AccountPermissions {
                            trading_enabled: protocol::optional(&permissions, "can_trade")
                                .map_err(|error| decode_failure(error, None))?,
                            borrowing_enabled: None,
                            transfer_in_enabled: None,
                            transfer_out_enabled: None,
                        }),
                        balances: balances.balances,
                        refused_rows: balances.refused_rows,
                        ..Default::default()
                    };
                    Ok(account_snapshot_reply(snapshot))
                }
                ExecutionCall::GetBalances(request) => {
                    let scope = request
                        .account_scope
                        .as_ref()
                        .ok_or_else(|| source_unavailable("balance scope missing"))?;
                    Ok(balances_reply(
                        self.balances(caller, account, scope, &request.assets)
                            .await?,
                    ))
                }
                ExecutionCall::GetFills(request) => {
                    let (mut batch, history) =
                        self.fills(caller, account, request, observed).await?;
                    let scope = request
                        .account_scope
                        .as_ref()
                        .ok_or_else(|| source_unavailable("fill scope missing"))?;
                    let instrument = request
                        .instrument
                        .as_ref()
                        .ok_or_else(|| source_unavailable("fill instrument missing"))?;
                    let ids = batch
                        .native_entries
                        .iter()
                        .filter_map(|entry| entry.exchange_order_id.clone())
                        .collect::<Vec<_>>();
                    let names = recorded_orders
                        .client_order_ids(scope, instrument, &ids)
                        .await
                        .map_err(|problem| {
                            DispatchFailure::operation(retryable_failure_with_command(problem))
                        })?;
                    for entry in &mut batch.native_entries {
                        if entry.client_order_id.is_none() {
                            if let Some(client) = entry
                                .exchange_order_id
                                .as_ref()
                                .and_then(|order| names.get(order))
                            {
                                entry.client_order_id = Some(client.clone());
                                entry.namespace = Some(
                                    self.namespaces.owner(v1::ExiVenue::Coinbase as i32, client),
                                );
                            }
                        }
                    }
                    for fill in &mut batch.fills {
                        if fill.client_order_id.is_empty() {
                            if let Some(client) = names.get(&fill.exchange_order_id) {
                                fill.client_order_id.clone_from(client);
                                fill.namespace = Some(
                                    self.namespaces.owner(v1::ExiVenue::Coinbase as i32, client),
                                );
                            }
                        }
                    }
                    *fill_history = Some(history);
                    Ok(fills_reply(batch))
                }
                ExecutionCall::GetFeeRates(request) => {
                    let mut plan = SpotPlan::get("/api/v3/brokerage/transaction_summary");
                    plan.query = vec![
                        ("product_type".to_owned(), "SPOT".to_owned()),
                        ("product_venue".to_owned(), "CBE".to_owned()),
                    ];
                    let body = self.client.spot(caller, account, &plan, None).await?;
                    let envelope: RawObject =
                        protocol::decode(&body).map_err(|error| decode_failure(error, None))?;
                    let tier: RawObject = protocol::read(&envelope, "fee_tier")
                        .map_err(|error| decode_failure(error, None))?;
                    let maker = protocol::scaled_decimal(&tier, "maker_fee_rate", 4)
                        .map_err(|error| decode_failure(error, None))?;
                    let taker = protocol::scaled_decimal(&tier, "taker_fee_rate", 4)
                        .map_err(|error| decode_failure(error, None))?;
                    let (maker, maker_rebate) = super::global_execution::fee_and_rebate(maker)?;
                    let (taker, taker_rebate) = super::global_execution::fee_and_rebate(taker)?;
                    Ok(ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
                        outcome: Some(v1::get_fee_rates_result::Outcome::Snapshot(Box::new(
                            v1::FeeRateSnapshot {
                                account_scope: request.account_scope.clone(),
                                instrument: request.instrument.clone(),
                                maker_fee_bps: Some(maker),
                                taker_fee_bps: Some(taker),
                                maker_rebate_bps: maker_rebate,
                                taker_rebate_bps: taker_rebate,
                                observed_at: Some(response::observed(now_ms(None)?)),
                            },
                        ))),
                    }))
                }
                _ => Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "operation is not exposed by the selected Coinbase API lane",
                ))),
            }
        })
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

    fn execution_constraints<'a>(
        &'a self,
        caller: CallScope<'a>,
        instrument: &'a v1::InstrumentIdentity,
    ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>> {
        Box::pin(async move {
            let market = v1::MarketType::try_from(instrument.market_type)
                .map_err(|_| read_failure(source_unavailable("instrument market invalid")))?;
            let metadata = catalog::by_canonical(market, &instrument.venue_symbol)
                .map_err(|error| read_failure(decode_failure(error, None)))?;
            if market == v1::MarketType::Spot {
                let mut plan = SpotPlan::get(format!(
                    "/api/v3/brokerage/market/products/{}",
                    metadata.native
                ));
                plan.signed = false;
                let body = self
                    .client
                    .spot(
                        caller,
                        &v1::AccountIdentity {
                            venue: v1::ExiVenue::Coinbase as i32,
                            account_uid: String::new(),
                        },
                        &plan,
                        None,
                    )
                    .await
                    .map_err(read_failure)?;
                let row: RawObject = protocol::decode(&body)
                    .map_err(|error| read_failure(decode_failure(error, None)))?;
                let native: String = protocol::read(&row, "product_id")
                    .map_err(|error| read_failure(decode_failure(error, None)))?;
                if native != metadata.native {
                    return Err(read_failure(source_unavailable(
                        "product constraint read returned another instrument",
                    )));
                }
                return Ok(ExecutionConstraintValues {
                    no_minimum_notional: false,
                    price_tick_steps: Vec::new(),
                    price_tick: protocol::decimal(&row, "price_increment")
                        .map_err(|error| read_failure(decode_failure(error, None)))?,
                    quantity_step: Some(
                        protocol::decimal(&row, "base_increment")
                            .map_err(|error| read_failure(decode_failure(error, None)))?,
                    ),
                    minimum_quantity: protocol::optional_decimal(&row, "base_min_size")
                        .map_err(|error| read_failure(decode_failure(error, None)))?,
                    minimum_notional: protocol::optional_decimal(&row, "quote_min_size")
                        .map_err(|error| read_failure(decode_failure(error, None)))?,
                    maximum_quantity: protocol::optional_decimal(&row, "base_max_size")
                        .map_err(|error| read_failure(decode_failure(error, None)))?,
                    venue_symbol_live_order_cap: Some(
                        super::declaration::SPOT_SYMBOL_LIVE_ORDER_CAP,
                    ),
                });
            }
            Ok(ExecutionConstraintValues {
                // Linear get_instruments states min_trade_amount in base units only.
                // https://docs.deribit.com/api-reference/market-data/public-get_instruments
                no_minimum_notional: true,
                price_tick_steps: metadata.tick_steps.clone(),
                price_tick: metadata.tick.clone(),
                quantity_step: metadata.step.clone(),
                minimum_quantity: metadata.minimum_size.clone(),
                minimum_notional: metadata.minimum_notional.clone(),
                maximum_quantity: metadata.maximum_size.clone(),
                venue_symbol_live_order_cap: Some(
                    super::declaration::FUTURES_SYMBOL_LIVE_ORDER_CAP,
                ),
            })
        })
    }

    fn key_statement<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
    ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>> {
        Box::pin(async move {
            let row = self
                .key_permissions(caller, account)
                .await
                .map_err(read_failure)?;
            let portfolio: String = protocol::read(&row, "portfolio_uuid")
                .map_err(|error| read_failure(decode_failure(error, None)))?;
            if portfolio.is_empty() {
                return Err(read_failure(source_unavailable(
                    "CDP key did not establish its portfolio identity",
                )));
            }
            let mut permissions = Vec::new();
            for field in ["can_view", "can_trade", "can_transfer"] {
                if protocol::read::<bool>(&row, field)
                    .map_err(|error| read_failure(decode_failure(error, None)))?
                {
                    permissions.push(field.to_owned());
                }
            }
            Ok(KeyStatement {
                permissions,
                venue_account_id: Some(portfolio),
                ..Default::default()
            })
        })
    }
}

impl Execution {
    #[allow(clippy::too_many_arguments)]
    async fn cancel_replace(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::CancelReplaceOrderRequest,
        mutation: Option<MutationDispatch>,
        fill_history: &mut Option<AuthenticatedFillHistory>,
        recorded_orders: &dyn RecordedOrderIdentities,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let selector = request
            .canceled_order
            .as_ref()
            .ok_or_else(|| source_unavailable("cancel-replace selector missing"))?;
        let cancel_call = ExecutionCall::CancelOrder(v1::CancelOrderRequest {
            mutation: request.mutation.clone(),
            order: Some(selector.clone()),
        });
        let ExecutionReply::CancelOrder(cancel) = self
            .execute(
                caller,
                account,
                &cancel_call,
                Some(MutationDispatch::RiskReducing),
                fill_history,
                recorded_orders,
            )
            .await?
        else {
            return Err(source_unavailable(
                "cancel-replace cancellation returned another operation",
            ));
        };
        let canceled = match cancel.outcome {
            Some(v1::cancel_order_result::Outcome::Submitted(ack)) => {
                return Ok(crate::venue::dispatch::cancel_replace_reply(
                    v1::CancelReplaceOrderSuccess {
                        cancel_status: v1::CancelReplaceLegStatus::Submitted as i32,
                        replacement_status: v1::CancelReplaceLegStatus::NotAttempted as i32,
                        cancel_submission_acknowledgement: Some(*ack),
                        ..Default::default()
                    },
                ));
            }
            Some(v1::cancel_order_result::Outcome::Canceled(success)) => success
                .order
                .ok_or_else(|| source_unavailable("confirmed cancellation has no order fact"))?,
            Some(v1::cancel_order_result::Outcome::Failure(failure)) => {
                return Ok(ExecutionReply::CancelReplaceOrder(
                    v1::CancelReplaceOrderResult {
                        outcome: Some(v1::cancel_replace_order_result::Outcome::Failure(Box::new(
                            failure,
                        ))),
                        identity_reads: cancel.identity_reads,
                        record_problem: cancel.record_problem,
                        ..Default::default()
                    },
                ))
            }
            None => return Err(source_unavailable("cancellation outcome missing")),
        };
        if canceled.terminal_reason != Some(v1::TerminalOrderReason::Canceled as i32) {
            return Ok(crate::venue::dispatch::cancel_replace_reply(
                crate::venue::dispatch::cancel_replace_observation(
                    Some(canceled),
                    v1::CancelReplaceLegStatus::Failure,
                    None,
                    v1::CancelReplaceLegStatus::NotAttempted,
                ),
            ));
        }
        let futures = selector
            .instrument
            .as_ref()
            .is_some_and(|instrument| instrument.market_type == v1::MarketType::Futures as i32);
        let reduce_only = if futures {
            canceled.reduce_only.ok_or_else(|| {
                source_unavailable("canceled perpetual did not state its reduce-only setting")
            })?
        } else {
            false
        };
        let place = ExecutionCall::PlaceOrder(v1::PlaceOrderRequest {
            mutation: request.mutation.clone(),
            account_scope: selector.account_scope.clone(),
            instrument: selector.instrument.clone(),
            side: request.replacement_side,
            order_type: v1::OrderType::Limit as i32,
            size: request.replacement_size.clone(),
            price: request.replacement_price.clone(),
            client_order_id: request.replacement_client_order_id.clone(),
            execution_constraint: Some(v1::OrderExecutionConstraint::Gtc as i32),
            position_side: v1::PositionSide::OneWay as i32,
            margin_mode: v1::MarginMode::Unspecified as i32,
            margin_side_effect: v1::MarginSideEffect::None as i32,
            reduce_only,
            read_back: false,
            ..Default::default()
        });
        let placed = self
            .execute(
                caller,
                account,
                &place,
                mutation,
                fill_history,
                recorded_orders,
            )
            .await;
        let mut success = crate::venue::dispatch::cancel_replace_observation(
            Some(canceled),
            v1::CancelReplaceLegStatus::Success,
            None,
            v1::CancelReplaceLegStatus::Failure,
        );
        let mut identity_reads = cancel.identity_reads;
        let mut fills = Vec::new();
        let mut refused_rows = Vec::new();
        match placed {
            Ok(ExecutionReply::PlaceOrder(result)) => {
                identity_reads.extend(result.identity_reads);
                fills.extend(result.fills);
                refused_rows.extend(result.refused_rows);
                match result.outcome {
                    Some(v1::place_order_result::Outcome::Accepted(order)) => {
                        success.replacement_order = Some(*order);
                        success.replacement_status = v1::CancelReplaceLegStatus::Success as i32;
                    }
                    Some(v1::place_order_result::Outcome::Acknowledged(ack)) => {
                        success.replacement_acknowledgement = Some(*ack);
                        success.replacement_status = v1::CancelReplaceLegStatus::Success as i32;
                    }
                    Some(v1::place_order_result::Outcome::Failure(failure)) => {
                        success.replacement_failure = Some(*failure)
                    }
                    None => return Err(source_unavailable("replacement outcome missing")),
                }
            }
            Ok(_) => return Err(source_unavailable("replacement returned another operation")),
            Err(error) => success.replacement_failure = Some(read_failure(error)),
        }
        let mut result = match crate::venue::dispatch::cancel_replace_reply(success) {
            ExecutionReply::CancelReplaceOrder(result) => result,
            _ => unreachable!(),
        };
        result.identity_reads = identity_reads;
        result.fills = fills;
        result.refused_rows = refused_rows;
        Ok(ExecutionReply::CancelReplaceOrder(result))
    }

    // Derivatives funding stays on Coinbase's portfolio API after migration:
    // https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/guides/derivatives/overview#funding
    async fn transfer(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::TransferRequest,
        mutation: Option<MutationDispatch>,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let spot = self.native_portfolio(caller, account).await?;
        let mut plan = SpotPlan::get("/api/v3/brokerage/portfolios");
        plan.query
            .push(("portfolio_type".to_owned(), "INTX".to_owned()));
        let body = self.client.spot(caller, account, &plan, None).await?;
        let envelope: RawObject =
            protocol::decode(&body).map_err(|error| decode_failure(error, None))?;
        let portfolios: Vec<RawObject> =
            protocol::read(&envelope, "portfolios").map_err(|error| decode_failure(error, None))?;
        let mut futures = None;
        for portfolio in portfolios {
            let deleted: bool = protocol::read(&portfolio, "deleted")
                .map_err(|error| decode_failure(error, None))?;
            if deleted {
                continue;
            }
            let kind: String =
                protocol::read(&portfolio, "type").map_err(|error| decode_failure(error, None))?;
            if kind != "INTX" {
                return Err(source_unavailable(
                    "Coinbase returned another portfolio type",
                ));
            }
            let id: String =
                protocol::read(&portfolio, "uuid").map_err(|error| decode_failure(error, None))?;
            if id.is_empty() || id == spot || futures.replace(id).is_some() {
                return Err(source_unavailable(
                    "Coinbase did not identify one derivatives portfolio",
                ));
            }
        }
        let futures = futures
            .ok_or_else(|| source_unavailable("Coinbase derivatives portfolio is unavailable"))?;
        let (source, destination) = match (
            v1::WalletKind::try_from(request.source_wallet),
            v1::WalletKind::try_from(request.destination_wallet),
        ) {
            (Ok(v1::WalletKind::Spot), Ok(v1::WalletKind::Futures)) => (&spot, &futures),
            (Ok(v1::WalletKind::Futures), Ok(v1::WalletKind::Spot)) => (&futures, &spot),
            _ => {
                return Err(DispatchFailure::operation(unsupported_failure(
                    v1::ExecutionOperation::Transfer,
                    "Coinbase wallet transfer pair",
                )))
            }
        };
        let amount = crate::venue::format_venue_decimal(
            request.amount.as_ref().expect("validated transfer amount"),
        )
        .map_err(|error| decode_error(None, Some(&error)))?;
        let plan = SpotPlan::post(
            "/api/v3/brokerage/portfolios/move_funds",
            json!({
                "funds": {"value": amount, "currency": request.asset},
                "source_portfolio_uuid": source,
                "target_portfolio_uuid": destination,
            }),
        );
        let body = self.client.spot(caller, account, &plan, mutation).await?;
        let reply: RawObject =
            protocol::decode(&body).map_err(|error| decode_failure(error, mutation))?;
        let stated_source: String = protocol::read(&reply, "source_portfolio_uuid")
            .map_err(|error| decode_failure(error, mutation))?;
        let stated_destination: String = protocol::read(&reply, "target_portfolio_uuid")
            .map_err(|error| decode_failure(error, mutation))?;
        if stated_source != *source || stated_destination != *destination {
            return Err(decode_failure(
                ProtocolError::Malformed("transfer portfolio identity"),
                mutation,
            ));
        }
        // move_funds returns portfolio IDs only, with no transfer ID or status.
        Ok(ExecutionReply::Transfer(v1::TransferResult {
            outcome: Some(v1::transfer_result::Outcome::Transfer(v1::TransferRecord {
                account: request.account.clone(),
                source_wallet: request.source_wallet,
                destination_wallet: request.destination_wallet,
                asset: request.asset.clone(),
                amount: request.amount.clone(),
                mutation: request.mutation.clone(),
                update_time: Some(response::observed(now_ms(None)?)),
                ..Default::default()
            })),
            record_problem: None,
        }))
    }

    async fn edit(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::EditOrderRequest,
        mutation: Option<MutationDispatch>,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let selector = request
            .order
            .as_ref()
            .ok_or_else(|| source_unavailable("edit selector missing"))?;
        let market = selector
            .instrument
            .as_ref()
            .ok_or_else(|| source_unavailable("edit instrument missing"))?
            .market_type;
        let price = request
            .price
            .as_ref()
            .ok_or_else(|| source_unavailable("edit price missing"))?;
        let quantity = request
            .quantity
            .as_ref()
            .ok_or_else(|| source_unavailable("edit quantity missing"))?;
        let original = if market == v1::MarketType::Futures as i32 {
            if self.client.global_uid.get().is_none() {
                super::global_execution::summaries(&self.client, caller, account).await?;
            }
            let uid = self
                .client
                .global_uid
                .get()
                .ok_or_else(|| source_unavailable("global account binding missing"))?;
            super::global_execution::order(
                &self.client,
                caller,
                account,
                selector,
                uid,
                &self.namespaces,
            )
            .await?
        } else {
            self.order(caller, account, selector).await?
        };
        if original.state != v1::OrderState::Live as i32
            || original.order_type != Some(v1::OrderType::Limit as i32)
        {
            return Err(DispatchFailure::operation(
                crate::venue::language::terminal_failure(invalid_problem(
                    "native edit requires a live limit order",
                )),
            ));
        }
        let reference = original
            .order
            .as_ref()
            .ok_or_else(|| source_unavailable("edit order reference missing"))?;
        let id = reference
            .exchange_order_id
            .as_ref()
            .ok_or_else(|| source_unavailable("edit native order ID missing"))?;
        let mut fills = Vec::new();
        let mut refused_rows = Vec::new();
        let outcome = if market == v1::MarketType::Futures as i32 {
            let mut plan = super::rest::GlobalPlan::new("private/edit");
            plan.work_class = crate::RestWorkClass::RiskIncreasingEntry;
            plan.parameter("order_id", id)
                .map_err(|error| decode_failure(error, None))?;
            plan.decimal("amount", quantity)
                .map_err(|error| decode_failure(error, None))?;
            plan.decimal("price", price)
                .map_err(|error| decode_failure(error, None))?;
            if original.execution_constraint == Some(v1::OrderExecutionConstraint::PostOnly as i32)
            {
                plan.parameter("post_only", true)
                    .map_err(|error| decode_failure(error, None))?;
                plan.parameter("reject_post_only", true)
                    .map_err(|error| decode_failure(error, None))?;
            }
            let result = super::global_response::result(
                &self.client.global(caller, account, &plan, mutation).await?,
            )
            .map_err(|error| decode_failure(error, mutation))?;
            let row: RawObject = protocol::read(&result, "order")
                .map_err(|error| decode_failure(error, mutation))?;
            let uid = self
                .client
                .global_uid
                .get()
                .ok_or_else(|| source_unavailable("global account binding missing"))?;
            let updated = super::global_response::order(
                &row,
                selector
                    .account_scope
                    .as_ref()
                    .ok_or_else(|| source_unavailable("edit scope missing"))?,
                uid,
                now_ms(None)?,
                &self.namespaces,
            )
            .map_err(|error| decode_failure(error, mutation))?;
            if updated.order != original.order {
                return Err(decode_failure(
                    ProtocolError::Malformed("native edit changed order identity"),
                    mutation,
                ));
            }
            (fills, refused_rows) =
                super::global_response::returned_fills(&result, uid, &updated, &self.namespaces)
                    .map_err(|error| decode_failure(error, mutation))?;
            v1::edit_order_result::Outcome::ObservedOrder(Box::new(updated))
        } else {
            let plan = SpotPlan::post(
                "/api/v3/brokerage/orders/edit",
                json!({"order_id":id,"price":crate::venue::format_venue_decimal(price).map_err(|error| decode_error(None, Some(&error)))?,"size":crate::venue::format_venue_decimal(quantity).map_err(|error| decode_error(None, Some(&error)))?}),
            );
            self.client.spot(caller, account, &plan, mutation).await?;
            v1::edit_order_result::Outcome::Submitted(Box::new(v1::OrderAcknowledgement {
                order: Some(reference.clone()),
                observed_at: Some(response::observed(now_ms(None)?)),
                source_time: None,
                venue_status: None,
            }))
        };
        Ok(ExecutionReply::EditOrder(v1::EditOrderResult {
            outcome: Some(outcome),
            fills,
            refused_rows,
            ..Default::default()
        }))
    }

    pub(super) async fn key_permissions(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
    ) -> Result<RawObject, DispatchFailure> {
        let body = self
            .client
            .spot(
                caller,
                account,
                &SpotPlan::get("/api/v3/brokerage/key_permissions"),
                None,
            )
            .await?;
        let row: RawObject =
            protocol::decode(&body).map_err(|error| decode_failure(error, None))?;
        let portfolio: String =
            protocol::read(&row, "portfolio_uuid").map_err(|error| decode_failure(error, None))?;
        if portfolio.is_empty() {
            return Err(source_unavailable(
                "CDP key did not name its native portfolio",
            ));
        }
        let bound = self
            .portfolio
            .get_or_init(|| async { portfolio.clone() })
            .await;
        if bound != &portfolio {
            return Err(source_unavailable(
                "CDP key's native portfolio changed during this credential generation",
            ));
        }
        Ok(row)
    }

    pub(super) async fn native_portfolio(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
    ) -> Result<String, DispatchFailure> {
        if let Some(portfolio) = self.portfolio.get() {
            return Ok(portfolio.clone());
        }
        self.key_permissions(caller, account).await?;
        self.portfolio
            .get()
            .cloned()
            .ok_or_else(|| source_unavailable("CDP key's native portfolio is unavailable"))
    }

    pub(super) async fn order(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        selector: &v1::OrderSelector,
    ) -> Result<v1::OrderRecord, DispatchFailure> {
        let scope = selector
            .account_scope
            .as_ref()
            .ok_or_else(|| source_unavailable("order scope missing"))?;
        let expected = selector
            .instrument
            .as_ref()
            .ok_or_else(|| source_unavailable("order instrument missing"))?;
        let portfolio = self.native_portfolio(caller, account).await?;
        match selector.order_id.as_ref() {
            Some(v1::order_selector::OrderId::ExchangeOrderId(id)) => {
                if !id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                {
                    return Err(source_unavailable(
                        "native order ID cannot be encoded as a path segment",
                    ));
                }
                let body = self
                    .client
                    .spot(
                        caller,
                        account,
                        &SpotPlan::get(format!("/api/v3/brokerage/orders/historical/{id}")),
                        None,
                    )
                    .await?;
                let envelope: RawObject =
                    protocol::decode(&body).map_err(|error| decode_failure(error, None))?;
                let row: RawObject = protocol::read(&envelope, "order")
                    .map_err(|error| decode_failure(error, None))?;
                let record = response::order(
                    &row,
                    scope,
                    now_ms(None)?,
                    Some(&portfolio),
                    &self.namespaces,
                    &mut None,
                )
                .map_err(|error| decode_failure(error, None))?;
                if record.order.as_ref().is_none_or(|reference| {
                    reference.instrument.as_ref() != Some(expected)
                        || reference.exchange_order_id.as_deref() != Some(id.as_str())
                }) {
                    return Err(source_unavailable("order read returned another identity"));
                }
                Ok(record)
            }
            Some(v1::order_selector::OrderId::ClientOrderId(id)) => {
                let batch = self
                    .orders(caller, account, scope, Some(expected), false)
                    .await?;
                if !batch.refused_rows.is_empty() {
                    return Err(source_unavailable(
                        "client identity scan contains unexpressed source orders",
                    ));
                }
                let mut matches = batch.orders.into_iter().filter(|record| {
                    record
                        .order
                        .as_ref()
                        .and_then(|order| order.client_order_id.as_deref())
                        == Some(id.as_str())
                });
                let record = matches.next().ok_or_else(|| source_unavailable("no direct Coinbase client-ID lookup exists; a no-match history scan does not prove absence"))?;
                if matches.next().is_some() {
                    return Err(source_unavailable(
                        "client identity scan found multiple native orders",
                    ));
                }
                Ok(record)
            }
            None => Err(source_unavailable("order ID missing")),
        }
    }

    async fn open_orders(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetOpenOrdersRequest,
    ) -> Result<v1::OrderRecordBatch, DispatchFailure> {
        let scope = request
            .account_scope
            .as_ref()
            .ok_or_else(|| source_unavailable("open order scope missing"))?;
        self.orders(caller, account, scope, request.instrument.as_ref(), true)
            .await
    }

    async fn orders(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        scope: &v1::ExecutionAccountScope,
        instrument: Option<&v1::InstrumentIdentity>,
        live_only: bool,
    ) -> Result<v1::OrderRecordBatch, DispatchFailure> {
        spot_scope(scope).map_err(|error| decode_failure(error, None))?;
        let native = instrument
            .map(|instrument| catalog::by_canonical(v1::MarketType::Spot, &instrument.venue_symbol))
            .transpose()
            .map_err(|error| decode_failure(error, None))?;
        let portfolio = self.native_portfolio(caller, account).await?;
        let mut batch = v1::OrderRecordBatch::default();
        let mut seen_orders = BTreeMap::new();
        for source in PLACEMENT_SOURCES {
            batch = page_history(
                super::declaration::DECLARATION.history_paging,
                caller,
                None::<String>,
                batch,
                |cursor, mut batch| {
                    let native = native.as_ref();
                    let portfolio = &portfolio;
                    async move {
                        let mut plan = SpotPlan::get("/api/v3/brokerage/orders/historical/batch");
                        plan.query = vec![
                            ("product_type".to_owned(), "SPOT".to_owned()),
                            ("limit".to_owned(), "250".to_owned()),
                            ("order_placement_source".to_owned(), source.to_owned()),
                        ];
                        if let Some(native) = native {
                            plan.query
                                .push(("product_ids".to_owned(), native.native.clone()));
                        }
                        if let Some(cursor) = cursor {
                            plan.query.push(("cursor".to_owned(), cursor));
                        }
                        if live_only {
                            for state in
                                ["OPEN", "PENDING", "QUEUED", "CANCEL_QUEUED", "EDIT_QUEUED"]
                            {
                                plan.query
                                    .push(("order_status".to_owned(), state.to_owned()));
                            }
                        }
                        let body = self.client.spot(caller, account, &plan, None).await?;
                        let envelope: RawObject =
                            protocol::decode(&body).map_err(|error| decode_failure(error, None))?;
                        let rows: Vec<RawObject> = protocol::read(&envelope, "orders")
                            .map_err(|error| decode_failure(error, None))?;
                        let observed = now_ms(None)?;
                        for row in rows {
                            let mut refused = None;
                            match response::order(
                                &row,
                                scope,
                                observed,
                                Some(portfolio),
                                &self.namespaces,
                                &mut refused,
                            ) {
                                Ok(order)
                                    if !live_only || order.state == v1::OrderState::Live as i32 =>
                                {
                                    batch.orders.push(order)
                                }
                                Ok(order) => {
                                    let stated = order
                                        .order
                                        .as_ref()
                                        .and_then(|reference| reference.instrument.clone());
                                    batch.refused_rows.push(naming_instrument(
                                        row_refusal(
                                            "order".to_owned(),
                                            "live order query returned a terminal order",
                                        ),
                                        stated.as_ref(),
                                    ))
                                }
                                Err(error) => batch.refused_rows.push(naming_instrument(
                                    row_refusal_for(
                                        protocol::optional::<String>(&row, "order_id")
                                            .unwrap_or(None)
                                            .unwrap_or_else(|| "order".to_owned()),
                                        &error,
                                    ),
                                    refused.as_ref(),
                                )),
                            }
                        }
                        let more: bool = protocol::read(&envelope, "has_next")
                            .map_err(|error| decode_failure(error, None))?;
                        let cursor: Option<String> = protocol::optional(&envelope, "cursor")
                            .map_err(|error| decode_failure(error, None))?;
                        if more && cursor.as_ref().is_none_or(String::is_empty) {
                            return Err(source_unavailable(
                                "order page advertises continuation without a cursor",
                            ));
                        }
                        Ok(HistoryPage {
                            state: batch,
                            next: more.then_some(cursor),
                        })
                    }
                },
            )
            .await?;
        }
        for record in batch.orders.drain(..) {
            let id = record
                .order
                .as_ref()
                .and_then(|reference| reference.exchange_order_id.clone())
                .ok_or_else(|| source_unavailable("order reference missing"))?;
            if let Some(previous) = seen_orders.insert(id, record.clone()) {
                if previous != record {
                    return Err(source_unavailable(
                        "paged order snapshot changed across duplicate native identity",
                    ));
                }
            }
        }
        batch.orders = seen_orders.into_values().collect();
        batch.observed_at = Some(response::observed(now_ms(None)?));
        Ok(batch)
    }

    async fn cancel(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::CancelOrderRequest,
        mutation: Option<MutationDispatch>,
    ) -> Result<v1::CancelOrderResult, DispatchFailure> {
        let selector = request
            .order
            .as_ref()
            .ok_or_else(|| source_unavailable("cancel selector missing"))?;
        let original = self.order(caller, account, selector).await?;
        if original.state == v1::OrderState::Terminal as i32 {
            return Ok(v1::CancelOrderResult {
                outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                    v1::CancelOrderSuccess {
                        order: Some(original),
                    },
                ))),
                ..Default::default()
            });
        }
        let reference = original
            .order
            .as_ref()
            .ok_or_else(|| source_unavailable("cancel order identity missing"))?;
        let id = reference
            .exchange_order_id
            .as_ref()
            .ok_or_else(|| source_unavailable("cancel native order ID missing"))?;
        let mut plan = SpotPlan::post(
            "/api/v3/brokerage/orders/batch_cancel",
            json!({"order_ids":[id]}),
        );
        plan.work_class = crate::RestWorkClass::CancelRiskReduction;
        let body = self.client.spot(caller, account, &plan, mutation).await?;
        let envelope: RawObject =
            protocol::decode(&body).map_err(|error| decode_failure(error, mutation))?;
        let results: Vec<RawObject> = protocol::read(&envelope, "results")
            .map_err(|error| decode_failure(error, mutation))?;
        if results.len() != 1 {
            return Err(source_unavailable("cancel reply did not name one result"));
        }
        let returned: String = protocol::read(&results[0], "order_id")
            .map_err(|error| decode_failure(error, mutation))?;
        if returned != *id {
            return Err(source_unavailable(
                "cancel reply names another native order",
            ));
        }
        let success: bool = protocol::read(&results[0], "success")
            .map_err(|error| decode_failure(error, mutation))?;
        if !success {
            let reason: String = protocol::read(&results[0], "failure_reason")
                .map_err(|error| decode_failure(error, mutation))?;
            return Err(DispatchFailure::operation(
                crate::venue::language::terminal_failure(crate::venue::language::upstream_problem(
                    &format!("Coinbase cancellation refused: {reason}"),
                    v1::RetryDisposition::Terminal,
                )),
            ));
        }
        let read_selector = v1::OrderSelector {
            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(id.clone())),
            ..selector.clone()
        };
        let submitted_at = response::observed(now_ms(None)?);
        match self.order(caller, account, &read_selector).await {
            Ok(confirmed) if confirmed.state == v1::OrderState::Terminal as i32 => {
                Ok(v1::CancelOrderResult {
                    outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                        v1::CancelOrderSuccess {
                            order: Some(confirmed),
                        },
                    ))),
                    ..Default::default()
                })
            }
            read => {
                let (venue_status, identity_read) = match read {
                    Ok(confirmed) => (
                        confirmed.venue_status.clone(),
                        v1::GetOrderResult {
                            outcome: Some(v1::get_order_result::Outcome::Order(Box::new(
                                confirmed,
                            ))),
                            ..Default::default()
                        },
                    ),
                    Err(error) => (
                        None,
                        v1::GetOrderResult {
                            outcome: Some(v1::get_order_result::Outcome::Failure(Box::new(
                                read_failure(error),
                            ))),
                            ..Default::default()
                        },
                    ),
                };
                Ok(v1::CancelOrderResult {
                    outcome: Some(v1::cancel_order_result::Outcome::Submitted(Box::new(
                        v1::CancelSubmissionAcknowledgement {
                            order: Some(read_selector),
                            venue_status,
                            observed_at: Some(submitted_at),
                            source_time: None,
                        },
                    ))),
                    identity_reads: vec![identity_read],
                    ..Default::default()
                })
            }
        }
    }

    async fn balances(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        scope: &v1::ExecutionAccountScope,
        assets: &[String],
    ) -> Result<v1::BalanceBatch, DispatchFailure> {
        spot_scope(scope).map_err(|error| decode_failure(error, None))?;
        let portfolio = self.native_portfolio(caller, account).await?;
        let portfolio = portfolio.as_str();
        let mut batch = page_history(
            super::declaration::DECLARATION.history_paging,
            caller,
            None::<String>,
            v1::BalanceBatch {
                account_scope: Some(scope.clone()),
                ..Default::default()
            },
            |cursor, mut batch| async move {
                let mut plan = SpotPlan::get("/api/v3/brokerage/accounts");
                plan.query.push(("limit".to_owned(), "250".to_owned()));
                if let Some(cursor) = cursor {
                    plan.query.push(("cursor".to_owned(), cursor));
                }
                let body = self.client.spot(caller, account, &plan, None).await?;
                let envelope: RawObject =
                    protocol::decode(&body).map_err(|error| decode_failure(error, None))?;
                let rows: Vec<RawObject> = protocol::read(&envelope, "accounts")
                    .map_err(|error| decode_failure(error, None))?;
                for row in rows {
                    let decoded = (|| -> Result<Option<v1::BalanceRecord>, ProtocolError> {
                        let platform: String = protocol::read(&row, "platform")?;
                        if platform != "ACCOUNT_PLATFORM_CONSUMER" {
                            return Ok(None);
                        }
                        response::check_portfolio(&row, Some(portfolio))?;
                        let asset: String = protocol::read(&row, "currency")?;
                        if !assets.is_empty() && !assets.contains(&asset) {
                            return Ok(None);
                        }
                        let available: RawObject = protocol::read(&row, "available_balance")?;
                        let hold: RawObject = protocol::read(&row, "hold")?;
                        for amount in [&available, &hold] {
                            if protocol::read::<String>(amount, "currency")? != asset {
                                return Err(ProtocolError::Malformed("account balance currency"));
                            }
                        }
                        Ok(Some(v1::BalanceRecord {
                            asset,
                            balance: Some(v1::balance_record::Balance::Spot(v1::SpotBalance {
                                free: Some(protocol::decimal(&available, "value")?),
                                locked: Some(protocol::decimal(&hold, "value")?),
                                total_balance: None,
                            })),
                            freshness: None,
                        }))
                    })();
                    match decoded {
                        Ok(Some(balance)) => batch.balances.push(balance),
                        Ok(None) => {}
                        Err(error) => batch
                            .refused_rows
                            .push(row_refusal_for("account".to_owned(), &error)),
                    }
                }
                let more: bool = protocol::read(&envelope, "has_next")
                    .map_err(|error| decode_failure(error, None))?;
                let cursor: Option<String> = protocol::optional(&envelope, "cursor")
                    .map_err(|error| decode_failure(error, None))?;
                if more && cursor.as_ref().is_none_or(String::is_empty) {
                    return Err(source_unavailable("account page lacks its stated cursor"));
                }
                Ok(HistoryPage {
                    state: batch,
                    next: more.then_some(cursor),
                })
            },
        )
        .await?;
        let mut assets_seen = BTreeSet::new();
        if batch
            .balances
            .iter()
            .any(|balance| !assets_seen.insert(balance.asset.clone()))
        {
            return Err(source_unavailable("multiple native account balances share one asset; they are not summed into another account"));
        }
        batch.observed_at = Some(response::observed(now_ms(None)?));
        Ok(batch)
    }

    async fn fills(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetFillsRequest,
        observed: i64,
    ) -> Result<(v1::FillBatch, AuthenticatedFillHistory), DispatchFailure> {
        let scope = request
            .account_scope
            .as_ref()
            .ok_or_else(|| source_unavailable("fill scope missing"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or_else(|| source_unavailable("fill instrument missing"))?;
        let metadata = catalog::by_canonical(v1::MarketType::Spot, &instrument.venue_symbol)
            .map_err(|error| decode_failure(error, None))?;
        let portfolio = self.native_portfolio(caller, account).await?;
        let mut query = vec![
            ("product_ids".to_owned(), metadata.native.clone()),
            ("limit".to_owned(), request.limit.min(100).to_string()),
        ];
        if let Some(id) = &request.exchange_order_id {
            query.push(("order_ids".to_owned(), id.clone()));
        }
        if request.client_order_id.is_some() && request.exchange_order_id.is_none() {
            return Err(source_unavailable(
                "Coinbase fills cannot be filtered authoritatively by client order ID alone",
            ));
        }
        if let Some(start) = &request.start_time {
            query.push((
                "start_sequence_timestamp".to_owned(),
                timestamp_text(start).map_err(|error| decode_failure(error, None))?,
            ));
        }
        if let Some(end) = &request.end_time_exclusive {
            query.push((
                "end_sequence_timestamp".to_owned(),
                timestamp_text(end).map_err(|error| decode_failure(error, None))?,
            ));
        }
        let initial = (
            v1::FillBatch {
                account_scope: Some(scope.clone()),
                native_entries_only: false,
                ..Default::default()
            },
            0_u32,
            false,
        );
        let (mut batch, pages, unprovable) = page_history(
            super::declaration::DECLARATION.history_paging,
            caller,
            None::<String>,
            initial,
            |cursor, (mut batch, pages, mut unprovable)| {
                let query = &query;
                let portfolio = &portfolio;
                async move {
                    let mut plan = SpotPlan::get("/api/v3/brokerage/orders/historical/fills");
                    plan.query = query.clone();
                    if let Some(cursor) = cursor {
                        plan.query.push(("cursor".to_owned(), cursor));
                    }
                    let body = self.client.spot(caller, account, &plan, None).await?;
                    let envelope: RawObject =
                        protocol::decode(&body).map_err(|error| decode_failure(error, None))?;
                    if protocol::optional::<bool>(&envelope, "proof_token_required")
                        .map_err(|error| decode_failure(error, None))?
                        == Some(true)
                    {
                        return Err(source_unavailable(
                            "Coinbase history requires an unavailable EU SCA proof token",
                        ));
                    }
                    let rows: Vec<RawObject> = protocol::read(&envelope, "fills")
                        .map_err(|error| decode_failure(error, None))?;
                    let count = rows.len();
                    for row in rows {
                        let mut refused = None;
                        match response::native_entry(
                            &row,
                            scope,
                            observed,
                            Some(portfolio),
                            &self.namespaces,
                            &mut refused,
                        ) {
                            Ok(entry) => batch.native_entries.push(entry),
                            Err(error) => batch.refused_rows.push(naming_instrument(
                                row_refusal_for("fill entry".to_owned(), &error),
                                refused.as_ref(),
                            )),
                        }
                        let mut refused = None;
                        match response::fill(&row, portfolio, &self.namespaces, &mut refused) {
                            Ok(Some(fill)) => batch.fills.push(fill),
                            Ok(None) => batch.native_entries_only = true,
                            Err(error) => {
                                batch.native_entries_only = true;
                                batch.refused_rows.push(naming_instrument(
                                    row_refusal_for("ordinary fill".to_owned(), &error),
                                    refused.as_ref(),
                                ));
                            }
                        }
                    }
                    let cursor = protocol::optional::<String>(&envelope, "cursor")
                        .map_err(|error| decode_failure(error, None))?
                        .filter(|cursor| !cursor.is_empty());
                    if cursor.is_none() && count >= request.limit.min(100) as usize {
                        unprovable = true;
                    }
                    Ok(HistoryPage {
                        state: (
                            batch,
                            pages
                                .checked_add(1)
                                .ok_or_else(|| source_unavailable("fill page counter overflow"))?,
                            unprovable,
                        ),
                        next: cursor.map(Some),
                    })
                }
            },
        )
        .await?;
        let mut entries = BTreeMap::new();
        for entry in batch.native_entries.drain(..) {
            if let Some(previous) = entries.insert(entry.entry_id.clone(), entry.clone()) {
                if previous != entry {
                    return Err(source_unavailable(
                        "native fill entry changed across paged source reads",
                    ));
                }
            }
        }
        batch.native_entries = entries.into_values().collect();
        let mut fills = BTreeMap::new();
        for fill in batch.fills.drain(..) {
            if let Some(previous) = fills.insert(fill.trade_id.clone(), fill.clone()) {
                if previous != fill {
                    return Err(source_unavailable(
                        "ordinary fill changed across paged source reads",
                    ));
                }
            }
        }
        batch.fills = fills.into_values().collect();
        let exhaustion = if unprovable || !batch.refused_rows.is_empty() {
            AuthenticatedHistoryExhaustion::Unprovable {
                reason: AuthenticatedHistoryUnprovableReason::InvalidPageContract,
            }
        } else {
            AuthenticatedHistoryExhaustion::Exhausted
        };
        Ok((
            batch,
            AuthenticatedFillHistory {
                source_identity: "/api/v3/brokerage/orders/historical/fills".to_owned(),
                page_count: pages,
                exhaustion,
            },
        ))
    }
}

fn timestamp_text(timestamp: &v1::Timestamp) -> Result<String, ProtocolError> {
    time::OffsetDateTime::from_unix_timestamp_nanos(crate::clock::timestamp_scalar(timestamp))
        .map_err(|_| ProtocolError::Malformed("history timestamp range"))?
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|_| ProtocolError::Malformed("history timestamp formatting"))
}
