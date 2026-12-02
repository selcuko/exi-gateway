use std::collections::BTreeMap;

use exi_contract::v1;

use crate::namespaces::Namespaces;
use crate::venue::dispatch::{
    account_snapshot_reply, balances_reply, cancel_all_reply, decode_error, fills_reply, now_ms,
    open_orders_reply, order_reply, positions_reply, read_failure, row_refusal_for,
    AuthenticatedFillHistory, AuthenticatedHistoryExhaustion, AuthenticatedHistoryUnprovableReason,
};
use crate::venue::execution_seam::{RecordedOrderIdentities, VenueFuture};
use crate::venue::language::{
    dependency_problem, retryable_failure_with_command, unsupported_failure, CallScope,
    DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch,
};
use crate::venue::paging::{page_history, HistoryPage};
use crate::venue::RawObject;

use super::{
    catalog, global_response as response,
    protocol::{self, ProtocolError},
    rest::{Client, GlobalPlan},
};

fn failed(error: ProtocolError, mutation: Option<MutationDispatch>) -> DispatchFailure {
    decode_error(mutation, Some(&error))
}
fn unavailable(detail: &str) -> DispatchFailure {
    DispatchFailure::operation(retryable_failure_with_command(dependency_problem(detail)))
}
fn scope(
    scope: Option<&v1::ExecutionAccountScope>,
) -> Result<&v1::ExecutionAccountScope, DispatchFailure> {
    let scope = scope.ok_or_else(|| unavailable("global account scope missing"))?;
    if scope.wallet != v1::WalletKind::Futures as i32 {
        return Err(unavailable("global call needs the futures wallet"));
    }
    Ok(scope)
}
fn instrument(
    identity: Option<&v1::InstrumentIdentity>,
) -> Result<std::sync::Arc<catalog::Instrument>, DispatchFailure> {
    let identity = identity.ok_or_else(|| unavailable("global instrument missing"))?;
    if identity.market_type != v1::MarketType::Futures as i32 {
        return Err(unavailable("global call needs a perpetual instrument"));
    }
    catalog::by_canonical(v1::MarketType::Futures, &identity.venue_symbol)
        .map_err(|error| failed(error, None))
}
fn millis(time: &v1::Timestamp) -> Result<i64, DispatchFailure> {
    i64::try_from(crate::clock::timestamp_scalar(time).div_euclid(1_000_000))
        .map_err(|_| unavailable("global history time exceeds native milliseconds"))
}

pub fn place_plan(request: &v1::PlaceOrderRequest) -> Result<GlobalPlan, ProtocolError> {
    let identity = request
        .instrument
        .as_ref()
        .ok_or(ProtocolError::Missing("instrument"))?;
    let instrument = catalog::by_canonical(v1::MarketType::Futures, &identity.venue_symbol)?;
    if identity.market_type != v1::MarketType::Futures as i32
        || request
            .account_scope
            .as_ref()
            .is_none_or(|scope| scope.wallet != v1::WalletKind::Futures as i32)
    {
        return Err(ProtocolError::Malformed("global placement scope"));
    }
    if request.position_side != v1::PositionSide::OneWay as i32
        || !matches!(
            v1::MarginMode::try_from(request.margin_mode),
            Ok(v1::MarginMode::Unspecified | v1::MarginMode::Cross)
        )
        || request.margin_side_effect != v1::MarginSideEffect::None as i32
    {
        return Err(ProtocolError::Malformed(
            "global placement does not change margin scope or collateral",
        ));
    }
    let mut plan = GlobalPlan::new(match v1::OrderSide::try_from(request.side) {
        Ok(v1::OrderSide::Buy) => "private/buy",
        Ok(v1::OrderSide::Sell) => "private/sell",
        _ => return Err(ProtocolError::Malformed("global order side")),
    });
    plan.work_class = crate::RestWorkClass::RiskIncreasingEntry;
    plan.parameter("instrument_name", &instrument.native)?;
    plan.parameter("label", &request.client_order_id)?;
    let Some(v1::order_size::Size::BaseQuantity(size)) =
        request.size.as_ref().and_then(|size| size.size.as_ref())
    else {
        return Err(ProtocolError::Malformed(
            "global linear placement requires base quantity",
        ));
    };
    plan.decimal("amount", size)?;
    plan.parameter("reduce_only", request.reduce_only)?;
    match v1::OrderType::try_from(request.order_type) {
        Ok(v1::OrderType::Market) => {
            plan.parameter("type", "market")?;
            plan.parameter("time_in_force", "immediate_or_cancel")?;
        }
        Ok(v1::OrderType::Limit) => {
            plan.parameter("type", "limit")?;
            plan.decimal(
                "price",
                request
                    .price
                    .as_ref()
                    .ok_or(ProtocolError::Missing("price"))?,
            )?;
            let constraint = request
                .execution_constraint
                .and_then(|value| v1::OrderExecutionConstraint::try_from(value).ok())
                .ok_or(ProtocolError::Missing("execution_constraint"))?;
            let time = match constraint {
                v1::OrderExecutionConstraint::Gtc | v1::OrderExecutionConstraint::PostOnly => {
                    "good_til_cancelled"
                }
                v1::OrderExecutionConstraint::Ioc => "immediate_or_cancel",
                v1::OrderExecutionConstraint::Fok => "fill_or_kill",
                _ => return Err(ProtocolError::Malformed("global limit constraint")),
            };
            plan.parameter("time_in_force", time)?;
            plan.parameter(
                "post_only",
                constraint == v1::OrderExecutionConstraint::PostOnly,
            )?;
            if constraint == v1::OrderExecutionConstraint::PostOnly {
                plan.parameter("reject_post_only", true)?;
            }
        }
        _ => return Err(ProtocolError::Malformed("global order type")),
    }
    Ok(plan)
}

pub async fn summaries(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
) -> Result<RawObject, DispatchFailure> {
    let mut plan = GlobalPlan::new("private/get_account_summaries");
    plan.parameter("extended", true)
        .map_err(|error| failed(error, None))?;
    let result = response::result(&client.global(caller, account, &plan, None).await?)
        .map_err(|error| failed(error, None))?;
    client
        .bind_global_uid(&result)
        .await
        .map_err(|error| failed(error, None))?;
    Ok(result)
}

pub(super) async fn bound_uid(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
) -> Result<String, DispatchFailure> {
    if client.global_uid.get().is_none() {
        summaries(client, caller, account).await?;
    }
    client
        .global_uid
        .get()
        .cloned()
        .ok_or_else(|| unavailable("global account binding missing"))
}

#[allow(clippy::too_many_arguments)]
pub async fn execute(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
    mutation: Option<MutationDispatch>,
    fill_history: &mut Option<AuthenticatedFillHistory>,
    recorded: &dyn RecordedOrderIdentities,
    namespaces: &Namespaces,
) -> Result<ExecutionReply, DispatchFailure> {
    let uid = bound_uid(client, caller, account).await?;
    match call {
        ExecutionCall::GetDerivativesConfiguration(request) => {
            Ok(ExecutionReply::GetDerivativesConfiguration(
                configuration(
                    client,
                    caller,
                    account,
                    scope(request.account_scope.as_ref())?,
                    request.instrument.as_ref(),
                )
                .await?,
            ))
        }
        ExecutionCall::SetLeverage(request) => {
            let instrument = instrument(request.instrument.as_ref())?;
            let mut plan = GlobalPlan::new("private/set_leverage");
            plan.work_class = crate::RestWorkClass::RiskIncreasingEntry;
            plan.parameter("instrument_name", &instrument.native)
                .map_err(|error| failed(error, None))?;
            match request.setting.as_ref() {
                Some(v1::set_leverage_request::Setting::CustomLeverage(value)) => plan
                    .decimal("leverage", value)
                    .map_err(|error| failed(error, None))?,
                Some(v1::set_leverage_request::Setting::UseDefault(true)) => plan
                    .parameter("leverage", Option::<u8>::None)
                    .map_err(|error| failed(error, None))?,
                _ => return Err(unavailable("leverage setting missing")),
            }
            client.global(caller, account, &plan, mutation).await?;
            Ok(ExecutionReply::SetLeverage(
                configuration(
                    client,
                    caller,
                    account,
                    scope(request.account_scope.as_ref())?,
                    request.instrument.as_ref(),
                )
                .await?,
            ))
        }
        ExecutionCall::SetMarginModel(request) => {
            let model =
                margin_model_name(request.margin_model).map_err(|error| failed(error, None))?;
            let mut plan = GlobalPlan::new("private/change_margin_model");
            plan.work_class = crate::RestWorkClass::RiskIncreasingEntry;
            plan.parameter("margin_model", model)
                .map_err(|error| failed(error, None))?;
            client.global(caller, account, &plan, mutation).await?;
            Ok(ExecutionReply::SetMarginModel(
                configuration(
                    client,
                    caller,
                    account,
                    scope(request.account_scope.as_ref())?,
                    None,
                )
                .await?,
            ))
        }
        ExecutionCall::PlaceOrder(request) => {
            let plan = place_plan(request).map_err(|error| failed(error, None))?;
            let result = response::result(&client.global(caller, account, &plan, mutation).await?)
                .map_err(|error| failed(error, mutation))?;
            let row: RawObject =
                protocol::read(&result, "order").map_err(|error| failed(error, mutation))?;
            let record = response::order(
                &row,
                scope(request.account_scope.as_ref())?,
                &uid,
                now_ms(None)?,
                namespaces,
            )
            .map_err(|error| failed(error, mutation))?;
            if record
                .order
                .as_ref()
                .and_then(|order| order.client_order_id.as_deref())
                != Some(&request.client_order_id)
                || record
                    .order
                    .as_ref()
                    .and_then(|order| order.instrument.as_ref())
                    != request.instrument.as_ref()
            {
                return Err(failed(
                    ProtocolError::Malformed("global placement identity"),
                    mutation,
                ));
            }
            let (fills, refused_rows) =
                response::returned_fills(&result, &uid, &record, namespaces)
                    .map_err(|error| failed(error, mutation))?;
            Ok(ExecutionReply::PlaceOrder(v1::PlaceOrderResult {
                outcome: Some(v1::place_order_result::Outcome::Accepted(Box::new(record))),
                fills,
                refused_rows,
                ..Default::default()
            }))
        }
        ExecutionCall::GetOrder(request) => Ok(order_reply(
            order(
                client,
                caller,
                account,
                request
                    .order
                    .as_ref()
                    .ok_or_else(|| unavailable("order selector missing"))?,
                &uid,
                namespaces,
            )
            .await?,
        )),
        ExecutionCall::GetOpenOrders(request) => Ok(open_orders_reply(
            open_orders(client, caller, account, request, &uid, namespaces).await?,
        )),
        ExecutionCall::CancelOrder(request) => Ok(ExecutionReply::CancelOrder(
            cancel(client, caller, account, request, mutation, &uid, namespaces).await?,
        )),
        ExecutionCall::CancelAllOrders(request) => {
            let query = v1::GetOpenOrdersRequest {
                account_scope: request.account_scope.clone(),
                instrument: request.instrument.clone(),
                context: None,
            };
            let rows = open_orders(client, caller, account, &query, &uid, namespaces).await?;
            if !rows.refused_rows.is_empty() {
                return Err(unavailable(
                    "global cancel-all cannot identify every source order",
                ));
            }
            let namespace = request
                .mutation
                .as_ref()
                .and_then(|identity| identity.namespace.as_deref());
            let mut results = Vec::new();
            for row in rows.orders {
                if request.whole_account != Some(true) && row.namespace.as_deref() != namespace {
                    continue;
                }
                let reference = row
                    .order
                    .ok_or_else(|| unavailable("open order reference missing"))?;
                let cancel_request = v1::CancelOrderRequest {
                    mutation: request.mutation.clone(),
                    order: Some(v1::OrderSelector {
                        account_scope: reference.account_scope,
                        instrument: reference.instrument,
                        order_id: reference
                            .exchange_order_id
                            .map(v1::order_selector::OrderId::ExchangeOrderId),
                    }),
                };
                results.push(
                    cancel(
                        client,
                        caller,
                        account,
                        &cancel_request,
                        mutation,
                        &uid,
                        namespaces,
                    )
                    .await?,
                );
            }
            Ok(cancel_all_reply(results, now_ms(None)?))
        }
        ExecutionCall::GetAccountSnapshot(request) => {
            let scope = scope(request.account_scope.as_ref())?;
            let result = summaries(client, caller, account).await?;
            let balances = balance_batch(&result, scope, &[])?;
            let positions = positions(client, caller, account, scope, None, &uid).await?;
            let mut refused = balances.refused_rows;
            refused.extend(positions.refused_rows);
            let mut plan = GlobalPlan::new("private/get_account_summary");
            plan.parameter("currency", "USDC")
                .map_err(|error| failed(error, None))?;
            plan.parameter("extended", true)
                .map_err(|error| failed(error, None))?;
            let summary = response::result(&client.global(caller, account, &plan, None).await?)
                .map_err(|error| failed(error, None))?;
            client
                .bind_global_uid(&summary)
                .await
                .map_err(|error| failed(error, None))?;
            let totals = v1::AccountTotals {
                multi_assets_margin: None,
                asset: Some(
                    protocol::read(&summary, "currency").map_err(|error| failed(error, None))?,
                ),
                wallet_balance: protocol::optional_decimal(&summary, "balance")
                    .map_err(|error| failed(error, None))?,
                available_balance: protocol::optional_decimal(&summary, "available_funds")
                    .map_err(|error| failed(error, None))?,
                unrealized_profit: protocol::optional_decimal(&summary, "session_upl")
                    .map_err(|error| failed(error, None))?,
                margin_balance: protocol::optional_decimal(&summary, "margin_balance")
                    .map_err(|error| failed(error, None))?,
                initial_margin: protocol::optional_decimal(&summary, "initial_margin")
                    .map_err(|error| failed(error, None))?,
                maintenance_margin: protocol::optional_decimal(&summary, "maintenance_margin")
                    .map_err(|error| failed(error, None))?,
                margin_ratio: None,
            };
            Ok(account_snapshot_reply(v1::AccountSnapshot {
                account_scope: Some(scope.clone()),
                observed_at: Some(super::response::observed(now_ms(None)?)),
                permissions: Some(v1::AccountPermissions::default()),
                totals: Some(totals),
                balances: balances.balances,
                positions: positions.positions,
                refused_rows: refused,
                ..Default::default()
            }))
        }
        ExecutionCall::GetBalances(request) => Ok(balances_reply(balance_batch(
            &summaries(client, caller, account).await?,
            scope(request.account_scope.as_ref())?,
            &request.assets,
        )?)),
        ExecutionCall::GetPositions(request) => Ok(positions_reply(
            positions(
                client,
                caller,
                account,
                scope(request.account_scope.as_ref())?,
                request.instrument.as_ref(),
                &uid,
            )
            .await?,
        )),
        ExecutionCall::GetFills(request) => {
            let (mut batch, history) =
                fills(client, caller, account, request, &uid, namespaces).await?;
            let ids = batch
                .fills
                .iter()
                .map(|fill| fill.exchange_order_id.clone())
                .collect::<Vec<_>>();
            let names = recorded
                .client_order_ids(
                    scope(request.account_scope.as_ref())?,
                    request
                        .instrument
                        .as_ref()
                        .ok_or_else(|| unavailable("fill instrument missing"))?,
                    &ids,
                )
                .await
                .map_err(|problem| {
                    DispatchFailure::operation(retryable_failure_with_command(problem))
                })?;
            for fill in &mut batch.fills {
                if fill.client_order_id.is_empty() {
                    if let Some(label) = names.get(&fill.exchange_order_id) {
                        fill.client_order_id.clone_from(label);
                        fill.namespace =
                            Some(namespaces.owner(v1::ExiVenue::Coinbase as i32, label));
                    }
                }
            }
            *fill_history = Some(history);
            Ok(fills_reply(batch))
        }
        ExecutionCall::GetFundingIncome(request) => Ok(ExecutionReply::GetFundingIncome(
            v1::GetFundingIncomeResult {
                outcome: Some(v1::get_funding_income_result::Outcome::Batch(
                    funding(client, caller, account, request, &uid).await?,
                )),
            },
        )),
        ExecutionCall::GetFeeRates(request) => {
            let instrument = instrument(request.instrument.as_ref())?;
            let mut plan = GlobalPlan::new("private/get_account_summary");
            plan.parameter(
                "currency",
                instrument
                    .settlement
                    .as_deref()
                    .ok_or_else(|| unavailable("settlement currency missing"))?,
            )
            .map_err(|error| failed(error, None))?;
            plan.parameter("extended", true)
                .map_err(|error| failed(error, None))?;
            let result = response::result(&client.global(caller, account, &plan, None).await?)
                .map_err(|error| failed(error, None))?;
            client
                .bind_global_uid(&result)
                .await
                .map_err(|error| failed(error, None))?;
            let fees: RawObject =
                protocol::read(&result, "fees").map_err(|error| failed(error, None))?;
            let index = instrument
                .price_index
                .as_deref()
                .ok_or_else(|| unavailable("native fee index missing"))?;
            let fees: RawObject = fees
                .get(index)
                .ok_or_else(|| {
                    unavailable("native fee schedule does not name this instrument index")
                })
                .and_then(|raw| {
                    protocol::decode(raw.get().as_bytes()).map_err(|error| failed(error, None))
                })?;
            let fees: RawObject =
                protocol::read(&fees, "perpetual").map_err(|error| failed(error, None))?;
            let fees: RawObject =
                protocol::read(&fees, "default").map_err(|error| failed(error, None))?;
            if protocol::read::<String>(&fees, "type").map_err(|error| failed(error, None))?
                != "fixed"
            {
                return Err(unavailable(
                    "relative fee bases are outside the selected linear perpetual scope",
                ));
            }
            let maker =
                protocol::scaled_decimal(&fees, "maker", 4).map_err(|error| failed(error, None))?;
            let taker =
                protocol::scaled_decimal(&fees, "taker", 4).map_err(|error| failed(error, None))?;
            let (maker, maker_rebate) = fee_and_rebate(maker)?;
            let (taker, taker_rebate) = fee_and_rebate(taker)?;
            Ok(ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
                outcome: Some(v1::get_fee_rates_result::Outcome::Snapshot(Box::new(
                    v1::FeeRateSnapshot {
                        account_scope: request.account_scope.clone(),
                        instrument: request.instrument.clone(),
                        maker_fee_bps: Some(maker),
                        taker_fee_bps: Some(taker),
                        maker_rebate_bps: maker_rebate,
                        taker_rebate_bps: taker_rebate,
                        observed_at: Some(super::response::observed(now_ms(None)?)),
                    },
                ))),
            }))
        }
        _ => Err(DispatchFailure::operation(unsupported_failure(
            call.operation(),
            "operation is not exposed by the selected global account scope",
        ))),
    }
}

fn margin_model_name(model: i32) -> Result<&'static str, ProtocolError> {
    match v1::DerivativesMarginModel::try_from(model) {
        Ok(v1::DerivativesMarginModel::CrossStandard) => Ok("cross_sm"),
        Ok(v1::DerivativesMarginModel::CrossPortfolio) => Ok("cross_pm"),
        Ok(v1::DerivativesMarginModel::SegregatedStandard) => Ok("segregated_sm"),
        Ok(v1::DerivativesMarginModel::SegregatedPortfolio) => Ok("segregated_pm"),
        _ => Err(ProtocolError::Malformed("margin model")),
    }
}

async fn account_summary(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
) -> Result<RawObject, DispatchFailure> {
    let mut plan = GlobalPlan::new("private/get_account_summary");
    plan.parameter("currency", "USDC")
        .map_err(|error| failed(error, None))?;
    plan.parameter("extended", true)
        .map_err(|error| failed(error, None))?;
    let summary = response::result(&client.global(caller, account, &plan, None).await?)
        .map_err(|error| failed(error, None))?;
    client
        .bind_global_uid(&summary)
        .await
        .map_err(|error| failed(error, None))?;
    Ok(summary)
}

impl crate::venue::administration_seam::VenueAccountConfiguration for super::execution::Execution {
    fn read_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::GetAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::GetAccountConfigurationResult> {
        Box::pin(async move {
            use v1::get_account_configuration_result::Outcome;

            let read = async {
                let scope = request.account_scope.as_ref().expect("validated scope");
                if scope.wallet != v1::WalletKind::Futures as i32 {
                    return Err(DispatchFailure::operation(unsupported_failure(
                        v1::ExecutionOperation::DerivativesConfiguration,
                        "Coinbase neutral account configuration serves the futures wallet",
                    )));
                }
                let summary = account_summary(
                    &self.client,
                    CallScope::new(caller, None),
                    scope.account.as_ref().expect("validated account"),
                )
                .await?;
                // The account summary states margin_model, but no position mode.
                // https://docs.cdp.coinbase.com/api-reference/account-management/private-get_account_summary
                let model: Option<String> = protocol::optional(&summary, "margin_model")
                    .map_err(|error| failed(error, None))?;
                Ok(v1::AccountConfiguration {
                    account_scope: request.account_scope.clone(),
                    instrument: request.instrument.clone(),
                    // Both account-level models use cross collateral. A segregated
                    // value alone does not establish an isolated position setting.
                    // https://help.coinbase.com/en/coinbase/derivatives/global-derivatives-margin-types
                    margin_mode: matches!(model.as_deref(), Some("cross_sm" | "cross_pm"))
                        .then_some(v1::MarginMode::Cross as i32),
                    margin_mode_is_account_wide: model.as_ref().map(|_| true),
                    native_margin_mode: model,
                    observed_at: Some(super::response::observed(now_ms(None)?)),
                    source: "private/get_account_summary (currency=USDC, extended=true); position mode is not offered by this read".to_owned(),
                    ..Default::default()
                })
            }.await;
            v1::GetAccountConfigurationResult {
                outcome: Some(match read {
                    Ok(configuration) => Outcome::Configuration(configuration),
                    Err(error) => Outcome::Failure(read_failure(error)),
                }),
            }
        })
    }

    fn apply_account_configuration<'a>(
        &'a self,
        _caller: &'a str,
        _request: &'a v1::ApplyAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::ApplyAccountConfigurationResult> {
        Box::pin(async {
            v1::ApplyAccountConfigurationResult {
                outcome: Some(v1::apply_account_configuration_result::Outcome::Failure(
                    unsupported_failure(
                        v1::ExecutionOperation::DerivativesConfiguration,
                        "Coinbase neutral account configuration is read-only",
                    ),
                )),
            }
        })
    }
}

async fn configuration(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    scope: &v1::ExecutionAccountScope,
    identity: Option<&v1::InstrumentIdentity>,
) -> Result<v1::DerivativesConfigurationResult, DispatchFailure> {
    let summary = account_summary(client, caller, account).await?;
    let model: Option<String> =
        protocol::optional(&summary, "margin_model").map_err(|error| failed(error, None))?;
    let margin_model = model
        .as_deref()
        .map(|model| match model {
            "cross_sm" => Ok(v1::DerivativesMarginModel::CrossStandard as i32),
            "cross_pm" => Ok(v1::DerivativesMarginModel::CrossPortfolio as i32),
            "segregated_sm" => Ok(v1::DerivativesMarginModel::SegregatedStandard as i32),
            "segregated_pm" => Ok(v1::DerivativesMarginModel::SegregatedPortfolio as i32),
            _ => Err(failed(
                ProtocolError::Malformed("native margin model"),
                None,
            )),
        })
        .transpose()?;
    let (custom_leverage, maximum_leverage) = if let Some(identity) = identity {
        let instrument = instrument(Some(identity))?;
        let mut plan = GlobalPlan::new("private/get_leverage");
        plan.parameter("instrument_name", &instrument.native)
            .map_err(|error| failed(error, None))?;
        let result = response::result(&client.global(caller, account, &plan, None).await?)
            .map_err(|error| failed(error, None))?;
        if protocol::read::<String>(&result, "instrument_name")
            .map_err(|error| failed(error, None))?
            != instrument.native
        {
            return Err(unavailable("leverage read names another instrument"));
        }
        (
            protocol::optional_decimal(&result, "leverage").map_err(|error| failed(error, None))?,
            Some(protocol::decimal(&result, "max_leverage").map_err(|error| failed(error, None))?),
        )
    } else {
        (None, None)
    };
    Ok(v1::DerivativesConfigurationResult {
        outcome: Some(
            v1::derivatives_configuration_result::Outcome::Configuration(Box::new(
                v1::DerivativesConfiguration {
                    account_scope: Some(scope.clone()),
                    instrument: identity.cloned(),
                    margin_model,
                    custom_leverage,
                    maximum_leverage,
                    observed_at: Some(super::response::observed(now_ms(None)?)),
                },
            )),
        ),
    })
}

pub fn fee_and_rebate(
    value: v1::ExactDecimal,
) -> Result<(v1::ExactDecimal, Option<v1::ExactDecimal>), DispatchFailure> {
    let zero = crate::venue::parse_venue_decimal(b"0")
        .map_err(|error| decode_error(None, Some(&error)))?;
    if crate::venue::compare_venue_decimals(&value, &zero)
        .map_err(|error| decode_error(None, Some(&error)))?
        == std::cmp::Ordering::Less
    {
        Ok((
            zero,
            Some(
                crate::venue::negate_venue_decimal(&value)
                    .map_err(|error| decode_error(None, Some(&error)))?,
            ),
        ))
    } else {
        Ok((value, None))
    }
}

pub async fn order(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    selector: &v1::OrderSelector,
    uid: &str,
    namespaces: &Namespaces,
) -> Result<v1::OrderRecord, DispatchFailure> {
    let Some(v1::order_selector::OrderId::ExchangeOrderId(id)) = &selector.order_id else {
        return Err(DispatchFailure::operation(unsupported_failure(
            v1::ExecutionOperation::QueryOrder,
            "global labels are nonunique; query an exchange order ID",
        )));
    };
    let scope = scope(selector.account_scope.as_ref())?;
    let instrument = instrument(selector.instrument.as_ref())?;
    let mut plan = GlobalPlan::new("private/get_order_state");
    plan.parameter("order_id", id)
        .map_err(|error| failed(error, None))?;
    let row = match client.global(caller, account, &plan, None).await {
        Ok(body) => response::result(&body).map_err(|error| failed(error, None))?,
        Err(DispatchFailure::Operation(failure))
            if matches!(
                failure.failure,
                Some(v1::operation_failure::Failure::NotFound(_))
            ) =>
        {
            let mut found = None;
            for historical in [false, true] {
                let rows = page_history(
                    super::declaration::DECLARATION.history_paging,
                    caller,
                    None::<String>,
                    Vec::<RawObject>::new(),
                    |cursor, mut rows| {
                        let native = &instrument.native;
                        async move {
                            let mut plan =
                                GlobalPlan::new("private/get_order_history_by_instrument");
                            plan.parameter("instrument_name", native)
                                .map_err(|error| failed(error, None))?;
                            for (key, value) in [
                                ("include_old", true),
                                ("include_unfilled", true),
                                ("with_continuation", true),
                                ("historical", historical),
                            ] {
                                plan.parameter(key, value)
                                    .map_err(|error| failed(error, None))?;
                            }
                            plan.parameter("count", 1_000)
                                .map_err(|error| failed(error, None))?;
                            if let Some(cursor) = cursor {
                                plan.parameter("continuation", cursor)
                                    .map_err(|error| failed(error, None))?;
                            }
                            let result = response::result(
                                &client.global(caller, account, &plan, None).await?,
                            )
                            .map_err(|error| failed(error, None))?;
                            rows.extend(
                                protocol::read::<Vec<RawObject>>(&result, "orders")
                                    .map_err(|error| failed(error, None))?,
                            );
                            let next = protocol::optional::<String>(&result, "continuation")
                                .map_err(|error| failed(error, None))?
                                .filter(|cursor| !cursor.is_empty());
                            Ok(HistoryPage {
                                state: rows,
                                next: next.map(Some),
                            })
                        }
                    },
                )
                .await?;
                for row in rows {
                    if protocol::read::<String>(&row, "order_id")
                        .map_err(|error| failed(error, None))?
                        == *id
                    {
                        found = Some(row);
                        break;
                    }
                }
                if found.is_some() {
                    break;
                }
            }
            found.ok_or_else(|| unavailable("no matching order in recent or indexed history; a no-match history scan does not prove native absence"))?
        }
        Err(error) => return Err(error),
    };
    let record = response::order(&row, scope, uid, now_ms(None)?, namespaces)
        .map_err(|error| failed(error, None))?;
    if record
        .order
        .as_ref()
        .and_then(|order| order.exchange_order_id.as_deref())
        != Some(id)
        || record
            .order
            .as_ref()
            .and_then(|order| order.instrument.as_ref())
            != selector.instrument.as_ref()
    {
        return Err(unavailable("global order read returned another identity"));
    }
    Ok(record)
}

async fn open_orders(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetOpenOrdersRequest,
    uid: &str,
    namespaces: &Namespaces,
) -> Result<v1::OrderRecordBatch, DispatchFailure> {
    let scope = scope(request.account_scope.as_ref())?;
    let mut plan = if let Some(identity) = request.instrument.as_ref() {
        let instrument = instrument(Some(identity))?;
        let mut plan = GlobalPlan::new("private/get_open_orders_by_instrument");
        plan.parameter("instrument_name", &instrument.native)
            .map_err(|error| failed(error, None))?;
        plan
    } else {
        let mut plan = GlobalPlan::new("private/get_open_orders_by_currency");
        plan.parameter("currency", "USDC")
            .map_err(|error| failed(error, None))?;
        plan.parameter("kind", "future")
            .map_err(|error| failed(error, None))?;
        plan
    };
    plan.work_class = crate::RestWorkClass::Reconciliation;
    let body = client.global(caller, account, &plan, None).await?;
    let envelope: RawObject = protocol::decode(&body).map_err(|error| failed(error, None))?;
    let rows: Vec<RawObject> =
        protocol::read(&envelope, "result").map_err(|error| failed(error, None))?;
    let observed = now_ms(None)?;
    let mut batch = v1::OrderRecordBatch {
        observed_at: Some(super::response::observed(observed)),
        ..Default::default()
    };
    for row in rows {
        match response::order(&row, scope, uid, observed, namespaces) {
            Ok(order)
                if request.instrument.as_ref().is_none_or(|identity| {
                    order
                        .order
                        .as_ref()
                        .and_then(|order| order.instrument.as_ref())
                        == Some(identity)
                }) =>
            {
                batch.orders.push(order)
            }
            Ok(_) => {
                return Err(unavailable(
                    "global open-order filter returned another instrument",
                ))
            }
            Err(error) => batch
                .refused_rows
                .push(row_refusal_for("global order".to_owned(), &error)),
        }
    }
    Ok(batch)
}

async fn cancel(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::CancelOrderRequest,
    mutation: Option<MutationDispatch>,
    uid: &str,
    namespaces: &Namespaces,
) -> Result<v1::CancelOrderResult, DispatchFailure> {
    let selector = request
        .order
        .as_ref()
        .ok_or_else(|| unavailable("cancel selector missing"))?;
    let original = order(client, caller, account, selector, uid, namespaces).await?;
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
    let id = original
        .order
        .as_ref()
        .and_then(|reference| reference.exchange_order_id.as_deref())
        .ok_or_else(|| unavailable("cancel native ID missing"))?;
    let mut plan = GlobalPlan::new("private/cancel");
    plan.work_class = crate::RestWorkClass::CancelRiskReduction;
    plan.parameter("order_id", id)
        .map_err(|error| failed(error, None))?;
    let row = response::result(&client.global(caller, account, &plan, mutation).await?)
        .map_err(|error| failed(error, mutation))?;
    let canceled = response::order(
        &row,
        scope(selector.account_scope.as_ref())?,
        uid,
        now_ms(None)?,
        namespaces,
    )
    .map_err(|error| failed(error, mutation))?;
    if canceled
        .order
        .as_ref()
        .and_then(|order| order.exchange_order_id.as_deref())
        != Some(id)
        || canceled.state != v1::OrderState::Terminal as i32
    {
        return Err(failed(
            ProtocolError::Malformed("native cancel did not return the selected terminal order"),
            mutation,
        ));
    }
    Ok(v1::CancelOrderResult {
        outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
            v1::CancelOrderSuccess {
                order: Some(canceled),
            },
        ))),
        ..Default::default()
    })
}

fn balance_batch(
    result: &RawObject,
    scope: &v1::ExecutionAccountScope,
    assets: &[String],
) -> Result<v1::BalanceBatch, DispatchFailure> {
    let rows: Vec<RawObject> =
        protocol::read(result, "summaries").map_err(|error| failed(error, None))?;
    let mut batch = v1::BalanceBatch {
        account_scope: Some(scope.clone()),
        observed_at: Some(super::response::observed(now_ms(None)?)),
        ..Default::default()
    };
    for row in rows {
        match response::balance(&row) {
            Ok(balance) if assets.is_empty() || assets.contains(&balance.asset) => {
                batch.balances.push(balance)
            }
            Ok(_) => {}
            Err(error) => batch
                .refused_rows
                .push(row_refusal_for("global balance".to_owned(), &error)),
        }
    }
    Ok(batch)
}

async fn positions(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    scope: &v1::ExecutionAccountScope,
    identity: Option<&v1::InstrumentIdentity>,
    uid: &str,
) -> Result<v1::PositionBatch, DispatchFailure> {
    let mut plan = GlobalPlan::new("private/get_positions");
    plan.parameter("currency", "USDC")
        .map_err(|error| failed(error, None))?;
    plan.parameter("kind", "future")
        .map_err(|error| failed(error, None))?;
    let envelope: RawObject = protocol::decode(&client.global(caller, account, &plan, None).await?)
        .map_err(|error| failed(error, None))?;
    let rows: Vec<RawObject> =
        protocol::read(&envelope, "result").map_err(|error| failed(error, None))?;
    let observed = now_ms(None)?;
    let mut batch = v1::PositionBatch {
        account_scope: Some(scope.clone()),
        observed_at: Some(super::response::observed(observed)),
        ..Default::default()
    };
    for row in rows {
        match response::position(&row, uid, observed) {
            Ok(position)
                if identity
                    .is_none_or(|identity| position.instrument.as_ref() == Some(identity)) =>
            {
                batch.positions.push(position)
            }
            Ok(_) => {}
            Err(error) => batch
                .refused_rows
                .push(row_refusal_for("global position".to_owned(), &error)),
        }
    }
    Ok(batch)
}

async fn fills(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetFillsRequest,
    uid: &str,
    namespaces: &Namespaces,
) -> Result<(v1::FillBatch, AuthenticatedFillHistory), DispatchFailure> {
    let scope = scope(request.account_scope.as_ref())?;
    let instrument = instrument(request.instrument.as_ref())?;
    if request.client_order_id.is_some() && request.exchange_order_id.is_none() {
        return Err(unavailable(
            "nonunique global labels cannot authoritatively filter fill history",
        ));
    }
    let mut batch = v1::FillBatch {
        account_scope: Some(scope.clone()),
        ..Default::default()
    };
    let mut pages = 0_u32;
    let mut seen = BTreeMap::<String, v1::FillRecord>::new();
    for historical in [true, false] {
        let (rows, read_pages) = page_history(
            super::declaration::DECLARATION.history_paging,
            caller,
            None::<u64>,
            (Vec::<RawObject>::new(), 0_u32),
            |sequence, (mut rows, read_pages)| {
                let native = &instrument.native;
                async move {
                    let mut plan = GlobalPlan::new("private/get_user_trades_by_instrument");
                    plan.parameter("instrument_name", native)
                        .map_err(|error| failed(error, None))?;
                    plan.parameter("sorting", "asc")
                        .map_err(|error| failed(error, None))?;
                    plan.parameter("historical", historical)
                        .map_err(|error| failed(error, None))?;
                    plan.parameter("count", request.limit.min(1_000))
                        .map_err(|error| failed(error, None))?;
                    if let Some(start) = request.start_time.as_ref() {
                        plan.parameter("start_timestamp", millis(start)?)
                            .map_err(|error| failed(error, None))?;
                    }
                    if let Some(end) = request.end_time_exclusive.as_ref() {
                        plan.parameter("end_timestamp", millis(end)?)
                            .map_err(|error| failed(error, None))?;
                    }
                    if let Some(sequence) = sequence {
                        plan.parameter("start_seq", sequence)
                            .map_err(|error| failed(error, None))?;
                    }
                    let result =
                        response::result(&client.global(caller, account, &plan, None).await?)
                            .map_err(|error| failed(error, None))?;
                    let page: Vec<RawObject> =
                        protocol::read(&result, "trades").map_err(|error| failed(error, None))?;
                    let more: bool =
                        protocol::read(&result, "has_more").map_err(|error| failed(error, None))?;
                    let next = if more {
                        Some(
                            page.last()
                                .ok_or_else(|| {
                                    unavailable("trade continuation names an empty page")
                                })
                                .and_then(|row| {
                                    protocol::read::<u64>(row, "trade_seq")
                                        .map_err(|error| failed(error, None))
                                })?
                                .checked_add(1)
                                .ok_or_else(|| unavailable("trade sequence overflow"))?,
                        )
                    } else {
                        None
                    };
                    rows.extend(page);
                    Ok(HistoryPage {
                        state: (
                            rows,
                            read_pages
                                .checked_add(read_pages)
                                .ok_or_else(|| unavailable("fill page count overflow"))?,
                        ),
                        next: next.map(Some),
                    })
                }
            },
        )
        .await?;
        pages = pages
            .checked_add(read_pages)
            .ok_or_else(|| unavailable("fill page count overflow"))?;
        for row in rows {
            match response::fill(&row, uid, namespaces) {
                Ok(fill) => {
                    if fill.instrument.as_ref() != request.instrument.as_ref() {
                        return Err(unavailable(
                            "global fill filter returned another instrument",
                        ));
                    }
                    if request
                        .exchange_order_id
                        .as_ref()
                        .is_some_and(|id| *id != fill.exchange_order_id)
                    {
                        continue;
                    }
                    let clock = fill
                        .transact_time
                        .as_ref()
                        .ok_or_else(|| unavailable("fill time missing"))?;
                    if request.start_time.as_ref().is_some_and(|start| {
                        crate::clock::timestamp_scalar(clock)
                            < crate::clock::timestamp_scalar(start)
                    }) || request.end_time_exclusive.as_ref().is_some_and(|end| {
                        crate::clock::timestamp_scalar(clock) >= crate::clock::timestamp_scalar(end)
                    }) {
                        continue;
                    }
                    if let Some(prior) = seen.insert(fill.trade_id.clone(), fill.clone()) {
                        if prior != fill {
                            return Err(unavailable(
                                "global fill changed across recent/indexed source reads",
                            ));
                        }
                    }
                }
                Err(error) => batch
                    .refused_rows
                    .push(row_refusal_for("global fill".to_owned(), &error)),
            }
        }
    }
    batch.fills = seen.into_values().collect();
    let exhaustion = if batch.refused_rows.is_empty() {
        AuthenticatedHistoryExhaustion::Exhausted
    } else {
        AuthenticatedHistoryExhaustion::Unprovable {
            reason: AuthenticatedHistoryUnprovableReason::InvalidPageContract,
        }
    };
    Ok((
        batch,
        AuthenticatedFillHistory {
            source_identity: "global recent and indexed user trades by instrument".to_owned(),
            page_count: pages,
            exhaustion,
        },
    ))
}

async fn funding(
    client: &Client,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetFundingIncomeRequest,
    uid: &str,
) -> Result<v1::FundingIncomeBatch, DispatchFailure> {
    let scope = scope(request.account_scope.as_ref())?;
    let instrument = instrument(request.instrument.as_ref())?;
    let start = request
        .start_time
        .as_ref()
        .ok_or_else(|| unavailable("funding start time missing"))?;
    let end = request
        .end_time_inclusive
        .as_ref()
        .ok_or_else(|| unavailable("funding end time missing"))?;
    let rows = page_history(
        super::declaration::DECLARATION.history_paging,
        caller,
        None::<String>,
        Vec::<RawObject>::new(),
        |cursor, mut rows| {
            let currency = &instrument.settlement;
            async move {
                let mut plan = GlobalPlan::new("private/get_transaction_log");
                plan.parameter(
                    "currency",
                    currency
                        .as_deref()
                        .ok_or_else(|| unavailable("funding settlement currency missing"))?,
                )
                .map_err(|error| failed(error, None))?;
                plan.parameter("start_timestamp", millis(start)?)
                    .map_err(|error| failed(error, None))?;
                plan.parameter("end_timestamp", millis(end)?)
                    .map_err(|error| failed(error, None))?;
                plan.parameter("count", 250)
                    .map_err(|error| failed(error, None))?;
                if let Some(cursor) = cursor {
                    plan.parameter("continuation", cursor)
                        .map_err(|error| failed(error, None))?;
                }
                let result = response::result(&client.global(caller, account, &plan, None).await?)
                    .map_err(|error| failed(error, None))?;
                rows.extend(
                    protocol::read::<Vec<RawObject>>(&result, "logs")
                        .map_err(|error| failed(error, None))?,
                );
                let next = protocol::optional::<String>(&result, "continuation")
                    .map_err(|error| failed(error, None))?
                    .filter(|cursor| !cursor.is_empty());
                Ok(HistoryPage {
                    state: rows,
                    next: next.map(Some),
                })
            }
        },
    )
    .await?;
    let mut batch = v1::FundingIncomeBatch {
        account_scope: Some(scope.clone()),
        ..Default::default()
    };
    let mut seen = BTreeMap::<String, v1::FundingIncomeRecord>::new();
    for row in rows {
        if protocol::optional::<String>(&row, "instrument_name")
            .map_err(|error| failed(error, None))?
            .as_deref()
            != Some(&instrument.native)
        {
            continue;
        }
        match response::funding(&row, uid) {
            Ok(Some(record)) => {
                let time = record
                    .transact_time
                    .as_ref()
                    .ok_or_else(|| unavailable("funding time missing"))?;
                if crate::clock::timestamp_scalar(time) >= crate::clock::timestamp_scalar(start)
                    && crate::clock::timestamp_scalar(time) <= crate::clock::timestamp_scalar(end)
                {
                    if let Some(prior) = seen.insert(record.transaction_id.clone(), record.clone())
                    {
                        if prior != record {
                            return Err(unavailable("funding entry changed across source pages"));
                        }
                    }
                }
            }
            Ok(None) => {}
            Err(error) => batch
                .refused_rows
                .push(row_refusal_for("global funding".to_owned(), &error)),
        }
    }
    batch.records = seen.into_values().collect();
    Ok(batch)
}
