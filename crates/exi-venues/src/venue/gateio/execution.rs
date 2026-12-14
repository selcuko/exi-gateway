use super::protocol::{self as p, Error};
use super::response as r;
use super::rest::{Client, Plan};
use crate::namespaces::Namespaces;
use crate::venue::dispatch::{self, AuthenticatedFillHistory, AuthenticatedHistoryExhaustion};
use crate::venue::execution_seam::{
    ExecutionBuildError, ExecutionConstraintValues, KeyStatement, ProjectionWallets,
    RecordedOrderIdentities, ResyncInstruments, VenueExecution, VenueFuture,
};
use crate::venue::language::{
    unsupported_failure, CallScope, DispatchFailure, ExecutionCall, ExecutionReply,
    MutationDispatch,
};
use crate::venue::paging::{page_history, HistoryPage};
use crate::venue::RawObject;
use crate::{RestAuthority, VenueConfig};
use exi_contract::v1;
use reqwest::Method;
use serde_json::json;

pub struct Execution {
    pub client: Client,
    pub namespaces: Namespaces,
}
pub fn execution(
    config: &VenueConfig,
    http: reqwest::Client,
    authority: RestAuthority,
    namespaces: Namespaces,
) -> Result<Box<dyn VenueExecution>, ExecutionBuildError> {
    Ok(Box::new(Execution {
        client: client(config, http, authority)?,
        namespaces,
    }))
}
pub fn client(
    config: &VenueConfig,
    http: reqwest::Client,
    authority: RestAuthority,
) -> Result<Client, ExecutionBuildError> {
    Ok(Client {
        http,
        authority,
        endpoints: config.endpoints(),
        credentials: config
            .credentials
            .clone()
            .ok_or(ExecutionBuildError::ClientConstruction)?,
    })
}
pub fn failed(
    operation: v1::ExecutionOperation,
) -> impl Fn(Error, Option<MutationDispatch>) -> DispatchFailure {
    move |error, mutation| match error {
        Error::Unavailable(detail) => {
            DispatchFailure::operation(unsupported_failure(operation, detail))
        }
        Error::Native { code, message } => dispatch::classify_venue_failure(
            format!("Gate {code}: {message}"),
            dispatch::VenueFailureKind::TerminalUpstream,
            None,
            false,
            mutation,
        ),
        error => dispatch::decode_error(mutation, Some(&error)),
    }
}

fn market(wallet: i32) -> v1::MarketType {
    if wallet == v1::WalletKind::Spot as i32 {
        v1::MarketType::Spot
    } else {
        v1::MarketType::Futures
    }
}
fn account_path(wallet: i32, suffix: &str) -> String {
    if wallet == v1::WalletKind::Spot as i32 {
        format!("/api/v4/spot/{suffix}")
    } else {
        format!("/api/v4/futures/usdt/{suffix}")
    }
}

pub fn order_body(request: &v1::PlaceOrderRequest) -> Result<serde_json::Value, Error> {
    let native =
        p::private_instrument(request.instrument.as_ref().expect("typed order instrument"))?;
    if request.margin_side_effect != v1::MarginSideEffect::None as i32 {
        return Err(Error::Unavailable(
            "Gate margin loan lanes are not admitted",
        ));
    }
    client_text(&request.client_order_id)?;
    let size = request
        .size
        .as_ref()
        .expect("typed size")
        .size
        .as_ref()
        .expect("typed size kind");
    let is_market = request.order_type == v1::OrderType::Market as i32;
    let price = if is_market {
        "0".to_owned()
    } else {
        r::format(request.price.as_ref().ok_or(Error::Field("limit price"))?)?
    };
    let tif = r::tif(request.execution_constraint, is_market)?;
    if !matches!(
        v1::OrderType::try_from(request.order_type),
        Ok(v1::OrderType::Limit | v1::OrderType::Market)
    ) {
        return Err(Error::Unavailable("Gate order type is not admitted"));
    }
    let side = if request.side == v1::OrderSide::Buy as i32 {
        "buy"
    } else {
        "sell"
    };
    if native.market == v1::MarketType::Spot {
        if request.reduce_only
            || request.position_side != v1::PositionSide::OneWay as i32
            || request.margin_mode != v1::MarginMode::Unspecified as i32
        {
            return Err(Error::Field("spot derivative options"));
        }
        let amount = match size {
            v1::order_size::Size::QuoteQuantity(v) if is_market && side == "buy" => r::format(v)?,
            v1::order_size::Size::BaseQuantity(v) if !(is_market && side == "buy") => r::format(v)?,
            _ => {
                return Err(Error::Unavailable(
                    "Gate spot market buys require quote size; other orders require base size",
                ))
            }
        };
        Ok(
            json!({"currency_pair":native.native_symbol,"account":"spot","text":format!("t-{}",request.client_order_id),"side":side,"type":if is_market {"market"} else {"limit"},"amount":amount,"price":price,"time_in_force":tif}),
        )
    } else {
        if tif == "fok" && is_market {
            return Err(Error::Unavailable(
                "Gate perpetual market orders require IOC",
            ));
        }
        let v1::order_size::Size::BaseQuantity(base) = size else {
            return Err(Error::Unavailable(
                "Gate perpetual orders require base quantity",
            ));
        };
        let mut native_size = native.native_quantity(base)?;
        if side == "sell" {
            native_size = crate::venue::negate_venue_decimal(&native_size)?;
        }
        if request.position_side != v1::PositionSide::OneWay as i32 {
            let is_long = request.position_side == v1::PositionSide::Long as i32;
            if (side == "buy") != (is_long != request.reduce_only) {
                return Err(Error::Unavailable("this signed size and reduce-only flag cannot select the requested Gate hedge leg"));
            }
        }
        Ok(
            json!({"contract":native.native_symbol,"text":format!("t-{}",request.client_order_id),"size":r::format(&native_size)?,"price":price,"tif":tif,"reduce_only":request.reduce_only}),
        )
    }
}

pub fn selector(
    selector: &v1::OrderSelector,
) -> Result<(std::sync::Arc<super::GateInstrument>, String), Error> {
    let native = p::private_instrument(
        selector
            .instrument
            .as_ref()
            .expect("typed selector instrument"),
    )?;
    let id = match selector.order_id.as_ref().expect("typed selector ID") {
        v1::order_selector::OrderId::ExchangeOrderId(id) => {
            if !id.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Error::Field("native order ID"));
            }
            id.clone()
        }
        v1::order_selector::OrderId::ClientOrderId(id) => client_text(id)?,
    };
    Ok((native, id))
}

pub fn edit_body(request: &v1::EditOrderRequest) -> Result<serde_json::Value, Error> {
    let (native, _) = selector(request.order.as_ref().expect("typed selector"))?;
    if native.market == v1::MarketType::Spot {
        Ok(
            json!({"price":r::format(request.price.as_ref().expect("typed edit price"))?,"amount":r::format(request.quantity.as_ref().expect("typed edit quantity"))?}),
        )
    } else {
        // Native amend takes signed total size. Its sign must come from the venue's order, read before dispatch.
        Ok(
            json!({"price":r::format(request.price.as_ref().expect("typed edit price"))?,"size":r::format(&native.native_quantity(request.quantity.as_ref().expect("typed edit quantity"))?)?}),
        )
    }
}

impl VenueExecution for Execution {
    fn validate(&self, call: &ExecutionCall) -> Result<(), v1::Problem> {
        match call {
            ExecutionCall::PlaceOrder(r) => {
                order_body(r).map_err(|e| crate::venue::dispatch::validation_problem(&e))?;
            }
            ExecutionCall::PlaceBatchOrders(r) => super::batch::validate_place(r)?,
            ExecutionCall::CancelBatchOrders(r) => super::batch::validate_cancel(r)?,
            ExecutionCall::EditBatchOrders(r) => super::batch::validate_edit(r)?,
            ExecutionCall::PlaceConditionalOrder(r) => {
                super::conditional::place_plan(r)
                    .map_err(|e| crate::venue::dispatch::validation_problem(&e))?;
            }
            _ => {}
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
        let failed = failed(call.operation());
        Box::pin(async move {
            match call {
                ExecutionCall::PlaceOrder(request) => {
                    let native = p::private_instrument(
                        request.instrument.as_ref().expect("typed instrument"),
                    )
                    .map_err(|e| failed(e, None))?;
                    let plan = Plan::write(
                        native.market,
                        Method::POST,
                        p::path(&native, "orders"),
                        Some(order_body(request).map_err(|e| failed(e, None))?),
                    );
                    let body = self.client.send(caller, account, &plan, mutation).await?;
                    let record = r::order(
                        &p::decode(&body).map_err(|e| failed(e, mutation))?,
                        request.account_scope.as_ref().expect("typed scope"),
                        native.market,
                        &self.namespaces,
                        &mut None,
                    )
                    .map_err(|e| failed(e, mutation))?;
                    Ok(ExecutionReply::PlaceOrder(v1::PlaceOrderResult {
                        outcome: Some(v1::place_order_result::Outcome::Accepted(record.into())),
                        ..Default::default()
                    }))
                }
                ExecutionCall::CancelOrder(request) => {
                    let selector = request.order.as_ref().expect("typed selector");
                    let record = self
                        .order_operation(caller, account, selector, Method::DELETE, None, mutation)
                        .await?;
                    Ok(ExecutionReply::CancelOrder(
                        dispatch::canceled_order_result(record),
                    ))
                }
                ExecutionCall::EditOrder(request) => {
                    let selector = request.order.as_ref().expect("typed selector");
                    let (native, _) = self::selector(selector).map_err(|e| failed(e, None))?;
                    let mut changes = edit_body(request).map_err(|e| failed(e, None))?;
                    if native.market == v1::MarketType::Futures {
                        let old = self
                            .order_operation(caller, account, selector, Method::GET, None, None)
                            .await?;
                        if old.side == Some(v1::OrderSide::Sell as i32) {
                            changes["size"] = json!(format!(
                                "-{}",
                                changes["size"].as_str().expect("native size string")
                            ));
                        }
                    }
                    let record = self
                        .order_operation(
                            caller,
                            account,
                            selector,
                            Method::PATCH,
                            Some(changes),
                            mutation,
                        )
                        .await?;
                    Ok(ExecutionReply::EditOrder(v1::EditOrderResult {
                        outcome: Some(v1::edit_order_result::Outcome::ObservedOrder(record.into())),
                        ..Default::default()
                    }))
                }
                ExecutionCall::GetOrder(request) => Ok(dispatch::order_reply(
                    self.order_operation(
                        caller,
                        account,
                        request.order.as_ref().expect("typed selector"),
                        Method::GET,
                        None,
                        None,
                    )
                    .await?,
                )),
                ExecutionCall::GetOpenOrders(request) => {
                    let scope = request.account_scope.as_ref().expect("typed scope");
                    let mut plan =
                        Plan::get(market(scope.wallet), account_path(scope.wallet, "orders"));
                    plan.query.push(("status".to_owned(), "open".to_owned()));
                    if scope.wallet == v1::WalletKind::Spot as i32 {
                        plan.query.push(("account".to_owned(), "spot".to_owned()));
                    }
                    if let Some(i) = &request.instrument {
                        let native = p::private_instrument(i).map_err(|e| failed(e, None))?;
                        plan.query.push((
                            if native.market == v1::MarketType::Spot {
                                "currency_pair"
                            } else {
                                "contract"
                            }
                            .to_owned(),
                            native.native_symbol.clone(),
                        ));
                    }
                    if scope.wallet == v1::WalletKind::Spot as i32 && request.instrument.is_none() {
                        plan.path = "/api/v4/spot/open_orders".to_owned();
                    }
                    let rows = self.walk(caller, account, &plan, 100).await?;
                    let mut batch = v1::OrderRecordBatch {
                        observed_at: Some(p::observed()),
                        ..Default::default()
                    };
                    for row in rows {
                        let nested = if scope.wallet == v1::WalletKind::Spot as i32
                            && request.instrument.is_none()
                        {
                            p::read::<Vec<RawObject>>(&row, "orders")
                                .map_err(|e| failed(e, None))?
                        } else {
                            vec![row]
                        };
                        for row in nested {
                            let mut refused = None;
                            match r::order(
                                &row,
                                scope,
                                market(scope.wallet),
                                &self.namespaces,
                                &mut refused,
                            ) {
                                Ok(order) => batch.orders.push(order),
                                Err(e) => batch.refused_rows.push(dispatch::naming_instrument(
                                    dispatch::row_refusal_for(
                                        row.get("id")
                                            .map(|v| v.get().to_owned())
                                            .unwrap_or_default(),
                                        &e,
                                    ),
                                    refused.as_ref(),
                                )),
                            }
                        }
                    }
                    Ok(dispatch::open_orders_reply(batch))
                }
                ExecutionCall::CancelAllOrders(request) => {
                    let scope = request.account_scope.as_ref().expect("typed scope");
                    let mut plan = Plan::write(
                        market(scope.wallet),
                        Method::DELETE,
                        account_path(scope.wallet, "orders"),
                        None,
                    );
                    if let Some(i) = &request.instrument {
                        let native = p::private_instrument(i).map_err(|e| failed(e, None))?;
                        plan.query.push((
                            if native.market == v1::MarketType::Spot {
                                "currency_pair"
                            } else {
                                "contract"
                            }
                            .to_owned(),
                            native.native_symbol.clone(),
                        ));
                    }
                    let body = self.client.send(caller, account, &plan, mutation).await?;
                    let rows: Vec<RawObject> = p::decode(&body).map_err(|e| failed(e, mutation))?;
                    let orders = rows
                        .iter()
                        .map(|row| {
                            r::order(
                                row,
                                scope,
                                market(scope.wallet),
                                &self.namespaces,
                                &mut None,
                            )
                        })
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| failed(e, mutation))?;
                    Ok(dispatch::cancel_all_reply(
                        orders
                            .into_iter()
                            .map(dispatch::canceled_order_result)
                            .collect(),
                        p::observed().epoch_value,
                    ))
                }
                ExecutionCall::GetBalances(request) => {
                    let mut batch = self
                        .balance_read(
                            caller,
                            account,
                            request.account_scope.as_ref().expect("typed scope"),
                        )
                        .await?;
                    if !request.assets.is_empty() {
                        batch.balances.retain(|r| request.assets.contains(&r.asset));
                    }
                    Ok(dispatch::balances_reply(batch))
                }
                ExecutionCall::GetPositions(request) => Ok(dispatch::positions_reply(
                    self.position_read(
                        caller,
                        account,
                        request.account_scope.as_ref().expect("typed scope"),
                        request.instrument.as_ref(),
                    )
                    .await?,
                )),
                ExecutionCall::GetAccountSnapshot(request) => {
                    let scope = request.account_scope.as_ref().expect("typed scope");
                    let mut balances = self.balance_read(caller, account, scope).await?;
                    let positions = if scope.wallet == v1::WalletKind::Futures as i32 {
                        let positions = self.position_read(caller, account, scope, None).await?;
                        balances.refused_rows.extend(positions.refused_rows);
                        positions.positions
                    } else {
                        vec![]
                    };
                    Ok(dispatch::account_snapshot_reply(v1::AccountSnapshot {
                        account_scope: Some(scope.clone()),
                        observed_at: Some(p::observed()),
                        permissions: Some(v1::AccountPermissions::default()),
                        balances: balances.balances,
                        positions,
                        refused_rows: balances.refused_rows,
                        ..Default::default()
                    }))
                }
                ExecutionCall::GetFills(request) => {
                    let native = p::private_instrument(
                        request.instrument.as_ref().expect("typed instrument"),
                    )
                    .map_err(|e| failed(e, None))?;
                    let mut plan = Plan::get(native.market, p::path(&native, "my_trades"));
                    plan.query.push((
                        if native.market == v1::MarketType::Spot {
                            "currency_pair"
                        } else {
                            "contract"
                        }
                        .to_owned(),
                        native.native_symbol.clone(),
                    ));
                    if native.market == v1::MarketType::Spot {
                        plan.query.push(("account".to_owned(), "spot".to_owned()));
                    }
                    if let Some(time) = &request.start_time {
                        plan.query.push((
                            "from".to_owned(),
                            p::nanos(time).div_euclid(1_000_000_000).to_string(),
                        ));
                    }
                    if let Some(time) = &request.end_time_exclusive {
                        plan.query.push((
                            "to".to_owned(),
                            (p::nanos(time) - 1).div_euclid(1_000_000_000).to_string(),
                        ));
                    }
                    let id_field = if native.market == v1::MarketType::Futures && request.start_time.is_some() {
                        plan.path = p::path(&native, "my_trades_timerange");
                        "trade_id"
                    } else {
                        "id"
                    };
                    let rows = self.walk(caller, account, &plan, request.limit).await?;
                    let rows_count = rows.len();
                    let mut batch = v1::FillBatch {
                        account_scope: request.account_scope.clone(),
                        ..Default::default()
                    };
                    let ids = rows
                        .iter()
                        .map(|row| p::text(row, "order_id"))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| failed(e, None))?;
                    let names = recorded_orders
                        .client_order_ids(
                            request.account_scope.as_ref().expect("scope"),
                            request.instrument.as_ref().expect("instrument"),
                            &ids,
                        )
                        .await
                        .map_err(|problem| {
                            DispatchFailure::operation(
                                crate::venue::language::retryable_failure_with_command(problem),
                            )
                        })?;
                    for row in rows {
                        if r::has_fee_components(&row).map_err(|e| failed(e, None))? {
                            let mut refused = None;
                            match r::native_fill(
                                &row,
                                native.market,
                                id_field,
                                &self.namespaces,
                                &mut refused,
                            ) {
                                Ok(entry) => batch.native_entries.push(entry),
                                Err(e) => batch.refused_rows.push(dispatch::naming_instrument(
                                    dispatch::row_refusal_for(
                                        p::text(&row, id_field).unwrap_or_default(),
                                        &e,
                                    ),
                                    refused.as_ref(),
                                )),
                            }
                            continue;
                        }
                        let mut refused = None;
                        match r::fill(&row, native.market, id_field, &self.namespaces, &mut refused) {
                            Ok(mut fill) => {
                                if fill.client_order_id.is_empty() {
                                    if let Some(label) = names.get(&fill.exchange_order_id) {
                                        fill.client_order_id = label.clone();
                                        fill.namespace = Some(
                                            self.namespaces
                                                .owner(v1::ExiVenue::Gateio as i32, label),
                                        );
                                    }
                                }
                                if request
                                    .exchange_order_id
                                    .as_ref()
                                    .is_none_or(|id| id == &fill.exchange_order_id)
                                    && request
                                        .client_order_id
                                        .as_ref()
                                        .is_none_or(|id| id == &fill.client_order_id)
                                    && request.start_time.as_ref().is_none_or(|t| {
                                        p::nanos(fill.transact_time.as_ref().expect("fill time"))
                                            >= p::nanos(t)
                                    })
                                    && request.end_time_exclusive.as_ref().is_none_or(|t| {
                                        p::nanos(fill.transact_time.as_ref().expect("fill time"))
                                            < p::nanos(t)
                                    })
                                {
                                    batch.fills.push(fill);
                                }
                            }
                            Err(e) => batch.refused_rows.push(dispatch::naming_instrument(
                                dispatch::row_refusal_for(
                                    row.get(id_field)
                                        .map(|v| v.get().to_owned())
                                        .unwrap_or_default(),
                                    &e,
                                ),
                                refused.as_ref(),
                            )),
                        }
                    }
                    *fill_history = Some(AuthenticatedFillHistory {
                        exhaustion: AuthenticatedHistoryExhaustion::Exhausted,
                        source_identity: p::path(&native, "my_trades"),
                        page_count: u32::try_from(rows_count / request.limit as usize + 1)
                            .map_err(|_| dispatch::dependency_failure(None))?,
                    });
                    Ok(dispatch::fills_reply(batch))
                }
                ExecutionCall::GetFundingIncome(request) => {
                    self.funding(caller, account, request).await
                }
                ExecutionCall::GetFeeRates(request) => {
                    let native = p::private_instrument(
                        request.instrument.as_ref().expect("typed instrument"),
                    )
                    .map_err(|e| failed(e, None))?;
                    let mut plan = Plan::get(
                        native.market,
                        if native.market == v1::MarketType::Spot {
                            "/api/v4/spot/fee".to_owned()
                        } else {
                            p::path(&native, "fee")
                        },
                    );
                    plan.query.push((
                        if native.market == v1::MarketType::Spot {
                            "currency_pair"
                        } else {
                            "contract"
                        }
                        .to_owned(),
                        native.native_symbol.clone(),
                    ));
                    let row: RawObject =
                        p::decode(&self.client.send(caller, account, &plan, None).await?)
                            .map_err(|e| failed(e, None))?;
                    let row = if native.market == v1::MarketType::Futures {
                        p::decode::<RawObject>(
                            row.get(&native.native_symbol)
                                .ok_or_else(|| {
                                    failed(Error::Field("futures fee instrument"), None)
                                })?
                                .get()
                                .as_bytes(),
                        )
                        .map_err(|e| failed(e, None))?
                    } else {
                        row
                    };
                    let snapshot = r::fee(
                        &row,
                        request.account_scope.as_ref().expect("scope"),
                        request.instrument.as_ref().expect("instrument"),
                    )
                    .map_err(|e| failed(e, None))?;
                    Ok(ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
                        outcome: Some(v1::get_fee_rates_result::Outcome::Snapshot(snapshot.into())),
                    }))
                }
                ExecutionCall::GetOrderHistory(request) => {
                    self.order_history(caller, account, request).await
                }
                ExecutionCall::GetAccountLedger(request) => {
                    self.ledger(caller, account, request).await
                }
                ExecutionCall::GetApiKeyInformation(request) => {
                    self.key_information(caller, account, request).await
                }
                ExecutionCall::GetSubAccounts(request) => {
                    self.sub_accounts(caller, account, request).await
                }
                ExecutionCall::Transfer(request) => {
                    self.transfer(caller, account, request, mutation).await
                }
                ExecutionCall::GetTransfer(request) => {
                    let mut plan = Plan::get(v1::MarketType::Spot, "/api/v4/wallet/transfers");
                    let v1::get_transfer_request::TransferId::ExchangeTransferId(id) =
                        request.transfer_id.as_ref().expect("typed transfer id");
                    plan.query.push(("tx_id".to_owned(), id.clone()));
                    let row = p::decode(&self.client.send(caller, account, &plan, None).await?)
                        .map_err(|e| failed(e, None))?;
                    Ok(ExecutionReply::GetTransfer(v1::GetTransferResult {
                        outcome: Some(v1::get_transfer_result::Outcome::Transfer(
                            r::transfer(&row, account).map_err(|e| failed(e, None))?,
                        )),
                        record_problem: None,
                    }))
                }
                ExecutionCall::GetExternalTransfers(request) => {
                    self.external_transfers(caller, account, request).await
                }
                ExecutionCall::GetDerivativesConfiguration(request) => {
                    self.derivatives_configuration(caller, account, request)
                        .await
                }
                ExecutionCall::SetLeverage(request) => {
                    self.set_leverage(caller, account, request, mutation).await
                }
                ExecutionCall::PlaceBatchOrders(_)
                | ExecutionCall::CancelBatchOrders(_)
                | ExecutionCall::EditBatchOrders(_) => {
                    super::batch::execute(self, caller, account, call, mutation).await
                }
                ExecutionCall::PlaceConditionalOrder(_)
                | ExecutionCall::EditConditionalOrder(_)
                | ExecutionCall::CancelConditionalOrder(_)
                | ExecutionCall::GetConditionalOrders(_) => {
                    super::conditional::execute(self, caller, account, call, mutation).await
                }
                ExecutionCall::GetPositionHistory(_) => Err(DispatchFailure::operation(unsupported_failure(call.operation(),"Gate position_close and positions_timerange omit a native record ID required by PositionHistoryRecord; no ID is manufactured"))),
                ExecutionCall::GetTransferHistory(_) => Err(DispatchFailure::operation(unsupported_failure(call.operation(),"Gate wallet/transfers looks up one tx_id; it offers no admitted chronological same-account transfer listing"))),
                ExecutionCall::GetTransferLimits(_) => Err(DispatchFailure::operation(unsupported_failure(call.operation(),"Gate offers no exact same-account transfer-limit read for the admitted wallets"))),
                _ => Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "Gate supplies no exact admitted source for this operation or wallet",
                ))),
            }
        })
    }
    fn projection_wallets(&self, selected: &[v1::WalletKind]) -> ProjectionWallets {
        ProjectionWallets::selected(selected, |w| w == v1::WalletKind::Futures)
    }
    fn resync_instruments(
        &self,
        _wallet: v1::WalletKind,
    ) -> Result<ResyncInstruments, v1::Problem> {
        Ok(ResyncInstruments::Unfiltered)
    }
    fn execution_constraints<'a>(
        &'a self,
        _caller: CallScope<'a>,
        instrument: &'a v1::InstrumentIdentity,
    ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>> {
        let failed = failed(v1::ExecutionOperation::ExecutionConstraints);
        Box::pin(async move {
            let native = p::private_instrument(instrument)
                .map_err(|e| dispatch::read_failure(failed(e, None)))?;
            Ok(ExecutionConstraintValues {
                // https://www.gate.com/docs/developers/apiv4/en/futures/
                no_minimum_notional: native.market == v1::MarketType::Futures,
                price_tick: native.price_tick.clone(),
                price_tick_steps: vec![],
                quantity_step: native.quantity_step.clone(),
                minimum_quantity: native.minimum_quantity.clone(),
                minimum_notional: native.minimum_quote_amount.clone(),
                maximum_quantity: native.maximum_quantity.clone(),
                venue_symbol_live_order_cap: native.maximum_open_orders,
            })
        })
    }
    fn key_statement<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
    ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>> {
        let failed = failed(v1::ExecutionOperation::ApiKeyInformation);
        Box::pin(async move {
            let row: RawObject = p::decode(
                &self
                    .client
                    .send(
                        caller,
                        account,
                        &Plan::get(v1::MarketType::Spot, "/api/v4/account/main_keys"),
                        None,
                    )
                    .await
                    .map_err(dispatch::read_failure)?,
            )
            .map_err(|e| dispatch::read_failure(failed(e, None)))?;
            let key: RawObject =
                p::read(&row, "key").map_err(|e| dispatch::read_failure(failed(e, None)))?;
            if p::read::<u32>(&key, "mode").map_err(|e| dispatch::read_failure(failed(e, None)))?
                != 1
            {
                return Err(unsupported_failure(
                    v1::ExecutionOperation::ApiKeyInformation,
                    "Gate's legacy unified key mode is outside the admitted classic account lane",
                ));
            }
            let perms = p::optional::<Vec<RawObject>>(&row, "perms")
                .map_err(|e| dispatch::read_failure(failed(e, None)))?
                .unwrap_or_default();
            let permissions = perms
                .iter()
                .map(|r| p::text(r, "name"))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| dispatch::read_failure(failed(e, None)))?;
            let whitelist = p::optional::<Vec<String>>(&row, "ip_whitelist")
                .map_err(|e| dispatch::read_failure(failed(e, None)))?;
            Ok(KeyStatement {
                permissions,
                venue_account_id: Some(
                    p::text(&row, "user_id")
                        .map_err(|e| dispatch::read_failure(failed(e, None)))?,
                ),
                ip_restricted: whitelist.map(|v| !v.is_empty()),
                ..Default::default()
            })
        })
    }
}

impl Execution {
    pub async fn order_operation(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        order: &v1::OrderSelector,
        method: Method,
        body: Option<serde_json::Value>,
        mutation: Option<MutationDispatch>,
    ) -> Result<v1::OrderRecord, DispatchFailure> {
        let failed = failed(if method == Method::GET {
            v1::ExecutionOperation::QueryOrder
        } else if method == Method::DELETE {
            v1::ExecutionOperation::CancelOrder
        } else {
            v1::ExecutionOperation::EditOrder
        });
        let (native, id) = selector(order).map_err(|e| failed(e, None))?;
        let mut plan = Plan::write(
            native.market,
            method,
            p::path(&native, &format!("orders/{id}")),
            body,
        );
        if native.market == v1::MarketType::Spot {
            plan.query
                .push(("currency_pair".to_owned(), native.native_symbol.clone()));
            plan.query.push(("account".to_owned(), "spot".to_owned()));
        }
        r::order(
            &p::decode(&self.client.send(caller, account, &plan, mutation).await?)
                .map_err(|e| failed(e, mutation))?,
            order.account_scope.as_ref().expect("typed scope"),
            native.market,
            &self.namespaces,
            &mut None,
        )
        .map_err(|e| failed(e, mutation))
    }
    pub async fn walk(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        plan: &Plan,
        size: u32,
    ) -> Result<Vec<RawObject>, DispatchFailure> {
        page_history(
            super::declaration::DECLARATION.history_paging,
            caller,
            0_u64,
            Vec::new(),
            |offset, mut all| async move {
                let mut page = Plan::get(plan.market, &plan.path);
                page.query = plan.query.clone();
                page.query.push(("limit".to_owned(), size.to_string()));
                page.query.push((
                    if !plan.offset_paging {
                        "page"
                    } else {
                        "offset"
                    }
                    .to_owned(),
                    if !plan.offset_paging {
                        (offset / u64::from(size) + 1).to_string()
                    } else {
                        offset.to_string()
                    },
                ));
                let rows: Vec<RawObject> =
                    p::decode(&self.client.send(caller, account, &page, None).await?)
                        .map_err(|e| dispatch::decode_error(None, Some(&e)))?;
                let more = if plan.path == "/api/v4/spot/open_orders" {
                    let counts = rows
                        .iter()
                        .map(|row| {
                            p::read::<Vec<RawObject>>(row, "orders").map(|orders| orders.len())
                        })
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| dispatch::decode_error(None, Some(&e)))?;
                    counts.into_iter().any(|count| count == size as usize)
                } else {
                    rows.len() == size as usize
                };
                all.extend(rows);
                Ok(HistoryPage {
                    state: all,
                    next: more.then_some(offset + u64::from(size)),
                })
            },
        )
        .await
    }
    async fn balance_read(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        scope: &v1::ExecutionAccountScope,
    ) -> Result<v1::BalanceBatch, DispatchFailure> {
        let failed = failed(v1::ExecutionOperation::Balances);
        r::balances(
            &self
                .client
                .send(
                    caller,
                    account,
                    &Plan::get(market(scope.wallet), account_path(scope.wallet, "accounts")),
                    None,
                )
                .await?,
            scope,
        )
        .map_err(|e| failed(e, None))
    }
    async fn position_read(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        scope: &v1::ExecutionAccountScope,
        instrument: Option<&v1::InstrumentIdentity>,
    ) -> Result<v1::PositionBatch, DispatchFailure> {
        let rows = self
            .walk(
                caller,
                account,
                &Plan::get(v1::MarketType::Futures, "/api/v4/futures/usdt/positions"),
                100,
            )
            .await?;
        let mut batch = v1::PositionBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(p::observed()),
            ..Default::default()
        };
        for row in rows {
            let mut refused = None;
            match r::position(&row, &mut refused) {
                Ok(position) => {
                    if instrument.is_none_or(|i| position.instrument.as_ref() == Some(i)) {
                        batch.positions.push(position)
                    }
                }
                Err(e) => batch.refused_rows.push(dispatch::naming_instrument(
                    dispatch::row_refusal_for(
                        row.get("contract")
                            .map(|v| v.get().to_owned())
                            .unwrap_or_default(),
                        &e,
                    ),
                    refused.as_ref(),
                )),
            }
        }
        Ok(batch)
    }
}

pub fn client_text(id: &str) -> Result<String, Error> {
    if id.len() > 28
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(Error::Field(
            "Gate client label (28 bytes and letters, digits, underscore, hyphen or dot)",
        ));
    }
    Ok(format!("t-{id}"))
}
