use super::execution::{failed, order_body, Execution};
use super::protocol::{self as p, Error};
use super::response as r;
use super::rest::Plan;
use crate::venue::language::{
    unsupported_failure, CallScope, DispatchFailure, ExecutionCall, ExecutionReply,
    MutationDispatch,
};
use crate::venue::RawObject;
use exi_contract::v1;
use reqwest::Method;
use serde_json::json;

fn reference(reference: i32) -> Result<i32, Error> {
    match v1::TriggerReference::try_from(reference) {
        Ok(v1::TriggerReference::Last) => Ok(0),
        Ok(v1::TriggerReference::Mark) => Ok(1),
        Ok(v1::TriggerReference::Index) => Ok(2),
        _ => Err(Error::Field("trigger reference")),
    }
}

fn trailing_reference(reference: i32) -> i32 {
    match v1::TriggerReference::try_from(reference).expect("typed trigger reference") {
        v1::TriggerReference::Last => 1,
        v1::TriggerReference::Index => 2,
        v1::TriggerReference::Mark => 3,
        v1::TriggerReference::Unspecified => unreachable!("typed trigger reference"),
    }
}

fn trailing_offset(trigger: &v1::TrailingTrigger) -> Result<String, Error> {
    match trigger.offset.as_ref().expect("typed trailing offset") {
        v1::trailing_trigger::Offset::AbsoluteDistance(distance) => r::format(distance),
        v1::trailing_trigger::Offset::Fraction(fraction) => Ok(format!(
            "{}%",
            r::format(&crate::venue::multiply_decimal_power_of_ten(fraction, 2)?)?
        )),
    }
}

fn trailing_plan(
    request: &v1::PlaceConditionalOrderRequest,
    trigger: &v1::TrailingTrigger,
) -> Result<Plan, Error> {
    let native = p::private_instrument(request.instrument.as_ref().expect("typed instrument"))?;
    let spec = request.specification.as_ref().expect("typed specification");
    if native.market != v1::MarketType::Futures || spec.triggered_legs.len() != 1 {
        return Err(Error::Unavailable(
            "Gate trailing orders serve one USDT-perpetual market leg",
        ));
    }
    let mut child = spec.triggered_legs[0]
        .order
        .as_ref()
        .expect("typed leg")
        .clone();
    child.client_order_id = request.client_conditional_id.clone();
    if child.order_type != v1::OrderType::Market as i32 {
        return Err(Error::Unavailable("Gate trailing orders execute at market"));
    }
    let initial = order_body(&child)?;
    let mut body = json!({
        "contract": native.native_symbol,
        "amount": initial["size"],
        "is_gte": child.side == v1::OrderSide::Sell as i32,
        "price_type": trailing_reference(trigger.reference),
        "price_offset": trailing_offset(trigger)?,
        "reduce_only": child.reduce_only,
        "text": initial["text"],
        "position_mode": if child.position_side == v1::PositionSide::OneWay as i32 { "single" } else { "dual" }
    });
    if let Some(price) = &trigger.activation_price {
        body["activation_price"] = json!(r::format(price)?);
    }
    match v1::MarginMode::try_from(child.margin_mode).expect("typed margin mode") {
        v1::MarginMode::Cross => body["pos_margin_mode"] = json!("cross"),
        v1::MarginMode::Isolated => body["pos_margin_mode"] = json!("isolated"),
        v1::MarginMode::Unspecified => {}
    }
    Ok(Plan::write(
        native.market,
        Method::POST,
        p::path(&native, "autoorder/v1/trail/create"),
        Some(body),
    ))
}

fn trailing_selector(
    selector: &v1::ConditionalOrderSelector,
) -> Result<(std::sync::Arc<super::GateInstrument>, serde_json::Number), Error> {
    let native = p::private_instrument(selector.instrument.as_ref().expect("typed instrument"))?;
    if native.market != v1::MarketType::Futures {
        return Err(Error::Unavailable(
            "Gate trailing routes serve USDT perpetuals",
        ));
    }
    let v1::conditional_order_selector::Id::NativeConditionalId(id) =
        selector.id.as_ref().expect("typed selector ID")
    else {
        return Err(Error::Unavailable(
            "Gate trailing commands require the native conditional ID",
        ));
    };
    Ok((native, id.parse().map_err(|_| Error::Field("trailing ID"))?))
}

fn trailing_envelope(row: &RawObject) -> Result<RawObject, Error> {
    let code = p::read::<i32>(row, "code")?;
    if code != 0 {
        return Err(Error::Native {
            code,
            message: p::text(row, "message")?,
        });
    }
    p::read(row, "data")
}

async fn trailing_edit(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::EditConditionalOrderRequest,
    mutation: Option<MutationDispatch>,
) -> Result<v1::ConditionalOrderRecord, DispatchFailure> {
    let failed = failed(v1::ExecutionOperation::EditConditionalOrder);
    let selector = request.selector.as_ref().expect("typed selector");
    let (native, id) = trailing_selector(selector).map_err(|e| failed(e, None))?;
    let edit = request.edit.as_ref().expect("typed edit");
    if edit.price.is_some() || edit.price_trigger.is_some() {
        return Err(failed(
            Error::Unavailable("Gate trailing updates have no limit price or price-trigger form"),
            None,
        ));
    }
    let mut body = json!({"id":id});
    if let Some(trigger) = &edit.trailing_trigger {
        body["price_type"] = json!(trailing_reference(trigger.reference));
        body["price_offset"] = json!(trailing_offset(trigger).map_err(|e| failed(e, None))?);
        if let Some(price) = &trigger.activation_price {
            body["activation_price"] = json!(r::format(price).map_err(|e| failed(e, None))?);
        }
    }
    if let Some(size) = &edit.size {
        let v1::order_size::Size::BaseQuantity(base) = size.size.as_ref().expect("typed size")
        else {
            return Err(failed(
                Error::Unavailable("Gate trailing quantity uses base-sized contracts"),
                None,
            ));
        };
        let mut plan = Plan::get(native.market, p::path(&native, "autoorder/v1/trail/detail"));
        plan.query.push(("id".to_owned(), id.to_string()));
        let reply: RawObject =
            p::decode(&execution.client.send(caller, account, &plan, None).await?)
                .map_err(|e| failed(e, None))?;
        let data = trailing_envelope(&reply).map_err(|e| failed(e, None))?;
        let old: RawObject = p::read(&data, "order").map_err(|e| failed(e, None))?;
        let mut amount = native
            .native_quantity(base)
            .map_err(|e| failed(e.into(), None))?;
        if p::decimal(&old, "amount")
            .map_err(|e| failed(e, None))?
            .unscaled[0]
            & 0x80
            != 0
        {
            amount =
                crate::venue::negate_venue_decimal(&amount).map_err(|e| failed(e.into(), None))?;
        }
        body["amount"] = json!(r::format(&amount).map_err(|e| failed(e, None))?);
    }
    let plan = Plan::write(
        native.market,
        Method::POST,
        p::path(&native, "autoorder/v1/trail/update"),
        Some(body),
    );
    let row: RawObject = p::decode(
        &execution
            .client
            .send(caller, account, &plan, mutation)
            .await?,
    )
    .map_err(|e| failed(e, mutation))?;
    record(
        &row,
        selector.account_scope.as_ref().expect("scope"),
        selector.instrument.as_ref().expect("instrument"),
        selector.kind,
    )
    .map_err(|e| failed(e, mutation))
}

async fn history(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetConditionalOrdersRequest,
) -> Result<ExecutionReply, DispatchFailure> {
    let failed = failed(v1::ExecutionOperation::ConditionalOrders);
    let scope = request.account_scope.as_ref().expect("typed scope");
    if scope.wallet != v1::WalletKind::Futures as i32 || request.native_kinds != ["trailing"] {
        return Err(failed(Error::Unavailable("Gate conditional history requires USDT futures and native_kinds=[trailing]; price_orders cannot select a historical time window"),None));
    }
    let start = request.start_time.as_ref().expect("typed start");
    let end = request.end_time_exclusive.as_ref().expect("typed end");
    let page_number: u64 = request
        .continuation
        .as_ref()
        .map(|c| {
            std::str::from_utf8(&c.native_cursor)
                .map_err(|_| failed(Error::Field("trailing page cursor"), None))?
                .parse()
                .map_err(|_| failed(Error::Field("trailing page cursor"), None))
        })
        .transpose()?
        .unwrap_or(1);
    let mut plan = Plan::get(
        v1::MarketType::Futures,
        "/api/v4/futures/usdt/autoorder/v1/trail/list",
    );
    plan.query.extend([
        ("is_finished".to_owned(), "true".to_owned()),
        (
            "start_at".to_owned(),
            p::nanos(start).div_euclid(1_000_000_000).to_string(),
        ),
        (
            "end_at".to_owned(),
            (p::nanos(end) - 1).div_euclid(1_000_000_000).to_string(),
        ),
        ("page_num".to_owned(), page_number.to_string()),
        ("page_size".to_owned(), request.page_size.to_string()),
        ("sort_by".to_owned(), "1".to_owned()),
    ]);
    if let Some(instrument) = &request.instrument {
        plan.query.push((
            "contract".to_owned(),
            p::private_instrument(instrument)
                .map_err(|e| failed(e, None))?
                .native_symbol
                .clone(),
        ));
    }
    let reply: RawObject = p::decode(&execution.client.send(caller, account, &plan, None).await?)
        .map_err(|e| failed(e, None))?;
    let rows: Vec<RawObject> = p::read(&reply, "orders").map_err(|e| failed(e, None))?;
    let mut page = v1::ConditionalOrderPage {
        account_scope: Some(scope.clone()),
        continuation: (rows.len() == request.page_size as usize).then(|| {
            v1::PrivateHistoryContinuation {
                start_time: Some(start.clone()),
                end_time_exclusive: Some(end.clone()),
                query_fingerprint_sha256: request.query_fingerprint(),
                native_cursor: (page_number + 1).to_string().into_bytes(),
                boundary_native_ids: vec![],
            }
        }),
        observed_at: Some(p::observed()),
        ..Default::default()
    };
    for row in rows {
        let decode = || -> Result<v1::ConditionalOrderRecord, Error> {
            let symbol = p::text(&row, "contract")?;
            let native = super::catalog::native_lookup(v1::MarketType::Futures, &symbol)?.resolve(
                || crate::venue::CatalogNotRead.into(),
                || Error::Unavailable("trailing instrument is absent from the catalog"),
            )?;
            let mut record = record(
                &row,
                scope,
                &p::identity(&native),
                Some(v1::ConditionalOrderSelectorKind::Trailing as i32),
            )?;
            record.source_time = Some(p::time(&row, "create_time", 9)?);
            Ok(record)
        };
        match decode() {
            Ok(record) => {
                let source = record.source_time.as_ref().expect("decoded creation time");
                if !(p::nanos(start)..p::nanos(end)).contains(&p::nanos(source)) {
                    continue;
                }
                if let Some(namespace) = &request.context.as_ref().expect("typed context").namespace
                {
                    let parent = record.parent_client_conditional_id.as_deref().unwrap_or("");
                    if execution.namespaces.owner(account.venue, parent) != *namespace {
                        continue;
                    }
                }
                page.records.push(record);
            }
            Err(e) => page
                .refused_rows
                .push(crate::venue::dispatch::row_refusal_for(
                    row.get("id")
                        .map(|v| v.get().to_owned())
                        .unwrap_or_default(),
                    &e,
                )),
        }
    }
    Ok(ExecutionReply::GetConditionalOrders(
        v1::GetConditionalOrdersResult {
            outcome: Some(v1::get_conditional_orders_result::Outcome::Page(page)),
        },
    ))
}

pub fn place_plan(request: &v1::PlaceConditionalOrderRequest) -> Result<Plan, Error> {
    let native = p::private_instrument(request.instrument.as_ref().expect("typed instrument"))?;
    let spec = request.specification.as_ref().expect("typed specification");
    if let v1::conditional_order_specification::Form::TrailingTrigger(trigger) =
        spec.form.as_ref().expect("typed trigger form")
    {
        return trailing_plan(request, trigger);
    }
    let v1::conditional_order_specification::Form::PriceTrigger(trigger) =
        spec.form.as_ref().expect("typed trigger form")
    else {
        return Err(Error::Unavailable(
            "Gate linked OCO/OTO/OTOCO groups have no admitted native route",
        ));
    };
    if spec.triggered_legs.len() != 1 {
        return Err(Error::Unavailable(
            "Gate price_orders carry one triggered order",
        ));
    }
    let child = spec.triggered_legs[0]
        .order
        .as_ref()
        .expect("typed triggered order");
    let mut child = child.clone();
    child.client_order_id = request.client_conditional_id.clone();
    let mut initial = if native.market == v1::MarketType::Spot {
        let v1::order_size::Size::BaseQuantity(size) = child
            .size
            .as_ref()
            .expect("typed size")
            .size
            .as_ref()
            .expect("typed size kind")
        else {
            return Err(Error::Unavailable(
                "Gate spot price orders use base quantity, including market buys",
            ));
        };
        let market = child.order_type == v1::OrderType::Market as i32;
        let tif = r::tif(child.execution_constraint, market)?;
        if !matches!(tif, "gtc" | "ioc") {
            return Err(Error::Unavailable(
                "Gate price-order legs accept GTC or IOC",
            ));
        }
        json!({"text":super::execution::client_text(&request.client_conditional_id)?,"type":if market {"market"} else {"limit"},"side":if child.side==v1::OrderSide::Buy as i32 {"buy"} else {"sell"},"amount":r::format(size)?,"price":if market {"0".to_owned()} else {r::format(child.price.as_ref().expect("limit price"))?},"account":"normal","time_in_force":tif})
    } else {
        order_body(&child)?
    };
    initial["text"] = json!(format!("t-{}", request.client_conditional_id));
    let rule = match v1::TriggerComparator::try_from(trigger.comparator) {
        Ok(v1::TriggerComparator::AtOrAbove) => 1,
        Ok(v1::TriggerComparator::AtOrBelow) => 2,
        _ => return Err(Error::Field("trigger comparator")),
    };
    let price = r::format(trigger.price.as_ref().expect("typed trigger price"))?;
    let body = if native.market == v1::MarketType::Spot {
        if trigger.reference != v1::TriggerReference::Last as i32 {
            return Err(Error::Unavailable(
                "Gate spot triggers use the last trade price",
            ));
        }
        initial["account"] = json!("normal");
        json!({"market":native.native_symbol,"put":initial,"trigger":{"price":price,"rule":if rule==1 {">="} else {"<="}}})
    } else {
        let amount = initial
            .as_object_mut()
            .expect("initial object")
            .remove("size")
            .expect("native contract size");
        initial["amount"] = amount;
        json!({"initial":initial,"trigger":{"strategy_type":0,"price_type":reference(trigger.reference)?,"price":price,"rule":rule}})
    };
    Ok(Plan::write(
        native.market,
        Method::POST,
        p::path(&native, "price_orders"),
        Some(body),
    ))
}

pub fn record(
    row: &RawObject,
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    kind: Option<i32>,
) -> Result<v1::ConditionalOrderRecord, Error> {
    // Stop/update examples return a flat order; their schema also documents an order wrapper.
    let wrapped: Option<RawObject> = p::optional(row, "order")?;
    let row = wrapped.as_ref().unwrap_or(row);
    let spot = instrument.market_type == v1::MarketType::Spot as i32;
    let trailing = kind == Some(v1::ConditionalOrderSelectorKind::Trailing as i32);
    let key = if trailing {
        "suborder_id"
    } else if spot {
        "fired_order_id"
    } else {
        "trade_id"
    };
    let child = row
        .get(key)
        .filter(|v| v.get() != "null")
        .map(|_| p::text(row, key))
        .transpose()?
        .filter(|id| id != "0");
    let source_time = row
        .contains_key(if spot { "ctime" } else { "create_time" })
        .then(|| p::time(row, if spot { "ctime" } else { "create_time" }, 9))
        .transpose()?;
    let parent = if trailing {
        p::optional::<String>(row, "text")?
    } else {
        p::optional::<RawObject>(row, if spot { "put" } else { "initial" })?
            .as_ref()
            .map(|initial| p::optional::<String>(initial, "text"))
            .transpose()?
            .flatten()
    };
    let child_label = if trailing {
        p::optional::<String>(row, "suborder_text")?.filter(|s| !s.is_empty())
    } else {
        None
    };
    Ok(v1::ConditionalOrderRecord {
        selector: Some(v1::ConditionalOrderSelector {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                p::text(row, "id")?,
            )),
            kind,
        }),
        specification: None,
        native_status: p::optional(row, "status")?,
        child_orders: child
            .map(|id| v1::OrderReference {
                account_scope: Some(scope.clone()),
                instrument: Some(instrument.clone()),
                client_order_id: child_label
                    .map(|text| text.strip_prefix("t-").unwrap_or(&text).to_owned()),
                exchange_order_id: Some(id),
            })
            .into_iter()
            .collect(),
        observed_at: Some(p::observed()),
        source_time,
        parent_client_conditional_id: parent
            .and_then(|text| text.strip_prefix("t-").map(ToOwned::to_owned)),
    })
}

fn acknowledgement(record: v1::ConditionalOrderRecord) -> v1::ConditionalOrderAcknowledgement {
    v1::ConditionalOrderAcknowledgement {
        selector: record.selector,
        native_status: record.native_status,
        child_orders: record.child_orders,
        observed_at: record.observed_at,
        source_time: record.source_time,
        venue_assigns_child_client_ids: Some(true),
        parent_client_conditional_id: record.parent_client_conditional_id,
    }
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
        ExecutionCall::PlaceConditionalOrder(request) => {
            let plan = place_plan(request).map_err(|e| failed(e, None))?;
            let row: RawObject = p::decode(
                &execution
                    .client
                    .send(caller, account, &plan, mutation)
                    .await?,
            )
            .map_err(|e| failed(e, mutation))?;
            let trailing = matches!(
                request.specification.as_ref().expect("specification").form,
                Some(v1::conditional_order_specification::Form::TrailingTrigger(
                    _
                ))
            );
            let row = if trailing {
                trailing_envelope(&row).map_err(|e| failed(e, mutation))?
            } else {
                row
            };
            let record = record(
                &row,
                request.account_scope.as_ref().expect("scope"),
                request.instrument.as_ref().expect("instrument"),
                trailing.then_some(v1::ConditionalOrderSelectorKind::Trailing as i32),
            )
            .map_err(|e| failed(e, mutation))?;
            Ok(ExecutionReply::PlaceConditionalOrder(
                v1::PlaceConditionalOrderResult {
                    fills: vec![],
                    refused_rows: vec![],
                    record_problem: None,
                    identity_reads: vec![],
                    outcome: Some(v1::place_conditional_order_result::Outcome::Acknowledged(
                        acknowledgement(record),
                    )),
                },
            ))
        }
        ExecutionCall::CancelConditionalOrder(request) => {
            let selector = request.selector.as_ref().expect("typed selector");
            let native = p::private_instrument(selector.instrument.as_ref().expect("instrument"))
                .map_err(|e| failed(e, None))?;
            let v1::conditional_order_selector::Id::NativeConditionalId(id) =
                selector.id.as_ref().expect("ID")
            else {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "Gate conditional lookup and cancellation require the native conditional ID",
                )));
            };
            let plan = if selector.kind == Some(v1::ConditionalOrderSelectorKind::Trailing as i32) {
                let (native, id) = trailing_selector(selector).map_err(|e| failed(e, None))?;
                Plan::write(
                    native.market,
                    Method::POST,
                    p::path(&native, "autoorder/v1/trail/stop"),
                    Some(json!({"id":id})),
                )
            } else {
                Plan::write(
                    native.market,
                    Method::DELETE,
                    p::path(&native, &format!("price_orders/{id}")),
                    None,
                )
            };
            let row: RawObject = p::decode(
                &execution
                    .client
                    .send(caller, account, &plan, mutation)
                    .await?,
            )
            .map_err(|e| failed(e, mutation))?;
            let record = record(
                &row,
                selector.account_scope.as_ref().expect("scope"),
                selector.instrument.as_ref().expect("instrument"),
                selector.kind,
            )
            .map_err(|e| failed(e, mutation))?;
            Ok(ExecutionReply::CancelConditionalOrder(
                v1::CancelConditionalOrderResult {
                    outcome: Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(
                        acknowledgement(record),
                    )),
                },
            ))
        }
        ExecutionCall::EditConditionalOrder(request) => {
            let selector = request.selector.as_ref().expect("typed selector");
            if selector.kind == Some(v1::ConditionalOrderSelectorKind::Trailing as i32) {
                let record = trailing_edit(execution, caller, account, request, mutation).await?;
                return Ok(ExecutionReply::EditConditionalOrder(
                    v1::EditConditionalOrderResult {
                        fills: vec![],
                        refused_rows: vec![],
                        record_problem: None,
                        identity_reads: vec![],
                        outcome: Some(v1::edit_conditional_order_result::Outcome::Acknowledged(
                            acknowledgement(record),
                        )),
                    },
                ));
            }
            let native = p::private_instrument(selector.instrument.as_ref().expect("instrument"))
                .map_err(|e| failed(e, None))?;
            if native.market == v1::MarketType::Spot {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "Gate spot price_orders have no native amendment route",
                )));
            }
            let v1::conditional_order_selector::Id::NativeConditionalId(id) =
                selector.id.as_ref().expect("ID")
            else {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "Gate conditional amendment requires the native conditional ID",
                )));
            };
            let edit = request.edit.as_ref().expect("typed edit");
            if edit.trailing_trigger.is_some() {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "a price_order cannot be changed into a trailing order",
                )));
            }
            let old: RawObject = p::decode(
                &execution
                    .client
                    .send(
                        caller,
                        account,
                        &Plan::get(
                            native.market,
                            p::path(&native, &format!("price_orders/{id}")),
                        ),
                        None,
                    )
                    .await?,
            )
            .map_err(|e| failed(e, None))?;
            let initial: RawObject = p::read(&old, "initial").map_err(|e| failed(e, None))?;
            let old_trigger: RawObject = p::read(&old, "trigger").map_err(|e| failed(e, None))?;
            let mut body = json!({"order_id":id.parse::<serde_json::Number>().map_err(|_|failed(Error::Field("conditional ID"),None))?});
            if let Some(trigger) = &edit.price_trigger {
                let old_rule = p::text(&old_trigger, "rule").map_err(|e| failed(e, None))?;
                let desired = if trigger.comparator == v1::TriggerComparator::AtOrAbove as i32 {
                    "1"
                } else {
                    "2"
                };
                if old_rule != desired {
                    return Err(DispatchFailure::operation(unsupported_failure(
                        call.operation(),
                        "Gate price-order amendment cannot change its comparator",
                    )));
                }
                body["trigger_price"] =
                    json!(r::format(trigger.price.as_ref().expect("trigger price"))
                        .map_err(|e| failed(e, None))?);
                body["price_type"] =
                    json!(reference(trigger.reference).map_err(|e| failed(e, None))?);
            }
            if let Some(price) = &edit.price {
                body["price"] = json!(r::format(price).map_err(|e| failed(e, None))?);
            }
            if let Some(size) = &edit.size {
                let v1::order_size::Size::BaseQuantity(base) =
                    size.size.as_ref().expect("typed size")
                else {
                    return Err(DispatchFailure::operation(unsupported_failure(
                        call.operation(),
                        "Gate conditional quantity is a base-sized contract quantity",
                    )));
                };
                let mut amount = native
                    .native_quantity(base)
                    .map_err(|e| failed(e.into(), None))?;
                let old_amount = p::decimal(&initial, "size").map_err(|e| failed(e, None))?;
                if old_amount.unscaled[0] & 0x80 != 0 {
                    amount = crate::venue::negate_venue_decimal(&amount)
                        .map_err(|e| failed(e.into(), None))?;
                }
                body["amount"] = json!(r::format(&amount).map_err(|e| failed(e, None))?);
            }
            let plan = Plan::write(
                native.market,
                Method::PUT,
                p::path(&native, "price_orders/amend"),
                Some(body),
            );
            let row: RawObject = p::decode(
                &execution
                    .client
                    .send(caller, account, &plan, mutation)
                    .await?,
            )
            .map_err(|e| failed(e, mutation))?;
            let record = record(
                &row,
                selector.account_scope.as_ref().expect("scope"),
                selector.instrument.as_ref().expect("instrument"),
                selector.kind,
            )
            .map_err(|e| failed(e, mutation))?;
            Ok(ExecutionReply::EditConditionalOrder(
                v1::EditConditionalOrderResult {
                    fills: vec![],
                    refused_rows: vec![],
                    record_problem: None,
                    identity_reads: vec![],
                    outcome: Some(v1::edit_conditional_order_result::Outcome::Acknowledged(
                        acknowledgement(record),
                    )),
                },
            ))
        }
        ExecutionCall::GetConditionalOrders(request) => {
            history(execution, caller, account, request).await
        }
        _ => unreachable!("conditional call"),
    }
}
