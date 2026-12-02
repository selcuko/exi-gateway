//! Native REST amend, batch and conditional order requests.
use super::execution::{
    base_quantity_value, metadata, validate_price, validate_quantity, KrakenEndpoint as Endpoint,
    KrakenExecutionCodecError as Error, KrakenHttpMethod as Method,
};
use super::{KrakenExecutionCodec, KrakenRestCall};
use crate::venue::{format_venue_decimal, multiply_decimal_power_of_ten};
use exi_contract::v1;
use serde_json::{Map, Value};

pub(super) const VENUE_ASSIGNS_CHILD_CLIENT_IDS: bool = true;

fn market(scope: &v1::ExecutionAccountScope) -> Result<v1::MarketType, Error> {
    match scope.wallet() {
        v1::WalletKind::Spot => Ok(v1::MarketType::Spot),
        v1::WalletKind::Futures => Ok(v1::MarketType::Futures),
        _ => Err(Error::WrongScope),
    }
}
pub(super) fn selector_parameters(selector: &v1::OrderSelector) -> Vec<(String, String)> {
    let spot = selector
        .instrument
        .as_ref()
        .expect("validated selector instrument")
        .market_type
        == v1::MarketType::Spot as i32;
    match selector.order_id.as_ref().expect("validated order ID") {
        v1::order_selector::OrderId::ClientOrderId(id) => vec![(
            if spot { "cl_ord_id" } else { "cliOrdId" }.to_owned(),
            id.clone(),
        )],
        v1::order_selector::OrderId::ExchangeOrderId(id) => {
            vec![(if spot { "txid" } else { "orderId" }.to_owned(), id.clone())]
        }
    }
}
pub(super) fn edit(request: &v1::EditOrderRequest) -> Result<KrakenRestCall, Error> {
    let selector = request.order.as_ref().expect("validated edit selector");
    let instrument = selector.instrument.as_ref().expect("validated instrument");
    let meta = metadata(instrument)?;
    let quantity = request.quantity.as_ref().expect("validated quantity");
    let price = request.price.as_ref().expect("validated price");
    validate_quantity(&meta, quantity)?;
    validate_price(&meta, price, quantity)?;
    let spot = instrument.market_type == v1::MarketType::Spot as i32;
    let mut params = selector_parameters(selector);
    params.push((
        if spot { "limit_price" } else { "limitPrice" }.to_owned(),
        format_venue_decimal(price)?,
    ));
    params.push((
        if spot { "order_qty" } else { "size" }.to_owned(),
        format_venue_decimal(quantity)?,
    ));
    if spot {
        params.push(("pair".to_owned(), meta.native_symbol.clone()));
    } else {
        params.push(("qtyMode".to_owned(), "ABSOLUTE".to_owned()));
    }
    KrakenRestCall::new(
        if spot {
            Endpoint::SpotAmendOrder
        } else {
            Endpoint::FuturesEditOrder
        },
        Method::Post,
        params,
    )
}
fn json_parameters(call: &KrakenRestCall, futures: bool) -> Result<Map<String, Value>, Error> {
    call.parameters()
        .iter()
        .map(|(name, value)| {
            let value = if futures
                && matches!(
                    name.as_str(),
                    "size" | "limitPrice" | "stopPrice" | "trailingStopMaxDeviation"
                ) {
                Value::Number(value.parse().map_err(|_| Error::InvalidParameter)?)
            } else if futures && name == "reduceOnly" {
                Value::Bool(value == "true")
            } else {
                Value::String(value.clone())
            };
            Ok((name.clone(), value))
        })
        .collect()
}
fn futures_batch(rows: Vec<Value>) -> Result<KrakenRestCall, Error> {
    // Native maximum from /batchorder's Batch Order schema.
    if rows.len() > 500 {
        return Err(Error::Unsupported(
            "Kraken futures batches hold at most 500 instructions",
        ));
    }
    let cost = 9 + u32::try_from(rows.len()).expect("native batch bound fits u32");
    KrakenRestCall::new(
        Endpoint::FuturesBatchOrder,
        Method::Post,
        [("json", serde_json::json!({"batchOrder": rows}).to_string())],
    )
    .map(|call| call.with_counter_cost(cost))
}
pub(super) fn place_batch(request: &v1::PlaceBatchOrdersRequest) -> Result<KrakenRestCall, Error> {
    let spot =
        market(request.account_scope.as_ref().expect("validated scope"))? == v1::MarketType::Spot;
    if spot && request.items.len() > 15 {
        return Err(Error::Unsupported(
            "Kraken Spot AddOrderBatch holds at most 15 orders",
        ));
    }
    let mut rows = Vec::new();
    let mut pair = None;
    for item in &request.items {
        let call = KrakenExecutionCodec::place_order(
            item.request.as_ref().expect("validated batch item"),
        )?;
        let mut row = json_parameters(&call, !spot)?;
        if spot {
            let native_pair = row.remove("pair").expect("spot placement pair");
            if pair.as_ref().is_some_and(|pair| pair != &native_pair) {
                return Err(Error::Unsupported(
                    "Kraken Spot batch orders must share one pair",
                ));
            }
            pair = Some(native_pair);
        } else {
            row.insert("order".to_owned(), Value::String("send".to_owned()));
            row.insert(
                "order_tag".to_owned(),
                Value::String(item.client_item_id.clone()),
            );
        }
        rows.push(Value::Object(row));
    }
    if spot {
        KrakenRestCall::spot_json(
            Endpoint::SpotAddOrderBatch,
            [
                ("pair", pair.expect("nonempty validated batch")),
                ("orders", Value::Array(rows)),
            ],
        )
    } else {
        futures_batch(rows)
    }
}
pub(super) fn cancel_batch(
    request: &v1::CancelBatchOrdersRequest,
) -> Result<KrakenRestCall, Error> {
    let spot =
        market(request.account_scope.as_ref().expect("validated scope"))? == v1::MarketType::Spot;
    if spot && request.items.len() > 50 {
        return Err(Error::Unsupported(
            "Kraken Spot CancelOrderBatch holds at most 50 IDs",
        ));
    }
    let mut rows = Vec::new();
    let mut ids = Vec::new();
    let mut client_ids = Vec::new();
    let mut targets = std::collections::BTreeSet::new();
    for item in &request.items {
        let request = item.request.as_ref().expect("validated item");
        let call = KrakenExecutionCodec::cancel_order(request)?;
        if !targets.insert(call.parameters().to_vec()) {
            return Err(Error::Unsupported(
                "a native cancel batch needs distinct targets for item correlation",
            ));
        }
        if spot {
            match request
                .order
                .as_ref()
                .expect("validated selector")
                .order_id
                .as_ref()
                .expect("validated ID")
            {
                v1::order_selector::OrderId::ExchangeOrderId(id) => {
                    ids.push(Value::String(id.clone()))
                }
                v1::order_selector::OrderId::ClientOrderId(id) => {
                    client_ids.push(Value::String(id.clone()))
                }
            }
        } else {
            let mut row = json_parameters(&call, true)?;
            if let Some(id) = row.remove("orderId") {
                row.insert("order_id".to_owned(), id);
            }
            row.insert("order".to_owned(), Value::String("cancel".to_owned()));
            rows.push(Value::Object(row));
        }
    }
    if spot {
        let mut params = Vec::new();
        if !ids.is_empty() {
            params.push(("orders", Value::Array(ids)));
        }
        if !client_ids.is_empty() {
            params.push(("cl_ord_ids", Value::Array(client_ids)));
        }
        KrakenRestCall::spot_json(Endpoint::SpotCancelOrderBatch, params)
    } else {
        futures_batch(rows)
    }
}
pub(super) fn edit_batch(request: &v1::EditBatchOrdersRequest) -> Result<KrakenRestCall, Error> {
    if market(request.account_scope.as_ref().expect("validated scope"))? != v1::MarketType::Futures
    {
        return Err(Error::Unsupported("Kraken Spot has no native amend batch"));
    }
    let mut rows = Vec::new();
    let mut targets = std::collections::BTreeSet::new();
    for item in &request.items {
        let request = item.request.as_ref().expect("validated item");
        if !targets.insert(selector_parameters(
            request.order.as_ref().expect("validated selector"),
        )) {
            return Err(Error::Unsupported(
                "a native edit batch needs distinct targets for item correlation",
            ));
        }
        let call = edit(request)?;
        let mut row = json_parameters(&call, true)?;
        if let Some(id) = row.remove("orderId") {
            row.insert("order_id".to_owned(), id);
        }
        row.insert("order".to_owned(), Value::String("edit".to_owned()));
        rows.push(Value::Object(row));
    }
    futures_batch(rows)
}
fn trigger_reference(reference: i32, spot: bool) -> Result<&'static str, Error> {
    match v1::TriggerReference::try_from(reference) {
        Ok(v1::TriggerReference::Last) => Ok("last"),
        Ok(v1::TriggerReference::Index) => Ok("index"),
        Ok(v1::TriggerReference::Mark) if !spot => Ok("mark"),
        _ => Err(Error::Unsupported("trigger reference")),
    }
}
fn trigger_parameters(
    form: &v1::conditional_order_specification::Form,
    order: &v1::PlaceOrderRequest,
) -> Result<Vec<(String, String)>, Error> {
    if order
        .execution_constraint
        .is_some_and(|c| c != v1::OrderExecutionConstraint::Gtc as i32)
    {
        return Err(Error::Unsupported(
            "Kraken conditional routes do not carry the requested child execution constraint",
        ));
    }
    let instrument = order.instrument.as_ref().expect("validated instrument");
    let spot = instrument.market_type == v1::MarketType::Spot as i32;
    let limit = order.order_type == v1::OrderType::Limit as i32;
    let meta = metadata(instrument)?;
    let mut params = Vec::new();
    let native_type = match form {
        v1::conditional_order_specification::Form::PriceTrigger(trigger) => {
            validate_price(
                &meta,
                trigger.price.as_ref().expect("validated trigger price"),
                base_quantity_value(order.size.as_ref())?,
            )?;
            let stop_loss = (order.side == v1::OrderSide::Sell as i32)
                == (trigger.comparator == v1::TriggerComparator::AtOrBelow as i32);
            let native_type = if spot {
                match (stop_loss, limit) {
                    (true, true) => "stop-loss-limit",
                    (true, false) => "stop-loss",
                    (false, true) => "take-profit-limit",
                    (false, false) => "take-profit",
                }
            } else if stop_loss {
                "stp"
            } else {
                "take_profit"
            };
            params.push((
                if spot { "trigger" } else { "triggerSignal" }.to_owned(),
                trigger_reference(trigger.reference, spot)?.to_owned(),
            ));
            params.push((
                if spot { "price" } else { "stopPrice" }.to_owned(),
                format_venue_decimal(trigger.price.as_ref().expect("validated trigger price"))?,
            ));
            native_type
        }
        v1::conditional_order_specification::Form::TrailingTrigger(trigger) => {
            if trigger.activation_price.is_some() {
                return Err(Error::Unsupported(
                    "Kraken trailing orders start immediately; activation price is unavailable",
                ));
            }
            let (distance, percent) = match trigger.offset.as_ref().expect("validated offset") {
                v1::trailing_trigger::Offset::AbsoluteDistance(v) => {
                    (format_venue_decimal(v)?, false)
                }
                v1::trailing_trigger::Offset::Fraction(v) => (
                    format_venue_decimal(&multiply_decimal_power_of_ten(v, 2)?)?,
                    true,
                ),
            };
            params.push((
                if spot { "trigger" } else { "triggerSignal" }.to_owned(),
                trigger_reference(trigger.reference, spot)?.to_owned(),
            ));
            if spot {
                params.push((
                    "price".to_owned(),
                    format!("+{distance}{}", if percent { "%" } else { "" }),
                ));
                if limit {
                    return Err(Error::Unsupported("Spot trailing-stop-limit requires a relative limit offset not present in the contract"));
                }
                "trailing-stop"
            } else {
                if limit {
                    return Err(Error::Unsupported(
                        "Kraken futures trailing stops do not accept a fixed child limit price",
                    ));
                }
                params.push(("trailingStopMaxDeviation".to_owned(), distance));
                params.push((
                    "trailingStopDeviationUnit".to_owned(),
                    if percent { "PERCENT" } else { "QUOTE_CURRENCY" }.to_owned(),
                ));
                "trailing_stop"
            }
        }
        v1::conditional_order_specification::Form::Linked(_) => {
            return Err(Error::Unsupported("nested linked orders"))
        }
    };
    params.push((
        if spot { "ordertype" } else { "orderType" }.to_owned(),
        native_type.to_owned(),
    ));
    if limit {
        params.push((
            if spot { "price2" } else { "limitPrice" }.to_owned(),
            format_venue_decimal(order.price.as_ref().expect("validated limit price"))?,
        ));
    }
    Ok(params)
}
pub(super) fn place_conditional(
    request: &v1::PlaceConditionalOrderRequest,
) -> Result<KrakenRestCall, Error> {
    let spec = request
        .specification
        .as_ref()
        .expect("validated specification");
    let form = spec.form.as_ref().expect("validated form");
    if let v1::conditional_order_specification::Form::Linked(group) = form {
        if group.kind != v1::LinkedOrderKind::Oto as i32
            || request
                .instrument
                .as_ref()
                .expect("validated instrument")
                .market_type
                != v1::MarketType::Spot as i32
        {
            return Err(Error::Unsupported("Kraken supports Spot conditional-close OTO; no admitted OCO/OTOCO or futures linked route"));
        }
        let parent = group.legs[0].order.as_ref().expect("validated parent");
        let child = group.legs[1].order.as_ref().expect("validated child");
        if group.legs[0].trigger.is_some() || parent.side == child.side || parent.size != child.size
        {
            return Err(Error::Unsupported("Spot conditional close has an untriggered parent and closes its filled quantity on the opposite side"));
        }
        let child_form = match group.legs[1].trigger.as_ref() {
            Some(v1::conditional_order_leg::Trigger::PriceTrigger(v)) => {
                v1::conditional_order_specification::Form::PriceTrigger(v.clone())
            }
            Some(v1::conditional_order_leg::Trigger::TrailingTrigger(v)) => {
                v1::conditional_order_specification::Form::TrailingTrigger(v.clone())
            }
            None => return Err(Error::Unsupported("conditional-close trigger is required")),
        };
        let mut params = KrakenExecutionCodec::place_order(parent)?
            .parameters()
            .to_vec();
        params.retain(|(key, _)| key != "cl_ord_id");
        params.push((
            "cl_ord_id".to_owned(),
            request.client_conditional_id.clone(),
        ));
        KrakenExecutionCodec::place_order(child)?;
        for (key, value) in trigger_parameters(&child_form, child)? {
            if key == "trigger" && value != "last" {
                return Err(Error::Unsupported(
                    "Spot conditional close supports only its native last-price reference",
                ));
            }
            if key != "trigger" {
                params.push((format!("close[{key}]"), value));
            }
        }
        return KrakenRestCall::new(Endpoint::SpotAddOrder, Method::Post, params);
    }
    if spec.triggered_legs.len() != 1 || spec.triggered_legs[0].trigger.is_some() {
        return Err(Error::Unsupported(
            "Kraken single triggers execute exactly one child order",
        ));
    }
    let order = spec.triggered_legs[0]
        .order
        .as_ref()
        .expect("validated child");
    let ordinary = KrakenExecutionCodec::place_order(order)?;
    let spot = ordinary.endpoint().market_type() == v1::MarketType::Spot;
    let mut params = ordinary.parameters().to_vec();
    params.retain(|(key, _)| {
        !matches!(
            key.as_str(),
            "ordertype" | "orderType" | "price" | "limitPrice" | "cl_ord_id" | "cliOrdId"
        )
    });
    params.push((
        if spot { "cl_ord_id" } else { "cliOrdId" }.to_owned(),
        request.client_conditional_id.clone(),
    ));
    params.extend(trigger_parameters(form, order)?);
    KrakenRestCall::new(ordinary.endpoint(), Method::Post, params)
}
pub(super) fn conditional_selector(selector: &v1::ConditionalOrderSelector) -> v1::OrderSelector {
    v1::OrderSelector {
        account_scope: selector.account_scope.clone(),
        instrument: selector.instrument.clone(),
        order_id: Some(
            match selector.id.as_ref().expect("validated conditional ID") {
                v1::conditional_order_selector::Id::NativeConditionalId(id) => {
                    v1::order_selector::OrderId::ExchangeOrderId(id.clone())
                }
                v1::conditional_order_selector::Id::ClientConditionalId(id) => {
                    v1::order_selector::OrderId::ClientOrderId(id.clone())
                }
            },
        ),
    }
}
pub(super) fn edit_conditional(
    request: &v1::EditConditionalOrderRequest,
) -> Result<KrakenRestCall, Error> {
    let selector = conditional_selector(request.selector.as_ref().expect("validated selector"));
    let spot = selector
        .instrument
        .as_ref()
        .expect("validated instrument")
        .market_type
        == v1::MarketType::Spot as i32;
    let edit = request.edit.as_ref().expect("validated edit");
    if edit.price_trigger.is_some() || edit.trailing_trigger.is_some() {
        return Err(Error::Unsupported("Kraken's native edit does not change trigger kind/reference/comparator; price and size edits are supported"));
    }
    let meta = metadata(selector.instrument.as_ref().expect("validated instrument"))?;
    let mut params = selector_parameters(&selector);
    if let Some(size) = &edit.size {
        let quantity = base_quantity_value(Some(size))?;
        validate_quantity(&meta, quantity)?;
        params.push((
            if spot { "order_qty" } else { "size" }.to_owned(),
            format_venue_decimal(quantity)?,
        ));
    }
    if let Some(price) = &edit.price {
        if !crate::venue::is_decimal_grid_aligned(price, &meta.price_tick)? {
            return Err(Error::CatalogFilter("price_tick"));
        }
        params.push((
            if spot { "limit_price" } else { "limitPrice" }.to_owned(),
            format_venue_decimal(price)?,
        ));
    }
    if !spot {
        params.push(("qtyMode".to_owned(), "ABSOLUTE".to_owned()));
    }
    KrakenRestCall::new(
        if spot {
            Endpoint::SpotAmendOrder
        } else {
            Endpoint::FuturesEditOrder
        },
        Method::Post,
        params,
    )
}
pub(super) fn cancel_conditional(
    request: &v1::CancelConditionalOrderRequest,
) -> Result<KrakenRestCall, Error> {
    KrakenExecutionCodec::cancel_order(&v1::CancelOrderRequest {
        mutation: request.mutation.clone(),
        order: Some(conditional_selector(
            request.selector.as_ref().expect("validated selector"),
        )),
    })
}

pub(super) fn is_spot_conditional(kind: &str) -> bool {
    matches!(
        kind,
        "stop-loss"
            | "stop-loss-limit"
            | "take-profit"
            | "take-profit-limit"
            | "trailing-stop"
            | "trailing-stop-limit"
    )
}
pub(super) fn is_futures_conditional(kind: &str) -> bool {
    matches!(kind, "stop" | "take_profit" | "trailing_stop")
}

/// Preserve the native trailing form on selectors; all forms use the same REST route.
pub(super) fn conditional_kind(kind: &str) -> Option<i32> {
    matches!(
        kind,
        "trailing-stop" | "trailing-stop-limit" | "trailing_stop"
    )
    .then_some(v1::ConditionalOrderSelectorKind::Trailing as i32)
}
