//! Native USD-M amendments/batches and Spot lists/USD-M conditional orders.
use super::{
    BinanceEndpoint as Endpoint, BinanceExecutionCodec as Codec,
    BinanceExecutionResponseDecoder as Decoder, BinanceHttpMethod as Method, BinanceRestCall,
    BinanceRestClientError, BinanceScheduledRestClient, BinanceScheduledRestError,
};
use crate::venue::dispatch::{
    classify_venue_failure, decode_error, now_ms, plan_error, private_failure_problem,
    producer_timestamp_ms, read_failure,
};
use crate::venue::historical::source_timestamp_ms;
use crate::venue::language::{
    invalid_problem, unsupported_failure, CallScope, DispatchFailure, ExecutionCall as Call,
    ExecutionReply as Reply, MutationDispatch,
};
use crate::venue::{
    authenticated_from_slice, compare_venue_decimals, format_venue_decimal,
    multiply_venue_decimals, parse_venue_decimal,
};
use crate::RestWorkClass;
use exi_contract::{v1, ValidateContract};
use serde_json::value::RawValue;
use std::collections::BTreeMap;

type Parameters = Vec<(String, String)>;
type Row = BTreeMap<String, Box<RawValue>>;
fn json<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, DispatchFailure> {
    authenticated_from_slice(body).map_err(|e| decode_error(None, Some(&e)))
}
fn token<'a>(r: &'a Row, k: &str) -> Result<&'a RawValue, DispatchFailure> {
    r.get(k)
        .map(Box::as_ref)
        .ok_or_else(|| decode_error(None, None))
}
fn text(r: &Row, k: &str) -> Result<String, DispatchFailure> {
    serde_json::from_str(token(r, k)?.get()).map_err(|e| decode_error(None, Some(&e)))
}
fn id(r: &Row, k: &str) -> Result<String, DispatchFailure> {
    let raw = token(r, k)?;
    if raw.get().starts_with('"') {
        text(r, k)
    } else {
        serde_json::from_str::<i64>(raw.get())
            .map(|id| id.to_string())
            .map_err(|e| decode_error(None, Some(&e)))
    }
}
fn integer(r: &Row, k: &str) -> Result<i64, DispatchFailure> {
    serde_json::from_str(token(r, k)?.get()).map_err(|e| decode_error(None, Some(&e)))
}
fn parent_client_id(row: &Row, spot: bool) -> Result<Option<String>, DispatchFailure> {
    let key = if spot {
        "listClientOrderId"
    } else {
        "clientAlgoId"
    };
    row.get(key).map(|_| text(row, key)).transpose()
}
fn decimal(d: Option<&v1::ExactDecimal>) -> Result<String, v1::Problem> {
    format_venue_decimal(d.ok_or_else(|| invalid_problem("missing native financial field"))?)
        .map_err(|e| invalid_problem(&e.to_string()))
}
fn side(value: i32) -> Result<&'static str, v1::Problem> {
    match v1::OrderSide::try_from(value) {
        Ok(v1::OrderSide::Buy) => Ok("BUY"),
        Ok(v1::OrderSide::Sell) => Ok("SELL"),
        _ => Err(invalid_problem("native side is invalid")),
    }
}
fn reference(value: i32, spot: bool) -> Result<&'static str, v1::Problem> {
    match v1::TriggerReference::try_from(value) {
        Ok(v1::TriggerReference::Last) => Ok("CONTRACT_PRICE"),
        Ok(v1::TriggerReference::Mark) if !spot => Ok("MARK_PRICE"),
        _ => Err(invalid_problem(
            "Binance has no admitted native index trigger or Spot mark trigger",
        )),
    }
}
fn size(order: &v1::PlaceOrderRequest) -> Result<String, v1::Problem> {
    match order.size.as_ref().and_then(|s| s.size.as_ref()) {
        Some(v1::order_size::Size::BaseQuantity(q)) => decimal(Some(q)),
        _ => Err(invalid_problem(
            "native conditional/list quantity must be base quantity",
        )),
    }
}
fn stop_type(
    order: &v1::PlaceOrderRequest,
    trigger: &v1::PriceTrigger,
    spot: bool,
) -> Result<&'static str, v1::Problem> {
    reference(trigger.reference, spot)?;
    let stop = (order.side == v1::OrderSide::Buy as i32)
        == (trigger.comparator == v1::TriggerComparator::AtOrAbove as i32);
    let limit = order.order_type == v1::OrderType::Limit as i32;
    Ok(match (spot, stop, limit) {
        (true, true, true) => "STOP_LOSS_LIMIT",
        (true, true, false) => "STOP_LOSS",
        (true, false, true) => "TAKE_PROFIT_LIMIT",
        (true, false, false) => "TAKE_PROFIT",
        (false, true, true) => "STOP",
        (false, true, false) => "STOP_MARKET",
        (false, false, true) => "TAKE_PROFIT",
        (false, false, false) => "TAKE_PROFIT_MARKET",
    })
}
fn ordinary_parameters(order: &v1::PlaceOrderRequest) -> Result<Parameters, v1::Problem> {
    Codec::place_order(order)
        .map(|p| p.parameters().to_vec())
        .map_err(|e| invalid_problem(&e.to_string()))
}
fn prefixed_leg(
    leg: &v1::ConditionalOrderLeg,
    prefix: &str,
    include_side_size: bool,
) -> Result<Parameters, v1::Problem> {
    let order = leg
        .order
        .as_ref()
        .ok_or_else(|| invalid_problem("missing conditional leg"))?;
    let ordinary = ordinary_parameters(order)?;
    let mut params = Vec::new();
    let mut native_type = ordinary
        .iter()
        .find(|(k, _)| k == "type")
        .map(|(_, v)| v.clone())
        .ok_or_else(|| invalid_problem("missing order type"))?;
    if let Some(trigger) = &leg.trigger {
        match trigger {
            v1::conditional_order_leg::Trigger::PriceTrigger(t) => {
                native_type = stop_type(order, t, true)?.into();
                params.push((format!("{prefix}StopPrice"), decimal(t.price.as_ref())?));
            }
            v1::conditional_order_leg::Trigger::TrailingTrigger(t) => {
                reference(t.reference, true)?;
                let above = prefix == "above" || prefix.ends_with("Above");
                let below = prefix == "below" || prefix.ends_with("Below");
                if !above && !below {
                    return Err(invalid_problem(
                        "the native trailing activation direction needs an above/below list role",
                    ));
                }
                let fraction = match &t.offset {
                    Some(v1::trailing_trigger::Offset::Fraction(f)) => f,
                    _ => {
                        return Err(invalid_problem(
                            "Spot trailing delta requires a fractional offset",
                        ))
                    }
                };
                let factor = parse_venue_decimal(b"\"10000\"")
                    .map_err(|e| invalid_problem(&e.to_string()))?;
                let delta = multiply_venue_decimals(fraction, &factor)
                    .map_err(|e| invalid_problem(&e.to_string()))?;
                let text = decimal(Some(&delta))?;
                let (whole, fractional) = text.split_once('.').unwrap_or((&text, ""));
                if fractional.bytes().any(|b| b != b'0')
                    || whole.parse::<u64>().ok().is_none_or(|v| v == 0)
                {
                    return Err(invalid_problem(
                        "Spot trailing delta must be a positive integral BIPS value",
                    ));
                }
                let stop = (order.side == v1::OrderSide::Buy as i32) == above;
                native_type = match (stop, order.order_type == v1::OrderType::Limit as i32) {
                    (true, true) => "STOP_LOSS_LIMIT",
                    (true, false) => "STOP_LOSS",
                    (false, true) => "TAKE_PROFIT_LIMIT",
                    (false, false) => "TAKE_PROFIT",
                }
                .into();
                params.push((format!("{prefix}TrailingDelta"), whole.to_owned()));
                if let Some(activation) = &t.activation_price {
                    params.push((format!("{prefix}StopPrice"), decimal(Some(activation))?));
                }
            }
        }
    }
    for (name, value) in ordinary {
        let suffix = match name.as_str() {
            "type" => Some("Type"),
            "price" => Some("Price"),
            "timeInForce" => Some("TimeInForce"),
            "newClientOrderId" => Some("ClientOrderId"),
            "quantity" if include_side_size => Some("Quantity"),
            "side" if include_side_size => Some("Side"),
            "symbol" | "newOrderRespType" | "quantity" | "side" => None,
            _ => {
                return Err(invalid_problem(
                    "native linked list cannot preserve this ordinary-order setting",
                ))
            }
        };
        if let Some(suffix) = suffix {
            params.push((
                format!("{prefix}{suffix}"),
                if name == "type" {
                    native_type.clone()
                } else {
                    value
                },
            ));
        }
    }
    Ok(params)
}
fn conditional_plan(r: &v1::PlaceConditionalOrderRequest) -> Result<BinanceRestCall, v1::Problem> {
    r.validate_contract()
        .map_err(|e| invalid_problem(&e.to_string()))?;
    let scope = r.account_scope.as_ref().expect("validated scope");
    let spot = scope.wallet == v1::WalletKind::Spot as i32;
    let instrument = r.instrument.as_ref().expect("validated instrument");
    let specification = r.specification.as_ref().expect("validated specification");
    let mut params = vec![("symbol".into(), instrument.venue_symbol.clone())];
    let endpoint=match specification.form.as_ref().expect("validated form"){
        v1::conditional_order_specification::Form::Linked(group) if spot=>{
            params.push(("listClientOrderId".into(),r.client_conditional_id.clone()));params.push(("newOrderRespType".into(),"RESULT".into()));
            let order=group.legs[0].order.as_ref().expect("validated leg");
            match v1::LinkedOrderKind::try_from(group.kind){
                Ok(v1::LinkedOrderKind::Oco)=>{
                    let other=group.legs[1].order.as_ref().expect("validated leg");if order.side!=other.side||size(order)?!=size(other)?{return Err(invalid_problem("native OCO requires equal sides and quantities"));}
                    params.push(("side".into(),side(order.side)?.into()));params.push(("quantity".into(),size(order)?));params.extend(prefixed_leg(&group.legs[0],"above",false)?);params.extend(prefixed_leg(&group.legs[1],"below",false)?);Endpoint::SpotOrderListOco
                }
                Ok(v1::LinkedOrderKind::Oto)=>{
                    if group.legs[0].trigger.is_some()||order.order_type!=v1::OrderType::Limit as i32{return Err(invalid_problem("native OTO working leg must be an ordinary limit order"));}
                    params.extend(prefixed_leg(&group.legs[0],"working",true)?);params.extend(prefixed_leg(&group.legs[1],"pending",true)?);Endpoint::SpotOrderListOto
                }
                Ok(v1::LinkedOrderKind::Otoco)=>{
                    if group.legs[0].trigger.is_some()||order.order_type!=v1::OrderType::Limit as i32{return Err(invalid_problem("native OTOCO working leg must be an ordinary limit order"));}
                    let above=group.legs[1].order.as_ref().expect("leg");let below=group.legs[2].order.as_ref().expect("leg");if above.side!=below.side||size(above)?!=size(below)?{return Err(invalid_problem("native OTOCO pending OCO requires equal sides and quantities"));}
                    params.extend(prefixed_leg(&group.legs[0],"working",true)?);params.push(("pendingSide".into(),side(above.side)?.into()));params.push(("pendingQuantity".into(),size(above)?));params.extend(prefixed_leg(&group.legs[1],"pendingAbove",false)?);params.extend(prefixed_leg(&group.legs[2],"pendingBelow",false)?);Endpoint::SpotOrderListOtoco
                }
                _=>return Err(invalid_problem("unknown native linked kind")),
            }
        }
        form if !spot=>{
            if specification.triggered_legs.len()!=1{return Err(invalid_problem("native USD-M conditional orders have exactly one triggered leg"));}let leg=&specification.triggered_legs[0];if leg.trigger.is_some(){return Err(invalid_problem("a USD-M leg trigger cannot override its envelope trigger"));}
            let order=leg.order.as_ref().expect("validated leg");params.extend(ordinary_parameters(order)?.into_iter().filter(|(k,_)|k!="symbol"&&k!="newOrderRespType"&&k!="newClientOrderId"&&k!="type"));params.push(("algoType".into(),"CONDITIONAL".into()));params.push(("clientAlgoId".into(),r.client_conditional_id.clone()));
            match form{
                v1::conditional_order_specification::Form::PriceTrigger(trigger)=>{params.push(("type".into(),stop_type(order,trigger,false)?.into()));params.push(("triggerPrice".into(),decimal(trigger.price.as_ref())?));params.push(("workingType".into(),reference(trigger.reference,false)?.into()));}
                v1::conditional_order_specification::Form::TrailingTrigger(trigger)=>{
                    if order.order_type!=v1::OrderType::Market as i32{return Err(invalid_problem("USD-M trailing stops require a market leg"));}
                    let fraction=match trigger.offset.as_ref(){Some(v1::trailing_trigger::Offset::Fraction(v))=>v,_=>return Err(invalid_problem("USD-M trailing stop accepts a fractional callback, not absolute distance"))};
                    let lo=parse_venue_decimal(b"\"0.001\"").map_err(|e|invalid_problem(&e.to_string()))?;let hi=parse_venue_decimal(b"\"0.1\"").map_err(|e|invalid_problem(&e.to_string()))?;
                    if compare_venue_decimals(fraction,&lo).map_err(|e|invalid_problem(&e.to_string()))?.is_lt()||compare_venue_decimals(fraction,&hi).map_err(|e|invalid_problem(&e.to_string()))?.is_gt(){return Err(invalid_problem("native trailing callback must be 0.1–10 percent"));}
                    let factor=parse_venue_decimal(b"\"100\"").map_err(|e|invalid_problem(&e.to_string()))?;let callback=multiply_venue_decimals(fraction,&factor).map_err(|e|invalid_problem(&e.to_string()))?;
                    params.push(("type".into(),"TRAILING_STOP_MARKET".into()));params.push(("callbackRate".into(),decimal(Some(&callback))?));params.push(("workingType".into(),reference(trigger.reference,false)?.into()));if let Some(price)=&trigger.activation_price{params.push(("activatePrice".into(),decimal(Some(price))?));}
                }
                _=>return Err(invalid_problem("USD-M has no native linked-order-list form")),
            }Endpoint::FuturesAlgoOrder
        }
        _=>return Err(invalid_problem("Spot standalone price/trailing triggers need a native conditional identity separate from ordinary order IDs; use the admitted linked list forms")),
    };
    Ok(BinanceRestCall::new(
        endpoint,
        Method::Post,
        params,
        RestWorkClass::RiskIncreasingEntry,
    ))
}
fn selector_parameters(
    s: &v1::ConditionalOrderSelector,
) -> Result<(Endpoint, Parameters), v1::Problem> {
    let spot = s
        .account_scope
        .as_ref()
        .is_some_and(|s| s.wallet == v1::WalletKind::Spot as i32);
    let i = s
        .instrument
        .as_ref()
        .ok_or_else(|| invalid_problem("missing conditional instrument"))?;
    let mut params = vec![("symbol".into(), i.venue_symbol.clone())];
    match s.id.as_ref() {
        Some(v1::conditional_order_selector::Id::NativeConditionalId(id)) => {
            id.parse::<u64>().map_err(|_| {
                invalid_problem("native conditional ID must be an unsigned integer")
            })?;
            params.push((
                if spot { "orderListId" } else { "algoId" }.into(),
                id.clone(),
            ));
        }
        Some(v1::conditional_order_selector::Id::ClientConditionalId(id)) => params.push((
            if spot {
                "listClientOrderId"
            } else {
                "clientAlgoId"
            }
            .into(),
            id.clone(),
        )),
        None => return Err(invalid_problem("missing conditional ID")),
    }
    Ok((
        if spot {
            Endpoint::SpotOrderList
        } else {
            Endpoint::FuturesAlgoOrder
        },
        params,
    ))
}
pub(super) fn validate(call: &Call) -> Result<(), v1::Problem> {
    match call{
        Call::PlaceConditionalOrder(r)=>{conditional_plan(r)?;}
        Call::CancelConditionalOrder(r)=>{selector_parameters(r.selector.as_ref().ok_or_else(||invalid_problem("missing selector"))?)?;}
        Call::EditConditionalOrder(_)=>return Err(invalid_problem("Binance offers no compatible native conditional/list amendment; cancel/place is not amendment")),
        Call::EditOrder(_) => {}
        Call::PlaceBatchOrders(r)=>{if r.items.len()>5{return Err(invalid_problem("Binance native place batch has at most five items"));}for item in &r.items{ordinary_parameters(item.request.as_ref().expect("validated batch leg"))?;}}
        Call::CancelBatchOrders(r)=>{if r.items.len()>10{return Err(invalid_problem("Binance native cancel batch has at most ten items"));}let first=r.items[0].request.as_ref().and_then(|r|r.order.as_ref()).expect("validated selector");for item in &r.items{let s=item.request.as_ref().and_then(|r|r.order.as_ref()).expect("validated selector");if s.instrument!=first.instrument||std::mem::discriminant(s.order_id.as_ref().expect("validated ID"))!=std::mem::discriminant(first.order_id.as_ref().expect("validated ID")){return Err(invalid_problem("native cancel batch requires one symbol and one selector-ID kind"));}}}
        Call::EditBatchOrders(r)=>{if r.items.len()>5{return Err(invalid_problem("Binance native amend batch has at most five items"));}}
        _=>{}
    }
    Ok(())
}
fn native_refusal(
    raw: &RawValue,
    mutation: Option<MutationDispatch>,
) -> Result<Option<v1::OperationFailure>, DispatchFailure> {
    let row: Row = json(raw.get().as_bytes())?;
    let Some(code) = row.get("code") else {
        return Ok(None);
    };
    let code: i64 =
        serde_json::from_str(code.get()).map_err(|e| decode_error(mutation, Some(&e)))?;
    if code >= 0 {
        return Ok(None);
    }
    let message = text(&row, "msg")?;
    let failure = super::BinanceApiFailure::classify(
        400,
        Some(code),
        message,
        super::BinanceRestScope::Futures,
    );
    let dispatch = classify_venue_failure(
        format!("Binance API {code}: {}", failure.message),
        failure.kind,
        None,
        failure.mutation_acceptance_may_be_ambiguous(),
        mutation,
    );
    Ok(Some(read_failure(dispatch)))
}
fn batch_refusal(
    error: DispatchFailure,
    phase: v1::TransportFailurePhase,
) -> v1::BatchItemTransportRefusal {
    v1::BatchItemTransportRefusal {
        problem: Some(private_failure_problem(read_failure(error))),
        phase: phase as i32,
    }
}
fn transport_refusal(error: DispatchFailure) -> v1::BatchItemTransportRefusal {
    batch_refusal(error, v1::TransportFailurePhase::UndecodableResponse)
}
async fn batch_rows(
    client: &BinanceScheduledRestClient,
    account: &v1::AccountIdentity,
    call: BinanceRestCall,
    mutation: Option<MutationDispatch>,
    item_count: usize,
) -> Result<Vec<Box<RawValue>>, v1::BatchItemTransportRefusal> {
    let response = client.request(account, &call).await.map_err(|error| {
        let phase = match &error {
            BinanceScheduledRestError::Client(BinanceRestClientError::Transport {
                phase, ..
            }) => phase.fact_phase(),
            BinanceScheduledRestError::Authority(_)
            | BinanceScheduledRestError::Client(
                BinanceRestClientError::Request(_) | BinanceRestClientError::SystemClock,
            ) => v1::TransportFailurePhase::PreDispatchBuild,
            BinanceScheduledRestError::Client(
                BinanceRestClientError::Api(_)
                | BinanceRestClientError::InvalidResponse
                | BinanceRestClientError::ResponseTooLarge,
            ) => v1::TransportFailurePhase::UndecodableResponse,
        };
        batch_refusal(super::dispatch::binance_error(error, mutation), phase)
    })?;
    let rows: Vec<Box<RawValue>> = authenticated_from_slice(&response.body)
        .map_err(|e| transport_refusal(decode_error(mutation, Some(&e))))?;
    if rows.len() > item_count {
        return Err(transport_refusal(decode_error(mutation, None)));
    }
    Ok(rows)
}
async fn request(
    client: &BinanceScheduledRestClient,
    account: &v1::AccountIdentity,
    call: BinanceRestCall,
    mutation: Option<MutationDispatch>,
) -> Result<Vec<u8>, DispatchFailure> {
    client
        .request(account, &call)
        .await
        .map(|r| r.body)
        .map_err(|e| super::dispatch::binance_error(e, mutation))
}
async fn edit_parameters(
    client: &BinanceScheduledRestClient,
    account: &v1::AccountIdentity,
    r: &v1::EditOrderRequest,
) -> Result<Parameters, DispatchFailure> {
    let s = r.order.as_ref().expect("validated selector");
    let query = v1::GetOrderRequest {
        context: Some(v1::ReadContext {
            context: r.mutation.as_ref().and_then(|m| m.context.clone()),
            whole_account: true,
            venue_fresh: Some(true),
            ..Default::default()
        }),
        order: Some(s.clone()),
    };
    let call = Codec::get_order(&query).map_err(|e| plan_error(e.to_string(), None))?;
    let params = call.parameters().to_vec();
    let body = request(client, account, call, None).await?;
    let order = Decoder::decode_order_record(
        s.account_scope.as_ref().expect("scope"),
        s.instrument.as_ref().expect("instrument"),
        &body,
        now_ms(None)?,
    )
    .map_err(|e| decode_error(None, Some(&e)))?;
    if order.order_type != Some(v1::OrderType::Limit as i32) {
        return Err(DispatchFailure::operation(unsupported_failure(
            v1::ExecutionOperation::EditOrder,
            "native USD-M amendment supports LIMIT orders only",
        )));
    }
    let mut params = params;
    if s.account_scope
        .as_ref()
        .is_some_and(|s| s.wallet == v1::WalletKind::Spot as i32)
    {
        let desired_price = r.price.as_ref().ok_or_else(|| decode_error(None, None))?;
        let desired_quantity = r
            .quantity
            .as_ref()
            .ok_or_else(|| decode_error(None, None))?;
        let Some(v1::order_size::Size::BaseQuantity(current_quantity)) =
            order.original_size.as_ref().and_then(|s| s.size.as_ref())
        else {
            return Err(decode_error(None, None));
        };
        if compare_venue_decimals(
            desired_price,
            order
                .price
                .as_ref()
                .ok_or_else(|| decode_error(None, None))?,
        )
        .map_err(|e| decode_error(None, Some(&e)))?
            != std::cmp::Ordering::Equal
            || compare_venue_decimals(desired_quantity, current_quantity)
                .map_err(|e| decode_error(None, Some(&e)))?
                != std::cmp::Ordering::Less
        {
            return Err(DispatchFailure::operation(unsupported_failure(v1::ExecutionOperation::EditOrder,"Spot keep-priority amendment requires an unchanged price and a reduced total quantity")));
        }
        let client_id = order
            .order
            .as_ref()
            .and_then(|o| o.client_order_id.clone())
            .ok_or_else(|| decode_error(None, None))?;
        params.push(("newClientOrderId".into(), client_id));
        params.push((
            "newQty".into(),
            decimal(Some(desired_quantity)).map_err(DispatchFailure::Ambiguous)?,
        ));
        return Ok(params);
    }
    params.push((
        "side".into(),
        side(order.side.ok_or_else(|| decode_error(None, None))?)
            .map_err(DispatchFailure::Ambiguous)?
            .into(),
    ));
    params.push((
        "quantity".into(),
        decimal(r.quantity.as_ref()).map_err(DispatchFailure::Ambiguous)?,
    ));
    params.push((
        "price".into(),
        decimal(r.price.as_ref()).map_err(DispatchFailure::Ambiguous)?,
    ));
    Ok(params)
}
fn selector_matches(selector: &v1::OrderSelector, record: &v1::OrderRecord) -> bool {
    let Some(order) = &record.order else {
        return false;
    };
    if order.instrument != selector.instrument || order.account_scope != selector.account_scope {
        return false;
    }
    match &selector.order_id {
        Some(v1::order_selector::OrderId::ExchangeOrderId(id)) => {
            order.exchange_order_id.as_ref() == Some(id)
        }
        Some(v1::order_selector::OrderId::ClientOrderId(id)) => {
            order.client_order_id.as_ref() == Some(id)
        }
        None => false,
    }
}

pub(super) async fn execute(
    client: &BinanceScheduledRestClient,
    account: &v1::AccountIdentity,
    call: &Call,
    mutation: Option<MutationDispatch>,
    caller: CallScope<'_>,
) -> Result<Option<Reply>, DispatchFailure> {
    let now = now_ms(mutation)?;
    let reply = match call {
        Call::EditOrder(r) => {
            let params = edit_parameters(client, account, r).await?;
            let selector = r.order.as_ref().expect("selector");
            let spot = selector
                .account_scope
                .as_ref()
                .is_some_and(|s| s.wallet == v1::WalletKind::Spot as i32);
            let body = request(
                client,
                account,
                BinanceRestCall::new(
                    if spot {
                        Endpoint::SpotAmendKeepPriority
                    } else {
                        Endpoint::FuturesOrder
                    },
                    Method::Put,
                    params,
                    RestWorkClass::RiskIncreasingEntry,
                ),
                mutation,
            )
            .await?;
            let selector = r.order.as_ref().expect("selector");
            let order = if spot {
                Decoder::decode_amended_spot_order(
                    selector.account_scope.as_ref().expect("scope"),
                    selector.instrument.as_ref().expect("instrument"),
                    &body,
                    now,
                )
            } else {
                Decoder::decode_order_record(
                    selector.account_scope.as_ref().expect("scope"),
                    selector.instrument.as_ref().expect("instrument"),
                    &body,
                    now,
                )
            }
            .map_err(|e| decode_error(mutation, Some(&e)))?;
            if !selector_matches(selector, &order) {
                return Err(decode_error(mutation, None));
            }
            Reply::EditOrder(v1::EditOrderResult {
                outcome: Some(v1::edit_order_result::Outcome::ObservedOrder(Box::new(
                    order,
                ))),
                ..Default::default()
            })
        }
        Call::PlaceBatchOrders(r) => {
            let params = r
                .items
                .iter()
                .map(|item| {
                    ordinary_parameters(item.request.as_ref().expect("leg"))
                        .map(|p| p.into_iter().collect::<BTreeMap<_, _>>())
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(DispatchFailure::Ambiguous)?;
            let batch = serde_json::to_string(&params).map_err(|e| decode_error(None, Some(&e)))?;
            let rows = batch_rows(
                client,
                account,
                BinanceRestCall::new(
                    Endpoint::FuturesBatchOrders,
                    Method::Post,
                    vec![("batchOrders".into(), batch)],
                    RestWorkClass::RiskIncreasingEntry,
                ),
                mutation,
                r.items.len(),
            )
            .await;
            let mut results = Vec::new();
            for (index, item) in r.items.iter().enumerate() {
                let req = item.request.as_ref().expect("leg");
                let parsed = match &rows {
                    Err(refusal) => Err(refusal.clone()),
                    Ok(rows) => (|| {
                        let raw = rows
                            .get(index)
                            .ok_or_else(|| decode_error(mutation, None))?;
                        if let Some(failure) = native_refusal(raw, mutation)? {
                            return Ok(v1::PlaceOrderResult {
                                outcome: Some(v1::place_order_result::Outcome::Failure(Box::new(
                                    failure,
                                ))),
                                ..Default::default()
                            });
                        }
                        let order =
                            Decoder::decode_order_acknowledgement(req, raw.get().as_bytes(), now)
                                .map_err(|e| decode_error(mutation, Some(&e)))?;
                        if order
                            .order
                            .as_ref()
                            .and_then(|o| o.client_order_id.as_deref())
                            != Some(&req.client_order_id)
                        {
                            return Err(decode_error(mutation, None));
                        }
                        Ok(v1::PlaceOrderResult {
                            outcome: Some(v1::place_order_result::Outcome::Accepted(Box::new(
                                order,
                            ))),
                            ..Default::default()
                        })
                    })()
                    .map_err(transport_refusal),
                };
                let outcome = match parsed {
                    Ok(result) => v1::batch_place_item_result::Outcome::Result(result),
                    Err(error) => v1::batch_place_item_result::Outcome::TransportRefusal(error),
                };
                results.push(v1::BatchPlaceItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            Reply::PlaceBatchOrders(v1::PlaceBatchOrdersResult {
                outcome: Some(v1::place_batch_orders_result::Outcome::Batch(
                    v1::BatchPlaceSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results: results,
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            })
        }
        Call::CancelBatchOrders(r) => {
            let first = r.items[0]
                .request
                .as_ref()
                .and_then(|r| r.order.as_ref())
                .expect("selector");
            let native = matches!(
                first.order_id,
                Some(v1::order_selector::OrderId::ExchangeOrderId(_))
            );
            let mut ids = Vec::new();
            for item in &r.items {
                let selector = item
                    .request
                    .as_ref()
                    .and_then(|r| r.order.as_ref())
                    .expect("selector");
                let value = match selector.order_id.as_ref().expect("id") {
                    v1::order_selector::OrderId::ExchangeOrderId(id) => serde_json::Value::Number(
                        id.parse::<u64>()
                            .map_err(|_| plan_error("invalid native order ID".into(), None))?
                            .into(),
                    ),
                    v1::order_selector::OrderId::ClientOrderId(id) => {
                        serde_json::Value::String(id.clone())
                    }
                };
                ids.push(value);
            }
            let params = vec![
                (
                    "symbol".into(),
                    first
                        .instrument
                        .as_ref()
                        .expect("instrument")
                        .venue_symbol
                        .clone(),
                ),
                (
                    if native {
                        "orderIdList"
                    } else {
                        "origClientOrderIdList"
                    }
                    .into(),
                    serde_json::to_string(&ids).map_err(|e| decode_error(None, Some(&e)))?,
                ),
            ];
            let rows = batch_rows(
                client,
                account,
                BinanceRestCall::new(
                    Endpoint::FuturesBatchOrders,
                    Method::Delete,
                    params,
                    RestWorkClass::CancelRiskReduction,
                ),
                mutation,
                r.items.len(),
            )
            .await;
            let mut results = Vec::new();
            for (index, item) in r.items.iter().enumerate() {
                let req = item.request.as_ref().expect("leg");
                let parsed = match &rows {
                    Err(refusal) => Err(refusal.clone()),
                    Ok(rows) => (|| {
                        let raw = rows
                            .get(index)
                            .ok_or_else(|| decode_error(mutation, None))?;
                        if let Some(failure) = native_refusal(raw, mutation)? {
                            return Ok(v1::CancelOrderResult {
                                outcome: Some(v1::cancel_order_result::Outcome::Failure(failure)),
                                ..Default::default()
                            });
                        }
                        let canceled = Decoder::decode_cancel_order(req, raw.get().as_bytes(), now)
                            .map_err(|e| decode_error(mutation, Some(&e)))?;
                        if canceled.order.as_ref().is_none_or(|record| {
                            !selector_matches(req.order.as_ref().expect("selector"), record)
                        }) {
                            return Err(decode_error(mutation, None));
                        }
                        Ok(v1::CancelOrderResult {
                            outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                                canceled,
                            ))),
                            ..Default::default()
                        })
                    })()
                    .map_err(transport_refusal),
                };
                let outcome = match parsed {
                    Ok(result) => v1::batch_cancel_item_result::Outcome::Result(result),
                    Err(error) => v1::batch_cancel_item_result::Outcome::TransportRefusal(error),
                };
                results.push(v1::BatchCancelItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            Reply::CancelBatchOrders(v1::CancelBatchOrdersResult {
                outcome: Some(v1::cancel_batch_orders_result::Outcome::Batch(
                    v1::BatchCancelSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results: results,
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            })
        }
        Call::EditBatchOrders(r) => {
            let plan = async {
                let mut params = Vec::new();
                for item in &r.items {
                    if caller.deadline_elapsed() {
                        return Err(crate::venue::dispatch::caller_deadline_failure());
                    }
                    params.push(
                        edit_parameters(client, account, item.request.as_ref().expect("leg"))
                            .await?
                            .into_iter()
                            .collect::<BTreeMap<_, _>>(),
                    );
                }
                let batch =
                    serde_json::to_string(&params).map_err(|e| decode_error(None, Some(&e)))?;
                Ok(BinanceRestCall::new(
                    Endpoint::FuturesBatchOrders,
                    Method::Put,
                    vec![("batchOrders".into(), batch)],
                    RestWorkClass::RiskIncreasingEntry,
                ))
            }
            .await;
            let rows = match plan {
                Ok(plan) => batch_rows(client, account, plan, mutation, r.items.len()).await,
                Err(error) => Err(batch_refusal(
                    error,
                    v1::TransportFailurePhase::PreDispatchBuild,
                )),
            };
            let mut results = Vec::new();
            for (index, item) in r.items.iter().enumerate() {
                let req = item.request.as_ref().expect("leg");
                let parsed = match &rows {
                    Err(refusal) => Err(refusal.clone()),
                    Ok(rows) => (|| {
                        let raw = rows
                            .get(index)
                            .ok_or_else(|| decode_error(mutation, None))?;
                        if let Some(failure) = native_refusal(raw, mutation)? {
                            return Ok(v1::EditOrderResult {
                                outcome: Some(v1::edit_order_result::Outcome::Failure(Box::new(
                                    failure,
                                ))),
                                ..Default::default()
                            });
                        }
                        let selector = req.order.as_ref().expect("selector");
                        let order = Decoder::decode_order_record(
                            selector.account_scope.as_ref().expect("scope"),
                            selector.instrument.as_ref().expect("instrument"),
                            raw.get().as_bytes(),
                            now,
                        )
                        .map_err(|e| decode_error(mutation, Some(&e)))?;
                        if !selector_matches(selector, &order) {
                            return Err(decode_error(mutation, None));
                        }
                        Ok(v1::EditOrderResult {
                            outcome: Some(v1::edit_order_result::Outcome::ObservedOrder(Box::new(
                                order,
                            ))),
                            ..Default::default()
                        })
                    })()
                    .map_err(transport_refusal),
                };
                let outcome = match parsed {
                    Ok(result) => v1::batch_edit_item_result::Outcome::Result(result),
                    Err(error) => v1::batch_edit_item_result::Outcome::TransportRefusal(error),
                };
                results.push(v1::BatchEditItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(outcome),
                });
            }
            Reply::EditBatchOrders(v1::EditBatchOrdersResult {
                outcome: Some(v1::edit_batch_orders_result::Outcome::Batch(
                    v1::BatchEditSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results: results,
                        native_batch_id: None,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            })
        }
        Call::PlaceConditionalOrder(r) => {
            let plan = conditional_plan(r).map_err(DispatchFailure::Ambiguous)?;
            let spot = plan.scope() == super::BinanceRestScope::Spot;
            let body = request(client, account, plan, mutation).await?;
            let record = conditional_record(
                r.account_scope.as_ref().expect("scope"),
                r.instrument.as_ref().expect("instrument"),
                &body,
                now,
                spot,
            )?;
            let row: Row = json(&body)?;
            if record.parent_client_conditional_id.as_deref() != Some(&r.client_conditional_id) {
                return Err(decode_error(mutation, None));
            }
            let mut identity_reads = Vec::new();
            let mut refused_rows = Vec::new();
            if let Some(reports) = row.get("orderReports") {
                let reports: Vec<Box<RawValue>> = json(reports.get().as_bytes())?;
                for report in reports {
                    match Decoder::decode_order_record(
                        r.account_scope.as_ref().expect("scope"),
                        r.instrument.as_ref().expect("instrument"),
                        report.get().as_bytes(),
                        now,
                    ) {
                        Ok(order) => identity_reads.push(v1::GetOrderResult {
                            outcome: Some(v1::get_order_result::Outcome::Order(Box::new(order))),
                            ..Default::default()
                        }),
                        Err(error) => refused_rows.push(crate::venue::dispatch::row_refusal(
                            report.get().to_owned(),
                            &error.to_string(),
                        )),
                    }
                }
            }
            Reply::PlaceConditionalOrder(v1::PlaceConditionalOrderResult {
                outcome: Some(v1::place_conditional_order_result::Outcome::Acknowledged(
                    v1::ConditionalOrderAcknowledgement {
                        selector: record.selector,
                        native_status: record.native_status,
                        child_orders: record.child_orders,
                        observed_at: record.observed_at,
                        source_time: record.source_time,
                        venue_assigns_child_client_ids: Some(!spot),
                        parent_client_conditional_id: record.parent_client_conditional_id,
                    },
                )),
                identity_reads,
                refused_rows,
                ..Default::default()
            })
        }
        Call::CancelConditionalOrder(r) => {
            let selector = r.selector.as_ref().expect("selector");
            let (endpoint, params) =
                selector_parameters(selector).map_err(DispatchFailure::Ambiguous)?;
            let spot = endpoint == Endpoint::SpotOrderList;
            let body = request(
                client,
                account,
                BinanceRestCall::new(
                    endpoint,
                    Method::Delete,
                    params,
                    RestWorkClass::CancelRiskReduction,
                ),
                mutation,
            )
            .await?;
            let row: Row = json(&body)?;
            let native = id(&row, if spot { "orderListId" } else { "algoId" })?;
            if let Some(v1::conditional_order_selector::Id::NativeConditionalId(expected)) =
                &selector.id
            {
                if &native != expected {
                    return Err(decode_error(mutation, None));
                }
            }
            if let Some(v1::conditional_order_selector::Id::ClientConditionalId(expected)) =
                &selector.id
            {
                if text(
                    &row,
                    if spot {
                        "listClientOrderId"
                    } else {
                        "clientAlgoId"
                    },
                )? != *expected
                {
                    return Err(decode_error(mutation, None));
                }
            }
            let record = if spot {
                Some(conditional_record(
                    selector.account_scope.as_ref().expect("scope"),
                    selector.instrument.as_ref().expect("instrument"),
                    &body,
                    now,
                    true,
                )?)
            } else {
                None
            };
            Reply::CancelConditionalOrder(v1::CancelConditionalOrderResult {
                outcome: Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(
                    v1::ConditionalOrderAcknowledgement {
                        selector: Some(v1::ConditionalOrderSelector {
                            id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                                native,
                            )),
                            ..selector.clone()
                        }),
                        native_status: row
                            .get(if spot {
                                "listOrderStatus"
                            } else {
                                "algoStatus"
                            })
                            .map(|_| {
                                text(
                                    &row,
                                    if spot {
                                        "listOrderStatus"
                                    } else {
                                        "algoStatus"
                                    },
                                )
                            })
                            .transpose()?,
                        child_orders: record
                            .as_ref()
                            .map(|r| r.child_orders.clone())
                            .unwrap_or_default(),
                        observed_at: Some(producer_timestamp_ms(now)),
                        source_time: record.and_then(|r| r.source_time),
                        venue_assigns_child_client_ids: Some(!spot),
                        parent_client_conditional_id: parent_client_id(&row, spot)?,
                    },
                )),
            })
        }
        _ => return Ok(None),
    };
    Ok(Some(reply))
}

pub(super) fn conditional_record(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    body: &[u8],
    now: i64,
    spot: bool,
) -> Result<v1::ConditionalOrderRecord, DispatchFailure> {
    let row: Row = json(body)?;
    if text(&row, "symbol")? != instrument.venue_symbol {
        return Err(decode_error(None, None));
    }
    let native = id(&row, if spot { "orderListId" } else { "algoId" })?;
    let mut children = Vec::new();
    if spot {
        if let Some(raw) = row.get("orders") {
            let rows: Vec<Row> = json(raw.get().as_bytes())?;
            for child in rows {
                if text(&child, "symbol")? != instrument.venue_symbol {
                    return Err(decode_error(None, None));
                }
                children.push(v1::OrderReference {
                    account_scope: Some(scope.clone()),
                    instrument: Some(instrument.clone()),
                    client_order_id: Some(text(&child, "clientOrderId")?),
                    exchange_order_id: Some(id(&child, "orderId")?),
                });
            }
        }
    } else if let Some(raw) = row.get("actualOrderId") {
        let actual: serde_json::Value = json(raw.get().as_bytes())?;
        children.extend(
            super::response::algo_child_order(scope, instrument, &actual)
                .map_err(|e| decode_error(None, Some(&e)))?,
        );
    }
    let source_key = if spot {
        "transactionTime"
    } else if row.contains_key("updateTime") {
        "updateTime"
    } else {
        "createTime"
    };
    let source_time = row
        .get(source_key)
        .map(|_| integer(&row, source_key).map(source_timestamp_ms))
        .transpose()?;
    let record = v1::ConditionalOrderRecord {
        selector: Some(v1::ConditionalOrderSelector {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                native,
            )),
            kind: if !spot
                && row
                    .get("orderType")
                    .map(|_| text(&row, "orderType"))
                    .transpose()?
                    .as_deref()
                    == Some("TRAILING_STOP_MARKET")
            {
                Some(v1::ConditionalOrderSelectorKind::Trailing as i32)
            } else {
                None
            },
        }),
        specification: None,
        native_status: row
            .get(if spot {
                "listOrderStatus"
            } else {
                "algoStatus"
            })
            .map(|_| {
                text(
                    &row,
                    if spot {
                        "listOrderStatus"
                    } else {
                        "algoStatus"
                    },
                )
            })
            .transpose()?,
        child_orders: children,
        observed_at: Some(producer_timestamp_ms(now)),
        source_time,
        parent_client_conditional_id: parent_client_id(&row, spot)?,
    };
    record
        .validate_contract()
        .map_err(|e| decode_error(None, Some(&e)))?;
    Ok(record)
}
