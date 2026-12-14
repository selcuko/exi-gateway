use super::private_session::BinancePrivateSessionKind;
use super::response::{
    algo_child_order, decimal, instrument_identity, order_record, order_side,
    source_transaction_timestamp, BinanceResponseDecodeError, OrderWire,
};
use crate::clock::{epoch_ms_now, ExiClockError};
use crate::venue::authenticated_from_slice;
use crate::venue::is_zero_decimal;
use crate::venue::{multiply_venue_decimals, WireToken};
use crate::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};
use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BinancePrivateStreamDecodeError {
    #[error("invalid Binance private-stream JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error(
        "invalid Binance private-stream JSON: {source}; null or absent required text keys: {}",
        key_labels(.keys)
    )]
    SpotEvent {
        keys: Vec<&'static str>,
        source: serde_json::Error,
    },
    #[error("Binance private-stream frame omitted event type")]
    MissingEventType,
    #[error("Binance private-stream event {event_type:?} is not valid for {session:?}")]
    UnexpectedEvent {
        session: BinancePrivateSessionKind,
        event_type: String,
    },
    #[error("Binance private-stream timestamp must be nonnegative")]
    InvalidTimestamp,
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    Response(#[from] BinanceResponseDecodeError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

pub struct BinancePrivateFrameDecoder;

impl BinancePrivateFrameDecoder {
    pub fn decode(
        session: BinancePrivateSessionKind,
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
    ) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
        let document: Value = authenticated_from_slice(body)?;
        let event = document.get("event").unwrap_or(&document);
        let event_type = event
            .get("e")
            .and_then(Value::as_str)
            .ok_or(BinancePrivateStreamDecodeError::MissingEventType)?;
        if !session_accepts_event(session, event_type) {
            return Err(BinancePrivateStreamDecodeError::UnexpectedEvent {
                session,
                event_type: event_type.to_owned(),
            });
        }
        match event_type {
            "executionReport" => decode_spot_execution(scope, event),
            "ORDER_TRADE_UPDATE" => decode_futures_execution(scope, event),
            "balanceUpdate" => decode_balance_update(session, event),
            "outboundAccountPosition" => decode_spot_account_position(event),
            "ACCOUNT_UPDATE" => decode_futures_account_update(session, event),
            "listStatus" => decode_list_status(scope, event),
            "ALGO_UPDATE" => decode_algo_update(scope, event),
            "externalLockUpdate" => decode_external_lock(event),
            "ACCOUNT_CONFIG_UPDATE" | "MARGIN_CALL" | "TRADE_LITE" => {
                // These notices do not state a complete admitted position or fill.
                // The existing bounded source repair reads the authoritative facts.
                Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
                    Vec::new(),
                    true,
                )))
            }
            "eventStreamTerminated" => {
                let event: ExpiredWire = serde_json::from_value(event.clone())?;
                Ok(PrivateFrameOutcome::SessionInvalidated {
                    source_timestamp: source_event_timestamp(event.event_time)?,
                })
            }
            "listenKeyExpired" => {
                let event: ExpiredWire = serde_json::from_value(event.clone())?;
                Ok(PrivateFrameOutcome::SessionInvalidated {
                    source_timestamp: source_event_timestamp(event.event_time)?,
                })
            }
            _ => Err(BinancePrivateStreamDecodeError::UnexpectedEvent {
                session,
                event_type: event_type.to_owned(),
            }),
        }
    }
}

/// One Spot user-data event's typed parse. A refusal names, as fixed labels,
/// the event's required text keys that are null or absent, so a rejection is
/// traceable without the frame's text. `X[].k` is key `k` of an element of
/// array `X`.
fn spot_event<T: DeserializeOwned>(
    value: &Value,
    required_text: &[&'static str],
) -> Result<T, BinancePrivateStreamDecodeError> {
    serde_json::from_value(value.clone()).map_err(|source| {
        let unstated = |item: &Value, key: &str| item.get(key).is_none_or(Value::is_null);
        BinancePrivateStreamDecodeError::SpotEvent {
            keys: required_text
                .iter()
                .copied()
                .filter(|label| match label.split_once("[].") {
                    Some((array, key)) => value
                        .get(array)
                        .and_then(Value::as_array)
                        .is_some_and(|items| items.iter().any(|item| unstated(item, key))),
                    None => unstated(value, label),
                })
                .collect(),
            source,
        }
    })
}

fn key_labels(keys: &[&str]) -> String {
    if keys.is_empty() {
        "none".to_owned()
    } else {
        keys.join(", ")
    }
}

/// One Binance spot execution event yields the execution fact and the order fact
/// it reports. They are separate payloads because the contract keeps a fill's
/// economics apart from the order's cumulative state.
fn decode_spot_execution(
    scope: &v1::ExecutionAccountScope,
    value: &Value,
) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
    let wire: SpotExecutionWire = spot_event(value, SpotExecutionWire::REQUIRED_TEXT)?;
    let market = v1::MarketType::Spot;
    let instrument = instrument_identity(market, &wire.symbol);
    let client_order_id =
        original_client_order_id(&wire).unwrap_or_else(|| wire.client_order_id.clone());
    let exchange_order_id = wire.order_id.to_string();
    let event_time = source_event_timestamp(wire.event_time)?;
    let observed_at_ms = epoch_ms_now()?;
    let fee_stated = wire.commission.is_some()
        && wire
            .commission_asset
            .as_deref()
            .is_some_and(|value| !value.is_empty());
    let mut frame =
        DecodedPrivateFrame::events(Vec::new(), wire.execution_type == "TRADE" && !fee_stated);
    if wire.execution_type == "TRADE" && fee_stated {
        frame.push(
            spot_fill(&wire, &instrument, &client_order_id, &exchange_order_id).and_then(|fill| {
                decoded_event(
                    market,
                    event_time.clone(),
                    format!("fill:spot:{exchange_order_id}:{}", fill.trade_id),
                    v1::private_event_payload::Payload::Fill(Box::new(fill)),
                )
            }),
        );
    }
    frame.push(
        order_record(
            scope,
            &instrument,
            Some(client_order_id),
            spot_order_wire(&wire),
            observed_at_ms,
            Some(event_time.clone()),
        )
        .map_err(BinancePrivateStreamDecodeError::from)
        .and_then(|order| {
            decoded_event(
                market,
                event_time,
                format!(
                    "order:spot:{exchange_order_id}:{}:{}:{}",
                    wire.execution_type, wire.order_status, wire.transact_time
                ),
                v1::private_event_payload::Payload::Order(Box::new(order)),
            )
        }),
    );
    Ok(PrivateFrameOutcome::Data(frame))
}

/// One Binance futures order update yields the execution fact and the order fact
/// it reports, exactly as the spot execution event does.
fn decode_futures_execution(
    scope: &v1::ExecutionAccountScope,
    value: &Value,
) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
    let wire: FuturesExecutionWire = serde_json::from_value(value.clone())?;
    let order = &wire.order;
    let market = v1::MarketType::Futures;
    let instrument = instrument_identity(market, &order.symbol);
    let client_order_id = order.client_order_id.clone();
    let exchange_order_id = order.order_id.to_string();
    let event_time = source_event_timestamp(wire.event_time)?;
    let observed_at_ms = epoch_ms_now()?;
    let is_fill = order.execution_type == "TRADE"
        || (order.execution_type == "CALCULATED"
            && !is_zero_decimal(&decimal("o.l", &order.filled_quantity)?));
    let fee_stated = order.commission.is_some()
        && order
            .commission_asset
            .as_deref()
            .is_some_and(|value| !value.is_empty());
    let mut frame = DecodedPrivateFrame::events(Vec::new(), is_fill && !fee_stated);
    if is_fill && fee_stated {
        frame.push(
            futures_fill(order, &instrument, &client_order_id, &exchange_order_id).and_then(
                |fill| {
                    decoded_event(
                        market,
                        event_time.clone(),
                        format!("fill:futures:{exchange_order_id}:{}", fill.trade_id),
                        v1::private_event_payload::Payload::Fill(Box::new(fill)),
                    )
                },
            ),
        );
    }
    frame.push(futures_order_wire(order).and_then(|order_wire| {
        let record = order_record(
            scope,
            &instrument,
            Some(client_order_id),
            order_wire,
            observed_at_ms,
            Some(event_time.clone()),
        )?;
        decoded_event(
            market,
            event_time,
            format!(
                "order:futures:{exchange_order_id}:{}:{}:{}",
                order.execution_type, order.order_status, order.transact_time
            ),
            v1::private_event_payload::Payload::Order(Box::new(record)),
        )
    }));
    Ok(PrivateFrameOutcome::Data(frame))
}

/// The venue's own order object in the same shape a query response returns.
fn spot_order_wire(wire: &SpotExecutionWire) -> OrderWire {
    OrderWire {
        symbol: wire.symbol.clone(),
        order_id: WireToken::from_i64(wire.order_id),
        client_order_id: wire.client_order_id.clone(),
        orig_client_order_id: original_client_order_id(wire),
        status: Some(wire.order_status.clone()),
        side: Some(wire.side.clone()),
        order_type: Some(wire.order_type.clone()),
        price: wire.order_price.clone(),
        orig_qty: wire.order_quantity.clone(),
        executed_qty: wire.cumulative_filled_quantity.clone(),
        cummulative_quote_qty: wire.cumulative_quote_quantity.clone(),
        cum_quote: None,
        time_in_force: wire.time_in_force.clone(),
        good_till_date: None,
        update_time: Some(wire.transact_time),
        transact_time: Some(wire.transact_time),
        time: None,
        position_side: None,
        reduce_only: false,
        derived_cumulative_quote: None,
    }
}

/// The venue's own order object in the same shape a query response returns.
///
/// Binance states no cumulative quote quantity for a futures order, and its
/// average price may be rounded, so filled quantity × average price is not
/// exact. The quote is derived only for an order with nothing filled: zero.
fn futures_order_wire(
    wire: &FuturesOrderWire,
) -> Result<OrderWire, BinancePrivateStreamDecodeError> {
    let derived_cumulative_quote = match wire.cumulative_filled_quantity.as_deref() {
        Some(filled) => {
            let filled = decimal("o.z", filled)?;
            is_zero_decimal(&filled).then_some(filled)
        }
        None => None,
    };
    Ok(OrderWire {
        symbol: wire.symbol.clone(),
        order_id: WireToken::from_i64(wire.order_id),
        client_order_id: wire.client_order_id.clone(),
        orig_client_order_id: None,
        status: Some(wire.order_status.clone()),
        side: Some(wire.side.clone()),
        order_type: Some(wire.order_type.clone()),
        price: wire.order_price.clone(),
        orig_qty: wire.order_quantity.clone(),
        executed_qty: wire.cumulative_filled_quantity.clone(),
        cummulative_quote_qty: None,
        cum_quote: None,
        time_in_force: wire.time_in_force.clone(),
        good_till_date: wire.good_till_date,
        update_time: Some(wire.transact_time),
        transact_time: Some(wire.transact_time),
        time: None,
        position_side: wire.position_side.clone(),
        reduce_only: wire.reduce_only,
        derived_cumulative_quote,
    })
}

fn spot_fill(
    wire: &SpotExecutionWire,
    instrument: &v1::InstrumentIdentity,
    client_order_id: &str,
    exchange_order_id: &str,
) -> Result<v1::FillRecord, BinancePrivateStreamDecodeError> {
    let price = decimal("L", &wire.fill_price)?;
    let quantity = decimal("l", &wire.filled_quantity)?;
    let quote_quantity = match wire.last_quote_quantity.as_deref() {
        Some(value) => (decimal("Y", value)?, v1::ValueOrigin::Venue),
        None => (
            multiply_venue_decimals(&price, &quantity).map_err(BinanceResponseDecodeError::from)?,
            v1::ValueOrigin::Derived,
        ),
    };
    let mut fill = fill_record(
        instrument,
        client_order_id,
        exchange_order_id,
        wire.trade_id,
        &wire.side,
        price,
        quantity,
        quote_quantity,
        wire.commission.as_deref(),
        wire.commission_asset.as_deref(),
        wire.is_maker,
        wire.transact_time,
    )?;
    fill.native_execution_type = Some(wire.execution_type.clone());
    Ok(fill)
}

fn futures_fill(
    wire: &FuturesOrderWire,
    instrument: &v1::InstrumentIdentity,
    client_order_id: &str,
    exchange_order_id: &str,
) -> Result<v1::FillRecord, BinancePrivateStreamDecodeError> {
    let price = decimal("o.L", &wire.fill_price)?;
    let quantity = decimal("o.l", &wire.filled_quantity)?;
    // ORDER_TRADE_UPDATE states no quote quantity for the fill.
    let quote_quantity = (
        multiply_venue_decimals(&price, &quantity).map_err(BinanceResponseDecodeError::from)?,
        v1::ValueOrigin::Derived,
    );
    let mut fill = fill_record(
        instrument,
        client_order_id,
        exchange_order_id,
        wire.trade_id,
        &wire.side,
        price,
        quantity,
        quote_quantity,
        wire.commission.as_deref(),
        wire.commission_asset.as_deref(),
        wire.is_maker,
        wire.transact_time,
    )?;
    fill.native_execution_type = Some(wire.execution_type.clone());
    fill.forced_cause = super::response::forced_cause(&wire.client_order_id);
    fill.position_side = wire
        .position_side
        .as_deref()
        .map(|side| super::response::position_side(side).map(|side| side as i32))
        .transpose()?;
    Ok(fill)
}

#[allow(clippy::too_many_arguments)]
fn fill_record(
    instrument: &v1::InstrumentIdentity,
    client_order_id: &str,
    exchange_order_id: &str,
    trade_id: Option<i64>,
    side: &str,
    price: v1::ExactDecimal,
    quantity: v1::ExactDecimal,
    (quote_quantity, quote_quantity_origin): (v1::ExactDecimal, v1::ValueOrigin),
    commission: Option<&str>,
    commission_asset: Option<&str>,
    is_maker: Option<bool>,
    transact_time: i64,
) -> Result<v1::FillRecord, BinancePrivateStreamDecodeError> {
    let fill = v1::FillRecord {
        instrument: Some(instrument.clone()),
        client_order_id: client_order_id.to_owned(),
        exchange_order_id: exchange_order_id.to_owned(),
        trade_id: trade_id
            .ok_or(BinanceResponseDecodeError::Missing("t"))?
            .to_string(),
        side: order_side(side)? as i32,
        price: Some(price),
        quantity: Some(quantity),
        quote_quantity: Some(quote_quantity),
        quote_quantity_origin: quote_quantity_origin as i32,
        commission: Some(decimal(
            "n",
            commission.ok_or(BinanceResponseDecodeError::Missing("n"))?,
        )?),
        commission_asset: commission_asset
            .filter(|asset| !asset.is_empty())
            .ok_or(BinanceResponseDecodeError::Missing("N"))?
            .to_owned(),
        is_maker,
        is_maker_origin: is_maker.map(|_| v1::ValueOrigin::Venue as i32),
        transact_time: Some(source_transaction_timestamp(transact_time)?),
        rebate: None,
        rebate_asset: None,
        realized_pnl: None,
        realized_pnl_asset: None,

        namespace: None,
        native_execution_type: None,
        forced_cause: None,
        position_side: None,
    };
    fill.validate_contract()?;
    Ok(fill)
}

/// The cancelled order's own client ID, stated only on a cancel's event.
fn original_client_order_id(wire: &SpotExecutionWire) -> Option<String> {
    wire.original_client_order_id
        .clone()
        .filter(|value| !value.is_empty())
}

fn decode_balance_update(
    session: BinancePrivateSessionKind,
    value: &Value,
) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
    let wire: BalanceUpdateWire = spot_event(value, BalanceUpdateWire::REQUIRED_TEXT)?;
    let wallet = session.wallet();
    one_event(
        v1::MarketType::Spot,
        wire.event_time,
        format!(
            "balance:{}:{}:{}",
            wallet_name(wallet),
            wire.asset,
            wire.clear_time
        ),
        v1::private_event_payload::Payload::BalanceUpdate(v1::PrivateBalanceUpdate {
            wallet: wallet as i32,
            asset: wire.asset,
            patch: Some(v1::PrivateBalancePatch {
                free: Some(decimal("d", &wire.balance_delta)?),
                values_are_deltas: true,
                source_time: Some(source_transaction_timestamp(wire.clear_time)?),
                ..Default::default()
            }),
        }),
    )
}

fn decode_spot_account_position(
    value: &Value,
) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
    let wire: AccountPositionWire = spot_event(value, AccountPositionWire::REQUIRED_TEXT)?;
    let source_timestamp = source_event_timestamp(wire.event_time)?;
    let mut frame = DecodedPrivateFrame::events(Vec::with_capacity(wire.balances.len()), false);
    for (index, balance) in wire.balances.into_iter().enumerate() {
        frame.push(spot_account_balance(
            &source_timestamp,
            wire.update_time,
            index,
            balance,
        ));
    }
    Ok(PrivateFrameOutcome::Data(frame))
}

fn spot_account_balance(
    source_timestamp: &v1::Timestamp,
    update_time: i64,
    index: usize,
    balance: AccountPositionBalanceWire,
) -> Result<DecodedPrivateEvent, BinancePrivateStreamDecodeError> {
    decoded_event(
        v1::MarketType::Spot,
        source_timestamp.clone(),
        format!("balance:spot:{}:{update_time}:{index}", balance.asset),
        v1::private_event_payload::Payload::BalanceUpdate(v1::PrivateBalanceUpdate {
            wallet: v1::WalletKind::Spot as i32,
            patch: Some(v1::PrivateBalancePatch {
                free: Some(decimal("B.f", &balance.free)?),
                locked: Some(decimal("B.l", &balance.locked)?),
                source_time: Some(source_transaction_timestamp(update_time)?),
                ..Default::default()
            }),
            asset: balance.asset,
        }),
    )
}

fn decode_futures_account_update(
    session: BinancePrivateSessionKind,
    value: &Value,
) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
    let wire: FuturesAccountUpdateWire = serde_json::from_value(value.clone())?;
    let wallet = session.wallet();
    let source_timestamp = source_event_timestamp(wire.event_time)?;
    let mut frame = DecodedPrivateFrame::events(Vec::new(), false);
    for (index, balance) in wire.account.balances.into_iter().enumerate() {
        frame.push(futures_account_balance(
            wallet,
            &source_timestamp,
            wire.transact_time,
            index,
            balance,
        ));
    }
    for position in wire.account.positions {
        frame.push(futures_account_position(
            &source_timestamp,
            wire.transact_time,
            position,
        ));
    }
    Ok(PrivateFrameOutcome::Data(frame))
}

fn futures_account_balance(
    wallet: v1::WalletKind,
    source_timestamp: &v1::Timestamp,
    transact_time: i64,
    index: usize,
    balance: FuturesBalanceWire,
) -> Result<DecodedPrivateEvent, BinancePrivateStreamDecodeError> {
    decoded_event(
        v1::MarketType::Futures,
        source_timestamp.clone(),
        format!(
            "balance:{}:{}:{transact_time}:{index}",
            wallet_name(wallet),
            balance.asset
        ),
        v1::private_event_payload::Payload::BalanceUpdate(v1::PrivateBalanceUpdate {
            wallet: wallet as i32,
            patch: Some(v1::PrivateBalancePatch {
                wallet_balance: Some(decimal("a.B.wb", &balance.wallet_balance)?),
                source_time: Some(source_transaction_timestamp(transact_time)?),
                ..Default::default()
            }),
            asset: balance.asset,
        }),
    )
}

fn futures_account_position(
    source_timestamp: &v1::Timestamp,
    transact_time: i64,
    position: Value,
) -> Result<DecodedPrivateEvent, BinancePrivateStreamDecodeError> {
    let position: FuturesPositionWire = serde_json::from_value(position)?;
    let side = match position.position_side.as_str() {
        "BOTH" => v1::PositionSide::OneWay,
        "LONG" => v1::PositionSide::Long,
        "SHORT" => v1::PositionSide::Short,
        _ => {
            return Err(ContractValidationError::InvalidValue {
                field: "account_update.position.ps",
            }
            .into())
        }
    };
    let margin_mode = match position.margin_type.as_str() {
        "cross" => v1::MarginMode::Cross,
        "isolated" => v1::MarginMode::Isolated,
        _ => {
            return Err(ContractValidationError::InvalidValue {
                field: "account_update.position.mt",
            }
            .into())
        }
    };
    decoded_event(
        v1::MarketType::Futures,
        source_timestamp.clone(),
        format!(
            "position:{}:{}:{transact_time}",
            position.symbol, position.position_side
        ),
        v1::private_event_payload::Payload::PositionPatch(v1::PrivatePositionPatch {
            instrument: Some(instrument_identity(
                v1::MarketType::Futures,
                &position.symbol,
            )),
            position_side: side as i32,
            quantity: Some(decimal("a.P.pa", &position.quantity)?),
            entry_price: Some(decimal("a.P.ep", &position.entry_price)?),
            unrealized_pnl: Some(decimal("a.P.up", &position.unrealized_pnl)?),
            margin_mode: Some(margin_mode as i32),
            update_time: Some(source_transaction_timestamp(transact_time)?),
            ..Default::default()
        }),
    )
}

fn one_event(
    market: v1::MarketType,
    source_event_time_ms: i64,
    venue_event_id: String,
    payload: v1::private_event_payload::Payload,
) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
    Ok(data(
        vec![decoded_event(
            market,
            source_event_timestamp(source_event_time_ms)?,
            venue_event_id,
            payload,
        )?],
        false,
    ))
}

fn data(
    events: Vec<DecodedPrivateEvent>,
    requires_snapshot_reconciliation: bool,
) -> PrivateFrameOutcome {
    PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
        events,
        requires_snapshot_reconciliation,
    ))
}

fn decoded_event(
    market_type: v1::MarketType,
    source_timestamp: v1::Timestamp,
    venue_event_id: String,
    payload: v1::private_event_payload::Payload,
) -> Result<DecodedPrivateEvent, BinancePrivateStreamDecodeError> {
    let payload = v1::PrivateEventPayload {
        payload: Some(payload),
    };
    payload.validate_contract()?;
    Ok(DecodedPrivateEvent {
        market_type,
        source_timestamp,
        source_sequence: None,
        venue_event_id,
        payload,
    })
}

fn source_event_timestamp(epoch_ms: i64) -> Result<v1::Timestamp, BinancePrivateStreamDecodeError> {
    if epoch_ms < 0 {
        return Err(BinancePrivateStreamDecodeError::InvalidTimestamp);
    }
    Ok(v1::Timestamp {
        epoch_value: epoch_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    })
}

const fn wallet_name(wallet: v1::WalletKind) -> &'static str {
    match wallet {
        v1::WalletKind::Spot => "spot",
        v1::WalletKind::Futures => "futures",
        v1::WalletKind::CrossMargin => "cross-margin",
        v1::WalletKind::Unified => "unified",
        v1::WalletKind::Funding => "funding",
        v1::WalletKind::Unspecified => "unspecified",
    }
}

fn session_accepts_event(session: BinancePrivateSessionKind, event_type: &str) -> bool {
    match session {
        BinancePrivateSessionKind::SpotWsApi => matches!(
            event_type,
            "executionReport"
                | "balanceUpdate"
                | "outboundAccountPosition"
                | "listStatus"
                | "externalLockUpdate"
                | "eventStreamTerminated"
        ),
        BinancePrivateSessionKind::FuturesListenKey => {
            matches!(
                event_type,
                "ORDER_TRADE_UPDATE"
                    | "ACCOUNT_UPDATE"
                    | "listenKeyExpired"
                    | "ALGO_UPDATE"
                    | "ACCOUNT_CONFIG_UPDATE"
                    | "MARGIN_CALL"
                    | "TRADE_LITE"
            )
        }
    }
}

#[derive(Debug, Deserialize)]
struct SpotExecutionWire {
    #[serde(rename = "E")]
    event_time: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "c")]
    client_order_id: String,
    // On cancels Binance moves the ORDER's id to C; c is the cancel request's id.
    // Binance states an empty C as "" or as null.
    #[serde(rename = "C", default)]
    original_client_order_id: Option<String>,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "o")]
    order_type: String,
    #[serde(rename = "f", default)]
    time_in_force: Option<String>,
    #[serde(rename = "q", default)]
    order_quantity: Option<String>,
    #[serde(rename = "p", default)]
    order_price: Option<String>,
    #[serde(rename = "x")]
    execution_type: String,
    #[serde(rename = "X")]
    order_status: String,
    #[serde(rename = "i")]
    order_id: i64,
    #[serde(rename = "l")]
    filled_quantity: String,
    #[serde(rename = "z", default)]
    cumulative_filled_quantity: Option<String>,
    #[serde(rename = "L")]
    fill_price: String,
    #[serde(rename = "Y", default)]
    last_quote_quantity: Option<String>,
    #[serde(rename = "Z", default)]
    cumulative_quote_quantity: Option<String>,
    #[serde(rename = "n", default)]
    commission: Option<String>,
    #[serde(rename = "N", default)]
    commission_asset: Option<String>,
    #[serde(rename = "T")]
    transact_time: i64,
    #[serde(rename = "t", default)]
    trade_id: Option<i64>,
    #[serde(rename = "m", default)]
    is_maker: Option<bool>,
}

impl SpotExecutionWire {
    /// The text keys its parse requires.
    const REQUIRED_TEXT: &'static [&'static str] = &["s", "c", "S", "o", "x", "X", "l", "L"];
}

#[derive(Debug, Deserialize)]
struct FuturesExecutionWire {
    #[serde(rename = "E")]
    event_time: i64,
    #[serde(rename = "o")]
    order: FuturesOrderWire,
}

#[derive(Debug, Deserialize)]
struct FuturesOrderWire {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "c")]
    client_order_id: String,
    #[serde(rename = "S")]
    side: String,
    #[serde(rename = "o")]
    order_type: String,
    #[serde(rename = "f", default)]
    time_in_force: Option<String>,
    #[serde(rename = "q", default)]
    order_quantity: Option<String>,
    #[serde(rename = "p", default)]
    order_price: Option<String>,
    #[serde(rename = "x")]
    execution_type: String,
    #[serde(rename = "X")]
    order_status: String,
    #[serde(rename = "i")]
    order_id: i64,
    #[serde(rename = "l")]
    filled_quantity: String,
    #[serde(rename = "z", default)]
    cumulative_filled_quantity: Option<String>,
    #[serde(rename = "L")]
    fill_price: String,
    #[serde(rename = "n", default)]
    commission: Option<String>,
    #[serde(rename = "N", default)]
    commission_asset: Option<String>,
    #[serde(rename = "T")]
    transact_time: i64,
    #[serde(rename = "t", default)]
    trade_id: Option<i64>,
    #[serde(rename = "m", default)]
    is_maker: Option<bool>,
    #[serde(rename = "ps", default)]
    position_side: Option<String>,
    #[serde(rename = "R", default)]
    reduce_only: bool,
    #[serde(rename = "gtd", default)]
    good_till_date: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct BalanceUpdateWire {
    #[serde(rename = "E")]
    event_time: i64,
    #[serde(rename = "a")]
    asset: String,
    #[serde(rename = "d")]
    balance_delta: String,
    #[serde(rename = "T")]
    clear_time: i64,
}

impl BalanceUpdateWire {
    /// The text keys its parse requires.
    const REQUIRED_TEXT: &'static [&'static str] = &["a", "d"];
}

#[derive(Debug, Deserialize)]
struct AccountPositionWire {
    #[serde(rename = "E")]
    event_time: i64,
    #[serde(rename = "u")]
    update_time: i64,
    #[serde(rename = "B")]
    balances: Vec<AccountPositionBalanceWire>,
}

impl AccountPositionWire {
    /// The text keys its parse requires.
    const REQUIRED_TEXT: &'static [&'static str] = &["B[].a", "B[].f", "B[].l"];
}

#[derive(Debug, Deserialize)]
struct AccountPositionBalanceWire {
    #[serde(rename = "a")]
    asset: String,
    #[serde(rename = "f")]
    free: String,
    #[serde(rename = "l")]
    locked: String,
}

#[derive(Debug, Deserialize)]
struct FuturesAccountUpdateWire {
    #[serde(rename = "E")]
    event_time: i64,
    #[serde(rename = "T")]
    transact_time: i64,
    #[serde(rename = "a")]
    account: FuturesAccountWire,
}

#[derive(Debug, Deserialize)]
struct FuturesAccountWire {
    #[serde(rename = "B", default)]
    balances: Vec<FuturesBalanceWire>,
    #[serde(rename = "P", default)]
    positions: Vec<Value>,
}

#[derive(Debug, Deserialize)]
struct FuturesBalanceWire {
    #[serde(rename = "a")]
    asset: String,
    #[serde(rename = "wb")]
    wallet_balance: String,
}

#[derive(Debug, Deserialize)]
struct FuturesPositionWire {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "pa")]
    quantity: String,
    #[serde(rename = "ep")]
    entry_price: String,
    #[serde(rename = "up")]
    unrealized_pnl: String,
    #[serde(rename = "mt")]
    margin_type: String,
    #[serde(rename = "ps")]
    position_side: String,
}

#[derive(Debug, Deserialize)]
struct ExpiredWire {
    #[serde(rename = "E")]
    event_time: i64,
}

#[derive(Deserialize)]
struct ListStatusWire {
    #[serde(rename = "E")]
    event_time: i64,
    #[serde(rename = "T")]
    transaction_time: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "g")]
    native_id: u64,
    // The list's client order id is optional: Binance's FIX ListStatus marks
    // the list identifiers optional, and an event that states none still names
    // the native list and every child order.
    #[serde(rename = "C", default)]
    client_id: Option<String>,
    #[serde(rename = "L")]
    status: String,
    #[serde(rename = "O")]
    orders: Vec<ListChildWire>,
}
impl ListStatusWire {
    /// The text keys its parse requires.
    const REQUIRED_TEXT: &'static [&'static str] = &["s", "L", "O[].s", "O[].c"];
}
#[derive(Deserialize)]
struct ListChildWire {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "i")]
    order_id: u64,
    #[serde(rename = "c")]
    client_id: String,
}
fn decode_list_status(
    scope: &v1::ExecutionAccountScope,
    value: &Value,
) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
    let wire: ListStatusWire = spot_event(value, ListStatusWire::REQUIRED_TEXT)?;
    let instrument = instrument_identity(v1::MarketType::Spot, &wire.symbol);
    let client_id = wire.client_id.filter(|id| !id.is_empty());
    let mut children = Vec::new();
    for child in wire.orders {
        if child.symbol != wire.symbol {
            return Err(
                BinanceResponseDecodeError::Missing("listStatus child symbol disagrees").into(),
            );
        }
        children.push(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            client_order_id: Some(child.client_id),
            exchange_order_id: Some(child.order_id.to_string()),
        });
    }
    let selector_id = match &client_id {
        Some(id) => v1::conditional_order_selector::Id::ClientConditionalId(id.clone()),
        None => v1::conditional_order_selector::Id::NativeConditionalId(wire.native_id.to_string()),
    };
    let record = v1::ConditionalOrderRecord {
        selector: Some(v1::ConditionalOrderSelector {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument),
            id: Some(selector_id),
            kind: None,
        }),
        specification: None,
        native_status: Some(wire.status),
        child_orders: children,
        observed_at: Some(crate::clock::producer_timestamp_now()?),
        source_time: Some(source_event_timestamp(wire.transaction_time)?),
        parent_client_conditional_id: client_id,
    };
    one_event(
        v1::MarketType::Spot,
        wire.event_time,
        format!(
            "conditional:spot:{}:{}",
            wire.native_id, wire.transaction_time
        ),
        v1::private_event_payload::Payload::ConditionalOrder(Box::new(record)),
    )
}
#[derive(Deserialize)]
struct AlgoUpdateWire {
    #[serde(rename = "E")]
    event_time: i64,
    #[serde(rename = "T")]
    transaction_time: i64,
    #[serde(rename = "o")]
    order: AlgoOrderWire,
}
#[derive(Deserialize)]
struct AlgoOrderWire {
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "aid")]
    native_id: u64,
    #[serde(rename = "caid")]
    client_id: String,
    #[serde(rename = "o", default)]
    order_type: Option<String>,
    #[serde(rename = "X")]
    status: String,
    #[serde(rename = "ai", default)]
    child_id: Option<Value>,
}
fn decode_algo_update(
    scope: &v1::ExecutionAccountScope,
    value: &Value,
) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
    let wire: AlgoUpdateWire = serde_json::from_value(value.clone())?;
    let instrument = instrument_identity(v1::MarketType::Futures, &wire.order.symbol);
    let children = wire
        .order
        .child_id
        .as_ref()
        .map(|id| algo_child_order(scope, &instrument, id))
        .transpose()?
        .flatten()
        .into_iter()
        .collect();
    let record = v1::ConditionalOrderRecord {
        selector: Some(v1::ConditionalOrderSelector {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument),
            id: Some(v1::conditional_order_selector::Id::ClientConditionalId(
                wire.order.client_id.clone(),
            )),
            kind: wire
                .order
                .order_type
                .as_deref()
                .filter(|order_type| *order_type == "TRAILING_STOP_MARKET")
                .map(|_| v1::ConditionalOrderSelectorKind::Trailing as i32),
        }),
        specification: None,
        native_status: Some(wire.order.status.clone()),
        child_orders: children,
        observed_at: Some(crate::clock::producer_timestamp_now()?),
        source_time: Some(source_event_timestamp(wire.transaction_time)?),
        parent_client_conditional_id: Some(wire.order.client_id),
    };
    one_event(
        v1::MarketType::Futures,
        wire.event_time,
        format!(
            "conditional:futures:{}:{}:{}",
            wire.order.native_id, wire.transaction_time, wire.order.status
        ),
        v1::private_event_payload::Payload::ConditionalOrder(Box::new(record)),
    )
}
fn decode_external_lock(
    value: &Value,
) -> Result<PrivateFrameOutcome, BinancePrivateStreamDecodeError> {
    let wire: BalanceUpdateWire = spot_event(value, BalanceUpdateWire::REQUIRED_TEXT)?;
    one_event(
        v1::MarketType::Spot,
        wire.event_time,
        format!("external-lock:spot:{}:{}", wire.asset, wire.clear_time),
        v1::private_event_payload::Payload::BalanceUpdate(v1::PrivateBalanceUpdate {
            wallet: v1::WalletKind::Spot as i32,
            asset: wire.asset,
            patch: Some(v1::PrivateBalancePatch {
                locked: Some(decimal("d", &wire.balance_delta)?),
                values_are_deltas: true,
                source_time: Some(source_transaction_timestamp(wire.clear_time)?),
                ..Default::default()
            }),
        }),
    )
}
