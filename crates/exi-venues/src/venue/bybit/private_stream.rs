use super::response::{
    client_order_id, decimal, execution_is_fill, fill_record, i64_stringish, instrument_identity,
    native_execution_entry, negate_decimal, object, optional_decimal, optional_stringish,
    order_position_side, order_state, position_record, required_array, side, string, stringish,
    timestamp, unified_balance, BybitResponseDecodeError,
};
use crate::clock::{epoch_ms_now, ExiClockError};
use crate::namespaces::Namespaces;
use crate::venue::{authenticated_from_slice, is_zero_decimal, OrderProvenance, VenueDecimalError};
use crate::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};
use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};
use serde_json::{Map, Value};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BybitPrivateStreamDecodeError {
    #[error("invalid Bybit private-stream JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Bybit private-stream frame omitted required field {0}")]
    Missing(&'static str),
    #[error("Bybit private-stream topic {0:?} is unsupported")]
    UnsupportedTopic(String),
    #[error("Bybit private-stream field {field} contains invalid value {value:?}")]
    InvalidValue { field: &'static str, value: String },
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    Response(#[from] BybitResponseDecodeError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

pub struct BybitPrivateFrameDecoder;

impl BybitPrivateFrameDecoder {
    pub fn decode(
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
        namespaces: &Namespaces,
    ) -> Result<PrivateFrameOutcome, BybitPrivateStreamDecodeError> {
        let document: Value = authenticated_from_slice(body)?;
        let root = object(&document, "root")?;
        let native_topic = string(root, "topic")?;
        let topic = native_topic.split('.').next().unwrap_or(native_topic);
        if native_topic.contains('.')
            && !matches!(
                native_topic,
                "order.spot"
                    | "order.linear"
                    | "execution.spot"
                    | "execution.linear"
                    | "position.linear"
            )
        {
            return Err(BybitPrivateStreamDecodeError::UnsupportedTopic(
                native_topic.into(),
            ));
        }
        if !matches!(topic, "order" | "execution" | "wallet" | "position") {
            return Err(BybitPrivateStreamDecodeError::UnsupportedTopic(
                topic.to_owned(),
            ));
        }
        let creation_time_ms = i64_stringish(root, "creationTime")?;
        let rows = required_array(root, "data")?;
        // Each row is its own fact: a row that does not decode is rejected
        // alone and the others still apply.
        let mut frame = DecodedPrivateFrame::events(Vec::new(), false);
        for row in rows {
            let row = match object(row, "data[]") {
                Ok(row) => row,
                Err(error) => {
                    frame.rejected.push(error.to_string());
                    continue;
                }
            };
            if let Some((_, expected_category)) = native_topic.rsplit_once('.') {
                if row.get("category").and_then(Value::as_str) != Some(expected_category) {
                    frame
                        .rejected
                        .push("Bybit row category disagrees with its categorized topic".into());
                    continue;
                }
            }
            match topic {
                "order" => {
                    frame.push(decode_order(scope, row, creation_time_ms));
                    match optional_stringish(row, "stopOrderType") {
                        Ok(Some(kind)) if !kind.is_empty() && kind != "UNKNOWN" => {
                            frame.push(decode_conditional(scope, row, creation_time_ms));
                        }
                        Ok(_) => {}
                        Err(error) => frame.rejected.push(error.to_string()),
                    }
                }
                "execution" => frame.push(decode_execution(row, creation_time_ms, namespaces)),
                "wallet" => {
                    if let Err(error) = decode_wallet(row, creation_time_ms, &mut frame) {
                        frame.rejected.push(error.to_string());
                    }
                }
                "position" => frame.push(decode_position(row, creation_time_ms)),
                _ => unreachable!("topic allowlist checked before row decoding"),
            }
        }
        Ok(PrivateFrameOutcome::Data(frame))
    }
}

/// A Bybit order-topic row reports the order's own state and cumulative
/// quantities, which is the order fact and nothing else.
///
/// The row's own order type, side and price are the caller's request shape,
/// which the exchange's stream reports without the execution constraint a limit
/// order's contract shape also requires, so the fact carries the venue's state
/// and quantities alone.
fn decode_order(
    scope: &v1::ExecutionAccountScope,
    row: &Map<String, Value>,
    creation_time_ms: i64,
) -> Result<DecodedPrivateEvent, BybitPrivateStreamDecodeError> {
    let market_type = market_type(row)?;
    let exchange_order_id = stringish(row, "orderId")?;
    let updated_time_ms = i64_stringish(row, "updatedTime")?;
    let venue_status = string(row, "orderStatus")?;
    let state = order_state(venue_status)?;
    let venue_cumulative_filled_quantity = decimal(row, "cumExecQty")?;
    let cumulative_quote_quantity = optional_decimal(row, "cumExecValue")?;
    let (position_side, position_side_origin) = order_position_side(market_type as i32, row)?;
    let mut record = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument_identity(market_type, string(row, "symbol")?)),
            client_order_id: client_order_id(row)?,
            exchange_order_id: Some(exchange_order_id.clone()),
        }),
        executed_quantity: Some(venue_cumulative_filled_quantity.clone()),
        cumulative_quote_quantity_origin: cumulative_quote_quantity
            .is_some()
            .then_some(v1::ValueOrigin::Venue as i32),
        cumulative_quote_quantity,
        position_side,
        position_side_origin,
        source_time: Some(timestamp(
            updated_time_ms,
            v1::TimestampKind::SourceTransaction,
        )?),
        ..Default::default()
    };
    OrderProvenance::new(
        state,
        venue_status,
        timestamp(epoch_ms_now()?, v1::TimestampKind::Producer)?,
    )
    .with_venue_cumulative_filled_quantity(venue_cumulative_filled_quantity)
    .with_terminal_at(timestamp(updated_time_ms, v1::TimestampKind::SourceEvent)?)
    .apply(&mut record)?;
    decoded_event(
        market_type,
        creation_time_ms,
        optional_sequence(row)?,
        format!("order:{exchange_order_id}:{venue_status}:{updated_time_ms}"),
        v1::private_event_payload::Payload::Order(Box::new(record)),
    )
}

/// A Bybit execution-topic row is one execution fact. The order's cumulative
/// state stays in the order-topic fact.
fn decode_execution(
    row: &Map<String, Value>,
    creation_time_ms: i64,
    namespaces: &Namespaces,
) -> Result<DecodedPrivateEvent, BybitPrivateStreamDecodeError> {
    let market_type = market_type(row)?;
    let trade_id = stringish(row, "execId")?;
    let instrument = instrument_identity(market_type, string(row, "symbol")?);
    let (identity, payload) = if execution_is_fill(row)? {
        (
            format!("fill:{trade_id}"),
            v1::private_event_payload::Payload::Fill(Box::new(fill_record(row, instrument)?)),
        )
    } else {
        (
            format!("execution:{trade_id}"),
            v1::private_event_payload::Payload::NativeExecutionEntry(
                native_execution_entry(row, instrument, namespaces)?.into(),
            ),
        )
    };
    decoded_event(
        market_type,
        creation_time_ms,
        optional_sequence(row)?,
        identity,
        payload,
    )
}

/// Each coin of a wallet row is its own balance event.
fn decode_wallet(
    row: &Map<String, Value>,
    creation_time_ms: i64,
    frame: &mut DecodedPrivateFrame,
) -> Result<(), BybitPrivateStreamDecodeError> {
    if string(row, "accountType")? != "UNIFIED" {
        return Err(BybitPrivateStreamDecodeError::InvalidValue {
            field: "accountType",
            value: string(row, "accountType")?.to_owned(),
        });
    }
    for coin in required_array(row, "coin")? {
        frame.push(decode_wallet_coin(coin, creation_time_ms));
    }
    Ok(())
}

fn decode_wallet_coin(
    coin: &Value,
    creation_time_ms: i64,
) -> Result<DecodedPrivateEvent, BybitPrivateStreamDecodeError> {
    let coin = object(coin, "data[].coin[]")?;
    let asset = string(coin, "coin")?.to_owned();
    let balance = unified_balance(coin)?;
    decoded_event(
        v1::MarketType::Spot,
        creation_time_ms,
        None,
        format!("wallet:{asset}:{creation_time_ms}"),
        v1::private_event_payload::Payload::BalanceUpdate(v1::PrivateBalanceUpdate {
            wallet: v1::WalletKind::Unified as i32,
            asset,
            patch: Some(v1::PrivateBalancePatch {
                wallet_balance: balance.wallet_balance,
                equity: balance.equity,
                borrowed: balance.borrowed,
                interest: balance.interest,
                unrealized_profit: balance.unrealized_profit,
                locked: balance.locked,
                spot_borrow: balance.spot_borrow,
                source_time: Some(timestamp(creation_time_ms, v1::TimestampKind::SourceEvent)?),
                ..Default::default()
            }),
        }),
    )
}

fn decode_position(
    row: &Map<String, Value>,
    creation_time_ms: i64,
) -> Result<DecodedPrivateEvent, BybitPrivateStreamDecodeError> {
    let market_type = market_type(row)?;
    if market_type != v1::MarketType::Futures {
        return Err(BybitPrivateStreamDecodeError::InvalidValue {
            field: "category",
            value: string(row, "category")?.to_owned(),
        });
    }
    let size = decimal(row, "size")?;
    let quantity = if is_zero_decimal(&size) {
        size
    } else {
        match side(string(row, "side")?)? {
            v1::OrderSide::Buy => size,
            v1::OrderSide::Sell => negate_decimal(row, "size")?,
            v1::OrderSide::Unspecified => unreachable!(),
        }
    };
    let symbol = string(row, "symbol")?;
    let position = position_record(row, instrument_identity(market_type, symbol), quantity)?;
    let updated_time_ms = i64_stringish(row, "updatedTime")?;
    let index = stringish(row, "positionIdx")?;
    decoded_event(
        market_type,
        creation_time_ms,
        optional_sequence(row)?,
        format!("position:{symbol}:{index}:{updated_time_ms}"),
        v1::private_event_payload::Payload::PositionUpdate(v1::PrivatePositionUpdate {
            position: Some(position),
        }),
    )
}

fn decoded_event(
    market_type: v1::MarketType,
    source_event_time_ms: i64,
    source_sequence: Option<u64>,
    venue_event_id: String,
    payload: v1::private_event_payload::Payload,
) -> Result<DecodedPrivateEvent, BybitPrivateStreamDecodeError> {
    let payload = v1::PrivateEventPayload {
        payload: Some(payload),
    };
    payload.validate_contract()?;
    Ok(DecodedPrivateEvent {
        market_type,
        source_timestamp: timestamp(source_event_time_ms, v1::TimestampKind::SourceEvent)?,
        source_sequence,
        venue_event_id,
        payload,
    })
}

fn market_type(row: &Map<String, Value>) -> Result<v1::MarketType, BybitPrivateStreamDecodeError> {
    match string(row, "category")? {
        "spot" => Ok(v1::MarketType::Spot),
        "linear" => Ok(v1::MarketType::Futures),
        value => Err(BybitPrivateStreamDecodeError::InvalidValue {
            field: "category",
            value: value.to_owned(),
        }),
    }
}

fn optional_sequence(
    row: &Map<String, Value>,
) -> Result<Option<u64>, BybitPrivateStreamDecodeError> {
    optional_stringish(row, "seq")?
        .filter(|value| !value.is_empty())
        .map(|value| {
            value
                .parse::<u64>()
                .map_err(|_| BybitPrivateStreamDecodeError::InvalidValue {
                    field: "seq",
                    value,
                })
        })
        .transpose()
}

fn decode_conditional(
    scope: &v1::ExecutionAccountScope,
    row: &Map<String, Value>,
    creation_time_ms: i64,
) -> Result<DecodedPrivateEvent, BybitPrivateStreamDecodeError> {
    let market = market_type(row)?;
    let i = instrument_identity(market, string(row, "symbol")?);
    let mut record = super::account_history::conditional_record(scope, &i, row, epoch_ms_now()?)?;
    let native_id = stringish(row, "orderId")?;
    if let Some(link) = record.parent_client_conditional_id.clone() {
        if let Some(selector) = &mut record.selector {
            selector.id = Some(v1::conditional_order_selector::Id::ClientConditionalId(
                link,
            ));
        }
    }
    let updated = i64_stringish(row, "updatedTime")?;
    decoded_event(
        market,
        creation_time_ms,
        optional_sequence(row)?,
        format!(
            "conditional:{native_id}:{}:{updated}",
            string(row, "orderStatus")?
        ),
        v1::private_event_payload::Payload::ConditionalOrder(Box::new(record)),
    )
}
