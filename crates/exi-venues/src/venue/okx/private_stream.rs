use super::catalog::{instrument_for_native, OkxCatalogError, OkxInstrument};
use super::response::{
    decimal_is_zero, decimal_token, derived_cumulative_quote, execution_liquidity,
    optional_bool_text, order_constraint, order_position_side, order_size, order_state, order_type,
    position_record, position_side, side, signed_fill_fee_fields, timestamp, OkxResponseError,
};
use crate::clock::{epoch_ms_now, ExiClockError};
use crate::venue::{
    authenticated_from_slice, compare_venue_decimals, multiply_venue_decimals, OrderProvenance,
    VenueDecimalError, VenueOrderState,
};
use crate::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};
use exi_contract::v1;
use exi_contract::{format_instrument_id, ContractValidationError, ValidateContract};
use serde_json::{Map, Value};
use std::cmp::Ordering;
use std::collections::{BTreeSet, VecDeque};
use thiserror::Error;

const MAX_DEDUPLICATION_KEYS: usize = 16_384;
type PrivateFillFeeFacts = (
    v1::ExactDecimal,
    Option<String>,
    Option<v1::ExactDecimal>,
    Option<String>,
);

#[derive(Debug, Error)]
pub enum OkxPrivateStreamDecodeError {
    #[error("invalid OKX private-stream JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("OKX private-stream frame omitted {0}")]
    Missing(&'static str),
    #[error("OKX private-stream channel is unsupported: {0}")]
    UnsupportedChannel(String),
    #[error("OKX private-stream field {field} contains unsupported value {value}")]
    Unsupported { field: &'static str, value: String },
    #[error("OKX private-stream fee sign disagrees with its asset")]
    InvalidFee,
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Response(#[from] OkxResponseError),
    #[error(transparent)]
    Catalog(#[from] OkxCatalogError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

#[derive(Debug)]
pub struct OkxPrivateFrameDecoder {
    expected_account_uid: String,
    deduplication_order: VecDeque<String>,
    deduplication_keys: BTreeSet<String>,
}

impl OkxPrivateFrameDecoder {
    #[must_use]
    pub fn new(expected_account_uid: String) -> Self {
        Self {
            expected_account_uid,
            deduplication_order: VecDeque::new(),
            deduplication_keys: BTreeSet::new(),
        }
    }

    pub fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
    ) -> Result<PrivateFrameOutcome, OkxPrivateStreamDecodeError> {
        let document: Value = authenticated_from_slice(body)?;
        let root = object(&document, "root")?;
        if root.contains_key("event") {
            return Err(OkxPrivateStreamDecodeError::UnsupportedChannel(
                "control-frame".to_owned(),
            ));
        }
        let argument = object(field(root, "arg")?, "arg")?;
        let account_uid = required_nonempty(argument, "uid")?;
        if account_uid != self.expected_account_uid {
            return Err(OkxPrivateStreamDecodeError::Unsupported {
                field: "arg.uid",
                value: account_uid.to_owned(),
            });
        }
        let channel = text(argument, "channel")?;
        let rows = array(root, "data")?;
        // Each row is its own fact: a row that does not decode is rejected
        // alone and the others still apply.
        let mut frame = DecodedPrivateFrame::events(Vec::new(), false);
        match channel {
            "orders" => self.decode_orders(scope, rows, &mut frame),
            "account" => decode_account(rows, &mut frame),
            "positions" => decode_positions(rows, &mut frame),
            "orders-algo" | "algo-advance" => {
                let timestamp_field = if channel == "orders-algo" {
                    "uTime"
                } else {
                    "pTime"
                };
                for value in rows {
                    let decoded: Result<DecodedPrivateEvent, OkxPrivateStreamDecodeError> =
                        (|| {
                            let row = object(value, "data[]")?;
                            let mut scoped = row.clone();
                            let native_type = text(argument, "instType")?;
                            if row
                                .get("instType")
                                .and_then(Value::as_str)
                                .is_some_and(|v| v != native_type)
                            {
                                return Err(OkxPrivateStreamDecodeError::Missing(
                                    "matching business instrument type",
                                ));
                            }
                            scoped.insert(
                                "instType".to_owned(),
                                Value::String(native_type.to_owned()),
                            );
                            let record = super::account_history::conditional_record(
                                scope,
                                None,
                                &scoped,
                                epoch_ms_now()?,
                                Some(timestamp(
                                    integer_text(row, timestamp_field)?,
                                    v1::TimestampKind::SourceEvent,
                                )),
                            )
                            .map_err(|e| {
                                OkxPrivateStreamDecodeError::Unsupported {
                                    field: "algo row",
                                    value: super::orders::error_problem(e).detail,
                                }
                            })?;
                            let source_time = record
                                .source_time
                                .clone()
                                .ok_or(OkxPrivateStreamDecodeError::Missing("algo source time"))?;
                            let market = v1::MarketType::try_from(
                                record
                                    .selector
                                    .as_ref()
                                    .and_then(|s| s.instrument.as_ref())
                                    .ok_or(OkxPrivateStreamDecodeError::Missing("algo instrument"))?
                                    .market_type,
                            )
                            .map_err(|_| OkxPrivateStreamDecodeError::Missing("algo market"))?;
                            let native_id = required_nonempty(row, "algoId")?;
                            let event_id = format!(
                                "algo:{native_id}:{}:{}",
                                source_time.epoch_value,
                                record.native_status.as_deref().unwrap_or("")
                            );
                            Ok(DecodedPrivateEvent {
                                market_type: market,
                                source_timestamp: source_time,
                                source_sequence: None,
                                venue_event_id: event_id,
                                payload: v1::PrivateEventPayload {
                                    payload: Some(
                                        v1::private_event_payload::Payload::ConditionalOrder(
                                            Box::new(record),
                                        ),
                                    ),
                                },
                            })
                        })();
                    frame.push(decoded);
                }
            }
            value => {
                return Err(OkxPrivateStreamDecodeError::UnsupportedChannel(
                    value.to_owned(),
                ))
            }
        }
        Ok(PrivateFrameOutcome::Data(frame))
    }

    fn decode_orders(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        rows: &[Value],
        frame: &mut DecodedPrivateFrame,
    ) {
        for value in rows {
            let decoded = object(value, "data[]").and_then(|row| decode_order(scope, row));
            let decoded = match decoded {
                Ok(decoded) => decoded,
                Err(error) => {
                    frame.rejected.push(error.to_string());
                    continue;
                }
            };
            if decoded
                .deduplication_key
                .as_ref()
                .is_some_and(|key| self.deduplication_keys.contains(key))
            {
                continue;
            }
            if let Some(key) = decoded.deduplication_key {
                self.remember(key);
            }
            frame.events.extend(decoded.fill);
            frame.push(decoded.order);
        }
    }

    fn remember(&mut self, key: String) {
        if !self.deduplication_keys.insert(key.clone()) {
            return;
        }
        self.deduplication_order.push_back(key);
        while self.deduplication_order.len() > MAX_DEDUPLICATION_KEYS {
            if let Some(evicted) = self.deduplication_order.pop_front() {
                self.deduplication_keys.remove(&evicted);
            }
        }
    }
}

/// One decoded `orders` row: the fill it carries, if any, and its order.
struct DecodedOrderRow {
    fill: Option<DecodedPrivateEvent>,
    order: Result<DecodedPrivateEvent, OkxPrivateStreamDecodeError>,
    deduplication_key: Option<String>,
}

/// One OKX order row reports the order's state and, when the row carries an
/// execution, that execution's own economics. They become two facts: the fill
/// and the order. The fill reads only the row's identity, position side and
/// execution fields, so an order EXI cannot otherwise express, such as a Spot
/// market order that names no `tgtCcy`, is refused on its own beside its fill.
/// An order placed without a client order id, such as one from OKX's app,
/// states an empty `clOrdId`; its fill is foreign.
fn decode_order(
    scope: &v1::ExecutionAccountScope,
    row: &Map<String, Value>,
) -> Result<DecodedOrderRow, OkxPrivateStreamDecodeError> {
    let (market_type, mapping, instrument) = instrument(row)?;
    let exchange_order_id = required_nonempty(row, "ordId")?.to_owned();
    let client_order_id = optional_nonempty(row, "clOrdId")?.map(ToOwned::to_owned);
    let trade_id = optional_nonempty(row, "tradeId")?.map(ToOwned::to_owned);
    let wire_fill_quantity = optional_decimal(row, "fillSz")?;
    let has_fill = wire_fill_quantity
        .as_ref()
        .is_some_and(|value| !decimal_is_zero(value));
    if has_fill && trade_id.is_none() {
        return Err(OkxPrivateStreamDecodeError::Missing("tradeId"));
    }
    let filled_quantity = match wire_fill_quantity {
        Some(quantity) => mapping.base_quantity(&quantity)?,
        None => zero()?,
    };
    let fill_price = if has_fill {
        Some(required_positive_decimal(row, "fillPx")?)
    } else {
        None
    };
    let (commission, commission_asset, rebate, rebate_asset) = current_fill_fee(row, has_fill)?;
    let (realized_pnl, realized_pnl_asset) = if market_type == v1::MarketType::Futures && has_fill {
        (
            Some(decimal_token(required_nonempty(row, "fillPnl")?)?),
            Some(
                mapping
                    .settlement_asset
                    .clone()
                    .ok_or(OkxPrivateStreamDecodeError::Missing("settlement_asset"))?,
            ),
        )
    } else {
        (None, None)
    };
    let position_side =
        order_position_side(market_type as i32, optional_nonempty(row, "posSide")?)?;
    if let Some((side, _)) = position_side {
        if side != v1::PositionSide::OneWay {
            return Err(OkxPrivateStreamDecodeError::Unsupported {
                field: "posSide",
                value: text(row, "posSide")?.to_owned(),
            });
        }
    }
    let mut fill_event = None;
    if has_fill {
        let transact_time_ms = integer_text(row, "fillTime")?;
        let price = fill_price.clone().expect("a fill reports its price");
        let quantity = filled_quantity.clone();
        // OKX states no quote quantity for a fill.
        let quote_quantity = multiply_venue_decimals(&price, &quantity)?;
        let is_maker = optional_nonempty(row, "execType")?
            .map(execution_liquidity)
            .transpose()?;
        let fill = v1::FillRecord {
            quote_quantity_origin: v1::ValueOrigin::Derived as i32,
            instrument: Some(instrument.clone()),
            client_order_id: client_order_id.clone().unwrap_or_default(),
            exchange_order_id: exchange_order_id.clone(),
            trade_id: trade_id.clone().expect("a fill reports its trade id"),
            side: side(text(row, "side")?)? as i32,
            price: Some(price),
            quantity: Some(quantity),
            quote_quantity: Some(quote_quantity),
            commission: Some(commission),
            commission_asset: commission_asset
                .clone()
                .ok_or(OkxPrivateStreamDecodeError::Missing("fillFeeCcy"))?,
            is_maker,
            is_maker_origin: is_maker.map(|_| v1::ValueOrigin::Venue as i32),
            transact_time: Some(timestamp(
                transact_time_ms,
                v1::TimestampKind::SourceTransaction,
            )),
            rebate,
            rebate_asset,
            realized_pnl,
            realized_pnl_asset,

            namespace: client_order_id.is_none().then(|| "foreign".to_owned()),
            native_execution_type: None,
            forced_cause: None,
            position_side: None,
        };
        fill.validate_contract()?;
        fill_event = Some(decoded_event(
            market_type,
            transact_time_ms,
            format!(
                "fill:okx:{exchange_order_id}:{}",
                trade_id.as_deref().unwrap_or("none")
            ),
            v1::private_event_payload::Payload::Fill(Box::new(fill)),
        )?);
    }
    // The order, and the key that deduplicates a terminal order's row when the
    // row names no trade.
    let order: Result<(DecodedPrivateEvent, Option<String>), OkxPrivateStreamDecodeError> =
        (|| {
            let venue_status = text(row, "state")?;
            let state = order_state(venue_status)?;
            let venue_order_type = text(row, "ordType")?;
            let order_type = order_type(venue_order_type)?;
            let update_time_ms = integer_text(row, "uTime")?;
            let reduce_only = optional_bool_text(row, "reduceOnly")?;
            if market_type == v1::MarketType::Spot && reduce_only == Some(true) {
                return Err(OkxPrivateStreamDecodeError::Unsupported {
                    field: "reduceOnly",
                    value: "true on spot order".to_owned(),
                });
            }
            let executed_quantity = optional_decimal(row, "accFillSz")?
                .map(|value| mapping.base_quantity(&value))
                .transpose()?;
            let cumulative_quote_quantity = executed_quantity
                .as_ref()
                .and_then(derived_cumulative_quote);
            let (price, execution_constraint) = match order_type {
                v1::OrderType::Limit => (
                    Some(required_positive_decimal(row, "px")?),
                    Some(order_constraint(venue_order_type)? as i32),
                ),
                v1::OrderType::Market | v1::OrderType::OptimalLimitIoc => (None, None),
                v1::OrderType::Unspecified => unreachable!(),
            };
            let original_size = optional_decimal(row, "sz")?
                .map(|value| order_size(row, market_type as i32, order_type, &mapping, value))
                .transpose()?;
            let (price, execution_constraint, original_size, reduce_only) = match original_size {
                Some(original_size) => (
                    price,
                    execution_constraint,
                    Some(original_size),
                    reduce_only,
                ),
                None => (None, None, None, None),
            };
            let mut record = v1::OrderRecord {
                order: Some(v1::OrderReference {
                    account_scope: Some(scope.clone()),
                    instrument: Some(instrument),
                    client_order_id,
                    exchange_order_id: Some(exchange_order_id.clone()),
                }),
                side: Some(side(text(row, "side")?)? as i32),
                order_type: Some(order_type as i32),
                original_size,
                price,
                execution_constraint,
                executed_quantity: executed_quantity.clone(),
                cumulative_quote_quantity_origin: cumulative_quote_quantity
                    .is_some()
                    .then_some(v1::ValueOrigin::Derived as i32),
                cumulative_quote_quantity,
                position_side: position_side.map(|(side, _)| side as i32),
                position_side_origin: position_side.map(|(_, origin)| origin as i32),
                reduce_only,
                source_time: Some(timestamp(
                    update_time_ms,
                    v1::TimestampKind::SourceTransaction,
                )),
                ..Default::default()
            };
            let mut provenance = OrderProvenance::new(
                state,
                venue_status,
                timestamp(epoch_ms_now()?, v1::TimestampKind::Producer),
            )
            .with_terminal_at(timestamp(update_time_ms, v1::TimestampKind::SourceEvent));
            if let Some(executed_quantity) = executed_quantity {
                provenance = provenance.with_venue_cumulative_filled_quantity(executed_quantity);
            }
            provenance.apply(&mut record)?;
            let event = decoded_event(
                market_type,
                update_time_ms,
                format!(
                    "order:okx:{exchange_order_id}:{}:{}:{update_time_ms}",
                    trade_id.as_deref().unwrap_or("none"),
                    venue_status
                ),
                v1::private_event_payload::Payload::Order(Box::new(record)),
            )?;
            let terminal_key = matches!(state, VenueOrderState::Terminal(_))
                .then(|| format!("terminal:{exchange_order_id}:{venue_status}"));
            Ok((event, terminal_key))
        })();
    let (order, terminal_key) = match order {
        Ok((event, terminal_key)) => (Ok(event), terminal_key),
        Err(error) => (Err(error), None),
    };
    let deduplication_key = trade_id
        .map(|trade_id| format!("trade:{}:{trade_id}", mapping.native_instrument_id))
        .or(terminal_key);
    Ok(DecodedOrderRow {
        fill: fill_event,
        order,
        deduplication_key,
    })
}

fn decode_account(rows: &[Value], frame: &mut DecodedPrivateFrame) {
    for value in rows {
        let details = object(value, "data[]")
            .and_then(|account| Ok((integer_text(account, "uTime")?, array(account, "details")?)));
        let (update_time_ms, details) = match details {
            Ok(details) => details,
            Err(error) => {
                frame.rejected.push(error.to_string());
                continue;
            }
        };
        for detail in details {
            frame.push(decode_account_detail(detail, update_time_ms));
        }
    }
}

fn decode_account_detail(
    detail: &Value,
    update_time_ms: i64,
) -> Result<DecodedPrivateEvent, OkxPrivateStreamDecodeError> {
    let detail = object(detail, "data[].details[]")?;
    let asset = required_nonempty(detail, "ccy")?.to_owned();
    let update = v1::PrivateBalanceUpdate {
        wallet: v1::WalletKind::Unified as i32,
        asset: asset.clone(),
        patch: Some(v1::PrivateBalancePatch {
            wallet_balance: Some(decimal(detail, "cashBal")?),
            available_balance: optional_decimal(detail, "availBal")?,
            equity: optional_decimal(detail, "eq")?,
            borrowed: optional_decimal(detail, "liab")?,
            unrealized_profit: optional_decimal(detail, "upl")?,
            source_time: Some(timestamp(
                update_time_ms,
                v1::TimestampKind::SourceTransaction,
            )),
            ..Default::default()
        }),
    };
    update.validate_contract()?;
    decoded_event(
        v1::MarketType::Spot,
        update_time_ms,
        format!("account:{asset}:{update_time_ms}"),
        v1::private_event_payload::Payload::BalanceUpdate(update),
    )
}

fn decode_positions(rows: &[Value], frame: &mut DecodedPrivateFrame) {
    for value in rows {
        match decode_position(value) {
            Ok(PositionRow::Event(event)) => frame.events.push(*event),
            // A flat position is reconciled from the venue's snapshot.
            Ok(PositionRow::Flat) => frame.requires_snapshot_reconciliation = true,
            Ok(PositionRow::NotSwap) => {}
            Err(error) => frame.rejected.push(error.to_string()),
        }
    }
}

enum PositionRow {
    Event(Box<DecodedPrivateEvent>),
    Flat,
    NotSwap,
}

fn decode_position(value: &Value) -> Result<PositionRow, OkxPrivateStreamDecodeError> {
    let row = object(value, "data[]")?;
    if text(row, "instType")? != "SWAP" {
        return Ok(PositionRow::NotSwap);
    }
    let (market_type, mapping, instrument) = instrument(row)?;
    let venue_position_side = text(row, "posSide")?;
    let side = position_side(venue_position_side)?;
    if side != v1::PositionSide::OneWay {
        return Err(OkxPrivateStreamDecodeError::Unsupported {
            field: "posSide",
            value: venue_position_side.to_owned(),
        });
    }
    let wire_quantity = decimal(row, "pos")?;
    let quantity = mapping.base_quantity(&wire_quantity)?;
    if decimal_is_zero(&quantity) {
        return Ok(PositionRow::Flat);
    }
    let update_time_ms = integer_text(row, "uTime")?;
    let source_time_ms = integer_text(row, "pTime")?;
    let position_id = required_nonempty(row, "posId")?;
    let position = position_record(row, instrument, side, quantity)?;
    Ok(PositionRow::Event(Box::new(decoded_event(
        market_type,
        source_time_ms,
        format!("position:{position_id}:{update_time_ms}"),
        v1::private_event_payload::Payload::PositionUpdate(v1::PrivatePositionUpdate {
            position: Some(position),
        }),
    )?)))
}

fn instrument(
    row: &Map<String, Value>,
) -> Result<
    (
        v1::MarketType,
        std::sync::Arc<OkxInstrument>,
        v1::InstrumentIdentity,
    ),
    OkxPrivateStreamDecodeError,
> {
    let market_type = match text(row, "instType")? {
        "SPOT" => v1::MarketType::Spot,
        "SWAP" => v1::MarketType::Futures,
        value => {
            return Err(OkxPrivateStreamDecodeError::Unsupported {
                field: "instType",
                value: value.to_owned(),
            })
        }
    };
    let native_instrument_id = text(row, "instId")?;
    let mapping = instrument_for_native(market_type, native_instrument_id)?.ok_or_else(|| {
        OkxPrivateStreamDecodeError::Unsupported {
            field: "instId",
            value: native_instrument_id.to_owned(),
        }
    })?;
    let identity = v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Okx,
            market_type,
            &mapping.canonical_symbol,
        ),
        venue: v1::ExiVenue::Okx as i32,
        market_type: market_type as i32,
        venue_symbol: mapping.canonical_symbol.clone(),
    };
    identity.validate_contract()?;
    Ok((market_type, mapping, identity))
}

fn current_fill_fee(
    row: &Map<String, Value>,
    has_fill: bool,
) -> Result<PrivateFillFeeFacts, OkxPrivateStreamDecodeError> {
    if !has_fill {
        if let Some(token) = optional_nonempty(row, "fillFee")? {
            if !decimal_is_zero(&decimal_token(token)?) {
                return Err(OkxPrivateStreamDecodeError::InvalidFee);
            }
        }
        return Ok((zero()?, None, None, None));
    }
    let fee = signed_fill_fee_fields(row, "fillFee", "fillFeeCcy")?;
    // OKX states the asset even when the commission is zero, as for a maker
    // rebate; a fill reports the fee asset the venue stated.
    Ok((
        fee.commission,
        Some(fee.commission_asset),
        fee.rebate,
        fee.rebate_asset,
    ))
}

fn decoded_event(
    market_type: v1::MarketType,
    source_time_ms: i64,
    venue_event_id: String,
    payload: v1::private_event_payload::Payload,
) -> Result<DecodedPrivateEvent, OkxPrivateStreamDecodeError> {
    if source_time_ms < 0 {
        return Err(OkxPrivateStreamDecodeError::Unsupported {
            field: "timestamp",
            value: source_time_ms.to_string(),
        });
    }
    let payload = v1::PrivateEventPayload {
        payload: Some(payload),
    };
    payload.validate_contract()?;
    Ok(DecodedPrivateEvent {
        market_type,
        source_timestamp: timestamp(source_time_ms, v1::TimestampKind::SourceEvent),
        source_sequence: None,
        venue_event_id,
        payload,
    })
}

fn required_positive_decimal(
    row: &Map<String, Value>,
    field: &'static str,
) -> Result<v1::ExactDecimal, OkxPrivateStreamDecodeError> {
    let value = decimal(row, field)?;
    if compare_venue_decimals(&value, &zero()?)? != Ordering::Greater {
        return Err(OkxPrivateStreamDecodeError::Unsupported {
            field,
            value: text(row, field)?.to_owned(),
        });
    }
    Ok(value)
}

fn decimal(
    row: &Map<String, Value>,
    field: &'static str,
) -> Result<v1::ExactDecimal, OkxPrivateStreamDecodeError> {
    Ok(decimal_token(text(row, field)?)?)
}

fn optional_decimal(
    row: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, OkxPrivateStreamDecodeError> {
    Ok(optional_nonempty(row, field)?
        .map(decimal_token)
        .transpose()?)
}

fn zero() -> Result<v1::ExactDecimal, OkxPrivateStreamDecodeError> {
    Ok(decimal_token("0")?)
}

fn integer_text(
    row: &Map<String, Value>,
    field: &'static str,
) -> Result<i64, OkxPrivateStreamDecodeError> {
    text(row, field)?
        .parse()
        .map_err(|_| OkxPrivateStreamDecodeError::Unsupported {
            field,
            value: row[field].to_string(),
        })
}

fn field<'a>(
    row: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a Value, OkxPrivateStreamDecodeError> {
    row.get(field)
        .ok_or(OkxPrivateStreamDecodeError::Missing(field))
}

fn object<'a>(
    value: &'a Value,
    field: &'static str,
) -> Result<&'a Map<String, Value>, OkxPrivateStreamDecodeError> {
    value
        .as_object()
        .ok_or(OkxPrivateStreamDecodeError::Missing(field))
}

fn array<'a>(
    row: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a [Value], OkxPrivateStreamDecodeError> {
    row.get(field)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or(OkxPrivateStreamDecodeError::Missing(field))
}

fn text<'a>(
    row: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a str, OkxPrivateStreamDecodeError> {
    row.get(field)
        .and_then(Value::as_str)
        .ok_or(OkxPrivateStreamDecodeError::Missing(field))
}

fn optional_nonempty<'a>(
    row: &'a Map<String, Value>,
    field: &'static str,
) -> Result<Option<&'a str>, OkxPrivateStreamDecodeError> {
    match row.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok((!value.is_empty()).then_some(value.as_str())),
        Some(value) => Err(OkxPrivateStreamDecodeError::Unsupported {
            field,
            value: value.to_string(),
        }),
    }
}

fn required_nonempty<'a>(
    row: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a str, OkxPrivateStreamDecodeError> {
    optional_nonempty(row, field)?.ok_or(OkxPrivateStreamDecodeError::Missing(field))
}
