use super::catalog::{instrument_for_wire, KucoinCatalogError, KucoinInstrument};
use crate::clock::{epoch_ms_now, ExiClockError};
use crate::venue::{
    authenticated_from_slice, compare_venue_decimals, is_zero_decimal, parse_venue_decimal,
    OrderProvenance, VenueDecimalError, VenueOrderState,
};
use crate::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};
use exi_contract::v1;
use exi_contract::{format_instrument_id, ContractValidationError, ValidateContract};
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use thiserror::Error;

type RawObject = BTreeMap<String, Box<RawValue>>;

const SPOT_ORDERS_TOPIC: &str = "/spotMarket/tradeOrdersV2";

#[derive(Debug, Error)]
pub enum KucoinPrivateStreamDecodeError {
    #[error("invalid KuCoin private-stream JSON")]
    Json,
    #[error("KuCoin private-stream frame omitted {0}")]
    Missing(&'static str),
    #[error("KuCoin private-stream channel is unsupported: {0}")]
    UnsupportedChannel(String),
    #[error("KuCoin private-stream field {field} contains unsupported value {value}")]
    Unsupported { field: &'static str, value: String },
    #[error("KuCoin private-stream account identity does not match the configured account")]
    AccountMismatch,
    #[error("KuCoin private-stream identity fields disagree: {0}")]
    IdentityMismatch(&'static str),
    #[error("KuCoin private-stream cannot prove {fact} for exchange order {order_id}")]
    UnprovableEconomics {
        order_id: String,
        fact: &'static str,
    },
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    Catalog(#[from] KucoinCatalogError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

#[derive(Debug)]
pub struct KucoinPrivateFrameDecoder {
    expected_account_uid: String,
    market_type: v1::MarketType,
}

#[derive(Debug, Clone, PartialEq)]
pub struct KucoinPrivateFillReference {
    pub market_type: v1::MarketType,
    pub instrument: v1::InstrumentIdentity,
    pub wire_symbol: String,
    pub client_order_id: Option<String>,
    pub exchange_order_id: String,
    pub trade_id: String,
    pub source_timestamp: v1::Timestamp,
}

struct ValidatedPrivateFrame<'a> {
    root: &'a Map<String, Value>,
    data: &'a Map<String, Value>,
    topic: &'a str,
}

impl KucoinPrivateFrameDecoder {
    #[must_use]
    pub fn new(expected_account_uid: String, market_type: v1::MarketType) -> Self {
        Self {
            expected_account_uid,
            market_type,
        }
    }

    pub fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
    ) -> Result<PrivateFrameOutcome, KucoinPrivateStreamDecodeError> {
        self.decode_inner(scope, body, None)
    }

    pub fn decode_with_fill(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
        fill: &v1::FillRecord,
    ) -> Result<PrivateFrameOutcome, KucoinPrivateStreamDecodeError> {
        self.decode_inner(scope, body, Some(fill))
    }

    pub fn fill_reference(
        &self,
        body: &[u8],
    ) -> Result<Option<KucoinPrivateFillReference>, KucoinPrivateStreamDecodeError> {
        let document: Value =
            authenticated_from_slice(body).map_err(|_| KucoinPrivateStreamDecodeError::Json)?;
        let frame = self.validated_frame(&document)?;
        if !order_topic(self.market_type, frame.topic) {
            return Ok(None);
        }
        require_order_subject(self.market_type, string(frame.root, "subject")?)?;
        if string(frame.data, "type")? != "match" {
            return Ok(None);
        }
        let wire_symbol = required_string(frame.data, "symbol")?;
        let metadata = instrument_for_wire(self.market_type, &wire_symbol)?.ok_or_else(|| {
            KucoinPrivateStreamDecodeError::Unsupported {
                field: "data.symbol",
                value: wire_symbol.clone(),
            }
        })?;
        let instrument = instrument_identity(self.market_type, &metadata);
        instrument.validate_contract()?;
        let source_time_ns = nonnegative_i64(frame.data, "ts")?;
        Ok(Some(KucoinPrivateFillReference {
            market_type: self.market_type,
            instrument,
            wire_symbol,
            client_order_id: optional_string(frame.data, "clientOid")?.map(ToOwned::to_owned),
            exchange_order_id: required_string(frame.data, "orderId")?,
            trade_id: required_string(frame.data, "tradeId")?,
            source_timestamp: timestamp(
                source_time_ns,
                v1::TimeUnit::Nanoseconds,
                v1::TimestampKind::SourceEvent,
            ),
        }))
    }

    fn decode_inner(
        &self,
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
        authoritative_fill: Option<&v1::FillRecord>,
    ) -> Result<PrivateFrameOutcome, KucoinPrivateStreamDecodeError> {
        let document: Value =
            authenticated_from_slice(body).map_err(|_| KucoinPrivateStreamDecodeError::Json)?;
        let frame = self.validated_frame(&document)?;
        let raw_root: RawObject =
            serde_json::from_slice(body).map_err(|_| KucoinPrivateStreamDecodeError::Json)?;
        let raw_data = raw_object_field(&raw_root, "data")?;

        if matches!(
            frame.topic,
            SPOT_ORDERS_TOPIC | "/spotMarket/advancedOrders"
        ) {
            let belongs = belongs_to_wallet(frame.data, scope.wallet)?;
            if !belongs {
                return Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
                    Vec::new(),
                    false,
                )));
            }
        }
        let (events, requires_snapshot_reconciliation) = match self.market_type {
            v1::MarketType::Spot if frame.topic == SPOT_ORDERS_TOPIC => (
                decode_order(
                    scope,
                    v1::MarketType::Spot,
                    frame.root,
                    frame.data,
                    &raw_data,
                    authoritative_fill,
                )?,
                false,
            ),
            v1::MarketType::Spot if frame.topic == "/spotMarket/advancedOrders" => {
                reject_unexpected_fill(authoritative_fill)?;
                let symbol = string(frame.data, "symbol")?;
                let native = instrument_for_wire(v1::MarketType::Spot, symbol)?.ok_or(
                    KucoinPrivateStreamDecodeError::Missing("catalog instrument"),
                )?;
                let source_time = timestamp(
                    nonnegative_i64(frame.data, "ts")?,
                    v1::TimeUnit::Nanoseconds,
                    v1::TimestampKind::SourceEvent,
                );
                let record = v1::ConditionalOrderRecord {
                    parent_client_conditional_id: optional_string(frame.data, "clientOid")?
                        .map(ToOwned::to_owned),
                    selector: Some(v1::ConditionalOrderSelector {
                        kind: None,
                        account_scope: Some(scope.clone()),
                        instrument: Some(instrument_identity(v1::MarketType::Spot, &native)),
                        id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                            required_string(frame.data, "orderId")?,
                        )),
                    }),
                    specification: None,
                    native_status: Some(required_string(frame.data, "type")?),
                    child_orders: Vec::new(),
                    observed_at: Some(timestamp(
                        epoch_ms_now()?,
                        v1::TimeUnit::Milliseconds,
                        v1::TimestampKind::Producer,
                    )),
                    source_time: Some(source_time.clone()),
                };
                record.validate_contract()?;
                (
                    vec![DecodedPrivateEvent {
                        market_type: v1::MarketType::Spot,
                        source_timestamp: source_time,
                        source_sequence: None,
                        venue_event_id: required_string(frame.data, "orderId")?,
                        payload: v1::PrivateEventPayload {
                            payload: Some(v1::private_event_payload::Payload::ConditionalOrder(
                                Box::new(record),
                            )),
                        },
                    }],
                    false,
                )
            }
            v1::MarketType::Spot
                if matches!(frame.topic, "/account/balance" | "/margin/position") =>
            {
                reject_unexpected_fill(authoritative_fill)?;
                (Vec::new(), true)
            }
            _ => {
                return Err(KucoinPrivateStreamDecodeError::UnsupportedChannel(
                    frame.topic.to_owned(),
                ))
            }
        };
        Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
            events,
            requires_snapshot_reconciliation,
        )))
    }

    fn validated_frame<'a>(
        &self,
        document: &'a Value,
    ) -> Result<ValidatedPrivateFrame<'a>, KucoinPrivateStreamDecodeError> {
        let root = object(document, "root")?;
        if string(root, "type")? != "message" {
            return Err(KucoinPrivateStreamDecodeError::UnsupportedChannel(
                "control-frame".to_owned(),
            ));
        }
        if string(root, "channelType")? != "private" {
            return Err(KucoinPrivateStreamDecodeError::Unsupported {
                field: "channelType",
                value: string(root, "channelType")?.to_owned(),
            });
        }
        self.require_account_uid(string(root, "userId")?)?;
        let data = object(field(root, "data")?, "data")?;
        if let Some(user_id) = optional_string(data, "userId")? {
            self.require_account_uid(user_id)?;
        }
        let topic = string(root, "topic")?;
        if !supported_topic(self.market_type, topic) {
            return Err(KucoinPrivateStreamDecodeError::UnsupportedChannel(
                topic.to_owned(),
            ));
        }
        require_topic_symbol(topic, data)?;
        Ok(ValidatedPrivateFrame { root, data, topic })
    }

    fn require_account_uid(&self, observed: &str) -> Result<(), KucoinPrivateStreamDecodeError> {
        if self.expected_account_uid.is_empty() || observed != self.expected_account_uid {
            return Err(KucoinPrivateStreamDecodeError::AccountMismatch);
        }
        Ok(())
    }
}

/// One KuCoin order row yields the execution fact it carries and the order fact
/// it reports. The execution fact is the authoritative fill the caller fetched
/// from the venue's fills read, because the Classic order channel omits the
/// exact match fee.
fn decode_order(
    scope: &v1::ExecutionAccountScope,
    market_type: v1::MarketType,
    root: &Map<String, Value>,
    data: &Map<String, Value>,
    raw_data: &RawObject,
    authoritative_fill: Option<&v1::FillRecord>,
) -> Result<Vec<DecodedPrivateEvent>, KucoinPrivateStreamDecodeError> {
    require_order_subject(market_type, string(root, "subject")?)?;

    let wire_symbol = string(data, "symbol")?;
    let metadata = instrument_for_wire(market_type, wire_symbol)?.ok_or_else(|| {
        KucoinPrivateStreamDecodeError::Unsupported {
            field: "data.symbol",
            value: wire_symbol.to_owned(),
        }
    })?;
    let exchange_order_id = required_string(data, "orderId")?;
    let event_type = string(data, "type")?;
    let venue_status = string(data, "status")?;
    let source_time_ns = nonnegative_i64(data, "ts")?;
    if event_type == "match" {
        let fill = authoritative_fill.ok_or_else(|| {
            KucoinPrivateStreamDecodeError::UnprovableEconomics {
                order_id: exchange_order_id.clone(),
                fact: "the exact match fee amount omitted by the KuCoin Classic order channel",
            }
        })?;
        return decode_enriched_match(
            scope,
            market_type,
            data,
            raw_data,
            &metadata,
            exchange_order_id,
            source_time_ns,
            venue_status,
            fill,
        );
    }
    reject_unexpected_fill(authoritative_fill)?;
    let client_order_id = required_string(data, "clientOid")?;
    let filled_size = optional_decimal(raw_data, "filledSize")?;
    let fill_state_unprovable = match (event_type, filled_size.as_ref()) {
        ("received", None) => false,
        (_, Some(quantity)) => !is_zero_decimal(quantity),
        (_, None) => true,
    };
    if fill_state_unprovable {
        return Err(KucoinPrivateStreamDecodeError::UnprovableEconomics {
            order_id: exchange_order_id.clone(),
            fact: "the fills represented by cumulative filledSize",
        });
    }
    let state = non_fill_state(event_type, venue_status)?;

    let (position_side, position_side_origin) = one_way_spot_side(market_type);
    let instrument = instrument_identity(market_type, &metadata);
    // A received order that states no filled size has no executed quantity on
    // record; a stated zero has a quote total of exactly zero.
    let cumulative_quote_quantity = filled_size.as_ref().map(|_| zero()).transpose()?;
    let mut record = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument),
            client_order_id: Some(client_order_id),
            exchange_order_id: Some(exchange_order_id.clone()),
        }),
        executed_quantity: filled_size.clone(),
        cumulative_quote_quantity_origin: cumulative_quote_quantity
            .as_ref()
            .map(|_| v1::ValueOrigin::Derived as i32),
        cumulative_quote_quantity,
        position_side,
        position_side_origin,
        source_time: Some(timestamp(
            source_time_ns,
            v1::TimeUnit::Nanoseconds,
            v1::TimestampKind::SourceTransaction,
        )),
        ..Default::default()
    };
    let mut provenance = OrderProvenance::new(
        state,
        venue_status,
        timestamp(
            epoch_ms_now()?,
            v1::TimeUnit::Milliseconds,
            v1::TimestampKind::Producer,
        ),
    )
    .with_terminal_at(timestamp(
        source_time_ns,
        v1::TimeUnit::Nanoseconds,
        v1::TimestampKind::SourceEvent,
    ));
    if let Some(filled_size) = filled_size {
        provenance = provenance.with_venue_cumulative_filled_quantity(filled_size);
    }
    provenance.apply(&mut record)?;
    Ok(vec![decoded_event(
        market_type,
        timestamp(
            source_time_ns,
            v1::TimeUnit::Nanoseconds,
            v1::TimestampKind::SourceEvent,
        ),
        None,
        format!("order:{exchange_order_id}:{event_type}:{source_time_ns}"),
        v1::private_event_payload::Payload::Order(Box::new(record)),
    )?])
}

#[allow(clippy::too_many_arguments)]
fn decode_enriched_match(
    scope: &v1::ExecutionAccountScope,
    market_type: v1::MarketType,
    data: &Map<String, Value>,
    raw_data: &RawObject,
    metadata: &KucoinInstrument,
    exchange_order_id: String,
    source_time_ns: i64,
    venue_status: &str,
    fill: &v1::FillRecord,
) -> Result<Vec<DecodedPrivateEvent>, KucoinPrivateStreamDecodeError> {
    fill.validate_contract()?;
    let instrument = instrument_identity(market_type, metadata);
    instrument.validate_contract()?;
    if fill.instrument.as_ref() != Some(&instrument) {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill.instrument/data.symbol",
        ));
    }
    if fill.exchange_order_id != exchange_order_id {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill.exchange_order_id/data.orderId",
        ));
    }
    if optional_string(data, "clientOid")?.is_some_and(|value| value != fill.client_order_id) {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill.client_order_id/data.clientOid",
        ));
    }
    let trade_id = required_string(data, "tradeId")?;
    if fill.trade_id != trade_id {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill.trade_id/data.tradeId",
        ));
    }
    let side = order_side(string(data, "side")?)?;
    if fill.side != side as i32 {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill.side/data.side",
        ));
    }
    let wire_quantity = decimal(raw_data, "matchSize")?;
    let ws_quantity = metadata.base_quantity(&wire_quantity)?;
    let fill_quantity = fill
        .quantity
        .as_ref()
        .expect("validated fill carries quantity");
    if compare_venue_decimals(&ws_quantity, fill_quantity)? != Ordering::Equal {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill.quantity/data.matchSize",
        ));
    }
    let ws_price = decimal(raw_data, "matchPrice")?;
    let fill_price = fill.price.as_ref().expect("validated fill carries price");
    if compare_venue_decimals(&ws_price, fill_price)? != Ordering::Equal {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill.price/data.matchPrice",
        ));
    }
    let cumulative_wire_quantity = decimal(raw_data, "filledSize")?;
    if compare_venue_decimals(&cumulative_wire_quantity, &wire_quantity)? == Ordering::Less {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "data.filledSize/data.matchSize",
        ));
    }
    let is_maker = liquidity(string(data, "liquidity")?)?;
    if fill.is_maker != Some(is_maker) {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill.is_maker/data.liquidity",
        ));
    }
    let expected_fee_type = if is_maker { "makerFee" } else { "takerFee" };
    if string(data, "feeType")? != expected_fee_type {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "data.feeType/data.liquidity",
        ));
    }
    let ws_transaction_time = timestamp(
        source_time_ns,
        v1::TimeUnit::Nanoseconds,
        v1::TimestampKind::SourceTransaction,
    );
    if timestamp_order_value(&ws_transaction_time)?
        != timestamp_order_value(
            fill.transact_time
                .as_ref()
                .expect("validated fill carries transact_time"),
        )?
    {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill.transact_time/data.ts",
        ));
    }
    let (position_side, position_side_origin) = one_way_spot_side(market_type);
    let source_event = timestamp(
        source_time_ns,
        v1::TimeUnit::Nanoseconds,
        v1::TimestampKind::SourceEvent,
    );
    let mut events = vec![decoded_event(
        market_type,
        source_event.clone(),
        None,
        format!("fill:{exchange_order_id}:match:{trade_id}:{source_time_ns}"),
        v1::private_event_payload::Payload::Fill(Box::new(fill.clone())),
    )?];
    // The order channel reports no cumulative quote quantity: it is provable
    // only while this execution is the order's whole filled quantity, so a
    // multi-fill order carries its fill facts alone and EXI derives the order's
    // executed economics from those facts.
    if compare_venue_decimals(&cumulative_wire_quantity, &wire_quantity)? == Ordering::Equal {
        let executed_quantity = metadata.base_quantity(&cumulative_wire_quantity)?;
        let state = match_state(venue_status)?;
        let mut record = v1::OrderRecord {
            order: Some(v1::OrderReference {
                account_scope: Some(scope.clone()),
                instrument: Some(instrument),
                client_order_id: Some(fill.client_order_id.clone()),
                exchange_order_id: Some(fill.exchange_order_id.clone()),
            }),
            executed_quantity: Some(executed_quantity.clone()),
            // This fill is the whole filled quantity, so its quote is the order's.
            cumulative_quote_quantity: fill.quote_quantity.clone(),
            cumulative_quote_quantity_origin: Some(v1::ValueOrigin::Derived as i32),
            position_side,
            position_side_origin,
            source_time: Some(ws_transaction_time),
            ..Default::default()
        };
        OrderProvenance::new(
            state,
            venue_status,
            timestamp(
                epoch_ms_now()?,
                v1::TimeUnit::Milliseconds,
                v1::TimestampKind::Producer,
            ),
        )
        .with_venue_cumulative_filled_quantity(executed_quantity)
        .with_terminal_at(source_event.clone())
        .apply(&mut record)?;
        events.push(decoded_event(
            market_type,
            source_event,
            None,
            format!("order:{exchange_order_id}:match:{trade_id}:{source_time_ns}"),
            v1::private_event_payload::Payload::Order(Box::new(record)),
        )?);
    }
    Ok(events)
}

/// A spot order's one-way side is the market's structure, so it is derived;
/// KuCoin states no side for a futures order.
fn one_way_spot_side(market_type: v1::MarketType) -> (Option<i32>, Option<i32>) {
    if market_type == v1::MarketType::Spot {
        (
            Some(v1::PositionSide::OneWay as i32),
            Some(v1::ValueOrigin::Derived as i32),
        )
    } else {
        (None, None)
    }
}

fn field<'a>(
    map: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a Value, KucoinPrivateStreamDecodeError> {
    map.get(field)
        .ok_or(KucoinPrivateStreamDecodeError::Missing(field))
}

fn object<'a>(
    value: &'a Value,
    field: &'static str,
) -> Result<&'a Map<String, Value>, KucoinPrivateStreamDecodeError> {
    value
        .as_object()
        .ok_or(KucoinPrivateStreamDecodeError::Unsupported {
            field,
            value: "non-object".to_owned(),
        })
}

fn string<'a>(
    map: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a str, KucoinPrivateStreamDecodeError> {
    map.get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or(KucoinPrivateStreamDecodeError::Missing(field))
}

fn required_string(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<String, KucoinPrivateStreamDecodeError> {
    string(map, field).map(ToOwned::to_owned)
}

fn optional_string<'a>(
    map: &'a Map<String, Value>,
    field: &'static str,
) -> Result<Option<&'a str>, KucoinPrivateStreamDecodeError> {
    match map.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.is_empty() => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(value) => Err(KucoinPrivateStreamDecodeError::Unsupported {
            field,
            value: value.to_string(),
        }),
    }
}

fn non_fill_state(
    event_type: &str,
    venue_status: &str,
) -> Result<VenueOrderState, KucoinPrivateStreamDecodeError> {
    match (event_type, venue_status) {
        ("received", "new") | ("open" | "update", "open") => Ok(VenueOrderState::Live),
        ("canceled" | "update", "done") => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled))
        }
        (event_type, venue_status) => Err(KucoinPrivateStreamDecodeError::Unsupported {
            field: "data.type/status",
            value: format!("{event_type}/{venue_status}"),
        }),
    }
}

/// Classifies a KuCoin match row by the order status it reports.
fn match_state(venue_status: &str) -> Result<VenueOrderState, KucoinPrivateStreamDecodeError> {
    match venue_status {
        "open" | "match" => Ok(VenueOrderState::Live),
        "done" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        value => Err(KucoinPrivateStreamDecodeError::Unsupported {
            field: "data.status",
            value: value.to_owned(),
        }),
    }
}

fn reject_unexpected_fill(
    fill: Option<&v1::FillRecord>,
) -> Result<(), KucoinPrivateStreamDecodeError> {
    if fill.is_some() {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "fill/data.type",
        ));
    }
    Ok(())
}

fn decoded_event(
    market_type: v1::MarketType,
    source_timestamp: v1::Timestamp,
    source_sequence: Option<u64>,
    venue_event_id: String,
    payload: v1::private_event_payload::Payload,
) -> Result<DecodedPrivateEvent, KucoinPrivateStreamDecodeError> {
    let payload = v1::PrivateEventPayload {
        payload: Some(payload),
    };
    payload.validate_contract()?;
    Ok(DecodedPrivateEvent {
        market_type,
        source_timestamp,
        source_sequence,
        venue_event_id,
        payload,
    })
}

fn require_order_subject(
    market_type: v1::MarketType,
    subject: &str,
) -> Result<(), KucoinPrivateStreamDecodeError> {
    if market_type != v1::MarketType::Spot || subject != "orderChange" {
        return Err(KucoinPrivateStreamDecodeError::Unsupported {
            field: "subject",
            value: subject.to_owned(),
        });
    }
    Ok(())
}

fn liquidity(value: &str) -> Result<bool, KucoinPrivateStreamDecodeError> {
    match value {
        "maker" => Ok(true),
        "taker" => Ok(false),
        value => Err(KucoinPrivateStreamDecodeError::Unsupported {
            field: "data.liquidity",
            value: value.to_owned(),
        }),
    }
}

// KuCoin futures has no private source.
pub(super) fn belongs_to_wallet(
    data: &Map<String, Value>,
    wallet: i32,
) -> Result<bool, KucoinPrivateStreamDecodeError> {
    let trade_type = optional_string(data, "tradeType")?;
    Ok(match wallet {
        w if w == v1::WalletKind::Spot as i32 => trade_type.is_none_or(|t| t == "TRADE"),
        w if w == v1::WalletKind::CrossMargin as i32 => trade_type == Some("MARGIN_TRADE"),
        _ => false,
    })
}

fn supported_topic(market_type: v1::MarketType, topic: &str) -> bool {
    market_type == v1::MarketType::Spot
        && matches!(
            topic,
            SPOT_ORDERS_TOPIC
                | "/account/balance"
                | "/margin/position"
                | "/spotMarket/advancedOrders"
        )
}

fn order_topic(market_type: v1::MarketType, topic: &str) -> bool {
    market_type == v1::MarketType::Spot && topic == SPOT_ORDERS_TOPIC
}

fn require_topic_symbol(
    topic: &str,
    data: &Map<String, Value>,
) -> Result<(), KucoinPrivateStreamDecodeError> {
    let Some((_, topic_symbol)) = topic.split_once(':') else {
        return Ok(());
    };
    let data_symbol = string(data, "symbol")?;
    if topic_symbol != data_symbol {
        return Err(KucoinPrivateStreamDecodeError::IdentityMismatch(
            "topic/data.symbol",
        ));
    }
    Ok(())
}

fn instrument_identity(
    market_type: v1::MarketType,
    metadata: &KucoinInstrument,
) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Kucoin,
            market_type,
            &metadata.canonical_symbol,
        ),
        venue: v1::ExiVenue::Kucoin as i32,
        market_type: market_type as i32,
        venue_symbol: metadata.canonical_symbol.clone(),
    }
}

fn order_side(value: &str) -> Result<v1::OrderSide, KucoinPrivateStreamDecodeError> {
    match value {
        "buy" => Ok(v1::OrderSide::Buy),
        "sell" => Ok(v1::OrderSide::Sell),
        value => Err(KucoinPrivateStreamDecodeError::Unsupported {
            field: "data.side",
            value: value.to_owned(),
        }),
    }
}

fn nonnegative_i64(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<i64, KucoinPrivateStreamDecodeError> {
    let value = match map.get(field) {
        Some(Value::String(value)) => {
            value
                .parse()
                .map_err(|_| KucoinPrivateStreamDecodeError::Unsupported {
                    field,
                    value: value.clone(),
                })?
        }
        Some(Value::Number(value)) => {
            value
                .as_i64()
                .ok_or_else(|| KucoinPrivateStreamDecodeError::Unsupported {
                    field,
                    value: value.to_string(),
                })?
        }
        _ => return Err(KucoinPrivateStreamDecodeError::Missing(field)),
    };
    if value < 0 {
        return Err(KucoinPrivateStreamDecodeError::Unsupported {
            field,
            value: value.to_string(),
        });
    }
    Ok(value)
}

fn raw_object_field(
    map: &RawObject,
    field: &'static str,
) -> Result<RawObject, KucoinPrivateStreamDecodeError> {
    serde_json::from_str(
        map.get(field)
            .ok_or(KucoinPrivateStreamDecodeError::Missing(field))?
            .get(),
    )
    .map_err(|_| KucoinPrivateStreamDecodeError::Json)
}

fn raw_text<'a>(
    map: &'a RawObject,
    field: &'static str,
) -> Result<&'a str, KucoinPrivateStreamDecodeError> {
    map.get(field)
        .map(|value| value.get())
        .ok_or(KucoinPrivateStreamDecodeError::Missing(field))
}

fn decimal(
    map: &RawObject,
    field: &'static str,
) -> Result<v1::ExactDecimal, KucoinPrivateStreamDecodeError> {
    parse_venue_decimal(raw_text(map, field)?.as_bytes()).map_err(Into::into)
}

fn optional_decimal(
    map: &RawObject,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, KucoinPrivateStreamDecodeError> {
    match map.get(field).map(|value| value.get()) {
        None | Some("null") | Some("\"\"") => Ok(None),
        Some(_) => decimal(map, field).map(Some),
    }
}

fn timestamp_order_value(value: &v1::Timestamp) -> Result<i128, KucoinPrivateStreamDecodeError> {
    if value.epoch_value < 0 {
        return Err(KucoinPrivateStreamDecodeError::Unsupported {
            field: "timestamp",
            value: value.epoch_value.to_string(),
        });
    }
    let unit = v1::TimeUnit::try_from(value.unit).map_err(|_| {
        KucoinPrivateStreamDecodeError::Unsupported {
            field: "timestamp.unit",
            value: value.unit.to_string(),
        }
    })?;
    let multiplier = match unit {
        v1::TimeUnit::Seconds => 1_000_000_000_i128,
        v1::TimeUnit::Milliseconds => 1_000_000_i128,
        v1::TimeUnit::Microseconds => 1_000_i128,
        v1::TimeUnit::Nanoseconds => 1_i128,
        v1::TimeUnit::Unspecified => unreachable!("enum conversion rejects zero"),
    };
    Ok(i128::from(value.epoch_value) * multiplier)
}

fn timestamp(value: i64, unit: v1::TimeUnit, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: value,
        unit: unit as i32,
        kind: kind as i32,
    }
}

fn zero() -> Result<v1::ExactDecimal, KucoinPrivateStreamDecodeError> {
    Ok(parse_venue_decimal(b"0")?)
}
