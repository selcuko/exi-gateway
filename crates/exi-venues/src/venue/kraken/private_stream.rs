use super::catalog::{instrument_for_wire, KrakenCatalogError, KrakenInstrument};
use crate::clock::{epoch_ms_now, ExiClockError};
use crate::venue::{
    authenticated_from_slice, compare_venue_decimals, format_venue_decimal,
    multiply_venue_decimals, negate_venue_decimal, parse_venue_decimal, OrderProvenance,
    VenueDecimalError, VenueOrderState,
};
use crate::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};
use exi_contract::v1;
use exi_contract::{format_instrument_id, ContractValidationError, ValidateContract};
use serde_json::{Map, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, VecDeque};
use thiserror::Error;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use super::asset::canonical_asset;

#[derive(Debug, Error)]
pub enum KrakenPrivateStreamDecodeError {
    #[error("invalid Kraken private-stream JSON")]
    Json,
    #[error("Kraken private-stream frame omitted {0}")]
    Missing(&'static str),
    #[error("Kraken private-stream field {field} contains unsupported value {value}")]
    Unsupported { field: &'static str, value: String },
    #[error("Kraken private-stream fee facts are inconsistent")]
    InvalidFee,
    #[error("Kraken private-stream sequence gap on {channel}: expected {expected}, got {actual}")]
    SequenceGap {
        channel: String,
        expected: u64,
        actual: u64,
    },
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    Catalog(#[from] KrakenCatalogError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

const MAX_FUTURES_ORDER_FLAGS: usize = 16_384;
type PrivateFeeFacts = (
    v1::ExactDecimal,
    Option<String>,
    Option<v1::ExactDecimal>,
    Option<String>,
);

#[derive(Debug, Default)]
pub struct KrakenPrivateFrameDecoder {
    futures_orders: BTreeMap<String, FuturesOrderFacts>,
    spot_order_clients: BTreeMap<String, String>,
    spot_conditionals: BTreeMap<String, v1::ConditionalOrderRecord>,
    futures_conditional_clients: BTreeMap<String, String>,
    futures_order_sequence: VecDeque<String>,
    spot_sequences: BTreeMap<String, u64>,
    futures_sequences: BTreeMap<String, u64>,
}

#[derive(Debug, Clone)]
struct FuturesOrderFacts {
    instrument: v1::InstrumentIdentity,
    client_order_id: Option<String>,
    update_time: v1::Timestamp,
}

impl KrakenPrivateFrameDecoder {
    pub fn reset_spot_connection(&mut self) {
        self.spot_sequences.clear();
        self.spot_order_clients.clear();
        self.spot_conditionals.clear();
    }

    pub fn reset_futures_connection(&mut self) {
        self.futures_sequences.clear();
        self.futures_conditional_clients.clear();
        self.futures_orders.clear();
        self.futures_order_sequence.clear();
    }

    pub fn decode_spot(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
    ) -> Result<PrivateFrameOutcome, KrakenPrivateStreamDecodeError> {
        let document: Value =
            authenticated_from_slice(body).map_err(|_| KrakenPrivateStreamDecodeError::Json)?;
        let root = object(&document, "root")?;
        let channel = text(root, "channel")?;
        let frame_type = text(root, "type")?;
        if !matches!(frame_type, "snapshot" | "update") {
            return Err(KrakenPrivateStreamDecodeError::Unsupported {
                field: "type",
                value: frame_type.to_owned(),
            });
        }
        match channel {
            "executions" => {
                self.observe_spot_sequence(
                    channel,
                    required_u64(root, "sequence")?,
                    frame_type == "snapshot",
                )?;
                decode_spot_executions(
                    scope,
                    root,
                    &mut self.spot_order_clients,
                    &mut self.spot_conditionals,
                )
            }
            "balances" => {
                self.observe_spot_sequence(
                    channel,
                    required_u64(root, "sequence")?,
                    frame_type == "snapshot",
                )?;
                decode_spot_balances(scope, root, frame_type == "snapshot")
            }
            value => Err(KrakenPrivateStreamDecodeError::Unsupported {
                field: "channel",
                value: value.to_owned(),
            }),
        }
    }

    pub fn decode_futures(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
    ) -> Result<PrivateFrameOutcome, KrakenPrivateStreamDecodeError> {
        let document: Value =
            authenticated_from_slice(body).map_err(|_| KrakenPrivateStreamDecodeError::Json)?;
        let root = object(&document, "root")?;
        match text(root, "feed")? {
            "fills_snapshot" => {
                let maximum = array(root, "fills")?
                    .iter()
                    .map(|value| object(value, "fills[]").and_then(|row| required_u64(row, "seq")))
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter()
                    .max();
                if let Some(sequence) = maximum {
                    self.futures_sequences.insert("fills".to_owned(), sequence);
                }
                Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
                    Vec::new(),
                    true,
                )))
            }
            "fills" => {
                for value in array(root, "fills")? {
                    let row = object(value, "fills[]")?;
                    self.observe_futures_sequence("fills", required_u64(row, "seq")?)?;
                }
                decode_futures_fills(root)
            }
            "open_orders_verbose" | "open_orders_verbose_snapshot" => decode_futures_orders(
                scope,
                root,
                &mut self.futures_orders,
                &mut self.futures_order_sequence,
                &mut self.futures_conditional_clients,
            ),
            "open_positions" => {
                self.observe_futures_sequence("open_positions", required_u64(root, "seq")?)?;
                decode_futures_positions(root)
            }
            "balances_snapshot" => {
                self.futures_sequences
                    .insert("balances".to_owned(), required_u64(root, "seq")?);
                Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
                    Vec::new(),
                    true,
                )))
            }
            "balances" => {
                self.observe_futures_sequence("balances", required_u64(root, "seq")?)?;
                Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
                    Vec::new(),
                    false,
                )))
            }
            value => Err(KrakenPrivateStreamDecodeError::Unsupported {
                field: "feed",
                value: value.to_owned(),
            }),
        }
    }

    fn observe_spot_sequence(
        &mut self,
        channel: &str,
        sequence: u64,
        snapshot: bool,
    ) -> Result<(), KrakenPrivateStreamDecodeError> {
        if snapshot {
            self.spot_sequences.insert(channel.to_owned(), sequence);
            return Ok(());
        }
        observe_sequence(&mut self.spot_sequences, channel, sequence)
    }

    fn observe_futures_sequence(
        &mut self,
        channel: &str,
        sequence: u64,
    ) -> Result<(), KrakenPrivateStreamDecodeError> {
        observe_sequence(&mut self.futures_sequences, channel, sequence)
    }
}

fn observe_sequence(
    sequences: &mut BTreeMap<String, u64>,
    channel: &str,
    sequence: u64,
) -> Result<(), KrakenPrivateStreamDecodeError> {
    if let Some(previous) = sequences.get(channel).copied() {
        let expected =
            previous
                .checked_add(1)
                .ok_or_else(|| KrakenPrivateStreamDecodeError::SequenceGap {
                    channel: channel.to_owned(),
                    expected: previous,
                    actual: sequence,
                })?;
        if sequence != expected {
            return Err(KrakenPrivateStreamDecodeError::SequenceGap {
                channel: channel.to_owned(),
                expected,
                actual: sequence,
            });
        }
    }
    sequences.insert(channel.to_owned(), sequence);
    Ok(())
}

/// One Kraken spot execution row is one execution fact. The row reports no
/// cumulative order quantity, so an order fact is not provable from it and EXI
/// derives the order's executed economics from the fill facts it records.
///
/// Kraken states `cl_ord_id` as an optional executions field, and its trade
/// example omits it. A trade row that states none takes the ID an earlier row
/// of the same order on this connection stated; until the connection has one,
/// the fill is foreign.
fn decode_spot_executions(
    scope: &v1::ExecutionAccountScope,
    root: &Map<String, Value>,
    order_clients: &mut BTreeMap<String, String>,
    conditionals: &mut BTreeMap<String, v1::ConditionalOrderRecord>,
) -> Result<PrivateFrameOutcome, KrakenPrivateStreamDecodeError> {
    let sequence = required_u64(root, "sequence")?;
    let mut frame = collect_rows(array(root, "data")?, |value| {
        let row = object(value, "data[]")?;
        let order_id = optional_text(row, "order_id")?;
        let stated_client_order_id = optional_text(row, "cl_ord_id")?;
        if let (Some(order_id), Some(client_order_id)) = (order_id, stated_client_order_id) {
            if !client_order_id.is_empty() {
                order_clients.insert(order_id.to_owned(), client_order_id.to_owned());
            }
        }
        let exec_type = text(row, "exec_type")?;
        let fill_event = match exec_type {
            "trade" | "filled" => true,
            "pending_new" | "new" | "iceberg_refill" | "canceled" | "expired" | "amended"
            | "restated" | "status" => false,
            value => {
                return Err(KrakenPrivateStreamDecodeError::Unsupported {
                    field: "exec_type",
                    value: value.to_owned(),
                });
            }
        };
        order_state(text(row, "order_status")?)?;
        if !fill_event || is_zero(&decimal_field(row, "last_qty")?) {
            return Ok(RowOutcome::Skip);
        }
        let (_, identity) = instrument(v1::MarketType::Spot, text(row, "symbol")?)?;
        let (commission, commission_asset, rebate, rebate_asset) = spot_fees(row)?;
        let price = decimal_field(row, "last_price")?;
        let quantity = decimal_field(row, "last_qty")?;
        let exchange_order_id = text(row, "order_id")?.to_owned();
        // A trade row that states no client ID takes the order's ID from an
        // earlier event on this connection; a connection that stated none
        // reports the fill foreign.
        let client_order_id = stated_client_order_id
            .filter(|client_order_id| !client_order_id.is_empty())
            .map(str::to_owned)
            .or_else(|| order_clients.get(&exchange_order_id).cloned())
            .unwrap_or_default();
        let trade_id = text(row, "exec_id")?.to_owned();
        let fill = v1::FillRecord {
            is_maker_origin: Some(v1::ValueOrigin::Venue as i32),
            quote_quantity_origin: v1::ValueOrigin::Derived as i32,
            instrument: Some(identity),
            client_order_id: client_order_id.to_owned(),
            exchange_order_id,
            trade_id: trade_id.clone(),
            side: order_side(text(row, "side")?)? as i32,
            price: Some(price.clone()),
            quantity: Some(quantity.clone()),
            quote_quantity: Some(multiply_venue_decimals(&price, &quantity)?),
            commission: Some(commission),
            commission_asset: commission_asset
                .ok_or(KrakenPrivateStreamDecodeError::Missing("fees"))?,
            is_maker: Some(match text(row, "liquidity_ind")? {
                "m" => true,
                "t" => false,
                value => {
                    return Err(KrakenPrivateStreamDecodeError::Unsupported {
                        field: "liquidity_ind",
                        value: value.to_owned(),
                    });
                }
            }),
            transact_time: Some(rfc3339(
                text(row, "timestamp")?,
                v1::TimestampKind::SourceTransaction,
            )?),
            rebate,
            rebate_asset,
            realized_pnl: None,
            realized_pnl_asset: None,

            namespace: client_order_id.is_empty().then(|| "foreign".to_owned()),
            native_execution_type: None,
            forced_cause: None,
            position_side: None,
        };
        fill.validate_contract()?;
        Ok(RowOutcome::Event(Box::new(decoded_event(
            v1::MarketType::Spot,
            rfc3339(text(row, "timestamp")?, v1::TimestampKind::SourceEvent)?,
            Some(sequence),
            format!("fill:{}:{exec_type}:{trade_id}", fill.exchange_order_id),
            v1::private_event_payload::Payload::Fill(Box::new(fill)),
        )?)))
    });
    append_spot_conditionals(scope, root, sequence, &mut frame, conditionals)?;
    Ok(PrivateFrameOutcome::Data(frame))
}

/// What one row of a frame decoded to.
enum RowOutcome {
    Event(Box<DecodedPrivateEvent>),
    /// The row carries no fact EXI tracks.
    Skip,
    /// The row carries a fact only a venue snapshot proves.
    Reconcile,
}

/// Decode each row on its own: a row that does not decode is rejected alone
/// and the others still apply.
fn collect_rows<'a, I, F>(rows: I, mut decode: F) -> DecodedPrivateFrame
where
    I: IntoIterator<Item = &'a Value>,
    F: FnMut(&'a Value) -> Result<RowOutcome, KrakenPrivateStreamDecodeError>,
{
    let mut frame = DecodedPrivateFrame::events(Vec::new(), false);
    for value in rows {
        match decode(value) {
            Ok(RowOutcome::Event(event)) => frame.events.push(*event),
            Ok(RowOutcome::Skip) => {}
            Ok(RowOutcome::Reconcile) => frame.requires_snapshot_reconciliation = true,
            Err(error) => frame.rejected.push(error.to_string()),
        }
    }
    frame
}

fn decode_spot_balances(
    scope: &v1::ExecutionAccountScope,
    root: &Map<String, Value>,
    snapshot: bool,
) -> Result<PrivateFrameOutcome, KrakenPrivateStreamDecodeError> {
    let sequence = required_u64(root, "sequence")?;
    if snapshot {
        return Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
            Vec::new(),
            true,
        )));
    }
    let mut frame = collect_rows(array(root, "data")?, |value| {
        let row = object(value, "data[]")?;
        if text(row, "wallet_type")? != "spot" || text(row, "wallet_id")? != "main" {
            return Ok(RowOutcome::Skip);
        }
        let Ok(asset) = canonical_asset(text(row, "asset")?) else {
            return Ok(RowOutcome::Reconcile);
        };
        let timestamp = rfc3339(
            text(row, "timestamp")?,
            v1::TimestampKind::SourceTransaction,
        )?;
        let update = v1::PrivateBalanceUpdate {
            wallet: v1::WalletKind::Spot as i32,
            asset,
            patch: Some(v1::PrivateBalancePatch {
                total_balance: Some(decimal_field(row, "balance")?),
                source_time: Some(timestamp.clone()),
                ..Default::default()
            }),
        };
        update.validate_contract()?;
        Ok(RowOutcome::Event(Box::new(decoded_event(
            v1::MarketType::Spot,
            timestamp,
            Some(sequence),
            format!("balance:{}", text(row, "ledger_id")?),
            v1::private_event_payload::Payload::BalanceUpdate(update),
        )?)))
    });
    for value in array(root, "data")? {
        let ledger = (|| {
            let row = object(value, "data[]")?;
            if text(row, "wallet_type")? != "spot" || text(row, "wallet_id")? != "main" {
                return Ok(None);
            }
            let time = rfc3339(text(row, "timestamp")?, v1::TimestampKind::SourceEvent)?;
            let kind = text(row, "type")?;
            let record = v1::AccountLedgerRecord {
                account_scope: Some(scope.clone()),
                native_id: text(row, "ledger_id")?.to_owned(),
                native_kind: kind.to_owned(),
                asset: asset(text(row, "asset")?)?,
                signed_amount: Some(decimal_field(row, "amount")?),
                source_time: Some(time.clone()),
                order_id: None,
                transfer_id: if kind == "transfer" {
                    optional_text(row, "ref_id")?.map(str::to_owned)
                } else {
                    None
                },
                funding_id: None,
            };
            record.validate_contract()?;
            decoded_event(
                v1::MarketType::Spot,
                time,
                Some(sequence),
                format!("ledger:{}", record.native_id),
                v1::private_event_payload::Payload::LedgerEntry(Box::new(record)),
            )
            .map(Some)
        })();
        match ledger {
            Ok(Some(event)) => frame.events.push(event),
            Ok(None) => (),
            Err(error) => frame.rejected.push(error.to_string()),
        }
    }
    Ok(PrivateFrameOutcome::Data(frame))
}

/// One Kraken futures fill row is one execution fact. The row reports the
/// order's remaining quantity, not its cumulative executed economics, so the
/// order's executed quantities derive from the fill facts EXI records.
fn decode_futures_fills(
    root: &Map<String, Value>,
) -> Result<PrivateFrameOutcome, KrakenPrivateStreamDecodeError> {
    let frame = collect_rows(array(root, "fills")?, |value| {
        let row = object(value, "fills[]")?;
        // An order placed without a client order id states none; its fills
        // are foreign.
        let client_order_id = optional_text(row, "cli_ord_id")?.unwrap_or_default();
        let sequence = required_u64(row, "seq")?;
        let (metadata, identity) = instrument(v1::MarketType::Futures, text(row, "instrument")?)?;
        let fee = decimal_field(row, "fee_paid")?;
        let (commission, rebate) = signed_fee(&fee)?;
        let fee_asset = asset(text(row, "fee_currency")?)?;
        let exchange_order_id = text(row, "order_id")?.to_owned();
        let fill_type = text(row, "fill_type")?;
        let is_maker = match fill_type {
            "maker" => true,
            "taker" | "takerAfterEdit" => false,
            value => {
                return Err(KrakenPrivateStreamDecodeError::Unsupported {
                    field: "fill_type",
                    value: value.to_owned(),
                });
            }
        };
        let timestamp = milliseconds_timestamp(
            required_i64(row, "time")?,
            v1::TimestampKind::SourceTransaction,
        );
        let realized_pnl = optional_decimal_field(row, "realized_pnl")?;
        let fill_id = text(row, "fill_id")?.to_owned();
        let price = decimal_field(row, "price")?;
        let quantity = decimal_field(row, "qty")?;
        let quote_quantity = metadata
            .futures_quote_value(&quantity, &price)?
            .ok_or(KrakenPrivateStreamDecodeError::Missing("contract_size"))?;
        let fill = v1::FillRecord {
            is_maker_origin: Some(v1::ValueOrigin::Venue as i32),
            quote_quantity_origin: v1::ValueOrigin::Derived as i32,
            instrument: Some(identity),
            client_order_id: client_order_id.to_owned(),
            exchange_order_id,
            trade_id: fill_id.clone(),
            side: if required_bool(row, "buy")? {
                v1::OrderSide::Buy as i32
            } else {
                v1::OrderSide::Sell as i32
            },
            price: Some(price.clone()),
            quantity: Some(quantity.clone()),
            quote_quantity: Some(quote_quantity),
            commission: Some(commission),
            commission_asset: fee_asset.clone(),
            is_maker: Some(is_maker),
            transact_time: Some(timestamp.clone()),
            rebate: rebate.clone(),
            rebate_asset: rebate.map(|_| fee_asset),
            realized_pnl: realized_pnl.clone(),
            realized_pnl_asset: realized_pnl.map(|_| settlement_asset(&metadata)),

            namespace: client_order_id.is_empty().then(|| "foreign".to_owned()),
            native_execution_type: None,
            forced_cause: None,
            position_side: None,
        };
        fill.validate_contract()?;
        Ok(RowOutcome::Event(Box::new(decoded_event(
            v1::MarketType::Futures,
            timestamp,
            Some(sequence),
            format!("fill:{fill_id}"),
            v1::private_event_payload::Payload::Fill(Box::new(fill)),
        )?)))
    });
    Ok(PrivateFrameOutcome::Data(frame))
}

/// A Kraken futures order row reports the order's cumulative filled quantity
/// but no quote total for it. An open order is reported only while nothing is
/// filled, and a partially filled order's economics derive from the fill facts
/// EXI records; a cancel is reported with its filled quantity alone.
fn decode_futures_orders(
    scope: &v1::ExecutionAccountScope,
    root: &Map<String, Value>,
    orders: &mut BTreeMap<String, FuturesOrderFacts>,
    order_sequence: &mut VecDeque<String>,
    clients: &mut BTreeMap<String, String>,
) -> Result<PrivateFrameOutcome, KrakenPrivateStreamDecodeError> {
    let snapshot = text(root, "feed")? == "open_orders_verbose_snapshot";
    if snapshot {
        orders.clear();
        order_sequence.clear();
    }
    if !snapshot && required_bool(root, "is_cancel")? {
        let reason = text(root, "reason")?;
        // Without the order the frame states neither a time for the cancel nor
        // a filled quantity, so the venue's own order read answers it.
        let Some(order) = root.get("order") else {
            orders.remove(text(root, "order_id")?);
            return Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
                Vec::new(),
                true,
            )));
        };
        let row = object(order, "order")?;
        if super::orders::is_futures_conditional(text(row, "type")?) {
            let mut frame = DecodedPrivateFrame::events(Vec::new(), false);
            append_futures_conditionals(scope, root, &mut frame, clients)?;
            return Ok(PrivateFrameOutcome::Data(frame));
        }
        let (exchange_order_id, facts) = futures_order_facts(row)?;
        orders.remove(&exchange_order_id);
        let record = order_record(
            scope,
            &exchange_order_id,
            &facts,
            &decimal_field(row, "filled")?,
            futures_cancel_state(reason)?,
            reason,
        )?;
        let event = decoded_event(
            v1::MarketType::Futures,
            facts.update_time.clone(),
            None,
            format!("order:{exchange_order_id}"),
            v1::private_event_payload::Payload::Order(Box::new(record)),
        )?;
        return Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
            vec![event],
            false,
        )));
    }
    let rows: Vec<&Value> = if snapshot {
        array(root, "orders")?.iter().collect()
    } else {
        if required_bool(root, "is_cancel")? {
            return Err(KrakenPrivateStreamDecodeError::Unsupported {
                field: "is_cancel",
                value: "true with order payload".to_owned(),
            });
        }
        text(root, "reason")?;
        vec![field(root, "order")?]
    };
    let mut frame = collect_rows(rows, |value| {
        let row = object(value, "order")?;
        if super::orders::is_futures_conditional(text(row, "type")?) {
            return Ok(RowOutcome::Skip);
        }
        let (exchange_order_id, facts) = futures_order_facts(row)?;
        if orders
            .insert(exchange_order_id.clone(), facts.clone())
            .is_none()
        {
            order_sequence.push_back(exchange_order_id.clone());
        }
        while order_sequence.len() > MAX_FUTURES_ORDER_FLAGS {
            if let Some(evicted) = order_sequence.pop_front() {
                orders.remove(&evicted);
            }
        }
        let filled = decimal_field(row, "filled")?;
        if !is_zero(&filled) {
            return Ok(RowOutcome::Skip);
        }
        // The feed lists open orders, so a row that states no status is live.
        let status = optional_text(row, "status")?;
        let state = match status {
            Some(status) => order_state(status)?,
            None => VenueOrderState::Live,
        };
        let record = order_record(
            scope,
            &exchange_order_id,
            &facts,
            &filled,
            state,
            status.unwrap_or(""),
        )?;
        Ok(RowOutcome::Event(Box::new(decoded_event(
            v1::MarketType::Futures,
            facts.update_time.clone(),
            None,
            format!("order:{exchange_order_id}"),
            v1::private_event_payload::Payload::Order(Box::new(record)),
        )?)))
    });
    append_futures_conditionals(scope, root, &mut frame, clients)?;
    Ok(PrivateFrameOutcome::Data(frame))
}

/// One order fact from a Kraken futures order row. The row states the filled
/// quantity but no quote total, so the quote total is known only while
/// nothing is filled.
fn order_record(
    scope: &v1::ExecutionAccountScope,
    exchange_order_id: &str,
    facts: &FuturesOrderFacts,
    filled: &v1::ExactDecimal,
    state: VenueOrderState,
    venue_status: &str,
) -> Result<v1::OrderRecord, KrakenPrivateStreamDecodeError> {
    let (cumulative_quote_quantity, cumulative_quote_quantity_origin) = if is_zero(filled) {
        (Some(zero()?), Some(v1::ValueOrigin::Derived as i32))
    } else {
        (None, None)
    };
    let mut record = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(facts.instrument.clone()),
            client_order_id: facts.client_order_id.clone(),
            exchange_order_id: Some(exchange_order_id.to_owned()),
        }),
        executed_quantity: Some(filled.clone()),
        cumulative_quote_quantity,
        cumulative_quote_quantity_origin,
        source_time: Some(facts.update_time.clone()),
        ..Default::default()
    };
    OrderProvenance::new(
        state,
        venue_status,
        milliseconds_timestamp(epoch_ms_now()?, v1::TimestampKind::Producer),
    )
    .with_venue_cumulative_filled_quantity(filled.clone())
    .with_terminal_at(v1::Timestamp {
        kind: v1::TimestampKind::SourceEvent as i32,
        ..facts.update_time.clone()
    })
    .apply(&mut record)?;
    Ok(record)
}

/// The identity facts of one Kraken futures order row. An order placed
/// without a client order id states none.
fn futures_order_facts(
    row: &Map<String, Value>,
) -> Result<(String, FuturesOrderFacts), KrakenPrivateStreamDecodeError> {
    let client_order_id = optional_text(row, "cli_ord_id")?;
    let (_, instrument) = instrument(v1::MarketType::Futures, text(row, "instrument")?)?;
    match required_u64(row, "direction")? {
        0 | 1 => {}
        value => {
            return Err(KrakenPrivateStreamDecodeError::Unsupported {
                field: "direction",
                value: value.to_string(),
            });
        }
    }
    Ok((
        text(row, "order_id")?.to_owned(),
        FuturesOrderFacts {
            instrument,
            client_order_id: client_order_id.map(ToOwned::to_owned),
            update_time: milliseconds_timestamp(
                required_i64(row, "last_update_time")?,
                v1::TimestampKind::SourceTransaction,
            ),
        },
    ))
}

fn decode_futures_positions(
    root: &Map<String, Value>,
) -> Result<PrivateFrameOutcome, KrakenPrivateStreamDecodeError> {
    let sequence = required_u64(root, "seq")?;
    let timestamp = milliseconds_timestamp(
        required_i64(root, "timestamp")?,
        v1::TimestampKind::SourceEvent,
    );
    let frame = collect_rows(array(root, "positions")?, |value| {
        let row = object(value, "positions[]")?;
        let (metadata, identity) = instrument(v1::MarketType::Futures, text(row, "instrument")?)?;
        let quantity = decimal_field(row, "balance")?;
        if is_zero(&quantity) {
            return Ok(RowOutcome::Reconcile);
        }
        let mark = optional_decimal_field(row, "mark_price")?;
        let absolute = if compare_venue_decimals(&quantity, &zero()?)? == Ordering::Less {
            negate_venue_decimal(&quantity)?
        } else {
            quantity.clone()
        };
        let notional = match &mark {
            Some(mark) => metadata.futures_quote_value(&absolute, mark)?,
            None => None,
        };
        let canonical_symbol = identity.venue_symbol.clone();
        // Kraken states a fixed leverage only for an isolated position and
        // states no margin mode otherwise.
        let leverage = optional_integral_u32(row, "max_fixed_leverage")?;
        let position = v1::PositionRecord {
            notional_origin: notional.as_ref().map(|_| v1::ValueOrigin::Derived as i32),
            instrument: Some(identity),
            position_side: v1::PositionSide::OneWay as i32,
            quantity: Some(quantity),
            entry_price: optional_decimal_field(row, "entry_price")?,
            mark_price: mark,
            notional,
            unrealized_pnl: optional_decimal_field(row, "pnl")?,
            leverage,
            liquidation_price: None,
            leverage_value: leverage
                .map(|value| parse_venue_decimal(value.to_string().as_bytes()))
                .transpose()?,
            margin_mode: leverage.map(|_| v1::MarginMode::Isolated as i32),
            update_time: Some(timestamp.clone()),

            freshness: None,
        };
        position.validate_contract()?;
        Ok(RowOutcome::Event(Box::new(decoded_event(
            v1::MarketType::Futures,
            timestamp.clone(),
            Some(sequence),
            format!("position:{canonical_symbol}:{sequence}"),
            v1::private_event_payload::Payload::PositionUpdate(v1::PrivatePositionUpdate {
                position: Some(position),
            }),
        )?)))
    });
    Ok(PrivateFrameOutcome::Data(frame))
}

fn decoded_event(
    market_type: v1::MarketType,
    source_timestamp: v1::Timestamp,
    source_sequence: Option<u64>,
    venue_event_id: String,
    payload: v1::private_event_payload::Payload,
) -> Result<DecodedPrivateEvent, KrakenPrivateStreamDecodeError> {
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

fn spot_fees(row: &Map<String, Value>) -> Result<PrivateFeeFacts, KrakenPrivateStreamDecodeError> {
    let fees = array(row, "fees")?;
    if fees.is_empty() {
        return Err(KrakenPrivateStreamDecodeError::Missing("fees"));
    }
    let mut total = zero()?;
    let mut fee_asset_name = None;
    for value in fees {
        let fee = object(value, "fees[]")?;
        let fee_asset = asset(text(fee, "asset")?)?;
        if fee_asset_name
            .as_ref()
            .is_some_and(|expected| expected != &fee_asset)
        {
            return Err(KrakenPrivateStreamDecodeError::InvalidFee);
        }
        fee_asset_name = Some(fee_asset);
        total = crate::venue::add_venue_decimals(&total, &decimal_field(fee, "qty")?)?;
    }
    let (commission, rebate) = signed_fee(&total)?;
    Ok((
        commission.clone(),
        (!is_zero(&commission))
            .then(|| fee_asset_name.clone())
            .flatten(),
        rebate.clone(),
        rebate.and(fee_asset_name),
    ))
}

fn signed_fee(
    value: &v1::ExactDecimal,
) -> Result<(v1::ExactDecimal, Option<v1::ExactDecimal>), KrakenPrivateStreamDecodeError> {
    match compare_venue_decimals(value, &zero()?)? {
        Ordering::Less => Ok((zero()?, Some(negate_venue_decimal(value)?))),
        Ordering::Equal | Ordering::Greater => Ok((value.clone(), None)),
    }
}

fn settlement_asset(metadata: &KrakenInstrument) -> String {
    if metadata.instrument_type == "futures_inverse" {
        metadata.base_asset.clone()
    } else {
        metadata.quote_asset.clone()
    }
}

fn instrument(
    market: v1::MarketType,
    wire_symbol: &str,
) -> Result<
    (std::sync::Arc<KrakenInstrument>, v1::InstrumentIdentity),
    KrakenPrivateStreamDecodeError,
> {
    let metadata = instrument_for_wire(market, wire_symbol)?.ok_or(
        KrakenPrivateStreamDecodeError::Unsupported {
            field: "instrument",
            value: wire_symbol.to_owned(),
        },
    )?;
    let identity = v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Kraken,
            market,
            &metadata.canonical_symbol,
        ),
        venue: v1::ExiVenue::Kraken as i32,
        market_type: market as i32,
        venue_symbol: metadata.canonical_symbol.clone(),
    };
    identity.validate_contract()?;
    Ok((metadata, identity))
}

fn order_side(value: &str) -> Result<v1::OrderSide, KrakenPrivateStreamDecodeError> {
    match value {
        "buy" => Ok(v1::OrderSide::Buy),
        "sell" => Ok(v1::OrderSide::Sell),
        _ => Err(KrakenPrivateStreamDecodeError::Unsupported {
            field: "side",
            value: value.to_owned(),
        }),
    }
}

/// Classifies one raw Kraken spot order status.
///
/// `pending_new`, `new` and `partially_filled` all mean the order can still
/// execute, so they are live in EXI's three-state model.
fn order_state(value: &str) -> Result<VenueOrderState, KrakenPrivateStreamDecodeError> {
    match value {
        "pending_new" | "new" | "partially_filled" => Ok(VenueOrderState::Live),
        "filled" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        "canceled" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled)),
        "expired" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Expired)),
        _ => Err(KrakenPrivateStreamDecodeError::Unsupported {
            field: "order_status",
            value: value.to_owned(),
        }),
    }
}

fn futures_cancel_state(reason: &str) -> Result<VenueOrderState, KrakenPrivateStreamDecodeError> {
    match reason {
        "full_fill" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        "contract_expired" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Expired)),
        "not_enough_margin"
        | "ioc_order_failed_because_it_would_not_be_executed"
        | "post_order_failed_because_it_would_filled"
        | "would_execute_self"
        | "would_not_reduce_position"
        | "order_for_edit_not_found" => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected))
        }
        "liquidation"
        | "stop_order_triggered"
        | "cancelled_by_user"
        | "market_inactive"
        | "cancelled_by_admin"
        | "dead_man_switch" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled)),
        _ => Err(KrakenPrivateStreamDecodeError::Unsupported {
            field: "reason",
            value: reason.to_owned(),
        }),
    }
}

fn object<'a>(
    value: &'a Value,
    field: &'static str,
) -> Result<&'a Map<String, Value>, KrakenPrivateStreamDecodeError> {
    value
        .as_object()
        .ok_or(KrakenPrivateStreamDecodeError::Missing(field))
}

fn field<'a>(
    row: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a Value, KrakenPrivateStreamDecodeError> {
    row.get(field)
        .ok_or(KrakenPrivateStreamDecodeError::Missing(field))
}

fn array<'a>(
    row: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a [Value], KrakenPrivateStreamDecodeError> {
    field(row, name)?
        .as_array()
        .map(Vec::as_slice)
        .ok_or(KrakenPrivateStreamDecodeError::Missing(name))
}

fn text<'a>(
    row: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a str, KrakenPrivateStreamDecodeError> {
    field(row, name)?
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or(KrakenPrivateStreamDecodeError::Missing(name))
}

fn optional_text<'a>(
    row: &'a Map<String, Value>,
    field: &'static str,
) -> Result<Option<&'a str>, KrakenPrivateStreamDecodeError> {
    match row.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.is_empty() => Ok(None),
        Some(value) => value
            .as_str()
            .filter(|value| !value.is_empty())
            .map(Some)
            .ok_or(KrakenPrivateStreamDecodeError::Missing(field)),
    }
}

fn required_bool(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<bool, KrakenPrivateStreamDecodeError> {
    field(row, name)?
        .as_bool()
        .ok_or_else(|| KrakenPrivateStreamDecodeError::Unsupported {
            field: name,
            value: row[name].to_string(),
        })
}

fn required_u64(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<u64, KrakenPrivateStreamDecodeError> {
    field(row, name)?
        .as_u64()
        .ok_or_else(|| KrakenPrivateStreamDecodeError::Unsupported {
            field: name,
            value: row[name].to_string(),
        })
}

fn required_i64(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<i64, KrakenPrivateStreamDecodeError> {
    field(row, name)?
        .as_i64()
        .ok_or_else(|| KrakenPrivateStreamDecodeError::Unsupported {
            field: name,
            value: row[name].to_string(),
        })
}

fn optional_integral_u32(
    row: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<u32>, KrakenPrivateStreamDecodeError> {
    optional_decimal_field(row, field)?
        .map(|value| {
            format_venue_decimal(&value)
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                .ok_or_else(|| KrakenPrivateStreamDecodeError::Unsupported {
                    field,
                    value: row[field].to_string(),
                })
        })
        .transpose()
}

fn decimal_field(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<v1::ExactDecimal, KrakenPrivateStreamDecodeError> {
    decimal_value(field(row, name)?, name)
}

fn optional_decimal_field(
    row: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, KrakenPrivateStreamDecodeError> {
    match row.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => Ok(Some(decimal_value(value, field)?)),
    }
}

fn decimal_value(
    value: &Value,
    field: &'static str,
) -> Result<v1::ExactDecimal, KrakenPrivateStreamDecodeError> {
    let token = match value {
        Value::String(value) if !value.is_empty() => value.clone(),
        Value::Number(value) => value.to_string(),
        _ => return Err(KrakenPrivateStreamDecodeError::Missing(field)),
    };
    Ok(parse_venue_decimal(token.as_bytes())?)
}

fn asset(value: &str) -> Result<String, KrakenPrivateStreamDecodeError> {
    canonical_asset(value).map_err(|_| KrakenPrivateStreamDecodeError::Unsupported {
        field: "asset",
        value: value.to_owned(),
    })
}

fn rfc3339(
    value: &str,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, KrakenPrivateStreamDecodeError> {
    let parsed = OffsetDateTime::parse(value, &Rfc3339).map_err(|_| {
        KrakenPrivateStreamDecodeError::Unsupported {
            field: "timestamp",
            value: value.to_owned(),
        }
    })?;
    let epoch_value = i64::try_from(parsed.unix_timestamp_nanos()).map_err(|_| {
        KrakenPrivateStreamDecodeError::Unsupported {
            field: "timestamp",
            value: value.to_owned(),
        }
    })?;
    Ok(v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Nanoseconds as i32,
        kind: kind as i32,
    })
}

fn milliseconds_timestamp(epoch_value: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}

fn zero() -> Result<v1::ExactDecimal, KrakenPrivateStreamDecodeError> {
    Ok(parse_venue_decimal(b"0")?)
}

fn is_zero(value: &v1::ExactDecimal) -> bool {
    value.unscaled.iter().all(|byte| *byte == 0)
}

fn append_spot_conditionals(
    scope: &v1::ExecutionAccountScope,
    root: &Map<String, Value>,
    sequence: u64,
    frame: &mut DecodedPrivateFrame,
    conditionals: &mut BTreeMap<String, v1::ConditionalOrderRecord>,
) -> Result<(), KrakenPrivateStreamDecodeError> {
    for value in array(root, "data")? {
        let event: Result<Option<DecodedPrivateEvent>, KrakenPrivateStreamDecodeError> = (|| {
            let row = object(value, "data[]")?;
            let parent = optional_text(row, "ord_ref_id")?;
            let native_id = text(row, "order_id")?;
            let previous = conditionals.get(parent.unwrap_or(native_id));
            let order_type = optional_text(row, "order_type")?;
            if !order_type.is_some_and(super::orders::is_spot_conditional)
                && row.get("contingent").is_none()
                && parent.is_none()
                && previous.is_none()
            {
                return Ok(None);
            }
            let instrument = match optional_text(row, "symbol")? {
                Some(symbol) => instrument(v1::MarketType::Spot, symbol)?.1,
                None => previous
                    .and_then(|record| record.selector.as_ref())
                    .and_then(|selector| selector.instrument.clone())
                    .ok_or(KrakenPrivateStreamDecodeError::Missing("symbol"))?,
            };
            let time = rfc3339(text(row, "timestamp")?, v1::TimestampKind::SourceEvent)?;
            let child_orders = if parent.is_some() {
                vec![v1::OrderReference {
                    account_scope: Some(scope.clone()),
                    instrument: Some(instrument.clone()),
                    client_order_id: optional_text(row, "cl_ord_id")?.map(str::to_owned),
                    exchange_order_id: Some(native_id.to_owned()),
                }]
            } else {
                vec![]
            };
            let record = v1::ConditionalOrderRecord {
                selector: Some(v1::ConditionalOrderSelector {
                    account_scope: Some(scope.clone()),
                    instrument: Some(instrument),
                    id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                        parent.unwrap_or(native_id).to_owned(),
                    )),
                    kind: if parent.is_none() {
                        order_type
                            .and_then(super::orders::conditional_kind)
                            .or_else(|| {
                                previous
                                    .and_then(|record| record.selector.as_ref())
                                    .and_then(|s| s.kind)
                            })
                    } else {
                        None
                    },
                }),
                specification: None,
                native_status: if parent.is_none() {
                    Some(text(row, "order_status")?.to_owned())
                } else {
                    None
                },
                child_orders,
                parent_client_conditional_id: if parent.is_none() {
                    optional_text(row, "cl_ord_id")?.map(str::to_owned)
                } else {
                    None
                }
                .or_else(|| {
                    previous.and_then(|record| record.parent_client_conditional_id.clone())
                }),
                observed_at: Some(milliseconds_timestamp(
                    epoch_ms_now()?,
                    v1::TimestampKind::Producer,
                )),
                source_time: Some(time.clone()),
            };
            record.validate_contract()?;
            if parent.is_none() {
                conditionals.insert(native_id.to_owned(), record.clone());
            }
            let event = decoded_event(
                v1::MarketType::Spot,
                time,
                Some(sequence),
                format!("conditional:{native_id}:{}", text(row, "exec_type")?),
                v1::private_event_payload::Payload::ConditionalOrder(Box::new(record)),
            )?;
            Ok(Some(event))
        })(
        );
        match event {
            Ok(Some(event)) => frame.events.push(event),
            Ok(None) => (),
            Err(e) => frame.rejected.push(e.to_string()),
        }
    }
    Ok(())
}
fn append_futures_conditionals(
    scope: &v1::ExecutionAccountScope,
    root: &Map<String, Value>,
    frame: &mut DecodedPrivateFrame,
    clients: &mut BTreeMap<String, String>,
) -> Result<(), KrakenPrivateStreamDecodeError> {
    let snapshot = text(root, "feed")? == "open_orders_verbose_snapshot";
    let rows: Vec<&Value> = if snapshot {
        array(root, "orders")?.iter().collect()
    } else {
        root.get("order").into_iter().collect()
    };
    for value in rows {
        let event: Result<Option<DecodedPrivateEvent>, KrakenPrivateStreamDecodeError> = (|| {
            let row = object(value, "order")?;
            if !super::orders::is_futures_conditional(text(row, "type")?) {
                return Ok(None);
            }
            let (_, instrument) = instrument(v1::MarketType::Futures, text(row, "instrument")?)?;
            let native_id = text(row, "order_id")?;
            if let Some(id) = optional_text(row, "cli_ord_id")? {
                clients.insert(native_id.to_owned(), id.to_owned());
            }
            let time = milliseconds_timestamp(
                required_i64(row, "last_update_time")?,
                v1::TimestampKind::SourceEvent,
            );
            let record = v1::ConditionalOrderRecord {
                selector: Some(v1::ConditionalOrderSelector {
                    account_scope: Some(scope.clone()),
                    instrument: Some(instrument),
                    id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                        native_id.to_owned(),
                    )),
                    kind: super::orders::conditional_kind(text(row, "type")?),
                }),
                specification: None,
                native_status: if snapshot {
                    None
                } else {
                    Some(text(root, "reason")?.to_owned())
                },
                child_orders: vec![],
                parent_client_conditional_id: clients.get(native_id).cloned(),
                observed_at: Some(milliseconds_timestamp(
                    epoch_ms_now()?,
                    v1::TimestampKind::Producer,
                )),
                source_time: Some(time.clone()),
            };
            record.validate_contract()?;
            let event = decoded_event(
                v1::MarketType::Futures,
                time,
                None,
                format!("conditional:{native_id}"),
                v1::private_event_payload::Payload::ConditionalOrder(Box::new(record)),
            )?;
            Ok(Some(event))
        })(
        );
        match event {
            Ok(Some(event)) => frame.events.push(event),
            Ok(None) => (),
            Err(e) => frame.rejected.push(e.to_string()),
        }
    }
    Ok(())
}
