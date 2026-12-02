use super::catalog::{futures_contract, FuturesContract, MexcCatalogError};
use crate::clock::{epoch_ms_now, ExiClockError};
use crate::venue::{
    add_venue_decimals, authenticated_from_slice, compare_venue_decimals, is_zero_decimal,
    multiply_venue_decimals, negate_venue_decimal, parse_venue_decimal, OrderProvenance,
    VenueDecimalError, VenueOrderState,
};
use crate::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};
use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};
use serde_json::{Map, Value};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use thiserror::Error;

const PRIVATE_ORDER_CHANNEL: &str = "push.personal.order";
const PRIVATE_DEAL_CHANNEL: &str = "push.personal.order.deal";
const PRIVATE_POSITION_CHANNEL: &str = "push.personal.position";
const PRIVATE_ASSET_CHANNEL: &str = "push.personal.asset";
const PRIVATE_POSITION_MODE_CHANNEL: &str = "push.personal.position.mode";

#[derive(Debug, Error)]
pub enum MexcFuturesPrivateStreamDecodeError {
    #[error("invalid MEXC futures private-stream JSON")]
    Json(#[from] serde_json::Error),
    #[error("MEXC futures private-stream frame omitted {0}")]
    Missing(&'static str),
    #[error("MEXC futures contract {0} has no size until a futures catalog read states it")]
    UnknownContractSize(String),
    #[error(transparent)]
    Catalog(#[from] MexcCatalogError),
    #[error("MEXC futures private-stream channel is unsupported: {0}")]
    UnsupportedChannel(String),
    #[error("MEXC futures private-stream field {field} contains unsupported value {value}")]
    Unsupported { field: &'static str, value: String },
    #[error("MEXC futures private deal has no durable order identity for order {0}")]
    MissingOrderIdentity(String),
    #[error("MEXC futures private order identity changed for exchange order {0}")]
    IdentityMismatch(String),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcFuturesPrivateOrderIdentity {
    pub client_order_id: String,
    pub order_type: v1::OrderType,
    pub position_side: v1::PositionSide,
    pub reduce_only: bool,
    /// The side every fill of this order takes, when its type fixes it: a
    /// post-only order only makes, a market order only takes.
    pub fill_is_maker: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MexcFuturesPositionMode {
    Hedge,
    OneWay,
}

#[derive(Debug, Default)]
pub struct MexcFuturesPrivateFrameDecoder {
    order_identities: BTreeMap<String, MexcFuturesPrivateOrderIdentity>,
    position_mode: Option<MexcFuturesPositionMode>,
}

impl MexcFuturesPrivateFrameDecoder {
    #[must_use]
    pub fn with_order_identities(
        order_identities: BTreeMap<String, MexcFuturesPrivateOrderIdentity>,
    ) -> Self {
        Self {
            order_identities,
            position_mode: None,
        }
    }

    #[must_use]
    pub const fn position_mode(&self) -> Option<MexcFuturesPositionMode> {
        self.position_mode
    }

    pub fn remember_order_identity(
        &mut self,
        exchange_order_id: String,
        identity: MexcFuturesPrivateOrderIdentity,
    ) -> Result<(), MexcFuturesPrivateStreamDecodeError> {
        if let Some(existing) = self.order_identities.get(&exchange_order_id) {
            if existing != &identity {
                return Err(MexcFuturesPrivateStreamDecodeError::IdentityMismatch(
                    exchange_order_id,
                ));
            }
            return Ok(());
        }
        self.order_identities.insert(exchange_order_id, identity);
        Ok(())
    }

    pub fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
    ) -> Result<PrivateFrameOutcome, MexcFuturesPrivateStreamDecodeError> {
        let document: Value = authenticated_from_slice(body)?;
        let root = object(&document, "root")?;
        let channel = string(root, "channel")?;
        // Epoch 0 is not a frame time. Channels that carry no event never read
        // it; the ones that stamp an event demand the real thing.
        let source_time_ms = optional_integer(root, "ts")?;
        let mut frame = DecodedPrivateFrame::events(Vec::new(), false);
        match channel {
            PRIVATE_ORDER_CHANNEL => {
                frame
                    .events
                    .push(self.decode_order(scope, root, frame_time_ms(source_time_ms)?)?)
            }
            PRIVATE_DEAL_CHANNEL => frame
                .events
                .push(self.decode_deal(root, frame_time_ms(source_time_ms)?)?),
            PRIVATE_ASSET_CHANNEL => {
                for event in decode_assets(root, frame_time_ms(source_time_ms)?)? {
                    frame.push(event);
                }
            }
            PRIVATE_POSITION_CHANNEL => {
                let time = frame_time_ms(source_time_ms)?;
                frame.events.push(decode_position(root, time)?);
                let row = object(field(root, "data")?, "data")?;
                if integer(row, "state")? == 3 {
                    let row = Value::Object(row.clone());
                    let event = super::coverage::position_record(&row, scope, None, time)
                        .map_err(|message| MexcFuturesPrivateStreamDecodeError::Unsupported {
                            field: "position history",
                            value: message,
                        })
                        .and_then(|record| {
                            decoded_event(
                                time,
                                None,
                                format!("position-history:{}:{time}", record.native_id),
                                v1::private_event_payload::Payload::PositionHistory(Box::new(
                                    record,
                                )),
                            )
                        });
                    frame.push(event);
                }
            }
            PRIVATE_POSITION_MODE_CHANNEL => self.decode_position_mode(root)?,
            "rs.login" | "rs.personal.filter" | "pong" => {}
            "rs.error" => {
                return Ok(PrivateFrameOutcome::SessionInvalidated {
                    source_timestamp: timestamp(
                        frame_time_ms(source_time_ms)?,
                        v1::TimestampKind::SourceEvent,
                    )?,
                });
            }
            value => {
                return Err(MexcFuturesPrivateStreamDecodeError::UnsupportedChannel(
                    value.to_owned(),
                ));
            }
        }
        Ok(PrivateFrameOutcome::Data(frame))
    }

    /// One MEXC futures order frame reports the order's own state and cumulative
    /// quantity, which is the order fact and nothing else.
    fn decode_order(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        root: &Map<String, Value>,
        source_time_ms: i64,
    ) -> Result<DecodedPrivateEvent, MexcFuturesPrivateStreamDecodeError> {
        let row = object(field(root, "data")?, "data")?;
        let exchange_order_id = stringish(row, "orderId")?;
        let client_order_id = stringish(row, "externalOid")?;
        let side_code = integer(row, "side")?;
        let venue_order_type = integer(row, "orderType")?;
        let identity = MexcFuturesPrivateOrderIdentity {
            client_order_id: client_order_id.clone(),
            order_type: order_type(venue_order_type)?,
            position_side: position_side(side_code)?,
            reduce_only: matches!(side_code, 2 | 4),
            // Type 2 is post-only and type 5 is market.
            fill_is_maker: match venue_order_type {
                2 => Some(true),
                5 => Some(false),
                _ => None,
            },
        };
        self.remember_order_identity(exchange_order_id.clone(), identity.clone())?;
        let native_symbol = string(row, "symbol")?;
        let contract = contract(native_symbol)?;
        let volume = decimal(row, "vol")?;
        let filled = decimal(row, "dealVol")?;
        let executed_quantity = contract.base_quantity(&filled)?;
        let state_code = integer(row, "state")?;
        let venue_status = state_code.to_string();
        let state = order_state(
            state_code,
            &volume,
            &filled,
            optional_integer(row, "errorCode")?,
        )?;
        // The average price is rounded, so the quote total is only the venue's own.
        let (cumulative_quote_quantity, cumulative_quote_quantity_origin) =
            match optional_decimal(row, "dealAmount")? {
                Some(amount) => (Some(amount), Some(v1::ValueOrigin::Venue as i32)),
                None if is_zero_decimal(&filled) => {
                    (Some(zero()?), Some(v1::ValueOrigin::Derived as i32))
                }
                None => (None, None),
            };
        // The order's own time, or none.
        let event_time_ms = optional_integer(row, "updateTime")?
            .or(optional_integer(row, "createTime")?)
            .ok_or(MexcFuturesPrivateStreamDecodeError::Missing(
                "updateTime/createTime",
            ))?;
        let mut record = v1::OrderRecord {
            order: Some(v1::OrderReference {
                account_scope: Some(scope.clone()),
                instrument: Some(futures_instrument(&canonical_symbol(native_symbol)?)),
                client_order_id: Some(client_order_id),
                exchange_order_id: Some(exchange_order_id.clone()),
            }),
            executed_quantity: Some(executed_quantity.clone()),
            cumulative_quote_quantity,
            cumulative_quote_quantity_origin,
            position_side: Some(identity.position_side as i32),
            position_side_origin: Some(v1::ValueOrigin::Venue as i32),
            source_time: Some(timestamp(
                event_time_ms,
                v1::TimestampKind::SourceTransaction,
            )?),
            ..Default::default()
        };
        OrderProvenance::new(
            state,
            &venue_status,
            timestamp(epoch_ms_now()?, v1::TimestampKind::Producer)?,
        )
        .with_venue_cumulative_filled_quantity(executed_quantity)
        .with_terminal_at(timestamp(event_time_ms, v1::TimestampKind::SourceEvent)?)
        .apply(&mut record)?;
        decoded_event(
            source_time_ms,
            optional_u64(row, "version")?,
            format!("order:{exchange_order_id}:{venue_status}:{event_time_ms}"),
            v1::private_event_payload::Payload::Order(Box::new(record)),
        )
    }

    fn decode_deal(
        &mut self,
        root: &Map<String, Value>,
        source_time_ms: i64,
    ) -> Result<DecodedPrivateEvent, MexcFuturesPrivateStreamDecodeError> {
        let row = object(field(root, "data")?, "data")?;
        let exchange_order_id = stringish(row, "orderId")?;
        let identity = self
            .order_identities
            .get(&exchange_order_id)
            .cloned()
            .ok_or_else(|| {
                MexcFuturesPrivateStreamDecodeError::MissingOrderIdentity(exchange_order_id.clone())
            })?;
        if let Some(observed) = optional_string(row, "externalOid")? {
            if observed != identity.client_order_id {
                return Err(MexcFuturesPrivateStreamDecodeError::IdentityMismatch(
                    exchange_order_id,
                ));
            }
        }
        let side_code = integer(row, "side")?;
        if position_side(side_code)? != identity.position_side
            || matches!(side_code, 2 | 4) != identity.reduce_only
        {
            return Err(MexcFuturesPrivateStreamDecodeError::IdentityMismatch(
                exchange_order_id,
            ));
        }
        let trade_id = stringish(row, "id")?;
        let native_symbol = string(row, "symbol")?;
        let price = decimal(row, "price")?;
        let quantity = contract(native_symbol)?.base_quantity(&decimal(row, "vol")?)?;
        let transact_time_ms = integer(row, "timestamp")?;
        let commission = sum_fee(row, &quantity)?;
        let (is_maker, is_maker_origin) = match optional_bool(row, "isTaker")? {
            Some(is_taker) => (Some(!is_taker), Some(v1::ValueOrigin::Venue as i32)),
            None => (
                identity.fill_is_maker,
                identity
                    .fill_is_maker
                    .map(|_| v1::ValueOrigin::Derived as i32),
            ),
        };
        let fill = v1::FillRecord {
            is_maker_origin,
            quote_quantity_origin: v1::ValueOrigin::Derived as i32,
            instrument: Some(futures_instrument(&canonical_symbol(native_symbol)?)),
            client_order_id: identity.client_order_id,
            exchange_order_id,
            trade_id: trade_id.clone(),
            side: side(side_code)? as i32,
            price: Some(price.clone()),
            quantity: Some(quantity.clone()),
            quote_quantity: Some(multiply_venue_decimals(&price, &quantity)?),
            commission: Some(commission),
            commission_asset: optional_string(row, "feeCurrency")?
                .ok_or(MexcFuturesPrivateStreamDecodeError::Missing("feeCurrency"))?,
            is_maker,
            transact_time: Some(timestamp(
                transact_time_ms,
                v1::TimestampKind::SourceTransaction,
            )?),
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
        decoded_event(
            source_time_ms,
            None,
            format!("fill:{trade_id}"),
            v1::private_event_payload::Payload::Fill(Box::new(fill)),
        )
    }

    fn decode_position_mode(
        &mut self,
        root: &Map<String, Value>,
    ) -> Result<(), MexcFuturesPrivateStreamDecodeError> {
        let row = object(field(root, "data")?, "data")?;
        self.position_mode = Some(match integer(row, "positionMode")? {
            1 => MexcFuturesPositionMode::Hedge,
            2 => MexcFuturesPositionMode::OneWay,
            value => {
                return Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
                    field: "positionMode",
                    value: value.to_string(),
                });
            }
        });
        Ok(())
    }
}

/// Each asset row is its own balance event: a row that does not decode is
/// rejected alone.
#[allow(clippy::type_complexity)]
fn decode_assets(
    root: &Map<String, Value>,
    source_time_ms: i64,
) -> Result<
    Vec<Result<DecodedPrivateEvent, MexcFuturesPrivateStreamDecodeError>>,
    MexcFuturesPrivateStreamDecodeError,
> {
    let data = field(root, "data")?;
    let rows = match data {
        Value::Array(rows) => rows.iter().collect::<Vec<_>>(),
        Value::Object(_) => vec![data],
        _ => return Err(MexcFuturesPrivateStreamDecodeError::Missing("data")),
    };
    Ok(rows
        .into_iter()
        .map(|value| {
            let row = object(value, "data")?;
            let asset = string(row, "currency")?.to_owned();
            // The asset channel states each row as currency, positionMargin,
            // frozenBalance, availableBalance and bonus, with no time of its
            // own: the frame's time is the venue's time for the change
            // (documented schema, read 2026-10-02, and the reason every asset
            // frame was rejected while this asked for a per-row `timestamp`).
            let clear_time_ms = optional_integer(row, "timestamp")?.unwrap_or(source_time_ms);
            decoded_event(
                source_time_ms,
                None,
                format!("asset:{asset}:{clear_time_ms}"),
                v1::private_event_payload::Payload::BalanceUpdate(v1::PrivateBalanceUpdate {
                    wallet: v1::WalletKind::Futures as i32,
                    asset,
                    patch: Some(v1::PrivateBalancePatch {
                        // The push states no cash balance; the account read does.
                        // It states a frozen balance and a position margin, and
                        // the futures wallet owns no field for either.
                        available_balance: optional_decimal(row, "availableBalance")?,
                        source_time: Some(timestamp(
                            clear_time_ms,
                            v1::TimestampKind::SourceTransaction,
                        )?),
                        ..Default::default()
                    }),
                }),
            )
        })
        .collect())
}

fn decode_position(
    root: &Map<String, Value>,
    source_time_ms: i64,
) -> Result<DecodedPrivateEvent, MexcFuturesPrivateStreamDecodeError> {
    let row = object(field(root, "data")?, "data")?;
    let native_symbol = string(row, "symbol")?;
    let hold_volume = decimal(row, "holdVol")?;
    // A position row states its volume in contracts and no contract size: the
    // size is the catalog's fact, and the row states one only sometimes.
    let contract_size = match optional_decimal(row, "contractSize")? {
        Some(stated) => {
            require_positive(&stated, "contractSize")?;
            stated
        }
        None => contract(native_symbol)?.contract_size(),
    };
    let symbol = canonical_symbol(native_symbol)?;
    // The position channel also publishes the update that closes a position:
    // holdVol 0, with the zero prices the venue then states. That is the venue
    // saying the position is flat, so it is reported with a zero quantity
    // rather than dropped, which would leave the picture holding a position the
    // venue no longer has.
    let flat = compare_venue_decimals(&hold_volume, &zero()?)? != Ordering::Greater;
    if !flat {
        require_positive(&hold_volume, "holdVol")?;
    }
    // MEXC counts positions in contracts; EXI reports base units.
    let size = multiply_venue_decimals(&hold_volume, &contract_size)?;
    let position_type = integer(row, "positionType")?;
    let quantity = match position_type {
        1 => size.clone(),
        2 => negate_venue_decimal(&size)?,
        value => {
            return Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
                field: "positionType",
                value: value.to_string(),
            });
        }
    };
    let mark_price = match optional_decimal(row, "fairPrice")? {
        Some(value) => Some(value),
        None => optional_decimal(row, "markPrice")?,
    };
    if !flat {
        if let Some(mark_price) = &mark_price {
            require_positive(mark_price, "fairPrice/markPrice")?;
        }
    }
    let entry_price = optional_decimal(row, "holdAvgPrice")?;
    if !flat {
        if let Some(entry_price) = &entry_price {
            require_positive(entry_price, "holdAvgPrice")?;
        }
    }
    let notional = mark_price
        .as_ref()
        .map(|mark_price| multiply_venue_decimals(&size, mark_price))
        .transpose()?;
    let unrealized_pnl = match optional_decimal(row, "unrealizedPnl")? {
        Some(value) => Some(value),
        None => optional_decimal(row, "unrealized")?,
    };
    let update_time_ms = integer(row, "updateTime")?;
    let position = v1::PositionRecord {
        notional_origin: notional.as_ref().map(|_| v1::ValueOrigin::Derived as i32),
        instrument: Some(futures_instrument(&symbol)),
        position_side: if position_type == 1 {
            v1::PositionSide::Long as i32
        } else {
            v1::PositionSide::Short as i32
        },
        quantity: Some(quantity),
        entry_price,
        mark_price,
        notional,
        unrealized_pnl,
        liquidation_price: None,
        leverage_value: optional_integer(row, "leverage")?
            .filter(|value| *value > 0)
            .map(|value| crate::venue::parse_venue_decimal(value.to_string().as_bytes()))
            .transpose()?,
        leverage: optional_integer(row, "leverage")?
            .and_then(|value| u32::try_from(value).ok().filter(|value| *value > 0)),
        margin_mode: Some(match integer(row, "openType")? {
            1 => v1::MarginMode::Isolated as i32,
            2 => v1::MarginMode::Cross as i32,
            value => {
                return Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
                    field: "openType",
                    value: value.to_string(),
                });
            }
        }),
        update_time: Some(timestamp(
            update_time_ms,
            v1::TimestampKind::SourceTransaction,
        )?),

        freshness: None,
    };
    position.validate_contract()?;
    decoded_event(
        source_time_ms,
        optional_u64(row, "version")?,
        format!("position:{symbol}:{position_type}:{update_time_ms}"),
        v1::private_event_payload::Payload::PositionUpdate(v1::PrivatePositionUpdate {
            position: Some(position),
        }),
    )
}

fn decoded_event(
    source_time_ms: i64,
    source_sequence: Option<u64>,
    venue_event_id: String,
    payload: v1::private_event_payload::Payload,
) -> Result<DecodedPrivateEvent, MexcFuturesPrivateStreamDecodeError> {
    let payload = v1::PrivateEventPayload {
        payload: Some(payload),
    };
    payload.validate_contract()?;
    Ok(DecodedPrivateEvent {
        market_type: v1::MarketType::Futures,
        source_timestamp: timestamp(source_time_ms, v1::TimestampKind::SourceEvent)?,
        source_sequence,
        venue_event_id,
        payload,
    })
}

/// Classifies one MEXC futures order state.
///
/// States 1, 2 and an unfinished 3 all mean the order can still execute, so
/// they are live in EXI's three-state model. State 5 is the venue's failure
/// state: the order errors it names are the venue's own cancellation, and every
/// other failure is a rejection.
fn order_state(
    state: i64,
    volume: &v1::ExactDecimal,
    filled: &v1::ExactDecimal,
    error_code: Option<i64>,
) -> Result<VenueOrderState, MexcFuturesPrivateStreamDecodeError> {
    match state {
        1 | 2 => Ok(VenueOrderState::Live),
        3 if compare_venue_decimals(filled, volume)? != Ordering::Less => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled))
        }
        3 => Ok(VenueOrderState::Live),
        4 => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled)),
        5 if matches!(error_code, Some(18..=21)) => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled))
        }
        5 => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected)),
        value => Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
            field: "state",
            value: value.to_string(),
        }),
    }
}

fn side(value: i64) -> Result<v1::OrderSide, MexcFuturesPrivateStreamDecodeError> {
    match value {
        1 | 2 => Ok(v1::OrderSide::Buy),
        3 | 4 => Ok(v1::OrderSide::Sell),
        value => Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
            field: "side",
            value: value.to_string(),
        }),
    }
}

fn position_side(value: i64) -> Result<v1::PositionSide, MexcFuturesPrivateStreamDecodeError> {
    match value {
        1 | 4 => Ok(v1::PositionSide::Long),
        2 | 3 => Ok(v1::PositionSide::Short),
        value => Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
            field: "side",
            value: value.to_string(),
        }),
    }
}

fn order_type(value: i64) -> Result<v1::OrderType, MexcFuturesPrivateStreamDecodeError> {
    match value {
        1..=4 => Ok(v1::OrderType::Limit),
        5 | 6 => Ok(v1::OrderType::Market),
        value => Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
            field: "orderType",
            value: value.to_string(),
        }),
    }
}

/// The contract a native symbol names. MEXC counts futures orders and fills in
/// contracts; EXI reports base units.
fn contract(
    native_symbol: &str,
) -> Result<std::sync::Arc<FuturesContract>, MexcFuturesPrivateStreamDecodeError> {
    futures_contract(native_symbol)?.ok_or_else(|| {
        MexcFuturesPrivateStreamDecodeError::UnknownContractSize(native_symbol.to_owned())
    })
}

/// The maker/taker split and the single `fee` field are two encodings of one
/// commission. The split adds only when both legs are stated: a missing leg is
/// unstated, not zero. With no fee stated, only an unfilled quantity answers:
/// no fill, no commission. Anything else is unanswerable and refuses.
fn sum_fee(
    row: &Map<String, Value>,
    filled: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, MexcFuturesPrivateStreamDecodeError> {
    if let (Some(maker), Some(taker)) = (
        optional_decimal(row, "makerFee")?,
        optional_decimal(row, "takerFee")?,
    ) {
        return Ok(add_venue_decimals(&maker, &taker)?);
    }
    if let Some(fee) = optional_decimal(row, "fee")? {
        return Ok(fee);
    }
    if is_zero_decimal(filled) {
        return zero();
    }
    Err(MexcFuturesPrivateStreamDecodeError::Missing(
        "makerFee+takerFee/fee",
    ))
}

fn require_positive(
    value: &v1::ExactDecimal,
    field: &'static str,
) -> Result<(), MexcFuturesPrivateStreamDecodeError> {
    if compare_venue_decimals(value, &zero()?)? != Ordering::Greater {
        return Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
            field,
            value: "nonpositive".to_owned(),
        });
    }
    Ok(())
}

fn canonical_symbol(value: &str) -> Result<String, MexcFuturesPrivateStreamDecodeError> {
    let Some(base) = value.strip_suffix("_USDT").filter(|base| !base.is_empty()) else {
        return Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
            field: "symbol",
            value: value.to_owned(),
        });
    };
    Ok(format!("{base}USDT"))
}

fn futures_instrument(symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format!("instrument://mexc/futures/{symbol}"),
        venue: v1::ExiVenue::Mexc as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: symbol.to_owned(),
    }
}

fn decimal(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<v1::ExactDecimal, MexcFuturesPrivateStreamDecodeError> {
    parse_decimal_value(field(object, name)?)
}

fn optional_decimal(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<v1::ExactDecimal>, MexcFuturesPrivateStreamDecodeError> {
    object
        .get(name)
        .filter(|value| !value.is_null() && value.as_str() != Some(""))
        .map(parse_decimal_value)
        .transpose()
}

fn parse_decimal_value(
    value: &Value,
) -> Result<v1::ExactDecimal, MexcFuturesPrivateStreamDecodeError> {
    Ok(parse_venue_decimal(&serde_json::to_vec(value)?)?)
}

fn zero() -> Result<v1::ExactDecimal, MexcFuturesPrivateStreamDecodeError> {
    Ok(parse_venue_decimal(b"0")?)
}

fn object<'a>(
    value: &'a Value,
    name: &'static str,
) -> Result<&'a Map<String, Value>, MexcFuturesPrivateStreamDecodeError> {
    value
        .as_object()
        .ok_or(MexcFuturesPrivateStreamDecodeError::Missing(name))
}

fn field<'a>(
    object: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a Value, MexcFuturesPrivateStreamDecodeError> {
    object
        .get(name)
        .ok_or(MexcFuturesPrivateStreamDecodeError::Missing(name))
}

fn string<'a>(
    object: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a str, MexcFuturesPrivateStreamDecodeError> {
    field(object, name)?
        .as_str()
        .filter(|value| !value.trim().is_empty())
        .ok_or(MexcFuturesPrivateStreamDecodeError::Missing(name))
}

fn optional_string(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<String>, MexcFuturesPrivateStreamDecodeError> {
    let Some(value) = object.get(name) else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    if let Some(value) = value.as_str() {
        return Ok((!value.trim().is_empty()).then(|| value.to_owned()));
    }
    if let Some(value) = value.as_i64() {
        return Ok(Some(value.to_string()));
    }
    Err(MexcFuturesPrivateStreamDecodeError::Missing(name))
}

fn stringish(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<String, MexcFuturesPrivateStreamDecodeError> {
    optional_string(object, name)?.ok_or(MexcFuturesPrivateStreamDecodeError::Missing(name))
}

fn integer(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<i64, MexcFuturesPrivateStreamDecodeError> {
    optional_integer(object, name)?.ok_or(MexcFuturesPrivateStreamDecodeError::Missing(name))
}

fn optional_integer(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<i64>, MexcFuturesPrivateStreamDecodeError> {
    let Some(value) = object.get(name) else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|raw| raw.parse().ok()))
        .filter(|value| *value >= 0)
        .map(Some)
        .ok_or_else(|| MexcFuturesPrivateStreamDecodeError::Unsupported {
            field: name,
            value: value.to_string(),
        })
}

fn optional_u64(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<u64>, MexcFuturesPrivateStreamDecodeError> {
    optional_integer(object, name)?
        .map(|value| {
            u64::try_from(value).map_err(|_| MexcFuturesPrivateStreamDecodeError::Unsupported {
                field: name,
                value: value.to_string(),
            })
        })
        .transpose()
}

fn optional_bool(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<bool>, MexcFuturesPrivateStreamDecodeError> {
    let Some(value) = object.get(name) else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    value
        .as_bool()
        .or_else(|| match value.as_i64() {
            Some(0) => Some(false),
            Some(1) => Some(true),
            _ => None,
        })
        .or_else(|| match value.as_str() {
            Some("true" | "1") => Some(true),
            Some("false" | "0") => Some(false),
            _ => None,
        })
        .map(Some)
        .ok_or_else(|| MexcFuturesPrivateStreamDecodeError::Unsupported {
            field: name,
            value: value.to_string(),
        })
}

fn frame_time_ms(source_time_ms: Option<i64>) -> Result<i64, MexcFuturesPrivateStreamDecodeError> {
    source_time_ms.ok_or(MexcFuturesPrivateStreamDecodeError::Missing("ts"))
}

fn timestamp(
    epoch_ms: i64,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, MexcFuturesPrivateStreamDecodeError> {
    if epoch_ms < 0 {
        return Err(MexcFuturesPrivateStreamDecodeError::Unsupported {
            field: "timestamp",
            value: epoch_ms.to_string(),
        });
    }
    let timestamp = v1::Timestamp {
        epoch_value: epoch_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    };
    timestamp.validate_contract()?;
    Ok(timestamp)
}
