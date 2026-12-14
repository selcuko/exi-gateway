use crate::venue::{
    build_ws_event, decimal, depth_parameters, empty_parameters, interval_parameters, ladder,
    negate_venue_decimal, optional_decimal, parse_venue_decimal, raw_fields_field, raw_fields_rows,
    raw_optional_bool, raw_optional_i64, raw_optional_u64, raw_string, raw_text, source_sequence,
    source_timestamp, FrameSubject, RawFields, RawVenueFrame, VenueDecodeError, VenueFrameDecoder,
};
use crate::UnsequencedMarketEvent;
use exi_contract::v1;
use serde_json::Value;

#[derive(Debug, Default)]
pub struct GateFrameDecoder;

impl VenueFrameDecoder for GateFrameDecoder {
    fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        if frame.venue() != v1::ExiVenue::Gateio {
            return Err(VenueDecodeError::MalformedFrame(
                "Gate decoder received another venue",
            ));
        }
        let root: RawFields<'_> = match serde_json::from_slice(frame.payload()) {
            Ok(root) => root,
            Err(_) => {
                // A valid document that is not an object is a root type
                // mismatch, not a malformed frame.
                if serde_json::from_slice::<Value>(frame.payload()).is_ok() {
                    return Err(VenueDecodeError::TypeMismatch {
                        field: "root",
                        expected: "object",
                    });
                }
                return Err(VenueDecodeError::MalformedFrame("invalid Gate JSON"));
            }
        };
        if raw_text(&root, "event").as_deref() != Some("update") {
            return Ok(Vec::new());
        }
        match raw_string(&root, "channel")?.as_str() {
            "spot.trades" => decode_spot_trade(&frame, &root).map(|event| vec![event]),
            "futures.trades" => decode_futures_trades(&frame, &root),
            "futures.public_liquidates" => decode_public_liquidations(&frame, &root),
            "spot.book_ticker" | "futures.book_ticker" => {
                decode_bbo(&frame, &root).map(|event| vec![event])
            }
            "spot.order_book_update" | "futures.order_book_update" => {
                decode_depth(&frame, &root).map(|event| vec![event])
            }
            "spot.candlesticks" => decode_spot_kline(&frame, &root).map(|event| vec![event]),
            "futures.candlesticks" => decode_futures_klines(&frame, &root),
            "spot.tickers" => decode_spot_ticker(&frame, &root).map(|event| vec![event]),
            "futures.tickers" => decode_futures_tickers(&frame, &root),
            _ => Err(VenueDecodeError::UnsupportedChannel),
        }
    }

    fn frame_subjects(&self, frame: RawVenueFrame<'_>) -> Vec<FrameSubject> {
        let Ok(root) = serde_json::from_slice::<Value>(frame.payload()) else {
            return Vec::new();
        };
        if root.get("event").and_then(Value::as_str) != Some("update") {
            return Vec::new();
        }
        let Some(channel) = root.get("channel").and_then(Value::as_str) else {
            return Vec::new();
        };
        let families: &[v1::EventFamily] = match channel {
            "spot.trades" | "futures.trades" => &[v1::EventFamily::Trade],
            "futures.public_liquidates" => &[v1::EventFamily::Liquidation],
            "spot.book_ticker" | "futures.book_ticker" => &[v1::EventFamily::Bbo],
            "spot.order_book_update" | "futures.order_book_update" => {
                &[v1::EventFamily::DepthDelta]
            }
            "spot.candlesticks" | "futures.candlesticks" => &[v1::EventFamily::Kline],
            "spot.tickers" => &[v1::EventFamily::TickerStats],
            "futures.tickers" => &[
                v1::EventFamily::MarkPrice,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::FundingRate,
                v1::EventFamily::OpenInterest,
                v1::EventFamily::TickerStats,
            ],
            _ => &[],
        };
        let symbols = result_symbols(channel, root.get("result"));
        symbols
            .into_iter()
            .filter_map(|native| metadata(frame.market_type(), &native).ok())
            .flat_map(|metadata| {
                families.iter().map(move |family| FrameSubject {
                    venue_symbol: metadata.canonical_symbol.clone(),
                    family: *family,
                })
            })
            .collect()
    }
}

fn decode_spot_trade(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let result = raw_fields_field(root, "result")?;
    let metadata = metadata(frame.market_type(), &raw_string(&result, "currency_pair")?)?;
    let side = match raw_string(&result, "side")?.as_str() {
        "buy" => v1::MarketSide::Buy,
        "sell" => v1::MarketSide::Sell,
        _ => return Err(VenueDecodeError::MalformedFrame("invalid Gate trade side")),
    };
    let trade_id = raw_identifier(&result, "id_market").or_else(|| raw_identifier(&result, "id"));
    let sequence = raw_optional_u64(&result, "id_market")?
        .map(|value| source_sequence(value, value, None))
        .transpose()?;
    let timestamp = raw_decimal_timestamp(&result, "create_time_ms", 1_000_000)?;
    build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::Trade,
        empty_parameters(),
        Some(v1::SourceChannel::GateTrades),
        v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
            price: Some(decimal(&result, "price")?),
            quantity: Some(decimal(&result, "amount")?),
            side: side as i32,
            trade_id,
        }),
        &[timestamp],
        sequence,
    )
}

fn decode_futures_trades(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    raw_fields_rows(root, "result")?
        .iter()
        .map(|row| {
            let metadata = metadata(frame.market_type(), &raw_string(row, "contract")?)?;
            let signed = decimal(row, "size")?;
            let (side, native_quantity) = signed_quantity(&signed, "size")?;
            let quantity = base_quantity(&metadata, &native_quantity, "size")?;
            let trade_id = raw_identifier(row, "id");
            let sequence = raw_optional_u64(row, "id")?
                .map(|value| source_sequence(value, value, None))
                .transpose()?;
            let timestamp = raw_decimal_timestamp(row, "create_time_ms", 1_000_000)?;
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::Trade,
                empty_parameters(),
                Some(v1::SourceChannel::GateTrades),
                v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
                    price: Some(decimal(row, "price")?),
                    quantity: Some(quantity),
                    side: side as i32,
                    trade_id,
                }),
                &[timestamp],
                sequence,
            )
        })
        .collect()
}

fn decode_bbo(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let result = raw_fields_field(root, "result")?;
    let metadata = metadata(frame.market_type(), &raw_string(&result, "s")?)?;
    let bid_quantity = base_quantity(&metadata, &decimal(&result, "B")?, "B")?;
    let ask_quantity = base_quantity(&metadata, &decimal(&result, "A")?, "A")?;
    let timestamp = raw_integer_timestamp(&result, "t", v1::TimeUnit::Milliseconds)?;
    let sequence = raw_optional_u64(&result, "u")?
        .map(|value| source_sequence(value, value, None))
        .transpose()?;
    build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::Bbo,
        empty_parameters(),
        Some(v1::SourceChannel::GateBooks),
        v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
            bid_price: Some(decimal(&result, "b")?),
            bid_quantity: Some(bid_quantity),
            ask_price: Some(decimal(&result, "a")?),
            ask_quantity: Some(ask_quantity),
        }),
        &[timestamp],
        sequence,
    )
}

fn decode_depth(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let result = raw_fields_field(root, "result")?;
    let metadata = metadata(frame.market_type(), &raw_string(&result, "s")?)?;
    let (bids, asks) = match frame.market_type() {
        v1::MarketType::Spot => (ladder(&result, "b")?, ladder(&result, "a")?),
        v1::MarketType::Futures => (
            futures_ladder(&result, "b", &metadata)?,
            futures_ladder(&result, "a", &metadata)?,
        ),
        v1::MarketType::Unspecified => unreachable!(),
    };
    let first =
        raw_optional_u64(&result, "U")?.ok_or(VenueDecodeError::MissingField("result.U"))?;
    let last = raw_optional_u64(&result, "u")?.ok_or(VenueDecodeError::MissingField("result.u"))?;
    let timestamp = raw_integer_timestamp(&result, "t", v1::TimeUnit::Milliseconds)?;
    build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::DepthDelta,
        depth_parameters(exi_contract::GATE_ORDERBOOK_DEPTH_LEVELS),
        Some(v1::SourceChannel::GateBooks),
        v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
            bid_levels: bids,
            ask_levels: asks,
        }),
        &[timestamp],
        Some(source_sequence(first, last, None)?),
    )
}

fn decode_spot_kline(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let result = raw_fields_field(root, "result")?;
    decode_kline(frame, &result)
}

fn decode_futures_klines(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    raw_fields_rows(root, "result")?
        .iter()
        .map(|row| decode_kline(frame, row))
        .collect()
}

fn decode_kline(
    frame: &RawVenueFrame<'_>,
    result: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let name = raw_string(result, "n")?;
    let (token, native_symbol) = name
        .split_once('_')
        .ok_or(VenueDecodeError::MalformedFrame(
            "Gate candle name omits interval",
        ))?;
    let interval =
        super::canonical_kline_interval(token).ok_or(VenueDecodeError::UnsupportedChannel)?;
    let metadata = metadata(frame.market_type(), native_symbol)?;
    let open_seconds = raw_flexible_i64(result, "t")?;
    let open_ms = open_seconds
        .checked_mul(1_000)
        .ok_or(VenueDecodeError::MalformedFrame(
            "Gate candle open timestamp overflow",
        ))?;
    let close_ms = open_ms
        .checked_add(interval_duration_ms(interval)?)
        .and_then(|value| value.checked_sub(1))
        .ok_or(VenueDecodeError::MalformedFrame(
            "Gate candle close timestamp overflow",
        ))?;
    let (volume, quote_volume) = match frame.market_type() {
        v1::MarketType::Spot => (decimal(result, "a")?, Some(decimal(result, "v")?)),
        v1::MarketType::Futures => (
            base_quantity(&metadata, &decimal(result, "v")?, "v")?,
            optional_decimal(result, "a")?,
        ),
        v1::MarketType::Unspecified => unreachable!(),
    };
    build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::Kline,
        interval_parameters(interval),
        Some(v1::SourceChannel::GateCandles),
        v1::normalized_event_payload::Payload::Kline(v1::KlinePayload {
            interval: interval.to_owned(),
            open: Some(decimal(result, "o")?),
            high: Some(decimal(result, "h")?),
            low: Some(decimal(result, "l")?),
            close: Some(decimal(result, "c")?),
            volume: Some(volume),
            quote_volume,
            trade_count: None,
            is_final: raw_optional_bool(result, "w")?,
            open_time: Some(source_timestamp(open_ms, v1::TimestampKind::SourceEvent)),
            close_time: Some(source_timestamp(close_ms, v1::TimestampKind::Derived)),
        }),
        &[source_timestamp(open_ms, v1::TimestampKind::SourceEvent)],
        None,
    )
}

fn decode_spot_ticker(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let result = raw_fields_field(root, "result")?;
    let metadata = metadata(frame.market_type(), &raw_string(&result, "currency_pair")?)?;
    build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::TickerStats,
        empty_parameters(),
        Some(v1::SourceChannel::GateTickers),
        v1::normalized_event_payload::Payload::TickerStats(v1::TickerStatsPayload {
            last_price: optional_decimal(&result, "last")?,
            price_change_percentage: optional_decimal(&result, "change_percentage")?,
            high_24h: optional_decimal(&result, "high_24h")?,
            low_24h: optional_decimal(&result, "low_24h")?,
            volume_24h: optional_decimal(&result, "base_volume")?,
            quote_volume_24h: optional_decimal(&result, "quote_volume")?,
        }),
        &[raw_envelope_timestamp(root)?],
        None,
    )
}

/// `futures.public_liquidates`: liquidation orders, merged per contract within
/// one aggregation period (Gate changelog 2026-08-20). `size` is the signed
/// order size in contracts, positive a buy, as in `futures.trades`; `price` is
/// the order price and `time` milliseconds.
fn decode_public_liquidations(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    raw_fields_rows(root, "result")?
        .iter()
        .map(|row| {
            let metadata = metadata(frame.market_type(), &raw_string(row, "contract")?)?;
            let (side, contracts) = signed_quantity(&decimal(row, "size")?, "size")?;
            let source_ms =
                raw_optional_i64(row, "time")?.ok_or(VenueDecodeError::MissingField("time"))?;
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::Liquidation,
                empty_parameters(),
                None,
                v1::normalized_event_payload::Payload::Liquidation(v1::LiquidationPayload {
                    side: side as i32,
                    price: Some(decimal(row, "price")?),
                    quantity: Some(base_quantity(&metadata, &contracts, "size")?),
                }),
                &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                None,
            )
        })
        .collect()
}

fn decode_futures_tickers(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let rows = raw_fields_rows(root, "result")?;
    let mut events = Vec::new();
    for row in &rows {
        let metadata = metadata(frame.market_type(), &raw_string(row, "contract")?)?;
        let timestamp = raw_optional_i64(row, "t")?
            .map(|value| source_timestamp(value, v1::TimestampKind::SourceEvent))
            .unwrap_or(raw_envelope_timestamp(root)?);
        let mark = optional_decimal(row, "mark_price")?;
        let index = optional_decimal(row, "index_price")?;
        let funding = optional_decimal(row, "funding_rate")?;
        let next_funding =
            raw_optional_i64(row, "funding_next_apply")?.map(|epoch_value| v1::Timestamp {
                epoch_value,
                unit: v1::TimeUnit::Seconds as i32,
                kind: v1::TimestampKind::SourceTransaction as i32,
            });
        if let Some(mark_price) = mark.clone() {
            events.push(build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::MarkPrice,
                empty_parameters(),
                Some(v1::SourceChannel::GateTickers),
                v1::normalized_event_payload::Payload::MarkPrice(v1::MarkPricePayload {
                    mark_price: Some(mark_price),
                    index_price: index.clone(),
                    funding_rate: funding.clone(),
                    next_funding_time: next_funding.clone(),
                }),
                std::slice::from_ref(&timestamp),
                None,
            )?);
        }
        if let Some(index_price) = index {
            events.push(build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::IndexPrice,
                empty_parameters(),
                Some(v1::SourceChannel::GateTickers),
                v1::normalized_event_payload::Payload::IndexPrice(v1::IndexPricePayload {
                    index_price: Some(index_price),
                }),
                std::slice::from_ref(&timestamp),
                None,
            )?);
        }
        if let Some(rate) = funding {
            events.push(build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::FundingRate,
                empty_parameters(),
                Some(v1::SourceChannel::GateTickers),
                v1::normalized_event_payload::Payload::FundingRate(v1::FundingRatePayload {
                    rate: Some(rate),
                    predicted_rate: None,
                    funding_time: next_funding,
                }),
                std::slice::from_ref(&timestamp),
                None,
            )?);
        }
        // `total_size` is open interest in contracts.
        if let Some(contracts) = optional_decimal(row, "total_size")? {
            events.push(build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::OpenInterest,
                empty_parameters(),
                Some(v1::SourceChannel::GateTickers),
                v1::normalized_event_payload::Payload::OpenInterest(v1::OpenInterestPayload {
                    open_interest_usd: None,
                    open_interest: Some(base_quantity(&metadata, &contracts, "total_size")?),
                    open_interest_quote: None,
                }),
                std::slice::from_ref(&timestamp),
                None,
            )?);
        }
        let last = optional_decimal(row, "last")?;
        let change = optional_decimal(row, "change_percentage")?;
        let high = optional_decimal(row, "high_24h")?;
        let low = optional_decimal(row, "low_24h")?;
        let volume = optional_decimal(row, "volume_24h_base")?;
        let quote_volume = optional_decimal(row, "volume_24h_quote")?;
        if [
            last.as_ref(),
            change.as_ref(),
            high.as_ref(),
            low.as_ref(),
            volume.as_ref(),
            quote_volume.as_ref(),
        ]
        .iter()
        .any(|value| value.is_some())
        {
            events.push(build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::TickerStats,
                empty_parameters(),
                Some(v1::SourceChannel::GateTickers),
                v1::normalized_event_payload::Payload::TickerStats(v1::TickerStatsPayload {
                    last_price: last,
                    price_change_percentage: change,
                    high_24h: high,
                    low_24h: low,
                    volume_24h: volume,
                    quote_volume_24h: quote_volume,
                }),
                std::slice::from_ref(&timestamp),
                None,
            )?);
        }
    }
    Ok(events)
}

fn metadata(
    market: v1::MarketType,
    native_symbol: &str,
) -> Result<std::sync::Arc<super::GateInstrument>, VenueDecodeError> {
    super::instrument_for_native(market, native_symbol)
        .map_err(|_| VenueDecodeError::MalformedFrame("Gate catalog unavailable"))?
        .ok_or(VenueDecodeError::MalformedFrame(
            "Gate frame instrument absent from catalog",
        ))
}

fn base_quantity(
    metadata: &super::GateInstrument,
    native: &v1::ExactDecimal,
    field: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    metadata
        .base_quantity(native)
        .map_err(|error| VenueDecodeError::InvalidDecimal {
            field,
            message: error.to_string(),
        })
}

fn futures_ladder(
    root: &RawFields<'_>,
    field: &'static str,
    metadata: &super::GateInstrument,
) -> Result<Vec<v1::DepthLevel>, VenueDecodeError> {
    let rows: Vec<RawFields<'_>> = serde_json::from_str(
        root.get(field)
            .ok_or(VenueDecodeError::MissingField(field))?
            .get(),
    )
    .map_err(|_| VenueDecodeError::TypeMismatch {
        field,
        expected: "array of price and size objects",
    })?;
    rows.into_iter()
        .map(|row| {
            let price = raw_decimal(&row, "p")?;
            let quantity = base_quantity(metadata, &raw_decimal(&row, "s")?, field)?;
            Ok(v1::DepthLevel {
                price: Some(price),
                quantity: Some(quantity),
                source_sequence: None,
            })
        })
        .collect()
}

fn raw_decimal(
    object: &RawFields<'_>,
    field: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    parse_venue_decimal(
        object
            .get(field)
            .ok_or(VenueDecodeError::MissingField(field))?
            .get()
            .as_bytes(),
    )
    .map_err(|error| VenueDecodeError::InvalidDecimal {
        field,
        message: error.to_string(),
    })
}

fn signed_quantity(
    value: &v1::ExactDecimal,
    field: &'static str,
) -> Result<(v1::MarketSide, v1::ExactDecimal), VenueDecodeError> {
    if crate::venue::is_zero_decimal(value) {
        return Err(VenueDecodeError::MalformedFrame(
            "Gate signed quantity is zero",
        ));
    }
    if value
        .unscaled
        .first()
        .is_some_and(|first| first & 0x80 != 0)
    {
        Ok((
            v1::MarketSide::Sell,
            negate_venue_decimal(value).map_err(|error| VenueDecodeError::InvalidDecimal {
                field,
                message: error.to_string(),
            })?,
        ))
    } else {
        Ok((v1::MarketSide::Buy, value.clone()))
    }
}

fn raw_identifier(object: &RawFields<'_>, field: &'static str) -> Option<String> {
    let raw = object.get(field)?;
    if let Ok(value) = serde_json::from_str::<String>(raw.get()) {
        return Some(value);
    }
    if let Ok(value) = serde_json::from_str::<u64>(raw.get()) {
        return Some(value.to_string());
    }
    if let Ok(value) = serde_json::from_str::<i64>(raw.get()) {
        return Some(value.to_string());
    }
    None
}

fn raw_flexible_i64(object: &RawFields<'_>, field: &'static str) -> Result<i64, VenueDecodeError> {
    let raw = object
        .get(field)
        .ok_or(VenueDecodeError::MissingField(field))?;
    if let Ok(value) = serde_json::from_str::<i64>(raw.get()) {
        return Ok(value);
    }
    match serde_json::from_str::<&str>(raw.get()) {
        Ok(value) => value
            .parse::<i64>()
            .map_err(|_| VenueDecodeError::TypeMismatch {
                field,
                expected: "integer or integer string",
            }),
        Err(_) => Err(VenueDecodeError::TypeMismatch {
            field,
            expected: "integer or integer string",
        }),
    }
}

fn raw_integer_timestamp(
    object: &RawFields<'_>,
    field: &'static str,
    unit: v1::TimeUnit,
) -> Result<v1::Timestamp, VenueDecodeError> {
    Ok(v1::Timestamp {
        epoch_value: raw_flexible_i64(object, field)?,
        unit: unit as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    })
}

fn raw_envelope_timestamp(root: &RawFields<'_>) -> Result<v1::Timestamp, VenueDecodeError> {
    raw_integer_timestamp(root, "time_ms", v1::TimeUnit::Milliseconds)
}

fn raw_decimal_timestamp(
    object: &RawFields<'_>,
    field: &'static str,
    whole_unit_nanos: i64,
) -> Result<v1::Timestamp, VenueDecodeError> {
    let raw = object
        .get(field)
        .ok_or(VenueDecodeError::MissingField(field))?;
    let text = serde_json::from_str::<String>(raw.get()).unwrap_or_else(|_| raw.get().to_owned());
    let epoch_value =
        decimal_units_to_nanos(&text, whole_unit_nanos).ok_or(VenueDecodeError::TypeMismatch {
            field,
            expected: "nonnegative decimal timestamp",
        })?;
    Ok(v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Nanoseconds as i32,
        kind: v1::TimestampKind::SourceTransaction as i32,
    })
}

fn decimal_units_to_nanos(value: &str, whole_unit_nanos: i64) -> Option<i64> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if whole.starts_with('-')
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        || fraction.len() > 9
    {
        return None;
    }
    let whole = whole.parse::<i64>().ok()?;
    let fraction_value = fraction.parse::<i64>().unwrap_or(0);
    let mut denominator = 1_i64;
    for _ in 0..fraction.len() {
        denominator = denominator.checked_mul(10)?;
    }
    let scaled_fraction = fraction_value.checked_mul(whole_unit_nanos)?;
    if scaled_fraction.rem_euclid(denominator) != 0 {
        return None;
    }
    whole
        .checked_mul(whole_unit_nanos)?
        .checked_add(scaled_fraction.checked_div(denominator)?)
}

fn interval_duration_ms(interval: &str) -> Result<i64, VenueDecodeError> {
    match interval {
        "1m" => Ok(60_000),
        "5m" => Ok(300_000),
        "15m" => Ok(900_000),
        "30m" => Ok(1_800_000),
        "1h" => Ok(3_600_000),
        "4h" => Ok(14_400_000),
        "8h" => Ok(28_800_000),
        "1d" => Ok(86_400_000),
        _ => Err(VenueDecodeError::UnsupportedChannel),
    }
}

fn result_symbols(channel: &str, result: Option<&Value>) -> Vec<String> {
    let mut values = match result {
        Some(Value::Array(values)) => values.iter().collect::<Vec<_>>(),
        Some(value) => vec![value],
        None => Vec::new(),
    };
    values
        .drain(..)
        .filter_map(|value| {
            let direct = value
                .get("currency_pair")
                .or_else(|| value.get("contract"))
                .or_else(|| value.get("s"))
                .and_then(Value::as_str);
            direct.or_else(|| {
                matches!(channel, "spot.candlesticks" | "futures.candlesticks")
                    .then(|| value.get("n").and_then(Value::as_str))
                    .flatten()
                    .and_then(|name| name.split_once('_').map(|(_, symbol)| symbol))
            })
        })
        .map(ToOwned::to_owned)
        .collect()
}
