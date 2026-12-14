use super::catalog::{instrument_for_wire, KucoinInstrument};
use super::ws::{canonical_kline_interval, depth_levels};
use crate::venue::{
    build_ws_event, depth_parameters, empty_parameters, interval_parameters, is_zero_decimal,
    object, parse_venue_decimal, raw_fields_field, raw_required_string, row_value, source_sequence,
    FrameSubject, RawFields, RawVenueFrame, VenueDecodeError, VenueFrameDecoder,
};
use crate::UnsequencedMarketEvent;
use exi_contract::v1;
use serde_json::value::RawValue;
use serde_json::{Map, Value};

#[derive(Debug, Default)]
pub struct KucoinFrameDecoder;

impl VenueFrameDecoder for KucoinFrameDecoder {
    fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        if frame.venue() != v1::ExiVenue::Kucoin {
            return Err(VenueDecodeError::MalformedFrame(
                "KuCoin decoder received another venue",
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
                return Err(VenueDecodeError::MalformedFrame("invalid KuCoin JSON"));
            }
        };
        match raw_required_string(&root, "type")?.as_str() {
            "message" => {}
            "welcome" | "ack" | "pong" => return Ok(Vec::new()),
            _ => return Err(VenueDecodeError::UnsupportedChannel),
        }
        let topic = raw_required_string(&root, "topic")?;
        if topic.starts_with("/market/match:") || topic.starts_with("/contractMarket/execution:") {
            return decode_trade(&frame, &root);
        }
        if topic.starts_with("/spotMarket/level1:")
            || topic.starts_with("/contractMarket/tickerV2:")
        {
            return decode_bbo(&frame, &root);
        }
        if topic.starts_with("/market/level2:") || topic.starts_with("/contractMarket/level2:") {
            return decode_depth_delta(&frame, &root);
        }
        if topic.starts_with("/market/snapshot:") || topic.starts_with("/contractMarket/snapshot:")
        {
            return decode_ticker_stats(&frame, &root);
        }
        if topic.starts_with("/market/candles:")
            || topic.starts_with("/contractMarket/limitCandle:")
        {
            return decode_kline(&frame, &root, &topic);
        }
        if topic.starts_with("/contract/instrument:") {
            return decode_instrument(&frame, &root, &topic);
        }
        Err(VenueDecodeError::UnsupportedChannel)
    }

    fn frame_subjects(&self, frame: RawVenueFrame<'_>) -> Vec<FrameSubject> {
        let Ok(root) = serde_json::from_slice::<Value>(frame.payload()) else {
            return Vec::new();
        };
        let Some((channel, symbols)) = root
            .get("topic")
            .and_then(Value::as_str)
            .and_then(|topic| topic.rsplit_once(':'))
        else {
            return Vec::new();
        };
        let families: &[v1::EventFamily] = match channel {
            "/market/match" | "/contractMarket/execution" => &[v1::EventFamily::Trade],
            "/spotMarket/level1" | "/contractMarket/tickerV2" => &[v1::EventFamily::Bbo],
            "/market/level2" | "/contractMarket/level2" => &[v1::EventFamily::DepthDelta],
            "/market/snapshot" | "/contractMarket/snapshot" => &[v1::EventFamily::TickerStats],
            "/market/candles" | "/contractMarket/limitCandle" => &[v1::EventFamily::Kline],
            "/contract/instrument" => &[
                v1::EventFamily::MarkPrice,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::FundingRate,
            ],
            _ => &[],
        };
        let wire_symbol = symbols
            .split(',')
            .next()
            .and_then(|symbol| symbol.split('_').next())
            .unwrap_or_default();
        let Ok(Some(metadata)) = instrument_for_wire(frame.market_type(), wire_symbol) else {
            return Vec::new();
        };
        families
            .iter()
            .map(|family| FrameSubject {
                venue_symbol: metadata.canonical_symbol.clone(),
                family: *family,
            })
            .collect()
    }
}

fn decode_trade(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let data = raw_fields_field(root, "data")?;
    let symbol = raw_required_string(&data, "symbol")?;
    let metadata = metadata(frame.market_type(), &symbol)?;
    let wire_quantity = decimal(&data, "size")?;
    let quantity = metadata
        .base_quantity(&wire_quantity)
        .map_err(|error| invalid_decimal("size", error.to_string()))?;
    let side = side(raw_required_string(&data, "side")?.as_str())?;
    let source_time = match frame.market_type() {
        v1::MarketType::Spot => raw_flexible_i64(&data, "time")?,
        v1::MarketType::Futures => raw_flexible_i64(&data, "ts")?,
        v1::MarketType::Unspecified => unreachable!(),
    };
    let sequence = raw_flexible_u64(&data, "sequence")?;
    Ok(vec![build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::Trade,
        empty_parameters(),
        Some(v1::SourceChannel::KucoinTrades),
        v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
            price: Some(decimal(&data, "price")?),
            quantity: Some(quantity),
            side: side as i32,
            trade_id: Some(raw_required_string(&data, "tradeId")?),
        }),
        &[source_timestamp(
            source_time,
            v1::TimestampKind::SourceTransaction,
        )?],
        Some(source_sequence(sequence, sequence, None)?),
    )?])
}

fn decode_bbo(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let topic = raw_required_string(root, "topic")?;
    let data = raw_fields_field(root, "data")?;
    let symbol = match frame.market_type() {
        v1::MarketType::Spot => topic_symbol(&topic)?,
        v1::MarketType::Futures => raw_required_string(&data, "symbol")?,
        v1::MarketType::Unspecified => unreachable!(),
    };
    let metadata = metadata(frame.market_type(), &symbol)?;
    let (bid_price, bid_quantity, ask_price, ask_quantity, source_time, sequence) =
        match frame.market_type() {
            v1::MarketType::Spot => {
                let bids = raw_array(&data, "bids")?;
                let asks = raw_array(&data, "asks")?;
                let bid_price = row_decimal(&bids, 0, "data.bids[0]")?;
                let bid_quantity = metadata
                    .base_quantity(&row_decimal(&bids, 1, "data.bids[1]")?)
                    .map_err(|error| invalid_decimal("data.bids[1]", error.to_string()))?;
                let ask_price = row_decimal(&asks, 0, "data.asks[0]")?;
                let ask_quantity = metadata
                    .base_quantity(&row_decimal(&asks, 1, "data.asks[1]")?)
                    .map_err(|error| invalid_decimal("data.asks[1]", error.to_string()))?;
                (
                    bid_price,
                    bid_quantity,
                    ask_price,
                    ask_quantity,
                    raw_flexible_i64(&data, "timestamp")?,
                    None,
                )
            }
            v1::MarketType::Futures => {
                let bid_quantity = metadata
                    .base_quantity(&decimal(&data, "bestBidSize")?)
                    .map_err(|error| invalid_decimal("bestBidSize", error.to_string()))?;
                let ask_quantity = metadata
                    .base_quantity(&decimal(&data, "bestAskSize")?)
                    .map_err(|error| invalid_decimal("bestAskSize", error.to_string()))?;
                let sequence = raw_flexible_u64(&data, "sequence")?;
                (
                    decimal(&data, "bestBidPrice")?,
                    bid_quantity,
                    decimal(&data, "bestAskPrice")?,
                    ask_quantity,
                    raw_flexible_i64(&data, "ts")?,
                    Some(source_sequence(sequence, sequence, None)?),
                )
            }
            v1::MarketType::Unspecified => unreachable!(),
        };
    Ok(vec![build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::Bbo,
        empty_parameters(),
        Some(v1::SourceChannel::KucoinTicker),
        v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
            bid_price: Some(bid_price),
            bid_quantity: Some(bid_quantity),
            ask_price: Some(ask_price),
            ask_quantity: Some(ask_quantity),
        }),
        &[source_timestamp(
            source_time,
            v1::TimestampKind::SourceEvent,
        )?],
        sequence,
    )?])
}

fn decode_depth_delta(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let topic = raw_required_string(root, "topic")?;
    let data = raw_fields_field(root, "data")?;
    let symbol = match frame.market_type() {
        v1::MarketType::Spot => raw_required_string(&data, "symbol")?,
        v1::MarketType::Futures => topic_symbol(&topic)?,
        v1::MarketType::Unspecified => unreachable!(),
    };
    let metadata = metadata(frame.market_type(), &symbol)?;
    let (bids, asks, first, last, source_time) = match frame.market_type() {
        v1::MarketType::Spot => {
            let raw_changes = raw_fields_field(&data, "changes")?;
            (
                delta_ladder(&raw_changes, "bids", &metadata)?,
                delta_ladder(&raw_changes, "asks", &metadata)?,
                raw_flexible_u64(&data, "sequenceStart")?,
                raw_flexible_u64(&data, "sequenceEnd")?,
                raw_flexible_i64(&data, "time")?,
            )
        }
        v1::MarketType::Futures => {
            let change = raw_required_string(&data, "change")?;
            let mut parts = change.split(',');
            let price = parts
                .next()
                .ok_or(VenueDecodeError::MissingField("change.price"))?;
            let side = parts
                .next()
                .ok_or(VenueDecodeError::MissingField("change.side"))?;
            let size = parts
                .next()
                .ok_or(VenueDecodeError::MissingField("change.size"))?;
            if parts.next().is_some() {
                return Err(VenueDecodeError::MalformedFrame(
                    "invalid KuCoin Futures depth change",
                ));
            }
            let quantity = metadata
                .base_quantity(
                    &parse_venue_decimal(size.as_bytes())
                        .map_err(|error| invalid_decimal("change.size", error.to_string()))?,
                )
                .map_err(|error| invalid_decimal("change.size", error.to_string()))?;
            let level = v1::DepthLevel {
                price: Some(
                    parse_venue_decimal(price.as_bytes())
                        .map_err(|error| invalid_decimal("change.price", error.to_string()))?,
                ),
                quantity: Some(quantity),
                source_sequence: None,
            };
            let (bids, asks) = match side {
                "buy" => (vec![level], Vec::new()),
                "sell" => (Vec::new(), vec![level]),
                _ => {
                    return Err(VenueDecodeError::MalformedFrame(
                        "invalid KuCoin Futures depth side",
                    ))
                }
            };
            let sequence = raw_flexible_u64(&data, "sequence")?;
            (
                bids,
                asks,
                sequence,
                sequence,
                raw_flexible_i64(&data, "timestamp")?,
            )
        }
        v1::MarketType::Unspecified => unreachable!(),
    };
    if first > last {
        return Err(VenueDecodeError::InvalidSourceSequence);
    }
    Ok(vec![build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::DepthDelta,
        depth_parameters(depth_levels(frame.market_type())),
        Some(v1::SourceChannel::KucoinBooks),
        v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
            bid_levels: bids,
            ask_levels: asks,
        }),
        &[source_timestamp(
            source_time,
            v1::TimestampKind::SourceEvent,
        )?],
        Some(source_sequence(first, last, None)?),
    )?])
}

fn decode_ticker_stats(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let data = raw_fields_field(root, "data")?;
    let (row, symbol, source_time, sequence) = match frame.market_type() {
        v1::MarketType::Spot => {
            let row = raw_fields_field(&data, "data")?;
            let symbol = raw_required_string(&row, "symbol")?;
            let source_time = raw_flexible_i64(&row, "datetime")?;
            (
                row,
                symbol,
                source_time,
                Some(raw_flexible_u64(&data, "sequence")?),
            )
        }
        v1::MarketType::Futures => {
            let symbol = raw_required_string(&data, "symbol")?;
            let source_time = raw_flexible_i64(&data, "ts")?;
            (data, symbol, source_time, None)
        }
        v1::MarketType::Unspecified => unreachable!(),
    };
    let metadata = metadata(frame.market_type(), &symbol)?;
    let payload = match frame.market_type() {
        v1::MarketType::Spot => v1::TickerStatsPayload {
            last_price: Some(decimal(&row, "lastTradedPrice")?),
            price_change_percentage: Some(decimal(&row, "changeRate")?),
            high_24h: Some(decimal(&row, "high")?),
            low_24h: Some(decimal(&row, "low")?),
            volume_24h: Some(decimal(&row, "vol")?),
            quote_volume_24h: Some(decimal(&row, "volValue")?),
        },
        v1::MarketType::Futures => v1::TickerStatsPayload {
            last_price: Some(decimal(&row, "lastPrice")?),
            price_change_percentage: Some(decimal(&row, "priceChgPct")?),
            high_24h: Some(decimal(&row, "highPrice")?),
            low_24h: Some(decimal(&row, "lowPrice")?),
            volume_24h: Some(decimal(&row, "volume")?),
            quote_volume_24h: Some(decimal(&row, "turnover")?),
        },
        v1::MarketType::Unspecified => unreachable!(),
    };
    Ok(vec![build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::TickerStats,
        empty_parameters(),
        Some(v1::SourceChannel::KucoinTicker),
        v1::normalized_event_payload::Payload::TickerStats(payload),
        &[source_timestamp(
            source_time,
            v1::TimestampKind::SourceEvent,
        )?],
        sequence
            .map(|value| source_sequence(value, value, None))
            .transpose()?,
    )?])
}

fn decode_kline(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    topic: &str,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let data = raw_fields_field(root, "data")?;
    let symbol = raw_required_string(&data, "symbol")?;
    let metadata = metadata(frame.market_type(), &symbol)?;
    let token =
        topic
            .rsplit_once('_')
            .map(|(_, token)| token)
            .ok_or(VenueDecodeError::MalformedFrame(
                "KuCoin candle topic omitted interval",
            ))?;
    let interval = canonical_kline_interval(token).ok_or(VenueDecodeError::UnsupportedChannel)?;
    let duration_ms = interval_duration_ms(interval)?;
    let candle = raw_array(&data, "candles")?;
    if candle.len() < 7 {
        return Err(VenueDecodeError::MissingField("data.candles[6]"));
    }
    let open_seconds = raw_i64(row_value(&candle, 0, "data.candles[0]")?, "data.candles[0]")?;
    let open_ms = open_seconds
        .checked_mul(1_000)
        .ok_or(VenueDecodeError::MalformedFrame(
            "KuCoin candle open timestamp overflow",
        ))?;
    let close_ms = open_ms
        .checked_add(duration_ms)
        .and_then(|value| value.checked_sub(1))
        .ok_or(VenueDecodeError::MalformedFrame(
            "KuCoin candle close timestamp overflow",
        ))?;
    let volume_index = if frame.market_type() == v1::MarketType::Spot {
        5
    } else {
        6
    };
    let wire_volume = row_decimal(&candle, volume_index, "data.candles.volume")?;
    let volume = metadata
        .base_quantity(&wire_volume)
        .map_err(|error| invalid_decimal("data.candles.volume", error.to_string()))?;
    let quote_volume = (frame.market_type() == v1::MarketType::Spot)
        .then(|| row_decimal(&candle, 6, "data.candles[6]"))
        .transpose()?;
    let source_time = raw_flexible_i64(&data, "time")?;
    Ok(vec![build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::Kline,
        interval_parameters(interval),
        Some(v1::SourceChannel::KucoinCandles),
        v1::normalized_event_payload::Payload::Kline(v1::KlinePayload {
            interval: interval.to_owned(),
            open: Some(row_decimal(&candle, 1, "data.candles[1]")?),
            high: Some(row_decimal(&candle, 3, "data.candles[3]")?),
            low: Some(row_decimal(&candle, 4, "data.candles[4]")?),
            close: Some(row_decimal(&candle, 2, "data.candles[2]")?),
            volume: Some(volume),
            quote_volume,
            trade_count: None,
            // This wire has no final marker. EXI confirms the close through history.
            is_final: Some(false),
            open_time: Some(crate::venue::source_timestamp(
                open_ms,
                v1::TimestampKind::SourceEvent,
            )),
            // KuCoin states no close time.
            close_time: Some(crate::venue::source_timestamp(
                close_ms,
                v1::TimestampKind::Derived,
            )),
        }),
        &[source_timestamp(
            source_time,
            v1::TimestampKind::SourceEvent,
        )?],
        None,
    )?])
}

fn decode_instrument(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    topic: &str,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    if frame.market_type() != v1::MarketType::Futures {
        return Err(VenueDecodeError::UnsupportedChannel);
    }
    let data = raw_fields_field(root, "data")?;
    let metadata = metadata(frame.market_type(), &topic_symbol(topic)?)?;
    let source_time = raw_flexible_i64(&data, "timestamp")?;
    let timestamp = source_timestamp(source_time, v1::TimestampKind::SourceEvent)?;
    let subject = raw_required_string(root, "subject")?;
    let mut events = Vec::new();
    match subject.as_str() {
        "mark.index.price" => {
            let mark = decimal(&data, "markPrice")?;
            let index = decimal(&data, "indexPrice")?;
            events.push(build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::MarkPrice,
                empty_parameters(),
                Some(v1::SourceChannel::KucoinInstrument),
                v1::normalized_event_payload::Payload::MarkPrice(v1::MarkPricePayload {
                    mark_price: Some(mark),
                    index_price: Some(index.clone()),
                    funding_rate: None,
                    next_funding_time: None,
                }),
                std::slice::from_ref(&timestamp),
                None,
            )?);
            events.push(build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::IndexPrice,
                empty_parameters(),
                Some(v1::SourceChannel::KucoinInstrument),
                v1::normalized_event_payload::Payload::IndexPrice(v1::IndexPricePayload {
                    index_price: Some(index),
                }),
                std::slice::from_ref(&timestamp),
                None,
            )?);
        }
        "funding.rate" => {
            let rate = decimal(&data, "fundingRate")?;
            let granularity = raw_flexible_i64(&data, "granularity")?;
            events.push(build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::FundingRate,
                empty_parameters(),
                Some(v1::SourceChannel::KucoinInstrument),
                v1::normalized_event_payload::Payload::FundingRate(v1::FundingRatePayload {
                    rate: Some(rate.clone()),
                    predicted_rate: (granularity == 60_000).then_some(rate),
                    funding_time: None,
                }),
                std::slice::from_ref(&timestamp),
                None,
            )?);
        }
        _ => return Err(VenueDecodeError::UnsupportedChannel),
    }
    Ok(events)
}

fn metadata(
    market_type: v1::MarketType,
    wire_symbol: &str,
) -> Result<std::sync::Arc<KucoinInstrument>, VenueDecodeError> {
    instrument_for_wire(market_type, wire_symbol)
        .map_err(|_| VenueDecodeError::MalformedFrame("KuCoin catalog unavailable"))?
        .ok_or(VenueDecodeError::MalformedFrame(
            "KuCoin wire instrument absent from catalog",
        ))
}

fn delta_ladder(
    raw: &RawFields<'_>,
    field: &'static str,
    metadata: &KucoinInstrument,
) -> Result<Vec<v1::DepthLevel>, VenueDecodeError> {
    let rows: Vec<Vec<&RawValue>> = serde_json::from_str(
        raw.get(field)
            .ok_or(VenueDecodeError::MissingField(field))?
            .get(),
    )
    .map_err(|_| VenueDecodeError::TypeMismatch {
        field,
        expected: "array of price, size, sequence arrays",
    })?;
    let mut levels = Vec::with_capacity(rows.len());
    for row in &rows {
        if row.len() < 3 {
            return Err(VenueDecodeError::MissingField("depth level sequence"));
        }
        let price = raw_decimal(row[0], field)?;
        // KuCoin states a price-0 change as a sequence-only update: the
        // message advances the book's sequence and changes no level.
        // https://www.kucoin.com/docs-new/3470068w0.md
        if is_zero_decimal(&price) {
            continue;
        }
        let quantity = metadata
            .base_quantity(&raw_decimal(row[1], field)?)
            .map_err(|error| invalid_decimal(field, error.to_string()))?;
        // The row's own sequence reaches the join, which drops a straddling
        // row the seed already contains.
        let sequence = raw_u64(row[2], field)?;
        levels.push(v1::DepthLevel {
            price: Some(price),
            quantity: Some(quantity),
            source_sequence: Some(sequence),
        });
    }
    Ok(levels)
}

pub(super) fn required_object<'a>(
    map: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a Map<String, Value>, VenueDecodeError> {
    object(
        map.get(field)
            .ok_or(VenueDecodeError::MissingField(field))?,
        field,
    )
}

pub(super) fn required_string(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<String, VenueDecodeError> {
    map.get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .ok_or(VenueDecodeError::MissingField(field))
}

fn decimal(raw: &RawFields<'_>, field: &'static str) -> Result<v1::ExactDecimal, VenueDecodeError> {
    raw.get(field)
        .ok_or(VenueDecodeError::MissingField(field))
        .and_then(|value| raw_decimal(value, field))
}

fn raw_decimal(raw: &RawValue, field: &'static str) -> Result<v1::ExactDecimal, VenueDecodeError> {
    parse_venue_decimal(raw.get().as_bytes())
        .map_err(|error| invalid_decimal(field, error.to_string()))
}

fn raw_array<'a>(
    raw: &'a RawFields<'_>,
    field: &'static str,
) -> Result<Vec<&'a RawValue>, VenueDecodeError> {
    serde_json::from_str(
        raw.get(field)
            .ok_or(VenueDecodeError::MissingField(field))?
            .get(),
    )
    .map_err(|_| VenueDecodeError::TypeMismatch {
        field,
        expected: "array",
    })
}

fn row_decimal(
    values: &[&RawValue],
    index: usize,
    field: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    raw_decimal(row_value(values, index, field)?, field)
}

fn raw_i64(raw: &RawValue, field: &'static str) -> Result<i64, VenueDecodeError> {
    raw.get()
        .trim_matches('"')
        .parse()
        .map_err(|_| VenueDecodeError::TypeMismatch {
            field,
            expected: "i64 integer",
        })
}

fn raw_u64(raw: &RawValue, field: &'static str) -> Result<u64, VenueDecodeError> {
    raw.get()
        .trim_matches('"')
        .parse()
        .map_err(|_| VenueDecodeError::TypeMismatch {
            field,
            expected: "u64 integer",
        })
}

pub(super) fn flexible_i64(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<i64, VenueDecodeError> {
    match map.get(field) {
        Some(Value::String(value)) => value.parse().map_err(|_| VenueDecodeError::TypeMismatch {
            field,
            expected: "i64 integer",
        }),
        Some(Value::Number(value)) => value.as_i64().ok_or(VenueDecodeError::TypeMismatch {
            field,
            expected: "i64 integer",
        }),
        Some(_) => Err(VenueDecodeError::TypeMismatch {
            field,
            expected: "i64 integer",
        }),
        None => Err(VenueDecodeError::MissingField(field)),
    }
}

pub(super) fn flexible_u64(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<u64, VenueDecodeError> {
    match map.get(field) {
        Some(Value::String(value)) => value.parse().map_err(|_| VenueDecodeError::TypeMismatch {
            field,
            expected: "u64 integer",
        }),
        Some(Value::Number(value)) => value.as_u64().ok_or(VenueDecodeError::TypeMismatch {
            field,
            expected: "u64 integer",
        }),
        Some(_) => Err(VenueDecodeError::TypeMismatch {
            field,
            expected: "u64 integer",
        }),
        None => Err(VenueDecodeError::MissingField(field)),
    }
}

fn raw_flexible_i64(object: &RawFields<'_>, field: &'static str) -> Result<i64, VenueDecodeError> {
    let token = object
        .get(field)
        .ok_or(VenueDecodeError::MissingField(field))?
        .get();
    let body = token
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(token);
    body.parse().map_err(|_| VenueDecodeError::TypeMismatch {
        field,
        expected: "i64 integer",
    })
}

fn raw_flexible_u64(object: &RawFields<'_>, field: &'static str) -> Result<u64, VenueDecodeError> {
    let token = object
        .get(field)
        .ok_or(VenueDecodeError::MissingField(field))?
        .get();
    let body = token
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(token);
    body.parse().map_err(|_| VenueDecodeError::TypeMismatch {
        field,
        expected: "u64 integer",
    })
}

fn side(value: &str) -> Result<v1::MarketSide, VenueDecodeError> {
    match value {
        "buy" => Ok(v1::MarketSide::Buy),
        "sell" => Ok(v1::MarketSide::Sell),
        _ => Err(VenueDecodeError::MalformedFrame(
            "invalid KuCoin market side",
        )),
    }
}

fn topic_symbol(topic: &str) -> Result<String, VenueDecodeError> {
    topic
        .rsplit_once(':')
        .map(|(_, value)| value)
        .and_then(|value| value.split(',').next())
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .ok_or(VenueDecodeError::MissingField("topic symbol"))
}

fn source_timestamp(
    value: i64,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, VenueDecodeError> {
    if value < 0 {
        return Err(VenueDecodeError::MalformedFrame(
            "negative KuCoin source timestamp",
        ));
    }
    let unit = if value >= 1_000_000_000_000_000 {
        v1::TimeUnit::Nanoseconds
    } else if value >= 1_000_000_000_000 {
        v1::TimeUnit::Milliseconds
    } else {
        v1::TimeUnit::Seconds
    };
    Ok(v1::Timestamp {
        epoch_value: value,
        unit: unit as i32,
        kind: kind as i32,
    })
}

fn interval_duration_ms(interval: &str) -> Result<i64, VenueDecodeError> {
    let minutes: i64 = match interval {
        "1m" => 1,
        "3m" => 3,
        "5m" => 5,
        "15m" => 15,
        "30m" => 30,
        "1h" => 60,
        "2h" => 120,
        "4h" => 240,
        "6h" => 360,
        "8h" => 480,
        "12h" => 720,
        "1d" => 1_440,
        "1w" => 10_080,
        _ => return Err(VenueDecodeError::UnsupportedChannel),
    };
    minutes
        .checked_mul(60_000)
        .ok_or(VenueDecodeError::MalformedFrame(
            "KuCoin candle duration overflow",
        ))
}

fn invalid_decimal(field: &'static str, message: String) -> VenueDecodeError {
    VenueDecodeError::InvalidDecimal { field, message }
}
