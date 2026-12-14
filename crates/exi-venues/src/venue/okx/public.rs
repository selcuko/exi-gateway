use exi_contract::v1;
use serde_json::value::RawValue;
use serde_json::Value;

use crate::venue::{
    build_ws_event, depth_parameters, empty_parameters, interval_parameters, parse_venue_decimal,
    raw_field, raw_fields_field, raw_fields_rows, raw_nonempty_string,
    raw_optional_nonempty_string, row_value, source_sequence_inclusive_zero, source_timestamp,
    FrameSubject, RawFields, RawVenueFrame, VenueDecodeError, VenueFrameDecoder,
};
use crate::UnsequencedMarketEvent;

use super::catalog::{instrument_for_index, instrument_for_native, OkxInstrument};
use super::ws::canonical_kline_interval;

#[derive(Debug, Default)]
pub struct OkxFrameDecoder;

impl VenueFrameDecoder for OkxFrameDecoder {
    fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        if frame.venue() != v1::ExiVenue::Okx {
            return Err(VenueDecodeError::MalformedFrame(
                "OKX decoder received another venue",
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
                return Err(VenueDecodeError::MalformedFrame("invalid OKX JSON"));
            }
        };
        if root.contains_key("event") {
            return Ok(Vec::new());
        }
        let argument = raw_fields_field(&root, "arg")?;
        let channel = raw_nonempty_string(&argument, "channel")?;
        match channel.as_str() {
            "trades-all" => decode_trades(&frame, &root),
            "bbo-tbt" => decode_books(&frame, &root, &argument, true),
            "books" => decode_books(&frame, &root, &argument, false),
            "tickers" => decode_tickers(&frame, &root),
            "mark-price" => decode_mark_prices(&frame, &root),
            "index-tickers" => decode_index_prices(&frame, &root),
            "funding-rate" => decode_funding_rates(&frame, &root),
            "open-interest" => decode_open_interest(&frame, &root),
            "liquidation-orders" => decode_liquidations(&frame, &root),
            channel if canonical_kline_interval(channel).is_some() => {
                decode_klines(&frame, &root, channel, &argument)
            }
            _ => Err(VenueDecodeError::UnsupportedChannel),
        }
    }

    fn frame_subjects(&self, frame: RawVenueFrame<'_>) -> Vec<FrameSubject> {
        let Ok(root) = serde_json::from_slice::<Value>(frame.payload()) else {
            return Vec::new();
        };
        let Some(argument) = root.get("arg") else {
            return Vec::new();
        };
        let (Some(channel), Some(native)) = (
            argument.get("channel").and_then(Value::as_str),
            argument.get("instId").and_then(Value::as_str),
        ) else {
            return Vec::new();
        };
        let families: &[v1::EventFamily] = match channel {
            "trades-all" => &[v1::EventFamily::Trade],
            "bbo-tbt" => &[v1::EventFamily::Bbo],
            "books" => &[v1::EventFamily::DepthDelta, v1::EventFamily::DepthSnapshot],
            "tickers" => &[v1::EventFamily::TickerStats],
            "mark-price" => &[v1::EventFamily::MarkPrice],
            "index-tickers" => &[v1::EventFamily::IndexPrice],
            "funding-rate" => &[v1::EventFamily::FundingRate],
            "open-interest" => &[v1::EventFamily::OpenInterest],
            "liquidation-orders" => &[v1::EventFamily::Liquidation],
            channel if canonical_kline_interval(channel).is_some() => &[v1::EventFamily::Kline],
            _ => &[],
        };
        let metadata = if channel == "index-tickers" {
            instrument_for_index(native)
        } else {
            instrument_for_native(frame.market_type(), native)
        };
        let Ok(Some(metadata)) = metadata else {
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

fn decode_trades(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    aligned_data(root)?
        .into_iter()
        .map(|trade| {
            let native = raw_nonempty_string(&trade, "instId")?;
            let metadata = metadata_for_native(frame.market_type(), &native)?;
            let source_ms = string_i64(&trade, "ts")?;
            let side = market_side(raw_nonempty_string(&trade, "side")?.as_str())?;
            let quantity = metadata
                .base_quantity(&decimal(&trade, "sz")?)
                .map_err(|error| VenueDecodeError::InvalidDecimal {
                    field: "sz",
                    message: error.to_string(),
                })?;
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::Trade,
                empty_parameters(),
                Some(v1::SourceChannel::OkxTrades),
                v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
                    price: Some(decimal(&trade, "px")?),
                    quantity: Some(quantity),
                    side: side as i32,
                    trade_id: raw_optional_nonempty_string(&trade, "tradeId")?,
                }),
                &[source_timestamp(
                    source_ms,
                    v1::TimestampKind::SourceTransaction,
                )],
                None,
            )
        })
        .collect()
}

fn decode_books(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    argument: &RawFields<'_>,
    bbo: bool,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    // bbo-tbt pushes a complete best bid/ask and carries no action; the books channel
    // labels every push, and an unlabelled one must never be read as a snapshot.
    let action = match root.get("action") {
        Some(raw) => match serde_json::from_str::<String>(raw.get()) {
            Ok(value) => value,
            Err(_) => return Err(VenueDecodeError::MalformedFrame("invalid OKX books action")),
        },
        None if bbo => "snapshot".to_owned(),
        None => return Err(VenueDecodeError::MissingField("action")),
    };
    // The instrument is named once per push, in `arg`, and the venue is not
    // required to repeat it inside every datum. Reading it only from the datum
    // would refuse every frame on a session whose payloads omit it.
    let arg_native = raw_nonempty_string(argument, "instId")?;
    aligned_data(root)?
        .into_iter()
        .map(|book| {
            let native = raw_optional_nonempty_string(&book, "instId")?
                .unwrap_or_else(|| arg_native.clone());
            let metadata = metadata_for_native(frame.market_type(), &native)?;
            let source_ms = string_i64(&book, "ts")?;
            let sequence = book_sequence(&book, action == "snapshot")?;
            let bids = ladder(&book, "bids", &metadata)?;
            let asks = ladder(&book, "asks", &metadata)?;
            if bbo {
                let bid = bids
                    .first()
                    .ok_or(VenueDecodeError::MissingField("data[].bids[0]"))?;
                let ask = asks
                    .first()
                    .ok_or(VenueDecodeError::MissingField("data[].asks[0]"))?;
                return build_ws_event(
                    frame,
                    metadata.canonical_symbol.clone(),
                    v1::EventFamily::Bbo,
                    empty_parameters(),
                    Some(v1::SourceChannel::OkxBooks),
                    v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
                        bid_price: bid.price.clone(),
                        bid_quantity: bid.quantity.clone(),
                        ask_price: ask.price.clone(),
                        ask_quantity: ask.quantity.clone(),
                    }),
                    &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                    sequence,
                );
            }
            let (family, payload) = match action.as_str() {
                "snapshot" => (
                    v1::EventFamily::DepthSnapshot,
                    v1::normalized_event_payload::Payload::DepthSnapshot(
                        v1::DepthSnapshotPayload {
                            bid_levels: bids,
                            ask_levels: asks,
                        },
                    ),
                ),
                "update" => (
                    v1::EventFamily::DepthDelta,
                    v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                        bid_levels: bids,
                        ask_levels: asks,
                    }),
                ),
                _ => {
                    return Err(VenueDecodeError::MalformedFrame("invalid OKX books action"));
                }
            };
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                family,
                depth_parameters(400),
                Some(v1::SourceChannel::OkxBooks),
                payload,
                &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                sequence,
            )
        })
        .collect()
}

fn decode_tickers(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    aligned_data(root)?
        .into_iter()
        .map(|ticker| {
            let native = raw_nonempty_string(&ticker, "instId")?;
            let metadata = metadata_for_native(frame.market_type(), &native)?;
            let source_ms = string_i64(&ticker, "ts")?;
            let (volume, quote_volume) = match frame.market_type() {
                v1::MarketType::Spot => (
                    optional_decimal(&ticker, "vol24h")?,
                    optional_decimal(&ticker, "volCcy24h")?,
                ),
                v1::MarketType::Futures => (optional_decimal(&ticker, "volCcy24h")?, None),
                v1::MarketType::Unspecified => unreachable!(),
            };
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::TickerStats,
                empty_parameters(),
                Some(v1::SourceChannel::OkxTickers),
                v1::normalized_event_payload::Payload::TickerStats(v1::TickerStatsPayload {
                    last_price: optional_decimal(&ticker, "last")?,
                    // The OKX tickers channel publishes open24h but no change percentage.
                    price_change_percentage: None,
                    high_24h: optional_decimal(&ticker, "high24h")?,
                    low_24h: optional_decimal(&ticker, "low24h")?,
                    volume_24h: volume,
                    quote_volume_24h: quote_volume,
                }),
                &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                None,
            )
        })
        .collect()
}

fn decode_mark_prices(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    aligned_data(root)?
        .into_iter()
        .map(|mark| {
            let native = raw_nonempty_string(&mark, "instId")?;
            let metadata = metadata_for_native(frame.market_type(), &native)?;
            let source_ms = string_i64(&mark, "ts")?;
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::MarkPrice,
                empty_parameters(),
                Some(v1::SourceChannel::OkxMarkPrice),
                v1::normalized_event_payload::Payload::MarkPrice(v1::MarkPricePayload {
                    mark_price: Some(decimal(&mark, "markPx")?),
                    index_price: None,
                    funding_rate: None,
                    next_funding_time: None,
                }),
                &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                None,
            )
        })
        .collect()
}

fn decode_index_prices(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    aligned_data(root)?
        .into_iter()
        .map(|index| {
            let native = raw_nonempty_string(&index, "instId")?;
            let metadata = instrument_for_index(&native)
                .map_err(|_| VenueDecodeError::MalformedFrame("OKX catalog unavailable"))?
                .ok_or(VenueDecodeError::MalformedFrame(
                    "OKX index instrument absent from catalog",
                ))?;
            let source_ms = string_i64(&index, "ts")?;
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::IndexPrice,
                empty_parameters(),
                Some(v1::SourceChannel::OkxIndexTickers),
                v1::normalized_event_payload::Payload::IndexPrice(v1::IndexPricePayload {
                    index_price: Some(decimal(&index, "idxPx")?),
                }),
                &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                None,
            )
        })
        .collect()
}

fn decode_funding_rates(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    aligned_data(root)?
        .into_iter()
        .map(|funding| {
            let native = raw_nonempty_string(&funding, "instId")?;
            let metadata = metadata_for_native(frame.market_type(), &native)?;
            let source_ms = string_i64(&funding, "ts")?;
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::FundingRate,
                empty_parameters(),
                Some(v1::SourceChannel::OkxFundingRate),
                v1::normalized_event_payload::Payload::FundingRate(v1::FundingRatePayload {
                    rate: Some(decimal(&funding, "fundingRate")?),
                    predicted_rate: optional_decimal(&funding, "nextFundingRate")?,
                    funding_time: optional_string_i64(&funding, "fundingTime")?
                        .map(|value| source_timestamp(value, v1::TimestampKind::SourceTransaction)),
                }),
                &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                None,
            )
        })
        .collect()
}

fn decode_open_interest(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    aligned_data(root)?
        .into_iter()
        .map(|interest| {
            let native = raw_nonempty_string(&interest, "instId")?;
            let metadata = metadata_for_native(frame.market_type(), &native)?;
            let source_ms = string_i64(&interest, "ts")?;
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::OpenInterest,
                empty_parameters(),
                Some(v1::SourceChannel::OkxOpenInterest),
                v1::normalized_event_payload::Payload::OpenInterest(v1::OpenInterestPayload {
                    open_interest_usd: optional_decimal(&interest, "oiUsd")?,
                    open_interest: Some(decimal(&interest, "oiCcy")?),
                    open_interest_quote: None,
                }),
                &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                None,
            )
        })
        .collect()
}

fn decode_liquidations(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let mut events = Vec::new();
    for liquidation in aligned_data(root)? {
        let native = raw_nonempty_string(&liquidation, "instId")?;
        let Some(metadata) = instrument_for_native(frame.market_type(), &native)
            .map_err(|_| VenueDecodeError::MalformedFrame("OKX catalog unavailable"))?
        else {
            // liquidation-orders is scoped only by instType and therefore also
            // carries inverse/non-USDT swaps outside this EXI catalog scope.
            continue;
        };
        let details = raw_fields_rows(&liquidation, "details")?;
        for detail in details {
            let source_ms = string_i64(&detail, "ts")?;
            let quantity = metadata
                .base_quantity(&decimal(&detail, "sz")?)
                .map_err(|error| VenueDecodeError::InvalidDecimal {
                    field: "sz",
                    message: error.to_string(),
                })?;
            events.push(build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::Liquidation,
                empty_parameters(),
                Some(v1::SourceChannel::OkxLiquidationOrders),
                v1::normalized_event_payload::Payload::Liquidation(v1::LiquidationPayload {
                    side: market_side(raw_nonempty_string(&detail, "side")?.as_str())? as i32,
                    price: Some(decimal(&detail, "bkPx")?),
                    quantity: Some(quantity),
                }),
                &[source_timestamp(
                    source_ms,
                    v1::TimestampKind::SourceTransaction,
                )],
                None,
            )?);
        }
    }
    Ok(events)
}

fn decode_klines(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    channel: &str,
    argument: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let native = raw_nonempty_string(argument, "instId")?;
    let metadata = metadata_for_native(frame.market_type(), &native)?;
    let interval = canonical_kline_interval(channel).ok_or(VenueDecodeError::UnsupportedChannel)?;
    let duration_ms = interval_duration_ms(interval)?;
    let rows = candle_rows(root)?;
    rows.iter()
        .map(|row| {
            let open_ms = raw_string_i64(row_value(row, 0, "candle.ts")?, "candle.ts")?;
            let close_ms = open_ms
                .checked_add(duration_ms)
                .and_then(|value| value.checked_sub(1))
                .ok_or(VenueDecodeError::MalformedFrame(
                    "OKX candle close timestamp overflow",
                ))?;
            let (volume, quote_volume) = match frame.market_type() {
                v1::MarketType::Spot => (
                    row_decimal(row, 5, "candle.vol")?,
                    optional_row_decimal(row, 7, "candle.volCcyQuote")?,
                ),
                v1::MarketType::Futures => (
                    row_decimal(row, 6, "candle.volCcy")?,
                    optional_row_decimal(row, 7, "candle.volCcyQuote")?,
                ),
                v1::MarketType::Unspecified => unreachable!(),
            };
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::Kline,
                interval_parameters(interval),
                Some(v1::SourceChannel::OkxCandles),
                v1::normalized_event_payload::Payload::Kline(v1::KlinePayload {
                    interval: interval.to_owned(),
                    open: Some(row_decimal(row, 1, "candle.open")?),
                    high: Some(row_decimal(row, 2, "candle.high")?),
                    low: Some(row_decimal(row, 3, "candle.low")?),
                    close: Some(row_decimal(row, 4, "candle.close")?),
                    volume: Some(volume),
                    quote_volume,
                    trade_count: None,
                    is_final: Some(match raw_string(row_value(row, 8, "candle.confirm")?)? {
                        "0" => false,
                        "1" => true,
                        _ => {
                            return Err(VenueDecodeError::MalformedFrame(
                                "invalid OKX candle confirmation",
                            ));
                        }
                    }),
                    open_time: Some(source_timestamp(open_ms, v1::TimestampKind::SourceEvent)),
                    // OKX states no close time.
                    close_time: Some(source_timestamp(close_ms, v1::TimestampKind::Derived)),
                }),
                &[source_timestamp(open_ms, v1::TimestampKind::SourceEvent)],
                None,
            )
        })
        .collect()
}

fn aligned_data<'a>(root: &'a RawFields<'_>) -> Result<Vec<RawFields<'a>>, VenueDecodeError> {
    raw_fields_rows(root, "data")
}

fn candle_rows<'a>(root: &'a RawFields<'_>) -> Result<Vec<Vec<&'a RawValue>>, VenueDecodeError> {
    let raw = raw_field(root, "data")?;
    match serde_json::from_str(raw.get()) {
        Ok(rows) => Ok(rows),
        Err(_) => {
            if serde_json::from_str::<Vec<&RawValue>>(raw.get()).is_ok() {
                Err(VenueDecodeError::TypeMismatch {
                    field: "data",
                    expected: "array of candle arrays",
                })
            } else {
                Err(VenueDecodeError::TypeMismatch {
                    field: "data",
                    expected: "array",
                })
            }
        }
    }
}

fn metadata_for_native(
    market_type: v1::MarketType,
    native: &str,
) -> Result<std::sync::Arc<OkxInstrument>, VenueDecodeError> {
    instrument_for_native(market_type, native)
        .map_err(|_| VenueDecodeError::MalformedFrame("OKX catalog unavailable"))?
        .ok_or(VenueDecodeError::MalformedFrame(
            "OKX native instrument absent from catalog",
        ))
}

fn book_sequence(
    book: &RawFields<'_>,
    snapshot: bool,
) -> Result<Option<crate::venue::SourceSequence>, VenueDecodeError> {
    let Some(sequence) = optional_flexible_i64(book, "seqId")? else {
        return Ok(None);
    };
    let sequence = u64::try_from(sequence).map_err(|_| VenueDecodeError::InvalidSourceSequence)?;
    let previous = if snapshot {
        None
    } else {
        optional_flexible_i64(book, "prevSeqId")?
            .filter(|value| *value >= 0)
            .map(u64::try_from)
            .transpose()
            .map_err(|_| VenueDecodeError::InvalidSourceSequence)?
    };
    source_sequence_inclusive_zero(sequence, sequence, previous).map(Some)
}

fn ladder(
    object: &RawFields<'_>,
    name: &'static str,
    metadata: &OkxInstrument,
) -> Result<Vec<v1::DepthLevel>, VenueDecodeError> {
    let raw = object
        .get(name)
        .ok_or(VenueDecodeError::MissingField(name))?;
    let rows: Vec<Vec<&RawValue>> =
        serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
            field: name,
            expected: "array of OKX depth levels",
        })?;
    rows.iter()
        .map(|row| {
            let price = row_decimal(row, 0, "depth_level.price")?;
            let wire_quantity = row_decimal(row, 1, "depth_level.quantity")?;
            let quantity = metadata.base_quantity(&wire_quantity).map_err(|error| {
                VenueDecodeError::InvalidDecimal {
                    field: "depth_level.quantity",
                    message: error.to_string(),
                }
            })?;
            Ok(v1::DepthLevel {
                price: Some(price),
                quantity: Some(quantity),
                source_sequence: None,
            })
        })
        .collect()
}

fn decimal(
    object: &RawFields<'_>,
    name: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    let value = object
        .get(name)
        .ok_or(VenueDecodeError::MissingField(name))?;
    decimal_value(value, name)
}

fn optional_decimal(
    object: &RawFields<'_>,
    name: &'static str,
) -> Result<Option<v1::ExactDecimal>, VenueDecodeError> {
    let Some(value) = object.get(name) else {
        return Ok(None);
    };
    if matches!(value.get(), "\"\"" | "null") {
        return Ok(None);
    }
    decimal_value(value, name).map(Some)
}

fn decimal_value(
    value: &RawValue,
    name: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    parse_venue_decimal(value.get().as_bytes()).map_err(|error| VenueDecodeError::InvalidDecimal {
        field: name,
        message: error.to_string(),
    })
}

fn row_decimal(
    row: &[&RawValue],
    index: usize,
    name: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    decimal_value(row_value(row, index, name)?, name)
}

fn optional_row_decimal(
    row: &[&RawValue],
    index: usize,
    name: &'static str,
) -> Result<Option<v1::ExactDecimal>, VenueDecodeError> {
    let Some(value) = row.get(index) else {
        return Ok(None);
    };
    if matches!(value.get(), "\"\"" | "null") {
        return Ok(None);
    }
    decimal_value(value, name).map(Some)
}

fn string_i64(object: &RawFields<'_>, name: &'static str) -> Result<i64, VenueDecodeError> {
    optional_string_i64(object, name)?.ok_or(VenueDecodeError::MissingField(name))
}

fn optional_string_i64(
    object: &RawFields<'_>,
    name: &'static str,
) -> Result<Option<i64>, VenueDecodeError> {
    let Some(value) = object.get(name) else {
        return Ok(None);
    };
    let Ok(value) = serde_json::from_str::<&str>(value.get()) else {
        return Err(VenueDecodeError::TypeMismatch {
            field: name,
            expected: "integer string",
        });
    };
    if value.is_empty() {
        return Ok(None);
    }
    value
        .parse::<i64>()
        .map(Some)
        .map_err(|_| VenueDecodeError::TypeMismatch {
            field: name,
            expected: "integer string",
        })
}

fn optional_flexible_i64(
    object: &RawFields<'_>,
    name: &'static str,
) -> Result<Option<i64>, VenueDecodeError> {
    let Some(value) = object.get(name) else {
        return Ok(None);
    };
    if let Ok(value) = serde_json::from_str::<i64>(value.get()) {
        return Ok(Some(value));
    }
    match serde_json::from_str::<&str>(value.get()) {
        Ok("") => Ok(None),
        Ok(value) => value
            .parse::<i64>()
            .map(Some)
            .map_err(|_| VenueDecodeError::TypeMismatch {
                field: name,
                expected: "integer or integer string",
            }),
        // The tree read returned absence for a value that was neither an
        // integer nor a string.
        Err(_) => Ok(None),
    }
}

fn raw_string_i64(value: &RawValue, name: &'static str) -> Result<i64, VenueDecodeError> {
    raw_string(value)?
        .parse::<i64>()
        .map_err(|_| VenueDecodeError::TypeMismatch {
            field: name,
            expected: "integer string",
        })
}

fn raw_string(value: &RawValue) -> Result<&str, VenueDecodeError> {
    let token = value.get();
    if token.len() < 2 || !token.starts_with('"') || !token.ends_with('"') {
        return Err(VenueDecodeError::TypeMismatch {
            field: "array value",
            expected: "string",
        });
    }
    Ok(&token[1..token.len() - 1])
}

fn market_side(value: &str) -> Result<v1::MarketSide, VenueDecodeError> {
    match value {
        "buy" => Ok(v1::MarketSide::Buy),
        "sell" => Ok(v1::MarketSide::Sell),
        _ => Err(VenueDecodeError::MalformedFrame("invalid OKX market side")),
    }
}

fn interval_duration_ms(interval: &str) -> Result<i64, VenueDecodeError> {
    match interval {
        "1m" => Ok(60_000),
        "3m" => Ok(180_000),
        "5m" => Ok(300_000),
        "15m" => Ok(900_000),
        "30m" => Ok(1_800_000),
        "1h" => Ok(3_600_000),
        "2h" => Ok(7_200_000),
        "4h" => Ok(14_400_000),
        "6h" => Ok(21_600_000),
        "12h" => Ok(43_200_000),
        "1d" => Ok(86_400_000),
        _ => Err(VenueDecodeError::MalformedFrame(
            "unsupported OKX candle interval",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(text: &str) -> Result<Vec<Vec<String>>, VenueDecodeError> {
        let root: RawFields<'_> = serde_json::from_str(text).expect("test frame parses");
        candle_rows(&root).map(|rows| {
            rows.iter()
                .map(|row| row.iter().map(|token| token.get().to_owned()).collect())
                .collect()
        })
    }

    /// A candle frame's `data` reads as rows of source tokens. A missing
    /// member, a member that is not an array, and an array holding a row that
    /// is not an array keep their own refusals.
    #[test]
    fn candle_rows_read_tokens_and_keep_the_refusals() {
        assert_eq!(
            rows(r#"{"data":[["1700000000000","1.5"],[]]}"#),
            Ok(vec![
                vec![r#""1700000000000""#.to_owned(), r#""1.5""#.to_owned()],
                Vec::new(),
            ])
        );
        let mismatch = |expected: &'static str| {
            Err(VenueDecodeError::TypeMismatch {
                field: "data",
                expected,
            })
        };
        assert_eq!(rows(r#"{"data":{"a":1}}"#), mismatch("array"));
        assert_eq!(rows(r#"{"data":"x"}"#), mismatch("array"));
        assert_eq!(
            rows(r#"{"data":[["1"],{"a":1}]}"#),
            mismatch("array of candle arrays")
        );
        assert_eq!(rows(r#"{"data":[3]}"#), mismatch("array of candle arrays"));
        assert_eq!(rows("{}"), Err(VenueDecodeError::MissingField("data")));
    }
}
