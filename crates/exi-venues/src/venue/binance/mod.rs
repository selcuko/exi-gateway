mod public_adapter;
mod public_supplement;
pub use public_adapter::{Adapter, VENUE};
mod administration;
mod authenticated;
mod catalog;
pub mod declaration;
pub mod dispatch;
pub mod private_worker;
pub use private_worker::BinancePrivateConnector;
mod account_history;
mod execution;
pub mod historical;
mod history;
mod order_commands;
mod private_session;
mod private_stream;
mod response;
mod rest;
mod session;
mod ws;

pub use authenticated::{
    BinanceApiErrorContext, BinanceApiFailure, BinanceEndpoint, BinanceFailureKind,
    BinanceHttpMethod, BinanceRateLimitObservation, BinanceRawResponse, BinanceRequestBuilder,
    BinanceRequestError, BinanceRestClient, BinanceRestClientError, BinanceRestScope,
    BinanceScheduledRestClient, BinanceScheduledRestError, BinanceSigner, BinanceTimeOffset,
};
pub use catalog::{decode_catalog, BinanceCatalogError};
pub use execution::{BinanceExecutionCodec, BinanceExecutionCodecError, BinanceRestCall};
pub use private_session::{
    BinancePrivateAuthAck, BinancePrivateLifecycleCodec, BinancePrivateSessionError,
    BinancePrivateSessionKind, BinancePrivateSessionToken,
};
pub use private_stream::{BinancePrivateFrameDecoder, BinancePrivateStreamDecodeError};
pub use response::{
    BinanceExecutionConstraintSnapshot, BinanceExecutionResponseDecoder, BinanceResponseDecodeError,
};
pub use rest::{BinanceRestSupplement, BinanceSupplementDecoder};
pub use session::{run_session, BinanceSessionCommand, BinanceSessionConfig, BinanceSessionError};
pub use ws::{
    build_combined_stream_url, classify_subscription_ack, topic_for_admission,
    BinanceSubscriptionAck, BinanceWsError, BinanceWsRoute, BinanceWsTopic,
    BINANCE_FUTURES_DISCOVERY_URL, BINANCE_FUTURES_MARKET_WS_URL, BINANCE_FUTURES_PUBLIC_WS_URL,
    BINANCE_SPOT_DISCOVERY_URL, BINANCE_SPOT_WS_URL,
};

use exi_contract::v1;
use serde_json::Value;

use crate::log_throttle::LogThrottle;
use crate::venue::{
    build_ws_event as build_event, decimal, depth_parameters, empty_parameters,
    interval_parameters, is_zero_decimal, ladder, optional_decimal, raw_boolean, raw_fields_field,
    raw_integer, raw_optional_bool, raw_optional_i64, raw_optional_u64, raw_string, raw_text,
    raw_unsigned, source_sequence as sequence, source_timestamp, ActiveDeltaDepths, FrameSubject,
    RawFields, RawVenueFrame, VenueDecodeError, VenueFrameDecoder,
};
use crate::UnsequencedMarketEvent;

static ZERO_NA_TRADE_WARNING: LogThrottle = LogThrottle::new(30_000);

/// One diff-depth stream serves every depth product; its seed depth is the
/// only difference, so each delta is labelled once per active product.
#[derive(Debug, Default)]
pub struct BinanceFrameDecoder {
    delta_depths: ActiveDeltaDepths,
}

impl VenueFrameDecoder for BinanceFrameDecoder {
    fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        if frame.venue() != v1::ExiVenue::Binance {
            return Err(VenueDecodeError::MalformedFrame(
                "Binance decoder received another venue",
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
                return Err(VenueDecodeError::MalformedFrame("invalid Binance JSON"));
            }
        };
        let stream = raw_text(&root, "stream");
        if let Some((symbol, levels)) = stream.as_deref().and_then(partial_depth_identity) {
            let payload = raw_fields_field(&root, "data")?;
            return Ok(vec![decode_partial_depth(
                &frame, &payload, symbol, levels,
            )?]);
        }

        let data;
        let payload = if root.contains_key("stream") && root.contains_key("data") {
            data = raw_fields_field(&root, "data")?;
            &data
        } else {
            &root
        };
        let Some(event_type) = raw_text(payload, "e") else {
            if ["u", "s", "b", "a"]
                .iter()
                .all(|name| payload.contains_key(*name))
            {
                return Ok(vec![decode_bbo(&frame, payload)?]);
            }
            return Ok(Vec::new());
        };

        let trade_classification = raw_text(payload, "X");
        match event_type.as_ref() {
            "trade"
                if frame.market_type() == v1::MarketType::Futures
                    && trade_classification.as_deref() == Some("NA")
                    && decimal(payload, "p").is_ok_and(|value| is_zero_decimal(&value))
                    && decimal(payload, "q").is_ok_and(|value| is_zero_decimal(&value)) =>
            {
                if let Some(suppressed) = ZERO_NA_TRADE_WARNING.admit() {
                    let symbol = raw_text(payload, "s");
                    // A venue answer, not an EXI failure: info, so the deploy
                    // rail's new-warning check does not roll back on it.
                    tracing::info!(
                        venue = "binance",
                        trade_classification = trade_classification.as_deref(),
                        topic = stream.as_deref(),
                        symbol = symbol.as_deref(),
                        suppressed,
                        "skipping individual futures trade with zero price and quantity"
                    );
                }
                Ok(Vec::new())
            }
            "trade" => Ok(vec![decode_trade(
                &frame,
                payload,
                v1::SourceChannel::Trade,
            )?]),
            "aggTrade" => Ok(vec![decode_trade(
                &frame,
                payload,
                v1::SourceChannel::AggTrade,
            )?]),
            "bookTicker" => Ok(vec![decode_bbo(&frame, payload)?]),
            "depthUpdate" => decode_depth_delta(&frame, payload, &self.delta_depths),
            "markPriceUpdate" if frame.market_type() == v1::MarketType::Futures => {
                decode_mark_price(&frame, payload)
            }
            "kline" => Ok(vec![decode_kline(&frame, payload)?]),
            "forceOrder" if frame.market_type() == v1::MarketType::Futures => {
                Ok(vec![decode_liquidation(&frame, payload)?])
            }
            "24hrTicker" => Ok(vec![decode_ticker_stats(&frame, payload)?]),
            _ => Err(VenueDecodeError::UnsupportedChannel),
        }
    }

    fn retain_feeds(&mut self, active_feeds: &[v1::FeedKey]) {
        self.delta_depths
            .retain(v1::ExiVenue::Binance, active_feeds);
    }

    fn frame_subjects(&self, frame: RawVenueFrame<'_>) -> Vec<FrameSubject> {
        let Ok(root) = serde_json::from_slice::<Value>(frame.payload()) else {
            return Vec::new();
        };
        let Some(root) = root.as_object() else {
            return Vec::new();
        };
        if let Some((symbol, _)) = root
            .get("stream")
            .and_then(Value::as_str)
            .and_then(partial_depth_identity)
        {
            return subjects(&symbol, &[v1::EventFamily::DepthSnapshot]);
        }
        let payload = root.get("data").and_then(Value::as_object).unwrap_or(root);
        let symbol = payload
            .get("s")
            .or_else(|| payload.get("o").and_then(|order| order.get("s")))
            .and_then(Value::as_str);
        let Some(symbol) = symbol else {
            return Vec::new();
        };
        let families: &[v1::EventFamily] = match payload.get("e").and_then(Value::as_str) {
            Some("trade" | "aggTrade") => &[v1::EventFamily::Trade],
            Some("bookTicker") | None => &[v1::EventFamily::Bbo],
            Some("depthUpdate") => &[v1::EventFamily::DepthDelta],
            Some("markPriceUpdate") => &[
                v1::EventFamily::MarkPrice,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::FundingRate,
            ],
            Some("kline") => &[v1::EventFamily::Kline],
            Some("forceOrder") => &[v1::EventFamily::Liquidation],
            Some("24hrTicker") => &[v1::EventFamily::TickerStats],
            Some(_) => &[],
        };
        subjects(symbol, families)
    }
}

fn subjects(symbol: &str, families: &[v1::EventFamily]) -> Vec<FrameSubject> {
    families
        .iter()
        .map(|family| FrameSubject {
            venue_symbol: symbol.to_owned(),
            family: *family,
        })
        .collect()
}

fn decode_trade(
    frame: &RawVenueFrame<'_>,
    payload: &RawFields<'_>,
    channel: v1::SourceChannel,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let symbol = raw_string(payload, "s")?;
    let source_ms = raw_integer(payload, "T")?;
    let trade_id = match channel {
        v1::SourceChannel::Trade => raw_optional_u64(payload, "t")?,
        v1::SourceChannel::AggTrade => raw_optional_u64(payload, "a")?,
        _ => None,
    };
    let source_sequence = match channel {
        v1::SourceChannel::AggTrade => match (
            raw_optional_u64(payload, "f")?,
            raw_optional_u64(payload, "l")?,
            trade_id,
        ) {
            (Some(first), Some(last), _) => Some(sequence(first, last, None)?),
            (_, _, Some(id)) => Some(sequence(id, id, None)?),
            _ => None,
        },
        _ => trade_id.map(|id| sequence(id, id, None)).transpose()?,
    };
    let side = if raw_boolean(payload, "m")? {
        v1::MarketSide::Sell
    } else {
        v1::MarketSide::Buy
    };
    build_event(
        frame,
        symbol,
        v1::EventFamily::Trade,
        empty_parameters(),
        Some(channel),
        v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
            price: Some(decimal(payload, "p")?),
            quantity: Some(decimal(payload, "q")?),
            side: side as i32,
            trade_id: trade_id.map(|id| id.to_string()),
        }),
        &[source_timestamp(
            source_ms,
            v1::TimestampKind::SourceTransaction,
        )],
        source_sequence,
    )
}

fn decode_bbo(
    frame: &RawVenueFrame<'_>,
    payload: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let symbol = raw_string(payload, "s")?;
    let source_ms = raw_optional_i64(payload, "E")?.or(raw_optional_i64(payload, "T")?);
    let source_sequence = raw_optional_u64(payload, "u")?
        .map(|value| sequence(value, value, None))
        .transpose()?;
    build_event(
        frame,
        symbol,
        v1::EventFamily::Bbo,
        empty_parameters(),
        Some(v1::SourceChannel::BookTicker),
        v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
            bid_price: Some(decimal(payload, "b")?),
            bid_quantity: Some(decimal(payload, "B")?),
            ask_price: Some(decimal(payload, "a")?),
            ask_quantity: Some(decimal(payload, "A")?),
        }),
        &source_ms
            .map(|value| source_timestamp(value, v1::TimestampKind::SourceEvent))
            .into_iter()
            .collect::<Vec<_>>(),
        source_sequence,
    )
}

fn decode_depth_delta(
    frame: &RawVenueFrame<'_>,
    payload: &RawFields<'_>,
    delta_depths: &ActiveDeltaDepths,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let symbol = raw_string(payload, "s")?;
    let source_ms = raw_integer(payload, "E")?;
    let first = raw_unsigned(payload, "U")?;
    let last = raw_unsigned(payload, "u")?;
    let previous = raw_optional_u64(payload, "pu")?;
    let bids = ladder(payload, "b")?;
    let asks = ladder(payload, "a")?;
    let timestamps = [source_timestamp(source_ms, v1::TimestampKind::SourceEvent)];
    let source_sequence = sequence(first, last, previous)?;
    let products = delta_depths.levels(frame.market_type(), &symbol);
    let last = products.len().saturating_sub(1);
    let mut bid_levels = Some(bids);
    let mut ask_levels = Some(asks);
    let mut events = Vec::with_capacity(products.len());
    for (index, levels) in products.into_iter().enumerate() {
        // The last product receives the ladder itself; earlier products copy
        // it, as they must each own their event's levels.
        let (bid_levels, ask_levels) = if index == last {
            (
                bid_levels.take().expect("delta ladders are taken once"),
                ask_levels.take().expect("delta ladders are taken once"),
            )
        } else {
            (
                bid_levels.as_ref().expect("delta ladders exist").clone(),
                ask_levels.as_ref().expect("delta ladders exist").clone(),
            )
        };
        events.push(build_event(
            frame,
            symbol.clone(),
            v1::EventFamily::DepthDelta,
            depth_parameters(levels),
            None,
            v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                bid_levels,
                ask_levels,
            }),
            &timestamps,
            Some(source_sequence),
        )?);
    }
    Ok(events)
}

fn decode_partial_depth(
    frame: &RawVenueFrame<'_>,
    payload: &RawFields<'_>,
    symbol: String,
    levels: u32,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let source_ms = raw_optional_i64(payload, "E")?.or(raw_optional_i64(payload, "T")?);
    let source_sequence = if let Some(last) = raw_optional_u64(payload, "lastUpdateId")? {
        Some(sequence(last, last, None)?)
    } else {
        match (
            raw_optional_u64(payload, "U")?,
            raw_optional_u64(payload, "u")?,
        ) {
            (Some(first), Some(last)) => {
                Some(sequence(first, last, raw_optional_u64(payload, "pu")?)?)
            }
            _ => None,
        }
    };
    let (bid_key, ask_key) = if payload.contains_key("bids") {
        ("bids", "asks")
    } else {
        ("b", "a")
    };
    build_event(
        frame,
        symbol,
        v1::EventFamily::DepthSnapshot,
        depth_parameters(levels),
        None,
        v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
            bid_levels: ladder(payload, bid_key)?,
            ask_levels: ladder(payload, ask_key)?,
        }),
        &source_ms
            .map(|value| source_timestamp(value, v1::TimestampKind::SourceEvent))
            .into_iter()
            .collect::<Vec<_>>(),
        source_sequence,
    )
}

fn decode_mark_price(
    frame: &RawVenueFrame<'_>,
    payload: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let symbol = raw_string(payload, "s")?;
    let source_ms = raw_integer(payload, "E")?;
    let mark_price = decimal(payload, "p")?;
    let index_price = optional_decimal(payload, "i")?;
    let funding_rate = optional_decimal(payload, "r")?;
    let funding_time = raw_optional_i64(payload, "T")?
        .map(|value| source_timestamp(value, v1::TimestampKind::SourceTransaction));
    let event_time = source_timestamp(source_ms, v1::TimestampKind::SourceEvent);
    let mut events = vec![build_event(
        frame,
        symbol.clone(),
        v1::EventFamily::MarkPrice,
        empty_parameters(),
        None,
        v1::normalized_event_payload::Payload::MarkPrice(v1::MarkPricePayload {
            mark_price: Some(mark_price),
            index_price: index_price.clone(),
            funding_rate: funding_rate.clone(),
            next_funding_time: funding_time.clone(),
        }),
        std::slice::from_ref(&event_time),
        None,
    )?];
    if let Some(index_price) = index_price {
        events.push(build_event(
            frame,
            symbol.clone(),
            v1::EventFamily::IndexPrice,
            empty_parameters(),
            None,
            v1::normalized_event_payload::Payload::IndexPrice(v1::IndexPricePayload {
                index_price: Some(index_price),
            }),
            std::slice::from_ref(&event_time),
            None,
        )?);
    }
    if let Some(rate) = funding_rate {
        events.push(build_event(
            frame,
            symbol,
            v1::EventFamily::FundingRate,
            empty_parameters(),
            None,
            v1::normalized_event_payload::Payload::FundingRate(v1::FundingRatePayload {
                rate: Some(rate),
                predicted_rate: None,
                funding_time,
            }),
            std::slice::from_ref(&event_time),
            None,
        )?);
    }
    Ok(events)
}

fn decode_kline(
    frame: &RawVenueFrame<'_>,
    payload: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let symbol = raw_string(payload, "s")?;
    let kline = raw_fields_field(payload, "k")?;
    // The event time is not the candle's open, so the open is required.
    let source_ms = raw_optional_i64(&kline, "t")?.ok_or(VenueDecodeError::MissingField("k.t"))?;
    // Binance's close time is the candle's last millisecond.
    let close_ms = raw_optional_i64(&kline, "T")?.ok_or(VenueDecodeError::MissingField("k.T"))?;
    let interval = raw_string(&kline, "i")?;
    let trade_count = raw_optional_u64(&kline, "n")?
        .map(|value| {
            u32::try_from(value)
                .map_err(|_| VenueDecodeError::MalformedFrame("kline trade count exceeds u32"))
        })
        .transpose()?;
    // Binance stamps f/L as -1 on a trade-less kline update.
    let source_sequence = match (
        raw_optional_i64(&kline, "f")?,
        raw_optional_i64(&kline, "L")?,
    ) {
        (Some(first), Some(last)) if first > 0 && last >= first => Some(sequence(
            u64::try_from(first).expect("positive i64 fits u64"),
            u64::try_from(last).expect("bounded-below i64 fits u64"),
            None,
        )?),
        _ => None,
    };
    build_event(
        frame,
        symbol,
        v1::EventFamily::Kline,
        interval_parameters(&interval),
        Some(v1::SourceChannel::Kline),
        v1::normalized_event_payload::Payload::Kline(v1::KlinePayload {
            interval,
            open: Some(decimal(&kline, "o")?),
            high: Some(decimal(&kline, "h")?),
            low: Some(decimal(&kline, "l")?),
            close: Some(decimal(&kline, "c")?),
            volume: Some(decimal(&kline, "v")?),
            quote_volume: optional_decimal(&kline, "q")?,
            trade_count,
            is_final: raw_optional_bool(&kline, "x")?,
            open_time: Some(source_timestamp(source_ms, v1::TimestampKind::SourceEvent)),
            close_time: Some(source_timestamp(close_ms, v1::TimestampKind::SourceEvent)),
        }),
        &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
        source_sequence,
    )
}

fn decode_liquidation(
    frame: &RawVenueFrame<'_>,
    payload: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let order = raw_fields_field(payload, "o")?;
    let symbol = raw_string(&order, "s")?;
    let source_ms = raw_optional_i64(payload, "E")?
        .or(raw_optional_i64(&order, "T")?)
        .ok_or(VenueDecodeError::MissingField("E/o.T"))?;
    let side = match raw_string(&order, "S")?.as_str() {
        "BUY" => v1::MarketSide::Buy,
        "SELL" => v1::MarketSide::Sell,
        _ => return Err(VenueDecodeError::MalformedFrame("invalid liquidation side")),
    };
    build_event(
        frame,
        symbol,
        v1::EventFamily::Liquidation,
        empty_parameters(),
        None,
        v1::normalized_event_payload::Payload::Liquidation(v1::LiquidationPayload {
            side: side as i32,
            price: Some(decimal(&order, "p")?),
            quantity: Some(decimal(&order, "q")?),
        }),
        &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
        None,
    )
}

/// `<symbol>@ticker`, the rolling 24 h window: `P` is the venue's percent, as
/// stated (`-0.009` is −0.009 %).
fn decode_ticker_stats(
    frame: &RawVenueFrame<'_>,
    payload: &RawFields<'_>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let symbol = raw_string(payload, "s")?;
    let source_ms = raw_integer(payload, "E")?;
    build_event(
        frame,
        symbol,
        v1::EventFamily::TickerStats,
        empty_parameters(),
        None,
        v1::normalized_event_payload::Payload::TickerStats(v1::TickerStatsPayload {
            last_price: Some(decimal(payload, "c")?),
            price_change_percentage: Some(decimal(payload, "P")?),
            high_24h: Some(decimal(payload, "h")?),
            low_24h: Some(decimal(payload, "l")?),
            volume_24h: Some(decimal(payload, "v")?),
            quote_volume_24h: Some(decimal(payload, "q")?),
        }),
        &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
        None,
    )
}

fn partial_depth_identity(stream: &str) -> Option<(String, u32)> {
    let (symbol, suffix) = stream.split_once('@')?;
    let suffix = suffix.strip_prefix("depth")?;
    let digits = suffix.split('@').next()?;
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let levels = digits.parse().ok()?;
    Some((symbol.to_ascii_uppercase(), levels))
}
