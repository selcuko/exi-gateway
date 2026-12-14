pub mod config;
mod public_adapter;
pub use public_adapter::{Adapter, VENUE};
mod administration;
mod authenticated;
mod catalog;
mod coverage;
pub mod declaration;
pub mod dispatch;
mod facts;
pub mod historical;
mod history;
pub mod private_worker;
pub use private_worker::MexcPrivateConnector;
mod futures_execution;
mod futures_private_session;
mod futures_private_stream;
mod futures_response;
mod private_session;
mod private_stream;
mod protobuf;
mod public_supplement;
mod risk_limit;
mod session;
mod spot_execution;
mod spot_response;
mod ws;

pub use authenticated::{
    decode_server_time, MexcApiFailure, MexcAuthenticatedPreflight, MexcClockObservation,
    MexcEndpoint, MexcFailureKind, MexcHttpClient, MexcHttpClients, MexcHttpMethod,
    MexcPreflightFailure, MexcPreflightFailureKind, MexcPreflightReport, MexcRateLimitError,
    MexcRateLimitSnapshot, MexcRateLimiter, MexcRawResponse, MexcRequestBuilder, MexcRequestError,
    MexcRestCall, MexcRestClientError, MexcSubsystemPreflight, MexcTimeOffset,
};
pub use catalog::{decode_catalog, MexcCatalogError};
pub use futures_execution::{
    MexcFuturesAccountPlan, MexcFuturesCancelPlan, MexcFuturesExecutionCodec,
    MexcFuturesExecutionCodecError, MexcFuturesOrderPlacementPlan, MexcFuturesPositionPlan,
};
pub use futures_private_session::{
    MexcFuturesPrivateControlFrame, MexcFuturesPrivateLifecycleCodec,
    MexcFuturesPrivateSessionError, MEXC_FUTURES_PRIVATE_FILTERS,
    MEXC_FUTURES_PRIVATE_KEEPALIVE_INTERVAL,
};
pub use futures_private_stream::{
    MexcFuturesPositionMode, MexcFuturesPrivateFrameDecoder, MexcFuturesPrivateOrderIdentity,
    MexcFuturesPrivateStreamDecodeError,
};
pub use futures_response::{
    MexcFuturesExecutionResponseDecoder, MexcFuturesFundingIncomePage,
    MexcFuturesResponseDecodeError,
};
pub use private_session::{
    MexcSpotPrivateControlFrame, MexcSpotPrivateLifecycleCodec, MexcSpotPrivateSessionError,
    MexcSpotPrivateSessionToken, MEXC_SPOT_PRIVATE_KEEPALIVE_INTERVAL,
    MEXC_SPOT_PRIVATE_PING_INTERVAL, MEXC_SPOT_PRIVATE_TOPICS,
};
pub use private_stream::{
    MexcSpotPrivateFrameDecoder, MexcSpotPrivateOrderIdentity, MexcSpotPrivateStreamDecodeError,
};
pub use session::{run_session, MexcSessionCommand, MexcSessionConfig, MexcSessionError};
pub use spot_execution::{
    MexcSpotCancelReplacePlan, MexcSpotExecutionCodec, MexcSpotExecutionCodecError,
    MexcSpotOrderPlacementPlan,
};
pub use spot_response::{MexcSpotExecutionResponseDecoder, MexcSpotResponseDecodeError};
pub use ws::{
    classify_control_frame, heartbeat_message, subscription_for_stream, topic_for_admission,
    MexcControlFrame, MexcWsError, MexcWsRoute, MexcWsTopic, MEXC_FUTURES_DISCOVERY_URL,
    MEXC_FUTURES_WS_URL, MEXC_SPOT_DISCOVERY_URL, MEXC_SPOT_WS_URL,
};

pub fn mexc_futures_wire_symbol(canonical_symbol: &str) -> Option<String> {
    canonical_symbol
        .strip_suffix("USDT")
        .filter(|base| !base.is_empty())
        .map(|base| format!("{base}_USDT"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MexcDepthContinuity {
    Linked { previous: u64, last: u64 },
    NonGapping { version: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcDepthSequence {
    pub symbol: String,
    pub continuity: MexcDepthContinuity,
    pub is_reset: bool,
}

#[must_use]
pub fn depth_sequence(market_type: v1::MarketType, payload: &[u8]) -> Option<MexcDepthSequence> {
    match market_type {
        v1::MarketType::Spot => protobuf::depth_sequence(payload),
        v1::MarketType::Futures => futures_depth_sequence(payload),
        v1::MarketType::Unspecified => None,
    }
}

use exi_contract::v1;
use serde_json::Value;

use crate::kline_interval::canonical_chart_kline_interval;
use crate::venue::{
    build_source_event, build_ws_event, decimal, depth_parameters, empty_parameters,
    interval_parameters, ladder, optional_decimal, raw_fields_field, raw_integer, raw_optional_i64,
    raw_optional_u64, raw_string, raw_text, source_sequence, source_timestamp, ActiveDeltaDepths,
    FrameSubject, RawFields, RawVenueFrame, VenueDecodeError, VenueFrameDecoder,
};
use crate::UnsequencedMarketEvent;
use exi_contract::MEXC_ORDERBOOK_DEPTH_LEVELS;

/// One delta stream per market serves every depth product; each delta is
/// labelled once per active product.
#[derive(Debug, Default)]
pub struct MexcFrameDecoder {
    delta_depths: ActiveDeltaDepths,
}

impl VenueFrameDecoder for MexcFrameDecoder {
    fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        if frame.venue() != v1::ExiVenue::Mexc {
            return Err(VenueDecodeError::MalformedFrame(
                "MEXC decoder received another venue",
            ));
        }
        match frame.market_type() {
            v1::MarketType::Spot => decode_spot(frame, &self.delta_depths),
            v1::MarketType::Futures => decode_futures(frame, &self.delta_depths),
            v1::MarketType::Unspecified => Err(VenueDecodeError::MalformedFrame(
                "MEXC decoder received an unspecified market",
            )),
        }
    }

    fn retain_feeds(&mut self, active_feeds: &[v1::FeedKey]) {
        self.delta_depths.retain(v1::ExiVenue::Mexc, active_feeds);
    }

    /// Futures frames name their channel and symbol in JSON. A spot frame is
    /// protobuf; its failure stays with its session.
    fn frame_subjects(&self, frame: RawVenueFrame<'_>) -> Vec<FrameSubject> {
        if frame.market_type() != v1::MarketType::Futures {
            return Vec::new();
        }
        let Ok(root) = serde_json::from_slice::<Value>(frame.payload()) else {
            return Vec::new();
        };
        let (Some(channel), Some(symbol)) = (
            root.get("channel").and_then(Value::as_str),
            root.get("symbol")
                .and_then(Value::as_str)
                .and_then(|symbol| normalize_futures_symbol(symbol).ok()),
        ) else {
            return Vec::new();
        };
        let families: &[v1::EventFamily] = match channel {
            "push.deal" => &[v1::EventFamily::Trade],
            "push.ticker" => &[
                v1::EventFamily::MarkPrice,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::OpenInterest,
                v1::EventFamily::TickerStats,
            ],
            "push.depth" => &[v1::EventFamily::DepthDelta],
            "push.depth.full" => &[v1::EventFamily::DepthSnapshot],
            "push.funding.rate" => &[v1::EventFamily::FundingRate],
            "push.kline" => &[v1::EventFamily::Kline],
            _ => &[],
        };
        families
            .iter()
            .map(|family| FrameSubject {
                venue_symbol: symbol.clone(),
                family: *family,
            })
            .collect()
    }
}

fn decode_spot(
    frame: RawVenueFrame<'_>,
    delta_depths: &ActiveDeltaDepths,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    if frame.payload().first() == Some(&b'{') {
        let text = std::str::from_utf8(frame.payload())
            .map_err(|_| VenueDecodeError::MalformedFrame("invalid MEXC spot control JSON"))?;
        return if matches!(classify_control_frame(text), MexcControlFrame::Data) {
            Err(VenueDecodeError::UnsupportedChannel)
        } else {
            Ok(Vec::new())
        };
    }
    protobuf::decode(frame, delta_depths)
}

fn decode_futures(
    frame: RawVenueFrame<'_>,
    delta_depths: &ActiveDeltaDepths,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    std::str::from_utf8(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid MEXC futures JSON"))?;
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
            return Err(VenueDecodeError::MalformedFrame(
                "invalid MEXC futures JSON",
            ));
        }
    };
    if !matches!(ws::classify_control_object(&root), MexcControlFrame::Data) {
        return Ok(Vec::new());
    }
    let channel = raw_string(&root, "channel")?;
    let native_symbol = raw_string(&root, "symbol")?;
    let symbol = normalize_futures_symbol(&native_symbol)?;
    let envelope_ms = raw_integer(&root, "ts")?;
    match channel.as_str() {
        "push.deal" => {
            decode_futures_trades(&frame, &root, symbol, &futures_contract(&native_symbol)?)
        }
        "push.ticker" => decode_futures_ticker(
            &frame,
            &root,
            symbol,
            &futures_contract(&native_symbol)?,
            v1::SourceKind::Websocket,
            Some(v1::SourceChannel::MexcFuturesTicker),
        ),
        "push.depth" => {
            let products = delta_depths.levels(v1::MarketType::Futures, &symbol);
            decode_futures_depth(
                &frame,
                &root,
                symbol,
                &futures_contract(&native_symbol)?,
                envelope_ms,
                false,
                &products,
            )
        }
        "push.depth.full" => decode_futures_depth(
            &frame,
            &root,
            symbol,
            &futures_contract(&native_symbol)?,
            envelope_ms,
            true,
            &[MEXC_ORDERBOOK_DEPTH_LEVELS],
        ),
        "push.funding.rate" => {
            decode_futures_funding(&frame, &root, symbol, envelope_ms).map(|event| vec![event])
        }
        "push.kline" => {
            decode_futures_kline(&frame, &root, symbol, &futures_contract(&native_symbol)?)
                .map(|event| vec![event])
        }
        _ => Err(VenueDecodeError::UnsupportedChannel),
    }
}

/// The contract a futures symbol names, from the futures catalog. MEXC states
/// futures volumes in contracts; EXI publishes base units.
fn futures_contract(native_symbol: &str) -> Result<catalog::FuturesContract, VenueDecodeError> {
    let contract = catalog::futures_contract(native_symbol)
        .map_err(|_| VenueDecodeError::MalformedFrame("MEXC futures catalog unavailable"))?
        .ok_or(VenueDecodeError::MalformedFrame(
            "MEXC futures contract absent from catalog",
        ))?;
    Ok((*contract).clone())
}

fn base_quantity(
    contract: &catalog::FuturesContract,
    contracts: &v1::ExactDecimal,
    field: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    contract
        .base_quantity(contracts)
        .map_err(|error| VenueDecodeError::InvalidDecimal {
            field,
            message: error.to_string(),
        })
}

fn base_ladder(
    contract: &catalog::FuturesContract,
    levels: Vec<v1::DepthLevel>,
    field: &'static str,
) -> Result<Vec<v1::DepthLevel>, VenueDecodeError> {
    levels
        .into_iter()
        .map(|mut level| {
            level.quantity = level
                .quantity
                .map(|contracts| base_quantity(contract, &contracts, field))
                .transpose()?;
            Ok(level)
        })
        .collect()
}

fn decode_futures_trades(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    symbol: String,
    contract: &catalog::FuturesContract,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    futures_trade_records(root)?
        .iter()
        .map(|record| {
            let side = match raw_integer(record, "T")? {
                1 => v1::MarketSide::Buy,
                2 => v1::MarketSide::Sell,
                _ => return Err(VenueDecodeError::MalformedFrame("invalid MEXC trade side")),
            };
            let source_timestamps = raw_optional_i64(record, "t")?
                .map(|source_ms| source_timestamp(source_ms, v1::TimestampKind::SourceTransaction));
            let trade_id = raw_text(record, "i");
            build_ws_event(
                frame,
                symbol.clone(),
                v1::EventFamily::Trade,
                empty_parameters(),
                Some(v1::SourceChannel::MexcFuturesDeal),
                v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
                    price: Some(decimal(record, "p")?),
                    quantity: Some(base_quantity(contract, &decimal(record, "v")?, "v")?),
                    side: side as i32,
                    trade_id,
                }),
                source_timestamps.as_slice(),
                None,
            )
        })
        .collect()
}

/// A futures deal frame's trade records: `data` holds one object or an array
/// of objects.
fn futures_trade_records<'a>(root: &RawFields<'a>) -> Result<Vec<RawFields<'a>>, VenueDecodeError> {
    match root
        .get("data")
        .copied()
        .ok_or(VenueDecodeError::MissingField("data"))?
    {
        raw if raw.get().starts_with('[') => {
            serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
                field: "data",
                expected: "array of objects",
            })
        }
        raw if raw.get().starts_with('{') => serde_json::from_str(raw.get())
            .map(|record| vec![record])
            .map_err(|_| VenueDecodeError::TypeMismatch {
                field: "data",
                expected: "object or array of objects",
            }),
        _ => Err(VenueDecodeError::TypeMismatch {
            field: "data",
            expected: "object or array of objects",
        }),
    }
}

pub(super) fn decode_futures_ticker(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    symbol: String,
    contract: &catalog::FuturesContract,
    source_kind: v1::SourceKind,
    source_channel: Option<v1::SourceChannel>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let data = raw_fields_field(root, "data")?;
    let timestamps = raw_optional_i64(&data, "timestamp")?
        .map(|source_ms| source_timestamp(source_ms, v1::TimestampKind::SourceEvent));
    let timestamps = timestamps.as_slice();
    let mut events = Vec::with_capacity(4);
    let mark_price = optional_decimal(&data, "fairPrice")?;
    let index_price = optional_decimal(&data, "indexPrice")?;
    let funding_rate = optional_decimal(&data, "fundingRate")?;
    if let Some(mark_price) = mark_price {
        events.push(build_source_event(
            frame,
            symbol.clone(),
            v1::EventFamily::MarkPrice,
            empty_parameters(),
            source_kind,
            source_channel,
            v1::normalized_event_payload::Payload::MarkPrice(v1::MarkPricePayload {
                mark_price: Some(mark_price),
                index_price: index_price.clone(),
                funding_rate: funding_rate.clone(),
                next_funding_time: None,
            }),
            timestamps,
            None,
        )?);
    }
    if let Some(index_price) = index_price {
        events.push(build_source_event(
            frame,
            symbol.clone(),
            v1::EventFamily::IndexPrice,
            empty_parameters(),
            source_kind,
            source_channel,
            v1::normalized_event_payload::Payload::IndexPrice(v1::IndexPricePayload {
                index_price: Some(index_price),
            }),
            timestamps,
            None,
        )?);
    }
    // The rolling 24 h window. `volume24` counts contracts and `amount24` is quote
    // turnover. MEXC states no rolling 24 h change: `riseFallRate` covers the
    // UTC+8 day, so the change stays unstated.
    let last_price = optional_decimal(&data, "lastPrice")?;
    let high_24h = optional_decimal(&data, "high24Price")?;
    let low_24h = optional_decimal(&data, "lower24Price")?;
    let volume_24h = optional_decimal(&data, "volume24")?
        .map(|contracts| base_quantity(contract, &contracts, "volume24"))
        .transpose()?;
    let quote_volume_24h = optional_decimal(&data, "amount24")?;
    if last_price.is_some()
        || high_24h.is_some()
        || low_24h.is_some()
        || volume_24h.is_some()
        || quote_volume_24h.is_some()
    {
        events.push(build_source_event(
            frame,
            symbol.clone(),
            v1::EventFamily::TickerStats,
            empty_parameters(),
            source_kind,
            source_channel,
            v1::normalized_event_payload::Payload::TickerStats(v1::TickerStatsPayload {
                last_price,
                price_change_percentage: None,
                high_24h,
                low_24h,
                volume_24h,
                quote_volume_24h,
            }),
            timestamps,
            None,
        )?);
    }
    if let Some(hold_volume) = optional_decimal(&data, "holdVol")? {
        let open_interest = base_quantity(contract, &hold_volume, "holdVol")?;
        events.push(build_source_event(
            frame,
            symbol,
            v1::EventFamily::OpenInterest,
            empty_parameters(),
            source_kind,
            source_channel,
            v1::normalized_event_payload::Payload::OpenInterest(v1::OpenInterestPayload {
                open_interest_usd: None,
                open_interest: Some(open_interest),
                open_interest_quote: None,
            }),
            timestamps,
            None,
        )?);
    }
    Ok(events)
}

fn decode_futures_depth(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    symbol: String,
    contract: &catalog::FuturesContract,
    envelope_ms: i64,
    snapshot: bool,
    products: &[u32],
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let data = raw_fields_field(root, "data")?;
    let bids = base_ladder(contract, ladder(&data, "bids")?, "bids")?;
    let asks = base_ladder(contract, ladder(&data, "asks")?, "asks")?;
    let version = raw_optional_u64(&data, "version")?;
    let sequence = if snapshot {
        version
            .map(|version| source_sequence(version, version, None))
            .transpose()?
    } else {
        match (
            raw_optional_u64(&data, "begin")?,
            raw_optional_u64(&data, "end")?,
        ) {
            (Some(first), Some(last)) => Some(source_sequence(first, last, None)?),
            (None, None) => version
                .map(|version| source_sequence(version, version, None))
                .transpose()?,
            _ => return Err(VenueDecodeError::InvalidSourceSequence),
        }
    };
    let timestamps = [source_timestamp(
        envelope_ms,
        v1::TimestampKind::SourceEvent,
    )];
    let (family, payload) = if snapshot {
        (
            v1::EventFamily::DepthSnapshot,
            v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
                bid_levels: bids,
                ask_levels: asks,
            }),
        )
    } else {
        (
            v1::EventFamily::DepthDelta,
            v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                bid_levels: bids,
                ask_levels: asks,
            }),
        )
    };
    depth_events(
        frame,
        symbol,
        family,
        products,
        payload,
        &timestamps,
        sequence,
    )
}

/// One depth event per active product. Every product shares the levels, so
/// each one before the last takes a copy and the last takes the original.
fn depth_events(
    frame: &RawVenueFrame<'_>,
    symbol: String,
    family: v1::EventFamily,
    products: &[u32],
    payload: v1::normalized_event_payload::Payload,
    timestamps: &[v1::Timestamp],
    sequence: Option<crate::venue::SourceSequence>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let Some((last, earlier)) = products.split_last() else {
        return Ok(Vec::new());
    };
    let event = |levels: u32, symbol: String, payload| {
        build_ws_event(
            frame,
            symbol,
            family,
            depth_parameters(levels),
            None,
            payload,
            timestamps,
            sequence,
        )
    };
    let mut events = Vec::with_capacity(products.len());
    for levels in earlier {
        events.push(event(*levels, symbol.clone(), payload.clone())?);
    }
    events.push(event(*last, symbol, payload)?);
    Ok(events)
}

fn decode_futures_funding(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    symbol: String,
    envelope_ms: i64,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let data = raw_fields_field(root, "data")?;
    if raw_text(&data, "symbol").is_some_and(|data_symbol| {
        normalize_futures_symbol(&data_symbol).ok().as_deref() != Some(symbol.as_str())
    }) {
        return Err(VenueDecodeError::MalformedFrame(
            "MEXC funding symbol disagrees with envelope",
        ));
    }
    let funding_time = raw_optional_i64(&data, "nextSettleTime")?
        .map(|epoch_ms| source_timestamp(epoch_ms, v1::TimestampKind::SourceTransaction));
    build_ws_event(
        frame,
        symbol,
        v1::EventFamily::FundingRate,
        empty_parameters(),
        None,
        v1::normalized_event_payload::Payload::FundingRate(v1::FundingRatePayload {
            rate: Some(decimal(&data, "rate")?),
            predicted_rate: None,
            funding_time,
        }),
        &[source_timestamp(
            envelope_ms,
            v1::TimestampKind::SourceEvent,
        )],
        None,
    )
}

fn decode_futures_kline(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    symbol: String,
    contract: &catalog::FuturesContract,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let data = raw_fields_field(root, "data")?;
    let interval = canonical_interval(&raw_string(&data, "interval")?)?;
    let window_start_ms = epoch_seconds_as_ms(raw_integer(&data, "t")?).ok_or(
        VenueDecodeError::MalformedFrame("MEXC futures kline t is not epoch seconds"),
    )?;
    // Month1 calendar-month duration depends on the specific month;
    // all other intervals use fixed window durations.
    let window_duration_ms = if interval == "1M" {
        month_duration_ms(window_start_ms)
    } else {
        interval_window_ms(interval).ok_or(VenueDecodeError::MalformedFrame(
            "unsupported MEXC kline interval",
        ))?
    };
    // MEXC states no close time.
    let window_close_ms = window_start_ms
        .checked_add(window_duration_ms)
        .and_then(|next_open_ms| next_open_ms.checked_sub(1))
        .ok_or(VenueDecodeError::MalformedFrame(
            "MEXC kline close timestamp overflow",
        ))?;
    build_ws_event(
        frame,
        symbol,
        v1::EventFamily::Kline,
        interval_parameters(interval),
        None,
        v1::normalized_event_payload::Payload::Kline(v1::KlinePayload {
            interval: interval.to_owned(),
            open: Some(decimal(&data, "o")?),
            high: Some(decimal(&data, "h")?),
            low: Some(decimal(&data, "l")?),
            close: Some(decimal(&data, "c")?),
            volume: Some(base_quantity(contract, &decimal(&data, "q")?, "q")?),
            quote_volume: optional_decimal(&data, "a")?,
            trade_count: None,
            // This wire has no final marker. EXI confirms the close through history.
            is_final: Some(false),
            open_time: Some(source_timestamp(
                window_start_ms,
                v1::TimestampKind::SourceEvent,
            )),
            close_time: Some(source_timestamp(
                window_close_ms,
                v1::TimestampKind::Derived,
            )),
        }),
        &[source_timestamp(
            window_start_ms,
            v1::TimestampKind::SourceEvent,
        )],
        None,
    )
}

fn normalize_futures_symbol(symbol: &str) -> Result<String, VenueDecodeError> {
    let base = symbol.strip_suffix("_USDT").filter(|base| !base.is_empty());
    match base {
        Some(base) => Ok(format!("{base}USDT")),
        None if symbol.ends_with("USDT") && !symbol.contains('_') => Ok(symbol.to_owned()),
        None => Err(VenueDecodeError::MalformedFrame(
            "invalid MEXC futures symbol",
        )),
    }
}

fn futures_depth_sequence(payload: &[u8]) -> Option<MexcDepthSequence> {
    let root: Value = serde_json::from_slice(payload).ok()?;
    let root = root.as_object()?;
    let is_reset = match root.get("channel")?.as_str()? {
        "push.depth" => false,
        "push.depth.full" => true,
        _ => return None,
    };
    let symbol = normalize_futures_symbol(root.get("symbol")?.as_str()?).ok()?;
    let version = root.get("data")?.get("version")?.as_u64()?;
    Some(MexcDepthSequence {
        symbol,
        continuity: MexcDepthContinuity::NonGapping { version },
        is_reset,
    })
}

fn canonical_interval(raw: &str) -> Result<&'static str, VenueDecodeError> {
    exi_contract::canonical_mexc_kline_interval(raw).ok_or(VenueDecodeError::MalformedFrame(
        "unsupported MEXC kline interval",
    ))
}

fn interval_window_ms(interval: &str) -> Option<i64> {
    canonical_chart_kline_interval(interval)
        .and_then(|metadata| metadata.boundary.fixed_duration_ms())
        .or_else(|| (interval == "1w").then_some(604_800_000))
}

/// 1973-03-03 in milliseconds, the year 5138 in seconds: a MEXC time below it
/// is not in milliseconds and one at or above it is not in seconds.
const MILLISECOND_EPOCH_FLOOR: i64 = 100_000_000_000;

/// A MEXC time the docs state in seconds, as epoch milliseconds, or `None`
/// for a value in another unit or an unset zero.
fn epoch_seconds_as_ms(epoch_seconds: i64) -> Option<i64> {
    (1..MILLISECOND_EPOCH_FLOOR)
        .contains(&epoch_seconds)
        .then(|| epoch_seconds * 1_000)
}

/// A MEXC time the docs state in milliseconds, or `None` for a value in
/// another unit or an unset zero.
fn epoch_ms(epoch_ms: i64) -> Option<i64> {
    (epoch_ms >= MILLISECOND_EPOCH_FLOOR).then_some(epoch_ms)
}

/// Returns the exact duration in milliseconds of the calendar month that
/// contains `window_start_ms`.
///
/// MEXC Month1 kline intervals span calendar months (28–31 days), not a
/// fixed 30-day window.  This function extracts the UTC year and month from
/// the epoch-millisecond timestamp using a pure-arithmetic civil-date
/// algorithm (Howard Hinnant, public domain) — no external crate dependency.
///
/// The result is `days_in_month * 86_400_000`.
fn month_duration_ms(window_start_ms: i64) -> i64 {
    let days_since_epoch = window_start_ms.div_euclid(86_400_000);

    // ----- civil-from-days (Hinnant) ------------------------------------
    // Shift epoch from 1970-01-01 to 0000-03-01 so that leap day is the
    // last day of the (shifted) year, making the arithmetic uniform.
    let z = days_since_epoch + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097; // day of era  [0, 146_096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400; // (shifted) year
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // day of shifted year
    let mp = (5 * doy + 2) / 153; // month [0, 11]  (Mar = 0)
    let m = mp + if mp < 10 { 3 } else { -9 }; // month [1, 12]  (Jan = 1)
    let year = y + i64::from(m <= 2); // true calendar year
                                      // --------------------------------------------------------------------

    let days = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
            if leap {
                29
            } else {
                28
            }
        }
        // `m` is always in 1..=12 for valid calendar dates; a fallback
        // of 30 days guards against arithmetic edge cases.
        _ => 30,
    };

    days * 86_400_000
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::RawMembers;

    fn trade_ids(text: &str) -> Result<Vec<Option<String>>, VenueDecodeError> {
        let root: RawFields<'_> = serde_json::from_str(text).expect("test frame parses");
        futures_trade_records(&root).map(|records| {
            records
                .iter()
                .map(|record| record.member("i").map(|token| token.get().to_owned()))
                .collect()
        })
    }

    /// A futures deal frame's `data` reads as one record or an array of
    /// records. A missing member, an array holding a row that is not an
    /// object, and any other type keep their own refusals.
    #[test]
    fn futures_trade_records_read_an_object_or_an_array_and_keep_the_refusals() {
        let id = |text: &str| Some(text.to_owned());
        assert_eq!(trade_ids(r#"{"data":{"i":"1"}}"#), Ok(vec![id(r#""1""#)]));
        assert_eq!(
            trade_ids(r#"{"data":[{"i":"1"},{"i":2}]}"#),
            Ok(vec![id(r#""1""#), id("2")])
        );
        assert_eq!(trade_ids(r#"{"data":[]}"#), Ok(Vec::new()));
        let mismatch = |expected: &'static str| {
            Err(VenueDecodeError::TypeMismatch {
                field: "data",
                expected,
            })
        };
        assert_eq!(
            trade_ids(r#"{"data":[{"i":"1"},3]}"#),
            mismatch("array of objects")
        );
        for other in ["\"x\"", "3", "null", "true", r#"{"\ud800":1}"#] {
            assert_eq!(
                trade_ids(&format!(r#"{{"data":{other}}}"#)),
                mismatch("object or array of objects"),
                "{other}"
            );
        }
        assert_eq!(trade_ids("{}"), Err(VenueDecodeError::MissingField("data")));
    }

    /// A depth frame published at several subscribed depths gives one event
    /// per depth, in product order, each labelled with its own depth and
    /// carrying the frame's symbol and levels.
    #[test]
    fn depth_events_label_each_product_with_its_own_depth() {
        let receive = source_timestamp(1_700_000_000_000, v1::TimestampKind::Receive);
        let frame =
            RawVenueFrame::new(v1::ExiVenue::Mexc, v1::MarketType::Spot, 1, &receive, b"{}")
                .expect("test frame is valid");
        let decimal = |text: &[u8]| crate::venue::parse_venue_decimal(text).expect("test decimal");
        let payload =
            v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
                bid_levels: vec![v1::DepthLevel {
                    price: Some(decimal(br#""1.5""#)),
                    quantity: Some(decimal(br#""2""#)),
                    source_sequence: None,
                }],
                ask_levels: Vec::new(),
            });
        let timestamps = [source_timestamp(
            1_700_000_000_000,
            v1::TimestampKind::SourceEvent,
        )];
        let labels = |products: &[u32]| {
            depth_events(
                &frame,
                "BTCUSDT".to_owned(),
                v1::EventFamily::DepthSnapshot,
                products,
                payload.clone(),
                &timestamps,
                None,
            )
            .expect("the depth events build")
            .iter()
            .map(|event| {
                let event = event.contract();
                let key = event.feed_key.as_ref().expect("an event has a feed key");
                (
                    key.parameters
                        .as_ref()
                        .and_then(|parameters| parameters.depth_levels),
                    key.instrument
                        .as_ref()
                        .map(|instrument| instrument.venue_symbol.clone()),
                    event
                        .payload
                        .as_ref()
                        .and_then(|payload| payload.payload.clone()),
                )
            })
            .collect::<Vec<_>>()
        };
        let expected = |depth: u32| {
            (
                Some(depth),
                Some("BTCUSDT".to_owned()),
                Some(payload.clone()),
            )
        };
        assert_eq!(labels(&[5, 20]), vec![expected(5), expected(20)]);
        assert_eq!(
            labels(&[20, 5, 10]),
            vec![expected(20), expected(5), expected(10)]
        );
        assert_eq!(labels(&[5]), vec![expected(5)]);
        assert_eq!(labels(&[]), Vec::new());
    }
}
