use exi_contract::{v1, MEXC_ORDERBOOK_DEPTH_LEVELS};
use prost::Message;

use crate::venue::{
    build_ws_event, decimal_text, empty_parameters, interval_parameters, source_sequence,
    source_timestamp, ActiveDeltaDepths, RawVenueFrame, VenueDecodeError,
};
use crate::UnsequencedMarketEvent;

use super::{canonical_interval, epoch_seconds_as_ms, MexcDepthContinuity, MexcDepthSequence};

#[allow(clippy::enum_variant_names, clippy::large_enum_variant)]
pub(super) mod wire {
    include!(concat!(env!("OUT_DIR"), "/mexc.rs"));
}

pub(super) fn decode(
    frame: RawVenueFrame<'_>,
    delta_depths: &ActiveDeltaDepths,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let wrapper = wire::PushDataV3ApiWrapper::decode(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid MEXC spot protobuf"))?;
    let symbol = wrapper
        .symbol
        .filter(|symbol| !symbol.is_empty())
        .ok_or(VenueDecodeError::MissingField("symbol"))?;
    let send_ms = match wrapper.body.as_ref() {
        Some(wire::push_data_v3_api_wrapper::Body::PublicSpotKline(_)) => {
            wrapper.send_time.or(wrapper.create_time)
        }
        _ => wrapper.send_time,
    }
    .ok_or(VenueDecodeError::MissingField("sendTime"))?;
    match wrapper.body {
        Some(wire::push_data_v3_api_wrapper::Body::PublicDeals(body)) => {
            decode_trades(&frame, symbol, body.deals, false)
        }
        Some(wire::push_data_v3_api_wrapper::Body::PublicAggreDeals(body)) => {
            decode_trades(&frame, symbol, body.deals, true)
        }
        Some(wire::push_data_v3_api_wrapper::Body::PublicBookTicker(body)) => decode_bbo(
            &frame,
            symbol,
            send_ms,
            body.bid_price,
            body.bid_quantity,
            body.ask_price,
            body.ask_quantity,
        )
        .map(|event| vec![event]),
        Some(wire::push_data_v3_api_wrapper::Body::PublicAggreBookTicker(body)) => decode_bbo(
            &frame,
            symbol,
            send_ms,
            body.bid_price,
            body.bid_quantity,
            body.ask_price,
            body.ask_quantity,
        )
        .map(|event| vec![event]),
        Some(wire::push_data_v3_api_wrapper::Body::PublicIncreaseDepths(body)) => {
            let products = delta_depths.levels(v1::MarketType::Spot, &symbol);
            decode_depth(
                &frame,
                symbol,
                send_ms,
                v1::EventFamily::DepthDelta,
                &products,
                body.bids,
                body.asks,
                sequence_from_single(&body.version)?,
            )
        }
        Some(wire::push_data_v3_api_wrapper::Body::PublicLimitDepths(body)) => decode_depth(
            &frame,
            symbol,
            send_ms,
            v1::EventFamily::DepthSnapshot,
            &[MEXC_ORDERBOOK_DEPTH_LEVELS],
            body.bids,
            body.asks,
            sequence_from_single(&body.version)?,
        ),
        Some(wire::push_data_v3_api_wrapper::Body::PublicAggreDepths(body)) => {
            let products = delta_depths.levels(v1::MarketType::Spot, &symbol);
            decode_depth(
                &frame,
                symbol,
                send_ms,
                v1::EventFamily::DepthDelta,
                &products,
                body.bids,
                body.asks,
                sequence_from_range(&body.from_version, &body.to_version)?,
            )
        }
        Some(wire::push_data_v3_api_wrapper::Body::PublicSpotKline(body)) => {
            decode_kline(&frame, symbol, send_ms, body).map(|event| vec![event])
        }
        Some(wire::push_data_v3_api_wrapper::Body::PublicMiniTicker(body)) => {
            decode_mini_ticker(&frame, symbol, send_ms, body).map(|event| vec![event])
        }
        Some(
            wire::push_data_v3_api_wrapper::Body::PrivateOrders(_)
            | wire::push_data_v3_api_wrapper::Body::PrivateDeals(_)
            | wire::push_data_v3_api_wrapper::Body::PrivateAccount(_),
        )
        | None => Err(VenueDecodeError::UnsupportedChannel),
    }
}

pub(super) fn depth_sequence(payload: &[u8]) -> Option<MexcDepthSequence> {
    let wrapper = wire::PushDataV3ApiWrapper::decode(payload).ok()?;
    let symbol = wrapper.symbol.filter(|symbol| !symbol.is_empty())?;
    let (first, last, is_reset) = match wrapper.body? {
        wire::push_data_v3_api_wrapper::Body::PublicIncreaseDepths(body) => {
            let version = parse_version(&body.version).ok().flatten()?;
            (version, version, false)
        }
        wire::push_data_v3_api_wrapper::Body::PublicLimitDepths(body) => {
            let version = parse_version(&body.version).ok().flatten()?;
            (version, version, true)
        }
        wire::push_data_v3_api_wrapper::Body::PublicAggreDepths(body) => (
            parse_version(&body.from_version).ok().flatten()?,
            parse_version(&body.to_version).ok().flatten()?,
            false,
        ),
        _ => return None,
    };
    Some(MexcDepthSequence {
        symbol,
        continuity: MexcDepthContinuity::Linked {
            previous: first.saturating_sub(1),
            last,
        },
        is_reset,
    })
}

trait SpotTrade {
    fn price(&self) -> &str;
    fn quantity(&self) -> &str;
    fn trade_type(&self) -> i32;
    fn time(&self) -> i64;
    fn trade_id(&self) -> Option<String>;
}

impl SpotTrade for wire::PublicDealsV3ApiItem {
    fn price(&self) -> &str {
        &self.price
    }

    fn quantity(&self) -> &str {
        &self.quantity
    }

    fn trade_type(&self) -> i32 {
        self.trade_type
    }

    fn time(&self) -> i64 {
        self.time
    }

    fn trade_id(&self) -> Option<String> {
        None
    }
}

impl SpotTrade for wire::PublicAggreDealsV3ApiItem {
    fn price(&self) -> &str {
        &self.price
    }

    fn quantity(&self) -> &str {
        &self.quantity
    }

    fn trade_type(&self) -> i32 {
        self.trade_type
    }

    fn time(&self) -> i64 {
        self.time
    }

    fn trade_id(&self) -> Option<String> {
        (!self.trade_id.is_empty()).then(|| self.trade_id.clone())
    }
}

fn decode_trades<T: SpotTrade>(
    frame: &RawVenueFrame<'_>,
    symbol: String,
    trades: Vec<T>,
    aggregated: bool,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    trades
        .into_iter()
        .map(|trade| {
            let side = match trade.trade_type() {
                1 => v1::MarketSide::Buy,
                2 => v1::MarketSide::Sell,
                _ => return Err(VenueDecodeError::MalformedFrame("invalid MEXC trade side")),
            };
            // Protobuf leaves an unstated trade time at zero.
            let source_timestamps = (trade.time() != 0)
                .then(|| source_timestamp(trade.time(), v1::TimestampKind::SourceTransaction));
            build_ws_event(
                frame,
                symbol.clone(),
                v1::EventFamily::Trade,
                empty_parameters(),
                Some(v1::SourceChannel::MexcSpotDeals),
                v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
                    price: Some(decimal_text(trade.price(), "price")?),
                    quantity: Some(decimal_text(trade.quantity(), "quantity")?),
                    side: side as i32,
                    trade_id: aggregated.then(|| trade.trade_id()).flatten(),
                }),
                source_timestamps.as_slice(),
                None,
            )
        })
        .collect()
}

fn decode_bbo(
    frame: &RawVenueFrame<'_>,
    symbol: String,
    send_ms: i64,
    bid_price: String,
    bid_quantity: String,
    ask_price: String,
    ask_quantity: String,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    build_ws_event(
        frame,
        symbol,
        v1::EventFamily::Bbo,
        empty_parameters(),
        Some(v1::SourceChannel::MexcSpotBookTicker),
        v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
            bid_price: Some(decimal_text(&bid_price, "bidPrice")?),
            bid_quantity: Some(decimal_text(&bid_quantity, "bidQuantity")?),
            ask_price: Some(decimal_text(&ask_price, "askPrice")?),
            ask_quantity: Some(decimal_text(&ask_quantity, "askQuantity")?),
        }),
        &[source_timestamp(send_ms, v1::TimestampKind::SourceEvent)],
        None,
    )
}

/// The 24 h mini ticker. `zonedRate` is MEXC's fraction over the subscribed
/// 24H zone (`-0.0001` is −0.01 %); `rate` covers the UTC+8 day and is not used.
/// `quantity` is base volume and `volume` quote turnover.
fn decode_mini_ticker(
    frame: &RawVenueFrame<'_>,
    symbol: String,
    send_ms: i64,
    body: wire::PublicMiniTickerV3Api,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    build_ws_event(
        frame,
        symbol,
        v1::EventFamily::TickerStats,
        empty_parameters(),
        None,
        v1::normalized_event_payload::Payload::TickerStats(v1::TickerStatsPayload {
            last_price: Some(decimal_text(&body.price, "price")?),
            price_change_percentage: Some(decimal_text(&body.zoned_rate, "zonedRate")?),
            high_24h: Some(decimal_text(&body.high, "high")?),
            low_24h: Some(decimal_text(&body.low, "low")?),
            volume_24h: Some(decimal_text(&body.quantity, "quantity")?),
            quote_volume_24h: Some(decimal_text(&body.volume, "volume")?),
        }),
        &[source_timestamp(send_ms, v1::TimestampKind::SourceEvent)],
        None,
    )
}

trait SpotDepthLevel {
    fn price(&self) -> &str;
    fn quantity(&self) -> &str;
}

impl SpotDepthLevel for wire::PublicIncreaseDepthV3ApiItem {
    fn price(&self) -> &str {
        &self.price
    }

    fn quantity(&self) -> &str {
        &self.quantity
    }
}

impl SpotDepthLevel for wire::PublicLimitDepthV3ApiItem {
    fn price(&self) -> &str {
        &self.price
    }

    fn quantity(&self) -> &str {
        &self.quantity
    }
}

impl SpotDepthLevel for wire::PublicAggreDepthV3ApiItem {
    fn price(&self) -> &str {
        &self.price
    }

    fn quantity(&self) -> &str {
        &self.quantity
    }
}

/// One event per depth product the frame serves: a limit snapshot is the
/// 20-level product, and the one delta stream serves every active product.
#[allow(clippy::too_many_arguments)]
fn decode_depth<T: SpotDepthLevel>(
    frame: &RawVenueFrame<'_>,
    symbol: String,
    source_ms: i64,
    family: v1::EventFamily,
    products: &[u32],
    bids: Vec<T>,
    asks: Vec<T>,
    sequence: Option<crate::venue::SourceSequence>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let bids = depth_levels(&bids)?;
    let asks = depth_levels(&asks)?;
    let payload = match family {
        v1::EventFamily::DepthDelta => {
            v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                bid_levels: bids,
                ask_levels: asks,
            })
        }
        v1::EventFamily::DepthSnapshot => {
            v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
                bid_levels: bids,
                ask_levels: asks,
            })
        }
        _ => {
            return Err(VenueDecodeError::MalformedFrame(
                "invalid MEXC spot depth family",
            ))
        }
    };
    super::depth_events(
        frame,
        symbol,
        family,
        products,
        payload,
        &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
        sequence,
    )
}

fn depth_levels<T: SpotDepthLevel>(levels: &[T]) -> Result<Vec<v1::DepthLevel>, VenueDecodeError> {
    levels
        .iter()
        .map(|level| {
            Ok(v1::DepthLevel {
                price: Some(decimal_text(level.price(), "depth.price")?),
                quantity: Some(decimal_text(level.quantity(), "depth.quantity")?),
                source_sequence: None,
            })
        })
        .collect()
}

fn decode_kline(
    frame: &RawVenueFrame<'_>,
    symbol: String,
    _send_ms: i64,
    body: wire::PublicSpotKlineV3Api,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let interval = canonical_interval(&body.interval)?;
    let window_start_ms = epoch_seconds_as_ms(body.window_start).ok_or(
        VenueDecodeError::MalformedFrame("MEXC kline windowStart is not epoch seconds"),
    )?;
    // MEXC's window end is the instant the next candle opens.
    let close_ms = epoch_seconds_as_ms(body.window_end)
        .ok_or(VenueDecodeError::MalformedFrame(
            "MEXC kline windowEnd is not epoch seconds",
        ))?
        .checked_sub(1)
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
            open: Some(decimal_text(&body.opening_price, "openingPrice")?),
            high: Some(decimal_text(&body.highest_price, "highestPrice")?),
            low: Some(decimal_text(&body.lowest_price, "lowestPrice")?),
            close: Some(decimal_text(&body.closing_price, "closingPrice")?),
            volume: Some(decimal_text(&body.volume, "volume")?),
            quote_volume: Some(decimal_text(&body.amount, "amount")?),
            trade_count: None,
            // This wire has no final marker. EXI confirms the close through history.
            is_final: Some(false),
            open_time: Some(source_timestamp(
                window_start_ms,
                v1::TimestampKind::SourceEvent,
            )),
            close_time: Some(source_timestamp(close_ms, v1::TimestampKind::Derived)),
        }),
        &[source_timestamp(
            window_start_ms,
            v1::TimestampKind::SourceEvent,
        )],
        None,
    )
}

fn sequence_from_single(
    version: &str,
) -> Result<Option<crate::venue::SourceSequence>, VenueDecodeError> {
    let Some(version) = parse_version(version)? else {
        return Ok(None);
    };
    source_sequence(version, version, None).map(Some)
}

fn sequence_from_range(
    first: &str,
    last: &str,
) -> Result<Option<crate::venue::SourceSequence>, VenueDecodeError> {
    let (Some(first), Some(last)) = (parse_version(first)?, parse_version(last)?) else {
        return Ok(None);
    };
    source_sequence(first, last, first.checked_sub(1)).map(Some)
}

fn parse_version(version: &str) -> Result<Option<u64>, VenueDecodeError> {
    if version.is_empty() || version == "0" {
        return Ok(None);
    }
    version
        .parse::<u64>()
        .map(Some)
        .map_err(|_| VenueDecodeError::InvalidSourceSequence)
}
