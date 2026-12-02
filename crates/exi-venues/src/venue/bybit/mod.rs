mod public_adapter;
mod public_history;
mod public_supplement;
pub use public_adapter::{Adapter, VENUE};
mod administration;
mod authenticated;
mod catalog;
pub mod declaration;
pub mod dispatch;
pub mod historical;
pub mod private_worker;
pub use private_worker::BybitPrivateConnector;
mod account_history;
mod execution;
mod order_commands;
mod private_session;
mod private_stream;
mod response;
mod risk_limit;
mod session;
mod ws;

pub use authenticated::{
    BybitApiErrorContext, BybitApiFailure, BybitFailureKind, BybitRateLimitObservation,
    BybitRawResponse, BybitRequestBuilder, BybitRequestError, BybitRestClient,
    BybitRestClientError, BybitScheduledRestClient, BybitScheduledRestError, BybitSigner,
    BybitTimeOffset,
};
pub use catalog::{decode_catalog, BybitCatalogError};
pub use catalog::{decode_catalog_pages, next_catalog_cursor};
pub use execution::{
    BybitEndpoint, BybitExecutionCodec, BybitExecutionCodecError, BybitHttpMethod,
    BybitParameterValue, BybitRestCall,
};
pub use private_session::{
    BybitPrivateControlFrame, BybitPrivateLifecycleCodec, BybitPrivateSessionError,
    BYBIT_PRIVATE_KEEPALIVE_INTERVAL, BYBIT_PRIVATE_TOPICS,
};
pub use private_stream::{BybitPrivateFrameDecoder, BybitPrivateStreamDecodeError};
pub use response::{
    BybitBorrowInterestPage, BybitExecutionConstraintSnapshot, BybitExecutionResponseDecoder,
    BybitFillPage, BybitFundingIncomePage, BybitLoanMutationResponse, BybitOrderHistoryPage,
    BybitOrderPage, BybitPositionPage, BybitResponseDecodeError,
};
pub use session::{run_session, BybitSessionCommand, BybitSessionConfig, BybitSessionError};
pub use ws::{
    classify_control_frame, kline_interval_token, topic_for_admission, BybitControlFrame,
    BybitWsError, BybitWsRoute, BybitWsTopic, BYBIT_FUTURES_DISCOVERY_URL, BYBIT_FUTURES_WS_URL,
    BYBIT_SPOT_DISCOVERY_URL, BYBIT_SPOT_WS_URL, MAX_ARGS_PER_SUBSCRIBE,
};

use exi_contract::v1;
use serde_json::Value;
use std::collections::BTreeMap;

use crate::venue::{
    build_source_event, build_ws_event, decimal, depth_parameters, empty_parameters,
    interval_parameters, ladder, optional_decimal, raw_fields_field, raw_fields_rows, raw_integer,
    raw_optional_bool, raw_optional_i64, raw_optional_string, raw_optional_u64, raw_string,
    raw_text, source_sequence, source_timestamp, FrameSubject, RawFields, RawVenueFrame,
    VenueDecodeError, VenueFrameDecoder,
};
use crate::UnsequencedMarketEvent;

#[derive(Debug, Default)]
pub struct BybitFrameDecoder {
    bbo: BTreeMap<(i32, String), BboState>,
    epoch: u64,
}

#[derive(Debug, Default)]
struct BboState {
    bid_price: Option<v1::ExactDecimal>,
    bid_quantity: Option<v1::ExactDecimal>,
    ask_price: Option<v1::ExactDecimal>,
    ask_quantity: Option<v1::ExactDecimal>,
}

impl VenueFrameDecoder for BybitFrameDecoder {
    fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        if frame.venue() != v1::ExiVenue::Bybit {
            return Err(VenueDecodeError::MalformedFrame(
                "Bybit decoder received another venue",
            ));
        }
        if frame.connection_epoch() != self.epoch {
            self.bbo.clear();
            self.epoch = frame.connection_epoch();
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
                return Err(VenueDecodeError::MalformedFrame("invalid Bybit JSON"));
            }
        };
        if root.contains_key("op") || root.contains_key("success") {
            return Ok(Vec::new());
        }
        let topic = raw_string(&root, "topic")?;
        let envelope_ms = raw_integer(&root, "ts")?;

        if let Some(symbol) = topic.strip_prefix("publicTrade.") {
            return decode_trades(&frame, &root, symbol);
        }
        if topic.starts_with("orderbook.") {
            return decode_orderbook(&frame, &root, &topic, envelope_ms).map(|event| vec![event]);
        }
        if let Some(symbol) = topic.strip_prefix("tickers.") {
            return self.decode_ticker(
                &frame,
                &root,
                symbol,
                envelope_ms,
                (
                    v1::SourceKind::Websocket,
                    Some(v1::SourceChannel::BybitTickers),
                ),
            );
        }
        if topic.starts_with("kline.") {
            return decode_klines(&frame, &root, &topic);
        }
        if let Some(symbol) = topic.strip_prefix("allLiquidation.") {
            return decode_liquidations(&frame, &root, symbol);
        }
        Err(VenueDecodeError::UnsupportedChannel)
    }

    fn frame_subjects(&self, frame: RawVenueFrame<'_>) -> Vec<FrameSubject> {
        let Ok(root) = serde_json::from_slice::<Value>(frame.payload()) else {
            return Vec::new();
        };
        let Some(topic) = root.get("topic").and_then(Value::as_str) else {
            return Vec::new();
        };
        let Some((channel, symbol)) = topic.split_once('.') else {
            return Vec::new();
        };
        let symbol = symbol.rsplit('.').next().unwrap_or(symbol);
        let families: &[v1::EventFamily] = match channel {
            "publicTrade" => &[v1::EventFamily::Trade],
            "orderbook" => &[v1::EventFamily::DepthDelta, v1::EventFamily::DepthSnapshot],
            "tickers" => &[
                v1::EventFamily::Bbo,
                v1::EventFamily::MarkPrice,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::FundingRate,
                v1::EventFamily::OpenInterest,
                v1::EventFamily::TickerStats,
            ],
            "kline" => &[v1::EventFamily::Kline],
            "allLiquidation" => &[v1::EventFamily::Liquidation],
            _ => &[],
        };
        families
            .iter()
            .map(|family| FrameSubject {
                venue_symbol: symbol.to_owned(),
                family: *family,
            })
            .collect()
    }
}

fn decode_trades(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    topic_symbol: &str,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    raw_fields_rows(root, "data")?
        .iter()
        .map(|trade| {
            if raw_text(trade, "s").is_some_and(|symbol| symbol != topic_symbol) {
                return Err(VenueDecodeError::MalformedFrame(
                    "Bybit trade symbol disagrees with topic",
                ));
            }
            let source_timestamps = raw_optional_i64(trade, "T")?
                .map(|source_ms| source_timestamp(source_ms, v1::TimestampKind::SourceTransaction));
            let side = match raw_string(trade, "S")?.as_str() {
                "Buy" => v1::MarketSide::Buy,
                "Sell" => v1::MarketSide::Sell,
                _ => return Err(VenueDecodeError::MalformedFrame("invalid Bybit trade side")),
            };
            let trade_id = raw_optional_string(trade, "i")?;
            let sequence = raw_optional_u64(trade, "seq")?
                .map(|value| source_sequence(value, value, None))
                .transpose()?;
            build_ws_event(
                frame,
                topic_symbol.to_owned(),
                v1::EventFamily::Trade,
                empty_parameters(),
                Some(v1::SourceChannel::BybitPublicTrade),
                v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
                    price: Some(decimal(trade, "p")?),
                    quantity: Some(decimal(trade, "v")?),
                    side: side as i32,
                    trade_id,
                }),
                source_timestamps.as_slice(),
                sequence,
            )
        })
        .collect()
}

/// `allLiquidation.<symbol>`: every liquidation, pushed every 500 ms. `S` is
/// the liquidated position's side (`Buy` is a long), so the liquidation order
/// takes the other side; `p` is the bankruptcy price and `v` the executed size
/// in base units (https://bybit-exchange.github.io/docs/v5/websocket/public/all-liquidation).
fn decode_liquidations(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    topic_symbol: &str,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    raw_fields_rows(root, "data")?
        .iter()
        .map(|row| {
            if raw_string(row, "s")? != topic_symbol {
                return Err(VenueDecodeError::MalformedFrame(
                    "Bybit liquidation symbol disagrees with topic",
                ));
            }
            let side = match raw_string(row, "S")?.as_str() {
                "Buy" => v1::MarketSide::Sell,
                "Sell" => v1::MarketSide::Buy,
                _ => {
                    return Err(VenueDecodeError::MalformedFrame(
                        "invalid Bybit liquidation side",
                    ))
                }
            };
            let source_ms = raw_integer(row, "T")?;
            build_ws_event(
                frame,
                topic_symbol.to_owned(),
                v1::EventFamily::Liquidation,
                empty_parameters(),
                None,
                v1::normalized_event_payload::Payload::Liquidation(v1::LiquidationPayload {
                    side: side as i32,
                    price: Some(decimal(row, "p")?),
                    quantity: Some(decimal(row, "v")?),
                }),
                &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                None,
            )
        })
        .collect()
}

fn decode_orderbook(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    topic: &str,
    envelope_ms: i64,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let (levels, symbol) = orderbook_identity(topic)?;
    let data = raw_fields_field(root, "data")?;
    if raw_string(&data, "s")? != symbol {
        return Err(VenueDecodeError::MalformedFrame(
            "Bybit orderbook symbol disagrees with topic",
        ));
    }
    // Bybit states the book's time on the message, not inside `data`.
    let source_ms = envelope_ms;
    let source_sequence = raw_optional_u64(&data, "u")?
        .map(|value| source_sequence(value, value, None))
        .transpose()?;
    let timestamps = timestamps_with_cts(root, source_ms)?;
    let bids = ladder(&data, "b")?;
    let asks = ladder(&data, "a")?;

    if levels == 1 {
        let bid = bids
            .first()
            .ok_or(VenueDecodeError::MissingField("data.b[0]"))?;
        let ask = asks
            .first()
            .ok_or(VenueDecodeError::MissingField("data.a[0]"))?;
        return build_ws_event(
            frame,
            symbol,
            v1::EventFamily::Bbo,
            empty_parameters(),
            Some(v1::SourceChannel::BybitOrderbook),
            v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
                bid_price: bid.price.clone(),
                bid_quantity: bid.quantity.clone(),
                ask_price: ask.price.clone(),
                ask_quantity: ask.quantity.clone(),
            }),
            &timestamps,
            source_sequence,
        );
    }

    match raw_string(root, "type")?.as_str() {
        "snapshot" => build_ws_event(
            frame,
            symbol,
            v1::EventFamily::DepthSnapshot,
            depth_parameters(levels),
            Some(v1::SourceChannel::BybitOrderbook),
            v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
                bid_levels: bids,
                ask_levels: asks,
            }),
            &timestamps,
            source_sequence,
        ),
        "delta" => build_ws_event(
            frame,
            symbol,
            v1::EventFamily::DepthDelta,
            depth_parameters(levels),
            Some(v1::SourceChannel::BybitOrderbook),
            v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                bid_levels: bids,
                ask_levels: asks,
            }),
            &timestamps,
            source_sequence,
        ),
        _ => Err(VenueDecodeError::MalformedFrame(
            "invalid Bybit orderbook update type",
        )),
    }
}

impl BybitFrameDecoder {
    pub(super) fn decode_ticker(
        &mut self,
        frame: &RawVenueFrame<'_>,
        root: &RawFields<'_>,
        topic_symbol: &str,
        envelope_ms: i64,
        source: (v1::SourceKind, Option<v1::SourceChannel>),
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        let data = raw_fields_field(root, "data")?;
        if raw_string(&data, "symbol")? != topic_symbol {
            return Err(VenueDecodeError::MalformedFrame(
                "Bybit ticker symbol disagrees with topic",
            ));
        }
        let sequence = raw_optional_u64(root, "cs")?
            .map(|value| source_sequence(value, value, None))
            .transpose()?;
        let timestamps = [source_timestamp(
            envelope_ms,
            v1::TimestampKind::SourceEvent,
        )];
        let mut events = Vec::with_capacity(6);

        let bbo_changed = ["bid1Price", "bid1Size", "ask1Price", "ask1Size"]
            .iter()
            .any(|field| data.contains_key(*field));
        if bbo_changed {
            let state = self
                .bbo
                .entry((frame.market_type() as i32, topic_symbol.to_owned()))
                .or_default();
            update_decimal(&mut state.bid_price, &data, "bid1Price")?;
            update_decimal(&mut state.bid_quantity, &data, "bid1Size")?;
            update_decimal(&mut state.ask_price, &data, "ask1Price")?;
            update_decimal(&mut state.ask_quantity, &data, "ask1Size")?;
            if let (Some(bid_price), Some(bid_quantity), Some(ask_price), Some(ask_quantity)) = (
                state.bid_price.clone(),
                state.bid_quantity.clone(),
                state.ask_price.clone(),
                state.ask_quantity.clone(),
            ) {
                events.push(build_source_event(
                    frame,
                    topic_symbol.to_owned(),
                    v1::EventFamily::Bbo,
                    empty_parameters(),
                    source.0,
                    source.1,
                    v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
                        bid_price: Some(bid_price),
                        bid_quantity: Some(bid_quantity),
                        ask_price: Some(ask_price),
                        ask_quantity: Some(ask_quantity),
                    }),
                    &timestamps,
                    sequence,
                )?);
            }
        }

        let mark = optional_decimal(&data, "markPrice")?;
        let index = optional_decimal(&data, "indexPrice")?;
        let funding = optional_decimal(&data, "fundingRate")?;
        let next_funding = optional_string_i64(&data, "nextFundingTime")?
            .map(|value| source_timestamp(value, v1::TimestampKind::SourceTransaction));
        if let Some(mark_price) = mark.clone() {
            events.push(build_source_event(
                frame,
                topic_symbol.to_owned(),
                v1::EventFamily::MarkPrice,
                empty_parameters(),
                source.0,
                source.1,
                v1::normalized_event_payload::Payload::MarkPrice(v1::MarkPricePayload {
                    mark_price: Some(mark_price),
                    index_price: index.clone(),
                    funding_rate: funding.clone(),
                    next_funding_time: next_funding.clone(),
                }),
                &timestamps,
                sequence,
            )?);
        }
        if let Some(index_price) = index {
            events.push(build_source_event(
                frame,
                topic_symbol.to_owned(),
                v1::EventFamily::IndexPrice,
                empty_parameters(),
                source.0,
                source.1,
                v1::normalized_event_payload::Payload::IndexPrice(v1::IndexPricePayload {
                    index_price: Some(index_price),
                }),
                &timestamps,
                sequence,
            )?);
        }
        if let Some(rate) = funding {
            events.push(build_source_event(
                frame,
                topic_symbol.to_owned(),
                v1::EventFamily::FundingRate,
                empty_parameters(),
                source.0,
                source.1,
                v1::normalized_event_payload::Payload::FundingRate(v1::FundingRatePayload {
                    rate: Some(rate),
                    predicted_rate: None,
                    funding_time: next_funding,
                }),
                &timestamps,
                sequence,
            )?);
        }
        if let Some(open_interest) = optional_decimal(&data, "openInterest")? {
            events.push(build_source_event(
                frame,
                topic_symbol.to_owned(),
                v1::EventFamily::OpenInterest,
                empty_parameters(),
                source.0,
                source.1,
                v1::normalized_event_payload::Payload::OpenInterest(v1::OpenInterestPayload {
                    open_interest_usd: None,
                    open_interest: Some(open_interest),
                    open_interest_quote: optional_decimal(&data, "openInterestValue")?,
                }),
                &timestamps,
                sequence,
            )?);
        }

        let last_price = optional_decimal(&data, "lastPrice")?;
        let price_change = optional_decimal(&data, "price24hPcnt")?;
        let high = optional_decimal(&data, "highPrice24h")?;
        let low = optional_decimal(&data, "lowPrice24h")?;
        let volume = optional_decimal(&data, "volume24h")?;
        let turnover = optional_decimal(&data, "turnover24h")?;
        if last_price.is_some()
            || price_change.is_some()
            || high.is_some()
            || low.is_some()
            || volume.is_some()
            || turnover.is_some()
        {
            events.push(build_source_event(
                frame,
                topic_symbol.to_owned(),
                v1::EventFamily::TickerStats,
                empty_parameters(),
                source.0,
                source.1,
                v1::normalized_event_payload::Payload::TickerStats(v1::TickerStatsPayload {
                    last_price,
                    price_change_percentage: price_change,
                    high_24h: high,
                    low_24h: low,
                    volume_24h: volume,
                    quote_volume_24h: turnover,
                }),
                &timestamps,
                sequence,
            )?);
        }
        Ok(events)
    }
}

fn decode_klines(
    frame: &RawVenueFrame<'_>,
    root: &RawFields<'_>,
    topic: &str,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let symbol = topic
        .rsplit('.')
        .next()
        .filter(|value| !value.is_empty())
        .ok_or(VenueDecodeError::MalformedFrame(
            "invalid Bybit kline topic",
        ))?;
    raw_fields_rows(root, "data")?
        .iter()
        .map(|kline| {
            let source_ms = raw_integer(kline, "start")?;
            let close_ms = raw_optional_i64(kline, "end")?
                .ok_or(VenueDecodeError::MissingField("data[].end"))?;
            let venue_interval = raw_string(kline, "interval")?;
            let interval = ws::canonical_kline_interval(&venue_interval)
                .ok_or(VenueDecodeError::MalformedFrame(
                    "unsupported Bybit kline interval",
                ))?
                .to_owned();
            build_ws_event(
                frame,
                symbol.to_owned(),
                v1::EventFamily::Kline,
                interval_parameters(&interval),
                Some(v1::SourceChannel::Kline),
                v1::normalized_event_payload::Payload::Kline(v1::KlinePayload {
                    interval,
                    open: Some(decimal(kline, "open")?),
                    high: Some(decimal(kline, "high")?),
                    low: Some(decimal(kline, "low")?),
                    close: Some(decimal(kline, "close")?),
                    volume: Some(decimal(kline, "volume")?),
                    quote_volume: optional_decimal(kline, "turnover")?,
                    trade_count: None,
                    is_final: raw_optional_bool(kline, "confirm")?,
                    open_time: Some(source_timestamp(source_ms, v1::TimestampKind::SourceEvent)),
                    close_time: Some(source_timestamp(close_ms, v1::TimestampKind::SourceEvent)),
                }),
                &[source_timestamp(source_ms, v1::TimestampKind::SourceEvent)],
                None,
            )
        })
        .collect()
}

fn orderbook_identity(topic: &str) -> Result<(u32, String), VenueDecodeError> {
    let mut parts = topic.split('.');
    if parts.next() != Some("orderbook") {
        return Err(VenueDecodeError::MalformedFrame(
            "invalid Bybit orderbook topic",
        ));
    }
    let levels = parts
        .next()
        .and_then(|value| value.parse::<u32>().ok())
        .ok_or(VenueDecodeError::MalformedFrame(
            "invalid Bybit orderbook depth",
        ))?;
    let symbol = parts
        .next()
        .filter(|value| !value.is_empty() && parts.next().is_none())
        .ok_or(VenueDecodeError::MalformedFrame(
            "invalid Bybit orderbook symbol",
        ))?;
    Ok((levels, symbol.to_owned()))
}

fn timestamps_with_cts(
    root: &RawFields<'_>,
    source_ms: i64,
) -> Result<Vec<v1::Timestamp>, VenueDecodeError> {
    let mut timestamps = vec![source_timestamp(source_ms, v1::TimestampKind::SourceEvent)];
    if let Some(cts) = raw_optional_i64(root, "cts")? {
        timestamps.push(source_timestamp(cts, v1::TimestampKind::SourceTransaction));
    }
    Ok(timestamps)
}

fn update_decimal(
    target: &mut Option<v1::ExactDecimal>,
    source: &RawFields<'_>,
    field: &'static str,
) -> Result<(), VenueDecodeError> {
    if source.contains_key(field) {
        *target = Some(decimal(source, field)?);
    }
    Ok(())
}

fn optional_string_i64(
    object: &RawFields<'_>,
    name: &'static str,
) -> Result<Option<i64>, VenueDecodeError> {
    object
        .get(name)
        .map(|raw| {
            serde_json::from_str::<&str>(raw.get())
                .map_err(|_| VenueDecodeError::TypeMismatch {
                    field: name,
                    expected: "integer string",
                })?
                .parse::<i64>()
                .map_err(|_| VenueDecodeError::TypeMismatch {
                    field: name,
                    expected: "integer string",
                })
        })
        .transpose()
}
