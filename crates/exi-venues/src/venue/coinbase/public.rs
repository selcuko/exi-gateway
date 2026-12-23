use std::collections::BTreeMap;

use exi_contract::orderbook::OrderBook;
use exi_contract::v1;
use exi_contract::wire_decimal::WireDecimal;

use crate::log_throttle::LogThrottle;
use crate::venue::{
    build_ws_event, empty_parameters, interval_parameters, source_sequence_inclusive_zero,
    RawFields, RawVenueFrame, SourceSequence, VenueDecodeError, VenueFrameDecoder,
};
use crate::UnsequencedMarketEvent;

use super::catalog;
use super::protocol::{self, ProtocolError};

pub struct Decoder {
    spot_books: BTreeMap<String, (u64, OrderBook<WireDecimal, WireDecimal>)>,
    rejected_log: LogThrottle,
}

impl Default for Decoder {
    fn default() -> Self {
        Self {
            spot_books: BTreeMap::new(),
            rejected_log: LogThrottle::new(30_000),
        }
    }
}

impl VenueFrameDecoder for Decoder {
    fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        let malformed = VenueDecodeError::MalformedFrame("Coinbase public payload");
        let envelope: RawFields<'_> = protocol::decode(frame.payload())
            .map_err(|_| VenueDecodeError::MalformedFrame("Coinbase public payload"))?;
        let result = match frame.market_type() {
            v1::MarketType::Spot => self.spot(&frame, &envelope),
            v1::MarketType::Futures => self.global(&frame, &envelope),
            v1::MarketType::Unspecified => return Err(malformed),
        };
        match result {
            Err(ProtocolError::UnknownInstrument(native))
                if frame.market_type() == v1::MarketType::Spot =>
            {
                let mut channel: String =
                    protocol::read(&envelope, "channel").map_err(|_| malformed)?;
                if channel == "l2_data" {
                    self.spot_books.remove(&native);
                    channel = "level2".to_owned();
                }
                let topic = super::session::Topic { native, channel };
                Err(VenueDecodeError::CatalogSubscriptionMissing(
                    topic.subscription_id(v1::MarketType::Spot),
                ))
            }
            Err(ProtocolError::Missing(field)) => Err(VenueDecodeError::MissingField(field)),
            Err(ProtocolError::Malformed(reason)) => Err(VenueDecodeError::MalformedFrame(reason)),
            Err(error) => {
                if let Some(suppressed) = self.rejected_log.admit() {
                    tracing::debug!(%error, suppressed, "Coinbase public frame rejected");
                }
                Err(malformed)
            }
            Ok(events) => Ok(events),
        }
    }
}

pub fn native_depth_parameters() -> v1::FeedParameters {
    v1::FeedParameters {
        depth_extent: Some(v1::DepthExtent::NativeFull as i32),
        ..empty_parameters()
    }
}

type BookLevel = (WireDecimal, WireDecimal);
type BookTop = (BookLevel, BookLevel);

fn book_top(book: &OrderBook<WireDecimal, WireDecimal>) -> Option<BookTop> {
    Some((book.best_bid()?, book.best_ask()?))
}

fn bbo_from_top(((bid_price, bid_quantity), (ask_price, ask_quantity)): BookTop) -> v1::BboPayload {
    v1::BboPayload {
        bid_price: Some(bid_price.as_wire().clone()),
        bid_quantity: Some(bid_quantity.as_wire().clone()),
        ask_price: Some(ask_price.as_wire().clone()),
        ask_quantity: Some(ask_quantity.as_wire().clone()),
    }
}

fn book_bbo(book: &OrderBook<WireDecimal, WireDecimal>) -> Option<v1::BboPayload> {
    book_top(book).map(bbo_from_top)
}

impl Decoder {
    fn spot(
        &mut self,
        frame: &RawVenueFrame<'_>,
        envelope: &RawFields<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, ProtocolError> {
        let channel: String = protocol::read(envelope, "channel")?;
        if matches!(channel.as_str(), "subscriptions" | "heartbeats") {
            return Ok(Vec::new());
        }
        let sequence: u64 = protocol::read(envelope, "sequence_num")?;
        let sequence = source_sequence_inclusive_zero(sequence, sequence, None)
            .map_err(|_| ProtocolError::Malformed("sequence_num"))?;
        let time: String = protocol::read(envelope, "timestamp")?;
        let time = protocol::rfc3339(&time, v1::TimestampKind::SourceEvent)?;
        let events: Vec<RawFields<'_>> = protocol::read(envelope, "events")?;
        let mut output = Vec::new();
        for event in events {
            match channel.as_str() {
                "l2_data" => {
                    let native: String = protocol::read(&event, "product_id")?;
                    let instrument = catalog::by_native(v1::MarketType::Spot, &native)?;
                    let kind: String = protocol::read(&event, "type")?;
                    let updates: Vec<RawFields<'_>> = protocol::read(&event, "updates")?;
                    let mut bids = Vec::new();
                    let mut asks = Vec::new();
                    let mut book_bids = Vec::new();
                    let mut book_asks = Vec::new();
                    let mut timestamps = vec![time];
                    for update in updates {
                        let side = protocol::text(&update, "side")?;
                        let event_time = protocol::text(&update, "event_time")?;
                        let event_time =
                            protocol::rfc3339(&event_time, v1::TimestampKind::SourceEvent)?;
                        if !timestamps.contains(&event_time) {
                            timestamps.push(event_time);
                        }
                        let price = protocol::decimal(&update, "price_level")?;
                        let quantity = protocol::decimal(&update, "new_quantity")?;
                        let level = v1::DepthLevel {
                            price: Some(price.clone()),
                            quantity: Some(quantity.clone()),
                            source_sequence: None,
                        };
                        match side.as_ref() {
                            "bid" => {
                                bids.push(level);
                                book_bids.push((
                                    WireDecimal::try_from(price)?,
                                    WireDecimal::try_from(quantity)?,
                                ));
                            }
                            "offer" => {
                                asks.push(level);
                                book_asks.push((
                                    WireDecimal::try_from(price)?,
                                    WireDecimal::try_from(quantity)?,
                                ));
                            }
                            _ => return Err(ProtocolError::Malformed("level2 side")),
                        }
                    }
                    let (payload, bbo) = match kind.as_str() {
                        "snapshot" => {
                            let mut book = OrderBook::default();
                            book.apply_snapshot(&book_bids, &book_asks);
                            let bbo = book_bbo(&book);
                            self.spot_books
                                .insert(native, (frame.connection_epoch(), book));
                            (
                                v1::normalized_event_payload::Payload::DepthSnapshot(
                                    v1::DepthSnapshotPayload {
                                        bid_levels: bids,
                                        ask_levels: asks,
                                    },
                                ),
                                bbo,
                            )
                        }
                        "update" => {
                            if self
                                .spot_books
                                .get(&native)
                                .is_some_and(|(epoch, _)| *epoch != frame.connection_epoch())
                            {
                                self.spot_books.remove(&native);
                            }
                            let bbo = self.spot_books.get_mut(&native).and_then(|(_, book)| {
                                let previous = book_top(book);
                                for (price, quantity) in book_bids {
                                    book.apply_delta(true, price, quantity);
                                }
                                for (price, quantity) in book_asks {
                                    book.apply_delta(false, price, quantity);
                                }
                                let current = book_top(book);
                                if current != previous {
                                    current.map(bbo_from_top)
                                } else {
                                    None
                                }
                            });
                            (
                                v1::normalized_event_payload::Payload::DepthDelta(
                                    v1::DepthDeltaPayload {
                                        bid_levels: bids,
                                        ask_levels: asks,
                                    },
                                ),
                                bbo,
                            )
                        }
                        _ => return Err(ProtocolError::Malformed("level2 event type")),
                    };
                    output.push(emit(
                        frame,
                        &instrument.canonical,
                        v1::SourceChannel::CoinbaseLevel2,
                        native_depth_parameters(),
                        payload,
                        &timestamps,
                        Some(sequence),
                    )?);
                    if let Some(bbo) = bbo {
                        output.push(emit(
                            frame,
                            &instrument.canonical,
                            v1::SourceChannel::CoinbaseLevel2,
                            empty_parameters(),
                            v1::normalized_event_payload::Payload::Bbo(bbo),
                            &[time],
                            Some(sequence),
                        )?);
                    }
                }
                "market_trades" => {
                    let trades: Vec<RawFields<'_>> = protocol::read(&event, "trades")?;
                    for trade in trades {
                        let native: String = protocol::read(&trade, "product_id")?;
                        let instrument = catalog::by_native(v1::MarketType::Spot, &native)?;
                        let side: String = protocol::read(&trade, "side")?;
                        let trade_time: String = protocol::read(&trade, "time")?;
                        output.push(emit(
                            frame,
                            &instrument.canonical,
                            v1::SourceChannel::CoinbaseMarketTrades,
                            empty_parameters(),
                            v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
                                price: Some(protocol::decimal(&trade, "price")?),
                                quantity: Some(protocol::decimal(&trade, "size")?),
                                side: spot_taker_side(&side)? as i32,
                                trade_id: Some(protocol::read(&trade, "trade_id")?),
                            }),
                            &[protocol::rfc3339(
                                &trade_time,
                                v1::TimestampKind::SourceTransaction,
                            )?],
                            Some(sequence),
                        )?);
                    }
                }
                "ticker" => {
                    let tickers: Vec<RawFields<'_>> = protocol::read(&event, "tickers")?;
                    for ticker in tickers {
                        let native: String = protocol::read(&ticker, "product_id")?;
                        let instrument = catalog::by_native(v1::MarketType::Spot, &native)?;
                        let stats = v1::TickerStatsPayload {
                            last_price: protocol::optional_decimal(&ticker, "price")?,
                            price_change_percentage: protocol::optional_decimal(
                                &ticker,
                                "price_percent_chg_24_h",
                            )?,
                            high_24h: protocol::optional_decimal(&ticker, "high_24_h")?,
                            low_24h: protocol::optional_decimal(&ticker, "low_24_h")?,
                            volume_24h: protocol::optional_decimal(&ticker, "volume_24_h")?,
                            quote_volume_24h: None,
                        };
                        if has_stats(&stats) {
                            output.push(emit(
                                frame,
                                &instrument.canonical,
                                v1::SourceChannel::CoinbaseTicker,
                                empty_parameters(),
                                v1::normalized_event_payload::Payload::TickerStats(stats),
                                &[time],
                                Some(sequence),
                            )?);
                        }
                    }
                }
                "candles" => {
                    let candles: Vec<RawFields<'_>> = protocol::read(&event, "candles")?;
                    for candle in candles {
                        let native: String = protocol::read(&candle, "product_id")?;
                        let instrument = catalog::by_native(v1::MarketType::Spot, &native)?;
                        let start = protocol::integer(&candle, "start")?
                            .checked_mul(1_000)
                            .ok_or(ProtocolError::Malformed("candle timestamp range"))?;
                        output.push(emit(
                            frame,
                            &instrument.canonical,
                            v1::SourceChannel::CoinbaseCandles,
                            interval_parameters("5m"),
                            v1::normalized_event_payload::Payload::Kline(candle_payload(
                                &candle, "5m", start, 300_000, "volume", None,
                            )?),
                            &[time],
                            Some(sequence),
                        )?);
                    }
                }
                _ => return Err(ProtocolError::Malformed("unsupported spot channel")),
            }
        }
        Ok(output)
    }

    fn global(
        &mut self,
        frame: &RawVenueFrame<'_>,
        envelope: &RawFields<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, ProtocolError> {
        let method: Option<String> = protocol::optional(envelope, "method")?;
        if method.as_deref() != Some("subscription") {
            return Ok(Vec::new());
        }
        let params: RawFields<'_> = protocol::read(envelope, "params")?;
        let channel: String = protocol::read(&params, "channel")?;
        let parts: Vec<&str> = channel.split('.').collect();
        let mut output = Vec::new();
        match parts.as_slice() {
            ["book", native, "100ms"] => {
                let instrument = catalog::by_native(v1::MarketType::Futures, native)?;
                let data: RawFields<'_> = protocol::read(&params, "data")?;
                if protocol::read::<String>(&data, "instrument_name")? != *native {
                    return Err(ProtocolError::Malformed("book scope"));
                }
                let kind: String = protocol::read(&data, "type")?;
                let sequence: u64 = protocol::read(&data, "change_id")?;
                let previous = match kind.as_str() {
                    "snapshot" => None,
                    "change" => Some(protocol::read::<u64>(&data, "prev_change_id")?),
                    _ => return Err(ProtocolError::Malformed("book event type")),
                };
                let bids = global_levels(&data, "bids")?;
                let asks = global_levels(&data, "asks")?;
                let payload = if kind == "snapshot" {
                    v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
                        bid_levels: bids,
                        ask_levels: asks,
                    })
                } else {
                    v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                        bid_levels: bids,
                        ask_levels: asks,
                    })
                };
                output.push(emit(
                    frame,
                    &instrument.canonical,
                    v1::SourceChannel::CoinbaseGlobalBook,
                    native_depth_parameters(),
                    payload,
                    &[protocol::timestamp_ms(
                        protocol::integer(&data, "timestamp")?,
                        v1::TimestampKind::SourceEvent,
                    )],
                    Some(
                        source_sequence_inclusive_zero(sequence, sequence, previous)
                            .map_err(|_| ProtocolError::Malformed("change_id"))?,
                    ),
                )?);
            }
            ["trades", native, "100ms"] => {
                let instrument = catalog::by_native(v1::MarketType::Futures, native)?;
                let trades: Vec<RawFields<'_>> = protocol::read(&params, "data")?;
                for trade in trades {
                    let stated: String = protocol::read(&trade, "instrument_name")?;
                    if stated != *native {
                        return Err(ProtocolError::Malformed("trade scope"));
                    }
                    let side: String = protocol::read(&trade, "direction")?;
                    let sequence: u64 = protocol::read(&trade, "trade_seq")?;
                    let amount = protocol::decimal(&trade, "amount")?;
                    let contracts = protocol::optional_decimal(&trade, "contracts")?.ok_or(
                        ProtocolError::Unestablished(
                            "public trade base amount without its contract count",
                        ),
                    )?;
                    let size = instrument
                        .contract_size
                        .as_ref()
                        .ok_or(ProtocolError::Unestablished("contract economics"))?;
                    let derived = crate::venue::multiply_venue_decimals(&contracts, size)?;
                    if crate::venue::compare_venue_decimals(&amount, &derived)?
                        != std::cmp::Ordering::Equal
                    {
                        return Err(ProtocolError::Malformed(
                            "public trade amount/contracts disagree",
                        ));
                    }
                    if let Some(liquidation) = protocol::optional::<String>(&trade, "liquidation")?
                    {
                        let taker = market_side(&side)?;
                        let maker = if taker == v1::MarketSide::Buy {
                            v1::MarketSide::Sell
                        } else {
                            v1::MarketSide::Buy
                        };
                        let sides = match liquidation.as_str() {
                            "M" => vec![maker],
                            "T" => vec![taker],
                            "MT" => vec![maker, taker],
                            _ => return Err(ProtocolError::Malformed("liquidation side marker")),
                        };
                        for side in sides {
                            output.push(emit(
                                frame,
                                &instrument.canonical,
                                v1::SourceChannel::CoinbaseGlobalTrades,
                                empty_parameters(),
                                v1::normalized_event_payload::Payload::Liquidation(
                                    v1::LiquidationPayload {
                                        side: side as i32,
                                        price: Some(protocol::decimal(&trade, "price")?),
                                        quantity: Some(amount.clone()),
                                    },
                                ),
                                &[protocol::timestamp_ms(
                                    protocol::integer(&trade, "timestamp")?,
                                    v1::TimestampKind::SourceTransaction,
                                )],
                                Some(
                                    source_sequence_inclusive_zero(sequence, sequence, None)
                                        .map_err(|_| ProtocolError::Malformed("trade_seq"))?,
                                ),
                            )?);
                        }
                    }
                    output.push(emit(
                        frame,
                        &instrument.canonical,
                        v1::SourceChannel::CoinbaseGlobalTrades,
                        empty_parameters(),
                        v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
                            price: Some(protocol::decimal(&trade, "price")?),
                            quantity: Some(amount),
                            side: market_side(&side)? as i32,
                            trade_id: Some(protocol::read(&trade, "trade_id")?),
                        }),
                        &[protocol::timestamp_ms(
                            protocol::integer(&trade, "timestamp")?,
                            v1::TimestampKind::SourceTransaction,
                        )],
                        Some(
                            source_sequence_inclusive_zero(sequence, sequence, None)
                                .map_err(|_| ProtocolError::Malformed("trade_seq"))?,
                        ),
                    )?);
                }
            }
            ["ticker", native, "100ms"] => {
                let instrument = catalog::by_native(v1::MarketType::Futures, native)?;
                let data: RawFields<'_> = protocol::read(&params, "data")?;
                let stated: String = protocol::read(&data, "instrument_name")?;
                if stated != *native {
                    return Err(ProtocolError::Malformed("ticker scope"));
                }
                let time = protocol::timestamp_ms(
                    protocol::integer(&data, "timestamp")?,
                    v1::TimestampKind::SourceEvent,
                );
                if let Some(bbo) = bbo(
                    &data,
                    [
                        "best_bid_price",
                        "best_bid_amount",
                        "best_ask_price",
                        "best_ask_amount",
                    ],
                )? {
                    output.push(emit(
                        frame,
                        &instrument.canonical,
                        v1::SourceChannel::CoinbaseGlobalTicker,
                        empty_parameters(),
                        v1::normalized_event_payload::Payload::Bbo(bbo),
                        &[time],
                        None,
                    )?);
                }
                if let Some(interest) = protocol::optional_decimal(&data, "open_interest")? {
                    output.push(emit(
                        frame,
                        &instrument.canonical,
                        v1::SourceChannel::CoinbaseGlobalTicker,
                        empty_parameters(),
                        v1::normalized_event_payload::Payload::OpenInterest(
                            v1::OpenInterestPayload {
                                open_interest_usd: None,
                                open_interest: Some(interest),
                                open_interest_quote: None,
                            },
                        ),
                        &[time],
                        None,
                    )?);
                }
                if let Some(mark) = protocol::optional_decimal(&data, "mark_price")? {
                    output.push(emit(
                        frame,
                        &instrument.canonical,
                        v1::SourceChannel::CoinbaseGlobalTicker,
                        empty_parameters(),
                        v1::normalized_event_payload::Payload::MarkPrice(v1::MarkPricePayload {
                            mark_price: Some(mark),
                            index_price: protocol::optional_decimal(&data, "index_price")?,
                            funding_rate: None,
                            next_funding_time: None,
                        }),
                        &[time],
                        None,
                    )?);
                }
                if let Some(index) = protocol::optional_decimal(&data, "index_price")? {
                    output.push(emit(
                        frame,
                        &instrument.canonical,
                        v1::SourceChannel::CoinbaseGlobalTicker,
                        empty_parameters(),
                        v1::normalized_event_payload::Payload::IndexPrice(v1::IndexPricePayload {
                            index_price: Some(index),
                        }),
                        &[time],
                        None,
                    )?);
                }
                if let Some(rate) = protocol::optional_decimal(&data, "current_funding")? {
                    output.push(emit(
                        frame,
                        &instrument.canonical,
                        v1::SourceChannel::CoinbaseGlobalTicker,
                        empty_parameters(),
                        v1::normalized_event_payload::Payload::FundingRate(
                            v1::FundingRatePayload {
                                rate: Some(rate),
                                predicted_rate: protocol::optional_decimal(&data, "funding_8h")?,
                                funding_time: None,
                            },
                        ),
                        &[time],
                        None,
                    )?);
                }
                if let Some(stats) = protocol::optional::<RawFields<'_>>(&data, "stats")? {
                    let stats = v1::TickerStatsPayload {
                        last_price: protocol::optional_decimal(&data, "last_price")?,
                        price_change_percentage: protocol::optional_decimal(
                            &stats,
                            "price_change",
                        )?,
                        high_24h: protocol::optional_decimal(&stats, "high")?,
                        low_24h: protocol::optional_decimal(&stats, "low")?,
                        volume_24h: protocol::optional_decimal(&stats, "volume")?,
                        quote_volume_24h: None,
                    };
                    if has_stats(&stats) {
                        output.push(emit(
                            frame,
                            &instrument.canonical,
                            v1::SourceChannel::CoinbaseGlobalTicker,
                            empty_parameters(),
                            v1::normalized_event_payload::Payload::TickerStats(stats),
                            &[time],
                            None,
                        )?);
                    }
                }
            }
            ["chart", "trades", native, resolution] => {
                let instrument = catalog::by_native(v1::MarketType::Futures, native)?;
                let interval = exi_contract::public_kline_interval_variants(
                    v1::ExiVenue::Coinbase,
                    v1::MarketType::Futures,
                )
                .into_iter()
                .find(|interval| {
                    exi_contract::historical_kline_interval_token(
                        v1::ExiVenue::Coinbase,
                        v1::MarketType::Futures,
                        interval,
                    ) == Some(*resolution)
                })
                .ok_or(ProtocolError::Malformed("chart resolution"))?;
                let data: RawFields<'_> = protocol::read(&params, "data")?;
                let start = protocol::integer(&data, "tick")?;
                let duration = if *resolution == "1D" {
                    86_400_000
                } else {
                    resolution
                        .parse::<i64>()
                        .map_err(|_| ProtocolError::Malformed("chart resolution"))?
                        .checked_mul(60_000)
                        .ok_or(ProtocolError::Malformed("chart duration range"))?
                };
                let payload =
                    candle_payload(&data, interval, start, duration, "volume", Some("cost"))?;
                output.push(emit(
                    frame,
                    &instrument.canonical,
                    v1::SourceChannel::CoinbaseGlobalChart,
                    interval_parameters(interval),
                    v1::normalized_event_payload::Payload::Kline(payload),
                    &[],
                    None,
                )?);
            }
            _ => return Err(ProtocolError::Malformed("unsupported global channel")),
        }
        Ok(output)
    }
}

// Advanced Trade's MarketTrade.side names the maker. The contract's trade side
// is the aggressor, so only the spot public lane reverses that source label.
fn spot_taker_side(maker_side: &str) -> Result<v1::MarketSide, ProtocolError> {
    match maker_side {
        "BUY" => Ok(v1::MarketSide::Sell),
        "SELL" => Ok(v1::MarketSide::Buy),
        _ => Err(ProtocolError::Malformed("spot trade maker side")),
    }
}

fn market_side(side: &str) -> Result<v1::MarketSide, ProtocolError> {
    match side {
        "BUY" | "buy" => Ok(v1::MarketSide::Buy),
        "SELL" | "sell" => Ok(v1::MarketSide::Sell),
        _ => Err(ProtocolError::Malformed("trade side")),
    }
}

// The selected linear USDC lane uses base-coin amounts. Each action replaces
// the stated price's amount; a deletion must state zero, never an inferred size.
fn global_levels(
    row: &RawFields<'_>,
    key: &'static str,
) -> Result<Vec<v1::DepthLevel>, ProtocolError> {
    let levels: Vec<(
        String,
        Box<serde_json::value::RawValue>,
        Box<serde_json::value::RawValue>,
    )> = protocol::read(row, key)?;
    levels
        .into_iter()
        .map(|(action, price, amount)| {
            let quantity = protocol::raw_decimal(&amount)?;
            match action.as_str() {
                "new" | "change" => {}
                "delete"
                    if crate::venue::compare_venue_decimals(
                        &quantity,
                        &crate::venue::parse_venue_decimal(b"0")?,
                    )? == std::cmp::Ordering::Equal => {}
                _ => return Err(ProtocolError::Malformed("book action/amount")),
            }
            Ok(v1::DepthLevel {
                price: Some(protocol::raw_decimal(&price)?),
                quantity: Some(quantity),
                source_sequence: None,
            })
        })
        .collect()
}

fn bbo(
    row: &RawFields<'_>,
    fields: [&'static str; 4],
) -> Result<Option<v1::BboPayload>, ProtocolError> {
    let values = fields
        .into_iter()
        .map(|field| protocol::optional_decimal(row, field))
        .collect::<Result<Vec<_>, _>>()?;
    if values.iter().any(Option::is_none) {
        return Ok(None);
    }
    Ok(Some(v1::BboPayload {
        bid_price: values[0].clone(),
        bid_quantity: values[1].clone(),
        ask_price: values[2].clone(),
        ask_quantity: values[3].clone(),
    }))
}

fn has_stats(stats: &v1::TickerStatsPayload) -> bool {
    stats.last_price.is_some()
        || stats.price_change_percentage.is_some()
        || stats.high_24h.is_some()
        || stats.low_24h.is_some()
        || stats.volume_24h.is_some()
        || stats.quote_volume_24h.is_some()
}

fn candle_payload(
    row: &RawFields<'_>,
    interval: &str,
    start: i64,
    duration: i64,
    volume: &'static str,
    cost: Option<&'static str>,
) -> Result<v1::KlinePayload, ProtocolError> {
    let close = start
        .checked_add(duration)
        .and_then(|end| end.checked_sub(1))
        .ok_or(ProtocolError::Malformed("candle time range"))?;
    Ok(v1::KlinePayload {
        interval: interval.to_owned(),
        open: Some(protocol::decimal(row, "open")?),
        high: Some(protocol::decimal(row, "high")?),
        low: Some(protocol::decimal(row, "low")?),
        close: Some(protocol::decimal(row, "close")?),
        volume: Some(protocol::decimal(row, volume)?),
        quote_volume: cost.map(|cost| protocol::decimal(row, cost)).transpose()?,
        trade_count: None,
        // A streamed candle is the forming one; EXI publishes no final for it.
        is_final: Some(false),
        open_time: Some(protocol::timestamp_ms(
            start,
            v1::TimestampKind::SourceEvent,
        )),
        close_time: Some(protocol::timestamp_ms(close, v1::TimestampKind::Derived)),
    })
}

#[allow(clippy::too_many_arguments)]
fn emit(
    frame: &RawVenueFrame<'_>,
    canonical: &str,
    channel: v1::SourceChannel,
    parameters: v1::FeedParameters,
    payload: v1::normalized_event_payload::Payload,
    timestamps: &[v1::Timestamp],
    sequence: Option<SourceSequence>,
) -> Result<UnsequencedMarketEvent, ProtocolError> {
    let family = exi_contract::payload_family(&v1::NormalizedEventPayload {
        payload: Some(payload.clone()),
    })
    .ok_or(ProtocolError::Malformed("payload family"))?;
    build_ws_event(
        frame,
        canonical.to_owned(),
        family,
        parameters,
        Some(channel),
        payload,
        timestamps,
        sequence,
    )
    .map_err(|_| ProtocolError::Malformed("normalized event contract"))
}
