use exi_contract::orderbook::OrderBook;
use exi_contract::v1;
use exi_contract::wire_decimal::WireDecimal;
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

use serde_json::value::RawValue;

use crate::log_throttle::LogThrottle;
use crate::venue::{
    build_ws_event, decimal, decimal_value, depth_parameters, empty_parameters, frame_feed_key,
    interval_parameters, optional_decimal, optional_exponent_decimal, raw_field, raw_integer,
    raw_nonempty_str, raw_nonempty_string, raw_optional_i64, raw_unsigned, source_sequence,
    source_sequence_inclusive_zero, source_timestamp, FrameSubject, NativeBook, NativeBookPoint,
    RawFields, RawVenueFrame, VenueDecodeError, VenueFrameDecoder,
};
use crate::UnsequencedMarketEvent;

use super::catalog::{read_catalog, CatalogRead, KrakenInstrument};
use super::ws::canonical_spot_interval;

fn native_depth_parameters() -> v1::FeedParameters {
    v1::FeedParameters {
        depth_extent: Some(v1::DepthExtent::NativeFull as i32),
        ..empty_parameters()
    }
}

type AlignedData<'a> = Vec<RawFields<'a>>;

const FUTURES_TRADE_TYPE_LOG_INTERVAL_MILLIS: u64 = 30_000;

pub struct KrakenFrameDecoder {
    active_depths: BTreeMap<(i32, String), BTreeSet<u32>>,
    spot_books: BTreeMap<String, BookState>,
    futures_books: BTreeMap<String, BookState>,
    /// Delta feeds whose ladder the last frame broke.
    broken_chains: Vec<v1::FeedKey>,
    /// Reused strings for the Spot book checksum, so a checksummed frame
    /// allocates nothing once these have grown once. A checksum borrows them
    /// only inside its validation callback; they are disjoint from the books
    /// and hold no value past the frame.
    checksum: ChecksumScratch,
    /// The one warning a burst of unrecognized Futures trade types may emit
    /// per interval, so a new venue value does not flood the log while every
    /// frame is still refused.
    trade_type_log: LogThrottle,
}

impl Default for KrakenFrameDecoder {
    fn default() -> Self {
        Self {
            active_depths: BTreeMap::new(),
            spot_books: BTreeMap::new(),
            futures_books: BTreeMap::new(),
            broken_chains: Vec::new(),
            checksum: ChecksumScratch::default(),
            trade_type_log: LogThrottle::new(FUTURES_TRADE_TYPE_LOG_INTERVAL_MILLIS),
        }
    }
}

#[derive(Default)]
struct ChecksumScratch {
    input: String,
}

struct BookState {
    retained_depth: Option<usize>,
    point: NativeBookPoint,
    levels: OrderBook<WireDecimal, WireDecimal>,
    /// Exact checksum digit strings `(price_digits, qty_digits)` as written by
    /// Kraken's Spot WS v2 `book` channel, keyed by canonical `WireDecimal`
    /// price. Empty for futures books.
    bid_checksum_digits: BTreeMap<WireDecimal, (String, String)>,
    ask_checksum_digits: BTreeMap<WireDecimal, (String, String)>,
}

type BookLevel = (WireDecimal, WireDecimal);

struct SpotBookLevel {
    price: WireDecimal,
    quantity: WireDecimal,
    price_digits: String,
    qty_digits: Option<String>,
}

impl VenueFrameDecoder for KrakenFrameDecoder {
    fn native_book(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<NativeBook<'_>, VenueDecodeError> {
        if instrument.venue != v1::ExiVenue::Kraken as i32 {
            return Err(VenueDecodeError::MalformedFrame(
                "Kraken book request names another venue",
            ));
        }
        let market = v1::MarketType::try_from(instrument.market_type)
            .map_err(|_| VenueDecodeError::MalformedFrame("invalid Kraken book market"))?;
        let state = match market {
            v1::MarketType::Spot => self.spot_books.get(&instrument.venue_symbol),
            v1::MarketType::Futures => self.futures_books.get(&instrument.venue_symbol),
            v1::MarketType::Unspecified => {
                return Err(VenueDecodeError::MalformedFrame(
                    "unspecified Kraken book market",
                ));
            }
        };
        Ok(match state {
            Some(state) => NativeBook::Current {
                levels: &state.levels,
                point: &state.point,
                retained_levels_per_side: state.retained_depth,
            },
            None => NativeBook::AwaitingSnapshot,
        })
    }

    fn retain_feeds(&mut self, active_feeds: &[v1::FeedKey]) {
        self.active_depths.clear();
        for feed in active_feeds {
            let Some(instrument) = &feed.instrument else {
                continue;
            };
            if instrument.venue != v1::ExiVenue::Kraken as i32
                || !matches!(
                    v1::EventFamily::try_from(feed.family),
                    Ok(v1::EventFamily::DepthSnapshot | v1::EventFamily::DepthDelta)
                )
            {
                continue;
            }
            if instrument.market_type == v1::MarketType::Futures as i32
                && feed.parameters.as_ref().is_some_and(|parameters| {
                    parameters.depth_extent == Some(v1::DepthExtent::NativeFull as i32)
                })
            {
                self.active_depths
                    .entry((instrument.market_type, instrument.venue_symbol.clone()))
                    .or_default();
            }
            if let Some(depth) = feed
                .parameters
                .as_ref()
                .and_then(|parameters| parameters.depth_levels)
            {
                self.active_depths
                    .entry((instrument.market_type, instrument.venue_symbol.clone()))
                    .or_default()
                    .insert(depth);
            }
        }
        self.spot_books.retain(|symbol, _| {
            self.active_depths
                .contains_key(&(v1::MarketType::Spot as i32, symbol.clone()))
        });
        self.futures_books.retain(|symbol, _| {
            self.active_depths
                .contains_key(&(v1::MarketType::Futures as i32, symbol.clone()))
        });
    }

    fn retire_feed(&mut self, feed: &v1::FeedKey) {
        if !matches!(
            v1::EventFamily::try_from(feed.family),
            Ok(v1::EventFamily::DepthSnapshot | v1::EventFamily::DepthDelta)
        ) {
            return;
        }
        let Some(instrument) = &feed.instrument else {
            return;
        };
        if instrument.venue != v1::ExiVenue::Kraken as i32 {
            return;
        }
        if self
            .active_depths
            .contains_key(&(instrument.market_type, instrument.venue_symbol.clone()))
        {
            return;
        }
        match v1::MarketType::try_from(instrument.market_type) {
            Ok(v1::MarketType::Spot) => {
                self.spot_books.remove(&instrument.venue_symbol);
            }
            Ok(v1::MarketType::Futures) => {
                self.futures_books.remove(&instrument.venue_symbol);
            }
            _ => {}
        }
    }

    fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        if frame.venue() != v1::ExiVenue::Kraken {
            return Err(VenueDecodeError::MalformedFrame(
                "Kraken decoder received another venue",
            ));
        }
        self.broken_chains.clear();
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
                return Err(VenueDecodeError::MalformedFrame("invalid Kraken JSON"));
            }
        };
        if root.contains_key("method") || root.contains_key("event") {
            return Ok(Vec::new());
        }
        match frame.market_type() {
            v1::MarketType::Spot => self.decode_spot(&frame, &root),
            v1::MarketType::Futures => self.decode_futures(&frame, &root),
            v1::MarketType::Unspecified => Err(VenueDecodeError::MalformedFrame(
                "Kraken decoder received unspecified market",
            )),
        }
    }

    fn take_broken_chains(&mut self) -> Vec<v1::FeedKey> {
        std::mem::take(&mut self.broken_chains)
    }

    fn frame_subjects(&self, frame: RawVenueFrame<'_>) -> Vec<FrameSubject> {
        let Ok(root) = serde_json::from_slice::<Value>(frame.payload()) else {
            return Vec::new();
        };
        let (families, wire_symbols): (&[v1::EventFamily], Vec<&str>) = match frame.market_type() {
            v1::MarketType::Spot => {
                let families: &[v1::EventFamily] = match root.get("channel").and_then(Value::as_str)
                {
                    Some("trade") => &[v1::EventFamily::Trade],
                    Some("ticker") => &[v1::EventFamily::Bbo, v1::EventFamily::TickerStats],
                    Some("book") => &[v1::EventFamily::DepthDelta, v1::EventFamily::DepthSnapshot],
                    Some("ohlc") => &[v1::EventFamily::Kline],
                    _ => &[],
                };
                let symbols = root
                    .get("data")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|item| item.get("symbol").and_then(Value::as_str))
                    .collect();
                (families, symbols)
            }
            v1::MarketType::Futures => {
                let families: &[v1::EventFamily] = match root.get("feed").and_then(Value::as_str) {
                    Some("ticker") => &[
                        v1::EventFamily::Bbo,
                        v1::EventFamily::MarkPrice,
                        v1::EventFamily::IndexPrice,
                        v1::EventFamily::FundingRate,
                        v1::EventFamily::OpenInterest,
                        v1::EventFamily::TickerStats,
                    ],
                    Some("trade") => &[v1::EventFamily::Trade, v1::EventFamily::Liquidation],
                    Some("book" | "book_snapshot") => {
                        &[v1::EventFamily::DepthDelta, v1::EventFamily::DepthSnapshot]
                    }
                    _ => &[],
                };
                let symbols = root
                    .get("product_id")
                    .and_then(Value::as_str)
                    .into_iter()
                    .collect();
                (families, symbols)
            }
            v1::MarketType::Unspecified => return Vec::new(),
        };
        let mut subjects = Vec::new();
        let Ok(catalog) = read_catalog() else {
            return Vec::new();
        };
        for wire_symbol in wire_symbols {
            let Some(metadata) = catalog.instrument_for_wire(frame.market_type(), wire_symbol)
            else {
                continue;
            };
            subjects.extend(families.iter().map(|family| FrameSubject {
                venue_symbol: metadata.canonical_symbol.clone(),
                family: *family,
            }));
        }
        subjects
    }
}

impl KrakenFrameDecoder {
    fn decode_spot(
        &mut self,
        frame: &RawVenueFrame<'_>,
        root: &RawFields<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        let channel = raw_nonempty_str(root, "channel")?;
        let catalog = catalog_read()?;
        match channel.as_ref() {
            "status" => Ok(Vec::new()),
            "trade" => decode_spot_trades(frame, &catalog, root),
            "ticker" => decode_spot_ticker(frame, &catalog, root),
            "book" => self.decode_spot_book(&catalog, frame, root),
            "ohlc" => decode_spot_ohlc(frame, &catalog, root),
            _ => Err(VenueDecodeError::UnsupportedChannel),
        }
    }

    fn decode_spot_book(
        &mut self,
        catalog: &CatalogRead,
        frame: &RawVenueFrame<'_>,
        root: &RawFields<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        let action = raw_nonempty_string(root, "type")?;
        if !matches!(action.as_str(), "snapshot" | "update") {
            return Err(VenueDecodeError::MalformedFrame(
                "invalid Kraken Spot book action",
            ));
        }
        let mut events = Vec::new();
        for book in aligned_data(root)? {
            let metadata = metadata(
                catalog,
                v1::MarketType::Spot,
                &raw_nonempty_string(&book, "symbol")?,
            )?;
            let Some(depths) = self
                .active_depths
                .get(&(
                    v1::MarketType::Spot as i32,
                    metadata.canonical_symbol.clone(),
                ))
                .cloned()
            else {
                continue;
            };
            let source_depth = *depths.last().expect("active depth set is nonempty");
            let retained = usize::try_from(source_depth).map_err(|_| {
                VenueDecodeError::MalformedFrame("book depth exceeds addressable size")
            })?;
            let timestamp = rfc3339_timestamp(
                &raw_nonempty_string(&book, "timestamp")?,
                v1::TimestampKind::SourceEvent,
            )?;
            let expected = required_u32(&book, "checksum")?;
            let raw_bids = spot_book_levels(&book, "bids")?;
            let raw_asks = spot_book_levels(&book, "asks")?;
            let bids: Vec<BookLevel> = raw_bids
                .iter()
                .map(|level| (level.price.clone(), level.quantity.clone()))
                .collect();
            let asks: Vec<BookLevel> = raw_asks
                .iter()
                .map(|level| (level.price.clone(), level.quantity.clone()))
                .collect();
            let mut previous_views = BTreeMap::new();
            if action == "snapshot" {
                self.spot_books.remove(&metadata.canonical_symbol);
                let mut levels = OrderBook::default();
                let mut bid_checksum_digits = BTreeMap::new();
                let mut ask_checksum_digits = BTreeMap::new();
                for level in raw_bids {
                    if let Some(qty_digits) = level.qty_digits {
                        bid_checksum_digits.insert(level.price, (level.price_digits, qty_digits));
                    }
                }
                for level in raw_asks {
                    if let Some(qty_digits) = level.qty_digits {
                        ask_checksum_digits.insert(level.price, (level.price_digits, qty_digits));
                    }
                }
                trim_checksum_digits(&mut bid_checksum_digits, &mut ask_checksum_digits, retained);
                let accepted = levels
                    .try_apply_snapshot(&bids, &asks, Some(retained), |levels| {
                        validate_checksum(
                            levels,
                            &bid_checksum_digits,
                            &ask_checksum_digits,
                            expected,
                            &mut self.checksum,
                        )
                    })
                    .is_ok();
                if accepted {
                    self.spot_books.insert(
                        metadata.canonical_symbol.clone(),
                        BookState {
                            retained_depth: Some(retained),
                            levels,
                            point: NativeBookPoint::new(frame, vec![timestamp], None),
                            bid_checksum_digits,
                            ask_checksum_digits,
                        },
                    );
                } else {
                    // The venue's snapshot is relayed whatever the ladder says.
                    // A snapshot that fails its checksum leaves no ladder and
                    // reports its delta feeds broken, so each recovers from a
                    // fresh venue snapshot.
                    for depth in depths.iter().copied() {
                        self.broken_chains.push(frame_feed_key(
                            frame,
                            metadata.canonical_symbol.clone(),
                            v1::EventFamily::DepthDelta,
                            depth_parameters(depth),
                        )?);
                    }
                }
            } else {
                // The venue's update is relayed whatever the ladder says. A
                // ladder that cannot take it (a checksum mismatch, a crossed
                // subscription) is dropped, its delta chains are reported
                // broken, and only the venue's own depth is relayed until the
                // next snapshot rebuilds it.
                let usable = self
                    .spot_books
                    .get(&metadata.canonical_symbol)
                    .is_some_and(|state| {
                        state.point.connection_epoch == frame.connection_epoch()
                            && state.retained_depth == Some(retained)
                    });
                let applied = usable && {
                    let state = self
                        .spot_books
                        .get_mut(&metadata.canonical_symbol)
                        .expect("usable native book exists");
                    for depth in depths.iter().copied().filter(|depth| *depth < source_depth) {
                        previous_views.insert(depth, state.levels.top_levels(depth as usize));
                    }
                    for level in raw_bids {
                        match level.qty_digits {
                            Some(qty_digits) => {
                                state
                                    .bid_checksum_digits
                                    .insert(level.price, (level.price_digits, qty_digits));
                            }
                            None => {
                                state.bid_checksum_digits.remove(&level.price);
                            }
                        }
                    }
                    for level in raw_asks {
                        match level.qty_digits {
                            Some(qty_digits) => {
                                state
                                    .ask_checksum_digits
                                    .insert(level.price, (level.price_digits, qty_digits));
                            }
                            None => {
                                state.ask_checksum_digits.remove(&level.price);
                            }
                        }
                    }
                    trim_checksum_digits(
                        &mut state.bid_checksum_digits,
                        &mut state.ask_checksum_digits,
                        retained,
                    );
                    let updates = bids
                        .iter()
                        .map(|(price, quantity)| (true, price.clone(), quantity.clone()))
                        .chain(
                            asks.iter()
                                .map(|(price, quantity)| (false, price.clone(), quantity.clone())),
                        );
                    let applied = state
                        .levels
                        .try_apply_deltas(updates, Some(retained), |levels| {
                            validate_checksum(
                                levels,
                                &state.bid_checksum_digits,
                                &state.ask_checksum_digits,
                                expected,
                                &mut self.checksum,
                            )
                        })
                        .is_ok();
                    if applied {
                        state.point = NativeBookPoint::new(frame, vec![timestamp], None);
                    }
                    applied
                };
                if !applied && self.spot_books.remove(&metadata.canonical_symbol).is_some() {
                    for depth in depths.iter().copied() {
                        self.broken_chains.push(frame_feed_key(
                            frame,
                            metadata.canonical_symbol.clone(),
                            v1::EventFamily::DepthDelta,
                            depth_parameters(depth),
                        )?);
                    }
                }
            }
            let state = self.spot_books.get(&metadata.canonical_symbol);
            for depth in depths {
                let (family, payload) = if action == "snapshot" {
                    let (bid_levels, ask_levels) = match state {
                        Some(state) => {
                            let view = state.levels.top_levels(depth as usize);
                            (
                                view.bids().iter().map(contract_level).collect(),
                                view.asks().iter().map(contract_level).collect(),
                            )
                        }
                        // A refused ladder has no view to project, so the
                        // venue's own snapshot supplies the requested levels.
                        None => (
                            bids.iter()
                                .take(depth as usize)
                                .map(contract_level)
                                .collect(),
                            asks.iter()
                                .take(depth as usize)
                                .map(contract_level)
                                .collect(),
                        ),
                    };
                    (
                        v1::EventFamily::DepthSnapshot,
                        v1::normalized_event_payload::Payload::DepthSnapshot(
                            v1::DepthSnapshotPayload {
                                bid_levels,
                                ask_levels,
                            },
                        ),
                    )
                } else {
                    let (bid_levels, ask_levels) = if depth == source_depth {
                        (
                            bids.iter().map(contract_level).collect(),
                            asks.iter().map(contract_level).collect(),
                        )
                    } else {
                        // A smaller product is a view of the ladder; without
                        // one there is nothing to derive it from.
                        let Some(state) = state else {
                            continue;
                        };
                        let previous = previous_views
                            .get(&depth)
                            .expect("smaller projection has a prior view");
                        let next = state.levels.top_levels(depth as usize);
                        (
                            top_n_delta(previous.bids(), next.bids()),
                            top_n_delta(previous.asks(), next.asks()),
                        )
                    };
                    (
                        v1::EventFamily::DepthDelta,
                        v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                            bid_levels,
                            ask_levels,
                        }),
                    )
                };
                events.push(build_ws_event(
                    frame,
                    metadata.canonical_symbol.clone(),
                    family,
                    depth_parameters(depth),
                    Some(v1::SourceChannel::KrakenSpotBook),
                    payload,
                    std::slice::from_ref(&timestamp),
                    None,
                )?);
            }
        }
        Ok(events)
    }

    fn decode_futures(
        &mut self,
        frame: &RawVenueFrame<'_>,
        root: &RawFields<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        let feed = raw_nonempty_str(root, "feed")?;
        let catalog = catalog_read()?;
        match feed.as_ref() {
            "ticker" => decode_futures_ticker(frame, &catalog, root),
            "trade" => decode_futures_trade(frame, &catalog, root, &self.trade_type_log),
            "trade_snapshot" => Ok(Vec::new()),
            "book" => decode_futures_book_delta(
                &mut self.futures_books,
                &mut self.broken_chains,
                frame,
                &catalog,
                root,
            ),
            "book_snapshot" => decode_futures_book_snapshot(
                &mut self.futures_books,
                &mut self.broken_chains,
                frame,
                &catalog,
                root,
            ),
            _ => Err(VenueDecodeError::UnsupportedChannel),
        }
    }
}

fn contract_level((price, quantity): &BookLevel) -> v1::DepthLevel {
    v1::DepthLevel {
        price: Some(price.as_wire().clone()),
        quantity: Some(quantity.as_wire().clone()),
        source_sequence: None,
    }
}

fn decode_spot_trades(
    frame: &RawVenueFrame<'_>,
    catalog: &CatalogRead,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    require_frame_action(root)?;
    aligned_data(root)?
        .into_iter()
        .map(|trade| {
            let metadata = metadata(
                catalog,
                v1::MarketType::Spot,
                &raw_nonempty_string(&trade, "symbol")?,
            )?;
            match raw_nonempty_string(&trade, "ord_type")?.as_str() {
                "limit" | "market" => {}
                _ => {
                    return Err(VenueDecodeError::MalformedFrame(
                        "invalid Kraken Spot trade order type",
                    ));
                }
            }
            let trade_id = raw_unsigned(&trade, "trade_id")?;
            let timestamp = rfc3339_timestamp(
                &raw_nonempty_string(&trade, "timestamp")?,
                v1::TimestampKind::SourceTransaction,
            )?;
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::Trade,
                empty_parameters(),
                Some(v1::SourceChannel::KrakenSpotTrade),
                v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
                    price: Some(decimal(&trade, "price")?),
                    quantity: Some(decimal(&trade, "qty")?),
                    side: market_side(&raw_nonempty_string(&trade, "side")?)? as i32,
                    trade_id: Some(trade_id.to_string()),
                }),
                &[timestamp],
                Some(source_sequence_inclusive_zero(
                    trade_id,
                    trade_id,
                    trade_id.checked_sub(1),
                )?),
            )
        })
        .collect()
}

fn decode_spot_ticker(
    frame: &RawVenueFrame<'_>,
    catalog: &CatalogRead,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    require_frame_action(root)?;
    let mut events = Vec::new();
    for ticker in aligned_data(root)? {
        let metadata = metadata(
            catalog,
            v1::MarketType::Spot,
            &raw_nonempty_string(&ticker, "symbol")?,
        )?;
        let timestamp = rfc3339_timestamp(
            &raw_nonempty_string(&ticker, "timestamp")?,
            v1::TimestampKind::SourceEvent,
        )?;
        events.push(build_ws_event(
            frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::Bbo,
            empty_parameters(),
            Some(v1::SourceChannel::KrakenSpotTicker),
            v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
                bid_price: Some(decimal(&ticker, "bid")?),
                bid_quantity: Some(decimal(&ticker, "bid_qty")?),
                ask_price: Some(decimal(&ticker, "ask")?),
                ask_quantity: Some(decimal(&ticker, "ask_qty")?),
            }),
            std::slice::from_ref(&timestamp),
            None,
        )?);
        events.push(build_ws_event(
            frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::TickerStats,
            empty_parameters(),
            Some(v1::SourceChannel::KrakenSpotTicker),
            v1::normalized_event_payload::Payload::TickerStats(v1::TickerStatsPayload {
                last_price: optional_decimal_strict(&ticker, "last")?,
                price_change_percentage: optional_decimal_strict(&ticker, "change_pct")?,
                high_24h: optional_decimal_strict(&ticker, "high")?,
                low_24h: optional_decimal_strict(&ticker, "low")?,
                volume_24h: optional_decimal_strict(&ticker, "volume")?,
                quote_volume_24h: None,
            }),
            &[timestamp],
            None,
        )?);
    }
    Ok(events)
}

fn decode_spot_ohlc(
    frame: &RawVenueFrame<'_>,
    catalog: &CatalogRead,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    require_frame_action(root)?;
    aligned_data(root)?
        .into_iter()
        .map(|candle| {
            let metadata = metadata(
                catalog,
                v1::MarketType::Spot,
                &raw_nonempty_string(&candle, "symbol")?,
            )?;
            let interval_minutes = required_u32(&candle, "interval")?;
            let interval = canonical_spot_interval(interval_minutes).ok_or(
                VenueDecodeError::MalformedFrame("unsupported Kraken Spot candle interval"),
            )?;
            let open_time = rfc3339_timestamp(
                &raw_nonempty_string(&candle, "interval_begin")?,
                v1::TimestampKind::SourceEvent,
            )?;
            let duration_ns = i64::from(interval_minutes)
                .checked_mul(60_000_000_000)
                .ok_or(VenueDecodeError::MalformedFrame(
                    "Kraken Spot candle duration overflow",
                ))?;
            // Kraken states no close time: the next open minus one millisecond.
            let close_time = v1::Timestamp {
                epoch_value: open_time
                    .epoch_value
                    .checked_add(duration_ns)
                    .and_then(|value| value.checked_sub(1_000_000))
                    .ok_or(VenueDecodeError::MalformedFrame(
                        "Kraken Spot candle close timestamp overflow",
                    ))?,
                unit: v1::TimeUnit::Nanoseconds as i32,
                kind: v1::TimestampKind::Derived as i32,
            };
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::Kline,
                interval_parameters(interval),
                Some(v1::SourceChannel::KrakenSpotOhlc),
                v1::normalized_event_payload::Payload::Kline(v1::KlinePayload {
                    interval: interval.to_owned(),
                    open: Some(decimal(&candle, "open")?),
                    high: Some(decimal(&candle, "high")?),
                    low: Some(decimal(&candle, "low")?),
                    close: Some(decimal(&candle, "close")?),
                    volume: Some(decimal(&candle, "volume")?),
                    quote_volume: None,
                    trade_count: Some(required_u32(&candle, "trades")?),
                    // Spot OHLC updates have no final marker; history confirms closes.
                    is_final: Some(false),
                    open_time: Some(open_time),
                    close_time: Some(close_time),
                }),
                &[open_time],
                None,
            )
        })
        .collect()
}

fn decode_futures_ticker(
    frame: &RawVenueFrame<'_>,
    catalog: &CatalogRead,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let metadata = metadata(
        catalog,
        v1::MarketType::Futures,
        &raw_nonempty_string(root, "product_id")?,
    )?;
    let timestamp = source_timestamp(raw_integer(root, "time")?, v1::TimestampKind::SourceEvent);
    let mut events = Vec::new();
    let bid_price = optional_decimal_strict(root, "bid")?;
    let bid_quantity = optional_decimal_strict(root, "bid_size")?;
    let ask_price = optional_decimal_strict(root, "ask")?;
    let ask_quantity = optional_decimal_strict(root, "ask_size")?;
    if let (Some(bid_price), Some(bid_quantity), Some(ask_price), Some(ask_quantity)) =
        (bid_price, bid_quantity, ask_price, ask_quantity)
    {
        events.push(build_ws_event(
            frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::Bbo,
            empty_parameters(),
            Some(v1::SourceChannel::KrakenFuturesTicker),
            v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
                bid_price: Some(bid_price),
                bid_quantity: Some(bid_quantity),
                ask_price: Some(ask_price),
                ask_quantity: Some(ask_quantity),
            }),
            std::slice::from_ref(&timestamp),
            None,
        )?);
    }
    let mark_price = optional_decimal_strict(root, "markPrice")?;
    let index_price = optional_decimal_strict(root, "index")?;
    // Kraken's `funding_rate` is absolute, in USD per contract per hourly period; every
    // other venue publishes a relative rate, which Kraken sends as `relative_funding_rate`.
    let funding_rate = optional_exponent_decimal(root, "relative_funding_rate")?;
    let next_funding_time = raw_optional_i64(root, "next_funding_rate_time")?
        .map(|value| source_timestamp(value, v1::TimestampKind::SourceTransaction));
    if let Some(mark_price) = mark_price {
        events.push(build_ws_event(
            frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::MarkPrice,
            empty_parameters(),
            Some(v1::SourceChannel::KrakenFuturesTicker),
            v1::normalized_event_payload::Payload::MarkPrice(v1::MarkPricePayload {
                mark_price: Some(mark_price),
                index_price: index_price.clone(),
                funding_rate: funding_rate.clone(),
                next_funding_time,
            }),
            std::slice::from_ref(&timestamp),
            None,
        )?);
    }
    if let Some(index_price) = index_price {
        events.push(build_ws_event(
            frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::IndexPrice,
            empty_parameters(),
            Some(v1::SourceChannel::KrakenFuturesTicker),
            v1::normalized_event_payload::Payload::IndexPrice(v1::IndexPricePayload {
                index_price: Some(index_price),
            }),
            std::slice::from_ref(&timestamp),
            None,
        )?);
    }
    let funding_index = events.len();
    if let Some(open_interest) = optional_decimal_strict(root, "openInterest")? {
        events.push(build_ws_event(
            frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::OpenInterest,
            empty_parameters(),
            Some(v1::SourceChannel::KrakenFuturesTicker),
            v1::normalized_event_payload::Payload::OpenInterest(v1::OpenInterestPayload {
                open_interest_usd: None,
                open_interest: Some(open_interest),
                open_interest_quote: None,
            }),
            std::slice::from_ref(&timestamp),
            None,
        )?);
    }
    let last_price = optional_decimal_strict(root, "last")?;
    let price_change_percentage = optional_decimal_strict(root, "change")?;
    let high_24h = optional_decimal_strict(root, "high")?;
    let low_24h = optional_decimal_strict(root, "low")?;
    let volume_24h = optional_decimal_strict(root, "volume")?;
    let quote_volume_24h = optional_decimal_strict(root, "volumeQuote")?;
    if last_price.is_some()
        || price_change_percentage.is_some()
        || high_24h.is_some()
        || low_24h.is_some()
        || volume_24h.is_some()
        || quote_volume_24h.is_some()
    {
        events.push(build_ws_event(
            frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::TickerStats,
            empty_parameters(),
            Some(v1::SourceChannel::KrakenFuturesTicker),
            v1::normalized_event_payload::Payload::TickerStats(v1::TickerStatsPayload {
                last_price,
                price_change_percentage,
                high_24h,
                low_24h,
                volume_24h,
                quote_volume_24h,
            }),
            std::slice::from_ref(&timestamp),
            None,
        )?);
    }
    // The catalog admits funding only for perpetuals. Kraken omits a zero
    // relative rate from a ticker that otherwise states market data.
    if metadata
        .supported_families
        .contains(&(v1::EventFamily::FundingRate as i32))
        && (funding_rate.is_some() || !events.is_empty())
    {
        let rate = funding_rate.unwrap_or_else(|| WireDecimal::default().as_wire().clone());
        events.insert(
            funding_index,
            build_ws_event(
                frame,
                metadata.canonical_symbol.clone(),
                v1::EventFamily::FundingRate,
                empty_parameters(),
                Some(v1::SourceChannel::KrakenFuturesTicker),
                v1::normalized_event_payload::Payload::FundingRate(v1::FundingRatePayload {
                    rate: Some(rate),
                    predicted_rate: optional_exponent_decimal(
                        root,
                        "relative_funding_rate_prediction",
                    )?,
                    funding_time: next_funding_time,
                }),
                std::slice::from_ref(&timestamp),
                None,
            )?,
        );
    }
    Ok(events)
}

fn decode_futures_trade(
    frame: &RawVenueFrame<'_>,
    catalog: &CatalogRead,
    root: &RawFields<'_>,
    trade_type_log: &LogThrottle,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let product_id = raw_nonempty_string(root, "product_id")?;
    let metadata = metadata(catalog, v1::MarketType::Futures, &product_id)?;
    let trade_type = raw_nonempty_string(root, "type")?;
    // Kraken documents fill, liquidation, termination and block
    // (https://docs.kraken.com/api/docs/futures-api/websocket/trade). The live
    // feed also sends partialLiquidation, the liquidation of part of a position.
    if !matches!(
        trade_type.as_str(),
        "fill" | "liquidation" | "partialLiquidation" | "termination" | "block"
    ) {
        warn_unrecognized_futures_trade_type(trade_type_log, &product_id, &trade_type);
        return Err(VenueDecodeError::MalformedFrame(
            "invalid Kraken Futures trade type",
        ));
    }
    let sequence = raw_unsigned(root, "seq")?;
    let timestamp = source_timestamp(
        raw_integer(root, "time")?,
        v1::TimestampKind::SourceTransaction,
    );
    let side = market_side(&raw_nonempty_string(root, "side")?)?;
    let price = decimal(root, "price")?;
    let quantity = decimal(root, "qty")?;
    let trade_id = raw_nonempty_string(root, "uid")?;
    let previous = sequence.checked_sub(1).filter(|value| *value != 0);
    let source_sequence = source_sequence(sequence, sequence, previous)?;
    let mut events = vec![build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::Trade,
        empty_parameters(),
        Some(v1::SourceChannel::KrakenFuturesTrade),
        v1::normalized_event_payload::Payload::Trade(v1::TradePayload {
            price: Some(price.clone()),
            quantity: Some(quantity.clone()),
            side: side as i32,
            trade_id: Some(trade_id),
        }),
        std::slice::from_ref(&timestamp),
        Some(source_sequence),
    )?];
    if matches!(
        trade_type.as_str(),
        "liquidation" | "partialLiquidation" | "termination"
    ) {
        events.push(build_ws_event(
            frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::Liquidation,
            empty_parameters(),
            Some(v1::SourceChannel::KrakenFuturesTrade),
            v1::normalized_event_payload::Payload::Liquidation(v1::LiquidationPayload {
                side: side as i32,
                price: Some(price),
                quantity: Some(quantity),
            }),
            &[timestamp],
            Some(source_sequence),
        )?);
    }
    Ok(events)
}

/// The widest preview of a venue-supplied string a warning may carry. Every
/// kept character is one printable ASCII byte, so the preview never exceeds
/// this many bytes.
const BOUNDED_PREVIEW_LIMIT: usize = 64;

/// A bounded, log-safe preview of a venue-supplied string: printable ASCII
/// passes through, every other character (control characters, newlines and
/// non-ASCII text) becomes `?`, and input past [`BOUNDED_PREVIEW_LIMIT`]
/// characters is dropped. Iterating characters keeps multi-byte UTF-8
/// boundaries intact. Returns the preview and whether input was dropped.
fn bounded_ascii_preview(value: &str) -> (String, bool) {
    let mut preview = String::with_capacity(BOUNDED_PREVIEW_LIMIT);
    let mut truncated = false;
    for character in value.chars() {
        if preview.len() >= BOUNDED_PREVIEW_LIMIT {
            truncated = true;
            break;
        }
        if character.is_ascii_graphic() || character == ' ' {
            preview.push(character);
        } else {
            preview.push('?');
        }
    }
    (preview, truncated)
}

/// Emit the throttled warning for an unrecognized Futures trade type.
/// The frame is refused either way; only the log line is throttled.
fn warn_unrecognized_futures_trade_type(
    throttle: &LogThrottle,
    product_id: &str,
    trade_type: &str,
) {
    let _ = report_unrecognized_futures_trade_type(throttle.admit(), product_id, trade_type);
}

#[cfg(test)]
fn warn_unrecognized_futures_trade_type_at(
    throttle: &LogThrottle,
    product_id: &str,
    trade_type: &str,
    now: u64,
) -> Option<u64> {
    report_unrecognized_futures_trade_type(throttle.admit_at(now), product_id, trade_type)
}

fn report_unrecognized_futures_trade_type(
    admitted: Option<u64>,
    product_id: &str,
    trade_type: &str,
) -> Option<u64> {
    let suppressed = admitted?;
    let (product_id_preview, product_id_truncated) = bounded_ascii_preview(product_id);
    let (trade_type_preview, trade_type_truncated) = bounded_ascii_preview(trade_type);
    tracing::warn!(
        venue = "kraken",
        market = "futures",
        product_id = %product_id_preview,
        product_id_truncated,
        trade_type_preview = %trade_type_preview,
        trade_type_truncated,
        suppressed,
        "unrecognized Kraken Futures trade type"
    );
    Some(suppressed)
}

fn decode_futures_book_snapshot(
    books: &mut BTreeMap<String, BookState>,
    broken_chains: &mut Vec<v1::FeedKey>,
    frame: &RawVenueFrame<'_>,
    catalog: &CatalogRead,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let wire_symbol = raw_nonempty_str(root, "product_id")?;
    let metadata = metadata(catalog, v1::MarketType::Futures, &wire_symbol)?;
    let sequence = raw_unsigned(root, "seq")?;
    let timestamp = source_timestamp(
        raw_integer(root, "timestamp")?,
        v1::TimestampKind::SourceEvent,
    );
    let bids = book_levels(root, "bids")?;
    let asks = book_levels(root, "asks")?;
    let snapshot_bids = bids.iter().map(contract_level).collect();
    let snapshot_asks = asks.iter().map(contract_level).collect();
    let mut levels = OrderBook::default();
    if levels
        .try_apply_snapshot(&bids, &asks, None, |_| Ok::<(), VenueDecodeError>(()))
        .is_ok()
    {
        books.insert(
            metadata.canonical_symbol.clone(),
            BookState {
                retained_depth: None,
                point: NativeBookPoint::new(frame, vec![timestamp], Some(sequence)),
                levels,
                bid_checksum_digits: BTreeMap::new(),
                ask_checksum_digits: BTreeMap::new(),
            },
        );
    } else if books.remove(&metadata.canonical_symbol).is_some() {
        // The native book cannot use this snapshot, but the raw relay still
        // publishes the venue's levels unchanged.
        broken_chains.push(frame_feed_key(
            frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::DepthDelta,
            native_depth_parameters(),
        )?);
    }
    Ok(vec![build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::DepthSnapshot,
        native_depth_parameters(),
        Some(v1::SourceChannel::KrakenFuturesBook),
        v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
            bid_levels: snapshot_bids,
            ask_levels: snapshot_asks,
        }),
        &[timestamp],
        Some(source_sequence(sequence, sequence, None)?),
    )?])
}

/// Relay Kraken's level update unchanged while maintaining the native book
/// separately. A broken ladder does not suppress the venue's raw update.
///
/// The frame's strings are borrowed and the level is copied once for the
/// relayed event. When the update extends the native book, the level moves
/// into it and the book point reuses its timestamp list.
fn decode_futures_book_delta(
    books: &mut BTreeMap<String, BookState>,
    broken_chains: &mut Vec<v1::FeedKey>,
    frame: &RawVenueFrame<'_>,
    catalog: &CatalogRead,
    root: &RawFields<'_>,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let wire_symbol = raw_nonempty_str(root, "product_id")?;
    let metadata = metadata(catalog, v1::MarketType::Futures, &wire_symbol)?;
    let sequence = raw_unsigned(root, "seq")?;
    let timestamp = source_timestamp(
        raw_integer(root, "timestamp")?,
        v1::TimestampKind::SourceEvent,
    );
    let level: BookLevel = (
        WireDecimal::try_from(decimal(root, "price")?)?,
        WireDecimal::try_from(decimal(root, "qty")?)?,
    );
    let is_bid = match raw_nonempty_str(root, "side")?.as_ref() {
        "buy" => true,
        "sell" => false,
        _ => {
            return Err(VenueDecodeError::MalformedFrame(
                "invalid Kraken Futures book side",
            ));
        }
    };
    let raw_level = contract_level(&level);
    let applied = match books.get_mut(&metadata.canonical_symbol) {
        Some(state)
            if state.point.connection_epoch == frame.connection_epoch()
                && state
                    .point
                    .venue_sequence
                    .and_then(|previous| previous.checked_add(1))
                    == Some(sequence) =>
        {
            let previous = state.point.venue_sequence;
            let (price, quantity) = level;
            let extended = state
                .levels
                .try_apply_deltas([(is_bid, price, quantity)], None, |_| {
                    Ok::<(), VenueDecodeError>(())
                })
                .is_ok();
            extended.then(|| {
                let mut timestamps = std::mem::take(&mut state.point.venue_timestamps);
                timestamps.clear();
                timestamps.push(timestamp);
                state.point = NativeBookPoint::new(frame, timestamps, Some(sequence));
                previous
            })
        }
        _ => None,
    };
    let previous = match applied {
        Some(applied) => applied,
        None => {
            if books.remove(&metadata.canonical_symbol).is_some() {
                broken_chains.push(frame_feed_key(
                    frame,
                    metadata.canonical_symbol.clone(),
                    v1::EventFamily::DepthDelta,
                    native_depth_parameters(),
                )?);
            }
            None
        }
    };
    let (bids, asks) = if is_bid {
        (vec![raw_level], Vec::new())
    } else {
        (Vec::new(), vec![raw_level])
    };
    Ok(vec![build_ws_event(
        frame,
        metadata.canonical_symbol.clone(),
        v1::EventFamily::DepthDelta,
        native_depth_parameters(),
        Some(v1::SourceChannel::KrakenFuturesBook),
        v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
            bid_levels: bids,
            ask_levels: asks,
        }),
        &[timestamp],
        Some(source_sequence(sequence, sequence, previous)?),
    )?])
}

fn aligned_data<'a>(root: &'a RawFields<'_>) -> Result<AlignedData<'a>, VenueDecodeError> {
    let raw = raw_field(root, "data")?;
    let rows: Vec<&RawValue> =
        serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
            field: "data",
            expected: "array",
        })?;
    rows.into_iter()
        .map(|row| {
            serde_json::from_str(row.get()).map_err(|_| VenueDecodeError::TypeMismatch {
                field: "data[]",
                expected: "object",
            })
        })
        .collect()
}

fn catalog_read() -> Result<CatalogRead, VenueDecodeError> {
    read_catalog().map_err(|_| VenueDecodeError::MalformedFrame("Kraken catalog unavailable"))
}

fn metadata<'a>(
    catalog: &'a CatalogRead,
    market_type: v1::MarketType,
    wire_symbol: &str,
) -> Result<&'a KrakenInstrument, VenueDecodeError> {
    catalog
        .instrument_for_wire(market_type, wire_symbol)
        .ok_or(VenueDecodeError::MalformedFrame(
            "Kraken wire instrument absent from catalog",
        ))
}

fn require_frame_action(root: &RawFields<'_>) -> Result<(), VenueDecodeError> {
    match raw_nonempty_string(root, "type")?.as_str() {
        "snapshot" | "update" => Ok(()),
        _ => Err(VenueDecodeError::MalformedFrame(
            "invalid Kraken Spot frame action",
        )),
    }
}

/// One Kraken book level's two tokens, borrowed from the frame. Kraken sends
/// `{"price": ..., "qty": ...}`; reading only these members keeps the frame's
/// parse from building a map per level.
struct RawBookLevel<'a> {
    price: Option<&'a RawValue>,
    qty: Option<&'a RawValue>,
}

enum BookLevelKey {
    Price,
    Quantity,
    Other,
}

impl BookLevelKey {
    fn from_name(name: &str) -> Self {
        match name {
            "price" => Self::Price,
            "qty" => Self::Quantity,
            _ => Self::Other,
        }
    }
}

impl<'de> Deserialize<'de> for BookLevelKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct KeyVisitor;

        impl Visitor<'_> for KeyVisitor {
            type Value = BookLevelKey;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a Kraken book level key")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Ok(BookLevelKey::from_name(value))
            }
        }

        deserializer.deserialize_identifier(KeyVisitor)
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for RawBookLevel<'a> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_map(BookLevelVisitor)
    }
}

struct BookLevelVisitor;

impl<'de> Visitor<'de> for BookLevelVisitor {
    type Value = RawBookLevel<'de>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a Kraken book level object")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut level = RawBookLevel {
            price: None,
            qty: None,
        };
        while let Some(key) = map.next_key::<BookLevelKey>()? {
            match key {
                BookLevelKey::Price => level.price = Some(map.next_value()?),
                BookLevelKey::Quantity => level.qty = Some(map.next_value()?),
                BookLevelKey::Other => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(level)
    }
}

fn book_levels(
    object: &RawFields<'_>,
    name: &'static str,
) -> Result<Vec<BookLevel>, VenueDecodeError> {
    let raw = object
        .get(name)
        .ok_or(VenueDecodeError::MissingField(name))?;
    let levels: Vec<RawBookLevel<'_>> =
        serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
            field: name,
            expected: "array of objects",
        })?;
    levels
        .into_iter()
        .map(|level| {
            Ok((
                WireDecimal::try_from(decimal_value(
                    level.price.ok_or(VenueDecodeError::MissingField("price"))?,
                    "price",
                )?)?,
                WireDecimal::try_from(decimal_value(
                    level.qty.ok_or(VenueDecodeError::MissingField("qty"))?,
                    "qty",
                )?)?,
            ))
        })
        .collect()
}

fn spot_book_levels(
    object: &RawFields<'_>,
    name: &'static str,
) -> Result<Vec<SpotBookLevel>, VenueDecodeError> {
    let raw = object
        .get(name)
        .ok_or(VenueDecodeError::MissingField(name))?;
    let levels: Vec<RawBookLevel<'_>> =
        serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
            field: name,
            expected: "array of objects",
        })?;
    levels
        .into_iter()
        .map(|level| {
            let raw_price = level.price.ok_or(VenueDecodeError::MissingField("price"))?;
            let raw_qty = level.qty.ok_or(VenueDecodeError::MissingField("qty"))?;
            let price = WireDecimal::try_from(decimal_value(raw_price, "price")?)?;
            let quantity = WireDecimal::try_from(decimal_value(raw_qty, "qty")?)?;
            let price_digits = raw_checksum_digits(raw_price.get(), "price")?;
            let qty_digits = if quantity == WireDecimal::default() {
                None
            } else {
                Some(raw_checksum_digits(raw_qty.get(), "qty")?)
            };
            Ok(SpotBookLevel {
                price,
                quantity,
                price_digits,
                qty_digits,
            })
        })
        .collect()
}

/// The top levels a Kraken Spot checksum names, per side.
const CHECKSUM_DEPTH: usize = 10;

/// The widest checksum input: every component is at most 39 coefficient digits
/// and 16 digits of precision padding.
const CHECKSUM_INPUT_BOUND: usize = 2 * 2 * CHECKSUM_DEPTH * (39 + 16);

/// Extracts the CRC32 checksum digits from a raw JSON price or quantity token
/// exactly as Kraken wrote it on the WS v2 `book` channel: decimal point
/// removed, leading zeros dropped, trailing zeros preserved.
fn raw_checksum_digits(raw: &str, field: &'static str) -> Result<String, VenueDecodeError> {
    let token = raw.trim().trim_matches('"');
    if token.is_empty() || token.starts_with('-') || token.starts_with('+') {
        return Err(VenueDecodeError::TypeMismatch {
            field,
            expected: "plain unsigned decimal",
        });
    }
    let digits = if let Some((mantissa, exp_str)) = token.split_once(['e', 'E']) {
        let exp: i32 = exp_str
            .parse()
            .map_err(|_| VenueDecodeError::TypeMismatch {
                field,
                expected: "unsigned decimal",
            })?;
        let (whole, frac) = match mantissa.split_once('.') {
            Some((w, f)) => (w, f),
            None => (mantissa, ""),
        };
        if !whole
            .bytes()
            .chain(frac.bytes())
            .all(|b| b.is_ascii_digit())
        {
            return Err(VenueDecodeError::TypeMismatch {
                field,
                expected: "unsigned decimal",
            });
        }
        let mut combined = String::with_capacity(whole.len() + frac.len());
        combined.push_str(whole);
        combined.push_str(frac);
        let frac_len = i32::try_from(frac.len()).map_err(|_| VenueDecodeError::InvalidDecimal {
            field,
            message: "fraction length overflow".to_owned(),
        })?;
        let new_frac = frac_len
            .checked_sub(exp)
            .ok_or(VenueDecodeError::InvalidDecimal {
                field,
                message: "exponent overflow".to_owned(),
            })?;
        if new_frac < 0 {
            let pad = usize::try_from(-new_frac).map_err(|_| VenueDecodeError::InvalidDecimal {
                field,
                message: "exponent overflow".to_owned(),
            })?;
            combined.extend(std::iter::repeat_n('0', pad));
        }
        combined
    } else {
        let mut plain = String::with_capacity(token.len());
        let mut seen_dot = false;
        for byte in token.bytes() {
            if byte == b'.' {
                if seen_dot {
                    return Err(VenueDecodeError::TypeMismatch {
                        field,
                        expected: "plain unsigned decimal",
                    });
                }
                seen_dot = true;
                continue;
            }
            if !byte.is_ascii_digit() {
                return Err(VenueDecodeError::TypeMismatch {
                    field,
                    expected: "plain unsigned decimal",
                });
            }
            plain.push(char::from(byte));
        }
        plain
    };
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() {
        return Err(VenueDecodeError::MalformedFrame(
            "Kraken checksum book contains a zero component",
        ));
    }
    Ok(trimmed.to_owned())
}

fn trim_checksum_digits(
    bids: &mut BTreeMap<WireDecimal, (String, String)>,
    asks: &mut BTreeMap<WireDecimal, (String, String)>,
    retained: usize,
) {
    while bids.len() > retained {
        bids.pop_first();
    }
    while asks.len() > retained {
        asks.pop_last();
    }
}

// Smaller Kraken Spot products are views of the deepest active subscription.
// Entering and leaving boundary rows come from two bounded views without
// cloning the entire source book.
fn top_n_delta(old_levels: &[BookLevel], new_levels: &[BookLevel]) -> Vec<v1::DepthLevel> {
    let old: BTreeMap<_, _> = old_levels
        .iter()
        .map(|(price, quantity)| (price, quantity))
        .collect();
    let new: BTreeMap<_, _> = new_levels
        .iter()
        .map(|(price, quantity)| (price, quantity))
        .collect();
    let mut delta = Vec::new();
    for (price, _) in old_levels {
        if !new.contains_key(price) {
            delta.push(removed_level(price));
        }
    }
    for level @ (price, quantity) in new_levels {
        if old.get(price).is_none_or(|previous| *previous != quantity) {
            delta.push(contract_level(level));
        }
    }
    delta
}

fn removed_level(price: &WireDecimal) -> v1::DepthLevel {
    v1::DepthLevel {
        price: Some(price.as_wire().clone()),
        quantity: Some(WireDecimal::default().as_wire().clone()),
        source_sequence: None,
    }
}

fn validate_checksum(
    book: &OrderBook<WireDecimal, WireDecimal>,
    bid_digits: &BTreeMap<WireDecimal, (String, String)>,
    ask_digits: &BTreeMap<WireDecimal, (String, String)>,
    expected: u32,
    scratch: &mut ChecksumScratch,
) -> Result<(), VenueDecodeError> {
    scratch.input.clear();
    scratch.input.reserve(CHECKSUM_INPUT_BOUND);
    for (price, _) in book.top_ask_levels(CHECKSUM_DEPTH) {
        let (price_digits, qty_digits) =
            ask_digits
                .get(price)
                .ok_or(VenueDecodeError::MalformedFrame(
                    "ask level missing checksum digits",
                ))?;
        scratch.input.push_str(price_digits);
        scratch.input.push_str(qty_digits);
    }
    for (price, _) in book.top_bid_levels(CHECKSUM_DEPTH) {
        let (price_digits, qty_digits) =
            bid_digits
                .get(price)
                .ok_or(VenueDecodeError::MalformedFrame(
                    "bid level missing checksum digits",
                ))?;
        scratch.input.push_str(price_digits);
        scratch.input.push_str(qty_digits);
    }
    let actual = crc32fast::hash(scratch.input.as_bytes());
    if actual != expected {
        return Err(VenueDecodeError::IntegrityCheckFailed {
            check: "kraken_spot_book_crc32",
            expected,
            actual,
        });
    }
    Ok(())
}

fn optional_decimal_strict(
    object: &RawFields<'_>,
    name: &'static str,
) -> Result<Option<v1::ExactDecimal>, VenueDecodeError> {
    match object.get(name) {
        None => Ok(None),
        Some(value) if value.get() == "null" => Ok(None),
        Some(_) => optional_decimal(object, name),
    }
}

fn required_u32(object: &RawFields<'_>, name: &'static str) -> Result<u32, VenueDecodeError> {
    u32::try_from(raw_unsigned(object, name)?).map_err(|_| VenueDecodeError::TypeMismatch {
        field: name,
        expected: "unsigned 32-bit integer",
    })
}

fn market_side(value: &str) -> Result<v1::MarketSide, VenueDecodeError> {
    match value {
        "buy" => Ok(v1::MarketSide::Buy),
        "sell" => Ok(v1::MarketSide::Sell),
        _ => Err(VenueDecodeError::MalformedFrame(
            "invalid Kraken market side",
        )),
    }
}

fn rfc3339_timestamp(
    value: &str,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, VenueDecodeError> {
    let parsed = OffsetDateTime::parse(value, &Rfc3339)
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Kraken RFC3339 timestamp"))?;
    let epoch_value = i64::try_from(parsed.unix_timestamp_nanos()).map_err(|_| {
        VenueDecodeError::MalformedFrame("Kraken RFC3339 timestamp exceeds nanoseconds")
    })?;
    Ok(v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Nanoseconds as i32,
        kind: kind as i32,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::format_venue_decimal;

    fn receive() -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: 1_792_695_051_112,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        }
    }

    fn depth_feed(instrument: &v1::InstrumentIdentity, family: v1::EventFamily) -> v1::FeedKey {
        v1::FeedKey {
            instrument: Some(instrument.clone()),
            family: family as i32,
            parameters: Some(depth_parameters(10)),
        }
    }

    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = u32::MAX;
        for byte in bytes {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
        !crc
    }

    /// One checksum component at its catalog precision, with the point and
    /// leading zeros removed, as Kraken's book checksum guide states.
    fn checksum_component(at_precision: &str) -> String {
        at_precision
            .replace('.', "")
            .trim_start_matches('0')
            .to_owned()
    }

    /// A Kraken Spot snapshot whose checksum does not match is still relayed
    /// unchanged, and its delta feeds report a break so a fresh snapshot can
    /// rebuild the ladder.
    #[test]
    fn a_snapshot_that_fails_its_checksum_is_still_relayed() {
        let catalog = std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../corpora/kraken/deterministic/spot-asset-pairs.body"
        ))
        .expect("the synthetic Kraken catalog is readable");
        let instrument = crate::venue_registry::kraken::decode_catalog(
            v1::MarketType::Spot,
            &catalog,
            receive(),
        )
        .expect("the synthetic Kraken catalog decodes")
        .instruments
        .into_iter()
        .find_map(|record| {
            record
                .instrument
                .filter(|instrument| instrument.venue_symbol == "ETHUSDT")
        })
        .expect("the synthetic catalog lists ETHUSDT");
        let feeds = [
            depth_feed(&instrument, v1::EventFamily::DepthDelta),
            depth_feed(&instrument, v1::EventFamily::DepthSnapshot),
        ];
        let mut decoder = KrakenFrameDecoder::default();
        decoder.retain_feeds(&feeds);

        // ETHUSDT states pair_decimals=2 and lot_decimals=8.
        let expected = crc32(
            format!(
                "{}{}{}{}",
                checksum_component("2000.01"),
                checksum_component("2.00000000"),
                checksum_component("2000.00"),
                checksum_component("1.00000000"),
            )
            .as_bytes(),
        );
        let body = format!(
            concat!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"ETH/USDT","#,
                r#""bids":[{{"price":2000.00,"qty":1.00000000}}],"#,
                r#""asks":[{{"price":2000.01,"qty":2.00000000}}],"#,
                r#""checksum":{},"timestamp":"2026-10-22T18:50:48.616108Z"}}]}}"#
            ),
            expected.wrapping_add(1)
        );
        let received_at = receive();
        let frame = RawVenueFrame::new(
            v1::ExiVenue::Kraken,
            v1::MarketType::Spot,
            1,
            &received_at,
            body.as_bytes(),
        )
        .expect("the synthetic Kraken frame is valid");
        let events = decoder
            .decode(frame)
            .expect("a snapshot with a wrong checksum is still relayed");
        assert_eq!(events.len(), 1, "the venue snapshot must be relayed once");
        let payload = events[0]
            .contract()
            .payload
            .as_ref()
            .and_then(|payload| payload.payload.as_ref());
        let Some(v1::normalized_event_payload::Payload::DepthSnapshot(snapshot)) = payload else {
            panic!("the relayed frame must be a depth snapshot");
        };
        let level = |levels: &[v1::DepthLevel], price: &str, quantity: &str| {
            assert_eq!(levels.len(), 1);
            assert_eq!(
                format_venue_decimal(levels[0].price.as_ref().expect("stated price")).unwrap(),
                price
            );
            assert_eq!(
                format_venue_decimal(levels[0].quantity.as_ref().expect("stated quantity"))
                    .unwrap(),
                quantity
            );
        };
        level(&snapshot.bid_levels, "2000", "1");
        level(&snapshot.ask_levels, "2000.01", "2");
        let broken = decoder.take_broken_chains();
        assert_eq!(broken.len(), 1, "the refused ladder reports one delta feed");
        assert_eq!(broken[0].family, v1::EventFamily::DepthDelta as i32);
        assert_eq!(
            broken[0]
                .instrument
                .as_ref()
                .expect("the broken feed names its instrument")
                .venue_symbol,
            "ETHUSDT"
        );
    }

    // Rule: Kraken Spot book checksum hashes the exact formatted digits the
    // server wrote on the `book` channel, even when display precision exceeds
    // AssetPairs `pair_decimals` / `lot_decimals`; a divergent checksum drops
    // the ladder and reports a broken chain.
    // Module/interface: `KrakenFrameDecoder::decode` over synthetic Spot book
    // snapshot and update frames.
    #[test]
    fn checksum_uses_wire_display_precision_even_when_wider_than_catalog_precision() {
        let catalog = std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../corpora/kraken/deterministic/spot-asset-pairs.body"
        ))
        .expect("the synthetic Kraken catalog is readable");
        let instrument = crate::venue_registry::kraken::decode_catalog(
            v1::MarketType::Spot,
            &catalog,
            receive(),
        )
        .expect("the synthetic Kraken catalog decodes")
        .instruments
        .into_iter()
        .find_map(|record| {
            record
                .instrument
                .filter(|instrument| instrument.venue_symbol == "ETHUSDT")
        })
        .expect("the synthetic catalog lists ETHUSDT");
        let feeds = [
            depth_feed(&instrument, v1::EventFamily::DepthDelta),
            depth_feed(&instrument, v1::EventFamily::DepthSnapshot),
        ];
        let mut decoder = KrakenFrameDecoder::default();
        decoder.retain_feeds(&feeds);

        // ETHUSDT's AssetPairs catalog states pair_decimals=2, lot_decimals=8,
        // while this book frame writes 4-decimal prices (wider than catalog)
        // and 6-decimal quantities (narrower than catalog).
        let snapshot_crc = crc32(
            format!(
                "{}{}{}{}",
                checksum_component("2000.0150"),
                checksum_component("2.500000"),
                checksum_component("2000.0020"),
                checksum_component("1.250000"),
            )
            .as_bytes(),
        );
        let snapshot_body = format!(
            concat!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"ETH/USDT","#,
                r#""bids":[{{"price":2000.0020,"qty":1.250000}}],"#,
                r#""asks":[{{"price":2000.0150,"qty":2.500000}}],"#,
                r#""checksum":{},"timestamp":"2026-10-22T18:50:48.616108Z"}}]}}"#
            ),
            snapshot_crc
        );
        let received_at = receive();
        let frame = RawVenueFrame::new(
            v1::ExiVenue::Kraken,
            v1::MarketType::Spot,
            1,
            &received_at,
            snapshot_body.as_bytes(),
        )
        .expect("snapshot frame valid");
        decoder
            .decode(frame)
            .expect("display-precision snapshot decodes");
        assert!(
            decoder.take_broken_chains().is_empty(),
            "matching wire-precision checksum must accept snapshot"
        );

        // Update adds a new ask level and removes the old bid, updating with a
        // new bid at 4-decimal precision.
        let update_crc = crc32(
            format!(
                "{}{}{}{}{}{}",
                checksum_component("2000.0100"),
                checksum_component("0.500000"),
                checksum_component("2000.0150"),
                checksum_component("2.500000"),
                checksum_component("2000.0050"),
                checksum_component("3.000000"),
            )
            .as_bytes(),
        );
        let update_body = format!(
            concat!(
                r#"{{"channel":"book","type":"update","data":[{{"symbol":"ETH/USDT","#,
                r#""bids":[{{"price":2000.0020,"qty":0.000000}},{{"price":2000.0050,"qty":3.000000}}],"#,
                r#""asks":[{{"price":2000.0100,"qty":0.500000}}],"#,
                r#""checksum":{},"timestamp":"2026-10-22T18:50:49.000000Z"}}]}}"#
            ),
            update_crc
        );
        let update_frame = RawVenueFrame::new(
            v1::ExiVenue::Kraken,
            v1::MarketType::Spot,
            1,
            &received_at,
            update_body.as_bytes(),
        )
        .expect("update frame valid");
        decoder
            .decode(update_frame)
            .expect("display-precision update decodes");
        assert!(
            decoder.take_broken_chains().is_empty(),
            "matching wire-precision checksum must accept update"
        );

        // Control: a catalog-precision checksum (re-rendered at 2/8 decimals)
        // disagrees with the wire digits and must drop the ladder.
        let stale_catalog_crc = crc32(
            format!(
                "{}{}{}{}{}{}",
                checksum_component("2000.01"),
                checksum_component("0.50000000"),
                checksum_component("2000.02"),
                checksum_component("2.50000000"),
                checksum_component("2000.01"),
                checksum_component("3.00000000"),
            )
            .as_bytes(),
        );
        let bad_body = format!(
            concat!(
                r#"{{"channel":"book","type":"update","data":[{{"symbol":"ETH/USDT","#,
                r#""bids":[],"asks":[],"#,
                r#""checksum":{},"timestamp":"2026-10-22T18:50:50.000000Z"}}]}}"#
            ),
            stale_catalog_crc
        );
        let bad_frame = RawVenueFrame::new(
            v1::ExiVenue::Kraken,
            v1::MarketType::Spot,
            1,
            &received_at,
            bad_body.as_bytes(),
        )
        .expect("bad frame valid");
        decoder.decode(bad_frame).expect("bad frame still relays");
        assert_eq!(
            decoder.take_broken_chains().len(),
            1,
            "mismatched checksum must drop ladder and report broken chain"
        );
        assert_eq!(raw_checksum_digits("1.0e-5", "price").unwrap(), "10");
        assert_eq!(raw_checksum_digits("0.0024820", "price").unwrap(), "24820");
    }

    fn install_futures_catalog() {
        let catalog = std::fs::read(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../corpora/kraken/deterministic/futures-instruments.body"
        ))
        .expect("the synthetic Kraken Futures catalog is readable");
        crate::venue_registry::kraken::decode_catalog(v1::MarketType::Futures, &catalog, receive())
            .expect("the synthetic Kraken Futures catalog decodes");
    }

    fn decode_futures_trade_frame(
        decoder: &mut KrakenFrameDecoder,
        trade_type: &str,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        let body = serde_json::to_string(&serde_json::json!({
            "feed": "trade",
            "product_id": "PF_ETHUSD",
            "uid": "trade-1",
            "side": "buy",
            "type": trade_type,
            "time": 1_700_000_000_000_i64,
            "qty": 0.02,
            "price": 1900,
            "seq": 2,
        }))
        .expect("the synthetic Futures trade frame serializes");
        let received_at = receive();
        let frame = RawVenueFrame::new(
            v1::ExiVenue::Kraken,
            v1::MarketType::Futures,
            1,
            &received_at,
            body.as_bytes(),
        )
        .expect("the synthetic Futures trade frame is valid");
        decoder.decode(frame)
    }

    fn event_families(events: &[UnsequencedMarketEvent]) -> Vec<v1::EventFamily> {
        events
            .iter()
            .map(|event| {
                v1::EventFamily::try_from(
                    event
                        .contract()
                        .feed_key
                        .as_ref()
                        .expect("a decoded event names its feed")
                        .family,
                )
                .expect("a decoded event names a known family")
            })
            .collect()
    }

    #[test]
    fn futures_trade_types_emit_trade_and_liquidation_only_for_liquidation_types() {
        install_futures_catalog();
        for (trade_type, expected) in [
            ("fill", vec![v1::EventFamily::Trade]),
            ("block", vec![v1::EventFamily::Trade]),
            (
                "liquidation",
                vec![v1::EventFamily::Trade, v1::EventFamily::Liquidation],
            ),
            (
                "partialLiquidation",
                vec![v1::EventFamily::Trade, v1::EventFamily::Liquidation],
            ),
            (
                "termination",
                vec![v1::EventFamily::Trade, v1::EventFamily::Liquidation],
            ),
        ] {
            let mut decoder = KrakenFrameDecoder::default();
            let events = decode_futures_trade_frame(&mut decoder, trade_type)
                .unwrap_or_else(|error| panic!("{trade_type} decodes: {error}"));
            assert_eq!(event_families(&events), expected, "{trade_type}");
        }
    }

    #[test]
    fn unrecognized_futures_trade_types_are_refused() {
        install_futures_catalog();
        for trade_type in [
            "assignment",
            "unwind",
            "fill\nliquidation",
            "bad\x01type",
            &"x".repeat(80),
        ] {
            let mut decoder = KrakenFrameDecoder::default();
            assert!(
                matches!(
                    decode_futures_trade_frame(&mut decoder, trade_type),
                    Err(VenueDecodeError::MalformedFrame(
                        "invalid Kraken Futures trade type"
                    ))
                ),
                "unrecognized type {trade_type:?} is refused"
            );
        }
        // A burst on one decoder is refused every time, not only while a
        // warning for it is admitted.
        let mut decoder = KrakenFrameDecoder::default();
        for _ in 0..5 {
            assert!(matches!(
                decode_futures_trade_frame(&mut decoder, "assignment"),
                Err(VenueDecodeError::MalformedFrame(
                    "invalid Kraken Futures trade type"
                ))
            ));
        }
    }

    #[test]
    fn decode_arms_trade_type_throttle_only_for_unrecognized_types() {
        install_futures_catalog();

        // A recognized type decodes without touching the throttle: a probe
        // inside the interval still admits, as on a fresh throttle.
        let mut decoder = KrakenFrameDecoder::default();
        let events = decode_futures_trade_frame(&mut decoder, "fill")
            .expect("a recognized Futures trade type decodes");
        assert_eq!(event_families(&events), vec![v1::EventFamily::Trade]);
        assert_eq!(
            decoder.trade_type_log.admit_at(1_000),
            Some(0),
            "a recognized type does not arm the unrecognized-type warning throttle"
        );

        // A burst through the real decode path arms the decoder's throttle on
        // the first unrecognized frame and suppresses the rest, even though
        // every frame is still refused.
        let mut decoder = KrakenFrameDecoder::default();
        for _ in 0..5 {
            assert!(matches!(
                decode_futures_trade_frame(&mut decoder, "assignment"),
                Err(VenueDecodeError::MalformedFrame(
                    "invalid Kraken Futures trade type"
                ))
            ));
        }
        assert_eq!(
            decoder.trade_type_log.admit_at(u64::MAX),
            Some(4),
            "the first unrecognized frame arms the throttle and the next four are suppressed"
        );
    }

    #[test]
    fn bounded_ascii_preview_neutralizes_unsafe_and_overlong_input() {
        assert_eq!(bounded_ascii_preview(""), ("".to_owned(), false));
        assert_eq!(
            bounded_ascii_preview("fill block-1"),
            ("fill block-1".to_owned(), false)
        );
        assert_eq!(
            bounded_ascii_preview("bad\ntype\t\x01\x7f"),
            ("bad?type???".to_owned(), false)
        );
        assert_eq!(
            bounded_ascii_preview("caf\u{e9}-\u{2713}"),
            ("caf?-?".to_owned(), false)
        );
        assert_eq!(
            bounded_ascii_preview(&"x".repeat(BOUNDED_PREVIEW_LIMIT)),
            ("x".repeat(BOUNDED_PREVIEW_LIMIT), false)
        );
        assert_eq!(
            bounded_ascii_preview(&"x".repeat(BOUNDED_PREVIEW_LIMIT + 1)),
            ("x".repeat(BOUNDED_PREVIEW_LIMIT), true)
        );
        // A multi-byte character at the limit is replaced, not split.
        let at_limit = format!("{} \u{e9}tail", "a".repeat(BOUNDED_PREVIEW_LIMIT - 2));
        assert_eq!(
            bounded_ascii_preview(&at_limit),
            (format!("{} ?", "a".repeat(BOUNDED_PREVIEW_LIMIT - 2)), true)
        );
    }

    #[test]
    fn unrecognized_trade_type_warning_is_throttled() {
        let throttle = LogThrottle::new(FUTURES_TRADE_TYPE_LOG_INTERVAL_MILLIS);
        assert_eq!(
            warn_unrecognized_futures_trade_type_at(&throttle, "PF_ETHUSD", "unwind", 1_000),
            Some(0)
        );
        assert_eq!(
            warn_unrecognized_futures_trade_type_at(&throttle, "PF_ETHUSD", "unwind", 1_001),
            None
        );
        assert_eq!(
            warn_unrecognized_futures_trade_type_at(&throttle, "PF_ETHUSD", "unwind", 30_999),
            None
        );
        assert_eq!(
            warn_unrecognized_futures_trade_type_at(&throttle, "PF_ETHUSD", "unwind", 31_000),
            Some(2),
            "the next warning reports the two it suppressed"
        );
        assert_eq!(
            warn_unrecognized_futures_trade_type_at(&throttle, "PF_ETHUSD", "unwind", 31_001),
            None
        );
        assert_eq!(
            warn_unrecognized_futures_trade_type_at(&throttle, "PF_ETHUSD", "unwind", 61_000),
            Some(1)
        );
    }
}
