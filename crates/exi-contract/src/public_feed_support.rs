//! Pure public-feed parameter admission shared by EXI and its consumers.
//!
//! Catalog/capability availability is live EXI state. This contract package
//! owns the deterministic venue/market/family matrix and transport parameter
//! shapes, so a consumer can reject a whole candidate without opening an owner
//! session or mutating demand.

use crate::public_matrix::PublicFamilySupport;
use crate::v1;
use crate::{ContractValidationError, ValidateContract};
use std::error::Error;
use std::fmt;

pub const BINANCE_DIFF_DEPTH_LEVELS: u32 = 1_000;
/// The REST seed is fetched exactly as deep as the diff stream it bootstraps.
pub const BINANCE_REST_DEPTH_SEED_LEVELS: u32 = BINANCE_DIFF_DEPTH_LEVELS;
/// Binance spot's deepest REST seed; futures stops at 1,000.
pub const BINANCE_SPOT_DEEP_DEPTH_LEVELS: u32 = 5_000;
pub const BYBIT_ORDERBOOK_DEPTH_LEVELS: u32 = 50;
/// Bybit's deepest `orderbook` channel on spot and futures.
pub const BYBIT_DEEP_ORDERBOOK_DEPTH_LEVELS: u32 = 1_000;
pub const MEXC_ORDERBOOK_DEPTH_LEVELS: u32 = 20;
pub const GATE_ORDERBOOK_DEPTH_LEVELS: u32 = 100;
/// MEXC's REST depth seeds at the depth the venue answers (2026-09-26): spot
/// documents 5,000 but returns 2,000, and a seed deeper than the answer would
/// read as a complete book.
pub const MEXC_SPOT_REST_DEPTH_SEED_LEVELS: u32 = 2_000;
pub const MEXC_FUTURES_REST_DEPTH_SEED_LEVELS: u32 = 1_500;

const BINANCE_SPOT_DIFF_DEPTH_VARIANTS: [u32; 2] =
    [BINANCE_DIFF_DEPTH_LEVELS, BINANCE_SPOT_DEEP_DEPTH_LEVELS];
const BINANCE_FUTURES_DIFF_DEPTH_VARIANTS: [u32; 1] = [BINANCE_DIFF_DEPTH_LEVELS];
const BINANCE_SPOT_SNAPSHOT_DEPTH_VARIANTS: [u32; 5] = [
    5,
    10,
    20,
    BINANCE_REST_DEPTH_SEED_LEVELS,
    BINANCE_SPOT_DEEP_DEPTH_LEVELS,
];
const BINANCE_FUTURES_SNAPSHOT_DEPTH_VARIANTS: [u32; 4] =
    [5, 10, 20, BINANCE_REST_DEPTH_SEED_LEVELS];
const BYBIT_DEPTH_VARIANTS: [u32; 2] = [
    BYBIT_ORDERBOOK_DEPTH_LEVELS,
    BYBIT_DEEP_ORDERBOOK_DEPTH_LEVELS,
];
const MEXC_SPOT_DEPTH_VARIANTS: [u32; 2] = [
    MEXC_ORDERBOOK_DEPTH_LEVELS,
    MEXC_SPOT_REST_DEPTH_SEED_LEVELS,
];
const MEXC_FUTURES_DEPTH_VARIANTS: [u32; 2] = [
    MEXC_ORDERBOOK_DEPTH_LEVELS,
    MEXC_FUTURES_REST_DEPTH_SEED_LEVELS,
];
const OKX_DEPTH_VARIANTS: [u32; 1] = [400];
const KRAKEN_SPOT_DEPTH_VARIANTS: [u32; 2] = [100, 1_000];
const KUCOIN_SPOT_DEPTH_VARIANTS: [u32; 1] = [100];
const KUCOIN_FUTURES_DEPTH_VARIANTS: [u32; 1] = [1_000];
const GATE_DEPTH_VARIANTS: [u32; 1] = [GATE_ORDERBOOK_DEPTH_LEVELS];
const NO_DEPTH_VARIANTS: [u32; 0] = [];

const BINANCE_KLINE_INTERVALS: [&str; 15] = [
    "1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", "3d", "1w", "1M",
];
const BYBIT_KLINE_INTERVALS: [(&str, &str); 11] = [
    ("1m", "1"),
    ("3m", "3"),
    ("5m", "5"),
    ("15m", "15"),
    ("30m", "30"),
    ("1h", "60"),
    ("2h", "120"),
    ("4h", "240"),
    ("6h", "360"),
    ("12h", "720"),
    ("1d", "D"),
];
// The MEXC stream interval vocabulary. These tokens are the websocket and
// futures-REST names, and they are what `canonical_mexc_kline_interval` decodes.
// MEXC spot's historical reader publishes a different vocabulary and no `8h`.
const MEXC_KLINE_INTERVALS: [(&str, &str); 10] = [
    ("1m", "Min1"),
    ("5m", "Min5"),
    ("15m", "Min15"),
    ("30m", "Min30"),
    ("1h", "Min60"),
    ("4h", "Hour4"),
    ("8h", "Hour8"),
    ("1d", "Day1"),
    ("1w", "Week1"),
    ("1M", "Month1"),
];
// MEXC spot's historical reader publishes no `8h`, so confirmation cannot
// follow the streamed `Hour8` interval. Weekly history is admitted: calendar
// week alignment belongs to the venue adapter, which uses MEXC's Monday open.
const MEXC_SPOT_KLINE_INTERVALS: [(&str, &str); 9] = [
    ("1m", "Min1"),
    ("5m", "Min5"),
    ("15m", "Min15"),
    ("30m", "Min30"),
    ("1h", "Min60"),
    ("4h", "Hour4"),
    ("1d", "Day1"),
    ("1w", "Week1"),
    ("1M", "Month1"),
];
const OKX_KLINE_INTERVALS: [(&str, &str); 11] = [
    ("1m", "candle1m"),
    ("3m", "candle3m"),
    ("5m", "candle5m"),
    ("15m", "candle15m"),
    ("30m", "candle30m"),
    ("1h", "candle1H"),
    ("2h", "candle2H"),
    ("4h", "candle4H"),
    ("6h", "candle6Hutc"),
    ("12h", "candle12Hutc"),
    ("1d", "candle1Dutc"),
];
const KRAKEN_SPOT_KLINE_INTERVALS: [(&str, &str); 9] = [
    ("1m", "1"),
    ("5m", "5"),
    ("15m", "15"),
    ("30m", "30"),
    ("1h", "60"),
    ("4h", "240"),
    ("1d", "1440"),
    ("1w", "10080"),
    ("15d", "21600"),
];
const KRAKEN_FUTURES_KLINE_INTERVALS: [(&str, &str); 8] = [
    ("1m", "1m"),
    ("5m", "5m"),
    ("15m", "15m"),
    ("30m", "30m"),
    ("1h", "1h"),
    ("4h", "4h"),
    ("12h", "12h"),
    ("1d", "1d"),
];
const KUCOIN_SPOT_KLINE_INTERVALS: [(&str, &str); 13] = [
    ("1m", "1min"),
    ("3m", "3min"),
    ("5m", "5min"),
    ("15m", "15min"),
    ("30m", "30min"),
    ("1h", "1hour"),
    ("2h", "2hour"),
    ("4h", "4hour"),
    ("6h", "6hour"),
    ("8h", "8hour"),
    ("12h", "12hour"),
    ("1d", "1day"),
    ("1w", "1week"),
];
const KUCOIN_FUTURES_KLINE_INTERVALS: [(&str, &str); 11] = [
    ("1m", "1min"),
    ("5m", "5min"),
    ("15m", "15min"),
    ("30m", "30min"),
    ("1h", "1hour"),
    ("2h", "2hour"),
    ("4h", "4hour"),
    ("8h", "8hour"),
    ("12h", "12hour"),
    ("1d", "1day"),
    ("1w", "1week"),
];
const COINBASE_SPOT_HISTORY_INTERVALS: [(&str, &str); 9] = [
    ("1m", "ONE_MINUTE"),
    ("5m", "FIVE_MINUTE"),
    ("15m", "FIFTEEN_MINUTE"),
    ("30m", "THIRTY_MINUTE"),
    ("1h", "ONE_HOUR"),
    ("2h", "TWO_HOUR"),
    ("4h", "FOUR_HOUR"),
    ("6h", "SIX_HOUR"),
    ("1d", "ONE_DAY"),
];
const COINBASE_GLOBAL_KLINE_INTERVALS: [(&str, &str); 10] = [
    ("1m", "1"),
    ("3m", "3"),
    ("5m", "5"),
    ("15m", "15"),
    ("30m", "30"),
    ("1h", "60"),
    ("2h", "120"),
    ("6h", "360"),
    ("12h", "720"),
    ("1d", "1D"),
];
const GATE_KLINE_INTERVALS: [(&str, &str); 8] = [
    ("1m", "1m"),
    ("5m", "5m"),
    ("15m", "15m"),
    ("30m", "30m"),
    ("1h", "1h"),
    ("4h", "4h"),
    ("8h", "8h"),
    ("1d", "1d"),
];
const BINANCE_METRIC_INTERVALS: [&str; 9] =
    ["5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d"];
/// Bybit's statistics periods (`5min` … `1d`) under their canonical labels.
const BYBIT_METRIC_INTERVALS: [&str; 6] = ["5m", "15m", "30m", "1h", "4h", "1d"];
/// OKX's instrument statistics periods (`5m` … `1D`) under their canonical labels.
const OKX_METRIC_INTERVALS: [&str; 9] = ["5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d"];
/// Gate's `contract_stats` intervals.
const GATE_METRIC_INTERVALS: [&str; 6] = ["5m", "15m", "30m", "1h", "4h", "1d"];
/// KuCoin UTA open-interest intervals (`5min` … `1day`).
const KUCOIN_METRIC_INTERVALS: [&str; 6] = ["5m", "15m", "30m", "1h", "4h", "1d"];
/// Kraken's market analytics resolutions, from 60 to 604800 seconds.
const KRAKEN_METRIC_INTERVALS: [&str; 9] =
    ["1m", "5m", "15m", "30m", "1h", "4h", "12h", "1d", "1w"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicFeedParameterError {
    InvalidContract(ContractValidationError),
    Unsupported { field: &'static str },
    SourceUnavailable { field: &'static str },
}

/// The transport one admitted depth product is published on. A venue can offer
/// one family at several depths over different transports, so the route belongs
/// to the product, not to the family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepthAcquisition {
    /// Venue WebSocket book channel.
    WebSocket,
    /// Venue REST absolute book, fetched once when a delta chain demands a seed.
    RestSeed,
}

/// The complete deterministic public-feed admission decision. EXI uses the
/// returned transport shape directly; consumers use the same decision without
/// duplicating the venue/market/family matrix.
#[derive(Debug, Clone, PartialEq)]
pub struct PublicFeedAdmission {
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
    support: PublicFamilySupport,
    venue_symbol: String,
    transport_parameters: PublicFeedTransportParameters,
}

/// The complete, resolved parameter set needed by venue transports after a
/// feed has passed deterministic admission. Venue adapters format these
/// values; they do not independently decide which values are supported.
#[derive(Debug, Clone, PartialEq)]
pub struct PublicFeedTransportParameters {
    depth_levels: Option<u32>,
    depth_extent: Option<v1::DepthExtent>,
    depth_acquisition: Option<DepthAcquisition>,
    interval_token: Option<&'static str>,
    snapshot_cadence: Option<v1::Duration>,
}

impl PublicFeedAdmission {
    #[must_use]
    pub const fn venue(&self) -> v1::ExiVenue {
        self.venue
    }

    #[must_use]
    pub const fn market_type(&self) -> v1::MarketType {
        self.market_type
    }

    #[must_use]
    pub const fn family(&self) -> v1::EventFamily {
        self.family
    }

    #[must_use]
    pub const fn support(&self) -> PublicFamilySupport {
        self.support
    }

    #[must_use]
    pub fn venue_symbol(&self) -> &str {
        &self.venue_symbol
    }

    #[must_use]
    pub const fn transport_parameters(&self) -> &PublicFeedTransportParameters {
        &self.transport_parameters
    }
}

impl PublicFeedTransportParameters {
    #[must_use]
    pub const fn depth_extent(&self) -> Option<v1::DepthExtent> {
        self.depth_extent
    }

    #[must_use]
    pub const fn depth_levels(&self) -> Option<u32> {
        self.depth_levels
    }

    #[must_use]
    pub const fn depth_acquisition(&self) -> Option<DepthAcquisition> {
        self.depth_acquisition
    }

    #[must_use]
    pub const fn interval_token(&self) -> Option<&'static str> {
        self.interval_token
    }

    #[must_use]
    pub const fn snapshot_cadence(&self) -> Option<&v1::Duration> {
        self.snapshot_cadence.as_ref()
    }
}

impl fmt::Display for PublicFeedParameterError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidContract(error) => write!(formatter, "invalid feed contract: {error}"),
            Self::Unsupported { field } => {
                write!(formatter, "unsupported public-feed parameter {field}")
            }
            Self::SourceUnavailable { field } => {
                write!(formatter, "public source is unavailable for {field}")
            }
        }
    }
}

impl Error for PublicFeedParameterError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidContract(error) => Some(error),
            Self::Unsupported { .. } | Self::SourceUnavailable { .. } => None,
        }
    }
}

/// Validate the complete deterministic venue/market/family/parameter support
/// decision without reading live state or expressing owner demand. Per-symbol
/// availability and readiness remain the live catalog/capability authority.
pub fn validate_public_feed_parameters(
    feed_key: &v1::FeedKey,
) -> Result<PublicFeedAdmission, PublicFeedParameterError> {
    feed_key
        .validate_contract()
        .map_err(PublicFeedParameterError::InvalidContract)?;
    let instrument = feed_key
        .instrument
        .as_ref()
        .expect("validated FeedKey has an instrument");
    let venue =
        v1::ExiVenue::try_from(instrument.venue).expect("validated FeedKey has a known venue");
    let market_type = v1::MarketType::try_from(instrument.market_type)
        .expect("validated FeedKey has a known market type");
    let family =
        v1::EventFamily::try_from(feed_key.family).expect("validated FeedKey has a known family");
    let support = match crate::public_matrix::inventory_state(venue, market_type, family) {
        crate::public_matrix::PublicFamilyInventoryState::Supported(support) => support,
        crate::public_matrix::PublicFamilyInventoryState::Missing => {
            return Err(PublicFeedParameterError::SourceUnavailable {
                field: "venue_market_family",
            });
        }
        crate::public_matrix::PublicFamilyInventoryState::NotApplicable => {
            return Err(unsupported("venue_market_family"));
        }
    };
    let parameters = feed_key
        .parameters
        .as_ref()
        .expect("validated FeedKey has parameters");

    if parameters.aggregation_cadence.is_some() {
        return Err(unsupported("aggregation_cadence"));
    }
    if parameters.snapshot_cadence.is_some() && !support.rest_supplement {
        return Err(unsupported("snapshot_cadence"));
    }

    let mut depth_levels = None;
    let mut depth_acquisition = None;
    let mut interval_token = None;
    match family {
        v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot => {
            if parameters.depth_extent == Some(v1::DepthExtent::NativeFull as i32) {
                if !public_native_full_depth(venue, market_type, family) {
                    return Err(unsupported("depth_extent"));
                }
                depth_acquisition = Some(DepthAcquisition::WebSocket);
            } else {
                let levels = parameters
                    .depth_levels
                    .expect("validated finite depth feed has levels");
                if !public_depth_level_variants(venue, market_type, family).contains(&levels) {
                    return Err(unsupported("depth_levels"));
                }
                depth_acquisition = public_depth_acquisition(venue, market_type, family, levels);
                depth_levels = Some(levels);
            }
        }
        v1::EventFamily::Kline => {
            let interval = parameters
                .interval
                .as_deref()
                .expect("validated Kline feed has an interval");
            interval_token = match venue {
                v1::ExiVenue::Binance => binance_kline_interval_token(market_type, interval),
                v1::ExiVenue::Bybit => bybit_kline_interval_token(interval),
                v1::ExiVenue::Mexc if market_type == v1::MarketType::Spot => {
                    mapped_interval_token(&MEXC_SPOT_KLINE_INTERVALS, interval)
                }
                v1::ExiVenue::Mexc => mexc_kline_interval_token(interval),
                v1::ExiVenue::Okx => mapped_interval_token(&OKX_KLINE_INTERVALS, interval),
                v1::ExiVenue::Kraken if market_type == v1::MarketType::Spot => {
                    mapped_interval_token(&KRAKEN_SPOT_KLINE_INTERVALS, interval)
                }
                v1::ExiVenue::Kraken => None,
                v1::ExiVenue::Kucoin if market_type == v1::MarketType::Spot => {
                    mapped_interval_token(&KUCOIN_SPOT_KLINE_INTERVALS, interval)
                }
                v1::ExiVenue::Kucoin => {
                    mapped_interval_token(&KUCOIN_FUTURES_KLINE_INTERVALS, interval)
                }
                v1::ExiVenue::Coinbase if market_type == v1::MarketType::Spot => {
                    (interval == "5m").then_some("5m")
                }
                v1::ExiVenue::Coinbase => {
                    mapped_interval_token(&COINBASE_GLOBAL_KLINE_INTERVALS, interval)
                }
                v1::ExiVenue::Gateio => mapped_interval_token(&GATE_KLINE_INTERVALS, interval),
                v1::ExiVenue::Unspecified => None,
            };
            if interval_token.is_none() {
                return Err(unsupported("interval"));
            }
        }
        v1::EventFamily::TakerVolume
        | v1::EventFamily::LongShortRatio
        | v1::EventFamily::OiHistory
        | v1::EventFamily::TopTraderRatio
            if support.rest_supplement =>
        {
            let interval = parameters
                .interval
                .as_deref()
                .expect("validated metric feed has an interval");
            interval_token = public_metric_interval_variants(venue, market_type, family)
                .iter()
                .copied()
                .find(|candidate| *candidate == interval);
            interval_token.ok_or_else(|| unsupported("interval"))?;
        }
        _ => {}
    }
    Ok(PublicFeedAdmission {
        venue,
        market_type,
        family,
        support,
        venue_symbol: instrument.venue_symbol.clone(),
        transport_parameters: PublicFeedTransportParameters {
            depth_extent: parameters
                .depth_extent
                .and_then(|value| v1::DepthExtent::try_from(value).ok()),
            depth_levels,
            depth_acquisition,
            interval_token,
            snapshot_cadence: parameters.snapshot_cadence.clone(),
        },
    })
}

/// The transport that publishes one admitted depth product, or `None` when the
/// venue does not publish that family at that depth.
#[must_use]
pub fn public_depth_acquisition(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
    levels_per_side: u32,
) -> Option<DepthAcquisition> {
    if !public_depth_level_variants(venue, market_type, family).contains(&levels_per_side) {
        return None;
    }
    let rest_seed = family == v1::EventFamily::DepthSnapshot
        && match (venue, market_type) {
            (v1::ExiVenue::Binance, _) => matches!(
                levels_per_side,
                BINANCE_REST_DEPTH_SEED_LEVELS | BINANCE_SPOT_DEEP_DEPTH_LEVELS
            ),
            (v1::ExiVenue::Mexc, v1::MarketType::Spot) => {
                levels_per_side == MEXC_SPOT_REST_DEPTH_SEED_LEVELS
            }
            (v1::ExiVenue::Mexc, v1::MarketType::Futures) => {
                levels_per_side == MEXC_FUTURES_REST_DEPTH_SEED_LEVELS
            }
            (v1::ExiVenue::Kucoin, _) => true,
            (v1::ExiVenue::Gateio, _) => true,
            _ => false,
        };
    Some(if rest_seed {
        DepthAcquisition::RestSeed
    } else {
        DepthAcquisition::WebSocket
    })
}

/// Depth values EXI acquires live for one deterministic public-feed scope.
#[must_use]
pub const fn public_depth_level_variants(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
) -> &'static [u32] {
    match (venue, market_type, family) {
        (v1::ExiVenue::Binance, v1::MarketType::Spot, v1::EventFamily::DepthDelta) => {
            &BINANCE_SPOT_DIFF_DEPTH_VARIANTS
        }
        (v1::ExiVenue::Binance, v1::MarketType::Futures, v1::EventFamily::DepthDelta) => {
            &BINANCE_FUTURES_DIFF_DEPTH_VARIANTS
        }
        (v1::ExiVenue::Binance, v1::MarketType::Spot, v1::EventFamily::DepthSnapshot) => {
            &BINANCE_SPOT_SNAPSHOT_DEPTH_VARIANTS
        }
        (v1::ExiVenue::Binance, v1::MarketType::Futures, v1::EventFamily::DepthSnapshot) => {
            &BINANCE_FUTURES_SNAPSHOT_DEPTH_VARIANTS
        }
        (v1::ExiVenue::Bybit, _, v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot) => {
            &BYBIT_DEPTH_VARIANTS
        }
        (
            v1::ExiVenue::Mexc,
            v1::MarketType::Spot,
            v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot,
        ) => &MEXC_SPOT_DEPTH_VARIANTS,
        (
            v1::ExiVenue::Mexc,
            v1::MarketType::Futures,
            v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot,
        ) => &MEXC_FUTURES_DEPTH_VARIANTS,
        (v1::ExiVenue::Okx, _, v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot) => {
            &OKX_DEPTH_VARIANTS
        }
        (
            v1::ExiVenue::Kraken,
            v1::MarketType::Spot,
            v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot,
        ) => &KRAKEN_SPOT_DEPTH_VARIANTS,
        (
            v1::ExiVenue::Kucoin,
            v1::MarketType::Spot,
            v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot,
        ) => &KUCOIN_SPOT_DEPTH_VARIANTS,
        (
            v1::ExiVenue::Kucoin,
            v1::MarketType::Futures,
            v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot,
        ) => &KUCOIN_FUTURES_DEPTH_VARIANTS,
        (v1::ExiVenue::Gateio, _, v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot) => {
            &GATE_DEPTH_VARIANTS
        }
        _ => &NO_DEPTH_VARIANTS,
    }
}

/// What a venue's native depth sequence numbers, and whether the number
/// identifies an update across connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepthSequenceScope {
    /// The book's own dense sequence, shared by every connection.
    InstrumentSequence,
    /// The book's own dense sequence, numbered on each connection: another
    /// connection can number the same update differently, so the number does
    /// not identify an update across connections.
    ConnectionInstrumentSequence,
    /// One counter over every message of a connection: a book's numbers rise
    /// with gaps, and another connection can number the same update
    /// differently, so the number does not identify an update across
    /// connections.
    ConnectionOrdered,
}

#[must_use]
pub const fn public_depth_sequence_scope(
    venue: v1::ExiVenue,
    market: v1::MarketType,
) -> DepthSequenceScope {
    match (venue, market) {
        (v1::ExiVenue::Coinbase, v1::MarketType::Spot) => DepthSequenceScope::ConnectionOrdered,
        // Kraken states `seq` as the subscription's message sequence number.
        (v1::ExiVenue::Kraken, v1::MarketType::Futures) => {
            DepthSequenceScope::ConnectionInstrumentSequence
        }
        _ => DepthSequenceScope::InstrumentSequence,
    }
}

/// Whether a consumer can carry this depth book from one connection to
/// another by its venue sequence: the book's events carry one, and every
/// connection shares it. Kraken spot's book events carry no venue sequence.
#[must_use]
pub const fn public_depth_book_joins_across_connections(
    venue: v1::ExiVenue,
    market: v1::MarketType,
) -> bool {
    matches!(
        public_depth_sequence_scope(venue, market),
        DepthSequenceScope::InstrumentSequence
    ) && !matches!(
        (venue, market),
        (v1::ExiVenue::Kraken, v1::MarketType::Spot)
    )
}

/// Whether the selected public product publishes all native book levels.
#[must_use]
pub const fn public_native_full_depth(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
) -> bool {
    matches!(
        (venue, market_type, family),
        (
            v1::ExiVenue::Coinbase,
            v1::MarketType::Spot | v1::MarketType::Futures,
            v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot
        ) | (
            v1::ExiVenue::Kraken,
            v1::MarketType::Futures,
            v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot
        )
    )
}

/// Wire-shaped admitted depth per depth family this public scope publishes.
#[must_use]
pub fn admitted_depth_levels(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
) -> Vec<v1::AdmittedDepthLevels> {
    crate::public_matrix::supported_families(venue, market_type)
        .iter()
        .filter(|support| {
            matches!(
                support.family,
                v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot
            )
        })
        .map(|support| v1::AdmittedDepthLevels {
            family: support.family as i32,
            levels_per_side: public_depth_level_variants(venue, market_type, support.family)
                .to_vec(),
            native_full: public_native_full_depth(venue, market_type, support.family),
        })
        .collect()
}

/// Canonical Kline interval labels admitted for one EXI public venue scope.
#[must_use]
pub fn public_kline_interval_variants(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
) -> Vec<&'static str> {
    if market_type == v1::MarketType::Unspecified {
        return Vec::new();
    }
    match venue {
        v1::ExiVenue::Binance => {
            let mut intervals = Vec::with_capacity(
                BINANCE_KLINE_INTERVALS.len() + usize::from(market_type == v1::MarketType::Spot),
            );
            if market_type == v1::MarketType::Spot {
                intervals.push("1s");
            }
            intervals.extend(BINANCE_KLINE_INTERVALS);
            intervals
        }
        v1::ExiVenue::Bybit => BYBIT_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Mexc if market_type == v1::MarketType::Spot => MEXC_SPOT_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Mexc => MEXC_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Okx => OKX_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Kraken if market_type == v1::MarketType::Spot => KRAKEN_SPOT_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Kraken => KRAKEN_FUTURES_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Kucoin if market_type == v1::MarketType::Spot => KUCOIN_SPOT_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Kucoin => KUCOIN_FUTURES_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Coinbase if market_type == v1::MarketType::Spot => vec!["5m"],
        v1::ExiVenue::Coinbase => COINBASE_GLOBAL_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Gateio => GATE_KLINE_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect(),
        v1::ExiVenue::Unspecified => Vec::new(),
    }
}

/// Venue-native bounded-historical token for one canonical Kline interval.
#[must_use]
pub fn historical_kline_interval_token(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    interval: &str,
) -> Option<&'static str> {
    if market_type == v1::MarketType::Unspecified {
        return None;
    }
    match (venue, market_type, interval) {
        (v1::ExiVenue::Coinbase, v1::MarketType::Spot, interval) => {
            mapped_interval_token(&COINBASE_SPOT_HISTORY_INTERVALS, interval)
        }
        (v1::ExiVenue::Coinbase, v1::MarketType::Futures, interval) => {
            mapped_interval_token(&COINBASE_GLOBAL_KLINE_INTERVALS, interval)
        }
        (v1::ExiVenue::Binance, market, interval) => binance_kline_interval_token(market, interval),
        (v1::ExiVenue::Bybit, _, interval) => bybit_kline_interval_token(interval),
        (v1::ExiVenue::Mexc, v1::MarketType::Spot, "1m") => Some("1m"),
        (v1::ExiVenue::Mexc, v1::MarketType::Spot, "5m") => Some("5m"),
        (v1::ExiVenue::Mexc, v1::MarketType::Spot, "15m") => Some("15m"),
        (v1::ExiVenue::Mexc, v1::MarketType::Spot, "30m") => Some("30m"),
        (v1::ExiVenue::Mexc, v1::MarketType::Spot, "1h") => Some("60m"),
        (v1::ExiVenue::Mexc, v1::MarketType::Spot, "4h") => Some("4h"),
        (v1::ExiVenue::Mexc, v1::MarketType::Spot, "1d") => Some("1d"),
        (v1::ExiVenue::Mexc, v1::MarketType::Spot, "1w") => Some("1W"),
        // MEXC spot's historical reader publishes `1M`; the stream vocabulary
        // spells it `Month1`.
        (v1::ExiVenue::Mexc, v1::MarketType::Spot, "1M") => Some("1M"),
        (v1::ExiVenue::Mexc, v1::MarketType::Futures, interval) => {
            mexc_kline_interval_token(interval)
        }
        (v1::ExiVenue::Okx, _, "1m") => Some("1m"),
        (v1::ExiVenue::Okx, _, "3m") => Some("3m"),
        (v1::ExiVenue::Okx, _, "5m") => Some("5m"),
        (v1::ExiVenue::Okx, _, "15m") => Some("15m"),
        (v1::ExiVenue::Okx, _, "30m") => Some("30m"),
        (v1::ExiVenue::Okx, _, "1h") => Some("1H"),
        (v1::ExiVenue::Okx, _, "2h") => Some("2H"),
        (v1::ExiVenue::Okx, _, "4h") => Some("4H"),
        (v1::ExiVenue::Okx, _, "6h") => Some("6Hutc"),
        (v1::ExiVenue::Okx, _, "12h") => Some("12Hutc"),
        (v1::ExiVenue::Okx, _, "1d") => Some("1Dutc"),
        (v1::ExiVenue::Kraken, v1::MarketType::Spot, interval) => {
            mapped_interval_token(&KRAKEN_SPOT_KLINE_INTERVALS, interval)
        }
        (v1::ExiVenue::Kraken, v1::MarketType::Futures, "1m") => Some("1m"),
        (v1::ExiVenue::Kraken, v1::MarketType::Futures, "5m") => Some("5m"),
        (v1::ExiVenue::Kraken, v1::MarketType::Futures, "15m") => Some("15m"),
        (v1::ExiVenue::Kraken, v1::MarketType::Futures, "30m") => Some("30m"),
        (v1::ExiVenue::Kraken, v1::MarketType::Futures, "1h") => Some("1h"),
        (v1::ExiVenue::Kraken, v1::MarketType::Futures, "4h") => Some("4h"),
        (v1::ExiVenue::Kraken, v1::MarketType::Futures, "12h") => Some("12h"),
        (v1::ExiVenue::Kraken, v1::MarketType::Futures, "1d") => Some("1d"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Spot, interval) => {
            mapped_interval_token(&KUCOIN_SPOT_KLINE_INTERVALS, interval)
        }
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "1m") => Some("1"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "5m") => Some("5"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "15m") => Some("15"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "30m") => Some("30"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "1h") => Some("60"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "2h") => Some("120"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "4h") => Some("240"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "8h") => Some("480"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "12h") => Some("720"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "1d") => Some("1440"),
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures, "1w") => Some("10080"),
        (v1::ExiVenue::Gateio, _, interval) => {
            mapped_interval_token(&GATE_KLINE_INTERVALS, interval)
        }
        _ => None,
    }
}

/// Historical intervals come from historical admission, not the live candle set.
#[must_use]
pub fn supported_historical_kline_intervals(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
) -> Vec<&'static str> {
    if venue == v1::ExiVenue::Coinbase && market_type == v1::MarketType::Spot {
        return COINBASE_SPOT_HISTORY_INTERVALS
            .iter()
            .map(|(canonical, _)| *canonical)
            .collect();
    }
    public_kline_interval_variants(venue, market_type)
        .into_iter()
        .filter(|interval| historical_kline_interval_token(venue, market_type, interval).is_some())
        .collect()
}

fn mapped_interval_token(
    intervals: &'static [(&'static str, &'static str)],
    interval: &str,
) -> Option<&'static str> {
    intervals
        .iter()
        .find_map(|(canonical, token)| (*canonical == interval).then_some(*token))
}

/// Canonical interval labels admitted by a public REST metric family.
#[must_use]
pub const fn public_metric_interval_variants(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
) -> &'static [&'static str] {
    if matches!(
        (venue, market_type, family),
        (
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            v1::EventFamily::TakerVolume
                | v1::EventFamily::LongShortRatio
                | v1::EventFamily::OiHistory
                | v1::EventFamily::TopTraderRatio
        )
    ) {
        &BINANCE_METRIC_INTERVALS
    } else if matches!(
        (venue, market_type, family),
        (
            v1::ExiVenue::Bybit,
            v1::MarketType::Futures,
            v1::EventFamily::LongShortRatio | v1::EventFamily::OiHistory
        )
    ) {
        &BYBIT_METRIC_INTERVALS
    } else if matches!(
        (venue, market_type, family),
        (
            v1::ExiVenue::Okx,
            v1::MarketType::Futures,
            v1::EventFamily::TakerVolume
                | v1::EventFamily::LongShortRatio
                | v1::EventFamily::OiHistory
                | v1::EventFamily::TopTraderRatio
        )
    ) {
        &OKX_METRIC_INTERVALS
    } else if matches!(
        (venue, market_type, family),
        (
            v1::ExiVenue::Gateio,
            v1::MarketType::Futures,
            v1::EventFamily::TakerVolume
                | v1::EventFamily::LongShortRatio
                | v1::EventFamily::OiHistory
                | v1::EventFamily::TopTraderRatio
        )
    ) {
        &GATE_METRIC_INTERVALS
    } else if matches!(
        (venue, market_type, family),
        (
            v1::ExiVenue::Kucoin,
            v1::MarketType::Futures,
            v1::EventFamily::OiHistory
        )
    ) {
        &KUCOIN_METRIC_INTERVALS
    } else if matches!(
        (venue, market_type, family),
        (
            v1::ExiVenue::Kraken,
            v1::MarketType::Futures,
            v1::EventFamily::LongShortRatio
        )
    ) {
        &KRAKEN_METRIC_INTERVALS
    } else {
        &[]
    }
}

#[must_use]
pub fn binance_kline_interval_token(
    market_type: v1::MarketType,
    interval: &str,
) -> Option<&'static str> {
    if market_type == v1::MarketType::Spot && interval == "1s" {
        return Some("1s");
    }
    BINANCE_KLINE_INTERVALS
        .iter()
        .copied()
        .find(|candidate| *candidate == interval)
}

#[must_use]
pub fn bybit_kline_interval_token(interval: &str) -> Option<&'static str> {
    BYBIT_KLINE_INTERVALS
        .iter()
        .find_map(|(canonical, token)| (*canonical == interval).then_some(*token))
}

#[must_use]
pub fn canonical_bybit_kline_interval(token: &str) -> Option<&'static str> {
    BYBIT_KLINE_INTERVALS
        .iter()
        .find_map(|(canonical, candidate)| (*candidate == token).then_some(*canonical))
}

#[must_use]
pub fn mexc_kline_interval_token(interval: &str) -> Option<&'static str> {
    MEXC_KLINE_INTERVALS
        .iter()
        .find_map(|(canonical, token)| (*canonical == interval).then_some(*token))
}

#[must_use]
pub fn canonical_mexc_kline_interval(token: &str) -> Option<&'static str> {
    MEXC_KLINE_INTERVALS
        .iter()
        .find_map(|(canonical, candidate)| (*candidate == token).then_some(*canonical))
}

const fn unsupported(field: &'static str) -> PublicFeedParameterError {
    PublicFeedParameterError::Unsupported { field }
}
