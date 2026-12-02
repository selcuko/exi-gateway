//! Canonical FeedId identity for policy and API surfaces.
//!
//! `feed://<venue>/<market>/<VENUE_SYMBOL>/<family>[?depth_levels=N][&interval=S][&agg_ns=N][&snap_ns=N]`
//!
//! Parameters are emitted in fixed key order and cadences are normalized to
//! nanoseconds, so one feed has exactly one FeedId string. `format` after
//! `parse` reproduces the input byte for byte; `parse` after `format` returns
//! the key with both cadences expressed in nanoseconds.
//!
//! FeedId is the canonical identity of a feed wherever one is named: in
//! requests, policies and stored data.

use crate::v1;
use crate::validation::{is_venue_symbol, ContractValidationError, ValidateContract};
use std::error::Error;
use std::fmt::{self, Write as _};

const SCHEME: &str = "feed://";
const INSTRUMENT_SCHEME: &str = "instrument://";
/// Decimal digits of `u32::MAX` and `u64::MAX`.
const U32_MAX_DIGITS: usize = 10;
const U64_MAX_DIGITS: usize = 20;

/// FeedId format or parse failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedIdError {
    MissingField {
        field: &'static str,
    },
    InvalidEnum {
        field: &'static str,
        value: i32,
    },
    InvalidFormat {
        field: &'static str,
    },
    /// A cadence is non-positive or overflows the nanosecond representation.
    CadenceNotRepresentable {
        field: &'static str,
    },
    UnknownParameter {
        key: String,
    },
    DuplicateParameter {
        key: String,
    },
    InvalidContract {
        source: ContractValidationError,
    },
}

impl fmt::Display for FeedIdError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingField { field } => write!(formatter, "feed id is missing {field}"),
            Self::InvalidEnum { field, value } => {
                write!(formatter, "invalid enum value {value} for feed id {field}")
            }
            Self::InvalidFormat { field } => write!(formatter, "invalid feed id {field}"),
            Self::CadenceNotRepresentable { field } => {
                write!(
                    formatter,
                    "feed id {field} is not representable in nanoseconds"
                )
            }
            Self::UnknownParameter { key } => write!(formatter, "unknown feed id parameter {key}"),
            Self::DuplicateParameter { key } => {
                write!(formatter, "repeated feed id parameter {key}")
            }
            Self::InvalidContract { source } => write!(formatter, "invalid feed key: {source}"),
        }
    }
}

impl Error for FeedIdError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidContract { source } => Some(source),
            _ => None,
        }
    }
}

/// Lowercase wire-suffix name for one event family.
#[must_use]
pub const fn family_name(family: v1::EventFamily) -> &'static str {
    match family {
        v1::EventFamily::Trade => "trade",
        v1::EventFamily::Bbo => "bbo",
        v1::EventFamily::DepthDelta => "depth_delta",
        v1::EventFamily::DepthSnapshot => "depth_snapshot",
        v1::EventFamily::MarkPrice => "mark_price",
        v1::EventFamily::IndexPrice => "index_price",
        v1::EventFamily::FundingRate => "funding_rate",
        v1::EventFamily::OpenInterest => "open_interest",
        v1::EventFamily::Liquidation => "liquidation",
        v1::EventFamily::TakerVolume => "taker_volume",
        v1::EventFamily::LongShortRatio => "long_short_ratio",
        v1::EventFamily::TickerStats => "ticker_stats",
        v1::EventFamily::OiHistory => "oi_history",
        v1::EventFamily::TopTraderRatio => "top_trader_ratio",
        v1::EventFamily::Kline => "kline",
        v1::EventFamily::Unspecified => "",
    }
}

/// Resolve a lowercase family name back to its enum, rejecting unspecified.
#[must_use]
pub fn parse_family_name(name: &str) -> Option<v1::EventFamily> {
    ALL_FAMILIES
        .iter()
        .copied()
        .find(|family| family_name(*family) == name)
}

const ALL_FAMILIES: [v1::EventFamily; 15] = [
    v1::EventFamily::Trade,
    v1::EventFamily::Bbo,
    v1::EventFamily::DepthDelta,
    v1::EventFamily::DepthSnapshot,
    v1::EventFamily::MarkPrice,
    v1::EventFamily::IndexPrice,
    v1::EventFamily::FundingRate,
    v1::EventFamily::OpenInterest,
    v1::EventFamily::Liquidation,
    v1::EventFamily::TakerVolume,
    v1::EventFamily::LongShortRatio,
    v1::EventFamily::TickerStats,
    v1::EventFamily::OiHistory,
    v1::EventFamily::TopTraderRatio,
    v1::EventFamily::Kline,
];

/// Resolve a lowercase venue name back to its enum, rejecting unspecified.
#[must_use]
pub fn parse_venue_name(name: &str) -> Option<v1::ExiVenue> {
    match name {
        "binance" => Some(v1::ExiVenue::Binance),
        "bybit" => Some(v1::ExiVenue::Bybit),
        "mexc" => Some(v1::ExiVenue::Mexc),
        "okx" => Some(v1::ExiVenue::Okx),
        "kraken" => Some(v1::ExiVenue::Kraken),
        "kucoin" => Some(v1::ExiVenue::Kucoin),
        "coinbase" => Some(v1::ExiVenue::Coinbase),
        "gateio" => Some(v1::ExiVenue::Gateio),
        _ => None,
    }
}

/// Resolve a lowercase market name back to its enum, rejecting unspecified.
#[must_use]
pub fn parse_market_name(name: &str) -> Option<v1::MarketType> {
    match name {
        "spot" => Some(v1::MarketType::Spot),
        "futures" => Some(v1::MarketType::Futures),
        _ => None,
    }
}

/// Lowercase venue label, empty when unspecified.
///
/// Shared by canonical instrument-ID/FeedId formatting and validation.
#[must_use]
pub const fn venue_label(venue: v1::ExiVenue) -> &'static str {
    match venue {
        v1::ExiVenue::Binance => "binance",
        v1::ExiVenue::Bybit => "bybit",
        v1::ExiVenue::Mexc => "mexc",
        v1::ExiVenue::Okx => "okx",
        v1::ExiVenue::Kraken => "kraken",
        v1::ExiVenue::Kucoin => "kucoin",
        v1::ExiVenue::Coinbase => "coinbase",
        v1::ExiVenue::Gateio => "gateio",
        v1::ExiVenue::Unspecified => "",
    }
}

/// Lowercase market label, empty when unspecified.
#[must_use]
pub const fn market_label(market_type: v1::MarketType) -> &'static str {
    match market_type {
        v1::MarketType::Spot => "spot",
        v1::MarketType::Futures => "futures",
        v1::MarketType::Unspecified => "",
    }
}

/// Canonical `instrument_id` for one venue/market/symbol triple.
#[must_use]
pub fn format_instrument_id(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    venue_symbol: &str,
) -> String {
    format!(
        "{INSTRUMENT_SCHEME}{}/{}/{venue_symbol}",
        venue_label(venue),
        market_label(market_type)
    )
}

/// Whether `instrument_id` equals [`format_instrument_id`] of the triple,
/// compared piece by piece so validation builds no string.
pub(crate) fn is_instrument_id(
    instrument_id: &str,
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    venue_symbol: &str,
) -> bool {
    instrument_id
        .strip_prefix(INSTRUMENT_SCHEME)
        .and_then(|rest| rest.strip_prefix(venue_label(venue)))
        .and_then(|rest| rest.strip_prefix('/'))
        .and_then(|rest| rest.strip_prefix(market_label(market_type)))
        .and_then(|rest| rest.strip_prefix('/'))
        == Some(venue_symbol)
}

/// Render one feed key as its canonical FeedId string.
pub fn format_feed_id(key: &v1::FeedKey) -> Result<String, FeedIdError> {
    key.validate_contract()
        .map_err(|source| FeedIdError::InvalidContract { source })?;
    let instrument = key.instrument.as_ref().ok_or(FeedIdError::MissingField {
        field: "instrument",
    })?;
    let venue = venue_label(known_venue(instrument.venue)?);
    let market = market_label(known_market(instrument.market_type)?);
    let family = family_name(known_family(key.family)?);
    let symbol = instrument.venue_symbol.as_str();
    if !is_venue_symbol(symbol) {
        return Err(FeedIdError::InvalidFormat {
            field: "venue_symbol",
        });
    }
    let parameters = key.parameters.as_ref().ok_or(FeedIdError::MissingField {
        field: "parameters",
    })?;
    if parameters.depth_levels == Some(0) {
        return Err(FeedIdError::InvalidFormat {
            field: "depth_levels",
        });
    }
    if parameters
        .interval
        .as_deref()
        .is_some_and(|interval| !is_interval(interval))
    {
        return Err(FeedIdError::InvalidFormat { field: "interval" });
    }
    let aggregation_ns = parameters
        .aggregation_cadence
        .as_ref()
        .map(|cadence| cadence_nanoseconds("aggregation_cadence", cadence))
        .transpose()?;
    let snapshot_ns = parameters
        .snapshot_cadence
        .as_ref()
        .map(|cadence| cadence_nanoseconds("snapshot_cadence", cadence))
        .transpose()?;
    let native_full = parameters.depth_extent == Some(v1::DepthExtent::NativeFull as i32);

    // One allocation: the path is exact and each number has room for its
    // widest value.
    let mut rendered = String::with_capacity(
        SCHEME.len()
            + venue.len()
            + market.len()
            + symbol.len()
            + family.len()
            + 3
            + parameters
                .depth_levels
                .map_or(0, |_| "?depth_levels=".len() + U32_MAX_DIGITS)
            + parameters
                .interval
                .as_ref()
                .map_or(0, |interval| "&interval=".len() + interval.len())
            + aggregation_ns.map_or(0, |_| "&agg_ns=".len() + U64_MAX_DIGITS)
            + snapshot_ns.map_or(0, |_| "&snap_ns=".len() + U64_MAX_DIGITS)
            + if native_full {
                "&depth_extent=native_full".len()
            } else {
                0
            },
    );
    for piece in [SCHEME, venue, "/", market, "/", symbol, "/", family] {
        rendered.push_str(piece);
    }
    let mut separator = '?';
    let mut parameter = |rendered: &mut String, name: &str, value: &dyn fmt::Display| {
        rendered.push(separator);
        separator = '&';
        write!(rendered, "{name}={value}").expect("writing to a String cannot fail");
    };
    if let Some(depth_levels) = parameters.depth_levels {
        parameter(&mut rendered, "depth_levels", &depth_levels);
    }
    if let Some(interval) = &parameters.interval {
        parameter(&mut rendered, "interval", interval);
    }
    if let Some(nanoseconds) = aggregation_ns {
        parameter(&mut rendered, "agg_ns", &nanoseconds);
    }
    if let Some(nanoseconds) = snapshot_ns {
        parameter(&mut rendered, "snap_ns", &nanoseconds);
    }
    if native_full {
        parameter(&mut rendered, "depth_extent", &"native_full");
    }
    Ok(rendered)
}

/// Parse a canonical FeedId string back into a feed key.
pub fn parse_feed_id(value: &str) -> Result<v1::FeedKey, FeedIdError> {
    let remainder = value
        .strip_prefix(SCHEME)
        .ok_or(FeedIdError::InvalidFormat { field: "scheme" })?;
    let (path, query) = match remainder.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (remainder, None),
    };
    let mut segments = path.split('/');
    let (Some(venue), Some(market), Some(symbol), Some(family), None) = (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) else {
        return Err(FeedIdError::InvalidFormat { field: "path" });
    };
    let venue = parse_venue_name(venue).ok_or(FeedIdError::InvalidFormat { field: "venue" })?;
    let market_type =
        parse_market_name(market).ok_or(FeedIdError::InvalidFormat { field: "market" })?;
    if !is_venue_symbol(symbol) {
        return Err(FeedIdError::InvalidFormat {
            field: "venue_symbol",
        });
    }
    let family = parse_family_name(family).ok_or(FeedIdError::InvalidFormat { field: "family" })?;

    let mut parameters = v1::FeedParameters::default();
    for pair in query.into_iter().flat_map(|query| query.split('&')) {
        let (key, raw) = pair
            .split_once('=')
            .ok_or(FeedIdError::InvalidFormat { field: "parameter" })?;
        match key {
            "depth_levels" => {
                reject_repeat(key, parameters.depth_levels.is_some())?;
                let depth_levels = raw.parse::<u32>().map_err(|_| FeedIdError::InvalidFormat {
                    field: "depth_levels",
                })?;
                if depth_levels == 0 {
                    return Err(FeedIdError::InvalidFormat {
                        field: "depth_levels",
                    });
                }
                parameters.depth_levels = Some(depth_levels);
            }
            "depth_extent" => {
                reject_repeat(key, parameters.depth_extent.is_some())?;
                if raw != "native_full" {
                    return Err(FeedIdError::InvalidFormat {
                        field: "depth_extent",
                    });
                }
                parameters.depth_extent = Some(v1::DepthExtent::NativeFull as i32);
            }
            "interval" => {
                reject_repeat(key, parameters.interval.is_some())?;
                if !is_interval(raw) {
                    return Err(FeedIdError::InvalidFormat { field: "interval" });
                }
                parameters.interval = Some(raw.to_owned());
            }
            "agg_ns" => {
                reject_repeat(key, parameters.aggregation_cadence.is_some())?;
                parameters.aggregation_cadence = Some(nanosecond_duration("agg_ns", raw)?);
            }
            "snap_ns" => {
                reject_repeat(key, parameters.snapshot_cadence.is_some())?;
                parameters.snapshot_cadence = Some(nanosecond_duration("snap_ns", raw)?);
            }
            other => {
                return Err(FeedIdError::UnknownParameter {
                    key: other.to_owned(),
                });
            }
        }
    }

    let key = v1::FeedKey {
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format_instrument_id(venue, market_type, symbol),
            venue: venue as i32,
            market_type: market_type as i32,
            venue_symbol: symbol.to_owned(),
        }),
        family: family as i32,
        parameters: Some(parameters),
    };
    key.validate_contract()
        .map_err(|source| FeedIdError::InvalidContract { source })?;
    if format_feed_id(&key)? != value {
        return Err(FeedIdError::InvalidFormat {
            field: "canonical_form",
        });
    }
    Ok(key)
}

/// Convert a self-describing cadence to nanoseconds, exact or error.
fn cadence_nanoseconds(field: &'static str, cadence: &v1::Duration) -> Result<u64, FeedIdError> {
    let unit = v1::TimeUnit::try_from(cadence.unit).map_err(|_| FeedIdError::InvalidEnum {
        field: "cadence.unit",
        value: cadence.unit,
    })?;
    let multiplier: u64 = match unit {
        v1::TimeUnit::Nanoseconds => 1,
        v1::TimeUnit::Microseconds => 1_000,
        v1::TimeUnit::Milliseconds => 1_000_000,
        v1::TimeUnit::Seconds => 1_000_000_000,
        v1::TimeUnit::Unspecified => {
            return Err(FeedIdError::InvalidEnum {
                field: "cadence.unit",
                value: cadence.unit,
            });
        }
    };
    cadence
        .duration_value
        .checked_mul(multiplier)
        .filter(|nanoseconds| *nanoseconds > 0)
        .ok_or(FeedIdError::CadenceNotRepresentable { field })
}

fn nanosecond_duration(field: &'static str, raw: &str) -> Result<v1::Duration, FeedIdError> {
    let duration_value = raw
        .parse::<u64>()
        .ok()
        .filter(|value| *value > 0)
        .ok_or(FeedIdError::CadenceNotRepresentable { field })?;
    Ok(v1::Duration {
        duration_value,
        unit: v1::TimeUnit::Nanoseconds as i32,
    })
}

fn reject_repeat(key: &str, seen: bool) -> Result<(), FeedIdError> {
    if seen {
        return Err(FeedIdError::DuplicateParameter {
            key: key.to_owned(),
        });
    }
    Ok(())
}

fn known_venue(value: i32) -> Result<v1::ExiVenue, FeedIdError> {
    match v1::ExiVenue::try_from(value) {
        Ok(v1::ExiVenue::Unspecified) | Err(_) => Err(FeedIdError::InvalidEnum {
            field: "venue",
            value,
        }),
        Ok(venue) => Ok(venue),
    }
}

fn known_market(value: i32) -> Result<v1::MarketType, FeedIdError> {
    match v1::MarketType::try_from(value) {
        Ok(v1::MarketType::Unspecified) | Err(_) => Err(FeedIdError::InvalidEnum {
            field: "market_type",
            value,
        }),
        Ok(market_type) => Ok(market_type),
    }
}

fn known_family(value: i32) -> Result<v1::EventFamily, FeedIdError> {
    match v1::EventFamily::try_from(value) {
        Ok(v1::EventFamily::Unspecified) | Err(_) => Err(FeedIdError::InvalidEnum {
            field: "family",
            value,
        }),
        Ok(family) => Ok(family),
    }
}

/// Intervals are venue tokens such as `1m`; restricting them to alphanumerics
/// keeps the FeedId unambiguous without percent-encoding.
fn is_interval(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_alphanumeric())
}
