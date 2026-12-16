//! Canonical EXI public-family transport inventory.
//!
//! This pure matrix is shared by EXI's runtime/catalog and read-only policy
//! admission consumers. Live readiness remains authoritative in EXI's typed
//! catalog and capability responses.

use crate::v1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicFamilySupport {
    pub family: v1::EventFamily,
    pub websocket: bool,
    pub rest_supplement: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicFamilyInventoryState {
    Supported(PublicFamilySupport),
    /// The venue publishes related data, but EXI has no verified normalized mapping.
    Missing,
    /// The market has no published source for this normalized family.
    NotApplicable,
}

/// The explicit conformance declaration behind the runtime inventory state.
///
/// `Unsupported` is kept separate from the runtime's historical
/// `NotApplicable` name so the freeze matrix can distinguish an audited venue
/// absence from a cell nobody stated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicFamilyDeclarationState {
    Supported(PublicFamilySupport),
    Missing,
    Unsupported,
}

impl PublicFamilySupport {
    const fn websocket(family: v1::EventFamily) -> Self {
        Self {
            family,
            websocket: true,
            rest_supplement: false,
        }
    }

    const fn rest(family: v1::EventFamily) -> Self {
        Self {
            family,
            websocket: false,
            rest_supplement: true,
        }
    }
}

pub const PUBLIC_EVENT_FAMILIES: [v1::EventFamily; 15] = [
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

const BINANCE_SPOT: [PublicFamilySupport; 6] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
];

const BINANCE_FUTURES: [PublicFamilySupport; 15] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
    PublicFamilySupport::websocket(v1::EventFamily::MarkPrice),
    PublicFamilySupport::websocket(v1::EventFamily::IndexPrice),
    PublicFamilySupport::websocket(v1::EventFamily::FundingRate),
    PublicFamilySupport::rest(v1::EventFamily::OpenInterest),
    PublicFamilySupport::websocket(v1::EventFamily::Liquidation),
    PublicFamilySupport::rest(v1::EventFamily::TakerVolume),
    PublicFamilySupport::rest(v1::EventFamily::LongShortRatio),
    PublicFamilySupport::rest(v1::EventFamily::OiHistory),
    PublicFamilySupport::rest(v1::EventFamily::TopTraderRatio),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
];

const BYBIT_SPOT: [PublicFamilySupport; 6] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
];

const BYBIT_FUTURES: [PublicFamilySupport; 13] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
    PublicFamilySupport::websocket(v1::EventFamily::MarkPrice),
    PublicFamilySupport::websocket(v1::EventFamily::IndexPrice),
    PublicFamilySupport::websocket(v1::EventFamily::FundingRate),
    PublicFamilySupport::websocket(v1::EventFamily::OpenInterest),
    PublicFamilySupport::websocket(v1::EventFamily::Liquidation),
    PublicFamilySupport::rest(v1::EventFamily::LongShortRatio),
    PublicFamilySupport::rest(v1::EventFamily::OiHistory),
];

const MEXC_SPOT: [PublicFamilySupport; 6] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
];

// MEXC futures publishes no best bid and offer channel.
const MEXC_FUTURES: [PublicFamilySupport; 9] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
    PublicFamilySupport::websocket(v1::EventFamily::MarkPrice),
    PublicFamilySupport::websocket(v1::EventFamily::IndexPrice),
    PublicFamilySupport::websocket(v1::EventFamily::FundingRate),
    PublicFamilySupport::websocket(v1::EventFamily::OpenInterest),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
];

const OKX_SPOT: [PublicFamilySupport; 6] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
];

const OKX_FUTURES: [PublicFamilySupport; 15] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::MarkPrice),
    PublicFamilySupport::websocket(v1::EventFamily::IndexPrice),
    PublicFamilySupport::websocket(v1::EventFamily::FundingRate),
    PublicFamilySupport::websocket(v1::EventFamily::OpenInterest),
    PublicFamilySupport::websocket(v1::EventFamily::Liquidation),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
    PublicFamilySupport::rest(v1::EventFamily::TakerVolume),
    PublicFamilySupport::rest(v1::EventFamily::LongShortRatio),
    PublicFamilySupport::rest(v1::EventFamily::OiHistory),
    PublicFamilySupport::rest(v1::EventFamily::TopTraderRatio),
];

const KRAKEN_SPOT: [PublicFamilySupport; 6] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
];

const KRAKEN_FUTURES: [PublicFamilySupport; 11] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::MarkPrice),
    PublicFamilySupport::websocket(v1::EventFamily::IndexPrice),
    PublicFamilySupport::websocket(v1::EventFamily::FundingRate),
    PublicFamilySupport::websocket(v1::EventFamily::OpenInterest),
    PublicFamilySupport::websocket(v1::EventFamily::Liquidation),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::rest(v1::EventFamily::LongShortRatio),
];

const KUCOIN_SPOT: [PublicFamilySupport; 6] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::rest(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
];

const KUCOIN_FUTURES: [PublicFamilySupport; 11] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::rest(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
    PublicFamilySupport::websocket(v1::EventFamily::MarkPrice),
    PublicFamilySupport::websocket(v1::EventFamily::IndexPrice),
    PublicFamilySupport::websocket(v1::EventFamily::FundingRate),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::rest(v1::EventFamily::OpenInterest),
    PublicFamilySupport::rest(v1::EventFamily::OiHistory),
];

const COINBASE_SPOT: [PublicFamilySupport; 6] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
];

const COINBASE_FUTURES: [PublicFamilySupport; 11] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::websocket(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::MarkPrice),
    PublicFamilySupport::websocket(v1::EventFamily::IndexPrice),
    PublicFamilySupport::websocket(v1::EventFamily::FundingRate),
    PublicFamilySupport::websocket(v1::EventFamily::OpenInterest),
    PublicFamilySupport::websocket(v1::EventFamily::Liquidation),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
];

const GATE_SPOT: [PublicFamilySupport; 6] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::rest(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
];

const GATE_FUTURES: [PublicFamilySupport; 15] = [
    PublicFamilySupport::websocket(v1::EventFamily::Trade),
    PublicFamilySupport::websocket(v1::EventFamily::Bbo),
    PublicFamilySupport::websocket(v1::EventFamily::DepthDelta),
    PublicFamilySupport::rest(v1::EventFamily::DepthSnapshot),
    PublicFamilySupport::websocket(v1::EventFamily::Kline),
    PublicFamilySupport::websocket(v1::EventFamily::MarkPrice),
    PublicFamilySupport::websocket(v1::EventFamily::IndexPrice),
    PublicFamilySupport::websocket(v1::EventFamily::FundingRate),
    PublicFamilySupport::websocket(v1::EventFamily::TickerStats),
    PublicFamilySupport::websocket(v1::EventFamily::OpenInterest),
    PublicFamilySupport::websocket(v1::EventFamily::Liquidation),
    PublicFamilySupport::rest(v1::EventFamily::TakerVolume),
    PublicFamilySupport::rest(v1::EventFamily::LongShortRatio),
    PublicFamilySupport::rest(v1::EventFamily::OiHistory),
    PublicFamilySupport::rest(v1::EventFamily::TopTraderRatio),
];

const EMPTY: [PublicFamilySupport; 0] = [];
const NO_FAMILIES: [v1::EventFamily; 0] = [];

const SPOT_DERIVATIVE_FAMILIES: [v1::EventFamily; 9] = [
    v1::EventFamily::MarkPrice,
    v1::EventFamily::IndexPrice,
    v1::EventFamily::FundingRate,
    v1::EventFamily::OpenInterest,
    v1::EventFamily::Liquidation,
    v1::EventFamily::TakerVolume,
    v1::EventFamily::LongShortRatio,
    v1::EventFamily::OiHistory,
    v1::EventFamily::TopTraderRatio,
];

const BYBIT_FUTURES_UNSUPPORTED: [v1::EventFamily; 2] = [
    v1::EventFamily::TakerVolume,
    v1::EventFamily::TopTraderRatio,
];

const MEXC_FUTURES_UNSUPPORTED: [v1::EventFamily; 6] = [
    v1::EventFamily::Bbo,
    v1::EventFamily::Liquidation,
    v1::EventFamily::TakerVolume,
    v1::EventFamily::LongShortRatio,
    v1::EventFamily::OiHistory,
    v1::EventFamily::TopTraderRatio,
];

const OKX_SPOT_UNSUPPORTED: [v1::EventFamily; 9] = [
    // OKX's taker-volume read is currency-scoped for spot, not per instrument.
    // https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-taker-volume
    v1::EventFamily::TakerVolume,
    v1::EventFamily::MarkPrice,
    v1::EventFamily::IndexPrice,
    v1::EventFamily::FundingRate,
    v1::EventFamily::OpenInterest,
    v1::EventFamily::Liquidation,
    v1::EventFamily::LongShortRatio,
    v1::EventFamily::OiHistory,
    v1::EventFamily::TopTraderRatio,
];

const KRAKEN_FUTURES_MISSING: [v1::EventFamily; 3] = [
    v1::EventFamily::TakerVolume,
    v1::EventFamily::OiHistory,
    v1::EventFamily::TopTraderRatio,
];
const KRAKEN_FUTURES_UNSUPPORTED: [v1::EventFamily; 1] = [v1::EventFamily::Kline];

const KUCOIN_FUTURES_UNSUPPORTED: [v1::EventFamily; 4] = [
    v1::EventFamily::Liquidation,
    v1::EventFamily::TakerVolume,
    v1::EventFamily::LongShortRatio,
    v1::EventFamily::TopTraderRatio,
];

const COINBASE_FUTURES_UNSUPPORTED: [v1::EventFamily; 4] = [
    v1::EventFamily::TakerVolume,
    v1::EventFamily::LongShortRatio,
    v1::EventFamily::OiHistory,
    v1::EventFamily::TopTraderRatio,
];

#[must_use]
pub const fn supported_families(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
) -> &'static [PublicFamilySupport] {
    match (venue, market_type) {
        (v1::ExiVenue::Binance, v1::MarketType::Spot) => &BINANCE_SPOT,
        (v1::ExiVenue::Binance, v1::MarketType::Futures) => &BINANCE_FUTURES,
        (v1::ExiVenue::Bybit, v1::MarketType::Spot) => &BYBIT_SPOT,
        (v1::ExiVenue::Bybit, v1::MarketType::Futures) => &BYBIT_FUTURES,
        (v1::ExiVenue::Mexc, v1::MarketType::Spot) => &MEXC_SPOT,
        (v1::ExiVenue::Mexc, v1::MarketType::Futures) => &MEXC_FUTURES,
        (v1::ExiVenue::Okx, v1::MarketType::Spot) => &OKX_SPOT,
        (v1::ExiVenue::Okx, v1::MarketType::Futures) => &OKX_FUTURES,
        (v1::ExiVenue::Kraken, v1::MarketType::Spot) => &KRAKEN_SPOT,
        (v1::ExiVenue::Kraken, v1::MarketType::Futures) => &KRAKEN_FUTURES,
        (v1::ExiVenue::Kucoin, v1::MarketType::Spot) => &KUCOIN_SPOT,
        (v1::ExiVenue::Kucoin, v1::MarketType::Futures) => &KUCOIN_FUTURES,
        (v1::ExiVenue::Coinbase, v1::MarketType::Spot) => &COINBASE_SPOT,
        (v1::ExiVenue::Coinbase, v1::MarketType::Futures) => &COINBASE_FUTURES,
        (v1::ExiVenue::Gateio, v1::MarketType::Spot) => &GATE_SPOT,
        (v1::ExiVenue::Gateio, v1::MarketType::Futures) => &GATE_FUTURES,
        (v1::ExiVenue::Unspecified, _) | (_, v1::MarketType::Unspecified) => &EMPTY,
    }
}

#[must_use]
pub fn supported_family_ids(venue: v1::ExiVenue, market_type: v1::MarketType) -> Vec<i32> {
    supported_families(venue, market_type)
        .iter()
        .map(|support| support.family as i32)
        .collect()
}

#[must_use]
pub fn support(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
) -> Option<PublicFamilySupport> {
    match inventory_state(venue, market_type, family) {
        PublicFamilyInventoryState::Supported(support) => Some(support),
        PublicFamilyInventoryState::Missing | PublicFamilyInventoryState::NotApplicable => None,
    }
}

/// Return the stated state of one public-family cell.
///
/// `None` means the cell is unstated. The suite's matrix command treats that
/// as a failure; runtime inventory treats it as unsupported.
#[must_use]
pub fn declared_state(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
) -> Option<PublicFamilyDeclarationState> {
    if family == v1::EventFamily::Unspecified {
        return None;
    }
    if let Some(support) = supported_families(venue, market_type)
        .iter()
        .copied()
        .find(|support| support.family == family)
    {
        return Some(PublicFamilyDeclarationState::Supported(support));
    }

    let (missing, unsupported): (&[v1::EventFamily], &[v1::EventFamily]) =
        match (venue, market_type) {
            (v1::ExiVenue::Binance, v1::MarketType::Spot) => {
                (&NO_FAMILIES, &SPOT_DERIVATIVE_FAMILIES)
            }
            (v1::ExiVenue::Binance, v1::MarketType::Futures) => (&NO_FAMILIES, &NO_FAMILIES),
            (v1::ExiVenue::Bybit, v1::MarketType::Spot) => {
                (&NO_FAMILIES, &SPOT_DERIVATIVE_FAMILIES)
            }
            (v1::ExiVenue::Bybit, v1::MarketType::Futures) => {
                (&NO_FAMILIES, &BYBIT_FUTURES_UNSUPPORTED)
            }
            (v1::ExiVenue::Mexc, v1::MarketType::Spot) => (&NO_FAMILIES, &SPOT_DERIVATIVE_FAMILIES),
            (v1::ExiVenue::Mexc, v1::MarketType::Futures) => {
                (&NO_FAMILIES, &MEXC_FUTURES_UNSUPPORTED)
            }
            (v1::ExiVenue::Okx, v1::MarketType::Spot) => (&NO_FAMILIES, &OKX_SPOT_UNSUPPORTED),
            (v1::ExiVenue::Okx, v1::MarketType::Futures) => (&NO_FAMILIES, &NO_FAMILIES),
            (v1::ExiVenue::Kraken, v1::MarketType::Spot) => {
                (&NO_FAMILIES, &SPOT_DERIVATIVE_FAMILIES)
            }
            (v1::ExiVenue::Kraken, v1::MarketType::Futures) => {
                (&KRAKEN_FUTURES_MISSING, &KRAKEN_FUTURES_UNSUPPORTED)
            }
            (v1::ExiVenue::Kucoin, v1::MarketType::Spot) => {
                (&NO_FAMILIES, &SPOT_DERIVATIVE_FAMILIES)
            }
            (v1::ExiVenue::Kucoin, v1::MarketType::Futures) => {
                (&NO_FAMILIES, &KUCOIN_FUTURES_UNSUPPORTED)
            }
            (v1::ExiVenue::Coinbase, v1::MarketType::Spot) => {
                (&NO_FAMILIES, &SPOT_DERIVATIVE_FAMILIES)
            }
            (v1::ExiVenue::Coinbase, v1::MarketType::Futures) => {
                (&NO_FAMILIES, &COINBASE_FUTURES_UNSUPPORTED)
            }
            (v1::ExiVenue::Gateio, v1::MarketType::Spot) => {
                (&NO_FAMILIES, &SPOT_DERIVATIVE_FAMILIES)
            }
            (v1::ExiVenue::Gateio, v1::MarketType::Futures) => (&NO_FAMILIES, &NO_FAMILIES),
            (v1::ExiVenue::Unspecified, _) | (_, v1::MarketType::Unspecified) => return None,
        };

    if missing.contains(&family) {
        Some(PublicFamilyDeclarationState::Missing)
    } else if unsupported.contains(&family) {
        Some(PublicFamilyDeclarationState::Unsupported)
    } else {
        None
    }
}

#[must_use]
pub fn inventory_state(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
) -> PublicFamilyInventoryState {
    match declared_state(venue, market_type, family)
        .unwrap_or(PublicFamilyDeclarationState::Unsupported)
    {
        PublicFamilyDeclarationState::Supported(support) => {
            PublicFamilyInventoryState::Supported(support)
        }
        PublicFamilyDeclarationState::Missing => PublicFamilyInventoryState::Missing,
        PublicFamilyDeclarationState::Unsupported => PublicFamilyInventoryState::NotApplicable,
    }
}

#[must_use]
pub fn is_supported(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
) -> bool {
    matches!(
        inventory_state(venue, market_type, family),
        PublicFamilyInventoryState::Supported(_)
    )
}

#[must_use]
pub fn is_rest_supplement(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
) -> bool {
    support(venue, market_type, family).is_some_and(|support| support.rest_supplement)
}

/// Whether a supported live family also has a public historical reader.
#[must_use]
pub fn has_history(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    family: v1::EventFamily,
) -> bool {
    market_type == v1::MarketType::Futures
        && support(venue, market_type, family).is_some()
        && match family {
            v1::EventFamily::FundingRate => true,
            v1::EventFamily::MarkPrice => venue != v1::ExiVenue::Coinbase,
            _ => false,
        }
}
