use super::catalog::catalog_lookup;
use crate::venue::catalog::CatalogLookup;
use crate::venue::envelope;
use exi_contract::v1;
use exi_contract::ValidateContract;
use serde_json::{json, Value};
use thiserror::Error;

/// The one `level2` depth KuCoin spot serves, read from the contract's spot
/// variants: the venue states no depth of its own.
pub const KUCOIN_SPOT_DEPTH_LEVELS: u32 = exi_contract::public_depth_level_variants(
    v1::ExiVenue::Kucoin,
    v1::MarketType::Spot,
    v1::EventFamily::DepthDelta,
)[0];
/// The one `level2` depth KuCoin futures serves, read from the contract's
/// futures variants: the venue states no depth of its own.
pub const KUCOIN_FUTURES_DEPTH_LEVELS: u32 = exi_contract::public_depth_level_variants(
    v1::ExiVenue::Kucoin,
    v1::MarketType::Futures,
    v1::EventFamily::DepthDelta,
)[0];

#[must_use]
pub const fn depth_levels(market_type: v1::MarketType) -> u32 {
    match market_type {
        v1::MarketType::Spot => KUCOIN_SPOT_DEPTH_LEVELS,
        v1::MarketType::Futures => KUCOIN_FUTURES_DEPTH_LEVELS,
        v1::MarketType::Unspecified => 0,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KucoinWsRoute {
    Spot,
    Futures,
}

impl KucoinWsRoute {
    #[must_use]
    pub const fn market_type(self) -> v1::MarketType {
        match self {
            Self::Spot => v1::MarketType::Spot,
            Self::Futures => v1::MarketType::Futures,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KucoinWsTopic {
    pub route: KucoinWsRoute,
    pub topic: String,
}

impl KucoinWsTopic {
    #[must_use]
    pub fn subscription_id(&self) -> String {
        format!("{:?}|{}", self.route, self.topic)
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum KucoinWsError {
    #[error("invalid EXI feed key for KuCoin WebSocket mapping")]
    InvalidFeedKey,
    #[error("feed key is not a KuCoin instrument")]
    WrongVenue,
    #[error("KuCoin catalog projection is unavailable")]
    CatalogUnavailable,
    #[error("KuCoin catalog for this market has not been read yet")]
    CatalogNotLoaded,
    #[error("KuCoin catalog has no native instrument for this feed")]
    UnknownInstrument,
    #[error("KuCoin feed family or parameters are not WebSocket-supported")]
    UnsupportedFeed,
}

const KLINE_INTERVALS: [(&str, &str); 13] = [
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

#[must_use]
pub fn kline_token(interval: &str) -> Option<&'static str> {
    KLINE_INTERVALS
        .iter()
        .find_map(|(canonical, token)| (*canonical == interval).then_some(*token))
}

#[must_use]
pub(super) fn canonical_kline_interval(token: &str) -> Option<&'static str> {
    KLINE_INTERVALS
        .iter()
        .find_map(|(canonical, venue_token)| (*venue_token == token).then_some(*canonical))
}

pub fn topic_for_feed(feed_key: &v1::FeedKey) -> Result<KucoinWsTopic, KucoinWsError> {
    feed_key
        .validate_contract()
        .map_err(|_| KucoinWsError::InvalidFeedKey)?;
    let identity = feed_key
        .instrument
        .as_ref()
        .ok_or(KucoinWsError::InvalidFeedKey)?;
    if identity.venue != v1::ExiVenue::Kucoin as i32 {
        return Err(KucoinWsError::WrongVenue);
    }
    let market_type = v1::MarketType::try_from(identity.market_type)
        .map_err(|_| KucoinWsError::InvalidFeedKey)?;
    let route = match market_type {
        v1::MarketType::Spot => KucoinWsRoute::Spot,
        v1::MarketType::Futures => KucoinWsRoute::Futures,
        v1::MarketType::Unspecified => return Err(KucoinWsError::InvalidFeedKey),
    };
    let family =
        v1::EventFamily::try_from(feed_key.family).map_err(|_| KucoinWsError::InvalidFeedKey)?;
    let parameters = feed_key
        .parameters
        .as_ref()
        .ok_or(KucoinWsError::InvalidFeedKey)?;
    let metadata = match catalog_lookup(market_type, &identity.venue_symbol)
        .map_err(|_| KucoinWsError::CatalogUnavailable)?
    {
        CatalogLookup::Present(metadata) => metadata,
        CatalogLookup::NotLoaded => return Err(KucoinWsError::CatalogNotLoaded),
        CatalogLookup::Missing => return Err(KucoinWsError::UnknownInstrument),
    };
    let symbol = metadata.native_symbol.clone();
    let topic = match (market_type, family) {
        (v1::MarketType::Spot, v1::EventFamily::Trade) => format!("/market/match:{symbol}"),
        (v1::MarketType::Futures, v1::EventFamily::Trade) => {
            format!("/contractMarket/execution:{symbol}")
        }
        (v1::MarketType::Spot, v1::EventFamily::Bbo) => {
            format!("/spotMarket/level1:{symbol}")
        }
        (v1::MarketType::Futures, v1::EventFamily::Bbo) => {
            format!("/contractMarket/tickerV2:{symbol}")
        }
        (v1::MarketType::Spot, v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot)
            if parameters.depth_levels == Some(KUCOIN_SPOT_DEPTH_LEVELS) =>
        {
            format!("/market/level2:{symbol}")
        }
        (v1::MarketType::Futures, v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot)
            if parameters.depth_levels == Some(KUCOIN_FUTURES_DEPTH_LEVELS) =>
        {
            format!("/contractMarket/level2:{symbol}")
        }
        (v1::MarketType::Spot, v1::EventFamily::TickerStats) => {
            format!("/market/snapshot:{symbol}")
        }
        (v1::MarketType::Futures, v1::EventFamily::TickerStats) => {
            format!("/contractMarket/snapshot:{symbol}")
        }
        (
            v1::MarketType::Futures,
            v1::EventFamily::MarkPrice | v1::EventFamily::IndexPrice | v1::EventFamily::FundingRate,
        ) => format!("/contract/instrument:{symbol}"),
        (market, v1::EventFamily::Kline) => {
            let interval = parameters
                .interval
                .as_deref()
                .and_then(kline_token)
                .ok_or(KucoinWsError::UnsupportedFeed)?;
            if market == v1::MarketType::Futures && matches!(interval, "3min" | "6hour") {
                return Err(KucoinWsError::UnsupportedFeed);
            }
            match market {
                v1::MarketType::Spot => format!("/market/candles:{symbol}_{interval}"),
                v1::MarketType::Futures => {
                    format!("/contractMarket/limitCandle:{symbol}_{interval}")
                }
                v1::MarketType::Unspecified => return Err(KucoinWsError::InvalidFeedKey),
            }
        }
        _ => return Err(KucoinWsError::UnsupportedFeed),
    };
    Ok(KucoinWsTopic { route, topic })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KucoinControlFrame {
    Welcome,
    Acknowledged {
        request_id: String,
    },
    Rejected {
        request_id: Option<String>,
        code: Option<String>,
        message: String,
    },
    Pong,
    Data,
}

#[must_use]
pub fn classify_control_frame(text: &str) -> KucoinControlFrame {
    let Some(frame) = envelope::parse(text) else {
        return KucoinControlFrame::Data;
    };
    match envelope::text(frame.kind).as_deref() {
        Some("welcome") => KucoinControlFrame::Welcome,
        Some("ack") => envelope::text(frame.id)
            .filter(|request_id| !request_id.is_empty())
            .map(|request_id| KucoinControlFrame::Acknowledged {
                request_id: request_id.into_owned(),
            })
            .unwrap_or_else(|| KucoinControlFrame::Rejected {
                request_id: None,
                code: None,
                message: "KuCoin acknowledgement omitted id".to_owned(),
            }),
        Some("pong") => KucoinControlFrame::Pong,
        Some("error") => KucoinControlFrame::Rejected {
            request_id: envelope::text(frame.id)
                .filter(|request_id| !request_id.is_empty())
                .map(|request_id| request_id.into_owned()),
            code: envelope::text(frame.code)
                .map(|code| code.into_owned())
                .or_else(|| envelope::integer(frame.code).map(|code| code.to_string())),
            message: match frame.data {
                Some(data) => envelope::text(Some(data)),
                None => envelope::text(frame.msg),
            }
            .map_or_else(
                || "KuCoin WebSocket request rejected".to_owned(),
                |message| message.into_owned(),
            ),
        },
        _ => KucoinControlFrame::Data,
    }
}

#[must_use]
pub fn subscription_request(
    request_id: &str,
    topic: &str,
    subscribe: bool,
    private_channel: bool,
) -> Value {
    json!({
        "id": request_id,
        "type": if subscribe { "subscribe" } else { "unsubscribe" },
        "topic": topic,
        "privateChannel": private_channel,
        "response": true,
    })
}

#[must_use]
pub fn ping_request(request_id: &str) -> Value {
    json!({"id": request_id, "type": "ping"})
}
