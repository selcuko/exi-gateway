use crate::venue::catalog::CatalogLookup;
use crate::venue::envelope;
use exi_contract::v1;
use exi_contract::{validate_public_feed_parameters, PublicFeedAdmission};
use serde_json::{json, Value};
use thiserror::Error;

use super::catalog::catalog_lookup;

pub const MAX_ARGS_PER_SUBSCRIBE: usize = 50;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OkxWsRoute {
    SpotPublic,
    FuturesPublic,
    SpotBusiness,
    FuturesBusiness,
}

impl OkxWsRoute {
    #[must_use]
    pub const fn market_type(self) -> v1::MarketType {
        match self {
            Self::SpotPublic | Self::SpotBusiness => v1::MarketType::Spot,
            Self::FuturesPublic | Self::FuturesBusiness => v1::MarketType::Futures,
        }
    }

    #[must_use]
    pub const fn is_business(self) -> bool {
        matches!(self, Self::SpotBusiness | Self::FuturesBusiness)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OkxWsTopic {
    pub route: OkxWsRoute,
    pub channel: String,
    pub native_instrument_id: Option<String>,
    pub instrument_type: Option<String>,
}

impl OkxWsTopic {
    #[must_use]
    pub fn argument(&self) -> Value {
        let mut argument = serde_json::Map::new();
        argument.insert("channel".to_owned(), Value::String(self.channel.clone()));
        if let Some(instrument_id) = &self.native_instrument_id {
            argument.insert("instId".to_owned(), Value::String(instrument_id.clone()));
        }
        if let Some(instrument_type) = &self.instrument_type {
            argument.insert(
                "instType".to_owned(),
                Value::String(instrument_type.clone()),
            );
        }
        Value::Object(argument)
    }

    #[must_use]
    pub fn subscription_id(&self) -> String {
        format!(
            "{:?}|{}|{}|{}",
            self.route,
            self.channel,
            self.native_instrument_id.as_deref().unwrap_or(""),
            self.instrument_type.as_deref().unwrap_or("")
        )
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum OkxWsError {
    #[error("invalid EXI feed key for OKX WebSocket mapping")]
    InvalidFeedKey,
    #[error("feed key is not an OKX instrument")]
    WrongVenue,
    #[error("OKX catalog has no native instrument for this feed")]
    UnknownInstrument,
    #[error("OKX catalog projection is unavailable")]
    CatalogUnavailable,
    #[error("OKX catalog for this market has not been read yet")]
    CatalogNotLoaded,
    #[error("OKX feed family or parameters are not WebSocket-supported")]
    UnsupportedFeed,
}

const KLINE_INTERVALS: [(&str, &str); 11] = [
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

#[must_use]
pub fn kline_channel(interval: &str) -> Option<&'static str> {
    KLINE_INTERVALS
        .iter()
        .find_map(|(canonical, channel)| (*canonical == interval).then_some(*channel))
}

#[must_use]
pub(super) fn canonical_kline_interval(channel: &str) -> Option<&'static str> {
    KLINE_INTERVALS
        .iter()
        .find_map(|(canonical, venue_channel)| (*venue_channel == channel).then_some(*canonical))
}

pub fn topic_for_feed(feed_key: &v1::FeedKey) -> Result<OkxWsTopic, OkxWsError> {
    let admission =
        validate_public_feed_parameters(feed_key).map_err(|_| OkxWsError::InvalidFeedKey)?;
    topic_for_admission(&admission)
}

pub fn topic_for_admission(admission: &PublicFeedAdmission) -> Result<OkxWsTopic, OkxWsError> {
    if admission.venue() != v1::ExiVenue::Okx {
        return Err(OkxWsError::WrongVenue);
    }
    let market_type = admission.market_type();
    if market_type == v1::MarketType::Unspecified {
        return Err(OkxWsError::InvalidFeedKey);
    }
    let family = admission.family();
    let transport = admission.transport_parameters();
    let metadata = match catalog_lookup(market_type, admission.venue_symbol())
        .map_err(|_| OkxWsError::CatalogUnavailable)?
    {
        CatalogLookup::Present(metadata) => metadata,
        CatalogLookup::NotLoaded => return Err(OkxWsError::CatalogNotLoaded),
        CatalogLookup::Missing => return Err(OkxWsError::UnknownInstrument),
    };
    let public_route = match market_type {
        v1::MarketType::Spot => OkxWsRoute::SpotPublic,
        v1::MarketType::Futures => OkxWsRoute::FuturesPublic,
        v1::MarketType::Unspecified => return Err(OkxWsError::InvalidFeedKey),
    };
    let business_route = match market_type {
        v1::MarketType::Spot => OkxWsRoute::SpotBusiness,
        v1::MarketType::Futures => OkxWsRoute::FuturesBusiness,
        v1::MarketType::Unspecified => return Err(OkxWsError::InvalidFeedKey),
    };
    let mut topic = OkxWsTopic {
        route: public_route,
        channel: String::new(),
        native_instrument_id: Some(metadata.native_instrument_id.clone()),
        instrument_type: None,
    };
    match family {
        v1::EventFamily::Trade => {
            topic.route = business_route;
            topic.channel = "trades-all".to_owned();
        }
        v1::EventFamily::Bbo => topic.channel = "bbo-tbt".to_owned(),
        v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot => {
            if transport.depth_levels() != Some(400) {
                return Err(OkxWsError::UnsupportedFeed);
            }
            topic.channel = "books".to_owned();
        }
        v1::EventFamily::TickerStats => topic.channel = "tickers".to_owned(),
        v1::EventFamily::MarkPrice if market_type == v1::MarketType::Futures => {
            topic.channel = "mark-price".to_owned();
        }
        v1::EventFamily::IndexPrice if market_type == v1::MarketType::Futures => {
            topic.channel = "index-tickers".to_owned();
            topic.native_instrument_id = metadata.index_instrument_id.clone();
        }
        v1::EventFamily::FundingRate if market_type == v1::MarketType::Futures => {
            topic.channel = "funding-rate".to_owned();
        }
        v1::EventFamily::OpenInterest if market_type == v1::MarketType::Futures => {
            topic.channel = "open-interest".to_owned();
        }
        v1::EventFamily::Liquidation if market_type == v1::MarketType::Futures => {
            topic.channel = "liquidation-orders".to_owned();
            topic.native_instrument_id = None;
            topic.instrument_type = Some("SWAP".to_owned());
        }
        v1::EventFamily::Kline => {
            let interval = transport
                .interval_token()
                .ok_or(OkxWsError::UnsupportedFeed)?;
            topic.route = business_route;
            topic.channel = interval.to_owned();
        }
        _ => return Err(OkxWsError::UnsupportedFeed),
    }
    Ok(topic)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OkxControlFrame {
    SubscriptionSuccess {
        request_id: Option<String>,
        argument: Option<Value>,
    },
    SubscriptionFailure {
        request_id: Option<String>,
        argument: Option<Value>,
        message: String,
    },
    Pong,
    Notice {
        message: String,
    },
    Data,
}

#[must_use]
pub fn classify_control_frame(text: &str) -> OkxControlFrame {
    if text == "pong" {
        return OkxControlFrame::Pong;
    }
    let Some(frame) = envelope::parse(text) else {
        return OkxControlFrame::Data;
    };
    let request_id = envelope::text(frame.id)
        .filter(|request_id| !request_id.is_empty())
        .map(|request_id| request_id.into_owned());
    match envelope::text(frame.event).as_deref() {
        Some("subscribe" | "unsubscribe") => OkxControlFrame::SubscriptionSuccess {
            request_id,
            argument: envelope::value(frame.arg),
        },
        Some("error") => {
            let message = envelope::text(frame.msg);
            OkxControlFrame::SubscriptionFailure {
                request_id,
                argument: envelope::value(frame.arg)
                    .filter(Value::is_object)
                    .or_else(|| refusal_argument(message.as_deref())),
                message: message.map_or_else(
                    || "OKX subscription rejected".to_owned(),
                    |message| message.into_owned(),
                ),
            }
        }
        Some("notice") => OkxControlFrame::Notice {
            message: envelope::text(frame.msg).map_or_else(
                || "OKX announced a WebSocket service interruption".to_owned(),
                |message| message.into_owned(),
            ),
        },
        _ => OkxControlFrame::Data,
    }
}

fn refusal_argument(message: Option<&str>) -> Option<Value> {
    // OKX's 60018 reply can name the argument in msg instead of arg.
    // Only the retained wording identifies a topic here. Other wording, or an
    // argument matching no pending topic, takes the session's request-wide refusal.
    let named = message?
        .strip_prefix("Subscribe failed, wrong URL or ")?
        .split_once(" doesn't exist.")?
        .0;
    let argument = named
        .split(',')
        .map(|field| {
            let (key, value) = field.split_once(':')?;
            Some((key.to_owned(), Value::String(value.to_owned())))
        })
        .collect::<Option<serde_json::Map<_, _>>>()?;
    Some(Value::Object(argument))
}

#[must_use]
pub fn subscription_request(
    operation: &'static str,
    request_id: &str,
    topics: &[OkxWsTopic],
) -> Value {
    json!({
        "id": request_id,
        "op": operation,
        "args": topics.iter().map(OkxWsTopic::argument).collect::<Vec<_>>(),
    })
}
