use crate::venue::catalog::CatalogLookup;
use crate::venue::envelope::{self, Envelope};
use exi_contract::v1;
use exi_contract::{validate_public_feed_parameters, PublicFeedAdmission};
use serde_json::value::RawValue;
use serde_json::{json, Value};
use thiserror::Error;

use super::catalog::catalog_lookup;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KrakenWsRoute {
    Spot,
    Futures,
}

impl KrakenWsRoute {
    #[must_use]
    pub const fn market_type(self) -> v1::MarketType {
        match self {
            Self::Spot => v1::MarketType::Spot,
            Self::Futures => v1::MarketType::Futures,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KrakenWsTopic {
    pub route: KrakenWsRoute,
    pub channel: String,
    pub websocket_symbol: String,
    pub depth: Option<u32>,
    pub interval_minutes: Option<u32>,
}

impl KrakenWsTopic {
    #[must_use]
    pub fn subscription_id(&self) -> String {
        format!(
            "{:?}|{}|{}|{}|{}",
            self.route,
            self.channel,
            self.websocket_symbol,
            self.depth
                .map_or_else(String::new, |value| value.to_string()),
            self.interval_minutes
                .map_or_else(String::new, |value| value.to_string()),
        )
    }

    #[must_use]
    pub fn acknowledgement_key(&self) -> String {
        format!(
            "{:?}|{}|{}",
            self.route, self.channel, self.websocket_symbol
        )
    }

    #[must_use]
    pub fn request(&self, subscribe: bool, request_id: u64) -> Value {
        match self.route {
            KrakenWsRoute::Spot => self.spot_request(subscribe, request_id),
            KrakenWsRoute::Futures => json!({
                "event": if subscribe { "subscribe" } else { "unsubscribe" },
                "feed": self.channel,
                "product_ids": [self.websocket_symbol],
            }),
        }
    }

    fn spot_request(&self, subscribe: bool, request_id: u64) -> Value {
        let mut params = serde_json::Map::new();
        params.insert("channel".to_owned(), Value::String(self.channel.clone()));
        params.insert(
            "symbol".to_owned(),
            Value::Array(vec![Value::String(self.websocket_symbol.clone())]),
        );
        if let Some(depth) = self.depth {
            params.insert("depth".to_owned(), Value::Number(depth.into()));
        }
        if let Some(interval) = self.interval_minutes {
            params.insert("interval".to_owned(), Value::Number(interval.into()));
        }
        if self.channel == "ticker" {
            params.insert("event_trigger".to_owned(), Value::String("bbo".to_owned()));
        }
        if subscribe {
            params.insert("snapshot".to_owned(), Value::Bool(self.channel != "trade"));
        }
        json!({
            "method": if subscribe { "subscribe" } else { "unsubscribe" },
            "params": params,
            "req_id": request_id,
        })
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum KrakenWsError {
    #[error("invalid EXI feed key for Kraken WebSocket mapping")]
    InvalidFeedKey,
    #[error("feed key is not a Kraken instrument")]
    WrongVenue,
    #[error("Kraken catalog has no wire instrument for this feed")]
    UnknownInstrument,
    #[error("Kraken catalog projection is unavailable")]
    CatalogUnavailable,
    #[error("Kraken catalog for this market has not been read yet")]
    CatalogNotLoaded,
    #[error("Kraken feed family or parameters are not WebSocket-supported")]
    UnsupportedFeed,
}

pub fn topic_for_feed(feed_key: &v1::FeedKey) -> Result<KrakenWsTopic, KrakenWsError> {
    let admission =
        validate_public_feed_parameters(feed_key).map_err(|_| KrakenWsError::InvalidFeedKey)?;
    topic_for_admission(&admission)
}

pub fn topic_for_admission(
    admission: &PublicFeedAdmission,
) -> Result<KrakenWsTopic, KrakenWsError> {
    if admission.venue() != v1::ExiVenue::Kraken {
        return Err(KrakenWsError::WrongVenue);
    }
    let market_type = admission.market_type();
    let family = admission.family();
    let transport = admission.transport_parameters();
    let metadata = match catalog_lookup(market_type, admission.venue_symbol())
        .map_err(|_| KrakenWsError::CatalogUnavailable)?
    {
        CatalogLookup::Present(metadata) => metadata,
        CatalogLookup::NotLoaded => return Err(KrakenWsError::CatalogNotLoaded),
        CatalogLookup::Missing => return Err(KrakenWsError::UnknownInstrument),
    };
    if !metadata.supported_families.contains(&(family as i32)) {
        return Err(KrakenWsError::UnsupportedFeed);
    }
    let route = match market_type {
        v1::MarketType::Spot => KrakenWsRoute::Spot,
        v1::MarketType::Futures => KrakenWsRoute::Futures,
        v1::MarketType::Unspecified => return Err(KrakenWsError::InvalidFeedKey),
    };
    let mut topic = KrakenWsTopic {
        route,
        channel: String::new(),
        websocket_symbol: metadata.websocket_symbol.clone(),
        depth: None,
        interval_minutes: None,
    };
    match (market_type, family) {
        (v1::MarketType::Spot, v1::EventFamily::Trade) => topic.channel = "trade".to_owned(),
        (v1::MarketType::Spot, v1::EventFamily::Bbo | v1::EventFamily::TickerStats) => {
            topic.channel = "ticker".to_owned()
        }
        (v1::MarketType::Spot, v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot) => {
            topic.channel = "book".to_owned();
            topic.depth = Some(
                transport
                    .depth_levels()
                    .ok_or(KrakenWsError::UnsupportedFeed)?,
            );
        }
        (v1::MarketType::Spot, v1::EventFamily::Kline) => {
            topic.channel = "ohlc".to_owned();
            topic.interval_minutes = transport
                .interval_token()
                .and_then(|token| token.parse::<u32>().ok());
            if topic.interval_minutes.is_none() {
                return Err(KrakenWsError::UnsupportedFeed);
            }
        }
        (v1::MarketType::Futures, v1::EventFamily::Trade | v1::EventFamily::Liquidation) => {
            topic.channel = "trade".to_owned()
        }
        (
            v1::MarketType::Futures,
            v1::EventFamily::Bbo
            | v1::EventFamily::MarkPrice
            | v1::EventFamily::IndexPrice
            | v1::EventFamily::FundingRate
            | v1::EventFamily::OpenInterest
            | v1::EventFamily::TickerStats,
        ) => topic.channel = "ticker".to_owned(),
        (v1::MarketType::Futures, v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot)
            if transport.depth_extent() == Some(v1::DepthExtent::NativeFull) =>
        {
            topic.channel = "book".to_owned();
        }
        _ => return Err(KrakenWsError::UnsupportedFeed),
    }
    Ok(topic)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrakenControlFrame {
    SubscriptionSuccess {
        request_id: Option<u64>,
        subscribe: bool,
        acknowledgement_key: Option<String>,
    },
    SubscriptionFailure {
        request_id: Option<u64>,
        acknowledgement_key: Option<String>,
        message: String,
    },
    Pong,
    Heartbeat,
    Data,
}

#[must_use]
pub fn classify_control_frame(route: KrakenWsRoute, text: &str) -> KrakenControlFrame {
    let Some(frame) = envelope::parse(text) else {
        return KrakenControlFrame::Data;
    };
    match route {
        KrakenWsRoute::Spot => classify_spot_control(&frame),
        KrakenWsRoute::Futures => classify_futures_control(&frame),
    }
}

fn classify_spot_control(frame: &Envelope<'_>) -> KrakenControlFrame {
    if matches!(
        envelope::text(frame.channel).as_deref(),
        Some("heartbeat" | "status")
    ) {
        return KrakenControlFrame::Heartbeat;
    }
    let request_id = envelope::unsigned(frame.req_id);
    let method = envelope::text(frame.method);
    match method.as_deref() {
        Some("pong") => KrakenControlFrame::Pong,
        Some("subscribe" | "unsubscribe") => {
            let key = spot_acknowledgement_key(frame.result);
            match envelope::boolean(frame.success) {
                Some(true) => KrakenControlFrame::SubscriptionSuccess {
                    request_id,
                    subscribe: method.as_deref() == Some("subscribe"),
                    acknowledgement_key: key,
                },
                Some(false) => KrakenControlFrame::SubscriptionFailure {
                    request_id,
                    acknowledgement_key: key,
                    message: envelope::text(frame.error).map_or_else(
                        || "Kraken Spot subscription failure omitted error".to_owned(),
                        |message| message.into_owned(),
                    ),
                },
                None => KrakenControlFrame::Data,
            }
        }
        _ => KrakenControlFrame::Data,
    }
}

fn classify_futures_control(frame: &Envelope<'_>) -> KrakenControlFrame {
    let feed = envelope::text(frame.feed);
    if feed.as_deref() == Some("heartbeat") {
        return KrakenControlFrame::Heartbeat;
    }
    let event = envelope::text(frame.event);
    match event.as_deref() {
        Some("pong") => KrakenControlFrame::Pong,
        Some("info") => KrakenControlFrame::Heartbeat,
        Some("subscribed" | "unsubscribed") => KrakenControlFrame::SubscriptionSuccess {
            request_id: None,
            subscribe: event.as_deref() == Some("subscribed"),
            acknowledgement_key: futures_acknowledgement_key(feed.as_deref(), frame.product_ids),
        },
        Some("subscribed_failed" | "unsubscribed_failed" | "error") => {
            KrakenControlFrame::SubscriptionFailure {
                request_id: None,
                acknowledgement_key: futures_acknowledgement_key(
                    feed.as_deref(),
                    frame.product_ids,
                ),
                message: envelope::text(frame.message).map_or_else(
                    || "Kraken Futures subscription failure omitted message".to_owned(),
                    |message| message.into_owned(),
                ),
            }
        }
        _ => KrakenControlFrame::Data,
    }
}

fn spot_acknowledgement_key(result: Option<&RawValue>) -> Option<String> {
    let result = envelope::value(result)?;
    let result = result.as_object()?;
    let channel = result.get("channel")?.as_str()?;
    let symbol = result.get("symbol")?.as_str()?;
    Some(format!("{:?}|{channel}|{symbol}", KrakenWsRoute::Spot))
}

fn futures_acknowledgement_key(
    feed: Option<&str>,
    product_ids: Option<&RawValue>,
) -> Option<String> {
    let channel = feed?;
    let symbols = envelope::value(product_ids)?;
    let symbols = symbols.as_array()?;
    let [symbol] = symbols.as_slice() else {
        return None;
    };
    Some(format!(
        "{:?}|{channel}|{}",
        KrakenWsRoute::Futures,
        symbol.as_str()?
    ))
}

/// Kraken Spot's application ping. Futures uses WebSocket protocol ping frames.
pub const SPOT_HEARTBEAT_MESSAGE: &str = r#"{"method":"ping"}"#;

pub(super) fn canonical_spot_interval(minutes: u32) -> Option<&'static str> {
    match minutes {
        1 => Some("1m"),
        5 => Some("5m"),
        15 => Some("15m"),
        30 => Some("30m"),
        60 => Some("1h"),
        240 => Some("4h"),
        1_440 => Some("1d"),
        10_080 => Some("1w"),
        21_600 => Some("15d"),
        _ => None,
    }
}
