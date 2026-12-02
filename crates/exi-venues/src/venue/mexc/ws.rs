use crate::venue::{raw_optional_i64, raw_text};
use std::borrow::Cow;

use crate::venue::envelope;
use exi_contract::v1;
use exi_contract::{
    PublicFeedAdmission, PublicFeedTransportParameters, MEXC_ORDERBOOK_DEPTH_LEVELS,
};
use serde_json::{json, Value};
use thiserror::Error;

use super::mexc_futures_wire_symbol;

pub const MEXC_SPOT_WS_URL: &str = "wss://wbs-api.mexc.com/ws";
pub const MEXC_FUTURES_WS_URL: &str = "wss://contract.mexc.com/edge";
pub const MEXC_SPOT_DISCOVERY_URL: &str = "https://api.mexc.com/api/v3/exchangeInfo";
pub const MEXC_FUTURES_DISCOVERY_URL: &str = "https://contract.mexc.com/api/v1/contract/detail";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MexcWsRoute {
    Spot,
    Futures,
}

impl MexcWsRoute {
    #[must_use]
    pub const fn url(self) -> &'static str {
        match self {
            Self::Spot => MEXC_SPOT_WS_URL,
            Self::Futures => MEXC_FUTURES_WS_URL,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MexcWsTopic {
    pub route: MexcWsRoute,
    pub channel: String,
    pub venue_symbol: String,
    pub interval: Option<String>,
    pub depth_limit: Option<u32>,
}

impl MexcWsTopic {
    #[must_use]
    pub fn subscription_id(&self) -> String {
        match self.route {
            MexcWsRoute::Spot => self.channel.clone(),
            MexcWsRoute::Futures => format!("{}@{}", self.channel, self.venue_symbol),
        }
    }

    #[must_use]
    pub fn subscribe_message(&self) -> String {
        match self.route {
            MexcWsRoute::Spot => json!({
                "method": "SUBSCRIPTION",
                "params": [self.channel],
            })
            .to_string(),
            MexcWsRoute::Futures => {
                json!({"method": self.channel, "param": self.futures_parameters()}).to_string()
            }
        }
    }

    #[must_use]
    pub fn unsubscribe_message(&self) -> String {
        match self.route {
            MexcWsRoute::Spot => json!({
                "method": "UNSUBSCRIPTION",
                "params": [self.channel],
            })
            .to_string(),
            MexcWsRoute::Futures => {
                let method = self
                    .channel
                    .strip_prefix("sub.")
                    .map(|suffix| format!("unsub.{suffix}"))
                    .unwrap_or_else(|| self.channel.clone());
                // MEXC keeps streaming a Kline whose unsubscribe omits the
                // subscription's interval, so both carry the same parameters.
                json!({"method": method, "param": self.futures_parameters()}).to_string()
            }
        }
    }

    fn futures_parameters(&self) -> serde_json::Map<String, Value> {
        let mut parameter = serde_json::Map::new();
        parameter.insert(
            "symbol".to_owned(),
            Value::String(self.venue_symbol.clone()),
        );
        if let Some(interval) = &self.interval {
            parameter.insert("interval".to_owned(), Value::String(interval.clone()));
        }
        if let Some(limit) = self.depth_limit {
            parameter.insert("limit".to_owned(), Value::Number(limit.into()));
        }
        parameter
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MexcWsError {
    #[error("invalid EXI feed key for MEXC WebSocket mapping")]
    InvalidFeedKey,
    #[error("feed key is not a MEXC instrument")]
    WrongVenue,
    #[error("MEXC feed family or parameters are not WebSocket-supported")]
    UnsupportedFeed,
    #[error("MEXC futures venue symbol must be canonical and end in USDT")]
    InvalidFuturesSymbol,
    #[error("MEXC stream template is unsupported")]
    UnsupportedStream,
}

pub fn topic_for_admission(admission: &PublicFeedAdmission) -> Result<MexcWsTopic, MexcWsError> {
    if admission.venue() != v1::ExiVenue::Mexc {
        return Err(MexcWsError::WrongVenue);
    }
    match admission.market_type() {
        v1::MarketType::Spot => spot_topic(
            admission.family(),
            admission.transport_parameters(),
            admission.venue_symbol(),
        ),
        v1::MarketType::Futures => futures_topic(
            admission.family(),
            admission.transport_parameters(),
            admission.venue_symbol(),
        ),
        v1::MarketType::Unspecified => Err(MexcWsError::InvalidFeedKey),
    }
}

pub fn subscription_for_stream(
    route: MexcWsRoute,
    stream: &str,
    canonical_symbol: &str,
) -> Result<MexcWsTopic, MexcWsError> {
    match route {
        MexcWsRoute::Spot => {
            if !stream.contains("{symbol}") {
                return Err(MexcWsError::UnsupportedStream);
            }
            Ok(MexcWsTopic {
                route,
                channel: stream.replace("{symbol}", canonical_symbol),
                venue_symbol: canonical_symbol.to_owned(),
                interval: None,
                depth_limit: None,
            })
        }
        MexcWsRoute::Futures => {
            let venue_symbol = futures_wire_symbol(canonical_symbol)?;
            let method = stream.strip_suffix("@{symbol}").unwrap_or(stream);
            let (interval, depth_limit) = match method {
                "sub.kline" => (Some("Min1".to_owned()), None),
                "sub.depth.full" => (None, Some(MEXC_ORDERBOOK_DEPTH_LEVELS)),
                "sub.deal" | "sub.ticker" | "sub.depth" | "sub.funding.rate" => (None, None),
                _ => return Err(MexcWsError::UnsupportedStream),
            };
            Ok(MexcWsTopic {
                route,
                channel: method.to_owned(),
                venue_symbol,
                interval,
                depth_limit,
            })
        }
    }
}

fn spot_topic(
    family: v1::EventFamily,
    transport: &PublicFeedTransportParameters,
    symbol: &str,
) -> Result<MexcWsTopic, MexcWsError> {
    let channel = match family {
        v1::EventFamily::Trade => {
            format!("spot@public.aggre.deals.v3.api.pb@100ms@{symbol}")
        }
        v1::EventFamily::Bbo => {
            format!("spot@public.aggre.bookTicker.v3.api.pb@100ms@{symbol}")
        }
        v1::EventFamily::DepthDelta => {
            format!("spot@public.aggre.depth.v3.api.pb@100ms@{symbol}")
        }
        v1::EventFamily::DepthSnapshot => {
            let levels = transport
                .depth_levels()
                .ok_or(MexcWsError::UnsupportedFeed)?;
            format!("spot@public.limit.depth.v3.api.pb@{symbol}@{levels}")
        }
        v1::EventFamily::Kline => {
            let interval = transport
                .interval_token()
                .ok_or(MexcWsError::UnsupportedFeed)?;
            format!("spot@public.kline.v3.api.pb@{symbol}@{interval}")
        }
        v1::EventFamily::TickerStats => format!("spot@public.miniTicker.v3.api.pb@{symbol}@24H"),
        _ => return Err(MexcWsError::UnsupportedFeed),
    };
    Ok(MexcWsTopic {
        route: MexcWsRoute::Spot,
        channel,
        venue_symbol: symbol.to_owned(),
        interval: None,
        depth_limit: None,
    })
}

fn futures_topic(
    family: v1::EventFamily,
    transport: &PublicFeedTransportParameters,
    canonical_symbol: &str,
) -> Result<MexcWsTopic, MexcWsError> {
    let venue_symbol = futures_wire_symbol(canonical_symbol)?;
    let (channel, interval, depth_limit) = match family {
        v1::EventFamily::Trade => ("sub.deal", None, None),
        v1::EventFamily::MarkPrice
        | v1::EventFamily::IndexPrice
        | v1::EventFamily::OpenInterest
        | v1::EventFamily::TickerStats => ("sub.ticker", None, None),
        v1::EventFamily::FundingRate => ("sub.funding.rate", None, None),
        v1::EventFamily::DepthDelta => ("sub.depth", None, None),
        v1::EventFamily::DepthSnapshot => ("sub.depth.full", None, transport.depth_levels()),
        v1::EventFamily::Kline => {
            let interval = transport
                .interval_token()
                .ok_or(MexcWsError::UnsupportedFeed)?;
            ("sub.kline", Some(interval.to_owned()), None)
        }
        _ => return Err(MexcWsError::UnsupportedFeed),
    };
    Ok(MexcWsTopic {
        route: MexcWsRoute::Futures,
        channel: channel.to_owned(),
        venue_symbol,
        interval,
        depth_limit,
    })
}

fn futures_wire_symbol(canonical_symbol: &str) -> Result<String, MexcWsError> {
    mexc_futures_wire_symbol(canonical_symbol).ok_or(MexcWsError::InvalidFuturesSymbol)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MexcControlFrame {
    SubscriptionSuccess {
        topic: Option<String>,
    },
    SubscriptionFailure {
        topic: Option<String>,
        message: String,
    },
    Pong,
    Data,
}

#[must_use]
pub fn heartbeat_message(route: MexcWsRoute) -> &'static str {
    match route {
        MexcWsRoute::Spot => r#"{"method":"PING"}"#,
        MexcWsRoute::Futures => r#"{"method":"ping"}"#,
    }
}

#[must_use]
pub fn classify_control_frame(text: &str) -> MexcControlFrame {
    let Some(frame) = envelope::parse(text) else {
        return MexcControlFrame::Data;
    };
    classify_control(
        |name| match name {
            "channel" => envelope::text(frame.channel).map(Cow::into_owned),
            "msg" => envelope::text(frame.msg).map(Cow::into_owned),
            "data" => envelope::text(frame.data).map(Cow::into_owned),
            _ => None,
        },
        |name| match name {
            "code" => envelope::integer(frame.code),
            _ => None,
        },
    )
}

fn classify_control(
    text: impl Fn(&str) -> Option<String>,
    integer: impl Fn(&str) -> Option<i64>,
) -> MexcControlFrame {
    let channel = text("channel");
    if channel.as_deref() == Some("pong")
        || text("msg").is_some_and(|message| message.eq_ignore_ascii_case("pong"))
    {
        return MexcControlFrame::Pong;
    }
    if channel.as_deref() == Some("rs.error") {
        return MexcControlFrame::SubscriptionFailure {
            topic: None,
            message: text("data")
                .unwrap_or_else(|| "MEXC futures subscription rejected".to_owned()),
        };
    }
    if let Some(channel) = channel
        .as_deref()
        .filter(|channel| channel.starts_with("rs.sub.") || channel.starts_with("rs.unsub."))
    {
        let success = text("data").is_some_and(|data| data.eq_ignore_ascii_case("success"));
        let topic = Some(channel.to_owned());
        return if success {
            MexcControlFrame::SubscriptionSuccess { topic }
        } else {
            MexcControlFrame::SubscriptionFailure {
                topic,
                message: "MEXC futures subscription was not acknowledged".to_owned(),
            }
        };
    }
    if let Some(code) = integer("code") {
        let topic = text("msg");
        return if code == 0 {
            MexcControlFrame::SubscriptionSuccess { topic }
        } else {
            MexcControlFrame::SubscriptionFailure {
                topic: topic.clone(),
                message: topic.unwrap_or_else(|| "MEXC spot subscription rejected".to_owned()),
            }
        };
    }
    MexcControlFrame::Data
}
/// Classifies a control envelope from the object token the decoder already
/// parsed, so a futures frame is read once.
pub(super) fn classify_control_object(root: &impl crate::venue::RawMembers) -> MexcControlFrame {
    classify_control(
        |name| match name {
            "channel" => raw_text(root, "channel"),
            "msg" => raw_text(root, "msg"),
            "data" => raw_text(root, "data"),
            _ => None,
        },
        |name| match name {
            "code" => raw_optional_i64(root, "code").ok().flatten(),
            _ => None,
        },
    )
}
