use crate::venue::envelope;
use exi_contract::v1;
use exi_contract::PublicFeedAdmission;
use serde_json::Value;
use thiserror::Error;

pub const BINANCE_SPOT_WS_URL: &str = "wss://stream.binance.com";
pub const BINANCE_FUTURES_PUBLIC_WS_URL: &str = "wss://fstream.binance.com/public";
pub const BINANCE_FUTURES_MARKET_WS_URL: &str = "wss://fstream.binance.com/market";
pub const BINANCE_SPOT_DISCOVERY_URL: &str = "https://api.binance.com/api/v3/exchangeInfo";
pub const BINANCE_FUTURES_DISCOVERY_URL: &str = "https://fapi.binance.com/fapi/v1/exchangeInfo";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BinanceWsRoute {
    Spot,
    FuturesPublic,
    FuturesMarket,
}

impl BinanceWsRoute {
    #[must_use]
    pub const fn base_url(self) -> &'static str {
        match self {
            Self::Spot => BINANCE_SPOT_WS_URL,
            Self::FuturesPublic => BINANCE_FUTURES_PUBLIC_WS_URL,
            Self::FuturesMarket => BINANCE_FUTURES_MARKET_WS_URL,
        }
    }

    #[must_use]
    pub const fn read_idle_timeout_seconds(self) -> u64 {
        match self {
            Self::Spot => 60,
            Self::FuturesPublic | Self::FuturesMarket => 240,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BinanceWsTopic {
    pub route: BinanceWsRoute,
    pub topic: String,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum BinanceWsError {
    #[error("invalid EXI feed key for Binance WebSocket mapping")]
    InvalidFeedKey,
    #[error("feed key is not a Binance instrument")]
    WrongVenue,
    #[error("Binance feed family or parameters are not WebSocket-supported")]
    UnsupportedFeed,
    #[error("Binance combined stream requires at least one topic")]
    EmptyTopics,
    #[error("Binance combined stream base URL is invalid")]
    InvalidBaseUrl,
}

pub fn topic_for_admission(
    admission: &PublicFeedAdmission,
) -> Result<BinanceWsTopic, BinanceWsError> {
    if admission.venue() != v1::ExiVenue::Binance {
        return Err(BinanceWsError::WrongVenue);
    }
    let market = admission.market_type();
    if market == v1::MarketType::Futures && super::history::coin_symbol(admission.venue_symbol()) {
        return Err(BinanceWsError::UnsupportedFeed);
    }
    let family = admission.family();
    let transport = admission.transport_parameters();
    let symbol = admission.venue_symbol().to_ascii_lowercase();
    let route = match market {
        v1::MarketType::Spot => BinanceWsRoute::Spot,
        v1::MarketType::Futures => match family {
            v1::EventFamily::MarkPrice
            | v1::EventFamily::IndexPrice
            | v1::EventFamily::FundingRate
            | v1::EventFamily::Kline
            | v1::EventFamily::Liquidation
            | v1::EventFamily::TickerStats => BinanceWsRoute::FuturesMarket,
            _ => BinanceWsRoute::FuturesPublic,
        },
        v1::MarketType::Unspecified => return Err(BinanceWsError::InvalidFeedKey),
    };
    let topic = match family {
        v1::EventFamily::Trade => format!("{symbol}@trade"),
        v1::EventFamily::Bbo => format!("{symbol}@bookTicker"),
        v1::EventFamily::DepthDelta => format!("{symbol}@depth@100ms"),
        v1::EventFamily::DepthSnapshot => format!(
            "{symbol}@depth{}@100ms",
            transport
                .depth_levels()
                .ok_or(BinanceWsError::UnsupportedFeed)?
        ),
        v1::EventFamily::MarkPrice | v1::EventFamily::IndexPrice | v1::EventFamily::FundingRate
            if market == v1::MarketType::Futures =>
        {
            format!("{symbol}@markPrice@1s")
        }
        v1::EventFamily::Kline => {
            let interval = transport
                .interval_token()
                .ok_or(BinanceWsError::UnsupportedFeed)?;
            format!("{symbol}@kline_{interval}")
        }
        v1::EventFamily::Liquidation if market == v1::MarketType::Futures => {
            format!("{symbol}@forceOrder")
        }
        v1::EventFamily::TickerStats => format!("{symbol}@ticker"),
        _ => return Err(BinanceWsError::UnsupportedFeed),
    };
    Ok(BinanceWsTopic { route, topic })
}

pub fn build_combined_stream_url(
    base_url: &str,
    topics: &[String],
) -> Result<String, BinanceWsError> {
    if topics.is_empty() {
        return Err(BinanceWsError::EmptyTopics);
    }
    url::Url::parse(base_url).map_err(|_| BinanceWsError::InvalidBaseUrl)?;
    Ok(format!(
        "{}/stream?streams={}",
        base_url.trim_end_matches('/'),
        topics.join("/")
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BinanceSubscriptionAck {
    Success {
        request_id: u64,
    },
    Failure {
        request_id: Option<u64>,
        code: Option<i64>,
        message: String,
    },
    Data,
}

#[must_use]
pub fn classify_subscription_ack(text: &str) -> BinanceSubscriptionAck {
    let Some(frame) = envelope::parse(text) else {
        return BinanceSubscriptionAck::Data;
    };
    let request_id = envelope::unsigned(frame.id);
    if frame.result.is_some_and(envelope::is_null) {
        if let Some(request_id) = request_id {
            return BinanceSubscriptionAck::Success { request_id };
        }
    }
    if let Some(error) = envelope::value(frame.error) {
        if let Some(error) = error.as_object() {
            return BinanceSubscriptionAck::Failure {
                request_id,
                code: error.get("code").and_then(Value::as_i64),
                message: error
                    .get("msg")
                    .and_then(Value::as_str)
                    .unwrap_or("Binance subscription rejected")
                    .to_owned(),
            };
        }
    }
    BinanceSubscriptionAck::Data
}
