use crate::venue::envelope;
use exi_contract::v1;
use exi_contract::{
    bybit_kline_interval_token, canonical_bybit_kline_interval, PublicFeedAdmission,
};
use thiserror::Error;

pub const BYBIT_SPOT_WS_URL: &str = "wss://stream.bybit.com/v5/public/spot";
pub const BYBIT_FUTURES_WS_URL: &str = "wss://stream.bybit.com/v5/public/linear";
pub const BYBIT_SPOT_DISCOVERY_URL: &str =
    "https://api.bybit.com/v5/market/instruments-info?category=spot";
pub const BYBIT_FUTURES_DISCOVERY_URL: &str =
    "https://api.bybit.com/v5/market/instruments-info?category=linear";
pub const MAX_ARGS_PER_SUBSCRIBE: usize = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BybitWsRoute {
    Spot,
    Futures,
}

impl BybitWsRoute {
    #[must_use]
    pub const fn url(self) -> &'static str {
        match self {
            Self::Spot => BYBIT_SPOT_WS_URL,
            Self::Futures => BYBIT_FUTURES_WS_URL,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BybitWsTopic {
    pub route: BybitWsRoute,
    pub topic: String,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum BybitWsError {
    #[error("invalid EXI feed key for Bybit WebSocket mapping")]
    InvalidFeedKey,
    #[error("feed key is not a Bybit instrument")]
    WrongVenue,
    #[error("Bybit feed family or parameters are not WebSocket-supported")]
    UnsupportedFeed,
}

#[must_use]
pub fn kline_interval_token(interval: &str) -> Option<&'static str> {
    bybit_kline_interval_token(interval)
}

pub(super) fn canonical_kline_interval(token: &str) -> Option<&'static str> {
    canonical_bybit_kline_interval(token)
}

pub fn topic_for_admission(admission: &PublicFeedAdmission) -> Result<BybitWsTopic, BybitWsError> {
    if admission.venue() != v1::ExiVenue::Bybit {
        return Err(BybitWsError::WrongVenue);
    }
    let market = admission.market_type();
    let family = admission.family();
    let transport = admission.transport_parameters();
    let route = match market {
        v1::MarketType::Spot => BybitWsRoute::Spot,
        v1::MarketType::Futures => BybitWsRoute::Futures,
        v1::MarketType::Unspecified => return Err(BybitWsError::InvalidFeedKey),
    };
    let symbol = admission.venue_symbol();
    let topic = match family {
        v1::EventFamily::Trade => format!("publicTrade.{symbol}"),
        v1::EventFamily::Bbo if market == v1::MarketType::Spot => {
            format!("orderbook.1.{symbol}")
        }
        v1::EventFamily::Bbo | v1::EventFamily::TickerStats => format!("tickers.{symbol}"),
        v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot => {
            let levels = transport
                .depth_levels()
                .ok_or(BybitWsError::UnsupportedFeed)?;
            format!("orderbook.{levels}.{symbol}")
        }
        v1::EventFamily::MarkPrice
        | v1::EventFamily::IndexPrice
        | v1::EventFamily::FundingRate
        | v1::EventFamily::OpenInterest
            if market == v1::MarketType::Futures =>
        {
            format!("tickers.{symbol}")
        }
        v1::EventFamily::Kline => {
            let interval = transport
                .interval_token()
                .ok_or(BybitWsError::UnsupportedFeed)?;
            format!("kline.{interval}.{symbol}")
        }
        v1::EventFamily::Liquidation if market == v1::MarketType::Futures => {
            format!("allLiquidation.{symbol}")
        }
        _ => return Err(BybitWsError::UnsupportedFeed),
    };
    Ok(BybitWsTopic { route, topic })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BybitControlFrame {
    SubscriptionSuccess {
        request_id: Option<String>,
        subscribe: bool,
    },
    SubscriptionFailure {
        request_id: Option<String>,
        message: String,
    },
    Pong {
        request_id: Option<String>,
    },
    Disconnect {
        message: String,
    },
    Data,
}

#[must_use]
pub fn classify_control_frame(text: &str) -> BybitControlFrame {
    let Some(frame) = envelope::parse(text) else {
        return BybitControlFrame::Data;
    };
    let operation = envelope::text(frame.op);
    let request_id = envelope::text(frame.req_id)
        .filter(|request_id| !request_id.is_empty())
        .map(|request_id| request_id.into_owned());
    let is_pong = operation.as_deref() == Some("pong")
        || (operation.as_deref() == Some("ping")
            && envelope::boolean(frame.success) == Some(true)
            && envelope::text(frame.ret_msg).as_deref() == Some("pong"));
    if is_pong {
        return BybitControlFrame::Pong { request_id };
    }
    if operation.as_deref() == Some("disconnect") {
        return BybitControlFrame::Disconnect {
            message: envelope::text(frame.msg).map_or_else(
                || "Bybit requested disconnect".to_owned(),
                |message| message.into_owned(),
            ),
        };
    }
    if !matches!(operation.as_deref(), Some("subscribe" | "unsubscribe")) {
        return BybitControlFrame::Data;
    }
    match envelope::boolean(frame.success) {
        Some(true) => BybitControlFrame::SubscriptionSuccess {
            request_id,
            subscribe: operation.as_deref() == Some("subscribe"),
        },
        Some(false) => BybitControlFrame::SubscriptionFailure {
            request_id,
            message: envelope::text(frame.ret_msg).map_or_else(
                || "Bybit subscription rejected".to_owned(),
                |message| message.into_owned(),
            ),
        },
        None => BybitControlFrame::SubscriptionFailure {
            request_id,
            message: "Bybit subscription acknowledgement missing success field".to_owned(),
        },
    }
}
