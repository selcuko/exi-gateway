use crate::venue::catalog::CatalogLookup;
use crate::venue::envelope;
use exi_contract::{v1, PublicFeedAdmission};
use serde_json::Value;
use thiserror::Error;

use super::catalog::catalog_lookup;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GateWsRoute {
    Spot,
    Futures,
}

impl GateWsRoute {
    #[must_use]
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Futures => "futures",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GateWsTopic {
    pub route: GateWsRoute,
    pub channel: String,
    pub payload: Vec<String>,
}

impl GateWsTopic {
    #[must_use]
    pub fn subscription_id(&self) -> String {
        format!("{}:{}", self.channel, self.payload.join(","))
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum GateWsError {
    #[error("invalid EXI feed key for Gate WebSocket mapping")]
    InvalidFeedKey,
    #[error("feed key is not a Gate instrument")]
    WrongVenue,
    #[error("Gate catalog projection is unavailable")]
    CatalogUnavailable,
    #[error("Gate catalog for this market has not been read yet")]
    CatalogNotLoaded,
    #[error("Gate catalog has no native instrument for this feed")]
    UnknownInstrument,
    #[error("Gate feed family or parameters are not WebSocket-supported")]
    UnsupportedFeed,
}

pub fn topic_for_admission(admission: &PublicFeedAdmission) -> Result<GateWsTopic, GateWsError> {
    if admission.venue() != v1::ExiVenue::Gateio {
        return Err(GateWsError::WrongVenue);
    }
    let market = admission.market_type();
    let route = match market {
        v1::MarketType::Spot => GateWsRoute::Spot,
        v1::MarketType::Futures => GateWsRoute::Futures,
        v1::MarketType::Unspecified => return Err(GateWsError::InvalidFeedKey),
    };
    let metadata = match catalog_lookup(market, admission.venue_symbol())
        .map_err(|_| GateWsError::CatalogUnavailable)?
    {
        CatalogLookup::Present(metadata) => metadata,
        CatalogLookup::NotLoaded => return Err(GateWsError::CatalogNotLoaded),
        CatalogLookup::Missing => return Err(GateWsError::UnknownInstrument),
    };
    if metadata.delivery
        || metadata
            .settlement_asset
            .as_deref()
            .is_some_and(|asset| asset != "USDT")
    {
        return Err(GateWsError::UnsupportedFeed);
    }

    let symbol = metadata.native_symbol.clone();
    let prefix = route.prefix();
    let (suffix, payload) = match admission.family() {
        v1::EventFamily::Trade => ("trades", vec![symbol]),
        v1::EventFamily::Bbo => ("book_ticker", vec![symbol]),
        v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot => {
            if admission.transport_parameters().depth_levels()
                != Some(exi_contract::GATE_ORDERBOOK_DEPTH_LEVELS)
            {
                return Err(GateWsError::UnsupportedFeed);
            }
            let mut payload = vec![symbol, "100ms".to_owned()];
            if market == v1::MarketType::Futures {
                payload.push(exi_contract::GATE_ORDERBOOK_DEPTH_LEVELS.to_string());
            }
            ("order_book_update", payload)
        }
        v1::EventFamily::Kline => (
            "candlesticks",
            vec![
                admission
                    .transport_parameters()
                    .interval_token()
                    .ok_or(GateWsError::UnsupportedFeed)?
                    .to_owned(),
                symbol,
            ],
        ),
        v1::EventFamily::TickerStats
        | v1::EventFamily::MarkPrice
        | v1::EventFamily::IndexPrice
        | v1::EventFamily::FundingRate
        | v1::EventFamily::OpenInterest => ("tickers", vec![symbol]),
        v1::EventFamily::Liquidation if admission.market_type() == v1::MarketType::Futures => {
            ("public_liquidates", vec![symbol])
        }
        _ => return Err(GateWsError::UnsupportedFeed),
    };
    Ok(GateWsTopic {
        route,
        channel: format!("{prefix}.{suffix}"),
        payload,
    })
}

#[must_use]
pub fn canonical_kline_interval(token: &str) -> Option<&'static str> {
    match token {
        "1m" => Some("1m"),
        "5m" => Some("5m"),
        "15m" => Some("15m"),
        "30m" => Some("30m"),
        "1h" => Some("1h"),
        "4h" => Some("4h"),
        "8h" => Some("8h"),
        "1d" => Some("1d"),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateControlFrame {
    Acknowledged {
        request_key: String,
        subscribe: bool,
    },
    Rejected {
        request_key: String,
        message: String,
    },
    Pong,
    Reconnect {
        message: String,
    },
    Data,
}

#[must_use]
pub fn classify_control_frame(text: &str) -> GateControlFrame {
    let Some(frame) = envelope::parse(text) else {
        return GateControlFrame::Data;
    };
    let channel = envelope::text(frame.channel).unwrap_or_default();
    if matches!(channel.as_ref(), "spot.pong" | "futures.pong") {
        return GateControlFrame::Pong;
    }
    let event = envelope::text(frame.event);
    if matches!(channel.as_ref(), "spot.system" | "futures.system")
        && event.as_deref() == Some("update")
    {
        if let Some(result) = envelope::value(frame.result) {
            if result.get("type").and_then(Value::as_str) == Some("upgrade") {
                return GateControlFrame::Reconnect {
                    message: result
                        .get("msg")
                        .and_then(Value::as_str)
                        .unwrap_or("Gate requested reconnect")
                        .to_owned(),
                };
            }
        }
    }
    if !matches!(event.as_deref(), Some("subscribe" | "unsubscribe")) {
        return GateControlFrame::Data;
    }
    let payload = envelope::value(frame.payload).map_or_else(String::new, |payload| {
        payload.as_array().map_or_else(String::new, |values| {
            values
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
    });
    let request_key = format!("{channel}:{payload}");
    let result = envelope::value(frame.result);
    let success = result
        .as_ref()
        .and_then(|result| result.get("status"))
        .and_then(Value::as_str)
        == Some("success")
        && frame.error.is_none_or(envelope::is_null);
    if success {
        GateControlFrame::Acknowledged {
            request_key,
            subscribe: event.as_deref() == Some("subscribe"),
        }
    } else {
        GateControlFrame::Rejected {
            request_key,
            message: envelope::value(frame.error)
                .and_then(|error| {
                    error
                        .get("message")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                })
                .unwrap_or_else(|| "Gate subscription rejected".to_owned()),
        }
    }
}
