use super::{side, trade_price, FactsError, FrameFacts, VenueFacts};
use exi_contract::v1;
use serde_json::Value;

pub struct Facts;
pub static FACTS: Facts = Facts;

impl VenueFacts for Facts {
    fn binary_subject(&self, market: v1::MarketType, json: &Value) -> Result<bool, FactsError> {
        Ok(json
            .get("topic")
            .and_then(Value::as_str)
            .is_some_and(|topic| {
                topic.starts_with("publicTrade.")
                    || (market == v1::MarketType::Futures && topic.starts_with("tickers."))
                    || (market == v1::MarketType::Spot && topic.starts_with("orderbook.1."))
            }))
    }

    fn frame(&self, market: v1::MarketType, json: &Value) -> Result<FrameFacts, FactsError> {
        let mut out = FrameFacts {
            topic: json.get("topic").and_then(Value::as_str).map(str::to_owned),
            ..Default::default()
        };
        let body = json.get("data").unwrap_or(json);
        let topic = json.get("topic").and_then(Value::as_str);
        out.symbols.extend(
            topic
                .and_then(|topic| topic.rsplit_once('.').map(|(_, symbol)| symbol))
                .map(str::to_owned),
        );
        if topic.is_some_and(|topic| topic.starts_with("orderbook.")) {
            out.families.push(
                if topic.is_some_and(|topic| topic.starts_with("orderbook.1.")) {
                    v1::EventFamily::Bbo
                } else if json["type"] == "snapshot" {
                    v1::EventFamily::DepthSnapshot
                } else if json["type"] == "delta" {
                    v1::EventFamily::DepthDelta
                } else {
                    return Err("Bybit book has no recognized source update type".into());
                },
            );
        } else if topic.is_some_and(|topic| topic.starts_with("kline.")) {
            if body.as_array().is_some_and(|rows| !rows.is_empty()) {
                out.families.push(v1::EventFamily::Kline);
            }
        } else if topic.is_some_and(|topic| topic.starts_with("tickers.")) {
            // Ticker deltas carry only changed fields; their topic alone
            // cannot establish that a family has a source payload.
            for (fields, family) in [
                (
                    &["bid1Price", "bid1Size", "ask1Price", "ask1Size"][..],
                    v1::EventFamily::Bbo,
                ),
                (&["markPrice"][..], v1::EventFamily::MarkPrice),
                (&["indexPrice"][..], v1::EventFamily::IndexPrice),
                (&["fundingRate"][..], v1::EventFamily::FundingRate),
                (&["openInterest"][..], v1::EventFamily::OpenInterest),
                (
                    &[
                        "lastPrice",
                        "price24hPcnt",
                        "highPrice24h",
                        "lowPrice24h",
                        "volume24h",
                        "turnover24h",
                    ][..],
                    v1::EventFamily::TickerStats,
                ),
            ] {
                if fields
                    .iter()
                    .any(|field| body.get(*field).is_some_and(|value| !value.is_null()))
                {
                    out.families.push(family);
                }
            }
            out.no_publishable_facts = market == v1::MarketType::Futures
                && json["type"] == "delta"
                && body.as_object().is_some_and(|fields| {
                    fields.len() == 2
                        && fields.contains_key("symbol")
                        && fields.contains_key("tickDirection")
                })
                && body["symbol"].as_str()
                    == topic.and_then(|topic| topic.strip_prefix("tickers."))
                && matches!(
                    body["tickDirection"].as_str(),
                    Some("ZeroPlusTick" | "ZeroMinusTick")
                );
        }
        if out
            .topic
            .as_deref()
            .is_some_and(|topic| topic.starts_with("publicTrade."))
        {
            if let Some(rows) = body.as_array() {
                if !rows.is_empty() {
                    out.families.push(v1::EventFamily::Trade);
                }
                for row in rows {
                    if let Some(symbol) = row["s"].as_str() {
                        trade_price(&mut out, symbol, &row["p"]);
                    }
                }
            }
        }
        if let Some(rows) = body.as_array() {
            out.trade_sides
                .extend(rows.iter().filter_map(|row| row.get("S").and_then(side)));
        } else if let Some(side) = body.get("S").and_then(side) {
            out.trade_sides.push(side);
        }
        Ok(out)
    }
}
