use super::{side, trade_price, FactsError, FrameFacts, VenueFacts};
use exi_contract::v1;
use serde_json::Value;

pub struct Facts;
pub static FACTS: Facts = Facts;

impl VenueFacts for Facts {
    fn frame(&self, market: v1::MarketType, json: &Value) -> Result<FrameFacts, FactsError> {
        let topic = match market {
            v1::MarketType::Spot => json.get("channel"),
            v1::MarketType::Futures => json.get("feed"),
            v1::MarketType::Unspecified => None,
        }
        .and_then(Value::as_str);
        let mut out = FrameFacts {
            topic: topic.map(str::to_owned),
            no_publishable_facts: market == v1::MarketType::Spot && topic == Some("status"),
            // Kraken sends the latest trades once on subscription as a
            // `trade_snapshot` (https://docs.kraken.com/api/docs/futures-api/websocket/trade):
            // history, which states the live chain's first predecessor.
            history: topic == Some("trade_snapshot"),
            ..Default::default()
        };
        use v1::EventFamily as F;
        out.families = match (market, topic) {
            (_, Some("trade" | "trade_snapshot")) => vec![F::Trade],
            (v1::MarketType::Spot, Some("ticker")) => vec![F::Bbo, F::TickerStats],
            (v1::MarketType::Spot, Some("ohlc")) => vec![F::Kline],
            (v1::MarketType::Spot, Some("book")) => match json["type"].as_str() {
                Some("snapshot") => vec![F::DepthSnapshot],
                Some("update") => vec![F::DepthDelta],
                _ => Vec::new(),
            },
            (v1::MarketType::Futures, Some("book_snapshot")) => vec![F::DepthSnapshot],
            (v1::MarketType::Futures, Some("book")) => vec![F::DepthDelta],
            (v1::MarketType::Futures, Some("ticker")) => {
                let mut families = Vec::new();
                for (field, family) in [
                    ("bid", F::Bbo),
                    ("last", F::TickerStats),
                    ("markPrice", F::MarkPrice),
                    ("index", F::IndexPrice),
                    ("relative_funding_rate", F::FundingRate),
                    ("openInterest", F::OpenInterest),
                ] {
                    if json.get(field).is_some_and(|value| !value.is_null()) {
                        families.push(family);
                    }
                }
                families
            }
            _ => Vec::new(),
        };
        if market == v1::MarketType::Futures
            && topic == Some("trade")
            && matches!(
                json["type"].as_str(),
                Some("liquidation" | "partialLiquidation" | "termination")
            )
        {
            out.families.push(F::Liquidation);
        }
        if matches!(topic, Some("trade" | "trade_snapshot")) {
            if let Some(side) = json.get("side").and_then(side) {
                out.trade_sides.push(side);
            }
            for field in ["data", "trades"] {
                if let Some(rows) = json.get(field).and_then(Value::as_array) {
                    out.trade_sides
                        .extend(rows.iter().filter_map(|row| row.get("side").and_then(side)));
                }
            }
        }
        // Subscription history is not a price reference for the capture window.
        if topic == Some("trade") {
            match market {
                v1::MarketType::Spot => {
                    if let Some(rows) = json["data"].as_array() {
                        for row in rows {
                            if let Some(symbol) = row["symbol"].as_str() {
                                trade_price(&mut out, symbol, &row["price"]);
                            }
                        }
                    }
                }
                v1::MarketType::Futures => {
                    if let Some(symbol) = json["product_id"].as_str() {
                        trade_price(&mut out, symbol, &json["price"]);
                    }
                }
                v1::MarketType::Unspecified => {}
            }
        }
        // Kraken's public futures quantities are base quantities on the wire;
        // they are not contract counts.
        Ok(out)
    }
}
