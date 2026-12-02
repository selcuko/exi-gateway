use super::{lexeme, trade_price, FactsError, FrameFacts, VenueFacts};
use crate::decimal::Decimal;
use exi_contract::v1;
use serde_json::Value;

pub struct Facts;
pub static FACTS: Facts = Facts;

impl VenueFacts for Facts {
    fn binary_subject(&self, market: v1::MarketType, json: &Value) -> Result<bool, FactsError> {
        Ok(self
            .frame(market, json)?
            .families
            .iter()
            .any(|family| matches!(family, v1::EventFamily::Trade | v1::EventFamily::Bbo)))
    }

    fn frame(&self, market: v1::MarketType, json: &Value) -> Result<FrameFacts, FactsError> {
        let mut out = FrameFacts {
            topic: json
                .get("stream")
                .and_then(Value::as_str)
                .map(str::to_owned),
            ..Default::default()
        };
        let body = json.get("data").unwrap_or(json);
        let topic = json.get("stream").and_then(Value::as_str);
        out.symbols.extend(
            body["s"]
                .as_str()
                .or_else(|| body.pointer("/o/s").and_then(Value::as_str))
                .or_else(|| topic.and_then(|topic| topic.split_once('@').map(|(symbol, _)| symbol)))
                .map(str::to_ascii_uppercase),
        );
        match body["e"].as_str() {
            Some("trade" | "aggTrade") => {
                out.families.push(v1::EventFamily::Trade);
                // This exact futures trade class
                // warns and succeeds without publishing; its meaning remains
                // unestablished. Its zero values are not market-price anchors.
                let zero = |value: &Value| {
                    lexeme(value)
                        .and_then(|value| Decimal::parse(&value))
                        .is_some_and(|value| value.unscaled == 0)
                };
                out.must_not_publish = market == v1::MarketType::Futures
                    && body["e"] == "trade"
                    && body["X"] == "NA"
                    && zero(&body["p"])
                    && zero(&body["q"]);
                if !out.must_not_publish {
                    if let Some(symbol) = body["s"].as_str() {
                        trade_price(&mut out, symbol, &body["p"]);
                    }
                }
            }
            Some("bookTicker") => out.families.push(v1::EventFamily::Bbo),
            Some("depthUpdate") => {
                // A numbered partial-book stream states its whole top N;
                // the unnumbered diff stream states changes only.
                let partial = topic
                    .and_then(|topic| topic.split_once("@depth"))
                    .is_some_and(|(_, suffix)| {
                        suffix.as_bytes().first().is_some_and(u8::is_ascii_digit)
                    });
                out.families.push(if partial {
                    v1::EventFamily::DepthSnapshot
                } else {
                    v1::EventFamily::DepthDelta
                });
            }
            Some("kline") if body.get("k").is_some() => {
                out.families.push(v1::EventFamily::Kline);
            }
            Some("markPriceUpdate") => {
                for (field, family) in [
                    ("p", v1::EventFamily::MarkPrice),
                    ("i", v1::EventFamily::IndexPrice),
                    ("r", v1::EventFamily::FundingRate),
                ] {
                    if body.get(field).is_some_and(|value| !value.is_null()) {
                        out.families.push(family);
                    }
                }
            }
            Some("forceOrder") if body.get("o").is_some() => {
                out.families.push(v1::EventFamily::Liquidation);
            }
            Some("24hrTicker") => out.families.push(v1::EventFamily::TickerStats),
            None if topic.is_some_and(|topic| topic.ends_with("@bookTicker"))
                || (body.get("s").and_then(Value::as_str).is_some()
                    && ["b", "B", "a", "A"]
                        .iter()
                        .all(|field| body.get(*field).is_some_and(|value| !value.is_null()))) =>
            {
                out.families.push(v1::EventFamily::Bbo);
            }
            None if body.get("lastUpdateId").is_some()
                && body.get("bids").is_some_and(Value::is_array)
                && body.get("asks").is_some_and(Value::is_array) =>
            {
                out.families.push(v1::EventFamily::DepthSnapshot);
            }
            _ => {}
        }
        // `m` is "the buyer is the maker": true means the taker sold.
        if let Some(maker) = body.get("m").and_then(Value::as_bool) {
            out.trade_sides.push(if maker {
                v1::MarketSide::Sell
            } else {
                v1::MarketSide::Buy
            });
        }
        Ok(out)
    }
}
