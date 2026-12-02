use super::{
    lexeme, quantity, side, trade_price, FactsError, FrameFacts, QuantityFactors, QuantityKind,
    VenueFacts,
};
use exi_contract::v1;
use serde_json::Value;

pub struct Facts;
pub static FACTS: Facts = Facts;

impl VenueFacts for Facts {
    fn frame(&self, market: v1::MarketType, json: &Value) -> Result<FrameFacts, FactsError> {
        let topic = json.get("topic").and_then(Value::as_str);
        let mut out = FrameFacts {
            topic: topic.map(str::to_owned),
            ..Default::default()
        };
        let Some((channel, topic_symbol)) = topic.and_then(|topic| topic.split_once(':')) else {
            return Ok(out);
        };
        use v1::EventFamily as F;
        out.families = match channel {
            "/market/match" | "/contractMarket/execution" => vec![F::Trade],
            "/spotMarket/level1" | "/contractMarket/tickerV2" => vec![F::Bbo],
            "/market/level2" | "/contractMarket/level2" => vec![F::DepthDelta],
            "/market/snapshot" | "/contractMarket/snapshot" => vec![F::TickerStats],
            "/market/candles" | "/contractMarket/limitCandle" => vec![F::Kline],
            "/contract/instrument" => match json["subject"].as_str() {
                Some("mark.index.price") => vec![F::MarkPrice, F::IndexPrice],
                Some("funding.rate") => vec![F::FundingRate],
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        let data = &json["data"];
        let symbol = data
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or(topic_symbol);
        if channel.ends_with("/match") || channel.ends_with("/execution") {
            trade_price(&mut out, symbol, &data["price"]);
            if let Some(side) = data.get("side").and_then(side) {
                out.trade_sides.push(side);
            }
            if market == v1::MarketType::Futures {
                quantity(&mut out, symbol, QuantityKind::Trade, &data["size"]);
            }
        }
        if market != v1::MarketType::Futures {
            return Ok(out);
        }
        match channel {
            "/contractMarket/tickerV2" | "/contractMarket/ticker" => {
                for field in ["bestBidSize", "bestAskSize"] {
                    quantity(&mut out, symbol, QuantityKind::Bbo, &data[field]);
                }
            }
            "/contractMarket/level2" => {
                // `change` is "price,side,size" in one string.
                if let Some(change) = data.get("change").and_then(Value::as_str) {
                    let parts: Vec<_> = change.split(',').collect();
                    if let [price, _, size] = parts.as_slice() {
                        out.decimal_tokens
                            .extend([(*price).to_owned(), (*size).to_owned()]);
                        quantity(
                            &mut out,
                            symbol,
                            QuantityKind::Book,
                            &Value::String((*size).to_owned()),
                        );
                    }
                }
            }
            "/contractMarket/limitCandle" => {
                let native = topic_symbol
                    .split_once('_')
                    .map(|(symbol, _)| symbol)
                    .ok_or("a KuCoin candle topic names no instrument")?;
                quantity(
                    &mut out,
                    native,
                    QuantityKind::CandleVolume,
                    &data["candles"][6],
                );
            }
            _ => {}
        }
        Ok(out)
    }

    // Noninverse KuCoin perpetuals state sizes in contracts of `multiplier`
    // base units (https://www.kucoin.com/docs/rest/futures-trading/market-data/get-symbols-list).
    fn factors(
        &self,
        market: v1::MarketType,
        bodies: &[&[u8]],
    ) -> Result<Vec<QuantityFactors>, FactsError> {
        let mut out = Vec::new();
        if market != v1::MarketType::Futures {
            return Ok(out);
        }
        for body in bodies {
            let json: Value = serde_json::from_slice(body)?;
            let rows = json
                .get("data")
                .and_then(Value::as_array)
                .ok_or("a KuCoin catalog body has no data")?;
            for row in rows {
                if row.get("isInverse").and_then(Value::as_bool) != Some(false) {
                    continue;
                }
                let (Some(native), Some(base), Some(quote)) = (
                    row["symbol"].as_str(),
                    row["baseCurrency"].as_str(),
                    row["quoteCurrency"].as_str(),
                ) else {
                    continue;
                };
                // These witnesses cover perpetuals; dated contracts are not inferred.
                if !row["expireDate"].is_null() {
                    continue;
                }
                let factors = row.get("multiplier").and_then(lexeme).into_iter().collect();
                out.push(QuantityFactors {
                    native_symbol: native.to_owned(),
                    canonical_symbol: format!("{base}{quote}"),
                    factors,
                });
            }
        }
        Ok(out)
    }

    fn scaled_quantity(&self, market: v1::MarketType, field: &str) -> Option<QuantityKind> {
        if market != v1::MarketType::Futures {
            return None;
        }
        match field {
            "trade.quantity" => Some(QuantityKind::Trade),
            "bbo.bid_quantity" | "bbo.ask_quantity" => Some(QuantityKind::Bbo),
            "level.quantity" => Some(QuantityKind::Book),
            "kline.volume" => Some(QuantityKind::CandleVolume),
            _ => None,
        }
    }
}
