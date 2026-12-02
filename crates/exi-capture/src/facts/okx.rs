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
        let channel = json.pointer("/arg/channel").and_then(Value::as_str);
        let mut out = FrameFacts {
            topic: channel.map(str::to_owned),
            ..Default::default()
        };
        use v1::EventFamily as F;
        out.families = match channel {
            Some("trades" | "trades-all") => vec![F::Trade],
            Some("bbo-tbt") => vec![F::Bbo],
            Some("books" | "books5") => match json["action"].as_str() {
                Some("snapshot") => vec![F::DepthSnapshot],
                Some("update") => vec![F::DepthDelta],
                _ => Vec::new(),
            },
            Some("tickers") => vec![F::TickerStats],
            Some("mark-price") => vec![F::MarkPrice],
            Some("index-tickers") => vec![F::IndexPrice],
            Some("funding-rate") => vec![F::FundingRate],
            Some("open-interest") => vec![F::OpenInterest],
            Some("liquidation-orders") => vec![F::Liquidation],
            Some(channel) if channel.starts_with("candle") => vec![F::Kline],
            _ => Vec::new(),
        };
        let arg_symbol = json.pointer("/arg/instId").and_then(Value::as_str);
        if let Some(rows) = json.get("data").and_then(Value::as_array) {
            for row in rows {
                let symbol = row.get("instId").and_then(Value::as_str).or(arg_symbol);
                if matches!(channel, Some("trades" | "trades-all")) {
                    if let Some(symbol) = symbol {
                        trade_price(&mut out, symbol, &row["px"]);
                    }
                    if let Some(side) = row.get("side").and_then(side) {
                        out.trade_sides.push(side);
                    }
                    if let Some(symbol) = symbol.filter(|_| market == v1::MarketType::Futures) {
                        quantity(&mut out, symbol, QuantityKind::Trade, &row["sz"]);
                    }
                }
                if matches!(channel, Some("books" | "books5" | "bbo-tbt")) {
                    let kind = if channel == Some("bbo-tbt") {
                        QuantityKind::Bbo
                    } else {
                        QuantityKind::Book
                    };
                    if let Some(symbol) = symbol.filter(|_| market == v1::MarketType::Futures) {
                        for field in ["bids", "asks"] {
                            if let Some(levels) = row.get(field).and_then(Value::as_array) {
                                for level in levels {
                                    quantity(&mut out, symbol, kind, &level[1]);
                                }
                            }
                        }
                    }
                }
                if channel == Some("liquidation-orders") {
                    if let (Some(symbol), Some(details)) =
                        (symbol, row.get("details").and_then(Value::as_array))
                    {
                        for detail in details {
                            quantity(&mut out, symbol, QuantityKind::Liquidation, &detail["sz"]);
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    // OKX linear USDT swaps state sizes in contracts of `ctVal * ctMult` base
    // units (https://www.okx.com/docs-v5/en/#public-data-rest-api-get-instruments).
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
                .ok_or("an OKX catalog body has no data")?;
            for row in rows {
                let Some(native) = row.get("instId").and_then(Value::as_str) else {
                    continue;
                };
                let Some(pair) = native.strip_suffix("-SWAP") else {
                    continue;
                };
                let Some((base, quote)) = pair.split_once('-') else {
                    continue;
                };
                if quote != "USDT"
                    || row["settleCcy"] != "USDT"
                    || row["ctType"] != "linear"
                    || row["ctValCcy"] != base
                {
                    continue;
                }
                let factors = match (
                    row.get("ctVal").and_then(lexeme),
                    row.get("ctMult").and_then(lexeme),
                ) {
                    (Some(value), Some(multiplier)) => vec![value, multiplier],
                    _ => Vec::new(),
                };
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
            "liquidation.quantity" => Some(QuantityKind::Liquidation),
            _ => None,
        }
    }
}
