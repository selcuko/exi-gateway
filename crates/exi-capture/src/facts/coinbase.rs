//! Independent Advanced Trade and global public envelopes.
//! Spot: https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels
//! Global: https://docs.cdp.coinbase.com/api-reference/coinbase-deribit-app-api/websocket/trades/tradesinstrument_nameinterval
//! Global linear USDC book, BBO and open-interest amounts are in base coin.

use super::{
    lexeme, quantity, trade_price, FactsError, FrameFacts, QuantityFactors, QuantityKind,
    VenueFacts,
};
use exi_contract::v1;
use serde_json::Value;

pub struct Facts;
pub static FACTS: Facts = Facts;

impl VenueFacts for Facts {
    fn frame(&self, market: v1::MarketType, json: &Value) -> Result<FrameFacts, FactsError> {
        let mut out = FrameFacts::default();
        if market == v1::MarketType::Spot {
            let channel = json.get("channel").and_then(Value::as_str);
            out.topic = channel
                .filter(|channel| !matches!(*channel, "subscriptions" | "heartbeats"))
                .map(str::to_owned);
            for event in json["events"].as_array().into_iter().flatten() {
                match channel {
                    Some("market_trades") => {
                        out.families.push(v1::EventFamily::Trade);
                        for trade in event["trades"].as_array().into_iter().flatten() {
                            if let Some(native) = trade["product_id"].as_str() {
                                trade_price(&mut out, native, &trade["price"]);
                            }
                            // Advanced Trade states the maker's side; EXI's
                            // trade side names the taker.
                            if let Some(side) = match trade["side"].as_str() {
                                Some("BUY") => Some(v1::MarketSide::Sell),
                                Some("SELL") => Some(v1::MarketSide::Buy),
                                _ => None,
                            } {
                                out.trade_sides.push(side);
                            }
                        }
                    }
                    Some("ticker" | "ticker_batch") => {
                        out.families.push(v1::EventFamily::TickerStats);
                    }
                    Some("l2_data") => match event["type"].as_str() {
                        Some("snapshot") => out.families.push(v1::EventFamily::DepthSnapshot),
                        Some("update") => out.families.push(v1::EventFamily::DepthDelta),
                        _ => {}
                    },
                    Some("candles") => out.families.push(v1::EventFamily::Kline),
                    _ => {}
                }
            }
        } else if market == v1::MarketType::Futures && json["method"] == "subscription" {
            let channel = json.pointer("/params/channel").and_then(Value::as_str);
            out.topic = channel.map(str::to_owned);
            let data = &json["params"]["data"];
            match channel.and_then(|channel| channel.split('.').next()) {
                Some("trades") => {
                    out.families.push(v1::EventFamily::Trade);
                    for trade in data.as_array().into_iter().flatten() {
                        if let Some(native) = trade["instrument_name"].as_str() {
                            trade_price(&mut out, native, &trade["price"]);
                            quantity(&mut out, native, QuantityKind::Trade, &trade["contracts"]);
                            if trade.get("liquidation").is_some() {
                                out.families.push(v1::EventFamily::Liquidation);
                                quantity(
                                    &mut out,
                                    native,
                                    QuantityKind::Liquidation,
                                    &trade["contracts"],
                                );
                            }
                        }
                        if let Some(side) = match trade["direction"].as_str() {
                            Some("buy") => Some(v1::MarketSide::Buy),
                            Some("sell") => Some(v1::MarketSide::Sell),
                            _ => None,
                        } {
                            out.trade_sides.push(side);
                        }
                    }
                }
                Some("book") => match data["type"].as_str() {
                    Some("snapshot") => out.families.push(v1::EventFamily::DepthSnapshot),
                    Some("change") => out.families.push(v1::EventFamily::DepthDelta),
                    _ => {}
                },
                Some("ticker") => {
                    for (field, family) in [
                        ("best_bid_price", v1::EventFamily::Bbo),
                        ("mark_price", v1::EventFamily::MarkPrice),
                        ("index_price", v1::EventFamily::IndexPrice),
                        ("current_funding", v1::EventFamily::FundingRate),
                        ("open_interest", v1::EventFamily::OpenInterest),
                        ("stats", v1::EventFamily::TickerStats),
                    ] {
                        if data.get(field).is_some_and(|value| !value.is_null()) {
                            out.families.push(family);
                        }
                    }
                }
                Some("chart") => out.families.push(v1::EventFamily::Kline),
                _ => {}
            }
        }
        Ok(out)
    }

    fn binary_subject(&self, market: v1::MarketType, json: &Value) -> Result<bool, FactsError> {
        Ok(if market == v1::MarketType::Spot {
            matches!(json["channel"].as_str(), Some("market_trades" | "l2_data"))
        } else {
            json["method"] == "subscription"
                && json
                    .pointer("/params/channel")
                    .and_then(Value::as_str)
                    .is_some_and(|channel| channel.starts_with("trades."))
        })
    }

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
            for row in json["result"]
                .as_array()
                .ok_or("global catalog states no result array")?
            {
                if row["kind"] != "future"
                    || row["instrument_type"] != "linear"
                    || row["quote_currency"] != "USDC"
                    || row["settlement_currency"] != "USDC"
                    || row["counter_currency"] != "USDC"
                    || row["settlement_period"] != "perpetual"
                {
                    continue;
                }
                let (Some(native), Some(base)) = (
                    row["instrument_name"].as_str(),
                    row["base_currency"].as_str(),
                ) else {
                    continue;
                };
                if native != format!("{base}_USDC-PERPETUAL") {
                    continue;
                }
                out.push(QuantityFactors {
                    native_symbol: native.to_owned(),
                    canonical_symbol: format!("{base}USDCPERP"),
                    factors: row
                        .get("contract_size")
                        .and_then(lexeme)
                        .into_iter()
                        .collect(),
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
            "liquidation.quantity" => Some(QuantityKind::Liquidation),
            _ => None,
        }
    }

    fn unestablished_value(&self, _market: v1::MarketType, field: &str) -> bool {
        // Native percentage semantics without an independent unit-to-wire
        // witness are not rescued by coincidentally matching another literal.
        field == "stats.price_change_percentage"
    }
}
