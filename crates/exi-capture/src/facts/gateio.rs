//! Gate's public JSON, independently read from its documented envelopes.
//! https://www.gate.com/docs/developers/apiv4/ws/en/
//! https://www.gate.com/docs/developers/futures/ws/en/
//! https://www.gate.com/docs/apiv4/index.html: quanto_multiplier converts
//! the stated contract count to the selected direct perpetual's base quantity.

use super::{
    lexeme, quantity, side, trade_price, FactsError, FrameFacts, QuantityFactors, QuantityKind,
    VenueFacts,
};
use crate::decimal::Decimal;
use exi_contract::v1;
use serde_json::Value;

pub struct Facts;
pub static FACTS: Facts = Facts;

impl VenueFacts for Facts {
    fn frame(&self, market: v1::MarketType, json: &Value) -> Result<FrameFacts, FactsError> {
        let mut out = FrameFacts::default();
        if json["event"] != "update" {
            return Ok(out);
        }
        let channel = json["channel"].as_str();
        out.topic = channel.map(str::to_owned);
        let result = &json["result"];
        out.families = match channel {
            Some("spot.trades" | "futures.trades") => vec![v1::EventFamily::Trade],
            Some("spot.book_ticker" | "futures.book_ticker") => vec![v1::EventFamily::Bbo],
            Some("spot.order_book_update" | "futures.order_book_update") => {
                vec![v1::EventFamily::DepthDelta]
            }
            Some("spot.candlesticks" | "futures.candlesticks") => vec![v1::EventFamily::Kline],
            Some("spot.tickers") => vec![v1::EventFamily::TickerStats],
            Some("futures.tickers") => vec![
                v1::EventFamily::MarkPrice,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::FundingRate,
                v1::EventFamily::OpenInterest,
                v1::EventFamily::TickerStats,
            ],
            _ => Vec::new(),
        };
        if channel == Some("spot.trades") {
            if let Some(native) = result["currency_pair"].as_str() {
                trade_price(&mut out, native, &result["price"]);
            }
            if let Some(side) = side(&result["side"]) {
                out.trade_sides.push(side);
            }
        }
        if market == v1::MarketType::Futures {
            match channel {
                Some("futures.trades") => {
                    for row in result.as_array().into_iter().flatten() {
                        if let Some(native) = row["contract"].as_str() {
                            trade_price(&mut out, native, &row["price"]);
                            if let Some(size) = row
                                .get("size")
                                .and_then(lexeme)
                                .and_then(|size| Decimal::parse(&size))
                            {
                                out.trade_sides.push(if size.unscaled < 0 {
                                    v1::MarketSide::Sell
                                } else {
                                    v1::MarketSide::Buy
                                });
                                if let Some(unscaled) = size.unscaled.checked_abs() {
                                    quantity(
                                        &mut out,
                                        native,
                                        QuantityKind::Trade,
                                        &Value::String(
                                            Decimal {
                                                unscaled,
                                                scale: size.scale,
                                            }
                                            .render(),
                                        ),
                                    );
                                } // Outside exact judge bounds: no quantity witness, never a guessed value.
                            }
                        }
                    }
                }
                Some("futures.book_ticker") => {
                    if let Some(native) = result["s"].as_str() {
                        quantity(&mut out, native, QuantityKind::Bbo, &result["B"]);
                        quantity(&mut out, native, QuantityKind::Bbo, &result["A"]);
                    }
                }
                Some("futures.order_book_update") => {
                    if let Some(native) = result["s"].as_str() {
                        for field in ["b", "a"] {
                            for row in result[field].as_array().into_iter().flatten() {
                                quantity(&mut out, native, QuantityKind::Book, &row["s"]);
                            }
                        }
                    }
                }
                Some("futures.candlesticks") => {
                    for row in result.as_array().into_iter().flatten() {
                        if let Some((_, native)) =
                            row["n"].as_str().and_then(|name| name.split_once('_'))
                        {
                            quantity(&mut out, native, QuantityKind::CandleVolume, &row["v"]);
                        }
                    }
                }
                // `total_size` is open interest in contracts: Gate's 2025-12-09
                // changelog lists it among the contract-count fields.
                // https://www.gate.com/docs/developers/futures/ws/en/#changelog
                Some("futures.tickers") => {
                    for row in result.as_array().into_iter().flatten() {
                        if let Some(native) = row["contract"].as_str() {
                            quantity(
                                &mut out,
                                native,
                                QuantityKind::OpenInterest,
                                &row["total_size"],
                            );
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(out)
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
            for row in json
                .as_array()
                .ok_or("Gate futures catalog states no array")?
            {
                if row["type"] != "direct" {
                    continue;
                }
                let Some(native) = row["name"].as_str() else {
                    continue;
                };
                let Some((base, "USDT")) = native.split_once('_') else {
                    continue;
                };
                out.push(QuantityFactors {
                    native_symbol: native.to_owned(),
                    canonical_symbol: format!("{base}USDT"),
                    factors: row
                        .get("quanto_multiplier")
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
            "bbo.bid_quantity" | "bbo.ask_quantity" => Some(QuantityKind::Bbo),
            "level.quantity" => Some(QuantityKind::Book),
            "kline.volume" => Some(QuantityKind::CandleVolume),
            "interest.open_interest" => Some(QuantityKind::OpenInterest),
            _ => None,
        }
    }
}
