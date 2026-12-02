use super::{
    lexeme, quantity, trade_price, FactsError, FrameFacts, QuantityFactors, QuantityKind,
    VenueFacts,
};
use crate::decimal::Decimal;
use exi_contract::v1;
use serde_json::Value;

pub struct Facts;
pub static FACTS: Facts = Facts;

impl VenueFacts for Facts {
    fn binary_envelope(
        &self,
        market: v1::MarketType,
        payload: &[u8],
    ) -> Result<Option<FrameFacts>, FactsError> {
        if market != v1::MarketType::Spot {
            return Ok(None);
        }
        // PushDataV3ApiWrapper's channel is field 1 in the venue's schema:
        // https://github.com/mexcdevelop/websocket-proto/tree/7b8ac7a6681f28551612a5a7cefbb7e09b56bb85
        // Read no body, price, quantity or time from the binary message.
        let Some(channel) = protobuf_channel(payload)? else {
            return Ok(None);
        };
        let family = if channel.starts_with("spot@public.aggre.deals.v3.api.pb@")
            || channel.starts_with("spot@public.deals.v3.api.pb@")
        {
            v1::EventFamily::Trade
        } else if channel.starts_with("spot@public.aggre.bookTicker.v3.api.pb@")
            || channel.starts_with("spot@public.bookTicker.v3.api.pb@")
        {
            v1::EventFamily::Bbo
        } else if channel.starts_with("spot@public.aggre.depth.v3.api.pb@")
            || channel.starts_with("spot@public.increase.depth.v3.api.pb@")
        {
            v1::EventFamily::DepthDelta
        } else if channel.starts_with("spot@public.limit.depth.v3.api.pb@") {
            v1::EventFamily::DepthSnapshot
        } else if channel.starts_with("spot@public.kline.v3.api.pb@") {
            v1::EventFamily::Kline
        } else {
            return Ok(None);
        };
        let mut parts = channel.rsplit('@');
        let symbol = if matches!(
            family,
            v1::EventFamily::Kline | v1::EventFamily::DepthSnapshot
        ) {
            parts.nth(1)
        } else {
            parts.next()
        };
        Ok(Some(FrameFacts {
            topic: Some(channel.to_owned()),
            families: vec![family],
            symbols: symbol.map(str::to_owned).into_iter().collect(),
            ..Default::default()
        }))
    }

    fn binary_subject(&self, market: v1::MarketType, json: &Value) -> Result<bool, FactsError> {
        Ok(market == v1::MarketType::Futures
            && matches!(
                json.get("channel").and_then(Value::as_str),
                Some("push.deal" | "push.ticker")
            ))
    }

    fn frame(&self, market: v1::MarketType, json: &Value) -> Result<FrameFacts, FactsError> {
        // `rs.` channels are MEXC's answers to EXI's own requests, not topics.
        let channel = json
            .get("channel")
            .and_then(Value::as_str)
            .filter(|channel| !channel.starts_with("rs."));
        let mut out = FrameFacts {
            topic: channel.map(str::to_owned),
            symbols: json["symbol"]
                .as_str()
                .map(|symbol| symbol.replace('_', ""))
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let body = json.get("data").unwrap_or(json);
        if market == v1::MarketType::Futures {
            match channel {
                Some("push.deal") => {
                    if body.is_object() || body.as_array().is_some_and(|rows| !rows.is_empty()) {
                        out.families.push(v1::EventFamily::Trade);
                    }
                }
                Some("push.depth") => out.families.push(v1::EventFamily::DepthDelta),
                Some("push.depth.full") => out.families.push(v1::EventFamily::DepthSnapshot),
                Some("push.kline") => out.families.push(v1::EventFamily::Kline),
                Some("push.funding.rate") if body.get("rate").is_some() => {
                    out.families.push(v1::EventFamily::FundingRate);
                }
                Some("push.ticker") => {
                    for (field, family) in [
                        ("fairPrice", v1::EventFamily::MarkPrice),
                        ("indexPrice", v1::EventFamily::IndexPrice),
                        ("holdVol", v1::EventFamily::OpenInterest),
                        ("lastPrice", v1::EventFamily::TickerStats),
                    ] {
                        if body.get(field).is_some_and(|value| !value.is_null()) {
                            out.families.push(family);
                        }
                    }
                }
                _ => {}
            }
        }
        let mut take = |element: &Value| {
            let side = match element.get("T").and_then(Value::as_i64) {
                Some(1) => Some(v1::MarketSide::Buy),
                Some(2) => Some(v1::MarketSide::Sell),
                _ => None,
            };
            if let Some(side) = side {
                out.trade_sides.push(side);
            }
        };
        match body {
            Value::Array(rows) => rows.iter().for_each(&mut take),
            other => take(other),
        }
        // MEXC's public channels state contract volumes: deal v, depth
        // quantities, Kline q and ticker holdVol and volume24 ("according to
        // the count"; on 2026-10-13 BTC_USDT volume24 × contractSize 0.0001
        // matched amount24 / lastPrice within 1 %). The raw USDT-M catalog's
        // contractSize supplies the base-asset conversion, never EXI's output.
        // https://mexcdevelop.github.io/apidocs/contract_v1_en/#public-channels
        // https://www.mexc.com/learn/article/quick-guide-to-futures-information-terminology-and-trade-futures-with-confidence/2
        if market == v1::MarketType::Futures {
            let symbol = json.get("symbol").and_then(Value::as_str);
            if let Some(symbol) = symbol {
                match channel {
                    Some("push.deal") => {
                        let rows = match body {
                            Value::Array(rows) => rows.as_slice(),
                            other => std::slice::from_ref(other),
                        };
                        for row in rows {
                            trade_price(&mut out, symbol, &row["p"]);
                            quantity(&mut out, symbol, QuantityKind::Trade, &row["v"]);
                        }
                    }
                    Some("push.depth" | "push.depth.full") => {
                        for side in ["bids", "asks"] {
                            if let Some(levels) = body.get(side).and_then(Value::as_array) {
                                for level in levels {
                                    quantity(&mut out, symbol, QuantityKind::Book, &level[1]);
                                }
                            }
                        }
                    }
                    Some("push.kline") => {
                        quantity(&mut out, symbol, QuantityKind::CandleVolume, &body["q"]);
                    }
                    Some("push.ticker") => {
                        quantity(
                            &mut out,
                            symbol,
                            QuantityKind::OpenInterest,
                            &body["holdVol"],
                        );
                        quantity(
                            &mut out,
                            symbol,
                            QuantityKind::TickerVolume,
                            &body["volume24"],
                        );
                    }
                    _ => {}
                }
            }
        }
        out.requires_contract_catalog = !out.quantities.is_empty();
        Ok(out)
    }

    fn scaled_quantity(&self, market: v1::MarketType, field: &str) -> Option<QuantityKind> {
        if market != v1::MarketType::Futures {
            return None;
        }
        match field {
            "trade.quantity" => Some(QuantityKind::Trade),
            "level.quantity" => Some(QuantityKind::Book),
            "kline.volume" => Some(QuantityKind::CandleVolume),
            "interest.open_interest" => Some(QuantityKind::OpenInterest),
            "stats.volume_24h" => Some(QuantityKind::TickerVolume),
            _ => None,
        }
    }

    // The raw detail response names baseCoin/quoteCoin/settleCoin/contractSize.
    // USDT-M size is token quantity; Coin-M size is USD and is not this witness:
    // https://mexcdevelop.github.io/apidocs/contract_v1_en/#get-the-contract-information
    // https://www.mexc.com/learn/article/quick-guide-to-futures-information-terminology-and-trade-futures-with-confidence/2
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
            if json["success"] != true || json["code"] != 0 {
                return Err("MEXC raw catalog is not a successful detail response".into());
            }
            for row in json["data"]
                .as_array()
                .ok_or("MEXC detail states no data array")?
            {
                let (Some(native), Some(base), Some(quote), Some(settle)) = (
                    row["symbol"].as_str(),
                    row["baseCoin"].as_str(),
                    row["quoteCoin"].as_str(),
                    row["settleCoin"].as_str(),
                ) else {
                    continue;
                };
                if quote != "USDT"
                    || settle != "USDT"
                    || base.is_empty()
                    || base == quote
                    || native != format!("{base}_{quote}")
                {
                    continue;
                }
                let factors = row
                    .get("contractSize")
                    .and_then(lexeme)
                    .filter(|size| Decimal::parse(size).is_some_and(|size| size.unscaled > 0))
                    .into_iter()
                    .collect();
                out.push(QuantityFactors {
                    native_symbol: native.to_owned(),
                    canonical_symbol: format!("{base}{quote}"),
                    factors,
                });
            }
        }
        Ok(out)
    }
}

fn protobuf_varint(payload: &[u8], offset: &mut usize) -> Result<u64, FactsError> {
    let mut value = 0_u64;
    for shift in (0..64).step_by(7) {
        let byte = *payload.get(*offset).ok_or("truncated MEXC envelope")?;
        *offset += 1;
        if shift == 63 && byte > 1 {
            return Err("MEXC envelope varint exceeds u64".into());
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err("MEXC envelope varint does not end".into())
}

fn protobuf_channel(payload: &[u8]) -> Result<Option<&str>, FactsError> {
    let mut offset = 0;
    while offset < payload.len() {
        let key = protobuf_varint(payload, &mut offset)?;
        if key >> 3 == 0 {
            return Err("MEXC envelope field number is zero".into());
        }
        let size = match key & 7 {
            0 => {
                protobuf_varint(payload, &mut offset)?;
                continue;
            }
            1 => 8,
            2 => usize::try_from(protobuf_varint(payload, &mut offset)?)?,
            5 => 4,
            _ => return Err("unsupported MEXC envelope wire type".into()),
        };
        let end = offset
            .checked_add(size)
            .ok_or("MEXC envelope size overflow")?;
        let field = payload
            .get(offset..end)
            .ok_or("truncated MEXC envelope field")?;
        if key >> 3 == 1 && key & 7 == 2 {
            if field.len() > 1024 {
                return Err("MEXC envelope channel exceeds 1024 bytes".into());
            }
            return Ok(Some(std::str::from_utf8(field)?));
        }
        offset = end;
    }
    Ok(None)
}
