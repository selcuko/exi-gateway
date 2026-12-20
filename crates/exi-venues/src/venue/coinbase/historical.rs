use exi_contract::v1;
use serde_json::value::RawValue;
use url::Url;

use crate::venue::historical::{
    build_kline, finish_funding_page, raw_financial_decimal, raw_i64, set_query,
    source_timestamp_ms, FundingHistoryVenue, FundingHistoryVenueError, FundingRatePage,
    FundingRatePageRequest, HistoricalVenueError, KlineClose, KlinePageRequest,
};
use crate::venue::RawObject;

use super::catalog;
use super::protocol::ProtocolError;

pub fn kline_request(
    url: &mut Url,
    request: &KlinePageRequest<'_>,
) -> Result<(), HistoricalVenueError> {
    let symbol = &request.instrument.venue_symbol;
    let (lookup, rechecking) = catalog::lookup_with_state(request.market, symbol)
        .map_err(|error| HistoricalVenueError::CatalogUnavailable(error.to_string()))?;
    let metadata = lookup.resolve(
        || HistoricalVenueError::CatalogNotRead,
        || {
            let missing = ProtocolError::UnknownInstrument(symbol.clone());
            if rechecking {
                HistoricalVenueError::CatalogUnavailable(format!(
                    "{missing} while no spot product is trading"
                ))
            } else {
                HistoricalVenueError::NativeInstrument(missing.to_string())
            }
        },
    )?;
    if metadata.alias.is_some() {
        return Err(HistoricalVenueError::NativeInstrument(
            "Coinbase product publishes only alias market data".to_owned(),
        ));
    }
    match request.market {
        v1::MarketType::Spot => {
            url.set_path(&format!(
                "/api/v3/brokerage/market/products/{}/candles",
                metadata.native
            ));
            set_query(
                url,
                &[
                    ("start", request.cursor_ms.div_euclid(1_000).to_string()),
                    (
                        "end",
                        request.end_inclusive_ms.div_euclid(1_000).to_string(),
                    ),
                    ("granularity", request.interval.wire.to_owned()),
                    ("limit", request.wire_page_size.min(350).to_string()),
                ],
            );
        }
        v1::MarketType::Futures => {
            url.set_path("/api/v2/public/get_tradingview_chart_data");
            set_query(
                url,
                &[
                    ("instrument_name", metadata.native.clone()),
                    ("start_timestamp", request.cursor_ms.to_string()),
                    ("end_timestamp", request.end_inclusive_ms.to_string()),
                    ("resolution", request.interval.wire.to_owned()),
                ],
            );
        }
        v1::MarketType::Unspecified => return Err(HistoricalVenueError::UnsupportedInterval),
    }
    Ok(())
}

pub struct FundingHistory;
pub static FUNDING_HISTORY: FundingHistory = FundingHistory;

#[derive(serde::Deserialize)]
struct FundingRow {
    timestamp: i64,
    interest_1h: Box<RawValue>,
}

impl FundingHistoryVenue for FundingHistory {
    fn funding_rate_request(
        &self,
        url: &mut Url,
        request: &FundingRatePageRequest<'_>,
    ) -> Result<(), FundingHistoryVenueError> {
        let symbol = &request.instrument.venue_symbol;
        let unresolved =
            |error: ProtocolError| FundingHistoryVenueError::NativeInstrument(error.to_string());
        let metadata = catalog::lookup_canonical(v1::MarketType::Futures, symbol)
            .map_err(unresolved)?
            .resolve(
                || FundingHistoryVenueError::CatalogNotRead,
                || unresolved(ProtocolError::UnknownInstrument(symbol.clone())),
            )?;
        url.set_path("/api/v2/public/get_funding_rate_history");
        // The gateway omits a row stamped exactly at start_timestamp and keeps one
        // at end_timestamp, so these bounds read the half-open window.
        set_query(
            url,
            &[
                ("instrument_name", metadata.native.clone()),
                ("start_timestamp", (request.start_ms - 1).to_string()),
                ("end_timestamp", (request.end_exclusive_ms - 1).to_string()),
            ],
        );
        Ok(())
    }

    fn decode_funding_rates(
        &self,
        body: &[u8],
        request: &FundingRatePageRequest<'_>,
    ) -> Result<FundingRatePage, FundingHistoryVenueError> {
        let envelope: RawObject = serde_json::from_slice(body).map_err(|_| {
            FundingHistoryVenueError::MalformedResponse("invalid Coinbase funding-history JSON")
        })?;
        let rows: Vec<FundingRow> = serde_json::from_str(
            envelope
                .get("result")
                .ok_or(FundingHistoryVenueError::MalformedResponse(
                    "Coinbase funding-history response has no result",
                ))?
                .get(),
        )
        .map_err(|_| {
            FundingHistoryVenueError::MalformedResponse("invalid Coinbase funding-history result")
        })?;
        let rates = rows
            .into_iter()
            .map(|row| {
                Ok(v1::HistoricalFundingRate {
                    funding_time: Some(source_timestamp_ms(row.timestamp)),
                    rate: Some(raw_financial_decimal(&row.interest_1h)?),
                    mark_price: None,
                    rate_type: None,
                    interval_ms: Some(3_600_000),
                })
            })
            .collect::<Result<Vec<_>, FundingHistoryVenueError>>()?;
        finish_funding_page(rates, request, false, u32::MAX)
    }
}

fn malformed(field: &'static str) -> HistoricalVenueError {
    HistoricalVenueError::MalformedResponse(field)
}

fn rows<T: serde::de::DeserializeOwned>(
    object: &RawObject,
    field: &'static str,
) -> Result<T, HistoricalVenueError> {
    serde_json::from_str(object.get(field).ok_or_else(|| malformed(field))?.get())
        .map_err(|_| malformed(field))
}

pub fn decode_exchange_time(
    body: &[u8],
    market: v1::MarketType,
) -> Result<i64, HistoricalVenueError> {
    let object: RawObject = serde_json::from_slice(body).map_err(|_| malformed("JSON"))?;
    match market {
        v1::MarketType::Spot => raw_i64(
            object
                .get("epochMillis")
                .ok_or_else(|| malformed("epochMillis"))?,
        ),
        v1::MarketType::Futures => rows(&object, "result"),
        v1::MarketType::Unspecified => Err(malformed("market")),
    }
}

pub fn decode_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
    let envelope: RawObject = serde_json::from_slice(body).map_err(|_| malformed("JSON"))?;
    let mut candles = match request.market {
        v1::MarketType::Spot => {
            let rows: Vec<RawObject> = rows(&envelope, "candles")?;
            rows.into_iter()
                .map(|row| {
                    let start = raw_i64(row.get("start").ok_or_else(|| malformed("start"))?)?
                        .checked_mul(1_000)
                        .ok_or(HistoricalVenueError::TimestampOutOfRange)?;
                    build_kline(
                        start,
                        KlineClose::Unstated,
                        request.interval,
                        row.get("open").ok_or_else(|| malformed("open"))?,
                        row.get("high").ok_or_else(|| malformed("high"))?,
                        row.get("low").ok_or_else(|| malformed("low"))?,
                        row.get("close").ok_or_else(|| malformed("close"))?,
                        row.get("volume").ok_or_else(|| malformed("volume"))?,
                        None,
                        None,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?
        }
        v1::MarketType::Futures => {
            let result: RawObject = rows(&envelope, "result")?;
            let status: String = rows(&result, "status")?;
            if status == "no_data" {
                return Ok((Vec::new(), false));
            }
            if status != "ok" {
                return Err(malformed("global history status"));
            }
            let ticks: Vec<i64> = rows(&result, "ticks")?;
            let open: Vec<Box<RawValue>> = rows(&result, "open")?;
            let high: Vec<Box<RawValue>> = rows(&result, "high")?;
            let low: Vec<Box<RawValue>> = rows(&result, "low")?;
            let close: Vec<Box<RawValue>> = rows(&result, "close")?;
            let volume: Vec<Box<RawValue>> = rows(&result, "volume")?;
            let cost: Vec<Box<RawValue>> = rows(&result, "cost")?;
            if [
                open.len(),
                high.len(),
                low.len(),
                close.len(),
                volume.len(),
                cost.len(),
            ]
            .iter()
            .any(|length| *length != ticks.len())
            {
                return Err(malformed("global history array lengths"));
            }
            ticks
                .into_iter()
                .enumerate()
                .map(|(index, tick)| {
                    build_kline(
                        tick,
                        KlineClose::Unstated,
                        request.interval,
                        &open[index],
                        &high[index],
                        &low[index],
                        &close[index],
                        &volume[index],
                        Some(&cost[index]),
                        None,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?
        }
        v1::MarketType::Unspecified => return Err(malformed("market")),
    };
    // Both observed endpoints include their end bucket. The caller's window
    // is half-open; never admit that boundary candle into this page.
    candles.retain(|candle| {
        candle.open_time.as_ref().is_some_and(|timestamp| {
            timestamp.epoch_value >= request.cursor_ms
                && timestamp.epoch_value < request.page_end_exclusive_ms
        })
    });
    candles.sort_by_key(|candle| {
        candle
            .open_time
            .as_ref()
            .map(|timestamp| timestamp.epoch_value)
    });
    if candles
        .windows(2)
        .any(|pair| pair[0].open_time == pair[1].open_time)
    {
        return Err(malformed("duplicate candle key"));
    }
    if candles.len() > request.wire_page_size as usize {
        return Err(malformed("history page exceeded requested window"));
    }
    Ok((candles, false))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// One global catalog row hand-authored from Coinbase's published
    /// instrument schema. It is synthetic and holds no venue or account fact.
    const SYNTHETIC_CATALOG: &[u8] = br#"{"jsonrpc":"2.0","result":[{"instrument_name":"ETH_USDC-PERPETUAL","kind":"future","instrument_type":"linear","base_currency":"ETH","quote_currency":"USDC","settlement_currency":"USDC","counter_currency":"USDC","settlement_period":"perpetual","tick_size":0.01,"tick_size_steps":[],"is_active":true,"state":"open","contract_size":0.0001,"qty_tick_size":0.0001,"min_trade_amount":0.0001,"price_index":"ETH_USDC"}]}"#;

    fn observed_at() -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: 1_792_703_206_256,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        }
    }

    fn instrument() -> v1::InstrumentIdentity {
        v1::InstrumentIdentity {
            instrument_id: exi_contract::format_instrument_id(
                v1::ExiVenue::Coinbase,
                v1::MarketType::Futures,
                "ETHUSDCPERP",
            ),
            venue: v1::ExiVenue::Coinbase as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: "ETHUSDCPERP".to_owned(),
        }
    }

    /// The gateway's mark-price history answers only a subset of options, so
    /// the admitted perpetuals declare no reader.
    #[test]
    fn futures_declares_funding_history_but_no_mark_price_history() {
        use crate::venue::public_seam::PublicVenue;

        let adapter = &super::super::VENUE;
        assert!(
            adapter
                .mark_price_history(v1::MarketType::Futures)
                .is_none(),
            "Coinbase's mark-price history serves only selected options"
        );
        assert!(
            adapter.funding_history(v1::MarketType::Futures).is_some(),
            "Coinbase's gateway serves hourly funding history"
        );
    }

    /// The reader asks one millisecond before its half-open window because the
    /// gateway omits a row stamped exactly at `start_timestamp`, and each row's
    /// `interest_1h` becomes one settled hourly rate.
    #[test]
    fn funding_history_reads_hourly_interest_over_the_half_open_window() {
        catalog::decode_catalog(v1::MarketType::Futures, &[SYNTHETIC_CATALOG], observed_at())
            .expect("the synthetic Coinbase global catalog decodes");
        let instrument = instrument();
        let start_ms = 1_792_681_200_000;
        let end_ms = start_ms + 6 * 3_600_000;
        let boundaries = Vec::new();
        let request = FundingRatePageRequest {
            instrument: &instrument,
            start_ms,
            end_exclusive_ms: end_ms,
            observed_at_ms: end_ms,
            page_size: 10,
            boundary_rows: &boundaries,
        };
        let mut url = Url::parse("https://drb.coinbase.com").expect("the gateway origin parses");
        FUNDING_HISTORY
            .funding_rate_request(&mut url, &request)
            .expect("the synthetic catalog resolves the funding request");
        assert_eq!(url.path(), "/api/v2/public/get_funding_rate_history");
        let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        assert_eq!(
            query.get("instrument_name").map(String::as_str),
            Some("ETH_USDC-PERPETUAL")
        );
        let expected_start = (start_ms - 1).to_string();
        let expected_end = (end_ms - 1).to_string();
        assert_eq!(
            query.get("start_timestamp"),
            Some(&expected_start),
            "the gateway omits a row stamped exactly at start_timestamp"
        );
        assert_eq!(
            query.get("end_timestamp"),
            Some(&expected_end),
            "the gateway keeps a row stamped exactly at end_timestamp"
        );

        let body = br#"{"jsonrpc":"2.0","result":[{"timestamp":1792681200000,"index_price":2411.07,"interest_8h":-1.1e-5,"interest_1h":0.0001,"prev_index_price":2407.8},{"timestamp":1792684800000,"index_price":2396.25,"interest_8h":-8.1e-7,"interest_1h":-0.000025,"prev_index_price":2411.07}]}"#;
        let page = FUNDING_HISTORY
            .decode_funding_rates(body, &request)
            .expect("the documented funding answer decodes");
        assert_eq!(page.rates.len(), 2);
        assert_eq!(
            page.rates[0]
                .funding_time
                .as_ref()
                .map(|time| time.epoch_value),
            Some(1_792_681_200_000)
        );
        assert_eq!(
            crate::venue::format_venue_decimal(page.rates[0].rate.as_ref().expect("a rate"))
                .expect("the rate formats"),
            "0.0001"
        );
        assert_eq!(
            crate::venue::format_venue_decimal(page.rates[1].rate.as_ref().expect("a rate"))
                .expect("the rate formats"),
            "-0.000025"
        );
        assert_eq!(page.rates[0].interval_ms, Some(3_600_000));
    }
}
