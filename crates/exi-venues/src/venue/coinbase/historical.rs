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
    let unresolved =
        |error: ProtocolError| HistoricalVenueError::NativeInstrument(error.to_string());
    let metadata = catalog::lookup_canonical(request.market, symbol)
        .map_err(unresolved)?
        .resolve(
            || HistoricalVenueError::CatalogNotRead,
            || unresolved(ProtocolError::UnknownInstrument(symbol.clone())),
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
