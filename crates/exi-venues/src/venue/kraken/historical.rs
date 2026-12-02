//! Kraken's historical reader: the Kline page request it builds, the
//! exchange-time and Kline responses it reads.

use std::collections::BTreeMap;

use exi_contract::v1;
use serde::Deserialize;
use serde_json::value::RawValue;
use url::Url;

use super::catalog::catalog_lookup;

use crate::venue::historical::{
    build_kline, build_mark_price_kline, contract_timestamp_ceil_ms, finish_funding_page,
    raw_financial_decimal, raw_i64, raw_u32, rfc3339_epoch_ms, set_query, source_timestamp_ms,
    FundingHistoryVenue, FundingHistoryVenueError, FundingRatePage, FundingRatePageRequest,
    HistoricalInterval, HistoricalVenueError, KlineClose, KlinePageRequest, MarkPriceHistoryVenue,
};

pub struct FundingHistory;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FundingResponse {
    result: String,
    server_time: String,
    rates: Vec<FundingRate>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FundingRate {
    timestamp: String,
    relative_funding_rate: Box<RawValue>,
}

impl FundingHistoryVenue for FundingHistory {
    fn funding_rate_request(
        &self,
        url: &mut Url,
        request: &FundingRatePageRequest<'_>,
    ) -> Result<(), FundingHistoryVenueError> {
        let native = native_symbol(v1::MarketType::Futures, &request.instrument.venue_symbol)
            .map_err(|error| match error {
                HistoricalVenueError::CatalogNotRead => FundingHistoryVenueError::CatalogNotRead,
                error => FundingHistoryVenueError::NativeInstrument(error.to_string()),
            })?;
        // The endpoint accepts only a symbol; EXI pages the returned list locally.
        // https://docs.kraken.com/api-reference/historical-funding-rates/historical-funding-rates
        url.set_path("/derivatives/api/v3/historical-funding-rates");
        set_query(url, &[("symbol", native)]);
        Ok(())
    }

    fn decode_funding_rates(
        &self,
        body: &[u8],
        request: &FundingRatePageRequest<'_>,
    ) -> Result<FundingRatePage, FundingHistoryVenueError> {
        let response: FundingResponse = serde_json::from_slice(body).map_err(|_| {
            FundingHistoryVenueError::MalformedResponse("invalid Kraken funding history")
        })?;
        if response.result != "success" {
            return Err(FundingHistoryVenueError::MalformedResponse(
                "Kraken funding history reports an upstream failure",
            ));
        }
        let time_ms = |value: &str| {
            rfc3339_epoch_ms(value, "invalid Kraken funding timestamp").map_err(|_| {
                FundingHistoryVenueError::MalformedResponse("invalid Kraken funding timestamp")
            })
        };
        let server_time_ms = time_ms(&response.server_time)?;
        let native_rates = response
            .rates
            .into_iter()
            .map(|row| {
                let period_start_ms = time_ms(&row.timestamp)?;
                Ok((row, period_start_ms))
            })
            .collect::<Result<Vec<_>, FundingHistoryVenueError>>()?;
        let oldest_period_start_ms = native_rates
            .iter()
            .map(|(_, period_start_ms)| *period_start_ms)
            .min();
        if let Some(oldest) = oldest_period_start_ms.filter(|oldest| request.start_ms < *oldest) {
            return Err(FundingHistoryVenueError::OutsideVenueRetention {
                oldest_retained_time: Some(source_timestamp_ms(oldest)),
                detail: "Kraken's returned funding list begins after the requested start",
            });
        }
        let mut rates = Vec::new();
        for (row, period_start_ms) in native_rates {
            // Kraken states the period start. Settlement is its documented period end.
            let funding_time_ms = period_start_ms + super::declaration::FUNDING_PERIOD_MS;
            if !(request.start_ms..request.end_exclusive_ms).contains(&funding_time_ms)
                || funding_time_ms > server_time_ms
            {
                continue;
            }
            rates.push(v1::HistoricalFundingRate {
                funding_time: Some(source_timestamp_ms(funding_time_ms)),
                rate: Some(raw_financial_decimal(&row.relative_funding_rate)?),
                mark_price: None,
                rate_type: None,
                interval_ms: None,
            });
        }
        finish_funding_page(rates, request, false, u32::MAX)
    }
}

pub struct MarkHistory;

impl MarkPriceHistoryVenue for MarkHistory {
    fn page_cap(&self) -> u32 {
        exi_contract::MAX_HISTORICAL_KLINE_PAGE_SIZE
    }

    fn mark_price_kline_request(
        &self,
        url: &mut Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError> {
        price_kline_request(url, request, "mark")
    }

    fn decode_mark_price_klines(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<Vec<v1::HistoricalMarkPriceKline>, HistoricalVenueError> {
        let response: KrakenFuturesKlineResponse<'_> = serde_json::from_slice(body)
            .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Kraken mark candles"))?;
        response
            .candles
            .into_iter()
            .map(|row| {
                build_mark_price_kline(
                    row.time,
                    request.interval,
                    row.open,
                    row.high,
                    row.low,
                    row.close,
                )
            })
            .collect()
    }
}

pub(super) fn price_kline_request(
    url: &mut Url,
    request: &KlinePageRequest<'_>,
    tick_type: &str,
) -> Result<(), HistoricalVenueError> {
    let native = native_symbol(request.market, &request.instrument.venue_symbol)?;
    url.set_path(&format!(
        "/api/charts/v1/{tick_type}/{native}/{}",
        request.interval.wire
    ));
    set_query(
        url,
        &[
            ("from", request.cursor_ms.div_euclid(1_000).to_string()),
            ("to", request.end_inclusive_ms.div_euclid(1_000).to_string()),
            ("count", request.page_size.to_string()),
        ],
    );
    Ok(())
}

#[derive(Debug, Deserialize)]
struct KrakenSpotServerTime {
    error: Vec<String>,
    result: KrakenSpotServerTimeValue,
}

#[derive(Debug, Deserialize)]
struct KrakenSpotServerTimeValue {
    #[serde(rename = "unixtime")]
    unix_time: i64,
}

#[derive(Debug, Deserialize)]
struct KrakenFuturesServerTime {
    result: String,
    #[serde(rename = "serverTime")]
    server_time: String,
}

#[derive(Debug, Deserialize)]
struct KrakenSpotKlineResponse<'a> {
    error: Vec<String>,
    #[serde(borrow)]
    result: BTreeMap<String, &'a RawValue>,
}

fn decode_kraken_spot_klines(
    body: &[u8],
    interval: HistoricalInterval,
    expected_native_symbol: &str,
) -> Result<Vec<v1::HistoricalKline>, HistoricalVenueError> {
    let response: KrakenSpotKlineResponse<'_> = serde_json::from_slice(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Kraken Spot kline JSON"))?;
    if !response.error.is_empty() {
        return Err(HistoricalVenueError::MalformedResponse(
            "Kraken Spot kline response reports an upstream failure",
        ));
    }
    let mut row_sets = response
        .result
        .into_iter()
        .filter(|(name, _)| name != "last")
        .collect::<Vec<_>>();
    if row_sets.len() != 1 {
        return Err(HistoricalVenueError::MalformedResponse(
            "Kraken Spot kline response has an ambiguous pair",
        ));
    }
    let (wire_symbol, rows) = row_sets.pop().expect("validated one Kraken Spot row set");
    if wire_symbol != expected_native_symbol {
        return Err(HistoricalVenueError::MalformedResponse(
            "Kraken Spot kline response symbol is wrong",
        ));
    }
    let rows: Vec<Vec<&RawValue>> = serde_json::from_str(rows.get())
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Kraken Spot kline rows"))?;
    rows.into_iter()
        .map(|row| {
            if row.len() < 8 {
                return Err(HistoricalVenueError::MalformedResponse(
                    "Kraken Spot kline row is too short",
                ));
            }
            let open_ms = raw_i64(row[0])?
                .checked_mul(1_000)
                .ok_or(HistoricalVenueError::TimestampOutOfRange)?;
            build_kline(
                open_ms,
                KlineClose::Unstated,
                interval,
                row[1],
                row[2],
                row[3],
                row[4],
                row[6],
                None,
                Some(raw_u32(row[7])?),
            )
        })
        .collect()
}

#[derive(Debug, Deserialize)]
struct KrakenFuturesKlineResponse<'a> {
    #[serde(borrow)]
    candles: Vec<KrakenFuturesKline<'a>>,
    more_candles: bool,
}

#[derive(Debug, Deserialize)]
struct KrakenFuturesKline<'a> {
    time: i64,
    #[serde(borrow)]
    open: &'a RawValue,
    #[serde(borrow)]
    high: &'a RawValue,
    #[serde(borrow)]
    low: &'a RawValue,
    #[serde(borrow)]
    close: &'a RawValue,
    #[serde(borrow)]
    volume: &'a RawValue,
}

fn decode_kraken_futures_klines(
    body: &[u8],
    interval: HistoricalInterval,
) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
    let response: KrakenFuturesKlineResponse<'_> = serde_json::from_slice(body).map_err(|_| {
        HistoricalVenueError::MalformedResponse("invalid Kraken Futures kline JSON")
    })?;
    let klines = response
        .candles
        .into_iter()
        .map(|row| {
            build_kline(
                row.time,
                KlineClose::Unstated,
                interval,
                row.open,
                row.high,
                row.low,
                row.close,
                row.volume,
                None,
                None,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((klines, response.more_candles))
}

fn native_symbol(
    market: v1::MarketType,
    venue_symbol: &str,
) -> Result<String, HistoricalVenueError> {
    catalog_lookup(market, venue_symbol)
        .map_err(|error| {
            HistoricalVenueError::NativeInstrument(format!(
                "Kraken native instrument cannot be resolved: {error}"
            ))
        })?
        .resolve(
            || HistoricalVenueError::CatalogNotRead,
            || {
                HistoricalVenueError::NativeInstrument(
                    "Kraken instrument is absent from the catalog".to_owned(),
                )
            },
        )
        .map(|native| native.native_symbol.clone())
}

pub fn kline_request(
    url: &mut Url,
    request: &KlinePageRequest<'_>,
) -> Result<(), HistoricalVenueError> {
    let native = native_symbol(request.market, &request.instrument.venue_symbol)?;
    match request.market {
        v1::MarketType::Spot => {
            url.set_path("/0/public/OHLC");
            set_query(
                url,
                &[
                    ("pair", native),
                    ("interval", request.interval.wire.to_owned()),
                    ("since", request.cursor_ms.div_euclid(1_000).to_string()),
                ],
            );
        }
        v1::MarketType::Futures => {
            url.set_path(&format!(
                "/api/charts/v1/trade/{}/{}",
                native, request.interval.wire
            ));
            set_query(
                url,
                &[
                    ("from", request.cursor_ms.div_euclid(1_000).to_string()),
                    ("to", request.end_inclusive_ms.div_euclid(1_000).to_string()),
                    ("count", request.page_size.to_string()),
                ],
            );
        }
        v1::MarketType::Unspecified => unreachable!("validated market is concrete"),
    }
    Ok(())
}

pub fn decode_exchange_time(
    body: &[u8],
    market: v1::MarketType,
) -> Result<i64, HistoricalVenueError> {
    match market {
        v1::MarketType::Futures => {
            let response: KrakenFuturesServerTime = serde_json::from_slice(body).map_err(|_| {
                HistoricalVenueError::MalformedResponse("invalid Kraken Futures time response")
            })?;
            if response.result != "success" {
                return Err(HistoricalVenueError::MalformedResponse(
                    "Kraken Futures time response reports an upstream failure",
                ));
            }
            rfc3339_epoch_ms(
                &response.server_time,
                "Kraken Futures time response has an invalid timestamp",
            )
        }
        _ => {
            let response: KrakenSpotServerTime = serde_json::from_slice(body).map_err(|_| {
                HistoricalVenueError::MalformedResponse("invalid Kraken Spot time response")
            })?;
            if !response.error.is_empty() {
                return Err(HistoricalVenueError::MalformedResponse(
                    "Kraken Spot time response reports an upstream failure",
                ));
            }
            response
                .result
                .unix_time
                .checked_mul(1_000)
                .ok_or(HistoricalVenueError::TimestampOutOfRange)
        }
    }
}

pub fn decode_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
    match request.market {
        v1::MarketType::Futures => decode_kraken_futures_klines(body, request.interval),
        _ => {
            let native = native_symbol(v1::MarketType::Spot, &request.instrument.venue_symbol)?;
            let klines = decode_kraken_spot_klines(body, request.interval, &native)?;
            let first_open_ms = klines
                .first()
                .and_then(|kline| kline.open_time.as_ref())
                .map(contract_timestamp_ceil_ms)
                .transpose()?;
            if let Some(first_open_ms) =
                first_open_ms.filter(|open_ms| *open_ms > request.cursor_ms)
            {
                return Err(HistoricalVenueError::OutsideVenueRetention {
                    oldest_retained_time: Some(source_timestamp_ms(first_open_ms)),
                    detail: "Kraken Spot OHLC retention does not cover the requested cursor",
                });
            }
            Ok((klines, false))
        }
    }
}
