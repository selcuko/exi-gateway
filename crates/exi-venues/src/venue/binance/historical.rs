//! Binance's historical reader: the Kline page request it builds, the
//! exchange-time and Kline responses it reads.

use exi_contract::v1;
use exi_contract::ValidateContract;
use serde::Deserialize;
use serde_json::value::RawValue;
use url::Url;

use crate::venue::historical::{
    decode_array_klines, set_query, ArrayKlineCloseColumn, ArrayKlineLayout, HistoricalVenueError,
    KlinePageRequest, MillisecondServerTime,
};
use crate::venue::historical::{
    source_timestamp_ms, FundingHistoryVenue, FundingHistoryVenueError, FundingRatePage,
    FundingRatePageRequest,
};
use crate::venue::parse_venue_decimal;

pub struct FundingHistory;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SettledFunding {
    symbol: String,
    funding_time: i64,
    funding_rate: Box<RawValue>,
    #[serde(default)]
    mark_price: Option<Box<RawValue>>,
    #[serde(default)]
    rate_type: Option<String>,
}

impl FundingHistoryVenue for FundingHistory {
    fn funding_rate_request(
        &self,
        url: &mut Url,
        request: &FundingRatePageRequest<'_>,
    ) -> Result<(), FundingHistoryVenueError> {
        let coin = super::history::coin_symbol(&request.instrument.venue_symbol);
        if request.instrument.venue_symbol.contains('_')
            && !request.instrument.venue_symbol.ends_with("_PERP")
        {
            return Err(FundingHistoryVenueError::NativeInstrument(
                "dated contracts have no settled funding".to_owned(),
            ));
        }
        if coin {
            *url = super::history::coin_origin(url);
        }
        url.set_path(if coin {
            "/dapi/v1/fundingRate"
        } else {
            "/fapi/v1/fundingRate"
        });
        set_query(
            url,
            &[
                ("symbol", request.instrument.venue_symbol.clone()),
                ("startTime", request.start_ms.to_string()),
                ("endTime", (request.end_exclusive_ms - 1).to_string()),
                ("limit", request.wire_page_size(1000).to_string()),
            ],
        );
        Ok(())
    }

    fn decode_funding_rates(
        &self,
        body: &[u8],
        request: &FundingRatePageRequest<'_>,
    ) -> Result<FundingRatePage, FundingHistoryVenueError> {
        let rows: Vec<SettledFunding> = serde_json::from_slice(body).map_err(|_| {
            FundingHistoryVenueError::MalformedResponse("invalid funding history response")
        })?;
        let mut rates = Vec::with_capacity(rows.len());
        for row in rows {
            if row.symbol != request.instrument.venue_symbol
                || !(request.start_ms..request.end_exclusive_ms).contains(&row.funding_time)
            {
                return Err(FundingHistoryVenueError::MalformedResponse(
                    "funding history symbol, window or chronology disagrees",
                ));
            }
            let rate = v1::HistoricalFundingRate {
                funding_time: Some(source_timestamp_ms(row.funding_time)),
                rate: Some(parse_venue_decimal(row.funding_rate.get().as_bytes())?),
                mark_price: row
                    .mark_price
                    .as_deref()
                    // Older settlements state an empty string when no mark was published.
                    .filter(|value| value.get() != "\"\"")
                    .map(|value| parse_venue_decimal(value.get().as_bytes()))
                    .transpose()?,
                // "Regular" is the ordinary settlement other venues leave unlabelled;
                // "Special" (stock-dividend extra rate) keeps its label.
                rate_type: row.rate_type.filter(|kind| kind != "Regular"),
                interval_ms: None,
            };
            rate.validate_contract()?;
            rates.push(rate);
        }
        crate::venue::historical::finish_funding_page(rates, request, false, 1000)
    }
}

/// Binance rows are arrays: open time, open, high, low, close, volume,
/// close time (the candle's last millisecond), quote volume, trade count, and
/// more.
const KLINE_LAYOUT: ArrayKlineLayout = ArrayKlineLayout {
    required_columns: 9,
    close_column: ArrayKlineCloseColumn::LastMillisecond(6),
    trade_count_column: Some(8),
};

pub fn kline_request(
    url: &mut Url,
    request: &KlinePageRequest<'_>,
) -> Result<(), HistoricalVenueError> {
    match request.market {
        v1::MarketType::Spot => url.set_path("/api/v3/klines"),
        v1::MarketType::Futures
            if super::history::coin_symbol(&request.instrument.venue_symbol) =>
        {
            *url = super::history::coin_origin(url);
            url.set_path("/dapi/v1/klines");
        }
        v1::MarketType::Futures => url.set_path("/fapi/v1/klines"),
        v1::MarketType::Unspecified => unreachable!("validated market is concrete"),
    }
    set_query(
        url,
        &[
            ("symbol", request.instrument.venue_symbol.to_owned()),
            ("interval", request.interval.wire.to_owned()),
            ("startTime", request.cursor_ms.to_string()),
            (
                "endTime",
                if super::history::coin_symbol(&request.instrument.venue_symbol) {
                    request
                        .end_inclusive_ms
                        .min(request.cursor_ms.saturating_add(200 * 86_400_000 - 1))
                        .to_string()
                } else {
                    request.end_inclusive_ms.to_string()
                },
            ),
            // Binance weighs a futures Kline request by its limit.
            ("limit", request.window_page_size()?.to_string()),
        ],
    );
    Ok(())
}

pub fn decode_exchange_time(
    body: &[u8],
    _market: v1::MarketType,
) -> Result<i64, HistoricalVenueError> {
    Ok(serde_json::from_slice::<MillisecondServerTime>(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid exchange-time response"))?
        .server_time_ms)
}

pub fn decode_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
    // Old Spot outage candles can state a shortened or zero-length close.
    // Their canonical interval boundary is derived; their values stay unchanged.
    let layout = ArrayKlineLayout {
        close_column: if request.market == v1::MarketType::Spot {
            ArrayKlineCloseColumn::IntervalBoundary(6)
        } else {
            KLINE_LAYOUT.close_column
        },
        ..KLINE_LAYOUT
    };
    if super::history::coin_symbol(&request.instrument.venue_symbol) {
        let rows: Vec<Vec<&RawValue>> = serde_json::from_slice(body).map_err(|_| {
            HistoricalVenueError::MalformedResponse("invalid COIN-M candle response")
        })?;
        let klines = rows
            .into_iter()
            .map(|row| {
                if row.len() < 9 {
                    return Err(HistoricalVenueError::MalformedResponse(
                        "short COIN-M candle",
                    ));
                }
                crate::venue::historical::build_kline(
                    crate::venue::historical::raw_i64(row[0])?,
                    crate::venue::historical::KlineClose::LastMillisecond(
                        crate::venue::historical::raw_i64(row[6])?,
                    ),
                    request.interval,
                    row[1],
                    row[2],
                    row[3],
                    row[4],
                    row[7],
                    None,
                    Some(crate::venue::historical::raw_u32(row[8])?),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        return Ok((klines, false));
    }
    Ok((decode_array_klines(body, request.interval, layout)?, false))
}

impl crate::venue::historical::MarkPriceHistoryVenue for FundingHistory {
    fn page_cap(&self) -> u32 {
        1000
    }
    fn mark_price_kline_request(
        &self,
        url: &mut Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError> {
        kline_request(url, request)?;
        url.set_path(
            if super::history::coin_symbol(&request.instrument.venue_symbol) {
                "/dapi/v1/markPriceKlines"
            } else {
                "/fapi/v1/markPriceKlines"
            },
        );
        Ok(())
    }
    fn decode_mark_price_klines(
        &self,
        body: &[u8],
        _request: &KlinePageRequest<'_>,
    ) -> Result<Vec<v1::HistoricalMarkPriceKline>, HistoricalVenueError> {
        let rows: Vec<Vec<&RawValue>> = serde_json::from_slice(body)
            .map_err(|_| HistoricalVenueError::MalformedResponse("invalid mark candle response"))?;
        rows.into_iter()
            .map(|row| {
                if row.len() < 7 {
                    return Err(HistoricalVenueError::MalformedResponse("short mark candle"));
                }
                let candle = v1::HistoricalMarkPriceKline {
                    open_time: Some(source_timestamp_ms(crate::venue::historical::raw_i64(
                        row[0],
                    )?)),
                    close_time: Some(source_timestamp_ms(crate::venue::historical::raw_i64(
                        row[6],
                    )?)),
                    open: Some(parse_venue_decimal(row[1].get().as_bytes())?),
                    high: Some(parse_venue_decimal(row[2].get().as_bytes())?),
                    low: Some(parse_venue_decimal(row[3].get().as_bytes())?),
                    close: Some(parse_venue_decimal(row[4].get().as_bytes())?),
                };
                candle.validate_contract()?;
                Ok(candle)
            })
            .collect()
    }
}
