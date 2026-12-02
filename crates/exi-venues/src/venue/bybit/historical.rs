//! Bybit's historical reader: the Kline page request it builds, the
//! exchange-time and Kline responses it reads.

use exi_contract::v1;
use serde::Deserialize;
use serde_json::value::RawValue;
use url::Url;

use crate::venue::historical::{
    build_kline, build_mark_price_kline, raw_i64, set_query, source_timestamp_ms,
    FundingHistoryVenue, FundingHistoryVenueError, FundingRatePage, FundingRatePageRequest,
    HistoricalInterval, HistoricalVenueError, KlineClose, KlinePageRequest, MarkPriceHistoryVenue,
};
use crate::venue::{parse_venue_decimal, WireToken};

/// The V5 week opens observed in ordinary, mark and index candle captures.
pub(super) const WEEK_ANCHOR: crate::venue::historical::CalendarWeekAnchor =
    crate::venue::historical::CalendarWeekAnchor::Monday;

/// Bybit's linear mark-price candles and funding history.
pub struct FuturesHistory;

/// `GET /v5/market/funding/history` answers at most 200 rows.
const FUNDING_PAGE_LIMIT: u32 = 200;
const SYMBOL_NOT_SUPPORTED_CODE: i64 = 10_001;
const SYMBOL_NOT_SUPPORTED_MESSAGE: &str = "Not supported symbols";

fn unsupported_symbol_detail(code: i64, message: &str, symbol: &str) -> Option<String> {
    (code == SYMBOL_NOT_SUPPORTED_CODE && message == SYMBOL_NOT_SUPPORTED_MESSAGE)
        .then(|| format!("Bybit rejected historical symbol {symbol} with code {code}: {message}"))
}

#[derive(Debug, Deserialize)]
struct BybitFundingResponse {
    #[serde(rename = "retCode")]
    return_code: i64,
    #[serde(rename = "retMsg")]
    return_message: Option<String>,
    result: Option<BybitFundingResult>,
}

#[derive(Debug, Deserialize)]
struct BybitFundingResult {
    category: String,
    list: Vec<BybitFundingRow>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitFundingRow {
    symbol: String,
    funding_rate: WireToken,
    funding_rate_timestamp: WireToken,
}

impl MarkPriceHistoryVenue for FuturesHistory {
    fn page_cap(&self) -> u32 {
        1000
    }

    fn mark_price_kline_request(
        &self,
        url: &mut Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError> {
        url.set_path("/v5/market/mark-price-kline");
        set_query(
            url,
            &[
                ("category", "linear".to_owned()),
                ("symbol", request.instrument.venue_symbol.to_owned()),
                ("interval", request.interval.wire.to_owned()),
                ("start", request.cursor_ms.to_string()),
                ("end", request.end_inclusive_ms.to_string()),
                ("limit", request.page_size.to_string()),
            ],
        );
        Ok(())
    }

    fn decode_mark_price_klines(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<Vec<v1::HistoricalMarkPriceKline>, HistoricalVenueError> {
        let result = kline_result(body, &request.instrument.venue_symbol, request.market)?;
        result
            .list
            .into_iter()
            .map(|row| {
                if row.len() < 5 {
                    return Err(HistoricalVenueError::MalformedResponse(
                        "Bybit mark-price kline row is too short",
                    ));
                }
                build_mark_price_kline(
                    raw_i64(row[0])?,
                    request.interval,
                    row[1],
                    row[2],
                    row[3],
                    row[4],
                )
            })
            .collect()
    }
}

impl FundingHistoryVenue for FuturesHistory {
    fn funding_rate_request(
        &self,
        url: &mut Url,
        request: &FundingRatePageRequest<'_>,
    ) -> Result<(), FundingHistoryVenueError> {
        url.set_path("/v5/market/funding/history");
        set_query(
            url,
            &[
                ("category", "linear".to_owned()),
                ("symbol", request.instrument.venue_symbol.to_owned()),
                ("startTime", request.start_ms.to_string()),
                ("endTime", (request.end_exclusive_ms - 1).to_string()),
                (
                    "limit",
                    request.wire_page_size(FUNDING_PAGE_LIMIT).to_string(),
                ),
            ],
        );
        Ok(())
    }

    /// Bybit answers the newest rows of the window first, so a full answer
    /// leaves the window's older part unread.
    fn decode_funding_rates(
        &self,
        body: &[u8],
        request: &FundingRatePageRequest<'_>,
    ) -> Result<FundingRatePage, FundingHistoryVenueError> {
        let response: BybitFundingResponse = serde_json::from_slice(body).map_err(|_| {
            FundingHistoryVenueError::MalformedResponse("invalid Bybit funding-history JSON")
        })?;
        if response.return_code != 0 {
            let message = response
                .return_message
                .unwrap_or_else(|| "Bybit returned an error without a message".to_owned());
            if let Some(detail) = unsupported_symbol_detail(
                response.return_code,
                &message,
                &request.instrument.venue_symbol,
            ) {
                return Err(FundingHistoryVenueError::NativeInstrument(detail));
            }
            return Err(FundingHistoryVenueError::UpstreamFailure {
                code: response.return_code,
                message,
            });
        }
        let result = response
            .result
            .ok_or(FundingHistoryVenueError::MalformedResponse(
                "Bybit funding-history response is missing result",
            ))?;
        if result.category != "linear" {
            return Err(FundingHistoryVenueError::MalformedResponse(
                "Bybit funding-history response is not for the linear category",
            ));
        }
        let rates = result
            .list
            .into_iter()
            .map(|row| {
                if row.symbol != request.instrument.venue_symbol {
                    return Err(FundingHistoryVenueError::MalformedResponse(
                        "Bybit funding-history row names another symbol",
                    ));
                }
                let time_ms = row
                    .funding_rate_timestamp
                    .as_string()
                    .parse::<i64>()
                    .map_err(|_| {
                        FundingHistoryVenueError::MalformedResponse(
                            "Bybit funding-history timestamp is not an integer",
                        )
                    })?;
                if time_ms < request.start_ms || time_ms >= request.end_exclusive_ms {
                    return Err(FundingHistoryVenueError::MalformedResponse(
                        "Bybit funding-history row is outside the requested window",
                    ));
                }
                Ok((
                    time_ms,
                    v1::HistoricalFundingRate {
                        funding_time: Some(source_timestamp_ms(time_ms)),
                        rate: Some(parse_venue_decimal(row.funding_rate.json_token())?),
                        mark_price: None,
                        rate_type: None,
                        interval_ms: None,
                    },
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;
        crate::venue::historical::finish_funding_page(
            rates.into_iter().map(|(_, rate)| rate).collect(),
            request,
            true,
            FUNDING_PAGE_LIMIT,
        )
    }
}

#[derive(Debug, Deserialize)]
struct BybitServerTime {
    #[serde(rename = "retCode")]
    return_code: i64,
    result: BybitServerTimeResult,
}

#[derive(Debug, Deserialize)]
struct BybitServerTimeResult {
    #[serde(rename = "timeSecond")]
    time_second: String,
    #[serde(rename = "timeNano")]
    time_nano: String,
}

#[derive(Debug, Deserialize)]
struct BybitKlineResponse<'a> {
    #[serde(rename = "retCode")]
    return_code: i64,
    #[serde(borrow)]
    result: Option<&'a RawValue>,
    #[serde(rename = "retMsg")]
    return_message: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BybitKlineResult<'a> {
    symbol: String,
    category: String,
    #[serde(borrow)]
    list: Vec<Vec<&'a RawValue>>,
}

/// One kline answer's rows after its status and scope are checked. Trade and
/// mark-price candles share this envelope.
fn kline_result<'a>(
    body: &'a [u8],
    expected_symbol: &str,
    market_type: v1::MarketType,
) -> Result<BybitKlineResult<'a>, HistoricalVenueError> {
    let response: BybitKlineResponse<'a> = serde_json::from_slice(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Bybit kline JSON"))?;
    if response.return_code != 0 {
        let message = response
            .return_message
            .unwrap_or_else(|| "Bybit returned an error without a message".to_owned());
        if let Some(detail) =
            unsupported_symbol_detail(response.return_code, &message, expected_symbol)
        {
            return Err(HistoricalVenueError::NativeInstrument(detail));
        }
        return Err(HistoricalVenueError::UpstreamFailure {
            code: response.return_code,
            message,
        });
    }
    let result_body = response
        .result
        .ok_or(HistoricalVenueError::MalformedResponse(
            "Bybit kline response is missing result",
        ))?;
    let result: BybitKlineResult<'a> = serde_json::from_str(result_body.get())
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Bybit kline result"))?;
    let expected_category = match market_type {
        v1::MarketType::Spot => "spot",
        v1::MarketType::Futures => "linear",
        v1::MarketType::Unspecified => unreachable!("historical market is concrete"),
    };
    if result.symbol != expected_symbol || result.category != expected_category {
        return Err(HistoricalVenueError::MalformedResponse(
            "Bybit kline response scope mismatch",
        ));
    }
    Ok(result)
}

fn decode_bybit_klines(
    body: &[u8],
    expected_symbol: &str,
    market_type: v1::MarketType,
    interval: HistoricalInterval,
) -> Result<Vec<v1::HistoricalKline>, HistoricalVenueError> {
    kline_result(body, expected_symbol, market_type)?
        .list
        .into_iter()
        .map(|row| {
            if row.len() < 7 {
                return Err(HistoricalVenueError::MalformedResponse(
                    "Bybit kline row is too short",
                ));
            }
            build_kline(
                raw_i64(row[0])?,
                KlineClose::Unstated,
                interval,
                row[1],
                row[2],
                row[3],
                row[4],
                row[5],
                Some(row[6]),
                None,
            )
        })
        .collect()
}

pub fn kline_request(
    url: &mut Url,
    request: &KlinePageRequest<'_>,
) -> Result<(), HistoricalVenueError> {
    url.set_path("/v5/market/kline");
    let category = match request.market {
        v1::MarketType::Spot => "spot",
        v1::MarketType::Futures => "linear",
        v1::MarketType::Unspecified => unreachable!("validated market is concrete"),
    };
    set_query(
        url,
        &[
            ("category", category.to_owned()),
            ("symbol", request.instrument.venue_symbol.to_owned()),
            ("interval", request.interval.wire.to_owned()),
            ("start", request.cursor_ms.to_string()),
            ("end", request.end_inclusive_ms.to_string()),
            ("limit", request.page_size.to_string()),
        ],
    );
    Ok(())
}

pub fn decode_exchange_time(
    body: &[u8],
    _market: v1::MarketType,
) -> Result<i64, HistoricalVenueError> {
    let response = serde_json::from_slice::<BybitServerTime>(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Bybit time response"))?;
    if response.return_code != 0 {
        return Err(HistoricalVenueError::MalformedResponse(
            "Bybit time response reports an upstream failure",
        ));
    }
    let seconds = response.result.time_second.parse::<i64>().map_err(|_| {
        HistoricalVenueError::MalformedResponse("Bybit time response has an invalid second value")
    })?;
    let nanos = response.result.time_nano.parse::<i128>().map_err(|_| {
        HistoricalVenueError::MalformedResponse(
            "Bybit time response has an invalid nanosecond value",
        )
    })?;
    let milliseconds = i64::try_from(nanos.div_euclid(1_000_000))
        .map_err(|_| HistoricalVenueError::TimestampOutOfRange)?;
    if milliseconds.div_euclid(1_000) != seconds {
        return Err(HistoricalVenueError::MalformedResponse(
            "Bybit time response units disagree",
        ));
    }
    Ok(milliseconds)
}

pub fn decode_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
    Ok((
        decode_bybit_klines(
            body,
            &request.instrument.venue_symbol,
            request.market,
            request.interval,
        )?,
        false,
    ))
}
