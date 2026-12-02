//! OKX's historical reader: the Kline page request it builds, the
//! exchange-time and Kline responses it reads.

use exi_contract::v1;
use serde::Deserialize;
use serde_json::value::RawValue;
use time::{Date, Month, OffsetDateTime};
use url::Url;

use super::catalog::{native_instrument_lookup, OkxCatalogError, OkxInstrument};

use crate::venue::historical::{
    build_kline, build_mark_price_kline, derived_timestamp_ms, finish_funding_page,
    raw_financial_decimal, raw_i64, set_query, source_timestamp_ms, FundingHistoryVenue,
    FundingHistoryVenueError, FundingRatePage, FundingRatePageRequest, HistoricalInterval,
    HistoricalVenueError, KlineClose, KlinePageRequest, MarkPriceHistoryVenue,
};

pub struct FuturesHistory;

/// The instrument's OKX record: `not_read` while its market's catalog has not
/// been read, else `failed` with why it cannot be resolved.
fn native<E>(
    instrument: &v1::InstrumentIdentity,
    not_read: E,
    failed: impl Fn(String) -> E,
) -> Result<std::sync::Arc<OkxInstrument>, E> {
    let unresolved = |error: OkxCatalogError| {
        failed(format!("OKX native instrument cannot be resolved: {error}"))
    };
    native_instrument_lookup(instrument)
        .map_err(unresolved)?
        .resolve(
            || not_read,
            || {
                unresolved(OkxCatalogError::UnknownInstrument(
                    instrument.venue_symbol.clone(),
                ))
            },
        )
}

const MARK_PAGE_CAP: u32 = 100;
const FUNDING_PAGE_CAP: u32 = 400;

// OKX documents at most three months; older probe successes promise no more.
pub(super) fn funding_retention_start_ms(
    observed_at_ms: i64,
) -> Result<i64, FundingHistoryVenueError> {
    let invalid_time = || {
        FundingHistoryVenueError::MalformedResponse(
            "OKX funding-history observation time is outside the calendar range",
        )
    };
    let observed =
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(observed_at_ms) * 1_000_000)
            .map_err(|_| invalid_time())?;
    let absolute_month = observed.year() * 12 + i32::from(u8::from(observed.month())) - 1 - 3;
    let year = absolute_month.div_euclid(12);
    let month = Month::try_from(
        u8::try_from(absolute_month.rem_euclid(12) + 1).map_err(|_| invalid_time())?,
    )
    .map_err(|_| invalid_time())?;
    let day = observed.day().min(month.length(year));
    let date = Date::from_calendar_date(year, month, day).map_err(|_| invalid_time())?;
    i64::try_from(observed.replace_date(date).unix_timestamp_nanos() / 1_000_000)
        .map_err(|_| invalid_time())
}

#[derive(Deserialize)]
struct OkxFundingResponse {
    code: String,
    msg: String,
    data: Vec<OkxFundingRow>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OkxFundingRow {
    inst_id: String,
    funding_time: String,
    realized_rate: Box<RawValue>,
}

impl MarkPriceHistoryVenue for FuturesHistory {
    fn page_cap(&self) -> u32 {
        MARK_PAGE_CAP
    }

    fn mark_price_kline_request(
        &self,
        url: &mut Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError> {
        kline_request(url, request)?;
        url.set_path("/api/v5/market/history-mark-price-candles");
        Ok(())
    }

    fn decode_mark_price_klines(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<Vec<v1::HistoricalMarkPriceKline>, HistoricalVenueError> {
        let response: OkxKlineResponse<'_> = serde_json::from_slice(body).map_err(|_| {
            HistoricalVenueError::MalformedResponse("invalid OKX mark-price kline JSON")
        })?;
        if response.code != "0" {
            return Err(HistoricalVenueError::MalformedResponse(
                "OKX mark-price history reports an upstream failure",
            ));
        }
        response
            .data
            .into_iter()
            .filter_map(|row| {
                if row.len() < 6 {
                    return Some(Err(HistoricalVenueError::MalformedResponse(
                        "OKX mark-price kline row is too short",
                    )));
                }
                match serde_json::from_str::<String>(row[5].get()).ok().as_deref() {
                    Some("0") => None,
                    Some("1") => Some(raw_i64(row[0]).and_then(|open_ms| {
                        build_mark_price_kline(
                            open_ms,
                            request.interval,
                            row[1],
                            row[2],
                            row[3],
                            row[4],
                        )
                    })),
                    _ => Some(Err(HistoricalVenueError::MalformedResponse(
                        "OKX mark-price kline confirmation is invalid",
                    ))),
                }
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
        let native = native(
            request.instrument,
            FundingHistoryVenueError::CatalogNotRead,
            FundingHistoryVenueError::NativeInstrument,
        )?;
        url.set_path("/api/v5/public/funding-rate-history");
        let mut query = vec![
            ("instId", native.native_instrument_id.clone()),
            ("after", request.end_exclusive_ms.to_string()),
            (
                "limit",
                request.wire_page_size(FUNDING_PAGE_CAP).to_string(),
            ),
        ];
        if request.start_ms > 0 {
            query.push(("before", (request.start_ms - 1).to_string()));
        }
        set_query(url, &query);
        Ok(())
    }

    fn decode_funding_rates(
        &self,
        body: &[u8],
        request: &FundingRatePageRequest<'_>,
    ) -> Result<FundingRatePage, FundingHistoryVenueError> {
        let retention_start = funding_retention_start_ms(request.observed_at_ms)?;
        if request.start_ms < retention_start {
            return Err(FundingHistoryVenueError::OutsideVenueRetention {
                oldest_retained_time: Some(derived_timestamp_ms(retention_start)),
                detail: "OKX serves up to three months of funding history; the requested window starts earlier",
            });
        }
        let response: OkxFundingResponse = serde_json::from_slice(body).map_err(|_| {
            FundingHistoryVenueError::MalformedResponse("invalid OKX funding-history JSON")
        })?;
        if response.code != "0" {
            return Err(FundingHistoryVenueError::UpstreamFailure {
                code: response.code.parse().map_err(|_| {
                    FundingHistoryVenueError::MalformedResponse("invalid OKX error code")
                })?,
                message: response.msg,
            });
        }
        let native = native(
            request.instrument,
            FundingHistoryVenueError::CatalogNotRead,
            FundingHistoryVenueError::NativeInstrument,
        )?;
        let rates = response
            .data
            .into_iter()
            .map(|row| {
                if row.inst_id != native.native_instrument_id {
                    return Err(FundingHistoryVenueError::MalformedResponse(
                        "OKX funding-history row names another instrument",
                    ));
                }
                let time_ms = row.funding_time.parse().map_err(|_| {
                    FundingHistoryVenueError::MalformedResponse(
                        "OKX funding-history timestamp is not an integer",
                    )
                })?;
                Ok(v1::HistoricalFundingRate {
                    funding_time: Some(source_timestamp_ms(time_ms)),
                    // fundingRate is the prediction; realizedRate is the settlement.
                    rate: Some(raw_financial_decimal(&row.realized_rate)?),
                    mark_price: None,
                    rate_type: None,
                    interval_ms: None,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        finish_funding_page(rates, request, true, FUNDING_PAGE_CAP)
    }
}

#[derive(Debug, Deserialize)]
struct OkxServerTime {
    code: String,
    data: Vec<OkxServerTimeValue>,
}

#[derive(Debug, Deserialize)]
struct OkxServerTimeValue {
    ts: String,
}

#[derive(Debug, Deserialize)]
struct OkxKlineResponse<'a> {
    code: String,
    #[serde(borrow)]
    data: Vec<Vec<&'a RawValue>>,
}

/// OKX marks each row `confirm` `1` when its candle closed and `0` while it
/// forms. A closed page keeps only closed rows; an open-span page also keeps
/// the forming one.
fn decode_okx_klines(
    body: &[u8],
    market_type: v1::MarketType,
    interval: HistoricalInterval,
    forming: bool,
) -> Result<Vec<v1::HistoricalKline>, HistoricalVenueError> {
    let response: OkxKlineResponse<'_> = serde_json::from_slice(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid OKX kline JSON"))?;
    if response.code != "0" {
        return Err(HistoricalVenueError::MalformedResponse(
            "OKX kline response reports an upstream failure",
        ));
    }
    response
        .data
        .into_iter()
        .filter_map(|row| {
            if row.len() < 9 {
                return Some(Err(HistoricalVenueError::MalformedResponse(
                    "OKX kline row is too short",
                )));
            }
            let confirmation = serde_json::from_str::<String>(row[8].get()).ok();
            match confirmation.as_deref() {
                Some("0") if !forming => None,
                Some("0" | "1") => {
                    let (volume, quote_volume) = match market_type {
                        v1::MarketType::Spot => (row[5], Some(row[7])),
                        v1::MarketType::Futures => (row[6], Some(row[7])),
                        v1::MarketType::Unspecified => {
                            unreachable!("historical market is concrete")
                        }
                    };
                    Some(raw_i64(row[0]).and_then(|open_ms| {
                        build_kline(
                            open_ms,
                            KlineClose::Unstated,
                            interval,
                            row[1],
                            row[2],
                            row[3],
                            row[4],
                            volume,
                            quote_volume,
                            None,
                        )
                    }))
                }
                _ => Some(Err(HistoricalVenueError::MalformedResponse(
                    "OKX kline confirmation is invalid",
                ))),
            }
        })
        .collect()
}

pub fn kline_request(
    url: &mut Url,
    request: &KlinePageRequest<'_>,
) -> Result<(), HistoricalVenueError> {
    let native = native(
        request.instrument,
        HistoricalVenueError::CatalogNotRead,
        HistoricalVenueError::NativeInstrument,
    )?;
    url.set_path("/api/v5/market/history-candles");
    let mut query = vec![
        ("instId", native.native_instrument_id.clone()),
        ("bar", request.interval.wire.to_owned()),
        ("after", request.page_end_exclusive_ms.to_string()),
        ("limit", request.wire_page_size.to_string()),
    ];
    if request.cursor_ms > 0 {
        query.push(("before", (request.cursor_ms - 1).to_string()));
    }
    set_query(url, &query);
    Ok(())
}

pub fn decode_exchange_time(
    body: &[u8],
    _market: v1::MarketType,
) -> Result<i64, HistoricalVenueError> {
    let response = serde_json::from_slice::<OkxServerTime>(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid OKX time response"))?;
    if response.code != "0" || response.data.len() != 1 {
        return Err(HistoricalVenueError::MalformedResponse(
            "OKX time response reports an upstream failure",
        ));
    }
    response.data[0].ts.parse::<i64>().map_err(|_| {
        HistoricalVenueError::MalformedResponse(
            "OKX time response has an invalid millisecond value",
        )
    })
}

pub fn decode_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
    Ok((
        decode_okx_klines(body, request.market, request.interval, false)?,
        false,
    ))
}

pub fn decode_open_span_kline(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<Option<v1::KlinePayload>, HistoricalVenueError> {
    crate::venue::historical::open_span_kline(
        decode_okx_klines(body, request.market, request.interval, true)?,
        request.cursor_ms,
    )
}
