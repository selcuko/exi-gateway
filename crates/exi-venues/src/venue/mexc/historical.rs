//! MEXC's historical reader: the Kline page request it builds, the
//! exchange-time and Kline responses it reads.

use exi_contract::v1;
use serde::Deserialize;
use serde_json::value::RawValue;
use url::Url;

use super::mexc_futures_wire_symbol;

use crate::venue::historical::{
    build_kline_values, decode_array_klines, raw_decimal, set_query, ArrayKlineCloseColumn,
    ArrayKlineLayout, HistoricalVenueError, KlineClose, KlinePageRequest, MillisecondServerTime,
};

#[derive(Debug, Deserialize)]
struct MexcFuturesServerTime {
    success: bool,
    code: i64,
    data: i64,
}

#[derive(Debug, Deserialize)]
struct MexcFuturesKlineResponse<'a> {
    success: bool,
    code: i64,
    #[serde(borrow)]
    data: MexcFuturesKlineData<'a>,
}

#[derive(Debug, Deserialize)]
struct MexcFuturesKlineData<'a> {
    time: Vec<i64>,
    #[serde(borrow)]
    open: Vec<&'a RawValue>,
    #[serde(borrow)]
    close: Vec<&'a RawValue>,
    #[serde(borrow)]
    high: Vec<&'a RawValue>,
    #[serde(borrow)]
    low: Vec<&'a RawValue>,
    #[serde(borrow)]
    vol: Vec<&'a RawValue>,
    #[serde(default, borrow)]
    amount: Vec<&'a RawValue>,
}

fn decode_mexc_futures_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<Vec<v1::HistoricalKline>, HistoricalVenueError> {
    let interval = request.interval;
    // MEXC states futures volume in contracts; EXI reports base units.
    let native_symbol = mexc_futures_wire_symbol(&request.instrument.venue_symbol).ok_or(
        HistoricalVenueError::MalformedResponse("MEXC futures symbol is not a USDT contract"),
    )?;
    let contract = super::catalog::futures_contract_lookup(&native_symbol)
        .map_err(|error| {
            HistoricalVenueError::NativeInstrument(format!(
                "MEXC futures catalog is unavailable: {error}"
            ))
        })?
        .resolve(
            || HistoricalVenueError::CatalogNotRead,
            || {
                HistoricalVenueError::MalformedResponse(
                    "MEXC futures contract is absent from the catalog",
                )
            },
        )?;
    let response: MexcFuturesKlineResponse<'_> = serde_json::from_slice(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid MEXC futures kline JSON"))?;
    if !response.success || response.code != 0 {
        return Err(HistoricalVenueError::MalformedResponse(
            "MEXC futures kline upstream failure",
        ));
    }
    let data = response.data;
    let len = data.time.len();
    if data.open.len() != len
        || data.close.len() != len
        || data.high.len() != len
        || data.low.len() != len
        || data.vol.len() != len
        || (!data.amount.is_empty() && data.amount.len() != len)
    {
        return Err(HistoricalVenueError::MalformedResponse(
            "MEXC futures kline columns have different lengths",
        ));
    }
    (0..len)
        .map(|index| {
            let open_ms = data.time[index]
                .checked_mul(1_000)
                .ok_or(HistoricalVenueError::TimestampOutOfRange)?;
            build_kline_values(
                open_ms,
                KlineClose::Unstated,
                interval,
                raw_decimal(data.open[index])?,
                raw_decimal(data.high[index])?,
                raw_decimal(data.low[index])?,
                raw_decimal(data.close[index])?,
                contract.base_quantity(&raw_decimal(data.vol[index])?)?,
                (!data.amount.is_empty())
                    .then(|| raw_decimal(data.amount[index]))
                    .transpose()?,
                None,
            )
        })
        .collect()
}

/// MEXC spot rows are arrays: open time, open, high, low, close, volume,
/// close time, quote volume; no trade count. MEXC's close time is the instant
/// the next candle opens.
const SPOT_KLINE_LAYOUT: ArrayKlineLayout = ArrayKlineLayout {
    required_columns: 8,
    close_column: ArrayKlineCloseColumn::NextOpen(6),
    trade_count_column: None,
};

pub fn kline_request(
    url: &mut Url,
    request: &KlinePageRequest<'_>,
) -> Result<(), HistoricalVenueError> {
    match request.market {
        v1::MarketType::Spot => {
            url.set_path("/api/v3/klines");
            set_query(
                url,
                &[
                    ("symbol", request.instrument.venue_symbol.to_owned()),
                    ("interval", request.interval.wire.to_owned()),
                    ("startTime", request.cursor_ms.to_string()),
                    ("endTime", request.end_inclusive_ms.to_string()),
                    ("limit", request.wire_page_size.to_string()),
                ],
            );
        }
        v1::MarketType::Futures => {
            let wire_symbol = mexc_futures_wire_symbol(&request.instrument.venue_symbol)
                .ok_or_else(|| {
                    HistoricalVenueError::NativeInstrument(
                        "MEXC futures symbol cannot be derived from the canonical venue symbol"
                            .to_owned(),
                    )
                })?;
            url.set_path(&format!("/api/v1/contract/kline/{wire_symbol}"));
            set_query(
                url,
                &[
                    ("interval", request.interval.wire.to_owned()),
                    ("start", request.cursor_ms.div_euclid(1_000).to_string()),
                    (
                        "end",
                        request.end_inclusive_ms.div_euclid(1_000).to_string(),
                    ),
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
            let response = serde_json::from_slice::<MexcFuturesServerTime>(body).map_err(|_| {
                HistoricalVenueError::MalformedResponse("invalid MEXC futures time response")
            })?;
            if !response.success || response.code != 0 {
                return Err(HistoricalVenueError::MalformedResponse(
                    "MEXC futures time response reports an upstream failure",
                ));
            }
            Ok(response.data)
        }
        _ => Ok(serde_json::from_slice::<MillisecondServerTime>(body)
            .map_err(|_| HistoricalVenueError::MalformedResponse("invalid exchange-time response"))?
            .server_time_ms),
    }
}

pub fn decode_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
    match request.market {
        v1::MarketType::Futures => Ok((decode_mexc_futures_klines(body, request)?, false)),
        _ => Ok((
            decode_array_klines(body, request.interval, SPOT_KLINE_LAYOUT)?,
            false,
        )),
    }
}

pub struct FuturesHistory;

#[derive(Deserialize)]
struct PriceResponse<'a> {
    success: bool,
    code: i64,
    #[serde(borrow)]
    data: PriceData<'a>,
}
#[derive(Deserialize)]
struct PriceData<'a> {
    time: Vec<i64>,
    #[serde(borrow)]
    open: Vec<&'a RawValue>,
    #[serde(borrow)]
    high: Vec<&'a RawValue>,
    #[serde(borrow)]
    low: Vec<&'a RawValue>,
    #[serde(borrow)]
    close: Vec<&'a RawValue>,
}
pub(super) fn decode_price_candles(
    body: &[u8],
    interval: crate::venue::historical::HistoricalInterval,
) -> Result<Vec<v1::HistoricalMarkPriceKline>, HistoricalVenueError> {
    let response: PriceResponse<'_> = crate::venue::authenticated_from_slice(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid MEXC price candles"))?;
    if !response.success || response.code != 0 {
        return Err(HistoricalVenueError::MalformedResponse(
            "MEXC price candle upstream failure",
        ));
    }
    let d = response.data;
    let len = d.time.len();
    if [d.open.len(), d.high.len(), d.low.len(), d.close.len()]
        .iter()
        .any(|n| *n != len)
    {
        return Err(HistoricalVenueError::MalformedResponse(
            "MEXC price candle columns disagree",
        ));
    }
    (0..len)
        .map(|i| {
            crate::venue::historical::build_mark_price_kline(
                d.time[i]
                    .checked_mul(1000)
                    .ok_or(HistoricalVenueError::TimestampOutOfRange)?,
                interval,
                d.open[i],
                d.high[i],
                d.low[i],
                d.close[i],
            )
        })
        .collect()
}
impl crate::venue::historical::MarkPriceHistoryVenue for FuturesHistory {
    fn page_cap(&self) -> u32 {
        2000
    }
    fn mark_price_kline_request(
        &self,
        url: &mut Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError> {
        kline_request(url, request)?;
        let symbol = mexc_futures_wire_symbol(&request.instrument.venue_symbol).ok_or(
            HistoricalVenueError::MalformedResponse("MEXC fair candles require a USDT symbol"),
        )?;
        url.set_path(&format!("/api/v1/contract/kline/fair_price/{symbol}"));
        Ok(())
    }
    fn decode_mark_price_klines(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<Vec<v1::HistoricalMarkPriceKline>, HistoricalVenueError> {
        decode_price_candles(body, request.interval)
    }
}

#[derive(Deserialize)]
struct FundingResponse {
    success: bool,
    code: i64,
    data: FundingData,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FundingData {
    current_page: u32,
    total_page: u32,
    result_list: Vec<FundingRow>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FundingRow {
    symbol: String,
    settle_time: i64,
    funding_rate: Box<RawValue>,
    collect_cycle: u32,
}
fn funding_rows(
    body: &[u8],
) -> Result<FundingData, crate::venue::historical::FundingHistoryVenueError> {
    use crate::venue::historical::FundingHistoryVenueError as E;
    let r: FundingResponse = crate::venue::authenticated_from_slice(body)
        .map_err(|_| E::MalformedResponse("invalid MEXC funding list"))?;
    if !r.success || r.code != 0 {
        return Err(E::MalformedResponse("MEXC funding upstream failure"));
    }
    Ok(r.data)
}
impl crate::venue::historical::FundingHistoryVenue for FuturesHistory {
    fn funding_rate_request(
        &self,
        url: &mut Url,
        r: &crate::venue::historical::FundingRatePageRequest<'_>,
    ) -> Result<(), crate::venue::historical::FundingHistoryVenueError> {
        let symbol = mexc_futures_wire_symbol(&r.instrument.venue_symbol).ok_or_else(|| {
            crate::venue::historical::FundingHistoryVenueError::NativeInstrument(
                "MEXC funding requires a USDT contract".to_owned(),
            )
        })?;
        url.set_path("/api/v1/contract/funding_rate/history");
        set_query(
            url,
            &[
                ("symbol", symbol),
                ("page_num", "1".to_owned()),
                ("page_size", "1000".to_owned()),
            ],
        );
        Ok(())
    }
    fn funding_rate_next_request(
        &self,
        url: &Url,
        body: &[u8],
        r: &crate::venue::historical::FundingRatePageRequest<'_>,
    ) -> Result<Option<(Url, i64)>, crate::venue::historical::FundingHistoryVenueError> {
        let data = funding_rows(body)?;
        let Some(oldest) = data.result_list.iter().map(|row| row.settle_time).min() else {
            return Ok(None);
        };
        if oldest >= r.end_exclusive_ms && data.current_page < data.total_page {
            let mut next = url.clone();
            let query: Vec<_> = url
                .query_pairs()
                .map(|(k, v)| {
                    let value = if k == "page_num" {
                        (data.current_page + 1).to_string()
                    } else {
                        v.into_owned()
                    };
                    (k.into_owned(), value)
                })
                .collect();
            next.query_pairs_mut().clear().extend_pairs(query);
            Ok(Some((next, oldest)))
        } else {
            Ok(None)
        }
    }
    fn decode_funding_rates(
        &self,
        body: &[u8],
        r: &crate::venue::historical::FundingRatePageRequest<'_>,
    ) -> Result<
        crate::venue::historical::FundingRatePage,
        crate::venue::historical::FundingHistoryVenueError,
    > {
        use crate::venue::historical::{
            raw_financial_decimal, source_timestamp_ms, FundingHistoryVenueError as E,
            FundingRatePage, FundingRateRemaining,
        };
        let data = funding_rows(body)?;
        let symbol = mexc_futures_wire_symbol(&r.instrument.venue_symbol)
            .ok_or_else(|| E::NativeInstrument("MEXC funding requires USDT".to_owned()))?;
        let oldest = data.result_list.iter().map(|row| row.settle_time).min();
        let oldest = oldest.ok_or_else(|| {
            E::NativeInstrument(
                "MEXC funding list is empty; no oldest settlement boundary can be proved"
                    .to_owned(),
            )
        })?;
        if data.current_page >= data.total_page && r.start_ms < oldest {
            return Err(E::OutsideVenueRetention {
                oldest_retained_time: Some(source_timestamp_ms(oldest)),
                detail: "requested window precedes MEXC's observed funding list; the venue publishes no older retention guarantee",
            });
        }
        let mut rates = Vec::new();
        for row in data.result_list {
            if row.symbol != symbol {
                return Err(E::MalformedResponse(
                    "MEXC funding row names another contract",
                ));
            }
            if !(r.start_ms..r.end_exclusive_ms).contains(&row.settle_time) {
                continue;
            }
            let rate = v1::HistoricalFundingRate {
                funding_time: Some(source_timestamp_ms(row.settle_time)),
                rate: Some(raw_financial_decimal(&row.funding_rate)?),
                mark_price: None,
                rate_type: None,
                interval_ms: Some(u64::from(row.collect_cycle) * 3_600_000),
            };
            let identity = v1::HistoricalFundingRateIdentity {
                funding_time: rate.funding_time.clone(),
                rate_type: None,
            };
            if !r.boundary_rows.contains(&identity) {
                rates.push(rate);
            }
        }
        rates.sort_by_key(|r| r.funding_time.as_ref().expect("decoded time").epoch_value);
        // Keep an inclusive boundary within a native page, then seek the next page.
        let more = rates.len() > r.page_size as usize;
        if more {
            rates.drain(..rates.len() - r.page_size as usize);
        }
        let boundary = rates
            .first()
            .map(|r| r.funding_time.as_ref().expect("time").epoch_value);
        let remaining = if more || (data.current_page < data.total_page && oldest > r.start_ms) {
            let time = boundary
                .or(Some(oldest))
                .ok_or(E::MalformedResponse("MEXC funding page cannot progress"))?;
            if time >= r.end_exclusive_ms {
                return Err(E::MalformedResponse("MEXC funding page cannot progress"));
            }
            Some(FundingRateRemaining {
                start_ms: r.start_ms,
                end_exclusive_ms: if more { time + 1 } else { oldest },
                boundary_rows: rates
                    .iter()
                    .filter(|r| more && r.funding_time.as_ref().expect("time").epoch_value == time)
                    .map(|r| v1::HistoricalFundingRateIdentity {
                        funding_time: r.funding_time.clone(),
                        rate_type: None,
                    })
                    .collect(),
            })
        } else {
            None
        };
        Ok(FundingRatePage { rates, remaining })
    }
}
