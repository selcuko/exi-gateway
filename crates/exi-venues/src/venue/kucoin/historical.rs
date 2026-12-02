//! KuCoin's historical reader: the Kline page request it builds, the
//! exchange-time and Kline responses it reads.

use exi_contract::v1;
use serde::Deserialize;
use serde_json::value::RawValue;
use url::Url;

use super::catalog::catalog_lookup;

use crate::venue::historical::{
    build_kline_values, derived_timestamp_ms, finish_funding_page, raw_decimal,
    raw_financial_decimal, raw_i64, set_query, source_timestamp_ms, FundingHistoryVenue,
    FundingHistoryVenueError, FundingRatePage, FundingRatePageRequest, HistoricalInterval,
    HistoricalVenueError, KlineClose, KlinePageRequest,
};

pub struct FundingHistory;

// The UTA route returns at most 100 newest-first rows and has no count parameter.
const FUNDING_PAGE_CAP: u32 = 100;

#[derive(Deserialize)]
struct KucoinFundingResponse {
    code: String,
    #[serde(default)]
    msg: Option<String>,
    data: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
struct KucoinFundingRow {
    #[serde(default)]
    symbol: Option<String>,
    #[serde(alias = "ts")]
    timepoint: i64,
    #[serde(rename = "fundingRate")]
    funding_rate: Box<RawValue>,
}

#[derive(Deserialize)]
struct KucoinFundingUta {
    symbol: String,
    list: Vec<KucoinFundingRow>,
}

fn funding_symbol(instrument: &v1::InstrumentIdentity) -> Result<String, FundingHistoryVenueError> {
    catalog_lookup(v1::MarketType::Futures, &instrument.venue_symbol)
        .map_err(|error| {
            FundingHistoryVenueError::NativeInstrument(format!(
                "KuCoin native instrument cannot be resolved: {error}"
            ))
        })?
        .resolve(
            || FundingHistoryVenueError::CatalogNotRead,
            || {
                FundingHistoryVenueError::NativeInstrument(
                    "KuCoin funding instrument is absent from the catalog".to_owned(),
                )
            },
        )
        .map(|native| native.native_symbol.clone())
}

/// A funding-symbol failure as a mark-price read's failure.
fn mark_price_error(error: FundingHistoryVenueError) -> HistoricalVenueError {
    match error {
        FundingHistoryVenueError::CatalogNotRead => HistoricalVenueError::CatalogNotRead,
        error => HistoricalVenueError::NativeInstrument(error.to_string()),
    }
}

impl FundingHistoryVenue for FundingHistory {
    fn funding_rate_request(
        &self,
        url: &mut Url,
        request: &FundingRatePageRequest<'_>,
    ) -> Result<(), FundingHistoryVenueError> {
        // KuCoin serves this unified route from api.kucoin.com only. A controlled
        // origin keeps its own host.
        if url.host_str() == Some("api-futures.kucoin.com") {
            url.set_host(Some("api.kucoin.com"))
                .expect("KuCoin unified host");
        }
        url.set_path("/api/ua/v2/market/funding-rate-history");
        set_query(
            url,
            &[
                ("symbol", funding_symbol(request.instrument)?),
                ("startAt", request.start_ms.to_string()),
                ("endAt", (request.end_exclusive_ms - 1).to_string()),
            ],
        );
        Ok(())
    }

    fn decode_funding_rates(
        &self,
        body: &[u8],
        request: &FundingRatePageRequest<'_>,
    ) -> Result<FundingRatePage, FundingHistoryVenueError> {
        let response: KucoinFundingResponse = serde_json::from_slice(body).map_err(|_| {
            FundingHistoryVenueError::MalformedResponse("invalid KuCoin funding-history JSON")
        })?;
        if response.code != "200000" {
            return Err(FundingHistoryVenueError::UpstreamFailure {
                code: response.code.parse().map_err(|_| {
                    FundingHistoryVenueError::MalformedResponse("invalid KuCoin error code")
                })?,
                message: response
                    .msg
                    .unwrap_or_else(|| "KuCoin returned an error without a message".to_owned()),
            });
        }
        let native = funding_symbol(request.instrument)?;
        let data = response
            .data
            .ok_or(FundingHistoryVenueError::MalformedResponse(
                "KuCoin funding-history response has no data",
            ))?;
        // Untagged Serde buffering cannot retain RawValue's financial bytes.
        let invalid =
            || FundingHistoryVenueError::MalformedResponse("invalid KuCoin funding-history data");
        let rows: Vec<KucoinFundingRow> = if data.get().trim_start().starts_with('[') {
            serde_json::from_str(data.get()).map_err(|_| invalid())?
        } else {
            let data: KucoinFundingUta = serde_json::from_str(data.get()).map_err(|_| invalid())?;
            if data.symbol != native {
                return Err(FundingHistoryVenueError::MalformedResponse(
                    "UTA funding response names another instrument",
                ));
            }
            data.list
        };
        let rates = rows
            .into_iter()
            .map(|row| {
                if row.symbol.as_ref().is_some_and(|symbol| symbol != &native) {
                    return Err(FundingHistoryVenueError::MalformedResponse(
                        "KuCoin funding-history row names another instrument",
                    ));
                }
                Ok(v1::HistoricalFundingRate {
                    funding_time: Some(source_timestamp_ms(row.timepoint)),
                    rate: Some(raw_financial_decimal(&row.funding_rate)?),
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
struct KucoinServerTime {
    code: String,
    data: i64,
}

#[derive(Debug, Deserialize)]
struct KucoinKlineResponse<'a> {
    code: String,
    #[serde(borrow)]
    data: Vec<Vec<&'a RawValue>>,
}

fn decode_kucoin_klines(
    body: &[u8],
    market_type: v1::MarketType,
    instrument: &v1::InstrumentIdentity,
    interval: HistoricalInterval,
) -> Result<Vec<v1::HistoricalKline>, HistoricalVenueError> {
    let response: KucoinKlineResponse<'_> = serde_json::from_slice(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid KuCoin kline JSON"))?;
    if response.code != "200000" {
        return Err(HistoricalVenueError::MalformedResponse(
            "KuCoin kline response reports an upstream failure",
        ));
    }
    let metadata = catalog_lookup(market_type, &instrument.venue_symbol)
        .map_err(|error| {
            HistoricalVenueError::NativeInstrument(format!(
                "KuCoin native instrument cannot be resolved: {error}"
            ))
        })?
        .resolve(
            || HistoricalVenueError::CatalogNotRead,
            || {
                HistoricalVenueError::MalformedResponse(
                    "KuCoin kline instrument is absent from the catalog",
                )
            },
        )?;
    response
        .data
        .into_iter()
        .map(|row| match market_type {
            v1::MarketType::Spot => {
                if row.len() < 7 {
                    return Err(HistoricalVenueError::MalformedResponse(
                        "KuCoin Spot kline row is too short",
                    ));
                }
                let open_ms = raw_i64(row[0])?
                    .checked_mul(1_000)
                    .ok_or(HistoricalVenueError::TimestampOutOfRange)?;
                // KuCoin's volume and turnover sums can carry more places than
                // its increments; they are reported as stated, and a consumer
                // that stores them rounds them to its own scale.
                build_kline_values(
                    open_ms,
                    KlineClose::Unstated,
                    interval,
                    raw_decimal(row[1])?,
                    raw_decimal(row[3])?,
                    raw_decimal(row[4])?,
                    raw_decimal(row[2])?,
                    raw_decimal(row[5])?,
                    Some(raw_decimal(row[6])?),
                    None,
                )
            }
            v1::MarketType::Futures => {
                if row.len() < 6 {
                    return Err(HistoricalVenueError::MalformedResponse(
                        "KuCoin Futures kline row is too short",
                    ));
                }
                let volume = metadata.base_quantity(&raw_decimal(row[5])?)?;
                build_kline_values(
                    raw_i64(row[0])?,
                    KlineClose::Unstated,
                    interval,
                    raw_decimal(row[1])?,
                    raw_decimal(row[2])?,
                    raw_decimal(row[3])?,
                    raw_decimal(row[4])?,
                    volume,
                    None,
                    None,
                )
            }
            v1::MarketType::Unspecified => unreachable!(),
        })
        .collect()
}

pub fn kline_request(
    url: &mut Url,
    request: &KlinePageRequest<'_>,
) -> Result<(), HistoricalVenueError> {
    let native = catalog_lookup(request.market, &request.instrument.venue_symbol)
        .map_err(|error| {
            HistoricalVenueError::NativeInstrument(format!(
                "KuCoin native instrument cannot be resolved: {error}"
            ))
        })?
        .resolve(
            || HistoricalVenueError::CatalogNotRead,
            || {
                HistoricalVenueError::MalformedResponse(
                    "KuCoin instrument is absent from the catalog",
                )
            },
        )?;
    match request.market {
        v1::MarketType::Spot => {
            url.set_path("/api/v1/market/candles");
            set_query(
                url,
                &[
                    ("symbol", native.native_symbol.clone()),
                    ("type", request.interval.wire.to_owned()),
                    ("startAt", request.cursor_ms.div_euclid(1_000).to_string()),
                    (
                        "endAt",
                        request.end_inclusive_ms.div_euclid(1_000).to_string(),
                    ),
                ],
            );
        }
        v1::MarketType::Futures => {
            if request
                .interval
                .fixed_duration_ms()
                .is_some_and(|duration| duration < 28_800_000)
                && request.cursor_ms < 1_735_689_600_000
            {
                return Err(HistoricalVenueError::OutsideVenueRetention {
                    oldest_retained_time: Some(derived_timestamp_ms(1_735_689_600_000)),
                    detail: "Classic futures intervals below eight hours start on 2025-01-01",
                });
            }
            url.set_path("/api/v1/kline/query");
            set_query(
                url,
                &[
                    ("symbol", native.native_symbol.clone()),
                    ("granularity", request.interval.wire.to_owned()),
                    ("from", request.cursor_ms.to_string()),
                    ("to", request.end_inclusive_ms.to_string()),
                ],
            );
        }
        v1::MarketType::Unspecified => unreachable!(),
    }
    Ok(())
}

pub fn decode_exchange_time(
    body: &[u8],
    _market: v1::MarketType,
) -> Result<i64, HistoricalVenueError> {
    let response = serde_json::from_slice::<KucoinServerTime>(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid KuCoin time response"))?;
    if response.code != "200000" {
        return Err(HistoricalVenueError::MalformedResponse(
            "KuCoin time response reports an upstream failure",
        ));
    }
    Ok(response.data)
}

pub fn decode_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
    Ok((
        decode_kucoin_klines(body, request.market, request.instrument, request.interval)?,
        false,
    ))
}

pub struct MarkHistory;
impl crate::venue::historical::MarkPriceHistoryVenue for MarkHistory {
    fn interval(&self, token: &str) -> Option<Result<HistoricalInterval, HistoricalVenueError>> {
        Some(super::history::uta_interval(token))
    }
    fn page_cap(&self) -> u32 {
        200
    }
    fn mark_price_kline_request(
        &self,
        url: &mut Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError> {
        let interval = super::history::uta_interval(request.interval.canonical)?;
        let native = funding_symbol(request.instrument).map_err(mark_price_error)?;
        let query = super::history::uta_query(
            native,
            "MARK_PRICE",
            interval,
            request.cursor_ms,
            request.page_end_exclusive_ms,
        )?;
        url.set_path("/api/ua/v2/market/kline");
        set_query(url, &query);
        Ok(())
    }
    fn decode_mark_price_klines(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<Vec<v1::HistoricalMarkPriceKline>, HistoricalVenueError> {
        let symbol = funding_symbol(request.instrument).map_err(mark_price_error)?;
        let rows = super::history::uta_rows(body, &symbol, "MARK_PRICE").map_err(|_| {
            HistoricalVenueError::MalformedResponse("invalid UTA mark candle response")
        })?;
        rows.iter()
            .map(|row| {
                if row.len() < 5 {
                    return Err(HistoricalVenueError::MalformedResponse(
                        "short UTA mark candle",
                    ));
                }
                let open = raw_i64(&row[0])?
                    .checked_mul(1000)
                    .ok_or(HistoricalVenueError::TimestampOutOfRange)?;
                crate::venue::historical::build_mark_price_kline(
                    open,
                    request.interval,
                    &row[1],
                    &row[2],
                    &row[3],
                    &row[4],
                )
            })
            .collect()
    }
}
