use exi_contract::v1;
use serde::Deserialize;
use serde_json::value::RawValue;
use url::Url;

use crate::venue::historical::{
    build_kline, build_kline_values, raw_decimal, raw_i64, set_query, HistoricalVenueError,
    KlineClose, KlinePageRequest,
};

#[derive(Deserialize)]
struct ServerTime {
    server_time: i64,
}

#[derive(Deserialize)]
struct FuturesKline<'a> {
    #[serde(borrow)]
    t: &'a RawValue,
    #[serde(borrow)]
    o: &'a RawValue,
    #[serde(borrow)]
    h: &'a RawValue,
    #[serde(borrow)]
    l: &'a RawValue,
    #[serde(borrow)]
    c: &'a RawValue,
    #[serde(borrow)]
    v: &'a RawValue,
    #[serde(borrow)]
    sum: Option<&'a RawValue>,
}

pub fn kline_request(
    url: &mut Url,
    request: &KlinePageRequest<'_>,
) -> Result<(), HistoricalVenueError> {
    let native = super::protocol::resolved_instrument(
        request.instrument,
        HistoricalVenueError::CatalogNotRead,
        HistoricalVenueError::NativeInstrument,
    )?;
    if native.inverse {
        return Err(HistoricalVenueError::NativeInstrument(
            "inverse delivery candles state contract volume, not the required base volume"
                .to_owned(),
        ));
    }
    let symbol_key = if request.market == v1::MarketType::Spot {
        "currency_pair"
    } else {
        "contract"
    };
    url.set_path(&super::protocol::path(&native, "candlesticks"));
    set_query(
        url,
        &[
            (symbol_key, native.native_symbol.clone()),
            ("from", request.cursor_ms.div_euclid(1_000).to_string()),
            ("to", request.end_inclusive_ms.div_euclid(1_000).to_string()),
            ("interval", request.interval.wire.to_owned()),
        ],
    );
    Ok(())
}

pub fn decode_exchange_time(
    body: &[u8],
    _market: v1::MarketType,
) -> Result<i64, HistoricalVenueError> {
    serde_json::from_slice::<ServerTime>(body)
        .map(|response| response.server_time)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Gate time response"))
}

pub fn decode_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
    let rows = match request.market {
        v1::MarketType::Spot => decode_spot_klines(body, request)?,
        v1::MarketType::Futures => decode_futures_klines(body, request)?,
        v1::MarketType::Unspecified => unreachable!("historical market is concrete"),
    };
    Ok((rows, false))
}

fn decode_spot_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<Vec<v1::HistoricalKline>, HistoricalVenueError> {
    let rows: Vec<Vec<&RawValue>> = serde_json::from_slice(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Gate Spot kline JSON"))?;
    rows.into_iter()
        .map(|row| {
            if row.len() < 7 {
                return Err(HistoricalVenueError::MalformedResponse(
                    "Gate Spot kline row is too short",
                ));
            }
            let open_ms = raw_i64(row[0])?
                .checked_mul(1_000)
                .ok_or(HistoricalVenueError::TimestampOutOfRange)?;
            build_kline(
                open_ms,
                KlineClose::Unstated,
                request.interval,
                row[5],
                row[3],
                row[4],
                row[2],
                row[6],
                Some(row[1]),
                None,
            )
        })
        .collect()
}

fn decode_futures_klines(
    body: &[u8],
    request: &KlinePageRequest<'_>,
) -> Result<Vec<v1::HistoricalKline>, HistoricalVenueError> {
    let rows: Vec<FuturesKline<'_>> = serde_json::from_slice(body)
        .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Gate Futures kline JSON"))?;
    let metadata = super::catalog_lookup(v1::MarketType::Futures, &request.instrument.venue_symbol)
        .map_err(|error| HistoricalVenueError::NativeInstrument(error.to_string()))?
        .resolve(
            || HistoricalVenueError::CatalogNotRead,
            || {
                HistoricalVenueError::NativeInstrument(
                    "Gate Futures instrument is absent from the catalog".to_owned(),
                )
            },
        )?;
    rows.into_iter()
        .map(|row| {
            let open_ms = raw_i64(row.t)?
                .checked_mul(1_000)
                .ok_or(HistoricalVenueError::TimestampOutOfRange)?;
            let volume = metadata.base_quantity(&raw_decimal(row.v)?)?;
            build_kline_values(
                open_ms,
                KlineClose::Unstated,
                request.interval,
                raw_decimal(row.o)?,
                raw_decimal(row.h)?,
                raw_decimal(row.l)?,
                raw_decimal(row.c)?,
                volume,
                row.sum.map(raw_decimal).transpose()?,
                None,
            )
        })
        .collect()
}

impl crate::venue::historical::MarkPriceHistoryVenue for super::Adapter {
    fn page_cap(&self) -> u32 {
        2_000
    }
    fn mark_price_kline_request(
        &self,
        url: &mut Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError> {
        let native = super::protocol::resolved_instrument(
            request.instrument,
            HistoricalVenueError::CatalogNotRead,
            HistoricalVenueError::NativeInstrument,
        )?;
        url.set_path(&super::protocol::path(&native, "candlesticks"));
        set_query(
            url,
            &[
                ("contract", format!("mark_{}", native.native_symbol)),
                ("from", request.cursor_ms.div_euclid(1_000).to_string()),
                ("to", request.end_inclusive_ms.div_euclid(1_000).to_string()),
                ("interval", request.interval.wire.to_owned()),
            ],
        );
        Ok(())
    }
    fn decode_mark_price_klines(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<Vec<v1::HistoricalMarkPriceKline>, HistoricalVenueError> {
        let rows: Vec<crate::venue::RawObject> = serde_json::from_slice(body)
            .map_err(|_| HistoricalVenueError::MalformedResponse("invalid Gate mark candles"))?;
        rows.iter()
            .map(|r| {
                let field = |name| {
                    r.get(name)
                        .map(Box::as_ref)
                        .ok_or(HistoricalVenueError::MalformedResponse(
                            "Gate price candle field absent",
                        ))
                };
                crate::venue::historical::build_mark_price_kline(
                    raw_i64(field("t")?)? * 1_000,
                    request.interval,
                    field("o")?,
                    field("h")?,
                    field("l")?,
                    field("c")?,
                )
            })
            .collect()
    }
}

impl crate::venue::historical::FundingHistoryVenue for super::Adapter {
    fn funding_rate_request(
        &self,
        url: &mut Url,
        request: &crate::venue::historical::FundingRatePageRequest<'_>,
    ) -> Result<(), crate::venue::historical::FundingHistoryVenueError> {
        use crate::venue::historical::FundingHistoryVenueError as E;
        let native = super::protocol::resolved_instrument(
            request.instrument,
            E::CatalogNotRead,
            E::NativeInstrument,
        )?;
        if native.delivery {
            return Err(E::NativeInstrument(
                "delivery contracts do not pay perpetual funding".to_owned(),
            ));
        }
        let retention_start = request.observed_at_ms - 180 * 86_400_000;
        if request.start_ms < retention_start {
            return Err(E::OutsideVenueRetention {
                oldest_retained_time: Some(crate::venue::historical::derived_timestamp_ms(
                    retention_start,
                )),
                detail: "Gate funding history retains 180 days",
            });
        }
        url.set_path(&super::protocol::path(&native, "funding_rate"));
        set_query(
            url,
            &[
                ("contract", native.native_symbol.clone()),
                ("from", request.start_ms.div_euclid(1_000).to_string()),
                (
                    "to",
                    (request.end_exclusive_ms - 1).div_euclid(1_000).to_string(),
                ),
                ("limit", request.wire_page_size(1_000).to_string()),
            ],
        );
        Ok(())
    }
    fn decode_funding_rates(
        &self,
        body: &[u8],
        request: &crate::venue::historical::FundingRatePageRequest<'_>,
    ) -> Result<
        crate::venue::historical::FundingRatePage,
        crate::venue::historical::FundingHistoryVenueError,
    > {
        use crate::venue::historical::{source_timestamp_ms, FundingHistoryVenueError as E};
        #[derive(Deserialize)]
        struct Rate {
            t: i64,
            r: Box<RawValue>,
        }
        let rows: Vec<Rate> = serde_json::from_slice(body)
            .map_err(|_| E::MalformedResponse("invalid Gate funding JSON"))?;
        let rates = rows
            .into_iter()
            .filter(|r| (request.start_ms..request.end_exclusive_ms).contains(&(r.t * 1_000)))
            .map(|r| {
                Ok(v1::HistoricalFundingRate {
                    funding_time: Some(source_timestamp_ms(r.t * 1_000)),
                    rate: Some(crate::venue::historical::raw_financial_decimal(&r.r)?),
                    mark_price: None,
                    rate_type: None,
                    interval_ms: None,
                })
            })
            .collect::<Result<_, E>>()?;
        crate::venue::historical::finish_funding_page(rates, request, true, 1_000)
    }
}
