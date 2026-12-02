//! Classic recent trades and index observations; UTA price/rate candles.
use std::collections::{BTreeMap, BTreeSet};

use exi_contract::v1;
use serde::Deserialize;
use serde_json::value::RawValue;

use super::catalog::{catalog_lookup, instruments, KucoinInstrument};
use crate::clock::timestamp_scalar;
use crate::venue::dispatch::{now_ms, producer_timestamp_ms};
use crate::venue::historical::{
    derived_timestamp_ms, source_timestamp_ms, CalendarWeekAnchor, HistoricalInterval,
    HistoricalVenueError,
};
use crate::venue::history_acquisition::{
    history_problem, HistoryAcquisition, PublicHistoryCall, PublicHistoryReply,
};
use crate::venue::{catalog_not_discovered_problem, parse_venue_decimal};

type Fields = BTreeMap<String, Box<RawValue>>;

fn unavailable(detail: &str) -> v1::Problem {
    history_problem(
        v1::HistoricalPageProblemId::SourceMappingUnavailable,
        detail,
    )
}
fn malformed(error: impl std::fmt::Display) -> v1::Problem {
    crate::venue::language::dependency_problem(&format!("KuCoin history: {error}"))
}
pub(super) fn text(raw: &RawValue) -> Result<String, v1::Problem> {
    if raw.get().starts_with('"') {
        serde_json::from_str(raw.get()).map_err(malformed)
    } else {
        Ok(raw.get().to_owned())
    }
}
pub(super) fn field<'a>(row: &'a Fields, name: &str) -> Result<&'a RawValue, v1::Problem> {
    row.get(name)
        .map(Box::as_ref)
        .ok_or_else(|| malformed(format!("missing {name}")))
}
pub(super) fn decimal(raw: &RawValue) -> Result<v1::ExactDecimal, v1::Problem> {
    parse_venue_decimal(text(raw)?.as_bytes()).map_err(malformed)
}
fn integer(raw: &RawValue) -> Result<i64, v1::Problem> {
    text(raw)?.parse().map_err(malformed)
}
fn document<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, v1::Problem> {
    let root: Fields = serde_json::from_slice(body).map_err(malformed)?;
    if text(field(&root, "code")?)? != "200000" {
        return Err(malformed("upstream refused the history request"));
    }
    serde_json::from_str(field(&root, "data")?.get()).map_err(malformed)
}
fn native(
    instrument: &v1::InstrumentIdentity,
) -> Result<std::sync::Arc<KucoinInstrument>, v1::Problem> {
    let market = v1::MarketType::try_from(instrument.market_type).map_err(malformed)?;
    catalog_lookup(market, &instrument.venue_symbol)
        .map_err(malformed)?
        .resolve(catalog_not_discovered_problem, || {
            unavailable("instrument is absent from the KuCoin catalog")
        })
}
fn index_native(
    acquisition: &HistoryAcquisition<'_>,
    index: &v1::IndexIdentity,
) -> Result<std::sync::Arc<KucoinInstrument>, v1::Problem> {
    if index.market_type != v1::MarketType::Futures as i32 {
        return Err(unavailable("KuCoin spot has no historical index source"));
    }
    instruments(v1::MarketType::Futures)
        .map_err(malformed)?
        .into_iter()
        .find(|n| {
            n.index_symbol.as_deref() == Some(&index.native_index_symbol)
                && n.quote_asset == index.quote_asset
        })
        .map(std::sync::Arc::new)
        .ok_or_else(|| {
            acquisition.catalog_miss(unavailable(
                "index identity is absent from the KuCoin futures catalog",
            ))
        })
}
fn observed() -> Result<v1::Timestamp, v1::Problem> {
    Ok(producer_timestamp_ms(
        now_ms(None).map_err(|_| malformed("clock unavailable"))?,
    ))
}
fn source_ns(value: i128) -> Result<v1::Timestamp, v1::Problem> {
    Ok(v1::Timestamp {
        epoch_value: i64::try_from(value).map_err(malformed)?,
        unit: v1::TimeUnit::Nanoseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    })
}
fn bounds(
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    next: Option<&v1::HistoricalPageContinuation>,
) -> Result<(i128, i128), v1::Problem> {
    let (start, end) = next.map_or((start, end), |n| {
        (n.start_time.as_ref(), n.end_time_exclusive.as_ref())
    });
    Ok((
        timestamp_scalar(start.ok_or_else(|| malformed("missing start time"))?),
        timestamp_scalar(end.ok_or_else(|| malformed("missing end time"))?),
    ))
}
fn ms(value: i128) -> Result<i64, v1::Problem> {
    i64::try_from(value.div_euclid(1_000_000)).map_err(malformed)
}

/// Newest-first native pages keep the boundary instant and every delivered ID.
/// They never step past an unresolved same-time identity.
#[allow(clippy::too_many_arguments)]
fn finish<T>(
    mut rows: Vec<T>,
    size: u32,
    start: i128,
    end: i128,
    fingerprint: Vec<u8>,
    previous: Option<&v1::HistoricalPageContinuation>,
    more: bool,
    identity: impl Fn(&T) -> v1::HistoricalRecordIdentity,
) -> Result<(Vec<T>, Option<v1::HistoricalPageContinuation>), v1::Problem> {
    rows.sort_by_key(|r| {
        let id = identity(r);
        (
            id.source_time.as_ref().map(timestamp_scalar),
            id.native_id,
            id.native_sequence,
        )
    });
    let mut seen = BTreeSet::new();
    rows.retain(|r| {
        let id = identity(r);
        let t = id.source_time.as_ref().map(timestamp_scalar).unwrap_or(0);
        t >= start && t < end && !previous.is_some_and(|p| p.boundary_rows.contains(&id))
    });
    for row in &rows {
        let id = identity(row);
        if !seen.insert((
            id.native_id.clone(),
            id.source_time.as_ref().map(timestamp_scalar),
            id.native_sequence.clone(),
        )) {
            return Err(malformed("duplicate native history identity"));
        }
    }
    let truncated = rows.len() > size as usize;
    if truncated {
        rows.drain(..rows.len() - size as usize);
    }
    let continuation = if more || truncated {
        let first = rows.first().ok_or_else(|| {
            history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "native page makes no progress",
            )
        })?;
        let t = identity(first)
            .source_time
            .as_ref()
            .map(timestamp_scalar)
            .ok_or_else(|| malformed("missing boundary time"))?;
        let boundary_rows = rows
            .iter()
            .map(&identity)
            .filter(|id| id.source_time.as_ref().map(timestamp_scalar) == Some(t))
            .collect::<Vec<_>>();
        let mut boundary_rows = boundary_rows;
        if let Some(p) = previous {
            boundary_rows.extend(
                p.boundary_rows
                    .iter()
                    .filter(|id| id.source_time.as_ref().map(timestamp_scalar) == Some(t))
                    .cloned(),
            );
        }
        if boundary_rows.len() >= 1000 {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "native boundary exceeds the identity bound",
            ));
        }
        Some(v1::HistoricalPageContinuation {
            start_time: Some(source_ns(start)?),
            end_time_exclusive: Some(source_ns(t + 1)?),
            query_fingerprint_sha256: fingerprint,
            native_cursor: {
                let id = identity(first);
                if id.native_id.is_empty() {
                    id.native_sequence.unwrap_or_default().into_bytes()
                } else {
                    id.native_id.into_bytes()
                }
            },
            boundary_rows,
        })
    } else {
        None
    };
    Ok((rows, continuation))
}
async fn read(
    acquisition: &mut HistoryAcquisition<'_>,
    market: v1::MarketType,
    path: &str,
    query: &[(&str, String)],
    weight: u32,
) -> Result<Vec<u8>, v1::Problem> {
    let mut url = acquisition.url(market, path);
    crate::venue::historical::set_query(&mut url, query);
    let request = reqwest::Request::new(reqwest::Method::GET, url);
    acquisition.read(request, weight).await
}

pub(super) fn uta_interval(token: &str) -> Result<HistoricalInterval, HistoricalVenueError> {
    let meta = crate::kline_interval::canonical_chart_kline_interval(token)
        .ok_or(HistoricalVenueError::UnsupportedInterval)?;
    let wire = match token {
        "1m" => "1min",
        "3m" => "3min",
        "5m" => "5min",
        "15m" => "15min",
        "30m" => "30min",
        "1h" => "1hour",
        "2h" => "2hour",
        "4h" => "4hour",
        "8h" => "8hour",
        "12h" => "12hour",
        "1d" => "1day",
        "1w" => "1week",
        "1M" => "1month",
        _ => return Err(HistoricalVenueError::UnsupportedInterval),
    };
    Ok(HistoricalInterval {
        canonical: meta.token,
        boundary: meta.boundary,
        calendar_week_anchor: Some(CalendarWeekAnchor::Monday),
        wire,
    })
}
pub(super) fn uta_query(
    symbol: String,
    kind: &'static str,
    interval: HistoricalInterval,
    start_ms: i64,
    end_ms: i64,
) -> Result<Vec<(&'static str, String)>, HistoricalVenueError> {
    if interval
        .fixed_duration_ms()
        .is_some_and(|ms| ms < 28_800_000)
        && start_ms < 1_735_689_600_000
    {
        return Err(HistoricalVenueError::OutsideVenueRetention {
            oldest_retained_time: Some(derived_timestamp_ms(1_735_689_600_000)),
            detail: "UTA futures intervals below eight hours start on 2025-01-01",
        });
    }
    if end_ms > interval.advance_open_ms(interval.floor_open_ms(start_ms)?, 1000)? {
        return Err(HistoricalVenueError::MalformedResponse(
            "UTA candle request exceeds EXI's 1,000-bucket acquisition bound",
        ));
    }
    Ok(vec![
        ("symbol", symbol),
        ("tradeType", "FUTURES".to_owned()),
        ("klineType", kind.to_owned()),
        ("interval", interval.wire.to_owned()),
        ("startAt", start_ms.div_euclid(1000).to_string()),
        ("endAt", (end_ms - 1).div_euclid(1000).to_string()),
    ])
}
#[derive(Deserialize)]
pub(super) struct UtaCandles {
    pub symbol: String,
    #[serde(rename = "tradeType")]
    pub trade_type: String,
    #[serde(rename = "klineType")]
    pub kline_type: Option<String>,
    pub list: Vec<Vec<Box<RawValue>>>,
}
pub(super) fn uta_rows(
    body: &[u8],
    symbol: &str,
    kind: &str,
) -> Result<Vec<Vec<Box<RawValue>>>, v1::Problem> {
    let data: UtaCandles = document(body)?;
    if data.symbol != symbol
        || data.trade_type != "FUTURES"
        || data.kline_type.as_deref() != Some(kind)
    {
        return Err(malformed("UTA candle identity differs from the request"));
    }
    if data.list.len() > 200 {
        return Err(history_problem(
            v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
            "UTA futures candle count exceeds 200",
        ));
    }
    Ok(data.list)
}
fn interval_error(error: HistoricalVenueError) -> v1::Problem {
    match error {
        HistoricalVenueError::MalformedResponse(detail)
            if detail == "UTA candle request exceeds EXI's 1,000-bucket acquisition bound" =>
        {
            history_problem(
                v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
                detail,
            )
        }
        HistoricalVenueError::OutsideVenueRetention {
            oldest_retained_time,
            detail,
        } => {
            let mut problem =
                history_problem(v1::HistoricalPageProblemId::OutsideVenueRetention, detail);
            problem.historical_refusal = Some(Box::new(v1::HistoricalRefusal {
                reason: v1::HistoricalRefusalReason::OutsideVenueRetention as i32,
                oldest_retained_time,
            }));
            problem
        }
        _ => unavailable(&error.to_string()),
    }
}
fn three_months_before(now: i64) -> Result<i64, HistoricalVenueError> {
    let invalid = || HistoricalVenueError::TimestampOutOfRange;
    let t = time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(now) * 1_000_000)
        .map_err(|_| invalid())?;
    let month = t.year() * 12 + i32::from(u8::from(t.month())) - 1 - 3;
    let year = month.div_euclid(12);
    let month =
        time::Month::try_from(u8::try_from(month.rem_euclid(12) + 1).map_err(|_| invalid())?)
            .map_err(|_| invalid())?;
    let date = time::Date::from_calendar_date(year, month, t.day().min(month.length(year)))
        .map_err(|_| invalid())?;
    i64::try_from(t.replace_date(date).unix_timestamp_nanos() / 1_000_000).map_err(|_| invalid())
}
fn candle_identity(row: &v1::HistoricalPriceCandle) -> v1::HistoricalRecordIdentity {
    v1::HistoricalRecordIdentity {
        native_id: String::new(),
        source_time: row.open_time.clone(),
        native_sequence: None,
    }
}
fn candle(
    row: &[Box<RawValue>],
    interval: HistoricalInterval,
) -> Result<v1::HistoricalPriceCandle, v1::Problem> {
    if row.len() < 5 {
        return Err(malformed("short UTA candle row"));
    }
    let open_ms = integer(&row[0])?
        .checked_mul(1000)
        .ok_or_else(|| malformed("candle timestamp overflow"))?;
    let close = interval.advance_open_ms(open_ms, 1).map_err(malformed)? - 1;
    if interval.floor_open_ms(open_ms).map_err(malformed)? != open_ms {
        return Err(malformed("unaligned UTA candle open"));
    }
    Ok(v1::HistoricalPriceCandle {
        open_time: Some(source_timestamp_ms(open_ms)),
        close_time: Some(v1::Timestamp {
            kind: v1::TimestampKind::Derived as i32,
            ..source_timestamp_ms(close)
        }),
        open: Some(decimal(&row[1])?),
        high: Some(decimal(&row[2])?),
        low: Some(decimal(&row[3])?),
        close: Some(decimal(&row[4])?),
    })
}

pub async fn history(
    call: &PublicHistoryCall,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    call.validate_contract().map_err(malformed)?;
    match call {
        PublicHistoryCall::GetHistoricalTrades(r) => {
            if r.kind != v1::HistoricalTradeKind::Individual as i32 || r.native_start_id.is_some() {
                return Err(unavailable(
                    "KuCoin offers only the newest 100 individual trades without an ID query",
                ));
            }
            let instrument = r
                .instrument
                .as_ref()
                .ok_or_else(|| malformed("missing instrument"))?;
            let n = native(instrument)?;
            let market = v1::MarketType::try_from(instrument.market_type).map_err(malformed)?;
            let (start, end) = bounds(
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(),
            )?;
            let body = read(
                acquisition,
                market,
                if market == v1::MarketType::Spot {
                    "/api/v1/market/histories"
                } else {
                    "/api/v1/trade/history"
                },
                &[("symbol", n.native_symbol.clone())],
                if market == v1::MarketType::Spot { 3 } else { 5 },
            )
            .await?;
            let source: Vec<Fields> = document(&body)?;
            if source.len() > 100 {
                return Err(history_problem(
                    v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
                    "recent trade count exceeds 100",
                ));
            }
            let count = source.len();
            let mut rows = Vec::new();
            for row in source {
                let time = integer(field(
                    &row,
                    if market == v1::MarketType::Spot {
                        "time"
                    } else {
                        "ts"
                    },
                )?)?;
                let sequence = text(field(&row, "sequence")?)?;
                let native_id = if market == v1::MarketType::Spot {
                    row.get("tradeId")
                        .map(|id| text(id))
                        .transpose()?
                        .unwrap_or_default()
                } else {
                    text(field(&row, "tradeId")?)?
                };
                let side = match text(field(&row, "side")?)?.as_str() {
                    "buy" => v1::OrderSide::Buy,
                    "sell" => v1::OrderSide::Sell,
                    _ => return Err(malformed("unknown trade side")),
                };
                rows.push(v1::HistoricalTrade {
                    identity: Some(v1::HistoricalRecordIdentity {
                        native_id,
                        source_time: Some(source_ns(i128::from(time))?),
                        native_sequence: Some(sequence),
                    }),
                    kind: r.kind,
                    price: Some(decimal(field(&row, "price")?)?),
                    quantity: Some(v1::HistoricalQuantity {
                        value: Some(decimal(field(&row, "size")?)?),
                        unit: if market == v1::MarketType::Spot {
                            v1::HistoricalValueUnit::BaseAsset
                        } else {
                            v1::HistoricalValueUnit::Contracts
                        } as i32,
                        asset: if market == v1::MarketType::Spot {
                            Some(
                                instrument
                                    .venue_symbol
                                    .strip_suffix(&n.quote_asset)
                                    .ok_or_else(|| unavailable("catalog base asset unavailable"))?
                                    .to_owned(),
                            )
                        } else {
                            None
                        },
                    }),
                    taker_side: Some(side as i32),
                    first_trade_id: None,
                    last_trade_id: None,
                    quote_quantity: None,
                    receive_time: Some(v1::Timestamp {
                        kind: v1::TimestampKind::Receive as i32,
                        ..producer_timestamp_ms(
                            now_ms(None).map_err(|_| malformed("clock unavailable"))?,
                        )
                    }),
                });
            }
            if rows.is_empty()
                || (count == 100
                    && rows
                        .iter()
                        .filter_map(|r| {
                            r.identity
                                .as_ref()?
                                .source_time
                                .as_ref()
                                .map(timestamp_scalar)
                        })
                        .min()
                        .is_some_and(|oldest| start < oldest))
            {
                return Err(history_problem(
                    v1::HistoricalPageProblemId::OutsideVenueRetention,
                    "requested trade window precedes the observed recent-only page",
                ));
            }
            let (records, continuation) = finish(
                rows,
                r.page_size,
                start,
                end,
                r.query_fingerprint(),
                r.continuation.as_ref(),
                false,
                |r| r.identity.clone().expect("decoded identity"),
            )?;
            Ok(PublicHistoryReply::GetHistoricalTrades(
                v1::HistoricalTradeResult {
                    outcome: Some(v1::historical_trade_result::Outcome::Page(
                        v1::HistoricalTradePage {
                            instrument: r.instrument.clone(),
                            records,
                            continuation,
                            observed_at: Some(observed()?),
                            refused_rows: Vec::new(),
                        },
                    )),
                },
            ))
        }
        PublicHistoryCall::GetHistoricalIndexPrices(r) => {
            let index = r.index.as_ref().ok_or_else(|| malformed("missing index"))?;
            index_native(acquisition, index)?;
            let (start, end) = bounds(
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(),
            )?;
            let now = acquisition
                .now_ms()
                .map_err(|_| malformed("clock unavailable"))?;
            if ms(start)? < three_months_before(now).map_err(malformed)? {
                return Err(history_problem(
                    v1::HistoricalPageProblemId::OutsideVenueRetention,
                    "Classic index observations retain three calendar months",
                ));
            }
            let body = read(
                acquisition,
                v1::MarketType::Futures,
                "/api/v1/index/query",
                &[
                    ("symbol", index.native_index_symbol.clone()),
                    ("startAt", ms(start)?.to_string()),
                    ("endAt", ms(end - 1)?.to_string()),
                    ("reverse", "true".into()),
                    ("maxCount", "100".into()),
                ],
                2,
            )
            .await?;
            #[derive(Deserialize)]
            struct Page {
                #[serde(rename = "dataList")]
                rows: Vec<Fields>,
                #[serde(rename = "hasMore")]
                more: bool,
            }
            let page: Page = document(&body)?;
            if page.rows.len() > 100 {
                return Err(malformed("index count exceeds 100"));
            }
            let mut rows = Vec::new();
            for row in page.rows {
                if text(field(&row, "symbol")?)? != index.native_index_symbol {
                    return Err(malformed("index row names another index"));
                }
                let t = integer(field(&row, "timePoint")?)?;
                let granularity = integer(field(&row, "granularity")?)?;
                rows.push(v1::HistoricalIndexPrice {
                    identity: Some(v1::HistoricalRecordIdentity {
                        native_id: String::new(),
                        source_time: Some(source_timestamp_ms(t)),
                        native_sequence: None,
                    }),
                    price: Some(decimal(field(&row, "value")?)?),
                    source_granularity: Some(v1::Duration {
                        duration_value: u64::try_from(granularity).map_err(malformed)?,
                        unit: v1::TimeUnit::Milliseconds as i32,
                    }),
                });
            }
            let (records, continuation) = finish(
                rows,
                r.page_size,
                start,
                end,
                r.query_fingerprint(),
                r.continuation.as_ref(),
                page.more,
                |r| r.identity.clone().expect("decoded identity"),
            )?;
            Ok(PublicHistoryReply::GetHistoricalIndexPrices(
                v1::HistoricalIndexPriceResult {
                    outcome: Some(v1::historical_index_price_result::Outcome::Page(
                        v1::HistoricalIndexPricePage {
                            index: r.index.clone(),
                            records,
                            continuation,
                            observed_at: Some(observed()?),
                            refused_rows: Vec::new(),
                        },
                    )),
                },
            ))
        }
        PublicHistoryCall::GetHistoricalIndexPriceKlines(r) => {
            let n = index_native(
                acquisition,
                r.index.as_ref().ok_or_else(|| malformed("missing index"))?,
            )?;
            let interval = uta_interval(&r.interval).map_err(interval_error)?;
            let (start, end) = bounds(
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(),
            )?;
            let query = uta_query(
                n.native_symbol.clone(),
                "INDEX_PRICE",
                interval,
                ms(start)?,
                ms(end)?,
            )
            .map_err(interval_error)?;
            let body = read(
                acquisition,
                v1::MarketType::Spot,
                "/api/ua/v2/market/kline",
                &query,
                3,
            )
            .await?;
            let source = uta_rows(&body, &n.native_symbol, "INDEX_PRICE")?;
            let more = source.len() == 200;
            let rows = source
                .iter()
                .map(|r| candle(r, interval))
                .collect::<Result<Vec<_>, _>>()?;
            let (records, continuation) = finish(
                rows,
                r.page_size,
                start,
                end,
                r.query_fingerprint(),
                r.continuation.as_ref(),
                more,
                candle_identity,
            )?;
            Ok(PublicHistoryReply::GetHistoricalIndexPriceKlines(
                v1::HistoricalIndexPriceKlineResult {
                    outcome: Some(v1::historical_index_price_kline_result::Outcome::Page(
                        v1::HistoricalIndexPriceKlinePage {
                            index: r.index.clone(),
                            records,
                            continuation,
                            observed_at: Some(observed()?),
                            refused_rows: Vec::new(),
                        },
                    )),
                },
            ))
        }
        PublicHistoryCall::GetHistoricalRateKlines(r) => {
            let instrument = r
                .instrument
                .as_ref()
                .ok_or_else(|| malformed("missing instrument"))?;
            if instrument.market_type != v1::MarketType::Futures as i32
                || r.kind != v1::HistoricalRateKind::PremiumIndex as i32
            {
                return Err(unavailable(
                    "only futures premium-index rate candles are offered",
                ));
            }
            let n = native(instrument)?;
            let interval = uta_interval(&r.interval).map_err(interval_error)?;
            let (start, end) = bounds(
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(),
            )?;
            let query = uta_query(
                n.native_symbol.clone(),
                "PREMIUM_INDEX",
                interval,
                ms(start)?,
                ms(end)?,
            )
            .map_err(interval_error)?;
            let body = read(
                acquisition,
                v1::MarketType::Spot,
                "/api/ua/v2/market/kline",
                &query,
                3,
            )
            .await?;
            let source = uta_rows(&body, &n.native_symbol, "PREMIUM_INDEX")?;
            let more = source.len() == 200;
            let rows = source
                .iter()
                .map(|r| candle(r, interval))
                .collect::<Result<Vec<_>, _>>()?;
            let (rows, continuation) = finish(
                rows,
                r.page_size,
                start,
                end,
                r.query_fingerprint(),
                r.continuation.as_ref(),
                more,
                candle_identity,
            )?;
            let kind = r.kind;
            let records = rows
                .into_iter()
                .map(|r| v1::HistoricalRateCandle {
                    open_time: r.open_time,
                    close_time: r.close_time,
                    open: r.open,
                    high: r.high,
                    low: r.low,
                    close: r.close,
                    kind,
                })
                .collect();
            Ok(PublicHistoryReply::GetHistoricalRateKlines(
                v1::HistoricalRateKlineResult {
                    outcome: Some(v1::historical_rate_kline_result::Outcome::Page(
                        v1::HistoricalRateKlinePage {
                            instrument: r.instrument.clone(),
                            records,
                            continuation,
                            observed_at: Some(observed()?),
                            refused_rows: Vec::new(),
                        },
                    )),
                },
            ))
        }
        PublicHistoryCall::GetHistoricalOpenInterest(r) => {
            let instrument = match r.scope.as_ref().and_then(|s| s.scope.as_ref()) {
                Some(v1::historical_statistics_scope::Scope::Instrument(i))
                    if i.market_type == v1::MarketType::Futures as i32 =>
                {
                    i
                }
                _ => {
                    return Err(unavailable(
                        "UTA open interest requires one futures instrument",
                    ))
                }
            };
            let n = native(instrument)?;
            let interval = uta_interval(&r.interval).map_err(interval_error)?;
            let retention = match r.interval.as_str() {
                "5m" | "15m" | "30m" | "1h" | "4h" => 7,
                "1d" => 70,
                _ => return Err(unavailable("UTA historical OI interval is unsupported")),
            };
            let (start, end) = bounds(
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(),
            )?;
            let now = acquisition
                .now_ms()
                .map_err(|_| malformed("clock unavailable"))?;
            if ms(start)? < (now - retention * 86_400_000).max(1_766_966_400_000) {
                return Err(history_problem(v1::HistoricalPageProblemId::OutsideVenueRetention,"UTA OI retains seven days for intraday intervals and seventy days for daily intervals, from 2025-12-29"));
            }
            let cap = r.page_size.min(200);
            let body = read(
                acquisition,
                v1::MarketType::Spot,
                "/api/ua/v2/market/open-interest",
                &[
                    ("symbol", n.native_symbol.clone()),
                    ("interval", interval.wire.to_owned()),
                    ("pageSize", cap.to_string()),
                    ("startAt", ms(start)?.to_string()),
                    ("endAt", ms(end - 1)?.to_string()),
                ],
                10,
            )
            .await?;
            let source: Vec<Fields> = document(&body)?;
            if source.len() > cap as usize {
                return Err(malformed("OI native count exceeds requested cap"));
            }
            let more = source.len() == cap as usize;
            let rows = source
                .iter()
                .map(|row| {
                    Ok(v1::HistoricalOpenInterest {
                        identity: Some(v1::HistoricalRecordIdentity {
                            native_id: String::new(),
                            source_time: Some(source_timestamp_ms(integer(field(row, "ts")?)?)),
                            native_sequence: None,
                        }),
                        interval: r.interval.clone(),
                        open_interest: Some(v1::HistoricalQuantity {
                            value: Some(decimal(field(row, "openInterest")?)?),
                            unit: v1::HistoricalValueUnit::Contracts as i32,
                            asset: None,
                        }),
                        additional_values: Vec::new(),
                    })
                })
                .collect::<Result<Vec<_>, v1::Problem>>()?;
            let (records, continuation) = finish(
                rows,
                r.page_size,
                start,
                end,
                r.query_fingerprint(),
                r.continuation.as_ref(),
                more,
                |row| row.identity.clone().expect("decoded identity"),
            )?;
            Ok(PublicHistoryReply::GetHistoricalOpenInterest(
                v1::HistoricalOpenInterestResult {
                    outcome: Some(v1::historical_open_interest_result::Outcome::Page(
                        v1::HistoricalOpenInterestPage {
                            scope: r.scope.clone(),
                            records,
                            continuation,
                            observed_at: Some(observed()?),
                            refused_rows: Vec::new(),
                        },
                    )),
                },
            ))
        }
        _ => Err(unavailable(
            "KuCoin publishes no admitted history source for this family",
        )),
    }
}
