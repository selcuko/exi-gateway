//! Bounded public history. Native contracts and currency statistics keep their units.
use super::response::decimal_token;
use crate::clock::epoch_ms_now;
use crate::venue::historical::{
    contract_timestamp_ceil_ms, derived_timestamp_ms, source_timestamp_ms, HistoricalInterval,
};
use crate::venue::history_acquisition::{
    history_problem, HistoryAcquisition, PublicHistoryCall as Call, PublicHistoryReply as Reply,
};
use exi_contract::{v1, ValidateContract};
use serde_json::Value;
use url::Url;

fn unavailable(detail: &str) -> v1::Problem {
    history_problem(
        v1::HistoricalPageProblemId::SourceMappingUnavailable,
        detail,
    )
}
fn malformed(detail: &str) -> v1::Problem {
    crate::venue::language::dependency_problem(detail)
}
/// The instrument's OKX record, or the retryable catalog problem while its
/// market's catalog has not been read.
fn okx_instrument(
    instrument: &v1::InstrumentIdentity,
) -> Result<std::sync::Arc<super::catalog::OkxInstrument>, v1::Problem> {
    super::catalog::native_instrument_lookup(instrument)
        .map_err(|e| unavailable(&e.to_string()))?
        .resolve(crate::venue::catalog_not_discovered_problem, || {
            unavailable(
                &super::OkxCatalogError::UnknownInstrument(instrument.venue_symbol.clone())
                    .to_string(),
            )
        })
}
fn millis(time: Option<&v1::Timestamp>) -> Result<i64, v1::Problem> {
    contract_timestamp_ceil_ms(time.ok_or_else(|| malformed("missing history time"))?)
        .map_err(|e| malformed(&e.to_string()))
}
fn stamp(ms: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}
fn text(value: &Value) -> Result<&str, v1::Problem> {
    value
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| malformed("OKX history field is not a nonempty string"))
}
fn field<'a>(row: &'a Value, key: &str) -> Result<&'a Value, v1::Problem> {
    row.get(key)
        .ok_or_else(|| malformed(&format!("OKX history row omits {key}")))
}
fn integer(value: &Value) -> Result<i64, v1::Problem> {
    text(value)?
        .parse()
        .map_err(|_| malformed("invalid OKX history integer"))
}
fn decimal(value: &Value) -> Result<v1::ExactDecimal, v1::Problem> {
    decimal_token(text(value)?).map_err(|e| malformed(&e.to_string()))
}
fn quantity(
    value: &Value,
    unit: v1::HistoricalValueUnit,
    asset: Option<&str>,
) -> Result<v1::HistoricalQuantity, v1::Problem> {
    Ok(v1::HistoricalQuantity {
        value: Some(decimal(value)?),
        unit: unit as i32,
        asset: asset.map(str::to_owned),
    })
}
fn identity(ms: i64, native_id: String) -> v1::HistoricalRecordIdentity {
    v1::HistoricalRecordIdentity {
        native_id,
        source_time: Some(source_timestamp_ms(ms)),
        native_sequence: None,
    }
}
fn bounds(
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    next: Option<&v1::HistoricalPageContinuation>,
) -> Result<(i64, i64), v1::Problem> {
    match next {
        Some(next) => Ok((
            millis(next.start_time.as_ref())?,
            millis(next.end_time_exclusive.as_ref())?,
        )),
        None => Ok((millis(start)?, millis(end)?)),
    }
}
fn continuation(
    start: i64,
    end: i64,
    fingerprint: Vec<u8>,
    cursor: Vec<u8>,
) -> v1::HistoricalPageContinuation {
    v1::HistoricalPageContinuation {
        start_time: Some(source_timestamp_ms(start)),
        end_time_exclusive: Some(source_timestamp_ms(end)),
        query_fingerprint_sha256: fingerprint,
        native_cursor: cursor,
        boundary_rows: Vec::new(),
    }
}
async fn acquire(
    base: &Url,
    path: &str,
    query: &[(String, String)],
    weight: u32,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<Vec<Value>, v1::Problem> {
    let mut url = base.clone();
    url.set_path(path);
    url.set_query(None);
    url.query_pairs_mut()
        .extend_pairs(query.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    let request = reqwest::Request::new(reqwest::Method::GET, url);
    let body = acquisition.read(request, weight).await?;
    let envelope: Value =
        serde_json::from_slice(&body).map_err(|_| malformed("invalid OKX history JSON"))?;
    if envelope.get("code").and_then(Value::as_str) != Some("0") {
        return Err(malformed("OKX history reports an upstream refusal"));
    }
    envelope
        .get("data")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| malformed("OKX history omits data"))
}
fn pair(key: &str, value: impl ToString) -> (String, String) {
    (key.to_owned(), value.to_string())
}
fn refusal(row: &Value, problem: v1::Problem) -> v1::RowRefusal {
    v1::RowRefusal {
        row: row.to_string(),
        problem: Some(problem),
        instrument: None,
    }
}
struct Period {
    interval: HistoricalInterval,
    offset_ms: i64,
}
impl Period {
    fn floor(&self, ms: i64) -> Result<i64, v1::Problem> {
        let shifted = ms
            .checked_add(self.offset_ms)
            .ok_or_else(|| malformed("period timestamp overflow"))?;
        self.interval
            .floor_open_ms(shifted)
            .map_err(|e| malformed(&e.to_string()))?
            .checked_sub(self.offset_ms)
            .ok_or_else(|| malformed("period timestamp overflow"))
    }
    fn close(&self, open: i64) -> Result<i64, v1::Problem> {
        let shifted = open
            .checked_add(self.offset_ms)
            .ok_or_else(|| malformed("period timestamp overflow"))?;
        self.interval
            .advance_open_ms(shifted, 1)
            .map_err(|e| malformed(&e.to_string()))?
            .checked_sub(self.offset_ms)
            .ok_or_else(|| malformed("period timestamp overflow"))
    }
}
fn interval(token: &str) -> Result<Period, v1::Problem> {
    use crate::kline_interval::KlineIntervalBoundary as Boundary;
    let (canonical, wire, boundary, offset_ms) = match token {
        "1w" | "1Wutc" => (
            "1w",
            "1Wutc",
            Boundary::Calendar {
                unit: "week",
                count: 1,
            },
            0,
        ),
        "1W" => (
            "1w",
            "1W",
            Boundary::Calendar {
                unit: "week",
                count: 1,
            },
            28_800_000,
        ),
        "1M" => (
            "1M",
            "1M",
            Boundary::Calendar {
                unit: "month",
                count: 1,
            },
            28_800_000,
        ),
        "1Mutc" => (
            "1M",
            "1Mutc",
            Boundary::Calendar {
                unit: "month",
                count: 1,
            },
            0,
        ),
        "3M" => (
            "1M",
            "3M",
            Boundary::Calendar {
                unit: "month",
                count: 3,
            },
            28_800_000,
        ),
        "3Mutc" => (
            "1M",
            "3Mutc",
            Boundary::Calendar {
                unit: "month",
                count: 3,
            },
            0,
        ),
        "2D" => (
            "1d",
            "2D",
            Boundary::Fixed {
                duration_ms: 172_800_000,
            },
            28_800_000,
        ),
        "2Dutc" => (
            "1d",
            "2Dutc",
            Boundary::Fixed {
                duration_ms: 172_800_000,
            },
            0,
        ),
        "3d" | "3Dutc" => (
            "3d",
            "3Dutc",
            Boundary::Fixed {
                duration_ms: 259_200_000,
            },
            0,
        ),
        "3D" => (
            "3d",
            "3D",
            Boundary::Fixed {
                duration_ms: 259_200_000,
            },
            28_800_000,
        ),
        "5D" => (
            "1d",
            "5D",
            Boundary::Fixed {
                duration_ms: 432_000_000,
            },
            28_800_000,
        ),
        "5Dutc" => (
            "1d",
            "5Dutc",
            Boundary::Fixed {
                duration_ms: 432_000_000,
            },
            0,
        ),
        _ => {
            let canonical = match token {
                "1H" => "1h",
                "2H" => "2h",
                "4H" => "4h",
                "6H" | "6Hutc" => "6h",
                "12H" | "12Hutc" => "12h",
                "1D" | "1Dutc" => "1d",
                v => v,
            };
            let metadata = crate::kline_interval::canonical_chart_kline_interval(canonical)
                .ok_or_else(|| unavailable("unsupported OKX history period"))?;
            let wire = match token {
                "6H" => "6H",
                "12H" => "12H",
                "1D" => "1D",
                _ => exi_contract::historical_kline_interval_token(
                    v1::ExiVenue::Okx,
                    v1::MarketType::Futures,
                    canonical,
                )
                .ok_or_else(|| unavailable("unsupported OKX history period"))?,
            };
            (
                metadata.token,
                wire,
                metadata.boundary,
                if matches!(token, "6H" | "12H" | "1D") {
                    28_800_000
                } else {
                    0
                },
            )
        }
    };
    Ok(Period {
        interval: HistoricalInterval {
            canonical,
            boundary,
            calendar_week_anchor: Some(crate::venue::historical::CalendarWeekAnchor::Monday),
            wire,
        },
        offset_ms,
    })
}

pub(super) async fn read(
    call: &Call,
    base: &Url,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<Reply, v1::Problem> {
    match call {
        Call::GetHistoricalTrades(r) => trades(r, base, acquisition).await,
        Call::GetHistoricalIndexPriceKlines(r) => index_candles(r, base, acquisition).await,
        Call::GetHistoricalOpenInterest(_) | Call::GetHistoricalLongShortRatios(_) | Call::GetHistoricalTopTraderRatios(_) | Call::GetHistoricalTakerVolumes(_) => statistics(call, base, acquisition).await,
        _ => Err(unavailable("OKX offers no admitted historical source for this fact; mark candles and settled funding use their existing RPCs")),
    }
}

async fn trades(
    r: &v1::HistoricalTradeRequest,
    base: &Url,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<Reply, v1::Problem> {
    if r.native_start_id.is_some() {
        return Err(unavailable(
            "OKX starts trade windows by time; native trade IDs belong to the continuation",
        ));
    }
    if r.kind != v1::HistoricalTradeKind::Individual as i32 {
        return Err(unavailable(
            "OKX history-trades publishes individual trades only",
        ));
    }
    let instrument = r
        .instrument
        .as_ref()
        .ok_or_else(|| malformed("missing instrument"))?;
    let mapping = okx_instrument(instrument)?;
    let now = acquisition
        .now_ms()
        .map_err(|e| malformed(&e.to_string()))?;
    let (start, end) = bounds(
        r.start_time.as_ref(),
        r.end_time_exclusive.as_ref(),
        r.continuation.as_ref(),
    )?;
    let retention = super::historical::funding_retention_start_ms(now)
        .map_err(|e| malformed(&e.to_string()))?;
    if millis(r.start_time.as_ref())? < retention {
        return Err(history_problem(
            v1::HistoricalPageProblemId::OutsideVenueRetention,
            "OKX trade history keeps at most three calendar months",
        ));
    }
    let cursor = r
        .continuation
        .as_ref()
        .filter(|c| !c.native_cursor.is_empty())
        .map(|c| std::str::from_utf8(&c.native_cursor))
        .transpose()
        .map_err(|_| malformed("invalid trade cursor"))?
        .or(r.native_start_id.as_deref());
    if let Some(cursor) = cursor {
        cursor
            .parse::<u64>()
            .map_err(|_| malformed("invalid trade ID cursor"))?;
    }
    let cap = r.page_size.min(100) as usize;
    let query = vec![
        pair("instId", &mapping.native_instrument_id),
        pair("limit", cap),
        pair("type", if cursor.is_some() { "1" } else { "2" }),
        pair(
            "after",
            cursor.map_or_else(|| end.to_string(), str::to_owned),
        ),
    ];
    // Timestamp pagination starts the window; trade IDs continue every same-time trade.
    let rows = acquire(
        base,
        "/api/v5/market/history-trades",
        &query,
        1,
        acquisition,
    )
    .await?;
    let now = epoch_ms_now().map_err(|e| malformed(&e.to_string()))?;
    if rows.len() > cap {
        return Err(acquisition.bound_problem());
    }
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    let mut previous = cursor
        .map(str::parse::<u64>)
        .transpose()
        .map_err(|_| malformed("invalid trade cursor"))?;
    let mut last = None;
    let mut previous_time = None;
    let mut crossed_start = false;
    for row in &rows {
        // Cursor/time/identity errors refuse the page: skipping them could lose a boundary.
        let id = text(field(row, "tradeId")?)?;
        let numeric_id = id
            .parse::<u64>()
            .map_err(|_| malformed("invalid native trade ID"))?;
        let ms = integer(field(row, "ts")?)?;
        if text(field(row, "instId")?)? != mapping.native_instrument_id {
            return Err(unavailable(
                "trade history response belongs to another instrument",
            ));
        }
        if previous_time.is_some_and(|p| ms > p) {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "trade timestamps do not advance backwards with their native IDs",
            ));
        }
        previous_time = Some(ms);
        if previous.is_some_and(|p| numeric_id >= p) {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "OKX trade IDs do not advance backwards",
            ));
        }
        previous = Some(numeric_id);
        last = Some(id.to_owned());
        if ms < start {
            crossed_start = true;
            continue;
        }
        if ms >= end {
            continue;
        }
        let decoded = (|| {
            let side = match text(field(row, "side")?)? {
                "buy" => v1::OrderSide::Buy,
                "sell" => v1::OrderSide::Sell,
                _ => return Err(malformed("invalid trade side")),
            };
            let (unit, asset) = if instrument.market_type == v1::MarketType::Spot as i32 {
                (
                    v1::HistoricalValueUnit::BaseAsset,
                    mapping.native_instrument_id.split('-').next(),
                )
            } else {
                (v1::HistoricalValueUnit::Contracts, None)
            };
            let record = v1::HistoricalTrade {
                identity: Some(identity(ms, id.to_owned())),
                kind: r.kind,
                price: Some(decimal(field(row, "px")?)?),
                quantity: Some(quantity(field(row, "sz")?, unit, asset)?),
                taker_side: Some(side as i32),
                receive_time: Some(stamp(now, v1::TimestampKind::Receive)),
                ..Default::default()
            };
            record
                .validate_contract()
                .map_err(|e| malformed(&e.to_string()))?;
            Ok(record)
        })();
        match decoded {
            Ok(row) => records.push(row),
            Err(p) => refused_rows.push(refusal(row, p)),
        }
    }
    records.sort_by(|a, b| {
        a.identity
            .as_ref()
            .map(|v| (v.source_time.as_ref().map(|t| t.epoch_value), &v.native_id))
            .cmp(
                &b.identity
                    .as_ref()
                    .map(|v| (v.source_time.as_ref().map(|t| t.epoch_value), &v.native_id)),
            )
    });
    let next = if rows.len() == cap && !crossed_start {
        Some(continuation(
            start,
            end,
            r.query_fingerprint(),
            last.ok_or_else(|| malformed("full trade page has no cursor"))?
                .into_bytes(),
        ))
    } else {
        None
    };
    Ok(Reply::GetHistoricalTrades(v1::HistoricalTradeResult {
        outcome: Some(v1::historical_trade_result::Outcome::Page(
            v1::HistoricalTradePage {
                instrument: r.instrument.clone(),
                records,
                continuation: next,
                observed_at: Some(stamp(now, v1::TimestampKind::Producer)),
                refused_rows,
            },
        )),
    }))
}

async fn index_candles(
    r: &v1::HistoricalIndexPriceKlineRequest,
    base: &Url,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<Reply, v1::Problem> {
    let index = r.index.as_ref().ok_or_else(|| malformed("missing index"))?;
    if index.market_type != v1::MarketType::Futures as i32 {
        return Err(unavailable(
            "OKX index history requires the futures index scope",
        ));
    }
    let (_, quote) = index
        .native_index_symbol
        .rsplit_once('-')
        .ok_or_else(|| unavailable("OKX index must name its native base-quote symbol"))?;
    if quote != index.quote_asset {
        return Err(unavailable(
            "index quote asset disagrees with native symbol",
        ));
    }
    let interval = interval(&r.interval)?;
    if matches!(
        interval.interval.wire,
        "2D" | "2Dutc" | "3D" | "3Dutc" | "5D" | "5Dutc" | "3M" | "3Mutc" | "1s"
    ) {
        return Err(unavailable("OKX index candles do not offer this period"));
    }
    let (start, end) = bounds(
        r.start_time.as_ref(),
        r.end_time_exclusive.as_ref(),
        r.continuation.as_ref(),
    )?;
    let cap = r.page_size.min(100) as usize;
    let query = vec![
        pair("instId", &index.native_index_symbol),
        pair("bar", interval.interval.wire),
        pair("after", end),
        pair("before", start.saturating_sub(1)),
        pair("limit", cap),
    ];
    let rows = acquire(
        base,
        "/api/v5/market/history-index-candles",
        &query,
        2,
        acquisition,
    )
    .await?;
    let now = epoch_ms_now().map_err(|e| malformed(&e.to_string()))?;
    if rows.len() > cap {
        return Err(acquisition.bound_problem());
    }
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    let mut lowest = end;
    for row in &rows {
        let values = row
            .as_array()
            .filter(|v| v.len() == 6)
            .ok_or_else(|| malformed("invalid index candle shape"))?;
        let ms = integer(&values[0])?;
        if ms >= lowest {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "index candle times do not advance backwards",
            ));
        }
        lowest = ms;
        if !(start..end).contains(&ms) {
            continue;
        }
        match text(&values[5])? {
            "0" => continue,
            "1" => {}
            _ => return Err(malformed("invalid index candle confirmation")),
        }
        let decoded = (|| {
            let close = interval.close(ms)?;
            if interval.floor(ms)? != ms {
                return Err(malformed("index candle calendar basis disagrees"));
            }
            let candle = v1::HistoricalPriceCandle {
                open_time: Some(source_timestamp_ms(ms)),
                // The venue states no close; the next open less one millisecond.
                close_time: Some(derived_timestamp_ms(close - 1)),
                open: Some(decimal(&values[1])?),
                high: Some(decimal(&values[2])?),
                low: Some(decimal(&values[3])?),
                close: Some(decimal(&values[4])?),
            };
            candle
                .validate_contract()
                .map_err(|e| malformed(&e.to_string()))?;
            Ok(candle)
        })();
        match decoded {
            Ok(c) => records.push(c),
            Err(p) => refused_rows.push(refusal(row, p)),
        }
    }
    records.reverse();
    let next = if rows.len() == cap && lowest > start {
        Some(continuation(
            start,
            lowest,
            r.query_fingerprint(),
            Vec::new(),
        ))
    } else {
        None
    };
    Ok(Reply::GetHistoricalIndexPriceKlines(
        v1::HistoricalIndexPriceKlineResult {
            outcome: Some(v1::historical_index_price_kline_result::Outcome::Page(
                v1::HistoricalIndexPriceKlinePage {
                    index: r.index.clone(),
                    records,
                    continuation: next,
                    observed_at: Some(stamp(now, v1::TimestampKind::Producer)),
                    refused_rows,
                },
            )),
        },
    ))
}

#[derive(Clone, Copy)]
enum Statistic {
    OpenInterest,
    Ratio { kind: i32, top: bool },
    Taker,
}
struct StatisticsQuery<'a> {
    kind: Statistic,
    scope: &'a Option<v1::HistoricalStatisticsScope>,
    interval: &'a str,
    start: Option<&'a v1::Timestamp>,
    end: Option<&'a v1::Timestamp>,
    next: Option<&'a v1::HistoricalPageContinuation>,
    page_size: u32,
    fingerprint: Vec<u8>,
}
async fn statistics(
    call: &Call,
    base: &Url,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<Reply, v1::Problem> {
    macro_rules! query {
        ($r:ident,$kind:expr) => {
            StatisticsQuery {
                kind: $kind,
                scope: &$r.scope,
                interval: &$r.interval,
                start: $r.start_time.as_ref(),
                end: $r.end_time_exclusive.as_ref(),
                next: $r.continuation.as_ref(),
                page_size: $r.page_size,
                fingerprint: $r.query_fingerprint(),
            }
        };
    }
    let q = match call {
        Call::GetHistoricalOpenInterest(r) => query!(r, Statistic::OpenInterest),
        Call::GetHistoricalLongShortRatios(r) => query!(
            r,
            Statistic::Ratio {
                kind: r.kind,
                top: false
            }
        ),
        Call::GetHistoricalTopTraderRatios(r) => query!(
            r,
            Statistic::Ratio {
                kind: r.kind,
                top: true
            }
        ),
        Call::GetHistoricalTakerVolumes(r) => query!(r, Statistic::Taker),
        _ => unreachable!("statistics dispatch"),
    };
    let scope = q
        .scope
        .as_ref()
        .and_then(|s| s.scope.as_ref())
        .ok_or_else(|| malformed("missing statistics scope"))?;
    let (start, end) = bounds(q.start, q.end, q.next)?;
    let now = acquisition
        .now_ms()
        .map_err(|e| malformed(&e.to_string()))?;
    let mut query = Vec::new();
    let mut currency = false;
    let mut base_asset = None;
    let path = match scope {
        v1::historical_statistics_scope::Scope::Instrument(i) => {
            if i.market_type != v1::MarketType::Futures as i32 {
                return Err(unavailable("instrument statistics require an OKX swap"));
            }
            let native = okx_instrument(i)?;
            base_asset = native
                .native_instrument_id
                .split('-')
                .next()
                .map(str::to_owned);
            query.push(pair("instId", native.native_instrument_id.clone()));
            match q.kind {
                Statistic::OpenInterest => "/api/v5/rubik/stat/contracts/open-interest-history",
                Statistic::Taker => {
                    query.push(pair("unit", "1"));
                    "/api/v5/rubik/stat/taker-volume-contract"
                }
                Statistic::Ratio { kind, top } => match (
                    v1::HistoricalRatioKind::try_from(kind).ok(),
                    top,
                ) {
                    (Some(v1::HistoricalRatioKind::Accounts), false) => {
                        "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract"
                    }
                    (Some(v1::HistoricalRatioKind::Accounts), true) => {
                        "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract-top-trader"
                    }
                    (Some(v1::HistoricalRatioKind::Positions), true) => {
                        "/api/v5/rubik/stat/contracts/long-short-position-ratio-contract-top-trader"
                    }
                    _ => return Err(unavailable("OKX offers no instrument ratio for this kind")),
                },
            }
        }
        v1::historical_statistics_scope::Scope::Currency(c) => {
            currency = true;
            query.push(pair("ccy", &c.currency));
            match q.kind {
                Statistic::OpenInterest if c.market_type==v1::MarketType::Futures as i32=>"/api/v5/rubik/stat/contracts/open-interest-volume",
                Statistic::Ratio{kind,top:false} if kind==v1::HistoricalRatioKind::Accounts as i32 && c.market_type==v1::MarketType::Futures as i32=>"/api/v5/rubik/stat/contracts/long-short-account-ratio",
                Statistic::Ratio{kind,top:false} if kind==v1::HistoricalRatioKind::MarginLoans as i32=>"/api/v5/rubik/stat/margin/loan-ratio",
                Statistic::Taker=>return Err(unavailable("OKX currency taker-volume documentation does not establish the volume unit; no exact quantity mapping is admitted")),
                _=>return Err(unavailable("OKX offers no currency statistic for this kind/market")),
            }
        }
        _ => {
            return Err(unavailable(
                "OKX statistics do not use contract-group scope",
            ))
        }
    };
    let interval = interval(q.interval)?;
    if q.interval == "1m" || q.interval == "3m" {
        return Err(unavailable("OKX statistics do not offer this interval"));
    }
    if !currency {
        let first_open = interval.floor(now)?;
        let known_start = match q.kind {
            Statistic::Ratio { top: true, .. } => 1711065600000,
            _ if matches!(interval.interval.wire, "1D" | "1Dutc") => 1704067200000,
            _ => 1706745600000,
        };
        let oldest = interval
            .interval
            .fixed_duration_ms()
            .map(|d| first_open.saturating_sub(d * 1439))
            .unwrap_or(known_start)
            .max(known_start);
        if millis(q.start)? < oldest {
            return Err(history_problem(v1::HistoricalPageProblemId::OutsideVenueRetention,"OKX instrument statistics keep the latest 1,440 entries, bounded by their documented 2024 start"));
        }
    }
    let mut cap = q.page_size.min(100) as usize;
    let mut wire_start = start;
    if currency {
        let days = match q.interval {
            "5m" => 2,
            "1h" | "1H" => 30,
            "1d" | "1D" => 180,
            _ => {
                return Err(unavailable(
                    "currency statistics support 5m, 1h and 1d only",
                ))
            }
        };
        if millis(q.start)? < now - days * 86_400_000 {
            return Err(history_problem(
                v1::HistoricalPageProblemId::OutsideVenueRetention,
                "currency statistics window precedes OKX's period-dependent retention",
            ));
        }
        let duration = interval
            .interval
            .fixed_duration_ms()
            .ok_or_else(|| unavailable("currency statistics require a fixed interval"))?;
        cap = q.page_size.min(1000) as usize;
        wire_start = start.max(end.saturating_sub(duration * (cap as i64)));
    }
    let source_interval = if currency {
        match q.interval {
            "1h" | "1H" => "1H",
            "1d" | "1D" => "1D",
            _ => "5m",
        }
    } else {
        interval.interval.wire
    };
    query.extend([
        pair("period", source_interval),
        pair(
            "begin",
            if currency {
                wire_start
            } else {
                wire_start.saturating_sub(1)
            },
        ),
        pair("end", if currency { end - 1 } else { end }),
    ]);
    if !currency {
        query.push(pair("limit", cap));
    }
    let weight = if matches!(q.kind, Statistic::OpenInterest) && !currency {
        2
    } else {
        4
    };
    let rows = acquire(base, path, &query, weight, acquisition).await?;
    let now = epoch_ms_now().map_err(|e| malformed(&e.to_string()))?;
    if rows.len() > cap {
        return Err(acquisition.bound_problem());
    }
    let mut oi = Vec::new();
    let mut ratios = Vec::new();
    let mut takers = Vec::new();
    let mut refused_rows = Vec::new();
    let mut lowest = end;
    for row in &rows {
        let values = row
            .as_array()
            .ok_or_else(|| malformed("invalid statistic row"))?;
        let ms = integer(
            values
                .first()
                .ok_or_else(|| malformed("empty statistic row"))?,
        )?;
        if ms >= lowest {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "statistic times do not advance backwards",
            ));
        }
        lowest = ms;
        if !(wire_start..end).contains(&ms) {
            continue;
        }
        let decoded = (|| {
            let get = |n| {
                values
                    .get(n)
                    .ok_or_else(|| malformed("statistic row omits a required value"))
            };
            match q.kind {
                Statistic::OpenInterest => {
                    let (open_interest, additional_values) = if currency {
                        (
                            quantity(get(1)?, v1::HistoricalValueUnit::QuoteAsset, Some("USD"))?,
                            Vec::new(),
                        )
                    } else {
                        (
                            quantity(get(1)?, v1::HistoricalValueUnit::Contracts, None)?,
                            vec![
                                quantity(
                                    get(2)?,
                                    v1::HistoricalValueUnit::BaseAsset,
                                    base_asset.as_deref(),
                                )?,
                                quantity(
                                    get(3)?,
                                    v1::HistoricalValueUnit::QuoteAsset,
                                    Some("USD"),
                                )?,
                            ],
                        )
                    };
                    let record = v1::HistoricalOpenInterest {
                        identity: Some(identity(ms, String::new())),
                        interval: source_interval.to_owned(),
                        open_interest: Some(open_interest),
                        additional_values,
                    };
                    record
                        .validate_contract()
                        .map_err(|e| malformed(&e.to_string()))?;
                    oi.push(record);
                }
                Statistic::Ratio { kind, top } => {
                    let population = if kind == v1::HistoricalRatioKind::MarginLoans as i32 {
                        "cumulative quote-currency borrowing / base-currency borrowing"
                    } else if top {
                        "top 5% of traders by open position value"
                    } else if currency {
                        "users with net long / net short expiry and perpetual futures positions"
                    } else {
                        "all accounts with net long / net short positions in this contract"
                    };
                    let record = v1::HistoricalRatio {
                        identity: Some(identity(ms, String::new())),
                        interval: source_interval.to_owned(),
                        kind,
                        ratio: Some(decimal(get(1)?)?),
                        native_population: population.to_owned(),
                        ..Default::default()
                    };
                    record
                        .validate_contract()
                        .map_err(|e| malformed(&e.to_string()))?;
                    ratios.push(record);
                }
                Statistic::Taker => {
                    let record = v1::HistoricalTakerVolume {
                        identity: Some(identity(ms, String::new())),
                        interval: source_interval.to_owned(),
                        volumes: Some(v1::historical_taker_volume::Volumes::BuySell(
                            v1::TakerBuySellVolumes {
                                buy_volume: Some(quantity(
                                    get(2)?,
                                    v1::HistoricalValueUnit::Contracts,
                                    None,
                                )?),
                                sell_volume: Some(quantity(
                                    get(1)?,
                                    v1::HistoricalValueUnit::Contracts,
                                    None,
                                )?),
                            },
                        )),
                    };
                    record
                        .validate_contract()
                        .map_err(|e| malformed(&e.to_string()))?;
                    takers.push(record);
                }
            }
            Ok(())
        })();
        if let Err(p) = decoded {
            refused_rows.push(refusal(row, p));
        }
    }
    oi.reverse();
    ratios.reverse();
    takers.reverse();
    let remaining = if currency { wire_start } else { lowest };
    let next = if remaining > start && (currency || rows.len() == cap) {
        Some(continuation(start, remaining, q.fingerprint, Vec::new()))
    } else {
        None
    };
    let observed_at = Some(stamp(now, v1::TimestampKind::Producer));
    Ok(match call {
        Call::GetHistoricalOpenInterest(_) => {
            Reply::GetHistoricalOpenInterest(v1::HistoricalOpenInterestResult {
                outcome: Some(v1::historical_open_interest_result::Outcome::Page(
                    v1::HistoricalOpenInterestPage {
                        scope: q.scope.clone(),
                        records: oi,
                        continuation: next,
                        observed_at,
                        refused_rows,
                    },
                )),
            })
        }
        Call::GetHistoricalLongShortRatios(_) => {
            Reply::GetHistoricalLongShortRatios(v1::HistoricalLongShortRatioResult {
                outcome: Some(v1::historical_long_short_ratio_result::Outcome::Page(
                    v1::HistoricalLongShortRatioPage {
                        scope: q.scope.clone(),
                        records: ratios,
                        continuation: next,
                        observed_at,
                        refused_rows,
                    },
                )),
            })
        }
        Call::GetHistoricalTopTraderRatios(_) => {
            Reply::GetHistoricalTopTraderRatios(v1::HistoricalTopTraderRatioResult {
                outcome: Some(v1::historical_top_trader_ratio_result::Outcome::Page(
                    v1::HistoricalTopTraderRatioPage {
                        scope: q.scope.clone(),
                        records: ratios,
                        continuation: next,
                        observed_at,
                        refused_rows,
                    },
                )),
            })
        }
        Call::GetHistoricalTakerVolumes(_) => {
            Reply::GetHistoricalTakerVolumes(v1::HistoricalTakerVolumeResult {
                outcome: Some(v1::historical_taker_volume_result::Outcome::Page(
                    v1::HistoricalTakerVolumePage {
                        scope: q.scope.clone(),
                        records: takers,
                        continuation: next,
                        observed_at,
                        refused_rows,
                    },
                )),
            })
        }
        _ => unreachable!("statistics reply"),
    })
}
