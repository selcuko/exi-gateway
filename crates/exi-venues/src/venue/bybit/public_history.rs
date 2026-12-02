//! Bounded V5 public history. Recent trades have no historical cursor.
use super::response::{
    decimal, i64_stringish, object, required_array, result_object, string, stringish,
    success_document,
};
use crate::clock::epoch_ms_now;
use crate::venue::dispatch::row_refusal;
use crate::venue::historical::{
    contract_timestamp_ceil_ms, derived_timestamp_ms, source_timestamp_ms, HistoricalInterval,
};
use crate::venue::history_acquisition::{
    history_problem, HistoryAcquisition, PublicHistoryCall, PublicHistoryReply,
};
use crate::venue::language::dependency_problem;
use crate::venue::{compare_venue_decimals, format_venue_decimal, parse_venue_decimal};
use exi_contract::{v1, ValidateContract};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
fn unavailable(detail: &str) -> v1::Problem {
    history_problem(
        v1::HistoricalPageProblemId::SourceMappingUnavailable,
        detail,
    )
}
fn malformed(error: impl std::fmt::Display) -> v1::Problem {
    dependency_problem(&error.to_string())
}
fn observed() -> Result<v1::Timestamp, v1::Problem> {
    let mut t = source_timestamp_ms(epoch_ms_now().map_err(malformed)?);
    t.kind = v1::TimestampKind::Producer as i32;
    Ok(t)
}
fn window(
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    next: Option<&v1::HistoricalPageContinuation>,
) -> Result<(i64, i64), v1::Problem> {
    let (start, end) = next.map_or((start, end), |n| {
        (n.start_time.as_ref(), n.end_time_exclusive.as_ref())
    });
    Ok((
        contract_timestamp_ceil_ms(start.ok_or_else(|| unavailable("missing start time"))?)
            .map_err(malformed)?,
        contract_timestamp_ceil_ms(end.ok_or_else(|| unavailable("missing end time"))?)
            .map_err(malformed)?,
    ))
}
fn continuation(
    start: i64,
    end: i64,
    fingerprint: Vec<u8>,
    cursor: String,
    previous: Option<&v1::HistoricalPageContinuation>,
) -> Result<Option<v1::HistoricalPageContinuation>, v1::Problem> {
    if cursor.is_empty() {
        return Ok(None);
    }
    if previous.is_some_and(|p| p.native_cursor == cursor.as_bytes()) {
        return Err(history_problem(
            v1::HistoricalPageProblemId::NoCursorProgress,
            "Bybit repeated its history cursor",
        ));
    }
    Ok(Some(v1::HistoricalPageContinuation {
        start_time: Some(source_timestamp_ms(start)),
        end_time_exclusive: Some(source_timestamp_ms(end)),
        query_fingerprint_sha256: fingerprint,
        native_cursor: cursor.into_bytes(),
        boundary_rows: Vec::new(),
    }))
}
fn native_cursor(next: Option<&v1::HistoricalPageContinuation>) -> Result<String, v1::Problem> {
    String::from_utf8(next.map_or_else(Vec::new, |p| p.native_cursor.clone())).map_err(malformed)
}
fn identity(
    row: &Map<String, Value>,
    time: &'static str,
    id: Option<&'static str>,
) -> Result<v1::HistoricalRecordIdentity, v1::Problem> {
    Ok(v1::HistoricalRecordIdentity {
        native_id: id
            .map(|f| stringish(row, f))
            .transpose()
            .map_err(malformed)?
            .unwrap_or_default(),
        source_time: Some(source_timestamp_ms(
            i64_stringish(row, time).map_err(malformed)?,
        )),
        native_sequence: None,
    })
}
fn quantity(value: v1::ExactDecimal, asset: String) -> v1::HistoricalQuantity {
    v1::HistoricalQuantity {
        value: Some(value),
        unit: v1::HistoricalValueUnit::BaseAsset as i32,
        asset: Some(asset),
    }
}
fn instrument(
    scope: Option<&v1::HistoricalStatisticsScope>,
) -> Result<&v1::InstrumentIdentity, v1::Problem> {
    match scope.and_then(|s| s.scope.as_ref()) {
        Some(v1::historical_statistics_scope::Scope::Instrument(i))
            if i.market_type == v1::MarketType::Futures as i32 =>
        {
            Ok(i)
        }
        _ => Err(unavailable(
            "Bybit statistics require one linear instrument",
        )),
    }
}
fn stats_interval(interval: &str) -> Result<&'static str, v1::Problem> {
    match interval {
        "5m" => Ok("5min"),
        "15m" => Ok("15min"),
        "30m" => Ok("30min"),
        "1h" => Ok("1h"),
        "4h" => Ok("4h"),
        "1d" => Ok("1d"),
        _ => Err(unavailable("Bybit statistics interval is unsupported")),
    }
}
fn candle_interval(interval: &str) -> Result<HistoricalInterval, v1::Problem> {
    let metadata = crate::kline_interval::canonical_chart_kline_interval(interval)
        .ok_or_else(|| unavailable("unsupported candle interval"))?;
    let wire = exi_contract::historical_kline_interval_token(
        v1::ExiVenue::Bybit,
        v1::MarketType::Futures,
        interval,
    )
    .ok_or_else(|| unavailable("unsupported Bybit candle interval"))?;
    Ok(HistoricalInterval {
        canonical: metadata.token,
        boundary: metadata.boundary,
        calendar_week_anchor: Some(super::historical::WEEK_ANCHOR),
        wire,
    })
}
async fn acquire(
    acquisition: &mut HistoryAcquisition<'_>,
    path: &str,
    query: &[(&str, String)],
) -> Result<Value, v1::Problem> {
    let request = acquisition.build_get(path, query)?;
    let body = acquisition.read(request, 1).await?;
    success_document(&body).map_err(malformed)
}
fn check_rows(rows: &[Value], cap: u32) -> Result<(), v1::Problem> {
    if rows.len() > cap as usize {
        Err(history_problem(
            v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
            "Bybit returned more rows than requested",
        ))
    } else {
        Ok(())
    }
}
fn check_scope(
    result: &Map<String, Value>,
    category: &str,
    symbol: Option<&str>,
) -> Result<(), v1::Problem> {
    if result.contains_key("category") && string(result, "category").map_err(malformed)? != category
    {
        return Err(unavailable("Bybit returned another category"));
    }
    if let Some(symbol) = symbol {
        if string(result, "symbol").map_err(malformed)? != symbol {
            return Err(unavailable("Bybit returned another symbol"));
        }
    }
    Ok(())
}
fn checked_time(
    row: &Map<String, Value>,
    field: &'static str,
    start: i64,
    end: i64,
) -> Result<i64, v1::Problem> {
    let time = i64_stringish(row, field).map_err(malformed)?;
    if time < start || time >= end {
        return Err(malformed(
            "Bybit row is outside the requested half-open window",
        ));
    }
    Ok(time)
}
// Both inputs are fractions <= 1. Checked integer division generates guard
// digits; the shared ingress parser owns the final half-even rounding.
pub(super) fn account_ratio(
    long: &v1::ExactDecimal,
    short: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, v1::Problem> {
    let one = parse_venue_decimal(b"1").map_err(malformed)?;
    let zero = parse_venue_decimal(b"0").map_err(malformed)?;
    for value in [long, short] {
        if compare_venue_decimals(value, &zero)
            .map_err(malformed)?
            .is_lt()
            || compare_venue_decimals(value, &one)
                .map_err(malformed)?
                .is_gt()
        {
            return Err(malformed("account proportions are outside [0,1]"));
        }
    }
    let scale = u32::try_from(exi_syntax::decimal::FINANCIAL_DECIMAL_SCALE).map_err(malformed)?;
    let coefficient = |d: &v1::ExactDecimal| -> Result<i128, v1::Problem> {
        let text = format_venue_decimal(d).map_err(malformed)?;
        let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
        let digits = format!("{whole}{fraction:0<width$}", width = scale as usize);
        digits.parse().map_err(malformed)
    };
    let n = coefficient(long)?;
    let d = coefficient(short)?;
    if d <= 0 {
        return Err(unavailable(
            "Bybit short proportion is zero; a finite ratio is unavailable",
        ));
    }
    let factor = 10_i128
        .checked_pow(scale + 2)
        .ok_or_else(|| malformed("ratio overflow"))?;
    let numerator = n
        .checked_mul(factor)
        .ok_or_else(|| malformed("ratio overflow"))?;
    let quotient = numerator / d;
    // Retain a nonzero remainder as a sticky digit so an apparent tie cannot round down.
    let guard = format!(
        "{}.{:0width$}{}",
        quotient / factor,
        quotient % factor,
        if numerator % d == 0 { "0" } else { "1" },
        width = (scale + 2) as usize
    );
    parse_venue_decimal(guard.as_bytes()).map_err(malformed)
}
pub async fn read(
    call: &PublicHistoryCall,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    match call {
        PublicHistoryCall::GetHistoricalTrades(r) => {
            let page = trades(r, acquisition).await?;
            Ok(PublicHistoryReply::GetHistoricalTrades(v1::HistoricalTradeResult {
                outcome: Some(v1::historical_trade_result::Outcome::Page(page)),
            }))
        }
        PublicHistoryCall::GetHistoricalIndexPriceKlines(r) => {
            let index = r.index.as_ref().ok_or_else(|| unavailable("missing index"))?;
            if index.market_type != v1::MarketType::Futures as i32 {
                return Err(unavailable("Bybit has no spot index candle history"));
            }
            let (_, quote, launch, _) = catalog(acquisition, "linear", &index.native_index_symbol).await?;
            if quote != index.quote_asset {
                return Err(unavailable("index quote asset disagrees with Bybit catalog"));
            }
            require_launch(r.start_time.as_ref(), r.continuation.as_ref(), launch)?;
            let (records, _, continuation, refused_rows) = candles(
                acquisition, "/v5/market/index-price-kline", &index.native_index_symbol,
                &r.interval, r.page_size, r.start_time.as_ref(), r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(), r.query_fingerprint(), false,
            ).await?;
            let page = v1::HistoricalIndexPriceKlinePage {
                index: r.index.clone(), records, continuation,
                observed_at: Some(observed()?), refused_rows,
            };
            Ok(PublicHistoryReply::GetHistoricalIndexPriceKlines(v1::HistoricalIndexPriceKlineResult {
                outcome: Some(v1::historical_index_price_kline_result::Outcome::Page(page)),
            }))
        }
        PublicHistoryCall::GetHistoricalRateKlines(r) => {
            let i = r.instrument.as_ref().ok_or_else(|| unavailable("missing instrument"))?;
            if i.market_type != v1::MarketType::Futures as i32 || r.kind != v1::HistoricalRateKind::PremiumIndex as i32 {
                return Err(unavailable("premium index candles require a linear perpetual"));
            }
            let (_, _, launch, product) = catalog(acquisition, "linear", &i.venue_symbol).await?;
            if product != "LinearPerpetual" {
                return Err(unavailable("Bybit premium-index source covers only linear perpetuals"));
            }
            require_launch(r.start_time.as_ref(), r.continuation.as_ref(), launch)?;
            let (_, records, continuation, refused_rows) = candles(
                acquisition, "/v5/market/premium-index-price-kline", &i.venue_symbol,
                &r.interval, r.page_size, r.start_time.as_ref(), r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(), r.query_fingerprint(), true,
            ).await?;
            let page = v1::HistoricalRateKlinePage {
                instrument: r.instrument.clone(), records, continuation,
                observed_at: Some(observed()?), refused_rows,
            };
            Ok(PublicHistoryReply::GetHistoricalRateKlines(v1::HistoricalRateKlineResult {
                outcome: Some(v1::historical_rate_kline_result::Outcome::Page(page)),
            }))
        }
        PublicHistoryCall::GetHistoricalOpenInterest(r) => {
            let page = open_interest(r, acquisition).await?;
            Ok(PublicHistoryReply::GetHistoricalOpenInterest(v1::HistoricalOpenInterestResult {
                outcome: Some(v1::historical_open_interest_result::Outcome::Page(page)),
            }))
        }
        PublicHistoryCall::GetHistoricalLongShortRatios(r) => {
            let page = account_ratios(r, acquisition).await?;
            Ok(PublicHistoryReply::GetHistoricalLongShortRatios(v1::HistoricalLongShortRatioResult {
                outcome: Some(v1::historical_long_short_ratio_result::Outcome::Page(page)),
            }))
        }
        _ => Err(unavailable("Bybit offers no admitted historical source for this fact; price history is candles, not point prices")),
    }
}
async fn trades(
    r: &v1::HistoricalTradeRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<v1::HistoricalTradePage, v1::Problem> {
    let i = r
        .instrument
        .as_ref()
        .ok_or_else(|| unavailable("missing instrument"))?;
    let category = if i.market_type == v1::MarketType::Spot as i32 {
        "spot"
    } else {
        "linear"
    };
    let cap = if category == "spot" { 60 } else { 1000 };
    if r.page_size > cap
        || r.native_start_id.is_some()
        || r.continuation.is_some()
        || r.kind == v1::HistoricalTradeKind::Aggregate as i32
    {
        return Err(unavailable(
            "Bybit recent trades have no time or ID cursor; spot cap 60, linear cap 1000",
        ));
    }
    let (start, end) = window(r.start_time.as_ref(), r.end_time_exclusive.as_ref(), None)?;
    let (base, _, _, _) = catalog(acquisition, category, &i.venue_symbol).await?;
    let doc = acquire(
        acquisition,
        "/v5/market/recent-trade",
        &[
            ("category", category.into()),
            ("symbol", i.venue_symbol.clone()),
            ("limit", cap.to_string()),
        ],
    )
    .await?;
    let result = result_object(&doc).map_err(malformed)?;
    check_scope(result, category, None)?;
    let rows = required_array(result, "list").map_err(malformed)?;
    check_rows(rows, cap)?;
    let oldest = rows
        .iter()
        .map(|v| object(v, "trade").and_then(|o| i64_stringish(o, "time")))
        .collect::<Result<Vec<_>, _>>()
        .map_err(malformed)?
        .into_iter()
        .min();
    let oldest = oldest.ok_or_else(|| {
        unavailable(
            "Bybit returned no recent trade observations; the requested window is unavailable",
        )
    })?;
    if start < oldest || (rows.len() == cap as usize && start == oldest) {
        return Err(history_problem(v1::HistoricalPageProblemId::OutsideVenueRetention,
            "requested start is outside the proved recent trade set or at its truncated boundary; older trade history is unavailable"));
    }
    let receive = acquisition.received_at()?.clone();
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    let mut ids = BTreeSet::new();
    for value in rows {
        let decoded = (|| -> Result<Option<v1::HistoricalTrade>, v1::Problem> {
            let row = object(value, "trade").map_err(malformed)?;
            let time = i64_stringish(row, "time").map_err(malformed)?;
            if time < start || time >= end {
                return Ok(None);
            }
            if string(row, "symbol").map_err(malformed)? != i.venue_symbol {
                return Err(malformed("trade symbol mismatch"));
            }
            let block = row
                .get("isBlockTrade")
                .and_then(Value::as_bool)
                .ok_or_else(|| malformed("missing block trade flag"))?;
            let kind = if block {
                v1::HistoricalTradeKind::Block
            } else {
                v1::HistoricalTradeKind::Individual
            };
            if kind as i32 != r.kind {
                return Ok(None);
            }
            let id = identity(row, "time", Some("execId"))?;
            if !ids.insert(id.native_id.clone()) {
                return Err(malformed("duplicate native trade ID"));
            }
            let side = match string(row, "side").map_err(malformed)? {
                "Buy" => v1::OrderSide::Buy,
                "Sell" => v1::OrderSide::Sell,
                _ => return Err(malformed("invalid trade side")),
            };
            let record = v1::HistoricalTrade {
                identity: Some(id),
                kind: kind as i32,
                price: Some(decimal(row, "price").map_err(malformed)?),
                quantity: Some(quantity(
                    decimal(row, "size").map_err(malformed)?,
                    base.clone(),
                )),
                taker_side: Some(side as i32),
                receive_time: Some(receive.clone()),
                ..Default::default()
            };
            record.validate_contract().map_err(malformed)?;
            Ok(Some(record))
        })();
        match decoded {
            Ok(Some(record)) => records.push(record),
            Ok(None) => {}
            Err(error) => refused_rows.push(row_refusal(value.to_string(), &error.detail)),
        }
    }
    if records.len() + refused_rows.len() > r.page_size as usize {
        return Err(history_problem(
            v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
            "Bybit has no cursor to return this dense recent window in the requested page size",
        ));
    }
    records.sort_by_key(|r| {
        (
            r.identity
                .as_ref()
                .and_then(|i| i.source_time.as_ref())
                .map(|t| t.epoch_value),
            r.identity.as_ref().map(|i| i.native_id.clone()),
        )
    });
    Ok(v1::HistoricalTradePage {
        instrument: r.instrument.clone(),
        records,
        continuation: None,
        observed_at: Some(observed()?),
        refused_rows,
    })
}
async fn open_interest(
    r: &v1::HistoricalOpenInterestRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<v1::HistoricalOpenInterestPage, v1::Problem> {
    let i = instrument(r.scope.as_ref())?;
    let period = stats_interval(&r.interval)?;
    let (base, _, launch, _) = catalog(acquisition, "linear", &i.venue_symbol).await?;
    require_launch(r.start_time.as_ref(), r.continuation.as_ref(), launch)?;
    let (result, start, end) = statistics(
        acquisition,
        "/v5/market/open-interest",
        i,
        "intervalTime",
        period,
        r.page_size,
        200,
        r.start_time.as_ref(),
        r.end_time_exclusive.as_ref(),
        r.continuation.as_ref(),
    )
    .await?;
    check_scope(&result, "linear", Some(&i.venue_symbol))?;
    let rows = required_array(&result, "list").map_err(malformed)?;
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    let mut times = BTreeSet::new();
    for value in rows {
        let decoded = (|| -> Result<v1::HistoricalOpenInterest, v1::Problem> {
            let row = object(value, "open interest").map_err(malformed)?;
            let t = checked_time(row, "timestamp", start, end)?;
            if !times.insert(t) {
                return Err(malformed("duplicate open interest time"));
            }
            let record = v1::HistoricalOpenInterest {
                identity: Some(identity(row, "timestamp", None)?),
                interval: r.interval.clone(),
                open_interest: Some(quantity(
                    decimal(row, "openInterest").map_err(malformed)?,
                    base.clone(),
                )),
                additional_values: if row.contains_key("singleOpenInterest") {
                    vec![quantity(
                        decimal(row, "singleOpenInterest").map_err(malformed)?,
                        base.clone(),
                    )]
                } else {
                    Vec::new()
                },
            };
            record.validate_contract().map_err(malformed)?;
            Ok(record)
        })();
        match decoded {
            Ok(record) => {
                let id = record
                    .identity
                    .as_ref()
                    .ok_or_else(|| malformed("missing statistic identity"))?;
                if !r
                    .continuation
                    .as_ref()
                    .map(|n| n.already_delivered(id))
                    .transpose()
                    .map_err(malformed)?
                    .unwrap_or(false)
                {
                    records.push(record);
                }
            }
            Err(error) => refused_rows.push(row_refusal(value.to_string(), &error.detail)),
        }
    }
    // Bybit lists newest first; a contract page is oldest first.
    records.sort_by_key(|record| {
        record
            .identity
            .as_ref()
            .and_then(|identity| identity.source_time.as_ref())
            .map(|time| time.epoch_value)
    });
    let continuation = statistics_continuation(
        rows,
        start,
        end,
        r.query_fingerprint(),
        optional_cursor(&result)?,
        r.continuation.as_ref(),
    )?;
    Ok(v1::HistoricalOpenInterestPage {
        scope: r.scope.clone(),
        records,
        continuation,
        observed_at: Some(observed()?),
        refused_rows,
    })
}
async fn account_ratios(
    r: &v1::HistoricalLongShortRatioRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<v1::HistoricalLongShortRatioPage, v1::Problem> {
    let i = instrument(r.scope.as_ref())?;
    let period = stats_interval(&r.interval)?;
    let (_, quote, launch, _) = catalog(acquisition, "linear", &i.venue_symbol).await?;
    require_launch(r.start_time.as_ref(), r.continuation.as_ref(), launch)?;
    if quote != "USDT" || r.kind != v1::HistoricalRatioKind::Accounts as i32 {
        return Err(unavailable(
            "Bybit account ratio covers USDT linear account proportions only",
        ));
    }
    let (remaining_start, _) = window(
        r.start_time.as_ref(),
        r.end_time_exclusive.as_ref(),
        r.continuation.as_ref(),
    )?;
    if remaining_start < 1_595_203_200_000 {
        return Err(history_problem(
            v1::HistoricalPageProblemId::OutsideVenueRetention,
            "Bybit account ratio begins 2020-07-20 UTC",
        ));
    }
    let (result, start, end) = statistics(
        acquisition,
        "/v5/market/account-ratio",
        i,
        "period",
        period,
        r.page_size,
        500,
        r.start_time.as_ref(),
        r.end_time_exclusive.as_ref(),
        r.continuation.as_ref(),
    )
    .await?;
    let rows = required_array(&result, "list").map_err(malformed)?;
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    let mut times = BTreeSet::new();
    for value in rows {
        let decoded = (|| -> Result<v1::HistoricalRatio, v1::Problem> {
            let row = object(value, "account ratio").map_err(malformed)?;
            let t = checked_time(row, "timestamp", start, end)?;
            if !times.insert(t) || string(row, "symbol").map_err(malformed)? != i.venue_symbol {
                return Err(malformed("ratio identity mismatch"));
            }
            let long = decimal(row, "buyRatio").map_err(malformed)?;
            let short = decimal(row, "sellRatio").map_err(malformed)?;
            let record = v1::HistoricalRatio {
                identity: Some(identity(row, "timestamp", None)?),
                interval: r.interval.clone(),
                kind: r.kind,
                ratio: Some(account_ratio(&long, &short)?),
                long_proportion: Some(long),
                short_proportion: Some(short),
                native_population: "all position holders".into(),
                proportion_unit: Some(v1::HistoricalValueUnit::Fraction as i32),
            };
            record.validate_contract().map_err(malformed)?;
            Ok(record)
        })();
        match decoded {
            Ok(record) => {
                let id = record
                    .identity
                    .as_ref()
                    .ok_or_else(|| malformed("missing statistic identity"))?;
                if !r
                    .continuation
                    .as_ref()
                    .map(|n| n.already_delivered(id))
                    .transpose()
                    .map_err(malformed)?
                    .unwrap_or(false)
                {
                    records.push(record);
                }
            }
            Err(error) => refused_rows.push(row_refusal(value.to_string(), &error.detail)),
        }
    }
    // Bybit lists newest first; a contract page is oldest first.
    records.sort_by_key(|record| {
        record
            .identity
            .as_ref()
            .and_then(|identity| identity.source_time.as_ref())
            .map(|time| time.epoch_value)
    });
    let continuation = statistics_continuation(
        rows,
        start,
        end,
        r.query_fingerprint(),
        optional_cursor(&result)?,
        r.continuation.as_ref(),
    )?;
    Ok(v1::HistoricalLongShortRatioPage {
        scope: r.scope.clone(),
        records,
        continuation,
        observed_at: Some(observed()?),
        refused_rows,
    })
}
fn optional_cursor(result: &Map<String, Value>) -> Result<String, v1::Problem> {
    match result.get("nextPageCursor") {
        Some(Value::String(v)) => Ok(v.clone()),
        None => Ok(String::new()),
        _ => Err(malformed("invalid Bybit cursor")),
    }
}
#[allow(clippy::too_many_arguments)]
async fn statistics(
    acquisition: &mut HistoryAcquisition<'_>,
    path: &str,
    i: &v1::InstrumentIdentity,
    parameter: &str,
    interval: &str,
    size: u32,
    cap: u32,
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    next: Option<&v1::HistoricalPageContinuation>,
) -> Result<(Map<String, Value>, i64, i64), v1::Problem> {
    if size > cap {
        return Err(unavailable(
            "requested page exceeds Bybit's native statistic cap",
        ));
    }
    let (start, end) = window(start, end, next)?;
    let doc = acquire(
        acquisition,
        path,
        &[
            ("category", "linear".into()),
            ("symbol", i.venue_symbol.clone()),
            (parameter, interval.into()),
            ("startTime", start.to_string()),
            ("endTime", (end - 1).to_string()),
            ("limit", size.to_string()),
            ("cursor", native_cursor(next)?),
        ],
    )
    .await?;
    let result = result_object(&doc).map_err(malformed)?.clone();
    check_rows(required_array(&result, "list").map_err(malformed)?, size)?;
    Ok((result, start, end))
}
#[allow(clippy::too_many_arguments)]
async fn candles(
    acquisition: &mut HistoryAcquisition<'_>,
    path: &str,
    symbol: &str,
    interval: &str,
    size: u32,
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    next: Option<&v1::HistoricalPageContinuation>,
    fingerprint: Vec<u8>,
    rate: bool,
) -> Result<
    (
        Vec<v1::HistoricalPriceCandle>,
        Vec<v1::HistoricalRateCandle>,
        Option<v1::HistoricalPageContinuation>,
        Vec<v1::RowRefusal>,
    ),
    v1::Problem,
> {
    if next.is_some_and(|n| !n.native_cursor.is_empty()) {
        return Err(unavailable("Bybit candles have no native cursor"));
    }
    let (start, end) = window(start, end, next)?;
    let interval = candle_interval(interval)?;
    let doc = acquire(
        acquisition,
        path,
        &[
            ("category", "linear".into()),
            ("symbol", symbol.into()),
            ("interval", interval.wire.into()),
            ("start", start.to_string()),
            ("end", (end - 1).to_string()),
            ("limit", size.to_string()),
        ],
    )
    .await?;
    let result = result_object(&doc).map_err(malformed)?;
    check_scope(result, "linear", Some(symbol))?;
    let rows = required_array(result, "list").map_err(malformed)?;
    check_rows(rows, size)?;
    let now = acquisition.now_ms().map_err(malformed)?;
    let mut prices = Vec::new();
    let mut rates = Vec::new();
    let mut refusals = Vec::new();
    let mut oldest = end;
    let mut times = BTreeSet::new();
    for value in rows {
        let decoded = (|| {
            let row = value
                .as_array()
                .ok_or_else(|| malformed("candle is not an array"))?;
            if row.len() != 5 {
                return Err(malformed("candle requires exactly five native fields"));
            }
            let open = row[0]
                .as_str()
                .ok_or_else(|| malformed("invalid candle time"))?
                .parse::<i64>()
                .map_err(malformed)?;
            if open < start || open >= end || !times.insert(open) {
                return Err(malformed("candle outside window or duplicate open"));
            }
            oldest = oldest.min(open);
            if interval.floor_open_ms(open).map_err(malformed)? != open {
                return Err(malformed("candle is not interval aligned"));
            }
            let close = interval.advance_open_ms(open, 1).map_err(malformed)?;
            if close > now || close > end {
                return Ok(());
            }
            let d =
                |n: usize| parse_venue_decimal(row[n].to_string().as_bytes()).map_err(malformed);
            if rate {
                let r = v1::HistoricalRateCandle {
                    open_time: Some(source_timestamp_ms(open)),
                    close_time: Some(derived_timestamp_ms(close - 1)),
                    open: Some(d(1)?),
                    high: Some(d(2)?),
                    low: Some(d(3)?),
                    close: Some(d(4)?),
                    kind: v1::HistoricalRateKind::PremiumIndex as i32,
                };
                r.validate_contract().map_err(malformed)?;
                rates.push(r);
            } else {
                let r = v1::HistoricalPriceCandle {
                    open_time: Some(source_timestamp_ms(open)),
                    close_time: Some(derived_timestamp_ms(close - 1)),
                    open: Some(d(1)?),
                    high: Some(d(2)?),
                    low: Some(d(3)?),
                    close: Some(d(4)?),
                };
                r.validate_contract().map_err(malformed)?;
                prices.push(r);
            }
            Ok(())
        })();
        if let Err(e) = decoded {
            refusals.push(row_refusal(value.to_string(), &e.detail));
        }
    }
    if !refusals.is_empty() {
        return Err(malformed(
            "Bybit candle page has unrepresentable rows; its paging boundary cannot be proved",
        ));
    }
    let continuation = if rows.len() == size as usize && oldest > start {
        Some(v1::HistoricalPageContinuation {
            start_time: Some(source_timestamp_ms(start)),
            end_time_exclusive: Some(source_timestamp_ms(oldest)),
            query_fingerprint_sha256: fingerprint,
            native_cursor: Vec::new(),
            boundary_rows: Vec::new(),
        })
    } else {
        None
    };
    prices.sort_by_key(|r| r.open_time.as_ref().map(|t| t.epoch_value));
    rates.sort_by_key(|r| r.open_time.as_ref().map(|t| t.epoch_value));
    Ok((prices, rates, continuation, refusals))
}
async fn catalog(
    acquisition: &mut HistoryAcquisition<'_>,
    category: &str,
    symbol: &str,
) -> Result<(String, String, i64, String), v1::Problem> {
    let doc = acquire(
        acquisition,
        "/v5/market/instruments-info",
        &[("category", category.into()), ("symbol", symbol.into())],
    )
    .await?;
    let result = result_object(&doc).map_err(malformed)?;
    check_scope(result, category, None)?;
    let rows = required_array(result, "list").map_err(malformed)?;
    if rows.len() != 1 {
        return Err(unavailable(
            "Bybit catalog does not identify exactly one instrument",
        ));
    }
    let row = object(&rows[0], "instrument").map_err(malformed)?;
    if string(row, "symbol").map_err(malformed)? != symbol {
        return Err(unavailable("catalog symbol mismatch"));
    }
    let launch = if category == "linear" {
        i64_stringish(row, "launchTime").map_err(malformed)?
    } else {
        0
    };
    Ok((
        string(row, "baseCoin").map_err(malformed)?.into(),
        string(row, "quoteCoin").map_err(malformed)?.into(),
        launch,
        if category == "linear" {
            string(row, "contractType").map_err(malformed)?.into()
        } else {
            String::new()
        },
    ))
}
fn require_launch(
    start: Option<&v1::Timestamp>,
    next: Option<&v1::HistoricalPageContinuation>,
    launch: i64,
) -> Result<(), v1::Problem> {
    let start = next
        .and_then(|n| n.start_time.as_ref())
        .or(start)
        .ok_or_else(|| unavailable("missing start time"))?;
    if contract_timestamp_ceil_ms(start).map_err(malformed)? < launch {
        return Err(history_problem(
            v1::HistoricalPageProblemId::OutsideVenueRetention,
            "history starts before Bybit's published instrument launch",
        ));
    }
    Ok(())
}
fn statistics_continuation(
    rows: &[Value],
    start: i64,
    end: i64,
    fingerprint: Vec<u8>,
    cursor: String,
    previous: Option<&v1::HistoricalPageContinuation>,
) -> Result<Option<v1::HistoricalPageContinuation>, v1::Problem> {
    let identities = rows
        .iter()
        .map(|v| {
            identity(
                object(v, "statistic").map_err(malformed)?,
                "timestamp",
                None,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    if identities.is_empty() && !cursor.is_empty() {
        return Err(history_problem(
            v1::HistoricalPageProblemId::NoCursorProgress,
            "Bybit returned a cursor without a statistic identity",
        ));
    }
    if let Some(previous) = previous {
        let delivered = identities
            .iter()
            .map(|i| previous.already_delivered(i))
            .collect::<Result<Vec<_>, _>>()
            .map_err(malformed)?;
        if delivered.iter().all(|v| *v) && !cursor.is_empty() {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "Bybit returned no new statistic identity",
            ));
        }
    }
    let oldest = identities
        .iter()
        .filter_map(|i| i.source_time.as_ref().map(|t| t.epoch_value))
        .min();
    let mut next = continuation(start, end, fingerprint, cursor, previous)?;
    if let (Some(n), Some(oldest)) = (&mut next, oldest) {
        n.end_time_exclusive = Some(source_timestamp_ms(
            oldest
                .checked_add(1)
                .ok_or_else(|| malformed("statistic time overflow"))?
                .min(end),
        ));
        n.boundary_rows = identities
            .into_iter()
            .filter(|i| {
                i.source_time
                    .as_ref()
                    .is_some_and(|t| t.epoch_value == oldest)
            })
            .collect();
        if let Some(previous) = previous {
            for i in &previous.boundary_rows {
                if i.source_time
                    .as_ref()
                    .is_some_and(|t| t.epoch_value == oldest)
                    && !n.boundary_rows.contains(i)
                {
                    n.boundary_rows.push(i.clone());
                }
            }
        }
    }
    Ok(next)
}
