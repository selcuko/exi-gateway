use super::protocol::{self as p, Error};
use crate::venue::history_acquisition::{
    history_problem, HistoryAcquisition, PublicHistoryCall, PublicHistoryReply,
};
use crate::venue::RawObject;
use exi_contract::v1;

fn unavailable(detail: &str) -> v1::Problem {
    history_problem(
        v1::HistoricalPageProblemId::SourceMappingUnavailable,
        detail,
    )
}

struct Query<'a> {
    start: &'a v1::Timestamp,
    end: &'a v1::Timestamp,
    continuation: Option<&'a v1::HistoricalPageContinuation>,
    size: u32,
    fingerprint: Vec<u8>,
}

macro_rules! query {
    ($r:expr) => {
        Query {
            start: $r.start_time.as_ref().expect("typed history start"),
            end: $r.end_time_exclusive.as_ref().expect("typed history end"),
            continuation: $r.continuation.as_ref(),
            size: $r.page_size,
            fingerprint: $r.query_fingerprint(),
        }
    };
}

impl Query<'_> {
    fn start_ns(&self) -> i128 {
        p::nanos(self.continuation.map_or(self.start, |c| {
            c.start_time.as_ref().expect("typed continuation")
        }))
    }
    fn end_ns(&self) -> i128 {
        p::nanos(self.continuation.map_or(self.end, |c| {
            c.end_time_exclusive.as_ref().expect("typed continuation")
        }))
    }
    fn offset(&self) -> Result<u64, Error> {
        self.continuation
            .filter(|c| !c.native_cursor.is_empty())
            .map(|c| {
                std::str::from_utf8(&c.native_cursor)
                    .map_err(|_| Error::Field("cursor"))?
                    .parse()
                    .map_err(|_| Error::Field("cursor"))
            })
            .transpose()
            .map(|o| o.unwrap_or(0))
    }
    fn next(&self, offset: u64) -> v1::HistoricalPageContinuation {
        v1::HistoricalPageContinuation {
            start_time: Some(self.start.clone()),
            end_time_exclusive: Some(self.end.clone()),
            query_fingerprint_sha256: self.fingerprint.clone(),
            native_cursor: offset.to_string().into_bytes(),
            boundary_rows: vec![],
        }
    }
    fn contains(&self, time: &v1::Timestamp) -> bool {
        (self.start_ns()..self.end_ns()).contains(&p::nanos(time))
    }
}

pub async fn history(
    call: &PublicHistoryCall,
    base_url: &url::Url,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    use PublicHistoryCall as C;
    let result = match call {
        C::GetHistoricalTrades(r) => {
            if r.kind != v1::HistoricalTradeKind::Individual as i32 || r.native_start_id.is_some() { return Err(unavailable("Gate has individual time-paged trades; no block, aggregate or native-start-ID route is admitted")); }
            let native = p::resolved_instrument(r.instrument.as_ref().expect("typed instrument"), crate::venue::catalog_not_discovered_problem(), |e| unavailable(&e))?;
            let q = query!(r);
            let (rows, next) = read(acquisition, base_url, &native, "trades", &q, None).await?;
            let mut records = Vec::new();
            for row in rows {
                let record = trade(&row, &native).map_err(|e| unavailable(&e.to_string()))?;
                if q.contains(record.identity.as_ref().expect("trade identity").source_time.as_ref().expect("trade time")) { records.push(record); }
            }
            records.sort_by_key(|r| (p::nanos(r.identity.as_ref().expect("identity").source_time.as_ref().expect("time")), r.identity.as_ref().expect("identity").native_id.clone()));
            PublicHistoryReply::GetHistoricalTrades(v1::HistoricalTradeResult { outcome: Some(v1::historical_trade_result::Outcome::Page(v1::HistoricalTradePage { instrument: r.instrument.clone(), records, continuation: next, observed_at: Some(p::observed()), refused_rows: vec![] })) })
        }
        C::GetHistoricalIndexPriceKlines(r) => {
            let index = r.index.as_ref().expect("typed index");
            let symbol = index.native_index_symbol.strip_prefix("index_").ok_or_else(|| unavailable("Gate index candles require the catalog's index_<contract> series"))?;
            let native = super::catalog::native_lookup(v1::MarketType::Futures, symbol).map_err(|e| unavailable(&e.to_string()))?.resolve(crate::venue::catalog_not_discovered_problem, || unavailable("index contract is absent from Gate's catalog"))?;
            if index.quote_asset != native.quote_asset { return Err(unavailable("index quote asset differs from the catalog")); }
            let q = query!(r);
            let interval = interval(&r.interval)?;
            let start_ms=i64::try_from((q.start_ns()+999_999).div_euclid(1_000_000)).map_err(|_|unavailable("candle start is outside venue time range"))?;
            let start_ms=interval.align_open_ms(start_ms).map_err(|e|unavailable(&e.to_string()))?;
            let end_ms = i64::try_from((q.end_ns()+999_999).div_euclid(1_000_000)).map_err(|_| unavailable("candle end is outside venue time range"))?;
            let page_end = interval.advance_open_ms(start_ms, q.size as usize).map_err(|e| unavailable(&e.to_string()))?.min(end_ms);
            let mut url = base_url.clone();
            url.set_path(&p::path(&native, "candlesticks"));
            crate::venue::historical::set_query(&mut url, &[("contract", index.native_index_symbol.clone()), ("from", (start_ms / 1_000).to_string()), ("to", ((page_end - 1) / 1_000).to_string()), ("interval", interval.wire.to_owned())]);
            let body = read_body(acquisition, reqwest::Request::new(reqwest::Method::GET, url)).await?;
            let rows: Vec<RawObject> = p::decode(&body).map_err(|e| unavailable(&e.to_string()))?;
            if rows.len() > q.size as usize { return Err(acquisition.bound_problem()); }
            let mut records = rows.iter().map(|row| price_candle(row, interval)).collect::<Result<Vec<_>, _>>().map_err(|e| unavailable(&e.to_string()))?;
            records.retain(|r| q.contains(r.open_time.as_ref().expect("candle open")));
            records.sort_by_key(|r| p::nanos(r.open_time.as_ref().expect("candle open")));
            let continuation = (page_end < end_ms).then(|| v1::HistoricalPageContinuation { start_time: Some(crate::venue::historical::source_timestamp_ms(page_end)), end_time_exclusive: Some(q.end.clone()), query_fingerprint_sha256: q.fingerprint.clone(), native_cursor: vec![], boundary_rows: vec![] });
            PublicHistoryReply::GetHistoricalIndexPriceKlines(v1::HistoricalIndexPriceKlineResult { outcome: Some(v1::historical_index_price_kline_result::Outcome::Page(v1::HistoricalIndexPriceKlinePage { index: r.index.clone(), records, continuation, observed_at: Some(p::observed()), refused_rows: vec![] })) })
        }
        C::GetHistoricalOpenInterest(r) => {
            let q = query!(r);
            let (_, rows, continuation) = statistics(acquisition, base_url, r.scope.as_ref().expect("typed scope"), &q, &r.interval).await?;
            let records = rows.iter().map(|row| Ok(v1::HistoricalOpenInterest { identity: Some(stat_identity(row)?), interval: r.interval.clone(), open_interest: Some(quantity(p::decimal(row, "open_interest")?, v1::HistoricalValueUnit::Contracts, None)), additional_values: p::optional_decimal(row, "open_interest_usd")?.map(|v| quantity(v, v1::HistoricalValueUnit::QuoteAsset, Some("USD".to_owned()))).into_iter().collect() })).collect::<Result<Vec<_>, Error>>().map_err(|e| unavailable(&e.to_string()))?;
            PublicHistoryReply::GetHistoricalOpenInterest(v1::HistoricalOpenInterestResult { outcome: Some(v1::historical_open_interest_result::Outcome::Page(v1::HistoricalOpenInterestPage { scope: r.scope.clone(), records, continuation, observed_at: Some(p::observed()), refused_rows: vec![] })) })
        }
        C::GetHistoricalLongShortRatios(r) => {
            if r.kind != v1::HistoricalRatioKind::Accounts as i32 { return Err(unavailable("Gate's ordinary contract statistic is a position-holder account ratio")); }
            let q = query!(r);
            let (_, rows, continuation) = statistics(acquisition, base_url, r.scope.as_ref().expect("typed scope"), &q, &r.interval).await?;
            let records = ratios(&rows, "lsr_account", r.kind, "users holding positions", &r.interval)?;
            PublicHistoryReply::GetHistoricalLongShortRatios(v1::HistoricalLongShortRatioResult { outcome: Some(v1::historical_long_short_ratio_result::Outcome::Page(v1::HistoricalLongShortRatioPage { scope: r.scope.clone(), records, continuation, observed_at: Some(p::observed()), refused_rows: vec![] })) })
        }
        C::GetHistoricalTopTraderRatios(r) => {
            let (field, population) = match v1::HistoricalRatioKind::try_from(r.kind) { Ok(v1::HistoricalRatioKind::Accounts) => ("top_lsr_account", "top trader accounts"), Ok(v1::HistoricalRatioKind::Positions) => ("top_lsr_size", "top trader position sizes"), _ => return Err(unavailable("Gate has no top margin-loan ratio history")) };
            let q = query!(r);
            let (_, rows, continuation) = statistics(acquisition, base_url, r.scope.as_ref().expect("typed scope"), &q, &r.interval).await?;
            let records = ratios(&rows, field, r.kind, population, &r.interval)?;
            PublicHistoryReply::GetHistoricalTopTraderRatios(v1::HistoricalTopTraderRatioResult { outcome: Some(v1::historical_top_trader_ratio_result::Outcome::Page(v1::HistoricalTopTraderRatioPage { scope: r.scope.clone(), records, continuation, observed_at: Some(p::observed()), refused_rows: vec![] })) })
        }
        C::GetHistoricalTakerVolumes(r) => {
            let q = query!(r);
            let (_, rows, continuation) = statistics(acquisition, base_url, r.scope.as_ref().expect("typed scope"), &q, &r.interval).await?;
            let records = rows.iter().map(|row| Ok(v1::HistoricalTakerVolume { identity: Some(stat_identity(row)?), interval: r.interval.clone(), volumes: Some(v1::historical_taker_volume::Volumes::LongShort(v1::TakerLongShortVolumes { long_volume: Some(quantity(p::decimal(row, "long_taker_size")?, v1::HistoricalValueUnit::Contracts, None)), short_volume: Some(quantity(p::decimal(row, "short_taker_size")?, v1::HistoricalValueUnit::Contracts, None)) })) })).collect::<Result<Vec<_>, Error>>().map_err(|e| unavailable(&e.to_string()))?;
            PublicHistoryReply::GetHistoricalTakerVolumes(v1::HistoricalTakerVolumeResult { outcome: Some(v1::historical_taker_volume_result::Outcome::Page(v1::HistoricalTakerVolumePage { scope: r.scope.clone(), records, continuation, observed_at: Some(p::observed()), refused_rows: vec![] })) })
        }
        C::GetHistoricalLiquidations(r) => {
            let native = p::resolved_instrument(r.instrument.as_ref().expect("typed instrument"), crate::venue::catalog_not_discovered_problem(), |e| unavailable(&e))?;
            if native.market != v1::MarketType::Futures || native.delivery { return Err(unavailable("Gate liquidation-order history is perpetual-only")); }
            let q = query!(r);
            if q.end_ns() - q.start_ns() > 3_600_000_000_000 { return Err(history_problem(v1::HistoricalPageProblemId::AcquisitionBoundExceeded, "Gate liquidation history accepts at most one hour per request")); }
            let (rows, next) = read(acquisition, base_url, &native, "liq_orders", &q, None).await?;
            // This route has no ID cursor. A full reply cannot prove the remaining orders at its boundary.
            if next.is_some() { return Err(history_problem(v1::HistoricalPageProblemId::NoCursorProgress, "Gate liquidation orders reached the requested limit without an identity cursor")); }
            let mut records = Vec::new();
            for row in &rows {
                let time = p::time(row, "time", 9).map_err(|e| unavailable(&e.to_string()))?;
                if !q.contains(&time) { continue; }
                let signed = p::decimal(row, "order_size").map_err(|e| unavailable(&e.to_string()))?;
                let side = if signed.unscaled[0] & 0x80 != 0 { v1::OrderSide::Sell } else { v1::OrderSide::Buy };
                if records.iter().any(|r: &v1::HistoricalLiquidationOrder| r.identity.as_ref().and_then(|i| i.source_time.as_ref()) == Some(&time)) { return Err(unavailable("Gate liquidation orders share a timestamp and supply no distinct native IDs")); }
                records.push(v1::HistoricalLiquidationOrder { identity: Some(v1::HistoricalRecordIdentity { native_id: String::new(), source_time: Some(time), native_sequence: None }), kind: v1::HistoricalLiquidationKind::Order as i32, side: side as i32, price: Some(p::decimal(row, "order_price").map_err(|e| unavailable(&e.to_string()))?), order_quantity: Some(quantity(p::absolute(signed).map_err(|e| unavailable(&e.to_string()))?, v1::HistoricalValueUnit::Contracts, None)), executed_quantity: None, native_status: None });
            }
            records.sort_by_key(|r| p::nanos(r.identity.as_ref().expect("identity").source_time.as_ref().expect("time")));
            PublicHistoryReply::GetHistoricalLiquidations(v1::HistoricalLiquidationResult { outcome: Some(v1::historical_liquidation_result::Outcome::Page(v1::HistoricalLiquidationPage { instrument: r.instrument.clone(), records, continuation: None, observed_at: Some(p::observed()), refused_rows: vec![] })) })
        }
        _ => return Err(unavailable("Gate has no admitted history source for this fact; mark prices are candles, and depth/BBO/ticker histories are not offered")),
    };
    Ok(result)
}

async fn read(
    acquisition: &mut HistoryAcquisition<'_>,
    base_url: &url::Url,
    native: &super::GateInstrument,
    suffix: &str,
    q: &Query<'_>,
    interval: Option<&str>,
) -> Result<(Vec<RawObject>, Option<v1::HistoricalPageContinuation>), v1::Problem> {
    let offset = q.offset().map_err(|e| unavailable(&e.to_string()))?;
    if native.market == v1::MarketType::Spot && offset > 100_000 {
        return Err(history_problem(
            v1::HistoricalPageProblemId::OutsideVenueRetention,
            "Gate spot trade pagination exceeds its published 100000-row offset",
        ));
    }
    let mut url = base_url.clone();
    url.set_path(&p::path(native, suffix));
    let mut params = vec![
        (
            if native.market == v1::MarketType::Spot {
                "currency_pair"
            } else {
                "contract"
            },
            native.native_symbol.clone(),
        ),
        ("from", q.start_ns().div_euclid(1_000_000_000).to_string()),
        ("limit", q.size.to_string()),
    ];
    let end_ns = if let Some(interval) = interval {
        params.push(("interval", interval.to_owned()));
        let metadata = crate::kline_interval::canonical_chart_kline_interval(interval)
            .ok_or_else(|| unavailable("Gate statistic interval is unsupported"))?;
        let crate::kline_interval::KlineIntervalBoundary::Fixed { duration_ms } = metadata.boundary
        else {
            return Err(unavailable("Gate statistics have fixed sampling intervals"));
        };
        let duration_ns = i128::from(duration_ms) * 1_000_000;
        let first = ((q.start_ns() + duration_ns - 1).div_euclid(duration_ns)) * duration_ns;
        q.end_ns().min(first + duration_ns * i128::from(q.size))
    } else {
        q.end_ns()
    };
    params.push(("to", (end_ns - 1).div_euclid(1_000_000_000).to_string()));
    if interval.is_none() && suffix == "trades" {
        params.push((
            if native.market == v1::MarketType::Spot {
                "page"
            } else {
                "offset"
            },
            if native.market == v1::MarketType::Spot {
                (offset / u64::from(q.size) + 1).to_string()
            } else {
                offset.to_string()
            },
        ));
    }
    crate::venue::historical::set_query(&mut url, &params);
    let request = reqwest::Request::new(reqwest::Method::GET, url);
    let body = read_body(acquisition, request).await?;
    let rows: Vec<RawObject> = p::decode(&body).map_err(|e| unavailable(&e.to_string()))?;
    // Gate's contract_stats endpoint (https://www.gate.com/docs/developers/apiv4/en/futures/)
    // ignores `from` and returns up to `limit` rows through `to`, or one extra
    // when `to` is a sample time. EXI sends `to` one second before the segment
    // ends; statistics() keeps rows in the caller's half-open window.
    let extra_row = usize::from(suffix == "contract_stats");
    if rows.len() > q.size as usize + extra_row {
        return Err(acquisition.bound_problem());
    }
    let next = if interval.is_some() {
        if end_ns < q.end_ns() {
            Some(v1::HistoricalPageContinuation {
                start_time: Some(crate::venue::historical::source_timestamp_ms(
                    i64::try_from(end_ns / 1_000_000)
                        .map_err(|_| unavailable("statistic time is outside venue time range"))?,
                )),
                end_time_exclusive: Some(q.end.clone()),
                query_fingerprint_sha256: q.fingerprint.clone(),
                native_cursor: vec![],
                boundary_rows: vec![],
            })
        } else {
            None
        }
    } else {
        (rows.len() == q.size as usize).then(|| q.next(offset + rows.len() as u64))
    };
    Ok((rows, next))
}

async fn read_body(
    acquisition: &mut HistoryAcquisition<'_>,
    request: reqwest::Request,
) -> Result<Vec<u8>, v1::Problem> {
    let (status, body) = acquisition.read_response(request, 1).await?;
    if status.is_success() {
        return Ok(body);
    }
    let row: RawObject =
        p::decode(&body).map_err(|e| crate::venue::language::dependency_problem(&e.to_string()))?;
    let message = p::text(&row, "message")
        .map_err(|e| crate::venue::language::dependency_problem(&e.to_string()))?;
    if message.starts_with("from time exceeds ")
        || message.starts_with("for public trades older than ")
    {
        return Err(history_problem(
            v1::HistoricalPageProblemId::OutsideVenueRetention,
            &message,
        ));
    }
    Err(crate::venue::language::dependency_problem(&format!(
        "Gate HTTP {}: {message}",
        status.as_u16()
    )))
}

async fn statistics(
    acquisition: &mut HistoryAcquisition<'_>,
    base_url: &url::Url,
    scope: &v1::HistoricalStatisticsScope,
    q: &Query<'_>,
    interval: &str,
) -> Result<
    (
        std::sync::Arc<super::GateInstrument>,
        Vec<RawObject>,
        Option<v1::HistoricalPageContinuation>,
    ),
    v1::Problem,
> {
    let Some(v1::historical_statistics_scope::Scope::Instrument(instrument)) = scope.scope.as_ref()
    else {
        return Err(unavailable(
            "Gate contract statistics require an exact instrument",
        ));
    };
    let native = p::resolved_instrument(
        instrument,
        crate::venue::catalog_not_discovered_problem(),
        |e| unavailable(&e),
    )?;
    if native.market != v1::MarketType::Futures || native.delivery {
        return Err(unavailable("Gate contract statistics are perpetual-only"));
    }
    let (mut rows, next) = read(
        acquisition,
        base_url,
        &native,
        "contract_stats",
        q,
        Some(interval),
    )
    .await?;
    for row in &rows {
        p::time(row, "time", 9).map_err(|e| unavailable(&e.to_string()))?;
    }
    rows.sort_by_key(|r| {
        p::nanos(&p::time(r, "time", 9).expect("statistic time decoded at ingress"))
    });
    rows.retain(|r| q.contains(&p::time(r, "time", 9).expect("statistic time decoded at ingress")));
    Ok((native, rows, next))
}

fn quantity(
    value: v1::ExactDecimal,
    unit: v1::HistoricalValueUnit,
    asset: Option<String>,
) -> v1::HistoricalQuantity {
    v1::HistoricalQuantity {
        value: Some(value),
        unit: unit as i32,
        asset,
    }
}
fn stat_identity(row: &RawObject) -> Result<v1::HistoricalRecordIdentity, Error> {
    Ok(v1::HistoricalRecordIdentity {
        native_id: String::new(),
        source_time: Some(p::time(row, "time", 9)?),
        native_sequence: None,
    })
}
fn ratios(
    rows: &[RawObject],
    field: &'static str,
    kind: i32,
    population: &str,
    interval: &str,
) -> Result<Vec<v1::HistoricalRatio>, v1::Problem> {
    rows.iter()
        .map(|row| {
            Ok(v1::HistoricalRatio {
                identity: Some(stat_identity(row)?),
                interval: interval.to_owned(),
                kind,
                ratio: Some(p::decimal(row, field)?),
                long_proportion: None,
                short_proportion: None,
                native_population: population.to_owned(),
                proportion_unit: None,
            })
        })
        .collect::<Result<_, Error>>()
        .map_err(|e| unavailable(&e.to_string()))
}

fn trade(row: &RawObject, native: &super::GateInstrument) -> Result<v1::HistoricalTrade, Error> {
    let spot = native.market == v1::MarketType::Spot;
    let symbol: String = p::read(row, if spot { "currency_pair" } else { "contract" })?;
    if symbol != native.native_symbol {
        return Err(Error::Field("trade instrument"));
    }
    let signed = p::decimal(row, if spot { "amount" } else { "size" })?;
    let side = if spot {
        p::side(&p::text(row, "side")?)?
    } else if signed.unscaled[0] & 0x80 != 0 {
        v1::OrderSide::Sell as i32
    } else {
        v1::OrderSide::Buy as i32
    };
    Ok(v1::HistoricalTrade {
        identity: Some(v1::HistoricalRecordIdentity {
            native_id: p::text(row, "id")?,
            source_time: Some(p::time(
                row,
                if spot {
                    "create_time_ms"
                } else {
                    "create_time"
                },
                if spot { 6 } else { 9 },
            )?),
            native_sequence: p::optional(row, "sequence_id")?,
        }),
        kind: v1::HistoricalTradeKind::Individual as i32,
        price: Some(p::decimal(row, "price")?),
        quantity: Some(quantity(
            p::absolute(signed)?,
            if spot {
                v1::HistoricalValueUnit::BaseAsset
            } else {
                v1::HistoricalValueUnit::Contracts
            },
            spot.then(|| native.base_asset.clone()),
        )),
        taker_side: Some(side),
        first_trade_id: None,
        last_trade_id: None,
        quote_quantity: None,
        receive_time: Some({
            let mut time = p::observed();
            time.kind = v1::TimestampKind::Receive as i32;
            time
        }),
    })
}

fn price_candle(
    row: &RawObject,
    interval: crate::venue::historical::HistoricalInterval,
) -> Result<v1::HistoricalPriceCandle, Error> {
    let open = p::time(row, "t", 9)?;
    let open_ms =
        i64::try_from(p::nanos(&open) / 1_000_000).map_err(|_| Error::Field("candle time"))?;
    let end_ms = interval
        .advance_open_ms(open_ms, 1)
        .map_err(|_| Error::Field("candle interval"))?
        - 1;
    Ok(v1::HistoricalPriceCandle {
        open_time: Some(open),
        close_time: Some(v1::Timestamp {
            epoch_value: end_ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Derived as i32,
        }),
        open: Some(p::decimal(row, "o")?),
        high: Some(p::decimal(row, "h")?),
        low: Some(p::decimal(row, "l")?),
        close: Some(p::decimal(row, "c")?),
    })
}

fn interval(value: &str) -> Result<crate::venue::historical::HistoricalInterval, v1::Problem> {
    let metadata = crate::kline_interval::canonical_chart_kline_interval(value)
        .ok_or_else(|| unavailable("Gate candle interval is unsupported"))?;
    let wire = exi_contract::historical_kline_interval_token(
        v1::ExiVenue::Gateio,
        v1::MarketType::Futures,
        value,
    )
    .ok_or_else(|| unavailable("Gate candle interval is unsupported"))?;
    Ok(crate::venue::historical::HistoricalInterval {
        canonical: metadata.token,
        boundary: metadata.boundary,
        calendar_week_anchor: None,
        wire,
    })
}
