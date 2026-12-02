//! Binance public history. Native origins, quantities and retention stay here.
use crate::clock::{producer_timestamp_now, receive_timestamp_now};

use crate::venue::dispatch::row_refusal;

use crate::venue::historical::{contract_timestamp_ceil_ms, source_timestamp_ms};

use crate::venue::history_acquisition::{
    history_problem, HistoryAcquisition, PublicHistoryCall as Call, PublicHistoryReply as Reply,
};

use crate::venue::language::dependency_problem;

use crate::venue::parse_venue_decimal;

use exi_contract::{v1, ValidateContract};

use serde_json::value::RawValue;

use std::collections::BTreeMap;

use url::Url;

type Row = BTreeMap<String, Box<RawValue>>;

type DecodedCandles<T> = (Vec<T>, Vec<v1::RowRefusal>, Vec<i64>);

struct NativeRow<T> {
    raw: Box<RawValue>,
    value: T,
}
impl<T> std::ops::Deref for NativeRow<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}
fn native_rows<T: serde::de::DeserializeOwned>(
    body: &[u8],
    limit: u32,
) -> Result<Vec<NativeRow<T>>, v1::Problem> {
    let rows: Vec<Box<RawValue>> =
        serde_json::from_slice(body).map_err(|_| malformed("invalid Binance history list"))?;

    if rows.len() > limit as usize {
        return Err(history_problem(
            v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
            "Binance history exceeds the requested native row count",
        ));
    }
    rows.into_iter()
        .map(|raw| {
            let value = serde_json::from_str(raw.get())
                .map_err(|_| malformed("invalid native history row"))?;

            Ok(NativeRow { raw, value })
        })
        .collect()
}

const DAY_MS: i64 = 86_400_000;

pub(super) fn coin_origin(base: &Url) -> Url {
    let mut url = base.clone();

    if url.host_str() == Some("fapi.binance.com") {
        url.set_host(Some("dapi.binance.com"))
            .expect("native COIN-M host");
    }
    url
}
pub(super) fn coin_symbol(symbol: &str) -> bool {
    symbol.split_once("USD_").is_some()
}
fn unavailable(detail: &str) -> v1::Problem {
    history_problem(
        v1::HistoricalPageProblemId::SourceMappingUnavailable,
        detail,
    )
}
fn retention(detail: &str) -> v1::Problem {
    history_problem(v1::HistoricalPageProblemId::OutsideVenueRetention, detail)
}
fn malformed(detail: &str) -> v1::Problem {
    dependency_problem(detail)
}
fn now(acq: &HistoryAcquisition<'_>) -> Result<i64, v1::Problem> {
    acq.now_ms().map_err(|e| malformed(&e.to_string()))
}
pub(super) fn months_before(now_ms: i64, months: i32) -> Result<i64, v1::Problem> {
    let instant = time::OffsetDateTime::from_unix_timestamp(now_ms / 1000)
        .map_err(|_| malformed("history clock exceeds the calendar range"))?;
    let total = instant
        .year()
        .checked_mul(12)
        .and_then(|n| n.checked_add(instant.month() as i32 - 1))
        .and_then(|n| n.checked_sub(months))
        .ok_or_else(|| malformed("calendar retention overflow"))?;
    let month = time::Month::try_from(
        u8::try_from(total.rem_euclid(12) + 1).map_err(|_| malformed("invalid retention month"))?,
    )
    .map_err(|_| malformed("invalid retention month"))?;
    let mut day = instant.day();
    let date = loop {
        match time::Date::from_calendar_date(total.div_euclid(12), month, day) {
            Ok(date) => break date,
            Err(_) if day > 1 => day -= 1,
            Err(_) => return Err(malformed("invalid retention date")),
        }
    };
    instant
        .replace_date(date)
        .unix_timestamp()
        .checked_mul(1000)
        .and_then(|n| n.checked_add(now_ms.rem_euclid(1000)))
        .ok_or_else(|| malformed("calendar retention timestamp overflow"))
}
fn ms(t: Option<&v1::Timestamp>) -> Result<i64, v1::Problem> {
    contract_timestamp_ceil_ms(t.ok_or_else(|| malformed("missing history time"))?)
        .map_err(|e| malformed(&e.to_string()))
}
fn raw<'a>(r: &'a Row, k: &str) -> Result<&'a RawValue, v1::Problem> {
    r.get(k)
        .map(Box::as_ref)
        .ok_or_else(|| malformed(&format!("history row omits {k}")))
}
fn text(r: &Row, k: &str) -> Result<String, v1::Problem> {
    serde_json::from_str(raw(r, k)?.get()).map_err(|_| malformed(&format!("invalid {k}")))
}
fn int(r: &Row, k: &str) -> Result<i64, v1::Problem> {
    serde_json::from_str(raw(r, k)?.get()).map_err(|_| malformed(&format!("invalid {k}")))
}
fn decimal(r: &Row, k: &str) -> Result<v1::ExactDecimal, v1::Problem> {
    parse_venue_decimal(raw(r, k)?.get().as_bytes()).map_err(|e| malformed(&e.to_string()))
}
fn quantity(
    r: &Row,
    k: &str,
    unit: v1::HistoricalValueUnit,
    asset: Option<&str>,
) -> Result<v1::HistoricalQuantity, v1::Problem> {
    Ok(v1::HistoricalQuantity {
        value: Some(decimal(r, k)?),
        unit: unit as i32,
        asset: asset.map(str::to_owned),
    })
}
fn identity(id: String, time: i64) -> v1::HistoricalRecordIdentity {
    v1::HistoricalRecordIdentity {
        native_id: id,
        source_time: Some(source_timestamp_ms(time)),
        native_sequence: None,
    }
}
fn metadata<'a>(
    acq: &'a HistoryAcquisition<'_>,
    instrument: &v1::InstrumentIdentity,
) -> Result<&'a v1::InstrumentCatalogRecord, v1::Problem> {
    acq.catalog
        .as_ref()
        .and_then(|s| {
            s.instruments
                .iter()
                .find(|r| r.instrument.as_ref() == Some(instrument))
        })
        .ok_or_else(|| {
            acq.catalog_miss(unavailable(
                "the exact instrument is absent from the authoritative catalog",
            ))
        })
}
fn is_coin(record: &v1::InstrumentCatalogRecord) -> bool {
    record
        .provenance
        .as_ref()
        .is_some_and(|p| p.quantity_unit == v1::InstrumentQuantityUnit::Contract as i32)
}
fn origin(acq: &HistoryAcquisition<'_>, market: i32, coin: bool) -> Url {
    let base = acq.base_url(if market == v1::MarketType::Spot as i32 {
        v1::MarketType::Spot
    } else {
        v1::MarketType::Futures
    });

    if coin {
        coin_origin(base)
    } else {
        base.clone()
    }
}
fn prefix(market: i32, coin: bool) -> &'static str {
    if market == v1::MarketType::Spot as i32 {
        "/api/v3"
    } else if coin {
        "/dapi/v1"
    } else {
        "/fapi/v1"
    }
}
pub(super) fn key_required(call: &Call) -> bool {
    match call {
        Call::GetHistoricalTrades(r) => {
            r.instrument
                .as_ref()
                .is_some_and(|i| i.market_type == v1::MarketType::Futures as i32)
                && r.kind == v1::HistoricalTradeKind::Individual as i32
                && (r.native_start_id.is_some()
                    || r.continuation
                        .as_ref()
                        .is_some_and(|c| !c.native_cursor.is_empty()))
        }
        Call::GetHistoricalTopTraderRatios(r) => r.scope.as_ref().is_some_and(|s| {
            matches!(
                s.scope,
                Some(v1::historical_statistics_scope::Scope::Instrument(_))
            )
        }),
        _ => false,
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct NativeCursor {
    id: Option<String>,
    credential_uid: Option<String>,
}

struct Window {
    start: i64,
    end: i64,
    original_end: i64,
    limit: u32,
    fingerprint: Vec<u8>,
    previous: Option<v1::HistoricalPageContinuation>,
    credential_uid: Option<String>,
}
impl Window {
    fn new(
        start: Option<&v1::Timestamp>,
        end: Option<&v1::Timestamp>,
        limit: u32,
        fingerprint: Vec<u8>,
        previous: Option<&v1::HistoricalPageContinuation>,
        credential_uid: Option<&str>,
    ) -> Result<Self, v1::Problem> {
        let original_end = ms(end)?;

        let (start, end) = if let Some(p) = previous {
            (
                ms(p.start_time.as_ref())?,
                ms(p.end_time_exclusive.as_ref())?,
            )
        } else {
            (ms(start)?, original_end)
        };

        if let Some(cursor) = previous.filter(|p| !p.native_cursor.is_empty()) {
            let cursor: NativeCursor = serde_json::from_slice(&cursor.native_cursor)
                .map_err(|_| malformed("invalid native history cursor"))?;
            if cursor.credential_uid.as_deref() != credential_uid {
                return Err(unavailable(
                    "the history cursor selects another currently served credential account",
                ));
            }
        }
        Ok(Self {
            start,
            end,
            original_end,
            limit,
            fingerprint,
            previous: previous.cloned(),
            credential_uid: credential_uid.map(str::to_owned),
        })
    }
    fn parameters(&self, name: &str, symbol: &str) -> Vec<(String, String)> {
        vec![
            (name.into(), symbol.into()),
            ("startTime".into(), self.start.to_string()),
            ("endTime".into(), (self.end - 1).to_string()),
            ("limit".into(), self.limit.to_string()),
        ]
    }
    fn cursor(&self) -> Result<Option<String>, v1::Problem> {
        let Some(previous) = self
            .previous
            .as_ref()
            .filter(|p| !p.native_cursor.is_empty())
        else {
            return Ok(None);
        };
        let cursor: NativeCursor = serde_json::from_slice(&previous.native_cursor)
            .map_err(|_| malformed("invalid native history cursor"))?;
        Ok(cursor.id)
    }
    fn next(
        &self,
        start: i64,
        cursor: Option<String>,
        boundary: Vec<v1::HistoricalRecordIdentity>,
    ) -> Result<Option<v1::HistoricalPageContinuation>, v1::Problem> {
        if start >= self.original_end {
            return Ok(None);
        }
        if start <= self.start && cursor.is_none() {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "the native history window and identity do not advance",
            ));
        }
        let native_cursor = if cursor.is_some() || self.credential_uid.is_some() {
            serde_json::to_vec(&NativeCursor {
                id: cursor,
                credential_uid: self.credential_uid.clone(),
            })
            .map_err(|_| malformed("cannot encode native history cursor"))?
        } else {
            Vec::new()
        };
        let next = v1::HistoricalPageContinuation {
            start_time: Some(source_timestamp_ms(start)),
            end_time_exclusive: Some(source_timestamp_ms(self.original_end)),
            query_fingerprint_sha256: self.fingerprint.clone(),
            native_cursor,
            boundary_rows: boundary,
        };

        if !next
            .advances(
                self.previous.as_ref(),
                Some(&source_timestamp_ms(self.start)),
                Some(&source_timestamp_ms(self.original_end)),
            )
            .map_err(|e| malformed(&e.to_string()))?
        {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "Binance history cannot prove cursor progress",
            ));
        }
        Ok(Some(next))
    }
    fn bucket_next(
        &self,
        times: &[i64],
        count: usize,
    ) -> Result<Option<v1::HistoricalPageContinuation>, v1::Problem> {
        if count < self.limit as usize {
            if self.end < self.original_end {
                return self.next(self.end, None, Vec::new());
            }
            return Ok(None);
        }
        let last = *times
            .last()
            .ok_or_else(|| malformed("full history page has no native timestamp"))?;

        if times.windows(2).any(|p| p[0] >= p[1]) {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "Binance bucket times are not strictly increasing",
            ));
        }
        self.next(
            last.checked_add(1)
                .ok_or_else(|| malformed("history timestamp overflow"))?,
            None,
            Vec::new(),
        )
    }
}
async fn acquire(
    acq: &mut HistoryAcquisition<'_>,
    mut url: Url,
    path: &str,
    parameters: &[(String, String)],
    weight: u32,
    key: bool,
) -> Result<Vec<u8>, v1::Problem> {
    url.set_path(path);

    url.set_query(None);

    url.query_pairs_mut().extend_pairs(parameters);

    let mut request = acq.get(url);

    if key {
        let (_, api_key) = acq.credential.as_ref().ok_or_else(|| {
            unavailable("this public history route requires a served credential account")
        })?;

        request = request.header("X-MBX-APIKEY", api_key.expose_secret());
    }
    let request = request
        .build()
        .map_err(|_| malformed("cannot build native history request"))?;

    acq.read(request, weight).await
}
fn rows(body: &[u8], limit: u32) -> Result<Vec<NativeRow<Row>>, v1::Problem> {
    native_rows(body, limit)
}
fn candles(body: &[u8], limit: u32) -> Result<Vec<NativeRow<Vec<Box<RawValue>>>>, v1::Problem> {
    native_rows(body, limit)
}
fn candle_time(row: &[Box<RawValue>], col: usize) -> Result<i64, v1::Problem> {
    serde_json::from_str(
        row.get(col)
            .ok_or_else(|| malformed("short Binance candle"))?
            .get(),
    )
    .map_err(|_| malformed("invalid Binance candle time"))
}
fn candle_decimal(row: &[Box<RawValue>], col: usize) -> Result<v1::ExactDecimal, v1::Problem> {
    parse_venue_decimal(
        row.get(col)
            .ok_or_else(|| malformed("short Binance candle"))?
            .get()
            .as_bytes(),
    )
    .map_err(|e| malformed(&e.to_string()))
}
fn price_candle(row: &[Box<RawValue>]) -> Result<v1::HistoricalPriceCandle, v1::Problem> {
    let candle = v1::HistoricalPriceCandle {
        open_time: Some(source_timestamp_ms(candle_time(row, 0)?)),
        close_time: Some(source_timestamp_ms(candle_time(row, 6)?)),
        open: Some(candle_decimal(row, 1)?),
        high: Some(candle_decimal(row, 2)?),
        low: Some(candle_decimal(row, 3)?),
        close: Some(candle_decimal(row, 4)?),
    };

    candle
        .validate_contract()
        .map_err(|e| malformed(&e.to_string()))?;

    Ok(candle)
}
fn candle_weight(limit: u32) -> u32 {
    match limit {
        0..=99 => 1,
        100..=499 => 2,
        500..=1000 => 5,
        _ => 10,
    }
}
fn interval(interval: &str, statistic: bool) -> Result<(), v1::Problem> {
    let allowed = if statistic {
        &["5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d"][..]
    } else {
        &[
            "1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", "3d", "1w",
            "1M",
        ][..]
    };

    if allowed.contains(&interval) {
        Ok(())
    } else {
        Err(unavailable(
            "Binance does not offer the requested native interval",
        ))
    }
}
fn period(period: i32) -> Result<&'static str, v1::Problem> {
    match v1::ContractPeriod::try_from(period) {
        Ok(v1::ContractPeriod::Perpetual) => Ok("PERPETUAL"),
        Ok(v1::ContractPeriod::CurrentQuarter) => Ok("CURRENT_QUARTER"),
        Ok(v1::ContractPeriod::NextQuarter) => Ok("NEXT_QUARTER"),
        Ok(v1::ContractPeriod::All) => Ok("ALL"),
        _ => Err(unavailable("unsupported native contract period")),
    }
}
fn group_metadata<'a>(
    acq: &'a HistoryAcquisition<'_>,
    group: &v1::ContractGroupIdentity,
) -> Result<&'a v1::InstrumentCatalogRecord, v1::Problem> {
    acq.catalog.as_ref().and_then(|s| s.instruments.iter().find(|r| r.provenance.as_ref().is_some_and(|p| p.alternate_symbol.as_deref() == Some(&group.native_pair) && p.settlement_asset.as_deref() == Some(&group.settlement_asset) && (group.contract_period == v1::ContractPeriod::All as i32 || period(group.contract_period).ok() == p.instrument_type.as_deref())))).ok_or_else(|| acq.catalog_miss(unavailable("the exact native pair, contract period and settlement asset are absent from the catalog")))
}
fn statistics_scope(
    acq: &HistoryAcquisition<'_>,
    scope: &v1::HistoricalStatisticsScope,
    grouped: bool,
) -> Result<(v1::InstrumentCatalogRecord, Vec<(String, String)>), v1::Problem> {
    match scope.scope.as_ref() {
        Some(v1::historical_statistics_scope::Scope::Instrument(i))
            if i.market_type == v1::MarketType::Futures as i32 =>
        {
            let record = metadata(acq, i)?.clone();

            if is_coin(&record) {
                return Err(unavailable(
                    "COIN-M statistics require their native contract-group scope",
                ));
            }
            Ok((record, vec![("symbol".into(), i.venue_symbol.clone())]))
        }
        Some(v1::historical_statistics_scope::Scope::ContractGroup(g)) => {
            let record = group_metadata(acq, g)?.clone();

            if !is_coin(&record) {
                return Err(unavailable("USD-M statistics require an instrument scope"));
            }
            if !grouped && g.contract_period != v1::ContractPeriod::All as i32 {
                return Err(unavailable(
                    "COIN-M ratios are pair-wide and require contract period ALL",
                ));
            }
            let mut parameters = vec![("pair".into(), g.native_pair.clone())];

            if grouped {
                parameters.push(("contractType".into(), period(g.contract_period)?.into()));
            }
            Ok((record, parameters))
        }
        _ => Err(unavailable(
            "Binance statistics have no currency-wide or spot source",
        )),
    }
}

macro_rules! window {
    ($r:ident, $acq:ident) => {
        Window::new(
            $r.start_time.as_ref(),
            $r.end_time_exclusive.as_ref(),
            $r.page_size,
            $r.query_fingerprint(),
            $r.continuation.as_ref(),
            $acq.credential
                .as_ref()
                .map(|(account, _)| account.account_uid.as_str()),
        )?
    };
}
macro_rules! page {
    ($variant:ident,$result:ident,$outcome:ident,$page:ident,$field:ident,$scope:expr,$records:expr,$next:expr,$refused:expr) => {
        Reply::$variant(v1::$result {
            outcome: Some(v1::$outcome::Outcome::Page(v1::$page {
                $field: $scope,
                records: $records,
                continuation: $next,
                observed_at: Some(producer_timestamp_now().map_err(|e| malformed(&e.to_string()))?),
                refused_rows: $refused,
            })),
        })
    };
}

pub(super) async fn read(
    call: &Call,
    acq: &mut HistoryAcquisition<'_>,
) -> Result<Reply, v1::Problem> {
    match call {
        Call::GetHistoricalTrades(r) => {
            let instrument = r.instrument.as_ref().expect("validated trade instrument");

            let record = metadata(acq,instrument)?.clone();
let coin = is_coin(&record);
let spot = instrument.market_type == v1::MarketType::Spot as i32;

            let mut w = window!(r, acq);

            let start_id = w.cursor()?.or_else(|| r.native_start_id.clone());

            let (suffix,weight,key,recent) = match v1::HistoricalTradeKind::try_from(r.kind) {
                Ok(v1::HistoricalTradeKind::Individual) if start_id.is_some() => ("historicalTrades",if spot {25} else {200},!spot,false),
                Ok(v1::HistoricalTradeKind::Individual) => ("trades",if spot {25} else {5},false,true),
                Ok(v1::HistoricalTradeKind::Block) if spot && start_id.is_some() => ("historicalBlockTrades",25,false,false),
                Ok(v1::HistoricalTradeKind::Aggregate) => ("aggTrades",if spot {4} else {20},false,false),
                _ => return Err(unavailable("Binance block history is spot-only and requires native_start_id")),
            };

            if !spot && !recent && w.start < if r.kind == v1::HistoricalTradeKind::Aggregate as i32 { now(acq)? - 2*DAY_MS } else { months_before(now(acq)?, 1)? } { return Err(retention("requested derivative trades precede Binance's retained window"));
 }
            if suffix == "historicalTrades" && !spot { w.limit = w.limit.min(500);
 }
            let aggregate = r.kind == v1::HistoricalTradeKind::Aggregate as i32;

            let mut params = vec![("symbol".into(),instrument.venue_symbol.clone()),("limit".into(),w.limit.to_string())];

            if let Some(id) = &start_id { id.parse::<u64>().map_err(|_| unavailable("Binance native trade cursor must be an unsigned integer"))?;
params.push(("fromId".into(),id.clone()));
 }
            else if aggregate { if !spot {w.end = w.end.min(w.start.saturating_add(3_599_999));
} params.push(("startTime".into(),w.start.to_string()));
params.push(("endTime".into(),(w.end-1).to_string()));
 }
            let body = acquire(acq,origin(acq,instrument.market_type,coin),&format!("{}/{}",prefix(instrument.market_type,coin),suffix),&params,weight,key).await?;

            let rows = rows(&body,w.limit)?;

            let time_key = if aggregate { "T" } else { "time" };
let id_key = if aggregate {"a"} else {"id"};

            let times = rows.iter().map(|row| int(row,time_key)).collect::<Result<Vec<_>,_>>()?;

            if recent && (times.is_empty() || times.first().is_some_and(|t| w.start < *t)) { return Err(retention("requested trade window predates the returned recent list; use a native start ID for older lookup"));
 }
            if times.windows(2).any(|p| p[0]>p[1]) { return Err(malformed("trade history is not chronological"));
 }
            let receive = receive_timestamp_now().map_err(|e| malformed(&e.to_string()))?;

            let mut records = Vec::new();
let mut refused = Vec::new();

            for (row,time) in rows.iter().zip(&times) {
                if ! (w.start..w.original_end).contains(time) { continue;
 }
                let parsed = (|| {
                    let id = int(row,id_key)?.to_string();
let identity = identity(id,*time);

                    let maker: bool = serde_json::from_str(raw(row,if aggregate {"m"} else {"isBuyerMaker"})?.get()).map_err(|_| malformed("invalid maker side"))?;

                    let trade = v1::HistoricalTrade { identity: Some(identity),kind:r.kind,price:Some(decimal(row,if aggregate {"p"} else {"price"})?),quantity:Some(quantity(row,if aggregate {"q"} else {"qty"},if coin {v1::HistoricalValueUnit::Contracts} else {v1::HistoricalValueUnit::BaseAsset},(!coin).then_some(record.base_asset.as_str()))?),taker_side:Some(if maker {v1::OrderSide::Sell} else {v1::OrderSide::Buy} as i32),first_trade_id: if aggregate {Some(int(row,"f")?.to_string())} else {None},last_trade_id:if aggregate {Some(int(row,"l")?.to_string())} else {None},quote_quantity:if row.contains_key("quoteQty") {Some(quantity(row,"quoteQty",v1::HistoricalValueUnit::QuoteAsset,Some(&record.quote_asset))?)} else {None},receive_time:Some(receive.clone()) };

                    trade.validate_contract().map_err(|e| malformed(&e.to_string()))?;
Ok::<_,v1::Problem>(trade)
                })();

                match parsed {Ok(trade) => records.push(trade),Err(problem) => refused.push(row_refusal(row.raw.get().to_owned(),&problem.detail))}
            }
            let next = if recent || times.last().is_some_and(|t| *t >= w.original_end) { None }
            else if rows.len() == w.limit as usize {
                let last = rows.last().expect("full nonempty page");
let id = int(last,id_key)?.checked_add(1).ok_or_else(|| malformed("trade ID overflow"))?;

                let first_id = int(rows.first().expect("full page"),id_key)?;

                if first_id >= id || start_id.as_ref().is_some_and(|s| s.parse::<i64>().ok().is_some_and(|s| id<=s)) { return Err(history_problem(v1::HistoricalPageProblemId::NoCursorProgress,"trade IDs do not advance"));
 }
                w.next(w.start.max(*times.last().expect("full page")),Some(id.to_string()),Vec::new())?
            } else if w.end < w.original_end { w.next(w.end,None,Vec::new())? } else {None};

            Ok(page!(GetHistoricalTrades,HistoricalTradeResult,historical_trade_result,HistoricalTradePage,instrument,r.instrument.clone(),records,next,refused))
        }
        Call::GetHistoricalIndexPriceKlines(r) => {
            let index = r.index.as_ref().expect("validated index");
if index.market_type != v1::MarketType::Futures as i32 { return Err(unavailable("Binance has no spot index candles"));
 }
            let catalog = acq.catalog.as_ref().ok_or_else(crate::venue::catalog_not_discovered_problem)?;

            let record = catalog.instruments.iter().find(|record| record.quote_asset == index.quote_asset && record.provenance.as_ref().is_some_and(|p| p.alternate_symbol.as_deref() == Some(&index.native_index_symbol))).cloned().ok_or_else(|| unavailable("index pair and quote asset are absent from the catalog"))?;

            let coin = is_coin(&record);
let mut w = window!(r, acq);
interval(&r.interval,false)?;
if coin {w.end=w.end.min(w.start.saturating_add(200*DAY_MS));
}
            let mut params = w.parameters("pair",&index.native_index_symbol);
params.push(("interval".into(),r.interval.clone()));

            let body = acquire(acq,origin(acq,index.market_type,coin),&format!("{}/indexPriceKlines",prefix(index.market_type,coin)),&params,candle_weight(w.limit),false).await?;

            let rows = candles(&body,w.limit)?;
let (records,refused,times) = decode_candles(&rows,&w,now(acq)?,price_candle)?;
let next=w.bucket_next(&times,rows.len())?;

            Ok(page!(GetHistoricalIndexPriceKlines,HistoricalIndexPriceKlineResult,historical_index_price_kline_result,HistoricalIndexPriceKlinePage,index,r.index.clone(),records,next,refused))
        }
        Call::GetHistoricalContinuousKlines(r) => {
            let group = r.contract_group.as_ref().expect("validated contract group");
let record=group_metadata(acq,group)?.clone();
let coin=is_coin(&record);
let native_period=period(group.contract_period)?;
if native_period=="ALL" {return Err(unavailable("continuous candles require one contract period"));
}
            let mut w=window!(r, acq);
interval(&r.interval,false)?;
if coin {w.end=w.end.min(w.start.saturating_add(200*DAY_MS));
}
            let mut params=w.parameters("pair",&group.native_pair);
params.push(("contractType".into(),native_period.into()));
params.push(("interval".into(),r.interval.clone()));

            let body=acquire(acq,origin(acq,group.market_type,coin),&format!("{}/continuousKlines",prefix(group.market_type,coin)),&params,candle_weight(w.limit),false).await?;

            let rows=candles(&body,w.limit)?;
let (records,refused,times)=decode_candles(&rows,&w,now(acq)?,|row| {
                let record=v1::HistoricalContinuousKline {prices:Some(price_candle(row)?),volume:Some(v1::HistoricalQuantity {value:Some(candle_decimal(row,5)?),unit:if coin {v1::HistoricalValueUnit::Contracts} else {v1::HistoricalValueUnit::BaseAsset} as i32,asset:(!coin).then(|| record.base_asset.clone())}),quote_or_base_volume:Some(v1::HistoricalQuantity {value:Some(candle_decimal(row,7)?),unit:if coin {v1::HistoricalValueUnit::BaseAsset} else {v1::HistoricalValueUnit::QuoteAsset} as i32,asset:Some(if coin {record.base_asset.clone()} else {record.quote_asset.clone()})}),trade_count:Some(u64::try_from(candle_time(row,8)?).map_err(|_| malformed("invalid candle trade count"))?)};

                record.validate_contract().map_err(|e| malformed(&e.to_string()))?;
Ok(record)
            })?;
let next=w.bucket_next(&times,rows.len())?;

            Ok(page!(GetHistoricalContinuousKlines,HistoricalContinuousKlineResult,historical_continuous_kline_result,HistoricalContinuousKlinePage,contract_group,r.contract_group.clone(),records,next,refused))
        }
        Call::GetHistoricalRateKlines(r) => {
            let instrument=r.instrument.as_ref().expect("validated instrument");
let record=metadata(acq,instrument)?.clone();
if instrument.market_type!=v1::MarketType::Futures as i32 || is_coin(&record) {return Err(unavailable("the admitted premium-index candle source is USD-M only"));
}
            let w=window!(r, acq);
interval(&r.interval,false)?;

            let mut params=w.parameters("symbol",&instrument.venue_symbol);
params.push(("interval".into(),r.interval.clone()));

            let body=acquire(acq,origin(acq,instrument.market_type,false),"/fapi/v1/premiumIndexKlines",&params,candle_weight(w.limit),false).await?;

            let rows=candles(&body,w.limit)?;
let (records,refused,times)=decode_candles(&rows,&w,now(acq)?,|row| {let record=v1::HistoricalRateCandle {open_time:Some(source_timestamp_ms(candle_time(row,0)?)),close_time:Some(source_timestamp_ms(candle_time(row,6)?)),open:Some(candle_decimal(row,1)?),high:Some(candle_decimal(row,2)?),low:Some(candle_decimal(row,3)?),close:Some(candle_decimal(row,4)?),kind:r.kind};
record.validate_contract().map_err(|e| malformed(&e.to_string()))?;
Ok(record)})?;
let next=w.bucket_next(&times,rows.len())?;

            Ok(page!(GetHistoricalRateKlines,HistoricalRateKlineResult,historical_rate_kline_result,HistoricalRateKlinePage,instrument,r.instrument.clone(),records,next,refused))
        }
        Call::GetHistoricalOpenInterest(r) => {
            let scope=r.scope.as_ref().expect("validated scope");
let (record,params)=statistics_scope(acq,scope,true)?;
let coin=is_coin(&record);
let mut w=window!(r, acq);
let (rows,times)=statistics(acq,&record,params,&r.interval,"openInterestHist",&mut w,false).await?;

            let (records,refused)=decode_statistics(&rows,&times,&w,|row,time| {
                let mut values=vec![quantity(row,"sumOpenInterestValue",if coin {v1::HistoricalValueUnit::BaseAsset} else {v1::HistoricalValueUnit::QuoteAsset},Some(if coin {&record.base_asset} else {&record.quote_asset}))?];

                if row.contains_key("CMCCirculatingSupply") {values.push(quantity(row,"CMCCirculatingSupply",v1::HistoricalValueUnit::BaseAsset,Some(&record.base_asset))?);
}
                Ok(v1::HistoricalOpenInterest {identity:Some(identity(String::new(),time)),interval:r.interval.clone(),open_interest:Some(quantity(row,"sumOpenInterest",if coin {v1::HistoricalValueUnit::Contracts} else {v1::HistoricalValueUnit::BaseAsset},(!coin).then_some(record.base_asset.as_str()))?),additional_values:values})
            })?;
let next=w.bucket_next(&times,rows.len())?;

            Ok(page!(GetHistoricalOpenInterest,HistoricalOpenInterestResult,historical_open_interest_result,HistoricalOpenInterestPage,scope,r.scope.clone(),records,next,refused))
        }
        Call::GetHistoricalLongShortRatios(r) => {
            if r.kind!=v1::HistoricalRatioKind::Accounts as i32 {return Err(unavailable("Binance global ratios state accounts only"));
}
            let (records,refused,next)=ratios(acq,r.scope.as_ref().expect("scope"),&r.interval,r.kind,false,window!(r, acq)).await?;

            Ok(page!(GetHistoricalLongShortRatios,HistoricalLongShortRatioResult,historical_long_short_ratio_result,HistoricalLongShortRatioPage,scope,r.scope.clone(),records,next,refused))
        }
        Call::GetHistoricalTopTraderRatios(r) => {
            if ![v1::HistoricalRatioKind::Accounts as i32,v1::HistoricalRatioKind::Positions as i32].contains(&r.kind) {return Err(unavailable("Binance top ratios state accounts or positions only"));
}
            let (records,refused,next)=ratios(acq,r.scope.as_ref().expect("scope"),&r.interval,r.kind,true,window!(r, acq)).await?;

            Ok(page!(GetHistoricalTopTraderRatios,HistoricalTopTraderRatioResult,historical_top_trader_ratio_result,HistoricalTopTraderRatioPage,scope,r.scope.clone(),records,next,refused))
        }
        Call::GetHistoricalTakerVolumes(r) => {
            let (record,params)=statistics_scope(acq,r.scope.as_ref().expect("scope"),true)?;
let coin=is_coin(&record);
let mut w=window!(r, acq);
let (rows,times)=statistics(acq,&record,params,&r.interval,if coin {"takerBuySellVol"} else {"takerlongshortRatio"},&mut w,false).await?;

            let (records,refused)=decode_statistics(&rows,&times,&w,|row,time| {Ok(v1::HistoricalTakerVolume {identity:Some(identity(String::new(),time)),interval:r.interval.clone(),volumes:Some(v1::historical_taker_volume::Volumes::BuySell(v1::TakerBuySellVolumes {buy_volume:Some(quantity(row,if coin {"takerBuyVol"} else {"buyVol"},if coin {v1::HistoricalValueUnit::Contracts} else {v1::HistoricalValueUnit::BaseAsset},(!coin).then_some(record.base_asset.as_str()))?),sell_volume:Some(quantity(row,if coin {"takerSellVol"} else {"sellVol"},if coin {v1::HistoricalValueUnit::Contracts} else {v1::HistoricalValueUnit::BaseAsset},(!coin).then_some(record.base_asset.as_str()))?)}))})})?;
let next=w.bucket_next(&times,rows.len())?;

            Ok(page!(GetHistoricalTakerVolumes,HistoricalTakerVolumeResult,historical_taker_volume_result,HistoricalTakerVolumePage,scope,r.scope.clone(),records,next,refused))
        }
        _ => Err(unavailable("Binance publishes no admitted historical BBO, depth, liquidation execution, mark-price point or index-price point source; price candles remain candles")),
    }
}
fn decode_candles<T: ValidateContract>(
    rows: &[NativeRow<Vec<Box<RawValue>>>],
    w: &Window,
    now_ms: i64,
    decode: impl Fn(&[Box<RawValue>]) -> Result<T, v1::Problem>,
) -> Result<DecodedCandles<T>, v1::Problem> {
    let mut records = Vec::new();

    let mut refused = Vec::new();

    let mut times = Vec::new();

    for row in rows {
        let time = candle_time(row, 0)?;

        let close = candle_time(row, 6)?;

        if time < w.start || time >= w.end {
            return Err(malformed("candle lies outside the native requested window"));
        }
        times.push(time);

        if close >= w.original_end || close >= now_ms {
            continue;
        }
        match decode(row) {
            Ok(record) => records.push(record),
            Err(problem) => refused.push(row_refusal(row.raw.get().to_owned(), &problem.detail)),
        }
    }
    if times.windows(2).any(|p| p[0] >= p[1]) {
        return Err(history_problem(
            v1::HistoricalPageProblemId::NoCursorProgress,
            "candle times repeat or regress",
        ));
    }
    Ok((records, refused, times))
}
async fn statistics(
    acq: &mut HistoryAcquisition<'_>,
    record: &v1::InstrumentCatalogRecord,
    mut params: Vec<(String, String)>,
    interval_token: &str,
    suffix: &str,
    w: &mut Window,
    key: bool,
) -> Result<(Vec<NativeRow<Row>>, Vec<i64>), v1::Problem> {
    interval(interval_token, true)?;

    if w.start
        < if suffix == "openInterestHist" && !is_coin(record) {
            months_before(now(acq)?, 1)?
        } else {
            now(acq)? - 30 * DAY_MS
        }
    {
        return Err(retention(
            "Binance statistics retain only the latest month/30 days",
        ));
    }
    w.limit = w.limit.min(500);

    params.extend([
        ("period".into(), interval_token.into()),
        ("startTime".into(), w.start.to_string()),
        ("endTime".into(), (w.end - 1).to_string()),
        ("limit".into(), w.limit.to_string()),
    ]);

    let coin = is_coin(record);

    let body = acquire(
        acq,
        origin(acq, v1::MarketType::Futures as i32, coin),
        &format!("/futures/data/{suffix}"),
        &params,
        if coin { 1 } else { 0 },
        key,
    )
    .await?;

    let rows = rows(&body, w.limit)?;

    let expected_key = if coin { "pair" } else { "symbol" };

    let expected = params
        .iter()
        .find(|(k, _)| k == expected_key)
        .map(|(_, v)| v)
        .expect("native statistics scope");

    let mut times = Vec::new();

    for row in &rows {
        // USD-M taker volume rows name no symbol; the request alone scopes them.
        if row.contains_key(expected_key) && text(row, expected_key)? != *expected {
            return Err(malformed("statistics response names another scope"));
        }
        if let Some((_, contract)) = params.iter().find(|(k, _)| k == "contractType") {
            if text(row, "contractType")? != *contract {
                return Err(malformed(
                    "statistics response names another contract period",
                ));
            }
        }
        let time = int(row, "timestamp")?;

        times.push(time);
    }
    if times.windows(2).any(|p| p[0] >= p[1]) {
        return Err(history_problem(
            v1::HistoricalPageProblemId::NoCursorProgress,
            "statistics bucket times repeat or regress",
        ));
    }
    Ok((rows, times))
}
fn decode_statistics<T: ValidateContract>(
    rows: &[NativeRow<Row>],
    times: &[i64],
    window: &Window,
    decode: impl Fn(&Row, i64) -> Result<T, v1::Problem>,
) -> Result<(Vec<T>, Vec<v1::RowRefusal>), v1::Problem> {
    let mut records = Vec::new();

    let mut refused = Vec::new();

    for (row, time) in rows.iter().zip(times) {
        if !(window.start..window.end).contains(time) {
            continue;
        }
        let parsed = decode(row, *time).and_then(|r| {
            r.validate_contract()
                .map_err(|e| malformed(&e.to_string()))?;

            Ok(r)
        });

        match parsed {
            Ok(record) => records.push(record),
            Err(problem) => refused.push(row_refusal(row.raw.get().to_owned(), &problem.detail)),
        }
    }
    Ok((records, refused))
}
async fn ratios(
    acq: &mut HistoryAcquisition<'_>,
    scope: &v1::HistoricalStatisticsScope,
    interval: &str,
    kind: i32,
    top: bool,
    mut w: Window,
) -> Result<
    (
        Vec<v1::HistoricalRatio>,
        Vec<v1::RowRefusal>,
        Option<v1::HistoricalPageContinuation>,
    ),
    v1::Problem,
> {
    let (record, params) = statistics_scope(acq, scope, false)?;

    let suffix = if !top {
        "globalLongShortAccountRatio"
    } else if kind == v1::HistoricalRatioKind::Positions as i32 {
        "topLongShortPositionRatio"
    } else {
        "topLongShortAccountRatio"
    };

    let key = top && !is_coin(&record);

    let (rows, times) = statistics(acq, &record, params, interval, suffix, &mut w, key).await?;

    let (long_field, short_field) =
        if top && is_coin(&record) && kind == v1::HistoricalRatioKind::Positions as i32 {
            ("longPosition", "shortPosition")
        } else {
            ("longAccount", "shortAccount")
        };

    let (records, refused) = decode_statistics(&rows, &times, &w, |row, time| {
        Ok(v1::HistoricalRatio {
            identity: Some(identity(String::new(), time)),
            interval: interval.into(),
            kind,
            ratio: Some(decimal(row, "longShortRatio")?),
            long_proportion: Some(decimal(row, long_field)?),
            short_proportion: Some(decimal(row, short_field)?),
            native_population: if top {
                "top 20% users by margin balance"
            } else {
                "all accounts"
            }
            .into(),
            proportion_unit: Some(v1::HistoricalValueUnit::Fraction as i32),
        })
    })?;

    let next = w.bucket_next(&times, rows.len())?;

    Ok((records, refused, next))
}
