//! One bounded native page per account history call; no account-product substitution.
use super::{
    OkxEndpoint as Endpoint, OkxHttpMethod as Method, OkxParameterValue as Parameter,
    OkxRestCall as Plan, OkxRestClient,
};
use crate::namespaces::Namespaces;
use crate::venue::dispatch::{decode_error, plan_error, plan_failure, producer_timestamp_ms};
use crate::venue::language::{
    unsupported_failure, CallScope, DispatchFailure, ExecutionCall as Call, ExecutionReply as Reply,
};
use crate::{RestAuthority, RestWorkClass};
use exi_contract::{v1, ValidateContract};
use serde_json::{Map, Value};

fn invalid(s: &str) -> DispatchFailure {
    plan_error(s.to_owned(), None)
}
fn required<T>(v: Option<&T>) -> Result<&T, DispatchFailure> {
    v.ok_or_else(|| invalid("missing account history field"))
}
fn text<'a>(r: &'a Map<String, Value>, k: &str) -> Result<&'a str, DispatchFailure> {
    r.get(k)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(&format!("OKX row omits {k}")))
}
fn integer(r: &Map<String, Value>, k: &str) -> Result<i64, DispatchFailure> {
    text(r, k)?
        .parse()
        .map_err(|_| invalid("invalid history integer"))
}
fn timestamp(ms: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    }
}
fn decimal(r: &Map<String, Value>, k: &str) -> Result<v1::ExactDecimal, DispatchFailure> {
    super::response::decimal_token(text(r, k)?).map_err(|e| decode_error(None, Some(&e)))
}
fn optional_decimal(
    r: &Map<String, Value>,
    k: &str,
) -> Result<Option<v1::ExactDecimal>, DispatchFailure> {
    match r.get(k).and_then(Value::as_str).filter(|s| !s.is_empty()) {
        Some(v) => super::response::decimal_token(v)
            .map(Some)
            .map_err(|e| decode_error(None, Some(&e))),
        None => Ok(None),
    }
}
fn parameter(k: &str, v: impl ToString) -> (String, Parameter) {
    (k.to_owned(), Parameter::Text(v.to_string()))
}
fn rows(body: &[u8]) -> Result<Vec<Value>, DispatchFailure> {
    let v: Value =
        crate::venue::authenticated_from_slice(body).map_err(|e| decode_error(None, Some(&e)))?;
    v.get("data")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| decode_error(None, None))
}
fn read_plan(endpoint: Endpoint, market: v1::MarketType, params: Vec<(String, Parameter)>) -> Plan {
    Plan::new(
        endpoint,
        Method::Get,
        market,
        params,
        RestWorkClass::Reconciliation,
    )
}
fn row_refusal(value: &Value, e: DispatchFailure) -> v1::RowRefusal {
    let p = match e {
        DispatchFailure::Ambiguous(p) => p,
        DispatchFailure::Operation(f) | DispatchFailure::RetryableNotApplied { failure: f, .. } => {
            crate::venue::dispatch::private_failure_problem(*f)
        }
    };
    v1::RowRefusal {
        row: value.to_string(),
        problem: Some(p),
        instrument: None,
    }
}
fn owned(
    context: Option<&v1::ReadContext>,
    row: &Map<String, Value>,
    key: &str,
    namespaces: &Namespaces,
) -> bool {
    let Some(ns) = context.and_then(|c| c.namespace.as_deref()) else {
        return true;
    };
    row.get(key)
        .and_then(Value::as_str)
        .is_some_and(|id| namespaces.owner(v1::ExiVenue::Okx as i32, id) == ns)
}
fn instrument(
    r: &Map<String, Value>,
    expected: Option<&v1::InstrumentIdentity>,
) -> Result<v1::InstrumentIdentity, DispatchFailure> {
    super::response::resolve_instrument(r, expected).map_err(|e| decode_error(None, Some(&e)))
}

struct Query<'a> {
    scope: &'a v1::ExecutionAccountScope,
    context: Option<&'a v1::ReadContext>,
    instrument: Option<&'a v1::InstrumentIdentity>,
    kinds: &'a [String],
    start: i64,
    end: i64,
    cap: u32,
    next: Option<&'a v1::PrivateHistoryContinuation>,
    fingerprint: Vec<u8>,
    split_markets: bool,
}
impl Query<'_> {
    fn parameters(&self) -> Result<(v1::MarketType, Vec<(String, Parameter)>), DispatchFailure> {
        let market = if let Some(i) = self.instrument {
            super::execution::require_scope(self.scope, i).map_err(|e| invalid(&e.to_string()))?
        } else if self.scope.wallet == v1::WalletKind::Unified as i32 {
            if !self.split_markets {
                v1::MarketType::Futures
            } else {
                match self
                    .native_cursor()?
                    .and_then(|c| c.split_once(':'))
                    .map(|(lane, _)| lane)
                {
                    None | Some("SPOT") => v1::MarketType::Spot,
                    Some("SWAP") => v1::MarketType::Futures,
                    _ => return Err(invalid("invalid Unified history lane cursor")),
                }
            }
        } else {
            super::execution::market_for_scope(self.scope).map_err(|e| invalid(&e.to_string()))?
        };
        let mut p = vec![
            parameter(
                "instType",
                if market == v1::MarketType::Spot {
                    "SPOT"
                } else {
                    "SWAP"
                },
            ),
            parameter("limit", self.cap),
        ];
        if let Some(i) = self.instrument {
            p.push(parameter(
                "instId",
                super::native_instrument(i)
                    .map_err(|e| plan_failure(&e, None))?
                    .native_instrument_id
                    .clone(),
            ));
        }
        Ok((market, p))
    }
    fn native_cursor(&self) -> Result<Option<&str>, DispatchFailure> {
        self.next
            .map(|c| std::str::from_utf8(&c.native_cursor))
            .transpose()
            .map_err(|_| invalid("invalid private cursor"))
            .map(|c| c.filter(|v| !v.is_empty()))
    }
    fn cursor(&self) -> Result<Option<&str>, DispatchFailure> {
        let cursor = self.native_cursor()?;
        if self.split_markets
            && self.scope.wallet == v1::WalletKind::Unified as i32
            && self.instrument.is_none()
        {
            cursor
                .map(|c| {
                    c.split_once(':')
                        .map(|(_, id)| id)
                        .ok_or_else(|| invalid("invalid Unified cursor"))
                })
                .transpose()
                .map(|c| c.filter(|v| !v.is_empty()))
        } else {
            Ok(cursor)
        }
    }
    fn end_lane(&self) -> Result<Option<v1::PrivateHistoryContinuation>, DispatchFailure> {
        if self.split_markets
            && self.scope.wallet == v1::WalletKind::Unified as i32
            && self.instrument.is_none()
            && self.parameters()?.0 == v1::MarketType::Spot
        {
            Ok(Some(v1::PrivateHistoryContinuation {
                start_time: Some(timestamp(self.start)),
                end_time_exclusive: Some(timestamp(self.end)),
                query_fingerprint_sha256: self.fingerprint.clone(),
                native_cursor: b"SWAP:".to_vec(),
                boundary_native_ids: Vec::new(),
            }))
        } else {
            Ok(None)
        }
    }
    fn continuation(
        &self,
        cursor: String,
        end: i64,
        boundary_native_ids: Vec<String>,
    ) -> v1::PrivateHistoryContinuation {
        v1::PrivateHistoryContinuation {
            start_time: Some(timestamp(self.start)),
            end_time_exclusive: Some(timestamp(end)),
            query_fingerprint_sha256: self.fingerprint.clone(),
            native_cursor: if self.split_markets
                && self.scope.wallet == v1::WalletKind::Unified as i32
                && self.instrument.is_none()
            {
                format!(
                    "{}:{cursor}",
                    if !self
                        .next
                        .is_some_and(|c| c.native_cursor.starts_with(b"SWAP:"))
                    {
                        "SPOT"
                    } else {
                        "SWAP"
                    }
                )
                .into_bytes()
            } else {
                cursor.into_bytes()
            },
            boundary_native_ids,
        }
    }
}
fn query_time(t: Option<&v1::Timestamp>) -> Result<i64, DispatchFailure> {
    crate::venue::historical::contract_timestamp_ceil_ms(required(t)?)
        .map_err(|e| invalid(&e.to_string()))
}
fn page_bounds(
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    next: Option<&v1::PrivateHistoryContinuation>,
) -> Result<(i64, i64), DispatchFailure> {
    match next {
        Some(c) => Ok((
            query_time(c.start_time.as_ref())?,
            query_time(c.end_time_exclusive.as_ref())?,
        )),
        None => Ok((query_time(start)?, query_time(end)?)),
    }
}
fn retention(start: i64, now: i64) -> Result<(), DispatchFailure> {
    if start
        < super::historical::funding_retention_start_ms(now)
            .map_err(|e| decode_error(None, Some(&e)))?
    {
        return Err(DispatchFailure::operation(
            crate::venue::language::terminal_failure(
                crate::venue::history_acquisition::history_problem(
                    v1::HistoricalPageProblemId::OutsideVenueRetention,
                    "OKX private history keeps at most three calendar months",
                ),
            ),
        ));
    }
    Ok(())
}
fn funding_bills_retention(start: i64) -> Result<(), DispatchFailure> {
    if start < 1612137600000 {
        return Err(DispatchFailure::operation(
            crate::venue::language::terminal_failure(
                crate::venue::history_acquisition::history_problem(
                    v1::HistoricalPageProblemId::OutsideVenueRetention,
                    "OKX funding bills begin on 2021-02-01",
                ),
            ),
        ));
    }
    Ok(())
}
fn advancing(q: &Query<'_>, cursor: &str) -> Result<(), DispatchFailure> {
    if cursor.is_empty() || q.cursor()? == Some(cursor) {
        Err(invalid("OKX history cursor did not advance"))
    } else {
        Ok(())
    }
}

pub(super) async fn execute(
    client: &OkxRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &Call,
    now: i64,
    namespaces: &Namespaces,
) -> Result<Option<Reply>, DispatchFailure> {
    macro_rules! history_query {
        ($r:ident,$split:expr) => {{
            let (start, end) = page_bounds(
                $r.start_time.as_ref(),
                $r.end_time_exclusive.as_ref(),
                $r.continuation.as_ref(),
            )?;
            Query {
                scope: required($r.account_scope.as_ref())?,
                context: $r.context.as_ref(),
                instrument: $r.instrument.as_ref(),
                kinds: &$r.native_kinds,
                start,
                end,
                cap: $r.page_size.min(100),
                next: $r.continuation.as_ref(),
                fingerprint: $r.query_fingerprint(),
                split_markets: $split,
            }
        }};
    }
    match call {
        Call::GetOrderHistory(r) => {
            let q = history_query!(r, true);
            retention(query_time(r.start_time.as_ref())?, now)?;
            let (market, mut params) = q.parameters()?;
            if q.kinds.len() > 1 {
                return Err(invalid("OKX order history accepts one native state filter"));
            }
            if let Some(state) = q.kinds.first() {
                if !matches!(state.as_str(), "filled" | "canceled" | "mmp_canceled") {
                    return Err(invalid("invalid native order history state"));
                }
                params.push(parameter("state", state));
            }
            params.extend([parameter("begin", q.start), parameter("end", q.end - 1)]);
            if let Some(c) = q.cursor()? {
                params.push(parameter("after", c));
            }
            let body = super::dispatch::send_okx(
                client,
                authority,
                caller,
                account,
                &read_plan(Endpoint::OrdersHistoryArchive, market, params),
                None,
            )
            .await?;
            let data = rows(&body)?;
            let now = crate::venue::dispatch::now_ms(None)?;
            if data.len() > q.cap as usize {
                return Err(invalid("OKX order page exceeds its native cap"));
            }
            let mut records = Vec::new();
            let mut refused_rows = Vec::new();
            let mut cursor = None;
            for value in &data {
                let row = required(value.as_object())?;
                cursor = Some(text(row, "ordId")?.to_owned());
                let created = integer(row, "cTime")?;
                if !(q.start..q.end).contains(&created)
                    || !owned(q.context, row, "clOrdId", namespaces)
                {
                    continue;
                }
                match super::OkxExecutionResponseDecoder::decode_order(
                    q.scope,
                    q.instrument,
                    row,
                    now,
                ) {
                    Ok(record) => records.push(record),
                    Err(e) => refused_rows.push(row_refusal(value, decode_error(None, Some(&e)))),
                }
            }
            let continuation = if data.len() == q.cap as usize {
                let c = required(cursor.as_ref())?;
                advancing(&q, c)?;
                Some(q.continuation(c.clone(), q.end, Vec::new()))
            } else {
                q.end_lane()?
            };
            Ok(Some(Reply::GetOrderHistory(v1::GetOrderHistoryResult {
                outcome: Some(v1::get_order_history_result::Outcome::Page(
                    v1::OrderHistoryPage {
                        account_scope: r.account_scope.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(now)),
                        freshness: None,
                        refused_rows,
                    },
                )),
            })))
        }
        Call::GetPositionHistory(r) => {
            let q = history_query!(r, false);
            if q.context.is_some_and(|c| !c.whole_account) {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "position history has no namespace ownership",
                )));
            }
            retention(query_time(r.start_time.as_ref())?, now)?;
            let (market, mut params) = q.parameters()?;
            if market != v1::MarketType::Futures {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "position history requires the swap lane",
                )));
            }
            if q.kinds.len() > 1 {
                return Err(invalid("position history accepts one native closure type"));
            }
            if let Some(kind) = q.kinds.first() {
                if !matches!(kind.as_str(), "1" | "2" | "3" | "4" | "5" | "6") {
                    return Err(invalid("invalid position closure type"));
                }
                params.push(parameter("type", kind));
            }
            params.extend([parameter("after", q.end), parameter("before", q.start - 1)]);
            let data = rows(
                &super::dispatch::send_okx(
                    client,
                    authority,
                    caller,
                    account,
                    &read_plan(Endpoint::PositionsHistory, market, params),
                    None,
                )
                .await?,
            )?;
            let now = crate::venue::dispatch::now_ms(None)?;
            // OKX returns all same-uTime rows even over its requested limit. A page never trims them.
            if data.len() > r.page_size as usize {
                return Err(invalid(
                    "OKX same-time position group exceeds the requested page bound",
                ));
            }
            let mut records = Vec::new();
            let mut refused_rows = Vec::new();
            let mut lowest = q.end;
            let mut boundary_ids = Vec::new();
            for value in &data {
                let row = required(value.as_object())?;
                let ms = integer(row, "uTime")?;
                let id = text(row, "posId")?;
                if ms > lowest {
                    return Err(invalid("position history time order disagrees"));
                }
                if ms < lowest {
                    lowest = ms;
                    boundary_ids.clear();
                }
                boundary_ids.push(id.to_owned());
                if !(q.start..q.end).contains(&ms)
                    || q.next.is_some_and(|c| {
                        c.boundary_native_ids.iter().any(|v| v == id)
                            && query_time(c.end_time_exclusive.as_ref()).ok() == Some(ms + 1)
                    })
                {
                    continue;
                }
                let result = (|| {
                    let i = instrument(row, q.instrument)?;
                    let settlement = super::native_instrument(&i)
                        .map_err(|e| decode_error(None, Some(&e)))?
                        .settlement_asset
                        .clone();
                    let record = v1::PositionHistoryRecord {
                        account_scope: Some(q.scope.clone()),
                        instrument: Some(i),
                        native_id: id.to_owned(),
                        native_kind: text(row, "type")?.to_owned(),
                        source_time: Some(timestamp(ms)),
                        entry_price: optional_decimal(row, "openAvgPx")?,
                        exit_price: optional_decimal(row, "closeAvgPx")?,
                        quantity: Some(v1::HistoricalQuantity {
                            value: Some(decimal(row, "closeTotalPos")?),
                            unit: v1::HistoricalValueUnit::Contracts as i32,
                            asset: None,
                        }),
                        realized_pnl: optional_decimal(row, "realizedPnl")?,
                        fee: optional_decimal(row, "fee")?,
                        fee_asset: settlement.clone(),
                        settlement_asset: settlement,
                        position: None,
                    };
                    record
                        .validate_contract()
                        .map_err(|e| decode_error(None, Some(&e)))?;
                    Ok(record)
                })();
                match result {
                    Ok(r) => records.push(r),
                    Err(e) => refused_rows.push(row_refusal(value, e)),
                }
            }
            let continuation = if data.len() >= q.cap as usize && lowest > q.start {
                let c = lowest.to_string();
                advancing(&q, &c)?;
                Some(q.continuation(c, lowest + 1, boundary_ids))
            } else {
                None
            };
            Ok(Some(Reply::GetPositionHistory(
                v1::GetPositionHistoryResult {
                    outcome: Some(v1::get_position_history_result::Outcome::Page(
                        v1::PositionHistoryPage {
                            account_scope: r.account_scope.clone(),
                            records,
                            continuation,
                            observed_at: Some(producer_timestamp_ms(now)),
                            freshness: None,
                            refused_rows,
                        },
                    )),
                },
            )))
        }
        Call::GetAccountLedger(r) => {
            let q = history_query!(r, false);
            if q.context.is_some_and(|c| !c.whole_account) {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "ledger movements have no proved namespace ownership",
                )));
            }
            let funding = q.scope.wallet == v1::WalletKind::Funding as i32;
            if funding {
                funding_bills_retention(query_time(r.start_time.as_ref())?)?;
            } else {
                retention(query_time(r.start_time.as_ref())?, now)?;
            }
            if !funding && q.scope.wallet != v1::WalletKind::Unified as i32 {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "ledger requires the exact Unified or Funding wallet",
                )));
            }
            let mut params = vec![parameter("limit", q.cap)];
            if q.kinds.len() > 1 {
                return Err(invalid("ledger accepts one native bill type"));
            }
            if let Some(kind) = q.kinds.first() {
                kind.parse::<u32>()
                    .map_err(|_| invalid("invalid bill type"))?;
                params.push(parameter("type", kind));
            }
            if funding {
                params.push(parameter(
                    "pagingType",
                    if q.cursor()?.is_some() { "2" } else { "1" },
                ));
                params.push(parameter(
                    "after",
                    q.cursor()?.map_or_else(|| q.end.to_string(), str::to_owned),
                ));
            } else {
                params.extend([parameter("begin", q.start), parameter("end", q.end - 1)]);
                if let Some(c) = q.cursor()? {
                    params.push(parameter("after", c));
                }
            }
            let endpoint = if funding {
                Endpoint::AssetBillsHistory
            } else {
                Endpoint::BillsArchive
            };
            let body = super::dispatch::send_okx(
                client,
                authority,
                caller,
                account,
                &read_plan(endpoint, v1::MarketType::Spot, params),
                None,
            )
            .await?;
            let data = rows(&body)?;
            let now = crate::venue::dispatch::now_ms(None)?;
            if data.len() > q.cap as usize {
                return Err(invalid("ledger page exceeds its cap"));
            }
            let mut records = Vec::new();
            let mut refused_rows = Vec::new();
            let mut cursor = None;
            let mut crossed = false;
            for value in &data {
                let row = required(value.as_object())?;
                cursor = Some(text(row, "billId")?.to_owned());
                let ms = integer(row, "ts")?;
                if ms < q.start {
                    crossed = true;
                    continue;
                }
                if ms >= q.end {
                    continue;
                }
                let result = (|| {
                    if let Some(expected) = q.instrument {
                        instrument(row, Some(expected))?;
                    }
                    let record = v1::AccountLedgerRecord {
                        account_scope: Some(q.scope.clone()),
                        native_id: text(row, "billId")?.to_owned(),
                        native_kind: text(row, "type")?.to_owned(),
                        asset: text(row, "ccy")?.to_owned(),
                        signed_amount: Some(decimal(row, "balChg")?),
                        source_time: Some(timestamp(ms)),
                        order_id: row
                            .get("ordId")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned),
                        transfer_id: None,
                        funding_id: None,
                    };
                    record
                        .validate_contract()
                        .map_err(|e| decode_error(None, Some(&e)))?;
                    Ok(record)
                })();
                match result {
                    Ok(record) => records.push(record),
                    Err(e) => refused_rows.push(row_refusal(value, e)),
                }
            }
            let continuation = if data.len() == q.cap as usize && !crossed {
                let c = required(cursor.as_ref())?;
                advancing(&q, c)?;
                Some(q.continuation(c.clone(), q.end, Vec::new()))
            } else {
                None
            };
            Ok(Some(Reply::GetAccountLedger(v1::GetAccountLedgerResult {
                outcome: Some(v1::get_account_ledger_result::Outcome::Page(
                    v1::AccountLedgerPage {
                        account_scope: r.account_scope.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(now)),
                        freshness: None,
                        refused_rows,
                    },
                )),
            })))
        }
        Call::GetConditionalOrders(r) => {
            let q = history_query!(r, true);
            let (market, mut params) = q.parameters()?;
            if q.kinds.len() != 2 {
                return Err(invalid("conditional history requires one native form and one state: live, effective, canceled or order_failed"));
            }
            let form = &q.kinds[0];
            let state = &q.kinds[1];
            if !matches!(
                form.as_str(),
                "conditional" | "oco" | "trigger" | "move_order_stop"
            ) {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "algo product is outside the admitted conditional forms",
                )));
            }
            let endpoint = if state == "live" {
                Endpoint::OrdersAlgoPending
            } else {
                retention(query_time(r.start_time.as_ref())?, now)?;
                if !matches!(state.as_str(), "effective" | "canceled" | "order_failed") {
                    return Err(invalid("invalid conditional state"));
                }
                params.push(parameter("state", state));
                Endpoint::OrdersAlgoHistory
            };
            params.push(parameter("ordType", form));
            if let Some(c) = q.cursor()? {
                params.push(parameter("after", c));
            }
            let data = rows(
                &super::dispatch::send_okx(
                    client,
                    authority,
                    caller,
                    account,
                    &read_plan(endpoint, market, params),
                    None,
                )
                .await?,
            )?;
            let now = crate::venue::dispatch::now_ms(None)?;
            if data.len() > q.cap as usize {
                return Err(invalid("conditional page exceeds its cap"));
            }
            let mut records = Vec::new();
            let mut refused_rows = Vec::new();
            let mut cursor = None;
            for value in &data {
                let row = required(value.as_object())?;
                cursor = Some(text(row, "algoId")?.to_owned());
                let ms = integer(row, "cTime")?;
                if !(q.start..q.end).contains(&ms)
                    || !owned(q.context, row, "algoClOrdId", namespaces)
                {
                    continue;
                }
                match conditional_record(q.scope, q.instrument, row, now, Some(timestamp(ms))) {
                    Ok(record) => records.push(record),
                    Err(e) => refused_rows.push(row_refusal(value, e)),
                }
            }
            let continuation = if data.len() == q.cap as usize {
                let c = required(cursor.as_ref())?;
                advancing(&q, c)?;
                Some(q.continuation(c.clone(), q.end, Vec::new()))
            } else {
                q.end_lane()?
            };
            Ok(Some(Reply::GetConditionalOrders(
                v1::GetConditionalOrdersResult {
                    outcome: Some(v1::get_conditional_orders_result::Outcome::Page(
                        v1::ConditionalOrderPage {
                            account_scope: r.account_scope.clone(),
                            records,
                            continuation,
                            observed_at: Some(producer_timestamp_ms(now)),
                            freshness: None,
                            refused_rows,
                        },
                    )),
                },
            )))
        }
        Call::GetTransferHistory(r) => {
            if r.context.as_ref().is_some_and(|c| !c.whole_account) {
                return Err(DispatchFailure::operation(unsupported_failure(
                    call.operation(),
                    "funding bills have no proved namespace ownership",
                )));
            }
            super::execution::transfer_accounts(r.source_wallet, r.destination_wallet)
                .map_err(|e| invalid(&e.to_string()))?;
            let (start, end) = page_bounds(
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(),
            )?;
            funding_bills_retention(query_time(r.start_time.as_ref())?)?;
            let cap = r.page_size.min(100);
            let cursor = r
                .continuation
                .as_ref()
                .map(|c| std::str::from_utf8(&c.native_cursor))
                .transpose()
                .map_err(|_| invalid("invalid funding bill cursor"))?;
            let kind = if r.source_wallet == v1::WalletKind::Funding as i32 {
                "131"
            } else {
                "130"
            };
            let mut params = vec![
                parameter("limit", cap),
                parameter("type", kind),
                parameter("pagingType", if cursor.is_some() { "2" } else { "1" }),
                parameter(
                    "after",
                    cursor.map_or_else(|| end.to_string(), str::to_owned),
                ),
            ];
            if let Some(asset) = &r.asset {
                params.push(parameter("ccy", asset));
            }
            let data = rows(
                &super::dispatch::send_okx(
                    client,
                    authority,
                    caller,
                    account,
                    &read_plan(Endpoint::AssetBillsHistory, v1::MarketType::Spot, params),
                    None,
                )
                .await?,
            )?;
            let now = crate::venue::dispatch::now_ms(None)?;
            if data.len() > cap as usize {
                return Err(invalid("funding bill page exceeds its cap"));
            }
            let mut records = Vec::new();
            let mut refused_rows = Vec::new();
            let mut next = None;
            let mut crossed = false;
            for value in &data {
                let row = required(value.as_object())?;
                let id = text(row, "billId")?;
                next = Some(id.to_owned());
                let ms = integer(row, "ts")?;
                if ms < start {
                    crossed = true;
                    continue;
                }
                if ms >= end {
                    continue;
                }
                let result = (|| {
                    if text(row, "type")? != kind
                        || r.asset
                            .as_ref()
                            .is_some_and(|a| row.get("ccy").and_then(Value::as_str) != Some(a))
                    {
                        return Err(invalid("funding bill direction or asset disagrees"));
                    }
                    let change = decimal(row, "balChg")?;
                    let negative = crate::venue::compare_venue_decimals(
                        &change,
                        &super::response::decimal_token("0")
                            .map_err(|e| decode_error(None, Some(&e)))?,
                    )
                    .map_err(|e| decode_error(None, Some(&e)))?
                        == std::cmp::Ordering::Less;
                    if negative != (kind == "131") {
                        return Err(invalid(
                            "funding bill amount sign disagrees with the transfer direction",
                        ));
                    }
                    let amount = if negative {
                        crate::venue::multiply_venue_decimals(
                            &change,
                            &super::response::decimal_token("-1")
                                .map_err(|e| decode_error(None, Some(&e)))?,
                        )
                        .map_err(|e| decode_error(None, Some(&e)))?
                    } else {
                        change
                    };
                    let record = v1::TransferRecord {
                        account: r.account.clone(),
                        source_wallet: r.source_wallet,
                        destination_wallet: r.destination_wallet,
                        asset: text(row, "ccy")?.to_owned(),
                        amount: Some(amount),
                        exchange_transfer_id: Some(text(row, "billId")?.to_owned()),
                        status: None,
                        update_time: Some(timestamp(ms)),
                        mutation: None,
                        namespace: Some("foreign".to_owned()),
                    };
                    record
                        .validate_contract()
                        .map_err(|e| decode_error(None, Some(&e)))?;
                    Ok(record)
                })();
                match result {
                    Ok(record) => records.push(record),
                    Err(e) => refused_rows.push(row_refusal(value, e)),
                }
            }
            let continuation = if data.len() == cap as usize && !crossed {
                let next = next.ok_or_else(|| invalid("full bill page has no native ID"))?;
                if cursor == Some(next.as_str()) {
                    return Err(invalid("bill cursor did not advance"));
                }
                Some(v1::PrivateHistoryContinuation {
                    start_time: Some(timestamp(start)),
                    end_time_exclusive: Some(timestamp(end)),
                    query_fingerprint_sha256: r.query_fingerprint(),
                    native_cursor: next.into_bytes(),
                    boundary_native_ids: Vec::new(),
                })
            } else {
                None
            };
            Ok(Some(Reply::GetTransferHistory(
                v1::GetTransferHistoryResult {
                    outcome: Some(v1::get_transfer_history_result::Outcome::Page(
                        v1::TransferHistoryPage {
                            account: r.account.clone(),
                            records,
                            continuation,
                            observed_at: Some(producer_timestamp_ms(now)),
                            freshness: None,
                            refused_rows,
                        },
                    )),
                },
            )))
        }
        Call::GetTransferLimits(r) => {
            super::execution::transfer_accounts(r.source_wallet, r.destination_wallet)
                .map_err(|e| invalid(&e.to_string()))?;
            let funding = r.source_wallet == v1::WalletKind::Funding as i32;
            let p = read_plan(
                if funding {
                    Endpoint::AssetBalances
                } else {
                    Endpoint::MaxWithdrawal
                },
                v1::MarketType::Spot,
                vec![parameter("ccy", &r.asset)],
            );
            let data = rows(
                &super::dispatch::send_okx(client, authority, caller, account, &p, None).await?,
            )?;
            let now = crate::venue::dispatch::now_ms(None)?;
            let mut available = None;
            for value in &data {
                let row = required(value.as_object())?;
                if text(row, "ccy")? != r.asset {
                    continue;
                }
                if available.is_some() {
                    return Err(decode_error(None, None));
                }
                available = Some(decimal(row, if funding { "availBal" } else { "maxWd" })?);
            }
            if available.is_none() {
                return Err(decode_error(None, None));
            }
            Ok(Some(Reply::GetTransferLimits(
                v1::GetTransferLimitsResult {
                    outcome: Some(v1::get_transfer_limits_result::Outcome::Limits(
                        v1::TransferLimits {
                            account: r.account.clone(),
                            source_wallet: r.source_wallet,
                            destination_wallet: r.destination_wallet,
                            asset: r.asset.clone(),
                            available,
                            minimum: None,
                            maximum: None,
                            observed_at: Some(producer_timestamp_ms(now)),
                        },
                    )),
                },
            )))
        }
        Call::GetApiKeyInformation(r) => {
            if r.credential_generation.is_some() {
                return Err(DispatchFailure::operation(unsupported_failure(call.operation(),"this venue read addresses the currently configured key; explicit credential-generation selection is unavailable")));
            }
            let body = super::dispatch::send_okx(
                client,
                authority,
                caller,
                account,
                &super::OkxExecutionCodec::get_account_config(),
                None,
            )
            .await?;
            let now = crate::venue::dispatch::now_ms(None)?;
            let statement = super::OkxExecutionResponseDecoder::decode_key_statement(&body)
                .map_err(|e| decode_error(None, Some(&e)))?;
            let mut permissions = Vec::new();
            for (permission, native) in [
                (v1::ApiKeyPermission::Read, "read_only"),
                (v1::ApiKeyPermission::SpotTrade, "trade"),
                (v1::ApiKeyPermission::FuturesTrade, "trade"),
                (v1::ApiKeyPermission::MarginTrade, "trade"),
                (v1::ApiKeyPermission::Transfer, "trade"),
                (v1::ApiKeyPermission::Withdraw, "withdraw"),
            ] {
                if !statement.permissions.iter().any(|p| p == native) {
                    continue;
                }
                permissions.push(v1::ApiKeyPermissionObservation {
                    permission: permission as i32,
                    enabled: true,
                    native_permission: Some(native.to_owned()),
                });
            }
            Ok(Some(Reply::GetApiKeyInformation(
                v1::GetApiKeyInformationResult {
                    outcome: Some(v1::get_api_key_information_result::Outcome::Information(
                        v1::ApiKeyInformation {
                            account: r.account.clone(),
                            permissions,
                            native_status: None,
                            expires_at: None,
                            observed_at: Some(producer_timestamp_ms(now)),
                            native_key_id: None,
                        },
                    )),
                },
            )))
        }
        Call::GetSubAccounts(r) => {
            let mut params = Vec::new();
            let mut delivered = Vec::<String>::new();
            let mut boundary = None;
            if let Some(c) = &r.continuation {
                let cursor: Value = serde_json::from_slice(&c.native_cursor)
                    .map_err(|_| invalid("invalid sub-account continuation"))?;
                let time = cursor
                    .get("time_ms")
                    .and_then(Value::as_i64)
                    .filter(|v| *v >= 0)
                    .ok_or_else(|| invalid("invalid sub-account boundary time"))?;
                let ids = cursor
                    .get("uids")
                    .and_then(Value::as_array)
                    .filter(|v| v.len() <= 100)
                    .ok_or_else(|| invalid("invalid sub-account boundary identities"))?;
                for id in ids {
                    delivered.push(
                        id.as_str()
                            .ok_or_else(|| invalid("invalid sub-account boundary UID"))?
                            .to_owned(),
                    );
                }
                boundary = Some(time);
                params.push(parameter(
                    "after",
                    time.checked_add(1)
                        .ok_or_else(|| invalid("sub-account cursor time overflow"))?,
                ));
            }
            let cap = r.page_size.saturating_add(delivered.len() as u32).min(100);
            params.push(parameter("limit", cap));
            let data = rows(
                &super::dispatch::send_okx(
                    client,
                    authority,
                    caller,
                    account,
                    &read_plan(Endpoint::SubAccounts, v1::MarketType::Spot, params),
                    None,
                )
                .await?,
            )?;
            let now = crate::venue::dispatch::now_ms(None)?;
            if data.len() > cap as usize {
                return Err(invalid("sub-account page exceeds its cap"));
            }
            let mut records = Vec::new();
            let mut lowest = None;
            let mut previous = None;
            let mut ids = Vec::<String>::new();
            for value in &data {
                let row = required(value.as_object())?;
                let ms = integer(row, "ts")?;
                let uid = text(row, "uid")?;
                if !uid.bytes().all(|c| c.is_ascii_digit()) {
                    return Err(invalid(
                        "OKX sub-account inventory did not state an exact UID",
                    ));
                }
                if previous.is_some_and(|p| ms > p) || boundary.is_some_and(|p| ms > p) {
                    return Err(invalid(
                        "sub-account creation times do not advance backwards",
                    ));
                }
                previous = Some(ms);
                if lowest != Some(ms) {
                    ids.clear();
                    lowest = Some(ms);
                }
                if ids.iter().any(|id| id == uid) {
                    return Err(invalid("duplicate sub-account identity"));
                }
                ids.push(uid.to_owned());
                if boundary == Some(ms) && delivered.iter().any(|id| id == uid) {
                    continue;
                }
                records.push(v1::SubAccountRecord {
                    account: Some(v1::AccountIdentity {
                        venue: account.venue,
                        account_uid: uid.to_owned(),
                    }),
                    native_status: Some(
                        match row.get("enable").and_then(Value::as_bool) {
                            Some(true) => "normal",
                            Some(false) => "frozen",
                            None => return Err(decode_error(None, None)),
                        }
                        .to_owned(),
                    ),
                    created_at: Some(timestamp(ms)),
                });
            }
            if records.len() > r.page_size as usize {
                return Err(invalid("sub-account page exceeds the requested bound"));
            }
            let continuation = if data.len() == cap as usize {
                let time = lowest.ok_or_else(|| invalid("full sub-account page has no time"))?;
                if boundary == Some(time) {
                    for id in delivered {
                        if !ids.contains(&id) {
                            ids.push(id);
                        }
                    }
                }
                ids.sort();
                let cursor = serde_json::json!({"time_ms":time,"uids":ids})
                    .to_string()
                    .into_bytes();
                if r.continuation
                    .as_ref()
                    .is_some_and(|c| c.native_cursor == cursor)
                {
                    return Err(DispatchFailure::operation(crate::venue::language::terminal_failure(crate::venue::history_acquisition::history_problem(v1::HistoricalPageProblemId::NoCursorProgress,"the native cap cannot resolve the sub-account creation-time boundary"))));
                }
                Some(v1::SubAccountContinuation {
                    native_cursor: cursor,
                    query_fingerprint_sha256: r.query_fingerprint(),
                })
            } else {
                None
            };
            Ok(Some(Reply::GetSubAccounts(v1::GetSubAccountsResult {
                outcome: Some(v1::get_sub_accounts_result::Outcome::Page(
                    v1::SubAccountPage {
                        master_account: r.master_account.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(now)),
                    },
                )),
            })))
        }
        _ => Ok(None),
    }
}

pub(super) fn conditional_record(
    scope: &v1::ExecutionAccountScope,
    expected: Option<&v1::InstrumentIdentity>,
    row: &Map<String, Value>,
    now: i64,
    source_time: Option<v1::Timestamp>,
) -> Result<v1::ConditionalOrderRecord, DispatchFailure> {
    if !matches!(
        text(row, "ordType")?,
        "conditional" | "oco" | "trigger" | "move_order_stop"
    ) {
        return Err(DispatchFailure::operation(unsupported_failure(
            v1::ExecutionOperation::ConditionalOrders,
            "native algo form is outside the admitted conditional shapes",
        )));
    }
    let i = instrument(row, expected)?;
    let id = text(row, "algoId")?;
    let child_orders = super::response::conditional_child_orders(scope, &i, row)
        .map_err(|e| decode_error(None, Some(&e)))?;
    let record = v1::ConditionalOrderRecord {
        selector: Some(v1::ConditionalOrderSelector {
            account_scope: Some(scope.clone()),
            instrument: Some(i),
            id: Some(
                match row
                    .get("algoClOrdId")
                    .and_then(Value::as_str)
                    .filter(|v| !v.is_empty())
                {
                    Some(client) => {
                        v1::conditional_order_selector::Id::ClientConditionalId(client.to_owned())
                    }
                    None => v1::conditional_order_selector::Id::NativeConditionalId(id.to_owned()),
                },
            ),
            ..Default::default()
        }),
        specification: None,
        native_status: Some(text(row, "state")?.to_owned()),
        child_orders,
        observed_at: Some(producer_timestamp_ms(now)),
        source_time,
        ..Default::default()
    };
    record
        .validate_contract()
        .map_err(|e| decode_error(None, Some(&e)))?;
    Ok(record)
}
