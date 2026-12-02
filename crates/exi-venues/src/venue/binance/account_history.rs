//! Bounded native account histories and passive key/wallet reads.
use super::{
    BinanceEndpoint as Endpoint, BinanceExecutionResponseDecoder, BinanceHttpMethod as Method,
    BinanceRestCall, BinanceScheduledRestClient,
};

use crate::venue::dispatch::{
    decode_error, dependency_failure, producer_timestamp_ms, row_refusal, timestamp_ms,
};

use crate::venue::historical::{finish_time_page, source_timestamp_ms, time_page_size};

use crate::venue::language::{
    invalid_problem, terminal_failure, unsupported_failure, upstream_problem, CallScope,
    DispatchFailure, ExecutionCall as Call, ExecutionReply as Reply,
};

use crate::venue::{authenticated_from_slice, parse_venue_decimal};

use crate::RestWorkClass;

use exi_contract::{v1, ValidateContract};

use serde_json::value::RawValue;

use std::collections::BTreeMap;

type Row = BTreeMap<String, Box<RawValue>>;

const DAY_MS: i64 = 86_400_000;

fn unsupported(call: &Call, detail: &str) -> DispatchFailure {
    DispatchFailure::operation(unsupported_failure(call.operation(), detail))
}
fn required<T>(value: Option<&T>) -> Result<&T, DispatchFailure> {
    value.ok_or_else(|| decode_error(None, None))
}
fn time(value: Option<&v1::Timestamp>) -> Result<i64, DispatchFailure> {
    timestamp_ms(required(value)?).map_err(|_| decode_error(None, None))
}
fn token<'a>(row: &'a Row, key: &str) -> Result<&'a RawValue, DispatchFailure> {
    row.get(key)
        .map(Box::as_ref)
        .ok_or_else(|| decode_error(None, None))
}
fn text(row: &Row, key: &str) -> Result<String, DispatchFailure> {
    serde_json::from_str(token(row, key)?.get()).map_err(|e| decode_error(None, Some(&e)))
}
fn integer(row: &Row, key: &str) -> Result<i64, DispatchFailure> {
    serde_json::from_str(token(row, key)?.get()).map_err(|e| decode_error(None, Some(&e)))
}
fn id(row: &Row, key: &str) -> Result<String, DispatchFailure> {
    let value = token(row, key)?.get();

    if value.starts_with('"') {
        text(row, key)
    } else {
        Ok(integer(row, key)?.to_string())
    }
}
fn decimal(row: &Row, key: &str) -> Result<v1::ExactDecimal, DispatchFailure> {
    parse_venue_decimal(token(row, key)?.get().as_bytes()).map_err(|e| decode_error(None, Some(&e)))
}
fn json<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, DispatchFailure> {
    authenticated_from_slice(body).map_err(|e| decode_error(None, Some(&e)))
}
async fn read(
    client: &BinanceScheduledRestClient,
    account: &v1::AccountIdentity,
    endpoint: Endpoint,
    parameters: Vec<(String, String)>,
) -> Result<Vec<u8>, DispatchFailure> {
    client
        .request(
            account,
            &BinanceRestCall::new(
                endpoint,
                Method::Get,
                parameters,
                RestWorkClass::Reconciliation,
            ),
        )
        .await
        .map(|r| r.body)
        .map_err(|e| super::dispatch::binance_error(e, None))
}
struct Window {
    start: i64,
    end: i64,
    limit: u32,
    cursor: u64,
    fingerprint: Vec<u8>,
    boundary_native_ids: Vec<String>,
}
impl Window {
    fn new(
        start: Option<&v1::Timestamp>,
        end: Option<&v1::Timestamp>,
        limit: u32,
        continuation: Option<&v1::PrivateHistoryContinuation>,
        fingerprint: Vec<u8>,
    ) -> Result<Self, DispatchFailure> {
        let start = time(continuation.and_then(|c| c.start_time.as_ref()).or(start))?;
        let end = time(
            continuation
                .and_then(|c| c.end_time_exclusive.as_ref())
                .or(end),
        )?;
        let cursor = continuation
            .filter(|c| !c.native_cursor.is_empty())
            .map(|c| {
                std::str::from_utf8(&c.native_cursor)
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| decode_error(None, None))
            })
            .transpose()?
            .unwrap_or(0);
        Ok(Self {
            start,
            end,
            limit,
            cursor,
            fingerprint,
            boundary_native_ids: continuation
                .map(|value| value.boundary_native_ids.clone())
                .unwrap_or_default(),
        })
    }
    fn parameters(&self) -> Vec<(String, String)> {
        vec![
            ("startTime".into(), self.start.to_string()),
            ("endTime".into(), (self.end - 1).to_string()),
            ("limit".into(), self.limit.to_string()),
        ]
    }
    fn next(&self, cursor: u64) -> Result<v1::PrivateHistoryContinuation, DispatchFailure> {
        if cursor <= self.cursor {
            return Err(decode_error(None, None));
        }
        Ok(v1::PrivateHistoryContinuation {
            start_time: Some(source_timestamp_ms(self.start)),
            end_time_exclusive: Some(source_timestamp_ms(self.end)),
            query_fingerprint_sha256: self.fingerprint.clone(),
            native_cursor: cursor.to_string().into_bytes(),
            boundary_native_ids: Vec::new(),
        })
    }
    fn next_boundary(
        &self,
        start: i64,
        boundary_native_ids: Vec<String>,
    ) -> v1::PrivateHistoryContinuation {
        v1::PrivateHistoryContinuation {
            start_time: Some(source_timestamp_ms(start)),
            end_time_exclusive: Some(source_timestamp_ms(self.end)),
            query_fingerprint_sha256: self.fingerprint.clone(),
            native_cursor: Vec::new(),
            boundary_native_ids,
        }
    }
    fn range(
        &self,
        call: &Call,
        span_ms: i64,
        retention_ms: Option<i64>,
        now_ms: i64,
    ) -> Result<(), DispatchFailure> {
        if self.end - self.start > span_ms {
            return Err(unsupported(
                call,
                "private history window exceeds Binance's native span",
            ));
        }
        if retention_ms.is_some_and(|r| self.start < now_ms - r) {
            return Err(unsupported(
                call,
                "requested private history precedes Binance's native retention",
            ));
        }
        Ok(())
    }
}
macro_rules! window {
    ($r:ident) => {
        Window::new(
            $r.start_time.as_ref(),
            $r.end_time_exclusive.as_ref(),
            $r.page_size,
            $r.continuation.as_ref(),
            $r.query_fingerprint(),
        )?
    };
}
fn whole_account(context: Option<&v1::ReadContext>, call: &Call) -> Result<(), DispatchFailure> {
    if !context.is_some_and(|c| c.whole_account && c.namespace.is_none()) {
        return Err(unsupported(
            call,
            "account-wide native history requires whole_account and no namespace;
 the rows prove no strategy ownership",
        ));
    }
    Ok(())
}

pub(super) fn validate(call: &Call) -> Result<(), v1::Problem> {
    let invalid = |e: DispatchFailure| {
        invalid_problem(
            &crate::venue::dispatch::private_failure_problem(crate::venue::dispatch::read_failure(
                e,
            ))
            .detail,
        )
    };
    match call {
        Call::GetOrderHistory(r) => {
            if r.instrument.is_none() {
                return Err(invalid_problem(
                    "Binance order history requires an exact instrument",
                ));
            }
            whole_account(r.context.as_ref(), call).map_err(invalid)?;
            if !r.native_kinds.is_empty() {
                return Err(invalid_problem(
                    "Binance allOrders has no native-kind filter",
                ));
            }
        }
        Call::GetTransferHistory(r) => {
            whole_account(r.context.as_ref(), call).map_err(invalid)?;
        }
        Call::GetAccountLedger(r) => {
            whole_account(r.context.as_ref(), call).map_err(invalid)?;
            if r.account_scope
                .as_ref()
                .is_none_or(|s| s.wallet != v1::WalletKind::Futures as i32)
            {
                return Err(invalid_problem(
                    "Binance income ledger is USD-M futures only",
                ));
            }
            if r.native_kinds.len() > 1 {
                return Err(invalid_problem(
                    "Binance income accepts at most one native incomeType",
                ));
            }
        }
        Call::GetConditionalOrders(r) => {
            whole_account(r.context.as_ref(), call).map_err(invalid)?;
            if r.instrument.is_none() {
                return Err(invalid_problem(
                    "bounded Binance conditional history requires an exact instrument",
                ));
            }
            if !r.native_kinds.is_empty() {
                return Err(invalid_problem(
                    "Binance conditional history has no admitted native-kind filter",
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) async fn execute(
    client: &BinanceScheduledRestClient,
    account: &v1::AccountIdentity,
    call: &Call,
    caller: CallScope<'_>,
) -> Result<Option<Reply>, DispatchFailure> {
    validate(call)
        .map_err(|p| DispatchFailure::operation(crate::venue::language::terminal_failure(p)))?;
    if caller.deadline_elapsed() {
        return Err(crate::venue::dispatch::caller_deadline_failure());
    }
    let observed = client
        .wall_clock()
        .epoch_ms()
        .map_err(|_| dependency_failure(None))?;
    let reply = match call {
        Call::GetOrderHistory(r) => {
            let scope = required(r.account_scope.as_ref())?;
            let instrument = required(r.instrument.as_ref())?;
            let mut w = window!(r);
            let spot = scope.wallet == v1::WalletKind::Spot as i32;
            w.limit = w.limit.min(1000);
            w.range(
                call,
                if spot { DAY_MS } else { 7 * DAY_MS },
                (!spot).then_some(90 * DAY_MS),
                observed,
            )?;
            let mut params = w.parameters();
            params.push(("symbol".into(), instrument.venue_symbol.clone()));
            params.push(("orderId".into(), w.cursor.to_string()));
            let body = read(
                client,
                account,
                if spot {
                    Endpoint::SpotAllOrders
                } else {
                    Endpoint::FuturesAllOrders
                },
                params,
            )
            .await?;
            let rows: Vec<Box<RawValue>> = json(&body)?;
            if rows.len() > w.limit as usize {
                return Err(decode_error(None, None));
            }
            let mut records = Vec::new();
            let mut refused = Vec::new();
            let mut last_id = w.cursor;
            for raw in &rows {
                let row: Row = json(raw.get().as_bytes())?;
                let native_id = u64::try_from(integer(&row, "orderId")?)
                    .map_err(|_| decode_error(None, None))?;
                if native_id < last_id {
                    return Err(decode_error(None, None));
                }
                last_id = native_id;
                let source_time = integer(&row, "time")?;
                if !(w.start..w.end).contains(&source_time) {
                    return Err(decode_error(None, None));
                }
                match BinanceExecutionResponseDecoder::decode_order_record(
                    scope,
                    instrument,
                    raw.get().as_bytes(),
                    observed,
                ) {
                    Ok(record) => records.push(record),
                    Err(e) => refused.push(row_refusal(raw.get().to_owned(), &e.to_string())),
                }
            }
            let continuation = if rows.len() == w.limit as usize {
                Some(
                    w.next(
                        last_id
                            .checked_add(1)
                            .ok_or_else(|| decode_error(None, None))?,
                    )?,
                )
            } else {
                None
            };
            records.sort_by(|a, b| {
                a.source_time
                    .as_ref()
                    .map(|t| t.epoch_value)
                    .cmp(&b.source_time.as_ref().map(|t| t.epoch_value))
                    .then_with(|| {
                        a.order
                            .as_ref()
                            .and_then(|o| o.exchange_order_id.as_ref())
                            .cmp(&b.order.as_ref().and_then(|o| o.exchange_order_id.as_ref()))
                    })
            });
            Reply::GetOrderHistory(v1::GetOrderHistoryResult {
                outcome: Some(v1::get_order_history_result::Outcome::Page(
                    v1::OrderHistoryPage {
                        account_scope: r.account_scope.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(observed)),
                        freshness: None,
                        refused_rows: refused,
                    },
                )),
            })
        }
        Call::GetAccountLedger(r) => {
            let mut w = window!(r);
            w.limit = time_page_size(w.limit, w.boundary_native_ids.len(), 1000);
            w.range(call, 90 * DAY_MS, None, observed)?;
            if w.start
                < super::history::months_before(observed, 3).map_err(DispatchFailure::Ambiguous)?
            {
                return Err(unsupported(
                    call,
                    "income history precedes Binance's three-month retention",
                ));
            }
            let mut params = w.parameters();
            if let Some(i) = &r.instrument {
                params.push(("symbol".into(), i.venue_symbol.clone()));
            }
            if let Some(kind) = r.native_kinds.first() {
                params.push(("incomeType".into(), kind.clone()));
            }
            let body = read(client, account, Endpoint::FuturesFundingIncome, params).await?;
            let rows: Vec<Box<RawValue>> = json(&body)?;
            if rows.len() > w.limit as usize {
                return Err(decode_error(None, None));
            }
            let mut income_rows = Vec::new();
            let mut refused = Vec::new();
            let mut last_time = w.start;
            for raw in &rows {
                let identified = (|| {
                    let row: Row = json(raw.get().as_bytes())?;
                    let t = integer(&row, "time")?;
                    if !(w.start..w.end).contains(&t) {
                        return Err(decode_error(None, None));
                    }
                    let kind = text(&row, "incomeType")?;
                    let native_id = id(&row, "tranId")?;
                    Ok((row, t, kind, native_id))
                })();
                let (row, t, kind, native_id) = match identified {
                    Ok(row) => row,
                    Err(error) => {
                        refused.push((raw, error));
                        continue;
                    }
                };
                if t < last_time {
                    return Err(decode_error(None, None));
                }
                last_time = t;
                let parsed = (|| {
                    if let Some(i) = &r.instrument {
                        if text(&row, "symbol")? != i.venue_symbol {
                            return Err(decode_error(None, None));
                        }
                    }
                    if r.native_kinds.first().is_some_and(|k| k != &kind) {
                        return Err(decode_error(None, None));
                    }
                    let record = v1::AccountLedgerRecord {
                        account_scope: r.account_scope.clone(),
                        native_id: native_id.clone(),
                        native_kind: kind.clone(),
                        asset: text(&row, "asset")?,
                        signed_amount: Some(decimal(&row, "income")?),
                        source_time: Some(source_timestamp_ms(t)),
                        order_id: None,
                        transfer_id: None,
                        funding_id: None,
                    };
                    record
                        .validate_contract()
                        .map_err(|e| decode_error(None, Some(&e)))?;
                    Ok::<_, DispatchFailure>(record)
                })();
                income_rows.push(((t, kind, native_id), raw, parsed));
            }
            income_rows.sort_by(|a, b| a.0.cmp(&b.0));
            let previous: Vec<_> = w
                .boundary_native_ids
                .iter()
                .map(|id| (w.start, id.clone()))
                .collect();
            let continuation = finish_time_page(
                &mut income_rows,
                &previous,
                rows.len() == w.limit as usize,
                false,
                |((t, kind, id), _, _)| (*t, format!("{kind}:{id}")),
                |(t, _)| Some(*t),
                DispatchFailure::operation(terminal_failure(upstream_problem(
                    "account ledger cannot advance within the venue page limit",
                    v1::RetryDisposition::Terminal,
                ))),
            )?
            .map(|(time, boundary)| {
                w.next_boundary(time, boundary.into_iter().map(|(_, id)| id).collect())
            });
            let mut records = Vec::new();
            for (_, raw, parsed) in income_rows {
                match parsed {
                    Ok(record) => records.push(record),
                    Err(error) => refused.push((raw, error)),
                }
            }
            let refused = refused
                .into_iter()
                .map(|(raw, error)| {
                    row_refusal(
                        raw.get().to_owned(),
                        &crate::venue::dispatch::private_failure_problem(
                            crate::venue::dispatch::read_failure(error),
                        )
                        .detail,
                    )
                })
                .collect();
            Reply::GetAccountLedger(v1::GetAccountLedgerResult {
                outcome: Some(v1::get_account_ledger_result::Outcome::Page(
                    v1::AccountLedgerPage {
                        account_scope: r.account_scope.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(observed)),
                        freshness: None,
                        refused_rows: refused,
                    },
                )),
            })
        }
        Call::GetTransferHistory(r) => {
            let transfer = super::execution::TRANSFER_TYPES
                .iter()
                .find(|(_, s, d)| *s as i32 == r.source_wallet && *d as i32 == r.destination_wallet)
                .ok_or_else(|| {
                    unsupported(call, "only same-account Spot/USD-M directions are admitted")
                })?;
            let mut w = window!(r);
            w.limit = w.limit.min(100);
            w.range(call, 7 * DAY_MS, None, observed)?;
            if w.start
                < super::history::months_before(observed, 6).map_err(DispatchFailure::Ambiguous)?
            {
                return Err(unsupported(
                    call,
                    "universal-transfer history precedes Binance's six-month retention",
                ));
            }
            let page = w.cursor.max(1);
            let params = vec![
                ("type".into(), transfer.0.into()),
                ("startTime".into(), w.start.to_string()),
                ("endTime".into(), (w.end - 1).to_string()),
                ("current".into(), page.to_string()),
                ("size".into(), w.limit.to_string()),
            ];
            let body = read(client, account, Endpoint::UniversalTransfer, params).await?;
            let root: Row = json(&body)?;
            let total =
                u64::try_from(integer(&root, "total")?).map_err(|_| decode_error(None, None))?;
            let rows: Vec<Box<RawValue>> = root
                .get("rows")
                .map(|v| json(v.get().as_bytes()))
                .transpose()?
                .unwrap_or_default();
            if rows.len() > w.limit as usize {
                return Err(decode_error(None, None));
            }
            let mut records = Vec::new();
            let mut refused = Vec::new();
            for raw in &rows {
                let parsed = (|| {
                    let row: Row = json(raw.get().as_bytes())?;
                    if text(&row, "type")? != transfer.0 {
                        return Err(decode_error(None, None));
                    }
                    let t = integer(&row, "timestamp")?;
                    if !(w.start..w.end).contains(&t) {
                        return Err(decode_error(None, None));
                    }
                    let asset = text(&row, "asset")?;
                    if r.asset.as_ref().is_some_and(|a| a != &asset) {
                        return Ok(None);
                    }
                    let status = match text(&row, "status")?.as_str() {
                        "CONFIRMED" => v1::TransferStatus::Completed,
                        "FAILED" => v1::TransferStatus::Failed,
                        "PENDING" => v1::TransferStatus::Pending,
                        _ => return Err(decode_error(None, None)),
                    };
                    let record = v1::TransferRecord {
                        account: r.account.clone(),
                        source_wallet: r.source_wallet,
                        destination_wallet: r.destination_wallet,
                        asset,
                        amount: Some(decimal(&row, "amount")?),
                        exchange_transfer_id: Some(id(&row, "tranId")?),
                        status: Some(status as i32),
                        update_time: Some(source_timestamp_ms(t)),
                        mutation: None,
                        namespace: None,
                    };
                    record
                        .validate_contract()
                        .map_err(|e| decode_error(None, Some(&e)))?;
                    Ok(Some(record))
                })();
                match parsed {
                    Ok(Some(record)) => records.push(record),
                    Ok(None) => {}
                    Err(e) => refused.push(row_refusal(
                        raw.get().to_owned(),
                        &crate::venue::dispatch::private_failure_problem(
                            crate::venue::dispatch::read_failure(e),
                        )
                        .detail,
                    )),
                }
            }
            records.sort_by(|a, b| {
                a.update_time
                    .as_ref()
                    .map(|t| t.epoch_value)
                    .cmp(&b.update_time.as_ref().map(|t| t.epoch_value))
                    .then_with(|| a.exchange_transfer_id.cmp(&b.exchange_transfer_id))
            });
            let continuation = if page
                .checked_mul(u64::from(w.limit))
                .ok_or_else(|| decode_error(None, None))?
                < total
            {
                if rows.is_empty() {
                    return Err(decode_error(None, None));
                }
                Some(
                    w.next(
                        page.checked_add(1)
                            .ok_or_else(|| decode_error(None, None))?,
                    )?,
                )
            } else {
                None
            };
            Reply::GetTransferHistory(v1::GetTransferHistoryResult {
                outcome: Some(v1::get_transfer_history_result::Outcome::Page(
                    v1::TransferHistoryPage {
                        account: r.account.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(observed)),
                        freshness: None,
                        refused_rows: refused,
                    },
                )),
            })
        }
        Call::GetConditionalOrders(r) => {
            let scope = required(r.account_scope.as_ref())?;
            let spot = scope.wallet == v1::WalletKind::Spot as i32;
            let instrument = required(r.instrument.as_ref())?;
            let mut w = window!(r);
            w.limit = w.limit.min(1000);
            w.range(
                call,
                if spot { DAY_MS } else { 7 * DAY_MS },
                (!spot).then_some(90 * DAY_MS),
                observed,
            )?;
            let mut params = w.parameters();
            if spot {
                if w.cursor > 0 {
                    params.retain(|(k, _)| k != "startTime" && k != "endTime");
                    params.push(("fromId".into(), w.cursor.to_string()));
                }
            } else {
                params.push(("symbol".into(), instrument.venue_symbol.clone()));
                params.push(("algoId".into(), w.cursor.to_string()));
            }
            let body = read(
                client,
                account,
                if spot {
                    Endpoint::SpotAllOrderLists
                } else {
                    Endpoint::FuturesAllAlgoOrders
                },
                params,
            )
            .await?;
            let rows: Vec<Box<RawValue>> = json(&body)?;
            if rows.len() > w.limit as usize {
                return Err(decode_error(None, None));
            }
            let mut records = Vec::new();
            let mut refused = Vec::new();
            let mut last = w.cursor;
            for raw in &rows {
                let row: Row = json(raw.get().as_bytes())?;
                let native_id =
                    u64::try_from(integer(&row, if spot { "orderListId" } else { "algoId" })?)
                        .map_err(|_| decode_error(None, None))?;
                if native_id < last {
                    return Err(decode_error(None, None));
                }
                last = native_id;
                let source = integer(
                    &row,
                    if spot {
                        "transactionTime"
                    } else {
                        "createTime"
                    },
                )?;
                if source >= w.end {
                    continue;
                }
                if source < w.start {
                    continue;
                }
                if text(&row, "symbol")? != instrument.venue_symbol {
                    if spot {
                        continue;
                    }
                    return Err(decode_error(None, None));
                }
                match super::order_commands::conditional_record(
                    scope,
                    instrument,
                    raw.get().as_bytes(),
                    observed,
                    spot,
                ) {
                    Ok(record) => records.push(record),
                    Err(e) => refused.push(row_refusal(
                        raw.get().to_owned(),
                        &crate::venue::dispatch::private_failure_problem(
                            crate::venue::dispatch::read_failure(e),
                        )
                        .detail,
                    )),
                }
            }
            let continuation = if rows.len() == w.limit as usize {
                Some(
                    w.next(
                        last.checked_add(1)
                            .ok_or_else(|| decode_error(None, None))?,
                    )?,
                )
            } else {
                None
            };
            Reply::GetConditionalOrders(v1::GetConditionalOrdersResult {
                outcome: Some(v1::get_conditional_orders_result::Outcome::Page(
                    v1::ConditionalOrderPage {
                        account_scope: r.account_scope.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(observed)),
                        freshness: None,
                        refused_rows: refused,
                    },
                )),
            })
        }
        Call::GetApiKeyInformation(r) => {
            if r.credential_generation.is_some() {
                return Err(unsupported(
                    call,
                    "the native key read states no EXI credential generation;
 query the currently served key without a generation selector",
                ));
            }
            let body = read(client, account, Endpoint::ApiRestrictions, Vec::new()).await?;
            let row: Row = json(&body)?;
            let mut permissions = Vec::new();
            for (name, permission) in [
                ("enableReading", v1::ApiKeyPermission::Read),
                (
                    "enableSpotAndMarginTrading",
                    v1::ApiKeyPermission::SpotTrade,
                ),
                (
                    "enableSpotAndMarginTrading",
                    v1::ApiKeyPermission::MarginTrade,
                ),
                ("enableFutures", v1::ApiKeyPermission::FuturesTrade),
                ("enableInternalTransfer", v1::ApiKeyPermission::Transfer),
                ("enableWithdrawals", v1::ApiKeyPermission::Withdraw),
            ] {
                if let Some(raw) = row.get(name) {
                    let enabled: bool = serde_json::from_str(raw.get())
                        .map_err(|e| decode_error(None, Some(&e)))?;
                    permissions.push(v1::ApiKeyPermissionObservation {
                        permission: permission as i32,
                        enabled,
                        native_permission: Some(name.into()),
                    });
                }
            }
            Reply::GetApiKeyInformation(v1::GetApiKeyInformationResult {
                outcome: Some(v1::get_api_key_information_result::Outcome::Information(
                    v1::ApiKeyInformation {
                        account: Some(account.clone()),
                        permissions,
                        native_status: None,
                        expires_at: None,
                        observed_at: Some(producer_timestamp_ms(observed)),
                        native_key_id: None,
                    },
                )),
            })
        }
        Call::GetSubAccounts(r) => {
            let page = r
                .continuation
                .as_ref()
                .map(|c| {
                    std::str::from_utf8(&c.native_cursor)
                        .ok()
                        .and_then(|s| s.parse::<u64>().ok())
                        .ok_or_else(|| decode_error(None, None))
                })
                .transpose()?
                .unwrap_or(1);
            let limit = r.page_size.min(200);
            let body = read(
                client,
                account,
                Endpoint::SubAccounts,
                vec![
                    ("page".into(), page.to_string()),
                    ("limit".into(), limit.to_string()),
                ],
            )
            .await?;
            let root: Row = json(&body)?;
            let rows: Vec<Row> = json(token(&root, "subAccounts")?.get().as_bytes())?;
            if rows.len() > limit as usize {
                return Err(decode_error(None, None));
            }
            let count = rows.len();
            let mut records = Vec::new();
            for row in rows {
                if !row.contains_key("uid") {
                    return Err(unsupported(call,"Binance sub-account/list supplies email identities, not the native UID required by this contract;
 email is not substituted for UID"));
                }
                let uid = id(&row, "uid")?;
                if uid == account.account_uid {
                    return Err(decode_error(None, None));
                }
                let frozen: bool = serde_json::from_str(token(&row, "isFreeze")?.get())
                    .map_err(|e| decode_error(None, Some(&e)))?;
                records.push(v1::SubAccountRecord {
                    account: Some(v1::AccountIdentity {
                        venue: account.venue,
                        account_uid: uid,
                    }),
                    native_status: Some(if frozen { "FROZEN" } else { "NOT_FROZEN" }.into()),
                    created_at: Some(source_timestamp_ms(integer(&row, "createTime")?)),
                });
            }
            let continuation = if count == limit as usize {
                Some(v1::SubAccountContinuation {
                    native_cursor: page
                        .checked_add(1)
                        .ok_or_else(|| decode_error(None, None))?
                        .to_string()
                        .into_bytes(),
                    query_fingerprint_sha256: r.query_fingerprint(),
                })
            } else {
                None
            };
            Reply::GetSubAccounts(v1::GetSubAccountsResult {
                outcome: Some(v1::get_sub_accounts_result::Outcome::Page(
                    v1::SubAccountPage {
                        master_account: Some(account.clone()),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(observed)),
                    },
                )),
            })
        }
        Call::GetTransferLimits(r) => {
            if r.source_wallet != v1::WalletKind::Futures as i32
                || r.destination_wallet != v1::WalletKind::Spot as i32
            {
                return Err(unsupported(
                    call,
                    "Binance supplies no admitted universal-transfer limit read for this direction;
 a Spot balance is not a transfer limit",
                ));
            }
            let body = read(client, account, Endpoint::FuturesBalance, Vec::new()).await?;
            let rows: Vec<Row> = json(&body)?;
            let row = rows
                .iter()
                .find(|row| text(row, "asset").is_ok_and(|a| a == r.asset))
                .ok_or_else(|| {
                    unsupported(
                        call,
                        "the requested asset has no native maxWithdrawAmount observation",
                    )
                })?;
            Reply::GetTransferLimits(v1::GetTransferLimitsResult {
                outcome: Some(v1::get_transfer_limits_result::Outcome::Limits(
                    v1::TransferLimits {
                        account: Some(account.clone()),
                        source_wallet: r.source_wallet,
                        destination_wallet: r.destination_wallet,
                        asset: r.asset.clone(),
                        minimum: None,
                        maximum: None,
                        available: Some(decimal(row, "maxWithdrawAmount")?),
                        observed_at: Some(producer_timestamp_ms(observed)),
                    },
                )),
            })
        }
        Call::GetPositionHistory(_) => {
            return Err(unsupported(
                call,
                "the admitted USD-M API has no position-closure history;
 userTrades and income are not position records",
            ))
        }
        _ => return Ok(None),
    };
    Ok(Some(reply))
}
