//! Bounded account reads; account-wide facts require explicit whole-account scope.
use super::execution::{
    category, read_call, require_compatible_scope, required_instrument, required_scope, text,
    transfer_account_type,
};
use super::response::{
    decimal, i64_stringish, object, optional_decimal, optional_stringish, order_record,
    required_array, result_object, string, stringish, success_document, timestamp, transfer_status,
    transfer_wallet,
};
use super::{
    BybitEndpoint as Endpoint, BybitExecutionCodec as Codec, BybitParameterValue as Parameter,
    BybitResponseDecodeError as DecodeError, BybitRestCall, BybitScheduledRestClient,
};
use crate::venue::add_venue_decimals;
use crate::venue::dispatch::{decode_error, decode_rows, plan_error, producer_timestamp_ms};
use crate::venue::language::{DispatchFailure, ExecutionCall, ExecutionReply};
use exi_contract::{v1, ValidateContract};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

pub(super) const WEEK_MS: i64 = 7 * 24 * 60 * 60 * 1000;
pub fn handles(c: &ExecutionCall) -> bool {
    matches!(
        c,
        ExecutionCall::GetConditionalOrders(_)
            | ExecutionCall::GetOrderHistory(_)
            | ExecutionCall::GetPositionHistory(_)
            | ExecutionCall::GetAccountLedger(_)
            | ExecutionCall::GetTransferHistory(_)
            | ExecutionCall::GetTransferLimits(_)
            | ExecutionCall::GetApiKeyInformation(_)
            | ExecutionCall::GetSubAccounts(_)
            | ExecutionCall::GetExternalTransfers(_)
    )
}
pub fn validate(c: &ExecutionCall) -> Result<(), v1::Problem> {
    if let ExecutionCall::GetExternalTransfers(r) = c {
        return whole(r.context.as_ref()).map_err(|e| super::dispatch::codec_problem(&e));
    }
    plan(c)
        .map(drop)
        .map_err(|e| super::dispatch::codec_problem(&e))
}
fn missing(field: &'static str) -> super::BybitExecutionCodecError {
    super::BybitExecutionCodecError::MissingField(field)
}
fn unsupported(message: &'static str) -> super::BybitExecutionCodecError {
    super::BybitExecutionCodecError::Unsupported(message)
}
fn whole(context: Option<&v1::ReadContext>) -> Result<(), super::BybitExecutionCodecError> {
    if context.is_none_or(|c| !c.whole_account || c.namespace.is_some()) {
        return Err(unsupported("Bybit account histories require whole_account; native rows do not establish namespace ownership"));
    }
    Ok(())
}
fn bounds(
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    next: Option<&v1::PrivateHistoryContinuation>,
) -> Result<(i64, i64), super::BybitExecutionCodecError> {
    let (start, end) = next.map_or((start, end), |n| {
        (n.start_time.as_ref(), n.end_time_exclusive.as_ref())
    });
    let start = crate::venue::historical::contract_timestamp_ceil_ms(
        start.ok_or_else(|| missing("start"))?,
    )
    .map_err(|_| unsupported("invalid start time"))?;
    let end =
        crate::venue::historical::contract_timestamp_ceil_ms(end.ok_or_else(|| missing("end"))?)
            .map_err(|_| unsupported("invalid end time"))?;
    if start >= end {
        return Err(unsupported("empty history window"));
    }
    Ok((start, end))
}
#[allow(clippy::too_many_arguments)]
fn history_plan(
    endpoint: Endpoint,
    context: Option<&v1::ReadContext>,
    scope: Option<&v1::ExecutionAccountScope>,
    instrument: Option<&v1::InstrumentIdentity>,
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    size: u32,
    next: Option<&v1::PrivateHistoryContinuation>,
    kinds: &[String],
    cap: u32,
    filter: &str,
) -> Result<BybitRestCall, super::BybitExecutionCodecError> {
    whole(context)?;
    let scope = required_scope(scope)?;
    let i = required_instrument(instrument)?;
    let market = require_compatible_scope(scope, i)?;
    if size > cap || kinds.len() > 1 {
        return Err(unsupported(
            "Bybit native history page cap or one native filter exceeded",
        ));
    }
    let (start, end) = bounds(start, end, next)?;
    if end - start > WEEK_MS {
        return Err(unsupported(
            "Bybit history window must be at most seven days",
        ));
    }
    let mut p = vec![
        text("category", category(market)),
        text("symbol", &i.venue_symbol),
        text("startTime", &start.to_string()),
        text("endTime", &(end - 1).to_string()),
        ("limit".into(), Parameter::Unsigned(size)),
    ];
    if let Some(next) = next {
        let cursor = std::str::from_utf8(&next.native_cursor)
            .map_err(|_| unsupported("invalid native cursor"))?;
        if !cursor.is_empty() {
            p.push(text("cursor", cursor));
        }
    }
    if let Some(kind) = kinds.first() {
        p.push(text(filter, kind));
    }
    if endpoint == Endpoint::PositionHistory && market != v1::MarketType::Futures {
        return Err(unsupported("Bybit closed PnL requires linear futures"));
    }
    Ok(read_call(endpoint, market, p))
}
fn wallets(
    source: i32,
    destination: i32,
) -> Result<(&'static str, &'static str), super::BybitExecutionCodecError> {
    let source = v1::WalletKind::try_from(source).map_err(|_| unsupported("source wallet"))?;
    let destination =
        v1::WalletKind::try_from(destination).map_err(|_| unsupported("destination wallet"))?;
    let source = transfer_account_type(source).ok_or_else(|| unsupported("source wallet"))?;
    let destination =
        transfer_account_type(destination).ok_or_else(|| unsupported("destination wallet"))?;
    if source == destination {
        return Err(unsupported(
            "Bybit wallets share the same UNIFIED account; no native transfer exists",
        ));
    }
    Ok((source, destination))
}
fn plan(c: &ExecutionCall) -> Result<BybitRestCall, super::BybitExecutionCodecError> {
    match c {
        ExecutionCall::GetOrderHistory(r) => history_plan(
            Endpoint::OrderHistory,
            r.context.as_ref(),
            r.account_scope.as_ref(),
            r.instrument.as_ref(),
            r.start_time.as_ref(),
            r.end_time_exclusive.as_ref(),
            r.page_size,
            r.continuation.as_ref(),
            &r.native_kinds,
            50,
            "orderStatus",
        ),
        ExecutionCall::GetConditionalOrders(r) => {
            if r.native_kinds.iter().any(|k| k != "StopOrder") {
                return Err(unsupported("Bybit linked and position trading-stop forms require a separately selected representation"));
            }
            let mut p = history_plan(
                Endpoint::OrderHistory,
                r.context.as_ref(),
                r.account_scope.as_ref(),
                r.instrument.as_ref(),
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.page_size,
                r.continuation.as_ref(),
                &[],
                50,
                "orderFilter",
            )?;
            let mut params = p.parameters().to_vec();
            params.push(text("orderFilter", "StopOrder"));
            p = BybitRestCall::new(
                p.endpoint(),
                p.method(),
                p.market_type(),
                params,
                p.work_class(),
            );
            Ok(p)
        }
        ExecutionCall::GetPositionHistory(r) => {
            if !r.native_kinds.is_empty() {
                return Err(unsupported(
                    "Bybit closed-pnl does not accept a native-kind filter",
                ));
            }
            history_plan(
                Endpoint::PositionHistory,
                r.context.as_ref(),
                r.account_scope.as_ref(),
                r.instrument.as_ref(),
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.page_size,
                r.continuation.as_ref(),
                &[],
                100,
                "execType",
            )
        }
        ExecutionCall::GetAccountLedger(r) => {
            whole(r.context.as_ref())?;
            let scope = required_scope(r.account_scope.as_ref())?;
            if scope.wallet == v1::WalletKind::Funding as i32 {
                return funding_history_plan(r);
            }
            if r.page_size > 50 || r.native_kinds.len() > 1 {
                return Err(unsupported(
                    "Bybit ledger admits at most 50 rows and one native type",
                ));
            }
            let (start, end) = bounds(
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(),
            )?;
            if end - start > WEEK_MS {
                return Err(unsupported(
                    "Bybit ledger window must be at most seven days",
                ));
            }
            let mut p = vec![
                text("accountType", "UNIFIED"),
                text("startTime", &start.to_string()),
                text("endTime", &(end - 1).to_string()),
                ("limit".into(), Parameter::Unsigned(r.page_size)),
            ];
            if let Some(i) = &r.instrument {
                let market = require_compatible_scope(scope, required_instrument(Some(i))?)?;
                p.push(text("category", category(market)));
            } else if scope.wallet != v1::WalletKind::Unified as i32 {
                p.push(text(
                    "category",
                    category(super::execution::market_for_wallet(scope)?),
                ));
            }
            if let Some(kind) = r.native_kinds.first() {
                p.push(text("type", kind));
            }
            if let Some(n) = &r.continuation {
                p.push(text(
                    "cursor",
                    std::str::from_utf8(&n.native_cursor)
                        .map_err(|_| unsupported("invalid ledger cursor"))?,
                ));
            }
            Ok(read_call(
                Endpoint::AccountTransactionLog,
                v1::MarketType::Spot,
                p,
            ))
        }
        ExecutionCall::GetTransferHistory(r) => {
            whole(r.context.as_ref())?;
            wallets(r.source_wallet, r.destination_wallet)?;
            let (start, end) = bounds(
                r.start_time.as_ref(),
                r.end_time_exclusive.as_ref(),
                r.continuation.as_ref(),
            )?;
            if end - start > WEEK_MS || r.page_size > 50 {
                return Err(unsupported(
                    "Bybit transfers allow seven-day windows and 50 rows",
                ));
            }
            let mut p = vec![
                text("startTime", &start.to_string()),
                text("endTime", &(end - 1).to_string()),
                ("limit".into(), Parameter::Unsigned(r.page_size)),
            ];
            if let Some(asset) = &r.asset {
                p.push(text("coin", asset));
            }
            if let Some(n) = &r.continuation {
                p.push(text(
                    "cursor",
                    std::str::from_utf8(&n.native_cursor)
                        .map_err(|_| unsupported("invalid transfer cursor"))?,
                ));
            }
            Ok(read_call(
                Endpoint::InterTransferList,
                v1::MarketType::Spot,
                p,
            ))
        }
        ExecutionCall::GetTransferLimits(r) => {
            let (source, destination) = wallets(r.source_wallet, r.destination_wallet)?;
            Ok(read_call(
                Endpoint::TransferBalance,
                v1::MarketType::Spot,
                vec![
                    text("accountType", source),
                    text("toAccountType", destination),
                    text("coin", &r.asset),
                ],
            ))
        }
        ExecutionCall::GetApiKeyInformation(r) => {
            if r.credential_generation.is_some() {
                return Err(unsupported("Bybit key inventory selects the active credential; historical generations are not addressable"));
            }
            Codec::get_api_key_information(v1::MarketType::Spot)
        }
        ExecutionCall::GetSubAccounts(r) => {
            let mut p = vec![text("pageSize", &r.page_size.min(100).to_string())];
            if let Some(next) = &r.continuation {
                p.push(text(
                    "nextCursor",
                    std::str::from_utf8(&next.native_cursor)
                        .map_err(|_| unsupported("invalid sub-account cursor"))?,
                ));
            }
            Ok(read_call(Endpoint::SubAccounts, v1::MarketType::Spot, p))
        }
        _ => Err(unsupported("not an account-history call")),
    }
}
fn external_plan(
    endpoint: Endpoint,
    asset: Option<&str>,
    limit: u32,
    cursor: Option<&str>,
) -> BybitRestCall {
    let mut p = vec![("limit".into(), Parameter::Unsigned(limit))];
    if let Some(asset) = asset {
        p.push(text("coin", asset));
    }
    if let Some(cursor) = cursor {
        p.push(text("cursor", cursor));
    }
    if endpoint == Endpoint::WithdrawalHistory {
        p.push(("withdrawType".into(), Parameter::Unsigned(2)));
    }
    read_call(endpoint, v1::MarketType::Spot, p)
}
fn next(
    result: &Map<String, Value>,
    start: i64,
    end: i64,
    fingerprint: Vec<u8>,
    before: Option<&v1::PrivateHistoryContinuation>,
) -> Result<Option<v1::PrivateHistoryContinuation>, DecodeError> {
    let cursor = super::response::next_cursor(result)?.unwrap_or_default();
    if cursor.is_empty() {
        return Ok(None);
    }
    if before.is_some_and(|n| n.native_cursor == cursor.as_bytes()) {
        return Err(DecodeError::Missing("advancing native cursor"));
    }
    Ok(Some(v1::PrivateHistoryContinuation {
        start_time: Some(crate::venue::historical::source_timestamp_ms(start)),
        end_time_exclusive: Some(crate::venue::historical::source_timestamp_ms(end)),
        query_fingerprint_sha256: fingerprint,
        native_cursor: cursor.into_bytes(),
        boundary_native_ids: Vec::new(),
    }))
}
fn check_count(rows: &[Value], size: u32) -> Result<(), DecodeError> {
    if rows.len() > size as usize {
        Err(DecodeError::Missing("native page within requested count"))
    } else {
        Ok(())
    }
}
fn check_time(
    row: &Map<String, Value>,
    field: &'static str,
    start: i64,
    end: i64,
) -> Result<(), DecodeError> {
    let t = i64_stringish(row, field)?;
    if t < start || t >= end {
        return Err(DecodeError::Missing(
            "row inside requested half-open window",
        ));
    }
    Ok(())
}
async fn body(
    s: &BybitScheduledRestClient,
    a: &v1::AccountIdentity,
    p: &BybitRestCall,
) -> Result<Value, DispatchFailure> {
    let raw = s
        .request(a, p)
        .await
        .map_err(|e| super::dispatch::bybit_error(e, None))?;
    success_document(&raw.body).map_err(|e| decode_error(None, Some(&e)))
}
pub(super) async fn native_instrument(
    s: &BybitScheduledRestClient,
    i: &v1::InstrumentIdentity,
) -> Result<Map<String, Value>, DispatchFailure> {
    let plan = Codec::instrument_info(i).map_err(|e| plan_error(e.to_string(), None))?;
    let raw = s
        .public_request(&plan)
        .await
        .map_err(|e| super::dispatch::bybit_error(e, None))?;
    let doc = success_document(&raw.body).map_err(|e| decode_error(None, Some(&e)))?;
    let result = result_object(&doc).map_err(|e| decode_error(None, Some(&e)))?;
    let rows = required_array(result, "list").map_err(|e| decode_error(None, Some(&e)))?;
    if rows.len() != 1 {
        return Err(decode_error(None, None));
    }
    let row = object(&rows[0], "instrument").map_err(|e| decode_error(None, Some(&e)))?;
    if string(row, "symbol").map_err(|e| decode_error(None, Some(&e)))? != i.venue_symbol {
        return Err(decode_error(None, None));
    }
    Ok(row.clone())
}
fn required_history_instrument(c: &ExecutionCall) -> Option<&v1::InstrumentIdentity> {
    match c {
        ExecutionCall::GetOrderHistory(r) => r.instrument.as_ref(),
        ExecutionCall::GetConditionalOrders(r) => r.instrument.as_ref(),
        ExecutionCall::GetPositionHistory(r) => r.instrument.as_ref(),
        ExecutionCall::GetAccountLedger(r) => r.instrument.as_ref(),
        _ => None,
    }
}

pub async fn execute(
    s: &BybitScheduledRestClient,
    account: &v1::AccountIdentity,
    c: &ExecutionCall,
    _request_started_at_ms: i64,
) -> Result<ExecutionReply, DispatchFailure> {
    if let ExecutionCall::GetExternalTransfers(r) = c {
        whole(r.context.as_ref())
            .map_err(|e| super::dispatch::codec_failure(e, c.operation(), None))?;
        return external_history(s, account, r).await;
    }
    let plan = plan(c).map_err(|e| super::dispatch::codec_failure(e, c.operation(), None))?;
    let metadata = if let Some(i) = required_history_instrument(c) {
        Some(native_instrument(s, i).await?)
    } else {
        None
    };
    let doc = body(s, account, &plan).await?;
    let now = crate::clock::epoch_ms_now().map_err(|e| decode_error(None, Some(&e)))?;
    if let ExecutionCall::GetAccountLedger(r) = c {
        if plan.endpoint() == Endpoint::FundingAccountHistory {
            return funding_history_page(r, &doc, now).map_err(|e| decode_error(None, Some(&e)));
        }
    }

    let result = result_object(&doc).map_err(|e| decode_error(None, Some(&e)))?;
    let decoded = (|| -> Result<ExecutionReply, DecodeError> {
        match c {
            ExecutionCall::GetOrderHistory(r) => {
                let (start, end) = bounds(
                    r.start_time.as_ref(),
                    r.end_time_exclusive.as_ref(),
                    r.continuation.as_ref(),
                )
                .map_err(|_| DecodeError::InvalidTimestamp)?;
                let rows = required_array(result, "list")?;
                check_count(rows, r.page_size)?;
                let i = r
                    .instrument
                    .as_ref()
                    .ok_or(DecodeError::Missing("instrument"))?;
                let scope = r
                    .account_scope
                    .as_ref()
                    .ok_or(DecodeError::Missing("scope"))?;
                let mut ids = BTreeSet::new();
                let (records, refused_rows) = decode_rows(rows, |v| {
                    let row = object(v, "order")?;
                    check_time(row, "createdTime", start, end)?;
                    let id = stringish(row, "orderId")?;
                    if !ids.insert(id) {
                        return Err(DecodeError::Missing("unique order identity"));
                    }
                    Ok(Some(order_record(scope, i, row, now)?))
                });
                let continuation = next(
                    result,
                    start,
                    end,
                    r.query_fingerprint(),
                    r.continuation.as_ref(),
                )?;
                Ok(ExecutionReply::GetOrderHistory(v1::GetOrderHistoryResult {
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
                }))
            }
            ExecutionCall::GetConditionalOrders(r) => {
                let (start, end) = bounds(
                    r.start_time.as_ref(),
                    r.end_time_exclusive.as_ref(),
                    r.continuation.as_ref(),
                )
                .map_err(|_| DecodeError::InvalidTimestamp)?;
                let rows = required_array(result, "list")?;
                check_count(rows, r.page_size)?;
                let (records, refused_rows) = decode_rows(rows, |v| {
                    let row = object(v, "conditional order")?;
                    check_time(row, "createdTime", start, end)?;
                    if r.instrument.as_ref().is_none_or(|i| {
                        row.get("symbol").and_then(Value::as_str) != Some(&i.venue_symbol)
                    }) {
                        return Err(DecodeError::Missing("matching conditional symbol"));
                    }
                    Ok(Some(conditional_record(
                        r.account_scope
                            .as_ref()
                            .ok_or(DecodeError::Missing("scope"))?,
                        r.instrument
                            .as_ref()
                            .ok_or(DecodeError::Missing("instrument"))?,
                        row,
                        now,
                    )?))
                });
                Ok(ExecutionReply::GetConditionalOrders(
                    v1::GetConditionalOrdersResult {
                        outcome: Some(v1::get_conditional_orders_result::Outcome::Page(
                            v1::ConditionalOrderPage {
                                account_scope: r.account_scope.clone(),
                                records,
                                continuation: next(
                                    result,
                                    start,
                                    end,
                                    r.query_fingerprint(),
                                    r.continuation.as_ref(),
                                )?,
                                observed_at: Some(producer_timestamp_ms(now)),
                                freshness: None,
                                refused_rows,
                            },
                        )),
                    },
                ))
            }
            ExecutionCall::GetPositionHistory(r) => {
                let (start, end) = bounds(
                    r.start_time.as_ref(),
                    r.end_time_exclusive.as_ref(),
                    r.continuation.as_ref(),
                )
                .map_err(|_| DecodeError::InvalidTimestamp)?;
                let rows = required_array(result, "list")?;
                check_count(rows, r.page_size)?;
                let native = metadata
                    .as_ref()
                    .ok_or(DecodeError::Missing("native instrument"))?;
                let settle = string(native, "settleCoin")?;
                let base = string(native, "baseCoin")?;
                let (records, refused_rows) = decode_rows(rows, |v| {
                    let row = object(v, "position history")?;
                    check_time(row, "updatedTime", start, end)?;
                    if r.instrument.as_ref().is_none_or(|i| {
                        row.get("symbol").and_then(Value::as_str) != Some(&i.venue_symbol)
                    }) {
                        return Err(DecodeError::Missing("matching closure symbol"));
                    }
                    let open = optional_decimal(row, "openFee")?;
                    let close = optional_decimal(row, "closeFee")?;
                    let fee = match (open, close) {
                        (Some(a), Some(b)) => Some(add_venue_decimals(&a, &b)?),
                        _ => None,
                    };
                    let record = v1::PositionHistoryRecord {
                        account_scope: r.account_scope.clone(),
                        instrument: r.instrument.clone(),
                        native_id: stringish(row, "orderId")?,
                        native_kind: string(row, "execType")?.into(),
                        source_time: Some(timestamp(
                            i64_stringish(row, "updatedTime")?,
                            v1::TimestampKind::SourceEvent,
                        )?),
                        position: None,
                        entry_price: optional_decimal(row, "avgEntryPrice")?,
                        exit_price: optional_decimal(row, "avgExitPrice")?,
                        quantity: Some(v1::HistoricalQuantity {
                            value: Some(decimal(row, "closedSize")?),
                            unit: v1::HistoricalValueUnit::BaseAsset as i32,
                            asset: Some(base.into()),
                        }),
                        realized_pnl: optional_decimal(row, "closedPnl")?,
                        settlement_asset: Some(settle.into()),
                        fee,
                        fee_asset: Some(settle.into()),
                    };
                    record.validate_contract()?;
                    Ok(Some(record))
                });
                Ok(ExecutionReply::GetPositionHistory(
                    v1::GetPositionHistoryResult {
                        outcome: Some(v1::get_position_history_result::Outcome::Page(
                            v1::PositionHistoryPage {
                                account_scope: r.account_scope.clone(),
                                records,
                                continuation: next(
                                    result,
                                    start,
                                    end,
                                    r.query_fingerprint(),
                                    r.continuation.as_ref(),
                                )?,
                                observed_at: Some(producer_timestamp_ms(now)),
                                freshness: None,
                                refused_rows,
                            },
                        )),
                    },
                ))
            }
            ExecutionCall::GetAccountLedger(r) => {
                let (start, end) = bounds(
                    r.start_time.as_ref(),
                    r.end_time_exclusive.as_ref(),
                    r.continuation.as_ref(),
                )
                .map_err(|_| DecodeError::InvalidTimestamp)?;
                let rows = required_array(result, "list")?;
                check_count(rows, r.page_size)?;
                let (records, refused_rows) = decode_rows(rows, |v| {
                    let row = object(v, "ledger")?;
                    check_time(row, "transactionTime", start, end)?;
                    if let Some(i) = &r.instrument {
                        if row.get("symbol").and_then(Value::as_str) != Some(&i.venue_symbol) {
                            return Ok(None);
                        }
                    }
                    if row
                        .get("category")
                        .and_then(Value::as_str)
                        .is_some_and(|c| !matches!(c, "" | "spot" | "linear"))
                    {
                        return Err(DecodeError::Missing(
                            "ledger row within the admitted spot/linear account lanes",
                        ));
                    }
                    let record = v1::AccountLedgerRecord {
                        account_scope: r.account_scope.clone(),
                        native_id: stringish(row, "id")?,
                        native_kind: string(row, "type")?.into(),
                        asset: string(row, "currency")?.into(),
                        signed_amount: Some(decimal(row, "change")?),
                        source_time: Some(timestamp(
                            i64_stringish(row, "transactionTime")?,
                            v1::TimestampKind::SourceEvent,
                        )?),
                        order_id: optional_stringish(row, "orderId")?.filter(|v| !v.is_empty()),
                        transfer_id: None,
                        funding_id: None,
                    };
                    record.validate_contract()?;
                    Ok(Some(record))
                });
                Ok(ExecutionReply::GetAccountLedger(
                    v1::GetAccountLedgerResult {
                        outcome: Some(v1::get_account_ledger_result::Outcome::Page(
                            v1::AccountLedgerPage {
                                account_scope: r.account_scope.clone(),
                                records,
                                continuation: next(
                                    result,
                                    start,
                                    end,
                                    r.query_fingerprint(),
                                    r.continuation.as_ref(),
                                )?,
                                observed_at: Some(producer_timestamp_ms(now)),
                                freshness: None,
                                refused_rows,
                            },
                        )),
                    },
                ))
            }
            ExecutionCall::GetTransferHistory(r) => {
                let (start, end) = bounds(
                    r.start_time.as_ref(),
                    r.end_time_exclusive.as_ref(),
                    r.continuation.as_ref(),
                )
                .map_err(|_| DecodeError::InvalidTimestamp)?;
                let rows = required_array(result, "list")?;
                check_count(rows, r.page_size)?;
                let (source, destination) = wallets(r.source_wallet, r.destination_wallet)
                    .map_err(|_| DecodeError::Missing("wallets"))?;
                let (records, refused_rows) = decode_rows(rows, |v| {
                    let row = object(v, "transfer")?;
                    let time = i64_stringish(row, "timestamp")?;
                    if time < start || time >= end {
                        return Ok(None);
                    }
                    if string(row, "fromAccountType")? != source
                        || string(row, "toAccountType")? != destination
                    {
                        return Ok(None);
                    }
                    if r.asset
                        .as_ref()
                        .is_some_and(|a| row.get("coin").and_then(Value::as_str) != Some(a))
                    {
                        return Err(DecodeError::Missing("matching transfer asset"));
                    }
                    let record = v1::TransferRecord {
                        account: r.account.clone(),
                        source_wallet: transfer_wallet(source)? as i32,
                        destination_wallet: transfer_wallet(destination)? as i32,
                        asset: string(row, "coin")?.into(),
                        amount: Some(decimal(row, "amount")?),
                        exchange_transfer_id: Some(stringish(row, "transferId")?),
                        status: transfer_status(string(row, "status")?).map(i32::from),
                        update_time: Some(timestamp(
                            i64_stringish(row, "timestamp")?,
                            v1::TimestampKind::SourceTransaction,
                        )?),
                        mutation: None,
                        namespace: None,
                    };
                    record.validate_contract()?;
                    Ok(Some(record))
                });
                Ok(ExecutionReply::GetTransferHistory(
                    v1::GetTransferHistoryResult {
                        outcome: Some(v1::get_transfer_history_result::Outcome::Page(
                            v1::TransferHistoryPage {
                                account: r.account.clone(),
                                records,
                                continuation: next(
                                    result,
                                    start,
                                    end,
                                    r.query_fingerprint(),
                                    r.continuation.as_ref(),
                                )?,
                                observed_at: Some(producer_timestamp_ms(now)),
                                freshness: None,
                                refused_rows,
                            },
                        )),
                    },
                ))
            }
            ExecutionCall::GetTransferLimits(r) => {
                let (source, _) = wallets(r.source_wallet, r.destination_wallet)
                    .map_err(|_| DecodeError::Missing("wallets"))?;
                if string(result, "accountType")? != source {
                    return Err(DecodeError::Missing("source account type"));
                }
                let balance = object(
                    result
                        .get("balance")
                        .ok_or(DecodeError::Missing("balance"))?,
                    "balance",
                )?;
                if string(balance, "coin")? != r.asset {
                    return Err(DecodeError::Missing("balance asset"));
                }
                let limits = v1::TransferLimits {
                    account: r.account.clone(),
                    source_wallet: r.source_wallet,
                    destination_wallet: r.destination_wallet,
                    asset: r.asset.clone(),
                    available: Some(decimal(balance, "transferBalance")?),
                    observed_at: Some(producer_timestamp_ms(now)),
                    ..Default::default()
                };
                limits.validate_contract()?;
                Ok(ExecutionReply::GetTransferLimits(
                    v1::GetTransferLimitsResult {
                        outcome: Some(v1::get_transfer_limits_result::Outcome::Limits(limits)),
                    },
                ))
            }
            ExecutionCall::GetApiKeyInformation(r) => {
                let statement = super::BybitExecutionResponseDecoder::decode_key_statement(
                    &serde_json::to_vec(&doc)?,
                )?;
                let read_only = result
                    .get("readOnly")
                    .and_then(Value::as_i64)
                    .ok_or(DecodeError::Missing("readOnly"))?;
                let mut permissions = Vec::new();
                if read_only == 1 {
                    permissions.push(v1::ApiKeyPermissionObservation {
                        permission: v1::ApiKeyPermission::Read as i32,
                        enabled: true,
                        native_permission: Some("readOnly=1".into()),
                    });
                }
                for (native, kind) in [
                    ("Spot.SpotTrade", v1::ApiKeyPermission::SpotTrade),
                    ("ContractTrade.Order", v1::ApiKeyPermission::FuturesTrade),
                    ("Wallet.AccountTransfer", v1::ApiKeyPermission::Transfer),
                    ("Wallet.Withdraw", v1::ApiKeyPermission::Withdraw),
                ] {
                    if statement.permissions.iter().any(|p| p == native) {
                        permissions.push(v1::ApiKeyPermissionObservation {
                            permission: kind as i32,
                            enabled: read_only == 0,
                            native_permission: Some(native.into()),
                        });
                    }
                }
                let info = v1::ApiKeyInformation {
                    account: r.account.clone(),
                    permissions,
                    native_status: Some(format!("readOnly={read_only}")),
                    expires_at: statement
                        .expires_at_ms
                        .map(|t| timestamp(t, v1::TimestampKind::SourceEvent))
                        .transpose()?,
                    observed_at: Some(producer_timestamp_ms(now)),
                    native_key_id: Some(stringish(result, "id")?),
                };
                info.validate_contract()?;
                Ok(ExecutionReply::GetApiKeyInformation(
                    v1::GetApiKeyInformationResult {
                        outcome: Some(v1::get_api_key_information_result::Outcome::Information(
                            info,
                        )),
                    },
                ))
            }
            ExecutionCall::GetSubAccounts(r) => {
                let rows = required_array(result, "subMembers")?;
                check_count(rows, r.page_size)?;
                let mut records = Vec::new();
                for row in rows {
                    let row = object(row, "sub-account")?;
                    records.push(v1::SubAccountRecord {
                        account: Some(v1::AccountIdentity {
                            venue: v1::ExiVenue::Bybit as i32,
                            account_uid: stringish(row, "uid")?,
                        }),
                        native_status: Some(stringish(row, "status")?),
                        created_at: None,
                    });
                }
                Ok(ExecutionReply::GetSubAccounts(v1::GetSubAccountsResult {
                    outcome: Some(v1::get_sub_accounts_result::Outcome::Page(
                        v1::SubAccountPage {
                            master_account: r.master_account.clone(),
                            records,
                            continuation: sub_account_continuation(r, result)?,
                            observed_at: Some(producer_timestamp_ms(now)),
                        },
                    )),
                }))
            }
            _ => Err(DecodeError::Missing("account read operation")),
        }
    })();
    decoded.map_err(|e| decode_error(None, Some(&e)))
}
async fn external_history(
    s: &BybitScheduledRestClient,
    account: &v1::AccountIdentity,
    r: &v1::GetExternalTransfersRequest,
) -> Result<ExecutionReply, DispatchFailure> {
    let mut transfers = Vec::new();
    let mut refused_rows = Vec::new();
    for (endpoint, kind, internal) in [
        (
            Endpoint::DepositHistory,
            v1::ExternalTransferKind::Deposit,
            false,
        ),
        (
            Endpoint::InternalDepositHistory,
            v1::ExternalTransferKind::Deposit,
            true,
        ),
        (
            Endpoint::WithdrawalHistory,
            v1::ExternalTransferKind::Withdrawal,
            false,
        ),
    ] {
        if r.kind.is_some_and(|selected| selected != kind as i32) {
            continue;
        }
        for asset in r
            .assets
            .iter()
            .map(|a| Some(a.as_str()))
            .chain(r.assets.is_empty().then_some(None))
        {
            let mut remaining = r.limit;
            let mut cursor = None;
            loop {
                let limit = remaining.min(50);
                let plan = external_plan(endpoint, asset, limit, cursor.as_deref());
                let document = body(s, account, &plan).await?;
                let result = result_object(&document).map_err(|e| decode_error(None, Some(&e)))?;
                let rows =
                    required_array(result, "rows").map_err(|e| decode_error(None, Some(&e)))?;
                check_count(rows, limit).map_err(|e| decode_error(None, Some(&e)))?;
                let (records, refusals) = decode_rows(rows, |v| {
                    Ok::<_, DecodeError>(Some(external_record(
                        r,
                        object(v, "external transfer")?,
                        kind,
                        internal,
                    )?))
                });
                transfers.extend(records);
                refused_rows.extend(refusals);
                remaining -= rows.len() as u32;
                cursor = super::response::next_cursor(result)
                    .map_err(|e| decode_error(None, Some(&e)))?;
                if remaining == 0 || cursor.as_ref().is_none_or(|c| c.is_empty()) {
                    break;
                }
            }
        }
    }
    Ok(ExecutionReply::GetExternalTransfers(
        v1::GetExternalTransfersResult {
            outcome: Some(v1::get_external_transfers_result::Outcome::Batch(
                v1::ExternalTransferBatch {
                    account: r.account.clone(),
                    transfers,
                    refused_rows,
                },
            )),
        },
    ))
}
pub(super) fn conditional_record(
    scope: &v1::ExecutionAccountScope,
    i: &v1::InstrumentIdentity,
    row: &Map<String, Value>,
    now: i64,
) -> Result<v1::ConditionalOrderRecord, DecodeError> {
    let id = stringish(row, "orderId")?;
    let status = string(row, "orderStatus")?;
    let parent_client_conditional_id =
        optional_stringish(row, "orderLinkId")?.filter(|s| !s.is_empty());
    let child_orders = if matches!(
        status,
        "Triggered" | "New" | "PartiallyFilled" | "Filled" | "PartiallyFilledCanceled"
    ) || (status == "Cancelled"
        && crate::venue::compare_venue_decimals(
            &decimal(row, "cumExecQty")?,
            &crate::venue::parse_venue_decimal(b"0")?,
        )?
        .is_gt())
    {
        vec![v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(i.clone()),
            client_order_id: parent_client_conditional_id.clone(),
            exchange_order_id: Some(id.clone()),
        }]
    } else {
        Vec::new()
    };
    let record = v1::ConditionalOrderRecord {
        parent_client_conditional_id,
        selector: Some(v1::ConditionalOrderSelector {
            kind: None,
            account_scope: Some(scope.clone()),
            instrument: Some(i.clone()),
            id: Some(v1::conditional_order_selector::Id::NativeConditionalId(id)),
        }),
        specification: None,
        native_status: Some(status.into()),
        child_orders,
        observed_at: Some(producer_timestamp_ms(now)),
        source_time: Some(timestamp(
            i64_stringish(row, "updatedTime")?,
            v1::TimestampKind::SourceEvent,
        )?),
    };
    record.validate_contract()?;
    Ok(record)
}
fn external_record(
    r: &v1::GetExternalTransfersRequest,
    row: &Map<String, Value>,
    kind: v1::ExternalTransferKind,
    internal: bool,
) -> Result<v1::ExternalTransferRecord, DecodeError> {
    let deposit = kind == v1::ExternalTransferKind::Deposit;
    let status = stringish(row, "status")?;
    let mapped = if internal {
        match status.as_str() {
            "1" => Some(v1::ExternalTransferStatus::Pending),
            "2" => Some(v1::ExternalTransferStatus::Completed),
            "3" => Some(v1::ExternalTransferStatus::Failed),
            _ => None,
        }
    } else if deposit {
        match status.as_str() {
            "3" => Some(v1::ExternalTransferStatus::Completed),
            "0" | "1" | "2" => Some(v1::ExternalTransferStatus::Pending),
            _ => None,
        }
    } else {
        match status.as_str() {
            "success" => Some(v1::ExternalTransferStatus::Completed),
            "CancelByUser" => Some(v1::ExternalTransferStatus::Canceled),
            "Reject" | "Fail" => Some(v1::ExternalTransferStatus::Failed),
            _ => None,
        }
    };
    let t = if internal {
        "createdTime"
    } else if deposit {
        "successAt"
    } else {
        "updateTime"
    };
    let fee = optional_decimal(row, if deposit { "depositFee" } else { "withdrawFee" })?;
    let asset = string(row, "coin")?.to_owned();
    if !r.assets.is_empty() && !r.assets.contains(&asset) {
        return Err(DecodeError::Missing("matching external asset"));
    }
    let record = v1::ExternalTransferRecord {
        account: r.account.clone(),
        kind: kind as i32,
        asset: asset.clone(),
        amount: Some(decimal(row, "amount")?),
        status: mapped.map(i32::from),
        source_status: status,
        transaction_id: optional_stringish(row, "txID")?.filter(|v| !v.is_empty()),
        network: if internal {
            None
        } else {
            optional_stringish(row, "chain")?.filter(|v| !v.is_empty())
        },
        address: optional_stringish(row, if internal { "address" } else { "toAddress" })?
            .filter(|v| !v.is_empty()),
        update_time: Some(v1::Timestamp {
            epoch_value: i64_stringish(row, t)?,
            unit: if internal {
                v1::TimeUnit::Seconds
            } else {
                v1::TimeUnit::Milliseconds
            } as i32,
            kind: v1::TimestampKind::SourceTransaction as i32,
        }),
        exchange_transfer_id: optional_stringish(row, if deposit { "id" } else { "withdrawId" })?
            .filter(|v| !v.is_empty()),
        fee_asset: fee.as_ref().map(|_| asset),
        fee,
        namespace: None,
    };
    record.validate_contract()?;
    Ok(record)
}

fn sub_account_continuation(
    r: &v1::GetSubAccountsRequest,
    result: &Map<String, Value>,
) -> Result<Option<v1::SubAccountContinuation>, DecodeError> {
    let cursor = stringish(result, "nextCursor")?;
    if cursor == "0" || cursor.is_empty() {
        return Ok(None);
    }
    if r.continuation
        .as_ref()
        .is_some_and(|n| n.native_cursor == cursor.as_bytes())
    {
        return Err(DecodeError::Missing("advancing sub-account cursor"));
    }
    Ok(Some(v1::SubAccountContinuation {
        native_cursor: cursor.into_bytes(),
        query_fingerprint_sha256: r.query_fingerprint(),
    }))
}

fn funding_history_plan(
    r: &v1::GetAccountLedgerRequest,
) -> Result<BybitRestCall, super::BybitExecutionCodecError> {
    if r.instrument.is_some() || r.page_size > 100 {
        return Err(unsupported(
            "Bybit funding ledger has no instrument scope and allows at most 100 rows",
        ));
    }
    let (start, end) = bounds(
        r.start_time.as_ref(),
        r.end_time_exclusive.as_ref(),
        r.continuation.as_ref(),
    )?;
    if end - start > WEEK_MS {
        return Err(unsupported(
            "Bybit funding ledger permits at most seven days",
        ));
    }
    let from = start.div_euclid(1000) + i64::from(start.rem_euclid(1000) != 0);
    let to = (end - 1).div_euclid(1000);
    if from > to {
        return Err(unsupported(
            "the requested funding-ledger window contains no native second-resolution time",
        ));
    }
    let mut p = vec![
        text("createTimeFrom", &from.to_string()),
        text("createTimeTo", &to.to_string()),
        text("limit", &r.page_size.to_string()),
    ];
    if let Some(n) = &r.continuation {
        p.push(text(
            "cursor",
            std::str::from_utf8(&n.native_cursor)
                .map_err(|_| unsupported("invalid funding ledger cursor"))?,
        ));
    }
    Ok(read_call(
        Endpoint::FundingAccountHistory,
        v1::MarketType::Spot,
        p,
    ))
}
fn funding_history_page(
    r: &v1::GetAccountLedgerRequest,
    document: &Value,
    now: i64,
) -> Result<ExecutionReply, DecodeError> {
    let result = result_object(document)?;
    let rows = required_array(result, "list")?;
    check_count(rows, r.page_size)?;
    let (start, end) = bounds(
        r.start_time.as_ref(),
        r.end_time_exclusive.as_ref(),
        r.continuation.as_ref(),
    )
    .map_err(|_| DecodeError::InvalidTimestamp)?;
    let mut ids = BTreeSet::new();
    let (records, refused_rows) = decode_rows(rows, |value| {
        let row = object(value, "funding ledger")?;
        let time = i64_stringish(row, "createTime")?
            .checked_mul(1000)
            .ok_or(DecodeError::InvalidTimestamp)?;
        if time < start || time >= end {
            return Ok(None);
        }
        let kind = string(row, "showBusiTypeEn")?;
        if !r.native_kinds.is_empty() && !r.native_kinds.iter().any(|k| k == kind) {
            return Ok(None);
        }
        let id = stringish(row, "currcCursor")?;
        if !ids.insert(id.clone()) {
            return Err(DecodeError::Missing("unique funding ledger identity"));
        }
        let amount = decimal(row, "txnAmt")?;
        if crate::venue::compare_venue_decimals(&amount, &crate::venue::parse_venue_decimal(b"0")?)?
            .is_lt()
        {
            return Err(DecodeError::Missing(
                "nonnegative amount with native direction",
            ));
        }
        let signed_amount = match string(row, "ioDirection")? {
            "I" => amount,
            "O" => crate::venue::negate_venue_decimal(&amount)?,
            _ => return Err(DecodeError::Missing("native funding ledger direction")),
        };
        let record = v1::AccountLedgerRecord {
            account_scope: r.account_scope.clone(),
            native_id: id,
            native_kind: kind.into(),
            asset: string(row, "currency")?.into(),
            signed_amount: Some(signed_amount),
            source_time: Some(timestamp(time, v1::TimestampKind::SourceEvent)?),
            order_id: None,
            transfer_id: None,
            funding_id: None,
        };
        record.validate_contract()?;
        Ok(Some(record))
    });
    let page = v1::AccountLedgerPage {
        account_scope: r.account_scope.clone(),
        records,
        continuation: next(
            result,
            start,
            end,
            r.query_fingerprint(),
            r.continuation.as_ref(),
        )?,
        observed_at: Some(producer_timestamp_ms(now)),
        freshness: None,
        refused_rows,
    };
    Ok(ExecutionReply::GetAccountLedger(
        v1::GetAccountLedgerResult {
            outcome: Some(v1::get_account_ledger_result::Outcome::Page(page)),
        },
    ))
}
