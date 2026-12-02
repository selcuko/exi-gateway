//! Native account history queries and source-stated records.
use super::execution::{
    metadata, KrakenEndpoint as Endpoint, KrakenExecutionCodecError as Error,
    KrakenHttpMethod as Method,
};
use super::response::{self, KrakenResponseError as DecodeError};
use super::KrakenRestCall;
use crate::clock::timestamp_scalar;
use crate::namespaces::Namespaces;
use crate::venue::dispatch::row_refusal_for;
use crate::venue::language::ExecutionCall;
use exi_contract::{v1, ValidateContract};
use serde_json::Value;

pub(super) struct Query<'a> {
    pub context: &'a v1::ReadContext,
    pub scope: &'a v1::ExecutionAccountScope,
    pub instrument: Option<&'a v1::InstrumentIdentity>,
    pub start: &'a v1::Timestamp,
    pub end: &'a v1::Timestamp,
    pub page_size: u32,
    pub continuation: Option<&'a v1::PrivateHistoryContinuation>,
    pub kinds: &'a [String],
    pub fingerprint: Vec<u8>,
}
impl<'a> Query<'a> {
    pub fn from_call(call: &'a ExecutionCall) -> Self {
        macro_rules! query {
            ($r:expr) => {{
                let r = $r;
                Self {
                    context: r.context.as_ref().expect("validated context"),
                    scope: r.account_scope.as_ref().expect("validated scope"),
                    instrument: r.instrument.as_ref(),
                    start: r.start_time.as_ref().expect("validated start"),
                    end: r.end_time_exclusive.as_ref().expect("validated end"),
                    page_size: r.page_size,
                    continuation: r.continuation.as_ref(),
                    kinds: &r.native_kinds,
                    fingerprint: r.query_fingerprint(),
                }
            }};
        }
        match call {
            ExecutionCall::GetOrderHistory(r) => query!(r),
            ExecutionCall::GetPositionHistory(r) => query!(r),
            ExecutionCall::GetAccountLedger(r) => query!(r),
            ExecutionCall::GetConditionalOrders(r) => query!(r),
            _ => unreachable!("history call"),
        }
    }
    pub fn futures(&self) -> bool {
        self.scope.wallet == v1::WalletKind::Futures as i32
    }
    pub fn contains(&self, time: &v1::Timestamp) -> bool {
        (timestamp_scalar(self.start)..timestamp_scalar(self.end)).contains(&timestamp_scalar(time))
    }
    /// Whether a row belongs to the read's namespace. A row with no client
    /// order id is foreign, as the core attributes it.
    pub fn owns(&self, client: Option<&str>, namespaces: &Namespaces) -> bool {
        self.context.whole_account
            || self.context.namespace.as_deref()
                == Some(
                    namespaces
                        .owner(v1::ExiVenue::Kraken as i32, client.unwrap_or(""))
                        .as_str(),
                )
    }
    pub fn includes_kind(&self, kind: &str) -> bool {
        self.kinds.is_empty() || self.kinds.iter().any(|k| k == kind)
    }
    pub fn next(
        &self,
        cursor: Option<String>,
    ) -> Result<Option<v1::PrivateHistoryContinuation>, DecodeError> {
        cursor
            .filter(|s| !s.is_empty())
            .map(|cursor| {
                if self
                    .continuation
                    .is_some_and(|p| p.native_cursor == cursor.as_bytes())
                {
                    return Err(DecodeError::Unsupported {
                        field: "continuation",
                        value: "native cursor did not advance".to_owned(),
                    });
                }
                Ok(v1::PrivateHistoryContinuation {
                    start_time: Some(self.start.clone()),
                    end_time_exclusive: Some(self.end.clone()),
                    query_fingerprint_sha256: self.fingerprint.clone(),
                    native_cursor: cursor.into_bytes(),
                    boundary_native_ids: vec![],
                })
            })
            .transpose()
    }
}
pub(super) fn plan(call: &ExecutionCall) -> Result<KrakenRestCall, Error> {
    let q = Query::from_call(call);
    plan_query(&q, call.operation())
}

pub(super) fn plan_query(
    q: &Query<'_>,
    operation: v1::ExecutionOperation,
) -> Result<KrakenRestCall, Error> {
    if !matches!(
        q.scope.wallet(),
        v1::WalletKind::Spot | v1::WalletKind::Futures
    ) {
        return Err(Error::WrongScope);
    }
    if matches!(
        operation,
        v1::ExecutionOperation::AccountLedger
            | v1::ExecutionOperation::PositionHistory
            | v1::ExecutionOperation::TransferHistory
    ) && !q.context.whole_account
    {
        return Err(Error::Unsupported(
            "Kraken ledger/position events have no namespace provenance; select whole_account",
        ));
    }
    if !q.futures() && operation == v1::ExecutionOperation::PositionHistory {
        return Err(Error::Unsupported(
            "Kraken Spot has no admitted position-history source for the served Spot wallet",
        ));
    }
    if operation == v1::ExecutionOperation::AccountLedger && q.instrument.is_some() {
        return Err(Error::Unsupported(
            "Kraken asset ledger does not establish an executable-instrument filter",
        ));
    }
    let mut params = if q.futures() {
        vec![
            (
                "since".to_owned(),
                timestamp_scalar(q.start).div_euclid(1_000_000).to_string(),
            ),
            (
                "before".to_owned(),
                (-(-timestamp_scalar(q.end)).div_euclid(1_000_000)).to_string(),
            ),
            ("sort".to_owned(), "asc".to_owned()),
            ("count".to_owned(), q.page_size.to_string()),
        ]
    } else {
        vec![
            (
                "start".to_owned(),
                (timestamp_scalar(q.start) - 1)
                    .div_euclid(1_000_000_000)
                    .to_string(),
            ),
            (
                "end".to_owned(),
                (-(-timestamp_scalar(q.end)).div_euclid(1_000_000_000)).to_string(),
            ),
            ("with_cursor".to_owned(), "true".to_owned()),
        ]
    };
    if let Some(p) = q.continuation.filter(|p| !p.native_cursor.is_empty()) {
        params.push((
            if q.futures() {
                "continuation_token"
            } else {
                "cursor"
            }
            .to_owned(),
            String::from_utf8(p.native_cursor.clone()).map_err(|_| Error::InvalidParameter)?,
        ));
    }
    if q.futures() {
        if let Some(instrument) = q.instrument {
            params.push((
                "tradeable".to_owned(),
                metadata(instrument)?.native_symbol.clone(),
            ));
        }
    } else if matches!(
        operation,
        v1::ExecutionOperation::OrderHistory | v1::ExecutionOperation::ConditionalOrders
    ) {
        params.push(("closetime".to_owned(), "close".to_owned()));
    }
    let endpoint = match (q.futures(), operation) {
        (
            false,
            v1::ExecutionOperation::AccountLedger | v1::ExecutionOperation::TransferHistory,
        ) => Endpoint::SpotLedgers,
        (false, _) => Endpoint::SpotClosedOrders,
        (true, v1::ExecutionOperation::AccountLedger) => {
            // Account log has ID paging rather than opaque continuation tokens.
            params.retain(|(key, _)| key != "continuation_token");
            if let Some(p) = q.continuation.filter(|p| !p.native_cursor.is_empty()) {
                let id = String::from_utf8(p.native_cursor.clone())
                    .map_err(|_| Error::InvalidParameter)?;
                id.parse::<u64>().map_err(|_| Error::InvalidParameter)?;
                params.push(("from".to_owned(), id));
            }
            Endpoint::FuturesAccountLog
        }
        (true, v1::ExecutionOperation::PositionHistory) => Endpoint::FuturesPositionHistory,
        (true, v1::ExecutionOperation::ConditionalOrders) => Endpoint::FuturesTriggers,
        (true, _) => Endpoint::FuturesOrderHistory,
    };
    if operation == v1::ExecutionOperation::TransferHistory {
        params.push(("type".to_owned(), "transfer".to_owned()));
    }
    let cost = if endpoint == Endpoint::FuturesAccountLog {
        match q.page_size {
            1..=25 => 1,
            26..=50 => 2,
            _ => 3,
        }
    } else {
        1
    };
    KrakenRestCall::new(
        endpoint,
        if q.futures() {
            Method::Get
        } else {
            Method::Post
        },
        params,
    )
    .map(|call| {
        if q.futures() {
            call.with_counter_cost(cost)
        } else {
            call
        }
    })
}
pub(super) fn document(body: &[u8], q: &Query<'_>) -> Result<Value, DecodeError> {
    let root = Value::Object(response::root(body)?);
    // The authenticated key pair selects the served account. Kraken's native
    // derivatives UUID is distinct from EXI's configured account UID.
    if q.futures() {
        response::text(response::object(&root, "history")?, "accountUid")?;
    }
    Ok(root)
}
pub(super) fn cursor(
    root: &Value,
    q: &Query<'_>,
) -> Result<Option<v1::PrivateHistoryContinuation>, DecodeError> {
    let native = if q.futures() {
        root.get("continuationToken")
    } else {
        root.get("result")
            .and_then(|r| r.get("cursor"))
            .and_then(|r| r.get("next"))
    };
    q.next(native.and_then(Value::as_str).map(str::to_owned))
}

pub(super) struct SpotHistoryPage<'a> {
    pub rows: Vec<(&'a String, &'a Value)>,
    pub continuation: Option<v1::PrivateHistoryContinuation>,
}

pub(super) fn spot_page<'a>(
    root: &'a Value,
    q: &Query<'_>,
    name: &'static str,
) -> Result<SpotHistoryPage<'a>, DecodeError> {
    let result = response::object(
        root.get("result").ok_or(DecodeError::Missing("result"))?,
        "result",
    )?;
    let mut rows = response::map(result, name)?.iter().filter(|(id, _)| {
        !q.continuation
            .is_some_and(|previous| previous.boundary_native_ids.contains(id))
    });
    let page: Vec<_> = rows.by_ref().take(q.page_size as usize).collect();
    let continuation = if rows.next().is_some() {
        let mut previous =
            q.continuation
                .cloned()
                .unwrap_or_else(|| v1::PrivateHistoryContinuation {
                    start_time: Some(q.start.clone()),
                    end_time_exclusive: Some(q.end.clone()),
                    query_fingerprint_sha256: q.fingerprint.clone(),
                    ..Default::default()
                });
        previous
            .boundary_native_ids
            .extend(page.iter().map(|(id, _)| (*id).clone()));
        Some(previous)
    } else {
        cursor(root, q)?
    };
    Ok(SpotHistoryPage {
        rows: page,
        continuation,
    })
}
pub(super) fn ledger_row(
    q: &Query<'_>,
    id: &str,
    row: &serde_json::Map<String, Value>,
) -> Result<Option<v1::AccountLedgerRecord>, DecodeError> {
    let kind = response::text(row, "type")?;
    let time = response::unix_seconds_value(
        response::field(row, "time")?,
        v1::TimestampKind::SourceEvent,
    )?;
    if !q.contains(&time) || !q.includes_kind(kind) {
        return Ok(None);
    }
    let record = v1::AccountLedgerRecord {
        account_scope: Some(q.scope.clone()),
        native_id: id.to_owned(),
        native_kind: kind.to_owned(),
        asset: response::asset(response::text(row, "asset")?)?,
        signed_amount: Some(response::decimal_field(row, "amount")?),
        source_time: Some(time),
        order_id: None,
        transfer_id: (kind == "transfer")
            .then(|| response::text(row, "refid").map(str::to_owned))
            .transpose()?,
        funding_id: None,
    };
    record.validate_contract()?;
    Ok(Some(record))
}
pub(super) fn position_row(
    q: &Query<'_>,
    element: &serde_json::Map<String, Value>,
    native_account_uid: &str,
) -> Result<Option<v1::PositionHistoryRecord>, DecodeError> {
    let event = response::object(response::field(element, "event")?, "event")?;
    let row = response::object(response::field(event, "PositionUpdate")?, "PositionUpdate")?;
    if response::text(row, "accountUid")? != native_account_uid {
        return Err(DecodeError::IdentityMismatch);
    }
    let (metadata, instrument) =
        response::instrument(v1::MarketType::Futures, response::text(row, "tradeable")?)?;
    let kind = response::text(row, "positionChange")?;
    let time = response::timestamp(
        response::required_i64(element, "timestamp")?,
        v1::TimestampKind::SourceEvent,
    );
    if q.instrument.is_some_and(|expected| expected != &instrument)
        || !q.contains(&time)
        || !q.includes_kind(kind)
    {
        return Ok(None);
    }
    let pnl = response::optional_decimal_field(row, "realizedPnL")?;
    let fee = response::optional_decimal_field(row, "fee")?;
    let record = v1::PositionHistoryRecord {
        account_scope: Some(q.scope.clone()),
        instrument: Some(instrument),
        native_id: response::text(element, "uid")?.to_owned(),
        native_kind: kind.to_owned(),
        source_time: Some(time),
        position: None,
        entry_price: response::optional_decimal_field(row, "oldAverageEntryPrice")?,
        exit_price: response::optional_decimal_field(row, "executionPrice")?,
        quantity: response::optional_decimal_field(row, "executionSize")?.map(|v| {
            v1::HistoricalQuantity {
                value: Some(v),
                unit: v1::HistoricalValueUnit::Contracts as i32,
                asset: None,
            }
        }),
        settlement_asset: pnl.as_ref().map(|_| {
            if metadata.instrument_type == "futures_inverse" {
                metadata.base_asset.clone()
            } else {
                metadata.quote_asset.clone()
            }
        }),
        realized_pnl: pnl,
        fee_asset: fee
            .as_ref()
            .map(|_| response::asset(response::text(row, "feeCurrency")?))
            .transpose()?,
        fee,
    };
    record.validate_contract()?;
    Ok(Some(record))
}
pub(super) fn conditional_row(
    q: &Query<'_>,
    element: &serde_json::Map<String, Value>,
    now: i64,
    native_account_uid: &str,
    namespaces: &Namespaces,
) -> Result<Option<v1::ConditionalOrderRecord>, DecodeError> {
    let event = response::object(response::field(element, "event")?, "event")?;
    if event.len() != 1 {
        return Err(DecodeError::IdentityMismatch);
    }
    let (kind, payload) = event.iter().next().expect("one event");
    let payload = response::object(payload, "trigger event")?;
    let name = match kind.as_str() {
        "OrderTriggerPlaced" | "OrderTriggerCancelled" | "OrderTriggerActivated" => "order",
        "OrderTriggerUpdated" => "newOrderTrigger",
        "OrderTriggerEditRejected" => "oldOrderTrigger",
        _ => {
            return Err(DecodeError::Unsupported {
                field: "trigger event",
                value: kind.clone(),
            })
        }
    };
    let row = response::object(response::field(payload, name)?, "trigger")?;
    if response::text(row, "accountUid")? != native_account_uid {
        return Err(DecodeError::IdentityMismatch);
    }
    let (_, instrument) =
        response::instrument(v1::MarketType::Futures, response::text(row, "tradeable")?)?;
    let time = response::timestamp(
        response::required_i64(element, "timestamp")?,
        v1::TimestampKind::SourceEvent,
    );
    if q.instrument.is_some_and(|i| i != &instrument)
        || !q.contains(&time)
        || !q.includes_kind(kind)
        || !q.owns(response::optional_text(row, "clientId")?, namespaces)
    {
        return Ok(None);
    }
    let record = v1::ConditionalOrderRecord {
        selector: Some(v1::ConditionalOrderSelector {
            account_scope: Some(q.scope.clone()),
            instrument: Some(instrument),
            id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                response::text(row, "uid")?.to_owned(),
            )),
            kind: row
                .get("triggerOptions")
                .and_then(|options| options.get("trailingStopOptions"))
                .filter(|options| options.is_object())
                .map(|_| v1::ConditionalOrderSelectorKind::Trailing as i32),
        }),
        parent_client_conditional_id: response::optional_text(row, "clientId")?.map(str::to_owned),
        specification: None,
        native_status: Some(kind.clone()),
        child_orders: vec![],
        observed_at: Some(crate::venue::dispatch::producer_timestamp_ms(now)),
        source_time: Some(time),
    };
    record.validate_contract()?;
    Ok(Some(record))
}
pub(super) fn row_problem(row: &Value, error: &DecodeError) -> v1::RowRefusal {
    row_refusal_for(row.to_string(), error)
}

pub(super) fn transfer_scope(request: &v1::GetTransferHistoryRequest) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: request.account.clone(),
        wallet: v1::WalletKind::Spot as i32,
    }
}
pub(super) fn transfer_query<'a>(
    request: &'a v1::GetTransferHistoryRequest,
    scope: &'a v1::ExecutionAccountScope,
) -> Query<'a> {
    Query {
        context: request.context.as_ref().expect("validated context"),
        scope,
        instrument: None,
        start: request.start_time.as_ref().expect("validated start"),
        end: request.end_time_exclusive.as_ref().expect("validated end"),
        page_size: request.page_size,
        continuation: request.continuation.as_ref(),
        kinds: &[],
        fingerprint: request.query_fingerprint(),
    }
}
pub(super) fn transfer_plan(
    request: &v1::GetTransferHistoryRequest,
) -> Result<KrakenRestCall, Error> {
    if !matches!(
        (request.source_wallet(), request.destination_wallet()),
        (v1::WalletKind::Spot, v1::WalletKind::Futures)
            | (v1::WalletKind::Futures, v1::WalletKind::Spot)
    ) {
        return Err(Error::Unsupported(
            "Kraken transfer history serves only the configured account's Spot/Futures direction",
        ));
    }
    let scope = transfer_scope(request);
    let q = transfer_query(request, &scope);
    plan_query(&q, v1::ExecutionOperation::TransferHistory)
}
pub(super) fn transfer_history(
    request: &v1::GetTransferHistoryRequest,
    body: &[u8],
    now: i64,
) -> Result<v1::TransferHistoryPage, DecodeError> {
    let scope = transfer_scope(request);
    let q = transfer_query(request, &scope);
    let root = Value::Object(response::root(body)?);
    let page = spot_page(&root, &q, "ledger")?;
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    for (id, value) in page.rows {
        let record = (|| {
            let row = response::object(value, "ledger")?;
            let (source, destination) = match response::text(row, "subtype")? {
                "spottofutures" => (v1::WalletKind::Spot, v1::WalletKind::Futures),
                "spotfromfutures" => (v1::WalletKind::Futures, v1::WalletKind::Spot),
                _ => return Ok(None),
            };
            let asset = response::asset(response::text(row, "asset")?)?;
            let time = response::unix_seconds_value(
                response::field(row, "time")?,
                v1::TimestampKind::SourceTransaction,
            )?;
            if source as i32 != request.source_wallet
                || destination as i32 != request.destination_wallet
                || request.asset.as_ref().is_some_and(|a| a != &asset)
                || !q.contains(&time)
            {
                return Ok(None);
            }
            let signed = response::decimal_field(row, "amount")?;
            let amount = if source == v1::WalletKind::Spot {
                crate::venue::negate_venue_decimal(&signed)?
            } else {
                signed
            };
            let record = v1::TransferRecord {
                account: request.account.clone(),
                source_wallet: source as i32,
                destination_wallet: destination as i32,
                asset,
                amount: Some(amount),
                exchange_transfer_id: Some(response::text(row, "refid")?.to_owned()),
                status: None,
                update_time: Some(time),
                mutation: None,
                namespace: None,
            };
            record.validate_contract()?;
            Ok::<_, DecodeError>(Some(record))
        })();
        match record {
            Ok(Some(record)) => records.push(record),
            Ok(None) => (),
            Err(e) => refused_rows.push(row_refusal_for(
                serde_json::json!({id:value}).to_string(),
                &e,
            )),
        }
    }
    let page = v1::TransferHistoryPage {
        account: request.account.clone(),
        records,
        continuation: page.continuation,
        observed_at: Some(crate::venue::dispatch::producer_timestamp_ms(now)),
        freshness: None,
        refused_rows,
    };
    page.validate_contract()?;
    Ok(page)
}
