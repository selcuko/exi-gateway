use exi_contract::{v1, ValidateContract};

use crate::clock::timestamp_scalar;
use crate::venue::dispatch::{naming_instrument, now_ms, row_refusal_for};
use crate::venue::language::{
    invalid_problem, unsupported_failure, CallScope, DispatchFailure, ExecutionCall, ExecutionReply,
};
use crate::venue::RawObject;

use super::execution::{decode_failure, Execution};
use super::protocol::ProtocolError;
use super::rest::{GlobalPlan, SpotPlan};
use super::{catalog, global_execution, global_response, native_orders, protocol, response};

fn failure(error: ProtocolError) -> DispatchFailure {
    decode_failure(error, None)
}

fn unsupported(operation: v1::ExecutionOperation, detail: &str) -> DispatchFailure {
    DispatchFailure::operation(unsupported_failure(operation, detail))
}

pub async fn execute(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
) -> Result<ExecutionReply, DispatchFailure> {
    match call {
        ExecutionCall::GetApiKeyInformation(request) => {
            if request.credential_generation.is_some() {
                return Err(unsupported(v1::ExecutionOperation::ApiKeyInformation,
                    "key information reads the active configured key; this execution client has no generation selection"));
            }
            let row = execution.key_permissions(caller, account).await?;
            let mut permissions = Vec::new();
            for (name, permission) in [
                ("can_view", v1::ApiKeyPermission::Read),
                ("can_trade", v1::ApiKeyPermission::SpotTrade),
                ("can_transfer", v1::ApiKeyPermission::Transfer),
            ] {
                permissions.push(v1::ApiKeyPermissionObservation {
                    permission: permission as i32,
                    enabled: protocol::read(&row, name).map_err(failure)?,
                    native_permission: Some(name.into()),
                });
            }
            Ok(ExecutionReply::GetApiKeyInformation(
                v1::GetApiKeyInformationResult {
                    outcome: Some(v1::get_api_key_information_result::Outcome::Information(
                        v1::ApiKeyInformation {
                            account: request.account.clone(),
                            permissions,
                            observed_at: Some(response::observed(now_ms(None)?)),
                            ..Default::default()
                        },
                    )),
                },
            ))
        }
        ExecutionCall::GetSubAccounts(request) => {
            let mut plan = GlobalPlan::new("private/get_subaccounts");
            plan.parameter("with_portfolio", false).map_err(failure)?;
            plan.parameter("include_isolated", false).map_err(failure)?;
            let body = execution
                .client
                .global(caller, account, &plan, None)
                .await?;
            let envelope: RawObject = protocol::decode(&body).map_err(failure)?;
            let rows: Vec<RawObject> = protocol::read(&envelope, "result").map_err(failure)?;
            // The native endpoint has no cursor. Re-read its complete inventory and
            // carry the last native ID, rather than imposing a list cap.
            let mut records = rows
                .into_iter()
                .filter_map(|row| match protocol::read::<String>(&row, "type") {
                    Ok(kind) if kind == "main" => None,
                    Ok(_) => Some((|| {
                        Ok(v1::SubAccountRecord {
                            account: Some(v1::AccountIdentity {
                                venue: account.venue,
                                account_uid: protocol::integer(&row, "id")?.to_string(),
                            }),
                            native_status: None,
                            created_at: None,
                        })
                    })()),
                    Err(error) => Some(Err(error)),
                })
                .collect::<Result<Vec<_>, ProtocolError>>()
                .map_err(failure)?;
            records.sort_by(|a, b| {
                a.account
                    .as_ref()
                    .expect("decoded account")
                    .account_uid
                    .cmp(&b.account.as_ref().expect("decoded account").account_uid)
            });
            if let Some(c) = &request.continuation {
                let last = std::str::from_utf8(&c.native_cursor)
                    .map_err(|_| failure(ProtocolError::Malformed("sub-account cursor")))?;
                records.retain(|r| {
                    r.account
                        .as_ref()
                        .expect("decoded account")
                        .account_uid
                        .as_str()
                        > last
                });
            }
            let more = records.len() > request.page_size as usize;
            records.truncate(request.page_size as usize);
            let continuation = more.then(|| v1::SubAccountContinuation {
                native_cursor: records
                    .last()
                    .expect("nonempty requested page")
                    .account
                    .as_ref()
                    .expect("decoded account")
                    .account_uid
                    .as_bytes()
                    .to_vec(),
                query_fingerprint_sha256: request.query_fingerprint(),
            });
            Ok(ExecutionReply::GetSubAccounts(v1::GetSubAccountsResult {
                outcome: Some(v1::get_sub_accounts_result::Outcome::Page(
                    v1::SubAccountPage {
                        master_account: request.master_account.clone(),
                        records,
                        continuation,
                        observed_at: Some(response::observed(now_ms(None)?)),
                    },
                )),
            }))
        }
        ExecutionCall::GetOrderHistory(request) => {
            let page = orders(execution, caller, account, request).await?;
            Ok(ExecutionReply::GetOrderHistory(v1::GetOrderHistoryResult {
                outcome: Some(v1::get_order_history_result::Outcome::Page(page)),
            }))
        }
        ExecutionCall::GetConditionalOrders(request) => {
            let query = v1::GetOrderHistoryRequest {
                context: request.context.clone(),
                account_scope: request.account_scope.clone(),
                instrument: request.instrument.clone(),
                start_time: request.start_time.clone(),
                end_time_exclusive: request.end_time_exclusive.clone(),
                page_size: request.page_size,
                continuation: request.continuation.clone(),
                native_kinds: request.native_kinds.clone(),
            };
            let (rows, continuation, observed) = order_rows(
                execution,
                caller,
                account,
                &query,
                request.query_fingerprint(),
            )
            .await?;
            let scope = request.account_scope.as_ref().expect("validated scope");
            let global = scope.wallet == v1::WalletKind::Futures as i32;
            let mut page = v1::ConditionalOrderPage {
                account_scope: request.account_scope.clone(),
                continuation,
                observed_at: Some(response::observed(observed)),
                ..Default::default()
            };
            for row in rows {
                let conditional = native_orders::is_conditional(&row, global).map_err(failure)?;
                if !conditional {
                    continue;
                }
                match native_orders::record(&row, scope, global, observed) {
                    Ok(record) => page.records.push(record),
                    Err(error) => page.refused_rows.push(row_refusal_for(
                        protocol::optional::<String>(&row, "order_id")
                            .map_err(failure)?
                            .unwrap_or_else(|| "conditional".into()),
                        &error,
                    )),
                }
            }
            Ok(ExecutionReply::GetConditionalOrders(
                v1::GetConditionalOrdersResult {
                    outcome: Some(v1::get_conditional_orders_result::Outcome::Page(page)),
                },
            ))
        }
        ExecutionCall::GetAccountLedger(request) => {
            ledger(execution, caller, account, request).await
        }
        _ => unreachable!("dispatched history operation"),
    }
}

async fn orders(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetOrderHistoryRequest,
) -> Result<v1::OrderHistoryPage, DispatchFailure> {
    let (rows, continuation, observed) = order_rows(
        execution,
        caller,
        account,
        request,
        request.query_fingerprint(),
    )
    .await?;
    let scope = request.account_scope.as_ref().expect("validated scope");
    let global = scope.wallet == v1::WalletKind::Futures as i32;
    let uid = if global {
        Some(global_execution::bound_uid(&execution.client, caller, account).await?)
    } else {
        None
    };
    let portfolio = if global {
        None
    } else {
        Some(execution.native_portfolio(caller, account).await?)
    };
    let mut page = v1::OrderHistoryPage {
        account_scope: request.account_scope.clone(),
        continuation,
        observed_at: Some(response::observed(observed)),
        ..Default::default()
    };
    for row in rows {
        let mut refused = None;
        let record = if global {
            global_response::order(
                &row,
                scope,
                uid.as_deref().expect("bound UID"),
                observed,
                &execution.namespaces,
            )
        } else {
            response::order(
                &row,
                scope,
                observed,
                portfolio.as_deref(),
                &execution.namespaces,
                &mut refused,
            )
        };
        match record {
            Ok(record) => page.records.push(record),
            Err(error) => page.refused_rows.push(naming_instrument(
                row_refusal_for(
                    protocol::optional::<String>(&row, "order_id")
                        .map_err(failure)?
                        .unwrap_or_else(|| "order".into()),
                    &error,
                ),
                refused.as_ref(),
            )),
        }
    }
    Ok(page)
}

#[derive(serde::Serialize, serde::Deserialize)]
struct OrderCursor {
    source: usize,
    cursor: Option<String>,
}

async fn order_rows(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetOrderHistoryRequest,
    fingerprint: Vec<u8>,
) -> Result<(Vec<RawObject>, Option<v1::PrivateHistoryContinuation>, i64), DispatchFailure> {
    let scope = request.account_scope.as_ref().expect("validated scope");
    let global = scope.wallet == v1::WalletKind::Futures as i32;
    let mut state = request
        .continuation
        .as_ref()
        .map(|c| protocol::decode(&c.native_cursor))
        .transpose()
        .map_err(failure)?
        .unwrap_or(OrderCursor {
            source: 0,
            cursor: None,
        });
    let sources = if global {
        2
    } else {
        super::execution::PLACEMENT_SOURCES.len()
    };
    if state.source >= sources {
        return Err(DispatchFailure::operation(
            crate::venue::language::terminal_failure(invalid_problem(
                "the supplied order cursor names no native history source",
            )),
        ));
    }
    let instrument = request
        .instrument
        .as_ref()
        .map(|i| {
            catalog::by_canonical(
                if global {
                    v1::MarketType::Futures
                } else {
                    v1::MarketType::Spot
                },
                &i.venue_symbol,
            )
        })
        .transpose()
        .map_err(failure)?;
    let (rows, next) = if global {
        // Historical indexing excludes the recent tail; read both native stores.
        let mut plan = GlobalPlan::new(if instrument.is_some() {
            "private/get_order_history_by_instrument"
        } else {
            "private/get_order_history_by_currency"
        });
        if let Some(i) = &instrument {
            plan.parameter("instrument_name", &i.native)
                .map_err(failure)?;
        } else {
            plan.parameter("currency", "USDC").map_err(failure)?;
            plan.parameter("kind", "future").map_err(failure)?;
        }
        plan.parameter("count", request.page_size)
            .map_err(failure)?;
        plan.parameter("include_old", true).map_err(failure)?;
        plan.parameter("include_unfilled", true).map_err(failure)?;
        plan.parameter("historical", state.source == 0)
            .map_err(failure)?;
        plan.parameter("with_continuation", true).map_err(failure)?;
        if let Some(cursor) = &state.cursor {
            plan.parameter("continuation", cursor).map_err(failure)?;
        }
        let result = global_response::result(
            &execution
                .client
                .global(caller, account, &plan, None)
                .await?,
        )
        .map_err(failure)?;
        (
            protocol::read::<Vec<RawObject>>(&result, "orders").map_err(failure)?,
            protocol::optional::<String>(&result, "continuation")
                .map_err(failure)?
                .filter(|s| !s.is_empty()),
        )
    } else {
        let mut plan = SpotPlan::get("/api/v3/brokerage/orders/historical/batch");
        plan.query.extend([
            ("product_type".into(), "SPOT".into()),
            ("limit".into(), request.page_size.to_string()),
            (
                "order_placement_source".into(),
                super::execution::PLACEMENT_SOURCES[state.source].into(),
            ),
            (
                "start_date".into(),
                rfc3339(request.start_time.as_ref().expect("validated start"))?,
            ),
            (
                "end_date".into(),
                rfc3339(request.end_time_exclusive.as_ref().expect("validated end"))?,
            ),
        ]);
        if let Some(i) = &instrument {
            plan.query.push(("product_ids".into(), i.native.clone()));
        }
        if let Some(cursor) = &state.cursor {
            plan.query.push(("cursor".into(), cursor.clone()));
        }
        let envelope: RawObject =
            protocol::decode(&execution.client.spot(caller, account, &plan, None).await?)
                .map_err(failure)?;
        let more: bool = protocol::read(&envelope, "has_next").map_err(failure)?;
        let next: Option<String> = protocol::optional(&envelope, "cursor").map_err(failure)?;
        if more && next.as_ref().is_none_or(String::is_empty) {
            return Err(failure(ProtocolError::Malformed(
                "order page has no advancing cursor",
            )));
        }
        (
            protocol::read(&envelope, "orders").map_err(failure)?,
            if more { next } else { None },
        )
    };
    if next.is_some() && next == state.cursor {
        return Err(failure(ProtocolError::Malformed(
            "order-history cursor repeated",
        )));
    }
    state.cursor = next;
    if state.cursor.is_none() {
        state.source += 1;
    }
    let continuation = if state.source < sources {
        Some(v1::PrivateHistoryContinuation {
            start_time: request.start_time.clone(),
            end_time_exclusive: request.end_time_exclusive.clone(),
            query_fingerprint_sha256: fingerprint,
            native_cursor: serde_json::to_vec(&state)
                .map_err(|_| failure(ProtocolError::Malformed("order cursor")))?,
            boundary_native_ids: Vec::new(),
        })
    } else {
        None
    };
    let mut selected = Vec::new();
    let context = request.context.as_ref().expect("validated context");
    let uid = if global {
        Some(global_execution::bound_uid(&execution.client, caller, account).await?)
    } else {
        None
    };
    let portfolio = if global {
        None
    } else {
        Some(execution.native_portfolio(caller, account).await?)
    };
    for row in rows {
        if let Some(uid) = &uid {
            global_response::check_account(&row, uid).map_err(failure)?;
        }
        if let Some(portfolio) = &portfolio {
            response::check_portfolio(&row, Some(portfolio)).map_err(failure)?;
        }
        let time = if global {
            protocol::timestamp_ms(
                protocol::integer(&row, "creation_timestamp").map_err(failure)?,
                v1::TimestampKind::SourceEvent,
            )
        } else {
            protocol::rfc3339(
                &protocol::read::<String>(&row, "created_time").map_err(failure)?,
                v1::TimestampKind::SourceEvent,
            )
            .map_err(failure)?
        };
        if !(timestamp_scalar(request.start_time.as_ref().expect("validated start"))
            ..timestamp_scalar(request.end_time_exclusive.as_ref().expect("validated end")))
            .contains(&timestamp_scalar(&time))
        {
            continue;
        }
        if let Some(i) = &instrument {
            let native: String = protocol::read(
                &row,
                if global {
                    "instrument_name"
                } else {
                    "product_id"
                },
            )
            .map_err(failure)?;
            if native != i.native {
                continue;
            }
        }
        let label: Option<String> =
            protocol::optional(&row, if global { "label" } else { "client_order_id" })
                .map_err(failure)?;
        if !context.whole_account
            && !label.as_deref().is_some_and(|s| {
                context.namespace.as_deref().is_some_and(|ns| {
                    execution.namespaces.owner(v1::ExiVenue::Coinbase as i32, s) == ns
                })
            })
        {
            continue;
        }
        let kind: String = protocol::read(&row, "order_type").map_err(failure)?;
        if !request.native_kinds.is_empty() && !request.native_kinds.contains(&kind) {
            continue;
        }
        selected.push(row);
    }
    Ok((selected, continuation, now_ms(None)?))
}

fn rfc3339(time: &v1::Timestamp) -> Result<String, DispatchFailure> {
    time::OffsetDateTime::from_unix_timestamp_nanos(timestamp_scalar(time))
        .map_err(|_| failure(ProtocolError::Malformed("history date")))?
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|_| failure(ProtocolError::Malformed("history date")))
}

#[derive(serde::Serialize, serde::Deserialize)]
struct LedgerCursor {
    currencies: Vec<String>,
    currency_index: usize,
    continuation: Option<i64>,
}

async fn ledger(
    execution: &Execution,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    request: &v1::GetAccountLedgerRequest,
) -> Result<ExecutionReply, DispatchFailure> {
    let scope = request.account_scope.as_ref().expect("validated scope");
    if !request
        .context
        .as_ref()
        .expect("validated context")
        .whole_account
    {
        return Err(unsupported(
            v1::ExecutionOperation::AccountLedger,
            "gateway ledger movements require whole_account; they carry no namespace",
        ));
    }
    if scope.wallet != v1::WalletKind::Futures as i32 {
        return Err(unsupported(v1::ExecutionOperation::AccountLedger,
            "Advanced Trade publishes accounts and fills, not a broad account ledger; Coinbase App is a separate lane"));
    }
    let uid = global_execution::bound_uid(&execution.client, caller, account).await?;
    let mut state: LedgerCursor = if let Some(c) = &request.continuation {
        protocol::decode(&c.native_cursor).map_err(failure)?
    } else {
        let summaries = global_execution::summaries(&execution.client, caller, account).await?;
        let rows: Vec<RawObject> = protocol::read(&summaries, "summaries").map_err(failure)?;
        LedgerCursor {
            currencies: rows
                .iter()
                .map(|row| protocol::read::<String>(row, "currency"))
                .collect::<Result<Vec<_>, _>>()
                .map_err(failure)?,
            currency_index: 0,
            continuation: None,
        }
    };
    let currency = state
        .currencies
        .get(state.currency_index)
        .ok_or_else(|| {
            unsupported(
                v1::ExecutionOperation::AccountLedger,
                "the supplied cursor or account summaries name no ledger currency",
            )
        })?
        .clone();
    let mut plan = GlobalPlan::new("private/get_transaction_log");
    plan.parameter("currency", &currency).map_err(failure)?;
    plan.parameter("count", request.page_size.min(250))
        .map_err(failure)?;
    plan.parameter(
        "start_timestamp",
        timestamp_scalar(request.start_time.as_ref().expect("validated start"))
            .div_euclid(1_000_000),
    )
    .map_err(failure)?;
    plan.parameter(
        "end_timestamp",
        crate::venue::historical::contract_timestamp_ceil_ms(
            request.end_time_exclusive.as_ref().expect("validated end"),
        )
        .map_err(|_| failure(ProtocolError::Malformed("ledger end time")))?
            - 1,
    )
    .map_err(failure)?;
    if let Some(id) = state.continuation {
        plan.parameter("continuation", id).map_err(failure)?;
    }
    let result = global_response::result(
        &execution
            .client
            .global(caller, account, &plan, None)
            .await?,
    )
    .map_err(failure)?;
    let rows: Vec<RawObject> = protocol::read(&result, "logs").map_err(failure)?;
    let next: Option<i64> = protocol::optional(&result, "continuation").map_err(failure)?;
    if next.is_some() && next == state.continuation {
        return Err(failure(ProtocolError::Malformed("ledger cursor repeated")));
    }
    state.continuation = next;
    if next.is_none() {
        state.currency_index += 1;
    }
    let continuation = if state.currency_index < state.currencies.len() {
        Some(v1::PrivateHistoryContinuation {
            start_time: request.start_time.clone(),
            end_time_exclusive: request.end_time_exclusive.clone(),
            query_fingerprint_sha256: request.query_fingerprint(),
            native_cursor: serde_json::to_vec(&state)
                .map_err(|_| failure(ProtocolError::Malformed("ledger cursor")))?,
            boundary_native_ids: Vec::new(),
        })
    } else {
        None
    };
    let instrument = request
        .instrument
        .as_ref()
        .map(|i| catalog::by_canonical(v1::MarketType::Futures, &i.venue_symbol))
        .transpose()
        .map_err(failure)?;
    let mut page = v1::AccountLedgerPage {
        account_scope: request.account_scope.clone(),
        continuation,
        observed_at: Some(response::observed(now_ms(None)?)),
        ..Default::default()
    };
    for row in rows {
        let id = protocol::integer(&row, "id").map_err(failure)?.to_string();
        if let Some(i) = &instrument {
            if protocol::optional::<String>(&row, "instrument_name")
                .map_err(failure)?
                .as_deref()
                != Some(&i.native)
            {
                continue;
            }
        }
        let kind: String = protocol::read(&row, "type").map_err(failure)?;
        if !request.native_kinds.is_empty() && !request.native_kinds.contains(&kind) {
            continue;
        }
        let decoded = (|| {
            global_response::check_account(&row, &uid)?;
            let time = protocol::timestamp_ms(
                protocol::integer(&row, "timestamp")?,
                v1::TimestampKind::SourceEvent,
            );
            if !(timestamp_scalar(request.start_time.as_ref().expect("validated start"))
                ..timestamp_scalar(request.end_time_exclusive.as_ref().expect("validated end")))
                .contains(&timestamp_scalar(&time))
            {
                return Err(ProtocolError::Malformed(
                    "ledger time outside requested window",
                ));
            }
            let asset: String = protocol::read(&row, "currency")?;
            if !asset.eq_ignore_ascii_case(&currency) {
                return Err(ProtocolError::Malformed(
                    "ledger currency differs from its requested scope",
                ));
            }
            let record = v1::AccountLedgerRecord {
                account_scope: request.account_scope.clone(),
                native_id: id.clone(),
                native_kind: kind,
                asset: asset.to_uppercase(),
                signed_amount: Some(protocol::decimal(&row, "change")?),
                source_time: Some(time),
                order_id: protocol::optional(&row, "order_id")?,
                transfer_id: None,
                funding_id: None,
            };
            record.validate_contract()?;
            Ok(record)
        })();
        match decoded {
            Ok(record) => page.records.push(record),
            Err(error) => page.refused_rows.push(row_refusal_for(id, &error)),
        }
    }
    Ok(ExecutionReply::GetAccountLedger(
        v1::GetAccountLedgerResult {
            outcome: Some(v1::get_account_ledger_result::Outcome::Page(page)),
        },
    ))
}
