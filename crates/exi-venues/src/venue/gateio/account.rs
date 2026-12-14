use super::execution::{failed, Execution};
use super::protocol::{self as p, Error};
use super::response as r;
use super::rest::Plan;
use crate::venue::dispatch;
use crate::venue::language::{CallScope, DispatchFailure, ExecutionReply, MutationDispatch};
use crate::venue::RawObject;
use exi_contract::v1;
use reqwest::Method;
use serde_json::json;

struct PageQuery<'a> {
    start: &'a v1::Timestamp,
    end: &'a v1::Timestamp,
    size: u32,
    cursor: Option<&'a v1::PrivateHistoryContinuation>,
    fingerprint: Vec<u8>,
}
macro_rules! query {
    ($r:expr) => {
        PageQuery {
            start: $r.start_time.as_ref().expect("typed start"),
            end: $r.end_time_exclusive.as_ref().expect("typed end"),
            size: $r.page_size,
            cursor: $r.continuation.as_ref(),
            fingerprint: $r.query_fingerprint(),
        }
    };
}
impl Execution {
    async fn history_page(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        plan: &mut Plan,
        q: &PageQuery<'_>,
    ) -> Result<(Vec<RawObject>, Option<v1::PrivateHistoryContinuation>), DispatchFailure> {
        let offset: u64 = q
            .cursor
            .map(|c| {
                std::str::from_utf8(&c.native_cursor)
                    .map_err(|_| {
                        dispatch::decode_error(None, Some(&Error::Field("history cursor")))
                    })?
                    .parse()
                    .map_err(|_| {
                        dispatch::decode_error(None, Some(&Error::Field("history cursor")))
                    })
            })
            .transpose()?
            .unwrap_or(0);
        plan.query.extend([
            (
                "from".to_owned(),
                p::nanos(q.start).div_euclid(1_000_000_000).to_string(),
            ),
            (
                "to".to_owned(),
                (p::nanos(q.end) - 1).div_euclid(1_000_000_000).to_string(),
            ),
            ("limit".to_owned(), q.size.to_string()),
            (
                if plan.market == v1::MarketType::Spot {
                    "page"
                } else {
                    "offset"
                }
                .to_owned(),
                if plan.market == v1::MarketType::Spot {
                    (offset / u64::from(q.size) + 1).to_string()
                } else {
                    offset.to_string()
                },
            ),
        ]);
        let rows: Vec<RawObject> = p::decode(&self.client.send(caller, account, plan, None).await?)
            .map_err(|e| dispatch::decode_error(None, Some(&e)))?;
        let continuation =
            (rows.len() == q.size as usize).then(|| v1::PrivateHistoryContinuation {
                start_time: Some(q.start.clone()),
                end_time_exclusive: Some(q.end.clone()),
                query_fingerprint_sha256: q.fingerprint.clone(),
                native_cursor: (offset + rows.len() as u64).to_string().into_bytes(),
                boundary_native_ids: vec![],
            });
        Ok((rows, continuation))
    }
    pub(super) async fn order_history(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetOrderHistoryRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let failed = failed(v1::ExecutionOperation::OrderHistory);
        let scope = request.account_scope.as_ref().expect("typed scope");
        let spot = scope.wallet == v1::WalletKind::Spot as i32;
        let mut plan = Plan::get(
            if spot {
                v1::MarketType::Spot
            } else {
                v1::MarketType::Futures
            },
            if spot {
                "/api/v4/spot/orders"
            } else {
                "/api/v4/futures/usdt/orders_timerange"
            },
        );
        plan.query
            .push(("status".to_owned(), "finished".to_owned()));
        if spot {
            plan.query.push(("account".to_owned(), "spot".to_owned()));
        }
        if let Some(instrument) = &request.instrument {
            plan.query.push((
                if spot { "currency_pair" } else { "contract" }.to_owned(),
                p::private_instrument(instrument)
                    .map_err(|e| failed(e, None))?
                    .native_symbol
                    .clone(),
            ));
        } else if spot {
            return Err(DispatchFailure::operation(
                crate::venue::language::unsupported_failure(
                    v1::ExecutionOperation::OrderHistory,
                    "Gate spot order history requires an instrument",
                ),
            ));
        }
        let q = query!(request);
        let (rows, continuation) = self.history_page(caller, account, &mut plan, &q).await?;
        let mut page = v1::OrderHistoryPage {
            account_scope: Some(scope.clone()),
            continuation,
            observed_at: Some(p::observed()),
            ..Default::default()
        };
        for row in rows {
            let mut refused = None;
            match r::order(&row, scope, plan.market, &self.namespaces, &mut refused) {
                Ok(order) => {
                    if order.source_time.as_ref().is_none_or(|t| {
                        !(p::nanos(q.start)..p::nanos(q.end)).contains(&p::nanos(t))
                    }) {
                        continue;
                    }
                    if let Some(label) = order
                        .order
                        .as_ref()
                        .and_then(|o| o.client_order_id.as_ref())
                    {
                        if let Some(owner) =
                            request.context.as_ref().and_then(|c| c.namespace.as_ref())
                        {
                            if self.namespaces.owner(v1::ExiVenue::Gateio as i32, label) != *owner {
                                continue;
                            }
                        }
                    } else if request.context.as_ref().is_some_and(|c| !c.whole_account) {
                        continue;
                    }
                    page.records.push(order);
                }
                Err(e) => page.refused_rows.push(dispatch::naming_instrument(
                    dispatch::row_refusal_for(
                        row.get("id")
                            .map(|v| v.get().to_owned())
                            .unwrap_or_default(),
                        &e,
                    ),
                    refused.as_ref(),
                )),
            }
        }
        Ok(ExecutionReply::GetOrderHistory(v1::GetOrderHistoryResult {
            outcome: Some(v1::get_order_history_result::Outcome::Page(page)),
        }))
    }
    pub(super) async fn ledger(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetAccountLedgerRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        if !request.context.as_ref().expect("typed read").whole_account {
            return Err(DispatchFailure::operation(crate::venue::language::unsupported_failure(v1::ExecutionOperation::AccountLedger,"Gate account-book rows do not identify consumer ownership; select whole_account")));
        }
        let scope = request.account_scope.as_ref().expect("typed scope");
        let spot = scope.wallet == v1::WalletKind::Spot as i32;
        let mut plan = Plan::get(
            if spot {
                v1::MarketType::Spot
            } else {
                v1::MarketType::Futures
            },
            if spot {
                "/api/v4/spot/account_book"
            } else {
                "/api/v4/futures/usdt/account_book"
            },
        );
        let q = query!(request);
        let (rows, continuation) = self.history_page(caller, account, &mut plan, &q).await?;
        let mut page = v1::AccountLedgerPage {
            account_scope: Some(scope.clone()),
            continuation,
            observed_at: Some(p::observed()),
            ..Default::default()
        };
        for row in rows {
            match r::ledger(&row, scope) {
                Ok(record) => {
                    if (p::nanos(q.start)..p::nanos(q.end))
                        .contains(&p::nanos(record.source_time.as_ref().expect("ledger time")))
                        && (request.native_kinds.is_empty()
                            || request.native_kinds.contains(&record.native_kind))
                    {
                        if let Some(instrument) = &request.instrument {
                            if row.get("contract").is_none_or(|v| {
                                p::decode::<String>(v.get().as_bytes()).ok().as_deref()
                                    != p::private_instrument(instrument)
                                        .ok()
                                        .map(|n| n.native_symbol.clone())
                                        .as_deref()
                            }) {
                                continue;
                            }
                        }
                        page.records.push(record);
                    }
                }
                Err(e) => page.refused_rows.push(dispatch::row_refusal_for(
                    row.get("id")
                        .map(|v| v.get().to_owned())
                        .unwrap_or_default(),
                    &e,
                )),
            }
        }
        Ok(ExecutionReply::GetAccountLedger(
            v1::GetAccountLedgerResult {
                outcome: Some(v1::get_account_ledger_result::Outcome::Page(page)),
            },
        ))
    }
    pub(super) async fn funding(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetFundingIncomeRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let failed = failed(v1::ExecutionOperation::FundingIncome);
        if !request.context.as_ref().expect("typed read").whole_account {
            return Err(DispatchFailure::operation(crate::venue::language::unsupported_failure(v1::ExecutionOperation::FundingIncome,"Gate funding account-book rows do not carry consumer ownership; select whole_account")));
        }
        let native = p::private_instrument(request.instrument.as_ref().expect("typed instrument"))
            .map_err(|e| failed(e, None))?;
        let mut plan = Plan::get(v1::MarketType::Futures, "/api/v4/futures/usdt/account_book");
        plan.query.extend([
            ("type".to_owned(), "fund".to_owned()),
            (
                "from".to_owned(),
                p::nanos(request.start_time.as_ref().expect("typed start"))
                    .div_euclid(1_000_000_000)
                    .to_string(),
            ),
            (
                "to".to_owned(),
                p::nanos(request.end_time_inclusive.as_ref().expect("typed end"))
                    .div_euclid(1_000_000_000)
                    .to_string(),
            ),
        ]);
        let rows = self.walk(caller, account, &plan, 100).await?;
        let mut batch = v1::FundingIncomeBatch {
            account_scope: request.account_scope.clone(),
            ..Default::default()
        };
        for row in rows {
            let decode = || -> Result<Option<v1::FundingIncomeRecord>, Error> {
                if p::text(&row, "contract")? != native.native_symbol {
                    return Ok(None);
                }
                let time = p::time(&row, "time", 9)?;
                if p::nanos(&time) < p::nanos(request.start_time.as_ref().expect("start"))
                    || p::nanos(&time) > p::nanos(request.end_time_inclusive.as_ref().expect("end"))
                {
                    return Ok(None);
                }
                Ok(Some(v1::FundingIncomeRecord {
                    instrument: request.instrument.clone(),
                    income_type: p::text(&row, "type")?,
                    income: Some(p::decimal(&row, "change")?),
                    asset: "USDT".to_owned(),
                    transact_time: Some(time),
                    transaction_id: p::text(&row, "id")?,
                    ..Default::default()
                }))
            };
            match decode() {
                Ok(Some(r)) => batch.records.push(r),
                Ok(None) => {}
                Err(e) => batch.refused_rows.push(dispatch::row_refusal_for(
                    row.get("id")
                        .map(|v| v.get().to_owned())
                        .unwrap_or_default(),
                    &e,
                )),
            }
        }
        Ok(ExecutionReply::GetFundingIncome(
            v1::GetFundingIncomeResult {
                outcome: Some(v1::get_funding_income_result::Outcome::Batch(batch)),
            },
        ))
    }
    pub(super) async fn transfer(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::TransferRequest,
        mutation: Option<MutationDispatch>,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let failed = failed(v1::ExecutionOperation::Transfer);
        let from = r::wallet_token(request.source_wallet).map_err(|e| failed(e, None))?;
        let to = r::wallet_token(request.destination_wallet).map_err(|e| failed(e, None))?;
        if request.asset != "USDT" {
            return Err(DispatchFailure::operation(
                crate::venue::language::unsupported_failure(
                    v1::ExecutionOperation::Transfer,
                    "Gate's admitted futures wallet settles USDT",
                ),
            ));
        }
        let amount = r::format(request.amount.as_ref().expect("typed transfer amount"))
            .map_err(|e| failed(e, None))?;
        let plan = Plan::write(
            v1::MarketType::Spot,
            Method::POST,
            "/api/v4/wallet/transfers",
            Some(
                json!({"currency":request.asset,"from":from,"to":to,"amount":amount,"settle":"usdt"}),
            ),
        );
        let row: RawObject = p::decode(&self.client.send(caller, account, &plan, mutation).await?)
            .map_err(|e| failed(e, mutation))?;
        let tx_id = p::text(&row, "tx_id").map_err(|e| failed(e, mutation))?;
        Ok(ExecutionReply::Transfer(v1::TransferResult {
            outcome: Some(v1::transfer_result::Outcome::Transfer(v1::TransferRecord {
                account: Some(account.clone()),
                source_wallet: request.source_wallet,
                destination_wallet: request.destination_wallet,
                asset: request.asset.clone(),
                amount: request.amount.clone(),
                exchange_transfer_id: Some(tx_id),
                status: None,
                update_time: Some(p::observed()),
                mutation: request.mutation.clone(),
                namespace: request.mutation.as_ref().and_then(|m| m.namespace.clone()),
            })),
            record_problem: None,
        }))
    }
    pub(super) async fn external_transfers(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetExternalTransfersRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let mut batch = v1::ExternalTransferBatch {
            account: Some(account.clone()),
            ..Default::default()
        };
        for kind in [
            v1::ExternalTransferKind::Deposit,
            v1::ExternalTransferKind::Withdrawal,
        ] {
            if request.kind.is_some_and(|k| k != kind as i32) {
                continue;
            }
            let mut plan = Plan::get(
                v1::MarketType::Spot,
                if kind == v1::ExternalTransferKind::Deposit {
                    "/api/v4/wallet/deposits"
                } else {
                    "/api/v4/wallet/withdrawals"
                },
            );
            plan.offset_paging = true;
            let rows = self
                .walk(caller, account, &plan, request.limit.min(500))
                .await?;
            for row in rows {
                let decode = || -> Result<Option<v1::ExternalTransferRecord>, Error> {
                    let asset = p::text(&row, "currency")?;
                    if !request.assets.is_empty() && !request.assets.contains(&asset) {
                        return Ok(None);
                    }
                    let status = p::text(&row, "status")?;
                    let state = match status.as_str() {
                        "DONE" => Some(v1::ExternalTransferStatus::Completed),
                        "CANCEL" => Some(v1::ExternalTransferStatus::Canceled),
                        "FAIL" | "INVALID" => Some(v1::ExternalTransferStatus::Failed),
                        "PEND" | "REQUEST" | "REVIEW" | "TRACK" | "MANUAL" | "BCODE" | "VERIFY"
                        | "DEP_CREDITED" => Some(v1::ExternalTransferStatus::Pending),
                        _ => None,
                    };
                    Ok(Some(v1::ExternalTransferRecord {
                        account: Some(account.clone()),
                        kind: kind as i32,
                        asset,
                        amount: Some(p::decimal(&row, "amount")?),
                        status: state.map(i32::from),
                        source_status: status,
                        transaction_id: p::optional(&row, "txid")?,
                        network: p::optional(&row, "chain")?,
                        address: p::optional(&row, "address")?,
                        update_time: Some(p::time(&row, "timestamp", 9)?),
                        exchange_transfer_id: p::optional(&row, "id")?,
                        fee: None,
                        fee_asset: None,
                        namespace: None,
                    }))
                };
                match decode() {
                    Ok(Some(r)) => batch.transfers.push(r),
                    Ok(None) => {}
                    Err(e) => batch.refused_rows.push(dispatch::row_refusal_for(
                        row.get("id")
                            .map(|v| v.get().to_owned())
                            .unwrap_or_default(),
                        &e,
                    )),
                }
            }
        }
        Ok(ExecutionReply::GetExternalTransfers(
            v1::GetExternalTransfersResult {
                outcome: Some(v1::get_external_transfers_result::Outcome::Batch(batch)),
            },
        ))
    }
    pub(super) async fn derivatives_configuration(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetDerivativesConfigurationRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let failed = failed(v1::ExecutionOperation::DerivativesConfiguration);
        let instrument = request.instrument.as_ref().ok_or_else(|| {
            failed(
                Error::Unavailable("Gate leverage and margin settings belong to an instrument"),
                None,
            )
        })?;
        let native = p::private_instrument(instrument).map_err(|e| failed(e, None))?;
        let row: RawObject = p::decode(
            &self
                .client
                .send(
                    caller,
                    account,
                    &Plan::get(
                        v1::MarketType::Futures,
                        p::path(&native, &format!("positions/{}", native.native_symbol)),
                    ),
                    None,
                )
                .await?,
        )
        .map_err(|e| failed(e, None))?;
        let leverage = p::decimal(&row, "leverage").map_err(|e| failed(e, None))?;
        let cross = crate::venue::is_zero_decimal(&leverage);
        Ok(ExecutionReply::GetDerivativesConfiguration(
            v1::DerivativesConfigurationResult {
                outcome: Some(
                    v1::derivatives_configuration_result::Outcome::Configuration(Box::new(
                        v1::DerivativesConfiguration {
                            account_scope: request.account_scope.clone(),
                            instrument: request.instrument.clone(),
                            margin_model: Some(if cross {
                                v1::DerivativesMarginModel::CrossStandard
                            } else {
                                v1::DerivativesMarginModel::SegregatedStandard
                            } as i32),
                            custom_leverage: if cross {
                                p::optional_decimal(&row, "cross_leverage_limit")
                                    .map_err(|e| failed(e, None))?
                            } else {
                                Some(leverage)
                            },
                            maximum_leverage: p::optional_decimal(&row, "leverage_max")
                                .map_err(|e| failed(e, None))?,
                            observed_at: Some(p::observed()),
                        },
                    )),
                ),
            },
        ))
    }
    pub(super) async fn set_leverage(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::SetLeverageRequest,
        mutation: Option<MutationDispatch>,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let failed = failed(v1::ExecutionOperation::SetLeverage);
        let native = p::private_instrument(request.instrument.as_ref().expect("typed instrument"))
            .map_err(|e| failed(e, None))?;
        let Some(v1::set_leverage_request::Setting::CustomLeverage(leverage)) =
            request.setting.as_ref()
        else {
            return Err(DispatchFailure::operation(
                crate::venue::language::unsupported_failure(
                    v1::ExecutionOperation::SetLeverage,
                    "Gate has no native default-leverage reset",
                ),
            ));
        };
        let current = self
            .derivatives_configuration(
                caller,
                account,
                &v1::GetDerivativesConfigurationRequest {
                    account_scope: request.account_scope.clone(),
                    instrument: request.instrument.clone(),
                    context: None,
                },
            )
            .await?;
        let ExecutionReply::GetDerivativesConfiguration(v1::DerivativesConfigurationResult {
            outcome: Some(v1::derivatives_configuration_result::Outcome::Configuration(current)),
        }) = current
        else {
            unreachable!("configuration read returns a configuration or a failure");
        };
        let mut plan = Plan::write(
            v1::MarketType::Futures,
            Method::POST,
            p::path(
                &native,
                &format!("positions/{}/leverage", native.native_symbol),
            ),
            None,
        );
        if current.margin_model == Some(v1::DerivativesMarginModel::CrossStandard as i32) {
            plan.query.push(("leverage".to_owned(), "0".to_owned()));
            plan.query.push((
                "cross_leverage_limit".to_owned(),
                r::format(leverage).map_err(|e| failed(e, None))?,
            ));
        } else {
            plan.query.push((
                "leverage".to_owned(),
                r::format(leverage).map_err(|e| failed(e, None))?,
            ));
        }
        self.client.send(caller, account, &plan, mutation).await?;
        let ExecutionReply::GetDerivativesConfiguration(reply) = self
            .derivatives_configuration(
                caller,
                account,
                &v1::GetDerivativesConfigurationRequest {
                    account_scope: request.account_scope.clone(),
                    instrument: request.instrument.clone(),
                    context: None,
                },
            )
            .await?
        else {
            unreachable!("configuration reply");
        };
        Ok(ExecutionReply::SetLeverage(reply))
    }
}
