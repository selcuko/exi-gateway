//! The final-shape REST additions for the existing spot and futures accounts.
use super::facts::*;
use super::{MexcEndpoint as E, MexcHttpMethod as M, MexcRestCall, MexcSpotExecutionCodec};
use crate::venue::dispatch::{
    catalog_not_read_failure, decode_error, now_ms, plan_error, plan_failure, producer_timestamp_ms,
};
use crate::venue::language::{unsupported_failure, DispatchFailure, ExecutionCall, ExecutionReply};
use exi_contract::v1;
use serde::{Deserialize, Serialize};
use serde_json::Value;

fn admit_read(call: &ExecutionCall) -> Result<(), v1::Problem> {
    let times = match call {
        ExecutionCall::GetOrderHistory(r)
            if r.account_scope.as_ref().expect("scope").wallet
                == v1::WalletKind::Futures as i32 =>
        {
            Some((r.start_time.as_ref(), r.end_time_exclusive.as_ref()))
        }
        ExecutionCall::GetConditionalOrders(r) => {
            Some((r.start_time.as_ref(), r.end_time_exclusive.as_ref()))
        }
        _ => None,
    };
    if let Some((start, end)) = times {
        let (start, end) =
            window(start, end).map_err(|d| crate::venue::language::invalid_problem(&d))?;
        if end - start > 90 * 86_400_000 {
            return Err(crate::venue::language::invalid_problem("MEXC order and conditional history queries accept at most 90 days; EXI will not clip this window"));
        }
    }
    Ok(())
}
pub(super) fn handles(call: &ExecutionCall) -> bool {
    matches!(
        call,
        ExecutionCall::PlaceBatchOrders(_)
            | ExecutionCall::CancelBatchOrders(_)
            | ExecutionCall::GetFeeRates(_)
            | ExecutionCall::GetOrderHistory(_)
            | ExecutionCall::GetPositionHistory(_)
            | ExecutionCall::GetAccountLedger(_)
            | ExecutionCall::GetTransferHistory(_)
            | ExecutionCall::GetExternalTransfers(_)
            | ExecutionCall::GetSubAccounts(_)
            | ExecutionCall::GetConditionalOrders(_)
            | ExecutionCall::CancelConditionalOrder(_)
    )
}
impl super::dispatch::MexcExecutionContext<'_> {
    fn bad(&self, detail: String) -> DispatchFailure {
        decode_error(self.mutation, Some(&std::io::Error::other(detail)))
    }
    fn unsupported(&self, call: &ExecutionCall, detail: &str) -> DispatchFailure {
        DispatchFailure::operation(unsupported_failure(call.operation(), detail))
    }
    async fn send(
        &self,
        endpoint: E,
        method: M,
        query: Vec<(&str, String)>,
        body: Option<String>,
    ) -> Result<Vec<u8>, super::dispatch::MexcDispatchFailure> {
        let call = MexcRestCall::new(endpoint, method, query, body)
            .map_err(|e| plan_error(e.to_string(), self.mutation))?;
        let client = if endpoint.market_type() == v1::MarketType::Spot {
            self.clients.spot()
        } else {
            self.clients.futures()
        };
        super::dispatch::send_mexc(
            client,
            self.authority,
            self.caller,
            self.account,
            &call,
            if method == M::Get {
                None
            } else {
                self.mutation
            },
        )
        .await
    }
    async fn value(
        &self,
        endpoint: E,
        query: Vec<(&str, String)>,
    ) -> Result<Value, DispatchFailure> {
        document(&self.send(endpoint, M::Get, query, None).await?).map_err(|d| self.bad(d))
    }
    pub(super) async fn execute_coverage(
        &self,
        call: &ExecutionCall,
    ) -> Result<ExecutionReply, DispatchFailure> {
        admit_read(call).map_err(|problem| {
            DispatchFailure::operation(crate::venue::language::terminal_failure(problem))
        })?;
        match call {
            ExecutionCall::PlaceBatchOrders(r) => self.place_batch(r).await,
            ExecutionCall::CancelBatchOrders(r) => self.cancel_batch(r).await,
            ExecutionCall::GetFeeRates(r) => {
                let i = r.instrument.as_ref().expect("validated fee instrument");
                let futures = i.market_type == v1::MarketType::Futures as i32;
                let response = self
                    .value(
                        if futures {
                            E::FuturesFeeRate
                        } else {
                            E::SpotTradeFee
                        },
                        vec![("symbol", native_symbol(i).map_err(|d| self.bad(d))?)],
                    )
                    .await?;
                let data = payload(&response).map_err(|d| self.bad(d))?;
                let maker = amount(
                    data,
                    if futures {
                        "makerFee"
                    } else {
                        "makerCommission"
                    },
                )
                .map_err(|d| self.bad(d))?;
                let taker = amount(
                    data,
                    if futures {
                        "takerFee"
                    } else {
                        "takerCommission"
                    },
                )
                .map_err(|d| self.bad(d))?;
                let (maker, maker_rebate) = fee_bps(&maker).map_err(|d| self.bad(d))?;
                let (taker, taker_rebate) = fee_bps(&taker).map_err(|d| self.bad(d))?;
                Ok(ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
                    outcome: Some(v1::get_fee_rates_result::Outcome::Snapshot(Box::new(
                        v1::FeeRateSnapshot {
                            account_scope: r.account_scope.clone(),
                            instrument: r.instrument.clone(),
                            maker_fee_bps: Some(maker),
                            taker_fee_bps: Some(taker),
                            maker_rebate_bps: maker_rebate,
                            taker_rebate_bps: taker_rebate,
                            observed_at: Some(producer_timestamp_ms(now_ms(None)?)),
                        },
                    ))),
                }))
            }
            ExecutionCall::GetOrderHistory(r) => self.order_history(r).await,
            ExecutionCall::GetPositionHistory(r) => self.position_history(r, call).await,
            ExecutionCall::GetAccountLedger(r) => self.ledger(r, call).await,
            ExecutionCall::GetTransferHistory(r) => self.transfers(r).await,
            ExecutionCall::GetExternalTransfers(r) => self.external(r).await,
            ExecutionCall::GetSubAccounts(r) => self.subaccounts(r).await,
            ExecutionCall::GetConditionalOrders(r) => self.conditionals(r, call).await,
            ExecutionCall::CancelConditionalOrder(r) => {
                let s = r.selector.as_ref().expect("validated selector");
                let (stop, id) = conditional_id(s).map_err(|d| self.unsupported(call, &d))?;
                let body = if stop {
                    serde_json::json!([{"stopPlanOrderId":id}])
                } else {
                    serde_json::json!([{"symbol":native_symbol(s.instrument.as_ref().expect("instrument")).map_err(|d|self.bad(d))?,"orderId":id}])
                };
                let result = document(
                    &self
                        .send(
                            if stop {
                                E::FuturesStopCancel
                            } else {
                                E::FuturesPlanCancel
                            },
                            M::Post,
                            Vec::new(),
                            Some(body.to_string()),
                        )
                        .await?,
                )
                .map_err(|d| self.bad(d))?;
                check_success(&result).map_err(|d| self.bad(d))?;
                Ok(ExecutionReply::CancelConditionalOrder(
                    v1::CancelConditionalOrderResult {
                        outcome: Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(
                            v1::ConditionalOrderAcknowledgement {
                                selector: r.selector.clone(),
                                observed_at: Some(producer_timestamp_ms(now_ms(None)?)),
                                ..Default::default()
                            },
                        )),
                    },
                ))
            }
            _ => unreachable!("coverage dispatch handles only its own operations"),
        }
    }
    async fn place_batch(
        &self,
        r: &v1::PlaceBatchOrdersRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let futures =
            r.account_scope.as_ref().expect("scope").wallet == v1::WalletKind::Futures as i32;
        let mut orders = Vec::new();
        for item in &r.items {
            let request = item.request.as_ref().expect("validated batch item");
            let value = if futures {
                let plan = self
                    .futures
                    .place_order(request)
                    .map_err(|e| plan_failure(&e, self.mutation))?;
                document(plan.submit().body().expect("futures order body").as_bytes())
                    .map_err(|d| self.bad(d))?
            } else {
                let plan = MexcSpotExecutionCodec::place_order(request)
                    .map_err(|e| plan_failure(&e, self.mutation))?;
                serde_json::to_value(
                    plan.submit()
                        .query()
                        .iter()
                        .cloned()
                        .collect::<std::collections::BTreeMap<_, _>>(),
                )
                .map_err(|e| self.bad(e.to_string()))?
            };
            orders.push(value);
        }
        let wire = serde_json::to_string(&orders).map_err(|e| self.bad(e.to_string()))?;
        let body = match self
            .send(
                if futures {
                    E::FuturesOrderBatch
                } else {
                    E::SpotBatchOrders
                },
                M::Post,
                if futures {
                    Vec::new()
                } else {
                    vec![("batchOrders", wire.clone())]
                },
                futures.then_some(wire),
            )
            .await
        {
            Ok(body) => body,
            Err(error) => {
                let Some(phase) = error.phase else {
                    return Err(error.failure);
                };
                let problem = crate::venue::dispatch::private_failure_problem(
                    crate::venue::dispatch::read_failure(error.failure),
                );
                return Ok(ExecutionReply::PlaceBatchOrders(
                    v1::PlaceBatchOrdersResult {
                        outcome: Some(v1::place_batch_orders_result::Outcome::Batch(
                            v1::BatchPlaceSuccess {
                                account_scope: r.account_scope.clone(),
                                item_results: r
                                    .items
                                    .iter()
                                    .map(|item| v1::BatchPlaceItemResult {
                                        client_item_id: item.client_item_id.clone(),
                                        outcome: Some(
                                            v1::batch_place_item_result::Outcome::TransportRefusal(
                                                v1::BatchItemTransportRefusal {
                                                    problem: Some(problem.clone()),
                                                    phase: phase as i32,
                                                },
                                            ),
                                        ),
                                    })
                                    .collect(),
                                native_batch_id: None,
                                observed_at: Some(producer_timestamp_ms(now_ms(None)?)),
                            },
                        )),
                    },
                ));
            }
        };
        let response = document(&body).map_err(|d| self.bad(d))?;
        let answers = rows(if futures {
            payload(&response).map_err(|d| self.bad(d))?
        } else {
            &response
        })
        .map_err(|d| self.bad(d))?;
        let now = producer_timestamp_ms(now_ms(self.mutation)?);
        let mut correlated = std::collections::BTreeMap::new();
        let mut identity_read_problem = None;
        for row in answers {
            let code = row
                .get(if futures { "errorCode" } else { "code" })
                .map(text)
                .transpose()
                .map_err(|d| self.bad(d))?
                .unwrap_or_else(|| "0".to_owned());
            let mut client = row
                .get(if futures {
                    "externalOid"
                } else {
                    "newClientOrderId"
                })
                .filter(|v| !v.is_null())
                .map(text)
                .transpose()
                .map_err(|d| self.bad(d))?;
            let id = row
                .get("orderId")
                .filter(|v| !v.is_null())
                .map(text)
                .transpose()
                .map_err(|d| self.bad(d))?;
            if client.is_none() && !futures && code == "0" {
                let symbol = token(row, "symbol").map_err(|d| self.bad(d))?;
                let identity = self
                    .value(
                        E::SpotOrder,
                        vec![
                            ("symbol", symbol),
                            (
                                "orderId",
                                id.clone().ok_or_else(|| {
                                    self.bad("batch acceptance omitted orderId".to_owned())
                                })?,
                            ),
                        ],
                    )
                    .await
                    .and_then(|read| token(&read, "clientOrderId").map_err(|d| self.bad(d)));
                match identity {
                    Ok(id) => client = Some(id),
                    Err(failure) => {
                        identity_read_problem =
                            Some(crate::venue::dispatch::private_failure_problem(
                                crate::venue::dispatch::read_failure(failure),
                            ));
                        continue;
                    }
                }
            }
            let client = client.ok_or_else(|| {
                self.bad("MEXC batch row omitted its client correlation".to_owned())
            })?;
            if correlated.insert(client, (code, id, row.clone())).is_some() {
                return Err(self.bad("MEXC batch repeated a client ID".to_owned()));
            }
        }
        let mut results = Vec::new();
        for item in &r.items {
            let request = item.request.as_ref().expect("request");
            let result = match correlated.remove(&request.client_order_id) {
                Some((code, id, _row)) if code == "0" => v1::BatchPlaceItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(v1::batch_place_item_result::Outcome::Result(
                        v1::PlaceOrderResult {
                            outcome: Some(v1::place_order_result::Outcome::Acknowledged(Box::new(
                                v1::OrderAcknowledgement {
                                    order: Some(v1::OrderReference {
                                        account_scope: request.account_scope.clone(),
                                        instrument: request.instrument.clone(),
                                        client_order_id: Some(request.client_order_id.clone()),
                                        exchange_order_id: Some(id.ok_or_else(|| {
                                            self.bad(
                                                "MEXC batch acceptance omitted its order ID"
                                                    .to_owned(),
                                            )
                                        })?),
                                    }),
                                    observed_at: Some(now.clone()),
                                    ..Default::default()
                                },
                            ))),
                            ..Default::default()
                        },
                    )),
                },
                Some((code, _, row)) => {
                    let failure = super::MexcApiFailure::classify(
                        if futures {
                            v1::MarketType::Futures
                        } else {
                            v1::MarketType::Spot
                        },
                        200,
                        code.parse().ok(),
                        row.to_string(),
                    );
                    let failure = crate::venue::dispatch::classify_venue_failure(
                        failure.message,
                        failure.kind,
                        None,
                        false,
                        None,
                    );
                    let reply = crate::venue::dispatch::dispatch_failure_reply(
                        &ExecutionCall::PlaceOrder(request.clone()),
                        crate::venue::dispatch::read_failure(failure),
                    );
                    let ExecutionReply::PlaceOrder(result) = reply else {
                        unreachable!()
                    };
                    v1::BatchPlaceItemResult {
                        client_item_id: item.client_item_id.clone(),
                        outcome: Some(v1::batch_place_item_result::Outcome::Result(result)),
                    }
                }
                None => v1::BatchPlaceItemResult {
                    client_item_id: item.client_item_id.clone(),
                    outcome: Some(v1::batch_place_item_result::Outcome::TransportRefusal(
                        v1::BatchItemTransportRefusal {
                            problem: Some(identity_read_problem.clone().unwrap_or_else(|| {
                                crate::venue::language::dependency_problem(
                                    "MEXC batch supplied no outcome for this client ID",
                                )
                            })),
                            phase: v1::TransportFailurePhase::UndecodableResponse as i32,
                        },
                    )),
                },
            };
            results.push(result);
        }
        Ok(ExecutionReply::PlaceBatchOrders(
            v1::PlaceBatchOrdersResult {
                outcome: Some(v1::place_batch_orders_result::Outcome::Batch(
                    v1::BatchPlaceSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results: results,
                        native_batch_id: None,
                        observed_at: Some(now),
                    },
                )),
            },
        ))
    }
    async fn cancel_batch(
        &self,
        r: &v1::CancelBatchOrdersRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let mut ids = Vec::new();
        for item in &r.items {
            let selector = item
                .request
                .as_ref()
                .expect("request")
                .order
                .as_ref()
                .expect("selector");
            match selector.order_id.as_ref().expect("id") {
                v1::order_selector::OrderId::ExchangeOrderId(id) => ids.push(id.clone()),
                _ => {
                    return Err(DispatchFailure::operation(unsupported_failure(
                        v1::ExecutionOperation::CancelBatchOrders,
                        "MEXC native batch cancellation requires exchange order IDs",
                    )))
                }
            };
        }
        let answer = match self
            .send(
                E::FuturesOrderCancel,
                M::Post,
                Vec::new(),
                Some(serde_json::to_string(&ids).map_err(|e| self.bad(e.to_string()))?),
            )
            .await
        {
            Ok(body) => body,
            Err(error) => {
                let Some(phase) = error.phase else {
                    return Err(error.failure);
                };
                let problem = crate::venue::dispatch::private_failure_problem(
                    crate::venue::dispatch::read_failure(error.failure),
                );
                return Ok(ExecutionReply::CancelBatchOrders(
                    v1::CancelBatchOrdersResult {
                        outcome: Some(v1::cancel_batch_orders_result::Outcome::Batch(
                            v1::BatchCancelSuccess {
                                account_scope: r.account_scope.clone(),
                                item_results: r
                                    .items
                                    .iter()
                                    .map(|item| v1::BatchCancelItemResult {
                                        client_item_id: item.client_item_id.clone(),
                                        outcome: Some(
                                            v1::batch_cancel_item_result::Outcome::TransportRefusal(
                                                v1::BatchItemTransportRefusal {
                                                    problem: Some(problem.clone()),
                                                    phase: phase as i32,
                                                },
                                            ),
                                        ),
                                    })
                                    .collect(),
                                native_batch_id: None,
                                observed_at: Some(producer_timestamp_ms(now_ms(None)?)),
                            },
                        )),
                    },
                ));
            }
        };
        let response = document(&answer).map_err(|d| self.bad(d))?;
        let mut native = std::collections::BTreeMap::new();
        for row in rows(payload(&response).map_err(|d| self.bad(d))?).map_err(|d| self.bad(d))? {
            native.insert(token(row, "orderId").map_err(|d| self.bad(d))?, row);
        }
        let now = producer_timestamp_ms(now_ms(self.mutation)?);
        let mut results = Vec::new();
        for (item, id) in r.items.iter().zip(ids) {
            let outcome = if let Some(row) = native.get(&id) {
                let result = if integer(row, "errorCode").map_err(|d| self.bad(d))? == 0 {
                    let selector = item
                        .request
                        .as_ref()
                        .expect("request")
                        .order
                        .as_ref()
                        .expect("selector");
                    v1::CancelOrderResult {
                        outcome: Some(v1::cancel_order_result::Outcome::Submitted(Box::new(
                            v1::CancelSubmissionAcknowledgement {
                                order: Some(selector.clone()),
                                observed_at: Some(now.clone()),
                                source_time: None,
                                venue_status: None,
                            },
                        ))),
                        ..Default::default()
                    }
                } else {
                    let failure = super::MexcApiFailure::classify(
                        v1::MarketType::Futures,
                        200,
                        Some(integer(row, "errorCode").map_err(|d| self.bad(d))?),
                        row.to_string(),
                    );
                    v1::CancelOrderResult {
                        outcome: Some(v1::cancel_order_result::Outcome::Failure(
                            crate::venue::dispatch::read_failure(
                                crate::venue::dispatch::classify_venue_failure(
                                    failure.message,
                                    failure.kind,
                                    None,
                                    false,
                                    None,
                                ),
                            ),
                        )),
                        ..Default::default()
                    }
                };
                v1::batch_cancel_item_result::Outcome::Result(result)
            } else {
                v1::batch_cancel_item_result::Outcome::TransportRefusal(
                    v1::BatchItemTransportRefusal {
                        problem: Some(crate::venue::language::dependency_problem(
                            "MEXC cancellation supplied no outcome for this ID",
                        )),
                        phase: v1::TransportFailurePhase::UndecodableResponse as i32,
                    },
                )
            };
            results.push(v1::BatchCancelItemResult {
                client_item_id: item.client_item_id.clone(),
                outcome: Some(outcome),
            });
        }
        Ok(ExecutionReply::CancelBatchOrders(
            v1::CancelBatchOrdersResult {
                outcome: Some(v1::cancel_batch_orders_result::Outcome::Batch(
                    v1::BatchCancelSuccess {
                        account_scope: r.account_scope.clone(),
                        item_results: results,
                        native_batch_id: None,
                        observed_at: Some(now),
                    },
                )),
            },
        ))
    }
    async fn order_history(
        &self,
        r: &v1::GetOrderHistoryRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let scope = r.account_scope.as_ref().expect("scope");
        let futures = scope.wallet == v1::WalletKind::Futures as i32;
        let (start, end) = window(r.start_time.as_ref(), r.end_time_exclusive.as_ref())
            .map_err(|d| self.bad(d))?;
        let cursor = Cursor::read(r.continuation.as_ref()).map_err(|d| self.bad(d))?;
        let size = r.page_size.min(if futures { 100 } else { 1000 });
        let mut query = vec![
            (
                if futures { "start_time" } else { "startTime" },
                start.to_string(),
            ),
            (
                if futures { "end_time" } else { "endTime" },
                (end - 1).to_string(),
            ),
            (
                if futures { "page_size" } else { "limit" },
                size.to_string(),
            ),
        ];
        if futures {
            query.push(("page_num", cursor.page.to_string()));
        } else {
            let clock = self.value(E::SpotServerTime, Vec::new()).await?;
            let server_ms = integer(&clock, "serverTime").map_err(|d| self.bad(d))?;
            if start < server_ms - 7 * 86_400_000 || r.continuation.is_some() {
                return Err(DispatchFailure::operation(unsupported_failure(v1::ExecutionOperation::OrderHistory,"MEXC spot allOrders serves the latest seven days and has no native historical cursor")));
            }
        }
        if let Some(i) = &r.instrument {
            query.push(("symbol", native_symbol(i).map_err(|d| self.bad(d))?));
        } else if !futures {
            return Err(DispatchFailure::operation(unsupported_failure(
                v1::ExecutionOperation::OrderHistory,
                "MEXC spot allOrders requires an instrument",
            )));
        }
        if !r.native_kinds.is_empty() {
            if futures {
                query.push(("category", r.native_kinds.join(",")));
            } else {
                return Err(DispatchFailure::operation(unsupported_failure(
                    v1::ExecutionOperation::OrderHistory,
                    "MEXC spot order history has no native-kind filter",
                )));
            }
        }
        let body = self
            .send(
                if futures {
                    E::FuturesOrderHistory
                } else {
                    E::SpotAllOrders
                },
                M::Get,
                query,
                None,
            )
            .await?;
        let response = document(&body).map_err(|d| self.bad(d))?;
        let native = rows(if futures {
            payload(&response).map_err(|d| self.bad(d))?
        } else {
            &response
        })
        .map_err(|d| self.bad(d))?;
        let batch = if futures {
            super::MexcFuturesExecutionResponseDecoder::decode_order_records(
                scope,
                r.instrument.as_ref(),
                &body,
                now_ms(None)?,
            )
            .map_err(|e| self.bad(e.to_string()))?
        } else {
            super::MexcSpotExecutionResponseDecoder::decode_order_records(
                scope,
                r.instrument.as_ref(),
                &body,
                now_ms(None)?,
            )
            .map_err(|e| self.bad(e.to_string()))?
        };
        if !futures && native.len() >= size as usize {
            return Err(DispatchFailure::operation(unsupported_failure(v1::ExecutionOperation::OrderHistory,"MEXC spot allOrders reached its native count without a documented cursor; this window is not complete")));
        }
        let continuation = if futures {
            next_private(
                native,
                size,
                &cursor,
                (r.start_time.clone(), r.end_time_exclusive.clone()),
                r.query_fingerprint(),
                "orderId",
            )
        } else {
            Ok(None)
        }
        .map_err(|d| self.bad(d))?;
        let mut records = batch.orders;
        for record in &mut records {
            let client_id = record
                .order
                .as_ref()
                .and_then(|o| o.client_order_id.as_deref())
                .unwrap_or("");
            record.namespace = Some(self.namespaces.owner(self.account.venue, client_id));
        }
        if let Some(namespace) = r.context.as_ref().expect("context").namespace.as_ref() {
            records.retain(|record| record.namespace.as_ref() == Some(namespace));
        }
        records.retain(|row| {
            row.order
                .as_ref()
                .and_then(|o| o.exchange_order_id.as_ref())
                .is_none_or(|id| {
                    !r.continuation
                        .as_ref()
                        .is_some_and(|c| c.boundary_native_ids.contains(id))
                })
        });
        Ok(ExecutionReply::GetOrderHistory(v1::GetOrderHistoryResult {
            outcome: Some(v1::get_order_history_result::Outcome::Page(
                v1::OrderHistoryPage {
                    account_scope: r.account_scope.clone(),
                    records,
                    continuation,
                    observed_at: batch.observed_at,
                    refused_rows: batch.refused_rows,
                    freshness: None,
                },
            )),
        }))
    }
    async fn position_history(
        &self,
        r: &v1::GetPositionHistoryRequest,
        call: &ExecutionCall,
    ) -> Result<ExecutionReply, DispatchFailure> {
        whole_account(r.context.as_ref()).map_err(|d| self.unsupported(call, d))?;
        let (start, end) = window(r.start_time.as_ref(), r.end_time_exclusive.as_ref())
            .map_err(|d| self.bad(d))?;
        let cursor = Cursor::read(r.continuation.as_ref()).map_err(|d| self.bad(d))?;
        let size = r.page_size.min(100);
        let mut query = vec![
            ("page_num", cursor.page.to_string()),
            ("page_size", size.to_string()),
        ];
        if let Some(i) = &r.instrument {
            query.push(("symbol", native_symbol(i).map_err(|d| self.bad(d))?));
        }
        if !r.native_kinds.is_empty() {
            return Err(self.unsupported(call, "MEXC position history has no native-kind filter"));
        }
        let response = self.value(E::FuturesPositionHistory, query).await?;
        let native = rows(payload(&response).map_err(|d| self.bad(d))?).map_err(|d| self.bad(d))?;
        let continuation = next_private(
            native,
            size,
            &cursor,
            (r.start_time.clone(), r.end_time_exclusive.clone()),
            r.query_fingerprint(),
            "positionId",
        )
        .map_err(|d| self.bad(d))?;
        // Asked before the rows are read: once true, a row's catalog miss is real.
        let catalog_read =
            super::catalog::futures_catalog_read().map_err(|e| self.bad(e.to_string()))?;
        let mut records = Vec::new();
        let mut refused_rows = Vec::new();
        for row in native {
            let time = integer(row, "updateTime").map_err(|d| self.bad(d))?;
            if !(start..end).contains(&time) {
                continue;
            }
            match position_record(
                row,
                r.account_scope.as_ref().expect("scope"),
                r.instrument.as_ref(),
                time,
            ) {
                Ok(record) => {
                    if !r
                        .continuation
                        .as_ref()
                        .is_some_and(|c| c.boundary_native_ids.contains(&record.native_id))
                    {
                        records.push(record);
                    }
                }
                Err(_) if !catalog_read => return Err(catalog_not_read_failure(None)),
                Err(d) => refused_rows.push(refusal(row, d)),
            }
        }
        records.sort_by(|a, b| {
            a.source_time
                .as_ref()
                .expect("time")
                .epoch_value
                .cmp(&b.source_time.as_ref().expect("time").epoch_value)
                .then_with(|| a.native_id.cmp(&b.native_id))
        });
        Ok(ExecutionReply::GetPositionHistory(
            v1::GetPositionHistoryResult {
                outcome: Some(v1::get_position_history_result::Outcome::Page(
                    v1::PositionHistoryPage {
                        account_scope: r.account_scope.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(now_ms(None)?)),
                        refused_rows,
                        freshness: None,
                    },
                )),
            },
        ))
    }
    async fn ledger(
        &self,
        r: &v1::GetAccountLedgerRequest,
        call: &ExecutionCall,
    ) -> Result<ExecutionReply, DispatchFailure> {
        whole_account(r.context.as_ref()).map_err(|d| self.unsupported(call, d))?;
        if r.instrument.is_some() {
            return Err(
                self.unsupported(call, "MEXC asset-transfer ledger has no instrument scope")
            );
        }
        let (start, end) = window(r.start_time.as_ref(), r.end_time_exclusive.as_ref())
            .map_err(|d| self.bad(d))?;
        let cursor = Cursor::read(r.continuation.as_ref()).map_err(|d| self.bad(d))?;
        let size = r.page_size.min(100);
        let mut query = vec![
            ("page_num", cursor.page.to_string()),
            ("page_size", size.to_string()),
            ("state", "SUCCESS".to_owned()),
        ];
        if !r.native_kinds.is_empty() {
            query.push(("type", r.native_kinds.join(",")));
        }
        let response = self.value(E::FuturesTransferRecords, query).await?;
        let data = payload(&response).map_err(|d| self.bad(d))?;
        let native =
            rows(field(data, "resultList").map_err(|d| self.bad(d))?).map_err(|d| self.bad(d))?;
        let continuation = next_private(
            native,
            size,
            &cursor,
            (r.start_time.clone(), r.end_time_exclusive.clone()),
            r.query_fingerprint(),
            "id",
        )
        .map_err(|d| self.bad(d))?;
        let mut records = Vec::new();
        let mut refused_rows = Vec::new();
        for row in native {
            let time = integer(row, "createTime").map_err(|d| self.bad(d))?;
            if !(start..end).contains(&time) {
                continue;
            }
            let read = || -> Result<v1::AccountLedgerRecord, String> {
                if token(row, "state")? != "SUCCESS" {
                    return Err(
                        "MEXC transfer record does not state a completed asset movement".to_owned(),
                    );
                }
                let kind = token(row, "type")?;
                let amount = amount(row, "amount")?;
                let signed = match kind.as_str() {
                    "IN" => amount,
                    "OUT" => {
                        crate::venue::negate_venue_decimal(&amount).map_err(|e| e.to_string())?
                    }
                    _ => return Err("MEXC transfer direction is not IN or OUT".to_owned()),
                };
                Ok(v1::AccountLedgerRecord {
                    account_scope: r.account_scope.clone(),
                    native_id: token(row, "id")?,
                    native_kind: format!("transfer:{kind}:{}", token(row, "state")?),
                    asset: token(row, "currency")?,
                    signed_amount: Some(signed),
                    source_time: Some(source_time(time)),
                    transfer_id: Some(token(row, "txid")?),
                    ..Default::default()
                })
            };
            match read() {
                Ok(record) => {
                    if !r
                        .continuation
                        .as_ref()
                        .is_some_and(|c| c.boundary_native_ids.contains(&record.native_id))
                    {
                        records.push(record);
                    }
                }
                Err(d) => refused_rows.push(refusal(row, d)),
            }
        }
        records.sort_by_key(|r| r.source_time.as_ref().expect("time").epoch_value);
        Ok(ExecutionReply::GetAccountLedger(
            v1::GetAccountLedgerResult {
                outcome: Some(v1::get_account_ledger_result::Outcome::Page(
                    v1::AccountLedgerPage {
                        account_scope: r.account_scope.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(now_ms(None)?)),
                        refused_rows,
                        freshness: None,
                    },
                )),
            },
        ))
    }
    async fn transfers(
        &self,
        r: &v1::GetTransferHistoryRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        whole_account(r.context.as_ref()).map_err(|d| {
            DispatchFailure::operation(unsupported_failure(
                v1::ExecutionOperation::TransferHistory,
                d,
            ))
        })?;
        let (start, end) = window(r.start_time.as_ref(), r.end_time_exclusive.as_ref())
            .map_err(|d| self.bad(d))?;
        let clock = self.value(E::SpotServerTime, Vec::new()).await?;
        let server_ms = integer(&clock, "serverTime").map_err(|d| self.bad(d))?;
        let retention_start = transfer_retention_start_ms(server_ms).map_err(|d| self.bad(d))?;
        if start < retention_start {
            return Err(DispatchFailure::operation(unsupported_failure(
                v1::ExecutionOperation::TransferHistory,
                &format!(
                    "MEXC transfer history serves only the last six calendar months; the requested interval [{start}, {}) ms is outside retention",
                    end.min(retention_start),
                ),
            )));
        }
        let cursor = Cursor::read(r.continuation.as_ref()).map_err(|d| self.bad(d))?;
        let size = r.page_size.min(100);
        let response = self
            .value(
                E::SpotCapitalTransfer,
                vec![
                    ("fromAccountType", wallet(r.source_wallet)?.to_owned()),
                    ("toAccountType", wallet(r.destination_wallet)?.to_owned()),
                    ("startTime", start.to_string()),
                    ("endTime", (end - 1).to_string()),
                    ("page", cursor.page.to_string()),
                    ("size", size.to_string()),
                ],
            )
            .await?;
        // The documented response is one object wrapped in an array.
        let data = rows(&response)
            .map_err(|d| self.bad(d))?
            .first()
            .ok_or_else(|| {
                self.bad("MEXC transfer history omitted its result object".to_owned())
            })?;
        let native =
            rows(field(data, "rows").map_err(|d| self.bad(d))?).map_err(|d| self.bad(d))?;
        let continuation = next_private(
            native,
            size,
            &cursor,
            (r.start_time.clone(), r.end_time_exclusive.clone()),
            r.query_fingerprint(),
            "tranId",
        )
        .map_err(|d| self.bad(d))?;
        let mut records = Vec::new();
        let mut refused_rows = Vec::new();
        for row in native {
            if r.asset
                .as_ref()
                .is_some_and(|a| row.get("asset").and_then(Value::as_str) != Some(a))
            {
                continue;
            }
            let bytes =
                serde_json::to_vec(&serde_json::json!({"success":true,"code":0,"data":row}))
                    .map_err(|e| self.bad(e.to_string()))?;
            let query = v1::GetTransferRequest {
                account: r.account.clone(),
                transfer_id: Some(v1::get_transfer_request::TransferId::ExchangeTransferId(
                    token(row, "tranId").map_err(|d| self.bad(d))?,
                )),
                context: r.context.clone(),
                ..Default::default()
            };
            match super::MexcFuturesExecutionResponseDecoder::decode_transfer_history(
                &query, &bytes,
            ) {
                Ok(record) => {
                    if !r.continuation.as_ref().is_some_and(|c| {
                        c.boundary_native_ids.contains(
                            record
                                .exchange_transfer_id
                                .as_ref()
                                .expect("decoded transfer ID"),
                        )
                    }) {
                        records.push(record);
                    }
                }
                Err(e) => refused_rows.push(refusal(row, e.to_string())),
            }
        }
        Ok(ExecutionReply::GetTransferHistory(
            v1::GetTransferHistoryResult {
                outcome: Some(v1::get_transfer_history_result::Outcome::Page(
                    v1::TransferHistoryPage {
                        account: r.account.clone(),
                        records,
                        continuation,
                        observed_at: Some(producer_timestamp_ms(now_ms(None)?)),
                        refused_rows,
                        freshness: None,
                    },
                )),
            },
        ))
    }
    async fn external(
        &self,
        r: &v1::GetExternalTransfersRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let kinds = match r.kind {
            Some(k) => vec![k],
            None => vec![
                v1::ExternalTransferKind::Deposit as i32,
                v1::ExternalTransferKind::Withdrawal as i32,
            ],
        };
        let assets: Vec<Option<&String>> = if r.assets.is_empty() {
            vec![None]
        } else {
            r.assets.iter().map(Some).collect()
        };
        let mut transfers = Vec::new();
        let mut refused_rows = Vec::new();
        for kind in kinds {
            for asset in &assets {
                let deposit = kind == v1::ExternalTransferKind::Deposit as i32;
                let mut query = vec![("limit", r.limit.to_string())];
                if let Some(asset) = asset {
                    query.push(("coin", (*asset).clone()));
                }
                let response = self
                    .value(
                        if deposit {
                            E::SpotDepositHistory
                        } else {
                            E::SpotWithdrawalHistory
                        },
                        query,
                    )
                    .await?;
                let native = rows(&response).map_err(|d| self.bad(d))?;
                if native.len() >= r.limit as usize {
                    return Err(DispatchFailure::operation(unsupported_failure(v1::ExecutionOperation::ExternalTransferHistory,"MEXC recent external-transfer history reached its native count and supplies no continuation; a clipped list cannot establish this read")));
                }
                for row in native {
                    let read = || -> Result<v1::ExternalTransferRecord, String> {
                        let status = integer(row, "status")?;
                        let asset = token(row, "coin")?;
                        Ok(v1::ExternalTransferRecord {
                            account: r.account.clone(),
                            kind,
                            asset: asset.clone(),
                            amount: Some(amount(row, "amount")?),
                            status: match (deposit, status) {
                                (true, 5 | 12) | (false, 7) => {
                                    Some(v1::ExternalTransferStatus::Completed as i32)
                                }
                                (true, 7) | (false, 8) => {
                                    Some(v1::ExternalTransferStatus::Failed as i32)
                                }
                                (false, 9) => Some(v1::ExternalTransferStatus::Canceled as i32),
                                _ => None,
                            },
                            source_status: status.to_string(),
                            transaction_id: row
                                .get("txId")
                                .filter(|v| !v.is_null())
                                .map(text)
                                .transpose()?,
                            network: row
                                .get("network")
                                .filter(|v| !v.is_null())
                                .map(text)
                                .transpose()?,
                            address: row
                                .get("address")
                                .filter(|v| !v.is_null())
                                .map(text)
                                .transpose()?,
                            update_time: Some(source_time(integer(
                                row,
                                if deposit { "insertTime" } else { "updateTime" },
                            )?)),
                            exchange_transfer_id: row
                                .get("id")
                                .filter(|v| !v.is_null())
                                .map(text)
                                .transpose()?,
                            fee: optional_amount(row, "transactionFee")?,
                            fee_asset: (!deposit).then_some(asset),
                            namespace: None,
                        })
                    };
                    match read() {
                        Ok(record) => transfers.push(record),
                        Err(d) => refused_rows.push(refusal(row, d)),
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
    async fn subaccounts(
        &self,
        r: &v1::GetSubAccountsRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let page = match &r.continuation {
            Some(c) => std::str::from_utf8(&c.native_cursor)
                .ok()
                .and_then(|s| s.parse::<u32>().ok())
                .ok_or_else(|| {
                    plan_error(
                        "MEXC subaccount cursor is not a page number".to_owned(),
                        None,
                    )
                })?,
            None => 1,
        };
        let size = r.page_size.min(200);
        let response = self
            .value(
                E::SpotSubAccounts,
                vec![("page", page.to_string()), ("limit", size.to_string())],
            )
            .await?;
        let native = rows(field(&response, "subAccounts").map_err(|d| self.bad(d))?)
            .map_err(|d| self.bad(d))?;
        let records = native
            .iter()
            .map(|row| {
                Ok(v1::SubAccountRecord {
                    account: Some(v1::AccountIdentity {
                        venue: self.account.venue,
                        account_uid: token(row, "uid")?,
                    }),
                    native_status: Some(field(row, "isFreeze")?.to_string()),
                    created_at: Some(source_time(integer(row, "createTime")?)),
                })
            })
            .collect::<Result<Vec<_>, String>>()
            .map_err(|d| self.bad(d))?;
        let continuation = (native.len() >= size as usize).then(|| v1::SubAccountContinuation {
            native_cursor: (page + 1).to_string().into_bytes(),
            query_fingerprint_sha256: r.query_fingerprint(),
        });
        Ok(ExecutionReply::GetSubAccounts(v1::GetSubAccountsResult {
            outcome: Some(v1::get_sub_accounts_result::Outcome::Page(
                v1::SubAccountPage {
                    master_account: r.master_account.clone(),
                    records,
                    continuation,
                    observed_at: Some(producer_timestamp_ms(now_ms(None)?)),
                },
            )),
        }))
    }
    async fn conditionals(
        &self,
        r: &v1::GetConditionalOrdersRequest,
        call: &ExecutionCall,
    ) -> Result<ExecutionReply, DispatchFailure> {
        whole_account(r.context.as_ref()).map_err(|d| self.unsupported(call, d))?;
        let stop=match r.native_kinds.as_slice(){[kind] if kind=="stop"=>true,[kind] if kind=="plan"=>false,_=>return Err(self.unsupported(call,"select exactly one MEXC native kind, plan or stop, for its independently paged list"))};
        let (start, end) = window(r.start_time.as_ref(), r.end_time_exclusive.as_ref())
            .map_err(|d| self.bad(d))?;
        let cursor = Cursor::read(r.continuation.as_ref()).map_err(|d| self.bad(d))?;
        let size = r.page_size.min(100);
        let mut query = vec![
            ("start_time", start.to_string()),
            ("end_time", (end - 1).to_string()),
            ("page_num", cursor.page.to_string()),
            ("page_size", size.to_string()),
        ];
        if let Some(i) = &r.instrument {
            query.push(("symbol", native_symbol(i).map_err(|d| self.bad(d))?));
        }
        let response = self
            .value(
                if stop {
                    E::FuturesStopOrders
                } else {
                    E::FuturesPlanOrders
                },
                query,
            )
            .await?;
        let native = rows(payload(&response).map_err(|d| self.bad(d))?).map_err(|d| self.bad(d))?;
        let continuation = next_private(
            native,
            size,
            &cursor,
            (r.start_time.clone(), r.end_time_exclusive.clone()),
            r.query_fingerprint(),
            "id",
        )
        .map_err(|d| self.bad(d))?;
        let now = producer_timestamp_ms(now_ms(None)?);
        // Asked before the rows are read: once true, a row's catalog miss is real.
        let catalog_read =
            super::catalog::futures_catalog_read().map_err(|e| self.bad(e.to_string()))?;
        let mut records = Vec::new();
        let mut refused_rows = Vec::new();
        for row in native {
            match conditional_record(
                row,
                r.account_scope.as_ref().expect("scope"),
                r.instrument.as_ref(),
                stop,
                &now,
            ) {
                Ok(record) => {
                    let id = token(row, "id").expect("decoded conditional ID");
                    if !r
                        .continuation
                        .as_ref()
                        .is_some_and(|c| c.boundary_native_ids.contains(&id))
                    {
                        records.push(record);
                    }
                }
                Err(_) if !catalog_read => return Err(catalog_not_read_failure(None)),
                Err(d) => refused_rows.push(refusal(row, d)),
            }
        }
        Ok(ExecutionReply::GetConditionalOrders(
            v1::GetConditionalOrdersResult {
                outcome: Some(v1::get_conditional_orders_result::Outcome::Page(
                    v1::ConditionalOrderPage {
                        account_scope: r.account_scope.clone(),
                        records,
                        continuation,
                        observed_at: Some(now),
                        refused_rows,
                        freshness: None,
                    },
                )),
            },
        ))
    }
}

pub(super) fn native_symbol(i: &v1::InstrumentIdentity) -> Result<String, String> {
    if i.market_type == v1::MarketType::Spot as i32 {
        Ok(i.venue_symbol.clone())
    } else {
        super::mexc_futures_wire_symbol(&i.venue_symbol)
            .ok_or_else(|| "MEXC futures requires a USDT contract".to_owned())
    }
}
fn wallet(wallet: i32) -> Result<&'static str, DispatchFailure> {
    match v1::WalletKind::try_from(wallet) {
        Ok(v1::WalletKind::Spot) => Ok("SPOT"),
        Ok(v1::WalletKind::Futures) => Ok("FUTURES"),
        _ => Err(DispatchFailure::operation(unsupported_failure(
            v1::ExecutionOperation::TransferHistory,
            "MEXC transfer history serves spot and futures wallets",
        ))),
    }
}
fn window(
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
) -> Result<(i64, i64), String> {
    Ok((
        crate::venue::historical::contract_timestamp_ceil_ms(start.expect("validated start"))
            .map_err(|e| e.to_string())?,
        crate::venue::historical::contract_timestamp_ceil_ms(end.expect("validated end"))
            .map_err(|e| e.to_string())?,
    ))
}
fn transfer_retention_start_ms(server_ms: i64) -> Result<i64, String> {
    let observed =
        time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(server_ms) * 1_000_000)
            .map_err(|e| e.to_string())?;
    let mut year = observed.year();
    let mut month = observed.month();
    for _ in 0..6 {
        if month == time::Month::January {
            year -= 1;
        }
        month = month.previous();
    }
    let date = time::Date::from_calendar_date(year, month, observed.day().min(month.length(year)))
        .map_err(|e| e.to_string())?;
    let retained = observed.replace_date(date);
    Ok(retained.unix_timestamp() * 1_000 + i64::from(retained.millisecond()))
}
fn whole_account(context: Option<&v1::ReadContext>) -> Result<(), &'static str> {
    if context.expect("validated context").whole_account {
        Ok(())
    } else {
        Err("MEXC supplies no namespace provenance for this account-wide fact; select whole_account")
    }
}
pub(super) fn check_success(response: &Value) -> Result<(), String> {
    if response.get("success") == Some(&Value::Bool(true))
        && response.get("code") == Some(&Value::from(0))
    {
        Ok(())
    } else {
        Err(format!("MEXC reports {response}"))
    }
}
#[derive(Serialize, Deserialize)]
struct Cursor {
    page: u32,
}
impl Cursor {
    fn read(c: Option<&v1::PrivateHistoryContinuation>) -> Result<Self, String> {
        match c {
            Some(c) => serde_json::from_slice(&c.native_cursor).map_err(|e| e.to_string()),
            None => Ok(Self { page: 1 }),
        }
    }
}
fn next_private(
    native: &[Value],
    size: u32,
    cursor: &Cursor,
    window: (Option<v1::Timestamp>, Option<v1::Timestamp>),
    fingerprint: Vec<u8>,
    id_key: &str,
) -> Result<Option<v1::PrivateHistoryContinuation>, String> {
    if native.len() < size as usize {
        return Ok(None);
    }
    let next = Cursor {
        page: cursor.page + 1,
    };
    Ok(Some(v1::PrivateHistoryContinuation {
        start_time: window.0,
        end_time_exclusive: window.1,
        query_fingerprint_sha256: fingerprint,
        native_cursor: serde_json::to_vec(&next).map_err(|e| e.to_string())?,
        boundary_native_ids: native
            .iter()
            .map(|r| token(r, id_key))
            .collect::<Result<_, _>>()?,
    }))
}
fn refusal(row: &Value, detail: String) -> v1::RowRefusal {
    v1::RowRefusal {
        row: row.to_string(),
        problem: Some(crate::venue::language::dependency_problem(&detail)),
        instrument: None,
    }
}
pub(super) fn instrument(
    row: &Value,
    requested: Option<&v1::InstrumentIdentity>,
) -> Result<v1::InstrumentIdentity, String> {
    let native = token(row, "symbol")?;
    let base = native
        .strip_suffix("_USDT")
        .ok_or_else(|| "MEXC history names a contract outside the USDT lane".to_owned())?;
    super::catalog::futures_contract(&native)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "MEXC history contract has no catalog entry".to_owned())?;
    let i = v1::InstrumentIdentity {
        venue: v1::ExiVenue::Mexc as i32,
        market_type: v1::MarketType::Futures as i32,
        instrument_id: format!("instrument://mexc/futures/{base}USDT"),
        venue_symbol: format!("{base}USDT"),
    };
    if requested.is_some_and(|r| r != &i) {
        return Err("MEXC history names another requested instrument".to_owned());
    }
    Ok(i)
}
pub(super) fn position_record(
    row: &Value,
    scope: &v1::ExecutionAccountScope,
    requested: Option<&v1::InstrumentIdentity>,
    time: i64,
) -> Result<v1::PositionHistoryRecord, String> {
    Ok(v1::PositionHistoryRecord {
        account_scope: Some(scope.clone()),
        instrument: Some(instrument(row, requested)?),
        native_id: token(row, "positionId")?,
        native_kind: token(row, "state")?,
        source_time: Some(source_time(time)),
        entry_price: optional_amount(row, "openAvgPrice")?,
        exit_price: optional_amount(row, "closeAvgPrice")?,
        quantity: optional_amount(row, "closeVol")?
            .map(|v| quantity(v, v1::HistoricalValueUnit::Contracts, None)),
        realized_pnl: optional_amount(row, "realised")?,
        settlement_asset: Some("USDT".to_owned()),
        ..Default::default()
    })
}
fn conditional_id(s: &v1::ConditionalOrderSelector) -> Result<(bool, String), String> {
    let id=match s.id.as_ref().expect("selector ID"){v1::conditional_order_selector::Id::NativeConditionalId(id)=>id,_=>return Err("MEXC plan/stop routes have no client-ID lookup; use the returned native conditional ID".to_owned())};
    for prefix in ["stop:"] {
        if let Some(id) = id.strip_prefix(prefix) {
            return Ok((true, id.to_owned()));
        }
    }
    id.strip_prefix("plan:").map(|id|(false,id.to_owned())).ok_or_else(|| "select plan:<native ID> or stop:<native ID>; these are different native identity domains".to_owned())
}
pub(super) fn conditional_record(
    row: &Value,
    scope: &v1::ExecutionAccountScope,
    requested: Option<&v1::InstrumentIdentity>,
    stop: bool,
    observed: &v1::Timestamp,
) -> Result<v1::ConditionalOrderRecord, String> {
    let i = instrument(row, requested)?;
    let child = row
        .get(if stop { "placeOrderId" } else { "orderId" })
        .filter(|v| !v.is_null())
        .map(text)
        .transpose()?
        .filter(|s| s != "0");
    Ok(v1::ConditionalOrderRecord {
        selector: Some(v1::ConditionalOrderSelector {
            account_scope: Some(scope.clone()),
            instrument: Some(i.clone()),
            id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
                format!(
                    "{}:{}",
                    if stop { "stop" } else { "plan" },
                    token(row, "id")?
                ),
            )),
            kind: None,
        }),
        specification: None,
        native_status: Some(token(row, "state")?),
        child_orders: child
            .map(|id| {
                vec![v1::OrderReference {
                    account_scope: Some(scope.clone()),
                    instrument: Some(i),
                    client_order_id: None,
                    exchange_order_id: Some(id),
                }]
            })
            .unwrap_or_default(),
        observed_at: Some(observed.clone()),
        source_time: Some(source_time(integer(row, "updateTime")?)),
        parent_client_conditional_id: None,
    })
}

fn fee_bps(
    rate: &v1::ExactDecimal,
) -> Result<(v1::ExactDecimal, Option<v1::ExactDecimal>), String> {
    let bps = crate::venue::multiply_decimal_power_of_ten(rate, 4).map_err(|e| e.to_string())?;
    let zero = crate::venue::parse_venue_decimal(b"0").expect("zero decimal");
    if crate::venue::compare_venue_decimals(&bps, &zero).map_err(|e| e.to_string())?
        == std::cmp::Ordering::Less
    {
        Ok((
            zero,
            Some(crate::venue::negate_venue_decimal(&bps).map_err(|e| e.to_string())?),
        ))
    } else {
        Ok((bps, None))
    }
}
