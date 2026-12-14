use crate::venue::dispatch::{naming_instrument, row_refusal};
use crate::venue::historical::finish_time_page;
use crate::venue::WireToken;
use crate::venue::{
    authenticated_from_slice, is_zero_decimal, multiply_decimal_power_of_ten, OrderProvenance,
    VenueDecimalError, VenueOrderState,
};
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{
    parse_exact_decimal_token, ContractValidationError, ExactDecimalWireError, ValidateContract,
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BinanceResponseDecodeError {
    #[error("invalid Binance JSON response: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid Binance decimal field {field}: {source}")]
    Decimal {
        field: &'static str,
        #[source]
        source: ExactDecimalWireError,
    },
    #[error("Binance response is missing required field {0}")]
    Missing(&'static str),
    #[error("Binance response contains unsupported {field} value {value:?}")]
    Unsupported { field: &'static str, value: String },
    #[error("Binance response symbol {actual:?} does not match requested symbol {expected:?}")]
    SymbolMismatch { expected: String, actual: String },
    #[error("Binance response timestamp must be nonnegative")]
    InvalidTimestamp,
    #[error("Binance funding income is not chronological")]
    FundingIncomeChronology,
    #[error("funding income cannot advance within the venue page limit")]
    FundingIncomeCannotAdvance,
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error("Binance decimal conversion failed: {0}")]
    DecimalConversion(#[from] VenueDecimalError),
    #[error("fill order is unattributed: {0}")]
    Unattributed(String),
}

pub struct BinanceExecutionResponseDecoder;

type FundingIncomeIdentity = (i64, String, String);

pub(super) struct BinanceFundingIncomePage {
    pub batch: v1::FundingIncomeBatch,
    pub next: Option<(i64, Vec<FundingIncomeIdentity>)>,
}

/// Binance names liquidation and ADL orders by these published native ids.
pub(super) fn forced_cause(client_order_id: &str) -> Option<i32> {
    if client_order_id.starts_with("autoclose-") {
        Some(v1::ForcedExecutionCause::Liquidation as i32)
    } else if client_order_id == "adl_autoclose" {
        Some(v1::ForcedExecutionCause::Adl as i32)
    } else {
        None
    }
}

/// One universal-transfer history page read for a transfer id.
pub struct BinanceTransferPage {
    pub transfer: Option<v1::TransferRecord>,
    pub more: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BinanceExecutionConstraintSnapshot {
    pub price_tick: v1::ExactDecimal,
    pub quantity_step: v1::ExactDecimal,
    pub minimum_quantity: v1::ExactDecimal,
    pub minimum_notional: Option<v1::ExactDecimal>,
    pub maximum_quantity: v1::ExactDecimal,
    pub venue_symbol_live_order_cap: Option<u32>,
}

impl BinanceExecutionResponseDecoder {
    /// What Binance states about the key: each enabled permission flag, the IP
    /// restriction, the withdrawal flag and the trading-authority expiry it
    /// reports for a key without an IP restriction.
    pub fn decode_key_statement(
        body: &[u8],
    ) -> Result<crate::venue::execution_seam::KeyStatement, BinanceResponseDecodeError> {
        let value: serde_json::Value = authenticated_from_slice(body)?;
        let root = value
            .as_object()
            .ok_or(BinanceResponseDecodeError::Missing("apiRestrictions"))?;
        let flag = |name: &'static str| root.get(name).and_then(serde_json::Value::as_bool);
        let permissions = root
            .iter()
            .filter(|(name, value)| {
                (name.starts_with("enable") || name.starts_with("permits"))
                    && value.as_bool() == Some(true)
            })
            .map(|(name, _)| name.clone())
            .collect();
        let expires_at_ms = match root.get("tradingAuthorityExpirationTime") {
            None | Some(serde_json::Value::Null) => None,
            Some(value) => Some(value.as_i64().filter(|ms| *ms >= 0).ok_or_else(|| {
                BinanceResponseDecodeError::Unsupported {
                    field: "tradingAuthorityExpirationTime",
                    value: value.to_string(),
                }
            })?),
        };
        Ok(crate::venue::execution_seam::KeyStatement {
            permissions,
            expires_at_ms,
            ip_restricted: flag("ipRestrict"),
            withdrawals_enabled: flag("enableWithdrawals"),
            venue_account_id: None,
        })
    }

    /// The `uid` the spot account read states for the key's account.
    pub fn decode_account_uid(body: &[u8]) -> Result<Option<String>, BinanceResponseDecodeError> {
        let value: serde_json::Value = authenticated_from_slice(body)?;
        match value.get("uid") {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::Number(uid)) => Ok(Some(uid.to_string())),
            Some(serde_json::Value::String(uid)) if !uid.trim().is_empty() => {
                Ok(Some(uid.trim().to_owned()))
            }
            Some(other) => Err(BinanceResponseDecodeError::Unsupported {
                field: "uid",
                value: other.to_string(),
            }),
        }
    }

    /// One symbol's rules from the market's public exchange information. Spot
    /// names its notional floor `minNotional` and its order cap `maxNumOrders`;
    /// futures names them `notional` and `limit`.
    pub fn decode_execution_constraints(
        market: v1::MarketType,
        symbol: &str,
        body: &[u8],
    ) -> Result<BinanceExecutionConstraintSnapshot, BinanceResponseDecodeError> {
        let value: serde_json::Value = authenticated_from_slice(body)?;
        let symbols = value
            .get("symbols")
            .and_then(serde_json::Value::as_array)
            .ok_or(BinanceResponseDecodeError::Missing("symbols"))?;
        let row = symbols
            .iter()
            .find(|row| row.get("symbol").and_then(serde_json::Value::as_str) == Some(symbol))
            .ok_or(BinanceResponseDecodeError::Missing(
                "exchange-info row for requested symbol",
            ))?;
        let filters = row
            .get("filters")
            .and_then(serde_json::Value::as_array)
            .ok_or(BinanceResponseDecodeError::Missing("filters"))?;
        let price = unique_filter(filters, "PRICE_FILTER")?;
        let lot = unique_filter(filters, "LOT_SIZE")?;
        let (notional_filters, notional_field, cap_field): (&[&str], _, _) = match market {
            v1::MarketType::Spot => (&["NOTIONAL", "MIN_NOTIONAL"], "minNotional", "maxNumOrders"),
            v1::MarketType::Futures => (&["MIN_NOTIONAL"], "notional", "limit"),
            v1::MarketType::Unspecified => {
                return Err(BinanceResponseDecodeError::Unsupported {
                    field: "market",
                    value: format!("{market:?}"),
                })
            }
        };
        // A filter the symbol does not publish is an absent rule.
        let minimum_notional = notional_filters
            .iter()
            .find_map(|name| {
                filters
                    .iter()
                    .find(|filter| filter_type(filter) == Some(*name))
            })
            .map(|filter| exact_decimal_field(filter, notional_field))
            .transpose()?;
        let venue_symbol_live_order_cap = filters
            .iter()
            .find(|filter| filter_type(filter) == Some("MAX_NUM_ORDERS"))
            .map(|filter| {
                filter
                    .get(cap_field)
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|value| u32::try_from(value).ok())
                    .filter(|value| *value > 0)
                    .ok_or(BinanceResponseDecodeError::Missing("MAX_NUM_ORDERS value"))
            })
            .transpose()?;
        Ok(BinanceExecutionConstraintSnapshot {
            price_tick: exact_decimal_field(price, "tickSize")?,
            quantity_step: exact_decimal_field(lot, "stepSize")?,
            minimum_quantity: exact_decimal_field(lot, "minQty")?,
            minimum_notional,
            maximum_quantity: exact_decimal_field(lot, "maxQty")?,
            venue_symbol_live_order_cap,
        })
    }

    pub(super) fn decode_amended_spot_order(
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, BinanceResponseDecodeError> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Amended {
            transact_time: i64,
            amended_order: AmendedOrder,
        }
        #[derive(Deserialize)]
        struct AmendedOrder {
            #[serde(flatten)]
            order: OrderWire,
            qty: String,
        }
        let response: Amended = authenticated_from_slice(body)?;
        let mut order = response.amended_order.order;
        order.orig_qty = Some(response.amended_order.qty);
        order.transact_time = Some(response.transact_time);
        order_record(
            scope,
            instrument,
            Some(order.client_order_id.clone()),
            order,
            observed_at_ms,
            None,
        )
    }

    pub fn decode_order_acknowledgement(
        request: &v1::PlaceOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, BinanceResponseDecodeError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("instrument"))?;
        let wire: OrderWire = authenticated_from_slice(body)?;
        ensure_symbol(instrument, &wire.symbol)?;
        order_record(
            scope,
            instrument,
            Some(wire.client_order_id.clone()),
            wire,
            observed_at_ms,
            None,
        )
    }

    pub fn decode_cancel_order(
        request: &v1::CancelOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::CancelOrderSuccess, BinanceResponseDecodeError> {
        request.validate_contract()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("order"))?;
        let scope = selector
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let instrument = selector
            .instrument
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("instrument"))?;
        let mut answer: serde_json::Value = authenticated_from_slice(body)?;
        let wire: OrderWire = match order_list_reports(&mut answer) {
            Some(reports) => serde_json::from_value::<Vec<OrderWire>>(reports)?
                .into_iter()
                .find(|report| names_order(selector, report))
                .ok_or(BinanceResponseDecodeError::Missing(
                    "orderReports entry for the requested order",
                ))?,
            // The row is read from the body so a refusal keeps its position.
            None => authenticated_from_slice(body)?,
        };
        ensure_symbol(instrument, &wire.symbol)?;
        let client_order_id =
            wire.orig_client_order_id
                .clone()
                .or_else(|| match &selector.order_id {
                    Some(v1::order_selector::OrderId::ClientOrderId(value)) => Some(value.clone()),
                    Some(v1::order_selector::OrderId::ExchangeOrderId(_)) | None => {
                        Some(wire.client_order_id.clone())
                    }
                });
        let order = order_record(
            scope,
            instrument,
            client_order_id,
            wire,
            observed_at_ms,
            None,
        )?;
        let success = v1::CancelOrderSuccess { order: Some(order) };
        success.validate_contract()?;
        Ok(success)
    }

    pub fn decode_cancel_replace(
        request: &v1::CancelReplaceOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::CancelReplaceOrderSuccess, BinanceResponseDecodeError> {
        request.validate_contract()?;
        let selector = request
            .canceled_order
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("canceled_order"))?;
        let scope = selector
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let instrument = selector
            .instrument
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("instrument"))?;
        let document: serde_json::Value = authenticated_from_slice(body)?;
        let payload = document.get("data").unwrap_or(&document);
        let wire: CancelReplaceWire = serde_json::from_value(payload.clone())?;
        let cancel_status = cancel_replace_leg_status("cancelResult", &wire.cancel_result)?;
        let replacement_status =
            cancel_replace_leg_status("newOrderResult", &wire.new_order_result)?;
        if let Some(symbol) = wire.cancel_response.symbol.as_deref() {
            ensure_symbol(instrument, symbol)?;
        }
        if let Some(symbol) = wire.new_order_response.symbol.as_deref() {
            ensure_symbol(instrument, symbol)?;
        }
        let canceled_client_order_id = wire
            .cancel_response
            .orig_client_order_id
            .clone()
            .or_else(|| wire.cancel_response.client_order_id.clone())
            .or_else(|| match &selector.order_id {
                Some(v1::order_selector::OrderId::ClientOrderId(value)) => Some(value.clone()),
                Some(v1::order_selector::OrderId::ExchangeOrderId(_)) | None => None,
            });
        let replacement_client_order_id = wire
            .new_order_response
            .client_order_id
            .clone()
            .unwrap_or_else(|| request.replacement_client_order_id.clone());
        if replacement_client_order_id != request.replacement_client_order_id {
            return Err(BinanceResponseDecodeError::Unsupported {
                field: "newOrderResponse.clientOrderId",
                value: replacement_client_order_id,
            });
        }
        let canceled_order = cancel_replace_leg_order(
            scope,
            instrument,
            &wire.cancel_response,
            cancel_status,
            canceled_client_order_id,
            observed_at_ms,
        )?;
        let replacement_order = cancel_replace_leg_order(
            scope,
            instrument,
            &wire.new_order_response,
            replacement_status,
            Some(request.replacement_client_order_id.clone()),
            observed_at_ms,
        )?;
        if cancel_status == v1::CancelReplaceLegStatus::Success && canceled_order.is_none() {
            return Err(BinanceResponseDecodeError::Missing(
                "cancelResponse.orderId",
            ));
        }
        if replacement_status == v1::CancelReplaceLegStatus::Success && replacement_order.is_none()
        {
            return Err(BinanceResponseDecodeError::Missing(
                "newOrderResponse.orderId",
            ));
        }
        let success = v1::CancelReplaceOrderSuccess {
            cancel_submission_acknowledgement: None,
            replacement_failure: None,
            canceled_order,
            cancel_status: cancel_status as i32,
            replacement_order,
            replacement_status: replacement_status as i32,
            replacement_acknowledgement: None,
        };
        success.validate_contract()?;
        Ok(success)
    }

    pub fn decode_order_record(
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, BinanceResponseDecodeError> {
        scope.validate_contract()?;
        instrument.validate_contract()?;
        let wire: OrderWire = authenticated_from_slice(body)?;
        order_record(
            scope,
            instrument,
            Some(wire.client_order_id.clone()),
            wire,
            observed_at_ms,
            None,
        )
    }

    pub fn decode_open_orders(
        scope: &v1::ExecutionAccountScope,
        requested_instrument: Option<&v1::InstrumentIdentity>,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecordBatch, BinanceResponseDecodeError> {
        scope.validate_contract()?;
        if let Some(instrument) = requested_instrument {
            instrument.validate_contract()?;
        }
        let rows: Vec<serde_json::Value> = authenticated_from_slice(body)?;
        let mut orders = Vec::with_capacity(rows.len());
        let mut refused_rows = Vec::new();
        for row in rows {
            // The symbol resolves to an instrument before the order record is
            // built; a refusal after that point names it.
            let mut instrument = None;
            let decoded = serde_json::from_value::<OrderWire>(row.clone())
                .map_err(BinanceResponseDecodeError::from)
                .and_then(|wire| {
                    let resolved = match requested_instrument {
                        Some(value) => value.clone(),
                        None => instrument_for_scope(scope, &wire.symbol)?,
                    };
                    instrument = Some(resolved.clone());
                    let client_order_id = Some(wire.client_order_id.clone());
                    let record = order_record(
                        scope,
                        &resolved,
                        client_order_id,
                        wire,
                        observed_at_ms,
                        None,
                    )?;
                    record.validate_contract()?;
                    Ok(record)
                });
            match decoded {
                Ok(record) => orders.push(record),
                Err(error) => refused_rows.push(naming_instrument(
                    row_refusal(row.to_string(), &error.to_string()),
                    instrument.as_ref(),
                )),
            }
        }
        orders.sort_by(|left, right| {
            let left = left.order.as_ref().expect("decoded order has reference");
            let right = right.order.as_ref().expect("decoded order has reference");
            left.instrument
                .as_ref()
                .expect("decoded order has instrument")
                .venue_symbol
                .cmp(
                    &right
                        .instrument
                        .as_ref()
                        .expect("decoded order has instrument")
                        .venue_symbol,
                )
                .then_with(|| left.exchange_order_id.cmp(&right.exchange_order_id))
        });
        let batch = v1::OrderRecordBatch {
            orders,
            observed_at: Some(producer_timestamp(observed_at_ms)?),

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    /// Spot answers with each order it cancelled, an open order list as the
    /// list. A report the venue has not made terminal is a cancellation
    /// submission, not a cancelled order. Futures answers with a bare
    /// acknowledgement that names no order and no count.
    pub fn decode_cancel_all(
        request: &v1::CancelAllOrdersRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<Vec<v1::CancelOrderResult>, BinanceResponseDecodeError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("instrument"))?;
        let value: serde_json::Value = authenticated_from_slice(body)?;
        let result = |wire: OrderWire| -> Result<_, BinanceResponseDecodeError> {
            let order_id = wire.order_id.as_string();
            let venue_status = wire.status.clone();
            let client_order_id = wire
                .orig_client_order_id
                .clone()
                .or_else(|| Some(wire.client_order_id.clone()));
            let order = order_record(
                scope,
                instrument,
                client_order_id,
                wire,
                observed_at_ms,
                None,
            )?;
            let outcome = if order.state == v1::OrderState::Terminal as i32 {
                v1::cancel_order_result::Outcome::Canceled(Box::new(v1::CancelOrderSuccess {
                    order: Some(order),
                }))
            } else {
                v1::cancel_order_result::Outcome::Submitted(Box::new(
                    v1::CancelSubmissionAcknowledgement {
                        order: Some(v1::OrderSelector {
                            account_scope: Some(scope.clone()),
                            instrument: Some(instrument.clone()),
                            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(order_id)),
                        }),
                        venue_status,
                        observed_at: Some(producer_timestamp(observed_at_ms)?),
                        source_time: None,
                    },
                ))
            };
            let result = v1::CancelOrderResult {
                outcome: Some(outcome),
                record_problem: None,
                identity_reads: Vec::new(),
            };
            result.validate_contract()?;
            Ok(result)
        };
        match value {
            serde_json::Value::Array(rows) => {
                let mut results = Vec::with_capacity(rows.len());
                for mut row in rows {
                    match order_list_reports(&mut row) {
                        Some(reports) => {
                            for wire in serde_json::from_value::<Vec<OrderWire>>(reports)? {
                                results.push(result(wire)?);
                            }
                        }
                        None => results.push(result(serde_json::from_value(row)?)?),
                    }
                }
                Ok(results)
            }
            serde_json::Value::Object(fields)
                if fields.get("code").and_then(serde_json::Value::as_i64) == Some(200) =>
            {
                Ok(Vec::new())
            }
            other => Err(BinanceResponseDecodeError::Unsupported {
                field: "cancel-all response",
                value: other.to_string(),
            }),
        }
    }

    pub fn decode_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::AccountSnapshot, BinanceResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let wire: AccountWire = authenticated_from_slice(body)?;
        let wallet = wallet(scope)?;
        let (balances, refused_rows) = account_balances(wallet, &wire, &[])?;
        let source_update_time = match (wallet, wire.update_time) {
            (v1::WalletKind::Spot, Some(update_time_ms)) => {
                Some(source_transaction_timestamp(update_time_ms)?)
            }
            _ => None,
        };
        let snapshot = v1::AccountSnapshot {
            account_scope: Some(scope.clone()),
            observed_at: Some(producer_timestamp(observed_at_ms)?),
            permissions: Some(account_permissions(&wire)),
            totals: account_totals(wallet, &wire)?,
            balances,
            positions: Vec::new(),
            source_update_time,

            freshness: None,

            snapshot_time: None,
            refused_rows,
        };
        Ok(snapshot)
    }

    pub fn decode_balances(
        request: &v1::GetBalancesRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::BalanceBatch, BinanceResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let wire: AccountWire = authenticated_from_slice(body)?;
        let (balances, refused_rows) = account_balances(wallet(scope)?, &wire, &request.assets)?;
        let batch = v1::BalanceBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(producer_timestamp(observed_at_ms)?),
            balances,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_positions(
        request: &v1::GetPositionsRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::PositionBatch, BinanceResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let rows: Vec<serde_json::Value> = authenticated_from_slice(body)?;
        let mut positions = Vec::new();
        let mut refused_rows = Vec::new();
        for row in rows {
            let mut instrument = request.instrument.clone();
            let decoded = match serde_json::from_value::<PositionWire>(row.clone()) {
                Ok(wire) if instrument.is_none() => {
                    // A whole-wallet position read names each row's instrument
                    // from the symbol the row states, before its fields decode.
                    let resolved = futures_instrument(&wire.symbol);
                    instrument = Some(resolved.clone());
                    position_record_wire(request, wire, &resolved)
                }
                Ok(wire) => position_record_wire(
                    request,
                    wire,
                    instrument
                        .as_ref()
                        .expect("a named read has its instrument"),
                ),
                Err(error) => Err(error.into()),
            };
            match decoded {
                Ok(Some(position)) => positions.push(position),
                Ok(None) => {}
                Err(error) => refused_rows.push(naming_instrument(
                    row_refusal(row.to_string(), &error.to_string()),
                    instrument.as_ref(),
                )),
            }
        }
        positions.sort_by(|left, right| {
            left.instrument
                .as_ref()
                .expect("decoded position instrument")
                .venue_symbol
                .cmp(
                    &right
                        .instrument
                        .as_ref()
                        .expect("decoded position instrument")
                        .venue_symbol,
                )
                .then_with(|| left.position_side.cmp(&right.position_side))
        });
        let batch = v1::PositionBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(producer_timestamp(observed_at_ms)?),
            positions,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    /// The fill page, each row on its own. A row whose order's client identity
    /// is neither recorded nor read is refused with the reason `unattributed`
    /// holds for its order, or a missing identity.
    pub fn decode_fills(
        request: &v1::GetFillsRequest,
        client_order_ids: &BTreeMap<String, String>,
        unattributed: &BTreeMap<String, String>,
        body: &[u8],
    ) -> Result<v1::FillBatch, BinanceResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("instrument"))?;
        let rows: Vec<serde_json::Value> = authenticated_from_slice(body)?;
        let mut fills = Vec::with_capacity(rows.len());
        let mut refused_rows = Vec::new();
        for row in rows {
            match fill_record(request, instrument, client_order_ids, unattributed, &row) {
                Ok(fill) => fills.push(fill),
                Err(error) => refused_rows.push(naming_instrument(
                    row_refusal(row.to_string(), &error.to_string()),
                    Some(instrument),
                )),
            }
        }
        fills.sort_by(|left, right| {
            left.transact_time
                .as_ref()
                .expect("decoded fill timestamp")
                .epoch_value
                .cmp(
                    &right
                        .transact_time
                        .as_ref()
                        .expect("decoded fill timestamp")
                        .epoch_value,
                )
                .then_with(|| left.trade_id.cmp(&right.trade_id))
        });
        let batch = v1::FillBatch {
            native_entries: Vec::new(),
            native_entries_only: false,

            account_scope: Some(scope.clone()),
            fills,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    /// The venue order ids a fill page names, from the rows that parse; a row
    /// that does not parse is refused by `decode_fills`.
    pub fn fill_exchange_order_ids(
        request: &v1::GetFillsRequest,
        body: &[u8],
    ) -> Result<BTreeSet<String>, BinanceResponseDecodeError> {
        request.validate_venue_read()?;
        let rows: Vec<serde_json::Value> = authenticated_from_slice(body)?;
        Ok(rows
            .into_iter()
            .filter_map(|row| serde_json::from_value::<FillWire>(row).ok())
            .map(|wire| wire.order_id.as_string())
            .collect())
    }

    pub(super) fn decode_funding_income_page(
        request: &v1::GetFundingIncomeRequest,
        body: &[u8],
        previous: &[FundingIncomeIdentity],
        limit: u32,
    ) -> Result<BinanceFundingIncomePage, BinanceResponseDecodeError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("instrument"))?;
        let rows: Vec<serde_json::Value> = authenticated_from_slice(body)?;
        let full = rows.len() == limit as usize;
        let mut income_rows = Vec::new();
        let mut refused_rows = Vec::new();
        let mut last_time = None;
        for row in rows {
            if let Some(time) = row["time"].as_i64() {
                if last_time.is_some_and(|previous| time < previous) {
                    return Err(BinanceResponseDecodeError::FundingIncomeChronology);
                }
                last_time = Some(time);
            }
            let identity = (|| {
                let time = row["time"]
                    .as_i64()
                    .ok_or(BinanceResponseDecodeError::Missing("time"))?;
                let kind: String = serde_json::from_value(row["incomeType"].clone())?;
                let id: WireToken = serde_json::from_value(row["tranId"].clone())?;
                Ok::<_, BinanceResponseDecodeError>((time, kind, id.as_string()))
            })();
            let identity = match identity {
                Ok(identity) => identity,
                Err(error) => {
                    refused_rows.push(row_refusal(row.to_string(), &error.to_string()));
                    continue;
                }
            };
            let parsed = funding_income_record(instrument, &row)
                .map_err(|error| row_refusal(row.to_string(), &error.to_string()));
            income_rows.push((identity, parsed));
        }
        let next = finish_time_page(
            &mut income_rows,
            previous,
            full,
            false,
            |(identity, _)| identity.clone(),
            |(time, _, _)| Some(*time),
            BinanceResponseDecodeError::FundingIncomeCannotAdvance,
        )?;
        let mut records: Vec<v1::FundingIncomeRecord> = Vec::new();
        for (_, parsed) in income_rows {
            match parsed {
                Ok(record) => {
                    if !records.iter().any(|seen| {
                        seen.income_type == record.income_type
                            && seen.transaction_id == record.transaction_id
                    }) {
                        records.push(record);
                    }
                }
                Err(refused) => refused_rows.push(refused),
            }
        }
        Ok(BinanceFundingIncomePage {
            batch: v1::FundingIncomeBatch {
                account_scope: Some(scope.clone()),
                records,
                refused_rows,
            },
            next,
        })
    }

    pub fn decode_fee_rates(
        request: &v1::GetFeeRatesRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::FeeRateSnapshot, BinanceResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("instrument"))?;
        let value: serde_json::Value = authenticated_from_slice(body)?;
        let wire: FeeWire = match value {
            serde_json::Value::Array(values) => {
                let matching = values
                    .into_iter()
                    .find(|value| {
                        value.get("symbol").and_then(serde_json::Value::as_str)
                            == Some(instrument.venue_symbol.as_str())
                    })
                    .ok_or(BinanceResponseDecodeError::Missing(
                        "trade fee row for requested symbol",
                    ))?;
                serde_json::from_value(matching)?
            }
            value @ serde_json::Value::Object(_) => serde_json::from_value(value)?,
            value => {
                return Err(BinanceResponseDecodeError::Unsupported {
                    field: "fee response",
                    value: value.to_string(),
                });
            }
        };
        ensure_symbol(instrument, &wire.symbol)?;
        let maker_fraction = wire
            .maker_commission_rate
            .as_deref()
            .or(wire.maker_commission.as_deref())
            .ok_or(BinanceResponseDecodeError::Missing("maker commission rate"))?;
        let taker_fraction = wire
            .taker_commission_rate
            .as_deref()
            .or(wire.taker_commission.as_deref())
            .ok_or(BinanceResponseDecodeError::Missing("taker commission rate"))?;
        let snapshot = v1::FeeRateSnapshot {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            maker_fee_bps: Some(multiply_decimal_power_of_ten(
                &decimal("maker commission rate", maker_fraction)?,
                4,
            )?),
            taker_fee_bps: Some(multiply_decimal_power_of_ten(
                &decimal("taker commission rate", taker_fraction)?,
                4,
            )?),
            observed_at: Some(producer_timestamp(observed_at_ms)?),
            maker_rebate_bps: None,
            taker_rebate_bps: None,
        };
        snapshot.validate_contract()?;
        Ok(snapshot)
    }

    /// One symbol's current tiers for this account, each value in the venue's
    /// spelling. A stated `notionalCoef` is carried, never applied.
    pub fn decode_leverage_brackets(
        request: &v1::GetLeverageBracketsRequest,
        body: &[u8],
        observed_at_ms: i64,
        source_endpoint: String,
        clearance_fee: Option<v1::LiquidationClearanceFee>,
    ) -> Result<v1::LeverageBracketSnapshot, BinanceResponseDecodeError> {
        request.validate_venue_read()?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("instrument"))?;
        let rows: crate::venue::OneOrMany<LeverageBracketsWire> = authenticated_from_slice(body)?;
        let [wire]: [LeverageBracketsWire; 1] =
            rows.0
                .try_into()
                .map_err(|rows: Vec<_>| BinanceResponseDecodeError::Unsupported {
                    field: "leverageBracket",
                    value: format!("{} symbols for one requested symbol", rows.len()),
                })?;
        ensure_symbol(instrument, &wire.symbol)?;
        let tiers = wire
            .brackets
            .iter()
            .map(|tier| {
                Ok(v1::RiskTier {
                    tier: tier.bracket,
                    notional_cap: Some(decimal("notionalCap", &tier.notional_cap.as_string())?),
                    notional_floor: Some(decimal(
                        "notionalFloor",
                        &tier.notional_floor.as_string(),
                    )?),
                    maintenance_margin_rate: Some(decimal(
                        "maintMarginRatio",
                        &tier.maint_margin_ratio.as_string(),
                    )?),
                    maintenance_deduction: Some(decimal("cum", &tier.cum.as_string())?),
                    maximum_leverage: Some(decimal(
                        "initialLeverage",
                        &tier.initial_leverage.as_string(),
                    )?),
                    initial_margin_rate: None,
                    ..Default::default()
                })
            })
            .collect::<Result<Vec<_>, BinanceResponseDecodeError>>()?;
        let snapshot = v1::LeverageBracketSnapshot {
            account_scope: request.account_scope.clone(),
            table: Some(v1::RiskTierTable {
                instrument: Some(instrument.clone()),
                tiers,
                observed_at: Some(producer_timestamp(observed_at_ms)?),
                source_endpoint,
                clearance_fee,
            }),
            notional_coefficient: wire
                .notional_coef
                .map(|value| decimal("notionalCoef", &value.as_string()))
                .transpose()?,
        };
        snapshot.validate_contract()?;
        Ok(snapshot)
    }

    /// The requested symbol's `liquidationFee` from USD-M `exchangeInfo`, or
    /// `None` when its row states none.
    pub fn decode_liquidation_fee(
        instrument: &v1::InstrumentIdentity,
        body: &[u8],
        source: String,
    ) -> Result<Option<v1::LiquidationClearanceFee>, BinanceResponseDecodeError> {
        let info: LiquidationFeeExchangeInfoWire = serde_json::from_slice(body)?;
        let row = info
            .symbols
            .into_iter()
            .find(|row| row.symbol == instrument.venue_symbol)
            .ok_or(BinanceResponseDecodeError::Missing(
                "exchangeInfo row for requested symbol",
            ))?;
        row.liquidation_fee
            .map(|rate| {
                Ok(v1::LiquidationClearanceFee {
                    fee: Some(v1::liquidation_clearance_fee::Fee::Rate(decimal(
                        "liquidationFee",
                        &rate,
                    )?)),
                    source: source.clone(),
                })
            })
            .transpose()
    }

    /// The universal transfer answers only its `tranId`; it states no status.
    pub fn decode_transfer(
        request: &v1::TransferRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::TransferRecord, BinanceResponseDecodeError> {
        request.validate_contract()?;
        let transaction: TransactionWire = authenticated_from_slice(body)?;
        Ok(v1::TransferRecord {
            account: request.account.clone(),
            source_wallet: request.source_wallet,
            destination_wallet: request.destination_wallet,
            asset: request.asset.clone(),
            amount: request.amount.clone(),
            exchange_transfer_id: Some(transaction.tran_id.as_string()),
            status: None,
            update_time: Some(producer_timestamp(observed_at_ms)?),
            mutation: None,

            namespace: None,
        })
    }

    /// One universal-transfer history page of `transfer_type`: the row with
    /// this transfer id when the page lists it, and whether the venue holds
    /// rows past this page.
    pub fn decode_transfer_page(
        request: &v1::GetTransferRequest,
        transfer_type: (&str, v1::WalletKind, v1::WalletKind),
        exchange_transfer_id: &str,
        page: u32,
        body: &[u8],
    ) -> Result<BinanceTransferPage, BinanceResponseDecodeError> {
        let response: TransferHistoryWire = authenticated_from_slice(body)?;
        let (type_name, source_wallet, destination_wallet) = transfer_type;
        let transfer = response
            .rows
            .into_iter()
            .find(|row| row.tran_id.as_string() == exchange_transfer_id)
            .map(|row| {
                if row.transfer_type != type_name {
                    return Err(BinanceResponseDecodeError::Unsupported {
                        field: "type",
                        value: row.transfer_type,
                    });
                }
                Ok(v1::TransferRecord {
                    account: request.account.clone(),
                    source_wallet: source_wallet as i32,
                    destination_wallet: destination_wallet as i32,
                    amount: Some(decimal("amount", &row.amount)?),
                    asset: row.asset,
                    exchange_transfer_id: Some(row.tran_id.as_string()),
                    status: transfer_status(&row.status).map(|status| status as i32),
                    update_time: Some(source_transaction_timestamp(row.timestamp)?),
                    mutation: None,

                    namespace: None,
                })
            })
            .transpose()?;
        let listed = u64::from(page) * u64::from(super::execution::TRANSFER_HISTORY_PAGE_SIZE);
        Ok(BinanceTransferPage {
            transfer,
            more: response.total > listed,
        })
    }

    /// One external-transfer history page, each row on its own.
    pub fn decode_external_transfers(
        request: &v1::GetExternalTransfersRequest,
        kind: v1::ExternalTransferKind,
        body: &[u8],
    ) -> Result<(Vec<v1::ExternalTransferRecord>, Vec<v1::RowRefusal>), BinanceResponseDecodeError>
    {
        request.validate_contract()?;
        let account = request
            .account
            .as_ref()
            .ok_or(BinanceResponseDecodeError::Missing("account"))?;
        let rows: Vec<serde_json::Value> = authenticated_from_slice(body)?;
        let mut transfers = Vec::with_capacity(rows.len());
        let mut refused_rows = Vec::new();
        for row in rows {
            // A nonempty `assets` keeps only rows naming one of them, before
            // decoding, so another asset's row can neither answer nor refuse.
            if !request.assets.is_empty()
                && !row
                    .get("coin")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|coin| request.assets.iter().any(|wanted| wanted == coin))
            {
                continue;
            }
            match external_transfer_record(account, kind, &row) {
                Ok(transfer) => transfers.push(transfer),
                Err(error) => refused_rows.push(row_refusal(row.to_string(), &error.to_string())),
            }
        }
        Ok((transfers, refused_rows))
    }
}

fn external_transfer_record(
    account: &v1::AccountIdentity,
    kind: v1::ExternalTransferKind,
    row: &serde_json::Value,
) -> Result<v1::ExternalTransferRecord, BinanceResponseDecodeError> {
    let wire: ExternalTransferWire = serde_json::from_value(row.clone())?;
    let source_status = wire.status.as_string();
    let status = external_transfer_status(kind, &source_status)?;
    let update_time = wire
        .complete_time
        .or(wire.insert_time)
        .or(wire.apply_time)
        .ok_or(BinanceResponseDecodeError::Missing(
            "completeTime/insertTime/applyTime",
        ))?;
    let transfer = v1::ExternalTransferRecord {
        account: Some(account.clone()),
        kind: kind as i32,
        asset: wire.coin,
        amount: Some(decimal("amount", &wire.amount)?),
        status: status.map(|status| status as i32),
        source_status,
        transaction_id: wire.tx_id.filter(|value| !value.is_empty()),
        network: wire.network.filter(|value| !value.is_empty()),
        address: wire.address.filter(|value| !value.is_empty()),
        update_time: Some(source_transaction_timestamp(update_time)?),
        exchange_transfer_id: None,
        fee: None,
        fee_asset: None,

        namespace: None,
    };
    transfer.validate_contract()?;
    Ok(transfer)
}

fn filter_type(value: &serde_json::Value) -> Option<&str> {
    value.get("filterType").and_then(serde_json::Value::as_str)
}

fn unique_filter<'a>(
    filters: &'a [serde_json::Value],
    expected: &'static str,
) -> Result<&'a serde_json::Value, BinanceResponseDecodeError> {
    let mut matches = filters
        .iter()
        .filter(|filter| filter_type(filter) == Some(expected));
    let value = matches
        .next()
        .ok_or(BinanceResponseDecodeError::Missing(expected))?;
    if matches.next().is_some() {
        return Err(BinanceResponseDecodeError::Unsupported {
            field: "duplicate exchange-info filter",
            value: expected.to_owned(),
        });
    }
    Ok(value)
}

fn exact_decimal_field(
    value: &serde_json::Value,
    field: &'static str,
) -> Result<v1::ExactDecimal, BinanceResponseDecodeError> {
    let token = value
        .get(field)
        .and_then(serde_json::Value::as_str)
        .ok_or(BinanceResponseDecodeError::Missing(field))?;
    parse_exact_decimal_token(token.as_bytes())
        .map_err(|source| BinanceResponseDecodeError::Decimal { field, source })
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct OrderWire {
    pub(super) symbol: String,
    pub(super) order_id: WireToken,
    pub(super) client_order_id: String,
    #[serde(default)]
    pub(super) orig_client_order_id: Option<String>,
    #[serde(default)]
    pub(super) status: Option<String>,
    #[serde(default)]
    pub(super) side: Option<String>,
    #[serde(rename = "type", default)]
    pub(super) order_type: Option<String>,
    #[serde(default)]
    pub(super) price: Option<String>,
    #[serde(default)]
    pub(super) orig_qty: Option<String>,
    #[serde(default)]
    pub(super) executed_qty: Option<String>,
    #[serde(default)]
    pub(super) cummulative_quote_qty: Option<String>,
    #[serde(default)]
    pub(super) cum_quote: Option<String>,
    #[serde(default)]
    pub(super) time_in_force: Option<String>,
    #[serde(default)]
    pub(super) good_till_date: Option<i64>,
    #[serde(default)]
    pub(super) update_time: Option<i64>,
    #[serde(default)]
    pub(super) transact_time: Option<i64>,
    #[serde(default)]
    pub(super) time: Option<i64>,
    #[serde(default)]
    pub(super) position_side: Option<String>,
    #[serde(default)]
    pub(super) reduce_only: bool,
    /// EXI's exact cumulative quote for a source that states none.
    #[serde(skip)]
    pub(super) derived_cumulative_quote: Option<v1::ExactDecimal>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CancelReplaceWire {
    cancel_result: String,
    new_order_result: String,
    #[serde(default)]
    cancel_response: CancelReplaceOrderWire,
    #[serde(default)]
    new_order_response: CancelReplaceOrderWire,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CancelReplaceOrderWire {
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    order_id: Option<WireToken>,
    #[serde(default)]
    client_order_id: Option<String>,
    #[serde(default)]
    orig_client_order_id: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    side: Option<String>,
    #[serde(rename = "type", default)]
    order_type: Option<String>,
    #[serde(default)]
    price: Option<String>,
    #[serde(default)]
    orig_qty: Option<String>,
    #[serde(default)]
    executed_qty: Option<String>,
    #[serde(default)]
    cummulative_quote_qty: Option<String>,
    #[serde(default)]
    cum_quote: Option<String>,
    #[serde(default)]
    time_in_force: Option<String>,
    #[serde(default)]
    good_till_date: Option<i64>,
    #[serde(default)]
    update_time: Option<i64>,
    #[serde(default)]
    transact_time: Option<i64>,
    #[serde(default)]
    time: Option<i64>,
    #[serde(default)]
    position_side: Option<String>,
    #[serde(default)]
    reduce_only: bool,
}

impl CancelReplaceOrderWire {
    /// The same order shape a place or query response returns.
    fn order_wire(&self) -> Result<OrderWire, BinanceResponseDecodeError> {
        Ok(OrderWire {
            symbol: self
                .symbol
                .clone()
                .ok_or(BinanceResponseDecodeError::Missing("cancelReplace symbol"))?,
            order_id: self
                .order_id
                .clone()
                .ok_or(BinanceResponseDecodeError::Missing("cancelReplace orderId"))?,
            client_order_id: self.client_order_id.clone().ok_or(
                BinanceResponseDecodeError::Missing("cancelReplace clientOrderId"),
            )?,
            orig_client_order_id: self.orig_client_order_id.clone(),
            status: self.status.clone(),
            side: self.side.clone(),
            order_type: self.order_type.clone(),
            price: self.price.clone(),
            orig_qty: self.orig_qty.clone(),
            executed_qty: self.executed_qty.clone(),
            cummulative_quote_qty: self.cummulative_quote_qty.clone(),
            cum_quote: self.cum_quote.clone(),
            time_in_force: self.time_in_force.clone(),
            good_till_date: self.good_till_date,
            update_time: self.update_time,
            transact_time: self.transact_time,
            time: self.time,
            position_side: self.position_side.clone(),
            reduce_only: self.reduce_only,
            derived_cumulative_quote: None,
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountWire {
    #[serde(default)]
    multi_assets_margin: Option<bool>,
    #[serde(default)]
    update_time: Option<i64>,
    #[serde(default)]
    can_trade: Option<bool>,
    #[serde(default)]
    can_deposit: Option<bool>,
    #[serde(default)]
    can_withdraw: Option<bool>,
    #[serde(default)]
    balances: Vec<serde_json::Value>,
    #[serde(default)]
    assets: Vec<serde_json::Value>,
    #[serde(default)]
    total_wallet_balance: Option<String>,
    #[serde(default)]
    available_balance: Option<String>,
    #[serde(default)]
    total_unrealized_profit: Option<String>,
    #[serde(default)]
    total_margin_balance: Option<String>,
    #[serde(default)]
    total_initial_margin: Option<String>,
    #[serde(default)]
    total_maint_margin: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpotBalanceWire {
    asset: String,
    free: String,
    locked: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FuturesBalanceWire {
    asset: String,
    #[serde(default)]
    wallet_balance: Option<String>,
    #[serde(default)]
    available_balance: Option<String>,
    #[serde(default)]
    margin_balance: Option<String>,
    #[serde(default)]
    unrealized_profit: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PositionWire {
    symbol: String,
    position_amt: String,
    entry_price: String,
    mark_price: String,
    notional: String,
    un_realized_profit: String,
    #[serde(default)]
    leverage: Option<String>,
    #[serde(default)]
    liquidation_price: Option<String>,
    margin_type: String,
    position_side: String,
    #[serde(default)]
    update_time: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FillWire {
    #[serde(default, rename = "positionSide")]
    position_side: Option<String>,
    symbol: String,
    id: WireToken,
    order_id: WireToken,
    price: String,
    qty: String,
    quote_qty: String,
    commission: String,
    commission_asset: String,
    #[serde(default)]
    realized_pnl: Option<String>,
    #[serde(default)]
    margin_asset: Option<String>,
    time: i64,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    is_buyer: Option<bool>,
    #[serde(default)]
    buyer: Option<bool>,
    #[serde(default)]
    is_maker: Option<bool>,
    #[serde(default)]
    maker: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FundingIncomeWire {
    symbol: String,
    income_type: String,
    income: String,
    asset: String,
    time: i64,
    tran_id: WireToken,
}

#[derive(Debug, Deserialize)]
struct LiquidationFeeExchangeInfoWire {
    symbols: Vec<LiquidationFeeSymbolWire>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LiquidationFeeSymbolWire {
    symbol: String,
    #[serde(default)]
    liquidation_fee: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LeverageBracketsWire {
    symbol: String,
    #[serde(default)]
    notional_coef: Option<WireToken>,
    brackets: Vec<LeverageBracketWire>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LeverageBracketWire {
    bracket: u32,
    initial_leverage: WireToken,
    notional_cap: WireToken,
    notional_floor: WireToken,
    maint_margin_ratio: WireToken,
    cum: WireToken,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FeeWire {
    symbol: String,
    #[serde(default)]
    maker_commission: Option<String>,
    #[serde(default)]
    taker_commission: Option<String>,
    #[serde(default)]
    maker_commission_rate: Option<String>,
    #[serde(default)]
    taker_commission_rate: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TransactionWire {
    tran_id: WireToken,
}

#[derive(Debug, Deserialize)]
struct TransferHistoryWire {
    total: u64,
    // Binance omits the rows of an empty page.
    #[serde(default)]
    rows: Vec<TransferHistoryRowWire>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TransferHistoryRowWire {
    tran_id: WireToken,
    asset: String,
    amount: String,
    #[serde(rename = "type")]
    transfer_type: String,
    status: String,
    timestamp: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExternalTransferWire {
    coin: String,
    amount: String,
    status: WireToken,
    #[serde(default)]
    tx_id: Option<String>,
    #[serde(default)]
    network: Option<String>,
    #[serde(default)]
    address: Option<String>,
    #[serde(default)]
    insert_time: Option<i64>,
    #[serde(default)]
    complete_time: Option<i64>,
    #[serde(default)]
    apply_time: Option<i64>,
}

fn fill_record(
    request: &v1::GetFillsRequest,
    instrument: &v1::InstrumentIdentity,
    client_order_ids: &BTreeMap<String, String>,
    unattributed: &BTreeMap<String, String>,
    row: &serde_json::Value,
) -> Result<v1::FillRecord, BinanceResponseDecodeError> {
    let wire: FillWire = serde_json::from_value(row.clone())?;
    ensure_symbol(instrument, &wire.symbol)?;
    let exchange_order_id = wire.order_id.as_string();
    let client_order_id = request
        .client_order_id
        .as_ref()
        .filter(|_| request.exchange_order_id.as_deref() == Some(exchange_order_id.as_str()))
        .cloned()
        .or_else(|| client_order_ids.get(&exchange_order_id).cloned())
        .ok_or_else(|| {
            BinanceResponseDecodeError::Unattributed(
                unattributed
                    .get(&exchange_order_id)
                    .cloned()
                    .unwrap_or_else(|| {
                        "no client order ID is recorded or read for the fill's orderId".to_owned()
                    }),
            )
        })?;
    let side = match wire.side.as_deref() {
        Some(value) => order_side(value)?,
        None => match wire.is_buyer.or(wire.buyer) {
            Some(true) => v1::OrderSide::Buy,
            Some(false) => v1::OrderSide::Sell,
            None => return Err(BinanceResponseDecodeError::Missing("side/isBuyer")),
        },
    };
    let realized_pnl = wire
        .realized_pnl
        .zip(wire.margin_asset.filter(|asset| !asset.is_empty()));
    let fill = v1::FillRecord {
        instrument: Some(instrument.clone()),
        forced_cause: forced_cause(&client_order_id),
        position_side: wire
            .position_side
            .as_deref()
            .map(|side| position_side(side).map(|side| side as i32))
            .transpose()?,
        client_order_id,
        exchange_order_id,
        trade_id: wire.id.as_string(),
        side: side as i32,
        price: Some(decimal("price", &wire.price)?),
        quantity: Some(decimal("qty", &wire.qty)?),
        quote_quantity: Some(decimal("quoteQty", &wire.quote_qty)?),
        quote_quantity_origin: v1::ValueOrigin::Venue as i32,
        commission: Some(decimal("commission", &wire.commission)?),
        commission_asset: wire.commission_asset,
        is_maker: wire.is_maker.or(wire.maker),
        is_maker_origin: wire
            .is_maker
            .or(wire.maker)
            .map(|_| v1::ValueOrigin::Venue as i32),
        transact_time: Some(source_transaction_timestamp(wire.time)?),
        rebate: None,
        rebate_asset: None,
        // Realized PnL is carried only together with the margin asset it is
        // stated in.
        realized_pnl: realized_pnl
            .as_ref()
            .map(|(amount, _)| decimal("realizedPnl", amount))
            .transpose()?,
        realized_pnl_asset: realized_pnl.map(|(_, asset)| asset),

        namespace: None,
        native_execution_type: None,
    };
    fill.validate_contract()?;
    Ok(fill)
}

fn funding_income_record(
    instrument: &v1::InstrumentIdentity,
    row: &serde_json::Value,
) -> Result<v1::FundingIncomeRecord, BinanceResponseDecodeError> {
    let wire: FundingIncomeWire = serde_json::from_value(row.clone())?;
    ensure_symbol(instrument, &wire.symbol)?;
    let record = v1::FundingIncomeRecord {
        instrument: Some(instrument.clone()),
        income_type: wire.income_type,
        income: Some(decimal("income", &wire.income)?),
        asset: wire.asset,
        transact_time: Some(source_transaction_timestamp(wire.time)?),
        transaction_id: wire.tran_id.as_string(),

        namespace: None,
        position_side: None,
        position_side_origin: None,
        settlement_position_quantity: None,
        settlement_side_rate: None,
        native_trade_price: None,
        native_side: None,
    };
    record.validate_contract()?;
    Ok(record)
}

/// One position row; a flat position is no record.
fn position_record_wire(
    request: &v1::GetPositionsRequest,
    wire: PositionWire,
    instrument: &v1::InstrumentIdentity,
) -> Result<Option<v1::PositionRecord>, BinanceResponseDecodeError> {
    if let Some(requested) = &request.instrument {
        ensure_symbol(requested, &wire.symbol)?;
    }
    let quantity = decimal("positionAmt", &wire.position_amt)?;
    if is_zero_decimal(&quantity) {
        return Ok(None);
    }
    let position = v1::PositionRecord {
        instrument: Some(instrument.clone()),
        position_side: position_side(&wire.position_side)? as i32,
        quantity: Some(quantity),
        entry_price: Some(decimal("entryPrice", &wire.entry_price)?),
        mark_price: Some(decimal("markPrice", &wire.mark_price)?),
        notional: Some(decimal("notional", &wire.notional)?),
        notional_origin: Some(v1::ValueOrigin::Venue as i32),
        unrealized_pnl: Some(decimal("unRealizedProfit", &wire.un_realized_profit)?),
        liquidation_price: wire
            .liquidation_price
            .as_deref()
            .filter(|value| !value.is_empty())
            .map(|value| decimal("liquidationPrice", value))
            .transpose()?,
        leverage_value: wire
            .leverage
            .as_deref()
            .map(|value| decimal("leverage", value))
            .transpose()?,
        leverage: wire
            .leverage
            .as_deref()
            .map(|value| {
                value
                    .parse::<u32>()
                    .map_err(|_| BinanceResponseDecodeError::Unsupported {
                        field: "leverage",
                        value: value.to_owned(),
                    })
            })
            .transpose()?,
        margin_mode: Some(margin_mode(&wire.margin_type)? as i32),
        update_time: Some(source_transaction_timestamp(
            wire.update_time
                .ok_or(BinanceResponseDecodeError::Missing("updateTime"))?,
        )?),

        freshness: None,
    };
    position.validate_contract()?;
    Ok(Some(position))
}

/// Builds one durable order fact from a Binance order object.
///
/// `event_at` is the venue's own time for this fact when the venue reports a
/// distinct event time beside the order's update time, as its private stream
/// does. Without one, the order's own update time is the terminal transition
/// time, which is the only time a query response reports.
pub(super) fn order_record(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    client_order_id: Option<String>,
    wire: OrderWire,
    observed_at_ms: i64,
    event_at: Option<v1::Timestamp>,
) -> Result<v1::OrderRecord, BinanceResponseDecodeError> {
    ensure_symbol(instrument, &wire.symbol)?;
    let order_type_text = wire
        .order_type
        .as_deref()
        .ok_or(BinanceResponseDecodeError::Missing("type"))?;
    let spot = instrument.market_type == v1::MarketType::Spot as i32;
    let order_type = order_type(spot, order_type_text)?;
    let execution_constraint = execution_constraint(
        spot,
        order_type,
        order_type_text,
        wire.time_in_force.as_deref(),
    )?;
    let expires_at = if execution_constraint == Some(v1::OrderExecutionConstraint::Gtd) {
        match wire.good_till_date {
            Some(ms) if ms > 0 => Some(timestamp(ms, v1::TimestampKind::SourceEvent)?),
            Some(ms) if ms < 0 => {
                return Err(BinanceResponseDecodeError::Unsupported {
                    field: "goodTillDate",
                    value: ms.to_string(),
                });
            }
            None | Some(_) => return Err(BinanceResponseDecodeError::Missing("goodTillDate")),
        }
    } else {
        None
    };
    let price = match order_type {
        v1::OrderType::Limit => Some(decimal(
            "price",
            wire.price
                .as_deref()
                .ok_or(BinanceResponseDecodeError::Missing("price"))?,
        )?),
        v1::OrderType::Market => None,
        v1::OrderType::OptimalLimitIoc | v1::OrderType::Unspecified => unreachable!(),
    };
    let status = wire
        .status
        .as_deref()
        .ok_or(BinanceResponseDecodeError::Missing("status"))?;
    let state = order_state(status)?;
    let venue_cumulative_filled_quantity = decimal(
        "executedQty",
        wire.executed_qty
            .as_deref()
            .ok_or(BinanceResponseDecodeError::Missing("executedQty"))?,
    )?;
    let order_update_ms = required_order_timestamp(&wire)?;
    let (cumulative_quote_quantity, cumulative_quote_quantity_origin) = match (
        wire.cummulative_quote_qty
            .as_deref()
            .or(wire.cum_quote.as_deref()),
        wire.derived_cumulative_quote,
    ) {
        (Some(stated), _) => (
            Some(decimal("cumulativeQuoteQty", stated)?),
            Some(v1::ValueOrigin::Venue as i32),
        ),
        (None, Some(derived)) => (Some(derived), Some(v1::ValueOrigin::Derived as i32)),
        (None, None) => (None, None),
    };
    // A spot order's one-way side is the market's structure; a futures order's is the venue's.
    let (position_side, position_side_origin) =
        if instrument.market_type == v1::MarketType::Spot as i32 {
            (
                Some(v1::PositionSide::OneWay as i32),
                Some(v1::ValueOrigin::Derived as i32),
            )
        } else {
            match wire.position_side.as_deref() {
                Some(value) => (
                    Some(position_side(value)? as i32),
                    Some(v1::ValueOrigin::Venue as i32),
                ),
                None => (None, None),
            }
        };
    let mut record = v1::OrderRecord {
        terminal_time_absence: None,

        order: Some(order_reference(
            scope,
            instrument,
            client_order_id,
            Some(wire.order_id.as_string()),
        )),
        side: Some(order_side(
            wire.side
                .as_deref()
                .ok_or(BinanceResponseDecodeError::Missing("side"))?,
        )? as i32),
        order_type: Some(order_type as i32),
        original_size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(decimal(
                "origQty",
                wire.orig_qty
                    .as_deref()
                    .ok_or(BinanceResponseDecodeError::Missing("origQty"))?,
            )?)),
        }),
        price,
        execution_constraint: execution_constraint.map(|value| value as i32),
        expires_at,
        executed_quantity: Some(venue_cumulative_filled_quantity.clone()),
        cumulative_quote_quantity,
        cumulative_quote_quantity_origin,
        state: v1::OrderState::Unspecified as i32,
        position_side,
        position_side_origin,
        reduce_only: Some(wire.reduce_only),
        source_time: Some(source_transaction_timestamp(order_update_ms)?),
        observed_at: None,
        terminal_reason: None,
        terminal_at: None,
        venue_status: None,
        venue_cumulative_filled_quantity: None,

        freshness: None,
        namespace: None,
    };
    OrderProvenance::new(state, status, producer_timestamp(observed_at_ms)?)
        .with_venue_cumulative_filled_quantity(venue_cumulative_filled_quantity)
        .with_terminal_at(match event_at {
            Some(event_at) => event_at,
            None => timestamp(order_update_ms, v1::TimestampKind::SourceEvent)?,
        })
        .apply(&mut record)?;
    Ok(record)
}

fn cancel_replace_leg_order(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    leg: &CancelReplaceOrderWire,
    status: v1::CancelReplaceLegStatus,
    client_order_id: Option<String>,
    observed_at_ms: i64,
) -> Result<Option<v1::OrderRecord>, BinanceResponseDecodeError> {
    if status != v1::CancelReplaceLegStatus::Success {
        return Ok(None);
    }
    let wire = leg.order_wire()?;
    ensure_symbol(instrument, &wire.symbol)?;
    order_record(
        scope,
        instrument,
        client_order_id,
        wire,
        observed_at_ms,
        None,
    )
    .map(Some)
}

/// Cancelling an order of a Spot order list cancels the whole list, and
/// Binance answers with the list object: its `orderReports` are the cancelled
/// orders' rows. Any other cancel answer is one order row.
fn order_list_reports(answer: &mut serde_json::Value) -> Option<serde_json::Value> {
    answer.as_object_mut()?.remove("orderReports")
}

/// Whether a cancel answer's row is the order a selector names. The row states
/// the cancelled order's own client ID as `origClientOrderId`; its
/// `clientOrderId` is the cancel request's.
fn names_order(selector: &v1::OrderSelector, wire: &OrderWire) -> bool {
    match &selector.order_id {
        Some(v1::order_selector::OrderId::ExchangeOrderId(id)) => wire.order_id.as_string() == *id,
        Some(v1::order_selector::OrderId::ClientOrderId(id)) => {
            wire.orig_client_order_id.as_ref() == Some(id)
        }
        None => false,
    }
}

fn order_reference(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    client_order_id: Option<String>,
    exchange_order_id: Option<String>,
) -> v1::OrderReference {
    v1::OrderReference {
        account_scope: Some(scope.clone()),
        instrument: Some(instrument.clone()),
        client_order_id,
        exchange_order_id,
    }
}

fn cancel_replace_leg_status(
    field: &'static str,
    value: &str,
) -> Result<v1::CancelReplaceLegStatus, BinanceResponseDecodeError> {
    match value {
        "SUCCESS" => Ok(v1::CancelReplaceLegStatus::Success),
        "FAILURE" => Ok(v1::CancelReplaceLegStatus::Failure),
        "NOT_ATTEMPTED" => Ok(v1::CancelReplaceLegStatus::NotAttempted),
        _ => Err(BinanceResponseDecodeError::Unsupported {
            field,
            value: value.to_owned(),
        }),
    }
}

/// The wallet's balance rows, each decoded on its own: a row EXI cannot
/// express is refused and the rest are answered. A nonempty `assets` keeps only
/// rows naming one of them.
fn account_balances(
    wallet: v1::WalletKind,
    wire: &AccountWire,
    assets: &[String],
) -> Result<(Vec<v1::BalanceRecord>, Vec<v1::RowRefusal>), BinanceResponseDecodeError> {
    let rows = match wallet {
        v1::WalletKind::Spot => &wire.balances,
        v1::WalletKind::Futures => &wire.assets,
        _ => {
            return Err(BinanceResponseDecodeError::Unsupported {
                field: "wallet",
                value: format!("{wallet:?}"),
            });
        }
    };
    let mut balances = Vec::with_capacity(rows.len());
    let mut refused_rows = Vec::new();
    for row in rows {
        if !assets.is_empty()
            && !row
                .get("asset")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|asset| assets.iter().any(|wanted| wanted == asset))
        {
            continue;
        }
        let decoded = match wallet {
            v1::WalletKind::Spot => spot_balance(row),
            _ => futures_balance(row),
        }
        .and_then(|record| {
            record.validate_contract()?;
            Ok(record)
        });
        match decoded {
            Ok(record) => balances.push(record),
            Err(error) => refused_rows.push(row_refusal(row.to_string(), &error.to_string())),
        }
    }
    balances.sort_by(|left, right| left.asset.cmp(&right.asset));
    Ok((balances, refused_rows))
}

fn spot_balance(row: &serde_json::Value) -> Result<v1::BalanceRecord, BinanceResponseDecodeError> {
    let row: SpotBalanceWire = serde_json::from_value(row.clone())?;
    Ok(v1::BalanceRecord {
        asset: row.asset,
        balance: Some(v1::balance_record::Balance::Spot(v1::SpotBalance {
            free: Some(decimal("free", &row.free)?),
            locked: Some(decimal("locked", &row.locked)?),

            total_balance: None,
        })),

        freshness: None,
    })
}

fn futures_balance(
    row: &serde_json::Value,
) -> Result<v1::BalanceRecord, BinanceResponseDecodeError> {
    let row: FuturesBalanceWire = serde_json::from_value(row.clone())?;
    Ok(v1::BalanceRecord {
        asset: row.asset,
        balance: Some(v1::balance_record::Balance::Futures(v1::FuturesBalance {
            wallet_balance: optional_decimal("walletBalance", row.wallet_balance.as_deref())?,
            available_balance: optional_decimal(
                "availableBalance",
                row.available_balance.as_deref(),
            )?,
            margin_balance: optional_decimal("marginBalance", row.margin_balance.as_deref())?,
            unrealized_profit: optional_decimal(
                "unrealizedProfit",
                row.unrealized_profit.as_deref(),
            )?,
        })),

        freshness: None,
    })
}

fn account_permissions(wire: &AccountWire) -> v1::AccountPermissions {
    v1::AccountPermissions {
        trading_enabled: wire.can_trade,
        borrowing_enabled: None,
        transfer_in_enabled: wire.can_deposit,
        transfer_out_enabled: wire.can_withdraw,
    }
}

fn account_totals(
    wallet: v1::WalletKind,
    wire: &AccountWire,
) -> Result<Option<v1::AccountTotals>, BinanceResponseDecodeError> {
    if wallet == v1::WalletKind::Spot {
        return Ok(None);
    }
    let totals = v1::AccountTotals {
        asset: None,
        multi_assets_margin: wire.multi_assets_margin,
        wallet_balance: optional_decimal(
            "totalWalletBalance",
            wire.total_wallet_balance.as_deref(),
        )?,
        available_balance: optional_decimal("availableBalance", wire.available_balance.as_deref())?,
        unrealized_profit: optional_decimal(
            "totalUnrealizedProfit",
            wire.total_unrealized_profit.as_deref(),
        )?,
        margin_balance: optional_decimal(
            "totalMarginBalance",
            wire.total_margin_balance.as_deref(),
        )?,
        initial_margin: optional_decimal(
            "totalInitialMargin",
            wire.total_initial_margin.as_deref(),
        )?,
        maintenance_margin: optional_decimal(
            "totalMaintMargin",
            wire.total_maint_margin.as_deref(),
        )?,
        margin_ratio: None,
    };
    totals.validate_contract()?;
    Ok(Some(totals))
}

fn optional_decimal(
    field: &'static str,
    value: Option<&str>,
) -> Result<Option<v1::ExactDecimal>, BinanceResponseDecodeError> {
    value
        .filter(|value| !value.is_empty())
        .map(|value| decimal(field, value))
        .transpose()
}

fn wallet(scope: &v1::ExecutionAccountScope) -> Result<v1::WalletKind, BinanceResponseDecodeError> {
    v1::WalletKind::try_from(scope.wallet).map_err(|_| BinanceResponseDecodeError::Unsupported {
        field: "wallet",
        value: scope.wallet.to_string(),
    })
}

fn futures_instrument(symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format!("instrument://binance/futures/{symbol}"),
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: symbol.to_owned(),
    }
}

fn margin_mode(value: &str) -> Result<v1::MarginMode, BinanceResponseDecodeError> {
    match value.to_ascii_lowercase().as_str() {
        "cross" | "crossed" => Ok(v1::MarginMode::Cross),
        "isolated" => Ok(v1::MarginMode::Isolated),
        value => Err(BinanceResponseDecodeError::Unsupported {
            field: "marginType",
            value: value.to_owned(),
        }),
    }
}

fn instrument_for_scope(
    scope: &v1::ExecutionAccountScope,
    symbol: &str,
) -> Result<v1::InstrumentIdentity, BinanceResponseDecodeError> {
    let wallet = v1::WalletKind::try_from(scope.wallet).map_err(|_| {
        BinanceResponseDecodeError::Unsupported {
            field: "wallet",
            value: scope.wallet.to_string(),
        }
    })?;
    let market = match wallet {
        v1::WalletKind::Spot | v1::WalletKind::CrossMargin => v1::MarketType::Spot,
        v1::WalletKind::Futures => v1::MarketType::Futures,
        v1::WalletKind::Unified | v1::WalletKind::Funding | v1::WalletKind::Unspecified => {
            return Err(BinanceResponseDecodeError::Unsupported {
                field: "wallet",
                value: format!("{wallet:?}"),
            });
        }
    };
    Ok(instrument_identity(market, symbol))
}

pub(super) fn instrument_identity(market: v1::MarketType, symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format!(
            "instrument://binance/{}/{symbol}",
            match market {
                v1::MarketType::Spot => "spot",
                v1::MarketType::Futures => "futures",
                v1::MarketType::Unspecified => unreachable!(),
            }
        ),
        venue: v1::ExiVenue::Binance as i32,
        market_type: market as i32,
        venue_symbol: symbol.to_owned(),
    }
}

/// The order a triggered USD-M algo order placed, from the REST `actualOrderId`
/// or the stream `ai`. Binance documents a string, empty until the algo order
/// triggers; a JSON integer is read as well, because no live answer shows which
/// form the venue sends. A null, an empty string or zero names no order.
pub(super) fn algo_child_order(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    value: &serde_json::Value,
) -> Result<Option<v1::OrderReference>, BinanceResponseDecodeError> {
    let unsupported = || BinanceResponseDecodeError::Unsupported {
        field: "algo child order ID",
        value: value.to_string(),
    };
    let id = match value {
        serde_json::Value::Null => return Ok(None),
        serde_json::Value::String(text) if text.is_empty() => return Ok(None),
        serde_json::Value::String(text) => text.parse::<u64>().map_err(|_| unsupported())?,
        serde_json::Value::Number(number) => number.as_u64().ok_or_else(unsupported)?,
        _ => return Err(unsupported()),
    };
    Ok((id != 0).then(|| v1::OrderReference {
        account_scope: Some(scope.clone()),
        instrument: Some(instrument.clone()),
        client_order_id: None,
        exchange_order_id: Some(id.to_string()),
    }))
}

pub(super) fn decimal(
    field: &'static str,
    value: &str,
) -> Result<v1::ExactDecimal, BinanceResponseDecodeError> {
    parse_exact_decimal_token(value.as_bytes())
        .map_err(|source| BinanceResponseDecodeError::Decimal { field, source })
}

fn ensure_symbol(
    instrument: &v1::InstrumentIdentity,
    actual: &str,
) -> Result<(), BinanceResponseDecodeError> {
    if instrument.venue_symbol == actual {
        Ok(())
    } else {
        Err(BinanceResponseDecodeError::SymbolMismatch {
            expected: instrument.venue_symbol.clone(),
            actual: actual.to_owned(),
        })
    }
}

fn required_order_timestamp(wire: &OrderWire) -> Result<i64, BinanceResponseDecodeError> {
    wire.update_time.or(wire.transact_time).or(wire.time).ok_or(
        BinanceResponseDecodeError::Missing("updateTime/transactTime/time"),
    )
}

/// The universal-transfer history's stated status; another value is no status.
fn transfer_status(value: &str) -> Option<v1::TransferStatus> {
    match value {
        "CONFIRMED" => Some(v1::TransferStatus::Completed),
        "PENDING" => Some(v1::TransferStatus::Pending),
        "FAILED" => Some(v1::TransferStatus::Failed),
        _ => None,
    }
}

pub(super) fn source_transaction_timestamp(
    epoch_ms: i64,
) -> Result<v1::Timestamp, BinanceResponseDecodeError> {
    timestamp(epoch_ms, v1::TimestampKind::SourceTransaction)
}

fn producer_timestamp(epoch_ms: i64) -> Result<v1::Timestamp, BinanceResponseDecodeError> {
    timestamp(epoch_ms, v1::TimestampKind::Producer)
}

fn timestamp(
    epoch_ms: i64,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, BinanceResponseDecodeError> {
    if epoch_ms < 0 {
        return Err(BinanceResponseDecodeError::Unsupported {
            field: "timestamp",
            value: epoch_ms.to_string(),
        });
    }
    let timestamp = v1::Timestamp {
        epoch_value: epoch_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    };
    timestamp.validate_contract()?;
    Ok(timestamp)
}

/// Classifies one raw Binance order status.
///
/// `PENDING_NEW`, `NEW`, `PARTIALLY_FILLED` and `PENDING_CANCEL` all mean the
/// order can still execute, so they are live in EXI's three-state model.
pub(super) fn order_state(value: &str) -> Result<VenueOrderState, BinanceResponseDecodeError> {
    match value {
        "PENDING_NEW" | "NEW" | "PARTIALLY_FILLED" | "PENDING_CANCEL" => Ok(VenueOrderState::Live),
        "FILLED" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        "CANCELED" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled)),
        "REJECTED" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected)),
        "EXPIRED" | "EXPIRED_IN_MATCH" => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Expired))
        }
        _ => Err(BinanceResponseDecodeError::Unsupported {
            field: "status",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn order_side(value: &str) -> Result<v1::OrderSide, BinanceResponseDecodeError> {
    match value {
        "BUY" => Ok(v1::OrderSide::Buy),
        "SELL" => Ok(v1::OrderSide::Sell),
        _ => Err(BinanceResponseDecodeError::Unsupported {
            field: "side",
            value: value.to_owned(),
        }),
    }
}

/// The contract's order type for a Binance order type. A Spot stop-loss or
/// take-profit order is held under its own IDs until its stop price is hit, and
/// then places a LIMIT order at its price and time in force for a `_LIMIT` type,
/// otherwise a MARKET order. USD-M's `TAKE_PROFIT` is a limit order, so those
/// four types are read on Spot rows only.
pub(super) fn order_type(
    spot: bool,
    value: &str,
) -> Result<v1::OrderType, BinanceResponseDecodeError> {
    match (value, spot) {
        ("LIMIT" | "LIMIT_MAKER", _) | ("STOP_LOSS_LIMIT" | "TAKE_PROFIT_LIMIT", true) => {
            Ok(v1::OrderType::Limit)
        }
        ("MARKET", _) | ("STOP_LOSS" | "TAKE_PROFIT", true) => Ok(v1::OrderType::Market),
        _ => Err(BinanceResponseDecodeError::Unsupported {
            field: "type",
            value: value.to_owned(),
        }),
    }
}

fn execution_constraint(
    spot: bool,
    order_type: v1::OrderType,
    native_type: &str,
    time_in_force: Option<&str>,
) -> Result<Option<v1::OrderExecutionConstraint>, BinanceResponseDecodeError> {
    if order_type == v1::OrderType::Market {
        return Ok(None);
    }
    if native_type == "LIMIT_MAKER" {
        return Ok(Some(v1::OrderExecutionConstraint::PostOnly));
    }
    match time_in_force.ok_or(BinanceResponseDecodeError::Missing("timeInForce"))? {
        "GTC" => Ok(Some(v1::OrderExecutionConstraint::Gtc)),
        "IOC" => Ok(Some(v1::OrderExecutionConstraint::Ioc)),
        "FOK" => Ok(Some(v1::OrderExecutionConstraint::Fok)),
        "GTX" => Ok(Some(v1::OrderExecutionConstraint::PostOnly)),
        "GTD" if !spot => Ok(Some(v1::OrderExecutionConstraint::Gtd)),
        value => Err(BinanceResponseDecodeError::Unsupported {
            field: "timeInForce",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn position_side(value: &str) -> Result<v1::PositionSide, BinanceResponseDecodeError> {
    match value {
        "BOTH" => Ok(v1::PositionSide::OneWay),
        "LONG" => Ok(v1::PositionSide::Long),
        "SHORT" => Ok(v1::PositionSide::Short),
        _ => Err(BinanceResponseDecodeError::Unsupported {
            field: "positionSide",
            value: value.to_owned(),
        }),
    }
}

/// The mapped venue status; a code with no mapping leaves the status absent.
fn external_transfer_status(
    kind: v1::ExternalTransferKind,
    value: &str,
) -> Result<Option<v1::ExternalTransferStatus>, BinanceResponseDecodeError> {
    Ok(match (kind, value) {
        (v1::ExternalTransferKind::Deposit, "0" | "6") => Some(v1::ExternalTransferStatus::Pending),
        (v1::ExternalTransferKind::Deposit, "1") => Some(v1::ExternalTransferStatus::Completed),
        (v1::ExternalTransferKind::Withdrawal, "0" | "2" | "4") => {
            Some(v1::ExternalTransferStatus::Pending)
        }
        (v1::ExternalTransferKind::Withdrawal, "1") => Some(v1::ExternalTransferStatus::Canceled),
        (v1::ExternalTransferKind::Withdrawal, "3" | "5") => {
            Some(v1::ExternalTransferStatus::Failed)
        }
        (v1::ExternalTransferKind::Withdrawal, "6") => Some(v1::ExternalTransferStatus::Completed),
        (v1::ExternalTransferKind::Unspecified, _) => {
            return Err(BinanceResponseDecodeError::Unsupported {
                field: "external transfer kind",
                value: format!("{kind:?}"),
            })
        }
        (_, _) => None,
    })
}
