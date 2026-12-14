use crate::namespaces::Namespaces;
use crate::venue::dispatch::{decode_rows, decode_rows_naming};
use crate::venue::language::placement_acknowledgement;
use crate::venue::{
    authenticated_from_slice, compare_venue_decimals, is_zero_decimal,
    multiply_decimal_power_of_ten, parse_venue_decimal, OrderProvenance, VenueDecimalError,
    VenueOrderState,
};
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use serde_json::{Map, Value};
use std::cmp::Ordering;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BybitResponseDecodeError {
    #[error(transparent)]
    Clock(#[from] crate::clock::ExiClockError),
    #[error("invalid Bybit JSON response: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Bybit response is missing required field {0}")]
    Missing(&'static str),
    #[error("Bybit response contains unsupported {field} value {value:?}")]
    Unsupported { field: &'static str, value: String },
    #[error("Bybit response reports the requested order absent")]
    OrderAbsent,
    #[error("Bybit response symbol {actual:?} does not match requested symbol {expected:?}")]
    SymbolMismatch { expected: String, actual: String },
    #[error("Bybit response has nonzero retCode {code}: {message}")]
    UpstreamFailure { code: i64, message: String },
    #[error("Bybit response timestamp must be nonnegative")]
    InvalidTimestamp,
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

#[derive(Debug, Clone, PartialEq)]
pub struct BybitOrderPage {
    pub batch: v1::OrderRecordBatch,
    pub next_page_cursor: Option<String>,
}

/// One order-history page. The venue filters the query by the requested
/// identity, and only a row carrying that identity becomes an order fact.
#[derive(Debug, Clone, PartialEq)]
pub struct BybitOrderHistoryPage {
    pub order: Option<v1::OrderRecord>,
    pub next_page_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BybitPositionPage {
    pub batch: v1::PositionBatch,
    pub next_page_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BybitFillPage {
    pub batch: v1::FillBatch,
    pub next_page_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BybitFundingIncomePage {
    pub batch: v1::FundingIncomeBatch,
    pub next_page_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BybitBorrowInterestPage {
    pub batch: v1::BorrowInterestBatch,
    pub next_page_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BybitLoanMutationResponse {
    Succeeded(Box<v1::LoanMutationSuccess>),
    Processing,
    Failed,
}

/// One symbol's rules as the public instruments-info read states them.
pub struct BybitExecutionConstraintSnapshot {
    pub price_tick: v1::ExactDecimal,
    pub quantity_step: v1::ExactDecimal,
    pub minimum_quantity: Option<v1::ExactDecimal>,
    pub minimum_notional: Option<v1::ExactDecimal>,
    pub maximum_quantity: v1::ExactDecimal,
}

pub struct BybitExecutionResponseDecoder;

impl BybitExecutionResponseDecoder {
    /// What Bybit states about the key: its permissions by group, the IP
    /// binding, the withdrawal permission and the expiry it reports.
    pub fn decode_key_statement(
        body: &[u8],
    ) -> Result<crate::venue::execution_seam::KeyStatement, BybitResponseDecodeError> {
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let groups = result
            .get("permissions")
            .and_then(Value::as_object)
            .ok_or(BybitResponseDecodeError::Missing("result.permissions"))?;
        let mut permissions = Vec::new();
        let mut withdrawals = false;
        for (group, names) in groups {
            let names = names
                .as_array()
                .ok_or_else(|| BybitResponseDecodeError::Unsupported {
                    field: "result.permissions",
                    value: names.to_string(),
                })?;
            for name in names {
                let name = name
                    .as_str()
                    .ok_or_else(|| BybitResponseDecodeError::Unsupported {
                        field: "result.permissions[]",
                        value: name.to_string(),
                    })?;
                withdrawals |= group == "Wallet" && name == "Withdraw";
                permissions.push(format!("{group}.{name}"));
            }
        }
        if result.get("readOnly").and_then(Value::as_i64) == Some(1) {
            permissions.push("readOnly".to_owned());
        }
        let ip_restricted = result
            .get("ips")
            .and_then(Value::as_array)
            .map(|ips| !ips.iter().any(|ip| ip.as_str() == Some("*")));
        let expires_at_ms = match result.get("expiredAt").and_then(Value::as_str) {
            Some(text) if !text.is_empty() => {
                let parsed = time::OffsetDateTime::parse(
                    text,
                    &time::format_description::well_known::Rfc3339,
                )
                .map_err(|_| BybitResponseDecodeError::Unsupported {
                    field: "result.expiredAt",
                    value: text.to_owned(),
                })?;
                Some(
                    i64::try_from(parsed.unix_timestamp_nanos() / 1_000_000)
                        .map_err(|_| BybitResponseDecodeError::InvalidTimestamp)?,
                )
            }
            _ => None,
        };
        let venue_account_id = match result.get("userID") {
            None | Some(Value::Null) => None,
            Some(Value::Number(id)) => Some(id.to_string()),
            Some(Value::String(id)) if !id.trim().is_empty() => Some(id.trim().to_owned()),
            Some(other) => {
                return Err(BybitResponseDecodeError::Unsupported {
                    field: "result.userID",
                    value: other.to_string(),
                })
            }
        };
        Ok(crate::venue::execution_seam::KeyStatement {
            permissions,
            expires_at_ms,
            ip_restricted,
            withdrawals_enabled: Some(withdrawals),
            venue_account_id,
        })
    }

    /// Spot states its quantity step as `basePrecision` and its notional floor
    /// as `minOrderAmt`; linear states `qtyStep` and `minNotionalValue`.
    pub fn decode_execution_constraints(
        market: v1::MarketType,
        symbol: &str,
        body: &[u8],
    ) -> Result<BybitExecutionConstraintSnapshot, BybitResponseDecodeError> {
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let row = required_array(result, "list")?
            .iter()
            .find(|row| row.get("symbol").and_then(Value::as_str) == Some(symbol))
            .ok_or(BybitResponseDecodeError::Missing(
                "instrument row for requested symbol",
            ))?;
        let row = object(row, "result.list[]")?;
        let price = object(
            row.get("priceFilter")
                .ok_or(BybitResponseDecodeError::Missing("priceFilter"))?,
            "priceFilter",
        )?;
        let lot = object(
            row.get("lotSizeFilter")
                .ok_or(BybitResponseDecodeError::Missing("lotSizeFilter"))?,
            "lotSizeFilter",
        )?;
        let (step_field, notional_field, minimum_field, maximum_field) = match market {
            v1::MarketType::Spot => ("basePrecision", "minOrderAmt", None, "maxLimitOrderQty"),
            v1::MarketType::Futures => (
                "qtyStep",
                "minNotionalValue",
                Some("minOrderQty"),
                "maxOrderQty",
            ),
            v1::MarketType::Unspecified => {
                return Err(BybitResponseDecodeError::Unsupported {
                    field: "market",
                    value: format!("{market:?}"),
                })
            }
        };
        Ok(BybitExecutionConstraintSnapshot {
            price_tick: decimal(price, "tickSize")?,
            quantity_step: decimal(lot, step_field)?,
            minimum_quantity: minimum_field.map(|field| decimal(lot, field)).transpose()?,
            minimum_notional: optional_decimal(lot, notional_field)?,
            maximum_quantity: decimal(lot, maximum_field)?,
        })
    }

    /// Decodes a Bybit placement acknowledgement.
    ///
    /// Bybit answers a placement with the order's ids and the response time and
    /// states no order state and no execution facts, so the answer is an
    /// acknowledgement; the order's state follows on the private stream or an
    /// order read.
    pub fn decode_order_acknowledgement(
        request: &v1::PlaceOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderAcknowledgement, BybitResponseDecodeError> {
        request.validate_contract()?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let client_order_id = optional_stringish(result, "orderLinkId")?
            .unwrap_or_else(|| request.client_order_id.clone());
        let source_time = timestamp(
            document
                .get("time")
                .and_then(Value::as_i64)
                .ok_or(BybitResponseDecodeError::Missing("time"))?,
            v1::TimestampKind::SourceTransaction,
        )?;
        Ok(placement_acknowledgement(
            request,
            client_order_id,
            stringish(result, "orderId")?,
            None,
            Some(source_time),
            observed_at_ms,
        )?)
    }

    /// Validates a Bybit cancel acknowledgement.
    ///
    /// Bybit answers a cancel with the order's ids and the response time, and
    /// reports neither the order's execution facts nor its terminal status. The
    /// contract's order fact requires the executed quantities and a
    /// `terminal_at` of the venue's own time, so this response cannot become
    /// one without inventing them. The acknowledgement is therefore only
    /// validated, and EXI confirms the cancellation with a bounded order read,
    /// which reports the status, the quantities and the order's own update
    /// time.
    pub fn decode_cancel_order(
        request: &v1::CancelOrderRequest,
        body: &[u8],
        _observed_at_ms: i64,
    ) -> Result<(), BybitResponseDecodeError> {
        request.validate_contract()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(BybitResponseDecodeError::Missing("order"))?;
        required_scope(selector.account_scope.as_ref())?;
        required_instrument(selector.instrument.as_ref())?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let client_order_id = optional_stringish(result, "orderLinkId")?
            .or_else(|| selected_client_order_id(selector))
            .ok_or(BybitResponseDecodeError::Missing("result.orderLinkId"))?;
        let exchange_order_id =
            optional_stringish(result, "orderId")?.or_else(|| selected_exchange_order_id(selector));
        if let Some(selected) = selected_client_order_id(selector) {
            if selected != client_order_id {
                return Err(BybitResponseDecodeError::Unsupported {
                    field: "result.orderLinkId",
                    value: "cancel acknowledgement names another order".to_owned(),
                });
            }
        }
        let _ = exchange_order_id;
        Ok(())
    }

    /// The length of the venue's list of cancelled orders.
    pub fn decode_cancel_all_count(body: &[u8]) -> Result<u32, BybitResponseDecodeError> {
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let count = required_array(result, "list")?.len();
        u32::try_from(count).map_err(|_| BybitResponseDecodeError::Unsupported {
            field: "result.list length",
            value: count.to_string(),
        })
    }

    /// Decodes one order from the realtime list. The realtime list holds only
    /// live orders, so an empty list is the venue reporting the order absent
    /// rather than a malformed reply.
    pub fn decode_order(
        request: &v1::GetOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, BybitResponseDecodeError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(BybitResponseDecodeError::Missing("order"))?;
        let scope = required_scope(selector.account_scope.as_ref())?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let row = required_array(result, "list")?
            .first()
            .ok_or(BybitResponseDecodeError::OrderAbsent)?;
        order_record(
            scope,
            instrument,
            object(row, "result.list[]")?,
            observed_at_ms,
        )
    }

    /// Decodes one order-history page, which retains the terminal orders the
    /// realtime list no longer reports.
    pub fn decode_order_history_page(
        request: &v1::GetOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<BybitOrderHistoryPage, BybitResponseDecodeError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(BybitResponseDecodeError::Missing("order"))?;
        let scope = required_scope(selector.account_scope.as_ref())?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let mut order = None;
        for value in required_array(result, "list")? {
            let row = object(value, "result.list[]")?;
            if !row_holds_selector(row, selector)? {
                continue;
            }
            if order.is_some() {
                return Err(BybitResponseDecodeError::Unsupported {
                    field: "result.list[]",
                    value: "the order history holds several rows for one identity".to_owned(),
                });
            }
            order = Some(order_record(scope, instrument, row, observed_at_ms)?);
        }
        Ok(BybitOrderHistoryPage {
            order,
            next_page_cursor: next_cursor(result)?,
        })
    }

    pub fn decode_open_orders_page(
        request: &v1::GetOpenOrdersRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<BybitOrderPage, BybitResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        // Each row states its symbol before its fields decode, so a refusal
        // after that point names the instrument the row states.
        let (mut orders, refused_rows) = decode_rows_naming(
            required_array(result, "list")?,
            |row| -> (
                Option<v1::InstrumentIdentity>,
                Result<_, BybitResponseDecodeError>,
            ) {
                let mut instrument = None;
                let decoded = (|| {
                    let row = object(row, "result.list[]")?;
                    let resolved = match &request.instrument {
                        Some(expected) => {
                            ensure_symbol(expected, string(row, "symbol")?)?;
                            expected.clone()
                        }
                        None => instrument_for_scope(scope, string(row, "symbol")?)?,
                    };
                    instrument = Some(resolved.clone());
                    let order = order_record(scope, &resolved, row, observed_at_ms)?;
                    order.validate_contract()?;
                    Ok(Some(order))
                })();
                (instrument, decoded)
            },
        );
        orders.sort_by(|left, right| order_sort_key(left).cmp(&order_sort_key(right)));
        let batch = v1::OrderRecordBatch {
            orders,
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)?),

            freshness: None,
            refused_rows,
        };
        Ok(BybitOrderPage {
            batch,
            next_page_cursor: next_cursor(result)?,
        })
    }

    pub fn decode_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::AccountSnapshot, BybitResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let account = first_account(result)?;
        let (balances, refused_rows) = account_balances(account, &[])?;
        let snapshot = v1::AccountSnapshot {
            account_scope: Some(scope.clone()),
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)?),
            permissions: Some(v1::AccountPermissions {
                trading_enabled: None,
                borrowing_enabled: None,
                transfer_in_enabled: None,
                transfer_out_enabled: None,
            }),
            totals: Some(account_totals(account)?),
            balances,
            positions: Vec::new(),
            source_update_time: None,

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
    ) -> Result<v1::BalanceBatch, BybitResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let document = success_document(body)?;
        let (balances, refused_rows) =
            account_balances(first_account(result_object(&document)?)?, &request.assets)?;
        let batch = v1::BalanceBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)?),
            balances,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_positions_page(
        request: &v1::GetPositionsRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<BybitPositionPage, BybitResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let (mut positions, refused_rows) = decode_rows_naming(
            required_array(result, "list")?,
            |row| -> (
                Option<v1::InstrumentIdentity>,
                Result<_, BybitResponseDecodeError>,
            ) {
                let mut refused = None;
                let decoded = (|| {
                    let row = object(row, "result.list[]")?;
                    let size = decimal(row, "size")?;
                    if is_zero_decimal(&size) {
                        return Ok(None);
                    }
                    let symbol = string(row, "symbol")?;
                    let instrument = match &request.instrument {
                        Some(instrument) => {
                            ensure_symbol(instrument, symbol)?;
                            instrument.clone()
                        }
                        None => futures_instrument(symbol),
                    };
                    refused = Some(instrument.clone());
                    let side = side(string(row, "side")?)?;
                    let quantity = match side {
                        v1::OrderSide::Buy => size,
                        v1::OrderSide::Sell => negate_decimal(row, "size")?,
                        v1::OrderSide::Unspecified => unreachable!(),
                    };
                    Ok(Some(position_record(row, instrument, quantity)?))
                })();
                (refused, decoded)
            },
        );
        positions.sort_by(|left, right| position_sort_key(left).cmp(&position_sort_key(right)));
        let batch = v1::PositionBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)?),
            positions,

            freshness: None,
            refused_rows,
        };
        Ok(BybitPositionPage {
            batch,
            next_page_cursor: next_cursor(result)?,
        })
    }

    pub fn decode_fills_page(
        request: &v1::GetFillsRequest,
        body: &[u8],
        namespaces: &Namespaces,
    ) -> Result<BybitFillPage, BybitResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let mut native_entries = Vec::new();
        // The read names one instrument, and every row it refuses states it.
        let (mut fills, refused_rows) = decode_rows_naming(
            required_array(result, "list")?,
            |row| -> (
                Option<v1::InstrumentIdentity>,
                Result<_, BybitResponseDecodeError>,
            ) {
                let mut refused = None;
                let decoded = (|| {
                    let row = object(row, "result.list[]")?;
                    ensure_symbol(instrument, string(row, "symbol")?)?;
                    refused = Some(instrument.clone());
                    if !execution_is_fill(row)? {
                        native_entries.push(native_execution_entry(
                            row,
                            instrument.clone(),
                            namespaces,
                        )?);
                        return Ok(None);
                    }
                    let fill = fill_record(row, instrument.clone())?;
                    fill.validate_contract()?;
                    Ok(Some(fill))
                })();
                (refused, decoded)
            },
        );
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
            native_entries,
            native_entries_only: false,

            account_scope: Some(scope.clone()),
            fills,

            freshness: None,
            refused_rows,
        };
        Ok(BybitFillPage {
            batch,
            next_page_cursor: next_cursor(result)?,
        })
    }

    pub fn decode_funding_income_page(
        request: &v1::GetFundingIncomeRequest,
        body: &[u8],
    ) -> Result<BybitFundingIncomePage, BybitResponseDecodeError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let (mut records, refused_rows) = decode_rows(
            required_array(result, "list")?,
            |row| -> Result<_, BybitResponseDecodeError> {
                let row = object(row, "result.list[]")?;
                if string(row, "symbol")? != instrument.venue_symbol {
                    return Ok(None);
                }
                let settlement_position_quantity = optional_decimal(row, "size")?;
                let position_side = settlement_position_quantity.as_ref().and_then(|quantity| {
                    if crate::venue::is_zero_decimal(quantity) {
                        None
                    } else if quantity
                        .unscaled
                        .first()
                        .is_some_and(|byte| byte & 0x80 != 0)
                    {
                        Some(v1::PositionSide::Short as i32)
                    } else {
                        Some(v1::PositionSide::Long as i32)
                    }
                });
                let record = v1::FundingIncomeRecord {
                    instrument: Some(instrument.clone()),
                    income_type: string(row, "type")?.to_owned(),
                    income: Some(decimal(row, "funding")?),
                    asset: string(row, "currency")?.to_owned(),
                    transact_time: Some(timestamp(
                        i64_stringish(row, "transactionTime")?,
                        v1::TimestampKind::SourceTransaction,
                    )?),
                    transaction_id: stringish(row, "id")?,

                    namespace: None,
                    position_side,
                    position_side_origin: position_side.map(|_| v1::ValueOrigin::Derived as i32),
                    settlement_position_quantity,
                    settlement_side_rate: optional_decimal(row, "feeRate")?,
                    native_trade_price: optional_decimal(row, "tradePrice")?,
                    native_side: optional_stringish(row, "side")?.filter(|side| !side.is_empty()),
                };
                record.validate_contract()?;
                Ok(Some(record))
            },
        );
        records.sort_by(|left, right| {
            left.transact_time
                .as_ref()
                .expect("decoded funding timestamp")
                .epoch_value
                .cmp(
                    &right
                        .transact_time
                        .as_ref()
                        .expect("decoded funding timestamp")
                        .epoch_value,
                )
                .then_with(|| left.transaction_id.cmp(&right.transaction_id))
        });
        let batch = v1::FundingIncomeBatch {
            account_scope: Some(scope.clone()),
            records,
            refused_rows,
        };
        Ok(BybitFundingIncomePage {
            batch,
            next_page_cursor: next_cursor(result)?,
        })
    }

    pub fn decode_fee_rates(
        request: &v1::GetFeeRatesRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::FeeRateSnapshot, BybitResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let row = required_array(result, "list")?
            .first()
            .ok_or(BybitResponseDecodeError::Missing("result.list[0]"))?;
        let row = object(row, "result.list[0]")?;
        ensure_symbol(instrument, string(row, "symbol")?)?;
        let snapshot = v1::FeeRateSnapshot {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            maker_fee_bps: Some(multiply_decimal_power_of_ten(
                &decimal(row, "makerFeeRate")?,
                4,
            )?),
            taker_fee_bps: Some(multiply_decimal_power_of_ten(
                &decimal(row, "takerFeeRate")?,
                4,
            )?),
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)?),
            maker_rebate_bps: None,
            taker_rebate_bps: None,
        };
        snapshot.validate_contract()?;
        Ok(snapshot)
    }

    /// Decodes the venue's answer to an internal transfer.
    ///
    /// The venue reports the transfer under the identity the caller supplied,
    /// so the response is accepted only when it names that identity. A status
    /// with no mapping leaves the record's status absent.
    pub fn decode_transfer(
        request: &v1::TransferRequest,
        body: &[u8],
    ) -> Result<v1::TransferRecord, BybitResponseDecodeError> {
        let expected_transfer_id = transfer_caller_id(request)?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let transfer_id = stringish(result, "transferId")?;
        if transfer_id != expected_transfer_id {
            return Err(BybitResponseDecodeError::Unsupported {
                field: "result.transferId",
                value: transfer_id,
            });
        }
        let status = transfer_status(string(result, "status")?);
        let record = v1::TransferRecord {
            account: request.account.clone(),
            source_wallet: request.source_wallet,
            destination_wallet: request.destination_wallet,
            asset: request.asset.clone(),
            amount: request.amount.clone(),
            exchange_transfer_id: Some(transfer_id),
            status: status.map(|status| status as i32),
            update_time: Some(timestamp(
                document
                    .get("time")
                    .and_then(Value::as_i64)
                    .ok_or(BybitResponseDecodeError::Missing("time"))?,
                v1::TimestampKind::SourceTransaction,
            )?),
            mutation: None,

            namespace: None,
        };
        record.validate_contract()?;
        Ok(record)
    }

    /// Decodes one internal transfer of the account's own history.
    ///
    /// The venue filters by the transfer id the caller named but answers a
    /// list, so a row that names another transfer is refused rather than
    /// answered. The account types are the venue's own names for the wallets
    /// the transfer moved between.
    pub fn decode_transfer_history(
        request: &v1::GetTransferRequest,
        body: &[u8],
    ) -> Result<v1::TransferRecord, BybitResponseDecodeError> {
        request.validate_contract()?;
        let expected_transfer_id = match request.transfer_id.as_ref() {
            Some(v1::get_transfer_request::TransferId::ExchangeTransferId(value)) => value,
            None => return Err(BybitResponseDecodeError::Missing("transfer_id")),
        };
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let rows = required_array(result, "list")?;
        let row = rows
            .iter()
            .map(|value| object(value, "result.list[]"))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .find(|row| {
                row.get("transferId")
                    .and_then(Value::as_str)
                    .is_some_and(|value| value == expected_transfer_id)
            })
            .ok_or(BybitResponseDecodeError::Missing(
                "result.list[].transferId",
            ))?;
        let source = transfer_wallet(string(row, "fromAccountType")?)?;
        let destination = transfer_wallet(string(row, "toAccountType")?)?;
        let record = v1::TransferRecord {
            account: request.account.clone(),
            source_wallet: source as i32,
            destination_wallet: destination as i32,
            asset: string(row, "coin")?.to_owned(),
            amount: Some(decimal(row, "amount")?),
            exchange_transfer_id: Some(expected_transfer_id.clone()),
            status: transfer_status(string(row, "status")?).map(|status| status as i32),
            update_time: Some(timestamp(
                i64_stringish(row, "timestamp")?,
                v1::TimestampKind::SourceTransaction,
            )?),
            mutation: None,

            namespace: None,
        };
        record.validate_contract()?;
        Ok(record)
    }

    pub fn decode_loan_mutation(
        request: &v1::LoanMutationRequest,
        body: &[u8],
    ) -> Result<BybitLoanMutationResponse, BybitResponseDecodeError> {
        request.validate_contract()?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let action = v1::LoanAction::try_from(request.action).map_err(|_| {
            BybitResponseDecodeError::Unsupported {
                field: "loan action",
                value: request.action.to_string(),
            }
        })?;
        let amount = match action {
            v1::LoanAction::Borrow => {
                let asset = string(result, "coin")?;
                if asset != request.asset {
                    return Err(BybitResponseDecodeError::Unsupported {
                        field: "result.coin",
                        value: asset.to_owned(),
                    });
                }
                let amount = decimal(result, "amount")?;
                ensure_requested_amount(request, &amount)?;
                amount
            }
            v1::LoanAction::Repay => match string(result, "resultStatus")? {
                "SU" => request
                    .amount
                    .clone()
                    .ok_or(BybitResponseDecodeError::Missing("amount"))?,
                "P" => return Ok(BybitLoanMutationResponse::Processing),
                "FA" => return Ok(BybitLoanMutationResponse::Failed),
                value => {
                    return Err(BybitResponseDecodeError::Unsupported {
                        field: "result.resultStatus",
                        value: value.to_owned(),
                    });
                }
            },
            v1::LoanAction::Unspecified => {
                return Err(BybitResponseDecodeError::Unsupported {
                    field: "loan action",
                    value: request.action.to_string(),
                });
            }
        };
        let success = v1::LoanMutationSuccess {
            action: request.action,
            asset: request.asset.clone(),
            amount: Some(amount),
            exchange_transaction_id: None,
            mutation: request.mutation.clone(),
            transact_time: Some(timestamp(
                document
                    .get("time")
                    .and_then(Value::as_i64)
                    .ok_or(BybitResponseDecodeError::Missing("time"))?,
                v1::TimestampKind::SourceTransaction,
            )?),

            namespace: None,
        };
        Ok(BybitLoanMutationResponse::Succeeded(Box::new(success)))
    }

    pub fn decode_borrow_capacity(
        request: &v1::GetBorrowCapacityRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::BorrowCapacity, BybitResponseDecodeError> {
        request.validate_contract()?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let asset = string(result, "currency")?;
        if asset != request.asset {
            return Err(BybitResponseDecodeError::Unsupported {
                field: "result.currency",
                value: asset.to_owned(),
            });
        }
        let capacity = v1::BorrowCapacity {
            asset: request.asset.clone(),
            maximum_borrowable: Some(decimal(result, "maxLoan")?),
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)?),
        };
        capacity.validate_contract()?;
        Ok(capacity)
    }

    pub fn decode_borrow_interest_page(
        request: &v1::GetBorrowInterestRequest,
        body: &[u8],
    ) -> Result<BybitBorrowInterestPage, BybitResponseDecodeError> {
        request.validate_contract()?;
        let start_ms = timestamp_to_milliseconds(
            request
                .start_time
                .as_ref()
                .ok_or(BybitResponseDecodeError::Missing("start_time"))?,
        )?;
        let end_exclusive_ms = timestamp_to_milliseconds(
            request
                .end_time_exclusive
                .as_ref()
                .ok_or(BybitResponseDecodeError::Missing("end_time_exclusive"))?,
        )?;
        let document = success_document(body)?;
        let result = result_object(&document)?;
        let rows = required_array(result, "list")?;
        let (mut records, refused_rows) =
            decode_rows(rows, |row| -> Result<_, BybitResponseDecodeError> {
                let row = object(row, "result.list[]")?;
                let asset = string(row, "currency")?;
                if asset != request.asset {
                    return Err(BybitResponseDecodeError::Unsupported {
                        field: "result.list[].currency",
                        value: asset.to_owned(),
                    });
                }
                let created_time = i64_stringish(row, "createdTime")?;
                if !(start_ms..end_exclusive_ms).contains(&created_time) {
                    return Ok(None);
                }
                let record = v1::BorrowInterestRecord {
                    asset: asset.to_owned(),
                    interest: Some(decimal(row, "borrowCost")?),
                    principal: Some(decimal(row, "InterestBearingBorrowSize")?),
                    interest_rate: Some(decimal(row, "hourlyBorrowRate")?),
                    isolated_venue_symbol: None,
                    timestamp: Some(timestamp(
                        created_time,
                        v1::TimestampKind::SourceTransaction,
                    )?),

                    namespace: None,
                };
                record.validate_contract()?;
                Ok(Some(record))
            });
        records.sort_by(|left, right| {
            left.timestamp
                .as_ref()
                .expect("decoded borrow timestamp")
                .epoch_value
                .cmp(
                    &right
                        .timestamp
                        .as_ref()
                        .expect("decoded borrow timestamp")
                        .epoch_value,
                )
                .then_with(|| left.asset.cmp(&right.asset))
        });
        let batch = v1::BorrowInterestBatch {
            records,
            refused_rows,
        };
        Ok(BybitBorrowInterestPage {
            batch,
            next_page_cursor: next_cursor(result)?,
        })
    }
}

fn ensure_requested_amount(
    request: &v1::LoanMutationRequest,
    actual: &v1::ExactDecimal,
) -> Result<(), BybitResponseDecodeError> {
    let expected = request
        .amount
        .as_ref()
        .ok_or(BybitResponseDecodeError::Missing("amount"))?;
    if compare_venue_decimals(actual, expected)? != Ordering::Equal {
        return Err(BybitResponseDecodeError::Unsupported {
            field: "result.amount",
            value: format!("{:?}", actual),
        });
    }
    Ok(())
}

pub(super) fn success_document(body: &[u8]) -> Result<Value, BybitResponseDecodeError> {
    let document: Value = authenticated_from_slice(body)?;
    let root = document
        .as_object()
        .ok_or(BybitResponseDecodeError::Unsupported {
            field: "root",
            value: document.to_string(),
        })?;
    let code = root
        .get("retCode")
        .and_then(Value::as_i64)
        .ok_or(BybitResponseDecodeError::Missing("retCode"))?;
    if code != 0 {
        return Err(BybitResponseDecodeError::UpstreamFailure {
            code,
            message: root
                .get("retMsg")
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_owned(),
        });
    }
    Ok(document)
}

pub(super) fn result_object(
    document: &Value,
) -> Result<&Map<String, Value>, BybitResponseDecodeError> {
    document
        .get("result")
        .and_then(Value::as_object)
        .ok_or(BybitResponseDecodeError::Missing("result"))
}

pub(super) fn object<'a>(
    value: &'a Value,
    field: &'static str,
) -> Result<&'a Map<String, Value>, BybitResponseDecodeError> {
    value
        .as_object()
        .ok_or(BybitResponseDecodeError::Unsupported {
            field,
            value: value.to_string(),
        })
}

pub(super) fn required_array<'a>(
    object: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a [Value], BybitResponseDecodeError> {
    object
        .get(field)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or(BybitResponseDecodeError::Missing(field))
}

fn first_account(
    result: &Map<String, Value>,
) -> Result<&Map<String, Value>, BybitResponseDecodeError> {
    object(
        required_array(result, "list")?
            .first()
            .ok_or(BybitResponseDecodeError::Missing("result.list[0]"))?,
        "result.list[0]",
    )
}

pub(super) fn string<'a>(
    object: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a str, BybitResponseDecodeError> {
    object
        .get(field)
        .and_then(Value::as_str)
        .ok_or(BybitResponseDecodeError::Missing(field))
}

pub(super) fn stringish(
    object: &Map<String, Value>,
    field: &'static str,
) -> Result<String, BybitResponseDecodeError> {
    optional_stringish(object, field)?.ok_or(BybitResponseDecodeError::Missing(field))
}

pub(super) fn optional_stringish(
    object: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<String>, BybitResponseDecodeError> {
    object
        .get(field)
        .map(|value| match value {
            Value::String(value) => Ok(value.clone()),
            Value::Number(value) => Ok(value.to_string()),
            _ => Err(BybitResponseDecodeError::Unsupported {
                field,
                value: value.to_string(),
            }),
        })
        .transpose()
}

pub(super) fn decimal(
    object: &Map<String, Value>,
    field: &'static str,
) -> Result<v1::ExactDecimal, BybitResponseDecodeError> {
    let value = object
        .get(field)
        .ok_or(BybitResponseDecodeError::Missing(field))?;
    Ok(parse_venue_decimal(&serde_json::to_vec(value)?)?)
}

pub(super) fn negate_decimal(
    object: &Map<String, Value>,
    field: &'static str,
) -> Result<v1::ExactDecimal, BybitResponseDecodeError> {
    let value = stringish(object, field)?;
    let token = if value.starts_with('-') {
        value.trim_start_matches('-').to_owned()
    } else {
        format!("-{value}")
    };
    Ok(parse_venue_decimal(token.as_bytes())?)
}

pub(super) fn i64_stringish(
    object: &Map<String, Value>,
    field: &'static str,
) -> Result<i64, BybitResponseDecodeError> {
    optional_i64_stringish(object, field)?.ok_or(BybitResponseDecodeError::Missing(field))
}

pub(super) fn optional_i64_stringish(
    object: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<i64>, BybitResponseDecodeError> {
    optional_stringish(object, field)?
        .map(|value| {
            value
                .parse::<i64>()
                .map_err(|_| BybitResponseDecodeError::Unsupported { field, value })
        })
        .transpose()
}

/// A flag, absent when the row leaves it out.
fn optional_booleanish(
    object: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<bool>, BybitResponseDecodeError> {
    object
        .get(field)
        .map(|value| match value {
            Value::Bool(value) => Ok(*value),
            Value::String(value) if matches!(value.as_str(), "1" | "true" | "True") => Ok(true),
            Value::String(value) if matches!(value.as_str(), "0" | "false" | "False") => Ok(false),
            value => Err(BybitResponseDecodeError::Unsupported {
                field,
                value: value.to_string(),
            }),
        })
        .transpose()
}

fn required_scope(
    scope: Option<&v1::ExecutionAccountScope>,
) -> Result<&v1::ExecutionAccountScope, BybitResponseDecodeError> {
    let scope = scope.ok_or(BybitResponseDecodeError::Missing("account_scope"))?;
    scope.validate_contract()?;
    Ok(scope)
}

fn required_instrument(
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<&v1::InstrumentIdentity, BybitResponseDecodeError> {
    let instrument = instrument.ok_or(BybitResponseDecodeError::Missing("instrument"))?;
    instrument.validate_contract()?;
    Ok(instrument)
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

/// An order row's client order ID. Bybit states an empty `orderLinkId` for an
/// order placed without one, such as from its app; that order is named by its
/// `orderId` alone.
pub(super) fn client_order_id(
    row: &Map<String, Value>,
) -> Result<Option<String>, BybitResponseDecodeError> {
    let id = stringish(row, "orderLinkId")?;
    Ok((!id.is_empty()).then_some(id))
}

fn selected_client_order_id(selector: &v1::OrderSelector) -> Option<String> {
    match &selector.order_id {
        Some(v1::order_selector::OrderId::ClientOrderId(value)) => Some(value.clone()),
        Some(v1::order_selector::OrderId::ExchangeOrderId(_)) | None => None,
    }
}

/// Whether one history row carries the exact identity the caller requested.
fn row_holds_selector(
    row: &Map<String, Value>,
    selector: &v1::OrderSelector,
) -> Result<bool, BybitResponseDecodeError> {
    Ok(match selector.order_id.as_ref() {
        Some(v1::order_selector::OrderId::ClientOrderId(expected)) => {
            optional_stringish(row, "orderLinkId")?.as_deref() == Some(expected.as_str())
        }
        Some(v1::order_selector::OrderId::ExchangeOrderId(expected)) => {
            optional_stringish(row, "orderId")?.as_deref() == Some(expected.as_str())
        }
        None => return Err(BybitResponseDecodeError::Missing("order_id")),
    })
}

/// The transfer identity this request dispatches under, so the venue's own
/// history can be read back under the same identity.
fn transfer_caller_id(request: &v1::TransferRequest) -> Result<String, BybitResponseDecodeError> {
    let mutation = request
        .mutation
        .as_ref()
        .ok_or(BybitResponseDecodeError::Missing("mutation"))?;
    Ok(super::execution::transfer_id(&mutation.command_id))
}

fn selected_exchange_order_id(selector: &v1::OrderSelector) -> Option<String> {
    match &selector.order_id {
        Some(v1::order_selector::OrderId::ExchangeOrderId(value)) => Some(value.clone()),
        Some(v1::order_selector::OrderId::ClientOrderId(_)) | None => None,
    }
}

pub(super) fn order_record(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    row: &Map<String, Value>,
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, BybitResponseDecodeError> {
    ensure_symbol(instrument, string(row, "symbol")?)?;
    // A conditional or TP/SL row states as `orderType` the order it places once
    // triggered. Bybit matches a market order as an IOC limit order at a
    // protection price and states both on the row; the order itself has neither.
    let order_type = order_type(string(row, "orderType")?)?;
    let (price, execution_constraint) = if order_type == v1::OrderType::Market {
        (None, None)
    } else {
        (
            optional_stringish(row, "price")?
                .filter(|value| !value.is_empty())
                .map(|value| {
                    parse_venue_decimal(value.as_bytes()).map_err(BybitResponseDecodeError::from)
                })
                .transpose()?,
            optional_stringish(row, "timeInForce")?
                .filter(|value| !value.is_empty())
                .map(|value| time_in_force(&value).map(i32::from))
                .transpose()?,
        )
    };
    let venue_status = string(row, "orderStatus")?;
    let state = order_state(venue_status)?;
    let venue_cumulative_filled_quantity = decimal(row, "cumExecQty")?;
    let order_update_ms = i64_stringish(row, "updatedTime")?;
    let cumulative_quote_quantity = optional_decimal(row, "cumExecValue")?;
    let (position_side, position_side_origin) = order_position_side(instrument.market_type, row)?;
    let mut record = v1::OrderRecord {
        order: Some(order_reference(
            scope,
            instrument,
            client_order_id(row)?,
            Some(stringish(row, "orderId")?),
        )),
        side: Some(side(string(row, "side")?)? as i32),
        order_type: Some(order_type as i32),
        original_size: Some(v1::OrderSize {
            size: Some(
                if instrument.market_type == v1::MarketType::Spot as i32
                    && order_type == v1::OrderType::Market
                {
                    match string(row, "marketUnit")? {
                        "baseCoin" => v1::order_size::Size::BaseQuantity(decimal(row, "qty")?),
                        "quoteCoin" => v1::order_size::Size::QuoteQuantity(decimal(row, "qty")?),
                        value => {
                            return Err(BybitResponseDecodeError::Unsupported {
                                field: "marketUnit",
                                value: value.into(),
                            })
                        }
                    }
                } else {
                    v1::order_size::Size::BaseQuantity(decimal(row, "qty")?)
                },
            ),
        }),
        price,
        execution_constraint,
        executed_quantity: Some(venue_cumulative_filled_quantity.clone()),
        cumulative_quote_quantity_origin: cumulative_quote_quantity
            .is_some()
            .then_some(v1::ValueOrigin::Venue as i32),
        cumulative_quote_quantity,
        position_side,
        position_side_origin,
        reduce_only: optional_booleanish(row, "reduceOnly")?,
        source_time: Some(timestamp(
            order_update_ms,
            v1::TimestampKind::SourceTransaction,
        )?),
        ..Default::default()
    };
    OrderProvenance::new(
        state,
        venue_status,
        timestamp(observed_at_ms, v1::TimestampKind::Producer)?,
    )
    .with_venue_cumulative_filled_quantity(venue_cumulative_filled_quantity)
    .with_terminal_at(timestamp(order_update_ms, v1::TimestampKind::SourceEvent)?)
    .apply(&mut record)?;
    Ok(record)
}

/// The account's coin rows, each decoded on its own. A nonempty `assets` keeps
/// only rows naming one of them.
fn account_balances(
    account: &Map<String, Value>,
    assets: &[String],
) -> Result<(Vec<v1::BalanceRecord>, Vec<v1::RowRefusal>), BybitResponseDecodeError> {
    let requested = |coin: &&Value| {
        assets.is_empty()
            || coin
                .get("coin")
                .and_then(Value::as_str)
                .is_some_and(|asset| assets.iter().any(|wanted| wanted == asset))
    };
    let rows = required_array(account, "coin")?.iter().filter(requested);
    let (mut balances, refused_rows) =
        decode_rows(rows, |coin| -> Result<_, BybitResponseDecodeError> {
            let coin = object(coin, "coin[]")?;
            let balance = v1::BalanceRecord {
                asset: string(coin, "coin")?.to_owned(),
                balance: Some(v1::balance_record::Balance::Unified(unified_balance(coin)?)),

                freshness: None,
            };
            balance.validate_contract()?;
            Ok(Some(balance))
        });
    balances.sort_by(|left, right| left.asset.cmp(&right.asset));
    Ok((balances, refused_rows))
}

/// One coin in Bybit's unified wallet. REST corrections and private wallet
/// events use the same native fields.
pub(super) fn unified_balance(
    coin: &Map<String, Value>,
) -> Result<v1::UnifiedBalance, BybitResponseDecodeError> {
    Ok(v1::UnifiedBalance {
        wallet_balance: Some(decimal(coin, "walletBalance")?),
        equity: Some(decimal(coin, "equity")?),
        // A unified account states no per-coin available balance:
        // `availableToWithdraw` is deprecated and always empty.
        available_balance: None,
        borrowed: optional_decimal(coin, "borrowAmount")?,
        unrealized_profit: optional_decimal(coin, "unrealisedPnl")?,
        locked: optional_decimal(coin, "locked")?,
        interest: optional_decimal(coin, "accruedInterest")?,
        net_asset: None,
        spot_borrow: optional_decimal(coin, "spotBorrow")?,
    })
}

fn account_totals(
    account: &Map<String, Value>,
) -> Result<v1::AccountTotals, BybitResponseDecodeError> {
    Ok(v1::AccountTotals {
        multi_assets_margin: None,
        asset: None,
        wallet_balance: optional_decimal(account, "totalWalletBalance")?,
        available_balance: optional_decimal(account, "totalAvailableBalance")?,
        unrealized_profit: optional_decimal(account, "totalPerpUPL")?,
        margin_balance: optional_decimal(account, "totalMarginBalance")?,
        initial_margin: optional_decimal(account, "totalInitialMargin")?,
        maintenance_margin: optional_decimal(account, "totalMaintenanceMargin")?,
        margin_ratio: optional_decimal(account, "accountMMRate")?,
    })
}

/// A decimal Bybit may leave out or state as an empty string; either is absent.
pub(super) fn optional_decimal(
    object: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, BybitResponseDecodeError> {
    object
        .get(field)
        .filter(|value| value.as_str() != Some(""))
        .map(|value| Ok(parse_venue_decimal(&serde_json::to_vec(value)?)?))
        .transpose()
}

pub(super) fn execution_is_fill(
    row: &Map<String, Value>,
) -> Result<bool, BybitResponseDecodeError> {
    Ok(matches!(
        string(row, "execType")?,
        "Trade" | "BlockTrade" | "BustTrade" | "AdlTrade"
    ))
}

/// Non-trade executions retain their native kind and amounts on both paths.
pub(super) fn native_execution_entry(
    row: &Map<String, Value>,
    instrument: v1::InstrumentIdentity,
    namespaces: &Namespaces,
) -> Result<v1::NativeExecutionEntry, BybitResponseDecodeError> {
    let client_order_id = optional_stringish(row, "orderLinkId")?.filter(|id| !id.is_empty());
    let mut components = Vec::new();
    for field in ["closedSize", "execFeeV2", "execPnl", "execValue", "feeRate"] {
        if let Some(value) = optional_decimal(row, field)? {
            components.push(v1::NativeEntryAmount {
                native_field: field.to_owned(),
                value: Some(value),
                asset: None,
            });
        }
    }
    let entry = v1::NativeExecutionEntry {
        instrument: Some(instrument),
        entry_id: stringish(row, "execId")?,
        native_kind: string(row, "execType")?.to_owned(),
        exchange_order_id: optional_stringish(row, "orderId")?.filter(|id| !id.is_empty()),
        namespace: Some(namespaces.owner(
            v1::ExiVenue::Bybit as i32,
            client_order_id.as_deref().unwrap_or(""),
        )),
        client_order_id,
        side: optional_stringish(row, "side")?
            .filter(|value| !value.is_empty() && value != "None")
            .map(|value| side(&value).map(|side| side as i32))
            .transpose()?,
        price: optional_decimal(row, "execPrice")?,
        size: optional_decimal(row, "execQty")?,
        commission: optional_decimal(row, "execFee")?,
        commission_asset: optional_stringish(row, "feeCurrency")?.filter(|asset| !asset.is_empty()),
        trade_time: Some(timestamp(
            i64_stringish(row, "execTime")?,
            v1::TimestampKind::SourceTransaction,
        )?),
        observed_at: Some(timestamp(
            crate::clock::epoch_ms_now()?,
            v1::TimestampKind::Producer,
        )?),
        components,
        ..Default::default()
    };
    entry.validate_contract()?;
    Ok(entry)
}

/// One execution row as a fill; the REST and stream paths share it.
pub(super) fn fill_record(
    row: &Map<String, Value>,
    instrument: v1::InstrumentIdentity,
) -> Result<v1::FillRecord, BybitResponseDecodeError> {
    let is_maker = optional_booleanish(row, "isMaker")?;
    let client_order_id = stringish(row, "orderLinkId")?;
    let namespace = client_order_id.is_empty().then(|| "foreign".to_owned());
    Ok(v1::FillRecord {
        instrument: Some(instrument),
        client_order_id,
        exchange_order_id: stringish(row, "orderId")?,
        trade_id: stringish(row, "execId")?,
        side: side(string(row, "side")?)? as i32,
        price: Some(decimal(row, "execPrice")?),
        quantity: Some(decimal(row, "execQty")?),
        quote_quantity: Some(decimal(row, "execValue")?),
        quote_quantity_origin: v1::ValueOrigin::Venue as i32,
        commission: Some(decimal(row, "execFee")?),
        commission_asset: string(row, "feeCurrency")?.to_owned(),
        is_maker,
        is_maker_origin: is_maker.map(|_| v1::ValueOrigin::Venue as i32),
        transact_time: Some(timestamp(
            i64_stringish(row, "execTime")?,
            v1::TimestampKind::SourceTransaction,
        )?),
        rebate: None,
        rebate_asset: None,
        realized_pnl: None,
        realized_pnl_asset: None,

        namespace,
        position_side: if row.get("positionIdx").is_some() {
            Some(position_side(row)? as i32)
        } else {
            None
        },
        native_execution_type: optional_stringish(row, "execType")?
            .filter(|value| !value.is_empty()),
        forced_cause: forced_cause(row)?,
    })
}

/// Bybit states both takeover execution types and laddered-order create types.
fn forced_cause(row: &Map<String, Value>) -> Result<Option<i32>, BybitResponseDecodeError> {
    let execution = optional_stringish(row, "execType")?;
    let created = optional_stringish(row, "createType")?;
    let by_execution = match execution.as_deref() {
        Some("BustTrade") => Some(v1::ForcedExecutionCause::Liquidation),
        Some("AdlTrade") => Some(v1::ForcedExecutionCause::Adl),
        _ => None,
    };
    let by_creation = match created.as_deref() {
        Some("CreateByLiq" | "CreateByTakeOver_PassThrough") => {
            Some(v1::ForcedExecutionCause::Liquidation)
        }
        Some("CreateByAdl_PassThrough") => Some(v1::ForcedExecutionCause::Adl),
        _ => None,
    };
    if matches!((by_execution,by_creation),(Some(a),Some(b)) if a!=b) {
        return Err(BybitResponseDecodeError::Unsupported {
            field: "execType/createType",
            value: "the stated forced causes disagree".to_owned(),
        });
    }
    Ok(by_execution.or(by_creation).map(|cause| cause as i32))
}

/// One position row as a record; the REST and stream paths share it so they agree.
pub(super) fn position_record(
    row: &Map<String, Value>,
    instrument: v1::InstrumentIdentity,
    quantity: v1::ExactDecimal,
) -> Result<v1::PositionRecord, BybitResponseDecodeError> {
    let notional = optional_decimal(row, "positionValue")?;
    let position = v1::PositionRecord {
        instrument: Some(instrument),
        position_side: position_side(row)? as i32,
        quantity: Some(quantity),
        entry_price: optional_decimal(row, "avgPrice")?,
        mark_price: optional_decimal(row, "markPrice")?,
        notional_origin: notional.is_some().then_some(v1::ValueOrigin::Venue as i32),
        notional,
        unrealized_pnl: optional_decimal(row, "unrealisedPnl")?,
        liquidation_price: optional_decimal(row, "liqPrice")?,
        leverage_value: optional_decimal(row, "leverage")?,
        leverage: optional_stringish(row, "leverage")?
            .filter(|value| !value.is_empty())
            .and_then(|value| value.parse::<u32>().ok()),
        // `tradeMode` is deprecated and always 0; Bybit states the margin mode per account.
        margin_mode: None,
        update_time: Some(timestamp(
            i64_stringish(row, "updatedTime")?,
            v1::TimestampKind::SourceTransaction,
        )?),

        freshness: None,
    };
    position.validate_contract()?;
    Ok(position)
}

/// An empty UTA transaction-log page states `"nextPageCursor": null`.
pub(super) fn next_cursor(
    result: &Map<String, Value>,
) -> Result<Option<String>, BybitResponseDecodeError> {
    if result.get("nextPageCursor").is_some_and(Value::is_null) {
        return Ok(None);
    }
    Ok(optional_stringish(result, "nextPageCursor")?.filter(|value| !value.is_empty()))
}

fn ensure_symbol(
    instrument: &v1::InstrumentIdentity,
    actual: &str,
) -> Result<(), BybitResponseDecodeError> {
    if instrument.venue_symbol == actual {
        Ok(())
    } else {
        Err(BybitResponseDecodeError::SymbolMismatch {
            expected: instrument.venue_symbol.clone(),
            actual: actual.to_owned(),
        })
    }
}

fn instrument_for_scope(
    scope: &v1::ExecutionAccountScope,
    symbol: &str,
) -> Result<v1::InstrumentIdentity, BybitResponseDecodeError> {
    let market = match v1::WalletKind::try_from(scope.wallet).map_err(|_| {
        BybitResponseDecodeError::Unsupported {
            field: "wallet",
            value: scope.wallet.to_string(),
        }
    })? {
        v1::WalletKind::Spot | v1::WalletKind::CrossMargin => v1::MarketType::Spot,
        v1::WalletKind::Futures => v1::MarketType::Futures,
        v1::WalletKind::Unified => {
            return Err(BybitResponseDecodeError::Unsupported {
                field: "wallet",
                value: "unified open-order pages require an instrument".to_owned(),
            });
        }
        v1::WalletKind::Funding | v1::WalletKind::Unspecified => {
            return Err(BybitResponseDecodeError::Unsupported {
                field: "wallet",
                value: scope.wallet.to_string(),
            });
        }
    };
    Ok(instrument_identity(market, symbol))
}

fn futures_instrument(symbol: &str) -> v1::InstrumentIdentity {
    instrument_identity(v1::MarketType::Futures, symbol)
}

/// The wallets Bybit's transfer history names. The Unified Trading Account is
/// one venue account type, so every wallet EXI addresses inside it reads back
/// as unified; an account type EXI cannot name is refused rather than guessed.
pub(super) fn transfer_wallet(
    account_type: &str,
) -> Result<v1::WalletKind, BybitResponseDecodeError> {
    match account_type {
        "UNIFIED" => Ok(v1::WalletKind::Unified),
        "FUND" => Ok(v1::WalletKind::Funding),
        "SPOT" => Ok(v1::WalletKind::Spot),
        other => Err(BybitResponseDecodeError::Unsupported {
            field: "accountType",
            value: other.to_owned(),
        }),
    }
}

/// The transfer statuses Bybit states; another value is no status.
pub(super) fn transfer_status(value: &str) -> Option<v1::TransferStatus> {
    match value {
        "SUCCESS" => Some(v1::TransferStatus::Completed),
        "FAILED" => Some(v1::TransferStatus::Failed),
        "PENDING" => Some(v1::TransferStatus::Pending),
        _ => None,
    }
}

pub(super) fn instrument_identity(market: v1::MarketType, symbol: &str) -> v1::InstrumentIdentity {
    let market_name = match market {
        v1::MarketType::Spot => "spot",
        v1::MarketType::Futures => "futures",
        v1::MarketType::Unspecified => unreachable!(),
    };
    v1::InstrumentIdentity {
        instrument_id: format!("instrument://bybit/{market_name}/{symbol}"),
        venue: v1::ExiVenue::Bybit as i32,
        market_type: market as i32,
        venue_symbol: symbol.to_owned(),
    }
}

fn order_sort_key(record: &v1::OrderRecord) -> (&str, &str) {
    let order = record.order.as_ref().expect("decoded order reference");
    (
        order
            .instrument
            .as_ref()
            .expect("decoded order instrument")
            .venue_symbol
            .as_str(),
        order.exchange_order_id.as_deref().unwrap_or(""),
    )
}

fn position_sort_key(record: &v1::PositionRecord) -> (&str, i32) {
    (
        record
            .instrument
            .as_ref()
            .expect("decoded position instrument")
            .venue_symbol
            .as_str(),
        record.position_side,
    )
}

pub(super) fn side(value: &str) -> Result<v1::OrderSide, BybitResponseDecodeError> {
    match value {
        "Buy" => Ok(v1::OrderSide::Buy),
        "Sell" => Ok(v1::OrderSide::Sell),
        _ => Err(BybitResponseDecodeError::Unsupported {
            field: "side",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn order_type(value: &str) -> Result<v1::OrderType, BybitResponseDecodeError> {
    match value {
        "Limit" => Ok(v1::OrderType::Limit),
        "Market" => Ok(v1::OrderType::Market),
        _ => Err(BybitResponseDecodeError::Unsupported {
            field: "orderType",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn time_in_force(
    value: &str,
) -> Result<v1::OrderExecutionConstraint, BybitResponseDecodeError> {
    match value {
        "GTC" => Ok(v1::OrderExecutionConstraint::Gtc),
        "IOC" => Ok(v1::OrderExecutionConstraint::Ioc),
        "FOK" => Ok(v1::OrderExecutionConstraint::Fok),
        "PostOnly" => Ok(v1::OrderExecutionConstraint::PostOnly),
        "RPI" => Ok(v1::OrderExecutionConstraint::Rpi),
        _ => Err(BybitResponseDecodeError::Unsupported {
            field: "timeInForce",
            value: value.to_owned(),
        }),
    }
}

/// Classifies one raw Bybit order status.
///
/// `Triggered` is the conditional order's transition from `Untriggered` to
/// `New`; it can still execute, so it is live like the other active statuses.
pub(super) fn order_state(value: &str) -> Result<VenueOrderState, BybitResponseDecodeError> {
    match value {
        "Created" | "Untriggered" | "Triggered" | "New" | "PartiallyFilled" => {
            Ok(VenueOrderState::Live)
        }
        "Filled" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        "Cancelled" | "Deactivated" | "PartiallyFilledCanceled" => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled))
        }
        "Rejected" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected)),
        _ => Err(BybitResponseDecodeError::Unsupported {
            field: "orderStatus",
            value: value.to_owned(),
        }),
    }
}

/// The side `positionIdx` states, absent when the row leaves it out.
fn stated_position_side(
    object: &Map<String, Value>,
) -> Result<Option<v1::PositionSide>, BybitResponseDecodeError> {
    optional_stringish(object, "positionIdx")?
        .map(|value| match value.as_str() {
            "0" => Ok(v1::PositionSide::OneWay),
            "1" => Ok(v1::PositionSide::Long),
            "2" => Ok(v1::PositionSide::Short),
            _ => Err(BybitResponseDecodeError::Unsupported {
                field: "positionIdx",
                value,
            }),
        })
        .transpose()
}

fn position_side(
    object: &Map<String, Value>,
) -> Result<v1::PositionSide, BybitResponseDecodeError> {
    stated_position_side(object)?.ok_or(BybitResponseDecodeError::Missing("positionIdx"))
}

/// An order's side and its origin: a spot order's one-way side is the market's
/// structure; a futures order's is the venue's `positionIdx`, absent when unstated.
pub(super) fn order_position_side(
    market_type: i32,
    object: &Map<String, Value>,
) -> Result<(Option<i32>, Option<i32>), BybitResponseDecodeError> {
    if market_type == v1::MarketType::Spot as i32 {
        return Ok((
            Some(v1::PositionSide::OneWay as i32),
            Some(v1::ValueOrigin::Derived as i32),
        ));
    }
    Ok(match stated_position_side(object)? {
        Some(side) => (Some(side as i32), Some(v1::ValueOrigin::Venue as i32)),
        None => (None, None),
    })
}

pub(super) fn timestamp(
    epoch_ms: i64,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, BybitResponseDecodeError> {
    if epoch_ms < 0 {
        return Err(BybitResponseDecodeError::Unsupported {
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

fn timestamp_to_milliseconds(value: &v1::Timestamp) -> Result<i64, BybitResponseDecodeError> {
    value.validate_contract()?;
    if value.epoch_value < 0 {
        return Err(BybitResponseDecodeError::InvalidTimestamp);
    }
    let unit =
        v1::TimeUnit::try_from(value.unit).map_err(|_| BybitResponseDecodeError::Unsupported {
            field: "timestamp.unit",
            value: value.unit.to_string(),
        })?;
    match unit {
        v1::TimeUnit::Nanoseconds if value.epoch_value % 1_000_000 == 0 => {
            Ok(value.epoch_value / 1_000_000)
        }
        v1::TimeUnit::Microseconds if value.epoch_value % 1_000 == 0 => {
            Ok(value.epoch_value / 1_000)
        }
        v1::TimeUnit::Milliseconds => Ok(value.epoch_value),
        v1::TimeUnit::Seconds => value
            .epoch_value
            .checked_mul(1_000)
            .ok_or(BybitResponseDecodeError::InvalidTimestamp),
        v1::TimeUnit::Nanoseconds | v1::TimeUnit::Microseconds | v1::TimeUnit::Unspecified => {
            Err(BybitResponseDecodeError::InvalidTimestamp)
        }
    }
}
