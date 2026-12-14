use super::catalog::{futures_contract_lookup, FuturesContract, MexcCatalogError};
use super::futures_execution::timestamp_milliseconds;
use crate::venue::dispatch::{decode_rows, decode_rows_naming};
use crate::venue::language::placement_acknowledgement;
use crate::venue::WireToken;
use crate::venue::{
    add_venue_decimals, authenticated_from_str, compare_venue_decimals, is_zero_decimal,
    multiply_venue_decimals, negate_venue_decimal, parse_venue_decimal, OrderProvenance,
    VenueDecimalError, VenueOrderState,
};
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::value::RawValue;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MexcFuturesResponseDecodeError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error("invalid MEXC futures response JSON")]
    Json(#[from] serde_json::Error),
    #[error("MEXC futures response is not UTF-8 JSON")]
    Utf8,
    #[error("MEXC futures response omitted {0}")]
    Missing(&'static str),
    #[error("MEXC futures response returned unsupported {field}: {value}")]
    Unsupported { field: &'static str, value: String },
    #[error("MEXC futures response symbol does not match the typed request")]
    SymbolMismatch,
    #[error("MEXC futures response changed the submitted client order ID")]
    ClientOrderIdMismatch,
    #[error("MEXC futures response changed the exchange order ID during reconciliation")]
    ExchangeOrderIdMismatch,
    #[error("MEXC futures response has no durable client-order identity for order {0}")]
    MissingOrderIdentity(String),
    #[error("MEXC futures supplemental contract detail is missing for {0}")]
    MissingContractDetail(String),
    #[error("MEXC futures contract {0} has no size until a futures catalog read states it")]
    UnknownContractSize(String),
    #[error(transparent)]
    Catalog(#[from] MexcCatalogError),
    #[error("MEXC futures supplemental contract size is not positive for {0}")]
    InvalidContractSize(String),
    #[error("MEXC futures supplemental mark price is not positive for {0}")]
    InvalidMarkPrice(String),
    #[error("MEXC futures response page {actual} does not match requested page {expected}")]
    PageMismatch { expected: u32, actual: u32 },
    #[error("MEXC futures response contains invalid pagination metadata: {0}")]
    InvalidPagination(&'static str),
}

#[derive(Debug, Clone, PartialEq)]
pub struct MexcFuturesFundingIncomePage {
    pub batch: v1::FundingIncomeBatch,
    pub page_num: u32,
    pub page_size: u32,
    pub total_count: u64,
    pub total_pages: u32,
}

pub struct MexcFuturesExecutionResponseDecoder;

impl MexcFuturesExecutionResponseDecoder {
    /// The venue answers a placement with the order's id alone, so the answer
    /// is an acknowledgement; the order's state follows on the private stream
    /// or an order read.
    pub fn decode_order_acknowledgement(
        request: &v1::PlaceOrderRequest,
        submit_body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderAcknowledgement, MexcFuturesResponseDecodeError> {
        request.validate_contract()?;
        Ok(placement_acknowledgement(
            request,
            request.client_order_id.clone(),
            submit_exchange_order_id(submit_body)?,
            None,
            None,
            observed_at_ms,
        )?)
    }

    pub fn decode_edit_acknowledgement(
        order: v1::OrderReference,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderAcknowledgement, MexcFuturesResponseDecodeError> {
        let id = submit_exchange_order_id(body)?;
        if order.exchange_order_id.as_deref() != Some(id.as_str()) {
            return Err(MexcFuturesResponseDecodeError::ExchangeOrderIdMismatch);
        }
        Ok(v1::OrderAcknowledgement {
            order: Some(order),
            observed_at: Some(crate::venue::dispatch::producer_timestamp_ms(
                observed_at_ms,
            )),
            source_time: None,
            venue_status: None,
        })
    }

    /// The venue answers a cancel with the canceled order's own row, so the
    /// decoded fact carries the venue's state and cumulative quantities for it.
    pub fn decode_cancel_order(
        request: &v1::CancelOrderRequest,
        reconciliation_body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::CancelOrderSuccess, MexcFuturesResponseDecodeError> {
        request.validate_contract()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("order"))?;
        let scope = selector
            .account_scope
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("account_scope"))?;
        let instrument = selector
            .instrument
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("instrument"))?;
        let wire: FuturesOrderWire = decode_one(reconciliation_body)?;
        ensure_symbol(instrument, &wire.symbol)?;
        let exchange_order_id = wire.order_id.as_string();
        match selector.order_id.as_ref() {
            Some(v1::order_selector::OrderId::ClientOrderId(expected)) => {
                if &wire.external_order_id != expected {
                    return Err(MexcFuturesResponseDecodeError::ClientOrderIdMismatch);
                }
            }
            Some(v1::order_selector::OrderId::ExchangeOrderId(expected)) => {
                if &exchange_order_id != expected {
                    return Err(MexcFuturesResponseDecodeError::ExchangeOrderIdMismatch);
                }
                if wire.external_order_id.trim().is_empty() {
                    return Err(MexcFuturesResponseDecodeError::MissingOrderIdentity(
                        exchange_order_id,
                    ));
                }
            }
            None => return Err(MexcFuturesResponseDecodeError::Missing("cancel order ID")),
        }
        let order = order_record(scope, instrument, wire, observed_at_ms)?;
        let success = v1::CancelOrderSuccess { order: Some(order) };
        success.validate_contract()?;
        Ok(success)
    }

    pub fn decode_order_record(
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, MexcFuturesResponseDecodeError> {
        scope.validate_contract()?;
        instrument.validate_contract()?;
        order_record(scope, instrument, decode_one(body)?, observed_at_ms)
    }

    /// Whether the answer states no order at all: a successful envelope that
    /// carries no order row. MEXC answers that for an order read by a client
    /// order id it does not hold (observed 2026-10-01), which is the venue
    /// stating the order is not there.
    pub fn states_no_order(body: &[u8]) -> Result<bool, MexcFuturesResponseDecodeError> {
        let payload: serde_json::Value = authenticated_from_str(response_payload(body)?)?;
        let serde_json::Value::Object(object) = payload else {
            return Ok(false);
        };
        Ok(!object.contains_key("symbol") && !object.contains_key("orderId"))
    }

    pub fn decode_order_records(
        scope: &v1::ExecutionAccountScope,
        requested_instrument: Option<&v1::InstrumentIdentity>,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecordBatch, MexcFuturesResponseDecodeError> {
        scope.validate_contract()?;
        if let Some(instrument) = requested_instrument {
            instrument.validate_contract()?;
        }
        // Each row states its symbol before its fields decode, so a refusal
        // after that point names the instrument the row states.
        let rows = payload_rows::<serde_json::Value>(body)?;
        let (mut orders, refused_rows) = decode_rows_naming(&rows, |row| {
            let mut instrument = None;
            let decoded: Result<Option<v1::OrderRecord>, MexcFuturesResponseDecodeError> = (|| {
                let wire: FuturesOrderWire = serde_json::from_value(row.clone())?;
                let resolved = match requested_instrument {
                    Some(value) => value.clone(),
                    None => futures_instrument(&canonical_symbol(&wire.symbol)?),
                };
                instrument = Some(resolved.clone());
                let order = order_record(scope, &resolved, wire, observed_at_ms)?;
                order.validate_contract()?;
                Ok(Some(order))
            })(
            );
            (instrument, decoded)
        });
        orders.sort_by(|left, right| {
            let left = left.order.as_ref().expect("decoded order reference");
            let right = right.order.as_ref().expect("decoded order reference");
            left.instrument
                .as_ref()
                .expect("decoded order instrument")
                .venue_symbol
                .cmp(
                    &right
                        .instrument
                        .as_ref()
                        .expect("decoded order instrument")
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

    pub fn decode_positions(
        request: &v1::GetPositionsRequest,
        positions_body: &[u8],
        contract_details_body: &[u8],
        tickers_body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::PositionBatch, MexcFuturesResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("account_scope"))?;
        let (positions, refused_rows) = position_records(
            request.instrument.as_ref(),
            positions_body,
            contract_details_body,
            tickers_body,
        )?;
        let batch = v1::PositionBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(producer_timestamp(observed_at_ms)?),
            positions,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_balances(
        request: &v1::GetBalancesRequest,
        assets_body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::BalanceBatch, MexcFuturesResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("account_scope"))?;
        let (balances, refused_rows) = futures_balances(assets_body, &request.assets)?;
        let batch = v1::BalanceBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(producer_timestamp(observed_at_ms)?),
            balances,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
        assets_body: &[u8],
        positions_body: &[u8],
        contract_details_body: &[u8],
        tickers_body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::AccountSnapshot, MexcFuturesResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("account_scope"))?;
        let (balances, mut refused_rows) = futures_balances(assets_body, &[])?;
        let (positions, refused_positions) =
            position_records(None, positions_body, contract_details_body, tickers_body)?;
        refused_rows.extend(refused_positions);
        // MEXC states each asset's values on its own row and no account total
        // or key permission; EXI does not sum assets of different currencies.
        let snapshot = v1::AccountSnapshot {
            account_scope: Some(scope.clone()),
            observed_at: Some(producer_timestamp(observed_at_ms)?),
            permissions: Some(v1::AccountPermissions::default()),
            totals: None,
            balances,
            positions,
            source_update_time: None,

            freshness: None,

            snapshot_time: None,
            refused_rows,
        };
        Ok(snapshot)
    }

    pub fn parse_fill_rows(
        request: &v1::GetFillsRequest,
        body: &[u8],
    ) -> Result<Vec<serde_json::Value>, MexcFuturesResponseDecodeError> {
        request.validate_venue_read()?;
        payload_rows(body)
    }

    /// Read only the venue order ids for enrichment; malformed fill rows are
    /// still refused by `decode_fill_rows`.
    pub fn fill_exchange_order_ids(rows: &[serde_json::Value]) -> BTreeSet<String> {
        rows.iter()
            .filter_map(|row| row.get("orderId"))
            .filter_map(|order_id| serde_json::from_value::<WireToken>(order_id.clone()).ok())
            .map(|order_id| order_id.as_string())
            .collect()
    }

    pub fn decode_fills(
        request: &v1::GetFillsRequest,
        client_order_ids: &BTreeMap<String, String>,
        body: &[u8],
    ) -> Result<v1::FillBatch, MexcFuturesResponseDecodeError> {
        let rows = Self::parse_fill_rows(request, body)?;
        Self::decode_fill_rows(request, client_order_ids, &rows)
    }

    pub fn decode_fill_rows(
        request: &v1::GetFillsRequest,
        client_order_ids: &BTreeMap<String, String>,
        rows: &[serde_json::Value],
    ) -> Result<v1::FillBatch, MexcFuturesResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("instrument"))?;
        // The read names one instrument, and every row it refuses states it.
        let (mut fills, refused_rows) = decode_typed_rows(rows, |wire: FuturesFillWire| {
            ensure_symbol(instrument, &wire.symbol)?;
            let exchange_order_id = wire.order_id.as_string();
            if request
                .exchange_order_id
                .as_deref()
                .is_some_and(|selected| selected != exchange_order_id.as_str())
            {
                return Ok(None);
            }
            let client_order_id = client_order_ids
                .get(&exchange_order_id)
                .cloned()
                .ok_or_else(|| {
                    MexcFuturesResponseDecodeError::MissingOrderIdentity(exchange_order_id.clone())
                })?;
            if request
                .client_order_id
                .as_deref()
                .is_some_and(|selected| selected != client_order_id.as_str())
            {
                return Ok(None);
            }
            let price = decimal("price", &wire.price)?;
            let quantity = contract(&wire.symbol)?.base_quantity(&decimal("vol", &wire.volume)?)?;
            let (quote_quantity, quote_quantity_origin) = match &wire.amount {
                Some(value) => (decimal("amount", value)?, v1::ValueOrigin::Venue),
                None => (
                    multiply_venue_decimals(&price, &quantity)?,
                    v1::ValueOrigin::Derived,
                ),
            };
            let commission = sum_fee(
                wire.maker_fee.as_ref(),
                wire.taker_fee.as_ref(),
                wire.fee.as_ref(),
                &quantity,
            )?;
            let fill = v1::FillRecord {
                is_maker_origin: wire.is_taker.map(|_| v1::ValueOrigin::Venue as i32),
                quote_quantity_origin: quote_quantity_origin as i32,
                instrument: Some(instrument.clone()),
                client_order_id,
                exchange_order_id,
                trade_id: wire.id.as_string(),
                side: side(wire.side)? as i32,
                price: Some(price),
                quantity: Some(quantity),
                quote_quantity: Some(quote_quantity),
                commission: Some(commission),
                commission_asset: wire.fee_currency,
                is_maker: wire.is_taker.map(|is_taker| !is_taker),
                transact_time: Some(source_timestamp(wire.timestamp)?),
                rebate: None,
                rebate_asset: None,
                realized_pnl: None,
                realized_pnl_asset: None,

                namespace: None,
                native_execution_type: None,
                forced_cause: None,
                position_side: None,
            };
            fill.validate_contract()?;
            Ok(Some(fill))
        });
        let refused_rows = refused_rows
            .into_iter()
            .map(|row| crate::venue::dispatch::naming_instrument(row, Some(instrument)))
            .collect::<Vec<_>>();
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

    pub fn decode_funding_income_page(
        request: &v1::GetFundingIncomeRequest,
        expected_page: u32,
        body: &[u8],
    ) -> Result<MexcFuturesFundingIncomePage, MexcFuturesResponseDecodeError> {
        request.validate_contract()?;
        if expected_page == 0 {
            return Err(MexcFuturesResponseDecodeError::InvalidPagination(
                "requested page is zero",
            ));
        }
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(MexcFuturesResponseDecodeError::Missing("instrument"))?;
        let start_ms = timestamp_milliseconds(
            request
                .start_time
                .as_ref()
                .ok_or(MexcFuturesResponseDecodeError::Missing("start_time"))?,
        )
        .map_err(|_| MexcFuturesResponseDecodeError::InvalidPagination("start time"))?;
        let end_ms = timestamp_milliseconds(request.end_time_inclusive.as_ref().ok_or(
            MexcFuturesResponseDecodeError::Missing("end_time_inclusive"),
        )?)
        .map_err(|_| MexcFuturesResponseDecodeError::InvalidPagination("end time"))?;
        let page: FuturesFundingPageWire = decode_one(body)?;
        validate_funding_page(&page, expected_page)?;
        let (mut records, refused_rows) = decode_rows(
            &page.result_list,
            |value| -> Result<_, MexcFuturesResponseDecodeError> {
                let row: FuturesFundingWire = serde_json::from_value(value.clone())?;
                ensure_symbol(instrument, &row.symbol)?;
                if !(start_ms..=end_ms).contains(&row.settle_time) {
                    return Ok(None);
                }
                let record = v1::FundingIncomeRecord {
                    instrument: Some(instrument.clone()),
                    income_type: "FUNDING_FEE".to_owned(),
                    income: Some(decimal("funding", &row.funding)?),
                    asset: "USDT".to_owned(),
                    transact_time: Some(source_timestamp(row.settle_time)?),
                    transaction_id: row.id.as_string(),

                    namespace: None,
                    position_side: None,
                    position_side_origin: None,
                    settlement_position_quantity: None,
                    settlement_side_rate: None,
                    native_trade_price: None,
                    native_side: None,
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
        Ok(MexcFuturesFundingIncomePage {
            batch,
            page_num: page.current_page,
            page_size: page.page_size,
            total_count: page.total_count,
            total_pages: page.total_pages,
        })
    }

    pub fn decode_transfer(
        request: &v1::TransferRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::TransferRecord, MexcFuturesResponseDecodeError> {
        request.validate_contract()?;
        let rows: Vec<TransferWire> = payload_rows(body)?;
        let exchange_transfer_id = rows
            .into_iter()
            .find_map(|row| row.transfer_id.map(|value| value.as_string()))
            .filter(|value| !value.trim().is_empty())
            .ok_or(MexcFuturesResponseDecodeError::Missing("tranId"))?;
        let record = v1::TransferRecord {
            account: request.account.clone(),
            source_wallet: request.source_wallet,
            destination_wallet: request.destination_wallet,
            asset: request.asset.clone(),
            amount: request.amount.clone(),
            exchange_transfer_id: Some(exchange_transfer_id),
            // The transfer answer carries only its tranId; it states no status.
            status: None,
            update_time: Some(producer_timestamp(observed_at_ms)?),
            mutation: None,

            namespace: None,
        };
        Ok(record)
    }

    /// One transfer of MEXC's universal-transfer history, as the venue states
    /// it: the wallets it moved between, its asset, amount, status and time.
    pub fn decode_transfer_history(
        request: &v1::GetTransferRequest,
        body: &[u8],
    ) -> Result<v1::TransferRecord, MexcFuturesResponseDecodeError> {
        request.validate_contract()?;
        let row: TransferHistoryWire = decode_one(body)?;
        let record = v1::TransferRecord {
            account: request.account.clone(),
            source_wallet: wallet_kind(&row.from_account_type)? as i32,
            destination_wallet: wallet_kind(&row.to_account_type)? as i32,
            asset: row.asset.clone(),
            amount: Some(decimal("amount", &row.amount)?),
            exchange_transfer_id: Some(row.transfer_id.as_string()),
            status: transfer_status(&row.status).map(|status| status as i32),
            update_time: Some(source_timestamp(row.timestamp)?),
            mutation: None,

            namespace: None,
        };
        record.validate_contract()?;
        Ok(record)
    }
}

/// One row of the universal-transfer history. `fromSymbol`/`toSymbol` are the
/// list endpoint's redundant copies of the wallet names and state nothing the
/// wallet fields do not.
#[derive(Debug, Deserialize)]
struct TransferHistoryWire {
    #[serde(rename = "tranId")]
    transfer_id: WireToken,
    asset: String,
    amount: WireToken,
    #[serde(rename = "fromAccountType")]
    from_account_type: String,
    #[serde(rename = "toAccountType")]
    to_account_type: String,
    #[serde(default)]
    status: String,
    timestamp: i64,
}

/// The wallets MEXC's universal transfer names. `OTC` is a third wallet the
/// contract does not serve, so a row that moved through it is refused.
fn wallet_kind(account_type: &str) -> Result<v1::WalletKind, MexcFuturesResponseDecodeError> {
    match account_type {
        "SPOT" => Ok(v1::WalletKind::Spot),
        "FUTURES" | "FUTURE" => Ok(v1::WalletKind::Futures),
        other => Err(MexcFuturesResponseDecodeError::Unsupported {
            field: "accountType",
            value: other.to_owned(),
        }),
    }
}

/// The transfer history's stated status; another value is no status.
fn transfer_status(value: &str) -> Option<v1::TransferStatus> {
    match value {
        "SUCCESS" | "COMPLETED" => Some(v1::TransferStatus::Completed),
        "PENDING" | "PROCESSING" => Some(v1::TransferStatus::Pending),
        "FAILED" | "FAIL" => Some(v1::TransferStatus::Failed),
        _ => None,
    }
}

#[derive(Debug, Deserialize)]
struct FuturesOrderWire {
    symbol: String,
    #[serde(rename = "orderId")]
    order_id: WireToken,
    #[serde(rename = "externalOid")]
    external_order_id: String,
    state: i64,
    side: i64,
    #[serde(rename = "orderType")]
    order_type: i64,
    price: WireToken,
    #[serde(rename = "vol")]
    volume: WireToken,
    #[serde(rename = "dealVol")]
    deal_volume: WireToken,
    #[serde(rename = "dealAmount", default)]
    deal_amount: Option<WireToken>,
    #[serde(rename = "errorCode", default)]
    error_code: Option<i64>,
    #[serde(rename = "updateTime", default)]
    update_time: Option<i64>,
    #[serde(rename = "createTime", default)]
    create_time: Option<i64>,
}

impl FuturesOrderWire {
    fn update_timestamp(&self) -> Result<i64, MexcFuturesResponseDecodeError> {
        self.update_time
            .or(self.create_time)
            .filter(|value| *value >= 0)
            .ok_or(MexcFuturesResponseDecodeError::Missing(
                "updateTime/createTime",
            ))
    }
}

#[derive(Debug, Deserialize)]
struct FuturesAssetWire {
    currency: String,
    #[serde(rename = "cashBalance")]
    cash_balance: WireToken,
    #[serde(rename = "availableBalance")]
    available_balance: WireToken,
    #[serde(default)]
    unrealized: Option<WireToken>,
    #[serde(default)]
    equity: Option<WireToken>,
}

#[derive(Debug, Deserialize)]
struct FuturesPositionWire {
    symbol: String,
    #[serde(rename = "holdVol")]
    hold_volume: WireToken,
    #[serde(rename = "positionType")]
    position_type: i64,
    #[serde(rename = "holdAvgPrice", default)]
    hold_average_price: Option<WireToken>,
    #[serde(rename = "openType")]
    open_type: i64,
    #[serde(default)]
    leverage: Option<u32>,
    #[serde(rename = "unrealizedPnl", alias = "unrealized", default)]
    unrealized_pnl: Option<WireToken>,
    #[serde(rename = "updateTime")]
    update_time: i64,
}

#[derive(Debug, Deserialize)]
struct FuturesContractWire {
    symbol: String,
    #[serde(rename = "contractSize")]
    contract_size: WireToken,
}

#[derive(Debug, Deserialize)]
struct FuturesTickerWire {
    symbol: String,
    #[serde(rename = "fairPrice", default)]
    mark_price: Option<WireToken>,
}

#[derive(Debug, Deserialize)]
struct FuturesFillWire {
    id: WireToken,
    #[serde(rename = "orderId")]
    order_id: WireToken,
    symbol: String,
    side: i64,
    price: WireToken,
    #[serde(rename = "vol")]
    volume: WireToken,
    #[serde(default)]
    amount: Option<WireToken>,
    #[serde(rename = "feeCurrency")]
    fee_currency: String,
    #[serde(rename = "makerFee", default)]
    maker_fee: Option<WireToken>,
    #[serde(rename = "takerFee", default)]
    taker_fee: Option<WireToken>,
    #[serde(default)]
    fee: Option<WireToken>,
    timestamp: i64,
    #[serde(rename = "isTaker", alias = "taker", default)]
    is_taker: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct FuturesFundingPageWire {
    #[serde(rename = "pageSize")]
    page_size: u32,
    #[serde(rename = "totalCount")]
    total_count: u64,
    #[serde(rename = "totalPage")]
    total_pages: u32,
    #[serde(rename = "currentPage")]
    current_page: u32,
    #[serde(rename = "resultList")]
    result_list: Vec<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct FuturesFundingWire {
    id: WireToken,
    symbol: String,
    funding: WireToken,
    #[serde(rename = "settleTime")]
    settle_time: i64,
}

#[derive(Debug, Deserialize)]
struct TransferWire {
    #[serde(rename = "tranId")]
    transfer_id: Option<WireToken>,
}

#[derive(Deserialize)]
struct EnvelopeProbe<'a> {
    #[serde(borrow, default)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct PageProbe<'a> {
    #[serde(borrow, rename = "resultList", default)]
    result_list: Option<&'a RawValue>,
    #[serde(borrow, default)]
    list: Option<&'a RawValue>,
    #[serde(borrow, default)]
    rows: Option<&'a RawValue>,
}

fn response_payload(body: &[u8]) -> Result<&str, MexcFuturesResponseDecodeError> {
    let text = std::str::from_utf8(body).map_err(|_| MexcFuturesResponseDecodeError::Utf8)?;
    if text.trim_start().starts_with('{') {
        let probe: EnvelopeProbe<'_> = authenticated_from_str(text)?;
        if let Some(data) = probe.data {
            return Ok(data.get());
        }
    }
    Ok(text)
}

fn decode_one<T: DeserializeOwned>(body: &[u8]) -> Result<T, MexcFuturesResponseDecodeError> {
    Ok(authenticated_from_str(response_payload(body)?)?)
}

fn payload_rows<T: DeserializeOwned>(
    body: &[u8],
) -> Result<Vec<T>, MexcFuturesResponseDecodeError> {
    let payload = response_payload(body)?;
    if payload.trim_start().starts_with('[') {
        return Ok(authenticated_from_str(payload)?);
    }
    let page: PageProbe<'_> = authenticated_from_str(payload)?;
    if let Some(rows) = page.result_list.or(page.list).or(page.rows) {
        return Ok(authenticated_from_str(rows.get())?);
    }
    Ok(vec![authenticated_from_str(payload)?])
}

fn validate_funding_page(
    page: &FuturesFundingPageWire,
    expected_page: u32,
) -> Result<(), MexcFuturesResponseDecodeError> {
    if page.current_page != expected_page {
        return Err(MexcFuturesResponseDecodeError::PageMismatch {
            expected: expected_page,
            actual: page.current_page,
        });
    }
    if page.page_size == 0 || page.page_size > 100 {
        return Err(MexcFuturesResponseDecodeError::InvalidPagination(
            "page size is outside 1..=100",
        ));
    }
    if page.result_list.len() > page.page_size as usize {
        return Err(MexcFuturesResponseDecodeError::InvalidPagination(
            "result count exceeds page size",
        ));
    }
    if page.total_count == 0 {
        if !page.result_list.is_empty() || page.total_pages > 1 {
            return Err(MexcFuturesResponseDecodeError::InvalidPagination(
                "empty count contradicts page contents",
            ));
        }
        return Ok(());
    }
    if page.total_pages == 0 || page.current_page > page.total_pages {
        return Err(MexcFuturesResponseDecodeError::InvalidPagination(
            "current page exceeds total pages",
        ));
    }
    let expected_total_pages = page.total_count.div_ceil(u64::from(page.page_size));
    if expected_total_pages != u64::from(page.total_pages) {
        return Err(MexcFuturesResponseDecodeError::InvalidPagination(
            "total count and total pages disagree",
        ));
    }
    Ok(())
}

fn submit_exchange_order_id(body: &[u8]) -> Result<String, MexcFuturesResponseDecodeError> {
    let payload = response_payload(body)?;
    if let Ok(id) = authenticated_from_str::<WireToken>(payload) {
        let value = id.as_string();
        if !value.trim().is_empty() {
            return Ok(value);
        }
    }
    #[derive(Deserialize)]
    struct SubmitWire {
        #[serde(rename = "orderId")]
        order_id: WireToken,
    }
    let value = authenticated_from_str::<SubmitWire>(payload)?
        .order_id
        .as_string();
    if value.trim().is_empty() {
        return Err(MexcFuturesResponseDecodeError::Missing("submit.orderId"));
    }
    Ok(value)
}

fn order_record(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    wire: FuturesOrderWire,
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, MexcFuturesResponseDecodeError> {
    ensure_symbol(instrument, &wire.symbol)?;
    let order_type = order_type(wire.order_type)?;
    let price = match order_type {
        v1::OrderType::Limit => Some(decimal("price", &wire.price)?),
        v1::OrderType::Market => None,
        v1::OrderType::OptimalLimitIoc | v1::OrderType::Unspecified => unreachable!(),
    };
    let contract = contract(&wire.symbol)?;
    let deal_volume = decimal("dealVol", &wire.deal_volume)?;
    let executed_quantity = contract.base_quantity(&deal_volume)?;
    // An unfilled order's quote total is exactly zero; the average price is
    // rounded, so a filled order's quote total is only the venue's own.
    let (cumulative_quote_quantity, cumulative_quote_quantity_origin) = match &wire.deal_amount {
        Some(amount) => (
            Some(decimal("dealAmount", amount)?),
            Some(v1::ValueOrigin::Venue as i32),
        ),
        None if is_zero_decimal(&deal_volume) => {
            (Some(zero()?), Some(v1::ValueOrigin::Derived as i32))
        }
        None => (None, None),
    };
    let state = order_state(&wire)?;
    let order_update_ms = wire.update_timestamp()?;
    let venue_status = wire.state.to_string();
    let mut record = v1::OrderRecord {
        order: Some(order_reference(
            scope,
            instrument,
            wire.external_order_id,
            wire.order_id.as_string(),
        )),
        side: Some(side(wire.side)? as i32),
        order_type: Some(order_type as i32),
        original_size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(
                contract.base_quantity(&decimal("vol", &wire.volume)?)?,
            )),
        }),
        price,
        // A market order states no constraint, and its own orderType is not a
        // constraint code: decode one only for a limit order.
        execution_constraint: match order_type {
            v1::OrderType::Limit => Some(execution_constraint(wire.order_type)? as i32),
            _ => None,
        },
        executed_quantity: Some(executed_quantity.clone()),
        cumulative_quote_quantity,
        cumulative_quote_quantity_origin,
        position_side: Some(position_side(wire.side)? as i32),
        position_side_origin: Some(v1::ValueOrigin::Venue as i32),
        reduce_only: Some(matches!(wire.side, 2 | 4)),
        source_time: Some(source_timestamp(order_update_ms)?),
        ..Default::default()
    };
    OrderProvenance::new(state, &venue_status, producer_timestamp(observed_at_ms)?)
        .with_venue_cumulative_filled_quantity(executed_quantity)
        .with_terminal_at(timestamp(order_update_ms, v1::TimestampKind::SourceEvent)?)
        .apply(&mut record)?;
    Ok(record)
}

fn position_records(
    requested_instrument: Option<&v1::InstrumentIdentity>,
    positions_body: &[u8],
    contract_details_body: &[u8],
    tickers_body: &[u8],
) -> Result<(Vec<v1::PositionRecord>, Vec<v1::RowRefusal>), MexcFuturesResponseDecodeError> {
    // MEXC lists every contract here, USDC-margined ones included, so only the
    // rows of a position's own contract are decoded.
    let contracts = payload_rows::<FuturesContractWire>(contract_details_body)?
        .into_iter()
        .map(|row| (row.symbol, row.contract_size))
        .collect::<BTreeMap<_, _>>();
    let tickers = payload_rows::<FuturesTickerWire>(tickers_body)?
        .into_iter()
        .filter_map(|row| Some((row.symbol, row.mark_price?)))
        .collect::<BTreeMap<_, _>>();
    let rows = payload_rows::<serde_json::Value>(positions_body)?;
    let (mut positions, refused_rows) = decode_rows_naming(&rows, |row| {
        let mut refused = None;
        let decoded = (|| {
            let wire: FuturesPositionWire = serde_json::from_value(row.clone())?;
            let symbol = canonical_symbol(&wire.symbol)?;
            if let Some(instrument) = requested_instrument {
                if instrument.venue_symbol != symbol {
                    return Ok(None);
                }
            }
            let hold_volume = decimal("holdVol", &wire.hold_volume)?;
            match compare_venue_decimals(&hold_volume, &zero()?)? {
                Ordering::Equal => return Ok(None),
                Ordering::Less => {
                    return Err(MexcFuturesResponseDecodeError::Unsupported {
                        field: "holdVol",
                        value: "negative".to_owned(),
                    });
                }
                Ordering::Greater => {}
            }
            let instrument = requested_instrument
                .cloned()
                .unwrap_or_else(|| futures_instrument(&symbol));
            refused = Some(instrument.clone());
            let contract_size = decimal(
                "contractSize",
                contracts.get(&wire.symbol).ok_or_else(|| {
                    MexcFuturesResponseDecodeError::MissingContractDetail(symbol.clone())
                })?,
            )?;
            if compare_venue_decimals(&contract_size, &zero()?)? != Ordering::Greater {
                return Err(MexcFuturesResponseDecodeError::InvalidContractSize(symbol));
            }
            let mark_price = tickers
                .get(&wire.symbol)
                .map(|value| decimal("fairPrice", value))
                .transpose()?;
            if let Some(mark_price) = &mark_price {
                if compare_venue_decimals(mark_price, &zero()?)? != Ordering::Greater {
                    return Err(MexcFuturesResponseDecodeError::InvalidMarkPrice(symbol));
                }
            }
            let entry_price = wire
                .hold_average_price
                .as_ref()
                .map(|value| decimal("holdAvgPrice", value))
                .transpose()?;
            if let Some(entry_price) = &entry_price {
                if compare_venue_decimals(entry_price, &zero()?)? != Ordering::Greater {
                    return Err(MexcFuturesResponseDecodeError::Unsupported {
                        field: "holdAvgPrice",
                        value: "nonpositive".to_owned(),
                    });
                }
            }
            // MEXC counts positions in contracts; EXI reports base units.
            let size = multiply_venue_decimals(&hold_volume, &contract_size)?;
            let quantity = match wire.position_type {
                1 => size.clone(),
                2 => negate_venue_decimal(&size)?,
                value => {
                    return Err(MexcFuturesResponseDecodeError::Unsupported {
                        field: "positionType",
                        value: value.to_string(),
                    });
                }
            };
            let notional = mark_price
                .as_ref()
                .map(|mark_price| multiply_venue_decimals(&size, mark_price))
                .transpose()?;
            let unrealized_pnl = wire
                .unrealized_pnl
                .as_ref()
                .map(|value| decimal("unrealizedPnl", value))
                .transpose()?;
            let position = v1::PositionRecord {
                notional_origin: notional.as_ref().map(|_| v1::ValueOrigin::Derived as i32),
                instrument: Some(instrument),
                position_side: match wire.position_type {
                    1 => v1::PositionSide::Long as i32,
                    2 => v1::PositionSide::Short as i32,
                    _ => unreachable!(),
                },
                quantity: Some(quantity),
                entry_price,
                mark_price,
                notional,
                unrealized_pnl,
                leverage: wire.leverage.filter(|value| *value > 0),
                liquidation_price: None,
                leverage_value: wire
                    .leverage
                    .filter(|value| *value > 0)
                    .map(|value| crate::venue::parse_venue_decimal(value.to_string().as_bytes()))
                    .transpose()?,
                margin_mode: Some(margin_mode(wire.open_type)? as i32),
                update_time: Some(source_timestamp(wire.update_time)?),

                freshness: None,
            };
            position.validate_contract()?;
            Ok(Some(position))
        })();
        (refused, decoded)
    });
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
    Ok((positions, refused_rows))
}

/// The asset rows naming a requested asset, each decoded on its own. An empty
/// `assets` keeps every row.
fn futures_balances(
    assets_body: &[u8],
    assets: &[String],
) -> Result<(Vec<v1::BalanceRecord>, Vec<v1::RowRefusal>), MexcFuturesResponseDecodeError> {
    let (mut balances, refused_rows) =
        decode_payload_rows(assets_body, |row: FuturesAssetWire| {
            if !assets.is_empty() && !assets.contains(&row.currency) {
                return Ok(None);
            }
            if row.currency.trim().is_empty() {
                return Err(MexcFuturesResponseDecodeError::Missing("currency"));
            }
            let balance = v1::BalanceRecord {
                asset: row.currency.clone(),
                balance: Some(v1::balance_record::Balance::Futures(v1::FuturesBalance {
                    wallet_balance: Some(decimal("cashBalance", &row.cash_balance)?),
                    available_balance: Some(decimal("availableBalance", &row.available_balance)?),
                    margin_balance: row
                        .equity
                        .as_ref()
                        .map(|value| decimal("equity", value))
                        .transpose()?,
                    unrealized_profit: row
                        .unrealized
                        .as_ref()
                        .map(|value| decimal("unrealized", value))
                        .transpose()?,
                })),

                freshness: None,
            };
            balance.validate_contract()?;
            Ok(Some(balance))
        })?;
    balances.sort_by(|left, right| left.asset.cmp(&right.asset));
    Ok((balances, refused_rows))
}

/// Each payload row decoded on its own into `T` and then into a record; a row
/// EXI cannot express is refused and the rest are answered.
fn decode_payload_rows<T: DeserializeOwned, R>(
    body: &[u8],
    decode: impl FnMut(T) -> Result<Option<R>, MexcFuturesResponseDecodeError>,
) -> Result<(Vec<R>, Vec<v1::RowRefusal>), MexcFuturesResponseDecodeError> {
    let rows = payload_rows::<serde_json::Value>(body)?;
    Ok(decode_typed_rows(&rows, decode))
}

fn decode_typed_rows<T: DeserializeOwned, R>(
    rows: &[serde_json::Value],
    mut decode: impl FnMut(T) -> Result<Option<R>, MexcFuturesResponseDecodeError>,
) -> (Vec<R>, Vec<v1::RowRefusal>) {
    decode_rows(rows, |row| decode(serde_json::from_value(row.clone())?))
}

/// Classifies one MEXC futures order state.
///
/// States 1, 2 and an unfinished 3 all mean the order can still execute, so
/// they are live in EXI's three-state model. State 5 is the venue's failure
/// state: the order errors it names are the venue's own cancellation, and every
/// other failure is a rejection.
fn order_state(wire: &FuturesOrderWire) -> Result<VenueOrderState, MexcFuturesResponseDecodeError> {
    let volume = decimal("vol", &wire.volume)?;
    let deal_volume = decimal("dealVol", &wire.deal_volume)?;
    match wire.state {
        1 | 2 => Ok(VenueOrderState::Live),
        3 if compare_venue_decimals(&deal_volume, &volume)? != Ordering::Less => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled))
        }
        3 => Ok(VenueOrderState::Live),
        4 => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled)),
        5 if matches!(wire.error_code, Some(18..=21)) => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled))
        }
        5 => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected)),
        value => Err(MexcFuturesResponseDecodeError::Unsupported {
            field: "state",
            value: value.to_string(),
        }),
    }
}

fn side(value: i64) -> Result<v1::OrderSide, MexcFuturesResponseDecodeError> {
    match value {
        1 | 2 => Ok(v1::OrderSide::Buy),
        3 | 4 => Ok(v1::OrderSide::Sell),
        value => Err(MexcFuturesResponseDecodeError::Unsupported {
            field: "side",
            value: value.to_string(),
        }),
    }
}

fn position_side(value: i64) -> Result<v1::PositionSide, MexcFuturesResponseDecodeError> {
    match value {
        1 | 4 => Ok(v1::PositionSide::Long),
        2 | 3 => Ok(v1::PositionSide::Short),
        value => Err(MexcFuturesResponseDecodeError::Unsupported {
            field: "side",
            value: value.to_string(),
        }),
    }
}

fn order_type(value: i64) -> Result<v1::OrderType, MexcFuturesResponseDecodeError> {
    match value {
        1..=4 => Ok(v1::OrderType::Limit),
        5 | 6 => Ok(v1::OrderType::Market),
        value => Err(MexcFuturesResponseDecodeError::Unsupported {
            field: "orderType",
            value: value.to_string(),
        }),
    }
}

fn execution_constraint(
    value: i64,
) -> Result<v1::OrderExecutionConstraint, MexcFuturesResponseDecodeError> {
    match value {
        1 => Ok(v1::OrderExecutionConstraint::Gtc),
        2 => Ok(v1::OrderExecutionConstraint::PostOnly),
        3 => Ok(v1::OrderExecutionConstraint::Ioc),
        4 => Ok(v1::OrderExecutionConstraint::Fok),
        value => Err(MexcFuturesResponseDecodeError::Unsupported {
            field: "orderType",
            value: value.to_string(),
        }),
    }
}

fn margin_mode(value: i64) -> Result<v1::MarginMode, MexcFuturesResponseDecodeError> {
    match value {
        1 => Ok(v1::MarginMode::Isolated),
        2 => Ok(v1::MarginMode::Cross),
        value => Err(MexcFuturesResponseDecodeError::Unsupported {
            field: "openType",
            value: value.to_string(),
        }),
    }
}

/// The contract a native symbol names. MEXC counts futures orders and fills in
/// contracts; EXI reports base units.
fn contract(
    native_symbol: &str,
) -> Result<std::sync::Arc<FuturesContract>, MexcFuturesResponseDecodeError> {
    futures_contract_lookup(native_symbol)?.resolve(
        || MexcCatalogError::from(crate::venue::CatalogNotRead).into(),
        || MexcFuturesResponseDecodeError::UnknownContractSize(native_symbol.to_owned()),
    )
}

/// The maker/taker split and the single `fee` field are two encodings of one
/// commission. The split adds only when both legs are stated: a missing leg is
/// unstated, not zero. With no fee stated, only an unfilled quantity answers:
/// no fill, no commission. Anything else is unanswerable and refuses.
fn sum_fee(
    maker: Option<&WireToken>,
    taker: Option<&WireToken>,
    single: Option<&WireToken>,
    filled: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, MexcFuturesResponseDecodeError> {
    if let (Some(maker), Some(taker)) = (maker, taker) {
        return Ok(add_venue_decimals(
            &decimal("makerFee", maker)?,
            &decimal("takerFee", taker)?,
        )?);
    }
    if let Some(single) = single {
        return decimal("fee", single);
    }
    if is_zero_decimal(filled) {
        return zero();
    }
    Err(MexcFuturesResponseDecodeError::Missing(
        "makerFee+takerFee/fee",
    ))
}

fn decimal(
    field: &'static str,
    value: &WireToken,
) -> Result<v1::ExactDecimal, MexcFuturesResponseDecodeError> {
    parse_venue_decimal(value.json_token()).map_err(|error| {
        MexcFuturesResponseDecodeError::Unsupported {
            field,
            value: error.to_string(),
        }
    })
}

fn zero() -> Result<v1::ExactDecimal, MexcFuturesResponseDecodeError> {
    Ok(parse_venue_decimal(b"0")?)
}

fn canonical_symbol(value: &str) -> Result<String, MexcFuturesResponseDecodeError> {
    let Some(base) = value.strip_suffix("_USDT").filter(|base| !base.is_empty()) else {
        return Err(MexcFuturesResponseDecodeError::Unsupported {
            field: "symbol",
            value: value.to_owned(),
        });
    };
    Ok(format!("{base}USDT"))
}

fn ensure_symbol(
    instrument: &v1::InstrumentIdentity,
    wire_symbol: &str,
) -> Result<(), MexcFuturesResponseDecodeError> {
    if canonical_symbol(wire_symbol)? == instrument.venue_symbol {
        Ok(())
    } else {
        Err(MexcFuturesResponseDecodeError::SymbolMismatch)
    }
}

fn futures_instrument(symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format!("instrument://mexc/futures/{symbol}"),
        venue: v1::ExiVenue::Mexc as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: symbol.to_owned(),
    }
}

fn order_reference(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    client_order_id: String,
    exchange_order_id: String,
) -> v1::OrderReference {
    v1::OrderReference {
        account_scope: Some(scope.clone()),
        instrument: Some(instrument.clone()),
        client_order_id: Some(client_order_id),
        exchange_order_id: Some(exchange_order_id),
    }
}

fn source_timestamp(epoch_ms: i64) -> Result<v1::Timestamp, MexcFuturesResponseDecodeError> {
    timestamp(epoch_ms, v1::TimestampKind::SourceTransaction)
}

fn producer_timestamp(epoch_ms: i64) -> Result<v1::Timestamp, MexcFuturesResponseDecodeError> {
    timestamp(epoch_ms, v1::TimestampKind::Producer)
}

fn timestamp(
    epoch_ms: i64,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, MexcFuturesResponseDecodeError> {
    if epoch_ms < 0 {
        return Err(MexcFuturesResponseDecodeError::Unsupported {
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
