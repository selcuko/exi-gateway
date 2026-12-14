use super::catalog::{catalog_lookup_wire, KucoinCatalogError, KucoinInstrument};
use crate::venue::dispatch::{naming_instrument, row_refusal_for};
use crate::venue::language::placement_acknowledgement;
use crate::venue::{
    add_venue_decimals, authenticated_from_slice, compare_venue_decimals, is_zero_decimal,
    multiply_decimal_power_of_ten, negate_venue_decimal, parse_venue_decimal, CatalogNotRead,
    OrderProvenance, VenueDecimalError, VenueOrderState,
};
use exi_contract::v1;
use exi_contract::{format_instrument_id, ContractValidationError, ValidateContract};
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

type RawMap = BTreeMap<String, Box<RawValue>>;

#[derive(Debug, Error)]
pub enum KucoinResponseError {
    #[error("invalid KuCoin authenticated response JSON")]
    Json,
    #[error("KuCoin response omitted {0}")]
    Missing(&'static str),
    #[error("KuCoin response field {field} contains unsupported value {value}")]
    Unsupported { field: &'static str, value: String },
    #[error("KuCoin response identity does not match the request")]
    IdentityMismatch,
    #[error("{0}")]
    CatalogNotRead(#[from] CatalogNotRead),
    #[error("KuCoin response page contract is invalid")]
    InvalidPage,
    #[error("fill order is unattributed: {0}")]
    Unattributed(String),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Catalog(#[from] KucoinCatalogError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

#[derive(Debug, Clone)]
pub struct KucoinPage<T> {
    pub items: Vec<T>,
    /// Rows of this page EXI could not express.
    pub refused_rows: Vec<v1::RowRefusal>,
    /// The page the venue answers this page is, proved equal to the page EXI
    /// asked for.
    pub current_page: u32,
    pub total_pages: u32,
    /// Whether the venue's last page is still ahead of the page EXI read.
    ///
    /// The walk continues on the page EXI read, never on the page the answer
    /// claims: an answer naming another page is refused, and an answer that
    /// keeps naming more pages than it serves cannot keep the walk running.
    pub more: bool,
}

impl<T> KucoinPage<T> {
    /// Answers one page, refusing an answer that names a page other than the
    /// one EXI asked for.
    fn page(
        items: Vec<T>,
        refused_rows: Vec<v1::RowRefusal>,
        expected_page: u32,
        current_page: u32,
        total_pages: u32,
    ) -> Result<Self, KucoinResponseError> {
        if current_page != expected_page || total_pages == 0 {
            return Err(KucoinResponseError::InvalidPage);
        }
        Ok(Self {
            items,
            refused_rows,
            current_page,
            total_pages,
            more: current_page < total_pages,
        })
    }
}

#[derive(Debug, Clone)]
pub struct KucoinFillPage {
    pub batch: v1::FillBatch,
    pub next_spot_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct KucoinLoanHistoryItem {
    pub transaction_id: String,
    pub asset: String,
    pub actual_amount: v1::ExactDecimal,
    pub status: String,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct KucoinExecutionConstraintSnapshot {
    pub price_tick: v1::ExactDecimal,
    pub quantity_step: v1::ExactDecimal,
    pub minimum_quantity: v1::ExactDecimal,
    pub minimum_notional: Option<v1::ExactDecimal>,
    pub maximum_quantity: v1::ExactDecimal,
}

pub struct KucoinExecutionResponseDecoder;

impl KucoinExecutionResponseDecoder {
    /// What KuCoin states about the key: its permission names and IP
    /// allow-list. KuCoin states no expiry, and no single withdrawal flag.
    pub fn decode_key_statement(
        body: &[u8],
    ) -> Result<crate::venue::execution_seam::KeyStatement, KucoinResponseError> {
        let permissions = Self::decode_api_key_permissions(body)?;
        let root = document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        let ip_restricted = optional_string(data, "ipWhitelist")?.map(|list| !list.is_empty());
        Ok(crate::venue::execution_seam::KeyStatement {
            permissions: permissions.into_iter().collect(),
            expires_at_ms: None,
            ip_restricted,
            withdrawals_enabled: None,
            venue_account_id: Some(required_u64(data, "uid")?.to_string()),
        })
    }

    pub fn decode_api_key_permissions(
        body: &[u8],
    ) -> Result<BTreeSet<String>, KucoinResponseError> {
        let root = document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        required_string_allow_empty(data, "remark")?;
        required_string(data, "apiKey")?;
        required_u64(data, "apiVersion")?;
        required_u64(data, "createdAt")?;
        required_u64(data, "uid")?;
        required_bool(data, "isMaster")?;
        let permission = required_string(data, "permission")?;
        let mut permissions = BTreeSet::new();
        for value in permission.split(',') {
            if value.is_empty() || !permissions.insert(value.to_owned()) {
                return Err(KucoinResponseError::Unsupported {
                    field: "permission",
                    value: permission,
                });
            }
        }
        if !permissions.contains("General") {
            return Err(KucoinResponseError::Missing("permission.General"));
        }
        Ok(permissions)
    }

    pub fn decode_order_ack_identity(
        request: &v1::PlaceOrderRequest,
        body: &[u8],
    ) -> Result<String, KucoinResponseError> {
        let root = document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        if optional_string(data, "clientOid")?
            .as_deref()
            .is_some_and(|value| value != request.client_order_id)
        {
            return Err(KucoinResponseError::IdentityMismatch);
        }
        required_string(data, "orderId")
    }

    /// Decodes a KuCoin placement acknowledgement.
    ///
    /// KuCoin answers a placement with the order's venue id and states no order
    /// state and no execution facts, so the answer is an acknowledgement; the
    /// order's state follows on the private stream or an order read.
    pub fn decode_order_acknowledgement(
        request: &v1::PlaceOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderAcknowledgement, KucoinResponseError> {
        let exchange_order_id = Self::decode_order_ack_identity(request, body)?;
        Ok(placement_acknowledgement(
            request,
            request.client_order_id.clone(),
            exchange_order_id,
            None,
            None,
            observed_at_ms,
        )?)
    }

    pub fn decode_order_response(
        request: &v1::GetOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, KucoinResponseError> {
        let selector = request
            .order
            .as_ref()
            .ok_or(KucoinResponseError::Missing("order"))?;
        let instrument = selector
            .instrument
            .as_ref()
            .ok_or(KucoinResponseError::Missing("instrument"))?;
        let root = document(body)?;
        let raw_root = raw_document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        let raw_data = raw_object_field(&raw_root, "data")?;
        decode_order(
            data,
            &raw_data,
            instrument,
            selector.account_scope.as_ref(),
            observed_at_ms,
        )
    }

    pub fn decode_order_from_cancel_replace(
        request: &v1::CancelReplaceOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, KucoinResponseError> {
        let selector = request
            .canceled_order
            .as_ref()
            .ok_or(KucoinResponseError::Missing("canceled_order"))?;
        let read = v1::GetOrderRequest {
            context: Some(v1::ReadContext {
                namespace: None,
                whole_account: true,
                venue_fresh: None,
                context: request
                    .mutation
                    .as_ref()
                    .and_then(|mutation| mutation.context.clone()),
            }),
            order: Some(selector.clone()),
        };
        Self::decode_order_response(&read, body, observed_at_ms)
    }

    /// One open-order page, each row on its own. `page_number` is the page EXI
    /// asked the venue for; an answer naming another page is refused.
    pub fn decode_open_orders_page(
        request: &v1::GetOpenOrdersRequest,
        page_number: u32,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<KucoinPage<v1::OrderRecord>, KucoinResponseError> {
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(KucoinResponseError::Missing("instrument"))?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(KucoinResponseError::Missing("account_scope"))?;
        let root = document(body)?;
        let raw_root = raw_document(body)?;
        let data = field(&root, "data")?;
        let raw_data = raw_root
            .get("data")
            .ok_or(KucoinResponseError::Missing("data"))?;
        let (rows, raw_rows, current_page, total_pages) = if let Some(rows) = data.as_array() {
            let raw_rows: Vec<Box<RawValue>> =
                serde_json::from_str(raw_data.get()).map_err(|_| KucoinResponseError::Json)?;
            (rows, raw_rows, 1, 1)
        } else {
            let page = object(data, "data")?;
            let raw_page: RawMap =
                serde_json::from_str(raw_data.get()).map_err(|_| KucoinResponseError::Json)?;
            let rows = array(page, "items")?;
            let raw_rows = raw_array_field(&raw_page, "items")?;
            (
                rows,
                raw_rows,
                required_u32(page, "currentPage")?,
                required_u32(page, "totalPage")?,
            )
        };
        if rows.len() != raw_rows.len() || current_page == 0 {
            return Err(KucoinResponseError::InvalidPage);
        }
        let mut items = Vec::with_capacity(rows.len());
        let mut refused_rows = Vec::new();
        for (row, raw) in rows.iter().zip(raw_rows.iter()) {
            let decoded = object(row, "data.items[]").and_then(|fields| {
                decode_order(
                    fields,
                    &raw_object(raw)?,
                    instrument,
                    Some(scope),
                    observed_at_ms,
                )
            });
            match decoded {
                Ok(order) => items.push(order),
                Err(error) => refused_rows.push(naming_instrument(
                    row_refusal_for(row.to_string(), &error),
                    Some(instrument),
                )),
            }
        }
        KucoinPage::page(items, refused_rows, page_number, current_page, total_pages)
    }

    pub fn decode_balances(
        request: &v1::GetBalancesRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::BalanceBatch, KucoinResponseError> {
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(KucoinResponseError::Missing("account_scope"))?;
        let wallet = v1::WalletKind::try_from(scope.wallet).map_err(|_| {
            KucoinResponseError::Unsupported {
                field: "account_scope.wallet",
                value: scope.wallet.to_string(),
            }
        })?;
        let (balances, refused_rows) = match wallet {
            v1::WalletKind::Spot | v1::WalletKind::Funding => {
                decode_cash_balances(body, wallet, &request.assets)?
            }
            v1::WalletKind::CrossMargin => decode_cross_margin_balances(body, &request.assets)?,
            _ => {
                return Err(KucoinResponseError::Unsupported {
                    field: "account_scope.wallet",
                    value: scope.wallet.to_string(),
                })
            }
        };
        let batch = v1::BalanceBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(timestamp_ms(observed_at_ms, v1::TimestampKind::Producer)),
            balances,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
        body: &[u8],
        permissions: v1::AccountPermissions,
        observed_at_ms: i64,
    ) -> Result<v1::AccountSnapshot, KucoinResponseError> {
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(KucoinResponseError::Missing("account_scope"))?;
        let batch = Self::decode_balances(
            &v1::GetBalancesRequest {
                context: request.context.clone(),
                account_scope: Some(scope.clone()),
                assets: Vec::new(),
            },
            body,
            observed_at_ms,
        )?;
        let snapshot = v1::AccountSnapshot {
            account_scope: Some(scope.clone()),
            observed_at: Some(timestamp_ms(observed_at_ms, v1::TimestampKind::Producer)),
            permissions: Some(permissions),
            totals: None,
            balances: batch.balances,
            positions: Vec::new(),
            source_update_time: None,

            freshness: None,

            snapshot_time: None,
            refused_rows: batch.refused_rows,
        };
        Ok(snapshot)
    }

    /// One spot fill page, each row on its own. A row whose order's client
    /// identity is neither in `client_order_ids` nor read is refused with the
    /// reason `unattributed` holds for its order.
    pub fn decode_fills_page(
        request: &v1::GetFillsRequest,
        client_order_ids: &BTreeMap<String, String>,
        unattributed: &BTreeMap<String, String>,
        body: &[u8],
    ) -> Result<KucoinFillPage, KucoinResponseError> {
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(KucoinResponseError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(KucoinResponseError::Missing("instrument"))?;
        let root = document(body)?;
        let raw_root = raw_document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        let raw_data = raw_object_field(&raw_root, "data")?;
        let rows = array(data, "items")?;
        let raw_rows = raw_array_field(&raw_data, "items")?;
        if rows.len() != raw_rows.len() {
            return Err(KucoinResponseError::InvalidPage);
        }
        let mut fills = Vec::with_capacity(rows.len());
        let mut refused_rows = Vec::new();
        for (row, raw) in rows.iter().zip(raw_rows.iter()) {
            match decode_fill(instrument, client_order_ids, unattributed, row, raw) {
                Ok(fill) => fills.push(fill),
                Err(error) => refused_rows.push(naming_instrument(
                    row_refusal_for(row.to_string(), &error),
                    Some(instrument),
                )),
            }
        }
        let next_spot_id = data
            .get("lastId")
            .map(|_| stringish(data, "lastId"))
            .transpose()?;
        Ok(KucoinFillPage {
            batch: v1::FillBatch {
                native_entries: Vec::new(),
                native_entries_only: false,

                account_scope: Some(scope.clone()),
                fills,

                freshness: None,
                refused_rows,
            },
            next_spot_id,
        })
    }

    /// The order ids a fill page names, from the rows that carry one.
    pub fn fill_order_ids(body: &[u8]) -> Result<Vec<String>, KucoinResponseError> {
        let root = document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        let mut ids = array(data, "items")?
            .iter()
            .filter_map(|row| {
                row.as_object()
                    .and_then(|row| required_string(row, "orderId").ok())
            })
            .collect::<Vec<_>>();
        ids.sort();
        ids.dedup();
        Ok(ids)
    }

    pub fn decode_fee_rates(
        request: &v1::GetFeeRatesRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::FeeRateSnapshot, KucoinResponseError> {
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(KucoinResponseError::Missing("instrument"))?;
        let root = document(body)?;
        let raw_root = raw_document(body)?;
        let rows = array(&root, "data")?;
        let raw_rows = raw_array_field(&raw_root, "data")?;
        if rows.len() != 1 || raw_rows.len() != 1 {
            return Err(KucoinResponseError::IdentityMismatch);
        }
        let row = object(&rows[0], "data[0]")?;
        let raw = raw_object(&raw_rows[0])?;
        let metadata = catalog_lookup_wire(v1::MarketType::Spot, &required_string(row, "symbol")?)?
            .resolve(
                || CatalogNotRead.into(),
                || KucoinResponseError::IdentityMismatch,
            )?;
        if metadata.canonical_symbol != instrument.venue_symbol {
            return Err(KucoinResponseError::IdentityMismatch);
        }
        let snapshot = v1::FeeRateSnapshot {
            account_scope: request.account_scope.clone(),
            instrument: Some(instrument.clone()),
            maker_fee_bps: Some(multiply_decimal_power_of_ten(
                &decimal(&raw, "makerFeeRate")?,
                4,
            )?),
            taker_fee_bps: Some(multiply_decimal_power_of_ten(
                &decimal(&raw, "takerFeeRate")?,
                4,
            )?),
            observed_at: Some(timestamp_ms(observed_at_ms, v1::TimestampKind::Producer)),
            maker_rebate_bps: None,
            taker_rebate_bps: None,
        };
        snapshot.validate_contract()?;
        Ok(snapshot)
    }

    pub fn decode_spot_execution_constraints(
        canonical_symbol: &str,
        body: &[u8],
    ) -> Result<KucoinExecutionConstraintSnapshot, KucoinResponseError> {
        let root = document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        let metadata =
            catalog_lookup_wire(v1::MarketType::Spot, &required_string(data, "symbol")?)?.resolve(
                || CatalogNotRead.into(),
                || KucoinResponseError::IdentityMismatch,
            )?;
        if metadata.canonical_symbol != canonical_symbol {
            return Err(KucoinResponseError::IdentityMismatch);
        }
        let raw = raw_object_field(&raw_document(body)?, "data")?;
        Ok(KucoinExecutionConstraintSnapshot {
            price_tick: decimal(&raw, "priceIncrement")?,
            quantity_step: decimal(&raw, "baseIncrement")?,
            minimum_quantity: decimal(&raw, "baseMinSize")?,
            minimum_notional: optional_decimal(&raw, "minFunds")?,
            maximum_quantity: decimal(&raw, "baseMaxSize")?,
        })
    }

    pub fn decode_transfer_id(body: &[u8]) -> Result<String, KucoinResponseError> {
        let root = document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        required_string(data, "orderId")
    }

    /// One external-transfer history page, each row on its own.
    pub fn decode_external_transfer_page(
        account: &v1::AccountIdentity,
        kind: v1::ExternalTransferKind,
        page_number: u32,
        body: &[u8],
    ) -> Result<KucoinPage<v1::ExternalTransferRecord>, KucoinResponseError> {
        let root = document(body)?;
        let raw_root = raw_document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        let raw_data = raw_object_field(&raw_root, "data")?;
        let rows = array(data, "items")?;
        let raw_rows = raw_array_field(&raw_data, "items")?;
        if rows.len() != raw_rows.len() {
            return Err(KucoinResponseError::InvalidPage);
        }
        let mut items = Vec::with_capacity(rows.len());
        let mut refused_rows = Vec::new();
        for (row, raw) in rows.iter().zip(raw_rows.iter()) {
            match external_transfer_record(account, kind, row, raw) {
                Ok(record) => items.push(record),
                Err(error) => refused_rows.push(row_refusal_for(row.to_string(), &error)),
            }
        }
        KucoinPage::page(
            items,
            refused_rows,
            page_number,
            required_u32(data, "currentPage")?,
            required_u32(data, "totalPage")?,
        )
    }

    pub fn decode_loan_mutation_identity(
        body: &[u8],
    ) -> Result<(String, v1::ExactDecimal, Option<i64>), KucoinResponseError> {
        let root = document(body)?;
        let raw_root = raw_document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        let raw_data = raw_object_field(&raw_root, "data")?;
        Ok((
            required_string(data, "orderNo")?,
            decimal(&raw_data, "actualSize")?,
            optional_i64(data, "timestamp")?,
        ))
    }

    pub fn decode_loan_history_page(
        page_number: u32,
        body: &[u8],
        action: v1::LoanAction,
    ) -> Result<KucoinPage<KucoinLoanHistoryItem>, KucoinResponseError> {
        let root = document(body)?;
        let raw_root = raw_document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        let raw_data = raw_object_field(&raw_root, "data")?;
        let rows = array(data, "items")?;
        let raw_rows = raw_array_field(&raw_data, "items")?;
        if rows.len() != raw_rows.len() {
            return Err(KucoinResponseError::InvalidPage);
        }
        let items = rows
            .iter()
            .zip(raw_rows.iter())
            .map(|(row, raw)| {
                let row = object(row, "data.items[]")?;
                let raw = raw_object(raw)?;
                let amount_field = match action {
                    v1::LoanAction::Borrow => "actualSize",
                    v1::LoanAction::Repay => "size",
                    v1::LoanAction::Unspecified => {
                        return Err(KucoinResponseError::Unsupported {
                            field: "loan_action",
                            value: "unspecified".to_owned(),
                        })
                    }
                };
                Ok(KucoinLoanHistoryItem {
                    transaction_id: required_string(row, "orderNo")?,
                    asset: required_string(row, "currency")?,
                    actual_amount: decimal(&raw, amount_field)?,
                    status: required_string(row, "status")?,
                    created_at_ms: required_i64(row, "createdTime")?,
                })
            })
            .collect::<Result<Vec<_>, KucoinResponseError>>()?;
        KucoinPage::page(
            items,
            Vec::new(),
            page_number,
            required_u32(data, "currentPage")?,
            required_u32(data, "totalPage")?,
        )
    }

    pub fn loan_success(
        request: &v1::LoanMutationRequest,
        transaction_id: String,
        actual_amount: v1::ExactDecimal,
        source_time_ms: i64,
    ) -> Result<v1::LoanMutationSuccess, KucoinResponseError> {
        let success = v1::LoanMutationSuccess {
            action: request.action,
            asset: request.asset.clone(),
            amount: Some(actual_amount),
            exchange_transaction_id: Some(transaction_id),
            transact_time: Some(timestamp_ms(
                source_time_ms,
                v1::TimestampKind::SourceTransaction,
            )),
            mutation: None,

            namespace: None,
        };
        success.validate_contract()?;
        Ok(success)
    }

    pub fn decode_borrow_capacity(
        request: &v1::GetBorrowCapacityRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::BorrowCapacity, KucoinResponseError> {
        let root = document(body)?;
        let raw_root = raw_document(body)?;
        let data = object(field(&root, "data")?, "data")?;
        let raw_data = raw_object_field(&raw_root, "data")?;
        let rows = array(data, "accounts")?;
        let raw_rows = raw_array_field(&raw_data, "accounts")?;
        if rows.len() != raw_rows.len() {
            return Err(KucoinResponseError::InvalidPage);
        }
        let mut matching = rows.iter().zip(raw_rows.iter()).filter(|(row, _)| {
            row.get("currency").and_then(Value::as_str) == Some(request.asset.as_str())
        });
        let (row, raw) = matching
            .next()
            .ok_or(KucoinResponseError::IdentityMismatch)?;
        if matching.next().is_some() {
            return Err(KucoinResponseError::IdentityMismatch);
        }
        let row = object(row, "data.accounts[]")?;
        if !required_bool(row, "borrowEnabled")? {
            return Err(KucoinResponseError::Unsupported {
                field: "borrowEnabled",
                value: "false".to_owned(),
            });
        }
        let raw = raw_object(raw)?;
        let capacity = v1::BorrowCapacity {
            asset: request.asset.clone(),
            maximum_borrowable: Some(decimal(&raw, "maxBorrowSize")?),
            observed_at: Some(timestamp_ms(observed_at_ms, v1::TimestampKind::Producer)),
        };
        capacity.validate_contract()?;
        Ok(capacity)
    }
}

fn external_transfer_record(
    account: &v1::AccountIdentity,
    kind: v1::ExternalTransferKind,
    row: &Value,
    raw: &RawValue,
) -> Result<v1::ExternalTransferRecord, KucoinResponseError> {
    let row = object(row, "data.items[]")?;
    let raw = raw_object(raw)?;
    let asset = required_string(row, "currency")?;
    let status_text = required_string(row, "status")?;
    let fee = optional_decimal(&raw, "fee")?;
    let record = v1::ExternalTransferRecord {
        account: Some(account.clone()),
        kind: kind as i32,
        asset: asset.clone(),
        amount: Some(decimal(&raw, "amount")?),
        status: external_status(kind, &status_text).map(|status| status as i32),
        source_status: status_text,
        transaction_id: optional_string(row, "walletTxId")?,
        network: optional_string(row, "chain")?,
        address: optional_string(row, "address")?,
        update_time: Some(timestamp_ms(
            required_i64(row, "updatedAt")?,
            v1::TimestampKind::SourceTransaction,
        )),
        exchange_transfer_id: match kind {
            v1::ExternalTransferKind::Withdrawal => optional_string(row, "id")?,
            v1::ExternalTransferKind::Deposit => optional_string(row, "walletTxId")?,
            v1::ExternalTransferKind::Unspecified => None,
        },
        fee_asset: fee.as_ref().map(|_| asset),
        fee,

        namespace: None,
    };
    record.validate_contract()?;
    Ok(record)
}

fn decode_fill(
    instrument: &v1::InstrumentIdentity,
    client_order_ids: &BTreeMap<String, String>,
    unattributed: &BTreeMap<String, String>,
    row: &Value,
    raw: &RawValue,
) -> Result<v1::FillRecord, KucoinResponseError> {
    let row = object(row, "data.items[]")?;
    let raw = raw_object(raw)?;
    let symbol = required_string(row, "symbol")?;
    let metadata = catalog_lookup_wire(v1::MarketType::Spot, &symbol)?.resolve(
        || CatalogNotRead.into(),
        || KucoinResponseError::IdentityMismatch,
    )?;
    if metadata.canonical_symbol != instrument.venue_symbol {
        return Err(KucoinResponseError::IdentityMismatch);
    }
    let quantity = metadata.base_quantity(&decimal(&raw, "size")?)?;
    let exchange_order_id = required_string(row, "orderId")?;
    let client_order_id = client_order_ids
        .get(&exchange_order_id)
        .filter(|value| !value.is_empty())
        .cloned()
        .ok_or_else(|| {
            KucoinResponseError::Unattributed(
                unattributed
                    .get(&exchange_order_id)
                    .cloned()
                    .unwrap_or_else(|| {
                        "no client order ID is read for the fill's orderId".to_owned()
                    }),
            )
        })?;
    let fill = v1::FillRecord {
        is_maker_origin: Some(v1::ValueOrigin::Venue as i32),
        quote_quantity_origin: v1::ValueOrigin::Venue as i32,
        instrument: Some(instrument_identity(v1::MarketType::Spot, &metadata)),
        client_order_id,
        exchange_order_id,
        trade_id: stringish(row, "tradeId")?,
        side: order_side(&required_string(row, "side")?)? as i32,
        price: Some(decimal(&raw, "price")?),
        quantity: Some(quantity),
        quote_quantity: Some(decimal(&raw, "funds")?),
        commission: Some(decimal(&raw, "fee")?),
        commission_asset: required_string(row, "feeCurrency")?,
        is_maker: Some(liquidity(&required_string(row, "liquidity")?)?),
        transact_time: Some(timestamp_ms(
            required_i64(row, "createdAt")?,
            v1::TimestampKind::SourceTransaction,
        )),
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
    Ok(fill)
}

pub(super) fn decode_order(
    row: &Map<String, Value>,
    raw: &RawMap,
    requested_instrument: &v1::InstrumentIdentity,
    scope: Option<&v1::ExecutionAccountScope>,
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, KucoinResponseError> {
    let market = v1::MarketType::try_from(requested_instrument.market_type).map_err(|_| {
        KucoinResponseError::Unsupported {
            field: "instrument.market_type",
            value: requested_instrument.market_type.to_string(),
        }
    })?;
    let symbol = required_string(row, "symbol")?;
    let metadata = catalog_lookup_wire(market, &symbol)?.resolve(
        || CatalogNotRead.into(),
        || KucoinResponseError::IdentityMismatch,
    )?;
    if metadata.canonical_symbol != requested_instrument.venue_symbol {
        return Err(KucoinResponseError::IdentityMismatch);
    }
    let order_type = order_type(&required_string(row, "type")?)?;
    let wire_size = optional_decimal(raw, "size")?;
    // KuCoin sizes a market order by `size` or by `funds`, the amount of the
    // priced asset, which is the quote currency. A market row that states a
    // positive `funds` and no positive `size` states its quote quantity.
    let quote_sized =
        order_type == v1::OrderType::Market && wire_size.as_ref().is_none_or(is_zero_decimal);
    let wire_funds = if quote_sized {
        optional_decimal(raw, "funds")?.filter(|funds| !is_zero_decimal(funds))
    } else {
        None
    };
    let original_size = match wire_funds {
        Some(funds) => v1::order_size::Size::QuoteQuantity(funds),
        None => {
            let size = wire_size
                .as_ref()
                .ok_or(KucoinResponseError::Missing("size"))?;
            v1::order_size::Size::BaseQuantity(metadata.base_quantity(size)?)
        }
    };
    // The filled comparison reads a base size, which a quote-sized market row
    // does not state; it compares zero.
    let original_quantity = match &original_size {
        v1::order_size::Size::BaseQuantity(quantity) => quantity.clone(),
        v1::order_size::Size::QuoteQuantity(_) => parse_venue_decimal(b"0")?,
    };
    let executed_wire = decimal(
        raw,
        if market == v1::MarketType::Spot {
            "dealSize"
        } else {
            "filledSize"
        },
    )?;
    let executed_quantity = metadata.base_quantity(&executed_wire)?;
    let cumulative_quote_quantity = decimal(
        raw,
        if market == v1::MarketType::Spot {
            "dealFunds"
        } else {
            "filledValue"
        },
    )?;
    let (state, venue_status) = order_state(row, &original_quantity, &executed_quantity)?;
    // KuCoin states a market order with a zero price and its default `GTC`,
    // which it does not apply to market orders.
    let (constraint, price) = match order_type {
        v1::OrderType::Limit => (
            Some(execution_constraint(
                &required_string(row, "timeInForce")?,
                required_bool(row, "postOnly")?,
            )? as i32),
            Some(decimal(raw, "price")?),
        ),
        v1::OrderType::Market => (None, None),
        _ => unreachable!(),
    };
    let order_update_ms = required_i64(
        row,
        if market == v1::MarketType::Spot {
            "lastUpdatedAt"
        } else {
            "updatedAt"
        },
    )?;
    let venue_cumulative_filled_quantity = executed_quantity.clone();
    let mut record = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: scope.cloned(),
            instrument: Some(requested_instrument.clone()),
            client_order_id: Some(required_string(row, "clientOid")?),
            exchange_order_id: Some(required_string(row, "id")?),
        }),
        side: Some(order_side(&required_string(row, "side")?)? as i32),
        order_type: Some(order_type as i32),
        original_size: Some(v1::OrderSize {
            size: Some(original_size),
        }),
        price,
        execution_constraint: constraint,
        executed_quantity: Some(executed_quantity),
        cumulative_quote_quantity: Some(cumulative_quote_quantity),
        cumulative_quote_quantity_origin: Some(v1::ValueOrigin::Venue as i32),
        // A spot order's one-way side is the market's structure; KuCoin
        // states no side for a futures order.
        position_side: (market == v1::MarketType::Spot).then_some(v1::PositionSide::OneWay as i32),
        position_side_origin: (market == v1::MarketType::Spot)
            .then_some(v1::ValueOrigin::Derived as i32),
        reduce_only: Some(if market == v1::MarketType::Spot {
            false
        } else {
            required_bool(row, "reduceOnly")?
        }),
        source_time: Some(timestamp_ms(
            order_update_ms,
            v1::TimestampKind::SourceTransaction,
        )),
        ..Default::default()
    };
    OrderProvenance::new(
        state,
        venue_status.as_deref().unwrap_or(""),
        timestamp_ms(observed_at_ms, v1::TimestampKind::Producer),
    )
    .with_venue_cumulative_filled_quantity(venue_cumulative_filled_quantity)
    .with_terminal_at(timestamp_ms(
        order_update_ms,
        v1::TimestampKind::SourceEvent,
    ))
    .apply(&mut record)?;
    Ok(record)
}

/// Classifies one KuCoin order row.
///
/// KuCoin reports liveness with `active`/`isActive` and a cancellation with
/// `cancelExist` rather than with one status text, so the classification reads
/// those flags and keeps the row's own `status` text as provenance when it has
/// one. An active order can still execute, whether or not it has filled. KuCoin
/// states no filled state: an inactive order whose executed size equals its
/// size is filled, one with a cancellation record is canceled, and any other
/// inactive order is refused rather than guessed.
fn order_state(
    row: &Map<String, Value>,
    original: &v1::ExactDecimal,
    executed: &v1::ExactDecimal,
) -> Result<(VenueOrderState, Option<String>), KucoinResponseError> {
    let active = required_bool(
        row,
        if row.contains_key("active") {
            "active"
        } else {
            "isActive"
        },
    )?;
    let status = optional_string(row, "status")?;
    if active {
        return Ok((VenueOrderState::Live, status));
    }
    if compare_venue_decimals(executed, original)? == Ordering::Equal {
        return Ok((
            VenueOrderState::Terminal(v1::TerminalOrderReason::Filled),
            status,
        ));
    }
    if required_bool(row, "cancelExist")? {
        return Ok((
            VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled),
            status,
        ));
    }
    Err(KucoinResponseError::Unsupported {
        field: "active/cancelExist",
        value: "inactive, not fully executed and without a cancellation record".to_owned(),
    })
}

fn decode_cash_balances(
    body: &[u8],
    wallet: v1::WalletKind,
    assets: &[String],
) -> Result<(Vec<v1::BalanceRecord>, Vec<v1::RowRefusal>), KucoinResponseError> {
    let root = document(body)?;
    let raw_root = raw_document(body)?;
    let rows = array(&root, "data")?;
    let raw_rows = raw_array_field(&raw_root, "data")?;
    if rows.len() != raw_rows.len() {
        return Err(KucoinResponseError::InvalidPage);
    }
    Ok(decode_asset_rows(rows, &raw_rows, assets, |row, raw| {
        let row = object(row, "data[]")?;
        let raw = raw_object(raw)?;
        let asset = required_string(row, "currency")?;
        let record = match wallet {
            v1::WalletKind::Spot => v1::BalanceRecord {
                asset,
                balance: Some(v1::balance_record::Balance::Spot(v1::SpotBalance {
                    free: Some(decimal(&raw, "available")?),
                    locked: Some(decimal(&raw, "holds")?),

                    total_balance: None,
                })),

                freshness: None,
            },
            v1::WalletKind::Funding => v1::BalanceRecord {
                asset,
                balance: Some(v1::balance_record::Balance::Funding(v1::FundingBalance {
                    available_balance: Some(decimal(&raw, "available")?),
                    frozen_balance: Some(decimal(&raw, "holds")?),
                })),

                freshness: None,
            },
            _ => unreachable!(),
        };
        record.validate_contract()?;
        Ok(record)
    }))
}

/// Each balance row naming a requested asset, decoded on its own: a row EXI
/// cannot express is refused and the rest are answered.
fn decode_asset_rows(
    rows: &[Value],
    raw_rows: &[Box<RawValue>],
    assets: &[String],
    decode: impl Fn(&Value, &RawValue) -> Result<v1::BalanceRecord, KucoinResponseError>,
) -> (Vec<v1::BalanceRecord>, Vec<v1::RowRefusal>) {
    let mut records = Vec::with_capacity(rows.len());
    let mut refused_rows = Vec::new();
    for (row, raw) in rows.iter().zip(raw_rows.iter()) {
        let requested = assets.is_empty()
            || row
                .get("currency")
                .and_then(Value::as_str)
                .is_some_and(|asset| assets.iter().any(|value| value == asset));
        if !requested {
            continue;
        }
        match decode(row, raw) {
            Ok(record) => records.push(record),
            Err(error) => refused_rows.push(row_refusal_for(row.to_string(), &error)),
        }
    }
    (records, refused_rows)
}

fn decode_cross_margin_balances(
    body: &[u8],
    assets: &[String],
) -> Result<(Vec<v1::BalanceRecord>, Vec<v1::RowRefusal>), KucoinResponseError> {
    let root = document(body)?;
    let raw_root = raw_document(body)?;
    let data = object(field(&root, "data")?, "data")?;
    let raw_data = raw_object_field(&raw_root, "data")?;
    let rows = array(data, "accounts")?;
    let raw_rows = raw_array_field(&raw_data, "accounts")?;
    if rows.len() != raw_rows.len() {
        return Err(KucoinResponseError::InvalidPage);
    }
    Ok(decode_asset_rows(rows, &raw_rows, assets, |row, raw| {
        let row = object(row, "data.accounts[]")?;
        let raw = raw_object(raw)?;
        let total = decimal(&raw, "total")?;
        let liability = decimal(&raw, "liability")?;
        let record = v1::BalanceRecord {
            asset: required_string(row, "currency")?,
            balance: Some(v1::balance_record::Balance::CrossMargin(
                v1::CrossMarginBalance {
                    free: Some(decimal(&raw, "available")?),
                    locked: Some(decimal(&raw, "hold")?),
                    borrowed: Some(decimal(&raw, "liabilityPrincipal")?),
                    interest: Some(decimal(&raw, "liabilityInterest")?),
                    net_asset: Some(add_venue_decimals(
                        &total,
                        &negate_venue_decimal(&liability)?,
                    )?),
                },
            )),

            freshness: None,
        };
        record.validate_contract()?;
        Ok(record)
    }))
}

fn document(body: &[u8]) -> Result<Map<String, Value>, KucoinResponseError> {
    let value: Value = authenticated_from_slice(body).map_err(|_| KucoinResponseError::Json)?;
    let root = object(&value, "root")?;
    if required_string(root, "code")? != "200000" {
        return Err(KucoinResponseError::Unsupported {
            field: "code",
            value: required_string(root, "code")?,
        });
    }
    Ok(root.clone())
}

fn raw_document(body: &[u8]) -> Result<RawMap, KucoinResponseError> {
    serde_json::from_slice(body).map_err(|_| KucoinResponseError::Json)
}

fn field<'a>(
    map: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a Value, KucoinResponseError> {
    map.get(name).ok_or(KucoinResponseError::Missing(name))
}

fn object<'a>(
    value: &'a Value,
    field: &'static str,
) -> Result<&'a Map<String, Value>, KucoinResponseError> {
    value.as_object().ok_or(KucoinResponseError::Unsupported {
        field,
        value: "non-object".to_owned(),
    })
}

fn array<'a>(
    map: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a Vec<Value>, KucoinResponseError> {
    map.get(field)
        .ok_or(KucoinResponseError::Missing(field))?
        .as_array()
        .ok_or(KucoinResponseError::Unsupported {
            field,
            value: "non-array".to_owned(),
        })
}

fn raw_object(raw: &RawValue) -> Result<RawMap, KucoinResponseError> {
    serde_json::from_str(raw.get()).map_err(|_| KucoinResponseError::Json)
}

fn raw_object_field(map: &RawMap, field: &'static str) -> Result<RawMap, KucoinResponseError> {
    map.get(field)
        .ok_or(KucoinResponseError::Missing(field))
        .and_then(|raw| raw_object(raw))
}

fn raw_array_field(
    map: &RawMap,
    field: &'static str,
) -> Result<Vec<Box<RawValue>>, KucoinResponseError> {
    serde_json::from_str(
        map.get(field)
            .ok_or(KucoinResponseError::Missing(field))?
            .get(),
    )
    .map_err(|_| KucoinResponseError::Json)
}

fn required_string(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<String, KucoinResponseError> {
    map.get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .ok_or(KucoinResponseError::Missing(field))
}

fn required_string_allow_empty(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<String, KucoinResponseError> {
    map.get(field)
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or(KucoinResponseError::Missing(field))
}

fn optional_string(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<String>, KucoinResponseError> {
    match map.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.is_empty() => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(KucoinResponseError::Unsupported {
            field,
            value: "non-string".to_owned(),
        }),
    }
}

fn stringish(map: &Map<String, Value>, field: &'static str) -> Result<String, KucoinResponseError> {
    match map.get(field) {
        Some(Value::String(value)) if !value.is_empty() => Ok(value.clone()),
        Some(Value::Number(value)) => Ok(value.to_string()),
        _ => Err(KucoinResponseError::Missing(field)),
    }
}

fn required_bool(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<bool, KucoinResponseError> {
    map.get(field)
        .and_then(Value::as_bool)
        .ok_or(KucoinResponseError::Missing(field))
}

fn required_i64(map: &Map<String, Value>, field: &'static str) -> Result<i64, KucoinResponseError> {
    match map.get(field) {
        Some(Value::Number(value)) => value.as_i64().ok_or(KucoinResponseError::Missing(field)),
        Some(Value::String(value)) => value.parse().map_err(|_| KucoinResponseError::Unsupported {
            field,
            value: value.clone(),
        }),
        _ => Err(KucoinResponseError::Missing(field)),
    }
}

fn optional_i64(
    map: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<i64>, KucoinResponseError> {
    match map.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => required_i64(map, field).map(Some),
    }
}

fn required_u64(map: &Map<String, Value>, field: &'static str) -> Result<u64, KucoinResponseError> {
    match map.get(field) {
        Some(Value::Number(value)) => value.as_u64().ok_or(KucoinResponseError::Missing(field)),
        Some(Value::String(value)) => value.parse().map_err(|_| KucoinResponseError::Unsupported {
            field,
            value: value.clone(),
        }),
        _ => Err(KucoinResponseError::Missing(field)),
    }
}

fn required_u32(map: &Map<String, Value>, field: &'static str) -> Result<u32, KucoinResponseError> {
    u32::try_from(required_u64(map, field)?).map_err(|_| KucoinResponseError::InvalidPage)
}

fn decimal(map: &RawMap, field: &'static str) -> Result<v1::ExactDecimal, KucoinResponseError> {
    parse_venue_decimal(
        map.get(field)
            .ok_or(KucoinResponseError::Missing(field))?
            .get()
            .as_bytes(),
    )
    .map_err(Into::into)
}

fn optional_decimal(
    map: &RawMap,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, KucoinResponseError> {
    match map.get(field) {
        None => Ok(None),
        Some(value) if value.get() == "null" || value.get() == "\"\"" => Ok(None),
        Some(_) => decimal(map, field).map(Some),
    }
}

fn instrument_identity(
    market: v1::MarketType,
    metadata: &KucoinInstrument,
) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Kucoin,
            market,
            &metadata.canonical_symbol,
        ),
        venue: v1::ExiVenue::Kucoin as i32,
        market_type: market as i32,
        venue_symbol: metadata.canonical_symbol.clone(),
    }
}

fn order_side(value: &str) -> Result<v1::OrderSide, KucoinResponseError> {
    match value {
        "buy" => Ok(v1::OrderSide::Buy),
        "sell" => Ok(v1::OrderSide::Sell),
        _ => Err(KucoinResponseError::Unsupported {
            field: "side",
            value: value.to_owned(),
        }),
    }
}

fn order_type(value: &str) -> Result<v1::OrderType, KucoinResponseError> {
    match value {
        "limit" => Ok(v1::OrderType::Limit),
        "market" => Ok(v1::OrderType::Market),
        _ => Err(KucoinResponseError::Unsupported {
            field: "type",
            value: value.to_owned(),
        }),
    }
}

fn execution_constraint(
    time_in_force: &str,
    post_only: bool,
) -> Result<v1::OrderExecutionConstraint, KucoinResponseError> {
    if post_only {
        if time_in_force != "GTC" {
            return Err(KucoinResponseError::Unsupported {
                field: "timeInForce/postOnly",
                value: format!("{time_in_force}/true"),
            });
        }
        return Ok(v1::OrderExecutionConstraint::PostOnly);
    }
    match time_in_force {
        "GTC" => Ok(v1::OrderExecutionConstraint::Gtc),
        "IOC" => Ok(v1::OrderExecutionConstraint::Ioc),
        "FOK" => Ok(v1::OrderExecutionConstraint::Fok),
        _ => Err(KucoinResponseError::Unsupported {
            field: "timeInForce",
            value: time_in_force.to_owned(),
        }),
    }
}

fn liquidity(value: &str) -> Result<bool, KucoinResponseError> {
    match value {
        "maker" => Ok(true),
        "taker" => Ok(false),
        _ => Err(KucoinResponseError::Unsupported {
            field: "liquidity",
            value: value.to_owned(),
        }),
    }
}

/// The mapped venue status; a status with no mapping leaves it absent.
fn external_status(
    kind: v1::ExternalTransferKind,
    value: &str,
) -> Option<v1::ExternalTransferStatus> {
    match (kind, value) {
        (_, "SUCCESS") => Some(v1::ExternalTransferStatus::Completed),
        (v1::ExternalTransferKind::Deposit, "PROCESSING")
        | (v1::ExternalTransferKind::Withdrawal, "REVIEW" | "PROCESSING" | "WALLET_PROCESSING") => {
            Some(v1::ExternalTransferStatus::Pending)
        }
        (_, "FAILURE") => Some(v1::ExternalTransferStatus::Failed),
        (_, "CANCELED" | "CANCELLED") => Some(v1::ExternalTransferStatus::Canceled),
        _ => None,
    }
}

fn timestamp_ms(value: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}
