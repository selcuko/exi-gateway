use super::MexcSpotCancelReplacePlan;
use crate::venue::dispatch::decode_rows;
use crate::venue::language::placement_acknowledgement;
use crate::venue::WireToken;
use crate::venue::{
    authenticated_from_slice, is_zero_decimal, parse_venue_decimal, OrderProvenance,
    VenueDecimalError, VenueOrderState,
};
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum MexcSpotResponseDecodeError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error("invalid MEXC spot response JSON")]
    Json(#[from] serde_json::Error),
    #[error("MEXC spot response omitted {0}")]
    Missing(&'static str),
    #[error("MEXC spot response returned unsupported {field}: {value}")]
    Unsupported { field: &'static str, value: String },
    #[error("MEXC spot response symbol does not match the typed request")]
    SymbolMismatch,
    #[error("MEXC spot response changed the submitted client order ID")]
    ClientOrderIdMismatch,
    #[error("MEXC spot response changed the exchange order ID during reconciliation")]
    ExchangeOrderIdMismatch,
}

pub struct MexcSpotExecutionResponseDecoder;

impl MexcSpotExecutionResponseDecoder {
    /// What MEXC states about the key through the account read: its
    /// permission names. `canTrade`, `canDeposit` and `canWithdraw` describe
    /// the account, not the key (a key without withdrawal permission reads
    /// `canWithdraw: true`), and MEXC states no expiry or IP binding here.
    pub fn decode_key_statement(
        body: &[u8],
    ) -> Result<crate::venue::execution_seam::KeyStatement, MexcSpotResponseDecodeError> {
        let wire: AccountWire = authenticated_from_slice(body)?;
        Ok(crate::venue::execution_seam::KeyStatement {
            permissions: wire.permissions.unwrap_or_default(),
            expires_at_ms: None,
            ip_restricted: None,
            withdrawals_enabled: None,
            venue_account_id: None,
        })
    }

    /// The uid `/api/v3/uid` states for the key's account.
    pub fn decode_uid(body: &[u8]) -> Result<Option<String>, MexcSpotResponseDecodeError> {
        let value: serde_json::Value = authenticated_from_slice(body)?;
        match value.get("uid") {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::Number(uid)) => Ok(Some(uid.to_string())),
            Some(serde_json::Value::String(uid)) if !uid.trim().is_empty() => {
                Ok(Some(uid.trim().to_owned()))
            }
            Some(other) => Err(MexcSpotResponseDecodeError::Unsupported {
                field: "uid",
                value: other.to_string(),
            }),
        }
    }

    /// The venue answers a placement with the submitted order's identity and a
    /// reconciliation read of the order itself, so the decoded fact carries the
    /// venue's own status and cumulative quantities.
    pub fn decode_order_acknowledgement(
        request: &v1::PlaceOrderRequest,
        submit_body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderAcknowledgement, MexcSpotResponseDecodeError> {
        request.validate_contract()?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("instrument"))?;
        let submit: OrderWire = authenticated_from_slice(submit_body)?;
        ensure_symbol(instrument, submit.symbol.as_deref())?;
        let exchange_order_id = required_id(submit.order_id.as_ref(), "submit.orderId")?;
        if submit
            .client_order_id
            .as_ref()
            .and_then(Option::as_deref)
            .is_some_and(|client_order_id| client_order_id != request.client_order_id)
        {
            return Err(MexcSpotResponseDecodeError::ClientOrderIdMismatch);
        }
        let source_time = submit
            .transact_time
            .map(|value| timestamp(value, v1::TimestampKind::SourceTransaction))
            .transpose()?;
        Ok(placement_acknowledgement(
            request,
            request.client_order_id.clone(),
            exchange_order_id,
            None,
            source_time,
            observed_at_ms,
        )?)
    }

    /// The venue answers a cancel with the canceled order's own row, so the
    /// decoded fact carries the venue's status and cumulative quantities for it.
    /// The order a cancel answer names: its client and venue ids. MEXC's
    /// cancel answer states no time, so the cancelled order's record comes
    /// from a read of that order, which does.
    pub fn decode_canceled_identity(
        request: &v1::CancelOrderRequest,
        cancel_body: &[u8],
    ) -> Result<CanceledIdentity, MexcSpotResponseDecodeError> {
        request.validate_contract()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("order"))?;
        let instrument = selector
            .instrument
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("instrument"))?;
        let wire: OrderWire = authenticated_from_slice(cancel_body)?;
        ensure_symbol(instrument, wire.symbol.as_deref())?;
        let selected_client_id = match &selector.order_id {
            Some(v1::order_selector::OrderId::ClientOrderId(value)) => Some(value.as_str()),
            Some(v1::order_selector::OrderId::ExchangeOrderId(_)) | None => None,
        };
        // The answer's `clientOrderId` names the cancel request, not the order.
        let client_order_id = nonempty(wire.orig_client_order_id)
            .or_else(|| selected_client_id.map(ToOwned::to_owned));
        if selected_client_id.is_some_and(|selected| client_order_id.as_deref() != Some(selected)) {
            return Err(MexcSpotResponseDecodeError::ClientOrderIdMismatch);
        }
        Ok(CanceledIdentity {
            client_order_id,
            exchange_order_id: required_id(wire.order_id.as_ref(), "orderId")?,
        })
    }

    /// The cancelled order's record, from the read of the order the cancel
    /// answer named.
    pub fn decode_cancel_order(
        request: &v1::CancelOrderRequest,
        cancel_body: &[u8],
        read_body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::CancelOrderSuccess, MexcSpotResponseDecodeError> {
        let identity = Self::decode_canceled_identity(request, cancel_body)?;
        let selector = request
            .order
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("order"))?;
        let scope = selector
            .account_scope
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("account_scope"))?;
        let instrument = selector
            .instrument
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("instrument"))?;
        let order = canceled_order_record(scope, instrument, &identity, read_body, observed_at_ms)?;
        let success = v1::CancelOrderSuccess { order: Some(order) };
        success.validate_contract()?;
        Ok(success)
    }

    pub fn decode_cancel_replace_success(
        plan: &MexcSpotCancelReplacePlan,
        cancel_body: &[u8],
        read_body: &[u8],
        submit_body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::CancelReplaceOrderSuccess, MexcSpotResponseDecodeError> {
        let canceled = Self::decode_cancel_order(
            plan.cancel_request(),
            cancel_body,
            read_body,
            observed_at_ms,
        )?;
        let replacement = Self::decode_order_acknowledgement(
            plan.replacement_request(),
            submit_body,
            observed_at_ms,
        )?;
        let success = v1::CancelReplaceOrderSuccess {
            cancel_submission_acknowledgement: None,
            replacement_failure: None,
            canceled_order: canceled.order,
            cancel_status: v1::CancelReplaceLegStatus::Success as i32,
            replacement_order: None,
            replacement_status: v1::CancelReplaceLegStatus::Success as i32,
            replacement_acknowledgement: Some(replacement),
        };
        success.validate_contract()?;
        Ok(success)
    }

    pub fn decode_cancel_replace_terminal_failure(
        plan: &MexcSpotCancelReplacePlan,
        successful_cancel: Option<(&[u8], &[u8])>,
        observed_at_ms: i64,
    ) -> Result<v1::CancelReplaceOrderSuccess, MexcSpotResponseDecodeError> {
        let (canceled_order, cancel_status, replacement_status) =
            if let Some((cancel_body, read_body)) = successful_cancel {
                (
                    Self::decode_cancel_order(
                        plan.cancel_request(),
                        cancel_body,
                        read_body,
                        observed_at_ms,
                    )?
                    .order,
                    v1::CancelReplaceLegStatus::Success,
                    v1::CancelReplaceLegStatus::Failure,
                )
            } else {
                (
                    None,
                    v1::CancelReplaceLegStatus::Failure,
                    v1::CancelReplaceLegStatus::NotAttempted,
                )
            };
        let success = v1::CancelReplaceOrderSuccess {
            cancel_submission_acknowledgement: None,
            replacement_failure: None,
            canceled_order,
            cancel_status: cancel_status as i32,
            replacement_order: None,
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
    ) -> Result<v1::OrderRecord, MexcSpotResponseDecodeError> {
        scope.validate_contract()?;
        instrument.validate_contract()?;
        order_record(
            scope,
            instrument,
            authenticated_from_slice(body)?,
            observed_at_ms,
        )
    }

    pub fn decode_order_records(
        scope: &v1::ExecutionAccountScope,
        requested_instrument: Option<&v1::InstrumentIdentity>,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecordBatch, MexcSpotResponseDecodeError> {
        scope.validate_contract()?;
        if let Some(instrument) = requested_instrument {
            instrument.validate_contract()?;
        }
        let rows: Vec<serde_json::Value> = authenticated_from_slice(body)?;
        let (mut orders, refused_rows) = decode_typed_rows(&rows, |wire: OrderWire| {
            let instrument = match requested_instrument {
                Some(value) => value.clone(),
                None => mexc_spot_instrument(
                    wire.symbol
                        .as_deref()
                        .ok_or(MexcSpotResponseDecodeError::Missing("symbol"))?,
                ),
            };
            let order = order_record(scope, &instrument, wire, observed_at_ms)?;
            order.validate_contract()?;
            Ok(Some(order))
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

    /// Spot answers a cancel-all with each order it cancelled.
    /// Each order a cancel-all answer names, in the answer's order.
    pub fn decode_cancel_all_identities(
        request: &v1::CancelAllOrdersRequest,
        body: &[u8],
    ) -> Result<Vec<CanceledIdentity>, MexcSpotResponseDecodeError> {
        request.validate_contract()?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("instrument"))?;
        let rows: Vec<OrderWire> = authenticated_from_slice(body)?;
        rows.into_iter()
            .map(|wire| {
                ensure_symbol(instrument, wire.symbol.as_deref())?;
                Ok(CanceledIdentity {
                    // `clientOrderId` names the cancel request, not the order.
                    client_order_id: nonempty(wire.orig_client_order_id),
                    exchange_order_id: required_id(wire.order_id.as_ref(), "orderId")?,
                })
            })
            .collect()
    }

    /// Each cancelled order's record, from the read of every order the
    /// cancel-all answer named, in the same order.
    pub fn decode_cancel_all(
        request: &v1::CancelAllOrdersRequest,
        identities: &[CanceledIdentity],
        read_bodies: &[Vec<u8>],
        observed_at_ms: i64,
    ) -> Result<Vec<v1::CancelOrderResult>, MexcSpotResponseDecodeError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("instrument"))?;
        identities
            .iter()
            .zip(read_bodies)
            .map(|(identity, read_body)| {
                let order =
                    canceled_order_record(scope, instrument, identity, read_body, observed_at_ms)?;
                Ok(v1::CancelOrderResult {
                    outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
                        v1::CancelOrderSuccess { order: Some(order) },
                    ))),
                    record_problem: None,
                    identity_reads: Vec::new(),
                })
            })
            .collect()
    }

    pub fn decode_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::AccountSnapshot, MexcSpotResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("account_scope"))?;
        let wire: AccountWire = authenticated_from_slice(body)?;
        let (balances, refused_rows) = spot_balances(&wire.balances, &[]);
        let snapshot = v1::AccountSnapshot {
            account_scope: Some(scope.clone()),
            observed_at: Some(producer_timestamp(observed_at_ms)?),
            permissions: Some(v1::AccountPermissions {
                trading_enabled: wire.can_trade,
                borrowing_enabled: None,
                transfer_in_enabled: wire.can_deposit,
                transfer_out_enabled: wire.can_withdraw,
            }),
            totals: None,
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
    ) -> Result<v1::BalanceBatch, MexcSpotResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("account_scope"))?;
        let wire: AccountWire = authenticated_from_slice(body)?;
        let (balances, refused_rows) = spot_balances(&wire.balances, &request.assets);
        let batch = v1::BalanceBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(producer_timestamp(observed_at_ms)?),
            balances,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn parse_fill_rows(
        request: &v1::GetFillsRequest,
        body: &[u8],
    ) -> Result<Vec<serde_json::Value>, MexcSpotResponseDecodeError> {
        request.validate_venue_read()?;
        Ok(authenticated_from_slice(body)?)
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
    ) -> Result<v1::FillBatch, MexcSpotResponseDecodeError> {
        let rows = Self::parse_fill_rows(request, body)?;
        Self::decode_fill_rows(request, client_order_ids, &rows)
    }

    pub fn decode_fill_rows(
        request: &v1::GetFillsRequest,
        client_order_ids: &BTreeMap<String, String>,
        rows: &[serde_json::Value],
    ) -> Result<v1::FillBatch, MexcSpotResponseDecodeError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing("instrument"))?;
        let (mut fills, refused_rows) = decode_typed_rows(rows, |wire: FillWire| {
            ensure_symbol(instrument, Some(&wire.symbol))?;
            let exchange_order_id = wire.order_id.as_string();
            if request
                .exchange_order_id
                .as_deref()
                .is_some_and(|selected| selected != exchange_order_id.as_str())
            {
                return Ok(None);
            }
            let client_order_id = client_order_ids.get(&exchange_order_id).cloned().ok_or(
                MexcSpotResponseDecodeError::Missing("client order ID enrichment for fill orderId"),
            )?;
            if request
                .client_order_id
                .as_deref()
                .is_some_and(|selected| selected != client_order_id.as_str())
            {
                return Ok(None);
            }
            let fill = v1::FillRecord {
                is_maker_origin: wire.is_maker.map(|_| v1::ValueOrigin::Venue as i32),
                quote_quantity_origin: v1::ValueOrigin::Venue as i32,
                instrument: Some(instrument.clone()),
                client_order_id,
                exchange_order_id,
                trade_id: wire.id.as_string(),
                side: if wire.is_buyer {
                    v1::OrderSide::Buy as i32
                } else {
                    v1::OrderSide::Sell as i32
                },
                price: Some(decimal("price", &wire.price)?),
                quantity: Some(decimal("qty", &wire.qty)?),
                quote_quantity: Some(decimal("quoteQty", &wire.quote_qty)?),
                commission: Some(decimal("commission", &wire.commission)?),
                commission_asset: wire.commission_asset,
                is_maker: wire.is_maker,
                transact_time: Some(source_timestamp(wire.time)?),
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
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderWire {
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    order_id: Option<WireToken>,
    // A row that leaves the field out differs from one that states `null`.
    #[serde(default, deserialize_with = "stated")]
    client_order_id: Option<Option<String>>,
    #[serde(default)]
    orig_client_order_id: Option<String>,
    #[serde(default)]
    status: Option<WireScalar>,
    #[serde(default)]
    side: Option<WireScalar>,
    #[serde(rename = "type", alias = "orderType", default)]
    order_type: Option<WireScalar>,
    #[serde(default)]
    price: Option<WireToken>,
    #[serde(alias = "Qty", alias = "quantity", default)]
    orig_qty: Option<WireToken>,
    #[serde(alias = "cumulativeQuantity", default)]
    executed_qty: Option<WireToken>,
    #[serde(alias = "cumulativeAmount", default)]
    cummulative_quote_qty: Option<WireToken>,
    #[serde(default)]
    time_in_force: Option<String>,
    #[serde(default)]
    update_time: Option<i64>,
    #[serde(default)]
    transact_time: Option<i64>,
    #[serde(default)]
    time: Option<i64>,
    #[serde(default)]
    create_time: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum WireScalar {
    String(String),
    Number(i64),
}

impl WireScalar {
    fn text(&self) -> String {
        match self {
            Self::String(value) => value.to_ascii_uppercase(),
            Self::Number(value) => value.to_string(),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountWire {
    #[serde(default)]
    can_trade: Option<bool>,
    #[serde(default)]
    can_deposit: Option<bool>,
    #[serde(default)]
    can_withdraw: Option<bool>,
    #[serde(default)]
    permissions: Option<Vec<String>>,
    #[serde(default)]
    balances: Vec<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct SpotBalanceWire {
    asset: String,
    free: WireToken,
    locked: WireToken,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FillWire {
    symbol: String,
    id: WireToken,
    order_id: WireToken,
    price: WireToken,
    qty: WireToken,
    quote_qty: WireToken,
    commission: WireToken,
    commission_asset: String,
    time: i64,
    is_buyer: bool,
    #[serde(default)]
    is_maker: Option<bool>,
}

fn order_record(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    wire: OrderWire,
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, MexcSpotResponseDecodeError> {
    ensure_symbol(instrument, wire.symbol.as_deref())?;
    let order_type_wire = wire
        .order_type
        .as_ref()
        .ok_or(MexcSpotResponseDecodeError::Missing("type/orderType"))?;
    let order_type = order_type(order_type_wire)?;
    let constraint = execution_constraint(order_type_wire, wire.time_in_force.as_deref())?;
    let price = match order_type {
        v1::OrderType::Limit => Some(decimal(
            "price",
            wire.price
                .as_ref()
                .ok_or(MexcSpotResponseDecodeError::Missing("price"))?,
        )?),
        v1::OrderType::Market => None,
        v1::OrderType::OptimalLimitIoc | v1::OrderType::Unspecified => unreachable!(),
    };
    let venue_status = wire
        .status
        .as_ref()
        .ok_or(MexcSpotResponseDecodeError::Missing("status"))?;
    let state = order_state(venue_status)?;
    let venue_cumulative_filled_quantity = decimal(
        "executedQty",
        wire.executed_qty
            .as_ref()
            .ok_or(MexcSpotResponseDecodeError::Missing(
                "executedQty/cumulativeQuantity",
            ))?,
    )?;
    let order_update_ms = required_order_timestamp(&wire)?;
    let cumulative_quote_quantity = wire
        .cummulative_quote_qty
        .as_ref()
        .map(|value| decimal("cummulativeQuoteQty", value))
        .transpose()?;
    let mut record = v1::OrderRecord {
        order: Some(order_reference(
            scope,
            instrument,
            nonempty(
                wire.client_order_id
                    .ok_or(MexcSpotResponseDecodeError::Missing("clientOrderId"))?,
            ),
            required_id(wire.order_id.as_ref(), "orderId")?,
        )),
        side: Some(order_side(
            wire.side
                .as_ref()
                .ok_or(MexcSpotResponseDecodeError::Missing("side/tradeType"))?,
        )? as i32),
        order_type: Some(order_type as i32),
        original_size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(decimal(
                "origQty",
                wire.orig_qty
                    .as_ref()
                    .ok_or(MexcSpotResponseDecodeError::Missing("origQty/Qty/quantity"))?,
            )?)),
        }),
        price,
        execution_constraint: constraint.map(|constraint| constraint as i32),
        executed_quantity: Some(venue_cumulative_filled_quantity.clone()),
        cumulative_quote_quantity_origin: cumulative_quote_quantity
            .as_ref()
            .map(|_| v1::ValueOrigin::Venue as i32),
        cumulative_quote_quantity,
        position_side: Some(v1::PositionSide::OneWay as i32),
        position_side_origin: Some(v1::ValueOrigin::Derived as i32),
        reduce_only: Some(false),
        source_time: Some(source_timestamp(order_update_ms)?),
        ..Default::default()
    };
    OrderProvenance::new(
        state,
        &venue_status.text(),
        producer_timestamp(observed_at_ms)?,
    )
    .with_venue_cumulative_filled_quantity(venue_cumulative_filled_quantity)
    .with_terminal_at(timestamp(order_update_ms, v1::TimestampKind::SourceEvent)?)
    .apply(&mut record)?;
    Ok(record)
}

/// The balance rows naming a requested asset, each decoded on its own. An
/// empty `assets` keeps every row.
fn spot_balances(
    rows: &[serde_json::Value],
    assets: &[String],
) -> (Vec<v1::BalanceRecord>, Vec<v1::RowRefusal>) {
    let (mut balances, refused_rows) = decode_typed_rows(rows, |row: SpotBalanceWire| {
        if !assets.is_empty() && !assets.contains(&row.asset) {
            return Ok(None);
        }
        let free = decimal("free", &row.free)?;
        let locked = decimal("locked", &row.locked)?;
        if is_zero_decimal(&free) && is_zero_decimal(&locked) {
            return Ok(None);
        }
        let balance = v1::BalanceRecord {
            asset: row.asset,
            balance: Some(v1::balance_record::Balance::Spot(v1::SpotBalance {
                free: Some(free),
                locked: Some(locked),

                total_balance: None,
            })),

            freshness: None,
        };
        balance.validate_contract()?;
        Ok(Some(balance))
    });
    balances.sort_by(|left, right| left.asset.cmp(&right.asset));
    (balances, refused_rows)
}

/// Each row decoded on its own into `T` and then into a record; a row EXI
/// cannot express is refused and the rest are answered.
fn decode_typed_rows<T: serde::de::DeserializeOwned, R>(
    rows: &[serde_json::Value],
    mut decode: impl FnMut(T) -> Result<Option<R>, MexcSpotResponseDecodeError>,
) -> (Vec<R>, Vec<v1::RowRefusal>) {
    decode_rows(rows, |row| decode(serde_json::from_value(row.clone())?))
}

fn ensure_symbol(
    instrument: &v1::InstrumentIdentity,
    symbol: Option<&str>,
) -> Result<(), MexcSpotResponseDecodeError> {
    if symbol == Some(instrument.venue_symbol.as_str()) {
        Ok(())
    } else {
        Err(MexcSpotResponseDecodeError::SymbolMismatch)
    }
}

/// The client and venue ids of an order a cancel answer named.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanceledIdentity {
    pub client_order_id: Option<String>,
    pub exchange_order_id: String,
}

/// A cancelled order's record from a read of that order, which must name the
/// same order the cancel answer did. The record states the client order ID
/// the read states; when the cancel named one, the read must state the same.
fn canceled_order_record(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    identity: &CanceledIdentity,
    read_body: &[u8],
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, MexcSpotResponseDecodeError> {
    let wire: OrderWire = authenticated_from_slice(read_body)?;
    ensure_symbol(instrument, wire.symbol.as_deref())?;
    if required_id(wire.order_id.as_ref(), "orderId")? != identity.exchange_order_id {
        return Err(MexcSpotResponseDecodeError::ExchangeOrderIdMismatch);
    }
    let record = order_record(scope, instrument, wire, observed_at_ms)?;
    let read = record
        .order
        .as_ref()
        .and_then(|order| order.client_order_id.as_deref());
    if let Some(named) = identity.client_order_id.as_deref() {
        if read != Some(named) {
            return Err(MexcSpotResponseDecodeError::ClientOrderIdMismatch);
        }
    }
    Ok(record)
}

/// A client order ID an order row states. MEXC states `null` for none, as its
/// account-trade example does, and an empty value states none too; that order
/// is named by its `orderId` alone.
fn nonempty(value: Option<String>) -> Option<String> {
    value.filter(|id| !id.is_empty())
}

/// A field the row states, `null` included; `None` when the row leaves it out.
fn stated<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

fn required_id(
    id: Option<&WireToken>,
    field: &'static str,
) -> Result<String, MexcSpotResponseDecodeError> {
    let value = id
        .ok_or(MexcSpotResponseDecodeError::Missing(field))?
        .as_string();
    if value.trim().is_empty() {
        return Err(MexcSpotResponseDecodeError::Missing(field));
    }
    Ok(value)
}

fn order_reference(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    client_order_id: Option<String>,
    exchange_order_id: String,
) -> v1::OrderReference {
    v1::OrderReference {
        account_scope: Some(scope.clone()),
        instrument: Some(instrument.clone()),
        client_order_id,
        exchange_order_id: Some(exchange_order_id),
    }
}

fn order_side(value: &WireScalar) -> Result<v1::OrderSide, MexcSpotResponseDecodeError> {
    match value.text().as_str() {
        "BUY" | "1" => Ok(v1::OrderSide::Buy),
        "SELL" | "2" => Ok(v1::OrderSide::Sell),
        value => Err(MexcSpotResponseDecodeError::Unsupported {
            field: "side",
            value: value.to_owned(),
        }),
    }
}

fn order_type(value: &WireScalar) -> Result<v1::OrderType, MexcSpotResponseDecodeError> {
    match value.text().as_str() {
        "LIMIT"
        | "LIMIT_ORDER"
        | "LIMIT_MAKER"
        | "POST_ONLY"
        | "IOC"
        | "IMMEDIATE_OR_CANCEL"
        | "FOK"
        | "FILL_OR_KILL"
        | "1"
        | "2"
        | "3"
        | "4" => Ok(v1::OrderType::Limit),
        "MARKET" | "MARKET_ORDER" | "5" => Ok(v1::OrderType::Market),
        value => Err(MexcSpotResponseDecodeError::Unsupported {
            field: "type/orderType",
            value: value.to_owned(),
        }),
    }
}

/// MEXC states a spot order's time in force through its type: post-only, IOC
/// and FOK are types of their own, and the plain limit type rests until
/// canceled. A market order has no constraint.
fn execution_constraint(
    order_type: &WireScalar,
    time_in_force: Option<&str>,
) -> Result<Option<v1::OrderExecutionConstraint>, MexcSpotResponseDecodeError> {
    let constraint = match order_type.text().as_str() {
        "LIMIT_MAKER" | "POST_ONLY" | "2" => v1::OrderExecutionConstraint::PostOnly,
        "IOC" | "IMMEDIATE_OR_CANCEL" | "3" => v1::OrderExecutionConstraint::Ioc,
        "FOK" | "FILL_OR_KILL" | "4" => v1::OrderExecutionConstraint::Fok,
        "MARKET" | "MARKET_ORDER" | "5" => return Ok(None),
        _ => match time_in_force.map(str::to_ascii_uppercase).as_deref() {
            None | Some("" | "GTC") => v1::OrderExecutionConstraint::Gtc,
            Some("IOC") => v1::OrderExecutionConstraint::Ioc,
            Some("FOK") => v1::OrderExecutionConstraint::Fok,
            Some(value) => {
                return Err(MexcSpotResponseDecodeError::Unsupported {
                    field: "timeInForce",
                    value: value.to_owned(),
                });
            }
        },
    };
    Ok(Some(constraint))
}

/// Classifies one raw MEXC spot order status.
///
/// `NEW` and `PARTIALLY_FILLED` both mean the order can still execute, so they
/// are live in EXI's three-state model.
fn order_state(value: &WireScalar) -> Result<VenueOrderState, MexcSpotResponseDecodeError> {
    match value.text().as_str() {
        "NEW" | "1" | "PARTIALLY_FILLED" | "3" => Ok(VenueOrderState::Live),
        "FILLED" | "2" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        "CANCELED" | "CANCELLED" | "PARTIALLY_CANCELED" | "4" | "5" => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled))
        }
        "REJECTED" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected)),
        "EXPIRED" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Expired)),
        value => Err(MexcSpotResponseDecodeError::Unsupported {
            field: "status",
            value: value.to_owned(),
        }),
    }
}

fn decimal(
    field: &'static str,
    value: &WireToken,
) -> Result<v1::ExactDecimal, MexcSpotResponseDecodeError> {
    parse_venue_decimal(value.json_token()).map_err(|error| {
        MexcSpotResponseDecodeError::Unsupported {
            field,
            value: error.to_string(),
        }
    })
}

fn required_order_timestamp(wire: &OrderWire) -> Result<i64, MexcSpotResponseDecodeError> {
    wire.update_time
        .or(wire.transact_time)
        .or(wire.time)
        .or(wire.create_time)
        .filter(|value| *value >= 0)
        .ok_or(MexcSpotResponseDecodeError::Missing(
            "updateTime/transactTime/time/createTime",
        ))
}

fn source_timestamp(epoch_ms: i64) -> Result<v1::Timestamp, MexcSpotResponseDecodeError> {
    timestamp(epoch_ms, v1::TimestampKind::SourceTransaction)
}

fn producer_timestamp(epoch_ms: i64) -> Result<v1::Timestamp, MexcSpotResponseDecodeError> {
    timestamp(epoch_ms, v1::TimestampKind::Producer)
}

fn timestamp(
    epoch_ms: i64,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, MexcSpotResponseDecodeError> {
    if epoch_ms < 0 {
        return Err(MexcSpotResponseDecodeError::Unsupported {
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

fn mexc_spot_instrument(symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format!("instrument://mexc/spot/{symbol}"),
        venue: v1::ExiVenue::Mexc as i32,
        market_type: v1::MarketType::Spot as i32,
        venue_symbol: symbol.to_owned(),
    }
}
