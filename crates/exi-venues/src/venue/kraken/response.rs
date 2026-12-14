use super::catalog::{catalog_lookup_wire, KrakenCatalogError, KrakenInstrument};
use crate::venue::catalog::CatalogLookup;
use crate::venue::dispatch::{
    decode_rows, decode_rows_naming, naming_instrument, order_state_is_terminal, row_refusal,
    row_refusal_for, OrderIdCache,
};
use crate::venue::language::placement_acknowledgement;
use crate::venue::{
    add_venue_decimals, authenticated_from_slice, compare_venue_decimals, format_venue_decimal,
    multiply_decimal_power_of_ten, negate_venue_decimal, parse_venue_decimal, CatalogNotRead,
    OrderProvenance, VenueDecimalError, VenueOrderState,
};
use exi_contract::v1;
use exi_contract::{format_instrument_id, ContractValidationError, ValidateContract};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use super::asset::canonical_asset;

#[derive(Debug, Error)]
pub enum KrakenResponseError {
    #[error("invalid Kraken authenticated response JSON")]
    Json,
    #[error("Kraken authenticated response omitted {0}")]
    Missing(&'static str),
    #[error("Kraken authenticated response field {field} contains unsupported value {value}")]
    Unsupported { field: &'static str, value: String },
    #[error(
        "Kraken execution history element for order {order_id} could not be decoded: {reason}"
    )]
    UndecodableExecution { order_id: String, reason: String },
    #[error("Kraken authenticated response contradicts the requested order identity")]
    IdentityMismatch,
    #[error("Kraken authenticated response contains no matching order")]
    OrderNotFound,
    #[error("Kraken authenticated response contains multiple matching orders")]
    AmbiguousOrderIdentity,
    #[error("Kraken authenticated response contains an invalid timestamp")]
    InvalidTimestamp,
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Catalog(#[from] KrakenCatalogError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

pub struct KrakenExecutionResponseDecoder;

/// One spot trade row; a trade outside the request's order or instrument is
/// no record. A trade row names its order but not the order's client order id,
/// which Kraken's order read states: `order_ids` holds the ids it stated and
/// `unnamed_orders` the orders it stated without one, whose fills are foreign.
/// A trade whose order the read did not state is refused.
fn spot_fill_row(
    request: &v1::GetFillsRequest,
    order_ids: &BTreeMap<String, String>,
    unnamed_orders: &BTreeSet<String>,
    trade_id: &str,
    value: &Value,
) -> Result<Option<v1::FillRecord>, KrakenResponseError> {
    let row = object(value, "result.trades[]")?;
    let exchange_order_id = text(row, "ordertxid")?.to_owned();
    if request
        .exchange_order_id
        .as_ref()
        .is_some_and(|expected| expected != &exchange_order_id)
    {
        return Ok(None);
    }
    let (metadata, identity) = instrument(v1::MarketType::Spot, text(row, "pair")?)?;
    if request.instrument.as_ref() != Some(&identity) {
        return Ok(None);
    }
    let client_order_id = match order_ids.get(&exchange_order_id) {
        Some(client_order_id) => client_order_id.clone(),
        None if unnamed_orders.contains(&exchange_order_id) => String::new(),
        None => return Err(KrakenResponseError::Missing("the trade's order")),
    };
    if request
        .client_order_id
        .as_ref()
        .is_some_and(|expected| expected != &client_order_id)
    {
        return Ok(None);
    }
    let namespace = client_order_id.is_empty().then(|| "foreign".to_owned());
    let fee = decimal_field(row, "fee")?;
    let (commission, rebate) = signed_fee(&fee)?;
    let fee_asset = metadata.quote_asset.clone();
    let fill = v1::FillRecord {
        is_maker_origin: Some(v1::ValueOrigin::Venue as i32),
        quote_quantity_origin: v1::ValueOrigin::Venue as i32,
        instrument: Some(identity),
        client_order_id,
        exchange_order_id,
        trade_id: trade_id.to_owned(),
        side: order_side(text(row, "type")?)? as i32,
        price: Some(decimal_field(row, "price")?),
        quantity: Some(decimal_field(row, "vol")?),
        quote_quantity: Some(decimal_field(row, "cost")?),
        commission: Some(commission),
        commission_asset: fee_asset.clone(),
        is_maker: Some(required_bool(row, "maker")?),
        transact_time: Some(unix_seconds_value(
            field(row, "time")?,
            v1::TimestampKind::SourceTransaction,
        )?),
        rebate: rebate.clone(),
        rebate_asset: rebate.map(|_| fee_asset),
        realized_pnl: None,
        realized_pnl_asset: None,

        namespace,
        native_execution_type: None,
        forced_cause: None,
        position_side: None,
    };
    fill.validate_contract()?;
    Ok(Some(fill))
}

/// One spot balance row; a row for an asset outside `requested` is no record.
fn spot_balance_row(
    wire_asset: &str,
    value: &Value,
    requested: &std::collections::BTreeSet<&String>,
) -> Result<Option<v1::BalanceRecord>, KrakenResponseError> {
    let asset = canonical_asset(wire_asset).map_err(|error| KrakenResponseError::Unsupported {
        field: "asset",
        value: error.0,
    })?;
    if !requested.is_empty() && !requested.contains(&asset) {
        return Ok(None);
    }
    let row = object(value, "result.balance")?;
    let total = decimal_field(row, "balance")?;
    let locked = decimal_field(row, "hold_trade")?;
    let free = add_venue_decimals(&total, &negate_venue_decimal(&locked)?)?;
    let balance = v1::BalanceRecord {
        asset,
        balance: Some(v1::balance_record::Balance::Spot(v1::SpotBalance {
            free: Some(free),
            locked: Some(locked),

            total_balance: None,
        })),

        freshness: None,
    };
    balance.validate_contract()?;
    Ok(Some(balance))
}

type FuturesHistoryOrderEvent<'a> = Option<(&'a Map<String, Value>, VenueOrderState, String)>;
pub type FuturesFillQuoteRow = (String, String, v1::ExactDecimal);

/// One execution-history page: the rows EXI can express, the elements it
/// cannot, and the continuation token.
pub struct FuturesFillQuotePage {
    pub rows: Vec<FuturesFillQuoteRow>,
    pub refused: Vec<FuturesFillQuoteRefusal>,
    pub continuation: Option<String>,
}

/// One execution-history element that did not decode, with the order it names
/// when that order could be read.
pub struct FuturesFillQuoteRefusal {
    pub order_id: Option<String>,
    pub reason: String,
}

/// The quote total of every partially filled Futures order, and the orders
/// whose total an execution element that did not decode could change.
#[derive(Default)]
pub struct FuturesFillTotals {
    pub totals: BTreeMap<String, v1::ExactDecimal>,
    pub refused_orders: BTreeMap<String, String>,
}

pub struct FuturesOpenOrderFillScope {
    pub native_symbol: String,
    pub since_ms: i64,
    pub order_ids: std::collections::BTreeSet<String>,
}

pub enum FuturesOrderHistoryMatch {
    NotOnPage,
    Unfilled,
    Filled(FuturesOpenOrderFillScope),
}

struct FuturesExecutionView<'a> {
    execution: &'a Map<String, Value>,
    order: &'a Map<String, Value>,
    order_data: Option<&'a Map<String, Value>>,
}

impl KrakenExecutionResponseDecoder {
    /// What Kraken states about the spot key and the futures key: the spot
    /// permissions, IP allow-list and validity, and the futures access levels.
    pub fn decode_key_statement(
        spot_body: &[u8],
        futures_body: &[u8],
    ) -> Result<crate::venue::execution_seam::KeyStatement, KrakenResponseError> {
        let spot = root(spot_body)?;
        let spot_result = object(field(&spot, "result")?, "result")?;
        let mut permissions = array(spot_result, "permissions")?
            .iter()
            .map(|value| nonempty_string(value, "permissions[]").map(str::to_owned))
            .collect::<Result<Vec<_>, _>>()?;
        let withdrawals = permissions.iter().any(|name| name == "withdraw-funds");
        let ip_restricted = spot_result
            .get("ip_allowlist")
            .and_then(Value::as_array)
            .map(|list| !list.is_empty());
        let expires_at_ms = match spot_result.get("valid_until").and_then(Value::as_str) {
            None | Some("0" | "") => None,
            Some(seconds) => Some(
                seconds
                    .parse::<i64>()
                    .ok()
                    .and_then(|seconds| seconds.checked_mul(1_000))
                    .ok_or(KrakenResponseError::InvalidTimestamp)?,
            ),
        };
        let futures = root(futures_body)?;
        let futures_permissions = object(field(&futures, "permissions")?, "permissions")?;
        for (name, level) in futures_permissions {
            let level = level
                .as_str()
                .ok_or_else(|| KrakenResponseError::Unsupported {
                    field: "permissions",
                    value: level.to_string(),
                })?;
            permissions.push(format!("futures.{name}={level}"));
        }
        let venue_account_id = spot_result
            .get("iban")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|iban| !iban.is_empty())
            .map(str::to_owned);
        Ok(crate::venue::execution_seam::KeyStatement {
            permissions,
            expires_at_ms,
            ip_restricted,
            withdrawals_enabled: Some(withdrawals),
            venue_account_id,
        })
    }

    /// Decodes a Kraken placement acknowledgement.
    ///
    /// Kraken answers a spot placement with the order's txid and a futures
    /// placement with the venue's own `placed` status. Neither response reports
    /// the order's execution facts, so the acknowledgement records the accepted
    /// order as live with nothing executed yet; the venue's own fact follows on
    /// the next order read.
    pub fn decode_order_acknowledgement(
        request: &v1::PlaceOrderRequest,
        body: &[u8],
        now_ms: i64,
    ) -> Result<v1::OrderAcknowledgement, KrakenResponseError> {
        let root = root(body)?;
        let instrument = request
            .instrument
            .clone()
            .ok_or(KrakenResponseError::Missing("instrument"))?;
        let market = v1::MarketType::try_from(instrument.market_type)
            .map_err(|_| KrakenResponseError::IdentityMismatch)?;
        let (exchange_order_id, venue_status, source_time) = match market {
            v1::MarketType::Spot => {
                let result = object(field(&root, "result")?, "result")?;
                let identifiers = array(result, "txid")?;
                if identifiers.len() != 1 {
                    return Err(KrakenResponseError::IdentityMismatch);
                }
                (
                    nonempty_string(&identifiers[0], "result.txid[]")?.to_owned(),
                    "",
                    None,
                )
            }
            v1::MarketType::Futures => {
                let status = object(field(&root, "sendStatus")?, "sendStatus")?;
                let status_text = text(status, "status")?;
                if status_text != "placed" {
                    return Err(KrakenResponseError::Unsupported {
                        field: "sendStatus.status",
                        value: status_text.to_owned(),
                    });
                }
                (
                    text(status, "order_id")?.to_owned(),
                    status_text,
                    Some(rfc3339(
                        text(status, "receivedTime")?,
                        v1::TimestampKind::SourceTransaction,
                    )?),
                )
            }
            v1::MarketType::Unspecified => return Err(KrakenResponseError::IdentityMismatch),
        };
        // Kraken states the accepted order's id and, on futures, its send status
        // and receive time: an acknowledgement, not an order state.
        Ok(placement_acknowledgement(
            request,
            request.client_order_id.clone(),
            exchange_order_id,
            Some(venue_status),
            source_time,
            now_ms,
        )?)
    }

    /// Validates a Kraken cancel acknowledgement.
    ///
    /// Kraken answers a spot cancel with a count and a futures cancel with its
    /// own `cancelled` status, and reports neither the order's execution facts
    /// nor a time for the terminal state. The contract's order fact requires
    /// the executed quantities and a `terminal_at` of the venue's own time, so
    /// this response cannot become one without inventing them. The
    /// acknowledgement is therefore only validated, and EXI confirms the
    /// cancellation with a bounded order read, which reports the status, the
    /// quantities and the order's own update time.
    pub fn decode_cancel_order(
        request: &v1::CancelOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<(), KrakenResponseError> {
        let _ = observed_at_ms;
        let root = root(body)?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KrakenResponseError::Missing("order"))?;
        let instrument = selector
            .instrument
            .clone()
            .ok_or(KrakenResponseError::Missing("order.instrument"))?;
        let market = v1::MarketType::try_from(instrument.market_type)
            .map_err(|_| KrakenResponseError::IdentityMismatch)?;
        let response_exchange_id = match market {
            v1::MarketType::Spot => {
                let result = object(field(&root, "result")?, "result")?;
                ensure_cancel_complete(result)?;
                if required_u64(result, "count")? != 1 {
                    return Err(KrakenResponseError::IdentityMismatch);
                }
                None
            }
            v1::MarketType::Futures => {
                let status = object(field(&root, "cancelStatus")?, "cancelStatus")?;
                let status_text = text(status, "status")?;
                if status_text != "cancelled" {
                    return Err(KrakenResponseError::Unsupported {
                        field: "cancelStatus.status",
                        value: status_text.to_owned(),
                    });
                }
                Some(text(status, "order_id")?.to_owned())
            }
            v1::MarketType::Unspecified => return Err(KrakenResponseError::IdentityMismatch),
        };
        // The cancel names the order by its client or venue id; an order placed
        // without a client order id is named by its venue id alone.
        match selector
            .order_id
            .as_ref()
            .ok_or(KrakenResponseError::Missing("order_id"))?
        {
            v1::order_selector::OrderId::ExchangeOrderId(exchange)
                if response_exchange_id
                    .as_ref()
                    .is_some_and(|value| value != exchange) =>
            {
                Err(KrakenResponseError::IdentityMismatch)
            }
            _ => Ok(()),
        }
    }

    pub fn decode_cancel_all_count(body: &[u8]) -> Result<u32, KrakenResponseError> {
        let root = root(body)?;
        if let Some(result) = root.get("result").and_then(Value::as_object) {
            ensure_cancel_complete(result)?;
            return u32::try_from(required_u64(result, "count")?).map_err(|_| {
                KrakenResponseError::Unsupported {
                    field: "result.count",
                    value: result["count"].to_string(),
                }
            });
        }
        let status = object(field(&root, "cancelStatus")?, "cancelStatus")?;
        let orders = array(status, "cancelledOrders")?;
        u32::try_from(orders.len()).map_err(|_| KrakenResponseError::Unsupported {
            field: "cancelStatus.cancelledOrders",
            value: orders.len().to_string(),
        })
    }

    pub fn decode_open_orders(
        request: &v1::GetOpenOrdersRequest,
        body: &[u8],
        order_ids: &mut OrderIdCache,
        futures_fill_totals: Option<&FuturesFillTotals>,
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecordBatch, KrakenResponseError> {
        let root = root(body)?;
        let scope = request
            .account_scope
            .clone()
            .ok_or(KrakenResponseError::Missing("account_scope"))?;
        let market = market_for_scope(&scope)?;
        let mut orders = Vec::new();
        let mut refused_rows = Vec::new();
        match market {
            v1::MarketType::Spot => {
                let result = object(field(&root, "result")?, "result")?;
                for (exchange_id, value) in map(result, "open")? {
                    let mut instrument = None;
                    let decoded = object(value, "result.open[]").and_then(|row| {
                        let record = spot_order_record(
                            &scope,
                            exchange_id,
                            row,
                            &mut instrument,
                            observed_at_ms,
                        )?;
                        record.validate_contract()?;
                        Ok(record)
                    });
                    let record = match decoded {
                        Ok(record) => record,
                        Err(error) => {
                            let row = Value::Object(Map::from_iter([(
                                exchange_id.clone(),
                                value.clone(),
                            )]));
                            refused_rows.push(naming_instrument(
                                row_refusal_for(row.to_string(), &error),
                                instrument.as_ref(),
                            ));
                            continue;
                        }
                    };
                    if matches_instrument(&record, request.instrument.as_ref()) {
                        remember_order(order_ids, &record)?;
                        orders.push(record);
                    }
                }
            }
            v1::MarketType::Futures => {
                let fill_totals = futures_fill_totals
                    .ok_or(KrakenResponseError::Missing("futures_fill_totals"))?;
                for value in array(&root, "openOrders")? {
                    let mut instrument = None;
                    let decoded = object(value, "openOrders[]").and_then(|row| {
                        let record = futures_open_order_record(
                            &scope,
                            row,
                            fill_totals,
                            &mut instrument,
                            observed_at_ms,
                        )?;
                        record.validate_contract()?;
                        Ok(record)
                    });
                    let record = match decoded {
                        Ok(record) => record,
                        Err(error) => {
                            refused_rows.push(naming_instrument(
                                row_refusal_for(value.to_string(), &error),
                                instrument.as_ref(),
                            ));
                            continue;
                        }
                    };
                    if matches_instrument(&record, request.instrument.as_ref()) {
                        remember_order(order_ids, &record)?;
                        orders.push(record);
                    }
                }
            }
            v1::MarketType::Unspecified => return Err(KrakenResponseError::IdentityMismatch),
        }
        let batch = v1::OrderRecordBatch {
            orders,
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)),

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_order(
        request: &v1::GetOrderRequest,
        body: &[u8],
        order_ids: &mut OrderIdCache,
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, KrakenResponseError> {
        let root = root(body)?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KrakenResponseError::Missing("order"))?;
        let scope = selector
            .account_scope
            .clone()
            .ok_or(KrakenResponseError::Missing("order.account_scope"))?;
        let market = market_for_scope(&scope)?;
        if market != v1::MarketType::Spot {
            return Err(KrakenResponseError::IdentityMismatch);
        }
        let mut candidates = Vec::new();
        let result = object(field(&root, "result")?, "result")?;
        for (exchange_id, value) in spot_order_rows(result)? {
            let row = object(value, "result.order")?;
            candidates.push(spot_order_record(
                &scope,
                exchange_id,
                row,
                &mut None,
                observed_at_ms,
            )?);
        }
        let mut matching = candidates
            .into_iter()
            .filter(|record| selector_matches(record, selector));
        let record = matching.next().ok_or(KrakenResponseError::OrderNotFound)?;
        if matching.next().is_some() {
            return Err(KrakenResponseError::AmbiguousOrderIdentity);
        }
        remember_order(order_ids, &record)?;
        Ok(record)
    }

    pub fn decode_futures_order_history_page(
        request: &v1::GetOrderRequest,
        body: &[u8],
        order_ids: &mut OrderIdCache,
        fill_totals: &FuturesFillTotals,
        observed_at_ms: i64,
    ) -> Result<(Option<v1::OrderRecord>, Option<String>), KrakenResponseError> {
        let root = root(body)?;
        let elements = history_elements(&root)?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KrakenResponseError::Missing("order"))?;
        let scope = selector
            .account_scope
            .as_ref()
            .ok_or(KrakenResponseError::Missing("order.account_scope"))?;
        let mut matching = None;
        for value in elements {
            let element = object(value, "elements[]")?;
            text(element, "uid")?;
            required_i64(element, "timestamp")?;
            let event = object(field(element, "event")?, "elements[].event")?;
            let Some((row, status, venue_status)) = futures_history_order_event(event)? else {
                continue;
            };
            let Some(record) = futures_history_order_record(
                scope,
                selector,
                row,
                status,
                &venue_status,
                Some(fill_totals),
                observed_at_ms,
            )?
            else {
                continue;
            };
            matching = Some(record);
            break;
        }
        if let Some(record) = matching.as_ref() {
            remember_order(order_ids, record)?;
        }
        let continuation =
            optional_text(&root, "continuationToken")?.map(|token| format!("continuation:{token}"));
        Ok((matching, continuation))
    }

    pub fn futures_order_history_match(
        request: &v1::GetOrderRequest,
        body: &[u8],
    ) -> Result<(FuturesOrderHistoryMatch, Option<String>), KrakenResponseError> {
        let root = root(body)?;
        let selector = request
            .order
            .as_ref()
            .ok_or(KrakenResponseError::Missing("order"))?;
        let mut matched = FuturesOrderHistoryMatch::NotOnPage;
        for value in history_elements(&root)? {
            let element = object(value, "elements[]")?;
            text(element, "uid")?;
            required_i64(element, "timestamp")?;
            let event = object(field(element, "event")?, "elements[].event")?;
            let Some((row, _, _)) = futures_history_order_event(event)? else {
                continue;
            };
            let Some((_, exchange_order_id, _)) = futures_history_order_identity(selector, row)?
            else {
                continue;
            };
            matched = if is_zero(&decimal_field(row, "filled")?) {
                FuturesOrderHistoryMatch::Unfilled
            } else {
                FuturesOrderHistoryMatch::Filled(FuturesOpenOrderFillScope {
                    native_symbol: text(row, "tradeable")?.to_owned(),
                    since_ms: required_i64(row, "timestamp")?,
                    order_ids: std::collections::BTreeSet::from([exchange_order_id]),
                })
            };
            break;
        }
        let continuation =
            optional_text(&root, "continuationToken")?.map(|token| format!("continuation:{token}"));
        Ok((matched, continuation))
    }

    pub fn decode_spot_balances(
        request: &v1::GetBalancesRequest,
        body: &[u8],
        observed_at: v1::Timestamp,
    ) -> Result<v1::BalanceBatch, KrakenResponseError> {
        let root = root(body)?;
        let result = object(field(&root, "result")?, "result")?;
        let requested = request
            .assets
            .iter()
            .collect::<std::collections::BTreeSet<_>>();
        let mut balances = Vec::new();
        let mut refused_rows = Vec::new();
        // An asset code EXI cannot map is refused whatever the requested assets:
        // it may name one of them.
        for (wire_asset, value) in result {
            match spot_balance_row(wire_asset, value, &requested) {
                Ok(Some(balance)) => balances.push(balance),
                Ok(None) => {}
                Err(error) => {
                    let row = Value::Object(Map::from_iter([(wire_asset.clone(), value.clone())]));
                    refused_rows.push(row_refusal_for(row.to_string(), &error));
                }
            }
        }
        let batch = v1::BalanceBatch {
            account_scope: request.account_scope.clone(),
            observed_at: Some(observed_at),
            balances,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_futures_balances(
        request: &v1::GetBalancesRequest,
        body: &[u8],
        observed_at: v1::Timestamp,
    ) -> Result<v1::BalanceBatch, KrakenResponseError> {
        let root = root(body)?;
        if text(&root, "result")? != "success" {
            return Err(KrakenResponseError::IdentityMismatch);
        }
        rfc3339(text(&root, "serverTime")?, v1::TimestampKind::SourceEvent)?;
        let accounts = object(field(&root, "accounts")?, "accounts")?;
        let requested = request
            .assets
            .iter()
            .collect::<std::collections::BTreeSet<_>>();
        // Each account states its own values per asset. EXI never sums
        // accounts, so an asset that more than one account holds is refused.
        let mut stated = BTreeMap::<String, Vec<(String, Value, v1::FuturesBalance)>>::new();
        let mut flex_seen = false;
        // A balance whose asset code EXI cannot map is refused.
        let mut refused_rows = Vec::new();
        let mut refuse_asset = |wire_asset: &str, row: &Value| {
            refused_rows.push(row_refusal(
                Value::Object(Map::from_iter([(wire_asset.to_owned(), row.clone())])).to_string(),
                &format!("unsupported Kraken asset code {wire_asset}"),
            ));
        };
        for (account_name, account_value) in accounts {
            let account = object(account_value, "accounts[]")?;
            match text(account, "type")? {
                "cashAccount" => {
                    for (wire_asset, value) in map(account, "balances")? {
                        let lookup = catalog_lookup_wire(v1::MarketType::Futures, wire_asset)?;
                        if matches!(lookup, CatalogLookup::Present(_)) {
                            continue;
                        }
                        let Ok(asset) = canonical_asset(wire_asset) else {
                            // A code that is no asset may be a contract of a
                            // catalog not read yet; only a read one refuses it.
                            if matches!(lookup, CatalogLookup::NotLoaded) {
                                return Err(KrakenCatalogError::from(CatalogNotRead).into());
                            }
                            refuse_asset(wire_asset, value);
                            continue;
                        };
                        stated.entry(asset).or_default().push((
                            account_name.clone(),
                            value.clone(),
                            v1::FuturesBalance {
                                wallet_balance: Some(decimal_value(
                                    value,
                                    "accounts[].balances[]",
                                )?),
                                ..Default::default()
                            },
                        ));
                    }
                }
                "marginAccount" => {
                    let wire_asset = text(account, "currency")?;
                    let Ok(asset) = canonical_asset(wire_asset) else {
                        refuse_asset(wire_asset, account_value);
                        continue;
                    };
                    let balances = map(account, "balances")?;
                    let balance_value = balances
                        .get(wire_asset)
                        .or_else(|| balances.get(&wire_asset.to_ascii_lowercase()))
                        .or_else(|| balances.get(&wire_asset.to_ascii_uppercase()))
                        .ok_or(KrakenResponseError::Missing(
                            "accounts[].balances[currency]",
                        ))?;
                    let auxiliary = map(account, "auxiliary")?;
                    stated.entry(asset).or_default().push((
                        account_name.clone(),
                        account_value.clone(),
                        v1::FuturesBalance {
                            wallet_balance: Some(decimal_value(
                                balance_value,
                                "accounts[].balances[currency]",
                            )?),
                            available_balance: Some(decimal_field(auxiliary, "af")?),
                            margin_balance: Some(decimal_field(auxiliary, "pv")?),
                            unrealized_profit: None,
                        },
                    ));
                }
                "multiCollateralMarginAccount" => {
                    if flex_seen {
                        return Err(KrakenResponseError::IdentityMismatch);
                    }
                    flex_seen = true;
                    for field in [
                        "initialMargin",
                        "initialMarginWithOrders",
                        "maintenanceMargin",
                        "balanceValue",
                        "portfolioValue",
                        "collateralValue",
                        "pnl",
                        "unrealizedFunding",
                        "totalUnrealized",
                        "totalUnrealizedAsMargin",
                        "availableMargin",
                        "marginEquity",
                    ] {
                        decimal_field(account, field)?;
                    }
                    for (wire_asset, value) in map(account, "currencies")? {
                        let Ok(asset) = canonical_asset(wire_asset) else {
                            refuse_asset(wire_asset, value);
                            continue;
                        };
                        let row = object(value, "accounts[].currencies[]")?;
                        decimal_field(row, "value")?;
                        decimal_field(row, "collateral")?;
                        stated.entry(asset).or_default().push((
                            account_name.clone(),
                            value.clone(),
                            v1::FuturesBalance {
                                wallet_balance: Some(decimal_field(row, "quantity")?),
                                available_balance: Some(decimal_field(row, "available")?),
                                ..Default::default()
                            },
                        ));
                    }
                }
                value => {
                    return Err(KrakenResponseError::Unsupported {
                        field: "accounts[].type",
                        value: value.to_owned(),
                    });
                }
            }
        }
        let mut balances = Vec::new();
        for (asset, mut holders) in stated {
            if !requested.is_empty() && !requested.contains(&asset) {
                continue;
            }
            if holders.len() == 1 {
                let (_, _, balance) = holders.remove(0);
                balances.push(v1::BalanceRecord {
                    asset,
                    balance: Some(v1::balance_record::Balance::Futures(balance)),
                    freshness: None,
                });
                continue;
            }
            let names = holders
                .iter()
                .map(|(name, _, _)| name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            let rows = holders
                .into_iter()
                .map(|(name, value, _)| (name, value))
                .collect::<Map<String, Value>>();
            refused_rows.push(row_refusal(
                Value::Object(rows).to_string(),
                &format!(
                    "Kraken futures accounts {names} each hold {asset}; EXI does not sum accounts"
                ),
            ));
        }
        let batch = v1::BalanceBatch {
            account_scope: request.account_scope.clone(),
            observed_at: Some(observed_at),
            balances,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_positions(
        request: &v1::GetPositionsRequest,
        body: &[u8],
        tickers_body: &[u8],
        observed_at: v1::Timestamp,
    ) -> Result<v1::PositionBatch, KrakenResponseError> {
        let root = root(body)?;
        let ticker_root = self::root(tickers_body)?;
        if text(&root, "result")? != "success" || text(&ticker_root, "result")? != "success" {
            return Err(KrakenResponseError::IdentityMismatch);
        }
        rfc3339(
            text(&ticker_root, "serverTime")?,
            v1::TimestampKind::SourceEvent,
        )?;
        let mut tickers = BTreeMap::new();
        for value in array(&ticker_root, "tickers")? {
            let row = object(value, "tickers[]")?;
            if tickers
                .insert(
                    text(row, "symbol")?.to_owned(),
                    decimal_field(row, "markPrice")?,
                )
                .is_some()
            {
                return Err(KrakenResponseError::IdentityMismatch);
            }
        }
        let source_time = rfc3339(text(&root, "serverTime")?, v1::TimestampKind::SourceEvent)?;
        let rows = array(&root, "openPositions")?;
        let (positions, refused_rows) = decode_rows_naming(
            rows,
            |value| -> (
                Option<v1::InstrumentIdentity>,
                Result<_, KrakenResponseError>,
            ) {
                let mut refused = None;
                let decoded = (|| {
                    let row = object(value, "openPositions[]")?;
                    let wire_symbol = text(row, "symbol")?;
                    let (metadata, instrument) =
                        self::instrument(v1::MarketType::Futures, wire_symbol)?;
                    refused = Some(instrument.clone());
                    if request
                        .instrument
                        .as_ref()
                        .is_some_and(|expected| expected != &instrument)
                    {
                        return Ok(None);
                    }
                    let mut quantity = decimal_field(row, "size")?;
                    let side = match text(row, "side")? {
                        "long" => v1::PositionSide::Long,
                        "short" => {
                            quantity = negate_venue_decimal(&quantity)?;
                            v1::PositionSide::Short
                        }
                        value => {
                            return Err(KrakenResponseError::Unsupported {
                                field: "openPositions[].side",
                                value: value.to_owned(),
                            });
                        }
                    };
                    let mark = tickers.get(wire_symbol).cloned();
                    let absolute_quantity = if side == v1::PositionSide::Short {
                        negate_venue_decimal(&quantity)?
                    } else {
                        quantity.clone()
                    };
                    let notional = match &mark {
                        Some(mark) => metadata.futures_quote_value(&absolute_quantity, mark)?,
                        None => None,
                    };
                    // Kraken states a fixed leverage only for an isolated position
                    // and states no margin mode otherwise.
                    let leverage = optional_integral_u32(row, "maxFixedLeverage")?;
                    let position = v1::PositionRecord {
                        notional_origin: notional.as_ref().map(|_| v1::ValueOrigin::Derived as i32),
                        instrument: Some(instrument),
                        position_side: v1::PositionSide::OneWay as i32,
                        quantity: Some(quantity),
                        entry_price: optional_decimal_field(row, "price")?,
                        mark_price: mark,
                        notional,
                        unrealized_pnl: optional_decimal_field(row, "unrealizedPnl")?,
                        leverage,
                        liquidation_price: None,
                        leverage_value: leverage
                            .map(|value| parse_venue_decimal(value.to_string().as_bytes()))
                            .transpose()?,
                        margin_mode: leverage.map(|_| v1::MarginMode::Isolated as i32),
                        update_time: Some(source_time.clone()),

                        freshness: None,
                    };
                    position.validate_contract()?;
                    Ok(Some(position))
                })();
                (refused, decoded)
            },
        );
        let batch = v1::PositionBatch {
            account_scope: request.account_scope.clone(),
            observed_at: Some(observed_at),
            positions,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_spot_fills(
        request: &v1::GetFillsRequest,
        body: &[u8],
        order_ids: &BTreeMap<String, String>,
        unnamed_orders: &BTreeSet<String>,
    ) -> Result<(v1::FillBatch, Option<String>), KrakenResponseError> {
        let root = root(body)?;
        let result = object(field(&root, "result")?, "result")?;
        let trades = map(result, "trades")?;
        let mut fills = Vec::new();
        let mut refused_rows = Vec::new();
        for (trade_id, value) in trades {
            match spot_fill_row(request, order_ids, unnamed_orders, trade_id, value) {
                Ok(Some(fill)) => fills.push(fill),
                Ok(None) => {}
                Err(error) => {
                    let row = Value::Object(Map::from_iter([(trade_id.clone(), value.clone())]));
                    refused_rows.push(naming_instrument(
                        row_refusal_for(row.to_string(), &error),
                        request.instrument.as_ref(),
                    ));
                }
            }
        }
        let wire_limit = request
            .limit
            .clamp(1, super::execution::KRAKEN_SPOT_HISTORY_PAGE_LIMIT)
            as usize;
        if trades.len() > wire_limit {
            return Err(KrakenResponseError::IdentityMismatch);
        }
        let count = required_u64(result, "count")?;
        let next_offset =
            u64::try_from(trades.len()).map_err(|_| KrakenResponseError::IdentityMismatch)?;
        if next_offset > count {
            return Err(KrakenResponseError::IdentityMismatch);
        }
        let continuation = (next_offset < count).then(|| format!("ofs:{next_offset}"));
        let batch = v1::FillBatch {
            native_entries: Vec::new(),
            native_entries_only: false,

            account_scope: request.account_scope.clone(),
            fills,

            freshness: None,
            refused_rows,
        };
        Ok((batch, continuation))
    }

    pub fn spot_fill_order_ids(body: &[u8]) -> Result<Vec<String>, KrakenResponseError> {
        let root = root(body)?;
        let result = object(field(&root, "result")?, "result")?;
        let mut identifiers = std::collections::BTreeSet::new();
        for value in map(result, "trades")?.values() {
            let row = object(value, "result.trades[]")?;
            identifiers.insert(text(row, "ordertxid")?.to_owned());
        }
        Ok(identifiers.into_iter().collect())
    }

    /// Remember the client order id of each order Kraken's order read states,
    /// and add each order it states without one to `unnamed_orders`. Only the
    /// identity is read, so an order EXI cannot otherwise express still names
    /// the owner of its trades.
    pub fn remember_spot_query_orders(
        body: &[u8],
        order_ids: &mut OrderIdCache,
        unnamed_orders: &mut BTreeSet<String>,
    ) -> Result<(), KrakenResponseError> {
        let root = root(body)?;
        let result = object(field(&root, "result")?, "result")?;
        for (exchange_id, value) in spot_order_rows(result)? {
            let row = object(value, "result.order")?;
            match optional_text(row, "cl_ord_id")? {
                Some(client_order_id) => {
                    // The read is for fill attribution, so an unknown status
                    // keeps the identity instead of retiring it.
                    let terminal = optional_text(row, "status")?
                        .and_then(|status| order_state(status).ok())
                        .is_some_and(|state| matches!(state, VenueOrderState::Terminal(_)));
                    remember_client_order_id(order_ids, exchange_id, client_order_id, terminal)?;
                }
                None => {
                    unnamed_orders.insert(exchange_id.clone());
                }
            }
        }
        Ok(())
    }

    pub fn decode_futures_fills(
        request: &v1::GetFillsRequest,
        body: &[u8],
    ) -> Result<(v1::FillBatch, Option<String>), KrakenResponseError> {
        let root = root(body)?;
        let rows = history_elements(&root)?;
        let (fills, refused_rows) = decode_rows(rows, |value| -> Result<_, KrakenResponseError> {
            let element = object(value, "elements[]")?;
            let view = futures_execution_view(element)?;
            let execution = view.execution;
            let order = view.order;
            let wire_symbol = text(order, "tradeable")?;
            let (metadata, identity) = instrument(v1::MarketType::Futures, wire_symbol)?;
            if request.instrument.as_ref() != Some(&identity) {
                return Ok(None);
            }
            let exchange_order_id = text(order, "uid")?.to_owned();
            // An order placed without a client order id states an empty
            // `clientId`; its fills are foreign.
            let client_order_id = optional_text(order, "clientId")?
                .map(ToOwned::to_owned)
                .unwrap_or_default();
            if request
                .exchange_order_id
                .as_ref()
                .is_some_and(|expected| expected != &exchange_order_id)
                || request
                    .client_order_id
                    .as_ref()
                    .is_some_and(|expected| expected != &client_order_id)
            {
                return Ok(None);
            }
            let namespace = client_order_id.is_empty().then(|| "foreign".to_owned());
            let price = decimal_field(execution, "price")?;
            let quantity = decimal_field(execution, "quantity")?;
            let quote_quantity = futures_quote_quantity(&metadata, &quantity, &price)?;
            let order_data = view
                .order_data
                .ok_or(KrakenResponseError::Missing("execution.orderData"))?;
            let is_maker = required_bool(execution, "limitFilled")?;
            let fee_asset = if metadata.instrument_type == "futures_inverse" {
                metadata.base_asset.clone()
            } else {
                metadata.quote_asset.clone()
            };
            let fee = decimal_field(order_data, "fee")?;
            let (commission, signed_rebate) = signed_fee(&fee)?;
            let credited_rebate = optional_rebate(order_data)?;
            let rebate = match (signed_rebate, credited_rebate) {
                (Some(left), Some(right)) => Some(add_venue_decimals(&left, &right)?),
                (Some(value), None) | (None, Some(value)) => Some(value),
                (None, None) => None,
            };
            let realized_pnl = optional_decimal_field(execution, "realizedPnl")?;
            let realized_pnl_asset = realized_pnl.clone().map(|_| {
                if metadata.instrument_type == "futures_inverse" {
                    metadata.base_asset.clone()
                } else {
                    metadata.quote_asset.clone()
                }
            });
            let fill = v1::FillRecord {
                is_maker_origin: Some(v1::ValueOrigin::Venue as i32),
                quote_quantity_origin: v1::ValueOrigin::Derived as i32,
                instrument: Some(identity),
                client_order_id,
                exchange_order_id,
                trade_id: text(execution, "uid")?.to_owned(),
                side: order_side(text(order, "direction")?)? as i32,
                price: Some(price),
                quantity: Some(quantity),
                quote_quantity: Some(quote_quantity),
                commission: Some(commission.clone()),
                commission_asset: fee_asset.clone(),
                is_maker: Some(is_maker),
                transact_time: Some(timestamp(
                    required_i64(execution, "timestamp")?,
                    v1::TimestampKind::SourceTransaction,
                )),
                rebate: rebate.clone(),
                rebate_asset: rebate.map(|_| fee_asset),
                realized_pnl,
                realized_pnl_asset,

                namespace,
                native_execution_type: None,
                forced_cause: None,
                position_side: None,
            };
            fill.validate_contract()?;
            Ok(Some(fill))
        });
        let continuation =
            optional_text(&root, "continuationToken")?.map(|token| format!("continuation:{token}"));
        let batch = v1::FillBatch {
            native_entries: Vec::new(),
            native_entries_only: false,

            account_scope: request.account_scope.clone(),
            fills,

            freshness: None,
            refused_rows,
        };
        Ok((batch, continuation))
    }

    pub fn futures_open_order_fill_scopes(
        body: &[u8],
    ) -> Result<Vec<FuturesOpenOrderFillScope>, KrakenResponseError> {
        let root = root(body)?;
        let mut scopes = BTreeMap::<String, FuturesOpenOrderFillScope>::new();
        for value in array(&root, "openOrders")? {
            let row = object(value, "openOrders[]")?;
            if is_zero(&decimal_field(row, "filledSize")?) {
                continue;
            }
            let native_symbol = text(row, "symbol")?.to_owned();
            let received_at = rfc3339(
                text(row, "receivedTime")?,
                v1::TimestampKind::SourceTransaction,
            )?;
            let since_ms = received_at.epoch_value.div_euclid(1_000_000);
            let scope =
                scopes
                    .entry(native_symbol.clone())
                    .or_insert_with(|| FuturesOpenOrderFillScope {
                        native_symbol,
                        since_ms,
                        order_ids: std::collections::BTreeSet::new(),
                    });
            scope.since_ms = scope.since_ms.min(since_ms);
            scope.order_ids.insert(text(row, "order_id")?.to_owned());
        }
        Ok(scopes.into_values().collect())
    }

    pub fn futures_fill_quote_rows_page(
        body: &[u8],
    ) -> Result<FuturesFillQuotePage, KrakenResponseError> {
        let root = root(body)?;
        let mut rows = Vec::new();
        let mut refused = Vec::new();
        for value in history_elements(&root)? {
            let decoded = object(value, "elements[]").and_then(|element| {
                let view = futures_execution_view(element)?;
                let execution = view.execution;
                let order = view.order;
                let order_id = text(order, "uid")?.to_owned();
                let execution_id = text(execution, "uid")?.to_owned();
                let (metadata, _) = instrument(v1::MarketType::Futures, text(order, "tradeable")?)?;
                let quote = futures_quote_quantity(
                    &metadata,
                    &decimal_field(execution, "quantity")?,
                    &decimal_field(execution, "price")?,
                )?;
                Ok((execution_id, order_id, quote))
            });
            match decoded {
                Ok(row) => rows.push(row),
                Err(error) => refused.push(futures_fill_quote_refusal(value, &error)),
            }
        }
        let continuation =
            optional_text(&root, "continuationToken")?.map(|token| format!("continuation:{token}"));
        Ok(FuturesFillQuotePage {
            rows,
            refused,
            continuation,
        })
    }

    pub fn decode_fee_rates(
        request: &v1::GetFeeRatesRequest,
        body: &[u8],
        observed_at: v1::Timestamp,
    ) -> Result<v1::FeeRateSnapshot, KrakenResponseError> {
        let root = root(body)?;
        let result = object(field(&root, "result")?, "result")?;
        let instrument = request
            .instrument
            .clone()
            .ok_or(KrakenResponseError::Missing("instrument"))?;
        let market = v1::MarketType::try_from(instrument.market_type)
            .map_err(|_| KrakenResponseError::IdentityMismatch)?;
        let metadata = super::catalog::catalog_lookup(market, &instrument.venue_symbol)?.resolve(
            || KrakenCatalogError::from(CatalogNotRead).into(),
            || KrakenResponseError::IdentityMismatch,
        )?;
        let taker_fee = fee_for_instrument(map(result, "fees")?, &metadata)?
            .ok_or(KrakenResponseError::IdentityMismatch)?;
        // Kraken gives a pair on a maker/taker schedule its maker fee in
        // `fees_maker`; a pair not on one pays its `fees` rate either way.
        let maker_fee = match result.get("fees_maker") {
            None | Some(Value::Null) => None,
            Some(value) => fee_for_instrument(object(value, "fees_maker")?, &metadata)?,
        }
        .unwrap_or_else(|| taker_fee.clone());
        let (taker, taker_rebate) = signed_fee(&taker_fee)?;
        let (maker, maker_rebate) = signed_fee(&maker_fee)?;
        let snapshot = v1::FeeRateSnapshot {
            account_scope: request.account_scope.clone(),
            instrument: Some(instrument),
            maker_fee_bps: Some(multiply_decimal_power_of_ten(&maker, 2)?),
            taker_fee_bps: Some(multiply_decimal_power_of_ten(&taker, 2)?),
            observed_at: Some(observed_at),
            maker_rebate_bps: maker_rebate
                .as_ref()
                .map(|value| multiply_decimal_power_of_ten(value, 2))
                .transpose()?,
            taker_rebate_bps: taker_rebate
                .as_ref()
                .map(|value| multiply_decimal_power_of_ten(value, 2))
                .transpose()?,
        };
        snapshot.validate_contract()?;
        Ok(snapshot)
    }

    pub fn decode_transfer(
        request: &v1::TransferRequest,
        body: &[u8],
        now_ms: i64,
    ) -> Result<v1::TransferRecord, KrakenResponseError> {
        let root = root(body)?;
        let result = object(field(&root, "result")?, "result")?;
        let record = v1::TransferRecord {
            account: request.account.clone(),
            source_wallet: request.source_wallet,
            destination_wallet: request.destination_wallet,
            asset: request.asset.clone(),
            amount: request.amount.clone(),
            exchange_transfer_id: Some(text(result, "refid")?.to_owned()),
            // The transfer answer carries only its refid; it states no status.
            status: None,
            update_time: Some(timestamp(now_ms, v1::TimestampKind::Producer)),
            mutation: None,

            namespace: None,
        };
        record.validate_contract()?;
        Ok(record)
    }

    pub fn decode_permissions(
        spot_body: &[u8],
        futures_body: &[u8],
    ) -> Result<v1::AccountPermissions, KrakenResponseError> {
        let spot = root(spot_body)?;
        let spot_result = object(field(&spot, "result")?, "result")?;
        let permissions = array(spot_result, "permissions")?
            .iter()
            .map(|value| nonempty_string(value, "permissions[]"))
            .collect::<Result<std::collections::BTreeSet<_>, _>>()?;
        let futures = root(futures_body)?;
        let futures_permissions = object(field(&futures, "permissions")?, "permissions")?;
        let futures_general = text(futures_permissions, "general")?;
        let futures_transfer = text(futures_permissions, "transfer")?;
        let trading_enabled = permissions.contains("modify-trades")
            && permissions.contains("close-trades")
            && futures_general == "FULL_ACCESS";
        let transfer_enabled =
            permissions.contains("withdraw-funds") && futures_transfer == "FULL_ACCESS";
        // Kraken states no deposit or borrowing permission for a key.
        let result = v1::AccountPermissions {
            trading_enabled: Some(trading_enabled),
            borrowing_enabled: None,
            transfer_in_enabled: None,
            transfer_out_enabled: Some(transfer_enabled),
        };
        result.validate_contract()?;
        Ok(result)
    }

    pub fn decode_external_transfers(
        request: &v1::GetExternalTransfersRequest,
        kind: v1::ExternalTransferKind,
        body: &[u8],
    ) -> Result<(Vec<v1::ExternalTransferRecord>, Vec<v1::RowRefusal>), KrakenResponseError> {
        let root = root(body)?;
        let rows = field(&root, "result")?
            .as_array()
            .ok_or(KrakenResponseError::Missing("result"))?;
        // Every row read is answered; the core answers the request's limit from
        // the record.
        Ok(decode_rows(
            rows,
            |value| -> Result<_, KrakenResponseError> {
                let row = object(value, "result[]")?;
                let asset = asset(text(row, "asset")?)?;
                let source_status = text(row, "status")?.to_owned();
                let fee = optional_decimal_field(row, "fee")?;
                let record = v1::ExternalTransferRecord {
                    account: request.account.clone(),
                    kind: kind as i32,
                    asset: asset.clone(),
                    amount: Some(decimal_field(row, "amount")?),
                    status: external_transfer_status(&source_status).map(|status| status as i32),
                    source_status,
                    transaction_id: optional_text(row, "txid")?.map(ToOwned::to_owned),
                    network: optional_text(row, "method")?.map(ToOwned::to_owned),
                    address: optional_text(row, "info")?.map(ToOwned::to_owned),
                    update_time: Some(unix_seconds_value(
                        field(row, "time")?,
                        v1::TimestampKind::SourceTransaction,
                    )?),
                    exchange_transfer_id: optional_text(row, "refid")?.map(ToOwned::to_owned),
                    fee: fee.clone(),
                    fee_asset: fee.map(|_| asset),

                    namespace: None,
                };
                record.validate_contract()?;
                Ok(Some(record))
            },
        ))
    }

    pub fn decode_funding_income(
        request: &v1::GetFundingIncomeRequest,
        body: &[u8],
    ) -> Result<(v1::FundingIncomeBatch, Option<String>), KrakenResponseError> {
        let root = root(body)?;
        let expected_instrument = request
            .instrument
            .as_ref()
            .ok_or(KrakenResponseError::Missing("instrument"))?;
        let rows = history_elements(&root)?;
        let (records, refused_rows) =
            decode_rows(rows, |value| -> Result<_, KrakenResponseError> {
                // Each element wraps one position update: {uid, timestamp,
                // event: {PositionUpdate: {..}}}.
                let element = object(value, "elements[]")?;
                let element_uid = text(element, "uid")?;
                required_i64(element, "timestamp")?;
                let event = object(field(element, "event")?, "elements[].event")?;
                if event.len() != 1 {
                    return Err(KrakenResponseError::IdentityMismatch);
                }
                let row = object(field(event, "PositionUpdate")?, "event.PositionUpdate")?;
                if text(row, "updateReason")? != "fundingRealisation" {
                    return Err(KrakenResponseError::Unsupported {
                        field: "elements[].updateReason",
                        value: text(row, "updateReason")?.to_owned(),
                    });
                }
                let (metadata, instrument) =
                    instrument(v1::MarketType::Futures, text(row, "tradeable")?)?;
                if &instrument != expected_instrument {
                    return Ok(None);
                }
                let income = decimal_field(row, "realizedFunding")?;
                let transaction_id = funding_transaction_id(row, element_uid)?;
                let asset = if metadata.instrument_type == "futures_inverse" {
                    metadata.base_asset.clone()
                } else {
                    metadata.quote_asset.clone()
                };
                let record = v1::FundingIncomeRecord {
                    instrument: Some(instrument),
                    income_type: "FUNDING_FEE".to_owned(),
                    income: Some(income),
                    asset,
                    transact_time: Some(timestamp(
                        required_i64(row, "fundingRealizationTime")?,
                        v1::TimestampKind::SourceTransaction,
                    )),
                    transaction_id,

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
            });
        let batch = v1::FundingIncomeBatch {
            account_scope: request.account_scope.clone(),
            records,
            refused_rows,
        };
        let continuation =
            optional_text(&root, "continuationToken")?.map(|token| format!("continuation:{token}"));
        Ok((batch, continuation))
    }
}

pub(super) fn spot_order_record(
    scope: &v1::ExecutionAccountScope,
    exchange_id: &str,
    row: &Map<String, Value>,
    instrument: &mut Option<v1::InstrumentIdentity>,
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, KrakenResponseError> {
    let description = object(field(row, "descr")?, "order.descr")?;
    let (_, resolved) = self::instrument(v1::MarketType::Spot, text(description, "pair")?)?;
    *instrument = Some(resolved.clone());
    let instrument = resolved;
    let client_order_id = optional_text(row, "cl_ord_id")?;
    let order_type = order_type(text(description, "ordertype")?)?;
    // The `viqc` flag states the order's volume in the quote asset, which
    // Kraken supports for buy market orders.
    let original = decimal_field(row, "vol")?;
    let original = if optional_text(row, "oflags")?
        .is_some_and(|flags| flags.split(',').any(|flag| flag == "viqc"))
    {
        v1::order_size::Size::QuoteQuantity(original)
    } else {
        v1::order_size::Size::BaseQuantity(original)
    };
    let executed = decimal_field(row, "vol_exec")?;
    let venue_status = text(row, "status")?;
    let state = order_state(venue_status)?;
    let order_update = if matches!(state, VenueOrderState::Terminal(_)) {
        field(row, "closetm")?
    } else {
        field(row, "opentm")?
    };
    let source_time = unix_seconds_value(order_update, v1::TimestampKind::SourceTransaction)?;
    let terminal_at = unix_seconds_value(order_update, v1::TimestampKind::SourceEvent)?;
    let mut record = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            client_order_id: client_order_id.map(str::to_owned),
            exchange_order_id: Some(exchange_id.to_owned()),
        }),
        side: Some(order_side(text(description, "type")?)? as i32),
        order_type: Some(order_type as i32),
        original_size: Some(v1::OrderSize {
            size: Some(original),
        }),
        price: if order_type == v1::OrderType::Limit {
            Some(decimal_field(description, "price")?)
        } else {
            None
        },
        execution_constraint: if order_type == v1::OrderType::Limit {
            Some(spot_execution_constraint(row)? as i32)
        } else {
            None
        },
        executed_quantity: Some(executed.clone()),
        cumulative_quote_quantity: Some(decimal_field(row, "cost")?),
        cumulative_quote_quantity_origin: Some(v1::ValueOrigin::Venue as i32),
        position_side: Some(v1::PositionSide::OneWay as i32),
        position_side_origin: Some(v1::ValueOrigin::Derived as i32),
        reduce_only: Some(false),
        source_time: Some(source_time),
        ..Default::default()
    };
    OrderProvenance::new(
        state,
        venue_status,
        timestamp(observed_at_ms, v1::TimestampKind::Producer),
    )
    .with_venue_cumulative_filled_quantity(executed)
    .with_terminal_at(terminal_at)
    .apply(&mut record)?;
    Ok(record)
}

fn spot_order_rows(
    result: &Map<String, Value>,
) -> Result<&Map<String, Value>, KrakenResponseError> {
    let open = result.get("open");
    let closed = result.get("closed");
    match (open, closed) {
        (Some(value), None) => object(value, "result.open"),
        (None, Some(value)) => object(value, "result.closed"),
        (None, None) => Ok(result),
        (Some(_), Some(_)) => Err(KrakenResponseError::IdentityMismatch),
    }
}

fn futures_execution_view(
    element: &Map<String, Value>,
) -> Result<FuturesExecutionView<'_>, KrakenResponseError> {
    text(element, "uid")?;
    required_i64(element, "timestamp")?;
    let event = object(field(element, "event")?, "elements[].event")?;
    if event.len() != 1 {
        return Err(KrakenResponseError::IdentityMismatch);
    }
    let wrapper = object(field(event, "Execution")?, "event.Execution")?;
    string_allow_empty(wrapper, "takerReducedQuantity")?;
    let execution = object(field(wrapper, "execution")?, "event.Execution.execution")?;
    text(execution, "uid")?;
    required_i64(execution, "timestamp")?;
    decimal_field(execution, "quantity")?;
    decimal_field(execution, "price")?;
    decimal_field(execution, "markPrice")?;
    required_bool(execution, "limitFilled")?;
    decimal_field(execution, "usdValue")?;
    let order = object(field(execution, "order")?, "execution.order")?;
    text(order, "uid")?;
    text(order, "accountUid")?;
    text(order, "tradeable")?;
    text(order, "direction")?;
    decimal_field(order, "quantity")?;
    decimal_field(order, "filled")?;
    required_i64(order, "timestamp")?;
    decimal_field(order, "limitPrice")?;
    text(order, "orderType")?;
    string_allow_empty(order, "clientId")?;
    required_bool(order, "reduceOnly")?;
    required_i64(order, "lastUpdateTimestamp")?;
    match field(order, "spotData")? {
        Value::Null | Value::String(_) => {}
        value => {
            return Err(KrakenResponseError::Unsupported {
                field: "spotData",
                value: value.to_string(),
            });
        }
    }
    let order_data = match field(execution, "orderData")? {
        Value::Null => None,
        value => {
            let order_data = object(value, "execution.orderData")?;
            validate_futures_order_data(order_data)?;
            Some(order_data)
        }
    };
    Ok(FuturesExecutionView {
        execution,
        order,
        order_data,
    })
}

/// Attribute one execution element that did not decode: the order it names,
/// when that much of its shape could be read, and the decoder's reason.
fn futures_fill_quote_refusal(
    value: &Value,
    error: &KrakenResponseError,
) -> FuturesFillQuoteRefusal {
    let order_id = value
        .pointer("/event/Execution/execution/order/uid")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let reason = match value.get("uid").and_then(Value::as_str) {
        Some(uid) => format!("execution element {uid}: {error}"),
        None => format!("execution element: {error}"),
    };
    FuturesFillQuoteRefusal { order_id, reason }
}

fn validate_futures_order_data(order_data: &Map<String, Value>) -> Result<(), KrakenResponseError> {
    decimal_field(order_data, "fee")?;
    decimal_field(order_data, "positionSize")?;
    for value in array(order_data, "feeCalculationInfo")? {
        let row = object(value, "feeCalculationInfo[]")?;
        decimal_field(row, "percentageFee")?;
        nullable_decimal_field(row, "userFeeDiscountApplied")?;
        nullable_decimal_field(row, "marketShareRebateCredited")?;
    }
    Ok(())
}

fn nullable_decimal_field(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<(), KrakenResponseError> {
    match field(row, name)? {
        Value::Null => Ok(()),
        value => decimal_value(value, name).map(drop),
    }
}

fn futures_open_order_record(
    scope: &v1::ExecutionAccountScope,
    row: &Map<String, Value>,
    fill_totals: &FuturesFillTotals,
    instrument: &mut Option<v1::InstrumentIdentity>,
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, KrakenResponseError> {
    let (_, resolved) = self::instrument(v1::MarketType::Futures, text(row, "symbol")?)?;
    *instrument = Some(resolved.clone());
    let instrument = resolved;
    let client_order_id = optional_text(row, "cliOrdId")?;
    let exchange_order_id = text(row, "order_id")?.to_owned();
    let filled = decimal_field(row, "filledSize")?;
    let unfilled = decimal_field(row, "unfilledSize")?;
    let original = add_venue_decimals(&filled, &unfilled)?;
    let price = optional_decimal_field(row, "limitPrice")?;
    let cumulative =
        if is_zero(&filled) {
            zero()?
        } else if let Some(reason) = fill_totals.refused_orders.get(&exchange_order_id) {
            return Err(KrakenResponseError::UndecodableExecution {
                order_id: exchange_order_id,
                reason: reason.clone(),
            });
        } else {
            fill_totals.totals.get(&exchange_order_id).cloned().ok_or(
                KrakenResponseError::Missing("futures_fill_totals[order_id]"),
            )?
        };
    let order_type = futures_order_type(text(row, "orderType")?)?;
    let venue_status = text(row, "status")?;
    let state = order_state(venue_status)?;
    let updated = rfc3339_value(text(row, "lastUpdateTime")?)?;
    let mut record = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument),
            client_order_id: client_order_id.map(ToOwned::to_owned),
            exchange_order_id: Some(exchange_order_id),
        }),
        side: Some(order_side(text(row, "side")?)? as i32),
        order_type: Some(order_type as i32),
        original_size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(original)),
        }),
        price,
        execution_constraint: if order_type == v1::OrderType::Limit {
            Some(futures_execution_constraint(text(row, "orderType")?)? as i32)
        } else {
            None
        },
        executed_quantity: Some(filled.clone()),
        cumulative_quote_quantity: Some(cumulative),
        // Zero while nothing is filled, else the sum of the fills' derived quote values.
        cumulative_quote_quantity_origin: Some(v1::ValueOrigin::Derived as i32),
        reduce_only: Some(required_bool(row, "reduceOnly")?),
        source_time: Some(updated.clone()),
        ..Default::default()
    };
    OrderProvenance::new(
        state,
        venue_status,
        timestamp(observed_at_ms, v1::TimestampKind::Producer),
    )
    .with_venue_cumulative_filled_quantity(filled)
    .with_terminal_at(updated)
    .apply(&mut record)?;
    Ok(record)
}

/// Ordinary order observations embedded in native send/edit replies.
pub(super) fn futures_mutation_order_record(
    reference: v1::OrderReference,
    row: &Map<String, Value>,
    venue_status: &str,
    observed_at_ms: i64,
) -> Result<v1::OrderRecord, KrakenResponseError> {
    let filled = decimal_field(row, "filled")?;
    let (order_type, execution_constraint) = futures_history_order_type(text(row, "type")?)?;
    let updated = rfc3339(
        text(row, "lastUpdateTimestamp")?,
        v1::TimestampKind::SourceEvent,
    )?;
    let mut record = v1::OrderRecord {
        order: Some(reference),
        side: Some(order_side(text(row, "side")?)? as i32),
        order_type: Some(order_type as i32),
        original_size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(decimal_field(
                row, "quantity",
            )?)),
        }),
        price: (order_type == v1::OrderType::Limit)
            .then(|| decimal_field(row, "limitPrice"))
            .transpose()?,
        execution_constraint: execution_constraint.map(|value| value as i32),
        executed_quantity: Some(filled.clone()),
        reduce_only: Some(required_bool(row, "reduceOnly")?),
        source_time: Some(rfc3339(
            text(row, "lastUpdateTimestamp")?,
            v1::TimestampKind::SourceTransaction,
        )?),
        ..Default::default()
    };
    OrderProvenance::new(
        futures_history_open_state(row)?,
        venue_status,
        timestamp(observed_at_ms, v1::TimestampKind::Producer),
    )
    .with_venue_cumulative_filled_quantity(filled)
    .with_terminal_at(updated)
    .apply(&mut record)?;
    Ok(record)
}

/// The venue's own time for one row, read as a source-event time.
fn rfc3339_value(value: &str) -> Result<v1::Timestamp, KrakenResponseError> {
    rfc3339(value, v1::TimestampKind::SourceEvent)
}

pub(super) fn futures_history_order_event(
    event: &Map<String, Value>,
) -> Result<FuturesHistoryOrderEvent<'_>, KrakenResponseError> {
    if event.len() != 1 {
        return Err(KrakenResponseError::IdentityMismatch);
    }
    let (kind, value) = event
        .iter()
        .next()
        .ok_or(KrakenResponseError::Missing("elements[].event"))?;
    let payload = object(value, "elements[].event.payload")?;
    match kind.as_str() {
        "OrderPlaced" => {
            let reason = text(payload, "reason")?;
            string_allow_empty(payload, "reducedQuantity")?;
            let order = object(field(payload, "order")?, "OrderPlaced.order")?;
            Ok(Some((
                order,
                futures_history_open_state(order)?,
                reason.to_owned(),
            )))
        }
        "OrderUpdated" => {
            let reason = text(payload, "reason")?;
            decimal_field(payload, "reducedQuantity")?;
            object(field(payload, "oldOrder")?, "OrderUpdated.oldOrder")?;
            let order = object(field(payload, "newOrder")?, "OrderUpdated.newOrder")?;
            Ok(Some((
                order,
                futures_history_open_state(order)?,
                reason.to_owned(),
            )))
        }
        "OrderRejected" => {
            let error = text(payload, "orderError")?;
            text(payload, "reason")?;
            Ok(Some((
                object(field(payload, "order")?, "OrderRejected.order")?,
                VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected),
                error.to_owned(),
            )))
        }
        "OrderCancelled" => {
            let reason = text(payload, "reason")?;
            Ok(Some((
                object(field(payload, "order")?, "OrderCancelled.order")?,
                futures_history_cancel_state(reason)?,
                reason.to_owned(),
            )))
        }
        "OrderEditRejected" => {
            let error = text(payload, "orderError")?;
            object(
                field(payload, "attemptedOrder")?,
                "OrderEditRejected.attemptedOrder",
            )?;
            let order = object(field(payload, "oldOrder")?, "OrderEditRejected.oldOrder")?;
            Ok(Some((
                order,
                futures_history_open_state(order)?,
                error.to_owned(),
            )))
        }
        "OrderNotFound" => {
            text(payload, "accountUid")?;
            text(payload, "orderId")?;
            Ok(None)
        }
        value => Err(KrakenResponseError::Unsupported {
            field: "elements[].event",
            value: value.to_owned(),
        }),
    }
}

type FuturesHistoryIdentity<'a> = Option<(Option<&'a str>, String, v1::InstrumentIdentity)>;

fn futures_history_order_identity<'a>(
    selector: &v1::OrderSelector,
    row: &'a Map<String, Value>,
) -> Result<FuturesHistoryIdentity<'a>, KrakenResponseError> {
    let client_order_id = optional_text(row, "clientId")?;
    let exchange_order_id = text(row, "uid")?.to_owned();
    let (_, instrument) = instrument(v1::MarketType::Futures, text(row, "tradeable")?)?;
    if selector.instrument.as_ref() != Some(&instrument)
        || match selector.order_id.as_ref() {
            Some(v1::order_selector::OrderId::ClientOrderId(value)) => {
                Some(value.as_str()) != client_order_id
            }
            Some(v1::order_selector::OrderId::ExchangeOrderId(value)) => {
                value != &exchange_order_id
            }
            None => true,
        }
    {
        return Ok(None);
    }
    Ok(Some((client_order_id, exchange_order_id, instrument)))
}

pub(super) fn futures_history_order_record(
    scope: &v1::ExecutionAccountScope,
    selector: &v1::OrderSelector,
    row: &Map<String, Value>,
    state: VenueOrderState,
    venue_status: &str,
    fill_totals: Option<&FuturesFillTotals>,
    observed_at_ms: i64,
) -> Result<Option<v1::OrderRecord>, KrakenResponseError> {
    let Some((client_order_id, exchange_order_id, instrument)) =
        futures_history_order_identity(selector, row)?
    else {
        return Ok(None);
    };
    text(row, "accountUid")?;
    required_i64(row, "timestamp")?;
    match field(row, "spotData")? {
        Value::Null | Value::String(_) => {}
        value => {
            return Err(KrakenResponseError::Unsupported {
                field: "spotData",
                value: value.to_string(),
            });
        }
    }
    let original = decimal_field(row, "quantity")?;
    let filled = decimal_field(row, "filled")?;
    let order_type_token = text(row, "orderType")?;
    let (order_type, execution_constraint) = futures_history_order_type(order_type_token)?;
    let wire_price = decimal_field(row, "limitPrice")?;
    let cumulative = match fill_totals {
        None => None,
        Some(_) if is_zero(&filled) => Some(zero()?),
        Some(totals) => Some(match totals.refused_orders.get(&exchange_order_id) {
            Some(reason) => {
                return Err(KrakenResponseError::UndecodableExecution {
                    order_id: exchange_order_id.clone(),
                    reason: reason.clone(),
                })
            }
            None => totals.totals.get(&exchange_order_id).cloned().ok_or(
                KrakenResponseError::Missing("futures_fill_totals[order_id]"),
            )?,
        }),
    };
    let updated = timestamp(
        required_i64(row, "lastUpdateTimestamp")?,
        v1::TimestampKind::SourceEvent,
    );
    let mut record = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument),
            client_order_id: client_order_id.map(str::to_owned),
            exchange_order_id: Some(exchange_order_id),
        }),
        side: Some(order_side(text(row, "direction")?)? as i32),
        order_type: Some(order_type as i32),
        original_size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(original)),
        }),
        price: (order_type == v1::OrderType::Limit).then_some(wire_price),
        execution_constraint: execution_constraint.map(|value| value as i32),
        executed_quantity: Some(filled.clone()),
        cumulative_quote_quantity_origin: cumulative
            .as_ref()
            .map(|_| v1::ValueOrigin::Derived as i32),
        cumulative_quote_quantity: cumulative,
        // Zero while nothing is filled, else the sum of the fills' derived quote values.
        reduce_only: Some(required_bool(row, "reduceOnly")?),
        source_time: Some(timestamp(
            required_i64(row, "lastUpdateTimestamp")?,
            v1::TimestampKind::SourceTransaction,
        )),
        ..Default::default()
    };
    OrderProvenance::new(
        state,
        venue_status,
        timestamp(observed_at_ms, v1::TimestampKind::Producer),
    )
    .with_venue_cumulative_filled_quantity(filled)
    .with_terminal_at(updated)
    .apply(&mut record)?;
    Ok(Some(record))
}

/// Classifies a Kraken futures history order row by its own filled quantity.
fn futures_history_open_state(
    row: &Map<String, Value>,
) -> Result<VenueOrderState, KrakenResponseError> {
    let quantity = decimal_field(row, "quantity")?;
    let filled = decimal_field(row, "filled")?;
    match compare_venue_decimals(&filled, &quantity)? {
        std::cmp::Ordering::Greater => Err(KrakenResponseError::IdentityMismatch),
        std::cmp::Ordering::Equal => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        std::cmp::Ordering::Less => Ok(VenueOrderState::Live),
    }
}

/// Classifies one Kraken futures cancellation reason.
fn futures_history_cancel_state(reason: &str) -> Result<VenueOrderState, KrakenResponseError> {
    match reason {
        "full_fill" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        "contract_expired" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Expired)),
        "not_enough_margin"
        | "ioc_order_failed_because_it_would_not_be_executed"
        | "post_order_failed_because_it_would_filled"
        | "would_execute_self"
        | "would_not_reduce_position"
        | "order_for_edit_not_found" => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected))
        }
        "liquidation"
        | "stop_order_triggered"
        | "cancelled_by_user"
        | "market_inactive"
        | "cancelled_by_admin"
        | "dead_man_switch" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled)),
        value => Err(KrakenResponseError::Unsupported {
            field: "OrderCancelled.reason",
            value: value.to_owned(),
        }),
    }
}

fn futures_history_order_type(
    value: &str,
) -> Result<(v1::OrderType, Option<v1::OrderExecutionConstraint>), KrakenResponseError> {
    match value.to_ascii_lowercase().as_str() {
        "limit" | "lmt" => Ok((
            v1::OrderType::Limit,
            Some(v1::OrderExecutionConstraint::Gtc),
        )),
        "ioc" => Ok((
            v1::OrderType::Limit,
            Some(v1::OrderExecutionConstraint::Ioc),
        )),
        "post" => Ok((
            v1::OrderType::Limit,
            Some(v1::OrderExecutionConstraint::PostOnly),
        )),
        "fok" | "fillorkill" => Ok((
            v1::OrderType::Limit,
            Some(v1::OrderExecutionConstraint::Fok),
        )),
        "market" | "mkt" => Ok((v1::OrderType::Market, None)),
        _ => Err(KrakenResponseError::Unsupported {
            field: "orderType",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn root(body: &[u8]) -> Result<Map<String, Value>, KrakenResponseError> {
    let value: Value = authenticated_from_slice(body).map_err(|_| KrakenResponseError::Json)?;
    value.as_object().cloned().ok_or(KrakenResponseError::Json)
}

pub(super) fn field<'a>(
    row: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a Value, KrakenResponseError> {
    row.get(name).ok_or(KrakenResponseError::Missing(name))
}

pub(super) fn object<'a>(
    value: &'a Value,
    name: &'static str,
) -> Result<&'a Map<String, Value>, KrakenResponseError> {
    value.as_object().ok_or(KrakenResponseError::Missing(name))
}

pub(super) fn array<'a>(
    row: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a [Value], KrakenResponseError> {
    field(row, name)?
        .as_array()
        .map(Vec::as_slice)
        .ok_or(KrakenResponseError::Missing(name))
}

fn history_elements(root: &Map<String, Value>) -> Result<&[Value], KrakenResponseError> {
    text(root, "accountUid")?;
    let elements = array(root, "elements")?;
    if required_u64(root, "len")?
        != u64::try_from(elements.len()).map_err(|_| KrakenResponseError::IdentityMismatch)?
    {
        return Err(KrakenResponseError::IdentityMismatch);
    }
    if let Some(server_time) = optional_text(root, "serverTime")? {
        rfc3339(server_time, v1::TimestampKind::SourceEvent)?;
    }
    Ok(elements)
}

pub(super) fn map<'a>(
    row: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a Map<String, Value>, KrakenResponseError> {
    object(field(row, name)?, name)
}

pub(super) fn text<'a>(
    row: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a str, KrakenResponseError> {
    nonempty_string(field(row, name)?, name)
}

fn string_allow_empty<'a>(
    row: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a str, KrakenResponseError> {
    field(row, name)?
        .as_str()
        .ok_or_else(|| KrakenResponseError::Unsupported {
            field: name,
            value: row[name].to_string(),
        })
}

pub(super) fn optional_text<'a>(
    row: &'a Map<String, Value>,
    name: &'static str,
) -> Result<Option<&'a str>, KrakenResponseError> {
    match row.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) if value.is_empty() => Ok(None),
        Some(value) => Ok(Some(nonempty_string(value, name)?)),
    }
}

fn nonempty_string<'a>(
    value: &'a Value,
    name: &'static str,
) -> Result<&'a str, KrakenResponseError> {
    value
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or(KrakenResponseError::Missing(name))
}

pub(super) fn decimal_field(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<v1::ExactDecimal, KrakenResponseError> {
    decimal_value(field(row, name)?, name)
}

pub(super) fn optional_decimal_field(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<v1::ExactDecimal>, KrakenResponseError> {
    match row.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => Ok(Some(decimal_value(value, name)?)),
    }
}

pub(super) fn decimal_value(
    value: &Value,
    name: &'static str,
) -> Result<v1::ExactDecimal, KrakenResponseError> {
    let token = match value {
        Value::String(value) if !value.is_empty() => value.clone(),
        Value::Number(value) => value.to_string(),
        _ => return Err(KrakenResponseError::Missing(name)),
    };
    parse_venue_decimal(token.as_bytes()).map_err(Into::into)
}

pub(super) fn required_i64(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<i64, KrakenResponseError> {
    field(row, name)?
        .as_i64()
        .ok_or_else(|| KrakenResponseError::Unsupported {
            field: name,
            value: row[name].to_string(),
        })
}

fn required_u64(row: &Map<String, Value>, name: &'static str) -> Result<u64, KrakenResponseError> {
    field(row, name)?
        .as_u64()
        .ok_or_else(|| KrakenResponseError::Unsupported {
            field: name,
            value: row[name].to_string(),
        })
}

fn optional_integral_u32(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<u32>, KrakenResponseError> {
    match row.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => {
            let decimal = decimal_value(value, name)?;
            format_venue_decimal(&decimal)
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                .map(Some)
                .ok_or_else(|| KrakenResponseError::Unsupported {
                    field: name,
                    value: value.to_string(),
                })
        }
    }
}

pub(super) fn required_bool(
    row: &Map<String, Value>,
    name: &'static str,
) -> Result<bool, KrakenResponseError> {
    field(row, name)?
        .as_bool()
        .ok_or_else(|| KrakenResponseError::Unsupported {
            field: name,
            value: row[name].to_string(),
        })
}

fn ensure_cancel_complete(result: &Map<String, Value>) -> Result<(), KrakenResponseError> {
    match result.get("pending") {
        None | Some(Value::Bool(false)) => Ok(()),
        Some(Value::Bool(true)) => Err(KrakenResponseError::Unsupported {
            field: "result.pending",
            value: "true".to_owned(),
        }),
        Some(value) => Err(KrakenResponseError::Unsupported {
            field: "result.pending",
            value: value.to_string(),
        }),
    }
}

pub(super) fn instrument(
    market: v1::MarketType,
    wire_symbol: &str,
) -> Result<(std::sync::Arc<KrakenInstrument>, v1::InstrumentIdentity), KrakenResponseError> {
    let metadata = catalog_lookup_wire(market, wire_symbol)?.resolve(
        || KrakenCatalogError::from(CatalogNotRead).into(),
        || KrakenResponseError::IdentityMismatch,
    )?;
    let identity = v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Kraken,
            market,
            &metadata.canonical_symbol,
        ),
        venue: v1::ExiVenue::Kraken as i32,
        market_type: market as i32,
        venue_symbol: metadata.canonical_symbol.clone(),
    };
    identity.validate_contract()?;
    Ok((metadata, identity))
}

fn market_for_scope(
    scope: &v1::ExecutionAccountScope,
) -> Result<v1::MarketType, KrakenResponseError> {
    match v1::WalletKind::try_from(scope.wallet)
        .map_err(|_| KrakenResponseError::IdentityMismatch)?
    {
        v1::WalletKind::Spot => Ok(v1::MarketType::Spot),
        v1::WalletKind::Futures => Ok(v1::MarketType::Futures),
        _ => Err(KrakenResponseError::IdentityMismatch),
    }
}

fn matches_instrument(record: &v1::OrderRecord, expected: Option<&v1::InstrumentIdentity>) -> bool {
    expected.is_none_or(|expected| {
        record
            .order
            .as_ref()
            .and_then(|order| order.instrument.as_ref())
            == Some(expected)
    })
}

fn selector_matches(record: &v1::OrderRecord, selector: &v1::OrderSelector) -> bool {
    let Some(reference) = record.order.as_ref() else {
        return false;
    };
    reference.instrument == selector.instrument
        && match selector.order_id.as_ref() {
            Some(v1::order_selector::OrderId::ClientOrderId(value)) => {
                reference.client_order_id.as_deref() == Some(value.as_str())
            }
            Some(v1::order_selector::OrderId::ExchangeOrderId(value)) => {
                reference.exchange_order_id.as_ref() == Some(value)
            }
            None => false,
        }
}

fn remember_order(
    order_ids: &mut OrderIdCache,
    record: &v1::OrderRecord,
) -> Result<(), KrakenResponseError> {
    let reference = record
        .order
        .as_ref()
        .ok_or(KrakenResponseError::Missing("order"))?;
    let exchange = reference
        .exchange_order_id
        .as_ref()
        .ok_or(KrakenResponseError::Missing("exchange_order_id"))?;
    // An order placed without a client order id carries only the venue's own
    // id; it has no client id to remember, so it is not cached under one.
    let Some(client_order_id) = reference.client_order_id.as_deref() else {
        return Ok(());
    };
    remember_client_order_id(
        order_ids,
        exchange,
        client_order_id,
        order_state_is_terminal(record.state),
    )
}

fn remember_client_order_id(
    order_ids: &mut OrderIdCache,
    exchange_order_id: &str,
    client_order_id: &str,
    terminal: bool,
) -> Result<(), KrakenResponseError> {
    if let Some(previous) = order_ids.client_order_ids.get(exchange_order_id) {
        if previous != client_order_id {
            return Err(KrakenResponseError::IdentityMismatch);
        }
    }
    order_ids.observe(exchange_order_id, Some(client_order_id), terminal);
    Ok(())
}

fn order_side(value: &str) -> Result<v1::OrderSide, KrakenResponseError> {
    match value.to_ascii_lowercase().as_str() {
        "buy" => Ok(v1::OrderSide::Buy),
        "sell" => Ok(v1::OrderSide::Sell),
        _ => Err(KrakenResponseError::Unsupported {
            field: "side",
            value: value.to_owned(),
        }),
    }
}

fn order_type(value: &str) -> Result<v1::OrderType, KrakenResponseError> {
    match value {
        "limit" | "lmt" | "post" | "ioc" | "fok" | "fillOrKill" => Ok(v1::OrderType::Limit),
        "market" | "mkt" => Ok(v1::OrderType::Market),
        _ => Err(KrakenResponseError::Unsupported {
            field: "order_type",
            value: value.to_owned(),
        }),
    }
}

fn futures_order_type(value: &str) -> Result<v1::OrderType, KrakenResponseError> {
    order_type(value)
}

/// Classifies one raw Kraken order status.
///
/// `pending`, `open`, `placed`, `untouched` and `partially_filled` all mean the
/// order can still execute, so they are live in EXI's three-state model.
fn order_state(value: &str) -> Result<VenueOrderState, KrakenResponseError> {
    match value.to_ascii_lowercase().as_str() {
        "pending" | "pending_new" | "open" | "placed" | "untouched" | "partially_filled"
        | "partiallyfilled" => Ok(VenueOrderState::Live),
        "closed" | "filled" | "fullyexecuted" => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled))
        }
        "canceled" | "cancelled" => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled))
        }
        "rejected" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected)),
        "expired" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Expired)),
        _ => Err(KrakenResponseError::Unsupported {
            field: "status",
            value: value.to_owned(),
        }),
    }
}

/// The constraint Kraken states for a spot limit order: its time in force, or
/// post-only when a resting order carries the post flag. An order stating
/// neither is refused rather than assumed good-till-canceled.
fn spot_execution_constraint(
    row: &Map<String, Value>,
) -> Result<v1::OrderExecutionConstraint, KrakenResponseError> {
    let post_only = optional_text(row, "oflags")?
        .is_some_and(|flags| flags.split(',').any(|flag| flag == "post"));
    let time_in_force = optional_text(row, "time_in_force")?;
    match time_in_force.map(str::to_ascii_lowercase).as_deref() {
        Some("ioc") => Ok(v1::OrderExecutionConstraint::Ioc),
        Some("fok") => Ok(v1::OrderExecutionConstraint::Fok),
        Some("gtc") | None if post_only => Ok(v1::OrderExecutionConstraint::PostOnly),
        Some("gtc") => Ok(v1::OrderExecutionConstraint::Gtc),
        None => Err(KrakenResponseError::Missing("time_in_force")),
        Some(_) => Err(KrakenResponseError::Unsupported {
            field: "time_in_force",
            value: time_in_force.unwrap_or_default().to_owned(),
        }),
    }
}

fn futures_execution_constraint(
    value: &str,
) -> Result<v1::OrderExecutionConstraint, KrakenResponseError> {
    match value {
        "post" => Ok(v1::OrderExecutionConstraint::PostOnly),
        "ioc" | "mkt" => Ok(v1::OrderExecutionConstraint::Ioc),
        "fok" | "fillOrKill" => Ok(v1::OrderExecutionConstraint::Fok),
        "lmt" => Ok(v1::OrderExecutionConstraint::Gtc),
        _ => Err(KrakenResponseError::Unsupported {
            field: "orderType",
            value: value.to_owned(),
        }),
    }
}

fn fee_for_instrument(
    fees: &Map<String, Value>,
    metadata: &KrakenInstrument,
) -> Result<Option<v1::ExactDecimal>, KrakenResponseError> {
    let keys = [
        metadata.native_symbol.as_str(),
        metadata.websocket_symbol.as_str(),
        metadata.canonical_symbol.as_str(),
    ]
    .into_iter()
    .chain(metadata.alternate_symbol.as_deref());
    for key in keys {
        if let Some(value) = fees.get(key) {
            return decimal_field(object(value, "fees[]")?, "fee").map(Some);
        }
    }
    Ok(None)
}

pub(super) fn asset(value: &str) -> Result<String, KrakenResponseError> {
    canonical_asset(value).map_err(|_| KrakenResponseError::Unsupported {
        field: "asset",
        value: value.to_owned(),
    })
}

/// The mapped venue status; a status with no mapping leaves it absent.
fn external_transfer_status(value: &str) -> Option<v1::ExternalTransferStatus> {
    match value.to_ascii_lowercase().as_str() {
        "initial" | "pending" | "on hold" => Some(v1::ExternalTransferStatus::Pending),
        "settled" | "success" => Some(v1::ExternalTransferStatus::Completed),
        "canceled" | "cancelled" => Some(v1::ExternalTransferStatus::Canceled),
        "failure" | "failed" | "rejected" => Some(v1::ExternalTransferStatus::Failed),
        _ => None,
    }
}

fn optional_rebate(
    order_data: &Map<String, Value>,
) -> Result<Option<v1::ExactDecimal>, KrakenResponseError> {
    let Some(calculations) = order_data.get("feeCalculationInfo") else {
        return Ok(None);
    };
    let rows = calculations
        .as_array()
        .ok_or(KrakenResponseError::Missing("feeCalculationInfo"))?;
    let mut total = None;
    for value in rows {
        let row = object(value, "feeCalculationInfo[]")?;
        let Some(rebate) = optional_decimal_field(row, "marketShareRebateCredited")? else {
            continue;
        };
        total = Some(match total {
            Some(current) => add_venue_decimals(&current, &rebate)?,
            None => rebate,
        });
    }
    Ok(total)
}

fn signed_fee(
    value: &v1::ExactDecimal,
) -> Result<(v1::ExactDecimal, Option<v1::ExactDecimal>), KrakenResponseError> {
    match compare_venue_decimals(value, &zero()?)? {
        std::cmp::Ordering::Less => Ok((zero()?, Some(negate_venue_decimal(value)?))),
        std::cmp::Ordering::Equal | std::cmp::Ordering::Greater => Ok((value.clone(), None)),
    }
}

fn futures_quote_quantity(
    metadata: &KrakenInstrument,
    quantity: &v1::ExactDecimal,
    price: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, KrakenResponseError> {
    metadata
        .futures_quote_value(quantity, price)?
        .ok_or(KrakenResponseError::Missing("contract_size"))
}

/// Kraken's id for one funding row: the execution's id when the update names
/// one, otherwise the history element's own id.
fn funding_transaction_id(
    row: &Map<String, Value>,
    element_uid: &str,
) -> Result<String, KrakenResponseError> {
    Ok(optional_text(row, "executionUid")?
        .unwrap_or(element_uid)
        .to_owned())
}

pub(super) fn rfc3339(
    value: &str,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, KrakenResponseError> {
    let parsed = OffsetDateTime::parse(value, &Rfc3339)
        .map_err(|_| KrakenResponseError::InvalidTimestamp)?;
    let epoch_value = i64::try_from(parsed.unix_timestamp_nanos())
        .map_err(|_| KrakenResponseError::InvalidTimestamp)?;
    Ok(v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Nanoseconds as i32,
        kind: kind as i32,
    })
}

pub(super) fn unix_seconds_value(
    value: &Value,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, KrakenResponseError> {
    let token = match value {
        Value::String(value) => value.clone(),
        Value::Number(value) => value.to_string(),
        _ => return Err(KrakenResponseError::InvalidTimestamp),
    };
    let (seconds, fraction) = token.split_once('.').unwrap_or((token.as_str(), ""));
    if fraction.len() > 9
        || !seconds.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(KrakenResponseError::InvalidTimestamp);
    }
    let seconds: i64 = seconds
        .parse()
        .map_err(|_| KrakenResponseError::InvalidTimestamp)?;
    let mut nanos = fraction.to_owned();
    nanos.push_str(&"0".repeat(9 - nanos.len()));
    let nanos: i64 = if nanos.is_empty() {
        0
    } else {
        nanos
            .parse()
            .map_err(|_| KrakenResponseError::InvalidTimestamp)?
    };
    let epoch_value = seconds
        .checked_mul(1_000_000_000)
        .and_then(|value| value.checked_add(nanos))
        .ok_or(KrakenResponseError::InvalidTimestamp)?;
    Ok(v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Nanoseconds as i32,
        kind: kind as i32,
    })
}

pub(super) fn timestamp(epoch_value: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}

fn zero() -> Result<v1::ExactDecimal, KrakenResponseError> {
    Ok(parse_venue_decimal(b"0")?)
}

fn is_zero(value: &v1::ExactDecimal) -> bool {
    value.unscaled.iter().all(|byte| *byte == 0)
}
