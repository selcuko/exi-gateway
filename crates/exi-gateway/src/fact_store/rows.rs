//! Rows for fact store.

use super::*;

pub(super) fn order_select(identity: &str) -> String {
    format!(
        "SELECT {ORDER_COLUMNS} FROM exi.orders
         WHERE venue = $1 AND account_uid = $2
           AND wallet = $3 AND venue_symbol = $4 AND {identity}
           AND (exchange_order_id IS NOT NULL OR source_time IS NOT NULL)"
    )
}

/// Whether `order_select(identity)` would find a row, without reading it.
pub(super) fn order_exists(identity: &str) -> String {
    format!(
        "SELECT 1 FROM exi.orders
         WHERE venue = $1 AND account_uid = $2
           AND wallet = $3 AND venue_symbol = $4 AND {identity}
           AND (exchange_order_id IS NOT NULL OR source_time IS NOT NULL)"
    )
}

pub(super) fn stored_order(row: &Row) -> Result<StoredOrder, FactStoreError> {
    let account = v1::AccountIdentity {
        venue: venue_from_label(&required_text(row, "venue")?)? as i32,
        account_uid: required_text(row, "account_uid")?,
    };
    let instrument = v1::InstrumentIdentity {
        instrument_id: required_text(row, "instrument_id")?,
        venue: account.venue,
        market_type: market_type_from_label(&required_text(row, "market_type")?)? as i32,
        venue_symbol: required_text(row, "venue_symbol")?,
    };
    Ok(StoredOrder {
        account_scope: v1::ExecutionAccountScope {
            account: Some(account),
            wallet: wallet_from_label(&required_text(row, "wallet")?)? as i32,
        },
        instrument,
        namespace: required_text(row, "namespace")?,
        source_time_kind: row.get("source_time_kind"),
        source_fact: row
            .get::<_, Option<Vec<u8>>>("source_fact_bytes")
            .map(|bytes| {
                v1::OrderRecord::decode(bytes.as_slice())
                    .map_err(|error| invalid(error.to_string()))
            })
            .transpose()?,
        client_order_id: row.get("client_order_id"),
        exchange_order_id: row.get("exchange_order_id"),
        state: order_state_from_name(&required_text(row, "state")?)?,
        terminal_reason: match row.get::<_, Option<String>>("terminal_reason") {
            Some(name) => Some(terminal_reason_from_name(&name)?),
            None => None,
        },
        side: optional_order_side(row, "side")?,
        order_type: optional_order_type(row, "order_type")?,
        original_size: optional_decimal(row, "original_size")?,
        original_size_kind: row.get("original_size_kind"),
        price: optional_decimal(row, "price")?,
        execution_constraint: match row.get::<_, Option<String>>("execution_constraint") {
            Some(name) => Some(order_execution_constraint_from_name(&name)?),
            None => None,
        },
        position_side: optional_position_side(row, "position_side")?,
        position_side_origin: recorded_value_origin(row, "position_side_origin")?,
        reduce_only: row.get("reduce_only"),
        margin_mode: optional_margin_mode(row, "margin_mode")?,
        margin_side_effect: optional_margin_side_effect(row, "margin_side_effect")?,
        venue_status: row.get("venue_status"),
        venue_cumulative_filled_quantity: optional_decimal(
            row,
            "venue_cumulative_filled_quantity",
        )?,
        source_time: timestamp_value(row, "source_time")?,
        observed_at: timestamp_value(row, "observed_at")?
            .ok_or_else(|| invalid("stored order carries no observation time"))?,
    })
}

pub(super) fn stored_fill(row: &Row) -> Result<v1::FillRecord, FactStoreError> {
    let venue = venue_from_label(&required_text(row, "venue")?)?;
    let is_maker = row.get::<_, Option<bool>>("is_maker");
    // A row written before origins were recorded reads back as unrecorded.
    let is_maker_origin = match is_maker {
        Some(_) => Some(
            recorded_value_origin(row, "is_maker_origin")?.unwrap_or(v1::ValueOrigin::Unrecorded)
                as i32,
        ),
        None => None,
    };
    let quote_quantity_origin =
        recorded_value_origin(row, "quote_quantity_origin")?.unwrap_or(v1::ValueOrigin::Unrecorded);
    let record = v1::FillRecord {
        quote_quantity_origin: quote_quantity_origin as i32,
        is_maker_origin,
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: required_text(row, "instrument_id")?,
            venue: venue as i32,
            market_type: market_type_from_label(&required_text(row, "market_type")?)? as i32,
            venue_symbol: required_text(row, "venue_symbol")?,
        }),
        client_order_id: row
            .get::<_, Option<String>>("client_order_id")
            .unwrap_or_default(),
        exchange_order_id: row
            .get::<_, Option<String>>("exchange_order_id")
            .unwrap_or_default(),
        trade_id: required_text(row, "trade_id")?,
        namespace: Some(row.get("namespace")),
        side: order_side_from_name(&required_text(row, "side")?)? as i32,
        price: Some(required_decimal_from_row(row, "price")?),
        quantity: Some(required_decimal_from_row(row, "quantity")?),
        quote_quantity: Some(required_decimal_from_row(row, "quote_quantity")?),
        commission: Some(required_decimal_from_row(row, "commission")?),
        commission_asset: required_text(row, "commission_asset")?,
        is_maker,
        transact_time: Some(match row.get::<_, Option<String>>("transact_time_ns") {
            Some(value) => exact_transaction_timestamp(&value)?,
            None => timestamp_with_kind(
                &timestamp_value(row, "transact_time")?
                    .ok_or_else(|| invalid("stored execution has no time"))?,
                v1::TimestampKind::SourceTransaction,
            ),
        }),
        rebate: optional_decimal(row, "rebate")?,
        rebate_asset: row.get("rebate_asset"),
        realized_pnl: optional_decimal(row, "realized_pnl")?,
        realized_pnl_asset: row.get("realized_pnl_asset"),
        native_execution_type: row.get("native_execution_type"),
        forced_cause: row
            .get::<_, Option<String>>("forced_cause")
            .map(|cause| {
                v1::ForcedExecutionCause::from_str_name(&cause)
                    .map(|cause| cause as i32)
                    .ok_or_else(|| invalid("stored forced cause is invalid"))
            })
            .transpose()?,
        position_side: row
            .get::<_, Option<String>>("position_side")
            .map(|side| {
                v1::PositionSide::from_str_name(&side)
                    .map(|side| side as i32)
                    .ok_or_else(|| invalid("stored execution position side is invalid"))
            })
            .transpose()?,
    };
    Ok(record)
}

pub(super) fn stored_native_entry(row: &Row) -> Result<v1::NativeExecutionEntry, FactStoreError> {
    if row.get::<_, i64>("source_versions") != 1 {
        return Err(conflict(format!(
            "native entry {} has conflicting retained source versions",
            row.get::<_, String>("entry_id")
        )));
    }
    let mut entry =
        v1::NativeExecutionEntry::decode(row.get::<_, Vec<u8>>("source_bytes").as_slice())
            .map_err(|error| invalid(error.to_string()))?;
    entry.observed_at = timestamp_value(row, "observed_at")?
        .map(|time| timestamp_with_kind(&time, v1::TimestampKind::Producer));
    entry.namespace = Some(row.get("namespace"));
    entry.client_order_id = row.get("client_order_id");
    entry
        .validate_contract()
        .map_err(|error| invalid(error.to_string()))?;
    Ok(entry)
}

pub(super) fn transfer_record(row: &Row) -> Result<v1::TransferRecord, FactStoreError> {
    let account = v1::AccountIdentity {
        venue: venue_from_label(&required_text(row, "venue")?)? as i32,
        account_uid: required_text(row, "account_uid")?,
    };
    let command_id = row.get::<_, Option<String>>("command_id");
    let record = v1::TransferRecord {
        account: Some(account),
        source_wallet: wallet_from_label(&required_text(row, "wallet")?)? as i32,
        destination_wallet: wallet_from_label(&required_text(row, "destination_wallet")?)? as i32,
        asset: required_text(row, "asset")?,
        amount: Some(required_decimal_from_row(row, "amount")?),
        exchange_transfer_id: row.get("exchange_transfer_id"),
        status: row
            .get::<_, Option<String>>("status")
            .map(|name| transfer_status_from_name(&name))
            .transpose()?
            .map(|status| status as i32),
        update_time: Some(timestamp_with_kind(
            &timestamp_value(row, "source_time")?
                .ok_or_else(|| invalid("stored transfer carries no source time"))?,
            v1::TimestampKind::SourceTransaction,
        )),
        mutation: command_id.map(|command_id| v1::MutationIdentity {
            command_id,
            // Stored provenance records correlation, not a live authority: a
            // reconstructed row never carries the explicit execution context
            // the original caller used.
            context: None,
            namespace: Some(row.get("namespace")),
        }),
        namespace: Some(row.get("namespace")),
    };
    Ok(record)
}

pub(super) fn funding_income_record(row: &Row) -> Result<v1::FundingIncomeRecord, FactStoreError> {
    let venue = venue_from_label(&required_text(row, "venue")?)?;
    // `exi.movements` carries the venue symbol, not an instrument id: funding
    // income is a futures movement, and the contract's own formatter derives the
    // instrument id from the same three components the row holds.
    let venue_symbol = required_text(row, "venue_symbol")?;
    let market_type = v1::MarketType::Futures;
    Ok(v1::FundingIncomeRecord {
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: exi_contract::format_instrument_id(venue, market_type, &venue_symbol),
            venue: venue as i32,
            market_type: market_type as i32,
            venue_symbol,
        }),
        income_type: required_text(row, "movement_action")?,
        income: Some(required_decimal_from_row(row, "amount")?),
        asset: required_text(row, "asset")?,
        transact_time: Some(timestamp_with_kind(
            &timestamp_value(row, "source_time")?
                .ok_or_else(|| invalid("stored funding income carries no source time"))?,
            v1::TimestampKind::SourceTransaction,
        )),
        transaction_id: required_text(row, "venue_transaction_id")?,
        namespace: Some(row.get("namespace")),
        position_side: row
            .get::<_, Option<String>>("funding_position_side")
            .map(|side| {
                v1::PositionSide::from_str_name(&side)
                    .map(|side| side as i32)
                    .ok_or_else(|| invalid("stored funding side is invalid"))
            })
            .transpose()?,
        position_side_origin: row
            .get::<_, Option<String>>("funding_position_side_origin")
            .map(|origin| {
                v1::ValueOrigin::from_str_name(&origin)
                    .map(|origin| origin as i32)
                    .ok_or_else(|| invalid("stored funding side origin is invalid"))
            })
            .transpose()?,
        settlement_position_quantity: optional_decimal(row, "funding_position_quantity")?,
        settlement_side_rate: optional_decimal(row, "funding_side_rate")?,
        native_trade_price: optional_decimal(row, "funding_trade_price")?,
        native_side: row.get("funding_native_side"),
    })
}

pub(super) fn borrow_interest_record(
    row: &Row,
) -> Result<v1::BorrowInterestRecord, FactStoreError> {
    Ok(v1::BorrowInterestRecord {
        asset: required_text(row, "asset")?,
        interest: Some(required_decimal_from_row(row, "interest")?),
        principal: Some(required_decimal_from_row(row, "principal")?),
        interest_rate: optional_decimal(row, "interest_rate")?,
        isolated_venue_symbol: row.get("isolated_venue_symbol"),
        timestamp: Some(timestamp_with_kind(
            &timestamp_value(row, "source_time")?
                .ok_or_else(|| invalid("stored borrow interest carries no source time"))?,
            v1::TimestampKind::SourceEvent,
        )),
        namespace: Some(row.get("namespace")),
    })
}

/// Whether two statements of one trade id name the same execution.
///
/// The trade id is the execution's identity, and the venue's channels are
/// compared on what the execution was: its order, side, instrument, price,
/// quantity and fees. The time is not compared: a venue can state one deal
/// twice, on the deal channel and again inside the order push, and the order
/// push carries the order's own update time, hundreds of milliseconds after the
/// deal. The record keeps the time of the statement that arrived first.
pub(super) fn fills_agree(
    stored: &v1::FillRecord,
    incoming: &v1::FillRecord,
) -> Result<bool, FactStoreError> {
    if (!stored.client_order_id.is_empty()
        && !incoming.client_order_id.is_empty()
        && stored.client_order_id != incoming.client_order_id)
        || stored.exchange_order_id != incoming.exchange_order_id
        || stored.commission_asset != incoming.commission_asset
        // A side of the book one observation does not state is no disagreement.
        || matches!((stored.is_maker, incoming.is_maker), (Some(stored), Some(incoming)) if stored != incoming)
        || stored.rebate_asset != incoming.rebate_asset
        || matches!((&stored.realized_pnl_asset, &incoming.realized_pnl_asset), (Some(a), Some(b)) if a != b)
        || stored.side != incoming.side
        || stored.instrument != incoming.instrument
        || matches!((stored.forced_cause, incoming.forced_cause), (Some(a), Some(b)) if a != b)
        || matches!((stored.position_side, incoming.position_side), (Some(a), Some(b)) if a != b)
    {
        return Ok(false);
    }
    if !quote_quantities_agree(stored, incoming)? {
        return Ok(false);
    }
    for (stored, incoming) in [
        (stored.price.as_ref(), incoming.price.as_ref()),
        (stored.quantity.as_ref(), incoming.quantity.as_ref()),
        (stored.commission.as_ref(), incoming.commission.as_ref()),
        (stored.rebate.as_ref(), incoming.rebate.as_ref()),
    ] {
        match (stored, incoming) {
            (Some(stored), Some(incoming)) => {
                if !decimal_values_agree(&decimal_text(stored)?, incoming)? {
                    return Ok(false);
                }
            }
            (None, None) => {}
            _ => return Ok(false),
        }
    }
    if let (Some(stored), Some(incoming)) =
        (stored.realized_pnl.as_ref(), incoming.realized_pnl.as_ref())
    {
        if !decimal_values_agree(&decimal_text(stored)?, incoming)? {
            return Ok(false);
        }
    }
    Ok(matches!(
        (
            stored.transact_time.as_ref(),
            incoming.transact_time.as_ref()
        ),
        (None, None) | (Some(_), Some(_))
    ))
}

pub(super) fn quote_quantities_agree(
    stored: &v1::FillRecord,
    incoming: &v1::FillRecord,
) -> Result<bool, FactStoreError> {
    let (Some(stored_quote), Some(incoming_quote)) = (
        stored.quote_quantity.as_ref(),
        incoming.quote_quantity.as_ref(),
    ) else {
        return Ok(stored.quote_quantity.is_none() && incoming.quote_quantity.is_none());
    };
    // A venue's cost and an exact price-times-quantity derivation are distinct statements.
    if matches!(
        (
            v1::ValueOrigin::try_from(stored.quote_quantity_origin),
            v1::ValueOrigin::try_from(incoming.quote_quantity_origin),
        ),
        (Ok(v1::ValueOrigin::Venue), Ok(v1::ValueOrigin::Derived))
            | (Ok(v1::ValueOrigin::Derived), Ok(v1::ValueOrigin::Venue))
    ) {
        return Ok(true);
    }
    decimal_values_agree(&decimal_text(stored_quote)?, incoming_quote)
}

pub(super) fn required_decimal<'a>(
    field: &'static str,
    value: Option<&'a v1::ExactDecimal>,
) -> Result<&'a v1::ExactDecimal, FactStoreError> {
    value.ok_or_else(|| invalid(format!("{field} is missing")))
}

pub(super) fn required_decimal_from_row(
    row: &Row,
    column: &str,
) -> Result<v1::ExactDecimal, FactStoreError> {
    let text = required_text(row, column)?;
    parse_exact_decimal_token(text.as_bytes())
        .map_err(|error| invalid(format!("stored {column} is not an exact decimal: {error}")))
}

pub(super) fn optional_decimal(
    row: &Row,
    column: &str,
) -> Result<Option<v1::ExactDecimal>, FactStoreError> {
    match row.get::<_, Option<String>>(column) {
        Some(text) => Ok(Some(parse_exact_decimal_token(text.as_bytes()).map_err(
            |error| invalid(format!("stored {column} is not an exact decimal: {error}")),
        )?)),
        None => Ok(None),
    }
}

pub(super) fn required_text(row: &Row, column: &str) -> Result<String, FactStoreError> {
    row.get::<_, Option<String>>(column)
        .ok_or_else(|| invalid(format!("stored fact carries no {column}")))
}

pub(super) fn timestamp_value(
    row: &Row,
    column: &str,
) -> Result<Option<v1::Timestamp>, FactStoreError> {
    match row.get::<_, Option<OffsetDateTime>>(column) {
        Some(value) => Ok(Some(timestamp_from_offset(value)?)),
        None => Ok(None),
    }
}

// -- enumerations ----------------------------------------------------------

pub(super) fn required_scope(
    scope: Option<&v1::ExecutionAccountScope>,
) -> Result<&v1::ExecutionAccountScope, FactStoreError> {
    scope.ok_or_else(|| invalid("the request carries no account scope"))
}

pub(super) fn required_instrument(
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<&v1::InstrumentIdentity, FactStoreError> {
    instrument.ok_or_else(|| invalid("the request carries no instrument"))
}

pub(super) fn required_account(
    scope: &v1::ExecutionAccountScope,
) -> Result<&v1::AccountIdentity, FactStoreError> {
    required_account_identity(scope.account.as_ref())
}

pub(super) fn required_account_identity(
    account: Option<&v1::AccountIdentity>,
) -> Result<&v1::AccountIdentity, FactStoreError> {
    account.ok_or_else(|| invalid("the request carries no account"))
}

pub(super) fn required_instrument_venue(
    instrument: &v1::InstrumentIdentity,
) -> Result<v1::ExiVenue, FactStoreError> {
    venue_from_value(instrument.venue)
}

pub(super) fn required_account_venue(
    account: &v1::AccountIdentity,
) -> Result<v1::ExiVenue, FactStoreError> {
    venue_from_value(account.venue)
}

pub(super) fn venue_from_value(venue: i32) -> Result<v1::ExiVenue, FactStoreError> {
    v1::ExiVenue::try_from(venue)
        .ok()
        .filter(|venue| *venue != v1::ExiVenue::Unspecified)
        .ok_or_else(|| invalid("the scope carries no venue"))
}

pub(super) fn required_market(
    instrument: &v1::InstrumentIdentity,
) -> Result<v1::MarketType, FactStoreError> {
    v1::MarketType::try_from(instrument.market_type)
        .ok()
        .filter(|market| *market != v1::MarketType::Unspecified)
        .ok_or_else(|| invalid("the instrument carries no market type"))
}

pub(super) fn wallet_label(wallet: i32) -> Result<&'static str, FactStoreError> {
    let wallet = v1::WalletKind::try_from(wallet)
        .ok()
        .filter(|wallet| *wallet != v1::WalletKind::Unspecified)
        .ok_or_else(|| invalid("the account scope carries no wallet"))?;
    Ok(match wallet {
        v1::WalletKind::Spot => "spot",
        v1::WalletKind::Futures => "futures",
        v1::WalletKind::CrossMargin => "cross_margin",
        v1::WalletKind::Unified => "unified",
        v1::WalletKind::Funding => "funding",
        v1::WalletKind::Unspecified => unreachable!("unspecified wallet was refused above"),
    })
}

pub(super) fn wallet_from_label(label: &str) -> Result<v1::WalletKind, FactStoreError> {
    Ok(match label {
        "spot" => v1::WalletKind::Spot,
        "futures" => v1::WalletKind::Futures,
        "cross_margin" => v1::WalletKind::CrossMargin,
        "unified" => v1::WalletKind::Unified,
        "funding" => v1::WalletKind::Funding,
        other => return Err(invalid(format!("stored wallet {other} is unknown"))),
    })
}

pub(super) fn market_type_from_label(label: &str) -> Result<v1::MarketType, FactStoreError> {
    parse_market_name(label)
        .ok_or_else(|| invalid(format!("stored market type {label} is unknown")))
}

pub(super) fn venue_from_label(label: &str) -> Result<v1::ExiVenue, FactStoreError> {
    parse_venue_name(label).ok_or_else(|| invalid(format!("stored venue {label} is unknown")))
}

pub(super) fn order_state_name(state: v1::OrderState) -> Result<&'static str, FactStoreError> {
    match state {
        v1::OrderState::Live => Ok("LIVE"),
        v1::OrderState::Terminal => Ok("TERMINAL"),
        v1::OrderState::Unspecified => Err(invalid("order state is unspecified")),
    }
}

pub(super) fn known_order_state(value: i32) -> Result<v1::OrderState, FactStoreError> {
    v1::OrderState::try_from(value)
        .ok()
        .filter(|state| *state != v1::OrderState::Unspecified)
        .ok_or_else(|| invalid("order record carries no stored order state"))
}

pub(super) fn order_state_from_name(name: &str) -> Result<v1::OrderState, FactStoreError> {
    Ok(match name {
        "LIVE" => v1::OrderState::Live,
        "TERMINAL" => v1::OrderState::Terminal,
        other => return Err(invalid(format!("stored order state {other} is unknown"))),
    })
}

pub(super) fn terminal_reason_name(
    reason: v1::TerminalOrderReason,
) -> Result<&'static str, FactStoreError> {
    match reason {
        v1::TerminalOrderReason::Filled => Ok("FILLED"),
        v1::TerminalOrderReason::Canceled => Ok("CANCELED"),
        v1::TerminalOrderReason::Rejected => Ok("REJECTED"),
        v1::TerminalOrderReason::Expired => Ok("EXPIRED"),
        v1::TerminalOrderReason::Unspecified => Err(invalid("terminal reason is unspecified")),
    }
}

pub(super) fn known_terminal_reason(value: i32) -> Result<v1::TerminalOrderReason, FactStoreError> {
    v1::TerminalOrderReason::try_from(value)
        .ok()
        .filter(|reason| *reason != v1::TerminalOrderReason::Unspecified)
        .ok_or_else(|| invalid("order record carries an unknown terminal reason"))
}

pub(super) fn terminal_reason_from_name(
    name: &str,
) -> Result<v1::TerminalOrderReason, FactStoreError> {
    Ok(match name {
        "FILLED" => v1::TerminalOrderReason::Filled,
        "CANCELED" => v1::TerminalOrderReason::Canceled,
        "REJECTED" => v1::TerminalOrderReason::Rejected,
        "EXPIRED" => v1::TerminalOrderReason::Expired,
        other => {
            return Err(invalid(format!(
                "stored terminal reason {other} is unknown"
            )));
        }
    })
}

pub(super) fn order_side_name(side: v1::OrderSide) -> Result<&'static str, FactStoreError> {
    Ok(match side {
        v1::OrderSide::Buy => "BUY",
        v1::OrderSide::Sell => "SELL",
        v1::OrderSide::Unspecified => return Err(invalid("order side is unspecified")),
    })
}

pub(super) fn order_side_from_name(name: &str) -> Result<v1::OrderSide, FactStoreError> {
    Ok(match name {
        "BUY" => v1::OrderSide::Buy,
        "SELL" => v1::OrderSide::Sell,
        other => return Err(invalid(format!("stored order side {other} is unknown"))),
    })
}

pub(super) fn order_type_name(order_type: v1::OrderType) -> Result<&'static str, FactStoreError> {
    Ok(match order_type {
        v1::OrderType::Limit => "LIMIT",
        v1::OrderType::Market => "MARKET",
        v1::OrderType::OptimalLimitIoc => "OPTIMAL_LIMIT_IOC",
        v1::OrderType::Unspecified => return Err(invalid("order type is unspecified")),
    })
}

pub(super) fn order_type_from_name(name: &str) -> Result<v1::OrderType, FactStoreError> {
    Ok(match name {
        "LIMIT" => v1::OrderType::Limit,
        "MARKET" => v1::OrderType::Market,
        "OPTIMAL_LIMIT_IOC" => v1::OrderType::OptimalLimitIoc,
        other => return Err(invalid(format!("stored order type {other} is unknown"))),
    })
}

pub(super) fn position_side_name(side: v1::PositionSide) -> Result<&'static str, FactStoreError> {
    Ok(match side {
        v1::PositionSide::OneWay => "ONE_WAY",
        v1::PositionSide::Long => "LONG",
        v1::PositionSide::Short => "SHORT",
        v1::PositionSide::Unspecified => return Err(invalid("position side is unspecified")),
    })
}

pub(super) fn position_side_from_name(name: &str) -> Result<v1::PositionSide, FactStoreError> {
    Ok(match name {
        "ONE_WAY" => v1::PositionSide::OneWay,
        "LONG" => v1::PositionSide::Long,
        "SHORT" => v1::PositionSide::Short,
        other => return Err(invalid(format!("stored position side {other} is unknown"))),
    })
}

pub(super) fn known_order_side(value: i32) -> Result<v1::OrderSide, FactStoreError> {
    v1::OrderSide::try_from(value)
        .ok()
        .filter(|side| *side != v1::OrderSide::Unspecified)
        .ok_or_else(|| invalid("order side is unspecified"))
}

pub(super) fn optional_order_side(
    row: &Row,
    column: &str,
) -> Result<Option<v1::OrderSide>, FactStoreError> {
    match row.get::<_, Option<String>>(column) {
        Some(name) => Ok(Some(order_side_from_name(&name)?)),
        None => Ok(None),
    }
}

pub(super) fn optional_order_type(
    row: &Row,
    column: &str,
) -> Result<Option<v1::OrderType>, FactStoreError> {
    match row.get::<_, Option<String>>(column) {
        Some(name) => Ok(Some(order_type_from_name(&name)?)),
        None => Ok(None),
    }
}

/// The stored label of a value's origin. An origin read from a row written
/// before origins were recorded stays unrecorded, so it is stored as NULL.
pub(super) fn value_origin_name(origin: i32) -> Result<Option<&'static str>, FactStoreError> {
    match v1::ValueOrigin::try_from(origin) {
        Ok(v1::ValueOrigin::Venue) => Ok(Some("VENUE")),
        Ok(v1::ValueOrigin::Derived) => Ok(Some("DERIVED")),
        Ok(v1::ValueOrigin::Unrecorded) => Ok(None),
        Ok(v1::ValueOrigin::Unspecified) | Err(_) => Err(invalid(format!(
            "value origin {origin} is not a known origin"
        ))),
    }
}

/// The origin a row recorded, or `None` for a row written before origins were
/// recorded.
pub(super) fn recorded_value_origin(
    row: &Row,
    column: &str,
) -> Result<Option<v1::ValueOrigin>, FactStoreError> {
    match row.get::<_, Option<String>>(column).as_deref() {
        None => Ok(None),
        Some("VENUE") => Ok(Some(v1::ValueOrigin::Venue)),
        Some("DERIVED") => Ok(Some(v1::ValueOrigin::Derived)),
        Some(other) => Err(invalid(format!("stored {column} {other} is not an origin"))),
    }
}

pub(super) fn optional_position_side(
    row: &Row,
    column: &str,
) -> Result<Option<v1::PositionSide>, FactStoreError> {
    match row.get::<_, Option<String>>(column) {
        Some(name) => Ok(Some(position_side_from_name(&name)?)),
        None => Ok(None),
    }
}

/// The margin mode a stored order row records, or `None` for a row that records
/// none — which only a row written before the column existed does. The contract
/// names both directions, so a stored token is resolved through the same
/// generated mapping that wrote it.
pub(super) fn optional_margin_mode(
    row: &Row,
    column: &str,
) -> Result<Option<v1::MarginMode>, FactStoreError> {
    match row.get::<_, Option<String>>(column) {
        Some(name) => Ok(Some(v1::MarginMode::from_str_name(&name).ok_or_else(
            || invalid(format!("stored margin mode {name} is unknown")),
        )?)),
        None => Ok(None),
    }
}

/// The margin side effect a stored order row records, read exactly as the
/// margin mode is.
pub(super) fn optional_margin_side_effect(
    row: &Row,
    column: &str,
) -> Result<Option<v1::MarginSideEffect>, FactStoreError> {
    match row.get::<_, Option<String>>(column) {
        Some(name) => Ok(Some(
            v1::MarginSideEffect::from_str_name(&name)
                .ok_or_else(|| invalid(format!("stored margin side effect {name} is unknown")))?,
        )),
        None => Ok(None),
    }
}

pub(super) fn optional_side_name(
    value: Option<i32>,
) -> Result<Option<&'static str>, FactStoreError> {
    value
        .map(|value| order_side_name(known_order_side(value)?))
        .transpose()
}

pub(super) fn optional_order_type_name(
    value: Option<i32>,
) -> Result<Option<&'static str>, FactStoreError> {
    value
        .map(|value| {
            let order_type = v1::OrderType::try_from(value)
                .ok()
                .filter(|order_type| *order_type != v1::OrderType::Unspecified)
                .ok_or_else(|| invalid("order type is unspecified"))?;
            order_type_name(order_type)
        })
        .transpose()
}

pub(super) fn optional_position_side_name(
    value: Option<i32>,
) -> Result<Option<&'static str>, FactStoreError> {
    value
        .map(|value| {
            let side = v1::PositionSide::try_from(value)
                .ok()
                .filter(|side| *side != v1::PositionSide::Unspecified)
                .ok_or_else(|| invalid("position side is unspecified"))?;
            position_side_name(side)
        })
        .transpose()
}

pub(super) fn order_execution_constraint_name(constraint: i32) -> Result<String, FactStoreError> {
    let constraint = v1::OrderExecutionConstraint::try_from(constraint)
        .ok()
        .filter(|constraint| *constraint != v1::OrderExecutionConstraint::Unspecified)
        .ok_or_else(|| invalid("order execution constraint is unspecified"))?;
    Ok(match constraint {
        v1::OrderExecutionConstraint::Gtc => "GTC",
        v1::OrderExecutionConstraint::Ioc => "IOC",
        v1::OrderExecutionConstraint::Fok => "FOK",
        v1::OrderExecutionConstraint::PostOnly => "POST_ONLY",
        v1::OrderExecutionConstraint::Rpi => "RPI",
        v1::OrderExecutionConstraint::Gtd => "GTD",
        v1::OrderExecutionConstraint::Unspecified => unreachable!("refused above"),
    }
    .to_owned())
}

pub(super) fn order_execution_constraint_from_name(
    name: &str,
) -> Result<v1::OrderExecutionConstraint, FactStoreError> {
    Ok(match name {
        "GTC" => v1::OrderExecutionConstraint::Gtc,
        "IOC" => v1::OrderExecutionConstraint::Ioc,
        "FOK" => v1::OrderExecutionConstraint::Fok,
        "POST_ONLY" => v1::OrderExecutionConstraint::PostOnly,
        "RPI" => v1::OrderExecutionConstraint::Rpi,
        "GTD" => v1::OrderExecutionConstraint::Gtd,
        other => {
            return Err(invalid(format!(
                "stored execution constraint {other} is unknown"
            )));
        }
    })
}

/// The `OrderSize` a caller supplied, as the canonical decimal string the
/// schema stores. The stored column has no variant discriminator; see
/// `FactStore::order_record` for how the variant is recovered.
/// The stored size text and the variant it is denominated in.
pub(super) fn request_size_text(
    size: &v1::OrderSize,
) -> Result<(String, &'static str), FactStoreError> {
    match size.size.as_ref() {
        Some(v1::order_size::Size::BaseQuantity(value)) => Ok((decimal_text(value)?, "BASE")),
        Some(v1::order_size::Size::QuoteQuantity(value)) => Ok((decimal_text(value)?, "QUOTE")),
        None => Err(invalid("order size carries no size")),
    }
}

pub(super) fn known_transfer_status(value: i32) -> Result<v1::TransferStatus, FactStoreError> {
    v1::TransferStatus::try_from(value)
        .ok()
        .filter(|status| *status != v1::TransferStatus::Unspecified)
        .ok_or_else(|| invalid("transfer status is unspecified"))
}

pub(super) fn transfer_status_name(status: v1::TransferStatus) -> &'static str {
    match status {
        v1::TransferStatus::Pending => "PENDING",
        v1::TransferStatus::Completed => "COMPLETED",
        v1::TransferStatus::Failed => "FAILED",
        v1::TransferStatus::Unspecified => "PENDING",
    }
}

pub(super) fn transfer_status_from_name(name: &str) -> Result<v1::TransferStatus, FactStoreError> {
    Ok(match name {
        "PENDING" => v1::TransferStatus::Pending,
        "COMPLETED" => v1::TransferStatus::Completed,
        "FAILED" => v1::TransferStatus::Failed,
        other => {
            return Err(invalid(format!(
                "stored transfer status {other} is unknown"
            )));
        }
    })
}

pub(super) fn known_loan_action(value: i32) -> Result<v1::LoanAction, FactStoreError> {
    v1::LoanAction::try_from(value)
        .ok()
        .filter(|action| *action != v1::LoanAction::Unspecified)
        .ok_or_else(|| invalid("loan action is unspecified"))
}

pub(super) fn loan_action_name(action: v1::LoanAction) -> String {
    match action {
        v1::LoanAction::Borrow => "BORROW",
        v1::LoanAction::Repay => "REPAY",
        v1::LoanAction::Unspecified => "BORROW",
    }
    .to_owned()
}

pub(super) fn known_external_transfer_kind(
    value: i32,
) -> Result<v1::ExternalTransferKind, FactStoreError> {
    v1::ExternalTransferKind::try_from(value)
        .ok()
        .filter(|kind| *kind != v1::ExternalTransferKind::Unspecified)
        .ok_or_else(|| invalid("external transfer kind is unspecified"))
}

pub(super) fn external_transfer_kind_name(kind: v1::ExternalTransferKind) -> &'static str {
    match kind {
        v1::ExternalTransferKind::Deposit => "DEPOSIT",
        v1::ExternalTransferKind::Withdrawal => "WITHDRAWAL",
        v1::ExternalTransferKind::Unspecified => "DEPOSIT",
    }
}

pub(super) fn known_external_transfer_status(
    value: i32,
) -> Result<v1::ExternalTransferStatus, FactStoreError> {
    v1::ExternalTransferStatus::try_from(value)
        .ok()
        .filter(|status| *status != v1::ExternalTransferStatus::Unspecified)
        .ok_or_else(|| invalid("external transfer status is unspecified"))
}

pub(super) fn external_transfer_status_name(status: v1::ExternalTransferStatus) -> &'static str {
    match status {
        v1::ExternalTransferStatus::Pending => "PENDING",
        v1::ExternalTransferStatus::Completed => "COMPLETED",
        v1::ExternalTransferStatus::Failed => "FAILED",
        v1::ExternalTransferStatus::Canceled => "CANCELED",
        v1::ExternalTransferStatus::Unspecified => "UNSPECIFIED",
    }
}

// -- exact decimals --------------------------------------------------------

/// The canonical decimal string of one wire value: the exact digits the value
/// carries, at the scale it was written with. No float ever sees it.
pub(super) fn decimal_text(value: &v1::ExactDecimal) -> Result<String, FactStoreError> {
    let unscaled = unscaled_integer(&value.unscaled)?;
    let (unscaled, scale) = if value.scale < 0 {
        let exponent = value
            .scale
            .checked_neg()
            .and_then(|exponent| u32::try_from(exponent).ok())
            .and_then(|exponent| 10_i128.checked_pow(exponent))
            .ok_or_else(|| invalid("a decimal exponent is too wide to render exactly"))?;
        (
            unscaled
                .checked_mul(exponent)
                .ok_or_else(|| invalid("a decimal magnitude is too wide to render exactly"))?,
            0,
        )
    } else {
        (unscaled, value.scale)
    };
    let digits = unscaled.unsigned_abs().to_string();
    let sign = if unscaled < 0 { "-" } else { "" };
    let scale = usize::try_from(scale)
        .map_err(|_| invalid("a decimal scale is too wide to render exactly"))?;
    if scale == 0 {
        return Ok(format!("{sign}{digits}"));
    }
    if digits.len() > scale {
        let split = digits.len() - scale;
        Ok(format!("{sign}{}.{}", &digits[..split], &digits[split..]))
    } else {
        Ok(format!(
            "{sign}0.{}{digits}",
            "0".repeat(scale - digits.len())
        ))
    }
}

/// The big-endian two's-complement integer this byte string carries, sign
/// extended into the full width. No arithmetic, so no width can overflow.
pub(super) fn unscaled_integer(bytes: &[u8]) -> Result<i128, FactStoreError> {
    if bytes.is_empty() || bytes.len() > 16 {
        return Err(invalid("a decimal significand is empty or too wide"));
    }
    let fill = if bytes[0] & 0x80 == 0 { 0x00 } else { 0xff };
    let mut wide = [fill; 16];
    wide[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(wide))
}

/// Whether a stored decimal string and a wire value are the same exact value.
pub(super) fn decimal_values_agree(
    stored: &str,
    incoming: &v1::ExactDecimal,
) -> Result<bool, FactStoreError> {
    let token = exi_syntax::decimal::lex_financial_decimal_token(stored.as_bytes())
        .map_err(|error| invalid(format!("a stored decimal could not be read: {error}")))?;
    let incoming_unscaled = unscaled_integer(&incoming.unscaled)?;
    Ok(
        match align_decimal(
            token.unscaled,
            token.scale,
            incoming_unscaled,
            incoming.scale,
        )? {
            Some((left, right)) => left == right,
            None => false,
        },
    )
}

pub(super) fn align_decimal(
    left: i128,
    left_scale: i32,
    right: i128,
    right_scale: i32,
) -> Result<Option<(i128, i128)>, FactStoreError> {
    if left_scale == right_scale {
        return Ok(Some((left, right)));
    }
    let (smaller, larger, factor) = if left_scale > right_scale {
        (right, left, left_scale - right_scale)
    } else {
        (left, right, right_scale - left_scale)
    };
    let factor = u32::try_from(factor)
        .ok()
        .and_then(|factor| 10_i128.checked_pow(factor))
        .ok_or_else(|| invalid("a decimal scale difference is too wide to compare exactly"))?;
    if larger % factor != 0 {
        return Ok(None);
    }
    Ok(Some((smaller * factor, larger)))
}

/// Exact addition over wire decimals, used to derive an order's executed
/// quantity from its own execution facts.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct ExactSum {
    pub(super) total: i128,
    pub(super) scale: Option<i32>,
}

impl ExactSum {
    pub(super) fn add(&mut self, value: &v1::ExactDecimal) -> Result<(), FactStoreError> {
        let unscaled = unscaled_integer(&value.unscaled)?;
        match self.scale {
            None => {
                self.total = unscaled;
                self.scale = Some(value.scale);
            }
            Some(scale) if scale == value.scale => {
                self.total = self.total.checked_add(unscaled).ok_or_else(|| {
                    invalid("a derived execution total is too wide to hold exactly")
                })?;
            }
            Some(scale) if scale > value.scale => {
                let factor = scale_difference_factor(scale, value.scale)?;
                self.total = self
                    .total
                    .checked_add(unscaled.checked_mul(factor).ok_or_else(|| {
                        invalid("a derived execution total is too wide to hold exactly")
                    })?)
                    .ok_or_else(|| {
                        invalid("a derived execution total is too wide to hold exactly")
                    })?;
            }
            Some(scale) => {
                let factor = scale_difference_factor(value.scale, scale)?;
                self.total = self
                    .total
                    .checked_mul(factor)
                    .ok_or_else(|| {
                        invalid("a derived execution total is too wide to hold exactly")
                    })?
                    .checked_add(unscaled)
                    .ok_or_else(|| {
                        invalid("a derived execution total is too wide to hold exactly")
                    })?;
                self.scale = Some(value.scale);
            }
        }
        Ok(())
    }

    pub(super) fn into_exact_decimal(self) -> Result<v1::ExactDecimal, FactStoreError> {
        let scale = self.scale.unwrap_or(0);
        Ok(v1::ExactDecimal {
            unscaled: unscaled_bytes(self.total),
            scale,
        })
    }
}

pub(super) fn scale_difference_factor(high: i32, low: i32) -> Result<i128, FactStoreError> {
    u32::try_from(high - low)
        .ok()
        .and_then(|exponent| 10_i128.checked_pow(exponent))
        .ok_or_else(|| invalid("a derived execution scale difference is too wide to hold exactly"))
}

/// The minimal big-endian two's-complement encoding of one integer, matching
/// the contract's own encoder.
pub(super) fn unscaled_bytes(value: i128) -> Vec<u8> {
    let full = value.to_be_bytes();
    let mut start = 0;
    while start < full.len() - 1 {
        let redundant_positive = full[start] == 0 && full[start + 1] & 0x80 == 0;
        let redundant_negative = full[start] == 0xff && full[start + 1] & 0x80 != 0;
        if !redundant_positive && !redundant_negative {
            break;
        }
        start += 1;
    }
    full[start..].to_vec()
}

// -- timestamps ------------------------------------------------------------

pub(super) fn to_offset_date_time(
    timestamp: &v1::Timestamp,
) -> Result<OffsetDateTime, FactStoreError> {
    let nanos = match v1::TimeUnit::try_from(timestamp.unit) {
        Ok(v1::TimeUnit::Nanoseconds) => i128::from(timestamp.epoch_value),
        Ok(v1::TimeUnit::Microseconds) => i128::from(timestamp.epoch_value) * 1_000,
        Ok(v1::TimeUnit::Milliseconds) => i128::from(timestamp.epoch_value) * 1_000_000,
        Ok(v1::TimeUnit::Seconds) => i128::from(timestamp.epoch_value) * 1_000_000_000,
        _ => return Err(invalid("a timestamp carries no known unit")),
    };
    OffsetDateTime::from_unix_timestamp_nanos(nanos)
        .map_err(|_| invalid("a timestamp is outside the storable range"))
}

pub(super) fn timestamp_from_offset(
    value: OffsetDateTime,
) -> Result<v1::Timestamp, FactStoreError> {
    let micros = value.unix_timestamp_nanos() / 1_000;
    Ok(v1::Timestamp {
        epoch_value: i64::try_from(micros)
            .map_err(|_| invalid("a stored timestamp is outside the representable range"))?,
        unit: v1::TimeUnit::Microseconds as i32,
        kind: v1::TimestampKind::Producer as i32,
    })
}

pub(super) fn timestamp_with_kind(
    timestamp: &v1::Timestamp,
    kind: v1::TimestampKind,
) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: timestamp.epoch_value,
        unit: timestamp.unit,
        kind: kind as i32,
    }
}

pub(crate) fn timestamp_instant(
    timestamp: Option<&v1::Timestamp>,
) -> Result<Option<i128>, FactStoreError> {
    timestamp
        .map(to_offset_date_time)
        .transpose()
        .map(|value| value.map(|value| value.unix_timestamp_nanos()))
}
