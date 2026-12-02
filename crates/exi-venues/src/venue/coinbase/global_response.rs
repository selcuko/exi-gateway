use std::cmp::Ordering;

use exi_contract::{v1, ValidateContract};

use crate::namespaces::Namespaces;
use crate::venue::{
    compare_venue_decimals, multiply_venue_decimals, negate_venue_decimal, parse_venue_decimal,
    RawObject,
};

use super::{
    catalog,
    protocol::{self, ProtocolError},
    response,
};

pub fn result(body: &[u8]) -> Result<RawObject, ProtocolError> {
    let envelope: RawObject = protocol::decode(body)?;
    protocol::read(&envelope, "result")
}

pub fn check_account(row: &RawObject, uid: &str) -> Result<(), ProtocolError> {
    if protocol::optional::<bool>(row, "isolated")? == Some(true) {
        return Err(ProtocolError::Malformed(
            "isolated subaccount is outside the selected account scope",
        ));
    }
    if row.contains_key("user_id") && protocol::integer(row, "user_id")?.to_string() != uid {
        return Err(ProtocolError::Malformed("global row names another account"));
    }
    Ok(())
}

pub fn amount(
    row: &RawObject,
    instrument: &catalog::Instrument,
) -> Result<v1::ExactDecimal, ProtocolError> {
    let amount = protocol::decimal(row, "amount")?;
    if let Some(contracts) = protocol::optional_decimal(row, "contracts")? {
        let factor = instrument
            .contract_size
            .as_ref()
            .ok_or(ProtocolError::Missing("contract_size"))?;
        if compare_venue_decimals(&amount, &multiply_venue_decimals(&contracts, factor)?)?
            != Ordering::Equal
        {
            return Err(ProtocolError::Malformed("linear amount/contracts disagree"));
        }
    }
    Ok(amount)
}

pub fn order(
    row: &RawObject,
    scope: &v1::ExecutionAccountScope,
    uid: &str,
    observed_ms: i64,
    namespaces: &Namespaces,
) -> Result<v1::OrderRecord, ProtocolError> {
    check_account(row, uid)?;
    if protocol::optional::<bool>(row, "quote")? == Some(true) {
        return Err(ProtocolError::Malformed(
            "mass quote is not an ordinary order",
        ));
    }
    let instrument = catalog::by_native(
        v1::MarketType::Futures,
        &protocol::read::<String>(row, "instrument_name")?,
    )?;
    let status: String = protocol::read(row, "order_state")?;
    let terminal = match status.as_str() {
        "open" | "untriggered" => None,
        "filled" => Some(v1::TerminalOrderReason::Filled),
        "cancelled" => Some(v1::TerminalOrderReason::Canceled),
        "rejected" => Some(v1::TerminalOrderReason::Rejected),
        _ => return Err(ProtocolError::Malformed("global order state")),
    };
    let updated = protocol::timestamp_ms(
        protocol::integer(row, "last_update_timestamp")?,
        v1::TimestampKind::SourceEvent,
    );
    let label = protocol::optional::<String>(row, "label")?.filter(|label| !label.is_empty());
    let native_type: String = protocol::read(row, "order_type")?;
    let order_type = match native_type.as_str() {
        "limit" => Some(v1::OrderType::Limit),
        "market" => Some(v1::OrderType::Market),
        _ => None,
    };
    let size = amount(row, &instrument)?;
    let post_only = protocol::optional::<bool>(row, "post_only")?;
    let time_in_force: Option<String> = protocol::optional(row, "time_in_force")?;
    let constraint = if post_only == Some(true) {
        Some(v1::OrderExecutionConstraint::PostOnly)
    } else {
        match time_in_force.as_deref() {
            Some("good_til_cancelled") => Some(v1::OrderExecutionConstraint::Gtc),
            Some("immediate_or_cancel") => Some(v1::OrderExecutionConstraint::Ioc),
            Some("fill_or_kill") => Some(v1::OrderExecutionConstraint::Fok),
            _ => None,
        }
    };
    let filled = protocol::optional_decimal(row, "filled_amount")?;
    let record = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.identity()),
            client_order_id: label.clone(),
            exchange_order_id: Some(protocol::read(row, "order_id")?),
        }),
        state: if terminal.is_some() {
            v1::OrderState::Terminal
        } else {
            v1::OrderState::Live
        } as i32,
        terminal_reason: terminal.map(|reason| reason as i32),
        terminal_at: terminal.map(|_| updated.clone()),
        venue_status: Some(status),
        source_time: Some(updated),
        observed_at: Some(response::observed(observed_ms)),
        venue_cumulative_filled_quantity: filled.clone(),
        executed_quantity: filled,
        // An average price can be rounded; it cannot supply exact quote economics.
        cumulative_quote_quantity: None,
        namespace: label
            .as_deref()
            .map(|label| namespaces.owner(v1::ExiVenue::Coinbase as i32, label)),
        side: Some(response::side(&protocol::read::<String>(row, "direction")?)? as i32),
        order_type: order_type.map(|kind| kind as i32),
        original_size: order_type.map(|_| v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(size)),
        }),
        price: if order_type == Some(v1::OrderType::Limit) {
            Some(protocol::decimal(row, "price")?)
        } else {
            None
        },
        execution_constraint: if order_type == Some(v1::OrderType::Limit) {
            constraint.map(|constraint| constraint as i32)
        } else {
            None
        },
        position_side: Some(v1::PositionSide::OneWay as i32),
        position_side_origin: Some(v1::ValueOrigin::Derived as i32),
        reduce_only: protocol::optional(row, "reduce_only")?,
        ..Default::default()
    };
    record.validate_contract()?;
    Ok(record)
}

pub fn fill(
    row: &RawObject,
    uid: &str,
    namespaces: &Namespaces,
) -> Result<v1::FillRecord, ProtocolError> {
    check_account(row, uid)?;
    let instrument = catalog::by_native(
        v1::MarketType::Futures,
        &protocol::read::<String>(row, "instrument_name")?,
    )?;
    let quantity = amount(row, &instrument)?;
    let price = protocol::decimal(row, "price")?;
    let liquidity: String = protocol::read(row, "liquidity")?;
    let is_maker = match liquidity.as_str() {
        "M" => true,
        "T" => false,
        _ => return Err(ProtocolError::Malformed("global fill liquidity")),
    };
    let taker_side = response::side(&protocol::read::<String>(row, "direction")?)?;
    let side = if is_maker {
        match taker_side {
            v1::OrderSide::Buy => v1::OrderSide::Sell,
            v1::OrderSide::Sell => v1::OrderSide::Buy,
            _ => unreachable!(),
        }
    } else {
        taker_side
    };
    let label = protocol::optional::<String>(row, "label")?.unwrap_or_default();
    let fee = protocol::decimal(row, "fee")?;
    let asset: String = protocol::read(row, "fee_currency")?;
    let zero = parse_venue_decimal(b"0")?;
    let (commission, rebate, rebate_asset) =
        if compare_venue_decimals(&fee, &zero)? == Ordering::Less {
            (zero, Some(negate_venue_decimal(&fee)?), Some(asset.clone()))
        } else {
            (fee, None, None)
        };
    let record = v1::FillRecord {
        instrument: Some(instrument.identity()),
        client_order_id: label.clone(),
        exchange_order_id: protocol::read(row, "order_id")?,
        trade_id: protocol::read(row, "trade_id")?,
        side: side as i32,
        quote_quantity: Some(multiply_venue_decimals(&price, &quantity)?),
        quote_quantity_origin: v1::ValueOrigin::Derived as i32,
        price: Some(price),
        quantity: Some(quantity),
        commission: Some(commission),
        commission_asset: asset,
        is_maker: Some(is_maker),
        is_maker_origin: Some(v1::ValueOrigin::Venue as i32),
        transact_time: Some(protocol::timestamp_ms(
            protocol::integer(row, "timestamp")?,
            v1::TimestampKind::SourceTransaction,
        )),
        rebate,
        rebate_asset,
        realized_pnl: protocol::optional_decimal(row, "profit_loss")?,
        realized_pnl_asset: if protocol::optional_decimal(row, "profit_loss")?.is_some() {
            instrument.settlement.clone()
        } else {
            None
        },
        namespace: Some(namespaces.owner(v1::ExiVenue::Coinbase as i32, &label)),
        native_execution_type: None,
        forced_cause: None,
        position_side: None,
    };
    record.validate_contract()?;
    Ok(record)
}

pub fn returned_fills(
    result: &RawObject,
    uid: &str,
    order: &v1::OrderRecord,
    namespaces: &Namespaces,
) -> Result<(Vec<v1::FillRecord>, Vec<v1::RowRefusal>), ProtocolError> {
    let rows: Vec<RawObject> = protocol::read(result, "trades")?;
    let mut fills = Vec::new();
    let mut refused = Vec::new();
    for row in rows {
        match fill(&row, uid, namespaces) {
            Ok(mut fill) => {
                if fill.instrument
                    != order
                        .order
                        .as_ref()
                        .and_then(|reference| reference.instrument.clone())
                    || order
                        .order
                        .as_ref()
                        .and_then(|reference| reference.exchange_order_id.as_deref())
                        != Some(&fill.exchange_order_id)
                    || order.side.is_some_and(|side| side != fill.side)
                {
                    refused.push(crate::venue::dispatch::row_refusal(
                        fill.trade_id.clone(),
                        "mutation fill does not match its native order identity/side",
                    ));
                    continue;
                }
                if let Some(reference) = &order.order {
                    if reference.exchange_order_id.as_deref() == Some(&fill.exchange_order_id)
                        && fill.client_order_id.is_empty()
                    {
                        if let Some(label) = &reference.client_order_id {
                            fill.client_order_id.clone_from(label);
                            fill.namespace.clone_from(&order.namespace);
                        }
                    }
                }
                fills.push(fill);
            }
            Err(error) => refused.push(crate::venue::dispatch::row_refusal_for(
                "mutation fill".to_owned(),
                &error,
            )),
        }
    }
    Ok((fills, refused))
}

pub fn balance(row: &RawObject) -> Result<v1::BalanceRecord, ProtocolError> {
    let currency: String = protocol::read(row, "currency")?;
    let segregated = protocol::optional::<bool>(row, "cross_collateral_enabled")? == Some(false);
    let record = v1::BalanceRecord {
        asset: currency.to_ascii_uppercase(),
        balance: Some(v1::balance_record::Balance::Futures(v1::FuturesBalance {
            wallet_balance: protocol::optional_decimal(row, "balance")?,
            available_balance: if segregated {
                protocol::optional_decimal(row, "available_funds")?
            } else {
                None
            },
            margin_balance: if segregated {
                protocol::optional_decimal(row, "margin_balance")?
            } else {
                None
            },
            unrealized_profit: protocol::optional_decimal(row, "session_upl")?,
        })),
        freshness: None,
    };
    record.validate_contract()?;
    Ok(record)
}

pub fn position(
    row: &RawObject,
    uid: &str,
    _observed_ms: i64,
) -> Result<v1::PositionRecord, ProtocolError> {
    check_account(row, uid)?;
    let instrument = catalog::by_native(
        v1::MarketType::Futures,
        &protocol::read::<String>(row, "instrument_name")?,
    )?;
    let mut quantity = protocol::decimal(row, "size_currency")?;
    let direction: String = protocol::read(row, "direction")?;
    let zero = parse_venue_decimal(b"0")?;
    let sign = compare_venue_decimals(&quantity, &zero)?;
    match (direction.as_str(), sign) {
        ("sell", Ordering::Greater) => quantity = negate_venue_decimal(&quantity)?,
        ("sell", _) | ("buy", Ordering::Greater | Ordering::Equal) | ("zero", Ordering::Equal) => {}
        _ => return Err(ProtocolError::Malformed("position direction/quantity")),
    }
    let mark = protocol::optional_decimal(row, "mark_price")?;
    let notional = mark
        .as_ref()
        .map(|mark| multiply_venue_decimals(&quantity, mark))
        .transpose()?;
    let record = v1::PositionRecord {
        instrument: Some(instrument.identity()),
        position_side: v1::PositionSide::OneWay as i32,
        quantity: Some(quantity),
        entry_price: protocol::optional_decimal(row, "average_price")?,
        mark_price: mark,
        notional_origin: notional.as_ref().map(|_| v1::ValueOrigin::Derived as i32),
        notional,
        unrealized_pnl: protocol::optional_decimal(row, "floating_profit_loss")?,
        leverage: protocol::optional(row, "leverage")?,
        liquidation_price: None,
        leverage_value: protocol::optional_decimal(row, "leverage")?,
        // Main-account positions are cross margin. Isolated subaccounts were refused above.
        margin_mode: Some(v1::MarginMode::Cross as i32),
        update_time: protocol::optional::<i64>(row, "last_update_timestamp")?
            .map(|time| protocol::timestamp_ms(time, v1::TimestampKind::SourceEvent)),
        freshness: None,
    };
    record.validate_contract()?;
    Ok(record)
}

pub fn funding(
    row: &RawObject,
    uid: &str,
) -> Result<Option<v1::FundingIncomeRecord>, ProtocolError> {
    check_account(row, uid)?;
    let Some(income) = protocol::optional_decimal(row, "interest_pl")? else {
        return Ok(None);
    };
    let instrument = catalog::by_native(
        v1::MarketType::Futures,
        &protocol::read::<String>(row, "instrument_name")?,
    )?;
    let record = v1::FundingIncomeRecord {
        instrument: Some(instrument.identity()),
        income_type: protocol::read(row, "type")?,
        income: Some(income),
        asset: protocol::read::<String>(row, "currency")?.to_ascii_uppercase(),
        transact_time: Some(protocol::timestamp_ms(
            protocol::integer(row, "timestamp")?,
            v1::TimestampKind::SourceTransaction,
        )),
        transaction_id: protocol::integer(row, "id")?.to_string(),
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
}
