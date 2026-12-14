use exi_contract::{v1, ValidateContract};

use crate::namespaces::Namespaces;
use crate::venue::RawObject;

use super::catalog;
use super::protocol::{self, ProtocolError};

pub fn observed(now_ms: i64) -> v1::Timestamp {
    protocol::timestamp_ms(now_ms, v1::TimestampKind::Producer)
}

pub fn side(value: &str) -> Result<v1::OrderSide, ProtocolError> {
    match value {
        "BUY" | "buy" => Ok(v1::OrderSide::Buy),
        "SELL" | "sell" => Ok(v1::OrderSide::Sell),
        _ => Err(ProtocolError::Malformed("order side")),
    }
}

pub fn acknowledgement(
    request: &v1::PlaceOrderRequest,
    body: &[u8],
    now_ms: i64,
) -> Result<v1::OrderAcknowledgement, ProtocolError> {
    let envelope: RawObject = protocol::decode(body)?;
    let response: RawObject = protocol::read(&envelope, "success_response")?;
    let native: String = protocol::read(&response, "product_id")?;
    let metadata = catalog::by_native(v1::MarketType::Spot, &native)?;
    if request.instrument.as_ref() != Some(&metadata.identity()) {
        return Err(ProtocolError::Malformed("placement product"));
    }
    let client_id: String = protocol::read(&response, "client_order_id")?;
    if client_id != request.client_order_id {
        return Err(ProtocolError::Malformed("placement client identity"));
    }
    let result = v1::OrderAcknowledgement {
        order: Some(v1::OrderReference {
            account_scope: request.account_scope.clone(),
            instrument: Some(metadata.identity()),
            client_order_id: Some(client_id),
            exchange_order_id: Some(protocol::read(&response, "order_id")?),
        }),
        venue_status: None,
        observed_at: Some(observed(now_ms)),
        source_time: None,
    };
    result.validate_contract()?;
    Ok(result)
}

pub fn order(
    row: &RawObject,
    scope: &v1::ExecutionAccountScope,
    now_ms: i64,
    portfolio: Option<&str>,
    namespaces: &Namespaces,
    instrument: &mut Option<v1::InstrumentIdentity>,
) -> Result<v1::OrderRecord, ProtocolError> {
    let native: String = protocol::read(row, "product_id")?;
    let metadata = catalog::by_native(v1::MarketType::Spot, &native)?;
    *instrument = Some(metadata.identity());
    check_portfolio(row, portfolio)?;
    let client_id: String = protocol::read(row, "client_order_id")?;
    let state: String = protocol::read(row, "status")?;
    let terminal_reason = match state.as_str() {
        "FILLED" => Some(v1::TerminalOrderReason::Filled),
        "CANCELLED" => Some(v1::TerminalOrderReason::Canceled),
        "EXPIRED" => Some(v1::TerminalOrderReason::Expired),
        "FAILED" => Some(v1::TerminalOrderReason::Rejected),
        "OPEN" | "PENDING" | "QUEUED" | "CANCEL_QUEUED" | "EDIT_QUEUED" => None,
        _ => return Err(ProtocolError::Malformed("order state")),
    };
    let fill_time: Option<String> = protocol::optional(row, "last_fill_time")?;
    let terminal_at = if terminal_reason == Some(v1::TerminalOrderReason::Filled) {
        fill_time
            .as_deref()
            .filter(|time| !time.is_empty())
            .map(|time| protocol::rfc3339(time, v1::TimestampKind::SourceEvent))
            .transpose()?
    } else {
        None
    };
    // last_update_time means last fill or creation; it cannot date a cancel,
    // expiry or rejection transition.
    let source_time = if terminal_reason.is_some() {
        terminal_at.clone()
    } else {
        let time: Option<String> = protocol::optional(row, "last_update_time")?;
        time.as_deref()
            .filter(|time| !time.is_empty())
            .map(|time| protocol::rfc3339(time, v1::TimestampKind::SourceEvent))
            .transpose()?
    };
    let configuration: RawObject = protocol::read(row, "order_configuration")?;
    let parsed = common_configuration(&configuration)?;
    let mut result = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(metadata.identity()),
            client_order_id: (!client_id.is_empty()).then_some(client_id.clone()),
            exchange_order_id: Some(protocol::read(row, "order_id")?),
        }),
        executed_quantity: protocol::optional_decimal(row, "filled_size")?,
        cumulative_quote_quantity: protocol::optional_decimal(row, "filled_value")?,
        state: if terminal_reason.is_some() {
            v1::OrderState::Terminal
        } else {
            v1::OrderState::Live
        } as i32,
        terminal_reason: terminal_reason.map(|reason| reason as i32),
        terminal_time_absence: (terminal_reason.is_some() && terminal_at.is_none())
            .then_some(v1::TerminalTimeAbsence::NativeNotProvided as i32),
        terminal_at,
        venue_status: Some(state),
        venue_cumulative_filled_quantity: protocol::optional_decimal(row, "filled_size")?,
        observed_at: Some(observed(now_ms)),
        source_time,
        namespace: (!client_id.is_empty())
            .then(|| namespaces.owner(v1::ExiVenue::Coinbase as i32, &client_id)),
        ..Default::default()
    };
    if result.cumulative_quote_quantity.is_some() {
        result.cumulative_quote_quantity_origin = Some(v1::ValueOrigin::Venue as i32);
    }
    if let Some((order_type, size, price, constraint)) = parsed {
        result.side = Some(side(&protocol::read::<String>(row, "side")?)? as i32);
        result.order_type = Some(order_type as i32);
        result.original_size = Some(size);
        result.price = price;
        result.execution_constraint = constraint.map(|constraint| constraint as i32);
        result.position_side = Some(v1::PositionSide::OneWay as i32);
        result.position_side_origin = Some(v1::ValueOrigin::Derived as i32);
    }
    result.validate_contract()?;
    Ok(result)
}

type CommonConfiguration = (
    v1::OrderType,
    v1::OrderSize,
    Option<v1::ExactDecimal>,
    Option<v1::OrderExecutionConstraint>,
);

fn common_configuration(config: &RawObject) -> Result<Option<CommonConfiguration>, ProtocolError> {
    for (name, order_type, constraint) in [
        ("market_market_ioc", v1::OrderType::Market, None),
        ("market_market_fok", v1::OrderType::Market, None),
        (
            "limit_limit_gtc",
            v1::OrderType::Limit,
            Some(v1::OrderExecutionConstraint::Gtc),
        ),
        (
            "sor_limit_ioc",
            v1::OrderType::Limit,
            Some(v1::OrderExecutionConstraint::Ioc),
        ),
        (
            "limit_limit_fok",
            v1::OrderType::Limit,
            Some(v1::OrderExecutionConstraint::Fok),
        ),
    ] {
        let Some(options) = protocol::optional::<RawObject>(config, name)? else {
            continue;
        };
        let base = protocol::optional_decimal(&options, "base_size")?;
        let quote = protocol::optional_decimal(&options, "quote_size")?;
        let size = match (base, quote) {
            (Some(base), None) => v1::order_size::Size::BaseQuantity(base),
            (None, Some(quote)) if order_type == v1::OrderType::Market => {
                v1::order_size::Size::QuoteQuantity(quote)
            }
            _ => return Err(ProtocolError::Malformed("order configuration size")),
        };
        let post_only: Option<bool> = protocol::optional(&options, "post_only")?;
        return Ok(Some((
            order_type,
            v1::OrderSize { size: Some(size) },
            if order_type == v1::OrderType::Limit {
                Some(protocol::decimal(&options, "limit_price")?)
            } else {
                None
            },
            if post_only == Some(true) {
                Some(v1::OrderExecutionConstraint::PostOnly)
            } else {
                constraint
            },
        )));
    }
    Ok(None)
}

pub fn native_entry(
    row: &RawObject,
    _scope: &v1::ExecutionAccountScope,
    now_ms: i64,
    portfolio: Option<&str>,
    namespaces: &Namespaces,
    refused_instrument: &mut Option<v1::InstrumentIdentity>,
) -> Result<v1::NativeExecutionEntry, ProtocolError> {
    let native: String = protocol::read(row, "product_id")?;
    let metadata = catalog::by_native(v1::MarketType::Spot, &native)?;
    *refused_instrument = Some(metadata.identity());
    check_portfolio(row, portfolio)?;
    let client_id: Option<String> = protocol::optional(row, "client_order_id")?;
    let client_id = client_id.filter(|id| !id.is_empty());
    let trade_time: Option<String> = protocol::optional(row, "trade_time")?;
    let sequence_time: Option<String> = protocol::optional(row, "sequence_timestamp")?;
    let order_side: Option<String> = protocol::optional(row, "side")?;
    let mut components = Vec::new();
    if let Some(detail) = protocol::optional::<RawObject>(row, "commission_detail_total")? {
        for (field, value) in detail {
            if !matches!(value.get(), "null" | "\"\"") {
                components.push(v1::NativeEntryAmount {
                    native_field: format!("commission_detail_total.{field}"),
                    value: Some(protocol::raw_decimal(&value)?),
                    asset: Some(metadata.quote.clone()),
                });
            }
        }
    }
    let result = v1::NativeExecutionEntry {
        components,
        native_account_id: protocol::optional(row, "user_id")?,
        native_portfolio_id: protocol::optional(row, "retail_portfolio_id")?,
        instrument: Some(metadata.identity()),
        entry_id: protocol::read(row, "entry_id")?,
        native_kind: protocol::read(row, "trade_type")?,
        trade_id: protocol::optional(row, "trade_id")?,
        exchange_order_id: protocol::optional(row, "order_id")?,
        namespace: client_id
            .as_deref()
            .map(|id| namespaces.owner(v1::ExiVenue::Coinbase as i32, id)),
        client_order_id: client_id,
        side: order_side
            .as_deref()
            .map(side)
            .transpose()?
            .map(|side| side as i32),
        price: protocol::optional_decimal(row, "price")?,
        size: protocol::optional_decimal(row, "size")?,
        size_in_quote: protocol::optional(row, "size_in_quote")?,
        commission: protocol::optional_decimal(row, "commission")?,
        price_asset: Some(metadata.quote.clone()),
        size_asset: protocol::optional::<bool>(row, "size_in_quote")?.map(|in_quote| {
            if in_quote {
                metadata.quote.clone()
            } else {
                metadata.base.clone()
            }
        }),
        commission_asset: Some(metadata.quote.clone()),
        trade_time: trade_time
            .as_deref()
            .map(|time| protocol::rfc3339(time, v1::TimestampKind::SourceTransaction))
            .transpose()?,
        sequence_time: sequence_time
            .as_deref()
            .map(|time| protocol::rfc3339(time, v1::TimestampKind::SourceTransaction))
            .transpose()?,
        observed_at: Some(observed(now_ms)),
    };
    result.validate_contract()?;
    Ok(result)
}

pub fn fill(
    row: &RawObject,
    portfolio: &str,
    namespaces: &Namespaces,
    refused_instrument: &mut Option<v1::InstrumentIdentity>,
) -> Result<Option<v1::FillRecord>, ProtocolError> {
    check_portfolio(row, Some(portfolio))?;
    if protocol::read::<String>(row, "trade_type")? != "FILL" {
        return Ok(None);
    }
    let instrument = catalog::by_native(
        v1::MarketType::Spot,
        &protocol::read::<String>(row, "product_id")?,
    )?;
    *refused_instrument = Some(instrument.identity());
    let price = protocol::decimal(row, "price")?;
    let size = protocol::decimal(row, "size")?;
    let in_quote: bool = protocol::read(row, "size_in_quote")?;
    let (quantity, quote, origin) = if in_quote {
        (
            crate::venue::divide_venue_decimals_exact(&size, &price)?,
            size,
            v1::ValueOrigin::Venue,
        )
    } else {
        (
            size.clone(),
            crate::venue::multiply_venue_decimals(&price, &size)?,
            v1::ValueOrigin::Derived,
        )
    };
    // Coinbase Markets Trading Rules §1.91 and the App transaction reference
    // state that Advanced Trade commission is charged in the quote asset.
    let fee = protocol::decimal(row, "commission")?;
    let zero = crate::venue::parse_venue_decimal(b"0")?;
    let (commission, rebate, rebate_asset) =
        if crate::venue::compare_venue_decimals(&fee, &zero)? == std::cmp::Ordering::Less {
            (
                zero,
                Some(crate::venue::negate_venue_decimal(&fee)?),
                Some(instrument.quote.clone()),
            )
        } else {
            (fee, None, None)
        };
    let client = protocol::optional::<String>(row, "client_order_id")?.unwrap_or_default();
    let liquidity: Option<String> = protocol::optional(row, "liquidity_indicator")?;
    let is_maker = match liquidity.as_deref() {
        Some("MAKER") => Some(true),
        Some("TAKER") => Some(false),
        Some("UNKNOWN_LIQUIDITY_INDICATOR") | None => None,
        _ => return Err(ProtocolError::Malformed("spot fill liquidity")),
    };
    let record = v1::FillRecord {
        instrument: Some(instrument.identity()),
        client_order_id: client.clone(),
        exchange_order_id: protocol::read(row, "order_id")?,
        trade_id: protocol::read(row, "trade_id")?,
        side: side(&protocol::read::<String>(row, "side")?)? as i32,
        price: Some(price),
        quantity: Some(quantity),
        quote_quantity: Some(quote),
        quote_quantity_origin: origin as i32,
        commission: Some(commission),
        commission_asset: instrument.quote.clone(),
        rebate,
        rebate_asset,
        is_maker,
        is_maker_origin: is_maker.map(|_| v1::ValueOrigin::Venue as i32),
        transact_time: Some(protocol::rfc3339(
            &protocol::read::<String>(row, "trade_time")?,
            v1::TimestampKind::SourceTransaction,
        )?),
        namespace: Some(namespaces.owner(v1::ExiVenue::Coinbase as i32, &client)),
        ..Default::default()
    };
    record.validate_contract()?;
    Ok(Some(record))
}

pub fn check_portfolio(row: &RawObject, expected: Option<&str>) -> Result<(), ProtocolError> {
    if let Some(portfolio) = protocol::optional::<String>(row, "retail_portfolio_id")? {
        if expected.is_some_and(|expected| portfolio != expected) {
            return Err(ProtocolError::Malformed("response names another portfolio"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observed() -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: 1_700_000_000_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        }
    }

    fn scope() -> v1::ExecutionAccountScope {
        v1::ExecutionAccountScope {
            account: Some(v1::AccountIdentity {
                venue: v1::ExiVenue::Coinbase as i32,
                account_uid: "case-uid".into(),
            }),
            wallet: v1::WalletKind::Spot as i32,
        }
    }

    // Rule: a spot row's `product_id` resolves through the catalog first, so a
    // refusal after that point names the instrument and a product the catalog
    // lacks names none. Module/interface: `order` over the Coinbase Spot
    // catalog. Control: the same row type naming a product the catalog lacks.
    #[test]
    fn a_refused_row_names_the_instrument_its_product_states() {
        let snapshot = catalog::decode_catalog(
            v1::MarketType::Spot,
            &[br#"{"products":[{"product_type":"SPOT","product_id":"BTC-USD","base_currency_id":"BTC","quote_currency_id":"USD","status":"online","price_increment":"0.01","base_increment":"0.00000001"}]}"#],
            observed(),
        )
        .expect("the minimal Coinbase Spot catalog decodes");
        let expected = snapshot
            .instruments
            .iter()
            .find_map(|record| record.instrument.clone())
            .expect("the catalog lists the product");

        let row: RawObject = protocol::decode(br#"{"product_id":"BTC-USD"}"#).expect("row");
        let mut instrument = None;
        assert!(
            order(
                &row,
                &scope(),
                1_700_000_000_000,
                None,
                &Namespaces::default(),
                &mut instrument
            )
            .is_err(),
            "a row without its client order ID is refused"
        );
        assert_eq!(
            instrument
                .as_ref()
                .map(|instrument| instrument.instrument_id.as_str()),
            Some(expected.instrument_id.as_str()),
            "the refusal names the instrument the row's product states"
        );

        let row: RawObject = protocol::decode(br#"{"product_id":"NOPE-USD"}"#).expect("row");
        let mut instrument = None;
        assert!(
            order(
                &row,
                &scope(),
                1_700_000_000_000,
                None,
                &Namespaces::default(),
                &mut instrument
            )
            .is_err(),
            "a product the catalog lacks is refused"
        );
        assert!(
            instrument.is_none(),
            "a refusal raised before the instrument is readable names none"
        );
    }
}
