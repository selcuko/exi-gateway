use super::protocol::{self as p, Error};
use crate::namespaces::Namespaces;
use crate::venue::{
    add_venue_decimals, format_venue_decimal, multiply_venue_decimals, negate_venue_decimal,
    CatalogNotRead, RawObject,
};
use exi_contract::{v1, ValidateContract};

fn native(
    row: &RawObject,
    market: v1::MarketType,
) -> Result<std::sync::Arc<super::GateInstrument>, Error> {
    super::catalog::native_lookup(
        market,
        &p::text(
            row,
            if market == v1::MarketType::Spot {
                "currency_pair"
            } else {
                "contract"
            },
        )?,
    )?
    .resolve(
        || CatalogNotRead.into(),
        || Error::Unavailable("private row instrument is absent from Gate's catalog"),
    )
}

pub fn order(
    row: &RawObject,
    scope: &v1::ExecutionAccountScope,
    market: v1::MarketType,
    namespaces: &Namespaces,
    instrument: &mut Option<v1::InstrumentIdentity>,
) -> Result<v1::OrderRecord, Error> {
    let native = native(row, market)?;
    *instrument = Some(p::identity(&native));
    let spot = market == v1::MarketType::Spot;
    let signed = p::decimal(row, if spot { "amount" } else { "size" })?;
    let side = if spot {
        p::side(&p::text(row, "side")?)?
    } else if signed.unscaled[0] & 0x80 != 0 {
        v1::OrderSide::Sell as i32
    } else {
        v1::OrderSide::Buy as i32
    };
    let price = p::optional_decimal(row, "price")?;
    let kind = if spot {
        match p::text(row, "type")?.as_str() {
            "limit" => v1::OrderType::Limit,
            "market" => v1::OrderType::Market,
            _ => return Err(Error::Field("order type")),
        }
    } else if price.as_ref().is_some_and(crate::venue::is_zero_decimal) {
        v1::OrderType::Market
    } else {
        v1::OrderType::Limit
    };
    let size = if spot && kind == v1::OrderType::Market && side == v1::OrderSide::Buy as i32 {
        v1::order_size::Size::QuoteQuantity(signed.clone())
    } else {
        v1::order_size::Size::BaseQuantity(native.base_quantity(&p::absolute(signed.clone())?)?)
    };
    let status = p::text(
        row,
        if row.contains_key("status") {
            "status"
        } else {
            "event"
        },
    )?;
    let finish = p::optional::<String>(row, "finish_as")?;
    let reason = match status.as_str() {
        "open" | "put" | "update" => None,
        "cancelled" => Some(v1::TerminalOrderReason::Canceled),
        "closed" | "finished" | "finish" => {
            Some(match finish.as_deref().ok_or(Error::Field("finish_as"))? {
                "filled" => v1::TerminalOrderReason::Filled,
                "cancelled"
                | "liquidated"
                | "auto_deleveraged"
                | "reduce_only"
                | "position_closed"
                | "reduce_out"
                | "stp"
                | "liquidate_cancelled"
                | "price_protect_cancelled" => v1::TerminalOrderReason::Canceled,
                "ioc" | "fok" => v1::TerminalOrderReason::Expired,
                "poc" | "small" | "depth_not_enough" | "trader_not_enough" => {
                    v1::TerminalOrderReason::Rejected
                }
                _ => return Err(Error::Field("finish_as")),
            })
        }
        _ => return Err(Error::Field("order status")),
    };
    let source_time = row
        .contains_key(if row.contains_key("update_time_ms") {
            "update_time_ms"
        } else {
            "update_time"
        })
        .then(|| {
            p::time(
                row,
                if row.contains_key("update_time_ms") {
                    "update_time_ms"
                } else {
                    "update_time"
                },
                if row.contains_key("update_time_ms") {
                    6
                } else {
                    9
                },
            )
        })
        .transpose()?;
    let terminal_at = if reason.is_some() {
        if spot {
            source_time.clone()
        } else {
            row.contains_key("finish_time")
                .then(|| p::time(row, "finish_time", 9))
                .transpose()?
        }
    } else {
        None
    };
    let executed = if spot {
        p::optional_decimal(row, "filled_amount")?
    } else {
        p::optional_decimal(row, "left")?
            .map(|left| -> Result<v1::ExactDecimal, Error> {
                let executed = add_venue_decimals(
                    &p::absolute(signed.clone())?,
                    &negate_venue_decimal(&p::absolute(left)?)?,
                )?;
                Ok(native.base_quantity(&executed)?)
            })
            .transpose()?
    };
    let quote = if spot {
        p::optional_decimal(row, "filled_total")?
    } else {
        None
    };
    let label = p::optional::<String>(row, "text")?
        .and_then(|s| s.strip_prefix("t-").map(ToOwned::to_owned));
    // Gate states a market order with `ioc` or `fok`, and a futures market order
    // with price 0; the order itself has no limit price or time in force.
    let (price, tif) = if kind == v1::OrderType::Market {
        (None, None)
    } else {
        (
            price.filter(|v| !crate::venue::is_zero_decimal(v)),
            p::optional::<String>(row, if spot { "time_in_force" } else { "tif" })?
                .map(|s| constraint(&s))
                .transpose()?,
        )
    };
    let namespace = namespaces.owner(v1::ExiVenue::Gateio as i32, label.as_deref().unwrap_or(""));
    let mut result = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(p::identity(&native)),
            client_order_id: label,
            exchange_order_id: Some(p::text(row, "id")?),
        }),
        side: Some(side),
        order_type: Some(kind as i32),
        original_size: Some(v1::OrderSize { size: Some(size) }),
        price,
        execution_constraint: tif,
        executed_quantity: executed.clone(),
        cumulative_quote_quantity: quote.clone(),
        state: if reason.is_some() {
            v1::OrderState::Terminal as i32
        } else {
            v1::OrderState::Live as i32
        },
        position_side: spot.then_some(v1::PositionSide::OneWay as i32),
        position_side_origin: spot.then_some(v1::ValueOrigin::Derived as i32),
        reduce_only: if spot {
            None
        } else {
            p::optional(row, "is_reduce_only")?
        },
        namespace: Some(namespace),
        venue_status: Some(status),
        terminal_reason: reason.map(i32::from),
        terminal_at: terminal_at.clone(),
        venue_cumulative_filled_quantity: if spot { executed } else { None },
        observed_at: Some(p::observed()),
        source_time,
        cumulative_quote_quantity_origin: quote.map(|_| v1::ValueOrigin::Venue as i32),
        terminal_time_absence: (reason.is_some() && terminal_at.is_none())
            .then_some(v1::TerminalTimeAbsence::NativeNotProvided as i32),
        ..Default::default()
    };
    // Futures order rows state no hedge side; a signed size is only Buy/Sell.
    if !spot {
        result.position_side = None;
    }
    result.validate_contract()?;
    Ok(result)
}

pub fn constraint(tif: &str) -> Result<i32, Error> {
    Ok(match tif {
        "gtc" => v1::OrderExecutionConstraint::Gtc,
        "ioc" => v1::OrderExecutionConstraint::Ioc,
        "fok" => v1::OrderExecutionConstraint::Fok,
        "poc" => v1::OrderExecutionConstraint::PostOnly,
        _ => return Err(Error::Field("time in force")),
    } as i32)
}
pub fn tif(constraint: Option<i32>, market: bool) -> Result<&'static str, Error> {
    if market {
        return match constraint.and_then(|c| v1::OrderExecutionConstraint::try_from(c).ok()) {
            None | Some(v1::OrderExecutionConstraint::Ioc) => Ok("ioc"),
            Some(v1::OrderExecutionConstraint::Fok) => Ok("fok"),
            _ => Err(Error::Unavailable("Gate market orders accept IOC or FOK")),
        };
    }
    match constraint.and_then(|c| v1::OrderExecutionConstraint::try_from(c).ok()) {
        Some(v1::OrderExecutionConstraint::Gtc) => Ok("gtc"),
        Some(v1::OrderExecutionConstraint::Ioc) => Ok("ioc"),
        Some(v1::OrderExecutionConstraint::Fok) => Ok("fok"),
        Some(v1::OrderExecutionConstraint::PostOnly) => Ok("poc"),
        _ => Err(Error::Field("execution constraint")),
    }
}

pub fn balances(body: &[u8], scope: &v1::ExecutionAccountScope) -> Result<v1::BalanceBatch, Error> {
    let balances = if scope.wallet == v1::WalletKind::Spot as i32 {
        let rows: Vec<RawObject> = p::decode(body)?;
        rows.iter().map(spot_balance).collect::<Result<_, _>>()?
    } else {
        vec![futures_balance(&p::decode(body)?)?]
    };
    Ok(v1::BalanceBatch {
        account_scope: Some(scope.clone()),
        observed_at: Some(p::observed()),
        balances,
        freshness: None,
        refused_rows: vec![],
    })
}

pub fn spot_balance(row: &RawObject) -> Result<v1::BalanceRecord, Error> {
    Ok(v1::BalanceRecord {
        asset: p::text(row, "currency")?,
        balance: Some(v1::balance_record::Balance::Spot(v1::SpotBalance {
            free: Some(p::decimal(row, "available")?),
            locked: Some(p::decimal(row, "locked")?),
            total_balance: None,
        })),
        freshness: None,
    })
}

pub fn require_classic_futures_account(row: &RawObject) -> Result<(), Error> {
    if p::optional::<bool>(row, "enable_credit")? == Some(true) {
        return Err(Error::Unavailable(
            "Gate unified credit accounts are outside the admitted classic account lane",
        ));
    }
    if matches!(p::optional::<i64>(row, "margin_mode")?, Some(mode) if mode != 0) {
        return Err(Error::Unavailable(
            "Gate non-classic futures margin modes are outside the admitted classic account lane",
        ));
    }
    Ok(())
}

pub fn futures_balance(row: &RawObject) -> Result<v1::BalanceRecord, Error> {
    require_classic_futures_account(row)?;
    Ok(v1::BalanceRecord {
        asset: p::text(row, "currency")?.to_ascii_uppercase(),
        balance: Some(v1::balance_record::Balance::Futures(v1::FuturesBalance {
            wallet_balance: p::optional_decimal(row, "total")?,
            available_balance: p::optional_decimal(row, "available")?,
            unrealized_profit: p::optional_decimal(row, "unrealised_pnl")?,
            margin_balance: None,
        })),
        freshness: None,
    })
}

pub fn position(
    row: &RawObject,
    instrument: &mut Option<v1::InstrumentIdentity>,
) -> Result<v1::PositionRecord, Error> {
    let native = native(row, v1::MarketType::Futures)?;
    *instrument = Some(p::identity(&native));
    let side = match p::text(row, "mode")?.as_str() {
        "single" => v1::PositionSide::OneWay,
        "dual_long" => v1::PositionSide::Long,
        "dual_short" => v1::PositionSide::Short,
        _ => {
            return Err(Error::Unavailable(
                "Gate split-position mode is outside the admitted lane",
            ))
        }
    };
    let leverage = p::decimal(row, "leverage")?;
    let cross = crate::venue::is_zero_decimal(&leverage);
    let value = p::optional_decimal(row, "value")?;
    Ok(v1::PositionRecord {
        instrument: Some(p::identity(&native)),
        position_side: side as i32,
        quantity: Some(native.base_quantity(&p::decimal(row, "size")?)?),
        entry_price: p::optional_decimal(row, "entry_price")?,
        mark_price: p::optional_decimal(row, "mark_price")?,
        notional: value.clone(),
        notional_origin: value.map(|_| v1::ValueOrigin::Venue as i32),
        unrealized_pnl: p::optional_decimal(row, "unrealised_pnl")?,
        leverage: None,
        leverage_value: if cross {
            p::optional_decimal(row, "cross_leverage_limit")?
        } else {
            Some(leverage)
        },
        margin_mode: Some(if cross {
            v1::MarginMode::Cross
        } else {
            v1::MarginMode::Isolated
        } as i32),
        update_time: row
            .contains_key("update_time")
            .then(|| p::time(row, "update_time", 9))
            .transpose()?,
        liquidation_price: p::optional_decimal(row, "liq_price")?
            .filter(|v| !crate::venue::is_zero_decimal(v)),
        freshness: None,
    })
}

pub fn fill(
    row: &RawObject,
    market: v1::MarketType,
    id_field: &'static str,
    namespaces: &Namespaces,
    instrument: &mut Option<v1::InstrumentIdentity>,
) -> Result<v1::FillRecord, Error> {
    let native = native(row, market)?;
    *instrument = Some(p::identity(&native));
    let spot = market == v1::MarketType::Spot;
    let signed = p::decimal(row, if spot { "amount" } else { "size" })?;
    let side = if spot {
        p::side(&p::text(row, "side")?)?
    } else if signed.unscaled[0] & 0x80 != 0 {
        v1::OrderSide::Sell as i32
    } else {
        v1::OrderSide::Buy as i32
    };
    let quantity = native.base_quantity(&p::absolute(signed)?)?;
    let price = p::decimal(row, "price")?;
    let quote_native = p::optional_decimal(row, if spot { "deal" } else { "trade_value" })?;
    let quote = if let Some(v) = &quote_native {
        v.clone()
    } else {
        multiply_venue_decimals(&quantity, &price)?
    };
    let fee = p::decimal(row, "fee")?;
    let fee_asset = if spot {
        p::text(row, "fee_currency")?
    } else {
        native.settlement_asset.clone().expect("futures settlement")
    };
    let role = p::optional::<String>(row, "role")?
        .map(|role| match role.as_str() {
            "maker" => Ok(true),
            "taker" => Ok(false),
            _ => Err(Error::Field("trade role")),
        })
        .transpose()?;
    // POINT/GT deductions are separate economic components. A one-asset FillRecord cannot state them as the ordinary commission.
    for key in ["point_fee", "gt_fee"] {
        if p::optional_decimal(row, key)?.is_some_and(|v| !crate::venue::is_zero_decimal(&v)) {
            return Err(Error::Unavailable("Gate fill has multiple fee assets; the ordinary fill contract cannot represent all components"));
        }
    }
    let negative_fee = fee.unscaled[0] & 0x80 != 0;
    let client_order_id = p::optional::<String>(row, "text")?
        .and_then(|s| s.strip_prefix("t-").map(ToOwned::to_owned))
        .unwrap_or_default();
    let namespace = namespaces.owner(v1::ExiVenue::Gateio as i32, &client_order_id);
    let result = v1::FillRecord {
        instrument: Some(p::identity(&native)),
        client_order_id,
        namespace: Some(namespace),
        exchange_order_id: p::text(row, "order_id")?,
        trade_id: p::text(row, id_field)?,
        side,
        price: Some(price),
        quantity: Some(quantity),
        quote_quantity: Some(quote),
        commission: Some(if negative_fee {
            crate::venue::parse_venue_decimal(b"0")?
        } else {
            fee.clone()
        }),
        rebate: if negative_fee {
            Some(p::absolute(fee)?)
        } else {
            None
        },
        rebate_asset: negative_fee.then(|| fee_asset.clone()),
        commission_asset: fee_asset,
        is_maker: role,
        is_maker_origin: role.map(|_| v1::ValueOrigin::Venue as i32),
        transact_time: Some(p::time(
            row,
            if spot {
                "create_time_ms"
            } else {
                "create_time"
            },
            if spot { 6 } else { 9 },
        )?),
        quote_quantity_origin: if quote_native.is_some() {
            v1::ValueOrigin::Venue
        } else {
            v1::ValueOrigin::Derived
        } as i32,
        ..Default::default()
    };
    result.validate_contract()?;
    Ok(result)
}

pub fn has_fee_components(row: &RawObject) -> Result<bool, Error> {
    for key in ["point_fee", "gt_fee"] {
        if p::optional_decimal(row, key)?.is_some_and(|v| !crate::venue::is_zero_decimal(&v)) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn native_fill(
    row: &RawObject,
    market: v1::MarketType,
    id_field: &'static str,
    namespaces: &Namespaces,
    instrument: &mut Option<v1::InstrumentIdentity>,
) -> Result<v1::NativeExecutionEntry, Error> {
    let native = native(row, market)?;
    *instrument = Some(p::identity(&native));
    let spot = market == v1::MarketType::Spot;
    let label = p::optional::<String>(row, "text")?
        .and_then(|s| s.strip_prefix("t-").map(ToOwned::to_owned));
    let fee_asset = if spot {
        p::text(row, "fee_currency")?
    } else {
        native.settlement_asset.clone().expect("settlement")
    };
    let mut components = Vec::new();
    for (key, asset) in [
        ("fee", Some(fee_asset.clone())),
        ("point_fee", Some("POINT".to_owned())),
        ("gt_fee", Some("GT".to_owned())),
        (
            if spot { "amount" } else { "size" },
            spot.then(|| native.base_asset.clone()),
        ),
    ] {
        if let Some(value) = p::optional_decimal(row, key)? {
            components.push(v1::NativeEntryAmount {
                native_field: key.to_owned(),
                value: Some(value),
                asset,
            });
        }
    }
    Ok(v1::NativeExecutionEntry {
        instrument: Some(p::identity(&native)),
        entry_id: p::text(row, id_field)?,
        native_kind: p::text(row, "role")?,
        trade_id: Some(p::text(row, id_field)?),
        exchange_order_id: Some(p::text(row, "order_id")?),
        client_order_id: label.clone(),
        namespace: Some(
            namespaces.owner(v1::ExiVenue::Gateio as i32, label.as_deref().unwrap_or("")),
        ),
        price: Some(p::decimal(row, "price")?),
        price_asset: Some(native.quote_asset.clone()),
        commission: Some(p::decimal(row, "fee")?),
        commission_asset: Some(fee_asset),
        trade_time: Some(p::time(
            row,
            if spot {
                "create_time_ms"
            } else {
                "create_time"
            },
            if spot { 6 } else { 9 },
        )?),
        observed_at: Some(p::observed()),
        components,
        ..Default::default()
    })
}

pub fn fee(
    row: &RawObject,
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
) -> Result<v1::FeeRateSnapshot, Error> {
    let maker = p::decimal(row, "maker_fee")?;
    let taker = p::decimal(row, "taker_fee")?;
    let split =
        |v: &v1::ExactDecimal| -> Result<(v1::ExactDecimal, Option<v1::ExactDecimal>), Error> {
            let bps = crate::venue::multiply_decimal_power_of_ten(v, 4)?;
            if bps.unscaled[0] & 0x80 != 0 {
                Ok((
                    crate::venue::parse_venue_decimal(b"0")?,
                    Some(p::absolute(bps)?),
                ))
            } else {
                Ok((bps, None))
            }
        };
    let (maker_fee, maker_rebate) = split(&maker)?;
    let (taker_fee, taker_rebate) = split(&taker)?;
    Ok(v1::FeeRateSnapshot {
        account_scope: Some(scope.clone()),
        instrument: Some(instrument.clone()),
        maker_fee_bps: Some(maker_fee),
        taker_fee_bps: Some(taker_fee),
        maker_rebate_bps: maker_rebate,
        taker_rebate_bps: taker_rebate,
        observed_at: Some(p::observed()),
    })
}

pub fn ledger(
    row: &RawObject,
    scope: &v1::ExecutionAccountScope,
) -> Result<v1::AccountLedgerRecord, Error> {
    let spot = scope.wallet == v1::WalletKind::Spot as i32;
    Ok(v1::AccountLedgerRecord {
        account_scope: Some(scope.clone()),
        native_id: p::text(row, "id")?,
        native_kind: p::text(row, if spot { "code" } else { "type" })?,
        asset: if spot {
            p::text(row, "currency")?
        } else {
            "USDT".to_owned()
        },
        signed_amount: Some(p::decimal(row, "change")?),
        source_time: Some(p::time(row, "time", if spot { 6 } else { 9 })?),
        order_id: None,
        transfer_id: None,
        funding_id: None,
    })
}

pub fn transfer(
    row: &RawObject,
    account: &v1::AccountIdentity,
) -> Result<v1::TransferRecord, Error> {
    let status = match p::text(row, "status")?.as_str() {
        "pending" => v1::TransferStatus::Pending,
        "success" => v1::TransferStatus::Completed,
        "fail" => v1::TransferStatus::Failed,
        _ => return Err(Error::Field("transfer status")),
    };
    Ok(v1::TransferRecord {
        account: Some(account.clone()),
        source_wallet: wallet(&p::text(row, "from_account")?)? as i32,
        destination_wallet: wallet(&p::text(row, "to_account")?)? as i32,
        asset: p::text(row, "currency")?,
        amount: Some(p::decimal(row, "amount")?),
        exchange_transfer_id: Some(p::text(row, "tx_id")?),
        status: Some(status as i32),
        update_time: Some(p::observed()),
        mutation: None,
        namespace: None,
    })
}
pub fn wallet(token: &str) -> Result<v1::WalletKind, Error> {
    match token {
        "spot" => Ok(v1::WalletKind::Spot),
        "futures" => Ok(v1::WalletKind::Futures),
        _ => Err(Error::Unavailable(
            "Gate wallet is outside Spot and USDT perpetual accounts",
        )),
    }
}
pub fn wallet_token(wallet: i32) -> Result<&'static str, Error> {
    match v1::WalletKind::try_from(wallet) {
        Ok(v1::WalletKind::Spot) => Ok("spot"),
        Ok(v1::WalletKind::Futures) => Ok("futures"),
        _ => Err(Error::Unavailable(
            "Gate wallet is outside Spot and USDT perpetual accounts",
        )),
    }
}

pub fn format(value: &v1::ExactDecimal) -> Result<String, Error> {
    format_venue_decimal(value).map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rule: a private row's instrument comes first, from the market's catalog,
    // so a refusal after that point names it and a row whose market the catalog
    // lacks names none. Module/interface: `order` over the Gate Spot catalog.
    // Control: the same row type on a market the catalog does not hold.
    #[test]
    fn a_refused_row_names_the_instrument_its_market_states() {
        super::super::catalog::decode_catalog(
            v1::MarketType::Spot,
            br#"[{"id":"BTC_USDT","base":"BTC","quote":"USDT","trade_status":"tradable","precision":2,"amount_precision":6}]"#,
            v1::Timestamp {
                epoch_value: 1_700_000_000_000,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
        )
        .expect("the minimal Gate Spot catalog decodes");
        let scope = v1::ExecutionAccountScope {
            account: Some(v1::AccountIdentity {
                venue: v1::ExiVenue::Gateio as i32,
                account_uid: "case-uid".into(),
            }),
            wallet: v1::WalletKind::Spot as i32,
        };
        let namespaces = Namespaces::default();
        let mut instrument = None;
        let row: RawObject =
            p::decode(br#"{"currency_pair":"BTC_USDT","id":"1","side":"buy"}"#).expect("row");
        assert!(
            order(
                &row,
                &scope,
                v1::MarketType::Spot,
                &namespaces,
                &mut instrument
            )
            .is_err(),
            "a row without its size is refused"
        );
        assert_eq!(
            instrument
                .as_ref()
                .map(|instrument| instrument.instrument_id.as_str()),
            Some("instrument://gateio/spot/BTCUSDT"),
            "the refusal names the instrument the row's market states"
        );

        let mut instrument = None;
        let row: RawObject =
            p::decode(br#"{"currency_pair":"NOPE_USDT","id":"2","side":"buy"}"#).expect("row");
        assert!(
            order(
                &row,
                &scope,
                v1::MarketType::Spot,
                &namespaces,
                &mut instrument
            )
            .is_err(),
            "a market the catalog lacks is refused"
        );
        assert!(
            instrument.is_none(),
            "a refusal raised before the instrument is readable names none"
        );
    }

    #[test]
    fn futures_balance_admits_classic_and_refuses_credit_or_non_classic_margin_modes() {
        let decode_balance = |body: &str| {
            let row: RawObject = p::decode(body.as_bytes()).expect("valid JSON object");
            futures_balance(&row)
        };

        for classic in [
            r#"{"currency":"USDT","total":"100","available":"80","unrealised_pnl":"5"}"#,
            r#"{"currency":"USDT","total":"100","available":"80","unrealised_pnl":"5","enable_credit":false,"margin_mode":0}"#,
        ] {
            let record = decode_balance(classic).expect("classic futures balance is admitted");
            assert_eq!(record.asset, "USDT");
            let Some(v1::balance_record::Balance::Futures(balance)) = record.balance else {
                panic!("expected futures balance");
            };
            assert_eq!(
                balance.available_balance,
                Some(crate::venue::parse_venue_decimal(b"80").unwrap())
            );
        }

        for excluded in [
            r#"{"currency":"USDT","total":"100","available":"80","enable_credit":true}"#,
            r#"{"currency":"USDT","total":"100","available":"80","margin_mode":1}"#,
            r#"{"currency":"USDT","total":"100","available":"80","margin_mode":2}"#,
        ] {
            assert!(
                matches!(decode_balance(excluded), Err(Error::Unavailable(_))),
                "excluded account mode must be refused: {excluded}"
            );
        }
    }
}
