//! Bybit's order documentation defines isLeverage (1 borrows on unified spot)
//! and reduceOnly (derivatives only), and offers no per-order repayment
//! (https://bybit-exchange.github.io/docs/v5/order/create-order).

use exi_contract::{v1, ValidateContract};
use exi_venues::venue::parse_venue_decimal;
use exi_venues::venue_registry::bybit::BybitExecutionCodec;

fn request(wallet: v1::WalletKind, market: v1::MarketType) -> v1::PlaceOrderRequest {
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Bybit as i32,
        account_uid: "suite".to_owned(),
    };
    v1::PlaceOrderRequest {
        mutation: Some(v1::MutationIdentity {
            command_id: "suite".to_owned(),
            namespace: Some("gamma".to_owned()),
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(account.clone()),
                namespace: "gamma".to_owned(),
            })),
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(account),
            wallet: wallet as i32,
        }),
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: exi_contract::format_instrument_id(
                v1::ExiVenue::Bybit,
                market,
                "BTCUSDT",
            ),
            venue: v1::ExiVenue::Bybit as i32,
            market_type: market as i32,
            venue_symbol: "BTCUSDT".to_owned(),
        }),
        side: v1::OrderSide::Buy as i32,
        order_type: v1::OrderType::Limit as i32,
        size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(
                parse_venue_decimal(b"0.1").unwrap(),
            )),
        }),
        price: Some(parse_venue_decimal(b"15600").unwrap()),
        execution_constraint: Some(v1::OrderExecutionConstraint::Gtc as i32),
        position_side: v1::PositionSide::OneWay as i32,
        margin_side_effect: v1::MarginSideEffect::None as i32,
        client_order_id: "gam0123456789abcde".to_owned(),
        ..Default::default()
    }
}

#[test]
fn bybit_spot_margin_borrowing_is_sent_and_unsupported_flags_refuse() {
    let mut order = request(v1::WalletKind::CrossMargin, v1::MarketType::Spot);
    order.margin_side_effect = v1::MarginSideEffect::MarginBuy as i32;
    order.validate_contract().unwrap();
    let plan = BybitExecutionCodec::place_order(&order).unwrap();
    let (_, flag) = plan
        .parameters()
        .iter()
        .find(|(key, _)| key == "isLeverage")
        .unwrap();
    assert_eq!(flag.json_value(), serde_json::json!(1));
    for effect in [
        v1::MarginSideEffect::AutoBorrowRepay,
        v1::MarginSideEffect::AutoRepay,
    ] {
        order.margin_side_effect = effect as i32;
        assert!(BybitExecutionCodec::place_order(&order).is_err());
    }
    for wallet in [
        v1::WalletKind::CrossMargin,
        v1::WalletKind::Spot,
        v1::WalletKind::Unified,
    ] {
        let mut order = request(wallet, v1::MarketType::Spot);
        let plan = BybitExecutionCodec::place_order(&order).unwrap();
        assert!(!plan.parameters().iter().any(|(key, value)| {
            key == "isLeverage" && value.json_value() == serde_json::json!(1)
        }));
        order.reduce_only = true;
        assert!(BybitExecutionCodec::place_order(&order).is_err());
    }
    let mut future = request(v1::WalletKind::Futures, v1::MarketType::Futures);
    future.reduce_only = true;
    let plan = BybitExecutionCodec::place_order(&future).unwrap();
    assert!(plan.parameters().iter().any(|(key, value)| {
        key == "reduceOnly" && value.json_value() == serde_json::json!(true)
    }));
}
