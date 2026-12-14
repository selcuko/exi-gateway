//! Time-in-force decoding and refusal rules for Bybit RPI, Binance USD-M GTD
//! (with expiry), Binance USD-M trigger types, and KuCoin GTT.
//!
//! Governing rules: `docs/venues/bybit.md`, `docs/venues/binance.md`, and
//! `docs/venues/kucoin.md`. Each case decodes a synthetic payload; none
//! connects to a venue.

use exi_contract::{format_instrument_id, v1, ValidateContract};
use exi_venues::venue_registry::{binance, bybit, kucoin};
use exi_venues::PrivateFrameOutcome;

const OBSERVED_AT_MS: i64 = 1_700_000_000_000;
const EXPIRES_AT_MS: i64 = 1_700_086_400_000;

fn scope(venue: v1::ExiVenue, wallet: v1::WalletKind, uid: &str) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: venue as i32,
            account_uid: uid.to_owned(),
        }),
        wallet: wallet as i32,
    }
}

fn instrument(venue: v1::ExiVenue, market: v1::MarketType, symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(venue, market, symbol),
        venue: venue as i32,
        market_type: market as i32,
        venue_symbol: symbol.to_owned(),
    }
}

fn whole_account_read() -> v1::ReadContext {
    v1::ReadContext {
        namespace: None,
        whole_account: true,
        venue_fresh: Some(true),
        context: None,
    }
}

fn open_orders(
    account_scope: v1::ExecutionAccountScope,
    instrument: Option<v1::InstrumentIdentity>,
) -> v1::GetOpenOrdersRequest {
    v1::GetOpenOrdersRequest {
        context: Some(whole_account_read()),
        account_scope: Some(account_scope),
        instrument,
    }
}

// Rule: a Bybit limit row with `timeInForce` `RPI` decodes as
// `ORDER_EXECUTION_CONSTRAINT_RPI` (never `POST_ONLY`) with no expiry.
// Module/interface: the Bybit open-order decoder.
#[test]
fn bybit_rpi_order_decodes_as_distinct_rpi_constraint() {
    let scope = scope(v1::ExiVenue::Bybit, v1::WalletKind::Futures, "case-uid");
    let request = open_orders(scope, None);
    let body = br#"{"retCode":0,"retMsg":"OK","result":{"list":[{
        "symbol":"BTCUSDT",
        "orderId":"rpi-1",
        "orderLinkId":"web-rpi-1",
        "side":"Buy",
        "orderType":"Limit",
        "price":"60000",
        "qty":"0.1",
        "cumExecQty":"0",
        "cumExecValue":"0",
        "timeInForce":"RPI",
        "orderStatus":"New",
        "positionIdx":0,
        "reduceOnly":false,
        "updatedTime":"1700000000000"
    }]}}"#;
    let page = bybit::BybitExecutionResponseDecoder::decode_open_orders_page(
        &request,
        body,
        OBSERVED_AT_MS,
    )
    .expect("the open-order page decodes");
    assert!(
        page.batch.refused_rows.is_empty(),
        "RPI row must not be refused: {:?}",
        page.batch.refused_rows
    );
    assert_eq!(page.batch.orders.len(), 1);
    let record = &page.batch.orders[0];
    record.validate_contract().expect("RPI order is valid");
    assert_eq!(
        record.execution_constraint,
        Some(v1::OrderExecutionConstraint::Rpi as i32),
        "RPI must decode as RPI, never PostOnly"
    );
    assert_eq!(record.expires_at, None);
}

// Rule: a Binance USD-M GTD limit row decodes with `ORDER_EXECUTION_CONSTRAINT_GTD`
// and `expires_at` from `goodTillDate` (REST) and `gtd` (private stream); a GTD
// row without a positive expiry refuses and names its instrument.
// Module/interface: Binance open-order and private-stream decoders.
#[test]
fn binance_usdm_gtd_decodes_with_expiry_and_refuses_missing_date() {
    let scope = scope(v1::ExiVenue::Binance, v1::WalletKind::Futures, "case-uid");
    let body = br#"[
        {
            "symbol":"BTCUSDT",
            "orderId":101,
            "clientOrderId":"gtd-valid",
            "side":"BUY",
            "type":"LIMIT",
            "timeInForce":"GTD",
            "goodTillDate":1700086400000,
            "price":"60000",
            "origQty":"0.1",
            "executedQty":"0",
            "cumQuote":"0",
            "status":"NEW",
            "positionSide":"BOTH",
            "reduceOnly":false,
            "updateTime":1700000000000
        },
        {
            "symbol":"BTCUSDT",
            "orderId":102,
            "clientOrderId":"gtd-missing",
            "side":"BUY",
            "type":"LIMIT",
            "timeInForce":"GTD",
            "price":"60000",
            "origQty":"0.1",
            "executedQty":"0",
            "cumQuote":"0",
            "status":"NEW",
            "positionSide":"BOTH",
            "reduceOnly":false,
            "updateTime":1700000000000
        },
        {
            "symbol":"ETHUSDT",
            "orderId":103,
            "clientOrderId":"gtd-zero",
            "side":"BUY",
            "type":"LIMIT",
            "timeInForce":"GTD",
            "goodTillDate":0,
            "price":"3000",
            "origQty":"1",
            "executedQty":"0",
            "cumQuote":"0",
            "status":"NEW",
            "positionSide":"BOTH",
            "reduceOnly":false,
            "updateTime":1700000000000
        }
    ]"#;
    let batch = binance::BinanceExecutionResponseDecoder::decode_open_orders(
        &scope,
        None,
        body,
        OBSERVED_AT_MS,
    )
    .expect("the open-order answer decodes");
    assert_eq!(batch.orders.len(), 1);
    let record = &batch.orders[0];
    record.validate_contract().expect("GTD order is valid");
    assert_eq!(
        record.execution_constraint,
        Some(v1::OrderExecutionConstraint::Gtd as i32)
    );
    assert_eq!(
        record.expires_at,
        Some(v1::Timestamp {
            epoch_value: EXPIRES_AT_MS,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        })
    );
    assert_eq!(batch.refused_rows.len(), 2);
    assert_eq!(
        batch.refused_rows[0]
            .instrument
            .as_ref()
            .map(|id| id.instrument_id.as_str()),
        Some("instrument://binance/futures/BTCUSDT")
    );
    assert_eq!(
        batch.refused_rows[1]
            .instrument
            .as_ref()
            .map(|id| id.instrument_id.as_str()),
        Some("instrument://binance/futures/ETHUSDT")
    );

    let ws_body = br#"{
        "e":"ORDER_TRADE_UPDATE",
        "E":1700000000100,
        "o":{
            "s":"BTCUSDT",
            "c":"gtd-ws-1",
            "S":"BUY",
            "o":"LIMIT",
            "f":"GTD",
            "gtd":1700086400000,
            "q":"0.1",
            "p":"60000",
            "x":"NEW",
            "X":"NEW",
            "i":104,
            "l":"0",
            "z":"0",
            "L":"0",
            "T":1700000000050,
            "ps":"BOTH",
            "R":false
        }
    }"#;
    let outcome = binance::BinancePrivateFrameDecoder::decode(
        binance::BinancePrivateSessionKind::FuturesListenKey,
        &scope,
        ws_body,
    )
    .expect("GTD private stream event decodes");
    let frame = match outcome {
        PrivateFrameOutcome::Data(frame) => frame,
        other => panic!("expected data frame, got {other:?}"),
    };
    assert_eq!(frame.events.len(), 1);
    let ws_order = match frame.events[0].payload.payload.as_ref() {
        Some(v1::private_event_payload::Payload::Order(order)) => order,
        other => panic!("expected order payload, got {other:?}"),
    };
    ws_order.validate_contract().expect("ws GTD order is valid");
    assert_eq!(
        ws_order.execution_constraint,
        Some(v1::OrderExecutionConstraint::Gtd as i32)
    );
    assert_eq!(
        ws_order.expires_at,
        Some(v1::Timestamp {
            epoch_value: EXPIRES_AT_MS,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        })
    );
}

// Rule: Binance Spot GTD rows, Binance USD-M trigger-type rows in ordinary
// order reads, and KuCoin GTT rows remain refused.
// Module/interface: Binance and KuCoin open-order decoders.
#[test]
fn binance_spot_gtd_usdm_trigger_and_kucoin_gtt_stay_refused() {
    let spot_scope = scope(v1::ExiVenue::Binance, v1::WalletKind::Spot, "case-uid");
    let spot_body = br#"[{
        "symbol":"BTCUSDT",
        "orderId":201,
        "clientOrderId":"spot-gtd",
        "side":"BUY",
        "type":"LIMIT",
        "timeInForce":"GTD",
        "goodTillDate":1700086400000,
        "price":"60000",
        "origQty":"0.1",
        "executedQty":"0",
        "cummulativeQuoteQty":"0",
        "status":"NEW",
        "updateTime":1700000000000
    }]"#;
    let spot_batch = binance::BinanceExecutionResponseDecoder::decode_open_orders(
        &spot_scope,
        None,
        spot_body,
        OBSERVED_AT_MS,
    )
    .expect("spot open-order answer decodes");
    assert!(spot_batch.orders.is_empty());
    assert_eq!(spot_batch.refused_rows.len(), 1);

    let futures_scope = scope(v1::ExiVenue::Binance, v1::WalletKind::Futures, "case-uid");
    let trigger_body = br#"[{
        "symbol":"BTCUSDT",
        "orderId":202,
        "clientOrderId":"usdm-stop",
        "side":"SELL",
        "type":"STOP",
        "timeInForce":"GTC",
        "price":"59000",
        "origQty":"0.1",
        "executedQty":"0",
        "cumQuote":"0",
        "status":"NEW",
        "positionSide":"BOTH",
        "reduceOnly":true,
        "updateTime":1700000000000
    }]"#;
    let trigger_batch = binance::BinanceExecutionResponseDecoder::decode_open_orders(
        &futures_scope,
        None,
        trigger_body,
        OBSERVED_AT_MS,
    )
    .expect("futures open-order answer decodes");
    assert!(trigger_batch.orders.is_empty());
    assert_eq!(trigger_batch.refused_rows.len(), 1);

    let kucoin_inst = instrument(v1::ExiVenue::Kucoin, v1::MarketType::Spot, "ETHUSDT");
    let kucoin_req = open_orders(
        scope(v1::ExiVenue::Kucoin, v1::WalletKind::Spot, "case-uid"),
        Some(kucoin_inst),
    );
    let kucoin_body = br#"{"code":"200000","data":[{
        "id":"kc-gtt-1",
        "symbol":"ETH-USDT",
        "clientOid":"kc-gtt-client",
        "side":"buy",
        "type":"limit",
        "price":"3000",
        "size":"1",
        "dealSize":"0",
        "dealFunds":"0",
        "timeInForce":"GTT",
        "postOnly":false,
        "active":true,
        "cancelExist":false,
        "createdAt":1700000000000
    }]}"#;
    let kucoin_page = kucoin::KucoinExecutionResponseDecoder::decode_open_orders_page(
        &kucoin_req,
        1,
        kucoin_body,
        OBSERVED_AT_MS,
    )
    .expect("kucoin open-order page decodes");
    assert!(kucoin_page.items.is_empty());
    assert_eq!(kucoin_page.refused_rows.len(), 1);
}
