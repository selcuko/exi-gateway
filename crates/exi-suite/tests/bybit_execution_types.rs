//! Documentation shapes judge execution requests and triggered order decoding.
//! Retained examples supply values; execType substitutions exercise the
//! documented vocabulary (https://bybit-exchange.github.io/docs/v5/enum#exectype).
//! Trade-type executions are fills; every other type is a native execution
//! entry. These controls are not live account executions.
// The helpers and imports only the capture tests use are unused without `corpora`.
#![cfg_attr(not(feature = "corpora"), allow(dead_code, unused_imports))]

use exi_contract::{v1, ValidateContract};
use exi_venues::namespaces::Namespaces;
use exi_venues::venue::format_venue_decimal;
use exi_venues::venue_registry::bybit::{
    BybitExecutionCodec, BybitExecutionResponseDecoder, BybitPrivateFrameDecoder,
};
use exi_venues::PrivateFrameOutcome;
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// Identity, kind, side, price, quantity, fee and execution time in milliseconds.
type Stated = (String, String, i32, String, String, String, i64);

fn text(value: &Option<v1::ExactDecimal>) -> String {
    format_venue_decimal(value.as_ref().unwrap()).unwrap()
}

fn milliseconds(value: &Option<v1::Timestamp>) -> i64 {
    let value = value.as_ref().unwrap();
    match v1::TimeUnit::try_from(value.unit).unwrap() {
        v1::TimeUnit::Seconds => value.epoch_value * 1_000,
        v1::TimeUnit::Milliseconds => value.epoch_value,
        v1::TimeUnit::Microseconds => value.epoch_value / 1_000,
        v1::TimeUnit::Nanoseconds => value.epoch_value / 1_000_000,
        v1::TimeUnit::Unspecified => panic!("unspecified time unit"),
    }
}

fn stated_by_venue(row: &Value) -> Stated {
    let side = match row["side"].as_str().unwrap() {
        "Buy" => v1::OrderSide::Buy,
        "Sell" => v1::OrderSide::Sell,
        other => panic!("undocumented side {other}"),
    };
    let field = |name: &str| row[name].as_str().unwrap().to_owned();
    (
        field("execId"),
        field("execType"),
        side as i32,
        field("execPrice"),
        field("execQty"),
        field("execFee"),
        field("execTime").parse().unwrap(),
    )
}

fn stated_by_fill(fill: &v1::FillRecord) -> Stated {
    (
        fill.trade_id.clone(),
        fill.native_execution_type.clone().unwrap(),
        fill.side,
        text(&fill.price),
        text(&fill.quantity),
        text(&fill.commission),
        milliseconds(&fill.transact_time),
    )
}

fn stated_by_entry(entry: &v1::NativeExecutionEntry) -> Stated {
    (
        entry.entry_id.clone(),
        entry.native_kind.clone(),
        entry.side.unwrap(),
        text(&entry.price),
        text(&entry.size),
        text(&entry.commission),
        milliseconds(&entry.trade_time),
    )
}

fn scope() -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Bybit as i32,
            account_uid: "suite".to_owned(),
        }),
        wallet: v1::WalletKind::Unified as i32,
    }
}

fn fills_request() -> v1::GetFillsRequest {
    v1::GetFillsRequest {
        context: Some(v1::ReadContext {
            whole_account: true,
            venue_fresh: Some(true),
            ..Default::default()
        }),
        account_scope: Some(scope()),
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: "instrument://bybit/futures/BTCUSDT".to_owned(),
            venue: v1::ExiVenue::Bybit as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: "BTCUSDT".to_owned(),
        }),
        limit: 100,
        ..Default::default()
    }
}

#[cfg(feature = "corpora")]
#[test]
fn bybit_rest_and_stream_share_execution_type_semantics() {
    let source: Value = serde_json::from_slice(&exi_test::corpora::read(
        "bybit/execution-examples-20261022/stream.json",
    ))
    .unwrap();
    let scope = scope();
    let mut request = fills_request();
    for (kind, is_fill) in [
        ("AdlTrade", true),
        ("BlockTrade", true),
        ("BustTrade", true),
        ("Delivery", false),
        ("ForwardSplitOpen", false),
        ("ForwardSplitSettle", false),
        ("Funding", false),
        ("FutureSpread", false),
        ("MovePosition", false),
        ("ReverseSplitOpen", false),
        ("ReverseSplitSettle", false),
        ("Settle", false),
        ("Trade", true),
        ("UNKNOWN", false),
    ] {
        let mut stream = source.clone();
        stream["data"][0]["execType"] = json!(kind);
        let expected = stated_by_venue(&stream["data"][0]);
        let body = json!({"retCode": 0, "result": {"list": stream["data"]}});
        let rest = BybitExecutionResponseDecoder::decode_fills_page(
            &request,
            &serde_json::to_vec(&body).unwrap(),
            &Namespaces::default(),
        )
        .unwrap()
        .batch;
        rest.validate_contract().unwrap();
        assert!(
            rest.refused_rows.is_empty(),
            "{kind}: {:?}",
            rest.refused_rows
        );
        let decoded = BybitPrivateFrameDecoder::decode(
            &scope,
            &serde_json::to_vec(&stream).unwrap(),
            &Namespaces::default(),
        )
        .unwrap();
        let PrivateFrameOutcome::Data(frame) = decoded else {
            panic!("execution example was not data")
        };
        assert!(frame.rejected.is_empty(), "{kind}: {:?}", frame.rejected);
        assert_eq!(frame.events.len(), 1);
        let payload = frame.events[0].payload.payload.as_ref().unwrap();
        if is_fill {
            assert!(rest.native_entries.is_empty(), "{kind}");
            let v1::private_event_payload::Payload::Fill(fill) = payload else {
                panic!("{kind} was not a fill")
            };
            assert_eq!(rest.fills.len(), 1, "{kind}");
            assert_eq!(stated_by_fill(&rest.fills[0]), expected);
            assert_eq!(stated_by_fill(fill), expected);
        } else {
            assert!(rest.fills.is_empty(), "{kind}");
            let v1::private_event_payload::Payload::NativeExecutionEntry(entry) = payload else {
                panic!("{kind} was not a native entry")
            };
            assert_eq!(rest.native_entries.len(), 1, "{kind}");
            assert_eq!(stated_by_entry(&rest.native_entries[0]), expected);
            assert_eq!(stated_by_entry(entry), expected);
        }
    }
    let mut rest: Value = serde_json::from_slice(&exi_test::corpora::read(
        "bybit/execution-examples-20261022/rest.json",
    ))
    .unwrap();
    rest["result"]["list"][0]["execType"] = json!("Funding");
    let instrument = request.instrument.as_mut().unwrap();
    instrument.venue_symbol = "ETHPERP".to_owned();
    instrument.instrument_id = "instrument://bybit/futures/ETHPERP".to_owned();
    let page = BybitExecutionResponseDecoder::decode_fills_page(
        &request,
        &serde_json::to_vec(&rest).unwrap(),
        &Namespaces::default(),
    )
    .unwrap();
    assert!(page.batch.fills.is_empty());
    assert!(page.batch.refused_rows.is_empty());
    assert_eq!(page.batch.native_entries.len(), 1);
    let entry = &page.batch.native_entries[0];
    assert_eq!(
        stated_by_entry(entry),
        stated_by_venue(&rest["result"]["list"][0])
    );
    // The example states an empty `feeCurrency`, so no asset is assigned.
    assert!(entry.commission_asset.is_none());
}

// Request parameters: https://bybit-exchange.github.io/docs/v5/order/execution
#[test]
fn bybit_execution_pages_respect_the_documented_maximum() {
    for (requested, expected) in [
        (1, "1"),
        (50, "50"),
        (100, "100"),
        (200, "100"),
        (1_000, "100"),
    ] {
        let request = v1::GetFillsRequest {
            limit: requested,
            ..fills_request()
        };
        let plan = BybitExecutionCodec::get_fills_page(&request, Some("next-page")).unwrap();
        let parameters = plan
            .parameters()
            .iter()
            .map(|(key, value)| (key.as_str(), value.query_value()))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(plan.endpoint().path(), "/v5/execution/list");
        assert_eq!(parameters["limit"], expected);
        assert_eq!(parameters["cursor"], "next-page");
    }
}

#[test]
fn bybit_execution_pages_accept_client_and_exchange_order_ids() {
    for (market, category) in [
        (v1::MarketType::Spot, "spot"),
        (v1::MarketType::Futures, "linear"),
    ] {
        for (client, exchange) in [
            (Some("client-order"), None),
            (None, Some("venue-order")),
            (Some("client-order"), Some("venue-order")),
            (None, None),
        ] {
            let mut request = fills_request();
            request.instrument.as_mut().unwrap().market_type = market as i32;
            request.instrument.as_mut().unwrap().instrument_id = format!(
                "instrument://bybit/{}/BTCUSDT",
                if market == v1::MarketType::Spot {
                    "spot"
                } else {
                    "futures"
                }
            );
            request.client_order_id = client.map(str::to_owned);
            request.exchange_order_id = exchange.map(str::to_owned);
            let plan = BybitExecutionCodec::get_fills_page(&request, None).unwrap();
            let parameters = plan
                .parameters()
                .iter()
                .map(|(key, value)| (key.as_str(), value.query_value()))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(parameters["category"], category);
            assert_eq!(parameters["symbol"], "BTCUSDT");
            assert_eq!(parameters.get("orderLinkId").map(String::as_str), client);
            assert_eq!(parameters.get("orderId").map(String::as_str), exchange);
        }
    }
}

#[test]
fn bybit_triggered_orders_are_live_with_conditional_identity() {
    // Documented order-stream shape and status vocabulary, not a live capture:
    // https://bybit-exchange.github.io/docs/v5/websocket/private/order
    // https://bybit-exchange.github.io/docs/v5/enum#orderstatus
    let scope = scope();
    let row = json!({
        "category": "linear", "symbol": "BTCUSDT", "orderId": "venue-order",
        "orderLinkId": "client-order", "orderStatus": "Triggered", "stopOrderType": "Stop",
        "updatedTime": "1672364262457", "cumExecQty": "0", "cumExecValue": "0",
        "positionIdx": 0, "orderType": "Limit", "side": "Buy", "price": "20000",
        "qty": "1", "timeInForce": "GTC"
    });
    for topic in ["order", "order.linear"] {
        let body =
            json!({"topic": topic, "creationTime": 1672364262474_i64, "data": [row.clone()]});
        let PrivateFrameOutcome::Data(frame) = BybitPrivateFrameDecoder::decode(
            &scope,
            &serde_json::to_vec(&body).unwrap(),
            &Namespaces::default(),
        )
        .unwrap() else {
            panic!("order frame was not data")
        };
        assert!(frame.rejected.is_empty(), "{:?}", frame.rejected);
        assert_eq!(frame.events.len(), 2);
        let v1::private_event_payload::Payload::Order(order) =
            frame.events[0].payload.payload.as_ref().unwrap()
        else {
            panic!("missing order")
        };
        assert_eq!(order.state, v1::OrderState::Live as i32);
        assert_eq!(order.venue_status.as_deref(), Some("Triggered"));
        assert!(order.terminal_reason.is_none());
        assert!(order.terminal_at.is_none());
        let v1::private_event_payload::Payload::ConditionalOrder(conditional) =
            frame.events[1].payload.payload.as_ref().unwrap()
        else {
            panic!("missing conditional order")
        };
        assert_eq!(conditional.native_status.as_deref(), Some("Triggered"));
        assert_eq!(
            conditional.parent_client_conditional_id.as_deref(),
            Some("client-order")
        );
        assert_eq!(conditional.child_orders, vec![order.order.clone().unwrap()]);
    }
    let request = v1::GetOrderRequest {
        context: fills_request().context,
        order: Some(v1::OrderSelector {
            account_scope: Some(scope),
            instrument: fills_request().instrument,
            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                "venue-order".into(),
            )),
        }),
    };
    let body = json!({"retCode": 0, "result": {"list": [row]}});
    let order = BybitExecutionResponseDecoder::decode_order(
        &request,
        &serde_json::to_vec(&body).unwrap(),
        1672364262474,
    )
    .unwrap();
    assert_eq!(order.state, v1::OrderState::Live as i32);
    assert_eq!(order.venue_status.as_deref(), Some("Triggered"));
    assert!(order.terminal_reason.is_none());
    assert!(order.terminal_at.is_none());
}
