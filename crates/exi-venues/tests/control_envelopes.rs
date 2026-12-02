//! Control-frame classification reads only the envelope members it needs.
//!
//! Each case states the outcome the venue's classifier keeps: a data frame, a
//! control frame, an escaped envelope key (Binance, Gate, KuCoin, MEXC, Kraken
//! Spot and OKX), Bybit's escaped value, a duplicate envelope key (Binance,
//! Bybit, Gate, KuCoin and Kraken Spot), or a member whose JSON type is not the
//! one classification reads.
//!
//! The depth and lone-surrogate cases pin the probe's acceptance boundary,
//! which is wider than `serde_json::Value`'s: the probe accepts a frame whose
//! member is nested 129 levels deep and a frame with a lone-surrogate escape,
//! where a whole-document `Value` parse refuses both.

use exi_venues::venue_registry::{binance, bybit, gateio, kraken, kucoin, mexc, okx};
use serde_json::json;

#[test]
fn binance_acknowledgement_reads_its_envelope() {
    assert_eq!(
        binance::classify_subscription_ack(r#"{"result":null,"id":7}"#),
        binance::BinanceSubscriptionAck::Success { request_id: 7 }
    );
    assert_eq!(
        binance::classify_subscription_ack(r#"{"\u0072esult":null,"id":7}"#),
        binance::BinanceSubscriptionAck::Success { request_id: 7 }
    );
    assert_eq!(
        binance::classify_subscription_ack(r#"{"result":null,"id":7,"result":false}"#),
        binance::BinanceSubscriptionAck::Data
    );
    assert_eq!(
        binance::classify_subscription_ack(r#"{"error":{"code":-1003,"msg":"slow down"}}"#),
        binance::BinanceSubscriptionAck::Failure {
            request_id: None,
            code: Some(-1003),
            message: "slow down".to_owned(),
        }
    );
    for text in [
        r#"{"stream":"btcusdt@bookTicker","data":{"u":1}}"#,
        r#"{"id":7,"result":true}"#,
        r#"{"id":1.0,"result":null}"#,
        r#"{"id":"7","result":null}"#,
        r#"{"stream":"unterminated"#,
    ] {
        assert_eq!(
            binance::classify_subscription_ack(text),
            binance::BinanceSubscriptionAck::Data,
            "{text}"
        );
    }
}

#[test]
fn bybit_control_reads_its_envelope() {
    assert_eq!(
        bybit::classify_control_frame(r#"{"op":"pong","req_id":"42"}"#),
        bybit::BybitControlFrame::Pong {
            request_id: Some("42".to_owned()),
        }
    );
    assert_eq!(
        bybit::classify_control_frame(r#"{"op":"sub\u0073cribe","success":true,"req_id":"a"}"#),
        bybit::BybitControlFrame::SubscriptionSuccess {
            request_id: Some("a".to_owned()),
            subscribe: true,
        }
    );
    assert_eq!(
        bybit::classify_control_frame(r#"{"op":"subscribe","op":"pong"}"#),
        bybit::BybitControlFrame::Pong { request_id: None }
    );
    assert_eq!(
        bybit::classify_control_frame(r#"{"op":"subscribe","success":false,"ret_msg":"bad"}"#),
        bybit::BybitControlFrame::SubscriptionFailure {
            request_id: None,
            message: "bad".to_owned(),
        }
    );
    for text in [
        r#"{"topic":"trades.BTCUSDT","data":[]}"#,
        r#"{"op":5,"success":true}"#,
        r#"{"topic":"unterminated"#,
    ] {
        assert_eq!(
            bybit::classify_control_frame(text),
            bybit::BybitControlFrame::Data,
            "{text}"
        );
    }
}

#[test]
fn gate_control_reads_its_envelope() {
    assert_eq!(
        gateio::classify_control_frame(
            r#"{"channel":"spot.trades","event":"subscribe","payload":["BTC_USDT"],"result":{"status":"success"},"error":null}"#
        ),
        gateio::GateControlFrame::Acknowledged {
            request_key: "spot.trades:BTC_USDT".to_owned(),
            subscribe: true,
        }
    );
    assert_eq!(
        gateio::classify_control_frame(
            r#"{"\u0065vent":"subscribe","channel":"spot.trades","payload":["X"],"result":{"status":"success"}}"#
        ),
        gateio::GateControlFrame::Acknowledged {
            request_key: "spot.trades:X".to_owned(),
            subscribe: true,
        }
    );
    assert_eq!(
        gateio::classify_control_frame(
            r#"{"channel":"spot.trades","event":"subscribe","event":"update","payload":["X"],"result":{"status":"success"}}"#
        ),
        gateio::GateControlFrame::Data
    );
    assert_eq!(
        gateio::classify_control_frame(
            r#"{"channel":"spot.system","event":"update","result":{"type":"upgrade","msg":"go"}}"#
        ),
        gateio::GateControlFrame::Reconnect {
            message: "go".to_owned(),
        }
    );
    assert_eq!(
        gateio::classify_control_frame(
            r#"{"channel":"spot.trades","event":"update","result":{"price":"1"}}"#
        ),
        gateio::GateControlFrame::Data
    );
}

#[test]
fn kucoin_control_reads_its_envelope() {
    assert_eq!(
        kucoin::classify_control_frame(r#"{"type":"welcome"}"#),
        kucoin::KucoinControlFrame::Welcome
    );
    assert_eq!(
        kucoin::classify_control_frame(r#"{"\u0074ype":"ack","id":"r1"}"#),
        kucoin::KucoinControlFrame::Acknowledged {
            request_id: "r1".to_owned(),
        }
    );
    assert_eq!(
        kucoin::classify_control_frame(r#"{"type":"pong","type":"welcome"}"#),
        kucoin::KucoinControlFrame::Welcome
    );
    assert_eq!(
        kucoin::classify_control_frame(r#"{"type":"error","id":"r1","code":400001,"data":"bad"}"#),
        kucoin::KucoinControlFrame::Rejected {
            request_id: Some("r1".to_owned()),
            code: Some("400001".to_owned()),
            message: "bad".to_owned(),
        }
    );
    for text in [
        r#"{"type":"message","topic":"/market/match:X","data":{}}"#,
        r#"{"type":5,"id":"r1"}"#,
        r#"{"type":"ack""#,
    ] {
        assert_eq!(
            kucoin::classify_control_frame(text),
            kucoin::KucoinControlFrame::Data,
            "{text}"
        );
    }
}

#[test]
fn mexc_control_reads_its_envelope() {
    assert_eq!(
        mexc::classify_control_frame(r#"{"channel":"pong"}"#),
        mexc::MexcControlFrame::Pong
    );
    assert_eq!(
        mexc::classify_control_frame(r#"{"\u0063hannel":"pong"}"#),
        mexc::MexcControlFrame::Pong
    );
    assert_eq!(
        mexc::classify_control_frame(r#"{"code":0,"msg":"rs.sub.deal@X"}"#),
        mexc::MexcControlFrame::SubscriptionSuccess {
            topic: Some("rs.sub.deal@X".to_owned()),
        }
    );
    assert_eq!(
        mexc::classify_control_frame(r#"{"channel":"rs.error","data":"bad"}"#),
        mexc::MexcControlFrame::SubscriptionFailure {
            topic: None,
            message: "bad".to_owned(),
        }
    );
    assert_eq!(
        mexc::classify_control_frame(r#"{"channel":"push.deal","data":{}}"#),
        mexc::MexcControlFrame::Data
    );
}

#[test]
fn okx_control_reads_its_envelope() {
    assert_eq!(
        okx::classify_control_frame("pong"),
        okx::OkxControlFrame::Pong
    );
    assert_eq!(
        okx::classify_control_frame(r#"{"event":"subscribe","arg":{"channel":"trades"},"id":"1"}"#),
        okx::OkxControlFrame::SubscriptionSuccess {
            request_id: Some("1".to_owned()),
            argument: Some(json!({"channel":"trades"})),
        }
    );
    assert_eq!(
        okx::classify_control_frame(r#"{"\u0065vent":"notice","msg":"bye"}"#),
        okx::OkxControlFrame::Notice {
            message: "bye".to_owned(),
        }
    );
    assert_eq!(
        okx::classify_control_frame(
            r#"{"event":"error","id":"1","msg":"Subscribe failed, wrong URL or channel:trades doesn't exist."}"#
        ),
        okx::OkxControlFrame::SubscriptionFailure {
            request_id: Some("1".to_owned()),
            argument: Some(json!({"channel":"trades"})),
            message: "Subscribe failed, wrong URL or channel:trades doesn't exist.".to_owned(),
        }
    );
    assert_eq!(
        okx::classify_control_frame(r#"{"arg":{"channel":"trades"},"data":[]}"#),
        okx::OkxControlFrame::Data
    );
}

#[test]
fn kraken_spot_control_reads_its_envelope() {
    assert_eq!(
        kraken::classify_control_frame(kraken::KrakenWsRoute::Spot, r#"{"channel":"heartbeat"}"#),
        kraken::KrakenControlFrame::Heartbeat
    );
    assert_eq!(
        kraken::classify_control_frame(
            kraken::KrakenWsRoute::Spot,
            r#"{"channel":"heartbeat","method":5}"#
        ),
        kraken::KrakenControlFrame::Heartbeat
    );
    assert_eq!(
        kraken::classify_control_frame(
            kraken::KrakenWsRoute::Spot,
            r#"{"method":"subscribe","req_id":1,"success":true,"result":{"channel":"trade","symbol":"BTC/USD"}}"#
        ),
        kraken::KrakenControlFrame::SubscriptionSuccess {
            request_id: Some(1),
            subscribe: true,
            acknowledgement_key: Some(format!("{:?}|trade|BTC/USD", kraken::KrakenWsRoute::Spot)),
        }
    );
    assert_eq!(
        kraken::classify_control_frame(
            kraken::KrakenWsRoute::Spot,
            r#"{"method":"subscribe","success":true,"result":"not an object"}"#
        ),
        kraken::KrakenControlFrame::SubscriptionSuccess {
            request_id: None,
            subscribe: true,
            acknowledgement_key: None,
        }
    );
    assert_eq!(
        kraken::classify_control_frame(kraken::KrakenWsRoute::Spot, r#"{"\u006dethod":"pong"}"#),
        kraken::KrakenControlFrame::Pong
    );
    assert_eq!(
        kraken::classify_control_frame(
            kraken::KrakenWsRoute::Spot,
            r#"{"method":"subscribe","method":"pong"}"#
        ),
        kraken::KrakenControlFrame::Pong
    );
    assert_eq!(
        kraken::classify_control_frame(
            kraken::KrakenWsRoute::Spot,
            r#"{"channel":"trade","type":"update","data":[]}"#
        ),
        kraken::KrakenControlFrame::Data
    );
}

#[test]
fn kraken_futures_control_reads_its_envelope() {
    assert_eq!(
        kraken::classify_control_frame(kraken::KrakenWsRoute::Futures, r#"{"feed":"heartbeat"}"#),
        kraken::KrakenControlFrame::Heartbeat
    );
    assert_eq!(
        kraken::classify_control_frame(
            kraken::KrakenWsRoute::Futures,
            r#"{"event":"subscribed","feed":"book","product_ids":["PF_XBTUSD"]}"#
        ),
        kraken::KrakenControlFrame::SubscriptionSuccess {
            request_id: None,
            subscribe: true,
            acknowledgement_key: Some(format!(
                "{:?}|book|PF_XBTUSD",
                kraken::KrakenWsRoute::Futures
            )),
        }
    );
    assert_eq!(
        kraken::classify_control_frame(
            kraken::KrakenWsRoute::Futures,
            r#"{"feed":"book","product_id":"PF_XBTUSD","seq":1}"#
        ),
        kraken::KrakenControlFrame::Data
    );
    assert_eq!(
        kraken::classify_control_frame(
            kraken::KrakenWsRoute::Futures,
            r#"{"event":"subscribed","feed":"book""#
        ),
        kraken::KrakenControlFrame::Data
    );
}

#[test]
fn members_nested_129_levels_deep_are_read_without_a_depth_limit() {
    // `serde_json::Value` refuses a document nested this deep. The probe skips
    // an unknown member without a depth check, so the control frame classifies.
    let deep = format!("{}0{}", "[".repeat(129), "]".repeat(129));
    let unknown = format!(r#"{{"op":"disconnect","msg":"bye","extra":{deep}}}"#);
    assert!(serde_json::from_str::<serde_json::Value>(&unknown).is_err());
    assert_eq!(
        bybit::classify_control_frame(&unknown),
        bybit::BybitControlFrame::Disconnect {
            message: "bye".to_owned(),
        }
    );

    // A read member is borrowed without a depth check too, but the helper that
    // materializes it parses a `Value`, which refuses the member; it reads as
    // absent and the control decision stands.
    let read = format!(r#"{{"event":"subscribe","id":"1","arg":{deep}}}"#);
    assert!(serde_json::from_str::<serde_json::Value>(&read).is_err());
    assert_eq!(
        okx::classify_control_frame(&read),
        okx::OkxControlFrame::SubscriptionSuccess {
            request_id: Some("1".to_owned()),
            argument: None,
        }
    );
}

#[test]
fn a_lone_surrogate_escape_is_accepted() {
    // `serde_json::Value` rejects a lone surrogate. A skipped string's escapes
    // are consumed without pairing validation, so the frame classifies. A read
    // member whose raw text contains the escape is absent to a typed read,
    // while a nullness test sees it as present and non-null.
    let welcome = r#"{"type":"welcome","extra":"\ud800"}"#;
    assert!(serde_json::from_str::<serde_json::Value>(welcome).is_err());
    assert_eq!(
        kucoin::classify_control_frame(welcome),
        kucoin::KucoinControlFrame::Welcome
    );
    let read = r#"{"event":"subscribe","id":"1","arg":"\ud800"}"#;
    assert!(serde_json::from_str::<serde_json::Value>(read).is_err());
    assert_eq!(
        okx::classify_control_frame(read),
        okx::OkxControlFrame::SubscriptionSuccess {
            request_id: Some("1".to_owned()),
            argument: None,
        }
    );
    // Gate reads a member carrying the same escape only for nullness: the raw
    // token is not `null`, so the subscription is rejected; the typed read of
    // `error` is absent, so the message falls back to the default.
    let gate = r#"{"channel":"spot.trades","event":"subscribe","payload":["X"],"result":{"status":"success"},"error":"\ud800"}"#;
    assert!(serde_json::from_str::<serde_json::Value>(gate).is_err());
    assert_eq!(
        gateio::classify_control_frame(gate),
        gateio::GateControlFrame::Rejected {
            request_key: "spot.trades:X".to_owned(),
            message: "Gate subscription rejected".to_owned(),
        }
    );
}
