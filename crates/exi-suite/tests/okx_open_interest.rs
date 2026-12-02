//! Retained OKX coin and USD values keep their units through EXI.
#![cfg(feature = "corpora")]

use exi_capture::evidence;
use exi_contract::{v1, ValidateContract};
use exi_venues::venue::supplement_seam::SupplementVenue;
use exi_venues::venue::{parse_venue_decimal, RawVenueFrame, VenueFrameDecoder};
use exi_venues::venue_registry::okx;
use prost::Message;
use serde_json::Value;

fn checked_event(event: &exi_venues::UnsequencedMarketEvent) {
    let mut event = event.contract().clone();
    event.identity = Some(v1::EventIdentity {
        producer: Some(v1::ProducerIdentity {
            instance_id: "exi-suite".to_owned(),
        }),
        feed_sequence: 1,
    });
    event.validate_contract().unwrap();
}

/// OKX states contracts, coin and USD independently, with no USDT quote value.
/// These retained WebSocket and REST answers must validate.
#[test]
fn okx_open_interest_keeps_usd_separate_from_absent_quote() {
    let corpus = evidence::read(&exi_test::corpora::root().join("okx/futures-20261008")).unwrap();
    let observed = corpus.catalog_time.as_ref().unwrap().clone();
    okx::decode_catalog(v1::MarketType::Futures, &corpus.catalogs[0], observed).unwrap();
    let mut decoder = okx::OkxFrameDecoder;
    let mut checked = 0;
    for retained in &corpus.frames {
        let raw: Value = serde_json::from_slice(&retained.payload).unwrap();
        if raw["arg"]["channel"] != "open-interest" || !raw["data"].is_array() {
            continue;
        }
        let frame = RawVenueFrame::new(
            v1::ExiVenue::Okx,
            v1::MarketType::Futures,
            retained.connection.1,
            &retained.receive,
            &retained.payload,
        )
        .unwrap();
        let events = decoder.decode(frame).unwrap();
        for (event, source) in events.iter().zip(raw["data"].as_array().unwrap()) {
            let v1::normalized_event_payload::Payload::OpenInterest(value) = event
                .contract()
                .payload
                .as_ref()
                .unwrap()
                .payload
                .as_ref()
                .unwrap()
            else {
                panic!("open-interest channel must publish open interest");
            };
            assert!(value.open_interest_quote.is_none());
            let coin = parse_venue_decimal(source["oiCcy"].as_str().unwrap().as_bytes()).unwrap();
            let usd = source["oiUsd"].as_str().unwrap();
            assert_eq!(value.open_interest.as_ref(), Some(&coin));
            let mut expected = Vec::new();
            prost::encoding::message::encode(1, &coin, &mut expected);
            prost::encoding::message::encode(
                3,
                &parse_venue_decimal(usd.as_bytes()).unwrap(),
                &mut expected,
            );
            assert_eq!(value.encode_to_vec(), expected);
            checked_event(event);
            checked += 1;
        }
    }
    assert_eq!(checked, 12);

    let body = exi_test::corpora::read("rest/okx-futures-20261012/responses/0006.body");
    let source: Value = serde_json::from_slice(&body).unwrap();
    let receive = evidence::receive_timestamp_ms(1_791_817_753_000);
    let feed =
        exi_contract::parse_feed_id("feed://okx/futures/ETHUSDT/oi_history?interval=1d").unwrap();
    let frame = RawVenueFrame::new(
        v1::ExiVenue::Okx,
        v1::MarketType::Futures,
        1,
        &receive,
        &body,
    )
    .unwrap();
    let events = SupplementVenue::decode(&okx::Adapter, frame, None, &feed).unwrap();
    // The polled feed publishes only the newest closed period.
    assert_eq!(events.len(), 1);
    for (event, source) in events.iter().zip(source["data"].as_array().unwrap()) {
        let v1::normalized_event_payload::Payload::OiHistory(value) = event
            .contract()
            .payload
            .as_ref()
            .unwrap()
            .payload
            .as_ref()
            .unwrap()
        else {
            panic!("OI history must publish OI history");
        };
        assert!(value.open_interest_quote.is_none());
        assert!(value.open_interest_quote_origin.is_none());
        let coin = parse_venue_decimal(source[2].as_str().unwrap().as_bytes()).unwrap();
        let usd = source[3].as_str().unwrap();
        assert_eq!(value.open_interest.as_ref(), Some(&coin));
        let mut expected = Vec::new();
        prost::encoding::string::encode(1, &"1d".to_owned(), &mut expected);
        prost::encoding::message::encode(2, &coin, &mut expected);
        prost::encoding::message::encode(
            5,
            &parse_venue_decimal(usd.as_bytes()).unwrap(),
            &mut expected,
        );
        assert_eq!(value.encode_to_vec(), expected);
        checked_event(event);

        let mut payload = event.contract().payload.as_ref().unwrap().clone();
        let Some(v1::normalized_event_payload::Payload::OiHistory(value)) = &mut payload.payload
        else {
            unreachable!()
        };
        value.open_interest_quote_origin = Some(v1::ValueOrigin::Derived as i32);
        assert!(
            payload.validate_contract().is_err(),
            "quote origin requires a quote value"
        );
    }
}
