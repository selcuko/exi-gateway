//! Kraken's retained Futures ticker emits only families with stated inputs.
#![cfg(feature = "corpora")]

use exi_contract::v1;
use exi_venues::{
    venue::{parse_venue_decimal, RawVenueFrame},
    venue_registry,
};
use serde_json::Value;
fn retained_ticker() -> (Vec<u8>, Vec<u8>, i64) {
    let directory = exi_test::corpora::root().join("kraken/futures");
    let catalog = std::fs::read(directory.join("catalogs/000.body"))
        .expect("retained Kraken Futures catalog is readable");
    let framed = std::fs::read(directory.join("frames.bin"))
        .expect("retained Kraken Futures frames are readable");
    let frame_count = u32::from_le_bytes(
        framed[..4]
            .try_into()
            .expect("Kraken frame count has four bytes"),
    );
    let mut offset = 4_usize;
    for _ in 0..frame_count {
        let length = u32::from_le_bytes(
            framed[offset..offset + 4]
                .try_into()
                .expect("Kraken frame length has four bytes"),
        ) as usize;
        offset += 4;
        let payload = &framed[offset..offset + length];
        offset += length;
        let json: Value = serde_json::from_slice(payload).expect("retained Kraken frame is JSON");
        if json.get("feed").and_then(Value::as_str) != Some("ticker") {
            continue;
        }
        let fields = [
            "bid",
            "bid_size",
            "ask",
            "ask_size",
            "markPrice",
            "index",
            "relative_funding_rate",
            "openInterest",
            "last",
        ];
        if fields
            .iter()
            .all(|field| json.get(field).is_some_and(|value| !value.is_null()))
        {
            return (
                catalog,
                payload.to_vec(),
                json["time"].as_i64().expect("ticker time is an integer"),
            );
        }
    }
    panic!("retained Kraken Futures capture has no complete ticker frame");
}

/// Rule: each Kraken Futures ticker family uses its own stated fields.
/// Owner: the Kraken Futures ticker decoder.
/// Interface: `VenueFrameDecoder::decode` over a retained Kraken Futures ticker.
/// Inputs: the retained PF_ETHUSD ticker, with family fields removed in memory.
/// Must observe: remaining families, documented zero funding on perpetuals, and no
/// funding on dated contracts or events when no family inputs remain.
/// Proof limit: one retained ticker frame and its captured catalog.
#[test]
fn kraken_futures_ticker_emits_only_stated_families() {
    let (catalog, ticker, time_ms) = retained_ticker();
    let adapter = venue_registry::venue(v1::ExiVenue::Kraken)
        .expect("venue registry exposes the Kraken adapter");
    let receive = v1::Timestamp {
        epoch_value: time_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    };
    adapter
        .decode_catalog(
            v1::MarketType::Futures,
            &[catalog.as_slice()],
            receive.clone(),
        )
        .expect("retained Kraken Futures catalog decodes");

    let decode = |edited: &Value| {
        let payload = serde_json::to_vec(edited).expect("edited ticker encodes");
        let frame = RawVenueFrame::new(
            v1::ExiVenue::Kraken,
            v1::MarketType::Futures,
            1,
            &receive,
            &payload,
        )
        .expect("edited retained ticker is a valid venue frame");
        adapter
            .decoder(v1::MarketType::Futures)
            .decode(frame)
            .expect("edited retained ticker decodes")
    };
    let decode_families = |edited: &Value| {
        decode(edited)
            .iter()
            .map(|event| {
                event
                    .contract()
                    .feed_key
                    .as_ref()
                    .expect("ticker event has a feed key")
                    .family
            })
            .collect::<Vec<_>>()
    };
    let family_codes = |families: &[v1::EventFamily]| {
        families
            .iter()
            .map(|family| *family as i32)
            .collect::<Vec<_>>()
    };

    for missing_side in ["bid", "ask"] {
        let mut edited: Value =
            serde_json::from_slice(&ticker).expect("retained Kraken ticker is JSON");
        assert!(
            edited
                .as_object_mut()
                .expect("ticker frame is an object")
                .remove(missing_side)
                .is_some(),
            "retained ticker has {missing_side} before editing"
        );
        assert_eq!(
            decode_families(&edited),
            family_codes(&[
                v1::EventFamily::MarkPrice,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::FundingRate,
                v1::EventFamily::OpenInterest,
                v1::EventFamily::TickerStats,
            ]),
            "a missing {missing_side} yields the other five families in order"
        );
    }

    let missing_family_cases: [(&[&str], &[v1::EventFamily]); 3] = [
        (
            &["markPrice"],
            &[
                v1::EventFamily::Bbo,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::FundingRate,
                v1::EventFamily::OpenInterest,
                v1::EventFamily::TickerStats,
            ],
        ),
        (
            &["openInterest"],
            &[
                v1::EventFamily::Bbo,
                v1::EventFamily::MarkPrice,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::FundingRate,
                v1::EventFamily::TickerStats,
            ],
        ),
        (
            &["last", "change", "high", "low", "volume", "volumeQuote"],
            &[
                v1::EventFamily::Bbo,
                v1::EventFamily::MarkPrice,
                v1::EventFamily::IndexPrice,
                v1::EventFamily::FundingRate,
                v1::EventFamily::OpenInterest,
            ],
        ),
    ];
    for (missing_fields, expected_families) in missing_family_cases {
        let mut edited: Value =
            serde_json::from_slice(&ticker).expect("retained Kraken ticker is JSON");
        let object = edited.as_object_mut().expect("ticker frame is an object");
        for field in missing_fields {
            object.remove(*field);
        }
        assert_eq!(
            decode_families(&edited),
            family_codes(expected_families),
            "removing {missing_fields:?} yields only the remaining families"
        );
    }

    let mut zero_funding: Value =
        serde_json::from_slice(&ticker).expect("retained Kraken ticker is JSON");
    for field in [
        "funding_rate",
        "funding_rate_prediction",
        "relative_funding_rate",
        "relative_funding_rate_prediction",
        "next_funding_rate_time",
    ] {
        assert!(zero_funding
            .as_object_mut()
            .unwrap()
            .remove(field)
            .is_some());
    }
    assert_eq!(
        decode_families(&zero_funding),
        family_codes(&[
            v1::EventFamily::Bbo,
            v1::EventFamily::MarkPrice,
            v1::EventFamily::IndexPrice,
            v1::EventFamily::FundingRate,
            v1::EventFamily::OpenInterest,
            v1::EventFamily::TickerStats,
        ]),
        "omitted zero funding retains all six families in order"
    );
    let events = decode(&zero_funding);
    let Some(v1::normalized_event_payload::Payload::FundingRate(funding)) = events[3]
        .contract()
        .payload
        .as_ref()
        .and_then(|payload| payload.payload.as_ref())
    else {
        panic!("perpetual ticker must publish funding");
    };
    assert_eq!(funding.rate, Some(parse_venue_decimal(b"0").unwrap()));
    assert!(funding.predicted_rate.is_none());
    assert!(funding.funding_time.is_none());

    // The retained catalog identifies this contract as dated.
    zero_funding["product_id"] = Value::from("FF_ETHUSD_261225");
    zero_funding["tag"] = Value::from("quarter");
    assert_eq!(
        decode_families(&zero_funding),
        family_codes(&[
            v1::EventFamily::Bbo,
            v1::EventFamily::MarkPrice,
            v1::EventFamily::IndexPrice,
            v1::EventFamily::OpenInterest,
            v1::EventFamily::TickerStats,
        ]),
        "a dated ticker publishes no funding event"
    );

    let mut empty: Value = serde_json::from_slice(&ticker).expect("retained Kraken ticker is JSON");
    for field in [
        "bid",
        "bid_size",
        "ask",
        "ask_size",
        "markPrice",
        "index",
        "relative_funding_rate",
        "relative_funding_rate_prediction",
        "next_funding_rate_time",
        "openInterest",
        "last",
        "change",
        "high",
        "low",
        "volume",
        "volumeQuote",
    ] {
        empty
            .as_object_mut()
            .expect("ticker frame is an object")
            .remove(field);
    }
    assert!(decode_families(&empty).is_empty());
}
