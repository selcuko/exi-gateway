//! Kraken's retained CELR/USD catalog proves that Spot checksums use pair
//! decimals and keep the documented lexeme of small and leading-zero values,
//! without sharing the process-global Kraken catalog with the venue builder
//! tests.
#![cfg(feature = "corpora")]

use exi_contract::v1;
use exi_venues::venue::{RawVenueFrame, VenueDecodeError, VenueFrameDecoder};
use exi_venues::venue_registry;
use std::path::PathBuf;

fn celr_directory() -> PathBuf {
    exi_test::corpora::root().join("kraken/spot-celr-20261022")
}

/// A Spot decoder for CELR/USD at ten levels, after loading the retained
/// CELRUSD AssetPairs row (`pair_decimals=7`, `lot_decimals=8`).
fn celr_book_decoder() -> Box<dyn VenueFrameDecoder> {
    let catalog = std::fs::read(celr_directory().join("catalogs/000.body"))
        .expect("retained Kraken CELR catalog is readable");
    let adapter = venue_registry::venue(v1::ExiVenue::Kraken)
        .expect("venue registry exposes the Kraken adapter");
    let snapshot = adapter
        .decode_catalog(
            v1::MarketType::Spot,
            &[catalog.as_slice()],
            v1::Timestamp {
                epoch_value: 1_792_695_026_143,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
        )
        .expect("retained Kraken CELR catalog decodes");
    let instrument = snapshot
        .instruments
        .into_iter()
        .find_map(|record| {
            record
                .instrument
                .filter(|instrument| instrument.venue_symbol == "CELRUSD")
        })
        .expect("retained Kraken catalog contains CELRUSD");
    let feed = |family| v1::FeedKey {
        instrument: Some(instrument.clone()),
        family: family as i32,
        parameters: Some(v1::FeedParameters {
            depth_levels: Some(10),
            ..Default::default()
        }),
    };
    let mut decoder = adapter.decoder(v1::MarketType::Spot);
    decoder.retain_feeds(&[
        feed(v1::EventFamily::DepthDelta),
        feed(v1::EventFamily::DepthSnapshot),
    ]);
    decoder
}

fn decode_book(
    decoder: &mut dyn VenueFrameDecoder,
    payload: &[u8],
) -> Result<Vec<exi_venues::UnsequencedMarketEvent>, VenueDecodeError> {
    let receive = v1::Timestamp {
        epoch_value: 1_792_695_051_112,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    };
    let frame = RawVenueFrame::new(
        v1::ExiVenue::Kraken,
        v1::MarketType::Spot,
        1,
        &receive,
        payload,
    )
    .expect("Kraken book frame is valid");
    decoder.decode(frame)
}

fn publishes_snapshot(events: &[exi_venues::UnsequencedMarketEvent]) -> bool {
    events.iter().any(|event| {
        matches!(
            event
                .contract()
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref()),
            Some(v1::normalized_event_payload::Payload::DepthSnapshot(_))
        )
    })
}

/// Rule: Kraken formats Spot book prices at `pair_decimals` when validating
/// the venue checksum.
/// Owner: the Kraken Spot catalog and public book decoder.
/// Interface: `PublicVenue::decode_catalog` and `VenueFrameDecoder::decode`.
/// Inputs: Kraken's retained CELRUSD AssetPairs row and CELR/USD WebSocket v2
/// book snapshot, where `pair_decimals=7` and `tick_size=0.000001`.
/// Must observe: the retained snapshot passes its venue checksum and publishes
/// one depth snapshot.
/// Proof limit: the retained CELR/USD catalog row and one ten-level snapshot.
#[test]
fn kraken_celr_book_checksum_uses_pair_decimals() {
    let mut decoder = celr_book_decoder();
    let framed = std::fs::read(celr_directory().join("frames.bin"))
        .expect("retained Kraken CELR frames are readable");
    let frame_count = u32::from_le_bytes(
        framed[0..4]
            .try_into()
            .expect("Kraken frame count has four bytes"),
    );
    let mut offset = 4_usize;
    let mut book = None;
    for _ in 0..frame_count {
        let length = u32::from_le_bytes(
            framed[offset..offset + 4]
                .try_into()
                .expect("Kraken frame length has four bytes"),
        ) as usize;
        offset += 4;
        let payload = &framed[offset..offset + length];
        offset += length;
        let json: serde_json::Value =
            serde_json::from_slice(payload).expect("retained Kraken frame is JSON");
        if json.get("channel").and_then(serde_json::Value::as_str) == Some("book") {
            book = Some(payload);
        }
    }
    assert_eq!(
        offset,
        framed.len(),
        "Kraken frame corpus has trailing bytes"
    );
    let events = decode_book(
        decoder.as_mut(),
        book.expect("retained Kraken subscription contains a book snapshot"),
    )
    .expect("retained Kraken CELR snapshot passes its checksum");
    assert!(
        publishes_snapshot(&events),
        "Kraken CELR snapshot published no depth snapshot"
    );
}

/// CRC-32 (IEEE 802.3), the checksum Kraken's WebSocket v2 book states.
fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// One checksum component: the value written at its catalog precision, as
/// `docs/venues/kraken.md` (§ Spot book checksum) states, then its decimal
/// point removed and its leading zeros dropped, as Kraken's WebSocket v2 book
/// checksum guide states.
fn checksum_component(at_precision: &str) -> String {
    at_precision
        .replace('.', "")
        .trim_start_matches('0')
        .to_owned()
}

/// Rule: a Kraken Spot checksum component is the value at its catalog
/// precision (`docs/venues/kraken.md`, § Spot book checksum) with its point
/// and leading zeros removed (Kraken's WebSocket v2 book checksum guide), also
/// for a quantity of 1e-8, a quantity below one and a whole-number quantity.
/// Owner: the Kraken Spot public book decoder.
/// Interface: `VenueFrameDecoder::decode`.
/// Inputs: the retained CELRUSD AssetPairs row (`pair_decimals=7`,
/// `lot_decimals=8`) and one constructed two-level snapshot. All four prices
/// need leading zeros dropped, and 0.00001 and 0.000009 also need trailing
/// zeros added; the quantities are 0.00000001, 0.5, 1500 and 2500.
/// Must observe: the snapshot carrying the checksum computed from those two
/// rules passes and publishes a depth snapshot; the same snapshot with that
/// checksum plus one still publishes its depth snapshot unchanged, and its
/// delta feed reports a break.
/// Proof limit: one constructed CELR/USD snapshot with two levels per side, not
/// a venue observation; two of its prices lie off CELR/USD's tick size.
#[test]
fn kraken_spot_checksum_keeps_small_and_leading_zero_lexemes() {
    // Asks in ascending and bids in descending price order, each written at
    // pair_decimals (price) and lot_decimals (quantity).
    let asks = [("0.0000100", "0.50000000"), ("0.0000101", "1500.00000000")];
    let bids = [("0.0000099", "0.00000001"), ("0.0000090", "2500.00000000")];
    let mut input = String::new();
    for (price, quantity) in asks.iter().chain(&bids) {
        input.push_str(&checksum_component(price));
        input.push_str(&checksum_component(quantity));
    }
    assert_eq!(input, "1005000000010115000000000099190250000000000");
    let checksum = crc32(input.as_bytes());
    // The constructed frame writes its numbers without padding zeros. The
    // retained Kraken frames carry them, while the example in Kraken's v2 book
    // reference omits them; its MATIC/USD checksum 2439117997 matches only with
    // prices padded to 4 decimals and quantities to 8
    // (https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/book).
    // EXI pads each value to its catalog precision before the checksum.
    let frame = |checksum: u32| {
        format!(
            concat!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"CELR/USD","#,
                r#""bids":[{{"price":0.0000099,"qty":0.00000001}},{{"price":0.000009,"qty":2500}}],"#,
                r#""asks":[{{"price":0.00001,"qty":0.5}},{{"price":0.0000101,"qty":1500}}],"#,
                r#""checksum":{},"timestamp":"2026-10-22T18:50:48.616108Z"}}]}}"#
            ),
            checksum
        )
    };

    let events = decode_book(celr_book_decoder().as_mut(), frame(checksum).as_bytes())
        .expect("the snapshot carrying the expected checksum is accepted");
    assert!(
        publishes_snapshot(&events),
        "the accepted Kraken snapshot published no depth snapshot"
    );

    let mut decoder = celr_book_decoder();
    let relayed = decode_book(decoder.as_mut(), frame(checksum.wrapping_add(1)).as_bytes())
        .expect("a snapshot with a wrong checksum is still relayed");
    assert!(
        publishes_snapshot(&relayed),
        "a refused Kraken snapshot must still publish its depth snapshot"
    );
    assert!(
        !decoder.take_broken_chains().is_empty(),
        "a refused Kraken ladder must report its delta feed broken"
    );
}
