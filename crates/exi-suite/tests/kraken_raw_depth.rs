//! Kraken's native-full book must serve exact bounded consumer views.
#![cfg(feature = "corpora")]

use exi_contract::{v1, ValidateContract};
use exi_venues::venue::{
    format_venue_decimal, parse_venue_decimal, NativeBook, RawVenueFrame, VenueFrameDecoder,
};
use exi_venues::venue_registry::kraken;
use futures_util::StreamExt;
use serde_json::Value;
use std::sync::Arc;

#[path = "../../exi-gateway/src/book_delivery.rs"]
mod book_delivery;

fn check_level(level: &v1::DepthLevel, source: &Value) {
    for (actual, field) in [(&level.price, "price"), (&level.quantity, "qty")] {
        let actual = actual.as_ref().unwrap();
        let expected = parse_venue_decimal(source[field].to_string().as_bytes()).unwrap();
        assert_eq!(
            format_venue_decimal(actual).unwrap(),
            format_venue_decimal(&expected).unwrap(),
            "the raw relay must preserve Kraken's {field}"
        );
    }
}

#[tokio::test]
async fn kraken_full_book_preserves_every_snapshot_level_and_raw_update() {
    let receive = v1::Timestamp {
        epoch_value: 1_792_702_378_588,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    };
    let observed_at = v1::Timestamp {
        kind: v1::TimestampKind::Producer as i32,
        ..receive.clone()
    };
    kraken::decode_catalog(
        v1::MarketType::Futures,
        &exi_test::corpora::read("kraken/futures-20261008/catalogs/000.body"),
        receive.clone(),
    )
    .unwrap();
    let instrument = v1::InstrumentIdentity {
        instrument_id: "instrument://kraken/futures/PFXBTUSD".to_owned(),
        venue: v1::ExiVenue::Kraken as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "PFXBTUSD".to_owned(),
    };
    let feeds: Vec<_> = [v1::EventFamily::DepthDelta, v1::EventFamily::DepthSnapshot]
        .into_iter()
        .map(|family| v1::FeedKey {
            instrument: Some(instrument.clone()),
            family: family as i32,
            parameters: Some(v1::FeedParameters {
                depth_extent: Some(v1::DepthExtent::NativeFull as i32),
                ..Default::default()
            }),
        })
        .collect();
    let consumer_depth = 100;
    let request = v1::BookSubscriptionRequest {
        instrument: Some(instrument.clone()),
        depth: Some(v1::book_subscription_request::Depth::LevelsPerSide(
            consumer_depth,
        )),
        minimum_publish_interval: Some(v1::Duration {
            duration_value: 1,
            unit: v1::TimeUnit::Nanoseconds as i32,
        }),
        demand_class: v1::DemandClass::Ordinary as i32,
    };
    request.validate_contract().unwrap();
    for feed in &feeds {
        kraken::topic_for_feed(feed).expect("the complete book must be subscribable");
    }
    let mut decoder = kraken::KrakenFrameDecoder::default();
    decoder.retain_feeds(&feeds);
    let bytes = exi_test::corpora::read("history/kraken-full-book-20261022/book.bin");
    let count = u32::from_le_bytes(bytes[..4].try_into().unwrap());
    let mut offset = 4;
    for index in 0..count {
        let size = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;
        let body = &bytes[offset..offset + size];
        offset += size;
        let source: Value = serde_json::from_slice(body).unwrap();
        let frame = RawVenueFrame::new(
            v1::ExiVenue::Kraken,
            v1::MarketType::Futures,
            1,
            &receive,
            body,
        )
        .unwrap();
        let events = decoder.decode(frame).unwrap();
        assert_eq!(events.len(), 1, "every venue book frame must be relayed");
        let mut event = events[0].contract().clone();
        event.identity = Some(v1::EventIdentity {
            producer: Some(v1::ProducerIdentity {
                instance_id: "exi-suite".to_owned(),
            }),
            feed_sequence: u64::from(index) + 1,
        });
        event.validate_contract().unwrap();
        assert_eq!(event.source_sequence_first, source["seq"].as_u64());
        assert_eq!(event.source_sequence_last, source["seq"].as_u64());
        assert!(event.source_timestamps.iter().any(|timestamp| {
            timestamp.unit == v1::TimeUnit::Milliseconds as i32
                && Some(timestamp.epoch_value) == source["timestamp"].as_i64()
        }));
        assert_eq!(
            event
                .feed_key
                .as_ref()
                .unwrap()
                .parameters
                .as_ref()
                .unwrap()
                .depth_extent,
            Some(v1::DepthExtent::NativeFull as i32)
        );
        let NativeBook::Current {
            levels,
            point,
            retained_levels_per_side,
        } = decoder.native_book(&instrument).unwrap()
        else {
            panic!("Kraken's captured native-full source must maintain a book");
        };
        assert_eq!(retained_levels_per_side, None);
        let full = levels.snapshot();
        assert!(full.bids().windows(2).all(|pair| pair[0].0 > pair[1].0));
        assert!(full.asks().windows(2).all(|pair| pair[0].0 < pair[1].0));
        let source_snapshot = v1::BookSnapshot {
            instrument: Some(instrument.clone()),
            state: v1::BookState::Current as i32,
            bid_levels: full
                .bids()
                .iter()
                .map(|(price, quantity)| v1::DepthLevel {
                    price: Some(price.as_wire().clone()),
                    quantity: Some(quantity.as_wire().clone()),
                    source_sequence: None,
                })
                .collect(),
            ask_levels: full
                .asks()
                .iter()
                .map(|(price, quantity)| v1::DepthLevel {
                    price: Some(price.as_wire().clone()),
                    quantity: Some(quantity.as_wire().clone()),
                    source_sequence: None,
                })
                .collect(),
            venue_timestamps: point.venue_timestamps.clone(),
            venue_sequence: point.venue_sequence,
            source_received_at: Some(point.received_at.clone()),
            coverage: Some(v1::BookCoverage {
                bids_complete: true,
                asks_complete: true,
                bid_floor: None,
                ask_ceiling: None,
            }),
            problem: None,
            observed_at: Some(observed_at.clone()),
            resync_count: 0,
        };
        source_snapshot.validate_contract().unwrap();
        let (publisher, mut subscription) = book_delivery::book_view(&request).unwrap();
        subscription.on_release(|| {});
        if let Some(waker) = publisher
            .stage(Arc::new(v1::BookStreamItem {
                item: Some(v1::book_stream_item::Item::Snapshot(source_snapshot)),
            }))
            .unwrap()
        {
            waker.wake();
        }
        let item = subscription
            .next()
            .await
            .expect("StreamBook publishes the current bounded view")
            .expect("StreamBook consumer view is available");
        let Some(v1::book_stream_item::Item::Snapshot(consumer_snapshot)) = item.item else {
            panic!("StreamBook publishes a bounded book snapshot");
        };
        consumer_snapshot.validate_contract().unwrap();
        assert_eq!(
            consumer_snapshot.bid_levels.len(),
            full.bids().len().min(consumer_depth as usize)
        );
        assert_eq!(
            consumer_snapshot.ask_levels.len(),
            full.asks().len().min(consumer_depth as usize)
        );
        for (received, (price, quantity)) in
            consumer_snapshot.bid_levels.iter().zip(full.bids().iter())
        {
            assert_eq!(received.price.as_ref(), Some(price.as_wire()));
            assert_eq!(received.quantity.as_ref(), Some(quantity.as_wire()));
        }
        for (received, (price, quantity)) in
            consumer_snapshot.ask_levels.iter().zip(full.asks().iter())
        {
            assert_eq!(received.price.as_ref(), Some(price.as_wire()));
            assert_eq!(received.quantity.as_ref(), Some(quantity.as_wire()));
        }
        match event.payload.as_ref().unwrap().payload.as_ref().unwrap() {
            v1::normalized_event_payload::Payload::DepthSnapshot(snapshot) => {
                assert_eq!(levels.bid_depth(), 1_679);
                assert_eq!(levels.ask_depth(), 1_468);
                for (levels, side) in [
                    (&snapshot.bid_levels, "bids"),
                    (&snapshot.ask_levels, "asks"),
                ] {
                    let raw = source[side].as_array().unwrap();
                    assert_eq!(levels.len(), raw.len(), "every venue level must survive");
                    for (level, row) in levels.iter().zip(raw) {
                        check_level(level, row);
                    }
                }
                for (levels, side) in [
                    (&consumer_snapshot.bid_levels, "bids"),
                    (&consumer_snapshot.ask_levels, "asks"),
                ] {
                    let raw = source[side].as_array().unwrap();
                    for (level, row) in levels.iter().zip(raw.iter().take(consumer_depth as usize))
                    {
                        check_level(level, row);
                    }
                }
            }
            v1::normalized_event_payload::Payload::DepthDelta(delta) => {
                let (changed, unchanged) = if source["side"] == "buy" {
                    (&delta.bid_levels, &delta.ask_levels)
                } else {
                    (&delta.ask_levels, &delta.bid_levels)
                };
                assert!(unchanged.is_empty());
                assert_eq!(changed.len(), 1, "relay only the venue's changed level");
                check_level(&changed[0], &source);
            }
            _ => panic!("a book frame must publish depth"),
        }
        // Retaining the same demand must keep the book behind a native-full feed.
        decoder.retain_feeds(&feeds);
    }
}
