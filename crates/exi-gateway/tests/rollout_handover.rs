//! A successor EXI's handover of a Kraken futures book from its predecessor,
//! driven through the hub's relay entry points as the rollout handshake drives
//! them.
//!
//! Kraken documents the book channel's `seq` as "The subscription message
//! sequence number"
//! (<https://docs.kraken.com/exchange/api-reference/futures-websocket/book>),
//! and each subscription carries one product. The predecessor's and the
//! successor's connections can number the same update differently, so the
//! number does not identify an update across connections, and the handover
//! matches their updates by content, as `docs/venues/kraken.md` states.

use exi_contract::v1;
use exi_gateway::demand::{AdmittedFeed, DemandClass, DemandManager, StreamAdmission};
use exi_gateway::market_hub::{HubSubscription, MarketStreamHub, MarketStreamLimits};
use exi_gateway::market_stream::UnsequencedMarketEvent;
use futures_util::task::noop_waker;
use futures_util::Stream;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

const DELTA_FEED: &str = "feed://kraken/futures/PFXBTUSD/depth_delta?depth_extent=native_full";
const SUCCESSOR: &str = "kraken-handover-successor-exi";
const PREDECESSOR: &str = "kraken-handover-predecessor-exi";

fn delta_key() -> v1::FeedKey {
    exi_contract::parse_feed_id(DELTA_FEED).expect("a canonical Kraken futures delta feed")
}

fn producer(instance_id: &str) -> v1::ProducerIdentity {
    v1::ProducerIdentity {
        instance_id: instance_id.to_owned(),
    }
}

fn decimal(value: u8) -> v1::ExactDecimal {
    v1::ExactDecimal {
        unscaled: vec![value],
        scale: 0,
    }
}

fn milliseconds(value: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}

/// One Kraken futures book update as a connection reports it: one bid level,
/// numbered `seq` on that connection.
fn update(seq: u64, quantity: u8, connection_epoch: u64) -> v1::NormalizedMarketEvent {
    v1::NormalizedMarketEvent {
        identity: None,
        feed_key: Some(delta_key()),
        conflation: None,
        source_kind: v1::SourceKind::Websocket as i32,
        source_channel: Some(v1::SourceChannel::KrakenFuturesBook as i32),
        connection_epoch,
        source_sequence_first: Some(seq),
        source_sequence_last: Some(seq),
        source_sequence_previous: Some(seq - 1),
        source_timestamps: vec![milliseconds(
            1_800_000_000_000,
            v1::TimestampKind::SourceEvent,
        )],
        receive_timestamp: Some(milliseconds(1_800_000_000_005, v1::TimestampKind::Receive)),
        payload: Some(v1::NormalizedEventPayload {
            payload: Some(v1::normalized_event_payload::Payload::DepthDelta(
                v1::DepthDeltaPayload {
                    bid_levels: vec![v1::DepthLevel {
                        price: Some(decimal(5)),
                        quantity: Some(decimal(quantity)),
                        source_sequence: None,
                    }],
                    ask_levels: Vec::new(),
                },
            )),
        }),
    }
}

/// The predecessor's stream item for `event`, its first on the feed.
fn relayed(mut event: v1::NormalizedMarketEvent) -> v1::MarketStreamItem {
    event.identity = Some(v1::EventIdentity {
        producer: Some(producer(PREDECESSOR)),
        feed_sequence: 1,
    });
    v1::MarketStreamItem {
        item: Some(v1::market_stream_item::Item::Event(Box::new(event))),
    }
}

fn subscribe(hub: &MarketStreamHub) -> HubSubscription {
    let feeds = vec![AdmittedFeed {
        feed_key: delta_key(),
        conflatable: false,
        refresh_interval: None,
        open_span_candle: false,
    }];
    let interest = Arc::new(DemandManager::new([v1::ExiVenue::Kraken]))
        .open_stream(DemandClass::Ordinary, &feeds)
        .expect("the stream opens");
    hub.subscribe(
        "kraken-handover-consumer".to_owned(),
        StreamAdmission {
            results: Vec::new(),
            feeds,
        },
        interest,
    )
    .expect("the consumer subscribes")
}

/// Everything the consumer holds now.
fn drain(subscription: &mut HubSubscription) -> Vec<v1::MarketStreamItem> {
    let waker = noop_waker();
    let mut context = Context::from_waker(&waker);
    let mut items = Vec::new();
    loop {
        match Stream::poll_next(Pin::new(&mut *subscription), &mut context) {
            Poll::Ready(Some(Ok(delivery))) => items.push(delivery.into_owned_item()),
            Poll::Ready(Some(Err(status))) => panic!("the consumer's stream failed: {status}"),
            Poll::Ready(None) | Poll::Pending => break,
        }
    }
    items
}

/// What the consumer of the delta feed receives once the predecessor relayed
/// `predecessor` and the successor's own connection reported `own`.
fn hand_over(
    predecessor: v1::NormalizedMarketEvent,
    own: v1::NormalizedMarketEvent,
) -> Vec<v1::MarketStreamItem> {
    let hub = MarketStreamHub::new(producer(SUCCESSOR), MarketStreamLimits::new(256, 1 << 20))
        .expect("the hub starts");
    let mut subscription = subscribe(&hub);
    let feeds = [delta_key()];
    hub.begin_relay(&feeds).expect("the relay begins");
    hub.relay_admitted(&feeds)
        .expect("the predecessor admits the relay");
    drain(&mut subscription);
    hub.relay_item(relayed(predecessor))
        .expect("the predecessor's update is relayed");
    let held = hub
        .publish(UnsequencedMarketEvent::new(own).expect("a valid own draft"))
        .expect("the own update is taken");
    assert!(held.is_none(), "the handover holds the own update");
    hub.end_relay(&feeds).expect("the relay ends");
    drain(&mut subscription)
        .into_iter()
        .filter(on_delta_feed)
        .collect()
}

fn on_delta_feed(item: &v1::MarketStreamItem) -> bool {
    use v1::market_stream_item::Item;

    let key = match item.item.as_ref() {
        Some(Item::Event(event)) => event.feed_key.as_ref(),
        Some(Item::Gap(gap)) => gap.namespace.as_ref().and_then(|n| n.feed_key.as_ref()),
        Some(Item::Connection(connection)) => connection
            .namespace
            .as_ref()
            .and_then(|n| n.feed_key.as_ref()),
        Some(Item::Reset(reset)) => reset.namespace.as_ref().and_then(|n| n.feed_key.as_ref()),
        _ => None,
    };
    key == Some(&delta_key())
}

/// Each update's producer and bid quantity, and whether the handover reported
/// a gap or a continuous succession.
#[derive(Debug, Default, PartialEq, Eq)]
struct Observed {
    updates: Vec<(String, Vec<u8>)>,
    gap: bool,
    succession: bool,
}

fn observe(items: &[v1::MarketStreamItem]) -> Observed {
    use v1::market_stream_item::Item;

    let mut observed = Observed::default();
    for item in items {
        match item.item.as_ref() {
            Some(Item::Event(event)) => {
                let producer = event
                    .identity
                    .as_ref()
                    .and_then(|identity| identity.producer.as_ref())
                    .map(|producer| producer.instance_id.clone())
                    .unwrap_or_default();
                let Some(v1::normalized_event_payload::Payload::DepthDelta(delta)) = event
                    .payload
                    .as_ref()
                    .and_then(|payload| payload.payload.as_ref())
                else {
                    panic!("the delta feed carries depth deltas")
                };
                let quantity = delta.bid_levels[0]
                    .quantity
                    .as_ref()
                    .expect("a stated quantity")
                    .unscaled
                    .clone();
                observed.updates.push((producer, quantity));
            }
            Some(Item::Gap(gap)) => {
                observed.gap |= gap.cause == v1::FeedGapCause::ConnectionReplaced as i32;
            }
            Some(Item::Connection(connection)) => {
                observed.succession |= connection.succession.is_some()
                    && connection.continuity == v1::FeedContinuityState::Continuous as i32;
            }
            _ => {}
        }
    }
    observed
}

/// The successor's update carries the number the predecessor's connection gave
/// a different update, as when the two connections number 49 apart. The number
/// does not identify an update across connections, so they do not match: the
/// consumer is told of the gap and receives the successor's update after it.
#[test]
fn an_equal_seq_with_other_content_is_not_a_match() {
    let items = hand_over(update(7, 1, 3), update(7, 2, 1));
    assert_eq!(
        observe(&items),
        Observed {
            updates: vec![
                (PREDECESSOR.to_owned(), vec![1]),
                (SUCCESSOR.to_owned(), vec![2]),
            ],
            gap: true,
            succession: false,
        },
        "{items:?}"
    );
}

/// The same update reaches both connections under numbers 49 apart. It matches
/// by content: the feed continues the predecessor's namespace, and the consumer
/// receives the update once.
#[test]
fn the_same_update_on_another_connection_matches_by_content() {
    let items = hand_over(update(7, 1, 3), update(56, 1, 1));
    assert_eq!(
        observe(&items),
        Observed {
            updates: vec![(PREDECESSOR.to_owned(), vec![1])],
            gap: false,
            succession: true,
        },
        "{items:?}"
    );
}
