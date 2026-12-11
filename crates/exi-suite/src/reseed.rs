//! A successor EXI gives its consumer a fresh book after a rollout handover,
//! for a depth book whose sequence each connection numbers on its own.
//!
//! Two unmodified EXIs run over controlled loopback venues that play a
//! retained Kraken futures capture: a predecessor, and a successor whose
//! rollout handshake plan names it. A consumer streams the book's delta feed
//! from the successor. Both venues send the capture's snapshot and the updates
//! after it; the predecessor's reach the consumer through the relay. The
//! predecessor then stops, so the feed hands over, and the successor subscribes
//! the book again on its own connection. Its venue answers with the snapshot
//! and updates numbered above everything the connection carried, which Kraken's
//! numbering of a resubscription allows (`docs/venues/kraken.md`). After
//! the handover status the consumer must receive the successor's snapshot,
//! then the successor's updates continuing it, so a consumer that proves the
//! book by its sequence can seed it (`docs/contract/streaming.md`).
//!
//! The case runs the handover twice. With the successor's own copies delivered
//! the two streams can join; with the successor's own connection quiet they
//! cannot, and the handover must report a gap. Either way the successor's fresh
//! subscription snapshot must seed the consumer, because such a book cannot be
//! carried across connections by its venue sequence.

use crate::binary::{launch, playback, Supervised};
use crate::evidence::Corpus;
use exi_contract::v1;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::error::Error;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

/// Updates after the snapshot that each venue sends.
const UPDATES: usize = 4;
/// How far the successor's venue numbers its resubscription above the capture.
const RESUBSCRIPTION_OFFSET: u64 = 1_000;
const DEADLINE: Duration = Duration::from_secs(90);
/// Lets the successor's own copies reach its handover before the predecessor
/// stops. A later arrival only turns the handover into a gap; the judgment
/// below holds for both.
const OWN_COPIES: Duration = Duration::from_secs(1);
/// Lets EXI report a quiet own connection's feed before the predecessor stops,
/// so the handover is a live quiet feed's gap rather than a connection that
/// never reported. A connection that never reported also hands over with a gap
/// but acknowledges the resync when it reports, so it proves nothing here.
const OWN_CONNECTION_SETTLE: Duration = Duration::from_millis(300);

/// Whether the successor's own venue connection publishes the capture's
/// snapshot and updates while it relays.
#[derive(Clone, Copy, Debug)]
enum Succession {
    /// The successor's own copies arrive as its own connection publishes them,
    /// so the handover may join the two streams.
    Delivered,
    /// The successor's own connection publishes nothing before the predecessor
    /// stops. A live connection with no own event proves no join, so the
    /// handover must report a gap.
    Quiet,
}

/// The capture's first book snapshot, its number and the indices of the
/// updates that continue it.
pub(crate) fn book_frames(corpus: &Corpus) -> Option<(usize, u64, Vec<usize>)> {
    let mut snapshot = None;
    let mut updates = Vec::new();
    for (index, frame) in corpus.frames.iter().enumerate() {
        let Ok(json) = serde_json::from_slice::<Value>(&frame.payload) else {
            continue;
        };
        match (json["feed"].as_str(), json["seq"].as_u64(), snapshot) {
            (Some("book_snapshot"), Some(seq), None) => snapshot = Some((index, seq)),
            (Some("book"), Some(seq), Some((_, at))) if seq == at + 1 + updates.len() as u64 => {
                updates.push(index);
                if updates.len() == UPDATES {
                    break;
                }
            }
            _ => {}
        }
    }
    let (index, seq) = snapshot?;
    (updates.len() == UPDATES).then_some((index, seq, updates))
}

/// Retry a playback action until the venue holds its one connection.
async fn send(supervised: &Supervised, action: Value, deadline: Instant) -> Result<(), String> {
    loop {
        match playback(supervised, action.clone()).await {
            Ok(()) => return Ok(()),
            Err(error) if Instant::now() >= deadline => {
                return Err(format!("the loopback venue took no playback: {error}"))
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
}

fn family(event: &v1::NormalizedMarketEvent) -> Option<v1::EventFamily> {
    event
        .feed_key
        .as_ref()
        .and_then(|key| v1::EventFamily::try_from(key.family).ok())
}

fn producer(event: &v1::NormalizedMarketEvent) -> Option<&str> {
    event
        .identity
        .as_ref()
        .and_then(|identity| identity.producer.as_ref())
        .map(|producer| producer.instance_id.as_str())
}

/// The handover of the delta feed: its index, the successor's producer and
/// whether it continued the predecessor's namespace.
fn handover(items: &[v1::MarketStreamItem], delta: &v1::FeedKey) -> Option<(usize, String, bool)> {
    use v1::market_stream_item::Item;

    items.iter().enumerate().find_map(|(index, item)| {
        let (namespace, continuous) = match item.item.as_ref()? {
            Item::Connection(status) if status.succession.is_some() => {
                (status.namespace.as_ref()?, true)
            }
            Item::Gap(gap) if gap.cause == v1::FeedGapCause::ConnectionReplaced as i32 => {
                (gap.namespace.as_ref()?, false)
            }
            _ => return None,
        };
        (namespace.feed_key.as_ref() == Some(delta)).then(|| {
            let producer = namespace
                .producer
                .as_ref()
                .map(|producer| producer.instance_id.clone())
                .unwrap_or_default();
            (index, producer, continuous)
        })
    })
}

/// After the handover, the successor's first snapshot and the updates that
/// follow it, with whether the handover continued the predecessor's namespace.
/// `None` while the stream has not yet carried them all.
fn reseeded(
    items: &[v1::MarketStreamItem],
    delta: &v1::FeedKey,
    snapshot_seq: u64,
) -> Option<Result<(bool, String), String>> {
    let (at, successor, continuous) = handover(items, delta)?;
    let mut events = items[at..]
        .iter()
        .filter_map(|item| match item.item.as_ref() {
            Some(v1::market_stream_item::Item::Event(event))
                if producer(event) == Some(successor.as_str()) =>
            {
                Some(event.as_ref())
            }
            _ => None,
        });
    let snapshot = events.find(|event| family(event) == Some(v1::EventFamily::DepthSnapshot))?;
    if snapshot.source_sequence_last != Some(snapshot_seq) {
        return Some(Err(format!(
            "the successor's first snapshot after the handover ends at {:?}, not at its resubscription's {snapshot_seq}",
            snapshot.source_sequence_last
        )));
    }
    let mut last = snapshot_seq;
    let mut count = 0;
    for event in events.filter(|event| family(event) == Some(v1::EventFamily::DepthDelta)) {
        if event.source_sequence_first != Some(last + 1)
            || event.source_sequence_previous != Some(last)
        {
            return Some(Err(format!(
                "after the successor's snapshot at {snapshot_seq} an update follows {last} with first {:?} and previous {:?}",
                event.source_sequence_first, event.source_sequence_previous
            )));
        }
        last += 1;
        count += 1;
        if count == UPDATES {
            return Some(Ok((
                continuous,
                format!(
                    "handover {}; the successor's snapshot at seq {snapshot_seq}, then {UPDATES} updates continuing it",
                    if continuous { "continuous" } else { "with a gap" }
                ),
            )));
        }
    }
    None
}

/// Read the consumer's stream until `done` holds or the deadline passes.
async fn read_until(
    stream: &mut tonic::Streaming<v1::MarketStreamItem>,
    items: &mut Vec<v1::MarketStreamItem>,
    deadline: Instant,
    done: impl Fn(&[v1::MarketStreamItem]) -> bool,
) -> Result<(), String> {
    while !done(items) {
        let left = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(left, stream.next()).await {
            Ok(Some(Ok(item))) => items.push(item),
            Ok(Some(Err(status))) => return Err(format!("the consumer's stream failed: {status}")),
            Ok(None) => return Err("the consumer's stream ended".to_owned()),
            Err(_) => return Err("the consumer's stream did not carry the case in time".to_owned()),
        }
    }
    Ok(())
}

pub(crate) async fn run(exi: &PathBuf, corpus: &Corpus) -> Result<String, Box<dyn Error>> {
    let delivered = run_succession(exi, corpus, Succession::Delivered).await?;
    let quiet = run_succession(exi, corpus, Succession::Quiet).await?;
    Ok(format!(
        "own copies delivered: {delivered}; own connection quiet: {quiet}"
    ))
}

async fn run_succession(
    exi: &PathBuf,
    corpus: &Corpus,
    succession: Succession,
) -> Result<String, Box<dyn Error>> {
    let (snapshot, seq, updates) =
        book_frames(corpus).ok_or("the capture holds no book snapshot with its updates")?;
    let frames: Vec<usize> = std::iter::once(snapshot).chain(updates).collect();
    let symbol = corpus
        .symbols
        .first()
        .ok_or("the capture names no symbol")?;
    let delta = exi_contract::parse_feed_id(&format!(
        "feed://kraken/futures/{symbol}/depth_delta?depth_extent=native_full"
    ))?;
    let (mut predecessor, _, _) = launch(exi, corpus, "reseed predecessor", true, None).await?;
    let (mut successor, plan, channel) = launch(
        exi,
        corpus,
        "reseed successor",
        true,
        Some(&predecessor.endpoint),
    )
    .await?;
    let (sender, mut observed) = mpsc::unbounded_channel();
    *plan
        .observed_subscriptions
        .lock()
        .map_err(|_| "subscription observer poisoned")? = Some(sender);
    let deadline = Instant::now() + DEADLINE;
    let mut stream = v1::market_data_service_client::MarketDataServiceClient::new(channel)
        .stream_market_data(v1::MarketStreamRequest {
            consumer: "exi-suite-reseed".to_owned(),
            demand_class: v1::DemandClass::Ordinary as i32,
            feeds: vec![v1::FeedDemand {
                feed_key: Some(delta.clone()),
                conflatable: false,
                refresh_interval: None,
                open_span_candle: false,
            }],
        })
        .await?
        .into_inner();
    let mut items = Vec::new();
    let original = json!({"action": "frames", "indices": frames, "delay_ms": 0});
    // The predecessor's copies reach the consumer through the relay.
    send(&predecessor, original.clone(), deadline).await?;
    match succession {
        Succession::Delivered => send(&successor, original, deadline).await?,
        // Only the successor's own connection reports; it publishes no event.
        Succession::Quiet => {
            while plan.connections()? == 0 {
                if Instant::now() >= deadline {
                    return Err("the successor's own venue connection did not report".into());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            tokio::time::sleep(OWN_CONNECTION_SETTLE).await;
        }
    }
    let relayed = |items: &[v1::MarketStreamItem]| {
        items
            .iter()
            .filter(|item| {
                matches!(
                    item.item.as_ref(),
                    Some(v1::market_stream_item::Item::Event(event))
                        if family(event) == Some(v1::EventFamily::DepthDelta)
                )
            })
            .count()
            >= UPDATES
    };
    read_until(&mut stream, &mut items, deadline, relayed).await?;
    // Let the successor's own copies reach its handover before it ends.
    tokio::time::sleep(OWN_COPIES).await;
    predecessor.failed = false;
    drop(predecessor);
    // The successor subscribes the book again once the relay ends. Only a
    // subscription after a connection's first ones reaches this observer, so
    // this is the handover's resubscription and not the initial subscription.
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let request = tokio::time::timeout(left, observed.recv())
            .await
            .map_err(|_| "the successor did not subscribe the book again")?
            .ok_or("the successor's venue closed")?;
        if request.contains("\"book\"") {
            break;
        }
    }
    let renumbered =
        json!({"action": "renumbered", "indices": frames, "offset": RESUBSCRIPTION_OFFSET});
    send(&successor, renumbered, deadline).await?;
    let snapshot_seq = seq + RESUBSCRIPTION_OFFSET;
    read_until(&mut stream, &mut items, deadline, |items| {
        reseeded(items, &delta, snapshot_seq).is_some()
    })
    .await?;
    let (continuous, judged) =
        reseeded(&items, &delta, snapshot_seq).expect("the stream carried the case")?;
    if matches!(succession, Succession::Quiet) && continuous {
        return Err(
            "the quiet own connection joined the predecessor instead of handing over with a gap"
                .into(),
        );
    }
    successor.failed = false;
    Ok(judged)
}
