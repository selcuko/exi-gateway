//! An OKX `books` connection recovers from a sequence gap on the same
//! socket: unsubscribe and subscribe only that `books` topic, keep every other
//! public topic untouched on the same epoch, and continue from the fresh
//! subscription snapshot.

use crate::binary::{launch, playback, Supervised};
use crate::evidence::Corpus;
use exi_contract::v1;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::error::Error;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const RESUBSCRIPTION_OFFSET: u64 = 1_000;
const DEADLINE: Duration = Duration::from_secs(90);

/// One OKX capture's first `books` snapshot and first `books` update frame,
/// paired with the snapshot sequence number.
pub(crate) fn book_frames(corpus: &Corpus) -> Option<(usize, u64, usize)> {
    if corpus.venue != v1::ExiVenue::Okx {
        return None;
    }
    let has_books = corpus
        .recorded_demand
        .as_ref()?
        .iter()
        .any(|key| key.family() == v1::EventFamily::DepthDelta);
    let has_other_public = corpus.recorded_demand.as_ref()?.iter().any(|key| {
        matches!(
            key.family(),
            v1::EventFamily::TickerStats | v1::EventFamily::Bbo
        )
    });
    if !has_books || !has_other_public {
        return None;
    }
    let mut snapshot = None;
    let mut update = None;
    for (index, frame) in corpus.frames.iter().enumerate() {
        let Ok(json) = serde_json::from_slice::<Value>(&frame.payload) else {
            continue;
        };
        if json["arg"]["channel"] != "books" {
            continue;
        }
        let seq = json["data"]
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|entry| entry["seqId"].as_u64());
        match (json["action"].as_str(), seq, snapshot, update) {
            (Some("snapshot"), Some(seq), None, _) => snapshot = Some((index, seq)),
            (Some("update"), Some(_), _, None) => update = Some(index),
            _ => {}
        }
        if snapshot.is_some() && update.is_some() {
            break;
        }
    }
    let (snap_index, snap_seq) = snapshot?;
    Some((snap_index, snap_seq, update?))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RecordedControl {
    pub route: String,
    pub generation: usize,
    pub op: String,
    pub channels: Vec<String>,
}

fn parse_control(route: String, generation: usize, text: &str) -> Result<RecordedControl, String> {
    let request: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
    let op = request["op"]
        .as_str()
        .ok_or_else(|| format!("OKX control lacks op: {text}"))?
        .to_owned();
    let channels = request["args"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|arg| arg["channel"].as_str().map(str::to_owned))
        .collect();
    Ok(RecordedControl {
        route,
        generation,
        op,
        channels,
    })
}

fn family(event: &v1::NormalizedMarketEvent) -> Option<v1::EventFamily> {
    event
        .feed_key
        .as_ref()
        .and_then(|key| v1::EventFamily::try_from(key.family).ok())
}

/// Judge the recorded control history and stream items for OKX `books` gap
/// recovery. Returns any findings; an empty list means recovery held.
pub(crate) fn judge(
    controls_after_gap: &[RecordedControl],
    all_controls: &[RecordedControl],
    items: &[v1::MarketStreamItem],
    delta_feed: &v1::FeedKey,
    resub_snap_seq: u64,
    continuing_seq: u64,
) -> Vec<String> {
    let mut findings = Vec::new();
    let public_generations: Vec<usize> = all_controls
        .iter()
        .filter(|control| control.route == "/public")
        .map(|control| control.generation)
        .collect();
    if public_generations.iter().any(|generation| *generation != 1) {
        findings.push(format!(
            "OKX recovery opened a new /public connection generation: {public_generations:?}"
        ));
    }

    let public_followups: Vec<&RecordedControl> = controls_after_gap
        .iter()
        .filter(|control| control.route == "/public")
        .collect();
    let has_books_unsub = public_followups
        .iter()
        .any(|control| control.op == "unsubscribe" && control.channels == ["books"]);
    let has_books_sub = public_followups
        .iter()
        .any(|control| control.op == "subscribe" && control.channels == ["books"]);
    if !has_books_unsub {
        findings.push("OKX gap recovery did not send unsubscribe for books alone".to_owned());
    }
    if !has_books_sub {
        findings.push("OKX gap recovery did not send subscribe for books alone".to_owned());
    }
    for control in &public_followups {
        if control.channels.iter().any(|channel| channel != "books") {
            findings.push(format!(
                "OKX gap recovery sent another public topic in {}: {:?}",
                control.op, control.channels
            ));
        }
    }

    let gap_pos = items.iter().position(|item| {
        matches!(
            item.item.as_ref(),
            Some(v1::market_stream_item::Item::Gap(gap))
                if gap.namespace.as_ref().and_then(|ns| ns.feed_key.as_ref()) == Some(delta_feed)
                    && gap.cause == v1::FeedGapCause::SourceSequence as i32
        )
    });
    let Some(gap_pos) = gap_pos else {
        findings.push(
            "consumer stream did not observe a SourceSequence gap for the broken delta".to_owned(),
        );
        return findings;
    };

    let after_gap = &items[gap_pos + 1..];
    let snapshot = after_gap.iter().enumerate().find_map(|(offset, item)| {
        let Some(v1::market_stream_item::Item::Event(event)) = item.item.as_ref() else {
            return None;
        };
        if family(event) == Some(v1::EventFamily::DepthSnapshot)
            && event.source_sequence_last == Some(resub_snap_seq)
        {
            Some((offset, event.as_ref()))
        } else {
            None
        }
    });
    let Some((snap_offset, snapshot)) = snapshot else {
        findings.push(format!(
            "consumer stream lacked recovery DepthSnapshot at seq {resub_snap_seq} after gap"
        ));
        return findings;
    };
    if snapshot.connection_epoch != 1 {
        findings.push(format!(
            "recovery DepthSnapshot carried epoch {}, expected 1",
            snapshot.connection_epoch
        ));
    }

    let post_snap = &after_gap[snap_offset + 1..];
    if post_snap.iter().any(|item| {
        matches!(
            item.item.as_ref(),
            Some(v1::market_stream_item::Item::Gap(gap))
                if gap.namespace.as_ref().and_then(|ns| ns.feed_key.as_ref()) == Some(delta_feed)
        )
    }) {
        findings.push("book reported an unexpected gap after the recovery snapshot".to_owned());
    }
    let continued = post_snap.iter().any(|item| {
        let Some(v1::market_stream_item::Item::Event(event)) = item.item.as_ref() else {
            return false;
        };
        family(event) == Some(v1::EventFamily::DepthDelta)
            && event.feed_key.as_ref() == Some(delta_feed)
            && event.connection_epoch == 1
            && event.source_sequence_previous == Some(resub_snap_seq)
            && event.source_sequence_last == Some(continuing_seq)
    });
    if !continued {
        findings.push(format!(
            "no DepthDelta continued from recovery snapshot {resub_snap_seq} to {continuing_seq} on epoch 1"
        ));
    }

    findings
}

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

pub(crate) async fn run(exi: &PathBuf, corpus: &Corpus) -> Result<String, Box<dyn Error>> {
    let (snap_index, snap_seq, update_index) = book_frames(corpus)
        .ok_or("the OKX capture lacks books snapshot/update and a neighbour public feed")?;
    let demand = corpus
        .recorded_demand
        .as_ref()
        .ok_or("the OKX capture lacks recorded demand")?;
    let delta_feed = demand
        .iter()
        .find(|key| key.family() == v1::EventFamily::DepthDelta)
        .cloned()
        .ok_or("the OKX capture lacks DepthDelta demand")?;
    let neighbour_feed = demand
        .iter()
        .find(|key| key.family() == v1::EventFamily::TickerStats)
        .or_else(|| {
            demand
                .iter()
                .find(|key| key.family() == v1::EventFamily::Bbo)
        })
        .cloned()
        .ok_or("the OKX capture lacks a neighbour /public feed")?;

    let (mut supervised, plan, channel) =
        launch(exi, corpus, "okx book recovery", true, None).await?;
    let (history_tx, mut history_rx) = mpsc::unbounded_channel();
    *plan
        .subscription_history
        .lock()
        .map_err(|_| "subscription history poisoned")? = Some(history_tx);

    let deadline = Instant::now() + DEADLINE;
    let mut stream = v1::market_data_service_client::MarketDataServiceClient::new(channel)
        .stream_market_data(v1::MarketStreamRequest {
            consumer: "exi-suite-okx-recovery".to_owned(),
            demand_class: v1::DemandClass::Ordinary as i32,
            feeds: [delta_feed.clone(), neighbour_feed.clone()]
                .into_iter()
                .map(|key| v1::FeedDemand {
                    feed_key: Some(key),
                    conflatable: false,
                    refresh_interval: None,
                    open_span_candle: false,
                })
                .collect(),
        })
        .await?
        .into_inner();

    let mut all_controls = Vec::new();
    let mut items = Vec::new();

    // Wait for initial subscriptions covering both `books` and the neighbour public channel.
    while !all_controls.iter().any(|control: &RecordedControl| {
        control.op == "subscribe" && control.channels.iter().any(|c| c == "books")
    }) || !all_controls.iter().any(|control: &RecordedControl| {
        control.op == "subscribe" && control.channels.iter().any(|c| c != "books")
    }) {
        let left = deadline.saturating_duration_since(Instant::now());
        let (route, generation, raw) = tokio::time::timeout(left, history_rx.recv())
            .await
            .map_err(|_| "EXI did not send initial OKX subscriptions in time")?
            .ok_or("loopback subscription history closed before initial subscriptions")?;
        all_controls.push(parse_control(route, generation, &raw)?);
    }

    // Play the initial snapshot and wait for the consumer stream to receive it on epoch 1.
    send(
        &supervised,
        json!({"action": "frames", "indices": [snap_index], "delay_ms": 0}),
        deadline,
    )
    .await?;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(left, stream.next()).await {
            Ok(Some(Ok(item))) => {
                let got_snapshot = matches!(
                    item.item.as_ref(),
                    Some(v1::market_stream_item::Item::Event(event))
                        if family(event) == Some(v1::EventFamily::DepthSnapshot)
                            && event.source_sequence_last == Some(snap_seq)
                );
                items.push(item);
                if got_snapshot {
                    break;
                }
            }
            Ok(Some(Err(status))) => {
                return Err(format!("stream failed before snapshot: {status}").into())
            }
            Ok(None) => return Err("stream closed before initial snapshot".into()),
            Err(_) => return Err("timed out waiting for initial OKX DepthSnapshot".into()),
        }
    }

    while let Ok((route, generation, raw)) = history_rx.try_recv() {
        all_controls.push(parse_control(route, generation, &raw)?);
    }
    let gap_control_start = all_controls.len();

    // Play a delta whose prevSeqId breaks the chain (prevSeqId != snap_seq).
    send(
        &supervised,
        json!({
            "action": "okx_book_delta",
            "index": update_index,
            "prev_seq_id": snap_seq + 100,
            "seq_id": snap_seq + 101,
        }),
        deadline,
    )
    .await?;

    // Wait until EXI sends both unsubscribe and subscribe for `books`.
    loop {
        while let Ok((route, generation, raw)) = history_rx.try_recv() {
            all_controls.push(parse_control(route, generation, &raw)?);
        }
        let followups = &all_controls[gap_control_start..];
        let has_unsub = followups.iter().any(|c| {
            c.route == "/public"
                && c.op == "unsubscribe"
                && c.channels.iter().any(|ch| ch == "books")
        });
        let has_sub = followups.iter().any(|c| {
            c.route == "/public" && c.op == "subscribe" && c.channels.iter().any(|ch| ch == "books")
        });
        if has_unsub && has_sub {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        tokio::select! {
            received = tokio::time::timeout(left, history_rx.recv()) => {
                let (route, generation, raw) = received
                    .map_err(|_| "EXI did not resubscribe OKX books after a sequence gap")?
                    .ok_or("loopback subscription history closed while awaiting resubscribe")?;
                all_controls.push(parse_control(route, generation, &raw)?);
            }
            item = stream.next() => {
                match item {
                    Some(Ok(item)) => items.push(item),
                    Some(Err(status)) => return Err(format!("stream failed while awaiting resubscribe: {status}").into()),
                    None => return Err("stream closed while awaiting resubscribe".into()),
                }
            }
        }
    }

    // Play the recovery snapshot and a continuing update on the same connection.
    let resub_snap_seq = snap_seq + RESUBSCRIPTION_OFFSET;
    let continuing_seq = resub_snap_seq + 1;
    send(
        &supervised,
        json!({
            "action": "okx_book_shifted",
            "index": snap_index,
            "offset": RESUBSCRIPTION_OFFSET,
        }),
        deadline,
    )
    .await?;
    send(
        &supervised,
        json!({
            "action": "okx_book_delta",
            "index": update_index,
            "prev_seq_id": resub_snap_seq,
            "seq_id": continuing_seq,
        }),
        deadline,
    )
    .await?;

    // Drain until the continuing post-recovery delta is delivered.
    loop {
        while let Ok((route, generation, raw)) = history_rx.try_recv() {
            all_controls.push(parse_control(route, generation, &raw)?);
        }
        let left = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(left, stream.next()).await {
            Ok(Some(Ok(item))) => {
                let done = matches!(
                    item.item.as_ref(),
                    Some(v1::market_stream_item::Item::Event(event))
                        if family(event) == Some(v1::EventFamily::DepthDelta)
                            && event.feed_key.as_ref() == Some(&delta_feed)
                            && event.source_sequence_previous == Some(resub_snap_seq)
                            && event.source_sequence_last == Some(continuing_seq)
                );
                items.push(item);
                if done {
                    break;
                }
            }
            Ok(Some(Err(status))) => {
                return Err(format!("stream failed during recovery delivery: {status}").into())
            }
            Ok(None) => return Err("stream closed before recovery delta".into()),
            Err(_) => {
                return Err("timed out waiting for continuing post-recovery DepthDelta".into())
            }
        }
    }
    while let Ok((route, generation, raw)) = history_rx.try_recv() {
        all_controls.push(parse_control(route, generation, &raw)?);
    }

    let findings = judge(
        &all_controls[gap_control_start..],
        &all_controls,
        &items,
        &delta_feed,
        resub_snap_seq,
        continuing_seq,
    );
    if !findings.is_empty() {
        return Err(findings.join("; ").into());
    }
    supervised.failed = false;
    Ok(format!(
        "resubscribed books on epoch 1 ({} -> {} -> {})",
        snap_seq, resub_snap_seq, continuing_seq
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feed(family: v1::EventFamily) -> v1::FeedKey {
        v1::FeedKey {
            instrument: Some(v1::InstrumentIdentity {
                venue: v1::ExiVenue::Okx as i32,
                market_type: v1::MarketType::Spot as i32,
                venue_symbol: "ETHUSDT".into(),
                instrument_id: "instrument://okx/spot/ETHUSDT".into(),
            }),
            family: family as i32,
            ..Default::default()
        }
    }

    fn gap_item(delta: &v1::FeedKey) -> v1::MarketStreamItem {
        v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Gap(v1::FeedGap {
                namespace: Some(v1::FeedSequenceNamespace {
                    feed_key: Some(delta.clone()),
                    ..Default::default()
                }),
                cause: v1::FeedGapCause::SourceSequence as i32,
                ..Default::default()
            })),
        }
    }

    fn snap_item(seq: u64, epoch: u64) -> v1::MarketStreamItem {
        v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Event(Box::new(
                v1::NormalizedMarketEvent {
                    feed_key: Some(feed(v1::EventFamily::DepthSnapshot)),
                    source_sequence_last: Some(seq),
                    connection_epoch: epoch,
                    ..Default::default()
                },
            ))),
        }
    }

    fn delta_item(prev: u64, seq: u64, epoch: u64) -> v1::MarketStreamItem {
        v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Event(Box::new(
                v1::NormalizedMarketEvent {
                    feed_key: Some(feed(v1::EventFamily::DepthDelta)),
                    source_sequence_previous: Some(prev),
                    source_sequence_last: Some(seq),
                    connection_epoch: epoch,
                    ..Default::default()
                },
            ))),
        }
    }

    #[test]
    fn no_resubscribe_control_produces_a_finding() {
        let delta = feed(v1::EventFamily::DepthDelta);
        let initial = vec![RecordedControl {
            route: "/public".into(),
            generation: 1,
            op: "subscribe".into(),
            channels: vec!["books".into(), "tickers".into()],
        }];
        let items = vec![
            gap_item(&delta),
            snap_item(1_100, 1),
            delta_item(1_100, 1_101, 1),
        ];

        let missing_followup = judge(&[], &initial, &items, &delta, 1_100, 1_101);
        assert!(
            !missing_followup.is_empty(),
            "missing unsubscribe+subscribe must produce a finding"
        );

        let clean_followup = vec![
            RecordedControl {
                route: "/public".into(),
                generation: 1,
                op: "unsubscribe".into(),
                channels: vec!["books".into()],
            },
            RecordedControl {
                route: "/public".into(),
                generation: 1,
                op: "subscribe".into(),
                channels: vec!["books".into()],
            },
        ];
        let mut with_followup = initial.clone();
        with_followup.extend(clean_followup.clone());
        assert!(
            judge(
                &clean_followup,
                &with_followup,
                &items,
                &delta,
                1_100,
                1_101
            )
            .is_empty(),
            "clean books-only resubscribe on epoch 1 must pass"
        );

        let leaked_other_topic = vec![RecordedControl {
            route: "/public".into(),
            generation: 1,
            op: "subscribe".into(),
            channels: vec!["tickers".into()],
        }];
        assert!(
            !judge(
                &leaked_other_topic,
                &with_followup,
                &items,
                &delta,
                1_100,
                1_101
            )
            .is_empty(),
            "re-subscribing another topic must produce a finding"
        );
    }
}
