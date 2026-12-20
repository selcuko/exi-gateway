//! A single planned cut, scoped to one successor process and one private
//! control socket. The hub lock serializes the decision with both inputs.
use super::*;
use crate::rollout_handshake::Predecessor;
use prost::Message;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::watch;
use tokio::time::Instant;

const HOLD: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    attempt_id: String,
    socket: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    attempt_id: String,
    action: Action,
    predecessor: Option<String>,
    successor: Option<String>,
    feeds: Option<Vec<String>>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Action {
    Status,
    Prepare,
    Commit,
    Abort,
}

#[derive(Clone, Copy, Serialize, PartialEq, Debug)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Relaying,
    Holding,
    Prepared,
    Aborted,
    Committing,
    Committed,
    Broken,
}

#[derive(Clone, Serialize)]
struct Cursor {
    after_feed_sequence: Option<u64>,
    connection_epoch: u64,
    predecessor_epoch: Option<u64>,
}

#[derive(Clone, Serialize)]
struct Reply {
    attempt_id: String,
    phase: Phase,
    predecessor: Option<String>,
    successor: String,
    reason: Option<String>,
    cursors: BTreeMap<String, Cursor>,
    peak_bytes: usize,
}

pub(super) struct Attempt {
    reply: Reply,
    subscribers: Vec<u64>,
    deadline: Instant,
    held: Vec<SequencedMarketEvent>,
    backup_bytes: usize,
    candidate_bytes: usize,
    counts: HashMap<Arc<v1::FeedKey>, u64>,
    seeds: HashMap<v1::FeedKey, Option<u64>>,
}

impl HubState {
    pub(super) fn holding(&self) -> bool {
        self.strict
            .as_ref()
            .is_some_and(|a| matches!(a.reply.phase, Phase::Holding | Phase::Prepared))
    }

    fn same_readers(&self, attempt: &Attempt) -> bool {
        self.subscribers.keys().eq(attempt.subscribers.iter())
            && self.subscribers.values().all(|s| !s.wake.is_closed())
    }
}

impl Plan {
    pub(crate) fn serve(
        self,
        hub: Arc<MarketStreamHub>,
        predecessor: Arc<Predecessor>,
        mut shutdown: watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        if self.attempt_id.is_empty() || !self.socket.is_absolute() {
            return Err(std::io::Error::other(
                "strict handover needs an attempt ID and absolute control socket",
            ));
        }
        use std::os::unix::fs::PermissionsExt;
        let listener = UnixListener::bind(&self.socket)?;
        std::fs::set_permissions(&self.socket, std::fs::Permissions::from_mode(0o600))?;
        let mut tick = tokio::time::interval(Duration::from_millis(25));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = tick.tick() => {
                        if let Err(error) = hub.expire() {
                            tracing::error!(%error, "failed to release the rollout hold");
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((mut connection, _)) = accepted else { break };
                        let id = self.attempt_id.clone();
                        let hub = Arc::clone(&hub);
                        let predecessor = Arc::clone(&predecessor);
                        tokio::spawn(async move {
                            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                                let mut line = Vec::new();
                                BufReader::new((&mut connection).take(1024 * 1024)).read_until(b'\n', &mut line).await.ok()?;
                                if !line.ends_with(b"\n") { return None }
                                let request: Request = serde_json::from_slice(&line).ok()?;
                                if request.attempt_id != id { return None }
                                let reply = hub.control(request).ok()?;
                                if reply.phase == Phase::Committed { predecessor.committed(); }
                                connection.write_all(&serde_json::to_vec(&reply).ok()?).await.ok()
                            }).await;
                        });
                    }
                }
            }
            let _ = std::fs::remove_file(self.socket);
        });
        Ok(())
    }
}

impl MarketStreamHub {
    fn control(&self, request: Request) -> Result<Reply, MarketStreamHubError> {
        let mut state = self.lock()?;
        let now = producer_timestamp_now()?;
        let predecessor = state
            .predecessor_producer
            .as_ref()
            .map(|p| p.instance_id.clone());
        let mut reply = Reply {
            attempt_id: request.attempt_id,
            phase: Phase::Relaying,
            predecessor,
            successor: self.inner.producer.instance_id.clone(),
            reason: None,
            cursors: BTreeMap::new(),
            peak_bytes: 0,
        };
        if let Some(attempt) = &state.strict {
            reply = attempt.reply.clone();
            if !state.holding() {
                return Ok(reply);
            }
        }
        if request.action != Action::Status
            && (request.successor.as_ref() != Some(&reply.successor)
                || request.predecessor != reply.predecessor)
        {
            reply.reason = Some("producer identity changed".into());
            return Ok(reply);
        }
        if state.strict.is_none() {
            if request.action != Action::Prepare {
                return Ok(reply);
            }
            let Some(producer) = reply.predecessor.as_deref() else {
                return Ok(reply);
            };
            let expected = request.feeds.unwrap_or_default();
            let readers: HashSet<_> = state
                .subscribers
                .values()
                .flat_map(|s| s.feeds.iter())
                .collect();
            let mut demand = Vec::new();
            let mut bytes = 0usize;
            for (key, h) in &state.handovers {
                let id = exi_contract::format_feed_id(key).expect("validated feed");
                if h.demanded {
                    demand.push(id.clone());
                }
                let paired = paired_delta_key(key)
                    .is_some_and(|delta| state.handovers.get(&delta).is_some_and(|d| d.demanded));
                if !(if paired {
                    h.snapshot_ready(producer)
                } else {
                    h.can_freeze(producer)
                }) {
                    reply.reason = Some(format!("{id} lacks a proved overlap"));
                    return Ok(reply);
                }
                let (relay, own) = h.epochs();
                reply.cursors.insert(
                    id,
                    Cursor {
                        after_feed_sequence: h.cursor(),
                        connection_epoch: own.expect("live own stream"),
                        predecessor_epoch: relay,
                    },
                );
                bytes = bytes.saturating_add(h.pending_bytes());
            }
            demand.sort();
            if expected.is_empty()
                || expected != demand
                || readers.len() != demand.len()
                || state
                    .subscribers
                    .values()
                    .map(|s| s.feeds.len())
                    .sum::<usize>()
                    != demand.len()
                || !readers
                    .iter()
                    .all(|key| state.handovers.get(*key).is_some_and(|h| h.demanded))
                || bytes >= self.inner.limits.subscriber_queue_bytes
                || !state
                    .subscribers
                    .values()
                    .all(|s| s.queue.lock().is_ok_and(|q| q.lossless()))
            {
                reply.reason =
                    Some("demand, queue budget or delivery mode cannot prove the cut".into());
                return Ok(reply);
            }
            reply.phase = Phase::Holding;
            reply.peak_bytes = bytes;
            for h in state.handovers.values_mut() {
                h.freeze(true);
            }
            state.strict = Some(Attempt {
                reply,
                subscribers: state.subscribers.keys().copied().collect(),
                deadline: Instant::now() + HOLD,
                held: Vec::new(),
                counts: HashMap::new(),
                backup_bytes: 0,
                candidate_bytes: bytes,
                seeds: HashMap::new(),
            });
        }
        let attempt = state.strict.as_ref().expect("active attempt");
        if request.action == Action::Abort
            || Instant::now() >= attempt.deadline
            || !state.same_readers(attempt)
        {
            self.abort_hold(&mut state, "aborted, expired or demand changed", &now)?;
        } else {
            match self.check_cut(&state, attempt, &now) {
                Err(reason) => self.abort_hold(&mut state, reason, &now)?,
                Ok(false) if request.action == Action::Commit => {
                    self.abort_hold(&mut state, "boundary not proved", &now)?
                }
                Ok(ready) => {
                    let attempt = state.strict.as_mut().expect("active attempt");
                    if request.action == Action::Commit
                        && ready
                        && attempt.reply.phase == Phase::Prepared
                    {
                        if Instant::now() >= attempt.deadline {
                            self.abort_hold(&mut state, "hold expired", &now)?;
                        } else {
                            self.commit_cut(&mut state, &now)?;
                        }
                    } else {
                        attempt.reply.phase = if ready {
                            Phase::Prepared
                        } else {
                            Phase::Holding
                        };
                    }
                }
            }
        }
        Ok(state
            .strict
            .as_ref()
            .expect("recorded outcome")
            .reply
            .clone())
    }

    fn expire(&self) -> Result<(), MarketStreamHubError> {
        let mut state = self.lock()?;
        if state.holding()
            && state
                .strict
                .as_ref()
                .is_some_and(|a| Instant::now() >= a.deadline || !state.same_readers(a))
        {
            self.abort_hold(
                &mut state,
                "hold expired or reader left",
                &producer_timestamp_now()?,
            )?;
        }
        Ok(())
    }

    pub(super) fn abort_hold(
        &self,
        state: &mut HubState,
        reason: &str,
        now: &v1::Timestamp,
    ) -> Result<(), MarketStreamHubError> {
        if !state.holding() {
            return Ok(());
        }
        let attempt = state.strict.as_mut().expect("holding");
        attempt.reply.phase = Phase::Broken;
        attempt.reply.reason = Some(reason.into());
        let backup = std::mem::take(&mut attempt.held);
        for h in state.handovers.values_mut() {
            h.freeze(false);
        }
        for event in backup {
            state
                .handovers
                .get_mut(event.feed_key())
                .expect("frozen relay")
                .relayed_event(&event);
            self.deliver_event(state, &event, now)?;
        }
        state.report_live();
        let attempt = state.strict.as_mut().expect("holding");
        if state.subscribers.keys().eq(attempt.subscribers.iter()) {
            attempt.reply.phase = Phase::Aborted;
        }
        Ok(())
    }

    /// Return true if the relay ended after the controlled handover.
    pub(crate) fn relay_lost(&self) -> bool {
        let Ok(mut state) = self.lock() else {
            return false;
        };
        if state
            .strict
            .as_ref()
            .is_some_and(|a| a.reply.phase == Phase::Committed)
        {
            return true;
        }
        if let Ok(now) = producer_timestamp_now() {
            if let Err(error) = self.abort_hold(&mut state, "relay lost", &now) {
                tracing::error!(%error, "failed to flush the relay");
            }
        }
        if let Some(a) = &mut state.strict {
            a.reply.phase = Phase::Broken;
        }
        for h in state.handovers.values_mut() {
            h.fail_relay();
        }
        false
    }

    pub(super) fn hold_backup(
        &self,
        state: &mut HubState,
        event: &SequencedMarketEvent,
        now: &v1::Timestamp,
    ) -> Result<bool, MarketStreamHubError> {
        let a = state.strict.as_mut().expect("holding");
        let h = &state.handovers[event.feed_key()];
        let count = a
            .counts
            .entry(Arc::clone(event.feed_key_arc()))
            .or_default();
        let bytes = a.backup_bytes.saturating_add(event.encoded_len());
        let total = bytes.saturating_add(a.candidate_bytes);
        if a.reply.predecessor.as_deref() != Some(&event.producer().instance_id)
            || h.epochs().0 != Some(event.message().connection_epoch)
            || h.cursor().and_then(|last| last.checked_add(*count + 1))
                != Some(event.feed_sequence())
            || event.message().conflation.is_some()
        {
            self.abort_hold(state, "invalid relay cursor or epoch", now)?;
            return Ok(false);
        }
        // Leave room to restore every retained item, including this one.
        if Instant::now() >= a.deadline
            || total >= self.inner.limits.subscriber_queue_bytes
            || !state.subscribers.values().all(|s| {
                s.queue
                    .lock()
                    .is_ok_and(|q| q.reserve_available(a.held.len() + 1, bytes))
            })
        {
            self.abort_hold(state, "relay hold budget exhausted", now)?;
            return Ok(false);
        }
        *count += 1;
        a.backup_bytes = bytes;
        a.reply.peak_bytes = a.reply.peak_bytes.max(total);
        a.held.push(event.clone());
        Ok(true)
    }

    pub(super) fn check_candidate(
        &self,
        state: &mut HubState,
        key: &v1::FeedKey,
        draft: &v1::NormalizedMarketEvent,
        now: &v1::Timestamp,
    ) -> Result<(), MarketStreamHubError> {
        let a = state.strict.as_mut().expect("holding");
        a.candidate_bytes = a.candidate_bytes.saturating_add(draft.encoded_len());
        let total = a.candidate_bytes.saturating_add(a.backup_bytes);
        if Instant::now() >= a.deadline
            || total >= self.inner.limits.subscriber_queue_bytes
            || state.handovers[key].epochs().1 != Some(draft.connection_epoch)
        {
            return self.abort_hold(state, "candidate epoch or hold budget changed", now);
        }
        a.reply.peak_bytes = a.reply.peak_bytes.max(total);
        // A raw seed must precede the first own suffix delta on this very
        // connection. Never synthesize a venue snapshot or resubscribe here.
        if let Some(delta) = paired_delta_key(key) {
            if let Some(book) = state.handovers.get(&delta) {
                if !book.at_boundary()
                    || book.suffix().next().is_some()
                    || book.epochs().1 != Some(draft.connection_epoch)
                {
                    return self.abort_hold(state, "seed is not at the cut", now);
                }
                if a.seeds.insert(delta, draft.source_sequence_last).is_some() {
                    return self.abort_hold(state, "multiple seeds at the cut", now);
                }
            }
        }
        Ok(())
    }

    fn check_cut(
        &self,
        state: &HubState,
        a: &Attempt,
        now: &v1::Timestamp,
    ) -> Result<bool, &'static str> {
        let mut needed = HashMap::new();
        for (feed, h) in &state.handovers {
            let id = exi_contract::format_feed_id(feed).map_err(|_| "invalid feed")?;
            let cursor = a.reply.cursors.get(&id).ok_or("changed demand")?;
            if h.epochs() != (cursor.predecessor_epoch, Some(cursor.connection_epoch))
                || h.cursor() != cursor.after_feed_sequence
                || !h.is_ready()
            {
                return Err("invalidated overlap");
            }
            if !h.at_boundary() {
                return Ok(false);
            }
            if feed.family == v1::EventFamily::DepthDelta as i32 {
                let instrument = feed.instrument.as_ref().ok_or("missing book instrument")?;
                let local = crate::rollout_handshake::needs_seed(feed);
                let mut last = if local {
                    let Some(seed) = a.seeds.get(feed.as_ref()) else {
                        return Ok(false);
                    };
                    *seed
                } else {
                    Some(h.relay_sequence.ok_or("missing shared book cursor")?)
                };
                let mut previous = if local { None } else { last };
                for event in h.suffix() {
                    if (!local && event.source_sequence_last.is_none())
                        || crate::depth_sequence::source_sequence_broke(
                            last, previous, instrument, event,
                        )
                    {
                        return Err("broken book suffix");
                    }
                    last = event.source_sequence_last;
                    previous = last;
                }
            }
            let status = self.succession_status(
                feed,
                cursor.connection_epoch,
                v1::FeedSuccession {
                    predecessor: Some(v1::FeedSequenceNamespace {
                        producer: state.predecessor_producer.clone(),
                        feed_key: Some((**feed).clone()),
                    }),
                    after_feed_sequence: cursor.after_feed_sequence,
                },
                now,
            );
            status
                .validate_contract()
                .map_err(|_| "invalid succession")?;
            let mut bytes = status.encoded_len();
            let mut records = 1;
            for event in h.suffix() {
                let mut item = event.clone();
                item.identity = Some(v1::EventIdentity {
                    producer: Some(self.inner.producer.clone()),
                    feed_sequence: u64::MAX,
                });
                item.validate_contract().map_err(|_| "invalid suffix")?;
                bytes += item.encoded_len();
                records += 1;
            }
            needed.insert(feed.as_ref(), (records, bytes));
        }
        let mut positions = HashMap::new();
        for event in &a.held {
            let position = positions.entry(event.feed_key()).or_default();
            match state.handovers[event.feed_key()].backup_matches(event, *position) {
                Some(true) => *position += 1,
                Some(false) => return Err("conflicting suffix"),
                None => return Ok(false),
            }
        }
        for subscriber in state.subscribers.values() {
            let queue = subscriber.queue.lock().map_err(|_| "failed queue")?;
            let mut records = 0;
            let mut bytes = 0;
            for (key, (count, size)) in &needed {
                if queue.route(key).is_some() {
                    records += count;
                    bytes += size;
                }
            }
            if !queue.reserve_available(records, bytes) {
                return Err("insufficient delivery capacity");
            }
        }
        Ok(true)
    }

    fn commit_cut(
        &self,
        state: &mut HubState,
        now: &v1::Timestamp,
    ) -> Result<(), MarketStreamHubError> {
        let a = state.strict.as_mut().expect("holding");
        // From this point on even an internal error cannot authorize rollback.
        a.reply.phase = Phase::Committing;
        let mut keys: Vec<_> = state.handovers.keys().cloned().collect();
        keys.sort_by_key(|key| key.family != v1::EventFamily::DepthSnapshot as i32);
        for key in keys {
            let mut h = state.handovers.remove(&key).expect("frozen feed");
            let outcome = h
                .end_relay(&key, state.predecessor_producer.as_ref())
                .expect("ended relay");
            if !matches!(outcome, Handover::Continuous { .. }) {
                return Err(MarketStreamHubError::UnprovedCut);
            }
            self.hand_over(state, &key, outcome, now)?;
        }
        let a = state.strict.as_mut().expect("holding");
        a.held = Vec::new();
        a.reply.phase = Phase::Committed;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rollout_handshake::{tests::*, RolloutHandshakePlan};
    use v1::market_stream_item::Item;

    fn request(feed: &v1::FeedKey, action: Action) -> Request {
        Request {
            attempt_id: "trial".into(),
            action,
            predecessor: Some("predecessor".into()),
            successor: Some("successor".into()),
            feeds: Some(vec![exi_contract::format_feed_id(feed).unwrap()]),
        }
    }

    fn seed(hub: &MarketStreamHub, feed: &v1::FeedKey, sequence: u64) {
        let mut event = depth_delta(feed, sequence, 1);
        event.feed_key = Some(with_paired_snapshot(feed)[1].clone());
        let payload = event.payload.as_mut().unwrap();
        let Some(v1::normalized_event_payload::Payload::DepthDelta(levels)) =
            payload.payload.take()
        else {
            unreachable!()
        };
        payload.payload = Some(v1::normalized_event_payload::Payload::DepthSnapshot(
            v1::DepthSnapshotPayload {
                bid_levels: levels.bid_levels,
                ask_levels: vec![],
            },
        ));
        hub.publish(UnsequencedMarketEvent::new(event).unwrap())
            .unwrap();
    }

    fn send(hub: &MarketStreamHub, feed: &v1::FeedKey, seq: u64, relay: bool) {
        let event = depth_delta(feed, seq, 1);
        if relay {
            hub.relay_item(relayed_depth("predecessor", seq, event))
                .unwrap();
        } else {
            hub.publish(UnsequencedMarketEvent::new(event).unwrap())
                .unwrap();
        }
    }

    fn overlap(feed: &v1::FeedKey) -> (MarketStreamHub, HubSubscription) {
        let venue = v1::ExiVenue::try_from(feed.instrument.as_ref().unwrap().venue).unwrap();
        let (hub, _demand, mut reader) = relaying_consumer(venue, feed);
        seed(&hub, feed, 6);
        send(&hub, feed, 7, true);
        assert_eq!(
            hub.control(request(feed, Action::Prepare)).unwrap().phase,
            Phase::Relaying
        );
        send(&hub, feed, 7, false);
        drain(&mut reader);
        (hub, reader)
    }

    fn events(reader: &mut HubSubscription) -> Vec<(String, u64)> {
        drain(reader)
            .into_iter()
            .filter_map(|item| match item.item {
                Some(Item::Event(e)) => Some((
                    e.identity.unwrap().producer.unwrap().instance_id,
                    e.source_sequence_last.unwrap(),
                )),
                Some(Item::Gap(_)) => panic!("a planned cut must not gap"),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_pending_or_failed_open_is_not_an_admitted_relay() {
        let feed = binance_spot_delta();
        let hub = MarketStreamHub::new(
            v1::ProducerIdentity {
                instance_id: "successor".into(),
            },
            MarketStreamLimits::new(256, 1 << 20),
        )
        .unwrap();
        let feeds = std::slice::from_ref(&feed);
        assert_eq!(hub.begin_relay_checked(feeds, true).unwrap(), feeds);
        assert!(hub.begin_relay_checked(feeds, true).is_err());
        hub.relay_admitted(feeds).unwrap();
        assert!(hub.begin_relay_checked(feeds, true).unwrap().is_empty());
    }

    #[test]
    fn late_copy_and_exact_suffix_survive_commit_and_retry() {
        let feed = binance_spot_delta();
        let (hub, mut reader) = overlap(&feed);
        send(&hub, &feed, 8, true);
        assert_eq!(
            hub.control(request(&feed, Action::Prepare)).unwrap().phase,
            Phase::Holding
        );
        send(&hub, &feed, 9, true);
        assert_eq!(events(&mut reader), [("predecessor".into(), 8)]);
        send(&hub, &feed, 8, false);
        assert_eq!(
            hub.control(request(&feed, Action::Status)).unwrap().phase,
            Phase::Holding
        );
        send(&hub, &feed, 9, false);
        send(&hub, &feed, 10, false);
        let ready = hub.control(request(&feed, Action::Status)).unwrap();
        assert_eq!(ready.phase, Phase::Prepared);
        for action in [
            Action::Commit,
            Action::Status,
            Action::Commit,
            Action::Abort,
        ] {
            let outcome = hub.control(request(&feed, action)).unwrap();
            assert_eq!(outcome.phase, Phase::Committed);
            assert_eq!(
                outcome.cursors[&exi_contract::format_feed_id(&feed).unwrap()].after_feed_sequence,
                Some(8)
            );
        }
        assert_eq!(
            events(&mut reader),
            [("successor".into(), 9), ("successor".into(), 10)]
        );
    }

    #[test]
    fn a_missing_first_suffix_delta_aborts_the_whole_cut() {
        let feed = binance_spot_delta();
        let (hub, mut reader) = overlap(&feed);
        assert_eq!(
            hub.control(request(&feed, Action::Prepare)).unwrap().phase,
            Phase::Prepared
        );
        send(&hub, &feed, 9, false);
        assert_eq!(
            hub.control(request(&feed, Action::Commit)).unwrap().phase,
            Phase::Aborted
        );
        send(&hub, &feed, 8, true);
        send(&hub, &feed, 9, true);
        assert_eq!(
            events(&mut reader),
            [("predecessor".into(), 8), ("predecessor".into(), 9)]
        );
    }

    #[test]
    fn abort_flushes_the_exact_relay_prefix_and_keeps_serving() {
        let feed = binance_spot_delta();
        for cause in [
            "timeout", "epoch", "cancel", "capacity", "conflict", "demand",
        ] {
            let (hub, mut reader) = overlap(&feed);
            assert_eq!(
                hub.control(request(&feed, Action::Prepare)).unwrap().phase,
                Phase::Prepared
            );
            for seq in 8..=39 {
                send(&hub, &feed, seq, true);
            }
            assert!(events(&mut reader).is_empty());
            match cause {
                "timeout" => {
                    hub.lock().unwrap().strict.as_mut().unwrap().deadline = Instant::now();
                    hub.expire().unwrap();
                }
                "epoch" | "conflict" => {
                    let mut event = depth_delta(&feed, 8, 2);
                    if cause == "epoch" {
                        event.connection_epoch += 1;
                    }
                    hub.publish(UnsequencedMarketEvent::new(event).unwrap())
                        .unwrap();
                }
                "capacity" => {
                    hub.lock().unwrap().strict.as_mut().unwrap().candidate_bytes = 1 << 20;
                    send(&hub, &feed, 8, false);
                }
                "demand" => {
                    hub.begin_relay(std::slice::from_ref(&feed)).unwrap();
                }
                _ => {
                    hub.control(request(&feed, Action::Abort)).unwrap();
                }
            }
            let reply = hub.control(request(&feed, Action::Commit)).unwrap();
            assert_eq!(reply.phase, Phase::Aborted, "{cause}");
            send(&hub, &feed, 40, true);
            assert_eq!(
                events(&mut reader),
                (8..=40)
                    .map(|n| ("predecessor".to_owned(), n))
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn connection_local_book_waits_for_a_raw_seed_at_the_cut() {
        let feed = kraken_futures_delta();
        let (hub, mut reader) = overlap(&feed);
        assert_eq!(
            hub.control(request(&feed, Action::Prepare)).unwrap().phase,
            Phase::Holding
        );
        seed(&hub, &feed, 8);
        send(&hub, &feed, 9, false);
        assert_eq!(
            hub.control(request(&feed, Action::Status)).unwrap().phase,
            Phase::Prepared
        );
        assert_eq!(
            hub.control(request(&feed, Action::Commit)).unwrap().phase,
            Phase::Committed
        );
        assert_eq!(
            events(&mut reader),
            [("successor".into(), 8), ("successor".into(), 9)]
        );
    }

    #[tokio::test]
    async fn a_lost_reply_can_be_resolved_over_the_control_socket() {
        use tokio::net::UnixStream;
        let feed = binance_spot_delta();
        let (hub, mut reader) = overlap(&feed);
        let path = PathBuf::from(format!("/tmp/exi-{}.sock", uuid::Uuid::new_v4()));
        let plan = Plan {
            attempt_id: "trial".into(),
            socket: path.clone(),
        };
        let predecessor = Predecessor::new(RolloutHandshakePlan {
            predecessor_endpoint: "http://127.0.0.1:1".into(),
            strict: Some(plan.clone()),
        });
        let (stop, shutdown) = watch::channel(false);
        plan.serve(Arc::new(hub.clone()), predecessor.clone(), shutdown)
            .unwrap();
        let mut stale = UnixStream::connect(&path).await.unwrap();
        stale
            .write_all(b"{\"action\":\"abort\",\"attempt_id\":\"other\"}\n")
            .await
            .unwrap();
        assert_eq!(stale.read(&mut [0]).await.unwrap(), 0);
        for (action, phase) in [
            ("prepare", "prepared"),
            ("commit", "lost"),
            ("status", "committed"),
            ("commit", "committed"),
        ] {
            let mut stream = UnixStream::connect(&path).await.unwrap();
            let body = serde_json::json!({"attempt_id":"trial", "action":action, "predecessor":"predecessor", "successor":"successor", "feeds":[exi_contract::format_feed_id(&feed).unwrap()]});
            stream
                .write_all(format!("{body}\n").as_bytes())
                .await
                .unwrap();
            if phase == "lost" {
                // Wait for the decision without consuming the reply.
                tokio::time::timeout(Duration::from_secs(1), async {
                    while !predecessor.is_gone() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                continue;
            }
            let mut bytes = Vec::new();
            stream.read_to_end(&mut bytes).await.unwrap();
            let reply: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(reply["phase"], phase);
        }
        assert!(predecessor.is_gone());
        assert_eq!(
            drain(&mut reader)
                .iter()
                .filter(
                    |item| matches!(&item.item, Some(Item::Connection(c)) if c.succession.is_some())
                )
                .count(),
            2
        );
        stop.send(true).unwrap();
        tokio::task::yield_now().await;
    }
}

/// Exercise the same control path inside the offline allocation harness.
#[cfg(feature = "corpora")]
#[doc(hidden)]
pub fn replay_control(hub: &MarketStreamHub, request: &[u8]) -> serde_json::Value {
    serde_json::to_value(
        hub.control(serde_json::from_slice(request).unwrap())
            .unwrap(),
    )
    .unwrap()
}
