pub mod strict;
use crate::clock::producer_timestamp_now;
use crate::demand::{StreamAdmission, StreamInterest};
use crate::measurements::StreamCounters;
use crate::rollout_handshake::{FeedHandover, Handover};
use crate::subscriber_delivery::{PushOutcome, SubscriberQueue};
use crate::{
    ExiClockError, MarketEventSequencer, MarketStreamError, SequencedMarketEvent,
    UnsequencedMarketEvent,
};
use exi_contract::{v1, ContractValidationError, ValidateContract};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_stream::Stream;

/// The hub's own bounds: how much one subscriber queue may hold. Nothing is
/// retained for a consumer that missed an event, so there is no replay budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketStreamLimits {
    subscriber_queue_records: usize,
    subscriber_queue_bytes: usize,
}

impl MarketStreamLimits {
    #[must_use]
    pub const fn new(subscriber_queue_records: usize, subscriber_queue_bytes: usize) -> Self {
        Self {
            subscriber_queue_records,
            subscriber_queue_bytes,
        }
    }
}

#[derive(Debug, Error)]
pub enum MarketStreamHubError {
    #[error("market-stream subscriber queue limit must be nonzero")]
    ZeroSubscriberQueueLimit,
    #[error("market-stream subscriber byte limit must be nonzero")]
    ZeroSubscriberByteLimit,
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    Stream(#[from] MarketStreamError),
    #[error("market-stream hub state lock was poisoned")]
    LockPoisoned,
    #[error(
        "market-stream event sequence is not contiguous: expected {expected}, received {received}"
    )]
    NonContiguousSequence { expected: u64, received: u64 },
    #[error("market-stream sequence space is exhausted")]
    SequenceExhausted,
    #[error("market-stream subscriber identifier space is exhausted")]
    SubscriberIdExhausted,
    #[error("market-stream hub is shutting down")]
    ShuttingDown,
    #[error("the predecessor EXI is this process; nothing can be relayed from it")]
    SelfRelay,
    #[error("a prepared feed lost its handover proof")]
    UnprovedCut,
}

#[derive(Clone)]
pub struct MarketStreamHub {
    inner: Arc<HubInner>,
}

struct HubInner {
    producer: v1::ProducerIdentity,
    sequencer: MarketEventSequencer,
    limits: MarketStreamLimits,
    state: Mutex<HubState>,
    shutting_down: AtomicBool,
}

#[derive(Default)]
struct HubState {
    /// The last sequence published for each feed. The sequencer retires a
    /// feed only once every sequence it allocated has been published.
    published_sequences: HashMap<Arc<v1::FeedKey>, u64>,
    active_feeds: HashSet<v1::FeedKey>,
    subscriber_feed_references: HashMap<v1::FeedKey, usize>,
    subscribers: BTreeMap<u64, Subscriber>,
    next_subscriber_id: u64,
    /// Each feed's current connection status and its open gap, which a new
    /// subscriber receives before live items.
    statuses: HashMap<v1::FeedKey, FeedStatuses>,
    /// Events published per venue since EXI started, for `/metrics`.
    venue_events: BTreeMap<i32, u64>,
    /// Feeds a successor still relays from its predecessor, or whose own
    /// stream has not yet reached the last relayed event. The key is shared
    /// with the sequencer, so relaying an own event allocates no key.
    handovers: HashMap<Arc<v1::FeedKey>, FeedHandover>,
    /// The predecessor's producer, from the first event it relayed.
    predecessor_producer: Option<v1::ProducerIdentity>,
    /// Relays the predecessor admitted, named in the readiness report.
    relays_admitted: u64,
    rollout_ready: Option<(u64, bool, usize, usize)>,
    /// Handover outcomes, reported once no relayed feed is left.
    handed_over: HandedOver,
    strict: Option<strict::Attempt>,
}

#[derive(Default)]
struct HandedOver {
    continuous: u64,
    gapped: u64,
    released: u64,
    reported: bool,
}

#[derive(Default)]
struct FeedStatuses {
    connection: Option<v1::MarketStreamItem>,
    gap: Option<v1::MarketStreamItem>,
}

struct Subscriber {
    consumer: String,
    feeds: Vec<v1::FeedKey>,
    queue: Arc<Mutex<SubscriberQueue>>,
    wake: mpsc::Sender<()>,
}

pub struct HubSubscription {
    subscriber_id: u64,
    hub: Weak<HubInner>,
    _interest: StreamInterest,
    prefix: VecDeque<v1::MarketStreamItem>,
    queue: Arc<Mutex<SubscriberQueue>>,
    wake: mpsc::Receiver<()>,
    finished: bool,
}

/// One item on a subscriber stream. An event keeps the shared event handle:
/// the stream encoder writes its feed key from the shared key, so delivering
/// and encoding it copies no key. A status is already an owned wire item.
#[derive(Clone, Debug, PartialEq)]
pub enum MarketStreamDelivery {
    Event(SequencedMarketEvent),
    Status(Box<v1::MarketStreamItem>),
}

impl MarketStreamDelivery {
    /// The owned wire item, for a caller that needs the message itself.
    #[must_use]
    pub fn into_owned_item(self) -> v1::MarketStreamItem {
        match self {
            Self::Event(event) => v1::MarketStreamItem {
                item: Some(v1::market_stream_item::Item::Event(Box::new(
                    event.into_contract(),
                ))),
            },
            Self::Status(item) => *item,
        }
    }

    /// Append this item's wire bytes. The event's feed key is written from the
    /// shared key, so no owned key is built; exposed for the allocation
    /// measurement.
    pub fn encode_to(&self, buffer: &mut Vec<u8>) {
        crate::market_stream_wire::encode_item(self, buffer);
    }

    /// This item's wire length.
    #[must_use]
    pub fn wire_len(&self) -> usize {
        crate::market_stream_wire::item_encoded_len(self)
    }
}

impl MarketStreamHub {
    pub fn new(
        producer: v1::ProducerIdentity,
        limits: MarketStreamLimits,
    ) -> Result<Self, MarketStreamHubError> {
        if limits.subscriber_queue_records == 0 {
            return Err(MarketStreamHubError::ZeroSubscriberQueueLimit);
        }
        if limits.subscriber_queue_bytes == 0 {
            return Err(MarketStreamHubError::ZeroSubscriberByteLimit);
        }
        let sequencer = MarketEventSequencer::new(producer.clone())?;
        Ok(Self {
            inner: Arc::new(HubInner {
                producer,
                sequencer,
                limits,
                state: Mutex::new(HubState {
                    next_subscriber_id: 1,
                    ..HubState::default()
                }),
                shutting_down: AtomicBool::new(false),
            }),
        })
    }

    #[must_use]
    pub fn producer(&self) -> &v1::ProducerIdentity {
        &self.inner.producer
    }

    /// End every live subscriber on shutdown. Each stream delivers what is
    /// already queued and then ends with an unavailable status; dropping the
    /// wake senders wakes parked polls.
    pub fn close_subscribers(&self) {
        self.inner.shutting_down.store(true, Ordering::SeqCst);
        if let Ok(mut state) = self.inner.state.lock() {
            // A successor stopped while it relays, as a deployment rolling it
            // back stops it, names the feeds that held its readiness back.
            for (feed_key, handover) in &state.handovers {
                if handover.demanded
                    && handover.relaying()
                    && !state.handover_is_ready(handover)
                    && !handover.is_quiet()
                {
                    tracing::warn!(
                        feed_key = ?feed_key,
                        cause = handover.readiness_blocker(),
                        "EXI stopped before this relayed feed's own stream was live"
                    );
                }
            }
            state.subscribers.clear();
            state.subscriber_feed_references.clear();
        }
    }

    pub(crate) fn feed_is_active(
        &self,
        feed_key: &v1::FeedKey,
    ) -> Result<bool, MarketStreamHubError> {
        let state = self.lock()?;
        Ok(state.feed_is_active(feed_key))
    }

    /// Whether this feed's last status reported a gap it has not recovered.
    pub(crate) fn feed_has_open_gap(
        &self,
        feed_key: &v1::FeedKey,
    ) -> Result<bool, MarketStreamHubError> {
        let state = self.lock()?;
        Ok(state
            .statuses
            .get(feed_key)
            .is_some_and(FeedStatuses::gap_open))
    }

    /// Sequence one event and publish it to every subscriber of its feed, and
    /// a depth snapshot also to every subscriber of the delta feed it anchors.
    /// Sequencing under the hub lock keeps each feed's events in sequence
    /// order whichever task produced them. A feed a successor still relays
    /// from its predecessor takes the event into its handover instead.
    pub fn publish(
        &self,
        draft: UnsequencedMarketEvent,
    ) -> Result<Option<SequencedMarketEvent>, MarketStreamHubError> {
        self.publish_with_delivery(draft)
            .map(|result| result.map(|(event, _)| event))
    }

    /// Sequence and publish one event, reporting whether a subscriber for its
    /// feed accepted it into its stream queue.
    pub(crate) fn publish_with_delivery(
        &self,
        draft: UnsequencedMarketEvent,
    ) -> Result<Option<(SequencedMarketEvent, bool)>, MarketStreamHubError> {
        let observed_at = producer_timestamp_now()?;
        let mut state = self.lock()?;
        let feed_key = draft
            .contract()
            .feed_key
            .as_ref()
            .expect("unsequenced event always has a validated feed key");
        if state.handovers.contains_key(feed_key) {
            if state.holding() {
                self.check_candidate(&mut state, feed_key, draft.contract(), &observed_at)?;
            }
            // The handover map already owns this feed's shared key, so the
            // relay path takes a reference to it instead of cloning the key.
            let feed_key = Arc::clone(
                state
                    .handovers
                    .get_key_value(feed_key)
                    .expect("the handover was just checked")
                    .0,
            );
            let outcome = state
                .handovers
                .get_mut(&feed_key)
                .expect("the handover was just checked")
                .own_event(draft);
            state.report_live();
            if let Some(outcome) = outcome {
                state.handovers.remove(&feed_key);
                self.hand_over(&mut state, &feed_key, outcome, &observed_at)?;
            }
            return Ok(None);
        }
        self.publish_locked_with_delivery(&mut state, draft, &observed_at)
            .map(Some)
    }

    fn publish_locked(
        &self,
        state: &mut HubState,
        draft: UnsequencedMarketEvent,
        observed_at: &v1::Timestamp,
    ) -> Result<SequencedMarketEvent, MarketStreamHubError> {
        self.publish_locked_with_delivery(state, draft, observed_at)
            .map(|(event, _)| event)
    }

    fn publish_locked_with_delivery(
        &self,
        state: &mut HubState,
        draft: UnsequencedMarketEvent,
        observed_at: &v1::Timestamp,
    ) -> Result<(SequencedMarketEvent, bool), MarketStreamHubError> {
        let event = self.inner.sequencer.sequence(draft)?;
        state.advance(event.feed_key_arc(), event.feed_sequence())?;
        *state
            .venue_events
            .entry(crate::market_stream::feed_venue(event.feed_key()))
            .or_insert(0) += 1;
        let delivered = self.deliver_event(state, &event, observed_at)?;
        Ok((event, delivered))
    }

    fn deliver_event(
        &self,
        state: &mut HubState,
        event: &SequencedMarketEvent,
        observed_at: &v1::Timestamp,
    ) -> Result<bool, MarketStreamHubError> {
        let mut ended = Vec::new();
        let mut delivered = false;
        for (subscriber_id, subscriber) in &state.subscribers {
            let mut queue = subscriber
                .queue
                .lock()
                .map_err(|_| MarketStreamHubError::LockPoisoned)?;
            let Some(route) = queue.route(event.feed_key()) else {
                continue;
            };
            let outcome = queue.push_event(event, event.feed_key(), route, observed_at)?;
            drop(queue);
            if outcome == PushOutcome::Terminated {
                tracing::warn!(
                    consumer = %subscriber.consumer,
                    subscriber_id,
                    feed_key = ?event.feed_key(),
                    "EXI market-data subscriber could not keep up; its stream ends"
                );
            }
            let woken = outcome != PushOutcome::Terminated && subscriber.wake_up();
            if outcome == PushOutcome::Terminated || !woken {
                ended.push(*subscriber_id);
            } else if route == crate::subscriber_delivery::Route::Demanded {
                delivered = true;
            }
        }
        self.inner.remove_subscribers(state, &ended)?;
        Ok(delivered)
    }

    /// Give one subscriber the answer to its open-span demand. The answer is
    /// outside the feed's sequence and reaches no other subscriber; a candle
    /// is withheld once an event of its span or a later one reached this one.
    pub fn deliver_open_span_candle(
        &self,
        subscriber_id: u64,
        candle: v1::OpenSpanCandle,
    ) -> Result<(), MarketStreamHubError> {
        candle.validate_contract()?;
        let observed_at = producer_timestamp_now()?;
        let namespace = v1::FeedSequenceNamespace {
            producer: Some(self.inner.producer.clone()),
            feed_key: candle.feed_key.clone(),
        };
        let mut state = self.lock()?;
        let Some(subscriber) = state.subscribers.get(&subscriber_id) else {
            return Ok(());
        };
        let outcome = subscriber
            .queue
            .lock()
            .map_err(|_| MarketStreamHubError::LockPoisoned)?
            .push_open_span_candle(candle, namespace, &observed_at);
        if outcome == PushOutcome::Withheld {
            return Ok(());
        }
        let ended = outcome == PushOutcome::Terminated || !subscriber.wake_up();
        if ended {
            self.inner
                .remove_subscribers(&mut state, &[subscriber_id])?;
        }
        Ok(())
    }

    pub fn publish_gap(&self, gap: v1::FeedGap) -> Result<(), MarketStreamHubError> {
        self.publish_status(v1::market_stream_item::Item::Gap(gap))
    }

    pub fn publish_connection(
        &self,
        connection: v1::FeedConnectionStatus,
    ) -> Result<(), MarketStreamHubError> {
        self.publish_status(v1::market_stream_item::Item::Connection(connection))
    }

    fn publish_status(
        &self,
        status: v1::market_stream_item::Item,
    ) -> Result<(), MarketStreamHubError> {
        let item = v1::MarketStreamItem { item: Some(status) };
        item.validate_contract()?;
        let feed_key = status_feed_key(&item)
            .expect("validated market-stream status has a feed key")
            .clone();
        let observed_at = producer_timestamp_now()?;
        let mut state = self.lock()?;
        if state.handovers.contains_key(&feed_key) {
            self.abort_hold(&mut state, "own status changed", &observed_at)?;
            // Until the handover the consumer reads the predecessor's statuses.
            let outcome = state
                .handovers
                .get_mut(&feed_key)
                .expect("the handover was just checked")
                .own_status(&item);
            state.report_live();
            if let Some(outcome) = outcome {
                state.handovers.remove(&feed_key);
                self.hand_over(&mut state, &feed_key, outcome, &observed_at)?;
            }
            return Ok(());
        }
        self.publish_status_locked(&mut state, item, &feed_key, &observed_at)
    }

    fn publish_status_locked(
        &self,
        state: &mut HubState,
        item: v1::MarketStreamItem,
        feed_key: &v1::FeedKey,
        observed_at: &v1::Timestamp,
    ) -> Result<(), MarketStreamHubError> {
        if let Some(statuses) = state.statuses.get_mut(feed_key) {
            statuses.retain(&item);
        } else {
            let mut statuses = FeedStatuses::default();
            statuses.retain(&item);
            state.statuses.insert(feed_key.clone(), statuses);
        }
        self.deliver_status(state, item, feed_key, observed_at)
    }

    fn deliver_status(
        &self,
        state: &mut HubState,
        item: v1::MarketStreamItem,
        feed_key: &v1::FeedKey,
        observed_at: &v1::Timestamp,
    ) -> Result<(), MarketStreamHubError> {
        let mut ended = Vec::new();
        for (subscriber_id, subscriber) in &state.subscribers {
            let mut queue = subscriber
                .queue
                .lock()
                .map_err(|_| MarketStreamHubError::LockPoisoned)?;
            let Some(route) = queue.route(feed_key) else {
                continue;
            };
            let outcome = queue.push_status(item.clone(), feed_key, route, observed_at);
            drop(queue);
            if outcome == PushOutcome::Terminated || !subscriber.wake_up() {
                ended.push(*subscriber_id);
            }
        }
        self.inner.remove_subscribers(state, &ended)
    }

    /// Put these demanded feeds under relay from the predecessor, each delta
    /// feed with the snapshot feed that anchors it. Returns the feeds newly
    /// relayed; a feed this process already publishes or relays is not.
    ///
    /// Hidden from the public documentation: the rollout handshake drives it,
    /// and the allocation measurement replays the handover branch.
    #[doc(hidden)]
    pub fn begin_relay(
        &self,
        feeds: &[v1::FeedKey],
    ) -> Result<Vec<v1::FeedKey>, MarketStreamHubError> {
        self.begin_relay_checked(feeds, false)
    }

    pub(crate) fn begin_relay_checked(
        &self,
        feeds: &[v1::FeedKey],
        strict: bool,
    ) -> Result<Vec<v1::FeedKey>, MarketStreamHubError> {
        let byte_limit = self.inner.limits.subscriber_queue_bytes;
        let mut state = self.lock()?;
        if state.holding() {
            self.abort_hold(&mut state, "demand changed", &producer_timestamp_now()?)?;
        }
        // A failed or concurrent open can leave a handover without a pump.
        // A feed already publishing locally also cannot be moved onto a relay.
        if strict
            && feeds.iter().flat_map(with_paired_snapshot).any(|key| {
                state.published_sequences.contains_key(&key)
                    || state.handovers.get(&key).is_some_and(|h| !h.relay_admitted)
            })
        {
            return Err(MarketStreamHubError::UnprovedCut);
        }
        let mut begun = Vec::new();
        for feed in feeds {
            if let Some(handover) = state.handovers.get_mut(feed) {
                handover.demanded = true;
                continue;
            }
            if state.published_sequences.contains_key(feed) {
                continue;
            }
            for key in with_paired_snapshot(feed) {
                if state.published_sequences.contains_key(&key)
                    || state.handovers.contains_key(&key)
                {
                    continue;
                }
                // The own connection may have reported before the relay began.
                let anchor_delta = paired_delta_key(&key).filter(|_| {
                    key.parameters
                        .as_ref()
                        .is_some_and(|parameters| parameters.snapshot_cadence.is_none())
                });
                let mut handover = FeedHandover::new(byte_limit, key == *feed, anchor_delta);
                if let Some(statuses) = state.statuses.get(&key) {
                    for item in statuses.connection.iter().chain(statuses.gap.iter()) {
                        handover.own_status(item);
                    }
                }
                state.handovers.insert(Arc::new(key), handover);
            }
            begun.push(feed.clone());
        }
        state.report_live();
        Ok(begun)
    }

    /// The predecessor accepted the relay of these feeds.
    ///
    /// Hidden from the public documentation: the rollout handshake drives it,
    /// and the allocation measurement replays the handover branch.
    #[doc(hidden)]
    pub fn relay_admitted(&self, feeds: &[v1::FeedKey]) -> Result<(), MarketStreamHubError> {
        let mut state = self.lock()?;
        for key in feeds.iter().flat_map(with_paired_snapshot) {
            if let Some(handover) = state.handovers.get_mut(&key) {
                handover.relay_admitted();
            }
        }
        state.relays_admitted += 1;
        state.handed_over.reported = false;
        state.report_live();
        Ok(())
    }

    /// Deliver one item of the predecessor's stream unchanged. An item of a
    /// feed already handed over is not delivered again.
    ///
    /// Hidden from the public documentation: the rollout handshake drives it,
    /// and the allocation measurement replays the predecessor's stream.
    #[doc(hidden)]
    pub fn relay_item(&self, item: v1::MarketStreamItem) -> Result<(), MarketStreamHubError> {
        use v1::market_stream_item::Item;

        let observed_at = producer_timestamp_now()?;
        match item.item {
            Some(Item::Event(event)) => {
                let event = SequencedMarketEvent::relayed(*event)?;
                if event.producer() == &self.inner.producer {
                    return Err(MarketStreamHubError::SelfRelay);
                }
                let mut state = self.lock()?;
                if !state
                    .handovers
                    .get(event.feed_key())
                    .is_some_and(FeedHandover::relaying)
                {
                    return Ok(());
                }
                if state.holding() && self.hold_backup(&mut state, &event, &observed_at)? {
                    return Ok(());
                }
                state
                    .predecessor_producer
                    .get_or_insert_with(|| event.producer().clone());
                if let Some(handover) = state.handovers.get_mut(event.feed_key()) {
                    handover.relayed_event(&event);
                    state.report_live();
                }
                self.deliver_event(&mut state, &event, &observed_at)
                    .map(|_| ())
            }
            Some(status @ (Item::Gap(_) | Item::Connection(_) | Item::Reset(_))) => {
                let item = v1::MarketStreamItem { item: Some(status) };
                item.validate_contract()?;
                let namespace = status_namespace(&item)
                    .expect("validated market-stream status has a namespace")
                    .clone();
                if namespace.producer.as_ref() == Some(&self.inner.producer) {
                    return Err(MarketStreamHubError::SelfRelay);
                }
                let feed_key = namespace
                    .feed_key
                    .clone()
                    .expect("validated namespace has a feed key");
                let mut state = self.lock()?;
                if !state
                    .handovers
                    .get(&feed_key)
                    .is_some_and(FeedHandover::relaying)
                {
                    return Ok(());
                };
                if state.holding() {
                    self.abort_hold(&mut state, "predecessor status changed", &observed_at)?;
                }
                state
                    .handovers
                    .get_mut(&feed_key)
                    .expect("relaying")
                    .relayed_status(&namespace, &item);
                state.report_live();
                self.deliver_status(&mut state, item, &feed_key, &observed_at)
            }
            _ => Ok(()),
        }
    }

    /// The predecessor's relay ended: hand each feed over and report any
    /// unproved join as a gap, including a quiet feed with no own observation.
    ///
    /// Hidden from the public documentation: the rollout handshake drives it,
    /// and the allocation measurement replays the handover branch.
    #[doc(hidden)]
    pub fn end_relay(&self, feeds: &[v1::FeedKey]) -> Result<(), MarketStreamHubError> {
        let observed_at = producer_timestamp_now()?;
        let mut state = self.lock()?;
        for feed in feeds {
            let demanded = state.feed_is_active(feed);
            for key in with_paired_snapshot(feed) {
                if !demanded {
                    state.handovers.remove(&key);
                    continue;
                }
                let producer = state.predecessor_producer.clone();
                let Some(handover) = state.handovers.get_mut(&key) else {
                    continue;
                };
                if handover.relaying() && !handover.is_ready() && !handover.is_quiet() {
                    tracing::warn!(
                        feed_key = ?key,
                        cause = handover.readiness_blocker(),
                        "the predecessor stopped before this feed was ready"
                    );
                }
                if let Some(outcome) = handover.end_relay(&key, producer.as_ref()) {
                    state.handovers.remove(&key);
                    self.hand_over(&mut state, &key, outcome, &observed_at)?;
                }
            }
        }
        state.report_live();
        state.report_handed_over();
        Ok(())
    }

    fn succession_status(
        &self,
        feed_key: &v1::FeedKey,
        connection_epoch: u64,
        rollout_handshake: v1::FeedSuccession,
        observed_at: &v1::Timestamp,
    ) -> v1::MarketStreamItem {
        let namespace = v1::FeedSequenceNamespace {
            producer: Some(self.inner.producer.clone()),
            feed_key: Some(feed_key.clone()),
        };
        v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Connection(
                v1::FeedConnectionStatus {
                    namespace: Some(namespace),
                    connection_epoch,
                    state: v1::FeedConnectionState::Connected as i32,
                    continuity: v1::FeedContinuityState::Continuous as i32,
                    observed_at: Some(*observed_at),
                    problem: None,
                    succession: Some(Box::new(rollout_handshake)),
                },
            )),
        }
    }

    /// Publish one feed's handover status and the own events after it.
    fn hand_over(
        &self,
        state: &mut HubState,
        feed_key: &v1::FeedKey,
        outcome: Handover,
        observed_at: &v1::Timestamp,
    ) -> Result<(), MarketStreamHubError> {
        let namespace = v1::FeedSequenceNamespace {
            producer: Some(self.inner.producer.clone()),
            feed_key: Some(feed_key.clone()),
        };
        let depth_delta =
            v1::EventFamily::try_from(feed_key.family) == Ok(v1::EventFamily::DepthDelta);
        let drafts = match outcome {
            Handover::Continuous {
                rollout_handshake,
                connection_epoch,
                drafts,
            } => {
                state.handed_over.continuous += 1;
                tracing::info!(
                    feed_key = ?feed_key,
                    after_feed_sequence = ?rollout_handshake.after_feed_sequence,
                    "feed handed over from the predecessor EXI without a gap"
                );
                let item = self.succession_status(
                    feed_key,
                    connection_epoch,
                    rollout_handshake,
                    observed_at,
                );
                item.validate_contract()?;
                self.publish_status_locked(state, item, feed_key, observed_at)?;
                drafts
            }
            Handover::Reset {
                connection_epoch,
                status,
                drafts,
                reason,
            } => {
                state.handed_over.gapped += 1;
                tracing::warn!(
                    feed_key = ?feed_key,
                    cause = reason.cause,
                    unmatched_relayed = reason.unmatched_relayed,
                    last_unmatched_order = ?reason.last_unmatched_order,
                    first_own_order = ?reason.first_own_order,
                    "feed handed over from the predecessor EXI with a gap"
                );
                let connection = status.or_else(|| {
                    connection_epoch.map(|connection_epoch| v1::MarketStreamItem {
                        item: Some(v1::market_stream_item::Item::Connection(
                            v1::FeedConnectionStatus {
                                namespace: Some(namespace.clone()),
                                connection_epoch,
                                state: v1::FeedConnectionState::Connected as i32,
                                continuity: if depth_delta {
                                    v1::FeedContinuityState::ResetRequired as i32
                                } else {
                                    v1::FeedContinuityState::Gapped as i32
                                },
                                observed_at: Some(*observed_at),
                                problem: Some(crate::rollout_handshake::unjoined_problem()),
                                succession: None,
                            },
                        )),
                    })
                });
                let gap = v1::MarketStreamItem {
                    item: Some(v1::market_stream_item::Item::Gap(v1::FeedGap {
                        namespace: Some(namespace),
                        missing_feed_sequences: None,
                        cause: v1::FeedGapCause::ConnectionReplaced as i32,
                        recovery: if depth_delta {
                            v1::FeedGapRecovery::ResetFromSnapshot as i32
                        } else {
                            v1::FeedGapRecovery::ContinueCurrent as i32
                        },
                        observed_at: Some(*observed_at),
                        last_good_source_timestamp: None,
                        first_recovered_source_timestamp: None,
                        connection_epoch,
                    })),
                };
                for item in connection.into_iter().chain(std::iter::once(gap)) {
                    item.validate_contract()?;
                    self.publish_status_locked(state, item, feed_key, observed_at)?;
                }
                drafts
            }
            Handover::Released { status, drafts } => {
                state.handed_over.released += 1;
                if let Some(item) = status {
                    self.publish_status_locked(state, item, feed_key, observed_at)?;
                }
                drafts
            }
        };
        for draft in drafts {
            self.publish_locked(state, draft, observed_at)?;
        }
        state.report_handed_over();
        Ok(())
    }

    /// Replace only one venue's slice of the active feed set. Each venue
    /// acquisition lane owns its own transport, so its reconcile never retires
    /// another venue's feed metadata.
    pub(crate) fn replace_active_feeds_for_venue(
        &self,
        venue: v1::ExiVenue,
        active_feeds: &[v1::FeedKey],
    ) -> Result<(), MarketStreamHubError> {
        let mut replacement = HashSet::with_capacity(active_feeds.len());
        for feed_key in active_feeds {
            feed_key.validate_contract()?;
            replacement.insert(feed_key.clone());
        }
        let mut state = self.lock()?;
        let mut retired = Vec::new();
        state.active_feeds.retain(|feed_key| {
            if crate::market_stream::feed_venue(feed_key) != venue as i32 {
                return true;
            }
            if !replacement.contains(feed_key) {
                retired.push(feed_key.clone());
            }
            false
        });
        state.active_feeds.extend(replacement);
        self.inner.prune(&mut state, retired)
    }

    /// Register one stream. Its first items are the admission results, then
    /// the current connection status and open gap of each admitted feed.
    pub fn subscribe(
        &self,
        consumer: String,
        admission: StreamAdmission,
        interest: StreamInterest,
    ) -> Result<HubSubscription, MarketStreamHubError> {
        if self.inner.shutting_down.load(Ordering::SeqCst) {
            return Err(MarketStreamHubError::ShuttingDown);
        }
        let mut state = self.lock()?;
        if state.holding() {
            self.abort_hold(&mut state, "subscriber changed", &producer_timestamp_now()?)?;
        }
        let subscriber_id = state.next_subscriber_id;
        state.next_subscriber_id = subscriber_id
            .checked_add(1)
            .ok_or(MarketStreamHubError::SubscriberIdExhausted)?;
        let mut prefix = admission
            .results
            .into_iter()
            .map(|result| v1::MarketStreamItem {
                item: Some(v1::market_stream_item::Item::Admission(result)),
            })
            .collect::<VecDeque<_>>();
        let mut seen = HashSet::new();
        for feed in &admission.feeds {
            // A delta feed's stream also carries its paired snapshot feed.
            for key in with_paired_snapshot(&feed.feed_key) {
                // A relayed feed's consumer reads the predecessor's statuses.
                if !seen.insert(key.clone())
                    || state
                        .handovers
                        .get(&key)
                        .is_some_and(FeedHandover::relaying)
                {
                    continue;
                }
                if let Some(statuses) = state.statuses.get(&key) {
                    prefix.extend(statuses.connection.iter().cloned());
                    prefix.extend(statuses.gap.iter().cloned());
                }
            }
        }
        let queue = Arc::new(Mutex::new(SubscriberQueue::new(
            &admission.feeds,
            self.inner.limits.subscriber_queue_records,
            self.inner.limits.subscriber_queue_bytes,
        )));
        let (wake_sender, wake) = mpsc::channel(1);
        let feeds = admission
            .feeds
            .into_iter()
            .map(|feed| feed.feed_key)
            .collect::<Vec<_>>();
        for feed in &feeds {
            *state
                .subscriber_feed_references
                .entry(feed.clone())
                .or_insert(0) += 1;
        }
        state.subscribers.insert(
            subscriber_id,
            Subscriber {
                consumer,
                feeds,
                queue: Arc::clone(&queue),
                wake: wake_sender,
            },
        );
        Ok(HubSubscription {
            subscriber_id,
            hub: Arc::downgrade(&self.inner),
            _interest: interest,
            prefix,
            queue,
            wake,
            finished: false,
        })
    }

    /// Events published per venue since EXI started.
    pub fn venue_events_published(&self) -> Result<Vec<(i32, u64)>, MarketStreamHubError> {
        Ok(self
            .lock()?
            .venue_events
            .iter()
            .map(|(venue, count)| (*venue, *count))
            .collect())
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, HubState>, MarketStreamHubError> {
        self.inner
            .state
            .lock()
            .map_err(|_| MarketStreamHubError::LockPoisoned)
    }
}

impl HubInner {
    fn remove_subscribers(
        &self,
        state: &mut HubState,
        subscriber_ids: &[u64],
    ) -> Result<(), MarketStreamHubError> {
        let mut released = Vec::new();
        for subscriber_id in subscriber_ids {
            if let Some(subscriber) = state.subscribers.remove(subscriber_id) {
                for feed in subscriber.feeds {
                    let remove =
                        state
                            .subscriber_feed_references
                            .get_mut(&feed)
                            .is_some_and(|references| {
                                *references -= 1;
                                *references == 0
                            });
                    if remove {
                        state.subscriber_feed_references.remove(&feed);
                        released.push(feed);
                    }
                }
            }
        }
        self.prune(state, released)
    }

    /// Forget publication tracking and statuses once a feed is neither acquired
    /// nor demanded and every allocated sequence was published. Its identity
    /// counter stays with the sequencer for this producer's lifetime.
    fn prune(
        &self,
        state: &mut HubState,
        candidates: Vec<v1::FeedKey>,
    ) -> Result<(), MarketStreamHubError> {
        for feed_key in candidates {
            if state.feed_is_active(&feed_key) {
                continue;
            }
            let published = state.published_sequences.get(&feed_key).copied();
            if !self
                .sequencer
                .retire_feed_if_fully_published(&feed_key, published)?
            {
                continue;
            }
            state.published_sequences.remove(&feed_key);
            state.statuses.remove(&feed_key);
        }
        Ok(())
    }
}

impl HubState {
    /// A snapshot whose key has no cadence need not be read again to retire the
    /// predecessor while its relay is continuous and its demanded delta has recovered.
    fn handover_is_ready(&self, handover: &FeedHandover) -> bool {
        handover.is_ready()
            || (handover.relay_is_continuous()
                && handover.anchor_delta.as_ref().is_some_and(|key| {
                    self.handovers.get(key).is_some_and(|delta| {
                        delta.demanded
                            && delta.relaying()
                            && delta.is_ready()
                            && delta.own_connection_is_continuous()
                    })
                }))
    }

    /// The deploy rail reads this line for the rollout handshake's outcome.
    fn report_handed_over(&mut self) {
        if self.relays_admitted > 0 && self.handovers.is_empty() && !self.handed_over.reported {
            self.handed_over.reported = true;
            tracing::info!(
                continuous = self.handed_over.continuous,
                gapped = self.handed_over.gapped,
                released = self.handed_over.released,
                "every relayed feed handed over"
            );
        }
    }

    /// Judge demanded feeds. A delta's paired snapshot travels with its relay,
    /// but is not a separate acquisition requirement unless demanded itself.
    /// Quiet feeds still hand over with a gap. The rail reads this line.
    fn report_live(&mut self) {
        let (live, quiet, blocked) = self
            .handovers
            .values()
            .filter(|handover| handover.demanded && handover.relaying())
            .fold((0, 0, 0), |(live, quiet, blocked), handover| {
                if self.handover_is_ready(handover) {
                    (live + 1, quiet, blocked)
                } else if handover.is_quiet() {
                    (live, quiet + 1, blocked)
                } else {
                    (live, quiet, blocked + 1)
                }
            });
        let ready = self.relays_admitted > 0 && live > 0 && blocked == 0;
        let observation = (self.relays_admitted, ready, quiet, blocked);
        if self.rollout_ready != Some(observation) {
            self.rollout_ready = Some(observation);
            tracing::info!(
                relays = self.relays_admitted,
                feeds = live + quiet + blocked,
                live_feeds = live,
                quiet_feeds = quiet,
                blocked_feeds = blocked,
                ready,
                "EXI rollout readiness changed"
            );
        }
    }

    fn feed_is_active(&self, feed_key: &v1::FeedKey) -> bool {
        self.active_feeds.contains(feed_key)
            || self.subscriber_feed_references.contains_key(feed_key)
    }

    /// Record one published sequence. A sequence the hub has not reached yet
    /// is refused, because the sequencer's retirement of a feed depends on
    /// this count being complete.
    fn advance(
        &mut self,
        feed_key: &Arc<v1::FeedKey>,
        feed_sequence: u64,
    ) -> Result<(), MarketStreamHubError> {
        if let Some(current) = self.published_sequences.get_mut(&**feed_key) {
            let expected = current
                .checked_add(1)
                .ok_or(MarketStreamHubError::SequenceExhausted)?;
            if feed_sequence != expected {
                return Err(MarketStreamHubError::NonContiguousSequence {
                    expected,
                    received: feed_sequence,
                });
            }
            // The entry already owns a key; updating it in place keeps this
            // map free of key allocations after a feed's first event.
            *current = feed_sequence;
            return Ok(());
        }
        // The first event's key is the sequencer's shared key, so this map
        // entry adds a reference, not a key copy.
        self.published_sequences
            .insert(Arc::clone(feed_key), feed_sequence);
        Ok(())
    }
}

impl FeedStatuses {
    /// A continuous connection status closes the open gap.
    fn retain(&mut self, item: &v1::MarketStreamItem) {
        match item.item.as_ref() {
            Some(v1::market_stream_item::Item::Connection(connection)) => {
                if connection.continuity == v1::FeedContinuityState::Continuous as i32 {
                    self.gap = None;
                }
                self.connection = Some(item.clone());
            }
            Some(v1::market_stream_item::Item::Gap(_)) => self.gap = Some(item.clone()),
            _ => {}
        }
    }

    fn gap_open(&self) -> bool {
        self.gap.is_some()
            || self.connection.as_ref().is_some_and(|item| {
                matches!(
                    item.item.as_ref(),
                    Some(v1::market_stream_item::Item::Connection(connection))
                        if connection.continuity != v1::FeedContinuityState::Continuous as i32
                )
            })
    }
}

impl Subscriber {
    /// Wake the stream's poll. False when the stream is gone.
    fn wake_up(&self) -> bool {
        !matches!(
            self.wake.try_send(()),
            Err(mpsc::error::TrySendError::Closed(()))
        )
    }
}

/// The delta feed whose subscribers also receive this depth snapshot feed's
/// events and statuses.
fn paired_delta_key(feed_key: &v1::FeedKey) -> Option<v1::FeedKey> {
    (v1::EventFamily::try_from(feed_key.family) == Ok(v1::EventFamily::DepthSnapshot))
        .then(|| crate::market_stream::feed_key_in_family(feed_key, v1::EventFamily::DepthDelta))
}

fn status_feed_key(item: &v1::MarketStreamItem) -> Option<&v1::FeedKey> {
    status_namespace(item)?.feed_key.as_ref()
}

fn status_namespace(item: &v1::MarketStreamItem) -> Option<&v1::FeedSequenceNamespace> {
    use v1::market_stream_item::Item;

    match item.item.as_ref()? {
        Item::Gap(gap) => gap.namespace.as_ref(),
        Item::Reset(reset) => reset.namespace.as_ref(),
        Item::Connection(connection) => connection.namespace.as_ref(),
        Item::Event(_) | Item::Admission(_) | Item::OpenSpanCandle(_) => None,
    }
}

/// A demanded feed, and for a depth delta feed the snapshot feed that anchors it.
fn with_paired_snapshot(feed: &v1::FeedKey) -> Vec<v1::FeedKey> {
    let mut keys = vec![feed.clone()];
    if v1::EventFamily::try_from(feed.family) == Ok(v1::EventFamily::DepthDelta) {
        keys.push(crate::market_stream::feed_key_in_family(
            feed,
            v1::EventFamily::DepthSnapshot,
        ));
    }
    keys
}

impl HubSubscription {
    /// This stream's subscriber, to address its open-span answers.
    #[must_use]
    pub fn subscriber_id(&self) -> u64 {
        self.subscriber_id
    }

    /// Report this stream's queue depth into its consumer-stream counters.
    pub(crate) fn measure_queue(&self, counters: Arc<StreamCounters>) {
        if let Ok(mut queue) = self.queue.lock() {
            queue.measure(counters);
        }
    }
}

impl Stream for HubSubscription {
    type Item = Result<MarketStreamDelivery, tonic::Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.finished {
            return Poll::Ready(None);
        }
        if let Some(item) = this.prefix.pop_front() {
            return Poll::Ready(Some(Ok(MarketStreamDelivery::Status(Box::new(item)))));
        }
        let mut closed = false;
        loop {
            let (item, finished) = match this.queue.lock() {
                Ok(mut queue) => (queue.pop(), queue.is_finished()),
                Err(_) => {
                    this.finished = true;
                    return Poll::Ready(Some(Err(tonic::Status::internal(
                        "EXI subscriber delivery state unavailable",
                    ))));
                }
            };
            // On shutdown the stream still delivers what was queued before it.
            if let Some(item) = item {
                return Poll::Ready(Some(Ok(item)));
            }
            if this
                .hub
                .upgrade()
                .is_none_or(|hub| hub.shutting_down.load(Ordering::SeqCst))
            {
                this.finished = true;
                return Poll::Ready(Some(Err(tonic::Status::unavailable(
                    "EXI is shutting down; open a new stream on its replacement",
                ))));
            }
            if finished || closed {
                this.finished = true;
                return Poll::Ready(None);
            }
            match Pin::new(&mut this.wake).poll_recv(cx) {
                Poll::Ready(Some(())) => {}
                Poll::Ready(None) => closed = true,
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl Drop for HubSubscription {
    fn drop(&mut self) {
        if let Some(hub) = self.hub.upgrade() {
            if let Ok(mut state) = hub.state.lock() {
                if let Err(error) = hub.remove_subscribers(&mut state, &[self.subscriber_id]) {
                    tracing::warn!(%error, "failed to release a closed market-data stream");
                }
            }
        }
    }
}
