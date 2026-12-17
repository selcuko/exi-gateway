//! One subscriber's bounded delivery queue.
//!
//! Items leave in the order they were published. A feed the consumer declared
//! conflatable may have its one unread value replaced by a newer value that
//! supersedes it; the replacement records the superseded sequences and moves
//! to the back. A feed's newer connection status, or newer gap without a
//! sequence range, replaces its unread one of the same kind queued since the
//! feed's last event, in place. Anything else that
//! does not fit ends this subscriber's stream with one terminal gap. Nothing is
//! dropped silently. A Kline feed's open-span candle, answered for this
//! subscriber alone, is queued only while no event of that span or a later one
//! has been queued for it.

use crate::demand::AdmittedFeed;
use crate::market_hub::MarketStreamDelivery;
use crate::market_stream::{feed_key_in_family, replace_conflated_event};
use crate::measurements::StreamCounters;
use crate::venue::historical::contract_timestamp_ceil_ms;
use crate::{MarketStreamError, SequencedMarketEvent};
use exi_contract::v1;
use prost::Message;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

pub(crate) struct SubscriberQueue {
    feeds: HashMap<v1::FeedKey, FeedRule>,
    items: VecDeque<Queued>,
    next_id: u64,
    queued_bytes: usize,
    record_limit: usize,
    byte_limit: usize,
    terminated: bool,
    counters: Option<Arc<StreamCounters>>,
    /// Feeds whose open-span candle this subscriber still awaits.
    awaited_open_spans: usize,
}

struct FeedRule {
    /// Whether this queue serves the feed itself or the depth delta that the
    /// feed anchors.
    route: Route,
    conflatable: bool,
    /// The queued, unread value of this feed that a newer value may replace.
    /// The item may already have been delivered; the lookup skips an id that
    /// is no longer queued.
    pending: Option<u64>,
    /// This feed's status items queued since its last queued event; a newer
    /// status of the same kind replaces one of them.
    statuses: Vec<u64>,
    open_span: OpenSpan,
}

/// Where this subscriber's open-span candle of a Kline feed stands.
#[derive(Clone, Copy, PartialEq, Eq)]
enum OpenSpan {
    NotAsked,
    /// Asked and not yet answered, with the newest candle open queued since.
    Awaited(Option<i64>),
    Answered,
}

struct Queued {
    id: u64,
    item: QueuedItem,
    bytes: usize,
}

enum QueuedItem {
    /// The event handle shares its content and feed key with the publisher and
    /// every other subscriber, so queueing an event copies neither.
    Event(SequencedMarketEvent),
    Status(Box<v1::MarketStreamItem>),
}

impl QueuedItem {
    fn encoded_len(&self) -> usize {
        match self {
            Self::Event(event) => event.encoded_len(),
            Self::Status(item) => item.encoded_len(),
        }
    }

    fn into_delivery(self) -> MarketStreamDelivery {
        match self {
            Self::Event(event) => MarketStreamDelivery::Event(event),
            Self::Status(item) => MarketStreamDelivery::Status(item),
        }
    }
}

/// How an event reaches this subscriber: its own feed, or the snapshot that
/// anchors a depth delta feed it demands.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    Demanded,
    PairedSnapshot,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PushOutcome {
    Queued,
    Conflated,
    /// Nothing was queued: the item is not this subscriber's to receive.
    Withheld,
    Terminated,
}

impl SubscriberQueue {
    pub(crate) fn new(feeds: &[AdmittedFeed], record_limit: usize, byte_limit: usize) -> Self {
        let mut rules = HashMap::with_capacity(feeds.len());
        for feed in feeds {
            rules.insert(
                feed.feed_key.clone(),
                FeedRule {
                    route: Route::Demanded,
                    conflatable: feed.conflatable,
                    pending: None,
                    statuses: Vec::new(),
                    open_span: if feed.open_span_candle {
                        OpenSpan::Awaited(None)
                    } else {
                        OpenSpan::NotAsked
                    },
                },
            );
        }
        // A depth snapshot also reaches the subscribers of its paired delta
        // feed; registering that key here keeps event routing to one lookup.
        for feed in feeds {
            if v1::EventFamily::try_from(feed.feed_key.family) != Ok(v1::EventFamily::DepthDelta) {
                continue;
            }
            rules
                .entry(feed_key_in_family(
                    &feed.feed_key,
                    v1::EventFamily::DepthSnapshot,
                ))
                .or_insert(FeedRule {
                    route: Route::PairedSnapshot,
                    conflatable: false,
                    pending: None,
                    statuses: Vec::new(),
                    open_span: OpenSpan::NotAsked,
                });
        }
        let awaited_open_spans = feeds.iter().filter(|feed| feed.open_span_candle).count();
        Self {
            feeds: rules,
            items: VecDeque::new(),
            next_id: 0,
            queued_bytes: 0,
            record_limit,
            byte_limit,
            terminated: false,
            counters: None,
            awaited_open_spans,
        }
    }

    /// Report this queue's capacity, and its depth whenever an item enters it
    /// or its stream reads it.
    pub(crate) fn measure(&mut self, counters: Arc<StreamCounters>) {
        counters.set_queue_capacity(self.record_limit);
        counters.queued(self.items.len());
        self.counters = Some(counters);
    }

    pub(crate) fn reserve_available(&self, records: usize, bytes: usize) -> bool {
        !self.terminated
            && self.items.len().saturating_add(records) <= self.record_limit
            && self.queued_bytes.saturating_add(bytes) <= self.byte_limit
    }

    pub(crate) fn lossless(&self) -> bool {
        self.feeds.values().all(|rule| !rule.conflatable)
    }

    pub(crate) fn route(&self, feed_key: &v1::FeedKey) -> Option<Route> {
        self.feeds.get(feed_key).map(|rule| rule.route)
    }

    /// `feed_key` is the event's own feed key; the publisher owns it once.
    pub(crate) fn push_event(
        &mut self,
        event: &SequencedMarketEvent,
        feed_key: &v1::FeedKey,
        route: Route,
        observed_at: &v1::Timestamp,
    ) -> Result<PushOutcome, MarketStreamError> {
        if self.terminated {
            return Ok(PushOutcome::Terminated);
        }
        // Only a subscriber awaiting an open span, and only for a candle,
        // looks the feed up again.
        if self.awaited_open_spans > 0 {
            if let Some(open_ms) = kline_open_ms(event) {
                if let Some(OpenSpan::Awaited(newest)) =
                    self.feeds.get_mut(feed_key).map(|rule| &mut rule.open_span)
                {
                    *newest = Some(newest.map_or(open_ms, |held| held.max(open_ms)));
                }
            }
        }
        let replaceable = route == Route::Demanded
            && self
                .feeds
                .get(feed_key)
                .is_some_and(|rule| rule.conflatable)
            && superseding_family(event.feed_key());
        if replaceable {
            if let Some(position) = self.pending_position(feed_key) {
                let QueuedItem::Event(pending) = &self.items[position].item else {
                    unreachable!("a pending position always holds an event");
                };
                if value_supersedes(pending, event) {
                    let replacement = replace_conflated_event(pending, event)?;
                    let removed = self
                        .items
                        .remove(position)
                        .expect("pending position is inside the queue");
                    self.queued_bytes -= removed.bytes;
                    self.enqueue(Some(feed_key), QueuedItem::Event(replacement), true);
                    return Ok(PushOutcome::Conflated);
                }
            }
        }
        let item = QueuedItem::Event(event.clone());
        if !self.fits(&item) {
            self.terminate(v1::FeedGap {
                namespace: Some(event.namespace()),
                missing_feed_sequences: Some(v1::FeedSequenceRange {
                    first: event.feed_sequence(),
                    last: event.feed_sequence(),
                }),
                cause: v1::FeedGapCause::SubscriberOverflow as i32,
                recovery: v1::FeedGapRecovery::TerminateStream as i32,
                observed_at: Some(*observed_at),
                last_good_source_timestamp: None,
                first_recovered_source_timestamp: None,
                connection_epoch: Some(event.message().connection_epoch),
            });
            return Ok(PushOutcome::Terminated);
        }
        let tracked = (route == Route::Demanded).then_some(feed_key);
        self.enqueue(tracked, item, replaceable);
        Ok(PushOutcome::Queued)
    }

    /// `feed_key` is the status's own feed key; the publisher owns it once.
    pub(crate) fn push_status(
        &mut self,
        item: v1::MarketStreamItem,
        feed_key: &v1::FeedKey,
        route: Route,
        observed_at: &v1::Timestamp,
    ) -> PushOutcome {
        if self.terminated {
            return PushOutcome::Terminated;
        }
        if route == Route::Demanded && self.replace_status(feed_key, &item) {
            return PushOutcome::Conflated;
        }
        let namespace = status_namespace(&item).cloned();
        let item = QueuedItem::Status(Box::new(item));
        if !self.fits(&item) {
            self.terminate(v1::FeedGap {
                namespace,
                missing_feed_sequences: None,
                cause: v1::FeedGapCause::SubscriberOverflow as i32,
                recovery: v1::FeedGapRecovery::TerminateStream as i32,
                observed_at: Some(*observed_at),
                last_good_source_timestamp: None,
                first_recovered_source_timestamp: None,
                connection_epoch: None,
            });
            return PushOutcome::Terminated;
        }
        let id = self.next_id;
        self.enqueue(None, item, false);
        if route == Route::Demanded {
            if let Some(rule) = self.feeds.get_mut(feed_key) {
                rule.statuses.push(id);
            }
        }
        PushOutcome::Queued
    }

    /// Replace this feed's unread status of the same kind, queued since its
    /// last event, with `item`. False when there is none or the replacement
    /// would not fit.
    fn replace_status(&mut self, feed_key: &v1::FeedKey, item: &v1::MarketStreamItem) -> bool {
        let Some(rule) = self.feeds.get(feed_key) else {
            return false;
        };
        let mut queued = Vec::with_capacity(rule.statuses.len());
        let mut target = None;
        for id in &rule.statuses {
            let Ok(position) = self.items.binary_search_by_key(id, |queued| queued.id) else {
                continue;
            };
            queued.push(*id);
            if let QueuedItem::Status(old) = &self.items[position].item {
                if target.is_none() && status_replaces(old, item) {
                    target = Some(position);
                }
            }
        }
        if let Some(rule) = self.feeds.get_mut(feed_key) {
            rule.statuses = queued;
        }
        let Some(position) = target else {
            return false;
        };
        let replacement = QueuedItem::Status(Box::new(item.clone()));
        let bytes = replacement.encoded_len();
        let old_bytes = self.items[position].bytes;
        if self.queued_bytes - old_bytes + bytes > self.byte_limit {
            return false;
        }
        self.queued_bytes = self.queued_bytes - old_bytes + bytes;
        self.items[position].item = replacement;
        self.items[position].bytes = bytes;
        true
    }

    /// Queue this subscriber's open-span answer for its feed once. A candle is
    /// left out when an event of its span or a later one was already queued.
    pub(crate) fn push_open_span_candle(
        &mut self,
        candle: v1::OpenSpanCandle,
        namespace: v1::FeedSequenceNamespace,
        observed_at: &v1::Timestamp,
    ) -> PushOutcome {
        if self.terminated {
            return PushOutcome::Terminated;
        }
        let Some(rule) = candle
            .feed_key
            .as_ref()
            .and_then(|feed_key| self.feeds.get_mut(feed_key))
        else {
            return PushOutcome::Withheld;
        };
        let OpenSpan::Awaited(newest) = rule.open_span else {
            return PushOutcome::Withheld;
        };
        rule.open_span = OpenSpan::Answered;
        self.awaited_open_spans -= 1;
        let candle_open_ms = match &candle.outcome {
            Some(v1::open_span_candle::Outcome::Candle(kline)) => kline
                .open_time
                .as_ref()
                .and_then(|open_time| contract_timestamp_ceil_ms(open_time).ok()),
            _ => None,
        };
        if newest
            .zip(candle_open_ms)
            .is_some_and(|(newest, open_ms)| newest >= open_ms)
        {
            return PushOutcome::Withheld;
        }
        let item = QueuedItem::Status(Box::new(v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::OpenSpanCandle(candle)),
        }));
        if !self.fits(&item) {
            self.terminate(v1::FeedGap {
                namespace: Some(namespace),
                missing_feed_sequences: None,
                cause: v1::FeedGapCause::SubscriberOverflow as i32,
                recovery: v1::FeedGapRecovery::TerminateStream as i32,
                observed_at: Some(*observed_at),
                last_good_source_timestamp: None,
                first_recovered_source_timestamp: None,
                connection_epoch: None,
            });
            return PushOutcome::Terminated;
        }
        self.enqueue(None, item, false);
        PushOutcome::Queued
    }

    pub(crate) fn pop(&mut self) -> Option<MarketStreamDelivery> {
        if let Some(counters) = &self.counters {
            counters.queue_depth(self.items.len());
        }
        let queued = self.items.pop_front()?;
        self.queued_bytes -= queued.bytes;
        Some(queued.item.into_delivery())
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.terminated && self.items.is_empty()
    }

    fn fits(&self, item: &QueuedItem) -> bool {
        self.items.len() < self.record_limit
            && self.queued_bytes.saturating_add(item.encoded_len()) <= self.byte_limit
    }

    /// Queue one item. For a demanded feed, the newest queued value becomes
    /// the one a later value may replace, or none when it cannot be replaced.
    fn enqueue(&mut self, feed_key: Option<&v1::FeedKey>, item: QueuedItem, replaceable: bool) {
        let id = self.next_id;
        self.next_id += 1;
        if let Some(rule) = feed_key.and_then(|feed_key| self.feeds.get_mut(feed_key)) {
            rule.pending = replaceable.then_some(id);
            rule.statuses.clear();
        }
        let bytes = item.encoded_len();
        self.queued_bytes += bytes;
        self.items.push_back(Queued { id, item, bytes });
        if let Some(counters) = &self.counters {
            counters.queued(self.items.len());
        }
    }

    fn pending_position(&self, feed_key: &v1::FeedKey) -> Option<usize> {
        let id = self.feeds.get(feed_key)?.pending?;
        self.items
            .binary_search_by_key(&id, |queued| queued.id)
            .ok()
    }

    /// End this stream: the terminal gap follows what is queued, whatever the
    /// bound.
    fn terminate(&mut self, gap: v1::FeedGap) {
        self.terminated = true;
        let item = QueuedItem::Status(Box::new(v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Gap(gap)),
        }));
        self.enqueue(None, item, false);
    }
}

/// Families whose newer value replaces the older one: a current state, a
/// full book, or a candle's newer update.
fn superseding_family(feed_key: &v1::FeedKey) -> bool {
    matches!(
        v1::EventFamily::try_from(feed_key.family),
        Ok(v1::EventFamily::Bbo
            | v1::EventFamily::MarkPrice
            | v1::EventFamily::IndexPrice
            | v1::EventFamily::FundingRate
            | v1::EventFamily::OpenInterest
            | v1::EventFamily::TickerStats
            | v1::EventFamily::DepthSnapshot
            | v1::EventFamily::Kline)
    )
}

/// A Kline update supersedes only an unfinished update of the same candle.
/// Values in two producers' namespaces, a relayed one and a successor's own,
/// never replace each other.
fn value_supersedes(pending: &SequencedMarketEvent, newer: &SequencedMarketEvent) -> bool {
    if pending.producer() != newer.producer() {
        return false;
    }
    match (kline(pending), kline(newer)) {
        (Some(pending), Some(newer)) => {
            pending.is_final != Some(true) && pending.open_time == newer.open_time
        }
        (None, None) => true,
        _ => false,
    }
}

fn kline_open_ms(event: &SequencedMarketEvent) -> Option<i64> {
    kline(event)?
        .open_time
        .as_ref()
        .and_then(|open_time| contract_timestamp_ceil_ms(open_time).ok())
}

fn kline(event: &SequencedMarketEvent) -> Option<&v1::KlinePayload> {
    match event
        .message()
        .payload
        .as_ref()
        .and_then(|payload| payload.payload.as_ref())
    {
        Some(v1::normalized_event_payload::Payload::Kline(kline)) => Some(kline),
        _ => None,
    }
}

/// A newer connection status replaces an older one; a newer gap without a
/// sequence range replaces one with the same cause and recovery. A gap that
/// names missing sequences is never replaced.
fn status_replaces(older: &v1::MarketStreamItem, newer: &v1::MarketStreamItem) -> bool {
    use v1::market_stream_item::Item;
    match (older.item.as_ref(), newer.item.as_ref()) {
        (Some(Item::Connection(old)), Some(Item::Connection(new))) => {
            old.succession.is_none() && new.succession.is_none()
        }
        (Some(Item::Gap(older)), Some(Item::Gap(newer))) => {
            older.missing_feed_sequences.is_none()
                && newer.missing_feed_sequences.is_none()
                && older.cause == newer.cause
                && older.recovery == newer.recovery
        }
        _ => false,
    }
}

fn status_namespace(item: &v1::MarketStreamItem) -> Option<&v1::FeedSequenceNamespace> {
    match item.item.as_ref()? {
        v1::market_stream_item::Item::Gap(gap) => gap.namespace.as_ref(),
        v1::market_stream_item::Item::Reset(reset) => reset.namespace.as_ref(),
        v1::market_stream_item::Item::Connection(connection) => connection.namespace.as_ref(),
        v1::market_stream_item::Item::Event(_)
        | v1::market_stream_item::Item::Admission(_)
        | v1::market_stream_item::Item::OpenSpanCandle(_) => None,
    }
}
