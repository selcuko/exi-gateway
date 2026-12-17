//! Allocation measurement over retained captures.
//!
//! This is a measurement harness, not a behaviour test: it decodes retained
//! public captures through EXI's venue decoders and drives the decoded events
//! through the hub's publish and relay entry points. A test-only counting
//! allocator counts the allocations each measured region makes. Decoding,
//! capture reading, key discovery and the harness's own bookkeeping happen
//! with counting disabled.
//!
//! Measured regions:
//!
//! - `publish` is `MarketStreamHub::publish`: sequencing, the hub's maps and
//!   the subscriber queues.
//! - `delivery` is polling a subscriber until its queue is empty and encoding
//!   each item's wire bytes into a reused buffer.
//! - `relay` is `MarketStreamHub::relay_item`: one item of the predecessor's
//!   stream accepted into a relaying handover and delivered.
//! - `flush` is the handover release, `MarketStreamHub::end_relay`, and its
//!   delivery.
//! - `setup` is subscription and relay admission, measured once per capture.
//!
//! The event holds one validated feed key in an `Arc` and every map that
//! tracks the feed holds that same handle, so a publish call copies no feed
//! key: the sequencer interns one key per feed and a first event adds a
//! reference to it. Delivery is not a copy either: a queued event leaves as
//! the shared handle and the stream encoder writes the contract's
//! `MarketStreamItem` bytes with the feed key's field taken from the shared
//! key, so delivering and encoding an event allocates no key string and no
//! encoded key. The bytes are the generated encoder's (module test). A relayed
//! event's key is moved the same way.
//!
//! Three passes measure the three publish shapes a consumer can meet:
//!
//! - `hub` measures a hub with no subscriber and no handover.
//! - `subscriber` measures a hub with one subscriber for the capture's demand
//!   feeds, drained inside each measured delivery region.
//! - `handover` measures an own-event stream held in an admitted successor
//!   relay, its release, and a separate predecessor-relayed stream on its own
//!   admitted handover. The relay's first event per feed names that feed's key
//!   in the predecessor namespace, so the `relay` region reports one key copy
//!   per relayed feed and none per later event.
//!
//! A key copy is identified by content: the allocator keeps every allocation a
//! key copy could occupy and the harness compares its bytes with the measured
//! keys' instrument ids, venue symbols and protobuf encodings. The interval
//! string is left out because the candle and open-interest payloads state it
//! too; every key carries an instrument id and a venue symbol, so a clone is
//! still seen. Content, not size, identifies the copy, because event content
//! allocates at the same sizes as a key string.
//!
//! A decoder can emit an event for a feed the capture's consumer did not
//! demand, such as a venue-wide liquidation channel naming another instrument.
//! Every decoded event is published, but only the demanded feeds and the depth
//! snapshots paired to them reach the subscriber.
//!
//! Run with the same profile as the production service:
//!
//! ```text
//! EXI_CORPORA=/path/to/captures cargo test --release -p exi-gateway \
//!     --features corpora --test publish_allocations -- --nocapture
//! ```
//!
//! The capture list is the EMP's allocation set: one retained capture per
//! public venue with the highest decoded event count that includes the
//! venue's depth/book path. `EXI_CORPORA` names the corpora root;
//! `EXI_ALLOCATION_CAPTURES` may replace the list with whitespace-separated
//! names under that root for a diagnostic subset. The eight-capture decoded
//! total and release assertions apply only to the committed set.
#![cfg(feature = "corpora")]

use exi_capture::evidence;
use exi_contract::{v1, ValidateContract};
use exi_gateway::demand::{
    AdmittedFeed, DemandClass, DemandManager, StreamAdmission, StreamInterest,
};
use exi_gateway::market_hub::{
    HubSubscription, MarketStreamDelivery, MarketStreamHub, MarketStreamLimits,
};
use exi_gateway::market_stream::UnsequencedMarketEvent;
use exi_venues::venue::RawVenueFrame;
use exi_venues::venue_registry;
use futures_util::task::noop_waker;
use futures_util::Stream;
use prost::Message;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// The allocation set. One capture per public venue, each with the
/// venue's depth/book path and the highest decoded event count among that
/// venue's retained captures.
const CAPTURES: &[&str] = &[
    "binance/futures-20261008",
    "bybit/futures-20261008",
    "kraken/futures-20261008",
    "kucoin/futures-20261008",
    "okx/futures-20261008",
    "gateio/futures-20261012",
    "mexc/spot-20261008",
    "coinbase/spot-rollover-20261105",
];

/// The set's decoded event total. The test asserts the denominator
/// before it reports any allocation ratio, so a decoder that refuses frames
/// cannot lower the per-event figure.
const EXPECTED_DECODED_TOTAL: u64 = 186_212;

/// The number of feeds in the set, each publishing one first event.
const EXPECTED_FIRST_EVENTS: u64 = 70;

/// The events the handover release delivers: the subscriber's queue accepts
/// 256 records per capture, over eight captures, before its limit ends the
/// stream.
const EXPECTED_FLUSH_EVENTS: u64 = 2_048;

/// Feed-key strings one key copy makes that the detector tracks: the
/// instrument id and the venue symbol. The interval is not counted (two
/// payload families state it too).
const KEY_STRINGS_PER_COPY: u64 = 2;

/// Feed-key strings per feed that setup may copy. A subscription clones a
/// feed's key into its queue rules, its status lookup set, its reference count
/// and its paired snapshot key; a relay admission clones the handover and its
/// paired snapshot key. A per-event copy would exceed this bound by the
/// events of a capture.
const SETUP_KEY_STRINGS_PER_FEED: u64 = 20;

/// Feed-key strings a release may copy per feed: the status items' namespaces.
/// The release, like setup, materializes one key per feed, not per event; the
/// operator's exception covers these per-feed copies.
const RELEASE_KEY_STRINGS_PER_FEED: u64 = 20;

/// A producer instance id unlike any feed-key string, so the per-event
/// producer clone cannot be read as a key copy.
const PRODUCER_INSTANCE: &str =
    "exi-test-allocation-probe-producer-000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";

/// The predecessor's producer identity for the measured relayed stream.
const PREDECESSOR_INSTANCE: &str = "exi-test-allocation-probe-predecessor-exi";

/// Allocations above this bound cannot be a feed-key copy: a key string and an
/// encoded key are far smaller.
const TRACK_LIMIT: usize = 4096;

/// Live tracked allocations one measured call may keep. Only a size a key
/// copy could occupy is tracked, so a measured call keeps a handful.
const TRACKED_ALLOCATIONS: usize = 1024;

/// Written into fresh allocation memory so a later read of a surviving
/// allocation is not a read of uninitialized bytes.
const POISON: u8 = 0xa5;

/// Which publish shape a pass measures.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pass {
    Hub,
    Subscriber,
    Handover,
}

impl Pass {
    fn label(self) -> &'static str {
        match self {
            Self::Hub => "hub",
            Self::Subscriber => "subscriber",
            Self::Handover => "handover",
        }
    }

    fn has_subscriber(self) -> bool {
        self != Self::Hub
    }

    /// A handover holds own events instead of returning a sequenced event.
    fn publishes_through_handover(self) -> bool {
        self == Self::Handover
    }
}

thread_local! {
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
    static BYTES: Cell<u64> = const { Cell::new(0) };
    /// The measured call's key catalog, so an allocation freed inside the call
    /// is checked while its bytes still exist.
    static CANDIDATES: Cell<*const KeyCatalog> = const { Cell::new(std::ptr::null()) };
    static FREED_COPIES: RefCell<KeyCopies> = RefCell::new(KeyCopies::default());
    static TRACKED: RefCell<Tracker> = const {
        RefCell::new(Tracker {
            allocations: [Allocation { pointer: 0, size: 0 }; TRACKED_ALLOCATIONS],
            len: 0,
            overflow: false,
        })
    };
}

#[derive(Clone, Copy, Default)]
struct Allocation {
    pointer: usize,
    size: usize,
}

struct Tracker {
    allocations: [Allocation; TRACKED_ALLOCATIONS],
    len: usize,
    overflow: bool,
}

impl Tracker {
    fn clear(&mut self) {
        self.len = 0;
        self.overflow = false;
    }
}

/// Counts allocations made on the measuring thread while counting is enabled.
/// `alloc_zeroed` and `realloc` count as one allocation, as the EMP's budget
/// does; frees are not allocations. An allocation a key copy could occupy is
/// kept until the measurement ends, so the harness reads its bytes instead of
/// trusting its size.
struct CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = System.alloc(layout);
        if !pointer.is_null() && record(pointer, layout.size()) {
            std::ptr::write_bytes(pointer, POISON, layout.size());
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = System.alloc_zeroed(layout);
        if !pointer.is_null() {
            record(pointer, layout.size());
        }
        pointer
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = System.realloc(pointer, layout, new_size);
        if !moved.is_null() {
            if enabled() {
                take_tracked(pointer);
            }
            if record(moved, new_size) && new_size > layout.size() {
                // The growth is uninitialized; initialize it for the detector.
                std::ptr::write_bytes(moved.add(layout.size()), POISON, new_size - layout.size());
            }
        }
        moved
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        if enabled() && take_tracked(pointer) {
            check_freed(pointer, layout.size());
        }
        System.dealloc(pointer, layout);
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Count one allocation and keep it when a key copy could fit. Returns whether
/// the allocation was kept.
fn record(pointer: *mut u8, size: usize) -> bool {
    if !enabled() {
        return false;
    }
    let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
    let _ = BYTES.try_with(|bytes| bytes.set(bytes.get() + size as u64));
    let catalog = CANDIDATES.with(Cell::get);
    if catalog.is_null() || !unsafe { &*catalog }.tracks(size) {
        return false;
    }
    TRACKED.with(|tracked| {
        let mut tracked = tracked.borrow_mut();
        if tracked.len == TRACKED_ALLOCATIONS {
            tracked.overflow = true;
            return false;
        }
        let index = tracked.len;
        tracked.allocations[index] = Allocation {
            pointer: pointer as usize,
            size,
        };
        tracked.len = index + 1;
        true
    })
}

fn enabled() -> bool {
    ENABLED.try_with(Cell::get).unwrap_or(false)
}

/// Forget an allocation the measured call freed, reporting whether it was
/// tracked.
fn take_tracked(pointer: *mut u8) -> bool {
    TRACKED.with(|tracked| {
        let mut tracked = tracked.borrow_mut();
        let found = tracked.allocations[..tracked.len]
            .iter()
            .position(|allocation| allocation.pointer == pointer as usize);
        match found {
            Some(index) => {
                tracked.len -= 1;
                tracked.allocations[index] = tracked.allocations[tracked.len];
                true
            }
            None => false,
        }
    })
}

/// Count a tracked allocation's content before the call frees it. The
/// allocator initialized every tracked allocation, so its bytes are readable
/// here and still belong to the call.
fn check_freed(pointer: *mut u8, size: usize) {
    let catalog = CANDIDATES.with(Cell::get);
    if catalog.is_null() {
        return;
    }
    let bytes = unsafe { std::slice::from_raw_parts(pointer, size) };
    let catalog = unsafe { &*catalog };
    let Some(kind) = catalog.kind(bytes) else {
        return;
    };
    let _ = FREED_COPIES.try_with(|copies| copies.borrow_mut().add_kind(kind));
}

#[derive(Clone, Default)]
struct Snapshot {
    allocations: u64,
    bytes: u64,
    /// Feed-key copies the call made, whether it still held or freed them.
    copies: KeyCopies,
}

/// Reset the counters and count one measured operation.
fn measure<T>(catalog: &KeyCatalog, operation: impl FnOnce() -> T) -> (T, Snapshot) {
    ALLOCATIONS.with(|count| count.set(0));
    BYTES.with(|bytes| bytes.set(0));
    FREED_COPIES.with(|copies| *copies.borrow_mut() = KeyCopies::default());
    CANDIDATES.with(|candidates| candidates.set(catalog as *const KeyCatalog));
    ENABLED.with(|enabled| enabled.set(true));
    let value = operation();
    ENABLED.with(|enabled| enabled.set(false));
    CANDIDATES.with(|candidates| candidates.set(std::ptr::null()));
    let mut copies = FREED_COPIES.with(|counted| *counted.borrow());
    let overflow = TRACKED.with(|tracked| {
        let mut tracked = tracked.borrow_mut();
        for allocation in &tracked.allocations[..tracked.len] {
            // Each tracked allocation is initialized: the allocator poisons
            // fresh memory and a reallocation's growth, and a freed allocation
            // leaves the table. `size` is the requested size.
            let bytes = unsafe {
                std::slice::from_raw_parts(allocation.pointer as *const u8, allocation.size)
            };
            if let Some(kind) = catalog.kind(bytes) {
                copies.add_kind(kind);
            }
        }
        let overflow = tracked.overflow;
        tracked.clear();
        overflow
    });
    assert!(
        !overflow,
        "a measured call kept more allocations than the detector tracks"
    );
    let snapshot = Snapshot {
        allocations: ALLOCATIONS.with(Cell::get),
        bytes: BYTES.with(Cell::get),
        copies,
    };
    (value, snapshot)
}

fn capture_names() -> Vec<String> {
    std::env::var("EXI_ALLOCATION_CAPTURES").map_or_else(
        |_| CAPTURES.iter().map(ToString::to_string).collect(),
        |value| value.split_whitespace().map(ToString::to_string).collect(),
    )
}

/// The byte forms a feed-key copy would allocate, keyed by length.
///
/// A key clone allocates its instrument id and venue symbol. The two payloads
/// that state an interval, a candle and an open-interest history, carry the
/// key's interval too, so an interval-sized copy is not evidence of a key
/// copy; every feed key carries an instrument id and a venue symbol, so a
/// clone is still seen. An encoded key allocates its protobuf form.
struct KeyCatalog {
    strings: HashMap<usize, Vec<Vec<u8>>>,
    encodings: HashMap<usize, Vec<Vec<u8>>>,
    seen_strings: HashSet<Vec<u8>>,
    seen_encodings: HashSet<Vec<u8>>,
    /// Sizes a key copy could occupy, so the allocator tracks only those.
    sizes: [bool; TRACK_LIMIT + 1],
}

impl Default for KeyCatalog {
    fn default() -> Self {
        Self {
            strings: HashMap::new(),
            encodings: HashMap::new(),
            seen_strings: HashSet::new(),
            seen_encodings: HashSet::new(),
            sizes: [false; TRACK_LIMIT + 1],
        }
    }
}

impl KeyCatalog {
    fn insert(&mut self, key: &v1::FeedKey) {
        if let Some(instrument) = key.instrument.as_ref() {
            for string in [&instrument.instrument_id, &instrument.venue_symbol] {
                if string.is_empty() {
                    continue;
                }
                let bytes = string.as_bytes().to_vec();
                self.sizes[bytes.len()] = true;
                if self.seen_strings.insert(bytes.clone()) {
                    self.strings.entry(bytes.len()).or_default().push(bytes);
                }
            }
        }
        let encoded = key.encode_to_vec();
        self.sizes[encoded.len()] = true;
        if self.seen_encodings.insert(encoded.clone()) {
            self.encodings
                .entry(encoded.len())
                .or_default()
                .push(encoded);
        }
    }

    /// Whether an allocation of `size` could be a feed-key copy.
    fn tracks(&self, size: usize) -> bool {
        size <= TRACK_LIMIT && self.sizes[size]
    }

    /// Which feed-key copy, if either, `bytes` is.
    fn kind(&self, bytes: &[u8]) -> Option<KeyCopyKind> {
        let string = self.strings.get(&bytes.len()).is_some_and(|candidates| {
            candidates
                .iter()
                .any(|candidate| candidate.as_slice() == bytes)
        });
        let encoded = self.encodings.get(&bytes.len()).is_some_and(|candidates| {
            candidates
                .iter()
                .any(|candidate| candidate.as_slice() == bytes)
        });
        match (string, encoded) {
            (true, _) => Some(KeyCopyKind::KeyString),
            (false, true) => Some(KeyCopyKind::KeyEncoding),
            (false, false) => None,
        }
    }
}

/// The two kinds of feed-key copy.
#[derive(Clone, Copy)]
enum KeyCopyKind {
    /// A copy of one of the key's strings.
    KeyString,
    /// A copy of the key's protobuf encoding.
    KeyEncoding,
}

/// Feed-key copies one measurement found, by kind.
#[derive(Clone, Copy, Default)]
struct KeyCopies {
    strings: u64,
    encoded: u64,
}

impl KeyCopies {
    fn add(&mut self, other: Self) {
        self.strings += other.strings;
        self.encoded += other.encoded;
    }

    fn add_kind(&mut self, kind: KeyCopyKind) {
        match kind {
            KeyCopyKind::KeyString => self.strings += 1,
            KeyCopyKind::KeyEncoding => self.encoded += 1,
        }
    }
}

/// The snapshot feed that a demanded depth delta anchors, if this is one.
fn paired_snapshot_key(feed_key: &v1::FeedKey) -> Option<v1::FeedKey> {
    (v1::EventFamily::try_from(feed_key.family) == Ok(v1::EventFamily::DepthDelta)).then(|| {
        let mut key = feed_key.clone();
        key.family = v1::EventFamily::DepthSnapshot as i32;
        key
    })
}

/// The handovers an admitted relay holds: each demand feed, and the depth
/// snapshot that anchors a demanded delta. A release emits one handover status
/// per handover.
fn handover_feeds(demand: &[v1::FeedKey]) -> u64 {
    let mut keys = HashSet::new();
    for feed in demand {
        keys.insert(feed.encode_to_vec());
        if let Some(paired) = paired_snapshot_key(feed) {
            keys.insert(paired.encode_to_vec());
        }
    }
    keys.len() as u64
}

/// The feed keys a consumer of this capture's demand receives: the demanded
/// feeds and the snapshot paired to each demanded depth delta. Decoded events
/// outside this set (a venue-wide channel's other instruments, for example)
/// are published but reach no consumer of this demand.
fn consumer_scope(demand: &[v1::FeedKey]) -> HashSet<Vec<u8>> {
    let mut scope = HashSet::new();
    for feed in demand {
        scope.insert(feed.encode_to_vec());
        if let Some(paired) = paired_snapshot_key(feed) {
            scope.insert(paired.encode_to_vec());
        }
    }
    scope
}

/// The admission and interest a consumer of this demand opens. Built outside
/// the measured setup region so only the hub's registration is counted.
fn consumer_admission(
    venue: v1::ExiVenue,
    demand: &[v1::FeedKey],
) -> Result<(StreamAdmission, StreamInterest), String> {
    let feeds = demand
        .iter()
        .cloned()
        .map(|feed_key| AdmittedFeed {
            feed_key,
            conflatable: false,
            refresh_interval: None,
            open_span_candle: false,
        })
        .collect::<Vec<_>>();
    let demand_manager = Arc::new(DemandManager::new([venue]));
    let interest = demand_manager
        .open_stream(DemandClass::Ordinary, &feeds)
        .map_err(|error| error.to_string())?;
    Ok((
        StreamAdmission {
            results: Vec::new(),
            feeds,
        },
        interest,
    ))
}

fn subscribe_probe(
    hub: &MarketStreamHub,
    admission: StreamAdmission,
    interest: StreamInterest,
) -> Result<HubSubscription, String> {
    hub.subscribe("exi-test-allocation-probe".to_owned(), admission, interest)
        .map_err(|error| error.to_string())
}

/// Drain what the subscription holds now without waiting, inside the measured
/// region, and encode each delivery into the reused wire buffer. The delivery
/// is the shared event handle and the encoder writes its feed key from the
/// shared key, so this region copies no key.
fn drain_events(subscription: &mut HubSubscription, wire: &mut Vec<u8>) -> u64 {
    let waker = noop_waker();
    let mut context = Context::from_waker(&waker);
    let mut events = 0;
    loop {
        match Stream::poll_next(Pin::new(&mut *subscription), &mut context) {
            Poll::Ready(Some(Ok(delivery))) => {
                if matches!(delivery, MarketStreamDelivery::Event(_)) {
                    events += 1;
                }
                wire.clear();
                delivery.encode_to(wire);
            }
            Poll::Ready(Some(Err(status))) => panic!("subscriber stream failed: {status}"),
            Poll::Ready(None) | Poll::Pending => break,
        }
    }
    events
}

/// The predecessor's copy of one decoded event: the same venue content under
/// the predecessor's producer and a per-feed sequence. Built outside the
/// measured regions.
fn predecessor_item(
    contract: &v1::NormalizedMarketEvent,
    producer: &v1::ProducerIdentity,
    sequences: &mut HashMap<Vec<u8>, u64>,
) -> Result<v1::MarketStreamItem, String> {
    let mut event = contract.clone();
    let feed = event
        .feed_key
        .as_ref()
        .expect("decoded event has a validated feed key")
        .encode_to_vec();
    let sequence = sequences.entry(feed).or_insert(0);
    *sequence += 1;
    event.identity = Some(v1::EventIdentity {
        producer: Some(producer.clone()),
        feed_sequence: *sequence,
    });
    event.conflation = None;
    event
        .validate_contract()
        .map_err(|error| format!("the predecessor's copy is invalid: {error}"))?;
    Ok(v1::MarketStreamItem {
        item: Some(v1::market_stream_item::Item::Event(Box::new(event))),
    })
}

/// A valid BBO draft for the conflation probe.
fn conflatable_draft(
    feed_key: &v1::FeedKey,
    source_sequence: u64,
    received: &v1::Timestamp,
) -> UnsequencedMarketEvent {
    let decimal = |value: u8| v1::ExactDecimal {
        unscaled: vec![value],
        scale: 0,
    };
    let contract = v1::NormalizedMarketEvent {
        identity: None,
        feed_key: Some(feed_key.clone()),
        conflation: None,
        source_kind: v1::SourceKind::Websocket as i32,
        source_channel: Some(v1::SourceChannel::BookTicker as i32),
        connection_epoch: 1,
        source_sequence_first: Some(source_sequence),
        source_sequence_last: Some(source_sequence),
        source_sequence_previous: None,
        source_timestamps: Vec::new(),
        receive_timestamp: Some(*received),
        payload: Some(v1::NormalizedEventPayload {
            payload: Some(v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
                bid_price: Some(decimal(1)),
                bid_quantity: Some(decimal(2)),
                ask_price: Some(decimal(3)),
                ask_quantity: Some(decimal(4)),
            })),
        }),
    };
    UnsequencedMarketEvent::new(contract).expect("the probe event validates")
}

/// Publish a conflatable pair into a subscriber that has not read the first
/// value, so the queue's rare replacement runs; the replacement's publish is
/// measured and the delivered value must carry the covered range.
fn measure_conflation() -> Result<Snapshot, String> {
    let feed_key = v1::FeedKey {
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: "instrument://binance/spot/BTCUSDT".to_owned(),
            venue_symbol: "BTCUSDT".to_owned(),
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Spot as i32,
        }),
        family: v1::EventFamily::Bbo as i32,
        parameters: Some(v1::FeedParameters::default()),
    };
    let mut catalog = KeyCatalog::default();
    catalog.insert(&feed_key);
    let hub = MarketStreamHub::new(
        v1::ProducerIdentity {
            instance_id: PRODUCER_INSTANCE.to_owned(),
        },
        MarketStreamLimits::new(256, 8 * 1024 * 1024),
    )
    .map_err(|error| error.to_string())?;
    let admission = StreamAdmission {
        results: Vec::new(),
        feeds: vec![AdmittedFeed {
            feed_key: feed_key.clone(),
            conflatable: true,
            refresh_interval: None,
            open_span_candle: false,
        }],
    };
    let demand_manager = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
    let interest = demand_manager
        .open_stream(DemandClass::Ordinary, &admission.feeds)
        .map_err(|error| error.to_string())?;
    let mut subscription = hub
        .subscribe("exi-test-conflation-probe".to_owned(), admission, interest)
        .map_err(|error| error.to_string())?;
    let received = v1::Timestamp {
        epoch_value: 1,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    };
    // Drop the admission item and hold the first value unread.
    let mut wire = Vec::new();
    drain_events(&mut subscription, &mut wire);
    hub.publish(conflatable_draft(&feed_key, 1, &received))
        .map_err(|error| error.to_string())?;
    // The draft is built outside the measured region, as a decoder hands one
    // to the publisher.
    let draft = conflatable_draft(&feed_key, 2, &received);
    let (replaced, snapshot) = measure(&catalog, || hub.publish(draft));
    replaced.map_err(|error| error.to_string())?;
    // The queued value is replaced: one event arrives, carrying the range it
    // covers, and no key copy was made to build it.
    let waker = noop_waker();
    let mut context = Context::from_waker(&waker);
    let mut events = 0;
    loop {
        match Stream::poll_next(Pin::new(&mut subscription), &mut context) {
            Poll::Ready(Some(Ok(MarketStreamDelivery::Event(event)))) => {
                events += 1;
                // This check runs outside the measured region, so
                // materializing the owned item here is free of the accounting.
                let item = MarketStreamDelivery::Event(event).into_owned_item();
                let Some(v1::market_stream_item::Item::Event(event)) = item.item else {
                    panic!("the replacement is an event")
                };
                let identity = event.identity.expect("the replacement has an identity");
                assert_eq!(identity.feed_sequence, 2, "the replacement's sequence");
                let conflation = event
                    .conflation
                    .expect("the delivered value carries its conflation");
                assert_eq!(
                    conflation.superseded_feed_sequences,
                    Some(v1::FeedSequenceRange { first: 1, last: 1 }),
                    "the replacement covers the queued value"
                );
            }
            Poll::Ready(Some(Ok(MarketStreamDelivery::Status(item)))) => {
                assert!(
                    matches!(item.item, Some(v1::market_stream_item::Item::Admission(_))),
                    "only the admission item precedes the value"
                );
            }
            Poll::Ready(Some(Err(status))) => panic!("conflation probe stream failed: {status}"),
            Poll::Ready(None) | Poll::Pending => break,
        }
    }
    assert_eq!(events, 1, "the replacement is the one delivered value");
    Ok(snapshot)
}

/// One measured region's aggregate: allocations, bytes, key copies and the
/// units it is attributed to.
#[derive(Clone, Copy, Default)]
struct Measured {
    allocations: u64,
    bytes: u64,
    copies: KeyCopies,
    units: u64,
}

impl Measured {
    fn add(&mut self, snapshot: &Snapshot, units: u64) {
        self.allocations += snapshot.allocations;
        self.bytes += snapshot.bytes;
        self.copies.add(snapshot.copies);
        self.units += units;
    }

    fn allocations_per_unit(&self) -> f64 {
        self.allocations as f64 / self.units.max(1) as f64
    }

    fn bytes_per_unit(&self) -> f64 {
        self.bytes as f64 / self.units.max(1) as f64
    }
}

#[derive(Default)]
struct CaptureResult {
    frames: usize,
    decoded_events: u64,
    published_events: u64,
    delivered_events: u64,
    expected_delivered_events: u64,
    relay_delivered_events: u64,
    relay_calls: u64,
    relay_feeds: u64,
    flush_events: u64,
    flush_feeds: u64,
    decode_errors: u64,
    first_events: u64,
    publish_all: Measured,
    publish_first: Measured,
    publish_steady: Measured,
    delivery: Measured,
    relay_all: Measured,
    relay_first: Measured,
    relay_steady: Measured,
    relay_delivery: Measured,
    relay_flush: Measured,
    relay_flush_delivery: Measured,
    flush_publish: Measured,
    flush_delivery: Measured,
    setup_consumer: Measured,
    setup_handover: Measured,
    catalog: KeyCatalog,
    per_event: Vec<u64>,
}

impl CaptureResult {
    fn add(&mut self, other: &Self) {
        self.frames += other.frames;
        self.decoded_events += other.decoded_events;
        self.published_events += other.published_events;
        self.delivered_events += other.delivered_events;
        self.expected_delivered_events += other.expected_delivered_events;
        self.relay_delivered_events += other.relay_delivered_events;
        self.relay_calls += other.relay_calls;
        self.relay_feeds += other.relay_feeds;
        self.flush_events += other.flush_events;
        self.flush_feeds += other.flush_feeds;
        self.decode_errors += other.decode_errors;
        self.first_events += other.first_events;
        self.publish_all.add_measured(other.publish_all);
        self.publish_first.add_measured(other.publish_first);
        self.publish_steady.add_measured(other.publish_steady);
        self.delivery.add_measured(other.delivery);
        self.relay_all.add_measured(other.relay_all);
        self.relay_first.add_measured(other.relay_first);
        self.relay_steady.add_measured(other.relay_steady);
        self.relay_delivery.add_measured(other.relay_delivery);
        self.relay_flush.add_measured(other.relay_flush);
        self.relay_flush_delivery
            .add_measured(other.relay_flush_delivery);
        self.flush_publish.add_measured(other.flush_publish);
        self.flush_delivery.add_measured(other.flush_delivery);
        self.setup_consumer.add_measured(other.setup_consumer);
        self.setup_handover.add_measured(other.setup_handover);
        self.per_event.extend_from_slice(&other.per_event);
    }
}

impl Measured {
    fn add_measured(&mut self, other: Self) {
        self.allocations += other.allocations;
        self.bytes += other.bytes;
        self.copies.add(other.copies);
        self.units += other.units;
    }
}

fn run_capture(root: &Path, name: &str, pass: Pass) -> Result<CaptureResult, String> {
    let directory = root.join(name);
    let corpus = evidence::read(&directory).map_err(|error| error.to_string())?;
    let mut demand = corpus
        .recorded_demand
        .clone()
        .filter(|feeds| !feeds.is_empty())
        .ok_or_else(|| format!("{name} records no demand"))?;
    let venue = venue_registry::venue(corpus.venue)
        .ok_or_else(|| format!("{name} has no venue adapter"))?;
    // The venue decoders read their catalog from a process-wide snapshot; the
    // decode tier loads it before the frames, and so must this harness.
    let bodies: Vec<&[u8]> = corpus.catalogs.iter().map(Vec::as_slice).collect();
    if let (Some(observed_at), false) = (&corpus.catalog_time, bodies.is_empty()) {
        venue
            .decode_catalog(corpus.market, &bodies, *observed_at)
            .map_err(|error| format!("{name} catalog: {error}"))?;
    }
    // Older Kraken futures captures hold a native full book while the
    // manifest records the former finite demand; the decode tier replays the
    // raw bytes as the native-full product.
    if corpus.venue == v1::ExiVenue::Kraken && corpus.market == v1::MarketType::Futures {
        for feed in &mut demand {
            if matches!(
                v1::EventFamily::try_from(feed.family),
                Ok(v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot)
            ) {
                feed.parameters = Some(v1::FeedParameters {
                    depth_extent: Some(v1::DepthExtent::NativeFull as i32),
                    ..v1::FeedParameters::default()
                });
            }
        }
    }
    let mut decoder = venue.decoder(corpus.market);
    decoder.retain_feeds(&demand);
    // Decoded events can name feeds outside the recorded demand: a venue-wide
    // channel carries other instruments. The capture's consumer receives only
    // the demanded feeds and the snapshots paired to them.
    let scope = consumer_scope(&demand);

    let limits = MarketStreamLimits::new(256, 8 * 1024 * 1024);
    let producer = v1::ProducerIdentity {
        instance_id: PRODUCER_INSTANCE.to_owned(),
    };
    let hub = MarketStreamHub::new(producer.clone(), limits).map_err(|error| error.to_string())?;
    let relay_hub = if pass.publishes_through_handover() {
        Some(MarketStreamHub::new(producer, limits).map_err(|error| error.to_string())?)
    } else {
        None
    };
    let predecessor = v1::ProducerIdentity {
        instance_id: PREDECESSOR_INSTANCE.to_owned(),
    };

    let mut result = CaptureResult {
        frames: corpus.frames.len(),
        flush_feeds: handover_feeds(&demand),
        ..CaptureResult::default()
    };
    for key in &demand {
        result.catalog.insert(key);
    }

    // Setup, measured once per capture: the subscriptions consumers open and,
    // for the handover pass, the relay admission of the own and the
    // predecessor's stream.
    let mut subscription = None;
    if pass.has_subscriber() {
        let (admission, interest) = consumer_admission(corpus.venue, &demand)?;
        let (probe, snapshot) = measure(&result.catalog, || {
            subscribe_probe(&hub, admission, interest)
        });
        result.setup_consumer.add(&snapshot, demand.len() as u64);
        subscription = Some(probe?);
    }
    let mut relay_subscription = None;
    if pass.publishes_through_handover() {
        let relay = relay_hub.as_ref().expect("the relay hub exists");
        let (admission, interest) = consumer_admission(corpus.venue, &demand)?;
        let (probe, snapshot) = measure(&result.catalog, || {
            subscribe_probe(relay, admission, interest)
        });
        result.setup_consumer.add(&snapshot, demand.len() as u64);
        relay_subscription = Some(probe?);
        let (outcome, snapshot) = measure(&result.catalog, || {
            hub.begin_relay(&demand)
                .and_then(|_| hub.relay_admitted(&demand))
        });
        outcome.map_err(|error| format!("{name}: handover setup: {error}"))?;
        result.setup_handover.add(&snapshot, result.flush_feeds);
        let (outcome, snapshot) = measure(&result.catalog, || {
            relay
                .begin_relay(&demand)
                .and_then(|_| relay.relay_admitted(&demand))
        });
        outcome.map_err(|error| format!("{name}: relay setup: {error}"))?;
        result.setup_handover.add(&snapshot, result.flush_feeds);
    }

    let mut wire: Vec<u8> = Vec::new();
    let mut relay_sequences: HashMap<Vec<u8>, u64> = HashMap::new();
    let mut relay_seen: HashSet<Vec<u8>> = HashSet::new();
    let mut seen = HashSet::new();
    let mut errors = 0_u64;
    let mut first_error: Option<String> = None;
    for frame in &corpus.frames {
        let raw = match RawVenueFrame::new(
            corpus.venue,
            corpus.market,
            frame.connection.1,
            &frame.receive,
            &frame.payload,
        ) {
            Ok(raw) => raw,
            Err(_) => continue,
        };
        let drafts = match decoder.decode(raw) {
            Ok(drafts) => drafts,
            Err(error) => {
                errors += 1;
                if first_error.is_none() {
                    first_error = Some(format!(
                        "frame {} epoch {}: {error}",
                        frame.connection.0, frame.connection.1
                    ));
                }
                continue;
            }
        };
        for draft in drafts {
            result.decoded_events += 1;
            let feed_key = draft
                .contract()
                .feed_key
                .as_ref()
                .expect("decoded event has a validated feed key");
            let key_bytes = feed_key.encode_to_vec();
            let in_scope = scope.contains(&key_bytes);
            let debug_key = feed_key.clone();
            let first = seen.insert(key_bytes.clone());
            result.catalog.insert(feed_key);
            // The predecessor's copy is built outside the measured regions.
            let predecessor_item = relay_hub
                .as_ref()
                .map(|_| predecessor_item(draft.contract(), &predecessor, &mut relay_sequences))
                .transpose()?;

            // The own stream: the relay holds this event for the release, or
            // the hub publishes and delivers it.
            let (published, snapshot) = measure(&result.catalog, || hub.publish(draft));
            let published = published.map_err(|error| format!("{name}: publish: {error}"))?;
            assert_eq!(
                published.is_some(),
                !pass.publishes_through_handover() || !in_scope,
                "{name}: {} publish returned the wrong shape for {debug_key:?}",
                pass.label()
            );
            result.published_events += 1;
            result.per_event.push(snapshot.allocations);
            result.publish_all.add(&snapshot, 1);
            if first {
                result.first_events += 1;
                result.publish_first.add(&snapshot, 1);
            } else {
                result.publish_steady.add(&snapshot, 1);
            }
            // The pipeline drops its event at the end of the publish
            // iteration; a consumer's pop after that holds the only body.
            drop(published);
            if !pass.publishes_through_handover() {
                if let Some(subscription) = subscription.as_mut() {
                    if in_scope {
                        result.expected_delivered_events += 1;
                    }
                    let (delivered, snapshot) =
                        measure(&result.catalog, || drain_events(subscription, &mut wire));
                    result.delivered_events += delivered;
                    result.delivery.add(&snapshot, delivered);
                }
            }

            // The predecessor's stream, relayed and delivered.
            if let Some(item) = predecessor_item {
                let relay = relay_hub.as_ref().expect("the relay hub exists");
                let (outcome, snapshot) = measure(&result.catalog, || relay.relay_item(item));
                outcome.map_err(|error| format!("{name}: relay item: {error}"))?;
                result.relay_calls += 1;
                result.relay_all.add(&snapshot, 1);
                if in_scope && relay_seen.insert(key_bytes) {
                    result.relay_feeds += 1;
                    result.relay_first.add(&snapshot, 1);
                } else {
                    result.relay_steady.add(&snapshot, 1);
                }
                if let Some(relay_subscription) = relay_subscription.as_mut() {
                    let (delivered, snapshot) = measure(&result.catalog, || {
                        drain_events(relay_subscription, &mut wire)
                    });
                    result.relay_delivered_events += delivered;
                    result.relay_delivery.add(&snapshot, delivered);
                }
            }
        }
    }
    // The relayed stream's own release emits one status per relayed feed.
    if pass.publishes_through_handover() {
        let relay = relay_hub.as_ref().expect("the relay hub exists");
        let (outcome, snapshot) = measure(&result.catalog, || relay.end_relay(&demand));
        outcome.map_err(|error| format!("{name}: relay release: {error}"))?;
        result.relay_flush.add(&snapshot, result.flush_feeds);
        if let Some(relay_subscription) = relay_subscription.as_mut() {
            let (delivered, snapshot) = measure(&result.catalog, || {
                drain_events(relay_subscription, &mut wire)
            });
            result.relay_flush_delivery.add(&snapshot, delivered);
        }
    }
    // The own stream's release.
    if let Some(subscription) = subscription.as_mut() {
        if pass.publishes_through_handover() {
            let (outcome, snapshot) = measure(&result.catalog, || hub.end_relay(&demand));
            outcome.map_err(|error| format!("{name}: end relay: {error}"))?;
            result.flush_publish.add(&snapshot, result.flush_feeds);
            let (delivered, snapshot) =
                measure(&result.catalog, || drain_events(subscription, &mut wire));
            result.flush_events = delivered;
            result.flush_delivery.add(&snapshot, delivered);
        }
    }
    result.decode_errors = errors;
    if let Some(error) = first_error {
        eprintln!("{name}: {errors} decode errors; first {error}");
    }
    Ok(result)
}

fn percentile(values: &mut [u64], percent: usize) -> u64 {
    if values.is_empty() {
        return 0;
    }
    values.sort_unstable();
    let index = (values.len() - 1) * percent / 100;
    values[index]
}

#[test]
fn publish_path_allocations_on_retained_captures() {
    let root = exi_test::corpora::root();
    let names = capture_names();
    let full_set = names.len() == CAPTURES.len()
        && names
            .iter()
            .zip(CAPTURES)
            .all(|(measured, committed)| measured == committed);
    let mut measured = Vec::new();
    for pass in [Pass::Hub, Pass::Subscriber, Pass::Handover] {
        let mut totals = CaptureResult::default();
        println!("pass {}", pass.label());
        for name in &names {
            let result = run_capture(&root, name, pass)
                .unwrap_or_else(|error| panic!("{name} ({}): {error}", pass.label()));
            assert_eq!(
                result.decode_errors,
                0,
                "{name} ({}): the decode tier must not report errors here",
                pass.label()
            );
            println!(
                "capture {} frames={} decoded={} published={} first={} delivered={} relay_calls={} relay_delivered={} flush_delivered={} flush_feeds={}",
                name,
                result.frames,
                result.decoded_events,
                result.published_events,
                result.first_events,
                result.delivered_events,
                result.relay_calls,
                result.relay_delivered_events,
                result.flush_events,
                result.flush_feeds,
            );
            println!(
                "  publish allocations={} per_event={:.4} bytes_per_event={:.2} first_copies={}/{} steady_copies={}/{} delivery allocations={} per_delivered={:.4} bytes_per_delivered={:.2} copies={}/{}",
                result.publish_all.allocations,
                result.publish_all.allocations_per_unit(),
                result.publish_all.bytes_per_unit(),
                result.publish_first.copies.strings,
                result.publish_first.copies.encoded,
                result.publish_steady.copies.strings,
                result.publish_steady.copies.encoded,
                result.delivery.allocations,
                result.delivery.allocations_per_unit(),
                result.delivery.bytes_per_unit(),
                result.delivery.copies.strings,
                result.delivery.copies.encoded,
            );
            if pass.publishes_through_handover() {
                println!(
                    "  relay calls={} feeds={} allocations={} per_call={:.4} bytes_per_call={:.2} first_copies={}/{} steady_copies={}/{} delivery_allocations={} delivery_copies={}/{} relay_flush_allocations={} relay_flush_copies={}/{} relay_flush_delivered={}",
                    result.relay_calls,
                    result.relay_feeds,
                    result.relay_all.allocations,
                    result.relay_all.allocations_per_unit(),
                    result.relay_all.bytes_per_unit(),
                    result.relay_first.copies.strings,
                    result.relay_first.copies.encoded,
                    result.relay_steady.copies.strings,
                    result.relay_steady.copies.encoded,
                    result.relay_delivery.allocations,
                    result.relay_delivery.copies.strings,
                    result.relay_delivery.copies.encoded,
                    result.relay_flush.allocations,
                    result.relay_flush.copies.strings,
                    result.relay_flush.copies.encoded,
                    result.relay_flush_delivery.units,
                );
                println!(
                    "  flush publish_allocations={} publish_bytes={} delivery_allocations={} delivery_bytes={} copies={}/{} delivered={} feeds={}",
                    result.flush_publish.allocations,
                    result.flush_publish.bytes,
                    result.flush_delivery.allocations,
                    result.flush_delivery.bytes,
                    result.flush_delivery.copies.strings,
                    result.flush_delivery.copies.encoded,
                    result.flush_events,
                    result.flush_feeds,
                );
            }
            totals.add(&result);
        }
        // The denominator is asserted before any ratio is computed or printed.
        assert_eq!(
            totals.published_events,
            totals.decoded_events,
            "{}: every decoded event must be published",
            pass.label()
        );
        assert_eq!(
            totals.decode_errors,
            0,
            "{}: decode errors lower the per-event denominator",
            pass.label()
        );
        if full_set {
            assert_eq!(
                totals.decoded_events,
                EXPECTED_DECODED_TOTAL,
                "{}: the eight-capture allocation set must decode {EXPECTED_DECODED_TOTAL} events",
                pass.label()
            );
        }
        let mut all_per_event = totals.per_event.clone();
        let median = percentile(&mut all_per_event, 50);
        let p95 = percentile(&mut all_per_event, 95);
        println!(
            "total pass={} decoded={} published={} first={} publish_allocations={} publish_per_event={:.4} publish_bytes_per_event={:.2} median={} p95={} first_copies={}/{} steady_copies={}/{} delivery_allocations={} delivered={} delivery_per_delivered={:.4} delivery_bytes_per_delivered={:.2} delivery_copies={}/{} setup_strings={} setup_consumer_copies_per_feed={:.2} setup_handover_copies_per_feed={:.2}",
            pass.label(),
            totals.decoded_events,
            totals.published_events,
            totals.first_events,
            totals.publish_all.allocations,
            totals.publish_all.allocations_per_unit(),
            totals.publish_all.bytes_per_unit(),
            median,
            p95,
            totals.publish_first.copies.strings,
            totals.publish_first.copies.encoded,
            totals.publish_steady.copies.strings,
            totals.publish_steady.copies.encoded,
            totals.delivery.allocations,
            totals.delivered_events,
            totals.delivery.allocations_per_unit(),
            totals.delivery.bytes_per_unit(),
            totals.delivery.copies.strings,
            totals.delivery.copies.encoded,
            totals.setup_consumer.copies.strings + totals.setup_handover.copies.strings,
            totals.setup_consumer.copies.strings as f64
                / totals.setup_consumer.units.max(1) as f64,
            totals.setup_handover.copies.strings as f64
                / totals.setup_handover.units.max(1) as f64,
        );
        println!(
            "total setup pass={} consumer_allocations={} consumer_strings={} consumer_encoded={} consumer_feeds={} handover_allocations={} handover_strings={} handover_encoded={} handover_feeds={}",
            pass.label(),
            totals.setup_consumer.allocations,
            totals.setup_consumer.copies.strings,
            totals.setup_consumer.copies.encoded,
            totals.setup_consumer.units,
            totals.setup_handover.allocations,
            totals.setup_handover.copies.strings,
            totals.setup_handover.copies.encoded,
            totals.setup_handover.units,
        );
        if pass.publishes_through_handover() {
            println!(
                "total pass=handover relay calls={} feeds={} allocations={} per_call={:.4} bytes_per_call={:.2} first_copies={}/{} steady_copies={}/{} delivery_allocations={} delivery_copies={}/{} relay_flush_allocations={} relay_flush_copies={}/{}",
                totals.relay_calls,
                totals.relay_feeds,
                totals.relay_all.allocations,
                totals.relay_all.allocations_per_unit(),
                totals.relay_all.bytes_per_unit(),
                totals.relay_first.copies.strings,
                totals.relay_first.copies.encoded,
                totals.relay_steady.copies.strings,
                totals.relay_steady.copies.encoded,
                totals.relay_delivery.allocations,
                totals.relay_delivery.copies.strings,
                totals.relay_delivery.copies.encoded,
                totals.relay_flush.allocations,
                totals.relay_flush.copies.strings,
                totals.relay_flush.copies.encoded,
            );
            println!(
                "total pass=handover flush publish_allocations={} publish_bytes={} publish_copies={}/{} delivery_allocations={} copies={}/{} delivered={} feeds={}",
                totals.flush_publish.allocations,
                totals.flush_publish.bytes,
                totals.flush_publish.copies.strings,
                totals.flush_publish.copies.encoded,
                totals.flush_delivery.allocations,
                totals.flush_delivery.copies.strings,
                totals.flush_delivery.copies.encoded,
                totals.flush_events,
                totals.flush_feeds,
            );
        }
        measured.push((pass, totals));
    }

    // The rare conflation replacement: a conflatable feed's second value
    // replaces the queued first value before it is read.
    let conflation = measure_conflation().expect("the conflation probe runs");
    assert_eq!(
        conflation.copies.strings, 0,
        "the conflation replacement copied a feed-key string"
    );
    assert_eq!(
        conflation.copies.encoded, 0,
        "the conflation replacement encoded a feed key"
    );
    println!(
        "conflation replacement publish_allocations={} bytes={} copies={}/{}",
        conflation.allocations,
        conflation.bytes,
        conflation.copies.strings,
        conflation.copies.encoded,
    );

    // The publish call must copy no feed key in any of the three shapes, on a
    // feed's first event as much as on its later ones.
    for (pass, totals) in &measured {
        let label = pass.label();
        for (state, region) in [
            ("first", totals.publish_first),
            ("steady", totals.publish_steady),
        ] {
            assert_eq!(
                region.copies.strings, 0,
                "{label} {state} publish path allocated a feed-key string"
            );
            assert_eq!(
                region.copies.encoded, 0,
                "{label} {state} publish path allocated an encoded feed key"
            );
        }
        assert_eq!(
            totals.publish_all.units, totals.published_events,
            "{label}: one publish call per published event"
        );
        match pass {
            Pass::Hub => {}
            Pass::Subscriber => {
                assert_eq!(
                    totals.delivered_events, totals.expected_delivered_events,
                    "every event of a demanded feed must reach the subscriber"
                );
                // The delivery is the shared event handle and its encoder
                // writes the key from the shared key: no key copy at all.
                assert_eq!(
                    totals.delivery.copies.strings, 0,
                    "subscriber delivery copied a feed-key string"
                );
                assert_eq!(
                    totals.delivery.copies.encoded, 0,
                    "subscriber delivery encoded a feed key"
                );
            }
            Pass::Handover => {
                assert_eq!(
                    totals.relay_calls, totals.published_events,
                    "the relayed stream carries one item per decoded event"
                );
                assert_eq!(
                    totals.relay_steady.copies.strings, 0,
                    "relayed steady events copied a feed-key string"
                );
                assert_eq!(
                    totals.relay_steady.copies.encoded, 0,
                    "relayed steady events encoded a feed key"
                );
                // The predecessor namespace names each relayed feed's key once.
                assert_eq!(
                    totals.relay_first.copies.strings,
                    KEY_STRINGS_PER_COPY * totals.relay_first.units,
                    "the predecessor namespace copied one key per relayed feed"
                );
                assert_eq!(
                    totals.relay_first.copies.encoded, 0,
                    "the predecessor namespace encoded a feed key"
                );
                // A relayed event's key is not interned, so delivery moves it.
                assert_eq!(
                    totals.relay_delivery.copies.strings, 0,
                    "delivering a relayed event copied a feed-key string"
                );
                assert_eq!(
                    totals.relay_delivery.copies.encoded, 0,
                    "delivering a relayed event encoded a feed key"
                );
                assert_eq!(
                    totals.flush_delivery.copies.strings, 0,
                    "the release delivery copied a feed-key string"
                );
                assert_eq!(
                    totals.flush_delivery.copies.encoded, 0,
                    "the release delivery encoded a feed key"
                );
                // The release emits one status per feed; like setup, its key
                // materialization is per feed, not per event.
                for (name, region) in [
                    ("own release", totals.flush_publish),
                    ("relay release", totals.relay_flush),
                ] {
                    assert!(
                        region.copies.strings <= RELEASE_KEY_STRINGS_PER_FEED * region.units,
                        "{name} copied {} feed-key strings for {} feeds",
                        region.copies.strings,
                        region.units
                    );
                    assert_eq!(region.copies.encoded, 0, "{name} encoded a feed key");
                }
            }
        }
        // Setup and relay admission copy keys once per feed, not per event;
        // the operator's exception covers these per-feed copies.
        for (name, region) in [
            ("subscription", totals.setup_consumer),
            ("relay admission", totals.setup_handover),
        ] {
            if region.units == 0 {
                continue;
            }
            assert!(
                region.copies.strings <= SETUP_KEY_STRINGS_PER_FEED * region.units,
                "{name} copied {} feed-key strings for {} feeds",
                region.copies.strings,
                region.units
            );
            assert_eq!(region.copies.encoded, 0, "{name} encoded a feed key");
        }
    }

    if full_set {
        for (pass, totals) in &measured {
            assert_eq!(
                totals.first_events,
                EXPECTED_FIRST_EVENTS,
                "{}: a feed's first event count changed",
                pass.label()
            );
        }
        let handover = measured
            .iter()
            .find(|(pass, _)| *pass == Pass::Handover)
            .map(|(_, totals)| totals)
            .expect("the handover pass is measured");
        assert_eq!(
            handover.flush_events, EXPECTED_FLUSH_EVENTS,
            "the handover release must deliver {EXPECTED_FLUSH_EVENTS} events"
        );
    }
}

/// Replay two copies of the same decoded book around a fixed cut. A
/// connection-local book without a new seed must keep the original producer.
#[test]
fn strict_book_rollout() {
    use exi_gateway::market_hub::strict::replay_control;
    use std::time::Instant;
    for name in [
        CAPTURES[0],
        CAPTURES[1],
        CAPTURES[2],
        CAPTURES[7],
        "kraken/spot-20261008",
    ] {
        let corpus = evidence::read(&exi_test::corpora::root().join(name)).unwrap();
        let venue = venue_registry::venue(corpus.venue).unwrap();
        if let Some(observed) = corpus.catalog_time {
            let bodies = corpus
                .catalogs
                .iter()
                .map(Vec::as_slice)
                .collect::<Vec<_>>();
            if !bodies.is_empty() {
                venue
                    .decode_catalog(corpus.market, &bodies, observed)
                    .unwrap();
            }
        }
        let mut decoder = venue.decoder(corpus.market);
        let mut demand = corpus.recorded_demand.unwrap();
        if corpus.venue == v1::ExiVenue::Kraken && corpus.market == v1::MarketType::Futures {
            for key in &mut demand {
                if matches!(
                    v1::EventFamily::try_from(key.family),
                    Ok(v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot)
                ) {
                    key.parameters = Some(v1::FeedParameters {
                        depth_extent: Some(v1::DepthExtent::NativeFull as i32),
                        ..Default::default()
                    });
                }
            }
        }
        decoder.retain_feeds(&demand);
        let feed = demand
            .iter()
            .find(|k| k.family == v1::EventFamily::DepthDelta as i32)
            .unwrap();
        let paired = paired_snapshot_key(feed).unwrap();
        let mut seed = None;
        let mut events = Vec::new();
        for frame in &corpus.frames {
            let raw = RawVenueFrame::new(
                corpus.venue,
                corpus.market,
                frame.connection.1,
                &frame.receive,
                &frame.payload,
            )
            .unwrap();
            for draft in decoder.decode(raw).unwrap() {
                if draft.contract().feed_key.as_ref() == Some(&paired) {
                    seed = Some(draft.into_contract());
                    events.clear();
                } else if draft.contract().feed_key.as_ref() == Some(feed) {
                    events.push(draft.into_contract());
                }
            }
            if events.len() >= 32 {
                break;
            }
        }
        assert!(events.len() >= 32, "{name} needs a changing book");
        if name == CAPTURES[1] {
            assert!(seed.is_some(), "shared book must exercise commit");
        }
        let predecessor = v1::ProducerIdentity {
            instance_id: PREDECESSOR_INSTANCE.into(),
        };
        for action in ["ordinary", "abort", "commit"] {
            let hub = MarketStreamHub::new(
                v1::ProducerIdentity {
                    instance_id: PRODUCER_INSTANCE.into(),
                },
                MarketStreamLimits::new(256, 8 << 20),
            )
            .unwrap();
            let feeds = std::slice::from_ref(feed);
            let (admission, interest) = consumer_admission(corpus.venue, feeds).unwrap();
            let mut sub = subscribe_probe(&hub, admission, interest).unwrap();
            hub.begin_relay(feeds).unwrap();
            hub.relay_admitted(feeds).unwrap();
            let mut sequences = HashMap::new();
            if let Some(snapshot) = &seed {
                hub.publish(UnsequencedMarketEvent::new(snapshot.clone()).unwrap())
                    .unwrap();
            }
            let send = |event: &v1::NormalizedMarketEvent,
                        sequences: &mut HashMap<Vec<u8>, u64>| {
                hub.relay_item(predecessor_item(event, &predecessor, sequences).unwrap())
                    .unwrap();
                hub.publish(UnsequencedMarketEvent::new(event.clone()).unwrap())
                    .unwrap();
            };
            send(&events[0], &mut sequences);
            let control = |command| {
                replay_control(&hub,&serde_json::to_vec(&serde_json::json!({
                "action":command,"attempt_id":"measure","predecessor":PREDECESSOR_INSTANCE,
                "successor":PRODUCER_INSTANCE,"feeds":[exi_contract::format_feed_id(feed).unwrap()]
            })).unwrap())
            };
            let prepare = if action != "ordinary" {
                control("prepare")
            } else {
                serde_json::Value::Null
            };
            let start = Instant::now();
            let (_, alloc) = measure(&KeyCatalog::default(), || {
                for event in &events[1..] {
                    send(event, &mut sequences);
                }
            });
            let elapsed = start.elapsed();
            let start = Instant::now();
            let (result, finish) = measure(&KeyCatalog::default(), || {
                if action != "ordinary" {
                    control(action)
                } else {
                    serde_json::Value::Null
                }
            });
            let released = start.elapsed();
            let committed = result["phase"] == "committed";
            let joins = exi_contract::public_depth_book_joins_across_connections(
                corpus.venue,
                corpus.market,
            );
            assert_eq!(
                committed,
                action == "commit" && joins && seed.is_some(),
                "{name} {prepare} {result}"
            );
            let mut actual = Vec::new();
            let waker = noop_waker();
            let mut cx = Context::from_waker(&waker);
            while let Poll::Ready(Some(item)) = Pin::new(&mut sub).poll_next(&mut cx) {
                match item.unwrap().into_owned_item().item {
                    Some(v1::market_stream_item::Item::Event(mut event)) => {
                        let id = event.identity.take().unwrap();
                        let expected = if committed && !actual.is_empty() {
                            PRODUCER_INSTANCE
                        } else {
                            PREDECESSOR_INSTANCE
                        };
                        assert_eq!(id.producer.unwrap().instance_id, expected);
                        actual.push(*event);
                    }
                    Some(v1::market_stream_item::Item::Gap(_)) => panic!("planned relay gapped"),
                    _ => {}
                }
            }
            assert_eq!(actual.len(), events.len(), "unexpected delivery count");
            assert_eq!(actual, events);
            println!("strict-replay {name} {action} count={} phase={} peak={} allocations={} release_allocations={} delivery_us={} release_us={}", events.len(),result["phase"],result["peak_bytes"],alloc.allocations,finish.allocations,elapsed.as_micros(),released.as_micros());
        }
    }
}
