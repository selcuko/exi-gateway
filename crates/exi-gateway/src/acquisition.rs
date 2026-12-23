use crate::acquisition_queue::{lane_queue, LaneQueueItem, LaneQueueSender};
use crate::demand::DemandClass;
use crate::depth_sequence::{
    declared_sequence_reset, snapshots_on_own_stream, source_sequence_broke, stale_delta,
};
use crate::supplement::PublicSupplementPollerError;
use crate::venue::{adapter_support, FrameSubject, VenueDecodeError};
use crate::{
    DemandManager, ExiConfig, PhysicalSubscriptionDriver, PhysicalSubscriptionManager,
    PublicFramePipeline, PublicFramePipelineError, PublicSupplementPoller,
    SubscriptionManagerError, SupervisedWorker, UnsequencedMarketEvent, WorkerFailure,
    WorkerFuture,
};
use exi_contract::v1;
use exi_contract::{
    validate_public_feed_parameters, DepthAcquisition, PublicFeedAdmission,
    PublicFeedParameterError,
};
use exi_venues::log_throttle::LogThrottle;
pub use exi_venues::venue::public_seam::PhysicalTopic;
use exi_venues::venue::public_seam::{
    PublicSession, PublicSessionCommands, PublicSessionError, PublicSessionFuture,
    PublicTopicError, PublicWsRoute,
};
use exi_venues::venue::public_session::PublicSessionEvent;
use exi_venues::venue_registry;
use exi_venues::TransportFacts;
use futures_util::{FutureExt, StreamExt};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::num::NonZeroU32;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, watch, Mutex as AsyncMutex};
use tokio::task::{AbortHandle, Id as TokioTaskId, JoinHandle, JoinSet};
use tokio::time::{Instant, MissedTickBehavior};

const PUBLIC_WS_UNAVAILABLE_ERROR_ID: u32 = 7_630;
// 7_631 named closed-Kline confirmation and is retired, never reused.
const FEED_SUBSCRIPTION_ERROR_ID: u32 = 7_634;
const DEPTH_CHAIN_ERROR_ID: u32 = 7_635;
const SESSION_SPAWN_INTERVAL: Duration = Duration::from_millis(250);
// A deferred venue catalog backs off from 1s doubling to 64s.
const PENDING_CATALOG_RETRY_FLOOR: Duration = Duration::from_secs(1);
const PENDING_CATALOG_RETRY_CEILING: Duration = Duration::from_secs(64);
// A session that exits is started again after 1s doubling to 60s, reset by
// the next connection.
const SESSION_RESTART_FLOOR: Duration = Duration::from_secs(1);
const SESSION_RESTART_CEILING: Duration = Duration::from_secs(60);
// A slow catalog read can outlast the first reconnect. Pace repeated
// resubscriptions independently of the much longer REST throttle.
const CATALOG_MISS_RESTART_DELAY: Duration = Duration::from_secs(5);
// A depth chain's snapshot read is tried five times a second apart, then at
// 30s doubling to 600s with per-feed jitter, until one is published.
const DEPTH_SEED_RETRY_INTERVAL: Duration = Duration::from_secs(1);
const DEPTH_SEED_FAST_ATTEMPTS: u32 = 5;
const DEPTH_SEED_RETRY_FLOOR: Duration = Duration::from_secs(30);
const DEPTH_SEED_RETRY_CEILING: Duration = Duration::from_secs(600);
const PHYSICAL_COMMAND_QUEUE_RECORDS: usize = 1_024;
const ACQUISITION_EVENT_QUEUE_RECORDS: usize = 1_024;

/// One line per refused-event burst: a channel the venue keeps sending in a shape
/// EXI cannot publish produces one failure per event, and the useful fact is the
/// error rather than its count.
static REFUSED_EVENT_LOG: LogThrottle = LogThrottle::new(30_000);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PhysicalTopicCommand {
    Subscribe(PhysicalTopic),
    Unsubscribe(PhysicalTopic),
    Replace {
        previous: PhysicalTopic,
        next: PhysicalTopic,
    },
}

#[derive(Debug, Error)]
pub enum VenueSubscriptionDriverError {
    #[error("feed key is invalid")]
    InvalidFeed,
    #[error("feed venue has no compiled adapter in this EXI binary")]
    VenueAdapterMissing,
    #[error("feed is not supported by the compiled venue adapter transport")]
    UnsupportedFeed,
    #[error("public source is unavailable: {detail}")]
    SourceUnavailable { detail: &'static str },
    #[error("{venue} instrument metadata is not available yet")]
    CatalogPending { venue: &'static str },
    #[error("the venue catalog EXI read has no such instrument")]
    UnknownInstrument,
    #[error("EXI physical-subscription state lock was poisoned")]
    LockPoisoned,
    #[error("EXI public acquisition controller stopped")]
    ControllerStopped,
    #[error("EXI public acquisition command queue is full")]
    ControllerBackpressure,
}

#[derive(Debug, Error)]
pub enum PublicAcquisitionError {
    #[error(transparent)]
    Demand(#[from] crate::DemandError),
    #[error(transparent)]
    Subscription(#[from] SubscriptionManagerError<VenueSubscriptionDriverError>),
    #[error(transparent)]
    Driver(#[from] VenueSubscriptionDriverError),
    #[error("EXI public acquisition command channel closed")]
    CommandChannelClosed,
    #[error("EXI public acquisition event channel closed")]
    EventChannelClosed,
    #[error("EXI public acquisition has no endpoint for a compiled venue adapter")]
    VenueEndpointMissing,
    #[error("EXI public WebSocket session configuration failed: {0}")]
    SessionConfig(String),
    #[error("EXI public WebSocket command channel closed")]
    SessionCommandClosed,
    #[error("EXI public WebSocket command channel is full")]
    SessionCommandBackpressure,
    #[error("EXI public WebSocket session for {venue} does not recover its book by resubscribing")]
    SessionBookRecoveryUnsupported { venue: &'static str },
    #[error("EXI public WebSocket session exited: {0}")]
    SessionExited(String),
    #[error("EXI venue acquisition lane panicked: {0}")]
    LanePanicked(String),
    #[error("EXI public supplement worker failed: {0}")]
    Supplement(#[from] PublicSupplementPollerError),
    #[error("EXI public supplement invariant failed: {0}")]
    SupplementInvariant(String),
    #[error("EXI public supplement worker task failed: {0}")]
    SupplementTask(#[from] tokio::task::JoinError),
    #[error(transparent)]
    Pipeline(#[from] PublicFramePipelineError),
}

impl From<PublicSessionError> for PublicAcquisitionError {
    fn from(error: PublicSessionError) -> Self {
        match error {
            PublicSessionError::WrongTopic | PublicSessionError::CommandClosed => {
                Self::SessionCommandClosed
            }
            PublicSessionError::WrongRoute => Self::VenueEndpointMissing,
            PublicSessionError::CommandBackpressure => Self::SessionCommandBackpressure,
            PublicSessionError::Configuration(error) => Self::SessionConfig(error.to_string()),
            PublicSessionError::Session(error) => Self::SessionExited(error.to_string()),
            PublicSessionError::BookRecoveryUnsupported { venue } => {
                Self::SessionBookRecoveryUnsupported { venue }
            }
        }
    }
}

impl PublicAcquisitionError {
    fn is_shared_dependency_failure(&self) -> bool {
        match self {
            Self::Demand(_) | Self::Subscription(SubscriptionManagerError::Demand(_)) => true,
            Self::Pipeline(error) => error.is_shared_dependency_failure(),
            Self::Supplement(error) => error.is_shared_dependency_failure(),
            _ => false,
        }
    }
}

struct LogicalFeed {
    feed_key: v1::FeedKey,
    requested_topic: Option<PhysicalTopic>,
    physical_topic: Option<PhysicalTopic>,
}

#[derive(Default)]
struct VenueSubscriptionState {
    logical_feeds: HashMap<Vec<u8>, LogicalFeed>,
    physical_references: HashMap<PhysicalTopic, usize>,
}

/// Physical-subscription driver for one venue. Its command queue is the
/// venue's own, so a full or stalled queue backpressures that venue's reconcile
/// and never another venue's.
pub struct VenueSubscriptionDriver {
    venues: BTreeSet<i32>,
    commands: LaneQueueSender<PhysicalTopicCommand>,
    trading_feeds: Mutex<HashSet<Vec<u8>>>,
    state: Mutex<VenueSubscriptionState>,
}

impl VenueSubscriptionDriver {
    /// Build the driver for one configured venue. It admits only that venue's
    /// feed keys; another venue's feed is refused as an adapter miss.
    #[must_use]
    pub(crate) fn for_venue(
        venue: v1::ExiVenue,
        trading_headroom_divisor: NonZeroU32,
    ) -> (Self, mpsc::Receiver<LaneQueueItem<PhysicalTopicCommand>>) {
        let (commands, receiver) =
            lane_queue(PHYSICAL_COMMAND_QUEUE_RECORDS, trading_headroom_divisor);
        (
            Self {
                venues: BTreeSet::from([venue as i32]),
                commands,
                trading_feeds: Mutex::new(HashSet::new()),
                state: Mutex::new(VenueSubscriptionState::default()),
            },
            receiver,
        )
    }

    pub fn physical_topics(&self) -> Result<Vec<PhysicalTopic>, VenueSubscriptionDriverError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?
            .physical_references
            .keys()
            .cloned()
            .collect())
    }

    fn topic_class(
        &self,
        topic: &PhysicalTopic,
    ) -> Result<DemandClass, VenueSubscriptionDriverError> {
        let trading = self
            .trading_feeds
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?;
        let state = self
            .state
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?;
        Ok(
            if state.logical_feeds.iter().any(|(key, logical)| {
                logical.physical_topic.as_ref() == Some(topic) && trading.contains(key)
            }) {
                DemandClass::Trading
            } else {
                DemandClass::Ordinary
            },
        )
    }

    /// The topics that serve at least one trading feed.
    fn trading_topics(&self) -> Result<HashSet<PhysicalTopic>, VenueSubscriptionDriverError> {
        let trading = self
            .trading_feeds
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?;
        let state = self
            .state
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?;
        Ok(state
            .logical_feeds
            .iter()
            .filter(|(key, _)| trading.contains(*key))
            .filter_map(|(_, logical)| logical.physical_topic.clone())
            .collect())
    }

    /// The feeds served by exactly these topics.
    fn feeds_on_topics(
        &self,
        topics: &HashSet<PhysicalTopic>,
    ) -> Result<Vec<v1::FeedKey>, VenueSubscriptionDriverError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?
            .logical_feeds
            .values()
            .filter(|logical| {
                logical
                    .physical_topic
                    .as_ref()
                    .is_some_and(|topic| topics.contains(topic))
            })
            .map(|logical| logical.feed_key.clone())
            .collect())
    }
}

impl PhysicalSubscriptionDriver for VenueSubscriptionDriver {
    type Error = VenueSubscriptionDriverError;

    fn is_pending_error(error: &Self::Error) -> bool {
        matches!(error, VenueSubscriptionDriverError::CatalogPending { .. })
    }

    fn is_feed_error(error: &Self::Error) -> bool {
        matches!(
            error,
            VenueSubscriptionDriverError::InvalidFeed
                | VenueSubscriptionDriverError::VenueAdapterMissing
                | VenueSubscriptionDriverError::UnsupportedFeed
                | VenueSubscriptionDriverError::SourceUnavailable { .. }
                | VenueSubscriptionDriverError::UnknownInstrument
        )
    }

    fn subscribe(&self, feed_key: &v1::FeedKey) -> Result<(), Self::Error> {
        let admission = validated_feed_scope(feed_key).map_err(driver_admission_error)?;
        if !self.venues.contains(&(admission.venue() as i32)) {
            return Err(VenueSubscriptionDriverError::VenueAdapterMissing);
        }
        let requested_topic = physical_topic(&admission, feed_key)?;
        let trading = self
            .trading_feeds
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?
            .clone();
        let mut state = self
            .state
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?;
        let encoded_feed_key = feed_key.encode_to_vec();
        if state.logical_feeds.contains_key(&encoded_feed_key) {
            return Ok(());
        }
        let mut selected_topic = requested_topic.clone();
        if let Some(requested) = &requested_topic {
            if let Some(source) = state
                .physical_references
                .keys()
                .find(|source| topic_covers(source, requested))
                .cloned()
            {
                *state
                    .physical_references
                    .get_mut(&source)
                    .expect("selected source exists") += 1;
                selected_topic = Some(source);
            } else if let Some(previous) = state
                .physical_references
                .keys()
                .find(|source| topic_covers(requested, source))
                .cloned()
            {
                let class = if trading.contains(&encoded_feed_key)
                    || state.logical_feeds.iter().any(|(key, logical)| {
                        logical.physical_topic.as_ref() == Some(&previous) && trading.contains(key)
                    }) {
                    DemandClass::Trading
                } else {
                    DemandClass::Ordinary
                };
                self.commands
                    .for_class(class)
                    .try_send(PhysicalTopicCommand::Replace {
                        previous: previous.clone(),
                        next: requested.clone(),
                    })
                    .map_err(subscription_command_error)?;
                let count = state
                    .physical_references
                    .remove(&previous)
                    .expect("replaced source exists");
                state
                    .physical_references
                    .insert(requested.clone(), count + 1);
                for logical in state.logical_feeds.values_mut() {
                    if logical.physical_topic.as_ref() == Some(&previous) {
                        logical.physical_topic = Some(requested.clone());
                    }
                }
            } else {
                let class = if trading.contains(&encoded_feed_key) {
                    DemandClass::Trading
                } else {
                    DemandClass::Ordinary
                };
                self.commands
                    .for_class(class)
                    .try_send(PhysicalTopicCommand::Subscribe(requested.clone()))
                    .map_err(subscription_command_error)?;
                state.physical_references.insert(requested.clone(), 1);
            }
        }
        state.logical_feeds.insert(
            encoded_feed_key,
            LogicalFeed {
                feed_key: feed_key.clone(),
                requested_topic,
                physical_topic: selected_topic,
            },
        );
        Ok(())
    }

    fn unsubscribe(&self, feed_key: &v1::FeedKey) -> Result<(), Self::Error> {
        let trading = self
            .trading_feeds
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?
            .clone();
        let mut state = self
            .state
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)?;
        let encoded_feed_key = feed_key.encode_to_vec();
        let Some(selected) = state
            .logical_feeds
            .get(&encoded_feed_key)
            .map(|logical| logical.physical_topic.clone())
        else {
            return Ok(());
        };
        if let Some(previous) = selected {
            let remaining = state
                .logical_feeds
                .iter()
                .filter(|(key, logical)| {
                    **key != encoded_feed_key && logical.physical_topic.as_ref() == Some(&previous)
                })
                .collect::<Vec<_>>();
            let class = if remaining.iter().any(|(key, _)| trading.contains(*key)) {
                DemandClass::Trading
            } else {
                DemandClass::Ordinary
            };
            let requested = remaining
                .iter()
                .filter_map(|(_, logical)| logical.requested_topic.as_ref())
                .collect::<Vec<_>>();
            let next = requested
                .iter()
                .find(|candidate| requested.iter().all(|other| topic_covers(candidate, other)))
                .map(|topic| (**topic).clone());
            let count = remaining.len();
            if count > 0 && next.is_none() {
                return Err(VenueSubscriptionDriverError::UnsupportedFeed);
            }
            match &next {
                None => self
                    .commands
                    .for_class(class)
                    .try_send(PhysicalTopicCommand::Unsubscribe(previous.clone()))
                    .map_err(subscription_command_error)?,
                Some(next) if next != &previous => self
                    .commands
                    .for_class(class)
                    .try_send(PhysicalTopicCommand::Replace {
                        previous: previous.clone(),
                        next: next.clone(),
                    })
                    .map_err(subscription_command_error)?,
                Some(_) => {}
            }
            state.physical_references.remove(&previous);
            if let Some(next) = next {
                state.physical_references.insert(next.clone(), count);
                for logical in state.logical_feeds.values_mut() {
                    if logical.physical_topic.as_ref() == Some(&previous) {
                        logical.physical_topic = Some(next.clone());
                    }
                }
            }
        }
        state.logical_feeds.remove(&encoded_feed_key);
        Ok(())
    }

    fn operation_budget(&self) -> usize {
        self.commands.capacity()
    }
}

fn subscription_command_error(
    error: mpsc::error::TrySendError<PhysicalTopicCommand>,
) -> VenueSubscriptionDriverError {
    match error {
        mpsc::error::TrySendError::Full(_) => VenueSubscriptionDriverError::ControllerBackpressure,
        mpsc::error::TrySendError::Closed(_) => VenueSubscriptionDriverError::ControllerStopped,
    }
}

struct SessionHandle {
    id: u64,
    route: PublicWsRoute,
    /// Trading while any feed on the session is trading. The session's frames
    /// take this class in the lane's queue; a change never replaces it.
    class: watch::Sender<DemandClass>,
    topics: HashSet<PhysicalTopic>,
    commands: Arc<dyn PublicSessionCommands>,
    task: JoinHandle<()>,
    // The session's latest transport fact. It is published when its state
    // changes, with the topic count at that moment.
    connection_epoch: u64,
    state: v1::PublicSessionState,
    problem: Option<v1::Problem>,
}

impl SessionHandle {
    fn publish(&self, facts: &TransportFacts) {
        let observed_at = match crate::clock::producer_timestamp_now() {
            Ok(observed_at) => observed_at,
            Err(error) => {
                tracing::error!(%error, session_id = self.id, "a public session fact has no observation time");
                return;
            }
        };
        facts.publish(v1::transport_fact_item::Item::PublicSession(
            v1::PublicSessionFact {
                venue: self.route.venue() as i32,
                market_type: self.route.market_type() as i32,
                session_id: self.id,
                route: self.route.label.to_owned(),
                connection_epoch: self.connection_epoch,
                state: self.state as i32,
                topic_count: u32::try_from(self.topics.len()).unwrap_or(u32::MAX),
                observed_at: Some(observed_at),
                problem: self.problem.clone(),
            },
        ));
    }

    fn close(mut self, facts: &TransportFacts, problem: Option<v1::Problem>) {
        self.state = v1::PublicSessionState::Closed;
        self.problem = problem;
        self.publish(facts);
    }
}

impl Drop for SessionHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct AbortSupplementOnDrop(AbortHandle);

impl Drop for AbortSupplementOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct PendingSession {
    route: PublicWsRoute,
    demand_class: DemandClass,
    topics: Vec<PhysicalTopic>,
    not_before: Instant,
}

/// The relay's view of one depth delta feed: where its chain stands, whether
/// EXI has proved it continuous, and for a venue whose deltas start from a
/// REST snapshot, that snapshot's reads. Nothing here holds or reorders a
/// delta.
struct DepthChain {
    feed_key: v1::FeedKey,
    connection_epoch: u64,
    last_source_sequence: Option<u64>,
    last_delta_source_sequence: Option<u64>,
    /// Counts each loss of proved continuity. A snapshot read started before
    /// the latest loss cannot prove the chain again.
    losses: u64,
    /// The first source sequence of the first delta relayed since the latest
    /// loss. A REST snapshot proves the chain only if it reaches this delta.
    recovery_from: Option<u64>,
    /// True until EXI has published the chain as continuous since it started
    /// or last lost continuity.
    gap_open: bool,
    /// A book asked for a fresh snapshot of a chain that may be continuous.
    seed_requested: bool,
    seed_attempts: u32,
    next_seed_at: Instant,
    seed_task: Option<AbortHandle>,
}

impl DepthChain {
    fn new(feed_key: v1::FeedKey, connection_epoch: u64, now: Instant) -> Self {
        Self {
            feed_key,
            connection_epoch,
            last_source_sequence: None,
            last_delta_source_sequence: None,
            losses: 0,
            recovery_from: None,
            gap_open: true,
            seed_requested: false,
            seed_attempts: 0,
            next_seed_at: now,
            seed_task: None,
        }
    }

    /// A new connection starts a new chain, which is not continuous until a
    /// snapshot proves it.
    fn observe_epoch(&mut self, connection_epoch: u64) {
        if connection_epoch != self.connection_epoch {
            self.connection_epoch = connection_epoch;
            self.last_source_sequence = None;
            self.last_delta_source_sequence = None;
            self.lose_continuity();
        }
    }

    fn lose_continuity(&mut self) {
        self.losses += 1;
        self.recovery_from = None;
        self.gap_open = true;
    }

    fn observe_relayed_delta(&mut self, event: &v1::NormalizedMarketEvent) {
        if self.recovery_from.is_none() {
            self.recovery_from = event.source_sequence_first.or(event.source_sequence_last);
        }
    }

    fn needs_seed(&self) -> bool {
        self.gap_open || self.seed_requested
    }

    /// A read is due only once a delta has arrived to prove it against.
    fn seed_due(&self, now: Instant) -> bool {
        self.needs_seed()
            && self.recovery_from.is_some()
            && self.seed_task.is_none()
            && self.next_seed_at <= now
    }
}

struct DepthSeedCompletion {
    key: Vec<u8>,
    connection_epoch: u64,
    losses: u64,
    outcome: Result<Option<u64>, PublicSupplementPollerError>,
}

enum AcquisitionEvent {
    Frame {
        session_id: u64,
        route: PublicWsRoute,
        connection_epoch: u64,
        receive_timestamp: v1::Timestamp,
        payload: Vec<u8>,
    },
    Connected {
        session_id: u64,
        route: PublicWsRoute,
        connection_epoch: u64,
    },
    Degraded {
        session_id: u64,
        route: PublicWsRoute,
        connection_epoch: u64,
        kind: AcquisitionDegradation,
        detail: String,
    },
    SubscriptionEstablished {
        session_id: u64,
        route: PublicWsRoute,
        connection_epoch: u64,
        topics: Vec<String>,
        attributed: bool,
    },
    Ready {
        session_id: u64,
        route: PublicWsRoute,
        connection_epoch: u64,
    },
    /// The session handled one control frame; its events precede this one.
    ControlHandled {
        session_id: u64,
        route: PublicWsRoute,
    },
    SessionExited {
        session_id: u64,
        route: PublicWsRoute,
        connection_epoch: u64,
        detail: String,
    },
}

enum AcquisitionDegradation {
    SubscriptionRefused { topics: Vec<String> },
    SubscriptionTimedOut { topics: Vec<String> },
    RateLimited,
    ConnectionEnded,
}

/// One venue's acquisition lane.
///
/// A lane owns everything that can stall or fail for its venue alone: its
/// command and event queues, its sessions, its depth chains and their snapshot
/// reads, its REST poll cycle, and its reconnection state. A failure of one
/// feed or session is charged to that feed or session; only a failure of the
/// lane's own machinery restarts the lane. Shared and unchanged: the
/// sequencer, the hub, the demand manager and the REST admission authority.
pub struct VenueAcquisitionLane {
    venue: v1::ExiVenue,
    config: ExiConfig,
    demand: Arc<DemandManager>,
    subscriptions: PhysicalSubscriptionManager<VenueSubscriptionDriver>,
    driver: Arc<VenueSubscriptionDriver>,
    commands: mpsc::Receiver<LaneQueueItem<PhysicalTopicCommand>>,
    events: mpsc::Receiver<LaneQueueItem<AcquisitionEvent>>,
    event_sender: LaneQueueSender<AcquisitionEvent>,
    sessions: Vec<SessionHandle>,
    pending_sessions: VecDeque<PendingSession>,
    next_session_id: u64,
    /// Consecutive session exits without a connection in between.
    session_exits: u32,
    pipeline: Arc<PublicFramePipeline>,
    supplement: Arc<PublicSupplementPoller>,
    facts: Arc<TransportFacts>,
    supplement_task: Option<JoinHandle<Result<(), PublicSupplementPollerError>>>,
    subscription_retry_at: Option<Instant>,
    // Consecutive reconciles that deferred a feed for a still-loading
    // venue catalog. A catalog that never resolves must not be polled at
    // a fixed floor forever.
    pending_catalog_retry_attempts: u32,
    catalog_refresh: crate::CatalogDemandRefresh,
    next_live_catalog_read: HashMap<v1::MarketType, Instant>,
    connected_sessions: HashMap<u64, (PublicWsRoute, u64)>,
    route_epochs: Vec<(PublicWsRoute, u64)>,
    refused_feeds: HashSet<Vec<u8>>,
    established_topics: HashMap<PhysicalTopic, HashMap<Vec<u8>, (u64, u64)>>,
    depth_chains: HashMap<Vec<u8>, DepthChain>,
    depth_seed_tasks: JoinSet<DepthSeedCompletion>,
}

impl VenueAcquisitionLane {
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: ExiConfig,
        venue: v1::ExiVenue,
        demand: Arc<DemandManager>,
        driver: Arc<VenueSubscriptionDriver>,
        commands: mpsc::Receiver<LaneQueueItem<PhysicalTopicCommand>>,
        pipeline: Arc<PublicFramePipeline>,
        supplement: Arc<PublicSupplementPoller>,
        catalog_refresh: crate::CatalogDemandRefresh,
    ) -> Self {
        let subscriptions =
            PhysicalSubscriptionManager::for_venue(Arc::clone(&demand), Arc::clone(&driver), venue);
        let (event_sender, events) = lane_queue(
            ACQUISITION_EVENT_QUEUE_RECORDS,
            supplement.rest_authority().share().trading_headroom_divisor,
        );
        let facts = Arc::clone(supplement.rest_authority().transport_facts());
        Self {
            venue,
            config,
            demand,
            subscriptions,
            driver,
            commands,
            events,
            event_sender,
            sessions: Vec::new(),
            pending_sessions: VecDeque::new(),
            next_session_id: 1,
            session_exits: 0,
            pipeline,
            supplement,
            facts,
            supplement_task: None,
            subscription_retry_at: None,
            pending_catalog_retry_attempts: 0,
            catalog_refresh,
            next_live_catalog_read: HashMap::new(),
            connected_sessions: HashMap::new(),
            route_epochs: Vec::new(),
            refused_feeds: HashSet::new(),
            established_topics: HashMap::new(),
            depth_chains: HashMap::new(),
            depth_seed_tasks: JoinSet::new(),
        }
    }

    async fn run(
        &mut self,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), PublicAcquisitionError> {
        self.stop_tasks().await;
        if *shutdown.borrow() {
            return Ok(());
        }
        let mut session_spawn = tokio::time::interval(SESSION_SPAWN_INTERVAL);
        session_spawn.set_missed_tick_behavior(MissedTickBehavior::Skip);
        session_spawn.tick().await;
        let mut demand_changed = self.demand.subscribe_generation();
        let supplement = Arc::clone(&self.supplement);
        let supplement_shutdown = shutdown.clone();
        let supplement_demand = self.demand.subscribe_generation();
        self.supplement_task = Some(tokio::spawn(async move {
            supplement.run(supplement_shutdown, supplement_demand).await
        }));
        let _supplement_abort = AbortSupplementOnDrop(
            self.supplement_task
                .as_ref()
                .expect("supplement was started")
                .abort_handle(),
        );
        // Establish the initial physical-subscription set once; thereafter the
        // reconcile runs only on the demand-change edge or a retry deadline,
        // never on a fixed clock.
        let result = AssertUnwindSafe(async {
            // Startup can fail while a venue's catalog is still becoming ready.
            // Keep it inside the same cleanup boundary as the running loop so a
            // supervised retry cannot inherit sessions or supplement workers.
            self.bootstrap_sessions()?;
            self.run_demand_reconcile().await?;
            loop {
                let reconcile_deadline = self.next_reconcile_deadline()?;
                let reconcile_wait = async move {
                    match reconcile_deadline {
                        Some(deadline) => {
                            tokio::time::sleep_until(deadline).await;
                        }
                        None => std::future::pending::<()>().await,
                    }
                };
                tokio::pin!(reconcile_wait);
                tokio::select! {
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            break Ok(());
                        }
                    }
                    changed = demand_changed.changed() => {
                        if changed.is_ok() {
                            self.run_demand_reconcile().await?;
                        }
                    }
                    () = &mut reconcile_wait => {
                        self.run_demand_reconcile().await?;
                    }
                    _ = session_spawn.tick(), if self.pending_session_due() => {
                        self.spawn_due_session()?;
                    }
                    command = self.commands.recv() => {
                        let command = command.ok_or(PublicAcquisitionError::CommandChannelClosed)?;
                        self.apply_command(command.into_value()).await?;
                        self.reconcile_session_classes()?;
                    }
                    event = self.events.recv() => {
                        let event = event.ok_or(PublicAcquisitionError::EventChannelClosed)?;
                        self.apply_event(event.into_value()).await?;
                    }
                    seed = self.depth_seed_tasks.join_next_with_id(), if !self.depth_seed_tasks.is_empty() => {
                        self.apply_depth_seed(seed.expect("non-empty seed task set yields a result"))?;
                        self.reconcile_book_resyncs(None).await?;
                    }
                    supplement_result = self.supplement_task.as_mut().expect("running lane owns its supplement task") => {
                        drop(self.supplement_task.take());
                        let supplement_result = supplement_result?;
                        match supplement_result {
                            Ok(()) if *shutdown.borrow() => break Ok(()),
                            Ok(()) => break Err(PublicAcquisitionError::SupplementInvariant(
                                "worker exited before shutdown".to_owned(),
                            )),
                            Err(error) => break Err(PublicAcquisitionError::Supplement(error)),
                        }
                    }
                }
            }
        }).catch_unwind().await.unwrap_or_else(|payload| {
            let detail = payload.downcast_ref::<String>().cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_owned()))
                .unwrap_or_else(|| "non-string panic payload".to_owned());
            Err(PublicAcquisitionError::LanePanicked(detail))
        });
        self.stop_tasks().await;
        if let Err(error) = &result {
            let feeds = self.subscriptions.active_subscriptions()?;
            let epoch = self
                .route_epochs
                .iter()
                .map(|(_, epoch)| *epoch)
                .max()
                .unwrap_or(1);
            self.report_feed_problem(
                &feeds,
                epoch,
                v1::FeedConnectionState::Reconnecting,
                Some(v1::FeedGapCause::NetworkInterruption),
                public_ws_problem(error.to_string()),
            )?;
        }
        result
    }

    async fn stop_tasks(&mut self) {
        self.depth_seed_tasks.shutdown().await;
        self.depth_chains.clear();
        self.pending_sessions.clear();
        for mut session in self.sessions.drain(..) {
            session.task.abort();
            let _ = (&mut session.task).await;
            session.close(
                &self.facts,
                Some(public_ws_problem(
                    "the venue acquisition lane stopped".to_owned(),
                )),
            );
        }
        self.connected_sessions.clear();
        if let Some(supplement_task) = self.supplement_task.take() {
            supplement_task.abort();
            let _ = supplement_task.await;
        }
        while self.events.try_recv().is_ok() {}
        while self.commands.try_recv().is_ok() {}
    }

    /// Reconcile physical subscriptions against current effective demand. Each
    /// bounded driver batch is drained before the next batch, so a demand set
    /// larger than the command-channel capacity still reaches exact convergence.
    async fn run_demand_reconcile(&mut self) -> Result<(), PublicAcquisitionError> {
        let trading_feeds = self.demand.venue_trading_feed_keys(self.venue)?;
        let trading_active = !trading_feeds.is_empty();
        *self
            .driver
            .trading_feeds
            .lock()
            .map_err(|_| VenueSubscriptionDriverError::LockPoisoned)? = trading_feeds;
        self.driver.commands.set_trading_active(trading_active);
        self.event_sender.set_trading_active(trading_active);
        self.supplement
            .rest_authority()
            .set_trading_market_data_active(self.venue, trading_active)
            .map_err(PublicSupplementPollerError::from)?;
        let mut subscribed_count = 0_usize;
        let mut unsubscribed_count = 0_usize;
        let mut applied_command_count = 0_usize;
        let report = loop {
            let report = self.subscriptions.reconcile()?;
            for feed in &report.unsubscribed {
                self.forget_feed(feed);
            }
            for (feed, error) in &report.failed {
                tracing::warn!(
                    venue = self.venue.as_str_name(),
                    feed_key = ?feed,
                    %error,
                    "EXI cannot subscribe a feed"
                );
                self.report_feed_problem(
                    std::slice::from_ref(feed),
                    1,
                    v1::FeedConnectionState::Disconnected,
                    None,
                    feed_subscription_problem(error),
                )?;
            }
            subscribed_count = subscribed_count.saturating_add(report.subscribed.len());
            unsubscribed_count = unsubscribed_count.saturating_add(report.unsubscribed.len());
            let active_feeds = self.subscriptions.active_subscriptions()?;
            let mut applied_this_batch = 0_usize;
            while let Ok(command) = self.commands.try_recv() {
                if let Err(error) = self.apply_command(command.into_value()).await {
                    self.pipeline
                        .replace_active_feeds_for_venue(self.venue, &active_feeds)?;
                    return Err(error);
                }
                applied_command_count = applied_command_count.saturating_add(1);
                applied_this_batch = applied_this_batch.saturating_add(1);
            }
            self.pipeline
                .replace_active_feeds_for_venue(self.venue, &active_feeds)?;
            if report.complete {
                self.subscription_retry_at = None;
                self.pending_catalog_retry_attempts = 0;
                break report;
            }
            if !report.pending.is_empty() {
                self.pending_catalog_retry_attempts =
                    self.pending_catalog_retry_attempts.saturating_add(1);
                let delay = pending_catalog_retry_delay(self.pending_catalog_retry_attempts);
                self.subscription_retry_at = Some(Instant::now() + delay);
                tracing::info!(
                    pending_count = report.pending.len(),
                    retry_in_ms = delay.as_millis(),
                    "EXI deferred feeds whose venue catalog is still loading"
                );
                break report;
            }
            if report.subscribed.is_empty()
                && report.unsubscribed.is_empty()
                && report.failed.is_empty()
                && applied_this_batch == 0
            {
                return Err(VenueSubscriptionDriverError::ControllerBackpressure.into());
            }
        };
        self.reconcile_session_classes()?;
        self.reconcile_book_resyncs(None).await?;
        self.start_due_depth_seeds()?;
        if subscribed_count > 0 || unsubscribed_count > 0 {
            tracing::info!(
                demand_generation = report.demand_generation,
                desired_count = report.desired_count,
                physical_topic_count = self.driver.physical_topics()?.len(),
                subscribed_count,
                unsubscribed_count,
                applied_command_count,
                active_session_count = self.sessions.len(),
                pending_session_count = self.pending_sessions.len(),
                "EXI physical subscription demand reconciled"
            );
        }
        Ok(())
    }

    /// Move each live session to the class of its feeds without replacing it:
    /// trading while any feed on it is trading, ordinary once none is. Only
    /// the session's share of the lane's queue changes.
    fn reconcile_session_classes(&mut self) -> Result<(), PublicAcquisitionError> {
        let trading_topics = self.driver.trading_topics()?;
        for session in &self.sessions {
            let class = session_class(&session.topics, &trading_topics);
            let changed = session.class.send_if_modified(|current| {
                let changed = *current != class;
                *current = class;
                changed
            });
            if changed {
                tracing::info!(
                    venue = self.venue.as_str_name(),
                    session_id = session.id,
                    class = ?class,
                    "EXI public WebSocket session changed class"
                );
            }
        }
        Ok(())
    }

    /// Drop the lane's work for a feed that left demand, without a
    /// fabricated recovery.
    fn forget_feed(&mut self, feed: &v1::FeedKey) {
        let key = feed.encode_to_vec();
        self.refused_feeds.remove(&key);
        for feeds in self.established_topics.values_mut() {
            feeds.remove(&key);
        }
        if let Some(chain) = self.depth_chains.remove(&key) {
            if let Some(task) = chain.seed_task {
                task.abort();
            }
        }
    }

    /// The nearest instant the loop must wake for a time-based obligation: a
    /// due snapshot read, a session restart, or a catalog retry.
    /// `None` means the loop waits only on the demand-change edge.
    fn next_reconcile_deadline(&self) -> Result<Option<Instant>, PublicAcquisitionError> {
        let mut depth_seed_deadline = None::<Instant>;
        for chain in self.depth_chains.values() {
            if !chain.needs_seed()
                || chain.recovery_from.is_none()
                || chain.seed_task.is_some()
                || !rest_seeded(&chain.feed_key)
                || self.feed_connection(&chain.feed_key)?.is_none()
            {
                continue;
            }
            depth_seed_deadline =
                Some(depth_seed_deadline.map_or(chain.next_seed_at, |deadline| {
                    deadline.min(chain.next_seed_at)
                }));
        }
        // A session waiting out its restart delay wakes the loop when the
        // delay ends; the spawn pacing tick serves it from then.
        let now = Instant::now();
        let restart_deadline = self
            .pending_sessions
            .iter()
            .map(|pending| pending.not_before)
            .filter(|not_before| *not_before > now)
            .min();
        Ok([
            depth_seed_deadline,
            self.subscription_retry_at,
            restart_deadline,
        ]
        .into_iter()
        .flatten()
        .min())
    }

    fn pending_session_due(&self) -> bool {
        let now = Instant::now();
        self.pending_sessions
            .iter()
            .any(|pending| pending.not_before <= now)
    }

    fn feed_connection(
        &self,
        feed_key: &v1::FeedKey,
    ) -> Result<Option<(u64, PublicWsRoute, u64)>, PublicAcquisitionError> {
        if self.refused_feeds.contains(&feed_key.encode_to_vec()) {
            return Ok(None);
        }
        for session in &self.sessions {
            let Some((route, epoch)) = self.connected_sessions.get(&session.id) else {
                continue;
            };
            if self.session_feeds(session)?.contains(feed_key) {
                return Ok(Some((session.id, *route, *epoch)));
            }
        }
        Ok(None)
    }

    fn bootstrap_sessions(&mut self) -> Result<(), PublicAcquisitionError> {
        let topics = self.driver.physical_topics()?;
        let mut routes = Vec::new();
        for topic in &topics {
            if !routes.contains(&topic.route()) {
                routes.push(topic.route());
            }
        }
        let now = Instant::now();
        for route in routes {
            for class in [DemandClass::Trading, DemandClass::Ordinary] {
                let mut selected = Vec::new();
                for topic in &topics {
                    if topic.route() == route && self.driver.topic_class(topic)? == class {
                        selected.push(topic.clone());
                    }
                }
                for chunk in shard_topics_for_route(&selected, route) {
                    self.pending_sessions.push_back(PendingSession {
                        route,
                        demand_class: class,
                        topics: chunk,
                        not_before: now,
                    });
                }
            }
        }
        Ok(())
    }

    /// Book recovery uses the same transport and snapshot reads as the relay.
    /// Requests remain pending while their source has no session.
    async fn reconcile_book_resyncs(
        &mut self,
        newly_connected: Option<u64>,
    ) -> Result<(), PublicAcquisitionError> {
        let requests = self.demand.pending_book_resyncs(self.venue)?;
        let mut reconnects = BTreeMap::<u64, Vec<crate::demand::BookResyncRequest>>::new();
        let now = Instant::now();
        for request in requests {
            let delta = request
                .feeds
                .iter()
                .find(|feed| feed.family == v1::EventFamily::DepthDelta as i32)
                .ok_or_else(|| {
                    PublicAcquisitionError::SupplementInvariant(
                        "book source has no depth delta feed".to_owned(),
                    )
                })?;
            let Some((session_id, _, epoch)) = self.feed_connection(delta)? else {
                continue;
            };
            if rest_seeded(delta) {
                let key = delta.encode_to_vec();
                let chain = self
                    .depth_chains
                    .entry(key.clone())
                    .or_insert_with(|| DepthChain::new(delta.clone(), epoch, now));
                chain.observe_epoch(epoch);
                // A book asks for a fresh snapshot even when the chain has one.
                chain.seed_requested = true;
                if chain.seed_task.is_none() && chain.seed_due(now) {
                    self.start_depth_seed(&key)?;
                    self.demand.acknowledge_book_resync(&request)?;
                }
            } else if newly_connected == Some(session_id) {
                // This connection has yet to deliver its initial native
                // snapshot. Replacing it here would restart bootstrap.
                self.demand.acknowledge_book_resync(&request)?;
            } else if adapter_support(self.venue).book_recovery_resubscribes {
                // The venue sends a snapshot on subscription, so only this
                // book's topic is subscribed again.
                self.resubscribe_feeds(session_id, std::slice::from_ref(delta))
                    .await?;
                self.demand.acknowledge_book_resync(&request)?;
            } else {
                reconnects.entry(session_id).or_default().push(request);
            }
        }
        for (session_id, requests) in reconnects {
            let Some(index) = self
                .sessions
                .iter()
                .position(|session| session.id == session_id)
            else {
                continue;
            };
            let topics = self.sessions[index].topics.iter().cloned().collect();
            self.replace_session(index, topics).await?;
            for request in requests {
                self.demand.acknowledge_book_resync(&request)?;
            }
        }
        Ok(())
    }

    /// End one session and queue its topics on a new one. Its feeds report the
    /// interruption.
    async fn replace_session(
        &mut self,
        index: usize,
        topics: Vec<PhysicalTopic>,
    ) -> Result<(), PublicAcquisitionError> {
        self.replace_session_at(
            index,
            topics,
            Instant::now(),
            v1::FeedGapCause::ConnectionReplaced,
            public_ws_problem("public subscription session is being replaced".to_owned()),
        )
        .await
    }

    async fn replace_session_at(
        &mut self,
        index: usize,
        topics: Vec<PhysicalTopic>,
        not_before: Instant,
        cause: v1::FeedGapCause,
        problem: v1::Problem,
    ) -> Result<(), PublicAcquisitionError> {
        let feeds = self.session_feeds(&self.sessions[index])?;
        let mut session = self.sessions.remove(index);
        for topic in &session.topics {
            self.established_topics.remove(topic);
        }
        session.task.abort();
        let _ = (&mut session.task).await;
        let epoch = self
            .connected_sessions
            .remove(&session.id)
            .map_or(1, |(_, epoch)| epoch);
        session.close(&self.facts, Some(problem.clone()));
        self.report_feed_problem(
            &feeds,
            epoch,
            v1::FeedConnectionState::Reconnecting,
            Some(cause),
            problem,
        )?;
        for topic in topics {
            let class = self.driver.topic_class(&topic)?;
            queue_pending_topic(&mut self.pending_sessions, topic, class, not_before)?;
        }
        Ok(())
    }

    /// Report a problem on feeds of this lane. A depth delta chain it
    /// reaches is no longer proved continuous until a snapshot proves it
    /// again.
    fn report_feed_problem(
        &mut self,
        feeds: &[v1::FeedKey],
        connection_epoch: u64,
        connection_state: v1::FeedConnectionState,
        gap_cause: Option<v1::FeedGapCause>,
        problem: v1::Problem,
    ) -> Result<(), PublicAcquisitionError> {
        let feeds = feeds
            .iter()
            .filter(|feed| {
                (gap_cause.is_none() && connection_state == v1::FeedConnectionState::Connected)
                    || !self.refused_feeds.contains(&feed.encode_to_vec())
            })
            .cloned()
            .collect::<Vec<_>>();
        for feed in &feeds {
            if let Some(chain) = self.depth_chains.get_mut(&feed.encode_to_vec()) {
                chain.lose_continuity();
            }
        }
        self.pipeline.publish_feed_problem(
            &feeds,
            connection_epoch,
            connection_state,
            gap_cause,
            problem,
        )?;
        Ok(())
    }

    /// Subscribe these feeds' topics again on their session, for a venue that
    /// sends a fresh snapshot on subscription. Only these topics are touched;
    /// a session that cannot take the commands is replaced.
    async fn resubscribe_feeds(
        &mut self,
        session_id: u64,
        feeds: &[v1::FeedKey],
    ) -> Result<(), PublicAcquisitionError> {
        let Some(index) = self
            .sessions
            .iter()
            .position(|session| session.id == session_id)
        else {
            return Ok(());
        };
        let mut topics = Vec::new();
        for feed in feeds {
            // A delta feed nobody demands is served through its snapshot feed.
            let mut snapshot = feed.clone();
            snapshot.family = v1::EventFamily::DepthSnapshot as i32;
            if let Some(topic) = self.feed_topic(feed).or_else(|| self.feed_topic(&snapshot)) {
                if self.sessions[index].topics.contains(&topic) && !topics.contains(&topic) {
                    topics.push(topic);
                }
            }
        }
        if topics.is_empty() {
            return Ok(());
        }
        let commands = Arc::clone(&self.sessions[index].commands);
        match commands
            .unsubscribe(&topics)
            .and_then(|()| commands.subscribe(&topics))
            .map_err(PublicAcquisitionError::from)
        {
            Ok(()) => Ok(()),
            Err(
                PublicAcquisitionError::SessionCommandBackpressure
                | PublicAcquisitionError::SessionCommandClosed,
            ) => {
                let topics = self.sessions[index].topics.iter().cloned().collect();
                self.replace_session(index, topics).await
            }
            Err(error) => Err(error),
        }
    }

    async fn apply_command(
        &mut self,
        command: PhysicalTopicCommand,
    ) -> Result<(), PublicAcquisitionError> {
        let now = Instant::now();
        match command {
            PhysicalTopicCommand::Replace { previous, next } => {
                self.established_topics.remove(&previous);
                for pending in &mut self.pending_sessions {
                    pending.topics.retain(|topic| topic != &previous);
                }
                self.pending_sessions
                    .retain(|pending| !pending.topics.is_empty());
                if let Some(index) = self
                    .sessions
                    .iter()
                    .position(|session| session.topics.contains(&previous))
                {
                    let mut topics = self.sessions[index]
                        .topics
                        .iter()
                        .filter(|topic| **topic != previous)
                        .cloned()
                        .collect::<Vec<_>>();
                    topics.push(next);
                    self.replace_session(index, topics).await
                } else {
                    let class = self.driver.topic_class(&next)?;
                    queue_pending_topic(&mut self.pending_sessions, next, class, now)
                }
            }
            PhysicalTopicCommand::Subscribe(topic) => {
                if self
                    .sessions
                    .iter()
                    .any(|session| session.topics.contains(&topic))
                    || self
                        .pending_sessions
                        .iter()
                        .any(|pending| pending.topics.contains(&topic))
                {
                    return Ok(());
                }
                let route = topic.route();
                if !topic_fits_session(route, &[], &topic) {
                    // No session can carry this topic; its feeds fail alone.
                    let feeds = self.driver.feeds_on_topics(&HashSet::from([topic]))?;
                    self.report_feed_problem(
                        &feeds,
                        1,
                        v1::FeedConnectionState::Disconnected,
                        None,
                        public_ws_problem(
                            "public WebSocket topic exceeds the venue session limit".to_owned(),
                        ),
                    )?;
                    return Ok(());
                }
                let class = self.driver.topic_class(&topic)?;
                if let Some(index) = self.sessions.iter().position(|session| {
                    session.route == route
                        && *session.class.borrow() == class
                        && topic_fits_session(
                            route,
                            &session.topics.iter().cloned().collect::<Vec<_>>(),
                            &topic,
                        )
                }) {
                    match self.sessions[index]
                        .commands
                        .subscribe(std::slice::from_ref(&topic))
                        .map_err(PublicAcquisitionError::from)
                    {
                        Ok(()) => {}
                        Err(
                            PublicAcquisitionError::SessionCommandBackpressure
                            | PublicAcquisitionError::SessionCommandClosed,
                        ) => {
                            let mut topics = self.sessions[index]
                                .topics
                                .iter()
                                .cloned()
                                .collect::<Vec<_>>();
                            topics.push(topic);
                            return self.replace_session(index, topics).await;
                        }
                        Err(error) => return Err(error),
                    }
                    self.sessions[index].topics.insert(topic);
                    return Ok(());
                }
                queue_pending_topic(&mut self.pending_sessions, topic, class, now)
            }
            PhysicalTopicCommand::Unsubscribe(topic) => {
                self.established_topics.remove(&topic);
                for pending in &mut self.pending_sessions {
                    pending.topics.retain(|queued| queued != &topic);
                }
                self.pending_sessions
                    .retain(|pending| !pending.topics.is_empty());
                let Some(index) = self
                    .sessions
                    .iter()
                    .position(|session| session.topics.contains(&topic))
                else {
                    return Ok(());
                };
                let remaining = self.sessions[index]
                    .topics
                    .iter()
                    .filter(|existing| **existing != topic)
                    .cloned()
                    .collect::<Vec<_>>();
                if remaining.is_empty() {
                    // Its last feed left demand, so no feed needs a report.
                    let session = self.sessions.remove(index);
                    self.connected_sessions.remove(&session.id);
                    session.close(&self.facts, None);
                    return Ok(());
                }
                match self.sessions[index]
                    .commands
                    .unsubscribe(std::slice::from_ref(&topic))
                    .map_err(PublicAcquisitionError::from)
                {
                    Ok(()) => {
                        self.sessions[index].topics.remove(&topic);
                    }
                    Err(
                        PublicAcquisitionError::SessionCommandBackpressure
                        | PublicAcquisitionError::SessionCommandClosed,
                    ) => {
                        self.sessions[index].topics.remove(&topic);
                        self.replace_session(index, remaining).await?;
                    }
                    Err(error) => return Err(error),
                }
                Ok(())
            }
        }
    }

    /// A venue frame counts once the lane has finished with it: published,
    /// refused, dropped with a replaced session, or, for a control frame,
    /// after every event its session reported for it.
    async fn apply_event(&mut self, event: AcquisitionEvent) -> Result<(), PublicAcquisitionError> {
        let frame = match &event {
            AcquisitionEvent::Frame { route, .. }
            | AcquisitionEvent::ControlHandled { route, .. } => Some(*route),
            _ => None,
        };
        let applied = self.handle_event(event).await;
        if let Some(route) = frame {
            self.pipeline
                .frame_applied(route.venue(), route.market_type());
        }
        applied
    }

    async fn handle_event(
        &mut self,
        event: AcquisitionEvent,
    ) -> Result<(), PublicAcquisitionError> {
        let session_id = match &event {
            AcquisitionEvent::Frame { session_id, .. }
            | AcquisitionEvent::Connected { session_id, .. }
            | AcquisitionEvent::Degraded { session_id, .. }
            | AcquisitionEvent::SubscriptionEstablished { session_id, .. }
            | AcquisitionEvent::Ready { session_id, .. }
            | AcquisitionEvent::ControlHandled { session_id, .. }
            | AcquisitionEvent::SessionExited { session_id, .. } => *session_id,
        };
        // Replacement already published the old session's discontinuity. Its
        // queued suffix must not restore an obsolete connection.
        if self.session(session_id).is_none() {
            return Ok(());
        }
        match event {
            AcquisitionEvent::Frame {
                session_id,
                route,
                connection_epoch,
                receive_timestamp,
                payload,
            } => {
                let (drafts, broken) = match self.pipeline.decode_frame(
                    route.venue(),
                    route.market_type(),
                    connection_epoch,
                    &receive_timestamp,
                    &payload,
                ) {
                    Ok(decoded) => decoded,
                    Err(PublicFramePipelineError::Decode(error)) => {
                        return self
                            .refuse_frame(
                                session_id,
                                route,
                                connection_epoch,
                                &receive_timestamp,
                                &payload,
                                &error,
                            )
                            .await;
                    }
                    Err(error) => return Err(error.into()),
                };
                // Only a demanded delta feed reports its break; a broken ladder
                // still needs its topic subscribed again for its snapshots.
                let active = if broken.is_empty() {
                    Vec::new()
                } else {
                    self.subscriptions.active_subscriptions()?
                };
                let (tracked, untracked): (Vec<_>, Vec<_>) =
                    broken.into_iter().partition(|feed| active.contains(feed));
                let mut broken =
                    self.process_decoded_events(session_id, connection_epoch, drafts, &tracked)?;
                broken.extend(untracked);
                // A venue that sends a snapshot only on subscription gets that
                // one topic subscribed again, not a new session.
                if !broken.is_empty() && adapter_support(route.venue()).book_recovery_resubscribes {
                    self.resubscribe_feeds(session_id, &broken).await?;
                }
                Ok(())
            }
            AcquisitionEvent::Connected {
                session_id,
                route,
                connection_epoch,
            } => {
                self.session_exits = 0;
                self.accelerate_authenticated_transport_probe(route);
                self.observe_route_epoch(route, connection_epoch);
                self.set_session_fact(
                    session_id,
                    connection_epoch,
                    v1::PublicSessionState::Connected,
                    None,
                );
                self.connected_sessions
                    .insert(session_id, (route, connection_epoch));
                self.reconcile_book_resyncs(Some(session_id)).await
            }
            AcquisitionEvent::Degraded {
                session_id,
                route,
                connection_epoch,
                kind,
                detail,
            } => {
                self.observe_route_epoch(route, connection_epoch);
                let session_feeds = self.feeds_for_session(session_id)?;
                let mut gap_cause = Some(v1::FeedGapCause::NetworkInterruption);
                let (feeds, connection_state) = match kind {
                    AcquisitionDegradation::SubscriptionRefused { ref topics }
                    | AcquisitionDegradation::SubscriptionTimedOut { ref topics } => {
                        let named = session_feeds
                            .iter()
                            .filter(|feed| {
                                self.feed_topic(feed)
                                    .is_some_and(|topic| topics.contains(&topic.subscription_id()))
                            })
                            .cloned()
                            .collect::<Vec<_>>();
                        if matches!(kind, AcquisitionDegradation::SubscriptionRefused { .. })
                            && !named.is_empty()
                        {
                            gap_cause = None;
                            for feed in &named {
                                let key = feed.encode_to_vec();
                                self.refused_feeds.insert(key.clone());
                            }
                        }
                        (
                            if named.is_empty() {
                                session_feeds
                            } else {
                                named
                            },
                            v1::FeedConnectionState::Connected,
                        )
                    }
                    AcquisitionDegradation::RateLimited
                    | AcquisitionDegradation::ConnectionEnded => {
                        self.connected_sessions.remove(&session_id);
                        (session_feeds, v1::FeedConnectionState::Reconnecting)
                    }
                };
                let session_state = if connection_state == v1::FeedConnectionState::Connected {
                    v1::PublicSessionState::Connected
                } else {
                    v1::PublicSessionState::Reconnecting
                };
                self.set_session_fact(
                    session_id,
                    connection_epoch,
                    session_state,
                    Some(public_ws_problem(detail.clone())),
                );
                self.report_feed_problem(
                    &feeds,
                    connection_epoch,
                    connection_state,
                    gap_cause,
                    public_ws_problem(detail),
                )?;
                Ok(())
            }
            AcquisitionEvent::SubscriptionEstablished {
                session_id,
                route,
                connection_epoch,
                topics,
                attributed,
            } => {
                self.observe_route_epoch(route, connection_epoch);
                self.establish_topics(session_id, connection_epoch, topics, attributed)
            }
            AcquisitionEvent::Ready {
                session_id,
                route,
                connection_epoch,
            } => {
                self.observe_route_epoch(route, connection_epoch);
                self.set_session_fact(
                    session_id,
                    connection_epoch,
                    v1::PublicSessionState::Connected,
                    None,
                );
                Ok(())
            }
            AcquisitionEvent::ControlHandled { .. } => Ok(()),
            AcquisitionEvent::SessionExited {
                session_id,
                route,
                connection_epoch,
                detail,
            } => {
                tracing::warn!(
                    venue = route.venue().as_str_name(),
                    market_type = route.market_type().as_str_name(),
                    session_id,
                    detail,
                    "EXI public WebSocket session exited; starting it again"
                );
                self.observe_route_epoch(route, connection_epoch);
                self.connected_sessions.remove(&session_id);
                let feeds = self.feeds_for_session(session_id)?;
                self.report_feed_problem(
                    &feeds,
                    connection_epoch,
                    v1::FeedConnectionState::Reconnecting,
                    Some(v1::FeedGapCause::NetworkInterruption),
                    public_ws_problem(detail.clone()),
                )?;
                let index = self
                    .sessions
                    .iter()
                    .position(|session| session.id == session_id)
                    .expect("event session is present");
                let session = self.sessions.remove(index);
                let pending_topics = session.topics.iter().cloned().collect::<Vec<_>>();
                session.close(&self.facts, Some(public_ws_problem(detail)));
                self.session_exits = self.session_exits.saturating_add(1);
                let not_before = Instant::now() + session_restart_delay(self.session_exits);
                for topic in pending_topics {
                    self.established_topics.remove(&topic);
                    let class = self.driver.topic_class(&topic)?;
                    queue_pending_topic(&mut self.pending_sessions, topic, class, not_before)?;
                }
                Ok(())
            }
        }
    }

    fn establish_topics(
        &mut self,
        session_id: u64,
        connection_epoch: u64,
        topics: Vec<String>,
        attributed: bool,
    ) -> Result<(), PublicAcquisitionError> {
        let feeds = self.feeds_for_session(session_id)?;
        let feeds = feeds
            .into_iter()
            .filter_map(|feed| {
                let topic = self.feed_topic(&feed)?;
                topics
                    .contains(&topic.subscription_id())
                    .then_some((feed, topic))
            })
            .collect::<Vec<_>>();
        for (feed, topic) in feeds {
            self.establish_feed(session_id, connection_epoch, &feed, &topic, attributed)?;
        }
        Ok(())
    }

    fn establish_feed(
        &mut self,
        session_id: u64,
        connection_epoch: u64,
        feed: &v1::FeedKey,
        topic: &PhysicalTopic,
        attributed: bool,
    ) -> Result<(), PublicAcquisitionError> {
        let key = feed.encode_to_vec();
        let was_refused = if attributed {
            self.refused_feeds.remove(&key)
        } else {
            if self.refused_feeds.contains(&key) {
                return Ok(());
            }
            false
        };
        let established = self.established_topics.entry(topic.clone()).or_default();
        let previous = established.get(&key);
        if previous == Some(&(session_id, connection_epoch)) && !was_refused {
            return Ok(());
        }
        self.pipeline.publish_feed_connected(
            std::slice::from_ref(feed),
            connection_epoch,
            previous.is_some() || was_refused,
            public_ws_problem("upstream connection was replaced".to_owned()),
        )?;
        if self
            .depth_chains
            .get(&key)
            .is_some_and(|chain| !chain.gap_open)
        {
            self.pipeline
                .publish_feed_recovered(feed, connection_epoch)?;
        }
        established.insert(key, (session_id, connection_epoch));
        Ok(())
    }

    /// Charge a refused frame to the feeds it names, or to its session when
    /// its envelope names none. A venue whose book is recovered only by a new
    /// subscription reconnects that session.
    async fn refuse_frame(
        &mut self,
        session_id: u64,
        route: PublicWsRoute,
        connection_epoch: u64,
        receive_timestamp: &v1::Timestamp,
        payload: &[u8],
        error: &VenueDecodeError,
    ) -> Result<(), PublicAcquisitionError> {
        if let Some(suppressed) = self
            .pipeline
            .admit_refusal_log(route.venue(), route.market_type())
        {
            tracing::warn!(
                target: "exi_gateway::acquisition",
                venue = route.venue().as_str_name(),
                market_type = route.market_type().as_str_name(),
                connection_epoch,
                suppressed,
                reason = error.refusal_reason().label(),
                detail = %error,
                "EXI refused a venue frame"
            );
        }
        if let VenueDecodeError::CatalogSubscriptionMissing(subscription) = error {
            // Only an admitted topic contradicts this catalog. An unsolicited
            // product cannot trigger REST work or interrupt other sessions.
            if let Some(index) = self.sessions.iter().position(|session| {
                session.id == session_id
                    && session
                        .topics
                        .iter()
                        .any(|topic| topic.subscription_id() == *subscription)
            }) {
                let now = Instant::now();
                let next = self
                    .next_live_catalog_read
                    .entry(route.market_type())
                    .or_insert(now);
                let not_before = if *next <= now {
                    self.catalog_refresh.request(&v1::CatalogScope {
                        venue: route.venue() as i32,
                        market_type: route.market_type() as i32,
                    });
                    *next = now + crate::catalog::CATALOG_RECHECK_INTERVAL;
                    now + SESSION_RESTART_FLOOR
                } else {
                    now + CATALOG_MISS_RESTART_DELAY
                };
                // A refresh cannot replace a missed snapshot or delta.
                // Discard the session suffix and subscribe in a new epoch.
                let topics = self.sessions[index].topics.iter().cloned().collect();
                return self
                    .replace_session_at(
                        index,
                        topics,
                        not_before,
                        v1::FeedGapCause::DecoderRejection,
                        public_ws_problem(error.to_string()),
                    )
                    .await;
            }
        }
        let subjects = self.pipeline.refused_frame_subjects(
            route.venue(),
            route.market_type(),
            connection_epoch,
            receive_timestamp,
            payload,
        )?;
        let session_feeds = self.feeds_for_session(session_id)?;
        let named = session_feeds
            .iter()
            .filter(|feed| subjects.iter().any(|subject| names_feed(subject, feed)))
            .cloned()
            .collect::<Vec<_>>();
        let feeds = if named.is_empty() {
            session_feeds
        } else {
            named.clone()
        };
        self.report_feed_problem(
            &feeds,
            connection_epoch,
            v1::FeedConnectionState::Connected,
            Some(v1::FeedGapCause::DecoderRejection),
            public_ws_problem(error.to_string()),
        )?;
        let recover_book = adapter_support(route.venue()).book_recovery_resubscribes
            && matches!(
                error,
                VenueDecodeError::IntegrityCheckFailed { .. }
                    | VenueDecodeError::InvalidSourceSequence
                    | VenueDecodeError::BookIntegrity(_)
            );
        if !recover_book {
            return Ok(());
        }
        // A refused snapshot of named books is recovered by subscribing those
        // topics again; only a frame that names nothing reconnects its session.
        if !named.is_empty() {
            return self.resubscribe_feeds(session_id, &named).await;
        }
        let Some(index) = self
            .sessions
            .iter()
            .position(|session| session.id == session_id)
        else {
            return Ok(());
        };
        match self.sessions[index]
            .commands
            .reconnect()
            .map_err(PublicAcquisitionError::from)
        {
            Ok(()) => Ok(()),
            Err(
                PublicAcquisitionError::SessionCommandBackpressure
                | PublicAcquisitionError::SessionCommandClosed,
            ) => {
                let topics = self.sessions[index].topics.iter().cloned().collect();
                self.replace_session(index, topics).await
            }
            Err(error) => Err(error),
        }
    }

    fn accelerate_authenticated_transport_probe(&self, route: PublicWsRoute) {
        let Some(venue) = self
            .config
            .venues
            .iter()
            .find(|venue| venue.venue == route.venue())
        else {
            return;
        };
        let url = match route.market_type() {
            v1::MarketType::Futures => &venue.endpoints().futures_rest,
            v1::MarketType::Spot | v1::MarketType::Unspecified => &venue.endpoints().spot_rest,
        };
        let Ok(origin) = crate::RestOrigin::from_url(url) else {
            return;
        };
        if let Err(error) = self
            .supplement
            .rest_authority()
            .accelerate_authenticated_transport_probe(&origin)
        {
            tracing::warn!(%error, origin = origin.as_str(), "failed to accelerate authenticated transport probe");
        }
    }

    /// Relay decoded events in venue order. A depth delta whose chain broke,
    /// by its sequences or by a check the decoder made, is reported as a
    /// source gap before it is relayed. Data establishes its topic before any
    /// event is published. Returns the delta feeds whose chain broke.
    fn process_decoded_events(
        &mut self,
        session_id: u64,
        connection_epoch: u64,
        drafts: Vec<UnsequencedMarketEvent>,
        decoder_broken: &[v1::FeedKey],
    ) -> Result<Vec<v1::FeedKey>, PublicAcquisitionError> {
        for draft in &drafts {
            let feed = draft
                .contract()
                .feed_key
                .as_ref()
                .expect("decoded public event always has a validated feed key");
            let instrument = feed
                .instrument
                .as_ref()
                .expect("validated feed key has an instrument");
            // A native snapshot on the delta's stream proves the same topic,
            // even when only the delta was demanded. An independent snapshot
            // stream proves only its own topic.
            let topic = self.feed_topic(feed).or_else(|| {
                if feed.family == v1::EventFamily::DepthSnapshot as i32
                    && !snapshots_on_own_stream(instrument)
                {
                    let mut delta = feed.clone();
                    delta.family = v1::EventFamily::DepthDelta as i32;
                    self.feed_topic(&delta)
                } else {
                    None
                }
            });
            if let Some(topic) = topic {
                let key = feed.encode_to_vec();
                let established = self.established_topics.get(&topic);
                if established.and_then(|feeds| feeds.get(&key))
                    != Some(&(session_id, connection_epoch))
                    || established.is_some_and(|feeds| {
                        feeds.keys().any(|key| self.refused_feeds.contains(key))
                    })
                {
                    self.establish_topics(
                        session_id,
                        connection_epoch,
                        vec![topic.subscription_id()],
                        true,
                    )?;
                    self.establish_feed(session_id, connection_epoch, feed, &topic, true)?;
                }
            }
        }
        let now = Instant::now();
        let mut broken = Vec::new();
        for feed_key in decoder_broken {
            if self.refused_feeds.contains(&feed_key.encode_to_vec()) {
                continue;
            }
            let chain = self
                .depth_chains
                .entry(feed_key.encode_to_vec())
                .or_insert_with(|| DepthChain::new(feed_key.clone(), connection_epoch, now));
            chain.observe_epoch(connection_epoch);
            chain.lose_continuity();
            self.pipeline.publish_source_gap(
                feed_key,
                connection_epoch,
                depth_chain_problem(
                    "the venue's book check failed; the venue's deltas are still relayed"
                        .to_owned(),
                ),
            )?;
            broken.push(feed_key.clone());
        }
        for draft in drafts {
            let feed_key = draft
                .contract()
                .feed_key
                .as_ref()
                .expect("decoded public event always has a validated feed key")
                .clone();
            let instrument = feed_key
                .instrument
                .as_ref()
                .expect("validated feed key has an instrument");
            match v1::EventFamily::try_from(feed_key.family) {
                Ok(v1::EventFamily::DepthDelta) => {
                    let key = feed_key.encode_to_vec();
                    let chain = self.depth_chains.entry(key.clone()).or_insert_with(|| {
                        DepthChain::new(feed_key.clone(), connection_epoch, now)
                    });
                    chain.observe_epoch(connection_epoch);
                    let event = draft.contract();
                    let stale = stale_delta(
                        chain.last_source_sequence,
                        chain.last_delta_source_sequence.is_none(),
                        instrument,
                        event,
                    );
                    let broke = !stale
                        && !decoder_broken.contains(&feed_key)
                        && !declared_sequence_reset(
                            chain.last_source_sequence,
                            chain.last_delta_source_sequence,
                            instrument,
                            event,
                        )
                        && source_sequence_broke(
                            chain.last_source_sequence,
                            chain.last_delta_source_sequence,
                            instrument,
                            event,
                        );
                    let problem = broke.then(|| {
                        depth_chain_problem(format!(
                            "last source sequence {:?}; delta previous {:?}, first {:?}, last {:?}",
                            chain
                                .last_delta_source_sequence
                                .or(chain.last_source_sequence),
                            event.source_sequence_previous,
                            event.source_sequence_first,
                            event.source_sequence_last
                        ))
                    });
                    if !stale {
                        chain.last_source_sequence = event.source_sequence_last;
                        chain.last_delta_source_sequence = event.source_sequence_last;
                    }
                    if let Some(problem) = problem {
                        chain.lose_continuity();
                        self.pipeline
                            .publish_source_gap(&feed_key, connection_epoch, problem)?;
                        broken.push(feed_key.clone());
                    }
                    chain.observe_relayed_delta(event);
                    if !relay(&self.pipeline, draft, &feed_key, connection_epoch)? {
                        // A delta the stream lost leaves the chain unproved.
                        if let Some(chain) = self.depth_chains.get_mut(&key) {
                            chain.lose_continuity();
                        }
                    }
                    if self
                        .depth_chains
                        .get(&key)
                        .is_some_and(|chain| chain.seed_due(now))
                        && rest_seeded(&feed_key)
                    {
                        self.start_depth_seed(&key)?;
                    }
                }
                Ok(v1::EventFamily::DepthSnapshot) if anchors_delta_chain(&feed_key) => {
                    let snapshot_sequence = draft.contract().source_sequence_last;
                    let own_stream = snapshots_on_own_stream(instrument);
                    if !relay(&self.pipeline, draft, &feed_key, connection_epoch)? {
                        continue;
                    }
                    // The venue's own snapshot anchors the delta chain it
                    // opens on this connection.
                    let mut delta = feed_key;
                    delta.family = v1::EventFamily::DepthDelta as i32;
                    if self.refused_feeds.contains(&delta.encode_to_vec()) {
                        continue;
                    }
                    let chain = self
                        .depth_chains
                        .entry(delta.encode_to_vec())
                        .or_insert_with(|| DepthChain::new(delta.clone(), connection_epoch, now));
                    chain.observe_epoch(connection_epoch);
                    // A snapshot from a stream of its own is in no order with
                    // the deltas; a continuous chain is proved by its deltas.
                    if own_stream && !chain.gap_open {
                        continue;
                    }
                    chain.last_source_sequence = snapshot_sequence;
                    chain.last_delta_source_sequence = None;
                    if chain.gap_open {
                        chain.gap_open = false;
                        self.pipeline
                            .publish_feed_recovered(&delta, connection_epoch)?;
                    }
                }
                _ => {
                    relay(&self.pipeline, draft, &feed_key, connection_epoch)?;
                }
            }
        }
        Ok(broken)
    }

    /// Read a REST snapshot for one delta chain. The read is published on the
    /// paired snapshot feed; the chain's deltas keep flowing meanwhile.
    fn start_depth_seed(&mut self, key: &[u8]) -> Result<(), PublicAcquisitionError> {
        let Some(chain) = self.depth_chains.get_mut(key) else {
            return Ok(());
        };
        if chain.seed_task.is_some() {
            return Ok(());
        }
        chain.seed_attempts = chain.seed_attempts.saturating_add(1);
        chain.next_seed_at = Instant::now() + depth_seed_retry_delay(chain.seed_attempts, key);
        let supplement = Arc::clone(&self.supplement);
        let feed_key = chain.feed_key.clone();
        let connection_epoch = chain.connection_epoch;
        let losses = chain.losses;
        let key = key.to_vec();
        chain.seed_task = Some(self.depth_seed_tasks.spawn(async move {
            let outcome = supplement.seed_depth(&feed_key, connection_epoch).await;
            DepthSeedCompletion {
                key,
                connection_epoch,
                losses,
                outcome,
            }
        }));
        Ok(())
    }

    fn start_due_depth_seeds(&mut self) -> Result<(), PublicAcquisitionError> {
        let now = Instant::now();
        let mut due = Vec::new();
        for (key, chain) in &self.depth_chains {
            if chain.seed_due(now)
                && rest_seeded(&chain.feed_key)
                && self.feed_connection(&chain.feed_key)?.is_some()
            {
                due.push(key.clone());
            }
        }
        for key in due {
            self.start_depth_seed(&key)?;
        }
        Ok(())
    }

    fn apply_depth_seed(
        &mut self,
        result: Result<(TokioTaskId, DepthSeedCompletion), tokio::task::JoinError>,
    ) -> Result<(), PublicAcquisitionError> {
        let (task_id, completion) = match result {
            Ok(completion) => completion,
            Err(error) if error.is_cancelled() => return Ok(()),
            Err(error) => {
                // A read that panicked fails that read; its chain retries.
                if let Some(chain) = self
                    .depth_chains
                    .values_mut()
                    .find(|chain| chain.seed_task.as_ref().map(AbortHandle::id) == Some(error.id()))
                {
                    tracing::error!(feed_key = ?chain.feed_key, %error, "EXI depth snapshot read failed");
                    chain.seed_task = None;
                }
                return Ok(());
            }
        };
        let Some(chain) = self.depth_chains.get_mut(&completion.key) else {
            return Ok(());
        };
        if chain.seed_task.as_ref().map(AbortHandle::id) != Some(task_id) {
            return Ok(());
        }
        chain.seed_task = None;
        let snapshot_sequence = completion
            .outcome
            .map_err(PublicAcquisitionError::Supplement)?;
        let Some(snapshot_sequence) = snapshot_sequence else {
            // A failed read is reported on the snapshot feed and retried.
            return Ok(());
        };
        if chain.connection_epoch != completion.connection_epoch {
            return Ok(());
        }
        chain.seed_requested = false;
        if !chain.gap_open {
            chain.seed_attempts = 0;
            return Ok(());
        }
        // The snapshot proves the chain only when the deltas relayed since the
        // latest loss continue it: no loss since the read began, and the
        // snapshot reaches the first of those deltas.
        let proved = chain.losses == completion.losses
            && chain.recovery_from.is_some_and(|first| {
                snapshot_sequence
                    .checked_add(1)
                    .is_some_and(|next| next >= first)
            });
        if !proved {
            tracing::info!(
                feed_key = ?chain.feed_key,
                snapshot_sequence,
                first_delta_sequence = ?chain.recovery_from,
                "EXI depth snapshot does not reach the chain's deltas; reading again"
            );
            return Ok(());
        }
        chain.gap_open = false;
        chain.seed_attempts = 0;
        let feed_key = chain.feed_key.clone();
        self.pipeline
            .publish_feed_recovered(&feed_key, completion.connection_epoch)?;
        Ok(())
    }

    /// Record a session's new transport fact and publish it when it changed.
    fn set_session_fact(
        &mut self,
        session_id: u64,
        connection_epoch: u64,
        state: v1::PublicSessionState,
        problem: Option<v1::Problem>,
    ) {
        let Some(session) = self
            .sessions
            .iter_mut()
            .find(|session| session.id == session_id)
        else {
            return;
        };
        if session.connection_epoch == connection_epoch
            && session.state == state
            && session.problem == problem
        {
            return;
        }
        session.connection_epoch = connection_epoch;
        session.state = state;
        session.problem = problem;
        session.publish(&self.facts);
    }

    fn observe_route_epoch(&mut self, route: PublicWsRoute, connection_epoch: u64) {
        if let Some((_, epoch)) = self
            .route_epochs
            .iter_mut()
            .find(|(candidate, _)| *candidate == route)
        {
            *epoch = (*epoch).max(connection_epoch);
        } else {
            self.route_epochs.push((route, connection_epoch));
        }
    }

    fn next_route_epoch(&self, route: PublicWsRoute) -> Result<u64, PublicAcquisitionError> {
        self.route_epochs
            .iter()
            .find(|(candidate, _)| *candidate == route)
            .map_or(Ok(1), |(_, epoch)| {
                epoch.checked_add(1).ok_or_else(|| {
                    PublicAcquisitionError::SessionConfig(
                        "public WebSocket connection epoch exhausted".to_owned(),
                    )
                })
            })
    }

    fn session(&self, session_id: u64) -> Option<&SessionHandle> {
        self.sessions
            .iter()
            .find(|session| session.id == session_id)
    }

    fn session_feeds(
        &self,
        session: &SessionHandle,
    ) -> Result<Vec<v1::FeedKey>, VenueSubscriptionDriverError> {
        self.driver.feeds_on_topics(&session.topics)
    }

    fn feeds_for_session(
        &self,
        session_id: u64,
    ) -> Result<Vec<v1::FeedKey>, VenueSubscriptionDriverError> {
        match self.session(session_id) {
            Some(session) => self.session_feeds(session),
            None => Ok(Vec::new()),
        }
    }

    /// The topic that serves this feed.
    fn feed_topic(&self, feed: &v1::FeedKey) -> Option<PhysicalTopic> {
        let state = self.driver.state.lock().ok()?;
        state
            .logical_feeds
            .get(&feed.encode_to_vec())?
            .physical_topic
            .clone()
    }

    /// Start the first pending session whose restart delay has passed. A
    /// session the venue adapter cannot build fails its own feeds.
    fn spawn_due_session(&mut self) -> Result<(), PublicAcquisitionError> {
        let now = Instant::now();
        let Some(index) = self
            .pending_sessions
            .iter()
            .position(|pending| pending.not_before <= now)
        else {
            return Ok(());
        };
        let pending = self
            .pending_sessions
            .remove(index)
            .expect("found pending session is present");
        let topics = pending.topics.iter().cloned().collect::<HashSet<_>>();
        match self.spawn_session(pending.route, pending.topics) {
            Ok(()) => Ok(()),
            Err(
                error @ (PublicAcquisitionError::SessionConfig(_)
                | PublicAcquisitionError::VenueEndpointMissing),
            ) => {
                let feeds = self.driver.feeds_on_topics(&topics)?;
                tracing::error!(
                    venue = self.venue.as_str_name(),
                    feed_count = feeds.len(),
                    %error,
                    "EXI cannot start a public WebSocket session"
                );
                self.report_feed_problem(
                    &feeds,
                    1,
                    v1::FeedConnectionState::Disconnected,
                    None,
                    public_ws_problem(error.to_string()),
                )?;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn spawn_session(
        &mut self,
        route: PublicWsRoute,
        topics: Vec<PhysicalTopic>,
    ) -> Result<(), PublicAcquisitionError> {
        if topics.is_empty() {
            return Ok(());
        }
        let trading_topics = self.driver.trading_topics()?;
        let (class, session_class) = watch::channel(session_class(&topics, &trading_topics));
        let session_id = self.next_session_id;
        self.next_session_id = self.next_session_id.checked_add(1).ok_or_else(|| {
            PublicAcquisitionError::SessionConfig(
                "public WebSocket session identity exhausted".to_owned(),
            )
        })?;
        let first_connection_epoch = self.next_route_epoch(route)?;
        self.observe_route_epoch(route, first_connection_epoch);
        tracing::info!(
            session_id,
            venue = ?route.venue(),
            market_type = ?route.market_type(),
            topic_count = topics.len(),
            "EXI public WebSocket session spawning"
        );
        let venue = self
            .config
            .venues
            .iter()
            .find(|venue| venue.venue == route.venue())
            .ok_or(PublicAcquisitionError::VenueEndpointMissing)?;
        let event_sender = self.event_sender.following(session_class);
        let owned_topics = topics.iter().cloned().collect();
        let PublicSession {
            commands,
            run,
            events,
        } = venue_registry::venue(route.venue())
            .ok_or(PublicAcquisitionError::VenueEndpointMissing)?
            .session(
                venue,
                self.supplement.rest_authority(),
                session_id,
                route,
                topics,
                first_connection_epoch,
            )?;
        let task = spawn_public_session(
            session_id,
            route,
            first_connection_epoch,
            run,
            events,
            event_sender,
        );
        let session = SessionHandle {
            id: session_id,
            route,
            class,
            topics: owned_topics,
            commands,
            task,
            connection_epoch: first_connection_epoch,
            state: v1::PublicSessionState::Connecting,
            problem: None,
        };
        session.publish(&self.facts);
        self.sessions.push(session);
        Ok(())
    }
}

/// Publish one decoded event. An event EXI cannot publish is charged to its
/// feed; only a shared dependency's failure leaves the lane.
fn relay(
    pipeline: &PublicFramePipeline,
    draft: UnsequencedMarketEvent,
    feed_key: &v1::FeedKey,
    connection_epoch: u64,
) -> Result<bool, PublicAcquisitionError> {
    match pipeline.publish_decoded(vec![draft]) {
        Ok(()) => Ok(true),
        Err(error) if error.is_shared_dependency_failure() => Err(error.into()),
        Err(error) => {
            refuse_event(pipeline, feed_key, connection_epoch, &error)?;
            Ok(false)
        }
    }
}

fn refuse_event(
    pipeline: &PublicFramePipeline,
    feed_key: &v1::FeedKey,
    connection_epoch: u64,
    error: &PublicFramePipelineError,
) -> Result<(), PublicAcquisitionError> {
    if let Some(suppressed) = REFUSED_EVENT_LOG.admit() {
        tracing::warn!(feed_key = ?feed_key, suppressed, %error, "EXI refused a decoded event");
    }
    pipeline.publish_feed_problem(
        std::slice::from_ref(feed_key),
        connection_epoch,
        v1::FeedConnectionState::Connected,
        Some(v1::FeedGapCause::DecoderRejection),
        public_ws_problem(error.to_string()),
    )?;
    Ok(())
}

/// A session is trading while any of its topics serves a trading feed.
fn session_class<'a>(
    topics: impl IntoIterator<Item = &'a PhysicalTopic>,
    trading_topics: &HashSet<PhysicalTopic>,
) -> DemandClass {
    if topics
        .into_iter()
        .any(|topic| trading_topics.contains(topic))
    {
        DemandClass::Trading
    } else {
        DemandClass::Ordinary
    }
}

/// Whether this delta product starts from a REST snapshot rather than the
/// venue's own WebSocket snapshot.
fn rest_seeded(delta_feed: &v1::FeedKey) -> bool {
    paired_depth_acquisition(delta_feed, v1::EventFamily::DepthSnapshot)
        == Some(DepthAcquisition::RestSeed)
}

/// Whether this WebSocket snapshot opens the delta chain of its own depth
/// product. A partial-book snapshot with no delta product of its depth anchors
/// nothing.
fn anchors_delta_chain(snapshot_feed: &v1::FeedKey) -> bool {
    paired_depth_acquisition(snapshot_feed, v1::EventFamily::DepthSnapshot)
        == Some(DepthAcquisition::WebSocket)
        && paired_depth_acquisition(snapshot_feed, v1::EventFamily::DepthDelta).is_some()
}

/// How the product of `feed`'s depth publishes `family`, or `None` when the
/// venue does not publish it.
fn paired_depth_acquisition(
    feed: &v1::FeedKey,
    family: v1::EventFamily,
) -> Option<DepthAcquisition> {
    let mut paired = feed.clone();
    paired.family = family as i32;
    validated_feed_scope(&paired)
        .ok()
        .and_then(|admission| admission.transport_parameters().depth_acquisition())
}

/// Whether a refused frame's envelope names this feed.
fn names_feed(subject: &FrameSubject, feed: &v1::FeedKey) -> bool {
    feed.family == subject.family as i32
        && feed
            .instrument
            .as_ref()
            .is_some_and(|instrument| instrument.venue_symbol == subject.venue_symbol)
}

/// Retry delay after a depth snapshot read: the fast interval for the first
/// attempts, then a slow floor doubling to a ceiling, with a deterministic
/// per-feed jitter so failing feeds do not retry together.
fn depth_seed_retry_delay(attempts: u32, key: &[u8]) -> Duration {
    if attempts < DEPTH_SEED_FAST_ATTEMPTS {
        return DEPTH_SEED_RETRY_INTERVAL;
    }
    let shift = (attempts - DEPTH_SEED_FAST_ATTEMPTS).min(5);
    let backoff = DEPTH_SEED_RETRY_FLOOR
        .saturating_mul(1_u32 << shift)
        .min(DEPTH_SEED_RETRY_CEILING);
    (backoff + feed_jitter(key, DEPTH_SEED_RETRY_FLOOR)).min(DEPTH_SEED_RETRY_CEILING)
}

/// Deterministic per-feed offset inside `window`, derived from the feed key.
/// FNV-1a is stable across processes and Rust releases.
fn feed_jitter(key: &[u8], window: Duration) -> Duration {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in key {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let window_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX);
    Duration::from_millis(hash % window_ms.max(1))
}

fn session_restart_delay(exits: u32) -> Duration {
    let shift = exits.saturating_sub(1).min(6);
    SESSION_RESTART_FLOOR
        .saturating_mul(1_u32 << shift)
        .min(SESSION_RESTART_CEILING)
}

/// Floor between two restarts of one venue lane. A lane that keeps failing
/// never blocks another lane's frames.
const LANE_RESTART_FLOOR: Duration = Duration::from_secs(1);
/// How long the worker waits for every lane to run its own teardown after
/// shutdown before aborting the stragglers. Shutdown already signalled the
/// lanes, so this is only the interval that lets their cleanup finish. It stays
/// under the supervisor's five-second worker grace.
const LANE_SHUTDOWN_GRACE: Duration = Duration::from_secs(4);

pub struct SupervisedPublicAcquisition {
    lanes: Vec<SupervisedLane>,
}

#[derive(Clone)]
struct SupervisedLane {
    venue: v1::ExiVenue,
    lane: Arc<AsyncMutex<VenueAcquisitionLane>>,
}

impl SupervisedPublicAcquisition {
    #[must_use]
    pub fn new(lanes: Vec<VenueAcquisitionLane>) -> Self {
        Self {
            lanes: lanes
                .into_iter()
                .map(|lane| SupervisedLane {
                    venue: lane.venue,
                    lane: Arc::new(AsyncMutex::new(lane)),
                })
                .collect(),
        }
    }
}

impl SupervisedWorker for SupervisedPublicAcquisition {
    fn run(&self, mut shutdown: watch::Receiver<bool>) -> WorkerFuture {
        let lanes = self.lanes.clone();
        Box::pin(async move {
            if *shutdown.borrow() {
                return Ok(());
            }
            let (stop_lanes, lane_shutdown) = watch::channel(false);
            let mut tasks = JoinSet::new();
            let mut task_lanes = HashMap::new();
            for lane in lanes {
                let handle = tasks.spawn(supervise_venue_lane(
                    lane.clone(),
                    lane_shutdown.clone(),
                    Duration::ZERO,
                ));
                task_lanes.insert(handle.id(), lane);
            }
            let failure = loop {
                tokio::select! {
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            break None;
                        }
                    }
                    joined = tasks.join_next_with_id(), if !tasks.is_empty() => {
                        match joined {
                            Some(Ok((_, Err(error)))) => break Some(format!("shared acquisition dependency failed: {error}")),
                            Some(Ok((_, Ok(())))) => break Some("acquisition lane exited before shutdown".to_owned()),
                            Some(Err(error)) => {
                                // A lane whose task failed outside its own
                                // boundary is that lane's failure alone.
                                let Some(lane) = task_lanes.remove(&error.id()) else {
                                    break Some(format!("acquisition lane task failed: {error}"));
                                };
                                tracing::warn!(
                                    venue = lane.venue.as_str_name(),
                                    %error,
                                    "EXI venue acquisition lane task failed; restarting this venue alone"
                                );
                                let handle = tasks.spawn(supervise_venue_lane(
                                    lane.clone(),
                                    lane_shutdown.clone(),
                                    LANE_RESTART_FLOOR,
                                ));
                                task_lanes.insert(handle.id(), lane);
                            }
                            None => break None,
                        }
                    }
                }
            };
            stop_lanes.send_replace(true);
            // Let every lane run its own teardown (abort sessions, stop its
            // supplement worker, drain its seed task set)
            // before aborting whatever is left.
            let grace = tokio::time::sleep(LANE_SHUTDOWN_GRACE);
            tokio::pin!(grace);
            while !tasks.is_empty() {
                tokio::select! {
                    () = &mut grace => break,
                    _ = tasks.join_next() => {}
                }
            }
            tasks.shutdown().await;
            match failure {
                Some(detail) => Err(WorkerFailure::Retryable(detail)),
                None => Ok(()),
            }
        })
    }
}

/// Run one venue's lane, restarting only that lane when it fails. No other
/// venue is touched.
async fn supervise_venue_lane(
    lane: SupervisedLane,
    mut shutdown: watch::Receiver<bool>,
    initial_delay: Duration,
) -> Result<(), PublicAcquisitionError> {
    if !initial_delay.is_zero() {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
            }
            () = tokio::time::sleep(initial_delay) => {}
        }
    }
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        let result = {
            let mut runtime = lane.lane.lock().await;
            runtime.run(shutdown.clone()).await
        };
        match result {
            Ok(()) => return Ok(()),
            Err(error) => {
                if error.is_shared_dependency_failure() {
                    return Err(error);
                }
                tracing::warn!(
                    venue = lane.venue.as_str_name(),
                    error = %error,
                    "EXI venue acquisition lane failed; restarting this venue alone"
                );
                tokio::select! {
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            return Ok(());
                        }
                    }
                    () = tokio::time::sleep(LANE_RESTART_FLOOR) => {}
                }
            }
        }
    }
}

fn topic_fits_session(
    route: PublicWsRoute,
    topics: &[PhysicalTopic],
    topic: &PhysicalTopic,
) -> bool {
    venue_registry::declaration(route.venue())
        .public_session_limit
        .admits(topics, topic)
}

fn shard_topics_for_route(
    topics: &[PhysicalTopic],
    route: PublicWsRoute,
) -> Vec<Vec<PhysicalTopic>> {
    let mut route_topics = topics
        .iter()
        .filter(|topic| topic.route() == route)
        .cloned()
        .collect::<Vec<_>>();
    route_topics.sort_by_key(PhysicalTopic::subscription_id);
    let mut shards = Vec::<Vec<PhysicalTopic>>::new();
    for topic in route_topics {
        if let Some(shard) = shards
            .last_mut()
            .filter(|shard| topic_fits_session(route, shard, &topic))
        {
            shard.push(topic);
        } else {
            shards.push(vec![topic]);
        }
    }
    shards
}

fn queue_pending_topic(
    pending_sessions: &mut VecDeque<PendingSession>,
    topic: PhysicalTopic,
    demand_class: DemandClass,
    not_before: Instant,
) -> Result<(), PublicAcquisitionError> {
    let route = topic.route();
    if let Some(pending) = pending_sessions.iter_mut().find(|pending| {
        pending.route == route
            && pending.demand_class == demand_class
            && topic_fits_session(route, &pending.topics, &topic)
    }) {
        pending.topics.push(topic);
        pending.not_before = pending.not_before.max(not_before);
        return Ok(());
    }
    if !topic_fits_session(route, &[], &topic) {
        return Err(PublicAcquisitionError::SessionConfig(
            "public WebSocket topic exceeds the venue session limit".to_owned(),
        ));
    }
    let pending = PendingSession {
        route,
        demand_class,
        topics: vec![topic],
        not_before,
    };
    if demand_class == DemandClass::Trading {
        let index = pending_sessions
            .iter()
            .position(|pending| pending.demand_class == DemandClass::Ordinary)
            .unwrap_or(pending_sessions.len());
        pending_sessions.insert(index, pending);
    } else {
        pending_sessions.push_back(pending);
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdmissionFailure {
    Invalid,
    Unsupported,
    SourceUnavailable { field: &'static str },
}

fn validated_feed_scope(feed_key: &v1::FeedKey) -> Result<PublicFeedAdmission, AdmissionFailure> {
    validate_public_feed_parameters(feed_key).map_err(|error| match error {
        PublicFeedParameterError::InvalidContract(_) => AdmissionFailure::Invalid,
        PublicFeedParameterError::Unsupported { .. } => AdmissionFailure::Unsupported,
        PublicFeedParameterError::SourceUnavailable { field } => {
            AdmissionFailure::SourceUnavailable { field }
        }
    })
}

fn topic_covers(source: &PhysicalTopic, requested: &PhysicalTopic) -> bool {
    source.route() == requested.route()
        && venue_registry::venue(source.route().venue())
            .is_some_and(|adapter| adapter.topic_covers(source, requested))
}

fn physical_topic(
    admission: &PublicFeedAdmission,
    feed_key: &v1::FeedKey,
) -> Result<Option<PhysicalTopic>, VenueSubscriptionDriverError> {
    if !admission.support().websocket
        || admission.transport_parameters().depth_acquisition() == Some(DepthAcquisition::RestSeed)
    {
        return Ok(None);
    }
    venue_registry::venue(admission.venue())
        .ok_or(VenueSubscriptionDriverError::InvalidFeed)?
        .topic(admission, feed_key)
        .map(Some)
        .map_err(|error| match error {
            PublicTopicError::Unsupported => VenueSubscriptionDriverError::UnsupportedFeed,
            PublicTopicError::CatalogPending { venue } => {
                VenueSubscriptionDriverError::CatalogPending { venue }
            }
            PublicTopicError::UnknownInstrument => VenueSubscriptionDriverError::UnknownInstrument,
            PublicTopicError::SourceUnavailable { detail } => {
                VenueSubscriptionDriverError::SourceUnavailable { detail }
            }
        })
}

fn driver_admission_error(failure: AdmissionFailure) -> VenueSubscriptionDriverError {
    match failure {
        AdmissionFailure::Invalid => VenueSubscriptionDriverError::InvalidFeed,
        AdmissionFailure::Unsupported => VenueSubscriptionDriverError::UnsupportedFeed,
        AdmissionFailure::SourceUnavailable { field } => {
            VenueSubscriptionDriverError::SourceUnavailable { detail: field }
        }
    }
}

fn feed_subscription_problem(error: &VenueSubscriptionDriverError) -> v1::Problem {
    v1::Problem {
        error_id: FEED_SUBSCRIPTION_ERROR_ID,
        category: if matches!(
            error,
            VenueSubscriptionDriverError::SourceUnavailable { .. }
        ) {
            v1::ProblemCategory::Dependency as i32
        } else {
            v1::ProblemCategory::Capability as i32
        },
        title: "feed cannot be subscribed".to_owned(),
        detail: error.to_string(),
        retry_disposition: v1::RetryDisposition::Terminal as i32,
        ..Default::default()
    }
}

fn depth_chain_problem(detail: String) -> v1::Problem {
    v1::Problem {
        error_id: DEPTH_CHAIN_ERROR_ID,
        category: v1::ProblemCategory::Upstream as i32,
        title: "depth delta does not continue its chain".to_owned(),
        detail,
        retry_disposition: v1::RetryDisposition::Retryable as i32,
        ..Default::default()
    }
}

/// Back off a still-loading venue catalog instead of retrying it at a floor.
///
/// `CatalogPending` also covers a symbol a loaded catalog does not carry,
/// so a fixed floor would poll a permanently unknown feed forever.
fn pending_catalog_retry_delay(attempts: u32) -> Duration {
    let shift = attempts.saturating_sub(1).min(6);
    PENDING_CATALOG_RETRY_FLOOR
        .saturating_mul(1_u32 << shift)
        .min(PENDING_CATALOG_RETRY_CEILING)
}

fn public_ws_problem(detail: String) -> v1::Problem {
    v1::Problem {
        error_id: PUBLIC_WS_UNAVAILABLE_ERROR_ID,
        category: v1::ProblemCategory::Dependency as i32,
        title: "public venue WebSocket unavailable".to_owned(),
        detail,
        retry_disposition: v1::RetryDisposition::Retryable as i32,
        retry_after: None,
        field_violations: Vec::new(),
        authenticated_transport_incident: None,
        historical_refusal: None,
        instrument: None,
        fills_history_refusal: None,
    }
}

/// Relay one venue's public session into the acquisition lane. The venue's
/// own event type converts into the shared vocabulary; this loop is the one
/// place a session's lifetime and frames become acquisition events.
fn spawn_public_session(
    session_id: u64,
    route: PublicWsRoute,
    first_connection_epoch: u64,
    session: PublicSessionFuture,
    mut session_events: futures_util::stream::BoxStream<'static, PublicSessionEvent>,
    events: LaneQueueSender<AcquisitionEvent>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_connection_epoch = first_connection_epoch;
        tokio::pin!(session);
        loop {
            tokio::select! {
                result = &mut session => {
                    let detail = result.map_or_else(|error| error.to_string(), |()| "session exited".to_owned());
                    let _ = events.send(AcquisitionEvent::SessionExited {
                        session_id,
                        route,
                        connection_epoch: last_connection_epoch,
                        detail,
                    }).await;
                    return;
                }
                event = session_events.next() => {
                    let Some(event) = event else {
                        let _ = events.send(AcquisitionEvent::SessionExited {
                            session_id,
                            route,
                            connection_epoch: last_connection_epoch,
                            detail: "session event channel closed".to_owned(),
                        }).await;
                        return;
                    };
                    match event {
                        PublicSessionEvent::Frame { connection_epoch, receive_timestamp, payload } => {
                            last_connection_epoch = last_connection_epoch.max(connection_epoch);
                            if events.send(AcquisitionEvent::Frame { session_id, route, connection_epoch, receive_timestamp, payload }).await.is_err() {
                                return;
                            }
                        }
                        PublicSessionEvent::Connected { connection_epoch, reconnected } => {
                            last_connection_epoch = last_connection_epoch.max(connection_epoch);
                            tracing::info!(
                                venue = route.venue().as_str_name(),
                                market_type = route.market_type().as_str_name(),
                                connection_epoch,
                                reconnected,
                                "EXI public WebSocket connected"
                            );
                            if events.send(AcquisitionEvent::Connected { session_id, route, connection_epoch }).await.is_err() {
                                return;
                            }
                        }
                        PublicSessionEvent::SubscriptionRefused { connection_epoch, topics, detail } => {
                            last_connection_epoch = last_connection_epoch.max(connection_epoch);
                            tracing::warn!(
                                venue = route.venue().as_str_name(),
                                market_type = route.market_type().as_str_name(),
                                connection_epoch,
                                topic_count = topics.len(),
                                detail,
                                "EXI public WebSocket subscription failed"
                            );
                            if events.send(AcquisitionEvent::Degraded {
                                session_id,
                                route,
                                connection_epoch,
                                kind: AcquisitionDegradation::SubscriptionRefused { topics },
                                detail: format!("subscription failure: {detail}"),
                            }).await.is_err() {
                                return;
                            }
                        }
                        PublicSessionEvent::SubscriptionTimedOut { connection_epoch, topics, detail } => {
                            last_connection_epoch = last_connection_epoch.max(connection_epoch);
                            if events.send(AcquisitionEvent::Degraded {
                                session_id, route, connection_epoch,
                                kind: AcquisitionDegradation::SubscriptionTimedOut { topics },
                                detail: format!("subscription failure: {detail}"),
                            }).await.is_err() { return; }
                        }
                        event @ (PublicSessionEvent::SubscriptionAcknowledged { .. }
                        | PublicSessionEvent::SubscriptionAttributionUnavailable { .. }) => {
                            let (connection_epoch, topics, attributed) = match event {
                                PublicSessionEvent::SubscriptionAcknowledged { connection_epoch, topics } => (connection_epoch, topics, true),
                                PublicSessionEvent::SubscriptionAttributionUnavailable { connection_epoch, topics } => (connection_epoch, topics, false),
                                _ => unreachable!(),
                            };
                            last_connection_epoch = last_connection_epoch.max(connection_epoch);
                            if events.send(AcquisitionEvent::SubscriptionEstablished {
                                session_id, route, connection_epoch, topics, attributed,
                            }).await.is_err() { return; }
                        }
                        PublicSessionEvent::RateLimitedClose { connection_epoch, code } => {
                            last_connection_epoch = last_connection_epoch.max(connection_epoch);
                            tracing::warn!(
                                venue = route.venue().as_str_name(),
                                market_type = route.market_type().as_str_name(),
                                connection_epoch,
                                code,
                                "EXI public WebSocket was rate limited"
                            );
                            if events.send(AcquisitionEvent::Degraded {
                                session_id,
                                route,
                                connection_epoch,
                                kind: AcquisitionDegradation::RateLimited,
                                detail: format!("venue rate-limited WebSocket close code {code}"),
                            }).await.is_err() {
                                return;
                            }
                        }
                        PublicSessionEvent::ConnectionEnded { connection_epoch, detail } => {
                            last_connection_epoch = last_connection_epoch.max(connection_epoch);
                            tracing::warn!(
                                venue = route.venue().as_str_name(),
                                market_type = route.market_type().as_str_name(),
                                connection_epoch,
                                detail,
                                "EXI public WebSocket connection ended"
                            );
                            if events.send(AcquisitionEvent::Degraded {
                                session_id,
                                route,
                                connection_epoch,
                                kind: AcquisitionDegradation::ConnectionEnded,
                                detail,
                            }).await.is_err() {
                                return;
                            }
                        }
                        PublicSessionEvent::Ready { connection_epoch } => {
                            last_connection_epoch = last_connection_epoch.max(connection_epoch);
                            if events.send(AcquisitionEvent::Ready {
                                session_id,
                                route,
                                connection_epoch,
                            }).await.is_err() {
                                return;
                            }
                        }
                        PublicSessionEvent::ControlHandled { connection_epoch } => {
                            last_connection_epoch = last_connection_epoch.max(connection_epoch);
                            if events.send(AcquisitionEvent::ControlHandled { session_id, route }).await.is_err() {
                                return;
                            }
                        }
                        PublicSessionEvent::PingSent { .. }
                        | PublicSessionEvent::PongReceived { .. } => {}
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_hub::{MarketStreamHub, MarketStreamLimits};
    use crate::scheduler::SafetyReservations;
    use crate::{PublicSupplementCache, RestAuthority, VenueSubscriptionDriver, WallClock};
    use exi_contract::{format_instrument_id, public_depth_level_variants};
    use std::net::{IpAddr, Ipv4Addr};

    struct NoopSessionCommands;

    impl PublicSessionCommands for NoopSessionCommands {
        fn subscribe(&self, _topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
            Ok(())
        }

        fn unsubscribe(&self, _topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
            Ok(())
        }

        fn reconnect(&self) -> Result<(), PublicSessionError> {
            Ok(())
        }
    }

    fn acquisition_lane(
        venue: v1::ExiVenue,
        refresh: crate::CatalogDemandRefresh,
    ) -> (
        VenueAcquisitionLane,
        Arc<MarketStreamHub>,
        Arc<exi_venues::venue_inputs::VenueInputs>,
    ) {
        let config = ExiConfig::public().expect("public config builds");
        let demand = Arc::new(DemandManager::new([venue]));
        let hub = Arc::new(
            MarketStreamHub::new(
                v1::ProducerIdentity {
                    instance_id: "acquisition-resync-test".to_owned(),
                },
                MarketStreamLimits::new(64, 1_048_576),
            )
            .expect("hub builds"),
        );
        let cache = Arc::new(PublicSupplementCache::new());
        let inputs = Arc::default();
        let pipeline = Arc::new(
            PublicFramePipeline::new(hub.as_ref().clone(), Arc::clone(&cache))
                .with_inputs(Arc::clone(&inputs)),
        );
        let authority = RestAuthority::new(
            &config.venues,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            SafetyReservations::default(),
            WallClock::System,
        )
        .expect("authority builds");
        let supplement = Arc::new(
            PublicSupplementPoller::for_venue(
                &config,
                venue,
                Arc::clone(&demand),
                Arc::clone(&hub),
                Arc::clone(&cache),
                authority,
                WallClock::System,
            )
            .expect("supplement builds"),
        );
        let (driver, commands) =
            VenueSubscriptionDriver::for_venue(venue, NonZeroU32::new(1).unwrap());
        let driver = Arc::new(driver);
        let lane = VenueAcquisitionLane::new(
            config,
            venue,
            Arc::clone(&demand),
            Arc::clone(&driver),
            commands,
            pipeline,
            supplement,
            refresh,
        );
        (lane, hub, inputs)
    }

    #[tokio::test(start_paused = true)]
    async fn a_catalog_miss_on_a_live_topic_requires_a_fresh_subscription() {
        use exi_venues::venue_registry::coinbase::catalog;
        let _guard = crate::catalog::COINBASE_CATALOG_TEST.lock().await;
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../corpora/coinbase/deterministic/spot-reopen.json"
        ))
        .unwrap();
        let venue = v1::ExiVenue::Coinbase;
        let market = v1::MarketType::Spot;
        let observed = v1::Timestamp {
            epoch_value: 1_800_000_000_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        };
        let publish = |key: &str| {
            catalog::decode_catalog(market, &[fixture[key].to_string().as_bytes()], observed)
                .unwrap()
        };
        let instrument = publish("open").instruments[0].instrument.clone().unwrap();
        let (refresh, mut reads) = crate::catalog_demand_channel();
        let (mut lane, hub, inputs) = acquisition_lane(venue, refresh);
        use crate::demand::{AdmittedFeed, StreamAdmission};
        use exi_venues::venue_inputs::Outcome;
        use v1::market_stream_item::Item;
        let feed = v1::FeedKey {
            instrument: Some(instrument),
            family: v1::EventFamily::DepthDelta as i32,
            parameters: Some(v1::FeedParameters {
                depth_extent: Some(v1::DepthExtent::NativeFull as i32),
                ..Default::default()
            }),
        };
        let feeds = vec![AdmittedFeed {
            feed_key: feed.clone(),
            conflatable: false,
            refresh_interval: None,
            open_span_candle: false,
        }];
        let interest = lane
            .demand
            .open_stream(DemandClass::Trading, &feeds)
            .unwrap();
        let mut subscriber = hub
            .subscribe(
                "depth".to_owned(),
                StreamAdmission {
                    results: Vec::new(),
                    feeds,
                },
                interest,
            )
            .unwrap();
        let mut drain = || {
            std::iter::from_fn(|| {
                subscriber
                    .next()
                    .now_or_never()
                    .flatten()
                    .map(|record| record.unwrap().into_owned_item().item.unwrap())
            })
            .collect::<Vec<_>>()
        };
        lane.subscriptions.reconcile().unwrap();
        let topic = lane.feed_topic(&feed).expect("admitted level2 topic");
        let route = topic.route();
        let connect = |lane: &mut VenueAcquisitionLane, id| {
            lane.sessions.push(SessionHandle {
                id,
                route,
                class: watch::channel(DemandClass::Trading).0,
                topics: HashSet::from([topic.clone()]),
                commands: Arc::new(NoopSessionCommands),
                task: tokio::spawn(std::future::pending()),
                connection_epoch: id,
                state: v1::PublicSessionState::Connected,
                problem: None,
            });
            lane.connected_sessions.insert(id, (route, id));
        };
        let update = |id| AcquisitionEvent::Frame {
            session_id: id,
            route,
            connection_epoch: id,
            receive_timestamp: observed,
            payload: fixture["update"].to_string().into_bytes(),
        };
        let snapshot = |id| AcquisitionEvent::Frame {
            session_id: id,
            route,
            connection_epoch: id,
            receive_timestamp: observed,
            payload: fixture["snapshot"].to_string().into_bytes(),
        };
        let is_snapshot = |item: &Item| {
            let Item::Event(event) = item else {
                return false;
            };
            event
                .feed_key
                .as_ref()
                .is_some_and(|key| key.family == v1::EventFamily::DepthSnapshot as i32)
        };
        connect(&mut lane, 1);
        lane.apply_event(snapshot(1)).await.unwrap();
        assert!(drain().iter().any(is_snapshot));
        publish("halted");
        assert!(catalog::by_native(market, "ABC-USD").is_err());
        lane.apply_event(update(1)).await.unwrap();
        assert!(lane.sessions.is_empty());
        assert_eq!(lane.pending_sessions.len(), 1);
        let statuses = drain();
        assert!(statuses.iter().any(|item| {
            let Item::Gap(gap) = item else { return false };
            gap.cause == v1::FeedGapCause::DecoderRejection as i32
                && gap.recovery == v1::FeedGapRecovery::ResetFromSnapshot as i32
                && gap.connection_epoch == Some(1)
        }));
        assert!(statuses.iter().any(|item| {
            let Item::Connection(status) = item else {
                return false;
            };
            status.state == v1::FeedConnectionState::Reconnecting as i32
                && status
                    .problem
                    .as_ref()
                    .is_some_and(|p| p.detail.contains("level2:ABC-USD"))
        }));
        let (scope, _) = reads
            .recv()
            .now_or_never()
            .flatten()
            .expect("scoped recheck");
        assert_eq!(
            (scope.venue, scope.market_type),
            (venue as i32, market as i32)
        );
        // The read outlasts the first restart. A queued suffix cannot reach
        // the decoder, but the replacement session still sees the old catalog.
        lane.apply_event(update(1)).await.unwrap();
        assert!(!lane.pending_session_due());
        let first_retry = Instant::now() + Duration::from_secs(1);
        assert_eq!(lane.next_reconcile_deadline().unwrap(), Some(first_retry));
        tokio::time::sleep_until(first_retry).await;
        assert!(lane.pending_session_due());
        assert_eq!(
            lane.pending_sessions.pop_front().unwrap().topics,
            vec![topic.clone()]
        );
        connect(&mut lane, 2);
        lane.apply_event(update(2)).await.unwrap();
        assert!(reads.recv().now_or_never().is_none());
        let retry = Instant::now() + Duration::from_secs(5);
        assert_eq!(lane.next_reconcile_deadline().unwrap(), Some(retry));
        assert!(retry < lane.next_live_catalog_read[&market]);

        tokio::time::advance(Duration::from_secs(3)).await;
        publish("open");
        reads.complete(&scope);
        assert!(!lane.pending_session_due());
        assert!(catalog::by_canonical(market, "ABCUSD").is_ok());
        assert!(catalog::by_native(market, "ABC-USD").is_ok());
        lane.apply_event(update(2)).await.unwrap();
        assert!(!drain().iter().any(|item| matches!(item, Item::Event(_))));
        let counts = inputs.snapshot();
        let missing = counts
            .iter()
            .find(|(cell, _)| cell.surface == "public" && cell.item == "unknown")
            .unwrap()
            .1;
        assert_eq!(
            missing[Outcome::Refused as usize],
            2,
            "only the active sessions reach the decoder"
        );
        assert_eq!(missing[Outcome::Decoded as usize], 0);
        tokio::time::sleep_until(retry).await;
        assert!(lane.pending_session_due());
        assert_eq!(
            lane.pending_sessions.pop_front().unwrap().topics,
            vec![topic.clone()]
        );
        connect(&mut lane, 3);
        lane.apply_event(snapshot(3)).await.unwrap();
        assert!(drain().iter().any(is_snapshot));

        // A fresh miss during the throttle backs off only the socket;
        // a miss after expiry can request another catalog observation.
        publish("halted");
        lane.apply_event(update(3)).await.unwrap();
        assert!(reads.recv().now_or_never().is_none());
        tokio::time::sleep_until(lane.next_live_catalog_read[&market]).await;
        assert!(lane.pending_session_due());
        lane.pending_sessions.pop_front().unwrap();
        connect(&mut lane, 4);
        lane.apply_event(update(4)).await.unwrap();
        assert_eq!(reads.recv().now_or_never().flatten().unwrap().0, scope);
        reads.complete(&scope);

        // An unrequested product cannot spend a read or retire this socket.
        tokio::time::sleep_until(lane.next_live_catalog_read[&market]).await;
        lane.pending_sessions.pop_front().unwrap();
        connect(&mut lane, 5);
        let mut unsolicited = update(5);
        if let AcquisitionEvent::Frame { payload, .. } = &mut unsolicited {
            *payload = fixture["update"]
                .to_string()
                .replace("ABC-USD", "OTHER-USD")
                .into_bytes();
        }
        lane.apply_event(unsolicited).await.unwrap();
        assert!(reads.recv().now_or_never().is_none());
        assert!(lane.pending_sessions.is_empty());
        assert_eq!(lane.sessions[0].id, 5);

        // A reported halt remains resolvable under its own native symbol.
        assert!(catalog::by_native(market, "XYZ-USD").is_ok());
    }

    #[tokio::test]
    async fn raw_frame_and_decode_refusals_report_on_the_session_without_restarting_it() {
        use exi_venues::venue_registry::coinbase::catalog;
        let _guard = crate::catalog::COINBASE_CATALOG_TEST.lock().await;
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../corpora/coinbase/deterministic/spot-reopen.json"
        ))
        .unwrap();
        let venue = v1::ExiVenue::Coinbase;
        let market = v1::MarketType::Spot;
        let observed = v1::Timestamp {
            epoch_value: 1_800_000_000_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        };
        let instrument =
            catalog::decode_catalog(market, &[fixture["open"].to_string().as_bytes()], observed)
                .unwrap()
                .instruments[0]
                .instrument
                .clone()
                .unwrap();
        let (refresh, _reads) = crate::catalog_demand_channel();
        let (mut lane, hub, inputs) = acquisition_lane(venue, refresh);
        use crate::demand::{AdmittedFeed, StreamAdmission};
        use exi_venues::venue_inputs::Outcome;
        use v1::market_stream_item::Item;
        let feed = v1::FeedKey {
            instrument: Some(instrument),
            family: v1::EventFamily::DepthDelta as i32,
            parameters: Some(v1::FeedParameters {
                depth_extent: Some(v1::DepthExtent::NativeFull as i32),
                ..Default::default()
            }),
        };
        let feeds = vec![AdmittedFeed {
            feed_key: feed.clone(),
            conflatable: false,
            refresh_interval: None,
            open_span_candle: false,
        }];
        let interest = lane
            .demand
            .open_stream(DemandClass::Trading, &feeds)
            .unwrap();
        let mut subscriber = hub
            .subscribe(
                "refusal".to_owned(),
                StreamAdmission {
                    results: Vec::new(),
                    feeds,
                },
                interest,
            )
            .unwrap();
        let mut drain = || {
            std::iter::from_fn(|| {
                subscriber
                    .next()
                    .now_or_never()
                    .flatten()
                    .map(|record| record.unwrap().into_owned_item().item.unwrap())
            })
            .collect::<Vec<_>>()
        };
        lane.subscriptions.reconcile().unwrap();
        let topic = lane.feed_topic(&feed).expect("admitted level2 topic");
        let route = topic.route();
        lane.sessions.push(SessionHandle {
            id: 1,
            route,
            class: watch::channel(DemandClass::Trading).0,
            topics: HashSet::from([topic.clone()]),
            commands: Arc::new(NoopSessionCommands),
            task: tokio::spawn(std::future::pending()),
            connection_epoch: 1,
            state: v1::PublicSessionState::Connected,
            problem: None,
        });
        lane.connected_sessions.insert(1, (route, 1));
        let frame = |payload: Vec<u8>| AcquisitionEvent::Frame {
            session_id: 1,
            route,
            connection_epoch: 1,
            receive_timestamp: observed,
            payload,
        };

        // A raw-frame validation refusal is a session-scoped decoder
        // rejection: it reports on the session's feeds and leaves the
        // session running, instead of failing the lane.
        let decoder_rejections = |items: Vec<_>| {
            items
                .into_iter()
                .filter(|item| {
                    let Item::Gap(gap) = item else { return false };
                    gap.cause == v1::FeedGapCause::DecoderRejection as i32
                        && gap.recovery == v1::FeedGapRecovery::ResetFromSnapshot as i32
                        && gap.connection_epoch == Some(1)
                })
                .count()
        };
        lane.apply_event(frame(Vec::new()))
            .await
            .expect("an empty payload is a session-scoped refusal");
        assert_eq!(
            decoder_rejections(drain()),
            1,
            "the raw-frame refusal reports a decoder rejection"
        );
        assert_eq!(
            lane.pipeline.admit_refusal_log(venue, market),
            None,
            "the first refusal admitted its warning, so the next is throttled"
        );
        lane.apply_event(frame(b"not-json".to_vec()))
            .await
            .expect("a decode refusal is a session-scoped refusal");
        assert_eq!(
            decoder_rejections(drain()),
            1,
            "the decode refusal reports a decoder rejection"
        );
        assert_eq!(
            lane.pipeline.admit_refusal_log(venue, market),
            None,
            "the second refusal is still within the warning interval"
        );
        assert_eq!(lane.sessions.len(), 1);
        assert_eq!(lane.sessions[0].id, 1);
        assert!(lane.pending_sessions.is_empty());

        assert_eq!(
            lane.pipeline
                .frames_applied()
                .find(|(v, m, _)| *v == venue && *m == market)
                .map(|(_, _, count)| count),
            Some(2)
        );
        let refusals: Vec<_> = lane
            .pipeline
            .frame_refusals()
            .filter(|(v, m, _, _)| *v == venue && *m == market)
            .map(|(_, _, reason, count)| (reason.label(), count))
            .collect();
        assert!(refusals.contains(&("empty_payload", 1)), "{refusals:?}");
        assert!(refusals.contains(&("malformed_frame", 1)), "{refusals:?}");
        let unknown = inputs
            .snapshot()
            .into_iter()
            .find(|(cell, _)| cell.surface == "public" && cell.item == "unknown")
            .expect("refusals count as unknown-family inputs")
            .1;
        assert_eq!(unknown[Outcome::Refused as usize], 2);
        assert_eq!(unknown[Outcome::Decoded as usize], 0);
    }

    #[tokio::test]
    async fn resync_while_depth_seed_is_in_flight_stays_pending_until_seed_finishes() {
        let (mut lane, _, _) =
            acquisition_lane(v1::ExiVenue::Kucoin, crate::catalog_demand_channel().0);
        let demand = Arc::clone(&lane.demand);

        let catalog = include_bytes!("../../../corpora/kucoin/deterministic/spot-catalog.json");
        exi_venues::venue_registry::kucoin::decode_catalog(
            v1::MarketType::Spot,
            catalog,
            v1::Timestamp {
                epoch_value: 1_791_435_093_965,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
        )
        .expect("synthetic KuCoin spot catalog decodes");

        let instrument = v1::InstrumentIdentity {
            instrument_id: format_instrument_id(
                v1::ExiVenue::Kucoin,
                v1::MarketType::Spot,
                "ETHUSDT",
            ),
            venue: v1::ExiVenue::Kucoin as i32,
            market_type: v1::MarketType::Spot as i32,
            venue_symbol: "ETHUSDT".to_owned(),
        };
        let levels = public_depth_level_variants(
            v1::ExiVenue::Kucoin,
            v1::MarketType::Spot,
            v1::EventFamily::DepthDelta,
        )[0];
        let delta_feed = v1::FeedKey {
            instrument: Some(instrument.clone()),
            family: v1::EventFamily::DepthDelta as i32,
            parameters: Some(v1::FeedParameters {
                depth_levels: Some(levels),
                ..Default::default()
            }),
        };
        demand
            .set_book_interest(&instrument, DemandClass::Trading, vec![delta_feed.clone()])
            .expect("book interest is admitted");

        // Reconcile subscriptions so the driver registers the topic for delta_feed.
        lane.subscriptions
            .reconcile()
            .expect("initial subscription reconcile runs");
        let topic = lane
            .feed_topic(&delta_feed)
            .expect("driver maps KuCoin spot delta feed to a topic");
        let route = topic.route();
        let (class_tx, _ignored) = watch::channel(DemandClass::Trading);
        let session_task = tokio::spawn(std::future::pending::<()>());
        let mut topics = HashSet::new();
        topics.insert(topic);
        lane.sessions.push(SessionHandle {
            id: 1,
            route,
            class: class_tx,
            topics,
            commands: Arc::new(NoopSessionCommands),
            task: session_task,
            connection_epoch: 1,
            state: v1::PublicSessionState::Connected,
            problem: None,
        });
        lane.connected_sessions.insert(1, (route, 1));

        // Seed task #1 is already in flight when a book requests resync.
        let key = delta_feed.encode_to_vec();
        let in_flight = lane
            .depth_seed_tasks
            .spawn(std::future::pending::<DepthSeedCompletion>());
        let in_flight_id = in_flight.id();
        let mut chain = DepthChain::new(delta_feed.clone(), 1, Instant::now());
        chain.seed_task = Some(in_flight);
        lane.depth_chains.insert(key.clone(), chain);

        lane.reconcile_book_resyncs(None)
            .await
            .expect("reconcile while seed is in flight succeeds");
        assert!(
            !demand
                .pending_book_resyncs(v1::ExiVenue::Kucoin)
                .unwrap()
                .is_empty(),
            "book resync must remain pending while an earlier seed task is still in flight"
        );
        assert!(
            lane.depth_chains.get(&key).unwrap().seed_requested,
            "chain retains seed_requested while resync waits on the in-flight seed"
        );

        // Once the in-flight seed finishes and retry delay has elapsed, reconcile
        // spawns a fresh seed and only then acknowledges the resync request.
        lane.apply_depth_seed(Ok((
            in_flight_id,
            DepthSeedCompletion {
                key: key.clone(),
                connection_epoch: 1,
                losses: 0,
                outcome: Ok(Some(100)),
            },
        )))
        .expect("applying completed seed succeeds");
        lane.depth_chains.get_mut(&key).unwrap().next_seed_at =
            Instant::now() - Duration::from_secs(1);
        let chain_ref = lane.depth_chains.get_mut(&key).unwrap();
        chain_ref.recovery_from = Some(100);

        lane.reconcile_book_resyncs(None)
            .await
            .expect("reconcile after seed completion spawns the pending resync");
        assert!(
            lane.depth_chains.get(&key).unwrap().seed_task.is_some(),
            "a fresh seed task must start for the pending resync"
        );
        assert!(
            demand
                .pending_book_resyncs(v1::ExiVenue::Kucoin)
                .unwrap()
                .is_empty(),
            "resync request is acknowledged once the follow-up seed actually starts"
        );
    }

    /// A depth seed's read is tried five times a second apart, then at 30s
    /// doubling to 600s with per-feed jitter under the ceiling. A heavier seed
    /// read leaves this schedule alone: pacing, not the read's weight, sets how
    /// often a book may ask again.
    #[test]
    fn depth_seed_retries_keep_their_paced_schedule() {
        let key = b"kucoin/spot/BTC_USDT/depth_snapshot";
        for attempts in 0..DEPTH_SEED_FAST_ATTEMPTS {
            assert_eq!(
                depth_seed_retry_delay(attempts, key),
                DEPTH_SEED_RETRY_INTERVAL,
                "seed attempt {attempts} is one of the five fast reads"
            );
        }
        let mut floor = DEPTH_SEED_RETRY_FLOOR;
        for attempts in DEPTH_SEED_FAST_ATTEMPTS..DEPTH_SEED_FAST_ATTEMPTS + 5 {
            let delay = depth_seed_retry_delay(attempts, key);
            assert!(
                delay >= floor && delay < floor * 2,
                "seed retry {attempts} waits inside {floor:?} plus jitter, got {delay:?}"
            );
            floor *= 2;
        }
        for attempts in [DEPTH_SEED_FAST_ATTEMPTS + 5, 99] {
            assert_eq!(
                depth_seed_retry_delay(attempts, key).as_secs(),
                DEPTH_SEED_RETRY_CEILING.as_secs(),
                "the paced schedule stops at its ceiling"
            );
        }
    }
}
