use crate::catalog::{CatalogDemandRefresh, CatalogRegistry, CatalogRegistryError};
use exi_contract::v1;
use exi_contract::{
    validate_public_feed_parameters, ContractValidationError, DepthAcquisition,
    PublicFeedParameterError, ValidateContract,
};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::watch;

const INVALID_FEED_ERROR_ID: u32 = 7_627;
const MISSING_VENUE_ADAPTER_ERROR_ID: u32 = 7_628;
const UNSUPPORTED_FEED_ERROR_ID: u32 = 7_629;
const SOURCE_UNAVAILABLE_ERROR_ID: u32 = 7_690;
const REFRESH_REQUIRED_ERROR_ID: u32 = 7_305;
const REFRESH_NOT_TAKEN_ERROR_ID: u32 = 7_306;
const OPEN_SPAN_NOT_TAKEN_ERROR_ID: u32 = 7_653;

/// The class a consumer declares on its stream, book view or history call.
/// EXI never infers it from a name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemandClass {
    Trading,
    Ordinary,
}

impl DemandClass {
    /// The declared class of a validated request.
    #[must_use]
    pub fn from_contract(value: i32) -> Self {
        match v1::DemandClass::try_from(value) {
            Ok(v1::DemandClass::Trading) => Self::Trading,
            Ok(v1::DemandClass::Ordinary) => Self::Ordinary,
            _ => unreachable!("validated request declares a demand class"),
        }
    }
}

#[derive(Debug, Error)]
pub enum DemandError {
    #[error("invalid EXI demand contract value: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("effective-demand generation space is exhausted")]
    EffectiveGenerationExhausted,
    #[error("market-stream identity space is exhausted")]
    StreamIdExhausted,
    #[error("EXI demand lock was poisoned")]
    LockPoisoned,
}

/// One admitted feed of a stream and how that stream wants it delivered.
#[derive(Debug, Clone, PartialEq)]
pub struct AdmittedFeed {
    pub feed_key: v1::FeedKey,
    pub conflatable: bool,
    pub refresh_interval: Option<Duration>,
    /// The stream asked for the open span's candle of this Kline feed.
    pub open_span_candle: bool,
}

/// The per-feed answer to one stream request, in request order, and the feeds
/// it admitted.
#[derive(Debug, Clone)]
pub struct StreamAdmission {
    pub results: Vec<v1::FeedAdmissionResult>,
    pub feeds: Vec<AdmittedFeed>,
}

/// One demanded feed's class and venue, derived from every open stream and
/// book view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClassifiedFeed {
    class: DemandClass,
    venue: i32,
}

/// One uninterrupted lifetime of periodic interest in a REST feed.
#[derive(Debug, Clone)]
pub(crate) struct PeriodicFeedDemand {
    pub feed_key: v1::FeedKey,
    pub interval: Duration,
    pub connection_epoch: u64,
}

#[derive(Default)]
struct DemandState {
    generation: u64,
    next_stream_id: u64,
    streams: BTreeMap<u64, StreamDemand>,
    books: BTreeMap<String, BookDemand>,
    feed_classes: HashMap<v1::FeedKey, ClassifiedFeed>,
    periodic_feeds: HashMap<v1::FeedKey, PeriodicFeedDemand>,
    /// Demanded depth delta feeds that need a fresh venue snapshot, with the
    /// generation that asked.
    feed_resyncs: HashMap<v1::FeedKey, u64>,
}

struct StreamDemand {
    class: DemandClass,
    feeds: Vec<v1::FeedKey>,
    refresh_intervals: Vec<(v1::FeedKey, Duration)>,
}

#[derive(Debug, Clone, PartialEq)]
struct BookDemand {
    instrument: v1::InstrumentIdentity,
    class: DemandClass,
    feeds: Vec<v1::FeedKey>,
    resync_requested: Option<u64>,
}

/// One active book, or one demanded depth delta feed, asks acquisition for a
/// fresh native seed. This is process work, not a durable queue or a consumer
/// replay position.
#[derive(Debug, Clone)]
pub(crate) struct BookResyncRequest {
    pub generation: u64,
    pub instrument: v1::InstrumentIdentity,
    pub feeds: Vec<v1::FeedKey>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EffectiveDemand {
    pub generation: u64,
    pub feed_keys: Vec<v1::FeedKey>,
}

/// The interest of one open stream. Dropping it releases the interest.
pub struct StreamInterest {
    demand: Arc<DemandManager>,
    id: u64,
}

impl Drop for StreamInterest {
    fn drop(&mut self) {
        if let Err(error) = self.demand.release_stream(self.id) {
            tracing::error!(%error, stream_id = self.id, "failed to release market-stream interest");
        }
    }
}

pub struct DemandManager {
    /// Venues this EXI binary and configuration acquire.
    venues: BTreeSet<i32>,
    state: Mutex<DemandState>,
    // Carries the current effective-demand generation, so the acquisition
    // loops wake on the change edge instead of a clock.
    generation_tx: watch::Sender<u64>,
}

impl DemandManager {
    #[must_use]
    pub fn new(venues: impl IntoIterator<Item = v1::ExiVenue>) -> Self {
        Self {
            venues: venues.into_iter().map(|venue| venue as i32).collect(),
            state: Mutex::new(DemandState::default()),
            generation_tx: watch::channel(0).0,
        }
    }

    /// Admit or refuse each requested feed on its own. A refusal never
    /// affects another feed.
    pub async fn admit_stream(
        &self,
        feeds: &[v1::FeedDemand],
        catalog: &CatalogRegistry,
        refresh: Option<&CatalogDemandRefresh>,
    ) -> Result<StreamAdmission, CatalogRegistryError> {
        let mut results = Vec::with_capacity(feeds.len());
        let mut admitted = Vec::new();
        let mut refreshed_scopes = BTreeMap::new();
        for demand in feeds {
            let feed_key = demand
                .feed_key
                .as_ref()
                .expect("validated feed demand has a feed key");
            let outcome = self.admit_scope(feed_key).and_then(|admission| {
                if demand.open_span_candle && admission.family() != v1::EventFamily::Kline {
                    return Err(Refusal::OpenSpanNotTaken);
                }
                refresh_interval(&admission, demand)
            });
            match outcome {
                Ok(refresh_interval) => {
                    let instrument = feed_key
                        .instrument
                        .as_ref()
                        .expect("validated feed has an instrument");
                    if catalog.unknown_instrument_problem(instrument)?.is_some() {
                        let scope = (instrument.venue, instrument.market_type);
                        let refreshed = match refreshed_scopes.get(&scope) {
                            Some(refreshed) => *refreshed,
                            None => {
                                let refreshed = match refresh {
                                    Some(refresh) => {
                                        refresh
                                            .refresh(&v1::CatalogScope {
                                                venue: scope.0,
                                                market_type: scope.1,
                                            })
                                            .await
                                    }
                                    None => false,
                                };
                                refreshed_scopes.insert(scope, refreshed);
                                refreshed
                            }
                        };
                        if refreshed {
                            if let Some(problem) = catalog.unknown_instrument_problem(instrument)? {
                                results.push(v1::FeedAdmissionResult {
                                    feed_key: Some(feed_key.clone()),
                                    disposition: v1::FeedAdmissionDisposition::RejectedInvalid
                                        as i32,
                                    problem: Some(problem),
                                });
                                continue;
                            }
                        }
                    }
                    results.push(admitted_result(feed_key));
                    admitted.push(AdmittedFeed {
                        feed_key: feed_key.clone(),
                        conflatable: demand.conflatable,
                        refresh_interval,
                        open_span_candle: demand.open_span_candle,
                    });
                }
                Err(refusal) => results.push(refusal.result(feed_key)),
            }
        }
        Ok(StreamAdmission {
            results,
            feeds: admitted,
        })
    }

    /// Register one stream's class and admitted feeds. The interest lasts
    /// until the returned handle is dropped.
    pub fn open_stream(
        self: &Arc<Self>,
        class: DemandClass,
        feeds: &[AdmittedFeed],
    ) -> Result<StreamInterest, DemandError> {
        let mut state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        let id = state
            .next_stream_id
            .checked_add(1)
            .ok_or(DemandError::StreamIdExhausted)?;
        state.next_stream_id = id;
        advance_generation(&mut state)?;
        state.streams.insert(
            id,
            StreamDemand {
                class,
                feeds: feeds.iter().map(|feed| feed.feed_key.clone()).collect(),
                refresh_intervals: feeds
                    .iter()
                    .filter_map(|feed| {
                        feed.refresh_interval
                            .map(|interval| (feed.feed_key.clone(), interval))
                    })
                    .collect(),
            },
        );
        refresh_derived(&mut state);
        self.notify_generation(state.generation);
        Ok(StreamInterest {
            demand: Arc::clone(self),
            id,
        })
    }

    fn release_stream(&self, id: u64) -> Result<(), DemandError> {
        let mut state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        if state.streams.remove(&id).is_some() {
            advance_generation(&mut state)?;
            refresh_derived(&mut state);
            self.notify_generation(state.generation);
        }
        Ok(())
    }

    /// Book interest is owned by the view lifetime and carries the class its
    /// views declared.
    pub(crate) fn set_book_interest(
        &self,
        instrument: &v1::InstrumentIdentity,
        class: DemandClass,
        feeds: Vec<v1::FeedKey>,
    ) -> Result<Vec<v1::FeedAdmissionResult>, DemandError> {
        instrument.validate_contract()?;
        if feeds.is_empty() {
            return Err(ContractValidationError::InvalidValue {
                field: "book_interest.feeds",
            }
            .into());
        }
        for feed in &feeds {
            feed.validate_contract()?;
            if feed.instrument.as_ref() != Some(instrument) {
                return Err(ContractValidationError::InvalidValue {
                    field: "book_interest.instrument",
                }
                .into());
            }
        }
        let admissions = feeds
            .iter()
            .map(|feed| match self.admit_scope(feed) {
                Ok(_) => admitted_result(feed),
                Err(refusal) => refusal.result(feed),
            })
            .collect::<Vec<_>>();
        if admissions
            .iter()
            .any(|result| result.disposition != v1::FeedAdmissionDisposition::Admitted as i32)
        {
            return Ok(admissions);
        }
        let mut state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        let key = &instrument.instrument_id;
        if state
            .books
            .get(key)
            .is_some_and(|book| book.class == class && book.feeds == feeds)
        {
            return Ok(admissions);
        }
        advance_generation(&mut state)?;
        let resync_requested = state
            .books
            .get(key)
            .map_or(Some(state.generation), |book| book.resync_requested);
        state.books.insert(
            key.clone(),
            BookDemand {
                instrument: instrument.clone(),
                class,
                feeds,
                resync_requested,
            },
        );
        refresh_derived(&mut state);
        self.notify_generation(state.generation);
        Ok(admissions)
    }

    pub(crate) fn remove_book_interest(&self, instrument_id: &str) -> Result<(), DemandError> {
        let mut state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        if state.books.contains_key(instrument_id) {
            advance_generation(&mut state)?;
            state.books.remove(instrument_id);
            refresh_derived(&mut state);
            self.notify_generation(state.generation);
        }
        Ok(())
    }

    /// A class change acquires no new source. Losing the last trading view
    /// downgrades an existing source even while the catalog cannot admit new
    /// subscriptions.
    pub(crate) fn set_book_class(
        &self,
        instrument_id: &str,
        class: DemandClass,
    ) -> Result<(), DemandError> {
        let mut state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        let book = state
            .books
            .get(instrument_id)
            .ok_or(ContractValidationError::InvalidValue {
                field: "book_interest.instrument_id",
            })?;
        if book.class != class {
            advance_generation(&mut state)?;
            state
                .books
                .get_mut(instrument_id)
                .expect("book remains under this lock")
                .class = class;
            refresh_derived(&mut state);
            self.notify_generation(state.generation);
        }
        Ok(())
    }

    pub(crate) fn request_book_resync(&self, instrument_id: &str) -> Result<(), DemandError> {
        let mut state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        if state
            .books
            .get(instrument_id)
            .is_some_and(|book| book.resync_requested.is_none())
        {
            advance_generation(&mut state)?;
            let generation = state.generation;
            state
                .books
                .get_mut(instrument_id)
                .expect("book remains under this lock")
                .resync_requested = Some(generation);
            self.notify_generation(state.generation);
        }
        Ok(())
    }

    /// Ask for a fresh venue snapshot of a demanded depth delta feed. A feed
    /// no stream or book demands asks for nothing.
    pub(crate) fn request_feed_resync(&self, delta: &v1::FeedKey) -> Result<(), DemandError> {
        let mut state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        if state.feed_classes.contains_key(delta) && !state.feed_resyncs.contains_key(delta) {
            advance_generation(&mut state)?;
            let generation = state.generation;
            state.feed_resyncs.insert(delta.clone(), generation);
            self.notify_generation(generation);
        }
        Ok(())
    }

    pub(crate) fn pending_book_resyncs(
        &self,
        venue: v1::ExiVenue,
    ) -> Result<Vec<BookResyncRequest>, DemandError> {
        let state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        let mut requests = Vec::new();
        for book in state.books.values() {
            if book.instrument.venue == venue as i32 {
                let Some(generation) = book.resync_requested else {
                    continue;
                };
                requests.push(BookResyncRequest {
                    generation,
                    instrument: book.instrument.clone(),
                    feeds: book.feeds.clone(),
                });
            }
        }
        for (delta, generation) in &state.feed_resyncs {
            if crate::market_stream::feed_venue(delta) != venue as i32 {
                continue;
            }
            let Some(instrument) = delta.instrument.clone() else {
                continue;
            };
            requests.push(BookResyncRequest {
                generation: *generation,
                instrument,
                feeds: vec![delta.clone()],
            });
        }
        Ok(requests)
    }

    /// Acknowledge only the request acquisition actually started. A newer
    /// recovery edge keeps its pending request.
    pub(crate) fn acknowledge_book_resync(
        &self,
        request: &BookResyncRequest,
    ) -> Result<(), DemandError> {
        let mut state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        if let Some(book) = state.books.get_mut(&request.instrument.instrument_id) {
            if book.resync_requested == Some(request.generation) {
                book.resync_requested = None;
            }
        }
        state
            .feed_resyncs
            .retain(|_, generation| *generation != request.generation);
        Ok(())
    }

    /// A watch handle that changes whenever the effective-demand generation
    /// advances.
    #[must_use]
    pub fn subscribe_generation(&self) -> watch::Receiver<u64> {
        self.generation_tx.subscribe()
    }

    fn notify_generation(&self, generation: u64) {
        self.generation_tx.send_if_modified(|current| {
            if generation > *current {
                *current = generation;
                true
            } else {
                false
            }
        });
    }

    /// Effective demand of one venue, trading feeds first. Every venue
    /// acquisition lane reconciles its own subscriptions against this.
    pub fn effective_snapshot_for_venue(
        &self,
        venue: v1::ExiVenue,
    ) -> Result<EffectiveDemand, DemandError> {
        let state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        Ok(union_of_demands(&state, venue as i32))
    }

    /// Encoded feed keys this venue treats as trading class: every feed that
    /// at least one trading stream or book view demands.
    pub fn venue_trading_feed_keys(
        &self,
        venue: v1::ExiVenue,
    ) -> Result<HashSet<Vec<u8>>, DemandError> {
        let state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        Ok(state
            .feed_classes
            .iter()
            .filter(|(_, feed)| feed.class == DemandClass::Trading && feed.venue == venue as i32)
            .map(|(key, _)| key.encode_to_vec())
            .collect())
    }

    /// Periodic REST interest, including a key's own snapshot cadence. Its
    /// epoch survives overlapping consumers, but not a zero-interest gap.
    pub(crate) fn venue_periodic_feeds(
        &self,
        venue: v1::ExiVenue,
    ) -> Result<Vec<PeriodicFeedDemand>, DemandError> {
        let state = self.state.lock().map_err(|_| DemandError::LockPoisoned)?;
        Ok(union_of_demands(&state, venue as i32)
            .feed_keys
            .iter()
            .filter_map(|feed| state.periodic_feeds.get(feed))
            .cloned()
            .collect())
    }

    fn admit_scope(
        &self,
        feed_key: &v1::FeedKey,
    ) -> Result<exi_contract::PublicFeedAdmission, Refusal> {
        let admission = validate_public_feed_parameters(feed_key).map_err(|error| match error {
            PublicFeedParameterError::InvalidContract(_) => Refusal::InvalidFeed,
            PublicFeedParameterError::Unsupported { .. } => Refusal::UnsupportedFeed,
            PublicFeedParameterError::SourceUnavailable { field } => {
                Refusal::SourceUnavailable { field }
            }
        })?;
        if !self.venues.contains(&(admission.venue() as i32)) {
            return Err(Refusal::VenueNotConfigured);
        }
        Ok(admission)
    }
}

#[derive(Debug, Clone, Copy)]
enum Refusal {
    InvalidFeed,
    UnsupportedFeed,
    SourceUnavailable { field: &'static str },
    VenueNotConfigured,
    RefreshRequired,
    RefreshNotTaken,
    OpenSpanNotTaken,
}

impl Refusal {
    fn result(self, feed_key: &v1::FeedKey) -> v1::FeedAdmissionResult {
        let (disposition, error_id, category, title) = match self {
            Self::InvalidFeed => (
                v1::FeedAdmissionDisposition::RejectedInvalid,
                INVALID_FEED_ERROR_ID,
                v1::ProblemCategory::InvalidArgument,
                "feed key is invalid",
            ),
            Self::UnsupportedFeed => (
                v1::FeedAdmissionDisposition::RejectedUnsupported,
                UNSUPPORTED_FEED_ERROR_ID,
                v1::ProblemCategory::Capability,
                "feed is not supported by EXI",
            ),
            Self::SourceUnavailable { .. } => (
                v1::FeedAdmissionDisposition::RejectedUnavailable,
                SOURCE_UNAVAILABLE_ERROR_ID,
                v1::ProblemCategory::Dependency,
                "native public source is unavailable",
            ),
            Self::VenueNotConfigured => (
                v1::FeedAdmissionDisposition::RejectedUnsupported,
                MISSING_VENUE_ADAPTER_ERROR_ID,
                v1::ProblemCategory::Capability,
                "feed venue is not served by this EXI",
            ),
            Self::RefreshRequired => (
                v1::FeedAdmissionDisposition::RejectedInvalid,
                REFRESH_REQUIRED_ERROR_ID,
                v1::ProblemCategory::InvalidArgument,
                "feed read over REST names neither a snapshot cadence nor a refresh interval",
            ),
            Self::RefreshNotTaken => (
                v1::FeedAdmissionDisposition::RejectedInvalid,
                REFRESH_NOT_TAKEN_ERROR_ID,
                v1::ProblemCategory::InvalidArgument,
                "feed takes no refresh interval",
            ),
            Self::OpenSpanNotTaken => (
                v1::FeedAdmissionDisposition::RejectedInvalid,
                OPEN_SPAN_NOT_TAKEN_ERROR_ID,
                v1::ProblemCategory::InvalidArgument,
                "only a Kline feed takes an open-span candle",
            ),
        };
        v1::FeedAdmissionResult {
            feed_key: Some(feed_key.clone()),
            disposition: disposition as i32,
            problem: Some(v1::Problem {
                error_id,
                category: category as i32,
                title: title.to_owned(),
                detail: match self {
                    Self::SourceUnavailable { field } => format!(
                        "the native API exposes {field}, but EXI cannot establish its required source interpretation or acquisition"
                    ),
                    _ => String::new(),
                },
                retry_disposition: v1::RetryDisposition::Terminal as i32,
                ..Default::default()
            }),
        }
    }
}

fn admitted_result(feed_key: &v1::FeedKey) -> v1::FeedAdmissionResult {
    v1::FeedAdmissionResult {
        feed_key: Some(feed_key.clone()),
        disposition: v1::FeedAdmissionDisposition::Admitted as i32,
        problem: None,
    }
}

/// Whether EXI reads this feed's values over REST: a polled supplement, or a
/// depth snapshot read from the venue's REST book.
pub(crate) fn read_over_rest(admission: &exi_contract::PublicFeedAdmission) -> bool {
    admission.support().rest_supplement
        || (admission.family() == v1::EventFamily::DepthSnapshot
            && admission.transport_parameters().depth_acquisition()
                == Some(DepthAcquisition::RestSeed))
}

/// A refresh interval applies only to a feed EXI reads over REST, the one kind
/// whose reads EXI times, and such a feed needs one unless its key names a
/// snapshot cadence. A snapshot the venue pushes arrives when the venue sends
/// it, so an interval on it would be one EXI does not serve.
fn refresh_interval(
    admission: &exi_contract::PublicFeedAdmission,
    demand: &v1::FeedDemand,
) -> Result<Option<Duration>, Refusal> {
    let Some(interval) = &demand.refresh_interval else {
        if read_over_rest(admission)
            && admission
                .transport_parameters()
                .snapshot_cadence()
                .is_none()
        {
            return Err(Refusal::RefreshRequired);
        }
        return Ok(None);
    };
    if !read_over_rest(admission) {
        return Err(Refusal::RefreshNotTaken);
    }
    Ok(Some(duration_from_contract(interval)))
}

/// A validated contract duration.
pub(crate) fn duration_from_contract(duration: &v1::Duration) -> Duration {
    let value = duration.duration_value;
    match v1::TimeUnit::try_from(duration.unit) {
        Ok(v1::TimeUnit::Nanoseconds) => Duration::from_nanos(value),
        Ok(v1::TimeUnit::Microseconds) => Duration::from_micros(value),
        Ok(v1::TimeUnit::Milliseconds) => Duration::from_millis(value),
        Ok(v1::TimeUnit::Seconds) => Duration::from_secs(value),
        _ => unreachable!("validated duration has a known unit"),
    }
}

/// Recompute classes and periodic acquisition lifetimes on every demand
/// change, even when the poller's watch notifications coalesce.
fn refresh_derived(state: &mut DemandState) {
    let mut classes = HashMap::<v1::FeedKey, ClassifiedFeed>::new();
    let mut shortest = HashMap::<v1::FeedKey, Duration>::new();
    for stream in state.streams.values() {
        for (feed_key, interval) in &stream.refresh_intervals {
            shortest
                .entry(feed_key.clone())
                .and_modify(|current| *current = (*current).min(*interval))
                .or_insert(*interval);
        }
    }
    let mut periodic = HashMap::new();
    for (class, feeds) in source_demands(state) {
        for feed_key in feeds {
            let entry = classes.entry(feed_key.clone()).or_insert(ClassifiedFeed {
                class,
                venue: crate::market_stream::feed_venue(feed_key),
            });
            if class == DemandClass::Trading {
                entry.class = DemandClass::Trading;
            }
            let admission =
                validate_public_feed_parameters(feed_key).expect("demand contains admitted feeds");
            if !read_over_rest(&admission) {
                continue;
            }
            let key_cadence = admission
                .transport_parameters()
                .snapshot_cadence()
                .map(duration_from_contract);
            let interval = key_cadence
                .into_iter()
                .chain(shortest.get(feed_key).copied())
                .min();
            if let Some(interval) = interval {
                let connection_epoch = state
                    .periodic_feeds
                    .get(feed_key)
                    .map_or(state.generation, |feed| feed.connection_epoch);
                periodic
                    .entry(feed_key.clone())
                    .or_insert_with(|| PeriodicFeedDemand {
                        feed_key: feed_key.clone(),
                        interval,
                        connection_epoch,
                    });
            }
        }
    }
    state.feed_classes = classes;
    state.periodic_feeds = periodic;
    let DemandState {
        feed_resyncs,
        feed_classes,
        ..
    } = state;
    feed_resyncs.retain(|feed_key, _| feed_classes.contains_key(feed_key));
}

/// Union of one venue's feeds over every stream and book, trading feeds first.
/// First appearance within each class wins, so the union is stable across calls.
fn union_of_demands(state: &DemandState, venue: i32) -> EffectiveDemand {
    let mut union = Vec::new();
    let mut seen = HashSet::new();
    for (_, feeds) in source_demands(state) {
        for feed_key in feeds {
            if crate::market_stream::feed_venue(feed_key) != venue {
                continue;
            }
            if seen.insert(feed_key.clone()) {
                union.push(feed_key.clone());
            }
        }
    }
    union.sort_by_key(|feed| {
        state
            .feed_classes
            .get(feed)
            .is_none_or(|entry| entry.class != DemandClass::Trading)
    });
    EffectiveDemand {
        generation: state.generation,
        feed_keys: union,
    }
}

fn source_demands(state: &DemandState) -> impl Iterator<Item = (DemandClass, &[v1::FeedKey])> {
    state
        .streams
        .values()
        .map(|stream| (stream.class, stream.feeds.as_slice()))
        .chain(
            state
                .books
                .values()
                .map(|book| (book.class, book.feeds.as_slice())),
        )
}

fn advance_generation(state: &mut DemandState) -> Result<(), DemandError> {
    state.generation = state
        .generation
        .checked_add(1)
        .ok_or(DemandError::EffectiveGenerationExhausted)?;
    Ok(())
}
