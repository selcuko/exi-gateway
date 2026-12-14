use crate::clock::WallClock;
use crate::config_types::{RestShare, VenueConfig};
use crate::log_throttle::LogThrottle;
use crate::transport_facts::TransportFacts;
use crate::{
    AdmissionRejectionReason, BudgetDefinition, BudgetKey, BudgetMode, RequestBudgetCosts,
    RequestScope, RestScheduler, RestWorkClass, SafetyReservations, ScheduledRequest,
    SchedulerConfig, SchedulerConfigError, SchedulerError, SchedulerRequestError,
};
use exi_contract::v1;
use exi_contract::ValidateContract;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::watch;
use tokio::time::Instant;
use url::Url;

/// The venue's own count of the request weight it charged this minute, read
/// from one answer's header, for the market whose API answered.
#[derive(Debug, Default)]
pub struct RateFeedback {
    pub request_usage: Option<(v1::MarketType, u64)>,
}

/// The delay explicitly supplied by the venue's Retry-After header, in seconds.
/// Missing or unsupported header values do not establish a deferral deadline.
#[must_use]
pub fn retry_after_duration(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_secs)
}

const RATE_CACHE_VERSION: u32 = 6;
/// Coalescing window for rate-cache persistence.
const RATE_CACHE_WRITE_DEBOUNCE: Duration = Duration::from_secs(1);
const TRANSPORT_PROBE_BASE_BACKOFF: Duration = Duration::from_millis(500);
const TRANSPORT_PROBE_MAX_BACKOFF: Duration = Duration::from_secs(60);
const TRANSPORT_SUMMARY_LOG_INTERVAL_MILLIS: u64 = 5_000;
/// Drained worker name, reported like every other EXI runtime service.
pub const SERVICE_RATE_CACHE_WRITER: &str = "rate-cache writer";

pub(crate) fn process_elapsed_millis() -> u64 {
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    START
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_millis() as u64
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RestOrigin(String);

impl RestOrigin {
    pub fn from_url(url: &Url) -> Result<Self, RestAuthorityError> {
        if !matches!(url.scheme(), "http" | "https") {
            return Err(RestAuthorityError::InvalidOrigin);
        }
        let host = url.host_str().ok_or(RestAuthorityError::InvalidOrigin)?;
        let port = url
            .port_or_known_default()
            .ok_or(RestAuthorityError::InvalidOrigin)?;
        let host = if host.contains(':') {
            format!("[{host}]")
        } else {
            host.to_owned()
        };
        Ok(Self(format!("{}://{host}:{port}", url.scheme())))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthenticatedTransportRequestKind {
    ReadOnly,
    Mutation,
}

impl AuthenticatedTransportRequestKind {
    const fn is_read_only(self) -> bool {
        matches!(self, Self::ReadOnly)
    }
}

/// Which of EXI's two kinds of authenticated work is asking for one origin.
///
/// This is the explicit origin signal each call site declares about itself. It
/// is deliberately not the caller's informational client id and not the HTTP
/// method: one client id issues both kinds of work, and a mutation is a
/// consumer command while a read may be either kind. The distinction decides
/// who may be deferred and who may hold the origin's recovery probe lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthenticatedTransportCallOrigin {
    /// A consumer command or read. It is attempted and answered with the
    /// venue's or transport's actual fact; only an unexpired venue-issued
    /// deferral may defer it, and it never becomes an internal probe.
    Consumer,
    /// EXI's own recovery work: private-session upkeep, clock repair, startup
    /// and repair reads, and the recovery probe itself. The origin's single
    /// bounded probe lane and EXI's own estimates pace it.
    ExiRecovery,
}

impl AuthenticatedTransportCallOrigin {
    #[must_use]
    pub const fn is_consumer(self) -> bool {
        matches!(self, Self::Consumer)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TransportCircuitDisposition {
    Healthy,
    Open,
    Probing,
}

#[derive(Debug)]
struct TransportCircuit {
    disposition: TransportCircuitDisposition,
    generation: u64,
    incident_id: Option<String>,
    next_probe_epoch_ms: Option<i64>,
    next_probe_mono: Option<Instant>,
    failure_attempt: u32,
    opened_epoch_ms: i64,
    last_failure_phase: Option<crate::venue::AuthenticatedTransportFailurePhase>,
    failed_count: u64,
    /// EXI's own recovery work deferred to the origin's probe lane.
    suppressed_count: u64,
    /// Consumer attempts carried through containment, counted apart from the
    /// internal work EXI deferred.
    consumer_attempt_count: u64,
    probe_in_flight: bool,
    summary_log: LogThrottle,
}

impl Default for TransportCircuit {
    fn default() -> Self {
        Self {
            disposition: TransportCircuitDisposition::Healthy,
            generation: 0,
            incident_id: None,
            next_probe_epoch_ms: None,
            next_probe_mono: None,
            failure_attempt: 0,
            opened_epoch_ms: 0,
            last_failure_phase: None,
            failed_count: 0,
            suppressed_count: 0,
            consumer_attempt_count: 0,
            probe_in_flight: false,
            summary_log: LogThrottle::new(TRANSPORT_SUMMARY_LOG_INTERVAL_MILLIS),
        }
    }
}

/// A deferral the venue itself issued: its own statement not to send until a
/// stated time, kept with the evidence it arrived with. EXI's local estimates
/// are never stored here, and this record is the only thing that may defer a
/// consumer call, on the authenticated and public paths alike.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct VenueDeferral {
    /// The exact authenticated origin the statement arrived on. A
    /// credential-free public read states no origin.
    pub origin: Option<String>,
    pub venue: i32,
    pub market_type: i32,
    /// The account the statement named, for an authenticated statement.
    pub account_uid: Option<String>,
    /// The venue's own code, kind, or text for the refusal, verbatim.
    pub venue_evidence: String,
    pub retry_after_ms: u64,
    pub observed_at_epoch_ms: i64,
    pub expires_at_epoch_ms: i64,
    #[serde(skip, default = "Instant::now")]
    expires_at_mono: Instant,
}

#[derive(Debug, Default)]
struct IpBans {
    /// Keyed by venue and market: a ban covers the market whose host stated it.
    by_scope: BTreeMap<(i32, i32), VenueDeferral>,
    path: Option<PathBuf>,
}

/// An endpoint's published request window, separate from request weight.
#[derive(Debug, Clone, Copy)]
pub struct PublicRatePool {
    pub name: &'static str,
    pub requests: usize,
    pub window: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum AuthenticatedDeferralScope {
    Origin,
    OrderCount {
        venue: i32,
        account_uid: String,
        market_type: i32,
    },
}

impl AuthenticatedDeferralScope {
    fn order_count(account: &v1::AccountIdentity, market_type: v1::MarketType) -> Self {
        Self::OrderCount {
            venue: account.venue,
            account_uid: account.account_uid.clone(),
            market_type: market_type as i32,
        }
    }
}

impl std::fmt::Display for VenueDeferral {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let scope = match (&self.origin, &self.account_uid) {
            (Some(origin), Some(account)) => format!("{origin} deferred account {account}"),
            _ => format!(
                "the venue deferred a public read for venue {} market {}",
                self.venue, self.market_type
            ),
        };
        write!(
            formatter,
            "{scope} until {} (observed {}): {}",
            self.expires_at_epoch_ms, self.observed_at_epoch_ms, self.venue_evidence
        )
    }
}

impl VenueDeferral {
    #[must_use]
    pub fn remaining(&self, now: Instant) -> Duration {
        self.expires_at_mono.saturating_duration_since(now)
    }
}

/// The venue's last stated minute usage per venue and market, kept so a
/// restart inside the same minute starts from the venue's count.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct PersistedRateState {
    #[serde(default)]
    version: u32,
    #[serde(default)]
    used_weight_1m: BTreeMap<String, PersistedRateUsage>,
}

impl Default for PersistedRateState {
    fn default() -> Self {
        Self {
            version: RATE_CACHE_VERSION,
            used_weight_1m: BTreeMap::new(),
        }
    }
}

fn rate_usage_key(venue: v1::ExiVenue, market_type: v1::MarketType) -> String {
    format!("{venue:?}:{market_type:?}")
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
struct PersistedRateUsage {
    minute: u64,
    used: u64,
}

#[derive(Debug, Default)]
struct ObservedRateState {
    persisted: PersistedRateState,
    path: Option<PathBuf>,
}

#[derive(Debug)]
struct DecayingBudget {
    trading_active: bool,
    used_units: u64,
    /// Local weight scaled by the share divisor, so its refill can retain
    /// fractional units without rounding the venue's decay rate to zero.
    history_used_units: u64,
    capacity_units: u64,
    units_per_point: u64,
    decay_units_per_ms: u64,
    observed_at: Instant,
    share: RestShare,
}

impl DecayingBudget {
    fn new(
        capacity_units: u64,
        units_per_point: u64,
        decay_units_per_ms: u64,
        share: RestShare,
    ) -> Self {
        Self {
            trading_active: false,
            used_units: 0,
            history_used_units: 0,
            capacity_units,
            units_per_point,
            decay_units_per_ms,
            observed_at: Instant::now(),
            share,
        }
    }

    fn decay(&mut self, now: Instant) {
        let elapsed_ms = u64::try_from(now.saturating_duration_since(self.observed_at).as_millis())
            .unwrap_or(u64::MAX);
        self.used_units = self
            .used_units
            .saturating_sub(elapsed_ms.saturating_mul(self.decay_units_per_ms));
        self.history_used_units = self
            .history_used_units
            .saturating_sub(elapsed_ms.saturating_mul(self.decay_units_per_ms));
        self.observed_at = now;
    }

    fn capacity_for(&self, class: RestWorkClass) -> u64 {
        let headroom = u64::from(self.share.trading_headroom_divisor.get());
        if class == RestWorkClass::HistoricalBackfill {
            let share = self.capacity_units / u64::from(self.share.ip_share_divisor.get());
            share - share / headroom
        } else if self.trading_active && class == RestWorkClass::PublicSupplement {
            self.capacity_units - self.capacity_units / headroom
        } else {
            self.capacity_units
        }
    }

    fn excess(&self, points: u32, class: RestWorkClass) -> u64 {
        let units = u64::from(points) * self.units_per_point;
        let projected = self.used_units.saturating_add(units);
        let capacity = self.capacity_for(class);
        let excess = projected.saturating_sub(capacity);
        if class == RestWorkClass::HistoricalBackfill {
            let divisor = u64::from(self.share.ip_share_divisor.get());
            excess.max(
                self.history_used_units
                    .saturating_add(units.saturating_mul(divisor))
                    .saturating_sub(capacity.saturating_mul(divisor)),
            )
        } else {
            excess
        }
    }

    fn observe(&mut self, now: Instant, points: u32, class: RestWorkClass) -> Option<Duration> {
        self.decay(now);
        let excess = self.excess(points, class);
        if excess > 0 {
            let wait_ms =
                excess.saturating_add(self.decay_units_per_ms - 1) / self.decay_units_per_ms;
            return Some(Duration::from_millis(wait_ms.max(1)));
        }
        self.charge(now, points);
        None
    }

    fn exhaust(&mut self, now: Instant) {
        self.decay(now);
        self.used_units = self.capacity_units;
    }

    /// Records the attempt whatever the pool holds, saturating at capacity.
    /// Used where EXI's own estimate must not refuse the request: the pool
    /// still reports the pressure it measured, and the venue's own reply
    /// decides the outcome.
    fn charge(&mut self, now: Instant, points: u32) {
        self.decay(now);
        self.history_used_units = self.history_used_units.saturating_add(
            (u64::from(points) * self.units_per_point)
                .saturating_mul(u64::from(self.share.ip_share_divisor.get())),
        );
        self.used_units = self
            .used_units
            .saturating_add(u64::from(points).saturating_mul(self.units_per_point))
            .min(self.capacity_units);
    }
}

type DecayingBudgetKey = (i32, i32, i32);

/// A decaying point pool a venue meters REST usage with, declared per venue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecayingRateLimitDefinition {
    pub market_type: v1::MarketType,
    pub kind: v1::RateLimitWindowKind,
    pub capacity_units: u64,
    pub units_per_point: u64,
    pub decay_units_per_ms: u64,
}

/// A separately metered authenticated API pool declared by the venue adapter.
#[derive(Debug, Clone, Copy)]
pub struct AuthenticatedRatePool {
    pub name: &'static str,
    pub capacity_units: u64,
    pub units_per_point: u64,
    pub decay_units_per_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VenueRestRateLimits {
    pub venue: v1::ExiVenue,
    pub shared_capacity: u32,
    pub spot_capacity: u32,
    pub futures_capacity: u32,
    pub window: Duration,
    mode: BudgetMode,
    decaying: [Option<DecayingRateLimitDefinition>; 3],
}

impl VenueRestRateLimits {
    pub fn new(
        venue: v1::ExiVenue,
        shared_capacity: u32,
        spot_capacity: u32,
        futures_capacity: u32,
        window: Duration,
    ) -> Result<Self, RestAuthorityError> {
        if venue == v1::ExiVenue::Unspecified {
            return Err(RestAuthorityError::InvalidRateLimit(
                "REST rate limit has an unspecified venue",
            ));
        }
        if shared_capacity <= 4 {
            return Err(RestAuthorityError::InvalidRateLimit(
                "shared REST capacity must exceed the four safety reservations",
            ));
        }
        if spot_capacity <= 4 || futures_capacity <= 4 {
            return Err(RestAuthorityError::InvalidRateLimit(
                "REST endpoint capacities must exceed the four safety reservations",
            ));
        }
        if window.is_zero() {
            return Err(RestAuthorityError::InvalidRateLimit(
                "REST rate-limit window must be positive",
            ));
        }
        Ok(Self {
            venue,
            shared_capacity,
            spot_capacity,
            futures_capacity,
            window,
            mode: BudgetMode::VenueWindow,
            decaying: [None; 3],
        })
    }

    fn with_decaying(mut self, definitions: [Option<DecayingRateLimitDefinition>; 3]) -> Self {
        self.decaying = definitions;
        self.mode = BudgetMode::Concurrent;
        self
    }
}

#[derive(Debug, Error)]
pub enum RestAuthorityError {
    #[error("REST request was rejected by the bounded scheduler: {0:?}")]
    Admission(AdmissionRejectionReason),
    #[error("EXI postponed its own request until its rate estimate refills")]
    RateLimited { retry_after: Duration },
    #[error("REST request identifier space is exhausted")]
    RequestIdExhausted,
    #[error("REST authority state lock was poisoned")]
    LockPoisoned,
    #[error("REST rate-limit window arithmetic overflowed")]
    WindowOverflow,
    #[error("REST rate-limit configuration is invalid: {0}")]
    InvalidRateLimit(&'static str),
    #[error("authenticated REST origin is invalid")]
    InvalidOrigin,
    #[error("could not persist the venue IP ban: {0}")]
    IpBanPersistence(std::io::Error),
    #[error("authenticated REST origin is transport-contained")]
    TransportContained {
        incident: Box<v1::AuthenticatedTransportIncidentRef>,
        retry_after: Duration,
    },
    #[error("the venue deferred the request: {deferral}")]
    VenueDeferred { deferral: Box<VenueDeferral> },
    #[error(transparent)]
    SchedulerConfig(#[from] SchedulerConfigError),
    #[error(transparent)]
    SchedulerRequest(#[from] SchedulerRequestError),
    #[error(transparent)]
    Scheduler(#[from] SchedulerError),
}

struct WindowBudget {
    key: BudgetKey,
    venue: v1::ExiVenue,
    window: Duration,
    resets_at: Instant,
}

/// Requests EXI admitted to one venue's REST path, and their weight.
#[derive(Default)]
struct VenueRestCount {
    requests: AtomicU64,
    weight: AtomicU64,
}

/// What EXI's REST accounting holds now, for its measurement endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestMeasurements {
    /// Requests and weight admitted per venue since EXI started.
    pub venues: Vec<(v1::ExiVenue, u64, u64)>,
    pub windows: Vec<RestWindowReading>,
    pub decaying: Vec<RestDecayingReading>,
}

/// One budget window EXI counts against, as it stands now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestWindowReading {
    pub key: BudgetKey,
    pub capacity: u32,
    pub used: u32,
    pub reserved: u32,
    pub window: Duration,
    pub resets_in: Duration,
}

/// One decaying point pool a venue meters, as it stands now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestDecayingReading {
    pub venue: v1::ExiVenue,
    pub market_type: v1::MarketType,
    pub kind: v1::RateLimitWindowKind,
    pub used_units: u64,
    pub capacity_units: u64,
    pub units_per_point: u64,
    pub decay_units_per_ms: u64,
}

struct RestAuthorityState {
    scheduler: RestScheduler,
    windows: Vec<WindowBudget>,
    /// Kept to register the budgets of an account EXI serves after boot.
    limits: BTreeMap<i32, VenueRestRateLimits>,
    reservations: SafetyReservations,
}

impl RestAuthorityState {
    fn refill_due(&mut self, now: Instant) -> Result<(), RestAuthorityError> {
        for budget in &mut self.windows {
            if now < budget.resets_at {
                continue;
            }
            self.scheduler.refill_venue_window(&budget.key)?;
            while budget.resets_at <= now {
                budget.resets_at = budget
                    .resets_at
                    .checked_add(budget.window)
                    .ok_or(RestAuthorityError::WindowOverflow)?;
            }
        }
        Ok(())
    }

    fn retry_after(&self, key: &BudgetKey, now: Instant) -> Duration {
        self.windows
            .iter()
            .find(|window| &window.key == key)
            .map(|window| window.resets_at.saturating_duration_since(now))
            .unwrap_or(Duration::from_secs(1))
            .max(Duration::from_millis(1))
    }
}

struct RestAuthorityInner {
    egress_ip: IpAddr,
    state: Mutex<RestAuthorityState>,
    observed_rate_state: Mutex<ObservedRateState>,
    decaying_rate_state: Mutex<BTreeMap<DecayingBudgetKey, DecayingBudget>>,
    authenticated_pools: Mutex<BTreeMap<(i32, String, String), DecayingBudget>>,
    transport_circuits: Mutex<BTreeMap<RestOrigin, TransportCircuit>>,
    /// The venue's own statements not to send until a stated time, keyed by the
    /// exact origin and the scope the venue's refusal names. Process-local like
    /// the circuits: a restart re-derives both from live attempts.
    venue_deferrals: Mutex<BTreeMap<(RestOrigin, AuthenticatedDeferralScope), VenueDeferral>>,
    /// The same statements for the credential-free public path, keyed by the
    /// venue and market the read addressed.
    public_venue_deferrals: Mutex<BTreeMap<(i32, i32), VenueDeferral>>,
    ip_bans: Mutex<IpBans>,
    public_pools: Mutex<BTreeMap<(i32, &'static str), VecDeque<Instant>>>,
    next_request_id: AtomicU64,
    // Clearable, not a OnceLock: a dead writer must fall back to the
    // synchronous write rather than silently stop persisting.
    rate_cache_writer: Mutex<Option<watch::Sender<Arc<Vec<u8>>>>>,
    transport_facts: Arc<TransportFacts>,
    /// One entry per configured venue, fixed at construction.
    venue_counts: BTreeMap<i32, VenueRestCount>,
    venue_inputs: Arc<crate::venue_inputs::VenueInputs>,
    /// Where the authority reads the time since the Unix epoch: the stated
    /// deadlines it keeps and persists, and the times it publishes.
    wall: WallClock,
    share: RestShare,
}

#[derive(Clone)]
pub struct RestAuthority {
    inner: Arc<RestAuthorityInner>,
}

impl RestAuthority {
    pub fn venue_inputs(&self) -> &Arc<crate::venue_inputs::VenueInputs> {
        &self.inner.venue_inputs
    }

    /// The part of each venue's limits this authority spends.
    #[must_use]
    pub fn share(&self) -> RestShare {
        self.inner.share
    }

    /// The wall clock this authority reads.
    #[must_use]
    pub fn wall_clock(&self) -> WallClock {
        self.inner.wall
    }

    fn epoch_ms(&self) -> Result<i64, RestAuthorityError> {
        self.inner
            .wall
            .epoch_ms()
            .map_err(|_| RestAuthorityError::WindowOverflow)
    }

    fn epoch_minute(&self) -> u64 {
        self.inner
            .wall
            .since_epoch()
            .map(|duration| duration.as_secs() / 60)
            .unwrap_or_default()
    }

    /// An authority that spends the default share, [`RestShare::default`].
    pub fn new(
        venues: &[VenueConfig],
        egress_ip: IpAddr,
        reservations: SafetyReservations,
        wall: WallClock,
    ) -> Result<Self, RestAuthorityError> {
        Self::with_share(
            venues,
            egress_ip,
            &[],
            RestShare::default(),
            reservations,
            wall,
        )
    }

    /// An authority over the venues' declared limits that spends `share` of
    /// them.
    pub fn with_share(
        venues: &[VenueConfig],
        egress_ip: IpAddr,
        accounts: &[v1::AccountIdentity],
        share: RestShare,
        reservations: SafetyReservations,
        wall: WallClock,
    ) -> Result<Self, RestAuthorityError> {
        let limits = venues
            .iter()
            .map(|venue| default_rate_limits(venue.venue))
            .collect::<Result<Vec<_>, _>>()?;
        Self::build(
            venues,
            egress_ip,
            limits,
            accounts,
            reservations,
            share,
            wall,
        )
    }

    pub fn new_with_authenticated_accounts(
        venues: &[VenueConfig],
        egress_ip: IpAddr,
        accounts: &[v1::AccountIdentity],
        reservations: SafetyReservations,
        wall: WallClock,
    ) -> Result<Self, RestAuthorityError> {
        Self::with_share(
            venues,
            egress_ip,
            accounts,
            RestShare::default(),
            reservations,
            wall,
        )
    }

    pub fn with_rate_limits(
        venues: &[VenueConfig],
        egress_ip: IpAddr,
        limits: Vec<VenueRestRateLimits>,
        reservations: SafetyReservations,
        wall: WallClock,
    ) -> Result<Self, RestAuthorityError> {
        Self::with_rate_limits_and_accounts(venues, egress_ip, limits, &[], reservations, wall)
    }

    pub fn with_rate_limits_and_accounts(
        venues: &[VenueConfig],
        egress_ip: IpAddr,
        limits: Vec<VenueRestRateLimits>,
        accounts: &[v1::AccountIdentity],
        reservations: SafetyReservations,
        wall: WallClock,
    ) -> Result<Self, RestAuthorityError> {
        Self::build(
            venues,
            egress_ip,
            limits,
            accounts,
            reservations,
            RestShare::default(),
            wall,
        )
    }

    fn build(
        venues: &[VenueConfig],
        egress_ip: IpAddr,
        limits: Vec<VenueRestRateLimits>,
        accounts: &[v1::AccountIdentity],
        reservations: SafetyReservations,
        share: RestShare,
        wall: WallClock,
    ) -> Result<Self, RestAuthorityError> {
        let decaying_rate_state = build_decaying_rate_state(&limits, share)?;
        let state = build_scheduler(venues, egress_ip, limits, accounts, reservations, share)?;
        Ok(Self {
            inner: Arc::new(RestAuthorityInner {
                egress_ip,
                venue_inputs: Arc::default(),
                state: Mutex::new(state),
                observed_rate_state: Mutex::new(ObservedRateState::default()),
                decaying_rate_state: Mutex::new(decaying_rate_state),
                authenticated_pools: Mutex::new(BTreeMap::new()),
                transport_circuits: Mutex::new(BTreeMap::new()),
                venue_deferrals: Mutex::new(BTreeMap::new()),
                public_venue_deferrals: Mutex::new(BTreeMap::new()),
                ip_bans: Mutex::new(IpBans::default()),
                public_pools: Mutex::new(BTreeMap::new()),
                next_request_id: AtomicU64::new(1),
                rate_cache_writer: Mutex::new(None),
                transport_facts: Arc::new(TransportFacts::default()),
                venue_counts: venues
                    .iter()
                    .map(|venue| (venue.venue as i32, VenueRestCount::default()))
                    .collect(),
                wall,
                share,
            }),
        })
    }

    /// Requests and weight per venue, and every budget window and decaying pool
    /// as it stands now. Reading rolls a window whose reset time has passed,
    /// as an admission would.
    pub fn measurements(&self) -> Result<RestMeasurements, RestAuthorityError> {
        let venues = self
            .inner
            .venue_counts
            .iter()
            .filter_map(|(venue, count)| {
                Some((
                    v1::ExiVenue::try_from(*venue).ok()?,
                    count.requests.load(Ordering::Relaxed),
                    count.weight.load(Ordering::Relaxed),
                ))
            })
            .collect();
        let now = Instant::now();
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        state.refill_due(now)?;
        let windows = state
            .windows
            .iter()
            .filter_map(|window| {
                let total = state.scheduler.budget_total_snapshot(&window.key)?;
                Some(RestWindowReading {
                    key: window.key.clone(),
                    capacity: total.capacity,
                    used: total.used,
                    reserved: total.reserved,
                    window: window.window,
                    resets_in: window.resets_at.saturating_duration_since(now),
                })
            })
            .collect();
        drop(state);
        let mut pools = self
            .inner
            .decaying_rate_state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let decaying = pools
            .iter_mut()
            .filter_map(|(&(venue, market_type, kind), pool)| {
                pool.decay(now);
                Some(RestDecayingReading {
                    venue: v1::ExiVenue::try_from(venue).ok()?,
                    market_type: v1::MarketType::try_from(market_type).ok()?,
                    kind: v1::RateLimitWindowKind::try_from(kind).ok()?,
                    used_units: pool.used_units,
                    capacity_units: pool.capacity_units,
                    units_per_point: pool.units_per_point,
                    decay_units_per_ms: pool.decay_units_per_ms,
                })
            })
            .collect();
        Ok(RestMeasurements {
            venues,
            windows,
            decaying,
        })
    }

    fn count_admission(&self, venue: v1::ExiVenue, weight: u32) {
        if let Some(count) = self.inner.venue_counts.get(&(venue as i32)) {
            count.requests.fetch_add(1, Ordering::Relaxed);
            count.weight.fetch_add(u64::from(weight), Ordering::Relaxed);
        }
    }

    /// Register the REST budgets of an account EXI begins serving after boot.
    /// Budgets the account already has keep their state.
    pub fn register_authenticated_account(
        &self,
        account: &v1::AccountIdentity,
    ) -> Result<(), RestAuthorityError> {
        account.validate_contract().map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account identity is invalid")
        })?;
        let venue = v1::ExiVenue::try_from(account.venue).map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account venue is invalid")
        })?;
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let limit =
            *state
                .limits
                .get(&account.venue)
                .ok_or(RestAuthorityError::InvalidRateLimit(
                    "authenticated account names a venue without a compiled adapter",
                ))?;
        let reservations = state.reservations;
        for key in account_budget_keys(venue, &account.account_uid) {
            let definition = BudgetDefinition::new(
                key.clone(),
                limit.shared_capacity,
                limit.mode,
                reservations,
            )?;
            if state.scheduler.add_budget(&definition) && limit.mode == BudgetMode::VenueWindow {
                state.windows.push(WindowBudget {
                    key,
                    venue,
                    window: limit.window,
                    resets_at: Instant::now()
                        .checked_add(limit.window)
                        .ok_or(RestAuthorityError::WindowOverflow)?,
                });
            }
        }
        Ok(())
    }

    /// The process's transport facts. Containment and deferrals are published
    /// here; the rest of EXI publishes its own facts to the same set.
    #[must_use]
    pub fn transport_facts(&self) -> &Arc<TransportFacts> {
        &self.inner.transport_facts
    }

    /// Loads the durable rate cache and hands back the writer worker, which the
    /// caller must register in the shutdown-drained worker set. Until it runs,
    /// persistence stays on the synchronous path.
    #[must_use = "the rate-cache writer must join the shutdown-drained worker set"]
    pub fn attach_persistent_rate_cache(
        &self,
        path: impl AsRef<Path>,
    ) -> Result<RateCacheWriter, RestAuthorityError> {
        let path = path.as_ref().to_path_buf();
        let mut persisted = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| {
                RestAuthorityError::InvalidRateLimit("persistent rate cache is invalid")
            })?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                PersistedRateState::default()
            }
            Err(_) => {
                return Err(RestAuthorityError::InvalidRateLimit(
                    "persistent rate cache is unreadable",
                ));
            }
        };
        if persisted.version != RATE_CACHE_VERSION {
            persisted = PersistedRateState::default();
        }
        let parent = path.parent().ok_or(RestAuthorityError::InvalidRateLimit(
            "persistent rate cache has no parent",
        ))?;
        std::fs::create_dir_all(parent).map_err(|_| {
            RestAuthorityError::InvalidRateLimit("persistent rate cache directory is unavailable")
        })?;
        self.attach_ip_bans(parent.join("rest-ip-bans.json"))?;
        let mut state = self
            .inner
            .observed_rate_state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let current_minute = self.epoch_minute();
        let current_used = crate::venue_registry::declarations()
            .flat_map(|declaration| {
                [v1::MarketType::Spot, v1::MarketType::Futures]
                    .into_iter()
                    .map(move |market_type| (declaration.venue, market_type))
            })
            .filter_map(|(venue, market_type)| {
                persisted
                    .used_weight_1m
                    .get(&rate_usage_key(venue, market_type))
                    .filter(|usage| usage.minute == current_minute)
                    .map(|usage| (venue, market_type, usage.used))
            })
            .collect::<Vec<_>>();
        state.persisted = persisted;
        state.path = Some(path.clone());
        drop(state);
        for (venue, market_type, used) in current_used {
            self.observe_endpoint_usage(venue, market_type, used)?;
        }
        Ok(RateCacheWriter {
            authority: self.clone(),
            path,
        })
    }

    fn install_rate_cache_writer(&self, sender: watch::Sender<Arc<Vec<u8>>>) {
        if let Ok(mut writer) = self.inner.rate_cache_writer.lock() {
            *writer = Some(sender);
        }
    }

    fn attach_ip_bans(&self, path: PathBuf) -> Result<(), RestAuthorityError> {
        let stored: Vec<VenueDeferral> = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| {
                RestAuthorityError::InvalidRateLimit("persistent IP bans are invalid")
            })?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(RestAuthorityError::IpBanPersistence(error)),
        };
        let mut bans: BTreeMap<(i32, i32), VenueDeferral> = stored
            .into_iter()
            .map(|ban| ((ban.venue, ban.market_type), ban))
            .collect();
        let now_epoch_ms = self.epoch_ms()?;
        let now = Instant::now();
        bans.retain(|_, ban| ban.expires_at_epoch_ms > now_epoch_ms);
        for ban in bans.values_mut() {
            let remaining_ms = u64::try_from(ban.expires_at_epoch_ms - now_epoch_ms)
                .map_err(|_| RestAuthorityError::WindowOverflow)?;
            ban.expires_at_mono = now
                .checked_add(Duration::from_millis(remaining_ms))
                .ok_or(RestAuthorityError::WindowOverflow)?;
            self.publish_deferral(ban, v1::VenueDeferralScope::Public, None);
        }
        *self
            .inner
            .ip_bans
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)? = IpBans {
            by_scope: bans,
            path: Some(path),
        };
        Ok(())
    }

    /// A venue IP ban stops public and signed work on this egress alike, for
    /// the market whose host stated it. Persist before returning; the
    /// rate-usage writer must not delay a ban.
    pub fn record_ip_ban(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        retry_after: Duration,
        venue_evidence: &str,
    ) -> Result<(), RestAuthorityError> {
        let now = Instant::now();
        let observed_at_epoch_ms = self.epoch_ms()?;
        let retry_after_ms = i64::try_from(retry_after.as_millis())
            .map_err(|_| RestAuthorityError::WindowOverflow)?;
        let expires_at_epoch_ms = observed_at_epoch_ms
            .checked_add(retry_after_ms)
            .ok_or(RestAuthorityError::WindowOverflow)?;
        let mut bans = self
            .inner
            .ip_bans
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let scope = (venue as i32, market_type as i32);
        if bans
            .by_scope
            .get(&scope)
            .is_some_and(|ban| ban.expires_at_epoch_ms >= expires_at_epoch_ms)
        {
            return Ok(());
        }
        let ban = VenueDeferral {
            origin: None,
            venue: venue as i32,
            market_type: market_type as i32,
            account_uid: None,
            venue_evidence: venue_evidence.to_owned(),
            retry_after_ms: retry_after_ms as u64,
            observed_at_epoch_ms,
            expires_at_epoch_ms,
            expires_at_mono: now
                .checked_add(retry_after)
                .ok_or(RestAuthorityError::WindowOverflow)?,
        };
        self.publish_deferral(&ban, v1::VenueDeferralScope::Public, None);
        bans.by_scope.insert(scope, ban);
        if let Some(path) = &bans.path {
            let temporary = path.with_extension(format!("tmp-{}", process_write_tag()));
            let file =
                std::fs::File::create(&temporary).map_err(RestAuthorityError::IpBanPersistence)?;
            let stored: Vec<&VenueDeferral> = bans.by_scope.values().collect();
            serde_json::to_writer(&file, &stored).map_err(|error| {
                RestAuthorityError::IpBanPersistence(std::io::Error::other(error))
            })?;
            file.sync_all()
                .map_err(RestAuthorityError::IpBanPersistence)?;
            std::fs::rename(temporary, path).map_err(RestAuthorityError::IpBanPersistence)?;
        }
        Ok(())
    }

    fn check_ip_ban(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
    ) -> Result<(), RestAuthorityError> {
        let scope = (venue as i32, market_type as i32);
        let mut bans = self
            .inner
            .ip_bans
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        if let Some(ban) = bans.by_scope.get(&scope) {
            if ban.expires_at_mono > Instant::now() {
                return Err(RestAuthorityError::VenueDeferred {
                    deferral: Box::new(ban.clone()),
                });
            }
            bans.by_scope.remove(&scope);
        }
        Ok(())
    }

    /// Charge one request to the endpoint's own published IP window.
    fn acquire_history_permit(
        &self,
        client_id: &str,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        weight: u32,
        pool: Option<PublicRatePool>,
    ) -> Result<RestPermit, RestAuthorityError> {
        let acquire = || {
            self.acquire_public(
                client_id,
                RestWorkClass::HistoricalBackfill,
                venue,
                market_type,
                weight,
            )
        };
        let Some(pool) = pool else {
            return acquire();
        };
        self.check_ip_ban(venue, market_type)?;
        let mut pools = self
            .inner
            .public_pools
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let now = Instant::now();
        let requests = pools.entry((venue as i32, pool.name)).or_default();
        while requests
            .front()
            .is_some_and(|sent| now.duration_since(*sent) >= pool.window)
        {
            requests.pop_front();
        }
        let divisors = self.inner.share;
        let share = pool.requests / divisors.ip_share_divisor.get() as usize;
        let history_capacity = share - share / divisors.trading_headroom_divisor.get() as usize;
        if requests.len() >= history_capacity {
            // A share that rounds to no request admits no history.
            return Err(RestAuthorityError::RateLimited {
                retry_after: requests
                    .front()
                    .map_or(pool.window, |sent| pool.window - now.duration_since(*sent)),
            });
        }
        let permit = acquire()?;
        requests.push_back(now);
        Ok(permit)
    }

    /// Publication and clearing share this mutex, so no update can be published
    /// into a writer that is already gone.
    fn clear_rate_cache_writer(&self) {
        if let Ok(mut writer) = self.inner.rate_cache_writer.lock() {
            writer.take();
        }
    }

    fn persist_rate_cache(&self, path: &Path, bytes: Vec<u8>) {
        match self.inner.rate_cache_writer.lock() {
            Ok(writer) => match writer.as_ref() {
                Some(sender) => {
                    sender.send_replace(Arc::new(bytes));
                }
                None => write_rate_cache(path, &bytes),
            },
            Err(_) => write_rate_cache(path, &bytes),
        }
    }

    /// Sets the answering market's budget from the venue's own count, so EXI's
    /// estimate follows the venue after every answer. An answer carrying a
    /// lower count than one already seen in the same minute arrived out of
    /// order and changes nothing.
    pub fn observe_rate_feedback(
        &self,
        observation: &RateFeedback,
        venue: v1::ExiVenue,
    ) -> Result<(), RestAuthorityError> {
        let Some((market_type, used)) = observation.request_usage else {
            return Ok(());
        };
        let minute = self.epoch_minute();
        let key = rate_usage_key(venue, market_type);
        let mut rate_state = self
            .inner
            .observed_rate_state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let superseded = rate_state
            .persisted
            .used_weight_1m
            .get(&key)
            .is_some_and(|usage| usage.minute == minute && usage.used > used);
        if superseded {
            return Ok(());
        }
        rate_state
            .persisted
            .used_weight_1m
            .insert(key, PersistedRateUsage { minute, used });
        rate_state.persisted.version = RATE_CACHE_VERSION;
        if let (Some(path), Ok(bytes)) = (
            rate_state.path.as_ref(),
            serde_json::to_vec_pretty(&rate_state.persisted),
        ) {
            self.persist_rate_cache(path, bytes);
        }
        drop(rate_state);
        self.observe_endpoint_usage(venue, market_type, used)
    }

    fn observe_endpoint_usage(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        used: u64,
    ) -> Result<(), RestAuthorityError> {
        let key = BudgetKey::Endpoint {
            venue,
            endpoint_bucket: rest_endpoint_bucket(market_type).to_owned(),
        };
        self.inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?
            .scheduler
            .observe_venue_usage(&key, used)?;
        Ok(())
    }

    /// Acquires the origin for a consumer command or read.
    ///
    /// A consumer call is always attempted. The origin's circuit, EXI's own
    /// weight and order-rate estimates, and its scheduler headroom bound EXI's
    /// own recovery work only, and an unexpired venue-issued deferral is the
    /// one thing that defers this call. The permit reports the actual attempt
    /// so the caller answers with the venue's or transport's fact.
    pub fn acquire_authenticated_transport(
        &self,
        origin: &RestOrigin,
        request_kind: AuthenticatedTransportRequestKind,
    ) -> Result<AuthenticatedTransportPermit, RestAuthorityError> {
        self.acquire_origin_transport(
            origin,
            request_kind,
            AuthenticatedTransportCallOrigin::Consumer,
        )
    }

    /// Acquires the origin for EXI's own recovery work: private-session upkeep,
    /// clock repair, startup and repair reads, and the recovery probe.
    ///
    /// While the origin is contained, at most one read-only recovery call holds
    /// the probe lane after the monotonic backoff deadline, and every other
    /// recovery call shares it by being deferred. A mutation never serves as
    /// the probe, and a consumer call never waits behind this lane.
    pub fn acquire_recovery_transport(
        &self,
        origin: &RestOrigin,
        request_kind: AuthenticatedTransportRequestKind,
    ) -> Result<AuthenticatedTransportPermit, RestAuthorityError> {
        self.acquire_origin_transport(
            origin,
            request_kind,
            AuthenticatedTransportCallOrigin::ExiRecovery,
        )
    }

    /// Acquires the origin for the work origin the caller declares on its
    /// scope: a consumer command or read, or EXI's own maintenance work.
    pub fn acquire_transport_for_work_origin(
        &self,
        origin: &RestOrigin,
        request_kind: AuthenticatedTransportRequestKind,
        work_origin: AuthenticatedTransportCallOrigin,
    ) -> Result<AuthenticatedTransportPermit, RestAuthorityError> {
        if work_origin.is_consumer() {
            self.acquire_authenticated_transport(origin, request_kind)
        } else {
            self.acquire_recovery_transport(origin, request_kind)
        }
    }

    fn acquire_origin_transport(
        &self,
        origin: &RestOrigin,
        request_kind: AuthenticatedTransportRequestKind,
        call_origin: AuthenticatedTransportCallOrigin,
    ) -> Result<AuthenticatedTransportPermit, RestAuthorityError> {
        let now_mono = Instant::now();
        let now_epoch_ms = self.epoch_ms()?;
        // The venue's own statement outranks every local estimate: it defers
        // both kinds of work until it expires.
        if let Some(deferral) =
            self.unexpired_venue_deferral(origin, AuthenticatedDeferralScope::Origin, now_mono)?
        {
            return Err(RestAuthorityError::VenueDeferred {
                deferral: Box::new(deferral),
            });
        }
        let mut circuits = self
            .inner
            .transport_circuits
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let circuit = circuits.entry(origin.clone()).or_default();
        let probe = if call_origin.is_consumer() {
            // A consumer attempt is carried, counted apart from EXI's own
            // deferred and probe work, and never converted into a probe.
            circuit.consumer_attempt_count = circuit.consumer_attempt_count.saturating_add(1);
            false
        } else {
            match circuit.disposition {
                TransportCircuitDisposition::Healthy => false,
                TransportCircuitDisposition::Open
                    if request_kind.is_read_only()
                        && !circuit.probe_in_flight
                        && circuit
                            .next_probe_mono
                            .is_none_or(|deadline| now_mono >= deadline) =>
                {
                    circuit.disposition = TransportCircuitDisposition::Probing;
                    circuit.probe_in_flight = true;
                    self.publish_containment(origin, circuit, now_epoch_ms);
                    true
                }
                TransportCircuitDisposition::Open | TransportCircuitDisposition::Probing => {
                    circuit.suppressed_count = circuit.suppressed_count.saturating_add(1);
                    let next_probe_epoch_ms = circuit.next_probe_epoch_ms.unwrap_or(now_epoch_ms);
                    let retry_after =
                        circuit
                            .next_probe_mono
                            .map_or(Duration::from_millis(1), |deadline| {
                                deadline
                                    .saturating_duration_since(now_mono)
                                    .max(Duration::from_millis(1))
                            });
                    let incident = transport_incident_ref(
                        origin,
                        circuit.incident_id.as_deref().ok_or(
                            RestAuthorityError::InvalidRateLimit(
                                "open transport circuit has no incident identity",
                            ),
                        )?,
                        next_probe_epoch_ms,
                    )?;
                    if let Some(coalesced) = circuit.summary_log.admit() {
                        tracing::warn!(
                            origin = origin.as_str(),
                            incident_id = incident.incident_id.as_str(),
                            suppressed_count = circuit.suppressed_count,
                            consumer_attempts = circuit.consumer_attempt_count,
                            failed_count = circuit.failed_count,
                            coalesced,
                            operator_attention = "monitoring",
                            "authenticated REST transport containment summary"
                        );
                    }
                    return Err(RestAuthorityError::TransportContained {
                        incident: Box::new(incident),
                        retry_after,
                    });
                }
            }
        };
        Ok(AuthenticatedTransportPermit {
            authority: self.clone(),
            origin: origin.clone(),
            probe,
            call_origin,
            resolved: false,
        })
    }

    /// Records the venue's origin-wide statement not to send until
    /// `retry_after` has elapsed, with the evidence it arrived with.
    /// Account order-count refusals use `record_order_count_deferral` instead.
    pub fn record_venue_deferral(
        &self,
        origin: &RestOrigin,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        retry_after: Duration,
        venue_evidence: &str,
    ) -> Result<(), RestAuthorityError> {
        self.record_authenticated_deferral(
            origin,
            AuthenticatedDeferralScope::Origin,
            account,
            market_type,
            retry_after,
            venue_evidence,
        )
    }

    /// Records a venue refusal that names this account's new-order limit.
    /// It does not defer account reads, cancels, or another market.
    pub fn record_order_count_deferral(
        &self,
        origin: &RestOrigin,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        retry_after: Duration,
        venue_evidence: &str,
    ) -> Result<(), RestAuthorityError> {
        self.record_authenticated_deferral(
            origin,
            AuthenticatedDeferralScope::order_count(account, market_type),
            account,
            market_type,
            retry_after,
            venue_evidence,
        )
    }

    /// Called only for a request the venue declares consumes its order count.
    /// The ordinary transport entry separately enforces origin-wide bans.
    pub fn check_order_count_deferral(
        &self,
        origin: &RestOrigin,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
    ) -> Result<(), RestAuthorityError> {
        if let Some(deferral) = self.unexpired_venue_deferral(
            origin,
            AuthenticatedDeferralScope::order_count(account, market_type),
            Instant::now(),
        )? {
            return Err(RestAuthorityError::VenueDeferred {
                deferral: Box::new(deferral),
            });
        }
        Ok(())
    }

    fn record_authenticated_deferral(
        &self,
        origin: &RestOrigin,
        scope: AuthenticatedDeferralScope,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        retry_after: Duration,
        venue_evidence: &str,
    ) -> Result<(), RestAuthorityError> {
        account.validate_contract().map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account identity is invalid")
        })?;
        if venue_evidence.trim().is_empty() {
            return Err(RestAuthorityError::InvalidRateLimit(
                "venue deferral carries no venue evidence",
            ));
        }
        let now_mono = Instant::now();
        let now_epoch_ms = self.epoch_ms()?;
        if retry_after.is_zero() {
            return Ok(());
        }
        let retry_after_ms = i64::try_from(retry_after.as_millis())
            .map_err(|_| RestAuthorityError::WindowOverflow)?;
        let expires_at_epoch_ms = now_epoch_ms
            .checked_add(retry_after_ms)
            .ok_or(RestAuthorityError::WindowOverflow)?;
        let expires_at_mono = now_mono
            .checked_add(retry_after)
            .ok_or(RestAuthorityError::WindowOverflow)?;
        let deferral = VenueDeferral {
            origin: Some(origin.as_str().to_owned()),
            venue: account.venue,
            market_type: market_type as i32,
            account_uid: Some(account.account_uid.clone()),
            venue_evidence: venue_evidence.to_owned(),
            retry_after_ms: u64::try_from(retry_after_ms)
                .map_err(|_| RestAuthorityError::WindowOverflow)?,
            observed_at_epoch_ms: now_epoch_ms,
            expires_at_epoch_ms,
            expires_at_mono,
        };
        let mut deferrals = self
            .inner
            .venue_deferrals
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        // A later statement can only lengthen the venue's window, never shorten
        // one a prior refusal already stated.
        let fact_scope = match scope {
            AuthenticatedDeferralScope::Origin => v1::VenueDeferralScope::Origin,
            AuthenticatedDeferralScope::OrderCount { .. } => v1::VenueDeferralScope::OrderCount,
        };
        let key = (origin.clone(), scope);
        let replace = deferrals
            .get(&key)
            .is_none_or(|current| current.expires_at_mono < expires_at_mono);
        if replace {
            self.publish_deferral(
                &deferral,
                fact_scope,
                (fact_scope == v1::VenueDeferralScope::OrderCount).then(|| account.clone()),
            );
            deferrals.insert(key, deferral);
        }
        drop(deferrals);
        tracing::info!(
            origin = origin.as_str(),
            account = %account.account_uid,
            market = ?market_type,
            retry_after_ms = retry_after.as_millis(),
            venue_evidence,
            "venue issued an authenticated REST deferral"
        );
        Ok(())
    }

    /// The unexpired venue-issued deferral for the named scope. Expired
    /// statements are dropped as they are read.
    fn unexpired_venue_deferral(
        &self,
        origin: &RestOrigin,
        scope: AuthenticatedDeferralScope,
        now: Instant,
    ) -> Result<Option<VenueDeferral>, RestAuthorityError> {
        let mut deferrals = self
            .inner
            .venue_deferrals
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let key = (origin.clone(), scope);
        let Some(deferral) = deferrals.get(&key) else {
            return Ok(None);
        };
        if deferral.expires_at_mono <= now {
            deferrals.remove(&key);
            return Ok(None);
        }
        Ok(Some(deferral.clone()))
    }

    /// Records the venue's own statement not to send on a credential-free
    /// public read until `retry_after` has elapsed, and teaches EXI's own
    /// public estimate. The statement defers both consumer and EXI-owned public
    /// reads; the estimate only paces EXI's own.
    pub fn record_public_venue_deferral(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        retry_after: Duration,
        venue_evidence: &str,
    ) -> Result<(), RestAuthorityError> {
        if venue == v1::ExiVenue::Unspecified {
            return Err(RestAuthorityError::InvalidRateLimit(
                "public venue deferral names no venue",
            ));
        }
        if venue_evidence.trim().is_empty() {
            return Err(RestAuthorityError::InvalidRateLimit(
                "venue deferral carries no venue evidence",
            ));
        }
        self.teach_public_estimate(venue, market_type, retry_after)?;
        let now_mono = Instant::now();
        let now_epoch_ms = self.epoch_ms()?;
        if retry_after.is_zero() {
            return Ok(());
        }
        let retry_after_ms = i64::try_from(retry_after.as_millis())
            .map_err(|_| RestAuthorityError::WindowOverflow)?;
        let expires_at_epoch_ms = now_epoch_ms
            .checked_add(retry_after_ms)
            .ok_or(RestAuthorityError::WindowOverflow)?;
        let expires_at_mono = now_mono
            .checked_add(retry_after)
            .ok_or(RestAuthorityError::WindowOverflow)?;
        let deferral = VenueDeferral {
            origin: None,
            venue: venue as i32,
            market_type: market_type as i32,
            account_uid: None,
            venue_evidence: venue_evidence.to_owned(),
            retry_after_ms: u64::try_from(retry_after_ms)
                .map_err(|_| RestAuthorityError::WindowOverflow)?,
            observed_at_epoch_ms: now_epoch_ms,
            expires_at_epoch_ms,
            expires_at_mono,
        };
        let key = (venue as i32, market_type as i32);
        let mut deferrals = self
            .inner
            .public_venue_deferrals
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let replace = deferrals
            .get(&key)
            .is_none_or(|current| current.expires_at_mono < expires_at_mono);
        if replace {
            self.publish_deferral(&deferral, v1::VenueDeferralScope::Public, None);
            deferrals.insert(key, deferral);
        }
        drop(deferrals);
        tracing::info!(
            venue = ?venue,
            market = ?market_type,
            retry_after_ms = retry_after.as_millis(),
            venue_evidence,
            "venue issued a public REST deferral"
        );
        Ok(())
    }

    /// Records a public read's rate refusal: HTTP 429, or the status the
    /// venue's own ban uses, honored for the retry-after the venue stated or
    /// its documented ban wait. A ban is recorded for every market the venue's
    /// REST host serves. Returns that wait, or `None` when the status is no
    /// rate refusal or states no wait.
    pub fn record_public_rate_refusal(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        status: reqwest::StatusCode,
        headers: &reqwest::header::HeaderMap,
        read: &str,
    ) -> Result<Option<Duration>, RestAuthorityError> {
        let adapter = crate::venue_registry::venue(venue);
        let ip_ban = adapter.is_some_and(|adapter| adapter.is_ip_ban(status));
        if !matches!(status.as_u16(), 418 | 429) && !ip_ban {
            return Ok(None);
        }
        let retry_after = retry_after_duration(headers).or_else(|| {
            ip_ban
                .then(|| adapter.and_then(|adapter| adapter.ip_ban_retry_after()))
                .flatten()
        });
        let Some(retry_after) = retry_after else {
            return Ok(None);
        };
        let evidence = format!(
            "HTTP {} with retry-after {}s on a public {read} read",
            status.as_u16(),
            retry_after.as_secs()
        );
        if ip_ban {
            let covered = adapter.map_or(&[][..], |adapter| adapter.ip_ban_markets());
            for market in covered
                .iter()
                .copied()
                .chain((covered.is_empty()).then_some(market_type))
            {
                Self::record_ip_ban(self, venue, market, retry_after, &evidence)?;
            }
        } else {
            Self::record_public_venue_deferral(self, venue, market_type, retry_after, &evidence)?;
        }
        Ok(Some(retry_after))
    }

    /// The unexpired venue-issued deferral for this public read scope.
    fn unexpired_public_venue_deferral(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        now: Instant,
    ) -> Result<Option<VenueDeferral>, RestAuthorityError> {
        let key = (venue as i32, market_type as i32);
        let mut deferrals = self
            .inner
            .public_venue_deferrals
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let Some(deferral) = deferrals.get(&key) else {
            return Ok(None);
        };
        if deferral.expires_at_mono <= now {
            deferrals.remove(&key);
            return Ok(None);
        }
        Ok(Some(deferral.clone()))
    }

    fn observe_authenticated_transport_failure(
        &self,
        origin: &RestOrigin,
        phase: crate::venue::AuthenticatedTransportFailurePhase,
        completes_probe: bool,
    ) -> Result<v1::AuthenticatedTransportIncidentRef, RestAuthorityError> {
        let now_mono = Instant::now();
        let now_epoch_ms = self.epoch_ms()?;
        let mut circuits = self
            .inner
            .transport_circuits
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let circuit = circuits.entry(origin.clone()).or_default();
        let opened = circuit.disposition == TransportCircuitDisposition::Healthy;
        if opened {
            circuit.generation = circuit
                .generation
                .checked_add(1)
                .ok_or(RestAuthorityError::RequestIdExhausted)?;
            circuit.incident_id = Some(transport_incident_id(
                origin,
                circuit.generation,
                now_epoch_ms,
            ));
            circuit.failure_attempt = 0;
            circuit.opened_epoch_ms = now_epoch_ms;
            circuit.failed_count = 0;
            circuit.suppressed_count = 0;
            circuit.consumer_attempt_count = 0;
        }
        circuit.last_failure_phase = Some(phase);
        circuit.failure_attempt = circuit.failure_attempt.saturating_add(1);
        circuit.failed_count = circuit.failed_count.saturating_add(1);
        if completes_probe {
            circuit.probe_in_flight = false;
        }
        circuit.disposition = if circuit.probe_in_flight {
            TransportCircuitDisposition::Probing
        } else {
            TransportCircuitDisposition::Open
        };
        let backoff = transport_probe_backoff(origin, circuit.generation, circuit.failure_attempt);
        circuit.next_probe_mono = now_mono.checked_add(backoff);
        let backoff_ms =
            i64::try_from(backoff.as_millis()).map_err(|_| RestAuthorityError::WindowOverflow)?;
        circuit.next_probe_epoch_ms = Some(
            now_epoch_ms
                .checked_add(backoff_ms)
                .ok_or(RestAuthorityError::WindowOverflow)?,
        );
        let incident_id =
            circuit
                .incident_id
                .as_deref()
                .ok_or(RestAuthorityError::InvalidRateLimit(
                    "transport incident identity is unavailable",
                ))?;
        let incident = transport_incident_ref(
            origin,
            incident_id,
            circuit
                .next_probe_epoch_ms
                .ok_or(RestAuthorityError::WindowOverflow)?,
        )?;
        self.publish_containment(origin, circuit, now_epoch_ms);
        if opened {
            tracing::warn!(
                origin = origin.as_str(),
                incident_id,
                phase = ?phase,
                next_probe_ms = backoff.as_millis(),
                operator_attention = "monitoring",
                "authenticated REST transport containment opened"
            );
        } else if let Some(coalesced) = circuit.summary_log.admit() {
            tracing::warn!(
                origin = origin.as_str(),
                incident_id,
                phase = ?phase,
                failed_count = circuit.failed_count,
                suppressed_count = circuit.suppressed_count,
                coalesced,
                operator_attention = "monitoring",
                "authenticated REST transport containment summary"
            );
        }
        Ok(incident)
    }

    fn observe_authenticated_transport_success(
        &self,
        origin: &RestOrigin,
        completes_probe: bool,
    ) -> Result<(), RestAuthorityError> {
        let now_epoch_ms = self.epoch_ms()?;
        let mut circuits = self
            .inner
            .transport_circuits
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let circuit = circuits.entry(origin.clone()).or_default();
        let recovered = circuit.disposition != TransportCircuitDisposition::Healthy;
        circuit.disposition = TransportCircuitDisposition::Healthy;
        if completes_probe {
            circuit.probe_in_flight = false;
        }
        circuit.next_probe_mono = None;
        circuit.next_probe_epoch_ms = None;
        if recovered {
            self.publish_containment(origin, circuit, now_epoch_ms);
            tracing::info!(
                origin = origin.as_str(),
                incident_id = circuit.incident_id.as_deref().unwrap_or("unavailable"),
                failed_count = circuit.failed_count,
                suppressed_count = circuit.suppressed_count,
                "authenticated REST transport containment recovered"
            );
        }
        Ok(())
    }

    fn publish_containment(
        &self,
        origin: &RestOrigin,
        circuit: &TransportCircuit,
        now_epoch_ms: i64,
    ) {
        let (Some(incident_id), Some(phase)) =
            (circuit.incident_id.as_deref(), circuit.last_failure_phase)
        else {
            return;
        };
        let state = match circuit.disposition {
            TransportCircuitDisposition::Healthy => v1::TransportContainmentState::Recovered,
            TransportCircuitDisposition::Open => v1::TransportContainmentState::Open,
            TransportCircuitDisposition::Probing => v1::TransportContainmentState::Probing,
        };
        self.inner
            .transport_facts
            .publish(v1::transport_fact_item::Item::Containment(
                v1::TransportContainmentFact {
                    origin: origin.as_str().to_owned(),
                    incident_id: incident_id.to_owned(),
                    state: state as i32,
                    opened_at: Some(transport_timestamp(circuit.opened_epoch_ms)),
                    next_probe_at: circuit.next_probe_epoch_ms.map(transport_timestamp),
                    last_failure_phase: phase.fact_phase() as i32,
                    failed_count: circuit.failed_count,
                    suppressed_count: circuit.suppressed_count,
                    consumer_attempt_count: circuit.consumer_attempt_count,
                    observed_at: Some(transport_timestamp(now_epoch_ms)),
                },
            ));
    }

    fn publish_deferral(
        &self,
        deferral: &VenueDeferral,
        scope: v1::VenueDeferralScope,
        account: Option<v1::AccountIdentity>,
    ) {
        self.inner
            .transport_facts
            .publish(v1::transport_fact_item::Item::Deferral(
                v1::VenueDeferralFact {
                    venue: deferral.venue,
                    market_type: deferral.market_type,
                    scope: scope as i32,
                    origin: deferral.origin.clone(),
                    account,
                    venue_evidence: deferral.venue_evidence.clone(),
                    observed_at: Some(transport_timestamp(deferral.observed_at_epoch_ms)),
                    expires_at: Some(transport_timestamp(deferral.expires_at_epoch_ms)),
                },
            ));
    }

    fn release_authenticated_transport_probe(
        &self,
        origin: &RestOrigin,
    ) -> Result<(), RestAuthorityError> {
        let now_epoch_ms = self.epoch_ms()?;
        let mut circuits = self
            .inner
            .transport_circuits
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let Some(circuit) = circuits.get_mut(origin) else {
            return Ok(());
        };
        if circuit.disposition == TransportCircuitDisposition::Probing {
            circuit.disposition = TransportCircuitDisposition::Open;
            self.publish_containment(origin, circuit, now_epoch_ms);
        }
        circuit.probe_in_flight = false;
        Ok(())
    }

    pub fn accelerate_authenticated_transport_probe(
        &self,
        origin: &RestOrigin,
    ) -> Result<(), RestAuthorityError> {
        let now_mono = Instant::now();
        let now_epoch_ms = self.epoch_ms()?;
        let mut circuits = self
            .inner
            .transport_circuits
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let Some(circuit) = circuits.get_mut(origin) else {
            return Ok(());
        };
        if circuit.disposition == TransportCircuitDisposition::Open {
            circuit.next_probe_mono = Some(now_mono);
            circuit.next_probe_epoch_ms = Some(now_epoch_ms);
            self.publish_containment(origin, circuit, now_epoch_ms);
        }
        Ok(())
    }

    /// Called by the service's acquisition worker across the crate boundary.
    pub fn set_trading_market_data_active(
        &self,
        venue: v1::ExiVenue,
        active: bool,
    ) -> Result<(), RestAuthorityError> {
        self.inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?
            .scheduler
            .set_trading_market_data_active(venue, active);
        for ((configured_venue, _, _), budget) in self
            .inner
            .decaying_rate_state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?
            .iter_mut()
        {
            if *configured_venue == venue as i32 {
                budget.trading_active = active;
            }
        }
        Ok(())
    }

    /// Acquires the credential-free public read path for a consumer read.
    ///
    /// History spends only its process share outside the trading reserve.
    /// Other consumer reads still attempt transport when an estimate is spent.
    pub fn acquire_public(
        &self,
        client_id: &str,
        class: RestWorkClass,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        weight: u32,
    ) -> Result<RestPermit, RestAuthorityError> {
        self.acquire_public_call(
            client_id,
            class,
            venue,
            market_type,
            weight,
            AuthenticatedTransportCallOrigin::Consumer,
        )
    }

    /// Acquires the credential-free public read path for EXI's own metered
    /// work: WebSocket session bootstrap, clock repair, depth snapshots, polls
    /// and constraint captures. EXI's own public estimate
    /// paces this work, so ordinary work cannot spend the trading share; a
    /// venue-issued deferral defers it too.
    pub fn acquire_recovery_public(
        &self,
        client_id: &str,
        class: RestWorkClass,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        weight: u32,
    ) -> Result<RestPermit, RestAuthorityError> {
        self.acquire_public_call(
            client_id,
            class,
            venue,
            market_type,
            weight,
            AuthenticatedTransportCallOrigin::ExiRecovery,
        )
    }

    /// Acquires the credential-free public read path for the work origin the
    /// caller declares on its scope.
    #[allow(clippy::too_many_arguments)]
    pub fn acquire_public_for_work_origin(
        &self,
        client_id: &str,
        class: RestWorkClass,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        weight: u32,
        work_origin: AuthenticatedTransportCallOrigin,
    ) -> Result<RestPermit, RestAuthorityError> {
        let _waiting = crate::venue_inputs::permit_span();
        if work_origin.is_consumer() {
            self.acquire_public(client_id, class, venue, market_type, weight)
        } else {
            self.acquire_recovery_public(client_id, class, venue, market_type, weight)
        }
    }

    fn acquire_public_call(
        &self,
        client_id: &str,
        class: RestWorkClass,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        weight: u32,
        call_origin: AuthenticatedTransportCallOrigin,
    ) -> Result<RestPermit, RestAuthorityError> {
        self.check_ip_ban(venue, market_type)?;
        let now = Instant::now();
        if let Some(deferral) = self.unexpired_public_venue_deferral(venue, market_type, now)? {
            return Err(RestAuthorityError::VenueDeferred {
                deferral: Box::new(deferral),
            });
        }
        let request_id = self
            .inner
            .next_request_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| RestAuthorityError::RequestIdExhausted)?;
        let scope = RequestScope::new(
            venue,
            self.inner.egress_ip,
            None,
            None,
            rest_endpoint_bucket(market_type),
        )?;
        let costs = RequestBudgetCosts::new(weight, weight, None, None, weight);
        let request = ScheduledRequest::new(
            format!("rest-{request_id}"),
            client_id,
            class,
            scope,
            costs,
            (),
        )?;
        let permit = self.acquire_for_origin_call(request, call_origin)?;
        if call_origin.is_consumer() && class != RestWorkClass::HistoricalBackfill {
            self.charge_decaying_admission(venue, market_type, class, weight)?;
        } else {
            self.observe_decaying_admission(venue, market_type, class, weight)?;
        }
        self.count_admission(venue, weight);
        Ok(permit)
    }

    /// Acquires EXI's own scheduler budget for a consumer authenticated call.
    ///
    /// The request is dispatched and charged whatever headroom the budgets
    /// still have, including none. EXI's own count of request weight and order
    /// rate paces EXI's own work: the venue's answer is the authority on
    /// whether the request was allowed, so no estimate here refuses a consumer
    /// command or read.
    pub fn acquire_authenticated(
        &self,
        client_id: &str,
        class: RestWorkClass,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        weight: u32,
    ) -> Result<RestPermit, RestAuthorityError> {
        self.acquire_authenticated_call(
            client_id,
            class,
            account,
            market_type,
            weight,
            AuthenticatedTransportCallOrigin::Consumer,
            None,
        )
    }

    /// Acquires EXI's own scheduler budget for EXI's own authenticated work.
    ///
    /// The counterpart of [`Self::acquire_authenticated`]: an exhausted local
    /// estimate may defer this work, because bounding EXI's own recovery loops
    /// is exactly what the estimates are for.
    pub fn acquire_recovery_authenticated(
        &self,
        client_id: &str,
        class: RestWorkClass,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        weight: u32,
    ) -> Result<RestPermit, RestAuthorityError> {
        self.acquire_authenticated_call(
            client_id,
            class,
            account,
            market_type,
            weight,
            AuthenticatedTransportCallOrigin::ExiRecovery,
            None,
        )
    }

    /// Acquires EXI's own scheduler budget for the work origin the caller
    /// declares on its scope.
    #[allow(clippy::too_many_arguments)]
    pub fn acquire_authenticated_for_work_origin(
        &self,
        client_id: &str,
        class: RestWorkClass,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        weight: u32,
        work_origin: AuthenticatedTransportCallOrigin,
    ) -> Result<RestPermit, RestAuthorityError> {
        if work_origin.is_consumer() {
            self.acquire_authenticated(client_id, class, account, market_type, weight)
        } else {
            self.acquire_recovery_authenticated(client_id, class, account, market_type, weight)
        }
    }

    /// Charge a native authenticated sub-pool through the same scheduler and work origin.
    #[allow(clippy::too_many_arguments)]
    pub fn acquire_authenticated_pool_for_work_origin(
        &self,
        client_id: &str,
        class: RestWorkClass,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        weight: u32,
        work_origin: AuthenticatedTransportCallOrigin,
        pool: &AuthenticatedRatePool,
    ) -> Result<RestPermit, RestAuthorityError> {
        self.acquire_authenticated_call(
            client_id,
            class,
            account,
            market_type,
            weight,
            work_origin,
            Some(pool),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn acquire_authenticated_call(
        &self,
        client_id: &str,
        class: RestWorkClass,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        weight: u32,
        call_origin: AuthenticatedTransportCallOrigin,
        pool: Option<&AuthenticatedRatePool>,
    ) -> Result<RestPermit, RestAuthorityError> {
        let _waiting = crate::venue_inputs::permit_span();
        let venue = v1::ExiVenue::try_from(account.venue).map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account venue is invalid")
        })?;
        self.check_ip_ban(venue, market_type)?;
        let request_id = self
            .inner
            .next_request_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| RestAuthorityError::RequestIdExhausted)?;
        let scope = RequestScope::new(
            venue,
            self.inner.egress_ip,
            Some(account.account_uid.clone()),
            Some(account.clone()),
            rest_endpoint_bucket(market_type),
        )?;
        let costs = RequestBudgetCosts::new(weight, weight, Some(weight), Some(weight), weight);
        let request = ScheduledRequest::new(
            format!("rest-{request_id}"),
            client_id,
            class,
            scope,
            costs,
            (),
        )?;
        let permit = self.acquire_for_origin_call(request, call_origin)?;
        if let Some(pool) = pool {
            let mut pools = self
                .inner
                .authenticated_pools
                .lock()
                .map_err(|_| RestAuthorityError::LockPoisoned)?;
            let budget = pools
                .entry((
                    account.venue,
                    account.account_uid.clone(),
                    pool.name.to_owned(),
                ))
                .or_insert_with(|| {
                    DecayingBudget::new(
                        pool.capacity_units,
                        pool.units_per_point,
                        pool.decay_units_per_ms,
                        self.inner.share,
                    )
                });
            if call_origin.is_consumer() {
                budget.charge(Instant::now(), weight);
            } else if let Some(retry_after) = budget.observe(Instant::now(), weight, class) {
                return Err(RestAuthorityError::RateLimited { retry_after });
            }
        } else if call_origin.is_consumer() {
            self.charge_decaying_admission(venue, market_type, class, weight)?;
        } else {
            self.observe_decaying_admission(venue, market_type, class, weight)?;
        }
        self.count_admission(venue, weight);
        Ok(permit)
    }

    /// The decaying window an attempt charges, when the venue meters one.
    fn decaying_admission_window(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        class: RestWorkClass,
    ) -> Result<Option<(DecayingBudgetKey, v1::RateLimitWindowKind)>, RestAuthorityError> {
        let state = self
            .inner
            .decaying_rate_state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let mut kind = decaying_window_kind(class);
        let mut key = (venue as i32, market_type as i32, kind as i32);
        if !state.contains_key(&key) && kind == v1::RateLimitWindowKind::OrderCount {
            kind = v1::RateLimitWindowKind::RequestWeight;
            key = (venue as i32, market_type as i32, kind as i32);
        }
        Ok(state.contains_key(&key).then_some((key, kind)))
    }

    /// Records a consumer attempt against the venue's decaying weight pool
    /// whatever the pool still holds. The pool keeps reporting the pressure it
    /// measured; the venue's own reply decides the outcome.
    fn charge_decaying_admission(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        class: RestWorkClass,
        weight: u32,
    ) -> Result<(), RestAuthorityError> {
        let Some((key, kind)) = self.decaying_admission_window(venue, market_type, class)? else {
            return Ok(());
        };
        let mut state = self
            .inner
            .decaying_rate_state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let Some(budget) = state.get_mut(&key) else {
            return Ok(());
        };
        budget.charge(Instant::now(), decaying_points(kind, class, weight));
        Ok(())
    }

    /// Records one attempt that EXI's own estimates may defer: an exhausted
    /// pool returns the wait it measured. This bounds EXI's own recovery work
    /// and the public read path, never a consumer authenticated call.
    fn observe_decaying_admission(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        class: RestWorkClass,
        weight: u32,
    ) -> Result<(), RestAuthorityError> {
        let Some((key, kind)) = self.decaying_admission_window(venue, market_type, class)? else {
            return Ok(());
        };
        let mut state = self
            .inner
            .decaying_rate_state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let Some(budget) = state.get_mut(&key) else {
            return Ok(());
        };
        let outcome = budget.observe(Instant::now(), decaying_points(kind, class, weight), class);
        if let Some(retry_after) = outcome {
            return Err(RestAuthorityError::RateLimited { retry_after });
        }
        Ok(())
    }

    fn acquire_for_origin_call(
        &self,
        request: ScheduledRequest<()>,
        call_origin: AuthenticatedTransportCallOrigin,
    ) -> Result<RestPermit, RestAuthorityError> {
        if call_origin.is_consumer() && request.class() != RestWorkClass::HistoricalBackfill {
            return self.acquire_unmetered(request);
        }
        self.acquire(request)
    }

    /// Wait for history capacity only while the caller's deadline admits the
    /// next attempt. Local exhaustion remains EXI's own postponement.
    #[allow(clippy::too_many_arguments)]
    pub async fn acquire_history(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        weight: u32,
        pool: Option<PublicRatePool>,
    ) -> Result<RestPermit, RestAuthorityError> {
        loop {
            let acquired = self.acquire_history_permit(client_id, venue, market_type, weight, pool);
            let retry_after = match &acquired {
                Err(RestAuthorityError::RateLimited { retry_after }) => Some(*retry_after),
                Err(RestAuthorityError::VenueDeferred { deferral }) => {
                    Some(deferral.remaining(Instant::now()))
                }
                _ => None,
            };
            if let Some(wait) = retry_after
                .filter(|wait| deadline.is_some_and(|deadline| Instant::now() + *wait < deadline))
            {
                tokio::time::sleep(wait).await;
            } else {
                return acquired;
            }
        }
    }

    /// Dispatches a consumer request without letting an exhausted estimate
    /// refuse it. The attempt is still charged, so the budgets stay truthful
    /// estimates for pacing EXI's own work.
    fn acquire_unmetered(
        &self,
        request: ScheduledRequest<()>,
    ) -> Result<RestPermit, RestAuthorityError> {
        let now = Instant::now();
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        state.refill_due(now)?;
        let dispatch = match state.scheduler.try_dispatch_unmetered(request) {
            Ok(dispatch) => dispatch,
            Err(rejection) => match &rejection.reason {
                AdmissionRejectionReason::DispatchIdExhausted => {
                    return Err(RestAuthorityError::RequestIdExhausted);
                }
                reason => return Err(RestAuthorityError::Admission(reason.clone())),
            },
        };
        Ok(RestPermit {
            authority: self.clone(),
            dispatch_id: Some(dispatch.dispatch_id),
        })
    }

    fn acquire(&self, request: ScheduledRequest<()>) -> Result<RestPermit, RestAuthorityError> {
        let now = Instant::now();
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        state.refill_due(now)?;
        let dispatch = match state.scheduler.try_dispatch(request) {
            Ok(dispatch) => dispatch,
            Err(rejection) => match &rejection.reason {
                AdmissionRejectionReason::BudgetExhausted(key) => {
                    return Err(RestAuthorityError::RateLimited {
                        retry_after: state.retry_after(key, now),
                    });
                }
                AdmissionRejectionReason::DispatchIdExhausted => {
                    return Err(RestAuthorityError::RequestIdExhausted);
                }
                reason => return Err(RestAuthorityError::Admission(reason.clone())),
            },
        };
        Ok(RestPermit {
            authority: self.clone(),
            dispatch_id: Some(dispatch.dispatch_id),
        })
    }

    /// Teaches EXI's own public estimate that the venue refused a read and for
    /// how long. The estimate paces EXI's own public work; it never defers a
    /// consumer read by itself.
    fn teach_public_estimate(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        retry_after: Duration,
    ) -> Result<(), RestAuthorityError> {
        if self.exhaust_decaying_scope(venue, market_type)? {
            return Ok(());
        }
        let key = BudgetKey::Endpoint {
            venue,
            endpoint_bucket: rest_endpoint_bucket(market_type).to_owned(),
        };
        let now = Instant::now();
        let throttled_until = now
            .checked_add(retry_after.max(Duration::from_millis(1)))
            .ok_or(RestAuthorityError::WindowOverflow)?;
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        state.scheduler.exhaust_venue_window(&key)?;
        let window = state
            .windows
            .iter_mut()
            .find(|window| window.key == key)
            .ok_or(SchedulerError::UnknownBudget)?;
        window.resets_at = window.resets_at.max(throttled_until);
        drop(state);
        Ok(())
    }

    /// Teaches EXI's own estimate that the venue refused the account's calls
    /// on one market until `retry_after`. The venue, its egress IP and the
    /// account's endpoint are all exhausted; consumer calls are still
    /// attempted, so this only paces EXI's own work.
    pub fn throttle_authenticated_scope(
        &self,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        retry_after: Duration,
    ) -> Result<(), RestAuthorityError> {
        self.throttle_authenticated(account, market_type, retry_after, true)
    }

    /// Teaches EXI's own estimate that the venue refused this account's calls
    /// to one endpoint until `retry_after`. The account's endpoint and UID
    /// budgets are exhausted; the venue-wide and egress-IP budgets, which pace
    /// every endpoint of the origin, are not.
    pub fn throttle_authenticated_endpoint(
        &self,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        retry_after: Duration,
    ) -> Result<(), RestAuthorityError> {
        self.throttle_authenticated(account, market_type, retry_after, false)
    }

    fn throttle_authenticated(
        &self,
        account: &v1::AccountIdentity,
        market_type: v1::MarketType,
        retry_after: Duration,
        origin_wide: bool,
    ) -> Result<(), RestAuthorityError> {
        account.validate_contract().map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account identity is invalid")
        })?;
        let venue = v1::ExiVenue::try_from(account.venue).map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account venue is invalid")
        })?;
        if self.exhaust_decaying_scope(venue, market_type)? {
            return Ok(());
        }
        let mut keys = Vec::with_capacity(5);
        if origin_wide {
            keys.push(BudgetKey::Venue(venue));
            keys.push(BudgetKey::Ip {
                venue,
                egress_ip: self.inner.egress_ip,
            });
        }
        keys.push(BudgetKey::Endpoint {
            venue,
            endpoint_bucket: rest_endpoint_bucket(market_type).to_owned(),
        });
        keys.push(BudgetKey::Uid {
            venue,
            venue_uid: account.account_uid.clone(),
        });
        keys.push(BudgetKey::Account {
            venue,
            account_uid: account.account_uid.clone(),
        });
        let now = Instant::now();
        let throttled_until = now
            .checked_add(retry_after.max(Duration::from_millis(1)))
            .ok_or(RestAuthorityError::WindowOverflow)?;
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        for key in keys {
            state.scheduler.exhaust_venue_window(&key)?;
            let window = state
                .windows
                .iter_mut()
                .find(|window| window.key == key)
                .ok_or(SchedulerError::UnknownBudget)?;
            window.resets_at = window.resets_at.max(throttled_until);
        }
        drop(state);
        Ok(())
    }

    fn exhaust_decaying_scope(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
    ) -> Result<bool, RestAuthorityError> {
        let now = Instant::now();
        let mut state = self
            .inner
            .decaying_rate_state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let mut exhausted = false;
        for ((budget_venue, budget_market, _), budget) in state.iter_mut() {
            if *budget_venue == venue as i32 && *budget_market == market_type as i32 {
                budget.exhaust(now);
                exhausted = true;
            }
        }
        Ok(exhausted)
    }

    pub fn synchronize_venue_clock(
        &self,
        venue: v1::ExiVenue,
        server_time_ms: i64,
        observed_at: Instant,
    ) -> Result<(), RestAuthorityError> {
        if server_time_ms < 0 {
            return Err(RestAuthorityError::InvalidRateLimit(
                "exchange clock cannot be negative",
            ));
        }
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        for budget in state
            .windows
            .iter_mut()
            .filter(|budget| budget.venue == venue)
        {
            let window_ms = u64::try_from(budget.window.as_millis())
                .map_err(|_| RestAuthorityError::WindowOverflow)?;
            let server_time_ms =
                u64::try_from(server_time_ms).map_err(|_| RestAuthorityError::WindowOverflow)?;
            let elapsed_ms = server_time_ms % window_ms;
            let until_reset_ms = if elapsed_ms == 0 {
                window_ms
            } else {
                window_ms - elapsed_ms
            };
            budget.resets_at = observed_at
                .checked_add(Duration::from_millis(until_reset_ms))
                .ok_or(RestAuthorityError::WindowOverflow)?;
        }
        Ok(())
    }

    pub fn rate_limit_state(
        &self,
        scope: &v1::CatalogScope,
        operation_class: v1::RateLimitOperationClass,
    ) -> Result<v1::RateLimitState, RestAuthorityError> {
        scope
            .validate_contract()
            .map_err(|_| RestAuthorityError::InvalidRateLimit("rate-limit scope is invalid"))?;
        if operation_class == v1::RateLimitOperationClass::Unspecified {
            return Err(RestAuthorityError::InvalidRateLimit(
                "rate-limit operation class is unspecified",
            ));
        }
        let venue = v1::ExiVenue::try_from(scope.venue)
            .map_err(|_| RestAuthorityError::InvalidRateLimit("rate-limit venue is invalid"))?;
        let market_type = v1::MarketType::try_from(scope.market_type).map_err(|_| {
            RestAuthorityError::InvalidRateLimit("rate-limit market type is invalid")
        })?;
        if let Some(state) =
            self.decaying_rate_limit_state(scope, venue, market_type, operation_class)?
        {
            return Ok(state);
        }
        let key = BudgetKey::Endpoint {
            venue,
            endpoint_bucket: rest_endpoint_bucket(market_type).to_owned(),
        };
        let now = Instant::now();
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        state.refill_due(now)?;
        let window = state
            .windows
            .iter()
            .find(|window| window.key == key)
            .ok_or(RestAuthorityError::InvalidRateLimit(
                "rate-limit endpoint budget is unavailable",
            ))?;
        let budget = state
            .scheduler
            .budget_window_snapshot(&key, rate_limit_work_class(operation_class))
            .ok_or(RestAuthorityError::InvalidRateLimit(
                "rate-limit scheduler budget is unavailable",
            ))?;
        let now_epoch_ms = self
            .inner
            .wall
            .since_epoch()
            .map_err(|_| RestAuthorityError::WindowOverflow)?
            .as_millis();
        let reset_epoch_ms = now_epoch_ms
            .checked_add(window.resets_at.saturating_duration_since(now).as_millis())
            .ok_or(RestAuthorityError::WindowOverflow)?;
        let reset_epoch_ms =
            i64::try_from(reset_epoch_ms).map_err(|_| RestAuthorityError::WindowOverflow)?;
        let window_ms = u64::try_from(window.window.as_millis())
            .map_err(|_| RestAuthorityError::WindowOverflow)?;
        let (used, used_source) = match budget.venue_used {
            Some(used) => (used, v1::RateCountSource::Venue),
            None => (u64::from(budget.used), v1::RateCountSource::Exi),
        };
        let result = v1::RateLimitState {
            scope: Some(scope.clone()),
            scope_kind: v1::RateLimitScopeKind::Venue as i32,
            account: None,
            operation_class: operation_class as i32,
            windows: vec![v1::RateLimitWindow {
                used_source: used_source as i32,
                kind: v1::RateLimitWindowKind::RequestWeight as i32,
                window: Some(v1::Duration {
                    duration_value: window_ms,
                    unit: v1::TimeUnit::Milliseconds as i32,
                }),
                limit: crate::venue_registry::venue(venue)
                    .expect("configured venue adapter")
                    .native_rate_limit_published(market_type, operation_class)
                    .then_some(u64::from(budget.capacity)),
                used,
                reserved: u64::from(budget.reserved),
                resets_at: Some(v1::Timestamp {
                    epoch_value: reset_epoch_ms,
                    unit: v1::TimeUnit::Milliseconds as i32,
                    kind: v1::TimestampKind::Producer as i32,
                }),
                retry_after: None,
            }],
            availability: if budget.used >= budget.capacity {
                v1::RateLimitAvailability::Exhausted as i32
            } else {
                v1::RateLimitAvailability::Available as i32
            },
            observed_at: Some(crate::clock::producer_timestamp_now().map_err(|_| {
                RestAuthorityError::InvalidRateLimit("rate-limit timestamp is unavailable")
            })?),
        };
        result
            .validate_contract()
            .map_err(|_| RestAuthorityError::InvalidRateLimit("rate-limit state is invalid"))?;
        Ok(result)
    }

    fn decaying_rate_limit_state(
        &self,
        scope: &v1::CatalogScope,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        operation_class: v1::RateLimitOperationClass,
    ) -> Result<Option<v1::RateLimitState>, RestAuthorityError> {
        let now = Instant::now();
        let mut state = self
            .inner
            .decaying_rate_state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        let mut kind = decaying_window_kind_for_operation(operation_class);
        let mut key = (venue as i32, market_type as i32, kind as i32);
        if !state.contains_key(&key) && kind == v1::RateLimitWindowKind::OrderCount {
            kind = v1::RateLimitWindowKind::RequestWeight;
            key = (venue as i32, market_type as i32, kind as i32);
        }
        let Some(counter) = state.get_mut(&key) else {
            return Ok(None);
        };
        counter.decay(now);
        let used = counter
            .used_units
            .saturating_add(counter.units_per_point - 1)
            / counter.units_per_point;
        let limit = counter.capacity_units / counter.units_per_point;
        let capacity = counter.capacity_for(rate_limit_work_class(operation_class));
        let reserved = (counter.capacity_units - capacity).div_ceil(counter.units_per_point);
        let full_drain_ms = counter
            .capacity_units
            .saturating_add(counter.decay_units_per_ms - 1)
            / counter.decay_units_per_ms;
        let current_drain_ms = counter
            .used_units
            .saturating_add(counter.decay_units_per_ms - 1)
            / counter.decay_units_per_ms;
        let now_epoch_ms = self
            .inner
            .wall
            .since_epoch()
            .map_err(|_| RestAuthorityError::WindowOverflow)?
            .as_millis();
        let reset_epoch_ms = now_epoch_ms
            .checked_add(u128::from(current_drain_ms))
            .ok_or(RestAuthorityError::WindowOverflow)?;
        let reset_epoch_ms =
            i64::try_from(reset_epoch_ms).map_err(|_| RestAuthorityError::WindowOverflow)?;
        let excess = counter.excess(1, rate_limit_work_class(operation_class));
        let exhausted = excess > 0;
        let retry_after = exhausted.then(|| v1::Duration {
            duration_value: excess.saturating_add(counter.decay_units_per_ms - 1)
                / counter.decay_units_per_ms,
            unit: v1::TimeUnit::Milliseconds as i32,
        });
        let result = v1::RateLimitState {
            scope: Some(scope.clone()),
            scope_kind: v1::RateLimitScopeKind::Venue as i32,
            account: None,
            operation_class: operation_class as i32,
            windows: vec![v1::RateLimitWindow {
                // No venue reports a decaying pool's count; this is EXI's own.
                used_source: v1::RateCountSource::Exi as i32,
                kind: kind as i32,
                window: Some(v1::Duration {
                    duration_value: full_drain_ms,
                    unit: v1::TimeUnit::Milliseconds as i32,
                }),
                limit: crate::venue_registry::venue(venue)
                    .expect("configured venue adapter")
                    .native_rate_limit_published(market_type, operation_class)
                    .then_some(limit),
                used,
                reserved,
                resets_at: Some(v1::Timestamp {
                    epoch_value: reset_epoch_ms,
                    unit: v1::TimeUnit::Milliseconds as i32,
                    kind: v1::TimestampKind::Producer as i32,
                }),
                retry_after,
            }],
            availability: if exhausted {
                v1::RateLimitAvailability::Exhausted as i32
            } else {
                v1::RateLimitAvailability::Available as i32
            },
            observed_at: Some(crate::clock::producer_timestamp_now().map_err(|_| {
                RestAuthorityError::InvalidRateLimit("rate-limit timestamp is unavailable")
            })?),
        };
        result
            .validate_contract()
            .map_err(|_| RestAuthorityError::InvalidRateLimit("rate-limit state is invalid"))?;
        Ok(Some(result))
    }

    fn complete(&self, dispatch_id: u64) -> Result<(), RestAuthorityError> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| RestAuthorityError::LockPoisoned)?;
        state.scheduler.complete(dispatch_id)?;
        Ok(())
    }
}

/// Rate-cache persistence never runs on the async worker: updates publish the
/// newest bytes to a watch channel and this worker debounces, then writes the
/// latest value on a blocking thread. Idle costs nothing — it sleeps only after
/// a real change.
pub struct RateCacheWriter {
    authority: RestAuthority,
    path: PathBuf,
}

impl RateCacheWriter {
    /// Runs until shutdown, then lands one final unconditional write. A lost
    /// rate cache re-spends the venue weight budget into -1003, so the newest
    /// bytes must survive SIGTERM.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<&'static str, String> {
        let (sender, mut receiver) = watch::channel(Arc::new(Vec::new()));
        self.authority.install_rate_cache_writer(sender);
        let mut writer_died = false;
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown) => break,
                changed = receiver.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
            }
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown) => break,
                () = tokio::time::sleep(RATE_CACHE_WRITE_DEBOUNCE) => {}
            }
            let bytes = Arc::clone(&receiver.borrow_and_update());
            if write_rate_cache_off_thread(&self.path, bytes)
                .await
                .is_err()
            {
                writer_died = true;
                break;
            }
        }
        // Clear first: publication takes the same mutex, so every update that
        // reached the channel is in `borrow()` and every later one writes
        // synchronously. Then land the newest bytes, debounce elapsed or not.
        self.authority.clear_rate_cache_writer();
        let bytes = Arc::clone(&receiver.borrow());
        let _ = write_rate_cache_off_thread(&self.path, bytes).await;
        if writer_died {
            tracing::error!(
                path = %self.path.display(),
                "EXI rate-cache writer failed; persisting synchronously"
            );
            wait_for_shutdown(&mut shutdown).await;
        }
        Ok(SERVICE_RATE_CACHE_WRITER)
    }
}

async fn write_rate_cache_off_thread(
    path: &Path,
    bytes: Arc<Vec<u8>>,
) -> Result<(), tokio::task::JoinError> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || write_rate_cache(&path, &bytes)).await
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    while !*shutdown.borrow() {
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

const fn rate_limit_work_class(operation: v1::RateLimitOperationClass) -> RestWorkClass {
    match operation {
        v1::RateLimitOperationClass::PrivateSession => RestWorkClass::PrivateSessionMaintenance,
        v1::RateLimitOperationClass::ClockMaintenance => RestWorkClass::ClockCorrectness,
        v1::RateLimitOperationClass::RiskReduction => RestWorkClass::CancelRiskReduction,
        v1::RateLimitOperationClass::Reconciliation | v1::RateLimitOperationClass::AccountQuery => {
            RestWorkClass::Reconciliation
        }
        v1::RateLimitOperationClass::OrderEntry | v1::RateLimitOperationClass::Transfer => {
            RestWorkClass::RiskIncreasingEntry
        }
        v1::RateLimitOperationClass::PublicSupplement => RestWorkClass::PublicSupplement,
        v1::RateLimitOperationClass::HistoricalKline => RestWorkClass::HistoricalBackfill,
        v1::RateLimitOperationClass::Unspecified => RestWorkClass::PublicSupplement,
    }
}

fn transport_timestamp(epoch_ms: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: epoch_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Producer as i32,
    }
}

fn transport_incident_id(origin: &RestOrigin, generation: u64, opened_epoch_ms: i64) -> String {
    let mut digest = Sha256::new();
    digest.update(b"exi-authenticated-transport-incident-v1\0");
    digest.update(origin.as_str().as_bytes());
    digest.update(generation.to_be_bytes());
    digest.update(opened_epoch_ms.to_be_bytes());
    let digest: [u8; 32] = digest.finalize().into();
    let mut identity = String::from("transport-");
    for byte in &digest[..16] {
        let _ = write!(identity, "{byte:02x}");
    }
    identity
}

fn transport_probe_backoff(origin: &RestOrigin, generation: u64, attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1).min(7);
    let base_ms = u64::try_from(TRANSPORT_PROBE_BASE_BACKOFF.as_millis())
        .unwrap_or(500)
        .saturating_mul(1_u64 << exponent)
        .min(u64::try_from(TRANSPORT_PROBE_MAX_BACKOFF.as_millis()).unwrap_or(60_000));
    let jitter_window = (base_ms / 4).max(1);
    let mut digest = Sha256::new();
    digest.update(b"exi-authenticated-transport-probe-jitter-v1\0");
    digest.update(origin.as_str().as_bytes());
    digest.update(generation.to_be_bytes());
    digest.update(attempt.to_be_bytes());
    let digest: [u8; 32] = digest.finalize().into();
    let jitter = u64::from(u16::from_be_bytes([digest[0], digest[1]])) % jitter_window;
    Duration::from_millis(
        base_ms
            .saturating_add(jitter)
            .min(u64::try_from(TRANSPORT_PROBE_MAX_BACKOFF.as_millis()).unwrap_or(60_000)),
    )
}

fn transport_incident_ref(
    origin: &RestOrigin,
    incident_id: &str,
    next_probe_epoch_ms: i64,
) -> Result<v1::AuthenticatedTransportIncidentRef, RestAuthorityError> {
    let reference = v1::AuthenticatedTransportIncidentRef {
        origin: origin.as_str().to_owned(),
        incident_id: incident_id.to_owned(),
        next_probe_at: Some(transport_timestamp(next_probe_epoch_ms)),
    };
    reference
        .validate_contract()
        .map_err(|_| RestAuthorityError::InvalidRateLimit("transport incident is invalid"))?;
    Ok(reference)
}

pub struct AuthenticatedTransportPermit {
    authority: RestAuthority,
    origin: RestOrigin,
    probe: bool,
    call_origin: AuthenticatedTransportCallOrigin,
    resolved: bool,
}

impl AuthenticatedTransportPermit {
    /// True when this attempt holds the origin's one bounded recovery probe
    /// lane. Only an EXI-owned read-only call can hold it.
    #[must_use]
    pub fn is_probe(&self) -> bool {
        self.probe
    }

    /// The origin signal the call site declared for this attempt.
    #[must_use]
    pub fn is_consumer_attempt(&self) -> bool {
        self.call_origin.is_consumer()
    }

    #[must_use]
    pub fn origin(&self) -> &RestOrigin {
        &self.origin
    }

    pub fn observe_failure(
        &mut self,
        phase: crate::venue::AuthenticatedTransportFailurePhase,
    ) -> Result<v1::AuthenticatedTransportIncidentRef, RestAuthorityError> {
        let incident = self.authority.observe_authenticated_transport_failure(
            &self.origin,
            phase,
            self.probe,
        )?;
        self.resolved = true;
        Ok(incident)
    }

    pub fn observe_decoded_reply(&mut self) -> Result<(), RestAuthorityError> {
        self.authority
            .observe_authenticated_transport_success(&self.origin, self.probe)?;
        self.resolved = true;
        Ok(())
    }
}

impl Drop for AuthenticatedTransportPermit {
    fn drop(&mut self) {
        if !self.resolved && self.probe {
            if let Err(error) = self
                .authority
                .release_authenticated_transport_probe(&self.origin)
            {
                tracing::error!(%error, origin = self.origin.as_str(), "failed to release EXI transport probe");
            }
        }
    }
}

pub struct RestPermit {
    authority: RestAuthority,
    dispatch_id: Option<u64>,
}

impl Drop for RestPermit {
    fn drop(&mut self) {
        let Some(dispatch_id) = self.dispatch_id.take() else {
            return;
        };
        if let Err(error) = self.authority.complete(dispatch_id) {
            tracing::error!(%error, dispatch_id, "failed to release EXI REST scheduler permit");
        }
    }
}

pub fn rest_endpoint_bucket(market_type: v1::MarketType) -> &'static str {
    match market_type {
        v1::MarketType::Spot => "spot-rest",
        v1::MarketType::Futures => "futures-rest",
        v1::MarketType::Unspecified => "unspecified-rest",
    }
}

const fn decaying_window_kind(class: RestWorkClass) -> v1::RateLimitWindowKind {
    match class {
        RestWorkClass::RiskIncreasingEntry | RestWorkClass::CancelRiskReduction => {
            v1::RateLimitWindowKind::OrderCount
        }
        _ => v1::RateLimitWindowKind::RequestWeight,
    }
}

/// What one attempt costs the decaying pool it charges: a request-weight
/// attempt costs its weight, an order-count attempt costs one place, and a
/// cancel costs the places the venue's own cancellation limit reserves.
const fn decaying_points(kind: v1::RateLimitWindowKind, class: RestWorkClass, weight: u32) -> u32 {
    if matches!(kind, v1::RateLimitWindowKind::OrderCount) {
        if matches!(class, RestWorkClass::CancelRiskReduction) {
            8
        } else {
            1
        }
    } else {
        weight
    }
}

const fn decaying_window_kind_for_operation(
    operation_class: v1::RateLimitOperationClass,
) -> v1::RateLimitWindowKind {
    match operation_class {
        v1::RateLimitOperationClass::OrderEntry | v1::RateLimitOperationClass::RiskReduction => {
            v1::RateLimitWindowKind::OrderCount
        }
        _ => v1::RateLimitWindowKind::RequestWeight,
    }
}

fn build_decaying_rate_state(
    limits: &[VenueRestRateLimits],
    share: RestShare,
) -> Result<BTreeMap<DecayingBudgetKey, DecayingBudget>, RestAuthorityError> {
    let mut budgets = BTreeMap::new();
    for limit in limits {
        for definition in limit.decaying.into_iter().flatten() {
            if definition.capacity_units == 0
                || definition.units_per_point == 0
                || definition.decay_units_per_ms == 0
            {
                return Err(RestAuthorityError::InvalidRateLimit(
                    "decaying REST rate limit is invalid",
                ));
            }
            let key = (
                limit.venue as i32,
                definition.market_type as i32,
                definition.kind as i32,
            );
            if budgets
                .insert(
                    key,
                    DecayingBudget::new(
                        definition.capacity_units,
                        definition.units_per_point,
                        definition.decay_units_per_ms,
                        share,
                    ),
                )
                .is_some()
            {
                return Err(RestAuthorityError::InvalidRateLimit(
                    "decaying REST rate limits contain a duplicate scope",
                ));
            }
        }
    }
    Ok(budgets)
}

fn build_scheduler(
    venues: &[VenueConfig],
    egress_ip: IpAddr,
    limits: Vec<VenueRestRateLimits>,
    accounts: &[v1::AccountIdentity],
    reservations: SafetyReservations,
    share: RestShare,
) -> Result<RestAuthorityState, RestAuthorityError> {
    let compiled = venues
        .iter()
        .map(|venue| venue.venue as i32)
        .collect::<HashSet<_>>();
    let mut by_venue = BTreeMap::new();
    for limit in limits {
        if !compiled.contains(&(limit.venue as i32)) {
            return Err(RestAuthorityError::InvalidRateLimit(
                "REST rate limit names a venue without a compiled adapter",
            ));
        }
        if by_venue.insert(limit.venue as i32, limit).is_some() {
            return Err(RestAuthorityError::InvalidRateLimit(
                "REST rate limits contain a duplicate venue",
            ));
        }
    }
    if by_venue.len() != compiled.len() {
        return Err(RestAuthorityError::InvalidRateLimit(
            "REST rate limits do not cover every compiled venue adapter",
        ));
    }

    let now = Instant::now();
    let mut definitions = Vec::new();
    let mut windows = Vec::new();
    for venue in venues {
        let limit = by_venue
            .get(&(venue.venue as i32))
            .expect("compiled venue rate limit was checked above");
        let budgets = [
            (
                BudgetKey::Venue(venue.venue),
                limit.shared_capacity,
                reservations,
            ),
            (
                BudgetKey::Ip {
                    venue: venue.venue,
                    egress_ip,
                },
                limit.shared_capacity,
                reservations,
            ),
            (
                BudgetKey::Endpoint {
                    venue: venue.venue,
                    endpoint_bucket: rest_endpoint_bucket(v1::MarketType::Spot).to_owned(),
                },
                limit.spot_capacity,
                reservations,
            ),
            (
                BudgetKey::Endpoint {
                    venue: venue.venue,
                    endpoint_bucket: rest_endpoint_bucket(v1::MarketType::Futures).to_owned(),
                },
                limit.futures_capacity,
                reservations,
            ),
        ];
        for (key, capacity, safety_reservations) in budgets {
            definitions.push(BudgetDefinition::new(
                key.clone(),
                capacity,
                limit.mode,
                safety_reservations,
            )?);
            if limit.mode == BudgetMode::VenueWindow {
                windows.push(WindowBudget {
                    key,
                    venue: venue.venue,
                    window: limit.window,
                    resets_at: now
                        .checked_add(limit.window)
                        .ok_or(RestAuthorityError::WindowOverflow)?,
                });
            }
        }
    }
    let mut registered_uids = HashSet::new();
    let mut registered_accounts = HashSet::new();
    for account in accounts {
        account.validate_contract().map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account identity is invalid")
        })?;
        if !compiled.contains(&account.venue) {
            return Err(RestAuthorityError::InvalidRateLimit(
                "authenticated account names a venue without a compiled adapter",
            ));
        }
        let venue = v1::ExiVenue::try_from(account.venue).map_err(|_| {
            RestAuthorityError::InvalidRateLimit("authenticated account venue is invalid")
        })?;
        let limit = by_venue
            .get(&account.venue)
            .expect("authenticated venue adapter has rate limits");
        let [uid_key, account_key] = account_budget_keys(venue, &account.account_uid);
        let uid_identity = (account.venue, account.account_uid.clone());
        if registered_uids.insert(uid_identity) {
            let key = uid_key;
            definitions.push(BudgetDefinition::new(
                key.clone(),
                limit.shared_capacity,
                limit.mode,
                reservations,
            )?);
            if limit.mode == BudgetMode::VenueWindow {
                windows.push(WindowBudget {
                    key,
                    venue,
                    window: limit.window,
                    resets_at: now
                        .checked_add(limit.window)
                        .ok_or(RestAuthorityError::WindowOverflow)?,
                });
            }
        }
        let account_identity = (account.venue, account.account_uid.clone());
        if !registered_accounts.insert(account_identity) {
            return Err(RestAuthorityError::InvalidRateLimit(
                "configured accounts contain a duplicate account domain",
            ));
        }
        let key = account_key;
        definitions.push(BudgetDefinition::new(
            key.clone(),
            limit.shared_capacity,
            limit.mode,
            reservations,
        )?);
        if limit.mode == BudgetMode::VenueWindow {
            windows.push(WindowBudget {
                key,
                venue,
                window: limit.window,
                resets_at: now
                    .checked_add(limit.window)
                    .ok_or(RestAuthorityError::WindowOverflow)?,
            });
        }
    }
    Ok(RestAuthorityState {
        scheduler: RestScheduler::new(SchedulerConfig::new(definitions)?.with_share(share)),
        windows,
        limits: by_venue,
        reservations,
    })
}

/// The two budgets an authenticated account is charged against.
fn account_budget_keys(venue: v1::ExiVenue, account_uid: &str) -> [BudgetKey; 2] {
    [
        BudgetKey::Uid {
            venue,
            venue_uid: account_uid.to_owned(),
        },
        BudgetKey::Account {
            venue,
            account_uid: account_uid.to_owned(),
        },
    ]
}

fn default_rate_limits(venue: v1::ExiVenue) -> Result<VenueRestRateLimits, RestAuthorityError> {
    let rest = &crate::venue_registry::declaration(venue).rest;
    let limits = VenueRestRateLimits::new(
        venue,
        rest.shared_capacity,
        rest.spot_capacity,
        rest.futures_capacity,
        rest.window,
    )?;
    Ok(if rest.decaying.iter().any(Option::is_some) {
        limits.with_decaying(rest.decaying)
    } else {
        limits
    })
}

fn write_rate_cache(path: &Path, bytes: &[u8]) {
    // The writer channel opens empty; a shutdown before any update must not
    // clobber the loaded cache with nothing.
    if bytes.is_empty() {
        return;
    }
    // A successor writes beside its predecessor; each writes its own
    // temporary file, so neither renames the other's half-written bytes.
    let temporary = path.with_extension(format!("tmp-{}", process_write_tag()));
    if std::fs::write(&temporary, bytes).is_ok() {
        let _ = std::fs::rename(temporary, path);
    }
}

/// Unique per process: container processes often share PID 1, so the start
/// time distinguishes them.
fn process_write_tag() -> &'static str {
    static TAG: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    TAG.get_or_init(|| {
        let started = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or_default();
        format!("{}-{started}", std::process::id())
    })
}
