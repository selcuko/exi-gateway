//! EXI's copy of each venue catalog, in memory only. An answer carries the
//! venue read it comes from and, when the last refresh failed, that failure.

use crate::clock::{receive_timestamp_now, ExiClockError};
use crate::{ExiConfig, RestAuthority, RestAuthorityError, RestWorkClass};
use exi_contract::v1;
use exi_contract::{catalog_scope_state, ContractValidationError, ValidateContract};
use exi_venues::venue::declaration::CatalogPaging;
use exi_venues::venue::historical::HistoricalVenueError;
use exi_venues::venue::public_seam::CatalogDecodeError;
use exi_venues::venue::{catalog_not_discovered_problem, CATALOG_NOT_DISCOVERED_ERROR_ID};
use exi_venues::venue_registry::{self, declaration};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Instant;
use url::Url;

// 7_615 to 7_617 named readiness catalog cells and are retired, never reused.
const CATALOG_SCOPE_UNKNOWN_ERROR_ID: u32 = 7_618;
const CATALOG_SYMBOL_UNKNOWN_ERROR_ID: u32 = 7_619;
const CATALOG_ACQUISITION_ERROR_ID: u32 = 7_620;
const CATALOG_CLIENT_ID: &str = "exi:catalog";
// Bounds one catalog request; the slowest production scope refresh took 3.6 s.
const CATALOG_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Minimum interval between repeated live catalog misses in one market.
pub(crate) const CATALOG_RECHECK_INTERVAL: Duration = Duration::from_secs(60);
// Both loopback cases exercise the adapter's process-wide lookup maps.
#[cfg(test)]
pub(crate) static COINBASE_CATALOG_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
// The longest refusal a catalog read waits through: the longest window a
// catalog read's venue REST limit refills in, Binance's minute. A longer
// refusal, such as a venue's IP ban, fails the scope's read: demanded scopes are
// read one at a time, and a sweep ends only when every scope has.
const CATALOG_REFUSAL_WAIT_LIMIT: Duration = Duration::from_secs(60);

/// One response observed before catalog decoding or HTTP refusal.
pub struct CatalogObservation<'a> {
    pub scope: &'a v1::CatalogScope,
    pub requested_url: &'a Url,
    pub effective_url: &'a Url,
    pub status: u16,
    pub observed_at: &'a v1::Timestamp,
    pub body: &'a [u8],
}

/// A manual capture may retain the response bytes without changing their reader.
pub trait CatalogObserver: Send + Sync {
    fn max_response_bytes(&self) -> io::Result<usize>;
    fn observe(&self, response: CatalogObservation<'_>) -> io::Result<()>;
}

#[derive(Debug, Error)]
pub enum CatalogRegistryError {
    #[error("invalid catalog registry contract value: {0}")]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error("catalog registry observation timestamp must have PRODUCER meaning")]
    InvalidObservationTimestamp,
    #[error("catalog scope has no compiled venue adapter")]
    ScopeUnknown,
    #[error("EXI has not read this venue's catalog yet")]
    NotDiscovered,
    #[error("catalog snapshot state cannot be published by venue discovery")]
    InvalidSnapshotState,
    #[error("EXI catalog registry lock was poisoned")]
    LockPoisoned,
    #[error(transparent)]
    Decode(#[from] CatalogDecodeError),
}

#[derive(Debug, Error)]
pub enum CatalogDiscoveryError {
    #[error("catalog discovery scope has no compiled venue adapter")]
    VenueAdapterMissing,
    #[error("catalog discovery request failed: {0}")]
    Request(#[from] reqwest::Error),
    #[error("catalog discovery returned HTTP {0}")]
    HttpStatus(u16),
    #[error("catalog discovery repeated a pagination cursor")]
    RepeatedCursor,
    #[error(transparent)]
    Decode(#[from] CatalogDecodeError),
    #[error("catalog discovery could not read the venue's rate headers: {0}")]
    RateHeaders(#[from] HistoricalVenueError),
    #[error(transparent)]
    RestAuthority(#[from] RestAuthorityError),
    #[error(transparent)]
    Registry(#[from] CatalogRegistryError),
    #[error("catalog refresh task ended without an answer: {0}")]
    TaskFailed(String),
    #[error("catalog capture failed: {0}")]
    Observation(#[from] io::Error),
}

impl CatalogDiscoveryError {
    fn as_problem(&self) -> v1::Problem {
        // A venue ban or deferral, or EXI's own estimate, states how long the
        // read must wait. `retry_after` is the wait that remained when the
        // read was refused; a problem kept beside the scope does not count it
        // down.
        let refused_for = match self {
            Self::RestAuthority(RestAuthorityError::VenueDeferred { deferral }) => {
                Some(deferral.remaining(Instant::now()))
            }
            Self::RestAuthority(RestAuthorityError::RateLimited { retry_after }) => {
                Some(*retry_after)
            }
            _ => None,
        };
        let (category, retry_disposition) = match self {
            Self::VenueAdapterMissing => (
                v1::ProblemCategory::Capability,
                v1::RetryDisposition::Terminal,
            ),
            _ if refused_for.is_some() => (
                v1::ProblemCategory::RateLimit,
                v1::RetryDisposition::Retryable,
            ),
            Self::Registry(_)
            | Self::RestAuthority(_)
            | Self::TaskFailed(_)
            | Self::Observation(_) => (
                v1::ProblemCategory::Internal,
                v1::RetryDisposition::Retryable,
            ),
            Self::Request(_)
            | Self::HttpStatus(_)
            | Self::RepeatedCursor
            | Self::Decode(_)
            | Self::RateHeaders(_) => (
                v1::ProblemCategory::Upstream,
                v1::RetryDisposition::Retryable,
            ),
        };
        let mut problem = problem(
            CATALOG_ACQUISITION_ERROR_ID,
            category,
            retry_disposition,
            "Catalog acquisition failed",
            self.to_string(),
        );
        // Whole milliseconds rounded up, so a read due after `retry_after`
        // is never sent before the refusal ends.
        problem.retry_after = refused_for.map(|wait| {
            let millis = u64::try_from(wait.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
            Box::new(exi_venues::venue::dispatch::duration_wire(
                Duration::from_millis(millis.max(1)),
            ))
        });
        problem
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CatalogDiscoveryFailure {
    pub scope: v1::CatalogScope,
    pub problem: v1::Problem,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct CatalogRefreshReport {
    pub snapshots: Vec<v1::CatalogSnapshot>,
    pub failures: Vec<CatalogDiscoveryFailure>,
}

/// Bounded because at most one scope is ever queued per distinct scope (see the
/// per-scope debounce below), and configured scopes are few.
const CATALOG_DEMAND_CHANNEL_CAPACITY: usize = 16;

type CatalogRefreshRequest = (v1::CatalogScope, oneshot::Sender<bool>);
type CatalogRefreshHandoff = Arc<Mutex<Option<oneshot::Sender<CatalogRefreshRequest>>>>;

/// Lookup misses queue one refresh per scope. Admission offers work only to an
/// idle discovery worker.
#[derive(Clone)]
pub struct CatalogDemandRefresh {
    sender: mpsc::Sender<v1::CatalogScope>,
    in_flight: Arc<Mutex<BTreeSet<(i32, i32)>>>,
    handoff: CatalogRefreshHandoff,
}

impl CatalogDemandRefresh {
    /// Inspect an RPC lookup result and, when it is a refreshable catalog miss
    /// (scope not yet discovered, disconnected, or an unknown symbol a fresher
    /// catalog might carry), demand a scoped refresh.
    pub fn consider(&self, scope: &v1::CatalogScope, result: &v1::ListCatalogResult) {
        if refreshable_catalog_miss(result) {
            self.request(scope);
        }
    }

    /// Wait for one scoped read only when the worker can take it now. A busy
    /// worker, failed read or budget deferral leaves ordinary admission intact.
    pub async fn refresh(&self, scope: &v1::CatalogScope) -> bool {
        let ready = self.handoff.lock().ok().and_then(|mut ready| ready.take());
        let Some(ready) = ready else {
            return false;
        };
        let (completed, result) = oneshot::channel();
        if ready.send((*scope, completed)).is_err() {
            return false;
        }
        result.await.unwrap_or(false)
    }

    pub(crate) fn request(&self, scope: &v1::CatalogScope) {
        let key = scope_key(scope);
        let Ok(mut in_flight) = self.in_flight.lock() else {
            return;
        };
        if !in_flight.insert(key) {
            return;
        }
        if self.sender.try_send(*scope).is_err() {
            // Worker gone or queue saturated: drop the debounce mark so a later
            // miss can retry rather than latching this scope out permanently.
            in_flight.remove(&key);
        }
    }
}

/// Receiver half owned by the discovery worker.
pub struct CatalogDemandRefreshReceiver {
    receiver: mpsc::Receiver<v1::CatalogScope>,
    // Keep-alive sender so `recv` parks rather than returning `None` whenever no
    // lookup path currently holds a handle; the worker stops only on shutdown.
    _keepalive: mpsc::Sender<v1::CatalogScope>,
    in_flight: Arc<Mutex<BTreeSet<(i32, i32)>>>,
    handoff: CatalogRefreshHandoff,
}

impl CatalogDemandRefreshReceiver {
    /// Await the next demanded scope. Parks indefinitely when idle.
    pub async fn recv(&mut self) -> Option<(v1::CatalogScope, Option<oneshot::Sender<bool>>)> {
        let (ready, request) = oneshot::channel();
        *self.handoff.lock().ok()? = Some(ready);
        // Leaving recv drops the hand-off receiver, including when the sweep
        // or shutdown cancels it. Admission can never enqueue behind that work.
        tokio::select! {
            scope = self.receiver.recv() => scope.map(|scope| (scope, None)),
            request = request => request.ok().map(|(scope, completed)| (scope, Some(completed))),
        }
    }

    /// Share one read with lookup misses. A queued demand for a due scope
    /// already owns the read. Otherwise a miss during this read joins it.
    pub(crate) fn begin_scheduled(&self, scope: &v1::CatalogScope) -> bool {
        self.in_flight
            .lock()
            .map_or(true, |mut scopes| scopes.insert(scope_key(scope)))
    }

    /// Release a scope's debounce mark once its refresh completes so a later miss
    /// can demand it again.
    pub fn complete(&self, scope: &v1::CatalogScope) {
        if let Ok(mut in_flight) = self.in_flight.lock() {
            in_flight.remove(&scope_key(scope));
        }
    }
}

#[must_use]
pub fn catalog_demand_channel() -> (CatalogDemandRefresh, CatalogDemandRefreshReceiver) {
    let (sender, receiver) = mpsc::channel(CATALOG_DEMAND_CHANNEL_CAPACITY);
    let in_flight = Arc::new(Mutex::new(BTreeSet::new()));
    let handoff = Arc::new(Mutex::new(None));
    (
        CatalogDemandRefresh {
            sender: sender.clone(),
            in_flight: Arc::clone(&in_flight),
            handoff: Arc::clone(&handoff),
        },
        CatalogDemandRefreshReceiver {
            receiver,
            _keepalive: sender,
            in_flight,
            handoff,
        },
    )
}

fn refreshable_catalog_miss(result: &v1::ListCatalogResult) -> bool {
    let Some(v1::list_catalog_result::Outcome::Problem(problem)) = &result.outcome else {
        return false;
    };
    matches!(
        problem.error_id,
        CATALOG_NOT_DISCOVERED_ERROR_ID
            | CATALOG_SYMBOL_UNKNOWN_ERROR_ID
            | CATALOG_ACQUISITION_ERROR_ID
    )
}

#[derive(Clone)]
struct CatalogEndpoint {
    scope: v1::CatalogScope,
    url: Url,
}

pub struct CatalogDiscovery {
    client: reqwest::Client,
    rest_authority: RestAuthority,
    registry: Arc<CatalogRegistry>,
    endpoints: BTreeMap<(i32, i32), CatalogEndpoint>,
    observer: Option<Arc<dyn CatalogObserver>>,
}

impl CatalogDiscovery {
    pub fn new(
        config: &ExiConfig,
        registry: Arc<CatalogRegistry>,
        rest_authority: RestAuthority,
    ) -> Result<Self, CatalogDiscoveryError> {
        let client = reqwest::Client::builder()
            .timeout(CATALOG_REQUEST_TIMEOUT)
            .build()?;
        let endpoints = catalog_endpoints(config)
            .into_iter()
            .map(|endpoint| (scope_key(&endpoint.scope), endpoint))
            .collect();
        Ok(Self {
            client,
            rest_authority,
            registry,
            endpoints,
            observer: None,
        })
    }

    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn CatalogObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Refreshes one scope in its own task, so a panic in one venue's catalog
    /// decoder fails that scope and nothing else.
    pub async fn refresh_isolated(
        self: &Arc<Self>,
        scope: &v1::CatalogScope,
        wait_for_budget: bool,
    ) -> Result<v1::CatalogSnapshot, v1::Problem> {
        let task = self.spawn_refresh(*scope, wait_for_budget);
        self.finish_refresh(scope, task.await)
    }

    /// Refreshes every configured scope concurrently, each in its own task.
    pub async fn refresh_all(self: &Arc<Self>) -> CatalogRefreshReport {
        let tasks = self
            .endpoints
            .values()
            .map(|endpoint| (endpoint.scope, self.spawn_refresh(endpoint.scope, true)))
            .collect::<Vec<_>>();
        let mut report = CatalogRefreshReport::default();
        for (scope, task) in tasks {
            match self.finish_refresh(&scope, task.await) {
                Ok(snapshot) => report.snapshots.push(snapshot),
                Err(problem) => report
                    .failures
                    .push(CatalogDiscoveryFailure { scope, problem }),
            }
        }
        report
    }

    fn spawn_refresh(
        self: &Arc<Self>,
        scope: v1::CatalogScope,
        wait_for_budget: bool,
    ) -> JoinHandle<Result<v1::CatalogSnapshot, CatalogDiscoveryError>> {
        let discovery = Arc::clone(self);
        tokio::spawn(async move { discovery.refresh_with_budget(&scope, wait_for_budget).await })
    }

    fn finish_refresh(
        &self,
        scope: &v1::CatalogScope,
        joined: Result<Result<v1::CatalogSnapshot, CatalogDiscoveryError>, JoinError>,
    ) -> Result<v1::CatalogSnapshot, v1::Problem> {
        match joined {
            Ok(Ok(snapshot)) => Ok(snapshot),
            // The refresh records read failures; an admission deferral records
            // nothing.
            Ok(Err(error)) => Err(error.as_problem()),
            Err(join_error) => {
                let problem =
                    CatalogDiscoveryError::TaskFailed(join_error.to_string()).as_problem();
                if let Err(error) = self.registry.record_refresh_failure(scope, problem.clone()) {
                    tracing::warn!(
                        venue = scope.venue,
                        market_type = scope.market_type,
                        detail = %error,
                        "EXI could not record a failed catalog refresh"
                    );
                }
                Err(problem)
            }
        }
    }

    pub async fn refresh(
        &self,
        scope: &v1::CatalogScope,
    ) -> Result<v1::CatalogSnapshot, CatalogDiscoveryError> {
        self.refresh_with_budget(scope, true).await
    }

    async fn refresh_with_budget(
        &self,
        scope: &v1::CatalogScope,
        wait_for_budget: bool,
    ) -> Result<v1::CatalogSnapshot, CatalogDiscoveryError> {
        scope
            .validate_contract()
            .map_err(CatalogRegistryError::from)?;
        let endpoint = self
            .endpoints
            .get(&scope_key(scope))
            .ok_or(CatalogDiscoveryError::VenueAdapterMissing)?;
        let result = self
            .rest_authority
            .venue_inputs()
            .rest(
                v1::ExiVenue::try_from(scope.venue).expect("validated catalog venue"),
                v1::MarketType::try_from(scope.market_type).expect("validated catalog market"),
                "get_catalog",
                self.fetch(endpoint, wait_for_budget),
                |_| exi_venues::venue_inputs::Outcome::Decoded,
            )
            .await;
        // An admission refresh deferred by the budget or the venue leaves the
        // scope as it was. Any other failed read, a waiting read refused by a
        // venue ban or deferral included, is the scope's current problem.
        if let Err(error) = &result {
            if wait_for_budget
                || !matches!(
                    error,
                    CatalogDiscoveryError::RestAuthority(
                        RestAuthorityError::RateLimited { .. }
                            | RestAuthorityError::VenueDeferred { .. }
                    )
                )
            {
                self.registry
                    .record_refresh_failure(scope, error.as_problem())?;
            }
        }
        result
    }

    async fn fetch(
        &self,
        endpoint: &CatalogEndpoint,
        wait_for_budget: bool,
    ) -> Result<v1::CatalogSnapshot, CatalogDiscoveryError> {
        let mut bodies = self.fetch_pages(endpoint, wait_for_budget).await?;
        let venue = exi_contract::validate_venue(endpoint.scope.venue)
            .map_err(CatalogRegistryError::from)?;
        let market = exi_contract::validate_market_type(endpoint.scope.market_type)
            .map_err(CatalogRegistryError::from)?;
        let adapter =
            venue_registry::venue(venue).ok_or(CatalogDiscoveryError::VenueAdapterMissing)?;
        for url in adapter.additional_catalog_urls(market, &endpoint.url) {
            bodies.push(
                self.fetch_url(&endpoint.scope, url, wait_for_budget)
                    .await?,
            );
        }
        let snapshot = self
            .registry
            .decode_and_publish_pages(
                endpoint.scope,
                bodies.iter().map(Vec::as_slice),
                receive_timestamp_now().map_err(CatalogRegistryError::from)?,
            )
            .map_err(CatalogDiscoveryError::from)?;
        Ok(snapshot)
    }

    async fn fetch_pages(
        &self,
        endpoint: &CatalogEndpoint,
        wait_for_budget: bool,
    ) -> Result<Vec<Vec<u8>>, CatalogDiscoveryError> {
        let venue = v1::ExiVenue::try_from(endpoint.scope.venue)
            .expect("catalog endpoints are built from declared venues");
        let market_type = v1::MarketType::try_from(endpoint.scope.market_type)
            .expect("catalog endpoints are built from declared markets");
        let CatalogPaging::Cursor { parameter } = declaration(venue)
            .market(market_type)
            .expect("catalog endpoints are built from declared markets")
            .catalog_paging
        else {
            let mut bodies = vec![
                self.fetch_url(&endpoint.scope, endpoint.url.clone(), wait_for_budget)
                    .await?,
            ];
            for path in venue_registry::venue(venue)
                .ok_or(CatalogDiscoveryError::VenueAdapterMissing)?
                .additional_catalog_paths(market_type)
            {
                let mut url = endpoint.url.clone();
                url.set_path(path);
                url.set_query(None);
                bodies.push(
                    self.fetch_url(&endpoint.scope, url, wait_for_budget)
                        .await?,
                );
            }
            return Ok(bodies);
        };

        let mut pages = Vec::new();
        let mut seen_cursors = BTreeSet::new();
        let mut url = endpoint.url.clone();
        loop {
            let body = self
                .fetch_url(&endpoint.scope, url, wait_for_budget)
                .await?;
            let next_cursor = venue_registry::venue(venue)
                .ok_or(CatalogDiscoveryError::VenueAdapterMissing)?
                .next_catalog_cursor(market_type, &body)?;
            pages.push(body);
            let Some(next_cursor) = next_cursor else {
                return Ok(pages);
            };
            if !seen_cursors.insert(next_cursor.clone()) {
                return Err(CatalogDiscoveryError::RepeatedCursor);
            }
            url = endpoint.url.clone();
            url.query_pairs_mut().append_pair(parameter, &next_cursor);
        }
    }

    /// One catalog page, charged as EXI's own work. Sweeps and catalog lookups
    /// wait through a refusal that ends within `CATALOG_REFUSAL_WAIT_LIMIT`;
    /// a longer one fails the read. An admission refresh returns its deferral.
    async fn fetch_url(
        &self,
        scope: &v1::CatalogScope,
        url: Url,
        wait_for_budget: bool,
    ) -> Result<Vec<u8>, CatalogDiscoveryError> {
        let venue = v1::ExiVenue::try_from(scope.venue)
            .map_err(|_| CatalogDiscoveryError::VenueAdapterMissing)?;
        let market_type = v1::MarketType::try_from(scope.market_type)
            .map_err(|_| CatalogDiscoveryError::VenueAdapterMissing)?;
        let weight = declaration(venue)
            .market(market_type)
            .ok_or(CatalogDiscoveryError::VenueAdapterMissing)?
            .catalog_weight;
        let adapter =
            venue_registry::venue(venue).ok_or(CatalogDiscoveryError::VenueAdapterMissing)?;
        let waits = |wait: Duration| wait_for_budget && wait <= CATALOG_REFUSAL_WAIT_LIMIT;
        loop {
            let permit = match self.rest_authority.acquire_recovery_public(
                CATALOG_CLIENT_ID,
                RestWorkClass::PublicSupplement,
                venue,
                market_type,
                weight,
            ) {
                Ok(permit) => permit,
                Err(RestAuthorityError::RateLimited { retry_after }) if waits(retry_after) => {
                    tokio::time::sleep(retry_after).await;
                    continue;
                }
                Err(RestAuthorityError::VenueDeferred { deferral })
                    if waits(deferral.remaining(Instant::now())) =>
                {
                    tokio::time::sleep(deferral.remaining(Instant::now())).await;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let venue_request = exi_venues::venue_inputs::RestRequest::start();
            let response = self
                .client
                .get(url.clone())
                .headers(adapter.rest_headers(market_type))
                .send()
                .await;
            drop(permit);
            let response = response?;
            venue_request.received(response.status());
            let status = response.status();
            let headers = adapter.rate_headers(response.headers())?;
            let mut response = Some(response);
            let captured_body = if let Some(observer) = &self.observer {
                let raw_response = response.take().expect("catalog response is not read yet");
                let effective_url = raw_response.url().clone();
                let body =
                    exi_venues::venue::bounded_body(raw_response, observer.max_response_bytes()?)
                        .await
                        .map_err(io::Error::other)?;
                let observed_at = receive_timestamp_now().map_err(CatalogRegistryError::from)?;
                observer.observe(CatalogObservation {
                    scope,
                    requested_url: &url,
                    effective_url: &effective_url,
                    status: status.as_u16(),
                    observed_at: &observed_at,
                    body: &body,
                })?;
                Some(body)
            } else {
                None
            };
            let rate_feedback = adapter.rate_feedback_for_url(market_type, &url, &headers)?;
            if let Some(retry_after) = self.rest_authority.record_public_rate_refusal(
                venue,
                market_type,
                status,
                &headers,
                "catalog",
            )? {
                if !wait_for_budget {
                    return Err(RestAuthorityError::RateLimited { retry_after }.into());
                }
                // The next permit answers with the recorded refusal.
                continue;
            }
            if !status.is_success() {
                return Err(CatalogDiscoveryError::HttpStatus(status.as_u16()));
            }
            self.rest_authority
                .observe_rate_feedback(&rate_feedback, venue)?;
            if let Some(body) = captured_body {
                return Ok(body);
            }
            return response
                .expect("an uncaptured response retains its body")
                .bytes()
                .await
                .map(|body| body.to_vec())
                .map_err(Into::into);
        }
    }
}

#[derive(Clone, Default)]
struct CatalogEntry {
    snapshot: Option<v1::CatalogSnapshot>,
    // The last refresh's failure, cleared by a successful refresh.
    refresh_problem: Option<v1::Problem>,
}

impl CatalogEntry {
    fn unavailable_problem(&self) -> v1::Problem {
        self.refresh_problem
            .clone()
            .unwrap_or_else(catalog_not_discovered_problem)
    }
}

pub struct CatalogRegistry {
    entries: RwLock<BTreeMap<(i32, i32), CatalogEntry>>,
}

impl CatalogRegistry {
    /// Observe the registry without reading instruments or requesting discovery.
    pub fn observe(&self) -> Result<v1::GetCatalogStateResponse, CatalogRegistryError> {
        let entries = self
            .entries
            .read()
            .map_err(|_| CatalogRegistryError::LockPoisoned)?;
        let scopes = entries
            .iter()
            .map(
                |(&(venue, market_type), entry)| v1::CatalogScopeObservation {
                    scope: Some(v1::CatalogScope { venue, market_type }),
                    validated: entry.snapshot.is_some(),
                    observed_at: entry
                        .snapshot
                        .as_ref()
                        .and_then(|snapshot| snapshot.observed_at),
                    problem: if entry.snapshot.is_some() {
                        entry.refresh_problem.clone()
                    } else {
                        Some(entry.unavailable_problem())
                    },
                },
            )
            .collect();
        Ok(v1::GetCatalogStateResponse { scopes })
    }

    pub fn new(config: &ExiConfig) -> Result<Self, CatalogRegistryError> {
        let mut entries = BTreeMap::new();
        for venue in &config.venues {
            for market_type in [v1::MarketType::Spot, v1::MarketType::Futures] {
                let scope = v1::CatalogScope {
                    venue: venue.venue as i32,
                    market_type: market_type as i32,
                };
                scope.validate_contract()?;
                entries.insert(scope_key(&scope), CatalogEntry::default());
            }
        }
        Ok(Self {
            entries: RwLock::new(entries),
        })
    }

    pub fn decode_and_publish(
        &self,
        scope: v1::CatalogScope,
        body: &[u8],
        observed_at: v1::Timestamp,
    ) -> Result<v1::CatalogSnapshot, CatalogRegistryError> {
        self.decode_and_publish_pages(scope, std::iter::once(body), observed_at)
    }

    fn decode_and_publish_pages<'a>(
        &self,
        scope: v1::CatalogScope,
        bodies: impl IntoIterator<Item = &'a [u8]>,
        observed_at: v1::Timestamp,
    ) -> Result<v1::CatalogSnapshot, CatalogRegistryError> {
        scope.validate_contract()?;
        let venue = v1::ExiVenue::try_from(scope.venue)
            .expect("validated catalog scope always has a known venue");
        let market_type = v1::MarketType::try_from(scope.market_type)
            .expect("validated catalog scope always has a known market type");
        let bodies = bodies.into_iter().collect::<Vec<_>>();
        let adapter = venue_registry::venue(venue).ok_or(CatalogRegistryError::ScopeUnknown)?;
        let mut snapshot = adapter.decode_catalog(market_type, &bodies, observed_at)?;
        if let Some(rule) = adapter
            .declaration()
            .market(market_type)
            .and_then(|market| market.spot_commission_asset_rule)
        {
            use exi_venues::venue::declaration::SpotCommissionAssetRule;
            for record in &mut snapshot.instruments {
                record.spot_commission_assets = Some(v1::SpotCommissionAssets {
                    buy_asset: match rule {
                        SpotCommissionAssetRule::Received => record.base_asset.clone(),
                        SpotCommissionAssetRule::Quote => record.quote_asset.clone(),
                    },
                    sell_asset: record.quote_asset.clone(),
                });
            }
        }
        self.publish(snapshot.clone())?;
        Ok(snapshot)
    }

    pub fn publish(&self, snapshot: v1::CatalogSnapshot) -> Result<(), CatalogRegistryError> {
        snapshot.validate_contract()?;
        if !matches!(
            v1::CatalogScopeState::try_from(snapshot.state),
            Ok(v1::CatalogScopeState::Ready
                | v1::CatalogScopeState::Degraded
                | v1::CatalogScopeState::Unready)
        ) {
            return Err(CatalogRegistryError::InvalidSnapshotState);
        }
        let key = scope_key(
            snapshot
                .scope
                .as_ref()
                .expect("validated catalog snapshot always has a scope"),
        );
        let mut entries = self
            .entries
            .write()
            .map_err(|_| CatalogRegistryError::LockPoisoned)?;
        let entry = entries
            .get_mut(&key)
            .ok_or(CatalogRegistryError::ScopeUnknown)?;
        entry.snapshot = Some(snapshot);
        entry.refresh_problem = None;
        Ok(())
    }

    /// Record a failed refresh. The copy read before stays and is answered
    /// with this failure beside it.
    pub fn record_refresh_failure(
        &self,
        scope: &v1::CatalogScope,
        problem: v1::Problem,
    ) -> Result<(), CatalogRegistryError> {
        scope.validate_contract()?;
        problem.validate_contract()?;
        let mut entries = self
            .entries
            .write()
            .map_err(|_| CatalogRegistryError::LockPoisoned)?;
        let entry = entries
            .get_mut(&scope_key(scope))
            .ok_or(CatalogRegistryError::ScopeUnknown)?;
        entry.refresh_problem = Some(problem);
        Ok(())
    }

    /// The venue's spot instruments whose base and quote assets are both in
    /// `assets`.
    pub(crate) fn spot_pairs(
        &self,
        venue: i32,
        assets: &BTreeSet<String>,
    ) -> Result<Vec<v1::InstrumentIdentity>, CatalogRegistryError> {
        let scope = v1::CatalogScope {
            venue,
            market_type: v1::MarketType::Spot as i32,
        };
        let entries = self
            .entries
            .read()
            .map_err(|_| CatalogRegistryError::LockPoisoned)?;
        let snapshot = entries
            .get(&scope_key(&scope))
            .ok_or(CatalogRegistryError::ScopeUnknown)?
            .snapshot
            .as_ref()
            .ok_or(CatalogRegistryError::NotDiscovered)?;
        Ok(snapshot
            .instruments
            .iter()
            .filter(|record| {
                assets.contains(&record.base_asset) && assets.contains(&record.quote_asset)
            })
            .filter_map(|record| record.instrument.clone())
            .collect())
    }

    #[must_use]
    pub(crate) fn snapshot(&self, scope: &v1::CatalogScope) -> Option<v1::CatalogSnapshot> {
        self.entries
            .read()
            .ok()?
            .get(&scope_key(scope))?
            .snapshot
            .clone()
    }

    pub fn has_snapshot(&self, scope: &v1::CatalogScope) -> bool {
        self.entries
            .read()
            .ok()
            .and_then(|entries| {
                entries
                    .get(&scope_key(scope))
                    .map(|entry| entry.snapshot.is_some())
            })
            .unwrap_or(false)
    }

    /// Refuse absence only when discovery holds a catalog without a refresh
    /// failure. Rejected metadata still establishes that a symbol exists.
    pub(crate) fn unknown_instrument_problem(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<Option<v1::Problem>, CatalogRegistryError> {
        let entries = self
            .entries
            .read()
            .map_err(|_| CatalogRegistryError::LockPoisoned)?;
        let Some(entry) = entries.get(&(instrument.venue, instrument.market_type)) else {
            return Ok(None);
        };
        let Some(snapshot) = &entry.snapshot else {
            return Ok(None);
        };
        if entry.refresh_problem.is_some()
            || snapshot
                .instruments
                .iter()
                .any(|record| record.instrument.as_ref() == Some(instrument))
            || snapshot.rejections.iter().any(|rejection| {
                rejection.venue_symbol.as_deref() == Some(instrument.venue_symbol.as_str())
            })
        {
            return Ok(None);
        }
        Ok(Some(unknown_symbol_problem(&instrument.venue_symbol)))
    }

    pub fn list(
        &self,
        request: &v1::ListCatalogRequest,
    ) -> Result<v1::ListCatalogResult, CatalogRegistryError> {
        request.validate_contract()?;
        let scope = request
            .scope
            .as_ref()
            .expect("validated catalog request always has a scope");
        let entries = self
            .entries
            .read()
            .map_err(|_| CatalogRegistryError::LockPoisoned)?;
        let Some(entry) = entries.get(&scope_key(scope)) else {
            return validated_result(problem_result(problem(
                CATALOG_SCOPE_UNKNOWN_ERROR_ID,
                v1::ProblemCategory::Capability,
                v1::RetryDisposition::Terminal,
                "Catalog scope is unknown",
                "The requested venue and market have no compiled catalog adapter.",
            )));
        };
        let Some(snapshot) = &entry.snapshot else {
            return validated_result(problem_result(entry.unavailable_problem()));
        };
        let adapter = exi_venues::venue_registry::venue(exi_contract::validate_venue(scope.venue)?)
            .ok_or(CatalogRegistryError::ScopeUnknown)?;
        let selected = match adapter
            .select_catalog_products(snapshot, request.include_additional_futures_products)
        {
            Ok(snapshot) => snapshot,
            Err(problem) => return validated_result(problem_result(problem)),
        };
        let snapshot = &selected;
        // Every answer from the copy states when it was read and, after a
        // failed refresh, that failure.
        let answer = |instruments: Vec<v1::InstrumentCatalogRecord>,
                      rejections: Vec<v1::CatalogInstrumentRejection>| {
            snapshot_result(v1::CatalogSnapshot {
                scope: snapshot.scope,
                state: catalog_scope_state(&instruments, &rejections) as i32,
                observed_at: snapshot.observed_at,
                instruments,
                rejections,
                refresh_problem: entry.refresh_problem.clone(),
                historical_kline_retention_candles: snapshot.historical_kline_retention_candles,
            })
        };
        let Some(venue_symbol) = request.venue_symbol.as_deref() else {
            return validated_result(answer(
                snapshot.instruments.clone(),
                snapshot.rejections.clone(),
            ));
        };
        if let Some(instrument) = snapshot.instruments.iter().find(|record| {
            record
                .instrument
                .as_ref()
                .is_some_and(|identity| identity.venue_symbol == venue_symbol)
        }) {
            return validated_result(answer(vec![instrument.clone()], Vec::new()));
        }
        let rejections = snapshot
            .rejections
            .iter()
            .filter(|rejection| rejection.venue_symbol.as_deref() == Some(venue_symbol))
            .cloned()
            .collect::<Vec<_>>();
        if !rejections.is_empty() {
            return validated_result(answer(Vec::new(), rejections));
        }
        validated_result(problem_result(unknown_symbol_problem(venue_symbol)))
    }
}

fn unknown_symbol_problem(venue_symbol: &str) -> v1::Problem {
    problem(
        CATALOG_SYMBOL_UNKNOWN_ERROR_ID,
        v1::ProblemCategory::InvalidArgument,
        v1::RetryDisposition::Terminal,
        "Instrument is absent from the catalog",
        format!(
            "No accepted or rejected instrument named {venue_symbol} exists in EXI's copy \
             of this scope's catalog."
        ),
    )
}

fn catalog_endpoints(config: &ExiConfig) -> Vec<CatalogEndpoint> {
    let mut endpoints = Vec::with_capacity(config.venues.len() * 2);
    for venue in &config.venues {
        for market_type in [v1::MarketType::Spot, v1::MarketType::Futures] {
            let base = if market_type == v1::MarketType::Spot {
                &venue.endpoints().spot_rest
            } else {
                &venue.endpoints().futures_rest
            };
            let catalog = declaration(venue.venue)
                .market(market_type)
                .expect("EXI config contains only declared venue and market values")
                .catalog;
            let (path, query) = (catalog.path, catalog.query);
            endpoints.push(CatalogEndpoint {
                scope: v1::CatalogScope {
                    venue: venue.venue as i32,
                    market_type: market_type as i32,
                },
                url: catalog_url(base, path, query),
            });
        }
    }
    endpoints
}

fn catalog_url(base: &Url, path: &str, query: Option<&str>) -> Url {
    let mut url = base.clone();
    url.set_path(path);
    url.set_query(query);
    url
}

fn scope_key(scope: &v1::CatalogScope) -> (i32, i32) {
    (scope.venue, scope.market_type)
}

fn snapshot_result(snapshot: v1::CatalogSnapshot) -> v1::ListCatalogResult {
    v1::ListCatalogResult {
        outcome: Some(v1::list_catalog_result::Outcome::Snapshot(snapshot)),
    }
}

fn problem_result(problem: v1::Problem) -> v1::ListCatalogResult {
    v1::ListCatalogResult {
        outcome: Some(v1::list_catalog_result::Outcome::Problem(problem)),
    }
}

fn validated_result(
    result: v1::ListCatalogResult,
) -> Result<v1::ListCatalogResult, CatalogRegistryError> {
    result.validate_contract()?;
    Ok(result)
}

fn problem(
    error_id: u32,
    category: v1::ProblemCategory,
    retry_disposition: v1::RetryDisposition,
    title: impl Into<String>,
    detail: impl Into<String>,
) -> v1::Problem {
    v1::Problem {
        error_id,
        category: category as i32,
        title: title.into(),
        detail: detail.into(),
        retry_disposition: retry_disposition as i32,
        retry_after: None,
        field_violations: Vec::new(),
        authenticated_transport_incident: None,
        historical_refusal: None,
        instrument: None,
        fills_history_refusal: None,
    }
}
