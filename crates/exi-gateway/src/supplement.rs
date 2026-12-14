use crate::clock::{ExiClockError, WallClock};
use crate::demand::PeriodicFeedDemand;
use crate::public_pipeline::{
    publish_feed_problem, publish_feed_recovered, PublicFramePipelineError,
};
use crate::venue::{RawVenueFrame, VenueDecodeError};
use crate::{
    DemandError, DemandManager, ExiConfig, MarketStreamError, MarketStreamHub,
    MarketStreamHubError, RestAuthority, RestAuthorityError, RestWorkClass, UnsequencedMarketEvent,
    VenueEndpoints,
};
use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};
use exi_venues::venue::supplement_seam::{SupplementError, SupplementRequest, SupplementVenue};
use exi_venues::venue_registry;
use prost::Message;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::watch;
use tokio::time::Instant;

const SUPPLEMENT_UNSUPPORTED_ERROR_ID: u32 = 7_621;
const SUPPLEMENT_NOT_READY_ERROR_ID: u32 = 7_622;
const SUPPLEMENT_REQUEST_ERROR_ID: u32 = 7_623;
const SUPPLEMENT_HTTP_ERROR_ID: u32 = 7_624;
const SUPPLEMENT_DECODE_ERROR_ID: u32 = 7_625;
const SUPPLEMENT_PIPELINE_ERROR_ID: u32 = 7_626;
const SUPPLEMENT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// The soonest a feed whose venue catalog is still loading is asked again.
pub const CATALOG_NOT_LOADED_RETRY: Duration = Duration::from_secs(1);
/// The delay before a failed feed's first retry. Each further consecutive
/// failure doubles it, so a transient failure is retried inside a short
/// window rather than one interval later.
pub const FAILURE_RETRY_FLOOR: Duration = Duration::from_secs(1);
// The floor needs this many doublings to pass the one-hour ceiling below.
const MAX_FAILURE_BACKOFF_DOUBLINGS: u32 = 12;
const MAX_FAILURE_BACKOFF: Duration = Duration::from_secs(3_600);
/// The soonest a poll EXI's own REST budget deferred is asked again. The
/// budget can answer "retry after 0s"; this keeps the retry from spinning.
pub const BUDGET_DEFERRAL_FLOOR: Duration = Duration::from_secs(1);
/// How much of a venue's error body a problem keeps.
const VENUE_BODY_EXCERPT_CHARS: usize = 512;

#[derive(Debug, Error)]
pub enum PublicSupplementCacheError {
    #[error("invalid public supplement contract value: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("public supplement event has no receive timestamp")]
    MissingReceiveTimestamp,
    #[error("public supplement cache lock was poisoned")]
    LockPoisoned,
}

#[derive(Debug, Error)]
pub enum PublicSupplementPollerError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Demand(#[from] DemandError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error("public REST request failed: {0}")]
    Request(#[from] reqwest::Error),
    #[error("venue answered HTTP {status}: {body}")]
    HttpStatus { status: u16, body: String },
    #[error("{detail}; retry after {}s", retry_after.as_secs())]
    RateLimited {
        retry_after: Duration,
        detail: String,
    },
    /// EXI's own REST budget for the venue has no room yet. This is EXI
    /// pacing itself, not a failed read: the feed is asked again once the
    /// budget allows, as the catalog refresh already does.
    #[error("EXI's own REST budget for this venue is spent; retry after {}s", retry_after.as_secs())]
    BudgetDeferred { retry_after: Duration },
    #[error("venue has no configured endpoint in this EXI")]
    VenueAdapterMissing,
    #[error("feed is not an EXI public REST supplement")]
    UnsupportedFeed,
    #[error("{venue} catalog for {market} is still loading")]
    CatalogNotLoaded {
        venue: &'static str,
        market: &'static str,
    },
    #[error("{venue} catalog has no current instrument metadata for {symbol}")]
    InstrumentUnavailable {
        venue: &'static str,
        title: &'static str,
        symbol: String,
    },
    #[error(transparent)]
    Catalog(Box<dyn std::error::Error + Send + Sync>),
    #[error("public supplement schedule lock was poisoned")]
    LockPoisoned,
    #[error(transparent)]
    Decode(#[from] VenueDecodeError),
    #[error(transparent)]
    Cache(#[from] PublicSupplementCacheError),
    #[error(transparent)]
    Stream(#[from] MarketStreamError),
    #[error(transparent)]
    Hub(#[from] MarketStreamHubError),
    #[error(transparent)]
    RestAuthority(#[from] RestAuthorityError),
    #[error(transparent)]
    DeliveryStatus(#[from] PublicFramePipelineError),
}

impl From<SupplementError> for PublicSupplementPollerError {
    fn from(error: SupplementError) -> Self {
        match error {
            SupplementError::UnsupportedFeed => Self::UnsupportedFeed,
            SupplementError::Contract(error) => Self::Contract(error),
            SupplementError::CatalogNotLoaded { venue, market } => {
                Self::CatalogNotLoaded { venue, market }
            }
            SupplementError::Catalog(error) => Self::Catalog(error),
            SupplementError::Decode(error) => Self::Decode(error),
            SupplementError::InstrumentUnavailable {
                venue,
                title,
                symbol,
            } => Self::InstrumentUnavailable {
                venue,
                title,
                symbol,
            },
        }
    }
}

impl PublicSupplementPollerError {
    pub(crate) fn is_shared_dependency_failure(&self) -> bool {
        match self {
            Self::Demand(_)
            | Self::Clock(_)
            | Self::Cache(PublicSupplementCacheError::LockPoisoned)
            | Self::Stream(MarketStreamError::LockPoisoned)
            | Self::Hub(MarketStreamHubError::LockPoisoned)
            | Self::RestAuthority(
                RestAuthorityError::LockPoisoned | RestAuthorityError::RequestIdExhausted,
            ) => true,
            Self::DeliveryStatus(error) => error.is_shared_dependency_failure(),
            _ => false,
        }
    }

    /// Whether this failure belongs to the poller or the process rather than
    /// to the feed it was serving.
    fn is_poller_failure(&self) -> bool {
        self.is_shared_dependency_failure() || matches!(self, Self::LockPoisoned)
    }

    fn is_catalog_loading(&self) -> bool {
        matches!(self, Self::CatalogNotLoaded { .. })
    }
}

struct FeedSchedule {
    feed_key: v1::FeedKey,
    connection_epoch: u64,
    interval: Duration,
    /// `None` once the interval runs past what the clock can express.
    next_due: Option<Instant>,
    /// The latest OKX taker-volume period delivered to a subscriber of this feed.
    last_delivered_period_ms: Option<i64>,
    /// Consecutive failed polls. A failing feed backs off so a venue that keeps
    /// refusing one product is asked at a decaying rate; a success clears it.
    consecutive_failures: u32,
}

/// What one poll of a feed came to, for its schedule.
#[derive(Clone, Copy, Debug)]
enum PollOutcome {
    Succeeded,
    Failed,
    /// EXI's own REST budget deferred the read for this long.
    Deferred(Duration),
}

impl FeedSchedule {
    /// A success rejoins the UTC cadence after completion, skipping missed
    /// boundaries. A failure retries from the short failure floor, doubling
    /// per consecutive failure; a read EXI's own budget deferred is asked
    /// again once the budget allows.
    fn settle(
        &mut self,
        outcome: PollOutcome,
        now: Instant,
        wall: WallClock,
    ) -> Result<(), ExiClockError> {
        match outcome {
            PollOutcome::Succeeded => {
                self.consecutive_failures = 0;
                self.next_due = next_cadence(self.interval, wall)?;
            }
            PollOutcome::Failed => {
                self.consecutive_failures = self.consecutive_failures.saturating_add(1);
                self.next_due =
                    now.checked_add(backed_off(self.interval, self.consecutive_failures));
            }
            PollOutcome::Deferred(retry_after) => {
                if let Some(retry) = now.checked_add(retry_after.max(BUDGET_DEFERRAL_FLOOR)) {
                    self.next_due = Some(self.next_due.map_or(retry, |due| due.min(retry)));
                }
            }
        }
        Ok(())
    }
}

/// The first strictly future multiple of the interval since the Unix epoch.
/// This deadline schedules a read; it is never an event or receive timestamp.
fn next_cadence(interval: Duration, wall: WallClock) -> Result<Option<Instant>, ExiClockError> {
    let now = Instant::now();
    let elapsed = wall.since_epoch()?;
    let remainder_ns = elapsed.as_nanos() % interval.as_nanos();
    let remainder = Duration::new(
        (remainder_ns / 1_000_000_000) as u64,
        (remainder_ns % 1_000_000_000) as u32,
    );
    Ok(now.checked_add(interval - remainder))
}

/// Polls one venue's REST-served feeds at the interval their consumers asked
/// for, and reads the depth snapshots its acquisition lane needs.
pub struct PublicSupplementPoller {
    books: Option<Arc<crate::book::BookRuntime>>,
    client: reqwest::Client,
    demand: Arc<DemandManager>,
    hub: Arc<MarketStreamHub>,
    cache: Arc<PublicSupplementCache>,
    rest_authority: RestAuthority,
    venue: v1::ExiVenue,
    endpoints: VenueEndpoints,
    schedules: Mutex<Vec<FeedSchedule>>,
    /// The wall clock the UTC cadence is anchored to; plans end their time
    /// windows and reads are stamped on it.
    wall: WallClock,
}

impl PublicSupplementPoller {
    pub(crate) fn with_books(mut self, books: Arc<crate::book::BookRuntime>) -> Self {
        self.books = Some(books);
        self
    }

    pub fn for_venue(
        config: &ExiConfig,
        venue: v1::ExiVenue,
        demand: Arc<DemandManager>,
        hub: Arc<MarketStreamHub>,
        cache: Arc<PublicSupplementCache>,
        rest_authority: RestAuthority,
        wall: WallClock,
    ) -> Result<Self, PublicSupplementPollerError> {
        let client = reqwest::Client::builder()
            .timeout(SUPPLEMENT_REQUEST_TIMEOUT)
            .build()?;
        let endpoints = config
            .venues
            .iter()
            .find(|configured| configured.venue == venue)
            .ok_or(PublicSupplementPollerError::VenueAdapterMissing)?
            .endpoints()
            .clone();
        Ok(Self {
            books: None,
            client,
            demand,
            hub,
            cache,
            rest_authority,
            venue,
            endpoints,
            schedules: Mutex::new(Vec::new()),
            wall,
        })
    }

    #[must_use]
    pub fn rest_authority(&self) -> RestAuthority {
        self.rest_authority.clone()
    }

    /// Poll due feeds until shutdown. The loop wakes when the soonest feed
    /// comes due or demand changes; it keeps no clock of its own.
    pub async fn run(
        &self,
        mut shutdown: watch::Receiver<bool>,
        mut demand_changed: watch::Receiver<u64>,
    ) -> Result<(), PublicSupplementPollerError> {
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            self.poll_due().await?;
            let due_deadline = self.next_due_deadline()?;
            let due_wait = async move {
                match due_deadline {
                    Some(deadline) => {
                        tokio::time::sleep_until(deadline).await;
                    }
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(due_wait);
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                }
                _ = demand_changed.changed() => {}
                () = &mut due_wait => {}
            }
        }
    }

    /// Read one fresh venue snapshot for a delta feed's chain and publish it
    /// on the paired snapshot feed with the delta connection's epoch. Returns
    /// the snapshot's source sequence, or `None` when the read failed or the
    /// snapshot names no sequence. A failed read is the snapshot feed's; the
    /// delta feed's own stream is not lowered by it.
    pub async fn seed_depth(
        &self,
        delta_feed: &v1::FeedKey,
        connection_epoch: u64,
    ) -> Result<Option<u64>, PublicSupplementPollerError> {
        let snapshot_feed = match depth_snapshot_feed(delta_feed) {
            Ok(snapshot_feed) => snapshot_feed,
            Err(error) if error.is_poller_failure() => return Err(error),
            Err(error) => {
                self.report(std::slice::from_ref(delta_feed), connection_epoch, &error)?;
                return Ok(None);
            }
        };
        let feeds = [snapshot_feed.clone()];
        let plan = match self.plan(snapshot_feed.clone(), connection_epoch) {
            Ok(plan) => plan,
            Err(error) if error.is_catalog_loading() => return Ok(None),
            Err(error) if error.is_poller_failure() => return Err(error),
            Err(error) => {
                self.report(&feeds, connection_epoch, &error)?;
                return Ok(None);
            }
        };
        let body = match self.fetch(&plan).await {
            Ok(body) => body,
            Err(error) if error.is_poller_failure() => return Err(error),
            // The chain reads the snapshot again; EXI's own budget pacing the
            // read is not a failure of the snapshot feed.
            Err(PublicSupplementPollerError::BudgetDeferred { .. }) => return Ok(None),
            Err(error) => {
                self.report(&feeds, connection_epoch, &error)?;
                return Ok(None);
            }
        };
        match self.publish_body(&plan, &body, None, &snapshot_feed, connection_epoch) {
            Ok(last_source_sequence) => Ok(last_source_sequence),
            Err(error) if error.is_poller_failure() => Err(error),
            Err(error) => {
                self.report(&feeds, connection_epoch, &error)?;
                Ok(None)
            }
        }
    }

    fn next_due_deadline(&self) -> Result<Option<Instant>, PublicSupplementPollerError> {
        Ok(self
            .schedules
            .lock()
            .map_err(|_| PublicSupplementPollerError::LockPoisoned)?
            .iter()
            .filter_map(|schedule| schedule.next_due)
            .min())
    }

    async fn poll_due(&self) -> Result<(), PublicSupplementPollerError> {
        let due = self.select_due_feeds()?;
        let mut plans = BTreeMap::<String, (SupplementRequest, Vec<PeriodicFeedDemand>)>::new();
        for feed in due {
            let feed_key = &feed.feed_key;
            match self.plan(feed_key.clone(), feed.connection_epoch) {
                Ok(plan) => {
                    plans
                        .entry(plan.url.as_str().to_owned())
                        .and_modify(|(existing, feeds)| {
                            existing.feed_keys.push(feed_key.clone());
                            feeds.push(feed.clone());
                        })
                        .or_insert((plan, vec![feed]));
                }
                Err(error) if error.is_catalog_loading() => {
                    // Initial catalog refresh owns this readiness state; it is
                    // not a failed venue read or a feed gap.
                    self.defer_until_catalog_loaded(feed_key)?;
                }
                Err(error) if error.is_poller_failure() => return Err(error),
                Err(error) => self.settle(
                    std::slice::from_ref(feed_key),
                    feed.connection_epoch,
                    Err(&error),
                )?,
            }
        }
        for (plan, mut feeds) in plans.into_values() {
            let fetched = match self.fetch(&plan).await {
                Ok(body) => self
                    .fetch_companion(&plan)
                    .await
                    .map(|companion| (body, companion)),
                Err(error) => Err(error),
            };
            let demanded = self.demand.venue_periodic_feeds(self.venue)?;
            // A response belongs to the lifetime that requested it. Even an
            // immediate drop/re-add cannot attach it to the new acquisition.
            feeds.retain(|feed| {
                demanded.iter().any(|current| {
                    current.feed_key == feed.feed_key
                        && current.connection_epoch == feed.connection_epoch
                })
            });
            let (body, companion) = match fetched {
                Ok(bodies) => bodies,
                Err(error) if error.is_poller_failure() => return Err(error),
                Err(error) => {
                    for feed in &feeds {
                        self.settle(
                            std::slice::from_ref(&feed.feed_key),
                            feed.connection_epoch,
                            Err(&error),
                        )?;
                    }
                    continue;
                }
            };
            for feed in &feeds {
                let feed_key = &feed.feed_key;
                match self.publish_body(
                    &plan,
                    &body,
                    companion.as_deref(),
                    feed_key,
                    feed.connection_epoch,
                ) {
                    Err(error) if error.is_poller_failure() => return Err(error),
                    Err(error) => self.settle(
                        std::slice::from_ref(feed_key),
                        feed.connection_epoch,
                        Err(&error),
                    )?,
                    Ok(_) => self.settle(
                        std::slice::from_ref(feed_key),
                        feed.connection_epoch,
                        Ok(()),
                    )?,
                }
            }
        }
        Ok(())
    }

    /// Bring the schedules to current demand and return the feeds due now. A
    /// feed is polled at the shortest of its key's snapshot cadence and every
    /// refresh interval an open stream declared; a feed with neither is not
    /// polled.
    fn select_due_feeds(&self) -> Result<Vec<PeriodicFeedDemand>, PublicSupplementPollerError> {
        let wanted = self.demand.venue_periodic_feeds(self.venue)?;
        let now = Instant::now();
        let mut schedules = self
            .schedules
            .lock()
            .map_err(|_| PublicSupplementPollerError::LockPoisoned)?;
        schedules.retain(|schedule| {
            wanted.iter().any(|feed| {
                feed.feed_key == schedule.feed_key
                    && feed.connection_epoch == schedule.connection_epoch
            })
        });
        let mut due = Vec::new();
        for feed in wanted {
            let feed_key = &feed.feed_key;
            let interval = feed.interval;
            let index = match schedules
                .iter()
                .position(|schedule| schedule.feed_key == *feed_key)
            {
                Some(index) => index,
                None => {
                    schedules.push(FeedSchedule {
                        feed_key: feed_key.clone(),
                        connection_epoch: feed.connection_epoch,
                        interval,
                        next_due: Some(now),
                        last_delivered_period_ms: None,
                        consecutive_failures: 0,
                    });
                    schedules.len() - 1
                }
            };
            let schedule = &mut schedules[index];
            if interval < schedule.interval {
                // A shorter interval takes effect from now.
                if let (Some(due), Some(sooner)) = (schedule.next_due, now.checked_add(interval)) {
                    schedule.next_due = Some(due.min(sooner));
                }
            }
            schedule.interval = interval;
            if schedule.next_due.is_some_and(|due| due <= now) {
                schedule.next_due =
                    now.checked_add(backed_off(schedule.interval, schedule.consecutive_failures));
                due.push(feed);
            }
        }
        Ok(due)
    }

    fn defer_until_catalog_loaded(
        &self,
        feed_key: &v1::FeedKey,
    ) -> Result<(), PublicSupplementPollerError> {
        let next_due = Instant::now().checked_add(CATALOG_NOT_LOADED_RETRY);
        let mut schedules = self
            .schedules
            .lock()
            .map_err(|_| PublicSupplementPollerError::LockPoisoned)?;
        if let Some(schedule) = schedules
            .iter_mut()
            .find(|schedule| schedule.feed_key == *feed_key)
        {
            schedule.next_due = next_due;
            schedule.consecutive_failures = 0;
        }
        Ok(())
    }

    /// Record one poll's outcome: a failure is reported on the feed and backs
    /// its schedule off; a success clears the streak and closes an open gap.
    fn settle(
        &self,
        feed_keys: &[v1::FeedKey],
        connection_epoch: u64,
        outcome: Result<(), &PublicSupplementPollerError>,
    ) -> Result<(), PublicSupplementPollerError> {
        let poll = match outcome {
            Ok(()) => PollOutcome::Succeeded,
            Err(PublicSupplementPollerError::BudgetDeferred { retry_after }) => {
                PollOutcome::Deferred(*retry_after)
            }
            Err(error) => {
                self.report(feed_keys, connection_epoch, error)?;
                PollOutcome::Failed
            }
        };
        let now = Instant::now();
        let mut schedules = self
            .schedules
            .lock()
            .map_err(|_| PublicSupplementPollerError::LockPoisoned)?;
        for schedule in schedules
            .iter_mut()
            .filter(|schedule| feed_keys.contains(&schedule.feed_key))
        {
            schedule.settle(poll, now, self.wall)?;
        }
        drop(schedules);
        if outcome.is_ok() {
            for feed_key in feed_keys {
                if self.hub.feed_has_open_gap(feed_key)? {
                    publish_feed_recovered(&self.hub, feed_key, connection_epoch)?;
                }
            }
        }
        Ok(())
    }

    fn plan(
        &self,
        feed: v1::FeedKey,
        connection_epoch: u64,
    ) -> Result<SupplementRequest, PublicSupplementPollerError> {
        let now_ms = self.wall.epoch_ms()?;
        supplement(self.venue)?
            .plan(&self.endpoints, feed, connection_epoch, now_ms)
            .map_err(Into::into)
    }

    /// The trading class when a trading stream demands one of these feeds or
    /// the delta feed a snapshot anchors.
    fn request_class(&self, feeds: &[v1::FeedKey]) -> Result<RestWorkClass, DemandError> {
        let trading = self.demand.venue_trading_feed_keys(self.venue)?;
        let required_by_trading = feeds.iter().any(|feed| {
            if trading.contains(&feed.encode_to_vec()) {
                return true;
            }
            if feed.family != v1::EventFamily::DepthSnapshot as i32 {
                return false;
            }
            let mut delta = feed.clone();
            delta.family = v1::EventFamily::DepthDelta as i32;
            trading.contains(&delta.encode_to_vec())
        });
        Ok(if required_by_trading {
            RestWorkClass::TradingMarketData
        } else {
            RestWorkClass::PublicSupplement
        })
    }

    async fn fetch(
        &self,
        plan: &SupplementRequest,
    ) -> Result<Vec<u8>, PublicSupplementPollerError> {
        self.fetch_url(plan, &plan.url).await
    }

    /// The plan's companion read, planned again once the first read has
    /// answered. Every plan of a poll is built before its first fetch, so a
    /// time window planned then can end before a bucket the first read
    /// returns after a boundary passed.
    async fn fetch_companion(
        &self,
        plan: &SupplementRequest,
    ) -> Result<Option<Vec<u8>>, PublicSupplementPollerError> {
        if plan.companion.is_none() {
            return Ok(None);
        }
        let companion = self
            .plan(plan.feed_keys[0].clone(), plan.connection_epoch)?
            .companion
            .ok_or(PublicSupplementPollerError::UnsupportedFeed)?;
        self.fetch_url(plan, &companion).await.map(Some)
    }

    /// One read of `url` under the plan's venue, market, weight and class.
    async fn fetch_url(
        &self,
        plan: &SupplementRequest,
        url: &url::Url,
    ) -> Result<Vec<u8>, PublicSupplementPollerError> {
        let permit = self
            .rest_authority
            .acquire_recovery_public(
                "exi:public-rest",
                self.request_class(&plan.feed_keys)?,
                plan.venue,
                plan.market_type,
                plan.weight,
            )
            .map_err(|error| match error {
                RestAuthorityError::VenueDeferred { deferral } => {
                    PublicSupplementPollerError::RateLimited {
                        retry_after: deferral.remaining(Instant::now()),
                        detail: format!(
                            "the venue deferred public reads: {}",
                            deferral.venue_evidence
                        ),
                    }
                }
                RestAuthorityError::RateLimited { retry_after } => {
                    PublicSupplementPollerError::BudgetDeferred { retry_after }
                }
                error => error.into(),
            })?;
        let adapter =
            exi_venues::venue_registry::venue(plan.venue).expect("declared supplement venue");
        let response = self
            .client
            .get(url.clone())
            .headers(adapter.rest_headers(plan.market_type))
            .send()
            .await;
        drop(permit);
        let response = response?;
        let status = response.status();
        let headers = adapter
            .rate_headers(response.headers())
            .map_err(|e| PublicSupplementPollerError::Catalog(Box::new(e)))?;
        if let Some(retry_after) = self.rest_authority.record_public_rate_refusal(
            plan.venue,
            plan.market_type,
            status,
            &headers,
            "REST poll",
        )? {
            return Err(PublicSupplementPollerError::RateLimited {
                retry_after,
                detail: format!("the venue answered HTTP {}", status.as_u16()),
            });
        }
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(PublicSupplementPollerError::HttpStatus {
                status: status.as_u16(),
                body: body.chars().take(VENUE_BODY_EXCERPT_CHARS).collect(),
            });
        }
        Ok(response.bytes().await?.to_vec())
    }

    fn record_inputs(&self, plan: &SupplementRequest, family: i32, decoded: bool, count: u64) {
        let family = v1::EventFamily::try_from(family).expect("supplement has a declared family");
        let outcome = if decoded {
            exi_venues::venue_inputs::Outcome::Decoded
        } else {
            exi_venues::venue_inputs::Outcome::Refused
        };
        self.rest_authority.venue_inputs().record(
            exi_venues::venue_inputs::Cell {
                venue: plan.venue as i32,
                market: plan.market_type as i32,
                surface: "public",
                item: exi_venues::venue_inputs::enum_label(family.as_str_name(), "EVENT_FAMILY_"),
            },
            outcome,
            count,
        );
    }

    /// Decode one response for one feed and publish every value it carries.
    /// Returns the last source sequence published.
    fn publish_body(
        &self,
        plan: &SupplementRequest,
        body: &[u8],
        companion: Option<&[u8]>,
        feed_key: &v1::FeedKey,
        connection_epoch: u64,
    ) -> Result<Option<u64>, PublicSupplementPollerError> {
        let receive_timestamp = self.wall.receive_timestamp()?;
        let frame = RawVenueFrame::new(
            plan.venue,
            plan.market_type,
            connection_epoch,
            &receive_timestamp,
            body,
        )?;
        let track_taker_volume_period = plan.venue == v1::ExiVenue::Okx
            && feed_key.family == v1::EventFamily::TakerVolume as i32;
        let last_delivered_period_ms = if track_taker_volume_period {
            self.schedules
                .lock()
                .map_err(|_| PublicSupplementPollerError::LockPoisoned)?
                .iter()
                .find(|schedule| schedule.feed_key == *feed_key)
                .expect("a due feed retains its schedule while publishing")
                .last_delivered_period_ms
        } else {
            None
        };
        let decoded = supplement(plan.venue)?.decode(frame, companion, feed_key);
        self.record_inputs(
            plan,
            feed_key.family,
            decoded.is_ok(),
            decoded.as_ref().map_or(1, |events| events.len() as u64),
        );
        let mut events = decoded?;
        if track_taker_volume_period {
            events = venue_registry::okx::taker_volume_rows_after(events, last_delivered_period_ms);
        }
        let mut last_source_sequence = None;
        for event in events {
            let period_ms = track_taker_volume_period
                .then(|| venue_registry::okx::taker_volume_period_ms(&event));
            let draft = rebind_feed_key(event, feed_key)?;
            self.cache.observe(&draft)?;
            last_source_sequence = draft
                .contract()
                .source_sequence_last
                .or(last_source_sequence);
            let Some((published, delivered)) = self.hub.publish_with_delivery(draft)? else {
                continue;
            };
            if delivered {
                if let Some(period_ms) = period_ms {
                    let mut schedules = self
                        .schedules
                        .lock()
                        .map_err(|_| PublicSupplementPollerError::LockPoisoned)?;
                    let last_delivered_period_ms = &mut schedules
                        .iter_mut()
                        .find(|schedule| schedule.feed_key == *feed_key)
                        .expect("a due feed retains its schedule while publishing")
                        .last_delivered_period_ms;
                    *last_delivered_period_ms = Some(
                        last_delivered_period_ms.map_or(period_ms, |last| last.max(period_ms)),
                    );
                }
            }
            if let Some(books) = &self.books {
                books
                    .observe(&published, Ok(crate::venue::NativeBook::NotMaintained))
                    .map_err(PublicFramePipelineError::from)?;
            }
        }
        Ok(last_source_sequence)
    }

    /// Report one failed read on the feeds it served. A venue refusal is the
    /// venue's answer, not a network interruption.
    fn report(
        &self,
        feed_keys: &[v1::FeedKey],
        connection_epoch: u64,
        error: &PublicSupplementPollerError,
    ) -> Result<(), PublicSupplementPollerError> {
        tracing::warn!(
            venue = self.venue.as_str_name(),
            feed_count = feed_keys.len(),
            error = %error,
            "EXI public REST read failed"
        );
        let problem = poller_problem(error);
        if let Some(books) = &self.books {
            books
                .source_failed(feed_keys, problem.clone())
                .map_err(PublicFramePipelineError::from)?;
        }
        let (state, gap_cause) = match error {
            PublicSupplementPollerError::Request(_) => (
                v1::FeedConnectionState::Disconnected,
                Some(v1::FeedGapCause::NetworkInterruption),
            ),
            PublicSupplementPollerError::Decode(_) => (
                v1::FeedConnectionState::Connected,
                Some(v1::FeedGapCause::DecoderRejection),
            ),
            PublicSupplementPollerError::InstrumentUnavailable { .. }
            | PublicSupplementPollerError::Catalog(_) => {
                (v1::FeedConnectionState::Connecting, None)
            }
            _ => (v1::FeedConnectionState::Connected, None),
        };
        publish_feed_problem(
            &self.hub,
            feed_keys,
            connection_epoch,
            state,
            gap_cause,
            problem,
        )?;
        Ok(())
    }
}

fn supplement(
    venue: v1::ExiVenue,
) -> Result<&'static dyn SupplementVenue, PublicSupplementPollerError> {
    venue_registry::venue(venue)
        .and_then(|adapter| adapter.supplement())
        .ok_or(PublicSupplementPollerError::UnsupportedFeed)
}

fn depth_snapshot_feed(
    delta_feed: &v1::FeedKey,
) -> Result<v1::FeedKey, PublicSupplementPollerError> {
    delta_feed.validate_contract()?;
    let venue = delta_feed
        .instrument
        .as_ref()
        .and_then(|instrument| v1::ExiVenue::try_from(instrument.venue).ok())
        .ok_or(PublicSupplementPollerError::UnsupportedFeed)?;
    supplement(venue)?
        .depth_snapshot_feed(delta_feed)
        .map_err(Into::into)
}

/// The delay before one feed's next read after consecutive failures: one
/// second for the first, doubling per further failure and capped at an hour,
/// so retry traffic does not compete with the feeds that are working.
fn backed_off(interval: Duration, consecutive_failures: u32) -> Duration {
    if consecutive_failures == 0 {
        return interval;
    }
    let doublings = (consecutive_failures - 1).min(MAX_FAILURE_BACKOFF_DOUBLINGS);
    FAILURE_RETRY_FLOOR
        .saturating_mul(1u32 << doublings)
        .min(MAX_FAILURE_BACKOFF)
}

fn rebind_feed_key(
    event: UnsequencedMarketEvent,
    feed_key: &v1::FeedKey,
) -> Result<UnsequencedMarketEvent, PublicSupplementPollerError> {
    let mut contract = event.contract().clone();
    contract.feed_key = Some(feed_key.clone());
    Ok(UnsequencedMarketEvent::new(contract)?)
}

fn poller_problem(error: &PublicSupplementPollerError) -> v1::Problem {
    let (error_id, category, retry_disposition, title) = match error {
        PublicSupplementPollerError::CatalogNotLoaded { .. } => (
            SUPPLEMENT_NOT_READY_ERROR_ID,
            v1::ProblemCategory::Dependency,
            v1::RetryDisposition::Retryable,
            "Public REST catalog is still loading",
        ),
        PublicSupplementPollerError::InstrumentUnavailable { title, .. } => (
            SUPPLEMENT_NOT_READY_ERROR_ID,
            v1::ProblemCategory::Dependency,
            v1::RetryDisposition::Retryable,
            *title,
        ),
        PublicSupplementPollerError::Request(_) => (
            SUPPLEMENT_REQUEST_ERROR_ID,
            v1::ProblemCategory::Dependency,
            v1::RetryDisposition::Retryable,
            "Public REST request failed",
        ),
        PublicSupplementPollerError::HttpStatus { .. } => (
            SUPPLEMENT_HTTP_ERROR_ID,
            v1::ProblemCategory::Upstream,
            v1::RetryDisposition::Retryable,
            "Venue refused a public REST read",
        ),
        PublicSupplementPollerError::RateLimited { .. }
        | PublicSupplementPollerError::BudgetDeferred { .. } => (
            SUPPLEMENT_HTTP_ERROR_ID,
            v1::ProblemCategory::RateLimit,
            v1::RetryDisposition::Retryable,
            "Public REST read deferred",
        ),
        PublicSupplementPollerError::Decode(_) => (
            SUPPLEMENT_DECODE_ERROR_ID,
            v1::ProblemCategory::Upstream,
            v1::RetryDisposition::Retryable,
            "Public REST payload was rejected",
        ),
        PublicSupplementPollerError::UnsupportedFeed
        | PublicSupplementPollerError::VenueAdapterMissing
        | PublicSupplementPollerError::Contract(_) => (
            SUPPLEMENT_PIPELINE_ERROR_ID,
            v1::ProblemCategory::Capability,
            v1::RetryDisposition::Terminal,
            "Public REST feed cannot be acquired",
        ),
        _ => (
            SUPPLEMENT_PIPELINE_ERROR_ID,
            v1::ProblemCategory::Internal,
            v1::RetryDisposition::Retryable,
            "Public REST pipeline failed",
        ),
    };
    let retry_after = match error {
        PublicSupplementPollerError::RateLimited { retry_after, .. }
        | PublicSupplementPollerError::BudgetDeferred { retry_after } => Some(v1::Duration {
            duration_value: u64::try_from(retry_after.as_millis()).unwrap_or(u64::MAX),
            unit: v1::TimeUnit::Milliseconds as i32,
        }),
        _ => None,
    };
    v1::Problem {
        error_id,
        category: category as i32,
        title: title.to_owned(),
        detail: error.to_string(),
        retry_disposition: retry_disposition as i32,
        retry_after: retry_after.map(Box::new),
        field_violations: Vec::new(),
        authenticated_transport_incident: None,
        historical_refusal: None,
        instrument: None,
        fills_history_refusal: None,
    }
}

#[derive(Default)]
struct SupplementCacheState {
    funding_rates: BTreeMap<String, v1::FundingRateSnapshot>,
    open_interest: BTreeMap<String, v1::OpenInterestSnapshot>,
}

#[derive(Default)]
pub struct PublicSupplementCache {
    state: RwLock<SupplementCacheState>,
}

impl PublicSupplementCache {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn observe(
        &self,
        event: &UnsequencedMarketEvent,
    ) -> Result<(), PublicSupplementCacheError> {
        let contract = event.contract();
        let feed_key = contract
            .feed_key
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "normalized_market_event.feed_key",
            })?;
        let instrument =
            feed_key
                .instrument
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "feed_key.instrument",
                })?;
        let payload = contract
            .payload
            .as_ref()
            .and_then(|payload| payload.payload.as_ref());
        if !matches!(
            payload,
            Some(
                v1::normalized_event_payload::Payload::FundingRate(_)
                    | v1::normalized_event_payload::Payload::OpenInterest(_)
            )
        ) {
            return Ok(());
        }
        // Absent when the venue states no event time.
        let source_timestamp = contract
            .source_timestamps
            .iter()
            .find(|timestamp| timestamp.kind == v1::TimestampKind::SourceEvent as i32)
            .cloned();
        let receive_timestamp = contract
            .receive_timestamp
            .clone()
            .ok_or(PublicSupplementCacheError::MissingReceiveTimestamp)?;
        let mut state = self
            .state
            .write()
            .map_err(|_| PublicSupplementCacheError::LockPoisoned)?;
        match payload {
            Some(v1::normalized_event_payload::Payload::FundingRate(value)) => {
                let snapshot = v1::FundingRateSnapshot {
                    value: Some(value.clone()),
                    source_timestamp: source_timestamp.clone(),
                    receive_timestamp: Some(receive_timestamp),
                    settlement_interval: None,
                };
                snapshot.validate_contract()?;
                state
                    .funding_rates
                    .insert(instrument.instrument_id.clone(), snapshot);
            }
            Some(v1::normalized_event_payload::Payload::OpenInterest(value)) => {
                let snapshot = v1::OpenInterestSnapshot {
                    value: Some(value.clone()),
                    source_timestamp: source_timestamp.clone(),
                    receive_timestamp: Some(receive_timestamp),
                };
                snapshot.validate_contract()?;
                state
                    .open_interest
                    .insert(instrument.instrument_id.clone(), snapshot);
            }
            _ => {}
        }
        Ok(())
    }

    pub fn funding_rates(
        &self,
        request: &v1::GetFundingRatesRequest,
    ) -> Result<v1::GetFundingRatesResult, PublicSupplementCacheError> {
        request.validate_contract()?;
        let state = self
            .state
            .read()
            .map_err(|_| PublicSupplementCacheError::LockPoisoned)?;
        let items = request
            .instruments
            .iter()
            .map(|instrument| v1::FundingRateQueryItem {
                instrument: Some(instrument.clone()),
                outcome: Some(match state.funding_rates.get(&instrument.instrument_id) {
                    Some(snapshot) => {
                        v1::funding_rate_query_item::Outcome::Snapshot(snapshot.clone())
                    }
                    None if is_spot(instrument) => v1::funding_rate_query_item::Outcome::Problem(
                        spot_unsupported_problem("Funding rate"),
                    ),
                    None => v1::funding_rate_query_item::Outcome::NotObserved(v1::NotObserved {}),
                }),
            })
            .collect();
        let result = v1::GetFundingRatesResult {
            outcome: Some(v1::get_funding_rates_result::Outcome::Batch(
                v1::FundingRateBatch { items },
            )),
        };
        result.validate_contract()?;
        Ok(result)
    }

    pub fn open_interest(
        &self,
        request: &v1::GetOpenInterestRequest,
    ) -> Result<v1::GetOpenInterestResult, PublicSupplementCacheError> {
        request.validate_contract()?;
        let state = self
            .state
            .read()
            .map_err(|_| PublicSupplementCacheError::LockPoisoned)?;
        let items = request
            .instruments
            .iter()
            .map(|instrument| v1::OpenInterestQueryItem {
                instrument: Some(instrument.clone()),
                outcome: Some(match state.open_interest.get(&instrument.instrument_id) {
                    Some(snapshot) => {
                        v1::open_interest_query_item::Outcome::Snapshot(snapshot.clone())
                    }
                    None if is_spot(instrument) => v1::open_interest_query_item::Outcome::Problem(
                        spot_unsupported_problem("Open interest"),
                    ),
                    None => v1::open_interest_query_item::Outcome::NotObserved(v1::NotObserved {}),
                }),
            })
            .collect();
        let result = v1::GetOpenInterestResult {
            outcome: Some(v1::get_open_interest_result::Outcome::Batch(
                v1::OpenInterestBatch { items },
            )),
        };
        result.validate_contract()?;
        Ok(result)
    }
}

fn is_spot(instrument: &v1::InstrumentIdentity) -> bool {
    instrument.market_type == v1::MarketType::Spot as i32
}

fn spot_unsupported_problem(label: &str) -> v1::Problem {
    v1::Problem {
        error_id: SUPPLEMENT_UNSUPPORTED_ERROR_ID,
        category: v1::ProblemCategory::Capability as i32,
        title: format!("{label} is unavailable"),
        detail: format!("{label} is unsupported for spot instruments."),
        retry_disposition: v1::RetryDisposition::Terminal as i32,
        retry_after: None,
        field_violations: Vec::new(),
        authenticated_transport_incident: None,
        historical_refusal: None,
        instrument: None,
        fills_history_refusal: None,
    }
}
