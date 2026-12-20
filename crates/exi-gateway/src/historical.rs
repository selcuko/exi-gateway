use crate::clock::receive_timestamp_now;
use crate::venue::declaration::MarketDeclaration;
use crate::venue::historical::{
    contract_timestamp_ceil_ms, source_timestamp_ms, FundingHistoryVenueError,
    FundingRatePageRequest, HistoricalInterval, HistoricalVenueError, KlinePageRequest,
};
use crate::venue::public_seam::RiskTierVenueError;
use crate::venue::{catalog_not_discovered_problem, VenueDecimalError};
use crate::{
    AdmissionRejectionReason, ExiConfig, RestAuthority, RestAuthorityError, RestWorkClass,
    VenueEndpoints,
};
use exi_contract::v1;
use exi_contract::{
    historical_funding_rate_query_fingerprint, historical_kline_interval_token,
    historical_kline_query_fingerprint, historical_mark_price_kline_query_fingerprint,
    ContractValidationError, ValidateContract, HISTORICAL_KLINE_OUTSIDE_VENUE_RETENTION_ERROR_ID,
};
use exi_venues::kline_interval::{canonical_chart_kline_interval, KlineIntervalBoundary};
use exi_venues::venue::history_acquisition::HISTORICAL_RATE_LIMIT_ERROR_ID;
use exi_venues::venue_inputs::Outcome;
use exi_venues::venue_registry::{declaration, find_declaration};
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use thiserror::Error;
use tokio::time::Instant;
use url::Url;

const HISTORICAL_INVALID_REQUEST_ERROR_ID: u32 = 7_641;
const HISTORICAL_UNSUPPORTED_ERROR_ID: u32 = 7_642;
const HISTORICAL_REQUEST_ERROR_ID: u32 = 7_644;
const HISTORICAL_HTTP_ERROR_ID: u32 = 7_645;
const HISTORICAL_DECODE_ERROR_ID: u32 = 7_646;
const HISTORICAL_INTERNAL_ERROR_ID: u32 = 7_647;
const OPEN_SPAN_NO_CANDLE_ERROR_ID: u32 = 7_652;
/// One hundred maximum-size venue pages.
const HISTORICAL_CACHE_CAPACITY_SLOTS: usize = 100_000;
/// Venue REST can revise a just-closed Kline; keep the settling tail out of the cache.
const HISTORICAL_CACHE_SETTLING_INTERVALS: i64 = 2;

#[derive(Debug, Clone, Copy)]
pub enum HistoricalObservationKind {
    ExchangeTime,
    Klines,
    MarkPriceKlines,
    FundingRates,
    RiskTiers,
}

/// One public response observed before historical decoding or HTTP refusal.
pub struct HistoricalObservation<'a> {
    pub kind: HistoricalObservationKind,
    pub venue: v1::ExiVenue,
    pub market_type: v1::MarketType,
    pub requested_url: &'a Url,
    pub effective_url: &'a Url,
    pub status: u16,
    pub observed_at: &'a v1::Timestamp,
    pub body: &'a [u8],
}

/// The manual capture retains venue bytes through the production read path.
pub trait HistoricalObserver: Send + Sync {
    fn max_response_bytes(&self) -> io::Result<usize>;
    fn observe(&self, response: HistoricalObservation<'_>) -> io::Result<()>;
}

/// The closed candles EXI read, each with the time it read it.
/// EXI records no absence: a window is read from the venue again from the
/// first open it holds no candle for.
#[derive(Default)]
struct HistoricalKlineCache {
    state: RwLock<HistoricalKlineCacheState>,
}

#[derive(Default)]
struct HistoricalKlineCacheState {
    series: BTreeMap<String, HistoricalKlineSeriesCache>,
    series_keys: BTreeMap<u64, String>,
    admission_order: VecDeque<(u64, i64)>,
    next_series_id: u64,
}

struct HistoricalKlineSeriesCache {
    id: u64,
    slots: BTreeMap<i64, CachedKline>,
}

struct CachedKline {
    kline: v1::HistoricalKline,
    observed_at: v1::Timestamp,
}

/// The candles EXI holds from a window's first open up to the first open it
/// holds none for.
struct HeldKlines {
    klines: Vec<v1::HistoricalKline>,
    /// The earliest time EXI read one of them.
    observed_at: v1::Timestamp,
    /// The first open after them: the window's end when EXI holds them all.
    next_open_ms: i64,
}

impl HistoricalKlineCache {
    /// The window's candles EXI holds from `cursor_ms` on, or `None` when it
    /// holds no candle for that open.
    fn held(
        &self,
        key: &str,
        cursor_ms: i64,
        page_end_exclusive_ms: i64,
        interval_ms: i64,
    ) -> Option<HeldKlines> {
        let state = self
            .state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let series = state.series.get(key)?;
        let mut klines = Vec::new();
        let mut observed_at: Option<&v1::Timestamp> = None;
        let mut open_ms = cursor_ms;
        while open_ms < page_end_exclusive_ms {
            let Some(slot) = series.slots.get(&open_ms) else {
                break;
            };
            klines.push(slot.kline.clone());
            if observed_at
                .is_none_or(|earliest| slot.observed_at.epoch_value < earliest.epoch_value)
            {
                observed_at = Some(&slot.observed_at);
            }
            open_ms = open_ms.checked_add(interval_ms)?;
        }
        Some(HeldKlines {
            klines,
            observed_at: *observed_at?,
            next_open_ms: open_ms.min(page_end_exclusive_ms),
        })
    }

    /// Record the candles one venue read returned. A candle replaces the one
    /// EXI held for the same open: the venue's later answer stands.
    fn store(
        &self,
        key: &str,
        klines: &[v1::HistoricalKline],
        observed_at: &v1::Timestamp,
    ) -> Result<(), HistoricalKlineServiceError> {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let series_id = if let Some(series) = state.series.get(key) {
            series.id
        } else {
            let id = state.next_series_id;
            state.next_series_id = id
                .checked_add(1)
                .ok_or(HistoricalKlineServiceError::IntervalOverflow)?;
            state.series.insert(
                key.to_owned(),
                HistoricalKlineSeriesCache {
                    id,
                    slots: BTreeMap::new(),
                },
            );
            state.series_keys.insert(id, key.to_owned());
            id
        };
        for kline in klines {
            let open_ms = kline_open_ms(kline)?;
            let replaced = state
                .series
                .get_mut(key)
                .expect("historical cache series was just established")
                .slots
                .insert(
                    open_ms,
                    CachedKline {
                        kline: kline.clone(),
                        observed_at: *observed_at,
                    },
                )
                .is_some();
            if !replaced {
                state.admission_order.push_back((series_id, open_ms));
            }
        }
        while state.admission_order.len() > HISTORICAL_CACHE_CAPACITY_SLOTS {
            let Some((evicted_series_id, evicted_open_ms)) = state.admission_order.pop_front()
            else {
                break;
            };
            let Some(evicted_key) = state.series_keys.get(&evicted_series_id).cloned() else {
                continue;
            };
            let remove_series = if let Some(series) = state.series.get_mut(&evicted_key) {
                series.slots.remove(&evicted_open_ms);
                series.slots.is_empty()
            } else {
                false
            };
            if remove_series {
                state.series.remove(&evicted_key);
                state.series_keys.remove(&evicted_series_id);
            }
        }
        Ok(())
    }
}

fn kline_open_ms(kline: &v1::HistoricalKline) -> Result<i64, HistoricalKlineServiceError> {
    Ok(contract_timestamp_ceil_ms(
        kline
            .open_time
            .as_ref()
            .ok_or(HistoricalKlineServiceError::MalformedResponse(
                "historical kline has no open time",
            ))?,
    )?)
}

#[derive(Debug, Error)]
pub enum HistoricalKlineServiceError {
    #[error("invalid historical-kline contract: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("historical-kline HTTP client failed: {0}")]
    Request(#[from] reqwest::Error),
    #[error("historical-kline request returned HTTP {0}")]
    HttpStatus(u16),
    #[error("historical-kline scope has no compiled venue adapter")]
    VenueAdapterMissing,
    #[error("{0}")]
    HistoryUnavailable(&'static str),
    #[error("historical-kline interval is unsupported for this venue and market")]
    UnsupportedInterval,
    #[error("historical-kline continuation does not belong to this query")]
    ContinuationMismatch,
    #[error("historical-kline request timestamp is outside the venue query range")]
    TimestampOutOfRange,
    #[error("historical-kline interval arithmetic overflowed")]
    IntervalOverflow,
    #[error("{0}")]
    NativeInstrument(String),
    #[error("the venue catalog for this market has not been read yet")]
    CatalogNotRead,
    #[error("{0}")]
    CatalogUnavailable(String),
    #[error("historical-kline response is malformed: {0}")]
    MalformedResponse(&'static str),
    #[error("historical-kline upstream reports failure code {code}: {message}")]
    UpstreamFailure { code: i64, message: String },
    #[error("historical-kline response decimal is invalid: {0}")]
    Decimal(#[from] VenueDecimalError),
    #[error("historical-kline window opens before the oldest candle the venue serves: {detail}")]
    OutsideVenueRetention {
        oldest_retained_time: Option<v1::Timestamp>,
        detail: &'static str,
    },
    #[error("historical-kline request was rejected by the bounded scheduler: {0:?}")]
    SchedulerAdmission(AdmissionRejectionReason),
    #[error("historical-kline venue capacity is exhausted")]
    RateLimited(Duration),
    #[error("EXI postponed the historical read to keep the trading and account reserve")]
    Postponed(Duration),
    #[error(transparent)]
    RestAuthority(#[from] RestAuthorityError),
    #[error(transparent)]
    Clock(#[from] crate::ExiClockError),
    #[error("historical public capture failed: {0}")]
    Observation(#[from] io::Error),
}

/// The outcome of a historical read's answers: a read that succeeded or whose
/// error names a typed answer is decoded, and one whose answer could not be
/// expressed is refused.
fn observed_outcome<T, E>(result: &Result<T, E>, expressed: impl FnOnce(&E) -> bool) -> Outcome {
    match result {
        Ok(_) => Outcome::Decoded,
        Err(error) if expressed(error) => Outcome::Decoded,
        Err(_) => Outcome::Refused,
    }
}

/// Whether EXI expressed the venue's answer. A typed venue refusal is
/// expressed; an undecodable body or an invalid contract answer is not.
fn history_expressed(error: &HistoricalKlineServiceError) -> bool {
    !matches!(
        error,
        HistoricalKlineServiceError::Contract(_)
            | HistoricalKlineServiceError::MalformedResponse(_)
            | HistoricalKlineServiceError::Decimal(_)
    )
}

fn funding_expressed(error: &FundingHistoryServiceError) -> bool {
    match error {
        FundingHistoryServiceError::Contract(_)
        | FundingHistoryServiceError::Venue(
            FundingHistoryVenueError::MalformedResponse(_)
            | FundingHistoryVenueError::Decimal(_)
            | FundingHistoryVenueError::Contract(_),
        ) => false,
        FundingHistoryServiceError::Transport(error) => history_expressed(error),
        _ => true,
    }
}

fn risk_tier_expressed(error: &RiskTierServiceError) -> bool {
    match error {
        RiskTierServiceError::Contract(_)
        | RiskTierServiceError::Venue(
            RiskTierVenueError::MalformedResponse(_) | RiskTierVenueError::Decimal(_),
        ) => false,
        RiskTierServiceError::Transport(error) => history_expressed(error),
        _ => true,
    }
}

impl From<HistoricalVenueError> for HistoricalKlineServiceError {
    fn from(error: HistoricalVenueError) -> Self {
        match error {
            HistoricalVenueError::Contract(error) => Self::Contract(error),
            HistoricalVenueError::MalformedResponse(detail) => Self::MalformedResponse(detail),
            HistoricalVenueError::UpstreamFailure { code, message } => {
                Self::UpstreamFailure { code, message }
            }
            HistoricalVenueError::Decimal(error) => Self::Decimal(error),
            HistoricalVenueError::TimestampOutOfRange => Self::TimestampOutOfRange,
            HistoricalVenueError::IntervalOverflow => Self::IntervalOverflow,
            HistoricalVenueError::UnsupportedInterval => Self::UnsupportedInterval,
            HistoricalVenueError::NativeInstrument(detail) => Self::NativeInstrument(detail),
            HistoricalVenueError::CatalogNotRead => Self::CatalogNotRead,
            HistoricalVenueError::CatalogUnavailable(detail) => Self::CatalogUnavailable(detail),
            HistoricalVenueError::OutsideVenueRetention {
                oldest_retained_time,
                detail,
            } => Self::OutsideVenueRetention {
                oldest_retained_time,
                detail,
            },
        }
    }
}

#[derive(Debug, Error)]
enum RiskTierServiceError {
    #[error("invalid risk-tier contract: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("risk-tier scope has no public venue reader")]
    Unsupported,
    #[error(transparent)]
    Venue(#[from] RiskTierVenueError),
    #[error(transparent)]
    Transport(#[from] HistoricalKlineServiceError),
    #[error(transparent)]
    Clock(#[from] crate::ExiClockError),
}

#[derive(Debug, Error)]
enum FundingHistoryServiceError {
    #[error("invalid funding-history contract: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("funding-history continuation does not belong to this query")]
    ContinuationMismatch,
    #[error("funding-history scope has no venue reader")]
    Unsupported,
    #[error(transparent)]
    Venue(#[from] FundingHistoryVenueError),
    #[error(transparent)]
    Transport(#[from] HistoricalKlineServiceError),
    #[error(transparent)]
    Clock(#[from] crate::ExiClockError),
}

#[derive(Debug)]
struct HistoricalRequestPlan {
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    instrument: v1::InstrumentIdentity,
    interval: HistoricalInterval,
    cursor_ms: i64,
    page_end_exclusive_ms: i64,
    effective_end_ms: i64,
    page_size: usize,
    query_fingerprint_sha256: [u8; 32],
    url: Url,
}

/// The venue's answer for the span still open when EXI asked.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenSpanKline {
    /// The span's open, from the venue's time when EXI planned the read.
    pub open_time: v1::Timestamp,
    /// The venue's candle for that span, marked forming; `None` when the
    /// venue's answer states no candle for it.
    pub kline: Option<v1::KlinePayload>,
    /// When EXI received the venue's answer.
    pub observed_at: v1::Timestamp,
}

pub struct HistoricalKlineService {
    client: reqwest::Client,
    endpoints: BTreeMap<(i32, i32), VenueEndpoints>,
    rest_authority: RestAuthority,
    cache: HistoricalKlineCache,
    venue_clocks: Mutex<BTreeMap<(i32, i32), (Instant, i64)>>,
    /// The last `GetExchangeTime` answer per venue and market, for `/metrics`.
    exchange_times: Mutex<BTreeMap<(i32, i32), v1::ExchangeTimeSnapshot>>,
    observer: Option<Arc<dyn HistoricalObserver>>,
}

impl HistoricalKlineService {
    pub fn new(
        config: &ExiConfig,
        rest_authority: RestAuthority,
    ) -> Result<Self, HistoricalKlineServiceError> {
        let client = reqwest::Client::builder().build()?;
        let endpoints = config
            .venues
            .iter()
            .flat_map(|venue| {
                [v1::MarketType::Spot, v1::MarketType::Futures]
                    .into_iter()
                    .map(move |market_type| {
                        (
                            (venue.venue as i32, market_type as i32),
                            venue.endpoints().clone(),
                        )
                    })
            })
            .collect();
        Ok(Self {
            client,
            endpoints,
            rest_authority,
            cache: HistoricalKlineCache::default(),
            venue_clocks: Mutex::new(BTreeMap::new()),
            exchange_times: Mutex::new(BTreeMap::new()),
            observer: None,
        })
    }

    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn HistoricalObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// The last exchange time each venue and market answered.
    pub fn exchange_time_snapshots(&self) -> Vec<v1::ExchangeTimeSnapshot> {
        self.exchange_times
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect()
    }

    #[must_use]
    pub fn rest_authority(&self) -> RestAuthority {
        self.rest_authority.clone()
    }

    /// Dispatch the additive public queries through the venue's own adapter.
    pub async fn history(
        &self,
        caller: crate::venue::language::CallScope<'_>,
        call: &crate::venue::history_acquisition::PublicHistoryCall,
        credential: Option<(v1::AccountIdentity, exi_venues::SecretValue)>,
        catalog: &crate::catalog::CatalogRegistry,
    ) -> Result<crate::venue::history_acquisition::PublicHistoryReply, HistoricalKlineServiceError>
    {
        call.validate_contract()?;
        let (venue, market_type) = call.venue_market()?;
        self.rest_authority
            .venue_inputs()
            .rest(
                venue,
                market_type,
                call.input_item(),
                self.history_read(caller, call, credential, catalog),
                |_| Outcome::Decoded,
            )
            .await
    }

    async fn history_read(
        &self,
        caller: crate::venue::language::CallScope<'_>,
        call: &crate::venue::history_acquisition::PublicHistoryCall,
        credential: Option<(v1::AccountIdentity, exi_venues::SecretValue)>,
        catalog: &crate::catalog::CatalogRegistry,
    ) -> Result<crate::venue::history_acquisition::PublicHistoryReply, HistoricalKlineServiceError>
    {
        use crate::venue::history_acquisition::{history_problem, HistoryAcquisition};
        let (venue, market) = call.venue_market()?;
        let Some(adapter) = exi_venues::venue_registry::venue(venue) else {
            return Ok(call.refusal(history_problem(
                v1::HistoricalPageProblemId::SourceMappingUnavailable,
                "venue adapter unavailable",
            )));
        };
        let Some(endpoints) = self.endpoints.get(&(venue as i32, market as i32)) else {
            return Ok(call.refusal(history_problem(
                v1::HistoricalPageProblemId::SourceMappingUnavailable,
                "venue market is not configured on this EXI",
            )));
        };
        let mut acquisition = HistoryAcquisition::new(
            &self.client,
            &self.rest_authority,
            caller,
            venue,
            market,
            crate::venue::history_acquisition::HistorySources {
                endpoints,
                credential,
                catalog: catalog.snapshot(&v1::CatalogScope {
                    venue: venue as i32,
                    market_type: market as i32,
                }),
            },
        );
        let base_url = acquisition.url(market, "/");
        let reply = if let Some(deadline) = acquisition.deadline() {
            match tokio::time::timeout_at(
                deadline,
                adapter.history(call, &base_url, &mut acquisition),
            )
            .await
            {
                Ok(Ok(reply)) => reply,
                Ok(Err(problem)) => call.refusal(problem),
                Err(_) => call.refusal(history_problem(
                    v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
                    "historical query deadline exceeded",
                )),
            }
        } else {
            match adapter.history(call, &base_url, &mut acquisition).await {
                Ok(reply) => reply,
                Err(problem) => call.refusal(problem),
            }
        };
        if let Err(problem) = call.check_reply(&reply) {
            return Ok(call.refusal(problem));
        }
        Ok(reply)
    }

    pub async fn exchange_time(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        scope: &v1::CatalogScope,
    ) -> Result<v1::ExchangeTimeSnapshot, HistoricalKlineServiceError> {
        scope.validate_contract()?;
        let venue = v1::ExiVenue::try_from(scope.venue).expect("validated read venue");
        let market_type =
            v1::MarketType::try_from(scope.market_type).expect("validated read market");
        self.rest_authority
            .venue_inputs()
            .rest(
                venue,
                market_type,
                "get_exchange_time",
                self.exchange_time_read(client_id, deadline, scope),
                |result| observed_outcome(result, history_expressed),
            )
            .await
    }

    async fn exchange_time_read(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        scope: &v1::CatalogScope,
    ) -> Result<v1::ExchangeTimeSnapshot, HistoricalKlineServiceError> {
        let venue = v1::ExiVenue::try_from(scope.venue)
            .map_err(|_| HistoricalKlineServiceError::VenueAdapterMissing)?;
        let market_type = v1::MarketType::try_from(scope.market_type)
            .map_err(|_| HistoricalKlineServiceError::VenueAdapterMissing)?;
        let url = self.exchange_time_url(venue, market_type)?;
        let local_before_ms = wall_epoch_ms(&self.rest_authority)?;
        let started_at = Instant::now();
        let waiting = exi_venues::venue_inputs::permit_span();
        let permit = self
            .rest_authority
            .acquire_public(
                client_id,
                RestWorkClass::ClockCorrectness,
                venue,
                market_type,
                exchange_time_weight(venue, market_type),
            )
            .map_err(historical_rest_error)?;
        drop(waiting);
        let response = self
            .fetch_public_body(
                &url,
                venue,
                market_type,
                HistoricalObservationKind::ExchangeTime,
                None,
                deadline,
            )
            .await;
        drop(permit);
        let body = response?;
        let received_at_ms = wall_epoch_ms(&self.rest_authority)?;
        let server_time_ms = decode_exchange_time(venue, market_type, &body)?;
        let observed_at = Instant::now();
        self.rest_authority
            .synchronize_venue_clock(venue, server_time_ms, observed_at)?;
        self.venue_clocks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(
                (venue as i32, market_type as i32),
                (observed_at, server_time_ms),
            );
        let local_midpoint_ms = local_before_ms
            .checked_add(received_at_ms)
            .ok_or(HistoricalKlineServiceError::TimestampOutOfRange)?
            .div_euclid(2);
        let clock_offset_ms = server_time_ms
            .checked_sub(local_midpoint_ms)
            .ok_or(HistoricalKlineServiceError::TimestampOutOfRange)?;
        let round_trip_ns = u64::try_from(started_at.elapsed().as_nanos().max(1))
            .map_err(|_| HistoricalKlineServiceError::TimestampOutOfRange)?;
        let maximum_offset_ms = declaration(venue).clock_offset_tolerance_ms.unsigned_abs();
        let snapshot = v1::ExchangeTimeSnapshot {
            scope: Some(*scope),
            server_time: Some(v1::Timestamp {
                epoch_value: server_time_ms,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::SourceEvent as i32,
            }),
            receive_timestamp: Some(v1::Timestamp {
                epoch_value: received_at_ms,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            }),
            clock_offset: Some(v1::SignedDuration {
                duration_value: clock_offset_ms,
                unit: v1::TimeUnit::Milliseconds as i32,
            }),
            round_trip_time: Some(v1::Duration {
                duration_value: round_trip_ns,
                unit: v1::TimeUnit::Nanoseconds as i32,
            }),
            freshness: Some(v1::Duration {
                duration_value: 1,
                unit: v1::TimeUnit::Nanoseconds as i32,
            }),
            safety: if clock_offset_ms.unsigned_abs() <= maximum_offset_ms {
                v1::ExchangeClockSafety::Safe as i32
            } else {
                v1::ExchangeClockSafety::Unsafe as i32
            },
        };
        snapshot.validate_contract()?;
        self.exchange_times
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert((venue as i32, market_type as i32), snapshot);
        Ok(snapshot)
    }

    /// One venue read of closed mark-price candles. Nothing is cached.
    pub async fn get_mark_price_klines(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::HistoricalMarkPriceKlineRequest,
    ) -> v1::HistoricalMarkPriceKlineResult {
        let outcome = match self.mark_price_page(client_id, deadline, request).await {
            Ok(page) => v1::historical_mark_price_kline_result::Outcome::Page(page),
            Err(error) => v1::historical_mark_price_kline_result::Outcome::Problem(problem(&error)),
        };
        v1::HistoricalMarkPriceKlineResult {
            outcome: Some(outcome),
        }
    }

    async fn mark_price_page(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::HistoricalMarkPriceKlineRequest,
    ) -> Result<v1::HistoricalMarkPriceKlinePage, HistoricalKlineServiceError> {
        request.validate_contract()?;
        let instrument = request
            .instrument
            .as_ref()
            .expect("validated history instrument");
        let venue = v1::ExiVenue::try_from(instrument.venue).expect("validated read venue");
        let market_type =
            v1::MarketType::try_from(instrument.market_type).expect("validated read market");
        self.rest_authority
            .venue_inputs()
            .rest(
                venue,
                market_type,
                "get_historical_mark_price_klines",
                self.mark_price_page_read(client_id, deadline, request),
                |result| observed_outcome(result, history_expressed),
            )
            .await
    }

    async fn mark_price_page_read(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::HistoricalMarkPriceKlineRequest,
    ) -> Result<v1::HistoricalMarkPriceKlinePage, HistoricalKlineServiceError> {
        let class = RestWorkClass::HistoricalBackfill;
        let fingerprint = historical_mark_price_kline_query_fingerprint(request);
        if request.continuation.as_ref().is_some_and(|continuation| {
            continuation.query_fingerprint_sha256.as_slice() != fingerprint
        }) {
            return Err(HistoricalKlineServiceError::ContinuationMismatch);
        }
        let instrument = request
            .instrument
            .clone()
            .expect("validated mark-price request has an instrument");
        let venue = v1::ExiVenue::try_from(instrument.venue)
            .expect("validated instrument has a known venue");
        let market = v1::MarketType::Futures;
        let adapter = exi_venues::venue_registry::venue(venue)
            .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?;
        let reader = adapter.mark_price_history(market).ok_or(
            HistoricalKlineServiceError::HistoryUnavailable(
                "mark-price candle history is unavailable for this venue",
            ),
        )?;
        let interval = match reader.interval(&request.interval) {
            Some(interval) => interval?,
            None => historical_interval(venue, market, &request.interval)?,
        };

        let timestamp = |time: Option<&v1::Timestamp>| {
            contract_timestamp_ceil_ms(time.expect("validated mark-price request has its times"))
        };
        let end_ms = timestamp(request.end_time_exclusive.as_ref())?;
        let cursor_ms = interval.align_open_ms(match &request.continuation {
            Some(continuation) => timestamp(continuation.next_open_time.as_ref())?,
            None => timestamp(request.start_time.as_ref())?,
        })?;
        let empty = |instrument| {
            let page = v1::HistoricalMarkPriceKlinePage {
                instrument: Some(instrument),
                klines: Vec::new(),
                continuation: None,
                observed_at: None,
            };
            page.validate_contract().map(|()| page)
        };
        if cursor_ms >= end_ms {
            return Ok(empty(instrument)?);
        }
        // Only closed candles: the venue answers a forming one with its last price.
        let now_ms = self
            .authoritative_exchange_time_ms(client_id, deadline, venue, market, class)
            .await?;
        let effective_end_ms = end_ms.min(interval.floor_open_ms(now_ms)?);
        if cursor_ms >= effective_end_ms {
            return Ok(empty(instrument)?);
        }
        let wire_page_size = request.page_size.min(reader.page_cap());
        let page_end_exclusive_ms =
            interval.page_end_exclusive_ms(cursor_ms, effective_end_ms, wire_page_size as usize)?;
        let mut url = self
            .endpoints
            .get(&(venue as i32, market as i32))
            .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?
            .futures_rest
            .clone();
        let page_request = KlinePageRequest {
            instrument: &instrument,
            market,
            interval,
            cursor_ms,
            end_inclusive_ms: page_end_exclusive_ms
                .checked_sub(1)
                .ok_or(HistoricalKlineServiceError::TimestampOutOfRange)?,
            page_end_exclusive_ms,
            page_size: request.page_size,
            wire_page_size,
        };
        reader.mark_price_kline_request(&mut url, &page_request)?;
        let permit = self
            .acquire_read(
                client_id,
                deadline,
                class,
                venue,
                market,
                adapter
                    .historical_request_weight(market, page_request.window_page_size()? as usize),
                &url,
            )
            .await?;
        let response = self
            .fetch_public_body(
                &url,
                venue,
                market,
                HistoricalObservationKind::MarkPriceKlines,
                None,
                deadline,
            )
            .await;
        drop(permit);
        let body = response?;
        let observed_at = receive_timestamp_now()?;
        let mut ordered = BTreeMap::new();
        for kline in reader.decode_mark_price_klines(&body, &page_request)? {
            let open_ms = contract_timestamp_ceil_ms(
                kline
                    .open_time
                    .as_ref()
                    .expect("validated mark-price candle has an open time"),
            )?;
            if interval.floor_open_ms(open_ms)? != open_ms {
                return Err(HistoricalKlineServiceError::MalformedResponse(
                    "mark-price candle open time is not interval-aligned",
                ));
            }
            if open_ms < cursor_ms || interval.advance_open_ms(open_ms, 1)? > page_end_exclusive_ms
            {
                continue;
            }
            ordered.entry(open_ms).or_insert(kline);
        }
        // A non-empty answer that stops short is read again from its last open on.
        let last_expected_open_ms = interval.floor_open_ms(page_end_exclusive_ms - 1)?;
        let next_open_ms = match ordered.keys().next_back() {
            Some(&last_open_ms) if last_open_ms < last_expected_open_ms => {
                interval.advance_open_ms(last_open_ms, 1)?
            }
            _ => page_end_exclusive_ms,
        };
        let page = v1::HistoricalMarkPriceKlinePage {
            instrument: Some(instrument),
            klines: ordered.into_values().collect(),
            continuation: (next_open_ms < effective_end_ms).then(|| {
                v1::HistoricalKlineContinuation {
                    next_open_time: Some(source_timestamp_ms(next_open_ms)),
                    query_fingerprint_sha256: fingerprint.to_vec(),
                }
            }),
            observed_at: Some(observed_at),
        };
        page.validate_contract()?;
        Ok(page)
    }

    /// One venue read of settled funding rates. Nothing is cached.
    pub async fn get_funding_rates(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::HistoricalFundingRateRequest,
    ) -> v1::HistoricalFundingRateResult {
        let outcome = match self.funding_rate_page(client_id, deadline, request).await {
            Ok(page) => v1::historical_funding_rate_result::Outcome::Page(page),
            Err(error) => {
                v1::historical_funding_rate_result::Outcome::Problem(funding_problem(&error))
            }
        };
        v1::HistoricalFundingRateResult {
            outcome: Some(outcome),
        }
    }

    async fn funding_rate_page(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::HistoricalFundingRateRequest,
    ) -> Result<v1::HistoricalFundingRatePage, FundingHistoryServiceError> {
        request.validate_contract()?;
        let instrument = request
            .instrument
            .as_ref()
            .expect("validated history instrument");
        let venue = v1::ExiVenue::try_from(instrument.venue).expect("validated read venue");
        let market_type =
            v1::MarketType::try_from(instrument.market_type).expect("validated read market");
        self.rest_authority
            .venue_inputs()
            .rest(
                venue,
                market_type,
                "get_historical_funding_rates",
                self.funding_rate_page_read(client_id, deadline, request),
                |result| observed_outcome(result, funding_expressed),
            )
            .await
    }

    async fn funding_rate_page_read(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::HistoricalFundingRateRequest,
    ) -> Result<v1::HistoricalFundingRatePage, FundingHistoryServiceError> {
        let fingerprint = historical_funding_rate_query_fingerprint(request);
        if request.continuation.as_ref().is_some_and(|continuation| {
            continuation.query_fingerprint_sha256.as_slice() != fingerprint
        }) {
            return Err(FundingHistoryServiceError::ContinuationMismatch);
        }
        let instrument = request
            .instrument
            .as_ref()
            .expect("validated funding request has an instrument");
        let venue = v1::ExiVenue::try_from(instrument.venue)
            .expect("validated instrument has a known venue");
        let market = v1::MarketType::Futures;
        let adapter = exi_venues::venue_registry::venue(venue)
            .ok_or(FundingHistoryServiceError::Unsupported)?;
        let reader = adapter
            .funding_history(market)
            .ok_or(FundingHistoryServiceError::Unsupported)?;
        let timestamp = |time: Option<&v1::Timestamp>| {
            contract_timestamp_ceil_ms(time.expect("validated funding request has its times"))
                .map_err(HistoricalKlineServiceError::from)
        };
        let (start_ms, end_exclusive_ms) = match &request.continuation {
            Some(continuation) => (
                timestamp(continuation.start_time.as_ref())?,
                timestamp(continuation.end_time_exclusive.as_ref())?,
            ),
            None => (
                timestamp(request.start_time.as_ref())?,
                timestamp(request.end_time_exclusive.as_ref())?,
            ),
        };
        let page_request = FundingRatePageRequest {
            instrument,
            start_ms,
            end_exclusive_ms,
            observed_at_ms: self.rest_authority.wall_clock().epoch_ms()?,
            page_size: request.page_size,
            boundary_rows: request
                .continuation
                .as_ref()
                .map(|c| c.boundary_rows.as_slice())
                .unwrap_or_default(),
        };
        let mut url = self
            .endpoints
            .get(&(venue as i32, market as i32))
            .ok_or(FundingHistoryServiceError::Unsupported)?
            .futures_rest
            .clone();
        reader.funding_rate_request(&mut url, &page_request)?;
        let mut previous_boundary = None;
        let body = loop {
            let permit = self
                .acquire_read(
                    client_id,
                    deadline,
                    RestWorkClass::HistoricalBackfill,
                    venue,
                    market,
                    adapter.funding_history_request_weight(market, request.page_size as usize),
                    &url,
                )
                .await?;
            let response = self
                .fetch_public_body(
                    &url,
                    venue,
                    market,
                    HistoricalObservationKind::FundingRates,
                    None,
                    deadline,
                )
                .await;
            drop(permit);
            let body = response?;
            let Some((next, boundary)) =
                reader.funding_rate_next_request(&url, &body, &page_request)?
            else {
                break body;
            };
            if previous_boundary.is_some_and(|held| boundary >= held) {
                return Err(FundingHistoryVenueError::MalformedResponse(
                    "numbered funding history did not move towards older settlements",
                )
                .into());
            }
            previous_boundary = Some(boundary);
            url = next;
        };
        let observed_at = receive_timestamp_now()?;
        let decoded = reader.decode_funding_rates(&body, &page_request)?;
        let page = v1::HistoricalFundingRatePage {
            instrument: Some(instrument.clone()),
            rates: decoded.rates,
            continuation: decoded.remaining.map(|remaining| {
                v1::HistoricalFundingRateContinuation {
                    start_time: Some(source_timestamp_ms(remaining.start_ms)),
                    end_time_exclusive: Some(source_timestamp_ms(remaining.end_exclusive_ms)),
                    query_fingerprint_sha256: fingerprint.to_vec(),
                    boundary_rows: remaining.boundary_rows,
                }
            }),
            observed_at: Some(observed_at),
        };
        page.validate_contract()?;
        Ok(page)
    }

    pub async fn get(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::HistoricalKlineRequest,
    ) -> v1::HistoricalKlineResult {
        let outcome = match self.get_page(client_id, deadline, request).await {
            Ok(page) => v1::historical_kline_result::Outcome::Page(page),
            Err(error) => v1::historical_kline_result::Outcome::Problem(problem(&error)),
        };
        let result = v1::HistoricalKlineResult {
            outcome: Some(outcome),
        };
        debug_assert_eq!(result.validate_contract(), Ok(()));
        result
    }

    /// One venue read of an instrument's public risk tiers; nothing is cached.
    pub async fn get_risk_tiers(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::GetRiskTiersRequest,
    ) -> v1::GetRiskTiersResult {
        let outcome = match self.risk_tier_table(client_id, deadline, request).await {
            Ok(table) => v1::get_risk_tiers_result::Outcome::Table(table),
            Err(error) => v1::get_risk_tiers_result::Outcome::Problem(risk_tier_problem(&error)),
        };
        v1::GetRiskTiersResult {
            outcome: Some(outcome),
        }
    }

    async fn risk_tier_table(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::GetRiskTiersRequest,
    ) -> Result<v1::RiskTierTable, RiskTierServiceError> {
        request.validate_contract()?;
        let instrument = request
            .instrument
            .as_ref()
            .expect("validated history instrument");
        let venue = v1::ExiVenue::try_from(instrument.venue).expect("validated read venue");
        let market_type =
            v1::MarketType::try_from(instrument.market_type).expect("validated read market");
        self.rest_authority
            .venue_inputs()
            .rest(
                venue,
                market_type,
                "get_risk_tiers",
                self.risk_tier_table_read(client_id, deadline, request),
                |result| observed_outcome(result, risk_tier_expressed),
            )
            .await
    }

    async fn risk_tier_table_read(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::GetRiskTiersRequest,
    ) -> Result<v1::RiskTierTable, RiskTierServiceError> {
        let instrument = request
            .instrument
            .as_ref()
            .expect("validated risk-tier request has an instrument");
        let venue = v1::ExiVenue::try_from(instrument.venue)
            .expect("validated instrument has a known venue");
        let market = v1::MarketType::Futures;
        let adapter =
            exi_venues::venue_registry::venue(venue).ok_or(RiskTierServiceError::Unsupported)?;
        let reader = adapter
            .risk_tiers(market)
            .ok_or(RiskTierServiceError::Unsupported)?;
        let mut url = self
            .endpoints
            .get(&(venue as i32, market as i32))
            .ok_or(RiskTierServiceError::Unsupported)?
            .futures_rest
            .clone();
        let request_weight = reader.request(&mut url, instrument)?;
        let permit = self
            .acquire_read(
                client_id,
                deadline,
                match crate::demand::DemandClass::from_contract(request.demand_class) {
                    crate::demand::DemandClass::Trading => RestWorkClass::TradingMarketData,
                    crate::demand::DemandClass::Ordinary => RestWorkClass::PublicSupplement,
                },
                venue,
                market,
                request_weight,
                &url,
            )
            .await?;
        let response = self
            .fetch_public_body(
                &url,
                venue,
                market,
                HistoricalObservationKind::RiskTiers,
                None,
                deadline,
            )
            .await;
        drop(permit);
        let body = response?;
        let observed_at = receive_timestamp_now()?;
        let mut source_endpoint = url;
        source_endpoint.set_query(None);
        let table = v1::RiskTierTable {
            instrument: Some(instrument.clone()),
            tiers: reader.decode(&body, instrument)?,
            observed_at: Some(observed_at),
            source_endpoint: source_endpoint.to_string(),
            clearance_fee: reader.clearance_fee(&body)?,
        };
        table.validate_contract()?;
        Ok(table)
    }

    /// One page at the request's declared class. A consumer's read is always
    /// sent, whatever its class; only a venue's own deferral holds it, and the
    /// read waits for it while the wait fits before `deadline`.
    async fn get_page(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::HistoricalKlineRequest,
    ) -> Result<v1::HistoricalKlinePage, HistoricalKlineServiceError> {
        request.validate_contract()?;
        let instrument = request
            .instrument
            .as_ref()
            .expect("validated history instrument");
        let venue = v1::ExiVenue::try_from(instrument.venue).expect("validated read venue");
        let market_type =
            v1::MarketType::try_from(instrument.market_type).expect("validated read market");
        self.rest_authority
            .venue_inputs()
            .rest(
                venue,
                market_type,
                "get_historical_klines",
                self.get_page_read(client_id, deadline, request),
                |result| observed_outcome(result, history_expressed),
            )
            .await
    }

    async fn get_page_read(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        request: &v1::HistoricalKlineRequest,
    ) -> Result<v1::HistoricalKlinePage, HistoricalKlineServiceError> {
        let class = RestWorkClass::HistoricalBackfill;
        let fingerprint = historical_kline_query_fingerprint(request);
        if request.continuation.as_ref().is_some_and(|continuation| {
            continuation.query_fingerprint_sha256.as_slice() != fingerprint
        }) {
            return Err(HistoricalKlineServiceError::ContinuationMismatch);
        }

        let instrument = request
            .instrument
            .as_ref()
            .expect("validated historical request always has an instrument")
            .clone();
        let venue = v1::ExiVenue::try_from(instrument.venue)
            .expect("validated instrument always has a known venue");
        let market_type = v1::MarketType::try_from(instrument.market_type)
            .expect("validated instrument always has a known market type");
        let interval = historical_interval(venue, market_type, &request.interval)?;
        let start_ms = contract_timestamp_ceil_ms(
            request
                .start_time
                .as_ref()
                .expect("validated historical request always has a start time"),
        )?;
        let end_ms = contract_timestamp_ceil_ms(
            request
                .end_time_exclusive
                .as_ref()
                .expect("validated historical request always has an end time"),
        )?;
        let cursor_ms = request
            .continuation
            .as_ref()
            .map(|continuation| {
                contract_timestamp_ceil_ms(
                    continuation
                        .next_open_time
                        .as_ref()
                        .expect("validated continuation always has a next-open time"),
                )
            })
            .transpose()?
            .unwrap_or(start_ms);
        let cursor_ms = interval.align_open_ms(cursor_ms)?;
        if cursor_ms >= end_ms {
            return empty_page(instrument);
        }
        let requested_page_end_ms =
            interval.page_end_exclusive_ms(cursor_ms, end_ms, request.page_size as usize)?;
        let cache_key = historical_cache_key(&instrument, interval.canonical);
        if let Some(held) = interval
            .fixed_duration_ms()
            .and_then(|interval_ms| {
                self.cache
                    .held(&cache_key, cursor_ms, requested_page_end_ms, interval_ms)
            })
            .filter(|held| held.next_open_ms == requested_page_end_ms)
        {
            return cached_page(
                instrument,
                requested_page_end_ms,
                end_ms,
                request.page_size as usize,
                fingerprint,
                held.klines,
                held.observed_at,
            );
        }
        let now_ms = self
            .authoritative_exchange_time_ms(client_id, deadline, venue, market_type, class)
            .await?;
        let last_closed_boundary_ms = interval.floor_open_ms(now_ms)?;
        let cache_stable_end_exclusive_ms = match interval.fixed_duration_ms() {
            Some(interval_ms) => interval_ms
                .checked_mul(HISTORICAL_CACHE_SETTLING_INTERVALS)
                .and_then(|span| last_closed_boundary_ms.checked_sub(span))
                .ok_or(HistoricalKlineServiceError::TimestampOutOfRange)?,
            None => i64::MIN,
        };
        let effective_end_ms = end_ms.min(last_closed_boundary_ms);

        if cursor_ms >= effective_end_ms {
            return empty_page(instrument);
        }

        // A venue read of this page ends here. EXI answers the candles it holds
        // from the cursor on and reads the venue from the first open it holds
        // none for, with the page size reduced by the held candles. The
        // settling tail is never held, so a page that reaches the last closed
        // candle still reads that tail from the venue.
        let (_, page_end_exclusive_ms) = venue_page_end_ms(
            venue,
            market_type,
            interval,
            cursor_ms,
            effective_end_ms,
            request.page_size,
        )?;
        let held = match interval.fixed_duration_ms().and_then(|interval_ms| {
            self.cache
                .held(&cache_key, cursor_ms, page_end_exclusive_ms, interval_ms)
        }) {
            Some(held) if held.next_open_ms == page_end_exclusive_ms => {
                return cached_page(
                    instrument,
                    page_end_exclusive_ms,
                    effective_end_ms,
                    request.page_size as usize,
                    fingerprint,
                    held.klines,
                    held.observed_at,
                );
            }
            held => held,
        };
        let (read_cursor_ms, read_page_size) = match &held {
            Some(held) => (
                held.next_open_ms,
                request.page_size.saturating_sub(held.klines.len() as u32),
            ),
            None => (cursor_ms, request.page_size),
        };
        let (url, page_end_exclusive_ms, weight) = self.plan_url(
            &instrument,
            interval,
            read_cursor_ms,
            page_end_exclusive_ms,
            read_page_size,
        )?;
        let plan = HistoricalRequestPlan {
            venue,
            market_type,
            instrument,
            interval,
            cursor_ms: read_cursor_ms,
            page_end_exclusive_ms,
            effective_end_ms,
            page_size: read_page_size as usize,
            query_fingerprint_sha256: fingerprint,
            url,
        };
        let permit = self
            .acquire_read(
                client_id,
                deadline,
                class,
                plan.venue,
                plan.market_type,
                weight,
                &plan.url,
            )
            .await?;
        let response = self
            .fetch_public_body(
                &plan.url,
                plan.venue,
                plan.market_type,
                HistoricalObservationKind::Klines,
                None,
                deadline,
            )
            .await;
        drop(permit);
        let body = response?;
        let observed_at = receive_timestamp_now()?;
        let decoded = decode_response(&plan, &body)?;
        let mut page = build_page(plan, decoded, observed_at)?;
        if interval.fixed_duration_ms().is_some() {
            let settled = page
                .klines
                .iter()
                .filter(|kline| {
                    kline_open_ms(kline)
                        .is_ok_and(|open_ms| open_ms < cache_stable_end_exclusive_ms)
                })
                .cloned()
                .collect::<Vec<_>>();
            self.cache.store(&cache_key, &settled, &observed_at)?;
        }
        // The held candles precede the venue's, and the page states the
        // earliest time EXI read one of its candles.
        if let Some(held) = held {
            page.klines.splice(0..0, held.klines);
            page.observed_at = Some(held.observed_at);
            page.validate_contract()?;
        }
        Ok(page)
    }

    /// The answer to one stream's open-span demand on a Kline feed: the
    /// venue's forming candle, or the problem that stands for it.
    pub async fn open_span_candle(
        &self,
        client_id: &str,
        class: crate::demand::DemandClass,
        feed_key: &v1::FeedKey,
    ) -> Result<v1::OpenSpanCandle, crate::ExiClockError> {
        use v1::open_span_candle::Outcome;

        let instrument = feed_key
            .instrument
            .as_ref()
            .expect("admitted feed has an instrument");
        let interval = feed_key
            .parameters
            .as_ref()
            .and_then(|parameters| parameters.interval.as_deref())
            .expect("admitted Kline feed has an interval");
        let (outcome, observed_at) = match self
            .open_span_kline(client_id, None, class, instrument, interval)
            .await
        {
            Ok(OpenSpanKline {
                kline: Some(kline),
                observed_at,
                ..
            }) => (Outcome::Candle(kline), observed_at),
            Ok(OpenSpanKline {
                kline: None,
                open_time,
                observed_at,
            }) => (
                Outcome::Problem(v1::Problem {
                    error_id: OPEN_SPAN_NO_CANDLE_ERROR_ID,
                    category: v1::ProblemCategory::Upstream as i32,
                    title: "The venue states no candle for the open span".to_owned(),
                    detail: format!(
                        "the venue's answer lists no candle opening at {} ms",
                        open_time.epoch_value
                    ),
                    retry_disposition: v1::RetryDisposition::Terminal as i32,
                    ..v1::Problem::default()
                }),
                observed_at,
            ),
            Err(error) => (
                Outcome::Problem(problem(&error)),
                crate::clock::producer_timestamp_now()?,
            ),
        };
        Ok(v1::OpenSpanCandle {
            feed_key: Some(feed_key.clone()),
            outcome: Some(outcome),
            observed_at: Some(observed_at),
        })
    }

    /// One venue read of the candle for the span still open at the venue's
    /// time, at the caller's class and through the same budget as every
    /// public read. Nothing is cached: the candle is still changing.
    pub async fn open_span_kline(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        class: crate::demand::DemandClass,
        instrument: &v1::InstrumentIdentity,
        interval: &str,
    ) -> Result<OpenSpanKline, HistoricalKlineServiceError> {
        instrument.validate_contract()?;
        let venue = v1::ExiVenue::try_from(instrument.venue).expect("validated read venue");
        let market_type =
            v1::MarketType::try_from(instrument.market_type).expect("validated read market");
        self.rest_authority
            .venue_inputs()
            .rest(
                venue,
                market_type,
                "get_open_span_kline",
                self.open_span_kline_read(client_id, deadline, class, instrument, interval),
                |result| observed_outcome(result, history_expressed),
            )
            .await
    }

    async fn open_span_kline_read(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        class: crate::demand::DemandClass,
        instrument: &v1::InstrumentIdentity,
        interval: &str,
    ) -> Result<OpenSpanKline, HistoricalKlineServiceError> {
        let class = match class {
            crate::demand::DemandClass::Trading => RestWorkClass::TradingMarketData,
            crate::demand::DemandClass::Ordinary => RestWorkClass::PublicSupplement,
        };
        let venue = v1::ExiVenue::try_from(instrument.venue).expect("validated read venue");
        let market_type =
            v1::MarketType::try_from(instrument.market_type).expect("validated read market");
        let adapter = exi_venues::venue_registry::venue(venue)
            .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?;
        let interval = historical_interval(venue, market_type, interval)?;
        let now_ms = self
            .authoritative_exchange_time_ms(client_id, deadline, venue, market_type, class)
            .await?;
        let request = KlinePageRequest::open_span(instrument, market_type, interval, now_ms)?;
        let endpoints = self
            .endpoints
            .get(&(venue as i32, market_type as i32))
            .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?;
        let mut url = match market_type {
            v1::MarketType::Futures => endpoints.futures_rest.clone(),
            _ => endpoints.spot_rest.clone(),
        };
        adapter.kline_request(&mut url, &request)?;
        let weight =
            adapter.historical_request_weight(market_type, request.window_page_size()? as usize);
        let permit = self
            .acquire_read(client_id, deadline, class, venue, market_type, weight, &url)
            .await?;
        let response = self
            .fetch_public_body(
                &url,
                venue,
                market_type,
                HistoricalObservationKind::Klines,
                None,
                deadline,
            )
            .await;
        drop(permit);
        let body = response?;
        let observed_at = receive_timestamp_now()?;
        let kline = adapter.decode_open_span_kline(&body, &request)?;
        if let Some(kline) = &kline {
            kline.validate_contract()?;
        }
        Ok(OpenSpanKline {
            open_time: source_timestamp_ms(request.cursor_ms),
            kline,
            observed_at,
        })
    }

    /// The venue request for one page, where that page ends, and the weight
    /// the venue charges for it.
    fn plan_url(
        &self,
        instrument: &v1::InstrumentIdentity,
        interval: HistoricalInterval,
        cursor_ms: i64,
        effective_end_ms: i64,
        page_size: u32,
    ) -> Result<(Url, i64, u32), HistoricalKlineServiceError> {
        let venue = v1::ExiVenue::try_from(instrument.venue)
            .expect("validated instrument always has a known venue");
        let market_type = v1::MarketType::try_from(instrument.market_type)
            .expect("validated instrument always has a known market type");
        let endpoints = self
            .endpoints
            .get(&(venue as i32, market_type as i32))
            .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?;
        let mut url = match market_type {
            v1::MarketType::Spot => endpoints.spot_rest.clone(),
            v1::MarketType::Futures => endpoints.futures_rest.clone(),
            v1::MarketType::Unspecified => unreachable!("validated market is concrete"),
        };
        let (wire_page_size, page_end_exclusive_ms) = venue_page_end_ms(
            venue,
            market_type,
            interval,
            cursor_ms,
            effective_end_ms,
            page_size,
        )?;
        let end_inclusive_ms = page_end_exclusive_ms
            .checked_sub(1)
            .ok_or(HistoricalKlineServiceError::TimestampOutOfRange)?;
        let request = KlinePageRequest {
            instrument,
            market: market_type,
            interval,
            cursor_ms,
            end_inclusive_ms,
            page_end_exclusive_ms,
            page_size,
            wire_page_size,
        };
        let adapter = exi_venues::venue_registry::venue(venue)
            .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?;
        adapter.kline_request(&mut url, &request)?;
        let weight =
            adapter.historical_request_weight(market_type, request.window_page_size()? as usize);
        Ok((url, page_end_exclusive_ms, weight))
    }

    async fn authoritative_exchange_time_ms(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        class: RestWorkClass,
    ) -> Result<i64, HistoricalKlineServiceError> {
        self.rest_authority
            .venue_inputs()
            .rest(
                venue,
                market_type,
                "get_exchange_time",
                self.authoritative_exchange_time_ms_read(
                    client_id,
                    deadline,
                    venue,
                    market_type,
                    class,
                ),
                |result| observed_outcome(result, history_expressed),
            )
            .await
    }

    async fn authoritative_exchange_time_ms_read(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        class: RestWorkClass,
    ) -> Result<i64, HistoricalKlineServiceError> {
        let scope = (venue as i32, market_type as i32);
        let synced = self
            .venue_clocks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&scope)
            .copied();
        if let Some((observed_at, server_time_ms)) = synced {
            let elapsed_ms = i64::try_from(observed_at.elapsed().as_millis())
                .map_err(|_| HistoricalKlineServiceError::TimestampOutOfRange)?;
            let venue_now_ms = server_time_ms
                .checked_add(elapsed_ms)
                .ok_or(HistoricalKlineServiceError::TimestampOutOfRange)?;
            // A VM pause freezes the monotonic anchor; wall clock detects it.
            if venue_now_ms.abs_diff(wall_epoch_ms(&self.rest_authority)?) <= 60_000 {
                return Ok(venue_now_ms);
            }
            self.venue_clocks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&scope);
        }
        let url = self.exchange_time_url(venue, market_type)?;
        let permit = self
            .acquire_read(
                client_id,
                deadline,
                class,
                venue,
                market_type,
                exchange_time_weight(venue, market_type),
                &url,
            )
            .await?;
        let response = self
            .fetch_public_body(
                &url,
                venue,
                market_type,
                HistoricalObservationKind::ExchangeTime,
                None,
                deadline,
            )
            .await;
        drop(permit);
        let body = response?;
        let observed_at = Instant::now();
        let server_time_ms = decode_exchange_time(venue, market_type, &body)?;
        self.rest_authority
            .synchronize_venue_clock(venue, server_time_ms, observed_at)?;
        self.venue_clocks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(scope, (observed_at, server_time_ms));
        let elapsed_ms = i64::try_from(observed_at.elapsed().as_millis())
            .map_err(|_| HistoricalKlineServiceError::TimestampOutOfRange)?;
        server_time_ms
            .checked_add(elapsed_ms)
            .ok_or(HistoricalKlineServiceError::TimestampOutOfRange)
    }

    /// Sleeps until the measured moment the venue budget or deferral frees,
    /// while that moment is before `deadline`; without a deadline it refuses at once.
    #[allow(clippy::too_many_arguments)]
    async fn acquire_read(
        &self,
        client_id: &str,
        deadline: Option<Instant>,
        class: RestWorkClass,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        weight: u32,
        url: &Url,
    ) -> Result<crate::RestPermit, HistoricalKlineServiceError> {
        let _waiting = exi_venues::venue_inputs::permit_span();
        let pool = exi_venues::venue_registry::venue(venue)
            .and_then(|adapter| adapter.public_rate_pool(url));
        if class == RestWorkClass::HistoricalBackfill {
            self.rest_authority
                .acquire_history(client_id, deadline, venue, market_type, weight, pool)
                .await
                .map_err(historical_rest_error)
        } else {
            loop {
                let acquired = self
                    .rest_authority
                    .acquire_public(client_id, class, venue, market_type, weight)
                    .map_err(historical_rest_error);
                match acquired {
                    Err(HistoricalKlineServiceError::RateLimited(wait))
                        if deadline.is_some_and(|deadline| Instant::now() + wait < deadline) =>
                    {
                        tokio::time::sleep(wait).await;
                    }
                    acquired => return acquired,
                }
            }
        }
    }

    fn exchange_time_url(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
    ) -> Result<Url, HistoricalKlineServiceError> {
        let endpoints = self
            .endpoints
            .get(&(venue as i32, market_type as i32))
            .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?;
        let mut url = match market_type {
            v1::MarketType::Spot => endpoints.spot_rest.clone(),
            v1::MarketType::Futures => endpoints.futures_rest.clone(),
            v1::MarketType::Unspecified => unreachable!("historical market is concrete"),
        };
        let time = market_declaration(venue, market_type)?.time;
        url.set_path(time.path);
        url.set_query(time.query);
        Ok(url)
    }

    async fn fetch_public_body(
        &self,
        url: &Url,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        kind: HistoricalObservationKind,
        max_body_bytes: Option<usize>,
        deadline: Option<Instant>,
    ) -> Result<Vec<u8>, HistoricalKlineServiceError> {
        let adapter = exi_venues::venue_registry::venue(venue)
            .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?;
        let timeout = deadline.map_or(
            crate::venue::history_acquisition::HISTORY_REQUEST_TIMEOUT,
            |deadline| deadline.saturating_duration_since(Instant::now()),
        );
        let request = self
            .client
            .get(url.clone())
            .headers(adapter.rest_headers(market_type))
            .timeout(timeout);
        let venue_request = exi_venues::venue_inputs::RestRequest::start();
        let response = request.send().await?;
        venue_request.received(response.status());
        let status = response.status();
        let headers = adapter.rate_headers(response.headers())?;
        let mut response = Some(response);
        let captured_body = if let Some(observer) = &self.observer {
            let raw_response = response
                .take()
                .expect("historical response is not read yet");
            let effective_url = raw_response.url().clone();
            let body = exi_venues::venue::bounded_body(
                raw_response,
                observer
                    .max_response_bytes()?
                    .min(max_body_bytes.unwrap_or(usize::MAX)),
            )
            .await
            .map_err(io::Error::other)?;
            let observed_at = receive_timestamp_now()?;
            observer.observe(HistoricalObservation {
                kind,
                venue,
                market_type,
                requested_url: url,
                effective_url: &effective_url,
                status: status.as_u16(),
                observed_at: &observed_at,
                body: &body,
            })?;
            Some(body)
        } else {
            None
        };
        let rate_feedback = exi_venues::venue_registry::venue(venue)
            .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?
            .rate_feedback_for_url(market_type, url, &headers)?;
        // The venue's own statement, kept with the status it answered with so
        // a deferral never carries EXI's estimate in its place.
        if let Some(retry_after) = self.rest_authority.record_public_rate_refusal(
            venue,
            market_type,
            status,
            &headers,
            "historical",
        )? {
            return Err(HistoricalKlineServiceError::RateLimited(retry_after));
        }
        if !status.is_success() {
            return Err(HistoricalKlineServiceError::HttpStatus(status.as_u16()));
        }
        self.rest_authority
            .observe_rate_feedback(&rate_feedback, venue)?;
        if let Some(body) = captured_body {
            return Ok(body);
        }
        if let Some(max_bytes) = max_body_bytes {
            return exi_venues::venue::bounded_body(
                response.expect("historical response is not read yet"),
                max_bytes,
            )
            .await
            .map_err(io::Error::other)
            .map_err(Into::into);
        }
        response
            .expect("ordinary historical response is not read yet")
            .bytes()
            .await
            .map(|body| body.to_vec())
            .map_err(Into::into)
    }
}

/// Milliseconds since the Unix epoch on the REST authority's wall clock.
fn wall_epoch_ms(authority: &RestAuthority) -> Result<i64, HistoricalKlineServiceError> {
    authority
        .wall_clock()
        .epoch_ms()
        .map_err(|_| HistoricalKlineServiceError::TimestampOutOfRange)
}

fn historical_interval(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    interval: &str,
) -> Result<HistoricalInterval, HistoricalKlineServiceError> {
    let metadata = canonical_chart_kline_interval(interval)
        .ok_or(HistoricalKlineServiceError::UnsupportedInterval)?;
    let venue_adapter = exi_venues::venue_registry::venue(venue)
        .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?;
    let calendar_week_anchor = match metadata.boundary {
        KlineIntervalBoundary::Calendar { unit: "week", .. } => Some(
            venue_adapter
                .calendar_week_anchor(market_type)
                .ok_or(HistoricalKlineServiceError::UnsupportedInterval)?,
        ),
        _ => None,
    };
    let wire = historical_kline_interval_token(venue, market_type, interval)
        .ok_or(HistoricalKlineServiceError::UnsupportedInterval)?;
    Ok(HistoricalInterval {
        canonical: metadata.token,
        boundary: metadata.boundary,
        calendar_week_anchor,
        wire,
    })
}

#[cfg(test)]
pub(crate) fn historical_interval_for_test(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    interval: &str,
) -> Result<HistoricalInterval, HistoricalKlineServiceError> {
    historical_interval(venue, market_type, interval)
}

fn historical_cache_key(instrument: &v1::InstrumentIdentity, interval: &str) -> String {
    format!(
        "{}:{}:{}:{}",
        instrument.venue, instrument.market_type, instrument.venue_symbol, interval
    )
}

fn historical_rest_error(error: RestAuthorityError) -> HistoricalKlineServiceError {
    match error {
        RestAuthorityError::RateLimited { retry_after } => {
            HistoricalKlineServiceError::Postponed(retry_after)
        }
        RestAuthorityError::VenueDeferred { deferral } => {
            // The venue's own statement, not EXI's estimate: report what the
            // venue said and when it allows the next read.
            let retry_after = deferral.remaining(Instant::now());
            tracing::info!(
                venue = ?deferral.venue,
                market = ?deferral.market_type,
                expires_at_epoch_ms = deferral.expires_at_epoch_ms,
                venue_evidence = deferral.venue_evidence.as_str(),
                "the venue deferred a public historical read"
            );
            HistoricalKlineServiceError::RateLimited(retry_after)
        }
        RestAuthorityError::Admission(reason) => {
            HistoricalKlineServiceError::SchedulerAdmission(reason)
        }
        error => HistoricalKlineServiceError::RestAuthority(error),
    }
}

/// The venue's page size for one read from `cursor_ms`, and where that page
/// ends: after the venue's page cap or at `end_ms`, whichever comes first.
fn venue_page_end_ms(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    interval: HistoricalInterval,
    cursor_ms: i64,
    end_ms: i64,
    page_size: u32,
) -> Result<(u32, i64), HistoricalKlineServiceError> {
    let wire_page_size = match market_declaration(venue, market_type)?.kline_page_cap {
        Some(cap) => page_size.min(cap),
        None => page_size,
    };
    let page_end_exclusive_ms =
        interval.page_end_exclusive_ms(cursor_ms, end_ms, wire_page_size as usize)?;
    Ok((wire_page_size, page_end_exclusive_ms))
}

/// What the exchange-time read costs the venue, from its declaration.
fn exchange_time_weight(venue: v1::ExiVenue, market_type: v1::MarketType) -> u32 {
    market_declaration(venue, market_type).map_or(1, |market| market.time_weight)
}

/// The declared market, or the adapter-missing refusal for a scope no
/// declaration serves.
fn market_declaration(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
) -> Result<&'static MarketDeclaration, HistoricalKlineServiceError> {
    find_declaration(venue)
        .and_then(|declaration| declaration.market(market_type))
        .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)
}

fn decode_exchange_time(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    body: &[u8],
) -> Result<i64, HistoricalKlineServiceError> {
    let server_time_ms = exi_venues::venue_registry::venue(venue)
        .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?
        .decode_exchange_time(body, market_type)?;
    if server_time_ms < 0 {
        return Err(HistoricalKlineServiceError::TimestampOutOfRange);
    }
    Ok(server_time_ms)
}

/// A page for which EXI read nothing: the window holds no closed open.
fn empty_page(
    instrument: v1::InstrumentIdentity,
) -> Result<v1::HistoricalKlinePage, HistoricalKlineServiceError> {
    let page = v1::HistoricalKlinePage {
        instrument: Some(instrument),
        klines: Vec::new(),
        continuation: None,
        observed_at: None,
    };
    page.validate_contract()?;
    Ok(page)
}

fn cached_page(
    instrument: v1::InstrumentIdentity,
    page_end_exclusive_ms: i64,
    request_end_ms: i64,
    page_size: usize,
    query_fingerprint_sha256: [u8; 32],
    klines: Vec<v1::HistoricalKline>,
    observed_at: v1::Timestamp,
) -> Result<v1::HistoricalKlinePage, HistoricalKlineServiceError> {
    let continuation =
        (page_end_exclusive_ms < request_end_ms).then(|| v1::HistoricalKlineContinuation {
            next_open_time: Some(source_timestamp_ms(page_end_exclusive_ms)),
            query_fingerprint_sha256: query_fingerprint_sha256.to_vec(),
        });
    let page = v1::HistoricalKlinePage {
        instrument: Some(instrument),
        klines: klines.into_iter().take(page_size).collect(),
        continuation,
        observed_at: Some(observed_at),
    };
    page.validate_contract()?;
    Ok(page)
}

struct DecodedResponse {
    klines: Vec<v1::HistoricalKline>,
    window_truncated: bool,
}

fn decode_response(
    plan: &HistoricalRequestPlan,
    body: &[u8],
) -> Result<DecodedResponse, HistoricalKlineServiceError> {
    // A venue may publish its own truncation flag.
    // Every other response is judged by whether it reached the last open of the
    // window it was asked for, because a venue that ignores the requested end or
    // answers with a throttled partial series would otherwise end the query
    // before the opens it did not return.
    let end_inclusive_ms = plan
        .page_end_exclusive_ms
        .checked_sub(1)
        .ok_or(HistoricalKlineServiceError::TimestampOutOfRange)?;
    let page_size = u32::try_from(plan.page_size).unwrap_or(u32::MAX);
    let request = KlinePageRequest {
        instrument: &plan.instrument,
        market: plan.market_type,
        interval: plan.interval,
        cursor_ms: plan.cursor_ms,
        end_inclusive_ms,
        page_end_exclusive_ms: plan.page_end_exclusive_ms,
        page_size,
        wire_page_size: page_size,
    };
    let (klines, venue_reports_more) = exi_venues::venue_registry::venue(plan.venue)
        .ok_or(HistoricalKlineServiceError::VenueAdapterMissing)?
        .decode_klines(body, &request)?;
    let window_truncated = venue_reports_more || response_falls_short(plan, &klines)?;
    Ok(DecodedResponse {
        klines,
        window_truncated,
    })
}

/// Whether a non-empty response stopped before the last open its window covers.
///
/// An empty response is left alone: a window a venue genuinely holds no candles
/// for is a legitimate empty page, and treating it as truncated would refuse it.
fn response_falls_short(
    plan: &HistoricalRequestPlan,
    klines: &[v1::HistoricalKline],
) -> Result<bool, HistoricalKlineServiceError> {
    let mut last_returned_open_ms = None;
    for kline in klines {
        let Some(open_time) = kline.open_time.as_ref() else {
            continue;
        };
        let open_ms = contract_timestamp_ceil_ms(open_time)?;
        last_returned_open_ms =
            Some(last_returned_open_ms.map_or(open_ms, |held: i64| held.max(open_ms)));
    }
    let Some(last_returned_open_ms) = last_returned_open_ms else {
        return Ok(false);
    };
    let last_expected_open_ms = plan
        .interval
        .floor_open_ms(plan.page_end_exclusive_ms.saturating_sub(1))?;
    Ok(last_returned_open_ms < last_expected_open_ms)
}

fn build_page(
    plan: HistoricalRequestPlan,
    decoded: DecodedResponse,
    observed_at: v1::Timestamp,
) -> Result<v1::HistoricalKlinePage, HistoricalKlineServiceError> {
    let mut ordered = BTreeMap::new();
    for kline in decoded.klines {
        kline.validate_contract()?;
        let open_ms = contract_timestamp_ceil_ms(
            kline
                .open_time
                .as_ref()
                .expect("validated historical kline has an open time"),
        )?;
        let next_open_ms = plan.interval.advance_open_ms(open_ms, 1)?;
        if plan.interval.floor_open_ms(open_ms)? != open_ms {
            return Err(HistoricalKlineServiceError::MalformedResponse(
                "historical kline open time is not interval-aligned",
            ));
        }
        if open_ms < plan.cursor_ms
            || open_ms >= plan.page_end_exclusive_ms
            || next_open_ms > plan.page_end_exclusive_ms
        {
            continue;
        }
        ordered.entry(open_ms).or_insert(kline);
    }
    let page_klines = ordered
        .into_values()
        .take(plan.page_size)
        .collect::<Vec<_>>();
    let next_open_ms = if decoded.window_truncated {
        let last_open_ms = page_klines
            .last()
            .and_then(|kline| kline.open_time.as_ref())
            .map(contract_timestamp_ceil_ms)
            .transpose()?
            .ok_or(HistoricalKlineServiceError::MalformedResponse(
                "venue withheld every kline it reports remain inside the requested window",
            ))?;
        plan.interval.advance_open_ms(last_open_ms, 1)?
    } else {
        plan.page_end_exclusive_ms
    };
    let continuation =
        (next_open_ms < plan.effective_end_ms).then(|| v1::HistoricalKlineContinuation {
            next_open_time: Some(source_timestamp_ms(next_open_ms)),
            query_fingerprint_sha256: plan.query_fingerprint_sha256.to_vec(),
        });
    let page = v1::HistoricalKlinePage {
        instrument: Some(plan.instrument),
        klines: page_klines,
        continuation,
        observed_at: Some(observed_at),
    };
    page.validate_contract()?;
    Ok(page)
}

pub(crate) fn problem(error: &HistoricalKlineServiceError) -> v1::Problem {
    if let HistoricalKlineServiceError::Postponed(retry_after) = error {
        return exi_venues::venue::language::exi_postponed_problem(*retry_after);
    }
    if matches!(error, HistoricalKlineServiceError::CatalogNotRead) {
        return catalog_not_discovered_problem();
    }
    let (error_id, category, retry_disposition, title, retry_after, field_violations) = match error
    {
        HistoricalKlineServiceError::Contract(_)
        | HistoricalKlineServiceError::TimestampOutOfRange => (
            HISTORICAL_INVALID_REQUEST_ERROR_ID,
            v1::ProblemCategory::InvalidArgument,
            v1::RetryDisposition::Terminal,
            "Historical-kline request is invalid",
            None,
            vec![field_violation(
                "historical_kline_request.time_range",
                v1::FieldViolationCode::OutOfRange,
            )],
        ),
        HistoricalKlineServiceError::ContinuationMismatch => (
            HISTORICAL_INVALID_REQUEST_ERROR_ID,
            v1::ProblemCategory::InvalidArgument,
            v1::RetryDisposition::Terminal,
            "Historical-kline continuation is invalid",
            None,
            vec![field_violation(
                "historical_kline_request.continuation",
                v1::FieldViolationCode::NonCanonical,
            )],
        ),
        HistoricalKlineServiceError::UnsupportedInterval
        | HistoricalKlineServiceError::VenueAdapterMissing
        | HistoricalKlineServiceError::HistoryUnavailable(_)
        | HistoricalKlineServiceError::NativeInstrument(_) => (
            HISTORICAL_UNSUPPORTED_ERROR_ID,
            v1::ProblemCategory::Capability,
            v1::RetryDisposition::Terminal,
            "Historical-kline scope is unsupported",
            None,
            vec![field_violation(
                "historical_kline_request.interval",
                v1::FieldViolationCode::OutOfRange,
            )],
        ),
        HistoricalKlineServiceError::RateLimited(retry_after) => (
            HISTORICAL_RATE_LIMIT_ERROR_ID,
            v1::ProblemCategory::RateLimit,
            v1::RetryDisposition::Retryable,
            "Historical-kline capacity is exhausted",
            Some(duration_contract(*retry_after)),
            vec![field_violation(
                "historical_kline_request",
                v1::FieldViolationCode::ResourceLimit,
            )],
        ),
        HistoricalKlineServiceError::SchedulerAdmission(_) => (
            HISTORICAL_RATE_LIMIT_ERROR_ID,
            v1::ProblemCategory::RateLimit,
            v1::RetryDisposition::Retryable,
            "Historical-kline queue is full",
            Some(duration_contract(Duration::from_secs(1))),
            vec![field_violation(
                "historical_kline_request",
                v1::FieldViolationCode::ResourceLimit,
            )],
        ),
        HistoricalKlineServiceError::Request(_)
        | HistoricalKlineServiceError::CatalogUnavailable(_) => (
            HISTORICAL_REQUEST_ERROR_ID,
            v1::ProblemCategory::Dependency,
            v1::RetryDisposition::Retryable,
            "Historical-kline request failed",
            None,
            Vec::new(),
        ),
        HistoricalKlineServiceError::HttpStatus(_) => (
            HISTORICAL_HTTP_ERROR_ID,
            v1::ProblemCategory::Upstream,
            v1::RetryDisposition::Retryable,
            "Historical-kline upstream returned an error",
            None,
            Vec::new(),
        ),
        HistoricalKlineServiceError::MalformedResponse(_)
        | HistoricalKlineServiceError::UpstreamFailure { .. }
        | HistoricalKlineServiceError::Decimal(_) => (
            HISTORICAL_DECODE_ERROR_ID,
            v1::ProblemCategory::Upstream,
            v1::RetryDisposition::Retryable,
            "Historical-kline response was rejected",
            None,
            Vec::new(),
        ),
        HistoricalKlineServiceError::OutsideVenueRetention { .. } => (
            HISTORICAL_KLINE_OUTSIDE_VENUE_RETENTION_ERROR_ID,
            v1::ProblemCategory::Capability,
            v1::RetryDisposition::Terminal,
            "Historical-kline window is older than the venue serves",
            None,
            vec![field_violation(
                "historical_kline_request.start_time",
                v1::FieldViolationCode::OutOfRange,
            )],
        ),
        _ => (
            HISTORICAL_INTERNAL_ERROR_ID,
            v1::ProblemCategory::Internal,
            v1::RetryDisposition::Retryable,
            "Historical-kline pipeline failed",
            None,
            Vec::new(),
        ),
    };
    v1::Problem {
        error_id,
        category: category as i32,
        title: title.to_owned(),
        detail: error.to_string(),
        retry_disposition: retry_disposition as i32,
        retry_after: retry_after.map(Box::new),
        field_violations,
        authenticated_transport_incident: None,
        historical_refusal: match error {
            HistoricalKlineServiceError::OutsideVenueRetention {
                oldest_retained_time,
                ..
            } => Some(Box::new(outside_venue_retention_refusal(
                oldest_retained_time,
            ))),
            _ => None,
        },
        instrument: None,
        fills_history_refusal: None,
    }
}

fn risk_tier_problem(error: &RiskTierServiceError) -> v1::Problem {
    if let RiskTierServiceError::Transport(error) = error {
        // The shared transport's own category and venue wait.
        let mut result = problem(error);
        result.title = "Risk-tier read failed".to_owned();
        for violation in &mut result.field_violations {
            violation.field_path = "get_risk_tiers_request".to_owned();
        }
        return result;
    }
    if matches!(
        error,
        RiskTierServiceError::Venue(RiskTierVenueError::CatalogNotRead)
    ) {
        return catalog_not_discovered_problem();
    }
    let (error_id, category, retry_disposition, title) = match error {
        RiskTierServiceError::Contract(_) => (
            HISTORICAL_INVALID_REQUEST_ERROR_ID,
            v1::ProblemCategory::InvalidArgument,
            v1::RetryDisposition::Terminal,
            "Risk-tier request is invalid",
        ),
        RiskTierServiceError::Unsupported => (
            HISTORICAL_UNSUPPORTED_ERROR_ID,
            v1::ProblemCategory::Capability,
            v1::RetryDisposition::Terminal,
            "Risk-tier scope is not declared",
        ),
        RiskTierServiceError::Venue(_) => (
            HISTORICAL_DECODE_ERROR_ID,
            v1::ProblemCategory::Upstream,
            v1::RetryDisposition::Retryable,
            "Risk-tier response was rejected",
        ),
        RiskTierServiceError::Transport(_) | RiskTierServiceError::Clock(_) => (
            HISTORICAL_INTERNAL_ERROR_ID,
            v1::ProblemCategory::Internal,
            v1::RetryDisposition::Retryable,
            "Risk-tier read failed",
        ),
    };
    v1::Problem {
        error_id,
        category: category as i32,
        title: title.to_owned(),
        detail: error.to_string(),
        retry_disposition: retry_disposition as i32,
        retry_after: None,
        field_violations: Vec::new(),
        authenticated_transport_incident: None,
        historical_refusal: None,
        instrument: None,
        fills_history_refusal: None,
    }
}

fn funding_problem(error: &FundingHistoryServiceError) -> v1::Problem {
    if let FundingHistoryServiceError::Transport(error) = error {
        if matches!(error, HistoricalKlineServiceError::Postponed(_)) {
            return problem(error);
        }
        // The shared transport's own category and venue wait.
        let mut result = problem(error);
        result.title = "Funding-history read failed".to_owned();
        for violation in &mut result.field_violations {
            violation.field_path = "historical_funding_rate_request".to_owned();
        }
        return result;
    }
    if matches!(
        error,
        FundingHistoryServiceError::Venue(FundingHistoryVenueError::CatalogNotRead)
    ) {
        return catalog_not_discovered_problem();
    }
    let (error_id, category, retry_disposition, title) = match error {
        FundingHistoryServiceError::Contract(_)
        | FundingHistoryServiceError::ContinuationMismatch => (
            HISTORICAL_INVALID_REQUEST_ERROR_ID,
            v1::ProblemCategory::InvalidArgument,
            v1::RetryDisposition::Terminal,
            "Funding-history request is invalid",
        ),
        FundingHistoryServiceError::Unsupported
        | FundingHistoryServiceError::Venue(FundingHistoryVenueError::NativeInstrument(_)) => (
            HISTORICAL_UNSUPPORTED_ERROR_ID,
            v1::ProblemCategory::Capability,
            v1::RetryDisposition::Terminal,
            "Funding-history scope is not declared",
        ),
        FundingHistoryServiceError::Venue(FundingHistoryVenueError::OutsideVenueRetention {
            ..
        }) => (
            HISTORICAL_UNSUPPORTED_ERROR_ID,
            v1::ProblemCategory::Capability,
            v1::RetryDisposition::Terminal,
            "Funding-history window is outside venue retention",
        ),
        FundingHistoryServiceError::Venue(_) => (
            HISTORICAL_DECODE_ERROR_ID,
            v1::ProblemCategory::Upstream,
            v1::RetryDisposition::Retryable,
            "Funding-history response was rejected",
        ),
        FundingHistoryServiceError::Transport(_) | FundingHistoryServiceError::Clock(_) => (
            HISTORICAL_INTERNAL_ERROR_ID,
            v1::ProblemCategory::Internal,
            v1::RetryDisposition::Retryable,
            "Funding-history read failed",
        ),
    };
    v1::Problem {
        error_id,
        category: category as i32,
        title: title.to_owned(),
        detail: error.to_string(),
        retry_disposition: retry_disposition as i32,
        retry_after: None,
        field_violations: Vec::new(),
        authenticated_transport_incident: None,
        historical_refusal: match error {
            FundingHistoryServiceError::Venue(
                FundingHistoryVenueError::OutsideVenueRetention {
                    oldest_retained_time,
                    ..
                },
            ) => Some(Box::new(outside_venue_retention_refusal(
                oldest_retained_time,
            ))),
            _ => None,
        },
        instrument: None,
        fills_history_refusal: None,
    }
}

fn outside_venue_retention_refusal(
    oldest_retained_time: &Option<v1::Timestamp>,
) -> v1::HistoricalRefusal {
    v1::HistoricalRefusal {
        reason: v1::HistoricalRefusalReason::OutsideVenueRetention as i32,
        oldest_retained_time: *oldest_retained_time,
    }
}

fn duration_contract(duration: Duration) -> v1::Duration {
    let milliseconds = duration.as_millis().max(1).min(u128::from(u64::MAX)) as u64;
    v1::Duration {
        duration_value: milliseconds,
        unit: v1::TimeUnit::Milliseconds as i32,
    }
}

fn field_violation(field_path: &str, code: v1::FieldViolationCode) -> v1::FieldViolation {
    v1::FieldViolation {
        field_path: field_path.to_owned(),
        code: code as i32,
    }
}
