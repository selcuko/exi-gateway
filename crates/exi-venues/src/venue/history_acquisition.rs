//! Shared acquisition for the additive public history operations.
use super::language::{dependency_problem, exi_postponed_problem, problem, CallScope};
use crate::{RestAuthority, RestAuthorityError};
use exi_contract::{v1, ContractValidationError, ValidateContract};
use std::time::Duration;
use tokio::time::Instant;

/// One upstream request's bound when the caller set no deadline, so one
/// request may not hang forever; a caller deadline shortens it to its
/// remainder.
pub const HISTORY_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Rate-limit `Problem.error_id` for historical reads.
pub const HISTORICAL_RATE_LIMIT_ERROR_ID: u32 = 7_643;

#[derive(Debug, Clone)]
pub enum PublicHistoryCall {
    GetHistoricalTrades(v1::HistoricalTradeRequest),
    GetHistoricalBbo(v1::HistoricalBboRequest),
    GetHistoricalMarkPrices(v1::HistoricalMarkPriceRequest),
    GetHistoricalIndexPrices(v1::HistoricalIndexPriceRequest),
    GetHistoricalIndexPriceKlines(v1::HistoricalIndexPriceKlineRequest),
    GetHistoricalOpenInterest(v1::HistoricalOpenInterestRequest),
    GetHistoricalLongShortRatios(v1::HistoricalLongShortRatioRequest),
    GetHistoricalTopTraderRatios(v1::HistoricalTopTraderRatioRequest),
    GetHistoricalTakerVolumes(v1::HistoricalTakerVolumeRequest),
    GetHistoricalLiquidations(v1::HistoricalLiquidationRequest),
    GetHistoricalContinuousKlines(v1::HistoricalContinuousKlineRequest),
    GetHistoricalRateKlines(v1::HistoricalRateKlineRequest),
    GetRecentDepthCommits(v1::RecentDepthCommitRequest),
    GetRecentIndexPrices(v1::RecentIndexPriceRequest),
}

#[derive(Debug, Clone)]
pub enum PublicHistoryReply {
    GetHistoricalTrades(v1::HistoricalTradeResult),
    GetHistoricalBbo(v1::HistoricalBboResult),
    GetHistoricalMarkPrices(v1::HistoricalMarkPriceResult),
    GetHistoricalIndexPrices(v1::HistoricalIndexPriceResult),
    GetHistoricalIndexPriceKlines(v1::HistoricalIndexPriceKlineResult),
    GetHistoricalOpenInterest(v1::HistoricalOpenInterestResult),
    GetHistoricalLongShortRatios(v1::HistoricalLongShortRatioResult),
    GetHistoricalTopTraderRatios(v1::HistoricalTopTraderRatioResult),
    GetHistoricalTakerVolumes(v1::HistoricalTakerVolumeResult),
    GetHistoricalLiquidations(v1::HistoricalLiquidationResult),
    GetHistoricalContinuousKlines(v1::HistoricalContinuousKlineResult),
    GetHistoricalRateKlines(v1::HistoricalRateKlineResult),
    GetRecentDepthCommits(v1::RecentDepthCommitResult),
    GetRecentIndexPrices(v1::RecentIndexPriceResult),
}
impl PublicHistoryReply {
    pub fn refused(&self) -> bool {
        match self {
            Self::GetHistoricalTrades(r) => matches!(
                &r.outcome,
                Some(v1::historical_trade_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalBbo(r) => matches!(
                &r.outcome,
                Some(v1::historical_bbo_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalMarkPrices(r) => matches!(
                &r.outcome,
                Some(v1::historical_mark_price_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalIndexPrices(r) => matches!(
                &r.outcome,
                Some(v1::historical_index_price_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalIndexPriceKlines(r) => matches!(
                &r.outcome,
                Some(v1::historical_index_price_kline_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalOpenInterest(r) => matches!(
                &r.outcome,
                Some(v1::historical_open_interest_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalLongShortRatios(r) => matches!(
                &r.outcome,
                Some(v1::historical_long_short_ratio_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalTopTraderRatios(r) => matches!(
                &r.outcome,
                Some(v1::historical_top_trader_ratio_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalTakerVolumes(r) => matches!(
                &r.outcome,
                Some(v1::historical_taker_volume_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalLiquidations(r) => matches!(
                &r.outcome,
                Some(v1::historical_liquidation_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalContinuousKlines(r) => matches!(
                &r.outcome,
                Some(v1::historical_continuous_kline_result::Outcome::Problem(_))
            ),
            Self::GetHistoricalRateKlines(r) => matches!(
                &r.outcome,
                Some(v1::historical_rate_kline_result::Outcome::Problem(_))
            ),
            Self::GetRecentDepthCommits(r) => matches!(
                &r.outcome,
                Some(v1::recent_depth_commit_result::Outcome::Problem(_))
            ),
            Self::GetRecentIndexPrices(r) => matches!(
                &r.outcome,
                Some(v1::recent_index_price_result::Outcome::Problem(_))
            ),
        }
    }
}

impl PublicHistoryCall {
    pub fn input_item(&self) -> &'static str {
        match self {
            Self::GetHistoricalTrades(..) => "get_historical_trades",
            Self::GetHistoricalBbo(..) => "get_historical_bbo",
            Self::GetHistoricalMarkPrices(..) => "get_historical_mark_prices",
            Self::GetHistoricalIndexPrices(..) => "get_historical_index_prices",
            Self::GetHistoricalIndexPriceKlines(..) => "get_historical_index_price_klines",
            Self::GetHistoricalOpenInterest(..) => "get_historical_open_interest",
            Self::GetHistoricalLongShortRatios(..) => "get_historical_long_short_ratios",
            Self::GetHistoricalTopTraderRatios(..) => "get_historical_top_trader_ratios",
            Self::GetHistoricalTakerVolumes(..) => "get_historical_taker_volumes",
            Self::GetHistoricalLiquidations(..) => "get_historical_liquidations",
            Self::GetHistoricalContinuousKlines(..) => "get_historical_continuous_klines",
            Self::GetHistoricalRateKlines(..) => "get_historical_rate_klines",
            Self::GetRecentDepthCommits(..) => "get_recent_depth_commits",
            Self::GetRecentIndexPrices(..) => "get_recent_index_prices",
        }
    }

    pub fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self {
            Self::GetHistoricalTrades(r) => r.validate_contract(),
            Self::GetHistoricalBbo(r) => r.validate_contract(),
            Self::GetHistoricalMarkPrices(r) => r.validate_contract(),
            Self::GetHistoricalIndexPrices(r) => r.validate_contract(),
            Self::GetHistoricalIndexPriceKlines(r) => r.validate_contract(),
            Self::GetHistoricalOpenInterest(r) => r.validate_contract(),
            Self::GetHistoricalLongShortRatios(r) => r.validate_contract(),
            Self::GetHistoricalTopTraderRatios(r) => r.validate_contract(),
            Self::GetHistoricalTakerVolumes(r) => r.validate_contract(),
            Self::GetHistoricalLiquidations(r) => r.validate_contract(),
            Self::GetHistoricalContinuousKlines(r) => r.validate_contract(),
            Self::GetHistoricalRateKlines(r) => r.validate_contract(),
            Self::GetRecentDepthCommits(r) => r.validate_contract(),
            Self::GetRecentIndexPrices(r) => r.validate_contract(),
        }
    }
    pub fn venue_market(&self) -> Result<(v1::ExiVenue, v1::MarketType), ContractValidationError> {
        let (venue, market) = match self {
            Self::GetHistoricalTrades(r) => r.venue_market()?,
            Self::GetHistoricalBbo(r) => r.venue_market()?,
            Self::GetHistoricalMarkPrices(r) => r.venue_market()?,
            Self::GetHistoricalIndexPrices(r) => r.venue_market()?,
            Self::GetHistoricalIndexPriceKlines(r) => r.venue_market()?,
            Self::GetHistoricalOpenInterest(r) => r.venue_market()?,
            Self::GetHistoricalLongShortRatios(r) => r.venue_market()?,
            Self::GetHistoricalTopTraderRatios(r) => r.venue_market()?,
            Self::GetHistoricalTakerVolumes(r) => r.venue_market()?,
            Self::GetHistoricalLiquidations(r) => r.venue_market()?,
            Self::GetHistoricalContinuousKlines(r) => r.venue_market()?,
            Self::GetHistoricalRateKlines(r) => r.venue_market()?,
            Self::GetRecentDepthCommits(r) => {
                let s = r
                    .instrument
                    .as_ref()
                    .ok_or(ContractValidationError::MissingField {
                        field: "history.scope",
                    })?;
                s.validate_contract()?;
                (s.venue, s.market_type)
            }
            Self::GetRecentIndexPrices(r) => {
                let s = r
                    .index
                    .as_ref()
                    .ok_or(ContractValidationError::MissingField {
                        field: "history.scope",
                    })?;
                s.validate_contract()?;
                (s.venue, s.market_type)
            }
        };
        Ok((
            exi_contract::validate_venue(venue)?,
            exi_contract::validate_market_type(market)?,
        ))
    }
    pub fn credential_account(&self) -> Option<&v1::AccountIdentity> {
        match self {
            Self::GetHistoricalTrades(r) => r.credential_account.as_ref(),
            Self::GetHistoricalBbo(r) => r.credential_account.as_ref(),
            Self::GetHistoricalMarkPrices(r) => r.credential_account.as_ref(),
            Self::GetHistoricalIndexPrices(r) => r.credential_account.as_ref(),
            Self::GetHistoricalIndexPriceKlines(r) => r.credential_account.as_ref(),
            Self::GetHistoricalOpenInterest(r) => r.credential_account.as_ref(),
            Self::GetHistoricalLongShortRatios(r) => r.credential_account.as_ref(),
            Self::GetHistoricalTopTraderRatios(r) => r.credential_account.as_ref(),
            Self::GetHistoricalTakerVolumes(r) => r.credential_account.as_ref(),
            Self::GetHistoricalLiquidations(r) => r.credential_account.as_ref(),
            Self::GetHistoricalContinuousKlines(r) => r.credential_account.as_ref(),
            Self::GetHistoricalRateKlines(r) => r.credential_account.as_ref(),
            _ => None,
        }
    }
    pub fn demand_class(&self) -> i32 {
        match self {
            Self::GetHistoricalTrades(r) => r.demand_class,
            Self::GetHistoricalBbo(r) => r.demand_class,
            Self::GetHistoricalMarkPrices(r) => r.demand_class,
            Self::GetHistoricalIndexPrices(r) => r.demand_class,
            Self::GetHistoricalIndexPriceKlines(r) => r.demand_class,
            Self::GetHistoricalOpenInterest(r) => r.demand_class,
            Self::GetHistoricalLongShortRatios(r) => r.demand_class,
            Self::GetHistoricalTopTraderRatios(r) => r.demand_class,
            Self::GetHistoricalTakerVolumes(r) => r.demand_class,
            Self::GetHistoricalLiquidations(r) => r.demand_class,
            Self::GetHistoricalContinuousKlines(r) => r.demand_class,
            Self::GetHistoricalRateKlines(r) => r.demand_class,
            Self::GetRecentDepthCommits(r) => r.demand_class,
            Self::GetRecentIndexPrices(r) => r.demand_class,
        }
    }
    pub fn refusal(&self, problem: v1::Problem) -> PublicHistoryReply {
        match self {
            Self::GetHistoricalTrades(_) => {
                PublicHistoryReply::GetHistoricalTrades(v1::HistoricalTradeResult {
                    outcome: Some(v1::historical_trade_result::Outcome::Problem(problem)),
                })
            }
            Self::GetHistoricalBbo(_) => {
                PublicHistoryReply::GetHistoricalBbo(v1::HistoricalBboResult {
                    outcome: Some(v1::historical_bbo_result::Outcome::Problem(problem)),
                })
            }
            Self::GetHistoricalMarkPrices(_) => {
                PublicHistoryReply::GetHistoricalMarkPrices(v1::HistoricalMarkPriceResult {
                    outcome: Some(v1::historical_mark_price_result::Outcome::Problem(problem)),
                })
            }
            Self::GetHistoricalIndexPrices(_) => {
                PublicHistoryReply::GetHistoricalIndexPrices(v1::HistoricalIndexPriceResult {
                    outcome: Some(v1::historical_index_price_result::Outcome::Problem(problem)),
                })
            }
            Self::GetHistoricalIndexPriceKlines(_) => {
                PublicHistoryReply::GetHistoricalIndexPriceKlines(
                    v1::HistoricalIndexPriceKlineResult {
                        outcome: Some(v1::historical_index_price_kline_result::Outcome::Problem(
                            problem,
                        )),
                    },
                )
            }
            Self::GetHistoricalOpenInterest(_) => {
                PublicHistoryReply::GetHistoricalOpenInterest(v1::HistoricalOpenInterestResult {
                    outcome: Some(v1::historical_open_interest_result::Outcome::Problem(
                        problem,
                    )),
                })
            }
            Self::GetHistoricalLongShortRatios(_) => {
                PublicHistoryReply::GetHistoricalLongShortRatios(
                    v1::HistoricalLongShortRatioResult {
                        outcome: Some(v1::historical_long_short_ratio_result::Outcome::Problem(
                            problem,
                        )),
                    },
                )
            }
            Self::GetHistoricalTopTraderRatios(_) => {
                PublicHistoryReply::GetHistoricalTopTraderRatios(
                    v1::HistoricalTopTraderRatioResult {
                        outcome: Some(v1::historical_top_trader_ratio_result::Outcome::Problem(
                            problem,
                        )),
                    },
                )
            }
            Self::GetHistoricalTakerVolumes(_) => {
                PublicHistoryReply::GetHistoricalTakerVolumes(v1::HistoricalTakerVolumeResult {
                    outcome: Some(v1::historical_taker_volume_result::Outcome::Problem(
                        problem,
                    )),
                })
            }
            Self::GetHistoricalLiquidations(_) => {
                PublicHistoryReply::GetHistoricalLiquidations(v1::HistoricalLiquidationResult {
                    outcome: Some(v1::historical_liquidation_result::Outcome::Problem(problem)),
                })
            }
            Self::GetHistoricalContinuousKlines(_) => {
                PublicHistoryReply::GetHistoricalContinuousKlines(
                    v1::HistoricalContinuousKlineResult {
                        outcome: Some(v1::historical_continuous_kline_result::Outcome::Problem(
                            problem,
                        )),
                    },
                )
            }
            Self::GetHistoricalRateKlines(_) => {
                PublicHistoryReply::GetHistoricalRateKlines(v1::HistoricalRateKlineResult {
                    outcome: Some(v1::historical_rate_kline_result::Outcome::Problem(problem)),
                })
            }
            Self::GetRecentDepthCommits(_) => {
                PublicHistoryReply::GetRecentDepthCommits(v1::RecentDepthCommitResult {
                    outcome: Some(v1::recent_depth_commit_result::Outcome::Problem(problem)),
                })
            }
            Self::GetRecentIndexPrices(_) => {
                PublicHistoryReply::GetRecentIndexPrices(v1::RecentIndexPriceResult {
                    outcome: Some(v1::recent_index_price_result::Outcome::Problem(problem)),
                })
            }
        }
    }
}
impl PublicHistoryReply {
    pub fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self {
            Self::GetHistoricalTrades(r) => r.validate_contract(),
            Self::GetHistoricalBbo(r) => r.validate_contract(),
            Self::GetHistoricalMarkPrices(r) => r.validate_contract(),
            Self::GetHistoricalIndexPrices(r) => r.validate_contract(),
            Self::GetHistoricalIndexPriceKlines(r) => r.validate_contract(),
            Self::GetHistoricalOpenInterest(r) => r.validate_contract(),
            Self::GetHistoricalLongShortRatios(r) => r.validate_contract(),
            Self::GetHistoricalTopTraderRatios(r) => r.validate_contract(),
            Self::GetHistoricalTakerVolumes(r) => r.validate_contract(),
            Self::GetHistoricalLiquidations(r) => r.validate_contract(),
            Self::GetHistoricalContinuousKlines(r) => r.validate_contract(),
            Self::GetHistoricalRateKlines(r) => r.validate_contract(),
            Self::GetRecentDepthCommits(r) => r.validate_contract(),
            Self::GetRecentIndexPrices(r) => r.validate_contract(),
        }
    }
}

pub fn history_problem(id: v1::HistoricalPageProblemId, detail: &str) -> v1::Problem {
    let mut result = problem(
        id as u32,
        v1::ProblemCategory::Capability,
        "historical query unavailable",
        detail,
        v1::RetryDisposition::Terminal,
    );
    if id == v1::HistoricalPageProblemId::OutsideVenueRetention {
        result.historical_refusal = Some(Box::new(v1::HistoricalRefusal {
            reason: v1::HistoricalRefusalReason::OutsideVenueRetention as i32,
            oldest_retained_time: None,
        }));
    }
    result
}

/// One RPC's venue sources. Native request shapes, pagination and header
/// interpretation remain in the owning venue.
pub struct HistorySources<'a> {
    pub endpoints: &'a crate::VenueEndpoints,
    pub credential: Option<(v1::AccountIdentity, crate::SecretValue)>,
    pub catalog: Option<v1::CatalogSnapshot>,
}

pub struct HistoryAcquisition<'a> {
    received_at: Option<v1::Timestamp>,
    client: &'a reqwest::Client,
    authority: &'a RestAuthority,
    caller: CallScope<'a>,
    venue: v1::ExiVenue,
    market: v1::MarketType,
    endpoints: &'a crate::VenueEndpoints,
    pub credential: Option<(v1::AccountIdentity, crate::SecretValue)>,
    pub catalog: Option<v1::CatalogSnapshot>,
}
impl<'a> HistoryAcquisition<'a> {
    pub fn new(
        client: &'a reqwest::Client,
        authority: &'a RestAuthority,
        caller: CallScope<'a>,
        venue: v1::ExiVenue,
        market: v1::MarketType,
        sources: HistorySources<'a>,
    ) -> Self {
        Self {
            received_at: None,
            client,
            authority,
            caller,
            venue,
            market,
            endpoints: sources.endpoints,
            credential: sources.credential,
            catalog: sources.catalog,
        }
    }
    /// The answer to a catalog miss on this call's market: retryable while the
    /// registry has published no snapshot for it, else `absent`. The snapshot
    /// was taken before the venue code ran, and the registry publishes a
    /// market only after the venue adapter installed its catalog, so with a
    /// snapshot the miss is real.
    #[must_use]
    pub fn catalog_miss(&self, absent: v1::Problem) -> v1::Problem {
        if self.catalog.is_none() {
            super::catalog_not_discovered_problem()
        } else {
            absent
        }
    }
    pub fn base_url(&self, market: v1::MarketType) -> &url::Url {
        if market == v1::MarketType::Spot {
            &self.endpoints.spot_rest
        } else {
            &self.endpoints.futures_rest
        }
    }
    pub fn get(&self, url: url::Url) -> reqwest::RequestBuilder {
        self.client.get(url)
    }
    pub fn received_at(&self) -> Result<&v1::Timestamp, v1::Problem> {
        self.received_at
            .as_ref()
            .ok_or_else(|| dependency_problem("historical body has no receive observation"))
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.caller.deadline()
    }
    /// Milliseconds since the Unix epoch on the authority's wall clock. A
    /// reader compares a requested window and its rows with this time.
    pub fn now_ms(&self) -> Result<i64, crate::clock::ExiClockError> {
        self.authority.wall_clock().epoch_ms()
    }
    pub fn record_venue_deferral(
        &self,
        market: v1::MarketType,
        retry_after: Duration,
        evidence: &str,
    ) -> Result<(), v1::Problem> {
        self.authority
            .record_public_venue_deferral(self.venue, market, retry_after, evidence)
            .map_err(|error| dependency_problem(&error.to_string()))
    }
    pub fn build_get(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<reqwest::Request, v1::Problem> {
        let mut url = self.url(self.market, path);
        super::historical::set_query(&mut url, query);
        self.get(url)
            .build()
            .map_err(|_| dependency_problem("historical request construction failed"))
    }
    /// Native routes select a configured product origin, including public UTA
    /// routes on the spot origin. Controlled origins remain authoritative.
    pub fn url(&self, market: v1::MarketType, path: &str) -> url::Url {
        let mut url = self.base_url(market).clone();
        url.set_path(path);
        url.set_query(None);
        url
    }
    /// Charge the existing shared REST authority before every upstream GET.
    /// The venue may build a key-bearing request internally; consumers supply no key.
    pub async fn read(
        &mut self,
        request: reqwest::Request,
        weight: u32,
    ) -> Result<Vec<u8>, v1::Problem> {
        let (status, body) = self.read_response(request, weight).await?;
        if !status.is_success() {
            return Err(dependency_problem(&format!(
                "historical HTTP status {}",
                status.as_u16()
            )));
        }
        Ok(body)
    }

    /// Native error bodies belong to the venue decoder, including retention refusals.
    pub async fn read_response(
        &mut self,
        mut request: reqwest::Request,
        weight: u32,
    ) -> Result<(reqwest::StatusCode, Vec<u8>), v1::Problem> {
        if request.method() != reqwest::Method::GET {
            return Err(history_problem(
                v1::HistoricalPageProblemId::SourceMappingUnavailable,
                "history acquisition admits only GET reads",
            ));
        }
        let pool = crate::venue_registry::venue(self.venue)
            .and_then(|adapter| adapter.public_rate_pool(request.url()));
        let waiting = crate::venue_inputs::permit_span();
        let permit = self
            .authority
            .acquire_history(
                self.caller.client_id(),
                self.caller.deadline(),
                self.venue,
                self.market,
                weight,
                pool,
            )
            .await
            .map_err(history_admission_problem)?;
        drop(waiting);
        let adapter = crate::venue_registry::venue(self.venue).ok_or_else(|| {
            history_problem(
                v1::HistoricalPageProblemId::SourceMappingUnavailable,
                "venue history adapter unavailable",
            )
        })?;
        request
            .headers_mut()
            .extend(adapter.rest_headers(self.market));
        *request.timeout_mut() = Some(
            self.caller
                .deadline()
                .map_or(HISTORY_REQUEST_TIMEOUT, |deadline| {
                    deadline.saturating_duration_since(Instant::now())
                }),
        );
        let venue_request = crate::venue_inputs::RestRequest::start();
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|_| dependency_problem("historical transport failed"))?;
        venue_request.received(response.status());
        let status = response.status();
        let headers = adapter
            .rate_headers(response.headers())
            .map_err(|e| dependency_problem(&e.to_string()))?;
        self.authority
            .record_public_rate_refusal(self.venue, self.market, status, &headers, "history")
            .map_err(|e| dependency_problem(&e.to_string()))?;
        let feedback = adapter
            .rate_feedback_for_url(self.market, response.url(), &headers)
            .map_err(|e| dependency_problem(&e.to_string()))?;
        self.authority
            .observe_rate_feedback(&feedback, self.venue)
            .map_err(|e| dependency_problem(&e.to_string()))?;
        let body = response
            .bytes()
            .await
            .map_err(|_| dependency_problem("historical body transport failed"))?
            .to_vec();
        drop(permit);
        self.received_at = Some(
            crate::clock::receive_timestamp_now()
                .map_err(|e| dependency_problem(&e.to_string()))?,
        );
        Ok((status, body))
    }
    pub fn bound_problem(&self) -> v1::Problem {
        history_problem(
            v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
            "history source returned more rows than the requested page permits",
        )
    }
}

fn history_admission_problem(error: RestAuthorityError) -> v1::Problem {
    match error {
        RestAuthorityError::RateLimited { retry_after } => exi_postponed_problem(retry_after),
        RestAuthorityError::VenueDeferred { deferral } => {
            let mut result = exi_postponed_problem(deferral.remaining(Instant::now()));
            result.error_id = HISTORICAL_RATE_LIMIT_ERROR_ID;
            result.title = "Venue deferred the historical read".to_owned();
            result.detail = deferral.venue_evidence;
            result
        }
        error => dependency_problem(&error.to_string()),
    }
}

macro_rules! check_history_page {
    ($request:ident, $page:ident, $scope:ident) => {{
        if !$page.refused_rows.is_empty() {
            crate::venue_inputs::rest_refused();
        }
        if $page.$scope != $request.$scope
            || $page.records.len() + $page.refused_rows.len() > $request.page_size as usize
        {
            return Err(history_problem(
                v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
                "the history page exceeds its requested scope or row bound",
            ));
        }
        let mut next_request = $request.clone();
        next_request.continuation = $page.continuation.clone();
        next_request
            .validate_contract()
            .map_err(|e| dependency_problem(&e.to_string()))?;
        if let Some(next) = &$page.continuation {
            if !next
                .advances(
                    $request.continuation.as_ref(),
                    $request.start_time.as_ref(),
                    $request.end_time_exclusive.as_ref(),
                )
                .map_err(|e| dependency_problem(&e.to_string()))?
            {
                return Err(history_problem(
                    v1::HistoricalPageProblemId::NoCursorProgress,
                    "the native cursor and remaining window do not advance",
                ));
            }
        }
    }};
}
impl PublicHistoryCall {
    /// Judge the adapter's page against the requested identity, count and bound query.
    pub fn check_reply(&self, reply: &PublicHistoryReply) -> Result<(), v1::Problem> {
        reply
            .validate_contract()
            .map_err(|e| dependency_problem(&e.to_string()))?;
        match (self, reply) {
            (
                Self::GetHistoricalTrades(request),
                PublicHistoryReply::GetHistoricalTrades(reply),
            ) => {
                if let Some(v1::historical_trade_result::Outcome::Page(page)) = &reply.outcome {
                    check_history_page!(request, page, instrument);
                }
            }
            (Self::GetHistoricalBbo(request), PublicHistoryReply::GetHistoricalBbo(reply)) => {
                if let Some(v1::historical_bbo_result::Outcome::Page(page)) = &reply.outcome {
                    check_history_page!(request, page, instrument);
                }
            }
            (
                Self::GetHistoricalMarkPrices(request),
                PublicHistoryReply::GetHistoricalMarkPrices(reply),
            ) => {
                if let Some(v1::historical_mark_price_result::Outcome::Page(page)) = &reply.outcome
                {
                    check_history_page!(request, page, instrument);
                }
            }
            (
                Self::GetHistoricalIndexPrices(request),
                PublicHistoryReply::GetHistoricalIndexPrices(reply),
            ) => {
                if let Some(v1::historical_index_price_result::Outcome::Page(page)) = &reply.outcome
                {
                    check_history_page!(request, page, index);
                }
            }
            (
                Self::GetHistoricalIndexPriceKlines(request),
                PublicHistoryReply::GetHistoricalIndexPriceKlines(reply),
            ) => {
                if let Some(v1::historical_index_price_kline_result::Outcome::Page(page)) =
                    &reply.outcome
                {
                    check_history_page!(request, page, index);
                }
            }
            (
                Self::GetHistoricalOpenInterest(request),
                PublicHistoryReply::GetHistoricalOpenInterest(reply),
            ) => {
                if let Some(v1::historical_open_interest_result::Outcome::Page(page)) =
                    &reply.outcome
                {
                    check_history_page!(request, page, scope);
                }
            }
            (
                Self::GetHistoricalLongShortRatios(request),
                PublicHistoryReply::GetHistoricalLongShortRatios(reply),
            ) => {
                if let Some(v1::historical_long_short_ratio_result::Outcome::Page(page)) =
                    &reply.outcome
                {
                    check_history_page!(request, page, scope);
                }
            }
            (
                Self::GetHistoricalTopTraderRatios(request),
                PublicHistoryReply::GetHistoricalTopTraderRatios(reply),
            ) => {
                if let Some(v1::historical_top_trader_ratio_result::Outcome::Page(page)) =
                    &reply.outcome
                {
                    check_history_page!(request, page, scope);
                }
            }
            (
                Self::GetHistoricalTakerVolumes(request),
                PublicHistoryReply::GetHistoricalTakerVolumes(reply),
            ) => {
                if let Some(v1::historical_taker_volume_result::Outcome::Page(page)) =
                    &reply.outcome
                {
                    check_history_page!(request, page, scope);
                }
            }
            (
                Self::GetHistoricalLiquidations(request),
                PublicHistoryReply::GetHistoricalLiquidations(reply),
            ) => {
                if let Some(v1::historical_liquidation_result::Outcome::Page(page)) = &reply.outcome
                {
                    check_history_page!(request, page, instrument);
                }
            }
            (
                Self::GetHistoricalContinuousKlines(request),
                PublicHistoryReply::GetHistoricalContinuousKlines(reply),
            ) => {
                if let Some(v1::historical_continuous_kline_result::Outcome::Page(page)) =
                    &reply.outcome
                {
                    check_history_page!(request, page, contract_group);
                }
            }
            (
                Self::GetHistoricalRateKlines(request),
                PublicHistoryReply::GetHistoricalRateKlines(reply),
            ) => {
                if let Some(v1::historical_rate_kline_result::Outcome::Page(page)) = &reply.outcome
                {
                    check_history_page!(request, page, instrument);
                }
            }
            (
                Self::GetRecentDepthCommits(request),
                PublicHistoryReply::GetRecentDepthCommits(reply),
            ) => {
                if let Some(v1::recent_depth_commit_result::Outcome::Page(page)) = &reply.outcome {
                    if page.instrument != request.instrument
                        || page.commits.len() > request.count as usize
                    {
                        return Err(history_problem(
                            v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
                            "recent depth exceeds its requested scope or count",
                        ));
                    }
                }
            }
            (
                Self::GetRecentIndexPrices(request),
                PublicHistoryReply::GetRecentIndexPrices(reply),
            ) => {
                if let Some(v1::recent_index_price_result::Outcome::Page(page)) = &reply.outcome {
                    if page.index != request.index {
                        return Err(history_problem(
                            v1::HistoricalPageProblemId::SourceMappingUnavailable,
                            "recent index has the wrong scope",
                        ));
                    }
                }
            }
            _ => {
                return Err(dependency_problem(
                    "historical adapter returned the wrong operation",
                ))
            }
        }
        Ok(())
    }
}
