//! Venue-owned public topics, sessions and frame decoders.

use std::any::Any;
use std::fmt::Debug;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::Arc;

use exi_contract::{v1, PublicFeedAdmission};
use futures_util::stream::{self, BoxStream};
use thiserror::Error;
use tokio::sync::mpsc;

use super::declaration::{PublicSessionLimit, VenueDeclaration};
use super::historical::{CalendarWeekAnchor, HistoricalVenueError, KlinePageRequest};
use super::public_session::PublicSessionEvent;
use super::VenueFrameDecoder;
use crate::rest_authority::RateFeedback;
use crate::{RestAuthority, VenueConfig};

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct PublicWsRoute {
    pub venue: v1::ExiVenue,
    pub market: v1::MarketType,
    pub label: &'static str,
}

impl Debug for PublicWsRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.label)
    }
}

impl PublicWsRoute {
    #[must_use]
    pub const fn venue(self) -> v1::ExiVenue {
        self.venue
    }

    #[must_use]
    pub const fn market_type(self) -> v1::MarketType {
        self.market
    }
}

trait TopicValue: Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn same(&self, other: &dyn TopicValue) -> bool;
    fn hash_value(&self, state: &mut dyn Hasher);
}

impl<T: Debug + Eq + Hash + Send + Sync + 'static> TopicValue for T {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn same(&self, other: &dyn TopicValue) -> bool {
        other.as_any().downcast_ref::<T>() == Some(self)
    }

    fn hash_value(&self, mut state: &mut dyn Hasher) {
        self.hash(&mut state);
    }
}

/// Holds the venue's own topic type, retaining its equality and hashing rules.
#[derive(Debug, Clone)]
pub struct PhysicalTopic {
    route: PublicWsRoute,
    subscription_id: String,
    value: Arc<dyn TopicValue>,
}

impl PhysicalTopic {
    pub fn new<T: Debug + Eq + Hash + Send + Sync + 'static>(
        route: PublicWsRoute,
        subscription_id: String,
        value: T,
    ) -> Self {
        Self {
            route,
            subscription_id,
            value: Arc::new(value),
        }
    }

    #[must_use]
    pub const fn route(&self) -> PublicWsRoute {
        self.route
    }

    #[must_use]
    pub fn subscription_id(&self) -> String {
        self.subscription_id.clone()
    }

    pub fn native<T: 'static>(&self) -> Result<&T, PublicSessionError> {
        self.value
            .as_any()
            .downcast_ref::<T>()
            .ok_or(PublicSessionError::WrongTopic)
    }
}

impl PartialEq for PhysicalTopic {
    fn eq(&self, other: &Self) -> bool {
        self.route == other.route && self.value.same(other.value.as_ref())
    }
}

impl Eq for PhysicalTopic {}

impl Hash for PhysicalTopic {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.route.hash(state);
        self.value.hash_value(state);
    }
}

impl PublicSessionLimit {
    #[must_use]
    pub fn admits(self, topics: &[PhysicalTopic], next: &PhysicalTopic) -> bool {
        match self {
            Self::Topics(limit) => topics.len() < limit,
            Self::ArgumentChars(limit) => {
                topics
                    .iter()
                    .fold(2usize, |total, topic| {
                        total
                            .saturating_add(topic.subscription_id.len())
                            .saturating_add(3)
                    })
                    .saturating_add(next.subscription_id.len())
                    .saturating_add(3)
                    <= limit
            }
        }
    }
}

pub const PUBLIC_RECONNECT_FLOOR_MS: u64 = 250;

#[derive(Debug, Error)]
pub enum PublicSessionError {
    #[error("public topic has the wrong venue-native type")]
    WrongTopic,
    #[error("public route is outside this venue")]
    WrongRoute,
    #[error("public WebSocket session configuration failed: {0}")]
    Configuration(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error(transparent)]
    Session(Box<dyn std::error::Error + Send + Sync>),
    #[error("EXI public WebSocket command channel closed")]
    CommandClosed,
    #[error("EXI public WebSocket command channel is full")]
    CommandBackpressure,
    #[error("EXI public WebSocket session for {venue} does not recover its book by resubscribing")]
    BookRecoveryUnsupported { venue: &'static str },
}

impl PublicSessionError {
    pub fn configuration(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Configuration(Box::new(error))
    }
}

pub fn command_error<T>(error: mpsc::error::TrySendError<T>) -> PublicSessionError {
    match error {
        mpsc::error::TrySendError::Full(_) => PublicSessionError::CommandBackpressure,
        mpsc::error::TrySendError::Closed(_) => PublicSessionError::CommandClosed,
    }
}

pub trait PublicSessionCommands: Send + Sync {
    fn subscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError>;
    fn unsubscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError>;
    fn reconnect(&self) -> Result<(), PublicSessionError>;
}

pub type PublicSessionFuture = Pin<Box<dyn Future<Output = Result<(), PublicSessionError>> + Send>>;

pub struct PublicSession {
    pub commands: Arc<dyn PublicSessionCommands>,
    pub run: PublicSessionFuture,
    pub events: BoxStream<'static, PublicSessionEvent>,
}

impl PublicSession {
    pub fn new<C, F, E, X>(commands: C, run: F, events: mpsc::Receiver<E>) -> Self
    where
        C: PublicSessionCommands + 'static,
        F: Future<Output = Result<(), X>> + Send + 'static,
        E: Into<PublicSessionEvent> + Send + 'static,
        X: std::error::Error + Send + Sync + 'static,
    {
        Self {
            commands: Arc::new(commands),
            run: Box::pin(async move {
                run.await
                    .map_err(|error| PublicSessionError::Session(Box::new(error)))
            }),
            events: Box::pin(stream::unfold(events, |mut receiver| async move {
                receiver.recv().await.map(|event| (event.into(), receiver))
            })),
        }
    }
}

#[derive(Debug, Error)]
pub enum PublicTopicError {
    #[error("feed is not supported by the compiled venue adapter transport")]
    Unsupported,
    #[error("{venue} catalog for this market has not been read yet")]
    CatalogPending { venue: &'static str },
    #[error("the venue catalog has no such instrument")]
    UnknownInstrument,
    #[error("public source cannot be interpreted: {detail}")]
    SourceUnavailable { detail: &'static str },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookSourceDepth {
    Bounded(usize),
    Seeded(usize),
    Complete,
}

pub struct BookSourcePlan {
    pub feeds: Vec<v1::FeedKey>,
    pub depth: BookSourceDepth,
}

/// Select only implemented live products. Historical-only depth identities
/// are deliberately absent from this matrix.
pub fn live_book_source(
    instrument: &v1::InstrumentIdentity,
    depth: impl FnOnce(usize) -> BookSourceDepth,
) -> Result<BookSourcePlan, PublicTopicError> {
    let venue =
        v1::ExiVenue::try_from(instrument.venue).map_err(|_| PublicTopicError::Unsupported)?;
    let market = v1::MarketType::try_from(instrument.market_type)
        .map_err(|_| PublicTopicError::Unsupported)?;
    let finite_levels =
        exi_contract::public_depth_level_variants(venue, market, v1::EventFamily::DepthDelta)
            .iter()
            .copied()
            .max();
    let (parameters, source_depth) = if let Some(levels) = finite_levels {
        (
            super::depth_parameters(levels),
            depth(usize::try_from(levels).map_err(|_| PublicTopicError::Unsupported)?),
        )
    } else if [v1::EventFamily::DepthSnapshot, v1::EventFamily::DepthDelta]
        .into_iter()
        .all(|family| exi_contract::public_native_full_depth(venue, market, family))
    {
        (
            v1::FeedParameters {
                depth_extent: Some(v1::DepthExtent::NativeFull as i32),
                ..Default::default()
            },
            BookSourceDepth::Complete,
        )
    } else {
        return Err(PublicTopicError::Unsupported);
    };
    let feeds = [v1::EventFamily::DepthSnapshot, v1::EventFamily::DepthDelta]
        .into_iter()
        .map(|family| v1::FeedKey {
            instrument: Some(instrument.clone()),
            family: family as i32,
            parameters: Some(parameters.clone()),
        })
        .collect();
    Ok(BookSourcePlan {
        feeds,
        depth: source_depth,
    })
}

#[derive(Debug, Error)]
pub enum CatalogDecodeError {
    #[error("catalog decoder received an invalid page set")]
    InvalidPageSet,
    #[error(transparent)]
    Native(#[from] Box<dyn std::error::Error + Send + Sync>),
}

impl CatalogDecodeError {
    pub fn native(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Native(Box::new(error))
    }
}

pub fn single_catalog_body<'a>(bodies: &[&'a [u8]]) -> Result<&'a [u8], CatalogDecodeError> {
    match bodies {
        [body] => Ok(body),
        _ => Err(CatalogDecodeError::InvalidPageSet),
    }
}

#[derive(Debug, Error)]
pub enum RiskTierVenueError {
    #[error("risk-tier instrument cannot be resolved: {0}")]
    NativeInstrument(String),
    #[error("the venue catalog for this market has not been read yet")]
    CatalogNotRead,
    #[error("risk-tier response is malformed: {0}")]
    MalformedResponse(&'static str),
    #[error("risk-tier upstream reports failure code {code}: {message}")]
    UpstreamFailure { code: i64, message: String },
    #[error("risk-tier response decimal is invalid: {0}")]
    Decimal(#[from] super::VenueDecimalError),
}

/// A venue that publishes an instrument's risk tiers without an account.
pub trait RiskTierVenue: Send + Sync {
    /// Build the request and return its venue-published request weight.
    fn request(
        &self,
        url: &mut url::Url,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<u32, RiskTierVenueError>;
    fn decode(
        &self,
        body: &[u8],
        instrument: &v1::InstrumentIdentity,
    ) -> Result<Vec<v1::RiskTier>, RiskTierVenueError>;
    /// The liquidation clearance fee as the venue's published rules state it.
    fn clearance_fee(
        &self,
        body: &[u8],
    ) -> Result<Option<v1::LiquidationClearanceFee>, RiskTierVenueError>;
}

pub trait PublicVenue: Send + Sync {
    /// Whether the first timestamp records only the envelope's send time
    /// and the remaining timestamps identify the changes inside it.
    fn separate_send_time(&self, _event: &v1::NormalizedMarketEvent) -> bool {
        false
    }

    /// A catalog observation that needs another scoped read before the
    /// ordinary sweep. A failed acquisition supplies no snapshot.
    fn recheck_catalog(
        &self,
        _market: v1::MarketType,
        _snapshot: Option<&v1::CatalogSnapshot>,
    ) -> bool {
        false
    }

    fn native_rate_limit_published(
        &self,
        _market: v1::MarketType,
        _operation: v1::RateLimitOperationClass,
    ) -> bool {
        self.declaration().rest.native_limit_published
    }

    fn history_key_required(&self, _call: &super::history_acquisition::PublicHistoryCall) -> bool {
        false
    }

    /// Additional native catalogs in the same scope, read and published together.
    fn additional_catalog_urls(&self, _market: v1::MarketType, _base: &url::Url) -> Vec<url::Url> {
        Vec::new()
    }

    /// Additive history operations use one bounded acquisition and the shared
    /// rate authority. A venue enables only the sources its slice implements.
    fn history<'a>(
        &'a self,
        _call: &'a super::history_acquisition::PublicHistoryCall,
        _base_url: &'a url::Url,
        _acquisition: &'a mut super::history_acquisition::HistoryAcquisition<'a>,
    ) -> super::execution_seam::VenueFuture<
        'a,
        Result<super::history_acquisition::PublicHistoryReply, v1::Problem>,
    > {
        Box::pin(async {
            Err(super::history_acquisition::history_problem(
                v1::HistoricalPageProblemId::SourceMappingUnavailable,
                "this venue has no implemented source for the requested history operation",
            ))
        })
    }

    /// Select products from the same catalog snapshot. Existing requests retain
    /// their selection; additional products refuse until the venue slice admits them.
    fn select_catalog_products(
        &self,
        snapshot: &v1::CatalogSnapshot,
        additional: bool,
    ) -> Result<v1::CatalogSnapshot, v1::Problem> {
        if additional {
            return Err(super::history_acquisition::history_problem(
                v1::HistoricalPageProblemId::SourceMappingUnavailable,
                "additional public futures catalog products are not implemented by this venue",
            ));
        }
        Ok(snapshot.clone())
    }

    fn declaration(&self) -> &'static VenueDeclaration;

    /// Additional catalog routes, decoded together with the declared route.
    fn additional_catalog_paths(&self, _market: v1::MarketType) -> &'static [&'static str] {
        &[]
    }

    /// Headers required by the venue on every REST request in this market.
    fn rest_headers(&self, _market: v1::MarketType) -> reqwest::header::HeaderMap {
        reqwest::header::HeaderMap::new()
    }

    /// Translate the native reset statement for the shared rate seam.
    fn rate_headers(
        &self,
        headers: &reqwest::header::HeaderMap,
    ) -> Result<reqwest::header::HeaderMap, HistoricalVenueError> {
        Ok(headers.clone())
    }
    /// Request headers whose values select the representation returned by the venue.
    /// Authentication, signature, timestamp, nonce and key headers are never selectors.
    fn rest_answer_selecting_headers(&self, _market: v1::MarketType) -> &'static [&'static str] {
        &[]
    }
    /// The mark-price and funding history reader for a market, where the venue
    /// has one.
    fn risk_tiers(&self, _market: v1::MarketType) -> Option<&dyn RiskTierVenue> {
        None
    }

    fn mark_price_history(
        &self,
        _market: v1::MarketType,
    ) -> Option<&dyn super::historical::MarkPriceHistoryVenue> {
        None
    }
    fn funding_history(
        &self,
        _market: v1::MarketType,
    ) -> Option<&dyn super::historical::FundingHistoryVenue> {
        None
    }

    /// Whether one native subscription supplies everything needed by another.
    /// Most topics share only when equal; bounded books may share a deeper
    /// native source and publish smaller projections from its single ladder.
    fn topic_covers(&self, source: &PhysicalTopic, requested: &PhysicalTopic) -> bool {
        source == requested
    }
    fn book_source(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<BookSourcePlan, PublicTopicError>;
    fn decoder(&self, market: v1::MarketType) -> Box<dyn VenueFrameDecoder>;
    fn supplement(&self) -> Option<&dyn super::supplement_seam::SupplementVenue>;
    /// The venue's published weight of one Kline history page.
    fn historical_request_weight(&self, _market: v1::MarketType, _page_size: usize) -> u32 {
        self.declaration().historical_request_weight
    }
    fn funding_history_request_weight(&self, market: v1::MarketType, page_size: usize) -> u32 {
        self.historical_request_weight(market, page_size)
    }
    fn public_rate_pool(&self, _url: &url::Url) -> Option<crate::rest_authority::PublicRatePool> {
        None
    }
    fn is_ip_ban(&self, _status: reqwest::StatusCode) -> bool {
        false
    }
    /// The wait this venue's own ban states when its answer carries no
    /// retry-after, or `None` when the venue states the wait with the answer.
    fn ip_ban_retry_after(&self) -> Option<std::time::Duration> {
        None
    }
    /// The markets this venue's own ban covers when they share one REST host.
    /// Empty means only the market whose read stated the ban.
    fn ip_ban_markets(&self) -> &'static [v1::MarketType] {
        &[]
    }
    /// The venue's own count of request weight, from an answer's headers,
    /// when the venue reports one.
    fn rate_feedback_for_url(
        &self,
        market: v1::MarketType,
        _url: &url::Url,
        headers: &reqwest::header::HeaderMap,
    ) -> Result<RateFeedback, HistoricalVenueError> {
        self.rate_feedback(market, headers)
    }
    fn rate_feedback(
        &self,
        _market: v1::MarketType,
        _headers: &reqwest::header::HeaderMap,
    ) -> Result<RateFeedback, HistoricalVenueError> {
        Ok(RateFeedback::default())
    }
    fn decode_catalog(
        &self,
        market: v1::MarketType,
        bodies: &[&[u8]],
        observed_at: v1::Timestamp,
    ) -> Result<v1::CatalogSnapshot, CatalogDecodeError>;
    fn next_catalog_cursor(
        &self,
        market: v1::MarketType,
        body: &[u8],
    ) -> Result<Option<String>, CatalogDecodeError>;
    /// The venue's native weekly-open weekday for this market, when it serves
    /// calendar-week history.
    fn calendar_week_anchor(&self, _market: v1::MarketType) -> Option<CalendarWeekAnchor> {
        None
    }
    fn kline_request(
        &self,
        url: &mut url::Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError>;
    fn decode_exchange_time(
        &self,
        body: &[u8],
        market: v1::MarketType,
    ) -> Result<i64, HistoricalVenueError>;
    fn decode_klines(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError>;
    /// The candle this answer to an open-span page states for the span still
    /// open, marked forming; `None` when it states none.
    fn decode_open_span_kline(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<Option<v1::KlinePayload>, HistoricalVenueError> {
        super::historical::open_span_kline(self.decode_klines(body, request)?.0, request.cursor_ms)
    }
    fn topic(
        &self,
        admission: &PublicFeedAdmission,
        feed: &v1::FeedKey,
    ) -> Result<PhysicalTopic, PublicTopicError>;
    fn session(
        &self,
        config: &VenueConfig,
        authority: RestAuthority,
        session_id: u64,
        route: PublicWsRoute,
        topics: Vec<PhysicalTopic>,
        first_connection_epoch: u64,
    ) -> Result<PublicSession, PublicSessionError>;
}
