use crate::venue::historical::{CalendarWeekAnchor, HistoricalVenueError, KlinePageRequest};
use crate::venue::public_seam::single_catalog_body;
use crate::venue::public_seam::CatalogDecodeError;
use crate::venue::public_seam::{
    command_error, PhysicalTopic, PublicSession, PublicSessionCommands, PublicSessionError,
    PublicTopicError, PublicVenue, PublicWsRoute, PUBLIC_RECONNECT_FLOOR_MS,
};
use crate::venue::public_seam::{live_book_source, BookSourceDepth, BookSourcePlan};
use crate::venue::{declaration::VenueDeclaration, VenueFrameDecoder};
use crate::{RestAuthority, VenueConfig};
use exi_contract::{v1, PublicFeedAdmission};
use tokio::sync::mpsc;
const SPOT_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Kucoin,
    market: v1::MarketType::Spot,
    label: "Kucoin(Spot)",
};
const FUTURES_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Kucoin,
    market: v1::MarketType::Futures,
    label: "Kucoin(Futures)",
};
pub(super) fn public_route(route: super::KucoinWsRoute) -> PublicWsRoute {
    match route {
        super::KucoinWsRoute::Spot => SPOT_ROUTE,
        super::KucoinWsRoute::Futures => FUTURES_ROUTE,
    }
}

fn native_route(route: PublicWsRoute) -> Result<super::KucoinWsRoute, PublicSessionError> {
    match route {
        SPOT_ROUTE => Ok(super::KucoinWsRoute::Spot),
        FUTURES_ROUTE => Ok(super::KucoinWsRoute::Futures),
        _ => Err(PublicSessionError::WrongRoute),
    }
}

pub struct Adapter;
pub static VENUE: Adapter = Adapter;

impl PublicVenue for Adapter {
    fn history<'a>(
        &'a self,
        call: &'a crate::venue::history_acquisition::PublicHistoryCall,
        _base_url: &'a url::Url,
        acquisition: &'a mut crate::venue::history_acquisition::HistoryAcquisition<'a>,
    ) -> crate::venue::execution_seam::VenueFuture<
        'a,
        Result<crate::venue::history_acquisition::PublicHistoryReply, v1::Problem>,
    > {
        Box::pin(super::history::history(call, acquisition))
    }
    fn mark_price_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::MarkPriceHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(&super::historical::MarkHistory)
    }
    fn rate_feedback(
        &self,
        market: v1::MarketType,
        headers: &reqwest::header::HeaderMap,
    ) -> Result<crate::rest_authority::RateFeedback, HistoricalVenueError> {
        let values = super::authenticated::parse_pool_headers(
            headers.get("gw-ratelimit-limit"),
            headers.get("gw-ratelimit-remaining"),
            headers.get("gw-ratelimit-reset"),
        )
        .map_err(|_| {
            HistoricalVenueError::MalformedResponse("invalid KuCoin Public-pool rate headers")
        })?;
        Ok(crate::rest_authority::RateFeedback {
            request_usage: values
                .map(|(limit, remaining, _)| (market, u64::from(limit - remaining))),
        })
    }
    fn funding_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::FundingHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(&super::historical::FundingHistory)
    }
    fn funding_history_request_weight(&self, _market: v1::MarketType, _page_size: usize) -> u32 {
        // Public funding history costs weight 5 in the IP-based Public pool.
        5
    }
    fn book_source(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<BookSourcePlan, PublicTopicError> {
        match v1::MarketType::try_from(instrument.market_type) {
            // The spot seed is UTA's full-depth answer, so the book holds the
            // venue's whole spot book and both sides are complete.
            Ok(v1::MarketType::Spot) => live_book_source(instrument, |_| BookSourceDepth::Complete),
            Ok(v1::MarketType::Futures) => live_book_source(instrument, BookSourceDepth::Seeded),
            _ => Err(PublicTopicError::Unsupported),
        }
    }
    fn declaration(&self) -> &'static VenueDeclaration {
        &super::declaration::DECLARATION
    }
    fn risk_tiers(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::public_seam::RiskTierVenue> {
        (market == v1::MarketType::Futures).then_some(&super::risk_limit::RiskLimits)
    }
    fn decoder(&self, _market: v1::MarketType) -> Box<dyn VenueFrameDecoder> {
        Box::new(super::KucoinFrameDecoder)
    }
    fn supplement(&self) -> Option<&dyn crate::venue::supplement_seam::SupplementVenue> {
        Some(self)
    }
    fn decode_catalog(
        &self,
        market: v1::MarketType,
        bodies: &[&[u8]],
        observed_at: v1::Timestamp,
    ) -> Result<v1::CatalogSnapshot, CatalogDecodeError> {
        super::decode_catalog(market, single_catalog_body(bodies)?, observed_at)
            .map_err(CatalogDecodeError::native)
    }
    fn next_catalog_cursor(
        &self,
        _market: v1::MarketType,
        _body: &[u8],
    ) -> Result<Option<String>, CatalogDecodeError> {
        Ok(None)
    }
    fn calendar_week_anchor(&self, _market: v1::MarketType) -> Option<CalendarWeekAnchor> {
        Some(CalendarWeekAnchor::Thursday)
    }
    fn kline_request(
        &self,
        url: &mut url::Url,
        request: &KlinePageRequest<'_>,
    ) -> Result<(), HistoricalVenueError> {
        super::historical::kline_request(url, request)
    }
    fn decode_exchange_time(
        &self,
        body: &[u8],
        market: v1::MarketType,
    ) -> Result<i64, HistoricalVenueError> {
        super::historical::decode_exchange_time(body, market)
    }
    fn decode_klines(
        &self,
        body: &[u8],
        request: &KlinePageRequest<'_>,
    ) -> Result<(Vec<v1::HistoricalKline>, bool), HistoricalVenueError> {
        super::historical::decode_klines(body, request)
    }
    fn topic(
        &self,
        _admission: &PublicFeedAdmission,
        feed: &v1::FeedKey,
    ) -> Result<PhysicalTopic, PublicTopicError> {
        let topic = super::topic_for_feed(feed).map_err(|error| match error {
            super::KucoinWsError::CatalogNotLoaded => {
                PublicTopicError::CatalogPending { venue: "KuCoin" }
            }
            super::KucoinWsError::UnknownInstrument => PublicTopicError::UnknownInstrument,
            _ => PublicTopicError::Unsupported,
        })?;
        Ok(PhysicalTopic::new(
            public_route(topic.route),
            topic.subscription_id(),
            topic,
        ))
    }
    fn session(
        &self,
        venue: &VenueConfig,
        authority: RestAuthority,
        session_id: u64,
        route: PublicWsRoute,
        topics: Vec<PhysicalTopic>,
        first_connection_epoch: u64,
    ) -> Result<PublicSession, PublicSessionError> {
        let kucoin_route = native_route(route)?;
        let initial_topics = native_topics(&topics)?;
        let http = venue
            .http
            .client()
            .map_err(PublicSessionError::configuration)?;
        let rest_client = super::KucoinRestClient::public(http, venue.endpoints())
            .map_err(PublicSessionError::configuration)?;
        let config = super::KucoinSessionConfig::new(
            rest_client,
            authority,
            format!("exi:kucoin-public:{session_id}"),
            kucoin_route,
            initial_topics,
            PUBLIC_RECONNECT_FLOOR_MS,
            first_connection_epoch,
        )
        .map_err(PublicSessionError::configuration)?;
        let (command_sender, command_receiver) = mpsc::channel(128);
        let (session_sender, session_events) = mpsc::channel(256);
        Ok(PublicSession::new(
            command_sender,
            super::run_session(config, command_receiver, session_sender),
            session_events,
        ))
    }
}
fn native_topics(
    topics: &[PhysicalTopic],
) -> Result<Vec<super::KucoinWsTopic>, PublicSessionError> {
    topics
        .iter()
        .map(|topic| Ok(topic.native::<super::KucoinWsTopic>()?.clone()))
        .collect()
}

impl PublicSessionCommands for mpsc::Sender<super::KucoinSessionCommand> {
    fn subscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::KucoinSessionCommand::Subscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }
    fn unsubscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::KucoinSessionCommand::Unsubscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }
    fn reconnect(&self) -> Result<(), PublicSessionError> {
        Err(PublicSessionError::BookRecoveryUnsupported {
            venue: v1::ExiVenue::Kucoin.as_str_name(),
        })
    }
}

impl crate::venue::adapter::Venue for Adapter {
    fn margin_terms(&self) -> Option<crate::venue::adapter::MarginTermsDeclaration> {
        Some(crate::venue::adapter::MarginTermsDeclaration {
            source: crate::venue::adapter::MarginTermsSource::PublicRiskTiers,
            method: super::declaration::margin_method(),
        })
    }

    fn account_configuration(
        &self,
        _configuration: Option<(&crate::VenueConfig, crate::RestAuthority)>,
    ) -> Result<
        Option<Box<dyn crate::venue::administration_seam::VenueAccountConfiguration>>,
        crate::venue::administration_seam::AdministrationBuildError,
    > {
        Ok(None)
    }

    fn administration(
        &self,
        _configuration: Option<(&VenueConfig, RestAuthority)>,
    ) -> Result<
        Option<Box<dyn crate::venue::administration_seam::VenueAdministration>>,
        crate::venue::administration_seam::AdministrationBuildError,
    > {
        Ok(None)
    }

    fn settings(
        &self,
        _values: &std::collections::BTreeMap<String, String>,
        _credentials: Option<&crate::VenueCredentials>,
    ) -> Result<crate::venue::settings::VenueSettings, crate::venue::settings::VenueSettingsError>
    {
        Ok(crate::venue::settings::VenueSettings::new(()))
    }
    fn credentials_ready(
        &self,
        credentials: Option<&crate::VenueCredentials>,
        _settings: &crate::venue::settings::VenueSettings,
    ) -> Result<bool, crate::venue::settings::VenueSettingsError> {
        Ok(credentials.is_some())
    }
    fn execution(
        &self,
        config: &VenueConfig,
        http: reqwest::Client,
        authority: RestAuthority,
        namespaces: crate::namespaces::Namespaces,
    ) -> Result<
        Box<dyn crate::venue::execution_seam::VenueExecution>,
        crate::venue::execution_seam::ExecutionBuildError,
    > {
        super::dispatch::execution(config, http, authority, namespaces)
    }
    fn private_connector(
        &self,
        config: &VenueConfig,
        credentials: &crate::VenueCredentials,
        http: reqwest::Client,
        authority: RestAuthority,
        _namespaces: crate::namespaces::Namespaces,
    ) -> Result<
        std::sync::Arc<dyn crate::venue::private_seam::PrivateConnector>,
        crate::venue::private_seam::PrivateConnectorError,
    > {
        super::private_worker::private_connector(config, credentials, http, authority)
    }
}
