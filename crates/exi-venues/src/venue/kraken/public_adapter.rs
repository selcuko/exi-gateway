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
    venue: v1::ExiVenue::Kraken,
    market: v1::MarketType::Spot,
    label: "Kraken(Spot)",
};
const FUTURES_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Kraken,
    market: v1::MarketType::Futures,
    label: "Kraken(Futures)",
};
fn public_route(route: super::KrakenWsRoute) -> PublicWsRoute {
    match route {
        super::KrakenWsRoute::Spot => SPOT_ROUTE,
        super::KrakenWsRoute::Futures => FUTURES_ROUTE,
    }
}

fn native_route(route: PublicWsRoute) -> Result<super::KrakenWsRoute, PublicSessionError> {
    match route {
        SPOT_ROUTE => Ok(super::KrakenWsRoute::Spot),
        FUTURES_ROUTE => Ok(super::KrakenWsRoute::Futures),
        _ => Err(PublicSessionError::WrongRoute),
    }
}

pub struct Adapter;
pub static VENUE: Adapter = Adapter;

impl PublicVenue for Adapter {
    fn native_rate_limit_published(
        &self,
        _market: v1::MarketType,
        operation: v1::RateLimitOperationClass,
    ) -> bool {
        !matches!(
            operation,
            v1::RateLimitOperationClass::PublicSupplement
                | v1::RateLimitOperationClass::HistoricalKline
                | v1::RateLimitOperationClass::ClockMaintenance
        )
    }
    fn history<'a>(
        &'a self,
        call: &'a crate::venue::history_acquisition::PublicHistoryCall,
        _base_url: &'a url::Url,
        acquisition: &'a mut crate::venue::history_acquisition::HistoryAcquisition<'a>,
    ) -> crate::venue::execution_seam::VenueFuture<
        'a,
        Result<crate::venue::history_acquisition::PublicHistoryReply, v1::Problem>,
    > {
        Box::pin(super::public_history::history(call, acquisition))
    }

    fn mark_price_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::MarkPriceHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(&super::historical::MarkHistory)
    }
    fn funding_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::FundingHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(&super::historical::FundingHistory)
    }
    fn topic_covers(&self, source: &PhysicalTopic, requested: &PhysicalTopic) -> bool {
        if source == requested {
            return true;
        }
        let (Ok(source), Ok(requested)) = (
            source.native::<super::KrakenWsTopic>(),
            requested.native::<super::KrakenWsTopic>(),
        ) else {
            return false;
        };
        source.route == requested.route
            && source.channel == "book"
            && requested.channel == "book"
            && source.websocket_symbol == requested.websocket_symbol
            && source
                .depth
                .zip(requested.depth)
                .is_some_and(|(source, requested)| source >= requested)
    }
    fn book_source(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<BookSourcePlan, PublicTopicError> {
        match v1::MarketType::try_from(instrument.market_type) {
            Ok(v1::MarketType::Spot) => live_book_source(instrument, BookSourceDepth::Bounded),
            Ok(v1::MarketType::Futures) => {
                live_book_source(instrument, |_| BookSourceDepth::Complete)
            }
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
        Box::new(super::KrakenFrameDecoder::default())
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
    fn calendar_week_anchor(&self, market: v1::MarketType) -> Option<CalendarWeekAnchor> {
        (market == v1::MarketType::Spot).then_some(CalendarWeekAnchor::Thursday)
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
        admission: &PublicFeedAdmission,
        _feed: &v1::FeedKey,
    ) -> Result<PhysicalTopic, PublicTopicError> {
        let topic = super::topic_for_admission(admission).map_err(|error| match error {
            super::KrakenWsError::CatalogNotLoaded => {
                PublicTopicError::CatalogPending { venue: "Kraken" }
            }
            super::KrakenWsError::UnknownInstrument => PublicTopicError::UnknownInstrument,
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
        _authority: RestAuthority,
        _session_id: u64,
        route: PublicWsRoute,
        topics: Vec<PhysicalTopic>,
        first_connection_epoch: u64,
    ) -> Result<PublicSession, PublicSessionError> {
        let kraken_route = native_route(route)?;
        let initial_topics = native_topics(&topics)?;
        let url = match kraken_route {
            super::KrakenWsRoute::Spot => venue.endpoints().spot_public_ws.to_string(),
            super::KrakenWsRoute::Futures => venue.endpoints().futures_public_ws.to_string(),
        };
        let config = super::KrakenSessionConfig::new(
            url,
            kraken_route,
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
) -> Result<Vec<super::KrakenWsTopic>, PublicSessionError> {
    topics
        .iter()
        .map(|topic| Ok(topic.native::<super::KrakenWsTopic>()?.clone()))
        .collect()
}

impl PublicSessionCommands for mpsc::Sender<super::KrakenSessionCommand> {
    fn subscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::KrakenSessionCommand::Subscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }
    fn unsubscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::KrakenSessionCommand::Unsubscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }
    fn reconnect(&self) -> Result<(), PublicSessionError> {
        self.try_send(super::KrakenSessionCommand::Reconnect)
            .map_err(command_error)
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
        configuration: Option<(&crate::VenueConfig, crate::RestAuthority)>,
    ) -> Result<
        Option<Box<dyn crate::venue::administration_seam::VenueAccountConfiguration>>,
        crate::venue::administration_seam::AdministrationBuildError,
    > {
        configuration
            .map(|(config, authority)| {
                // Account configuration attributes no client order ID.
                super::dispatch::build_execution(
                    config,
                    reqwest::Client::new(),
                    authority,
                    crate::namespaces::Namespaces::default(),
                )
                .map(|execution| {
                    Box::new(execution)
                        as Box<dyn crate::venue::administration_seam::VenueAccountConfiguration>
                })
                .map_err(crate::venue::administration_seam::AdministrationBuildError::native)
            })
            .transpose()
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
        values: &std::collections::BTreeMap<String, String>,
        credentials: Option<&crate::VenueCredentials>,
    ) -> Result<crate::venue::settings::VenueSettings, crate::venue::settings::VenueSettingsError>
    {
        super::config::Settings::from_settings(values, credentials)
            .map(crate::venue::settings::VenueSettings::new)
    }
    fn credentials_ready(
        &self,
        credentials: Option<&crate::VenueCredentials>,
        settings: &crate::venue::settings::VenueSettings,
    ) -> Result<bool, crate::venue::settings::VenueSettingsError> {
        Ok(credentials.is_some()
            && settings
                .require::<super::config::Settings>()?
                .futures_credentials
                .is_some())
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
