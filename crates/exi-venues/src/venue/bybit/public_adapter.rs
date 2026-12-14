use crate::venue::historical::{HistoricalVenueError, KlinePageRequest};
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
    venue: v1::ExiVenue::Bybit,
    market: v1::MarketType::Spot,
    label: "Bybit(Spot)",
};
const FUTURES_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Bybit,
    market: v1::MarketType::Futures,
    label: "Bybit(Futures)",
};
fn public_route(route: super::BybitWsRoute) -> PublicWsRoute {
    match route {
        super::BybitWsRoute::Spot => SPOT_ROUTE,
        super::BybitWsRoute::Futures => FUTURES_ROUTE,
    }
}

fn native_route(route: PublicWsRoute) -> Result<super::BybitWsRoute, PublicSessionError> {
    match route {
        SPOT_ROUTE => Ok(super::BybitWsRoute::Spot),
        FUTURES_ROUTE => Ok(super::BybitWsRoute::Futures),
        _ => Err(PublicSessionError::WrongRoute),
    }
}

pub struct Adapter;
pub static VENUE: Adapter = Adapter;

impl PublicVenue for Adapter {
    /// Bybit answers a public REST ban with `403` and
    /// `"retMsg":"access too frequent"`, and lifts it after at least ten
    /// minutes. Spot and futures share the `api.bybit.com` host, so one
    /// refusal bans both markets.
    fn is_ip_ban(&self, status: reqwest::StatusCode) -> bool {
        status.as_u16() == 403
    }
    fn ip_ban_retry_after(&self) -> Option<std::time::Duration> {
        Some(super::authenticated::IP_BAN_DURATION)
    }
    fn ip_ban_markets(&self) -> &'static [v1::MarketType] {
        &[v1::MarketType::Spot, v1::MarketType::Futures]
    }
    fn calendar_week_anchor(
        &self,
        _market: v1::MarketType,
    ) -> Option<crate::venue::historical::CalendarWeekAnchor> {
        Some(super::historical::WEEK_ANCHOR)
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
        Box::pin(super::public_history::read(call, acquisition))
    }
    fn book_source(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<BookSourcePlan, PublicTopicError> {
        live_book_source(instrument, BookSourceDepth::Bounded)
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

    fn mark_price_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::MarkPriceHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(&super::historical::FuturesHistory)
    }
    fn funding_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::FundingHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(&super::historical::FuturesHistory)
    }

    fn decoder(&self, _market: v1::MarketType) -> Box<dyn VenueFrameDecoder> {
        Box::new(super::BybitFrameDecoder::default())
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
        super::decode_catalog_pages(market, bodies.iter().copied(), observed_at)
            .map_err(CatalogDecodeError::native)
    }
    fn next_catalog_cursor(
        &self,
        market: v1::MarketType,
        body: &[u8],
    ) -> Result<Option<String>, CatalogDecodeError> {
        super::next_catalog_cursor(market, body).map_err(CatalogDecodeError::native)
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
        let topic =
            super::topic_for_admission(admission).map_err(|_| PublicTopicError::Unsupported)?;
        Ok(PhysicalTopic::new(
            public_route(topic.route),
            topic.topic.clone(),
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
        let bybit_route = native_route(route)?;
        let initial_topics = native_topics(&topics)?;
        let url = match bybit_route {
            super::BybitWsRoute::Spot => venue.endpoints().spot_public_ws.to_string(),
            super::BybitWsRoute::Futures => venue.endpoints().futures_public_ws.to_string(),
        };
        let config = super::BybitSessionConfig::new(
            url,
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
fn native_topics(topics: &[PhysicalTopic]) -> Result<Vec<String>, PublicSessionError> {
    topics
        .iter()
        .map(|topic| Ok(topic.native::<super::BybitWsTopic>()?.topic.clone()))
        .collect()
}

impl PublicSessionCommands for mpsc::Sender<super::BybitSessionCommand> {
    fn subscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::BybitSessionCommand::Subscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }
    fn unsubscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::BybitSessionCommand::Unsubscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }
    fn reconnect(&self) -> Result<(), PublicSessionError> {
        Err(PublicSessionError::BookRecoveryUnsupported {
            venue: v1::ExiVenue::Bybit.as_str_name(),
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

    fn administration(
        &self,
        _configuration: Option<(&crate::VenueConfig, crate::RestAuthority)>,
    ) -> Result<
        Option<Box<dyn crate::venue::administration_seam::VenueAdministration>>,
        crate::venue::administration_seam::AdministrationBuildError,
    > {
        Ok(None)
    }

    fn account_configuration(
        &self,
        configuration: Option<(&VenueConfig, RestAuthority)>,
    ) -> Result<
        Option<Box<dyn crate::venue::administration_seam::VenueAccountConfiguration>>,
        crate::venue::administration_seam::AdministrationBuildError,
    > {
        configuration
            .map(|(config, authority)| super::administration::build(config, authority))
            .transpose()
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
        namespaces: crate::namespaces::Namespaces,
    ) -> Result<
        std::sync::Arc<dyn crate::venue::private_seam::PrivateConnector>,
        crate::venue::private_seam::PrivateConnectorError,
    > {
        super::private_worker::private_connector(config, credentials, http, authority, namespaces)
    }
}
