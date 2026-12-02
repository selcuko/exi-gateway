use crate::venue::historical::{CalendarWeekAnchor, HistoricalVenueError, KlinePageRequest};
use crate::venue::public_seam::{
    command_error, BookSourceDepth, BookSourcePlan, CatalogDecodeError, PhysicalTopic,
    PublicSession, PublicSessionCommands, PublicSessionError, PublicTopicError, PublicVenue,
    PublicWsRoute, PUBLIC_RECONNECT_FLOOR_MS,
};
use crate::venue::{declaration::VenueDeclaration, VenueFrameDecoder};
use crate::{RestAuthority, VenueConfig};
use exi_contract::{v1, PublicFeedAdmission};
use tokio::sync::mpsc;

const SPOT_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Gateio,
    market: v1::MarketType::Spot,
    label: "Gate(Spot)",
};
const FUTURES_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Gateio,
    market: v1::MarketType::Futures,
    label: "Gate(Futures)",
};

fn public_route(route: super::GateWsRoute) -> PublicWsRoute {
    match route {
        super::GateWsRoute::Spot => SPOT_ROUTE,
        super::GateWsRoute::Futures => FUTURES_ROUTE,
    }
}

fn native_route(route: PublicWsRoute) -> Result<super::GateWsRoute, PublicSessionError> {
    match route {
        SPOT_ROUTE => Ok(super::GateWsRoute::Spot),
        FUTURES_ROUTE => Ok(super::GateWsRoute::Futures),
        _ => Err(PublicSessionError::WrongRoute),
    }
}

pub struct Adapter;
pub static VENUE: Adapter = Adapter;

impl PublicVenue for Adapter {
    fn rest_headers(&self, market: v1::MarketType) -> reqwest::header::HeaderMap {
        super::rest::headers(market)
    }

    /// Gate API v4 changelog:
    /// <https://www.gate.com/docs/developers/apiv4/en/#changelog>
    fn rest_answer_selecting_headers(&self, market: v1::MarketType) -> &'static [&'static str] {
        if market == v1::MarketType::Futures {
            &["x-gate-size-decimal"]
        } else {
            &[]
        }
    }

    fn rate_headers(
        &self,
        headers: &reqwest::header::HeaderMap,
    ) -> Result<reqwest::header::HeaderMap, HistoricalVenueError> {
        super::rest::rate_headers(headers)
    }
    fn additional_catalog_paths(&self, market: v1::MarketType) -> &'static [&'static str] {
        if market == v1::MarketType::Futures {
            super::catalog::ADDITIONAL_CATALOG_PATHS
        } else {
            &[]
        }
    }

    fn select_catalog_products(
        &self,
        snapshot: &v1::CatalogSnapshot,
        additional: bool,
    ) -> Result<v1::CatalogSnapshot, v1::Problem> {
        let mut selected = snapshot.clone();
        if !additional
            && snapshot
                .scope
                .as_ref()
                .is_some_and(|s| s.market_type == v1::MarketType::Futures as i32)
        {
            selected.instruments.retain(|r| {
                r.provenance.as_ref().is_some_and(|p| {
                    p.expiry_time.is_none() && p.settlement_asset.as_deref() == Some("USDT")
                })
            });
        }
        Ok(selected)
    }

    fn history<'a>(
        &'a self,
        call: &'a crate::venue::history_acquisition::PublicHistoryCall,
        base_url: &'a url::Url,
        acquisition: &'a mut crate::venue::history_acquisition::HistoryAcquisition<'a>,
    ) -> crate::venue::execution_seam::VenueFuture<
        'a,
        Result<crate::venue::history_acquisition::PublicHistoryReply, v1::Problem>,
    > {
        Box::pin(super::history::history(call, base_url, acquisition))
    }

    fn mark_price_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::MarkPriceHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(self)
    }

    fn funding_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::FundingHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(self)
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

    fn book_source(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<BookSourcePlan, PublicTopicError> {
        crate::venue::public_seam::live_book_source(instrument, BookSourceDepth::Seeded)
    }

    fn decoder(&self, _market: v1::MarketType) -> Box<dyn VenueFrameDecoder> {
        Box::<super::GateFrameDecoder>::default()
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
        super::catalog::decode_catalog_pages(market, bodies, observed_at)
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
        None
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
            super::GateWsError::CatalogNotLoaded => {
                PublicTopicError::CatalogPending { venue: "Gate" }
            }
            super::GateWsError::UnknownInstrument => PublicTopicError::UnknownInstrument,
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
        let gate_route = native_route(route)?;
        let initial_topics = native_topics(&topics)?;
        let url = match gate_route {
            super::GateWsRoute::Spot => venue.endpoints().spot_public_ws.to_string(),
            super::GateWsRoute::Futures => venue.endpoints().futures_public_ws.to_string(),
        };
        let config = super::GateSessionConfig::new(
            url,
            gate_route,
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

fn native_topics(topics: &[PhysicalTopic]) -> Result<Vec<super::GateWsTopic>, PublicSessionError> {
    topics
        .iter()
        .map(|topic| Ok(topic.native::<super::GateWsTopic>()?.clone()))
        .collect()
}

impl PublicSessionCommands for mpsc::Sender<super::GateSessionCommand> {
    fn subscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::GateSessionCommand::Subscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }

    fn unsubscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::GateSessionCommand::Unsubscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }

    fn reconnect(&self) -> Result<(), PublicSessionError> {
        Err(PublicSessionError::BookRecoveryUnsupported {
            venue: v1::ExiVenue::Gateio.as_str_name(),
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
        configuration: Option<(&crate::VenueConfig, crate::RestAuthority)>,
    ) -> Result<
        Option<Box<dyn crate::venue::administration_seam::VenueAccountConfiguration>>,
        crate::venue::administration_seam::AdministrationBuildError,
    > {
        configuration
            .map(|(config, authority)| super::configuration::build(config, authority))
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
        _values: &std::collections::BTreeMap<String, String>,
        _credentials: Option<&crate::VenueCredentials>,
    ) -> Result<crate::venue::settings::VenueSettings, crate::venue::settings::VenueSettingsError>
    {
        Ok(crate::venue::settings::VenueSettings::new(()))
    }

    fn credentials_ready(
        &self,
        _credentials: Option<&crate::VenueCredentials>,
        _settings: &crate::venue::settings::VenueSettings,
    ) -> Result<bool, crate::venue::settings::VenueSettingsError> {
        Ok(_credentials.is_some())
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
        super::execution::execution(config, http, authority, namespaces)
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
        super::private::connector(config, credentials, http, authority, namespaces)
    }
}
