use crate::rest_authority::RateFeedback;
use crate::venue::historical::{CalendarWeekAnchor, HistoricalVenueError, KlinePageRequest};
use crate::venue::public_seam::CatalogDecodeError;
use crate::venue::public_seam::{
    command_error, PhysicalTopic, PublicSession, PublicSessionCommands, PublicSessionError,
    PublicTopicError, PublicVenue, PublicWsRoute, PUBLIC_RECONNECT_FLOOR_MS,
};
use crate::venue::public_seam::{live_book_source, BookSourceDepth, BookSourcePlan};
use crate::venue::{declaration::VenueDeclaration, VenueFrameDecoder};
use crate::{RestAuthority, VenueConfig};
use exi_contract::{v1, PublicFeedAdmission};
use std::time::Duration;
use tokio::sync::mpsc;
const SPOT_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Binance,
    market: v1::MarketType::Spot,
    label: "Binance(Spot)",
};
const FUTURES_PUBLIC_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Binance,
    market: v1::MarketType::Futures,
    label: "Binance(FuturesPublic)",
};
const FUTURES_MARKET_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Binance,
    market: v1::MarketType::Futures,
    label: "Binance(FuturesMarket)",
};
fn public_route(route: super::BinanceWsRoute) -> PublicWsRoute {
    match route {
        super::BinanceWsRoute::Spot => SPOT_ROUTE,
        super::BinanceWsRoute::FuturesPublic => FUTURES_PUBLIC_ROUTE,
        super::BinanceWsRoute::FuturesMarket => FUTURES_MARKET_ROUTE,
    }
}

fn native_route(route: PublicWsRoute) -> Result<super::BinanceWsRoute, PublicSessionError> {
    match route {
        SPOT_ROUTE => Ok(super::BinanceWsRoute::Spot),
        FUTURES_PUBLIC_ROUTE => Ok(super::BinanceWsRoute::FuturesPublic),
        FUTURES_MARKET_ROUTE => Ok(super::BinanceWsRoute::FuturesMarket),
        _ => Err(PublicSessionError::WrongRoute),
    }
}

pub struct Adapter;
pub static VENUE: Adapter = Adapter;

impl PublicVenue for Adapter {
    fn additional_catalog_urls(&self, market: v1::MarketType, base: &url::Url) -> Vec<url::Url> {
        if market != v1::MarketType::Futures {
            return Vec::new();
        }
        let mut url = super::history::coin_origin(base);
        url.set_path("/dapi/v1/exchangeInfo");
        url.set_query(None);
        vec![url]
    }
    fn select_catalog_products(
        &self,
        snapshot: &v1::CatalogSnapshot,
        additional: bool,
    ) -> Result<v1::CatalogSnapshot, v1::Problem> {
        let mut selected = snapshot.clone();
        if !additional {
            selected.rejections.retain(|r| {
                r.venue_symbol
                    .as_ref()
                    .is_none_or(|s| !super::history::coin_symbol(s))
            });
            selected.instruments.retain(|r| {
                r.provenance
                    .as_ref()
                    .is_none_or(|p| p.quantity_unit != v1::InstrumentQuantityUnit::Contract as i32)
            });
        }
        selected.state =
            exi_contract::catalog_scope_state(&selected.instruments, &selected.rejections) as i32;
        Ok(selected)
    }
    fn history_key_required(
        &self,
        call: &crate::venue::history_acquisition::PublicHistoryCall,
    ) -> bool {
        super::history::key_required(call)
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
        Box::pin(super::history::read(call, acquisition))
    }
    fn mark_price_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::MarkPriceHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(&super::historical::FundingHistory)
    }
    fn funding_history_request_weight(&self, _market: v1::MarketType, _page_size: usize) -> u32 {
        1
    }
    fn public_rate_pool(&self, url: &url::Url) -> Option<crate::rest_authority::PublicRatePool> {
        // https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Get-Funding-Rate-History
        (url.path() == "/fapi/v1/fundingRate").then_some(crate::rest_authority::PublicRatePool {
            name: "funding",
            requests: 500,
            window: Duration::from_secs(300),
        })
    }
    fn is_ip_ban(&self, status: reqwest::StatusCode) -> bool {
        status.as_u16() == 418
    }

    fn book_source(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<BookSourcePlan, PublicTopicError> {
        if instrument.market_type == v1::MarketType::Futures as i32
            && super::history::coin_symbol(&instrument.venue_symbol)
        {
            return Err(PublicTopicError::Unsupported);
        }
        live_book_source(instrument, BookSourceDepth::Seeded)
    }
    fn funding_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::FundingHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(&super::historical::FundingHistory)
    }
    fn declaration(&self) -> &'static VenueDeclaration {
        &super::declaration::DECLARATION
    }
    fn decoder(&self, _market: v1::MarketType) -> Box<dyn VenueFrameDecoder> {
        Box::<super::BinanceFrameDecoder>::default()
    }
    fn supplement(&self) -> Option<&dyn crate::venue::supplement_seam::SupplementVenue> {
        Some(self)
    }
    /// Binance's published Kline weight: 2 on spot, and by page size on USD-M
    /// futures.
    fn historical_request_weight(&self, market: v1::MarketType, page_size: usize) -> u32 {
        match (market, page_size) {
            (v1::MarketType::Futures, 0..=99) => 1,
            (v1::MarketType::Futures, 100..=499) => 2,
            (v1::MarketType::Futures, 500..=1000) => 5,
            (v1::MarketType::Futures, _) => 10,
            _ => self.declaration().historical_request_weight,
        }
    }
    fn rate_feedback_for_url(
        &self,
        market: v1::MarketType,
        url: &url::Url,
        headers: &reqwest::header::HeaderMap,
    ) -> Result<RateFeedback, HistoricalVenueError> {
        if url.host_str() == Some("dapi.binance.com") || url.path().starts_with("/dapi/") {
            // COIN-M reports a separate counter; it is not USD-M's current usage.
            return Ok(RateFeedback::default());
        }
        self.rate_feedback(market, headers)
    }
    fn rate_feedback(
        &self,
        market: v1::MarketType,
        headers: &reqwest::header::HeaderMap,
    ) -> Result<RateFeedback, HistoricalVenueError> {
        let observation =
            super::BinanceRateLimitObservation::from_headers(headers.iter().filter_map(
                |(name, value)| value.to_str().ok().map(|value| (name.as_str(), value)),
            ))
            .map_err(|_| {
                HistoricalVenueError::MalformedResponse("Binance rate-limit header is invalid")
            })?;
        Ok(observation.feedback(market))
    }
    fn decode_catalog(
        &self,
        market: v1::MarketType,
        bodies: &[&[u8]],
        observed_at: v1::Timestamp,
    ) -> Result<v1::CatalogSnapshot, CatalogDecodeError> {
        let mut snapshots = bodies.iter().map(|body| {
            super::decode_catalog(market, body, observed_at.clone())
                .map_err(CatalogDecodeError::native)
        });
        let mut snapshot = snapshots
            .next()
            .ok_or(CatalogDecodeError::InvalidPageSet)??;
        for other in snapshots {
            let other = other?;
            snapshot.instruments.extend(other.instruments);
            snapshot.rejections.extend(other.rejections);
        }
        snapshot.state =
            exi_contract::catalog_scope_state(&snapshot.instruments, &snapshot.rejections) as i32;
        Ok(snapshot)
    }
    fn next_catalog_cursor(
        &self,
        _market: v1::MarketType,
        _body: &[u8],
    ) -> Result<Option<String>, CatalogDecodeError> {
        Ok(None)
    }
    fn calendar_week_anchor(&self, _market: v1::MarketType) -> Option<CalendarWeekAnchor> {
        Some(CalendarWeekAnchor::Monday)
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
        let binance_route = native_route(route)?;
        let initial_topics = native_topics(&topics)?;
        let mut url = match binance_route {
            super::BinanceWsRoute::Spot => venue.endpoints().spot_public_ws.clone(),
            super::BinanceWsRoute::FuturesPublic => {
                let mut url = venue.endpoints().futures_public_ws.clone();
                url.set_path("/public/ws");
                url
            }
            super::BinanceWsRoute::FuturesMarket => {
                let mut url = venue.endpoints().futures_public_ws.clone();
                url.set_path("/market/ws");
                url
            }
        };
        if matches!(url.path(), "" | "/") {
            url.set_path("/ws");
        }
        let config = super::BinanceSessionConfig::new(
            url.to_string(),
            Vec::new(),
            initial_topics,
            PUBLIC_RECONNECT_FLOOR_MS,
            Duration::from_secs(binance_route.read_idle_timeout_seconds()),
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
        .map(|topic| Ok(topic.native::<super::BinanceWsTopic>()?.topic.clone()))
        .collect()
}

impl PublicSessionCommands for mpsc::Sender<super::BinanceSessionCommand> {
    fn subscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::BinanceSessionCommand::Subscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }
    fn unsubscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(super::BinanceSessionCommand::Unsubscribe {
            topics: native_topics(topics)?,
        })
        .map_err(command_error)
    }
    fn reconnect(&self) -> Result<(), PublicSessionError> {
        Err(PublicSessionError::BookRecoveryUnsupported {
            venue: v1::ExiVenue::Binance.as_str_name(),
        })
    }
}

impl crate::venue::adapter::Venue for Adapter {
    fn margin_terms(&self) -> Option<crate::venue::adapter::MarginTermsDeclaration> {
        Some(crate::venue::adapter::MarginTermsDeclaration {
            source: crate::venue::adapter::MarginTermsSource::AccountLeverageBrackets,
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
        _namespaces: crate::namespaces::Namespaces,
    ) -> Result<
        Box<dyn crate::venue::execution_seam::VenueExecution>,
        crate::venue::execution_seam::ExecutionBuildError,
    > {
        super::dispatch::execution(config, http, authority)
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
