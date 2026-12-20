use std::collections::BTreeMap;
use std::sync::Arc;

use exi_contract::{v1, PublicFeedAdmission};
use tokio::sync::mpsc;

use crate::namespaces::Namespaces;
use crate::venue::adapter::Venue;
use crate::venue::declaration::VenueDeclaration;
use crate::venue::execution_seam::{ExecutionBuildError, VenueExecution};
use crate::venue::historical::{HistoricalVenueError, KlinePageRequest};
use crate::venue::private_seam::{PrivateConnector, PrivateConnectorError};
use crate::venue::public_seam::{
    command_error, BookSourceDepth, BookSourcePlan, CatalogDecodeError, PhysicalTopic,
    PublicSession, PublicSessionCommands, PublicSessionError, PublicTopicError, PublicVenue,
    PublicWsRoute,
};
use crate::venue::settings::{VenueSettings, VenueSettingsError};
use crate::venue::VenueFrameDecoder;
use crate::{RestAuthority, VenueConfig, VenueCredentials};

use super::session::{Command, Session, Topic};

pub struct Adapter;
pub static VENUE: Adapter = Adapter;

const SPOT_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Coinbase,
    market: v1::MarketType::Spot,
    label: "Coinbase(AdvancedTrade)",
};
const GLOBAL_ROUTE: PublicWsRoute = PublicWsRoute {
    venue: v1::ExiVenue::Coinbase,
    market: v1::MarketType::Futures,
    label: "Coinbase(GlobalDerivatives)",
};

impl PublicVenue for Adapter {
    fn separate_send_time(&self, event: &v1::NormalizedMarketEvent) -> bool {
        event.source_channel == Some(v1::SourceChannel::CoinbaseLevel2 as i32)
            && event.source_timestamps.len() > 1
            && matches!(
                event.payload.as_ref().and_then(|p| p.payload.as_ref()),
                Some(v1::normalized_event_payload::Payload::DepthDelta(_))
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
        Box::pin(super::public_history::read(call, acquisition))
    }

    fn declaration(&self) -> &'static VenueDeclaration {
        &super::declaration::DECLARATION
    }
    fn decoder(&self, _market: v1::MarketType) -> Box<dyn VenueFrameDecoder> {
        Box::new(super::public::Decoder::default())
    }
    fn supplement(&self) -> Option<&dyn crate::venue::supplement_seam::SupplementVenue> {
        None
    }

    fn book_source(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<BookSourcePlan, PublicTopicError> {
        let market = v1::MarketType::try_from(instrument.market_type)
            .map_err(|_| PublicTopicError::Unsupported)?;
        let metadata = super::catalog::by_canonical(market, &instrument.venue_symbol)
            .map_err(|_| PublicTopicError::CatalogPending { venue: "Coinbase" })?;
        if metadata.alias.is_some() {
            return Err(PublicTopicError::Unsupported);
        }
        Ok(BookSourcePlan {
            feeds: [v1::EventFamily::DepthSnapshot, v1::EventFamily::DepthDelta]
                .into_iter()
                .map(|family| v1::FeedKey {
                    instrument: Some(instrument.clone()),
                    family: family as i32,
                    parameters: Some(super::public::native_depth_parameters()),
                })
                .collect(),
            depth: BookSourceDepth::Complete,
        })
    }

    // Maintenance can leave only disabled products in a successful spot
    // response. Publish the venue's facts and check for reopening promptly.
    fn recheck_catalog(
        &self,
        market: v1::MarketType,
        snapshot: Option<&v1::CatalogSnapshot>,
    ) -> bool {
        market == v1::MarketType::Spot
            && !snapshot.is_some_and(super::catalog::has_trading_instrument)
    }

    fn decode_catalog(
        &self,
        market: v1::MarketType,
        bodies: &[&[u8]],
        observed_at: v1::Timestamp,
    ) -> Result<v1::CatalogSnapshot, CatalogDecodeError> {
        super::catalog::decode_catalog(market, bodies, observed_at)
            .map_err(CatalogDecodeError::native)
    }
    fn next_catalog_cursor(
        &self,
        market: v1::MarketType,
        body: &[u8],
    ) -> Result<Option<String>, CatalogDecodeError> {
        super::catalog::next_catalog_cursor(market, body).map_err(CatalogDecodeError::native)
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
    // No `mark_price_history` override: the gateway's mark-price history
    // serves only a subset of options, and every admitted perpetual answers an
    // empty list.
    // https://docs.cdp.coinbase.com/api-reference/market-data/public-get_mark_price_history
    fn funding_history(
        &self,
        market: v1::MarketType,
    ) -> Option<&dyn crate::venue::historical::FundingHistoryVenue> {
        (market == v1::MarketType::Futures).then_some(&super::historical::FUNDING_HISTORY)
    }

    fn topic(
        &self,
        admission: &PublicFeedAdmission,
        _feed: &v1::FeedKey,
    ) -> Result<PhysicalTopic, PublicTopicError> {
        let market = admission.market_type();
        let metadata = super::catalog::by_canonical(market, admission.venue_symbol())
            .map_err(|_| PublicTopicError::CatalogPending { venue: "Coinbase" })?;
        if metadata.alias.is_some() {
            return Err(PublicTopicError::Unsupported);
        }
        let channel = match (market, admission.family()) {
            (v1::MarketType::Spot, v1::EventFamily::Trade) => "market_trades".to_owned(),
            (v1::MarketType::Spot, v1::EventFamily::Bbo) => "level2".to_owned(),
            (v1::MarketType::Spot, v1::EventFamily::TickerStats) => "ticker".to_owned(),
            (
                v1::MarketType::Spot,
                v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot,
            ) => "level2".to_owned(),
            (v1::MarketType::Spot, v1::EventFamily::Kline) => "candles".to_owned(),
            (v1::MarketType::Futures, v1::EventFamily::Trade | v1::EventFamily::Liquidation) => {
                format!("trades.{}.100ms", metadata.native)
            }
            (
                v1::MarketType::Futures,
                v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot,
            ) => format!("book.{}.100ms", metadata.native),
            (
                v1::MarketType::Futures,
                v1::EventFamily::Bbo
                | v1::EventFamily::TickerStats
                | v1::EventFamily::MarkPrice
                | v1::EventFamily::IndexPrice
                | v1::EventFamily::FundingRate
                | v1::EventFamily::OpenInterest,
            ) => format!("ticker.{}.100ms", metadata.native),
            (v1::MarketType::Futures, v1::EventFamily::Kline) => format!(
                "chart.trades.{}.{}",
                metadata.native,
                admission
                    .transport_parameters()
                    .interval_token()
                    .ok_or(PublicTopicError::Unsupported)?
            ),
            _ => return Err(PublicTopicError::Unsupported),
        };
        let route = if market == v1::MarketType::Spot {
            SPOT_ROUTE
        } else {
            GLOBAL_ROUTE
        };
        let topic = Topic {
            native: metadata.native.clone(),
            channel,
        };
        Ok(PhysicalTopic::new(
            route,
            topic.subscription_id(market),
            topic,
        ))
    }

    fn session(
        &self,
        config: &VenueConfig,
        _authority: RestAuthority,
        _session_id: u64,
        route: PublicWsRoute,
        topics: Vec<PhysicalTopic>,
        first_epoch: u64,
    ) -> Result<PublicSession, PublicSessionError> {
        let endpoints = config.endpoints();
        let url = match route {
            SPOT_ROUTE => endpoints.spot_public_ws,
            GLOBAL_ROUTE => endpoints.futures_public_ws,
            _ => return Err(PublicSessionError::WrongRoute),
        };
        let topics = native_topics(&topics)?;
        let (sender, commands) = mpsc::channel(128);
        let (events, receiver) = mpsc::channel(256);
        Ok(PublicSession::new(
            sender,
            crate::venue::public_session::run_session(
                Session::new(route.market, url.to_string(), topics, first_epoch),
                commands,
                events,
            ),
            receiver,
        ))
    }
}

impl Venue for Adapter {
    fn margin_terms(&self) -> Option<crate::venue::adapter::MarginTermsDeclaration> {
        Some(crate::venue::adapter::MarginTermsDeclaration {
            source: crate::venue::adapter::MarginTermsSource::AccountStandardMarginFormula,
            method: super::margin_terms::margin_method(),
        })
    }

    fn standard_margin_formula(
        &self,
        instrument: &v1::InstrumentIdentity,
        observed_at: v1::Timestamp,
        source_endpoint: String,
    ) -> Result<v1::StandardMarginFormula, v1::Problem> {
        super::margin_terms::standard_margin_formula(instrument, observed_at, source_endpoint)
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
                super::execution::execution(
                    config,
                    reqwest::Client::new(),
                    authority,
                    Namespaces::default(),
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
        _config: Option<(&VenueConfig, RestAuthority)>,
    ) -> Result<
        Option<Box<dyn crate::venue::administration_seam::VenueAdministration>>,
        crate::venue::administration_seam::AdministrationBuildError,
    > {
        Ok(None)
    }
    fn settings(
        &self,
        _values: &BTreeMap<String, String>,
        _credentials: Option<&VenueCredentials>,
    ) -> Result<VenueSettings, VenueSettingsError> {
        Ok(VenueSettings::new(()))
    }
    fn credentials_ready(
        &self,
        credentials: Option<&VenueCredentials>,
        _settings: &VenueSettings,
    ) -> Result<bool, VenueSettingsError> {
        let Some(credentials) = credentials else {
            return Ok(false);
        };
        super::authentication::CdpSigner::new(credentials)
            .map_err(|_| VenueSettingsError::InvalidCredentialBundle)?;
        Ok(true)
    }
    fn execution(
        &self,
        config: &VenueConfig,
        http: reqwest::Client,
        authority: RestAuthority,
        namespaces: Namespaces,
    ) -> Result<Box<dyn VenueExecution>, ExecutionBuildError> {
        super::execution::execution(config, http, authority, namespaces)
            .map(|execution| Box::new(execution) as Box<dyn VenueExecution>)
    }
    fn private_connector(
        &self,
        config: &VenueConfig,
        credentials: &VenueCredentials,
        http: reqwest::Client,
        authority: RestAuthority,
        namespaces: Namespaces,
    ) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError> {
        super::private::private_connector(config, credentials, http, authority, namespaces)
    }
}

fn native_topics(topics: &[PhysicalTopic]) -> Result<Vec<Topic>, PublicSessionError> {
    topics
        .iter()
        .map(|topic| topic.native::<Topic>().cloned())
        .collect()
}

impl PublicSessionCommands for mpsc::Sender<Command> {
    fn subscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(Command::Subscribe(native_topics(topics)?))
            .map_err(command_error)
    }
    fn unsubscribe(&self, topics: &[PhysicalTopic]) -> Result<(), PublicSessionError> {
        self.try_send(Command::Unsubscribe(native_topics(topics)?))
            .map_err(command_error)
    }
    fn reconnect(&self) -> Result<(), PublicSessionError> {
        self.try_send(Command::Reconnect).map_err(command_error)
    }
}
