//! KuCoin's spot private-stream worker: the session it keeps alive, the
//! frames it forwards with the fill each one carries, and the backoff between
//! sessions. KuCoin futures has no private source.

use super::private_session::spot_private_session;
use super::{
    KucoinExecutionCodec, KucoinExecutionResponseDecoder, KucoinPrivateFrameDecoder,
    KucoinRestClient, KucoinRestClientError, KucoinSessionCommand, KucoinSessionError,
};
use crate::rest_authority::{AuthenticatedTransportRequestKind, RestAuthority, RestOrigin};
use crate::venue::private_runner::epoch_ms;
use crate::venue::private_runner::PrivateRestScope;
use crate::venue::private_runner::{
    session_proved_healthy, wait_for_reconnect, PrivateSource, PrivateSourceEvent,
};
use crate::venue::private_seam::{
    PrivateConnector, PrivateConnectorError, PrivateDecodeError, PrivateDecoder,
};
use crate::venue::public_session::{PublicSessionEvent, SessionFailure};
use crate::{PrivateFrameOutcome, VenueConfig, VenueCredentials};
use exi_contract::v1;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

#[derive(Clone)]
pub struct KucoinPrivateConnector {
    pub rest: KucoinRestClient,
    pub authority: RestAuthority,
    venue_account_id: String,
}

#[allow(clippy::too_many_arguments)]
pub async fn run_kucoin_worker(
    rest: KucoinRestClient,
    authority: RestAuthority,
    account: v1::AccountIdentity,
    venue_account_id: String,
    client_id: String,
    source: PrivateSource,
    events: mpsc::Sender<PrivateSourceEvent>,
    mut shutdown: watch::Receiver<bool>,
) {
    if source != SPOT_SOURCE && source != MARGIN_SOURCE {
        return;
    }
    let mut first_epoch = 1_u64;
    let mut failures = 0_u32;
    loop {
        if *shutdown.borrow() || events.is_closed() {
            return;
        }
        let config = match spot_private_session(
            rest.clone(),
            authority.clone(),
            format!("{client_id}:{}:{source:?}", account.account_uid),
            first_epoch,
        ) {
            Ok(config) => config,
            Err(_) => return,
        };
        let (command_sender, command_receiver) = mpsc::channel::<KucoinSessionCommand>(1);
        let (session_sender, mut session_events) = mpsc::channel(256);
        let session_started = Instant::now();
        let session =
            crate::venue_registry::kucoin::run_session(config, command_receiver, session_sender);
        tokio::pin!(session);
        let mut last_epoch = first_epoch;
        let mut ready_epoch = None;
        let mut connected = false;
        let restart = loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        if let Some(generation) = ready_epoch {
                            let _ = events.send(PrivateSourceEvent::ConnectionLost { source, generation }).await;
                        }
                        return;
                    }
                }
                result = &mut session => {
                    if let Some(generation) = ready_epoch {
                        let _ = events.send(PrivateSourceEvent::ConnectionLost { source, generation }).await;
                    }
                    if let Err(SessionFailure::Venue(KucoinSessionError::AuthenticationRefused(problem))) = result {
                        tracing::error!(
                            ?source,
                            detail = %problem.detail,
                            "venue refused the private credentials; the source stops retrying"
                        );
                        let _ = events
                            .send(PrivateSourceEvent::AuthenticationRefused { source, problem })
                            .await;
                        return;
                    }
                    if result.is_err() {
                        tracing::warn!(?source, "KuCoin private session exited");
                    }
                    break true;
                }
                event = session_events.recv() => {
                    let Some(event) = event else {
                        if let Some(generation) = ready_epoch {
                            let _ = events.send(PrivateSourceEvent::ConnectionLost { source, generation }).await;
                        }
                        break true;
                    };
                    match event {
                        PublicSessionEvent::Connected { connection_epoch, .. } => {
                            last_epoch = last_epoch.max(connection_epoch);
                        }
                        PublicSessionEvent::Ready { connection_epoch } => {
                            last_epoch = last_epoch.max(connection_epoch);
                            if ready_epoch != Some(connection_epoch) {
                                ready_epoch = Some(connection_epoch);
                                connected = true;
                                if events.send(PrivateSourceEvent::Ready {
                                    source,
                                    generation: connection_epoch,
                                }).await.is_err() {
                                    return;
                                }
                            }
                        }
                        PublicSessionEvent::Frame { connection_epoch, payload, .. } => {
                            last_epoch = last_epoch.max(connection_epoch);
                            if ready_epoch == Some(connection_epoch)
                                && emit_kucoin_frame(
                                    &rest,
                                    &authority,
                                    &account,
                                    &venue_account_id,
                                    &client_id,
                                    &events,
                                    source,
                                    connection_epoch,
                                    payload,
                                )
                                .await
                                .is_err()
                            {
                                let _ = events
                                    .send(PrivateSourceEvent::ConnectionLost {
                                        source,
                                        generation: connection_epoch,
                                    })
                                    .await;
                                break true;
                            }
                        }
                        PublicSessionEvent::ConnectionEnded { connection_epoch, .. } => {
                            last_epoch = last_epoch.max(connection_epoch);
                            if ready_epoch == Some(connection_epoch) {
                                ready_epoch = None;
                                if events.send(PrivateSourceEvent::ConnectionLost {
                                    source,
                                    generation: connection_epoch,
                                }).await.is_err() {
                                    return;
                                }
                            }
                        }
                        PublicSessionEvent::SubscriptionRefused { connection_epoch, .. }
                        | PublicSessionEvent::SubscriptionTimedOut { connection_epoch, .. }
                        | PublicSessionEvent::RateLimitedClose { connection_epoch, .. } => {
                            last_epoch = last_epoch.max(connection_epoch);
                            if ready_epoch == Some(connection_epoch) {
                                let _ = events.send(PrivateSourceEvent::ConnectionLost {
                                    source,
                                    generation: connection_epoch,
                                }).await;
                            }
                            break true;
                        }
                        PublicSessionEvent::SubscriptionAcknowledged { .. }
                        | PublicSessionEvent::SubscriptionAttributionUnavailable { .. }
                        | PublicSessionEvent::PingSent { .. }
                        | PublicSessionEvent::PongReceived { .. }
                        | PublicSessionEvent::ControlHandled { .. } => {}
                    }
                }
            }
        };
        drop(command_sender);
        let Some(next_epoch) = last_epoch.checked_add(1) else {
            return;
        };
        first_epoch = next_epoch;
        if !restart
            || wait_for_reconnect(
                &mut shutdown,
                &mut failures,
                session_proved_healthy(connected, session_started),
            )
            .await
        {
            return;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn emit_kucoin_frame(
    rest: &KucoinRestClient,
    authority: &RestAuthority,
    account: &v1::AccountIdentity,
    venue_account_id: &str,
    client_id: &str,
    events: &mpsc::Sender<PrivateSourceEvent>,
    source: PrivateSource,
    generation: u64,
    payload: Vec<u8>,
) -> Result<(), ()> {
    if source != SPOT_SOURCE && source != MARGIN_SOURCE {
        return Err(());
    }
    let frame: serde_json::Value =
        crate::venue::authenticated_from_slice(&payload).map_err(|_| ())?;
    if matches!(
        frame.get("topic").and_then(serde_json::Value::as_str),
        Some("/spotMarket/tradeOrdersV2" | "/spotMarket/advancedOrders")
    ) {
        let data = frame
            .get("data")
            .and_then(serde_json::Value::as_object)
            .ok_or(())?;
        if !super::private_stream::belongs_to_wallet(data, source.wallet as i32).map_err(|_| ())? {
            return Ok(());
        }
    }
    let decoder = KucoinPrivateFrameDecoder::new(venue_account_id.to_owned(), v1::MarketType::Spot);
    // A frame is forwarded even when its fill cannot be read: the core refuses
    // that match event alone and the source's correction reads the fill.
    let authoritative_fill = match decoder.fill_reference(&payload) {
        Ok(Some(reference)) => {
            match load_kucoin_private_fill(
                rest,
                authority,
                account,
                client_id,
                source.wallet,
                &reference,
            )
            .await
            {
                Ok(fill) => Some(Box::new(fill)),
                Err(()) => {
                    tracing::warn!(
                        order_id = %reference.exchange_order_id,
                        trade_id = %reference.trade_id,
                        "KuCoin fill read for a match event failed; the match waits for correction"
                    );
                    None
                }
            }
        }
        Ok(None) | Err(_) => None,
    };
    events
        .send(PrivateSourceEvent::Frame {
            source,
            generation,
            payload,
            authoritative_fill,
            received_at_ms: epoch_ms(),
        })
        .await
        .map_err(|_| ())
}

async fn load_kucoin_private_fill(
    rest: &KucoinRestClient,
    authority: &RestAuthority,
    account: &v1::AccountIdentity,
    client_id: &str,
    wallet: v1::WalletKind,
    reference: &crate::venue_registry::kucoin::KucoinPrivateFillReference,
) -> Result<v1::FillRecord, ()> {
    if reference.market_type != v1::MarketType::Spot {
        return Err(());
    }
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: wallet as i32,
    };
    let context = v1::ReadContext {
        namespace: None,
        whole_account: true,
        venue_fresh: None,
        context: None,
    };
    let client_order_id = match reference.client_order_id.clone() {
        Some(value) => value,
        None => {
            let query = v1::GetOrderRequest {
                context: Some(context.clone()),
                order: Some(v1::OrderSelector {
                    account_scope: Some(scope.clone()),
                    instrument: Some(reference.instrument.clone()),
                    order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                        reference.exchange_order_id.clone(),
                    )),
                }),
            };
            let plan = KucoinExecutionCodec::get_order(&query).map_err(|_| ())?;
            let body = send_kucoin_private(rest, authority, account, client_id, &plan).await?;
            let observed =
                KucoinExecutionResponseDecoder::decode_order_response(&query, &body, epoch_ms())
                    .map_err(|_| ())?;
            let observed = observed.order.ok_or(())?;
            if observed.exchange_order_id.as_deref() != Some(reference.exchange_order_id.as_str()) {
                return Err(());
            }
            observed.client_order_id.ok_or(())?
        }
    };
    let request = v1::GetFillsRequest {
        context: Some(context),
        account_scope: Some(scope),
        instrument: Some(reference.instrument.clone()),
        client_order_id: Some(client_order_id.clone()),
        exchange_order_id: Some(reference.exchange_order_id.clone()),
        start_time: None,
        limit: 1_000,

        end_time_exclusive: None,
    };
    let plan = KucoinExecutionCodec::get_fills(&request).map_err(|_| ())?;
    let body = send_kucoin_private(rest, authority, account, client_id, &plan).await?;
    let client_order_ids = BTreeMap::from([(reference.exchange_order_id.clone(), client_order_id)]);
    let page = KucoinExecutionResponseDecoder::decode_fills_page(
        &request,
        &client_order_ids,
        &BTreeMap::new(),
        &body,
    )
    .map_err(|_| ())?;
    let mut matches = page.batch.fills.into_iter().filter(|fill| {
        fill.trade_id == reference.trade_id
            && fill.exchange_order_id == reference.exchange_order_id
            && fill.instrument.as_ref() == Some(&reference.instrument)
    });
    let fill = matches.next().ok_or(())?;
    if matches.next().is_some() {
        return Err(());
    }
    Ok(fill)
}

async fn send_kucoin_private(
    rest: &KucoinRestClient,
    authority: &RestAuthority,
    account: &v1::AccountIdentity,
    client_id: &str,
    call: &crate::venue_registry::kucoin::KucoinRestCall,
) -> Result<Vec<u8>, ()> {
    let origin = RestOrigin::from_url(rest.base_url(call.market_type())).map_err(|_| ())?;
    // EXI's own private-session work: session upkeep and the fill read that
    // enriches a private frame. It shares the origin's one bounded probe lane;
    // a consumer's fills read keeps its own consumer path.
    let mut transport_permit = authority
        .acquire_recovery_transport(&origin, AuthenticatedTransportRequestKind::ReadOnly)
        .map_err(|_| ())?;
    if transport_permit.is_probe() {
        tracing::info!(
            origin = transport_permit.origin().as_str(),
            "KuCoin private-session work holds the origin's recovery probe"
        );
    }
    let permit = authority
        .acquire_recovery_authenticated(
            client_id,
            call.work_class(),
            account,
            call.market_type(),
            call.rate_weight(),
        )
        .map_err(|_| ())?;
    let mut response = rest.request(call).await;
    drop(permit);
    match &mut response {
        Ok(_) | Err(KucoinRestClientError::Api(_)) => {
            transport_permit.observe_decoded_reply().map_err(|_| ())?;
        }
        Err(KucoinRestClientError::Transport {
            phase, incident, ..
        }) => {
            *incident = Some(Box::new(
                transport_permit.observe_failure(*phase).map_err(|_| ())?,
            ));
        }
        Err(KucoinRestClientError::InvalidResponse)
        | Err(KucoinRestClientError::ResponseTooLarge) => {
            transport_permit
                .observe_failure(
                    crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
                )
                .map_err(|_| ())?;
        }
        Err(KucoinRestClientError::Request(_)) => {}
    }
    response.map(|response| response.body).map_err(|_| ())
}

const SPOT_SOURCE: PrivateSource = PrivateSource {
    label: "KucoinSpot",
    wallet: v1::WalletKind::Spot,
    markets: &[v1::MarketType::Spot],
    rest_scopes: &[PrivateRestScope::Spot],
};

const MARGIN_SOURCE: PrivateSource = PrivateSource {
    label: "KucoinMargin",
    wallet: v1::WalletKind::CrossMargin,
    markets: &[v1::MarketType::Spot],
    rest_scopes: &[PrivateRestScope::Spot],
};

pub fn private_connector(
    config: &VenueConfig,
    credentials: &VenueCredentials,
    http: reqwest::Client,
    authority: RestAuthority,
) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError> {
    let connector: Arc<dyn PrivateConnector> = {
        Arc::new(KucoinPrivateConnector {
            rest: KucoinRestClient::new(http, config.endpoints(), credentials)
                .map_err(PrivateConnectorError::new)?,
            authority: authority.clone(),
            venue_account_id: config
                .account
                .as_ref()
                .and_then(|account| account.venue_account_id.clone())
                .ok_or_else(|| {
                    PrivateConnectorError::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "KuCoin private stream requires its native account UID",
                    ))
                })?,
        })
    };
    Ok(connector)
}

impl PrivateConnector for KucoinPrivateConnector {
    fn additional_event_kinds(
        &self,
        source: PrivateSource,
        namespace: Option<&str>,
    ) -> &'static [v1::AdditionalPrivateEventKind] {
        // The stop channel states only a native ID, which proves no consumer ownership.
        if namespace.is_none() && (source == SPOT_SOURCE || source == MARGIN_SOURCE) {
            &[v1::AdditionalPrivateEventKind::ConditionalOrder]
        } else {
            &[]
        }
    }
    fn sources(&self) -> &'static [PrivateSource] {
        &[SPOT_SOURCE, MARGIN_SOURCE]
    }
    fn decoder(&self, _account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder> {
        Box::new(Decoder {
            spot: KucoinPrivateFrameDecoder::new(
                self.venue_account_id.clone(),
                v1::MarketType::Spot,
            ),
        })
    }
    fn spawn(
        &self,
        sources: &[PrivateSource],
        account: v1::AccountIdentity,
        client_id: String,
        events: mpsc::Sender<PrivateSourceEvent>,
        shutdown: watch::Receiver<bool>,
    ) -> JoinSet<()> {
        let mut workers = JoinSet::new();
        for source in sources
            .iter()
            .copied()
            .filter(|source| *source == SPOT_SOURCE || *source == MARGIN_SOURCE)
        {
            workers.spawn(run_kucoin_worker(
                self.rest.clone(),
                self.authority.clone(),
                account.clone(),
                self.venue_account_id.clone(),
                client_id.clone(),
                source,
                events.clone(),
                shutdown.clone(),
            ));
        }
        workers
    }
}

struct Decoder {
    spot: KucoinPrivateFrameDecoder,
}
impl PrivateDecoder for Decoder {
    fn input_cell(
        &self,
        source: PrivateSource,
        payload: &[u8],
    ) -> (Vec<v1::MarketType>, &'static str) {
        let document: serde_json::Value =
            serde_json::from_slice(payload).unwrap_or(serde_json::Value::Null);
        let kind = match document
            .get("topic")
            .and_then(serde_json::Value::as_str)
            .map(|topic| topic.split(':').next().unwrap_or(topic))
        {
            Some("/account/balance") => "/account/balance",
            Some("/margin/position") => "/margin/position",
            Some("/spotMarket/advancedOrders") => "/spotMarket/advancedOrders",
            Some("/spotMarket/tradeOrdersV2") => "/spotMarket/tradeOrdersV2",
            _ => "unknown",
        };
        (source.markets.to_vec(), kind)
    }

    fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        source: PrivateSource,
        payload: &[u8],
        authoritative_fill: Option<&v1::FillRecord>,
    ) -> Result<PrivateFrameOutcome, PrivateDecodeError> {
        if source != SPOT_SOURCE && source != MARGIN_SOURCE {
            return Err(PrivateDecodeError::WrongSource);
        }
        let decoder = &mut self.spot;
        match authoritative_fill {
            Some(fill) => decoder.decode_with_fill(scope, payload, fill),
            None => decoder.decode(scope, payload),
        }
        .map_err(PrivateDecodeError::frame)
    }
    fn reset_connection(&mut self, _source: PrivateSource) {}
}
