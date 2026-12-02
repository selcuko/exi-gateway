//! Kraken's private-stream workers, one per market: the sessions they keep
//! alive, the frames they forward, and the backoff between sessions.

use super::authenticated::classify_failure;
use super::KrakenPrivateFrameDecoder;
use super::{
    KrakenExecutionCodec, KrakenPrivateLifecycleCodec, KrakenRestCall, KrakenRestClient,
    KrakenRestClientError, KRAKEN_FUTURES_PRIVATE_FEEDS, KRAKEN_PRIVATE_KEEPALIVE_INTERVAL,
    KRAKEN_SPOT_PRIVATE_CHANNELS,
};
use crate::rest_authority::{AuthenticatedTransportRequestKind, RestAuthority, RestOrigin};
use crate::venue::private_runner::PrivateRestScope;
use crate::venue::private_runner::{
    emit_frame, private_payload, supervise_sessions, PrivateSession, PrivateSocket, PrivateSource,
    PrivateSourceEvent, SessionEnd, PRIVATE_HANDSHAKE_TIMEOUT,
};
use crate::venue::private_seam::{
    PrivateConnector, PrivateConnectorError, PrivateDecodeError, PrivateDecoder,
};
use crate::{PrivateFrameOutcome, VenueConfig, VenueCredentials};
use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone)]
pub struct KrakenPrivateConnector {
    pub lifecycle: KrakenPrivateLifecycleCodec,
    pub client: KrakenRestClient,
    pub authority: RestAuthority,
}

struct KrakenSession {
    market: v1::MarketType,
    lifecycle: KrakenPrivateLifecycleCodec,
    client: KrakenRestClient,
    authority: RestAuthority,
    account: v1::AccountIdentity,
    client_id: String,
}

impl PrivateSession for KrakenSession {
    fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> impl Future<Output = (SessionEnd, bool)> + Send + 'a {
        run_kraken_session(self, generation, events, shutdown)
    }
}

type FrameClassifier = fn(&[u8]) -> Result<KrakenPrivateControl, ()>;

/// One market's private session: its own establish step and frame
/// classifier, then the same connected loop.
async fn run_kraken_session(
    session: &KrakenSession,
    generation: u64,
    events: &mpsc::Sender<PrivateSourceEvent>,
    shutdown: &mut watch::Receiver<bool>,
) -> (SessionEnd, bool) {
    let (source, ping_message, classify): (PrivateSource, &str, FrameClassifier) =
        match session.market {
            v1::MarketType::Spot => (
                SPOT_SOURCE,
                KrakenPrivateLifecycleCodec::spot_ping_message(),
                classify_kraken_spot_frame,
            ),
            _ => (
                FUTURES_SOURCE,
                KrakenPrivateLifecycleCodec::futures_ping_message(),
                classify_kraken_futures_frame,
            ),
        };
    let established = match session.market {
        v1::MarketType::Spot => establish_spot_session(session).await,
        _ => establish_futures_session(&session.lifecycle).await,
    };
    let (mut socket, queued) = match established {
        Ok(established) => established,
        Err(end) => return (end, false),
    };
    if events
        .send(PrivateSourceEvent::Ready { source, generation })
        .await
        .is_err()
    {
        return (SessionEnd::Shutdown, true);
    }
    for payload in queued {
        if emit_frame(events, source, generation, payload)
            .await
            .is_err()
        {
            return (SessionEnd::Shutdown, true);
        }
    }
    let mut keepalive = tokio::time::interval(KRAKEN_PRIVATE_KEEPALIVE_INTERVAL);
    keepalive.tick().await;
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    let _ = socket.close(None).await;
                    return (SessionEnd::Shutdown, true);
                }
            }
            _ = keepalive.tick() => {
                if socket.send(Message::text(ping_message.to_owned())).await.is_err() {
                    return (SessionEnd::Disconnected, true);
                }
            }
            message = socket.next() => {
                let payload = match private_payload(message, &mut socket).await {
                    Ok(Some(payload)) => payload,
                    Ok(None) => continue,
                    Err(()) => return (SessionEnd::Disconnected, true),
                };
                match classify(&payload) {
                    Ok(KrakenPrivateControl::Data) => {
                        if emit_frame(events, source, generation, payload).await.is_err() {
                            return (SessionEnd::Shutdown, true);
                        }
                    }
                    Ok(KrakenPrivateControl::Ignore | KrakenPrivateControl::Subscribed(_)) => {}
                    Err(()) => return (SessionEnd::Disconnected, true),
                }
            }
        }
    }
}

/// Spot: a REST websocket token, then one subscription per channel.
async fn establish_spot_session(
    session: &KrakenSession,
) -> Result<(PrivateSocket, Vec<Vec<u8>>), SessionEnd> {
    let KrakenSession {
        lifecycle,
        client,
        authority,
        account,
        client_id,
        ..
    } = session;
    let time_call = KrakenExecutionCodec::server_time().map_err(|_| SessionEnd::Disconnected)?;
    send_kraken_private(client, authority, client_id, account, &time_call).await?;
    let token_call =
        KrakenExecutionCodec::websocket_token().map_err(|_| SessionEnd::Disconnected)?;
    let token_body =
        send_kraken_private(client, authority, client_id, account, &token_call).await?;
    let token = KrakenPrivateLifecycleCodec::decode_spot_token(&token_body)
        .map_err(|_| SessionEnd::Disconnected)?;
    let (mut socket, _) = tokio_tungstenite::connect_async(lifecycle.spot_url().as_str())
        .await
        .map_err(|_| SessionEnd::Disconnected)?;
    for channel in KRAKEN_SPOT_PRIVATE_CHANNELS {
        let subscription = KrakenPrivateLifecycleCodec::spot_subscription(channel, &token)
            .map_err(|_| SessionEnd::Disconnected)?;
        socket
            .send(Message::text(subscription.expose_secret().to_owned()))
            .await
            .map_err(|_| SessionEnd::Disconnected)?;
    }
    let queued = wait_kraken_subscriptions(&mut socket, KRAKEN_SPOT_PRIVATE_CHANNELS, true)
        .await
        .map_err(|()| SessionEnd::Disconnected)?;
    Ok((socket, queued))
}

/// Futures: a signed challenge, then the signed feed subscriptions.
async fn establish_futures_session(
    lifecycle: &KrakenPrivateLifecycleCodec,
) -> Result<(PrivateSocket, Vec<Vec<u8>>), SessionEnd> {
    let (mut socket, _) = tokio_tungstenite::connect_async(lifecycle.futures_url().as_str())
        .await
        .map_err(|_| SessionEnd::Disconnected)?;
    let challenge_request = lifecycle
        .futures_challenge_request()
        .map_err(|_| SessionEnd::Disconnected)?;
    socket
        .send(Message::text(challenge_request.expose_secret().to_owned()))
        .await
        .map_err(|_| SessionEnd::Disconnected)?;
    let challenge = wait_kraken_futures_challenge(&mut socket).await?;
    let subscriptions = lifecycle
        .futures_subscriptions(&challenge)
        .map_err(|_| SessionEnd::Disconnected)?;
    for subscription in subscriptions {
        socket
            .send(Message::text(subscription.expose_secret().to_owned()))
            .await
            .map_err(|_| SessionEnd::Disconnected)?;
    }
    let queued = wait_kraken_subscriptions(&mut socket, KRAKEN_FUTURES_PRIVATE_FEEDS, false)
        .await
        .map_err(|()| SessionEnd::Disconnected)?;
    Ok((socket, queued))
}

async fn wait_kraken_futures_challenge(socket: &mut PrivateSocket) -> Result<String, SessionEnd> {
    tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
        loop {
            let payload = match private_payload(socket.next().await, socket)
                .await
                .map_err(|()| SessionEnd::Disconnected)?
            {
                Some(payload) => payload,
                None => continue,
            };
            if let Ok(challenge) = KrakenPrivateLifecycleCodec::decode_futures_challenge(&payload) {
                return Ok(challenge);
            }
            if classify_kraken_futures_frame(&payload).is_err() {
                return Err(kraken_futures_refusal(&payload));
            }
        }
    })
    .await
    .map_err(|_| SessionEnd::Disconnected)?
}

/// Kraken answers a refused challenge with an error event; its message is the
/// code Kraken's failure table classifies.
fn kraken_futures_refusal(payload: &[u8]) -> SessionEnd {
    let Ok(value) = serde_json::from_slice::<Value>(payload) else {
        return SessionEnd::Disconnected;
    };
    if value.get("event").and_then(Value::as_str) != Some("error") {
        return SessionEnd::Disconnected;
    }
    let message = value
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default();
    SessionEnd::from_venue_failure(
        classify_failure(0, message),
        !message.is_empty(),
        &format!("Kraken futures answered: {message}"),
    )
}

async fn wait_kraken_subscriptions(
    socket: &mut PrivateSocket,
    expected: &[&str],
    spot: bool,
) -> Result<Vec<Vec<u8>>, ()> {
    const MAX_QUEUED_FRAMES: usize = 1_024;
    const MAX_QUEUED_BYTES: usize = 8 * 1024 * 1024;
    tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
        let mut acknowledged = BTreeSet::new();
        let mut queued = Vec::new();
        let mut queued_bytes = 0_usize;
        loop {
            let payload = match private_payload(socket.next().await, socket).await? {
                Some(payload) => payload,
                None => continue,
            };
            let control = if spot {
                classify_kraken_spot_frame(&payload)?
            } else {
                classify_kraken_futures_frame(&payload)?
            };
            match control {
                KrakenPrivateControl::Subscribed(channel)
                    if expected.contains(&channel.as_str()) =>
                {
                    acknowledged.insert(channel);
                    if acknowledged.len() == expected.len() {
                        return Ok(queued);
                    }
                }
                KrakenPrivateControl::Data => {
                    queued_bytes = queued_bytes.checked_add(payload.len()).ok_or(())?;
                    if queued.len() >= MAX_QUEUED_FRAMES || queued_bytes > MAX_QUEUED_BYTES {
                        return Err(());
                    }
                    queued.push(payload);
                }
                KrakenPrivateControl::Ignore => {}
                KrakenPrivateControl::Subscribed(_) => return Err(()),
            }
        }
    })
    .await
    .map_err(|_| ())?
}

enum KrakenPrivateControl {
    Data,
    Subscribed(String),
    Ignore,
}

fn classify_kraken_spot_frame(payload: &[u8]) -> Result<KrakenPrivateControl, ()> {
    let value: Value = serde_json::from_slice(payload).map_err(|_| ())?;
    if value.get("channel").and_then(Value::as_str) == Some("heartbeat")
        || value.get("method").and_then(Value::as_str) == Some("pong")
    {
        return Ok(KrakenPrivateControl::Ignore);
    }
    if value.get("channel").and_then(Value::as_str).is_some() {
        return Ok(KrakenPrivateControl::Data);
    }
    if value.get("method").and_then(Value::as_str) == Some("subscribe") {
        let result = value.get("result").and_then(Value::as_object).ok_or(())?;
        if value.get("success").and_then(Value::as_bool) != Some(true) {
            return Err(());
        }
        let channel = result
            .get("channel")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or(())?;
        return Ok(KrakenPrivateControl::Subscribed(channel.to_owned()));
    }
    Err(())
}

fn classify_kraken_futures_frame(payload: &[u8]) -> Result<KrakenPrivateControl, ()> {
    let value: Value = serde_json::from_slice(payload).map_err(|_| ())?;
    if value.get("feed").and_then(Value::as_str).is_some() && value.get("event").is_none() {
        return Ok(KrakenPrivateControl::Data);
    }
    match value.get("event").and_then(Value::as_str) {
        Some("subscribed") => Ok(KrakenPrivateControl::Subscribed(
            value
                .get("feed")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or(())?
                .to_owned(),
        )),
        Some("pong" | "info" | "heartbeat" | "challenge") => Ok(KrakenPrivateControl::Ignore),
        _ => Err(()),
    }
}

async fn send_kraken_private(
    client: &KrakenRestClient,
    authority: &RestAuthority,
    client_id: &str,
    account: &v1::AccountIdentity,
    call: &KrakenRestCall,
) -> Result<Vec<u8>, SessionEnd> {
    let origin = RestOrigin::from_url(client.base_url(call.endpoint().market_type()))
        .map_err(|_| SessionEnd::Disconnected)?;
    let mut transport_permit = authority
        .acquire_recovery_transport(&origin, AuthenticatedTransportRequestKind::ReadOnly)
        .map_err(|_| SessionEnd::Disconnected)?;
    if transport_permit.is_probe() {
        tracing::info!(
            origin = transport_permit.origin().as_str(),
            "Kraken private-session upkeep holds the origin's recovery probe"
        );
    }
    let permit = authority
        .acquire_recovery_authenticated(
            client_id,
            call.work_class(),
            account,
            call.endpoint().market_type(),
            call.endpoint().counter_cost().max(1),
        )
        .map_err(|_| SessionEnd::Disconnected)?;
    let mut response = client.request(call).await;
    drop(permit);
    match &mut response {
        Ok(_) | Err(KrakenRestClientError::Api(_)) => {
            transport_permit
                .observe_decoded_reply()
                .map_err(|_| SessionEnd::Disconnected)?;
        }
        Err(KrakenRestClientError::Transport {
            phase, incident, ..
        }) => {
            *incident = Some(Box::new(
                transport_permit
                    .observe_failure(*phase)
                    .map_err(|_| SessionEnd::Disconnected)?,
            ));
        }
        Err(KrakenRestClientError::InvalidResponse)
        | Err(KrakenRestClientError::ResponseTooLarge) => {
            transport_permit
                .observe_failure(
                    crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
                )
                .map_err(|_| SessionEnd::Disconnected)?;
        }
        Err(KrakenRestClientError::Request(_)) => {}
    }
    response
        .map(|response| response.body)
        .map_err(|error| match error {
            KrakenRestClientError::Api(failure) => SessionEnd::from_venue_failure(
                failure.kind,
                failure.code.is_some(),
                &format!(
                    "Kraken answered HTTP {}{}: {}",
                    failure.http_status,
                    crate::venue::dispatch::venue_code_text(failure.code.as_ref()),
                    failure.message
                ),
            ),
            _ => SessionEnd::Disconnected,
        })
}

const SPOT_SOURCE: PrivateSource = PrivateSource {
    label: "KrakenSpot",
    wallet: v1::WalletKind::Spot,
    markets: &[v1::MarketType::Spot],
    rest_scopes: &[PrivateRestScope::Spot],
};

const FUTURES_SOURCE: PrivateSource = PrivateSource {
    label: "KrakenFutures",
    wallet: v1::WalletKind::Futures,
    markets: &[v1::MarketType::Futures],
    rest_scopes: &[PrivateRestScope::Futures],
};

pub fn private_connector(
    config: &VenueConfig,
    credentials: &VenueCredentials,
    http: reqwest::Client,
    authority: RestAuthority,
) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError> {
    let connector: Arc<dyn PrivateConnector> = {
        let futures_credentials = config
            .settings
            .require::<super::config::Settings>()
            .map_err(PrivateConnectorError::new)?
            .futures_credentials
            .as_ref()
            .ok_or(PrivateConnectorError::MissingCredentials("futures"))?;
        Arc::new(KrakenPrivateConnector {
            lifecycle: KrakenPrivateLifecycleCodec::new(config)
                .map_err(PrivateConnectorError::new)?,
            client: KrakenRestClient::new(
                http,
                config.endpoints(),
                credentials,
                futures_credentials,
            )
            .map_err(PrivateConnectorError::new)?,
            authority: authority.clone(),
        })
    };
    Ok(connector)
}

impl PrivateConnector for KrakenPrivateConnector {
    fn additional_event_kinds(
        &self,
        source: PrivateSource,
        namespace: Option<&str>,
    ) -> &'static [v1::AdditionalPrivateEventKind] {
        if source == SPOT_SOURCE && namespace.is_some() {
            &[v1::AdditionalPrivateEventKind::ConditionalOrder]
        } else if source == SPOT_SOURCE {
            &[
                v1::AdditionalPrivateEventKind::LedgerEntry,
                v1::AdditionalPrivateEventKind::ConditionalOrder,
            ]
        } else if source == FUTURES_SOURCE {
            &[v1::AdditionalPrivateEventKind::ConditionalOrder]
        } else {
            &[]
        }
    }
    fn sources(&self) -> &'static [PrivateSource] {
        &[SPOT_SOURCE, FUTURES_SOURCE]
    }
    fn decoder(&self, _account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder> {
        Box::new(Decoder(KrakenPrivateFrameDecoder::default()))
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
        for (source, market) in [
            (SPOT_SOURCE, v1::MarketType::Spot),
            (FUTURES_SOURCE, v1::MarketType::Futures),
        ] {
            if sources.contains(&source) {
                let session = KrakenSession {
                    market,
                    lifecycle: self.lifecycle.clone(),
                    client: self.client.clone(),
                    authority: self.authority.clone(),
                    account: account.clone(),
                    client_id: client_id.clone(),
                };
                workers.spawn(supervise_sessions(
                    source,
                    session,
                    events.clone(),
                    shutdown.clone(),
                ));
            }
        }
        workers
    }
}

struct Decoder(KrakenPrivateFrameDecoder);
impl PrivateDecoder for Decoder {
    fn input_cell(
        &self,
        source: PrivateSource,
        payload: &[u8],
    ) -> (Vec<v1::MarketType>, &'static str) {
        let document: serde_json::Value =
            serde_json::from_slice(payload).unwrap_or(serde_json::Value::Null);
        let kind = match document
            .get("channel")
            .or_else(|| document.get("feed"))
            .and_then(serde_json::Value::as_str)
        {
            Some("balances") => "balances",
            Some("balances_snapshot") => "balances_snapshot",
            Some("executions") => "executions",
            Some("fills") => "fills",
            Some("fills_snapshot") => "fills_snapshot",
            Some("open_orders_verbose") => "open_orders_verbose",
            Some("open_orders_verbose_snapshot") => "open_orders_verbose_snapshot",
            Some("open_positions") => "open_positions",
            _ => "unknown",
        };
        (source.markets.to_vec(), kind)
    }

    fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        source: PrivateSource,
        payload: &[u8],
        _authoritative_fill: Option<&v1::FillRecord>,
    ) -> Result<PrivateFrameOutcome, PrivateDecodeError> {
        if source == SPOT_SOURCE {
            self.0
                .decode_spot(scope, payload)
                .map_err(PrivateDecodeError::frame)
        } else if source == FUTURES_SOURCE {
            self.0
                .decode_futures(scope, payload)
                .map_err(PrivateDecodeError::frame)
        } else {
            Err(PrivateDecodeError::WrongSource)
        }
    }
    fn reset_connection(&mut self, source: PrivateSource) {
        if source == SPOT_SOURCE {
            self.0.reset_spot_connection();
        } else if source == FUTURES_SOURCE {
            self.0.reset_futures_connection();
        }
    }
}
