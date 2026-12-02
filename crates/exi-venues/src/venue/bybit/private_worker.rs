//! Bybit's private-stream worker: the session it keeps alive, the frames it
//! forwards, and the backoff between sessions.

use super::BybitPrivateFrameDecoder;
use super::{
    BybitApiFailure, BybitPrivateControlFrame, BybitPrivateLifecycleCodec,
    BYBIT_PRIVATE_KEEPALIVE_INTERVAL,
};
use crate::namespaces::Namespaces;
use crate::venue::private_runner::PrivateRestScope;
use crate::venue::private_runner::{
    emit_frame, epoch_ms, supervise_sessions, PrivateSession, PrivateSocket, PrivateSource,
    PrivateSourceEvent, SessionEnd, PRIVATE_HANDSHAKE_TIMEOUT,
};
use crate::venue::private_seam::{
    PrivateConnector, PrivateConnectorError, PrivateDecodeError, PrivateDecoder,
};
use crate::RestAuthority;
use crate::{PrivateFrameOutcome, VenueConfig, VenueCredentials};
use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone)]
pub struct BybitPrivateConnector {
    pub lifecycle: BybitPrivateLifecycleCodec,
    namespaces: Namespaces,
}

impl PrivateSession for BybitPrivateLifecycleCodec {
    fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> impl Future<Output = (SessionEnd, bool)> + Send + 'a {
        run_bybit_session(self, generation, events, shutdown)
    }
}

async fn run_bybit_session(
    lifecycle: &BybitPrivateLifecycleCodec,
    generation: u64,
    events: &mpsc::Sender<PrivateSourceEvent>,
    shutdown: &mut watch::Receiver<bool>,
) -> (SessionEnd, bool) {
    let (mut socket, _) = match tokio_tungstenite::connect_async(lifecycle.websocket_url().as_str())
        .await
    {
        Ok(socket) => socket,
        Err(_) => {
            tracing::warn!(source = ?PRIVATE_SOURCE, generation, stage = "ws-connect", "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    tracing::debug!(source = ?PRIVATE_SOURCE, generation, "private ws connected");
    let authentication = match lifecycle.authentication_message(epoch_ms()) {
        Ok(message) => message,
        Err(_) => {
            tracing::warn!(source = ?PRIVATE_SOURCE, generation, stage = "auth-build", "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    let established = async {
        socket
            .send(Message::text(authentication.expose_secret().to_owned()))
            .await
            .map_err(|_| SessionEnd::Disconnected)?;
        wait_bybit_control(&mut socket, true).await?;
        socket
            .send(Message::text(
                BybitPrivateLifecycleCodec::subscription_message(),
            ))
            .await
            .map_err(|_| SessionEnd::Disconnected)?;
        wait_bybit_control(&mut socket, false).await
    }
    .await;
    if let Err(end) = established {
        tracing::warn!(source = ?PRIVATE_SOURCE, generation, stage = "auth-subscribe-handshake", "private session establish failed");
        return (end, false);
    }
    if events
        .send(PrivateSourceEvent::Ready {
            source: PRIVATE_SOURCE,
            generation,
        })
        .await
        .is_err()
    {
        return (SessionEnd::Shutdown, true);
    }
    let mut heartbeat = tokio::time::interval(BYBIT_PRIVATE_KEEPALIVE_INTERVAL);
    heartbeat.tick().await;
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    let _ = socket.close(None).await;
                    return (SessionEnd::Shutdown, true);
                }
            }
            _ = heartbeat.tick() => {
                if socket.send(Message::text(BybitPrivateLifecycleCodec::ping_message().to_owned())).await.is_err() {
                    return (SessionEnd::Disconnected, true);
                }
            }
            message = socket.next() => {
                match message {
                    Some(Ok(Message::Text(body))) => {
                        match BybitPrivateLifecycleCodec::classify_control_frame(body.as_bytes()) {
                            Ok(BybitPrivateControlFrame::Data) => {
                                if emit_frame(events, PRIVATE_SOURCE, generation, body.as_bytes().to_vec()).await.is_err() {
                                    return (SessionEnd::Shutdown, true);
                                }
                            }
                            Ok(BybitPrivateControlFrame::AuthRejected { .. } | BybitPrivateControlFrame::SubscribeRejected { .. }) | Err(_) => {
                                return (SessionEnd::Disconnected, true);
                            }
                            Ok(_) => {}
                        }
                    }
                    Some(Ok(Message::Binary(body))) => {
                        if emit_frame(events, PRIVATE_SOURCE, generation, body.to_vec()).await.is_err() {
                            return (SessionEnd::Shutdown, true);
                        }
                    }
                    Some(Ok(Message::Ping(body))) => {
                        if socket.send(Message::Pong(body)).await.is_err() {
                            return (SessionEnd::Disconnected, true);
                        }
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return (SessionEnd::Disconnected, true),
                    Some(Ok(_)) => {}
                }
            }
        }
    }
}

async fn wait_bybit_control(
    socket: &mut PrivateSocket,
    authentication: bool,
) -> Result<(), SessionEnd> {
    tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(body))) => {
                    let control =
                        BybitPrivateLifecycleCodec::classify_control_frame(body.as_bytes())
                            .map_err(|_| SessionEnd::Disconnected)?;
                    match (authentication, control) {
                        (true, BybitPrivateControlFrame::AuthAccepted { .. })
                        | (false, BybitPrivateControlFrame::SubscribeAccepted) => return Ok(()),
                        (_, BybitPrivateControlFrame::AuthRejected { code, message }) => {
                            let failure = BybitApiFailure::classify(0, code, message.clone());
                            return Err(SessionEnd::from_venue_failure(
                                failure.kind,
                                code.is_some(),
                                &format!(
                                    "Bybit answered{}: {message}",
                                    crate::venue::dispatch::venue_code_text(code.as_ref())
                                ),
                            ));
                        }
                        (_, BybitPrivateControlFrame::SubscribeRejected { .. }) => {
                            return Err(SessionEnd::Disconnected)
                        }
                        _ => {}
                    }
                }
                Some(Ok(Message::Ping(body))) => socket
                    .send(Message::Pong(body))
                    .await
                    .map_err(|_| SessionEnd::Disconnected)?,
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                    return Err(SessionEnd::Disconnected)
                }
                Some(Ok(_)) => {}
            }
        }
    })
    .await
    .map_err(|_| SessionEnd::Disconnected)?
}

const PRIVATE_SOURCE: PrivateSource = PrivateSource {
    label: "Bybit",
    wallet: v1::WalletKind::Unified,
    markets: &[v1::MarketType::Spot, v1::MarketType::Futures],
    rest_scopes: &[PrivateRestScope::Spot, PrivateRestScope::Futures],
};

pub fn private_connector(
    config: &VenueConfig,
    credentials: &VenueCredentials,
    _http: reqwest::Client,
    _authority: RestAuthority,
    namespaces: Namespaces,
) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError> {
    let connector: Arc<dyn PrivateConnector> = Arc::new(BybitPrivateConnector {
        lifecycle: BybitPrivateLifecycleCodec::new(&config.endpoints(), credentials)
            .map_err(PrivateConnectorError::new)?,
        namespaces,
    });
    Ok(connector)
}

impl PrivateConnector for BybitPrivateConnector {
    fn additional_event_kinds(
        &self,
        source: PrivateSource,
        _namespace: Option<&str>,
    ) -> &'static [v1::AdditionalPrivateEventKind] {
        if source == PRIVATE_SOURCE {
            &[v1::AdditionalPrivateEventKind::ConditionalOrder]
        } else {
            &[]
        }
    }
    fn sources(&self) -> &'static [PrivateSource] {
        &[PRIVATE_SOURCE]
    }
    fn decoder(&self, _account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder> {
        Box::new(Decoder {
            namespaces: self.namespaces.clone(),
        })
    }
    fn spawn(
        &self,
        sources: &[PrivateSource],
        _account: v1::AccountIdentity,
        _client_id: String,
        events: mpsc::Sender<PrivateSourceEvent>,
        shutdown: watch::Receiver<bool>,
    ) -> JoinSet<()> {
        let mut workers = JoinSet::new();
        if sources.contains(&PRIVATE_SOURCE) {
            workers.spawn(supervise_sessions(
                PRIVATE_SOURCE,
                self.lifecycle.clone(),
                events,
                shutdown,
            ));
        }
        workers
    }
}

struct Decoder {
    namespaces: Namespaces,
}
impl PrivateDecoder for Decoder {
    fn input_cell(
        &self,
        _source: PrivateSource,
        payload: &[u8],
    ) -> (Vec<v1::MarketType>, &'static str) {
        let document: serde_json::Value =
            serde_json::from_slice(payload).unwrap_or(serde_json::Value::Null);
        let kind = match document
            .get("topic")
            .and_then(serde_json::Value::as_str)
            .map(|topic| topic.split('.').next().unwrap_or(topic))
        {
            Some("execution") => "execution",
            Some("order") => "order",
            Some("position") => "position",
            Some("wallet") => "wallet",
            _ => "unknown",
        };
        (
            {
                let mut markets = std::collections::BTreeSet::new();
                if let Some(rows) = document.get("data").and_then(serde_json::Value::as_array) {
                    for row in rows {
                        match row.get("category").and_then(serde_json::Value::as_str) {
                            Some("spot") => {
                                markets.insert(v1::MarketType::Spot as i32);
                            }
                            Some("linear") => {
                                markets.insert(v1::MarketType::Futures as i32);
                            }
                            _ => {}
                        }
                    }
                }
                if markets.is_empty() {
                    match document
                        .get("topic")
                        .and_then(serde_json::Value::as_str)
                        .and_then(|topic| topic.rsplit_once('.'))
                    {
                        Some((_, "spot")) => {
                            markets.insert(v1::MarketType::Spot as i32);
                        }
                        Some((_, "linear")) => {
                            markets.insert(v1::MarketType::Futures as i32);
                        }
                        _ => {
                            markets.insert(v1::MarketType::Unspecified as i32);
                        }
                    }
                }
                markets
                    .into_iter()
                    .map(|market| v1::MarketType::try_from(market).expect("known private market"))
                    .collect()
            },
            kind,
        )
    }

    fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        source: PrivateSource,
        payload: &[u8],
        _authoritative_fill: Option<&v1::FillRecord>,
    ) -> Result<PrivateFrameOutcome, PrivateDecodeError> {
        if source != PRIVATE_SOURCE {
            return Err(PrivateDecodeError::WrongSource);
        }
        BybitPrivateFrameDecoder::decode(scope, payload, &self.namespaces)
            .map_err(PrivateDecodeError::frame)
    }
    fn reset_connection(&mut self, _source: PrivateSource) {}
}
