//! OKX's private-stream worker: the session it keeps alive, the frames it
//! forwards, and the backoff between sessions.

use super::authenticated::classify_failure;
use super::OkxPrivateFrameDecoder;
use super::{
    private_subscription_id, OkxPrivateControlFrame, OkxPrivateLifecycleCodec,
    OKX_PRIVATE_KEEPALIVE_INTERVAL,
};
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
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone)]
pub struct OkxPrivateConnector {
    venue_account_id: String,
    pub lifecycle: OkxPrivateLifecycleCodec,
    business: OkxPrivateLifecycleCodec,
}

impl PrivateSession for OkxPrivateLifecycleCodec {
    fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> impl Future<Output = (SessionEnd, bool)> + Send + 'a {
        run_okx_session(self, generation, events, shutdown)
    }
}

async fn run_okx_session(
    lifecycle: &OkxPrivateLifecycleCodec,
    generation: u64,
    events: &mpsc::Sender<PrivateSourceEvent>,
    shutdown: &mut watch::Receiver<bool>,
) -> (SessionEnd, bool) {
    let source = lifecycle.source();
    let (mut socket, _) = match tokio_tungstenite::connect_async(lifecycle.websocket_url().as_str())
        .await
    {
        Ok(socket) => socket,
        Err(_) => {
            tracing::warn!(source = ?source, generation, stage = "ws-connect", "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    tracing::debug!(source = ?source, generation, "private ws connected");
    let authentication = match lifecycle.authentication_message(epoch_ms()) {
        Ok(message) => message,
        Err(_) => {
            tracing::warn!(source = ?source, generation, stage = "auth-build", "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    let logged_in = if socket
        .send(Message::text(authentication.expose_secret().to_owned()))
        .await
        .is_err()
    {
        Err(SessionEnd::Disconnected)
    } else {
        wait_okx_login(&mut socket, source).await
    };
    let subscribed = match logged_in {
        Ok(()) => socket
            .send(Message::text(lifecycle.subscribe()))
            .await
            .map_err(|_| SessionEnd::Disconnected),
        Err(end) => Err(end),
    };
    if let Err(end) = subscribed {
        tracing::warn!(source = ?source, generation, stage = "auth-subscribe-handshake", "private session establish failed");
        return (end, false);
    }
    let queued = match wait_okx_subscriptions(&mut socket, lifecycle).await {
        Ok(queued) => queued,
        Err(()) => {
            tracing::warn!(source = ?source, generation, stage = "subscribe-handshake", "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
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
    let mut heartbeat = tokio::time::interval(OKX_PRIVATE_KEEPALIVE_INTERVAL);
    heartbeat.tick().await;
    let mut awaiting_pong = false;
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    let _ = socket.close(None).await;
                    return (SessionEnd::Shutdown, true);
                }
            }
            _ = heartbeat.tick() => {
                if awaiting_pong
                    || socket
                        .send(Message::text(OkxPrivateLifecycleCodec::ping_message().to_owned()))
                        .await
                        .is_err()
                {
                    return (SessionEnd::Disconnected, true);
                }
                awaiting_pong = true;
            }
            message = socket.next() => {
                let payload = match message {
                    Some(Ok(Message::Text(body))) => Some(body.as_bytes().to_vec()),
                    Some(Ok(Message::Binary(body))) => Some(body.to_vec()),
                    Some(Ok(Message::Ping(body))) => {
                        if socket.send(Message::Pong(body)).await.is_err() {
                            return (SessionEnd::Disconnected, true);
                        }
                        None
                    }
                    Some(Ok(Message::Pong(_))) => {
                        awaiting_pong = false;
                        None
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                        return (SessionEnd::Disconnected, true);
                    }
                    Some(Ok(_)) => None,
                };
                let Some(payload) = payload else {
                    continue;
                };
                match OkxPrivateLifecycleCodec::classify_control_frame(&payload) {
                    Ok(OkxPrivateControlFrame::Data) => {
                        if emit_frame(events, source, generation, payload).await.is_err() {
                            return (SessionEnd::Shutdown, true);
                        }
                    }
                    Ok(OkxPrivateControlFrame::Pong) => awaiting_pong = false,
                    Ok(OkxPrivateControlFrame::ConnectionCount { channel, .. })
                        if lifecycle.channels().contains(&channel.as_str()) => {}
                    Ok(control @ (OkxPrivateControlFrame::LoginRejected { .. }
                        | OkxPrivateControlFrame::SubscribeRejected { .. }
                        | OkxPrivateControlFrame::ConnectionCountRejected { .. }
                        | OkxPrivateControlFrame::Error { .. }))
                    => {
                        log_okx_control_failure(&control, "established-session", source);
                        return (SessionEnd::Disconnected, true);
                    }
                    Err(_) => return (SessionEnd::Disconnected, true),
                    Ok(_) => {}
                }
            }
        }
    }
}

async fn wait_okx_login(
    socket: &mut PrivateSocket,
    source: PrivateSource,
) -> Result<(), SessionEnd> {
    tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(body))) => {
                    let control = OkxPrivateLifecycleCodec::classify_control_frame(body.as_bytes())
                        .map_err(|_| SessionEnd::Disconnected)?;
                    match &control {
                        OkxPrivateControlFrame::LoginAccepted { .. } => return Ok(()),
                        OkxPrivateControlFrame::LoginRejected { code, message }
                        | OkxPrivateControlFrame::Error { code, message } => {
                            log_okx_control_failure(&control, "login", source);
                            return Err(SessionEnd::from_venue_failure(
                                classify_failure(0, code.as_deref()),
                                code.is_some(),
                                &format!(
                                    "OKX answered{}: {message}",
                                    crate::venue::dispatch::venue_code_text(code.as_ref())
                                ),
                            ));
                        }
                        OkxPrivateControlFrame::Pong => {}
                        _ => return Err(SessionEnd::Disconnected),
                    }
                }
                Some(Ok(Message::Ping(body))) => {
                    socket
                        .send(Message::Pong(body))
                        .await
                        .map_err(|_| SessionEnd::Disconnected)?;
                }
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

async fn wait_okx_subscriptions(
    socket: &mut PrivateSocket,
    lifecycle: &OkxPrivateLifecycleCodec,
) -> Result<Vec<Vec<u8>>, ()> {
    const MAX_QUEUED_FRAMES: usize = 1_024;
    const MAX_QUEUED_BYTES: usize = 8 * 1024 * 1024;
    tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
        let mut acknowledged = BTreeSet::new();
        let mut queued = Vec::new();
        let mut queued_bytes = 0_usize;
        loop {
            let payload = match socket.next().await {
                Some(Ok(Message::Text(body))) => Some(body.as_bytes().to_vec()),
                Some(Ok(Message::Binary(body))) => Some(body.to_vec()),
                Some(Ok(Message::Ping(body))) => {
                    socket.send(Message::Pong(body)).await.map_err(|_| ())?;
                    None
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return Err(()),
                Some(Ok(_)) => None,
            };
            let Some(payload) = payload else {
                continue;
            };
            match OkxPrivateLifecycleCodec::classify_control_frame(&payload).map_err(|_| ())? {
                OkxPrivateControlFrame::SubscribeAccepted {
                    channel,
                    instrument_type,
                } if lifecycle.channels().contains(&channel.as_str()) => {
                    let subscription_id =
                        private_subscription_id(&channel, instrument_type.as_deref()).ok_or(())?;
                    acknowledged.insert(subscription_id);
                    if acknowledged.len() == lifecycle.subscription_ids().len() {
                        return Ok(queued);
                    }
                }
                OkxPrivateControlFrame::Data => {
                    queued_bytes = queued_bytes.checked_add(payload.len()).ok_or(())?;
                    if queued.len() >= MAX_QUEUED_FRAMES || queued_bytes > MAX_QUEUED_BYTES {
                        return Err(());
                    }
                    queued.push(payload);
                }
                OkxPrivateControlFrame::Pong => {}
                OkxPrivateControlFrame::ConnectionCount { channel, .. }
                    if lifecycle.channels().contains(&channel.as_str()) => {}
                control @ (OkxPrivateControlFrame::LoginRejected { .. }
                | OkxPrivateControlFrame::SubscribeRejected { .. }
                | OkxPrivateControlFrame::ConnectionCountRejected { .. }
                | OkxPrivateControlFrame::Error { .. }) => {
                    log_okx_control_failure(&control, "subscription", lifecycle.source());
                    return Err(());
                }
                _ => return Err(()),
            }
        }
    })
    .await
    .map_err(|_| ())?
}

fn log_okx_control_failure(
    control: &OkxPrivateControlFrame,
    stage: &'static str,
    source: PrivateSource,
) {
    match control {
        OkxPrivateControlFrame::LoginRejected { code, message }
        | OkxPrivateControlFrame::Error { code, message } => {
            tracing::warn!(source = ?source, stage, code = ?code, reason = %message, "OKX private control rejected");
        }
        OkxPrivateControlFrame::SubscribeRejected {
            channel,
            code,
            message,
        } => {
            tracing::warn!(source = ?source, stage, channel = ?channel, code = ?code, reason = %message, "OKX private subscription rejected");
        }
        OkxPrivateControlFrame::ConnectionCountRejected { channel, count } => {
            tracing::warn!(source = ?source, stage, channel, count, "OKX private connection limit rejected");
        }
        _ => {}
    }
}

pub(super) const PRIVATE_SOURCE: PrivateSource = PrivateSource {
    label: "Okx",
    wallet: v1::WalletKind::Unified,
    markets: &[v1::MarketType::Spot, v1::MarketType::Futures],
    rest_scopes: &[PrivateRestScope::Spot, PrivateRestScope::Futures],
};

pub(super) const BUSINESS_SOURCE: PrivateSource = PrivateSource {
    label: "OkxBusiness",
    ..PRIVATE_SOURCE
};

pub fn private_connector(
    config: &VenueConfig,
    credentials: &VenueCredentials,
    _http: reqwest::Client,
    _authority: RestAuthority,
) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError> {
    let connector: Arc<dyn PrivateConnector> = Arc::new(OkxPrivateConnector {
        venue_account_id: config
            .account
            .as_ref()
            .and_then(|account| account.venue_account_id.clone())
            .ok_or_else(|| {
                PrivateConnectorError::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "OKX private stream requires its native account UID",
                ))
            })?,
        business: OkxPrivateLifecycleCodec::business(&config.endpoints(), credentials)
            .map_err(PrivateConnectorError::new)?,
        lifecycle: OkxPrivateLifecycleCodec::new(&config.endpoints(), credentials)
            .map_err(PrivateConnectorError::new)?,
    });
    Ok(connector)
}

impl PrivateConnector for OkxPrivateConnector {
    fn additional_event_kinds(
        &self,
        source: PrivateSource,
        _namespace: Option<&str>,
    ) -> &'static [v1::AdditionalPrivateEventKind] {
        if source == BUSINESS_SOURCE {
            &[v1::AdditionalPrivateEventKind::ConditionalOrder]
        } else {
            &[]
        }
    }
    fn sources(&self) -> &'static [PrivateSource] {
        &[PRIVATE_SOURCE, BUSINESS_SOURCE]
    }
    fn decoder(&self, _account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder> {
        Box::new(Decoder(OkxPrivateFrameDecoder::new(
            self.venue_account_id.clone(),
        )))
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
                events.clone(),
                shutdown.clone(),
            ));
        }
        if sources.contains(&BUSINESS_SOURCE) {
            workers.spawn(supervise_sessions(
                BUSINESS_SOURCE,
                self.business.clone(),
                events,
                shutdown,
            ));
        }
        workers
    }
}

struct Decoder(OkxPrivateFrameDecoder);
impl PrivateDecoder for Decoder {
    fn input_cell(
        &self,
        _source: PrivateSource,
        payload: &[u8],
    ) -> (Vec<v1::MarketType>, &'static str) {
        let document: serde_json::Value =
            serde_json::from_slice(payload).unwrap_or(serde_json::Value::Null);
        let kind = match document
            .pointer("/arg/channel")
            .and_then(serde_json::Value::as_str)
        {
            Some("account") => "account",
            Some("algo-advance") => "algo-advance",
            Some("orders") => "orders",
            Some("orders-algo") => "orders-algo",
            Some("positions") => "positions",
            _ => "unknown",
        };
        (
            match document
                .pointer("/arg/instType")
                .and_then(serde_json::Value::as_str)
            {
                Some("SPOT") => vec![v1::MarketType::Spot],
                Some("SWAP" | "FUTURES") => vec![v1::MarketType::Futures],
                _ => vec![v1::MarketType::Unspecified],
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
        if source != PRIVATE_SOURCE && source != BUSINESS_SOURCE {
            return Err(PrivateDecodeError::WrongSource);
        }
        self.0
            .decode(scope, payload)
            .map_err(PrivateDecodeError::frame)
    }
    fn reset_connection(&mut self, _source: PrivateSource) {}
}
