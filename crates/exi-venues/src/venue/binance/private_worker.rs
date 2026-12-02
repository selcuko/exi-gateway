//! Binance's private-stream worker, one per session kind: the listen key it
//! creates and keeps alive, the session it drives, the frames it forwards,
//! and the backoff between sessions.

use super::BinancePrivateFrameDecoder;
use super::{
    BinanceApiFailure, BinancePrivateAuthAck, BinancePrivateLifecycleCodec,
    BinancePrivateSessionKind, BinanceRestClient, BinanceRestClientError, BinanceRestScope,
    BinanceScheduledRestClient, BinanceScheduledRestError,
};
use crate::rest_authority::RestAuthority;
use crate::venue::private_runner::PrivateRestScope;
use crate::venue::private_runner::{
    epoch_ms, forward_private_message, supervise_sessions, PrivateSession, PrivateSocket,
    PrivateSource, PrivateSourceEvent, SessionEnd, PRIVATE_HANDSHAKE_TIMEOUT,
};
use crate::venue::private_seam::{
    PrivateConnector, PrivateConnectorError, PrivateDecodeError, PrivateDecoder,
};
use crate::{PrivateFrameOutcome, VenueConfig, VenueCredentials};
use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message;

// Binance user-data listen keys expire 60 minutes after their last keepalive.
// Refresh at half the window so a single failed keepalive still leaves a full
// half-window of margin before the key would lapse.
const BINANCE_PRIVATE_LISTEN_KEY_EXPIRY: Duration = Duration::from_secs(60 * 60);

const BINANCE_PRIVATE_KEEPALIVE_INTERVAL: Duration =
    Duration::from_secs(BINANCE_PRIVATE_LISTEN_KEY_EXPIRY.as_secs() / 2);

// The user-data stream is quiet between account events but the venue pings it
// roughly every 3 minutes; a read gap well past that means the socket is dead.
// Mirrors the public stream's read-idle watchdog, which the private one lacked.
const BINANCE_PRIVATE_READ_IDLE_TIMEOUT: Duration = Duration::from_secs(6 * 60);

#[derive(Clone)]
pub struct BinancePrivateConnector {
    pub lifecycle: BinancePrivateLifecycleCodec,
    pub rest: BinanceRestClient,
    pub authority: RestAuthority,
}

struct BinanceSession {
    lifecycle: BinancePrivateLifecycleCodec,
    client: BinanceScheduledRestClient,
    account: v1::AccountIdentity,
    kind: BinancePrivateSessionKind,
}

impl PrivateSession for BinanceSession {
    fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> impl Future<Output = (SessionEnd, bool)> + Send + 'a {
        run_binance_session(
            &self.lifecycle,
            &self.client,
            &self.account,
            self.kind,
            generation,
            events,
            shutdown,
        )
    }
}

/// How a failed listen-key call ends the session: Binance's own authentication
/// refusal stops the source.
fn binance_rest_session_end(error: &BinanceScheduledRestError) -> SessionEnd {
    match error {
        BinanceScheduledRestError::Client(BinanceRestClientError::Api(context)) => {
            SessionEnd::from_venue_failure(
                context.failure.kind,
                context.failure.api_code.is_some(),
                &format!(
                    "Binance answered HTTP {}{}: {}",
                    context.failure.http_status,
                    crate::venue::dispatch::venue_code_text(context.failure.api_code.as_ref()),
                    context.failure.message
                ),
            )
        }
        _ => SessionEnd::Disconnected,
    }
}

// Coarse, credential-free category for a swallowed private REST failure.
fn binance_rest_reason(error: &BinanceScheduledRestError) -> &'static str {
    match error {
        BinanceScheduledRestError::Authority(_) => "rate-authority",
        BinanceScheduledRestError::Client(inner) => match inner {
            BinanceRestClientError::Request(_) => "request-build",
            BinanceRestClientError::Transport { .. } => "transport",
            BinanceRestClientError::Api(_) => "venue-api",
            BinanceRestClientError::InvalidResponse => "invalid-response",
            BinanceRestClientError::ResponseTooLarge => "response-too-large",
            BinanceRestClientError::SystemClock => "system-clock",
        },
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_binance_session(
    lifecycle: &BinancePrivateLifecycleCodec,
    client: &BinanceScheduledRestClient,
    account: &v1::AccountIdentity,
    kind: BinancePrivateSessionKind,
    generation: u64,
    events: &mpsc::Sender<PrivateSourceEvent>,
    shutdown: &mut watch::Receiver<bool>,
) -> (SessionEnd, bool) {
    let token = match BinancePrivateLifecycleCodec::create_call(kind) {
        Some(call) => match client.request(account, &call).await {
            Ok(response) => {
                match BinancePrivateLifecycleCodec::decode_session_token(kind, &response.body) {
                    Ok(token) => {
                        tracing::debug!(source = %kind_name(kind), generation, "private listen-key acquired");
                        token
                    }
                    Err(_) => {
                        tracing::warn!(source = %kind_name(kind), generation, stage = "listen-key-decode", "private session establish failed");
                        return (SessionEnd::Disconnected, false);
                    }
                }
            }
            Err(error) => {
                tracing::warn!(source = %kind_name(kind), generation, stage = "listen-key-create", reason = binance_rest_reason(&error), "private session establish failed");
                return (binance_rest_session_end(&error), false);
            }
        },
        None => None,
    };
    let url = match lifecycle.websocket_url(kind, token.as_ref()) {
        Ok(url) => url,
        Err(_) => {
            tracing::warn!(source = %kind_name(kind), generation, stage = "ws-url", "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    let (mut socket, _) = match tokio_tungstenite::connect_async(url.expose_secret()).await {
        Ok(socket) => socket,
        Err(_) => {
            tracing::warn!(source = %kind_name(kind), generation, stage = "ws-connect", "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    tracing::debug!(source = %kind_name(kind), generation, "private ws connected");
    let request_id = format!("exi-private-{}", kind_name(kind));
    let authentication = match lifecycle.authentication_message(
        kind,
        &request_id,
        epoch_ms(),
        token.as_ref(),
    ) {
        Ok(message) => message,
        Err(_) => {
            tracing::warn!(source = %kind_name(kind), generation, stage = "auth-build", "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    if let Some(authentication) = authentication {
        let answered = if socket
            .send(Message::text(authentication.expose_secret().to_owned()))
            .await
            .is_err()
        {
            Err(SessionEnd::Disconnected)
        } else {
            wait_binance_authentication(&mut socket, &request_id).await
        };
        if let Err(end) = answered {
            tracing::warn!(source = %kind_name(kind), generation, stage = "auth-handshake", "private session establish failed");
            return (end, false);
        }
    }
    if events
        .send(PrivateSourceEvent::Ready {
            source: private_source(kind),
            generation,
        })
        .await
        .is_err()
    {
        return (SessionEnd::Shutdown, true);
    }
    let mut keepalive = tokio::time::interval(BINANCE_PRIVATE_KEEPALIVE_INTERVAL);
    keepalive.tick().await;
    let idle = tokio::time::sleep(BINANCE_PRIVATE_READ_IDLE_TIMEOUT);
    tokio::pin!(idle);
    let end = loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    let _ = socket.close(None).await;
                    break SessionEnd::Shutdown;
                }
            }
            _ = keepalive.tick(), if token.is_some() => {
                let Some(call) = BinancePrivateLifecycleCodec::keepalive_call(kind) else {
                    continue;
                };
                if let Err(error) = client.request(account, &call).await {
                    tracing::warn!(source = %kind_name(kind), generation, stage = "keepalive", reason = binance_rest_reason(&error), "private session keepalive failed");
                    break binance_rest_session_end(&error);
                }
            }
            _ = &mut idle => {
                let _ = socket.close(None).await;
                break SessionEnd::Disconnected;
            }
            message = socket.next() => {
                idle.as_mut().reset(tokio::time::Instant::now() + BINANCE_PRIVATE_READ_IDLE_TIMEOUT);
                match forward_private_message(
                    message,
                    private_source(kind),
                    generation,
                    events,
                    &mut socket,
                ).await {
                    Ok(true) => {}
                    Ok(false) | Err(()) => break SessionEnd::Disconnected,
                }
            }
        }
    };
    if let Some(call) = token
        .as_ref()
        .and_then(|_| BinancePrivateLifecycleCodec::close_call(kind))
    {
        let _ = client.request(account, &call).await;
    }
    (end, true)
}

async fn wait_binance_authentication(
    socket: &mut PrivateSocket,
    request_id: &str,
) -> Result<(), SessionEnd> {
    tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
        loop {
            let ack = match socket.next().await {
                Some(Ok(Message::Text(body))) => {
                    BinancePrivateLifecycleCodec::classify_auth_ack(request_id, body.as_bytes())
                }
                Some(Ok(Message::Binary(body))) => {
                    BinancePrivateLifecycleCodec::classify_auth_ack(request_id, &body)
                }
                Some(Ok(Message::Ping(body))) => {
                    socket
                        .send(Message::Pong(body))
                        .await
                        .map_err(|_| SessionEnd::Disconnected)?;
                    continue;
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                    return Err(SessionEnd::Disconnected)
                }
                Some(Ok(_)) => continue,
            };
            match ack {
                BinancePrivateAuthAck::Accepted => return Ok(()),
                BinancePrivateAuthAck::Rejected {
                    status,
                    code,
                    message,
                } => {
                    let failure = BinanceApiFailure::classify(
                        status.unwrap_or_default(),
                        code,
                        message.clone(),
                        BinanceRestScope::Spot,
                    );
                    let status =
                        status.map_or_else(String::new, |status| format!(" status {status}"));
                    return Err(SessionEnd::from_venue_failure(
                        failure.kind,
                        code.is_some(),
                        &format!(
                            "Binance answered{status}{}: {message}",
                            crate::venue::dispatch::venue_code_text(code.as_ref())
                        ),
                    ));
                }
                BinancePrivateAuthAck::Data => {}
            }
        }
    })
    .await
    .map_err(|_| SessionEnd::Disconnected)?
}

const fn kind_name(kind: BinancePrivateSessionKind) -> &'static str {
    match kind {
        BinancePrivateSessionKind::SpotWsApi => "spot",
        BinancePrivateSessionKind::FuturesListenKey => "futures",
    }
}

const fn private_source(kind: BinancePrivateSessionKind) -> PrivateSource {
    let (label, wallet, markets, rest_scopes): (_, _, &'static [_], &'static [_]) = match kind {
        BinancePrivateSessionKind::SpotWsApi => (
            "Binance(SpotWsApi)",
            v1::WalletKind::Spot,
            &[v1::MarketType::Spot],
            &[PrivateRestScope::Spot],
        ),
        BinancePrivateSessionKind::FuturesListenKey => (
            "Binance(FuturesListenKey)",
            v1::WalletKind::Futures,
            &[v1::MarketType::Futures],
            &[PrivateRestScope::Futures],
        ),
    };
    PrivateSource {
        label,
        wallet,
        markets,
        rest_scopes,
    }
}

fn private_session_kind(source: PrivateSource) -> Option<BinancePrivateSessionKind> {
    [
        BinancePrivateSessionKind::SpotWsApi,
        BinancePrivateSessionKind::FuturesListenKey,
    ]
    .into_iter()
    .find(|kind| private_source(*kind) == source)
}

pub fn private_connector(
    config: &VenueConfig,
    credentials: &VenueCredentials,
    http: reqwest::Client,
    authority: RestAuthority,
) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError> {
    let connector: Arc<dyn PrivateConnector> = {
        let rest = BinanceRestClient::new(
            http,
            config.endpoints().clone(),
            credentials,
            config.http.spot_receive_window_ms,
        )
        .map_err(PrivateConnectorError::new)?;
        Arc::new(BinancePrivateConnector {
            lifecycle: BinancePrivateLifecycleCodec::new(config.endpoints().clone(), credentials),
            rest,
            authority: authority.clone(),
        })
    };
    Ok(connector)
}

impl PrivateConnector for BinancePrivateConnector {
    fn additional_event_kinds(
        &self,
        source: PrivateSource,
        _namespace: Option<&str>,
    ) -> &'static [v1::AdditionalPrivateEventKind] {
        if self.sources().contains(&source) {
            &[v1::AdditionalPrivateEventKind::ConditionalOrder]
        } else {
            &[]
        }
    }

    fn sources(&self) -> &'static [PrivateSource] {
        const SOURCES: &[PrivateSource] = &[
            private_source(BinancePrivateSessionKind::SpotWsApi),
            private_source(BinancePrivateSessionKind::FuturesListenKey),
        ];
        SOURCES
    }
    fn decoder(&self, _account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder> {
        Box::new(Decoder)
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
        for kind in sources
            .iter()
            .filter_map(|source| private_session_kind(*source))
        {
            let session = BinanceSession {
                lifecycle: self.lifecycle.clone(),
                // Private-session upkeep is EXI's own recovery work: it shares the origin's
                // one bounded probe lane with every other recovery loop.
                client: BinanceScheduledRestClient::recovery(
                    self.rest.clone(),
                    self.authority.clone(),
                    client_id.clone(),
                ),
                account: account.clone(),
                kind,
            };
            workers.spawn(supervise_sessions(
                private_source(kind),
                session,
                events.clone(),
                shutdown.clone(),
            ));
        }
        workers
    }
}

struct Decoder;
impl PrivateDecoder for Decoder {
    fn input_cell(
        &self,
        source: PrivateSource,
        payload: &[u8],
    ) -> (Vec<v1::MarketType>, &'static str) {
        let document: serde_json::Value =
            serde_json::from_slice(payload).unwrap_or(serde_json::Value::Null);
        let kind = match document
            .get("event")
            .unwrap_or(&document)
            .get("e")
            .and_then(serde_json::Value::as_str)
        {
            Some("ACCOUNT_CONFIG_UPDATE") => "ACCOUNT_CONFIG_UPDATE",
            Some("ACCOUNT_UPDATE") => "ACCOUNT_UPDATE",
            Some("ALGO_UPDATE") => "ALGO_UPDATE",
            Some("MARGIN_CALL") => "MARGIN_CALL",
            Some("ORDER_TRADE_UPDATE") => "ORDER_TRADE_UPDATE",
            Some("TRADE_LITE") => "TRADE_LITE",
            Some("balanceUpdate") => "balanceUpdate",
            Some("eventStreamTerminated") => "eventStreamTerminated",
            Some("executionReport") => "executionReport",
            Some("externalLockUpdate") => "externalLockUpdate",
            Some("listStatus") => "listStatus",
            Some("listenKeyExpired") => "listenKeyExpired",
            Some("outboundAccountPosition") => "outboundAccountPosition",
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
        let kind = private_session_kind(source).ok_or(PrivateDecodeError::WrongSource)?;
        BinancePrivateFrameDecoder::decode(kind, scope, payload).map_err(PrivateDecodeError::frame)
    }
    fn reset_connection(&mut self, _source: PrivateSource) {}
}
