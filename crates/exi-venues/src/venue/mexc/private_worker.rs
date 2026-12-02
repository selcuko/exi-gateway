//! MEXC's private-stream workers, spot and futures: the sessions they keep
//! alive, the frames they forward, and the backoff between sessions.
//!
//! Every establish failure records what MEXC itself answered — status, code and
//! message — because a credential-side refusal is indistinguishable from a
//! protocol defect once the answer is discarded.

use super::dispatch::send_mexc;
use super::{
    decode_catalog, MexcApiFailure, MexcEndpoint, MexcFuturesPrivateControlFrame,
    MexcFuturesPrivateLifecycleCodec, MexcHttpClient, MexcHttpClients, MexcHttpMethod,
    MexcRestCall, MexcRestClientError, MexcSpotPrivateControlFrame, MexcSpotPrivateLifecycleCodec,
    MexcSpotPrivateSessionToken, MEXC_FUTURES_PRIVATE_KEEPALIVE_INTERVAL,
    MEXC_SPOT_PRIVATE_KEEPALIVE_INTERVAL, MEXC_SPOT_PRIVATE_PING_INTERVAL,
};
use super::{MexcFuturesPrivateFrameDecoder, MexcSpotPrivateFrameDecoder};
use crate::rest_authority::{
    AuthenticatedTransportRequestKind, RestAuthority, RestAuthorityError, RestOrigin,
};
use crate::venue::dispatch::now_ms;
use crate::venue::language::CallScope;
use crate::venue::private_runner::PrivateRestScope;
use crate::venue::private_runner::{
    emit_frame, epoch_ms, supervise_sessions, PrivateSession, PrivateSocket, PrivateSource,
    PrivateSourceEvent, SessionEnd, PRIVATE_HANDSHAKE_TIMEOUT,
};
use crate::venue::private_seam::{
    PrivateConnector, PrivateConnectorError, PrivateDecodeError, PrivateDecoder,
};
use crate::{PrivateFrameOutcome, VenueConfig, VenueCredentials};
use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::future::Future;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message;

/// A private REST call that failed before a session token existed. The venue's
/// own answer is the diagnosis, so it is carried rather than collapsed.
#[derive(Debug, Error)]
enum MexcPrivateRestError {
    #[error(transparent)]
    Authority(#[from] RestAuthorityError),
    #[error(transparent)]
    Client(#[from] MexcRestClientError),
}

fn mexc_private_rest_reason(error: &MexcRestClientError) -> &'static str {
    match error {
        MexcRestClientError::Request(_) => "request-build",
        MexcRestClientError::RateLimit(_) => "local-rate-limit",
        MexcRestClientError::ClientBuild => "client-build",
        MexcRestClientError::Transport { .. } => "transport",
        MexcRestClientError::Api(_) => "venue-api",
        MexcRestClientError::InvalidResponse => "invalid-response",
        MexcRestClientError::ResponseTooLarge => "response-too-large",
        MexcRestClientError::SystemClock => "system-clock",
    }
}

/// Records a swallowed private REST failure with MEXC's own answer. A missing
/// credential, an unpermitted key and an IP restriction all arrive as a venue
/// status and code, and only those distinguish them.
fn log_mexc_private_rest_failure(
    source: PrivateSource,
    generation: u64,
    stage: &'static str,
    outcome: &'static str,
    error: &MexcPrivateRestError,
) {
    match error {
        MexcPrivateRestError::Authority(error) => tracing::warn!(
            source = ?source,
            generation,
            stage,
            reason = "rest-authority",
            detail = %error,
            "{}",
            outcome
        ),
        MexcPrivateRestError::Client(MexcRestClientError::Api(failure)) => tracing::warn!(
            source = ?source,
            generation,
            stage,
            reason = "venue-api",
            http_status = failure.http_status,
            api_code = ?failure.api_code,
            venue_message = %failure.message,
            kind = ?failure.kind,
            "{}",
            outcome
        ),
        MexcPrivateRestError::Client(MexcRestClientError::Transport {
            maybe_sent, phase, ..
        }) => tracing::warn!(
            source = ?source,
            generation,
            stage,
            reason = "transport",
            maybe_sent,
            phase = ?phase,
            "{}",
            outcome
        ),
        MexcPrivateRestError::Client(other) => tracing::warn!(
            source = ?source,
            generation,
            stage,
            reason = mexc_private_rest_reason(other),
            detail = %other,
            "{}",
            outcome
        ),
    }
}

/// How a failed listen-key call ends the session: MEXC's own authentication
/// refusal, such as 10072 "Api key info invalid", stops the source.
fn mexc_rest_session_end(error: &MexcPrivateRestError) -> SessionEnd {
    match error {
        MexcPrivateRestError::Client(MexcRestClientError::Api(failure)) => {
            SessionEnd::from_venue_failure(
                failure.kind,
                failure.api_code.is_some(),
                &format!(
                    "MEXC answered HTTP {}{}: {}",
                    failure.http_status,
                    crate::venue::dispatch::venue_code_text(failure.api_code.as_ref()),
                    failure.message
                ),
            )
        }
        _ => SessionEnd::Disconnected,
    }
}

/// How a MEXC futures private refusal ends the session. An answer that
/// carries a code, such as 402 "API key expired", is classified by MEXC's
/// futures failure table; an answer without a code keeps the reconnect
/// backoff.
fn mexc_futures_refusal(message: &str) -> SessionEnd {
    let answer = serde_json::from_str::<Value>(message).ok();
    let code = answer.as_ref().and_then(|value| {
        let code = value.get("code")?;
        code.as_i64()
            .or_else(|| code.as_str().and_then(|raw| raw.parse().ok()))
    });
    match code {
        Some(code) => {
            let failure = MexcApiFailure::classify(v1::MarketType::Futures, 0, Some(code), message);
            SessionEnd::from_venue_failure(
                failure.kind,
                true,
                &format!("MEXC futures answered code {code}: {}", failure.message),
            )
        }
        None => SessionEnd::Disconnected,
    }
}

/// MEXC answers a refused WebSocket handshake with an HTTP status, and the spot
/// listen key travels in the URL, so the status — never the error text, which
/// can carry the URL — is what gets recorded.
fn mexc_websocket_failure_detail(error: &tokio_tungstenite::tungstenite::Error) -> String {
    use tokio_tungstenite::tungstenite::Error as WsError;
    match error {
        WsError::ConnectionClosed => "connection-closed".to_owned(),
        WsError::AlreadyClosed => "already-closed".to_owned(),
        WsError::Io(_) => "io".to_owned(),
        WsError::Tls(_) => "tls".to_owned(),
        WsError::Capacity(_) => "capacity".to_owned(),
        WsError::Protocol(_) => "protocol".to_owned(),
        WsError::WriteBufferFull(_) => "write-buffer-full".to_owned(),
        WsError::Utf8(_) => "utf8".to_owned(),
        WsError::Url(_) => "url".to_owned(),
        WsError::Http(response) => format!("http {}", response.status().as_u16()),
        WsError::HttpFormat(_) => "http-format".to_owned(),
        WsError::AttackAttempt => "attack-attempt".to_owned(),
    }
}

/// MEXC names its answer channel; the phase is EXI's, so keep both.
fn mexc_futures_control_channel(frame: &MexcFuturesPrivateControlFrame) -> &'static str {
    match frame {
        MexcFuturesPrivateControlFrame::AuthenticationAccepted
        | MexcFuturesPrivateControlFrame::AuthenticationRejected { .. } => "rs.login",
        MexcFuturesPrivateControlFrame::FilterAccepted
        | MexcFuturesPrivateControlFrame::FilterRejected { .. } => "rs.personal.filter",
        MexcFuturesPrivateControlFrame::VenueError { .. } => "rs.error",
        MexcFuturesPrivateControlFrame::Pong => "pong",
        MexcFuturesPrivateControlFrame::Data => "push",
    }
}

#[derive(Clone)]
pub struct MexcPrivateConnector {
    pub spot_lifecycle: MexcSpotPrivateLifecycleCodec,
    pub futures_lifecycle: MexcFuturesPrivateLifecycleCodec,
    pub clients: MexcHttpClients,
    pub authority: RestAuthority,
}

struct MexcSpotSessionTask<'a> {
    lifecycle: &'a MexcSpotPrivateLifecycleCodec,
    client: &'a MexcHttpClient,
    authority: &'a RestAuthority,
    account: &'a v1::AccountIdentity,
    client_id: &'a str,
    generation: u64,
    events: &'a mpsc::Sender<PrivateSourceEvent>,
    shutdown: &'a mut watch::Receiver<bool>,
}

struct MexcFuturesSession {
    lifecycle: MexcFuturesPrivateLifecycleCodec,
    client: MexcHttpClient,
    authority: RestAuthority,
    account: v1::AccountIdentity,
    client_id: String,
}

struct MexcSpotSession {
    lifecycle: MexcSpotPrivateLifecycleCodec,
    client: MexcHttpClient,
    authority: RestAuthority,
    account: v1::AccountIdentity,
    client_id: String,
}

impl PrivateSession for MexcSpotSession {
    fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> impl Future<Output = (SessionEnd, bool)> + Send + 'a {
        run_mexc_spot_session(MexcSpotSessionTask {
            lifecycle: &self.lifecycle,
            client: &self.client,
            authority: &self.authority,
            account: &self.account,
            client_id: &self.client_id,
            generation,
            events,
            shutdown,
        })
    }
}

async fn run_mexc_spot_session(task: MexcSpotSessionTask<'_>) -> (SessionEnd, bool) {
    let MexcSpotSessionTask {
        lifecycle,
        client,
        authority,
        account,
        client_id,
        generation,
        events,
        shutdown,
    } = task;
    let create_call = match MexcSpotPrivateLifecycleCodec::create_call() {
        Ok(call) => call,
        Err(error) => {
            tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "listen-key-build", reason = %error, "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    let token = match send_mexc_private(client, authority, client_id, account, &create_call).await {
        Ok(body) => match MexcSpotPrivateLifecycleCodec::decode_session_token(&body) {
            Ok(token) => {
                tracing::debug!(source = ?SPOT_SOURCE, generation, "private listen-key acquired");
                token
            }
            Err(error) => {
                tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "listen-key-decode", reason = %error, "private session establish failed");
                return (SessionEnd::Disconnected, false);
            }
        },
        Err(error) => {
            log_mexc_private_rest_failure(
                SPOT_SOURCE,
                generation,
                "listen-key-create",
                "private session establish failed",
                &error,
            );
            return (mexc_rest_session_end(&error), false);
        }
    };
    let outcome = run_mexc_spot_connected_session(
        lifecycle, client, authority, account, client_id, generation, events, shutdown, &token,
    )
    .await;
    // MEXC documents DELETE /api/v3/userDataStream as the call that closes the
    // stream and invalidates the listenKey, and one UID may hold at most 60 live
    // keys. Closing on every outcome keeps a failed handshake from orphaning a
    // key that the next generation would count against that allowance.
    match MexcSpotPrivateLifecycleCodec::close_call(&token) {
        Ok(close_call) => {
            if let Err(error) =
                send_mexc_private(client, authority, client_id, account, &close_call).await
            {
                log_mexc_private_rest_failure(
                    SPOT_SOURCE,
                    generation,
                    "listen-key-close",
                    "private session listen key was not closed",
                    &error,
                );
            }
        }
        Err(error) => {
            tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "listen-key-close", reason = %error, "private session listen key was not closed");
        }
    }
    outcome
}

#[allow(clippy::too_many_arguments)]
async fn run_mexc_spot_connected_session(
    lifecycle: &MexcSpotPrivateLifecycleCodec,
    client: &MexcHttpClient,
    authority: &RestAuthority,
    account: &v1::AccountIdentity,
    client_id: &str,
    generation: u64,
    events: &mpsc::Sender<PrivateSourceEvent>,
    shutdown: &mut watch::Receiver<bool>,
    token: &MexcSpotPrivateSessionToken,
) -> (SessionEnd, bool) {
    let url = match lifecycle.websocket_url(token) {
        Ok(url) => url,
        Err(error) => {
            tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "ws-url", reason = %error, "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    let (mut socket, _) = match tokio_tungstenite::connect_async(url.expose_secret()).await {
        Ok(socket) => socket,
        Err(error) => {
            tracing::warn!(
                source = ?SPOT_SOURCE,
                generation,
                stage = "ws-connect",
                reason = "websocket-connect",
                detail = %mexc_websocket_failure_detail(&error),
                "private session establish failed"
            );
            return (SessionEnd::Disconnected, false);
        }
    };
    tracing::debug!(source = ?SPOT_SOURCE, generation, "private ws connected");
    if socket
        .send(Message::text(
            MexcSpotPrivateLifecycleCodec::subscription_message(),
        ))
        .await
        .is_err()
    {
        tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "subscribe-handshake", reason = "subscription-send-failed", "private session establish failed");
        return (SessionEnd::Disconnected, false);
    }
    if wait_mexc_spot_subscription(&mut socket, generation)
        .await
        .is_err()
    {
        return (SessionEnd::Disconnected, false);
    }
    if events
        .send(PrivateSourceEvent::Ready {
            source: SPOT_SOURCE,
            generation,
        })
        .await
        .is_err()
    {
        return (SessionEnd::Shutdown, true);
    }
    let mut keepalive = tokio::time::interval(MEXC_SPOT_PRIVATE_KEEPALIVE_INTERVAL);
    keepalive.tick().await;
    let mut heartbeat = tokio::time::interval(MEXC_SPOT_PRIVATE_PING_INTERVAL);
    heartbeat.tick().await;
    // A ping still unanswered at the next tick means the socket stopped
    // delivering; the session ends and reconnects.
    let mut awaiting_pong = false;
    let end = loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    let _ = socket.close(None).await;
                    break SessionEnd::Shutdown;
                }
            }
            _ = heartbeat.tick() => {
                if awaiting_pong {
                    tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "session", reason = "pong-not-received", "private session ended");
                    let _ = socket.close(None).await;
                    break SessionEnd::Disconnected;
                }
                if socket.send(Message::text(MexcSpotPrivateLifecycleCodec::ping_message().to_owned())).await.is_err() {
                    break SessionEnd::Disconnected;
                }
                awaiting_pong = true;
            }
            _ = keepalive.tick() => {
                let call = match MexcSpotPrivateLifecycleCodec::keepalive_call(token) {
                    Ok(call) => call,
                    Err(error) => {
                        tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "listen-key-keepalive", reason = %error, "private session listen key was not extended");
                        break SessionEnd::Disconnected;
                    }
                };
                if let Err(error) = send_mexc_private(client, authority, client_id, account, &call).await {
                    log_mexc_private_rest_failure(
                        SPOT_SOURCE,
                        generation,
                        "listen-key-keepalive",
                        "private session listen key was not extended",
                        &error,
                    );
                    break mexc_rest_session_end(&error);
                }
            }
            message = socket.next() => {
                match message {
                    Some(Ok(Message::Text(body))) => {
                        match MexcSpotPrivateLifecycleCodec::classify_control_frame(body.as_bytes()) {
                            Ok(MexcSpotPrivateControlFrame::NotControl) => {
                                // Private data comes only as protobuf; a new session re-reads the account.
                                tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "session", reason = "unexpected-text-frame", "private session ended");
                                break SessionEnd::Disconnected;
                            }
                            Ok(MexcSpotPrivateControlFrame::SubscriptionRejected { code, message }) => {
                                tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "session", reason = "subscription-rejected", api_code = ?code, venue_message = %message, "private session ended");
                                break SessionEnd::Disconnected;
                            }
                            Err(error) => {
                                tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "session", reason = "undecodable-control-frame", detail = %error, "private session ended");
                                break SessionEnd::Disconnected;
                            }
                            Ok(MexcSpotPrivateControlFrame::Pong) => awaiting_pong = false,
                            Ok(MexcSpotPrivateControlFrame::SubscriptionAccepted { .. }) => {}
                        }
                    }
                    Some(Ok(Message::Binary(body))) => {
                        if emit_frame(events, SPOT_SOURCE, generation, body.to_vec()).await.is_err() {
                            break SessionEnd::Shutdown;
                        }
                    }
                    Some(Ok(Message::Ping(body))) => {
                        if socket.send(Message::Pong(body)).await.is_err() {
                            break SessionEnd::Disconnected;
                        }
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break SessionEnd::Disconnected,
                    Some(Ok(_)) => {}
                }
            }
        }
    };
    (end, true)
}

async fn wait_mexc_spot_subscription(
    socket: &mut PrivateSocket,
    generation: u64,
) -> Result<(), ()> {
    let outcome = tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(body))) => {
                    let control = match MexcSpotPrivateLifecycleCodec::classify_control_frame(
                        body.as_bytes(),
                    ) {
                        Ok(control) => control,
                        Err(error) => {
                            tracing::warn!(
                                source = ?SPOT_SOURCE,
                                generation,
                                stage = "subscribe-handshake",
                                reason = "undecodable-answer",
                                detail = %error,
                                "private session establish failed"
                            );
                            return Err(());
                        }
                    };
                    match control {
                        MexcSpotPrivateControlFrame::SubscriptionAccepted { acknowledgement } => {
                            tracing::debug!(source = ?SPOT_SOURCE, generation, venue_acknowledgement = %acknowledgement, "private subscription acknowledged");
                            return Ok(());
                        }
                        MexcSpotPrivateControlFrame::SubscriptionRejected { code, message } => {
                            tracing::warn!(
                                source = ?SPOT_SOURCE,
                                generation,
                                stage = "subscribe-handshake",
                                reason = "venue-rejected",
                                api_code = ?code,
                                venue_message = %message,
                                "private session establish failed"
                            );
                            return Err(());
                        }
                        _ => {}
                    }
                }
                Some(Ok(Message::Ping(body))) => {
                    if socket.send(Message::Pong(body)).await.is_err() {
                        tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "subscribe-handshake", reason = "websocket-send-failed", "private session establish failed");
                        return Err(());
                    }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                    tracing::warn!(source = ?SPOT_SOURCE, generation, stage = "subscribe-handshake", reason = "socket-closed-before-answer", "private session establish failed");
                    return Err(());
                }
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    match outcome {
        Ok(result) => result,
        Err(_) => {
            tracing::warn!(
                source = ?SPOT_SOURCE,
                generation,
                stage = "subscribe-handshake",
                reason = "no-answer-within-handshake-timeout",
                timeout_ms = u64::try_from(PRIVATE_HANDSHAKE_TIMEOUT.as_millis()).unwrap_or(u64::MAX),
                "private session establish failed"
            );
            Err(())
        }
    }
}

struct MexcFuturesSessionTask<'a> {
    lifecycle: &'a MexcFuturesPrivateLifecycleCodec,
    client: &'a MexcHttpClient,
    authority: &'a RestAuthority,
    account: &'a v1::AccountIdentity,
    client_id: &'a str,
    generation: u64,
    events: &'a mpsc::Sender<PrivateSourceEvent>,
    shutdown: &'a mut watch::Receiver<bool>,
}

impl PrivateSession for MexcFuturesSession {
    fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> impl Future<Output = (SessionEnd, bool)> + Send + 'a {
        run_mexc_futures_session(MexcFuturesSessionTask {
            lifecycle: &self.lifecycle,
            client: &self.client,
            authority: &self.authority,
            account: &self.account,
            client_id: &self.client_id,
            generation,
            events,
            shutdown,
        })
    }
}

/// Read the futures catalog before the first frame, because a frame names the
/// venue's symbol and EXI reports base units: a contract whose size no catalog
/// read has stated cannot be decoded, and the frames that arrive first after a
/// restart are exactly those. A failure leaves the session to run as it did
/// before this read existed; the frames it cannot name are reported.
async fn read_futures_contract_sizes(
    client: &MexcHttpClient,
    authority: &RestAuthority,
    account: &v1::AccountIdentity,
    client_id: &str,
) {
    let call = match MexcRestCall::new(
        MexcEndpoint::FuturesContractDetail,
        MexcHttpMethod::Get,
        Vec::<(String, String)>::new(),
        None,
    ) {
        Ok(call) => call,
        Err(error) => {
            tracing::warn!(source = ?FUTURES_SOURCE, reason = %error, "futures contract sizes unread");
            return;
        }
    };
    let deadline = tokio::time::Instant::now() + PRIVATE_HANDSHAKE_TIMEOUT;
    let body = match send_mexc(
        client,
        authority,
        CallScope::new(client_id, Some(deadline)),
        account,
        &call,
        None,
    )
    .await
    {
        Ok(body) => body,
        Err(failure) => {
            tracing::warn!(
                source = ?FUTURES_SOURCE,
                reason = %mexc_dispatch_failure_detail(&failure.failure),
                "futures contract sizes unread"
            );
            return;
        }
    };
    let Ok(observed_ms) = now_ms(None) else {
        return;
    };
    // The catalog states when EXI received it, not when it produced it.
    let observed_at = v1::Timestamp {
        epoch_value: observed_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    };
    if let Err(error) = decode_catalog(v1::MarketType::Futures, &body, observed_at) {
        tracing::warn!(source = ?FUTURES_SOURCE, reason = %error, "futures contract sizes unread");
    }
}

async fn run_mexc_futures_session(task: MexcFuturesSessionTask<'_>) -> (SessionEnd, bool) {
    let MexcFuturesSessionTask {
        lifecycle,
        client,
        authority,
        account,
        client_id,
        generation,
        events,
        shutdown,
    } = task;
    read_futures_contract_sizes(client, authority, account, client_id).await;
    let (mut socket, _) =
        match tokio_tungstenite::connect_async(lifecycle.websocket_url().as_str()).await {
            Ok(socket) => socket,
            Err(error) => {
                tracing::warn!(
                    source = ?FUTURES_SOURCE,
                    generation,
                    stage = "ws-connect",
                    reason = "websocket-connect",
                    detail = %mexc_websocket_failure_detail(&error),
                    "private session establish failed"
                );
                return (SessionEnd::Disconnected, false);
            }
        };
    tracing::debug!(source = ?FUTURES_SOURCE, generation, "private ws connected");
    let login = match lifecycle.login_message(epoch_ms()) {
        Ok(message) => message,
        Err(error) => {
            tracing::warn!(source = ?FUTURES_SOURCE, generation, stage = "login-build", reason = %error, "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    if socket
        .send(Message::text(login.expose_secret().to_owned()))
        .await
        .is_err()
    {
        tracing::warn!(source = ?FUTURES_SOURCE, generation, stage = "login-handshake", reason = "login-send-failed", "private session establish failed");
        return (SessionEnd::Disconnected, false);
    }
    if let Err(end) = wait_mexc_futures_control(&mut socket, true, generation).await {
        return (end, false);
    }
    let filters = match MexcFuturesPrivateLifecycleCodec::filter_message(&[]) {
        Ok(message) => message,
        Err(error) => {
            tracing::warn!(source = ?FUTURES_SOURCE, generation, stage = "filter-build", reason = %error, "private session establish failed");
            return (SessionEnd::Disconnected, false);
        }
    };
    if socket.send(Message::text(filters)).await.is_err() {
        tracing::warn!(source = ?FUTURES_SOURCE, generation, stage = "filter-handshake", reason = "filter-send-failed", "private session establish failed");
        return (SessionEnd::Disconnected, false);
    }
    if let Err(end) = wait_mexc_futures_control(&mut socket, false, generation).await {
        return (end, false);
    }
    // Ready only after the filter subscription is accepted, so resync never starts against an unsubscribed session.
    if events
        .send(PrivateSourceEvent::Ready {
            source: FUTURES_SOURCE,
            generation,
        })
        .await
        .is_err()
    {
        return (SessionEnd::Shutdown, true);
    }
    let mut heartbeat = tokio::time::interval(MEXC_FUTURES_PRIVATE_KEEPALIVE_INTERVAL);
    heartbeat.tick().await;
    // A ping still unanswered at the next tick means the socket stopped
    // delivering; the session ends and reconnects.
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
                if awaiting_pong {
                    tracing::warn!(source = ?FUTURES_SOURCE, generation, stage = "session", reason = "pong-not-received", "private session ended");
                    let _ = socket.close(None).await;
                    return (SessionEnd::Disconnected, true);
                }
                if socket.send(Message::text(MexcFuturesPrivateLifecycleCodec::ping_message().to_owned())).await.is_err() {
                    return (SessionEnd::Disconnected, true);
                }
                awaiting_pong = true;
            }
            message = socket.next() => {
                match message {
                    Some(Ok(Message::Text(body))) => {
                        match MexcFuturesPrivateLifecycleCodec::classify_control_frame(body.as_bytes()) {
                            Ok(MexcFuturesPrivateControlFrame::Data) => {
                                if emit_frame(events, FUTURES_SOURCE, generation, body.as_bytes().to_vec()).await.is_err() {
                                    return (SessionEnd::Shutdown, true);
                                }
                            }
                            Ok(MexcFuturesPrivateControlFrame::Pong) => awaiting_pong = false,
                            Ok(MexcFuturesPrivateControlFrame::AuthenticationRejected { message } | MexcFuturesPrivateControlFrame::FilterRejected { message } | MexcFuturesPrivateControlFrame::VenueError { message }) => {
                                tracing::warn!(
                                    source = ?FUTURES_SOURCE,
                                    generation,
                                    stage = "session",
                                    reason = "venue-rejected",
                                    venue_message = %message,
                                    "private session ended"
                                );
                                return (mexc_futures_refusal(&message), true);
                            }
                            Err(error) => {
                                tracing::warn!(
                                    source = ?FUTURES_SOURCE,
                                    generation,
                                    stage = "session",
                                    reason = "undecodable-control-frame",
                                    detail = %error,
                                    "private session ended"
                                );
                                return (SessionEnd::Disconnected, true);
                            }
                            Ok(_) => {}
                        }
                    }
                    Some(Ok(Message::Binary(body))) => {
                        if emit_frame(events, FUTURES_SOURCE, generation, body.to_vec()).await.is_err() {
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

async fn wait_mexc_futures_control(
    socket: &mut PrivateSocket,
    authentication: bool,
    generation: u64,
) -> Result<(), SessionEnd> {
    let stage = if authentication {
        "login-handshake"
    } else {
        "filter-handshake"
    };
    let outcome = tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(body))) => {
                    let control = match MexcFuturesPrivateLifecycleCodec::classify_control_frame(
                        body.as_bytes(),
                    ) {
                        Ok(control) => control,
                        Err(error) => {
                            tracing::warn!(
                                source = ?FUTURES_SOURCE,
                                generation,
                                stage,
                                reason = "undecodable-answer",
                                detail = %error,
                                "private session establish failed"
                            );
                            return Err(SessionEnd::Disconnected);
                        }
                    };
                    match (authentication, &control) {
                        (true, MexcFuturesPrivateControlFrame::AuthenticationAccepted)
                        | (false, MexcFuturesPrivateControlFrame::FilterAccepted) => return Ok(()),
                        (
                            _,
                            MexcFuturesPrivateControlFrame::AuthenticationRejected { message }
                            | MexcFuturesPrivateControlFrame::FilterRejected { message }
                            | MexcFuturesPrivateControlFrame::VenueError { message },
                        ) => {
                            tracing::warn!(
                                source = ?FUTURES_SOURCE,
                                generation,
                                stage,
                                reason = "venue-rejected",
                                venue_channel = %mexc_futures_control_channel(&control),
                                venue_message = %message,
                                "private session establish failed"
                            );
                            return Err(mexc_futures_refusal(message));
                        }
                        _ => {}
                    }
                }
                Some(Ok(Message::Ping(body))) => {
                    if socket.send(Message::Pong(body)).await.is_err() {
                        tracing::warn!(source = ?FUTURES_SOURCE, generation, stage, reason = "websocket-send-failed", "private session establish failed");
                        return Err(SessionEnd::Disconnected);
                    }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                    tracing::warn!(source = ?FUTURES_SOURCE, generation, stage, reason = "socket-closed-before-answer", "private session establish failed");
                    return Err(SessionEnd::Disconnected);
                }
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    match outcome {
        Ok(result) => result,
        Err(_) => {
            tracing::warn!(
                source = ?FUTURES_SOURCE,
                generation,
                stage,
                reason = "no-answer-within-handshake-timeout",
                timeout_ms = u64::try_from(PRIVATE_HANDSHAKE_TIMEOUT.as_millis()).unwrap_or(u64::MAX),
                "private session establish failed"
            );
            Err(SessionEnd::Disconnected)
        }
    }
}

/// What a dispatch failure says, for a log line the operator reads.
fn mexc_dispatch_failure_detail(failure: &crate::venue::language::DispatchFailure) -> String {
    use crate::venue::language::DispatchFailure;
    match failure {
        DispatchFailure::Operation(error) => mexc_failure_detail(error),
        DispatchFailure::RetryableNotApplied { failure, .. } => mexc_failure_detail(failure),
        DispatchFailure::Ambiguous(problem) => problem.detail.clone(),
    }
}

fn mexc_failure_detail(failure: &v1::OperationFailure) -> String {
    let problem = match failure.failure.as_ref() {
        Some(v1::operation_failure::Failure::Terminal(value)) => value.problem.as_ref(),
        Some(v1::operation_failure::Failure::Retryable(value)) => value.problem.as_ref(),
        Some(v1::operation_failure::Failure::Unsupported(value)) => value.problem.as_ref(),
        Some(v1::operation_failure::Failure::Authentication(value)) => value.problem.as_ref(),
        Some(v1::operation_failure::Failure::Throttled(value)) => value.problem.as_ref(),
        Some(v1::operation_failure::Failure::NotFound(value)) => value.problem.as_ref(),
        None => None,
    };
    problem.map_or_else(
        || "the venue call failed without a stated problem".to_owned(),
        |problem| problem.detail.clone(),
    )
}

async fn send_mexc_private(
    client: &MexcHttpClient,
    authority: &RestAuthority,
    client_id: &str,
    account: &v1::AccountIdentity,
    call: &MexcRestCall,
) -> Result<Vec<u8>, MexcPrivateRestError> {
    let origin = RestOrigin::from_url(client.base_url())?;
    // Listen-key create, keepalive and close are EXI's own recovery work: they
    // share the origin's one bounded probe lane instead of competing with
    // consumer calls, which keep the consumer entry.
    let mut transport_permit = authority
        .acquire_recovery_transport(&origin, AuthenticatedTransportRequestKind::ReadOnly)?;
    if transport_permit.is_probe() {
        tracing::info!(
            origin = transport_permit.origin().as_str(),
            "MEXC private-session upkeep holds the origin's recovery probe"
        );
    }
    let permit = authority.acquire_recovery_authenticated(
        client_id,
        call.work_class(),
        account,
        client.market_type(),
        1,
    )?;
    let mut response = client.request(call).await;
    drop(permit);
    match &mut response {
        Ok(_) | Err(MexcRestClientError::Api(_)) => {
            transport_permit.observe_decoded_reply()?;
        }
        Err(MexcRestClientError::Transport {
            phase, incident, ..
        }) => {
            *incident = Some(Box::new(transport_permit.observe_failure(*phase)?));
        }
        Err(MexcRestClientError::InvalidResponse) | Err(MexcRestClientError::ResponseTooLarge) => {
            transport_permit.observe_failure(
                crate::venue::AuthenticatedTransportFailurePhase::UndecodableResponse,
            )?;
        }
        Err(MexcRestClientError::Request(_))
        | Err(MexcRestClientError::RateLimit(_))
        | Err(MexcRestClientError::ClientBuild)
        | Err(MexcRestClientError::SystemClock) => {}
    }
    Ok(response?.body)
}

const SPOT_SOURCE: PrivateSource = PrivateSource {
    label: "MexcSpot",
    wallet: v1::WalletKind::Spot,
    markets: &[v1::MarketType::Spot],
    rest_scopes: &[PrivateRestScope::Spot],
};

const FUTURES_SOURCE: PrivateSource = PrivateSource {
    label: "MexcFutures",
    wallet: v1::WalletKind::Futures,
    markets: &[v1::MarketType::Futures],
    rest_scopes: &[PrivateRestScope::Futures],
};

pub fn private_connector(
    config: &VenueConfig,
    _credentials: &VenueCredentials,
    http: reqwest::Client,
    authority: RestAuthority,
) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError> {
    let connector: Arc<dyn PrivateConnector> = Arc::new(MexcPrivateConnector {
        spot_lifecycle: MexcSpotPrivateLifecycleCodec::new(&config.endpoints())
            .map_err(PrivateConnectorError::new)?,
        futures_lifecycle: MexcFuturesPrivateLifecycleCodec::new(config)
            .map_err(PrivateConnectorError::new)?,
        clients: MexcHttpClients::with_http(config, http).map_err(PrivateConnectorError::new)?,
        authority: authority.clone(),
    });
    Ok(connector)
}

impl PrivateConnector for MexcPrivateConnector {
    fn additional_event_kinds(
        &self,
        source: PrivateSource,
        namespace: Option<&str>,
    ) -> &'static [v1::AdditionalPrivateEventKind] {
        if source == FUTURES_SOURCE && namespace.is_none() {
            &[v1::AdditionalPrivateEventKind::PositionHistory]
        } else {
            &[]
        }
    }

    fn sources(&self) -> &'static [PrivateSource] {
        &[SPOT_SOURCE, FUTURES_SOURCE]
    }
    fn decoder(&self, _account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder> {
        Box::new(Decoder {
            spot: MexcSpotPrivateFrameDecoder::default(),
            futures: MexcFuturesPrivateFrameDecoder::default(),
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
        if sources.contains(&SPOT_SOURCE) {
            let session = MexcSpotSession {
                lifecycle: self.spot_lifecycle.clone(),
                client: self.clients.spot().clone(),
                authority: self.authority.clone(),
                account: account.clone(),
                client_id: client_id.clone(),
            };
            workers.spawn(supervise_sessions(
                SPOT_SOURCE,
                session,
                events.clone(),
                shutdown.clone(),
            ));
        }
        if sources.contains(&FUTURES_SOURCE) {
            let session = MexcFuturesSession {
                lifecycle: self.futures_lifecycle.clone(),
                client: self.clients.futures().clone(),
                authority: self.authority.clone(),
                account,
                client_id,
            };
            workers.spawn(supervise_sessions(
                FUTURES_SOURCE,
                session,
                events,
                shutdown,
            ));
        }
        workers
    }
}

struct Decoder {
    spot: MexcSpotPrivateFrameDecoder,
    futures: MexcFuturesPrivateFrameDecoder,
}
impl PrivateDecoder for Decoder {
    fn input_cell(
        &self,
        source: PrivateSource,
        payload: &[u8],
    ) -> (Vec<v1::MarketType>, &'static str) {
        if source == SPOT_SOURCE {
            use prost::Message as _;
            let kind = match super::protobuf::wire::PushDataV3ApiWrapper::decode(payload)
                .ok()
                .and_then(|wrapper| wrapper.body)
            {
                Some(super::protobuf::wire::push_data_v3_api_wrapper::Body::PrivateOrders(_)) => {
                    "private_orders"
                }
                Some(super::protobuf::wire::push_data_v3_api_wrapper::Body::PrivateDeals(_)) => {
                    "private_deals"
                }
                Some(super::protobuf::wire::push_data_v3_api_wrapper::Body::PrivateAccount(_)) => {
                    "private_account"
                }
                _ => "unknown",
            };
            return (source.markets.to_vec(), kind);
        }
        let document: serde_json::Value =
            serde_json::from_slice(payload).unwrap_or(serde_json::Value::Null);
        let kind = match document.get("channel").and_then(serde_json::Value::as_str) {
            Some("push.personal.asset") => "push.personal.asset",
            Some("push.personal.order") => "push.personal.order",
            Some("push.personal.order.deal") => "push.personal.order.deal",
            Some("push.personal.position") => "push.personal.position",
            Some("push.personal.position.mode") => "push.personal.position.mode",
            Some("rs.error") => "rs.error",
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
            self.spot
                .decode(scope, payload)
                .map_err(PrivateDecodeError::frame)
        } else if source == FUTURES_SOURCE {
            self.futures
                .decode(scope, payload)
                .map_err(PrivateDecodeError::frame)
        } else {
            Err(PrivateDecodeError::WrongSource)
        }
    }
    fn reset_connection(&mut self, _source: PrivateSource) {}
}
