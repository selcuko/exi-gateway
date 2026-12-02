//! The language a venue's private-stream runner speaks to the core.
//!
//! Which source a session is, the events a runner emits (ready, a frame, a
//! lost connection, a credential refusal), how a session ends, and the socket
//! a runner drives.

use std::future::Future;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use exi_contract::v1;
use futures_util::SinkExt;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::venue::dispatch::VenueFailureKind;
use crate::venue::language::upstream_problem;

/// One private session's identity and the scopes its ready edge observes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PrivateSource {
    pub label: &'static str,
    pub wallet: v1::WalletKind,
    pub markets: &'static [v1::MarketType],
    pub rest_scopes: &'static [PrivateRestScope],
}

impl std::fmt::Debug for PrivateSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.label)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivateRestScope {
    Spot,
    Futures,
}

pub enum PrivateSourceEvent {
    Ready {
        source: PrivateSource,
        generation: u64,
    },
    Frame {
        source: PrivateSource,
        generation: u64,
        payload: Vec<u8>,
        authoritative_fill: Option<Box<v1::FillRecord>>,
        received_at_ms: i64,
    },
    ConnectionLost {
        source: PrivateSource,
        generation: u64,
    },
    /// This source cannot be constructed or interpreted. It is an EXI
    /// dependency/configuration failure, never a venue credential refusal.
    SourceUnavailable {
        source: PrivateSource,
        problem: v1::Problem,
    },
    /// The venue refused this source's credentials. The runner has stopped
    /// and does not retry.
    AuthenticationRefused {
        source: PrivateSource,
        problem: v1::Problem,
    },
}

pub fn epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

#[derive(Debug, Clone, PartialEq)]
pub enum SessionEnd {
    Shutdown,
    Disconnected,
    /// The venue refused the credentials; retrying cannot change its answer.
    AuthenticationRefused(v1::Problem),
}

impl SessionEnd {
    /// How a session establish step ends when the venue answered with a
    /// classified failure. Only the venue's own credential code stops the
    /// source; an answer without one, such as a bare HTTP 401 or 403 a web
    /// firewall may send, is retried with the reconnect backoff like any other
    /// failure.
    #[must_use]
    pub fn from_venue_failure(kind: VenueFailureKind, venue_code: bool, detail: &str) -> Self {
        if venue_code && kind == VenueFailureKind::Authentication {
            Self::AuthenticationRefused(authentication_refusal(detail))
        } else {
            Self::Disconnected
        }
    }
}

/// The problem a source reports when the venue refused its credentials.
#[must_use]
pub fn authentication_refusal(detail: &str) -> v1::Problem {
    upstream_problem(
        &format!("the venue refused the private session's credentials: {detail}"),
        v1::RetryDisposition::Terminal,
    )
}

pub async fn emit_frame(
    events: &mpsc::Sender<PrivateSourceEvent>,
    source: PrivateSource,
    generation: u64,
    payload: Vec<u8>,
) -> Result<(), ()> {
    events
        .send(PrivateSourceEvent::Frame {
            source,
            generation,
            payload,
            authoritative_fill: None,
            received_at_ms: epoch_ms(),
        })
        .await
        .map_err(|_| ())
}

pub type PrivateSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub const PRIVATE_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

pub const PRIVATE_RECONNECT_FLOOR: Duration = Duration::from_secs(1);

pub const PRIVATE_RECONNECT_CAP: Duration = Duration::from_secs(30);

// A session that reached Ready and outlived this proved the venue reachable;
// anything shorter is a flap that must keep escalating the backoff.
pub const PRIVATE_SESSION_HEALTHY_AFTER: Duration = Duration::from_secs(30);

/// Space the next reconnect and carry the backoff count, sole owner of both.
/// `healthy` clears the count, so it measures consecutive failures to establish
/// a session rather than lifetime disconnects.
pub async fn wait_for_reconnect(
    shutdown: &mut watch::Receiver<bool>,
    failures: &mut u32,
    healthy: bool,
) -> bool {
    if healthy {
        *failures = 0;
    }
    let shift = (*failures).min(5);
    let delay = PRIVATE_RECONNECT_FLOOR
        .checked_mul(1_u32 << shift)
        .unwrap_or(PRIVATE_RECONNECT_CAP)
        .min(PRIVATE_RECONNECT_CAP);
    *failures = failures.saturating_add(1);
    tokio::select! {
        changed = shutdown.changed() => changed.is_err() || *shutdown.borrow(),
        () = tokio::time::sleep(delay) => false,
    }
}

/// A session reached Ready and stayed up long enough to count as settled.
pub fn session_proved_healthy(connected: bool, started: Instant) -> bool {
    connected && started.elapsed() >= PRIVATE_SESSION_HEALTHY_AFTER
}

/// One source's session, which [`supervise_sessions`] runs again under each
/// new generation.
pub trait PrivateSession: Send + Sync {
    fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> impl Future<Output = (SessionEnd, bool)> + Send + 'a;
}

/// Run one source's sessions in turn until shutdown, the core leaving, or a
/// venue authentication refusal.
pub async fn supervise_sessions(
    source: PrivateSource,
    session: impl PrivateSession,
    events: mpsc::Sender<PrivateSourceEvent>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut failures = 0_u32;
    let mut generation = 0_u64;
    loop {
        if *shutdown.borrow() || events.is_closed() {
            return;
        }
        let Some(next_generation) = generation.checked_add(1) else {
            return;
        };
        generation = next_generation;
        let session_started = Instant::now();
        let (end, connected) = session.run(generation, &events, &mut shutdown).await;
        if after_session(
            &events,
            source,
            generation,
            end,
            connected,
            session_started,
            &mut failures,
            &mut shutdown,
        )
        .await
        {
            return;
        }
    }
}

/// Report how one session ended and wait out the backoff before the next.
/// Returns whether the worker stops: on shutdown, when the core is gone, or
/// on a venue authentication refusal, which no retry can cure.
#[allow(clippy::too_many_arguments)]
async fn after_session(
    events: &mpsc::Sender<PrivateSourceEvent>,
    source: PrivateSource,
    generation: u64,
    end: SessionEnd,
    connected: bool,
    started: Instant,
    failures: &mut u32,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    if end == SessionEnd::Shutdown {
        return true;
    }
    if connected
        && events
            .send(PrivateSourceEvent::ConnectionLost { source, generation })
            .await
            .is_err()
    {
        return true;
    }
    match end {
        SessionEnd::AuthenticationRefused(problem) => {
            tracing::error!(
                source = ?source,
                generation,
                detail = %problem.detail,
                "venue refused the private credentials; the source stops retrying"
            );
            let _ = events
                .send(PrivateSourceEvent::AuthenticationRefused { source, problem })
                .await;
            true
        }
        SessionEnd::Shutdown | SessionEnd::Disconnected => {
            wait_for_reconnect(
                shutdown,
                failures,
                session_proved_healthy(connected, started),
            )
            .await
        }
    }
}

pub async fn private_payload(
    message: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    socket: &mut PrivateSocket,
) -> Result<Option<Vec<u8>>, ()> {
    match message {
        Some(Ok(Message::Text(body))) => Ok(Some(body.as_bytes().to_vec())),
        Some(Ok(Message::Binary(body))) => Ok(Some(body.to_vec())),
        Some(Ok(Message::Ping(body))) => {
            socket.send(Message::Pong(body)).await.map_err(|_| ())?;
            Ok(None)
        }
        Some(Ok(Message::Pong(_))) => Ok(None),
        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => Err(()),
        Some(Ok(_)) => Ok(None),
    }
}

pub async fn forward_private_message(
    message: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    source: PrivateSource,
    generation: u64,
    events: &mpsc::Sender<PrivateSourceEvent>,
    socket: &mut PrivateSocket,
) -> Result<bool, ()> {
    match message {
        Some(Ok(Message::Text(body))) => {
            emit_frame(events, source, generation, body.as_bytes().to_vec()).await?;
            Ok(true)
        }
        Some(Ok(Message::Binary(body))) => {
            emit_frame(events, source, generation, body.to_vec()).await?;
            Ok(true)
        }
        Some(Ok(Message::Ping(body))) => {
            socket.send(Message::Pong(body)).await.map_err(|_| ())?;
            Ok(true)
        }
        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => Ok(false),
        Some(Ok(_)) => Ok(true),
    }
}
