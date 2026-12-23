//! Every venue's public WebSocket session: what it reports, in one
//! vocabulary, and the one driver that runs it.
//!
//! A venue supplies its connection target, handshake, subscription requests,
//! command handling, ping form and frame classifier through
//! [`SessionVenue`]. The driver owns connection epochs, the reconnect
//! backoff, the connection-attempt, acknowledgement and heartbeat deadlines,
//! and what is reported when.

use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::hash::Hash;
use std::pin::Pin;
use std::time::Duration;

use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, Interval, MissedTickBehavior, Sleep};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::clock::ExiClockError;
use crate::venue::{ConnectionEpoch, ConnectionEpochError, ReconnectPolicy};

/// How long a session waits for a venue to acknowledge a subscription.
const SUBSCRIPTION_ACK_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a connection must serve after its subscriptions are acknowledged
/// before a transport failure or heartbeat timeout starts a fresh retry
/// sequence. A route that applies the rule returns it from
/// [`SessionVenue::healthy_retry_after`].
pub const HEALTHY_SESSION_RESET_AFTER: Duration = Duration::from_secs(60);

/// How long one connection attempt may take: name resolution, TCP, TLS and
/// the WebSocket upgrade.
///
/// An attempt that outlives the bound ends as a failed connection, so the
/// session schedules its next reconnect instead of waiting on a socket that
/// will never open. A network change can leave a lookup or a handshake
/// waiting with no error to report.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The read buffer of every public connection.
///
/// tungstenite zero-fills the read buffer to its capacity before every read.
/// The default buffer is 128 KiB, which makes that cost grow with the buffer;
/// 8 KiB keeps it small.
const PUBLIC_READ_BUFFER_SIZE: usize = 8 * 1024;

pub type SessionSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub enum PublicSessionEvent {
    Connected {
        connection_epoch: u64,
        reconnected: bool,
    },
    Frame {
        connection_epoch: u64,
        receive_timestamp: v1::Timestamp,
        payload: Vec<u8>,
    },
    SubscriptionRefused {
        connection_epoch: u64,
        topics: Vec<String>,
        detail: String,
    },
    SubscriptionAcknowledged {
        connection_epoch: u64,
        topics: Vec<String>,
    },
    SubscriptionTimedOut {
        connection_epoch: u64,
        topics: Vec<String>,
        detail: String,
    },
    /// These topics have no attributable subscription acknowledgement.
    SubscriptionAttributionUnavailable {
        connection_epoch: u64,
        topics: Vec<String>,
    },
    /// All pending controls resolved; used by private-session readiness.
    Ready {
        connection_epoch: u64,
    },
    PingSent {
        connection_epoch: u64,
    },
    PongReceived {
        connection_epoch: u64,
    },
    /// The session has finished with one venue text frame that is not data,
    /// and every event the frame caused precedes this one. For a frame that
    /// asks for a new connection or that the venue cannot classify, that
    /// includes the connection's end.
    ControlHandled {
        connection_epoch: u64,
    },
    RateLimitedClose {
        connection_epoch: u64,
        code: u16,
    },
    ConnectionEnded {
        connection_epoch: u64,
        detail: String,
    },
}

/// Why a session stopped, or why one of its connections ended.
#[derive(Debug, Error)]
pub enum SessionFailure<E> {
    #[error("{venue} session event receiver closed")]
    ReceiverClosed { venue: &'static str },
    #[error("{venue} WebSocket transport failed: {source}")]
    Transport {
        venue: &'static str,
        #[source]
        source: tungstenite::Error,
    },
    #[error("{venue} WebSocket receive timestamp failed: {source}")]
    Clock {
        venue: &'static str,
        #[source]
        source: ExiClockError,
    },
    #[error("{venue} heartbeat was not acknowledged")]
    HeartbeatTimeout { venue: &'static str },
    #[error("{venue} WebSocket read was idle beyond its market-specific bound")]
    ReadIdleTimeout { venue: &'static str },
    #[error(transparent)]
    ConnectionEpoch(#[from] ConnectionEpochError),
    #[error(transparent)]
    Venue(E),
}

/// How the end of a connected session sets the next reconnect delay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionBackoff {
    /// Every connection clears the backoff, so a connected session is
    /// always followed by the shortest delay.
    ClearOnConnect,
    /// A clean end clears the backoff. Errors escalate until the venue
    /// considers an acknowledged connection healthy again.
    ClearOnCleanEnd,
}

/// Where one connection goes and the timers it runs under.
pub struct SessionTarget<V> {
    pub url: String,
    pub headers: &'static [(&'static str, &'static str)],
    /// Offer permessage-deflate. A venue that declines leaves the connection
    /// uncompressed; an answer the library refuses fails the connection.
    pub deflate: bool,
    pub heartbeat: Option<Heartbeat<V>>,
    pub read_idle_timeout: Option<Duration>,
    /// The connection ends cleanly after this long, with this detail.
    pub lifetime: Option<(Duration, &'static str)>,
}

/// The venue's heartbeat on one connection.
pub struct Heartbeat<V> {
    pub interval: Duration,
    pub timeout: Duration,
    pub ping: fn(&mut V) -> Ping,
}

/// One heartbeat frame and the request id its pong must echo, if any.
pub struct Ping {
    pub message: Message,
    pub request_id: Option<String>,
}

/// A control message to send and the acknowledgement it waits for.
pub struct Request<K> {
    pub text: String,
    pub key: K,
    pub topics: Vec<String>,
    pub subscribe: bool,
}

/// A sent request whose acknowledgement has not arrived. After its timeout,
/// its attribution remains available until a reply or the connection ends.
pub struct PendingRequest<K> {
    pub key: K,
    pub topics: Vec<String>,
    pub subscribe: bool,
    deadline: Option<Instant>,
}

impl<K> PendingRequest<K> {
    pub fn awaiting_acknowledgement(&self) -> bool {
        self.deadline.is_some()
    }

    /// Only a subscribe acknowledgement establishes topics.
    pub fn acknowledged_topics(self) -> Vec<String> {
        if self.subscribe {
            self.topics
        } else {
            Vec::new()
        }
    }
}

/// What one venue text frame means to the session.
pub enum Control {
    Data,
    /// Topics accepted by this reply, and topics whose acceptance it cannot attribute.
    Acknowledged {
        topics: Vec<String>,
        unattributed: Vec<String>,
    },
    Refused {
        topics: Vec<String>,
        detail: String,
        /// The refusal leaves the rest of the session healthy.
        still_healthy: bool,
        /// Other arguments accepted before this refusal completed their request.
        acknowledged: Vec<String>,
    },
    Pong {
        request_id: Option<String>,
    },
    /// The venue asked for a new connection.
    Reconnect(String),
    Ignored,
}

/// What a venue's public session supplies to the shared driver.
pub trait SessionVenue: Send + Sized + 'static {
    /// The venue's name in session failure texts.
    const NAME: &'static str;
    const BACKOFF: SessionBackoff = SessionBackoff::ClearOnCleanEnd;
    /// The bound on one connection attempt, from name resolution through the
    /// WebSocket upgrade.
    const CONNECT_TIMEOUT: Duration = DEFAULT_CONNECT_TIMEOUT;
    /// Whether a WebSocket pong answers the configured heartbeat.
    const WS_PONG_ANSWERS_PING: bool = false;

    type Command: Send;
    type RequestKey: Send;
    type Error: std::error::Error + Send + Sync + 'static;

    fn first_connection_epoch(&self) -> u64;

    /// Topics established only at connection level, with no venue acknowledgement.
    fn unattributed_topics(&self) -> Vec<String> {
        Vec::new()
    }

    fn reconnect_policy(&self) -> ReconnectPolicy;

    /// How long an acknowledged connection must run before a transport
    /// failure starts a fresh retry sequence.
    fn healthy_retry_after(&self) -> Option<Duration> {
        None
    }

    fn connection_target(
        &mut self,
        connection_epoch: u64,
    ) -> impl Future<Output = Result<SessionTarget<Self>, Self::Error>> + Send;

    /// A connection-target failure no reconnect can cure.
    fn ends_session(_error: &Self::Error) -> bool {
        false
    }

    /// Whether the venue answers this request. One it never answers is sent
    /// without waiting, so its silence is not a failed subscription.
    fn awaits_acknowledgement(_key: &Self::RequestKey) -> bool {
        true
    }

    /// The step between the socket opening and the session reporting Connected.
    fn handshake(
        &mut self,
        _socket: &mut SessionSocket,
    ) -> impl Future<Output = Result<(), SessionFailure<Self::Error>>> + Send {
        std::future::ready(Ok(()))
    }

    /// Resets per-connection state and queues the subscriptions a new
    /// connection sends.
    fn open_connection(
        &mut self,
        requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<(), Self::Error>;

    /// Applies one core command. `Some(detail)` ends the connection cleanly.
    fn command(
        &mut self,
        command: Self::Command,
        queued: &mut mpsc::Receiver<Self::Command>,
        requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Option<String>, Self::Error>;

    fn classify(
        &mut self,
        connection_epoch: u64,
        text: &str,
        pending: &mut VecDeque<PendingRequest<Self::RequestKey>>,
        requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error>;

    /// The error a subscription timeout ends the connection with, when it
    /// ends it.
    fn subscription_timeout_error(&self) -> Option<Self::Error> {
        None
    }

    fn is_rate_limit_close(code: u16) -> bool {
        matches!(code, 1008 | 1013 | 4429)
    }

    fn close_detail(frame: Option<&CloseFrame>) -> String {
        match frame {
            Some(frame) => format!("upstream close {}", u16::from(frame.code)),
            None => "upstream close without status".to_owned(),
        }
    }
}

/// The close detail for venues that report the close reason.
pub fn close_detail_with_reason(frame: Option<&CloseFrame>) -> String {
    match frame {
        Some(frame) => format!("upstream close {} {}", u16::from(frame.code), frame.reason),
        None => "upstream close without detail".to_owned(),
    }
}

/// Topics in first-seen order, one per key.
pub fn dedupe_topics<T, K: Eq + Hash>(topics: Vec<T>, key: impl Fn(&T) -> K) -> Vec<T> {
    let mut deduped = Vec::with_capacity(topics.len());
    let mut seen = HashSet::with_capacity(topics.len());
    for topic in topics {
        if seen.insert(key(&topic)) {
            deduped.push(topic);
        }
    }
    deduped
}

/// Apply a demand change once per native key. Preserve the order used for
/// subscription controls and the next connection's initial requests.
pub(crate) fn change_topics<T: Clone, K: Eq + Hash>(
    active: &mut Vec<T>,
    keys: &mut HashSet<K>,
    subscribe: bool,
    topics: Vec<T>,
    key: impl Fn(&T) -> K,
) -> Vec<T> {
    let changed: Vec<_> = topics
        .into_iter()
        .filter(|topic| {
            if subscribe {
                keys.insert(key(topic))
            } else {
                keys.remove(&key(topic))
            }
        })
        .collect();
    if subscribe {
        active.extend(changed.iter().cloned());
    } else {
        active.retain(|topic| keys.contains(&key(topic)));
    }
    changed
}

/// Named topics in first-seen order; a blank name is dropped.
pub fn dedupe_named_topics(topics: Vec<String>) -> Vec<String> {
    dedupe_topics(
        topics
            .into_iter()
            .filter(|topic| !topic.trim().is_empty())
            .collect(),
        String::clone,
    )
}

/// Removes and returns the first pending request whose key and operation match.
pub fn take_request<K>(
    pending: &mut VecDeque<PendingRequest<K>>,
    matches: impl Fn(&K, bool) -> bool,
) -> Option<PendingRequest<K>> {
    let index = pending
        .iter()
        .position(|request| matches(&request.key, request.subscribe))?;
    pending.remove(index)
}

struct PendingPing {
    request_id: Option<String>,
    deadline: Instant,
}

#[derive(Default)]
struct ConnectionProgress {
    // A text frame that ends the connection is reported after its end.
    ended_by_frame: bool,
    reset_at: Option<Instant>,
}

impl ConnectionProgress {
    fn retry_attempt<E>(&self, error: &SessionFailure<E>, failures: &mut u32) -> u32 {
        let recovered = matches!(
            error,
            SessionFailure::Transport { .. } | SessionFailure::HeartbeatTimeout { .. }
        ) && self
            .reset_at
            .is_some_and(|deadline| Instant::now() >= deadline);
        let attempt = if recovered { 0 } else { *failures };
        *failures = attempt.saturating_add(1);
        attempt
    }
}

/// Runs one venue session until the event receiver closes or the venue
/// refuses it for good.
pub async fn run_session<V: SessionVenue>(
    mut venue: V,
    mut commands: mpsc::Receiver<V::Command>,
    events: mpsc::Sender<PublicSessionEvent>,
) -> Result<(), SessionFailure<V::Error>> {
    let mut epoch = ConnectionEpoch::new(venue.first_connection_epoch())?;
    let policy = venue.reconnect_policy();
    let mut connected_once = false;
    let mut failed_attempts = 0_u32;
    loop {
        if events.is_closed() {
            return Ok(());
        }
        let connect_failure = match venue.connection_target(epoch.get()).await {
            Err(error) if V::ends_session(&error) => return Err(SessionFailure::Venue(error)),
            Err(error) => Err(error.to_string()),
            Ok(target) => match connection_request(&target) {
                Ok(request) => {
                    match tokio::time::timeout(V::CONNECT_TIMEOUT, connect(request, target.deflate))
                        .await
                    {
                        Ok(Ok(socket)) => Ok((socket, target)),
                        Ok(Err(error)) => Err(error.to_string()),
                        Err(_) => Err(format!(
                            "connection attempt did not complete within {:?}",
                            V::CONNECT_TIMEOUT
                        )),
                    }
                }
                Err(detail) => Err(detail),
            },
        };
        let (socket, target) = match connect_failure {
            Ok(connection) => connection,
            Err(detail) => {
                emit::<V>(
                    &events,
                    PublicSessionEvent::ConnectionEnded {
                        connection_epoch: epoch.get(),
                        detail,
                    },
                )
                .await?;
                wait_for_reconnect::<V>(&events, epoch.get(), policy, failed_attempts).await;
                failed_attempts = failed_attempts.saturating_add(1);
                continue;
            }
        };
        if connected_once {
            epoch.reconnect()?;
        }
        let reconnected = connected_once;
        connected_once = true;
        if V::BACKOFF == SessionBackoff::ClearOnConnect {
            failed_attempts = 0;
        }
        let mut progress = ConnectionProgress::default();
        let result = run_connection(
            &mut venue,
            socket,
            target,
            epoch.get(),
            reconnected,
            &mut commands,
            &events,
            &mut progress,
        )
        .await;
        let (detail, reconnect_attempt) = match result {
            Ok(detail) => {
                failed_attempts = 0;
                (detail, 0)
            }
            Err(SessionFailure::ReceiverClosed { .. }) => return Ok(()),
            Err(error) => match V::BACKOFF {
                SessionBackoff::ClearOnConnect => (error.to_string(), 0),
                SessionBackoff::ClearOnCleanEnd => (
                    error.to_string(),
                    progress.retry_attempt(&error, &mut failed_attempts),
                ),
            },
        };
        emit::<V>(
            &events,
            PublicSessionEvent::ConnectionEnded {
                connection_epoch: epoch.get(),
                detail,
            },
        )
        .await?;
        if progress.ended_by_frame {
            emit::<V>(
                &events,
                PublicSessionEvent::ControlHandled {
                    connection_epoch: epoch.get(),
                },
            )
            .await?;
        }
        wait_for_reconnect::<V>(&events, epoch.get(), policy, reconnect_attempt).await;
    }
}

fn connection_request<V>(
    target: &SessionTarget<V>,
) -> Result<tungstenite::http::Request<()>, String> {
    let mut request = target
        .url
        .as_str()
        .into_client_request()
        .map_err(|error| error.to_string())?;
    for &(name, value) in target.headers {
        request.headers_mut().insert(
            tungstenite::http::HeaderName::from_static(name),
            tungstenite::http::HeaderValue::from_static(value),
        );
    }
    Ok(request)
}

/// Opens one connection. Every public session reads through the 8 KiB buffer.
/// With `deflate`, the library offers `permessage-deflate;
/// client_max_window_bits`, compresses EXI's own data messages once the venue
/// accepts, and inflates each venue message before the driver reads it, so
/// classifiers and frames see uncompressed bytes.
async fn connect(
    request: tungstenite::http::Request<()>,
    deflate: bool,
) -> Result<SessionSocket, tungstenite::Error> {
    let config = WebSocketConfig::default().read_buffer_size(PUBLIC_READ_BUFFER_SIZE);
    #[cfg(feature = "deflate")]
    let config = if deflate {
        config.enable_deflate()
    } else {
        config
    };
    #[cfg(not(feature = "deflate"))]
    if deflate {
        return Err(tungstenite::Error::Io(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "public WebSocket deflate requires the deflate feature",
        )));
    }
    tokio_tungstenite::connect_async_with_config(request, Some(config), false)
        .await
        .map(|(socket, _)| socket)
}

#[allow(clippy::too_many_arguments)]
async fn run_connection<V: SessionVenue>(
    venue: &mut V,
    mut socket: SessionSocket,
    target: SessionTarget<V>,
    connection_epoch: u64,
    reconnected: bool,
    commands: &mut mpsc::Receiver<V::Command>,
    events: &mpsc::Sender<PublicSessionEvent>,
    progress: &mut ConnectionProgress,
) -> Result<String, SessionFailure<V::Error>> {
    venue.handshake(&mut socket).await?;
    emit::<V>(
        events,
        PublicSessionEvent::Connected {
            connection_epoch,
            reconnected,
        },
    )
    .await?;
    report_subscription::<V>(
        events,
        connection_epoch,
        Vec::new(),
        venue.unattributed_topics(),
    )
    .await?;
    let mut pending = VecDeque::new();
    let mut requests = Vec::new();
    let opened = venue.open_connection(&mut requests);
    send_requests::<V>(&mut socket, requests, &mut pending, progress).await?;
    opened.map_err(SessionFailure::Venue)?;

    let mut heartbeat = target.heartbeat.as_ref().map(|heartbeat| {
        let mut interval =
            tokio::time::interval_at(Instant::now() + heartbeat.interval, heartbeat.interval);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        interval
    });
    let mut read_idle = target
        .read_idle_timeout
        .map(|timeout| (Box::pin(tokio::time::sleep(timeout)), timeout));
    let mut lifetime = target
        .lifetime
        .map(|(duration, detail)| (Box::pin(tokio::time::sleep(duration)), detail));
    let mut ping: Option<PendingPing> = None;
    let mut commands_closed = false;
    loop {
        // Every path that adds a pending request or a ping comes back here,
        // so the next deadline check is always the earliest one due.
        let earliest_deadline = pending
            .iter()
            .filter_map(|request| request.deadline)
            .chain(ping.as_ref().map(|ping| ping.deadline))
            .min();
        tokio::select! {
            detail = expiry(&mut lifetime) => return Ok(detail.to_owned()),
            command = commands.recv(), if !commands_closed => {
                match command {
                    Some(command) => {
                        let mut requests = Vec::new();
                        let outcome = venue.command(command, commands, &mut requests);
                        send_requests::<V>(&mut socket, requests, &mut pending, progress).await?;
                        if let Some(detail) = outcome.map_err(SessionFailure::Venue)? {
                            return Ok(detail);
                        }
                    }
                    None => commands_closed = true,
                }
            }
            () = tick(heartbeat.as_mut()) => {
                if ping.is_none() {
                    if let Some(heartbeat) = &target.heartbeat {
                        let Ping { message, request_id } = (heartbeat.ping)(venue);
                        socket.send(message).await.map_err(transport::<V>)?;
                        ping = Some(PendingPing {
                            request_id,
                            deadline: Instant::now() + heartbeat.timeout,
                        });
                        emit::<V>(events, PublicSessionEvent::PingSent { connection_epoch }).await?;
                    }
                }
            }
            () = deadline_check(earliest_deadline) => {
                let now = Instant::now();
                if ping.as_ref().is_some_and(|ping| now >= ping.deadline) {
                    return Err(SessionFailure::HeartbeatTimeout { venue: V::NAME });
                }
                let mut expired = Vec::new();
                for request in &mut pending {
                    if request.deadline.is_some_and(|deadline| now >= deadline) {
                        expired.push(request.topics.clone());
                        request.deadline = None;
                    }
                }
                let timed_out = !expired.is_empty();
                for topics in expired {
                    emit::<V>(events, PublicSessionEvent::SubscriptionTimedOut {
                        connection_epoch,
                        topics,
                        detail: "no acknowledgement within 10 seconds".to_owned(),
                    }).await?;
                }
                if timed_out {
                    if let Some(error) = venue.subscription_timeout_error() {
                        return Err(SessionFailure::Venue(error));
                    }
                }
            }
            _ = expiry(&mut read_idle) => {
                return Err(SessionFailure::ReadIdleTimeout { venue: V::NAME });
            }
            message = socket.next() => {
                let message = match message {
                    Some(Ok(message)) => message,
                    Some(Err(error)) => return Err(transport::<V>(error)),
                    None => return Ok("upstream closed without a close frame".to_owned()),
                };
                let receive_timestamp = crate::clock::receive_timestamp_now()
                    .map_err(|source| SessionFailure::Clock { venue: V::NAME, source })?;
                if let Some((idle, timeout)) = &mut read_idle {
                    idle.as_mut().reset(Instant::now() + *timeout);
                }
                match message {
                    Message::Text(text) => {
                        let mut requests = Vec::new();
                        let control = match venue.classify(connection_epoch, &text, &mut pending, &mut requests) {
                            Ok(control) => control,
                            Err(error) => {
                                progress.ended_by_frame = true;
                                return Err(SessionFailure::Venue(error));
                            }
                        };
                        send_requests::<V>(&mut socket, requests, &mut pending, progress).await?;
                        let data = matches!(control, Control::Data);
                        match control {
                            Control::Data => {
                                emit::<V>(events, PublicSessionEvent::Frame {
                                    connection_epoch,
                                    receive_timestamp,
                                    payload: text.as_bytes().to_vec(),
                                }).await?;
                            }
                            Control::Acknowledged { topics, unattributed } => {
                                if !topics.is_empty() && pending.is_empty() && progress.reset_at.is_none() {
                                    progress.reset_at = venue.healthy_retry_after().map(|delay| Instant::now() + delay);
                                }
                                report_subscription::<V>(events, connection_epoch, topics, unattributed).await?;
                                if !pending.iter().any(PendingRequest::awaiting_acknowledgement) {
                                    emit::<V>(events, PublicSessionEvent::Ready { connection_epoch }).await?;
                                }
                            }
                            Control::Refused { topics, detail, still_healthy, acknowledged } => {
                                progress.reset_at = None;
                                emit::<V>(events, PublicSessionEvent::SubscriptionRefused {
                                    connection_epoch,
                                    topics,
                                    detail,
                                }).await?;
                                report_subscription::<V>(events, connection_epoch, acknowledged, Vec::new()).await?;
                                if still_healthy {
                                    emit::<V>(events, PublicSessionEvent::Ready { connection_epoch }).await?;
                                }
                            }
                            Control::Pong { request_id } => {
                                if ping.as_ref().is_some_and(|ping| {
                                    ping.request_id.is_none()
                                        || request_id.is_none()
                                        || request_id == ping.request_id
                                }) {
                                    ping = None;
                                }
                                emit::<V>(events, PublicSessionEvent::PongReceived { connection_epoch }).await?;
                            }
                            Control::Reconnect(detail) => {
                                progress.ended_by_frame = true;
                                return Ok(detail);
                            }
                            Control::Ignored => {}
                        }
                        if !data {
                            emit::<V>(events, PublicSessionEvent::ControlHandled { connection_epoch }).await?;
                        }
                    }
                    Message::Binary(payload) => {
                        emit::<V>(events, PublicSessionEvent::Frame {
                            connection_epoch,
                            receive_timestamp,
                            payload: payload.to_vec(),
                        }).await?;
                    }
                    Message::Ping(payload) => {
                        socket.send(Message::Pong(payload)).await.map_err(transport::<V>)?;
                    }
                    Message::Pong(_) => {
                        if V::WS_PONG_ANSWERS_PING {
                            ping = None;
                            emit::<V>(events, PublicSessionEvent::PongReceived { connection_epoch }).await?;
                        }
                    }
                    Message::Close(frame) => {
                        if let Some(frame) = &frame {
                            let code = u16::from(frame.code);
                            if V::is_rate_limit_close(code) {
                                emit::<V>(events, PublicSessionEvent::RateLimitedClose { connection_epoch, code }).await?;
                            }
                        }
                        return Ok(V::close_detail(frame.as_ref()));
                    }
                    Message::Frame(_) => {}
                }
            }
        }
    }
}

/// Report only subscription facts, never an unsubscribe acknowledgement.
async fn report_subscription<V: SessionVenue>(
    events: &mpsc::Sender<PublicSessionEvent>,
    connection_epoch: u64,
    topics: Vec<String>,
    unattributed: Vec<String>,
) -> Result<(), SessionFailure<V::Error>> {
    if !topics.is_empty() {
        emit::<V>(
            events,
            PublicSessionEvent::SubscriptionAcknowledged {
                connection_epoch,
                topics,
            },
        )
        .await?;
    }
    if !unattributed.is_empty() {
        emit::<V>(
            events,
            PublicSessionEvent::SubscriptionAttributionUnavailable {
                connection_epoch,
                topics: unattributed,
            },
        )
        .await?;
    }
    Ok(())
}

async fn send_requests<V: SessionVenue>(
    socket: &mut SessionSocket,
    requests: Vec<Request<V::RequestKey>>,
    pending: &mut VecDeque<PendingRequest<V::RequestKey>>,
    progress: &mut ConnectionProgress,
) -> Result<(), SessionFailure<V::Error>> {
    for request in requests {
        socket
            .send(Message::text(request.text))
            .await
            .map_err(transport::<V>)?;
        if !V::awaits_acknowledgement(&request.key) {
            continue;
        }
        // A new required acknowledgement makes the connection unproven again:
        // an ack already seen must not keep a later outstanding subscription
        // from keeping the retry sequence.
        progress.reset_at = None;
        pending.push_back(PendingRequest {
            key: request.key,
            topics: request.topics,
            subscribe: request.subscribe,
            deadline: Some(Instant::now() + SUBSCRIPTION_ACK_TIMEOUT),
        });
    }
    Ok(())
}

async fn tick(interval: Option<&mut Interval>) {
    match interval {
        Some(interval) => {
            interval.tick().await;
        }
        None => std::future::pending().await,
    }
}

async fn expiry<T: Copy>(timer: &mut Option<(Pin<Box<Sleep>>, T)>) -> T {
    match timer {
        Some((sleep, value)) => {
            sleep.as_mut().await;
            *value
        }
        None => std::future::pending().await,
    }
}

/// Waits until the earliest pending acknowledgement or ping deadline, or
/// forever while none is pending.
async fn deadline_check(earliest_deadline: Option<Instant>) {
    match earliest_deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

fn transport<V: SessionVenue>(source: tungstenite::Error) -> SessionFailure<V::Error> {
    SessionFailure::Transport {
        venue: V::NAME,
        source,
    }
}

async fn emit<V: SessionVenue>(
    events: &mpsc::Sender<PublicSessionEvent>,
    event: PublicSessionEvent,
) -> Result<(), SessionFailure<V::Error>> {
    events
        .send(event)
        .await
        .map_err(|_| SessionFailure::ReceiverClosed { venue: V::NAME })
}

async fn wait_for_reconnect<V: SessionVenue>(
    events: &mpsc::Sender<PublicSessionEvent>,
    connection_epoch: u64,
    policy: ReconnectPolicy,
    failed_attempts: u32,
) {
    let entropy = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos()
        .into();
    let delay = policy.delay_with_entropy(failed_attempts, entropy);
    let started = Instant::now();
    tokio::select! {
        () = tokio::time::sleep(delay) => {
            tracing::info!(
                venue = V::NAME,
                connection_epoch,
                failed_attempts,
                scheduled_ms = delay.as_millis() as u64,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "Public WebSocket retry wait completed"
            );
        }
        () = events.closed() => {}
    }
}
