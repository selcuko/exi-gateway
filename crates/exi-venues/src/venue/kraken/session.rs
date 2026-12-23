use std::collections::{HashSet, VecDeque};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{Bytes, Message};

use crate::venue::public_session::{
    close_detail_with_reason, dedupe_topics, take_request, Control, Heartbeat, PendingRequest,
    Ping, PublicSessionEvent, Request, SessionFailure, SessionTarget, SessionVenue,
    HEALTHY_SESSION_RESET_AFTER,
};
use crate::venue::{
    ConnectionEpoch, ConnectionEpochError, ReconnectPolicy, ReconnectPolicyError,
    DEFAULT_RECONNECT_CAP_MS,
};

use super::{
    classify_control_frame, KrakenControlFrame, KrakenWsRoute, KrakenWsTopic,
    SPOT_HEARTBEAT_MESSAGE,
};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(15);
/// How long a Futures connection may go without a frame before it is replaced.
const FUTURES_READ_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KrakenSessionConfig {
    pub url: String,
    pub route: KrakenWsRoute,
    pub initial_topics: Vec<KrakenWsTopic>,
    pub reconnect_policy: ReconnectPolicy,
    pub first_connection_epoch: u64,
    pub heartbeat_interval: Duration,
    pub futures_read_idle_timeout: Duration,
}

impl KrakenSessionConfig {
    pub fn new(
        url: String,
        route: KrakenWsRoute,
        initial_topics: Vec<KrakenWsTopic>,
        reconnect_floor_ms: u64,
        first_connection_epoch: u64,
    ) -> Result<Self, KrakenSessionError> {
        let parsed = url::Url::parse(&url).map_err(|_| KrakenSessionError::InvalidUrl)?;
        if !matches!(parsed.scheme(), "ws" | "wss") {
            return Err(KrakenSessionError::InvalidUrl);
        }
        let initial_topics = dedupe_topics(initial_topics, KrakenWsTopic::subscription_id);
        if initial_topics.is_empty() {
            return Err(KrakenSessionError::EmptyTopics);
        }
        if initial_topics.iter().any(|topic| topic.route != route) {
            return Err(KrakenSessionError::WrongRoute);
        }
        ConnectionEpoch::new(first_connection_epoch)?;
        let reconnect_policy = ReconnectPolicy::new(reconnect_floor_ms, DEFAULT_RECONNECT_CAP_MS)?;
        Ok(Self {
            url,
            route,
            initial_topics,
            reconnect_policy,
            first_connection_epoch,
            heartbeat_interval: HEARTBEAT_INTERVAL,
            futures_read_idle_timeout: FUTURES_READ_IDLE_TIMEOUT,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrakenSessionCommand {
    Subscribe { topics: Vec<KrakenWsTopic> },
    Unsubscribe { topics: Vec<KrakenWsTopic> },
    Reconnect,
}

#[derive(Debug, Error)]
pub enum KrakenSessionError {
    #[error("Kraken WebSocket URL must use ws or wss")]
    InvalidUrl,
    #[error("Kraken session requires at least one topic")]
    EmptyTopics,
    #[error("Kraken session topic belongs to the wrong market route")]
    WrongRoute,
    #[error("Kraken session request identity exhausted")]
    RequestIdExhausted,
    #[error("Kraken subscription acknowledgement could not be attributed")]
    UnattributedSubscriptionAcknowledgement,
    #[error("Kraken subscription was rejected")]
    SubscriptionRejected,
    #[error(transparent)]
    ReconnectPolicy(#[from] ReconnectPolicyError),
    #[error(transparent)]
    ConnectionEpoch(#[from] ConnectionEpochError),
}

pub async fn run_session(
    config: KrakenSessionConfig,
    commands: mpsc::Receiver<KrakenSessionCommand>,
    events: mpsc::Sender<PublicSessionEvent>,
) -> Result<(), SessionFailure<KrakenSessionError>> {
    let session = KrakenSession {
        active_topics: config.initial_topics.clone(),
        config,
        active_topic_keys: HashSet::new(),
        next_request_id: 1,
    };
    crate::venue::public_session::run_session(session, commands, events).await
}

struct KrakenSession {
    config: KrakenSessionConfig,
    active_topics: Vec<KrakenWsTopic>,
    active_topic_keys: HashSet<String>,
    next_request_id: u64,
}

/// Spot acknowledges by request id, futures by the topic's acknowledgement key.
struct PendingKey {
    request_id: u64,
    acknowledgement_key: String,
    subscription_id: String,
}

impl KrakenSession {
    fn send_topics(
        &mut self,
        requests: &mut Vec<Request<PendingKey>>,
        topics: &[KrakenWsTopic],
        subscribe: bool,
    ) -> Result<(), KrakenSessionError> {
        for topic in topics {
            let request_id = self.next_request_id;
            self.next_request_id = request_id
                .checked_add(1)
                .ok_or(KrakenSessionError::RequestIdExhausted)?;
            let subscription_id = topic.subscription_id();
            requests.push(Request {
                text: topic.request(subscribe, request_id).to_string(),
                key: PendingKey {
                    request_id,
                    acknowledgement_key: topic.acknowledgement_key(),
                    subscription_id: subscription_id.clone(),
                },
                topics: vec![subscription_id],
                subscribe,
            });
        }
        Ok(())
    }

    fn remove_pending(
        &self,
        pending: &mut VecDeque<PendingRequest<PendingKey>>,
        request_id: Option<u64>,
        acknowledgement_key: Option<&str>,
        subscribe: Option<bool>,
    ) -> Result<PendingRequest<PendingKey>, KrakenSessionError> {
        match self.config.route {
            KrakenWsRoute::Spot => request_id.and_then(|request_id| {
                take_request(pending, |key, operation| {
                    key.request_id == request_id
                        && subscribe.is_none_or(|subscribe| operation == subscribe)
                })
            }),
            KrakenWsRoute::Futures => acknowledgement_key.and_then(|ack| {
                take_request(pending, |key, operation| {
                    key.acknowledgement_key == ack
                        && subscribe.is_none_or(|subscribe| operation == subscribe)
                })
            }),
        }
        .ok_or(KrakenSessionError::UnattributedSubscriptionAcknowledgement)
    }

    fn ping(&mut self) -> Ping {
        Ping {
            message: match self.config.route {
                KrakenWsRoute::Spot => Message::text(SPOT_HEARTBEAT_MESSAGE.to_owned()),
                KrakenWsRoute::Futures => Message::Ping(Bytes::new()),
            },
            request_id: None,
        }
    }
}

impl SessionVenue for KrakenSession {
    const NAME: &'static str = "Kraken";
    const WS_PONG_ANSWERS_PING: bool = true;

    type Command = KrakenSessionCommand;
    type RequestKey = PendingKey;
    type Error = KrakenSessionError;

    fn first_connection_epoch(&self) -> u64 {
        self.config.first_connection_epoch
    }

    fn reconnect_policy(&self) -> ReconnectPolicy {
        self.config.reconnect_policy
    }

    fn healthy_retry_after(&self) -> Option<Duration> {
        (self.config.route == KrakenWsRoute::Spot).then_some(HEALTHY_SESSION_RESET_AFTER)
    }

    async fn connection_target(
        &mut self,
        _connection_epoch: u64,
    ) -> Result<SessionTarget<Self>, Self::Error> {
        let (heartbeat, read_idle_timeout) = match self.config.route {
            KrakenWsRoute::Spot => (
                Some(Heartbeat {
                    interval: self.config.heartbeat_interval,
                    timeout: HEARTBEAT_TIMEOUT,
                    ping: Self::ping,
                }),
                None,
            ),
            KrakenWsRoute::Futures => (
                Some(Heartbeat {
                    interval: self.config.heartbeat_interval,
                    // A silent connection reaches its read-idle bound before the
                    // ping's own deadline. A connection still receiving frames
                    // renews that bound, so an unanswered ping then replaces it
                    // when its deadline passes. Sending a ping does not extend
                    // the time allowed without a received frame.
                    timeout: self.config.futures_read_idle_timeout,
                    ping: Self::ping,
                }),
                Some(self.config.futures_read_idle_timeout),
            ),
        };
        Ok(SessionTarget {
            url: self.config.url.clone(),
            deflate: super::declaration::DECLARATION.public_deflate,
            headers: &[],
            heartbeat,
            read_idle_timeout,
            lifetime: None,
        })
    }

    fn open_connection(
        &mut self,
        requests: &mut Vec<Request<PendingKey>>,
    ) -> Result<(), Self::Error> {
        self.active_topic_keys = self
            .active_topics
            .iter()
            .map(KrakenWsTopic::subscription_id)
            .collect();
        self.next_request_id = 1;
        let topics = self.active_topics.clone();
        self.send_topics(requests, &topics, true)
    }

    fn command(
        &mut self,
        command: KrakenSessionCommand,
        _queued: &mut mpsc::Receiver<KrakenSessionCommand>,
        requests: &mut Vec<Request<PendingKey>>,
    ) -> Result<Option<String>, Self::Error> {
        let route = self.config.route;
        match command {
            KrakenSessionCommand::Subscribe { topics } => {
                let topics = dedupe_topics(topics, KrakenWsTopic::subscription_id)
                    .into_iter()
                    .filter(|topic| topic.route == route)
                    .filter(|topic| self.active_topic_keys.insert(topic.subscription_id()))
                    .collect::<Vec<_>>();
                self.active_topics.extend(topics.iter().cloned());
                self.send_topics(requests, &topics, true)?;
            }
            KrakenSessionCommand::Unsubscribe { topics } => {
                let topics = dedupe_topics(topics, KrakenWsTopic::subscription_id)
                    .into_iter()
                    .filter(|topic| topic.route == route)
                    .filter(|topic| self.active_topic_keys.remove(&topic.subscription_id()))
                    .collect::<Vec<_>>();
                let keys = &self.active_topic_keys;
                self.active_topics
                    .retain(|active| keys.contains(&active.subscription_id()));
                self.send_topics(requests, &topics, false)?;
            }
            KrakenSessionCommand::Reconnect => {
                return Ok(Some("decoder requested a fresh snapshot".to_owned()));
            }
        }
        Ok(None)
    }

    fn classify(
        &mut self,
        connection_epoch: u64,
        text: &str,
        pending: &mut VecDeque<PendingRequest<PendingKey>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        Ok(match classify_control_frame(self.config.route, text) {
            KrakenControlFrame::SubscriptionSuccess {
                request_id,
                acknowledgement_key,
                subscribe,
            } => Control::Acknowledged {
                topics: self
                    .remove_pending(
                        pending,
                        request_id,
                        acknowledgement_key.as_deref(),
                        Some(subscribe),
                    )?
                    .acknowledged_topics(),
                unattributed: Vec::new(),
            },
            KrakenControlFrame::SubscriptionFailure {
                request_id,
                acknowledgement_key,
                message,
            } => {
                let request =
                    self.remove_pending(pending, request_id, acknowledgement_key.as_deref(), None)?;
                let rejected = request.key.subscription_id;
                self.active_topic_keys.remove(&rejected);
                self.active_topics
                    .retain(|topic| topic.subscription_id() != rejected);
                tracing::warn!(
                    venue = "kraken",
                    connection_epoch,
                    subscription_id = %rejected,
                    detail = %message,
                    "Kraken rejected a subscription; dropping the topic from this session"
                );
                // The rejection is the topic's own; the session and its other
                // topics stay up.
                Control::Refused {
                    topics: request.topics,
                    detail: message,
                    still_healthy: !pending.iter().any(PendingRequest::awaiting_acknowledgement)
                        && !self.active_topics.is_empty(),
                    acknowledged: Vec::new(),
                }
            }
            KrakenControlFrame::Pong => Control::Pong { request_id: None },
            KrakenControlFrame::Heartbeat => Control::Ignored,
            KrakenControlFrame::Data => Control::Data,
        })
    }

    fn subscription_timeout_error(&self) -> Option<Self::Error> {
        Some(KrakenSessionError::SubscriptionRejected)
    }

    fn is_rate_limit_close(code: u16) -> bool {
        matches!(code, 1008 | 1013 | 4003)
    }

    fn close_detail(frame: Option<&CloseFrame>) -> String {
        close_detail_with_reason(frame)
    }
}
