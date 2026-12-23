use std::collections::{HashSet, VecDeque};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::venue::public_session::{
    dedupe_named_topics, take_request, Control, Heartbeat, PendingRequest, Ping,
    PublicSessionEvent, Request, SessionFailure, SessionTarget, SessionVenue,
    HEALTHY_SESSION_RESET_AFTER,
};
use crate::venue::{
    ConnectionEpoch, ConnectionEpochError, ReconnectPolicy, ReconnectPolicyError,
    DEFAULT_RECONNECT_CAP_MS,
};

use super::{classify_control_frame, BybitControlFrame, MAX_ARGS_PER_SUBSCRIBE};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BybitSessionConfig {
    pub url: String,
    pub initial_topics: Vec<String>,
    pub reconnect_policy: ReconnectPolicy,
    pub first_connection_epoch: u64,
}

impl BybitSessionConfig {
    pub fn new(
        url: String,
        initial_topics: Vec<String>,
        reconnect_floor_ms: u64,
        first_connection_epoch: u64,
    ) -> Result<Self, BybitSessionError> {
        let parsed = url::Url::parse(&url).map_err(|_| BybitSessionError::InvalidUrl)?;
        if !matches!(parsed.scheme(), "ws" | "wss") {
            return Err(BybitSessionError::InvalidUrl);
        }
        let initial_topics = dedupe_named_topics(initial_topics);
        if initial_topics.is_empty() {
            return Err(BybitSessionError::EmptyTopics);
        }
        ConnectionEpoch::new(first_connection_epoch)?;
        let reconnect_policy = ReconnectPolicy::new(reconnect_floor_ms, DEFAULT_RECONNECT_CAP_MS)?;
        Ok(Self {
            url,
            initial_topics,
            reconnect_policy,
            first_connection_epoch,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BybitSessionCommand {
    Subscribe { topics: Vec<String> },
    Unsubscribe { topics: Vec<String> },
}

#[derive(Debug, Error)]
pub enum BybitSessionError {
    #[error("Bybit WebSocket URL must use ws or wss")]
    InvalidUrl,
    #[error("Bybit session requires at least one topic")]
    EmptyTopics,
    #[error(transparent)]
    ReconnectPolicy(#[from] ReconnectPolicyError),
    #[error(transparent)]
    ConnectionEpoch(#[from] ConnectionEpochError),
}

pub async fn run_session(
    config: BybitSessionConfig,
    commands: mpsc::Receiver<BybitSessionCommand>,
    events: mpsc::Sender<PublicSessionEvent>,
) -> Result<(), SessionFailure<BybitSessionError>> {
    let session = BybitSession {
        active_topics: config.initial_topics.clone(),
        config,
        active_topic_keys: HashSet::new(),
        next_request_id: 1,
    };
    crate::venue::public_session::run_session(session, commands, events).await
}

struct BybitSession {
    config: BybitSessionConfig,
    active_topics: Vec<String>,
    active_topic_keys: HashSet<String>,
    next_request_id: u64,
}

impl BybitSession {
    fn next_request_id(&mut self) -> u64 {
        let request_id = self.next_request_id;
        self.next_request_id = request_id.saturating_add(1);
        request_id
    }

    fn control_batches(
        &mut self,
        requests: &mut Vec<Request<String>>,
        operation: &'static str,
        topics: Vec<String>,
    ) {
        for batch in topics.chunks(MAX_ARGS_PER_SUBSCRIBE) {
            let request_id = format!("{operation}-{}", self.next_request_id());
            let payload = serde_json::json!({
                "op": operation,
                "args": batch,
                "req_id": request_id.clone(),
            });
            requests.push(Request {
                text: payload.to_string(),
                key: request_id,
                topics: batch.to_vec(),
                subscribe: operation == "subscribe",
            });
        }
    }

    fn ping(&mut self) -> Ping {
        let request_id = format!("ping-{}", self.next_request_id());
        let payload = serde_json::json!({"op": "ping", "req_id": request_id.clone()});
        Ping {
            message: Message::text(payload.to_string()),
            request_id: Some(request_id),
        }
    }
}

impl SessionVenue for BybitSession {
    const NAME: &'static str = "Bybit";

    type Command = BybitSessionCommand;
    type RequestKey = String;
    type Error = BybitSessionError;

    fn first_connection_epoch(&self) -> u64 {
        self.config.first_connection_epoch
    }

    fn reconnect_policy(&self) -> ReconnectPolicy {
        self.config.reconnect_policy
    }

    /// Both public Bybit routes, spot and futures, start a fresh sequence
    /// after sustained service.
    fn healthy_retry_after(&self) -> Option<Duration> {
        Some(HEALTHY_SESSION_RESET_AFTER)
    }

    async fn connection_target(
        &mut self,
        _connection_epoch: u64,
    ) -> Result<SessionTarget<Self>, Self::Error> {
        Ok(SessionTarget {
            url: self.config.url.clone(),
            deflate: super::declaration::DECLARATION.public_deflate,
            headers: &[],
            heartbeat: Some(Heartbeat {
                interval: HEARTBEAT_INTERVAL,
                timeout: HEARTBEAT_TIMEOUT,
                ping: Self::ping,
            }),
            read_idle_timeout: None,
            lifetime: None,
        })
    }

    fn open_connection(&mut self, requests: &mut Vec<Request<String>>) -> Result<(), Self::Error> {
        self.next_request_id = 1;
        self.active_topic_keys = self.active_topics.iter().cloned().collect();
        self.control_batches(requests, "subscribe", self.active_topics.clone());
        Ok(())
    }

    fn command(
        &mut self,
        command: BybitSessionCommand,
        _queued: &mut mpsc::Receiver<BybitSessionCommand>,
        requests: &mut Vec<Request<String>>,
    ) -> Result<Option<String>, Self::Error> {
        match command {
            BybitSessionCommand::Subscribe { topics } => {
                let topics = dedupe_named_topics(topics)
                    .into_iter()
                    .filter(|topic| self.active_topic_keys.insert(topic.clone()))
                    .collect::<Vec<_>>();
                self.active_topics.extend(topics.iter().cloned());
                self.control_batches(requests, "subscribe", topics);
            }
            BybitSessionCommand::Unsubscribe { topics } => {
                let topics = dedupe_named_topics(topics)
                    .into_iter()
                    .filter(|topic| self.active_topic_keys.remove(topic))
                    .collect::<Vec<_>>();
                let keys = &self.active_topic_keys;
                self.active_topics.retain(|topic| keys.contains(topic));
                self.control_batches(requests, "unsubscribe", topics);
            }
        }
        Ok(None)
    }

    fn classify(
        &mut self,
        _connection_epoch: u64,
        text: &str,
        pending: &mut VecDeque<PendingRequest<String>>,
        requests: &mut Vec<Request<String>>,
    ) -> Result<Control, Self::Error> {
        Ok(match classify_control_frame(text) {
            BybitControlFrame::SubscriptionSuccess {
                request_id,
                subscribe,
            } => {
                let request = remove_pending(pending, request_id.as_deref());
                let attributed = request_id.is_some() && request.is_some();
                Control::Acknowledged {
                    topics: if attributed && subscribe {
                        request
                            .map(PendingRequest::acknowledged_topics)
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    },
                    unattributed: if !attributed && subscribe {
                        self.active_topics.clone()
                    } else {
                        Vec::new()
                    },
                }
            }
            BybitControlFrame::SubscriptionFailure {
                request_id,
                message,
            } => {
                let request = remove_pending(pending, request_id.as_deref());
                let mut topics = Vec::new();
                let mut attributed = request_id.is_some();
                if let Some(request) = request {
                    topics = request.topics;
                    if request.key.starts_with("subscribe-") {
                        let named = message
                            .split(|character: char| {
                                !character.is_ascii_alphanumeric()
                                    && character != '.'
                                    && character != '_'
                            })
                            .collect::<HashSet<_>>();
                        let dropped = topics
                            .iter()
                            .filter(|topic| named.contains(topic.as_str()))
                            .cloned()
                            .collect::<Vec<_>>();
                        if !dropped.is_empty() {
                            attributed = true;
                            for topic in &dropped {
                                self.active_topic_keys.remove(topic);
                            }
                            self.active_topics
                                .retain(|topic| self.active_topic_keys.contains(topic));
                            let retry = topics
                                .into_iter()
                                .filter(|topic| self.active_topic_keys.contains(topic))
                                .collect();
                            self.control_batches(requests, "subscribe", retry);
                            topics = dropped;
                        }
                    }
                }
                Control::Refused {
                    topics: if attributed { topics } else { Vec::new() },
                    detail: message,
                    still_healthy: false,
                    acknowledged: Vec::new(),
                }
            }
            BybitControlFrame::Pong { request_id } => Control::Pong { request_id },
            BybitControlFrame::Disconnect { message } => {
                Control::Reconnect(format!("upstream requested disconnect: {message}"))
            }
            BybitControlFrame::Data => Control::Data,
        })
    }
}

/// An acknowledgement without a request id retires the oldest request.
fn remove_pending(
    pending: &mut VecDeque<PendingRequest<String>>,
    request_id: Option<&str>,
) -> Option<PendingRequest<String>> {
    match request_id {
        Some(request_id) => take_request(pending, |key, _| key == request_id),
        None => pending.pop_front(),
    }
}
