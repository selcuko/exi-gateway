use std::collections::{HashSet, VecDeque};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::venue::public_session::{
    dedupe_topics, take_request, Control, Heartbeat, PendingRequest, Ping, PublicSessionEvent,
    Request, SessionFailure, SessionTarget, SessionVenue,
};
use crate::venue::{
    ConnectionEpoch, ConnectionEpochError, ReconnectPolicy, ReconnectPolicyError,
    DEFAULT_RECONNECT_CAP_MS,
};

use super::{
    classify_control_frame, subscription_request, OkxControlFrame, OkxWsTopic,
    MAX_ARGS_PER_SUBSCRIBE,
};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OkxSessionConfig {
    pub url: String,
    pub initial_topics: Vec<OkxWsTopic>,
    pub reconnect_policy: ReconnectPolicy,
    pub first_connection_epoch: u64,
}

impl OkxSessionConfig {
    pub fn new(
        url: String,
        initial_topics: Vec<OkxWsTopic>,
        reconnect_floor_ms: u64,
        first_connection_epoch: u64,
    ) -> Result<Self, OkxSessionError> {
        let parsed = url::Url::parse(&url).map_err(|_| OkxSessionError::InvalidUrl)?;
        if !matches!(parsed.scheme(), "ws" | "wss") {
            return Err(OkxSessionError::InvalidUrl);
        }
        let initial_topics = dedupe_topics(initial_topics, OkxWsTopic::clone);
        if initial_topics.is_empty() {
            return Err(OkxSessionError::EmptyTopics);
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
pub enum OkxSessionCommand {
    Subscribe { topics: Vec<OkxWsTopic> },
    Unsubscribe { topics: Vec<OkxWsTopic> },
}

#[derive(Debug, Error)]
pub enum OkxSessionError {
    #[error("OKX WebSocket URL must use ws or wss")]
    InvalidUrl,
    #[error("OKX session requires at least one topic")]
    EmptyTopics,
    #[error(transparent)]
    ReconnectPolicy(#[from] ReconnectPolicyError),
    #[error(transparent)]
    ConnectionEpoch(#[from] ConnectionEpochError),
}

pub async fn run_session(
    config: OkxSessionConfig,
    commands: mpsc::Receiver<OkxSessionCommand>,
    events: mpsc::Sender<PublicSessionEvent>,
) -> Result<(), SessionFailure<OkxSessionError>> {
    let session = OkxSession {
        active_topics: config.initial_topics.clone(),
        config,
        active_topic_keys: HashSet::new(),
        next_request_id: 1,
    };
    crate::venue::public_session::run_session(session, commands, events).await
}

struct OkxSession {
    config: OkxSessionConfig,
    active_topics: Vec<OkxWsTopic>,
    active_topic_keys: HashSet<OkxWsTopic>,
    next_request_id: u64,
}

/// OKX acknowledges each argument of a request separately.
struct PendingKey {
    request_id: String,
    arguments: Vec<(serde_json::Value, bool)>,
}

impl OkxSession {
    fn control_batches(
        &mut self,
        requests: &mut Vec<Request<PendingKey>>,
        operation: &'static str,
        topics: Vec<OkxWsTopic>,
    ) {
        for batch in topics.chunks(MAX_ARGS_PER_SUBSCRIBE) {
            let request_id = format!(
                "{}{}",
                if operation == "subscribe" { "s" } else { "u" },
                self.next_request_id
            );
            self.next_request_id = self.next_request_id.saturating_add(1);
            requests.push(Request {
                text: subscription_request(operation, &request_id, batch).to_string(),
                key: PendingKey {
                    request_id,
                    arguments: batch
                        .iter()
                        .map(|topic| (topic.argument(), false))
                        .collect(),
                },
                topics: batch.iter().map(OkxWsTopic::subscription_id).collect(),
                subscribe: operation == "subscribe",
            });
        }
    }

    fn ping(&mut self) -> Ping {
        Ping {
            message: Message::text("ping".to_owned()),
            request_id: None,
        }
    }
}

impl SessionVenue for OkxSession {
    const NAME: &'static str = "OKX";

    type Command = OkxSessionCommand;
    type RequestKey = PendingKey;
    type Error = OkxSessionError;

    fn first_connection_epoch(&self) -> u64 {
        self.config.first_connection_epoch
    }

    fn reconnect_policy(&self) -> ReconnectPolicy {
        self.config.reconnect_policy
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

    fn open_connection(
        &mut self,
        requests: &mut Vec<Request<PendingKey>>,
    ) -> Result<(), Self::Error> {
        self.next_request_id = 1;
        self.active_topic_keys = self.active_topics.iter().cloned().collect();
        self.control_batches(requests, "subscribe", self.active_topics.clone());
        Ok(())
    }

    fn command(
        &mut self,
        command: OkxSessionCommand,
        _queued: &mut mpsc::Receiver<OkxSessionCommand>,
        requests: &mut Vec<Request<PendingKey>>,
    ) -> Result<Option<String>, Self::Error> {
        match command {
            OkxSessionCommand::Subscribe { topics } => {
                let topics = dedupe_topics(topics, OkxWsTopic::clone)
                    .into_iter()
                    .filter(|topic| self.active_topic_keys.insert(topic.clone()))
                    .collect::<Vec<_>>();
                self.active_topics.extend(topics.iter().cloned());
                self.control_batches(requests, "subscribe", topics);
            }
            OkxSessionCommand::Unsubscribe { topics } => {
                let topics = dedupe_topics(topics, OkxWsTopic::clone)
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
        pending: &mut VecDeque<PendingRequest<PendingKey>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        Ok(match classify_control_frame(text) {
            OkxControlFrame::SubscriptionSuccess {
                request_id: None, ..
            } => {
                // Every request we send is labelled. Retiring the oldest request
                // on an unlabelled acknowledgement could falsely report health.
                tracing::warn!(
                    "OKX subscription acknowledgement omitted its request id; refusing to attribute it"
                );
                Control::Ignored
            }
            OkxControlFrame::SubscriptionSuccess {
                request_id: Some(request_id),
                argument,
            } => Control::Acknowledged {
                topics: acknowledge_pending(pending, &request_id, argument.as_ref())
                    .map(PendingRequest::acknowledged_topics)
                    .unwrap_or_default(),
                unattributed: Vec::new(),
            },
            OkxControlFrame::SubscriptionFailure {
                request_id,
                argument,
                message,
            } => {
                let refused = argument
                    .as_ref()
                    .and_then(|argument| refuse_argument(pending, request_id.as_deref(), argument));
                let matched_argument = refused.is_some();
                let mut acknowledged = Vec::new();
                let topics = if let Some((refused, completed)) = refused {
                    acknowledged = completed
                        .map(PendingRequest::acknowledged_topics)
                        .unwrap_or_default();
                    self.active_topics.retain(|topic| {
                        if topic.subscription_id() == refused {
                            self.active_topic_keys.remove(topic);
                            false
                        } else {
                            true
                        }
                    });
                    vec![refused]
                } else {
                    request_id
                        .as_deref()
                        .and_then(|request_id| {
                            take_request(pending, |key, _| key.request_id == request_id)
                        })
                        .map(|request| request.topics)
                        .unwrap_or_default()
                };
                Control::Refused {
                    acknowledged,
                    still_healthy: matched_argument
                        && !pending.iter().any(PendingRequest::awaiting_acknowledgement)
                        && !self.active_topics.is_empty(),
                    topics,
                    detail: message,
                }
            }
            OkxControlFrame::Pong => Control::Pong { request_id: None },
            OkxControlFrame::Notice { message } => {
                Control::Reconnect(format!("upstream notice requested reconnect: {message}"))
            }
            OkxControlFrame::Data => Control::Data,
        })
    }
}

fn refuse_argument(
    pending: &mut VecDeque<PendingRequest<PendingKey>>,
    request_id: Option<&str>,
    argument: &serde_json::Value,
) -> Option<(String, Option<PendingRequest<PendingKey>>)> {
    let request_index = pending.iter().position(|request| {
        request_id.is_none_or(|id| request.key.request_id == id)
            && request
                .key
                .arguments
                .iter()
                .any(|(pending, _)| pending == argument)
    })?;
    let request = &mut pending[request_index];
    let index = request
        .key
        .arguments
        .iter()
        .position(|(pending, _)| pending == argument)
        .expect("refused argument belongs to the matched request");
    request.key.arguments.remove(index);
    let topic = request.topics.remove(index);
    let completed = take_completed_request(pending, request_index);
    Some((topic, completed))
}

fn acknowledge_pending(
    pending: &mut VecDeque<PendingRequest<PendingKey>>,
    request_id: &str,
    argument: Option<&serde_json::Value>,
) -> Option<PendingRequest<PendingKey>> {
    let argument = argument?;
    let index = pending
        .iter()
        .position(|request| request.key.request_id == request_id)?;
    let (_, acknowledged) = pending[index]
        .key
        .arguments
        .iter_mut()
        .find(|(pending, _)| pending == argument)?;
    *acknowledged = true;
    take_completed_request(pending, index)
}

fn take_completed_request(
    pending: &mut VecDeque<PendingRequest<PendingKey>>,
    index: usize,
) -> Option<PendingRequest<PendingKey>> {
    if pending[index]
        .key
        .arguments
        .iter()
        .all(|(_, acknowledged)| *acknowledged)
    {
        pending.remove(index)
    } else {
        None
    }
}
