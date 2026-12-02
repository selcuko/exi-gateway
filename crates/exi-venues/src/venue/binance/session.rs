use std::collections::{HashSet, VecDeque};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::mpsc;

use crate::venue::public_session::{
    dedupe_named_topics, take_request, Control, PendingRequest, PublicSessionEvent, Request,
    SessionBackoff, SessionFailure, SessionTarget, SessionVenue,
};
use crate::venue::{
    ConnectionEpoch, ConnectionEpochError, ReconnectPolicy, ReconnectPolicyError,
    DEFAULT_RECONNECT_CAP_MS,
};

use super::{classify_subscription_ack, BinanceSubscriptionAck};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceSessionConfig {
    pub url: String,
    pub boot_topics: Vec<String>,
    pub initial_hot_topics: Vec<String>,
    pub reconnect_policy: ReconnectPolicy,
    pub read_idle_timeout: Duration,
    pub first_connection_epoch: u64,
}

impl BinanceSessionConfig {
    pub fn new(
        url: String,
        boot_topics: Vec<String>,
        initial_hot_topics: Vec<String>,
        reconnect_floor_ms: u64,
        read_idle_timeout: Duration,
        first_connection_epoch: u64,
    ) -> Result<Self, BinanceSessionError> {
        let parsed = url::Url::parse(&url).map_err(|_| BinanceSessionError::InvalidUrl)?;
        if !matches!(parsed.scheme(), "ws" | "wss") {
            return Err(BinanceSessionError::InvalidUrl);
        }
        if read_idle_timeout.is_zero() {
            return Err(BinanceSessionError::ZeroReadIdleTimeout);
        }
        ConnectionEpoch::new(first_connection_epoch)?;
        let reconnect_policy = ReconnectPolicy::new(reconnect_floor_ms, DEFAULT_RECONNECT_CAP_MS)?;
        Ok(Self {
            url,
            boot_topics: dedupe_named_topics(boot_topics),
            initial_hot_topics: dedupe_named_topics(initial_hot_topics),
            reconnect_policy,
            read_idle_timeout,
            first_connection_epoch,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BinanceSessionCommand {
    Subscribe { topics: Vec<String> },
    Unsubscribe { topics: Vec<String> },
}

#[derive(Debug, Error)]
pub enum BinanceSessionError {
    #[error("Binance WebSocket URL must use ws or wss")]
    InvalidUrl,
    #[error("Binance read-idle timeout must be nonzero")]
    ZeroReadIdleTimeout,
    #[error(transparent)]
    ReconnectPolicy(#[from] ReconnectPolicyError),
    #[error(transparent)]
    ConnectionEpoch(#[from] ConnectionEpochError),
}

pub async fn run_session(
    config: BinanceSessionConfig,
    commands: mpsc::Receiver<BinanceSessionCommand>,
    events: mpsc::Sender<PublicSessionEvent>,
) -> Result<(), SessionFailure<BinanceSessionError>> {
    let boot_topics = config.boot_topics.iter().cloned().collect::<HashSet<_>>();
    let active_hot_topics = config
        .initial_hot_topics
        .iter()
        .filter(|topic| !boot_topics.contains(*topic))
        .cloned()
        .collect();
    let session = BinanceSession {
        config,
        boot_topics,
        active_hot_topics,
        active_topic_keys: HashSet::new(),
        next_request_id: 1,
    };
    crate::venue::public_session::run_session(session, commands, events).await
}

struct BinanceSession {
    config: BinanceSessionConfig,
    boot_topics: HashSet<String>,
    active_hot_topics: Vec<String>,
    active_topic_keys: HashSet<String>,
    next_request_id: u64,
}

impl BinanceSession {
    fn next_request_id(&mut self) -> u64 {
        let request_id = self.next_request_id;
        self.next_request_id = request_id.saturating_add(1);
        request_id
    }

    fn control(&mut self, requests: &mut Vec<Request<u64>>, method: &str, topics: Vec<String>) {
        let request_id = self.next_request_id();
        let text = serde_json::json!({
            "method": method,
            "params": topics.clone(),
            "id": request_id,
        })
        .to_string();
        requests.push(Request {
            text,
            key: request_id,
            subscribe: method == "SUBSCRIBE",
            topics,
        });
    }
}

impl SessionVenue for BinanceSession {
    const NAME: &'static str = "Binance";
    const BACKOFF: SessionBackoff = SessionBackoff::ClearOnConnect;

    type Command = BinanceSessionCommand;
    type RequestKey = u64;
    type Error = BinanceSessionError;

    fn first_connection_epoch(&self) -> u64 {
        self.config.first_connection_epoch
    }

    fn unattributed_topics(&self) -> Vec<String> {
        self.config.boot_topics.clone()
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
            heartbeat: None,
            read_idle_timeout: Some(self.config.read_idle_timeout),
            lifetime: None,
        })
    }

    fn open_connection(&mut self, requests: &mut Vec<Request<u64>>) -> Result<(), Self::Error> {
        self.next_request_id = 1;
        self.active_topic_keys = self.active_hot_topics.iter().cloned().collect();
        let request_id = self.next_request_id();
        requests.push(Request {
            text: combined_property_payload(request_id),
            key: request_id,
            topics: Vec::new(),
            subscribe: false,
        });
        if !self.active_hot_topics.is_empty() {
            self.control(requests, "SUBSCRIBE", self.active_hot_topics.clone());
        }
        Ok(())
    }

    fn command(
        &mut self,
        first: BinanceSessionCommand,
        queued: &mut mpsc::Receiver<BinanceSessionCommand>,
        requests: &mut Vec<Request<u64>>,
    ) -> Result<Option<String>, Self::Error> {
        let before_topics = self.active_hot_topics.clone();
        let before_topic_keys = self.active_topic_keys.clone();
        let mut ready = vec![first];
        while let Ok(command) = queued.try_recv() {
            ready.push(command);
        }
        for command in ready {
            match command {
                BinanceSessionCommand::Subscribe { topics } => {
                    for topic in dedupe_named_topics(topics) {
                        if !self.boot_topics.contains(&topic)
                            && self.active_topic_keys.insert(topic.clone())
                        {
                            self.active_hot_topics.push(topic);
                        }
                    }
                }
                BinanceSessionCommand::Unsubscribe { topics } => {
                    for topic in dedupe_named_topics(topics) {
                        self.active_topic_keys.remove(&topic);
                    }
                    let keys = &self.active_topic_keys;
                    self.active_hot_topics.retain(|topic| keys.contains(topic));
                }
            }
        }
        let removed = before_topics
            .into_iter()
            .filter(|topic| !self.active_topic_keys.contains(topic))
            .collect::<Vec<_>>();
        let added = self
            .active_hot_topics
            .iter()
            .filter(|topic| !before_topic_keys.contains(*topic))
            .cloned()
            .collect::<Vec<_>>();
        if !removed.is_empty() {
            self.control(requests, "UNSUBSCRIBE", removed);
        }
        if !added.is_empty() {
            self.control(requests, "SUBSCRIBE", added);
        }
        Ok(None)
    }

    fn classify(
        &mut self,
        _connection_epoch: u64,
        text: &str,
        pending: &mut VecDeque<PendingRequest<u64>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        Ok(match classify_subscription_ack(text) {
            BinanceSubscriptionAck::Success { request_id } => Control::Acknowledged {
                topics: take_request(pending, |key, _| *key == request_id)
                    .map(PendingRequest::acknowledged_topics)
                    .unwrap_or_default(),
                unattributed: Vec::new(),
            },
            BinanceSubscriptionAck::Failure {
                request_id,
                message,
                ..
            } => Control::Refused {
                topics: request_id
                    .and_then(|request_id| take_request(pending, |key, _| *key == request_id))
                    .map(|request| request.topics)
                    .unwrap_or_default(),
                detail: message,
                still_healthy: false,
                acknowledged: Vec::new(),
            },
            BinanceSubscriptionAck::Data => Control::Data,
        })
    }
}

fn combined_property_payload(request_id: u64) -> String {
    serde_json::json!({
        "method": "SET_PROPERTY",
        "params": ["combined", true],
        "id": request_id,
    })
    .to_string()
}
