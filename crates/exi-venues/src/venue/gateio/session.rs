use crate::clock::{epoch_ms_now, ExiClockError};
use crate::venue::public_session::{
    dedupe_topics, take_request, Control, PendingRequest, Request, SessionFailure, SessionTarget,
    SessionVenue,
};
use crate::venue::{
    ConnectionEpoch, ConnectionEpochError, ReconnectPolicy, ReconnectPolicyError,
    DEFAULT_RECONNECT_CAP_MS,
};
use std::collections::{HashSet, VecDeque};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::mpsc;

use super::{classify_control_frame, GateControlFrame, GateWsRoute, GateWsTopic};

const READ_IDLE_TIMEOUT: Duration = Duration::from_secs(45);
const FUTURES_HEADERS: &[(&str, &str)] = &[("x-gate-size-decimal", "1")];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateSessionConfig {
    pub url: String,
    pub route: GateWsRoute,
    pub initial_topics: Vec<GateWsTopic>,
    pub reconnect_policy: ReconnectPolicy,
    pub first_connection_epoch: u64,
}

impl GateSessionConfig {
    pub fn new(
        url: String,
        route: GateWsRoute,
        initial_topics: Vec<GateWsTopic>,
        reconnect_floor_ms: u64,
        first_connection_epoch: u64,
    ) -> Result<Self, GateSessionError> {
        let parsed = url::Url::parse(&url).map_err(|_| GateSessionError::InvalidUrl)?;
        if !matches!(parsed.scheme(), "ws" | "wss") {
            return Err(GateSessionError::InvalidUrl);
        }
        let initial_topics = dedupe_topics(initial_topics, GateWsTopic::subscription_id);
        if initial_topics.is_empty() || initial_topics.iter().any(|topic| topic.route != route) {
            return Err(GateSessionError::InvalidTopics);
        }
        ConnectionEpoch::new(first_connection_epoch)?;
        let reconnect_policy = ReconnectPolicy::new(reconnect_floor_ms, DEFAULT_RECONNECT_CAP_MS)?;
        Ok(Self {
            url,
            route,
            initial_topics,
            reconnect_policy,
            first_connection_epoch,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateSessionCommand {
    Subscribe { topics: Vec<GateWsTopic> },
    Unsubscribe { topics: Vec<GateWsTopic> },
}

#[derive(Debug, Error)]
pub enum GateSessionError {
    #[error("Gate WebSocket URL must use ws or wss")]
    InvalidUrl,
    #[error("Gate session requires topics for exactly one route")]
    InvalidTopics,
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    ReconnectPolicy(#[from] ReconnectPolicyError),
    #[error(transparent)]
    ConnectionEpoch(#[from] ConnectionEpochError),
}

pub async fn run_session(
    config: GateSessionConfig,
    commands: mpsc::Receiver<GateSessionCommand>,
    events: mpsc::Sender<crate::venue::public_session::PublicSessionEvent>,
) -> Result<(), SessionFailure<GateSessionError>> {
    let session = GateSession {
        active_topics: config.initial_topics.clone(),
        config,
        active_topic_keys: HashSet::new(),
    };
    crate::venue::public_session::run_session(session, commands, events).await
}

struct GateSession {
    config: GateSessionConfig,
    active_topics: Vec<GateWsTopic>,
    active_topic_keys: HashSet<String>,
}

impl GateSession {
    fn control(
        &self,
        requests: &mut Vec<Request<String>>,
        event: &'static str,
        topics: Vec<GateWsTopic>,
    ) -> Result<(), GateSessionError> {
        let time = epoch_ms_now()?.div_euclid(1_000);
        for topic in topics {
            let key = topic.subscription_id();
            let reported_topic = key.clone();
            requests.push(Request {
                text: serde_json::json!({
                    "time": time,
                    "channel": topic.channel,
                    "event": event,
                    "payload": topic.payload,
                })
                .to_string(),
                key,
                topics: vec![reported_topic],
                subscribe: event == "subscribe",
            });
        }
        Ok(())
    }
}

impl SessionVenue for GateSession {
    const NAME: &'static str = "Gate";

    type Command = GateSessionCommand;
    type RequestKey = String;
    type Error = GateSessionError;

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
            headers: if self.config.route == GateWsRoute::Futures {
                FUTURES_HEADERS
            } else {
                &[]
            },
            heartbeat: None,
            read_idle_timeout: Some(READ_IDLE_TIMEOUT),
            lifetime: None,
        })
    }

    fn open_connection(
        &mut self,
        requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<(), Self::Error> {
        self.active_topic_keys = self
            .active_topics
            .iter()
            .map(GateWsTopic::subscription_id)
            .collect();
        self.control(requests, "subscribe", self.active_topics.clone())
    }

    fn command(
        &mut self,
        command: Self::Command,
        _queued: &mut mpsc::Receiver<Self::Command>,
        requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Option<String>, Self::Error> {
        match command {
            GateSessionCommand::Subscribe { topics } => {
                let topics = dedupe_topics(topics, GateWsTopic::subscription_id)
                    .into_iter()
                    .filter(|topic| topic.route == self.config.route)
                    .filter(|topic| self.active_topic_keys.insert(topic.subscription_id()))
                    .collect::<Vec<_>>();
                self.active_topics.extend(topics.iter().cloned());
                self.control(requests, "subscribe", topics)?;
            }
            GateSessionCommand::Unsubscribe { topics } => {
                let topics = dedupe_topics(topics, GateWsTopic::subscription_id)
                    .into_iter()
                    .filter(|topic| topic.route == self.config.route)
                    .filter(|topic| self.active_topic_keys.remove(&topic.subscription_id()))
                    .collect::<Vec<_>>();
                let keys = &self.active_topic_keys;
                self.active_topics
                    .retain(|topic| keys.contains(&topic.subscription_id()));
                self.control(requests, "unsubscribe", topics)?;
            }
        }
        Ok(None)
    }

    fn classify(
        &mut self,
        _connection_epoch: u64,
        text: &str,
        pending: &mut VecDeque<PendingRequest<Self::RequestKey>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        Ok(match classify_control_frame(text) {
            GateControlFrame::Acknowledged {
                request_key,
                subscribe,
            } => Control::Acknowledged {
                topics: take_request(pending, |key, operation| {
                    key == &request_key && operation == subscribe
                })
                .map(PendingRequest::acknowledged_topics)
                .unwrap_or_default(),
                unattributed: Vec::new(),
            },
            GateControlFrame::Rejected {
                request_key,
                message,
            } => Control::Refused {
                topics: take_request(pending, |key, _| key == &request_key)
                    .map(|request| request.topics)
                    .unwrap_or_default(),
                detail: message,
                still_healthy: false,
                acknowledged: Vec::new(),
            },
            GateControlFrame::Pong => Control::Pong { request_id: None },
            GateControlFrame::Reconnect { message } => Control::Reconnect(message),
            GateControlFrame::Data => Control::Data,
        })
    }
}
