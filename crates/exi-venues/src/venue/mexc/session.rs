use serde_json::json;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;

use crate::venue::public_session::{
    close_detail_with_reason, dedupe_topics, Control, Heartbeat, PendingRequest, Ping,
    PublicSessionEvent, Request, SessionFailure, SessionTarget, SessionVenue,
    HEALTHY_SESSION_RESET_AFTER,
};
use crate::venue::{
    ConnectionEpoch, ConnectionEpochError, ReconnectPolicy, ReconnectPolicyError,
    DEFAULT_RECONNECT_CAP_MS,
};

use super::{
    classify_control_frame, heartbeat_message, MexcControlFrame, MexcWsRoute, MexcWsTopic,
};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcSessionConfig {
    pub url: String,
    pub route: MexcWsRoute,
    pub initial_topics: Vec<MexcWsTopic>,
    pub reconnect_policy: ReconnectPolicy,
    pub first_connection_epoch: u64,
}

impl MexcSessionConfig {
    pub fn new(
        url: String,
        route: MexcWsRoute,
        initial_topics: Vec<MexcWsTopic>,
        reconnect_floor_ms: u64,
        first_connection_epoch: u64,
    ) -> Result<Self, MexcSessionError> {
        let parsed = url::Url::parse(&url).map_err(|_| MexcSessionError::InvalidUrl)?;
        if !matches!(parsed.scheme(), "ws" | "wss") {
            return Err(MexcSessionError::InvalidUrl);
        }
        let initial_topics = dedupe_topics(initial_topics, MexcWsTopic::subscription_id);
        if initial_topics.is_empty() {
            return Err(MexcSessionError::EmptyTopics);
        }
        if initial_topics.iter().any(|topic| topic.route != route) {
            return Err(MexcSessionError::WrongRoute);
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
pub enum MexcSessionCommand {
    Subscribe { topics: Vec<MexcWsTopic> },
    Unsubscribe { topics: Vec<MexcWsTopic> },
}

#[derive(Debug, Error)]
pub enum MexcSessionError {
    #[error("MEXC WebSocket URL must use ws or wss")]
    InvalidUrl,
    #[error("MEXC session requires at least one topic")]
    EmptyTopics,
    #[error("MEXC session topic belongs to the wrong market route")]
    WrongRoute,
    #[error(transparent)]
    ReconnectPolicy(#[from] ReconnectPolicyError),
    #[error(transparent)]
    ConnectionEpoch(#[from] ConnectionEpochError),
}

pub async fn run_session(
    config: MexcSessionConfig,
    commands: mpsc::Receiver<MexcSessionCommand>,
    events: mpsc::Sender<PublicSessionEvent>,
) -> Result<(), SessionFailure<MexcSessionError>> {
    let session = MexcSession {
        active_topics: config.initial_topics.clone(),
        config,
        active_topic_keys: HashSet::new(),
    };
    crate::venue::public_session::run_session(session, commands, events).await
}

struct MexcSession {
    config: MexcSessionConfig,
    active_topics: Vec<MexcWsTopic>,
    active_topic_keys: HashSet<String>,
}

/// Whether MEXC answers a sent request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MexcRequest {
    Answered,
    Unattributed,
    Unanswered,
}

impl MexcSession {
    fn send_topics(
        &self,
        requests: &mut Vec<Request<MexcRequest>>,
        topics: &[MexcWsTopic],
        subscribe: bool,
    ) {
        if topics.is_empty() {
            return;
        }
        match self.config.route {
            MexcWsRoute::Spot => {
                let method = if subscribe {
                    "SUBSCRIPTION"
                } else {
                    "UNSUBSCRIPTION"
                };
                let channels = topics
                    .iter()
                    .map(|topic| topic.channel.clone())
                    .collect::<Vec<_>>();
                requests.push(Request {
                    text: json!({"method": method, "params": channels}).to_string(),
                    key: MexcRequest::Answered,
                    topics: topics.iter().map(MexcWsTopic::subscription_id).collect(),
                    subscribe,
                });
            }
            MexcWsRoute::Futures => {
                for topic in topics {
                    let text = if subscribe {
                        topic.subscribe_message()
                    } else {
                        topic.unsubscribe_message()
                    };
                    requests.push(Request {
                        text,
                        // The futures gateway answers a subscribe and never an
                        // unsubscribe.
                        key: if subscribe {
                            MexcRequest::Answered
                        } else {
                            MexcRequest::Unanswered
                        },
                        topics: vec![topic.subscription_id()],
                        subscribe,
                    });
                }
            }
        }
    }

    fn ping(&mut self) -> Ping {
        Ping {
            message: Message::text(heartbeat_message(self.config.route).to_owned()),
            request_id: None,
        }
    }
}

impl SessionVenue for MexcSession {
    const NAME: &'static str = "MEXC";
    const WS_PONG_ANSWERS_PING: bool = true;

    type Command = MexcSessionCommand;
    type RequestKey = MexcRequest;
    type Error = MexcSessionError;

    fn first_connection_epoch(&self) -> u64 {
        self.config.first_connection_epoch
    }

    fn unattributed_topics(&self) -> Vec<String> {
        let mut families = HashMap::<&str, usize>::new();
        for topic in &self.active_topics {
            if topic.route == MexcWsRoute::Futures {
                *families.entry(&topic.channel).or_default() += 1;
            }
        }
        self.active_topics
            .iter()
            .filter(|topic| {
                families
                    .get(topic.channel.as_str())
                    .is_some_and(|count| *count > 1)
            })
            .map(MexcWsTopic::subscription_id)
            .collect()
    }

    fn awaits_acknowledgement(key: &MexcRequest) -> bool {
        matches!(key, MexcRequest::Answered | MexcRequest::Unattributed)
    }

    fn reconnect_policy(&self) -> ReconnectPolicy {
        self.config.reconnect_policy
    }

    /// Only spot: MEXC futures keeps the ordinary backoff.
    fn healthy_retry_after(&self) -> Option<Duration> {
        (self.config.route == MexcWsRoute::Spot).then_some(HEALTHY_SESSION_RESET_AFTER)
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
        requests: &mut Vec<Request<MexcRequest>>,
    ) -> Result<(), Self::Error> {
        self.active_topic_keys = self
            .active_topics
            .iter()
            .map(MexcWsTopic::subscription_id)
            .collect();
        self.send_topics(requests, &self.active_topics, true);
        Ok(())
    }

    fn command(
        &mut self,
        command: MexcSessionCommand,
        _queued: &mut mpsc::Receiver<MexcSessionCommand>,
        requests: &mut Vec<Request<MexcRequest>>,
    ) -> Result<Option<String>, Self::Error> {
        let route = self.config.route;
        match command {
            MexcSessionCommand::Subscribe { topics } => {
                let topics = dedupe_topics(topics, MexcWsTopic::subscription_id)
                    .into_iter()
                    .filter(|topic| topic.route == route)
                    .filter(|topic| self.active_topic_keys.insert(topic.subscription_id()))
                    .collect::<Vec<_>>();
                self.active_topics.extend(topics.iter().cloned());
                self.send_topics(requests, &topics, true);
            }
            MexcSessionCommand::Unsubscribe { topics } => {
                let topics = dedupe_topics(topics, MexcWsTopic::subscription_id)
                    .into_iter()
                    .filter(|topic| topic.route == route)
                    .filter(|topic| self.active_topic_keys.remove(&topic.subscription_id()))
                    .collect::<Vec<_>>();
                let keys = &self.active_topic_keys;
                self.active_topics
                    .retain(|active| keys.contains(&active.subscription_id()));
                self.send_topics(requests, &topics, false);
            }
        }
        Ok(None)
    }

    fn classify(
        &mut self,
        _connection_epoch: u64,
        text: &str,
        pending: &mut VecDeque<PendingRequest<MexcRequest>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        Ok(match classify_control_frame(text) {
            MexcControlFrame::SubscriptionSuccess { topic } => {
                if topic
                    .as_deref()
                    .is_some_and(|topic| topic.starts_with("rs.unsub."))
                {
                    return Ok(Control::Ignored);
                }
                let (request, attributed) =
                    remove_pending(pending, topic.as_deref(), &self.active_topics);
                let subscribe = request.as_ref().is_some_and(|request| request.subscribe);
                Control::Acknowledged {
                    topics: if attributed {
                        request
                            .map(PendingRequest::acknowledged_topics)
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    },
                    unattributed: if attributed || !subscribe {
                        Vec::new()
                    } else {
                        self.active_topics
                            .iter()
                            .map(MexcWsTopic::subscription_id)
                            .filter(|candidate| {
                                topic.as_deref().is_none_or(|reply| {
                                    !reply.starts_with("rs.") || acknowledges(reply, candidate)
                                })
                            })
                            .collect()
                    },
                }
            }
            MexcControlFrame::SubscriptionFailure { topic, message } => {
                let (request, attributed) =
                    remove_pending(pending, topic.as_deref(), &self.active_topics);
                Control::Refused {
                    topics: if attributed {
                        request.map(|request| request.topics).unwrap_or_default()
                    } else {
                        Vec::new()
                    },
                    detail: message,
                    still_healthy: false,
                    acknowledged: Vec::new(),
                }
            }
            MexcControlFrame::Pong => Control::Pong { request_id: None },
            MexcControlFrame::Data => Control::Data,
        })
    }

    fn close_detail(frame: Option<&CloseFrame>) -> String {
        close_detail_with_reason(frame)
    }
}

/// Retire the pending subscription this acknowledgement names. MEXC's futures
/// family acknowledgement and its `rs.error` carry no per-topic identity, so
/// send order is the only correlation the venue leaves — the oldest request is
/// retired, and the fallback says so rather than passing for a match.
fn remove_pending(
    pending: &mut VecDeque<PendingRequest<MexcRequest>>,
    acknowledged_topic: Option<&str>,
    active_topics: &[MexcWsTopic],
) -> (Option<PendingRequest<MexcRequest>>, bool) {
    let matched = acknowledged_topic.and_then(|acknowledged| {
        pending.iter().position(|request| {
            request
                .topics
                .iter()
                .any(|topic| acknowledges(acknowledged, topic))
        })
    });
    if matched.is_none() && !pending.is_empty() {
        tracing::info!(
            acknowledged_topic = acknowledged_topic.unwrap_or("<absent>"),
            pending_requests = pending.len(),
            "MEXC subscription acknowledgement carried no matching topic; retiring the oldest request by send order"
        );
    }
    let matching = |request: &PendingRequest<MexcRequest>| {
        acknowledged_topic.is_some_and(|reply| {
            request
                .topics
                .iter()
                .any(|topic| acknowledges(reply, topic))
        })
    };
    if matched.is_none() || pending.iter().filter(|request| matching(request)).count() > 1 {
        for request in pending
            .iter_mut()
            .filter(|request| matched.is_none() || matching(request))
        {
            request.key = MexcRequest::Unattributed;
        }
    }
    let attributed = matched.is_some_and(|index| {
        let acknowledged = acknowledged_topic.expect("matched acknowledgement has a topic");
        // A family shared by several requests and a send-order match prove no topic.
        pending[index].key == MexcRequest::Answered
            && (!acknowledged.starts_with("rs.")
                || active_topics
                    .iter()
                    .filter(|topic| acknowledges(acknowledged, &topic.subscription_id()))
                    .count()
                    == 1)
            && pending[index]
                .topics
                .iter()
                .all(|topic| acknowledges(acknowledged, topic))
    });
    (pending.remove(matched.unwrap_or(0)), attributed)
}

/// True when `acknowledged` names `topic`. Futures echoes an
/// `rs.sub.`/`rs.unsub.`-prefixed channel stem; spot echoes the requested
/// subscription list, which for a batch is one joined string that equals no
/// single topic id, so each id is sought inside it.
fn acknowledges(acknowledged: &str, topic: &str) -> bool {
    if let Some(stem) = acknowledged
        .strip_prefix("rs.sub.")
        .or_else(|| acknowledged.strip_prefix("rs.unsub."))
    {
        return topic.starts_with(&format!("sub.{stem}@"));
    }
    acknowledged.contains(topic)
}
