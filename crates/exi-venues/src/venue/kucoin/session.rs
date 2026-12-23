use super::{
    classify_control_frame, ping_request, subscription_request, KucoinControlFrame,
    KucoinExecutionCodec, KucoinFailureKind, KucoinRestClient, KucoinRestClientError,
    KucoinWsRoute, KucoinWsTopic,
};
use crate::venue::private_runner::authentication_refusal;
use crate::venue::public_session::{
    change_topics, dedupe_topics, take_request, Control, Heartbeat, PendingRequest, Ping,
    PublicSessionEvent, Request, SessionFailure, SessionSocket, SessionTarget, SessionVenue,
    HEALTHY_SESSION_RESET_AFTER,
};
use crate::venue::{
    ConnectionEpoch, ConnectionEpochError, ReconnectPolicy, ReconnectPolicyError,
    DEFAULT_RECONNECT_CAP_MS,
};
use crate::{RestAuthority, RestWorkClass};
use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};

use serde::Deserialize;
use std::collections::{HashSet, VecDeque};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const TOKEN_REFRESH_INTERVAL: Duration = Duration::from_secs(23 * 60 * 60);

#[derive(Clone)]
pub struct KucoinSessionConfig {
    pub rest_client: KucoinRestClient,
    pub rest_authority: RestAuthority,
    pub client_id: String,
    pub route: KucoinWsRoute,
    pub private_channel: bool,
    pub initial_topics: Vec<KucoinWsTopic>,
    pub reconnect_policy: ReconnectPolicy,
    pub first_connection_epoch: u64,
}

impl std::fmt::Debug for KucoinSessionConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KucoinSessionConfig")
            .field("client_id", &self.client_id)
            .field("route", &self.route)
            .field("private_channel", &self.private_channel)
            .field("initial_topics", &self.initial_topics)
            .field("reconnect_policy", &self.reconnect_policy)
            .field("first_connection_epoch", &self.first_connection_epoch)
            .finish()
    }
}

impl KucoinSessionConfig {
    async fn request(
        &self,
        call: &super::KucoinRestCall,
        class: RestWorkClass,
    ) -> Result<super::KucoinRawResponse, KucoinSessionError> {
        let _permit = self
            .rest_authority
            .acquire_recovery_public(
                &self.client_id,
                class,
                v1::ExiVenue::Kucoin,
                self.route.market_type(),
                call.rate_weight(),
            )
            .map_err(|_| KucoinSessionError::TokenRequest)?;
        self.rest_client
            .request(call)
            .await
            .map_err(|error| match error {
                // A bare HTTP 401 or 403 without a venue credential code remains retryable.
                KucoinRestClientError::Api(failure)
                    if failure.kind == KucoinFailureKind::Authentication
                        && failure.code.is_some() =>
                {
                    KucoinSessionError::AuthenticationRefused(authentication_refusal(&format!(
                        "KuCoin answered HTTP {}{}: {}",
                        failure.http_status,
                        crate::venue::dispatch::venue_code_text(failure.code.as_ref()),
                        failure.message
                    )))
                }
                _ => KucoinSessionError::TokenRequest,
            })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        rest_client: KucoinRestClient,
        rest_authority: RestAuthority,
        client_id: String,
        route: KucoinWsRoute,
        initial_topics: Vec<KucoinWsTopic>,
        reconnect_floor_ms: u64,
        first_connection_epoch: u64,
    ) -> Result<Self, KucoinSessionError> {
        let initial_topics = dedupe_topics(initial_topics, KucoinWsTopic::clone);
        if initial_topics.is_empty() {
            return Err(KucoinSessionError::EmptyTopics);
        }
        if initial_topics.iter().any(|topic| topic.route != route) {
            return Err(KucoinSessionError::MixedRoutes);
        }
        ConnectionEpoch::new(first_connection_epoch)?;
        let reconnect_policy = ReconnectPolicy::new(reconnect_floor_ms, DEFAULT_RECONNECT_CAP_MS)?;
        Ok(Self {
            rest_client,
            rest_authority,
            client_id,
            route,
            private_channel: false,
            initial_topics,
            reconnect_policy,
            first_connection_epoch,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KucoinSessionCommand {
    Subscribe { topics: Vec<KucoinWsTopic> },
    Unsubscribe { topics: Vec<KucoinWsTopic> },
}

#[derive(Debug, Error)]
pub enum KucoinSessionError {
    #[error("KuCoin session requires at least one topic")]
    EmptyTopics,
    #[error("KuCoin session topics must share one route")]
    MixedRoutes,
    #[error(transparent)]
    ReconnectPolicy(#[from] ReconnectPolicyError),
    #[error(transparent)]
    ConnectionEpoch(#[from] ConnectionEpochError),
    #[error("KuCoin bullet token request failed")]
    TokenRequest,
    /// KuCoin refused the private token's credentials; retrying cannot change
    /// its answer.
    #[error("KuCoin refused the private credentials: {}", .0.detail)]
    AuthenticationRefused(v1::Problem),
    #[error("KuCoin bullet token response is malformed")]
    TokenResponse,
    #[error("KuCoin bullet endpoint must use ws or wss")]
    InvalidEndpoint,
    #[error("KuCoin WebSocket welcome frame timed out")]
    WelcomeTimeout,
}

#[derive(Debug, Deserialize)]
struct BulletResponse {
    code: String,
    data: BulletData,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BulletData {
    token: String,
    instance_servers: Vec<InstanceServer>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct InstanceServer {
    endpoint: String,
    encrypt: bool,
    protocol: String,
    ping_interval: u64,
    ping_timeout: u64,
}

pub async fn run_session(
    config: KucoinSessionConfig,
    commands: mpsc::Receiver<KucoinSessionCommand>,
    events: mpsc::Sender<PublicSessionEvent>,
) -> Result<(), SessionFailure<KucoinSessionError>> {
    crate::venue::public_session::run_session(KucoinSession::new(config), commands, events).await
}

/// Standalone observation only. Private and futures sessions never overlap.
pub async fn run_shadow(
    config: KucoinSessionConfig,
    commands: mpsc::Receiver<KucoinSessionCommand>,
    events: mpsc::Sender<PublicSessionEvent>,
    standalone: tokio::sync::watch::Receiver<bool>,
    reports: mpsc::Sender<crate::venue::rotation::Report>,
) -> Result<(), SessionFailure<KucoinSessionError>> {
    if config.route != KucoinWsRoute::Spot || config.private_channel {
        return run_session(config, commands, events).await;
    }
    crate::venue::rotation::run_shadow(
        KucoinSession::new(config),
        commands,
        events,
        standalone,
        reports,
    )
    .await
}

#[derive(Clone)]
struct KucoinSession {
    config: KucoinSessionConfig,
    active_topics: Vec<KucoinWsTopic>,
    active_topic_keys: HashSet<KucoinWsTopic>,
    next_request_id: u64,
}

impl KucoinSession {
    fn new(mut config: KucoinSessionConfig) -> Self {
        let active_topics = std::mem::take(&mut config.initial_topics);
        Self {
            config,
            active_topic_keys: active_topics.iter().cloned().collect(),
            active_topics,
            next_request_id: 1,
        }
    }

    fn change(&mut self, command: KucoinSessionCommand) -> (bool, Vec<KucoinWsTopic>) {
        let (subscribe, topics) = match command {
            KucoinSessionCommand::Subscribe { topics } => (true, topics),
            KucoinSessionCommand::Unsubscribe { topics } => (false, topics),
        };
        let changed = change_topics(
            &mut self.active_topics,
            &mut self.active_topic_keys,
            subscribe,
            topics,
            KucoinWsTopic::clone,
        );
        (subscribe, changed)
    }

    fn send_controls(
        &mut self,
        requests: &mut Vec<Request<String>>,
        subscribe: bool,
        topics: Vec<KucoinWsTopic>,
    ) {
        for topic in topics {
            let request_id = format!(
                "{}{}",
                if subscribe { "s" } else { "u" },
                self.next_request_id
            );
            self.next_request_id = self.next_request_id.saturating_add(1);
            requests.push(Request {
                text: subscription_request(
                    &request_id,
                    &topic.topic,
                    subscribe,
                    self.config.private_channel,
                )
                .to_string(),
                key: request_id,
                topics: vec![topic.subscription_id()],
                subscribe,
            });
        }
    }

    fn ping(&mut self) -> Ping {
        let request_id = format!("p{}", self.next_request_id);
        self.next_request_id = self.next_request_id.saturating_add(1);
        Ping {
            message: Message::text(ping_request(&request_id).to_string()),
            request_id: None,
        }
    }
}

impl SessionVenue for KucoinSession {
    const NAME: &'static str = "KuCoin";

    type Command = KucoinSessionCommand;
    type RequestKey = String;
    type Error = KucoinSessionError;

    fn first_connection_epoch(&self) -> u64 {
        self.config.first_connection_epoch
    }

    fn reconnect_policy(&self) -> ReconnectPolicy {
        self.config.reconnect_policy
    }

    /// Only the public futures route: KuCoin spot and the private session
    /// keep the ordinary backoff.
    fn healthy_retry_after(&self) -> Option<Duration> {
        (!self.config.private_channel && self.config.route == KucoinWsRoute::Futures)
            .then_some(HEALTHY_SESSION_RESET_AFTER)
    }

    async fn connection_target(
        &mut self,
        connection_epoch: u64,
    ) -> Result<SessionTarget<Self>, Self::Error> {
        let config = &self.config;
        if config.private_channel {
            super::private_session::check_server_time(config).await?;
        }
        let call = if config.private_channel {
            KucoinExecutionCodec::bullet_private()
        } else {
            KucoinExecutionCodec::bullet_public(config.route.market_type())
        };
        let response = config
            .request(&call, RestWorkClass::PrivateSessionMaintenance)
            .await?;
        let response: BulletResponse = serde_json::from_slice(&response.body)
            .map_err(|_| KucoinSessionError::TokenResponse)?;
        if response.code != "200000" || response.data.token.is_empty() {
            return Err(KucoinSessionError::TokenResponse);
        }
        let server = response
            .data
            .instance_servers
            .into_iter()
            .find(|server| server.encrypt && server.protocol.eq_ignore_ascii_case("websocket"))
            .ok_or(KucoinSessionError::TokenResponse)?;
        if server.ping_interval == 0 || server.ping_timeout == 0 {
            return Err(KucoinSessionError::TokenResponse);
        }
        let mut url =
            url::Url::parse(&server.endpoint).map_err(|_| KucoinSessionError::InvalidEndpoint)?;
        if !matches!(url.scheme(), "ws" | "wss") {
            return Err(KucoinSessionError::InvalidEndpoint);
        }
        url.query_pairs_mut()
            .clear()
            .append_pair("token", &response.data.token)
            .append_pair("connectId", &format!("exi-{connection_epoch}"));
        Ok(SessionTarget {
            url: url.to_string(),
            deflate: super::declaration::DECLARATION.public_deflate,
            headers: &[],
            heartbeat: Some(Heartbeat {
                interval: Duration::from_millis(server.ping_interval),
                timeout: Duration::from_millis(server.ping_timeout),
                ping: Self::ping,
            }),
            read_idle_timeout: None,
            lifetime: Some((TOKEN_REFRESH_INTERVAL, "KuCoin token refresh due")),
        })
    }

    fn ends_session(error: &Self::Error) -> bool {
        matches!(error, KucoinSessionError::AuthenticationRefused(_))
    }

    async fn handshake(
        &mut self,
        socket: &mut SessionSocket,
    ) -> Result<(), SessionFailure<Self::Error>> {
        let transport = |source| SessionFailure::Transport {
            venue: Self::NAME,
            source,
        };
        let welcome_timeout = SessionFailure::Venue(KucoinSessionError::WelcomeTimeout);
        tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
            loop {
                let message = socket
                    .next()
                    .await
                    .ok_or(SessionFailure::Venue(KucoinSessionError::WelcomeTimeout))?
                    .map_err(transport)?;
                match message {
                    Message::Text(text) => match classify_control_frame(&text) {
                        KucoinControlFrame::Welcome => return Ok(()),
                        KucoinControlFrame::Rejected { .. } => {
                            return Err(SessionFailure::Venue(KucoinSessionError::TokenResponse))
                        }
                        _ => {}
                    },
                    Message::Ping(payload) => socket
                        .send(Message::Pong(payload))
                        .await
                        .map_err(transport)?,
                    Message::Close(_) => {
                        return Err(SessionFailure::Venue(KucoinSessionError::WelcomeTimeout))
                    }
                    _ => {}
                }
            }
        })
        .await
        .map_err(|_| welcome_timeout)?
    }

    fn open_connection(&mut self, requests: &mut Vec<Request<String>>) -> Result<(), Self::Error> {
        self.next_request_id = 1;
        self.send_controls(requests, true, self.active_topics.clone());
        Ok(())
    }

    fn command(
        &mut self,
        command: KucoinSessionCommand,
        _queued: &mut mpsc::Receiver<KucoinSessionCommand>,
        requests: &mut Vec<Request<String>>,
    ) -> Result<Option<String>, Self::Error> {
        let (subscribe, changed) = self.change(command);
        self.send_controls(requests, subscribe, changed);
        Ok(None)
    }

    fn classify(
        &mut self,
        _connection_epoch: u64,
        text: &str,
        pending: &mut VecDeque<PendingRequest<String>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        Ok(match classify_control_frame(text) {
            KucoinControlFrame::Acknowledged { request_id } => Control::Acknowledged {
                topics: take_request(pending, |key, _| *key == request_id)
                    .map(PendingRequest::acknowledged_topics)
                    .unwrap_or_default(),
                unattributed: Vec::new(),
            },
            KucoinControlFrame::Rejected {
                request_id,
                code,
                message,
            } => Control::Refused {
                topics: request_id
                    .as_deref()
                    .and_then(|request_id| take_request(pending, |key, _| key == request_id))
                    .map(|request| request.topics)
                    .unwrap_or_else(Vec::new),
                detail: code.map_or(message.clone(), |code| format!("{code}: {message}")),
                still_healthy: false,
                acknowledged: Vec::new(),
            },
            KucoinControlFrame::Pong => Control::Pong { request_id: None },
            KucoinControlFrame::Welcome => Control::Ignored,
            KucoinControlFrame::Data => Control::Data,
        })
    }
}

impl crate::venue::rotation::ScheduledSession for KucoinSession {
    const LIFETIME: Duration = TOKEN_REFRESH_INTERVAL;
    const LEAD: Duration = Duration::from_secs(60);

    fn route(&self) -> crate::venue::public_seam::PublicWsRoute {
        super::public_adapter::public_route(self.config.route)
    }

    fn candidate(&self, epoch: u64) -> Self {
        let mut next = self.clone();
        next.config.first_connection_epoch = epoch;
        next
    }

    fn subscriptions(&self) -> Vec<String> {
        self.active_topics
            .iter()
            .map(KucoinWsTopic::subscription_id)
            .collect()
    }

    fn apply(&mut self, command: Self::Command) -> (bool, Vec<String>) {
        let (subscribe, changed) = self.change(command);
        (
            subscribe,
            changed.iter().map(KucoinWsTopic::subscription_id).collect(),
        )
    }

    fn snapshot(
        &self,
        delta: v1::FeedKey,
    ) -> impl std::future::Future<Output = Option<u64>> + Send + 'static {
        seed(self.config.clone(), delta)
    }
}

// A trial reads through the ordinary snapshot plan and charges the same
// authority and IP pool. No snapshot or error is sent to the public hub.
async fn seed(config: KucoinSessionConfig, delta: v1::FeedKey) -> Option<u64> {
    use super::{KucoinHttpMethod, KucoinParameterValue, VENUE};
    use crate::venue::supplement_seam::SupplementVenue;
    use crate::venue::RawVenueFrame;
    let feed = VENUE.depth_snapshot_feed(&delta).ok()?;
    let epoch = config.first_connection_epoch;
    let plan = VENUE
        .plan(config.rest_client.endpoints(), feed.clone(), epoch, 0)
        .ok()?;
    let call = super::execution::public_call(
        plan.url.path(),
        KucoinHttpMethod::Get,
        plan.market_type,
        plan.url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), KucoinParameterValue::Text(v.into_owned())))
            .collect(),
        plan.weight,
    );
    let response = config.request(&call, call.work_class()).await.ok()?;
    let now = crate::clock::receive_timestamp_now().ok()?;
    let frame =
        RawVenueFrame::new(plan.venue, plan.market_type, epoch, &now, &response.body).ok()?;
    let events = VENUE.decode(frame, None, &feed).ok()?;
    events.first()?.contract().source_sequence_last
}
