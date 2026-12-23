//! A public session starts a fresh retry sequence only after sustained
//! acknowledged service.
//!
//! Each case drives a real venue session against a loopback WebSocket peer on a
//! paused clock. The session is made to fail four times, then serves a full
//! minute past its acknowledged subscription, and is finally broken by a
//! transport fault or a missed heartbeat. A reset retries at the configured
//! floor; without one the fourth failure's wait still applies. The next
//! connection must carry the next epoch and replay the subscribed topics.
//!
//! Controls cover a short session, a refused topic, an unacknowledged topic, a
//! later unacknowledged subscription, a rate-limit close, failed dials and a
//! second failure before health returns, and the public routes that keep the
//! ordinary backoff: MEXC futures, KuCoin spot and Kraken futures.
//!
//! Bybit has one public session type for spot and futures, so the two Bybit
//! cases exercise the same `BybitSession` behavior through two route names.

use std::net::SocketAddr;
use std::time::Duration;

use exi_contract::v1;
use exi_venues::venue::public_session::PublicSessionEvent;
use exi_venues::venue::ReconnectPolicy;
use exi_venues::venue_registry::{
    self,
    bybit::{self, BybitSessionConfig},
    kraken::{self, KrakenSessionConfig, KrakenWsRoute, KrakenWsTopic},
    kucoin::{self, KucoinRestClient, KucoinSessionConfig, KucoinWsRoute, KucoinWsTopic},
    mexc::{self, MexcSessionCommand, MexcSessionConfig, MexcWsRoute, MexcWsTopic},
};
use exi_venues::{clock, RestAuthority, VenueConfig, VenueDefinition, VenueHttpSettings};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{advance, Instant};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

type Socket = WebSocketStream<TcpStream>;

/// The public reconnect floor the sessions under test are built with.
const FLOOR: Duration = Duration::from_millis(250);
/// The cap the sessions under test are built with.
const CAP: Duration = Duration::from_secs(30);
/// How long a session must serve after acknowledgement before a failure is
/// allowed to start a fresh sequence.
const HEALTHY_AFTER: Duration = Duration::from_secs(61);
/// A session that ends well before the healthy threshold.
const SHORT_SERVICE: Duration = Duration::from_secs(30);
/// A session that ends long before the healthy threshold.
const BRIEF_SERVICE: Duration = Duration::from_secs(5);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);
/// Failed connections accumulated before the connection under test.
const ACCUMULATED_FAILURES: u32 = 4;
/// The fourth wait is `[base/2, base]` for attempt 3: 1–2 s. Proving absence
/// below its lower bound separates it from a floor wait, and advancing past
/// its upper bound still stays inside the connection deadline.
const FOURTH_WAIT_LOWER: Duration = Duration::from_secs(1);
const FOURTH_WAIT_UPPER: Duration = Duration::from_secs(2);
/// Strictly below [`FOURTH_WAIT_LOWER`].
const FOURTH_WAIT_PROOF: Duration = FOURTH_WAIT_LOWER.saturating_sub(Duration::from_millis(100));
/// Real time the peer gives a session to start a connection it has scheduled.
const PROBE_LIMIT: Duration = Duration::from_millis(250);
/// Real time a held loopback exchange may take before the driver is declared
/// broken.
const HOLD_LIMIT: Duration = Duration::from_secs(30);
/// Real time one test may take before it is declared stuck.
const GUARD_LIMIT: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    BybitSpot,
    BybitFutures,
    KucoinFutures,
    KucoinSpot,
    MexcSpot,
    MexcFutures,
    KrakenFutures,
}

impl Route {
    fn label(self) -> &'static str {
        match self {
            Self::BybitSpot => "Bybit spot",
            Self::BybitFutures => "Bybit futures",
            Self::KucoinFutures => "KuCoin futures",
            Self::KucoinSpot => "KuCoin spot",
            Self::MexcSpot => "MEXC spot",
            Self::MexcFutures => "MEXC futures",
            Self::KrakenFutures => "Kraken futures",
        }
    }

    /// The heartbeat the session under this route sends.
    fn heartbeat_interval(self) -> Duration {
        match self {
            Self::KrakenFutures => Duration::from_secs(30),
            _ => HEARTBEAT_INTERVAL,
        }
    }

    fn is_kucoin(self) -> bool {
        matches!(self, Self::KucoinFutures | Self::KucoinSpot)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    Transport,
    Heartbeat,
}

impl Fault {
    fn label(self) -> &'static str {
        match self {
            Self::Transport => "transport fault",
            Self::Heartbeat => "missed heartbeat",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Service {
    /// Acknowledged, then a full healthy minute.
    Healthy,
    /// Acknowledged, then a few seconds.
    Brief,
    /// Acknowledged, then only half a minute.
    Short,
    /// Acknowledged, then the topic is refused.
    Refused,
    /// Sent, never acknowledged.
    Unacknowledged,
    /// Acknowledged, then closed by a rate-limit code.
    RateLimited,
}

impl Service {
    fn duration(self) -> Duration {
        match self {
            Self::Brief => BRIEF_SERVICE,
            Self::Short => SHORT_SERVICE,
            _ => HEALTHY_AFTER,
        }
    }
}

/// One peer message the session sent.
enum Sent {
    Subscribe(Value, Vec<String>),
    Ping(Value),
    Other,
}

fn parse_sent(route: Route, text: &str) -> Sent {
    let frame: Value = serde_json::from_str(text).expect("venue request must be JSON");
    match route {
        Route::BybitSpot | Route::BybitFutures => match frame["op"].as_str() {
            Some("subscribe") => Sent::Subscribe(
                frame.clone(),
                frame["args"]
                    .as_array()
                    .expect("Bybit subscribe carries args")
                    .iter()
                    .map(|topic| topic.as_str().unwrap().to_owned())
                    .collect(),
            ),
            Some("ping") => Sent::Ping(frame),
            _ => Sent::Other,
        },
        Route::KucoinFutures | Route::KucoinSpot => match frame["type"].as_str() {
            Some("subscribe") => Sent::Subscribe(
                frame.clone(),
                vec![frame["topic"].as_str().unwrap().to_owned()],
            ),
            Some("ping") => Sent::Ping(frame),
            _ => Sent::Other,
        },
        Route::MexcSpot => match frame["method"].as_str() {
            Some("SUBSCRIPTION") => Sent::Subscribe(
                frame.clone(),
                frame["params"]
                    .as_array()
                    .expect("MEXC subscribe carries params")
                    .iter()
                    .map(|topic| topic.as_str().unwrap().to_owned())
                    .collect(),
            ),
            Some("PING") => Sent::Ping(frame),
            _ => Sent::Other,
        },
        Route::MexcFutures => match frame["method"].as_str() {
            Some("ping") => Sent::Ping(frame),
            Some(method) if method.starts_with("sub.") => Sent::Subscribe(
                frame.clone(),
                vec![format!(
                    "{method}@{}",
                    frame["param"]["symbol"].as_str().unwrap()
                )],
            ),
            _ => Sent::Other,
        },
        Route::KrakenFutures => match frame["event"].as_str() {
            Some("subscribe") => {
                let feed = frame["feed"].as_str().unwrap();
                Sent::Subscribe(
                    frame.clone(),
                    frame["product_ids"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|product| format!("{feed}|{}", product.as_str().unwrap()))
                        .collect(),
                )
            }
            _ => Sent::Other,
        },
    }
}

fn acknowledgement(route: Route, request: &Value, topics: &[String]) -> Message {
    Message::text(
        match route {
            Route::BybitSpot | Route::BybitFutures => json!({
                "success": true,
                "op": "subscribe",
                "ret_msg": "",
                "req_id": request["req_id"],
            }),
            Route::KucoinFutures | Route::KucoinSpot => json!({
                "id": request["id"],
                "type": "ack",
            }),
            Route::MexcSpot => json!({
                "code": 0,
                "msg": topics[0],
            }),
            Route::MexcFutures => json!({
                "channel": format!("rs.{}", request["method"].as_str().unwrap()),
                "data": "success",
            }),
            Route::KrakenFutures => json!({
                "event": "subscribed",
                "feed": request["feed"],
                "product_ids": request["product_ids"],
            }),
        }
        .to_string(),
    )
}

fn refusal(route: Route, request: &Value) -> Message {
    Message::text(
        match route {
            Route::BybitSpot | Route::BybitFutures => json!({
                "success": false,
                "op": "subscribe",
                "ret_msg": "refused",
                "req_id": request["req_id"],
            }),
            Route::KucoinFutures | Route::KucoinSpot => json!({
                "type": "error",
                "id": request["id"],
                "code": "400",
                "data": "refused",
            }),
            Route::MexcSpot => json!({
                "code": 1,
                "msg": "refused",
            }),
            Route::MexcFutures => json!({
                "channel": "rs.error",
                "data": "refused",
            }),
            Route::KrakenFutures => json!({
                "event": "error",
                "message": "refused",
            }),
        }
        .to_string(),
    )
}

fn pong(route: Route, ping: &Value) -> Message {
    Message::text(
        match route {
            Route::BybitSpot | Route::BybitFutures => json!({
                "op": "pong",
                "req_id": ping["req_id"],
            }),
            Route::KucoinFutures | Route::KucoinSpot => json!({"type": "pong"}),
            Route::MexcSpot | Route::MexcFutures => json!({"channel": "pong"}),
            Route::KrakenFutures => json!({"event": "pong"}),
        }
        .to_string(),
    )
}

/// One running public session and the loopback peers it reaches.
struct Harness {
    route: Route,
    websocket: TcpListener,
    token: Option<TcpListener>,
    events: mpsc::Receiver<PublicSessionEvent>,
    task: JoinHandle<()>,
    /// MEXC's command channel, kept so a test can subscribe a later topic.
    mexc_commands: Option<(mpsc::Sender<MexcSessionCommand>, MexcWsRoute)>,
}

impl Harness {
    async fn start(route: Route) -> Self {
        let websocket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let websocket_address = websocket.local_addr().unwrap();
        let token = if route.is_kucoin() {
            Some(TcpListener::bind("127.0.0.1:0").await.unwrap())
        } else {
            None
        };
        let (sender, events) = mpsc::channel(64);
        let mut mexc_commands = None;
        let task = match route {
            Route::BybitSpot | Route::BybitFutures => {
                let config = BybitSessionConfig::new(
                    format!("ws://{websocket_address}"),
                    vec!["publicTrade.BTCUSDT".to_owned()],
                    FLOOR.as_millis() as u64,
                    1,
                )
                .unwrap();
                let (_commands, receiver) = mpsc::channel(8);
                tokio::spawn(async move {
                    let _ = bybit::run_session(config, receiver, sender).await;
                })
            }
            Route::MexcSpot | Route::MexcFutures => {
                let native = if route == Route::MexcSpot {
                    MexcWsRoute::Spot
                } else {
                    MexcWsRoute::Futures
                };
                let topic = if route == Route::MexcSpot {
                    MexcWsTopic {
                        route: native,
                        channel: "spot@public.aggre.deals.v3.api.pb@BTCUSDT".to_owned(),
                        venue_symbol: "BTCUSDT".to_owned(),
                        interval: None,
                        depth_limit: None,
                    }
                } else {
                    MexcWsTopic {
                        route: native,
                        channel: "sub.ticker".to_owned(),
                        venue_symbol: "BTC_USDT".to_owned(),
                        interval: None,
                        depth_limit: None,
                    }
                };
                let config = MexcSessionConfig::new(
                    format!("ws://{websocket_address}"),
                    native,
                    vec![topic],
                    FLOOR.as_millis() as u64,
                    1,
                )
                .unwrap();
                let (commands, receiver) = mpsc::channel(8);
                mexc_commands = Some((commands, native));
                tokio::spawn(async move {
                    let _ = mexc::run_session(config, receiver, sender).await;
                })
            }
            Route::KucoinFutures | Route::KucoinSpot => {
                let native = if route == Route::KucoinFutures {
                    KucoinWsRoute::Futures
                } else {
                    KucoinWsRoute::Spot
                };
                let topic = if native == KucoinWsRoute::Futures {
                    "/contractMarket/ticker:XBTUSDTM"
                } else {
                    "/market/match:ETH-USDT"
                };
                let config =
                    kucoin_config(token.as_ref().unwrap().local_addr().unwrap(), native, topic);
                let (_commands, receiver) = mpsc::channel(8);
                tokio::spawn(async move {
                    let _ = kucoin::run_session(config, receiver, sender).await;
                })
            }
            Route::KrakenFutures => {
                let config = KrakenSessionConfig::new(
                    format!("ws://{websocket_address}"),
                    KrakenWsRoute::Futures,
                    vec![KrakenWsTopic {
                        route: KrakenWsRoute::Futures,
                        channel: "ticker".to_owned(),
                        websocket_symbol: "PI_XBTUSD".to_owned(),
                        depth: None,
                        interval_minutes: None,
                    }],
                    FLOOR.as_millis() as u64,
                    1,
                )
                .unwrap();
                let (_commands, receiver) = mpsc::channel(8);
                tokio::spawn(async move {
                    let _ = kraken::run_session(config, receiver, sender).await;
                })
            }
        };
        Self {
            route,
            websocket,
            token,
            events,
            task,
            mexc_commands,
        }
    }

    /// Subscribes one more MEXC topic on the live session.
    async fn subscribe_extra(&self, channel: &str, venue_symbol: &str) {
        let (commands, route) = self
            .mexc_commands
            .as_ref()
            .expect("the extra subscription is a MEXC case");
        commands
            .send(MexcSessionCommand::Subscribe {
                topics: vec![MexcWsTopic {
                    route: *route,
                    channel: channel.to_owned(),
                    venue_symbol: venue_symbol.to_owned(),
                    interval: None,
                    depth_limit: None,
                }],
            })
            .await
            .unwrap();
    }

    fn stop(self) {
        self.task.abort();
    }

    /// The next event, with the paused clock held while loopback I/O is in
    /// flight.
    async fn next_event_held(&mut self) -> PublicSessionEvent {
        let started = std::time::Instant::now();
        loop {
            tokio::select! {
                biased;
                event = self.events.recv() => {
                    return event.expect("the session must report until it stops");
                }
                () = tokio::task::yield_now() => assert!(
                    started.elapsed() < HOLD_LIMIT,
                    "a loopback event did not arrive within {HOLD_LIMIT:?} of real time",
                ),
            }
        }
    }

    /// The next message on the peer socket, with the paused clock held.
    async fn next_message_held(socket: &mut Socket) -> Message {
        let started = std::time::Instant::now();
        loop {
            tokio::select! {
                biased;
                message = socket.next() => {
                    return message
                        .expect("the peer socket must stay open")
                        .expect("the peer WebSocket must read");
                }
                () = tokio::task::yield_now() => assert!(
                    started.elapsed() < HOLD_LIMIT,
                    "a venue request did not arrive within {HOLD_LIMIT:?} of real time",
                ),
            }
        }
    }

    async fn wait_connected(&mut self) -> (u64, bool) {
        loop {
            if let PublicSessionEvent::Connected {
                connection_epoch,
                reconnected,
            } = self.next_event_held().await
            {
                return (connection_epoch, reconnected);
            }
        }
    }

    async fn wait_ready(&mut self, epoch: u64) {
        loop {
            if let PublicSessionEvent::Ready { connection_epoch } = self.next_event_held().await {
                assert_eq!(connection_epoch, epoch, "a ready must belong to its epoch");
                return;
            }
        }
    }

    async fn wait_ended(&mut self) -> (u64, String) {
        loop {
            if let PublicSessionEvent::ConnectionEnded {
                connection_epoch,
                detail,
            } = self.next_event_held().await
            {
                return (connection_epoch, detail);
            }
        }
    }

    async fn wait_pong(&mut self) {
        loop {
            if matches!(
                self.next_event_held().await,
                PublicSessionEvent::PongReceived { .. }
            ) {
                return;
            }
        }
    }

    /// Waits for the subscription request, matching the route's own shape.
    async fn subscription(&mut self, socket: &mut Socket) -> (Value, Vec<String>) {
        loop {
            let text = Self::next_message_held(socket).await;
            let text = text.to_text().expect("venue request is text");
            if let Sent::Subscribe(request, topics) = parse_sent(self.route, text) {
                return (request, topics);
            }
        }
    }

    /// Serves the acknowledged (or deliberately unacknowledged) subscription
    /// and the heartbeats that follow it. Returns the topics the session sent
    /// and how long it served.
    async fn serve(
        &mut self,
        socket: &mut Socket,
        service: Service,
        epoch: u64,
    ) -> (Vec<String>, Duration) {
        let (request, topics) = self.subscription(socket).await;
        match service {
            Service::Unacknowledged => {}
            Service::RateLimited => {
                socket
                    .send(acknowledgement(self.route, &request, &topics))
                    .await
                    .unwrap();
                self.wait_ready(epoch).await;
                socket
                    .send(Message::Close(Some(CloseFrame {
                        code: 1013.into(),
                        reason: "rate limited".into(),
                    })))
                    .await
                    .unwrap();
                return (topics, Duration::ZERO);
            }
            _ => {
                socket
                    .send(acknowledgement(self.route, &request, &topics))
                    .await
                    .unwrap();
                self.wait_ready(epoch).await;
                if service == Service::Refused {
                    socket.send(refusal(self.route, &request)).await.unwrap();
                }
            }
        }
        let served = self.serve_heartbeats(socket, service.duration()).await;
        (topics, served)
    }

    /// Answers a heartbeat every interval until `duration` has elapsed on the
    /// paused clock, and reports how long it served.
    async fn serve_heartbeats(&mut self, socket: &mut Socket, duration: Duration) -> Duration {
        let interval = self.route.heartbeat_interval();
        let mut served = Duration::ZERO;
        while served < duration {
            let step = (duration - served).min(interval);
            advance(step).await;
            served += step;
            if step == interval {
                match Self::next_message_held(socket).await {
                    // Kraken futures heartbeats with a WebSocket ping.
                    Message::Ping(payload) => {
                        socket.send(Message::Pong(payload)).await.unwrap();
                        self.wait_pong().await;
                    }
                    Message::Text(text) => {
                        let Sent::Ping(ping) = parse_sent(self.route, text.as_str()) else {
                            panic!("{} sent no heartbeat at {served:?}", self.route.label());
                        };
                        socket.send(pong(self.route, &ping)).await.unwrap();
                        self.wait_pong().await;
                    }
                    other => panic!(
                        "{} sent no heartbeat at {served:?}: {other:?}",
                        self.route.label(),
                    ),
                }
            }
        }
        served
    }

    /// Breaks the connection and reports the epoch and detail it ended with.
    async fn break_connection(
        &mut self,
        mut socket: Socket,
        fault: Fault,
        served: Duration,
    ) -> (u64, String) {
        match fault {
            Fault::Transport => {
                drop(socket);
                let (epoch, detail) = self.wait_ended().await;
                assert!(
                    detail.contains("transport failed"),
                    "a reset socket must end the connection as a transport failure, got: {detail}",
                );
                (epoch, detail)
            }
            Fault::Heartbeat => {
                // The last answered ping is at most one interval before the
                // next one.
                let interval = self.route.heartbeat_interval();
                let since_last =
                    Duration::from_millis(served.as_millis() as u64 % interval.as_millis() as u64);
                advance(interval - since_last).await;
                let message = Self::next_message_held(&mut socket).await;
                let ping = match message {
                    Message::Ping(_) => true,
                    Message::Text(text) => {
                        matches!(parse_sent(self.route, text.as_str()), Sent::Ping(_))
                    }
                    _ => false,
                };
                assert!(
                    ping,
                    "{} must be waiting on a heartbeat",
                    self.route.label(),
                );
                advance(HEARTBEAT_TIMEOUT).await;
                // The socket stays open so the missed heartbeat, not a reset,
                // is what ends the connection.
                let (epoch, detail) = self.wait_ended().await;
                drop(socket);
                assert!(
                    detail.contains("heartbeat was not acknowledged"),
                    "an unanswered ping must end as a heartbeat timeout, got: {detail}",
                );
                (epoch, detail)
            }
        }
    }

    /// Opens the next connection the session makes, holding the clock.
    async fn connect_held(&mut self) -> Socket {
        if let Some(token) = &self.token {
            let mut stream = accept_tcp_held(token).await;
            answer_token(&mut stream, self.websocket.local_addr().unwrap()).await;
        }
        let stream = accept_tcp_held(&self.websocket).await;
        welcome(self.route, stream).await
    }

    /// Advances by `after` and opens the connection that is due by then.
    async fn expect_connection(&mut self, after: Duration) -> Socket {
        advance(after).await;
        self.connect_held().await
    }

    /// Advances by `after` and proves the session has not reconnected.
    ///
    /// The clock stays held while the session task gets several turns, so the
    /// answer does not depend on one scheduler or loopback round trip.
    async fn assert_no_connection(&mut self, after: Duration) {
        advance(after).await;
        let started = std::time::Instant::now();
        loop {
            assert!(
                !self.connection_pending_now(),
                "{} reconnected before its wait was due",
                self.route.label(),
            );
            if started.elapsed() >= PROBE_LIMIT {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    fn connection_pending_now(&mut self) -> bool {
        let pending = if let Some(token) = &self.token {
            token.accept().now_or_never()
        } else {
            self.websocket.accept().now_or_never()
        };
        match pending {
            Some(Ok((stream, _))) => {
                drop(stream);
                true
            }
            _ => false,
        }
    }

    /// One connection that fails as soon as it opens, then the wait that
    /// follows it. The last failure keeps its wait unspent, so the caller can
    /// prove the sequence has not restarted.
    async fn failed_connection(&mut self, attempt: u32) {
        let socket = self.connect_held().await;
        drop(socket);
        let _ = self.wait_ended().await;
        if attempt + 1 < ACCUMULATED_FAILURES {
            advance(backoff(attempt) + Duration::from_millis(100)).await;
        }
    }

    /// One dial that never completes its WebSocket upgrade, then the wait that
    /// follows it. A dial failure cannot arm the healthy-session reset.
    async fn failed_dial(&mut self, attempt: u32) {
        let stream = accept_tcp_held(&self.websocket).await;
        drop(stream);
        let _ = self.wait_ended().await;
        if attempt + 1 < ACCUMULATED_FAILURES {
            advance(backoff(attempt) + Duration::from_millis(100)).await;
        }
    }
}

fn backoff(attempt: u32) -> Duration {
    ReconnectPolicy::new(FLOOR.as_millis() as u64, CAP.as_millis() as u64)
        .unwrap()
        .base_delay(attempt)
}

/// Accepts the next loopback TCP connection with the paused clock held: the
/// peer's socket is in flight and letting the clock jump to a deadline would
/// time the attempt out first.
async fn accept_tcp_held(listener: &TcpListener) -> TcpStream {
    let accept = listener.accept();
    tokio::pin!(accept);
    let started = std::time::Instant::now();
    loop {
        tokio::select! {
            biased;
            accepted = &mut accept => return accepted.unwrap().0,
            () = tokio::task::yield_now() => assert!(
                started.elapsed() < HOLD_LIMIT,
                "a loopback connection did not arrive within {HOLD_LIMIT:?} of real time",
            ),
        }
    }
}

/// Completes the loopback upgrade with the paused clock held: the peer's
/// handshake frames are already in flight, and letting the clock jump to a
/// session deadline would time the attempt out first.
async fn accept_websocket(stream: TcpStream) -> Socket {
    let handshake = tokio_tungstenite::accept_async(stream);
    tokio::pin!(handshake);
    let started = std::time::Instant::now();
    loop {
        tokio::select! {
            biased;
            result = &mut handshake => {
                return result.expect("loopback WebSocket handshake must complete");
            }
            () = tokio::task::yield_now() => assert!(
                started.elapsed() < HOLD_LIMIT,
                "the loopback WebSocket handshake did not complete within {HOLD_LIMIT:?} of real time",
            ),
        }
    }
}

/// Accepts one loopback connection. The socket resets on close so a dropped
/// peer is a transport failure, never a clean end.
#[allow(deprecated)]
async fn welcome(route: Route, stream: TcpStream) -> Socket {
    stream.set_linger(Some(Duration::ZERO)).unwrap();
    let mut socket = accept_websocket(stream).await;
    if route.is_kucoin() {
        // KuCoin greets before it accepts any subscription.
        socket
            .send(Message::text(r#"{"type":"welcome"}"#))
            .await
            .unwrap();
    }
    socket
}

async fn answer_token(stream: &mut TcpStream, websocket: SocketAddr) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let mut byte = [0_u8; 1];
        let read = stream.read(&mut byte);
        tokio::pin!(read);
        let started = std::time::Instant::now();
        loop {
            tokio::select! {
                biased;
                read = &mut read => {
                    if read.unwrap() == 0 {
                        break;
                    }
                    request.push(byte[0]);
                    break;
                }
                () = tokio::task::yield_now() => assert!(
                    started.elapsed() < HOLD_LIMIT,
                    "the token request did not arrive within {HOLD_LIMIT:?} of real time",
                ),
            }
        }
    }
    let body = json!({
        "code": "200000",
        "data": {
            "token": "token",
            "instanceServers": [{
                "endpoint": format!("ws://{websocket}"),
                "encrypt": true,
                "protocol": "websocket",
                "pingInterval": HEARTBEAT_INTERVAL.as_millis() as u64,
                "pingTimeout": HEARTBEAT_TIMEOUT.as_millis() as u64,
            }],
        },
    })
    .to_string();
    stream
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

fn kucoin_config(token: SocketAddr, route: KucoinWsRoute, topic: &str) -> KucoinSessionConfig {
    let venue = v1::ExiVenue::Kucoin;
    let mut endpoints = VenueDefinition::for_venue(venue).production_endpoints();
    endpoints.spot_rest = format!("http://{token}").parse().unwrap();
    endpoints.futures_rest = endpoints.spot_rest.clone();
    let config = VenueConfig {
        venue,
        http: VenueHttpSettings {
            spot_receive_window_ms: 5000,
            futures_receive_window_ms: 5000,
            timeout_ms: 5000,
            pool_max_idle_per_host: 1,
            pool_idle_timeout_ms: 5000,
            connect_timeout_ms: 5000,
            tcp_keepalive_ms: 5000,
        },
        settings: venue_registry::venue(venue)
            .unwrap()
            .settings(&Default::default(), None)
            .unwrap(),
        account: None,
        credentials: None,
        endpoints_override: Some(endpoints.clone()),
    };
    let authority = RestAuthority::new(
        &[config],
        "127.0.0.1".parse().unwrap(),
        Default::default(),
        clock::WallClock::System,
    )
    .unwrap();
    KucoinSessionConfig::new(
        KucoinRestClient::public(reqwest::Client::new(), endpoints).unwrap(),
        authority,
        "reconnect-test".into(),
        route,
        vec![KucoinWsTopic {
            route,
            topic: topic.to_owned(),
        }],
        FLOOR.as_millis() as u64,
        1,
    )
    .unwrap()
}

/// What one healthy scenario measured.
#[derive(Debug)]
struct Measurement {
    scheduled_wait: Duration,
    next_epoch: u64,
    replayed: Vec<String>,
    fresh_subscription: Duration,
}

/// Fails four times, serves `service` on the fifth connection, breaks it, and
/// then reads the wait, epoch and replayed topics of the connection after it.
async fn run(route: Route, fault: Fault, service: Service) -> Measurement {
    let mut harness = Harness::start(route).await;
    for attempt in 0..ACCUMULATED_FAILURES {
        harness.failed_connection(attempt).await;
    }
    // The fifth connection is due after the fourth wait, 1–2 s: prove it is
    // still in force, then let it pass.
    harness.assert_no_connection(FOURTH_WAIT_PROOF).await;
    let mut socket = harness
        .expect_connection(FOURTH_WAIT_UPPER + Duration::from_millis(100))
        .await;
    let (epoch, reconnected) = harness.wait_connected().await;
    assert!(reconnected, "the fifth connection is a reconnect");
    assert_eq!(epoch, ACCUMULATED_FAILURES as u64 + 1);
    let (topics, served) = harness.serve(&mut socket, service, epoch).await;
    let (ended_epoch, _) = harness.break_connection(socket, fault, served).await;
    assert_eq!(ended_epoch, epoch);
    let broken_at = Instant::now();
    let mut next = harness.expect_connection(FLOOR).await;
    let scheduled_wait = Instant::now() - broken_at;
    let (next_epoch, reconnected) = harness.wait_connected().await;
    assert_eq!(next_epoch, epoch + 1, "the reconnect must take a new epoch");
    assert!(reconnected, "the next connection is a reconnect");
    let (request, replayed) = harness.subscription(&mut next).await;
    socket_ack(&mut harness, &mut next, &request, &replayed, next_epoch).await;
    let fresh_subscription = Instant::now() - broken_at;
    assert_eq!(
        replayed, topics,
        "the reconnect must replay its subscriptions"
    );
    harness.stop();
    Measurement {
        scheduled_wait,
        next_epoch,
        replayed,
        fresh_subscription,
    }
}

async fn socket_ack(
    harness: &mut Harness,
    socket: &mut Socket,
    request: &Value,
    topics: &[String],
    epoch: u64,
) {
    socket
        .send(acknowledgement(harness.route, request, topics))
        .await
        .unwrap();
    harness.wait_ready(epoch).await;
}

async fn exercise(route: Route) {
    for fault in [Fault::Transport, Fault::Heartbeat] {
        let measurement = run(route, fault, Service::Healthy).await;
        assert!(
            measurement.scheduled_wait <= FLOOR + Duration::from_millis(50),
            "{} after {}: a healthy minute must retry at the floor, waited {:?}",
            route.label(),
            fault.label(),
            measurement.scheduled_wait,
        );
        assert_eq!(
            measurement.next_epoch,
            ACCUMULATED_FAILURES as u64 + 2,
            "{} after {}",
            route.label(),
            fault.label(),
        );
        assert!(
            !measurement.replayed.is_empty(),
            "the reconnect must report what it replayed",
        );
        assert!(
            measurement.fresh_subscription >= measurement.scheduled_wait,
            "a fresh subscription cannot precede the scheduled wait",
        );
        println!("{} {}: {measurement:?}", route.label(), fault.label());
    }
}

/// A service connection that must not restore the retry sequence.
async fn assert_keeps_backing_off(route: Route, service: Service) {
    let mut harness = Harness::start(route).await;
    for attempt in 0..ACCUMULATED_FAILURES {
        harness.failed_connection(attempt).await;
    }
    harness.assert_no_connection(FOURTH_WAIT_PROOF).await;
    let mut socket = harness
        .expect_connection(FOURTH_WAIT_UPPER + Duration::from_millis(100))
        .await;
    let (epoch, _) = harness.wait_connected().await;
    let (_, served) = harness.serve(&mut socket, service, epoch).await;
    let _ = harness
        .break_connection(socket, Fault::Transport, served)
        .await;
    harness.assert_no_connection(FOURTH_WAIT_PROOF).await;
    harness.stop();
}

/// Runs `future` under a real-time bound, so a stuck session fails instead of
/// hanging the suite.
async fn guarded<F: std::future::Future>(what: &str, future: F) -> F::Output {
    let started = std::time::Instant::now();
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            output = &mut future => return output,
            () = tokio::task::yield_now() => assert!(
                started.elapsed() < GUARD_LIMIT,
                "{what} did not finish within {GUARD_LIMIT:?} of real time",
            ),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn bybit_spot_healthy_service_starts_a_fresh_retry_sequence() {
    guarded("Bybit spot reconnect", exercise(Route::BybitSpot)).await;
}

#[tokio::test(start_paused = true)]
async fn bybit_futures_healthy_service_starts_a_fresh_retry_sequence() {
    guarded("Bybit futures reconnect", exercise(Route::BybitFutures)).await;
}

#[tokio::test(start_paused = true)]
async fn kucoin_futures_healthy_service_starts_a_fresh_retry_sequence() {
    guarded("KuCoin futures reconnect", exercise(Route::KucoinFutures)).await;
}

#[tokio::test(start_paused = true)]
async fn mexc_spot_healthy_service_starts_a_fresh_retry_sequence() {
    guarded("MEXC spot reconnect", exercise(Route::MexcSpot)).await;
}

#[tokio::test(start_paused = true)]
async fn a_short_session_keeps_escalating() {
    guarded(
        "MEXC short session",
        assert_keeps_backing_off(Route::MexcSpot, Service::Short),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_refused_topic_cancels_the_reset() {
    guarded(
        "Bybit refused topic",
        assert_keeps_backing_off(Route::BybitSpot, Service::Refused),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_unacknowledged_topic_never_resets() {
    guarded(
        "MEXC unacknowledged topic",
        assert_keeps_backing_off(Route::MexcSpot, Service::Unacknowledged),
    )
    .await;
}

/// The routes outside the four keep the ordinary backoff after a healthy
/// minute.
#[tokio::test(start_paused = true)]
async fn mexc_futures_does_not_reset() {
    guarded(
        "MEXC futures healthy minute",
        assert_keeps_backing_off(Route::MexcFutures, Service::Healthy),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn kucoin_spot_does_not_reset() {
    guarded(
        "KuCoin spot healthy minute",
        assert_keeps_backing_off(Route::KucoinSpot, Service::Healthy),
    )
    .await;
}

/// A dial that never completes its upgrade keeps the sequence and takes no
/// epoch.
#[tokio::test(start_paused = true)]
async fn a_failed_dial_keeps_the_sequence_and_the_epoch() {
    guarded("Bybit failed dial", async {
        let mut harness = Harness::start(Route::BybitSpot).await;
        for attempt in 0..ACCUMULATED_FAILURES {
            harness.failed_dial(attempt).await;
        }
        harness.assert_no_connection(FOURTH_WAIT_PROOF).await;
        let _ = harness
            .expect_connection(FOURTH_WAIT_UPPER + Duration::from_millis(100))
            .await;
        let (epoch, reconnected) = harness.wait_connected().await;
        assert_eq!(epoch, 1, "a failed dial never took an epoch");
        assert!(
            !reconnected,
            "the first opened connection is not a reconnect"
        );
        harness.stop();
    })
    .await;
}

/// An acknowledgement arms the reset, but a later subscription that is still
/// unacknowledged disarms it again.
#[tokio::test(start_paused = true)]
async fn a_later_unacknowledged_subscription_cancels_the_reset() {
    guarded("MEXC later unacknowledged subscription", async {
        let mut harness = Harness::start(Route::MexcSpot).await;
        for attempt in 0..ACCUMULATED_FAILURES {
            harness.failed_connection(attempt).await;
        }
        harness.assert_no_connection(FOURTH_WAIT_PROOF).await;
        let mut socket = harness
            .expect_connection(FOURTH_WAIT_UPPER + Duration::from_millis(100))
            .await;
        let (epoch, _) = harness.wait_connected().await;
        // The first subscription is acknowledged and arms the reset.
        let (request, topics) = harness.subscription(&mut socket).await;
        socket_ack(&mut harness, &mut socket, &request, &topics, epoch).await;
        // A later subscription goes out and is never acknowledged.
        harness
            .subscribe_extra("spot@public.aggre.deals.v3.api.pb@ETHUSDT", "ETHUSDT")
            .await;
        let (_, later) = harness.subscription(&mut socket).await;
        assert_eq!(
            later,
            vec!["spot@public.aggre.deals.v3.api.pb@ETHUSDT".to_owned()]
        );
        // The connection still serves a full minute, but it is not healthy.
        let served = harness.serve_heartbeats(&mut socket, HEALTHY_AFTER).await;
        let _ = harness
            .break_connection(socket, Fault::Transport, served)
            .await;
        harness.assert_no_connection(FOURTH_WAIT_PROOF).await;
        harness.stop();
    })
    .await;
}

/// Kraken futures keeps the ordinary backoff after a healthy minute.
#[tokio::test(start_paused = true)]
async fn kraken_futures_does_not_reset() {
    guarded(
        "Kraken futures healthy minute",
        assert_keeps_backing_off(Route::KrakenFutures, Service::Healthy),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_close_is_reported_and_retries_at_the_floor() {
    guarded("MEXC rate-limit close", async {
        let mut harness = Harness::start(Route::MexcSpot).await;
        for attempt in 0..ACCUMULATED_FAILURES {
            harness.failed_connection(attempt).await;
        }
        harness.assert_no_connection(FOURTH_WAIT_PROOF).await;
        let mut socket = harness
            .expect_connection(FOURTH_WAIT_UPPER + Duration::from_millis(100))
            .await;
        let (epoch, _) = harness.wait_connected().await;
        harness
            .serve(&mut socket, Service::RateLimited, epoch)
            .await;
        let mut rate_limited = false;
        loop {
            match harness.next_event_held().await {
                PublicSessionEvent::RateLimitedClose {
                    connection_epoch,
                    code,
                } => {
                    assert_eq!(connection_epoch, epoch);
                    assert_eq!(code, 1013);
                    rate_limited = true;
                }
                PublicSessionEvent::ConnectionEnded { .. } => break,
                _ => {}
            }
        }
        assert!(rate_limited, "the rate-limit close must be reported");
        // A clean end retries at the floor, whatever the previous streak.
        let _ = harness.expect_connection(FLOOR).await;
        harness.stop();
    })
    .await;
}

/// A connection that fails again before its minute is up continues the
/// sequence instead of restarting it.
#[tokio::test(start_paused = true)]
async fn a_second_failure_before_health_keeps_escalating() {
    guarded("MEXC second failure", async {
        let mut harness = Harness::start(Route::MexcSpot).await;
        for attempt in 0..ACCUMULATED_FAILURES {
            harness.failed_connection(attempt).await;
        }
        harness.assert_no_connection(FOURTH_WAIT_PROOF).await;
        let mut socket = harness
            .expect_connection(FOURTH_WAIT_UPPER + Duration::from_millis(100))
            .await;
        let (epoch, _) = harness.wait_connected().await;
        let (_, served) = harness.serve(&mut socket, Service::Healthy, epoch).await;
        let _ = harness
            .break_connection(socket, Fault::Transport, served)
            .await;
        // The healthy minute resets the sequence once.
        let mut next = harness.expect_connection(FLOOR).await;
        // Each short connection climbs the sequence again: their waits are at
        // most 500 ms, 1 s and 2 s, so the third is proved by absence at 900 ms.
        for wait in [Duration::from_millis(600), Duration::from_millis(1_100)] {
            let (epoch, _) = harness.wait_connected().await;
            let (_, served) = harness.serve(&mut next, Service::Brief, epoch).await;
            let _ = harness
                .break_connection(next, Fault::Transport, served)
                .await;
            next = harness.expect_connection(wait).await;
        }
        let (epoch, _) = harness.wait_connected().await;
        let (_, served) = harness.serve(&mut next, Service::Brief, epoch).await;
        let _ = harness
            .break_connection(next, Fault::Transport, served)
            .await;
        harness.assert_no_connection(FOURTH_WAIT_PROOF).await;
        harness.stop();
    })
    .await;
}
