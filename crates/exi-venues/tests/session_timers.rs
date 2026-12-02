//! The shared public-session driver's timer matrix.
//!
//! Every declared public venue reaches one driver,
//! [`exi_venues::venue::public_session::run_session`], through
//! [`SessionVenue`]. The driver checks a pending heartbeat or subscription
//! when its deadline falls due. Its timer behavior branches on one venue fact,
//! [`SessionVenue::WS_PONG_ANSWERS_PING`] (whether a WebSocket pong answers the
//! configured heartbeat). The other venues' facts are the `SessionTarget` the
//! venue supplies: heartbeat interval, answer deadline and read-idle bound.
//!
//! [`FakeSession`] is const-generic over that fact. A loopback WebSocket server
//! answers the heartbeat with a WebSocket pong or with a control frame the
//! classifier reports as [`Control::Pong`], withholds the answer, or leaves a
//! subscription unacknowledged. Each case asserts how the connection ends and
//! the virtual time at which it ends. The test runs on a paused Tokio clock,
//! so representative intervals pass in milliseconds.
//!
//! Tokio moves a paused clock to its next timer whenever the runtime idles,
//! and an idle turn does not wait for loopback delivery. While a frame the
//! case waits for is in flight, the test holds the clock by yielding, under a
//! real-time bound so a broken driver fails instead of hanging. With nothing
//! in flight, the clock moves to the driver's next timer.
//!
//! Kraken's retained-wire case stays in
//! `exi-suite/tests/kraken_keepalive.rs`: one real protocol sample. This
//! file proves the shared driver, not a venue.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::time::Duration;

use exi_venues::venue::public_session::{
    run_session, Control, Heartbeat, PendingRequest, Ping, PublicSessionEvent, Request,
    SessionTarget, SessionVenue,
};
use exi_venues::venue::ReconnectPolicy;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

/// Representative heartbeat intervals: the session pings every 30 s and
/// expects an answer within 15 s.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(15);

/// An answer deadline that ends between whole seconds of the connection, as a
/// production ping's does: the ping goes out just after its heartbeat tick.
const OFF_TICK_HEARTBEAT_TIMEOUT: Duration = Duration::from_millis(15_500);

/// Shorter than the next ping's answer deadline, so read silence ends the
/// connection first. With an answer to the first ping it also proves the
/// answer renewed the bound: the connection reaches a second ping at 60 s and
/// ends at 70 s, where an unrenewed bound would have ended it at 40 s.
const SHORT_READ_IDLE: Duration = Duration::from_secs(40);

/// Longer than a ping and its answer deadline, so an unanswered ping ends the
/// connection before read silence does.
const LONG_READ_IDLE: Duration = Duration::from_secs(60);

/// The driver's subscription acknowledgement deadline, which its
/// `SubscriptionTimedOut` detail also states.
const SUBSCRIPTION_DEADLINE: Duration = Duration::from_secs(10);

/// When a later command subscribes, between whole seconds of the connection.
const COMMAND_SUBSCRIPTION_AFTER: Duration = Duration::from_millis(2_500);

/// When a command subscribes while the first ping awaits its later answer
/// deadline.
const SUBSCRIPTION_DURING_PING: Duration = Duration::from_millis(32_500);

/// The topic a subscribing fake connection asks for.
const FAKE_TOPIC: &str = "fake";

/// How long a held loopback exchange may take in real time.
const HOLD_LIMIT: Duration = Duration::from_secs(5);

/// How far past its deadline a case may end: Tokio rounds a timer up to the
/// next millisecond.
const DEADLINE_SLACK: Duration = Duration::from_millis(10);

/// How the loopback server answers a heartbeat.
#[derive(Clone, Copy)]
enum Answer {
    /// A WebSocket pong frame.
    WebSocketPong,
    /// A text frame the venue classifier reports as `Control::Pong`.
    ClassifiedPong,
}

/// When a connection subscribes.
#[derive(Clone, Copy)]
enum Subscription {
    Never,
    /// When the connection opens.
    AtOpen,
    /// On a command this long after the connection opened.
    ByCommandAfter(Duration),
}

/// One connection's timers, peer and subscription.
#[derive(Clone, Copy)]
struct Case {
    heartbeat_timeout: Duration,
    read_idle_timeout: Duration,
    /// Heartbeats the peer answers before it goes silent.
    answered: usize,
    answer: Answer,
    subscription: Subscription,
}

/// A silent peer under the representative heartbeat and the short read-idle
/// bound; each case states how it differs.
const SILENT_PEER: Case = Case {
    heartbeat_timeout: HEARTBEAT_TIMEOUT,
    read_idle_timeout: SHORT_READ_IDLE,
    answered: 0,
    answer: Answer::ClassifiedPong,
    subscription: Subscription::Never,
};

/// The driver fact under test, const-generic so each value is a case.
struct FakeSession<const PONG_ANSWERS_PING: bool> {
    url: String,
    heartbeat_timeout: Duration,
    read_idle_timeout: Duration,
    /// Whether a new connection queues one subscription.
    subscribes_at_open: bool,
    next_ping: u64,
}

impl<const PONG_ANSWERS_PING: bool> FakeSession<PONG_ANSWERS_PING> {
    fn new(url: String, case: Case) -> Self {
        Self {
            url,
            heartbeat_timeout: case.heartbeat_timeout,
            read_idle_timeout: case.read_idle_timeout,
            subscribes_at_open: matches!(case.subscription, Subscription::AtOpen),
            next_ping: 0,
        }
    }

    fn ping(&mut self) -> Ping {
        self.next_ping += 1;
        Ping {
            message: Message::text(format!(r#"{{"heartbeat":{}}}"#, self.next_ping)),
            request_id: Some(self.next_ping.to_string()),
        }
    }
}

fn subscription_request() -> Request<()> {
    Request {
        text: format!(r#"{{"subscribe":"{FAKE_TOPIC}"}}"#),
        key: (),
        topics: vec![FAKE_TOPIC.to_owned()],
        subscribe: true,
    }
}

impl<const PONG_ANSWERS_PING: bool> SessionVenue for FakeSession<PONG_ANSWERS_PING> {
    const NAME: &'static str = "Fake";
    const WS_PONG_ANSWERS_PING: bool = PONG_ANSWERS_PING;

    /// A command subscribes.
    type Command = ();
    type RequestKey = ();
    type Error = Infallible;

    fn first_connection_epoch(&self) -> u64 {
        1
    }

    fn reconnect_policy(&self) -> ReconnectPolicy {
        ReconnectPolicy::new(250, 30_000).expect("fake reconnect policy must be valid")
    }

    async fn connection_target(
        &mut self,
        _connection_epoch: u64,
    ) -> Result<SessionTarget<Self>, Self::Error> {
        Ok(SessionTarget {
            url: self.url.clone(),
            deflate: false,
            headers: &[],
            heartbeat: Some(Heartbeat {
                interval: HEARTBEAT_INTERVAL,
                timeout: self.heartbeat_timeout,
                ping: Self::ping,
            }),
            read_idle_timeout: Some(self.read_idle_timeout),
            lifetime: None,
        })
    }

    fn open_connection(
        &mut self,
        requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<(), Self::Error> {
        if self.subscribes_at_open {
            requests.push(subscription_request());
        }
        Ok(())
    }

    fn command(
        &mut self,
        _command: Self::Command,
        _queued: &mut mpsc::Receiver<Self::Command>,
        requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Option<String>, Self::Error> {
        requests.push(subscription_request());
        Ok(None)
    }

    fn classify(
        &mut self,
        _connection_epoch: u64,
        text: &str,
        _pending: &mut VecDeque<PendingRequest<Self::RequestKey>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        // The loopback server sends a heartbeat answer or a marker data frame.
        let frame: serde_json::Value =
            serde_json::from_str(text).expect("fake venue control frame must be JSON");
        if let Some(id) = frame["pong"].as_u64() {
            return Ok(Control::Pong {
                request_id: Some(id.to_string()),
            });
        }
        assert!(
            frame["marker"].is_u64(),
            "fake venue frame must be a pong or a marker: {text}"
        );
        Ok(Control::Data)
    }
}

/// The events reported before the case ended.
struct Observed {
    connected: usize,
    ready: usize,
    /// Data frames other than markers.
    frames: usize,
    /// Marker frames, which the peer sends after an answer the venue does not
    /// take as a pong.
    markers: usize,
    pings: usize,
    pongs: usize,
    /// The topics and detail of a subscription timeout.
    timed_out: Option<(Vec<String>, String)>,
    /// How the connection ended.
    detail: String,
    /// Virtual time from `Connected` to the event that ended the case.
    elapsed: Duration,
}

/// The session's next event, with the paused clock held still while a
/// loopback frame is in flight.
async fn next_event_held(events: &mut mpsc::Receiver<PublicSessionEvent>) -> PublicSessionEvent {
    let started = std::time::Instant::now();
    loop {
        tokio::select! {
            biased;
            event = events.recv() => return event.expect("driver must report until it stops"),
            () = tokio::task::yield_now() => assert!(
                started.elapsed() < HOLD_LIMIT,
                "a loopback frame did not arrive within {HOLD_LIMIT:?} of real time"
            ),
        }
    }
}

/// Runs one connection against a loopback peer that answers `case.answered`
/// heartbeats and then holds the socket open without reading. A subscribing
/// case ends at the subscription timeout; every other case ends with the
/// connection.
async fn run_case<const PONG_ANSWERS_PING: bool>(case: Case) -> Observed {
    tokio::time::pause();
    let marker = !PONG_ANSWERS_PING && matches!(case.answer, Answer::WebSocketPong);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback public-session server must bind");
    let address = listener
        .local_addr()
        .expect("loopback address must be known");
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(serve(listener, case.answer, case.answered, marker, stopped));

    let (commands, receiver) = mpsc::channel(1);
    let (sender, mut events) = mpsc::channel(16);
    let session = tokio::spawn(run_session(
        FakeSession::<PONG_ANSWERS_PING>::new(format!("ws://{address}"), case),
        receiver,
        sender,
    ));

    let mut observed = Observed {
        connected: 0,
        ready: 0,
        frames: 0,
        markers: 0,
        pings: 0,
        pongs: 0,
        timed_out: None,
        detail: String::new(),
        elapsed: Duration::ZERO,
    };
    let mut connected_at = None;
    // The connection is in flight until `Connected`. An answered ping is in
    // flight until the driver reports its pong or, for an answer the venue
    // does not take as a pong, the marker the peer sends after it.
    let mut held = true;
    loop {
        let event = if held {
            next_event_held(&mut events).await
        } else {
            events
                .recv()
                .await
                .expect("driver must report until it stops")
        };
        match event {
            PublicSessionEvent::Connected {
                connection_epoch,
                reconnected,
            } => {
                assert_eq!(connection_epoch, 1);
                assert!(!reconnected);
                observed.connected += 1;
                connected_at = Some(Instant::now());
                held = false;
                if let Subscription::ByCommandAfter(after) = case.subscription {
                    // Nothing is in flight, so the clock may move to the command.
                    tokio::time::sleep(after).await;
                    commands
                        .send(())
                        .await
                        .expect("the session must take the subscribing command");
                }
            }
            PublicSessionEvent::PingSent { connection_epoch } => {
                assert_eq!(connection_epoch, 1);
                observed.pings += 1;
                held = observed.pings <= case.answered;
            }
            PublicSessionEvent::PongReceived { connection_epoch } => {
                assert_eq!(connection_epoch, 1);
                observed.pongs += 1;
                held = false;
            }
            PublicSessionEvent::Frame {
                connection_epoch,
                payload,
                ..
            } => {
                assert_eq!(connection_epoch, 1);
                let frame: serde_json::Value =
                    serde_json::from_slice(&payload).expect("fake venue frame must be JSON");
                if frame["marker"].is_u64() {
                    observed.markers += 1;
                    held = false;
                } else {
                    observed.frames += 1;
                }
            }
            PublicSessionEvent::Ready { connection_epoch } => {
                assert_eq!(connection_epoch, 1);
                observed.ready += 1;
            }
            PublicSessionEvent::ControlHandled { connection_epoch } => {
                assert_eq!(connection_epoch, 1);
            }
            PublicSessionEvent::SubscriptionTimedOut {
                connection_epoch,
                topics,
                detail,
            } => {
                assert_eq!(connection_epoch, 1);
                observed.timed_out = Some((topics, detail));
                if !matches!(case.subscription, Subscription::Never) {
                    break;
                }
            }
            PublicSessionEvent::ConnectionEnded {
                connection_epoch,
                detail,
            } => {
                assert_eq!(connection_epoch, 1);
                observed.detail = detail;
                break;
            }
            PublicSessionEvent::SubscriptionRefused { .. }
            | PublicSessionEvent::SubscriptionAcknowledged { .. }
            | PublicSessionEvent::SubscriptionAttributionUnavailable { .. }
            | PublicSessionEvent::RateLimitedClose { .. } => {
                panic!("fake venue sends no acknowledgement, refusal or rate-limit close")
            }
        }
    }
    observed.elapsed =
        Instant::now() - connected_at.expect("the session must connect before the case ends");

    session.abort();
    let _ = session.await;
    let _ = stop.send(());
    server
        .await
        .expect("loopback public-session server must finish");
    observed
}

/// Answers `answered` heartbeats, following each with a marker frame when
/// `marker` is set, then holds the socket open without reading so later
/// heartbeats go unanswered.
async fn serve(
    listener: TcpListener,
    answer: Answer,
    answered: usize,
    marker: bool,
    stopped: oneshot::Receiver<()>,
) {
    let (stream, _) = listener
        .accept()
        .await
        .expect("loopback server must accept the one connection");
    let mut socket = tokio_tungstenite::accept_async(stream)
        .await
        .expect("loopback WebSocket handshake must complete");
    for _ in 0..answered {
        let message = socket
            .next()
            .await
            .expect("loopback server must receive the heartbeat")
            .expect("loopback WebSocket must stay open for the heartbeat");
        let text = message
            .to_text()
            .expect("fake venue heartbeat is a text frame");
        let heartbeat: serde_json::Value =
            serde_json::from_str(text).expect("fake venue heartbeat must be JSON");
        let id = heartbeat["heartbeat"]
            .as_u64()
            .expect("fake venue heartbeat must carry its id");
        match answer {
            Answer::WebSocketPong => {
                socket
                    .send(Message::Pong(Default::default()))
                    .await
                    .expect("loopback WebSocket must accept the pong");
            }
            Answer::ClassifiedPong => {
                socket
                    .send(Message::text(format!(r#"{{"pong":{id}}}"#)))
                    .await
                    .expect("loopback WebSocket must accept the classified pong");
            }
        }
        if marker {
            socket
                .send(Message::text(format!(r#"{{"marker":{id}}}"#)))
                .await
                .expect("loopback WebSocket must accept the marker");
        }
    }
    let _ = stopped.await;
    drop(socket);
}

fn assert_ended_after(observed: &Observed, expected: Duration) {
    assert!(
        observed.elapsed >= expected && observed.elapsed < expected + DEADLINE_SLACK,
        "the case must end {expected:?} after connecting, ended after {:?}: {}",
        observed.elapsed,
        observed.detail
    );
}

fn assert_quiet_peer(observed: &Observed) {
    assert_eq!(observed.connected, 1, "one connection must be reported");
    assert_eq!(
        observed.ready, 0,
        "the fake venue's peer acknowledges nothing"
    );
    assert_eq!(observed.frames, 0, "the fake venue sends no data frames");
}

fn assert_answer_renews_read_idle(observed: &Observed) {
    assert_quiet_peer(observed);
    assert_eq!(observed.markers, 0, "a pong answer needs no marker");
    assert_eq!(
        observed.pongs, 1,
        "the answer must be reported once: {}",
        observed.detail
    );
    assert_eq!(
        observed.pings, 2,
        "the renewed bound must allow a second ping: {}",
        observed.detail
    );
    assert!(
        observed.detail.contains("read was idle"),
        "the test answer must end the connection as read silence, got: {}",
        observed.detail
    );
    assert_ended_after(observed, HEARTBEAT_INTERVAL + SHORT_READ_IDLE);
}

fn assert_silence_ends_read_idle(observed: &Observed) {
    assert_quiet_peer(observed);
    assert_eq!(observed.markers, 0, "a silent peer sends no marker");
    assert_eq!(
        observed.pongs, 0,
        "a silent peer answers no heartbeat: {}",
        observed.detail
    );
    assert_eq!(
        observed.pings, 1,
        "read silence must end the connection after one unanswered ping: {}",
        observed.detail
    );
    assert!(
        observed.detail.contains("read was idle"),
        "silence must end the connection as read silence, got: {}",
        observed.detail
    );
    assert_ended_after(observed, SHORT_READ_IDLE);
}

fn assert_unanswered_ping_ends_heartbeat_timeout(observed: &Observed, timeout: Duration) {
    assert_quiet_peer(observed);
    assert_eq!(
        observed.pongs, 0,
        "no frame the venue takes as a pong arrives: {}",
        observed.detail
    );
    assert_eq!(
        observed.pings, 1,
        "the heartbeat answer deadline must end the connection before a second ping: {}",
        observed.detail
    );
    assert!(
        observed.detail.contains("heartbeat was not acknowledged"),
        "an unanswered ping must time out as a heartbeat, got: {}",
        observed.detail
    );
    assert_ended_after(observed, HEARTBEAT_INTERVAL + timeout);
}

fn assert_unacknowledged_subscription_times_out(observed: &Observed, sent_after: Duration) {
    assert_quiet_peer(observed);
    assert_eq!(
        observed.pings, 0,
        "the subscription deadline precedes the first ping"
    );
    let (topics, detail) = observed
        .timed_out
        .as_ref()
        .expect("an unacknowledged subscription must time out");
    assert_eq!(topics, &[FAKE_TOPIC.to_owned()]);
    assert!(
        detail.contains("no acknowledgement within 10 seconds"),
        "the timeout must state its deadline, got: {detail}"
    );
    assert_ended_after(observed, sent_after + SUBSCRIPTION_DEADLINE);
}

#[tokio::test]
async fn ws_pong_answer_renews_read_idle() {
    let observed = run_case::<true>(Case {
        answered: 1,
        answer: Answer::WebSocketPong,
        ..SILENT_PEER
    })
    .await;
    assert_answer_renews_read_idle(&observed);
}

#[tokio::test]
async fn classified_pong_answer_renews_read_idle() {
    let observed = run_case::<false>(Case {
        answered: 1,
        ..SILENT_PEER
    })
    .await;
    assert_answer_renews_read_idle(&observed);
}

#[tokio::test]
async fn ws_pong_silence_ends_read_idle() {
    let observed = run_case::<true>(SILENT_PEER).await;
    assert_silence_ends_read_idle(&observed);
}

#[tokio::test]
async fn classified_pong_silence_ends_read_idle() {
    let observed = run_case::<false>(SILENT_PEER).await;
    assert_silence_ends_read_idle(&observed);
}

#[tokio::test]
async fn ws_pong_unanswered_ping_ends_heartbeat_timeout() {
    let observed = run_case::<true>(Case {
        read_idle_timeout: LONG_READ_IDLE,
        ..SILENT_PEER
    })
    .await;
    assert_unanswered_ping_ends_heartbeat_timeout(&observed, HEARTBEAT_TIMEOUT);
}

#[tokio::test]
async fn classified_pong_unanswered_ping_ends_heartbeat_timeout() {
    let observed = run_case::<false>(Case {
        read_idle_timeout: LONG_READ_IDLE,
        ..SILENT_PEER
    })
    .await;
    assert_unanswered_ping_ends_heartbeat_timeout(&observed, HEARTBEAT_TIMEOUT);
}

/// A venue whose WebSocket pong does not answer its heartbeat times the ping
/// out even when the peer sends one.
#[tokio::test]
async fn ws_pong_does_not_answer_a_classified_heartbeat() {
    let observed = run_case::<false>(Case {
        read_idle_timeout: LONG_READ_IDLE,
        answered: 1,
        answer: Answer::WebSocketPong,
        ..SILENT_PEER
    })
    .await;
    assert_eq!(observed.markers, 1, "the peer's WebSocket pong must arrive");
    assert_unanswered_ping_ends_heartbeat_timeout(&observed, HEARTBEAT_TIMEOUT);
}

/// An answer deadline between whole seconds ends the connection when it falls
/// due, not at the next whole second.
#[tokio::test]
async fn unanswered_ping_times_out_at_its_deadline() {
    let observed = run_case::<false>(Case {
        heartbeat_timeout: OFF_TICK_HEARTBEAT_TIMEOUT,
        read_idle_timeout: LONG_READ_IDLE,
        ..SILENT_PEER
    })
    .await;
    assert_unanswered_ping_ends_heartbeat_timeout(&observed, OFF_TICK_HEARTBEAT_TIMEOUT);
}

#[tokio::test]
async fn subscription_at_open_times_out_at_its_deadline() {
    let observed = run_case::<false>(Case {
        read_idle_timeout: LONG_READ_IDLE,
        subscription: Subscription::AtOpen,
        ..SILENT_PEER
    })
    .await;
    assert_unacknowledged_subscription_times_out(&observed, Duration::ZERO);
}

/// A subscription a later command sends times out when its deadline falls
/// due, not at the next whole second of the connection.
#[tokio::test]
async fn command_subscription_times_out_at_its_deadline() {
    let observed = run_case::<false>(Case {
        read_idle_timeout: LONG_READ_IDLE,
        subscription: Subscription::ByCommandAfter(COMMAND_SUBSCRIPTION_AFTER),
        ..SILENT_PEER
    })
    .await;
    assert_unacknowledged_subscription_times_out(&observed, COMMAND_SUBSCRIPTION_AFTER);
}

/// A subscription a command sends while a ping with a later answer deadline
/// is pending times out at its own, earlier deadline.
#[tokio::test]
async fn command_subscription_before_a_pending_ping_deadline_times_out_first() {
    let observed = run_case::<false>(Case {
        heartbeat_timeout: OFF_TICK_HEARTBEAT_TIMEOUT,
        read_idle_timeout: LONG_READ_IDLE,
        subscription: Subscription::ByCommandAfter(SUBSCRIPTION_DURING_PING),
        ..SILENT_PEER
    })
    .await;
    assert_quiet_peer(&observed);
    assert_eq!(observed.pings, 1, "one ping must be pending");
    let (topics, detail) = observed.timed_out.as_ref().unwrap_or_else(|| {
        panic!(
            "the subscription must time out before the ping: {}",
            observed.detail
        )
    });
    assert_eq!(topics, &[FAKE_TOPIC.to_owned()]);
    assert!(
        detail.contains("no acknowledgement within 10 seconds"),
        "the timeout must state its deadline, got: {detail}"
    );
    assert_ended_after(&observed, SUBSCRIPTION_DURING_PING + SUBSCRIPTION_DEADLINE);
}

/// Each bound sits on the side of the deadline its cases need, and the
/// on-time cases' deadlines fall between whole seconds.
#[test]
fn case_bounds_order_the_endings() {
    assert!(
        SHORT_READ_IDLE < HEARTBEAT_INTERVAL + HEARTBEAT_TIMEOUT,
        "read silence must precede the next ping's answer deadline"
    );
    assert!(
        LONG_READ_IDLE > HEARTBEAT_INTERVAL + OFF_TICK_HEARTBEAT_TIMEOUT,
        "an unanswered ping must precede read silence"
    );
    assert!(
        COMMAND_SUBSCRIPTION_AFTER + SUBSCRIPTION_DEADLINE < HEARTBEAT_INTERVAL,
        "every subscription deadline must precede the first ping"
    );
    assert_ne!(
        OFF_TICK_HEARTBEAT_TIMEOUT.subsec_millis(),
        0,
        "the off-tick answer deadline must fall between whole seconds"
    );
    assert_ne!(
        COMMAND_SUBSCRIPTION_AFTER.subsec_millis(),
        0,
        "the command must subscribe between whole seconds"
    );
    assert!(
        SUBSCRIPTION_DURING_PING > HEARTBEAT_INTERVAL
            && SUBSCRIPTION_DURING_PING + SUBSCRIPTION_DEADLINE
                < HEARTBEAT_INTERVAL + OFF_TICK_HEARTBEAT_TIMEOUT,
        "the subscription must go out while the ping is pending and fall due before it"
    );
}
