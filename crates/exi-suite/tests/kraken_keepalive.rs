//! Kraken's retained protocol pongs keep a quiet public session in one epoch.
//! The peer withholds unsolicited server pings to isolate the client keepalive,
//! then withholds pongs too: the ordinary read-silence replacement must remain.
//! This is one real protocol sample; the shared driver's timer matrix is
//! covered by `exi-venues/tests/session_timers.rs`.
#![cfg(feature = "corpora")]

use exi_venues::venue::public_session::PublicSessionEvent;
use exi_venues::venue_registry::kraken::{
    run_session, KrakenSessionConfig, KrakenWsRoute, KrakenWsTopic,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::io::{Cursor, Read};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;

/// How long the subscription acknowledgement may take on the running clock.
/// It is below the driver's 10 s subscription deadline, so a stalled
/// acknowledgement fails as this test's own message instead of that deadline's
/// event.
const ACK_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a held loopback exchange may take in real time.
const HOLD_LIMIT: Duration = Duration::from_secs(5);

/// The pings the peer answers before it stops reading.
const ANSWERED_PINGS: usize = 3;

fn retained_protocol_frames(direction: &str) -> Vec<Message> {
    let mut bytes = Cursor::new(exi_test::corpora::read(
        "kraken/futures-keepalive-20261105/websocket.bin",
    ));
    let mut word = [0; 4];
    bytes.read_exact(&mut word).unwrap();
    exi_test::corpora::read_to_string("kraken/futures-keepalive-20261105/websocket.jsonl")
        .lines()
        .filter_map(|line| {
            bytes.read_exact(&mut word).unwrap();
            let mut payload = vec![0; u32::from_le_bytes(word) as usize];
            bytes.read_exact(&mut payload).unwrap();
            let record: Value = serde_json::from_str(line).unwrap();
            if record["session"] != "protocol_ping" || record["direction"] != direction {
                return None;
            }
            match record["opcode"].as_u64().unwrap() {
                1 => Some(Message::text(String::from_utf8(payload).unwrap())),
                9 => Some(Message::Ping(payload.into())),
                10 => Some(Message::Pong(payload.into())),
                _ => None,
            }
        })
        .collect()
}

/// The session's next event, with the paused clock held still while a
/// loopback frame is in flight. Tokio moves a paused clock to its next timer
/// whenever the runtime idles, and an idle turn does not wait for loopback
/// delivery.
async fn next_event_held(events: &mut mpsc::Receiver<PublicSessionEvent>) -> PublicSessionEvent {
    let started = std::time::Instant::now();
    loop {
        tokio::select! {
            biased;
            event = events.recv() => return event.expect("session must report until it stops"),
            () = tokio::task::yield_now() => assert!(
                started.elapsed() < HOLD_LIMIT,
                "a loopback frame did not arrive within {HOLD_LIMIT:?} of real time"
            ),
        }
    }
}

#[tokio::test]
async fn kraken_futures_keepalive_preserves_quiet_epoch_and_replaces_read_silence() {
    let sent = retained_protocol_frames("sent");
    let request: Value = serde_json::from_str(sent[0].to_text().unwrap()).unwrap();
    let expected_ping = sent.iter().find(|frame| frame.is_ping()).unwrap().clone();
    let received = retained_protocol_frames("received");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let config = KrakenSessionConfig::new(
        format!("ws://{address}"),
        KrakenWsRoute::Futures,
        vec![KrakenWsTopic {
            route: KrakenWsRoute::Futures,
            channel: request["feed"].as_str().unwrap().to_owned(),
            websocket_symbol: request["product_ids"][0].as_str().unwrap().to_owned(),
            depth: None,
            interval_minutes: None,
        }],
        1,
        1,
    )
    .unwrap();
    // `KrakenSessionConfig::new` supplies the production 30 s heartbeat and
    // 60 s Futures read-idle bound. On Futures a ping's timeout is that
    // read-idle bound, so the unanswered fourth ping goes out one interval
    // after the third pong and loses to the read-idle deadline the third pong
    // set. Three answered exchanges outlast the bound by one interval, so a
    // pass proves each received frame renewed it.
    assert!(
        config.heartbeat_interval * 3
            >= config.futures_read_idle_timeout + config.heartbeat_interval,
        "three answered exchanges must outlast the Futures read-idle bound by one interval: \
         interval {:?}, bound {:?}",
        config.heartbeat_interval,
        config.futures_read_idle_timeout
    );
    let expected_topics = vec![config.initial_topics[0].subscription_id()];
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        let subscription = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(subscription.to_text().unwrap()).unwrap(),
            request
        );
        for frame in received.iter().filter(|frame| frame.is_text()) {
            socket.send(frame.clone()).await.unwrap();
        }
        for pong in received
            .iter()
            .filter(|frame| frame.is_pong())
            .take(ANSWERED_PINGS)
        {
            assert_eq!(socket.next().await.unwrap().unwrap(), expected_ping);
            socket.send(pong.clone()).await.unwrap();
        }
        // Do not read: tungstenite would automatically answer further pings.
        let _ = stopped.await;
        drop(socket);
    });
    let (_commands, receiver) = mpsc::channel(1);
    let (sender, mut events) = mpsc::channel(16);
    let session = tokio::spawn(run_session(config, receiver, sender));
    let mut pings = 0;
    let mut pongs = 0;
    let mut healthy = 0;
    let mut acknowledged = Vec::new();
    let mut snapshots = 0;
    let started = std::time::Instant::now();
    // The driver times the subscription acknowledgement on the session clock.
    // A paused clock would let its automatic advance pass the 10 s deadline
    // before the loopback `subscribed` frame is read, so the clock runs until
    // the acknowledgement is reported and only then pauses.
    let acknowledgement_deadline = tokio::time::Instant::now() + ACK_TIMEOUT;
    loop {
        let event = tokio::time::timeout_at(acknowledgement_deadline, events.recv())
            .await
            .expect("the session must acknowledge the subscription while the clock runs")
            .expect("session must report until it stops");
        match event {
            PublicSessionEvent::Connected {
                connection_epoch,
                reconnected,
            } => {
                assert_eq!(connection_epoch, 1);
                assert!(!reconnected);
            }
            PublicSessionEvent::SubscriptionAcknowledged {
                connection_epoch,
                topics,
            } => {
                assert_eq!(connection_epoch, 1);
                acknowledged.extend(topics);
            }
            PublicSessionEvent::Ready { .. } => healthy += 1,
            PublicSessionEvent::ControlHandled { .. } => {}
            PublicSessionEvent::ConnectionEnded { detail, .. } => {
                panic!("connection ended before the subscription acknowledgement: {detail}")
            }
            _ => panic!("unexpected event before the subscription acknowledgement"),
        }
        if !acknowledged.is_empty() || healthy > 0 {
            break;
        }
    }
    tokio::time::pause();
    // The retained snapshot follows the acknowledgement and each of the first
    // three pings has an answer on its way. While one of them is in flight the
    // clock is held; otherwise it moves to the session's next timer.
    let mut held = true;
    let detail = loop {
        let event = if held {
            next_event_held(&mut events).await
        } else {
            events
                .recv()
                .await
                .expect("session must report until it stops")
        };
        match event {
            PublicSessionEvent::Connected {
                connection_epoch,
                reconnected,
            } => {
                assert_eq!(connection_epoch, 1);
                assert!(!reconnected);
            }
            PublicSessionEvent::SubscriptionAcknowledged {
                connection_epoch,
                topics,
            } => {
                assert_eq!(connection_epoch, 1);
                acknowledged.extend(topics);
            }
            PublicSessionEvent::Ready { .. } => healthy += 1,
            PublicSessionEvent::ControlHandled { .. } => {}
            PublicSessionEvent::PingSent { .. } => {
                pings += 1;
                held = pings <= ANSWERED_PINGS;
            }
            PublicSessionEvent::PongReceived { .. } => {
                pongs += 1;
                held = false;
            }
            PublicSessionEvent::Frame { payload, .. } => {
                let frame: Value = serde_json::from_slice(&payload).unwrap();
                assert_eq!(frame["feed"], "trade_snapshot");
                snapshots += 1;
                held = false;
            }
            PublicSessionEvent::ConnectionEnded { detail, .. } => break detail,
            _ => panic!("quiet subscription failed"),
        }
    };
    session.abort();
    let _ = session.await;
    drop(stop);
    server.await.unwrap();
    assert_eq!(healthy, 1);
    assert_eq!(acknowledged, expected_topics);
    assert_eq!(snapshots, 1);
    assert_eq!(pongs, 3, "quiet connection ended: {detail}");
    assert_eq!(pings, 4);
    assert!(detail.contains("read was idle"), "{detail}");
    eprintln!(
        "quiet keepalive and subsequent silence observed over {:?} wall time",
        started.elapsed()
    );
}
