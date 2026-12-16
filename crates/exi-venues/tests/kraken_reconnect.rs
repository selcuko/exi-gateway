//! An isolated Kraken spot reset retries promptly after sustained service.
//! The same socket opening briefly must still accumulate failures.

use std::time::Duration;

use exi_venues::venue::public_session::PublicSessionEvent;
use exi_venues::venue_registry::kraken::{
    run_session, KrakenSessionConfig, KrakenWsRoute, KrakenWsTopic,
};
use futures_util::{FutureExt, SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::advance;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test(start_paused = true)]
async fn acknowledged_spot_service_clears_the_retry_streak() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = KrakenSessionConfig::new(
        format!("ws://{}", listener.local_addr().unwrap()),
        KrakenWsRoute::Spot,
        vec![KrakenWsTopic {
            route: KrakenWsRoute::Spot,
            channel: "trade".into(),
            websocket_symbol: "BTC/USD".into(),
            depth: None,
            interval_minutes: None,
        }],
        250,
        1,
    )
    .unwrap();
    let (_commands, receiver) = mpsc::channel(1);
    let (sender, mut events) = mpsc::channel(32);
    let session = tokio::spawn(run_session(config, receiver, sender));
    // Keep virtual time still while loopback I/O is in flight.
    let exercise = async {
        for epoch in 1..=10 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            socket.next().await.unwrap().unwrap();
            socket
                .send(Message::text(include_str!(
                    "../../../corpora/kraken/deterministic/spot-trade-ack.json"
                )))
                .await
                .unwrap();
            while !matches!(events.recv().await.unwrap(), PublicSessionEvent::Ready { connection_epoch } if connection_epoch == epoch)
            {
            }
            if epoch == 10 {
                break;
            }
            if epoch == 9 {
                for _ in 0..2 {
                    advance(Duration::from_secs(30)).await;
                    let ping = socket.next().await.unwrap().unwrap();
                    assert!(ping.is_text());
                    socket
                        .send(Message::Pong(Default::default()))
                        .await
                        .unwrap();
                    while !matches!(
                        events.recv().await.unwrap(),
                        PublicSessionEvent::PongReceived { .. }
                    ) {}
                }
            }
            drop(socket);
            while !matches!(
                events.recv().await.unwrap(),
                PublicSessionEvent::ConnectionEnded { .. }
            ) {}
            if epoch == 8 {
                // Seven failures place the eighth wait in the 15–30 s band.
                advance(Duration::from_secs(14)).await;
                tokio::task::yield_now().await;
                assert!(listener.accept().now_or_never().is_none());
            }
            let wait_ms = if epoch == 9 { 255 } else { 30_010 };
            advance(Duration::from_millis(wait_ms)).await;
        }
    };
    let guard = async {
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_secs(10) {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        () = exercise => (),
        () = guard => panic!("Kraken spot did not resume within the retry bound"),
    }
    session.abort();
}
