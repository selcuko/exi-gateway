//! Bybit refuses a whole subscribe request when one topic is unknown and names
//! that topic in `ret_msg`; a retry without it is acknowledged. The retained
//! live spot and linear replies supply both answers. The loopback peer answers
//! each request by its topics and echoes its `req_id`, as Bybit does, so EXI's
//! batch size, topic order and request ids stay its own. It proves no live EXI
//! deployment or catalog admission behavior.
#![cfg(feature = "corpora")]

use exi_venues::venue::public_session::PublicSessionEvent;
use exi_venues::venue_registry::bybit::{run_session, BybitSessionConfig};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::BTreeSet;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

/// One retained reply of the capture.
fn reply(file: &str) -> Value {
    let body = exi_test::corpora::read(format!("bybit/subscription-full-batch-20261022/{file}"));
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn bybit_named_refusals_retry_survivors_and_stay_removed_on_reconnect() {
    for (refusal, accepted) in [
        ("spot-refusal.json", "spot-accepted.json"),
        ("linear-refusal.json", "linear-accepted.json"),
    ] {
        let refusal = reply(refusal);
        let accepted = reply(accepted);
        // The retained request held these ten topics; the venue named the last.
        let dropped = "publicTrade.NOSUCHUSDT".to_owned();
        assert!(refusal["ret_msg"].as_str().unwrap().contains(&dropped));
        let survivors = [
            "BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "LINKUSDT",
            "AVAXUSDT", "LTCUSDT",
        ]
        .map(|symbol| format!("publicTrade.{symbol}"))
        .into_iter()
        .collect::<BTreeSet<_>>();
        let mut initial = survivors.iter().cloned().collect::<Vec<_>>();
        initial.push(dropped.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = {
            let (survivors, dropped) = (survivors.clone(), dropped.clone());
            tokio::spawn(async move {
                let mut requested = Vec::new();
                for _ in 0..2 {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
                    let (mut asked, mut subscribed) = (BTreeSet::new(), BTreeSet::new());
                    while subscribed != survivors {
                        let message = socket.next().await.unwrap().unwrap();
                        if !message.is_text() {
                            continue;
                        }
                        let text = message.into_text().unwrap();
                        let request: Value = serde_json::from_str(&text).unwrap();
                        if request["op"] != "subscribe" {
                            continue;
                        }
                        let topics = request["args"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|topic| topic.as_str().unwrap().to_owned())
                            .collect::<BTreeSet<_>>();
                        asked.extend(topics.iter().cloned());
                        let mut reply = if topics.contains(&dropped) {
                            refusal.clone()
                        } else {
                            subscribed.extend(topics);
                            accepted.clone()
                        };
                        reply["req_id"] = request["req_id"].clone();
                        let reply = Message::text(reply.to_string());
                        socket.send(reply).await.unwrap();
                    }
                    requested.push(asked);
                    socket.close(None).await.unwrap();
                }
                requested
            })
        };
        let config = BybitSessionConfig::new(format!("ws://{address}"), initial, 1, 1).unwrap();
        let (_commands, receiver) = mpsc::channel(1);
        let (sender, mut events) = mpsc::channel(16);
        let session = tokio::spawn(run_session(config, receiver, sender));
        let mut failures = BTreeSet::new();
        let mut healthy = Vec::new();
        let mut acknowledged = std::collections::BTreeMap::<u64, BTreeSet<String>>::new();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while let Some(event) = events.recv().await {
                match event {
                    PublicSessionEvent::SubscriptionRefused { topics, .. } => {
                        failures.extend(topics)
                    }
                    PublicSessionEvent::SubscriptionAcknowledged {
                        connection_epoch,
                        topics,
                    } => {
                        acknowledged
                            .entry(connection_epoch)
                            .or_default()
                            .extend(topics);
                    }
                    PublicSessionEvent::Ready { connection_epoch } => {
                        healthy.push(connection_epoch);
                        if connection_epoch == 2 {
                            break;
                        }
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("every survivor is subscribed again");
        session.abort();
        let _ = session.await;
        let requested = server.await.unwrap();
        assert!(requested[0].contains(&dropped));
        // The reconnect asks for the survivors only.
        assert_eq!(requested[1], survivors);
        assert_eq!(failures, BTreeSet::from([dropped]));
        healthy.dedup();
        assert_eq!(healthy, vec![1, 2]);
        assert_eq!(
            acknowledged,
            std::collections::BTreeMap::from([(1, survivors.clone()), (2, survivors)])
        );
    }
}
