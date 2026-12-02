//! OKX identifies an individual subscription argument in `arg` or in its
//! 60018 message. The retained frame is a public ticker refusal; the arg form
//! follows https://www.okx.com/docs-v5/en/#overview-websocket-subscribe.
#![cfg(feature = "corpora")]

use exi_venues::venue::public_session::PublicSessionEvent;
use exi_venues::venue_registry::okx::{run_session, OkxSessionConfig, OkxWsRoute, OkxWsTopic};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

fn retained_refusal() -> Value {
    let frames = exi_test::corpora::read("okx/spot-subscribe-refusal-20261105/frames.bin");
    // The capture holds one frame after its count and payload-length prefixes.
    serde_json::from_slice(&frames[8..]).unwrap()
}

/// The instrument the retained refusal names: the capture's second subscribe
/// argument, a symbol OKX does not list.
fn refused_instrument() -> String {
    let request: Value = serde_json::from_slice(&exi_test::corpora::read(
        "okx/spot-subscribe-refusal-20261105/request.body",
    ))
    .unwrap();
    request["args"][1]["instId"].as_str().unwrap().to_owned()
}

fn topic(instrument: &str) -> OkxWsTopic {
    OkxWsTopic {
        route: OkxWsRoute::SpotPublic,
        channel: "tickers".to_owned(),
        native_instrument_id: Some(instrument.to_owned()),
        instrument_type: None,
    }
}

#[tokio::test]
async fn okx_named_refusal_preserves_neighbour_and_stays_removed_on_reconnect() {
    let accepted_arg = json!({"channel": "tickers", "instId": "BTC-USDT"});
    let invalid = refused_instrument();
    let refused_arg = json!({"channel": "tickers", "instId": invalid});
    for argument_in_object in [false, true] {
        for refusal_first in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = {
                let (accepted_arg, refused_arg) = (accepted_arg.clone(), refused_arg.clone());
                tokio::spawn(async move {
                    let mut requested = Vec::new();
                    for connection in 1..=2 {
                        let (socket, _) = listener.accept().await.unwrap();
                        let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
                        let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
                        let request: Value = serde_json::from_str(&text).unwrap();
                        requested.push(request["args"].clone());
                        let accepted = json!({
                            "id": request["id"], "event": "subscribe", "arg": accepted_arg,
                        });
                        let mut refused = retained_refusal();
                        refused["id"] = request["id"].clone();
                        if argument_in_object {
                            refused["arg"] = refused_arg.clone();
                            refused["msg"] = json!("Subscription rejected");
                            // OKX documents id as optional; arg still identifies the topic.
                            refused.as_object_mut().unwrap().remove("id");
                        }
                        let mut replies = vec![accepted];
                        if request["args"].as_array().unwrap().contains(&refused_arg) {
                            replies.insert(usize::from(!refusal_first), refused);
                            if !refusal_first {
                                // Repeating one argument's acceptance cannot accept its neighbour.
                                replies.insert(1, replies[0].clone());
                            }
                        }
                        for reply in replies {
                            socket.send(Message::text(reply.to_string())).await.unwrap();
                        }
                        if connection == 2 {
                            socket.send(Message::text("done".to_owned())).await.unwrap();
                        }
                        socket.close(None).await.unwrap();
                    }
                    requested
                })
            };
            let config = OkxSessionConfig::new(
                format!("ws://{address}"),
                vec![topic("BTC-USDT"), topic(&invalid)],
                1,
                1,
            )
            .unwrap();
            let (_commands, receiver) = mpsc::channel(1);
            let (sender, mut events) = mpsc::channel(16);
            let session = tokio::spawn(run_session(config, receiver, sender));
            let mut failures = Vec::new();
            let mut healthy = Vec::new();
            let mut acknowledged = Vec::new();
            while let Some(event) = events.recv().await {
                match event {
                    PublicSessionEvent::SubscriptionRefused { topics, .. } => failures.push(topics),
                    PublicSessionEvent::SubscriptionAcknowledged {
                        connection_epoch,
                        topics,
                    } => {
                        acknowledged.push((connection_epoch, topics));
                    }
                    PublicSessionEvent::Ready { connection_epoch } => {
                        healthy.push(connection_epoch);
                    }
                    PublicSessionEvent::Frame { payload, .. } if payload == b"done" => break,
                    _ => {}
                }
            }
            session.abort();
            let _ = session.await;
            let requested = server.await.unwrap();
            assert_eq!(requested[0], json!([accepted_arg, refused_arg]));
            assert_eq!(requested[1], json!([accepted_arg]));
            assert_eq!(failures, vec![vec![topic(&invalid).subscription_id()]]);
            assert_eq!(healthy, vec![1, 2]);
            assert_eq!(
                acknowledged,
                vec![
                    (1, vec![topic("BTC-USDT").subscription_id()]),
                    (2, vec![topic("BTC-USDT").subscription_id()]),
                ]
            );
        }
    }
}

#[tokio::test]
async fn okx_unattributed_and_only_topic_refusals_stay_unhealthy() {
    let invalid = refused_instrument();
    let mut channel_only = retained_refusal();
    channel_only["arg"] = json!({"channel": "tickers"});
    let mut stale_argument = retained_refusal();
    stale_argument["arg"] = json!({"channel": "tickers", "instId": "ETH-USDT"});
    let mut different_fields = retained_refusal();
    different_fields["msg"] = json!(format!("Subscribe failed, wrong URL or channel:tickers,instId:{invalid},instType:SPOT doesn't exist."));
    let mut different_wording = retained_refusal();
    different_wording["msg"] = json!(format!(
        "Subscription rejected for channel:tickers,instId:{invalid}"
    ));
    for (refused, only_topic) in [
        (
            json!({"event": "error", "code": "60012", "msg": "Invalid request"}),
            false,
        ),
        (channel_only, false),
        (stale_argument, false),
        (different_fields, false),
        (different_wording, false),
        (retained_refusal(), true),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
            let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let request: Value = serde_json::from_str(&text).unwrap();
            if !only_topic {
                let accepted =
                    json!({"id": request["id"], "event": "subscribe", "arg": request["args"][0]});
                socket
                    .send(Message::text(accepted.to_string()))
                    .await
                    .unwrap();
            }
            let mut refused = refused;
            refused["id"] = request["id"].clone();
            for reply in [
                refused,
                json!({"event": "error", "code": "60014", "msg": "Requests too frequent"}),
            ] {
                socket.send(Message::text(reply.to_string())).await.unwrap();
            }
            socket.send(Message::text("done".to_owned())).await.unwrap();
            socket.close(None).await.unwrap();
        });
        let topics = if only_topic {
            vec![topic(&invalid)]
        } else {
            vec![topic("BTC-USDT"), topic(&invalid)]
        };
        let expected = topics
            .iter()
            .map(OkxWsTopic::subscription_id)
            .collect::<Vec<_>>();
        let config = OkxSessionConfig::new(format!("ws://{address}"), topics, 1, 1).unwrap();
        let (_commands, receiver) = mpsc::channel(1);
        let (sender, mut events) = mpsc::channel(16);
        let session = tokio::spawn(run_session(config, receiver, sender));
        let mut failures = Vec::new();
        let mut healthy = Vec::new();
        while let Some(event) = events.recv().await {
            match event {
                PublicSessionEvent::SubscriptionRefused { topics, .. } => failures.push(topics),
                PublicSessionEvent::Ready { connection_epoch } => {
                    healthy.push(connection_epoch);
                }
                PublicSessionEvent::Frame { payload, .. } if payload == b"done" => break,
                PublicSessionEvent::SubscriptionAcknowledged { .. } => {
                    panic!("not every argument was acknowledged")
                }
                _ => {}
            }
        }
        session.abort();
        let _ = session.await;
        server.await.unwrap();
        assert_eq!(failures, vec![expected, vec![]]);
        assert!(healthy.is_empty());
    }
}
