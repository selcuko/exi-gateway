//! Exercise both real session drivers with a local token service and a paused clock.

use exi_contract::v1;
use exi_venues::venue::public_session::PublicSessionEvent as Event;
use exi_venues::venue_registry::{
    self,
    kucoin::{
        decode_catalog, run_shadow, KucoinRestClient, KucoinSessionCommand as Command,
        KucoinSessionConfig, KucoinWsRoute, KucoinWsTopic,
    },
};
use exi_venues::{clock, RestAuthority, VenueConfig, VenueDefinition, VenueHttpSettings};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::Value;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::time::advance;
use tokio_tungstenite::{tungstenite::Message, WebSocketStream};

type Socket = WebSocketStream<TcpStream>;
const TRADE: &str = "/market/match:ETH-USDT";
const DEPTH: &str = "/market/level2:ETH-USDT";
const MINUTE: Duration = Duration::from_secs(60);

fn fixture(name: &str) -> Value {
    serde_json::from_str::<Value>(include_str!(
        "../../../corpora/kucoin/deterministic/spot-renewal.json"
    ))
    .unwrap()[name]
        .clone()
}

fn topic(name: &str) -> KucoinWsTopic {
    KucoinWsTopic {
        route: KucoinWsRoute::Spot,
        topic: name.into(),
    }
}

fn config(http: &TcpListener, name: &str) -> KucoinSessionConfig {
    let venue = v1::ExiVenue::Kucoin;
    let mut endpoints = VenueDefinition::for_venue(venue).production_endpoints();
    endpoints.spot_rest = format!("http://{}", http.local_addr().unwrap())
        .parse()
        .unwrap();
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
    decode_catalog(
        v1::MarketType::Spot,
        include_bytes!("../../../corpora/kucoin/deterministic/spot-catalog.json"),
        clock::receive_timestamp_now().unwrap(),
    )
    .unwrap();
    KucoinSessionConfig::new(
        KucoinRestClient::public(reqwest::Client::new(), endpoints).unwrap(),
        authority,
        "shadow".into(),
        KucoinWsRoute::Spot,
        vec![topic(name)],
        250,
        1,
    )
    .unwrap()
}

async fn answer(http: &TcpListener, path: &str, body: Value) {
    let (mut stream, _) = http.accept().await.unwrap();
    let mut request = vec![];
    while !request.ends_with(b"\r\n\r\n") {
        request.push(stream.read_u8().await.unwrap());
    }
    assert!(String::from_utf8(request).unwrap().starts_with(path));
    let body = body.to_string();
    stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();
}

async fn open(http: &TcpListener, ws: &TcpListener) -> Socket {
    let mut bullet = fixture("bullet");
    bullet["data"]["instanceServers"][0]["endpoint"] =
        format!("ws://{}", ws.local_addr().unwrap()).into();
    answer(http, "POST /api/v1/bullet-public", bullet).await;
    let (tcp, _) = ws.accept().await.unwrap();
    tcp.set_nodelay(true).unwrap();
    tokio_tungstenite::accept_async(tcp).await.unwrap()
}

async fn send(socket: &mut Socket, data: Value) {
    socket.send(Message::text(data.to_string())).await.unwrap();
}

async fn control(socket: &mut Socket, name: &str, kind: &str, response: &str) {
    let request: Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(request["topic"], name);
    assert_eq!(request["type"], kind);
    let mut reply = fixture(response);
    reply["id"] = request["id"].clone();
    send(socket, reply).await;
}

#[derive(Clone, Copy, Debug)]
enum Case {
    Match,
    Conflict,
    ExtraRepeat,
    ChangedRepeat,
    Quiet,
    Refusal,
    EarlyClose,
    NoWelcome,
    TokenFailure,
    Churn,
    Succession,
    Overflow,
    Depth,
    Truncated,
    Ahead,
    Regress,
    Interrupted,
    Shutdown,
}

async fn exercise(case: Case) {
    let name = if matches!(case, Case::Depth | Case::Truncated | Case::Ahead) {
        DEPTH
    } else {
        TRADE
    };
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (commands, rx) = mpsc::channel(8);
    let (output, mut events) = mpsc::channel(32);
    let (reports, mut results) = mpsc::channel(1);
    let (owner, lease) = watch::channel(true);
    let task = tokio::spawn(run_shadow(config(&http, name), rx, output, lease, reports));
    let mut first = open(&http, &ws).await;
    send(&mut first, fixture("welcome")).await;
    control(&mut first, name, "subscribe", "ack").await;
    while !matches!(
        events.recv().await.unwrap(),
        Event::Ready {
            connection_epoch: 1
        }
    ) {}
    advance(Duration::from_secs(23 * 3600 - 61)).await;
    tokio::task::yield_now().await;
    assert!(http.accept().now_or_never().is_none());
    advance(Duration::from_secs(1)).await;
    let mut frames = 0;
    let mut second = None;
    if matches!(case, Case::TokenFailure) {
        answer(&http, "POST /api/v1/bullet-public", Value::Null).await;
    } else {
        let mut socket = open(&http, &ws).await;
        if matches!(case, Case::Shutdown) {
            drop(events);
            task.await.unwrap().unwrap();
            assert!(socket.next().await.is_none_or(|v| v.is_err()));
            return;
        }
        if matches!(case, Case::NoWelcome) {
            // The upgrade may complete on the server before the client
            // installs its welcome deadline. A pong proves the timer is armed.
            socket
                .send(Message::Ping(Default::default()))
                .await
                .unwrap();
            assert!(socket.next().await.unwrap().unwrap().is_pong());
            advance(Duration::from_secs(11)).await;
        } else {
            send(&mut socket, fixture("welcome")).await;
            control(
                &mut socket,
                name,
                "subscribe",
                if matches!(case, Case::Refusal) {
                    "refusal"
                } else {
                    "ack"
                },
            )
            .await;
            match case {
                Case::Interrupted => {
                    first.close(None).await.unwrap();
                    let report = results.recv().await.unwrap();
                    assert_eq!(report.failure, Some("incumbent ended"));
                    assert_eq!(report.matched, 0);
                    while !matches!(
                        events.recv().await.unwrap(),
                        Event::ConnectionEnded {
                            connection_epoch: 1,
                            ..
                        }
                    ) {}
                    assert!(socket.next().await.is_none_or(|v| v.is_err()));
                    drop(events);
                    task.await.unwrap().unwrap();
                    return;
                }
                Case::EarlyClose => socket.close(None).await.unwrap(),
                Case::Succession => owner.send(false).unwrap(),
                Case::Churn => {
                    for add in [true, false] {
                        let topics = vec![topic(DEPTH)];
                        commands
                            .send(if add {
                                Command::Subscribe { topics }
                            } else {
                                Command::Unsubscribe { topics }
                            })
                            .await
                            .unwrap();
                        for peer in [&mut first, &mut socket] {
                            control(
                                peer,
                                DEPTH,
                                if add { "subscribe" } else { "unsubscribe" },
                                "ack",
                            )
                            .await;
                        }
                    }
                }
                Case::Overflow => {
                    send(&mut socket, Value::String("x".repeat(4 * 1024 * 1024))).await
                }
                Case::Depth | Case::Truncated | Case::Ahead => {
                    let mut delta: Value = serde_json::from_str(include_str!(
                        "../../../corpora/kucoin/deterministic/spot_level2_row_sequences.json"
                    ))
                    .unwrap();
                    let mut book: Value = serde_json::from_str(include_str!(
                        "../../../corpora/kucoin/deterministic/spot_uta_orderbook_full.json"
                    ))
                    .unwrap();
                    book["data"]["sequence"] = if matches!(case, Case::Depth) {
                        23311897484_u64
                    } else if matches!(case, Case::Ahead) {
                        23311897490_u64
                    } else {
                        23311897483_u64
                    }
                    .into();
                    send(&mut socket, delta.clone()).await;
                    answer(&http, "GET /api/ua/v2/market/orderbook", book).await;
                    send(&mut first, delta.take()).await;
                    frames += 1;
                }
                Case::Match
                | Case::Conflict
                | Case::ExtraRepeat
                | Case::ChangedRepeat
                | Case::Regress => {
                    for index in 0..2 {
                        let mut trade = fixture("trade");
                        if index == 1 && matches!(case, Case::Regress) {
                            trade["data"]["sequence"] = "23311897484".into();
                            trade["data"]["tradeId"] = "different".into();
                        }
                        if index == 1 && matches!(case, Case::ChangedRepeat) {
                            trade["data"]["price"] = "3000.00".into();
                        }
                        send(&mut first, trade.clone()).await;
                        frames += 1;
                        if index == 0 && matches!(case, Case::Conflict) {
                            trade["data"]["price"] = "3000.00".into();
                        }
                        send(&mut socket, trade).await;
                        if matches!(case, Case::ExtraRepeat) && index == 1 {
                            send(&mut socket, fixture("trade")).await;
                        }
                    }
                }
                _ => {}
            }
        }
        second = Some(socket);
    }
    let failed = matches!(
        case,
        Case::TokenFailure
            | Case::NoWelcome
            | Case::Refusal
            | Case::EarlyClose
            | Case::Overflow
            | Case::Succession
    );
    let report = if failed {
        let report = results.recv().await.unwrap();
        assert!(report.failure.is_some(), "{report:?}");
        send(&mut first, fixture("trade")).await;
        frames += 1;
        report
    } else {
        // A round trip on each socket drains all preceding frames before retirement.
        for peer in [&mut first, second.as_mut().unwrap()] {
            peer.send(Message::Ping(Default::default())).await.unwrap();
            assert!(peer.next().await.unwrap().unwrap().is_pong());
        }
        advance(MINUTE).await;
        let report = results.recv().await.unwrap();
        assert_eq!(report.failure, None, "{report:?}");
        assert_eq!(
            report.matched,
            usize::from(matches!(case, Case::Match | Case::Depth)),
            "{case:?} {report:?}"
        );
        assert_eq!(report.demanded, 1);
        assert_eq!(report.unproved.len() + report.matched, report.demanded);
        if matches!(case, Case::ChangedRepeat) {
            assert_eq!(report.unproved[0].1, "trade ID changed economics");
        }
        if report.matched == 1 {
            assert!(report.first_alignment.is_some());
            assert!(report.peak_buffer_count >= 2);
            assert!(report.peak_buffer_bytes > 0);
        }
        assert_eq!(report.seed_attempts, usize::from(name == DEPTH));
        assert_eq!(report.seed_completions, report.seed_attempts);
        report
    };
    assert_eq!((report.incumbent_epoch, report.candidate_epoch), (1, 2));
    let mut received = 0;
    while received < frames {
        match events.recv().await.unwrap() {
            Event::Frame {
                connection_epoch, ..
            } => {
                assert_eq!(connection_epoch, 1);
                received += 1;
            }
            Event::ConnectionEnded { .. } => panic!("early retirement"),
            _ => {}
        }
    }
    assert!(http.accept().now_or_never().is_none());
    if failed {
        advance(MINUTE).await;
    }
    loop {
        match events.recv().await.unwrap() {
            Event::ConnectionEnded {
                connection_epoch: 1,
                detail,
            } => {
                assert_eq!(detail, "KuCoin token refresh due");
                break;
            }
            Event::Frame { .. } | Event::Connected { .. } => panic!("candidate leaked"),
            _ => {}
        }
    }
    advance(Duration::from_secs(1)).await;
    let mut next = open(&http, &ws).await;
    send(&mut next, fixture("welcome")).await;
    assert!(matches!(
        events.recv().await.unwrap(),
        Event::Connected {
            connection_epoch: 2,
            reconnected: true
        }
    ));
    drop(events);
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn scheduled_shadow_isolated_from_the_publisher() {
    for case in [
        Case::Match,
        Case::Conflict,
        Case::ExtraRepeat,
        Case::ChangedRepeat,
        Case::Quiet,
        Case::Refusal,
        Case::EarlyClose,
        Case::NoWelcome,
        Case::TokenFailure,
        Case::Churn,
        Case::Succession,
        Case::Overflow,
        Case::Depth,
        Case::Truncated,
        Case::Ahead,
        Case::Regress,
        Case::Interrupted,
        Case::Shutdown,
    ] {
        let guard = async {
            let start = std::time::Instant::now();
            while start.elapsed() < Duration::from_secs(8) {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            () = exercise(case) => (),
            () = guard => panic!("stalled in {case:?}"),
        }
    }
}
