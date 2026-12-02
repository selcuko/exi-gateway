//! A stream's open-span demand on a Kline feed. The loopback venue answers
//! Binance USD-M's time and kline routes; its candle row opens where the read
//! asks, so no case depends on where the wall clock is inside an hour. Venue
//! events reach the hub as the venue pipeline publishes them.
use exi_contract::v1;
use exi_contract::v1::market_data_service_server::MarketDataService;
use exi_gateway::demand::{AdmittedFeed, DemandClass, DemandManager, StreamAdmission};
use exi_gateway::market_hub::{MarketStreamHub, MarketStreamLimits};
use exi_gateway::market_stream::UnsequencedMarketEvent;
use exi_gateway::venue::parse_venue_decimal;
use exi_gateway::{
    CatalogRegistry, ExiConfig, ExiGrpcHandlers, HistoricalKlineService, PublicSupplementCache,
    RestAuthority, SafetyReservations,
};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_stream::{Stream, StreamExt};

const HOUR_MS: i64 = 3_600_000;
const KLINE: &str = "feed://binance/futures/ETHUSDT/kline?interval=1h";
const TRADE: &str = "feed://binance/futures/ETHUSDT/trade";
/// The loopback venue's candle: open, high, low, close and base volume.
const VENUE_CANDLE: [&str; 5] = ["1670.10", "1671.00", "1669.50", "1670.40", "12.5"];

fn feed(id: &str) -> v1::FeedKey {
    exi_contract::parse_feed_id(id).unwrap()
}

fn epoch_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

fn decimal(token: &str) -> v1::ExactDecimal {
    exi_contract::parse_exact_decimal_token(token.as_bytes()).unwrap()
}

fn timestamp(ms: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}

fn candle(open_ms: i64, close: &str, is_final: bool) -> v1::KlinePayload {
    v1::KlinePayload {
        interval: "1h".to_owned(),
        open: Some(decimal("1670")),
        high: Some(decimal("1675")),
        low: Some(decimal("1665")),
        close: Some(decimal(close)),
        volume: Some(decimal("3")),
        quote_volume: None,
        trade_count: None,
        is_final: Some(is_final),
        open_time: Some(timestamp(open_ms, v1::TimestampKind::SourceEvent)),
        close_time: Some(timestamp(
            open_ms + HOUR_MS - 1,
            v1::TimestampKind::SourceEvent,
        )),
    }
}

/// A venue frame of the span opening at `open_ms`, as the pipeline publishes it.
fn venue_frame(open_ms: i64, close: &str) -> UnsequencedMarketEvent {
    UnsequencedMarketEvent::new(v1::NormalizedMarketEvent {
        identity: None,
        feed_key: Some(feed(KLINE)),
        conflation: None,
        source_kind: v1::SourceKind::Websocket as i32,
        source_channel: Some(v1::SourceChannel::Kline as i32),
        connection_epoch: 1,
        source_sequence_first: None,
        source_sequence_last: None,
        source_sequence_previous: None,
        source_timestamps: Vec::new(),
        receive_timestamp: Some(timestamp(epoch_ms(), v1::TimestampKind::Receive)),
        payload: Some(v1::NormalizedEventPayload {
            payload: Some(v1::normalized_event_payload::Payload::Kline(candle(
                open_ms, close, false,
            ))),
        }),
    })
    .unwrap()
}

fn demand(id: &str, open_span_candle: bool) -> v1::FeedDemand {
    v1::FeedDemand {
        feed_key: Some(feed(id)),
        conflatable: false,
        refresh_interval: None,
        open_span_candle,
    }
}

fn producer() -> v1::ProducerIdentity {
    v1::ProducerIdentity {
        instance_id: "open-span".to_owned(),
    }
}

fn hub() -> Arc<MarketStreamHub> {
    Arc::new(MarketStreamHub::new(producer(), MarketStreamLimits::new(64, 1 << 20)).unwrap())
}

async fn next<S>(stream: &mut S) -> v1::market_stream_item::Item
where
    S: Stream<Item = Result<v1::MarketStreamItem, tonic::Status>> + Unpin,
{
    tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("the stream answers in time")
        .expect("the stream is open")
        .expect("the item is not an error")
        .item
        .expect("the item carries a kind")
}

/// What the loopback venue lists for the span a read asks for.
#[derive(Clone, Copy, Debug)]
enum Answer {
    /// The row that opens the span.
    Span,
    /// No row.
    Empty,
    /// Only the row one interval before the span.
    Early,
}

/// EXI's market-data handlers over a loopback Binance USD-M venue.
struct Exi {
    handlers: ExiGrpcHandlers,
    hub: Arc<MarketStreamHub>,
    kline_reads: Arc<AtomicUsize>,
    _venue: tokio::task::JoinHandle<()>,
}

async fn exi(answer: Answer) -> Exi {
    let kline_reads = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let origin: url::Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let counted = Arc::clone(&kline_reads);
    let venue = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let counted = Arc::clone(&counted);
                async move {
                    if uri.path() == "/fapi/v1/time" {
                        return format!(r#"{{"serverTime":{}}}"#, epoch_ms());
                    }
                    assert_eq!(uri.path(), "/fapi/v1/klines");
                    counted.fetch_add(1, Ordering::SeqCst);
                    let query: BTreeMap<String, String> =
                        url::Url::parse(&format!("http://venue{uri}"))
                            .unwrap()
                            .query_pairs()
                            .into_owned()
                            .collect();
                    let start_ms: i64 = query["startTime"].parse().unwrap();
                    let row_open_ms = match answer {
                        Answer::Empty => return "[]".to_owned(),
                        Answer::Span => start_ms,
                        Answer::Early => start_ms - HOUR_MS,
                    };
                    let [open, high, low, close, volume] = VENUE_CANDLE;
                    format!(
                        r#"[[{row_open_ms},"{open}","{high}","{low}","{close}","{volume}",{},"20880.0",42,"6.0","10020.0","0"]]"#,
                        row_open_ms + HOUR_MS - 1
                    )
                }
            }),
        )
        .await
        .unwrap();
    });
    let mut config = ExiConfig::public().unwrap();
    config
        .venues
        .retain(|venue| venue.venue == v1::ExiVenue::Binance);
    let mut endpoints = config.venues[0].endpoints();
    endpoints.spot_rest = origin.clone();
    endpoints.futures_rest = origin;
    config.venues[0].endpoints_override = Some(endpoints);
    let rest = RestAuthority::new(
        &config.venues,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let hub = hub();
    let handlers = ExiGrpcHandlers::new(
        v1::BuildIdentity::default(),
        Arc::new(CatalogRegistry::new(&config).unwrap()),
        Arc::new(PublicSupplementCache::new()),
        Arc::clone(rest.transport_facts()),
        producer(),
    )
    .with_market_data(
        Arc::new(DemandManager::new([v1::ExiVenue::Binance])),
        Arc::clone(&hub),
    )
    .with_public_catalog(Arc::new(
        HistoricalKlineService::new(&config, rest).unwrap(),
    ));
    Exi {
        handlers,
        hub,
        kline_reads,
        _venue: venue,
    }
}

impl Exi {
    async fn open(&self, feeds: Vec<v1::FeedDemand>) -> exi_gateway::grpc::OwnedMarketStream {
        self.handlers
            .stream_market_data(tonic::Request::new(v1::MarketStreamRequest {
                consumer: "chart".to_owned(),
                demand_class: v1::DemandClass::Ordinary as i32,
                feeds,
            }))
            .await
            .unwrap()
            .into_inner()
    }
}

fn admitted(item: v1::market_stream_item::Item) {
    let v1::market_stream_item::Item::Admission(admission) = item else {
        panic!("the first item is the admission: {item:?}");
    };
    assert_eq!(
        admission.disposition,
        v1::FeedAdmissionDisposition::Admitted as i32,
        "{admission:?}"
    );
}

#[tokio::test]
async fn an_asking_stream_gets_one_forming_candle_before_the_venue_speaks() {
    let exi = exi(Answer::Span).await;
    let mut stream = exi.open(vec![demand(KLINE, true)]).await;
    admitted(next(&mut stream).await);
    let v1::market_stream_item::Item::OpenSpanCandle(answer) = next(&mut stream).await else {
        panic!("the open-span candle comes before any venue event");
    };
    assert_eq!(answer.feed_key, Some(feed(KLINE)));
    let Some(v1::open_span_candle::Outcome::Candle(candle)) = answer.outcome else {
        panic!("the venue listed the candle: {:?}", answer.outcome);
    };
    assert_eq!(
        answer.observed_at.as_ref().map(|at| at.kind),
        Some(v1::TimestampKind::Receive as i32)
    );
    assert_eq!(candle.is_final, Some(false));
    let stated = [
        &candle.open,
        &candle.high,
        &candle.low,
        &candle.close,
        &candle.volume,
    ];
    for (value, token) in stated.into_iter().zip(VENUE_CANDLE) {
        assert_eq!(
            value.as_ref(),
            Some(&parse_venue_decimal(token.as_bytes()).unwrap())
        );
    }
    let open_ms = candle.open_time.as_ref().unwrap().epoch_value;
    assert_eq!(open_ms.rem_euclid(HOUR_MS), 0);
    assert!(open_ms <= epoch_ms() && epoch_ms() < open_ms + HOUR_MS + 60_000);

    // The venue's own frames follow as before.
    exi.hub.publish(venue_frame(open_ms, "1671")).unwrap();
    let v1::market_stream_item::Item::Event(event) = next(&mut stream).await else {
        panic!("the venue's frame follows the candle");
    };
    assert_eq!(event.identity.unwrap().feed_sequence, 1);
    assert_eq!(exi.kline_reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_stream_that_does_not_ask_causes_no_read_and_sees_no_change() {
    let exi = exi(Answer::Span).await;
    let mut quiet = exi.open(vec![demand(KLINE, false)]).await;
    admitted(next(&mut quiet).await);
    // A second stream that asks: its answer shows the reads EXI has made.
    let mut asking = exi.open(vec![demand(KLINE, true)]).await;
    admitted(next(&mut asking).await);
    let v1::market_stream_item::Item::OpenSpanCandle(answer) = next(&mut asking).await else {
        panic!("the asking stream gets its answer");
    };
    assert_eq!(exi.kline_reads.load(Ordering::SeqCst), 1);
    let Some(v1::open_span_candle::Outcome::Candle(candle)) = answer.outcome else {
        panic!("the venue listed the candle: {:?}", answer.outcome);
    };
    let open_ms = candle.open_time.unwrap().epoch_value;
    exi.hub.publish(venue_frame(open_ms, "1671")).unwrap();
    let v1::market_stream_item::Item::Event(event) = next(&mut quiet).await else {
        panic!("the stream that did not ask gets the venue's frame next");
    };
    // Both streams see the feed's one sequence.
    assert_eq!(event.identity.unwrap().feed_sequence, 1);
    let v1::market_stream_item::Item::Event(event) = next(&mut asking).await else {
        panic!("the asking stream gets the same frame");
    };
    assert_eq!(event.identity.unwrap().feed_sequence, 1);
}

/// A venue answer with no row, or only a row of another span, states no
/// candle for the open span: the stream gets the problem, never that row.
#[tokio::test]
async fn the_venue_listing_no_candle_for_the_span_is_a_typed_problem() {
    for venue_answer in [Answer::Empty, Answer::Early] {
        let exi = exi(venue_answer).await;
        let mut stream = exi
            .open(vec![demand(KLINE, true), demand(TRADE, true)])
            .await;
        admitted(next(&mut stream).await);
        let v1::market_stream_item::Item::Admission(trade) = next(&mut stream).await else {
            panic!("each requested feed is answered");
        };
        assert_eq!(
            trade.disposition,
            v1::FeedAdmissionDisposition::RejectedInvalid as i32
        );
        assert_eq!(trade.problem.unwrap().error_id, 7653);
        let v1::market_stream_item::Item::OpenSpanCandle(answer) = next(&mut stream).await else {
            panic!("the asking stream gets its answer");
        };
        let Some(v1::open_span_candle::Outcome::Problem(problem)) = answer.outcome else {
            panic!(
                "{venue_answer:?}: no candle of the span is a problem: {:?}",
                answer.outcome
            );
        };
        assert_eq!(problem.error_id, 7652, "{venue_answer:?}");
        assert_eq!(problem.category, v1::ProblemCategory::Upstream as i32);
        assert_eq!(
            answer.observed_at.map(|at| at.kind),
            Some(v1::TimestampKind::Receive as i32)
        );
        assert_eq!(exi.kline_reads.load(Ordering::SeqCst), 1);
    }
}

/// The answer arrives after the venue's frames of these span opens: the
/// candle reaches the stream only when every one of them opened before its
/// own span.
#[tokio::test]
async fn a_candle_is_withheld_once_a_frame_of_its_span_or_a_later_one_was_sent() {
    let candle_open_ms = 1_795_550_400_000;
    let (earlier, later) = (candle_open_ms - HOUR_MS, candle_open_ms + HOUR_MS);
    for (frame_opens_ms, delivered) in [
        (vec![earlier], true),
        (vec![earlier, earlier], true),
        (vec![candle_open_ms], false),
        (vec![later], false),
        (vec![earlier, candle_open_ms], false),
        (vec![candle_open_ms, earlier], false),
    ] {
        let hub = hub();
        let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
        let feeds = vec![AdmittedFeed {
            feed_key: feed(KLINE),
            conflatable: false,
            refresh_interval: None,
            open_span_candle: true,
        }];
        let interest = demand.open_stream(DemandClass::Ordinary, &feeds).unwrap();
        let admission = StreamAdmission {
            results: vec![v1::FeedAdmissionResult {
                feed_key: Some(feed(KLINE)),
                disposition: v1::FeedAdmissionDisposition::Admitted as i32,
                problem: None,
            }],
            feeds,
        };
        let subscription = hub
            .subscribe("chart".to_owned(), admission, interest)
            .unwrap();
        let subscriber_id = subscription.subscriber_id();
        let mut stream =
            subscription.map(|delivery| delivery.map(|delivery| delivery.into_owned_item()));
        admitted(next(&mut stream).await);
        for frame_open_ms in &frame_opens_ms {
            hub.publish(venue_frame(*frame_open_ms, "1671")).unwrap();
        }
        hub.deliver_open_span_candle(
            subscriber_id,
            v1::OpenSpanCandle {
                feed_key: Some(feed(KLINE)),
                outcome: Some(v1::open_span_candle::Outcome::Candle(candle(
                    candle_open_ms,
                    "1670",
                    false,
                ))),
                observed_at: Some(timestamp(epoch_ms(), v1::TimestampKind::Receive)),
            },
        )
        .unwrap();
        hub.publish(venue_frame(candle_open_ms, "1672")).unwrap();
        for _ in &frame_opens_ms {
            assert!(matches!(
                next(&mut stream).await,
                v1::market_stream_item::Item::Event(_)
            ));
        }
        let following = next(&mut stream).await;
        assert_eq!(
            matches!(following, v1::market_stream_item::Item::OpenSpanCandle(_)),
            delivered,
            "frame opens {frame_opens_ms:?}: {following:?}"
        );
        if delivered {
            assert!(matches!(
                next(&mut stream).await,
                v1::market_stream_item::Item::Event(_)
            ));
        }
    }
}
