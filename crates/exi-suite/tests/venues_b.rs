// The helpers and imports only the capture tests use are unused without `corpora`.
#![cfg_attr(not(feature = "corpora"), allow(dead_code, unused_imports))]

#[path = "../src/rules.rs"]
pub mod rules;
#[path = "../src/selfcheck.rs"]
pub mod selfcheck;
mod support;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use exi_capture::{decimal, evidence, facts, replay};
use exi_contract::{
    format_feed_id, format_instrument_id, parse_feed_id, public_matrix, v1,
    validate_public_feed_parameters, ValidateContract, FOREIGN_NAMESPACE,
};
use exi_venues::clock::WallClock;
use exi_venues::venue_registry;
use exi_venues::{
    RestAuthority, SafetyReservations, SecretValue, VenueConfig, VenueCredentials,
    VenueHttpSettings,
};
use futures_util::{SinkExt, StreamExt};
use sha2::{Digest, Sha256, Sha512};
use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use support::{
    authority_for, config_for, decimal_text, endpoints, exact_decimal, execution_for,
    registrations, serve_http_once, serve_http_once_with_status, serve_http_sequence,
    NoRecordedOrders,
};
use tokio::net::TcpListener;
use url::Url;

struct CaptureCase {
    directory: &'static str,
    venue: v1::ExiVenue,
    market: v1::MarketType,
    canonical: &'static str,
    native: &'static str,
    tick: &'static str,
    step: Option<&'static str>,
    minimum_quantity: Option<&'static str>,
    maximum_quantity: Option<&'static str>,
    minimum_notional: Option<&'static str>,
    maximum_price: Option<&'static str>,
    contract_size: Option<&'static str>,
    price_tick_steps: usize,
}

const CAPTURES: &[CaptureCase] = &[
    CaptureCase {
        directory: "kraken/spot-20261008",
        venue: v1::ExiVenue::Kraken,
        market: v1::MarketType::Spot,
        canonical: "ETHUSDT",
        native: "ETHUSDT",
        tick: "0.01",
        step: Some("0.00000001"),
        minimum_quantity: Some("0.001"),
        maximum_quantity: None,
        minimum_notional: Some("0.5"),
        maximum_price: None,
        contract_size: None,
        price_tick_steps: 0,
    },
    CaptureCase {
        directory: "kraken/futures-20261008",
        venue: v1::ExiVenue::Kraken,
        market: v1::MarketType::Futures,
        canonical: "PFETHUSD",
        native: "PF_ETHUSD",
        tick: "0.1",
        step: Some("0.001"),
        minimum_quantity: None,
        maximum_quantity: None,
        minimum_notional: None,
        maximum_price: None,
        contract_size: Some("1"),
        price_tick_steps: 0,
    },
    CaptureCase {
        directory: "gateio/spot-20261012",
        venue: v1::ExiVenue::Gateio,
        market: v1::MarketType::Spot,
        canonical: "ETHUSDT",
        native: "ETH_USDT",
        tick: "0.01",
        step: Some("0.0001"),
        minimum_quantity: Some("0.001"),
        maximum_quantity: Some("1000"),
        minimum_notional: Some("3"),
        maximum_price: None,
        contract_size: None,
        price_tick_steps: 0,
    },
    CaptureCase {
        directory: "gateio/futures-20261012",
        venue: v1::ExiVenue::Gateio,
        market: v1::MarketType::Futures,
        canonical: "ETHUSDT",
        native: "ETH_USDT",
        tick: "0.01",
        step: None,
        minimum_quantity: None,
        maximum_quantity: Some("100000"),
        minimum_notional: None,
        maximum_price: None,
        contract_size: Some("0.01"),
        price_tick_steps: 0,
    },
    CaptureCase {
        directory: "kucoin/spot-20261008",
        venue: v1::ExiVenue::Kucoin,
        market: v1::MarketType::Spot,
        canonical: "ETHUSDT",
        native: "ETH-USDT",
        tick: "0.01",
        step: Some("0.0000001"),
        minimum_quantity: Some("0.0001"),
        maximum_quantity: Some("10000000000"),
        minimum_notional: Some("0.1"),
        maximum_price: None,
        contract_size: None,
        price_tick_steps: 0,
    },
    CaptureCase {
        directory: "kucoin/futures-20261008",
        venue: v1::ExiVenue::Kucoin,
        market: v1::MarketType::Futures,
        canonical: "ETHUSDT",
        native: "ETHUSDTM",
        tick: "0.01",
        step: Some("0.01"),
        minimum_quantity: None,
        maximum_quantity: Some("10000"),
        minimum_notional: None,
        maximum_price: Some("1000000"),
        contract_size: Some("0.01"),
        price_tick_steps: 0,
    },
    CaptureCase {
        directory: "coinbase/spot-20261008",
        venue: v1::ExiVenue::Coinbase,
        market: v1::MarketType::Spot,
        canonical: "ETHUSD",
        native: "ETH-USD",
        tick: "0.01",
        step: Some("0.00000001"),
        minimum_quantity: Some("0.00000001"),
        maximum_quantity: Some("42000"),
        minimum_notional: Some("1"),
        maximum_price: None,
        contract_size: None,
        price_tick_steps: 0,
    },
    CaptureCase {
        directory: "coinbase/futures-20261008",
        venue: v1::ExiVenue::Coinbase,
        market: v1::MarketType::Futures,
        canonical: "ETHUSDCPERP",
        native: "ETH_USDC-PERPETUAL",
        tick: "0.01",
        step: None,
        minimum_quantity: Some("0.0001"),
        maximum_quantity: None,
        minimum_notional: None,
        maximum_price: None,
        contract_size: Some("0.0001"),
        price_tick_steps: 0,
    },
    CaptureCase {
        directory: "coinbase/spot-rollover-20261105",
        venue: v1::ExiVenue::Coinbase,
        market: v1::MarketType::Spot,
        canonical: "ETHUSD",
        native: "ETH-USD",
        tick: "0.01",
        step: Some("0.00000001"),
        minimum_quantity: Some("0.00000001"),
        maximum_quantity: Some("42000"),
        minimum_notional: Some("1"),
        maximum_price: None,
        contract_size: None,
        price_tick_steps: 0,
    },
];

const GUIDE_FAMILY_SETS: &[(v1::ExiVenue, v1::MarketType, &[v1::EventFamily])] = &[
    (
        v1::ExiVenue::Kraken,
        v1::MarketType::Spot,
        &[
            v1::EventFamily::Trade,
            v1::EventFamily::Bbo,
            v1::EventFamily::DepthDelta,
            v1::EventFamily::DepthSnapshot,
            v1::EventFamily::TickerStats,
            v1::EventFamily::Kline,
        ],
    ),
    (
        v1::ExiVenue::Kraken,
        v1::MarketType::Futures,
        &[
            v1::EventFamily::Trade,
            v1::EventFamily::Bbo,
            v1::EventFamily::DepthDelta,
            v1::EventFamily::DepthSnapshot,
            v1::EventFamily::MarkPrice,
            v1::EventFamily::IndexPrice,
            v1::EventFamily::FundingRate,
            v1::EventFamily::OpenInterest,
            v1::EventFamily::Liquidation,
            v1::EventFamily::TickerStats,
            v1::EventFamily::LongShortRatio,
        ],
    ),
    (
        v1::ExiVenue::Gateio,
        v1::MarketType::Spot,
        &[
            v1::EventFamily::Trade,
            v1::EventFamily::Bbo,
            v1::EventFamily::DepthDelta,
            v1::EventFamily::DepthSnapshot,
            v1::EventFamily::TickerStats,
            v1::EventFamily::Kline,
        ],
    ),
    (
        v1::ExiVenue::Gateio,
        v1::MarketType::Futures,
        &[
            v1::EventFamily::Trade,
            v1::EventFamily::Bbo,
            v1::EventFamily::DepthDelta,
            v1::EventFamily::DepthSnapshot,
            v1::EventFamily::Kline,
            v1::EventFamily::MarkPrice,
            v1::EventFamily::IndexPrice,
            v1::EventFamily::FundingRate,
            v1::EventFamily::TickerStats,
            v1::EventFamily::OpenInterest,
            v1::EventFamily::Liquidation,
            v1::EventFamily::TakerVolume,
            v1::EventFamily::LongShortRatio,
            v1::EventFamily::OiHistory,
            v1::EventFamily::TopTraderRatio,
        ],
    ),
    (
        v1::ExiVenue::Kucoin,
        v1::MarketType::Spot,
        &[
            v1::EventFamily::Trade,
            v1::EventFamily::Bbo,
            v1::EventFamily::DepthDelta,
            v1::EventFamily::DepthSnapshot,
            v1::EventFamily::TickerStats,
            v1::EventFamily::Kline,
        ],
    ),
    (
        v1::ExiVenue::Kucoin,
        v1::MarketType::Futures,
        &[
            v1::EventFamily::Trade,
            v1::EventFamily::Bbo,
            v1::EventFamily::DepthDelta,
            v1::EventFamily::DepthSnapshot,
            v1::EventFamily::Kline,
            v1::EventFamily::MarkPrice,
            v1::EventFamily::IndexPrice,
            v1::EventFamily::FundingRate,
            v1::EventFamily::TickerStats,
            v1::EventFamily::OpenInterest,
            v1::EventFamily::OiHistory,
        ],
    ),
    (
        v1::ExiVenue::Coinbase,
        v1::MarketType::Spot,
        &[
            v1::EventFamily::Trade,
            v1::EventFamily::Bbo,
            v1::EventFamily::DepthDelta,
            v1::EventFamily::DepthSnapshot,
            v1::EventFamily::TickerStats,
            v1::EventFamily::Kline,
        ],
    ),
    (
        v1::ExiVenue::Coinbase,
        v1::MarketType::Futures,
        &[
            v1::EventFamily::Trade,
            v1::EventFamily::Bbo,
            v1::EventFamily::DepthDelta,
            v1::EventFamily::DepthSnapshot,
            v1::EventFamily::MarkPrice,
            v1::EventFamily::IndexPrice,
            v1::EventFamily::FundingRate,
            v1::EventFamily::OpenInterest,
            v1::EventFamily::Liquidation,
            v1::EventFamily::TickerStats,
            v1::EventFamily::Kline,
        ],
    ),
];

#[cfg(feature = "corpora")]
fn read_capture(case: &CaptureCase) -> evidence::Corpus {
    evidence::read(&exi_test::corpora::root().join(case.directory)).unwrap_or_else(|error| {
        panic!(
            "{} retained capture could not be read: {error}",
            case.directory
        )
    })
}

struct CoinbaseCandleObservation {
    timestamp_ns: i128,
    source: Vec<CoinbaseCandleSource>,
    published: Vec<(String, i64, bool)>,
}

struct CoinbaseCandleSource {
    product: String,
    start_ms: i64,
    close: String,
    volume: String,
}

#[cfg(feature = "corpora")]
fn coinbase_candle_observations(case: &CaptureCase) -> Vec<CoinbaseCandleObservation> {
    let corpus = read_capture(case);
    assert_eq!(
        corpus
            .frames
            .iter()
            .map(|frame| frame.connection)
            .collect::<BTreeSet<_>>()
            .len(),
        1,
        "Coinbase candle capture must use one public WebSocket connection"
    );
    let replay = replay::replay(&corpus).expect("retained Coinbase Spot capture replays");
    let mut observations = Vec::new();
    for (index, frame) in corpus.frames.iter().enumerate() {
        let json: serde_json::Value =
            serde_json::from_slice(&frame.payload).expect("retained Coinbase frame is JSON");
        if json["channel"] != "candles" {
            continue;
        }
        let timestamp = time::OffsetDateTime::parse(
            json["timestamp"]
                .as_str()
                .expect("Coinbase envelope states its timestamp"),
            &time::format_description::well_known::Rfc3339,
        )
        .expect("Coinbase envelope timestamp is RFC 3339")
        .unix_timestamp_nanos();
        let mut source = Vec::new();
        for event in json["events"]
            .as_array()
            .expect("Coinbase candles envelope states events")
        {
            for candle in event["candles"]
                .as_array()
                .expect("Coinbase candles event states candle rows")
            {
                let product = candle["product_id"]
                    .as_str()
                    .expect("Coinbase candle states its product")
                    .to_owned();
                let start_seconds = candle["start"]
                    .as_str()
                    .and_then(|value| value.parse().ok())
                    .or_else(|| candle["start"].as_i64())
                    .expect("Coinbase candle start is an integer timestamp");
                source.push(CoinbaseCandleSource {
                    product,
                    start_ms: start_seconds * 1_000,
                    close: candle["close"]
                        .as_str()
                        .expect("Coinbase candle states its close")
                        .to_owned(),
                    volume: candle["volume"]
                        .as_str()
                        .expect("Coinbase candle states its volume")
                        .to_owned(),
                });
            }
        }
        if source.is_empty() {
            continue;
        }
        let decoded = replay.recorded.frames[index]
            .result
            .as_ref()
            .unwrap_or_else(|error| panic!("Coinbase candle frame {index} failed: {error}"));
        let mut published = Vec::new();
        for event in decoded {
            let Some(exi_contract::v1::normalized_event_payload::Payload::Kline(kline)) = event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref())
            else {
                continue;
            };
            let instrument = event
                .feed_key
                .as_ref()
                .and_then(|key| key.instrument.as_ref())
                .expect("Coinbase Kline has an instrument")
                .venue_symbol
                .clone();
            published.push((
                instrument,
                kline
                    .open_time
                    .as_ref()
                    .expect("Kline has an open time")
                    .epoch_value,
                kline.is_final.expect("Coinbase Kline states finality"),
            ));
        }
        observations.push(CoinbaseCandleObservation {
            timestamp_ns: timestamp,
            source,
            published,
        });
    }
    observations
}

fn decode_coinbase_spot_frame(
    decoder: &mut dyn exi_venues::venue::VenueFrameDecoder,
    connection_epoch: u64,
    receive_timestamp: &v1::Timestamp,
    payload: &[u8],
) -> Vec<v1::NormalizedMarketEvent> {
    let frame = exi_venues::venue::RawVenueFrame::new(
        v1::ExiVenue::Coinbase,
        v1::MarketType::Spot,
        connection_epoch,
        receive_timestamp,
        payload,
    )
    .expect("Coinbase Spot case builds a valid raw frame");
    decoder
        .decode(frame)
        .expect("Coinbase Spot case decodes")
        .into_iter()
        .map(exi_venues::UnsequencedMarketEvent::into_contract)
        .collect()
}

fn only_bbo(events: &[v1::NormalizedMarketEvent]) -> (&v1::NormalizedMarketEvent, &v1::BboPayload) {
    let bbo = events
        .iter()
        .filter_map(|event| {
            let v1::normalized_event_payload::Payload::Bbo(payload) =
                event.payload.as_ref()?.payload.as_ref()?
            else {
                return None;
            };
            Some((event, payload))
        })
        .collect::<Vec<_>>();
    assert_eq!(bbo.len(), 1, "expected exactly one BBO event");
    bbo[0]
}

#[cfg(feature = "corpora")]
fn coinbase_spot_corpus() -> evidence::Corpus {
    let case = CAPTURES
        .iter()
        .find(|case| case.directory == "coinbase/spot-20261008")
        .expect("Coinbase Spot capture is registered");
    let corpus = read_capture(case);
    let adapter =
        venue_registry::venue(v1::ExiVenue::Coinbase).expect("Coinbase adapter is registered");
    let bodies = corpus
        .catalogs
        .iter()
        .map(Vec::as_slice)
        .collect::<Vec<_>>();
    adapter
        .decode_catalog(
            v1::MarketType::Spot,
            &bodies,
            corpus
                .catalog_time
                .clone()
                .expect("Coinbase Spot capture records catalog time"),
        )
        .expect("retained Coinbase Spot catalog decodes");
    corpus
}

fn client_id(venue: v1::ExiVenue) -> &'static str {
    match venue {
        v1::ExiVenue::Kraken => "kra3mabcdefghijklm",
        v1::ExiVenue::Gateio => "gt_a1_ETH_t0123456789abcdef",
        v1::ExiVenue::Kucoin => "kc_a1_ETHUSDT_t0123456789abcdef",
        v1::ExiVenue::Coinbase => "cb_a1_ETHUSDT_t0123456789abcdef",
        _ => unreachable!("venue B order builder received another venue"),
    }
}

fn place_limit_request(
    case: &CaptureCase,
    instrument: v1::InstrumentIdentity,
    constraint: v1::OrderExecutionConstraint,
    reduce_only: bool,
    position_side: v1::PositionSide,
) -> v1::PlaceOrderRequest {
    let account = v1::AccountIdentity {
        venue: case.venue as i32,
        account_uid: "documented-example-account".to_owned(),
    };
    let context = v1::ExecutionContext {
        account: Some(account.clone()),
        namespace: "alpha".to_owned(),
    };
    let request = v1::PlaceOrderRequest {
        mutation: Some(v1::MutationIdentity {
            command_id: "venue-b-order-example".to_owned(),
            namespace: Some("alpha".to_owned()),
            context: Some(Box::new(context)),
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(account),
            wallet: if case.market == v1::MarketType::Spot {
                v1::WalletKind::Spot as i32
            } else {
                v1::WalletKind::Futures as i32
            },
        }),
        instrument: Some(instrument),
        side: v1::OrderSide::Buy as i32,
        order_type: v1::OrderType::Limit as i32,
        size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(exact_decimal("0.01"))),
        }),
        price: Some(exact_decimal("2500")),
        execution_constraint: Some(constraint as i32),
        reduce_only,
        position_side: position_side as i32,
        margin_side_effect: v1::MarginSideEffect::None as i32,
        client_order_id: client_id(case.venue).to_owned(),
        risk_reducing_exit: None,
        margin_mode: v1::MarginMode::Unspecified as i32,
        read_back: false,
    };
    request.validate_contract().unwrap_or_else(|error| {
        panic!(
            "{} documented order example violates the wire contract: {error}",
            case.directory
        )
    });
    request
}

fn account_scope(case: &CaptureCase) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: case.venue as i32,
            account_uid: "documented-example-account".to_owned(),
        }),
        wallet: if case.market == v1::MarketType::Spot {
            v1::WalletKind::Spot as i32
        } else {
            v1::WalletKind::Futures as i32
        },
    }
}

#[cfg(feature = "corpora")]
fn captured_instrument(case: &CaptureCase) -> v1::InstrumentIdentity {
    let corpus = read_capture(case);
    let adapter =
        venue_registry::venue(case.venue).expect("venue registry exposes the tested adapter");
    let bodies = corpus
        .catalogs
        .iter()
        .map(Vec::as_slice)
        .collect::<Vec<_>>();
    let snapshot = adapter
        .decode_catalog(
            case.market,
            &bodies,
            corpus
                .catalog_time
                .expect("catalog capture records observation time"),
        )
        .unwrap_or_else(|error| {
            panic!(
                "{} captured catalog did not decode: {error}",
                case.directory
            )
        });
    snapshot
        .instruments
        .into_iter()
        .find(|record| {
            record
                .instrument
                .as_ref()
                .is_some_and(|instrument| instrument.venue_symbol == case.canonical)
        })
        .and_then(|record| record.instrument)
        .unwrap_or_else(|| panic!("{} catalog omitted {}", case.directory, case.canonical))
}

fn kraken_parameter<'a>(call: &'a venue_registry::kraken::KrakenRestCall, name: &str) -> &'a str {
    call.parameters()
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
        .unwrap_or_else(|| panic!("Kraken order request omitted {name}"))
}

fn kucoin_parameter(
    call: &venue_registry::kucoin::KucoinRestCall,
    name: &str,
) -> serde_json::Value {
    call.parameters()
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.json().expect("KuCoin order parameter is valid JSON"))
        .unwrap_or_else(|| panic!("KuCoin order request omitted {name}"))
}

async fn serve_coinbase_user_websocket(
    listener: TcpListener,
    user_payload: String,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (stream, _) = listener
            .accept()
            .await
            .expect("Coinbase connector reaches the loopback WebSocket");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("loopback accepts Coinbase WebSocket handshake");
        let mut channels = BTreeSet::new();
        while channels.len() < 2 {
            let message = socket
                .next()
                .await
                .expect("Coinbase subscribes to private channels")
                .expect("loopback subscription message is valid");
            if let tokio_tungstenite::tungstenite::Message::Text(text) = message {
                let request: serde_json::Value =
                    serde_json::from_str(&text).expect("Coinbase subscription is JSON");
                if let Some(channel) = request.get("channel").and_then(serde_json::Value::as_str) {
                    channels.insert(channel.to_owned());
                }
            }
        }
        let acknowledgement = serde_json::json!({
            "channel": "subscriptions",
            "events": [{"subscriptions": {"user": ["*"], "heartbeats": ["*"]}}]
        });
        socket
            .send(tokio_tungstenite::tungstenite::Message::text(
                acknowledgement.to_string(),
            ))
            .await
            .expect("loopback sends Coinbase subscription acknowledgement");
        socket
            .send(tokio_tungstenite::tungstenite::Message::text(user_payload))
            .await
            .expect("loopback sends documented Coinbase user payload");
        while let Some(message) = socket.next().await {
            if matches!(
                message,
                Ok(tokio_tungstenite::tungstenite::Message::Close(_))
            ) {
                break;
            }
        }
    })
}

fn request_parts(request: &[u8]) -> (&str, BTreeMap<String, String>, &[u8]) {
    let header_end = request
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("captured request has an HTTP header boundary");
    let header = std::str::from_utf8(&request[..header_end]).expect("captured headers are UTF-8");
    let mut lines = header.lines();
    let request_line = lines.next().expect("captured request has a start line");
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    (request_line, headers, &request[header_end + 4..])
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut output, "{byte:02x}").expect("writing to a String succeeds");
    }
    output
}

/// Holds Tokio's paused clock still until the returned task is aborted or 30 s
/// of real time pass. Tokio advances a paused clock only when the runtime
/// idles, and this task always yields, so no timer fires while a loopback
/// exchange is in flight and the clock moves only when the case advances it.
/// Once the bound passes the task ends, so a stalled case's own timeouts fire.
fn hold_clock() -> tokio::task::JoinHandle<()> {
    const BOUND: std::time::Duration = std::time::Duration::from_secs(30);
    tokio::spawn(async {
        let started = std::time::Instant::now();
        while started.elapsed() < BOUND {
            tokio::task::yield_now().await;
        }
    })
}

/// Unattributed, named and trading-labelled history share one budget. Once it
/// is spent, history is EXI's postponement while trading and account requests
/// are still sent. The loopback receives retained Binance candles and control
/// replies only; no private request or exhaustion probe reaches a real venue.
/// The case runs on a paused clock that stands still while loopback exchanges
/// are in flight; the wait for the refill is one explicit advance.
#[cfg(feature = "corpora")]
#[tokio::test(start_paused = true)]
async fn history_waits_outside_the_trading_and_account_reserve() {
    use exi_venues::venue::historical::{HistoricalInterval, KlinePageRequest};
    use exi_venues::venue::history_acquisition::{HistoryAcquisition, HistorySources};
    use exi_venues::venue::language::{CallScope, EXI_POSTPONED_ERROR_ID};
    use exi_venues::{RestWorkClass, VenueRestRateLimits};
    use std::time::Duration;
    use tokio::time::Instant;

    let kline_page =
        exi_test::corpora::read_to_string("binance/weight-budget-20261022/klines.json");
    let weight_headers: &str =
        &exi_test::corpora::read_to_string("binance/weight-budget-20261022/headers.txt");
    // Binance USD-M: 2,400 request weight per minute per IP, and weight 10 for
    // a Kline page above 1,000 rows.
    // https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info
    // https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data
    const VENUE_CAPACITY: u32 = 2_400;
    const DOCUMENTED_PAGE_WEIGHT: u32 = 10;
    let retained_rows = serde_json::from_str::<Vec<serde_json::Value>>(&kline_page)
        .unwrap()
        .len();
    let venue_used: u64 = weight_headers
        .lines()
        .find_map(|line| line.strip_prefix("x-mbx-used-weight-1m: "))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    // More history pages than the venue's whole limit admits, plus one.
    let pages = (VENUE_CAPACITY / DOCUMENTED_PAGE_WEIGHT + 1) as usize;
    let clock = hold_clock();
    let (history_origin, _history_server) =
        serve_http_sequence(vec![kline_page.clone(); pages]).await;
    let (account_origin, account_server) = serve_http_sequence(vec!["{}", "{}"]).await;
    let venue = v1::ExiVenue::Binance;
    let market = v1::MarketType::Futures;
    let config = config_for(
        venue,
        "weight-case",
        VenueCredentials {
            api_key: SecretValue::new("loopback-key".to_owned()),
            api_secret: SecretValue::new("loopback-secret".to_owned()),
            api_passphrase: None,
        },
        history_origin.clone(),
    );
    let account = config.account_identity().unwrap();
    let limits = VenueRestRateLimits::new(
        venue,
        VENUE_CAPACITY,
        VENUE_CAPACITY,
        VENUE_CAPACITY,
        Duration::from_secs(60),
    )
    .unwrap();
    let authority = RestAuthority::with_rate_limits_and_accounts(
        std::slice::from_ref(&config),
        "127.0.0.1".parse().unwrap(),
        vec![limits],
        std::slice::from_ref(&account),
        SafetyReservations::default(),
        WallClock::System,
    )
    .unwrap();
    let client = reqwest::Client::new();
    let endpoints = config.endpoints();
    let adapter = venue_registry::venue(venue).unwrap();
    let instrument = v1::InstrumentIdentity {
        instrument_id: "instrument://binance/futures/BTCUSDT".to_owned(),
        venue: venue as i32,
        market_type: market as i32,
        venue_symbol: "BTCUSDT".to_owned(),
    };
    let metadata = exi_venues::kline_interval::canonical_chart_kline_interval("1m").unwrap();
    let page = KlinePageRequest {
        instrument: &instrument,
        market,
        interval: HistoricalInterval {
            canonical: metadata.token,
            boundary: metadata.boundary,
            calendar_week_anchor: None,
            wire: "1m",
        },
        cursor_ms: 1_792_540_800_000,
        end_inclusive_ms: 1_792_630_799_999,
        page_end_exclusive_ms: 1_792_630_800_000,
        page_size: 1500,
        wire_page_size: 1500,
    };
    let mut url = history_origin.clone();
    adapter.kline_request(&mut url, &page).unwrap();
    let weight = adapter.historical_request_weight(market, 1500);
    assert!(weight >= DOCUMENTED_PAGE_WEIGHT);
    let callers = ["", "named-history"];
    let read = |client_id: &'static str, deadline: Instant| {
        let mut history = HistoryAcquisition::new(
            &client,
            &authority,
            CallScope::new(client_id, Some(deadline)),
            venue,
            market,
            HistorySources {
                endpoints: &endpoints,
                credential: None,
                catalog: None,
            },
        );
        let request = client.get(url.clone()).build().unwrap();
        async move { history.read(request, weight).await }
    };
    let postponed = |refusal: v1::Problem| {
        refusal.validate_contract().unwrap();
        assert_eq!(refusal.error_id, EXI_POSTPONED_ERROR_ID);
        assert_eq!(refusal.category, v1::ProblemCategory::RateLimit as i32);
        assert_eq!(
            refusal.retry_disposition,
            v1::RetryDisposition::Retryable as i32
        );
        assert!(refusal.retry_after.is_some());
    };

    // The window refills 59 seconds from now, after every one-second deadline.
    authority
        .synchronize_venue_clock(venue, 1_000, Instant::now())
        .unwrap();
    let mut sent = 0;
    let refusal = loop {
        let deadline = Instant::now() + Duration::from_secs(1);
        match read(callers[sent % 2], deadline).await {
            Ok(body) => {
                assert_eq!(body, kline_page.as_bytes());
                if sent == 0 {
                    assert_eq!(
                        adapter.decode_klines(&body, &page).unwrap().0.len(),
                        retained_rows
                    );
                }
            }
            Err(refusal) => break refusal,
        }
        sent += 1;
        assert!(
            sent as u32 * weight < VENUE_CAPACITY,
            "history spent the venue's whole per-IP limit"
        );
    };
    assert!(sent > 0);
    postponed(refusal);
    // The retained answer's usage, a delayed venue observation, cannot erase
    // this EXI's own sent weight.
    authority
        .observe_rate_feedback(
            &exi_venues::rest_authority::RateFeedback {
                request_usage: Some((market, venue_used)),
            },
            venue,
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    postponed(read(callers[(sent + 1) % 2], deadline).await.unwrap_err());
    for (class, method, path) in [
        (
            RestWorkClass::RiskIncreasingEntry,
            reqwest::Method::POST,
            "/trading",
        ),
        (
            RestWorkClass::Reconciliation,
            reqwest::Method::GET,
            "/account",
        ),
    ] {
        let _permit = authority
            .acquire_authenticated("", class, &account, market, 1)
            .unwrap();
        client
            .request(method, account_origin.join(path).unwrap())
            .send()
            .await
            .unwrap();
    }
    let requests = account_server.await.unwrap();
    assert!(request_parts(&requests[0]).0.starts_with("POST /trading "));
    assert!(request_parts(&requests[1]).0.starts_with("GET /account "));

    // A deadline past the next refill waits for it, then sends the read. The
    // window refills two seconds after the venue's stated 58 s: one
    // millisecond before then the read is still waiting and unsent.
    authority
        .synchronize_venue_clock(venue, 58_000, Instant::now())
        .unwrap();
    let admitted = || authority.measurements().unwrap().venues[0].1;
    let before = admitted();
    let started = Instant::now();
    let mut waiting = std::pin::pin!(read(callers[0], started + Duration::from_secs(3)));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    tokio::time::advance(Duration::from_millis(1_999)).await;
    assert!(
        futures_util::poll!(&mut waiting).is_pending(),
        "the read waits for the refill"
    );
    assert_eq!(
        admitted(),
        before,
        "the read waits for the refill before it is sent"
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    let body = waiting.await.unwrap();
    assert_eq!(body, kline_page.as_bytes());
    assert!(started.elapsed() >= Duration::from_secs(1));
    clock.abort();
}

fn terminal_problem(failure: exi_venues::venue::language::DispatchFailure) -> v1::Problem {
    let exi_venues::venue::language::DispatchFailure::Operation(failure) = failure else {
        panic!("venue error did not return an operation refusal")
    };
    match failure.failure {
        Some(v1::operation_failure::Failure::Terminal(terminal)) => terminal
            .problem
            .expect("terminal refusal carries its venue problem"),
        _ => panic!("venue error did not map to a terminal EXI refusal"),
    }
}

async fn binance_funding_income(
    start: i64,
    end: i64,
    bodies: Vec<String>,
) -> (
    Result<v1::FundingIncomeBatch, exi_venues::venue::language::DispatchFailure>,
    Vec<BTreeMap<String, String>>,
) {
    use exi_venues::venue::language::{CallScope, ExecutionCall, ExecutionReply};
    let (origin, server) = serve_http_sequence(bodies).await;
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "documented-example-account".to_owned(),
    };
    let config = config_for(
        v1::ExiVenue::Binance,
        &account.account_uid,
        VenueCredentials {
            api_key: SecretValue::new("offline-key".into()),
            api_secret: SecretValue::new("offline-secret".into()),
            api_passphrase: None,
        },
        origin,
    );
    let execution = execution_for(v1::ExiVenue::Binance, &config, &account, WallClock::System);
    let time = |epoch_value| v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceTransaction as i32,
    };
    let call = ExecutionCall::GetFundingIncome(v1::GetFundingIncomeRequest {
        context: Some(v1::ReadContext {
            whole_account: true,
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(account.clone()),
                namespace: "alpha".into(),
            })),
            ..Default::default()
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(account.clone()),
            wallet: v1::WalletKind::Futures as i32,
        }),
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: "instrument://binance/futures/BTCUSDT".into(),
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: "BTCUSDT".into(),
        }),
        start_time: Some(time(start)),
        end_time_inclusive: Some(time(end)),
    });
    execution.validate(&call).unwrap();
    let reply = execution
        .execute(
            CallScope::new("offline-funding", None),
            &account,
            &call,
            None,
            &mut None,
            &NoRecordedOrders,
        )
        .await;
    let batch = reply.map(|reply| {
        let ExecutionReply::GetFundingIncome(result) = reply else {
            panic!("funding reply required")
        };
        let Some(v1::get_funding_income_result::Outcome::Batch(batch)) = result.outcome else {
            panic!("funding batch required")
        };
        batch
    });
    let requests = server.await.expect("Binance loopback server finishes");
    let parameters = requests
        .iter()
        .map(|raw| {
            let (line, _, _) = request_parts(raw);
            let url = Url::parse(&format!(
                "http://localhost{}",
                line.split_whitespace().nth(1).unwrap()
            ))
            .unwrap();
            assert_eq!(url.path(), "/fapi/v1/income");
            url.query_pairs()
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect()
        })
        .collect();
    (batch, parameters)
}

/// Rule: USD-M funding includes both income kinds and inclusive pages retain same-time transactions.
/// Owner: Binance funding-income dispatch.
/// Interface: VenueExecution over loopback income responses with the documented response shape.
/// Inputs: each kind has a full native page, two boundary repeats, and one unseen boundary row.
/// Must observe: both kinds, exact amounts, inclusive startTime and each (incomeType, tranId) once.
/// Proof limit: documented shapes, not live account history or a saturated millisecond.
/// Sources: https://developers.binance.com/docs/derivatives/change-log
/// https://developers.binance.com/docs/derivatives/usds-margined-futures/account/rest-api/Get-Income-History
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_funding_income_keeps_both_kinds_and_boundary_rows() {
    const START: i64 = 1_790_000_000_000;
    const END: i64 = START + 998;
    let kinds = [("FUNDING_FEE", "-0.375"), ("SPECIAL_FUNDING_FEE", "1.25")];
    let mut bodies = Vec::new();
    for (kind, amount) in kinds {
        let row = |id: i64| {
            let mut row = binance_income_rows()[1].clone();
            row["incomeType"] = kind.into();
            row["income"] = amount.into();
            row["time"] = (START + id.min(998)).into();
            row["tranId"] = id.into();
            row
        };
        bodies.push(serde_json::to_string(&(0..1000).map(row).collect::<Vec<_>>()).unwrap());
        bodies.push(serde_json::to_string(&[row(998), row(999), row(1000)]).unwrap());
    }
    let (batch, parameters) = binance_funding_income(START, END, bodies).await;
    let batch = batch.unwrap_or_else(|_| panic!("funding read failed"));
    batch.validate_contract().unwrap();
    assert!(batch.refused_rows.is_empty());
    assert_eq!(batch.records.len(), 2002);
    for (kind, amount) in kinds {
        let records = batch
            .records
            .iter()
            .filter(|record| record.income_type == kind)
            .collect::<Vec<_>>();
        assert_eq!(records.len(), 1001);
        assert_eq!(
            records
                .iter()
                .map(|r| r.transaction_id.as_str())
                .collect::<BTreeSet<_>>()
                .len(),
            1001
        );
        for record in records {
            assert_eq!(
                exi_venues::venue::format_venue_decimal(record.income.as_ref().unwrap()).unwrap(),
                amount
            );
            assert_eq!(
                record.transact_time.as_ref().unwrap().epoch_value,
                START + record.transaction_id.parse::<i64>().unwrap().min(998)
            );
        }
    }
    assert_eq!(parameters.len(), 4);
    for (index, params) in parameters.iter().enumerate() {
        assert_eq!(params["incomeType"], kinds[index / 2].0);
        assert_eq!(
            params["startTime"],
            if index % 2 == 0 { START } else { END }.to_string()
        );
        assert_eq!(params["endTime"], END.to_string());
        assert_eq!(params["limit"], "1000");
        assert!(!params.contains_key("page"));
    }
}

/// Rule: USD-M MARKET requires quantity; only Spot accepts quoteOrderQty.
/// Owner: Binance order admission and request codec.
/// Interface: VenueExecution validation/dispatch and BinanceExecutionCodec.
/// Inputs: documented MARKET forms with base/quote sizes on USD-M and Spot.
/// Must observe: the contract rejects USD-M quote size before a connection; supported forms encode unchanged.
/// Proof limit: no venue authentication or order acceptance.
/// Source: https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Order
#[tokio::test]
async fn binance_quote_sized_futures_market_order_is_rejected_before_io() {
    use exi_venues::venue::language::{CallScope, DispatchFailure, ExecutionCall};
    use exi_venues::venue_registry::binance::BinanceExecutionCodec;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "documented-example-account".into(),
    };
    let config = config_for(
        v1::ExiVenue::Binance,
        &account.account_uid,
        VenueCredentials {
            api_key: SecretValue::new("offline-key".into()),
            api_secret: SecretValue::new("offline-secret".into()),
            api_passphrase: None,
        },
        Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap(),
    );
    let execution = execution_for(v1::ExiVenue::Binance, &config, &account, WallClock::System);
    let mut request = v1::PlaceOrderRequest {
        mutation: Some(v1::MutationIdentity {
            command_id: "market-example".into(),
            namespace: Some("alpha".into()),
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(account.clone()),
                namespace: "alpha".into(),
            })),
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(account.clone()),
            wallet: v1::WalletKind::Futures as i32,
        }),
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: "instrument://binance/futures/BTCUSDT".into(),
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: "BTCUSDT".into(),
        }),
        side: v1::OrderSide::Buy as i32,
        order_type: v1::OrderType::Market as i32,
        size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::QuoteQuantity(exact_decimal("100"))),
        }),
        position_side: v1::PositionSide::OneWay as i32,
        margin_side_effect: v1::MarginSideEffect::None as i32,
        client_order_id: "tr-example".into(),
        ..Default::default()
    };
    assert!(matches!(
        request.validate_contract(),
        Err(exi_contract::ContractValidationError::InvalidValue {
            field: "place_order_request.size.quote_quantity"
        })
    ));
    let call = ExecutionCall::PlaceOrder(request.clone());
    assert_eq!(
        execution.validate(&call).unwrap_err().category,
        v1::ProblemCategory::InvalidArgument as i32
    );
    let failure = execution
        .execute(
            CallScope::new("offline-order", None),
            &account,
            &call,
            None,
            &mut None,
            &NoRecordedOrders,
        )
        .await
        .unwrap_err();
    let DispatchFailure::Operation(failure) = failure else {
        panic!("operation refusal required")
    };
    assert!(matches!(
        failure.failure,
        Some(v1::operation_failure::Failure::Terminal(_))
    ));
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    request.size.as_mut().unwrap().size =
        Some(v1::order_size::Size::BaseQuantity(exact_decimal("0.01")));
    let plan = BinanceExecutionCodec::place_order(&request).unwrap();
    assert!(plan
        .parameters()
        .contains(&("quantity".into(), "0.01".into())));
    assert!(!plan
        .parameters()
        .iter()
        .any(|(key, _)| key == "quoteOrderQty"));
    request.account_scope.as_mut().unwrap().wallet = v1::WalletKind::Spot as i32;
    request.instrument.as_mut().unwrap().market_type = v1::MarketType::Spot as i32;
    request.instrument.as_mut().unwrap().instrument_id = "instrument://binance/spot/BTCUSDT".into();
    request.size.as_mut().unwrap().size =
        Some(v1::order_size::Size::QuoteQuantity(exact_decimal("100")));
    let plan = BinanceExecutionCodec::place_order(&request).unwrap();
    assert!(plan
        .parameters()
        .contains(&("quoteOrderQty".into(), "100".into())));
}

async fn binance_income_pages(
    page_size: u32,
    bodies: Vec<String>,
) -> (
    Vec<Result<v1::AccountLedgerPage, exi_venues::venue::language::DispatchFailure>>,
    Vec<BTreeMap<String, String>>,
) {
    use exi_venues::venue::language::{CallScope, ExecutionCall, ExecutionReply};

    fn timestamp(epoch_value: i64) -> v1::Timestamp {
        v1::Timestamp {
            epoch_value,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        }
    }

    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "main-account".to_owned(),
    };
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Futures as i32,
    };
    let mut request = v1::GetAccountLedgerRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            venue_fresh: Some(true),
            whole_account: true,
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(account.clone()),
                namespace: "alpha".to_owned(),
            })),
        }),
        account_scope: Some(scope),
        instrument: None,
        start_time: Some(timestamp(4_102_444_800_000)),
        end_time_exclusive: Some(timestamp(4_105_036_800_000)),
        page_size,
        native_kinds: Vec::new(),
        continuation: None,
    };
    let credentials = VenueCredentials {
        api_key: SecretValue::new("offline-binance-key".to_owned()),
        api_secret: SecretValue::new("offline-binance-secret".to_owned()),
        api_passphrase: None,
    };
    let count = bodies.len();
    let (origin, server) = serve_http_sequence(bodies).await;
    let config = config_for(
        v1::ExiVenue::Binance,
        &account.account_uid,
        credentials,
        origin,
    );
    let execution = execution_for(v1::ExiVenue::Binance, &config, &account, WallClock::System);
    let context = v1::ExecutionContext {
        account: Some(account.clone()),
        namespace: "alpha".to_owned(),
    };
    let mut pages = Vec::new();
    let mut fill_history = None;
    for _ in 0..count {
        let call = ExecutionCall::GetAccountLedger(request.clone());
        let reply = execution
            .execute(
                CallScope::new("offline-binance-client", None)
                    .with_execution_context(Some(&context)),
                &account,
                &call,
                None,
                &mut fill_history,
                &NoRecordedOrders,
            )
            .await;
        let page = reply.map(|reply| match reply {
            ExecutionReply::GetAccountLedger(result) => match result.outcome {
                Some(v1::get_account_ledger_result::Outcome::Page(page)) => page,
                _ => panic!("Binance income read did not return a page"),
            },
            _ => panic!("Binance returned another operation result for GetAccountLedger"),
        });
        request.continuation = page
            .as_ref()
            .ok()
            .and_then(|page| page.continuation.clone());
        pages.push(page);
    }
    let requests = server.await.expect("Binance loopback server finishes");
    let parameters = requests
        .iter()
        .map(|request| {
            let (line, _, _) = request_parts(request);
            let target = line.split_whitespace().nth(1).unwrap();
            Url::parse(&format!("http://localhost{target}"))
                .unwrap()
                .query_pairs()
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect()
        })
        .collect();
    (pages, parameters)
}

#[cfg(feature = "corpora")]
fn binance_income_rows() -> Vec<serde_json::Value> {
    serde_json::from_slice(&exi_test::corpora::read(
        "private/binance-income-20261022/page-full.body",
    ))
    .unwrap()
}

fn income_page(
    result: Result<v1::AccountLedgerPage, exi_venues::venue::language::DispatchFailure>,
) -> v1::AccountLedgerPage {
    result.unwrap_or_else(|_| panic!("documented Binance income rows did not return a page"))
}

fn income_refusal<T>(result: Result<T, exi_venues::venue::language::DispatchFailure>) {
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("Binance income returned a page instead of a typed refusal"),
    };
    let problem = exi_venues::venue::dispatch::private_failure_problem(
        exi_venues::venue::dispatch::read_failure(error),
    );
    problem.validate_contract().unwrap();
    assert_eq!(problem.category, v1::ProblemCategory::Upstream as i32);
    assert_eq!(
        problem.retry_disposition,
        v1::RetryDisposition::Retryable as i32
    );
}

/// Rule: Binance income history pages by inclusive time and identifies transactions within each income type.
/// Owner: Binance authenticated account-history adapter.
/// Interface: `VenueExecution::execute` against retained documented income page shapes.
/// Inputs: a full page and a short page repeating the prior boundary.
/// Must observe: no `page`, advancing `startTime`, distinct income identities, and short-page termination.
/// Proof limit: documented-shape replay only; no live authentication or account completeness.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_income_pages_by_time_without_repeating_boundary_records() {
    let first = binance_income_rows();
    let mut last: Vec<serde_json::Value> = serde_json::from_slice(&exi_test::corpora::read(
        "private/binance-income-20261022/page-overlap.body",
    ))
    .unwrap();
    let final_rows: Vec<serde_json::Value> = serde_json::from_slice(&exi_test::corpora::read(
        "private/binance-income-20261022/page-final.body",
    ))
    .unwrap();
    last.push(final_rows[1].clone());
    let (pages, parameters) = binance_income_pages(
        3,
        vec![
            serde_json::to_string(&first).unwrap(),
            serde_json::to_string(&last).unwrap(),
        ],
    )
    .await;
    let pages: Vec<_> = pages.into_iter().map(income_page).collect();
    assert!(pages.iter().all(|page| page.refused_rows.is_empty()));
    assert!(pages[0].continuation.is_some());
    assert!(pages[1].continuation.is_none());
    let identities: Vec<_> = pages
        .iter()
        .flat_map(|page| page.records.iter())
        .map(|row| (row.native_kind.as_str(), row.native_id.as_str()))
        .collect();
    assert_eq!(
        identities,
        [
            ("TRANSFER", "800001"),
            ("FUNDING_FEE", "800002"),
            ("FUNDING_FEE", "800003"),
            ("COMMISSION", "800004"),
            ("TRANSFER", "800004"),
        ]
    );
    for (query, (start, limit)) in parameters
        .iter()
        .zip([("4102444800000", "3"), ("4103000000000", "5")])
    {
        assert!(!query.contains_key("page"));
        assert_eq!(query["startTime"], start);
        assert_eq!(query["limit"], limit);
    }
}

/// Rule: an inclusive full page at one millisecond expands to discover new identities.
/// Owner: Binance account ledger.
/// Interface: `VenueExecution::execute` over documented income rows with synthetic times and IDs.
/// Inputs: three then six same-time rows, then the six-row short answer.
/// Must observe: limits 3/6/9, all six identities once, and termination; fixed limit 3 fails this control.
/// Proof limit: paging behavior only; not a live density observation.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_income_full_timestamp_advances() {
    let rows: Vec<_> = (0..6)
        .map(|id| {
            let mut row = binance_income_rows()[1].clone();
            row["tranId"] = (800000 + id).into();
            row
        })
        .collect();
    let (pages, parameters) = binance_income_pages(
        3,
        vec![
            serde_json::to_string(&rows[..3]).unwrap(),
            serde_json::to_string(&rows).unwrap(),
            serde_json::to_string(&rows).unwrap(),
        ],
    )
    .await;
    let pages: Vec<_> = pages.into_iter().map(income_page).collect();
    assert_eq!(
        pages
            .iter()
            .map(|page| page.records.len())
            .collect::<Vec<_>>(),
        [3, 3, 0]
    );
    let identities: BTreeSet<_> = pages
        .iter()
        .flat_map(|page| page.records.iter())
        .map(|row| &row.native_id)
        .collect();
    assert_eq!(identities.len(), 6);
    assert!(pages[1].continuation.is_some());
    assert!(pages[2].continuation.is_none());
    assert_eq!(
        parameters
            .iter()
            .map(|query| query["limit"].as_str())
            .collect::<Vec<_>>(),
        ["3", "6", "9"]
    );
}

/// Rule: refused income amounts still consume their native identity at the time boundary.
/// Owner: Binance account ledger.
/// Interface: `VenueExecution::execute` over documented rows with invalid amounts.
/// Inputs: full pages with refused tails and with every row refused, followed by overlap and a new row.
/// Must observe: both tail identities in the cursor, no repeated refusal, and the final new row.
/// Proof limit: synthetic invalid amounts; the accepted-only boundary fails these controls.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_income_refused_tail_advances() {
    for all_refused in [false, true] {
        let mut first = binance_income_rows();
        for row in first.iter_mut().skip(if all_refused { 0 } else { 1 }) {
            row["income"] = "invalid".into();
        }
        let mut last = first[1..].to_vec();
        let mut new = first[0].clone();
        new["time"] = 4103500000000_i64.into();
        new["tranId"] = 800004.into();
        new["income"] = "1.0".into();
        last.push(new);
        let (pages, parameters) = binance_income_pages(
            3,
            vec![
                serde_json::to_string(&first).unwrap(),
                serde_json::to_string(&last).unwrap(),
            ],
        )
        .await;
        let pages: Vec<_> = pages.into_iter().map(income_page).collect();
        assert_eq!(pages[0].refused_rows.len(), if all_refused { 3 } else { 2 });
        let boundary = pages[0].continuation.as_ref().unwrap();
        assert_eq!(
            boundary.start_time.as_ref().unwrap().epoch_value,
            4103000000000
        );
        assert_eq!(
            boundary.boundary_native_ids,
            ["FUNDING_FEE:800002", "FUNDING_FEE:800003"]
        );
        assert!(pages[1].refused_rows.is_empty());
        assert_eq!(pages[1].records.len(), 1);
        assert_eq!(pages[1].records[0].native_id, "800004");
        assert!(pages[1].continuation.is_none());
        assert_eq!(parameters[1]["limit"], "5");
    }
}

/// Rule: an income row without a usable identity is refused without stopping other rows.
/// Owner: Binance account ledger.
/// Interface: `VenueExecution::execute` over documented rows with malformed identities.
/// Inputs: one invalid row between good rows, then at a full page's boundary with overlap.
/// Must observe: both good rows, one refusal per returning page, and short-page termination.
/// Proof limit: synthetic invalid rows; failing the whole read fails these controls.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_income_unidentifiable_row_is_refused() {
    let rows = binance_income_rows();
    let mut invalid_rows = vec![serde_json::Value::Null];
    for field in ["time", "incomeType", "tranId"] {
        let mut row = rows[1].clone();
        row[field] = serde_json::Value::Null;
        invalid_rows.push(row);
    }
    for time in [4_102_444_799_999_i64, 4_105_036_800_000] {
        let mut row = rows[1].clone();
        row["time"] = time.into();
        invalid_rows.push(row);
    }
    for invalid in invalid_rows {
        let body = serde_json::to_string(&[&rows[0], &invalid, &rows[2]]).unwrap();
        let (pages, _) = binance_income_pages(4, vec![body]).await;
        let page = income_page(pages.into_iter().next().unwrap());
        assert_eq!(
            page.records
                .iter()
                .map(|row| row.native_id.as_str())
                .collect::<Vec<_>>(),
            ["800001", "800003"]
        );
        assert_eq!(page.refused_rows.len(), 1);
        assert_eq!(page.refused_rows[0].row, invalid.to_string());
        assert!(page.continuation.is_none());

        let (pages, parameters) = binance_income_pages(
            2,
            vec![
                serde_json::to_string(&[&rows[0], &invalid]).unwrap(),
                serde_json::to_string(&[&rows[0], &invalid, &rows[2]]).unwrap(),
                serde_json::to_string(&[&invalid, &rows[2]]).unwrap(),
            ],
        )
        .await;
        let pages: Vec<_> = pages.into_iter().map(income_page).collect();
        assert_eq!(
            pages
                .iter()
                .flat_map(|page| &page.records)
                .map(|row| row.native_id.as_str())
                .collect::<Vec<_>>(),
            ["800001", "800003"]
        );
        assert!(pages.iter().all(|page| page.refused_rows.len() == 1));
        assert_eq!(
            pages[0].continuation.as_ref().unwrap().boundary_native_ids,
            ["TRANSFER:800001"]
        );
        assert_eq!(parameters[1]["startTime"], "4102500000000");
        assert_eq!(parameters[1]["limit"], "3");
        assert!(pages[2].continuation.is_none());
    }
}

/// Rule: income time paging requires ascending native timestamps.
/// Owner: Binance account ledger.
/// Interface: `VenueExecution::execute` over the retained full page and its reversed copy.
/// Inputs: equal-time IDs reversed (allowed), then timestamps reversed (refused).
/// Must observe: stable income identity order and a typed refusal for the descending-time control.
/// Proof limit: cannot establish Binance's live ordering; unchecked native order fails this control.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_income_out_of_order_page_is_refused() {
    let mut rows = binance_income_rows();
    rows.swap(1, 2);
    let (pages, _) = binance_income_pages(3, vec![serde_json::to_string(&rows).unwrap()]).await;
    let page = income_page(pages.into_iter().next().unwrap());
    assert_eq!(page.records[1].native_id, "800002");
    assert_eq!(page.records[2].native_id, "800003");
    rows.reverse();
    let (pages, _) = binance_income_pages(3, vec![serde_json::to_string(&rows).unwrap()]).await;
    income_refusal(pages.into_iter().next().unwrap());
}

/// Rule: income time paging refuses a full venue-maximum page with no new identity.
/// Owner: Binance account ledger.
/// Interface: `VenueExecution::execute` over 1,001 synthetic same-time income identities.
/// Inputs: two identical 1,000-row responses; the venue cannot expose row 1,001 through time alone.
/// Must observe: first page delivered, then terminal refusal 7303 with ledger-specific detail.
/// Control: generic retryable decode errors and repeated continuations both fail.
/// Proof limit: venue maximum from documentation, not a live account-density observation.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_income_overfull_timestamp_is_refused() {
    let rows: Vec<_> = (0..1001)
        .map(|id| {
            let mut row = binance_income_rows()[1].clone();
            row["tranId"] = (800000 + id).into();
            row
        })
        .collect();
    let body = serde_json::to_string(&rows[..1000]).unwrap();
    let (pages, parameters) = binance_income_pages(1000, vec![body.clone(), body]).await;
    let mut pages = pages.into_iter();
    assert_eq!(income_page(pages.next().unwrap()).records.len(), 1000);
    income_progress_refusal(
        pages.next().unwrap(),
        "account ledger cannot advance within the venue page limit",
    );
    assert!(parameters.iter().all(|query| query["limit"] == "1000"));
}

fn income_progress_refusal<T>(
    result: Result<T, exi_venues::venue::language::DispatchFailure>,
    detail: &str,
) {
    let failure = match result {
        Err(error) => exi_venues::venue::dispatch::read_failure(error),
        Ok(_) => panic!("saturated Binance income returned another page"),
    };
    let problem = match failure.failure {
        Some(v1::operation_failure::Failure::Terminal(refusal)) => refusal.problem.unwrap(),
        _ => panic!("saturated Binance income did not return a terminal refusal"),
    };
    problem.validate_contract().unwrap();
    assert_eq!(problem.error_id, 7303);
    assert_eq!(problem.category, v1::ProblemCategory::Upstream as i32);
    assert_eq!(
        problem.retry_disposition,
        v1::RetryDisposition::Terminal as i32
    );
    assert_eq!(problem.detail, detail);
}

/// Rule: funding income refuses a saturated millisecond when time paging yields no new identity.
/// Owner: Binance funding-income dispatch and the shared time pager.
/// Interface: VenueExecution over retained income shapes with synthetic IDs.
/// Inputs: the same venue-maximum page twice, with valid or refused amounts.
/// Must observe: terminal upstream refusal 7303, inclusive restart, and the sent limit of 1,000.
/// Proof limit: documented maximum and synthetic density, not live completeness.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_funding_income_full_timestamp_is_refused() {
    let template = binance_income_rows()[1].clone();
    let time = template["time"].as_i64().unwrap();
    for refused in [false, true] {
        let rows: Vec<_> = (0..1000)
            .map(|id| {
                let mut row = template.clone();
                row["tranId"] = id.into();
                if refused {
                    row["income"] = "invalid".into();
                }
                row
            })
            .collect();
        let body = serde_json::to_string(&rows).unwrap();
        let (result, parameters) =
            binance_funding_income(time, time + 1, vec![body.clone(), body]).await;
        income_progress_refusal(
            result,
            "funding income cannot advance within the venue page limit",
        );
        assert_eq!(parameters.len(), 2);
        assert!(parameters
            .iter()
            .all(|query| query["startTime"] == time.to_string() && query["limit"] == "1000"));
    }
}

/// Rule: refused funding rows with native identities participate in the inclusive boundary.
/// Owner: Binance funding-income decoder and the shared time pager.
/// Interface: VenueExecution over the retained income shape with invalid amounts.
/// Inputs: a full page with a refused tail or every amount refused, overlap, and one new row.
/// Must observe: each refusal once, the new row, and restart at the refused tail's timestamp.
/// Proof limit: synthetic invalid amounts; no live authentication or income economics.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_funding_income_refused_tail_advances() {
    let template = binance_income_rows()[1].clone();
    let start = template["time"].as_i64().unwrap();
    for all_refused in [false, true] {
        let first: Vec<_> = (0..1000)
            .map(|id| {
                let mut row = template.clone();
                row["tranId"] = id.into();
                row["time"] = (start + id.min(998)).into();
                if all_refused || id >= 998 {
                    row["income"] = "invalid".into();
                }
                row
            })
            .collect();
        let mut last = first[998..].to_vec();
        let mut new = template.clone();
        new["tranId"] = 1000.into();
        new["time"] = (start + 999).into();
        last.push(new);
        let (result, parameters) = binance_funding_income(
            start,
            start + 1000,
            vec![
                serde_json::to_string(&first).unwrap(),
                serde_json::to_string(&last).unwrap(),
                exi_test::corpora::read_to_string(
                    "private/binance-income-20261022/page-live-empty.body",
                ),
            ],
        )
        .await;
        let batch = result.unwrap_or_else(|_| panic!("funding refused tail stopped the read"));
        batch.validate_contract().unwrap();
        assert_eq!(batch.refused_rows.len(), if all_refused { 1000 } else { 2 });
        assert_eq!(batch.records.len(), if all_refused { 1 } else { 999 });
        assert_eq!(batch.records.last().unwrap().transaction_id, "1000");
        assert_eq!(parameters[1]["startTime"], (start + 998).to_string());
        assert!(parameters.iter().all(|query| query["limit"] == "1000"));
    }
}

/// Rule: a full funding page without usable timestamps cannot establish completion.
/// Owner: Binance funding-income decoder and the shared time pager.
/// Interface: VenueExecution over a retained row shape with an invalid timestamp.
/// Inputs: 1,000 rows whose time does not parse.
/// Must observe: terminal upstream refusal 7303, not a completed empty batch.
/// Proof limit: synthetic malformed input, not a live venue response.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_funding_income_unparseable_full_page_is_refused() {
    let mut row = binance_income_rows()[1].clone();
    let time = row["time"].as_i64().unwrap();
    row["time"] = "invalid".into();
    let (result, parameters) = binance_funding_income(
        time,
        time + 1,
        vec![serde_json::to_string(&vec![row; 1000]).unwrap()],
    )
    .await;
    income_progress_refusal(
        result,
        "funding income cannot advance within the venue page limit",
    );
    assert_eq!(parameters.len(), 1);
}

/// Rule: funding time paging checks native chronology before any sorting or row refusal.
/// Owner: Binance funding-income decoder.
/// Interface: VenueExecution over the retained income shape with synthetic timestamps.
/// Inputs: equal-time IDs in reverse order, then descending times with valid or refused amounts.
/// Must observe: equal-time rows keep venue order; descending pages return typed upstream refusals.
/// Proof limit: the venue's live ordering remains an assumption.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_funding_income_out_of_order_page_is_refused() {
    let template = binance_income_rows()[1].clone();
    let time = template["time"].as_i64().unwrap();
    let mut rows = vec![template.clone(), template];
    rows[0]["tranId"] = 2.into();
    rows[1]["tranId"] = 1.into();
    let (result, _) = binance_funding_income(
        time,
        time + 1,
        vec![
            serde_json::to_string(&rows).unwrap(),
            exi_test::corpora::read_to_string(
                "private/binance-income-20261022/page-live-empty.body",
            ),
        ],
    )
    .await;
    let batch = result.unwrap_or_else(|_| panic!("equal-time funding rows were refused"));
    assert_eq!(
        batch
            .records
            .iter()
            .map(|row| row.transaction_id.as_str())
            .collect::<Vec<_>>(),
        ["2", "1"]
    );
    rows[0]["time"] = (time + 1).into();
    for refused in [false, true] {
        if refused {
            rows[0]["income"] = "invalid".into();
        }
        let (result, _) =
            binance_funding_income(time, time + 1, vec![serde_json::to_string(&rows).unwrap()])
                .await;
        income_refusal(result);
    }
}

/// Rule: a USD-M algo history row names its triggered order only once Binance states one.
/// Owner: Binance conditional-order record decoder.
/// Interface: VenueExecution over one loopback allAlgoOrders answer.
/// Inputs: the documented row, whose string actualOrderId is empty, the same row triggered
/// with a string order ID, and a control row whose ID is not an integer; their times move
/// inside the request window.
/// Must observe: the two documented rows are records; the empty ID states no child order;
/// the string ID is the one child's exchange order ID; the control row alone is refused.
/// Proof limit: documented shapes, not live account history.
/// Sources: https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade#query-all-algo-orders
/// https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade#query-algo-order
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_algo_history_names_a_child_order_only_once_triggered() {
    use exi_venues::venue::language::{CallScope, ExecutionCall, ExecutionReply};
    const TRIGGERED_ORDER_ID: &str = "4000000123";
    // The window is the minute after the retained row's update time, and it
    // ends at the wall time the REST authority states, which the reader's
    // retention check reads.
    let start: i64 = 1_750_514_545_091;
    let end = start + 60_000;
    let wall = WallClock::Stated {
        epoch: std::time::Duration::from_millis(end as u64),
        at: tokio::time::Instant::now(),
    };
    let mut rows: Vec<serde_json::Value> = serde_json::from_slice(&exi_test::corpora::read(
        "private/binance-algo-orders-20261121/all-algo-orders.body",
    ))
    .unwrap();
    rows[0]["createTime"] = start.into();
    rows[0]["updateTime"] = start.into();
    let mut triggered = rows[0].clone();
    triggered["algoId"] = (rows[0]["algoId"].as_i64().unwrap() + 1).into();
    triggered["algoStatus"] = "TRIGGERED".into();
    triggered["actualOrderId"] = TRIGGERED_ORDER_ID.into();
    let mut malformed = triggered.clone();
    malformed["algoId"] = (rows[0]["algoId"].as_i64().unwrap() + 2).into();
    malformed["actualOrderId"] = "abc".into();
    rows.extend([triggered, malformed]);
    let (origin, server) = serve_http_once(serde_json::to_string(&rows).unwrap()).await;
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "documented-example-account".to_owned(),
    };
    let config = config_for(
        v1::ExiVenue::Binance,
        &account.account_uid,
        VenueCredentials {
            api_key: SecretValue::new("offline-key".into()),
            api_secret: SecretValue::new("offline-secret".into()),
            api_passphrase: None,
        },
        origin,
    );
    let execution = execution_for(v1::ExiVenue::Binance, &config, &account, wall);
    let time = |epoch_value| v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceTransaction as i32,
    };
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Futures as i32,
    };
    let instrument = v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            "BNBUSDT",
        ),
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "BNBUSDT".into(),
    };
    let call = ExecutionCall::GetConditionalOrders(v1::GetConditionalOrdersRequest {
        context: Some(v1::ReadContext {
            whole_account: true,
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(account.clone()),
                namespace: "alpha".into(),
            })),
            ..Default::default()
        }),
        account_scope: Some(scope.clone()),
        instrument: Some(instrument.clone()),
        start_time: Some(time(start)),
        end_time_exclusive: Some(time(end)),
        page_size: 10,
        continuation: None,
        native_kinds: Vec::new(),
    });
    execution.validate(&call).unwrap();
    let reply = execution
        .execute(
            CallScope::new("offline-algo-history", None),
            &account,
            &call,
            None,
            &mut None,
            &NoRecordedOrders,
        )
        .await
        .unwrap_or_else(|_| panic!("documented Binance algo history did not return a reply"));
    let request = server.await.expect("Binance loopback server finishes");
    let (line, _, _) = request_parts(&request);
    assert!(line.starts_with("GET /fapi/v1/allAlgoOrders?"), "{line}");
    let ExecutionReply::GetConditionalOrders(result) = reply else {
        panic!("conditional-order reply required")
    };
    let Some(v1::get_conditional_orders_result::Outcome::Page(page)) = result.outcome else {
        panic!("conditional-order page required")
    };
    page.validate_contract().unwrap();
    let refused = page
        .refused_rows
        .iter()
        .map(|refusal| {
            let row: serde_json::Value = serde_json::from_str(&refusal.row).unwrap();
            (row["algoId"].as_i64(), row["actualOrderId"].clone())
        })
        .collect::<Vec<_>>();
    assert_eq!(
        refused,
        [(Some(2146762), serde_json::json!("abc"))],
        "only the control row may be refused"
    );
    let stated = page
        .records
        .iter()
        .map(|record| {
            let Some(v1::conditional_order_selector::Id::NativeConditionalId(native)) =
                record.selector.as_ref().and_then(|s| s.id.as_ref())
            else {
                panic!("algo record lost its native ID")
            };
            (
                native.as_str(),
                record.native_status.as_deref(),
                record
                    .child_orders
                    .iter()
                    .map(|child| {
                        assert_eq!(child.account_scope.as_ref(), Some(&scope));
                        assert_eq!(child.instrument.as_ref(), Some(&instrument));
                        assert!(child.client_order_id.is_none());
                        child.exchange_order_id.as_deref()
                    })
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        stated,
        [
            ("2146760", Some("CANCELED"), vec![]),
            ("2146761", Some("TRIGGERED"), vec![Some(TRIGGERED_ORDER_ID)]),
        ]
    );
}

/// Rule: Binance's TRADIFI_PERPETUAL type is perpetual even though exchangeInfo carries a 2100 delivery date.
/// Owner: Binance catalog adapter.
/// Interface: `binance::decode_catalog` over the retained USD-M exchangeInfo response.
/// Inputs: the retained catalog containing XAUUSDT and the other TradFi perpetuals.
/// Must observe: every TRADIFI_PERPETUAL record has no expiry, including XAUUSDT.
/// Proof limit: catalog classification only; current production count is separate read-only evidence.
#[cfg(feature = "corpora")]
#[test]
fn binance_tradfi_contract_type_overrides_the_delivery_date_sentinel() {
    let snapshot = venue_registry::binance::decode_catalog(
        v1::MarketType::Futures,
        &exi_test::corpora::read("binance/futures-20261008/catalogs/000.body"),
        v1::Timestamp {
            epoch_value: 1_791_434_671_619_134_000,
            unit: v1::TimeUnit::Nanoseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        },
    )
    .expect("retained Binance USD-M catalog decodes");
    let tradfi = snapshot
        .instruments
        .iter()
        .filter(|record| {
            record.provenance.as_ref().is_some_and(|provenance| {
                provenance.instrument_type.as_deref() == Some("TRADIFI_PERPETUAL")
            })
        })
        .collect::<Vec<_>>();
    assert!(
        !tradfi.is_empty(),
        "retained Binance catalog has TradFi contracts"
    );
    assert!(tradfi.iter().all(|record| {
        record
            .provenance
            .as_ref()
            .is_some_and(|provenance| provenance.expiry_time.is_none())
    }));
    assert!(tradfi.iter().any(|record| {
        record
            .instrument
            .as_ref()
            .is_some_and(|instrument| instrument.venue_symbol == "XAUUSDT")
    }));
}

/// Rule: Binance dated USD-M symbols use the contract's underscore grammar,
/// while COIN-M remains outside EXI's served instrument set.
/// Owner: the shared identity grammar and Binance catalog adapter.
/// Interface: retained USD-M/COIN-M catalogs, FeedId identity, public topic and Kline request.
/// Inputs: Binance's retained 2026-10-12 USD-M and COIN-M exchangeInfo responses.
/// Must observe: a dated USD-M row is served through the ordinary futures declarations,
/// its FeedId round trips, its trade topic and Kline request build, and COIN-M is refused.
/// Proof limit: public catalog and request construction; no live stream or history answer.
#[cfg(feature = "corpora")]
#[test]
fn binance_dated_usdm_is_served_and_coinm_is_refused() {
    use exi_venues::venue::historical::{HistoricalInterval, KlinePageRequest};

    let adapter = venue_registry::venue(v1::ExiVenue::Binance).expect("Binance is registered");
    let snapshot = adapter
        .decode_catalog(
            v1::MarketType::Futures,
            &[
                &exi_test::corpora::read("rest/binance-futures-20261012/catalogs/0000.body"),
                &exi_test::corpora::read("rest/binance-futures-20261012/catalogs/0001.body"),
            ],
            v1::Timestamp {
                epoch_value: 1_791_813_600_000,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
        )
        .expect("retained Binance futures catalogs decode");
    let dated = snapshot
        .instruments
        .iter()
        .find(|record| {
            record
                .instrument
                .as_ref()
                .is_some_and(|instrument| instrument.venue_symbol == "BTCUSDT_261225")
        })
        .expect("retained dated USD-M contract is admitted");
    assert_eq!(
        dated
            .futures_contract
            .as_ref()
            .expect("dated futures row carries contract facts")
            .kind,
        v1::FuturesContractKind::LinearDated as i32
    );
    assert_eq!(
        dated.supported_families,
        public_matrix::supported_family_ids(v1::ExiVenue::Binance, v1::MarketType::Futures),
        "dated USD-M must use the ordinary Binance futures declarations"
    );

    let instrument = dated
        .instrument
        .clone()
        .expect("dated futures row carries an identity");
    let feed = v1::FeedKey {
        instrument: Some(instrument.clone()),
        family: v1::EventFamily::Trade as i32,
        parameters: Some(v1::FeedParameters::default()),
    };
    let feed_id = format_feed_id(&feed).expect("dated USD-M FeedId formats");
    assert_eq!(
        parse_feed_id(&feed_id).expect("dated USD-M FeedId parses"),
        feed
    );
    let admission = validate_public_feed_parameters(&feed).expect("dated USD-M trade is declared");
    adapter
        .topic(&admission, &feed)
        .expect("dated USD-M trade topic builds");

    let interval = exi_venues::kline_interval::canonical_chart_kline_interval("1m")
        .expect("one-minute Kline is canonical");
    let page = KlinePageRequest {
        instrument: &instrument,
        market: v1::MarketType::Futures,
        interval: HistoricalInterval {
            canonical: interval.token,
            boundary: interval.boundary,
            calendar_week_anchor: None,
            wire: "1m",
        },
        cursor_ms: 1_791_813_600_000,
        end_inclusive_ms: 1_791_813_659_999,
        page_end_exclusive_ms: 1_791_813_660_000,
        page_size: 1,
        wire_page_size: 1,
    };
    let mut url = Url::parse("https://fapi.binance.com").expect("Binance USD-M origin parses");
    adapter
        .kline_request(&mut url, &page)
        .expect("dated USD-M Kline request builds");
    assert_eq!(url.path(), "/fapi/v1/klines");
    assert!(url
        .query()
        .is_some_and(|query| query.contains("symbol=BTCUSDT_261225")));

    assert!(snapshot.instruments.iter().all(|record| {
        record
            .instrument
            .as_ref()
            .is_none_or(|value| value.venue_symbol != "BTCUSD_PERP")
    }));
    let rejection = snapshot
        .rejections
        .iter()
        .find(|rejection| rejection.venue_symbol.as_deref() == Some("BTCUSD_PERP"))
        .expect("retained COIN-M symbol is refused");
    assert_eq!(
        rejection.reason,
        v1::CatalogRejectionReason::UnsupportedMarket as i32
    );
    assert_eq!(
        rejection
            .problem
            .as_ref()
            .expect("COIN-M refusal carries a problem")
            .detail,
        "Binance COIN-M instruments are unsupported"
    );
}

/// Rule: Binance Spot catalog statuses preserve every status in the venue's enum.
/// Owner: Binance Spot catalog adapter.
/// Interface: `binance::decode_catalog` over the retained Spot exchangeInfo response.
/// Inputs: the retained Spot catalog, with one retained symbol's documented status varied.
/// Must observe: trading, end-of-day, halted, break and cancel-only map to their documented
/// EXI statuses.
/// Proof limit: Binance Spot catalog status classification only.
#[cfg(feature = "corpora")]
#[test]
fn binance_spot_catalog_maps_every_documented_status() {
    let corpus = evidence::read(&exi_test::corpora::root().join("binance/spot-20261008"))
        .expect("retained Binance Spot capture reads");
    let raw: serde_json::Value =
        serde_json::from_slice(&corpus.catalogs[0]).expect("retained Binance Spot catalog is JSON");
    let native_symbol = raw["symbols"]
        .as_array()
        .and_then(|symbols| symbols.first())
        .and_then(|symbol| symbol["symbol"].as_str())
        .expect("retained Binance Spot catalog has a symbol");
    let cases = [
        ("TRADING", v1::InstrumentStatus::Trading),
        ("END_OF_DAY", v1::InstrumentStatus::Delisted),
        ("HALT", v1::InstrumentStatus::Halted),
        ("BREAK", v1::InstrumentStatus::Halted),
        ("CANCEL_ONLY", v1::InstrumentStatus::Halted),
    ];
    let adapter =
        venue_registry::venue(v1::ExiVenue::Binance).expect("Binance adapter is registered");
    let observed_at = corpus
        .catalog_time
        .expect("Binance Spot capture records catalog observation time");
    for (status, expected) in cases {
        let mut body = raw.clone();
        body["symbols"]
            .as_array_mut()
            .expect("Binance Spot catalog lists symbols")
            .iter_mut()
            .find(|symbol| symbol["symbol"].as_str() == Some(native_symbol))
            .expect("selected retained Binance Spot symbol remains in the catalog")["status"] =
            serde_json::json!(status);
        let body = serde_json::to_vec(&body).expect("mutated Binance Spot catalog serializes");
        let snapshot = adapter
            .decode_catalog(
                v1::MarketType::Spot,
                &[body.as_slice()],
                observed_at.clone(),
            )
            .unwrap_or_else(|error| {
                panic!("Binance Spot status {status} does not decode: {error}")
            });
        let record = snapshot
            .instruments
            .iter()
            .find(|record| {
                record
                    .instrument
                    .as_ref()
                    .is_some_and(|instrument| instrument.venue_symbol == native_symbol)
            })
            .unwrap_or_else(|| panic!("Binance Spot status {status} omitted {native_symbol}"));
        assert_eq!(
            record.status,
            Some(expected as i32),
            "Binance Spot status {status} mapped incorrectly"
        );
    }
}

/// Rule: Binance trade updates may omit commission fields when no commission is charged.
/// Owner: Binance private-stream decoder.
/// Interface: `BinancePrivateFrameDecoder::decode` over retained Spot and USD-M update shapes.
/// Inputs: Spot and USD-M fill updates without a complete conditional `N`/`n` pair.
/// Must observe: retain the complete order, reject nothing, and request bounded fill repair.
/// Proof limit: decoder behavior only; the repair reader supplies the complete fill and fee.
#[cfg(feature = "corpora")]
#[test]
fn binance_zero_fee_trade_updates_request_fill_repair_without_rejection() {
    use exi_venues::venue_registry::binance::{
        BinancePrivateFrameDecoder, BinancePrivateSessionKind,
    };

    let cases = [
        (
            BinancePrivateSessionKind::SpotWsApi,
            v1::WalletKind::Spot,
            exi_test::corpora::read(
                "private/binance-conformance-20261022/spot-trade-without-commission.body",
            ),
        ),
        (
            BinancePrivateSessionKind::FuturesListenKey,
            v1::WalletKind::Futures,
            exi_test::corpora::read(
                "private/binance-conformance-20261022/futures-trade-without-commission.body",
            ),
        ),
    ];
    for (session, wallet, body) in cases {
        let scope = v1::ExecutionAccountScope {
            account: Some(v1::AccountIdentity {
                venue: v1::ExiVenue::Binance as i32,
                account_uid: "documented-binance-account".to_owned(),
            }),
            wallet: wallet as i32,
        };
        let outcome = BinancePrivateFrameDecoder::decode(session, &scope, &body)
            .expect("documented Binance zero-fee update decodes");
        let frame = match outcome {
            exi_venues::PrivateFrameOutcome::Data(frame) => frame,
            exi_venues::PrivateFrameOutcome::SessionInvalidated { .. } => {
                panic!("Binance zero-fee update invalidated its source")
            }
        };
        assert!(
            frame.rejected.is_empty(),
            "zero-fee update rejected an event"
        );
        assert!(
            frame.requires_snapshot_reconciliation,
            "zero-fee update did not request fill repair"
        );
        assert_eq!(frame.events.len(), 1, "zero-fee update lost its order");
        assert!(matches!(
            frame.events[0].payload.payload,
            Some(v1::private_event_payload::Payload::Order(_))
        ));
    }
}

/// The bytes of a synthetic fixture under `corpora/binance/deterministic/`.
fn binance_deterministic_fixture(name: &str) -> Vec<u8> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../corpora/binance/deterministic")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()))
}

/// Rule: a Binance USD-M open-interest history read asks for its newest closed bucket only,
/// because Binance states that each row's timestamp is the end of its period.
/// Owner: Binance public-supplement planner.
/// Interface: `SupplementVenue::plan` and `SupplementVenue::decode` for
/// `feed://binance/futures/ETHUSDT/oi_history?interval=5m`.
/// Inputs: `corpora/binance/deterministic/futures-oi-history-5m.json`, a synthetic answer in
/// Binance's documented shape with two consecutive closed buckets.
/// Must observe: the plan asks for one row, and two polls whose newest available bucket advances
/// publish each bucket once and never repeat the older one.
/// Proof limit: the answer is synthetic and no retained capture holds two consecutive supplement
/// polls; Binance's documented period-end timestamp is the basis for the one-row read.
/// Sources: https://developers.binance.com/legacy-docs/derivatives/usds-margined-futures/market-data/rest-api/Open-Interest-Statistics
#[test]
fn binance_open_interest_history_publishes_each_bucket_once() {
    use exi_venues::venue::RawVenueFrame;

    let feed = parse_feed_id("feed://binance/futures/ETHUSDT/oi_history?interval=5m")
        .expect("Binance OI-history feed parses");
    let adapter = venue_registry::venue(v1::ExiVenue::Binance).expect("Binance is registered");
    let supplement = adapter
        .supplement()
        .expect("Binance serves public REST supplements");
    let plan = supplement
        .plan(
            &endpoints(Url::parse("https://example.invalid").expect("test endpoint parses")),
            feed.clone(),
            1,
            1_700_000_400_000,
        )
        .expect("Binance OI-history plan builds");
    assert_eq!(plan.url.path(), "/futures/data/openInterestHist");
    let limit: usize = plan
        .url
        .query_pairs()
        .find(|(key, _)| key == "limit")
        .expect("the plan names a limit")
        .1
        .parse()
        .expect("the plan's limit is a count");
    assert_eq!(limit, 1, "a read asks only for the newest closed bucket");

    let rows: Vec<serde_json::Value> =
        serde_json::from_slice(&binance_deterministic_fixture("futures-oi-history-5m.json"))
            .expect("the synthetic Binance OI-history answer parses");
    let mut published = Vec::new();
    for available in [1, rows.len()] {
        let start = available.saturating_sub(limit);
        let body = serde_json::to_vec(&rows[start..available])
            .expect("the synthetic Binance OI-history answer serializes");
        let receive = v1::Timestamp {
            epoch_value: 1_700_000_100_000 + (available as i64 - 1) * 300_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        };
        let frame = RawVenueFrame::new(
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            1,
            &receive,
            &body,
        )
        .expect("the synthetic Binance response frame is valid");
        let events = supplement
            .decode(frame, None, &feed)
            .expect("the synthetic Binance OI-history answer decodes");
        for event in events {
            published.push(
                event
                    .contract()
                    .source_timestamps
                    .first()
                    .expect("an OI-history event carries its bucket time")
                    .epoch_value,
            );
        }
    }
    assert_eq!(
        published,
        [1_700_000_100_000, 1_700_000_400_000],
        "each open-interest bucket is published once"
    );
}

/// Rule: a Binance Spot stop-loss or take-profit order reads as the order it places once its
/// stop price is hit, live while Binance states it `NEW`: a `_LIMIT` type is a LIMIT order at
/// the row's price and time in force, and `STOP_LOSS` and `TAKE_PROFIT` are MARKET orders.
/// Owner: Binance order decoder, shared by a placed list's order reports, the order read, the
/// open-order read, cancel answers and the Spot private stream.
/// Interface: `BinanceExecutionResponseDecoder::decode_order_record`, which reads each
/// `orderReports` item of a placed list and the order read; `decode_open_orders`;
/// `BinancePrivateFrameDecoder::decode` for the Spot WebSocket API session.
/// Inputs: `ALGO_UPDATE` frames in Binance's documented shape, plus a Spot OCO
/// stop-loss leg's placement report and open-order row; an `executionReport`
/// in Binance's documented shape carrying the same leg's values, because the
/// log keeps only the rejected frame's reason; and the open-order row with each
/// other Spot trigger type substituted.
/// Must observe: on every surface, a live SELL LIMIT order with the row's IDs, price, quantity,
/// time in force and venue status, and nothing executed; `STOP_LOSS` and `TAKE_PROFIT` as
/// MARKET orders without price or constraint. Controls: the same row under a USD-M scope and
/// an undocumented Spot type stay refused.
/// Proof limit: decoding only. The rows are log records, not HTTP bytes, and EXI's log wrote
/// the open-order row's keys in sorted order. The frame and the substituted types are
/// documented shapes, not observed events; no triggered, filled or expired leg is observed.
/// Sources: https://developers.binance.com/docs/binance-spot-api-docs/faqs/spot_glossary
/// https://developers.binance.com/docs/binance-spot-api-docs/user-data-stream#order-update
/// https://developers.binance.com/docs/binance-spot-api-docs/enums#order-types
#[cfg(feature = "corpora")]
#[test]
fn binance_spot_trigger_rows_read_as_the_order_they_place() {
    use exi_venues::venue_registry::binance::{
        BinanceExecutionResponseDecoder as Decoder, BinancePrivateFrameDecoder,
        BinancePrivateSessionKind,
    };
    let placement_report: &str = &exi_test::corpora::read_to_string(
        "private/binance-spot-stop-leg-20261122/placement-report.body",
    );
    let open_row: &str = &exi_test::corpora::read_to_string(
        "private/binance-spot-stop-leg-20261122/open-order.body",
    );
    let execution_report: &str = &exi_test::corpora::read_to_string(
        "private/binance-spot-stop-leg-20261122/execution-report.body",
    );
    // The open-order row's own last update; EXI logged the row after it.
    let observed_ms = serde_json::from_str::<serde_json::Value>(open_row).unwrap()["updateTime"]
        .as_i64()
        .unwrap();
    // The venue fields each surface reads: client and exchange IDs, side, price, quantity,
    // executed quantity, time in force and status.
    const REST: [&str; 8] = [
        "clientOrderId",
        "orderId",
        "side",
        "price",
        "origQty",
        "executedQty",
        "timeInForce",
        "status",
    ];
    const STREAM: [&str; 8] = ["c", "i", "S", "p", "q", "z", "f", "X"];
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "logged-binance-account".to_owned(),
    };
    let scope = |wallet: v1::WalletKind| v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: wallet as i32,
    };
    let instrument = |market: v1::MarketType| v1::InstrumentIdentity {
        instrument_id: format_instrument_id(v1::ExiVenue::Binance, market, "BTCUSDT"),
        venue: v1::ExiVenue::Binance as i32,
        market_type: market as i32,
        venue_symbol: "BTCUSDT".into(),
    };
    let (spot, btc) = (
        scope(v1::WalletKind::Spot),
        instrument(v1::MarketType::Spot),
    );
    let json = |text: &str| serde_json::from_str::<serde_json::Value>(text).unwrap();
    let decimal_key = |value: Option<&v1::ExactDecimal>| {
        value
            .and_then(decimal::Decimal::from_contract)
            .map(|value| value.key())
    };
    let venue_key = |row: &serde_json::Value, field: &str| {
        row[field]
            .as_str()
            .and_then(decimal::Decimal::parse)
            .map(|value| value.key())
    };

    let mut open_orders = Decoder::decode_open_orders(
        &spot,
        Some(&btc),
        format!("[{open_row}]").as_bytes(),
        observed_ms,
    )
    .expect("the open-order read decodes");
    assert!(
        open_orders.refused_rows.is_empty(),
        "the open-order read refused the leg: {:?}",
        open_orders.refused_rows
    );
    assert_eq!(
        open_orders.orders.len(),
        1,
        "the open-order read lost the leg"
    );
    let outcome = BinancePrivateFrameDecoder::decode(
        BinancePrivateSessionKind::SpotWsApi,
        &spot,
        execution_report.as_bytes(),
    )
    .expect("the documented executionReport decodes");
    let exi_venues::PrivateFrameOutcome::Data(frame) = outcome else {
        panic!("the executionReport invalidated its source")
    };
    assert!(
        frame.rejected.is_empty(),
        "the executionReport was rejected: {:?}",
        frame.rejected
    );
    let [event] = frame.events.as_slice() else {
        panic!("the executionReport must yield one order event")
    };
    let Some(v1::private_event_payload::Payload::Order(streamed)) = &event.payload.payload else {
        panic!("the executionReport must yield an order fact")
    };
    let surfaces = [
        (
            "placement report",
            Decoder::decode_order_record(&spot, &btc, placement_report.as_bytes(), observed_ms)
                .expect("the placement report decodes"),
            json(placement_report),
            REST,
        ),
        (
            "order read",
            Decoder::decode_order_record(&spot, &btc, open_row.as_bytes(), observed_ms)
                .expect("the order read decodes"),
            json(open_row),
            REST,
        ),
        (
            "open orders",
            open_orders.orders.remove(0),
            json(open_row),
            REST,
        ),
        (
            "executionReport",
            (**streamed).clone(),
            json(execution_report)["event"].clone(),
            STREAM,
        ),
    ];
    for (surface, record, row, fields) in surfaces {
        let [client, id, side, price, quantity, executed, time_in_force, status] = fields;
        record
            .validate_contract()
            .unwrap_or_else(|error| panic!("{surface}: {error}"));
        let order = record.order.as_ref().expect("an order reference");
        assert_eq!(
            order.client_order_id.as_deref(),
            row[client].as_str(),
            "{surface} client order ID"
        );
        assert_eq!(
            order.exchange_order_id,
            Some(row[id].to_string()),
            "{surface} exchange order ID"
        );
        assert_eq!(
            (row[side].as_str(), record.side),
            (Some("SELL"), Some(v1::OrderSide::Sell as i32)),
            "{surface} side"
        );
        assert_eq!(
            record.order_type,
            Some(v1::OrderType::Limit as i32),
            "{surface} order type"
        );
        assert_eq!(
            decimal_key(record.price.as_ref()),
            venue_key(&row, price),
            "{surface} price"
        );
        let Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(size)),
        }) = &record.original_size
        else {
            panic!("{surface} states no base quantity")
        };
        assert_eq!(
            decimal_key(Some(size)),
            venue_key(&row, quantity),
            "{surface} quantity"
        );
        assert_eq!(
            decimal_key(record.executed_quantity.as_ref()),
            Some((0, 0)),
            "{surface} executed quantity"
        );
        assert_eq!(
            venue_key(&row, executed),
            Some((0, 0)),
            "{surface} venue executed quantity"
        );
        assert_eq!(
            (row[time_in_force].as_str(), record.execution_constraint),
            (Some("GTC"), Some(v1::OrderExecutionConstraint::Gtc as i32)),
            "{surface} time in force"
        );
        assert_eq!(
            (record.state, record.venue_status.as_deref()),
            (v1::OrderState::Live as i32, row[status].as_str()),
            "{surface} state"
        );
        assert_eq!(row[status].as_str(), Some("NEW"), "{surface} venue status");
    }

    for (native, expected) in [
        ("STOP_LOSS_LIMIT", v1::OrderType::Limit),
        ("TAKE_PROFIT_LIMIT", v1::OrderType::Limit),
        ("STOP_LOSS", v1::OrderType::Market),
        ("TAKE_PROFIT", v1::OrderType::Market),
    ] {
        let mut row = json(open_row);
        row["type"] = native.into();
        if expected == v1::OrderType::Market {
            // Binance states a zero price for an order without a limit price.
            row["price"] = "0.00000000".into();
        }
        let record =
            Decoder::decode_order_record(&spot, &btc, row.to_string().as_bytes(), observed_ms)
                .unwrap_or_else(|error| panic!("{native}: {error}"));
        record
            .validate_contract()
            .unwrap_or_else(|error| panic!("{native}: {error}"));
        assert_eq!(record.order_type, Some(expected as i32), "{native}");
        if expected == v1::OrderType::Market {
            assert_eq!(
                (record.price.as_ref(), record.execution_constraint),
                (None, None),
                "{native} states no limit price or time in force"
            );
        } else {
            assert_eq!(
                (
                    decimal_key(record.price.as_ref()),
                    record.execution_constraint
                ),
                (
                    venue_key(&row, "price"),
                    Some(v1::OrderExecutionConstraint::Gtc as i32)
                ),
                "{native}"
            );
        }
    }

    for (futures_type, row) in [
        ("STOP_LOSS_LIMIT", open_row.to_owned()),
        ("TAKE_PROFIT", {
            let mut row = json(open_row);
            row["type"] = "TAKE_PROFIT".into();
            row.to_string()
        }),
        ("STOP", {
            let mut row = json(open_row);
            row["type"] = "STOP".into();
            row.to_string()
        }),
    ] {
        let futures = Decoder::decode_order_record(
            &scope(v1::WalletKind::Futures),
            &instrument(v1::MarketType::Futures),
            row.as_bytes(),
            observed_ms,
        )
        .expect_err("a USD-M row is not read by the Spot trigger types");
        assert_eq!(
            futures.to_string(),
            format!(r#"Binance response contains unsupported type value "{futures_type}""#)
        );
    }
    let mut undocumented = json(open_row);
    undocumented["type"] = "STOP_LOSS_MARKET".into();
    let refused = Decoder::decode_order_record(
        &spot,
        &btc,
        undocumented.to_string().as_bytes(),
        observed_ms,
    )
    .expect_err("an undocumented Spot type stays refused");
    assert_eq!(
        refused.to_string(),
        r#"Binance response contains unsupported type value "STOP_LOSS_MARKET""#
    );
}

/// Rule: a Binance USD-M `ALGO_UPDATE` private-stream event reads its triggered
/// child order ID from `ai`, accepting an empty string or null as no child,
/// accepting a decimal string or unsigned integer as the child exchange order ID,
/// and refusing non-numeric values.
/// Owner: Binance USD-M private-stream decoder.
/// Interface: `BinancePrivateFrameDecoder::decode` (`Usdm`).
/// Inputs: documented USD-M `ALGO_UPDATE` frames with `ai` of `""`,
/// `"4000000123"`, `4000000124`, and `"abc"`.
/// Must observe: empty child list for `""`, matching `exchange_order_id` for
/// `"4000000123"` and `4000000124`, and a decode refusal for `"abc"`.
/// Proof limit: documented stream frame decoding only; no Binance stream is opened.
#[test]
fn binance_algo_update_stream_reads_child_order_id_from_ai() {
    use exi_venues::venue_registry::binance::{
        BinancePrivateFrameDecoder, BinancePrivateSessionKind,
    };
    let scope = v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Binance as i32,
            account_uid: "offline-algo-stream".to_owned(),
        }),
        wallet: v1::WalletKind::Futures as i32,
    };
    let frame_for = |ai: serde_json::Value| {
        serde_json::json!({
            "e": "ALGO_UPDATE",
            "E": 1_750_514_545_091_i64,
            "T": 1_750_514_545_091_i64,
            "o": {
                "s": "BNBUSDT",
                "aid": 2_146_760_u64,
                "caid": "algo-stream-1",
                "o": "TRAILING_STOP_MARKET",
                "X": "TRIGGERED",
                "ai": ai
            }
        })
        .to_string()
    };

    for (ai, expected) in [
        (serde_json::json!(""), None),
        (serde_json::json!("4000000123"), Some("4000000123")),
        (serde_json::json!(4_000_000_124_u64), Some("4000000124")),
    ] {
        let outcome = BinancePrivateFrameDecoder::decode(
            BinancePrivateSessionKind::FuturesListenKey,
            &scope,
            frame_for(ai).as_bytes(),
        )
        .expect("valid ALGO_UPDATE decodes");
        let exi_venues::PrivateFrameOutcome::Data(frame) = outcome else {
            panic!("ALGO_UPDATE produces data");
        };
        assert_eq!(frame.events.len(), 1);
        let Some(v1::private_event_payload::Payload::ConditionalOrder(record)) =
            frame.events[0].payload.payload.as_ref()
        else {
            panic!("expected conditional-order payload");
        };
        assert_eq!(
            record
                .child_orders
                .first()
                .and_then(|child| child.exchange_order_id.as_deref()),
            expected
        );
    }

    assert!(
        BinancePrivateFrameDecoder::decode(
            BinancePrivateSessionKind::FuturesListenKey,
            &scope,
            frame_for(serde_json::json!("abc")).as_bytes(),
        )
        .is_err(),
        "non-numeric ALGO_UPDATE ai stays refused"
    );
}

/// Rule: a Bybit order row reads as the order Bybit holds. A `Market` row carries no price and
/// no time in force, though Bybit states both on it; a conditional or TP/SL row reads as the
/// order it places once triggered, which its `orderType` states, live while Bybit states it
/// `Untriggered`; a row with an empty `orderLinkId` is named by its `orderId` alone.
/// Owner: Bybit order decoder, shared by order reads, open-order reads, order history and
/// command readbacks, and the private order stream's order fact.
/// Interface: `BybitExecutionResponseDecoder::decode_open_orders_page`, `decode_order` and
/// `decode_order_history_page`; `BybitPrivateFrameDecoder::decode`.
/// Inputs: Bybit's documented open-order answer, whose row is a linear limit order, and its
/// documented order-stream message, whose row is a filled market order with an empty
/// `orderLinkId`, stated at price 72.5 with `IOC`. The stream row is carried to a linear and a
/// spot symbol, as a REST row and on the stream; the limit row carries each documented
/// `stopOrderType` as an untriggered market order at price 0 with `IOC` and as a limit order,
/// and an empty `orderLinkId`.
/// Must observe: every market row as a MARKET order with no price and no constraint and its
/// stated IDs, side, quantity and status; each conditional row live with venue status
/// `Untriggered`; a limit row keeps its price and time in force; an empty `orderLinkId` gives
/// no client order ID, and the order's namespace is `foreign`. Controls: a row without
/// `orderLinkId` and a limit row at price 0 stay refused.
/// Proof limit: decoding only, of documentation examples and documented-rule substitutions. No
/// account's conditional, TP/SL or app-placed row is observed; the stream example is an option
/// row, carried to the linear and spot categories EXI reads.
/// Sources: https://bybit-exchange.github.io/docs/v5/order/open-order
/// https://bybit-exchange.github.io/docs/v5/websocket/private/order
/// https://bybit-exchange.github.io/docs/v5/order/create-order
/// https://bybit-exchange.github.io/docs/v5/enum#stopordertype
#[cfg(feature = "corpora")]
#[test]
fn bybit_market_and_unlinked_order_rows_read_as_the_orders_bybit_holds() {
    use exi_venues::venue_registry::bybit::{
        BybitExecutionResponseDecoder as Decoder, BybitPrivateFrameDecoder,
    };
    use serde_json::{json, Value};
    let open_body: &str =
        &exi_test::corpora::read_to_string("private/bybit-order-rows-20261122/open-orders.body");
    let stream_body: &str =
        &exi_test::corpora::read_to_string("private/bybit-order-rows-20261122/order-stream.body");
    let open: Value = serde_json::from_str(open_body).expect("the open-order answer parses");
    let stream: Value = serde_json::from_str(stream_body).expect("the order-stream message parses");
    // The open-order answer's own time.
    let observed_ms = open["time"].as_i64().expect("the answer states its time");
    let scope = v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Bybit as i32,
            account_uid: "documented-bybit-account".to_owned(),
        }),
        wallet: v1::WalletKind::Unified as i32,
    };
    let instrument = |market: v1::MarketType| v1::InstrumentIdentity {
        instrument_id: format_instrument_id(v1::ExiVenue::Bybit, market, "ETHUSDT"),
        venue: v1::ExiVenue::Bybit as i32,
        market_type: market as i32,
        venue_symbol: "ETHUSDT".into(),
    };
    let context = Some(v1::ReadContext {
        whole_account: true,
        venue_fresh: Some(true),
        ..Default::default()
    });
    let decimal_key = |value: Option<&v1::ExactDecimal>| {
        value
            .and_then(decimal::Decimal::from_contract)
            .map(|value| value.key())
    };
    let venue_key = |row: &Value, field: &str| {
        row[field]
            .as_str()
            .and_then(decimal::Decimal::parse)
            .map(|value| value.key())
    };
    let markets = [
        (v1::MarketType::Futures, "linear"),
        (v1::MarketType::Spot, "spot"),
    ];
    // One row through every REST surface: the open-order read, the order read and the
    // order-history page, each inside the documented answer.
    let rest = |market: v1::MarketType, row: &Value| {
        let mut body = open.clone();
        body["result"]["list"] = json!([row]);
        let body = serde_json::to_vec(&body).expect("the answer encodes");
        let page = Decoder::decode_open_orders_page(
            &v1::GetOpenOrdersRequest {
                context: context.clone(),
                account_scope: Some(scope.clone()),
                instrument: Some(instrument(market)),
            },
            &body,
            observed_ms,
        )
        .expect("the open-order answer decodes")
        .batch;
        let listed = match (page.orders.as_slice(), page.refused_rows.as_slice()) {
            ([order], []) => Ok(order.clone()),
            ([], [refused]) => Err(refused
                .problem
                .as_ref()
                .map(|problem| problem.detail.clone())
                .unwrap_or_default()),
            _ => panic!("the open-order read must answer its one row"),
        };
        let read = v1::GetOrderRequest {
            context: context.clone(),
            order: Some(v1::OrderSelector {
                account_scope: Some(scope.clone()),
                instrument: Some(instrument(market)),
                order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                    row["orderId"]
                        .as_str()
                        .expect("the row states its orderId")
                        .into(),
                )),
            }),
        };
        [
            ("open orders", listed),
            (
                "order read",
                Decoder::decode_order(&read, &body, observed_ms).map_err(|error| error.to_string()),
            ),
            (
                "order history",
                Decoder::decode_order_history_page(&read, &body, observed_ms)
                    .map(|page| page.order.expect("the history page names the order"))
                    .map_err(|error| error.to_string()),
            ),
        ]
    };
    let check = |case: &str, record: &v1::OrderRecord, row: &Value| {
        record
            .validate_contract()
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        let order = record.order.as_ref().expect("an order reference");
        let link = row["orderLinkId"].as_str().filter(|id| !id.is_empty());
        assert_eq!(
            (
                order.exchange_order_id.as_deref(),
                order.client_order_id.as_deref()
            ),
            (row["orderId"].as_str(), link),
            "{case} IDs"
        );
        if link.is_none() {
            // EXI attributes an order by its client order ID, an absent one as empty.
            assert_eq!(
                registrations().owner(
                    v1::ExiVenue::Bybit as i32,
                    order.client_order_id.as_deref().unwrap_or("")
                ),
                FOREIGN_NAMESPACE,
                "{case}: an order with no client order ID belongs to no consumer"
            );
        }
        let side = match row["side"].as_str() {
            Some("Buy") => v1::OrderSide::Buy,
            Some("Sell") => v1::OrderSide::Sell,
            side => panic!("{case}: undocumented side {side:?}"),
        };
        assert_eq!(record.side, Some(side as i32), "{case} side");
        let Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(size)),
        }) = &record.original_size
        else {
            panic!("{case} states no base quantity")
        };
        assert_eq!(
            decimal_key(Some(size)),
            venue_key(row, "qty"),
            "{case} quantity"
        );
        assert_eq!(
            decimal_key(record.executed_quantity.as_ref()),
            venue_key(row, "cumExecQty"),
            "{case} executed quantity"
        );
        assert_eq!(
            record.venue_status.as_deref(),
            row["orderStatus"].as_str(),
            "{case} venue status"
        );
        if row["orderType"] == "Market" {
            assert_eq!(
                (
                    record.order_type,
                    record.price.as_ref(),
                    record.execution_constraint
                ),
                (Some(v1::OrderType::Market as i32), None, None),
                "{case} states no price or time in force"
            );
        } else {
            assert_eq!(
                (
                    record.order_type,
                    decimal_key(record.price.as_ref()),
                    record.execution_constraint
                ),
                (
                    Some(v1::OrderType::Limit as i32),
                    venue_key(row, "price"),
                    Some(v1::OrderExecutionConstraint::Gtc as i32)
                ),
                "{case} keeps its price and time in force"
            );
        }
    };

    // The documented market row, with its empty link ID, price 72.5 and `IOC`.
    let market = &stream["data"][0];
    assert_eq!(
        (
            market["orderType"].as_str(),
            market["orderLinkId"].as_str(),
            market["price"].as_str(),
            market["timeInForce"].as_str()
        ),
        (Some("Market"), Some(""), Some("72.5"), Some("IOC"))
    );
    for (venue_market, category) in markets {
        let mut row = market.clone();
        row["symbol"] = "ETHUSDT".into();
        row["category"] = category.into();
        if venue_market == v1::MarketType::Spot {
            // Bybit states the unit of a spot market order's quantity.
            row["marketUnit"] = "baseCoin".into();
        }
        for (surface, record) in rest(venue_market, &row) {
            let case = format!("{category} market row, {surface}");
            let record = record.unwrap_or_else(|error| panic!("{case}: {error}"));
            check(&case, &record, &row);
            assert_eq!(
                (record.state, record.terminal_reason),
                (
                    v1::OrderState::Terminal as i32,
                    Some(v1::TerminalOrderReason::Filled as i32)
                ),
                "{case} state"
            );
        }
        let mut frame = stream.clone();
        frame["data"] = json!([row]);
        let exi_venues::PrivateFrameOutcome::Data(decoded) = BybitPrivateFrameDecoder::decode(
            &scope,
            &serde_json::to_vec(&frame).expect("the frame encodes"),
            &registrations(),
        )
        .expect("the order-stream message decodes") else {
            panic!("the order-stream message invalidated its source")
        };
        assert!(
            decoded.rejected.is_empty(),
            "{category} stream: {:?}",
            decoded.rejected
        );
        let [event] = decoded.events.as_slice() else {
            panic!("{category} stream: the message must yield one order event")
        };
        let Some(v1::private_event_payload::Payload::Order(streamed)) = &event.payload.payload
        else {
            panic!("{category} stream: the message must yield an order fact")
        };
        streamed
            .validate_contract()
            .unwrap_or_else(|error| panic!("{category} stream: {error}"));
        let order = streamed.order.as_ref().expect("an order reference");
        assert_eq!(
            (
                order.exchange_order_id.as_deref(),
                order.client_order_id.as_deref(),
                streamed.state,
                streamed.venue_status.as_deref()
            ),
            (
                row["orderId"].as_str(),
                None,
                v1::OrderState::Terminal as i32,
                Some("Filled")
            ),
            "{category} stream order"
        );
    }

    // Each documented `stopOrderType` on the documented limit row, as the market and the limit
    // order it places once triggered.
    let limit = &open["result"]["list"][0];
    for (venue_market, category) in markets {
        let stop_order_types: &[&str] = if venue_market == v1::MarketType::Spot {
            &["tpslOrder", "Stop", "OcoOrder", "BidirectionalTpslOrder"]
        } else {
            &[
                "Stop",
                "TakeProfit",
                "StopLoss",
                "TrailingStop",
                "PartialTakeProfit",
                "PartialStopLoss",
                "MmRateClose",
            ]
        };
        for stop_order_type in stop_order_types {
            for order_type in ["Market", "Limit"] {
                let mut row = limit.clone();
                row["stopOrderType"] = (*stop_order_type).into();
                row["orderStatus"] = "Untriggered".into();
                row["triggerPrice"] = "1500.00".into();
                row["orderType"] = order_type.into();
                if order_type == "Market" {
                    row["price"] = "0".into();
                    row["timeInForce"] = "IOC".into();
                    row["marketUnit"] = "baseCoin".into();
                }
                for (surface, record) in rest(venue_market, &row) {
                    let case = format!("{category} {stop_order_type} {order_type}, {surface}");
                    let record = record.unwrap_or_else(|error| panic!("{case}: {error}"));
                    check(&case, &record, &row);
                    assert_eq!(
                        (record.state, record.terminal_reason),
                        (v1::OrderState::Live as i32, None),
                        "{case} state"
                    );
                }
            }
        }
    }

    // The documented limit row placed without a client order ID, and the controls.
    let mut unlinked = limit.clone();
    unlinked["orderLinkId"] = "".into();
    let mut no_link = limit.clone();
    no_link
        .as_object_mut()
        .expect("the documented row is an object")
        .remove("orderLinkId");
    let mut unpriced = limit.clone();
    unpriced["price"] = "0".into();
    for (venue_market, category) in markets {
        for (surface, record) in rest(venue_market, limit) {
            let case = format!("{category} documented limit row, {surface}");
            check(
                &case,
                &record.unwrap_or_else(|error| panic!("{case}: {error}")),
                limit,
            );
        }
        for (surface, record) in rest(venue_market, &unlinked) {
            let case = format!("{category} limit row without a link ID, {surface}");
            check(
                &case,
                &record.unwrap_or_else(|error| panic!("{case}: {error}")),
                &unlinked,
            );
        }
        for (row, refusal) in [
            (
                &no_link,
                "Bybit response is missing required field orderLinkId",
            ),
            (&unpriced, "invalid value for order_record.price"),
        ] {
            for (surface, record) in rest(venue_market, row) {
                assert_eq!(
                    record.map(|_| ()).expect_err("the control stays refused"),
                    refusal,
                    "{category} {surface}"
                );
            }
        }
    }
}

/// Rule: a KuCoin market order row carries no price and no time in force, though KuCoin states
/// it with price 0 and `GTC`, a time in force it does not apply to market orders.
/// Owner: KuCoin order decoder, shared by order reads, open-order pages, order history and
/// cancel-replace answers.
/// Interface: `KucoinExecutionResponseDecoder::decode_order_response` and
/// `decode_open_orders_page`.
/// Inputs: KuCoin's documented get-order-by-clientOid answer, a market buy; its `size`, 0 because
/// that order was sized by `funds`, is set to its own `dealSize`, as KuCoin sizes a market order
/// by `size` or by `funds`. The same row as a limit order at the get-order-by-orderId example's
/// price.
/// Must observe: a MARKET order with no price and no constraint and the row's IDs, side, size and
/// executed quantity, from the order read and the open-order page. Controls: the limit row keeps
/// its price and GTC; an undocumented order type stays refused.
/// Proof limit: decoding only, of a documented answer with documented-rule substitutions; no
/// account's market row is observed. A market row sized by `funds` is outside this rule.
/// Sources: https://www.kucoin.com/docs-new/rest/spot-trading/orders/get-order-by-clientoid
/// https://www.kucoin.com/docs-new/rest/spot-trading/orders/get-order-by-orderld
#[cfg(feature = "corpora")]
#[test]
fn kucoin_market_order_rows_carry_no_price_or_time_in_force() {
    use exi_venues::venue_registry::kucoin::KucoinExecutionResponseDecoder as Decoder;
    use serde_json::{json, Value};
    let order_body: &str = &exi_test::corpora::read_to_string(
        "private/kucoin-market-order-20261122/order-by-client-oid.body",
    );
    captured_instrument(&CAPTURES[4]);
    let documented: Value = serde_json::from_str(order_body).expect("the documented answer parses");
    // The order's own last update.
    let observed_ms = documented["data"]["lastUpdatedAt"]
        .as_i64()
        .expect("the row states its last update");
    let scope = v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Kucoin as i32,
            account_uid: "documented-kucoin-account".to_owned(),
        }),
        wallet: v1::WalletKind::Spot as i32,
    };
    let btc = v1::InstrumentIdentity {
        instrument_id: format_instrument_id(v1::ExiVenue::Kucoin, v1::MarketType::Spot, "BTCUSDT"),
        venue: v1::ExiVenue::Kucoin as i32,
        market_type: v1::MarketType::Spot as i32,
        venue_symbol: "BTCUSDT".into(),
    };
    let context = Some(v1::ReadContext {
        whole_account: true,
        venue_fresh: Some(true),
        ..Default::default()
    });
    let decode = |row: &Value| {
        let read = v1::GetOrderRequest {
            context: context.clone(),
            order: Some(v1::OrderSelector {
                account_scope: Some(scope.clone()),
                instrument: Some(btc.clone()),
                order_id: Some(v1::order_selector::OrderId::ClientOrderId(
                    row["clientOid"]
                        .as_str()
                        .expect("the row states its clientOid")
                        .into(),
                )),
            }),
        };
        let mut answer = documented.clone();
        answer["data"] = row.clone();
        let page = Decoder::decode_open_orders_page(
            &v1::GetOpenOrdersRequest {
                context: context.clone(),
                account_scope: Some(scope.clone()),
                instrument: Some(btc.clone()),
            },
            1,
            &serde_json::to_vec(&json!({"code": "200000", "data": {
                "currentPage": 1, "pageSize": 20, "totalNum": 1, "totalPage": 1, "items": [row]
            }}))
            .expect("the page encodes"),
            observed_ms,
        )
        .expect("the open-order page decodes");
        let listed = match (page.items.as_slice(), page.refused_rows.as_slice()) {
            ([order], []) => Ok(order.clone()),
            ([], [refused]) => Err(refused
                .problem
                .as_ref()
                .map(|problem| problem.detail.clone())
                .unwrap_or_default()),
            _ => panic!("the open-order page must answer its one row"),
        };
        [
            (
                "order read",
                Decoder::decode_order_response(
                    &read,
                    &serde_json::to_vec(&answer).expect("the answer encodes"),
                    observed_ms,
                )
                .map_err(|error| error.to_string()),
            ),
            ("open orders", listed),
        ]
    };
    let mut market = documented["data"].clone();
    assert_eq!(
        (
            market["type"].as_str(),
            market["price"].as_str(),
            market["timeInForce"].as_str()
        ),
        (Some("market"), Some("0"), Some("GTC"))
    );
    market["size"] = market["dealSize"].clone();
    for (surface, record) in decode(&market) {
        let record = record.unwrap_or_else(|error| panic!("market row, {surface}: {error}"));
        record
            .validate_contract()
            .unwrap_or_else(|error| panic!("market row, {surface}: {error}"));
        let order = record.order.as_ref().expect("an order reference");
        assert_eq!(
            (
                order.exchange_order_id.as_deref(),
                order.client_order_id.as_deref()
            ),
            (market["id"].as_str(), market["clientOid"].as_str()),
            "market row, {surface} IDs"
        );
        assert_eq!(
            (
                record.order_type,
                record.price.as_ref(),
                record.execution_constraint,
                record.side
            ),
            (
                Some(v1::OrderType::Market as i32),
                None,
                None,
                Some(v1::OrderSide::Buy as i32)
            ),
            "market row, {surface} states no price or time in force"
        );
        let Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(size)),
        }) = &record.original_size
        else {
            panic!("market row, {surface} states no base quantity")
        };
        assert_eq!(
            (
                Some(decimal_text(size)),
                record.executed_quantity.as_ref().map(decimal_text)
            ),
            (
                market["dealSize"].as_str().map(str::to_owned),
                market["dealSize"].as_str().map(str::to_owned)
            ),
            "market row, {surface} size"
        );
    }

    let mut limit = market.clone();
    limit["type"] = "limit".into();
    limit["price"] = "100000".into();
    for (surface, record) in decode(&limit) {
        let record = record.unwrap_or_else(|error| panic!("limit row, {surface}: {error}"));
        assert_eq!(
            (
                record.order_type,
                record.price.as_ref().map(decimal_text).as_deref(),
                record.execution_constraint
            ),
            (
                Some(v1::OrderType::Limit as i32),
                Some("100000"),
                Some(v1::OrderExecutionConstraint::Gtc as i32)
            ),
            "limit row, {surface} keeps its price and time in force"
        );
    }
    let mut undocumented = market.clone();
    undocumented["type"] = "stop".into();
    for (surface, record) in decode(&undocumented) {
        assert_eq!(
            record
                .map(|_| ())
                .expect_err("an undocumented order type stays refused"),
            "KuCoin response field type contains unsupported value stop",
            "{surface}"
        );
    }
}

/// Rule: a MEXC spot REST row whose `clientOrderId` is null or empty is an order placed without a
/// client order ID, named by its `orderId` alone, which belongs to no consumer; a cancel answer's
/// `clientOrderId` names the cancel request, so a cancelled order's record states only the client
/// order ID its own read states, and a cancel that named one refuses a read that states none;
/// MEXC's spot order types `IMMEDIATE_OR_CANCEL` and
/// `FILL_OR_KILL` are limit orders with that time in force; a futures order states the
/// `externalOid` MEXC assigns and reads as before.
/// Owner: MEXC spot order decoder, shared by order reads, open orders and cancel answers; MEXC
/// futures order decoder.
/// Interface: `MexcSpotExecutionResponseDecoder::decode_order_record`, `decode_order_records`,
/// `decode_cancel_order`, `decode_cancel_all_identities` and `decode_cancel_all`;
/// `MexcFuturesExecutionResponseDecoder::decode_order_record` and `decode_order_records`;
/// `MexcFuturesPrivateFrameDecoder::decode`; `MexcSpotPrivateFrameDecoder::decode`.
/// Inputs: MEXC's documented open-order row with `clientOrderId` null and empty, as a market
/// order, and with each documented type; its documented cancel and cancel-all answers with the
/// cancelled order's `origClientOrderId` null and the cancel request's own `clientOrderId` kept;
/// its documented futures order row and order push, each a market order with a venue-assigned
/// `externalOid`; its documented spot order push, a filled market order with no `clientId`,
/// encoded with the field numbers of MEXC's published message.
/// Must observe: every row without a client order ID read with no client order ID, its stated
/// order ID, side, type and status, and the namespace `foreign`; no cancelled order given the
/// cancel request's client order ID; the type names read with their time in force; the futures
/// rows keep `externalOid`. Controls: a spot row without `clientOrderId` or `orderId` stays
/// refused; a cancel naming `myOrder1` whose read states the client order ID null or empty is
/// refused; the documented spot push stays refused, because protobuf cannot tell an empty
/// `clientId` from one not sent.
/// Proof limit: decoding only, of documentation examples and documented-rule substitutions. No
/// app-placed MEXC order is observed: whether MEXC's REST rows state such an order's client ID
/// as null or empty, and whether its push carries `clientId` for an order placed through the
/// API, are not established.
/// Sources: https://mexcdevelop.github.io/apidocs/spot_v3_en/
/// https://mexcdevelop.github.io/apidocs/contract_v1_en/
/// https://github.com/mexcdevelop/websocket-proto
#[cfg(feature = "corpora")]
#[test]
fn mexc_orders_without_a_client_order_id_read_by_their_order_id() {
    use exi_venues::venue_registry::mexc;
    use serde_json::{json, Value};
    // The fields of MEXC's published `PushDataV3ApiWrapper` and `PrivateOrdersV3Api` that the
    // documented push states.
    #[derive(Clone, PartialEq, prost::Message)]
    struct Wrapper {
        #[prost(string, tag = "1")]
        channel: String,
        #[prost(message, optional, tag = "304")]
        private_orders: Option<PrivateOrders>,
        #[prost(string, optional, tag = "3")]
        symbol: Option<String>,
        #[prost(int64, optional, tag = "6")]
        send_time: Option<i64>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct PrivateOrders {
        #[prost(string, tag = "1")]
        id: String,
        #[prost(string, tag = "3")]
        price: String,
        #[prost(string, tag = "4")]
        quantity: String,
        #[prost(string, tag = "5")]
        amount: String,
        #[prost(string, tag = "6")]
        avg_price: String,
        #[prost(int32, tag = "7")]
        order_type: i32,
        #[prost(int32, tag = "8")]
        trade_type: i32,
        #[prost(string, tag = "10")]
        remain_amount: String,
        #[prost(string, tag = "11")]
        remain_quantity: String,
        #[prost(string, optional, tag = "12")]
        last_deal_quantity: Option<String>,
        #[prost(string, tag = "13")]
        cumulative_quantity: String,
        #[prost(string, tag = "14")]
        cumulative_amount: String,
        #[prost(int32, tag = "15")]
        status: i32,
        #[prost(int64, tag = "16")]
        create_time: i64,
    }
    let push_text: &str =
        &exi_test::corpora::read_to_string("private/mexc-order-rows-20261122/spot-order-push.txt");
    let open_body: &str = &exi_test::corpora::read_to_string(
        "private/mexc-order-rows-20261122/spot-open-orders.body",
    );
    let cancel_body: &str =
        &exi_test::corpora::read_to_string("private/mexc-order-rows-20261122/spot-cancel.body");
    let cancel_all_body: &str =
        &exi_test::corpora::read_to_string("private/mexc-order-rows-20261122/spot-cancel-all.body");
    let futures_order_body: &str =
        &exi_test::corpora::read_to_string("private/mexc-order-rows-20261122/futures-order.body");
    let futures_push_body: &str = &exi_test::corpora::read_to_string(
        "private/mexc-order-rows-20261122/futures-order-push.body",
    );
    // The documented push is protobuf text: one `name: value` per line.
    let stated: BTreeMap<&str, &str> = push_text
        .lines()
        .filter_map(|line| line.trim().trim_end_matches(',').split_once(": "))
        .map(|(name, value)| (name.trim(), value.trim().trim_matches('"')))
        .collect();
    let text = |name: &str| {
        stated
            .get(name)
            .unwrap_or_else(|| panic!("the documented push states {name}"))
            .to_string()
    };
    let integer = |name: &str| text(name).parse::<i64>().expect("an integer field");
    let small = |name: &str| i32::try_from(integer(name)).expect("an int32 field");
    let push = prost::Message::encode_to_vec(&Wrapper {
        channel: text("channel"),
        symbol: Some(text("symbol")),
        send_time: Some(integer("sendTime")),
        private_orders: Some(PrivateOrders {
            id: text("id"),
            price: text("price"),
            quantity: text("quantity"),
            amount: text("amount"),
            avg_price: text("avgPrice"),
            order_type: small("orderType"),
            trade_type: small("tradeType"),
            remain_amount: text("remainAmount"),
            remain_quantity: text("remainQuantity"),
            last_deal_quantity: Some(text("lastDealQuantity")),
            cumulative_quantity: text("cumulativeQuantity"),
            cumulative_amount: text("cumulativeAmount"),
            status: small("status"),
            create_time: integer("createTime"),
        }),
    });
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Mexc as i32,
        account_uid: "documented-mexc-account".to_owned(),
    };
    let scope = |wallet: v1::WalletKind| v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: wallet as i32,
    };
    let spot = |symbol: &str| v1::InstrumentIdentity {
        instrument_id: format_instrument_id(v1::ExiVenue::Mexc, v1::MarketType::Spot, symbol),
        venue: v1::ExiVenue::Mexc as i32,
        market_type: v1::MarketType::Spot as i32,
        venue_symbol: symbol.into(),
    };
    let observed_ms = integer("sendTime");
    let unowned = |case: &str, order: &v1::OrderReference, exchange_order_id: &str| {
        assert_eq!(
            (
                order.client_order_id.as_deref(),
                order.exchange_order_id.as_deref()
            ),
            (None, Some(exchange_order_id)),
            "{case} IDs"
        );
        assert_eq!(
            registrations().owner(v1::ExiVenue::Mexc as i32, ""),
            FOREIGN_NAMESPACE,
            "{case}: an order with no client order ID belongs to no consumer"
        );
    };

    // The documented spot push states no `clientId`. Protobuf cannot tell an empty client ID
    // from one not sent, so the push stays refused and the repair read states the order.
    assert_eq!(
        mexc::MexcSpotPrivateFrameDecoder::default()
            .decode(&scope(v1::WalletKind::Spot), &push)
            .map(|_| ())
            .expect_err("a spot push without clientId stays refused")
            .to_string(),
        "MEXC spot private-stream frame omitted privateOrders.clientId"
    );

    // The documented open-order row, as order read and open orders.
    let open: Value = serde_json::from_str(open_body).expect("the open-order answer parses");
    let documented = &open[0];
    let ltc = spot("LTCBTC");
    let spot_surfaces = |row: &Value| {
        let page = mexc::MexcSpotExecutionResponseDecoder::decode_order_records(
            &scope(v1::WalletKind::Spot),
            Some(&ltc),
            json!([row]).to_string().as_bytes(),
            observed_ms,
        )
        .expect("the open-order answer decodes");
        let listed = match (page.orders.as_slice(), page.refused_rows.as_slice()) {
            ([order], []) => Ok(order.clone()),
            ([], [refused]) => Err(refused
                .problem
                .as_ref()
                .map(|problem| problem.detail.clone())
                .unwrap_or_default()),
            _ => panic!("the open-order read must answer its one row"),
        };
        [
            (
                "order read",
                mexc::MexcSpotExecutionResponseDecoder::decode_order_record(
                    &scope(v1::WalletKind::Spot),
                    &ltc,
                    row.to_string().as_bytes(),
                    observed_ms,
                )
                .map_err(|error| error.to_string()),
            ),
            ("open orders", listed),
        ]
    };
    let with = |changes: &[(&str, Option<Value>)]| {
        let mut row = documented.clone();
        for (name, value) in changes {
            match value {
                Some(value) => row[*name] = value.clone(),
                None => {
                    row.as_object_mut()
                        .expect("the documented row is an object")
                        .remove(*name);
                }
            }
        }
        row
    };
    let cases = [
        (
            "client order ID null",
            with(&[("clientOrderId", Some(Value::Null))]),
            None,
            None,
        ),
        (
            "client order ID empty",
            with(&[("clientOrderId", Some(json!("")))]),
            None,
            None,
        ),
        (
            "market order without a client order ID",
            with(&[
                ("clientOrderId", Some(Value::Null)),
                ("type", Some(json!("MARKET"))),
            ]),
            None,
            None,
        ),
        (
            "IMMEDIATE_OR_CANCEL",
            with(&[("type", Some(json!("IMMEDIATE_OR_CANCEL")))]),
            Some("myOrder1"),
            Some(v1::OrderExecutionConstraint::Ioc),
        ),
        (
            "FILL_OR_KILL",
            with(&[("type", Some(json!("FILL_OR_KILL")))]),
            Some("myOrder1"),
            Some(v1::OrderExecutionConstraint::Fok),
        ),
        (
            "documented row",
            documented.clone(),
            Some("myOrder1"),
            Some(v1::OrderExecutionConstraint::Gtc),
        ),
    ];
    for (case, row, client, constraint) in cases {
        for (surface, record) in spot_surfaces(&row) {
            let case = format!("{case}, {surface}");
            let record = record.unwrap_or_else(|error| panic!("{case}: {error}"));
            record
                .validate_contract()
                .unwrap_or_else(|error| panic!("{case}: {error}"));
            let order = record.order.as_ref().expect("an order reference");
            match client {
                Some(client) => assert_eq!(
                    order.client_order_id.as_deref(),
                    Some(client),
                    "{case} client order ID"
                ),
                None => unowned(&case, order, "1"),
            }
            let market = row["type"] == "MARKET";
            assert_eq!(
                (
                    record.order_type,
                    record.price.as_ref().map(decimal_text).as_deref(),
                    record.execution_constraint
                ),
                if market {
                    (Some(v1::OrderType::Market as i32), None, None)
                } else {
                    (
                        Some(v1::OrderType::Limit as i32),
                        row["price"].as_str(),
                        Some(constraint.unwrap_or(v1::OrderExecutionConstraint::Gtc) as i32),
                    )
                },
                "{case} type, price and time in force"
            );
            assert_eq!(
                (record.side, record.state, record.venue_status.as_deref()),
                (
                    Some(v1::OrderSide::Buy as i32),
                    v1::OrderState::Live as i32,
                    Some("NEW")
                ),
                "{case} side and state"
            );
        }
    }
    for (field, refusal) in [
        ("clientOrderId", "MEXC spot response omitted clientOrderId"),
        ("orderId", "MEXC spot response omitted orderId"),
    ] {
        for (surface, record) in spot_surfaces(&with(&[(field, None)])) {
            assert_eq!(
                record
                    .map(|_| ())
                    .expect_err("a row without the field stays refused"),
                refusal,
                "{field}, {surface}"
            );
        }
    }

    // The documented cancel and cancel-all answers, each naming an order placed without a client
    // ID: its `origClientOrderId` is null, and the answer's `clientOrderId` is the cancel
    // request's own. A cancelled order's record comes from a read of that order, in the
    // open-order row's shape, which states the order's own client order ID.
    let mutation = |command_id: &str| v1::MutationIdentity {
        command_id: command_id.into(),
        namespace: Some("alpha".into()),
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account.clone()),
            namespace: "alpha".into(),
        })),
    };
    let read_of = |order: &Value| {
        let mut read = documented.clone();
        for name in ["symbol", "orderId", "status"] {
            read[name] = order[name].clone();
        }
        read["clientOrderId"] = order["origClientOrderId"].clone();
        read.to_string().into_bytes()
    };
    let cancelled_as_stated = |case: &str, record: &v1::OrderRecord, order: &Value| {
        record
            .validate_contract()
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        let reference = record.order.as_ref().expect("an order reference");
        assert_ne!(
            reference.client_order_id.as_deref(),
            order["clientOrderId"].as_str(),
            "{case}: the cancel request's client order ID is not the order's"
        );
        match order["origClientOrderId"].as_str() {
            Some(client) => assert_eq!(
                reference.client_order_id.as_deref(),
                Some(client),
                "{case} client order ID"
            ),
            None => unowned(case, reference, &order["orderId"].to_string()),
        }
        assert_eq!(
            (record.state, record.terminal_reason),
            (
                v1::OrderState::Terminal as i32,
                Some(v1::TerminalOrderReason::Canceled as i32)
            ),
            "{case} state"
        );
    };
    let documented_cancel: Value = serde_json::from_str(cancel_body).expect("the cancel parses");
    let cancel_request = v1::CancelOrderRequest {
        mutation: Some(mutation("documented-cancel")),
        order: Some(v1::OrderSelector {
            account_scope: Some(scope(v1::WalletKind::Spot)),
            instrument: Some(ltc.clone()),
            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                documented_cancel["orderId"].to_string(),
            )),
        }),
    };
    let mut cancel = documented_cancel.clone();
    cancel["origClientOrderId"] = Value::Null;
    assert_eq!(
        mexc::MexcSpotExecutionResponseDecoder::decode_canceled_identity(
            &cancel_request,
            cancel.to_string().as_bytes(),
        )
        .expect("the cancel answer names its order")
        .client_order_id,
        None,
        "a cancel that names no client order ID gives the order none"
    );
    let cancelled = mexc::MexcSpotExecutionResponseDecoder::decode_cancel_order(
        &cancel_request,
        cancel.to_string().as_bytes(),
        &read_of(&cancel),
        observed_ms,
    )
    .unwrap_or_else(|error| panic!("cancel: {error}"));
    cancelled_as_stated(
        "cancel",
        cancelled.order.as_ref().expect("a cancelled order"),
        &cancel,
    );
    // A cancel that names the order's client order ID refuses a read stating none.
    for stated in [Value::Null, json!("")] {
        let mut read = documented_cancel.clone();
        read["origClientOrderId"] = stated.clone();
        assert_eq!(
            mexc::MexcSpotExecutionResponseDecoder::decode_cancel_order(
                &cancel_request,
                documented_cancel.to_string().as_bytes(),
                &read_of(&read),
                observed_ms,
            )
            .map(|_| ())
            .expect_err("a named order whose read states no client order ID is refused")
            .to_string(),
            "MEXC spot response changed the submitted client order ID",
            "read stating {stated}"
        );
    }

    let mut cancel_all: Value = serde_json::from_str(cancel_all_body).expect("the answer parses");
    cancel_all[1]["origClientOrderId"] = Value::Null;
    let request = v1::CancelAllOrdersRequest {
        mutation: Some(mutation("documented-cancel-all")),
        account_scope: Some(scope(v1::WalletKind::Spot)),
        instrument: Some(spot("BTCUSDT")),
        ..Default::default()
    };
    let identities = mexc::MexcSpotExecutionResponseDecoder::decode_cancel_all_identities(
        &request,
        cancel_all.to_string().as_bytes(),
    )
    .expect("the cancel-all answer names its orders");
    let cancelled = cancel_all.as_array().expect("the answer is a list");
    assert_eq!(
        identities
            .iter()
            .map(|identity| identity.client_order_id.as_deref())
            .collect::<Vec<_>>(),
        cancelled
            .iter()
            .map(|order| order["origClientOrderId"].as_str())
            .collect::<Vec<_>>(),
        "cancel-all names each order by its own client order ID"
    );
    let results = mexc::MexcSpotExecutionResponseDecoder::decode_cancel_all(
        &request,
        &identities,
        &cancelled.iter().map(read_of).collect::<Vec<_>>(),
        observed_ms,
    )
    .unwrap_or_else(|error| panic!("cancel-all: {error}"));
    assert_eq!(results.len(), 2, "cancel-all answers both orders");
    for (result, order) in results.iter().zip(cancelled) {
        result
            .validate_contract()
            .unwrap_or_else(|error| panic!("cancel-all: {error}"));
        let Some(v1::cancel_order_result::Outcome::Canceled(success)) = &result.outcome else {
            panic!("cancel-all answers each order as cancelled")
        };
        cancelled_as_stated(
            "cancel-all",
            success.order.as_ref().expect("a cancelled order"),
            order,
        );
    }

    // The documented futures order and push, each with a venue-assigned `externalOid`.
    mexc::decode_catalog(
        v1::MarketType::Futures,
        &exi_test::corpora::read("mexc/futures-20261008/catalogs/000.body"),
        v1::Timestamp {
            epoch_value: observed_ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        },
    )
    .expect("the retained futures catalog states contract sizes");
    let futures_order: Value = serde_json::from_str(futures_order_body).expect("the order parses");
    let futures_push: Value = serde_json::from_str(futures_push_body).expect("the push parses");
    let eth = v1::InstrumentIdentity {
        instrument_id: format_instrument_id(v1::ExiVenue::Mexc, v1::MarketType::Futures, "ETHUSDT"),
        venue: v1::ExiVenue::Mexc as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "ETHUSDT".into(),
    };
    let futures = scope(v1::WalletKind::Futures);
    let mut records = vec![
        (
            "futures order read",
            mexc::MexcFuturesExecutionResponseDecoder::decode_order_record(
                &futures,
                &eth,
                futures_order_body.as_bytes(),
                observed_ms,
            )
            .unwrap_or_else(|error| panic!("futures order read: {error}")),
            &futures_order["data"],
        ),
        (
            "futures open orders",
            mexc::MexcFuturesExecutionResponseDecoder::decode_order_records(
                &futures,
                Some(&eth),
                json!({"success": true, "code": 0, "data": [futures_order["data"]]})
                    .to_string()
                    .as_bytes(),
                observed_ms,
            )
            .expect("the futures open-order answer decodes")
            .orders
            .pop()
            .expect("the futures open-order answer holds the order"),
            &futures_order["data"],
        ),
    ];
    let exi_venues::PrivateFrameOutcome::Data(frame) =
        mexc::MexcFuturesPrivateFrameDecoder::default()
            .decode(&futures, futures_push_body.as_bytes())
            .unwrap_or_else(|error| panic!("the documented futures order push: {error}"))
    else {
        panic!("the documented futures order push invalidated its source")
    };
    let [event] = frame.events.as_slice() else {
        panic!("the documented futures order push must yield one order event")
    };
    let Some(v1::private_event_payload::Payload::Order(pushed)) = &event.payload.payload else {
        panic!("the documented futures order push must yield an order fact")
    };
    records.push(("futures push", (**pushed).clone(), &futures_push["data"]));
    for (case, record, row) in records {
        record
            .validate_contract()
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        let reference = record.order.as_ref().expect("an order reference");
        let external = row["externalOid"].as_str().expect("a stated externalOid");
        assert_eq!(
            (
                reference.client_order_id.as_deref(),
                reference.exchange_order_id.as_deref()
            ),
            (Some(external), row["orderId"].as_str()),
            "{case} IDs"
        );
        assert_eq!(
            registrations().owner(v1::ExiVenue::Mexc as i32, external),
            FOREIGN_NAMESPACE,
            "{case}: a venue-assigned externalOid belongs to no consumer"
        );
        assert_eq!(
            (
                record.state,
                record.terminal_reason,
                record.price.as_ref(),
                record.execution_constraint
            ),
            (
                v1::OrderState::Terminal as i32,
                Some(v1::TerminalOrderReason::Filled as i32),
                None,
                None
            ),
            "{case} state, price and time in force"
        );
        if case != "futures push" {
            assert_eq!(
                record.order_type,
                Some(v1::OrderType::Market as i32),
                "{case} type"
            );
        }
    }
}

/// The Spot account, BTCUSDT and a cancel's mutation identity for the logged OCO's answers.
fn binance_spot_btcusdt() -> (
    v1::ExecutionAccountScope,
    v1::InstrumentIdentity,
    v1::MutationIdentity,
) {
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "logged-binance-account".to_owned(),
    };
    let mutation = v1::MutationIdentity {
        namespace: Some("operator".to_owned()),
        command_id: "offline-binance-cancel".to_owned(),
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account.clone()),
            namespace: "operator".to_owned(),
        })),
    };
    (
        v1::ExecutionAccountScope {
            account: Some(account),
            wallet: v1::WalletKind::Spot as i32,
        },
        v1::InstrumentIdentity {
            instrument_id: format_instrument_id(
                v1::ExiVenue::Binance,
                v1::MarketType::Spot,
                "BTCUSDT",
            ),
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Spot as i32,
            venue_symbol: "BTCUSDT".into(),
        },
        mutation,
    )
}

/// Rule: cancelling one order of a Binance Spot order list cancels the whole list, and Binance
/// answers with the list object; the cancel answers the order the request named from the list's
/// `orderReports`, read by the order-row rule a single cancel answer uses.
/// Owner: Binance cancel-answer decoder.
/// Interface: `BinanceExecutionResponseDecoder::decode_cancel_order`.
/// Inputs: Binance's documented answer to cancelling an order list, carrying the OCO stop-loss
/// leg's logged values; it is one line of 1319 bytes, the column at which the production
/// refusals found the answer's end without a top-level `orderId`.
/// Must observe: the cancel naming the stop-loss leg by exchange ID or by client ID answers it as
/// a cancelled SELL LIMIT order with the leg's IDs, price and quantity at the answer's time;
/// naming the other leg answers that leg; the leg's report answered alone reads to the same
/// record. Control: an order the list does not report is refused.
/// Proof limit: decoding only. Binance documents only that the whole list is cancelled and shows
/// an order row as the cancel answer; the list answer rests on the production refusals. Those
/// answers were not logged, and the leg values are an earlier list's.
/// Sources: https://developers.binance.com/docs/binance-spot-api-docs/rest-api/trading-endpoints#delete-order-list
#[cfg(feature = "corpora")]
#[test]
fn binance_spot_list_cancel_answers_the_named_order() {
    use exi_venues::venue_registry::binance::BinanceExecutionResponseDecoder as Decoder;
    use v1::order_selector::OrderId;
    let list_answer: &str = &exi_test::corpora::read_to_string(
        "private/binance-spot-oco-cancel-20261122/cancel-order.body",
    );
    let list: serde_json::Value = serde_json::from_str(list_answer).unwrap();
    // The stop-loss leg and the other leg, as the list reports them.
    let (stop_loss, other_leg) = (&list["orderReports"][0], &list["orderReports"][1]);
    let order_id = |report: &serde_json::Value| {
        report["orderId"]
            .as_u64()
            .expect("a report states its order ID")
            .to_string()
    };
    let client_id = |report: &serde_json::Value| {
        report["origClientOrderId"]
            .as_str()
            .expect("a report states its order's client ID")
            .to_owned()
    };
    let answered_at_ms = list["transactionTime"].as_i64().unwrap();
    // EXI observes the answer after the time it states.
    let observed_ms = answered_at_ms + 1;
    let (scope, instrument, mutation) = binance_spot_btcusdt();
    let cancel = |order_id: OrderId, body: &str| {
        Decoder::decode_cancel_order(
            &v1::CancelOrderRequest {
                mutation: Some(mutation.clone()),
                order: Some(v1::OrderSelector {
                    account_scope: Some(scope.clone()),
                    instrument: Some(instrument.clone()),
                    order_id: Some(order_id),
                }),
            },
            body.as_bytes(),
            observed_ms,
        )
    };
    let answered = |order_id: OrderId, body: &str| {
        let success = cancel(order_id.clone(), body)
            .unwrap_or_else(|error| panic!("the cancel of {order_id:?} was refused: {error}"));
        success
            .validate_contract()
            .unwrap_or_else(|error| panic!("{order_id:?}: {error}"));
        success.order.expect("a cancel answers its order")
    };
    let key = |value: Option<&v1::ExactDecimal>| {
        value
            .and_then(decimal::Decimal::from_contract)
            .map(|value| value.key())
    };
    let text_key = |text: &str| decimal::Decimal::parse(text).map(|value| value.key());

    let leg = answered(OrderId::ExchangeOrderId(order_id(stop_loss)), list_answer);
    let reference = leg.order.as_ref().expect("an order reference");
    assert_eq!(
        (
            reference.exchange_order_id.as_deref(),
            reference.client_order_id.as_deref()
        ),
        (
            Some(order_id(stop_loss).as_str()),
            Some(client_id(stop_loss).as_str())
        ),
        "the cancel answers the leg it named"
    );
    assert_eq!(
        (leg.side, leg.order_type, leg.execution_constraint),
        (
            Some(v1::OrderSide::Sell as i32),
            Some(v1::OrderType::Limit as i32),
            Some(v1::OrderExecutionConstraint::Gtc as i32)
        ),
        "the leg's side, type and time in force"
    );
    let Some(v1::OrderSize {
        size: Some(v1::order_size::Size::BaseQuantity(size)),
    }) = &leg.original_size
    else {
        panic!("the leg states no base quantity")
    };
    assert_eq!(
        (
            key(leg.price.as_ref()),
            key(Some(size)),
            key(leg.executed_quantity.as_ref())
        ),
        (
            text_key(stop_loss["price"].as_str().unwrap()),
            text_key(stop_loss["origQty"].as_str().unwrap()),
            Some((0, 0))
        ),
        "the leg's price, quantity and executed quantity"
    );
    let cancelled = (
        v1::OrderState::Terminal as i32,
        Some(v1::TerminalOrderReason::Canceled as i32),
    );
    assert_eq!(
        (
            (leg.state, leg.terminal_reason),
            leg.venue_status.as_deref()
        ),
        (cancelled, Some("CANCELED")),
        "the leg is cancelled"
    );
    assert_eq!(
        leg.source_time.as_ref().map(|time| time.epoch_value),
        Some(answered_at_ms),
        "the leg's time is the answer's"
    );
    assert_eq!(
        answered(OrderId::ClientOrderId(client_id(stop_loss)), list_answer),
        leg,
        "the cancel naming the leg by client ID answers the same order"
    );
    assert_eq!(
        answered(
            OrderId::ExchangeOrderId(order_id(stop_loss)),
            &stop_loss.to_string()
        ),
        leg,
        "the leg's report answered alone reads to the same order"
    );
    let other = answered(OrderId::ExchangeOrderId(order_id(other_leg)), list_answer);
    assert_eq!(
        other.order.as_ref().map(|order| (
            order.exchange_order_id.as_deref(),
            order.client_order_id.as_deref()
        )),
        Some((
            Some(order_id(other_leg).as_str()),
            Some(client_id(other_leg).as_str())
        )),
        "a cancel naming the other leg answers that leg"
    );
    assert_eq!((other.state, other.terminal_reason), cancelled);

    // The order after the other leg, which the list does not report.
    let unreported_id = other_leg["orderId"].as_u64().unwrap() + 1;
    let unreported = cancel(
        OrderId::ExchangeOrderId(unreported_id.to_string()),
        list_answer,
    )
    .expect_err("an order the list does not report is refused");
    assert_eq!(
        unreported.to_string(),
        "Binance response is missing required field orderReports entry for the requested order"
    );
}

/// Rule: Binance's whole-account Spot cancel-all answer states an open order list as the list
/// object; every order the answer reports cancelled, as a row or among a list's `orderReports`,
/// is answered once.
/// Owner: Binance cancel-answer decoder.
/// Interface: `BinanceExecutionResponseDecoder::decode_cancel_all`.
/// Inputs: Binance's documented `DELETE /api/v3/openOrders` answer: two order rows and one OCO.
/// Must observe: four cancelled orders in the answer's order, each with its exchange ID and its
/// own client ID.
/// Proof limit: decoding only, against the documented example; no whole-account cancel-all ran.
/// Sources: https://developers.binance.com/docs/binance-spot-api-docs/rest-api/trading-endpoints#delete-open-orders
#[cfg(feature = "corpora")]
#[test]
fn binance_spot_cancel_all_answers_each_order_of_a_list() {
    use exi_venues::venue_registry::binance::BinanceExecutionResponseDecoder as Decoder;
    let cancel_all_answer: &str = &exi_test::corpora::read_to_string(
        "private/binance-spot-oco-cancel-20261122/cancel-all.body",
    );
    let (scope, instrument, mutation) = binance_spot_btcusdt();
    let results = Decoder::decode_cancel_all(
        &v1::CancelAllOrdersRequest {
            mutation: Some(mutation),
            account_scope: Some(scope),
            instrument: Some(instrument),
            whole_account: Some(true),
        },
        cancel_all_answer.as_bytes(),
        // After every time the documented answer states.
        1_700_000_000_000,
    )
    .unwrap_or_else(|error| panic!("the cancel-all answer was refused: {error}"));
    let answered: Vec<(&str, &str)> = results
        .iter()
        .map(|result| {
            result
                .validate_contract()
                .unwrap_or_else(|error| panic!("{error}"));
            let Some(v1::cancel_order_result::Outcome::Canceled(success)) = &result.outcome else {
                panic!("every reported order is answered as cancelled")
            };
            let order = success.order.as_ref().expect("a cancelled order");
            assert_eq!(
                (order.state, order.terminal_reason),
                (
                    v1::OrderState::Terminal as i32,
                    Some(v1::TerminalOrderReason::Canceled as i32)
                )
            );
            let reference = order.order.as_ref().expect("an order reference");
            (
                reference.exchange_order_id.as_deref().unwrap_or_default(),
                reference.client_order_id.as_deref().unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(
        answered,
        [
            ("11", "E6APeyTJvkMvLMYMqu1KQ4"),
            ("13", "A3EF2HCwxgZPFMrfwbgrhv"),
            ("20", "CwOOIPHSmYywx6jZX77TdL"),
            ("21", "461cPg51vQjV3zIMOXNz39"),
        ]
    );
}

/// Rule: Binance's whole-account Spot cancel-all answer states an open order list as the list
/// object, and every order the answer reports, as a row or among a list's `orderReports`, is
/// answered by the state it states: a terminal report through its record, whose terminal reason
/// is the venue's, and a report the venue has not made terminal as a cancellation submission.
/// Owner: Binance cancel-answer decoder.
/// Interface: `BinanceExecutionResponseDecoder::decode_cancel_all`.
/// Inputs: `corpora/binance/deterministic/cancel-all-order-list.json`, hand-authored in Binance's
/// documented `DELETE /api/v3/openOrders` shape: two order rows and one OCO list object whose
/// `orderReports` carry its legs. Two variants state one row FILLED and one list report
/// PENDING_NEW, the states the documented example does not show.
/// Must observe: four orders answered once each in the answer's order, each carrying its own
/// exchange and client ID; a CANCELED report as a terminal cancelled record; a FILLED report as a
/// terminal filled record; a PENDING_NEW report as a submission naming its order with the venue's
/// status; every answer validates whole.
/// Proof limit: decoding only, against the documented shape; no whole-account cancel-all ran, and
/// the FILLED and PENDING_NEW reports are hypothetical states of the same answer.
/// Sources: https://developers.binance.com/docs/binance-spot-api-docs/rest-api/trading-endpoints#delete-open-orders
#[test]
fn binance_spot_cancel_all_answers_a_list_and_each_reports_state() {
    use exi_venues::venue_registry::binance::BinanceExecutionResponseDecoder as Decoder;
    let (scope, instrument, mutation) = binance_spot_btcusdt();
    let request = v1::CancelAllOrdersRequest {
        mutation: Some(mutation),
        account_scope: Some(scope),
        instrument: Some(instrument),
        whole_account: Some(true),
    };
    let answer = binance_deterministic_fixture("cancel-all-order-list.json");
    let decode = |body: &[u8]| {
        Decoder::decode_cancel_all(&request, body, 1_700_000_000_000)
            .unwrap_or_else(|error| panic!("the cancel-all answer was refused: {error}"))
    };
    let canceled = |results: &[v1::CancelOrderResult]| -> Vec<(String, String)> {
        results
            .iter()
            .map(|result| {
                result
                    .validate_contract()
                    .unwrap_or_else(|error| panic!("{error}"));
                let Some(v1::cancel_order_result::Outcome::Canceled(success)) = &result.outcome
                else {
                    panic!("a terminal report is answered with its record")
                };
                let order = success.order.as_ref().expect("a terminal order");
                assert_eq!(
                    order.state,
                    v1::OrderState::Terminal as i32,
                    "a terminal report is a terminal record"
                );
                let reference = order.order.as_ref().expect("an order reference");
                (
                    reference.exchange_order_id.clone().unwrap_or_default(),
                    reference.client_order_id.clone().unwrap_or_default(),
                )
            })
            .collect()
    };

    // The documented answer: two rows and an OCO list, each order answered once.
    let results = decode(&answer);
    assert_eq!(
        canceled(&results),
        [
            ("7001".to_owned(), "synthetic-order-7001".to_owned()),
            ("7004".to_owned(), "synthetic-order-7004".to_owned()),
            ("7002".to_owned(), "synthetic-order-7002".to_owned()),
            ("7003".to_owned(), "synthetic-order-7003".to_owned()),
        ]
    );
    for result in &results {
        let Some(v1::cancel_order_result::Outcome::Canceled(success)) = &result.outcome else {
            panic!("a CANCELED report is answered as cancelled")
        };
        assert_eq!(
            success
                .order
                .as_ref()
                .and_then(|order| order.terminal_reason),
            Some(v1::TerminalOrderReason::Canceled as i32)
        );
    }

    // The states the documented answer does not show: one row filled and one
    // list report pending.
    let mut value: serde_json::Value = serde_json::from_slice(&answer).expect("the answer parses");
    value[1]["status"] = "FILLED".into();
    value[1]["executedQty"] = "0.178622".into();
    value[1]["cummulativeQuoteQty"] = "0.016151".into();
    value[2]["orderReports"][1]["status"] = "PENDING_NEW".into();
    let results = decode(&serde_json::to_vec(&value).expect("the answer serializes"));
    assert_eq!(results.len(), 4);
    for result in &results {
        result
            .validate_contract()
            .unwrap_or_else(|error| panic!("{error}"));
    }
    let Some(v1::cancel_order_result::Outcome::Canceled(filled)) = &results[1].outcome else {
        panic!("a FILLED report is answered with its terminal record")
    };
    let filled = filled.order.as_ref().expect("a terminal order");
    assert_eq!(
        (filled.state, filled.terminal_reason),
        (
            v1::OrderState::Terminal as i32,
            Some(v1::TerminalOrderReason::Filled as i32)
        ),
        "the record states the terminal reason the venue reported"
    );
    let Some(v1::cancel_order_result::Outcome::Submitted(submitted)) = &results[3].outcome else {
        panic!("a PENDING_NEW report is answered as a cancellation submission")
    };
    let selector = submitted.order.as_ref().expect("the submitted order");
    assert_eq!(
        (
            selector.order_id.clone(),
            selector
                .instrument
                .as_ref()
                .map(|instrument| instrument.venue_symbol.as_str())
        ),
        (
            Some(v1::order_selector::OrderId::ExchangeOrderId("7003".into())),
            Some("BTCUSDT")
        ),
        "the submission names the order the venue reported"
    );
    assert_eq!(submitted.venue_status.as_deref(), Some("PENDING_NEW"));
    assert_eq!(
        submitted.observed_at.as_ref().map(|time| time.kind),
        Some(v1::TimestampKind::Producer as i32)
    );
}

/// Rule: Binance states an `executionReport`'s empty original client order ID `C` as null; the
/// event reads as it does with `C` empty, and a stated `C` still names the cancelled order. An
/// event refused by its typed parse names its required text keys that are null or absent.
/// Owner: Binance private-stream decoder.
/// Interface: `BinancePrivateFrameDecoder::decode` for the Spot WebSocket API session.
/// Inputs: the filling trade of the OCO stop-loss leg that filled, in Binance's documented
/// shape with `C` null; the same event with `C` empty; a cancel's event
/// with `C` stated; the event with each other required text key stated null.
/// Must observe: the frame rejects nothing and yields the fill and the filled order under the
/// leg's client ID `c`, identical to the empty-`C` event's; the cancel's order fact takes `C`;
/// each null required text key refuses the event, and the refusal names that key alone.
/// Proof limit: decoding only. The rejected frame's text was not logged, so its field is not
/// observed; Binance's change log is the source of the null `C`.
/// Sources: https://developers.binance.com/docs/binance-spot-api-docs/user-data-stream#order-update
/// https://developers.binance.com/docs/binance-spot-api-docs/CHANGELOG#2019-11-13
#[cfg(feature = "corpora")]
#[test]
fn binance_spot_execution_report_reads_a_null_original_client_id() {
    use exi_venues::venue_registry::binance::{
        BinancePrivateFrameDecoder, BinancePrivateSessionKind,
    };
    use v1::private_event_payload::Payload;
    let stop_fill: &str = &exi_test::corpora::read_to_string(
        "private/binance-spot-oco-cancel-20261122/stop-fill.body",
    );
    // The leg's exchange and client order IDs, as the trade states them.
    let stated = &serde_json::from_str::<serde_json::Value>(stop_fill).unwrap()["event"];
    let leg_id = stated["i"]
        .as_u64()
        .expect("the trade states its order ID")
        .to_string();
    let leg_client = stated["c"]
        .as_str()
        .expect("the trade states its order's client ID");
    let (scope, _, _) = binance_spot_btcusdt();
    // Each event's payload, without the order fact's observation time.
    let decode = |frame: &str| -> Vec<Payload> {
        let outcome = BinancePrivateFrameDecoder::decode(
            BinancePrivateSessionKind::SpotWsApi,
            &scope,
            frame.as_bytes(),
        )
        .unwrap_or_else(|error| panic!("the executionReport was rejected: {error}"));
        let exi_venues::PrivateFrameOutcome::Data(frame) = outcome else {
            panic!("the executionReport invalidated its source")
        };
        assert!(
            frame.rejected.is_empty(),
            "the executionReport rejected an event: {:?}",
            frame.rejected
        );
        frame
            .events
            .into_iter()
            .map(|event| match event.payload.payload {
                Some(Payload::Order(mut order)) => {
                    order.observed_at = None;
                    Payload::Order(order)
                }
                Some(payload) => payload,
                None => panic!("an event without a payload"),
            })
            .collect()
    };
    let events = decode(stop_fill);
    let [Payload::Fill(fill), Payload::Order(order)] = events.as_slice() else {
        panic!("the trade must yield its fill and its order fact: {events:?}")
    };
    assert_eq!(
        (
            fill.exchange_order_id.as_str(),
            fill.client_order_id.as_str()
        ),
        (leg_id.as_str(), leg_client),
        "the fill's order"
    );
    let reference = order.order.as_ref().expect("an order reference");
    assert_eq!(
        (
            reference.exchange_order_id.as_deref(),
            reference.client_order_id.as_deref(),
            order.state,
            order.terminal_reason,
            order.venue_status.as_deref()
        ),
        (
            Some(leg_id.as_str()),
            Some(leg_client),
            v1::OrderState::Terminal as i32,
            Some(v1::TerminalOrderReason::Filled as i32),
            Some("FILLED")
        ),
        "the filled order"
    );

    for key in ["s", "c", "S", "o", "x", "X", "l", "L"] {
        let mut frame = serde_json::from_str::<serde_json::Value>(stop_fill).unwrap();
        frame["event"][key] = serde_json::Value::Null;
        let Err(refused) = BinancePrivateFrameDecoder::decode(
            BinancePrivateSessionKind::SpotWsApi,
            &scope,
            frame.to_string().as_bytes(),
        ) else {
            panic!("a null {key} must refuse the event")
        };
        assert_eq!(
            refused.to_string(),
            format!(
                "invalid Binance private-stream JSON: invalid type: null, expected a string; \
                 null or absent required text keys: {key}"
            ),
            "the refusal names the null key"
        );
    }

    let mut frame = serde_json::from_str::<serde_json::Value>(stop_fill).unwrap();
    frame["event"]["C"] = "".into();
    assert_eq!(
        decode(&frame.to_string()),
        events,
        "a null C reads as an empty C"
    );

    frame["event"]["C"] = leg_client.into();
    frame["event"]["c"] = "unfWT8ig8i0uj6lPuYLez6".into();
    frame["event"]["x"] = "CANCELED".into();
    frame["event"]["X"] = "CANCELED".into();
    for field in ["l", "z", "L", "Z", "Y"] {
        frame["event"][field] = "0.00000000".into();
    }
    let canceled = decode(&frame.to_string());
    let [Payload::Order(canceled)] = canceled.as_slice() else {
        panic!("a cancel yields its order fact: {canceled:?}")
    };
    assert_eq!(
        canceled
            .order
            .as_ref()
            .and_then(|order| order.client_order_id.as_deref()),
        Some(leg_client),
        "a stated C names the cancelled order"
    );
}

/// Rule: Binance states an `executionReport`'s empty original client order ID `C` as null, and
/// its FIX `ListStatus` marks the list identifiers optional. A Spot private frame that states
/// such a null keeps every fact it does state: the fill and its order under `c`, the native list
/// id, and the child order ids. Genuinely required text keys stay required and are named when
/// they refuse the frame.
/// Owner: Binance private-stream decoder.
/// Interface: `BinancePrivateFrameDecoder::decode` for the Spot WebSocket API session.
/// Inputs: `corpora/binance/deterministic/execution-report-stop-fill-null-c.json`, an
/// `executionReport` of an OCO stop-loss leg's filling trade with `C` null, and
/// `corpora/binance/deterministic/list-status-oco-trigger-null-c.json`, the same list's
/// `listStatus` at `EXEC_STARTED` with `C` null.
/// Must observe: neither frame is rejected; the executionReport yields the fill and the filled
/// order under the leg's client ID `c`; the listStatus yields one conditional order whose
/// selector names the native list id, whose parent client conditional id is absent, and whose
/// child order ids remain; a stated `C` makes the client conditional id the selector and the
/// parent; an empty `C` reads as absent; each required text key stated null still refuses the
/// frame and names that key.
/// Proof limit: decoding only. The fixtures are the documented shapes; the rejected frame's text
/// was not logged, so the production field is not observed.
/// Sources: https://developers.binance.com/docs/binance-spot-api-docs/user-data-stream#order-update
/// https://developers.binance.com/docs/binance-spot-api-docs/CHANGELOG#2019-11-13
/// https://developers.binance.com/docs/binance-spot-api-docs/fix-api#liststatus-n
#[test]
fn binance_spot_null_client_ids_keep_the_stated_frame_facts() {
    use exi_venues::venue_registry::binance::{
        BinancePrivateFrameDecoder, BinancePrivateSessionKind,
    };
    use v1::private_event_payload::Payload;

    fn fixture(name: &str) -> Vec<u8> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../corpora/binance/deterministic")
            .join(name);
        std::fs::read(&path)
            .unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()))
    }

    let scope = v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Binance as i32,
            account_uid: "deterministic-binance-account".to_owned(),
        }),
        wallet: v1::WalletKind::Spot as i32,
    };
    let decode = |frame: &[u8]| {
        BinancePrivateFrameDecoder::decode(BinancePrivateSessionKind::SpotWsApi, &scope, frame)
    };
    let rejected = |frame: &[u8]| {
        decode(frame).expect_err("the frame with a null required key must be rejected")
    };

    let outcome = decode(&fixture("execution-report-stop-fill-null-c.json"))
        .expect("the documented executionReport with C null decodes");
    let exi_venues::PrivateFrameOutcome::Data(frame) = outcome else {
        panic!("the executionReport invalidated its source")
    };
    assert!(
        frame.rejected.is_empty(),
        "the executionReport rejected an event: {:?}",
        frame.rejected
    );
    let events: Vec<Payload> = frame
        .events
        .into_iter()
        .map(|event| event.payload.payload.expect("an event payload"))
        .collect();
    let [Payload::Fill(fill), Payload::Order(order)] = events.as_slice() else {
        panic!("the filling trade must yield its fill and its order fact: {events:?}")
    };
    assert_eq!(
        (
            fill.exchange_order_id.as_str(),
            fill.client_order_id.as_str()
        ),
        ("1002", "synthetic-oco-stop-leg"),
        "the fill's order is named by c"
    );
    let reference = order.order.as_ref().expect("an order reference");
    assert_eq!(
        (
            reference.exchange_order_id.as_deref(),
            reference.client_order_id.as_deref(),
            order.state,
            order.terminal_reason,
        ),
        (
            Some("1002"),
            Some("synthetic-oco-stop-leg"),
            v1::OrderState::Terminal as i32,
            Some(v1::TerminalOrderReason::Filled as i32)
        ),
        "the filled order keeps its stated identity"
    );

    let list: serde_json::Value =
        serde_json::from_slice(&fixture("list-status-oco-trigger-null-c.json"))
            .expect("the listStatus fixture is JSON");
    let conditional = |list: &serde_json::Value| -> v1::ConditionalOrderRecord {
        let body = serde_json::to_vec(list).expect("the listStatus serializes");
        let outcome = decode(&body).expect("the documented listStatus decodes");
        let exi_venues::PrivateFrameOutcome::Data(frame) = outcome else {
            panic!("the listStatus invalidated its source")
        };
        assert!(
            frame.rejected.is_empty(),
            "the listStatus rejected an event: {:?}",
            frame.rejected
        );
        let [event] = frame.events.as_slice() else {
            panic!("the listStatus must yield one conditional order event")
        };
        let Some(Payload::ConditionalOrder(record)) = event.payload.payload.as_ref() else {
            panic!("the listStatus must yield a conditional order fact")
        };
        let mut record = (**record).clone();
        // The observation time is the test's own clock, not the frame's.
        record.observed_at = None;
        record
    };
    fn children(record: &v1::ConditionalOrderRecord) -> Vec<(Option<&str>, Option<&str>)> {
        record
            .child_orders
            .iter()
            .map(|child| {
                (
                    child.client_order_id.as_deref(),
                    child.exchange_order_id.as_deref(),
                )
            })
            .collect()
    }

    let unstated = conditional(&list);
    assert_eq!(
        unstated.native_status.as_deref(),
        Some("EXECUTING"),
        "the list status is the venue's"
    );
    assert_eq!(
        unstated.parent_client_conditional_id, None,
        "an unstated list client id is absent"
    );
    assert_eq!(
        unstated
            .selector
            .as_ref()
            .and_then(|selector| selector.id.clone()),
        Some(v1::conditional_order_selector::Id::NativeConditionalId(
            "1001".to_owned()
        )),
        "the native list id names the conditional order"
    );
    assert_eq!(
        children(&unstated),
        [
            (Some("synthetic-oco-stop-leg"), Some("1002")),
            (Some("synthetic-oco-take-profit-leg"), Some("1003")),
        ],
        "the child order ids remain"
    );

    let mut stated = list.clone();
    stated["event"]["C"] = "synthetic-list-client".into();
    let stated = conditional(&stated);
    assert_eq!(
        stated
            .selector
            .as_ref()
            .and_then(|selector| selector.id.clone()),
        Some(v1::conditional_order_selector::Id::ClientConditionalId(
            "synthetic-list-client".to_owned()
        )),
        "a stated C names the conditional order"
    );
    assert_eq!(
        stated.parent_client_conditional_id.as_deref(),
        Some("synthetic-list-client"),
        "a stated C stays the parent client conditional id"
    );
    assert_eq!(children(&stated), children(&unstated));

    let mut empty = list.clone();
    empty["event"]["C"] = "".into();
    assert_eq!(conditional(&empty), unstated, "an empty C reads as absent");

    for key in ["s", "L"] {
        let mut frame = list.clone();
        frame["event"][key] = serde_json::Value::Null;
        let body = serde_json::to_vec(&frame).expect("the listStatus serializes");
        assert_eq!(
            rejected(&body).to_string(),
            format!(
                "invalid Binance private-stream JSON: invalid type: null, expected a string; \
                 null or absent required text keys: {key}"
            ),
            "a null {key} names itself"
        );
    }
    for key in ["s", "c"] {
        let mut frame = list.clone();
        frame["event"]["O"][0][key] = serde_json::Value::Null;
        let body = serde_json::to_vec(&frame).expect("the listStatus serializes");
        assert_eq!(
            rejected(&body).to_string(),
            format!(
                "invalid Binance private-stream JSON: invalid type: null, expected a string; \
                 null or absent required text keys: O[].{key}"
            ),
            "a null child {key} names itself"
        );
    }

    let mut execution: serde_json::Value =
        serde_json::from_slice(&fixture("execution-report-stop-fill-null-c.json"))
            .expect("the executionReport fixture is JSON");
    execution["event"]["c"] = serde_json::Value::Null;
    let body = serde_json::to_vec(&execution).expect("the executionReport serializes");
    assert_eq!(
        rejected(&body).to_string(),
        "invalid Binance private-stream JSON: invalid type: null, expected a string; \
         null or absent required text keys: c",
        "the execution report's own client order id stays required"
    );
}

/// Rule: Binance leverage admission follows its positive integer wire shape, not the removed 125x global cap.
/// Owner: Binance account-configuration adapter.
/// Interface: `VenueAccountConfiguration::apply_account_configuration` against a loopback acknowledgement.
/// Inputs: a 150x BTCUSDT request and the retained documented acknowledgement shape.
/// Must observe: the signed request carries leverage 150 and returns an acknowledgement.
/// Proof limit: request admission and response decoding only; no venue mutation is attempted.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_leverage_request_accepts_a_value_above_the_old_global_cap() {
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "offline-binance-account".to_owned(),
    };
    let credentials = VenueCredentials {
        api_key: SecretValue::new("offline-binance-key".to_owned()),
        api_secret: SecretValue::new("offline-binance-secret".to_owned()),
        api_passphrase: None,
    };
    let (origin, server) = serve_http_once(exi_test::corpora::read_to_string(
        "private/binance-conformance-20261022/leverage-150.body",
    ))
    .await;
    let config = config_for(
        v1::ExiVenue::Binance,
        &account.account_uid,
        credentials,
        origin,
    );
    let administration = venue_registry::venue(v1::ExiVenue::Binance)
        .expect("Binance is registered")
        .account_configuration(Some((
            &config,
            authority_for(&config, &account, WallClock::System),
        )))
        .expect("Binance account configuration builds")
        .expect("Binance declares account configuration");
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Futures as i32,
    };
    let instrument = v1::InstrumentIdentity {
        instrument_id: "instrument://binance/futures/BTCUSDT".to_owned(),
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "BTCUSDT".to_owned(),
    };
    let request = v1::ApplyAccountConfigurationRequest {
        mutation: Some(v1::MutationIdentity {
            namespace: Some("alpha".to_owned()),
            command_id: "offline-binance-leverage".to_owned(),
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(account),
                namespace: "alpha".to_owned(),
            })),
        }),
        account_scope: Some(scope),
        setting: Some(v1::apply_account_configuration_request::Setting::Leverage(
            v1::AccountLeverageSetting {
                instrument: Some(instrument),
                long_leverage: Some(exact_decimal("150")),
                short_leverage: Some(exact_decimal("150")),
            },
        )),
    };
    request
        .validate_contract()
        .expect("150x leverage request satisfies the EXI contract");
    let result = administration
        .apply_account_configuration("offline-binance-client", &request)
        .await;
    assert!(matches!(
        result.outcome,
        Some(v1::apply_account_configuration_result::Outcome::Acknowledged(_))
    ));

    let raw_request = server.await.expect("Binance loopback server finishes");
    let (line, _, _) = request_parts(&raw_request);
    let target = line
        .split_whitespace()
        .nth(1)
        .expect("Binance leverage request names its target");
    let url = Url::parse(&format!("http://localhost{target}"))
        .expect("Binance leverage request target parses");
    let parameters = url.query_pairs().collect::<BTreeMap<_, _>>();
    assert_eq!(
        parameters.get("leverage").map(|value| value.as_ref()),
        Some("150")
    );
}

/// A Binance USD-M account-configuration adapter on a loopback origin, with the futures
/// scope and BTCUSDT instrument the settings cases name.
fn binance_settings_fixture(
    origin: Url,
) -> (
    Box<dyn exi_venues::venue::administration_seam::VenueAccountConfiguration>,
    v1::ExecutionAccountScope,
    v1::InstrumentIdentity,
    v1::ExecutionContext,
) {
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "documented-example-account".to_owned(),
    };
    let config = config_for(
        v1::ExiVenue::Binance,
        &account.account_uid,
        VenueCredentials {
            api_key: SecretValue::new("offline-binance-key".to_owned()),
            api_secret: SecretValue::new("offline-binance-secret".to_owned()),
            api_passphrase: None,
        },
        origin,
    );
    let administration = venue_registry::venue(v1::ExiVenue::Binance)
        .expect("Binance is registered")
        .account_configuration(Some((
            &config,
            authority_for(&config, &account, WallClock::System),
        )))
        .expect("Binance account configuration builds")
        .expect("Binance declares account configuration");
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Futures as i32,
    };
    let instrument = v1::InstrumentIdentity {
        instrument_id: "instrument://binance/futures/BTCUSDT".to_owned(),
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "BTCUSDT".to_owned(),
    };
    let context = v1::ExecutionContext {
        account: Some(account),
        namespace: "alpha".to_owned(),
    };
    (administration, scope, instrument, context)
}

fn binance_settings_read(
    scope: &v1::ExecutionAccountScope,
    instrument: Option<&v1::InstrumentIdentity>,
    context: &v1::ExecutionContext,
) -> v1::GetAccountConfigurationRequest {
    let request = v1::GetAccountConfigurationRequest {
        context: Some(v1::ReadContext {
            whole_account: true,
            context: Some(Box::new(context.clone())),
            ..Default::default()
        }),
        account_scope: Some(scope.clone()),
        instrument: instrument.cloned(),
    };
    request
        .validate_contract()
        .expect("settings read satisfies the EXI contract");
    request
}

fn binance_settings_apply(
    scope: &v1::ExecutionAccountScope,
    context: &v1::ExecutionContext,
    command_id: &str,
    setting: v1::apply_account_configuration_request::Setting,
) -> v1::ApplyAccountConfigurationRequest {
    let request = v1::ApplyAccountConfigurationRequest {
        mutation: Some(v1::MutationIdentity {
            namespace: Some("alpha".to_owned()),
            command_id: command_id.to_owned(),
            context: Some(Box::new(context.clone())),
        }),
        account_scope: Some(scope.clone()),
        setting: Some(setting),
    };
    request
        .validate_contract()
        .expect("settings apply satisfies the EXI contract");
    request
}

/// Splits a raw loopback request into its method and path and its query parameters.
fn binance_request_target(raw_request: &[u8]) -> (String, BTreeMap<String, String>) {
    let (line, _, _) = request_parts(raw_request);
    let mut words = line.split_whitespace();
    let method = words.next().expect("request names a method");
    let target = words.next().expect("request names a target");
    let url = Url::parse(&format!("http://localhost{target}")).expect("request target parses");
    let parameters = url
        .query_pairs()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    (format!("{method} {}", url.path()), parameters)
}

/// Rule: Binance USD-M margin type is a per-symbol setting that EXI reads from the symbol
/// configuration and applies through the margin-type route.
/// Owner: Binance account-configuration adapter.
/// Interface: `VenueAccountConfiguration` read and apply against loopback answers.
/// Inputs: the documented Futures Account Configuration, Symbol Configuration and Change
/// Margin Type responses; an apply of ISOLATED on BTCUSDT.
/// Must observe: the read asks `GET /fapi/v1/accountConfig` then `GET /fapi/v1/symbolConfig`
/// for BTCUSDT and states CROSSED as a cross margin mode that is not account-wide, with the
/// native text and the documented leverage 21 on both sides; the apply sends
/// `POST /fapi/v1/marginType` with `marginType=ISOLATED` and acknowledges with the documented
/// code 200 and message success.
/// Proof limit: documented shapes, not live account state; no venue mutation is attempted.
/// Sources: https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/account#symbol-configuration
/// https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade#change-margin-type
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_margin_type_is_read_per_symbol_and_applied_through_its_own_route() {
    let (origin, server) = serve_http_sequence(vec![
        exi_test::corpora::read_to_string(
            "private/binance-account-settings-20261121/account-config.body",
        ),
        exi_test::corpora::read_to_string(
            "private/binance-account-settings-20261121/symbol-config.body",
        ),
        exi_test::corpora::read_to_string(
            "private/binance-account-settings-20261121/change-margin-type.body",
        ),
    ])
    .await;
    let (administration, scope, instrument, context) = binance_settings_fixture(origin);

    let read = administration
        .read_account_configuration(
            "offline-binance-client",
            &binance_settings_read(&scope, Some(&instrument), &context),
        )
        .await;
    let Some(v1::get_account_configuration_result::Outcome::Configuration(configuration)) =
        read.outcome
    else {
        panic!("documented Binance margin type read did not return a configuration")
    };
    configuration.validate_contract().unwrap();
    assert_eq!(
        configuration.margin_mode,
        Some(v1::MarginMode::Cross as i32)
    );
    assert_eq!(configuration.native_margin_mode.as_deref(), Some("CROSSED"));
    assert_eq!(configuration.margin_mode_is_account_wide, Some(false));
    assert_eq!(configuration.long_leverage, Some(exact_decimal("21")));
    assert_eq!(configuration.short_leverage, Some(exact_decimal("21")));
    assert_eq!(configuration.instrument.as_ref(), Some(&instrument));

    let apply = binance_settings_apply(
        &scope,
        &context,
        "offline-binance-margin-type",
        v1::apply_account_configuration_request::Setting::MarginMode(
            v1::AccountMarginModeSetting {
                instrument: Some(instrument.clone()),
                margin_mode: v1::MarginMode::Isolated as i32,
            },
        ),
    );
    let result = administration
        .apply_account_configuration("offline-binance-client", &apply)
        .await;
    let Some(v1::apply_account_configuration_result::Outcome::Acknowledged(acknowledgement)) =
        result.outcome
    else {
        panic!("documented Binance margin type acknowledgement did not decode")
    };
    acknowledgement.validate_contract().unwrap();
    assert_eq!(acknowledgement.instrument.as_ref(), Some(&instrument));
    assert_eq!(acknowledgement.venue_code.as_deref(), Some("200"));
    assert_eq!(acknowledgement.venue_message.as_deref(), Some("success"));

    let requests = server.await.expect("Binance loopback server finishes");
    let seen = requests
        .iter()
        .map(|request| binance_request_target(request))
        .collect::<Vec<_>>();
    assert_eq!(
        seen.iter()
            .map(|(route, _)| route.as_str())
            .collect::<Vec<_>>(),
        [
            "GET /fapi/v1/accountConfig",
            "GET /fapi/v1/symbolConfig",
            "POST /fapi/v1/marginType",
        ]
    );
    assert_eq!(seen[1].1.get("symbol").map(String::as_str), Some("BTCUSDT"));
    assert_eq!(seen[2].1.get("symbol").map(String::as_str), Some("BTCUSDT"));
    assert_eq!(
        seen[2].1.get("marginType").map(String::as_str),
        Some("ISOLATED")
    );
}

/// Rule: Binance USD-M position mode is one account-wide setting that EXI reads from the
/// account configuration and applies through the position-mode route.
/// Owner: Binance account-configuration adapter.
/// Interface: `VenueAccountConfiguration` read and apply against loopback answers.
/// Inputs: the documented Futures Account Configuration and Change Position Mode responses;
/// an apply of one-way mode with no instrument.
/// Must observe: the read asks only `GET /fapi/v1/accountConfig` and states the documented
/// `dualSidePosition: true` as hedge mode that is account-wide; the apply sends
/// `POST /fapi/v1/positionSide/dual` with `dualSidePosition=false` and acknowledges with the
/// documented code 200 and message success with no instrument.
/// Proof limit: documented shapes, not live account state; no venue mutation is attempted.
/// Sources: https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/account#futures-account-configuration
/// https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade#change-position-mode
#[cfg(feature = "corpora")]
#[tokio::test]
async fn binance_position_mode_is_read_and_applied_account_wide() {
    let (origin, server) = serve_http_sequence(vec![
        exi_test::corpora::read_to_string(
            "private/binance-account-settings-20261121/account-config.body",
        ),
        exi_test::corpora::read_to_string(
            "private/binance-account-settings-20261121/change-position-mode.body",
        ),
    ])
    .await;
    let (administration, scope, _instrument, context) = binance_settings_fixture(origin);

    let read = administration
        .read_account_configuration(
            "offline-binance-client",
            &binance_settings_read(&scope, None, &context),
        )
        .await;
    let Some(v1::get_account_configuration_result::Outcome::Configuration(configuration)) =
        read.outcome
    else {
        panic!("documented Binance position mode read did not return a configuration")
    };
    configuration.validate_contract().unwrap();
    assert_eq!(
        configuration.position_mode,
        Some(v1::PositionMode::Hedge as i32)
    );
    assert_eq!(configuration.position_mode_is_account_wide, Some(true));
    assert!(configuration.instrument.is_none());
    assert!(configuration.margin_mode.is_none());

    let apply = binance_settings_apply(
        &scope,
        &context,
        "offline-binance-position-mode",
        v1::apply_account_configuration_request::Setting::PositionMode(
            v1::AccountPositionModeSetting {
                instrument: None,
                position_mode: v1::PositionMode::OneWay as i32,
            },
        ),
    );
    let result = administration
        .apply_account_configuration("offline-binance-client", &apply)
        .await;
    let Some(v1::apply_account_configuration_result::Outcome::Acknowledged(acknowledgement)) =
        result.outcome
    else {
        panic!("documented Binance position mode acknowledgement did not decode")
    };
    acknowledgement.validate_contract().unwrap();
    assert!(acknowledgement.instrument.is_none());
    assert_eq!(acknowledgement.venue_code.as_deref(), Some("200"));
    assert_eq!(acknowledgement.venue_message.as_deref(), Some("success"));

    let requests = server.await.expect("Binance loopback server finishes");
    let seen = requests
        .iter()
        .map(|request| binance_request_target(request))
        .collect::<Vec<_>>();
    assert_eq!(
        seen.iter()
            .map(|(route, _)| route.as_str())
            .collect::<Vec<_>>(),
        [
            "GET /fapi/v1/accountConfig",
            "POST /fapi/v1/positionSide/dual"
        ]
    );
    assert_eq!(
        seen[1].1.get("dualSidePosition").map(String::as_str),
        Some("false")
    );
}

/// Rule: the EXI decode tier compares published events with retained venue facts and the public matrix.
/// Owner: the Kraken, Gate, KuCoin, and Coinbase venue adapters.
/// Interface: `VenueFrameDecoder` and `PublicVenue::decode_catalog` through the public registry.
/// Inputs: each venue's retained Spot and Futures capture, read by the suite's evidence and fact readers.
/// Must observe: both connection passes have no findings, stated families are declared, and every family has a real violating control.
/// Proof limit: retained public data only; no private account or live venue behavior.
#[cfg(feature = "corpora")]
#[test]
fn retained_captures_decode_through_the_public_venue_api() {
    let mut captures = Vec::with_capacity(CAPTURES.len());
    for case in CAPTURES {
        let corpus = read_capture(case);
        assert_eq!(
            corpus.venue, case.venue,
            "{} manifest venue changed",
            case.directory
        );
        assert_eq!(
            corpus.market, case.market,
            "{} manifest market changed",
            case.directory
        );
        assert_eq!(
            corpus.symbols.as_slice(),
            [case.canonical],
            "{} manifest symbol changed",
            case.directory
        );

        let adapter = venue_registry::venue(case.venue)
            .unwrap_or_else(|| panic!("{} has no public venue adapter", case.directory));
        assert_eq!(
            adapter.declaration().venue,
            case.venue,
            "{} registry declaration changed venue",
            case.directory
        );
        let market_declaration = adapter
            .declaration()
            .market(case.market)
            .unwrap_or_else(|| panic!("{} venue declaration omitted its market", case.directory));
        assert!(
            market_declaration.public,
            "{} venue guide declares public market data",
            case.directory
        );
        assert_eq!(
            market_declaration
                .operations
                .contains(&v1::ExecutionOperation::PlaceOrder),
            !(case.venue == v1::ExiVenue::Kucoin && case.market == v1::MarketType::Futures),
            "{} execution declaration disagrees with the venue guide",
            case.directory,
        );
        let replay = replay::replay(&corpus).unwrap_or_else(|error| {
            panic!("{} retained frames did not replay: {error}", case.directory)
        });
        let catalog = replay
            .catalog
            .as_ref()
            .expect("versioned venue capture retains its catalog")
            .as_ref()
            .unwrap_or_else(|error| {
                panic!(
                    "{} retained catalog did not decode: {error}",
                    case.directory
                )
            });
        assert_eq!(
            catalog.scope.as_ref().unwrap().venue,
            case.venue as i32,
            "{} catalog scope venue changed",
            case.directory
        );
        assert_eq!(
            catalog.scope.as_ref().unwrap().market_type,
            case.market as i32,
            "{} catalog scope market changed",
            case.directory
        );
        assert!(
            matches!(
                v1::CatalogScopeState::try_from(catalog.state),
                Ok(v1::CatalogScopeState::Ready | v1::CatalogScopeState::Degraded)
            ),
            "{} retained catalog is neither ready nor degraded with usable records",
            case.directory,
        );

        let record = catalog
            .instruments
            .iter()
            .find(|row| {
                row.instrument
                    .as_ref()
                    .is_some_and(|instrument| instrument.venue_symbol == case.canonical)
            })
            .unwrap_or_else(|| {
                panic!(
                    "{} retained catalog omitted {}",
                    case.directory, case.canonical
                )
            });
        let provenance = record
            .provenance
            .as_ref()
            .expect("catalog record retains native provenance");
        assert_eq!(
            provenance.native_symbol, case.native,
            "{} native symbol mapping changed",
            case.directory
        );
        assert!(
            record.filters.as_ref().is_some_and(|filters| filters
                .tick_size
                .as_ref()
                .is_some_and(|tick| !tick.unscaled.is_empty())),
            "{} catalog omitted its price tick",
            case.directory
        );

        let independently_stated =
            facts::for_venue(case.venue).expect("venue has an independent fact reader");
        let expected_families = public_matrix::supported_family_ids(case.venue, case.market)
            .into_iter()
            .collect::<BTreeSet<_>>();
        assert!(
            !expected_families.is_empty(),
            "{} contract matrix declares no public families",
            case.directory
        );
        for family in &record.supported_families {
            assert!(
                expected_families.contains(family),
                "{} catalog advertises a family outside the public matrix: {:?}",
                case.directory,
                v1::EventFamily::try_from(*family).ok()
            );
        }

        let recorded = rules::judge(&corpus, &replay, &replay.recorded);
        let fresh = rules::judge(&corpus, &replay, &replay.fresh);
        for judgement in [&recorded, &fresh] {
            if let Some(finding) = judgement.findings.first() {
                panic!(
                    "{} {} finding: {}",
                    case.directory,
                    finding.rule.label(),
                    finding.text
                );
            }
        }

        let mut stated_families = BTreeSet::new();
        for frame in &corpus.frames {
            if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&frame.payload) {
                let frame_facts = independently_stated
                    .frame(case.market, &json)
                    .unwrap_or_else(|error| {
                        panic!("{} independent frame facts failed: {error}", case.directory)
                    });
                for family in frame_facts.families {
                    stated_families.insert(family as i32);
                }
            }
        }
        for family in &stated_families {
            assert!(
                expected_families.contains(family),
                "{} retained frame states a family outside the public matrix: {:?}",
                case.directory,
                v1::EventFamily::try_from(*family).ok()
            );
            assert!(
                record.supported_families.contains(family),
                "{} instrument catalog omits a family stated in its retained frames: {:?}",
                case.directory,
                v1::EventFamily::try_from(*family).ok()
            );
            assert!(
                recorded.family_events.contains_key(family),
                "{} retained venue bytes state {:?}, but the public decoder publishes none",
                case.directory,
                v1::EventFamily::try_from(*family).ok()
            );
        }
        captures.push((corpus, replay, recorded));
    }
    for (mutation, outcome) in selfcheck::run(&captures) {
        match outcome {
            selfcheck::Outcome::Caught { .. } => {}
            selfcheck::Outcome::Missed { corpus } => panic!(
                "{} control was not caught for {}",
                corpus,
                mutation.rule.label()
            ),
            selfcheck::Outcome::NoSubject => println!(
                "not judged: no retained venue-B subject for {}",
                mutation.rule.label()
            ),
        }
    }
}

/// Rule: Coinbase Spot BBO and raw depth use one native level2 topic, while
/// ticker statistics keep their ticker topic.
/// Owner: Coinbase public topic mapping.
/// Interface: retained Coinbase Spot demand through `PublicVenue::topic`.
/// Inputs: the capture's BBO, depth-delta, depth-snapshot and ticker-stat feeds.
/// Must observe: BBO and both depth families resolve to one `level2` topic;
/// ticker statistics resolve to `ticker`.
/// Proof limit: physical topic identity only; acknowledgement and data
/// establishment are judged by the shared acquisition path.
#[cfg(feature = "corpora")]
#[test]
fn coinbase_spot_bbo_and_depth_share_level2_topic() {
    let corpus = coinbase_spot_corpus();
    let adapter =
        venue_registry::venue(v1::ExiVenue::Coinbase).expect("Coinbase adapter is registered");
    let demand = corpus
        .recorded_demand
        .as_ref()
        .expect("Coinbase Spot capture records demand");
    let topic = |family| {
        let feed = demand
            .iter()
            .find(|feed| feed.family == family as i32)
            .unwrap_or_else(|| panic!("Coinbase Spot capture has no {family:?} feed"));
        let admission = validate_public_feed_parameters(feed)
            .unwrap_or_else(|error| panic!("Coinbase Spot {family:?} feed is invalid: {error:?}"));
        adapter
            .topic(&admission, feed)
            .unwrap_or_else(|error| panic!("Coinbase Spot {family:?} has no topic: {error}"))
    };
    let bbo = topic(v1::EventFamily::Bbo);
    let delta = topic(v1::EventFamily::DepthDelta);
    let snapshot = topic(v1::EventFamily::DepthSnapshot);
    let statistics = topic(v1::EventFamily::TickerStats);
    assert_eq!(bbo.subscription_id(), "level2:ETH-USD");
    assert_eq!(bbo, delta);
    assert_eq!(bbo, snapshot);
    assert_eq!(statistics.subscription_id(), "ticker:ETH-USD");
    assert_ne!(bbo, statistics);
}

/// Rule: Coinbase Spot BBO follows every change to the level2 top and a new
/// snapshot republishes the top.
/// Owner: Coinbase Spot public decoder.
/// Interface: retained level2 snapshot followed by planted level replacements.
/// Inputs: the capture's ETH-USD level2 snapshot; a deeper size change, best
/// size change and best-level removal using Coinbase's update shape.
/// Must observe: no BBO for the deeper change, one BBO for each top change,
/// the next bid after removal, both sides on every BBO, and the frame's venue
/// time on the BBO.
/// Proof limit: one retained product and a planted continuation of its book.
#[cfg(feature = "corpora")]
#[test]
fn coinbase_spot_bbo_follows_level2_top_changes() {
    let corpus = coinbase_spot_corpus();
    let (snapshot_frame, mut snapshot_json) = corpus
        .frames
        .iter()
        .find_map(|frame| {
            let json: serde_json::Value = serde_json::from_slice(&frame.payload).ok()?;
            (json["channel"] == "l2_data"
                && json["events"]
                    .as_array()?
                    .iter()
                    .any(|event| event["type"] == "snapshot" && event["product_id"] == "ETH-USD"))
            .then_some((frame, json))
        })
        .expect("retained Coinbase Spot capture has an ETH-USD level2 snapshot");
    assert!(
        facts::for_venue(v1::ExiVenue::Coinbase)
            .expect("suite has Coinbase facts")
            .binary_subject(v1::MarketType::Spot, &snapshot_json)
            .expect("retained Coinbase level2 frame has a binary-tier subject"),
        "binary tier must replay level2 frames for Coinbase Spot BBO"
    );
    let retained_event = snapshot_json["events"]
        .as_array()
        .expect("Coinbase level2 envelope has events")
        .iter()
        .find(|event| event["type"] == "snapshot" && event["product_id"] == "ETH-USD")
        .expect("Coinbase level2 envelope has the retained snapshot");
    let mut bids = retained_event["updates"]
        .as_array()
        .expect("Coinbase level2 snapshot has updates")
        .iter()
        .filter(|update| update["side"] == "bid")
        .map(|update| {
            (
                update["price_level"]
                    .as_str()
                    .expect("Coinbase bid has a price")
                    .to_owned(),
                update["new_quantity"]
                    .as_str()
                    .expect("Coinbase bid has a quantity")
                    .to_owned(),
            )
        })
        .collect::<Vec<_>>();
    let mut asks = retained_event["updates"]
        .as_array()
        .expect("Coinbase level2 snapshot has updates")
        .iter()
        .filter(|update| update["side"] == "offer")
        .map(|update| {
            (
                update["price_level"]
                    .as_str()
                    .expect("Coinbase ask has a price")
                    .to_owned(),
                update["new_quantity"]
                    .as_str()
                    .expect("Coinbase ask has a quantity")
                    .to_owned(),
            )
        })
        .collect::<Vec<_>>();
    let compare = |left: &(String, String), right: &(String, String)| {
        decimal::Decimal::parse(&left.0)
            .expect("retained price is decimal")
            .compare(&decimal::Decimal::parse(&right.0).expect("retained price is decimal"))
            .expect("retained prices compare")
    };
    bids.sort_by(|left, right| compare(right, left));
    asks.sort_by(compare);
    assert!(
        bids.len() > 2 && !asks.is_empty(),
        "retained Coinbase snapshot must have both sides and a deeper bid"
    );
    let best_bid = bids[0].clone();
    let next_bid = bids[1].clone();
    let deep_bid = bids
        .last()
        .expect("retained snapshot has a deep bid")
        .clone();
    let best_ask = asks[0].clone();

    let mut decoder = venue_registry::venue(v1::ExiVenue::Coinbase)
        .expect("Coinbase adapter is registered")
        .decoder(v1::MarketType::Spot);
    let initial = decode_coinbase_spot_frame(
        decoder.as_mut(),
        snapshot_frame.connection.1,
        &snapshot_frame.receive,
        &snapshot_frame.payload,
    );
    let (_, initial_bbo) = only_bbo(&initial);
    assert_eq!(
        (
            decimal_text(initial_bbo.bid_price.as_ref().expect("BBO has a bid")),
            decimal_text(initial_bbo.ask_price.as_ref().expect("BBO has an ask")),
        ),
        (best_bid.0.clone(), best_ask.0.clone())
    );

    snapshot_json["sequence_num"] = serde_json::json!(90_001);
    snapshot_json["timestamp"] = serde_json::json!("2026-10-08T06:02:00Z");
    let reset_payload = serde_json::to_vec(&snapshot_json).expect("reset snapshot encodes");
    let reset = decode_coinbase_spot_frame(
        decoder.as_mut(),
        snapshot_frame.connection.1,
        &snapshot_frame.receive,
        &reset_payload,
    );
    let (reset_event, _) = only_bbo(&reset);
    assert_eq!(
        reset_event.source_timestamps,
        [v1::Timestamp {
            epoch_value: 1_791_439_320_000_000_000,
            unit: v1::TimeUnit::Nanoseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        }]
    );

    let update = |sequence: u64, timestamp: &str, price: &str, quantity: &str| {
        serde_json::to_vec(&serde_json::json!({
            "channel": "l2_data",
            "sequence_num": sequence,
            "timestamp": timestamp,
            "events": [{
                "type": "update",
                "product_id": "ETH-USD",
                "updates": [{
                    "side": "bid",
                    "event_time": "2026-10-08T06:01:59.123456Z",
                    "price_level": price,
                    "new_quantity": quantity,
                }],
            }],
        }))
        .expect("Coinbase planted update encodes")
    };
    let deeper = decode_coinbase_spot_frame(
        decoder.as_mut(),
        snapshot_frame.connection.1,
        &snapshot_frame.receive,
        &update(90_002, "2026-10-08T06:02:01Z", &deep_bid.0, "999.12345678"),
    );
    assert!(deeper.iter().all(|event| {
        !matches!(
            event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref()),
            Some(v1::normalized_event_payload::Payload::Bbo(_))
        )
    }));
    assert!(deeper.iter().any(|event| {
        matches!(
            event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref()),
            Some(v1::normalized_event_payload::Payload::DepthDelta(_))
        )
    }));

    let size = decode_coinbase_spot_frame(
        decoder.as_mut(),
        snapshot_frame.connection.1,
        &snapshot_frame.receive,
        &update(90_003, "2026-10-08T06:02:02Z", &best_bid.0, "999.12345678"),
    );
    let (size_event, size_bbo) = only_bbo(&size);
    assert_eq!(
        decimal_text(size_bbo.bid_quantity.as_ref().expect("BBO has bid size")),
        "999.12345678"
    );
    assert_eq!(
        size_event.source_timestamps[0].epoch_value,
        1_791_439_322_000_000_000
    );

    let removal = decode_coinbase_spot_frame(
        decoder.as_mut(),
        snapshot_frame.connection.1,
        &snapshot_frame.receive,
        &update(90_004, "2026-10-08T06:02:03Z", &best_bid.0, "0"),
    );
    let (removal_event, removal_bbo) = only_bbo(&removal);
    assert_eq!(
        (
            decimal_text(removal_bbo.bid_price.as_ref().expect("BBO has a bid")),
            decimal_text(removal_bbo.bid_quantity.as_ref().expect("BBO has bid size"),),
            decimal_text(removal_bbo.ask_price.as_ref().expect("BBO has an ask")),
            decimal_text(removal_bbo.ask_quantity.as_ref().expect("BBO has ask size"),),
        ),
        (next_bid.0, next_bid.1, best_ask.0, best_ask.1)
    );
    assert_eq!(
        removal_event.source_timestamps[0].epoch_value,
        1_791_439_323_000_000_000
    );
}

/// Rule: Coinbase Spot ticker publishes statistics but never BBO.
/// Owner: Coinbase Spot public decoder.
/// Interface: a retained ticker frame through `VenueFrameDecoder`.
/// Inputs: one retained ticker row that states statistics and all four former
/// best-bid/ask fields.
/// Must observe: at least one ticker-stat event and no BBO event.
/// Proof limit: one retained Coinbase Spot ticker frame.
#[cfg(feature = "corpora")]
#[test]
fn coinbase_spot_ticker_publishes_statistics_without_bbo() {
    let corpus = coinbase_spot_corpus();
    let ticker_frame = corpus
        .frames
        .iter()
        .find(|frame| {
            let Ok(json) = serde_json::from_slice::<serde_json::Value>(&frame.payload) else {
                return false;
            };
            json["channel"] == "ticker"
                && json["events"].as_array().is_some_and(|events| {
                    events.iter().any(|event| {
                        event["tickers"].as_array().is_some_and(|tickers| {
                            tickers.iter().any(|ticker| {
                                [
                                    "best_bid",
                                    "best_bid_quantity",
                                    "best_ask",
                                    "best_ask_quantity",
                                    "price",
                                ]
                                .iter()
                                .all(|field| ticker.get(*field).is_some())
                            })
                        })
                    })
                })
        })
        .expect("retained Coinbase Spot capture has a complete ticker frame");
    let ticker_json: serde_json::Value =
        serde_json::from_slice(&ticker_frame.payload).expect("retained ticker frame is JSON");
    let ticker_facts = facts::for_venue(v1::ExiVenue::Coinbase)
        .expect("suite has Coinbase facts")
        .frame(v1::MarketType::Spot, &ticker_json)
        .expect("suite reads retained Coinbase ticker facts");
    assert!(ticker_facts
        .families
        .contains(&v1::EventFamily::TickerStats));
    assert!(!ticker_facts.families.contains(&v1::EventFamily::Bbo));
    let mut decoder = venue_registry::venue(v1::ExiVenue::Coinbase)
        .expect("Coinbase adapter is registered")
        .decoder(v1::MarketType::Spot);
    let events = decode_coinbase_spot_frame(
        decoder.as_mut(),
        ticker_frame.connection.1,
        &ticker_frame.receive,
        &ticker_frame.payload,
    );
    assert!(events.iter().any(|event| {
        matches!(
            event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref()),
            Some(v1::normalized_event_payload::Payload::TickerStats(_))
        )
    }));
    assert!(events.iter().all(|event| {
        !matches!(
            event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref()),
            Some(v1::normalized_event_payload::Payload::Bbo(_))
        )
    }));
}

/// Rule: Coinbase's streamed funding rate is the venue's instantaneous `current_funding`.
/// Owner: Coinbase global public decoder.
/// Interface: retained global ticker frames through `VenueFrameDecoder`.
/// Inputs: the retained Coinbase Futures capture, whose tickers state both fields with distinct values.
/// Must observe: every published `rate` equals its frame's `current_funding`, and a published
/// `predicted_rate` equals its frame's `funding_8h`, both read by the suite's own decimal reader.
/// Proof limit: streamed funding only; no settlement time or historical funding.
#[cfg(feature = "corpora")]
#[test]
fn coinbase_funding_keeps_current_and_projected_rates_distinct() {
    let case = &CAPTURES[7];
    let corpus = read_capture(case);
    let replay = replay::replay(&corpus).expect("retained Coinbase Futures capture replays");
    let key = |value: &v1::ExactDecimal| decimal::Decimal::from_contract(value).map(|d| d.key());
    let stated = |value: &serde_json::Value| {
        let text = facts::lexeme(value)?;
        Some(decimal::Decimal::parse(&text)?.key())
    };
    let mut distinct = 0;
    for decoded in &replay.recorded.frames {
        let Ok(events) = &decoded.result else {
            continue;
        };
        for event in events {
            let Some(v1::normalized_event_payload::Payload::FundingRate(funding)) = event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref())
            else {
                continue;
            };
            let payload = &corpus.frames[decoded.frame].payload;
            let json: serde_json::Value =
                serde_json::from_slice(payload).expect("retained Coinbase frame is JSON");
            let data = &json["params"]["data"];
            let current = stated(&data["current_funding"]);
            let projected = stated(&data["funding_8h"]);
            assert_eq!(
                funding.rate.as_ref().and_then(key),
                current,
                "Coinbase funding rate is not the frame's current_funding"
            );
            if let Some(predicted) = &funding.predicted_rate {
                assert_eq!(
                    key(predicted),
                    projected,
                    "Coinbase predicted rate is not the frame's funding_8h"
                );
            }
            distinct += usize::from(current.is_some() && projected != current);
        }
    }
    assert!(
        distinct > 0,
        "retained Coinbase capture has no funding with distinct current and projected values"
    );
}

/// Rule: Coinbase stream candles stay forming because a closed bucket can still be revised.
/// Owner: Coinbase Spot candle decoder.
/// Interface: retained Coinbase Spot rollover capture through the public venue API.
/// Inputs: every ETH-USD candle frame, including revisions to the 04:25 UTC bucket after 04:30.
/// Must observe: every published candle is forming, while that bucket's close and volume change after its close.
/// Proof limit: one public Coinbase product and connection in the retained capture.
#[cfg(feature = "corpora")]
#[test]
fn coinbase_0425_bucket_is_revised_after_close_while_stream_candles_stay_forming() {
    let case = CAPTURES
        .iter()
        .find(|case| case.directory == "coinbase/spot-rollover-20261105")
        .expect("Coinbase rollover capture is registered");
    let observations = coinbase_candle_observations(case);
    const BUCKET_START_MS: i64 = 1_793_852_700_000;
    let bucket_close_ns = i128::from(BUCKET_START_MS + 300_000) * 1_000_000;
    let mut published = 0;
    let mut post_close_values = BTreeSet::new();
    for observation in &observations {
        for (instrument, _, is_final) in &observation.published {
            assert_eq!(instrument, case.canonical);
            assert!(!*is_final, "Coinbase stream published a final candle");
            published += 1;
        }
        for source in &observation.source {
            if source.product == case.native
                && source.start_ms == BUCKET_START_MS
                && observation.timestamp_ns >= bucket_close_ns
            {
                post_close_values.insert((source.close.clone(), source.volume.clone()));
            }
        }
    }
    assert!(published > 0, "rollover capture published no candles");
    assert!(
        post_close_values.contains(&("2420.25".to_owned(), "132.69922601".to_owned())),
        "04:25 bucket lacks its first post-close value: {post_close_values:?}"
    );
    assert!(
        post_close_values.contains(&("2420.39".to_owned(), "134.64288534".to_owned())),
        "04:25 bucket lacks its revised post-close value: {post_close_values:?}"
    );
}

/// Rule: every dated linear USDC future in Coinbase's captured catalog is rejected and absent from served instruments.
/// Owner: Coinbase global catalog decoder.
/// Interface: retained global catalog bytes through `PublicVenue::decode_catalog`.
/// Inputs: the existing Coinbase Futures catalog with 42 dated linear USDC futures.
/// Must observe: one unsupported-market rejection per dated future and no dated future served.
/// Proof limit: this retained catalog response only.
#[cfg(feature = "corpora")]
#[test]
fn coinbase_dated_futures_are_rejected_and_not_served() {
    let case = CAPTURES
        .iter()
        .find(|case| case.directory == "coinbase/futures-20261008")
        .expect("Coinbase Futures capture is registered");
    let corpus = read_capture(case);
    let raw: serde_json::Value =
        serde_json::from_slice(&corpus.catalogs[0]).expect("Coinbase global catalog is JSON");
    let rows = raw["result"]
        .as_array()
        .expect("Coinbase global catalog lists instruments");
    let mut dated_symbols = BTreeSet::new();
    for row in rows {
        if row["kind"] != "future"
            || row["instrument_type"] != "linear"
            || row["quote_currency"] != "USDC"
            || row["settlement_currency"] != "USDC"
            || row["counter_currency"] != "USDC"
            || row["settlement_period"] == "perpetual"
        {
            continue;
        }
        dated_symbols.insert(
            row["instrument_name"]
                .as_str()
                .expect("Coinbase future states its native name")
                .chars()
                .filter(|character| character.is_ascii_alphanumeric())
                .map(|character| character.to_ascii_uppercase())
                .collect::<String>(),
        );
    }
    assert_eq!(
        dated_symbols.len(),
        42,
        "retained Coinbase catalog changed its dated-futures set"
    );

    let snapshot = venue_registry::venue(v1::ExiVenue::Coinbase)
        .expect("Coinbase adapter is registered")
        .decode_catalog(
            v1::MarketType::Futures,
            &corpus
                .catalogs
                .iter()
                .map(Vec::as_slice)
                .collect::<Vec<_>>(),
            corpus
                .catalog_time
                .expect("Coinbase capture records catalog observation time"),
        )
        .expect("retained Coinbase global catalog decodes");
    let rejections = snapshot
        .rejections
        .iter()
        .filter(|rejection| {
            rejection
                .venue_symbol
                .as_ref()
                .is_some_and(|symbol| dated_symbols.contains(symbol))
        })
        .collect::<Vec<_>>();
    let rejected_symbols = rejections
        .iter()
        .filter_map(|rejection| rejection.venue_symbol.as_ref().cloned())
        .collect::<BTreeSet<_>>();
    assert_eq!(rejected_symbols, dated_symbols);
    assert_eq!(
        rejections.len(),
        dated_symbols.len(),
        "a dated future was rejected more than once"
    );
    assert!(rejections.iter().all(|rejection| {
        rejection.reason == v1::CatalogRejectionReason::UnsupportedMarket as i32
    }));
    assert!(snapshot
        .instruments
        .iter()
        .filter_map(|record| record.instrument.as_ref())
        .all(|instrument| !dated_symbols.contains(&instrument.venue_symbol)));
}

/// Rule: a catalog preserves the venue's stated tick, lot, quantity bounds, minimum notional, and contract factor.
/// Owner: the four venue catalog adapters.
/// Interface: `PublicVenue::decode_catalog` and each suite fact reader's raw catalog factor reader.
/// Inputs: the eight retained ETH catalog response sets, including Gate's additional futures catalogs.
/// Must observe: the documented filter values, explicit absent minimum notionals, and exact contract-size agreement.
/// Proof limit: the selected retained instruments; the decode tier supplies the catalog and value controls.
#[cfg(feature = "corpora")]
#[test]
fn catalog_filters_retain_documented_minimums_and_contract_factors() {
    for case in CAPTURES {
        let corpus = read_capture(case);
        let adapter =
            venue_registry::venue(case.venue).expect("venue registry exposes every tested adapter");
        let bodies = corpus
            .catalogs
            .iter()
            .map(Vec::as_slice)
            .collect::<Vec<_>>();
        let observed_at = corpus
            .catalog_time
            .clone()
            .expect("versioned capture records catalog observation time");
        let snapshot = adapter
            .decode_catalog(case.market, &bodies, observed_at)
            .unwrap_or_else(|error| panic!("{} catalog decode failed: {error}", case.directory));
        let record = snapshot
            .instruments
            .iter()
            .find(|row| {
                row.instrument
                    .as_ref()
                    .is_some_and(|instrument| instrument.venue_symbol == case.canonical)
            })
            .unwrap_or_else(|| panic!("{} catalog omitted {}", case.directory, case.canonical));
        let filters = record
            .filters
            .as_ref()
            .expect("captured catalog instrument has filters");

        assert_eq!(
            decimal_text(
                filters
                    .tick_size
                    .as_ref()
                    .expect("captured catalog record has a price tick")
            ),
            case.tick,
            "{} captured catalog price tick changed",
            case.directory
        );
        assert_eq!(
            filters.step_size.as_ref().map(decimal_text).as_deref(),
            case.step,
            "{} captured catalog quantity step changed",
            case.directory
        );
        assert_eq!(
            filters.min_quantity.as_ref().map(decimal_text).as_deref(),
            case.minimum_quantity,
            "{} captured minimum quantity changed",
            case.directory
        );
        assert_eq!(
            filters.max_quantity.as_ref().map(decimal_text).as_deref(),
            case.maximum_quantity,
            "{} captured maximum quantity changed",
            case.directory
        );
        assert_eq!(
            filters.min_notional.as_ref().map(decimal_text).as_deref(),
            case.minimum_notional,
            "{} captured minimum notional changed",
            case.directory
        );
        assert_eq!(
            filters.max_price.as_ref().map(decimal_text).as_deref(),
            case.maximum_price,
            "{} captured maximum price changed",
            case.directory
        );
        assert_eq!(
            filters.price_tick_steps.len(),
            case.price_tick_steps,
            "{} captured price tick ladder changed",
            case.directory
        );
        match (case.venue, case.market) {
            (v1::ExiVenue::Gateio, v1::MarketType::Futures)
            | (v1::ExiVenue::Kraken, v1::MarketType::Futures)
            | (v1::ExiVenue::Coinbase, v1::MarketType::Futures) => {
                assert!(
                    filters.min_notional.is_none(),
                    "{} EXI invented a futures minimum notional",
                    case.directory
                );
            }
            _ => {}
        }
        if case.market == v1::MarketType::Futures && case.venue != v1::ExiVenue::Kraken {
            let independent = facts::for_venue(case.venue)
                .expect("captured venue facts have an independent reader");
            let factors = independent
                .factors(case.market, &bodies)
                .unwrap_or_else(|error| {
                    panic!("{} raw catalog factor read failed: {error}", case.directory)
                });
            let factor = factors
                .iter()
                .find(|factor| factor.canonical_symbol == case.canonical)
                .unwrap_or_else(|| {
                    panic!(
                        "{} independent raw catalog has no contract factor for {}",
                        case.directory, case.canonical
                    )
                });
            assert_eq!(
                factor.native_symbol, case.native,
                "{} contract factor native symbol changed",
                case.directory
            );
            assert!(
                !factor.factors.is_empty(),
                "{} independent raw catalog omitted its contract size",
                case.directory
            );
            let contract_size = record
                .provenance
                .as_ref()
                .and_then(|provenance| provenance.contract_size.as_ref())
                .unwrap_or_else(|| {
                    panic!(
                        "{} decoded catalog omitted its contract size",
                        case.directory
                    )
                });
            let stated = exi_venues::venue::parse_venue_decimal(factor.factors[0].as_bytes())
                .and_then(|value| exi_venues::venue::format_venue_decimal(&value))
                .unwrap_or_else(|error| {
                    panic!(
                        "{} retained contract size cannot be normalized: {error}",
                        case.directory
                    )
                });
            assert_eq!(
                decimal_text(contract_size),
                stated,
                "{} catalog contract size differs from the retained venue response",
                case.directory
            );
            assert_eq!(
                decimal_text(contract_size),
                case.contract_size
                    .expect("futures case states its contract factor"),
                "{} decoded catalog contract size changed",
                case.directory
            );
        }
        if let Some(expected) = case.contract_size {
            let decoded = record
                .provenance
                .as_ref()
                .and_then(|provenance| provenance.contract_size.as_ref())
                .unwrap_or_else(|| {
                    panic!(
                        "{} decoded catalog omitted its contract size",
                        case.directory
                    )
                });
            assert_eq!(
                decimal_text(decoded),
                expected,
                "{} decoded catalog contract size changed",
                case.directory
            );
        }
    }
}

/// Rule: OKX catalogs preserve the documented spot units and states, exclude pre-open rows,
/// and budget position-tier requests at the documented rate.
/// Owner: OKX catalog and position-tier adapters.
/// Interface: `PublicVenue::decode_catalog` and `PublicVenue::risk_tiers`.
/// Inputs: retained OKX Spot and Futures instrument responses; derived Spot rows change one
/// retained row to `post_only` and another live row's base currency to empty.
/// Must observe: the pre-open row is absent without a degraded scope, Spot market maxima are
/// absent, post-only is a trading restriction, and the tier request weighs two units.
/// Proof limit: retained public instrument responses and request construction; no venue request.
#[cfg(feature = "corpora")]
#[test]
fn okx_catalog_and_position_tiers_follow_documented_units_states_and_budget() {
    let adapter = venue_registry::venue(v1::ExiVenue::Okx).expect("OKX adapter is registered");
    let observed_at = v1::Timestamp {
        epoch_value: 1_792_695_025_940,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    };
    let spot_body: &[u8] = &exi_test::corpora::read("okx/spot-20261008/catalogs/000.body");
    let spot = adapter
        .decode_catalog(v1::MarketType::Spot, &[spot_body], observed_at.clone())
        .expect("retained OKX Spot catalog decodes");
    assert_eq!(
        spot.instruments.len(),
        403,
        "retained OKX Spot instrument count changed"
    );
    assert_eq!(
        v1::CatalogScopeState::try_from(spot.state),
        Ok(v1::CatalogScopeState::Ready),
        "retained OKX Spot catalog is degraded by an out-of-scope pre-open row"
    );
    assert!(
        spot.instruments.iter().all(|record| record
            .filters
            .as_ref()
            .is_some_and(|filters| filters.market_max_quantity.is_none())),
        "OKX Spot market maximum was exposed as a base quantity"
    );
    assert!(
        !spot.instruments.iter().any(|record| record
            .instrument
            .as_ref()
            .is_some_and(|instrument| instrument.venue_symbol == "LITEUR")),
        "OKX pre-open LIT-EUR was admitted as an instrument"
    );
    assert!(
        !spot
            .rejections
            .iter()
            .any(|rejection| rejection.venue_symbol.as_deref() == Some("LITEUR")),
        "OKX pre-open LIT-EUR was reported as rejected"
    );

    // Derived from retained live BTC-USDT: remove only its base currency.
    let mut empty_base_json: serde_json::Value =
        serde_json::from_slice(spot_body).expect("retained OKX Spot catalog is JSON");
    let empty_base_row = empty_base_json["data"]
        .as_array_mut()
        .expect("OKX catalog data is an array")
        .iter_mut()
        .find(|row| row["instId"] == "BTC-USDT")
        .expect("retained OKX Spot catalog contains BTC-USDT");
    assert_eq!(empty_base_row["state"], "live");
    empty_base_row["baseCcy"] = serde_json::Value::String(String::new());
    let empty_base_body = serde_json::to_vec(&empty_base_json).expect("derived catalog is JSON");
    let empty_base = adapter
        .decode_catalog(
            v1::MarketType::Spot,
            &[&empty_base_body],
            observed_at.clone(),
        )
        .expect("OKX live empty-base catalog decodes with a rejection");
    assert!(
        !empty_base.instruments.iter().any(|record| record
            .instrument
            .as_ref()
            .is_some_and(|instrument| instrument.venue_symbol == "BTCUSDT")),
        "OKX live empty-base BTC-USDT was admitted as an instrument"
    );
    let empty_base_rejection = empty_base
        .rejections
        .iter()
        .find(|rejection| rejection.venue_symbol.as_deref() == Some("BTCUSDT"))
        .expect("OKX live empty-base BTC-USDT was not reported as rejected");
    assert_eq!(
        empty_base_rejection.reason,
        v1::CatalogRejectionReason::MissingMetadata as i32,
        "OKX live empty-base rejection has the wrong reason"
    );

    let mut post_only_json: serde_json::Value =
        serde_json::from_slice(spot_body).expect("retained OKX Spot catalog is JSON");
    post_only_json["data"]
        .as_array_mut()
        .expect("OKX catalog data is an array")
        .iter_mut()
        .find(|row| row["instId"] == "BTC-USDT")
        .expect("retained OKX Spot catalog contains BTC-USDT")["state"] =
        serde_json::Value::String("post_only".to_owned());
    let post_only_body = serde_json::to_vec(&post_only_json).expect("post-only catalog is JSON");
    let post_only = adapter
        .decode_catalog(
            v1::MarketType::Spot,
            &[&post_only_body],
            observed_at.clone(),
        )
        .expect("OKX post-only catalog decodes");
    let post_only_record = post_only
        .instruments
        .iter()
        .find(|record| {
            record
                .instrument
                .as_ref()
                .is_some_and(|instrument| instrument.venue_symbol == "BTCUSDT")
        })
        .expect("post-only OKX instrument remains in the catalog");
    assert_eq!(
        post_only_record.status,
        Some(v1::InstrumentStatus::Trading as i32),
        "OKX post-only state was reported as halted"
    );
    assert_eq!(
        post_only_record
            .restrictions
            .as_ref()
            .and_then(|restrictions| restrictions.post_only),
        Some(true),
        "OKX post-only restriction was not retained"
    );

    let futures_body: &[u8] = &exi_test::corpora::read("okx/futures-20261008/catalogs/000.body");
    let futures = adapter
        .decode_catalog(v1::MarketType::Futures, &[futures_body], observed_at)
        .expect("retained OKX Futures catalog decodes");
    let instrument = futures
        .instruments
        .iter()
        .find_map(|record| {
            record
                .instrument
                .as_ref()
                .filter(|instrument| instrument.venue_symbol == "BTCUSDT")
                .cloned()
        })
        .expect("retained OKX Futures catalog contains BTCUSDT");
    let risk = adapter
        .risk_tiers(v1::MarketType::Futures)
        .expect("OKX Futures risk tiers are declared");
    let mut url = Url::parse("https://www.okx.com").expect("OKX origin parses");
    assert_eq!(
        risk.request(&mut url, &instrument)
            .expect("OKX tier request builds"),
        2,
        "OKX position-tier request is undercharged"
    );
    assert_eq!(url.path(), "/api/v5/public/position-tiers");
    assert_eq!(
        url.query(),
        Some("instType=SWAP&tdMode=isolated&instFamily=BTC-USDT")
    );
}

/// Rule: MEXC spot keeps quantity precision separate from minimum order quantity.
/// Owner: MEXC spot catalog decoder.
/// Interface: `PublicVenue::decode_catalog`.
/// Inputs: the retained MEXC spot exchange-information response, read by the suite's own reader.
/// Must observe: for every decoded symbol without a `LOT_SIZE` filter, the step is one unit at
/// `baseAssetPrecision` places and the minimum is `baseSizePrecision`, MEXC's documented
/// "min order quantity".
/// Proof limit: spot catalog quantities only; no order admission or futures contracts.
#[cfg(feature = "corpora")]
#[test]
fn mexc_spot_separates_quantity_step_from_minimum() {
    let corpus = evidence::read(&exi_test::corpora::root().join("mexc/spot-20261008"))
        .expect("retained MEXC spot capture reads");
    let bodies = corpus
        .catalogs
        .iter()
        .map(Vec::as_slice)
        .collect::<Vec<_>>();
    let snapshot = venue_registry::venue(v1::ExiVenue::Mexc)
        .expect("MEXC adapter is registered")
        .decode_catalog(
            v1::MarketType::Spot,
            &bodies,
            corpus
                .catalog_time
                .expect("MEXC capture records catalog observation time"),
        )
        .expect("retained MEXC spot catalog decodes");
    let decoded: BTreeMap<&str, &v1::InstrumentTradingFilters> = snapshot
        .instruments
        .iter()
        .filter_map(|record| {
            let symbol = record.provenance.as_ref()?.native_symbol.as_str();
            Some((symbol, record.filters.as_ref()?))
        })
        .collect();
    let key = |value: Option<&v1::ExactDecimal>| {
        value
            .and_then(decimal::Decimal::from_contract)
            .map(|d| d.key())
    };
    let raw: serde_json::Value =
        serde_json::from_slice(&corpus.catalogs[0]).expect("retained MEXC catalog is JSON");
    let mut distinct = 0;
    for row in raw["symbols"]
        .as_array()
        .expect("MEXC catalog lists symbols")
    {
        let lot = row["filters"]
            .as_array()
            .is_some_and(|filters| filters.iter().any(|f| f["filterType"] == "LOT_SIZE"));
        let symbol = row["symbol"].as_str().expect("MEXC symbol is text");
        let Some(filters) = decoded.get(symbol).filter(|_| !lot) else {
            continue;
        };
        let places = row["baseAssetPrecision"]
            .as_u64()
            .expect("MEXC states baseAssetPrecision");
        let step = decimal::Decimal::parse(&format!("1e-{places}")).map(|d| d.key());
        let minimum = facts::lexeme(&row["baseSizePrecision"])
            .and_then(|text| decimal::Decimal::parse(&text))
            .map(|d| d.key());
        assert_eq!(
            key(filters.step_size.as_ref()),
            step,
            "{symbol} step is not baseAssetPrecision"
        );
        assert_eq!(
            key(filters.min_quantity.as_ref()),
            minimum,
            "{symbol} minimum is not baseSizePrecision"
        );
        distinct += usize::from(step != minimum);
    }
    assert!(
        distinct > 0,
        "retained MEXC catalog has no symbol whose step and minimum differ"
    );
}

/// Rule: MEXC spot catalog status follows exchange information, and its EXI charge fits one
/// MEXC budget window.
/// Owner: MEXC spot catalog decoder and declaration.
/// Interface: `PublicVenue::decode_catalog` and `VenueDeclaration`.
/// Inputs: the retained full exchange-information response, including a paused symbol.
/// Must observe: online, paused and offline map to trading, halted and delisted, and the
/// catalog page costs 10 of EXI's 20 units per 2 seconds.
/// Source: https://www.mexc.com/api-docs/spot-v3/market-data-endpoints/exchange-information
/// Source: https://mexcdevelop.github.io/apidocs/spot_v3_en/#limits
/// Proof limit: catalog decoding and declared scheduling cost; no venue quota consumption.
#[cfg(feature = "corpora")]
#[test]
fn mexc_spot_catalog_keeps_documented_statuses_and_budgeted_weight() {
    let body: &[u8] = &exi_test::corpora::read("rest/mexc-spot-20261012/catalogs/0000.body");
    let adapter = venue_registry::venue(v1::ExiVenue::Mexc).expect("MEXC adapter is registered");
    let decode = |body: &[u8]| {
        adapter
            .decode_catalog(
                v1::MarketType::Spot,
                &[body],
                v1::Timestamp {
                    epoch_value: 1_791_817_760_000,
                    unit: v1::TimeUnit::Milliseconds as i32,
                    kind: v1::TimestampKind::Receive as i32,
                },
            )
            .expect("retained MEXC spot catalog decodes")
    };
    let status = |snapshot: &v1::CatalogSnapshot, symbol: &str| {
        snapshot
            .instruments
            .iter()
            .find(|record| {
                record
                    .instrument
                    .as_ref()
                    .is_some_and(|instrument| instrument.venue_symbol == symbol)
            })
            .unwrap_or_else(|| panic!("MEXC catalog omitted {symbol}"))
            .status
    };
    let mut raw: serde_json::Value =
        serde_json::from_slice(body).expect("retained MEXC spot catalog is JSON");
    let rows = raw["symbols"]
        .as_array_mut()
        .expect("MEXC spot catalog lists symbols");
    let online = rows
        .iter()
        .find(|row| row["status"] == "1" && row["isSpotTradingAllowed"] == true)
        .and_then(|row| row["symbol"].as_str())
        .expect("retained MEXC spot catalog has an online symbol")
        .to_owned();
    let paused = rows
        .iter_mut()
        .find(|row| row["status"] == "2")
        .expect("retained MEXC spot catalog has a paused symbol");
    let paused_symbol = paused["symbol"]
        .as_str()
        .expect("paused MEXC symbol is text")
        .to_owned();
    let snapshot = decode(body);
    assert_eq!(
        status(&snapshot, &online),
        Some(v1::InstrumentStatus::Trading as i32)
    );
    assert_eq!(
        status(&snapshot, &paused_symbol),
        Some(v1::InstrumentStatus::Halted as i32)
    );

    paused["status"] = serde_json::Value::String("3".to_owned());
    let offline = serde_json::to_vec(&raw).expect("offline MEXC catalog encodes");
    assert_eq!(
        status(&decode(&offline), &paused_symbol),
        Some(v1::InstrumentStatus::Delisted as i32)
    );
    assert_eq!(
        adapter
            .declaration()
            .market(v1::MarketType::Spot)
            .expect("MEXC declares its spot market")
            .catalog_weight,
        10
    );
}

/// Rule: MEXC futures keeps separate limit and market maxima and native rejection symbols.
/// Owner: MEXC futures catalog decoder.
/// Interface: `PublicVenue::decode_catalog`.
/// Inputs: the retained full contract-information response.
/// Must observe: `limitMaxVol` supplies the limit maximum, `maxVol` supplies the market
/// maximum, both convert by `contractSize`, and a rejected row names its native symbol
/// without inventing a canonical identity.
/// Source: https://www.mexc.com/api-docs/futures/market-endpoints/get-contract-info
/// Proof limit: catalog filters and rejection identity; no order placement.
#[cfg(feature = "corpora")]
#[test]
fn mexc_futures_catalog_keeps_distinct_maxima_and_native_rejections() {
    let body: &[u8] = &exi_test::corpora::read("rest/mexc-futures-20261012/catalogs/0000.body");
    let snapshot = venue_registry::venue(v1::ExiVenue::Mexc)
        .expect("MEXC adapter is registered")
        .decode_catalog(
            v1::MarketType::Futures,
            &[body],
            v1::Timestamp {
                epoch_value: 1_791_817_760_000,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
        )
        .expect("retained MEXC futures catalog decodes");
    let raw: serde_json::Value =
        serde_json::from_slice(body).expect("retained MEXC futures catalog is JSON");
    let mut distinct = 0;
    for row in raw["data"]
        .as_array()
        .expect("MEXC futures catalog lists contracts")
    {
        if row["limitMaxVol"] == row["maxVol"] {
            continue;
        }
        let native = row["symbol"].as_str().expect("MEXC futures symbol is text");
        let record = snapshot
            .instruments
            .iter()
            .find(|record| {
                record
                    .provenance
                    .as_ref()
                    .is_some_and(|provenance| provenance.native_symbol == native)
            })
            .unwrap_or_else(|| panic!("MEXC catalog omitted {native}"));
        let filters = record
            .filters
            .as_ref()
            .expect("MEXC futures record carries filters");
        let contract_size = facts::lexeme(&row["contractSize"])
            .and_then(|value| decimal::Decimal::parse(&value))
            .expect("MEXC states a decimal contract size");
        let stated = |field: &str| {
            facts::lexeme(&row[field])
                .and_then(|value| decimal::Decimal::parse(&value))
                .and_then(|value| value.multiply(contract_size))
                .expect("MEXC states a convertible order maximum")
                .key()
        };
        assert_eq!(
            filters
                .max_quantity
                .as_ref()
                .and_then(decimal::Decimal::from_contract)
                .expect("MEXC limit maximum is present")
                .key(),
            stated("limitMaxVol"),
            "{native} limit maximum did not come from limitMaxVol"
        );
        assert_eq!(
            filters
                .market_max_quantity
                .as_ref()
                .and_then(decimal::Decimal::from_contract)
                .expect("MEXC market maximum is present")
                .key(),
            stated("maxVol"),
            "{native} market maximum did not come from maxVol"
        );
        distinct += 1;
    }
    assert_eq!(distinct, 2, "retained MEXC maxima witness changed");
    let ada_rejection = snapshot
        .rejections
        .iter()
        .find(|rejection| {
            rejection
                .problem
                .as_ref()
                .is_some_and(|problem| problem.detail.starts_with("MEXC instrument ADA_USDC:"))
        })
        .expect("MEXC rejection names the retained ADA_USDC symbol");
    assert_eq!(ada_rejection.venue_symbol, None);
}

/// Rule: a MEXC futures FundingRate feed has the same observations whether a
/// ticker-backed feed also demands `sub.ticker` or not.
/// Owner: the MEXC futures frame decoder and subscription mapping.
/// Interface: retained capture replay through the public venue decoder.
/// Inputs: MEXC's completed ETH_USDT futures capture, with both `sub.ticker`
/// and `sub.funding.rate` demands recorded.
/// Must observe: adding the MarkPrice demand adds no FundingRate observations.
/// Proof limit: this retained capture and these two subscription demands.
#[cfg(feature = "corpora")]
#[test]
fn mexc_funding_events_do_not_depend_on_ticker_demand() {
    use exi_contract::validate_public_feed_parameters;
    use exi_venues::venue::public_seam::PublicVenue;
    use exi_venues::venue::RawVenueFrame;

    let corpus = evidence::read(&exi_test::corpora::root().join("mexc/futures-20261008"))
        .expect("retained MEXC futures capture reads");
    let catalog_time = corpus
        .catalog_time
        .clone()
        .expect("MEXC capture records catalog observation time");
    venue_registry::mexc::decode_catalog(
        v1::MarketType::Futures,
        &corpus.catalogs[0],
        catalog_time,
    )
    .expect("retained MEXC futures catalog decodes");

    let demand = corpus
        .recorded_demand
        .as_ref()
        .expect("MEXC capture records its feed demand");
    let feed_topic = |family| {
        let feed = demand
            .iter()
            .find(|feed| feed.family == family as i32)
            .unwrap_or_else(|| panic!("capture has no {family:?} feed"));
        let admission = validate_public_feed_parameters(feed)
            .unwrap_or_else(|error| panic!("captured {family:?} feed is not admitted: {error:?}"));
        venue_registry::mexc::topic_for_admission(&admission)
            .unwrap_or_else(|error| panic!("captured {family:?} feed has no MEXC topic: {error}"))
            .subscription_id()
    };
    let funding_topic = feed_topic(v1::EventFamily::FundingRate);
    let ticker_topic = feed_topic(v1::EventFamily::MarkPrice);
    assert_eq!(funding_topic, "sub.funding.rate@ETH_USDT");
    assert_eq!(ticker_topic, "sub.ticker@ETH_USDT");

    let funding_events = |topics: &[String]| {
        let mut decoder = venue_registry::mexc::VENUE.decoder(v1::MarketType::Futures);
        let mut events = Vec::new();
        for frame in &corpus.frames {
            let envelope: serde_json::Value =
                serde_json::from_slice(&frame.payload).expect("retained MEXC frame is JSON");
            let topic = match envelope["channel"].as_str() {
                Some("push.funding.rate") => Some("sub.funding.rate"),
                Some("push.ticker") => Some("sub.ticker"),
                _ => None,
            };
            let Some(topic) = topic else {
                continue;
            };
            let symbol = envelope["symbol"]
                .as_str()
                .expect("retained MEXC public frame names its symbol");
            if !topics.contains(&format!("{topic}@{symbol}")) {
                continue;
            }
            let raw = RawVenueFrame::new(
                v1::ExiVenue::Mexc,
                v1::MarketType::Futures,
                frame.connection.1,
                &frame.receive,
                &frame.payload,
            )
            .expect("retained MEXC frame satisfies the raw-frame contract");
            for event in decoder
                .decode(raw)
                .expect("retained MEXC futures frame decodes")
            {
                let event = event.into_contract();
                if event
                    .feed_key
                    .as_ref()
                    .is_some_and(|feed| feed.family == v1::EventFamily::FundingRate as i32)
                {
                    events.push(event);
                }
            }
        }
        events
    };

    let without_ticker = funding_events(std::slice::from_ref(&funding_topic));
    let with_ticker = funding_events(&[funding_topic.clone(), ticker_topic]);
    assert!(
        !without_ticker.is_empty(),
        "capture has no funding-channel event"
    );
    assert_eq!(with_ticker, without_ticker);
}

/// Rule: MEXC futures contract states retain the venue's documented lifecycle.
/// Owner: MEXC futures catalog decoder.
/// Interface: `PublicVenue::decode_catalog` over the retained contract-detail response.
/// Inputs: the retained MEXC futures catalog, with one retained row's documented state varied;
/// state 0 is judged with both retained `apiAllowed` values.
/// Must observe: trading, halted and delisted map to their documented EXI statuses, while an
/// undocumented state remains a catalog rejection.
/// Proof limit: MEXC futures catalog status classification only.
#[cfg(feature = "corpora")]
#[test]
fn mexc_futures_catalog_maps_documented_states() {
    let corpus = evidence::read(&exi_test::corpora::root().join("mexc/futures-20261008"))
        .expect("retained MEXC futures capture reads");
    let raw: serde_json::Value =
        serde_json::from_slice(&corpus.catalogs[0]).expect("retained MEXC catalog is JSON");
    let rows = raw["data"]
        .as_array()
        .expect("MEXC futures catalog lists contracts");
    let retained_row = |api_allowed| {
        rows.iter()
            .find(|row| {
                row["state"].as_i64() == Some(0) && row["apiAllowed"].as_bool() == Some(api_allowed)
            })
            .cloned()
            .unwrap_or_else(|| {
                panic!("retained MEXC catalog has no state-0 apiAllowed={api_allowed} row")
            })
    };
    let trading_row = retained_row(true);
    let api_halted_row = retained_row(false);
    let cases = [
        (trading_row.clone(), 0, v1::InstrumentStatus::Trading),
        (api_halted_row, 0, v1::InstrumentStatus::Halted),
        (trading_row.clone(), 1, v1::InstrumentStatus::Halted),
        (trading_row.clone(), 2, v1::InstrumentStatus::Delisted),
        (trading_row.clone(), 3, v1::InstrumentStatus::Delisted),
        (trading_row.clone(), 4, v1::InstrumentStatus::Halted),
    ];
    let adapter = venue_registry::venue(v1::ExiVenue::Mexc).expect("MEXC adapter is registered");
    let observed_at = corpus
        .catalog_time
        .expect("MEXC capture records catalog observation time");
    for (row, state, expected) in cases {
        let native_symbol = row["symbol"]
            .as_str()
            .expect("MEXC contract symbol is text")
            .to_owned();
        let canonical_symbol = native_symbol.replace('_', "");
        let mut body = raw.clone();
        body["data"]
            .as_array_mut()
            .expect("MEXC futures catalog lists contracts")
            .iter_mut()
            .find(|candidate| candidate["symbol"].as_str() == Some(native_symbol.as_str()))
            .expect("selected retained MEXC contract remains in the catalog")["state"] =
            serde_json::json!(state);
        let body = serde_json::to_vec(&body).expect("mutated MEXC catalog serializes");
        let bodies = [body.as_slice()];
        let snapshot = adapter
            .decode_catalog(v1::MarketType::Futures, &bodies, observed_at.clone())
            .unwrap_or_else(|error| panic!("MEXC state {state} catalog does not decode: {error}"));
        let record = snapshot
            .instruments
            .iter()
            .find(|record| {
                record
                    .instrument
                    .as_ref()
                    .is_some_and(|instrument| instrument.venue_symbol == canonical_symbol)
            })
            .unwrap_or_else(|| panic!("MEXC state {state} omitted {canonical_symbol}"));
        assert_eq!(
            record.status,
            Some(expected as i32),
            "MEXC state {state} mapped incorrectly"
        );
    }

    let native_symbol = trading_row["symbol"]
        .as_str()
        .expect("MEXC contract symbol is text")
        .to_owned();
    let canonical_symbol = native_symbol.replace('_', "");
    let mut body = raw;
    body["data"]
        .as_array_mut()
        .expect("MEXC futures catalog lists contracts")
        .iter_mut()
        .find(|candidate| candidate["symbol"].as_str() == Some(native_symbol.as_str()))
        .expect("selected retained MEXC contract remains in the catalog")["state"] =
        serde_json::json!(9);
    let body = serde_json::to_vec(&body).expect("mutated MEXC catalog serializes");
    let bodies = [body.as_slice()];
    let snapshot = adapter
        .decode_catalog(v1::MarketType::Futures, &bodies, observed_at)
        .expect("an unknown MEXC state is recorded as a catalog rejection");
    assert!(!snapshot.instruments.iter().any(|record| {
        record
            .instrument
            .as_ref()
            .is_some_and(|instrument| instrument.venue_symbol == canonical_symbol)
    }));
    let rejection = snapshot
        .rejections
        .iter()
        .find(|rejection| rejection.venue_symbol.as_deref() == Some(canonical_symbol.as_str()))
        .expect("unknown MEXC state is named in the catalog rejection");
    assert_eq!(
        rejection.reason,
        v1::CatalogRejectionReason::InvalidIdentity as i32
    );
}

/// Rule: Kraken futures catalog facts keep the contract kind, settlement asset,
/// expiry and suspension state, while a position limit is not an order filter.
/// Owner: the Kraken catalog adapter.
/// Interface: `PublicVenue::decode_catalog` through the public registry.
/// Inputs: Kraken's retained futures instrument response, including linear,
/// inverse and dated contracts; the suspension assertion changes one retained
/// instrument's own `suspended` field in memory.
/// Must observe: native type, documented settlement side, source expiry,
/// halted suspension and an absent maximum-order quantity.
/// Proof limit: the retained instrument response and its stated fields.
#[cfg(feature = "corpora")]
#[test]
fn kraken_futures_catalog_keeps_contract_facts_and_drops_position_limit() {
    let body = std::fs::read(
        exi_test::corpora::root().join("history/kraken-futures-catalog-20261022/instruments.body"),
    )
    .expect("retained Kraken futures instrument response is readable");
    let adapter = venue_registry::venue(v1::ExiVenue::Kraken)
        .expect("venue registry exposes the Kraken adapter");
    let decode = |body: &[u8]| {
        adapter
            .decode_catalog(
                v1::MarketType::Futures,
                &[body],
                v1::Timestamp {
                    epoch_value: 1_792_695_025_940,
                    unit: v1::TimeUnit::Milliseconds as i32,
                    kind: v1::TimestampKind::Receive as i32,
                },
            )
            .expect("retained Kraken futures catalog decodes")
    };
    let snapshot = decode(&body);
    let record = |symbol: &str| {
        snapshot
            .instruments
            .iter()
            .find(|row| {
                row.instrument
                    .as_ref()
                    .is_some_and(|instrument| instrument.venue_symbol == symbol)
            })
            .unwrap_or_else(|| panic!("retained Kraken catalog omitted {symbol}"))
    };

    let linear = record("PFETHUSD");
    let linear_provenance = linear
        .provenance
        .as_ref()
        .expect("Kraken linear contract keeps native provenance");
    assert_eq!(
        linear_provenance.instrument_type.as_deref(),
        Some("flexible_futures"),
        "Kraken linear contract type changed"
    );
    assert_eq!(
        linear_provenance.settlement_asset.as_deref(),
        Some("USD"),
        "Kraken linear contract did not settle in its quote asset"
    );
    assert!(
        linear
            .filters
            .as_ref()
            .is_some_and(|filters| filters.max_quantity.is_none()),
        "Kraken maxPositionSize became an order-quantity filter"
    );

    let inverse = record("FIETHUSD261225");
    let inverse_provenance = inverse
        .provenance
        .as_ref()
        .expect("Kraken inverse contract keeps native provenance");
    assert_eq!(
        inverse_provenance.instrument_type.as_deref(),
        Some("futures_inverse"),
        "Kraken inverse contract type changed"
    );
    assert_eq!(
        inverse_provenance.settlement_asset.as_deref(),
        Some("ETH"),
        "Kraken inverse contract did not settle in its base asset"
    );
    let expiry = inverse_provenance
        .expiry_time
        .as_ref()
        .expect("Kraken dated contract keeps lastTradingTime");
    assert_eq!(expiry.epoch_value, 1_798_214_400_000);
    assert_eq!(expiry.unit, v1::TimeUnit::Milliseconds as i32);
    assert_eq!(expiry.kind, v1::TimestampKind::SourceEvent as i32);

    let mut suspended_body: serde_json::Value =
        serde_json::from_slice(&body).expect("retained Kraken futures catalog is JSON");
    let suspended = suspended_body["instruments"]
        .as_array_mut()
        .expect("Kraken catalog instruments are an array")
        .iter_mut()
        .find(|row| row["symbol"] == "PF_ETHUSD")
        .expect("retained Kraken catalog contains PF_ETHUSD");
    suspended["suspended"] = serde_json::Value::Bool(true);
    let suspended_body = serde_json::to_vec(&suspended_body)
        .expect("suspension control preserves Kraken catalog JSON");
    let suspended_snapshot = decode(&suspended_body);
    let suspended_record = suspended_snapshot
        .instruments
        .iter()
        .find(|row| {
            row.instrument
                .as_ref()
                .is_some_and(|instrument| instrument.venue_symbol == "PFETHUSD")
        })
        .expect("suspension control keeps PFETHUSD");
    assert_eq!(
        suspended_record.status,
        Some(v1::InstrumentStatus::Halted as i32),
        "Kraken suspended contract remained trading"
    );
}

/// Rule: order builders encode documented order options and refuse unsupported combinations before dispatch.
/// Owner: Kraken and KuCoin execution adapters.
/// Interface: their public execution codecs, after loading each captured catalog through the public registry.
/// Inputs: grid-aligned documented limit and market requests, TIF variants, post-only, reduce-only, position side, and unsupported order kinds.
/// Must observe: native route and fields for supported requests and a refusal for each declared unsupported request.
/// Proof limit: request construction and refusal only; no venue acceptance or financial effect.
#[cfg(feature = "corpora")]
#[test]
fn kraken_and_kucoin_order_builders_encode_supported_options_and_refuse_unsupported_ones() {
    let kraken_spot = &CAPTURES[0];
    let spot_request = place_limit_request(
        kraken_spot,
        captured_instrument(kraken_spot),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    let kraken_spot_call = venue_registry::kraken::KrakenExecutionCodec::place_order(&spot_request)
        .expect("Kraken Spot accepts a grid-aligned GTC limit order");
    assert_eq!(
        kraken_spot_call.endpoint().path(),
        "/0/private/AddOrder",
        "Kraken Spot placement uses its documented REST path"
    );
    assert_eq!(
        kraken_parameter(&kraken_spot_call, "pair"),
        "ETHUSDT",
        "Kraken order retains its native pair"
    );
    assert_eq!(
        kraken_parameter(&kraken_spot_call, "ordertype"),
        "limit",
        "Kraken limit order type changed"
    );
    assert_eq!(
        kraken_parameter(&kraken_spot_call, "volume"),
        "0.01",
        "Kraken Spot base quantity changed"
    );
    assert_eq!(
        kraken_parameter(&kraken_spot_call, "price"),
        "2500",
        "Kraken limit price changed"
    );
    assert_eq!(
        kraken_parameter(&kraken_spot_call, "oflags"),
        "fciq",
        "Kraken Spot GTC flags changed"
    );

    let mut kraken_post_only = spot_request.clone();
    kraken_post_only.execution_constraint = Some(v1::OrderExecutionConstraint::PostOnly as i32);
    let post_only_call =
        venue_registry::kraken::KrakenExecutionCodec::place_order(&kraken_post_only)
            .expect("Kraken Spot accepts post-only limits");
    assert_eq!(
        kraken_parameter(&post_only_call, "oflags"),
        "post,fciq",
        "Kraken post-only flag was not encoded"
    );
    let mut kraken_ioc = spot_request.clone();
    kraken_ioc.execution_constraint = Some(v1::OrderExecutionConstraint::Ioc as i32);
    let ioc_call = venue_registry::kraken::KrakenExecutionCodec::place_order(&kraken_ioc)
        .expect("Kraken Spot accepts IOC limits");
    assert_eq!(
        kraken_parameter(&ioc_call, "timeinforce"),
        "IOC",
        "Kraken Spot IOC time in force changed"
    );
    let mut kraken_market = spot_request.clone();
    kraken_market.order_type = v1::OrderType::Market as i32;
    kraken_market.price = None;
    kraken_market.execution_constraint = None;
    kraken_market.side = v1::OrderSide::Sell as i32;
    let market_call = venue_registry::kraken::KrakenExecutionCodec::place_order(&kraken_market)
        .expect("Kraken Spot accepts market sells");
    assert_eq!(
        kraken_parameter(&market_call, "ordertype"),
        "market",
        "Kraken Spot market type changed"
    );
    assert_eq!(
        kraken_parameter(&market_call, "type"),
        "sell",
        "Kraken Spot sell side changed"
    );

    let mut kraken_fok = spot_request.clone();
    kraken_fok.execution_constraint = Some(v1::OrderExecutionConstraint::Fok as i32);
    assert!(
        venue_registry::kraken::KrakenExecutionCodec::place_order(&kraken_fok).is_err(),
        "Kraken Spot refuses fill-or-kill orders"
    );
    let mut kraken_reduce_spot = spot_request.clone();
    kraken_reduce_spot.reduce_only = true;
    assert!(
        venue_registry::kraken::KrakenExecutionCodec::place_order(&kraken_reduce_spot).is_err(),
        "Kraken Spot refuses reduce-only orders"
    );

    let kraken_future = &CAPTURES[1];
    let mut kraken_future_request = place_limit_request(
        kraken_future,
        captured_instrument(kraken_future),
        v1::OrderExecutionConstraint::Ioc,
        true,
        v1::PositionSide::OneWay,
    );
    kraken_future_request.order_type = v1::OrderType::Limit as i32;
    let kraken_future_call =
        venue_registry::kraken::KrakenExecutionCodec::place_order(&kraken_future_request)
            .expect("Kraken Futures accepts IOC reduce-only limit orders");
    assert_eq!(
        kraken_future_call.endpoint().path(),
        "/derivatives/api/v3/sendorder",
        "Kraken Futures placement uses its documented REST path"
    );
    assert_eq!(
        kraken_parameter(&kraken_future_call, "orderType"),
        "ioc",
        "Kraken Futures IOC order type changed"
    );
    assert_eq!(
        kraken_parameter(&kraken_future_call, "reduceOnly"),
        "true",
        "Kraken Futures reduce-only flag was lost"
    );
    for (constraint, native_type) in [
        (v1::OrderExecutionConstraint::Gtc, "lmt"),
        (v1::OrderExecutionConstraint::Ioc, "ioc"),
        (v1::OrderExecutionConstraint::Fok, "fok"),
        (v1::OrderExecutionConstraint::PostOnly, "post"),
    ] {
        let mut request = kraken_future_request.clone();
        request.execution_constraint = Some(constraint as i32);
        request.reduce_only = false;
        let call = venue_registry::kraken::KrakenExecutionCodec::place_order(&request)
            .unwrap_or_else(|error| {
                panic!("Kraken Futures refused documented {constraint:?} limit: {error}")
            });
        assert_eq!(
            kraken_parameter(&call, "orderType"),
            native_type,
            "Kraken Futures {constraint:?} limit mapping changed"
        );
    }
    let mut kraken_market = kraken_future_request.clone();
    kraken_market.order_type = v1::OrderType::Market as i32;
    kraken_market.price = None;
    kraken_market.execution_constraint = None;
    assert_eq!(
        kraken_parameter(
            &venue_registry::kraken::KrakenExecutionCodec::place_order(&kraken_market)
                .expect("Kraken Futures accepts market orders"),
            "orderType"
        ),
        "mkt",
        "Kraken Futures market order type changed",
    );
    let mut kraken_hedge = kraken_future_request.clone();
    kraken_hedge.position_side = v1::PositionSide::Long as i32;
    assert!(
        venue_registry::kraken::KrakenExecutionCodec::place_order(&kraken_hedge).is_err(),
        "Kraken Futures refuses a hedged position side"
    );

    let kucoin_spot = &CAPTURES[4];
    let kucoin_request = place_limit_request(
        kucoin_spot,
        captured_instrument(kucoin_spot),
        v1::OrderExecutionConstraint::PostOnly,
        false,
        v1::PositionSide::OneWay,
    );
    let kucoin_call = venue_registry::kucoin::KucoinExecutionCodec::place_order(&kucoin_request)
        .expect("KuCoin Spot accepts post-only limit orders");
    assert_eq!(
        kucoin_call.path(),
        "/api/v1/hf/orders",
        "KuCoin Spot order route changed"
    );
    assert_eq!(
        kucoin_parameter(&kucoin_call, "symbol"),
        "ETH-USDT",
        "KuCoin order retains its native symbol"
    );
    assert_eq!(
        kucoin_parameter(&kucoin_call, "type"),
        "limit",
        "KuCoin order type changed"
    );
    assert_eq!(
        kucoin_parameter(&kucoin_call, "timeInForce"),
        "GTC",
        "KuCoin post-only order is not GTC"
    );
    assert_eq!(
        kucoin_parameter(&kucoin_call, "postOnly"),
        true,
        "KuCoin post-only flag was lost"
    );

    for (constraint, native_tif) in [
        (v1::OrderExecutionConstraint::Gtc, "GTC"),
        (v1::OrderExecutionConstraint::Ioc, "IOC"),
        (v1::OrderExecutionConstraint::Fok, "FOK"),
        (v1::OrderExecutionConstraint::PostOnly, "GTC"),
    ] {
        let mut request = kucoin_request.clone();
        request.execution_constraint = Some(constraint as i32);
        let call = venue_registry::kucoin::KucoinExecutionCodec::place_order(&request)
            .unwrap_or_else(|error| {
                panic!("KuCoin Spot refused documented {constraint:?} limit: {error}")
            });
        assert_eq!(
            kucoin_parameter(&call, "timeInForce"),
            native_tif,
            "KuCoin Spot {constraint:?} TIF mapping changed"
        );
        let post_only = call
            .parameters()
            .iter()
            .find(|(key, _)| key == "postOnly")
            .map(|(_, value)| value.json().expect("KuCoin post-only flag is boolean"));
        assert_eq!(
            post_only,
            (constraint == v1::OrderExecutionConstraint::PostOnly)
                .then_some(serde_json::Value::Bool(true)),
            "KuCoin Spot {constraint:?} post-only mapping changed"
        );
    }

    let mut kucoin_market = kucoin_request.clone();
    kucoin_market.order_type = v1::OrderType::Market as i32;
    kucoin_market.price = None;
    kucoin_market.execution_constraint = None;
    assert!(
        venue_registry::kucoin::KucoinExecutionCodec::place_order(&kucoin_market).is_ok(),
        "KuCoin Spot accepts market orders"
    );
    kucoin_market.side = v1::OrderSide::Sell as i32;
    assert!(
        venue_registry::kucoin::KucoinExecutionCodec::place_order(&kucoin_market).is_ok(),
        "KuCoin Spot accepts market sells"
    );
    let mut kucoin_optimal = kucoin_request.clone();
    kucoin_optimal.order_type = v1::OrderType::OptimalLimitIoc as i32;
    assert!(
        venue_registry::kucoin::KucoinExecutionCodec::place_order(&kucoin_optimal).is_err(),
        "KuCoin refuses optimal-limit IOC orders"
    );
    let mut kucoin_hedge = kucoin_request.clone();
    kucoin_hedge.position_side = v1::PositionSide::Long as i32;
    assert!(
        venue_registry::kucoin::KucoinExecutionCodec::place_order(&kucoin_hedge).is_err(),
        "KuCoin refuses hedge-mode order sides"
    );
    let mut kucoin_reduce = kucoin_request.clone();
    kucoin_reduce.reduce_only = true;
    assert!(
        venue_registry::kucoin::KucoinExecutionCodec::place_order(&kucoin_reduce).is_err(),
        "KuCoin Spot refuses reduce-only orders"
    );
    let mut kucoin_margin = kucoin_request.clone();
    kucoin_margin
        .account_scope
        .as_mut()
        .expect("KuCoin Cross Margin request has a scope")
        .wallet = v1::WalletKind::CrossMargin as i32;
    kucoin_margin.margin_side_effect = v1::MarginSideEffect::AutoBorrowRepay as i32;
    let margin_call = venue_registry::kucoin::KucoinExecutionCodec::place_order(&kucoin_margin)
        .expect("KuCoin Cross Margin order carries the documented borrow and repay flags");
    assert_eq!(
        margin_call.path(),
        "/api/v3/hf/margin/orders",
        "KuCoin Cross Margin order route changed"
    );
    assert_eq!(
        kucoin_parameter(&margin_call, "autoBorrow"),
        true,
        "KuCoin auto-borrow flag was lost"
    );
    assert_eq!(
        kucoin_parameter(&margin_call, "autoRepay"),
        true,
        "KuCoin auto-repay flag was lost"
    );

    let kucoin_future = &CAPTURES[5];
    let future_request = place_limit_request(
        kucoin_future,
        captured_instrument(kucoin_future),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    assert!(
        venue_registry::kucoin::KucoinExecutionCodec::place_order(&future_request).is_err(),
        "KuCoin futures guide declares no execution route"
    );
}

/// Rule: documented Kraken and KuCoin private frames and REST examples map to typed EXI facts.
/// Owner: Kraken and KuCoin private stream and execution response adapters.
/// Interface: public private frame decoders and public execution response decoders.
/// Inputs: official Spot order/fill/balance examples, a Kraken Futures fill and position example, and placement/transfer acknowledgements.
/// Must observe: order, fill, balance, position, fee, and transfer identity fields stated by the payloads.
/// Proof limit: mapping from documented examples only; no private account, venue acceptance, or durable effect.
#[cfg(feature = "corpora")]
#[test]
fn kraken_and_kucoin_private_examples_decode_orders_fills_balances_positions_and_transfers() {
    use exi_venues::venue_registry::kraken::{
        KrakenExecutionResponseDecoder, KrakenPrivateFrameDecoder,
    };
    use exi_venues::venue_registry::kucoin::{
        KucoinExecutionResponseDecoder, KucoinPrivateFrameDecoder,
    };

    let kraken_spot_case = &CAPTURES[0];
    let kraken_spot_instrument = captured_instrument(kraken_spot_case);
    let kraken_spot_order = place_limit_request(
        kraken_spot_case,
        kraken_spot_instrument.clone(),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    let ack = KrakenExecutionResponseDecoder::decode_order_acknowledgement(
        &kraken_spot_order,
        br#"{"error":[],"result":{"descr":{"order":"buy 0.01 ETHUSDT @ limit 2500"},"txid":["OQCLML-BW3P3L-BUCMWZ"]}}"#,
        1_700_000_000_000,
    )
    .expect("Kraken Spot AddOrder response decodes as an acknowledgement");
    assert_eq!(
        ack.order
            .as_ref()
            .and_then(|order| order.exchange_order_id.as_deref()),
        Some("OQCLML-BW3P3L-BUCMWZ"),
        "Kraken Spot acknowledgement lost its venue order id"
    );

    let kraken_scope = account_scope(kraken_spot_case);
    let mut kraken_stream = KrakenPrivateFrameDecoder::default();
    let execution = br#"{"channel":"executions","type":"update","sequence":7,"data":[{"cl_ord_id":"kra3mabcdefghijklm","exec_type":"trade","order_status":"filled","symbol":"ETH/USDT","last_price":"2500","last_qty":"0.01","exec_id":"TQCLML-BW3P3L-BUCMWZ","order_id":"OQCLML-BW3P3L-BUCMWZ","side":"buy","liquidity_ind":"t","timestamp":"2022-12-25T09:30:59.123456Z","fees":[{"asset":"USDT","qty":"0.1"}]}]}"#;
    let outcome = kraken_stream
        .decode_spot(&kraken_scope, execution)
        .expect("Kraken executions example decodes");
    let frame = match outcome {
        exi_venues::PrivateFrameOutcome::Data(frame) => frame,
        exi_venues::PrivateFrameOutcome::SessionInvalidated { .. } => {
            panic!("Kraken execution example invalidated its source")
        }
    };
    assert_eq!(
        frame.events.len(),
        1,
        "Kraken execution example did not publish one fill"
    );
    match frame.events[0]
        .payload
        .payload
        .as_ref()
        .expect("Kraken private event has a payload")
    {
        v1::private_event_payload::Payload::Fill(fill) => {
            assert_eq!(
                fill.trade_id, "TQCLML-BW3P3L-BUCMWZ",
                "Kraken execution id changed"
            );
            assert_eq!(
                fill.quote_quantity.as_ref().map(decimal_text).as_deref(),
                Some("25"),
                "Kraken quote quantity derivation changed"
            );
            assert_eq!(fill.commission_asset, "USDT", "Kraken fee asset changed");
        }
        _ => panic!("Kraken executions example decoded as another private event"),
    }

    let balance_request = v1::GetBalancesRequest {
        context: None,
        account_scope: Some(kraken_scope.clone()),
        assets: vec!["ETH".to_owned()],
    };
    let balance = KrakenExecutionResponseDecoder::decode_spot_balances(
        &balance_request,
        br#"{"error":[],"result":{"XETH":{"balance":"0.1","hold_trade":"0.02"}}}"#,
        v1::Timestamp {
            epoch_value: 1_700_000_000_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        },
    )
    .expect("Kraken Spot balance example decodes");
    assert_eq!(
        balance.balances.len(),
        1,
        "Kraken Spot balance example lost its ETH row"
    );
    assert_eq!(
        balance.balances[0].asset, "ETH",
        "Kraken Spot asset alias changed"
    );

    let kraken_futures_case = &CAPTURES[1];
    let kraken_futures_scope = account_scope(kraken_futures_case);
    let _ = captured_instrument(kraken_futures_case);
    let mut kraken_futures_stream = KrakenPrivateFrameDecoder::default();
    let fills = br#"{"feed":"fills","fills":[{"seq":10,"cli_ord_id":"kra3mabcdefghijklm","instrument":"PF_ETHUSD","fee_paid":"0.01","fee_currency":"USD","order_id":"order-1","fill_type":"taker","time":1671960659123,"price":"2500","qty":"0.01","fill_id":"fill-1","buy":true}]}"#;
    let outcome = kraken_futures_stream
        .decode_futures(&kraken_futures_scope, fills)
        .expect("Kraken Futures fill example decodes");
    let frame = match outcome {
        exi_venues::PrivateFrameOutcome::Data(frame) => frame,
        exi_venues::PrivateFrameOutcome::SessionInvalidated { .. } => {
            panic!("Kraken Futures fill invalidated its source")
        }
    };
    assert_eq!(
        frame.events.len(),
        1,
        "Kraken Futures fill example did not publish one fill"
    );
    assert!(
        matches!(
            frame.events[0].payload.payload,
            Some(v1::private_event_payload::Payload::Fill(_))
        ),
        "Kraken Futures example did not decode as a fill"
    );

    let position = br#"{"feed":"open_positions","seq":11,"timestamp":1671960659123,"positions":[{"instrument":"PF_ETHUSD","balance":"0.01","mark_price":"2500","entry_price":"2400","pnl":"1"}]}"#;
    let outcome = kraken_futures_stream
        .decode_futures(&kraken_futures_scope, position)
        .expect("Kraken Futures position example decodes");
    let frame = match outcome {
        exi_venues::PrivateFrameOutcome::Data(frame) => frame,
        exi_venues::PrivateFrameOutcome::SessionInvalidated { .. } => {
            panic!("Kraken Futures position invalidated its source")
        }
    };
    assert!(
        matches!(
            frame
                .events
                .first()
                .and_then(|event| event.payload.payload.as_ref()),
            Some(v1::private_event_payload::Payload::PositionUpdate(_))
        ),
        "Kraken Futures example did not decode as a position"
    );

    let kucoin_spot_case = &CAPTURES[4];
    let kucoin_instrument = captured_instrument(kucoin_spot_case);
    let kucoin_order = place_limit_request(
        kucoin_spot_case,
        kucoin_instrument.clone(),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    let kucoin_ack = KucoinExecutionResponseDecoder::decode_order_acknowledgement(
        &kucoin_order,
        br#"{"code":"200000","data":{"orderId":"6720ecd9ec71f4000747731a","clientOid":"kc_a1_ETHUSDT_t0123456789abcdef"}}"#,
        1_700_000_000_000,
    )
    .expect("KuCoin placement response decodes as an acknowledgement");
    assert_eq!(
        kucoin_ack
            .order
            .as_ref()
            .and_then(|order| order.exchange_order_id.as_deref()),
        Some("6720ecd9ec71f4000747731a"),
        "KuCoin acknowledgement lost its venue order id"
    );
    assert_eq!(
        KucoinExecutionResponseDecoder::decode_transfer_id(
            br#"{"code":"200000","data":{"orderId":"transfer-123"}}"#
        )
        .unwrap(),
        "transfer-123",
        "KuCoin transfer acknowledgement lost its native reference"
    );
    let kucoin_balance = KucoinExecutionResponseDecoder::decode_balances(
        &v1::GetBalancesRequest {
            context: None,
            account_scope: Some(account_scope(kucoin_spot_case)),
            assets: Vec::new(),
        },
        br#"{"code":"200000","data":[{"currency":"USDT","available":"9.0","holds":"1.0"}]}"#,
        1_700_000_000_000,
    )
    .expect("KuCoin Spot balance response example decodes");
    assert_eq!(
        kucoin_balance.balances.len(),
        1,
        "KuCoin Spot balance example lost its USDT row"
    );
    assert_eq!(
        kucoin_balance.balances[0].asset, "USDT",
        "KuCoin Spot balance asset changed"
    );

    let kucoin_uid = "fixture-kucoin-uid";
    let mut kucoin_stream =
        KucoinPrivateFrameDecoder::new(kucoin_uid.to_owned(), v1::MarketType::Spot);
    let order_update = br#"{"topic":"/spotMarket/tradeOrdersV2","type":"message","subject":"orderChange","userId":"fixture-kucoin-uid","channelType":"private","data":{"clientOid":"kc_a1_ETHUSDT_t0123456789abcdef","orderId":"6720ecd9ec71f4000747731a","orderTime":1730211033305,"orderType":"limit","originSize":"0.01","side":"buy","status":"open","symbol":"ETH-USDT","ts":1730211033335000000,"type":"open","canceledSize":"0","filledSize":"0","price":"2500","remainSize":"0.01","size":"0.01"}}"#;
    let kucoin_scope = account_scope(kucoin_spot_case);
    let outcome = kucoin_stream
        .decode(&kucoin_scope, order_update)
        .expect("KuCoin Spot order update example decodes");
    let frame = match outcome {
        exi_venues::PrivateFrameOutcome::Data(frame) => frame,
        exi_venues::PrivateFrameOutcome::SessionInvalidated { .. } => {
            panic!("KuCoin order update invalidated its source")
        }
    };
    assert_eq!(
        frame.events.len(),
        1,
        "KuCoin order update example did not publish one order"
    );
    assert!(
        matches!(
            frame.events[0].payload.payload,
            Some(v1::private_event_payload::Payload::Order(_))
        ),
        "KuCoin order update example decoded as another private event"
    );

    let match_update = br#"{"topic":"/spotMarket/tradeOrdersV2","type":"message","subject":"orderChange","userId":"fixture-kucoin-uid","channelType":"private","data":{"clientOid":"kc_a1_ETHUSDT_t0123456789abcdef","orderId":"6720ecd9ec71f4000747731a","orderTime":1730211033305,"orderType":"market","originSize":"0.01","side":"buy","status":"match","symbol":"ETH-USDT","ts":1730206271616000000,"type":"match","tradeId":"11116472408358913","filledSize":"0.01","matchPrice":"2500","matchSize":"0.01","liquidity":"taker","feeType":"takerFee"}}"#;
    let fill_reference = kucoin_stream
        .fill_reference(match_update)
        .expect("KuCoin match example is readable")
        .expect("KuCoin match example exposes an independently addressable fill");
    assert_eq!(
        fill_reference.exchange_order_id, "6720ecd9ec71f4000747731a",
        "KuCoin fill reference lost the order id"
    );
    assert_eq!(
        fill_reference.trade_id, "11116472408358913",
        "KuCoin fill reference lost the trade id"
    );
    assert_eq!(
        fill_reference.instrument.venue_symbol, kucoin_instrument.venue_symbol,
        "KuCoin fill reference changed the instrument"
    );
}

/// Rule: authenticated REST signatures cover the exact method, path, query, body bytes, and timestamp documented by each venue.
/// Owner: Kraken and KuCoin authenticated REST clients.
/// Interface: `KrakenRestClient::request` and `KucoinRestClient::request` against loopback.
/// Inputs: fixed dummy credentials and each public order/account request builder's exact request bytes.
/// Must observe: the server receives only the loopback request and its signature equals an independent calculation over those bytes.
/// Proof limit: signing bytes and signature only; no authentication acceptance or account effect.
#[tokio::test]
async fn kraken_and_kucoin_sign_the_exact_loopback_request_bytes() {
    use exi_venues::venue::{hmac_sha256, hmac_sha512};

    let kraken_secret = b"offline Kraken signing example";
    let kraken_credentials = VenueCredentials {
        api_key: SecretValue::new("offline-kraken-key".to_owned()),
        api_secret: SecretValue::new(BASE64.encode(kraken_secret)),
        api_passphrase: None,
    };
    let (kraken_origin, kraken_server) = serve_http_once(r#"{"error":[],"result":{}}"#).await;
    let kraken_client = venue_registry::kraken::KrakenRestClient::new(
        reqwest::Client::new(),
        endpoints(kraken_origin),
        &kraken_credentials,
        &kraken_credentials,
    )
    .expect("dummy Kraken credentials build a local REST client");
    let kraken_call = venue_registry::kraken::KrakenExecutionCodec::spot_api_key_info()
        .expect("Kraken key-information read has no explicit parameters");
    kraken_client
        .request(&kraken_call)
        .await
        .expect("loopback Kraken endpoint returns its documented success envelope");
    let kraken_request = kraken_server
        .await
        .expect("Kraken loopback server finishes");
    let (kraken_line, kraken_headers, kraken_body) = request_parts(&kraken_request);
    assert!(
        kraken_line.starts_with("POST /0/private/GetApiKeyInfo "),
        "Kraken signed REST path changed"
    );
    let kraken_json: serde_json::Value =
        serde_json::from_slice(kraken_body).expect("Kraken request body is JSON");
    let nonce = kraken_json["nonce"].to_string();
    let mut digest = Sha256::new();
    digest.update(nonce.as_bytes());
    digest.update(kraken_body);
    let digest = digest.finalize();
    let mut message = b"/0/private/GetApiKeyInfo".to_vec();
    message.extend_from_slice(&digest);
    let expected_kraken_signature = BASE64.encode(hmac_sha512(kraken_secret, &message));
    assert_eq!(
        kraken_headers.get("api-sign"),
        Some(&expected_kraken_signature),
        "Kraken API-Sign does not cover the exact captured request bytes"
    );

    let kucoin_secret = b"offline KuCoin signing example";
    let kucoin_passphrase = "offline-passphrase";
    let kucoin_credentials = VenueCredentials {
        api_key: SecretValue::new("offline-kucoin-key".to_owned()),
        api_secret: SecretValue::new(
            String::from_utf8(kucoin_secret.to_vec()).expect("test secret is UTF-8"),
        ),
        api_passphrase: Some(SecretValue::new(kucoin_passphrase.to_owned())),
    };
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Kucoin as i32,
        account_uid: "offline-account".to_owned(),
    };
    let request = v1::GetBalancesRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            venue_fresh: Some(true),
            whole_account: true,
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(account.clone()),
                namespace: "alpha".to_owned(),
            })),
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(account),
            wallet: v1::WalletKind::Spot as i32,
        }),
        assets: Vec::new(),
    };
    let kucoin_call = venue_registry::kucoin::KucoinExecutionCodec::get_balances(&request)
        .expect("KuCoin builds the documented Spot balance read");
    let (kucoin_origin, kucoin_server) = serve_http_once(r#"{"code":"200000","data":[]}"#).await;
    venue_registry::kucoin::KucoinRestClient::new(
        reqwest::Client::new(),
        endpoints(kucoin_origin),
        &kucoin_credentials,
    )
    .expect("dummy KuCoin credentials build a local REST client")
    .request(&kucoin_call)
    .await
    .expect("loopback KuCoin endpoint returns its documented success envelope");
    let kucoin_request = kucoin_server
        .await
        .expect("KuCoin loopback server finishes");
    let (kucoin_line, kucoin_headers, kucoin_body) = request_parts(&kucoin_request);
    assert!(
        kucoin_line.starts_with("GET /api/v1/accounts?type=trade "),
        "KuCoin signed REST target changed"
    );
    assert!(
        kucoin_body.is_empty(),
        "KuCoin GET signature includes no request body"
    );
    let timestamp = kucoin_headers
        .get("kc-api-timestamp")
        .expect("KuCoin request carries its millisecond timestamp");
    let target = "/api/v1/accounts?type=trade";
    let preimage = format!("{timestamp}GET{target}");
    let expected_kucoin_signature = BASE64.encode(hmac_sha256(kucoin_secret, preimage.as_bytes()));
    assert_eq!(
        kucoin_headers.get("kc-api-sign"),
        Some(&expected_kucoin_signature),
        "KuCoin KC-API-SIGN does not cover the exact captured request bytes"
    );
    let expected_passphrase =
        BASE64.encode(hmac_sha256(kucoin_secret, kucoin_passphrase.as_bytes()));
    assert_eq!(
        kucoin_headers.get("kc-api-passphrase"),
        Some(&expected_passphrase),
        "KuCoin signed the passphrase with different bytes"
    );
}

/// Rule: Gate API v4 signs the exact uppercase method, path, raw query, SHA-512 body digest, and timestamp.
/// Owner: Gate's authenticated REST client and public execution adapter.
/// Interface: `Venue::execution` and `VenueExecution::execute` against a loopback balance response.
/// Inputs: captured Gate Spot catalog, a whole-account balance read, and fixed dummy key/secret bytes.
/// Must observe: the balance call reaches only loopback and `SIGN` matches the official API v4 preimage calculation.
/// Proof limit: request construction and signature only; no Gate key authentication or account effect.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn gate_signs_its_loopback_request_bytes() {
    use exi_venues::venue::hmac_sha512;
    use exi_venues::venue::language::{CallScope, ExecutionCall, ExecutionReply};

    let case = &CAPTURES[2];
    let _instrument = captured_instrument(case);
    let secret = b"offline Gate signing example";
    let credentials = VenueCredentials {
        api_key: SecretValue::new("offline-gate-key".to_owned()),
        api_secret: SecretValue::new(
            String::from_utf8(secret.to_vec()).expect("test secret is UTF-8"),
        ),
        api_passphrase: None,
    };
    let (origin, server) = serve_http_once("[]").await;
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Gateio as i32,
        account_uid: "offline-gate-account".to_owned(),
    };
    let config = config_for(
        v1::ExiVenue::Gateio,
        &account.account_uid,
        credentials,
        origin,
    );
    let authority = RestAuthority::new_with_authenticated_accounts(
        std::slice::from_ref(&config),
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        std::slice::from_ref(&account),
        SafetyReservations::default(),
        WallClock::System,
    )
    .expect("Gate test REST authority builds without contacting a venue");
    let adapter = venue_registry::venue(v1::ExiVenue::Gateio).expect("Gate adapter is registered");
    let execution = adapter
        .execution(&config, reqwest::Client::new(), authority, registrations())
        .expect("Gate execution adapter builds with offline credentials");
    let context = v1::ExecutionContext {
        account: Some(account.clone()),
        namespace: "alpha".to_owned(),
    };
    let account_scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Spot as i32,
    };
    let request = v1::GetBalancesRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            venue_fresh: Some(true),
            whole_account: true,
            context: Some(Box::new(context.clone())),
        }),
        account_scope: Some(account_scope.clone()),
        assets: Vec::new(),
    };
    let call = ExecutionCall::GetBalances(request);
    let mut fill_history = None;
    let reply = match execution
        .execute(
            CallScope::new("offline-gate-client", None).with_execution_context(Some(&context)),
            &account,
            &call,
            None,
            &mut fill_history,
            &NoRecordedOrders,
        )
        .await
    {
        Ok(reply) => reply,
        Err(_) => panic!("Gate balance read did not decode its loopback response"),
    };
    assert!(
        matches!(reply, ExecutionReply::GetBalances(_)),
        "Gate balance response returned another public result"
    );

    let request = server.await.expect("Gate loopback server finishes");
    let (line, headers, body) = request_parts(&request);
    let request_target = line
        .split_whitespace()
        .nth(1)
        .expect("Gate HTTP request names its target");
    let (request_path, request_query) = request_target
        .split_once('?')
        .unwrap_or((request_target, ""));
    assert_eq!(
        request_path, "/api/v4/spot/accounts",
        "Gate Spot balance route changed"
    );
    assert!(
        body.is_empty(),
        "Gate GET signature includes an unexpected body"
    );
    let timestamp = headers
        .get("timestamp")
        .expect("Gate request has its timestamp");
    let empty_body_hash = hex(&Sha512::digest([]));
    let preimage = format!("GET\n{request_path}\n{request_query}\n{empty_body_hash}\n{timestamp}");
    let expected_signature = hex(&hmac_sha512(secret, preimage.as_bytes()));
    assert_eq!(
        headers.get("sign"),
        Some(&expected_signature),
        "Gate SIGN does not cover the exact captured request bytes"
    );
}

/// Rule: documented venue error codes map to typed EXI refusals at REST ingress.
/// Owner: Kraken, Gate, KuCoin, and Coinbase authenticated REST adapters.
/// Interface: public REST clients and public `VenueExecution::execute` on loopback responses.
/// Inputs: Kraken `EOrder:Invalid volume`, KuCoin `400100`, Gate `INVALID_PRECISION`, and Coinbase HTTP 400 `INVALID_ARGUMENT`.
/// Must observe: venue-specific filter classifications and terminal EXI operation failures for read/write callers.
/// Proof limit: response-code mapping only; no credential acceptance, order dispatch, or venue-side effect.
#[tokio::test]
async fn venue_rest_error_codes_map_to_documented_exi_refusals() {
    use exi_venues::venue::language::{CallScope, ExecutionCall, ExecutionReply};
    use exi_venues::venue_registry::kraken::KrakenFailureKind;
    use exi_venues::venue_registry::kucoin::KucoinFailureKind;
    use p256::pkcs8::EncodePrivateKey;

    let kraken_secret = b"offline Kraken error example";
    let kraken_credentials = VenueCredentials {
        api_key: SecretValue::new("offline-kraken-error-key".to_owned()),
        api_secret: SecretValue::new(BASE64.encode(kraken_secret)),
        api_passphrase: None,
    };
    let (origin, server) =
        serve_http_once(r#"{"error":["EOrder:Invalid volume"],"result":{}}"#).await;
    let kraken = venue_registry::kraken::KrakenRestClient::new(
        reqwest::Client::new(),
        endpoints(origin),
        &kraken_credentials,
        &kraken_credentials,
    )
    .expect("Kraken error test client builds");
    let call = venue_registry::kraken::KrakenExecutionCodec::spot_api_key_info()
        .expect("Kraken API key read call builds");
    match kraken.request(&call).await {
        Err(venue_registry::kraken::KrakenRestClientError::Api(failure)) => {
            assert_eq!(
                failure.kind,
                KrakenFailureKind::FilterViolation,
                "Kraken invalid-volume code mapped to another refusal"
            );
        }
        _ => panic!("Kraken invalid-volume response did not map to an API refusal"),
    }
    server.await.expect("Kraken error response was served");

    let kucoin_secret = b"offline KuCoin error example";
    let kucoin_credentials = VenueCredentials {
        api_key: SecretValue::new("offline-kucoin-error-key".to_owned()),
        api_secret: SecretValue::new(
            String::from_utf8(kucoin_secret.to_vec()).expect("test secret is UTF-8"),
        ),
        api_passphrase: Some(SecretValue::new(
            "offline-kucoin-error-passphrase".to_owned(),
        )),
    };
    let kucoin_account = v1::AccountIdentity {
        venue: v1::ExiVenue::Kucoin as i32,
        account_uid: "offline-kucoin-error-account".to_owned(),
    };
    let kucoin_request = v1::GetBalancesRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            venue_fresh: Some(true),
            whole_account: true,
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(kucoin_account.clone()),
                namespace: "alpha".to_owned(),
            })),
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(kucoin_account),
            wallet: v1::WalletKind::Spot as i32,
        }),
        assets: Vec::new(),
    };
    let kucoin_call = venue_registry::kucoin::KucoinExecutionCodec::get_balances(&kucoin_request)
        .expect("KuCoin balance read call builds");
    let (origin, server) = serve_http_once(r#"{"code":"400100","msg":"invalid size"}"#).await;
    let kucoin = venue_registry::kucoin::KucoinRestClient::new(
        reqwest::Client::new(),
        endpoints(origin),
        &kucoin_credentials,
    )
    .expect("KuCoin error test client builds");
    match kucoin.request(&kucoin_call).await {
        Err(venue_registry::kucoin::KucoinRestClientError::Api(failure)) => {
            assert_eq!(
                failure.kind,
                KucoinFailureKind::FilterViolation,
                "KuCoin 400100 code mapped to another refusal"
            );
        }
        _ => panic!("KuCoin 400100 response did not map to an API refusal"),
    }
    server.await.expect("KuCoin error response was served");

    let gate_credentials = VenueCredentials {
        api_key: SecretValue::new("offline-gate-error-key".to_owned()),
        api_secret: SecretValue::new("offline-gate-error-secret".to_owned()),
        api_passphrase: None,
    };
    let gate_account = v1::AccountIdentity {
        venue: v1::ExiVenue::Gateio as i32,
        account_uid: "offline-gate-error-account".to_owned(),
    };
    let (origin, server) = serve_http_once_with_status(
        400,
        "Bad Request",
        r#"{"label":"INVALID_PRECISION","message":"invalid precision","data":null}"#,
    )
    .await;
    let gate_config = config_for(
        v1::ExiVenue::Gateio,
        &gate_account.account_uid,
        gate_credentials,
        origin,
    );
    let gate = execution_for(
        v1::ExiVenue::Gateio,
        &gate_config,
        &gate_account,
        WallClock::System,
    );
    let gate_context = v1::ExecutionContext {
        account: Some(gate_account.clone()),
        namespace: "alpha".to_owned(),
    };
    let gate_call = ExecutionCall::GetBalances(v1::GetBalancesRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            venue_fresh: Some(true),
            whole_account: true,
            context: Some(Box::new(gate_context.clone())),
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(gate_account.clone()),
            wallet: v1::WalletKind::Spot as i32,
        }),
        assets: Vec::new(),
    });
    let mut fill_history = None;
    let gate_failure = match gate
        .execute(
            CallScope::new("offline-gate-error-client", None)
                .with_execution_context(Some(&gate_context)),
            &gate_account,
            &gate_call,
            None,
            &mut fill_history,
            &NoRecordedOrders,
        )
        .await
    {
        Err(failure) => terminal_problem(failure),
        Ok(ExecutionReply::GetBalances(_)) => {
            panic!("Gate INVALID_PRECISION error became a balance answer")
        }
        Ok(_) => panic!("Gate INVALID_PRECISION error became another operation answer"),
    };
    assert_eq!(
        gate_failure.title, "exchange filter violation",
        "Gate INVALID_PRECISION did not become a filter refusal"
    );
    assert!(
        gate_failure.detail.contains("INVALID_PRECISION"),
        "Gate refusal lost the native error label"
    );
    server.await.expect("Gate error response was served");

    let private_key =
        p256::SecretKey::from_slice(&[17_u8; 32]).expect("fixed Coinbase test scalar is valid");
    let pem = private_key
        .to_pkcs8_pem(p256::pkcs8::LineEnding::LF)
        .expect("Coinbase test key encodes as PKCS8 PEM")
        .to_string();
    let coinbase_credentials = VenueCredentials {
        api_key: SecretValue::new("organizations/offline-org/apiKeys/offline-key".to_owned()),
        api_secret: SecretValue::new(pem),
        api_passphrase: None,
    };
    let coinbase_account = v1::AccountIdentity {
        venue: v1::ExiVenue::Coinbase as i32,
        account_uid: "offline-coinbase-error-account".to_owned(),
    };
    let (origin, server) = serve_http_once_with_status(
        400,
        "Bad Request",
        r#"{"success":false,"error_response":{"error":"INVALID_ARGUMENT","message":"invalid order"}}"#,
    )
    .await;
    let coinbase_config = config_for(
        v1::ExiVenue::Coinbase,
        &coinbase_account.account_uid,
        coinbase_credentials,
        origin,
    );
    let coinbase = execution_for(
        v1::ExiVenue::Coinbase,
        &coinbase_config,
        &coinbase_account,
        WallClock::System,
    );
    let coinbase_context = v1::ExecutionContext {
        account: Some(coinbase_account.clone()),
        namespace: "alpha".to_owned(),
    };
    let api_key_request = ExecutionCall::GetApiKeyInformation(v1::GetApiKeyInformationRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            venue_fresh: Some(true),
            whole_account: true,
            context: Some(Box::new(coinbase_context.clone())),
        }),
        account: Some(coinbase_account.clone()),
        credential_generation: None,
    });
    let mut fill_history = None;
    let coinbase_failure = match coinbase
        .execute(
            CallScope::new("offline-coinbase-error-client", None)
                .with_execution_context(Some(&coinbase_context)),
            &coinbase_account,
            &api_key_request,
            None,
            &mut fill_history,
            &NoRecordedOrders,
        )
        .await
    {
        Err(failure) => terminal_problem(failure),
        Ok(_) => panic!("Coinbase HTTP 400 error became an operation answer"),
    };
    assert_eq!(
        coinbase_failure.retry_disposition,
        v1::RetryDisposition::Terminal as i32,
        "Coinbase HTTP 400 did not map to a terminal refusal"
    );
    assert!(
        coinbase_failure.detail.contains("INVALID_ARGUMENT"),
        "Coinbase refusal lost the documented native error code"
    );
    server.await.expect("Coinbase error response was served");
}

/// Rule: Gate transfer lookup uses the documented transfer id, while KuCoin's unsupported lookup is a typed refusal.
/// Owner: Gate and KuCoin execution adapters.
/// Interface: public `VenueExecution::execute` for Gate and KuCoin.
/// Inputs: Gate's `tx_id` response example and a valid KuCoin transfer selector.
/// Must observe: Gate preserves the returned transfer identity/status and KuCoin refuses before any REST request.
/// Proof limit: loopback transfer response mapping and unsupported-operation refusal only.
#[tokio::test]
async fn transfer_query_is_decoded_or_refused_by_the_venue_declaration() {
    use exi_venues::venue::language::{CallScope, DispatchFailure, ExecutionCall, ExecutionReply};

    let gate_credentials = VenueCredentials {
        api_key: SecretValue::new("offline-gate-key".to_owned()),
        api_secret: SecretValue::new("offline-gate-secret".to_owned()),
        api_passphrase: None,
    };
    let gate_account = v1::AccountIdentity {
        venue: v1::ExiVenue::Gateio as i32,
        account_uid: "offline-gate-transfer-account".to_owned(),
    };
    let (gate_origin, gate_server) = serve_http_once(
        r#"{"tx_id":"transfer-123","status":"success","currency":"USDT","amount":"1.25","from_account":"spot","to_account":"futures"}"#,
    )
    .await;
    let gate_config = config_for(
        v1::ExiVenue::Gateio,
        &gate_account.account_uid,
        gate_credentials,
        gate_origin,
    );
    let gate = execution_for(
        v1::ExiVenue::Gateio,
        &gate_config,
        &gate_account,
        WallClock::System,
    );
    let gate_context = v1::ExecutionContext {
        account: Some(gate_account.clone()),
        namespace: "alpha".to_owned(),
    };
    let gate_call = ExecutionCall::GetTransfer(v1::GetTransferRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            venue_fresh: Some(true),
            whole_account: true,
            context: Some(Box::new(gate_context.clone())),
        }),
        account: Some(gate_account.clone()),
        transfer_id: Some(v1::get_transfer_request::TransferId::ExchangeTransferId(
            "transfer-123".to_owned(),
        )),
        asset: Some("USDT".to_owned()),
    });
    let mut fill_history = None;
    let gate_reply = match gate
        .execute(
            CallScope::new("offline-gate-transfer-client", None)
                .with_execution_context(Some(&gate_context)),
            &gate_account,
            &gate_call,
            None,
            &mut fill_history,
            &NoRecordedOrders,
        )
        .await
    {
        Ok(reply) => reply,
        Err(_) => panic!("Gate transfer query did not decode its loopback response"),
    };
    let transfer = match gate_reply {
        ExecutionReply::GetTransfer(result) => match result.outcome {
            Some(v1::get_transfer_result::Outcome::Transfer(transfer)) => transfer,
            _ => panic!("Gate transfer response did not produce a transfer fact"),
        },
        _ => panic!("Gate transfer query returned another operation result"),
    };
    assert_eq!(
        transfer.exchange_transfer_id.as_deref(),
        Some("transfer-123"),
        "Gate transfer query changed the native transfer id"
    );
    assert_eq!(
        transfer.status,
        Some(v1::TransferStatus::Completed as i32),
        "Gate transfer query changed the venue status"
    );
    assert_eq!(
        transfer.amount.as_ref().map(decimal_text).as_deref(),
        Some("1.25"),
        "Gate transfer query changed the amount"
    );
    let gate_request = gate_server
        .await
        .expect("Gate transfer loopback server finishes");
    assert!(
        request_parts(&gate_request)
            .0
            .contains("/api/v4/wallet/transfers?tx_id=transfer-123"),
        "Gate transfer query did not use tx_id"
    );

    let kucoin_credentials = VenueCredentials {
        api_key: SecretValue::new("offline-kucoin-key".to_owned()),
        api_secret: SecretValue::new("offline-kucoin-secret".to_owned()),
        api_passphrase: Some(SecretValue::new("offline-kucoin-passphrase".to_owned())),
    };
    let kucoin_account = v1::AccountIdentity {
        venue: v1::ExiVenue::Kucoin as i32,
        account_uid: "offline-kucoin-transfer-account".to_owned(),
    };
    let kucoin_config = config_for(
        v1::ExiVenue::Kucoin,
        &kucoin_account.account_uid,
        kucoin_credentials,
        Url::parse("http://127.0.0.1:39474").expect("KuCoin test URL parses"),
    );
    let kucoin = execution_for(
        v1::ExiVenue::Kucoin,
        &kucoin_config,
        &kucoin_account,
        WallClock::System,
    );
    let kucoin_context = v1::ExecutionContext {
        account: Some(kucoin_account.clone()),
        namespace: "alpha".to_owned(),
    };
    let kucoin_call = ExecutionCall::GetTransfer(v1::GetTransferRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            venue_fresh: Some(true),
            whole_account: true,
            context: Some(Box::new(kucoin_context.clone())),
        }),
        account: Some(kucoin_account.clone()),
        transfer_id: Some(v1::get_transfer_request::TransferId::ExchangeTransferId(
            "transfer-123".to_owned(),
        )),
        asset: Some("USDT".to_owned()),
    });
    let mut fill_history = None;
    let failure = match kucoin
        .execute(
            CallScope::new("offline-kucoin-transfer-client", None)
                .with_execution_context(Some(&kucoin_context)),
            &kucoin_account,
            &kucoin_call,
            None,
            &mut fill_history,
            &NoRecordedOrders,
        )
        .await
    {
        Err(DispatchFailure::Operation(failure)) => failure,
        _ => panic!(
            "KuCoin transfer lookup did not return its documented unsupported-operation refusal"
        ),
    };
    match failure.failure {
        Some(v1::operation_failure::Failure::Unsupported(unsupported)) => {
            assert_eq!(
                unsupported.operation,
                v1::ExecutionOperation::TransferQuery as i32,
                "KuCoin refusal named another operation"
            );
        }
        _ => panic!("KuCoin transfer lookup returned another failure class"),
    }
}

/// Rule: Gate and Coinbase public execution validators admit documented order options and refuse unsupported combinations.
/// Owner: Gate and Coinbase execution adapters.
/// Interface: public `VenueExecution::validate` after each captured catalog is loaded.
/// Inputs: Spot and Futures limit/market requests with venue TIF, post-only, reduce-only, and position-side options.
/// Must observe: each documented option builds, KuCoin's no-execution boundary stays unique, and planted invalid combinations refuse.
/// Proof limit: validation and native plan construction only; no order is sent to a venue.
#[cfg(feature = "corpora")]
#[test]
fn gate_and_coinbase_validate_documented_order_options() {
    use exi_venues::venue::language::ExecutionCall;
    use p256::pkcs8::EncodePrivateKey;

    let gate_credentials = VenueCredentials {
        api_key: SecretValue::new("offline-gate-key".to_owned()),
        api_secret: SecretValue::new("offline-gate-secret".to_owned()),
        api_passphrase: None,
    };
    let gate_account = v1::AccountIdentity {
        venue: v1::ExiVenue::Gateio as i32,
        account_uid: "offline-gate-order-account".to_owned(),
    };
    let gate_config = config_for(
        v1::ExiVenue::Gateio,
        &gate_account.account_uid,
        gate_credentials,
        Url::parse("http://127.0.0.1:39472").expect("Gate test URL parses"),
    );
    let gate = execution_for(
        v1::ExiVenue::Gateio,
        &gate_config,
        &gate_account,
        WallClock::System,
    );

    let gate_spot = &CAPTURES[2];
    for constraint in [
        v1::OrderExecutionConstraint::Gtc,
        v1::OrderExecutionConstraint::Ioc,
        v1::OrderExecutionConstraint::Fok,
        v1::OrderExecutionConstraint::PostOnly,
    ] {
        let request = place_limit_request(
            gate_spot,
            captured_instrument(gate_spot),
            constraint,
            false,
            v1::PositionSide::OneWay,
        );
        assert!(
            gate.validate(&ExecutionCall::PlaceOrder(request)).is_ok(),
            "Gate Spot refused documented {constraint:?} limit orders"
        );
    }
    let mut gate_market_buy = place_limit_request(
        gate_spot,
        captured_instrument(gate_spot),
        v1::OrderExecutionConstraint::Ioc,
        false,
        v1::PositionSide::OneWay,
    );
    gate_market_buy.order_type = v1::OrderType::Market as i32;
    gate_market_buy.price = None;
    gate_market_buy.size = Some(v1::OrderSize {
        size: Some(v1::order_size::Size::QuoteQuantity(exact_decimal("25"))),
    });
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_market_buy))
            .is_ok(),
        "Gate Spot refused quote-sized IOC market buys"
    );
    let mut gate_market_sell = place_limit_request(
        gate_spot,
        captured_instrument(gate_spot),
        v1::OrderExecutionConstraint::Ioc,
        false,
        v1::PositionSide::OneWay,
    );
    gate_market_sell.order_type = v1::OrderType::Market as i32;
    gate_market_sell.price = None;
    gate_market_sell.side = v1::OrderSide::Sell as i32;
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_market_sell))
            .is_ok(),
        "Gate Spot refused base-sized IOC market sells"
    );
    let mut gate_spot_sell = place_limit_request(
        gate_spot,
        captured_instrument(gate_spot),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    gate_spot_sell.side = v1::OrderSide::Sell as i32;
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_spot_sell))
            .is_ok(),
        "Gate Spot refused documented limit sells"
    );
    let mut gate_bad_spot = place_limit_request(
        gate_spot,
        captured_instrument(gate_spot),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    gate_bad_spot.reduce_only = true;
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_bad_spot))
            .is_err(),
        "Gate Spot accepted reduce-only execution options"
    );

    let gate_futures = &CAPTURES[3];
    let gate_one_way = place_limit_request(
        gate_futures,
        captured_instrument(gate_futures),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_one_way))
            .is_ok(),
        "Gate Futures refused documented one-way orders"
    );
    let mut gate_market = place_limit_request(
        gate_futures,
        captured_instrument(gate_futures),
        v1::OrderExecutionConstraint::Ioc,
        false,
        v1::PositionSide::OneWay,
    );
    gate_market.order_type = v1::OrderType::Market as i32;
    gate_market.price = None;
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_market.clone()))
            .is_ok(),
        "Gate Futures refused documented IOC market orders"
    );
    gate_market.execution_constraint = Some(v1::OrderExecutionConstraint::Fok as i32);
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_market))
            .is_err(),
        "Gate Futures accepted FOK market orders"
    );
    let mut gate_long = place_limit_request(
        gate_futures,
        captured_instrument(gate_futures),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::Long,
    );
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_long.clone()))
            .is_ok(),
        "Gate Futures refused the documented long hedge leg"
    );
    gate_long.side = v1::OrderSide::Sell as i32;
    gate_long.position_side = v1::PositionSide::Short as i32;
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_long.clone()))
            .is_ok(),
        "Gate Futures refused the documented short hedge leg"
    );
    gate_long.side = v1::OrderSide::Buy as i32;
    gate_long.position_side = v1::PositionSide::Long as i32;
    gate_long.reduce_only = true;
    assert!(
        gate.validate(&ExecutionCall::PlaceOrder(gate_long))
            .is_err(),
        "Gate Futures accepted a signed size that cannot reduce the selected hedge leg"
    );

    let private_key =
        p256::SecretKey::from_slice(&[11_u8; 32]).expect("fixed Coinbase test scalar is valid");
    let pem = private_key
        .to_pkcs8_pem(p256::pkcs8::LineEnding::LF)
        .expect("Coinbase test key encodes as PKCS8 PEM")
        .to_string();
    let coinbase_credentials = VenueCredentials {
        api_key: SecretValue::new("organizations/offline-org/apiKeys/offline-key".to_owned()),
        api_secret: SecretValue::new(pem),
        api_passphrase: None,
    };
    let coinbase_account = v1::AccountIdentity {
        venue: v1::ExiVenue::Coinbase as i32,
        account_uid: "offline-coinbase-order-account".to_owned(),
    };
    let coinbase_config = config_for(
        v1::ExiVenue::Coinbase,
        &coinbase_account.account_uid,
        coinbase_credentials,
        Url::parse("http://127.0.0.1:39473").expect("Coinbase test URL parses"),
    );
    let coinbase = execution_for(
        v1::ExiVenue::Coinbase,
        &coinbase_config,
        &coinbase_account,
        WallClock::System,
    );

    let coinbase_spot = &CAPTURES[6];
    for constraint in [
        v1::OrderExecutionConstraint::Gtc,
        v1::OrderExecutionConstraint::Ioc,
        v1::OrderExecutionConstraint::Fok,
        v1::OrderExecutionConstraint::PostOnly,
    ] {
        let request = place_limit_request(
            coinbase_spot,
            captured_instrument(coinbase_spot),
            constraint,
            false,
            v1::PositionSide::OneWay,
        );
        assert!(
            coinbase
                .validate(&ExecutionCall::PlaceOrder(request))
                .is_ok(),
            "Coinbase Spot refused documented {constraint:?} limit orders"
        );
    }
    let mut coinbase_market = place_limit_request(
        coinbase_spot,
        captured_instrument(coinbase_spot),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    coinbase_market.order_type = v1::OrderType::Market as i32;
    coinbase_market.price = None;
    coinbase_market.execution_constraint = None;
    assert!(
        coinbase
            .validate(&ExecutionCall::PlaceOrder(coinbase_market))
            .is_ok(),
        "Coinbase Spot refused documented market orders"
    );
    let mut coinbase_spot_sell = place_limit_request(
        coinbase_spot,
        captured_instrument(coinbase_spot),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    coinbase_spot_sell.side = v1::OrderSide::Sell as i32;
    assert!(
        coinbase
            .validate(&ExecutionCall::PlaceOrder(coinbase_spot_sell))
            .is_ok(),
        "Coinbase Spot refused documented limit sells"
    );
    let mut coinbase_bad_spot = place_limit_request(
        coinbase_spot,
        captured_instrument(coinbase_spot),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    coinbase_bad_spot.reduce_only = true;
    assert!(
        coinbase
            .validate(&ExecutionCall::PlaceOrder(coinbase_bad_spot))
            .is_err(),
        "Coinbase Spot accepted reduce-only execution options"
    );

    let coinbase_futures = &CAPTURES[7];
    for constraint in [
        v1::OrderExecutionConstraint::Gtc,
        v1::OrderExecutionConstraint::Ioc,
        v1::OrderExecutionConstraint::Fok,
        v1::OrderExecutionConstraint::PostOnly,
    ] {
        let mut request = place_limit_request(
            coinbase_futures,
            captured_instrument(coinbase_futures),
            constraint,
            false,
            v1::PositionSide::OneWay,
        );
        request.side = v1::OrderSide::Sell as i32;
        assert!(
            coinbase
                .validate(&ExecutionCall::PlaceOrder(request))
                .is_ok(),
            "Coinbase Global refused documented {constraint:?} limit sells"
        );
    }
    let mut coinbase_future_market = place_limit_request(
        coinbase_futures,
        captured_instrument(coinbase_futures),
        v1::OrderExecutionConstraint::Gtc,
        false,
        v1::PositionSide::OneWay,
    );
    coinbase_future_market.order_type = v1::OrderType::Market as i32;
    coinbase_future_market.price = None;
    coinbase_future_market.execution_constraint = None;
    assert!(
        coinbase
            .validate(&ExecutionCall::PlaceOrder(coinbase_future_market))
            .is_ok(),
        "Coinbase Global refused documented market futures orders"
    );
    let mut coinbase_reduce = place_limit_request(
        coinbase_futures,
        captured_instrument(coinbase_futures),
        v1::OrderExecutionConstraint::Gtc,
        true,
        v1::PositionSide::OneWay,
    );
    assert!(
        coinbase
            .validate(&ExecutionCall::PlaceOrder(coinbase_reduce.clone()))
            .is_ok(),
        "Coinbase Global refused documented reduce-only futures limits"
    );
    coinbase_reduce.position_side = v1::PositionSide::Long as i32;
    assert!(
        coinbase
            .validate(&ExecutionCall::PlaceOrder(coinbase_reduce))
            .is_err(),
        "Coinbase Global accepted an unsupported hedge-mode position side"
    );
}

/// Rule: a Gate Spot order notification decodes the documented private order fields.
/// Owner: the Gate private connector and its public `PrivateDecoder` interface.
/// Input: Gate's retained Spot catalog and `spot.orders` example from the official Spot WebSocket reference.
/// Must observe: one order event with the stated native id, instrument, side, price, quantity, and source time.
/// Proof limit: documented payload mapping only; no authenticated subscription or account acceptance.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn gate_spot_order_notification_matches_its_documented_payload() {
    let frame = decode_gate_spot_frame(gate_spot_order_update().as_bytes());
    assert_eq!(
        frame.events.len(),
        1,
        "Gate Spot order notification did not publish one order"
    );
    let event = &frame.events[0];
    match event
        .payload
        .payload
        .as_ref()
        .expect("Gate order event has a payload")
    {
        v1::private_event_payload::Payload::Order(order) => {
            let reference = order
                .order
                .as_ref()
                .expect("Gate order retains its identity");
            assert_eq!(
                reference.exchange_order_id.as_deref(),
                Some("30784435"),
                "Gate order id changed"
            );
            assert_eq!(
                reference
                    .instrument
                    .as_ref()
                    .map(|instrument| instrument.venue_symbol.as_str()),
                Some("BTCUSDT"),
                "Gate order symbol mapping changed"
            );
            assert_eq!(
                order.side,
                Some(v1::OrderSide::Sell as i32),
                "Gate order side changed"
            );
            assert_eq!(
                order.price.as_ref().map(decimal_text).as_deref(),
                Some("10001"),
                "Gate order price changed"
            );
        }
        _ => panic!("Gate Spot order notification produced a different private event family"),
    }
}

/// Gate's documented `spot.orders` update: one resting limit sell.
#[cfg(feature = "corpora")]
fn gate_spot_order_update() -> String {
    exi_test::corpora::read_to_string(
        "private/gate-spot-order-update-20261122/spot-order-update.body",
    )
}

/// Decodes one Gate Spot private frame through Gate's private connector, built over Gate's
/// retained Spot catalog without venue contact.
#[cfg(feature = "corpora")]
fn decode_gate_spot_frame(payload: &[u8]) -> exi_venues::DecodedPrivateFrame {
    captured_instrument(&CAPTURES[2]);
    let credentials = VenueCredentials {
        api_key: SecretValue::new("offline-gate-key".to_owned()),
        api_secret: SecretValue::new("offline-gate-secret".to_owned()),
        api_passphrase: None,
    };
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Gateio as i32,
        account_uid: "offline-gate-account".to_owned(),
    };
    let origin = Url::parse("http://127.0.0.1:39471").expect("Gate loopback REST URL parses");
    let config = config_for(
        v1::ExiVenue::Gateio,
        &account.account_uid,
        credentials.clone(),
        origin,
    );
    let authority = RestAuthority::new_with_authenticated_accounts(
        std::slice::from_ref(&config),
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        std::slice::from_ref(&account),
        SafetyReservations::default(),
        WallClock::System,
    )
    .expect("Gate private decoder authority builds without venue contact");
    let connector = venue_registry::venue(v1::ExiVenue::Gateio)
        .expect("Gate adapter is registered")
        .private_connector(
            &config,
            &credentials,
            reqwest::Client::new(),
            authority,
            registrations(),
        )
        .expect("Gate private connector builds without venue contact");
    let source = connector
        .sources()
        .iter()
        .copied()
        .find(|source| source.wallet == v1::WalletKind::Spot)
        .expect("Gate private connector declares its Spot source");
    let mut decoder = connector.decoder(&account);
    let scope = v1::ExecutionAccountScope {
        account: Some(account),
        wallet: v1::WalletKind::Spot as i32,
    };
    match decoder
        .decode(&scope, source, payload, None)
        .unwrap_or_else(|error| panic!("Gate Spot order notification was not decoded: {error}"))
    {
        exi_venues::PrivateFrameOutcome::Data(frame) => frame,
        exi_venues::PrivateFrameOutcome::SessionInvalidated { .. } => {
            panic!("Gate order update invalidated its private session")
        }
    }
}

/// Rule: a Gate market order row carries no price and no time in force, though Gate states a
/// Spot market order with `ioc` or `fok`.
/// Owner: Gate order decoder, shared by order reads, open orders, command answers and order
/// events.
/// Interface: the Gate private connector's public `PrivateDecoder`, for `spot.orders`.
/// Inputs: Gate's documented `spot.orders` update with `type` set to `market` and
/// `time_in_force` to `ioc` or `fok`, the only values Gate's Spot order model admits for a
/// market order, and its price left out, 0 or as documented; as a sell and as a buy.
/// Must observe: one MARKET order with no price and no constraint, the row's IDs and side, a sell
/// sized in the base asset and a buy in the quote asset, as Gate's `amount` states. Controls: the
/// documented limit row keeps its price and GTC; an undocumented order type stays refused.
/// Proof limit: decoding only, of a documented shape with documented-rule substitutions. Gate
/// documents no price for a Spot market order, so no price form is observed; no market row is.
/// Sources: https://github.com/gateio/gateapi-python/blob/master/docs/Order.md
/// https://www.gate.com/docs/developers/apiv4/ws/en/
#[cfg(feature = "corpora")]
#[tokio::test]
async fn gate_market_order_rows_carry_no_price_or_time_in_force() {
    let documented: serde_json::Value =
        serde_json::from_str(&gate_spot_order_update()).expect("the documented update parses");
    let row = &documented["result"][0];
    let decode = |changes: &[(&str, Option<&str>)]| {
        let mut frame = documented.clone();
        for (key, value) in changes {
            match value {
                Some(value) => frame["result"][0][*key] = (*value).into(),
                None => {
                    frame["result"][0]
                        .as_object_mut()
                        .expect("the documented row is an object")
                        .remove(*key);
                }
            }
        }
        decode_gate_spot_frame(&serde_json::to_vec(&frame).expect("the frame encodes"))
    };
    for time_in_force in ["ioc", "fok"] {
        for price in [None, Some("0"), row["price"].as_str()] {
            for (side, expected_side) in
                [("sell", v1::OrderSide::Sell), ("buy", v1::OrderSide::Buy)]
            {
                let case = format!("{side} market {time_in_force} at price {price:?}");
                let frame = decode(&[
                    ("type", Some("market")),
                    ("time_in_force", Some(time_in_force)),
                    ("price", price),
                    ("side", Some(side)),
                ]);
                assert!(frame.rejected.is_empty(), "{case}: {:?}", frame.rejected);
                let [event] = frame.events.as_slice() else {
                    panic!("{case}: the update must yield one order event")
                };
                let Some(v1::private_event_payload::Payload::Order(order)) = &event.payload.payload
                else {
                    panic!("{case}: the update must yield an order fact")
                };
                order
                    .validate_contract()
                    .unwrap_or_else(|error| panic!("{case}: {error}"));
                let reference = order.order.as_ref().expect("an order reference");
                assert_eq!(
                    (
                        reference.exchange_order_id.as_deref(),
                        reference.client_order_id.as_deref()
                    ),
                    (row["id"].as_str(), Some("abc")),
                    "{case} IDs"
                );
                assert_eq!(
                    (
                        order.order_type,
                        order.price.as_ref(),
                        order.execution_constraint
                    ),
                    (Some(v1::OrderType::Market as i32), None, None),
                    "{case} states no price or time in force"
                );
                assert_eq!(order.side, Some(expected_side as i32), "{case} side");
                let amount = row["amount"].as_str();
                let size = match order
                    .original_size
                    .as_ref()
                    .and_then(|size| size.size.as_ref())
                {
                    Some(v1::order_size::Size::BaseQuantity(value)) => {
                        ("base", decimal_text(value))
                    }
                    Some(v1::order_size::Size::QuoteQuantity(value)) => {
                        ("quote", decimal_text(value))
                    }
                    None => panic!("{case} states no size"),
                };
                let unit = if side == "buy" { "quote" } else { "base" };
                assert_eq!(
                    (size.0, Some(size.1.as_str())),
                    (unit, amount),
                    "{case} size"
                );
            }
        }
    }

    let limit = decode(&[]);
    let Some(v1::private_event_payload::Payload::Order(limit)) = limit
        .events
        .first()
        .and_then(|event| event.payload.payload.as_ref())
    else {
        panic!("the documented limit row must yield an order fact")
    };
    assert_eq!(
        (
            limit.order_type,
            limit.price.as_ref().map(decimal_text).as_deref(),
            limit.execution_constraint
        ),
        (
            Some(v1::OrderType::Limit as i32),
            row["price"].as_str(),
            Some(v1::OrderExecutionConstraint::Gtc as i32)
        ),
        "the documented limit row keeps its price and time in force"
    );
    let undocumented = decode(&[("type", Some("stop"))]);
    assert!(
        undocumented.events.is_empty() && undocumented.rejected.len() == 1,
        "an undocumented order type stays refused: {:?}",
        undocumented.rejected
    );
}

/// Rule: Coinbase CDP REST and WebSocket JWTs bind their documented claims and carry a valid ES256 signature.
/// Owner: Coinbase CDP authentication adapter.
/// Interface: public `CdpSigner` methods and `global_token_exchange`.
/// Inputs: deterministic P-256 test key, exact REST method/host/path, WebSocket time, and a fixed gateway request id.
/// Must observe: expected claims and URI, a verifiable signature over the exact encoded JWT bytes, and the global auth request fields.
/// Proof limit: JWT construction only; no key permission, gateway authentication, or account access.
#[test]
fn coinbase_signs_the_documented_jwt_bytes_for_both_lanes() {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use p256::ecdsa::signature::Verifier;
    use p256::ecdsa::{Signature, VerifyingKey};
    use p256::pkcs8::{EncodePrivateKey, LineEnding};

    let private_key =
        p256::SecretKey::from_slice(&[7_u8; 32]).expect("fixed P-256 test scalar is valid");
    let pem = private_key
        .to_pkcs8_pem(LineEnding::LF)
        .expect("test key encodes as PKCS8 PEM")
        .to_string();
    let key_id = "organizations/offline-org/apiKeys/offline-key";
    let credentials = VenueCredentials {
        api_key: SecretValue::new(key_id.to_owned()),
        api_secret: SecretValue::new(pem),
        api_passphrase: None,
    };
    let signer = venue_registry::coinbase::authentication::CdpSigner::new(&credentials)
        .expect("Coinbase signer accepts the deterministic P-256 test key");
    let now_s = 1_700_000_000_i64;
    let url = Url::parse("https://api.coinbase.com/api/v3/brokerage/orders")
        .expect("Coinbase test URL parses");
    let rest_token = signer
        .spot_rest("GET", &url, now_s)
        .expect("Coinbase signs the REST URI");
    let websocket_token = signer
        .spot_websocket(now_s)
        .expect("Coinbase signs the WebSocket claims");
    let verifying_key = VerifyingKey::from(private_key.public_key());
    for (token, expected_uri) in [
        (
            rest_token.expose_secret(),
            Some("GET api.coinbase.com/api/v3/brokerage/orders"),
        ),
        (websocket_token.expose_secret(), None),
    ] {
        let parts = token.split('.').collect::<Vec<_>>();
        assert_eq!(parts.len(), 3, "Coinbase token is not a three-part JWT");
        let header_bytes = URL_SAFE_NO_PAD
            .decode(parts[0])
            .expect("JWT header uses Base64URL");
        let claim_bytes = URL_SAFE_NO_PAD
            .decode(parts[1])
            .expect("JWT claims use Base64URL");
        let header: serde_json::Value =
            serde_json::from_slice(&header_bytes).expect("JWT header is JSON");
        let claims: serde_json::Value =
            serde_json::from_slice(&claim_bytes).expect("JWT claims are JSON");
        assert_eq!(header["alg"], "ES256", "Coinbase JWT algorithm changed");
        assert_eq!(header["kid"], key_id, "Coinbase JWT key identity changed");
        assert_eq!(
            header["nonce"].as_str().map(str::len),
            Some(32),
            "Coinbase JWT nonce is not 16 random bytes"
        );
        assert_eq!(claims["sub"], key_id, "Coinbase JWT subject changed");
        assert_eq!(claims["iss"], "cdp", "Coinbase JWT issuer changed");
        assert_eq!(claims["nbf"], now_s, "Coinbase JWT not-before time changed");
        assert_eq!(claims["exp"], now_s + 120, "Coinbase JWT expiry changed");
        assert_eq!(
            claims.get("uri").and_then(serde_json::Value::as_str),
            expected_uri,
            "Coinbase JWT URI binding changed"
        );
        let signature_bytes = URL_SAFE_NO_PAD
            .decode(parts[2])
            .expect("JWT signature uses Base64URL");
        let signature =
            Signature::from_slice(&signature_bytes).expect("JWT signature is fixed-width ES256");
        let signing_bytes = format!("{}.{}", parts[0], parts[1]);
        verifying_key
            .verify(signing_bytes.as_bytes(), &signature)
            .expect("Coinbase ES256 signature covers the exact encoded header and claims");
    }
    let exchange: serde_json::Value = serde_json::from_str(
        venue_registry::coinbase::authentication::global_token_exchange(&websocket_token, 9)
            .expose_secret(),
    )
    .expect("Coinbase global auth exchange body is JSON");
    assert_eq!(exchange["id"], 9, "Coinbase global auth request id changed");
    assert_eq!(
        exchange["method"], "public/auth",
        "Coinbase global auth method changed"
    );
    assert_eq!(
        exchange["params"]["token"],
        websocket_token.expose_secret(),
        "Coinbase global auth exchange changed the signed token"
    );
}

/// Rule: Coinbase's documented private user order payload decodes after its session binds the native portfolio.
/// Owner: Coinbase's private connector, session, and private decoder.
/// Interface: public `PrivateConnector::spawn` and `PrivateDecoder::decode` on loopback HTTP/WebSocket endpoints.
/// Inputs: a deterministic test key, documented key-permissions shape, subscription acknowledgement, and an AsyncAPI user-order payload.
/// Must observe: the source becomes ready and publishes the order with its venue id, portfolio, status, and registered namespace.
/// Proof limit: local handshake and payload mapping only; no CDP key authentication or account access.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn coinbase_private_user_order_decodes_after_loopback_portfolio_binding() {
    use exi_venues::venue::private_runner::PrivateSourceEvent;
    use p256::pkcs8::EncodePrivateKey;

    let private_key =
        p256::SecretKey::from_slice(&[9_u8; 32]).expect("fixed Coinbase test scalar is valid");
    let pem = private_key
        .to_pkcs8_pem(p256::pkcs8::LineEnding::LF)
        .expect("Coinbase test key encodes as PKCS8 PEM")
        .to_string();
    let key_id = "organizations/offline-org/apiKeys/offline-key";
    let _instrument = captured_instrument(&CAPTURES[6]);
    let credentials = VenueCredentials {
        api_key: SecretValue::new(key_id.to_owned()),
        api_secret: SecretValue::new(pem),
        api_passphrase: None,
    };
    let (rest_origin, rest_server) =
        serve_http_once(r#"{"portfolio_uuid":"offline-portfolio"}"#).await;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Coinbase private WebSocket binds to loopback");
    let ws_address = listener
        .local_addr()
        .expect("Coinbase loopback WebSocket has an address");
    let ws_url =
        Url::parse(&format!("ws://{ws_address}")).expect("Coinbase loopback WebSocket URL parses");
    let user_payload = serde_json::json!({
        "channel": "user",
        "timestamp": "2022-12-25T09:30:59.123456Z",
        "sequence_num": 42,
        "events": [{
            "orders": [{
                "order_id": "order-example-1",
                "client_order_id": "cb_a1_ETHUSD_t0123456789abcdef",
                "product_id": "ETH-USD",
                "retail_portfolio_id": "offline-portfolio",
                "order_type": "LIMIT",
                "status": "OPEN",
                "cumulative_quantity": "0.01"
            }]
        }]
    })
    .to_string();
    let websocket_server = serve_coinbase_user_websocket(listener, user_payload).await;

    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Coinbase as i32,
        account_uid: "offline-coinbase-account".to_owned(),
    };
    let mut config = config_for(
        v1::ExiVenue::Coinbase,
        &account.account_uid,
        credentials.clone(),
        rest_origin,
    );
    let mut endpoints = config
        .endpoints_override
        .clone()
        .expect("Coinbase test endpoints are explicit");
    endpoints.spot_private_ws = ws_url;
    config.endpoints_override = Some(endpoints);
    let authority = RestAuthority::new_with_authenticated_accounts(
        std::slice::from_ref(&config),
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        std::slice::from_ref(&account),
        SafetyReservations::default(),
        WallClock::System,
    )
    .expect("Coinbase test REST authority builds without venue contact");
    let connector = venue_registry::venue(v1::ExiVenue::Coinbase)
        .expect("Coinbase adapter is registered")
        .private_connector(
            &config,
            &credentials,
            reqwest::Client::new(),
            authority,
            registrations(),
        )
        .expect("Coinbase private connector builds with a deterministic test key");
    let source = connector
        .sources()
        .iter()
        .copied()
        .find(|source| source.wallet == v1::WalletKind::Spot)
        .expect("Coinbase private connector declares Advanced Trade Spot");
    let (event_sender, mut events) = tokio::sync::mpsc::channel(8);
    let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
    let mut workers = connector.spawn(
        &[source],
        account.clone(),
        "offline-coinbase-client".to_owned(),
        event_sender,
        shutdown_receiver,
    );
    let mut decoder = connector.decoder(&account);
    let scope = v1::ExecutionAccountScope {
        account: Some(account),
        wallet: v1::WalletKind::Spot as i32,
    };

    match events
        .recv()
        .await
        .expect("Coinbase private source emits readiness")
    {
        PrivateSourceEvent::Ready {
            source: ready_source,
            ..
        } => assert_eq!(
            ready_source, source,
            "Coinbase readiness names the Advanced Trade source"
        ),
        PrivateSourceEvent::SourceUnavailable { .. }
        | PrivateSourceEvent::AuthenticationRefused { .. } => {
            panic!("Coinbase loopback private source did not become ready")
        }
        _ => panic!("Coinbase private source emitted a frame before readiness"),
    }
    let payload = match events
        .recv()
        .await
        .expect("Coinbase private source emits the documented user order")
    {
        PrivateSourceEvent::Frame {
            source: frame_source,
            payload,
            authoritative_fill,
            ..
        } => {
            assert_eq!(
                frame_source, source,
                "Coinbase order came from another private source"
            );
            (payload, authoritative_fill)
        }
        _ => panic!("Coinbase private source did not deliver the documented user order"),
    };
    let decoded = decoder
        .decode(&scope, source, &payload.0, payload.1.as_deref())
        .unwrap_or_else(|error| panic!("Coinbase documented user order did not decode: {error}"));
    let frame = match decoded {
        exi_venues::PrivateFrameOutcome::Data(frame) => frame,
        exi_venues::PrivateFrameOutcome::SessionInvalidated { .. } => {
            panic!("Coinbase user order invalidated its private source")
        }
    };
    assert_eq!(
        frame.events.len(),
        1,
        "Coinbase user order did not produce one order event; rejected rows: {:?}",
        frame.rejected
    );
    match frame.events[0]
        .payload
        .payload
        .as_ref()
        .expect("Coinbase user order has a payload")
    {
        v1::private_event_payload::Payload::Order(order) => {
            let reference = order
                .order
                .as_ref()
                .expect("Coinbase order retains its identity");
            assert_eq!(
                reference.exchange_order_id.as_deref(),
                Some("order-example-1"),
                "Coinbase order id changed"
            );
            assert_eq!(
                reference
                    .instrument
                    .as_ref()
                    .map(|instrument| instrument.venue_symbol.as_str()),
                Some("ETHUSD"),
                "Coinbase product mapping changed"
            );
            assert_eq!(
                order.namespace.as_deref(),
                Some("alpha"),
                "Coinbase order namespace changed"
            );
            assert_eq!(
                order.venue_status.as_deref(),
                Some("OPEN"),
                "Coinbase order status changed"
            );
        }
        _ => panic!("Coinbase user channel order decoded as another private event"),
    }

    rest_server
        .await
        .expect("Coinbase loopback key-permissions request completes");
    shutdown_sender
        .send(true)
        .expect("Coinbase source shutdown is observed");
    while workers.join_next().await.is_some() {}
    websocket_server
        .await
        .expect("Coinbase loopback WebSocket session closes");
}

/// The Binance Spot WebSocket API peer for the private-path case. It judges the
/// signed `userDataStream.subscribe.signature` request against an independent
/// HMAC and answers it. It sends the first frame and a ping, reads the client's
/// answer to the ping, sends the other frames and closes. It returns the
/// answer's payload.
async fn serve_binance_spot_user_stream(
    listener: TcpListener,
    api_key: &'static str,
    api_secret: &'static str,
    frames: Vec<String>,
    ping: &'static [u8],
) -> tokio::task::JoinHandle<Vec<u8>> {
    use exi_venues::venue::hmac_sha256;
    use tokio_tungstenite::tungstenite::{Bytes, Message};

    tokio::spawn(async move {
        let (stream, _) = listener
            .accept()
            .await
            .expect("Binance Spot private connector reaches the loopback WebSocket API");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("loopback accepts the Binance WebSocket handshake");
        let request: serde_json::Value = match socket
            .next()
            .await
            .expect("Binance sends its user data subscription")
            .expect("the subscription message is valid")
        {
            Message::Text(text) => {
                serde_json::from_str(&text).expect("the Binance subscription is JSON")
            }
            other => panic!("Binance sent {other:?} before its subscription"),
        };
        assert_eq!(
            request["method"], "userDataStream.subscribe.signature",
            "Binance subscribed with another method"
        );
        let params = request["params"]
            .as_object()
            .expect("the subscription carries its parameters");
        assert_eq!(
            params.keys().map(String::as_str).collect::<BTreeSet<_>>(),
            BTreeSet::from(["apiKey", "signature", "timestamp"]),
            "the signed subscription's parameters changed"
        );
        assert_eq!(params["apiKey"], api_key, "Binance signed another key");
        let timestamp = params["timestamp"]
            .as_i64()
            .expect("the signed timestamp is an integer");
        let signed = format!("apiKey={api_key}&timestamp={timestamp}");
        assert_eq!(
            params["signature"],
            hex(&hmac_sha256(api_secret.as_bytes(), signed.as_bytes())),
            "the subscription's signature is not the HMAC of its documented payload"
        );
        socket
            .send(Message::text(
                serde_json::json!({"id": request["id"], "status": 200, "result": {"subscriptionId": 0}})
                    .to_string(),
            ))
            .await
            .expect("loopback answers the subscription");
        let mut frames = frames.into_iter();
        socket
            .send(Message::text(
                frames.next().expect("the case sends a first frame"),
            ))
            .await
            .expect("loopback sends the first user data frame");
        socket
            .send(Message::Ping(Bytes::from_static(ping)))
            .await
            .expect("loopback sends a ping");
        let pong = match socket
            .next()
            .await
            .expect("Binance answers the ping")
            .expect("the answer is a valid message")
        {
            Message::Pong(payload) => payload.to_vec(),
            other => panic!("Binance answered the ping with {other:?}"),
        };
        for frame in frames {
            socket
                .send(Message::text(frame))
                .await
                .expect("loopback sends a user data frame");
        }
        socket
            .close(None)
            .await
            .expect("loopback closes the session");
        while let Some(Ok(_)) = socket.next().await {}
        pong
    })
}

/// Rule: Binance Spot's private session subscribes with its signed request, forwards every user
/// data frame byte for byte, a frame larger than the WebSocket read buffer included, answers a
/// ping with its payload, and ends on the venue's close without a credential refusal.
/// Owner: Binance's private connector and worker, and the shared private-message forwarding.
/// Interface: public `PrivateConnector::spawn` and `PrivateDecoder::decode` on a loopback
/// WebSocket API endpoint.
/// Inputs: a deterministic test key; the documented subscription answer; an `executionReport`
/// in Binance's documented shape; a ping; the documented `outboundAccountPosition`; the same
/// event with 4,000 balances, over 128 KiB in one text frame; a close.
/// Must observe: the signature equals an independent HMAC; the source becomes ready; the three
/// frames arrive unchanged and decode to the order and its balance facts; the pong carries the
/// ping's payload and the session goes on after it; the close ends the session as a lost
/// connection.
/// Proof limit: the WebSocket session and frame mapping only; no Binance authentication, order
/// or account access. Orders go over REST, which this case does not touch.
/// Sources: https://developers.binance.com/docs/binance-spot-api-docs/websocket-api/user-data-stream-requests
/// https://developers.binance.com/docs/binance-spot-api-docs/user-data-stream
#[tokio::test]
async fn binance_spot_private_session_forwards_user_data_over_loopback() {
    use exi_venues::venue::private_runner::PrivateSourceEvent;
    use v1::private_event_payload::Payload;

    const API_KEY: &str = "offline-binance-key";
    const API_SECRET: &str = "offline-binance-secret";
    const PING: &[u8] = b"offline-binance-ping";
    const EXECUTION_REPORT: &str = r#"{"subscriptionId":0,"event":{"e":"executionReport","E":1499405658658,"s":"ETHBTC","c":"offline-order-1","S":"BUY","o":"LIMIT","f":"GTC","q":"1.00000000","p":"0.10264410","P":"0.00000000","F":"0.00000000","g":-1,"C":"","x":"NEW","X":"NEW","r":"NONE","i":4293153,"l":"0.00000000","z":"0.00000000","L":"0.00000000","n":"0","N":null,"T":1499405658657,"t":-1,"w":true,"m":false,"O":1499405658657,"Z":"0.00000000","Y":"0.00000000","Q":"0.00000000","V":"NONE"}}"#;
    const ACCOUNT_POSITION: &str = r#"{"subscriptionId":0,"event":{"e":"outboundAccountPosition","E":1564034571105,"u":1564034571073,"B":[{"a":"ETH","f":"10000.000000","l":"0.000000"}]}}"#;
    const LARGE_BALANCES: usize = 4_000;
    let balances: Vec<serde_json::Value> = (0..LARGE_BALANCES)
        .map(|index| serde_json::json!({"a": format!("A{index:04}"), "f": "1.00000000", "l": "0.00000000"}))
        .collect();
    let large_position = serde_json::json!({
        "subscriptionId": 0,
        "event": {"e": "outboundAccountPosition", "E": 1564034571105_i64, "u": 1564034571073_i64, "B": balances}
    })
    .to_string();
    assert!(
        large_position.len() > 128 * 1024,
        "the large frame must exceed the WebSocket read buffer"
    );
    let frames = vec![
        EXECUTION_REPORT.to_owned(),
        ACCOUNT_POSITION.to_owned(),
        large_position,
    ];

    let credentials = VenueCredentials {
        api_key: SecretValue::new(API_KEY.to_owned()),
        api_secret: SecretValue::new(API_SECRET.to_owned()),
        api_passphrase: None,
    };
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Binance private WebSocket binds to loopback");
    let ws_url = Url::parse(&format!(
        "ws://{}",
        listener
            .local_addr()
            .expect("Binance loopback WebSocket has an address")
    ))
    .expect("Binance loopback WebSocket URL parses");
    let websocket_server =
        serve_binance_spot_user_stream(listener, API_KEY, API_SECRET, frames.clone(), PING).await;

    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "offline-binance-account".to_owned(),
    };
    let mut config = config_for(
        v1::ExiVenue::Binance,
        &account.account_uid,
        credentials.clone(),
        Url::parse("http://127.0.0.1:9").expect("unused REST origin parses"),
    );
    let mut endpoints = config
        .endpoints_override
        .clone()
        .expect("Binance test endpoints are explicit");
    endpoints.spot_private_ws = ws_url;
    config.endpoints_override = Some(endpoints);
    let authority = authority_for(&config, &account, WallClock::System);
    let connector = venue_registry::venue(v1::ExiVenue::Binance)
        .expect("Binance adapter is registered")
        .private_connector(
            &config,
            &credentials,
            reqwest::Client::new(),
            authority,
            registrations(),
        )
        .expect("Binance private connector builds with a deterministic test key");
    let source = connector
        .sources()
        .iter()
        .copied()
        .find(|source| source.wallet == v1::WalletKind::Spot)
        .expect("Binance private connector declares its Spot source");
    let (event_sender, mut events) = tokio::sync::mpsc::channel(8);
    let (shutdown_sender, shutdown_receiver) = tokio::sync::watch::channel(false);
    let mut workers = connector.spawn(
        &[source],
        account.clone(),
        "offline-binance-client".to_owned(),
        event_sender,
        shutdown_receiver,
    );
    let mut decoder = connector.decoder(&account);
    let scope = v1::ExecutionAccountScope {
        account: Some(account),
        wallet: v1::WalletKind::Spot as i32,
    };

    match events
        .recv()
        .await
        .expect("Binance private source emits readiness")
    {
        PrivateSourceEvent::Ready {
            source: ready_source,
            generation: 1,
        } => assert_eq!(
            ready_source, source,
            "Binance readiness names the Spot source"
        ),
        _ => panic!("Binance Spot private source did not become ready first"),
    }
    let mut decoded = Vec::new();
    for frame in &frames {
        let payload = match events
            .recv()
            .await
            .expect("Binance private source forwards every user data frame")
        {
            PrivateSourceEvent::Frame {
                source: frame_source,
                payload,
                ..
            } => {
                assert_eq!(
                    frame_source, source,
                    "a user data frame came from another source"
                );
                payload
            }
            _ => panic!("Binance private source did not forward a user data frame"),
        };
        assert!(
            payload == frame.as_bytes(),
            "Binance forwarded {} bytes for a {}-byte user data frame, or changed them",
            payload.len(),
            frame.len()
        );
        let exi_venues::PrivateFrameOutcome::Data(frame) = decoder
            .decode(&scope, source, &payload, None)
            .unwrap_or_else(|error| panic!("a documented user data frame did not decode: {error}"))
        else {
            panic!("a user data frame invalidated the Spot source")
        };
        assert!(
            frame.rejected.is_empty(),
            "a user data frame was rejected: {:?}",
            frame.rejected
        );
        decoded.push(frame.events);
    }
    let [report, position, large] = decoded.as_slice() else {
        unreachable!("three frames were decoded")
    };
    let [order] = report.as_slice() else {
        panic!("the executionReport must yield one order event")
    };
    let Some(Payload::Order(order)) = &order.payload.payload else {
        panic!("the executionReport must yield an order fact")
    };
    assert_eq!(
        order
            .order
            .as_ref()
            .and_then(|order| order.exchange_order_id.as_deref()),
        Some("4293153"),
        "the executionReport's order id changed"
    );
    let [balance] = position.as_slice() else {
        panic!("the outboundAccountPosition must yield one balance event")
    };
    let Some(Payload::BalanceUpdate(balance)) = &balance.payload.payload else {
        panic!("the outboundAccountPosition must yield a balance fact")
    };
    assert_eq!(balance.asset, "ETH", "the balance's asset changed");
    assert_eq!(
        large.len(),
        LARGE_BALANCES,
        "the large outboundAccountPosition lost balances"
    );
    match events
        .recv()
        .await
        .expect("Binance private source reports the venue's close")
    {
        PrivateSourceEvent::ConnectionLost {
            source: lost_source,
            generation: 1,
        } => assert_eq!(lost_source, source, "the close ended another source"),
        _ => panic!("the venue's close did not end the session as a lost connection"),
    }

    shutdown_sender
        .send(true)
        .expect("Binance source shutdown is observed");
    while workers.join_next().await.is_some() {}
    assert_eq!(
        websocket_server
            .await
            .expect("Binance loopback WebSocket session closes"),
        PING,
        "Binance's pong does not carry the ping's payload"
    );
}

/// Rule: Coinbase's documented key-permissions and account responses become the stated portfolio and balance facts.
/// Owner: Coinbase Advanced Trade REST execution adapter.
/// Interface: public `VenueExecution::execute` against the two loopback REST responses it reads.
/// Inputs: the official `portfolio_uuid` shape and the documented List Accounts balance fields.
/// Must observe: native portfolio binding, ETH free and held amounts, and both documented REST paths.
/// Proof limit: REST decoding and request routing only; no Coinbase authentication or account effect.
#[tokio::test]
async fn coinbase_decodes_documented_portfolio_and_balance_responses() {
    use exi_venues::venue::language::{CallScope, ExecutionCall, ExecutionReply};
    use p256::pkcs8::EncodePrivateKey;

    let private_key =
        p256::SecretKey::from_slice(&[13_u8; 32]).expect("fixed Coinbase test scalar is valid");
    let pem = private_key
        .to_pkcs8_pem(p256::pkcs8::LineEnding::LF)
        .expect("Coinbase test key encodes as PKCS8 PEM")
        .to_string();
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Coinbase as i32,
        account_uid: "offline-coinbase-balance-account".to_owned(),
    };
    let credentials = VenueCredentials {
        api_key: SecretValue::new("organizations/offline-org/apiKeys/offline-key".to_owned()),
        api_secret: SecretValue::new(pem),
        api_passphrase: None,
    };
    let (origin, server) = serve_http_sequence(vec![
        r#"{"portfolio_uuid":"offline-portfolio","can_trade":true,"can_view":true}"#,
        r#"{"accounts":[{"uuid":"06794a50-8922-be73-5e3b-7ced19b37e1e","name":"ETH Wallet","currency":"ETH","available_balance":{"value":"0.08","currency":"ETH"},"default":true,"active":true,"type":"ACCOUNT_TYPE_CRYPTO","ready":true,"hold":{"value":"0.02","currency":"ETH"},"retail_portfolio_id":"offline-portfolio","platform":"ACCOUNT_PLATFORM_CONSUMER"}],"has_next":false,"cursor":""}"#,
    ])
    .await;
    let config = config_for(
        v1::ExiVenue::Coinbase,
        &account.account_uid,
        credentials,
        origin,
    );
    let execution = execution_for(v1::ExiVenue::Coinbase, &config, &account, WallClock::System);
    let context = v1::ExecutionContext {
        account: Some(account.clone()),
        namespace: "alpha".to_owned(),
    };
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Spot as i32,
    };
    let call = ExecutionCall::GetBalances(v1::GetBalancesRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            venue_fresh: Some(true),
            whole_account: true,
            context: Some(Box::new(context.clone())),
        }),
        account_scope: Some(scope),
        assets: vec!["ETH".to_owned()],
    });
    let mut fill_history = None;
    let reply = match execution
        .execute(
            CallScope::new("offline-coinbase-client", None).with_execution_context(Some(&context)),
            &account,
            &call,
            None,
            &mut fill_history,
            &NoRecordedOrders,
        )
        .await
    {
        Ok(reply) => reply,
        Err(_) => panic!("Coinbase documented balance responses did not decode"),
    };
    let balances = match reply {
        ExecutionReply::GetBalances(result) => match result.outcome {
            Some(v1::get_balances_result::Outcome::Batch(batch)) => batch.balances,
            _ => panic!("Coinbase balance response did not produce a batch"),
        },
        _ => panic!("Coinbase returned another operation result for GetBalances"),
    };
    assert_eq!(
        balances.len(),
        1,
        "Coinbase documented account list lost the ETH balance"
    );
    assert_eq!(balances[0].asset, "ETH", "Coinbase balance asset changed");
    match balances[0]
        .balance
        .as_ref()
        .expect("Coinbase balance has a Spot balance")
    {
        v1::balance_record::Balance::Spot(spot) => {
            assert_eq!(
                spot.free.as_ref().map(decimal_text).as_deref(),
                Some("0.08"),
                "Coinbase available balance changed"
            );
            assert_eq!(
                spot.locked.as_ref().map(decimal_text).as_deref(),
                Some("0.02"),
                "Coinbase held balance changed"
            );
        }
        _ => panic!("Coinbase Advanced Trade account became another wallet type"),
    }
    let requests = server
        .await
        .expect("Coinbase loopback REST sequence finishes");
    let paths = requests
        .iter()
        .map(|request| request_parts(request).0.to_owned())
        .collect::<Vec<_>>();
    assert!(
        paths[0].contains("/api/v3/brokerage/key_permissions"),
        "Coinbase portfolio binding route changed: {}",
        paths[0]
    );
    assert!(
        paths[1].starts_with("GET /api/v3/brokerage/accounts?limit=250 "),
        "Coinbase balance route or page size changed"
    );
}

/// Rule: a complete Coinbase fills page whose rows are native execution entries
/// reports `Exhausted` source-window pagination with `native_entries_only: true`,
/// whereas a truncated page (`cursor` empty at the 100-row cap) remains
/// `Unprovable`.
/// Owner: Coinbase Advanced Trade REST execution adapter.
/// Interface: `VenueExecution::execute` for `GetFills` against loopback REST.
/// Inputs: synthetic Spot catalog (`ETH-USD`), `key_permissions` portfolio, and
/// `historical/fills` responses containing `CORRECTION` rows.
/// Must observe: clean single-row `CORRECTION` page yields `Exhausted` and
/// `native_entries_only == true`; 100-row `CORRECTION` page with empty `cursor`
/// yields `Unprovable`.
/// Proof limit: loopback REST decoding only; no Coinbase account is queried.
#[tokio::test]
async fn coinbase_native_only_fills_history_distinguishes_exhausted_from_unprovable() {
    use exi_venues::venue::dispatch::AuthenticatedHistoryExhaustion;
    use exi_venues::venue::language::{CallScope, ExecutionCall, ExecutionReply};
    use p256::pkcs8::EncodePrivateKey;

    if venue_registry::coinbase::catalog::by_native(v1::MarketType::Spot, "ETH-USD").is_err() {
        let catalog_body = br#"{"products":[{"product_id":"ETH-USD","product_type":"SPOT","base_currency_id":"ETH","quote_currency_id":"USD","status":"online","price_increment":"0.01","base_increment":"0.0001","base_min_size":"0.0001","base_max_size":"10000","quote_min_size":"1"}]}"#;
        venue_registry::coinbase::catalog::decode_catalog(
            v1::MarketType::Spot,
            &[catalog_body],
            v1::Timestamp {
                epoch_value: 1_700_000_000_000,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
        )
        .expect("synthetic Coinbase ETH-USD catalog decodes");
    }

    let private_key =
        p256::SecretKey::from_slice(&[17_u8; 32]).expect("fixed Coinbase test scalar is valid");
    let pem = private_key
        .to_pkcs8_pem(p256::pkcs8::LineEnding::LF)
        .expect("Coinbase test key encodes as PKCS8 PEM")
        .to_string();
    let credentials = VenueCredentials {
        api_key: SecretValue::new("organizations/offline-org/apiKeys/offline-key".to_owned()),
        api_secret: SecretValue::new(pem),
        api_passphrase: None,
    };
    let row = |index: usize| {
        serde_json::json!({
            "entry_id": format!("entry-{index}"),
            "trade_id": format!("trade-{index}"),
            "order_id": format!("order-{index}"),
            "trade_time": "2026-10-08T10:00:00Z",
            "trade_type": "CORRECTION",
            "price": "2500.00",
            "size": "0.1",
            "commission": "0.25",
            "product_id": "ETH-USD",
            "sequence_timestamp": "2026-10-08T10:00:00Z",
            "liquidity_indicator": "MAKER",
            "size_in_quote": false,
            "side": "BUY",
            "retail_portfolio_id": "offline-portfolio"
        })
    };
    let complete_page = serde_json::json!({ "fills": [row(1)], "cursor": "" }).to_string();
    let truncated_rows: Vec<_> = (0..100).map(row).collect();
    let truncated_page = serde_json::json!({ "fills": truncated_rows, "cursor": "" }).to_string();

    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Coinbase as i32,
        account_uid: "offline-coinbase-native-fills".to_owned(),
    };
    let (origin, server) = serve_http_sequence(vec![
        r#"{"portfolio_uuid":"offline-portfolio","can_trade":true,"can_view":true}"#.to_owned(),
        complete_page,
        truncated_page,
    ])
    .await;
    let config = config_for(
        v1::ExiVenue::Coinbase,
        &account.account_uid,
        credentials,
        origin,
    );
    let execution = execution_for(v1::ExiVenue::Coinbase, &config, &account, WallClock::System);
    let context = v1::ExecutionContext {
        account: Some(account.clone()),
        namespace: "alpha".to_owned(),
    };
    let request = v1::GetFillsRequest {
        context: Some(v1::ReadContext {
            whole_account: false,
            venue_fresh: Some(true),
            context: Some(Box::new(context.clone())),
            ..Default::default()
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(account.clone()),
            wallet: v1::WalletKind::Spot as i32,
        }),
        instrument: Some(v1::InstrumentIdentity {
            venue: v1::ExiVenue::Coinbase as i32,
            market_type: v1::MarketType::Spot as i32,
            venue_symbol: "ETHUSD".to_owned(),
            instrument_id: "instrument://coinbase/spot/ETHUSD".to_owned(),
        }),
        limit: 100,
        ..Default::default()
    };
    let call = ExecutionCall::GetFills(request);
    let scope =
        CallScope::new("offline-coinbase-client", None).with_execution_context(Some(&context));

    let mut history = None;
    let reply = match execution
        .execute(
            scope,
            &account,
            &call,
            None,
            &mut history,
            &NoRecordedOrders,
        )
        .await
    {
        Ok(reply) => reply,
        Err(_) => panic!("complete native-only Coinbase fills page succeeds"),
    };
    let ExecutionReply::GetFills(result) = reply else {
        panic!("unexpected reply variant");
    };
    let Some(v1::get_fills_result::Outcome::Batch(batch)) = result.outcome else {
        panic!("expected fill batch");
    };
    assert!(batch.native_entries_only);
    assert_eq!(batch.native_entries.len(), 1);
    assert!(batch.fills.is_empty());
    assert_eq!(
        history.expect("history present").exhaustion,
        AuthenticatedHistoryExhaustion::Exhausted
    );

    let mut truncated_history = None;
    let _ = match execution
        .execute(
            scope,
            &account,
            &call,
            None,
            &mut truncated_history,
            &NoRecordedOrders,
        )
        .await
    {
        Ok(reply) => reply,
        Err(_) => panic!("truncated native-only Coinbase fills page decodes"),
    };
    assert!(matches!(
        truncated_history.expect("history present").exhaustion,
        AuthenticatedHistoryExhaustion::Unprovable { .. }
    ));

    server
        .await
        .expect("Coinbase loopback REST sequence finishes");
}

/// Rule: a client order ID belongs to the namespace whose prefix registered for that venue it starts with, and IDs obey venue byte rules.
/// Owner: the registered prefixes and venue declarations.
/// Interface: `Namespaces::owner` and `VenueDeclaration::client_order_id`.
/// Inputs: one valid ID per venue under one namespace's registered prefixes, plus IDs under no prefix and overlength IDs.
/// Must observe: valid IDs resolve to that namespace; IDs under no prefix resolve to foreign; declared limits reject overflow.
/// Proof limit: namespace parsing and declared limits only; no native order acceptance.
#[test]
fn client_order_ids_keep_each_venue_namespace_and_declared_wire_limit() {
    let namespaces = registrations();
    let examples = [
        (v1::ExiVenue::Binance, "bn_a1_ETHUSDT_t0123456789abcdef"),
        (v1::ExiVenue::Bybit, "bb_a1_ETHUSDT_t0123456789abcdef"),
        (v1::ExiVenue::Kraken, "kra3mabcdefghijklm"),
        (v1::ExiVenue::Gateio, "gt_a1_ETH_t0123456789abcdef"),
        (v1::ExiVenue::Kucoin, "kc_a1_ETHUSDT_t0123456789abcdef"),
        (v1::ExiVenue::Mexc, "mx_a1_ETHUSDT_t0123456789abcdef"),
        (v1::ExiVenue::Okx, "oka1ETHUSDTt0123456789abcdef"),
        (v1::ExiVenue::Coinbase, "cb_a1_ETHUSDT_t0123456789abcdef"),
    ];
    for (venue_code, client_id) in examples {
        let adapter =
            venue_registry::venue(venue_code).expect("tested venue has a registry declaration");
        let declaration = adapter.declaration();
        assert!(
            declaration.client_order_id.accepts(client_id),
            "{} declared namespace example exceeds its native client-id rule",
            venue_code.as_str_name()
        );
        assert!(
            client_id.len() <= exi_contract::MAX_CLIENT_ORDER_ID_LENGTH,
            "{} example exceeds the contract wire limit",
            venue_code.as_str_name()
        );
        assert_eq!(
            namespaces.owner(venue_code as i32, client_id),
            "alpha",
            "{} namespace example was not recognized",
            venue_code.as_str_name()
        );
        assert_eq!(
            namespaces.owner(venue_code as i32, &format!("x{client_id}")),
            FOREIGN_NAMESPACE,
            "{} client id under no prefix took a namespace",
            venue_code.as_str_name()
        );
        if let Some(maximum) = declaration.client_order_id.max_bytes {
            assert!(
                client_id.len() <= maximum,
                "{} example exceeds its declared byte limit",
                venue_code.as_str_name()
            );
            let violating = "x".repeat(maximum + 1);
            assert!(
                !declaration.client_order_id.accepts(&violating),
                "{} accepts a client id beyond its documented byte limit",
                venue_code.as_str_name()
            );
        }
    }
}

/// Rule: venue declarations and the versioned contract matrix agree with each venue guide.
/// Owner: the venue registry and `public_matrix` contract authority.
/// Interface: public declarations, family matrices, risk-tier seams, and REST weight methods.
/// Inputs: documented families, execution markets, native rate-limit declarations, and request weights for both markets.
/// Must observe: exact guide-to-matrix equality, KuCoin Futures' no-execution control, and stated tier and weight support.
/// Proof limit: declarations and budget metadata only; no live rate accounting or venue quota acceptance.
#[test]
fn venue_declarations_match_the_guide_family_matrix_and_rest_facts() {
    for (venue_code, market, guide_families) in GUIDE_FAMILY_SETS {
        let adapter =
            venue_registry::venue(*venue_code).expect("venue registry exposes guide-listed venue");
        let declaration = adapter.declaration();
        let declared_market = declaration
            .market(*market)
            .expect("guide-listed market has a declaration");
        assert!(
            declared_market.public,
            "{} {:?} guide declares a public market",
            venue_code.as_str_name(),
            market
        );
        let contract_families = public_matrix::supported_family_ids(*venue_code, *market)
            .into_iter()
            .collect::<BTreeSet<_>>();
        let documented_families = guide_families
            .iter()
            .map(|family| *family as i32)
            .collect::<BTreeSet<_>>();
        assert_eq!(
            contract_families,
            documented_families,
            "{} {:?} guide and contract public families differ",
            venue_code.as_str_name(),
            market
        );

        let has_placement = declared_market
            .operations
            .contains(&v1::ExecutionOperation::PlaceOrder);
        assert_eq!(
            has_placement,
            !(*venue_code == v1::ExiVenue::Kucoin && *market == v1::MarketType::Futures),
            "{} {:?} execution market disagrees with the venue guide",
            venue_code.as_str_name(),
            market
        );
    }

    let rest_facts = [
        (v1::ExiVenue::Kraken, true, 1, 1),
        (v1::ExiVenue::Gateio, false, 1, 1),
        (v1::ExiVenue::Kucoin, true, 3, 5),
        (v1::ExiVenue::Coinbase, false, 1, 1),
    ];
    for (venue_code, native_limit, history_weight, funding_weight) in rest_facts {
        let adapter = venue_registry::venue(venue_code).expect("venue has a public adapter");
        assert_eq!(
            adapter.declaration().rest.native_limit_published,
            native_limit,
            "{} native REST limit declaration changed",
            venue_code.as_str_name()
        );
        assert_eq!(
            adapter.historical_request_weight(v1::MarketType::Futures, 100),
            history_weight,
            "{} historical REST weight changed",
            venue_code.as_str_name()
        );
        assert_eq!(
            adapter.funding_history_request_weight(v1::MarketType::Futures, 100),
            funding_weight,
            "{} funding REST weight changed",
            venue_code.as_str_name()
        );
        assert!(
            adapter.risk_tiers(v1::MarketType::Spot).is_none(),
            "{} declares Spot risk tiers not in its guide",
            venue_code.as_str_name()
        );
    }
    for venue_code in [
        v1::ExiVenue::Kraken,
        v1::ExiVenue::Gateio,
        v1::ExiVenue::Kucoin,
    ] {
        assert!(
            venue_registry::venue(venue_code)
                .unwrap()
                .risk_tiers(v1::MarketType::Futures)
                .is_some(),
            "{} guide's futures margin tiers are not declared",
            venue_code.as_str_name()
        );
    }
    assert!(
        venue_registry::venue(v1::ExiVenue::Coinbase)
            .unwrap()
            .risk_tiers(v1::MarketType::Futures)
            .is_none(),
        "Coinbase guide declares no margin tier schedule"
    );
    let coinbase = venue_registry::venue(v1::ExiVenue::Coinbase).unwrap();
    assert!(
        coinbase
            .mark_price_history(v1::MarketType::Futures)
            .is_none(),
        "Coinbase's gateway publishes mark-price history only for selected options, not its admitted perpetuals"
    );
    assert!(
        coinbase.funding_history(v1::MarketType::Futures).is_some(),
        "Coinbase's gateway publishes hourly funding history for its admitted perpetuals"
    );
}

/// Rule: each venue's public funding reader retains the venue's stated settlement instant.
/// Owner: Kraken, Gate, KuCoin, and Coinbase funding-history adapters.
/// Interface: public `FundingHistoryVenue` request and response methods.
/// Inputs: official Kraken period-start, Gate settlement-time and KuCoin `ts` examples, plus a
/// retained Coinbase answer with its manifest.
/// Must observe: each reader preserves its stated timestamp; every Coinbase row decodes to its
/// `interest_1h` with the documented one-hour interval.
/// Proof limit: public funding-history mapping only; no account funding income or settlement transaction.
#[cfg(feature = "corpora")]
#[test]
fn funding_history_preserves_each_venue_settlement_time() {
    use exi_venues::venue::historical::FundingRatePageRequest;

    let kraken_case = &CAPTURES[1];
    let kraken_instrument = captured_instrument(kraken_case);
    let kraken = venue_registry::venue(v1::ExiVenue::Kraken)
        .unwrap()
        .funding_history(v1::MarketType::Futures)
        .expect("Kraken Futures guide declares a settled funding reader");
    let kraken_start_ms = 1_704_070_800_000_i64;
    let kraken_end_ms = kraken_start_ms + 1;
    let empty_boundaries = Vec::new();
    let kraken_request = FundingRatePageRequest {
        instrument: &kraken_instrument,
        start_ms: kraken_start_ms,
        end_exclusive_ms: kraken_end_ms,
        observed_at_ms: kraken_start_ms,
        page_size: 10,
        boundary_rows: &empty_boundaries,
    };
    let mut kraken_url =
        Url::parse("https://futures.kraken.com").expect("Kraken REST origin parses");
    kraken
        .funding_rate_request(&mut kraken_url, &kraken_request)
        .expect("Kraken funding request builds from captured catalog");
    assert_eq!(
        kraken_url.path(),
        "/derivatives/api/v3/historical-funding-rates",
        "Kraken funding route changed"
    );
    let kraken_page = kraken.decode_funding_rates(
        br#"{"result":"success","serverTime":"2024-01-01T03:00:00.000Z","rates":[{"timestamp":"2024-01-01T00:00:00.000Z","relativeFundingRate":"0.0001"}]}"#,
        &kraken_request,
    )
    .expect("Kraken funding response example decodes");
    assert_eq!(
        kraken_page.rates.len(),
        1,
        "Kraken funding response omitted a settlement in the requested window"
    );
    assert_eq!(
        kraken_page.rates[0]
            .funding_time
            .as_ref()
            .map(|time| time.epoch_value),
        Some(kraken_start_ms),
        "Kraken period-start timestamp was not advanced by one hour"
    );
    assert_eq!(
        kraken_page.rates[0]
            .rate
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("0.0001"),
        "Kraken economic funding rate changed"
    );

    let gate_case = &CAPTURES[3];
    let gate_instrument = captured_instrument(gate_case);
    let gate = venue_registry::venue(v1::ExiVenue::Gateio)
        .unwrap()
        .funding_history(v1::MarketType::Futures)
        .expect("Gate Futures guide declares a settled funding reader");
    let gate_time_ms = 1_702_296_000_000_i64;
    let gate_request = FundingRatePageRequest {
        instrument: &gate_instrument,
        start_ms: gate_time_ms,
        end_exclusive_ms: gate_time_ms + 1,
        observed_at_ms: gate_time_ms,
        page_size: 10,
        boundary_rows: &empty_boundaries,
    };
    let mut gate_url = Url::parse("https://api.gateio.ws").expect("Gate REST origin parses");
    gate.funding_rate_request(&mut gate_url, &gate_request)
        .expect("Gate funding request builds from captured catalog");
    assert_eq!(
        gate_url.path(),
        "/api/v4/futures/usdt/funding_rate",
        "Gate funding route changed"
    );
    let gate_page = gate
        .decode_funding_rates(br#"[{"t":1702296000,"r":"0.00021"}]"#, &gate_request)
        .expect("Gate funding response example decodes");
    assert_eq!(
        gate_page.rates.len(),
        1,
        "Gate funding response omitted its settlement row"
    );
    assert_eq!(
        gate_page.rates[0]
            .funding_time
            .as_ref()
            .map(|time| time.epoch_value),
        Some(gate_time_ms),
        "Gate settlement time changed"
    );
    assert_eq!(
        gate_page.rates[0]
            .rate
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("0.00021"),
        "Gate funding rate changed"
    );

    let kucoin_case = &CAPTURES[5];
    let kucoin_corpus = read_capture(kucoin_case);
    let kucoin_adapter = venue_registry::venue(v1::ExiVenue::Kucoin).unwrap();
    let bodies = kucoin_corpus
        .catalogs
        .iter()
        .map(Vec::as_slice)
        .collect::<Vec<_>>();
    let kucoin_snapshot = kucoin_adapter
        .decode_catalog(
            kucoin_case.market,
            &bodies,
            kucoin_corpus
                .catalog_time
                .expect("KuCoin catalog capture records observation time"),
        )
        .expect("KuCoin futures catalog decodes");
    let xbt_instrument = kucoin_snapshot
        .instruments
        .into_iter()
        .find(|row| {
            row.provenance
                .as_ref()
                .is_some_and(|provenance| provenance.native_symbol == "XBTUSDTM")
        })
        .and_then(|row| row.instrument)
        .expect("retained KuCoin futures catalog contains XBTUSDTM");
    let kucoin = kucoin_adapter
        .funding_history(v1::MarketType::Futures)
        .expect("KuCoin Futures guide declares a settled funding reader");
    let kucoin_time_ms = 1_702_296_000_000_i64;
    let kucoin_request = FundingRatePageRequest {
        instrument: &xbt_instrument,
        start_ms: kucoin_time_ms,
        end_exclusive_ms: kucoin_time_ms + 1,
        observed_at_ms: kucoin_time_ms,
        page_size: 10,
        boundary_rows: &empty_boundaries,
    };
    let mut kucoin_url =
        Url::parse("https://api-futures.kucoin.com").expect("KuCoin futures origin parses");
    kucoin
        .funding_rate_request(&mut kucoin_url, &kucoin_request)
        .expect("KuCoin funding request builds from retained catalog");
    assert_eq!(
        kucoin_url.host_str(),
        Some("api.kucoin.com"),
        "KuCoin funding history did not use its documented UTA host"
    );
    let kucoin_page = kucoin.decode_funding_rates(
        br#"{"code":"200000","data":{"symbol":"XBTUSDTM","list":[{"fundingRate":"0.00021","ts":1702296000000}]}}"#,
        &kucoin_request,
    )
    .expect("KuCoin UTA funding response example decodes");
    assert_eq!(
        kucoin_page.rates.len(),
        1,
        "KuCoin funding response omitted its settlement row"
    );
    assert_eq!(
        kucoin_page.rates[0]
            .funding_time
            .as_ref()
            .map(|time| time.epoch_value),
        Some(kucoin_time_ms),
        "KuCoin settlement timestamp changed"
    );
    assert_eq!(
        kucoin_page.rates[0]
            .rate
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("0.00021"),
        "KuCoin funding rate changed"
    );

    let coinbase_case = &CAPTURES[7];
    let coinbase = venue_registry::venue(v1::ExiVenue::Coinbase).unwrap();
    let coinbase_reader = coinbase
        .funding_history(v1::MarketType::Futures)
        .expect("Coinbase declares hourly funding history");
    let coinbase_instrument = captured_instrument(coinbase_case);
    let retained = exi_test::corpora::root().join("history/coinbase-funding-history-20261022");
    let manifest = std::fs::read(retained.join("manifest.json")).expect("Coinbase manifest reads");
    let manifest: serde_json::Value =
        serde_json::from_slice(&manifest).expect("Coinbase manifest is JSON");
    let answer = &manifest["responses"][0];
    let file = answer["file"].as_str().expect("manifest names the answer");
    let body = std::fs::read(retained.join(file)).expect("retained Coinbase answer reads");
    assert_eq!(answer["sha256"], hex(&Sha256::digest(&body)));
    let coinbase_request = FundingRatePageRequest {
        instrument: &coinbase_instrument,
        start_ms: 1_792_681_200_000,
        end_exclusive_ms: 1_792_702_800_000,
        observed_at_ms: 1_792_703_206_256,
        page_size: 1_000,
        boundary_rows: &empty_boundaries,
    };
    let mut coinbase_url =
        Url::parse("https://drb.coinbase.com").expect("Coinbase gateway origin parses");
    coinbase_reader
        .funding_rate_request(&mut coinbase_url, &coinbase_request)
        .expect("Coinbase funding request builds from retained catalog");
    let meaning = |target: &Url| {
        let query: BTreeSet<(String, String)> = target.query_pairs().into_owned().collect();
        (target[..url::Position::AfterPath].to_owned(), query)
    };
    let recorded = answer["requested_url"]
        .as_str()
        .expect("manifest records the request");
    let recorded = Url::parse(recorded).expect("recorded request parses");
    assert_eq!(
        meaning(&coinbase_url),
        meaning(&recorded),
        "the retained answer no longer answers EXI's request"
    );
    let page = coinbase_reader
        .decode_funding_rates(&body, &coinbase_request)
        .expect("retained Coinbase funding reply decodes");
    let raw: serde_json::Value = serde_json::from_slice(&body).expect("Coinbase answer is JSON");
    let rows = raw["result"]
        .as_array()
        .expect("Coinbase answer lists rows");
    assert_eq!(
        page.rates.len(),
        rows.len(),
        "Coinbase page lost funding rows"
    );
    for rate in &page.rates {
        let time = rate
            .funding_time
            .as_ref()
            .expect("funding row has a time")
            .epoch_value;
        let row = rows
            .iter()
            .find(|row| row["timestamp"].as_i64() == Some(time))
            .expect("every Coinbase funding time is a row the answer states");
        let stated = facts::lexeme(&row["interest_1h"])
            .and_then(|text| decimal::Decimal::parse(&text))
            .map(|d| d.rounded_financial().key());
        let decoded = rate.rate.as_ref().and_then(decimal::Decimal::from_contract);
        assert_eq!(
            decoded.map(|d| d.key()),
            stated,
            "Coinbase funding rate is not the row's interest_1h"
        );
        assert_eq!(
            rate.interval_ms,
            Some(3_600_000),
            "Coinbase funding history is hourly"
        );
    }
}

/// Rule: a KuCoin UTA funding answer that holds the venue's 100-row maximum leaves the unread
/// older part of the window to a continuation.
/// Owner: KuCoin funding-history adapter.
/// Interface: `FundingHistoryVenue::decode_funding_rates`.
/// Inputs: a retained production answer, with its manifest, to a 120-day XBTUSDTM window. The
/// [UTA guide](https://www.kucoin.com/docs-new/v2/rest/ua/get-history-funding-rate.md) returns
/// at most 100 rows, newest first.
/// Must observe: every retained row decodes, and the continuation starts at the request start and
/// reaches the oldest returned instant without re-reading the newest.
/// Proof limit: one XBTUSDTM answer; later continuation requests are not replayed here.
#[cfg(feature = "corpora")]
#[test]
fn kucoin_funding_page_continues_after_one_hundred_rows() {
    use exi_venues::venue::historical::FundingRatePageRequest;

    let root = exi_test::corpora::root().join("history/kucoin-funding-page-20261022");
    let read = |file: &str| std::fs::read(root.join(file)).expect("retained KuCoin file reads");
    let manifest: serde_json::Value =
        serde_json::from_slice(&read("manifest.json")).expect("KuCoin manifest is JSON");
    let retained = &manifest["responses"][0];
    let body = read(
        retained["file"]
            .as_str()
            .expect("manifest names the answer"),
    );
    assert_eq!(retained["sha256"], hex(&Sha256::digest(&body)));
    let case = &CAPTURES[5];
    let corpus = read_capture(case);
    let adapter = venue_registry::venue(v1::ExiVenue::Kucoin).unwrap();
    let bodies = corpus
        .catalogs
        .iter()
        .map(Vec::as_slice)
        .collect::<Vec<_>>();
    let snapshot = adapter
        .decode_catalog(
            case.market,
            &bodies,
            corpus
                .catalog_time
                .expect("KuCoin catalog capture records observation time"),
        )
        .expect("KuCoin futures catalog decodes");
    let instrument = snapshot
        .instruments
        .into_iter()
        .find(|record| {
            record
                .provenance
                .as_ref()
                .is_some_and(|provenance| provenance.native_symbol == "XBTUSDTM")
        })
        .and_then(|record| record.instrument)
        .expect("retained KuCoin catalog contains XBTUSDTM");
    let reader = adapter
        .funding_history(v1::MarketType::Futures)
        .expect("KuCoin Futures declares funding history");
    let request = FundingRatePageRequest {
        instrument: &instrument,
        start_ms: 1_782_334_800_000,
        end_exclusive_ms: 1_792_702_800_000,
        observed_at_ms: 1_792_703_097_023,
        page_size: 1_000,
        boundary_rows: &[],
    };
    let mut asked = Url::parse("https://api-futures.kucoin.com").expect("KuCoin origin parses");
    reader
        .funding_rate_request(&mut asked, &request)
        .expect("KuCoin funding request builds");
    let meaning = |target: &Url| {
        let query: BTreeSet<(String, String)> = target.query_pairs().into_owned().collect();
        (target[..url::Position::AfterPath].to_owned(), query)
    };
    let recorded = retained["requested_url"]
        .as_str()
        .expect("manifest records the request");
    let recorded = Url::parse(recorded).expect("recorded request parses");
    assert_eq!(
        meaning(&asked),
        meaning(&recorded),
        "the retained answer no longer answers EXI's request"
    );
    let page = reader
        .decode_funding_rates(&body, &request)
        .expect("retained KuCoin funding answer decodes");
    let raw: serde_json::Value = serde_json::from_slice(&body).expect("KuCoin answer is JSON");
    let times: Vec<i64> = raw["data"]["list"]
        .as_array()
        .expect("UTA answer lists rows")
        .iter()
        .map(|row| row["ts"].as_i64().expect("UTA row states ts"))
        .collect();
    assert_eq!(
        times.len(),
        100,
        "the retained answer does not hold the UTA maximum"
    );
    assert_eq!(
        page.rates.len(),
        times.len(),
        "KuCoin page lost funding rows"
    );
    let remaining = page
        .remaining
        .expect("KuCoin's full 100-row answer requires continuation");
    let oldest = times.iter().copied().min().expect("answer has rows");
    let newest = times.iter().copied().max().expect("answer has rows");
    assert_eq!(remaining.start_ms, request.start_ms);
    assert!(
        oldest <= remaining.end_exclusive_ms,
        "continuation skips the oldest returned instant"
    );
    assert!(
        remaining.end_exclusive_ms <= newest,
        "continuation re-reads the newest rows"
    );
}

/// Rule: Kraken refuses a funding window that starts before the oldest
/// period in the venue's returned list.
/// Owner: the Kraken funding-history adapter.
/// Interface: public `FundingHistoryVenue::decode_funding_rates`.
/// Inputs: Kraken's retained complete PF_XBTUSD funding response observed on
/// 2026-10-22, beginning with the 2025-10-15T08:00:00Z period.
/// Must observe: the preceding millisecond is outside venue retention and the
/// first period at 2025-10-15T08:00:00Z remains readable.
/// Proof limit: the retained response's boundary at its observation time.
#[cfg(feature = "corpora")]
#[test]
fn kraken_funding_history_reports_the_retained_boundary() {
    use exi_venues::venue::historical::{FundingHistoryVenueError, FundingRatePageRequest};

    let body = std::fs::read(
        exi_test::corpora::root().join("history/kraken-funding-retention-20261022/funding.body"),
    )
    .expect("retained Kraken funding response is readable");
    let instrument = v1::InstrumentIdentity {
        instrument_id: exi_contract::format_instrument_id(
            v1::ExiVenue::Kraken,
            v1::MarketType::Futures,
            "PFXBTUSD",
        ),
        venue: v1::ExiVenue::Kraken as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "PFXBTUSD".to_owned(),
    };
    let reader = venue_registry::venue(v1::ExiVenue::Kraken)
        .expect("venue registry exposes Kraken")
        .funding_history(v1::MarketType::Futures)
        .expect("Kraken Futures declares a funding reader");
    let boundary_ms = 1_760_515_200_000_i64;
    let boundaries = Vec::new();
    let before = FundingRatePageRequest {
        instrument: &instrument,
        start_ms: boundary_ms - 1,
        end_exclusive_ms: boundary_ms + 3_600_001,
        observed_at_ms: 1_792_695_025_685,
        page_size: 10,
        boundary_rows: &boundaries,
    };
    match reader.decode_funding_rates(&body, &before) {
        Err(FundingHistoryVenueError::OutsideVenueRetention {
            oldest_retained_time: Some(boundary),
            ..
        }) => {
            assert_eq!(boundary.epoch_value, boundary_ms);
            assert_eq!(boundary.unit, v1::TimeUnit::Milliseconds as i32);
            assert_eq!(boundary.kind, v1::TimestampKind::SourceEvent as i32);
        }
        Err(error) => panic!("Kraken returned another funding refusal: {error}"),
        Ok(page) => panic!(
            "Kraken treated the pre-retention window as a page with {} rows",
            page.rates.len()
        ),
    }

    let at_boundary = FundingRatePageRequest {
        start_ms: boundary_ms,
        ..before
    };
    let page = reader
        .decode_funding_rates(&body, &at_boundary)
        .expect("Kraken's oldest retained settlement remains readable");
    assert_eq!(page.rates.len(), 1);
    assert_eq!(
        page.rates[0]
            .funding_time
            .as_ref()
            .map(|timestamp| timestamp.epoch_value),
        Some(boundary_ms + 3_600_000),
        "Kraken's oldest returned funding period changed"
    );
}

/// Rule: OKX's three-calendar-month funding limit is a retention refusal with
/// the derived oldest retained instant.
/// Owner: the OKX funding-history adapter.
/// Interface: public `FundingHistoryVenue::decode_funding_rates`.
/// Inputs: OKX's retained funding response plus the documented three-month
/// limit, observed at 2026-10-12T15:09:12.020Z.
/// Must observe: a start before 2026-07-12T15:09:12.020Z reports that boundary;
/// the boundary itself remains readable.
/// Proof limit: the documented calendar limit and retained public response.
#[cfg(feature = "corpora")]
#[test]
fn okx_funding_history_reports_its_calendar_retention_boundary() {
    use exi_venues::venue::historical::{FundingHistoryVenueError, FundingRatePageRequest};

    let observed_at_ms = 1_791_817_752_020_i64;
    venue_registry::okx::decode_catalog(
        v1::MarketType::Futures,
        &exi_test::corpora::read("rest/okx-futures-20261012/catalogs/0000.body"),
        v1::Timestamp {
            epoch_value: observed_at_ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        },
    )
    .expect("retained OKX Futures catalog decodes");
    let instrument = v1::InstrumentIdentity {
        instrument_id: exi_contract::format_instrument_id(
            v1::ExiVenue::Okx,
            v1::MarketType::Futures,
            "ETHUSDT",
        ),
        venue: v1::ExiVenue::Okx as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "ETHUSDT".to_owned(),
    };
    let reader = venue_registry::venue(v1::ExiVenue::Okx)
        .expect("venue registry exposes OKX")
        .funding_history(v1::MarketType::Futures)
        .expect("OKX Futures declares a funding reader");
    let boundary_ms = 1_783_868_952_020_i64;
    let boundary_rows = Vec::new();
    let before = FundingRatePageRequest {
        instrument: &instrument,
        start_ms: boundary_ms - 1,
        end_exclusive_ms: observed_at_ms,
        observed_at_ms,
        page_size: 100,
        boundary_rows: &boundary_rows,
    };
    match reader.decode_funding_rates(b"{}", &before) {
        Err(FundingHistoryVenueError::OutsideVenueRetention {
            oldest_retained_time: Some(boundary),
            ..
        }) => {
            assert_eq!(boundary.epoch_value, boundary_ms);
            assert_eq!(boundary.unit, v1::TimeUnit::Milliseconds as i32);
            assert_eq!(boundary.kind, v1::TimestampKind::Derived as i32);
        }
        Err(error) => panic!("OKX returned another funding refusal: {error}"),
        Ok(_) => panic!("OKX accepted a funding window before its documented limit"),
    }

    let body = std::fs::read(
        exi_test::corpora::root().join("rest/okx-futures-20261012/responses/0003.body"),
    )
    .expect("retained OKX funding response is readable");
    let at_boundary = FundingRatePageRequest {
        start_ms: boundary_ms,
        ..before
    };
    reader
        .decode_funding_rates(&body, &at_boundary)
        .expect("OKX accepts its oldest documented funding instant");
}

/// Rule: Gate's 180-day funding limit is retention, while delivery contracts
/// remain an unsupported funding scope.
/// Owner: the Gate funding-history adapter.
/// Interface: public `FundingHistoryVenue::funding_rate_request`.
/// Inputs: Gate's retained perpetual and delivery catalog and funding response,
/// plus the observed 180-day limit at 2026-10-12T00:00:00Z.
/// Must observe: the preceding millisecond reports the derived boundary, the
/// boundary builds a perpetual request, and delivery returns no retention reason.
/// Proof limit: request classification and retained public response decoding.
#[cfg(feature = "corpora")]
#[test]
fn gate_funding_retention_does_not_relabel_an_unsupported_scope() {
    use exi_venues::venue::historical::{FundingHistoryVenueError, FundingRatePageRequest};

    let case = &CAPTURES[3];
    let corpus = read_capture(case);
    let adapter = venue_registry::venue(v1::ExiVenue::Gateio).expect("Gate is registered");
    let bodies = corpus
        .catalogs
        .iter()
        .map(Vec::as_slice)
        .collect::<Vec<_>>();
    let snapshot = adapter
        .decode_catalog(
            v1::MarketType::Futures,
            &bodies,
            corpus
                .catalog_time
                .expect("Gate catalog has an observation time"),
        )
        .expect("retained Gate Futures catalog decodes");
    let perpetual = snapshot
        .instruments
        .iter()
        .find(|record| {
            record
                .instrument
                .as_ref()
                .is_some_and(|instrument| instrument.venue_symbol == "ETHUSDT")
        })
        .and_then(|record| record.instrument.clone())
        .expect("Gate catalog retains ETHUSDT perpetual");
    let delivery = snapshot
        .instruments
        .into_iter()
        .find(|record| {
            record
                .provenance
                .as_ref()
                .is_some_and(|provenance| provenance.expiry_time.is_some())
        })
        .and_then(|record| record.instrument)
        .expect("Gate catalog retains a delivery contract");
    let reader = adapter
        .funding_history(v1::MarketType::Futures)
        .expect("Gate Futures declares a funding reader");
    let observed_at_ms = 1_791_763_200_000_i64;
    let boundary_ms = observed_at_ms - 180 * 86_400_000;
    let boundary_rows = Vec::new();
    let before = FundingRatePageRequest {
        instrument: &perpetual,
        start_ms: boundary_ms - 1,
        end_exclusive_ms: observed_at_ms,
        observed_at_ms,
        page_size: 100,
        boundary_rows: &boundary_rows,
    };
    let mut url = Url::parse("https://api.gateio.ws").expect("Gate origin parses");
    match reader.funding_rate_request(&mut url, &before) {
        Err(FundingHistoryVenueError::OutsideVenueRetention {
            oldest_retained_time: Some(boundary),
            ..
        }) => {
            assert_eq!(boundary.epoch_value, boundary_ms);
            assert_eq!(boundary.unit, v1::TimeUnit::Milliseconds as i32);
            assert_eq!(boundary.kind, v1::TimestampKind::Derived as i32);
        }
        Err(error) => panic!("Gate returned another perpetual funding refusal: {error}"),
        Ok(()) => panic!("Gate accepted funding history before its retention boundary"),
    }

    let at_boundary = FundingRatePageRequest {
        start_ms: boundary_ms,
        ..before
    };
    reader
        .funding_rate_request(&mut url, &at_boundary)
        .expect("Gate accepts the first retained funding instant");
    let body = std::fs::read(
        exi_test::corpora::root().join("rest/gateio-futures-20261012/responses/0007.body"),
    )
    .expect("retained Gate funding response is readable");
    reader
        .decode_funding_rates(&body, &at_boundary)
        .expect("Gate's retained perpetual funding response still decodes");

    let delivery_request = FundingRatePageRequest {
        instrument: &delivery,
        start_ms: boundary_ms - 1,
        end_exclusive_ms: observed_at_ms,
        observed_at_ms,
        page_size: 100,
        boundary_rows: &boundary_rows,
    };
    assert!(matches!(
        reader.funding_rate_request(&mut url, &delivery_request),
        Err(FundingHistoryVenueError::NativeInstrument(_))
    ));
}

/// Rule: MEXC's oldest returned settlement is the boundary of the observed
/// funding list when the final retained page proves no older row.
/// Owner: the MEXC funding-history adapter.
/// Interface: public `FundingHistoryVenue::decode_funding_rates`.
/// Inputs: the retained final MEXC funding page observed on 2026-10-10.
/// Must observe: the preceding millisecond reports the oldest source instant;
/// the instant itself remains readable.
/// Proof limit: the retained final page; MEXC publishes no older guarantee.
#[cfg(feature = "corpora")]
#[test]
fn mexc_funding_history_reports_its_observed_retention_boundary() {
    use exi_venues::venue::historical::{FundingHistoryVenueError, FundingRatePageRequest};

    let body = std::fs::read(
        exi_test::corpora::root().join("history/mexc-final-shape-20261010/futures-funding-2.body"),
    )
    .expect("retained final MEXC funding page is readable");
    let instrument = v1::InstrumentIdentity {
        instrument_id: exi_contract::format_instrument_id(
            v1::ExiVenue::Mexc,
            v1::MarketType::Futures,
            "ETHUSDT",
        ),
        venue: v1::ExiVenue::Mexc as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "ETHUSDT".to_owned(),
    };
    let reader = venue_registry::venue(v1::ExiVenue::Mexc)
        .expect("venue registry exposes MEXC")
        .funding_history(v1::MarketType::Futures)
        .expect("MEXC Futures declares a funding reader");
    let boundary_ms = 1_744_992_000_000_i64;
    let boundary_rows = Vec::new();
    let before = FundingRatePageRequest {
        instrument: &instrument,
        start_ms: boundary_ms - 1,
        end_exclusive_ms: 1_762_790_400_001,
        observed_at_ms: 1_760_115_600_000,
        page_size: 1_000,
        boundary_rows: &boundary_rows,
    };
    match reader.decode_funding_rates(&body, &before) {
        Err(FundingHistoryVenueError::OutsideVenueRetention {
            oldest_retained_time: Some(boundary),
            ..
        }) => {
            assert_eq!(boundary.epoch_value, boundary_ms);
            assert_eq!(boundary.unit, v1::TimeUnit::Milliseconds as i32);
            assert_eq!(boundary.kind, v1::TimestampKind::SourceEvent as i32);
        }
        Err(error) => panic!("MEXC returned another funding refusal: {error}"),
        Ok(_) => panic!("MEXC accepted a window before its observed funding list"),
    }

    let at_boundary = FundingRatePageRequest {
        start_ms: boundary_ms,
        ..before
    };
    reader
        .decode_funding_rates(&body, &at_boundary)
        .expect("MEXC accepts its oldest observed settlement");
}

/// Rule: Kraken Spot OHLC identifies the first returned candle as the oldest
/// retained instant when the requested cursor is older.
/// Owner: the Kraken Spot historical-candle adapter.
/// Interface: public `PublicVenue::decode_klines`.
/// Inputs: Kraken's retained 2026-10-12 Spot OHLC response.
/// Must observe: the preceding minute reports the first source open; that open
/// remains readable.
/// Proof limit: the retained response and Kraken's documented 720-candle list.
#[cfg(feature = "corpora")]
#[test]
fn kraken_spot_ohlc_reports_the_first_retained_candle() {
    use exi_venues::venue::historical::{
        HistoricalInterval, HistoricalVenueError, KlinePageRequest,
    };

    let body = std::fs::read(
        exi_test::corpora::root().join("rest/kraken-spot-20261012/responses/0001.body"),
    )
    .expect("retained Kraken Spot OHLC response is readable");
    let instrument = captured_instrument(&CAPTURES[0]);
    let interval = HistoricalInterval {
        canonical: "1m",
        boundary: exi_venues::kline_interval::KlineIntervalBoundary::Fixed {
            duration_ms: 60_000,
        },
        calendar_week_anchor: None,
        wire: "1",
    };
    let boundary_ms = 1_791_813_840_000_i64;
    let before = KlinePageRequest {
        instrument: &instrument,
        market: v1::MarketType::Spot,
        interval,
        cursor_ms: boundary_ms - 60_000,
        end_inclusive_ms: boundary_ms + 3_599_999,
        page_end_exclusive_ms: boundary_ms + 3_600_000,
        page_size: 60,
        wire_page_size: 60,
    };
    let adapter = venue_registry::venue(v1::ExiVenue::Kraken).expect("Kraken is registered");
    match adapter.decode_klines(&body, &before) {
        Err(HistoricalVenueError::OutsideVenueRetention {
            oldest_retained_time: Some(boundary),
            ..
        }) => {
            assert_eq!(boundary.epoch_value, boundary_ms);
            assert_eq!(boundary.unit, v1::TimeUnit::Milliseconds as i32);
            assert_eq!(boundary.kind, v1::TimestampKind::SourceEvent as i32);
        }
        Err(error) => panic!("Kraken returned another OHLC refusal: {error}"),
        Ok(_) => panic!("Kraken accepted a cursor before its returned OHLC list"),
    }

    let at_boundary = KlinePageRequest {
        cursor_ms: boundary_ms,
        ..before
    };
    adapter
        .decode_klines(&body, &at_boundary)
        .expect("Kraken accepts its first retained OHLC open");
}

fn kucoin_retention_request(
    instrument: &v1::InstrumentIdentity,
    cursor_ms: i64,
) -> exi_venues::venue::historical::KlinePageRequest<'_> {
    use exi_venues::venue::historical::{HistoricalInterval, KlinePageRequest};

    KlinePageRequest {
        instrument,
        market: v1::MarketType::Futures,
        interval: HistoricalInterval {
            canonical: "1m",
            boundary: exi_venues::kline_interval::KlineIntervalBoundary::Fixed {
                duration_ms: 60_000,
            },
            calendar_week_anchor: None,
            wire: "1",
        },
        cursor_ms,
        end_inclusive_ms: cursor_ms + 59_999,
        page_end_exclusive_ms: cursor_ms + 60_000,
        page_size: 1,
        wire_page_size: 1,
    }
}

fn assert_kucoin_retention_boundary(
    result: Result<(), exi_venues::venue::historical::HistoricalVenueError>,
) {
    use exi_venues::venue::historical::HistoricalVenueError;

    match result {
        Err(HistoricalVenueError::OutsideVenueRetention {
            oldest_retained_time: Some(boundary),
            ..
        }) => {
            assert_eq!(boundary.epoch_value, 1_735_689_600_000);
            assert_eq!(boundary.unit, v1::TimeUnit::Milliseconds as i32);
            assert_eq!(boundary.kind, v1::TimestampKind::Derived as i32);
        }
        Err(error) => panic!("KuCoin returned another candle refusal: {error}"),
        Ok(()) => panic!("KuCoin accepted a pre-retention candle window"),
    }
}

/// Rule: KuCoin's Classic trade candles state the 2025-01-01 boundary for
/// sub-eight-hour intervals.
/// Owner: the KuCoin Classic historical-candle adapter.
/// Interface: public trade-candle request builder.
/// Inputs: the documented boundary with the retained KuCoin Futures catalog.
/// Must observe: the preceding minute reports the derived boundary and the
/// boundary itself builds a request.
/// Proof limit: request classification only; no candle response decoding.
#[cfg(feature = "corpora")]
#[test]
fn kucoin_trade_candles_report_the_retention_boundary() {
    let instrument = captured_instrument(&CAPTURES[5]);
    let boundary_ms = 1_735_689_600_000_i64;
    let before = kucoin_retention_request(&instrument, boundary_ms - 60_000);
    let adapter = venue_registry::venue(v1::ExiVenue::Kucoin).expect("KuCoin is registered");
    let mut trade_url = Url::parse("https://api-futures.kucoin.com").expect("KuCoin origin parses");
    assert_kucoin_retention_boundary(adapter.kline_request(&mut trade_url, &before));

    let at_boundary = kucoin_retention_request(&instrument, boundary_ms);
    adapter
        .kline_request(&mut trade_url, &at_boundary)
        .expect("KuCoin Classic accepts its first retained candle");
}

/// Rule: KuCoin's UTA mark candles state the 2025-01-01 boundary for
/// sub-eight-hour intervals.
/// Owner: the KuCoin UTA mark-candle adapter.
/// Interface: public mark-candle request builder.
/// Inputs: the documented boundary with the retained KuCoin Futures catalog.
/// Must observe: the preceding minute reports the derived boundary and the
/// boundary itself builds a request.
/// Proof limit: request classification only; no candle response decoding.
#[cfg(feature = "corpora")]
#[test]
fn kucoin_mark_candles_report_the_retention_boundary() {
    let instrument = captured_instrument(&CAPTURES[5]);
    let boundary_ms = 1_735_689_600_000_i64;
    let before = kucoin_retention_request(&instrument, boundary_ms - 60_000);
    let adapter = venue_registry::venue(v1::ExiVenue::Kucoin).expect("KuCoin is registered");
    let mark = adapter
        .mark_price_history(v1::MarketType::Futures)
        .expect("KuCoin Futures declares mark-candle history");
    let mut mark_url = Url::parse("https://api.kucoin.com").expect("KuCoin UTA origin parses");
    assert_kucoin_retention_boundary(mark.mark_price_kline_request(&mut mark_url, &before));

    let at_boundary = kucoin_retention_request(&instrument, boundary_ms);
    mark.mark_price_kline_request(&mut mark_url, &at_boundary)
        .expect("KuCoin UTA accepts its first retained mark candle");
}

/// Rule: KuCoin's additive UTA rate-candle read returns the same typed
/// retention identity and boundary as its mark-candle read.
/// Owner: the KuCoin additive public-history adapter.
/// Interface: `PublicVenue::history` for `GetHistoricalRateKlines`.
/// Inputs: the documented pre-2025 one-minute window and retained catalog.
/// Must observe: problem 7901 carries `OUTSIDE_VENUE_RETENTION` and the derived
/// 2025-01-01 boundary; an unsupported Spot request carries no retention reason.
/// Proof limit: pre-acquisition refusal only; no venue response is invented.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn kucoin_rate_candles_return_the_typed_retention_problem() {
    use exi_venues::venue::history_acquisition::{
        HistoryAcquisition, HistorySources, PublicHistoryCall,
    };
    use exi_venues::venue::language::CallScope;

    let adapter = venue_registry::venue(v1::ExiVenue::Kucoin).expect("KuCoin is registered");
    let instrument = captured_instrument(&CAPTURES[5]);
    let origin = Url::parse("http://127.0.0.1:1").expect("unused loopback origin parses");
    let config = VenueConfig {
        venue: v1::ExiVenue::Kucoin,
        http: VenueHttpSettings {
            spot_receive_window_ms: 5_000,
            futures_receive_window_ms: 5_000,
            timeout_ms: 5_000,
            pool_max_idle_per_host: 1,
            pool_idle_timeout_ms: 1_000,
            connect_timeout_ms: 1_000,
            tcp_keepalive_ms: 1_000,
        },
        settings: adapter
            .settings(&BTreeMap::new(), None)
            .expect("KuCoin public settings need no credentials"),
        credentials: None,
        account: None,
        endpoints_override: Some(endpoints(origin.clone())),
    };
    let authority = RestAuthority::new(
        std::slice::from_ref(&config),
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        WallClock::System,
    )
    .expect("KuCoin public REST authority builds without venue contact");
    let endpoints = endpoints(origin.clone());
    let client = reqwest::Client::new();
    let boundary_ms = 1_735_689_600_000_i64;
    let source = |epoch_value| v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    };
    let rate_call = |instrument| {
        PublicHistoryCall::GetHistoricalRateKlines(v1::HistoricalRateKlineRequest {
            instrument: Some(instrument),
            start_time: Some(source(boundary_ms - 60_000)),
            end_time_exclusive: Some(source(boundary_ms)),
            page_size: 1,
            continuation: None,
            demand_class: v1::DemandClass::Ordinary as i32,
            credential_account: None,
            interval: "1m".to_owned(),
            kind: v1::HistoricalRateKind::PremiumIndex as i32,
        })
    };
    let call = rate_call(instrument.clone());
    let mut acquisition = HistoryAcquisition::new(
        &client,
        &authority,
        CallScope::new("offline-kucoin-retention", None),
        v1::ExiVenue::Kucoin,
        v1::MarketType::Futures,
        HistorySources {
            endpoints: &endpoints,
            credential: None,
            catalog: None,
        },
    );
    let mut unsupported_acquisition = HistoryAcquisition::new(
        &client,
        &authority,
        CallScope::new("offline-kucoin-unsupported", None),
        v1::ExiVenue::Kucoin,
        v1::MarketType::Futures,
        HistorySources {
            endpoints: &endpoints,
            credential: None,
            catalog: None,
        },
    );
    let problem = adapter
        .history(&call, &origin, &mut acquisition)
        .await
        .expect_err("KuCoin rejects a rate-candle window before retention");
    assert_eq!(
        problem.error_id,
        v1::HistoricalPageProblemId::OutsideVenueRetention as u32
    );
    problem.validate_contract().unwrap();
    let refusal = problem
        .historical_refusal
        .expect("KuCoin rate-candle refusal has a typed reason");
    assert_eq!(
        refusal.reason,
        v1::HistoricalRefusalReason::OutsideVenueRetention as i32
    );
    let boundary = refusal
        .oldest_retained_time
        .expect("KuCoin rate-candle refusal has its derived boundary");
    assert_eq!(boundary.epoch_value, boundary_ms);
    assert_eq!(boundary.unit, v1::TimeUnit::Milliseconds as i32);
    assert_eq!(boundary.kind, v1::TimestampKind::Derived as i32);

    let unsupported_instrument = v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Kucoin,
            v1::MarketType::Spot,
            &instrument.venue_symbol,
        ),
        venue: v1::ExiVenue::Kucoin as i32,
        market_type: v1::MarketType::Spot as i32,
        venue_symbol: instrument.venue_symbol,
    };
    let unsupported = adapter
        .history(
            &rate_call(unsupported_instrument),
            &origin,
            &mut unsupported_acquisition,
        )
        .await
        .expect_err("KuCoin Spot does not declare rate history");
    unsupported.validate_contract().unwrap();
    assert!(unsupported.historical_refusal.is_none());
}

/// Rule: margin tiers preserve venue bounds, leverage, rates, and additive deductions without filling absent facts.
/// Owner: Kraken, Gate, and KuCoin public risk-tier adapters; Coinbase has no declared tier schedule.
/// Interface: `PublicVenue::risk_tiers`, including its request weight and response decoder.
/// Inputs: Kraken's retained instrument tier response and official Gate and KuCoin response examples.
/// Must observe: ordered lower/upper bounds, open final Kraken tier, Gate's nonzero additive deduction, and KuCoin's explicit ranges.
/// Proof limit: public margin schedule mapping only; no account-specific margin terms or live request.
#[cfg(feature = "corpora")]
#[test]
fn public_margin_tiers_preserve_bounds_and_additive_deductions() {
    let kraken_case = &CAPTURES[1];
    let kraken_instrument = captured_instrument(kraken_case);
    let kraken_adapter = venue_registry::venue(v1::ExiVenue::Kraken).unwrap();
    let kraken_risk = kraken_adapter
        .risk_tiers(v1::MarketType::Futures)
        .expect("Kraken guide declares professional Futures margin levels");
    let kraken_corpus = read_capture(kraken_case);
    let mut kraken_url = Url::parse("https://futures.kraken.com").expect("Kraken origin parses");
    assert_eq!(
        kraken_risk
            .request(&mut kraken_url, &kraken_instrument)
            .unwrap(),
        1,
        "Kraken instrument refresh weight changed"
    );
    let kraken_tiers = kraken_risk
        .decode(&kraken_corpus.catalogs[0], &kraken_instrument)
        .expect("Kraken captured instruments marginLevels decode");
    assert_eq!(kraken_tiers.len(), 8, "Kraken catalog tier count changed");
    assert_eq!(
        kraken_tiers[0]
            .notional_floor
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("0"),
        "Kraken first additive notional boundary changed"
    );
    assert_eq!(
        kraken_tiers[0]
            .notional_cap
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("500000"),
        "Kraken next published boundary did not close tier one"
    );
    assert!(
        kraken_tiers.last().is_some_and(|tier| tier.open_ended),
        "Kraken final margin tier is not open-ended"
    );

    let gate_case = &CAPTURES[3];
    let gate_instrument = captured_instrument(gate_case);
    let gate_risk = venue_registry::venue(v1::ExiVenue::Gateio)
        .unwrap()
        .risk_tiers(v1::MarketType::Futures)
        .expect("Gate guide declares Futures risk tiers");
    let mut gate_url = Url::parse("https://api.gateio.ws").expect("Gate origin parses");
    assert_eq!(
        gate_risk.request(&mut gate_url, &gate_instrument).unwrap(),
        1,
        "Gate risk-tier request weight changed"
    );
    assert_eq!(
        gate_url.path(),
        "/api/v4/futures/usdt/risk_limit_tiers",
        "Gate risk-tier route changed"
    );
    assert_eq!(
        gate_url.query(),
        Some("contract=ETH_USDT"),
        "Gate risk-tier request omitted the native contract"
    );
    let gate_tiers = gate_risk.decode(
        br#"[
          {"tier":1,"risk_limit":"20000","initial_rate":"0.02","maintenance_rate":"0.01","leverage_max":"50","contract":"ZTX_USDT","deduction":"0"},
          {"tier":2,"risk_limit":"30000","initial_rate":"0.025","maintenance_rate":"0.013","leverage_max":"40","contract":"ZTX_USDT","deduction":"60"},
          {"tier":3,"risk_limit":"50000","initial_rate":"0.02857","maintenance_rate":"0.015","leverage_max":"35","contract":"ZTX_USDT","deduction":"120"}
        ]"#,
        &gate_instrument,
    )
    .expect("Gate documented risk_limit_tiers example decodes");
    assert_eq!(gate_tiers.len(), 3, "Gate risk-tier rows changed");
    assert_eq!(
        gate_tiers[1]
            .maintenance_deduction
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("60"),
        "Gate additive tier deduction was lost"
    );
    assert_eq!(
        gate_tiers[2]
            .maintenance_deduction
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("120"),
        "Gate next additive tier deduction was lost"
    );

    let kucoin_case = &CAPTURES[5];
    let kucoin_corpus = read_capture(kucoin_case);
    let kucoin_adapter = venue_registry::venue(v1::ExiVenue::Kucoin).unwrap();
    let bodies = kucoin_corpus
        .catalogs
        .iter()
        .map(Vec::as_slice)
        .collect::<Vec<_>>();
    let kucoin_snapshot = kucoin_adapter
        .decode_catalog(
            kucoin_case.market,
            &bodies,
            kucoin_corpus
                .catalog_time
                .expect("KuCoin catalog capture records observation time"),
        )
        .expect("KuCoin Futures catalog decodes");
    let xbt_instrument = kucoin_snapshot
        .instruments
        .into_iter()
        .find(|row| {
            row.provenance
                .as_ref()
                .is_some_and(|provenance| provenance.native_symbol == "XBTUSDTM")
        })
        .and_then(|row| row.instrument)
        .expect("retained KuCoin catalog contains XBTUSDTM");
    let kucoin_risk = kucoin_adapter
        .risk_tiers(v1::MarketType::Futures)
        .expect("KuCoin guide declares isolated Futures risk tiers");
    let mut kucoin_url =
        Url::parse("https://api-futures.kucoin.com").expect("KuCoin Futures origin parses");
    assert_eq!(
        kucoin_risk
            .request(&mut kucoin_url, &xbt_instrument)
            .unwrap(),
        5,
        "KuCoin risk-tier request weight changed"
    );
    assert_eq!(
        kucoin_url.path(),
        "/api/v1/contracts/risk-limit/XBTUSDTM",
        "KuCoin risk-tier route changed"
    );
    let kucoin_tiers = kucoin_risk.decode(
        br#"{"code":"200000","data":[
          {"symbol":"XBTUSDTM","level":1,"maxRiskLimit":100000,"minRiskLimit":0,"maxLeverage":125,"initialMargin":0.008,"maintainMargin":0.004},
          {"symbol":"XBTUSDTM","level":2,"maxRiskLimit":500000,"minRiskLimit":100000,"maxLeverage":100,"initialMargin":0.01,"maintainMargin":0.005}
        ]}"#,
        &xbt_instrument,
    )
    .expect("KuCoin documented risk-limit example decodes");
    assert_eq!(kucoin_tiers.len(), 2, "KuCoin risk tiers were lost");
    assert_eq!(
        kucoin_tiers[0]
            .notional_floor
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("0"),
        "KuCoin minimum risk bound changed"
    );
    assert_eq!(
        kucoin_tiers[0]
            .notional_cap
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("100000"),
        "KuCoin maximum risk bound changed"
    );
    assert_eq!(
        kucoin_tiers[1]
            .notional_floor
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("100000"),
        "KuCoin next tier lower bound changed"
    );
    assert_eq!(
        kucoin_tiers[1]
            .maximum_leverage
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("100"),
        "KuCoin maximum leverage changed"
    );

    let coinbase = venue_registry::venue(v1::ExiVenue::Coinbase).unwrap();
    let coinbase_terms = coinbase
        .margin_terms()
        .expect("Coinbase declares account-gated standard-margin formula terms");
    assert!(
        matches!(
            coinbase_terms.source,
            exi_venues::venue::adapter::MarginTermsSource::AccountStandardMarginFormula
        ),
        "Coinbase uses the standard-margin formula source"
    );
    assert!(
        coinbase.risk_tiers(v1::MarketType::Futures).is_none(),
        "Coinbase exposes an undeclared risk-tier schedule"
    );
}

/// Rule: a KuCoin public member the decoder requires is refused as a missing
/// field when it is absent, another type, or empty.
/// Owner: the KuCoin public frame decoder.
/// Interface: `KucoinFrameDecoder::decode` over hand-built envelopes, after the
/// retained Spot and Futures catalogs install their wire symbols.
/// Inputs: hand-built KuCoin envelopes that leave one required member absent,
/// wrong-typed or empty.
/// Must observe: `VenueDecodeError::MissingField(field)` for every former
/// `required_string` member, not a type mismatch or a later payload refusal.
/// Proof limit: the member refusals here; a complete frame's decoded values are
/// proven by the retained decode tier.
#[cfg(feature = "corpora")]
#[test]
fn kucoin_public_required_members_refuse_as_missing() {
    use exi_venues::venue::{RawVenueFrame, VenueDecodeError, VenueFrameDecoder};

    let capture = |directory: &str| {
        let case = CAPTURES
            .iter()
            .find(|case| case.directory == directory)
            .unwrap_or_else(|| panic!("KuCoin capture {directory} is registered"));
        read_capture(case)
    };
    let spot = capture("kucoin/spot-20261008");
    let futures = capture("kucoin/futures-20261008");
    for (market, corpus, directory) in [
        (v1::MarketType::Spot, &spot, "kucoin/spot-20261008"),
        (v1::MarketType::Futures, &futures, "kucoin/futures-20261008"),
    ] {
        venue_registry::kucoin::decode_catalog(
            market,
            &corpus.catalogs[0],
            corpus
                .catalog_time
                .clone()
                .unwrap_or_else(|| panic!("{directory} records its catalog time")),
        )
        .unwrap_or_else(|error| panic!("{directory} catalog decodes: {error}"));
    }

    let decode = |market: v1::MarketType, payload: &str| {
        let corpus = match market {
            v1::MarketType::Spot => &spot,
            v1::MarketType::Futures => &futures,
            v1::MarketType::Unspecified => unreachable!(),
        };
        let frame = RawVenueFrame::new(
            v1::ExiVenue::Kucoin,
            market,
            corpus.frames[0].connection.1,
            &corpus.frames[0].receive,
            payload.as_bytes(),
        )
        .expect("hand-built KuCoin frame satisfies the raw-frame contract");
        venue_registry::kucoin::KucoinFrameDecoder
            .decode(frame)
            .map(|_| ())
    };

    let cases = [
        (
            v1::MarketType::Spot,
            r#"{"type":"","topic":"/market/match:ETH-USDT"}"#,
            "type",
        ),
        (
            v1::MarketType::Spot,
            r#"{"type":7,"topic":"/market/match:ETH-USDT"}"#,
            "type",
        ),
        (
            v1::MarketType::Spot,
            r#"{"topic":"/market/match:ETH-USDT"}"#,
            "type",
        ),
        (
            v1::MarketType::Spot,
            r#"{"type":"message","topic":""}"#,
            "topic",
        ),
        (
            v1::MarketType::Spot,
            r#"{"type":"message","topic":"/market/match:ETH-USDT","data":{"symbol":"","price":"2000","size":"0.1","side":"buy","time":1700000000000,"sequence":1,"tradeId":"trade-1"}}"#,
            "symbol",
        ),
        (
            v1::MarketType::Spot,
            r#"{"type":"message","topic":"/market/match:ETH-USDT","data":{"symbol":"ETH-USDT","price":"2000","size":"0.1","side":"","time":1700000000000,"sequence":1,"tradeId":"trade-1"}}"#,
            "side",
        ),
        (
            v1::MarketType::Spot,
            r#"{"type":"message","topic":"/market/match:ETH-USDT","data":{"symbol":"ETH-USDT","price":"2000","size":"0.1","side":"buy","time":1700000000000,"sequence":1,"tradeId":""}}"#,
            "tradeId",
        ),
        (
            v1::MarketType::Spot,
            r#"{"type":"message","topic":"/market/level2:ETH-USDT","data":{"symbol":""}}"#,
            "symbol",
        ),
        (
            v1::MarketType::Spot,
            r#"{"type":"message","topic":"/market/snapshot:ETH-USDT","data":{"data":{"symbol":""}}}"#,
            "symbol",
        ),
        (
            v1::MarketType::Spot,
            r#"{"type":"message","topic":"/market/candles:ETH-USDT_1min","data":{"symbol":""}}"#,
            "symbol",
        ),
        (
            v1::MarketType::Futures,
            r#"{"type":"message","topic":"/contractMarket/level2:ETHUSDTM","data":{"change":""}}"#,
            "change",
        ),
        (
            v1::MarketType::Futures,
            r#"{"type":"message","topic":"/contract/instrument:ETHUSDTM","subject":"","data":{"timestamp":1700000000000}}"#,
            "subject",
        ),
    ];
    for (market, payload, field) in cases {
        match decode(market, payload) {
            Err(VenueDecodeError::MissingField(missing)) => assert_eq!(
                missing, field,
                "{payload} must refuse its empty or wrong-typed member as missing {field}"
            ),
            other => panic!("{payload} must refuse as missing {field}, got {other:?}"),
        }
    }
}

/// Rule: MEXC refuses an account-configuration setting it cannot apply with the setting's own
/// operation, not an unspecified one, so the typed refusal survives contract validation.
/// Owner: MEXC account-configuration adapter.
/// Interface: `VenueAccountConfiguration::apply_account_configuration` against a loopback
/// open-position answer.
/// Inputs: a margin-mode setting, a position-mode setting that names an instrument, and a
/// leverage setting whose open-position answer lists neither side.
/// Must observe: each refusal is an `Unsupported` failure naming SET_MARGIN_MODEL,
/// DERIVATIVES_CONFIGURATION and SET_LEVERAGE respectively, and each validates whole.
/// Proof limit: refusals only; no MEXC mutation is attempted.
#[tokio::test]
async fn mexc_account_configuration_refusals_name_their_operation() {
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Mexc as i32,
        account_uid: "offline-mexc-account".to_owned(),
    };
    let (origin, server) = serve_http_once(r#"{"success":true,"code":0,"data":[]}"#).await;
    let config = config_for(
        v1::ExiVenue::Mexc,
        &account.account_uid,
        VenueCredentials {
            api_key: SecretValue::new("offline-mexc-key".to_owned()),
            api_secret: SecretValue::new("offline-mexc-secret".to_owned()),
            api_passphrase: None,
        },
        origin,
    );
    let administration = venue_registry::venue(v1::ExiVenue::Mexc)
        .expect("MEXC is registered")
        .account_configuration(Some((
            &config,
            authority_for(&config, &account, WallClock::System),
        )))
        .expect("MEXC account configuration builds")
        .expect("MEXC declares account configuration");
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Futures as i32,
    };
    let instrument = v1::InstrumentIdentity {
        instrument_id: "instrument://mexc/futures/ETHUSDT".to_owned(),
        venue: v1::ExiVenue::Mexc as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "ETHUSDT".to_owned(),
    };
    let context = v1::ExecutionContext {
        account: Some(account),
        namespace: "alpha".to_owned(),
    };
    let apply = |command_id: &str, setting: v1::apply_account_configuration_request::Setting| {
        let request = v1::ApplyAccountConfigurationRequest {
            mutation: Some(v1::MutationIdentity {
                namespace: Some("alpha".to_owned()),
                command_id: command_id.to_owned(),
                context: Some(Box::new(context.clone())),
            }),
            account_scope: Some(scope.clone()),
            setting: Some(setting),
        };
        request
            .validate_contract()
            .expect("the settings apply satisfies the EXI contract");
        request
    };
    let refused_operation = |result: v1::ApplyAccountConfigurationResult| -> i32 {
        let Some(v1::apply_account_configuration_result::Outcome::Failure(failure)) =
            result.outcome
        else {
            panic!("the unsupported setting is refused")
        };
        failure
            .validate_contract()
            .expect("the refusal is a valid contract response");
        let Some(v1::operation_failure::Failure::Unsupported(unsupported)) = failure.failure else {
            panic!("the refusal is typed as unsupported")
        };
        unsupported.operation
    };

    let read = v1::GetAccountConfigurationRequest {
        context: Some(v1::ReadContext {
            whole_account: true,
            context: Some(Box::new(context.clone())),
            ..Default::default()
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: context.account.clone(),
            wallet: v1::WalletKind::Unified as i32,
        }),
        instrument: None,
    };
    read.validate_contract()
        .expect("a unified-wallet settings read satisfies the EXI contract");
    let read_result = administration
        .read_account_configuration("offline-mexc-client", &read)
        .await;
    let Some(v1::get_account_configuration_result::Outcome::Failure(failure)) = read_result.outcome
    else {
        panic!("the unified-wallet read is refused")
    };
    failure
        .validate_contract()
        .expect("the read refusal is a valid contract response");
    let Some(v1::operation_failure::Failure::Unsupported(unsupported)) = failure.failure else {
        panic!("the read refusal is typed as unsupported")
    };
    assert_eq!(
        unsupported.operation,
        v1::ExecutionOperation::DerivativesConfiguration as i32,
        "the read refusal names the derivatives-configuration operation"
    );

    let margin = apply(
        "offline-mexc-margin",
        v1::apply_account_configuration_request::Setting::MarginMode(
            v1::AccountMarginModeSetting {
                instrument: Some(instrument.clone()),
                margin_mode: v1::MarginMode::Isolated as i32,
            },
        ),
    );
    assert_eq!(
        refused_operation(
            administration
                .apply_account_configuration("offline-mexc-client", &margin)
                .await
        ),
        v1::ExecutionOperation::SetMarginModel as i32
    );

    let position = apply(
        "offline-mexc-position",
        v1::apply_account_configuration_request::Setting::PositionMode(
            v1::AccountPositionModeSetting {
                instrument: Some(instrument.clone()),
                position_mode: v1::PositionMode::OneWay as i32,
            },
        ),
    );
    assert_eq!(
        refused_operation(
            administration
                .apply_account_configuration("offline-mexc-client", &position)
                .await
        ),
        v1::ExecutionOperation::DerivativesConfiguration as i32
    );

    let leverage = apply(
        "offline-mexc-leverage",
        v1::apply_account_configuration_request::Setting::Leverage(v1::AccountLeverageSetting {
            instrument: Some(instrument),
            long_leverage: Some(exact_decimal("10")),
            short_leverage: Some(exact_decimal("10")),
        }),
    );
    assert_eq!(
        refused_operation(
            administration
                .apply_account_configuration("offline-mexc-client", &leverage)
                .await
        ),
        v1::ExecutionOperation::SetLeverage as i32
    );
    let request = server.await.expect("MEXC loopback server finishes");
    assert!(
        !request.is_empty(),
        "the leverage refusal reads the open positions first"
    );
}
