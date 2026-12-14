//! Offline public-API cases for EXI governance: raw relay preserves venue
//! facts, consumers share acquisition/budgets, and history preserves boundaries.
//! These cases make no claim about real venue transport or durable effects.
use exi_contract::v1;
use exi_contract::{format_instrument_id, public_matrix, ValidateContract};
use exi_gateway::demand::{DemandClass, DemandManager};
use exi_gateway::market_hub::{MarketStreamHub, MarketStreamLimits};
use exi_gateway::market_stream::UnsequencedMarketEvent;
use exi_gateway::private_stream::{PrivateStreamCoordinator, SourceFact};
use exi_gateway::scheduler::{
    BudgetDefinition, BudgetKey, BudgetMode, RequestBudgetCosts, RequestScope, RestScheduler,
    RestWorkClass, SafetyReservations, ScheduledRequest, SchedulerConfig,
};
use exi_gateway::subscription::{
    PhysicalSubscriptionDriver, PhysicalSubscriptionManager, SubscriptionOperation,
};
use exi_gateway::venue::historical::{finish_funding_page, FundingRatePageRequest};
use exi_gateway::venue::{
    adapter_support, concrete_venues, divide_venue_decimals_rounded, format_venue_decimal,
    multiply_venue_decimals, parse_venue_decimal, SourceSequence, VenueEventDraft,
};
use exi_syntax::decimal::{format_fixed_decimal, lex_decimal_token, DecimalToken};
use proptest::prelude::*;
use prost::Message;
use std::error::Error;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};
use tokio_stream::StreamExt;

fn instrument(venue: v1::ExiVenue, market: v1::MarketType) -> v1::InstrumentIdentity {
    let symbol = "BTCUSDT";
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(venue, market, symbol),
        venue: venue as i32,
        market_type: market as i32,
        venue_symbol: symbol.to_owned(),
    }
}

fn feed(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    family: v1::EventFamily,
    parameters: v1::FeedParameters,
) -> v1::FeedKey {
    v1::FeedKey {
        instrument: Some(instrument(venue, market)),
        family: family as i32,
        parameters: Some(parameters),
    }
}

fn decimal(value: &str) -> v1::ExactDecimal {
    parse_venue_decimal(value.as_bytes()).expect("documented venue decimal is valid")
}

fn receive_timestamp(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

fn producer_timestamp(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Producer as i32,
    }
}

fn trade_draft(feed_key: v1::FeedKey, epoch: u64) -> UnsequencedMarketEvent {
    trade_with_sequence(feed_key, epoch, 10)
}

fn depth_snapshot_draft(feed_key: v1::FeedKey, epoch: u64) -> UnsequencedMarketEvent {
    VenueEventDraft::new(
        feed_key,
        v1::SourceKind::Websocket,
        Some(v1::SourceChannel::BookTicker),
        epoch,
        receive_timestamp(1000),
        v1::NormalizedEventPayload {
            payload: Some(v1::normalized_event_payload::Payload::DepthSnapshot(
                v1::DepthSnapshotPayload {
                    bid_levels: vec![v1::DepthLevel {
                        price: Some(decimal("100")),
                        quantity: Some(decimal("2")),
                        source_sequence: None,
                    }],
                    ask_levels: vec![v1::DepthLevel {
                        price: Some(decimal("101")),
                        quantity: Some(decimal("3")),
                        source_sequence: None,
                    }],
                },
            )),
        },
    )
    .expect("depth snapshot draft is structurally valid")
    .with_source_sequence(
        SourceSequence::new(epoch, epoch, None).expect("source sequence is valid"),
    )
    .build()
    .expect("depth snapshot draft builds")
}

fn trade_with_sequence(feed_key: v1::FeedKey, epoch: u64, sequence: u64) -> UnsequencedMarketEvent {
    VenueEventDraft::new(
        feed_key,
        v1::SourceKind::Websocket,
        Some(v1::SourceChannel::Trade),
        epoch,
        receive_timestamp(1000),
        v1::NormalizedEventPayload {
            payload: Some(v1::normalized_event_payload::Payload::Trade(
                v1::TradePayload {
                    price: Some(decimal("100")),
                    quantity: Some(decimal("2")),
                    side: v1::MarketSide::Buy as i32,
                    trade_id: Some("trade-1".to_owned()),
                },
            )),
        },
    )
    .expect("public trade draft is structurally valid")
    .with_source_sequence(
        SourceSequence::new(sequence, sequence, None).expect("source sequence is valid"),
    )
    .build()
    .expect("public trade draft builds")
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, failure_persistence: None, ..ProptestConfig::default() })]
    #[test]
    fn production_decimal_formatter_round_trips(unscaled in (i128::MIN + 1)..=i128::MAX, scale in 0_i32..=16) {
        let expected = format_fixed_decimal(unscaled, scale.try_into().unwrap());
        let wire = decimal(&expected);
        let text = format_venue_decimal(&wire).unwrap();
        let recovered = lex_decimal_token(text.as_bytes()).unwrap();
        prop_assert_eq!(recovered.unscaled * 10_i128.pow((scale - recovered.scale).try_into().unwrap()), unscaled);
        prop_assert_eq!(format_venue_decimal(&decimal(&text)).unwrap(), text);
    }
}

#[test]
fn venue_client_id_boundaries_and_character_sets() {
    // Venue declarations document these byte limits; the common.proto wire
    // adds the shared ASCII alphabet and a 36-byte maximum.
    for (venue, limit, allowed_punctuation) in [
        (v1::ExiVenue::Binance, 36, "-_.:/"),
        (v1::ExiVenue::Bybit, 36, "-_"),
        (v1::ExiVenue::Mexc, 32, "-_.:/"),
        (v1::ExiVenue::Okx, 32, ""),
        (v1::ExiVenue::Kraken, 18, "-_.:/"),
        (v1::ExiVenue::Kucoin, 36, "-_.:/"),
        (v1::ExiVenue::Coinbase, 36, "-_.:/"),
        (v1::ExiVenue::Gateio, 28, "-_.:/"),
    ] {
        let rule = adapter_support(venue).client_order_id;
        let reference = |id: String| v1::OrderReference {
            account_scope: Some(v1::ExecutionAccountScope {
                account: Some(v1::AccountIdentity {
                    venue: venue as i32,
                    account_uid: "a".into(),
                }),
                wallet: v1::WalletKind::Spot as i32,
            }),
            instrument: Some(instrument(venue, v1::MarketType::Spot)),
            client_order_id: Some(id),
            exchange_order_id: None,
        };
        for length in [limit - 1, limit, limit + 1] {
            let id = "a".repeat(length);
            let accepted = rule.accepts(&id) && reference(id).validate_contract().is_ok();
            assert_eq!(accepted, length <= limit, "{venue:?}/{length}");
        }
        for byte in 0_u8..=127 {
            let ch = char::from(byte);
            let id = format!("a{ch}Z9");
            let expected = ch.is_ascii_alphanumeric() || allowed_punctuation.contains(ch);
            assert_eq!(
                rule.accepts(&id) && reference(id).validate_contract().is_ok(),
                expected,
                "{venue:?}/{byte}"
            );
        }
        for id in ["", "é", "a🦀", " a", "a "] {
            assert!(!(rule.accepts(id) && reference(id.into()).validate_contract().is_ok()));
        }
    }
}

#[test]
fn contract_size_factors_and_rounding_are_exact_for_both_signs() {
    for value in [-125_i128, 125] {
        for power in 0..=16 {
            let factor = format!("1e-{power}");
            let product =
                multiply_venue_decimals(&decimal(&value.to_string()), &decimal(&factor)).unwrap();
            let expected = format_fixed_decimal(value, power);
            assert_eq!(
                format_venue_decimal(&product).unwrap(),
                format_venue_decimal(&decimal(&expected)).unwrap()
            );
            let reciprocal = format!("1e{power}");
            let product =
                multiply_venue_decimals(&decimal(&value.to_string()), &decimal(&reciprocal))
                    .unwrap();
            assert_eq!(
                lex_decimal_token(format_venue_decimal(&product).unwrap().as_bytes()).unwrap(),
                DecimalToken {
                    unscaled: value * 10_i128.pow(power as u32),
                    scale: 0
                }
            );
        }
        let product =
            multiply_venue_decimals(&decimal(&value.to_string()), &decimal("0.04")).unwrap();
        assert_eq!(
            format_venue_decimal(&product).unwrap(),
            (value / 25).to_string()
        );
    }
    for (numerator, denominator, expected) in [
        ("1", "20000000000000000", "0"),
        ("3", "20000000000000000", "0.0000000000000002"),
        ("-1", "20000000000000000", "0"),
        ("-3", "20000000000000000", "-0.0000000000000002"),
        ("1", "8", "0.125"),
        ("1", "6", "0.1666666666666667"),
    ] {
        let quotient =
            divide_venue_decimals_rounded(&decimal(numerator), &decimal(denominator)).unwrap();
        assert_eq!(format_venue_decimal(&quotient).unwrap(), expected);
    }
    assert!(divide_venue_decimals_rounded(&decimal("1"), &decimal("0")).is_err());
    assert!(multiply_venue_decimals(&decimal(&i128::MAX.to_string()), &decimal("2")).is_err());
}

#[test]
fn zero_at_negative_scale_formats_as_a_parseable_decimal_token() {
    let wire = exi_contract::encode_exact_decimal(DecimalToken {
        unscaled: 0,
        scale: -1,
    })
    .unwrap();
    let text = format_venue_decimal(&wire).unwrap();
    assert_eq!(
        exi_contract::parse_exact_decimal_token(text.as_bytes())
            .unwrap()
            .unscaled,
        vec![0]
    );
}

#[test]
fn minimum_signed_wire_decimal_can_be_formatted() {
    for unscaled in [i128::MIN + 1, i128::MIN] {
        let wire = exi_contract::encode_exact_decimal(DecimalToken { unscaled, scale: 0 }).unwrap();
        wire.validate_contract().unwrap();
        assert_eq!(format_venue_decimal(&wire).unwrap(), unscaled.to_string());
    }
}

#[test]
fn venue_window_is_shared_completion_does_not_refill_and_rollover_does() {
    let venue = v1::ExiVenue::Binance;
    let keys = [
        BudgetKey::Venue(venue),
        BudgetKey::Ip {
            venue,
            egress_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        },
        BudgetKey::Endpoint {
            venue,
            endpoint_bucket: "spot".into(),
        },
    ];
    let config = SchedulerConfig::new(
        keys.iter()
            .map(|key| {
                BudgetDefinition::new(
                    key.clone(),
                    6,
                    BudgetMode::VenueWindow,
                    SafetyReservations::default(),
                )
                .unwrap()
            })
            .collect(),
    )
    .unwrap();
    let mut scheduler = RestScheduler::new(config);
    let a = scheduler.try_dispatch(scheduled_request("a")).unwrap();
    let b = scheduler.try_dispatch(scheduled_request("b")).unwrap();
    scheduler.complete(a.dispatch_id).unwrap();
    scheduler.complete(b.dispatch_id).unwrap();
    let deferred = scheduler.try_dispatch(scheduled_request("c")).unwrap_err();
    assert!(matches!(
        deferred.reason,
        exi_gateway::AdmissionRejectionReason::BudgetExhausted(_)
    ));
    for key in &keys {
        assert_eq!(scheduler.budget_total_snapshot(key).unwrap().used, 2);
        scheduler.refill_venue_window(key).unwrap();
        assert_eq!(scheduler.budget_total_snapshot(key).unwrap().used, 0);
    }
    // A deferred work item is returned intact, so it can be admitted later.
    let c = scheduler.try_dispatch(deferred.request).unwrap();
    assert_eq!(c.request_id, "c");
    let duplicate = scheduler.try_dispatch(scheduled_request("c")).unwrap_err();
    assert!(matches!(
        duplicate.reason,
        exi_gateway::AdmissionRejectionReason::DuplicateRequestId
    ));
    scheduler.complete(c.dispatch_id).unwrap();
}

#[test]
fn rest_authority_distinguishes_own_budget_deferral_from_consumer_calls_and_venue_deferral() {
    let config = exi_gateway::ExiConfig::public().unwrap();
    let venue_config = config
        .venues
        .into_iter()
        .find(|v| v.venue == v1::ExiVenue::Binance)
        .unwrap();
    let authority = exi_gateway::RestAuthority::with_rate_limits(
        &[venue_config],
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        vec![exi_gateway::VenueRestRateLimits::new(
            v1::ExiVenue::Binance,
            6,
            6,
            6,
            std::time::Duration::from_secs(60),
        )
        .unwrap()],
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let acquire = |consumer: &str| {
        authority.acquire_recovery_public(
            consumer,
            RestWorkClass::PublicSupplement,
            v1::ExiVenue::Binance,
            v1::MarketType::Spot,
            1,
        )
    };
    drop(acquire("a").unwrap());
    drop(acquire("b").unwrap());
    assert!(
        acquire("c").is_err(),
        "EXI work shares the exhausted window"
    );
    drop(
        authority
            .acquire_public(
                "consumer",
                RestWorkClass::PublicSupplement,
                v1::ExiVenue::Binance,
                v1::MarketType::Spot,
                1,
            )
            .unwrap(),
    );
    authority
        .record_public_venue_deferral(
            v1::ExiVenue::Binance,
            v1::MarketType::Spot,
            std::time::Duration::from_secs(60),
            "HTTP 429 Retry-After: 60",
        )
        .unwrap();
    assert!(matches!(
        authority.acquire_public(
            "consumer",
            RestWorkClass::PublicSupplement,
            v1::ExiVenue::Binance,
            v1::MarketType::Spot,
            1
        ),
        Err(exi_gateway::RestAuthorityError::VenueDeferred { .. })
    ));
    // The venue's spot deferral does not become a futures or transport failure.
    drop(
        authority
            .acquire_public(
                "consumer",
                RestWorkClass::PublicSupplement,
                v1::ExiVenue::Binance,
                v1::MarketType::Futures,
                1,
            )
            .unwrap(),
    );
}

#[test]
fn every_venue_budget_reaches_rest_authority_with_its_declared_window() {
    // The declaration comments cite each venue's rate documentation. Kraken's
    // decaying pools are native limits; its 10,000 local slots are not one.
    let config = exi_gateway::ExiConfig::public().unwrap();
    let authority = exi_gateway::RestAuthority::new(
        &config.venues,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let measurements = authority.measurements().unwrap();
    for (venue, shared, spot, futures, window_s) in [
        (v1::ExiVenue::Binance, 8400, 6000, 2400, 60),
        (v1::ExiVenue::Bybit, 600, 600, 600, 5),
        (v1::ExiVenue::Mexc, 20, 20, 20, 2),
        (v1::ExiVenue::Okx, 20, 20, 20, 2),
        (v1::ExiVenue::Kucoin, 2000, 4000, 2000, 30),
        (v1::ExiVenue::Coinbase, 50, 50, 50, 1),
        (v1::ExiVenue::Gateio, 200, 200, 200, 10),
    ] {
        for (key, expected) in [
            (BudgetKey::Venue(venue), shared),
            (
                BudgetKey::Ip {
                    venue,
                    egress_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
                },
                shared,
            ),
            (
                BudgetKey::Endpoint {
                    venue,
                    endpoint_bucket: "spot-rest".into(),
                },
                spot,
            ),
            (
                BudgetKey::Endpoint {
                    venue,
                    endpoint_bucket: "futures-rest".into(),
                },
                futures,
            ),
        ] {
            let actual = measurements
                .windows
                .iter()
                .find(|window| window.key == key)
                .unwrap();
            assert_eq!(actual.capacity, expected, "{key:?}");
            assert_eq!(actual.window, std::time::Duration::from_secs(window_s));
            assert_eq!(actual.used, 0);
        }
    }
    for (market, kind, capacity, units, decay) in [
        (
            v1::MarketType::Spot,
            v1::RateLimitWindowKind::RequestWeight,
            45000,
            3000,
            1,
        ),
        (
            v1::MarketType::Spot,
            v1::RateLimitWindowKind::OrderCount,
            60000,
            1000,
            1,
        ),
        (
            v1::MarketType::Futures,
            v1::RateLimitWindowKind::RequestWeight,
            500000,
            1000,
            50,
        ),
    ] {
        let actual = measurements
            .decaying
            .iter()
            .find(|pool| {
                pool.venue == v1::ExiVenue::Kraken
                    && pool.market_type == market
                    && pool.kind == kind
            })
            .unwrap();
        assert_eq!(
            (
                actual.capacity_units,
                actual.units_per_point,
                actual.decay_units_per_ms
            ),
            (capacity, units, decay)
        );
    }
}

fn funding_row(time_ms: i64, rate_type: Option<&str>) -> v1::HistoricalFundingRate {
    v1::HistoricalFundingRate {
        funding_time: Some(v1::Timestamp {
            epoch_value: time_ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        }),
        rate: Some(decimal("0.001")),
        rate_type: rate_type.map(str::to_owned),
        mark_price: None,
        interval_ms: None,
    }
}

#[test]
fn funding_history_empty_partial_boundary_and_same_time_rows_in_both_directions() {
    let instrument = instrument(v1::ExiVenue::Binance, v1::MarketType::Futures);
    for newest_first in [false, true] {
        let request = FundingRatePageRequest {
            instrument: &instrument,
            start_ms: 0,
            end_exclusive_ms: 300,
            observed_at_ms: 1000,
            page_size: 3,
            boundary_rows: &[],
        };
        for rows in [
            vec![],
            vec![funding_row(0, None)],
            vec![funding_row(299, None), funding_row(0, None)],
        ] {
            let expected_len = rows.len();
            let page = finish_funding_page(rows, &request, newest_first, 3).unwrap();
            assert_eq!(page.rates.len(), expected_len);
            assert!(
                page.remaining.is_none(),
                "partial native page ends the window"
            );
        }
        for invalid in [
            vec![funding_row(-1, None)],
            vec![funding_row(300, None)],
            vec![funding_row(100, None), funding_row(100, None)],
        ] {
            assert!(finish_funding_page(invalid, &request, newest_first, 3).is_err());
        }
        let rows = vec![
            funding_row(100, Some("funding")),
            funding_row(100, Some("settlement")),
            funding_row(200, None),
        ];
        let first = finish_funding_page(rows, &request, newest_first, 3).unwrap();
        let remaining = first.remaining.unwrap();
        assert_eq!(remaining.start_ms, if newest_first { 0 } else { 200 });
        assert_eq!(
            remaining.end_exclusive_ms,
            if newest_first { 101 } else { 300 }
        );
        assert_eq!(
            remaining.boundary_rows.len(),
            if newest_first { 2 } else { 1 }
        );
        let boundary_time = if newest_first { 100 } else { 200 };
        let boundary = [v1::HistoricalFundingRateIdentity {
            funding_time: funding_row(boundary_time, Some("funding")).funding_time,
            rate_type: Some("funding".into()),
        }];
        let next_request = FundingRatePageRequest {
            boundary_rows: &boundary,
            ..request
        };
        let next = finish_funding_page(
            vec![
                funding_row(boundary_time, Some("funding")),
                funding_row(boundary_time, Some("settlement")),
            ],
            &next_request,
            newest_first,
            3,
        )
        .unwrap();
        assert_eq!(next.rates.len(), 1);
        assert_eq!(next.rates[0].rate_type.as_deref(), Some("settlement"));
    }
}

#[test]
fn native_book_snapshot_delta_sequence_loss_reconnect_crossing_and_empty_side() {
    use exi_gateway::venue::{NativeBook, RawVenueFrame};
    // Kraken Futures book protocol: a snapshot seeds seq, updates increment
    // it by one, qty=0 deletes. Governance "The book" requires loss of proof
    // on gaps/reconnect/crossing. These are synthetic protocol inputs, not a
    // claim about a live venue. EXI's production decoder and ladder are used.
    exi_venues::venue_registry::kraken::decode_catalog(
        v1::MarketType::Futures,
        br#"{
      "result":"success","instruments":[{"symbol":"PF_XBTUSD","type":"flexible_futures",
      "base":"XBT","quote":"USD","tickSize":"1","contractSize":"1",
      "contractValueTradePrecision":0,"tradeable":true,"postOnly":false,"isExpired":false,
      "fundingRateCoefficient":"1"}]}"#,
        receive_timestamp(1000),
    )
    .unwrap();
    let instrument = v1::InstrumentIdentity {
        instrument_id: "instrument://kraken/futures/PFXBTUSD".into(),
        venue: v1::ExiVenue::Kraken as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "PFXBTUSD".into(),
    };
    let snapshot = r#"{"feed":"book_snapshot","product_id":"PF_XBTUSD","seq":10,"timestamp":1000,
        "bids":[{"price":"99","qty":"1"}],"asks":[{"price":"101","qty":"2"}]}"#;
    let stamp = receive_timestamp(1001);
    let decode = |decoder: &mut dyn exi_gateway::venue::VenueFrameDecoder, epoch, text: &str| {
        decoder.decode(
            RawVenueFrame::new(
                v1::ExiVenue::Kraken,
                v1::MarketType::Futures,
                epoch,
                &stamp,
                text.as_bytes(),
            )
            .unwrap(),
        )
    };
    for (epoch, sequence, price, quantity, current) in [
        (1, 11, "100", "2", true),  // next delta
        (1, 10, "100", "2", false), // duplicate snapshot sequence
        (1, 9, "100", "2", false),  // stale delta
        (1, 12, "100", "2", false), // sequence gap
        (2, 11, "100", "2", false), // replacement connection
        (1, 11, "101", "2", false), // locked book
        (1, 11, "102", "2", false), // crossed book
        (1, 11, "99", "0", true),   // venue-proved empty bid side
    ] {
        let mut decoder = exi_venues::venue_registry::venue(v1::ExiVenue::Kraken)
            .unwrap()
            .decoder(v1::MarketType::Futures);
        decode(decoder.as_mut(), 1, snapshot).unwrap();
        assert!(matches!(
            decoder.native_book(&instrument).unwrap(),
            NativeBook::Current { .. }
        ));
        let delta = format!(
            r#"{{"feed":"book","product_id":"PF_XBTUSD","seq":{sequence},
            "timestamp":1002,"side":"buy","price":"{price}","qty":"{quantity}"}}"#
        );
        let events = decode(decoder.as_mut(), epoch, &delta).unwrap();
        assert_eq!(
            events.len(),
            1,
            "raw level remains observable after loss of book proof"
        );
        match decoder.native_book(&instrument).unwrap() {
            NativeBook::Current { levels, point, .. } => {
                assert!(current, "{epoch}/{sequence}/{price}");
                assert_eq!(point.venue_sequence, Some(11));
                assert_eq!(point.connection_epoch, 1);
                if quantity == "0" {
                    assert!(levels.best_bid().is_none());
                } else {
                    let (bid, quantity) = levels.best_bid().unwrap();
                    assert_eq!(format_venue_decimal(bid.as_wire()).unwrap(), "100");
                    assert_eq!(format_venue_decimal(quantity.as_wire()).unwrap(), "2");
                }
            }
            NativeBook::AwaitingSnapshot => assert!(!current),
            NativeBook::NotMaintained => panic!("native book was not exercised"),
        }
        assert_eq!(decoder.take_broken_chains().len(), usize::from(!current));
        decode(decoder.as_mut(), 2, snapshot).unwrap();
        let NativeBook::Current { point, .. } = decoder.native_book(&instrument).unwrap() else {
            panic!("snapshot must recover")
        };
        assert_eq!(point.connection_epoch, 2);
        assert_eq!(point.venue_sequence, Some(10));
    }
}

#[tokio::test]
async fn historical_service_refuses_same_length_continuation_tampering_before_any_io() {
    let mut config = exi_gateway::ExiConfig::public().unwrap();
    for venue in &mut config.venues {
        let http = url::Url::parse("http://127.0.0.1:1").unwrap();
        let ws = url::Url::parse("ws://127.0.0.1:1").unwrap();
        venue.endpoints_override = Some(exi_gateway::VenueEndpoints {
            spot_rest: http.clone(),
            futures_rest: http,
            spot_public_ws: ws.clone(),
            futures_public_ws: ws.clone(),
            spot_business_ws: ws.clone(),
            futures_business_ws: ws.clone(),
            spot_private_ws: ws.clone(),
            futures_private_ws: ws,
        });
    }
    let authority = exi_gateway::RestAuthority::new(
        &config.venues,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let service = exi_gateway::HistoricalKlineService::new(&config, authority).unwrap();
    let source = |ms| v1::Timestamp {
        epoch_value: ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    };
    let original = v1::HistoricalKlineRequest {
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
        interval: "1m".into(),
        start_time: Some(source(0)),
        end_time_exclusive: Some(source(120000)),
        page_size: 1,
        demand_class: v1::DemandClass::Ordinary as i32,
        continuation: None,
    };
    let continuation = v1::HistoricalKlineContinuation {
        next_open_time: Some(source(60000)),
        query_fingerprint_sha256: exi_contract::historical_kline_query_fingerprint(&original)
            .to_vec(),
    };
    for change in 0..6 {
        let mut request = original.clone();
        request.continuation = Some(continuation.clone());
        match change {
            0 => {
                request
                    .continuation
                    .as_mut()
                    .unwrap()
                    .query_fingerprint_sha256[0] ^= 1
            }
            1 => request.interval = "5m".into(),
            2 => request.start_time = Some(source(-60000)),
            3 => request.end_time_exclusive = Some(source(180000)),
            4 => request.page_size = 2,
            5 => {
                request.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Futures))
            }
            _ => unreachable!(),
        }
        request.validate_contract().unwrap();
        let result = service.get("core", None, &request).await;
        let Some(v1::historical_kline_result::Outcome::Problem(problem)) = result.outcome else {
            panic!("tampered query was accepted")
        };
        assert_eq!(
            problem.category,
            v1::ProblemCategory::InvalidArgument as i32
        );
    }
}

/// A recent page reaches the last closed candle, and EXI never holds the two
/// newest closed candles. EXI answers the candles it holds and reads Binance
/// only from the first open it does not hold, also when what it holds has a
/// hole; the page is byte for byte the page a full venue read returns. The
/// limit Binance receives and the weight EXI charges follow the candles the
/// window holds, for candles and mark candles. The loopback serves retained
/// Binance USD-M bytes unchanged, as Binance selects them.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn recent_kline_page_reads_only_its_unheld_tail_and_equals_a_full_read() {
    use exi_gateway::venue::historical::{HistoricalInterval, KlinePageRequest};
    use serde_json::value::RawValue;
    use std::collections::BTreeMap;

    // 1,500 one-minute BTCUSDT candles; the first opens at FIRST_OPEN_MS.
    let klines: &'static str =
        exi_test::corpora::read_to_string("binance/weight-budget-20261022/klines.json").leak();
    const FIRST_OPEN_MS: i64 = 1_792_540_800_000;
    // 60 one-minute ETHUSDT mark candles; the first opens at MARK_OPEN_MS.
    let mark_klines: &'static str =
        exi_test::corpora::read_to_string("rest/binance-futures-20261012/responses/0003.body")
            .leak();
    const MARK_OPEN_MS: i64 = 1_791_813_780_000;
    const MINUTE_MS: i64 = 60_000;
    // Binance USD-M weighs a candle and a mark-candle request by its limit,
    // and a time read at 1.
    // https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Kline-Candlestick-Data
    // https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Mark-Price-Kline-Candlestick-Data
    // https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Check-Server-Time
    let documented_weight = |limit: u64| -> u64 {
        match limit {
            1..=99 => 1,
            100..=499 => 2,
            _ => 5,
        }
    };
    let open = |index: i64| FIRST_OPEN_MS + index * MINUTE_MS;
    let rows = |body: &'static str| -> Vec<(i64, &'static str)> {
        serde_json::from_str::<Vec<&RawValue>>(body)
            .unwrap()
            .into_iter()
            .map(|row| {
                let open_ms = serde_json::from_str::<Vec<&RawValue>>(row.get()).unwrap()[0]
                    .get()
                    .parse()
                    .unwrap();
                (open_ms, row.get())
            })
            .collect()
    };
    let paths = Arc::new(BTreeMap::from([
        ("/fapi/v1/klines", rows(klines)),
        ("/fapi/v1/markPriceKlines", rows(mark_klines)),
    ]));
    assert_eq!(paths["/fapi/v1/klines"].len(), 1_500);
    assert_eq!(paths["/fapi/v1/klines"][0].0, open(0));
    assert_eq!(paths["/fapi/v1/markPriceKlines"].len(), 60);
    assert_eq!(paths["/fapi/v1/markPriceKlines"][0].0, MARK_OPEN_MS);

    #[derive(Default)]
    struct Venue {
        now_ms: i64,
        time_reads: u64,
        candle_reads: Vec<(String, BTreeMap<String, String>)>,
    }
    let venue = Arc::new(Mutex::new(Venue::default()));
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let origin: url::Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let served = Arc::clone(&venue);
    let served_paths = Arc::clone(&paths);
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let mut venue = served.lock().unwrap();
                let body = if uri.path() == "/fapi/v1/time" {
                    venue.time_reads += 1;
                    format!(r#"{{"serverTime":{}}}"#, venue.now_ms)
                } else {
                    let rows = &served_paths[uri.path()];
                    let query: BTreeMap<String, String> =
                        url::Url::parse(&format!("http://venue{uri}"))
                            .unwrap()
                            .query_pairs()
                            .into_owned()
                            .collect();
                    // The candles that open within [startTime, endTime],
                    // oldest first, at most `limit` of them.
                    let window = query["startTime"].parse::<i64>().unwrap()
                        ..=query["endTime"].parse::<i64>().unwrap();
                    let limit = query["limit"].parse().unwrap();
                    venue.candle_reads.push((uri.path().to_owned(), query));
                    let candles = rows
                        .iter()
                        .filter(|(open_ms, _)| window.contains(open_ms))
                        .take(limit)
                        .map(|(_, row)| *row)
                        .collect::<Vec<_>>();
                    format!("[{}]", candles.join(","))
                };
                async move { body }
            }),
        )
        .await
        .unwrap();
    });

    let mut config = exi_gateway::ExiConfig::public().unwrap();
    config.venues.retain(|v| v.venue == v1::ExiVenue::Binance);
    let mut endpoints = config.venues[0].endpoints();
    endpoints.futures_rest = origin;
    config.venues[0].endpoints_override = Some(endpoints);
    let new_service = || {
        let authority = exi_gateway::RestAuthority::new(
            &config.venues,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            SafetyReservations::default(),
            exi_gateway::WallClock::System,
        )
        .unwrap();
        exi_gateway::HistoricalKlineService::new(&config, authority).unwrap()
    };
    let source = |epoch_value: i64| v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    };
    let charged = |service: &exi_gateway::HistoricalKlineService| {
        service
            .rest_authority()
            .measurements()
            .unwrap()
            .venues
            .into_iter()
            .find(|(venue, ..)| *venue == v1::ExiVenue::Binance)
            .unwrap()
            .2
    };
    // The one candle request a page sent to `path`, and the number of time
    // reads EXI made for it. Binance's clock stands in October 2026, far
    // from this host's, so EXI reads it before every page.
    let sent = |path: &str| {
        let mut venue = venue.lock().unwrap();
        assert_eq!(venue.candle_reads.len(), 1, "one candle request per page");
        let (sent_path, query) = venue.candle_reads.pop().unwrap();
        assert_eq!(sent_path, path);
        (query, std::mem::take(&mut venue.time_reads))
    };
    // One page read as a chart reads recent candles: page size 1,000, ending
    // one interval past its anchor. Returns the page, the request Binance
    // received and the weight EXI charged for it.
    let read = async |service: &exi_gateway::HistoricalKlineService, first: i64, end: i64| {
        let before = charged(service);
        let request = v1::HistoricalKlineRequest {
            instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
            interval: "1m".into(),
            start_time: Some(source(open(first))),
            end_time_exclusive: Some(source(open(end))),
            page_size: 1_000,
            demand_class: v1::DemandClass::Ordinary as i32,
            continuation: None,
        };
        let page = match service.get("chart", None, &request).await.outcome {
            Some(v1::historical_kline_result::Outcome::Page(page)) => page,
            other => panic!("the read failed: {other:?}"),
        };
        let (query, time_reads) = sent("/fapi/v1/klines");
        (page, query, charged(service) - before - time_reads)
    };
    let unobserved = |page: &v1::HistoricalKlinePage| {
        let mut page = page.clone();
        page.observed_at = None;
        page.encode_to_vec()
    };

    // Binance's candle at index 1,000 is forming. A cold read of the 420
    // closed candles before it asks for 420, at 420's weight, not 1,000's.
    venue.lock().unwrap().now_ms = open(1_000) + 30_000;
    let service = new_service();
    let (full, sent_query, weight) = read(&service, 580, 1_001).await;
    assert_eq!(sent_query["startTime"], open(580).to_string());
    assert_eq!(sent_query["endTime"], (open(1_000) - 1).to_string());
    assert_eq!(sent_query["limit"], "420");
    assert_eq!(weight, documented_weight(420));
    assert!(weight < documented_weight(1_000));
    // The page is the retained answer's candles, decoded.
    let metadata = exi_venues::kline_interval::canonical_chart_kline_interval("1m").unwrap();
    let identity = instrument(v1::ExiVenue::Binance, v1::MarketType::Futures);
    let retained = exi_venues::venue_registry::venue(v1::ExiVenue::Binance)
        .unwrap()
        .decode_klines(
            klines.as_bytes(),
            &KlinePageRequest {
                instrument: &identity,
                market: v1::MarketType::Futures,
                interval: HistoricalInterval {
                    canonical: metadata.token,
                    boundary: metadata.boundary,
                    calendar_week_anchor: None,
                    wire: "1m",
                },
                cursor_ms: open(0),
                end_inclusive_ms: open(1_500) - 1,
                page_end_exclusive_ms: open(1_500),
                page_size: 1_500,
                wire_page_size: 1_500,
            },
        )
        .unwrap()
        .0;
    assert_eq!(full.klines.as_slice(), &retained[580..1_000]);
    assert_eq!(full.continuation, None);

    // The same read again. EXI holds every candle but the newest two, answers
    // those it holds, and asks Binance for two from the first it lacks.
    let (merged, sent_query, weight) = read(&service, 580, 1_001).await;
    assert_eq!(sent_query["startTime"], open(998).to_string());
    assert_eq!(sent_query["endTime"], (open(1_000) - 1).to_string());
    assert_eq!(sent_query["limit"], "2");
    assert_eq!(weight, documented_weight(2));
    assert_eq!(merged.encode_to_vec(), full.encode_to_vec());

    // Another EXI holds [580, 700) and [800, 998), with a hole between. It
    // answers the candles before the hole and reads Binance from the hole on.
    let holed = new_service();
    let (before_hole, ..) = read(&holed, 580, 700).await;
    read(&holed, 800, 1_001).await;
    let (bridged, sent_query, weight) = read(&holed, 580, 1_001).await;
    assert_eq!(sent_query["startTime"], open(700).to_string());
    assert_eq!(sent_query["endTime"], (open(1_000) - 1).to_string());
    assert_eq!(sent_query["limit"], "300");
    assert_eq!(weight, documented_weight(300));
    assert_eq!(bridged.observed_at, before_hole.observed_at);
    assert_eq!(unobserved(&bridged), unobserved(&full));

    // A minute later the window moves on. EXI holds 417 of its candles and
    // reads three; a cold EXI reads all 420 of the same window.
    venue.lock().unwrap().now_ms = open(1_001) + 30_000;
    let (polled, sent_query, weight) = read(&service, 581, 1_002).await;
    assert_eq!(sent_query["startTime"], open(998).to_string());
    assert_eq!(sent_query["endTime"], (open(1_001) - 1).to_string());
    assert_eq!(sent_query["limit"], "3");
    assert_eq!(weight, documented_weight(3));
    let (expected, sent_query, weight) = read(&new_service(), 581, 1_002).await;
    assert_eq!(sent_query["startTime"], open(581).to_string());
    assert_eq!(sent_query["limit"], "420");
    assert_eq!(weight, documented_weight(420));
    // The page states the earliest time EXI read one of its candles.
    assert_eq!(polled.observed_at, full.observed_at);
    assert_eq!(unobserved(&polled), unobserved(&expected));

    // A mark-candle read of the 60 retained mark candles, page size 1,000:
    // Binance receives 60 and EXI charges 60's weight.
    venue.lock().unwrap().now_ms = MARK_OPEN_MS + 60 * MINUTE_MS + 30_000;
    let before = charged(&service);
    let request = v1::HistoricalMarkPriceKlineRequest {
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format_instrument_id(
                v1::ExiVenue::Binance,
                v1::MarketType::Futures,
                "ETHUSDT",
            ),
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: "ETHUSDT".to_owned(),
        }),
        interval: "1m".into(),
        start_time: Some(source(MARK_OPEN_MS)),
        end_time_exclusive: Some(source(MARK_OPEN_MS + 61 * MINUTE_MS)),
        page_size: 1_000,
        continuation: None,
        demand_class: v1::DemandClass::Ordinary as i32,
    };
    let page = match service
        .get_mark_price_klines("chart", None, &request)
        .await
        .outcome
    {
        Some(v1::historical_mark_price_kline_result::Outcome::Page(page)) => page,
        other => panic!("the mark-candle read failed: {other:?}"),
    };
    let (sent_query, time_reads) = sent("/fapi/v1/markPriceKlines");
    assert_eq!(sent_query["startTime"], MARK_OPEN_MS.to_string());
    assert_eq!(sent_query["limit"], "60");
    assert_eq!(
        charged(&service) - before - time_reads,
        documented_weight(60)
    );
    assert_eq!(page.klines.len(), 60);

    // Every other venue and market charges a Kline page the same whatever
    // its size, so following the window changes no other charge.
    for declaration in exi_venues::venue_registry::declarations() {
        let adapter = exi_venues::venue_registry::venue(declaration.venue).unwrap();
        for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
            if (declaration.venue, market) != (v1::ExiVenue::Binance, v1::MarketType::Futures) {
                assert_eq!(
                    adapter.historical_request_weight(market, 420),
                    adapter.historical_request_weight(market, 1_000),
                    "{:?} {market:?}",
                    declaration.venue
                );
            }
        }
    }
    server.abort();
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

#[tokio::test(start_paused = true)]
async fn supplement_epochs_follow_periodic_interest_and_keep_requests_shared() {
    use exi_gateway::market_hub::HubSubscription;
    use std::time::Duration;
    use tokio::sync::{mpsc, oneshot, watch};

    // Controlled responses judge acquisition lifetimes and request sharing,
    // not venue facts. Holding a response makes watch coalescing deterministic.
    // The poller runs on a paused clock that moves only when the case advances
    // it, and on a stated wall clock that moves with it.
    let clock = hold_clock();
    let wall = exi_gateway::WallClock::Stated {
        epoch: Duration::from_secs(1_800_000_000),
        at: tokio::time::Instant::now(),
    };
    let mut config = exi_gateway::ExiConfig::public().unwrap();
    config.venues.retain(|v| v.venue == v1::ExiVenue::Binance);
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let mut endpoints = config.venues[0].endpoints();
    endpoints.futures_rest = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    config.venues[0].endpoints_override = Some(endpoints);
    let (requests_tx, mut requests) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let requests_tx = requests_tx.clone();
                async move {
                    let (response, body) = oneshot::channel::<String>();
                    requests_tx.send((uri, response)).unwrap();
                    body.await.unwrap()
                }
            }),
        )
        .await
        .unwrap();
    });
    let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
    let producer = v1::ProducerIdentity {
        instance_id: "rest-acquisition".into(),
    };
    let hub = Arc::new(
        MarketStreamHub::new(producer.clone(), MarketStreamLimits::new(32, 65536)).unwrap(),
    );
    let catalog = exi_gateway::CatalogRegistry::new(&config).unwrap();
    let interval = v1::Duration {
        duration_value: 1,
        unit: v1::TimeUnit::Seconds as i32,
    };
    let explicit = v1::FeedDemand {
        feed_key: Some(feed(
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            v1::EventFamily::OpenInterest,
            v1::FeedParameters::default(),
        )),
        conflatable: false,
        refresh_interval: Some(interval.clone()),
        open_span_candle: false,
    };
    let mut cadence = explicit.clone();
    cadence.refresh_interval = None;
    cadence
        .feed_key
        .as_mut()
        .unwrap()
        .parameters
        .as_mut()
        .unwrap()
        .snapshot_cadence = Some(interval);
    let subscribe = async |name: &str, feed: &v1::FeedDemand| {
        let admission = demand
            .admit_stream(std::slice::from_ref(feed), &catalog, None)
            .await
            .unwrap();
        assert_eq!(admission.feeds.len(), 1, "{name}: {:?}", admission.results);
        let interest = demand
            .open_stream(DemandClass::Ordinary, &admission.feeds)
            .unwrap();
        let mut stream = hub.subscribe(name.into(), admission, interest).unwrap();
        assert!(matches!(
            stream.next().await.unwrap().unwrap().into_owned_item().item,
            Some(v1::market_stream_item::Item::Admission(_))
        ));
        stream
    };
    let generation = || {
        demand
            .effective_snapshot_for_venue(v1::ExiVenue::Binance)
            .unwrap()
            .generation
    };
    let a = subscribe("a", &explicit).await;
    let a_epoch = generation();
    let mut b = subscribe("b", &cadence).await;
    let b_epoch = generation();
    assert_ne!(a_epoch, b_epoch);
    let poller = Arc::new(
        exi_gateway::PublicSupplementPoller::for_venue(
            &config,
            v1::ExiVenue::Binance,
            Arc::clone(&demand),
            Arc::clone(&hub),
            Arc::new(exi_gateway::PublicSupplementCache::new()),
            exi_gateway::RestAuthority::new(
                &config.venues,
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                SafetyReservations::default(),
                wall,
            )
            .unwrap(),
            wall,
        )
        .unwrap(),
    );
    let (shutdown, shutdown_rx) = watch::channel(false);
    let task_poller = Arc::clone(&poller);
    let changed = demand.subscribe_generation();
    let task = tokio::spawn(async move { task_poller.run(shutdown_rx, changed).await });
    let body = |sequence| format!(r#"{{"openInterest":"1","symbol":"BTCUSDT","time":{sequence}}}"#);
    let next_item = async |stream: &mut HubSubscription| {
        tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_owned_item()
            .item
            .unwrap()
    };
    let event = async |stream: &mut HubSubscription, epoch, sequence, source| {
        let v1::market_stream_item::Item::Event(event) = next_item(stream).await else {
            panic!("expected REST observation")
        };
        assert_eq!(event.connection_epoch, epoch);
        assert_eq!(event.source_sequence_last, None);
        assert_eq!(event.source_timestamps[0].epoch_value, source);
        let identity = event.identity.unwrap();
        assert_eq!(identity.feed_sequence, sequence);
        assert_eq!(identity.producer.as_ref(), Some(&producer));
    };

    let (uri, response) = requests.recv().await.unwrap();
    assert_eq!(uri.path(), "/fapi/v1/openInterest");
    let mut overlap = subscribe("overlap", &explicit).await;
    drop(a);
    response.send(body(10)).unwrap();
    // Two different epochs and feed keys consume exactly one HTTP response.
    event(&mut overlap, a_epoch, 1, 10).await;
    event(&mut b, b_epoch, 1, 10).await;
    assert!(requests.try_recv().is_err());

    // Both feeds come due again at the next one-second UTC boundary.
    tokio::time::advance(Duration::from_secs(1)).await;
    let (_, response) = requests.recv().await.unwrap();
    drop(overlap);
    let mut resumed = subscribe("resumed", &explicit).await;
    let resumed_epoch = generation();
    assert!(resumed_epoch > a_epoch);
    response.send(body(20)).unwrap();
    // The shared in-flight response still belongs to b. The zero-interest
    // gap on a discards that response for a, even though notifications coalesce.
    event(&mut b, b_epoch, 2, 20).await;
    let (_, response) = requests.recv().await.unwrap();
    response.send(body(30)).unwrap();
    event(&mut resumed, resumed_epoch, 2, 30).await;

    // Failed reads and recovery carry each feed's own acquisition epoch, too.
    tokio::time::advance(Duration::from_secs(1)).await;
    let (_, response) = requests.recv().await.unwrap();
    response.send("invalid JSON".into()).unwrap();
    for (stream, epoch) in [(&mut resumed, resumed_epoch), (&mut b, b_epoch)] {
        let v1::market_stream_item::Item::Connection(status) = next_item(stream).await else {
            panic!("expected failed-read status")
        };
        assert_eq!(status.connection_epoch, epoch);
        assert!(status.problem.is_some());
        let v1::market_stream_item::Item::Gap(gap) = next_item(stream).await else {
            panic!("expected decode gap")
        };
        assert_eq!(gap.connection_epoch, Some(epoch));
    }
    // A failed poll is retried after the one-second failure floor.
    tokio::time::advance(Duration::from_secs(1)).await;
    let (_, response) = requests.recv().await.unwrap();
    response.send(body(40)).unwrap();
    for (stream, epoch) in [(&mut resumed, resumed_epoch), (&mut b, b_epoch)] {
        event(stream, epoch, 3, 40).await;
        let v1::market_stream_item::Item::Connection(status) = next_item(stream).await else {
            panic!("expected recovered status")
        };
        assert_eq!(status.connection_epoch, epoch);
        assert!(status.problem.is_none());
    }
    shutdown.send(true).unwrap();
    task.await.unwrap().unwrap();

    // Direct seeds carry the actual delta acquisition epoch.
    let seed_feed = v1::FeedDemand {
        feed_key: Some(feed(
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            v1::EventFamily::DepthSnapshot,
            v1::FeedParameters {
                depth_levels: Some(1000),
                ..Default::default()
            },
        )),
        ..explicit
    };
    let mut seed_stream = subscribe("seed", &seed_feed).await;
    let mut delta = seed_feed.feed_key.unwrap();
    delta.family = v1::EventFamily::DepthDelta as i32;
    let seed = tokio::spawn(async move { poller.seed_depth(&delta, 77).await });
    let (_, response) = requests.recv().await.unwrap();
    response
        .send(r#"{"lastUpdateId":50,"bids":[["100","2"]],"asks":[["101","3"]]}"#.into())
        .unwrap();
    assert_eq!(seed.await.unwrap().unwrap(), Some(50));
    let v1::market_stream_item::Item::Event(event) = next_item(&mut seed_stream).await else {
        panic!("expected direct seed")
    };
    assert_eq!(event.connection_epoch, 77);
    assert_eq!(event.source_sequence_last, Some(50));
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    clock.abort();
}

/// The production wall clock is the system clock: its reading lies between
/// two system-clock reads taken around it.
#[test]
fn system_wall_clock_reads_the_system_clock() {
    use std::time::{SystemTime, UNIX_EPOCH};
    let system = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let before = system();
    let read = exi_gateway::WallClock::System.since_epoch().unwrap();
    let after = system();
    assert!(
        before <= read && read <= after,
        "the system wall clock read {read:?}, outside the system clock's {before:?} to {after:?}"
    );
}

/// How long a supplement read may stay in transit in real time.
const HOLD_LIMIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Holds a paused Tokio clock while a supplement read is in transit, under
/// the paused-clock rule in `docs/operations/test-suite.md`.
///
/// A read is in transit from its budget's admission until its venue receives
/// it, and again from the venue's answer until the poller publishes the
/// outcome on its hub. With nothing in transit the clock moves to the next
/// timer at most a millisecond at a time, and the tasks that timer wakes run
/// before the clock is judged again, so a read that starts at a deadline is
/// held at once.
struct LoopbackClock {
    budgets: Vec<exi_gateway::RestAuthority>,
    outcomes: Vec<exi_gateway::market_hub::HubSubscription>,
    /// Reads the loopback venues received, and answers they sent.
    received: Arc<std::sync::atomic::AtomicU64>,
    answered: Arc<std::sync::atomic::AtomicU64>,
    /// Permits the case takes itself, which reach no venue.
    own_permits: u64,
    /// Outcomes the pollers published: an event, or a problem.
    published: u64,
}

impl LoopbackClock {
    fn new() -> Self {
        Self {
            budgets: Vec::new(),
            outcomes: Vec::new(),
            received: Arc::default(),
            answered: Arc::default(),
            own_permits: 0,
            published: 0,
        }
    }

    /// Watches one poller: the budget that admits its reads and a
    /// subscription to the feed it publishes.
    fn watch(
        &mut self,
        budget: exi_gateway::RestAuthority,
        outcomes: exi_gateway::market_hub::HubSubscription,
    ) {
        self.budgets.push(budget);
        self.outcomes.push(outcomes);
    }

    fn in_transit(&mut self) -> bool {
        use futures_util::FutureExt;
        use std::sync::atomic::Ordering;
        // A subscription whose poller has stopped reports an error; it
        // publishes nothing more.
        for outcomes in &mut self.outcomes {
            while let Some(Some(Ok(item))) = outcomes.next().now_or_never() {
                match item.into_owned_item().item {
                    Some(v1::market_stream_item::Item::Event(_)) => self.published += 1,
                    Some(v1::market_stream_item::Item::Connection(status))
                        if status.problem.is_some() =>
                    {
                        self.published += 1;
                    }
                    _ => {}
                }
            }
        }
        let admitted: u64 = self
            .budgets
            .iter()
            .flat_map(|budget| budget.measurements().unwrap().venues)
            .map(|(_, requests, _)| requests)
            .sum();
        admitted.saturating_sub(self.own_permits) > self.received.load(Ordering::SeqCst)
            || self.answered.load(Ordering::SeqCst) > self.published
    }

    /// Awaits `future`, moving the clock only while no read is in transit.
    async fn until<T>(&mut self, future: impl std::future::Future<Output = T>) -> T {
        use futures_util::FutureExt;
        let mut future = std::pin::pin!(future);
        let mut held_since = None;
        loop {
            // The tasks woken at this instant run before the clock is judged.
            tokio::task::yield_now().await;
            if self.in_transit() {
                let since = *held_since.get_or_insert_with(std::time::Instant::now);
                assert!(
                    since.elapsed() < HOLD_LIMIT,
                    "a loopback read stayed in transit for {HOLD_LIMIT:?} of real time"
                );
                if let Some(output) = future.as_mut().now_or_never() {
                    return output;
                }
            } else {
                held_since = None;
                tokio::select! {
                    biased;
                    output = future.as_mut() => return output,
                    () = tokio::time::sleep(std::time::Duration::from_millis(1)) => {}
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn supplement_polls_rejoin_utc_cadence_after_startup_recovery_and_interval_changes() {
    use exi_gateway::supplement::{
        BUDGET_DEFERRAL_FLOOR, CATALOG_NOT_LOADED_RETRY, FAILURE_RETRY_FLOOR,
    };
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use tokio::sync::{mpsc, watch};

    // Governance's declared cadence is anchored to the Unix epoch, regardless
    // of process startup. These loopback answers judge timing, not venue facts.
    // The case runs on a paused Tokio clock and a stated wall clock that moves
    // with it. The epoch is 500 ms past a 2 s boundary, and instance 0's budget
    // windows start with it, so they reset 500 ms or 1.5 s past a tick: a read
    // deferred to a reset is off the cadence, and the closing alignment check
    // judges whether its success rejoins it.
    let wall = exi_gateway::WallClock::Stated {
        epoch: Duration::from_millis(1_800_000_000_500),
        at: tokio::time::Instant::now(),
    };
    let epoch_now = move || wall.since_epoch().unwrap();
    let interval = Duration::from_secs(2);
    let phase_tolerance = Duration::from_millis(300);
    assert!(
        interval > BUDGET_DEFERRAL_FLOOR.max(CATALOG_NOT_LOADED_RETRY) + phase_tolerance,
        "a retry one poller floor after a tick must miss the next tick by more than \
         the phase tolerance: interval {interval:?}, floors {BUDGET_DEFERRAL_FLOOR:?} and \
         {CATALOG_NOT_LOADED_RETRY:?}, tolerance {phase_tolerance:?}"
    );
    let assert_aligned = |at: Duration, interval: Duration| {
        assert!(
            at.as_nanos() % interval.as_nanos() < phase_tolerance.as_nanos(),
            "poll at {at:?} missed its {interval:?} UTC boundary"
        );
    };
    let key = feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::OpenInterest,
        v1::FeedParameters::default(),
    );
    let mut clock = LoopbackClock::new();
    let mut demands = Vec::new();
    let mut interests = Vec::new();
    let mut authorities = Vec::new();
    let mut requests = Vec::new();
    let mut responses = Vec::new();
    let mut tasks = Vec::new();
    let mut servers = Vec::new();
    let (shutdown, shutdown_rx) = watch::channel(false);
    for (index, phase_ms) in [600, 1_200].into_iter().enumerate() {
        let mut config = exi_gateway::ExiConfig::public().unwrap();
        config.venues.retain(|v| v.venue == v1::ExiVenue::Binance);
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let mut endpoints = config.venues[0].endpoints();
        endpoints.futures_rest = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        config.venues[0].endpoints_override = Some(endpoints);
        let (request_tx, request_rx) = mpsc::unbounded_channel();
        let (response_tx, response_rx) = watch::channel((reqwest::StatusCode::OK, Duration::ZERO));
        let received = Arc::clone(&clock.received);
        let answered = Arc::clone(&clock.answered);
        servers.push(tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new().fallback(move || {
                    let request_tx = request_tx.clone();
                    let received = Arc::clone(&received);
                    let answered = Arc::clone(&answered);
                    let (status, delay) = *response_rx.borrow();
                    async move {
                        received.fetch_add(1, Ordering::SeqCst);
                        request_tx.send(epoch_now()).unwrap();
                        tokio::time::sleep(delay).await;
                        answered.fetch_add(1, Ordering::SeqCst);
                        (
                            status,
                            r#"{"openInterest":"1","symbol":"BTCUSDT","time":1000}"#,
                        )
                    }
                }),
            )
            .await
            .unwrap();
        }));
        let authority = exi_gateway::RestAuthority::with_rate_limits(
            &config.venues,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            vec![exi_gateway::VenueRestRateLimits::new(
                v1::ExiVenue::Binance,
                100,
                100,
                100,
                Duration::from_secs(5),
            )
            .unwrap()],
            SafetyReservations::default(),
            exi_gateway::WallClock::System,
        )
        .unwrap();
        let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
        let admitted = [exi_gateway::demand::AdmittedFeed {
            feed_key: key.clone(),
            conflatable: false,
            refresh_interval: Some(interval),
            open_span_candle: false,
        }];
        interests.push(
            demand
                .open_stream(DemandClass::Ordinary, &admitted)
                .unwrap(),
        );
        let hub = Arc::new(
            MarketStreamHub::new(
                v1::ProducerIdentity {
                    instance_id: format!("cadence-{index}"),
                },
                MarketStreamLimits::new(32, 65_536),
            )
            .unwrap(),
        );
        clock.watch(
            authority.clone(),
            hub.subscribe(
                format!("cadence-outcomes-{index}"),
                exi_gateway::demand::StreamAdmission {
                    results: Vec::new(),
                    feeds: admitted.to_vec(),
                },
                demand
                    .open_stream(DemandClass::Ordinary, &admitted)
                    .unwrap(),
            )
            .unwrap(),
        );
        let poller = exi_gateway::PublicSupplementPoller::for_venue(
            &config,
            v1::ExiVenue::Binance,
            Arc::clone(&demand),
            hub,
            Arc::new(exi_gateway::PublicSupplementCache::new()),
            authority.clone(),
            wall,
        )
        .unwrap();
        let now = epoch_now();
        let phase = Duration::from_millis((now.as_millis() % 2_000) as u64);
        let startup = Duration::from_millis(phase_ms);
        clock
            .until(tokio::time::sleep(if phase < startup {
                startup - phase
            } else {
                interval - phase + startup
            }))
            .await;
        let shutdown_rx = shutdown_rx.clone();
        let changed = demand.subscribe_generation();
        tasks.push(tokio::spawn(async move {
            poller.run(shutdown_rx, changed).await
        }));
        demands.push(demand);
        authorities.push(authority);
        requests.push(request_rx);
        responses.push(response_tx);
        let first = clock.until(requests[index].recv()).await.unwrap();
        assert!(first.as_millis() % 2_000 >= u128::from(phase_ms));
        assert!(first.as_millis() % 2_000 < u128::from(phase_ms) + 300);
    }
    let a = clock.until(requests[0].recv()).await.unwrap();
    let b = clock.until(requests[1].recv()).await.unwrap();
    assert_aligned(a, interval);
    assert_aligned(b, interval);
    assert_eq!(a.as_secs() / 2, b.as_secs() / 2);

    // A failed read is retried from the one-second failure floor, not one
    // interval later, and each further consecutive failure doubles the delay.
    // A success returns to UTC ticks.
    responses[0]
        .send((reqwest::StatusCode::SERVICE_UNAVAILABLE, Duration::ZERO))
        .unwrap();
    let failed = clock.until(requests[0].recv()).await.unwrap();
    let first_retry = clock.until(requests[0].recv()).await.unwrap();
    let second_retry = clock.until(requests[0].recv()).await.unwrap();
    assert!(first_retry - failed >= FAILURE_RETRY_FLOOR);
    assert!(first_retry - failed < interval);
    assert!(second_retry - first_retry >= 2 * FAILURE_RETRY_FLOOR);
    assert!(second_retry - first_retry < 2 * FAILURE_RETRY_FLOOR + phase_tolerance);
    responses[0]
        .send((reqwest::StatusCode::OK, Duration::ZERO))
        .unwrap();
    let recovered = clock.until(requests[0].recv()).await.unwrap();
    assert!(recovered - second_retry >= 4 * FAILURE_RETRY_FLOOR);
    assert!(recovered - second_retry < 4 * FAILURE_RETRY_FLOOR + phase_tolerance);
    assert_aligned(clock.until(requests[0].recv()).await.unwrap(), interval);

    // A response spanning several ticks yields one next read, never catch-up.
    let delay = Duration::from_millis(4_700);
    responses[0].send((reqwest::StatusCode::OK, delay)).unwrap();
    let slow = clock.until(requests[0].recv()).await.unwrap();
    responses[0]
        .send((reqwest::StatusCode::OK, Duration::ZERO))
        .unwrap();
    let after_slow = clock.until(requests[0].recv()).await.unwrap();
    assert!(after_slow >= slow + delay);
    assert_aligned(after_slow, interval);
    let next = clock.until(requests[0].recv()).await.unwrap();
    assert!(next - after_slow >= interval - phase_tolerance);
    assert_aligned(next, interval);

    // Exhaust this instance's existing budget. No request reaches the venue
    // before the budget permits it, and its successful read restores alignment.
    // Budget windows start with the authority, independently of UTC cadence.
    // Choose a tick whose remaining window spans the next scheduled read.
    while authorities[0]
        .measurements()
        .unwrap()
        .windows
        .iter()
        .any(|window| window.resets_in <= interval + phase_tolerance)
    {
        clock.until(requests[0].recv()).await.unwrap();
    }
    let deferred_at = epoch_now();
    let retry_after = loop {
        match authorities[0].acquire_recovery_public(
            "cadence-budget",
            RestWorkClass::PublicSupplement,
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            1,
        ) {
            Ok(permit) => {
                clock.own_permits += 1;
                drop(permit);
            }
            Err(exi_gateway::RestAuthorityError::RateLimited { retry_after }) => break retry_after,
            Err(error) => panic!("unexpected budget error: {error}"),
        }
    };
    let after_budget = clock.until(requests[0].recv()).await.unwrap();
    assert!(
        retry_after > interval,
        "budget must span the next cadence tick"
    );
    assert!(after_budget >= deferred_at + retry_after);
    assert_aligned(clock.until(requests[0].recv()).await.unwrap(), interval);

    for interval in [Duration::from_millis(500), Duration::from_millis(1_500)] {
        let interest = demands[0]
            .open_stream(
                DemandClass::Ordinary,
                &[exi_gateway::demand::AdmittedFeed {
                    feed_key: key.clone(),
                    conflatable: false,
                    refresh_interval: Some(interval),
                    open_span_candle: false,
                }],
            )
            .unwrap();
        interests[0] = interest;
        // The pending read adopts the changed interval on success.
        clock.until(requests[0].recv()).await.unwrap();
        let first = clock.until(requests[0].recv()).await.unwrap();
        let second = clock.until(requests[0].recv()).await.unwrap();
        assert_aligned(first, interval);
        assert_aligned(second, interval);
        assert!(second - first >= interval - phase_tolerance);
    }
    shutdown.send(true).unwrap();
    for task in tasks {
        clock.until(task).await.unwrap().unwrap();
    }
    for server in servers {
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
    }
}

/// KuCoin's open-interest history read on one feed's consecutive buckets.
/// The loopback venue states a bucket's row one second after its bucket time
/// and lists the mark candle that starts with it thirty seconds after, the
/// order production shows: a read seconds after a boundary receives the new
/// bucket's row and no candle. KuCoin's retained UTA history answers give the
/// shapes, show a row stated during its own interval and show that `endAt`
/// bounds a candle's start; the two lags are model choices inside those
/// bounds. Each read is a fresh EXI's first poll, which takes the cadence
/// read's path, and the venue's five-minute bucket grid is placed so that the
/// read lands at its stated phase of its stated bucket. EXI and the venue read
/// one stated wall clock, held still while a read is in flight, so each phase
/// is exact.
#[cfg(feature = "corpora")]
#[tokio::test(start_paused = true)]
async fn kucoin_oi_history_answers_each_ended_bucket_once() {
    use std::collections::BTreeMap;
    use std::time::Duration;
    use tokio::sync::watch;

    const INTERVAL_MS: i64 = 300_000;
    const ROW_LAG_MS: i64 = 1_000;
    const CANDLE_LAG_MS: i64 = 30_000;
    const BUCKET_COUNT: i64 = 12;
    const ROWS_PATH: &str = "/api/ua/v2/market/open-interest";
    const MISSING_MARK: &str = "KuCoin states no mark candle at the open-interest bucket time";
    const NONE_ENDED: &str = "KuCoin lists no open-interest bucket whose interval has ended";
    // Contracts and mark-candle open of bucket `index`.
    fn bucket(index: i64) -> (String, String) {
        (
            (2_286_000 + 37 * index).to_string(),
            format!("86.{:02}", 30 + index),
        )
    }
    let clock = hold_clock();
    // Shortly after the retained catalog below was received.
    let wall = exi_gateway::WallClock::Stated {
        epoch: Duration::from_millis(1_791_435_120_000),
        at: tokio::time::Instant::now(),
    };
    let epoch_ms = move || wall.epoch_ms().unwrap();
    #[derive(Clone, Copy)]
    struct Venue {
        /// Start of bucket 0.
        grid_ms: i64,
        /// How far the venue's clock is ahead of EXI's.
        ahead_ms: i64,
        /// The oldest bucket the venue lists a row for.
        listed_from: i64,
        /// A bucket whose candle the venue leaves out of a window that covers it.
        hole: Option<i64>,
    }
    let venue = Arc::new(Mutex::new(Venue {
        grid_ms: 0,
        ahead_ms: 0,
        listed_from: 0,
        hole: None,
    }));
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let origin: url::Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let served = Arc::clone(&venue);
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let state = *served.lock().unwrap();
                async move {
                    let venue_ms = epoch_ms() + state.ahead_ms;
                    let query: BTreeMap<String, String> =
                        url::Url::parse(&format!("http://venue{uri}"))
                            .unwrap()
                            .query_pairs()
                            .into_owned()
                            .collect();
                    let start_ms = |index: i64| state.grid_ms + index * INTERVAL_MS;
                    // Newest first, as KuCoin lists rows and candles.
                    let newest_first = (0..BUCKET_COUNT).rev();
                    if uri.path() == ROWS_PATH {
                        let rows = newest_first
                            .filter(|index| {
                                *index >= state.listed_from
                                    && start_ms(*index) + ROW_LAG_MS <= venue_ms
                            })
                            .take(query["pageSize"].parse().unwrap())
                            .map(|index| {
                                format!(
                                    r#"{{"openInterest":"{}","ts":{}}}"#,
                                    bucket(index).0,
                                    start_ms(index)
                                )
                            })
                            .collect::<Vec<_>>()
                            .join(",");
                        return format!(r#"{{"code":"200000","data":[{rows}]}}"#);
                    }
                    assert_eq!(uri.path(), "/api/ua/v2/market/kline");
                    let window_s: std::ops::RangeInclusive<i64> =
                        query["startAt"].parse().unwrap()..=query["endAt"].parse().unwrap();
                    let candles = newest_first
                        .filter(|index| {
                            start_ms(*index) + CANDLE_LAG_MS <= venue_ms
                                && window_s.contains(&(start_ms(*index) / 1_000))
                                && Some(*index) != state.hole
                        })
                        .map(|index| {
                            let open = bucket(index).1;
                            format!(
                                r#"[{},"{open}","{open}","{open}","{open}","0","0"]"#,
                                start_ms(index) / 1_000
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(",");
                    format!(
                        r#"{{"code":"200000","data":{{"tradeType":"FUTURES","klineType":"MARK_PRICE","symbol":"{}","list":[{candles}]}}}}"#,
                        query["symbol"]
                    )
                }
            }),
        )
        .await
        .unwrap();
    });

    let catalog = exi_test::corpora::read("kucoin/futures-20261008/catalogs/000.body");
    exi_venues::venue_registry::kucoin::decode_catalog(
        v1::MarketType::Futures,
        &catalog,
        receive_timestamp(1_791_435_093_965),
    )
    .unwrap();
    let catalog: serde_json::Value = serde_json::from_slice(&catalog).unwrap();
    let multiplier = catalog["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|contract| contract["symbol"] == "LTCUSDTM")
        .unwrap()["multiplier"]
        .to_string();
    let mut config = exi_gateway::ExiConfig::public().unwrap();
    config.venues.retain(|v| v.venue == v1::ExiVenue::Kucoin);
    let mut endpoints = config.venues[0].endpoints();
    endpoints.spot_rest = origin.clone();
    endpoints.futures_rest = origin;
    config.venues[0].endpoints_override = Some(endpoints);

    // One first poll of LTCUSDT by a fresh EXI: the bucket and payload it
    // published, or the problem its failed read reported.
    let read = async || -> Result<(i64, v1::OiHistoryPayload), String> {
        let demand = Arc::new(DemandManager::new([v1::ExiVenue::Kucoin]));
        let hub = Arc::new(
            MarketStreamHub::new(
                v1::ProducerIdentity {
                    instance_id: "kucoin-oi-history".into(),
                },
                MarketStreamLimits::new(32, 65_536),
            )
            .unwrap(),
        );
        let feeds = [v1::FeedDemand {
            feed_key: Some(
                exi_contract::parse_feed_id("feed://kucoin/futures/LTCUSDT/oi_history?interval=5m")
                    .unwrap(),
            ),
            conflatable: false,
            refresh_interval: Some(v1::Duration {
                duration_value: 300,
                unit: v1::TimeUnit::Seconds as i32,
            }),
            open_span_candle: false,
        }];
        let admission = demand
            .admit_stream(
                &feeds,
                &exi_gateway::CatalogRegistry::new(&config).unwrap(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(admission.feeds.len(), 1, "{:?}", admission.results);
        let interest = demand
            .open_stream(DemandClass::Ordinary, &admission.feeds)
            .unwrap();
        let mut stream = hub
            .subscribe("capture".into(), admission, interest)
            .unwrap();
        let next_item = async |stream: &mut exi_gateway::market_hub::HubSubscription| {
            tokio::time::timeout(Duration::from_secs(10), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_owned_item()
                .item
                .unwrap()
        };
        assert!(matches!(
            next_item(&mut stream).await,
            v1::market_stream_item::Item::Admission(_)
        ));
        let poller = exi_gateway::PublicSupplementPoller::for_venue(
            &config,
            v1::ExiVenue::Kucoin,
            Arc::clone(&demand),
            hub,
            Arc::new(exi_gateway::PublicSupplementCache::new()),
            exi_gateway::RestAuthority::new(
                &config.venues,
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                SafetyReservations::default(),
                wall,
            )
            .unwrap(),
            wall,
        )
        .unwrap();
        let (shutdown, shutdown_rx) = watch::channel(false);
        let changed = demand.subscribe_generation();
        let task = tokio::spawn(async move { poller.run(shutdown_rx, changed).await });
        let answer = loop {
            match next_item(&mut stream).await {
                v1::market_stream_item::Item::Event(event) => {
                    let Some(v1::normalized_event_payload::Payload::OiHistory(payload)) =
                        event.payload.and_then(|payload| payload.payload)
                    else {
                        panic!("an open-interest history read publishes open-interest history");
                    };
                    let [bucket] = event.source_timestamps.as_slice() else {
                        panic!("a row states its bucket time once");
                    };
                    break Ok((bucket.epoch_value, payload));
                }
                v1::market_stream_item::Item::Connection(status) => {
                    if let Some(problem) = status.problem {
                        break Err(problem.detail);
                    }
                }
                _ => {}
            }
        };
        shutdown.send(true).unwrap();
        task.await.unwrap().unwrap();
        // The poller stops only after its poll has published everything, and
        // the stream delivers what is queued before it ends: no second bucket.
        while let Ok(Some(Ok(item))) =
            tokio::time::timeout(Duration::from_millis(100), stream.next()).await
        {
            assert!(
                !matches!(
                    item.into_owned_item().item,
                    Some(v1::market_stream_item::Item::Event(_))
                ),
                "one poll publishes one bucket"
            );
        }
        answer
    };
    // Place the grid so that the next read lands `phase_ms` into bucket
    // `index`, then read: the index of the bucket answered, or the problem.
    let read_at = async |index: i64, phase_ms: i64, venue_state: Venue| {
        let grid_ms = epoch_ms() / 1_000 * 1_000 - index * INTERVAL_MS - phase_ms;
        *venue.lock().unwrap() = Venue {
            grid_ms,
            ..venue_state
        };
        read().await.map(|(bucket_ms, payload)| {
            assert_eq!((bucket_ms - grid_ms) % INTERVAL_MS, 0);
            ((bucket_ms - grid_ms) / INTERVAL_MS, payload)
        })
    };
    let steady = Venue {
        grid_ms: 0,
        ahead_ms: 0,
        listed_from: 0,
        hole: None,
    };
    // Exact decimals as (unscaled, scale), compared by value.
    let exact = |value: &v1::ExactDecimal| {
        let sign = if value.unscaled.first().is_some_and(|byte| byte & 0x80 != 0) {
            -1
        } else {
            0
        };
        let unscaled = value
            .unscaled
            .iter()
            .fold(sign, |acc: i128, byte| acc * 256 + i128::from(*byte));
        (unscaled, value.scale)
    };
    let equal = |(a, a_scale): (i128, i32), (b, b_scale): (i128, i32)| {
        let scale = a_scale.max(b_scale);
        a * 10i128.pow((scale - a_scale) as u32) == b * 10i128.pow((scale - b_scale) as u32)
    };
    let times = |(a, a_scale): (i128, i32), (b, b_scale): (i128, i32)| (a * b, a_scale + b_scale);
    let check_values = |payload: &v1::OiHistoryPayload, index: i64| {
        let (contracts, open) = bucket(index);
        let base = times(exact(&decimal(&contracts)), exact(&decimal(&multiplier)));
        assert!(equal(exact(payload.open_interest.as_ref().unwrap()), base));
        let quote = times(base, exact(&decimal(&open)));
        assert!(equal(
            exact(payload.open_interest_quote.as_ref().unwrap()),
            quote
        ));
        assert_eq!(
            payload.open_interest_quote_origin,
            Some(v1::ValueOrigin::Derived as i32)
        );
        assert_eq!(payload.interval, "5m");
    };

    // Reads two seconds after each boundary, as cadence reads land, then
    // mid-bucket, five seconds before a boundary, and changes of phase both
    // ways. Each read answers the bucket that ended before it: each bucket
    // once, in order.
    let mut answered = Vec::new();
    for (index, phase_ms) in [
        (1, 2_000),
        (2, 2_000),
        (3, 2_000),
        (4, 150_000),
        (5, 295_000),
        (6, 2_000),
        (7, 295_000),
        (8, 150_000),
    ] {
        let (bucket, payload) = read_at(index, phase_ms, steady)
            .await
            .unwrap_or_else(|detail| {
                panic!("a read {phase_ms} ms into bucket {index} must decode: {detail}")
            });
        check_values(&payload, bucket);
        answered.push(bucket);
    }
    assert_eq!(answered, (0..8).collect::<Vec<_>>());

    // The answered bucket without its candle in a window that covers it is
    // refused.
    let refused = read_at(
        9,
        2_000,
        Venue {
            hole: Some(8),
            ..steady
        },
    )
    .await
    .expect_err("an ended bucket without its candle is refused");
    assert!(refused.contains(MISSING_MARK), "{refused}");

    // EXI's clock five seconds behind the venue's: three seconds before EXI's
    // boundary the venue already states the next bucket's row, so the two
    // newest rows have not ended by EXI's clock and the third answers.
    let (bucket, payload) = read_at(
        9,
        -3_000,
        Venue {
            ahead_ms: 5_000,
            ..steady
        },
    )
    .await
    .unwrap_or_else(|detail| panic!("a read behind the venue's clock must decode: {detail}"));
    assert_eq!(bucket, 7);
    check_values(&payload, bucket);

    // A venue that lists only the open bucket answers nothing it may publish,
    // and the read reports that rather than staying silent.
    let refused = read_at(
        10,
        2_000,
        Venue {
            listed_from: 10,
            ..steady
        },
    )
    .await
    .expect_err("a read that lists no ended bucket reports");
    assert!(refused.contains(NONE_ENDED), "{refused}");
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    clock.abort();
}

#[tokio::test]
async fn raw_hub_preserves_gaps_duplicates_out_of_order_frames_and_reconnects_for_two_consumers() {
    // governance.md "The rest": the raw relay withholds and relabels nothing.
    // Its dense sequence is separate from the venue sequence and source epoch.
    let key = feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::Trade,
        v1::FeedParameters::default(),
    );
    let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
    let producer = v1::ProducerIdentity {
        instance_id: "two-consumers".into(),
    };
    let hub = MarketStreamHub::new(producer.clone(), MarketStreamLimits::new(32, 65536)).unwrap();
    let catalog =
        exi_gateway::CatalogRegistry::new(&exi_gateway::ExiConfig::public().unwrap()).unwrap();
    let subscribe = async |name: &str| {
        let admission = demand
            .admit_stream(
                &[v1::FeedDemand {
                    feed_key: Some(key.clone()),
                    conflatable: false,
                    refresh_interval: None,
                    open_span_candle: false,
                }],
                &catalog,
                None,
            )
            .await
            .unwrap();
        let interest = demand
            .open_stream(DemandClass::Ordinary, &admission.feeds)
            .unwrap();
        hub.subscribe(name.into(), admission, interest).unwrap()
    };
    let mut a = subscribe("a").await;
    let mut b = subscribe("b").await;
    for stream in [&mut a, &mut b] {
        assert!(matches!(
            stream.next().await.unwrap().unwrap().into_owned_item().item,
            Some(v1::market_stream_item::Item::Admission(_))
        ));
    }
    for (index, (epoch, source)) in [(1, 10), (1, 10), (1, 9), (1, 15), (2, 1)]
        .into_iter()
        .enumerate()
    {
        hub.publish(trade_with_sequence(key.clone(), epoch, source))
            .unwrap();
        let a_item = a.next().await.unwrap().unwrap();
        let b_item = b.next().await.unwrap().unwrap();
        assert_eq!(a_item, b_item);
        let Some(v1::market_stream_item::Item::Event(event)) = a_item.into_owned_item().item else {
            panic!("expected raw event")
        };
        assert_eq!(event.connection_epoch, epoch);
        assert_eq!(event.source_sequence_first, Some(source));
        assert_eq!(event.source_sequence_last, Some(source));
        assert_eq!(event.identity.unwrap().feed_sequence, index as u64 + 1);
        let Some(v1::normalized_event_payload::Payload::Trade(trade)) =
            event.payload.unwrap().payload
        else {
            panic!("expected unchanged trade")
        };
        assert_eq!(
            format_venue_decimal(trade.price.as_ref().unwrap()).unwrap(),
            "100"
        );
        assert_eq!(
            format_venue_decimal(trade.quantity.as_ref().unwrap()).unwrap(),
            "2"
        );
        assert_eq!(trade.side, v1::MarketSide::Buy as i32);
        assert_eq!(trade.trade_id.as_deref(), Some("trade-1"));
    }
    let gap = v1::FeedGap {
        namespace: Some(v1::FeedSequenceNamespace {
            producer: Some(producer),
            feed_key: Some(key.clone()),
        }),
        cause: v1::FeedGapCause::NetworkInterruption as i32,
        recovery: v1::FeedGapRecovery::ContinueCurrent as i32,
        connection_epoch: Some(2),
        observed_at: Some(producer_timestamp(2000)),
        ..Default::default()
    };
    hub.publish_gap(gap.clone()).unwrap();
    for stream in [&mut a, &mut b] {
        assert_eq!(
            stream.next().await.unwrap().unwrap().into_owned_item().item,
            Some(v1::market_stream_item::Item::Gap(gap.clone()))
        );
    }
    drop(a);
    assert_eq!(
        demand
            .effective_snapshot_for_venue(v1::ExiVenue::Binance)
            .unwrap()
            .feed_keys,
        vec![key.clone()]
    );
    hub.publish(trade_with_sequence(key.clone(), 2, 2)).unwrap();
    assert!(matches!(
        b.next().await.unwrap().unwrap().into_owned_item().item,
        Some(v1::market_stream_item::Item::Event(_))
    ));
    drop(b);
    assert!(demand
        .effective_snapshot_for_venue(v1::ExiVenue::Binance)
        .unwrap()
        .feed_keys
        .is_empty());
}

#[cfg(feature = "corpora")]
#[tokio::test(start_paused = true)]
async fn catalog_miss_is_admitted_without_waiting_for_a_busy_worker() {
    use futures_util::FutureExt;

    let mut config = exi_gateway::ExiConfig::public().unwrap();
    let catalog = Arc::new(exi_gateway::CatalogRegistry::new(&config).unwrap());
    let scope = v1::CatalogScope {
        venue: v1::ExiVenue::Bybit as i32,
        market_type: v1::MarketType::Futures as i32,
    };
    let body: &'static [u8] =
        exi_test::corpora::read("bybit/linear-catalog-20261022/catalog.body").leak();
    let mut snapshot = catalog
        .decode_and_publish(scope.clone(), body, receive_timestamp(1))
        .unwrap();
    let fresh_instruments = snapshot.instruments.clone();
    snapshot
        .instruments
        .retain(|row| row.instrument.as_ref().unwrap().venue_symbol != "BTCUSDT");
    snapshot.state =
        exi_contract::catalog_scope_state(&snapshot.instruments, &snapshot.rejections) as i32;
    catalog.publish(snapshot.clone()).unwrap();
    let demand = Arc::new(DemandManager::new([v1::ExiVenue::Bybit]));
    let missing = feed(
        v1::ExiVenue::Bybit,
        v1::MarketType::Futures,
        v1::EventFamily::Trade,
        v1::FeedParameters::default(),
    );
    let mut unlisted = missing.clone();
    unlisted.instrument = Some(v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Bybit,
            v1::MarketType::Futures,
            "EXIUNLISTEDUSDT",
        ),
        venue_symbol: "EXIUNLISTEDUSDT".into(),
        ..instrument(v1::ExiVenue::Bybit, v1::MarketType::Futures)
    });
    let feeds = [missing, unlisted].map(|feed_key| v1::FeedDemand {
        feed_key: Some(feed_key),
        conflatable: false,
        refresh_interval: None,
        open_span_candle: false,
    });

    for was_idle in [false, true] {
        let (refresh, mut worker) = exi_gateway::catalog_demand_channel();
        if was_idle {
            // A periodic sweep cancels the idle receive; the boot sweep has
            // never offered a receive. Neither may hold up stream admission.
            assert!(worker.recv().now_or_never().is_none());
        }
        let admission = demand
            .admit_stream(&feeds, &catalog, Some(&refresh))
            .now_or_never()
            .expect("a busy worker must not make admission wait")
            .unwrap();
        assert_eq!(admission.feeds.len(), 2);
        for result in &admission.results {
            assert_eq!(
                result.disposition,
                v1::FeedAdmissionDisposition::Admitted as i32
            );
            assert!(result.problem.is_none());
        }
        let _interest = demand
            .open_stream(DemandClass::Ordinary, &admission.feeds)
            .unwrap();
        assert_eq!(
            demand
                .effective_snapshot_for_venue(v1::ExiVenue::Bybit)
                .unwrap()
                .feed_keys
                .len(),
            2
        );
    }

    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let venue = config
        .venues
        .iter_mut()
        .find(|venue| venue.venue == v1::ExiVenue::Bybit)
        .unwrap();
    let mut endpoints = venue.endpoints();
    endpoints.futures_rest = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    venue.endpoints_override = Some(endpoints);
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move || async move { body }),
        )
        .await
        .unwrap();
    });
    // The refresh waits for the spent budget on a paused clock, which stands
    // still while the catalog page is read and moves when the case advances it.
    let clock = hold_clock();
    let request = v1::ListCatalogRequest {
        scope: Some(scope.clone()),
        ..Default::default()
    };
    for venue_deferred in [false, true] {
        catalog.publish(snapshot.clone()).unwrap();
        let before = catalog.list(&request).unwrap();
        let authority = exi_gateway::RestAuthority::new(
            &config.venues,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            SafetyReservations::default(),
            exi_gateway::WallClock::System,
        )
        .unwrap();
        let retry_after = loop {
            match authority.acquire_recovery_public(
                "catalog-admission",
                RestWorkClass::PublicSupplement,
                v1::ExiVenue::Bybit,
                v1::MarketType::Futures,
                1,
            ) {
                Ok(permit) => drop(permit),
                Err(exi_gateway::RestAuthorityError::RateLimited { retry_after }) => {
                    break retry_after
                }
                Err(error) => panic!("unexpected budget refusal: {error}"),
            }
        };
        if venue_deferred {
            authority
                .record_public_venue_deferral(
                    v1::ExiVenue::Bybit,
                    v1::MarketType::Futures,
                    retry_after,
                    "catalog request deferred by venue",
                )
                .unwrap();
        }
        let discovery = Arc::new(
            exi_gateway::CatalogDiscovery::new(&config, Arc::clone(&catalog), authority).unwrap(),
        );
        let (refresh, mut worker) = exi_gateway::catalog_demand_channel();
        let ((), admission) = tokio::join!(
            biased;
            async {
                let (requested, completed) = worker.recv().await.unwrap();
                assert_eq!(requested, scope);
                assert!(completed.is_some());
                let result = discovery
                    .refresh_isolated(&requested, completed.is_none())
                    .await;
                assert!(result.is_err(), "admission must receive the deferral");
                completed.unwrap().send(result.is_ok()).unwrap();
            },
            demand.admit_stream(&feeds, &catalog, Some(&refresh)),
        );
        assert_eq!(admission.unwrap().feeds.len(), 2);
        let after = catalog.list(&request).unwrap();
        assert_eq!(after, before, "a deferral changes no stored catalog fact");
        let Some(v1::list_catalog_result::Outcome::Snapshot(answer)) = after.outcome else {
            panic!("the stored catalog must remain available")
        };
        assert!(answer.refresh_problem.is_none());
        assert_eq!(answer.instruments, snapshot.instruments);

        let lookup = v1::ListCatalogRequest {
            venue_symbol: Some("BTCUSDT".into()),
            ..request.clone()
        };
        refresh.consider(&scope, &catalog.list(&lookup).unwrap());
        let (requested, completed) = worker.recv().await.unwrap();
        assert_eq!(requested, scope);
        assert!(completed.is_none(), "ListCatalog queues a waiting refresh");
        let mut refreshing =
            std::pin::pin!(discovery.refresh_isolated(&requested, completed.is_none()));
        assert!(futures_util::poll!(&mut refreshing).is_pending());
        // The refresh's own task runs to its wait for the budget.
        tokio::task::yield_now().await;
        tokio::time::advance(retry_after).await;
        let refreshed = refreshing
            .await
            .expect("ListCatalog refresh must wait through the deferral");
        worker.complete(&requested);
        assert_eq!(refreshed.instruments, fresh_instruments);
        assert!(refreshed.refresh_problem.is_none());
    }
    server.abort();
    clock.abort();
}

#[cfg(feature = "corpora")]
#[tokio::test(start_paused = true)]
async fn a_venue_ban_of_hours_fails_only_its_own_catalog_scope() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    /// Reads the next demanded scope alone, as EXI's discovery worker does,
    /// then releases its debounce mark.
    async fn read_demanded(
        worker: &mut exi_gateway::CatalogDemandRefreshReceiver,
        discovery: &Arc<exi_gateway::CatalogDiscovery>,
    ) -> (v1::CatalogScope, Result<v1::CatalogSnapshot, v1::Problem>) {
        let (scope, completed) = worker.recv().await.unwrap();
        assert!(
            completed.is_none(),
            "a lookup miss queues a waiting refresh"
        );
        let read = tokio::time::timeout(
            Duration::from_secs(60),
            discovery.refresh_isolated(&scope, true),
        )
        .await
        .expect("a demanded catalog read waited through a refusal beyond a minute");
        worker.complete(&scope);
        (scope, read)
    }

    // Binance futures answers every catalog read with an IP ban of about five
    // hours. Bybit futures reads its retained catalog; the spot scopes read the
    // same body, which this case does not judge.
    let banned = v1::CatalogScope {
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Futures as i32,
    };
    let listed = v1::CatalogScope {
        venue: v1::ExiVenue::Bybit as i32,
        market_type: v1::MarketType::Futures as i32,
    };
    let ban_listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let catalog_listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let mut config = exi_gateway::ExiConfig::public().unwrap();
    config
        .venues
        .retain(|venue| matches!(venue.venue, v1::ExiVenue::Binance | v1::ExiVenue::Bybit));
    for venue in &mut config.venues {
        let mut endpoints = venue.endpoints();
        let catalog_url = format!("http://{}", catalog_listener.local_addr().unwrap());
        let ban_url = format!("http://{}", ban_listener.local_addr().unwrap());
        endpoints.spot_rest = catalog_url.parse().unwrap();
        endpoints.futures_rest = if venue.venue == v1::ExiVenue::Binance {
            ban_url.parse().unwrap()
        } else {
            catalog_url.parse().unwrap()
        };
        venue.endpoints_override = Some(endpoints);
    }
    let banned_reads = Arc::new(AtomicUsize::new(0));
    let ban_server = tokio::spawn({
        let banned_reads = Arc::clone(&banned_reads);
        async move {
            axum::serve(
                ban_listener,
                axum::Router::new().fallback(move || {
                    banned_reads.fetch_add(1, Ordering::SeqCst);
                    async {
                        (
                            axum::http::StatusCode::IM_A_TEAPOT,
                            [(axum::http::header::RETRY_AFTER, "18164")],
                        )
                    }
                }),
            )
            .await
            .unwrap();
        }
    });
    let body: &'static [u8] =
        exi_test::corpora::read("bybit/linear-catalog-20261022/catalog.body").leak();
    let catalog_server = tokio::spawn(async move {
        axum::serve(
            catalog_listener,
            axum::Router::new().fallback(move || async move { body }),
        )
        .await
        .unwrap();
    });
    let catalog = Arc::new(exi_gateway::CatalogRegistry::new(&config).unwrap());
    let authority = exi_gateway::RestAuthority::new(
        &config.venues,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let discovery = Arc::new(
        exi_gateway::CatalogDiscovery::new(&config, Arc::clone(&catalog), authority.clone())
            .unwrap(),
    );
    let (refresh, mut worker) = exi_gateway::catalog_demand_channel();
    let lookup = |scope: &v1::CatalogScope| {
        catalog
            .list(&v1::ListCatalogRequest {
                scope: Some(scope.clone()),
                ..Default::default()
            })
            .unwrap()
    };

    // The clock stands still through every loopback exchange, so a read that
    // waited through the ban would not end; once the hold's real-time bound
    // passes, the clock moves and the read's timeout fails the case.
    let clock = hold_clock();
    refresh.consider(&banned, &lookup(&banned));
    refresh.consider(&listed, &lookup(&listed));
    let (scope, read) = read_demanded(&mut worker, &discovery).await;
    assert_eq!(scope, banned);
    let problem = read.expect_err("a banned scope's read fails");
    assert!(problem.detail.contains("HTTP 418"), "{}", problem.detail);
    let (scope, read) = read_demanded(&mut worker, &discovery).await;
    assert_eq!(scope, listed);
    assert!(!read.unwrap().instruments.is_empty());
    assert!(catalog.has_snapshot(&listed));
    assert!(!catalog.has_snapshot(&banned));

    // The recorded ban refuses the banned scope's next demanded read and the
    // sweep's read without a request, and the sweep still reads Bybit futures.
    refresh.consider(&banned, &lookup(&banned));
    let (scope, read) = read_demanded(&mut worker, &discovery).await;
    assert_eq!(scope, banned);
    assert!(read.is_err());
    let report = tokio::time::timeout(Duration::from_secs(60), discovery.refresh_all())
        .await
        .expect("the catalog sweep waited through a venue ban");
    assert!(report
        .failures
        .iter()
        .any(|failure| failure.scope == banned));
    assert!(report
        .snapshots
        .iter()
        .any(|snapshot| snapshot.scope.as_ref() == Some(&listed)));
    assert_eq!(banned_reads.load(Ordering::SeqCst), 1);

    // A signed refusal can push the venue's shared windows, which EXI's own
    // estimate reads, ten minutes out. A demanded read then fails on that
    // estimate instead of waiting for it.
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Bybit as i32,
        account_uid: "catalog-case".into(),
    };
    authority.register_authenticated_account(&account).unwrap();
    authority
        .throttle_authenticated_scope(&account, v1::MarketType::Futures, Duration::from_secs(600))
        .unwrap();
    let unlisted = catalog
        .list(&v1::ListCatalogRequest {
            scope: Some(listed.clone()),
            venue_symbol: Some("EXIUNLISTEDUSDT".into()),
            ..Default::default()
        })
        .unwrap();
    refresh.consider(&listed, &unlisted);
    let (scope, read) = read_demanded(&mut worker, &discovery).await;
    assert_eq!(scope, listed);
    let problem = read.expect_err("a read refused for ten minutes fails");
    assert!(
        problem.detail.contains("rate estimate"),
        "{}",
        problem.detail
    );
    ban_server.abort();
    catalog_server.abort();
    clock.abort();
}

#[cfg(feature = "corpora")]
#[tokio::test(start_paused = true)]
async fn a_banned_catalog_scope_reports_the_ban_with_its_deadline() {
    use std::time::Duration;

    // Binance futures answers its catalog read with HTTP 503, so it holds no
    // copy and an earlier failure. Bybit futures reads its retained catalog.
    // The venues then ban both for an hour.
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let mut config = exi_gateway::ExiConfig::public().unwrap();
    config
        .venues
        .retain(|venue| matches!(venue.venue, v1::ExiVenue::Binance | v1::ExiVenue::Bybit));
    for venue in &mut config.venues {
        let mut endpoints = venue.endpoints();
        endpoints.spot_rest = address.parse().unwrap();
        endpoints.futures_rest = address.parse().unwrap();
        venue.endpoints_override = Some(endpoints);
    }
    let body: &'static [u8] =
        exi_test::corpora::read("bybit/linear-catalog-20261022/catalog.body").leak();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| async move {
                if uri.path() == "/fapi/v1/exchangeInfo" {
                    Err(reqwest::StatusCode::SERVICE_UNAVAILABLE)
                } else {
                    Ok(body)
                }
            }),
        )
        .await
        .unwrap();
    });
    let authority = exi_gateway::RestAuthority::new(
        &config.venues,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let catalog = Arc::new(exi_gateway::CatalogRegistry::new(&config).unwrap());
    let discovery = Arc::new(
        exi_gateway::CatalogDiscovery::new(&config, Arc::clone(&catalog), authority.clone())
            .unwrap(),
    );
    let uncopied = v1::CatalogScope {
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Futures as i32,
    };
    let copied = v1::CatalogScope {
        venue: v1::ExiVenue::Bybit as i32,
        market_type: v1::MarketType::Futures as i32,
    };
    let answer = |scope: &v1::CatalogScope| {
        catalog
            .list(&v1::ListCatalogRequest {
                scope: Some(scope.clone()),
                ..Default::default()
            })
            .unwrap()
            .outcome
    };

    // The clock stands still through both loopback exchanges.
    let clock = hold_clock();
    assert!(discovery.refresh_isolated(&uncopied, true).await.is_err());
    let Some(v1::list_catalog_result::Outcome::Problem(earlier)) = answer(&uncopied) else {
        panic!("a scope without a copy answers its problem");
    };
    assert!(earlier.detail.contains("HTTP 503"), "{}", earlier.detail);
    let copy = discovery
        .refresh_isolated(&copied, true)
        .await
        .expect("Bybit futures reads its catalog");

    // Both scopes are banned for an hour, and a lookup's read of each is
    // refused without a request.
    for (venue, scope) in [
        (v1::ExiVenue::Binance, &uncopied),
        (v1::ExiVenue::Bybit, &copied),
    ] {
        authority
            .record_ip_ban(
                venue,
                v1::MarketType::Futures,
                Duration::from_secs(3600),
                "HTTP 418 with retry-after 3600s on a public catalog read",
            )
            .unwrap();
        assert!(discovery.refresh_isolated(scope, true).await.is_err());
    }
    clock.abort();
    let reports_ban = |problem: &v1::Problem| {
        assert!(
            problem.detail.contains("HTTP 418"),
            "the scope must report the ban that refused its read: {}",
            problem.detail
        );
        assert_eq!(problem.category, v1::ProblemCategory::RateLimit as i32);
        let retry_after = problem
            .retry_after
            .as_deref()
            .expect("a ban states when the read may be sent again");
        assert_eq!(
            (retry_after.duration_value, retry_after.unit),
            (3_600_000, v1::TimeUnit::Milliseconds as i32)
        );
    };
    let Some(v1::list_catalog_result::Outcome::Problem(current)) = answer(&uncopied) else {
        panic!("a scope without a copy answers its problem");
    };
    reports_ban(&current);
    let Some(v1::list_catalog_result::Outcome::Snapshot(answered)) = answer(&copied) else {
        panic!("a banned scope still answers its copy");
    };
    assert_eq!(answered.instruments, copy.instruments);
    assert_eq!(answered.observed_at, copy.observed_at);
    reports_ban(
        answered
            .refresh_problem
            .as_ref()
            .expect("the ban is reported beside the copy"),
    );
    server.abort();
}

#[tokio::test]
async fn demand_admits_each_feed_and_releases_interest_with_the_stream() {
    let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
    let admitted_feed = feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::Trade,
        v1::FeedParameters::default(),
    );
    let unconfigured_feed = feed(
        v1::ExiVenue::Bybit,
        v1::MarketType::Futures,
        v1::EventFamily::Trade,
        v1::FeedParameters::default(),
    );
    let catalog =
        exi_gateway::CatalogRegistry::new(&exi_gateway::ExiConfig::public().unwrap()).unwrap();
    let admission = demand
        .admit_stream(
            &[
                v1::FeedDemand {
                    feed_key: Some(admitted_feed.clone()),
                    conflatable: false,
                    refresh_interval: None,
                    open_span_candle: false,
                },
                v1::FeedDemand {
                    feed_key: Some(unconfigured_feed),
                    conflatable: true,
                    refresh_interval: None,
                    open_span_candle: false,
                },
            ],
            &catalog,
            None,
        )
        .await
        .unwrap();

    assert_eq!(admission.feeds.len(), 1, "one valid feed remains admitted");
    assert_eq!(
        admission.results[0].disposition,
        v1::FeedAdmissionDisposition::Admitted as i32,
        "the configured Binance feed is admitted"
    );
    assert_eq!(
        admission.results[1].disposition,
        v1::FeedAdmissionDisposition::RejectedUnsupported as i32,
        "an unconfigured venue is refused independently"
    );

    let interest = demand
        .open_stream(DemandClass::Trading, &admission.feeds)
        .expect("admitted feed opens a stream interest");
    let snapshot = demand
        .effective_snapshot_for_venue(v1::ExiVenue::Binance)
        .expect("effective demand is readable");
    assert_eq!(snapshot.feed_keys, vec![admitted_feed.clone()]);
    assert!(demand
        .venue_trading_feed_keys(v1::ExiVenue::Binance)
        .expect("trading demand is readable")
        .contains(&admitted_feed.encode_to_vec()));

    drop(interest);
    assert!(
        demand
            .effective_snapshot_for_venue(v1::ExiVenue::Binance)
            .expect("released demand is readable")
            .feed_keys
            .is_empty(),
        "dropping the stream releases its feed interest"
    );
}

#[tokio::test]
async fn market_hub_stamps_sequences_delivers_gaps_and_rejects_resequenced_drafts() {
    let feed_key = feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::Trade,
        v1::FeedParameters::default(),
    );
    let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
    let catalog =
        exi_gateway::CatalogRegistry::new(&exi_gateway::ExiConfig::public().unwrap()).unwrap();
    let admission = demand
        .admit_stream(
            &[v1::FeedDemand {
                feed_key: Some(feed_key.clone()),
                conflatable: false,
                refresh_interval: None,
                open_span_candle: false,
            }],
            &catalog,
            None,
        )
        .await
        .unwrap();
    let interest = demand
        .open_stream(DemandClass::Ordinary, &admission.feeds)
        .expect("market stream interest opens");
    let producer = v1::ProducerIdentity {
        instance_id: "hub-producer".to_owned(),
    };
    let hub = MarketStreamHub::new(producer.clone(), MarketStreamLimits::new(8, 64 * 1024))
        .expect("market hub accepts nonzero queue bounds");
    let mut subscription = hub
        .subscribe("core-test".to_owned(), admission, interest)
        .expect("market stream subscribes");

    let first = hub
        .publish(trade_draft(feed_key.clone(), 1))
        .expect("hub publishes the first event")
        .expect("ordinary event is published rather than relayed");
    assert_eq!(
        first.feed_sequence(),
        1,
        "hub starts each feed at sequence one"
    );
    assert_eq!(
        first.producer(),
        &producer,
        "hub stamps its producer identity"
    );
    assert_eq!(first.feed_key(), &feed_key, "hub preserves feed identity");

    let admission_item = subscription
        .next()
        .await
        .expect("admission item arrives")
        .expect("admission item is not a transport failure")
        .into_owned_item();
    assert!(matches!(
        admission_item.item,
        Some(v1::market_stream_item::Item::Admission(_))
    ));
    let event_item = subscription
        .next()
        .await
        .expect("event item arrives")
        .expect("event item is not a transport failure")
        .into_owned_item();
    match event_item.item {
        Some(v1::market_stream_item::Item::Event(event)) => {
            assert_eq!(
                event.identity.expect("event identity exists").feed_sequence,
                1
            );
        }
        other => panic!("expected stamped market event, got {other:?}"),
    }

    let gap = v1::FeedGap {
        namespace: Some(first.namespace()),
        missing_feed_sequences: Some(v1::FeedSequenceRange { first: 2, last: 2 }),
        cause: v1::FeedGapCause::NetworkInterruption as i32,
        recovery: v1::FeedGapRecovery::ContinueCurrent as i32,
        observed_at: Some(producer_timestamp(2000)),
        last_good_source_timestamp: None,
        first_recovered_source_timestamp: None,
        connection_epoch: Some(1),
    };
    hub.publish_gap(gap).expect("hub publishes a valid gap");
    let gap_item = subscription
        .next()
        .await
        .expect("gap item arrives")
        .expect("gap item is not a transport failure")
        .into_owned_item();
    assert!(matches!(
        gap_item.item,
        Some(v1::market_stream_item::Item::Gap(_))
    ));

    let mut resequenced = first.clone().into_contract();
    assert!(matches!(
        UnsequencedMarketEvent::new(resequenced.clone()),
        Err(exi_gateway::MarketStreamError::AlreadySequenced)
    ));
    resequenced.identity = None;
    resequenced.conflation = Some(v1::FeedConflation {
        superseded_feed_sequences: Some(v1::FeedSequenceRange { first: 1, last: 1 }),
    });
    assert!(
        UnsequencedMarketEvent::new(resequenced).is_err(),
        "subscriber conflation cannot be supplied before hub fanout"
    );

    assert_eq!(
        hub.venue_events_published()
            .expect("hub metrics are readable"),
        vec![(v1::ExiVenue::Binance as i32, 1)]
    );
}

/// A depth snapshot reaches the subscriber of the delta feed it pairs with,
/// and a snapshot for another depth key does not.
#[tokio::test]
async fn depth_snapshot_reaches_its_delta_feed_subscriber_only() {
    let delta_feed = feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::DepthDelta,
        v1::FeedParameters {
            depth_levels: Some(1000),
            ..Default::default()
        },
    );
    let mut snapshot_feed = delta_feed.clone();
    snapshot_feed.family = v1::EventFamily::DepthSnapshot as i32;
    let mut unpaired_snapshot_feed = snapshot_feed.clone();
    unpaired_snapshot_feed.parameters = Some(v1::FeedParameters {
        depth_levels: Some(5),
        ..Default::default()
    });

    let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
    let catalog =
        exi_gateway::CatalogRegistry::new(&exi_gateway::ExiConfig::public().unwrap()).unwrap();
    let admission = demand
        .admit_stream(
            &[v1::FeedDemand {
                feed_key: Some(delta_feed.clone()),
                conflatable: false,
                refresh_interval: None,
                open_span_candle: false,
            }],
            &catalog,
            None,
        )
        .await
        .unwrap();
    assert_eq!(admission.feeds.len(), 1, "the delta feed is admitted");
    let interest = demand
        .open_stream(DemandClass::Ordinary, &admission.feeds)
        .expect("market stream interest opens");
    let hub = MarketStreamHub::new(
        v1::ProducerIdentity {
            instance_id: "paired-snapshot".to_owned(),
        },
        MarketStreamLimits::new(8, 64 * 1024),
    )
    .expect("market hub accepts nonzero queue bounds");
    let mut subscription = hub
        .subscribe("paired-snapshot".to_owned(), admission, interest)
        .expect("market stream subscribes");
    assert!(matches!(
        subscription
            .next()
            .await
            .unwrap()
            .unwrap()
            .into_owned_item()
            .item,
        Some(v1::market_stream_item::Item::Admission(_))
    ));

    hub.publish(depth_snapshot_draft(snapshot_feed.clone(), 1))
        .expect("hub publishes the paired snapshot");
    let item = tokio::time::timeout(std::time::Duration::from_secs(5), subscription.next())
        .await
        .expect("the paired snapshot must arrive")
        .unwrap()
        .unwrap()
        .into_owned_item();
    let Some(v1::market_stream_item::Item::Event(event)) = item.item else {
        panic!("expected the paired snapshot event, got {item:?}")
    };
    assert_eq!(event.feed_key.as_ref(), Some(&snapshot_feed));
    assert!(matches!(
        event.payload.unwrap().payload,
        Some(v1::normalized_event_payload::Payload::DepthSnapshot(_))
    ));

    hub.publish(depth_snapshot_draft(unpaired_snapshot_feed, 2))
        .expect("hub publishes the unpaired snapshot");
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), subscription.next())
            .await
            .is_err(),
        "a snapshot for another depth key must not reach the delta feed's subscriber"
    );
}

#[derive(Debug, Default)]
struct DriverError;

impl fmt::Display for DriverError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("subscription driver error")
    }
}

impl Error for DriverError {}

#[derive(Default)]
struct RecordingDriver {
    operations: Mutex<Vec<(SubscriptionOperation, v1::FeedKey)>>,
}

impl PhysicalSubscriptionDriver for RecordingDriver {
    type Error = DriverError;

    fn subscribe(&self, feed_key: &v1::FeedKey) -> Result<(), Self::Error> {
        self.operations
            .lock()
            .expect("driver operation log is not poisoned")
            .push((SubscriptionOperation::Subscribe, feed_key.clone()));
        Ok(())
    }

    fn unsubscribe(&self, feed_key: &v1::FeedKey) -> Result<(), Self::Error> {
        self.operations
            .lock()
            .expect("driver operation log is not poisoned")
            .push((SubscriptionOperation::Unsubscribe, feed_key.clone()));
        Ok(())
    }
}

#[tokio::test]
async fn physical_subscription_reconciles_additions_and_releases() {
    let feed_key = feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::Trade,
        v1::FeedParameters::default(),
    );
    let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
    let catalog =
        exi_gateway::CatalogRegistry::new(&exi_gateway::ExiConfig::public().unwrap()).unwrap();
    let admission = demand
        .admit_stream(
            &[v1::FeedDemand {
                feed_key: Some(feed_key.clone()),
                conflatable: false,
                refresh_interval: None,
                open_span_candle: false,
            }],
            &catalog,
            None,
        )
        .await
        .unwrap();
    let interest = demand
        .open_stream(DemandClass::Trading, &admission.feeds)
        .expect("feed interest opens");
    let driver = Arc::new(RecordingDriver::default());
    let manager = PhysicalSubscriptionManager::for_venue(
        Arc::clone(&demand),
        Arc::clone(&driver),
        v1::ExiVenue::Binance,
    );

    let report = manager.reconcile().expect("physical source subscribes");
    assert!(report.complete, "one successful subscription is complete");
    assert_eq!(report.subscribed, vec![feed_key.clone()]);
    assert_eq!(
        manager
            .active_subscriptions()
            .expect("active subscriptions read"),
        vec![feed_key]
    );

    drop(interest);
    let released = manager.reconcile().expect("released demand unsubscribes");
    assert!(released.complete, "empty demand is complete");
    assert_eq!(released.unsubscribed.len(), 1);
    assert!(manager
        .active_subscriptions()
        .expect("active subscriptions read")
        .is_empty());
}

#[test]
fn private_stream_epochs_and_sequences_reset_on_reconnect() {
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "account-a".to_owned(),
    };
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Spot as i32,
    };
    let producer = v1::ProducerIdentity {
        instance_id: "private-producer".to_owned(),
    };
    let mut coordinator =
        PrivateStreamCoordinator::new(v1::ExiVenue::Binance, account, producer.clone(), Vec::new())
            .expect("account belongs to the selected venue");

    let starting = coordinator.start(1000).expect("private source starts");
    assert_eq!(starting.stream_epoch, 1);
    assert_eq!(coordinator.state(), v1::PrivateStreamState::Repairing);
    coordinator
        .complete_repair(None, 1100)
        .expect("initial private repair completes");
    assert_eq!(coordinator.state(), v1::PrivateStreamState::Current);

    let envelope = coordinator
        .envelope(SourceFact {
            scope,
            market_type: v1::MarketType::Spot as i32,
            payload: v1::PrivateEventPayload::default(),
            source_timestamp: None,
            source_sequence: Some(7),
            venue_event_id: Some("event-1".to_owned()),
            received_at_ms: 1200,
        })
        .expect("private fact receives a source sequence");
    let identity = envelope.identity.expect("private identity exists");
    assert_eq!(identity.producer.expect("producer exists"), producer);
    assert_eq!(identity.stream_epoch, 1);
    assert_eq!(identity.private_sequence, 1);
    assert_eq!(identity.source_sequence, Some(7));

    coordinator
        .reconnect(2000)
        .expect("private reconnect advances the source epoch");
    let source_scope = envelope.scope.clone().expect("scope is retained");
    let next = coordinator
        .envelope(SourceFact {
            scope: source_scope,
            market_type: v1::MarketType::Spot as i32,
            payload: v1::PrivateEventPayload::default(),
            source_timestamp: None,
            source_sequence: None,
            venue_event_id: None,
            received_at_ms: 2100,
        })
        .expect("private fact enters the replacement epoch");
    let next_identity = next.identity.expect("replacement identity exists");
    assert_eq!(next_identity.stream_epoch, 2);
    assert_eq!(next_identity.private_sequence, 1);
}

#[test]
fn public_matrix_and_every_venue_declaration_agree() {
    let declarations = concrete_venues().map(adapter_support).collect::<Vec<_>>();
    exi_gateway::venue::declaration::validate(&declarations)
        .expect("every compiled venue declaration agrees with the contract matrix");

    for declaration in declarations {
        for market in declaration.markets {
            assert_eq!(
                market.public,
                !public_matrix::supported_families(declaration.venue, market.market).is_empty(),
                "public flag for {:?}/{:?} agrees with the public matrix",
                declaration.venue,
                market.market
            );
        }
    }
}

fn scheduler_budget(key: BudgetKey) -> BudgetDefinition {
    BudgetDefinition::new(
        key,
        6,
        BudgetMode::Concurrent,
        SafetyReservations::default(),
    )
    .expect("test budget has room for every safety reservation")
}

fn scheduled_request(id: &str) -> ScheduledRequest<u8> {
    let scope = RequestScope::new(
        v1::ExiVenue::Binance,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        None,
        None,
        "spot",
    )
    .expect("request scope is valid");
    ScheduledRequest::new(
        id,
        id,
        RestWorkClass::PublicSupplement,
        scope,
        RequestBudgetCosts::new(1, 1, None, None, 1),
        1,
    )
    .expect("scheduled request is valid")
}

#[test]
fn rest_scheduler_shares_one_budget_between_consumer_requests() {
    let venue = v1::ExiVenue::Binance;
    let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let config = SchedulerConfig::new(vec![
        scheduler_budget(BudgetKey::Venue(venue)),
        scheduler_budget(BudgetKey::Ip {
            venue,
            egress_ip: ip,
        }),
        scheduler_budget(BudgetKey::Endpoint {
            venue,
            endpoint_bucket: "spot".to_owned(),
        }),
    ])
    .expect("shared scheduler has unique budgets");
    let mut scheduler = RestScheduler::new(config);

    let first = scheduler
        .try_dispatch(scheduled_request("consumer-a"))
        .expect("first consumer request dispatches");
    let second = scheduler
        .try_dispatch(scheduled_request("consumer-b"))
        .expect("second consumer request shares the same budget");
    let third = scheduler
        .try_dispatch(scheduled_request("consumer-c"))
        .expect_err("shared public budget is exhausted after two requests");
    assert!(matches!(
        third.reason,
        exi_gateway::scheduler::AdmissionRejectionReason::BudgetExhausted(_)
    ));

    scheduler
        .complete(first.dispatch_id)
        .expect("completed request returns its allocation");
    scheduler
        .try_dispatch(scheduled_request("consumer-c-retry"))
        .expect("released allocation is available to another consumer");
    scheduler
        .complete(second.dispatch_id)
        .expect("second request completes");
}

#[test]
fn funding_pages_keep_boundary_rows_and_refuse_duplicate_identity() {
    let instrument = instrument(v1::ExiVenue::Binance, v1::MarketType::Futures);
    let request = FundingRatePageRequest {
        instrument: &instrument,
        start_ms: 0,
        end_exclusive_ms: 300,
        observed_at_ms: 1000,
        page_size: 1,
        boundary_rows: &[],
    };
    let row = |time| v1::HistoricalFundingRate {
        funding_time: Some(v1::Timestamp {
            epoch_value: time,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        }),
        rate: Some(decimal("0.001")),
        mark_price: None,
        rate_type: None,
        interval_ms: None,
    };
    let page = finish_funding_page(vec![row(200), row(100)], &request, false, 2)
        .expect("oldest-first page is bounded without losing its boundary");
    assert_eq!(page.rates.len(), 1);
    assert_eq!(
        page.rates[0]
            .funding_time
            .as_ref()
            .expect("funding time exists")
            .epoch_value,
        100
    );
    assert_eq!(page.remaining.expect("page has continuation").start_ms, 100);

    let duplicate = finish_funding_page(vec![row(100), row(100)], &request, false, 2);
    assert!(
        duplicate.is_err(),
        "same-time duplicate funding identity is refused"
    );
}

/// CPU seconds the calling thread has run, from the kernel's thread clock.
fn thread_cpu_seconds() -> f64 {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `now` is a writable `timespec`, which clock_gettime fills.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut now) };
    assert_eq!(status, 0, "the thread CPU clock is readable");
    now.tv_sec as f64 + now.tv_nsec as f64 / 1e9
}

#[tokio::test]
async fn process_cpu_seconds_count_the_cpu_time_a_thread_spent() {
    let config = exi_gateway::ExiConfig::public().unwrap();
    let sources = exi_gateway::measurements::MeasuredSources {
        market_hub: None,
        public_frames: None,
        rest_authority: exi_gateway::RestAuthority::new(
            &config.venues,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            SafetyReservations::default(),
            exi_gateway::WallClock::System,
        )
        .unwrap(),
        historical: None,
    };
    let measurements = exi_gateway::measurements::Measurements::default();
    let scrape = || {
        let text = measurements.render(&sources);
        assert!(
            text.contains("# TYPE process_cpu_seconds_total counter\n"),
            "the scrape declares the process CPU counter"
        );
        text.lines()
            .find_map(|line| line.strip_prefix("process_cpu_seconds_total "))
            .expect("the scrape carries one process CPU sample")
            .parse::<f64>()
            .expect("the sample is a number")
    };

    let before = scrape();
    // A second thread spends a known amount of CPU and exits; the process's
    // count keeps the time of a thread that has ended.
    let spent = std::thread::spawn(|| {
        let start = thread_cpu_seconds();
        let mut value = 0_u64;
        while thread_cpu_seconds() - start < 0.2 {
            for _ in 0..10_000 {
                value = std::hint::black_box(value.wrapping_mul(31).wrapping_add(7));
            }
        }
        thread_cpu_seconds() - start
    })
    .join()
    .unwrap();
    let after = scrape();

    assert!(
        after - before >= spent - 0.001,
        "process CPU rose {:.6} s while one thread spent {spent:.6} s",
        after - before
    );
}

/// Records every span's parent, target, fields and open and close instants.
#[derive(Clone, Default)]
struct SpanLog(Arc<Mutex<Vec<RecordedSpan>>>);

#[derive(Debug)]
struct RecordedSpan {
    id: u64,
    parent: Option<u64>,
    target: &'static str,
    name: &'static str,
    fields: std::collections::BTreeMap<&'static str, String>,
    opened: std::time::Instant,
    closed: Option<std::time::Instant>,
}

struct FieldText<'a>(&'a mut std::collections::BTreeMap<&'static str, String>);

impl tracing::field::Visit for FieldText<'_> {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name(), value.to_owned());
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name(), format!("{value:?}"));
    }
}

// A failed assertion that holds the log poisons it; spans closing during the
// unwind still record.
impl SpanLog {
    fn open(&self, id: &tracing::span::Id, change: impl FnOnce(&mut RecordedSpan)) {
        let mut spans = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(span) = spans
            .iter_mut()
            .rev()
            .find(|span| span.id == id.into_u64() && span.closed.is_none())
        {
            change(span);
        }
    }
}

impl<S> tracing_subscriber::Layer<S> for SpanLog
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut fields = std::collections::BTreeMap::new();
        attrs.record(&mut FieldText(&mut fields));
        let parent = ctx
            .span(id)
            .and_then(|span| span.parent())
            .map(|parent| parent.id().into_u64());
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(RecordedSpan {
                id: id.into_u64(),
                parent,
                target: attrs.metadata().target(),
                name: attrs.metadata().name(),
                fields,
                opened: std::time::Instant::now(),
                closed: None,
            });
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        self.open(id, |span| values.record(&mut FieldText(&mut span.fields)));
    }

    fn on_close(&self, id: tracing::span::Id, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        self.open(&id, |span| span.closed = Some(std::time::Instant::now()));
    }
}

/// A consumer's kline read waits for two rate permits and sends two venue
/// requests: the venue clock, then the candles. The loopback venue sends each
/// answer's headers 550 ms after the request and its body 2 s later.
#[tokio::test]
async fn venue_rest_reads_have_permit_and_request_spans_and_a_response_time() {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use tracing::Instrument;
    use tracing_subscriber::layer::SubscriberExt;

    const HEADERS_AFTER: Duration = Duration::from_millis(550);
    const BODY_AFTER: Duration = Duration::from_millis(2_000);
    fn epoch_ms() -> i64 {
        i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    }
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let origin: url::Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let loopback = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(|uri: axum::http::Uri| async move {
                tokio::time::sleep(HEADERS_AFTER).await;
                let body = if uri.path() == "/fapi/v1/time" {
                    format!(r#"{{"serverTime":{}}}"#, epoch_ms())
                } else {
                    assert_eq!(uri.path(), "/fapi/v1/klines");
                    "[]".to_owned()
                };
                axum::body::Body::from_stream(futures_util::stream::once(async move {
                    tokio::time::sleep(BODY_AFTER).await;
                    Ok::<_, std::convert::Infallible>(body)
                }))
            }),
        )
        .await
        .unwrap();
    });
    let mut config = exi_gateway::ExiConfig::public().unwrap();
    for venue in &mut config.venues {
        let ws = url::Url::parse("ws://127.0.0.1:1").unwrap();
        venue.endpoints_override = Some(exi_gateway::VenueEndpoints {
            spot_rest: origin.clone(),
            futures_rest: origin.clone(),
            spot_public_ws: ws.clone(),
            futures_public_ws: ws.clone(),
            spot_business_ws: ws.clone(),
            futures_business_ws: ws.clone(),
            spot_private_ws: ws.clone(),
            futures_private_ws: ws,
        });
    }
    let authority = exi_gateway::RestAuthority::new(
        &config.venues,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let service = exi_gateway::HistoricalKlineService::new(&config, authority).unwrap();
    let minute_ms = 60_000;
    let end_ms = epoch_ms() / minute_ms * minute_ms - 5 * minute_ms;
    let source = |ms| v1::Timestamp {
        epoch_value: ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    };
    let request = v1::HistoricalKlineRequest {
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
        interval: "1m".into(),
        start_time: Some(source(end_ms - 5 * minute_ms)),
        end_time_exclusive: Some(source(end_ms)),
        page_size: 5,
        demand_class: v1::DemandClass::Ordinary as i32,
        continuation: None,
    };
    request.validate_contract().unwrap();

    let spans = SpanLog::default();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(spans.clone()));
    let server = exi_telemetry::server_span(
        "POST",
        "/exi.v1.CatalogService/GetHistoricalKlines",
        std::iter::empty(),
    );
    let result = service
        .get("chart", None, &request)
        .instrument(server.clone())
        .await;
    drop(server);
    loopback.abort();
    let Some(v1::historical_kline_result::Outcome::Page(page)) = result.outcome else {
        panic!("the kline read was refused: {:?}", result.outcome);
    };
    assert!(page.klines.is_empty());

    let spans = spans.0.lock().unwrap();
    let server = spans
        .iter()
        .find(|span| span.name == "request")
        .expect("the server span was recorded");
    let children = spans
        .iter()
        .filter(|span| span.name == "venue_rest")
        .collect::<Vec<_>>();
    let expected = [
        ("venue.rest.permit", "get_exchange_time"),
        ("venue.rest.request", "get_exchange_time"),
        ("venue.rest.permit", "get_historical_klines"),
        ("venue.rest.request", "get_historical_klines"),
    ];
    assert_eq!(children.len(), expected.len(), "{children:#?}");
    // The exporter keeps the server span and EXI's own venue spans.
    assert!(exi_telemetry::exi_target(server.target), "{server:#?}");
    for (span, (name, item)) in children.iter().zip(expected) {
        assert!(exi_telemetry::exi_target(span.target), "{span:#?}");
        assert_eq!(span.parent, Some(server.id), "{span:#?}");
        assert_eq!(span.fields["otel.name"], name);
        assert_eq!(span.fields["venue"], "binance");
        assert_eq!(span.fields["market"], "futures");
        assert_eq!(span.fields["item"], item);
        let closed = span.closed.expect("the span ended");
        if name == "venue.rest.request" {
            assert_eq!(span.fields["http.response.status_code"], "200");
            assert!(closed - span.opened >= HEADERS_AFTER + BODY_AFTER);
        } else {
            assert!(!span.fields.contains_key("http.response.status_code"));
        }
    }
    for pair in children.chunks(2) {
        assert!(pair[0].closed.unwrap() <= pair[1].opened);
    }
    drop(spans);

    let text = rest_exposition(service.rest_authority());
    let histogram = "exi_venue_rest_response_seconds";
    let value = |series: String| exposition_value(&text, &series);
    for item in ["get_exchange_time", "get_historical_klines"] {
        let cell = format!(r#"venue="binance",market="futures",item="{item}""#);
        // The response time ends at the headers. The 550 ms headers lie above
        // 0.5 s; the 1.55 s sum bound leaves a loaded runner a full second of
        // scheduling slack where the former 1 s bucket left 450 ms. The body
        // follows 2 s later, so a measurement through it would be 2.55 s and
        // land in the 5 s bucket, past both bounds.
        for (le, count) in [("0.5", 0.0), ("1.5", 1.0), ("2.5", 1.0), ("+Inf", 1.0)] {
            assert_eq!(
                value(format!(r#"{histogram}_bucket{{{cell},le="{le}"}}"#)),
                count
            );
        }
        assert_eq!(value(format!("{histogram}_count{{{cell}}}")), 1.0);
        let sum = value(format!("{histogram}_sum{{{cell}}}"));
        assert!((0.55..=1.55).contains(&sum), "{sum}");
        assert_eq!(
            value(format!(
                r#"exi_venue_inputs_total{{venue="binance",market="futures",surface="rest",item="{item}",outcome="decoded"}}"#
            )),
            1.0
        );
    }
    assert_eq!(
        text.lines()
            .filter(|line| line.starts_with(&format!("{histogram}_count")))
            .count(),
        2
    );
}

/// A market-data stream's open-span read runs after the stream's response, in
/// a task of its own, and its venue clock and candle reads stay in the stream's
/// trace: each permit and request span is a child of the stream's server span.
#[tokio::test]
async fn an_open_span_read_joins_the_streams_trace() {
    use exi_contract::v1::market_data_service_server::MarketDataService;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use tracing::Instrument;
    use tracing_subscriber::layer::SubscriberExt;

    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let origin: url::Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let loopback = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(|uri: axum::http::Uri| async move {
                if uri.path() == "/fapi/v1/time" {
                    let now_ms = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_millis();
                    return format!(r#"{{"serverTime":{now_ms}}}"#);
                }
                assert_eq!(uri.path(), "/fapi/v1/klines");
                "[]".to_owned()
            }),
        )
        .await
        .unwrap();
    });
    let mut config = exi_gateway::ExiConfig::public().unwrap();
    config
        .venues
        .retain(|venue| venue.venue == v1::ExiVenue::Binance);
    let mut endpoints = config.venues[0].endpoints();
    endpoints.spot_rest = origin.clone();
    endpoints.futures_rest = origin;
    config.venues[0].endpoints_override = Some(endpoints);
    let rest = exi_gateway::RestAuthority::new(
        &config.venues,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let producer = v1::ProducerIdentity {
        instance_id: "open-span-trace".to_owned(),
    };
    let handlers = exi_gateway::ExiGrpcHandlers::new(
        v1::BuildIdentity::default(),
        Arc::new(exi_gateway::CatalogRegistry::new(&config).unwrap()),
        Arc::new(exi_gateway::PublicSupplementCache::new()),
        Arc::clone(rest.transport_facts()),
        producer.clone(),
    )
    .with_market_data(
        Arc::new(DemandManager::new([v1::ExiVenue::Binance])),
        Arc::new(MarketStreamHub::new(producer, MarketStreamLimits::new(64, 1 << 20)).unwrap()),
    )
    .with_public_catalog(Arc::new(
        exi_gateway::HistoricalKlineService::new(&config, rest).unwrap(),
    ));

    let spans = SpanLog::default();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(spans.clone()));
    let server = exi_telemetry::server_span(
        "POST",
        "/exi.v1.MarketDataService/StreamMarketData",
        std::iter::empty(),
    );
    let mut stream = handlers
        .stream_market_data(tonic::Request::new(v1::MarketStreamRequest {
            consumer: "chart".to_owned(),
            demand_class: v1::DemandClass::Ordinary as i32,
            feeds: vec![v1::FeedDemand {
                feed_key: Some(
                    exi_contract::parse_feed_id("feed://binance/futures/ETHUSDT/kline?interval=1h")
                        .unwrap(),
                ),
                conflatable: false,
                refresh_interval: None,
                open_span_candle: true,
            }],
        }))
        .instrument(server.clone())
        .await
        .unwrap()
        .into_inner();
    drop(server);
    let answered = loop {
        let item = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("the stream answers in time")
            .expect("the stream is open")
            .expect("the item is not an error");
        if let Some(v1::market_stream_item::Item::OpenSpanCandle(answer)) = item.item {
            break answer;
        }
    };
    loopback.abort();
    assert!(answered.outcome.is_some());

    let spans = spans.0.lock().unwrap();
    let server = spans
        .iter()
        .find(|span| span.name == "request")
        .expect("the server span was recorded");
    let children = spans
        .iter()
        .filter(|span| span.name == "venue_rest")
        .map(|span| {
            assert_eq!(span.parent, Some(server.id), "{span:#?}");
            (
                span.fields["otel.name"].as_str(),
                span.fields["item"].as_str(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        children,
        [
            ("venue.rest.permit", "get_exchange_time"),
            ("venue.rest.request", "get_exchange_time"),
            ("venue.rest.permit", "get_open_span_kline"),
            ("venue.rest.request", "get_open_span_kline"),
        ]
    );
}

/// EXI's `/metrics` text with one REST authority's venue inputs.
fn rest_exposition(rest_authority: exi_gateway::RestAuthority) -> String {
    exi_gateway::measurements::Measurements::default().render(
        &exi_gateway::measurements::MeasuredSources {
            market_hub: None,
            public_frames: None,
            rest_authority,
            historical: None,
        },
    )
}

fn exposition_value(text: &str, series: &str) -> f64 {
    let prefix = format!("{series} ");
    text.lines()
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .unwrap_or_else(|| panic!("{series} is missing from\n{text}"))
        .parse()
        .unwrap()
}

/// An authenticated consumer read, Bybit spot open orders, dispatched as EXI's
/// execution path dispatches it, under the execution call's command or read
/// decision. The loopback venue refuses the third request with HTTP 400.
#[tokio::test]
async fn authenticated_reads_have_permit_and_request_spans_and_commands_none() {
    use exi_venues::venue::language::{CallScope, ExecutionCall, ExecutionReply};
    use exi_venues::venue_inputs::execution;
    use exi_venues::venue_registry::bybit::{dispatch::execute_bybit, BybitRestClient};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing::Instrument;
    use tracing_subscriber::layer::SubscriberExt;

    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let origin: url::Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let answered = Arc::new(AtomicUsize::new(0));
    let loopback = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().fallback(move |uri: axum::http::Uri| {
                let answered = Arc::clone(&answered);
                async move {
                    assert_eq!(uri.path(), "/v5/order/realtime");
                    if answered.fetch_add(1, Ordering::SeqCst) == 2 {
                        return (
                            axum::http::StatusCode::BAD_REQUEST,
                            r#"{"retCode":10001,"retMsg":"params error"}"#,
                        );
                    }
                    (
                        axum::http::StatusCode::OK,
                        r#"{"retCode":0,"retMsg":"OK","result":{"category":"spot","list":[],"nextPageCursor":""},"retExtInfo":{},"time":1}"#,
                    )
                }
            }),
        )
        .await
        .unwrap();
    });
    let credentials = exi_venues::VenueCredentials {
        api_key: exi_venues::SecretValue::new("loopback-key".to_owned()),
        api_secret: exi_venues::SecretValue::new("loopback-secret".to_owned()),
        api_passphrase: None,
    };
    let ws = url::Url::parse("ws://127.0.0.1:1").unwrap();
    let config = exi_venues::VenueConfig {
        venue: v1::ExiVenue::Bybit,
        http: exi_venues::VenueHttpSettings {
            spot_receive_window_ms: 5_000,
            futures_receive_window_ms: 5_000,
            timeout_ms: 5_000,
            pool_max_idle_per_host: 1,
            pool_idle_timeout_ms: 1_000,
            connect_timeout_ms: 1_000,
            tcp_keepalive_ms: 1_000,
        },
        settings: exi_venues::venue_registry::venue(v1::ExiVenue::Bybit)
            .unwrap()
            .settings(&std::collections::BTreeMap::new(), Some(&credentials))
            .unwrap(),
        credentials: Some(credentials.clone()),
        account: Some(exi_venues::VenueAccount {
            account_uid: "core".to_owned(),
            venue_account_id: None,
        }),
        endpoints_override: Some(exi_gateway::VenueEndpoints {
            spot_rest: origin.clone(),
            futures_rest: origin,
            spot_public_ws: ws.clone(),
            futures_public_ws: ws.clone(),
            spot_business_ws: ws.clone(),
            futures_business_ws: ws.clone(),
            spot_private_ws: ws.clone(),
            futures_private_ws: ws,
        }),
    };
    let account = config.account_identity().unwrap();
    let authority = exi_gateway::RestAuthority::new_with_authenticated_accounts(
        std::slice::from_ref(&config),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        std::slice::from_ref(&account),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let client = BybitRestClient::new(
        reqwest::Client::new(),
        config.endpoints(),
        &credentials,
        5_000,
    )
    .unwrap();
    let read_call = ExecutionCall::GetOpenOrders(v1::GetOpenOrdersRequest {
        context: Some(v1::ReadContext {
            whole_account: true,
            venue_fresh: Some(true),
            ..Default::default()
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(account.clone()),
            wallet: v1::WalletKind::Spot as i32,
        }),
        instrument: None,
    });
    // The decision reads only the call's mutation, so the command's venue work
    // here is the same open-order request.
    let command_call = ExecutionCall::PlaceOrder(v1::PlaceOrderRequest {
        mutation: Some(v1::MutationIdentity::default()),
        ..Default::default()
    });
    let read = || async {
        let mut fill_history = None;
        execute_bybit(
            &client,
            &authority,
            CallScope::new("core", None),
            &account,
            &read_call,
            None,
            &mut fill_history,
            &exi_venues::namespaces::Namespaces::default(),
        )
        .await
    };
    let inputs = Arc::clone(authority.venue_inputs());

    let spans = SpanLog::default();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(spans.clone()));
    let mut servers = Vec::new();
    for (path, call, item) in [
        ("GetOpenOrders", &read_call, "list_open_orders"),
        ("PlaceOrder", &command_call, "place_order"),
        ("GetOpenOrders", &read_call, "list_open_orders"),
    ] {
        let server = exi_telemetry::server_span(
            "POST",
            &format!("/exi.v1.ExecutionService/{path}"),
            std::iter::empty(),
        );
        let answer = inputs
            .rest(
                v1::ExiVenue::Bybit,
                v1::MarketType::Spot,
                item,
                execution(call, read()),
                exi_venues::venue_inputs::read_outcome,
            )
            .instrument(server.clone())
            .await;
        // The third request's HTTP 400 is the venue's refusal of the read.
        assert_eq!(
            matches!(answer, Ok(ExecutionReply::GetOpenOrders(_))),
            servers.len() < 2
        );
        servers.push(server);
    }
    loopback.abort();
    let servers = servers
        .iter()
        .map(|server| server.id().map(|id| id.into_u64()))
        .collect::<Vec<_>>();

    let spans = spans.0.lock().unwrap();
    let children = spans
        .iter()
        .filter(|span| span.name == "venue_rest")
        .collect::<Vec<_>>();
    // The command's request has no span; each read has a permit and a request.
    assert_eq!(children.len(), 4, "{children:#?}");
    for ((span, name), (server, status)) in children
        .iter()
        .zip(["venue.rest.permit", "venue.rest.request"].repeat(2))
        .zip([
            (servers[0], None),
            (servers[0], Some("200")),
            (servers[2], None),
            (servers[2], Some("400")),
        ])
    {
        assert_eq!(span.parent, server, "{span:#?}");
        assert_eq!(span.fields["otel.name"], name);
        assert_eq!(span.fields["venue"], "bybit");
        assert_eq!(span.fields["market"], "spot");
        assert_eq!(span.fields["item"], "list_open_orders");
        assert_eq!(
            span.fields
                .get("http.response.status_code")
                .map(String::as_str),
            status
        );
        assert!(span.closed.is_some());
    }
    assert!(children[0].closed.unwrap() <= children[1].opened);
    drop(spans);

    // Every answer, the error status and the command's included, is observed
    // once and counted once. The error status is the venue's typed answer, so
    // it is decoded and no answer is refused, failed or cancelled.
    let text = rest_exposition(authority);
    for (item, answers) in [("list_open_orders", 2.0), ("place_order", 1.0)] {
        let cell = format!(r#"venue="bybit",market="spot",item="{item}""#);
        let counted = ["decoded", "refused", "failed", "cancelled"]
            .map(|outcome| {
                exposition_value(
                    &text,
                    &format!(
                        r#"exi_venue_inputs_total{{venue="bybit",market="spot",surface="rest",item="{item}",outcome="{outcome}"}}"#
                    ),
                )
            })
            .iter()
            .sum::<f64>();
        assert_eq!(counted, answers);
        assert_eq!(
            exposition_value(
                &text,
                &format!(
                    r#"exi_venue_inputs_total{{venue="bybit",market="spot",surface="rest",item="{item}",outcome="decoded"}}"#
                ),
            ),
            answers
        );
        assert_eq!(
            exposition_value(
                &text,
                &format!("exi_venue_rest_response_seconds_count{{{cell}}}")
            ),
            answers
        );
    }
}
