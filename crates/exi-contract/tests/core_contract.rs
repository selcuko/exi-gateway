//! Offline contract cases. Rules come from the named proto messages and the
//! public feed matrix. Each refusal changes one stated rule of
//! an otherwise valid value. These cases establish no venue or persistence effect.
use exi_contract::v1;
use exi_contract::{
    encode_exact_decimal, format_feed_id, format_instrument_id, parse_exact_decimal_token,
    parse_feed_id, parse_scaled_exact_decimal_token, validate_public_feed_parameters,
    DepthAcquisition, ValidateContract,
};
use exi_syntax::decimal::{format_fixed_decimal, DecimalToken};
use proptest::prelude::*;

fn decimal(value: &str) -> v1::ExactDecimal {
    parse_exact_decimal_token(value.as_bytes()).expect("documented decimal token is valid")
}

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

fn timestamp(epoch_value: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}

// Each named mutation below is one refusal rule, applied to a fresh valid value.
macro_rules! contract_rules {
    ($name:ident, $ty:ty, $valid:expr, $v:ident, {$($rule:literal => $change:block),* $(,)?}) => {
        #[test]
        fn $name() {
            let valid: $ty = $valid;
            valid.validate_contract().expect(stringify!($ty));
            $(
                let mut $v = valid.clone();
                $change
                assert!($v.validate_contract().is_err(), "{}: {}", stringify!($ty), $rule);
            )*
        }
    };
}

fn account() -> v1::AccountIdentity {
    v1::AccountIdentity {
        venue: v1::ExiVenue::Binance as i32,
        account_uid: "account-a".into(),
    }
}

fn scope() -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(account()),
        wallet: v1::WalletKind::Spot as i32,
    }
}

fn problem() -> v1::Problem {
    v1::Problem {
        error_id: 1,
        category: v1::ProblemCategory::InvalidArgument as i32,
        title: "Invalid request".into(),
        retry_disposition: v1::RetryDisposition::Terminal as i32,
        ..Default::default()
    }
}

fn duration() -> v1::Duration {
    v1::Duration {
        duration_value: 1,
        unit: v1::TimeUnit::Milliseconds as i32,
    }
}

fn trade_feed() -> v1::FeedKey {
    feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::Trade,
        v1::FeedParameters::default(),
    )
}

fn namespace() -> v1::FeedSequenceNamespace {
    v1::FeedSequenceNamespace {
        producer: Some(v1::ProducerIdentity {
            instance_id: "producer".into(),
        }),
        feed_key: Some(trade_feed()),
    }
}

contract_rules!(instrument_rules, v1::InstrumentIdentity, instrument(v1::ExiVenue::Binance, v1::MarketType::Spot), v, {
    "venue is specified" => { v.venue = 0; },
    "venue is known" => { v.venue = 999; },
    "market is specified" => { v.market_type = 0; },
    "market is known" => { v.market_type = 999; },
    "symbol is nonempty" => { v.venue_symbol.clear(); },
    "symbol uses uppercase ASCII letters, digits or underscores" => { v.venue_symbol = "BTC/usdt".into(); },
    "identity matches venue, market and symbol" => { v.instrument_id = "instrument://bybit/spot/BTCUSDT".into(); }
});
contract_rules!(account_rules, v1::AccountIdentity, account(), v, {
    "venue is specified" => { v.venue = 0; },
    "venue is known" => { v.venue = 999; },
    "nonempty UID is trimmed" => { v.account_uid = " a".into(); }
});
contract_rules!(timestamp_rules, v1::Timestamp, timestamp(-1, v1::TimestampKind::SourceEvent), v, {
    "unit is specified" => { v.unit = 0; },
    "unit is known" => { v.unit = 999; },
    "kind is specified" => { v.kind = 0; },
    "kind is known" => { v.kind = 999; }
});
contract_rules!(duration_rules, v1::Duration, duration(), v, {
    "unit is specified" => { v.unit = 0; },
    "unit is known" => { v.unit = 999; }
});
contract_rules!(producer_rules, v1::ProducerIdentity, v1::ProducerIdentity { instance_id: "p".into() }, v, {
    "instance is nonempty" => { v.instance_id.clear(); },
    "instance is trimmed" => { v.instance_id.push(' '); }
});
contract_rules!(event_identity_rules, v1::EventIdentity, v1::EventIdentity { producer: namespace().producer, feed_sequence: 1 }, v, {
    "producer is required" => { v.producer = None; },
    "producer is validated" => { v.producer.as_mut().unwrap().instance_id.clear(); },
    "sequence starts at one" => { v.feed_sequence = 0; }
});
contract_rules!(field_violation_rules, v1::FieldViolation, v1::FieldViolation { field_path: "price".into(), code: 1 }, v, {
    "path is nonempty" => { v.field_path.clear(); },
    "path is trimmed" => { v.field_path.push(' '); },
    "code is specified" => { v.code = 0; },
    "code is known" => { v.code = 999; }
});
contract_rules!(transport_incident_rules, v1::AuthenticatedTransportIncidentRef,
    v1::AuthenticatedTransportIncidentRef { origin: "http://127.0.0.1:8080".into(), incident_id: "incident".into(),
        next_probe_at: Some(timestamp(1, v1::TimestampKind::Producer)) }, v, {
    "origin scheme is HTTP" => { v.origin = "ftp://localhost".into(); },
    "origin authority is nonempty" => { v.origin = "http://".into(); },
    "origin contains no path" => { v.origin.push('/'); },
    "origin contains no query" => { v.origin.push('?'); },
    "origin contains no fragment" => { v.origin.push('#'); },
    "origin contains no whitespace" => { v.origin = "http://local host".into(); },
    "incident is nonempty" => { v.incident_id.clear(); },
    "incident is trimmed" => { v.incident_id.push(' '); },
    "probe time is required" => { v.next_probe_at = None; },
    "probe time has producer provenance" => { v.next_probe_at.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; }
});
contract_rules!(problem_rules, v1::Problem, problem(), v, {
    "error id is nonzero" => { v.error_id = 0; },
    "category is specified" => { v.category = 0; },
    "category is known" => { v.category = 999; },
    "title is nonempty" => { v.title.clear(); },
    "title is trimmed" => { v.title.push(' '); },
    "retry disposition is specified" => { v.retry_disposition = 0; },
    "retry disposition is known" => { v.retry_disposition = 999; },
    "retry duration is validated" => { v.retry_after = Some(Box::default()); },
    "field violations are validated" => { v.field_violations.push(v1::FieldViolation::default()); },
    "incident is validated" => { v.authenticated_transport_incident = Some(Box::default()); },
    "instrument is validated" => { v.instrument = Some(Box::new(v1::InstrumentIdentity::default())); },
    "fills refusal is validated" => { v.fills_history_refusal = Some(Box::default()); },
    "fills refusal reason is known" => {
        v.fills_history_refusal = Some(Box::new(v1::FillsHistoryRefusal {
            reason: 999,
            oldest_retained_time: None,
        }));
    },
    "fills refusal is terminal capability" => {
        v.fills_history_refusal = Some(Box::new(v1::FillsHistoryRefusal {
            reason: v1::HistoricalRefusalReason::OutsideVenueRetention as i32,
            oldest_retained_time: None,
        }));
    },
    "fills refusal time is validated" => {
        v.fills_history_refusal = Some(Box::new(v1::FillsHistoryRefusal {
            reason: v1::HistoricalRefusalReason::OutsideVenueRetention as i32,
            oldest_retained_time: Some(v1::Timestamp::default()),
        }));
    }
});
#[test]
fn a_typed_fills_refusal_validates_with_its_instrument_and_boundary() {
    let problem = v1::Problem {
        error_id: 1,
        category: v1::ProblemCategory::Capability as i32,
        title: "fills read starts before the venue's history".into(),
        detail: "the venue's fills history starts at the reported boundary".into(),
        retry_disposition: v1::RetryDisposition::Terminal as i32,
        instrument: Some(Box::new(instrument(
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
        ))),
        fills_history_refusal: Some(Box::new(v1::FillsHistoryRefusal {
            reason: v1::HistoricalRefusalReason::OutsideVenueRetention as i32,
            oldest_retained_time: Some(timestamp(1, v1::TimestampKind::Producer)),
        })),
        ..Default::default()
    };
    problem
        .validate_contract()
        .expect("a typed fills refusal validates");
    let unknown_boundary = v1::Problem {
        fills_history_refusal: Some(Box::new(v1::FillsHistoryRefusal {
            reason: v1::HistoricalRefusalReason::OutsideVenueRetention as i32,
            oldest_retained_time: None,
        })),
        ..problem
    };
    unknown_boundary
        .validate_contract()
        .expect("the boundary is absent when the venue does not publish it");
}
contract_rules!(row_refusal_rules, v1::RowRefusal, v1::RowRefusal { row: "{}".into(), instrument: None, problem: Some(problem()) }, v, {
    "row is nonempty" => { v.row.clear(); },
    "problem is required" => { v.problem = None; },
    "problem is validated" => { v.problem.as_mut().unwrap().error_id = 0; },
    "instrument is validated" => { v.instrument = Some(v1::InstrumentIdentity::default()); }
});

#[test]
fn a_refused_row_may_name_the_instrument_its_row_states() {
    let mut refusal = v1::RowRefusal {
        row: "{}".into(),
        problem: Some(problem()),
        instrument: None,
    };
    refusal
        .validate_contract()
        .expect("a refusal raised before its instrument was read states none");
    refusal.instrument = Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures));
    refusal
        .validate_contract()
        .expect("a refusal may name the instrument its row states");
}
contract_rules!(execution_scope_rules, v1::ExecutionAccountScope, scope(), v, {
    "account is required" => { v.account = None; },
    "account is validated" => { v.account.as_mut().unwrap().venue = 0; },
    "wallet is specified" => { v.wallet = 0; },
    "wallet is known" => { v.wallet = 999; }
});
contract_rules!(feed_parameters_rules, v1::FeedParameters, v1::FeedParameters::default(), v, {
    "finite depth is positive" => { v.depth_levels = Some(0); },
    "extent is specified" => { v.depth_extent = Some(0); },
    "extent is known" => { v.depth_extent = Some(999); },
    "extent and finite depth are exclusive" => { v.depth_extent = Some(1); v.depth_levels = Some(1); },
    "interval is nonempty" => { v.interval = Some(String::new()); },
    "interval is trimmed" => { v.interval = Some("1m ".into()); },
    "aggregation cadence is positive" => { v.aggregation_cadence = Some(v1::Duration { duration_value: 0, ..duration() }); },
    "aggregation unit is valid" => { v.aggregation_cadence = Some(v1::Duration::default()); },
    "snapshot cadence is positive" => { v.snapshot_cadence = Some(v1::Duration { duration_value: 0, ..duration() }); },
    "snapshot unit is valid" => { v.snapshot_cadence = Some(v1::Duration::default()); }
});
contract_rules!(feed_key_rules, v1::FeedKey, trade_feed(), v, {
    "instrument is required" => { v.instrument = None; },
    "instrument is validated" => { v.instrument.as_mut().unwrap().venue = 0; },
    "family is specified" => { v.family = 0; },
    "family is known" => { v.family = 999; },
    "parameters are required" => { v.parameters = None; },
    "parameters are validated" => { v.parameters.as_mut().unwrap().depth_levels = Some(0); },
    "only depth families select depth" => { v.parameters.as_mut().unwrap().depth_levels = Some(1); },
    "depth families require depth" => { v.family = v1::EventFamily::DepthDelta as i32; },
    "only interval families select interval" => { v.parameters.as_mut().unwrap().interval = Some("1m".into()); },
    "interval families require interval" => { v.family = v1::EventFamily::Kline as i32; }
});
contract_rules!(feed_demand_rules, v1::FeedDemand, v1::FeedDemand { feed_key: Some(trade_feed()), ..Default::default() }, v, {
    "feed is required" => { v.feed_key = None; },
    "feed is validated" => { v.feed_key.as_mut().unwrap().family = 0; },
    "refresh duration is positive" => { v.refresh_interval = Some(v1::Duration { duration_value: 0, ..duration() }); },
    "refresh unit is valid" => { v.refresh_interval = Some(v1::Duration::default()); }
});
contract_rules!(feed_admission_rules, v1::FeedAdmissionResult, v1::FeedAdmissionResult { feed_key: Some(trade_feed()),
    disposition: v1::FeedAdmissionDisposition::Admitted as i32, problem: None }, v, {
    "feed is required" => { v.feed_key = None; },
    "feed is validated" => { v.feed_key.as_mut().unwrap().family = 0; },
    "disposition is specified" => { v.disposition = 0; },
    "disposition is known" => { v.disposition = 999; },
    "admitted feed has no problem" => { v.problem = Some(problem()); },
    "rejection has a problem" => { v.disposition = v1::FeedAdmissionDisposition::RejectedUnsupported as i32; },
    "rejection problem is valid" => { v.disposition = v1::FeedAdmissionDisposition::RejectedUnsupported as i32; v.problem = Some(v1::Problem::default()); }
});
contract_rules!(sequence_namespace_rules, v1::FeedSequenceNamespace, namespace(), v, {
    "producer is required" => { v.producer = None; },
    "producer is validated" => { v.producer.as_mut().unwrap().instance_id.clear(); },
    "feed is required" => { v.feed_key = None; },
    "feed is validated" => { v.feed_key.as_mut().unwrap().family = 0; }
});
contract_rules!(sequence_range_rules, v1::FeedSequenceRange, v1::FeedSequenceRange { first: 1, last: 2 }, v, {
    "first is nonzero" => { v.first = 0; },
    "last is nonzero" => { v.last = 0; },
    "range is ordered" => { v.first = 3; }
});
contract_rules!(conflation_rules, v1::FeedConflation, v1::FeedConflation {
    superseded_feed_sequences: Some(v1::FeedSequenceRange { first: 1, last: 2 }) }, v, {
    "range is required" => { v.superseded_feed_sequences = None; },
    "range is valid" => { v.superseded_feed_sequences.as_mut().unwrap().first = 0; }
});
contract_rules!(normalized_event_rules, v1::NormalizedMarketEvent, valid_trade_event(), v, {
    "identity is required" => { v.identity = None; },
    "identity is valid" => { v.identity.as_mut().unwrap().feed_sequence = 0; },
    "feed is required" => { v.feed_key = None; },
    "feed is valid" => { v.feed_key.as_mut().unwrap().family = 0; },
    "conflated range is valid" => { v.conflation = Some(v1::FeedConflation::default()); },
    "conflation precedes the event" => { v.conflation = Some(v1::FeedConflation { superseded_feed_sequences: Some(v1::FeedSequenceRange { first: 1, last: 1 }) }); },
    "source kind is specified" => { v.source_kind = 0; },
    "source kind is known" => { v.source_kind = 999; },
    "source channel is specified if present" => { v.source_channel = Some(0); },
    "source channel is known" => { v.source_channel = Some(999); },
    "epoch is nonzero" => { v.connection_epoch = 0; },
    "source sequence range is ordered" => { v.source_sequence_first = Some(11); },
    "source timestamps have source provenance" => { v.source_timestamps[0].kind = v1::TimestampKind::Producer as i32; },
    "receive time is required" => { v.receive_timestamp = None; },
    "receive time has receive provenance" => { v.receive_timestamp.as_mut().unwrap().kind = v1::TimestampKind::Producer as i32; },
    "payload is required" => { v.payload = None; },
    "payload is valid" => { v.payload = Some(v1::NormalizedEventPayload::default()); },
    "family matches payload" => { v.feed_key.as_mut().unwrap().family = v1::EventFamily::Bbo as i32; }
});

#[test]
fn feed_round_trips_cover_every_public_family_and_parameter_variant() {
    use exi_contract::{
        public_depth_level_variants, public_kline_interval_variants, public_matrix,
        public_metric_interval_variants, public_native_full_depth,
    };
    for venue_id in 1..=8 {
        let venue = v1::ExiVenue::try_from(venue_id).unwrap();
        for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
            for support in public_matrix::supported_families(venue, market) {
                let family = support.family;
                let mut variants = Vec::new();
                match family {
                    v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot => {
                        variants.extend(
                            public_depth_level_variants(venue, market, family)
                                .iter()
                                .map(|&n| v1::FeedParameters {
                                    depth_levels: Some(n),
                                    ..Default::default()
                                }),
                        );
                        if public_native_full_depth(venue, market, family) {
                            variants.push(v1::FeedParameters {
                                depth_extent: Some(v1::DepthExtent::NativeFull as i32),
                                ..Default::default()
                            });
                        }
                    }
                    v1::EventFamily::Kline => {
                        variants.extend(
                            public_kline_interval_variants(venue, market)
                                .into_iter()
                                .map(|s| v1::FeedParameters {
                                    interval: Some(s.into()),
                                    ..Default::default()
                                }),
                        );
                    }
                    v1::EventFamily::TakerVolume
                    | v1::EventFamily::LongShortRatio
                    | v1::EventFamily::OiHistory
                    | v1::EventFamily::TopTraderRatio => {
                        variants.extend(
                            public_metric_interval_variants(venue, market, family)
                                .iter()
                                .map(|s| v1::FeedParameters {
                                    interval: Some((*s).into()),
                                    ..Default::default()
                                }),
                        );
                    }
                    _ => variants.push(v1::FeedParameters::default()),
                }
                assert!(!variants.is_empty(), "{venue:?}/{market:?}/{family:?}");
                for parameters in variants {
                    // Identity includes cadences even when a live transport does
                    // not support them. The parser canonicalizes both to ns.
                    for (aggregation, snapshot) in [
                        (None, None),
                        (Some(1), None),
                        (None, Some(1)),
                        (Some(1), Some(2)),
                    ] {
                        let duration = |n| v1::Duration {
                            duration_value: n,
                            unit: v1::TimeUnit::Nanoseconds as i32,
                        };
                        let key = feed(
                            venue,
                            market,
                            family,
                            v1::FeedParameters {
                                aggregation_cadence: aggregation.map(duration),
                                snapshot_cadence: snapshot.map(duration),
                                ..parameters.clone()
                            },
                        );
                        let id = format_feed_id(&key).unwrap();
                        assert_eq!(parse_feed_id(&id).unwrap(), key);
                        assert_eq!(format_feed_id(&parse_feed_id(&id).unwrap()).unwrap(), id);
                    }
                }
            }
        }
    }
}

#[test]
fn public_event_families_cover_every_contract_event_family() {
    use exi_contract::public_matrix::PUBLIC_EVENT_FAMILIES;
    use prost::Message as _;

    let descriptor =
        prost_types::FileDescriptorSet::decode(exi_contract::FILE_DESCRIPTOR_SET).unwrap();
    let declared = descriptor
        .file
        .iter()
        .filter(|file| file.package.as_deref() == Some("exi.v1"))
        .flat_map(|file| &file.enum_type)
        .find(|value| value.name.as_deref() == Some("EventFamily"))
        .expect("the contract descriptor declares EventFamily");
    let mut contract: Vec<i32> = declared
        .value
        .iter()
        .map(|value| value.number.expect("descriptor enum values carry a number"))
        .filter(|number| *number != 0)
        .collect();
    let mut listed: Vec<i32> = PUBLIC_EVENT_FAMILIES
        .iter()
        .map(|family| *family as i32)
        .collect();
    contract.sort_unstable();
    listed.sort_unstable();
    assert_eq!(
        listed, contract,
        "PUBLIC_EVENT_FAMILIES lists every EventFamily value once"
    );
}

#[test]
fn feed_identity_refuses_each_malformed_parameter_and_noncanonical_spelling() {
    for suffix in [
        "trade?unknown=1",
        "trade?agg_ns=0",
        "trade?agg_ns=-1",
        "trade?agg_ns=1x",
        "trade?agg_ns=18446744073709551616",
        "trade?snap_ns=0",
        "trade?snap_ns=-1",
        "trade?snap_ns=x",
        "trade?snap_ns=18446744073709551616",
        "trade?agg_ns=1&agg_ns=2",
        "trade?snap_ns=1&snap_ns=2",
        "trade?interval=1m",
        "trade?depth_levels=1",
        "depth_delta",
        "depth_delta?depth_levels=0",
        "depth_delta?depth_levels=-1",
        "depth_delta?depth_levels=x",
        "depth_delta?depth_levels=4294967296",
        "depth_delta?depth_levels=1&depth_levels=2",
        "depth_delta?depth_extent=invalid",
        "depth_delta?depth_extent=native_full&depth_extent=native_full",
        "depth_delta?depth_levels=1&depth_extent=native_full",
        "kline",
        "kline?interval=",
        "kline?interval=1m&interval=5m",
        "trade?",
        "trade?agg_ns",
        "trade?agg_ns=01",
        "trade?snap_ns=1&agg_ns=1",
        "trade?agg_ns=+1",
    ] {
        let id = format!("feed://binance/futures/BTCUSDT/{suffix}");
        assert!(parse_feed_id(&id).is_err(), "{id}");
    }
    for id in [
        "feed://unknown/spot/BTCUSDT/trade",
        "feed://binance/unknown/BTCUSDT/trade",
        "feed://binance/spot/btcusdt/trade",
        "feed://binance/spot//trade",
        "feed://binance/spot/BTCUSDT/unknown",
        "feed://binance/spot/BTCUSDT/trade/extra",
        "http://binance/spot/BTCUSDT/trade",
    ] {
        assert!(parse_feed_id(id).is_err(), "{id}");
    }
}

// common.proto specifies signed big-endian two's complement and value =
// unscaled * 10^-scale. Decode that representation independently of the encoder.
fn decimal_token(value: &v1::ExactDecimal) -> DecimalToken {
    let mut bytes = if value.unscaled[0] & 0x80 == 0 {
        [0; 16]
    } else {
        [255; 16]
    };
    bytes[16 - value.unscaled.len()..].copy_from_slice(&value.unscaled);
    DecimalToken {
        unscaled: i128::from_be_bytes(bytes),
        scale: value.scale,
    }
}

fn decimal_text(value: &v1::ExactDecimal) -> String {
    let token = decimal_token(value);
    if token.scale < 0 {
        format!("{}e{}", token.unscaled, -token.scale)
    } else {
        format_fixed_decimal(token.unscaled, token.scale.try_into().unwrap())
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 512, failure_persistence: None, ..ProptestConfig::default() })]

    #[test]
    fn generated_decimal_wire_and_token_round_trips(unscaled in any::<i128>(), scale in -1_i32..=16) {
        let token = DecimalToken { unscaled, scale };
        let wire = encode_exact_decimal(token).unwrap();
        prop_assert_eq!(wire.validate_contract(), Ok(()));
        prop_assert_eq!(decimal_token(&wire), token);
        prop_assert_eq!(encode_exact_decimal(decimal_token(&wire)).unwrap(), wire.clone());
    }

    #[test]
    fn generated_decimal_text_round_trips(unscaled in (i128::MIN + 1)..=i128::MAX, scale in -1_i32..=16) {
        let text = if scale < 0 {
            format!("{unscaled}e{}", -scale)
        } else {
            format_fixed_decimal(unscaled, scale.try_into().unwrap())
        };
        let wire = parse_exact_decimal_token(text.as_bytes()).unwrap();
        prop_assert_eq!(decimal_text(&wire), text);
    }
}

#[test]
fn decimal_boundaries_cover_every_scale_and_signed_byte_width() {
    for scale in -1..=16 {
        for unscaled in [i128::MIN + 1, -1, 0, 1, i128::MAX - 1, i128::MAX] {
            let token = DecimalToken { unscaled, scale };
            let wire = encode_exact_decimal(token).unwrap();
            assert_eq!(decimal_token(&wire), token);
            assert_eq!(
                parse_exact_decimal_token(decimal_text(&wire).as_bytes()).unwrap(),
                wire
            );
        }
        for bits in 1..127 {
            for unscaled in [-(1_i128 << bits), (1_i128 << bits) - 1] {
                let wire = encode_exact_decimal(DecimalToken { unscaled, scale }).unwrap();
                assert_eq!(decimal_token(&wire).unscaled, unscaled);
                wire.validate_contract().unwrap();
            }
        }
    }
    for text in [
        "170141183460469231731687303715884105728",
        "-170141183460469231731687303715884105729",
        "1e2147483648",
        "1e-2147483649",
        "",
        "+1",
        "1.",
        ".1",
        "NaN",
        "Infinity",
        "1 0",
    ] {
        assert!(
            parse_exact_decimal_token(text.as_bytes()).is_err(),
            "{text}"
        );
    }
    for invalid in [
        v1::ExactDecimal {
            unscaled: vec![],
            scale: 0,
        },
        v1::ExactDecimal {
            unscaled: vec![1; 17],
            scale: 0,
        },
        v1::ExactDecimal {
            unscaled: vec![1],
            scale: -2,
        },
        v1::ExactDecimal {
            unscaled: vec![1],
            scale: 17,
        },
        v1::ExactDecimal {
            unscaled: vec![0, 0],
            scale: 0,
        },
        v1::ExactDecimal {
            unscaled: vec![255, 255],
            scale: 0,
        },
    ] {
        assert!(invalid.validate_contract().is_err(), "{invalid:?}");
    }
}

#[test]
fn minimum_signed_wire_value_round_trips_through_decimal_token_at_every_scale() {
    for scale in -1..=16 {
        let token = DecimalToken {
            unscaled: i128::MIN,
            scale,
        };
        let wire = encode_exact_decimal(token).unwrap();
        wire.validate_contract().unwrap();
        assert_eq!(decimal_token(&wire), token);
        assert_eq!(encode_exact_decimal(decimal_token(&wire)).unwrap(), wire);
    }
}

#[test]
fn feed_cadences_normalize_units_and_refuse_only_unrepresentable_nanoseconds() {
    for (unit, value) in [
        (v1::TimeUnit::Seconds, 1),
        (v1::TimeUnit::Milliseconds, 1000),
        (v1::TimeUnit::Microseconds, 1000000),
        (v1::TimeUnit::Nanoseconds, 1000000000),
    ] {
        let key = feed(
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            v1::EventFamily::Trade,
            v1::FeedParameters {
                aggregation_cadence: Some(v1::Duration {
                    duration_value: value,
                    unit: unit as i32,
                }),
                ..Default::default()
            },
        );
        let text = format_feed_id(&key).unwrap();
        assert_eq!(
            text,
            "feed://binance/futures/BTCUSDT/trade?agg_ns=1000000000"
        );
        let decoded = parse_feed_id(&text).unwrap();
        assert_eq!(
            decoded.parameters.unwrap().aggregation_cadence.unwrap(),
            v1::Duration {
                duration_value: 1000000000,
                unit: v1::TimeUnit::Nanoseconds as i32
            }
        );
    }
    let mut key = trade_feed();
    key.parameters.as_mut().unwrap().snapshot_cadence = Some(v1::Duration {
        duration_value: u64::MAX,
        unit: v1::TimeUnit::Nanoseconds as i32,
    });
    assert_eq!(parse_feed_id(&format_feed_id(&key).unwrap()).unwrap(), key);
    key.parameters
        .as_mut()
        .unwrap()
        .snapshot_cadence
        .as_mut()
        .unwrap()
        .unit = v1::TimeUnit::Seconds as i32;
    assert!(format_feed_id(&key).is_err());
}

#[test]
fn minimum_signed_decimal_text_round_trips_at_every_scale() {
    for scale in -1..=16 {
        let wire = encode_exact_decimal(DecimalToken {
            unscaled: i128::MIN,
            scale,
        })
        .unwrap();
        assert_eq!(
            parse_exact_decimal_token(decimal_text(&wire).as_bytes()).unwrap(),
            wire
        );
    }
}

#[test]
fn decimal_half_even_at_each_discarded_position_after_unit_conversion() {
    // Half-even is selected at financial scale 16, after unit conversion.
    // Move the source tie through every position, both signs and both parities.
    for source_scale in 0..=28 {
        for (sign, signed) in [("", 1_i128), ("-", -1)] {
            for (digits, rounded) in [
                (124, 12),
                (125, 12),
                (126, 13),
                (134, 13),
                (135, 14),
                (136, 14),
                (995, 100),
            ] {
                let text = format!("{sign}{digits}e-{source_scale}");
                let value =
                    parse_scaled_exact_decimal_token(text.as_bytes(), source_scale - 17).unwrap();
                assert_eq!(
                    decimal_token(&value),
                    DecimalToken {
                        unscaled: signed * rounded,
                        scale: 16
                    },
                    "{text}"
                );
            }
        }
    }
}

#[test]
fn decimal_power_of_ten_factors_preserve_sign_and_value_in_both_directions() {
    for power in -16_i32..=16 {
        for value in [-123_i128, 0, 123] {
            let wire =
                parse_scaled_exact_decimal_token(value.to_string().as_bytes(), power).unwrap();
            let token = decimal_token(&wire);
            let expected = if power <= 0 {
                DecimalToken {
                    unscaled: value,
                    scale: -power,
                }
            } else if power == 1 {
                DecimalToken {
                    unscaled: value,
                    scale: -1,
                }
            } else {
                DecimalToken {
                    unscaled: value * 10_i128.pow(power as u32),
                    scale: 0,
                }
            };
            assert_eq!(token, expected);
        }
    }
}

#[test]
fn public_feed_admission_uses_the_matrix_and_transport_declarations() {
    let trade = feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::Trade,
        v1::FeedParameters::default(),
    );
    let trade_admission =
        validate_public_feed_parameters(&trade).expect("Binance trade is declared");
    assert!(trade_admission.support().websocket);
    assert_eq!(trade_admission.venue_symbol(), "BTCUSDT");

    let gate_snapshot = feed(
        v1::ExiVenue::Gateio,
        v1::MarketType::Spot,
        v1::EventFamily::DepthSnapshot,
        v1::FeedParameters {
            depth_levels: Some(100),
            ..Default::default()
        },
    );
    let gate_admission = validate_public_feed_parameters(&gate_snapshot)
        .expect("Gate's documented REST seed is admitted");
    assert_eq!(
        gate_admission.transport_parameters().depth_acquisition(),
        Some(DepthAcquisition::RestSeed)
    );

    let mexc_bbo = feed(
        v1::ExiVenue::Mexc,
        v1::MarketType::Futures,
        v1::EventFamily::Bbo,
        v1::FeedParameters::default(),
    );
    assert!(
        validate_public_feed_parameters(&mexc_bbo).is_err(),
        "MEXC futures has no documented BBO source"
    );

    let mut unsupported_interval = trade;
    unsupported_interval.family = v1::EventFamily::Kline as i32;
    unsupported_interval.parameters = Some(v1::FeedParameters {
        interval: Some("2m".to_owned()),
        ..Default::default()
    });
    assert!(
        validate_public_feed_parameters(&unsupported_interval).is_err(),
        "an undocumented venue interval is refused"
    );
}

fn valid_trade_event() -> v1::NormalizedMarketEvent {
    let feed_key = feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::Trade,
        v1::FeedParameters::default(),
    );
    v1::NormalizedMarketEvent {
        identity: Some(v1::EventIdentity {
            producer: Some(v1::ProducerIdentity {
                instance_id: "producer-a".to_owned(),
            }),
            feed_sequence: 1,
        }),
        feed_key: Some(feed_key),
        conflation: None,
        source_kind: v1::SourceKind::Websocket as i32,
        source_channel: Some(v1::SourceChannel::Trade as i32),
        connection_epoch: 1,
        source_sequence_first: Some(10),
        source_sequence_last: Some(10),
        source_sequence_previous: None,
        source_timestamps: vec![timestamp(1000, v1::TimestampKind::SourceEvent)],
        receive_timestamp: Some(timestamp(1001, v1::TimestampKind::Receive)),
        payload: Some(v1::NormalizedEventPayload {
            payload: Some(v1::normalized_event_payload::Payload::Trade(
                v1::TradePayload {
                    price: Some(decimal("100")),
                    quantity: Some(decimal("2")),
                    side: v1::MarketSide::Buy as i32,
                    trade_id: Some("trade-1".to_owned()),
                },
            )),
        }),
    }
}

fn price_trigger() -> v1::PriceTrigger {
    v1::PriceTrigger {
        reference: v1::TriggerReference::Mark as i32,
        comparator: v1::TriggerComparator::AtOrAbove as i32,
        price: Some(decimal("100")),
    }
}
fn trailing_trigger() -> v1::TrailingTrigger {
    v1::TrailingTrigger {
        reference: v1::TriggerReference::Last as i32,
        activation_price: Some(decimal("100")),
        offset: Some(v1::trailing_trigger::Offset::Fraction(decimal("0.01"))),
    }
}
fn order_size() -> v1::OrderSize {
    v1::OrderSize {
        size: Some(v1::order_size::Size::BaseQuantity(decimal("1"))),
    }
}
fn mutation() -> v1::MutationIdentity {
    v1::MutationIdentity {
        namespace: Some("alpha".into()),
        command_id: "command".into(),
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account()),
            namespace: "alpha".into(),
        })),
    }
}
fn place_order() -> v1::PlaceOrderRequest {
    v1::PlaceOrderRequest {
        mutation: Some(mutation()),
        account_scope: Some(scope()),
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot)),
        side: v1::OrderSide::Buy as i32,
        order_type: v1::OrderType::Limit as i32,
        size: Some(order_size()),
        price: Some(decimal("100")),
        execution_constraint: Some(v1::OrderExecutionConstraint::Gtc as i32),
        position_side: v1::PositionSide::OneWay as i32,
        margin_side_effect: v1::MarginSideEffect::None as i32,
        client_order_id: "bn_a2_BTCUSDT_t0123456789abcdef".into(),
        ..Default::default()
    }
}
fn conditional_leg(id: &str) -> v1::ConditionalOrderLeg {
    v1::ConditionalOrderLeg {
        client_item_id: id.into(),
        order: Some(place_order()),
        trigger: None,
    }
}
fn conditional_selector() -> v1::ConditionalOrderSelector {
    v1::ConditionalOrderSelector {
        account_scope: Some(scope()),
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot)),
        id: Some(v1::conditional_order_selector::Id::NativeConditionalId(
            "native-1".into(),
        )),
        kind: None,
    }
}
contract_rules!(price_trigger_rules, v1::PriceTrigger, price_trigger(), v, {
    "reference is specified" => { v.reference = 0; },
    "reference is known" => { v.reference = 999; },
    "comparator is specified" => { v.comparator = 0; },
    "comparator is known" => { v.comparator = 999; },
    "price is required" => { v.price = None; },
    "price is canonical" => { v.price = Some(v1::ExactDecimal::default()); },
    "price is positive, not zero" => { v.price = Some(decimal("0")); },
    "price is positive, not negative" => { v.price = Some(decimal("-1")); }
});
contract_rules!(trailing_trigger_rules, v1::TrailingTrigger, trailing_trigger(), v, {
    "reference is specified" => { v.reference = 0; },
    "reference is known" => { v.reference = 999; },
    "activation is positive" => { v.activation_price = Some(decimal("0")); },
    "activation is canonical" => { v.activation_price = Some(v1::ExactDecimal::default()); },
    "offset is required" => { v.offset = None; },
    "fraction is positive" => { v.offset = Some(v1::trailing_trigger::Offset::Fraction(decimal("-1"))); },
    "distance is positive" => { v.offset = Some(v1::trailing_trigger::Offset::AbsoluteDistance(decimal("0"))); }
});
contract_rules!(order_size_rules, v1::OrderSize, order_size(), v, {
    "size form is required" => { v.size = None; },
    "base size is positive" => { v.size = Some(v1::order_size::Size::BaseQuantity(decimal("0"))); },
    "quote size is positive" => { v.size = Some(v1::order_size::Size::QuoteQuantity(decimal("-1"))); },
    "size is canonical" => { v.size = Some(v1::order_size::Size::BaseQuantity(v1::ExactDecimal::default())); }
});
contract_rules!(conditional_leg_rules, v1::ConditionalOrderLeg, conditional_leg("one"), v, {
    "item id is nonempty" => { v.client_item_id.clear(); },
    "item id is trimmed" => { v.client_item_id.push(' '); },
    "order is required" => { v.order = None; },
    "order is validated" => { v.order.as_mut().unwrap().price = None; },
    "price trigger is validated" => { v.trigger = Some(v1::conditional_order_leg::Trigger::PriceTrigger(v1::PriceTrigger::default())); },
    "trailing trigger is validated" => { v.trigger = Some(v1::conditional_order_leg::Trigger::TrailingTrigger(v1::TrailingTrigger::default())); }
});
// Each probe is a valid value with one union cleared. The conditional-order
// family holds the declared union and its neighbours that refuse absence.
// A union with no probe here is not checked against the declaration.
#[test]
fn optional_oneof_declaration_matches_probed_validation() {
    let probes: Vec<(
        &str,
        &str,
        Result<(), exi_contract::ContractValidationError>,
    )> = vec![
        (
            "ConditionalOrderLeg",
            "trigger",
            v1::ConditionalOrderLeg {
                trigger: None,
                ..conditional_leg("one")
            }
            .validate_contract(),
        ),
        (
            "TrailingTrigger",
            "offset",
            v1::TrailingTrigger {
                offset: None,
                ..trailing_trigger()
            }
            .validate_contract(),
        ),
        (
            "OrderSize",
            "size",
            v1::OrderSize { size: None }.validate_contract(),
        ),
        (
            "ConditionalOrderSpecification",
            "form",
            v1::ConditionalOrderSpecification {
                form: None,
                triggered_legs: vec![conditional_leg("one")],
            }
            .validate_contract(),
        ),
        (
            "ConditionalOrderSelector",
            "id",
            v1::ConditionalOrderSelector {
                id: None,
                ..conditional_selector()
            }
            .validate_contract(),
        ),
    ];
    let rows: Vec<(String, String)> = serde_json::from_str(include_str!("../optional-oneofs.json"))
        .expect("declaration lists message and oneof pairs");
    for (message, oneof) in &rows {
        assert!(
            probes.iter().any(|(m, o, _)| m == message && o == oneof),
            "{message}.{oneof} is declared but has no probe"
        );
    }
    for (message, oneof, result) in &probes {
        let declared = rows.iter().any(|(m, o)| m == message && o == oneof);
        assert_eq!(
            result.is_ok(),
            declared,
            "{message}.{oneof}: validation admits it unset = {}, declared = {declared}",
            result.is_ok()
        );
    }
}
contract_rules!(linked_order_rules, v1::LinkedOrderGroup, v1::LinkedOrderGroup {
    kind: v1::LinkedOrderKind::Oco as i32, legs: vec![conditional_leg("one"), conditional_leg("two")] }, v, {
    "kind is specified" => { v.kind = 0; },
    "kind is known" => { v.kind = 999; },
    "OCO needs two legs" => { v.legs.pop(); },
    "OTOCO needs three legs" => { v.kind = v1::LinkedOrderKind::Otoco as i32; },
    "legs are validated" => { v.legs[0].order = None; },
    "leg ids are unique" => { v.legs[1].client_item_id = "one".into(); }
});
contract_rules!(conditional_specification_rules, v1::ConditionalOrderSpecification,
    v1::ConditionalOrderSpecification { form: Some(v1::conditional_order_specification::Form::PriceTrigger(price_trigger())),
        triggered_legs: vec![conditional_leg("one")] }, v, {
    "form is required" => { v.form = None; },
    "price trigger is validated" => { v.form = Some(v1::conditional_order_specification::Form::PriceTrigger(v1::PriceTrigger::default())); },
    "trailing trigger is validated" => { v.form = Some(v1::conditional_order_specification::Form::TrailingTrigger(v1::TrailingTrigger::default())); },
    "triggered form needs legs" => { v.triggered_legs.clear(); },
    "at most 1000 native legs" => { v.triggered_legs = (0..1001).map(|n| conditional_leg(&n.to_string())).collect(); },
    "leg ids are unique" => { v.triggered_legs.push(v.triggered_legs[0].clone()); },
    "linked form has no triggered legs" => { v.form = Some(v1::conditional_order_specification::Form::Linked(v1::LinkedOrderGroup {
        kind: v1::LinkedOrderKind::Oco as i32, legs: vec![conditional_leg("a"), conditional_leg("b")] })); }
});
contract_rules!(conditional_selector_rules, v1::ConditionalOrderSelector, conditional_selector(), v, {
    "scope is required" => { v.account_scope = None; },
    "scope is validated" => { v.account_scope.as_mut().unwrap().wallet = 0; },
    "instrument is required" => { v.instrument = None; },
    "instrument account venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); },
    "selector kind is specified if present" => { v.kind = Some(0); },
    "selector kind is known" => { v.kind = Some(999); },
    "id is required" => { v.id = None; },
    "native id is nonempty" => { v.id = Some(v1::conditional_order_selector::Id::NativeConditionalId(String::new())); },
    "client id is trimmed" => { v.id = Some(v1::conditional_order_selector::Id::ClientConditionalId(" a".into())); }
});
contract_rules!(conditional_edit_rules, v1::ConditionalOrderEdit, v1::ConditionalOrderEdit { price: Some(decimal("100")), ..Default::default() }, v, {
    "an edit changes at least one field" => { v.price = None; },
    "only one trigger form" => { v.price_trigger = Some(price_trigger()); v.trailing_trigger = Some(trailing_trigger()); },
    "price trigger is validated" => { v.price_trigger = Some(v1::PriceTrigger::default()); },
    "trailing trigger is validated" => { v.trailing_trigger = Some(v1::TrailingTrigger::default()); },
    "price is positive" => { v.price = Some(decimal("0")); },
    "size is validated" => { v.size = Some(v1::OrderSize::default()); }
});

#[test]
fn every_conditional_trigger_edit_and_linked_form_combination() {
    for reference in [
        v1::TriggerReference::Last,
        v1::TriggerReference::Mark,
        v1::TriggerReference::Index,
    ] {
        for comparator in [
            v1::TriggerComparator::AtOrAbove,
            v1::TriggerComparator::AtOrBelow,
        ] {
            let price = v1::PriceTrigger {
                reference: reference as i32,
                comparator: comparator as i32,
                ..price_trigger()
            };
            price.validate_contract().unwrap();
            for activation in [None, Some(decimal("90"))] {
                for offset in [
                    v1::trailing_trigger::Offset::AbsoluteDistance(decimal("2")),
                    v1::trailing_trigger::Offset::Fraction(decimal("0.01")),
                ] {
                    let trailing = v1::TrailingTrigger {
                        reference: reference as i32,
                        activation_price: activation.clone(),
                        offset: Some(offset),
                    };
                    trailing.validate_contract().unwrap();
                    for mask in 0..16 {
                        let edit = v1::ConditionalOrderEdit {
                            price_trigger: (mask & 1 != 0).then_some(price.clone()),
                            trailing_trigger: (mask & 2 != 0).then_some(trailing.clone()),
                            price: (mask & 4 != 0).then(|| decimal("100")),
                            size: (mask & 8 != 0).then(order_size),
                        };
                        assert_eq!(
                            edit.validate_contract().is_ok(),
                            mask != 0 && mask & 3 != 3,
                            "{reference:?}/{comparator:?}/{mask}"
                        );
                    }
                }
            }
        }
    }
    for (kind, count) in [
        (v1::LinkedOrderKind::Oco, 2),
        (v1::LinkedOrderKind::Oto, 2),
        (v1::LinkedOrderKind::Otoco, 3),
    ] {
        for length in [count - 1, count, count + 1] {
            let group = v1::LinkedOrderGroup {
                kind: kind as i32,
                legs: (0..length)
                    .map(|i| conditional_leg(&i.to_string()))
                    .collect(),
            };
            assert_eq!(group.validate_contract().is_ok(), length == count);
        }
    }
}

fn book_snapshot() -> v1::BookSnapshot {
    v1::BookSnapshot {
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot)),
        state: v1::BookState::Current as i32,
        bid_levels: vec![v1::DepthLevel {
            price: Some(decimal("99")),
            quantity: Some(decimal("1")),
            source_sequence: None,
        }],
        ask_levels: vec![v1::DepthLevel {
            price: Some(decimal("101")),
            quantity: Some(decimal("2")),
            source_sequence: None,
        }],
        source_received_at: Some(timestamp(1, v1::TimestampKind::Receive)),
        observed_at: Some(timestamp(2, v1::TimestampKind::Producer)),
        coverage: Some(v1::BookCoverage {
            bids_complete: true,
            asks_complete: true,
            ..Default::default()
        }),
        ..Default::default()
    }
}
contract_rules!(book_subscription_rules, v1::BookSubscriptionRequest, v1::BookSubscriptionRequest {
    instrument: book_snapshot().instrument, depth: Some(v1::book_subscription_request::Depth::LevelsPerSide(1)),
    minimum_publish_interval: Some(duration()), demand_class: v1::DemandClass::Ordinary as i32 }, v, {
    "instrument is required" => { v.instrument = None; },
    "instrument is valid" => { v.instrument.as_mut().unwrap().venue = 0; },
    "depth selection is required" => { v.depth = None; },
    "finite depth is positive" => { v.depth = Some(v1::book_subscription_request::Depth::LevelsPerSide(0)); },
    "publish interval is required" => { v.minimum_publish_interval = None; },
    "publish interval is positive" => { v.minimum_publish_interval.as_mut().unwrap().duration_value = 0; },
    "publish interval is representable in ns" => { v.minimum_publish_interval.as_mut().unwrap().duration_value = u64::MAX; },
    "demand class is specified" => { v.demand_class = 0; },
    "demand class is known" => { v.demand_class = 999; }
});
contract_rules!(book_coverage_rules, v1::BookCoverage, book_snapshot().coverage.unwrap(), v, {
    "complete bids have no floor" => { v.bid_floor = Some(decimal("1")); },
    "incomplete bids have a floor" => { v.bids_complete = false; },
    "complete asks have no ceiling" => { v.ask_ceiling = Some(decimal("1")); },
    "incomplete asks have a ceiling" => { v.asks_complete = false; },
    "bid floor is positive" => { v.bids_complete = false; v.bid_floor = Some(decimal("0")); },
    "ask ceiling is positive" => { v.asks_complete = false; v.ask_ceiling = Some(decimal("-1")); }
});
contract_rules!(book_snapshot_rules, v1::BookSnapshot, book_snapshot(), v, {
    "instrument is required" => { v.instrument = None; },
    "state is specified" => { v.state = 0; },
    "state is known" => { v.state = 999; },
    "starting has no proved snapshot" => { v.state = v1::BookState::Starting as i32; },
    "current has no problem" => { v.problem = Some(problem()); },
    "stale has a problem" => { v.state = v1::BookState::Stale as i32; },
    "bid price is required" => { v.bid_levels[0].price = None; },
    "ask quantity is required" => { v.ask_levels[0].quantity = None; },
    "prices are positive" => { v.bid_levels[0].price = Some(decimal("0")); },
    "quantities are positive" => { v.ask_levels[0].quantity = Some(decimal("-1")); },
    "venue timestamps have source provenance" => { v.venue_timestamps.push(timestamp(0, v1::TimestampKind::Producer)); },
    "receive timestamp is required" => { v.source_received_at = None; },
    "receive timestamp has receive provenance" => { v.source_received_at.as_mut().unwrap().kind = v1::TimestampKind::Producer as i32; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; },
    "coverage is required" => { v.coverage = None; },
    "coverage is valid" => { v.coverage.as_mut().unwrap().bids_complete = false; },
    "stale problem is valid" => { v.state = v1::BookState::Stale as i32; v.problem = Some(v1::Problem::default()); }
});

// Rule: a snapshot's header is validated apart from its levels, so a producer
// that builds levels from an exact-decimal book checks what it assembled
// without walking the levels again.
// Module/interface: `v1::BookSnapshot::validate_contract_header`.
#[test]
fn book_snapshot_header_check_covers_every_field_but_levels() {
    let valid = book_snapshot();
    valid.validate_contract().expect("full check passes");
    valid
        .validate_contract_header()
        .expect("header check passes");
    let mut level_defect = valid.clone();
    level_defect.bid_levels[0].price = Some(decimal("0"));
    assert!(
        level_defect.validate_contract().is_err(),
        "a level defect fails the full check"
    );
    level_defect
        .validate_contract_header()
        .expect("a level defect passes the header check");
    let mut header_defect = valid;
    header_defect.observed_at = None;
    assert!(
        header_defect.validate_contract().is_err(),
        "a header defect fails the full check"
    );
    assert!(
        header_defect.validate_contract_header().is_err(),
        "a header defect fails the header check"
    );
}
contract_rules!(book_unavailable_rules, v1::BookUnavailable, v1::BookUnavailable {
    instrument: book_snapshot().instrument, problem: Some(problem()), observed_at: Some(timestamp(1, v1::TimestampKind::Producer)) }, v, {
    "instrument is required" => { v.instrument = None; },
    "problem is required" => { v.problem = None; },
    "problem is validated" => { v.problem.as_mut().unwrap().error_id = 0; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; }
});
contract_rules!(book_item_rules, v1::BookStreamItem, v1::BookStreamItem { item: Some(v1::book_stream_item::Item::Snapshot(book_snapshot())) }, v, {
    "item is required" => { v.item = None; },
    "snapshot is validated" => { v.item = Some(v1::book_stream_item::Item::Snapshot(v1::BookSnapshot::default())); },
    "unavailable is validated" => { v.item = Some(v1::book_stream_item::Item::Unavailable(v1::BookUnavailable::default())); }
});
#[test]
fn empty_book_stale_snapshot_and_full_depth_have_distinct_valid_meanings() {
    // book.proto permits a venue-proved empty side. FullBookDepth and
    // IdentityRequest carry no fields and have no refusal rule to exercise.
    v1::FullBookDepth {}.validate_contract().unwrap();
    v1::IdentityRequest {}.validate_contract().unwrap();
    for (bid_empty, ask_empty) in [(true, false), (false, true), (true, true)] {
        let mut book = book_snapshot();
        if bid_empty {
            book.bid_levels.clear();
        }
        if ask_empty {
            book.ask_levels.clear();
        }
        book.validate_contract().unwrap();
        book.state = v1::BookState::Stale as i32;
        book.problem = Some(problem());
        book.validate_contract().unwrap();
    }
}

fn source_time(ms: i64) -> Option<v1::Timestamp> {
    Some(timestamp(ms, v1::TimestampKind::SourceEvent))
}
fn history_identity() -> v1::HistoricalRecordIdentity {
    v1::HistoricalRecordIdentity {
        native_id: "row-1".into(),
        source_time: source_time(0),
        native_sequence: None,
    }
}
fn history_quantity() -> v1::HistoricalQuantity {
    v1::HistoricalQuantity {
        value: Some(decimal("1")),
        unit: v1::HistoricalValueUnit::BaseAsset as i32,
        asset: Some("BTC".into()),
    }
}
fn history_index() -> v1::IndexIdentity {
    v1::IndexIdentity {
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Futures as i32,
        native_index_symbol: "BTCUSDT".into(),
        quote_asset: "USDT".into(),
    }
}
fn history_group() -> v1::ContractGroupIdentity {
    v1::ContractGroupIdentity {
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Futures as i32,
        native_pair: "BTCUSDT".into(),
        settlement_asset: "USDT".into(),
        contract_period: v1::ContractPeriod::Perpetual as i32,
    }
}
fn history_scope() -> v1::HistoricalStatisticsScope {
    v1::HistoricalStatisticsScope {
        scope: Some(v1::historical_statistics_scope::Scope::Instrument(
            instrument(v1::ExiVenue::Binance, v1::MarketType::Futures),
        )),
    }
}
fn continuation() -> v1::HistoricalPageContinuation {
    v1::HistoricalPageContinuation {
        start_time: source_time(0),
        end_time_exclusive: source_time(120000),
        query_fingerprint_sha256: vec![0; 32],
        boundary_rows: vec![],
        native_cursor: vec![],
    }
}
contract_rules!(history_record_identity_rules, v1::HistoricalRecordIdentity, history_identity(), v, {
    "one native identity component is required" => { v.native_id.clear(); v.source_time = None; },
    "id is trimmed" => { v.native_id.push(' '); },
    "sequence is nonempty" => { v.native_sequence = Some(String::new()); },
    "sequence is trimmed" => { v.native_sequence = Some(" 1".into()); },
    "source time has source-event provenance" => { v.source_time.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; }
});
contract_rules!(history_quantity_rules, v1::HistoricalQuantity, history_quantity(), v, {
    "value is required" => { v.value = None; },
    "value is canonical" => { v.value = Some(v1::ExactDecimal::default()); },
    "unit is specified" => { v.unit = 0; },
    "unit is known" => { v.unit = 999; },
    "base unit names asset" => { v.asset = None; },
    "asset is nonempty" => { v.asset = Some(String::new()); },
    "asset has no control characters" => { v.asset = Some("B\u{0}TC".into()); },
    "asset is trimmed" => { v.asset = Some("BTC ".into()); }
});
contract_rules!(history_index_rules, v1::IndexIdentity, history_index(), v, {
    "venue is known" => { v.venue = 999; },
    "market is known" => { v.market_type = 999; },
    "native symbol is nonempty" => { v.native_index_symbol.clear(); },
    "native symbol is trimmed" => { v.native_index_symbol.push(' '); },
    "quote is nonempty" => { v.quote_asset.clear(); },
    "quote has no control characters" => { v.quote_asset = "US\u{0}DT".into(); }
});
contract_rules!(history_currency_rules, v1::CurrencyStatisticsIdentity,
    v1::CurrencyStatisticsIdentity { venue: 1, market_type: 2, currency: "BTC".into() }, v, {
    "venue is known" => { v.venue = 999; },
    "market is known" => { v.market_type = 999; },
    "currency is nonempty" => { v.currency.clear(); },
    "currency is trimmed" => { v.currency.push(' '); },
    "currency contains no control characters" => { v.currency = "B\u{0}TC".into(); }
});
contract_rules!(history_group_rules, v1::ContractGroupIdentity, history_group(), v, {
    "venue is known" => { v.venue = 999; },
    "market is futures" => { v.market_type = v1::MarketType::Spot as i32; },
    "period is specified" => { v.contract_period = 0; },
    "period is known" => { v.contract_period = 999; },
    "pair is nonempty" => { v.native_pair.clear(); },
    "pair is trimmed" => { v.native_pair.push(' '); },
    "settlement asset is nonempty" => { v.settlement_asset.clear(); },
    "settlement asset has no controls" => { v.settlement_asset = "US\u{0}DT".into(); }
});
contract_rules!(history_statistics_scope_rules, v1::HistoricalStatisticsScope, history_scope(), v, {
    "scope is required" => { v.scope = None; },
    "instrument is validated" => { v.scope = Some(v1::historical_statistics_scope::Scope::Instrument(v1::InstrumentIdentity::default())); },
    "currency is validated" => { v.scope = Some(v1::historical_statistics_scope::Scope::Currency(v1::CurrencyStatisticsIdentity::default())); },
    "group is validated" => { v.scope = Some(v1::historical_statistics_scope::Scope::ContractGroup(v1::ContractGroupIdentity::default())); }
});
contract_rules!(history_continuation_rules, v1::HistoricalPageContinuation, continuation(), v, {
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_exclusive = None; },
    "start has source-event provenance" => { v.start_time.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; },
    "end has source-event provenance" => { v.end_time_exclusive.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; },
    "window is nonempty" => { v.end_time_exclusive = v.start_time; },
    "query identity has 32 bytes" => { v.query_fingerprint_sha256.pop(); },
    "boundary rows are bounded by native page size" => { v.boundary_rows = vec![history_identity(); 1001]; },
    "boundary identities are validated" => { v.boundary_rows.push(v1::HistoricalRecordIdentity::default()); },
    "boundary identities are unique" => { v.boundary_rows = vec![history_identity(), history_identity()]; }
});

// The additive history request messages share these proto rules. The concrete
// invocations below also name the scope and operation-specific fields.
macro_rules! history_request_rules {
    ($name:ident, $ty:ident, $scope_field:ident, $scope:expr, {$($field:ident: $value:expr),* $(,)?}) => {
        contract_rules!($name, v1::$ty, v1::$ty {
            $scope_field: Some($scope), start_time: source_time(0), end_time_exclusive: source_time(120000),
            page_size: 2, demand_class: v1::DemandClass::Ordinary as i32,
            $($field: $value,)* ..Default::default()
        }, v, {
            "scope is required" => { v.$scope_field = None; },
            "start is required" => { v.start_time = None; },
            "end is required" => { v.end_time_exclusive = None; },
            "start has source-event provenance" => { v.start_time.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; },
            "end has source-event provenance" => { v.end_time_exclusive.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; },
            "window is nonempty" => { v.end_time_exclusive = v.start_time.clone(); },
            "window is ordered" => { v.start_time = source_time(120001); },
            "page size is positive" => { v.page_size = 0; },
            "page size obeys the documented 1000-row wire maximum" => { v.page_size = 1001; },
            "demand is specified" => { v.demand_class = 0; },
            "demand is known" => { v.demand_class = 999; },
            "credential account is valid" => { v.credential_account = Some(v1::AccountIdentity::default()); },
            "credential account has the query venue" => { v.credential_account = Some(v1::AccountIdentity { venue: 2, ..account() }); },
            "continuation is valid" => { v.continuation = Some(v1::HistoricalPageContinuation::default()); },
            "continuation binds the original query" => { v.continuation = Some(continuation()); },
            "continuation cannot widen start" => { v.continuation = Some(v1::HistoricalPageContinuation {
                start_time: source_time(-1), query_fingerprint_sha256: v.query_fingerprint(), ..continuation() }); },
            "continuation cannot widen end" => { v.continuation = Some(v1::HistoricalPageContinuation {
                end_time_exclusive: source_time(120001), query_fingerprint_sha256: v.query_fingerprint(), ..continuation() }); }
        });
    };
}
history_request_rules!(historical_trade_request_rules, HistoricalTradeRequest, instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures), { kind: v1::HistoricalTradeKind::Individual as i32 });
history_request_rules!(
    historical_bbo_request_rules,
    HistoricalBboRequest,
    instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures),
    {}
);
history_request_rules!(
    historical_mark_request_rules,
    HistoricalMarkPriceRequest,
    instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures),
    {}
);
history_request_rules!(
    historical_index_request_rules,
    HistoricalIndexPriceRequest,
    index,
    history_index(),
    {}
);
history_request_rules!(historical_index_kline_request_rules, HistoricalIndexPriceKlineRequest, index, history_index(), { interval: "1m".into() });
history_request_rules!(historical_oi_request_rules, HistoricalOpenInterestRequest, scope, history_scope(), { interval: "5m".into() });
history_request_rules!(historical_long_short_request_rules, HistoricalLongShortRatioRequest, scope, history_scope(),
    { interval: "5m".into(), kind: v1::HistoricalRatioKind::Accounts as i32 });
history_request_rules!(historical_top_trader_request_rules, HistoricalTopTraderRatioRequest, scope, history_scope(),
    { interval: "5m".into(), kind: v1::HistoricalRatioKind::Accounts as i32 });
history_request_rules!(historical_taker_request_rules, HistoricalTakerVolumeRequest, scope, history_scope(), { interval: "5m".into() });
history_request_rules!(historical_liquidation_request_rules, HistoricalLiquidationRequest, instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures), { kind: v1::HistoricalLiquidationKind::Order as i32 });
history_request_rules!(historical_rate_request_rules, HistoricalRateKlineRequest, instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures), { interval: "1m".into(), kind: v1::HistoricalRateKind::PremiumIndex as i32 });
history_request_rules!(historical_continuous_request_rules, HistoricalContinuousKlineRequest, contract_group, history_group(), { interval: "1m".into() });

#[test]
fn history_continuation_requires_cursor_or_window_progress_and_keeps_same_time_identities() {
    let original = continuation();
    assert!(!original
        .advances(
            None,
            original.start_time.as_ref(),
            original.end_time_exclusive.as_ref()
        )
        .unwrap());
    let mut next = original.clone();
    next.native_cursor = "next".into();
    assert!(next.advances(Some(&original), None, None).unwrap());
    assert!(!next.advances(Some(&next), None, None).unwrap());
    next = original.clone();
    next.start_time = source_time(1);
    assert!(next.advances(Some(&original), None, None).unwrap());
    next = original.clone();
    next.end_time_exclusive = source_time(119999);
    assert!(next.advances(Some(&original), None, None).unwrap());
    next = original.clone();
    next.start_time = source_time(-1);
    assert!(!next.advances(Some(&original), None, None).unwrap());
    next = original.clone();
    next.boundary_rows.push(history_identity());
    assert!(!next.advances(Some(&original), None, None).unwrap());
    assert!(next.already_delivered(&history_identity()).unwrap());
    let mut same_time_other_id = history_identity();
    same_time_other_id.native_id = "row-2".into();
    assert!(!next.already_delivered(&same_time_other_id).unwrap());
    next.boundary_rows[0].source_time = source_time(1000);
    let mut same_time_other_units = next.boundary_rows[0].clone();
    same_time_other_units.source_time = Some(v1::Timestamp {
        epoch_value: 1,
        unit: v1::TimeUnit::Seconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    });
    assert!(next.already_delivered(&same_time_other_units).unwrap());
}

fn historical_trade() -> v1::HistoricalTrade {
    v1::HistoricalTrade {
        identity: Some(history_identity()),
        kind: v1::HistoricalTradeKind::Individual as i32,
        price: Some(decimal("100")),
        quantity: Some(history_quantity()),
        receive_time: Some(timestamp(1, v1::TimestampKind::Receive)),
        ..Default::default()
    }
}
fn price_candle() -> v1::HistoricalPriceCandle {
    v1::HistoricalPriceCandle {
        open_time: source_time(0),
        close_time: source_time(59999),
        open: Some(decimal("100")),
        high: Some(decimal("102")),
        low: Some(decimal("99")),
        close: Some(decimal("101")),
    }
}
contract_rules!(historical_trade_rules, v1::HistoricalTrade, historical_trade(), v, {
    "identity is required" => { v.identity = None; },
    "identity is valid" => { v.identity = Some(v1::HistoricalRecordIdentity::default()); },
    "kind is specified" => { v.kind = 0; },
    "kind is known" => { v.kind = 999; },
    "price is required" => { v.price = None; },
    "price is positive" => { v.price = Some(decimal("0")); },
    "quantity is required" => { v.quantity = None; },
    "quantity is nonnegative" => { v.quantity.as_mut().unwrap().value = Some(decimal("-1")); },
    "side is specified when present" => { v.taker_side = Some(0); },
    "side is known" => { v.taker_side = Some(999); },
    "first id is trimmed" => { v.first_trade_id = Some(" 1".into()); },
    "last id is nonempty" => { v.last_trade_id = Some(String::new()); },
    "quote quantity is valid" => { v.quote_quantity = Some(v1::HistoricalQuantity::default()); },
    "receive time is required" => { v.receive_time = None; },
    "receive provenance is required" => { v.receive_time.as_mut().unwrap().kind = v1::TimestampKind::Producer as i32; }
});
contract_rules!(historical_bbo_rules, v1::HistoricalBbo, v1::HistoricalBbo { identity: Some(history_identity()),
    bid_price: Some(decimal("99")), ask_price: Some(decimal("101")), ..Default::default() }, v, {
    "identity is required" => { v.identity = None; },
    "bid is required" => { v.bid_price = None; },
    "ask is required" => { v.ask_price = None; },
    "bid is positive" => { v.bid_price = Some(decimal("0")); },
    "ask is positive" => { v.ask_price = Some(decimal("-1")); },
    "bid quantity is valid" => { v.bid_quantity = Some(v1::HistoricalQuantity::default()); },
    "ask quantity is nonnegative" => { v.ask_quantity = Some(v1::HistoricalQuantity { value: Some(decimal("-1")), ..history_quantity() }); }
});
contract_rules!(historical_mark_rules, v1::HistoricalMarkPrice, v1::HistoricalMarkPrice {
    identity: Some(history_identity()), price: Some(decimal("100")) }, v, {
    "identity is required" => { v.identity = None; },
    "price is required" => { v.price = None; },
    "price is positive" => { v.price = Some(decimal("0")); }
});
contract_rules!(historical_index_price_rules, v1::HistoricalIndexPrice, v1::HistoricalIndexPrice {
    identity: Some(history_identity()), price: Some(decimal("100")), source_granularity: None }, v, {
    "identity is required" => { v.identity = None; },
    "price is required" => { v.price = None; },
    "price is positive" => { v.price = Some(decimal("0")); },
    "granularity is positive" => { v.source_granularity = Some(v1::Duration { duration_value: 0, ..duration() }); },
    "granularity unit is known" => { v.source_granularity = Some(v1::Duration::default()); }
});
contract_rules!(historical_price_candle_rules, v1::HistoricalPriceCandle, price_candle(), v, {
    "open time is required" => { v.open_time = None; },
    "close time is required" => { v.close_time = None; },
    "open has source-event provenance" => { v.open_time.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; },
    "close has source or derived provenance" => { v.close_time.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; },
    "times are ordered" => { v.close_time = v.open_time; },
    "open is required" => { v.open = None; },
    "high is required" => { v.high = None; },
    "low is required" => { v.low = None; },
    "close is required" => { v.close = None; },
    "open is positive" => { v.open = Some(decimal("0")); },
    "high is positive" => { v.high = Some(decimal("-1")); },
    "low is positive" => { v.low = Some(decimal("0")); },
    "close is positive" => { v.close = Some(decimal("-1")); }
});
contract_rules!(historical_open_interest_rules, v1::HistoricalOpenInterest, v1::HistoricalOpenInterest {
    identity: Some(history_identity()), interval: "5m".into(), open_interest: Some(history_quantity()), additional_values: vec![] }, v, {
    "identity is required" => { v.identity = None; },
    "interval is nonempty" => { v.interval.clear(); },
    "interval is trimmed" => { v.interval.push(' '); },
    "open interest is required" => { v.open_interest = None; },
    "open interest is valid" => { v.open_interest = Some(v1::HistoricalQuantity::default()); },
    "additional values are valid" => { v.additional_values.push(v1::HistoricalQuantity::default()); }
});
contract_rules!(historical_ratio_rules, v1::HistoricalRatio, v1::HistoricalRatio {
    identity: Some(history_identity()), interval: "5m".into(), native_population: "accounts".into(),
    kind: v1::HistoricalRatioKind::Accounts as i32, ratio: Some(decimal("1")), ..Default::default() }, v, {
    "identity is required" => { v.identity = None; },
    "interval is nonempty" => { v.interval.clear(); },
    "interval is trimmed" => { v.interval.push(' '); },
    "population is nonempty" => { v.native_population.clear(); },
    "population is trimmed" => { v.native_population.push(' '); },
    "kind is known" => { v.kind = 999; },
    "ratio is required" => { v.ratio = None; },
    "proportions require unit" => { v.long_proportion = Some(decimal("0.5")); },
    "unit requires proportions" => { v.proportion_unit = Some(v1::HistoricalValueUnit::Fraction as i32); },
    "unit must be fraction or percent" => { v.long_proportion = Some(decimal("0.5")); v.proportion_unit = Some(v1::HistoricalValueUnit::BaseAsset as i32); },
    "proportions are canonical" => { v.short_proportion = Some(v1::ExactDecimal::default()); v.proportion_unit = Some(v1::HistoricalValueUnit::Percent as i32); }
});
contract_rules!(taker_buy_sell_rules, v1::TakerBuySellVolumes, v1::TakerBuySellVolumes { buy_volume: Some(history_quantity()), sell_volume: Some(history_quantity()) }, v, {
    "buy volume is required" => { v.buy_volume = None; },
    "sell volume is required" => { v.sell_volume = None; },
    "units agree" => { v.sell_volume.as_mut().unwrap().unit = v1::HistoricalValueUnit::QuoteAsset as i32; },
    "assets agree" => { v.sell_volume.as_mut().unwrap().asset = Some("ETH".into()); }
});
contract_rules!(taker_long_short_rules, v1::TakerLongShortVolumes, v1::TakerLongShortVolumes { long_volume: Some(history_quantity()), short_volume: Some(history_quantity()) }, v, {
    "long volume is required" => { v.long_volume = None; },
    "short volume is required" => { v.short_volume = None; },
    "units agree" => { v.short_volume.as_mut().unwrap().unit = v1::HistoricalValueUnit::QuoteAsset as i32; },
    "assets agree" => { v.short_volume.as_mut().unwrap().asset = Some("ETH".into()); }
});
contract_rules!(historical_taker_volume_rules, v1::HistoricalTakerVolume, v1::HistoricalTakerVolume {
    identity: Some(history_identity()), interval: "5m".into(),
    volumes: Some(v1::historical_taker_volume::Volumes::BuySell(v1::TakerBuySellVolumes {
        buy_volume: Some(history_quantity()), sell_volume: Some(history_quantity()) })) }, v, {
    "identity is required" => { v.identity = None; },
    "interval is nonempty" => { v.interval.clear(); },
    "interval is trimmed" => { v.interval.push(' '); },
    "volume form is required" => { v.volumes = None; },
    "buy/sell volumes are valid" => { v.volumes = Some(v1::historical_taker_volume::Volumes::BuySell(v1::TakerBuySellVolumes::default())); },
    "long/short volumes are valid" => { v.volumes = Some(v1::historical_taker_volume::Volumes::LongShort(v1::TakerLongShortVolumes::default())); }
});
contract_rules!(historical_liquidation_rules, v1::HistoricalLiquidationOrder, v1::HistoricalLiquidationOrder {
    identity: Some(history_identity()), kind: v1::HistoricalLiquidationKind::Order as i32,
    side: v1::OrderSide::Sell as i32, price: Some(decimal("100")), order_quantity: Some(history_quantity()), ..Default::default() }, v, {
    "identity is required" => { v.identity = None; },
    "kind is known" => { v.kind = 999; },
    "side is known" => { v.side = 999; },
    "price is required" => { v.price = None; },
    "price is positive" => { v.price = Some(decimal("0")); },
    "order quantity is required" => { v.order_quantity = None; },
    "execution quantity is valid" => { v.executed_quantity = Some(v1::HistoricalQuantity::default()); }
});
contract_rules!(historical_continuous_rules, v1::HistoricalContinuousKline, v1::HistoricalContinuousKline {
    prices: Some(price_candle()), volume: Some(history_quantity()), ..Default::default() }, v, {
    "prices are required" => { v.prices = None; },
    "prices are valid" => { v.prices.as_mut().unwrap().open = None; },
    "volume is required" => { v.volume = None; },
    "volume is valid" => { v.volume = Some(v1::HistoricalQuantity::default()); },
    "additional volume is valid" => { v.quote_or_base_volume = Some(v1::HistoricalQuantity::default()); }
});
contract_rules!(historical_rate_candle_rules, v1::HistoricalRateCandle, v1::HistoricalRateCandle {
    open_time: source_time(0), close_time: source_time(59999), open: Some(decimal("-0.1")), high: Some(decimal("0.2")),
    low: Some(decimal("-0.2")), close: Some(decimal("0")), kind: v1::HistoricalRateKind::PremiumIndex as i32 }, v, {
    "open time is required" => { v.open_time = None; },
    "close time is required" => { v.close_time = None; },
    "time window is ordered" => { v.close_time = v.open_time; },
    "open is required" => { v.open = None; },
    "high is required" => { v.high = None; },
    "low is required" => { v.low = None; },
    "close is required" => { v.close = None; },
    "kind is specified" => { v.kind = 0; },
    "kind is known" => { v.kind = 999; }
});
contract_rules!(historical_depth_level_rules, v1::HistoricalDepthLevel, v1::HistoricalDepthLevel {
    price: Some(decimal("100")), quantity: Some(history_quantity()) }, v, {
    "price is required" => { v.price = None; },
    "price is positive" => { v.price = Some(decimal("0")); },
    "quantity is required" => { v.quantity = None; },
    "quantity is valid" => { v.quantity = Some(v1::HistoricalQuantity::default()); },
    "quantity is nonnegative" => { v.quantity.as_mut().unwrap().value = Some(decimal("-1")); }
});

macro_rules! history_page_rules {
    ($name:ident, $page:ident, $scope_field:ident, $scope:expr, $result:ident, $module:ident) => {
        #[test]
        fn $name() {
            let page = v1::$page {
                $scope_field: Some($scope),
                observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
                ..Default::default()
            };
            page.validate_contract().unwrap();
            let mut missing_scope = page.clone();
            missing_scope.$scope_field = None;
            assert!(missing_scope.validate_contract().is_err(), "scope required");
            let mut missing_observation = page.clone();
            missing_observation.observed_at = None;
            assert!(
                missing_observation.validate_contract().is_err(),
                "observation required"
            );
            let mut wrong_kind = page.clone();
            wrong_kind.observed_at.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32;
            assert!(
                wrong_kind.validate_contract().is_err(),
                "producer observation"
            );
            let mut invalid_record = page.clone();
            invalid_record.records.push(Default::default());
            assert!(
                invalid_record.validate_contract().is_err(),
                "record validation"
            );
            let mut invalid_refusal = page.clone();
            invalid_refusal.refused_rows.push(Default::default());
            assert!(
                invalid_refusal.validate_contract().is_err(),
                "refusal validation"
            );
            let mut invalid_cursor = page.clone();
            invalid_cursor.continuation = Some(Default::default());
            assert!(
                invalid_cursor.validate_contract().is_err(),
                "continuation validation"
            );
            let mut excess = page.clone();
            excess.refused_rows = vec![
                v1::RowRefusal {
                    row: "{}".into(),
                    instrument: None,
                    problem: Some(problem())
                };
                1001
            ];
            assert!(
                excess.validate_contract().is_err(),
                "documented page maximum includes refusals"
            );
            let valid = v1::$result {
                outcome: Some(v1::$module::Outcome::Page(page)),
            };
            valid.validate_contract().unwrap();
            v1::$result {
                outcome: Some(v1::$module::Outcome::Problem(problem())),
            }
            .validate_contract()
            .unwrap();
            assert!(
                v1::$result::default().validate_contract().is_err(),
                "outcome required"
            );
            assert!(v1::$result {
                outcome: Some(v1::$module::Outcome::Page(invalid_record))
            }
            .validate_contract()
            .is_err());
            assert!(v1::$result {
                outcome: Some(v1::$module::Outcome::Problem(v1::Problem::default()))
            }
            .validate_contract()
            .is_err());
        }
    };
}
history_page_rules!(
    historical_trade_page_rules,
    HistoricalTradePage,
    instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures),
    HistoricalTradeResult,
    historical_trade_result
);
history_page_rules!(
    historical_bbo_page_rules,
    HistoricalBboPage,
    instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures),
    HistoricalBboResult,
    historical_bbo_result
);
history_page_rules!(
    historical_mark_page_rules,
    HistoricalMarkPricePage,
    instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures),
    HistoricalMarkPriceResult,
    historical_mark_price_result
);
history_page_rules!(
    historical_index_page_rules,
    HistoricalIndexPricePage,
    index,
    history_index(),
    HistoricalIndexPriceResult,
    historical_index_price_result
);
history_page_rules!(
    historical_index_kline_page_rules,
    HistoricalIndexPriceKlinePage,
    index,
    history_index(),
    HistoricalIndexPriceKlineResult,
    historical_index_price_kline_result
);
history_page_rules!(
    historical_oi_page_rules,
    HistoricalOpenInterestPage,
    scope,
    history_scope(),
    HistoricalOpenInterestResult,
    historical_open_interest_result
);
history_page_rules!(
    historical_long_short_page_rules,
    HistoricalLongShortRatioPage,
    scope,
    history_scope(),
    HistoricalLongShortRatioResult,
    historical_long_short_ratio_result
);
history_page_rules!(
    historical_top_trader_page_rules,
    HistoricalTopTraderRatioPage,
    scope,
    history_scope(),
    HistoricalTopTraderRatioResult,
    historical_top_trader_ratio_result
);
history_page_rules!(
    historical_taker_page_rules,
    HistoricalTakerVolumePage,
    scope,
    history_scope(),
    HistoricalTakerVolumeResult,
    historical_taker_volume_result
);
history_page_rules!(
    historical_liquidation_page_rules,
    HistoricalLiquidationPage,
    instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures),
    HistoricalLiquidationResult,
    historical_liquidation_result
);
history_page_rules!(
    historical_continuous_page_rules,
    HistoricalContinuousKlinePage,
    contract_group,
    history_group(),
    HistoricalContinuousKlineResult,
    historical_continuous_kline_result
);
history_page_rules!(
    historical_rate_page_rules,
    HistoricalRateKlinePage,
    instrument,
    instrument(v1::ExiVenue::Binance, v1::MarketType::Futures),
    HistoricalRateKlineResult,
    historical_rate_kline_result
);

fn kline_value(open_ms: i64) -> v1::KlinePayload {
    v1::KlinePayload {
        interval: "1m".into(),
        open: Some(decimal("100")),
        high: Some(decimal("102")),
        low: Some(decimal("99")),
        close: Some(decimal("101")),
        volume: Some(decimal("2")),
        open_time: source_time(open_ms),
        close_time: source_time(open_ms + 59999),
        is_final: Some(true),
        ..Default::default()
    }
}
fn historical_kline(open_ms: i64) -> v1::HistoricalKline {
    v1::HistoricalKline {
        open_time: source_time(open_ms),
        close_time: source_time(open_ms + 59999),
        value: Some(kline_value(open_ms)),
    }
}
fn kline_page() -> v1::HistoricalKlinePage {
    v1::HistoricalKlinePage {
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
        klines: vec![historical_kline(0), historical_kline(60000)],
        continuation: None,
        observed_at: Some(timestamp(120000, v1::TimestampKind::Receive)),
    }
}
contract_rules!(kline_payload_rules, v1::KlinePayload, kline_value(0), v, {
    "interval is nonempty" => { v.interval.clear(); },
    "interval is trimmed" => { v.interval.push(' '); },
    "open is required" => { v.open = None; },
    "high is required" => { v.high = None; },
    "low is required" => { v.low = None; },
    "close is required" => { v.close = None; },
    "volume is required" => { v.volume = None; },
    "optional quote volume is canonical" => { v.quote_volume = Some(v1::ExactDecimal::default()); },
    "open time is required" => { v.open_time = None; },
    "close time is required" => { v.close_time = None; },
    "open has source-event provenance" => { v.open_time.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; },
    "close has source-event or derived provenance" => { v.close_time.as_mut().unwrap().kind = v1::TimestampKind::Producer as i32; },
    "times are ordered" => { v.close_time = v.open_time; }
});
contract_rules!(historical_kline_rules, v1::HistoricalKline, historical_kline(0), v, {
    "open is required" => { v.open_time = None; },
    "close is required" => { v.close_time = None; },
    "window is ordered" => { v.close_time = v.open_time; },
    "value is required" => { v.value = None; },
    "value is valid" => { v.value.as_mut().unwrap().volume = None; },
    "open agrees with value" => { v.open_time = source_time(-1); },
    "close agrees with value" => { v.close_time = source_time(60000); },
    "candle is final" => { v.value.as_mut().unwrap().is_final = Some(false); },
    "finality is stated" => { v.value.as_mut().unwrap().is_final = None; }
});
contract_rules!(historical_kline_page_rules, v1::HistoricalKlinePage, kline_page(), v, {
    "instrument is required" => { v.instrument = None; },
    "rows are validated" => { v.klines[0].value = None; },
    "open times are strictly increasing" => { v.klines.reverse(); },
    "duplicate open time is refused" => { v.klines[1] = v.klines[0].clone(); },
    "intervals agree" => { v.klines[1].value.as_mut().unwrap().interval = "5m".into(); },
    "continuation is valid" => { v.continuation = Some(v1::HistoricalKlineContinuation::default()); },
    "continuation follows the last row" => { v.continuation = Some(v1::HistoricalKlineContinuation { next_open_time: source_time(60000), query_fingerprint_sha256: vec![0; 32] }); },
    "nonempty page has observation" => { v.observed_at = None; },
    "observation has receive provenance" => { v.observed_at.as_mut().unwrap().kind = v1::TimestampKind::Producer as i32; }
});
contract_rules!(kline_continuation_rules, v1::HistoricalKlineContinuation,
    v1::HistoricalKlineContinuation { next_open_time: source_time(60000), query_fingerprint_sha256: vec![0; 32] }, v, {
    "next open is required" => { v.next_open_time = None; },
    "next open is source-event time" => { v.next_open_time.as_mut().unwrap().kind = v1::TimestampKind::Receive as i32; },
    "query identity has 32 bytes, not 31" => { v.query_fingerprint_sha256.pop(); },
    "query identity has 32 bytes, not 33" => { v.query_fingerprint_sha256.push(0); }
});

#[test]
fn historical_kline_empty_partial_pages_and_continuation_window_edges() {
    let mut page = kline_page();
    page.klines.clear();
    page.observed_at = None;
    page.validate_contract().unwrap();
    page.klines.push(historical_kline(0));
    assert!(page.validate_contract().is_err());
    page.observed_at = Some(timestamp(120000, v1::TimestampKind::Receive));
    page.validate_contract().unwrap();
    for next_ms in [-1, 0, 1, 119999, 120000, 120001] {
        let request = v1::HistoricalKlineRequest {
            instrument: page.instrument.clone(),
            interval: "1m".into(),
            start_time: source_time(0),
            end_time_exclusive: source_time(120000),
            page_size: 1,
            demand_class: v1::DemandClass::Ordinary as i32,
            continuation: Some(v1::HistoricalKlineContinuation {
                next_open_time: source_time(next_ms),
                query_fingerprint_sha256: vec![0; 32],
            }),
        };
        assert_eq!(
            request.validate_contract().is_ok(),
            0 < next_ms && next_ms < 120000
        );
    }
}

fn credential_material() -> v1::CredentialMaterial {
    // Deliberately synthetic strings, never credentials used by a service.
    v1::CredentialMaterial {
        api_key: "test-key".into(),
        api_secret: "test-secret".into(),
        ..Default::default()
    }
}
fn credential_request() -> v1::CredentialRequest {
    v1::CredentialRequest {
        venue: 1,
        material: Some(credential_material()),
        label: "test".into(),
        ..Default::default()
    }
}
fn credential_statement() -> v1::CredentialVenueStatement {
    v1::CredentialVenueStatement {
        account: Some(account()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
fn credential_generation() -> v1::CredentialGeneration {
    v1::CredentialGeneration {
        venue: 1,
        generation: 1,
        label: "test".into(),
        key_hint: "hint".into(),
        venue_statement: Some(credential_statement()),
        loaded_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(credential_form_rules, v1::VenueCredentialForm, v1::VenueCredentialForm { venue: 1, fields: vec![1] }, v, {
    "venue is specified" => { v.venue = 0; },
    "venue is known" => { v.venue = 999; },
    "fields are nonempty" => { v.fields.clear(); },
    "fields are specified" => { v.fields.push(0); },
    "fields are known" => { v.fields.push(999); }
});
contract_rules!(credential_material_rules, v1::CredentialMaterial, credential_material(), v, {
    "key is nonempty" => { v.api_key.clear(); },
    "key is trimmed" => { v.api_key.push(' '); },
    "secret is not blank" => { v.api_secret = " ".into(); },
    "passphrase is nonempty" => { v.api_passphrase = Some(String::new()); },
    "passphrase is trimmed" => { v.api_passphrase = Some(" p".into()); },
    "UID is nonempty" => { v.account_uid = Some(String::new()); },
    "UID is trimmed" => { v.account_uid = Some(" a".into()); },
    "futures key is nonempty" => { v.futures_api_key = Some(String::new()); },
    "futures key is trimmed" => { v.futures_api_key = Some(" k".into()); },
    "futures secret is nonempty" => { v.futures_api_secret = Some(String::new()); },
    "futures secret is trimmed" => { v.futures_api_secret = Some(" s".into()); }
});
contract_rules!(credential_request_rules, v1::CredentialRequest, credential_request(), v, {
    "venue is known" => { v.venue = 999; },
    "material is required" => { v.material = None; },
    "material is valid" => { v.material.as_mut().unwrap().api_key.clear(); },
    "label is nonempty" => { v.label.clear(); },
    "label is trimmed" => { v.label.push(' '); },
    "named UID is trimmed" => { v.account_uid = " a".into(); },
    "operator expiry is producer time" => { v.operator_expires_at = source_time(1); }
});
contract_rules!(credential_statement_rules, v1::CredentialVenueStatement, credential_statement(), v, {
    "account is required" => { v.account = None; },
    "account is valid" => { v.account.as_mut().unwrap().venue = 0; },
    "permissions are nonempty strings" => { v.permissions.push(String::new()); },
    "permissions are trimmed" => { v.permissions.push(" read".into()); },
    "venue account id is nonempty" => { v.venue_account_id = Some(String::new()); },
    "venue account id is trimmed" => { v.venue_account_id = Some(" a".into()); },
    "expiry is valid" => { v.expires_at = Some(v1::Timestamp::default()); },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); }
});
contract_rules!(credential_generation_rules, v1::CredentialGeneration, credential_generation(), v, {
    "venue is known" => { v.venue = 999; },
    "generation is nonzero" => { v.generation = 0; },
    "label is nonempty" => { v.label.clear(); },
    "hint is nonempty" => { v.key_hint.clear(); },
    "statement is required" => { v.venue_statement = None; },
    "statement is validated" => { v.venue_statement.as_mut().unwrap().account = None; },
    "statement venue agrees" => { v.venue_statement.as_mut().unwrap().account.as_mut().unwrap().venue = 2; },
    "expiry is producer time" => { v.operator_expires_at = source_time(1); },
    "load time is required" => { v.loaded_at = None; },
    "load time is producer time" => { v.loaded_at = source_time(1); },
    "retirement time is producer time" => { v.retired_at = source_time(1); }
});
contract_rules!(validate_credential_request_rules, v1::ValidateCredentialRequest,
    v1::ValidateCredentialRequest { credential: Some(credential_request()) }, v, {
    "credential is required" => { v.credential = None; },
    "credential is valid" => { v.credential.as_mut().unwrap().venue = 0; }
});
contract_rules!(apply_credential_request_rules, v1::ApplyCredentialRequest,
    v1::ApplyCredentialRequest { credential: Some(credential_request()) }, v, {
    "credential is required" => { v.credential = None; },
    "credential is valid" => { v.credential.as_mut().unwrap().venue = 0; }
});
contract_rules!(retire_credential_request_rules, v1::RetireCredentialRequest, v1::RetireCredentialRequest { venue: 1, generation: 1 }, v, {
    "venue is known" => { v.venue = 999; },
    "generation is nonzero" => { v.generation = 0; }
});
macro_rules! problem_result_rules {
    ($name:ident, $ty:ident, $module:ident, $variant:ident, $value:expr) => {
        #[test]
        fn $name() {
            v1::$ty {
                outcome: Some(v1::$module::Outcome::$variant($value)),
            }
            .validate_contract()
            .unwrap();
            v1::$ty {
                outcome: Some(v1::$module::Outcome::Problem(problem())),
            }
            .validate_contract()
            .unwrap();
            assert!(
                v1::$ty::default().validate_contract().is_err(),
                "outcome is required"
            );
            assert!(
                v1::$ty {
                    outcome: Some(v1::$module::Outcome::$variant(Default::default()))
                }
                .validate_contract()
                .is_err(),
                "success is validated"
            );
            assert!(
                v1::$ty {
                    outcome: Some(v1::$module::Outcome::Problem(v1::Problem::default()))
                }
                .validate_contract()
                .is_err(),
                "problem is validated"
            );
        }
    };
}
problem_result_rules!(
    validate_credential_result_rules,
    ValidateCredentialResult,
    validate_credential_result,
    Statement,
    credential_statement()
);
problem_result_rules!(
    apply_credential_result_rules,
    ApplyCredentialResult,
    apply_credential_result,
    Applied,
    credential_generation()
);
problem_result_rules!(
    retire_credential_result_rules,
    RetireCredentialResult,
    retire_credential_result,
    Retired,
    v1::CredentialGeneration {
        retired_at: Some(timestamp(2, v1::TimestampKind::Producer)),
        ..credential_generation()
    }
);
problem_result_rules!(
    historical_kline_result_rules,
    HistoricalKlineResult,
    historical_kline_result,
    Page,
    kline_page()
);

#[test]
fn credential_overview_and_applied_retired_generations_keep_their_meanings() {
    v1::GetCredentialsRequest {}.validate_contract().unwrap();
    v1::StreamTransportFactsRequest {}
        .validate_contract()
        .unwrap();
    let overview = v1::CredentialOverview {
        forms: vec![],
        generations: vec![credential_generation()],
    };
    let valid = v1::GetCredentialsResult {
        outcome: Some(v1::get_credentials_result::Outcome::Overview(
            overview.clone(),
        )),
    };
    valid.validate_contract().unwrap();
    assert!(v1::GetCredentialsResult::default()
        .validate_contract()
        .is_err());
    let mut invalid = overview.clone();
    invalid.forms.push(Default::default());
    assert!(v1::GetCredentialsResult {
        outcome: Some(v1::get_credentials_result::Outcome::Overview(invalid))
    }
    .validate_contract()
    .is_err());
    let mut invalid = overview;
    invalid.generations.push(Default::default());
    assert!(v1::GetCredentialsResult {
        outcome: Some(v1::get_credentials_result::Outcome::Overview(invalid))
    }
    .validate_contract()
    .is_err());
    assert!(v1::ApplyCredentialResult {
        outcome: Some(v1::apply_credential_result::Outcome::Applied(
            v1::CredentialGeneration {
                retired_at: Some(timestamp(2, v1::TimestampKind::Producer)),
                ..credential_generation()
            }
        ))
    }
    .validate_contract()
    .is_err());
    assert!(v1::RetireCredentialResult {
        outcome: Some(v1::retire_credential_result::Outcome::Retired(
            credential_generation()
        ))
    }
    .validate_contract()
    .is_err());
}

fn context() -> v1::ExecutionContext {
    v1::ExecutionContext {
        account: Some(account()),
        namespace: "alpha".into(),
    }
}
fn read_context() -> v1::ReadContext {
    v1::ReadContext {
        context: Some(Box::new(context())),
        namespace: Some("alpha".into()),
        ..Default::default()
    }
}
fn order_reference() -> v1::OrderReference {
    v1::OrderReference {
        account_scope: Some(scope()),
        instrument: place_order().instrument,
        client_order_id: Some("bn_a2_BTCUSDT_t0123456789abcdef".into()),
        exchange_order_id: Some("order-1".into()),
    }
}
fn order_selector() -> v1::OrderSelector {
    v1::OrderSelector {
        account_scope: Some(scope()),
        instrument: place_order().instrument,
        order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
            "order-1".into(),
        )),
    }
}
fn order_record() -> v1::OrderRecord {
    v1::OrderRecord {
        order: Some(order_reference()),
        state: v1::OrderState::Live as i32,
        namespace: Some("foreign".into()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(execution_context_rules, v1::ExecutionContext, context(), v, {
    "account is required" => { v.account = None; },
    "account is valid" => { v.account.as_mut().unwrap().venue = 0; },
    "namespace is required" => { v.namespace.clear(); },
    "namespace is at most 64 bytes" => { v.namespace = "a".repeat(65); },
    "namespace uses lowercase ASCII identifiers" => { v.namespace = "Alpha".into(); }
});
contract_rules!(read_context_rules, v1::ReadContext, read_context(), v, {
    "public read needs context" => { v.context = None; },
    "context is valid" => { v.context.as_mut().unwrap().account = None; },
    "one owner selection is required" => { v.namespace = None; },
    "owner and whole account are exclusive" => { v.whole_account = true; },
    "selected namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "selected namespace matches context" => { v.namespace = Some("beta".into()); }
});
contract_rules!(mutation_rules, v1::MutationIdentity, mutation(), v, {
    "namespace is required" => { v.namespace = None; },
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "command id is nonempty" => { v.command_id.clear(); },
    "command id is trimmed" => { v.command_id.push(' '); },
    "context is valid when present" => { v.context.as_mut().unwrap().account = None; },
    "context namespace agrees" => { v.context.as_mut().unwrap().namespace = "beta".into(); }
});
contract_rules!(order_reference_rules, v1::OrderReference, order_reference(), v, {
    "account scope is required" => { v.account_scope = None; },
    "scope is valid" => { v.account_scope.as_mut().unwrap().wallet = 0; },
    "instrument is required" => { v.instrument = None; },
    "venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); },
    "wallet serves market" => { v.account_scope.as_mut().unwrap().wallet = v1::WalletKind::Futures as i32; },
    "client id is valid" => { v.client_order_id = Some("space id".into()); },
    "exchange id is nonempty" => { v.exchange_order_id = Some(String::new()); },
    "exchange id is trimmed" => { v.exchange_order_id = Some(" 1".into()); },
    "at least one id is required" => { v.client_order_id = None; v.exchange_order_id = None; }
});
contract_rules!(order_selector_rules, v1::OrderSelector, order_selector(), v, {
    "account scope is required" => { v.account_scope = None; },
    "instrument is required" => { v.instrument = None; },
    "venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); },
    "wallet serves market" => { v.account_scope.as_mut().unwrap().wallet = v1::WalletKind::Futures as i32; },
    "id is required" => { v.order_id = None; },
    "client id is valid" => { v.order_id = Some(v1::order_selector::OrderId::ClientOrderId("space id".into())); },
    "exchange id is trimmed" => { v.order_id = Some(v1::order_selector::OrderId::ExchangeOrderId(" 1".into())); }
});
contract_rules!(place_order_rules, v1::PlaceOrderRequest, place_order(), v, {
    "mutation is required" => { v.mutation = None; },
    "mutation context is required" => { v.mutation.as_mut().unwrap().context = None; },
    "mutation account agrees" => { v.mutation.as_mut().unwrap().context.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "account scope is required" => { v.account_scope = None; },
    "instrument is required" => { v.instrument = None; },
    "venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); },
    "side is specified" => { v.side = 0; },
    "side is known" => { v.side = 999; },
    "order type is specified" => { v.order_type = 0; },
    "order type is known" => { v.order_type = 999; },
    "size is required" => { v.size = None; },
    "size is positive" => { v.size = Some(v1::OrderSize { size: Some(v1::order_size::Size::BaseQuantity(decimal("0"))) }); },
    "quote size is a spot market-order choice" => { v.size = Some(v1::OrderSize { size: Some(v1::order_size::Size::QuoteQuantity(decimal("100"))) }); },
    "limit price is required" => { v.price = None; },
    "limit price is positive" => { v.price = Some(decimal("-1")); },
    "limit constraint is required" => { v.execution_constraint = None; },
    "limit constraint is known" => { v.execution_constraint = Some(999); },
    "market orders have no limit options" => { v.order_type = v1::OrderType::Market as i32; },
    "position side is known" => { v.position_side = 999; },
    "margin side effect is known" => { v.margin_side_effect = 999; },
    "margin mode is known" => { v.margin_mode = 999; },
    "spot has no futures margin mode" => { v.margin_mode = v1::MarginMode::Cross as i32; },
    "spot has no reduce-only flag" => { v.reduce_only = true; },
    "spot is one-way" => { v.position_side = v1::PositionSide::Long as i32; },
    "non-margin wallet has no margin side effect" => { v.margin_side_effect = v1::MarginSideEffect::MarginBuy as i32; },
    "client id is required" => { v.client_order_id.clear(); },
    "client id uses wire alphabet" => { v.client_order_id = "space id".into(); },
    "risk exit must be a spot sell" => { v.risk_reducing_exit = Some(v1::RiskReducingExitIntent { intent_id: "command".into() }); }
});
contract_rules!(risk_exit_rules, v1::RiskReducingExitIntent, v1::RiskReducingExitIntent { intent_id: "command".into() }, v, {
    "intent is nonempty" => { v.intent_id.clear(); },
    "intent is trimmed" => { v.intent_id.push(' '); }
});
contract_rules!(cancel_order_rules, v1::CancelOrderRequest, v1::CancelOrderRequest {
    mutation: Some(mutation()), order: Some(order_selector()) }, v, {
    "mutation is required" => { v.mutation = None; },
    "mutation context is required" => { v.mutation.as_mut().unwrap().context = None; },
    "mutation account agrees" => { v.mutation.as_mut().unwrap().context.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "order is required" => { v.order = None; },
    "order is valid" => { v.order.as_mut().unwrap().order_id = None; }
});
contract_rules!(edit_order_rules, v1::EditOrderRequest, v1::EditOrderRequest {
    mutation: Some(mutation()), order: Some(order_selector()), price: Some(decimal("101")), quantity: Some(decimal("2")), ..Default::default() }, v, {
    "order is required" => { v.order = None; },
    "order is valid" => { v.order.as_mut().unwrap().order_id = None; },
    "mutation is required" => { v.mutation = None; },
    "context account agrees" => { v.mutation.as_mut().unwrap().context.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "price is required" => { v.price = None; },
    "price is positive" => { v.price = Some(decimal("0")); },
    "quantity is required" => { v.quantity = None; },
    "quantity is positive" => { v.quantity = Some(decimal("-1")); }
});
contract_rules!(order_acknowledgement_rules, v1::OrderAcknowledgement, v1::OrderAcknowledgement {
    order: Some(order_reference()), observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default() }, v, {
    "order is required" => { v.order = None; },
    "exchange id proves acceptance" => { v.order.as_mut().unwrap().exchange_order_id = None; },
    "venue status is nonempty" => { v.venue_status = Some(String::new()); },
    "venue status is trimmed" => { v.venue_status = Some(" new".into()); },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); },
    "source time has source provenance" => { v.source_time = Some(timestamp(1, v1::TimestampKind::Receive)); }
});
contract_rules!(order_record_rules, v1::OrderRecord, order_record(), v, {
    "freshness is valid" => { v.freshness = Some(v1::AccountFreshness::default()); },
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "order is required" => { v.order = None; },
    "side is known when present" => { v.side = Some(999); },
    "original size is valid" => { v.original_size = Some(v1::OrderSize::default()); },
    "type is known" => { v.order_type = Some(999); },
    "limit needs price" => { v.order_type = Some(v1::OrderType::Limit as i32); v.execution_constraint = Some(1); },
    "limit needs constraint" => { v.order_type = Some(v1::OrderType::Limit as i32); v.price = Some(decimal("1")); },
    "market has no price" => { v.order_type = Some(v1::OrderType::Market as i32); v.price = Some(decimal("1")); },
    "request fields need order type" => { v.side = Some(v1::OrderSide::Buy as i32); },
    "executed quantity is nonnegative" => { v.executed_quantity = Some(decimal("-1")); },
    "cumulative quantity is nonnegative" => { v.cumulative_quote_quantity = Some(decimal("-1")); v.cumulative_quote_quantity_origin = Some(1); },
    "cumulative quantity needs origin" => { v.cumulative_quote_quantity = Some(decimal("1")); },
    "cumulative origin needs value" => { v.cumulative_quote_quantity_origin = Some(1); },
    "position side needs origin" => { v.position_side = Some(v1::PositionSide::OneWay as i32); },
    "position origin needs value" => { v.position_side_origin = Some(1); },
    "state is known" => { v.state = 999; },
    "terminal state needs a reason" => { v.state = v1::OrderState::Terminal as i32; v.terminal_at = source_time(1); },
    "terminal state needs time or stated absence" => { v.state = v1::OrderState::Terminal as i32; v.terminal_reason = Some(1); },
    "terminal time and absence are exclusive" => { v.state = v1::OrderState::Terminal as i32; v.terminal_reason = Some(1); v.terminal_at = source_time(1); v.terminal_time_absence = Some(1); },
    "live state has no terminal fields" => { v.terminal_at = source_time(1); },
    "status is nonempty" => { v.venue_status = Some(String::new()); },
    "native cumulative quantity is nonnegative" => { v.venue_cumulative_filled_quantity = Some(decimal("-1")); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); },
    "source time has source provenance" => { v.source_time = Some(timestamp(1, v1::TimestampKind::Receive)); }
});

macro_rules! payload_decimal_rules {
    ($name:ident, $ty:ident, $variant:ident, {$($required:ident),+}, {$($optional:ident),*}, {$($extra:ident: $value:expr),*}) => {
        #[test]
        fn $name() {
            let value = v1::$ty { $($required: Some(decimal("1")),)+ $($optional: None,)* $($extra: $value,)* };
            let wrap = |value| v1::NormalizedEventPayload { payload: Some(v1::normalized_event_payload::Payload::$variant(value)) };
            wrap(value.clone()).validate_contract().unwrap();
            $(
                let mut missing = value.clone(); missing.$required = None;
                assert!(wrap(missing).validate_contract().is_err(), concat!(stringify!($ty), ".", stringify!($required), " required"));
                let mut invalid = value.clone(); invalid.$required = Some(v1::ExactDecimal::default());
                assert!(wrap(invalid).validate_contract().is_err(), concat!(stringify!($ty), ".", stringify!($required), " canonical"));
            )+
            $(
                let mut invalid = value.clone(); invalid.$optional = Some(v1::ExactDecimal::default());
                assert!(wrap(invalid).validate_contract().is_err(), concat!(stringify!($ty), ".", stringify!($optional), " canonical"));
            )*
        }
    };
}
payload_decimal_rules!(trade_payload_rules, TradePayload, Trade, {price, quantity}, {}, {side: v1::MarketSide::Buy as i32, trade_id: None});
payload_decimal_rules!(bbo_payload_rules, BboPayload, Bbo, {bid_price, bid_quantity, ask_price, ask_quantity}, {}, {});
payload_decimal_rules!(mark_payload_rules, MarkPricePayload, MarkPrice, {mark_price}, {index_price, funding_rate}, {next_funding_time: None});
payload_decimal_rules!(
    index_payload_rules,
    IndexPricePayload,
    IndexPrice,
    { index_price },
    {},
    {}
);
payload_decimal_rules!(
    funding_payload_rules,
    FundingRatePayload,
    FundingRate,
    { rate },
    { predicted_rate },
    {funding_time: None}
);
payload_decimal_rules!(
    open_interest_payload_rules,
    OpenInterestPayload,
    OpenInterest,
    { open_interest },
    { open_interest_quote, open_interest_usd },
    {}
);
payload_decimal_rules!(liquidation_payload_rules, LiquidationPayload, Liquidation, {price, quantity}, {}, {side: v1::MarketSide::Sell as i32});
payload_decimal_rules!(taker_payload_rules, TakerVolumePayload, TakerVolume, {buy_volume, sell_volume}, {}, {});
payload_decimal_rules!(long_short_payload_rules, LongShortRatioPayload, LongShortRatio, {ratio, long_account_percentage, short_account_percentage}, {}, {ratio_origin: None, shares_origin: None});
payload_decimal_rules!(top_trader_payload_rules, TopTraderRatioPayload, TopTraderRatio, {ratio, long_account_percentage, short_account_percentage}, {}, {ratio_origin: None, shares_origin: None});
payload_decimal_rules!(oi_history_payload_rules, OiHistoryPayload, OiHistory, {open_interest}, {open_interest_quote, open_interest_usd}, {interval: "5m".into(), open_interest_quote_origin: None});

#[test]
fn normalized_payload_oneofs_depth_sides_and_optional_market_metadata() {
    use v1::normalized_event_payload::Payload;
    let wrap = |payload| v1::NormalizedEventPayload {
        payload: Some(payload),
    };
    assert!(v1::NormalizedEventPayload::default()
        .validate_contract()
        .is_err());
    for side in [
        0,
        v1::MarketSide::Bid as i32,
        v1::MarketSide::Ask as i32,
        999,
    ] {
        assert!(wrap(Payload::Trade(v1::TradePayload {
            side,
            price: Some(decimal("1")),
            quantity: Some(decimal("1")),
            ..Default::default()
        }))
        .validate_contract()
        .is_err());
        assert!(wrap(Payload::Liquidation(v1::LiquidationPayload {
            side,
            price: Some(decimal("1")),
            quantity: Some(decimal("1"))
        }))
        .validate_contract()
        .is_err());
    }
    for id in ["", " id"] {
        assert!(wrap(Payload::Trade(v1::TradePayload {
            side: 1,
            price: Some(decimal("1")),
            quantity: Some(decimal("1")),
            trade_id: Some(id.into())
        }))
        .validate_contract()
        .is_err());
    }
    wrap(Payload::DepthDelta(v1::DepthDeltaPayload::default()))
        .validate_contract()
        .unwrap();
    assert!(
        wrap(Payload::DepthSnapshot(v1::DepthSnapshotPayload::default()))
            .validate_contract()
            .is_err()
    );
    for bids in [true, false] {
        let level = v1::DepthLevel {
            price: Some(decimal("100")),
            quantity: Some(decimal("1")),
            source_sequence: None,
        };
        level.validate_contract().unwrap();
        let mut snapshot = v1::DepthSnapshotPayload::default();
        if bids {
            snapshot.bid_levels.push(level);
        } else {
            snapshot.ask_levels.push(level);
        }
        wrap(Payload::DepthSnapshot(snapshot.clone()))
            .validate_contract()
            .unwrap();
        if bids {
            snapshot.bid_levels[0].price = None;
        } else {
            snapshot.ask_levels[0].quantity = None;
        }
        assert!(wrap(Payload::DepthSnapshot(snapshot))
            .validate_contract()
            .is_err());
    }
    let mut ticker = v1::TickerStatsPayload::default();
    assert!(wrap(Payload::TickerStats(ticker.clone()))
        .validate_contract()
        .is_err());
    ticker.last_price = Some(decimal("1"));
    wrap(Payload::TickerStats(ticker.clone()))
        .validate_contract()
        .unwrap();
    ticker.quote_volume_24h = Some(v1::ExactDecimal::default());
    assert!(wrap(Payload::TickerStats(ticker))
        .validate_contract()
        .is_err());
    for origin in [0, 999] {
        assert!(wrap(Payload::LongShortRatio(v1::LongShortRatioPayload {
            ratio: Some(decimal("1")),
            long_account_percentage: Some(decimal("50")),
            short_account_percentage: Some(decimal("50")),
            ratio_origin: Some(origin),
            ..Default::default()
        }))
        .validate_contract()
        .is_err());
        assert!(wrap(Payload::TopTraderRatio(v1::TopTraderRatioPayload {
            ratio: Some(decimal("1")),
            long_account_percentage: Some(decimal("50")),
            short_account_percentage: Some(decimal("50")),
            shares_origin: Some(origin),
            ..Default::default()
        }))
        .validate_contract()
        .is_err());
    }
    wrap(Payload::Kline(kline_value(0)))
        .validate_contract()
        .unwrap();
    assert!(wrap(Payload::Kline(v1::KlinePayload::default()))
        .validate_contract()
        .is_err());
}

fn feed_gap() -> v1::FeedGap {
    v1::FeedGap {
        namespace: Some(namespace()),
        cause: v1::FeedGapCause::NetworkInterruption as i32,
        recovery: v1::FeedGapRecovery::ContinueCurrent as i32,
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
fn feed_connection() -> v1::FeedConnectionStatus {
    v1::FeedConnectionStatus {
        namespace: Some(namespace()),
        connection_epoch: 1,
        state: v1::FeedConnectionState::Connected as i32,
        continuity: v1::FeedContinuityState::Continuous as i32,
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(feed_gap_rules, v1::FeedGap, feed_gap(), v, {
    "namespace is required" => { v.namespace = None; },
    "namespace is valid" => { v.namespace.as_mut().unwrap().producer = None; },
    "range is valid" => { v.missing_feed_sequences = Some(v1::FeedSequenceRange::default()); },
    "cause is known" => { v.cause = 999; },
    "recovery is known" => { v.recovery = 999; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); },
    "last good timestamp has source provenance" => { v.last_good_source_timestamp = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "recovered timestamp has source provenance" => { v.first_recovered_source_timestamp = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "epoch is nonzero when present" => { v.connection_epoch = Some(0); }
});
contract_rules!(feed_connection_rules, v1::FeedConnectionStatus, feed_connection(), v, {
    "namespace is required" => { v.namespace = None; },
    "epoch is nonzero" => { v.connection_epoch = 0; },
    "state is known" => { v.state = 999; },
    "continuity is known" => { v.continuity = 999; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); },
    "problem is valid" => { v.problem = Some(v1::Problem::default()); },
    "succession requires predecessor" => { v.succession = Some(Box::default()); },
    "successor differs from predecessor" => { v.succession = Some(Box::new(v1::FeedSuccession { predecessor: v.namespace.clone(), ..Default::default() })); }
});
contract_rules!(market_stream_request_rules, v1::MarketStreamRequest, v1::MarketStreamRequest {
    consumer: "core".into(), demand_class: v1::DemandClass::Ordinary as i32,
    feeds: vec![v1::FeedDemand { feed_key: Some(trade_feed()), ..Default::default() }] }, v, {
    "consumer is nonempty" => { v.consumer.clear(); },
    "consumer is trimmed" => { v.consumer.push(' '); },
    "class is specified" => { v.demand_class = 0; },
    "class is known" => { v.demand_class = 999; },
    "feeds are nonempty" => { v.feeds.clear(); },
    "feeds are valid" => { v.feeds[0].feed_key = None; },
    "feed identities are unique" => { v.feeds.push(v.feeds[0].clone()); }
});
contract_rules!(market_stream_item_rules, v1::MarketStreamItem, v1::MarketStreamItem {
    item: Some(v1::market_stream_item::Item::Event(Box::new(valid_trade_event()))) }, v, {
    "item is required" => { v.item = None; },
    "event is validated" => { v.item = Some(v1::market_stream_item::Item::Event(Box::default())); },
    "gap is validated" => { v.item = Some(v1::market_stream_item::Item::Gap(v1::FeedGap::default())); },
    "reset is validated" => { v.item = Some(v1::market_stream_item::Item::Reset(v1::FeedReset::default())); },
    "connection is validated" => { v.item = Some(v1::market_stream_item::Item::Connection(v1::FeedConnectionStatus::default())); },
    "admission is validated" => { v.item = Some(v1::market_stream_item::Item::Admission(v1::FeedAdmissionResult::default())); }
});

fn build_identity() -> v1::BuildIdentity {
    v1::BuildIdentity {
        contract_version: Some(exi_contract::contract_version()),
        source_git_sha: "a".repeat(40),
        target_triple: "aarch64-apple-darwin".into(),
        built_at: Some(timestamp(1, v1::TimestampKind::Producer)),
    }
}
contract_rules!(build_identity_rules, v1::BuildIdentity, build_identity(), v, {
    "version is required" => { v.contract_version = None; },
    "major version is positive" => { v.contract_version.as_mut().unwrap().major = 0; },
    "source revision has 40 characters" => { v.source_git_sha.pop(); },
    "source revision is lowercase hex" => { v.source_git_sha = "G".repeat(40); },
    "target is nonempty" => { v.target_triple.clear(); },
    "target is trimmed" => { v.target_triple.push(' '); },
    "build time is required" => { v.built_at = None; },
    "build time is producer time" => { v.built_at = source_time(1); }
});
contract_rules!(identity_response_rules, v1::IdentityResponse, v1::IdentityResponse { identity: Some(build_identity()) }, v, {
    "identity is required" => { v.identity = None; },
    "identity is valid" => { v.identity.as_mut().unwrap().target_triple.clear(); }
});
fn risk_tier() -> v1::RiskTier {
    v1::RiskTier {
        tier: 1,
        notional_cap: Some(decimal("10000")),
        maintenance_margin_rate: Some(decimal("0.01")),
        ..Default::default()
    }
}
fn risk_table() -> v1::RiskTierTable {
    v1::RiskTierTable {
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
        tiers: vec![risk_tier()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Receive)),
        source_endpoint: "http://127.0.0.1/risk".into(),
        clearance_fee: None,
    }
}
contract_rules!(risk_tier_rules, v1::RiskTier, risk_tier(), v, {
    "tier is nonzero" => { v.tier = 0; },
    "bounds use one unit" => { v.contract_quantity_floor = Some(decimal("0")); },
    "closed tier needs a cap" => { v.notional_cap = None; },
    "open tier has no cap" => { v.open_ended = true; },
    "notional cap is positive" => { v.notional_cap = Some(decimal("0")); },
    "contract cap is positive" => { v.notional_cap = None; v.contract_quantity_cap = Some(decimal("-1")); },
    "maximum leverage is positive" => { v.maximum_leverage = Some(decimal("0")); },
    "maintenance rate is required" => { v.maintenance_margin_rate = None; },
    "maintenance rate is nonnegative" => { v.maintenance_margin_rate = Some(decimal("-1")); },
    "notional floor is nonnegative" => { v.notional_floor = Some(decimal("-1")); },
    "contract floor is nonnegative" => { v.notional_cap = None; v.contract_quantity_cap = Some(decimal("10")); v.contract_quantity_floor = Some(decimal("-1")); },
    "deduction is nonnegative" => { v.maintenance_deduction = Some(decimal("-1")); },
    "initial rate is nonnegative" => { v.initial_margin_rate = Some(decimal("-1")); }
});
contract_rules!(risk_table_rules, v1::RiskTierTable, risk_table(), v, {
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot)); },
    "tiers are nonempty" => { v.tiers.clear(); },
    "tiers are valid" => { v.tiers[0].tier = 0; },
    "tier ids are unique" => { v.tiers.push(risk_tier()); },
    "open-ended tier is last" => { v.tiers[0].notional_cap = None; v.tiers[0].open_ended = true; v.tiers.push(v1::RiskTier { tier: 2, ..risk_tier() }); },
    "source is nonempty" => { v.source_endpoint.clear(); },
    "source is trimmed" => { v.source_endpoint.push(' '); },
    "clearance fee selects a form" => { v.clearance_fee = Some(v1::LiquidationClearanceFee { source: "venue rule".into(), fee: None }); },
    "clearance rate is nonnegative" => { v.clearance_fee = Some(v1::LiquidationClearanceFee { source: "venue rule".into(), fee: Some(v1::liquidation_clearance_fee::Fee::Rate(decimal("-1"))) }); },
    "clearance source is required" => { v.clearance_fee = Some(v1::LiquidationClearanceFee { source: String::new(), fee: Some(v1::liquidation_clearance_fee::Fee::Rate(decimal("0"))) }); },
    "observation is required" => { v.observed_at = None; },
    "observation is producer or receive time" => { v.observed_at = source_time(1); }
});
macro_rules! margin_fact_rules {
    ($name:ident, $ty:ident) => {
        contract_rules!($name, v1::$ty, v1::$ty { value: 1, documentation_url: "http://127.0.0.1/rule".into() }, v, {
            "value is specified" => { v.value = 0; },
            "value is known" => { v.value = 999; },
            "source is nonempty" => { v.documentation_url.clear(); },
            "source is trimmed" => { v.documentation_url.push(' '); }
        });
    };
}
margin_fact_rules!(margin_boolean_rules, MarginBooleanFact);
margin_fact_rules!(margin_closing_fee_rules, MarginClosingFeeFact);
margin_fact_rules!(margin_initial_basis_rules, MarginInitialBasisFact);
margin_fact_rules!(margin_tier_exposure_rules, MarginTierExposureFact);
margin_fact_rules!(margin_maintenance_basis_rules, MarginMaintenanceBasisFact);
margin_fact_rules!(margin_available_balance_rules, MarginAvailableBalanceFact);
margin_fact_rules!(margin_missing_deduction_rules, MarginMissingDeductionFact);
margin_fact_rules!(margin_opening_balance_rules, MarginOpeningBalanceTestFact);
fn failure() -> v1::OperationFailure {
    v1::OperationFailure {
        failure: Some(v1::operation_failure::Failure::Terminal(
            v1::TerminalFailure {
                problem: Some(problem()),
            },
        )),
    }
}
contract_rules!(terminal_failure_rules, v1::TerminalFailure, v1::TerminalFailure { problem: Some(problem()) }, v, {
    "problem is required" => { v.problem = None; },
    "problem is valid" => { v.problem.as_mut().unwrap().error_id = 0; },
    "retry disposition is terminal" => { v.problem.as_mut().unwrap().retry_disposition = v1::RetryDisposition::Retryable as i32; }
});
contract_rules!(authentication_failure_rules, v1::AuthenticationFailure, v1::AuthenticationFailure { problem: Some(problem()) }, v, {
    "problem is required" => { v.problem = None; },
    "problem is valid" => { v.problem.as_mut().unwrap().error_id = 0; },
    "retry disposition is terminal" => { v.problem.as_mut().unwrap().retry_disposition = v1::RetryDisposition::Retryable as i32; }
});
contract_rules!(not_found_failure_rules, v1::NotFoundFailure, v1::NotFoundFailure { problem: Some(problem()), observed_at: None }, v, {
    "problem is required" => { v.problem = None; },
    "problem is valid" => { v.problem.as_mut().unwrap().error_id = 0; },
    "retry disposition is terminal" => { v.problem.as_mut().unwrap().retry_disposition = v1::RetryDisposition::Retryable as i32; }
});
contract_rules!(unsupported_failure_rules, v1::UnsupportedFailure, v1::UnsupportedFailure { operation: 1, problem: Some(problem()) }, v, {
    "operation is specified" => { v.operation = 0; },
    "operation is known" => { v.operation = 999; },
    "problem is required" => { v.problem = None; },
    "retry disposition is terminal" => { v.problem.as_mut().unwrap().retry_disposition = v1::RetryDisposition::Retryable as i32; }
});
contract_rules!(retryable_failure_rules, v1::RetryableFailure, v1::RetryableFailure {
    problem: Some(v1::Problem { retry_disposition: v1::RetryDisposition::Retryable as i32, ..problem() }), retry_after: Some(duration()) }, v, {
    "problem is required" => { v.problem = None; },
    "retry disposition is retryable" => { v.problem.as_mut().unwrap().retry_disposition = v1::RetryDisposition::Terminal as i32; },
    "optional retry delay is positive" => { v.retry_after.as_mut().unwrap().duration_value = 0; },
    "retry unit is valid" => { v.retry_after.as_mut().unwrap().unit = 0; }
});
contract_rules!(throttled_failure_rules, v1::ThrottledFailure, v1::ThrottledFailure {
    problem: Some(v1::Problem { retry_disposition: v1::RetryDisposition::Retryable as i32, ..problem() }), retry_after: Some(duration()) }, v, {
    "problem is required" => { v.problem = None; },
    "retry disposition is retryable" => { v.problem.as_mut().unwrap().retry_disposition = v1::RetryDisposition::Terminal as i32; },
    "retry delay is required" => { v.retry_after = None; },
    "retry delay is positive" => { v.retry_after.as_mut().unwrap().duration_value = 0; },
    "retry unit is valid" => { v.retry_after.as_mut().unwrap().unit = 0; }
});
contract_rules!(operation_failure_rules, v1::OperationFailure, failure(), v, {
    "failure is required" => { v.failure = None; },
    "terminal failure is valid" => { v.failure = Some(v1::operation_failure::Failure::Terminal(v1::TerminalFailure::default())); },
    "retryable failure is valid" => { v.failure = Some(v1::operation_failure::Failure::Retryable(v1::RetryableFailure::default())); },
    "unsupported failure is valid" => { v.failure = Some(v1::operation_failure::Failure::Unsupported(v1::UnsupportedFailure::default())); },
    "authentication failure is valid" => { v.failure = Some(v1::operation_failure::Failure::Authentication(v1::AuthenticationFailure::default())); },
    "throttled failure is valid" => { v.failure = Some(v1::operation_failure::Failure::Throttled(v1::ThrottledFailure::default())); },
    "not-found failure is valid" => { v.failure = Some(v1::operation_failure::Failure::NotFound(v1::NotFoundFailure::default())); }
});

fn catalog_scope() -> v1::CatalogScope {
    v1::CatalogScope {
        venue: 1,
        market_type: v1::MarketType::Futures as i32,
    }
}
fn trading_filters() -> v1::InstrumentTradingFilters {
    v1::InstrumentTradingFilters {
        tick_size: Some(decimal("0.01")),
        ..Default::default()
    }
}
fn provenance() -> v1::InstrumentMetadataProvenance {
    v1::InstrumentMetadataProvenance {
        source_endpoint: "http://127.0.0.1/catalog".into(),
        native_symbol: "BTCUSDT".into(),
        quantity_unit: v1::InstrumentQuantityUnit::BaseAsset as i32,
        ..Default::default()
    }
}
fn catalog_record() -> v1::InstrumentCatalogRecord {
    v1::InstrumentCatalogRecord {
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
        base_asset: "BTC".into(),
        quote_asset: "USDT".into(),
        filters: Some(trading_filters()),
        supported_families: vec![v1::EventFamily::Trade as i32],
        provenance: Some(provenance()),
        futures_contract: Some(v1::FuturesContract {
            kind: v1::FuturesContractKind::LinearPerpetual as i32,
            settlement_asset: "USDT".into(),
        }),
        ..Default::default()
    }
}
fn catalog_snapshot() -> v1::CatalogSnapshot {
    v1::CatalogSnapshot {
        scope: Some(catalog_scope()),
        state: v1::CatalogScopeState::Ready as i32,
        instruments: vec![catalog_record()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Receive)),
        ..Default::default()
    }
}
contract_rules!(catalog_scope_rules, v1::CatalogScope, catalog_scope(), v, {
    "venue is specified" => { v.venue = 0; },
    "venue is known" => { v.venue = 999; },
    "market is specified" => { v.market_type = 0; },
    "market is known" => { v.market_type = 999; }
});
contract_rules!(trading_filter_rules, v1::InstrumentTradingFilters, trading_filters(), v, {
    "tick is required" => { v.tick_size = None; },
    "tick is positive" => { v.tick_size = Some(decimal("0")); },
    "tick steps are valid" => { v.price_tick_steps.push(v1::PriceTickStep::default()); },
    "step is positive" => { v.step_size = Some(decimal("0")); },
    "min price is nonnegative" => { v.min_price = Some(decimal("-1")); },
    "max price is nonnegative" => { v.max_price = Some(decimal("-1")); },
    "min quantity is nonnegative" => { v.min_quantity = Some(decimal("-1")); },
    "max quantity is nonnegative" => { v.max_quantity = Some(decimal("-1")); },
    "min notional is nonnegative" => { v.min_notional = Some(decimal("-1")); },
    "market min quantity is nonnegative" => { v.market_min_quantity = Some(decimal("-1")); },
    "market max quantity is nonnegative" => { v.market_max_quantity = Some(decimal("-1")); },
    "market step is positive" => { v.market_step_size = Some(decimal("0")); },
    "down multiplier is positive" => { v.percent_price_multiplier_down = Some(decimal("0")); },
    "up multiplier is positive" => { v.percent_price_multiplier_up = Some(decimal("0")); },
    "take bound is nonnegative" => { v.market_take_bound = Some(decimal("-1")); }
});
contract_rules!(price_tick_step_rules, v1::PriceTickStep, v1::PriceTickStep {
    minimum_price: Some(decimal("0")), tick_size: Some(decimal("0.01")) }, v, {
    "minimum is required" => { v.minimum_price = None; },
    "minimum is nonnegative" => { v.minimum_price = Some(decimal("-1")); },
    "tick is required" => { v.tick_size = None; },
    "tick is positive" => { v.tick_size = Some(decimal("0")); }
});
contract_rules!(instrument_provenance_rules, v1::InstrumentMetadataProvenance, provenance(), v, {
    "expiry is source-event time" => { v.expiry_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "endpoint is nonempty" => { v.source_endpoint.clear(); },
    "endpoint is trimmed" => { v.source_endpoint.push(' '); },
    "native symbol is nonempty" => { v.native_symbol.clear(); },
    "native symbol is trimmed" => { v.native_symbol.push(' '); },
    "alternate symbol is nonempty" => { v.alternate_symbol = Some(String::new()); },
    "websocket symbol is trimmed" => { v.websocket_symbol = Some(" BTC".into()); },
    "native base is nonempty" => { v.native_base_asset = Some(String::new()); },
    "native quote is trimmed" => { v.native_quote_asset = Some(" USD".into()); },
    "public alias is nonempty" => { v.public_data_alias_native_symbol = Some(String::new()); },
    "instrument type is trimmed" => { v.instrument_type = Some(" type".into()); },
    "settlement asset has no controls" => { v.settlement_asset = Some("U\u{0}SD".into()); },
    "quantity unit is specified" => { v.quantity_unit = 0; },
    "quantity unit is known" => { v.quantity_unit = 999; },
    "contract size is positive" => { v.contract_size = Some(decimal("0")); },
    "quantity precision lower boundary" => { v.quantity_precision = Some(-19); },
    "quantity precision upper boundary" => { v.quantity_precision = Some(19); }
});
contract_rules!(catalog_record_rules, v1::InstrumentCatalogRecord, catalog_record(), v, {
    "instrument is required" => { v.instrument = None; },
    "instrument is valid" => { v.instrument.as_mut().unwrap().venue = 0; },
    "status is known" => { v.status = Some(999); },
    "base is nonempty" => { v.base_asset.clear(); },
    "quote is nonempty" => { v.quote_asset.clear(); },
    "base and quote differ" => { v.quote_asset = v.base_asset.clone(); },
    "filters are required" => { v.filters = None; },
    "filters are valid" => { v.filters.as_mut().unwrap().tick_size = None; },
    "non-alias record has families" => { v.supported_families.clear(); },
    "families are known" => { v.supported_families.push(999); },
    "families are unique" => { v.supported_families.push(v1::EventFamily::Trade as i32); },
    "provenance is required" => { v.provenance = None; },
    "provenance is valid" => { v.provenance.as_mut().unwrap().source_endpoint.clear(); },
    "futures record states its contract" => { v.futures_contract = None; },
    "futures contract kind is known" => { v.futures_contract.as_mut().unwrap().kind = 0; },
    "futures settlement is an asset" => { v.futures_contract.as_mut().unwrap().settlement_asset.clear(); },
    "spot record states no futures contract" => { v.instrument = Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot)); },
    "admitted depth is valid" => { v.admitted_depth_levels.push(v1::AdmittedDepthLevels::default()); },
    "admitted depth family is supported" => { v.admitted_depth_levels.push(v1::AdmittedDepthLevels {
        family: v1::EventFamily::DepthDelta as i32, levels_per_side: vec![20], native_full: false }); },
    "admitted depth families are unique" => { v.supported_families.push(v1::EventFamily::DepthDelta as i32);
        v.admitted_depth_levels = vec![v1::AdmittedDepthLevels { family: v1::EventFamily::DepthDelta as i32, levels_per_side: vec![20], native_full: false }; 2]; }
});
contract_rules!(admitted_depth_rules, v1::AdmittedDepthLevels, v1::AdmittedDepthLevels {
    family: v1::EventFamily::DepthDelta as i32, levels_per_side: vec![20], native_full: false }, v, {
    "family is known" => { v.family = 999; },
    "family is depth" => { v.family = v1::EventFamily::Trade as i32; },
    "finite products are nonempty" => { v.levels_per_side.clear(); },
    "finite levels are positive" => { v.levels_per_side.push(0); },
    "finite levels are unique" => { v.levels_per_side.push(20); }
});
contract_rules!(catalog_rejection_rules, v1::CatalogInstrumentRejection, v1::CatalogInstrumentRejection {
    reason: v1::CatalogRejectionReason::MissingMetadata as i32, problem: Some(problem()), ..Default::default() }, v, {
    "stated symbol obeys identity grammar" => { v.venue_symbol = Some("lowercase".into()); },
    "reason is known" => { v.reason = 999; },
    "problem is required" => { v.problem = None; },
    "problem is valid" => { v.problem.as_mut().unwrap().error_id = 0; }
});
contract_rules!(catalog_snapshot_rules, v1::CatalogSnapshot, catalog_snapshot(), v, {
    "scope is required" => { v.scope = None; },
    "scope is valid" => { v.scope.as_mut().unwrap().venue = 0; },
    "state is known" => { v.state = 999; },
    "observation is required" => { v.observed_at = None; },
    "observation has receive provenance" => { v.observed_at = source_time(1); },
    "records are valid" => { v.instruments[0].filters = None; },
    "record venue agrees with scope" => { v.scope.as_mut().unwrap().venue = 2; },
    "record market agrees with scope" => { v.scope.as_mut().unwrap().market_type = 1; },
    "records are unique" => { v.instruments.push(catalog_record()); },
    "rejections are valid" => { v.rejections.push(v1::CatalogInstrumentRejection::default()); },
    "refresh problem is valid" => { v.refresh_problem = Some(v1::Problem::default()); },
    "retention candle count is positive" => { v.historical_kline_retention_candles = Some(0); },
    "ready has at least one record" => { v.instruments.clear(); },
    "quality rejection prevents ready" => { v.rejections.push(v1::CatalogInstrumentRejection {
        reason: v1::CatalogRejectionReason::MissingMetadata as i32, problem: Some(problem()), ..Default::default() }); }
});
contract_rules!(list_catalog_request_rules, v1::ListCatalogRequest, v1::ListCatalogRequest { scope: Some(catalog_scope()), venue_symbol: None, ..Default::default() }, v, {
    "scope is required" => { v.scope = None; },
    "scope is valid" => { v.scope.as_mut().unwrap().venue = 0; },
    "symbol is valid" => { v.venue_symbol = Some("bad symbol".into()); }
});
problem_result_rules!(
    list_catalog_result_rules,
    ListCatalogResult,
    list_catalog_result,
    Snapshot,
    catalog_snapshot()
);

fn rate_window() -> v1::RateLimitWindow {
    v1::RateLimitWindow {
        kind: v1::RateLimitWindowKind::RequestWeight as i32,
        window: Some(duration()),
        limit: Some(10),
        used_source: v1::RateCountSource::Venue as i32,
        ..Default::default()
    }
}
fn rate_state() -> v1::RateLimitState {
    v1::RateLimitState {
        scope: Some(catalog_scope()),
        scope_kind: v1::RateLimitScopeKind::Venue as i32,
        operation_class: v1::RateLimitOperationClass::PublicSupplement as i32,
        windows: vec![rate_window()],
        availability: v1::RateLimitAvailability::Available as i32,
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(rate_window_rules, v1::RateLimitWindow, rate_window(), v, {
    "kind is known" => { v.kind = 999; },
    "window is required" => { v.window = None; },
    "window is positive" => { v.window.as_mut().unwrap().duration_value = 0; },
    "window unit is known" => { v.window.as_mut().unwrap().unit = 999; },
    "stated limit is positive" => { v.limit = Some(0); },
    "used provenance is known" => { v.used_source = 999; },
    "reservation does not exceed the stated limit" => { v.reserved = 11; },
    "reset time has producer provenance" => { v.resets_at = source_time(1); },
    "retry duration is valid" => { v.retry_after = Some(v1::Duration::default()); }
});
contract_rules!(rate_state_rules, v1::RateLimitState, rate_state(), v, {
    "scope is required" => { v.scope = None; },
    "scope kind is known" => { v.scope_kind = 999; },
    "venue scope has no account" => { v.account = Some(account()); },
    "account scope requires account" => { v.scope_kind = v1::RateLimitScopeKind::Account as i32; },
    "account venue agrees" => { v.scope_kind = v1::RateLimitScopeKind::Account as i32; v.account = Some(v1::AccountIdentity { venue: 2, ..account() }); },
    "operation class is known" => { v.operation_class = 999; },
    "windows are nonempty" => { v.windows.clear(); },
    "windows are valid" => { v.windows[0].kind = 0; },
    "windows have unique kind and duration" => { v.windows.push(rate_window()); },
    "availability is known" => { v.availability = 999; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
contract_rules!(rate_request_rules, v1::GetRateLimitStateRequest, v1::GetRateLimitStateRequest { scope: Some(catalog_scope()), operation_class: None }, v, {
    "scope is required" => { v.scope = None; },
    "scope is valid" => { v.scope.as_mut().unwrap().venue = 0; },
    "optional operation is specified" => { v.operation_class = Some(0); },
    "optional operation is known" => { v.operation_class = Some(999); }
});
contract_rules!(rate_batch_rules, v1::RateLimitStateBatch, v1::RateLimitStateBatch { states: vec![rate_state()] }, v, {
    "states are nonempty" => { v.states.clear(); },
    "states are valid" => { v.states[0].scope = None; }
});
problem_result_rules!(
    rate_result_rules,
    GetRateLimitStateResult,
    get_rate_limit_state_result,
    Batch,
    v1::RateLimitStateBatch {
        states: vec![rate_state()]
    }
);

fn private_scope() -> v1::PrivateStreamScope {
    v1::PrivateStreamScope {
        wallet: v1::WalletKind::Spot as i32,
        market_type: v1::MarketType::Spot as i32,
    }
}
fn private_identity() -> v1::PrivateEventIdentity {
    v1::PrivateEventIdentity {
        producer: namespace().producer,
        stream_epoch: 1,
        private_sequence: 1,
        ..Default::default()
    }
}
fn balance_patch() -> v1::PrivateBalancePatch {
    v1::PrivateBalancePatch {
        free: Some(decimal("1")),
        source_time: source_time(1),
        ..Default::default()
    }
}
fn private_payload() -> v1::PrivateEventPayload {
    v1::PrivateEventPayload {
        payload: Some(v1::private_event_payload::Payload::BalanceUpdate(
            v1::PrivateBalanceUpdate {
                wallet: v1::WalletKind::Spot as i32,
                asset: "BTC".into(),
                patch: Some(balance_patch()),
            },
        )),
    }
}
fn private_status() -> v1::PrivateStreamStatus {
    v1::PrivateStreamStatus {
        account: Some(account()),
        stream_epoch: 1,
        state: v1::PrivateStreamState::Current as i32,
        scopes: vec![private_scope()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(private_scope_rules, v1::PrivateStreamScope, private_scope(), v, {
    "wallet is known" => { v.wallet = 999; },
    "market is known" => { v.market_type = 999; },
    "wallet supports market" => { v.market_type = v1::MarketType::Futures as i32; }
});
contract_rules!(private_subscription_rules, v1::SubscribePrivateStreamRequest, v1::SubscribePrivateStreamRequest {
    context: Some(read_context()), account: Some(account()), scopes: vec![private_scope()], additional_event_kinds: vec![] }, v, {
    "context is required" => { v.context = None; },
    "context is valid" => { v.context.as_mut().unwrap().context = None; },
    "account is required" => { v.account = None; },
    "account matches context" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "scopes are nonempty" => { v.scopes.clear(); },
    "scopes are valid" => { v.scopes[0].wallet = 0; },
    "scopes are unique" => { v.scopes.push(private_scope()); },
    "additional kinds are known" => { v.additional_event_kinds.push(999); },
    "additional kinds are unique" => { v.additional_event_kinds = vec![v1::AdditionalPrivateEventKind::ConditionalOrder as i32; 2]; }
});
contract_rules!(private_identity_rules, v1::PrivateEventIdentity, private_identity(), v, {
    "producer is required" => { v.producer = None; },
    "producer is valid" => { v.producer.as_mut().unwrap().instance_id.clear(); },
    "epoch is nonzero" => { v.stream_epoch = 0; },
    "private sequence is nonzero" => { v.private_sequence = 0; },
    "source sequence is nonzero if present" => { v.source_sequence = Some(0); },
    "venue id is nonempty" => { v.venue_event_id = Some(String::new()); },
    "venue id is trimmed" => { v.venue_event_id = Some(" id".into()); }
});
contract_rules!(private_balance_patch_rules, v1::PrivateBalancePatch, balance_patch(), v, {
    "at least one value is stated" => { v.free = None; },
    "free is canonical" => { v.free = Some(v1::ExactDecimal::default()); },
    "locked is canonical" => { v.locked = Some(v1::ExactDecimal::default()); },
    "total is canonical" => { v.total_balance = Some(v1::ExactDecimal::default()); },
    "wallet balance is canonical" => { v.wallet_balance = Some(v1::ExactDecimal::default()); },
    "available balance is canonical" => { v.available_balance = Some(v1::ExactDecimal::default()); },
    "equity is canonical" => { v.equity = Some(v1::ExactDecimal::default()); },
    "margin balance is canonical" => { v.margin_balance = Some(v1::ExactDecimal::default()); },
    "unrealized profit is canonical" => { v.unrealized_profit = Some(v1::ExactDecimal::default()); },
    "borrowed is canonical" => { v.borrowed = Some(v1::ExactDecimal::default()); },
    "interest is canonical" => { v.interest = Some(v1::ExactDecimal::default()); },
    "net asset is canonical" => { v.net_asset = Some(v1::ExactDecimal::default()); },
    "frozen balance is canonical" => { v.frozen_balance = Some(v1::ExactDecimal::default()); },
    "spot borrow is canonical" => { v.spot_borrow = Some(v1::ExactDecimal::default()); },
    "a stated spot borrow is nonnegative" => { v.spot_borrow = Some(decimal("-1")); },
    "source time is required" => { v.source_time = None; },
    "source time has source provenance" => { v.source_time = Some(timestamp(1, v1::TimestampKind::Receive)); }
});
contract_rules!(private_balance_update_rules, v1::PrivateBalanceUpdate, v1::PrivateBalanceUpdate {
    wallet: v1::WalletKind::Spot as i32, asset: "BTC".into(), patch: Some(balance_patch()) }, v, {
    "wallet is known" => { v.wallet = 999; },
    "asset is nonempty" => { v.asset.clear(); },
    "asset is trimmed" => { v.asset.push(' '); },
    "asset has no controls" => { v.asset = "B\u{0}TC".into(); },
    "patch is required" => { v.patch = None; },
    "patch is valid" => { v.patch.as_mut().unwrap().free = None; }
});
#[test]
fn a_spot_borrow_alone_is_a_balance_patch_and_its_delta_may_be_negative() {
    let only_borrow = v1::PrivateBalancePatch {
        spot_borrow: Some(decimal("0.5")),
        source_time: source_time(1),
        ..Default::default()
    };
    only_borrow.validate_contract().unwrap();
    v1::PrivateBalancePatch {
        spot_borrow: Some(decimal("-0.5")),
        values_are_deltas: true,
        ..only_borrow
    }
    .validate_contract()
    .unwrap();
}
contract_rules!(private_position_patch_rules, v1::PrivatePositionPatch, v1::PrivatePositionPatch {
    instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
    position_side: v1::PositionSide::OneWay as i32, update_time: source_time(1), ..Default::default() }, v, {
    "instrument is required" => { v.instrument = None; },
    "position side is known" => { v.position_side = 999; },
    "quantity is canonical" => { v.quantity = Some(v1::ExactDecimal::default()); },
    "entry is canonical" => { v.entry_price = Some(v1::ExactDecimal::default()); },
    "pnl is canonical" => { v.unrealized_pnl = Some(v1::ExactDecimal::default()); },
    "mark is canonical" => { v.mark_price = Some(v1::ExactDecimal::default()); },
    "liquidation is canonical" => { v.liquidation_price = Some(v1::ExactDecimal::default()); },
    "leverage value is canonical" => { v.leverage_value = Some(v1::ExactDecimal::default()); },
    "margin mode is known" => { v.margin_mode = Some(999); },
    "notional requires origin" => { v.notional = Some(decimal("1")); },
    "origin requires notional" => { v.notional_origin = Some(1); },
    "integer leverage is positive" => { v.leverage = Some(0); },
    "update time is required" => { v.update_time = None; },
    "update time has source provenance" => { v.update_time = Some(timestamp(1, v1::TimestampKind::Receive)); }
});
contract_rules!(private_payload_rules, v1::PrivateEventPayload, private_payload(), v, {
    "payload is required" => { v.payload = None; },
    "balance update is valid" => { v.payload = Some(v1::private_event_payload::Payload::BalanceUpdate(v1::PrivateBalanceUpdate::default())); },
    "position patch is valid" => { v.payload = Some(v1::private_event_payload::Payload::PositionPatch(v1::PrivatePositionPatch::default())); }
});
contract_rules!(private_envelope_rules, v1::PrivateEventEnvelope, v1::PrivateEventEnvelope {
    scope: Some(scope()), market_type: v1::MarketType::Spot as i32, identity: Some(private_identity()),
    receive_timestamp: Some(timestamp(1, v1::TimestampKind::Receive)), payload: Some(private_payload()), ..Default::default() }, v, {
    "scope is required" => { v.scope = None; },
    "scope is valid" => { v.scope.as_mut().unwrap().wallet = 0; },
    "market is known" => { v.market_type = 999; },
    "identity is required" => { v.identity = None; },
    "identity is valid" => { v.identity.as_mut().unwrap().private_sequence = 0; },
    "source timestamp has source provenance" => { v.source_timestamp = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "receive timestamp is required" => { v.receive_timestamp = None; },
    "receive timestamp has receive provenance" => { v.receive_timestamp = source_time(1); },
    "payload is required" => { v.payload = None; },
    "payload is valid" => { v.payload = Some(v1::PrivateEventPayload::default()); },
    "payload wallet agrees" => { v.scope.as_mut().unwrap().wallet = v1::WalletKind::Unified as i32; }
});
contract_rules!(private_status_rules, v1::PrivateStreamStatus, private_status(), v, {
    "account is required" => { v.account = None; },
    "epoch is nonzero" => { v.stream_epoch = 0; },
    "state is known" => { v.state = 999; },
    "scopes are nonempty" => { v.scopes.clear(); },
    "scopes are valid" => { v.scopes[0].wallet = 0; },
    "last sequence is nonzero" => { v.last_private_sequence = Some(0); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); },
    "problem is valid" => { v.problem = Some(v1::Problem::default()); },
    "repair reason is known" => { v.state = v1::PrivateStreamState::Repairing as i32; v.repair_reason = Some(999); },
    "repair reason requires repairing state" => { v.repair_reason = Some(1); }
});
contract_rules!(account_correction_rules, v1::AccountCorrection, v1::AccountCorrection {
    account_scope: Some(scope()), field: "balance".into(), current_value: Some("1".into()),
    corrected_time: source_time(1), observed_at: Some(timestamp(2, v1::TimestampKind::Producer)), ..Default::default() }, v, {
    "account scope is required" => { v.account_scope = None; },
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "field is nonempty" => { v.field.clear(); },
    "field is trimmed" => { v.field.push(' '); },
    "at least one value is present" => { v.current_value = None; },
    "previous time has source or producer provenance" => { v.previous_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "corrected time is required" => { v.corrected_time = None; },
    "corrected time has source or producer provenance" => { v.corrected_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
contract_rules!(additional_private_admission_rules, v1::AdditionalPrivateEventAdmission, v1::AdditionalPrivateEventAdmission {
    kind: v1::AdditionalPrivateEventKind::ConditionalOrder as i32,
    outcome: Some(v1::additional_private_event_admission::Outcome::Accepted(Default::default())) }, v, {
    "kind is specified" => { v.kind = 0; },
    "kind is known" => { v.kind = 999; },
    "outcome is required" => { v.outcome = None; },
    "problem is valid" => { v.outcome = Some(v1::additional_private_event_admission::Outcome::Problem(v1::Problem::default())); }
});
contract_rules!(private_stream_item_rules, v1::PrivateStreamItem, v1::PrivateStreamItem {
    item: Some(v1::private_stream_item::Item::Status(Box::new(private_status()))) }, v, {
    "item is required" => { v.item = None; },
    "status is valid" => { v.item = Some(v1::private_stream_item::Item::Status(Box::default())); },
    "event is valid" => { v.item = Some(v1::private_stream_item::Item::Event(Default::default())); },
    "correction is valid" => { v.item = Some(v1::private_stream_item::Item::Correction(Box::default())); },
    "admission is valid" => { v.item = Some(v1::private_stream_item::Item::AdditionalEventAdmission(v1::AdditionalPrivateEventAdmission::default())); }
});

fn conditional_specification() -> v1::ConditionalOrderSpecification {
    v1::ConditionalOrderSpecification {
        form: Some(v1::conditional_order_specification::Form::PriceTrigger(
            price_trigger(),
        )),
        triggered_legs: vec![conditional_leg("one")],
    }
}
fn conditional_acknowledgement() -> v1::ConditionalOrderAcknowledgement {
    v1::ConditionalOrderAcknowledgement {
        selector: Some(conditional_selector()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        child_orders: vec![order_reference()],
        ..Default::default()
    }
}
contract_rules!(place_conditional_rules, v1::PlaceConditionalOrderRequest, v1::PlaceConditionalOrderRequest {
    mutation: Some(mutation()), account_scope: Some(scope()), instrument: place_order().instrument,
    client_conditional_id: "conditional-1".into(), specification: Some(conditional_specification()) }, v, {
    "mutation is required" => { v.mutation = None; },
    "account scope is required" => { v.account_scope = None; },
    "mutation context matches account" => { v.mutation.as_mut().unwrap().context.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "instrument is required" => { v.instrument = None; },
    "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); },
    "client id is nonempty" => { v.client_conditional_id.clear(); },
    "client id is trimmed" => { v.client_conditional_id.push(' '); },
    "specification is required" => { v.specification = None; },
    "specification is valid" => { v.specification.as_mut().unwrap().triggered_legs.clear(); },
    "leg scope agrees" => { v.specification.as_mut().unwrap().triggered_legs[0].order.as_mut().unwrap().account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "leg instrument agrees" => { v.specification.as_mut().unwrap().triggered_legs[0].order.as_mut().unwrap().instrument = Some(v1::InstrumentIdentity {
        instrument_id: "instrument://binance/spot/ETHUSDT".into(), venue: 1, market_type: 1, venue_symbol: "ETHUSDT".into() }); },
    "leg namespace agrees" => { let leg = v.specification.as_mut().unwrap().triggered_legs[0].order.as_mut().unwrap();
        leg.mutation.as_mut().unwrap().namespace = Some("beta".into()); leg.mutation.as_mut().unwrap().context.as_mut().unwrap().namespace = "beta".into(); }
});
contract_rules!(edit_conditional_rules, v1::EditConditionalOrderRequest, v1::EditConditionalOrderRequest {
    mutation: Some(mutation()), selector: Some(conditional_selector()),
    edit: Some(v1::ConditionalOrderEdit { price: Some(decimal("101")), ..Default::default() }) }, v, {
    "selector is required" => { v.selector = None; },
    "selector is valid" => { v.selector.as_mut().unwrap().id = None; },
    "mutation is required" => { v.mutation = None; },
    "mutation context matches account" => { v.mutation.as_mut().unwrap().context.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "edit is required" => { v.edit = None; },
    "edit changes something" => { v.edit = Some(v1::ConditionalOrderEdit::default()); }
});
contract_rules!(cancel_conditional_rules, v1::CancelConditionalOrderRequest, v1::CancelConditionalOrderRequest {
    mutation: Some(mutation()), selector: Some(conditional_selector()) }, v, {
    "selector is required" => { v.selector = None; },
    "selector is valid" => { v.selector.as_mut().unwrap().id = None; },
    "mutation is required" => { v.mutation = None; },
    "mutation context matches account" => { v.mutation.as_mut().unwrap().context.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); }
});
contract_rules!(conditional_acknowledgement_rules, v1::ConditionalOrderAcknowledgement, conditional_acknowledgement(), v, {
    "selector is required" => { v.selector = None; },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); },
    "parent client id is trimmed" => { v.parent_client_conditional_id = Some(" id".into()); },
    "native status is nonempty" => { v.native_status = Some(String::new()); },
    "source time has source-event provenance" => { v.source_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "child orders are valid" => { v.child_orders[0].instrument = None; },
    "child scope agrees" => { v.child_orders[0].account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "child instrument agrees" => { v.child_orders[0].instrument = Some(v1::InstrumentIdentity { instrument_id: "instrument://binance/spot/ETHUSDT".into(),
        venue: 1, market_type: 1, venue_symbol: "ETHUSDT".into() }); }
});
contract_rules!(conditional_record_rules, v1::ConditionalOrderRecord, v1::ConditionalOrderRecord {
    selector: Some(conditional_selector()), observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default() }, v, {
    "selector is required" => { v.selector = None; },
    "observation is required" => { v.observed_at = None; },
    "native specification is validated" => { v.specification = Some(v1::ConditionalOrderSpecification::default()); }
});
contract_rules!(batch_transport_refusal_rules, v1::BatchItemTransportRefusal, v1::BatchItemTransportRefusal {
    problem: Some(problem()), phase: 1 }, v, {
    "problem is required" => { v.problem = None; },
    "problem is valid" => { v.problem.as_mut().unwrap().error_id = 0; },
    "phase is specified" => { v.phase = 0; },
    "phase is known" => { v.phase = 999; }
});
macro_rules! conditional_result_rules {
    ($name:ident, $ty:ident, $module:ident) => {
        contract_rules!($name, v1::$ty, v1::$ty {
            outcome: Some(v1::$module::Outcome::Acknowledged(conditional_acknowledgement())), ..Default::default()
        }, v, {
            "outcome is required" => { v.outcome = None; },
            "acknowledgement is valid" => { v.outcome = Some(v1::$module::Outcome::Acknowledged(Default::default())); },
            "failure is valid" => { v.outcome = Some(v1::$module::Outcome::Failure(Default::default())); },
            "fills are valid" => { v.fills.push(Default::default()); },
            "refusals are valid" => { v.refused_rows.push(Default::default()); },
            "identity reads are valid" => { v.identity_reads.push(Default::default()); },
            "record problem is valid" => { v.record_problem = Some(v1::Problem::default()); }
        });
    };
}
conditional_result_rules!(
    place_conditional_result_rules,
    PlaceConditionalOrderResult,
    place_conditional_order_result
);
conditional_result_rules!(
    edit_conditional_result_rules,
    EditConditionalOrderResult,
    edit_conditional_order_result
);
contract_rules!(cancel_conditional_result_rules, v1::CancelConditionalOrderResult, v1::CancelConditionalOrderResult {
    outcome: Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(conditional_acknowledgement())) }, v, {
    "outcome is required" => { v.outcome = None; },
    "acknowledgement is valid" => { v.outcome = Some(v1::cancel_conditional_order_result::Outcome::Acknowledged(Default::default())); },
    "failure is valid" => { v.outcome = Some(v1::cancel_conditional_order_result::Outcome::Failure(Default::default())); }
});

macro_rules! native_batch_rules {
    ($name:ident, $request:ident, $item:ident, $order:expr, $item_result:ident, $success:ident, $result:ident, $item_module:ident, $result_module:ident) => {
        #[test]
        fn $name() {
            let item = v1::$item {
                client_item_id: "one".into(),
                request: Some($order),
            };
            item.validate_contract().unwrap();
            let mut invalid = item.clone();
            invalid.client_item_id.clear();
            assert!(invalid.validate_contract().is_err(), "item id nonempty");
            let mut invalid = item.clone();
            invalid.client_item_id.push(' ');
            assert!(invalid.validate_contract().is_err(), "item id trimmed");
            let mut invalid = item.clone();
            invalid.request = None;
            assert!(invalid.validate_contract().is_err(), "request required");
            let request = v1::$request {
                mutation: Some(mutation()),
                account_scope: Some(scope()),
                items: vec![item],
            };
            request.validate_contract().unwrap();
            let mut invalid = request.clone();
            invalid.mutation = None;
            assert!(invalid.validate_contract().is_err(), "mutation required");
            let mut invalid = request.clone();
            invalid.account_scope = None;
            assert!(
                invalid.validate_contract().is_err(),
                "account scope required"
            );
            let mut invalid = request.clone();
            invalid.items.clear();
            assert!(invalid.validate_contract().is_err(), "batch nonempty");
            let mut invalid = request.clone();
            invalid.items = vec![request.items[0].clone(); 1001];
            assert!(invalid.validate_contract().is_err(), "native batch size");
            let mut invalid = request.clone();
            invalid.items.push(request.items[0].clone());
            assert!(invalid.validate_contract().is_err(), "item ids unique");
            let mut invalid = request.clone();
            invalid
                .mutation
                .as_mut()
                .unwrap()
                .context
                .as_mut()
                .unwrap()
                .namespace = "beta".into();
            invalid.mutation.as_mut().unwrap().namespace = Some("beta".into());
            assert!(invalid.validate_contract().is_err(), "leg namespace agrees");
            let answer = v1::$item_result {
                client_item_id: "one".into(),
                outcome: Some(v1::$item_module::Outcome::TransportRefusal(
                    v1::BatchItemTransportRefusal {
                        problem: Some(problem()),
                        phase: 1,
                    },
                )),
            };
            answer.validate_contract().unwrap();
            let mut invalid = answer.clone();
            invalid.outcome = None;
            assert!(
                invalid.validate_contract().is_err(),
                "item outcome required"
            );
            let mut invalid = answer.clone();
            invalid.client_item_id.clear();
            assert!(invalid.validate_contract().is_err(), "result id nonempty");
            let mut invalid = answer.clone();
            invalid.outcome = Some(v1::$item_module::Outcome::Result(Default::default()));
            assert!(invalid.validate_contract().is_err(), "result validated");
            let mut invalid = answer.clone();
            invalid.outcome = Some(v1::$item_module::Outcome::TransportRefusal(
                Default::default(),
            ));
            assert!(
                invalid.validate_contract().is_err(),
                "transport refusal validated"
            );
            let success = v1::$success {
                account_scope: Some(scope()),
                observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
                native_batch_id: None,
                item_results: vec![answer],
            };
            success.validate_contract().unwrap();
            let mut invalid = success.clone();
            invalid.account_scope = None;
            assert!(
                invalid.validate_contract().is_err(),
                "response scope required"
            );
            let mut invalid = success.clone();
            invalid.observed_at = None;
            assert!(
                invalid.validate_contract().is_err(),
                "response observation required"
            );
            let mut invalid = success.clone();
            invalid.observed_at = source_time(1);
            assert!(
                invalid.validate_contract().is_err(),
                "response observation provenance"
            );
            let mut invalid = success.clone();
            invalid.item_results.clear();
            assert!(
                invalid.validate_contract().is_err(),
                "response results nonempty"
            );
            let mut invalid = success.clone();
            invalid.item_results.push(success.item_results[0].clone());
            assert!(invalid.validate_contract().is_err(), "response ids unique");
            let mut invalid = success.clone();
            invalid.item_results = vec![success.item_results[0].clone(); 1001];
            assert!(
                invalid.validate_contract().is_err(),
                "native result batch size"
            );
            let mut invalid = success.clone();
            invalid.native_batch_id = Some(String::new());
            assert!(
                invalid.validate_contract().is_err(),
                "native batch id nonempty"
            );
            v1::$result {
                outcome: Some(v1::$result_module::Outcome::Batch(success)),
            }
            .validate_contract()
            .unwrap();
            v1::$result {
                outcome: Some(v1::$result_module::Outcome::Failure(failure())),
            }
            .validate_contract()
            .unwrap();
            assert!(
                v1::$result::default().validate_contract().is_err(),
                "batch outcome required"
            );
            assert!(
                v1::$result {
                    outcome: Some(v1::$result_module::Outcome::Batch(invalid))
                }
                .validate_contract()
                .is_err(),
                "batch validated"
            );
            assert!(
                v1::$result {
                    outcome: Some(v1::$result_module::Outcome::Failure(Default::default()))
                }
                .validate_contract()
                .is_err(),
                "failure validated"
            );
        }
    };
}
native_batch_rules!(
    place_batch_rules,
    PlaceBatchOrdersRequest,
    BatchPlaceItem,
    place_order(),
    BatchPlaceItemResult,
    BatchPlaceSuccess,
    PlaceBatchOrdersResult,
    batch_place_item_result,
    place_batch_orders_result
);
native_batch_rules!(
    cancel_batch_rules,
    CancelBatchOrdersRequest,
    BatchCancelItem,
    v1::CancelOrderRequest {
        mutation: Some(mutation()),
        order: Some(order_selector()),
    },
    BatchCancelItemResult,
    BatchCancelSuccess,
    CancelBatchOrdersResult,
    batch_cancel_item_result,
    cancel_batch_orders_result
);
native_batch_rules!(
    edit_batch_rules,
    EditBatchOrdersRequest,
    BatchEditItem,
    v1::EditOrderRequest {
        mutation: Some(mutation()),
        order: Some(order_selector()),
        price: Some(decimal("100")),
        quantity: Some(decimal("1")),
        ..Default::default()
    },
    BatchEditItemResult,
    BatchEditSuccess,
    EditBatchOrdersResult,
    batch_edit_item_result,
    edit_batch_orders_result
);

fn position() -> v1::PositionRecord {
    v1::PositionRecord {
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
        position_side: v1::PositionSide::OneWay as i32,
        quantity: Some(decimal("-1")),
        ..Default::default()
    }
}
fn balance() -> v1::BalanceRecord {
    v1::BalanceRecord {
        asset: "BTC".into(),
        balance: Some(v1::balance_record::Balance::Spot(v1::SpotBalance {
            free: Some(decimal("1")),
            locked: Some(decimal("0")),
            total_balance: None,
        })),
        ..Default::default()
    }
}
fn account_snapshot() -> v1::AccountSnapshot {
    v1::AccountSnapshot {
        account_scope: Some(scope()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        permissions: Some(v1::AccountPermissions::default()),
        balances: vec![balance()],
        ..Default::default()
    }
}
macro_rules! balance_decimal_rules {
    ($name:ident, $ty:ident, $valid:expr, {$($required:ident),*}, {$($nonnegative:ident),*}, {$($signed:ident),*}) => {
        #[test]
        fn $name() {
            let valid: v1::$ty = $valid;
            valid.validate_contract().unwrap();
            $(
                let mut invalid = valid.clone(); invalid.$required = None;
                assert!(invalid.validate_contract().is_err(), concat!(stringify!($required), " required"));
            )*
            $(
                let mut invalid = valid.clone(); invalid.$nonnegative = Some(decimal("-1"));
                assert!(invalid.validate_contract().is_err(), concat!(stringify!($nonnegative), " nonnegative"));
                let mut invalid = valid.clone(); invalid.$nonnegative = Some(v1::ExactDecimal::default());
                assert!(invalid.validate_contract().is_err(), concat!(stringify!($nonnegative), " canonical"));
            )*
            $(
                let mut negative = valid.clone(); negative.$signed = Some(decimal("-1"));
                negative.validate_contract().unwrap();
                let mut invalid = valid.clone(); invalid.$signed = Some(v1::ExactDecimal::default());
                assert!(invalid.validate_contract().is_err(), concat!(stringify!($signed), " canonical"));
            )*
        }
    };
}
balance_decimal_rules!(spot_balance_rules, SpotBalance, v1::SpotBalance {free: Some(decimal("0")), locked: Some(decimal("0")), total_balance: None}, {free, locked}, {free, locked}, {});
balance_decimal_rules!(futures_balance_rules, FuturesBalance, v1::FuturesBalance::default(), {}, {wallet_balance, available_balance, margin_balance}, {unrealized_profit});
balance_decimal_rules!(cross_margin_balance_rules, CrossMarginBalance, v1::CrossMarginBalance { free: Some(decimal("0")), locked: Some(decimal("0")), borrowed: Some(decimal("0")), interest: Some(decimal("0")), net_asset: Some(decimal("0")) }, {free, locked, borrowed, interest, net_asset}, {free, locked, borrowed, interest}, {net_asset});
balance_decimal_rules!(unified_balance_rules, UnifiedBalance, v1::UnifiedBalance {wallet_balance: Some(decimal("0")), equity: Some(decimal("0")), ..Default::default()}, {wallet_balance, equity}, {wallet_balance, available_balance, borrowed, spot_borrow}, {equity, unrealized_profit});
balance_decimal_rules!(funding_balance_rules, FundingBalance, v1::FundingBalance {available_balance: Some(decimal("0")), frozen_balance: Some(decimal("0"))}, {available_balance, frozen_balance}, {available_balance, frozen_balance}, {});
balance_decimal_rules!(account_total_decimal_rules, AccountTotals, v1::AccountTotals::default(), {}, {wallet_balance, available_balance, margin_balance, initial_margin, maintenance_margin, margin_ratio}, {unrealized_profit});
contract_rules!(balance_record_rules, v1::BalanceRecord, balance(), v, {
    "asset is nonempty" => { v.asset.clear(); },
    "asset is trimmed" => { v.asset.push(' '); },
    "asset has no controls" => { v.asset = "B\u{0}TC".into(); },
    "freshness is valid" => { v.freshness = Some(v1::AccountFreshness::default()); },
    "balance form is required" => { v.balance = None; },
    "spot balance is valid" => { v.balance = Some(v1::balance_record::Balance::Spot(v1::SpotBalance::default())); },
    "margin balance is valid" => { v.balance = Some(v1::balance_record::Balance::CrossMargin(v1::CrossMarginBalance::default())); },
    "unified balance is valid" => { v.balance = Some(v1::balance_record::Balance::Unified(v1::UnifiedBalance::default())); },
    "funding balance is valid" => { v.balance = Some(v1::balance_record::Balance::Funding(v1::FundingBalance::default())); }
});
contract_rules!(position_record_rules, v1::PositionRecord, position(), v, {
    "freshness is valid" => { v.freshness = Some(v1::AccountFreshness::default()); },
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot)); },
    "side is known" => { v.position_side = 999; },
    "quantity is required" => { v.quantity = None; },
    "entry is nonnegative" => { v.entry_price = Some(decimal("-1")); },
    "mark is nonnegative" => { v.mark_price = Some(decimal("-1")); },
    "liquidation is nonnegative" => { v.liquidation_price = Some(decimal("-1")); },
    "notional is canonical" => { v.notional = Some(v1::ExactDecimal::default()); v.notional_origin = Some(1); },
    "notional needs origin" => { v.notional = Some(decimal("1")); },
    "origin needs notional" => { v.notional_origin = Some(1); },
    "pnl is canonical" => { v.unrealized_pnl = Some(v1::ExactDecimal::default()); },
    "integer leverage is positive" => { v.leverage = Some(0); },
    "decimal leverage is positive" => { v.leverage_value = Some(decimal("0")); },
    "margin mode is known" => { v.margin_mode = Some(999); },
    "update has source provenance" => { v.update_time = Some(timestamp(1, v1::TimestampKind::Receive)); }
});
contract_rules!(account_snapshot_rules, v1::AccountSnapshot, account_snapshot(), v, {
    "freshness is valid" => { v.freshness = Some(v1::AccountFreshness::default()); },
    "scope is required" => { v.account_scope = None; },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); },
    "source update is transaction time" => { v.source_update_time = source_time(1); },
    "permissions are required" => { v.permissions = None; },
    "totals are valid" => { v.totals = Some(v1::AccountTotals { asset: Some(String::new()), ..Default::default() }); },
    "refusals are valid" => { v.refused_rows.push(v1::RowRefusal::default()); },
    "balances are valid" => { v.balances.push(v1::BalanceRecord::default()); },
    "balance assets are unique" => { v.balances.push(balance()); },
    "positions belong to the wallet" => { v.positions.push(position()); }
});
fn freshness() -> v1::AccountFreshness {
    v1::AccountFreshness {
        last_observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(account_freshness_rules, v1::AccountFreshness, freshness(), v, {
    "correction scopes are valid" => { v.correction_scopes.push(v1::FillsCorrectionScope::default()); },
    "value freshness is valid" => { v.values.push(v1::ValueFreshness::default()); },
    "last applied time has source provenance" => { v.last_applied_venue_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "observation is required" => { v.last_observed_at = None; },
    "observation is producer time" => { v.last_observed_at = source_time(1); },
    "corrected time has source or producer provenance" => { v.last_corrected_at = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "correction start is producer time" => { v.correction_start_time = source_time(1); },
    "correction end is producer time" => { v.correction_end_time_exclusive = source_time(1); },
    "record problem is valid" => { v.record_problem = Some(v1::Problem::default()); }
});
contract_rules!(value_freshness_rules, v1::ValueFreshness, v1::ValueFreshness {
    field: "balance".into(), last_observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default() }, v, {
    "field is nonempty" => { v.field.clear(); },
    "field is trimmed" => { v.field.push(' '); },
    "last applied time has source provenance" => { v.last_applied_venue_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "observation is required" => { v.last_observed_at = None; },
    "observation has producer provenance" => { v.last_observed_at = source_time(1); },
    "corrected time has source or producer provenance" => { v.last_corrected_at = Some(timestamp(1, v1::TimestampKind::Receive)); }
});
contract_rules!(fills_correction_scope_rules, v1::FillsCorrectionScope, v1::FillsCorrectionScope {
    account_scope: Some(scope()), instrument: place_order().instrument }, v, {
    "scope is required" => { v.account_scope = None; },
    "instrument is required" => { v.instrument = None; },
    "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); },
    "instrument market fits wallet" => { v.instrument = Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)); }
});
contract_rules!(private_position_update_rules, v1::PrivatePositionUpdate, v1::PrivatePositionUpdate { position: Some(position()) }, v, {
    "position is required" => { v.position = None; },
    "position is valid" => { v.position.as_mut().unwrap().quantity = None; }
});
contract_rules!(private_account_update_rules, v1::PrivateAccountUpdate, v1::PrivateAccountUpdate { snapshot: Some(account_snapshot()) }, v, {
    "snapshot is required" => { v.snapshot = None; },
    "snapshot is valid" => { v.snapshot.as_mut().unwrap().account_scope = None; }
});
contract_rules!(order_batch_rules, v1::OrderRecordBatch, v1::OrderRecordBatch {
    orders: vec![order_record()], observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default() }, v, {
    "freshness is valid" => { v.freshness = Some(Box::default()); },
    "refusals are valid" => { v.refused_rows.push(v1::RowRefusal::default()); },
    "orders are valid" => { v.orders[0].order = None; },
    "order identities are unique" => { v.orders.push(order_record()); },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); }
});

#[test]
fn spot_balance_total_obeys_exact_decimal_wire_rules() {
    let mut value = v1::SpotBalance {
        free: Some(decimal("1")),
        locked: Some(decimal("0")),
        total_balance: Some(decimal("1")),
    };
    value.validate_contract().unwrap();
    value.total_balance = Some(v1::ExactDecimal {
        unscaled: vec![1],
        scale: 17,
    });
    assert!(
        value.validate_contract().is_err(),
        "total_balance exceeds the financial scale"
    );
}

macro_rules! metric_query_rules {
    ($name:ident, $payload:ident, $value_field:ident, $snapshot:ident, $item:ident, $item_module:ident, $batch:ident, $request:ident, $result:ident, $result_module:ident) => {
        #[test]
        fn $name() {
            let payload = v1::$payload {
                $value_field: Some(decimal("1")),
                ..Default::default()
            };
            payload.validate_contract().unwrap();
            let snapshot = v1::$snapshot {
                value: Some(payload),
                receive_timestamp: Some(timestamp(1, v1::TimestampKind::Receive)),
                ..Default::default()
            };
            snapshot.validate_contract().unwrap();
            let mut invalid = snapshot.clone();
            invalid.value = None;
            assert!(invalid.validate_contract().is_err(), "value required");
            let mut invalid = snapshot.clone();
            invalid.value.as_mut().unwrap().$value_field = None;
            assert!(invalid.validate_contract().is_err(), "value valid");
            let mut invalid = snapshot.clone();
            invalid.source_timestamp = Some(timestamp(1, v1::TimestampKind::Receive));
            assert!(invalid.validate_contract().is_err(), "source provenance");
            let mut invalid = snapshot.clone();
            invalid.receive_timestamp = None;
            assert!(
                invalid.validate_contract().is_err(),
                "receive time required"
            );
            let mut invalid = snapshot.clone();
            invalid.receive_timestamp = source_time(1);
            assert!(invalid.validate_contract().is_err(), "receive provenance");
            let identity = instrument(v1::ExiVenue::Binance, v1::MarketType::Futures);
            let item = v1::$item {
                instrument: Some(identity.clone()),
                outcome: Some(v1::$item_module::Outcome::Snapshot(snapshot)),
            };
            item.validate_contract().unwrap();
            let mut invalid = item.clone();
            invalid.instrument = None;
            assert!(invalid.validate_contract().is_err(), "instrument required");
            let mut invalid = item.clone();
            invalid.outcome = None;
            assert!(invalid.validate_contract().is_err(), "outcome required");
            let mut invalid = item.clone();
            invalid.instrument = Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot));
            assert!(
                invalid.validate_contract().is_err(),
                "snapshot is futures only"
            );
            let mut not_observed = item.clone();
            not_observed.outcome = Some(v1::$item_module::Outcome::NotObserved(Default::default()));
            not_observed.validate_contract().unwrap();
            not_observed.instrument = Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot));
            assert!(
                not_observed.validate_contract().is_err(),
                "not observed is futures only"
            );
            let mut failure_item = item.clone();
            failure_item.outcome = Some(v1::$item_module::Outcome::Problem(problem()));
            failure_item.validate_contract().unwrap();
            let batch = v1::$batch {
                items: vec![item.clone()],
            };
            batch.validate_contract().unwrap();
            assert!(
                v1::$batch::default().validate_contract().is_err(),
                "batch nonempty"
            );
            assert!(
                v1::$batch {
                    items: vec![item.clone(), item]
                }
                .validate_contract()
                .is_err(),
                "instruments unique"
            );
            let request = v1::$request {
                instruments: vec![identity.clone()],
            };
            request.validate_contract().unwrap();
            assert!(
                v1::$request::default().validate_contract().is_err(),
                "request nonempty"
            );
            assert!(
                v1::$request {
                    instruments: vec![identity.clone(), identity]
                }
                .validate_contract()
                .is_err(),
                "request instruments unique"
            );
            assert!(
                v1::$request {
                    instruments: vec![v1::InstrumentIdentity::default()]
                }
                .validate_contract()
                .is_err(),
                "request instruments valid"
            );
            v1::$result {
                outcome: Some(v1::$result_module::Outcome::Batch(batch)),
            }
            .validate_contract()
            .unwrap();
            v1::$result {
                outcome: Some(v1::$result_module::Outcome::Problem(problem())),
            }
            .validate_contract()
            .unwrap();
            assert!(
                v1::$result::default().validate_contract().is_err(),
                "result outcome required"
            );
            assert!(
                v1::$result {
                    outcome: Some(v1::$result_module::Outcome::Batch(Default::default()))
                }
                .validate_contract()
                .is_err(),
                "result batch valid"
            );
            assert!(
                v1::$result {
                    outcome: Some(v1::$result_module::Outcome::Problem(Default::default()))
                }
                .validate_contract()
                .is_err(),
                "result problem valid"
            );
        }
    };
}
metric_query_rules!(
    funding_query_rules,
    FundingRatePayload,
    rate,
    FundingRateSnapshot,
    FundingRateQueryItem,
    funding_rate_query_item,
    FundingRateBatch,
    GetFundingRatesRequest,
    GetFundingRatesResult,
    get_funding_rates_result
);
metric_query_rules!(
    open_interest_query_rules,
    OpenInterestPayload,
    open_interest,
    OpenInterestSnapshot,
    OpenInterestQueryItem,
    open_interest_query_item,
    OpenInterestBatch,
    GetOpenInterestRequest,
    GetOpenInterestResult,
    get_open_interest_result
);

fn mark_candle(open_ms: i64) -> v1::HistoricalMarkPriceKline {
    v1::HistoricalMarkPriceKline {
        open_time: source_time(open_ms),
        close_time: source_time(open_ms + 59999),
        open: Some(decimal("100")),
        high: Some(decimal("102")),
        low: Some(decimal("99")),
        close: Some(decimal("101")),
    }
}
fn mark_page() -> v1::HistoricalMarkPriceKlinePage {
    v1::HistoricalMarkPriceKlinePage {
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
        klines: vec![mark_candle(0), mark_candle(60000)],
        observed_at: Some(timestamp(120000, v1::TimestampKind::Receive)),
        continuation: None,
    }
}
contract_rules!(historical_mark_kline_rules, v1::HistoricalMarkPriceKline, mark_candle(0), v, {
    "open time is required" => { v.open_time = None; },
    "close time is required" => { v.close_time = None; },
    "open time is source time" => { v.open_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "close time is source or derived time" => { v.close_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "window is ordered" => { v.close_time = v.open_time; },
    "open is required" => { v.open = None; },
    "high is required" => { v.high = None; },
    "low is required" => { v.low = None; },
    "close is required" => { v.close = None; },
    "open is positive" => { v.open = Some(decimal("0")); },
    "high is positive" => { v.high = Some(decimal("0")); },
    "low is positive" => { v.low = Some(decimal("0")); },
    "close is positive" => { v.close = Some(decimal("0")); }
});
contract_rules!(historical_mark_page_validation, v1::HistoricalMarkPriceKlinePage, mark_page(), v, {
    "instrument is required" => { v.instrument = None; },
    "candles are valid" => { v.klines[0].open = None; },
    "candles are ordered" => { v.klines.reverse(); },
    "candle identities are unique" => { v.klines[1] = v.klines[0].clone(); },
    "continuation is valid" => { v.continuation = Some(Default::default()); },
    "continuation follows last candle" => { v.continuation = Some(v1::HistoricalKlineContinuation {
        next_open_time: source_time(60000), query_fingerprint_sha256: vec![0; 32] }); },
    "nonempty page has observation" => { v.observed_at = None; },
    "observation has receive provenance" => { v.observed_at = source_time(1); }
});
problem_result_rules!(
    historical_mark_result_rules,
    HistoricalMarkPriceKlineResult,
    historical_mark_price_kline_result,
    Page,
    mark_page()
);
fn funding_identity() -> v1::HistoricalFundingRateIdentity {
    v1::HistoricalFundingRateIdentity {
        funding_time: source_time(0),
        rate_type: Some("settlement".into()),
    }
}
fn funding_continuation() -> v1::HistoricalFundingRateContinuation {
    v1::HistoricalFundingRateContinuation {
        start_time: source_time(0),
        end_time_exclusive: source_time(120000),
        query_fingerprint_sha256: vec![0; 32],
        boundary_rows: vec![funding_identity()],
    }
}
fn funding_rate() -> v1::HistoricalFundingRate {
    v1::HistoricalFundingRate {
        funding_time: source_time(0),
        rate: Some(decimal("-0.001")),
        ..Default::default()
    }
}
fn funding_page() -> v1::HistoricalFundingRatePage {
    v1::HistoricalFundingRatePage {
        instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)),
        rates: vec![funding_rate()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Receive)),
        continuation: None,
    }
}
contract_rules!(historical_funding_identity_rules, v1::HistoricalFundingRateIdentity, funding_identity(), v, {
    "funding time is required" => { v.funding_time = None; },
    "funding time has source-event provenance" => { v.funding_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "stated type is nonempty" => { v.rate_type = Some(String::new()); },
    "stated type is trimmed" => { v.rate_type = Some(" settlement".into()); }
});
contract_rules!(historical_funding_continuation_rules, v1::HistoricalFundingRateContinuation, funding_continuation(), v, {
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_exclusive = None; },
    "start is source-event time" => { v.start_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "end is source-event time" => { v.end_time_exclusive = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "window is ordered" => { v.end_time_exclusive = v.start_time; },
    "query identity has 32 bytes" => { v.query_fingerprint_sha256.pop(); },
    "boundary rows are valid" => { v.boundary_rows[0].funding_time = None; },
    "boundary rows are inside inclusive start" => { v.boundary_rows[0].funding_time = source_time(-1); },
    "boundary rows are before exclusive end" => { v.boundary_rows[0].funding_time = source_time(120000); },
    "boundary rows are unique" => { v.boundary_rows.push(funding_identity()); }
});
contract_rules!(historical_funding_rate_rules, v1::HistoricalFundingRate, funding_rate(), v, {
    "funding time is required" => { v.funding_time = None; },
    "funding time is source-event time" => { v.funding_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "rate is required" => { v.rate = None; },
    "rate is canonical" => { v.rate = Some(v1::ExactDecimal::default()); },
    "mark is positive" => { v.mark_price = Some(decimal("0")); },
    "type is nonempty" => { v.rate_type = Some(String::new()); },
    "type is trimmed" => { v.rate_type = Some(" type".into()); },
    "stated interval is positive" => { v.interval_ms = Some(0); }
});
contract_rules!(historical_funding_page_rules, v1::HistoricalFundingRatePage, funding_page(), v, {
    "instrument is required" => { v.instrument = None; },
    "rates are valid" => { v.rates[0].rate = None; },
    "same-time same-type duplicates refuse" => { v.rates.push(funding_rate()); },
    "rates are oldest first" => { v.rates.push(v1::HistoricalFundingRate { funding_time: source_time(-1), ..funding_rate() }); },
    "continuation is valid" => { v.continuation = Some(Default::default()); },
    "observation is required" => { v.observed_at = None; },
    "observation is receive time" => { v.observed_at = source_time(1); }
});
problem_result_rules!(
    historical_funding_result_rules,
    HistoricalFundingRateResult,
    historical_funding_rate_result,
    Page,
    funding_page()
);
contract_rules!(historical_funding_request_rules, v1::HistoricalFundingRateRequest, v1::HistoricalFundingRateRequest {
    instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)), start_time: source_time(0),
    end_time_exclusive: source_time(120000), page_size: 1, demand_class: v1::DemandClass::Ordinary as i32, continuation: None }, v, {
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot)); },
    "demand is known" => { v.demand_class = 999; },
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_exclusive = None; },
    "window is ordered" => { v.end_time_exclusive = v.start_time; },
    "page size is positive" => { v.page_size = 0; },
    "page size is within wire maximum" => { v.page_size = 1001; },
    "continuation is valid" => { v.continuation = Some(Default::default()); },
    "continuation cannot widen start" => { v.continuation = Some(v1::HistoricalFundingRateContinuation { start_time: source_time(-1), ..funding_continuation() }); },
    "continuation cannot widen end" => { v.continuation = Some(v1::HistoricalFundingRateContinuation { end_time_exclusive: source_time(120001), ..funding_continuation() }); }
});
contract_rules!(historical_mark_request_validation, v1::HistoricalMarkPriceKlineRequest, v1::HistoricalMarkPriceKlineRequest {
    instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Futures)), interval: "1m".into(),
    start_time: source_time(0), end_time_exclusive: source_time(120000), page_size: 1,
    demand_class: v1::DemandClass::Ordinary as i32, continuation: None }, v, {
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot)); },
    "demand is known" => { v.demand_class = 999; },
    "interval is nonempty" => { v.interval.clear(); },
    "interval is trimmed" => { v.interval.push(' '); },
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_exclusive = None; },
    "window is ordered" => { v.end_time_exclusive = v.start_time; },
    "page size is positive" => { v.page_size = 0; },
    "page size obeys wire maximum" => { v.page_size = 1001; },
    "continuation is valid" => { v.continuation = Some(Default::default()); },
    "next open is strictly after start" => { v.continuation = Some(v1::HistoricalKlineContinuation { next_open_time: source_time(0), query_fingerprint_sha256: vec![0; 32] }); },
    "next open is strictly before end" => { v.continuation = Some(v1::HistoricalKlineContinuation { next_open_time: source_time(120000), query_fingerprint_sha256: vec![0; 32] }); }
});

fn public_session() -> v1::PublicSessionFact {
    v1::PublicSessionFact {
        venue: 1,
        market_type: 1,
        session_id: 1,
        route: "book".into(),
        connection_epoch: 1,
        state: v1::PublicSessionState::Connected as i32,
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(public_session_rules, v1::PublicSessionFact, public_session(), v, {
    "venue is known" => { v.venue = 999; },
    "market is known" => { v.market_type = 999; },
    "session id is nonzero" => { v.session_id = 0; },
    "route is nonempty" => { v.route.clear(); },
    "route is trimmed" => { v.route.push(' '); },
    "epoch is nonzero" => { v.connection_epoch = 0; },
    "state is known" => { v.state = 999; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); },
    "problem is valid" => { v.problem = Some(v1::Problem::default()); }
});
contract_rules!(containment_fact_rules, v1::TransportContainmentFact, v1::TransportContainmentFact {
    origin: "http://127.0.0.1:8080".into(), incident_id: "incident".into(), state: v1::TransportContainmentState::Open as i32,
    opened_at: Some(timestamp(1, v1::TimestampKind::Producer)), next_probe_at: Some(timestamp(2, v1::TimestampKind::Producer)),
    last_failure_phase: 1, failed_count: 1, observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default() }, v, {
    "origin is HTTP authority" => { v.origin = "ftp://localhost".into(); },
    "origin has no path" => { v.origin.push('/'); },
    "incident is nonempty" => { v.incident_id.clear(); },
    "incident is trimmed" => { v.incident_id.push(' '); },
    "state is known" => { v.state = 999; },
    "opened time is required" => { v.opened_at = None; },
    "opened time has producer provenance" => { v.opened_at = source_time(1); },
    "open state has probe time" => { v.next_probe_at = None; },
    "recovered state has no probe time" => { v.state = v1::TransportContainmentState::Recovered as i32; },
    "probe time has producer provenance" => { v.next_probe_at = source_time(1); },
    "failure phase is known" => { v.last_failure_phase = 999; },
    "failure count is nonzero" => { v.failed_count = 0; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
contract_rules!(venue_deferral_rules, v1::VenueDeferralFact, v1::VenueDeferralFact {
    venue: 1, market_type: 1, scope: v1::VenueDeferralScope::Public as i32, venue_evidence: "429".into(),
    observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), expires_at: Some(timestamp(2, v1::TimestampKind::Producer)),
    ..Default::default() }, v, {
    "venue is known" => { v.venue = 999; },
    "market is known" => { v.market_type = 999; },
    "scope is known" => { v.scope = 999; },
    "public deferral has no authenticated origin" => { v.origin = Some("http://127.0.0.1".into()); },
    "authenticated deferral names origin" => { v.scope = v1::VenueDeferralScope::Origin as i32; },
    "order count names account" => { v.scope = v1::VenueDeferralScope::OrderCount as i32; v.origin = Some("http://127.0.0.1".into()); },
    "other scopes have no account" => { v.account = Some(account()); },
    "evidence is nonempty" => { v.venue_evidence.clear(); },
    "evidence is trimmed" => { v.venue_evidence.push(' '); },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); },
    "expiry is required" => { v.expires_at = None; },
    "expiry is producer time" => { v.expires_at = source_time(1); }
});
contract_rules!(consumer_stream_fact_rules, v1::ConsumerStreamFact, v1::ConsumerStreamFact {
    stream_id: 1, kind: v1::ConsumerStreamKind::MarketData as i32, client_id: "core".into(),
    opened_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default() }, v, {
    "stream id is nonzero" => { v.stream_id = 0; },
    "kind is known" => { v.kind = 999; },
    "client id is nonempty" => { v.client_id.clear(); },
    "client id is trimmed" => { v.client_id.push(' '); },
    "consumer is nonempty when present" => { v.consumer = Some(String::new()); },
    "demand class is known if specified" => { v.demand_class = 999; },
    "opened time is required" => { v.opened_at = None; },
    "opened time is producer time" => { v.opened_at = source_time(1); },
    "closed time is producer time" => { v.closed_at = source_time(1); },
    "admissions are valid" => { v.admissions.push(v1::FeedAdmissionResult::default()); },
    "only books name an instrument" => { v.instrument = place_order().instrument; },
    "books require an instrument" => { v.kind = v1::ConsumerStreamKind::Book as i32; },
    "only private streams name an account" => { v.account = Some(account()); },
    "private streams require an account" => { v.kind = v1::ConsumerStreamKind::PrivateEvents as i32; },
    "only private streams have private scopes" => { v.private_scopes.push(private_scope()); }
});
contract_rules!(private_sources_stopped_rules, v1::PrivateSourcesStopped, v1::PrivateSourcesStopped {
    account: Some(account()), observed_at: Some(timestamp(1, v1::TimestampKind::Producer)) }, v, {
    "account is required" => { v.account = None; },
    "account is valid" => { v.account.as_mut().unwrap().venue = 0; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
fn current_facts_sent() -> v1::CurrentTransportFactsSent {
    v1::CurrentTransportFactsSent {
        sent_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        producer: namespace().producer,
    }
}
contract_rules!(current_facts_sent_rules, v1::CurrentTransportFactsSent, current_facts_sent(), v, {
    "sent time is required" => { v.sent_at = None; },
    "sent time has producer provenance" => { v.sent_at = source_time(1); },
    "producer is required" => { v.producer = None; },
    "producer is valid" => { v.producer.as_mut().unwrap().instance_id.clear(); }
});
contract_rules!(transport_fact_item_rules, v1::TransportFactItem, v1::TransportFactItem {
    item: Some(v1::transport_fact_item::Item::CurrentFactsSent(current_facts_sent())) }, v, {
    "item is required" => { v.item = None; },
    "public session is valid" => { v.item = Some(v1::transport_fact_item::Item::PublicSession(Default::default())); },
    "private source is valid" => { v.item = Some(v1::transport_fact_item::Item::PrivateSource(Default::default())); },
    "containment is valid" => { v.item = Some(v1::transport_fact_item::Item::Containment(Default::default())); },
    "deferral is valid" => { v.item = Some(v1::transport_fact_item::Item::Deferral(Default::default())); },
    "consumer stream is valid" => { v.item = Some(v1::transport_fact_item::Item::ConsumerStream(Default::default())); },
    "current facts marker is valid" => { v.item = Some(v1::transport_fact_item::Item::CurrentFactsSent(Default::default())); },
    "credential generation is valid" => { v.item = Some(v1::transport_fact_item::Item::Credential(Default::default())); },
    "private stop is valid" => { v.item = Some(v1::transport_fact_item::Item::PrivateSourcesStopped(Default::default())); }
});

fn futures_scope() -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        wallet: v1::WalletKind::Futures as i32,
        ..scope()
    }
}
fn private_continuation() -> v1::PrivateHistoryContinuation {
    v1::PrivateHistoryContinuation {
        start_time: source_time(0),
        end_time_exclusive: source_time(120000),
        query_fingerprint_sha256: vec![0; 32],
        native_cursor: vec![],
        boundary_native_ids: vec![],
    }
}
contract_rules!(private_history_continuation_rules, v1::PrivateHistoryContinuation, private_continuation(), v, {
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_exclusive = None; },
    "window is ordered" => { v.end_time_exclusive = v.start_time; },
    "query identity has 32 bytes" => { v.query_fingerprint_sha256.pop(); },
    "boundary ids fit native page maximum" => { v.boundary_native_ids = (0..1001).map(|i| i.to_string()).collect(); },
    "boundary ids are nonempty" => { v.boundary_native_ids.push(String::new()); },
    "boundary ids are trimmed" => { v.boundary_native_ids.push(" id".into()); },
    "boundary ids are unique" => { v.boundary_native_ids = vec!["id".into(); 2]; }
});
macro_rules! private_history_request_rules {
    ($name:ident, $ty:ident) => {
        contract_rules!($name, v1::$ty, v1::$ty {
            context: Some(read_context()), account_scope: Some(scope()), instrument: place_order().instrument,
            start_time: source_time(0), end_time_exclusive: source_time(120000), page_size: 1, ..Default::default()
        }, v, {
            "scope is required" => { v.account_scope = None; },
            "context is required" => { v.context = None; },
            "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
            "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); },
            "page size is positive" => { v.page_size = 0; },
            "page size fits native maximum" => { v.page_size = 1001; },
            "native kinds are nonempty" => { v.native_kinds.push(String::new()); },
            "native kinds are trimmed" => { v.native_kinds.push(" kind".into()); },
            "native kinds are unique" => { v.native_kinds = vec!["kind".into(); 2]; },
            "start is required" => { v.start_time = None; },
            "end is required" => { v.end_time_exclusive = None; },
            "window is ordered" => { v.end_time_exclusive = v.start_time.clone(); },
            "continuation is valid" => { v.continuation = Some(Default::default()); },
            "continuation binds query" => { v.continuation = Some(private_continuation()); },
            "continuation cannot widen start" => { v.continuation = Some(v1::PrivateHistoryContinuation { start_time: source_time(-1), query_fingerprint_sha256: v.query_fingerprint(), ..private_continuation() }); },
            "continuation cannot widen end" => { v.continuation = Some(v1::PrivateHistoryContinuation { end_time_exclusive: source_time(120001), query_fingerprint_sha256: v.query_fingerprint(), ..private_continuation() }); }
        });
    };
}
private_history_request_rules!(
    conditional_history_request_rules,
    GetConditionalOrdersRequest
);
private_history_request_rules!(order_history_request_rules, GetOrderHistoryRequest);
private_history_request_rules!(position_history_request_rules, GetPositionHistoryRequest);
private_history_request_rules!(ledger_history_request_rules, GetAccountLedgerRequest);
fn position_history() -> v1::PositionHistoryRecord {
    v1::PositionHistoryRecord {
        account_scope: Some(futures_scope()),
        instrument: position().instrument,
        native_id: "position-1".into(),
        native_kind: "closed".into(),
        source_time: source_time(1),
        ..Default::default()
    }
}
fn ledger_record() -> v1::AccountLedgerRecord {
    v1::AccountLedgerRecord {
        account_scope: Some(scope()),
        native_id: "entry-1".into(),
        native_kind: "fee".into(),
        asset: "BTC".into(),
        signed_amount: Some(decimal("-1")),
        source_time: source_time(1),
        ..Default::default()
    }
}
contract_rules!(position_history_record_rules, v1::PositionHistoryRecord, position_history(), v, {
    "scope is required" => { v.account_scope = None; },
    "instrument is required" => { v.instrument = None; },
    "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Futures)); },
    "native id is nonempty" => { v.native_id.clear(); },
    "native kind is trimmed" => { v.native_kind.push(' '); },
    "source time is required" => { v.source_time = None; },
    "source time has source-event provenance" => { v.source_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "position is valid" => { v.position = Some(v1::PositionRecord::default()); },
    "position instrument agrees" => { v.position = Some(v1::PositionRecord {
        instrument: Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Futures)), ..position() }); },
    "entry is canonical" => { v.entry_price = Some(v1::ExactDecimal::default()); },
    "exit is canonical" => { v.exit_price = Some(v1::ExactDecimal::default()); },
    "quantity is valid" => { v.quantity = Some(v1::HistoricalQuantity::default()); },
    "pnl needs settlement asset" => { v.realized_pnl = Some(decimal("-1")); },
    "fee needs fee asset" => { v.fee = Some(decimal("1")); },
    "settlement asset is valid" => { v.settlement_asset = Some(String::new()); },
    "fee asset is valid" => { v.fee_asset = Some(" BTC".into()); }
});
contract_rules!(ledger_record_rules, v1::AccountLedgerRecord, ledger_record(), v, {
    "scope is required" => { v.account_scope = None; },
    "native id is nonempty" => { v.native_id.clear(); },
    "native id is trimmed" => { v.native_id.push(' '); },
    "native kind is nonempty" => { v.native_kind.clear(); },
    "native kind is trimmed" => { v.native_kind.push(' '); },
    "asset is valid" => { v.asset.clear(); },
    "amount is required" => { v.signed_amount = None; },
    "amount is canonical" => { v.signed_amount = Some(v1::ExactDecimal::default()); },
    "source time is required" => { v.source_time = None; },
    "source time has source-event provenance" => { v.source_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "order correlation is trimmed" => { v.order_id = Some(" id".into()); },
    "transfer correlation is nonempty" => { v.transfer_id = Some(String::new()); },
    "funding correlation is nonempty" => { v.funding_id = Some(String::new()); }
});
macro_rules! private_page_rules {
    ($name:ident, $ty:ident, $scope:expr, $row:expr) => {
        contract_rules!($name, v1::$ty, v1::$ty { account_scope: Some($scope),
            records: vec![$row], observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default()
        }, v, {
            "scope is required" => { v.account_scope = None; },
            "observation is required" => { v.observed_at = None; },
            "observation has producer provenance" => { v.observed_at = source_time(1); },
            "records fit native page maximum" => { v.records = vec![$row; 1001]; },
            "records are valid" => { v.records.push(Default::default()); },
            "record account scope agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
            "refusals are valid" => { v.refused_rows.push(v1::RowRefusal::default()); },
            "continuation is valid" => { v.continuation = Some(Default::default()); },
            "freshness is valid" => { v.freshness = Some(Default::default()); }
        });
    };
}
private_page_rules!(
    order_history_page_rules,
    OrderHistoryPage,
    scope(),
    order_record()
);
private_page_rules!(
    position_history_page_rules,
    PositionHistoryPage,
    futures_scope(),
    position_history()
);
private_page_rules!(
    ledger_history_page_rules,
    AccountLedgerPage,
    scope(),
    ledger_record()
);
private_page_rules!(
    conditional_history_page_rules,
    ConditionalOrderPage,
    scope(),
    v1::ConditionalOrderRecord {
        selector: Some(conditional_selector()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
);
macro_rules! failure_result_rules {
    ($name:ident, $ty:ident, $module:ident, $variant:ident, $value:expr $(, $field:ident: $field_value:expr)*) => {
        #[test]
        fn $name() {
            let valid = v1::$ty { outcome: Some(v1::$module::Outcome::$variant($value)), $($field: $field_value,)* };
            valid.validate_contract().unwrap();
            let mut failed = valid.clone(); failed.outcome = Some(v1::$module::Outcome::Failure(Default::default()));
            if let Some(v1::$module::Outcome::Failure(value)) = failed.outcome.as_mut() {
                value.failure = failure().failure;
            }
            failed.validate_contract().unwrap();
            assert!(v1::$ty::default().validate_contract().is_err(), "outcome required");
            let mut invalid = valid.clone(); invalid.outcome = Some(v1::$module::Outcome::$variant(Default::default()));
            assert!(invalid.validate_contract().is_err(), "success validated");
            let mut invalid = valid; invalid.outcome = Some(v1::$module::Outcome::Failure(Default::default()));
            assert!(invalid.validate_contract().is_err(), "failure validated");
        }
    };
}
failure_result_rules!(
    conditional_history_result_rules,
    GetConditionalOrdersResult,
    get_conditional_orders_result,
    Page,
    v1::ConditionalOrderPage {
        account_scope: Some(scope()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
);
failure_result_rules!(
    order_history_result_rules,
    GetOrderHistoryResult,
    get_order_history_result,
    Page,
    v1::OrderHistoryPage {
        account_scope: Some(scope()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
);
failure_result_rules!(
    position_history_result_rules,
    GetPositionHistoryResult,
    get_position_history_result,
    Page,
    v1::PositionHistoryPage {
        account_scope: Some(futures_scope()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
);
failure_result_rules!(
    ledger_history_result_rules,
    GetAccountLedgerResult,
    get_account_ledger_result,
    Page,
    v1::AccountLedgerPage {
        account_scope: Some(scope()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
);
fn api_information() -> v1::ApiKeyInformation {
    v1::ApiKeyInformation {
        account: Some(account()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(api_information_request_rules, v1::GetApiKeyInformationRequest, v1::GetApiKeyInformationRequest {
    context: Some(read_context()), account: Some(account()), credential_generation: None }, v, {
    "context is required" => { v.context = None; },
    "account is required" => { v.account = None; },
    "account matches context" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "generation is nonzero if present" => { v.credential_generation = Some(0); }
});
contract_rules!(api_permission_rules, v1::ApiKeyPermissionObservation, v1::ApiKeyPermissionObservation {
    permission: v1::ApiKeyPermission::Read as i32, enabled: true, native_permission: None }, v, {
    "permission is specified" => { v.permission = 0; },
    "permission is known" => { v.permission = 999; },
    "native permission is nonempty" => { v.native_permission = Some(String::new()); },
    "native permission is trimmed" => { v.native_permission = Some(" read".into()); }
});
contract_rules!(api_information_rules, v1::ApiKeyInformation, api_information(), v, {
    "account is required" => { v.account = None; },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); },
    "permissions are valid" => { v.permissions.push(v1::ApiKeyPermissionObservation::default()); },
    "permissions are unique" => { v.permissions = vec![v1::ApiKeyPermissionObservation { permission: 1, ..Default::default() }; 2]; },
    "expiry is valid" => { v.expires_at = Some(v1::Timestamp::default()); },
    "status is trimmed" => { v.native_status = Some(" active".into()); },
    "key id is nonempty" => { v.native_key_id = Some(String::new()); }
});
failure_result_rules!(
    api_information_result_rules,
    GetApiKeyInformationResult,
    get_api_key_information_result,
    Information,
    api_information()
);
fn sub_account() -> v1::SubAccountRecord {
    v1::SubAccountRecord {
        account: Some(account()),
        ..Default::default()
    }
}
fn sub_page() -> v1::SubAccountPage {
    v1::SubAccountPage {
        master_account: Some(account()),
        records: vec![sub_account()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(subaccount_request_rules, v1::GetSubAccountsRequest, v1::GetSubAccountsRequest {
    context: Some(read_context()), master_account: Some(account()), page_size: 1, continuation: None }, v, {
    "context is required" => { v.context = None; },
    "master account is required" => { v.master_account = None; },
    "master account matches context" => { v.master_account.as_mut().unwrap().account_uid = "other".into(); },
    "page size is positive" => { v.page_size = 0; },
    "page size fits native maximum" => { v.page_size = 1001; },
    "continuation is valid" => { v.continuation = Some(Default::default()); },
    "continuation binds query" => { v.continuation = Some(v1::SubAccountContinuation { native_cursor: vec![1], query_fingerprint_sha256: vec![0; 32] }); }
});
contract_rules!(subaccount_continuation_rules, v1::SubAccountContinuation, v1::SubAccountContinuation {
    native_cursor: vec![1], query_fingerprint_sha256: vec![0; 32] }, v, {
    "cursor is nonempty" => { v.native_cursor.clear(); },
    "query identity has 32 bytes" => { v.query_fingerprint_sha256.pop(); }
});
contract_rules!(subaccount_record_rules, v1::SubAccountRecord, sub_account(), v, {
    "account is required" => { v.account = None; },
    "account is valid" => { v.account.as_mut().unwrap().venue = 0; },
    "creation time is valid" => { v.created_at = Some(v1::Timestamp::default()); },
    "native status is nonempty" => { v.native_status = Some(String::new()); },
    "native status is trimmed" => { v.native_status = Some(" active".into()); }
});
contract_rules!(subaccount_page_rules, v1::SubAccountPage, sub_page(), v, {
    "master account is required" => { v.master_account = None; },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); },
    "records fit native page maximum" => { v.records = vec![sub_account(); 1001]; },
    "records are valid" => { v.records.push(v1::SubAccountRecord::default()); },
    "record venue agrees" => { v.records[0].account.as_mut().unwrap().venue = 2; },
    "continuation is valid" => { v.continuation = Some(Default::default()); }
});
failure_result_rules!(
    subaccount_result_rules,
    GetSubAccountsResult,
    get_sub_accounts_result,
    Page,
    sub_page()
);

fn account_configuration() -> v1::AccountConfiguration {
    v1::AccountConfiguration {
        account_scope: Some(futures_scope()),
        source: "venue".into(),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(get_account_configuration_rules, v1::GetAccountConfigurationRequest,
    v1::GetAccountConfigurationRequest { context: Some(read_context()), account_scope: Some(futures_scope()), instrument: position().instrument }, v, {
    "scope is required" => { v.account_scope = None; },
    "wallet is futures or unified" => { v.account_scope = Some(scope()); },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Futures)); },
    "context is required" => { v.context = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); }
});
contract_rules!(account_configuration_rules, v1::AccountConfiguration, account_configuration(), v, {
    "scope is required" => { v.account_scope = None; },
    "wallet is futures or unified" => { v.account_scope = Some(scope()); },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Futures)); },
    "position mode is known" => { v.position_mode = Some(999); },
    "margin mode is known" => { v.margin_mode = Some(999); },
    "long leverage is positive" => { v.long_leverage = Some(decimal("0")); },
    "short leverage is positive" => { v.short_leverage = Some(decimal("-1")); },
    "source is nonempty" => { v.source.clear(); },
    "source is trimmed" => { v.source.push(' '); },
    "native margin mode is nonempty" => { v.native_margin_mode = Some(String::new()); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
contract_rules!(apply_account_configuration_rules, v1::ApplyAccountConfigurationRequest,
    v1::ApplyAccountConfigurationRequest { mutation: Some(mutation()), account_scope: Some(futures_scope()),
        setting: Some(v1::apply_account_configuration_request::Setting::Leverage(v1::AccountLeverageSetting {
            instrument: position().instrument, long_leverage: Some(decimal("2")), short_leverage: Some(decimal("2")) })) }, v, {
    "setting is required" => { v.setting = None; },
    "scope is required" => { v.account_scope = None; },
    "wallet is futures or unified" => { v.account_scope = Some(scope()); },
    "mutation is required" => { v.mutation = None; },
    "mutation context is required" => { v.mutation.as_mut().unwrap().context = None; },
    "mutation account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "leverage setting needs instrument" => { v.setting = Some(v1::apply_account_configuration_request::Setting::Leverage(v1::AccountLeverageSetting {
        instrument: None, long_leverage: Some(decimal("2")), short_leverage: Some(decimal("2")) })); },
    "leverage needs both sides" => { v.setting = Some(v1::apply_account_configuration_request::Setting::Leverage(v1::AccountLeverageSetting {
        instrument: position().instrument, long_leverage: None, short_leverage: Some(decimal("2")) })); },
    "short leverage is positive" => { v.setting = Some(v1::apply_account_configuration_request::Setting::Leverage(v1::AccountLeverageSetting {
        instrument: position().instrument, long_leverage: Some(decimal("2")), short_leverage: Some(decimal("0")) })); },
    "margin setting is known" => { v.setting = Some(v1::apply_account_configuration_request::Setting::MarginMode(v1::AccountMarginModeSetting { margin_mode: 999, ..Default::default() })); },
    "position setting is known" => { v.setting = Some(v1::apply_account_configuration_request::Setting::PositionMode(v1::AccountPositionModeSetting { position_mode: 999, ..Default::default() })); }
});
fn configuration_ack() -> v1::AccountConfigurationAcknowledgement {
    v1::AccountConfigurationAcknowledgement {
        account_scope: Some(futures_scope()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(account_configuration_ack_rules, v1::AccountConfigurationAcknowledgement, configuration_ack(), v, {
    "scope is required" => { v.account_scope = None; },
    "wallet is futures or unified" => { v.account_scope = Some(scope()); },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "venue code is nonempty" => { v.venue_code = Some(String::new()); },
    "venue message is trimmed" => { v.venue_message = Some(" accepted".into()); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
failure_result_rules!(
    get_account_configuration_result_rules,
    GetAccountConfigurationResult,
    get_account_configuration_result,
    Configuration,
    account_configuration()
);
failure_result_rules!(
    apply_account_configuration_result_rules,
    ApplyAccountConfigurationResult,
    apply_account_configuration_result,
    Acknowledged,
    configuration_ack()
);
contract_rules!(get_derivatives_configuration_rules, v1::GetDerivativesConfigurationRequest,
    v1::GetDerivativesConfigurationRequest { context: Some(read_context()), account_scope: Some(futures_scope()), instrument: position().instrument }, v, {
    "context is required" => { v.context = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "scope is required" => { v.account_scope = None; },
    "wallet is futures" => { v.account_scope = Some(scope()); },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Futures)); }
});
contract_rules!(set_leverage_rules, v1::SetLeverageRequest, v1::SetLeverageRequest {
    mutation: Some(mutation()), account_scope: Some(futures_scope()), instrument: position().instrument,
    setting: Some(v1::set_leverage_request::Setting::CustomLeverage(decimal("2"))) }, v, {
    "mutation is required" => { v.mutation = None; },
    "scope is required" => { v.account_scope = None; },
    "wallet is futures" => { v.account_scope = Some(scope()); },
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "setting is required" => { v.setting = None; },
    "default request is affirmative" => { v.setting = Some(v1::set_leverage_request::Setting::UseDefault(false)); },
    "custom leverage is positive" => { v.setting = Some(v1::set_leverage_request::Setting::CustomLeverage(decimal("0"))); }
});
contract_rules!(set_margin_model_rules, v1::SetMarginModelRequest, v1::SetMarginModelRequest {
    mutation: Some(mutation()), account_scope: Some(futures_scope()), margin_model: 1 }, v, {
    "mutation is required" => { v.mutation = None; },
    "scope is required" => { v.account_scope = None; },
    "wallet is futures" => { v.account_scope = Some(scope()); },
    "model is specified" => { v.margin_model = 0; },
    "model is known" => { v.margin_model = 999; }
});
fn derivatives_configuration() -> v1::DerivativesConfiguration {
    v1::DerivativesConfiguration {
        account_scope: Some(futures_scope()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(derivatives_configuration_rules, v1::DerivativesConfiguration, derivatives_configuration(), v, {
    "scope is required" => { v.account_scope = None; },
    "wallet is futures" => { v.account_scope = Some(scope()); },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "margin model is known" => { v.margin_model = Some(999); },
    "custom leverage is positive" => { v.instrument = position().instrument; v.custom_leverage = Some(decimal("0")); },
    "maximum leverage is positive" => { v.instrument = position().instrument; v.maximum_leverage = Some(decimal("-1")); },
    "leverage names instrument" => { v.custom_leverage = Some(decimal("2")); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
contract_rules!(derivatives_configuration_result_rules, v1::DerivativesConfigurationResult,
    v1::DerivativesConfigurationResult { outcome: Some(v1::derivatives_configuration_result::Outcome::Configuration(Box::new(derivatives_configuration()))) }, v, {
    "outcome is required" => { v.outcome = None; },
    "configuration is valid" => { v.outcome = Some(v1::derivatives_configuration_result::Outcome::Configuration(Default::default())); },
    "failure is valid" => { v.outcome = Some(v1::derivatives_configuration_result::Outcome::Failure(Default::default())); }
});

fn transaction_time(ms: i64) -> Option<v1::Timestamp> {
    Some(timestamp(ms, v1::TimestampKind::SourceTransaction))
}
fn fill() -> v1::FillRecord {
    v1::FillRecord {
        instrument: place_order().instrument,
        client_order_id: "bn_a2_BTCUSDT_t0123456789abcdef".into(),
        exchange_order_id: "order-1".into(),
        trade_id: "trade-1".into(),
        side: v1::OrderSide::Buy as i32,
        price: Some(decimal("100")),
        quantity: Some(decimal("1")),
        quote_quantity: Some(decimal("100")),
        quote_quantity_origin: v1::ValueOrigin::Venue as i32,
        commission: Some(decimal("0")),
        commission_asset: "USDT".into(),
        transact_time: transaction_time(1),
        ..Default::default()
    }
}
contract_rules!(fill_record_rules, v1::FillRecord, fill(), v, {
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "instrument is required" => { v.instrument = None; },
    "owned client id is nonempty" => { v.client_order_id.clear(); },
    "exchange id is nonempty" => { v.exchange_order_id.clear(); },
    "trade id is nonempty" => { v.trade_id.clear(); },
    "position side is known" => { v.position_side = Some(999); },
    "native execution type is trimmed" => { v.native_execution_type = Some(" trade".into()); },
    "forced cause is known" => { v.forced_cause = Some(999); },
    "side is known" => { v.side = 999; },
    "price is required" => { v.price = None; },
    "price is positive" => { v.price = Some(decimal("0")); },
    "quantity is required" => { v.quantity = None; },
    "quantity is positive" => { v.quantity = Some(decimal("-1")); },
    "quote is required" => { v.quote_quantity = None; },
    "quote is positive" => { v.quote_quantity = Some(decimal("0")); },
    "quote origin is known" => { v.quote_quantity_origin = 999; },
    "maker flag requires origin" => { v.is_maker = Some(true); },
    "maker origin requires flag" => { v.is_maker_origin = Some(1); },
    "commission is required" => { v.commission = None; },
    "commission is nonnegative" => { v.commission = Some(decimal("-1")); },
    "commission asset is valid" => { v.commission_asset.clear(); },
    "rebate needs asset" => { v.rebate = Some(decimal("1")); },
    "rebate asset needs amount" => { v.rebate_asset = Some("BTC".into()); },
    "rebate is positive" => { v.rebate = Some(decimal("0")); v.rebate_asset = Some("BTC".into()); },
    "pnl is canonical" => { v.realized_pnl = Some(v1::ExactDecimal::default()); },
    "pnl asset needs amount" => { v.realized_pnl_asset = Some("BTC".into()); },
    "transaction time is required" => { v.transact_time = None; },
    "transaction time has transaction provenance" => { v.transact_time = source_time(1); }
});
fn native_entry() -> v1::NativeExecutionEntry {
    v1::NativeExecutionEntry {
        instrument: place_order().instrument,
        entry_id: "entry-1".into(),
        native_kind: "adjustment".into(),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(native_execution_entry_rules, v1::NativeExecutionEntry, native_entry(), v, {
    "instrument is required" => { v.instrument = None; },
    "entry id is nonempty" => { v.entry_id.clear(); },
    "entry id is trimmed" => { v.entry_id.push(' '); },
    "native kind is nonempty" => { v.native_kind.clear(); },
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "trade id is nonempty" => { v.trade_id = Some(String::new()); },
    "exchange id is trimmed" => { v.exchange_order_id = Some(" id".into()); },
    "client id is nonempty" => { v.client_order_id = Some(String::new()); },
    "native account id is nonempty" => { v.native_account_id = Some(String::new()); },
    "native portfolio id is nonempty" => { v.native_portfolio_id = Some(String::new()); },
    "side is known" => { v.side = Some(999); },
    "price is canonical" => { v.price = Some(v1::ExactDecimal::default()); },
    "size is canonical" => { v.size = Some(v1::ExactDecimal::default()); },
    "commission is canonical" => { v.commission = Some(v1::ExactDecimal::default()); },
    "price asset is valid" => { v.price_asset = Some(String::new()); },
    "size asset is valid" => { v.size_asset = Some(String::new()); },
    "commission asset is valid" => { v.commission_asset = Some(String::new()); },
    "component field is required" => { v.components.push(Default::default()); },
    "trade time has transaction provenance" => { v.trade_time = source_time(1); },
    "sequence time has source provenance" => { v.sequence_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
fn fill_batch() -> v1::FillBatch {
    v1::FillBatch {
        account_scope: Some(scope()),
        fills: vec![fill()],
        ..Default::default()
    }
}
contract_rules!(fill_batch_rules, v1::FillBatch, fill_batch(), v, {
    "freshness is valid" => { v.freshness = Some(Default::default()); },
    "scope is required" => { v.account_scope = None; },
    "native entries are valid" => { v.native_entries.push(Default::default()); },
    "native entry scope agrees" => { v.native_entries.push(v1::NativeExecutionEntry {
        instrument: Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)), ..native_entry() }); },
    "native entry ids are unique" => { v.native_entries = vec![native_entry(); 2]; },
    "native-only history contains no ordinary fills" => { v.native_entries_only = true; },
    "refusals are valid" => { v.refused_rows.push(Default::default()); },
    "fills are valid" => { v.fills[0].price = None; },
    "fill scope agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().venue = 2; },
    "trade identities are unique" => { v.fills.push(fill()); }
});
contract_rules!(get_fills_result_rules, v1::GetFillsResult, v1::GetFillsResult {
    outcome: Some(v1::get_fills_result::Outcome::Batch(fill_batch())) }, v, {
    "outcome is required" => { v.outcome = None; },
    "batch is valid" => { v.outcome = Some(v1::get_fills_result::Outcome::Batch(Default::default())); },
    "failure is valid" => { v.outcome = Some(v1::get_fills_result::Outcome::Failure(Default::default())); }
});
fn transfer_record() -> v1::TransferRecord {
    v1::TransferRecord {
        account: Some(account()),
        source_wallet: v1::WalletKind::Spot as i32,
        destination_wallet: v1::WalletKind::Funding as i32,
        asset: "BTC".into(),
        amount: Some(decimal("1")),
        update_time: source_time(1),
        ..Default::default()
    }
}
contract_rules!(transfer_record_rules, v1::TransferRecord, transfer_record(), v, {
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "account is required" => { v.account = None; },
    "source wallet is known" => { v.source_wallet = 999; },
    "destination wallet is known" => { v.destination_wallet = 999; },
    "wallets differ" => { v.destination_wallet = v.source_wallet; },
    "asset is nonempty" => { v.asset.clear(); },
    "amount is required" => { v.amount = None; },
    "amount is positive" => { v.amount = Some(decimal("0")); },
    "exchange id is trimmed" => { v.exchange_transfer_id = Some(" id".into()); },
    "status is known" => { v.status = Some(999); },
    "mutation is valid" => { v.mutation = Some(Default::default()); },
    "update is required" => { v.update_time = None; },
    "update has source or producer provenance" => { v.update_time = Some(timestamp(1, v1::TimestampKind::Receive)); }
});
contract_rules!(transfer_request_rules, v1::TransferRequest, v1::TransferRequest {
    mutation: Some(mutation()), account: Some(account()), source_wallet: 1, destination_wallet: 6, asset: "BTC".into(), amount: Some(decimal("1")) }, v, {
    "mutation is required" => { v.mutation = None; },
    "context account agrees" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "account is required" => { v.account = None; },
    "source wallet is known" => { v.source_wallet = 999; },
    "destination wallet is known" => { v.destination_wallet = 999; },
    "wallets differ" => { v.destination_wallet = 1; },
    "asset is valid" => { v.asset.clear(); },
    "amount is required" => { v.amount = None; },
    "amount is positive" => { v.amount = Some(decimal("0")); }
});
contract_rules!(get_transfer_rules, v1::GetTransferRequest, v1::GetTransferRequest {
    context: Some(read_context()), account: Some(account()),
    transfer_id: Some(v1::get_transfer_request::TransferId::ExchangeTransferId("transfer-1".into())), ..Default::default() }, v, {
    "context is required" => { v.context = None; },
    "account is required" => { v.account = None; },
    "account matches context" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "transfer id is required" => { v.transfer_id = None; },
    "transfer id is nonempty" => { v.transfer_id = Some(v1::get_transfer_request::TransferId::ExchangeTransferId(String::new())); },
    "optional asset is valid" => { v.asset = Some(String::new()); }
});
failure_result_rules!(transfer_result_rules, TransferResult, transfer_result, Transfer, transfer_record(), record_problem: None);
failure_result_rules!(get_transfer_result_rules, GetTransferResult, get_transfer_result, Transfer, transfer_record(), record_problem: None);
contract_rules!(private_transfer_update_rules, v1::PrivateTransferUpdate, v1::PrivateTransferUpdate { transfer: Some(transfer_record()) }, v, {
    "transfer is required" => { v.transfer = None; },
    "transfer is valid" => { v.transfer.as_mut().unwrap().account = None; }
});
fn transfer_limits() -> v1::TransferLimits {
    v1::TransferLimits {
        account: Some(account()),
        source_wallet: 1,
        destination_wallet: 6,
        asset: "BTC".into(),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(transfer_limits_rules, v1::TransferLimits, transfer_limits(), v, {
    "account is required" => { v.account = None; },
    "source wallet is known" => { v.source_wallet = 999; },
    "destination wallet is known" => { v.destination_wallet = 999; },
    "wallets differ" => { v.destination_wallet = 1; },
    "asset is valid" => { v.asset.clear(); },
    "minimum is nonnegative" => { v.minimum = Some(decimal("-1")); },
    "maximum is nonnegative" => { v.maximum = Some(decimal("-1")); },
    "available is nonnegative" => { v.available = Some(decimal("-1")); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
contract_rules!(get_transfer_limits_rules, v1::GetTransferLimitsRequest, v1::GetTransferLimitsRequest {
    context: Some(read_context()), account: Some(account()), source_wallet: 1, destination_wallet: 6, asset: "BTC".into() }, v, {
    "context is required" => { v.context = None; },
    "account is required" => { v.account = None; },
    "account matches context" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "source wallet is known" => { v.source_wallet = 999; },
    "destination wallet is known" => { v.destination_wallet = 999; },
    "wallets differ" => { v.destination_wallet = 1; },
    "asset is valid" => { v.asset.clear(); }
});
failure_result_rules!(
    transfer_limits_result_rules,
    GetTransferLimitsResult,
    get_transfer_limits_result,
    Limits,
    transfer_limits()
);
contract_rules!(transfer_history_request_rules, v1::GetTransferHistoryRequest, v1::GetTransferHistoryRequest {
    context: Some(read_context()), account: Some(account()), source_wallet: 1, destination_wallet: 6,
    start_time: source_time(0), end_time_exclusive: source_time(1000), page_size: 1, ..Default::default() }, v, {
    "context is required" => { v.context = None; },
    "account is required" => { v.account = None; },
    "account matches context" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "source wallet is known" => { v.source_wallet = 999; },
    "destination wallet is known" => { v.destination_wallet = 999; },
    "wallets differ" => { v.destination_wallet = 1; },
    "asset is valid if present" => { v.asset = Some(String::new()); },
    "page size is positive" => { v.page_size = 0; },
    "page size fits native maximum" => { v.page_size = 1001; },
    "window is ordered" => { v.end_time_exclusive = source_time(0); },
    "continuation binds query" => { v.continuation = Some(v1::PrivateHistoryContinuation { end_time_exclusive: source_time(1000), ..private_continuation() }); }
});
fn transfer_page() -> v1::TransferHistoryPage {
    v1::TransferHistoryPage {
        account: Some(account()),
        records: vec![transfer_record()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(transfer_history_page_rules, v1::TransferHistoryPage, transfer_page(), v, {
    "account is required" => { v.account = None; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); },
    "records fit native maximum" => { v.records = vec![transfer_record(); 1001]; },
    "records are valid" => { v.records.push(Default::default()); },
    "record account agrees" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "refusals are valid" => { v.refused_rows.push(Default::default()); },
    "continuation is valid" => { v.continuation = Some(Default::default()); },
    "freshness is valid" => { v.freshness = Some(Default::default()); }
});
failure_result_rules!(
    transfer_history_result_rules,
    GetTransferHistoryResult,
    get_transfer_history_result,
    Page,
    transfer_page()
);

fn margin_method() -> v1::MarginMethod {
    macro_rules! fact {
        ($ty:ident) => {
            Some(v1::$ty {
                value: 1,
                documentation_url: "http://127.0.0.1/rule".into(),
            })
        };
    }
    v1::MarginMethod {
        opening_fee_in_order_cost: fact!(MarginBooleanFact),
        closing_fee: fact!(MarginClosingFeeFact),
        initial_margin_basis: fact!(MarginInitialBasisFact),
        tier_exposure_basis: fact!(MarginTierExposureFact),
        maintenance_basis: fact!(MarginMaintenanceBasisFact),
        resting_order_loss: fact!(MarginBooleanFact),
        available_balance_basis: fact!(MarginAvailableBalanceFact),
        missing_tier_deduction: fact!(MarginMissingDeductionFact),
        hedge_close_reduce_only: fact!(MarginBooleanFact),
        opening_order_balance_test: fact!(MarginOpeningBalanceTestFact),
    }
}
contract_rules!(margin_method_rules, v1::MarginMethod, margin_method(), v, {
    "opening fee fact is required" => { v.opening_fee_in_order_cost = None; },
    "closing fee fact is required" => { v.closing_fee = None; },
    "initial basis is required" => { v.initial_margin_basis = None; },
    "tier exposure is required" => { v.tier_exposure_basis = None; },
    "maintenance basis is required" => { v.maintenance_basis = None; },
    "resting loss is required" => { v.resting_order_loss = None; },
    "available balance basis is required" => { v.available_balance_basis = None; },
    "missing deduction is required" => { v.missing_tier_deduction = None; },
    "hedge close fact is required" => { v.hedge_close_reduce_only = None; },
    "opening balance test is required" => { v.opening_order_balance_test = None; },
    "nested facts are valid" => { v.closing_fee.as_mut().unwrap().value = 0; }
});
fn margin_terms() -> v1::MarginTerms {
    v1::MarginTerms {
        table: Some(risk_table()),
        method: Some(margin_method()),
        ..Default::default()
    }
}
contract_rules!(margin_terms_rules, v1::MarginTerms, margin_terms(), v, {
    "table is required" => { v.table = None; },
    "table is valid" => { v.table.as_mut().unwrap().tiers.clear(); },
    "account scope agrees with table" => { v.account_scope = Some(scope()); },
    "coefficient is positive" => { v.notional_coefficient = Some(decimal("0")); },
    "method is required" => { v.method = None; },
    "method is valid" => { v.method = Some(v1::MarginMethod::default()); },
    "account margin model is nonzero" => { v.account_margin_model = Some(0); }
});

fn standard_margin_formula() -> v1::StandardMarginFormula {
    let url = "https://support.deribit.com/hc/en-us/articles/25944811528477-Standard-Margin";
    let dec = |value: &str| {
        Some(v1::MarginDecimalFact {
            value: Some(decimal(value)),
            documentation_url: url.into(),
        })
    };
    v1::StandardMarginFormula {
        instrument: Some(instrument(v1::ExiVenue::Coinbase, v1::MarketType::Futures)),
        tier: Some(v1::MarginTierLabelFact {
            tier: "Tier 1".into(),
            documentation_url: url.into(),
        }),
        start_leverage_c1: dec("50"),
        end_leverage_c2: dec("4"),
        extended_leverage_c3: dec("0.05"),
        steepness_c4: dec("0.40"),
        max_amount_nmax: dec("1769"),
        maintenance_to_initial_numerator: dec("2"),
        maintenance_to_initial_denominator: dec("3"),
        observed_at: Some(v1::Timestamp {
            epoch_value: 1_700_000_000_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        }),
        source_endpoint: "private/get_account_summary".into(),
    }
}

contract_rules!(
    standard_margin_formula_rules,
    v1::StandardMarginFormula,
    standard_margin_formula(),
    v,
    {
        "instrument is required" => { v.instrument = None; },
        "instrument is futures" => { v.instrument = Some(instrument(v1::ExiVenue::Coinbase, v1::MarketType::Spot)); },
        "tier is required" => { v.tier = None; },
        "tier label is non-empty" => { v.tier.as_mut().unwrap().tier.clear(); },
        "C1 is required" => { v.start_leverage_c1 = None; },
        "C1 is positive" => { v.start_leverage_c1.as_mut().unwrap().value = Some(decimal("0")); },
        "C2 is required" => { v.end_leverage_c2 = None; },
        "C3 is required" => { v.extended_leverage_c3 = None; },
        "C4 is required" => { v.steepness_c4 = None; },
        "NMax is required" => { v.max_amount_nmax = None; },
        "numerator is required" => { v.maintenance_to_initial_numerator = None; },
        "denominator is required" => { v.maintenance_to_initial_denominator = None; },
        "observed_at is Producer" => { v.observed_at.as_mut().unwrap().kind = v1::TimestampKind::SourceEvent as i32; },
        "source_endpoint is non-empty" => { v.source_endpoint.clear(); }
    }
);

#[test]
fn margin_terms_accepts_formula_and_forbids_both_table_and_formula() {
    let formula_terms = v1::MarginTerms {
        table: None,
        notional_coefficient: None,
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(v1::AccountIdentity {
                venue: v1::ExiVenue::Coinbase as i32,
                account_uid: "cb-uid".into(),
            }),
            wallet: v1::WalletKind::Futures as i32,
        }),
        method: Some(margin_method()),
        standard_margin_formula: Some(standard_margin_formula()),
        account_margin_model: Some(v1::DerivativesMarginModel::CrossStandard as i32),
    };
    formula_terms
        .validate_contract()
        .expect("formula-based margin terms are valid");

    let mut both = margin_terms();
    both.standard_margin_formula = Some(standard_margin_formula());
    assert!(
        both.validate_contract().is_err(),
        "table and standard_margin_formula are mutually exclusive"
    );

    let mut with_coeff = formula_terms;
    with_coeff.notional_coefficient = Some(decimal("1"));
    assert!(
        with_coeff.validate_contract().is_err(),
        "formula margin terms forbid notional_coefficient"
    );
}
contract_rules!(get_margin_terms_rules, v1::GetMarginTermsRequest, v1::GetMarginTermsRequest {
    context: Some(read_context()), account_scope: Some(futures_scope()), instrument: position().instrument }, v, {
    "context is required" => { v.context = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "account scope agrees with instrument" => { v.account_scope = Some(scope()); }
});
problem_result_rules!(
    margin_terms_result_rules,
    GetMarginTermsResult,
    get_margin_terms_result,
    Terms,
    Box::new(margin_terms())
);
contract_rules!(signed_duration_rules, v1::SignedDuration, v1::SignedDuration { duration_value: -5, unit: v1::TimeUnit::Milliseconds as i32 }, v, {
    "unit is specified" => { v.unit = 0; },
    "unit is known" => { v.unit = 999; }
});
fn exchange_time_snapshot() -> v1::ExchangeTimeSnapshot {
    v1::ExchangeTimeSnapshot {
        scope: Some(catalog_scope()),
        server_time: source_time(1000),
        receive_timestamp: Some(timestamp(1005, v1::TimestampKind::Receive)),
        clock_offset: Some(v1::SignedDuration {
            duration_value: -5,
            unit: v1::TimeUnit::Milliseconds as i32,
        }),
        round_trip_time: Some(duration()),
        freshness: Some(duration()),
        safety: v1::ExchangeClockSafety::Safe as i32,
    }
}
contract_rules!(exchange_time_request_rules, v1::GetExchangeTimeRequest, v1::GetExchangeTimeRequest { scope: Some(catalog_scope()) }, v, {
    "scope is required" => { v.scope = None; },
    "scope is valid" => { v.scope.as_mut().unwrap().venue = 0; }
});
contract_rules!(exchange_time_snapshot_rules, v1::ExchangeTimeSnapshot, exchange_time_snapshot(), v, {
    "scope is required" => { v.scope = None; },
    "server time is required" => { v.server_time = None; },
    "server time has source-event provenance" => { v.server_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "receive time is required" => { v.receive_timestamp = None; },
    "receive time has receive provenance" => { v.receive_timestamp = source_time(1); },
    "offset is required" => { v.clock_offset = None; },
    "offset unit is valid" => { v.clock_offset.as_mut().unwrap().unit = 0; },
    "round-trip duration is required" => { v.round_trip_time = None; },
    "round-trip unit is valid" => { v.round_trip_time.as_mut().unwrap().unit = 0; },
    "freshness is required" => { v.freshness = None; },
    "freshness unit is valid" => { v.freshness.as_mut().unwrap().unit = 0; },
    "safety is known" => { v.safety = 999; }
});
problem_result_rules!(
    exchange_time_result_rules,
    GetExchangeTimeResult,
    get_exchange_time_result,
    Snapshot,
    exchange_time_snapshot()
);
contract_rules!(risk_tiers_request_rules, v1::GetRiskTiersRequest, v1::GetRiskTiersRequest {
    instrument: position().instrument, demand_class: v1::DemandClass::Ordinary as i32 }, v, {
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "demand is specified" => { v.demand_class = 0; },
    "demand is known" => { v.demand_class = 999; }
});
problem_result_rules!(
    risk_tiers_result_rules,
    GetRiskTiersResult,
    get_risk_tiers_result,
    Table,
    risk_table()
);
contract_rules!(execution_constraints_scope_rules, v1::ExecutionConstraintsScope, v1::ExecutionConstraintsScope {
    account_scope: Some(scope()), instrument: place_order().instrument }, v, {
    "account scope is required" => { v.account_scope = None; },
    "account scope is valid" => { v.account_scope.as_mut().unwrap().wallet = 0; },
    "instrument is required" => { v.instrument = None; },
    "instrument is valid" => { v.instrument.as_mut().unwrap().venue = 0; },
    "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); }
});
contract_rules!(get_execution_constraints_rules, v1::GetExecutionConstraintsRequest, v1::GetExecutionConstraintsRequest {
    context: Some(read_context()), scope: Some(v1::ExecutionConstraintsScope { account_scope: Some(scope()), instrument: place_order().instrument }) }, v, {
    "context is required" => { v.context = None; },
    "context is valid" => { v.context.as_mut().unwrap().namespace = Some("INVALID".into()); },
    "scope is required" => { v.scope = None; },
    "scope is valid" => { v.scope.as_mut().unwrap().instrument = None; },
    "context account agrees" => { v.scope.as_mut().unwrap().account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); }
});

fn funding_income() -> v1::FundingIncomeRecord {
    v1::FundingIncomeRecord {
        instrument: position().instrument,
        income_type: "FUNDING_FEE".into(),
        income: Some(decimal("-0.001")),
        asset: "USDT".into(),
        transact_time: transaction_time(1),
        transaction_id: "settlement-1".into(),
        ..Default::default()
    }
}
contract_rules!(funding_income_record_rules, v1::FundingIncomeRecord, funding_income(), v, {
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "income type is nonempty" => { v.income_type.clear(); },
    "income type is trimmed" => { v.income_type.push(' '); },
    "income is required" => { v.income = None; },
    "income is canonical" => { v.income = Some(v1::ExactDecimal::default()); },
    "asset is valid" => { v.asset.clear(); },
    "position side is known" => { v.position_side = Some(999); v.position_side_origin = Some(1); },
    "position side needs origin" => { v.position_side = Some(1); },
    "origin needs side" => { v.position_side_origin = Some(1); },
    "settlement quantity is canonical" => { v.settlement_position_quantity = Some(v1::ExactDecimal::default()); },
    "settlement rate is canonical" => { v.settlement_side_rate = Some(v1::ExactDecimal::default()); },
    "trade price is canonical" => { v.native_trade_price = Some(v1::ExactDecimal::default()); },
    "native side is trimmed" => { v.native_side = Some(" long".into()); },
    "transaction time is required" => { v.transact_time = None; },
    "transaction time has transaction provenance" => { v.transact_time = source_time(1); },
    "transaction id is nonempty" => { v.transaction_id.clear(); },
    "transaction id is trimmed" => { v.transaction_id.push(' '); }
});
fn income_batch() -> v1::FundingIncomeBatch {
    v1::FundingIncomeBatch {
        account_scope: Some(futures_scope()),
        records: vec![funding_income()],
        refused_rows: vec![],
    }
}
contract_rules!(funding_income_batch_rules, v1::FundingIncomeBatch, income_batch(), v, {
    "scope is required" => { v.account_scope = None; },
    "refusals are valid" => { v.refused_rows.push(Default::default()); },
    "records are valid" => { v.records.push(Default::default()); },
    "record scope agrees" => { v.account_scope = Some(scope()); },
    "settlement identities are unique" => { v.records.push(funding_income()); }
});
contract_rules!(funding_income_chunk_rules, v1::FundingIncomeChunk, v1::FundingIncomeChunk {
    records: vec![funding_income()], refused_rows: vec![] }, v, {
    "refusals are valid" => { v.refused_rows.push(Default::default()); },
    "records are valid" => { v.records.push(Default::default()); },
    "settlement identities are unique" => { v.records.push(funding_income()); }
});
fn income_completion() -> v1::FundingIncomeCompletion {
    v1::FundingIncomeCompletion {
        account_scope: Some(futures_scope()),
        instrument: position().instrument,
        start_time: transaction_time(0),
        end_time_inclusive: transaction_time(0),
    }
}
contract_rules!(funding_income_completion_rules, v1::FundingIncomeCompletion, income_completion(), v, {
    "scope is required" => { v.account_scope = None; },
    "instrument is required" => { v.instrument = None; },
    "instrument scope agrees" => { v.account_scope = Some(scope()); },
    "start is required" => { v.start_time = None; },
    "start has transaction provenance" => { v.start_time = source_time(0); },
    "end is required" => { v.end_time_inclusive = None; },
    "end has transaction provenance" => { v.end_time_inclusive = source_time(0); },
    "inclusive window is ordered" => { v.start_time = transaction_time(1); }
});
contract_rules!(funding_income_request_rules, v1::GetFundingIncomeRequest, v1::GetFundingIncomeRequest {
    context: Some(read_context()), account_scope: Some(futures_scope()), instrument: position().instrument,
    start_time: transaction_time(0), end_time_inclusive: transaction_time(0) }, v, {
    "context is required" => { v.context = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "scope is required" => { v.account_scope = None; },
    "scope supports futures" => { v.account_scope = Some(scope()); },
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_inclusive = None; },
    "start has transaction provenance" => { v.start_time = source_time(0); },
    "end has transaction provenance" => { v.end_time_inclusive = source_time(0); },
    "inclusive window is ordered" => { v.start_time = transaction_time(1); }
});
contract_rules!(funding_income_item_rules, v1::FundingIncomeItem, v1::FundingIncomeItem {
    item: Some(v1::funding_income_item::Item::Completion(income_completion())) }, v, {
    "item is required" => { v.item = None; },
    "completion is valid" => { v.item = Some(v1::funding_income_item::Item::Completion(Default::default())); },
    "chunk rows are valid" => { v.item = Some(v1::funding_income_item::Item::Chunk(v1::FundingIncomeChunk {
        records: vec![Default::default()], refused_rows: vec![] })); },
    "failure is valid" => { v.item = Some(v1::funding_income_item::Item::Failure(Default::default())); }
});
failure_result_rules!(
    funding_income_result_rules,
    GetFundingIncomeResult,
    get_funding_income_result,
    Batch,
    income_batch()
);

fn fills_window() -> v1::FillsWindowBatch {
    v1::FillsWindowBatch {
        account_scope: Some(scope()),
        instrument: place_order().instrument,
        start_time: transaction_time(0),
        end_time_exclusive: transaction_time(1000),
        fills: vec![fill()],
        freshness: Some(Box::new(freshness())),
        ..Default::default()
    }
}
contract_rules!(fills_window_request_rules, v1::GetFillsWindowRequest, v1::GetFillsWindowRequest {
    context: Some(read_context()), account_scope: Some(scope()), instrument: place_order().instrument,
    start_time: transaction_time(0), end_time_exclusive: transaction_time(1000) }, v, {
    "context is required" => { v.context = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "scope is required" => { v.account_scope = None; },
    "instrument is required" => { v.instrument = None; },
    "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); },
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_exclusive = None; },
    "start has transaction provenance" => { v.start_time = source_time(0); },
    "end has transaction provenance" => { v.end_time_exclusive = source_time(1000); },
    "half-open window is nonempty" => { v.end_time_exclusive = transaction_time(0); }
});
contract_rules!(fills_window_batch_rules, v1::FillsWindowBatch, fills_window(), v, {
    "scope is required" => { v.account_scope = None; },
    "instrument is required" => { v.instrument = None; },
    "instrument scope agrees" => { v.account_scope = Some(futures_scope()); },
    "native entries are valid" => { v.native_entries.push(Default::default()); },
    "native-only history has no ordinary fills" => { v.native_entries_only = true; },
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_exclusive = None; },
    "window is nonempty" => { v.end_time_exclusive = transaction_time(0); },
    "refusals are valid" => { v.refused_rows.push(Default::default()); },
    "native entries have source time" => { v.native_entries.push(native_entry()); },
    "native entry lies in window" => { v.native_entries.push(v1::NativeExecutionEntry { trade_time: transaction_time(1000), ..native_entry() }); },
    "fills are valid" => { v.fills[0].price = None; },
    "fill instrument agrees" => { v.fills[0].instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Spot)); },
    "fill identities are unique" => { v.fills.push(fill()); },
    "fill lies after inclusive start" => { v.fills[0].transact_time = transaction_time(-1); },
    "fill lies before exclusive end" => { v.fills[0].transact_time = transaction_time(1000); },
    "freshness is required" => { v.freshness = None; },
    "freshness is valid" => { v.freshness = Some(Default::default()); }
});
contract_rules!(fills_window_chunk_rules, v1::FillsWindowChunk, v1::FillsWindowChunk {
    fills: vec![fill()], ..Default::default() }, v, {
    "refusals are valid" => { v.refused_rows.push(Default::default()); },
    "fills are valid" => { v.fills.push(Default::default()); },
    "fill ids are unique" => { v.fills.push(fill()); },
    "native entries are valid" => { v.native_entries.push(Default::default()); },
    "native entries have trade time" => { v.native_entries.push(native_entry()); },
    "native ids are unique" => { v.native_entries = vec![v1::NativeExecutionEntry { trade_time: transaction_time(1), ..native_entry() }; 2]; }
});
fn fills_completion() -> v1::FillsWindowCompletion {
    v1::FillsWindowCompletion {
        account_scope: Some(scope()),
        instrument: place_order().instrument,
        start_time: transaction_time(0),
        end_time_exclusive: transaction_time(1000),
        freshness: Some(Box::new(freshness())),
        ..Default::default()
    }
}
contract_rules!(fills_window_completion_rules, v1::FillsWindowCompletion, fills_completion(), v, {
    "scope is required" => { v.account_scope = None; },
    "instrument is required" => { v.instrument = None; },
    "instrument scope agrees" => { v.account_scope = Some(futures_scope()); },
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_exclusive = None; },
    "start has transaction provenance" => { v.start_time = source_time(0); },
    "end has transaction provenance" => { v.end_time_exclusive = source_time(1000); },
    "window is nonempty" => { v.end_time_exclusive = transaction_time(0); },
    "freshness is required" => { v.freshness = None; },
    "freshness is valid" => { v.freshness = Some(Default::default()); }
});
contract_rules!(fills_window_item_rules, v1::FillsWindowItem, v1::FillsWindowItem {
    item: Some(v1::fills_window_item::Item::Completion(fills_completion())) }, v, {
    "item is required" => { v.item = None; },
    "completion is valid" => { v.item = Some(v1::fills_window_item::Item::Completion(Default::default())); },
    "chunk rows are valid" => { v.item = Some(v1::fills_window_item::Item::Chunk(v1::FillsWindowChunk { fills: vec![Default::default()], ..Default::default() })); },
    "failure is valid" => { v.item = Some(v1::fills_window_item::Item::Failure(Default::default())); }
});
failure_result_rules!(
    fills_window_result_rules,
    GetFillsWindowResult,
    get_fills_window_result,
    Batch,
    fills_window()
);
#[test]
fn fill_window_boundaries_use_instants_across_units() {
    for (time, accepted) in [
        (timestamp(0, v1::TimestampKind::SourceTransaction), true),
        (timestamp(999, v1::TimestampKind::SourceTransaction), true),
        (
            v1::Timestamp {
                epoch_value: 1,
                unit: v1::TimeUnit::Seconds as i32,
                kind: v1::TimestampKind::SourceTransaction as i32,
            },
            false,
        ),
        (
            v1::Timestamp {
                epoch_value: 999999,
                unit: v1::TimeUnit::Microseconds as i32,
                kind: v1::TimestampKind::SourceTransaction as i32,
            },
            true,
        ),
    ] {
        let mut value = fills_window();
        value.fills[0].transact_time = Some(time);
        assert_eq!(value.validate_contract().is_ok(), accepted);
    }
}

contract_rules!(get_order_request_rules, v1::GetOrderRequest, v1::GetOrderRequest { context: Some(read_context()), order: Some(order_selector()) }, v, {
    "context is required" => { v.context = None; },
    "order is required" => { v.order = None; },
    "order is valid" => { v.order.as_mut().unwrap().order_id = None; },
    "context account agrees" => { v.order.as_mut().unwrap().account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); }
});
contract_rules!(get_open_orders_request_rules, v1::GetOpenOrdersRequest, v1::GetOpenOrdersRequest {
    context: Some(read_context()), account_scope: Some(scope()), instrument: place_order().instrument }, v, {
    "context is required" => { v.context = None; },
    "scope is required" => { v.account_scope = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "instrument is valid" => { v.instrument = Some(Default::default()); },
    "instrument scope agrees" => { v.instrument = position().instrument; }
});
contract_rules!(get_account_snapshot_rules, v1::GetAccountSnapshotRequest, v1::GetAccountSnapshotRequest {
    context: Some(read_context()), account_scope: Some(scope()) }, v, {
    "context is required" => { v.context = None; },
    "scope is required" => { v.account_scope = None; },
    "scope is valid" => { v.account_scope.as_mut().unwrap().wallet = 0; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); }
});
contract_rules!(get_balances_rules, v1::GetBalancesRequest, v1::GetBalancesRequest {
    context: Some(read_context()), account_scope: Some(scope()), assets: vec!["BTC".into()] }, v, {
    "context is required" => { v.context = None; },
    "scope is required" => { v.account_scope = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "assets are valid" => { v.assets.push(String::new()); },
    "assets are unique" => { v.assets.push("BTC".into()); }
});
contract_rules!(get_positions_rules, v1::GetPositionsRequest, v1::GetPositionsRequest {
    context: Some(read_context()), account_scope: Some(futures_scope()), instrument: position().instrument }, v, {
    "context is required" => { v.context = None; },
    "scope is required" => { v.account_scope = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "wallet supports futures" => { v.account_scope = Some(scope()); },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "instrument venue agrees" => { v.instrument = Some(instrument(v1::ExiVenue::Bybit, v1::MarketType::Futures)); }
});
fn balance_batch() -> v1::BalanceBatch {
    v1::BalanceBatch {
        account_scope: Some(scope()),
        balances: vec![balance()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
fn position_batch() -> v1::PositionBatch {
    v1::PositionBatch {
        account_scope: Some(futures_scope()),
        positions: vec![position()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(balance_batch_rules, v1::BalanceBatch, balance_batch(), v, {
    "scope is required" => { v.account_scope = None; },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); },
    "freshness is valid" => { v.freshness = Some(Default::default()); },
    "refusals are valid" => { v.refused_rows.push(Default::default()); },
    "balances are valid" => { v.balances.push(Default::default()); },
    "balance assets are unique" => { v.balances.push(balance()); },
    "balance kind matches wallet" => { v.account_scope = Some(futures_scope()); }
});
#[test]
fn a_unified_balance_answers_the_logical_spot_and_futures_wallets_only() {
    let unified = v1::BalanceRecord {
        asset: "BTC".into(),
        balance: Some(v1::balance_record::Balance::Unified(v1::UnifiedBalance {
            wallet_balance: Some(decimal("1")),
            equity: Some(decimal("1")),
            ..Default::default()
        })),
        ..Default::default()
    };
    for (wallet, accepted) in [
        (v1::WalletKind::Unified, true),
        (v1::WalletKind::Spot, true),
        (v1::WalletKind::Futures, true),
        (v1::WalletKind::CrossMargin, false),
        (v1::WalletKind::Funding, false),
    ] {
        let batch = v1::BalanceBatch {
            account_scope: Some(v1::ExecutionAccountScope {
                wallet: wallet as i32,
                ..scope()
            }),
            balances: vec![unified.clone()],
            ..balance_batch()
        };
        assert_eq!(
            batch.validate_contract().is_ok(),
            accepted,
            "a unified balance under the {wallet:?} wallet"
        );
    }
}
contract_rules!(position_batch_rules, v1::PositionBatch, position_batch(), v, {
    "scope is required" => { v.account_scope = None; },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); },
    "freshness is valid" => { v.freshness = Some(Default::default()); },
    "refusals are valid" => { v.refused_rows.push(Default::default()); },
    "positions are valid" => { v.positions.push(Default::default()); },
    "position identities are unique" => { v.positions.push(position()); },
    "position scope agrees" => { v.account_scope = Some(scope()); }
});
failure_result_rules!(
    get_balance_result_rules,
    GetBalancesResult,
    get_balances_result,
    Batch,
    balance_batch()
);
failure_result_rules!(
    get_position_result_rules,
    GetPositionsResult,
    get_positions_result,
    Batch,
    position_batch()
);
failure_result_rules!(
    get_account_snapshot_result_rules,
    GetAccountSnapshotResult,
    get_account_snapshot_result,
    Snapshot,
    Box::new(account_snapshot())
);
fn absent_order() -> v1::OrderAbsent {
    v1::OrderAbsent {
        order: Some(order_selector()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(order_absence_rules, v1::OrderAbsent, absent_order(), v, {
    "order selector is required" => { v.order = None; },
    "order selector is valid" => { v.order.as_mut().unwrap().order_id = None; },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); }
});
contract_rules!(get_order_result_rules, v1::GetOrderResult, v1::GetOrderResult {
    outcome: Some(v1::get_order_result::Outcome::Order(Box::new(order_record()))), record_problem: None }, v, {
    "outcome is required" => { v.outcome = None; },
    "order is valid" => { v.outcome = Some(v1::get_order_result::Outcome::Order(Default::default())); },
    "absence is valid" => { v.outcome = Some(v1::get_order_result::Outcome::Absent(Default::default())); },
    "failure is valid" => { v.outcome = Some(v1::get_order_result::Outcome::Failure(Default::default())); },
    "record problem is valid" => { v.record_problem = Some(Default::default()); }
});
fn terminal_order() -> v1::OrderRecord {
    v1::OrderRecord {
        state: v1::OrderState::Terminal as i32,
        terminal_reason: Some(1),
        terminal_at: source_time(1),
        ..order_record()
    }
}
contract_rules!(open_order_result_rules, v1::GetOpenOrdersResult, v1::GetOpenOrdersResult {
    outcome: Some(v1::get_open_orders_result::Outcome::Batch(v1::OrderRecordBatch {
        orders: vec![order_record()], observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default() })) }, v, {
    "outcome is required" => { v.outcome = None; },
    "batch is valid" => { v.outcome = Some(v1::get_open_orders_result::Outcome::Batch(Default::default())); },
    "failure is valid" => { v.outcome = Some(v1::get_open_orders_result::Outcome::Failure(Default::default())); },
    "only live orders belong in open-order replies" => { v.outcome = Some(v1::get_open_orders_result::Outcome::Batch(v1::OrderRecordBatch {
        orders: vec![terminal_order()], observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default() })); }
});
fn order_ack() -> v1::OrderAcknowledgement {
    v1::OrderAcknowledgement {
        order: Some(order_reference()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
macro_rules! order_mutation_result_rules {
    ($name:ident, $ty:ident, $module:ident, $variant:ident, $value:expr) => {
        contract_rules!($name, v1::$ty, v1::$ty {
            outcome: Some(v1::$module::Outcome::$variant(Box::new($value))), ..Default::default()
        }, v, {
            "outcome is required" => { v.outcome = None; },
            "success is valid" => { v.outcome = Some(v1::$module::Outcome::$variant(Default::default())); },
            "failure is valid" => { v.outcome = Some(v1::$module::Outcome::Failure(Default::default())); },
            "fills are valid" => { v.fills.push(Default::default()); },
            "refusals are valid" => { v.refused_rows.push(Default::default()); },
            "identity reads are valid" => { v.identity_reads.push(Default::default()); },
            "record problem is valid" => { v.record_problem = Some(Default::default()); }
        });
    };
}
order_mutation_result_rules!(
    place_order_result_rules,
    PlaceOrderResult,
    place_order_result,
    Accepted,
    order_record()
);
order_mutation_result_rules!(
    edit_order_result_rules,
    EditOrderResult,
    edit_order_result,
    Submitted,
    order_ack()
);
contract_rules!(cancel_order_success_rules, v1::CancelOrderSuccess, v1::CancelOrderSuccess { order: Some(terminal_order()) }, v, {
    "order is required" => { v.order = None; },
    "order is valid" => { v.order.as_mut().unwrap().order = None; },
    "order is terminal" => { v.order = Some(order_record()); }
});
fn cancel_submission() -> v1::CancelSubmissionAcknowledgement {
    v1::CancelSubmissionAcknowledgement {
        order: Some(order_selector()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(cancel_submission_rules, v1::CancelSubmissionAcknowledgement, cancel_submission(), v, {
    "order is required" => { v.order = None; },
    "order is valid" => { v.order.as_mut().unwrap().order_id = None; },
    "venue status is trimmed" => { v.venue_status = Some(" submitted".into()); },
    "source time has source provenance" => { v.source_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
fn cancel_result() -> v1::CancelOrderResult {
    v1::CancelOrderResult {
        outcome: Some(v1::cancel_order_result::Outcome::Submitted(Box::new(
            cancel_submission(),
        ))),
        ..Default::default()
    }
}
contract_rules!(cancel_result_rules, v1::CancelOrderResult, cancel_result(), v, {
    "outcome is required" => { v.outcome = None; },
    "terminal cancellation is valid" => { v.outcome = Some(v1::cancel_order_result::Outcome::Canceled(Default::default())); },
    "submission is valid" => { v.outcome = Some(v1::cancel_order_result::Outcome::Submitted(Default::default())); },
    "failure is valid" => { v.outcome = Some(v1::cancel_order_result::Outcome::Failure(Default::default())); },
    "identity reads are valid" => { v.identity_reads.push(Default::default()); },
    "record problem is valid" => { v.record_problem = Some(Default::default()); }
});
contract_rules!(cancel_all_request_rules, v1::CancelAllOrdersRequest, v1::CancelAllOrdersRequest {
    mutation: Some(mutation()), account_scope: Some(scope()), instrument: place_order().instrument, whole_account: None }, v, {
    "mutation is required" => { v.mutation = None; },
    "scope is required" => { v.account_scope = None; },
    "mutation context agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "instrument is required" => { v.instrument = None; },
    "instrument scope agrees" => { v.instrument = position().instrument; }
});
fn cancel_all_success() -> v1::CancelAllOrdersSuccess {
    v1::CancelAllOrdersSuccess {
        results: vec![cancel_result()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(cancel_all_success_rules, v1::CancelAllOrdersSuccess, cancel_all_success(), v, {
    "results are valid" => { v.results.push(Default::default()); },
    "count does not coexist with per-order answers" => { v.venue_canceled_count = Some(1); },
    "freshness is valid" => { v.freshness = Some(Default::default()); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
failure_result_rules!(
    cancel_all_result_rules,
    CancelAllOrdersResult,
    cancel_all_orders_result,
    Canceled,
    cancel_all_success()
);

fn replacement_success() -> v1::CancelReplaceOrderSuccess {
    let mut replacement = order_record();
    replacement.order.as_mut().unwrap().client_order_id = Some("replacement-1".into());
    v1::CancelReplaceOrderSuccess {
        cancel_status: v1::CancelReplaceLegStatus::Success as i32,
        replacement_status: v1::CancelReplaceLegStatus::Success as i32,
        canceled_order: Some(terminal_order()),
        replacement_order: Some(replacement),
        ..Default::default()
    }
}
contract_rules!(cancel_replace_request_rules, v1::CancelReplaceOrderRequest, v1::CancelReplaceOrderRequest {
    mutation: Some(mutation()), canceled_order: Some(order_selector()), replacement_side: v1::OrderSide::Buy as i32,
    replacement_size: Some(order_size()), replacement_price: Some(decimal("101")), replacement_client_order_id: "replacement-1".into(), read_back: false }, v, {
    "mutation is required" => { v.mutation = None; },
    "cancel selector is required" => { v.canceled_order = None; },
    "cancel selector is valid" => { v.canceled_order.as_mut().unwrap().order_id = None; },
    "wallet is spot or futures" => { v.canceled_order.as_mut().unwrap().account_scope.as_mut().unwrap().wallet = v1::WalletKind::Unified as i32; },
    "replacement side is known" => { v.replacement_side = 999; },
    "replacement size is required" => { v.replacement_size = None; },
    "replacement size is base quantity" => { v.replacement_size = Some(v1::OrderSize { size: Some(v1::order_size::Size::QuoteQuantity(decimal("1"))) }); },
    "replacement price is required" => { v.replacement_price = None; },
    "replacement price is positive" => { v.replacement_price = Some(decimal("0")); },
    "replacement id is valid" => { v.replacement_client_order_id = "bad id".into(); },
    "replacement id differs from canceled client id" => { v.canceled_order.as_mut().unwrap().order_id = Some(v1::order_selector::OrderId::ClientOrderId("replacement-1".into())); }
});
contract_rules!(cancel_replace_success_rules, v1::CancelReplaceOrderSuccess, replacement_success(), v, {
    "cancel status is known" => { v.cancel_status = 999; },
    "replacement status is known" => { v.replacement_status = 999; },
    "submitted cancellation needs acknowledgement and no replacement" => { v.cancel_status = v1::CancelReplaceLegStatus::Submitted as i32; },
    "replacement cannot be submitted" => { v.replacement_status = v1::CancelReplaceLegStatus::Submitted as i32; },
    "failure belongs only to failed replacement" => { v.replacement_failure = Some(failure()); },
    "successful cancellation has a fact" => { v.canceled_order = None; },
    "canceled fact is valid" => { v.canceled_order.as_mut().unwrap().order = None; },
    "successful replacement has a fact or acknowledgement" => { v.replacement_order = None; },
    "replacement fact and acknowledgement are exclusive" => { v.replacement_acknowledgement = Some(order_ack()); },
    "replacement fact is valid" => { v.replacement_order.as_mut().unwrap().order = None; },
    "replacement client id is distinct" => { v.replacement_order.as_mut().unwrap().order.as_mut().unwrap().client_order_id = order_reference().client_order_id; },
    "replacement account agrees" => { v.replacement_order.as_mut().unwrap().order.as_mut().unwrap().account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); }
});
order_mutation_result_rules!(
    cancel_replace_result_rules,
    CancelReplaceOrderResult,
    cancel_replace_order_result,
    Replaced,
    replacement_success()
);
fn fee_snapshot() -> v1::FeeRateSnapshot {
    v1::FeeRateSnapshot {
        account_scope: Some(scope()),
        instrument: place_order().instrument,
        maker_fee_bps: Some(decimal("0")),
        taker_fee_bps: Some(decimal("1")),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(get_fee_rates_rules, v1::GetFeeRatesRequest, v1::GetFeeRatesRequest {
    context: Some(read_context()), account_scope: Some(scope()), instrument: place_order().instrument }, v, {
    "context is required" => { v.context = None; },
    "scope is required" => { v.account_scope = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "instrument is required" => { v.instrument = None; },
    "instrument scope agrees" => { v.instrument = position().instrument; }
});
contract_rules!(fee_snapshot_rules, v1::FeeRateSnapshot, fee_snapshot(), v, {
    "scope is required" => { v.account_scope = None; },
    "instrument is required" => { v.instrument = None; },
    "instrument scope agrees" => { v.instrument = position().instrument; },
    "maker fee is required" => { v.maker_fee_bps = None; },
    "maker fee is nonnegative" => { v.maker_fee_bps = Some(decimal("-1")); },
    "taker fee is required" => { v.taker_fee_bps = None; },
    "taker fee is nonnegative" => { v.taker_fee_bps = Some(decimal("-1")); },
    "maker rebate is positive" => { v.maker_rebate_bps = Some(decimal("0")); },
    "taker rebate is positive" => { v.taker_rebate_bps = Some(decimal("0")); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
failure_result_rules!(
    fee_result_rules,
    GetFeeRatesResult,
    get_fee_rates_result,
    Snapshot,
    Box::new(fee_snapshot())
);
contract_rules!(get_leverage_brackets_rules, v1::GetLeverageBracketsRequest, v1::GetLeverageBracketsRequest {
    context: Some(read_context()), account_scope: Some(futures_scope()), instrument: position().instrument }, v, {
    "context is required" => { v.context = None; },
    "scope is required" => { v.account_scope = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "instrument is required" => { v.instrument = None; },
    "instrument is futures" => { v.instrument = place_order().instrument; },
    "instrument scope agrees" => { v.account_scope = Some(scope()); }
});
fn leverage_brackets() -> v1::LeverageBracketSnapshot {
    v1::LeverageBracketSnapshot {
        account_scope: Some(futures_scope()),
        table: Some(risk_table()),
        notional_coefficient: None,
    }
}
contract_rules!(leverage_bracket_snapshot_rules, v1::LeverageBracketSnapshot, leverage_brackets(), v, {
    "scope is required" => { v.account_scope = None; },
    "table is required" => { v.table = None; },
    "table is valid" => { v.table.as_mut().unwrap().tiers.clear(); },
    "table scope agrees" => { v.account_scope = Some(scope()); },
    "coefficient is positive" => { v.notional_coefficient = Some(decimal("0")); }
});
failure_result_rules!(
    leverage_bracket_result_rules,
    GetLeverageBracketsResult,
    get_leverage_brackets_result,
    Snapshot,
    Box::new(leverage_brackets())
);
fn external_transfer() -> v1::ExternalTransferRecord {
    v1::ExternalTransferRecord {
        account: Some(account()),
        kind: 1,
        asset: "BTC".into(),
        amount: Some(decimal("1")),
        source_status: "confirmed".into(),
        update_time: transaction_time(1),
        ..Default::default()
    }
}
contract_rules!(external_transfer_request_rules, v1::GetExternalTransfersRequest, v1::GetExternalTransfersRequest {
    context: Some(read_context()), account: Some(account()), limit: 1, assets: vec!["BTC".into()], ..Default::default() }, v, {
    "context is required" => { v.context = None; },
    "account is required" => { v.account = None; },
    "account agrees with context" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "kind is known" => { v.kind = Some(999); },
    "limit is positive" => { v.limit = 0; },
    "limit fits native maximum" => { v.limit = 1001; },
    "assets are valid" => { v.assets.push(String::new()); },
    "assets are unique" => { v.assets.push("BTC".into()); }
});
contract_rules!(external_transfer_record_rules, v1::ExternalTransferRecord, external_transfer(), v, {
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "account is required" => { v.account = None; },
    "kind is known" => { v.kind = 999; },
    "asset is valid" => { v.asset.clear(); },
    "amount is required" => { v.amount = None; },
    "amount is positive" => { v.amount = Some(decimal("0")); },
    "status is known" => { v.status = Some(999); },
    "native status is nonempty" => { v.source_status.clear(); },
    "transaction id is nonempty" => { v.transaction_id = Some(String::new()); },
    "network is trimmed" => { v.network = Some(" network".into()); },
    "address is nonempty" => { v.address = Some(String::new()); },
    "exchange id is nonempty" => { v.exchange_transfer_id = Some(String::new()); },
    "fee needs asset" => { v.fee = Some(decimal("1")); },
    "fee asset needs fee" => { v.fee_asset = Some("BTC".into()); },
    "fee is nonnegative" => { v.fee = Some(decimal("-1")); v.fee_asset = Some("BTC".into()); },
    "fee asset is valid" => { v.fee = Some(decimal("1")); v.fee_asset = Some(String::new()); },
    "update time is required" => { v.update_time = None; },
    "update time has transaction provenance" => { v.update_time = source_time(1); }
});
fn external_transfer_batch() -> v1::ExternalTransferBatch {
    v1::ExternalTransferBatch {
        account: Some(account()),
        transfers: vec![external_transfer()],
        refused_rows: vec![],
    }
}
contract_rules!(external_transfer_batch_rules, v1::ExternalTransferBatch, external_transfer_batch(), v, {
    "account is required" => { v.account = None; },
    "refusals are valid" => { v.refused_rows.push(Default::default()); },
    "transfers are valid" => { v.transfers.push(Default::default()); },
    "transfer account agrees" => { v.account.as_mut().unwrap().account_uid = "other".into(); }
});
failure_result_rules!(
    external_transfer_result_rules,
    GetExternalTransfersResult,
    get_external_transfers_result,
    Batch,
    external_transfer_batch()
);

fn cross_scope() -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        wallet: v1::WalletKind::CrossMargin as i32,
        ..scope()
    }
}
fn loan_success() -> v1::LoanMutationSuccess {
    v1::LoanMutationSuccess {
        action: 1,
        asset: "BTC".into(),
        amount: Some(decimal("1")),
        transact_time: transaction_time(1),
        ..Default::default()
    }
}
contract_rules!(loan_mutation_request_rules, v1::LoanMutationRequest, v1::LoanMutationRequest {
    mutation: Some(mutation()), account_scope: Some(cross_scope()), action: 1, asset: "BTC".into(), amount: Some(decimal("1")) }, v, {
    "mutation is required" => { v.mutation = None; },
    "scope is required" => { v.account_scope = None; },
    "mutation account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "wallet is cross margin" => { v.account_scope = Some(scope()); },
    "action is known" => { v.action = 999; },
    "asset is valid" => { v.asset.clear(); },
    "amount is required" => { v.amount = None; },
    "amount is positive" => { v.amount = Some(decimal("0")); }
});
contract_rules!(loan_mutation_success_rules, v1::LoanMutationSuccess, loan_success(), v, {
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "action is known" => { v.action = 999; },
    "asset is valid" => { v.asset.clear(); },
    "amount is required" => { v.amount = None; },
    "amount is positive" => { v.amount = Some(decimal("0")); },
    "exchange id is nonempty" => { v.exchange_transaction_id = Some(String::new()); },
    "mutation is valid" => { v.mutation = Some(Default::default()); },
    "transaction time is required" => { v.transact_time = None; },
    "transaction time has source or producer provenance" => { v.transact_time = Some(timestamp(1, v1::TimestampKind::Receive)); }
});
failure_result_rules!(loan_mutation_result_rules, LoanMutationResult, loan_mutation_result, Success, loan_success(), record_problem: None);
macro_rules! borrow_request_rules {
    ($name:ident, $ty:ident) => {
        contract_rules!($name, v1::$ty, v1::$ty { context: Some(read_context()),
            account_scope: Some(cross_scope()), asset: "BTC".into() }, v, {
            "context is required" => { v.context = None; },
            "scope is required" => { v.account_scope = None; },
            "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
            "wallet is cross margin" => { v.account_scope = Some(scope()); },
            "asset is nonempty" => { v.asset.clear(); },
            "asset is trimmed" => { v.asset.push(' '); },
            "asset has no controls" => { v.asset = "B\u{0}TC".into(); }
        });
    };
}
borrow_request_rules!(borrow_capacity_request_rules, GetBorrowCapacityRequest);
borrow_request_rules!(next_borrow_rate_request_rules, GetNextBorrowRateRequest);
fn borrow_capacity() -> v1::BorrowCapacity {
    v1::BorrowCapacity {
        asset: "BTC".into(),
        maximum_borrowable: Some(decimal("0")),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
    }
}
contract_rules!(borrow_capacity_rules, v1::BorrowCapacity, borrow_capacity(), v, {
    "asset is valid" => { v.asset.clear(); },
    "capacity is required" => { v.maximum_borrowable = None; },
    "capacity is nonnegative" => { v.maximum_borrowable = Some(decimal("-1")); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
failure_result_rules!(
    borrow_capacity_result_rules,
    GetBorrowCapacityResult,
    get_borrow_capacity_result,
    Capacity,
    borrow_capacity()
);
fn next_borrow_rate() -> v1::NextBorrowRate {
    v1::NextBorrowRate {
        asset: "BTC".into(),
        hourly_rate: Some(decimal("0")),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
    }
}
contract_rules!(next_borrow_rate_rules, v1::NextBorrowRate, next_borrow_rate(), v, {
    "asset is valid" => { v.asset.clear(); },
    "hourly rate is nonnegative" => { v.hourly_rate = Some(decimal("-1")); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
failure_result_rules!(
    next_borrow_rate_result_rules,
    GetNextBorrowRateResult,
    get_next_borrow_rate_result,
    Rate,
    next_borrow_rate()
);
contract_rules!(borrow_interest_request_rules, v1::GetBorrowInterestRequest, v1::GetBorrowInterestRequest {
    context: Some(read_context()), account_scope: Some(cross_scope()), asset: "BTC".into(),
    start_time: source_time(0), end_time_exclusive: source_time(1000) }, v, {
    "context is required" => { v.context = None; },
    "scope is required" => { v.account_scope = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "wallet is cross margin" => { v.account_scope = Some(scope()); },
    "asset is valid" => { v.asset.clear(); },
    "start is required" => { v.start_time = None; },
    "end is required" => { v.end_time_exclusive = None; },
    "start has source provenance" => { v.start_time = Some(timestamp(0, v1::TimestampKind::Receive)); },
    "end has source provenance" => { v.end_time_exclusive = Some(timestamp(1000, v1::TimestampKind::Receive)); },
    "same-unit window is nonempty" => { v.end_time_exclusive = source_time(0); }
});
fn borrow_interest() -> v1::BorrowInterestRecord {
    v1::BorrowInterestRecord {
        asset: "BTC".into(),
        interest: Some(decimal("0")),
        principal: Some(decimal("1")),
        timestamp: source_time(1),
        ..Default::default()
    }
}
contract_rules!(borrow_interest_record_rules, v1::BorrowInterestRecord, borrow_interest(), v, {
    "namespace is valid" => { v.namespace = Some("INVALID".into()); },
    "asset is valid" => { v.asset.clear(); },
    "interest is required" => { v.interest = None; },
    "interest is nonnegative" => { v.interest = Some(decimal("-1")); },
    "principal is required" => { v.principal = None; },
    "principal is nonnegative" => { v.principal = Some(decimal("-1")); },
    "rate is nonnegative" => { v.interest_rate = Some(decimal("-1")); },
    "isolated symbol is valid" => { v.isolated_venue_symbol = Some("bad symbol".into()); },
    "timestamp is required" => { v.timestamp = None; },
    "timestamp has source provenance" => { v.timestamp = Some(timestamp(1, v1::TimestampKind::Receive)); }
});
contract_rules!(borrow_interest_batch_rules, v1::BorrowInterestBatch, v1::BorrowInterestBatch {
    records: vec![borrow_interest()], refused_rows: vec![] }, v, {
    "records are valid" => { v.records.push(Default::default()); },
    "refusals are valid" => { v.refused_rows.push(Default::default()); }
});
contract_rules!(borrow_interest_result_rules, v1::GetBorrowInterestResult, v1::GetBorrowInterestResult {
    outcome: Some(v1::get_borrow_interest_result::Outcome::Batch(v1::BorrowInterestBatch::default())) }, v, {
    "outcome is required" => { v.outcome = None; },
    "batch is valid" => { v.outcome = Some(v1::get_borrow_interest_result::Outcome::Batch(v1::BorrowInterestBatch { records: vec![Default::default()], refused_rows: vec![] })); },
    "failure is valid" => { v.outcome = Some(v1::get_borrow_interest_result::Outcome::Failure(Default::default())); }
});

fn okx_account() -> v1::AccountIdentity {
    v1::AccountIdentity {
        venue: v1::ExiVenue::Okx as i32,
        ..account()
    }
}
fn okx_read_context() -> v1::ReadContext {
    v1::ReadContext {
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(okx_account()),
            ..context()
        })),
        ..read_context()
    }
}
fn okx_mutation() -> v1::MutationIdentity {
    v1::MutationIdentity {
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(okx_account()),
            ..context()
        })),
        ..mutation()
    }
}
fn okx_target() -> v1::OkxLeverageTarget {
    v1::OkxLeverageTarget {
        instrument: Some(instrument(v1::ExiVenue::Okx, v1::MarketType::Futures)),
        margin_mode: v1::MarginMode::Cross as i32,
    }
}
contract_rules!(okx_leverage_target_rules, v1::OkxLeverageTarget, okx_target(), v, {
    "instrument is required" => { v.instrument = None; },
    "instrument is OKX" => { v.instrument = position().instrument; },
    "instrument is futures" => { v.instrument = Some(instrument(v1::ExiVenue::Okx, v1::MarketType::Spot)); },
    "margin mode is specified" => { v.margin_mode = 0; },
    "margin mode is known" => { v.margin_mode = 999; }
});
contract_rules!(get_okx_configuration_rules, v1::GetOkxAccountConfigurationRequest, v1::GetOkxAccountConfigurationRequest {
    context: Some(okx_read_context()), account: Some(okx_account()), leverage_target: Some(okx_target()) }, v, {
    "context is required" => { v.context = None; },
    "account is required" => { v.account = None; },
    "account is OKX" => { v.account = Some(account()); v.context = Some(read_context()); },
    "account matches context" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "target is valid" => { v.leverage_target = Some(Default::default()); }
});
contract_rules!(apply_okx_configuration_rules, v1::ApplyOkxAccountConfigurationRequest, v1::ApplyOkxAccountConfigurationRequest {
    mutation: Some(okx_mutation()), account: Some(okx_account()), action: v1::OkxAccountAdminAction::SetLeverage as i32,
    leverage_target: Some(okx_target()), leverage: Some(2) }, v, {
    "mutation is required" => { v.mutation = None; },
    "account is required" => { v.account = None; },
    "account is OKX" => { v.account = Some(account()); v.mutation = Some(mutation()); },
    "account matches context" => { v.account.as_mut().unwrap().account_uid = "other".into(); },
    "action is known" => { v.action = 999; },
    "non-leverage actions have no leverage options" => { v.action = v1::OkxAccountAdminAction::SetNetPositionMode as i32; },
    "leverage action needs target" => { v.leverage_target = None; },
    "leverage target is valid" => { v.leverage_target = Some(Default::default()); },
    "leverage is required" => { v.leverage = None; },
    "leverage is positive" => { v.leverage = Some(0); }
});
fn okx_configuration() -> v1::OkxAccountConfiguration {
    v1::OkxAccountConfiguration {
        account: Some(okx_account()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        ..Default::default()
    }
}
contract_rules!(okx_configuration_rules, v1::OkxAccountConfiguration, okx_configuration(), v, {
    "account is required" => { v.account = None; },
    "account is OKX" => { v.account = Some(account()); },
    "target needs leverage" => { v.leverage_target = Some(okx_target()); },
    "leverage needs target" => { v.leverage = Some(1); },
    "leverage is positive" => { v.leverage_target = Some(okx_target()); v.leverage = Some(0); },
    "observation is required" => { v.observed_at = None; },
    "observation is producer time" => { v.observed_at = source_time(1); }
});
failure_result_rules!(
    get_okx_configuration_result_rules,
    GetOkxAccountConfigurationResult,
    get_okx_account_configuration_result,
    Configuration,
    okx_configuration()
);
failure_result_rules!(
    apply_okx_configuration_result_rules,
    ApplyOkxAccountConfigurationResult,
    apply_okx_account_configuration_result,
    Configuration,
    okx_configuration()
);
fn recent_commit() -> v1::RecentDepthCommit {
    v1::RecentDepthCommit {
        native_version: "1".into(),
        receive_time: Some(timestamp(1, v1::TimestampKind::Receive)),
        ..Default::default()
    }
}
contract_rules!(recent_depth_request_rules, v1::RecentDepthCommitRequest, v1::RecentDepthCommitRequest {
    instrument: place_order().instrument, count: 1, demand_class: v1::DemandClass::Ordinary as i32 }, v, {
    "instrument is required" => { v.instrument = None; },
    "count is positive" => { v.count = 0; },
    "count fits wire maximum" => { v.count = 1001; },
    "demand is known" => { v.demand_class = 999; }
});
contract_rules!(recent_index_request_rules, v1::RecentIndexPriceRequest, v1::RecentIndexPriceRequest {
    index: Some(history_index()), demand_class: v1::DemandClass::Ordinary as i32 }, v, {
    "index is required" => { v.index = None; },
    "index is valid" => { v.index.as_mut().unwrap().venue = 0; },
    "demand is known" => { v.demand_class = 999; }
});
contract_rules!(recent_depth_commit_rules, v1::RecentDepthCommit, recent_commit(), v, {
    "version is nonempty" => { v.native_version.clear(); },
    "version is trimmed" => { v.native_version.push(' '); },
    "source time has source-event provenance" => { v.source_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "receive time is required" => { v.receive_time = None; },
    "receive time has receive provenance" => { v.receive_time = source_time(1); },
    "bid levels are valid" => { v.bids.push(v1::HistoricalDepthLevel::default()); },
    "ask levels are valid" => { v.asks.push(v1::HistoricalDepthLevel::default()); }
});
fn recent_depth_page() -> v1::RecentDepthCommitPage {
    v1::RecentDepthCommitPage {
        instrument: place_order().instrument,
        commits: vec![recent_commit()],
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
    }
}
contract_rules!(recent_depth_page_rules, v1::RecentDepthCommitPage, recent_depth_page(), v, {
    "instrument is required" => { v.instrument = None; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); },
    "commits fit wire maximum" => { v.commits = vec![recent_commit(); 1001]; },
    "commits are valid" => { v.commits.push(Default::default()); }
});
fn recent_index_page() -> v1::RecentIndexPricePage {
    v1::RecentIndexPricePage {
        index: Some(history_index()),
        observed_at: Some(timestamp(1, v1::TimestampKind::Producer)),
        native_range: Some(v1::Duration {
            duration_value: 3600,
            unit: v1::TimeUnit::Seconds as i32,
        }),
        records: vec![],
    }
}
contract_rules!(recent_index_page_rules, v1::RecentIndexPricePage, recent_index_page(), v, {
    "index is required" => { v.index = None; },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); },
    "native range is required" => { v.native_range = None; },
    "range is exactly one hour" => { v.native_range.as_mut().unwrap().duration_value = 3599; },
    "range unit is valid" => { v.native_range.as_mut().unwrap().unit = 999; },
    "records fit native maximum" => { v.records = vec![v1::HistoricalIndexPrice { identity: Some(history_identity()), price: Some(decimal("1")), source_granularity: None }; 1001]; },
    "records are valid" => { v.records.push(Default::default()); }
});
problem_result_rules!(
    recent_depth_result_rules,
    RecentDepthCommitResult,
    recent_depth_commit_result,
    Page,
    recent_depth_page()
);
problem_result_rules!(
    recent_index_result_rules,
    RecentIndexPriceResult,
    recent_index_price_result,
    Page,
    recent_index_page()
);
contract_rules!(feed_reset_rules, v1::FeedReset, v1::FeedReset { namespace: Some(namespace()), cause: 1, phase: 1, connection_epoch: 1,
    observed_at: Some(timestamp(1, v1::TimestampKind::Producer)), ..Default::default() }, v, {
    "namespace is required" => { v.namespace = None; },
    "cause is known" => { v.cause = 999; },
    "phase is known" => { v.phase = 999; },
    "epoch is nonzero" => { v.connection_epoch = 0; },
    "invalidated range is valid" => { v.invalidated_feed_sequences = Some(Default::default()); },
    "observation is required" => { v.observed_at = None; },
    "observation has producer provenance" => { v.observed_at = source_time(1); }
});
contract_rules!(get_execution_constraints_result_rules, v1::GetExecutionConstraintsResult, v1::GetExecutionConstraintsResult {
    outcome: Some(v1::get_execution_constraints_result::Outcome::Failure(Box::new(failure()))) }, v, {
    "outcome is required" => { v.outcome = None; },
    "constraints are valid" => { v.outcome = Some(v1::get_execution_constraints_result::Outcome::Constraints(Default::default())); },
    "failure is valid" => { v.outcome = Some(v1::get_execution_constraints_result::Outcome::Failure(Default::default())); }
});
contract_rules!(get_fills_request_rules, v1::GetFillsRequest, v1::GetFillsRequest {
    context: Some(read_context()), account_scope: Some(scope()), instrument: place_order().instrument, limit: 1, ..Default::default() }, v, {
    "context is required" => { v.context = None; },
    "scope is required" => { v.account_scope = None; },
    "context account agrees" => { v.account_scope.as_mut().unwrap().account.as_mut().unwrap().account_uid = "other".into(); },
    "instrument is required" => { v.instrument = None; },
    "instrument scope agrees" => { v.instrument = position().instrument; },
    "client id is valid" => { v.client_order_id = Some("bad id".into()); },
    "exchange id is nonempty" => { v.exchange_order_id = Some(String::new()); },
    "start has source provenance" => { v.start_time = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "end requires start" => { v.end_time_exclusive = source_time(1); },
    "end has source provenance" => { v.start_time = source_time(0); v.end_time_exclusive = Some(timestamp(1, v1::TimestampKind::Receive)); },
    "limit is positive" => { v.limit = 0; },
    "limit fits wire maximum" => { v.limit = 1001; }
});

fn kline_feed() -> v1::FeedKey {
    feed(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::EventFamily::Kline,
        v1::FeedParameters {
            interval: Some("1m".into()),
            ..Default::default()
        },
    )
}
fn open_span_candle() -> v1::OpenSpanCandle {
    v1::OpenSpanCandle {
        feed_key: Some(kline_feed()),
        outcome: Some(v1::open_span_candle::Outcome::Candle(v1::KlinePayload {
            is_final: Some(false),
            ..kline_value(60_000)
        })),
        observed_at: Some(timestamp(61_000, v1::TimestampKind::Receive)),
    }
}
contract_rules!(open_span_candle_rules, v1::OpenSpanCandle, open_span_candle(), v, {
    "feed is required" => { v.feed_key = None; },
    "feed is a Kline feed" => { v.feed_key = Some(trade_feed()); },
    "outcome is required" => { v.outcome = None; },
    "candle is validated" => { if let Some(v1::open_span_candle::Outcome::Candle(c)) = &mut v.outcome { c.open = None; } },
    "candle is forming" => { if let Some(v1::open_span_candle::Outcome::Candle(c)) = &mut v.outcome { c.is_final = Some(true); } },
    "candle finality is stated" => { if let Some(v1::open_span_candle::Outcome::Candle(c)) = &mut v.outcome { c.is_final = None; } },
    "observation is required" => { v.observed_at = None; },
    "candle observation is a receive time" => { v.observed_at = Some(timestamp(61_000, v1::TimestampKind::Producer)); },
    "problem is validated" => { v.outcome = Some(v1::open_span_candle::Outcome::Problem(v1::Problem::default())); },
    "problem observation is a receive or producer time" => {
        v.outcome = Some(v1::open_span_candle::Outcome::Problem(problem()));
        v.observed_at = source_time(61_000);
    }
});

#[test]
fn an_open_span_problem_is_observed_at_a_receive_or_producer_time() {
    for kind in [v1::TimestampKind::Receive, v1::TimestampKind::Producer] {
        let item = v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::OpenSpanCandle(
                v1::OpenSpanCandle {
                    outcome: Some(v1::open_span_candle::Outcome::Problem(problem())),
                    observed_at: Some(timestamp(61_000, kind)),
                    ..open_span_candle()
                },
            )),
        };
        item.validate_contract()
            .expect("an open-span problem item validates");
    }
}

/// A consumer carries a depth book across connections by its venue sequence
/// only where every connection shares that sequence. Coinbase spot's
/// `sequence_num` counts one connection's messages, Kraken futures' `seq`
/// numbers one subscription, and Kraken spot's book carries no sequence
/// (`docs/venues/coinbase.md`, `docs/venues/kraken.md`).
#[test]
fn only_a_shared_book_sequence_joins_across_connections() {
    use v1::{ExiVenue as V, MarketType as M};
    for venue in [
        V::Binance,
        V::Bybit,
        V::Okx,
        V::Mexc,
        V::Kraken,
        V::Kucoin,
        V::Coinbase,
        V::Gateio,
    ] {
        for market in [M::Spot, M::Futures] {
            let unshared = matches!(
                (venue, market),
                (V::Coinbase, M::Spot) | (V::Kraken, M::Spot) | (V::Kraken, M::Futures)
            );
            assert_eq!(
                exi_contract::public_depth_book_joins_across_connections(venue, market),
                !unshared,
                "{venue:?} {market:?}"
            );
        }
    }
}

fn namespace_prefix(prefix: &str) -> v1::NamespacePrefix {
    v1::NamespacePrefix {
        venue: v1::ExiVenue::Binance as i32,
        prefix: prefix.into(),
    }
}

fn namespace_registration() -> v1::NamespaceRegistration {
    v1::NamespaceRegistration {
        namespace: "beta".into(),
        prefixes: vec![namespace_prefix("bn_b1_")],
    }
}

// Rule: a registration names a namespace by the namespace grammar, never
// foreign, and at least one prefix, each a wire-valid client order ID on a
// known venue; a repeated prefix is allowed and taken once by EXI.
// Module/interface: exi_contract validation of the two registration requests
// and their results.
contract_rules!(register_namespace_request_rules, v1::RegisterNamespaceRequest, v1::RegisterNamespaceRequest {
    namespace: "alpha".into(), prefixes: vec![namespace_prefix("bn_a1_"), namespace_prefix("bn_a1_")] }, v, {
    "namespace is required" => { v.namespace.clear(); },
    "foreign is never registered" => { v.namespace = "foreign".into(); },
    "namespace follows the grammar" => { v.namespace = "Alpha".into(); },
    "a prefix is required" => { v.prefixes.clear(); },
    "a prefix is not empty" => { v.prefixes[1].prefix.clear(); },
    "a prefix is trimmed" => { v.prefixes[1].prefix = " bn_a1_".into(); },
    "a prefix uses the wire characters" => { v.prefixes[1].prefix = "bn SE".into(); },
    "a prefix fits the wire bound" => { v.prefixes[1].prefix = "b".repeat(37); },
    "a prefix names a venue" => { v.prefixes[1].venue = 0; },
    "a prefix names a known venue" => { v.prefixes[1].venue = 999; }
});
contract_rules!(remove_namespace_prefix_request_rules, v1::RemoveNamespacePrefixRequest, v1::RemoveNamespacePrefixRequest {
    namespace: "beta".into(), prefix: Some(namespace_prefix("bn_b1_")) }, v, {
    "namespace is required" => { v.namespace.clear(); },
    "foreign is never registered" => { v.namespace = "foreign".into(); },
    "a prefix is required" => { v.prefix = None; },
    "the prefix is not empty" => { v.prefix.as_mut().unwrap().prefix.clear(); },
    "the prefix names a venue" => { v.prefix.as_mut().unwrap().venue = 0; }
});
contract_rules!(namespace_registration_rules, v1::NamespaceRegistration, namespace_registration(), v, {
    "namespace is required" => { v.namespace.clear(); },
    "foreign holds no registration" => { v.namespace = "foreign".into(); },
    "each prefix is valid" => { v.prefixes[0].prefix.clear(); }
});
failure_result_rules!(
    register_namespace_result_rules,
    RegisterNamespaceResult,
    register_namespace_result,
    Registration,
    namespace_registration()
);
failure_result_rules!(
    remove_namespace_prefix_result_rules,
    RemoveNamespacePrefixResult,
    remove_namespace_prefix_result,
    Registration,
    namespace_registration()
);

// Rule: `ORDER_EXECUTION_CONSTRAINT_RPI` carries no expiry and
// `ORDER_EXECUTION_CONSTRAINT_GTD` requires a `SourceEvent` `expires_at`;
// every other constraint and market/foreign order forbids `expires_at`.
// Module/interface: `OrderRecord::validate_contract`.
#[test]
fn order_record_rpi_and_gtd_expiry_rules() {
    let base = || v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope()),
            instrument: Some(instrument(v1::ExiVenue::Binance, v1::MarketType::Spot)),
            client_order_id: Some("bn_a2_BTCUSDT_t0123456789abcdef".into()),
            exchange_order_id: Some("100".into()),
        }),
        side: Some(v1::OrderSide::Buy as i32),
        order_type: Some(v1::OrderType::Limit as i32),
        original_size: Some(order_size()),
        price: Some(decimal("100")),
        execution_constraint: Some(v1::OrderExecutionConstraint::Gtc as i32),
        expires_at: None,
        state: v1::OrderState::Live as i32,
        observed_at: Some(v1::Timestamp {
            epoch_value: 1_700_000_000_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        }),
        ..Default::default()
    };
    let expiry = v1::Timestamp {
        epoch_value: 1_700_086_400_000,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    };

    let mut rpi = base();
    rpi.execution_constraint = Some(v1::OrderExecutionConstraint::Rpi as i32);
    rpi.validate_contract()
        .expect("RPI without expiry is valid");
    rpi.expires_at = Some(expiry);
    assert!(rpi.validate_contract().is_err(), "RPI forbids expires_at");

    let mut gtd = base();
    gtd.execution_constraint = Some(v1::OrderExecutionConstraint::Gtd as i32);
    assert!(gtd.validate_contract().is_err(), "GTD requires expires_at");
    gtd.expires_at = Some(expiry);
    gtd.validate_contract()
        .expect("GTD with SourceEvent expiry is valid");
    gtd.expires_at = Some(v1::Timestamp {
        kind: v1::TimestampKind::Producer as i32,
        ..expiry
    });
    assert!(
        gtd.validate_contract().is_err(),
        "GTD expires_at must be SourceEvent"
    );

    let mut gtc = base();
    gtc.expires_at = Some(expiry);
    assert!(gtc.validate_contract().is_err(), "GTC forbids expires_at");
}

#[test]
fn okx_spot_taker_volume_is_unsupported_not_missing() {
    use exi_contract::public_matrix::{
        declared_state, PublicFamilyDeclarationState, PUBLIC_EVENT_FAMILIES,
    };

    assert!(matches!(
        declared_state(
            v1::ExiVenue::Okx,
            v1::MarketType::Spot,
            v1::EventFamily::TakerVolume,
        ),
        Some(PublicFamilyDeclarationState::Unsupported)
    ));
    for family in PUBLIC_EVENT_FAMILIES {
        assert!(
            !matches!(
                declared_state(v1::ExiVenue::Okx, v1::MarketType::Spot, family),
                Some(PublicFamilyDeclarationState::Missing)
            ),
            "OKX Spot {family:?} is declared missing"
        );
    }
}
