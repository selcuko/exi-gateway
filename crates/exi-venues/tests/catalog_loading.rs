//! A venue adapter that looks a feed or a request up in its catalog keeps the
//! feed pending, or answers the request with the retryable catalog problem,
//! while the market's catalog has not been read. It refuses only once a read
//! catalog lacks the symbol.
//!
//! Governing rules: `docs/governance.md` § What EXI holds ("A copy never
//! stands for 'the venue has nothing here'") and the failure scope in
//! `docs/implementation/streams.md`. Each catalog is installed through
//! the venue's public catalog decoder from a retained catalog body. A venue's
//! catalog is process-global, so this file runs as its own test process and
//! each case reads and installs one venue's catalog only. The cases judge the
//! answers in sequence; they do not race a lookup against an install.
// The helpers and imports only the capture tests use are unused without `corpora`.
#![cfg_attr(not(feature = "corpora"), allow(dead_code, unused_imports))]

use exi_contract::{
    format_instrument_id, public_metric_interval_variants, v1, validate_public_feed_parameters,
};
use exi_venues::clock::WallClock;
use exi_venues::kline_interval::KlineIntervalBoundary;
use exi_venues::venue::dispatch::{decode_error, plan_failure, validation_failure};
use exi_venues::venue::execution_seam::{ResyncInstruments, VenueExecution};
use exi_venues::venue::historical::{
    FundingHistoryVenueError, FundingRatePageRequest, HistoricalInterval, HistoricalVenueError,
    KlinePageRequest,
};
use exi_venues::venue::history_acquisition::{
    HistoryAcquisition, HistorySources, PublicHistoryCall,
};
use exi_venues::venue::language::{CallScope, DispatchFailure, ExecutionCall, MutationDispatch};
use exi_venues::venue::public_seam::{PublicTopicError, RiskTierVenueError};
use exi_venues::venue::supplement_seam::SupplementError;
use exi_venues::venue::CATALOG_NOT_DISCOVERED_ERROR_ID;
use exi_venues::venue_registry::{self, binance, kraken, kucoin, okx};
use exi_venues::{
    RestAuthority, SafetyReservations, SecretValue, VenueAccount, VenueConfig, VenueCredentials,
    VenueEndpoints, VenueHttpSettings,
};
use p256::pkcs8::{EncodePrivateKey, LineEnding};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};

/// In every retained catalog below. Kraken futures names the same pair
/// PFETHUSD instead.
const PRESENT: &str = "ETHUSDT";
/// In none of them.
const ABSENT: &str = "ZZZZUSDT";

fn feed(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    symbol: &str,
    family: v1::EventFamily,
    interval: Option<&str>,
) -> v1::FeedKey {
    v1::FeedKey {
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format_instrument_id(venue, market, symbol),
            venue: venue as i32,
            market_type: market as i32,
            venue_symbol: symbol.to_owned(),
        }),
        family: family as i32,
        parameters: Some(v1::FeedParameters {
            interval: interval.map(str::to_owned),
            ..Default::default()
        }),
    }
}

fn trade(venue: v1::ExiVenue, symbol: &str) -> v1::FeedKey {
    feed(
        venue,
        v1::MarketType::Spot,
        symbol,
        v1::EventFamily::Trade,
        None,
    )
}

/// The subscription topic the lane asks the venue adapter for.
fn topic(feed: &v1::FeedKey) -> Result<(), PublicTopicError> {
    let admission = validate_public_feed_parameters(feed).expect("the feed is admissible");
    venue_registry::venue(admission.venue())
        .expect("the venue is registered")
        .topic(&admission, feed)
        .map(drop)
}

fn base_url() -> url::Url {
    url::Url::parse("https://example.invalid").expect("test endpoint must parse")
}

fn endpoints() -> VenueEndpoints {
    let base = base_url();
    VenueEndpoints {
        spot_rest: base.clone(),
        futures_rest: base.clone(),
        spot_public_ws: base.clone(),
        futures_public_ws: base.clone(),
        spot_business_ws: base.clone(),
        futures_business_ws: base.clone(),
        spot_private_ws: base.clone(),
        futures_private_ws: base,
    }
}

/// The REST read the lane's poller plans for a REST-served feed.
fn plan(venue: v1::ExiVenue, feed: v1::FeedKey) -> Result<(), SupplementError> {
    venue_registry::venue(venue)
        .expect("the venue is registered")
        .supplement()
        .expect("the venue has REST supplements")
        // A stated wall time: the plan's time window is not judged here.
        .plan(&endpoints(), feed, 1, 1_800_000_000_000)
        .map(drop)
}

fn identity(venue: v1::ExiVenue, market: v1::MarketType, symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(venue, market, symbol),
        venue: venue as i32,
        market_type: market as i32,
        venue_symbol: symbol.to_owned(),
    }
}

/// One hourly candle page, as the historical service asks a venue for it.
fn hour_page(instrument: &v1::InstrumentIdentity) -> KlinePageRequest<'_> {
    KlinePageRequest {
        instrument,
        market: instrument.market_type(),
        interval: HistoricalInterval {
            canonical: "1h",
            boundary: KlineIntervalBoundary::Fixed {
                duration_ms: 3_600_000,
            },
            calendar_week_anchor: None,
            wire: "1H",
        },
        cursor_ms: 1_791_428_400_000,
        end_inclusive_ms: 1_791_431_999_999,
        page_end_exclusive_ms: 1_791_432_000_000,
        page_size: 1,
        wire_page_size: 1,
    }
}

/// The historical service's candle request for one instrument.
fn candles(instrument: &v1::InstrumentIdentity) -> Result<(), HistoricalVenueError> {
    venue_registry::venue(v1::ExiVenue::try_from(instrument.venue).expect("known venue"))
        .expect("the venue is registered")
        .kline_request(&mut base_url(), &hour_page(instrument))
}

/// A public history call answered with `catalog` as the registry's snapshot
/// of the call's market. The cases here are answered before any venue read.
fn history(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    call: &PublicHistoryCall,
    catalog: Option<v1::CatalogSnapshot>,
) -> Result<(), v1::Problem> {
    let client = reqwest::Client::new();
    let adapter = venue_registry::venue(venue).expect("the venue is registered");
    let config = VenueConfig {
        venue,
        http: http_settings(),
        settings: adapter
            .settings(&BTreeMap::new(), None)
            .expect("public settings need no credentials"),
        credentials: None,
        account: None,
        endpoints_override: Some(endpoints()),
    };
    let authority = RestAuthority::new(
        std::slice::from_ref(&config),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        WallClock::System,
    )
    .expect("a public REST authority builds without venue contact");
    let endpoints = endpoints();
    let mut acquisition = HistoryAcquisition::new(
        &client,
        &authority,
        CallScope::new("catalog-loading", None),
        venue,
        market,
        HistorySources {
            endpoints: &endpoints,
            credential: None,
            catalog,
        },
    );
    let base = base_url();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a test runtime builds")
        .block_on(
            venue_registry::venue(venue)
                .expect("the venue is registered")
                .history(call, &base, &mut acquisition),
        )
        .map(drop)
}

fn trades(instrument: v1::InstrumentIdentity) -> PublicHistoryCall {
    let time = |epoch_value| v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    };
    PublicHistoryCall::GetHistoricalTrades(v1::HistoricalTradeRequest {
        instrument: Some(instrument),
        start_time: Some(time(1_791_428_400_000)),
        end_time_exclusive: Some(time(1_791_428_460_000)),
        page_size: 100,
        continuation: None,
        demand_class: v1::DemandClass::Ordinary as i32,
        credential_account: None,
        kind: v1::HistoricalTradeKind::Individual as i32,
        native_start_id: None,
    })
}

fn index_candles(venue: v1::ExiVenue, market: v1::MarketType, symbol: &str) -> PublicHistoryCall {
    let time = |epoch_value| v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    };
    PublicHistoryCall::GetHistoricalIndexPriceKlines(v1::HistoricalIndexPriceKlineRequest {
        index: Some(v1::IndexIdentity {
            venue: venue as i32,
            market_type: market as i32,
            native_index_symbol: symbol.to_owned(),
            quote_asset: "USDT".to_owned(),
        }),
        start_time: Some(time(1_791_428_400_000)),
        end_time_exclusive: Some(time(1_791_432_000_000)),
        page_size: 1,
        continuation: None,
        demand_class: v1::DemandClass::Ordinary as i32,
        credential_account: None,
        interval: "1h".to_owned(),
    })
}

fn account_scope(venue: v1::ExiVenue, wallet: v1::WalletKind) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: venue as i32,
            account_uid: "account-a".to_owned(),
        }),
        wallet: wallet as i32,
    }
}

/// A limit buy of 0.01 `symbol`, as a strategy places it.
fn limit_buy(venue: v1::ExiVenue, market: v1::MarketType, symbol: &str) -> v1::PlaceOrderRequest {
    let wallet = match market {
        v1::MarketType::Futures => v1::WalletKind::Futures,
        _ => v1::WalletKind::Spot,
    };
    let scope = account_scope(venue, wallet);
    let account = scope.account.clone().expect("the scope names an account");
    let decimal = |text: &str| {
        exi_venues::venue::parse_venue_decimal(text.as_bytes()).expect("a test decimal")
    };
    v1::PlaceOrderRequest {
        mutation: Some(v1::MutationIdentity {
            command_id: "command-a".to_owned(),
            namespace: Some("gamma".to_owned()),
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(account),
                namespace: "gamma".to_owned(),
            })),
        }),
        account_scope: Some(scope),
        instrument: Some(identity(venue, market, symbol)),
        side: v1::OrderSide::Buy as i32,
        order_type: v1::OrderType::Limit as i32,
        size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(decimal("0.01"))),
        }),
        price: Some(decimal("2000.01")),
        execution_constraint: Some(v1::OrderExecutionConstraint::Gtc as i32),
        reduce_only: false,
        position_side: v1::PositionSide::OneWay as i32,
        margin_side_effect: v1::MarginSideEffect::None as i32,
        client_order_id: "gam0123456789abcde".to_owned(),
        risk_reducing_exit: None,
        margin_mode: v1::MarginMode::Unspecified as i32,
        read_back: false,
    }
}

/// The venue's validation of an order, run before any venue contact, and the
/// answer EXI gives the consumer when it refuses.
fn validate_order(
    execution: &dyn VenueExecution,
    order: &v1::PlaceOrderRequest,
) -> Result<(), Box<v1::OperationFailure>> {
    let call = ExecutionCall::PlaceOrder(order.clone());
    execution
        .validate(&call)
        .map_err(|problem| Box::new(validation_failure(&call, problem)))
}

/// An order whose catalog has not been read is answered with a retryable
/// failure carrying the catalog problem.
fn assert_order_waits(venue: v1::ExiVenue, answer: Result<(), Box<v1::OperationFailure>>) {
    assert!(
        matches!(
            answer.as_ref().err().map(|failure| &**failure),
            Some(v1::OperationFailure {
                failure: Some(v1::operation_failure::Failure::Retryable(v1::RetryableFailure {
                    problem: Some(problem),
                    ..
                })),
            }) if problem.error_id == CATALOG_NOT_DISCOVERED_ERROR_ID
        ),
        "{venue:?} order before its catalog is read: {answer:?}"
    );
}

/// A mutation refused while planning because its catalog has not been read
/// is retryable and was not sent.
fn assert_mutation_not_sent(venue: v1::ExiVenue, refused: &(dyn std::error::Error + 'static)) {
    assert!(
        matches!(
            plan_failure(refused, Some(MutationDispatch::RiskIncreasing)),
            DispatchFailure::RetryableNotApplied { .. }
        ),
        "{venue:?} order before its catalog is read is not a retryable unsent mutation"
    );
}

/// The venue's private execution surface, built without contacting it.
fn execution(venue: v1::ExiVenue) -> Box<dyn VenueExecution> {
    let adapter = venue_registry::venue(venue).expect("the venue is registered");
    // Coinbase names a CDP key and signs with an EC key; the others take a
    // base64 HMAC secret. Kraken also holds a futures key pair.
    let hmac_secret = "dGVzdC1zZWNyZXQ=";
    let (api_key, api_secret) = if venue == v1::ExiVenue::Coinbase {
        let pem = p256::SecretKey::from_slice(&[7; 32])
            .expect("a valid test scalar")
            .to_pkcs8_pem(LineEnding::LF)
            .expect("the test key encodes")
            .to_string();
        ("organizations/test/apiKeys/test".to_owned(), pem)
    } else {
        ("test-api-key".to_owned(), hmac_secret.to_owned())
    };
    let credentials = VenueCredentials {
        api_key: SecretValue::new(api_key),
        api_secret: SecretValue::new(api_secret),
        api_passphrase: matches!(venue, v1::ExiVenue::Kucoin | v1::ExiVenue::Okx)
            .then(|| SecretValue::new("passphrase".to_owned())),
    };
    let values = if venue == v1::ExiVenue::Kraken {
        BTreeMap::from([
            (
                "EXI_KRAKEN_FUTURES_API_KEY".to_owned(),
                "test-futures-key".to_owned(),
            ),
            (
                "EXI_KRAKEN_FUTURES_API_SECRET".to_owned(),
                hmac_secret.to_owned(),
            ),
        ])
    } else {
        BTreeMap::new()
    };
    let config = VenueConfig {
        venue,
        http: http_settings(),
        settings: adapter
            .settings(&values, Some(&credentials))
            .expect("venue settings build"),
        credentials: Some(credentials),
        account: Some(VenueAccount {
            account_uid: "account-a".to_owned(),
            venue_account_id: Some("venue-account-a".to_owned()),
        }),
        endpoints_override: Some(endpoints()),
    };
    let authority = RestAuthority::new(
        std::slice::from_ref(&config),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        WallClock::System,
    )
    .expect("a REST authority builds without venue contact");
    adapter
        .execution(
            &config,
            reqwest::Client::new(),
            authority,
            exi_venues::namespaces::Namespaces::default(),
        )
        .expect("the venue execution surface builds")
}

fn http_settings() -> VenueHttpSettings {
    VenueHttpSettings {
        spot_receive_window_ms: 5_000,
        futures_receive_window_ms: 5_000,
        timeout_ms: 5_000,
        pool_max_idle_per_host: 1,
        pool_idle_timeout_ms: 1_000,
        connect_timeout_ms: 1_000,
        tcp_keepalive_ms: 1_000,
    }
}

fn not_read(answer: &Result<(), v1::Problem>) -> bool {
    answer
        .as_ref()
        .is_err_and(|problem| problem.error_id == CATALOG_NOT_DISCOVERED_ERROR_ID)
}

/// Whether a venue row was refused with the catalog problem.
fn row_waits(row: &v1::RowRefusal) -> bool {
    row.problem
        .as_ref()
        .is_some_and(|problem| problem.error_id == CATALOG_NOT_DISCOVERED_ERROR_ID)
}

#[cfg(feature = "corpora")]
fn install(venue: v1::ExiVenue, market: v1::MarketType, relative: &str) {
    let body = exi_test::corpora::read(relative);
    venue_registry::venue(venue)
        .expect("the venue is registered")
        .decode_catalog(
            market,
            &[body.as_slice()],
            v1::Timestamp {
                epoch_value: 1_791_434_672_138,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
        )
        .expect("the retained catalog decodes");
}

#[cfg(feature = "corpora")]
fn assert_subscriptions(venue: v1::ExiVenue, catalog: &str) {
    let pending = topic(&trade(venue, PRESENT));
    assert!(
        matches!(pending, Err(PublicTopicError::CatalogPending { .. })),
        "{venue:?} before its catalog is read: {pending:?}"
    );
    install(venue, v1::MarketType::Spot, catalog);
    let present = topic(&trade(venue, PRESENT));
    assert!(present.is_ok(), "{venue:?} {PRESENT}: {present:?}");
    let missing = topic(&trade(venue, ABSENT));
    assert!(
        matches!(missing, Err(PublicTopicError::UnknownInstrument)),
        "{venue:?} {ABSENT}: {missing:?}"
    );
}

/// A futures REST read of `family`, at the venue's first declared interval
/// when the family has intervals. `refused` names the venue's existing
/// refusal of a symbol its read catalog lacks.
#[cfg(feature = "corpora")]
fn assert_rest_reads(
    venue: v1::ExiVenue,
    family: v1::EventFamily,
    present: &str,
    catalog: &str,
    refused: fn(&SupplementError) -> bool,
) {
    let interval = public_metric_interval_variants(venue, v1::MarketType::Futures, family).first();
    let read = |symbol: &str| {
        feed(
            venue,
            v1::MarketType::Futures,
            symbol,
            family,
            interval.copied(),
        )
    };
    let pending = plan(venue, read(present));
    assert!(
        matches!(pending, Err(SupplementError::CatalogNotLoaded { .. })),
        "{venue:?} futures before its catalog is read: {pending:?}"
    );
    install(venue, v1::MarketType::Futures, catalog);
    let planned = plan(venue, read(present));
    assert!(planned.is_ok(), "{venue:?} futures {present}: {planned:?}");
    let missing = plan(venue, read(ABSENT));
    assert!(
        missing.as_ref().is_err_and(refused),
        "{venue:?} futures {ABSENT}: {missing:?}"
    );
}

fn instrument_unavailable(error: &SupplementError) -> bool {
    matches!(error, SupplementError::InstrumentUnavailable { .. })
}

#[cfg(feature = "corpora")]
#[test]
fn kucoin_feeds_wait_for_their_catalog() {
    // KuCoin finds an index by scanning its futures instruments, so a miss is
    // told apart by the registry snapshot the history service passes in.
    let index = index_candles(v1::ExiVenue::Kucoin, v1::MarketType::Futures, ".KZZZZUSDT");
    let pending = history(v1::ExiVenue::Kucoin, v1::MarketType::Futures, &index, None);
    assert!(
        not_read(&pending),
        "KuCoin index candles with no catalog snapshot: {pending:?}"
    );
    let missing = history(
        v1::ExiVenue::Kucoin,
        v1::MarketType::Futures,
        &index,
        Some(v1::CatalogSnapshot::default()),
    );
    assert!(
        missing.is_err() && !not_read(&missing),
        "KuCoin index candles against a catalog without the index: {missing:?}"
    );
    let order = limit_buy(v1::ExiVenue::Kucoin, v1::MarketType::Spot, PRESENT);
    let refused = kucoin::KucoinExecutionCodec::place_order(&order)
        .expect_err("a KuCoin order needs the spot catalog");
    assert_mutation_not_sent(v1::ExiVenue::Kucoin, &refused);
    let kucoin_execution = execution(v1::ExiVenue::Kucoin);
    assert_order_waits(
        v1::ExiVenue::Kucoin,
        validate_order(kucoin_execution.as_ref(), &order),
    );
    let resync = kucoin_execution.resync_instruments(v1::WalletKind::Spot);
    assert!(
        matches!(&resync, Err(problem) if problem.error_id == CATALOG_NOT_DISCOVERED_ERROR_ID),
        "KuCoin correction read before the catalog is read is not the catalog problem"
    );
    // A venue answer that names an instrument of a catalog not read yet
    // refuses that row with the catalog problem; once read, the row is judged
    // on its own fields.
    let open_order_refusals = || {
        kucoin::KucoinExecutionResponseDecoder::decode_open_orders_page(
            &v1::GetOpenOrdersRequest {
                instrument: Some(identity(
                    v1::ExiVenue::Kucoin,
                    v1::MarketType::Spot,
                    PRESENT,
                )),
                account_scope: Some(account_scope(v1::ExiVenue::Kucoin, v1::WalletKind::Spot)),
                ..Default::default()
            },
            1,
            br#"{"code":"200000","data":[{"symbol":"ETH-USDT"}]}"#,
            1_791_434_672_138,
        )
        .expect("the open-orders page decodes")
        .refused_rows
    };
    let refused = open_order_refusals();
    assert!(
        matches!(refused.as_slice(), [row] if row_waits(row)),
        "KuCoin open-order row before the catalog is read: {refused:?}"
    );
    let futures = identity(v1::ExiVenue::Kucoin, v1::MarketType::Futures, PRESENT);
    let funding = venue_registry::venue(v1::ExiVenue::Kucoin)
        .expect("the venue is registered")
        .funding_history(v1::MarketType::Futures)
        .expect("KuCoin futures serves funding history")
        .funding_rate_request(
            &mut base_url(),
            &FundingRatePageRequest {
                instrument: &futures,
                start_ms: 1_791_405_872_138,
                end_exclusive_ms: 1_791_434_672_138,
                observed_at_ms: 1_791_434_672_138,
                page_size: 1,
                boundary_rows: &[],
            },
        );
    assert!(
        matches!(funding, Err(FundingHistoryVenueError::CatalogNotRead)),
        "KuCoin funding before its catalog is read: {funding:?}"
    );
    // KuCoin serves its depth snapshots over REST, so the spot snapshot read
    // is judged beside the spot subscription, on the same spot catalog.
    let snapshot = |symbol: &str| v1::FeedKey {
        parameters: Some(v1::FeedParameters {
            depth_levels: Some(kucoin::KUCOIN_SPOT_DEPTH_LEVELS),
            ..Default::default()
        }),
        ..feed(
            v1::ExiVenue::Kucoin,
            v1::MarketType::Spot,
            symbol,
            v1::EventFamily::DepthSnapshot,
            None,
        )
    };
    let pending = plan(v1::ExiVenue::Kucoin, snapshot(PRESENT));
    assert!(
        matches!(pending, Err(SupplementError::CatalogNotLoaded { .. })),
        "KuCoin spot snapshot before its catalog is read: {pending:?}"
    );
    assert_subscriptions(v1::ExiVenue::Kucoin, "kucoin/spot/catalogs/000.body");
    let planned = plan(v1::ExiVenue::Kucoin, snapshot(PRESENT));
    assert!(
        planned.is_ok(),
        "KuCoin spot snapshot {PRESENT}: {planned:?}"
    );
    let placed = kucoin::KucoinExecutionCodec::place_order(&order);
    assert!(
        placed.is_ok(),
        "KuCoin order for {PRESENT}: {:?}",
        placed.err()
    );
    let validated = validate_order(kucoin_execution.as_ref(), &order);
    assert!(
        validated.is_ok(),
        "KuCoin order validation for {PRESENT}: {validated:?}"
    );
    assert!(
        matches!(
            kucoin_execution.resync_instruments(v1::WalletKind::Spot),
            Ok(ResyncInstruments::Instruments(instruments)) if !instruments.is_empty()
        ),
        "KuCoin correction read after the catalog is read names no instruments"
    );
    let refused = open_order_refusals();
    assert!(
        matches!(refused.as_slice(), [row] if row.problem.is_some() && !row_waits(row)),
        "KuCoin open-order row without its order fields after the catalog is read: {refused:?}"
    );
    let missing = plan(v1::ExiVenue::Kucoin, snapshot(ABSENT));
    assert!(
        missing.as_ref().is_err_and(instrument_unavailable),
        "KuCoin spot snapshot {ABSENT}: {missing:?}"
    );
    assert_rest_reads(
        v1::ExiVenue::Kucoin,
        v1::EventFamily::OpenInterest,
        PRESENT,
        "kucoin/futures/catalogs/000.body",
        instrument_unavailable,
    );
}

#[cfg(feature = "corpora")]
#[test]
fn okx_feeds_wait_for_their_catalog() {
    let order = limit_buy(v1::ExiVenue::Okx, v1::MarketType::Spot, PRESENT);
    let refused = okx::OkxExecutionCodec::place_order(&order)
        .expect_err("an OKX order needs the spot catalog");
    assert_mutation_not_sent(v1::ExiVenue::Okx, &refused);
    let okx_execution = execution(v1::ExiVenue::Okx);
    assert_order_waits(
        v1::ExiVenue::Okx,
        validate_order(okx_execution.as_ref(), &order),
    );
    let spot = identity(v1::ExiVenue::Okx, v1::MarketType::Spot, PRESENT);
    let pending = candles(&spot);
    assert!(
        matches!(pending, Err(HistoricalVenueError::CatalogNotRead)),
        "OKX candles before the catalog is read: {pending:?}"
    );
    let pending = history(
        v1::ExiVenue::Okx,
        v1::MarketType::Spot,
        &trades(spot.clone()),
        None,
    );
    assert!(
        not_read(&pending),
        "OKX trade history before the catalog is read: {pending:?}"
    );
    assert_subscriptions(v1::ExiVenue::Okx, "okx/spot/catalogs/000.body");
    let validated = validate_order(okx_execution.as_ref(), &order);
    assert!(
        validated.is_ok(),
        "OKX order validation for {PRESENT}: {validated:?}"
    );
    let present = candles(&spot);
    assert!(present.is_ok(), "OKX candles for {PRESENT}: {present:?}");
    let missing = candles(&identity(v1::ExiVenue::Okx, v1::MarketType::Spot, ABSENT));
    assert!(
        matches!(missing, Err(HistoricalVenueError::NativeInstrument(_))),
        "OKX candles for {ABSENT}: {missing:?}"
    );
    assert_rest_reads(
        v1::ExiVenue::Okx,
        v1::EventFamily::TakerVolume,
        PRESENT,
        "okx/futures/catalogs/000.body",
        |error| matches!(error, SupplementError::Catalog(_)),
    );
}

#[cfg(feature = "corpora")]
#[test]
fn kraken_feeds_wait_for_their_catalog() {
    // A futures cash account states balances by asset code and by contract;
    // only a contract code needs the futures catalog to be told apart.
    let balances = |code: &str| {
        let body = format!(
            r#"{{"result":"success","serverTime":"2026-10-08T00:00:00.000Z","accounts":{{"cash":{{"type":"cashAccount","balances":{{"{code}":"1"}}}}}}}}"#
        );
        kraken::KrakenExecutionResponseDecoder::decode_futures_balances(
            &v1::GetBalancesRequest {
                context: None,
                account_scope: Some(account_scope(v1::ExiVenue::Kraken, v1::WalletKind::Futures)),
                assets: Vec::new(),
            },
            body.as_bytes(),
            v1::Timestamp {
                epoch_value: 1_791_434_672_138,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
        )
    };
    let read = balances("pf_ethusd").expect_err("a contract code needs the futures catalog");
    assert!(
        matches!(
            decode_error(None, Some(&read)),
            DispatchFailure::Operation(failure) if matches!(
                &failure.failure,
                Some(v1::operation_failure::Failure::Retryable(retryable))
                    if retryable.problem.as_ref().is_some_and(
                        |problem| problem.error_id == CATALOG_NOT_DISCOVERED_ERROR_ID
                    )
            )
        ),
        "Kraken futures balances before the catalog is read: {read:?}"
    );
    // After a mutation was sent, the same cause leaves the answer ambiguous:
    // the catalog problem would tell the consumer the order was not sent.
    assert!(
        matches!(
            decode_error(Some(MutationDispatch::RiskIncreasing), Some(&read)),
            DispatchFailure::Ambiguous(_)
        ),
        "an answer naming a catalog not read yet after a sent mutation is not ambiguous"
    );
    let asset = balances("xbt");
    assert!(
        asset.is_ok(),
        "Kraken futures balances by asset code need no catalog: {:?}",
        asset.err()
    );
    let futures = identity(v1::ExiVenue::Kraken, v1::MarketType::Futures, "PFETHUSD");
    let pending = venue_registry::venue(v1::ExiVenue::Kraken)
        .expect("the venue is registered")
        .mark_price_history(v1::MarketType::Futures)
        .expect("Kraken futures serves mark-price history")
        .mark_price_kline_request(&mut base_url(), &hour_page(&futures));
    assert!(
        matches!(pending, Err(HistoricalVenueError::CatalogNotRead)),
        "Kraken mark-price candles before the catalog is read: {pending:?}"
    );
    let order = limit_buy(v1::ExiVenue::Kraken, v1::MarketType::Spot, PRESENT);
    let kraken_execution = execution(v1::ExiVenue::Kraken);
    assert_order_waits(
        v1::ExiVenue::Kraken,
        validate_order(kraken_execution.as_ref(), &order),
    );
    assert_subscriptions(v1::ExiVenue::Kraken, "kraken/spot/catalogs/000.body");
    let validated = validate_order(kraken_execution.as_ref(), &order);
    assert!(
        validated.is_ok(),
        "Kraken order validation for {PRESENT}: {validated:?}"
    );
    assert_rest_reads(
        v1::ExiVenue::Kraken,
        v1::EventFamily::LongShortRatio,
        "PFETHUSD",
        "kraken/futures/catalogs/000.body",
        instrument_unavailable,
    );
}

#[cfg(feature = "corpora")]
#[test]
fn gate_feeds_wait_for_their_catalog() {
    // Gate names an index by its futures contract whatever market the
    // identity states, so even a spot identity waits for the futures catalog.
    let pending = history(
        v1::ExiVenue::Gateio,
        v1::MarketType::Spot,
        &index_candles(v1::ExiVenue::Gateio, v1::MarketType::Spot, "index_ETH_USDT"),
        Some(v1::CatalogSnapshot::default()),
    );
    assert!(
        not_read(&pending),
        "Gate spot index candles before the futures catalog is read: {pending:?}"
    );
    let tiers = |symbol: &str| {
        venue_registry::venue(v1::ExiVenue::Gateio)
            .expect("the venue is registered")
            .risk_tiers(v1::MarketType::Futures)
            .expect("Gate futures publishes risk tiers")
            .request(
                &mut base_url(),
                &identity(v1::ExiVenue::Gateio, v1::MarketType::Futures, symbol),
            )
    };
    let pending = tiers(PRESENT);
    assert!(
        matches!(pending, Err(RiskTierVenueError::CatalogNotRead)),
        "Gate risk tiers before the catalog is read: {pending:?}"
    );
    let order = limit_buy(v1::ExiVenue::Gateio, v1::MarketType::Spot, PRESENT);
    let gate_execution = execution(v1::ExiVenue::Gateio);
    assert_order_waits(
        v1::ExiVenue::Gateio,
        validate_order(gate_execution.as_ref(), &order),
    );
    assert_subscriptions(
        v1::ExiVenue::Gateio,
        "gateio/spot-20261008/catalogs/000.body",
    );
    let validated = validate_order(gate_execution.as_ref(), &order);
    assert!(
        validated.is_ok(),
        "Gate order validation for {PRESENT}: {validated:?}"
    );
    assert_rest_reads(
        v1::ExiVenue::Gateio,
        v1::EventFamily::LongShortRatio,
        PRESENT,
        "gateio/futures-20261008/catalogs/000.body",
        instrument_unavailable,
    );
    let present = tiers(PRESENT);
    assert!(
        present.is_ok(),
        "Gate risk tiers for {PRESENT}: {present:?}"
    );
    let missing = tiers(ABSENT);
    assert!(
        matches!(missing, Err(RiskTierVenueError::NativeInstrument(_))),
        "Gate risk tiers for {ABSENT}: {missing:?}"
    );
}

/// Binance keeps no catalog copy for its orders, so an order is planned and
/// validated before Binance's catalog is read.
#[test]
fn binance_orders_need_no_catalog() {
    let order = limit_buy(v1::ExiVenue::Binance, v1::MarketType::Spot, PRESENT);
    let planned = binance::BinanceExecutionCodec::place_order(&order);
    assert!(
        planned.is_ok(),
        "Binance spot order before its catalog is read: {:?}",
        planned.err()
    );
    let validated = validate_order(execution(v1::ExiVenue::Binance).as_ref(), &order);
    assert!(
        validated.is_ok(),
        "Binance spot order validation before its catalog is read: {validated:?}"
    );
}

/// Binance history reads the registry's catalog snapshot, not a copy of its
/// own: no snapshot is the retryable catalog problem, a snapshot that lacks
/// the instrument is the refusal it was before.
#[test]
fn binance_history_waits_for_its_catalog() {
    let call = trades(identity(
        v1::ExiVenue::Binance,
        v1::MarketType::Spot,
        PRESENT,
    ));
    let pending = history(v1::ExiVenue::Binance, v1::MarketType::Spot, &call, None);
    assert!(
        not_read(&pending),
        "Binance trade history before the catalog is read: {pending:?}"
    );
    let missing = history(
        v1::ExiVenue::Binance,
        v1::MarketType::Spot,
        &call,
        Some(v1::CatalogSnapshot::default()),
    );
    assert!(
        missing.is_err() && !not_read(&missing),
        "Binance trade history against a catalog without {PRESENT}: {missing:?}"
    );
}

/// Coinbase keeps per-market loaded state: before its spot catalog is read,
/// candles and trade history wait; after it, a listed product plans and an
/// unlisted one keeps its refusal.
#[cfg(feature = "corpora")]
#[test]
fn coinbase_requests_wait_for_their_catalog() {
    let spot = identity(v1::ExiVenue::Coinbase, v1::MarketType::Spot, "ETHUSD");
    let pending = candles(&spot);
    assert!(
        matches!(pending, Err(HistoricalVenueError::CatalogNotRead)),
        "Coinbase candles before the catalog is read: {pending:?}"
    );
    let pending = history(
        v1::ExiVenue::Coinbase,
        v1::MarketType::Spot,
        &trades(spot.clone()),
        None,
    );
    assert!(
        not_read(&pending),
        "Coinbase trade history before the catalog is read: {pending:?}"
    );
    let order = limit_buy(v1::ExiVenue::Coinbase, v1::MarketType::Spot, "ETHUSD");
    let coinbase_execution = execution(v1::ExiVenue::Coinbase);
    assert_order_waits(
        v1::ExiVenue::Coinbase,
        validate_order(coinbase_execution.as_ref(), &order),
    );
    install(
        v1::ExiVenue::Coinbase,
        v1::MarketType::Spot,
        "coinbase/spot-20261008/catalogs/000.body",
    );
    let validated = validate_order(coinbase_execution.as_ref(), &order);
    assert!(
        validated.is_ok(),
        "Coinbase order validation for ETHUSD: {validated:?}"
    );
    let present = candles(&spot);
    assert!(present.is_ok(), "Coinbase candles for ETHUSD: {present:?}");
    let unlisted = identity(v1::ExiVenue::Coinbase, v1::MarketType::Spot, "ZZZZUSD");
    let missing = candles(&unlisted);
    assert!(
        matches!(missing, Err(HistoricalVenueError::NativeInstrument(_))),
        "Coinbase candles for ZZZZUSD: {missing:?}"
    );
    let missing = history(
        v1::ExiVenue::Coinbase,
        v1::MarketType::Spot,
        &trades(unlisted),
        Some(v1::CatalogSnapshot::default()),
    );
    assert!(
        missing.is_err() && !not_read(&missing),
        "Coinbase trade history for ZZZZUSD: {missing:?}"
    );
}

/// MEXC's futures contract store is empty until its first futures catalog
/// read, and its spot history reads the registry snapshot.
#[cfg(feature = "corpora")]
#[test]
fn mexc_requests_wait_for_their_catalog() {
    let adapter = venue_registry::venue(v1::ExiVenue::Mexc).expect("the venue is registered");
    let decode = |instrument: &v1::InstrumentIdentity| {
        adapter
            .decode_klines(b"{}", &hour_page(instrument))
            .map(drop)
    };
    let futures = identity(v1::ExiVenue::Mexc, v1::MarketType::Futures, PRESENT);
    let pending = decode(&futures);
    assert!(
        matches!(pending, Err(HistoricalVenueError::CatalogNotRead)),
        "MEXC futures candles before the catalog is read: {pending:?}"
    );
    let pending = history(
        v1::ExiVenue::Mexc,
        v1::MarketType::Futures,
        &index_candles(v1::ExiVenue::Mexc, v1::MarketType::Futures, "ETH_USDT"),
        None,
    );
    assert!(
        not_read(&pending),
        "MEXC index candles before the catalog is read: {pending:?}"
    );
    let spot_trades = trades(identity(v1::ExiVenue::Mexc, v1::MarketType::Spot, PRESENT));
    let pending = history(v1::ExiVenue::Mexc, v1::MarketType::Spot, &spot_trades, None);
    assert!(
        not_read(&pending),
        "MEXC spot trade history with no catalog snapshot: {pending:?}"
    );
    let missing = history(
        v1::ExiVenue::Mexc,
        v1::MarketType::Spot,
        &spot_trades,
        Some(v1::CatalogSnapshot::default()),
    );
    assert!(
        missing.is_err() && !not_read(&missing),
        "MEXC spot trade history against a catalog without its assets: {missing:?}"
    );
    let order = limit_buy(v1::ExiVenue::Mexc, v1::MarketType::Futures, PRESENT);
    let mexc_execution = execution(v1::ExiVenue::Mexc);
    assert_order_waits(
        v1::ExiVenue::Mexc,
        validate_order(mexc_execution.as_ref(), &order),
    );
    install(
        v1::ExiVenue::Mexc,
        v1::MarketType::Futures,
        "mexc/futures-20261008/catalogs/000.body",
    );
    let validated = validate_order(mexc_execution.as_ref(), &order);
    assert!(
        validated.is_ok(),
        "MEXC futures order validation for {PRESENT}: {validated:?}"
    );
    let read = decode(&futures);
    assert!(
        read.is_err() && !matches!(read, Err(HistoricalVenueError::CatalogNotRead)),
        "MEXC futures candles for {PRESENT} pass the lookup and refuse the empty body: {read:?}"
    );
    let missing = decode(&identity(
        v1::ExiVenue::Mexc,
        v1::MarketType::Futures,
        ABSENT,
    ));
    assert!(
        matches!(missing, Err(HistoricalVenueError::MalformedResponse(_))),
        "MEXC futures candles for {ABSENT}: {missing:?}"
    );
}
