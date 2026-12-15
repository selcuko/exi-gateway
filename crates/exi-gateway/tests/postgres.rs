//! Postgres integration cases for EXI governance §§ Facts, Scope, Tracking,
//! Reads and The rest, and trading.proto's complete-window contract. Inputs are
//! generated contract facts: exact round trips, ownership and idempotence are
//! the oracles. These cases judge persistence and the account picture's
//! answers, not venue decoding or live account acceptance.
//! The suite's retained-evidence readers cover public market frames, not these
//! account facts; no second capture reader or expected-output file is needed.
//! The schema cases judge EXI's own migrations; the recorded exi schema an
//! earlier deployment created, before EXI owned its migrations, is the oracle
//! for its baseline.
#![cfg(feature = "postgres")]

mod postgres_support;

use std::sync::Arc;
use std::time::Duration;

use exi_contract::v1::administration_service_server::AdministrationService;
use exi_contract::v1::catalog_service_server::CatalogService;
use exi_contract::v1::execution_service_server::ExecutionService;
use exi_contract::{parse_exact_decimal_token, v1, ValidateContract};
use exi_gateway::{
    FactStore, FactStoreAvailability, FactStoreError, SupervisedVenueAccount, SupervisedWorker,
};
use exi_venues::namespaces::Registrations;
use tokio_stream::StreamExt;

use postgres_support::bybit::BybitVenue;
use postgres_support::service::{Instance, Venue, ORDER_ROW};

const START_NS: i64 = 1_767_225_600_000_000_000;
const ALPHA_ID: &str = "bn_a1_BTCUSDT_t0000000000000001";
const BETA_ID: &str = "bn_b1_BTCUSDT_00000001";

/// The prefixes the cases' client order IDs start with, and the namespace each
/// registers them for at Binance.
const CASE_PREFIXES: [(&str, &str); 2] = [("alpha", "bn_a1_"), ("beta", "bn_b1_")];

/// A store that attributes client order IDs by `CASE_PREFIXES`, as an EXI holds
/// them once its consumers have registered.
fn registered_store(connections: usize) -> FactStore {
    let store = FactStore::from_env(connections);
    store.namespaces().replace(case_registrations());
    store
}

fn case_registrations() -> Registrations {
    Registrations::from_rows(CASE_PREFIXES.map(|(namespace, prefix)| {
        (
            v1::ExiVenue::Binance,
            prefix.to_owned(),
            namespace.to_owned(),
        )
    }))
    .expect("the case prefixes do not overlap")
}

/// Register `CASE_PREFIXES` through the instance's `RegisterNamespace`.
async fn register_case_prefixes(instance: &Instance) {
    for (namespace, prefix) in CASE_PREFIXES {
        register(instance, namespace, &[binance(prefix)])
            .await
            .expect("the case prefixes register");
    }
}

fn decimal(value: &str) -> v1::ExactDecimal {
    parse_exact_decimal_token(value.as_bytes()).expect("generated decimal must be exact")
}

fn time(offset_ns: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: START_NS + offset_ns,
        unit: v1::TimeUnit::Nanoseconds as i32,
        kind: kind as i32,
    }
}

fn observed() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1_767_225_601_000_000,
        unit: v1::TimeUnit::Microseconds as i32,
        kind: v1::TimestampKind::Producer as i32,
    }
}

fn scope() -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Binance as i32,
            account_uid: "postgres-case".into(),
        }),
        wallet: v1::WalletKind::Spot as i32,
    }
}

fn instrument() -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Spot as i32,
        venue_symbol: "BTCUSDT".into(),
        instrument_id: "instrument://binance/spot/BTCUSDT".into(),
    }
}

fn context(namespace: Option<&str>) -> v1::ReadContext {
    v1::ReadContext {
        namespace: namespace.map(str::to_owned),
        whole_account: namespace.is_none(),
        context: Some(Box::new(v1::ExecutionContext {
            account: scope().account,
            namespace: namespace.unwrap_or("alpha").into(),
        })),
        ..Default::default()
    }
}

async fn apply(instance: &Instance, request: &v1::CredentialRequest) -> v1::CredentialGeneration {
    match instance
        .credentials
        .apply("postgres-tests", request)
        .await
        .outcome
    {
        Some(v1::apply_credential_result::Outcome::Applied(generation)) => generation,
        Some(v1::apply_credential_result::Outcome::Problem(problem)) => {
            panic!("generated credential must be stored: {}", problem.detail)
        }
        None => panic!("credential apply must answer"),
    }
}

async fn overview(instance: &Instance) -> Vec<v1::CredentialGeneration> {
    match instance.credentials.overview().await.outcome {
        Some(v1::get_credentials_result::Outcome::Overview(value)) => value.generations,
        _ => panic!("stored credential generations must be readable"),
    }
}

async fn key_information(instance: &Instance) -> v1::GetApiKeyInformationResult {
    instance
        .handlers
        .get_api_key_information(tonic::Request::new(v1::GetApiKeyInformationRequest {
            context: Some(context(None)),
            account: scope().account,
            credential_generation: None,
        }))
        .await
        .unwrap()
        .into_inner()
}

// Rule: The rest's durable generations, boot lookup and retirement; the
// credentials contract preserves metadata and returns no material.
// Module/interfaces: CredentialAuthority and AdministrationService. Controls:
// wrong signing secret, retirement of an old generation, retired-key lookup.
#[test]
fn credentials_rotate_reload_and_retire_without_returning_material() {
    postgres_support::run(|postgres| async move {
        let venue = Venue::start().await;
        let first = venue.instance();
        assert!(
            overview(&first).await.is_empty(),
            "new store has no credentials"
        );
        let mut bad = venue.request(0);
        bad.material.as_mut().unwrap().api_secret = uuid::Uuid::new_v4().simple().to_string();
        assert!(
            matches!(
                first
                    .credentials
                    .apply("postgres-tests", &bad)
                    .await
                    .outcome,
                Some(v1::apply_credential_result::Outcome::Problem(_))
            ),
            "wrong signing secret must not be stored"
        );
        assert!(
            overview(&first).await.is_empty(),
            "refused credential must leave no generation"
        );
        let one = apply(&first, &venue.request(0)).await;
        assert_eq!(one.generation, 1, "first key starts at generation one");
        let statement = one.venue_statement.as_ref().unwrap();
        assert_eq!(
            statement.account,
            scope().account,
            "stored key must retain its EXI account"
        );
        assert_eq!(
            statement.venue_account_id.as_deref(),
            Some("42"),
            "venue account identity must be retained separately"
        );
        assert_eq!(
            statement.ip_restricted,
            Some(true),
            "key restriction must retain the source value"
        );
        assert_eq!(
            statement.withdrawals_enabled,
            Some(false),
            "disabled withdrawal permission must not become absent"
        );
        assert_eq!(
            statement.permissions,
            ["enableReading", "enableSpotAndMarginTrading"],
            "permissions must match the loopback source statement"
        );
        assert!(
            statement.expires_at.is_none(),
            "no venue expiry may be invented"
        );
        drop(first);
        postgres.restart();
        let successor = venue.instance();
        successor.credentials.load_stored().await.unwrap();
        assert!(
            overview(&successor).await == vec![one.clone()],
            "generation metadata must round trip unchanged without printing key hints"
        );
        assert!(
            matches!(
                key_information(&successor).await.outcome,
                Some(v1::get_api_key_information_result::Outcome::Information(_))
            ),
            "boot lookup must recover the exact key and signing secret"
        );
        let two = apply(&successor, &venue.request(1)).await;
        assert_eq!(two.generation, 2, "replacement increments generation");
        let generations = overview(&successor).await;
        assert_eq!(
            generations.len(),
            2,
            "replacement must retain the prior generation"
        );
        assert!(generations[0] == two, "new generation must be current");
        assert_eq!(
            generations[1].retired_at, two.loaded_at,
            "replacement retires its predecessor at the same instant"
        );
        let stale = v1::RetireCredentialRequest {
            venue: v1::ExiVenue::Binance as i32,
            generation: 1,
        };
        assert!(
            matches!(
                successor.credentials.retire(&stale).await.outcome,
                Some(v1::retire_credential_result::Outcome::Problem(_))
            ),
            "retiring an old generation must not retire the current key"
        );
        let retired = successor
            .credentials
            .retire(&v1::RetireCredentialRequest {
                generation: 2,
                ..stale
            })
            .await;
        assert!(
            matches!(
                retired.outcome,
                Some(v1::retire_credential_result::Outcome::Retired(_))
            ),
            "active generation must retire"
        );
        drop(successor);
        let restarted = venue.instance();
        restarted.credentials.load_stored().await.unwrap();
        assert!(
            overview(&restarted)
                .await
                .iter()
                .all(|generation| generation.retired_at.is_some()),
            "retired generation history must survive reload"
        );
        assert!(
            matches!(
                key_information(&restarted).await.outcome,
                Some(v1::get_api_key_information_result::Outcome::Failure(_))
            ),
            "retired material must not install an account on restart"
        );
    });
}

// Rule: trading.proto GetFillsWindow is complete, ordered and half-open; native
// entries follow fills. Module/interface: ExecutionService -> real FactStore.
// Inputs cross the store's 1,000-row page with tied clocks and reverse inserts.
// Controls: outside-window facts and another owner's facts must be excluded.
#[test]
fn complete_windows_page_fills_and_native_entries_without_losing_ties() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        register_case_prefixes(&instance).await;
        let mut expected_fills = Vec::new();
        let mut expected_entries = Vec::new();
        for index in (0..1001).rev() {
            let mut value = fill(index, ALPHA_ID, "alpha");
            value.transact_time = Some(time(100, v1::TimestampKind::SourceTransaction));
            instance
                .store
                .record_execution(&scope(), &value, &observed())
                .await
                .unwrap();
            expected_fills.push(value);
            let mut entry = native(index);
            entry.trade_time = Some(time(100, v1::TimestampKind::SourceTransaction));
            instance
                .store
                .record_native_execution_entry(&scope(), &entry, &observed())
                .await
                .unwrap();
            expected_entries.push(entry);
        }
        expected_fills.reverse();
        expected_entries.reverse();
        for (index, offset) in [(1001, 99), (1002, 101)] {
            let mut value = fill(index, ALPHA_ID, "alpha");
            value.transact_time = Some(time(offset, v1::TimestampKind::SourceTransaction));
            instance
                .store
                .record_execution(&scope(), &value, &observed())
                .await
                .unwrap();
        }
        let mut other = fill(1003, BETA_ID, "beta");
        other.transact_time = Some(time(100, v1::TimestampKind::SourceTransaction));
        instance
            .store
            .record_execution(&scope(), &other, &observed())
            .await
            .unwrap();
        for (start, end, expected_count) in [(100, 101, 1001), (102, 103, 0)] {
            let query = v1::GetFillsWindowRequest {
                account_scope: Some(scope()),
                instrument: Some(instrument()),
                context: Some(context(Some("alpha"))),
                start_time: Some(time(start, v1::TimestampKind::SourceTransaction)),
                end_time_exclusive: Some(time(end, v1::TimestampKind::SourceTransaction)),
            };
            let mut stream = instance
                .handlers
                .get_fills_window(tonic::Request::new(query.clone()))
                .await
                .unwrap()
                .into_inner();
            let mut fills = Vec::new();
            let mut entries = Vec::new();
            let mut completions = 0;
            let mut chunks = 0;
            while let Some(item) = stream.next().await {
                assert_eq!(completions, 0, "completion must be the last stream item");
                match item
                    .unwrap()
                    .item
                    .expect("window item must carry an outcome")
                {
                    v1::fills_window_item::Item::Chunk(chunk) => {
                        assert!(
                            chunk.refused_rows.is_empty(),
                            "valid persisted facts must have no refused rows"
                        );
                        assert!(
                            entries.is_empty() || chunk.fills.is_empty(),
                            "native entries must follow the last fill"
                        );
                        chunks += 1;
                        fills.extend(chunk.fills);
                        entries.extend(chunk.native_entries);
                    }
                    v1::fills_window_item::Item::Completion(completion) => {
                        completions += 1;
                        assert_eq!(
                            completion.start_time, query.start_time,
                            "completion must name the requested start"
                        );
                        assert_eq!(
                            completion.end_time_exclusive, query.end_time_exclusive,
                            "completion must name the exclusive end"
                        );
                        assert!(
                            completion.freshness.unwrap().gap,
                            "stored facts alone must not invent correction coverage"
                        );
                    }
                    v1::fills_window_item::Item::Failure(failure) => {
                        panic!("persisted window must be readable: {failure:?}")
                    }
                }
            }
            assert_eq!(
                completions, 1,
                "even an empty window needs exactly one completion"
            );
            assert_eq!(
                fills,
                expected_fills[..expected_count],
                "paging must preserve every tied fill and exact economics in order"
            );
            assert_eq!(
                entries,
                expected_entries[..expected_count],
                "paging must preserve every tied native entry in order"
            );
            if expected_count > 0 {
                assert!(
                    chunks > 2,
                    "this input must exercise multiple pages for both fact kinds"
                );
            }
        }
    });
}

// Rule: Reads and Tracking keep namespace ownership through rollout overlap.
// Module/interfaces: two independent EXI runtimes and GetOrder -> FactStore.
// Control: one namespace asks for another's order; then its owner reads successfully.
#[test]
fn overlapping_instances_refuse_another_namespaces_order() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        let predecessor = venue.instance();
        apply(&predecessor, &venue.request(0)).await;
        register_case_prefixes(&predecessor).await;
        let successor = venue.instance();
        successor.credentials.load_stored().await.unwrap();
        for instance in [&predecessor, &successor] {
            for namespace in ["beta", "alpha"] {
                let result = instance
                    .handlers
                    .get_order(tonic::Request::new(v1::GetOrderRequest {
                        context: Some(context(Some(namespace))),
                        order: Some(v1::OrderSelector {
                            account_scope: Some(scope()),
                            instrument: Some(instrument()),
                            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                                "21".into(),
                            )),
                        }),
                    }))
                    .await
                    .unwrap()
                    .into_inner();
                assert!(
                    result.record_problem.is_none(),
                    "the loopback venue fact must persist"
                );
                match (namespace, result.outcome) {
                    ("beta", Some(v1::get_order_result::Outcome::Failure(failure))) => assert!(
                        matches!(
                            failure.failure,
                            Some(v1::operation_failure::Failure::Terminal(_))
                        ),
                        "wrong owner must receive a terminal refusal"
                    ),
                    ("alpha", Some(v1::get_order_result::Outcome::Order(value))) => assert_eq!(
                        value.namespace.as_deref(),
                        Some("alpha"),
                        "owner must receive its own order"
                    ),
                    _ => panic!("order read must distinguish owner from another namespace"),
                }
            }
            let stored = instance
                .store
                .order_by_exchange_id(&scope(), &instrument(), "21")
                .await
                .unwrap()
                .expect("venue order must be durable");
            assert_eq!(
                stored.namespace, "alpha",
                "refused read must not transfer durable ownership"
            );
            assert_eq!(
                stored.price,
                Some(decimal("12345.1234567890123456")),
                "venue price must read back exactly"
            );
        }
    });
}

fn request(namespace: Option<&str>) -> v1::GetFillsRequest {
    v1::GetFillsRequest {
        account_scope: Some(scope()),
        instrument: Some(instrument()),
        context: Some(context(namespace)),
        limit: 1000,
        ..Default::default()
    }
}

fn fill(index: usize, client_id: &str, namespace: &str) -> v1::FillRecord {
    v1::FillRecord {
        instrument: Some(instrument()),
        trade_id: format!("trade-{index:05}"),
        exchange_order_id: "order-1".into(),
        client_order_id: client_id.into(),
        namespace: Some(namespace.into()),
        side: v1::OrderSide::Buy as i32,
        price: Some(decimal("12345.1234567890123456")),
        quantity: Some(decimal("0.0000000000000001")),
        quote_quantity: Some(decimal("0.0000000000012345")),
        quote_quantity_origin: v1::ValueOrigin::Venue as i32,
        commission: Some(decimal("0")),
        commission_asset: "USDT".into(),
        is_maker: Some(false),
        is_maker_origin: Some(v1::ValueOrigin::Venue as i32),
        transact_time: Some(time(
            i64::try_from(index).unwrap(),
            v1::TimestampKind::SourceTransaction,
        )),
        ..Default::default()
    }
}

fn order(client_id: &str, exchange_id: &str) -> v1::OrderRecord {
    v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope()),
            instrument: Some(instrument()),
            client_order_id: Some(client_id.into()),
            exchange_order_id: Some(exchange_id.into()),
        }),
        side: Some(v1::OrderSide::Buy as i32),
        order_type: Some(v1::OrderType::Limit as i32),
        price: Some(decimal("12345.1234567890123456")),
        original_size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(decimal(
                "0.0000000000000001",
            ))),
        }),
        state: v1::OrderState::Live as i32,
        venue_status: Some("NEW".into()),
        observed_at: Some(observed()),
        source_time: Some(time(0, v1::TimestampKind::SourceEvent)),
        ..Default::default()
    }
}

fn native(index: usize) -> v1::NativeExecutionEntry {
    v1::NativeExecutionEntry {
        instrument: Some(instrument()),
        entry_id: format!("entry-{index:05}"),
        native_kind: "REVERSAL".into(),
        trade_id: Some(format!("trade-{index:05}")),
        exchange_order_id: Some("order-1".into()),
        client_order_id: Some(ALPHA_ID.into()),
        namespace: Some("alpha".into()),
        side: Some(v1::OrderSide::Sell as i32),
        price: Some(decimal("12345.1234567890123456")),
        size: Some(decimal("-0.0000000000000001")),
        size_in_quote: Some(false),
        commission: Some(decimal("-0.0000000000000001")),
        price_asset: Some("USDT".into()),
        size_asset: Some("BTC".into()),
        commission_asset: Some("USDT".into()),
        trade_time: Some(time(
            i64::try_from(index).unwrap(),
            v1::TimestampKind::SourceTransaction,
        )),
        sequence_time: Some(time(500, v1::TimestampKind::SourceEvent)),
        observed_at: Some(observed()),
        components: vec![v1::NativeEntryAmount {
            native_field: "adjustment".into(),
            value: Some(decimal("-1.0000000000000001")),
            asset: Some("USDT".into()),
        }],
        native_account_id: Some("native-account".into()),
        native_portfolio_id: Some("native-portfolio".into()),
    }
}

// Rule: Tracking's full execution identity, exact facts and unchanged replay.
// Module/interface: FactStore record_execution/fills. Control: conflicting price.
#[test]
fn exact_fills_survive_restart_and_replay() {
    postgres_support::run(|postgres| async move {
        let store = registered_store(2);
        store.ready().await.unwrap();
        assert!(
            store.fills(&request(None)).await.unwrap().is_empty(),
            "new database has no fills"
        );
        let mut expected = Vec::new();
        for (index, (fee, rebate, pnl, maker)) in [
            ("0", None, None, None),
            (
                "0.0000000000000001",
                Some("0.0000000000000001"),
                Some("-999999999.9999999999999999"),
                Some(false),
            ),
            (
                "1.0000000000000001",
                Some("0.0000000000000001"),
                Some("999999999.9999999999999999"),
                Some(true),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let mut value = fill(index, ALPHA_ID, "alpha");
            value.commission = Some(decimal(fee));
            value.rebate = rebate.map(decimal);
            value.rebate_asset = rebate.map(|_| "BNB".into());
            value.realized_pnl = pnl.map(decimal);
            value.realized_pnl_asset = pnl.map(|_| "USDT".into());
            value.is_maker = maker;
            value.is_maker_origin = maker.map(|_| v1::ValueOrigin::Venue as i32);
            value.validate_contract().unwrap();
            assert!(
                store
                    .record_execution(&scope(), &value, &observed())
                    .await
                    .unwrap(),
                "first fill must be inserted"
            );
            assert!(
                !store
                    .record_execution(&scope(), &value, &observed())
                    .await
                    .unwrap(),
                "identical fill must be a no-op"
            );
            expected.push(value);
        }
        expected.reverse();
        assert_eq!(
            store.fills(&request(Some("alpha"))).await.unwrap(),
            expected,
            "financial values and typed absences must round trip exactly"
        );
        drop(store);
        postgres.restart();
        let restarted = registered_store(2);
        for value in &expected {
            assert!(
                !restarted
                    .record_execution(&scope(), value, &observed())
                    .await
                    .unwrap(),
                "replaying after restart must not insert another execution"
            );
        }
        assert_eq!(
            restarted.fills(&request(None)).await.unwrap(),
            expected,
            "a new EXI store after Postgres recovery must read every committed fill"
        );
        let mut conflict = expected[0].clone();
        conflict.price = Some(decimal("1"));
        assert!(
            matches!(
                restarted
                    .record_execution(&scope(), &conflict, &observed())
                    .await,
                Err(FactStoreError::Conflict { .. })
            ),
            "changed economics under one identity must be refused"
        );
        assert_eq!(
            restarted.fills(&request(None)).await.unwrap(),
            expected,
            "conflict must preserve committed facts"
        );
    });
}

// Rule: Tracking retains native entries separately and never invents clocks.
// Module/interface: FactStore's native entry and order APIs. Control: changed entry.
#[test]
fn native_entries_and_terminal_orders_recover_exactly() {
    postgres_support::run(|postgres| async move {
        let store = registered_store(2);
        let mut entry = native(0);
        entry.trade_time = None;
        entry.sequence_time = None;
        entry.validate_contract().unwrap();
        assert!(
            store
                .record_native_execution_entry(&scope(), &entry, &observed())
                .await
                .unwrap(),
            "first native entry must be retained"
        );
        assert!(
            !store
                .record_native_execution_entry(&scope(), &entry, &observed())
                .await
                .unwrap(),
            "unchanged native entry must be a no-op"
        );
        let mut terminal = order(ALPHA_ID, "order-1");
        terminal.state = v1::OrderState::Terminal as i32;
        terminal.terminal_reason = Some(v1::TerminalOrderReason::Canceled as i32);
        terminal.venue_status = Some("CANCELED".into());
        terminal.terminal_time_absence = Some(v1::TerminalTimeAbsence::NativeNotProvided as i32);
        terminal.source_time = None;
        terminal.executed_quantity = Some(decimal("0.0000000000000001"));
        terminal.cumulative_quote_quantity = Some(decimal("0.0000000000012345"));
        terminal.cumulative_quote_quantity_origin = Some(v1::ValueOrigin::Venue as i32);
        store
            .upsert_venue_order(&terminal, &observed())
            .await
            .unwrap();
        store
            .upsert_venue_order(&terminal, &observed())
            .await
            .unwrap();
        drop(store);
        postgres.restart();
        let store = registered_store(2);
        assert_eq!(
            store
                .native_execution_entries(&request(None))
                .await
                .unwrap(),
            vec![entry.clone()],
            "native economics and absent clocks must survive recovery"
        );
        assert!(
            store.fills(&request(None)).await.unwrap().is_empty(),
            "a reversal must never become a positive fill"
        );
        let stored = store
            .order_by_exchange_id(&scope(), &instrument(), "order-1")
            .await
            .unwrap()
            .expect("terminal order must survive recovery");
        let actual = store.order_record(&stored, None).await.unwrap();
        terminal.namespace = Some("alpha".into());
        assert_eq!(
            actual, terminal,
            "terminal absence and venue totals must survive exactly"
        );
        assert!(
            store.open_orders(&scope(), None).await.unwrap().is_empty(),
            "terminal order must not be reported as live"
        );
        let mut changed = entry;
        changed.size = Some(decimal("-2"));
        assert!(
            matches!(
                store
                    .record_native_execution_entry(&scope(), &changed, &observed())
                    .await,
                Err(FactStoreError::Conflict { .. })
            ),
            "a changed native source version must expose its conflict"
        );
        assert!(
            matches!(
                store.native_execution_entries(&request(None)).await,
                Err(FactStoreError::Conflict { .. })
            ),
            "conflicting native versions must not silently select one value"
        );
    });
}

// Rule: one execution per full identity, even during rollout overlap.
// Module/interface: independent FactStore pools; controls change namespace/scope.
#[test]
fn concurrent_instances_deduplicate_and_isolate_namespaces() {
    postgres_support::run(|_postgres| async move {
        let first = Arc::new(registered_store(4));
        let second = Arc::new(registered_store(4));
        let barrier = Arc::new(tokio::sync::Barrier::new(8));
        let mut writers = tokio::task::JoinSet::new();
        for index in 0..8 {
            let store = Arc::clone(if index % 2 == 0 { &first } else { &second });
            let barrier = Arc::clone(&barrier);
            writers.spawn(async move {
                barrier.wait().await;
                store
                    .record_execution(&scope(), &fill(0, ALPHA_ID, "alpha"), &observed())
                    .await
            });
        }
        let mut inserted = 0;
        while let Some(result) = writers.join_next().await {
            inserted += usize::from(result.unwrap().unwrap());
        }
        assert_eq!(
            inserted, 1,
            "concurrent replay must insert exactly one financial fact"
        );
        let stolen = fill(0, BETA_ID, "beta");
        assert!(
            matches!(
                second
                    .record_execution(&scope(), &stolen, &observed())
                    .await,
                Err(FactStoreError::Conflict { .. })
            ),
            "another namespace must not take an existing execution identity"
        );
        let beta = fill(1, BETA_ID, "beta");
        second
            .record_execution(&scope(), &beta, &observed())
            .await
            .unwrap();
        let foreign = fill(2, "unregistered-client", "foreign");
        first
            .record_execution(&scope(), &foreign, &observed())
            .await
            .unwrap();
        for store in [&first, &second] {
            for (namespace, expected) in [
                ("alpha", fill(0, ALPHA_ID, "alpha")),
                ("beta", beta.clone()),
                ("foreign", foreign.clone()),
            ] {
                assert_eq!(
                    store.fills(&request(Some(namespace))).await.unwrap(),
                    vec![expected],
                    "each instance must read only the selected owner's rows"
                );
            }
            let mut other = request(None);
            other
                .account_scope
                .as_mut()
                .unwrap()
                .account
                .as_mut()
                .unwrap()
                .account_uid = "another-account".into();
            assert!(
                store.fills(&other).await.unwrap().is_empty(),
                "one account must not read another account's facts"
            );
        }
    });
}

// Rule: a repeated fill adds the ownership, metadata, venue quote and maker
// side the record lacks, and a repeat that proves ownership and metadata
// reports enrichment. Module/interface: FactStore record_execution/fills.
// Control: a foreign fill with no client id replayed as a native client id.
// Namespace provenance is not part of a fill read, so this case pins only the
// bindings the read exposes.
#[test]
fn repeated_fill_enriches_attribution_metadata_quote_and_maker() {
    postgres_support::run(|_postgres| async move {
        let store = registered_store(2);
        let mut foreign = fill(3, "", "foreign");
        foreign.quote_quantity = Some(decimal("0.0000000000012345"));
        foreign.quote_quantity_origin = v1::ValueOrigin::Derived as i32;
        foreign.is_maker = None;
        foreign.is_maker_origin = None;
        foreign.validate_contract().unwrap();
        assert!(
            store
                .record_execution(&scope(), &foreign, &observed())
                .await
                .unwrap(),
            "a foreign fill with no client id must be inserted"
        );
        let mut native = fill(3, ALPHA_ID, "alpha");
        native.realized_pnl = Some(decimal("-0.0000000000000001"));
        native.realized_pnl_asset = Some("USDT".into());
        native.forced_cause = Some(v1::ForcedExecutionCause::Liquidation as i32);
        native.native_execution_type = Some("LIQUIDATION".into());
        native.position_side = Some(v1::PositionSide::Long as i32);
        native.quote_quantity = Some(decimal("0.0000000000012346"));
        native.quote_quantity_origin = v1::ValueOrigin::Venue as i32;
        native.is_maker = Some(true);
        native.is_maker_origin = Some(v1::ValueOrigin::Venue as i32);
        native.validate_contract().unwrap();
        assert!(
            store
                .record_execution(&scope(), &native, &observed())
                .await
                .unwrap(),
            "a repeat that proves ownership and metadata must report enrichment"
        );
        let enriched = store.fills(&request(Some("alpha"))).await.unwrap();
        assert_eq!(
            enriched,
            vec![native.clone()],
            "the repeat must fill the stored row's attribution, metadata, quote and maker side"
        );
        let stored = enriched
            .first()
            .expect("the read must return the stored fill");
        assert_eq!(
            stored.native_execution_type.as_deref(),
            Some("LIQUIDATION"),
            "the repeat must fill the stored native execution type"
        );
        assert_eq!(
            stored.position_side,
            Some(v1::PositionSide::Long as i32),
            "the repeat must fill the stored position side"
        );
        assert!(
            store
                .fills(&request(Some("foreign")))
                .await
                .unwrap()
                .is_empty(),
            "the enriched row must no longer be foreign"
        );
        assert!(
            !store
                .record_execution(&scope(), &native, &observed())
                .await
                .unwrap(),
            "an already enriched fill must be a no-op"
        );
    });
}

/// The round trips a client made, read from server log lines written under
/// `log_statement = 'all'` and `log_min_duration_statement = 0`: each simple
/// statement, each parse and each execute, named by its first three words. A
/// bind travels with its execute, and a bare duration repeats a logged line.
fn round_trips(log: &str) -> Vec<String> {
    log.lines()
        .filter_map(|line| line.split_once(" LOG:  ").map(|(_, message)| message))
        .filter_map(|message| {
            let (kind, text) = if let Some(text) = message.strip_prefix("statement: ") {
                ("statement", text)
            } else if let Some(rest) = message.strip_prefix("execute ") {
                ("execute", rest.split_once(": ")?.1)
            } else {
                let rest = message
                    .strip_prefix("duration: ")?
                    .split_once(" ms  parse ")?
                    .1;
                ("parse", rest.split_once(": ")?.1)
            };
            let words: Vec<_> = text.split_whitespace().take(3).collect();
            Some(format!("{kind} {}", words.join(" ")))
        })
        .collect()
}

// Rule: a new fill is one autocommit statement, the connection's prepared
// INSERT: one round trip, with no parse and no transaction. Module/interface:
// FactStore record_execution, judged from the server's statement log.
// Control: a repeated fill's first parse of its row lock and its conflict
// transaction show in the same log.
#[test]
fn an_insert_only_fill_is_one_statement() {
    postgres_support::run(|postgres| async move {
        let (client, connection) = tokio_postgres::connect(
            &std::env::var("DATABASE_URL").unwrap(),
            tokio_postgres::NoTls,
        )
        .await
        .unwrap();
        let connection = tokio::spawn(connection);
        let database: String = client
            .query_one("SELECT current_database()", &[])
            .await
            .unwrap()
            .get(0);
        // Sessions that open from now on log every statement and every parse.
        client
            .batch_execute(&format!(
                "ALTER DATABASE \"{database}\" SET log_statement = 'all';
                 ALTER DATABASE \"{database}\" SET log_min_duration_statement = 0"
            ))
            .await
            .unwrap();
        connection.abort();
        let store = registered_store(2);
        // The first fill opens the store's connection and prepares the INSERT.
        assert!(store
            .record_execution(&scope(), &fill(0, ALPHA_ID, "alpha"), &observed())
            .await
            .unwrap());
        let fills = 100;
        let start = postgres.server_log().len();
        for index in 1..=fills {
            assert!(
                store
                    .record_execution(&scope(), &fill(index, ALPHA_ID, "alpha"), &observed())
                    .await
                    .unwrap(),
                "a new fill must be inserted"
            );
        }
        assert_eq!(
            round_trips(&postgres.server_log()[start..]),
            vec!["execute INSERT INTO exi.executions".to_owned(); fills],
            "each new fill must be one execute of the prepared INSERT"
        );
        let start = postgres.server_log().len();
        assert!(
            !store
                .record_execution(&scope(), &fill(1, ALPHA_ID, "alpha"), &observed())
                .await
                .unwrap(),
            "a repeated fill must not insert"
        );
        let repeated = round_trips(&postgres.server_log()[start..]);
        for expected in [
            "execute INSERT INTO exi.executions",
            "parse SELECT venue, account_uid,",
            "statement START TRANSACTION",
            "statement COMMIT",
        ] {
            assert!(
                repeated.iter().any(|trip| trip == expected),
                "the log must show the repeat's {expected}: {repeated:?}"
            );
        }
    });
}

/// The plans auto_explain logged, each with its query text.
fn logged_plans(log: &str) -> Vec<String> {
    let mut entries: Vec<String> = Vec::new();
    for line in log.lines() {
        if line.starts_with([' ', '\t']) {
            if let Some(entry) = entries.last_mut() {
                entry.push('\n');
                entry.push_str(line);
            }
        } else {
            entries.push(line.to_owned());
        }
    }
    entries.retain(|entry| entry.contains("  plan:") && entry.contains("Query Text:"));
    entries
}

/// The logged plans of statements on `exi.orders` that select by `column`.
fn order_plans_by(plans: &[String], column: &str) -> Vec<String> {
    plans
        .iter()
        .filter(|plan| {
            (plan.contains("FROM exi.orders") || plan.contains("UPDATE exi.orders"))
                && plan.contains(&format!("{column} = $"))
        })
        .cloned()
        .collect()
}

// Rule: an order lookup by client ID, which only an API that declares the
// client ID unique makes, reads the partial index exi_orders_client_identity,
// not every order row; an API with a nonunique client label is never looked
// up by it. Module/interface: FactStore upsert_venue_order (its presence
// probes and the update of the row they find) and order_by_client_id, judged
// from the plans the server logs. Control: the exchange-ID probe reads
// exi_orders_exchange_identity, and a nonunique label's orders stay separate
// rows that no client-ID statement reads.
#[test]
fn a_client_id_lookup_reads_the_client_id_index() {
    postgres_support::run(|postgres| async move {
        let (client, connection) = tokio_postgres::connect(
            &std::env::var("DATABASE_URL").unwrap(),
            tokio_postgres::NoTls,
        )
        .await
        .unwrap();
        let connection = tokio::spawn(connection);
        let store = registered_store(1);
        store
            .upsert_venue_order(&order(ALPHA_ID, "order-1"), &observed())
            .await
            .unwrap();
        // Enough orders that reading every row costs more than the index.
        client
            .batch_execute(
                "INSERT INTO exi.orders
                 SELECT (jsonb_populate_record(o, jsonb_build_object(
                     'client_order_id', 'clone-' || n, 'exchange_order_id', 'clone-' || n))).*
                 FROM exi.orders o, generate_series(1, 10000) n;
                 ANALYZE exi.orders",
            )
            .await
            .unwrap();
        let database: String = client
            .query_one("SELECT current_database()", &[])
            .await
            .unwrap()
            .get(0);
        // Sessions that open from now on log the plan of every statement.
        client
            .batch_execute(&format!(
                "ALTER DATABASE \"{database}\" SET session_preload_libraries = 'auto_explain';
                 ALTER DATABASE \"{database}\" SET auto_explain.log_min_duration = 0"
            ))
            .await
            .unwrap();
        connection.abort();
        let store = registered_store(1);

        let start = postgres.server_log().len();
        let mut placed = order(ALPHA_ID, "unused");
        let reference = placed.order.as_mut().unwrap();
        reference.client_order_id = Some("placed-1".into());
        reference.exchange_order_id = None;
        store
            .upsert_venue_order(&placed, &observed())
            .await
            .unwrap();
        let mut acknowledged = placed.clone();
        acknowledged.order.as_mut().unwrap().exchange_order_id = Some("placed-1-venue".into());
        acknowledged.source_time = Some(time(1, v1::TimestampKind::SourceEvent));
        store
            .upsert_venue_order(&acknowledged, &observed())
            .await
            .unwrap();
        let read = store
            .order_by_client_id(&scope(), &instrument(), "placed-1")
            .await
            .unwrap()
            .expect("the placed order is found by its client ID");
        assert_eq!(read.exchange_order_id.as_deref(), Some("placed-1-venue"));
        let plans = logged_plans(&postgres.server_log()[start..]);
        let by_client = order_plans_by(&plans, "client_order_id");
        assert_eq!(
            by_client.len(),
            4,
            "two probes, the update and the read select by client ID: {plans:#?}"
        );
        for plan in &by_client {
            assert!(
                plan.contains("exi_orders_client_identity") && !plan.contains("Seq Scan on orders"),
                "a client-ID lookup must read the client-ID index: {plan}"
            );
        }
        let by_exchange = order_plans_by(&plans, "exchange_order_id");
        assert!(!by_exchange.is_empty(), "the exchange-ID probe runs");
        for plan in &by_exchange {
            assert!(
                plan.contains("exi_orders_exchange_identity")
                    && !plan.contains("Seq Scan on orders"),
                "an exchange-ID lookup reads the exchange-ID index: {plan}"
            );
        }

        let start = postgres.server_log().len();
        let account = v1::AccountIdentity {
            venue: v1::ExiVenue::Coinbase as i32,
            account_uid: "postgres-case".into(),
        };
        let labelled = |exchange_id: &str| {
            let mut labelled = order("label-1", exchange_id);
            let reference = labelled.order.as_mut().unwrap();
            reference.account_scope = Some(v1::ExecutionAccountScope {
                account: Some(account.clone()),
                wallet: v1::WalletKind::Futures as i32,
            });
            reference.instrument = Some(v1::InstrumentIdentity {
                venue: v1::ExiVenue::Coinbase as i32,
                market_type: v1::MarketType::Futures as i32,
                venue_symbol: "BIT-28NOV25-CDE".into(),
                instrument_id: "instrument://coinbase/futures/BIT-28NOV25-CDE".into(),
            });
            labelled
        };
        for exchange_id in ["coinbase-1", "coinbase-2"] {
            store
                .upsert_venue_order(&labelled(exchange_id), &observed())
                .await
                .unwrap();
        }
        let plans = logged_plans(&postgres.server_log()[start..]);
        assert_eq!(
            order_plans_by(&plans, "client_order_id"),
            Vec::<String>::new(),
            "no statement selects a nonunique label's order by client ID"
        );
        let labelled_reference = labelled("coinbase-1").order.unwrap();
        assert!(
            store
                .order_by_client_id(
                    labelled_reference.account_scope.as_ref().unwrap(),
                    labelled_reference.instrument.as_ref().unwrap(),
                    "label-1",
                )
                .await
                .is_err(),
            "a nonunique label is not an order selector"
        );
        for exchange_id in ["coinbase-1", "coinbase-2"] {
            assert!(
                store
                    .order_by_exchange_id(
                        labelled_reference.account_scope.as_ref().unwrap(),
                        labelled_reference.instrument.as_ref().unwrap(),
                        exchange_id,
                    )
                    .await
                    .unwrap()
                    .is_some(),
                "each order with the same label is its own row"
            );
        }
    });
}

// Rule: Tracking names venue, account, wallet, market, instrument and trade ID
// as the execution identity. Interface: FactStore's public write/read methods.
// Control: replay each identity; observations prove no cross-scope deduplication.
#[test]
fn full_execution_identity_keeps_independent_facts() {
    postgres_support::run(|_postgres| async move {
        let store = Arc::new(registered_store(4));
        let mut cases = Vec::new();
        for changed in ["none", "account", "wallet", "market", "instrument", "venue"] {
            let mut account = scope();
            let mut value = fill(0, "unregistered", "foreign");
            let product = value.instrument.as_mut().unwrap();
            match changed {
                "account" => {
                    account.account.as_mut().unwrap().account_uid = "another-account".into()
                }
                "wallet" => account.wallet = v1::WalletKind::Futures as i32,
                "market" => {
                    account.wallet = v1::WalletKind::Futures as i32;
                    product.market_type = v1::MarketType::Futures as i32;
                    product.instrument_id = "instrument://binance/futures/BTCUSDT".into();
                }
                "instrument" => {
                    product.venue_symbol = "ETHUSDT".into();
                    product.instrument_id = "instrument://binance/spot/ETHUSDT".into();
                }
                "venue" => {
                    account.account.as_mut().unwrap().venue = v1::ExiVenue::Bybit as i32;
                    product.venue = v1::ExiVenue::Bybit as i32;
                    product.instrument_id = "instrument://bybit/spot/BTCUSDT".into();
                }
                _ => {}
            }
            value.validate_contract().unwrap();
            cases.push((account, value));
        }
        let mut writers = tokio::task::JoinSet::new();
        for (account, value) in cases.clone() {
            let store = Arc::clone(&store);
            writers.spawn(async move {
                assert!(
                    store
                        .record_execution(&account, &value, &observed())
                        .await
                        .unwrap(),
                    "independent identities must insert concurrently"
                );
            });
        }
        while let Some(writer) = writers.join_next().await {
            writer.unwrap();
        }
        for (account, value) in cases {
            let query = v1::GetFillsRequest {
                account_scope: Some(account.clone()),
                instrument: value.instrument.clone(),
                ..request(None)
            };
            assert_eq!(
                store.fills(&query).await.unwrap(),
                vec![value.clone()],
                "same trade ID must remain distinct across each identity scope"
            );
            assert!(
                !store
                    .record_execution(&account, &value, &observed())
                    .await
                    .unwrap(),
                "each independent identity must deduplicate its own replay"
            );
        }
    });
}

// A Spot row of a type EXI does not read on Spot, and a USD-M position row on a
// side Binance does not state: EXI can express neither.
const REFUSED_ORDER_ROW: &str = r#"{"symbol":"ETHUSDT","orderId":22,"clientOrderId":"bn_b1_ETHUSDT_00000002","price":"0","origQty":"1","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","timeInForce":"GTC","type":"TRAILING_STOP_MARKET","side":"SELL","time":1767225600000,"updateTime":1767225600000,"isWorking":false}"#;
const POSITION_ROW: &str = r#"{"symbol":"BTCUSDT","positionAmt":"0.001","entryPrice":"50000","markPrice":"50100","notional":"50.1","unRealizedProfit":"0.1","leverage":"5","liquidationPrice":"0","marginType":"cross","positionSide":"BOTH","updateTime":1767225600000}"#;
const REFUSED_POSITION_ROW: &str = r#"{"symbol":"ETHUSDT","positionAmt":"1","entryPrice":"3000","markPrice":"3001","notional":"3001","unRealizedProfit":"1","leverage":"5","liquidationPrice":"0","marginType":"cross","positionSide":"SIDEWAYS","updateTime":1767225600000}"#;
// Two resting USD-M orders. The REST row of order 31 states no executed
// quantity, so EXI cannot express it.
const FUTURES_ORDER_ROW: &str = r#"{"symbol":"BTCUSDT","orderId":41,"clientOrderId":"web_resting41","price":"50000","origQty":"0.001","executedQty":"0","cumQuote":"0","status":"NEW","timeInForce":"GTC","type":"LIMIT","side":"BUY","positionSide":"BOTH","reduceOnly":false,"time":1767225600000,"updateTime":1767225600000}"#;
const REFUSED_FUTURES_ORDER_ROW: &str = r#"{"symbol":"BTCUSDT","orderId":31,"clientOrderId":"web_refused31","price":"60000","origQty":"0.001","cumQuote":"0","status":"NEW","timeInForce":"GTC","type":"LIMIT","side":"SELL","positionSide":"BOTH","reduceOnly":false,"time":1767225600000,"updateTime":1767225600000}"#;

// A venue-fresh read waits for a correction round of its own. Before the
// source's worker runs it answers that the worker is not, and a scheduled round
// can finish while one is asked for, so reads repeat until this deadline. A
// read repeats as soon as the runtime has run its other ready tasks, not after a
// fixed sleep, so a case waits only for the work it observes.
const PICTURE_DEADLINE: Duration = Duration::from_secs(60);

fn futures_scope() -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        wallet: v1::WalletKind::Futures as i32,
        ..scope()
    }
}

fn futures_instrument() -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        venue: v1::ExiVenue::Binance as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "BTCUSDT".into(),
        instrument_id: "instrument://binance/futures/BTCUSDT".into(),
    }
}

fn picture_context(namespace: Option<&str>, venue_fresh: bool) -> v1::ReadContext {
    v1::ReadContext {
        venue_fresh: venue_fresh.then_some(true),
        ..context(namespace)
    }
}

/// Run the account's private worker as EXI's boot does.
fn start_private_worker(
    instance: &Instance,
    venue: v1::ExiVenue,
) -> (
    tokio::sync::watch::Sender<bool>,
    tokio::task::JoinHandle<Result<(), exi_gateway::WorkerFailure>>,
) {
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(
        SupervisedVenueAccount::new(
            Arc::clone(&instance.execution),
            venue,
            v1::ProducerIdentity {
                instance_id: "picture-case".into(),
            },
            exi_gateway::SupervisorPolicy::default(),
        )
        .run(stopped),
    );
    (stop, worker)
}

async fn read_open_orders(
    instance: &Instance,
    account_scope: v1::ExecutionAccountScope,
    context: v1::ReadContext,
    instrument: Option<v1::InstrumentIdentity>,
) -> v1::GetOpenOrdersResult {
    instance
        .handlers
        .get_open_orders(tonic::Request::new(v1::GetOpenOrdersRequest {
            context: Some(context),
            account_scope: Some(account_scope),
            instrument,
        }))
        .await
        .unwrap()
        .into_inner()
}

async fn open_orders(
    instance: &Instance,
    account_scope: v1::ExecutionAccountScope,
    context: v1::ReadContext,
    instrument: Option<v1::InstrumentIdentity>,
) -> v1::OrderRecordBatch {
    match read_open_orders(instance, account_scope, context, instrument)
        .await
        .outcome
    {
        Some(v1::get_open_orders_result::Outcome::Batch(batch)) => batch,
        other => panic!("the picture must answer open orders: {other:?}"),
    }
}

async fn positions(instance: &Instance, venue_fresh: bool) -> v1::PositionBatch {
    let result = instance
        .handlers
        .get_positions(tonic::Request::new(v1::GetPositionsRequest {
            context: Some(picture_context(None, venue_fresh)),
            account_scope: Some(futures_scope()),
            instrument: None,
        }))
        .await
        .unwrap()
        .into_inner();
    match result.outcome {
        Some(v1::get_positions_result::Outcome::Batch(batch)) => batch,
        other => panic!("the picture must answer positions: {other:?}"),
    }
}

/// Venue-fresh open-order reads until one carries `refused` refused rows, then
/// the picture's own answer. No such correction before the deadline fails.
async fn corrected_open_orders(
    instance: &Instance,
    account_scope: v1::ExecutionAccountScope,
    namespace: Option<&str>,
    refused: usize,
) -> v1::OrderRecordBatch {
    let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
    loop {
        let answered = read_open_orders(
            instance,
            account_scope.clone(),
            picture_context(namespace, true),
            None,
        )
        .await;
        if matches!(
            &answered.outcome,
            Some(v1::get_open_orders_result::Outcome::Batch(batch))
                if batch.refused_rows.len() == refused
        ) {
            return open_orders(
                instance,
                account_scope,
                picture_context(namespace, false),
                None,
            )
            .await;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no correction answered {refused} refused open-order row(s): {answered:?}"
        );
        tokio::task::yield_now().await;
    }
}

/// Venue-fresh position reads until one carries `refused` refused rows, then
/// the picture's own answer. No such correction before the deadline fails.
async fn corrected_positions(instance: &Instance, refused: usize) -> v1::PositionBatch {
    let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
    loop {
        let answered = instance
            .handlers
            .get_positions(tonic::Request::new(v1::GetPositionsRequest {
                context: Some(picture_context(None, true)),
                account_scope: Some(futures_scope()),
                instrument: None,
            }))
            .await
            .unwrap()
            .into_inner();
        if matches!(
            &answered.outcome,
            Some(v1::get_positions_result::Outcome::Batch(batch))
                if batch.refused_rows.len() == refused
        ) {
            return positions(instance, false).await;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no correction answered {refused} refused position row(s): {answered:?}"
        );
        tokio::task::yield_now().await;
    }
}

fn order_ids(batch: &v1::OrderRecordBatch) -> Vec<String> {
    batch
        .orders
        .iter()
        .filter_map(|record| record.order.as_ref()?.exchange_order_id.clone())
        .collect()
}

fn assert_refused(refused_rows: &[v1::RowRefusal], row: &str, read: &str) {
    assert_eq!(
        refused_rows.len(),
        1,
        "{read} must carry the row its correction refused"
    );
    assert!(
        refused_rows[0].row.contains(row),
        "{read} must carry the venue's own row: {}",
        refused_rows[0].row
    );
    assert_eq!(
        refused_rows[0]
            .problem
            .as_ref()
            .map(|problem| problem.error_id),
        Some(exi_gateway::venue::dispatch::ROW_REFUSAL_ERROR_ID),
        "{read} must carry the refusal's reason"
    );
}

/// The USD-M `ORDER_TRADE_UPDATE` that puts resting order `id` in `status`,
/// stamped one second after the corrected row's `updateTime`.
fn resting_order_event(id: u32, status: &str) -> String {
    let event_ms = 1_767_225_601_000_i64;
    format!(
        r#"{{"e":"ORDER_TRADE_UPDATE","E":{event_ms},"T":{event_ms},"o":{{"s":"BTCUSDT","c":"web_resting{id}","S":"BUY","o":"LIMIT","f":"GTC","q":"0.001","p":"50000","x":"{status}","X":"{status}","i":{id},"l":"0","z":"0","L":"0","T":{event_ms},"ps":"BOTH","R":false}}}}"#
    )
}

/// Send a user-stream frame once a session is connected to receive it.
async fn send_futures_event(venue: &Venue, frame: &str) {
    let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
    while venue.send_futures_event(frame) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the USD-M private session must connect"
        );
        tokio::task::yield_now().await;
    }
}

// Rule: Scope's batch answer — a row EXI cannot express is refused on its own,
// beside the others — holds for every read the account picture answers.
// Module/interfaces: a private source's correction round -> account picture ->
// GetOpenOrders, GetPositions, GetBalances, GetAccountSnapshot and the account
// update the round publishes. Controls: a round whose venue answer expresses
// every row answers no refusal, before and after one that refuses; a failed
// round keeps the refusal; the Spot refusal stays off the futures wallet.
#[test]
fn picture_reads_carry_the_rows_their_correction_refused() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        venue.answer_rows(&format!("[{ORDER_ROW}]"), &format!("[{POSITION_ROW}]"));
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        register_case_prefixes(&instance).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);

        let expressed = corrected_open_orders(&instance, scope(), Some("alpha"), 0).await;
        assert_eq!(
            order_ids(&expressed),
            ["21"],
            "the expressed order is answered"
        );
        assert!(
            expressed.refused_rows.is_empty(),
            "a round that expresses every order row refuses none"
        );
        let held = corrected_positions(&instance, 0).await;
        assert_eq!(
            held.positions.len(),
            1,
            "the expressed position is answered"
        );
        assert!(
            held.refused_rows.is_empty(),
            "a round that expresses every position row refuses none"
        );

        let mut account_updates = instance
            .handlers
            .stream_private_events(tonic::Request::new(v1::SubscribePrivateStreamRequest {
                context: Some(context(None)),
                account: scope().account,
                scopes: vec![v1::PrivateStreamScope {
                    wallet: v1::WalletKind::Futures as i32,
                    market_type: v1::MarketType::Futures as i32,
                }],
                additional_event_kinds: Vec::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        venue.answer_rows(
            &format!("[{ORDER_ROW},{REFUSED_ORDER_ROW}]"),
            &format!("[{POSITION_ROW},{REFUSED_POSITION_ROW}]"),
        );
        let refused = corrected_open_orders(&instance, scope(), Some("alpha"), 1).await;
        assert_eq!(
            order_ids(&refused),
            ["21"],
            "the expressed order is answered beside the refusal"
        );
        assert_refused(
            &refused.refused_rows,
            r#""orderId":22"#,
            "a namespace's read",
        );
        let beta = open_orders(
            &instance,
            scope(),
            picture_context(Some("beta"), false),
            None,
        )
        .await;
        assert!(beta.orders.is_empty(), "beta holds no expressed order");
        assert_refused(
            &beta.refused_rows,
            r#""orderId":22"#,
            "another namespace's read",
        );
        let named = open_orders(
            &instance,
            scope(),
            picture_context(None, false),
            Some(instrument()),
        )
        .await;
        assert_eq!(order_ids(&named), ["21"], "the named instrument's order");
        assert!(
            named.refused_rows.is_empty(),
            "a read naming an instrument the refused row did not state carries nothing: {:?}",
            named.refused_rows
        );
        let futures = open_orders(
            &instance,
            futures_scope(),
            picture_context(None, false),
            None,
        )
        .await;
        assert!(
            futures.refused_rows.is_empty(),
            "a Spot refusal stays off the futures wallet's read"
        );

        let refused = corrected_positions(&instance, 1).await;
        assert_eq!(
            refused.positions.len(),
            1,
            "the expressed position is answered beside the refusal"
        );
        assert_refused(&refused.refused_rows, "SIDEWAYS", "a position read");
        let balances = instance
            .handlers
            .get_balances(tonic::Request::new(v1::GetBalancesRequest {
                context: Some(context(None)),
                account_scope: Some(futures_scope()),
                assets: Vec::new(),
            }))
            .await
            .unwrap()
            .into_inner();
        let Some(v1::get_balances_result::Outcome::Batch(balances)) = balances.outcome else {
            panic!("the picture must answer balances: {balances:?}");
        };
        assert!(
            balances.refused_rows.is_empty(),
            "a refused position row does not make the wallet's balance read incomplete: {:?}",
            balances.refused_rows
        );
        let snapshot = instance
            .handlers
            .get_account_snapshot(tonic::Request::new(v1::GetAccountSnapshotRequest {
                context: Some(context(None)),
                account_scope: Some(futures_scope()),
            }))
            .await
            .unwrap()
            .into_inner();
        let Some(v1::get_account_snapshot_result::Outcome::Snapshot(snapshot)) = snapshot.outcome
        else {
            panic!("the picture must answer the account: {snapshot:?}");
        };
        assert_refused(
            &snapshot.refused_rows,
            "SIDEWAYS",
            "the wallet's account read",
        );
        let published = tokio::time::timeout(PICTURE_DEADLINE, async {
            while let Some(item) = account_updates.next().await {
                let Some(v1::private_stream_item::Item::Event(event)) = item.unwrap().item else {
                    continue;
                };
                if let Some(v1::private_event_payload::Payload::AccountUpdate(update)) =
                    event.payload.and_then(|payload| payload.payload)
                {
                    let snapshot = update
                        .snapshot
                        .expect("an account update states its account");
                    if !snapshot.refused_rows.is_empty() {
                        return snapshot;
                    }
                }
            }
            panic!("the private stream ended");
        })
        .await
        .expect("a correction that refuses a position row publishes it");
        assert_refused(
            &published.refused_rows,
            "SIDEWAYS",
            "the account update a correction publishes",
        );

        venue.answer_rows("{", &format!("[{POSITION_ROW},{REFUSED_POSITION_ROW}]"));
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        while matches!(
            read_open_orders(&instance, scope(), picture_context(None, true), None)
                .await
                .outcome,
            Some(v1::get_open_orders_result::Outcome::Batch(_))
        ) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "a venue-fresh read whose correction fails answers that failure"
            );
            tokio::task::yield_now().await;
        }
        let failed = open_orders(&instance, scope(), picture_context(None, false), None).await;
        assert_eq!(
            order_ids(&failed),
            ["21"],
            "a failed round keeps the picture"
        );
        assert_refused(
            &failed.refused_rows,
            r#""orderId":22"#,
            "a read after a failed round",
        );

        venue.answer_rows(&format!("[{ORDER_ROW}]"), &format!("[{POSITION_ROW}]"));
        let cleared = corrected_open_orders(&instance, scope(), Some("alpha"), 0).await;
        assert_eq!(order_ids(&cleared), ["21"], "the expressed order stays");
        assert!(
            cleared.refused_rows.is_empty(),
            "a round that expresses every order row clears the refusal"
        );
        let beta = open_orders(
            &instance,
            scope(),
            picture_context(Some("beta"), false),
            None,
        )
        .await;
        assert!(
            beta.refused_rows.is_empty(),
            "every namespace's read agrees once the refusal clears"
        );
        let cleared = corrected_positions(&instance, 0).await;
        assert!(
            cleared.refused_rows.is_empty(),
            "a round that expresses every position row clears the refusal"
        );

        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

// Rule: Tracking — only a correction replaces a refused row, so a stream event
// between rounds neither clears nor loses it.
// Module/interfaces: a USD-M user-stream event the decoder accepts -> account
// picture -> GetOpenOrders without a venue-fresh read. Control: the expressed
// order's own stream event applies at once.
#[test]
fn a_stream_event_between_rounds_keeps_the_refusal() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders(&format!(
            "[{FUTURES_ORDER_ROW},{REFUSED_FUTURES_ORDER_ROW}]"
        ));
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);

        let refused = corrected_open_orders(&instance, futures_scope(), None, 1).await;
        assert_eq!(
            order_ids(&refused),
            ["41"],
            "the expressed order is answered"
        );
        assert_refused(&refused.refused_rows, r#""orderId":31"#, "the futures read");

        send_futures_event(&venue, &resting_order_event(41, "CANCELED")).await;
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        let applied = loop {
            let batch = open_orders(
                &instance,
                futures_scope(),
                picture_context(None, false),
                None,
            )
            .await;
            if batch.orders.is_empty() || tokio::time::Instant::now() >= deadline {
                break batch;
            }
            tokio::task::yield_now().await;
        };
        assert!(
            applied.orders.is_empty(),
            "the stream's cancel of the expressed order applies at once"
        );
        assert_refused(
            &applied.refused_rows,
            r#""orderId":31"#,
            "a read after a stream event between rounds",
        );

        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

/// The bound a prompt round's floor gives a refused row, with room for the
/// loopback round trip.
const PROMPT_BOUND: Duration = Duration::from_secs(75);

// Rule: while the picture holds a refused open-order row, the source's next
// scheduled correction reads only the wallets' open orders within a minute of
// the round that left the row, while the stream's accepted terminal status
// starts no round and leaves the row reported (implementation/streams.md).
// Module/interfaces: a private source's scheduled round -> GetOpenOrders ->
// account picture. Controls: no open-orders read enters before the floor, and
// the row clears once the venue expresses every order row.
#[test]
fn a_refused_rows_prompt_round_clears_it_within_a_minute() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders(&format!(
            "[{FUTURES_ORDER_ROW},{REFUSED_FUTURES_ORDER_ROW}]"
        ));
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);

        let refused = corrected_open_orders(&instance, futures_scope(), None, 1).await;
        assert_refused(&refused.refused_rows, r#""orderId":31"#, "the futures read");

        // The accepted terminal status applies to the picture at once and
        // starts no correction round of its own; the refused row stays.
        let (mut entered, release) = venue.hold_futures_open_orders();
        send_futures_event(&venue, &resting_order_event(41, "CANCELED")).await;
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        let applied = loop {
            let batch = open_orders(
                &instance,
                futures_scope(),
                picture_context(None, false),
                None,
            )
            .await;
            if batch.orders.is_empty() || tokio::time::Instant::now() >= deadline {
                break batch;
            }
            tokio::task::yield_now().await;
        };
        assert!(
            applied.orders.is_empty(),
            "the stream's cancel of the expressed order applies at once"
        );
        assert_refused(
            &applied.refused_rows,
            r#""orderId":31"#,
            "a read after the stream event",
        );
        assert!(
            entered.try_recv().is_err(),
            "the accepted terminal status starts no correction round"
        );

        // The venue now expresses every order row. The prompt round reads the
        // wallets' open orders once the floor falls due and clears the row.
        venue.answer_futures_open_orders(&format!("[{FUTURES_ORDER_ROW}]"));
        let started = tokio::time::Instant::now();
        tokio::time::timeout(PROMPT_BOUND, entered)
            .await
            .expect("the prompt round reads open orders within the bound")
            .expect("the prompt round's read reaches the venue");
        assert!(
            started.elapsed() >= Duration::from_secs(50),
            "the prompt round waits for the floor rather than the stream event"
        );
        release.send(()).expect("the prompt read is waiting");
        let deadline = started + PROMPT_BOUND;
        loop {
            let batch = open_orders(
                &instance,
                futures_scope(),
                picture_context(None, false),
                None,
            )
            .await;
            if batch.refused_rows.is_empty() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the prompt round clears the refused row within the bound"
            );
            tokio::task::yield_now().await;
        }

        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

/// Bybit's coin rows in its documented wallet-balance shape. USDC states no
/// `locked`.
const BYBIT_COINS: &str = r#"[{"coin":"USDT","walletBalance":"1","equity":"0.75","borrowAmount":"0.25","unrealisedPnl":"0","locked":"0.25","accruedInterest":"0.001","spotBorrow":"0.25"},{"coin":"USDC","walletBalance":"3","equity":"3","borrowAmount":"0","unrealisedPnl":"0","accruedInterest":"0","spotBorrow":"0"}]"#;
const BYBIT_POSITION_ROW: &str = r#"{"symbol":"BTCUSDT","side":"Buy","size":"0.01","positionIdx":0,"avgPrice":"60000","markPrice":"60100","positionValue":"600","unrealisedPnl":"1","liqPrice":"","leverage":"10","updatedTime":"1767225600000"}"#;
const BYBIT_REFUSED_POSITION_ROW: &str = r#"{"symbol":"ETHUSDT","side":"Sideways","size":"1","positionIdx":0,"updatedTime":"1767225600000"}"#;

/// The wallet frame's creation time, one second after the position rows'
/// `updatedTime`.
const BYBIT_WALLET_EVENT_MS: i64 = 1_767_225_601_000;

/// A wallet frame in Bybit's documented shape: USDT borrows more, and ETH,
/// which the wallet-balance answer did not name, is borrowed.
fn bybit_wallet_frame() -> String {
    format!(
        r#"{{"id":"loopback-wallet","topic":"wallet","creationTime":{BYBIT_WALLET_EVENT_MS},"data":[{{"accountType":"UNIFIED","coin":[{{"coin":"USDT","walletBalance":"2","equity":"1.5","borrowAmount":"0.5","unrealisedPnl":"0","locked":"0.125","accruedInterest":"0.002","spotBorrow":"0.5"}},{{"coin":"ETH","walletBalance":"1","equity":"0","borrowAmount":"1","unrealisedPnl":"0","locked":"0","accruedInterest":"0","spotBorrow":"1"}}]}}]}}"#
    )
}

fn bybit_scope(wallet: v1::WalletKind) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Bybit as i32,
            account_uid: "postgres-case".into(),
        }),
        wallet: wallet as i32,
    }
}

fn bybit_context(venue_fresh: bool) -> v1::ReadContext {
    v1::ReadContext {
        venue_fresh: venue_fresh.then_some(true),
        whole_account: true,
        context: Some(Box::new(v1::ExecutionContext {
            account: bybit_scope(v1::WalletKind::Unified).account,
            namespace: "alpha".into(),
        })),
        ..Default::default()
    }
}

async fn bybit_account(
    instance: &Instance,
    wallet: v1::WalletKind,
    venue_fresh: bool,
) -> v1::get_account_snapshot_result::Outcome {
    instance
        .handlers
        .get_account_snapshot(tonic::Request::new(v1::GetAccountSnapshotRequest {
            context: Some(bybit_context(venue_fresh)),
            account_scope: Some(bybit_scope(wallet)),
        }))
        .await
        .unwrap()
        .into_inner()
        .outcome
        .expect("an account read answers")
}

/// The account a read answers; a refusal fails the case.
async fn bybit_snapshot(instance: &Instance, wallet: v1::WalletKind) -> v1::AccountSnapshot {
    match bybit_account(instance, wallet, false).await {
        v1::get_account_snapshot_result::Outcome::Snapshot(snapshot) => *snapshot,
        refused => panic!("the {wallet:?} read must answer: {refused:?}"),
    }
}

fn unified_balance<'a>(snapshot: &'a v1::AccountSnapshot, asset: &str) -> &'a v1::UnifiedBalance {
    match snapshot
        .balances
        .iter()
        .find(|balance| balance.asset == asset)
        .and_then(|balance| balance.balance.as_ref())
    {
        Some(v1::balance_record::Balance::Unified(balance)) => balance,
        other => panic!("{asset} must keep the unified shape: {other:?}"),
    }
}

fn carries_refused_position(snapshot: &v1::AccountSnapshot) -> bool {
    snapshot
        .refused_rows
        .iter()
        .any(|refusal| refusal.row.contains("Sideways"))
}

// Rule: a unified account answers the logical Spot and Futures wallets from its
// one picture and keeps the requested wallet; a balance event changes the
// values it states and leaves every read answered (governance § Venues and
// shape; docs/venues/bybit.md § Unified account wallets).
// Module/interfaces: Bybit wallet-balance and position reads -> correction
// round -> account picture; a Bybit wallet frame -> private decoder -> account
// picture -> GetAccountSnapshot and GetBalances for Unified, Spot and Futures.
// Controls: Unified and Futures keep the position and its refused row, Spot
// carries neither; a coin stating no `locked` is answered beside the others; a
// coin first seen on the stream carries its spot borrow.
#[test]
fn bybit_unified_picture_answers_every_wallet_after_a_wallet_event() {
    postgres_support::run(|_postgres| async move {
        let venue = BybitVenue::start().await;
        venue.answer_coins(BYBIT_COINS);
        venue.answer_positions(&format!(
            "[{BYBIT_POSITION_ROW},{BYBIT_REFUSED_POSITION_ROW}]"
        ));
        let instance = venue.instance();
        apply(&instance, &venue.request("postgres-case")).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Bybit);

        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        loop {
            let answered = bybit_account(&instance, v1::WalletKind::Spot, true).await;
            if matches!(
                answered,
                v1::get_account_snapshot_result::Outcome::Snapshot(_)
            ) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "a venue-fresh Spot read must answer from the corrected picture: {answered:?}"
            );
            tokio::task::yield_now().await;
        }
        let corrected = bybit_snapshot(&instance, v1::WalletKind::Spot).await;
        assert_eq!(
            unified_balance(&corrected, "USDT").spot_borrow,
            Some(decimal("0.25")),
            "the correction states the spot borrow"
        );

        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        while venue.send_private_frame(&bybit_wallet_frame()) == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the Bybit private session must subscribe"
            );
            tokio::task::yield_now().await;
        }
        let unified = loop {
            let answered = bybit_account(&instance, v1::WalletKind::Unified, false).await;
            if let v1::get_account_snapshot_result::Outcome::Snapshot(snapshot) = &answered {
                if unified_balance(snapshot, "USDT").wallet_balance == Some(decimal("2")) {
                    break *snapshot.clone();
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the wallet frame must reach a Unified read that answers: {answered:?}"
            );
            tokio::task::yield_now().await;
        };
        let spot = bybit_snapshot(&instance, v1::WalletKind::Spot).await;
        let futures = bybit_snapshot(&instance, v1::WalletKind::Futures).await;

        for (wallet, snapshot) in [
            (v1::WalletKind::Unified, &unified),
            (v1::WalletKind::Spot, &spot),
            (v1::WalletKind::Futures, &futures),
        ] {
            assert_eq!(
                snapshot.account_scope.as_ref().map(|scope| scope.wallet),
                Some(wallet as i32),
                "the read keeps its requested wallet"
            );
            let usdt = unified_balance(snapshot, "USDT");
            assert_eq!(usdt.wallet_balance, Some(decimal("2")));
            assert_eq!(usdt.locked, Some(decimal("0.125")));
            assert_eq!(usdt.interest, Some(decimal("0.002")));
            assert_eq!(
                usdt.spot_borrow,
                Some(decimal("0.5")),
                "the wallet event states the new spot borrow"
            );
            assert_eq!(
                unified_balance(snapshot, "ETH").spot_borrow,
                Some(decimal("1")),
                "a coin first seen on the stream carries its spot borrow"
            );
            assert_eq!(
                unified_balance(snapshot, "USDC").locked,
                None,
                "a coin stating no locked amount is answered beside the others"
            );
            let spot_borrow_time = snapshot
                .balances
                .iter()
                .find(|balance| balance.asset == "USDT")
                .and_then(|balance| balance.freshness.as_ref())
                .and_then(|freshness| {
                    freshness
                        .values
                        .iter()
                        .find(|value| value.field == "balance.USDT.spot_borrow")
                })
                .and_then(|value| value.last_applied_venue_time.as_ref())
                .map(|time| time.epoch_value);
            assert_eq!(
                spot_borrow_time,
                Some(BYBIT_WALLET_EVENT_MS),
                "the spot borrow carries the wallet event's time"
            );
        }
        assert_eq!(unified.positions.len(), 1, "Unified keeps the position");
        assert!(carries_refused_position(&unified));
        assert_eq!(futures.positions.len(), 1, "Futures keeps the position");
        assert!(carries_refused_position(&futures));
        assert!(spot.positions.is_empty(), "Spot carries no position");
        assert!(
            !carries_refused_position(&spot),
            "Spot carries no refused position row"
        );

        let balances = instance
            .handlers
            .get_balances(tonic::Request::new(v1::GetBalancesRequest {
                context: Some(bybit_context(false)),
                account_scope: Some(bybit_scope(v1::WalletKind::Spot)),
                assets: vec!["ETH".into()],
            }))
            .await
            .unwrap()
            .into_inner();
        let Some(v1::get_balances_result::Outcome::Batch(balances)) = balances.outcome else {
            panic!("a Spot balance read must answer: {balances:?}");
        };
        assert_eq!(balances.balances.len(), 1, "the named asset's row");
        assert!(
            balances.refused_rows.is_empty(),
            "a Spot balance read carries no refused position row"
        );

        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

/// What `schema/shape.sql` reads from the exi schema, one line per object
/// property: the query EXI runs before it adopts a schema.
const SCHEMA_SHAPE: &str = include_str!("../src/fact_store/schema/shape.sql");
/// The shape EXI's baseline creates, as EXI embeds it.
const BASELINE_SHAPE: &str = include_str!("../src/fact_store/schema/baseline-shape.txt");
/// The lock EXI's migration takes, keyed by the ledger's name.
const MIGRATION_LOCK: &str =
    "SELECT pg_advisory_xact_lock(hashtextextended('exi.schema_version', 0))";

async fn shape(client: &tokio_postgres::Client) -> Vec<String> {
    client
        .query(SCHEMA_SHAPE, &[])
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

fn baseline_shape() -> Vec<String> {
    BASELINE_SHAPE.lines().map(str::to_owned).collect()
}

/// Every version this build applies: the baseline, then the registration table.
const VERSIONS: [i32; 2] = [1, 2];
/// The one relation a migration after the baseline adds.
const ADDED_AFTER_THE_BASELINE: &str = "namespace_prefixes";

/// The lines of a shape or stored state that the baseline's objects make,
/// leaving out what later migrations add.
fn baseline_part(lines: Vec<String>) -> Vec<String> {
    lines
        .into_iter()
        .filter(|line| !line.contains(ADDED_AFTER_THE_BASELINE))
        .collect()
}

/// The versions EXI's ledger records; none while it does not exist.
async fn ledger(client: &tokio_postgres::Client) -> Vec<i32> {
    let exists: bool = client
        .query_one("SELECT to_regclass('exi.schema_version') IS NOT NULL", &[])
        .await
        .unwrap()
        .get(0);
    if !exists {
        return Vec::new();
    }
    client
        .query(
            "SELECT version FROM exi.schema_version ORDER BY version",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// Every exi relation's identity and file, and every row of every exi table
/// with its physical position and writing transaction, the ledger left out. A
/// rewritten row, table or index reads differently.
async fn stored_state(client: &tokio_postgres::Client) -> Vec<String> {
    let mut state: Vec<String> = client
        .query(
            "SELECT format('%s oid=%s file=%s', c.relname, c.oid, c.relfilenode)
             FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
             WHERE n.nspname = 'exi' AND c.relname NOT LIKE 'schema_version%'
             ORDER BY 1",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    let tables: Vec<String> = client
        .query(
            "SELECT tablename::text FROM pg_tables
             WHERE schemaname = 'exi' AND tablename <> 'schema_version' ORDER BY 1",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    for table in tables {
        state.extend(
            client
                .query(
                    &format!(
                        "SELECT format('{table} %s %s %s', ctid, xmin, stored::text)
                         FROM exi.{table} AS stored ORDER BY ctid"
                    ),
                    &[],
                )
                .await
                .unwrap()
                .iter()
                .map(|row| row.get::<_, String>(0)),
        );
    }
    state
}

/// One row in every exi table, as an EXI that ran before the baseline wrote.
const ROWS_BEFORE_THE_BASELINE: &str = r"
    INSERT INTO exi.account_corrections VALUES
        ('binance', 'postgres-case', 'SPOT', 'SPOT', 'instrument://binance/spot/BTCUSDT',
         '2026-01-01T00:00:00Z', '2026-01-01T01:00:00Z', '2026-01-01T01:00:01Z');
    INSERT INTO exi.account_ledger (venue, account_uid, wallet, native_kind, native_id, asset,
        signed_amount, source_time, observed_at) VALUES
        ('binance', 'postgres-case', 'FUTURES', 'FUNDING_FEE', '7', 'USDT', '-0.0000000000000001',
         '2026-01-01T00:00:00Z', '2026-01-01T00:00:01Z');
    INSERT INTO exi.executions (venue, account_uid, wallet, market_type, instrument_id,
        venue_symbol, trade_id, side, price, quantity, quote_quantity, commission,
        commission_asset, transact_time, observed_at, namespace) VALUES
        ('binance', 'postgres-case', 'SPOT', 'SPOT', 'instrument://binance/spot/BTCUSDT',
         'BTCUSDT', '11', 'BUY', '12345.1234567890123456', '0.0000000000000001',
         '0.0000000000012345', '0', 'BTC', '2026-01-01T00:00:00Z', '2026-01-01T00:00:01Z',
         'alpha');
    INSERT INTO exi.movements (kind, venue, account_uid, asset, amount, source_time, observed_at)
        VALUES ('TRANSFER', 'binance', 'postgres-case', 'USDT', '1', '2026-01-01T00:00:00Z',
                '2026-01-01T00:00:01Z');
    INSERT INTO exi.native_execution_entries (venue, account_uid, wallet, market_type,
        instrument_id, venue_symbol, entry_id, native_kind, source_sha256, source_bytes,
        observed_at, namespace) VALUES
        ('binance', 'postgres-case', 'SPOT', 'SPOT', 'instrument://binance/spot/BTCUSDT',
         'BTCUSDT', '11', 'TRADE', repeat('0', 64), '\x7b7d', '2026-01-01T00:00:01Z',
         'foreign');
    INSERT INTO exi.order_updates (venue, account_uid, wallet, market_type, instrument_id,
        venue_symbol, exchange_order_id, state, observed_at) VALUES
        ('binance', 'postgres-case', 'SPOT', 'SPOT', 'instrument://binance/spot/BTCUSDT',
         'BTCUSDT', '21', 'LIVE', '2026-01-01T00:00:01Z');
    INSERT INTO exi.orders (venue, account_uid, wallet, market_type, instrument_id,
        venue_symbol, exchange_order_id, state, observed_at) VALUES
        ('binance', 'postgres-case', 'SPOT', 'SPOT', 'instrument://binance/spot/BTCUSDT',
         'BTCUSDT', '21', 'LIVE', '2026-01-01T00:00:01Z');
    INSERT INTO exi.venue_credentials (venue, generation, label, key_hint, account_uid, api_key,
        api_secret, permissions, statement_observed_at, loaded_at) VALUES
        ('binance', 1, 'generated key', 'abcd...wxyz', 'postgres-case', 'generated', 'generated',
         '{}', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
";

// Rule: EXI creates its own schema on a database that has none, the baseline
// and then each later migration. Module/interface: FactStore's first
// connection, judged from the catalog through the shape query. Control: a
// store opened again, as after a restart, applies nothing more.
#[test]
fn a_fresh_database_gets_the_baseline() {
    postgres_support::run(|postgres| async move {
        let client = postgres.client().await;
        let absent: bool = client
            .query_one("SELECT to_regnamespace('exi') IS NULL", &[])
            .await
            .unwrap()
            .get(0);
        assert!(absent, "an empty database has no exi schema");

        let store = FactStore::from_env(1);
        assert_eq!(
            store.observe().await.availability,
            FactStoreAvailability::Available,
            "the store migrates and answers"
        );
        assert_eq!(ledger(&client).await, VERSIONS, "every version is recorded");
        let created = shape(&client).await;
        assert_eq!(
            baseline_part(created.clone()),
            baseline_shape(),
            "the baseline creates the shape EXI adopts"
        );
        assert!(
            created
                .iter()
                .any(|line| line == "relation namespace_prefixes kind r"),
            "the second version adds the registration table: {created:?}"
        );

        let applied = "SELECT version, applied_at::text FROM exi.schema_version";
        let first: Vec<(i32, String)> = client
            .query(applied, &[])
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let restarted = FactStore::from_env(1);
        assert_eq!(
            restarted.observe().await.availability,
            FactStoreAvailability::Available
        );
        let again: Vec<(i32, String)> = client
            .query(applied, &[])
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        assert_eq!(again, first, "nothing is pending after the baseline");
    });
}

// Rule: EXI adopts the schema an earlier deployment created and records its
// baseline with no row or object changed, then applies its later migrations,
// which only add. Module/interface: FactStore's first connection on a database
// built from that schema's recording, with one row in every table. Control:
// every row keeps its physical position and writing transaction, and every
// relation its identity and file.
#[test]
fn todays_schema_is_adopted_with_no_row_or_object_changed() {
    postgres_support::run_on_adopted_schema(|postgres| async move {
        let client = postgres.client().await;
        client
            .batch_execute(ROWS_BEFORE_THE_BASELINE)
            .await
            .unwrap();
        let before = stored_state(&client).await;
        let shape_before = shape(&client).await;
        assert_eq!(ledger(&client).await, Vec::<i32>::new(), "no ledger yet");

        let store = FactStore::from_env(1);
        assert_eq!(
            store.observe().await.availability,
            FactStoreAvailability::Available,
            "the store adopts the schema and answers"
        );
        assert_eq!(ledger(&client).await, VERSIONS, "every version is recorded");
        assert_eq!(
            baseline_part(stored_state(&client).await),
            before,
            "adoption changes no row and no object"
        );
        assert_eq!(
            baseline_part(shape(&client).await),
            shape_before,
            "the adopted part of the schema is unchanged"
        );
        assert_eq!(
            before.iter().filter(|line| !line.contains(" oid=")).count(),
            8,
            "every table holds its row: {before:?}"
        );
    });
}

// Rule: a second EXI waits for the migration another EXI is running and then
// finds nothing pending. Module/interface: two FactStores' first connections
// while a session holds EXI's migration lock. Control: neither creates the
// schema while the lock is held; once it is released the baseline is recorded
// once.
#[test]
fn a_second_exi_waits_on_the_migration_lock() {
    postgres_support::run(|postgres| async move {
        let holder = postgres.client().await;
        holder
            .batch_execute(&format!("BEGIN; {MIGRATION_LOCK}"))
            .await
            .unwrap();
        let waiting: Vec<_> = (0..2)
            .map(|_| {
                let store = FactStore::from_env(1);
                tokio::spawn(async move { store.observe().await.availability })
            })
            .collect();
        let observer = postgres.client().await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let waiters: i64 = observer
                .query_one(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            if waiters == 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "both stores must wait on the migration lock, {waiters} do"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(waiting.iter().all(|task| !task.is_finished()));
        let absent: bool = observer
            .query_one("SELECT to_regnamespace('exi') IS NULL", &[])
            .await
            .unwrap()
            .get(0);
        assert!(absent, "no store migrates while the lock is held");

        holder.batch_execute("COMMIT").await.unwrap();
        for task in waiting {
            assert_eq!(task.await.unwrap(), FactStoreAvailability::Available);
        }
        assert_eq!(
            ledger(&observer).await,
            VERSIONS,
            "each version, recorded once"
        );
        assert_eq!(baseline_part(shape(&observer).await), baseline_shape());
    });
}

// Rule: The rest; a migration that fails leaves credentialed accounts
// unavailable with its reason while public paths serve. Module/interface:
// FactStore, CredentialAuthority and CatalogService on the adopted schema with
// one column the baseline lacks. Control: EXI changes nothing in that schema,
// and once the column is gone the next call adopts it and stores the key.
#[test]
fn a_failed_migration_leaves_accounts_unavailable_while_public_paths_serve() {
    postgres_support::run_on_adopted_schema(|postgres| async move {
        let client = postgres.client().await;
        client
            .batch_execute("ALTER TABLE exi.orders ADD COLUMN unexpected text")
            .await
            .unwrap();
        let venue = Venue::start().await;
        let instance = venue.instance();

        let observation = instance.store.observe().await;
        assert_eq!(observation.availability, FactStoreAvailability::Unavailable);
        assert!(
            observation.detail.contains("differs from EXI's baseline")
                && observation
                    .detail
                    .contains("column orders.033 unexpected text"),
            "the store names the difference: {}",
            observation.detail
        );
        let problem = match instance
            .credentials
            .apply("postgres-tests", &venue.request(0))
            .await
            .outcome
        {
            Some(v1::apply_credential_result::Outcome::Problem(problem)) => problem,
            other => panic!("no key is stored while the schema is refused: {other:?}"),
        };
        assert!(
            problem.detail.contains("column orders.033 unexpected text"),
            "the call carries the migration's reason: {}",
            problem.detail
        );
        assert_eq!(
            problem.retry_disposition,
            v1::RetryDisposition::Retryable as i32
        );
        let catalog = instance
            .handlers
            .get_catalog_state(tonic::Request::new(v1::GetCatalogStateRequest::default()))
            .await
            .expect("the public catalog path serves")
            .into_inner();
        assert!(!catalog.scopes.is_empty());
        assert_eq!(ledger(&client).await, Vec::<i32>::new(), "nothing recorded");
        let kept: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM information_schema.columns
                 WHERE table_schema = 'exi' AND table_name = 'orders'
                   AND column_name = 'unexpected')",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert!(kept, "EXI changes nothing in a schema it refuses");

        client
            .batch_execute("ALTER TABLE exi.orders DROP COLUMN unexpected")
            .await
            .unwrap();
        // The refusal backs off, so the corrected schema is adopted by a later
        // attempt rather than by the next call.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let outcome = instance
                .credentials
                .apply("postgres-tests", &venue.request(0))
                .await
                .outcome;
            match outcome {
                Some(v1::apply_credential_result::Outcome::Applied(_)) => break,
                Some(v1::apply_credential_result::Outcome::Problem(problem)) => {
                    assert!(
                        problem.detail.contains("differs from EXI's baseline"),
                        "the backed-off refusal keeps its reason: {}",
                        problem.detail
                    );
                }
                other => panic!("the corrected schema must be adopted: {other:?}"),
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the corrected schema is adopted after the backoff"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(ledger(&client).await, VERSIONS, "a later attempt adopts it");
    });
}

// Rule: EXI's baseline creates exactly the exi schema an earlier deployment
// created. Module/interface: FactStore's first connection on an empty
// database, beside a database built from that schema's recording, both read
// through the shape query.
#[test]
fn the_baseline_equals_the_adopted_schema() {
    postgres_support::run_beside_adopted_schema(|postgres, adopted| async move {
        assert_eq!(
            FactStore::from_env(1).observe().await.availability,
            FactStoreAvailability::Available
        );
        let created = baseline_part(shape(&postgres.client().await).await);
        assert!(!created.is_empty());
        assert_eq!(created, shape(&adopted.client().await).await);
    });
}

// Rule: EXI's shape describes an index's validity and readiness, a table's
// replica identity and a relation's inheritance, so an adopted schema that
// differs from the baseline in one of them is refused instead of adopted
// (implementation/runtime.md). Module/interface: schema/shape.sql on a
// database built from the schema an earlier deployment created. Control: the
// same properties at their baseline values add no line.
#[test]
fn the_shape_describes_index_validity_replica_identity_and_inheritance() {
    postgres_support::run_on_adopted_schema(|postgres| async move {
        let client = postgres.client().await;
        let before = shape(&client).await;
        assert!(
            !before.iter().any(|line| {
                line.contains(" invalid")
                    || line.contains(" not ready")
                    || line.contains("replica identity")
                    || line.starts_with("inherits ")
            }),
            "the adopted schema holds these at their baseline values: {before:?}"
        );
        client
            .batch_execute(
                "UPDATE pg_index SET indisvalid = false
                     WHERE indexrelid = 'exi.account_corrections_pkey'::regclass;
                 ALTER TABLE exi.account_corrections REPLICA IDENTITY FULL;
                 ALTER TABLE exi.account_ledger REPLICA IDENTITY USING INDEX account_ledger_pkey;
                 CREATE TABLE exi.account_correction_children ()
                     INHERITS (exi.account_corrections);",
            )
            .await
            .unwrap();
        let after = shape(&client).await;
        assert!(
            after.iter().any(|line| {
                line.starts_with("index CREATE UNIQUE INDEX account_corrections_pkey")
                    && line.ends_with(" invalid")
            }),
            "the invalid index states its validity: {after:?}"
        );
        assert!(
            after.iter().any(|line| {
                line.starts_with("index CREATE UNIQUE INDEX account_ledger_pkey")
                    && line.ends_with(" replica identity")
            }),
            "the index states when it is its table's replica identity: {after:?}"
        );
        assert!(
            after
                .iter()
                .any(|line| line == "relation account_corrections kind r replica identity f"),
            "the table states its replica identity: {after:?}"
        );
        assert!(
            after
                .iter()
                .any(|line| line == "relation account_ledger kind r replica identity i"),
            "the table states its index-backed replica identity: {after:?}"
        );
        assert!(
            after
                .iter()
                .any(|line| line == "inherits account_correction_children account_corrections"),
            "the child states its parent: {after:?}"
        );
        let observation = FactStore::from_env(1).observe().await;
        assert!(
            observation.detail.contains("differs from EXI's baseline"),
            "a schema that differs in these properties is refused: {observation:?}"
        );
    });
}

// Rule: The rest; a migration waits a bounded time for a lock another session
// holds and then fails with that reason, so a booting EXI's stored-key load
// fails and its listener binds instead of waiting. Module/interface:
// FactStore's first connection while a session holds EXI's migration lock.
// Control: Postgres itself ended the wait, so no session queues behind the
// lock, and the next connection migrates once the lock is free.
#[test]
fn a_held_migration_lock_fails_the_migration_after_a_bounded_wait() {
    postgres_support::run(|postgres| async move {
        let holder = postgres.client().await;
        holder
            .batch_execute(&format!("BEGIN; {MIGRATION_LOCK}"))
            .await
            .unwrap();
        let started = tokio::time::Instant::now();
        let observation = FactStore::from_env(1).observe().await;
        let waited = started.elapsed();
        assert_eq!(observation.availability, FactStoreAvailability::Unavailable);
        assert!(
            observation
                .detail
                .contains("the migration waited longer than 5s for a lock another session holds"),
            "the store names the bound it hit: {}",
            observation.detail
        );
        assert!(
            waited < Duration::from_secs(15),
            "the wait is bounded: {waited:?}"
        );
        let observer = postgres.client().await;
        let waiters: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(waiters, 0, "no session still queues behind the lock");

        holder.batch_execute("COMMIT").await.unwrap();
        assert_eq!(
            FactStore::from_env(1).observe().await.availability,
            FactStoreAvailability::Available,
            "the next connection migrates"
        );
        assert_eq!(ledger(&observer).await, VERSIONS);
    });
}

// Rule: The rest; an EXI whose ledger records a version this build does not
// know, which a newer EXI applied, proceeds, because every EXI migration only
// adds. Module/interface: FactStore's first connection on a schema a newer
// EXI migrated. Control: it applies and changes nothing.
#[test]
fn an_older_build_proceeds_on_a_newer_schema() {
    postgres_support::run(|postgres| async move {
        let client = postgres.client().await;
        assert_eq!(
            FactStore::from_env(1).observe().await.availability,
            FactStoreAvailability::Available
        );
        client
            .batch_execute(
                "CREATE TABLE exi.added_by_a_newer_exi (id integer);
                 INSERT INTO exi.schema_version (version, applied_at) VALUES (3, now())",
            )
            .await
            .unwrap();
        let before = shape(&client).await;
        assert_eq!(
            FactStore::from_env(1).observe().await.availability,
            FactStoreAvailability::Available,
            "the older build serves the newer schema"
        );
        assert_eq!(ledger(&client).await, [1, 2, 3]);
        assert_eq!(shape(&client).await, before, "it changes nothing");
    });
}

fn binance(prefix: &str) -> v1::NamespacePrefix {
    prefix_at(v1::ExiVenue::Binance, prefix)
}

fn prefix_at(venue: v1::ExiVenue, prefix: &str) -> v1::NamespacePrefix {
    v1::NamespacePrefix {
        venue: venue as i32,
        prefix: prefix.into(),
    }
}

async fn register(
    instance: &Instance,
    namespace: &str,
    prefixes: &[v1::NamespacePrefix],
) -> Result<v1::NamespaceRegistration, v1::OperationFailure> {
    use v1::register_namespace_result::Outcome;
    match instance
        .handlers
        .register_namespace(tonic::Request::new(v1::RegisterNamespaceRequest {
            namespace: namespace.into(),
            prefixes: prefixes.to_vec(),
        }))
        .await
        .unwrap()
        .into_inner()
        .outcome
    {
        Some(Outcome::Registration(registration)) => Ok(registration),
        Some(Outcome::Failure(failure)) => Err(failure),
        None => panic!("a registration must answer"),
    }
}

async fn remove(
    instance: &Instance,
    namespace: &str,
    prefix: v1::NamespacePrefix,
) -> Result<v1::NamespaceRegistration, v1::OperationFailure> {
    use v1::remove_namespace_prefix_result::Outcome;
    match instance
        .handlers
        .remove_namespace_prefix(tonic::Request::new(v1::RemoveNamespacePrefixRequest {
            namespace: namespace.into(),
            prefix: Some(prefix),
        }))
        .await
        .unwrap()
        .into_inner()
        .outcome
    {
        Some(Outcome::Registration(registration)) => Ok(registration),
        Some(Outcome::Failure(failure)) => Err(failure),
        None => panic!("a removal must answer"),
    }
}

fn prefixes(registration: &v1::NamespaceRegistration) -> Vec<&str> {
    registration
        .prefixes
        .iter()
        .map(|prefix| prefix.prefix.as_str())
        .collect()
}

fn terminal(failure: &v1::OperationFailure) -> &v1::Problem {
    match &failure.failure {
        Some(v1::operation_failure::Failure::Terminal(terminal)) => {
            terminal.problem.as_ref().unwrap()
        }
        other => panic!("a terminal refusal is expected: {other:?}"),
    }
}

fn retryable(failure: &v1::OperationFailure) -> &v1::Problem {
    match &failure.failure {
        Some(v1::operation_failure::Failure::Retryable(retryable)) => {
            retryable.problem.as_ref().unwrap()
        }
        other => panic!("a retryable refusal is expected: {other:?}"),
    }
}

/// Every stored registration, as `venue prefix namespace`.
async fn stored_prefixes(client: &tokio_postgres::Client) -> Vec<String> {
    client
        .query(
            "SELECT format('%s %s %s', venue, prefix, namespace)
             FROM exi.namespace_prefixes ORDER BY venue, prefix",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The error id of a store EXI cannot use.
const FACT_STORE_UNAVAILABLE: u32 = 7_329;

// Rule: The logic EXI owns; registering is idempotent, a namespace's own
// prefixes may nest, another namespace's overlapping prefix on the same venue
// is refused with nothing written, and each prefix meets its venue's
// client-order-ID rule. Module/interface: ExecutionService RegisterNamespace
// -> NamespaceRegistry -> exi.namespace_prefixes. Controls: a repeat answers
// while a session holds the table's lock, so it contacts no store; a second
// EXI on the store loads what the first registered.
#[test]
fn registering_is_idempotent_and_refuses_another_namespaces_overlap() {
    postgres_support::run(|postgres| async move {
        let venue = Venue::start().await;
        let instance = venue.instance();
        let client = postgres.client().await;

        let first = register(
            &instance,
            "alpha",
            &[binance("bn_a1_"), binance("bn_a2_"), binance("bn_a1_")],
        )
        .await
        .expect("alpha registers its prefixes");
        assert_eq!(
            prefixes(&first),
            ["bn_a1_", "bn_a2_"],
            "a repeat is taken once"
        );
        assert_eq!(
            stored_prefixes(&client).await,
            ["binance bn_a1_ alpha", "binance bn_a2_ alpha"]
        );

        let locker = postgres.client().await;
        locker
            .batch_execute("BEGIN; LOCK TABLE exi.namespace_prefixes IN ACCESS EXCLUSIVE MODE")
            .await
            .unwrap();
        let again = tokio::time::timeout(
            Duration::from_secs(5),
            register(&instance, "alpha", &[binance("bn_a2_"), binance("bn_a1_")]),
        )
        .await
        .expect("registering again contacts no store")
        .expect("registering again is accepted");
        assert_eq!(again, first, "registering again changes nothing");
        locker.batch_execute("ROLLBACK").await.unwrap();

        let nested = register(&instance, "alpha", &[binance("bn_a1_X")])
            .await
            .expect("a namespace's own prefixes may nest");
        assert_eq!(prefixes(&nested), ["bn_a1_", "bn_a1_X", "bn_a2_"]);

        for (prefix, why) in [
            ("bn_a", "a prefix that contains alpha's"),
            ("bn_a1_BTC", "a prefix under alpha's"),
            ("bn_a1_", "alpha's own prefix"),
        ] {
            let failure = register(&instance, "beta", &[binance("bn_b1_"), binance(prefix)])
                .await
                .expect_err(why);
            let problem = terminal(&failure);
            assert!(
                problem.detail.contains("overlaps") && problem.detail.contains("alpha"),
                "{why} is refused: {}",
                problem.detail
            );
        }
        assert_eq!(
            stored_prefixes(&client).await.len(),
            3,
            "a refused registration writes none of its prefixes"
        );
        let beta = register(&instance, "beta", &[binance("bn_b1_")])
            .await
            .expect("a disjoint prefix is accepted");
        assert_eq!(prefixes(&beta), ["bn_b1_"]);

        let failure = register(
            &instance,
            "alpha",
            &[binance("bn_a1_"), prefix_at(v1::ExiVenue::Okx, "ok_a1")],
        )
        .await
        .expect_err("OKX accepts letters and digits only");
        assert!(
            terminal(&failure).detail.contains(
                "register_namespace_request.prefixes[1].prefix carries a character this venue does not accept"
            ),
            "{failure:?}"
        );
        let failure = register(
            &instance,
            "alpha",
            &[prefix_at(v1::ExiVenue::Kraken, "kra10123456789abcdef")],
        )
        .await
        .expect_err("Kraken accepts 18 bytes");
        assert!(
            terminal(&failure)
                .detail
                .contains("register_namespace_request.prefixes[0].prefix is 20 bytes"),
            "{failure:?}"
        );

        let other = venue.instance();
        assert_eq!(
            register(&other, "beta", &[binance("bn_b1_")]).await,
            Ok(beta),
            "a second EXI loads what the first registered"
        );
    });
}

// Rule: The logic EXI owns; a stored row for a venue this build does not
// implement is logged and left out, while two namespaces' overlapping stored
// prefixes fail the load and keep account calls waiting on that reason.
// Module/interface: NamespaceRegistry's load through CredentialAuthority's
// stored-key load, on rows written beside EXI. Control: the unknown venue's
// row stays stored.
#[test]
fn a_row_for_an_unknown_venue_is_left_out_and_an_overlap_fails_the_load() {
    postgres_support::run(|postgres| async move {
        let venue = Venue::start().await;
        let client = postgres.client().await;
        assert_eq!(
            FactStore::from_env(1).observe().await.availability,
            FactStoreAvailability::Available
        );
        client
            .batch_execute(
                "INSERT INTO exi.namespace_prefixes (venue, prefix, namespace) VALUES
                     ('retired-venue', 'eps-', 'epsilon'), ('binance', 'eps-', 'epsilon')",
            )
            .await
            .unwrap();
        let instance = venue.instance();
        instance
            .credentials
            .load_stored()
            .await
            .expect("an unknown venue's row does not fail the load");
        let epsilon = register(&instance, "epsilon", &[binance("eps-")])
            .await
            .expect("epsilon holds its prefix");
        assert_eq!(
            epsilon.prefixes,
            [binance("eps-")],
            "the unknown venue's row is left out"
        );
        assert_eq!(stored_prefixes(&client).await.len(), 2);

        client
            .batch_execute(
                "INSERT INTO exi.namespace_prefixes (venue, prefix, namespace)
                 VALUES ('binance', 'eps-1', 'delta')",
            )
            .await
            .unwrap();
        let successor = venue.instance();
        let error = successor
            .credentials
            .load_stored()
            .await
            .expect_err("an overlap fails the load");
        assert!(error.to_string().contains("overlaps"), "{error}");
        let waiting = match key_information(&successor).await.outcome {
            Some(v1::get_api_key_information_result::Outcome::Failure(failure)) => failure,
            other => panic!("account calls wait on the load's reason: {other:?}"),
        };
        let problem = retryable(&waiting);
        assert_eq!(problem.error_id, FACT_STORE_UNAVAILABLE);
        assert!(problem.detail.contains("overlaps"), "{}", problem.detail);
        let failure = register(&successor, "epsilon", &[binance("eps-")])
            .await
            .expect_err("no registration changes while the load fails");
        assert!(
            terminal(&failure).detail.contains("overlaps"),
            "{failure:?}"
        );
    });
}

// Rule: The logic EXI owns; a removal is refused while EXI holds an open order
// under the prefix that no shorter prefix of the namespace covers, refused as
// retryable naming the account while its picture has no first correction, and
// refused for another namespace's prefix; a prefix nobody holds is removed
// with nothing changed. Module/interface:
// ExecutionService RemoveNamespacePrefix -> NamespaceRegistry -> the account
// picture of a private source's correction round and user stream. Control:
// once the stream cancels the order, the same removal is accepted.
#[test]
fn removal_waits_for_a_picture_and_refuses_an_open_order_under_the_prefix() {
    postgres_support::run(|postgres| async move {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders(&format!("[{FUTURES_ORDER_ROW}]"));
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        register(&instance, "desk", &[binance("web_"), binance("web2_")])
            .await
            .unwrap();
        register(&instance, "beta", &[binance("bn_b1_")])
            .await
            .unwrap();

        let failure = remove(&instance, "desk", binance("web2_"))
            .await
            .expect_err("no picture can tell yet");
        assert!(
            retryable(&failure).detail.contains(
                "the picture of account postgres-case at binance has not completed its first correction"
            ),
            "{failure:?}"
        );

        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        corrected_open_orders(&instance, scope(), None, 0).await;
        let resting = corrected_open_orders(&instance, futures_scope(), None, 0).await;
        assert_eq!(order_ids(&resting), ["41"]);

        let failure = remove(&instance, "desk", binance("web_"))
            .await
            .expect_err("an open order lies under the prefix");
        let detail = &terminal(&failure).detail;
        assert!(
            detail.contains("open order 41") && detail.contains("web_resting41"),
            "the refusal names the order: {detail}"
        );
        let failure = remove(&instance, "beta", binance("web_"))
            .await
            .expect_err("another namespace's prefix");
        assert!(
            terminal(&failure).detail.contains("held by namespace desk"),
            "{failure:?}"
        );
        let unchanged = remove(&instance, "beta", binance("bn_b2_"))
            .await
            .expect("a prefix nobody holds is removed with nothing changed");
        assert_eq!(prefixes(&unchanged), ["bn_b1_"]);
        let without = remove(&instance, "desk", binance("web2_"))
            .await
            .expect("no open order lies under the other prefix");
        assert_eq!(prefixes(&without), ["web_"]);

        send_futures_event(&venue, &resting_order_event(41, "CANCELED")).await;
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        while !open_orders(
            &instance,
            futures_scope(),
            picture_context(None, false),
            None,
        )
        .await
        .orders
        .is_empty()
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the stream's cancel applies"
            );
            tokio::task::yield_now().await;
        }
        let removed = remove(&instance, "desk", binance("web_"))
            .await
            .expect("no open order lies under the prefix now");
        assert!(removed.prefixes.is_empty());
        assert_eq!(
            stored_prefixes(&postgres.client().await).await,
            ["binance bn_b1_ beta"]
        );

        stop.send(true).unwrap();
        assert_eq!(worker.await.unwrap(), Ok(()));
    });
}

// Rule: The logic EXI owns; a prefix cannot be registered to a namespace when
// the record attributes a client order ID under it to another namespace.
// Module/interface: RegisterNamespace -> the record check inside the register
// transaction, after RemoveNamespacePrefix. Controls: the owner registers the
// prefix again, and a foreign row holds no prefix.
#[test]
fn a_prefix_the_record_attributes_to_another_namespace_cannot_move() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        let instance = venue.instance();
        instance.credentials.load_stored().await.unwrap();
        register(&instance, "alpha", &[binance("bn_a1_")])
            .await
            .unwrap();
        let mut foreign = fill(1, "web_42", "foreign");
        foreign.exchange_order_id = "order-2".into();
        for value in [fill(0, ALPHA_ID, "alpha"), foreign] {
            instance
                .store
                .record_execution(&scope(), &value, &observed())
                .await
                .unwrap();
        }
        let removed = remove(&instance, "alpha", binance("bn_a1_"))
            .await
            .expect("no account holds an open order");
        assert!(removed.prefixes.is_empty());

        let failure = register(&instance, "beta", &[binance("bn_a1_")])
            .await
            .expect_err("the record attributes the prefix's IDs to alpha");
        let detail = &terminal(&failure).detail;
        assert!(
            detail.contains(ALPHA_ID) && detail.contains("namespace alpha"),
            "the refusal names the recorded attribution: {detail}"
        );
        register(&instance, "alpha", &[binance("bn_a1_")])
            .await
            .expect("the owner registers its prefix again");
        register(&instance, "desk", &[binance("web_")])
            .await
            .expect("a foreign row holds no prefix");
    });
}

// Rule: Commands; every client order ID a command carries must start with one
// of the caller's registered prefixes at the venue, or, for a caller naming the
// foreign namespace, with none. On a fresh store nothing is registered, so a
// consumer's command under its own ID is refused as invalid until it
// registers. Module/interface: ExecutionService CancelOrder by client order ID
// -> ExecutionRuntime's namespace check over the registrations. Controls: the
// same cancel is sent once the prefix is registered, and a foreign caller is
// refused the registered ID.
#[test]
fn a_command_outside_the_callers_registered_prefixes_is_refused() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        let cancel = |namespace: &str| {
            let namespace = namespace.to_owned();
            let handlers = &instance.handlers;
            async move {
                handlers
                    .cancel_order(tonic::Request::new(v1::CancelOrderRequest {
                        mutation: Some(v1::MutationIdentity {
                            command_id: format!("cancel-{namespace}"),
                            namespace: Some(namespace.clone()),
                            context: Some(Box::new(v1::ExecutionContext {
                                account: scope().account,
                                namespace,
                            })),
                        }),
                        order: Some(v1::OrderSelector {
                            account_scope: Some(scope()),
                            instrument: Some(instrument()),
                            order_id: Some(v1::order_selector::OrderId::ClientOrderId(
                                ALPHA_ID.into(),
                            )),
                        }),
                    }))
                    .await
                    .unwrap()
                    .into_inner()
            }
        };
        let outside = |result: &v1::CancelOrderResult| match &result.outcome {
            Some(v1::cancel_order_result::Outcome::Failure(failure)) => matches!(
                &failure.failure,
                Some(v1::operation_failure::Failure::Terminal(terminal))
                    if terminal.problem.as_ref().is_some_and(|problem| {
                        problem.detail.contains("belongs to another namespace")
                    })
            ),
            _ => false,
        };

        let unregistered = cancel("alpha").await;
        assert!(
            outside(&unregistered),
            "a command before its prefix is registered is refused: {unregistered:?}"
        );
        register_case_prefixes(&instance).await;
        let registered = cancel("alpha").await;
        assert!(
            !outside(&registered),
            "the owner's command passes once its prefix is registered: {registered:?}"
        );
        let foreign = cancel("foreign").await;
        assert!(
            outside(&foreign),
            "a foreign caller is refused an ID under a registered prefix: {foreign:?}"
        );
    });
}

// Two resting Spot orders of one OCO list. The first cancel answers with the
// list object, which cancels both; the second then answers that the venue holds
// no such order until the order is read.
const SWEEP_ORDER_1: &str = r#"{"symbol":"BTCUSDT","orderId":71,"clientOrderId":"bn_a1_sweep_71","price":"100","origQty":"0.001","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","timeInForce":"GTC","type":"LIMIT","side":"BUY","time":1767225600000,"updateTime":1767225600000,"isWorking":true}"#;
const SWEEP_ORDER_2: &str = r#"{"symbol":"BTCUSDT","orderId":72,"clientOrderId":"bn_a1_sweep_72","price":"100","origQty":"0.001","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","timeInForce":"GTC","type":"LIMIT","side":"BUY","time":1767225600000,"updateTime":1767225600000,"isWorking":true}"#;
const SWEEP_ORDER_2_CANCELED: &str = r#"{"symbol":"BTCUSDT","orderId":72,"clientOrderId":"bn_a1_sweep_72","price":"100","origQty":"0.001","executedQty":"0","cummulativeQuoteQty":"0","status":"CANCELED","timeInForce":"GTC","type":"LIMIT","side":"BUY","time":1767225600000,"updateTime":1767225601000,"isWorking":false}"#;

/// The documented answer to cancelling one order of the list, stating the
/// order list object and every leg's report.
const SWEEP_CANCEL_LIST_ANSWER: &str = r#"{"orderListId":99,"contingencyType":"OCO","listStatusType":"ALL_DONE","listOrderStatus":"ALL_DONE","listClientOrderId":"bn_a1_sweep_list","transactionTime":1767225601000,"symbol":"BTCUSDT","orders":[{"symbol":"BTCUSDT","orderId":71,"clientOrderId":"bn_a1_sweep_71"},{"symbol":"BTCUSDT","orderId":72,"clientOrderId":"bn_a1_sweep_72"}],"orderReports":[{"symbol":"BTCUSDT","origClientOrderId":"bn_a1_sweep_71","orderId":71,"orderListId":99,"clientOrderId":"bn_a1_sweep_cancel","transactTime":1767225601000,"price":"100","origQty":"0.001","executedQty":"0","cummulativeQuoteQty":"0","status":"CANCELED","timeInForce":"GTC","type":"LIMIT","side":"BUY"},{"symbol":"BTCUSDT","origClientOrderId":"bn_a1_sweep_72","orderId":72,"orderListId":99,"clientOrderId":"bn_a1_sweep_cancel","transactTime":1767225601000,"price":"100","origQty":"0.001","executedQty":"0","cummulativeQuoteQty":"0","status":"CANCELED","timeInForce":"GTC","type":"LIMIT","side":"BUY"}]}"#;

// Rule: Commands and Tracking; a namespace cancel-all answers an order the
// venue cancelled as part of an open list even though that order's own cancel
// answers that the venue holds no such order, after one identity read states
// the cancelled order. Module/interface: ExecutionService CancelAllOrders ->
// Binance's per-order cancel answers and its order read. Control: the first
// order's cancel answer is the list object, and the sibling's is -2011.
#[test]
fn a_namespace_cancel_all_answers_a_list_sibling_after_reading_it() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        register_case_prefixes(&instance).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        venue.answer_rows(&format!("[{SWEEP_ORDER_1},{SWEEP_ORDER_2}]"), "[]");
        let resting = corrected_open_orders(&instance, scope(), Some("alpha"), 0).await;
        assert_eq!(
            order_ids(&resting),
            ["71", "72"],
            "the picture holds both legs of the open list"
        );
        venue.answer_spot_cancel(200, SWEEP_CANCEL_LIST_ANSWER);
        venue.answer_spot_cancel(400, r#"{"code":-2011,"msg":"Unknown order sent."}"#);
        venue.add_spot_order(72, SWEEP_ORDER_2_CANCELED.into());

        let answered = instance
            .handlers
            .cancel_all_orders(tonic::Request::new(v1::CancelAllOrdersRequest {
                mutation: Some(v1::MutationIdentity {
                    namespace: Some("alpha".into()),
                    command_id: "namespace-cancel-all-once".into(),
                    context: Some(Box::new(v1::ExecutionContext {
                        account: scope().account,
                        namespace: "alpha".into(),
                    })),
                }),
                account_scope: Some(scope()),
                instrument: Some(instrument()),
                whole_account: Some(false),
            }))
            .await
            .unwrap()
            .into_inner();
        let Some(v1::cancel_all_orders_result::Outcome::Canceled(success)) = answered.outcome
        else {
            panic!("the namespace cancel-all must answer its orders: {answered:?}");
        };
        let orders: Vec<(String, Option<i32>)> = success
            .results
            .iter()
            .map(|result| {
                result.validate_contract().expect("every result validates");
                let Some(v1::cancel_order_result::Outcome::Canceled(canceled)) = &result.outcome
                else {
                    panic!("every selected order is answered as cancelled: {result:?}")
                };
                let order = canceled.order.as_ref().expect("a cancelled order");
                (
                    order
                        .order
                        .as_ref()
                        .and_then(|order| order.exchange_order_id.clone())
                        .expect("the cancelled order's exchange ID"),
                    order.terminal_reason,
                )
            })
            .collect();
        assert_eq!(
            orders,
            [
                (
                    "71".to_owned(),
                    Some(v1::TerminalOrderReason::Canceled as i32)
                ),
                (
                    "72".to_owned(),
                    Some(v1::TerminalOrderReason::Canceled as i32)
                ),
            ],
            "the sweep answers both list legs cancelled"
        );
        assert!(
            success.results[0].identity_reads.is_empty(),
            "the first leg's list answer needs no read"
        );
        assert_eq!(
            success.results[1].identity_reads.len(),
            1,
            "the sibling's answer is the venue's read: {success:?}"
        );
        assert!(success.results[1].record_problem.is_none());

        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

// Rule: Tracking; EXI labels each fact from its client order ID against the
// registrations it holds when it records the fact. A fact recorded before the
// ID's prefix is registered is foreign; a later fact about the same order
// carries the owner and the order's row takes it; a stored foreign fill the
// venue delivers again is recorded with the owner. Module/interface:
// FactStore upsert_venue_order and record_execution under the store's
// registrations, read back from the exi tables. Control: the order update
// recorded before the registration keeps its foreign label.
#[test]
fn a_fact_before_registration_is_foreign_and_a_later_one_carries_the_owner() {
    postgres_support::run(|_postgres| async move {
        let (client, connection) = tokio_postgres::connect(
            &std::env::var("DATABASE_URL").unwrap(),
            tokio_postgres::NoTls,
        )
        .await
        .unwrap();
        let connection = tokio::spawn(connection);
        let labels = |sql: &'static str| {
            let client = &client;
            async move {
                client
                    .query(sql, &[&ALPHA_ID])
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| row.get::<_, String>(0))
                    .collect::<Vec<_>>()
            }
        };
        let order_row = "SELECT namespace FROM exi.orders WHERE client_order_id = $1";
        let updates = "SELECT format('%s %s', venue_status, namespace) FROM exi.order_updates
             WHERE client_order_id = $1 ORDER BY venue_status";
        let fills = "SELECT namespace FROM exi.executions WHERE client_order_id = $1";

        let store = FactStore::from_env(1);
        store
            .upsert_venue_order(&order(ALPHA_ID, "order-1"), &observed())
            .await
            .unwrap();
        let mut unattributed_fill = fill(0, ALPHA_ID, "");
        unattributed_fill.namespace = None;
        store
            .record_execution(&scope(), &unattributed_fill, &observed())
            .await
            .unwrap();
        assert_eq!(labels(order_row).await, ["foreign"]);
        assert_eq!(labels(fills).await, ["foreign"]);

        store.namespaces().replace(case_registrations());
        let mut filled = order(ALPHA_ID, "order-1");
        filled.state = v1::OrderState::Terminal as i32;
        filled.terminal_reason = Some(v1::TerminalOrderReason::Filled as i32);
        filled.terminal_time_absence = Some(v1::TerminalTimeAbsence::NativeNotProvided as i32);
        filled.venue_status = Some("FILLED".into());
        filled.executed_quantity = Some(decimal("0.0000000000000001"));
        store
            .upsert_venue_order(&filled, &observed())
            .await
            .unwrap();
        store
            .record_execution(&scope(), &unattributed_fill, &observed())
            .await
            .unwrap();
        assert_eq!(
            labels(order_row).await,
            ["alpha"],
            "the order's row takes the later fact's owner"
        );
        assert_eq!(
            labels(updates).await,
            ["FILLED alpha", "NEW foreign"],
            "each order fact keeps the label it was recorded with"
        );
        assert_eq!(
            labels(fills).await,
            ["alpha"],
            "the fill delivered again is recorded with its owner"
        );
        drop(client);
        connection.await.unwrap().unwrap();
    });
}

// Rule: Tracking; a later fact that states no client order ID does not move a
// known order into the foreign namespace. The order keeps the namespace its
// client ID names, and a fact that first states an ID on a row that has none
// gives the row that ID and its owner. Module/interface: FactStore
// upsert_venue_order under the store's registrations, read back from
// exi.orders. Control: an order EXI knows only by its venue ID stays foreign.
#[test]
fn a_later_fact_without_a_client_id_keeps_the_known_orders_owner() {
    postgres_support::run(|_postgres| async move {
        let (client, connection) = tokio_postgres::connect(
            &std::env::var("DATABASE_URL").unwrap(),
            tokio_postgres::NoTls,
        )
        .await
        .unwrap();
        let connection = tokio::spawn(connection);
        let labels = |sql: &'static str, id: &'static str| {
            let client = &client;
            async move {
                client
                    .query(sql, &[&id])
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| row.get::<_, String>(0))
                    .collect::<Vec<_>>()
            }
        };
        let row =
            "SELECT format('%s %s', namespace, client_order_id) FROM exi.orders WHERE exchange_order_id = $1";
        let updates = "SELECT format('%s %s', venue_status, namespace) FROM exi.order_updates WHERE exchange_order_id = $1 ORDER BY venue_status";

        let store = registered_store(1);
        store
            .upsert_venue_order(&order(ALPHA_ID, "order-1"), &observed())
            .await
            .unwrap();
        let mut later = order("", "order-1");
        later.order.as_mut().unwrap().client_order_id = None;
        later.venue_status = Some("LATER".into());
        later.source_time = Some(time(1, v1::TimestampKind::SourceEvent));
        store.upsert_venue_order(&later, &observed()).await.unwrap();
        assert_eq!(
            labels(row, "order-1").await,
            [format!("alpha {ALPHA_ID}")],
            "the known order keeps its client ID and owner"
        );
        assert_eq!(
            labels(updates, "order-1").await,
            ["LATER foreign", "NEW alpha"],
            "each order fact keeps the label it was recorded with"
        );

        // A fact that first states an ID gives the row that ID and its owner.
        let second = "bn_a1_BTCUSDT_t0000000000000002";
        let mut unnamed = order("", "order-2");
        unnamed.order.as_mut().unwrap().client_order_id = None;
        store
            .upsert_venue_order(&unnamed, &observed())
            .await
            .unwrap();
        assert_eq!(labels(row, "order-2").await, ["foreign "]);
        let mut named = order(second, "order-2");
        named.venue_status = Some("LATER".into());
        named.source_time = Some(time(1, v1::TimestampKind::SourceEvent));
        store.upsert_venue_order(&named, &observed()).await.unwrap();
        assert_eq!(
            labels(row, "order-2").await,
            [format!("alpha {second}")],
            "a row that stated no client ID takes the later fact's ID and owner"
        );
        drop(client);
        connection.await.unwrap().unwrap();
    });
}

// Rule: The logic EXI owns, namespace registration; while the store is
// unreachable an EXI that serves accounts answers every account-resolving call
// with the store's unavailability and serves its public paths, and once the
// store answers the stored key is served and its source starts with a
// correction.
// Module/interface: CredentialAuthority's stored-key load, ExecutionService,
// AdministrationService and CatalogService on a stopped Postgres. Control: an
// EXI with no store keeps its typed not-declared refusal.
#[test]
fn account_calls_wait_for_the_store_while_public_paths_serve() {
    postgres_support::run(|postgres| async move {
        let venue = Venue::start().await;
        venue.answer_rows(&format!("[{ORDER_ROW}]"), "[]");
        let first = venue.instance();
        apply(&first, &venue.request(0)).await;
        register_case_prefixes(&first).await;
        drop(first);

        postgres.stop();
        let successor = venue.instance();
        assert!(
            successor.credentials.load_stored().await.is_err(),
            "the boot's load fails while the store is down"
        );
        let waiting = |failure: &v1::OperationFailure| {
            let problem = retryable(failure);
            assert_eq!(problem.error_id, FACT_STORE_UNAVAILABLE, "{problem:?}");
        };
        match key_information(&successor).await.outcome {
            Some(v1::get_api_key_information_result::Outcome::Failure(failure)) => {
                waiting(&failure);
            }
            other => panic!("an account read waits for the store: {other:?}"),
        }
        let configuration = successor
            .handlers
            .get_account_configuration(tonic::Request::new(v1::GetAccountConfigurationRequest {
                context: Some(context(None)),
                account_scope: Some(futures_scope()),
                instrument: None,
            }))
            .await
            .unwrap()
            .into_inner();
        match configuration.outcome {
            Some(v1::get_account_configuration_result::Outcome::Failure(failure)) => {
                waiting(&failure);
            }
            other => panic!("an account configuration read waits for the store: {other:?}"),
        }
        let Err(status) = successor
            .handlers
            .stream_private_events(tonic::Request::new(v1::SubscribePrivateStreamRequest {
                context: Some(context(None)),
                account: scope().account,
                scopes: vec![v1::PrivateStreamScope {
                    wallet: v1::WalletKind::Spot as i32,
                    market_type: v1::MarketType::Spot as i32,
                }],
                additional_event_kinds: Vec::new(),
            }))
            .await
        else {
            panic!("a private stream waits for the store");
        };
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
        waiting(
            &register(&successor, "alpha", &[binance("bn_a1_")])
                .await
                .expect_err("a registration needs the store"),
        );
        let catalog = successor
            .handlers
            .get_catalog_state(tonic::Request::new(v1::GetCatalogStateRequest::default()))
            .await
            .expect("the public catalog path serves")
            .into_inner();
        assert!(!catalog.scopes.is_empty());
        assert!(
            successor
                .handlers
                .stream_transport_facts(tonic::Request::new(
                    v1::StreamTransportFactsRequest::default()
                ))
                .await
                .is_ok(),
            "the transport-fact stream opens"
        );

        postgres.start();
        successor
            .credentials
            .load_stored()
            .await
            .expect("the supervised load succeeds once the store answers");
        assert!(
            matches!(
                key_information(&successor).await.outcome,
                Some(v1::get_api_key_information_result::Outcome::Information(_))
            ),
            "the stored key is served"
        );
        let (stop, worker) = start_private_worker(&successor, v1::ExiVenue::Binance);
        assert_eq!(
            order_ids(&corrected_open_orders(&successor, scope(), Some("alpha"), 0).await),
            ["21"],
            "the source starts with a correction"
        );
        stop.send(true).unwrap();
        assert_eq!(worker.await.unwrap(), Ok(()));

        std::env::remove_var("DATABASE_URL");
        let public = venue.instance();
        let failure = register(&public, "alpha", &[binance("bn_a1_")])
            .await
            .expect_err("an EXI with no store holds no registration");
        assert!(
            retryable(&failure)
                .detail
                .contains("DATABASE_URL is not configured"),
            "{failure:?}"
        );
        match key_information(&public).await.outcome {
            Some(v1::get_api_key_information_result::Outcome::Failure(failure)) => assert!(
                matches!(
                    failure.failure,
                    Some(v1::operation_failure::Failure::Unsupported(_))
                ),
                "an EXI with no store refuses as not declared: {failure:?}"
            ),
            other => panic!("an EXI with no store refuses the account: {other:?}"),
        }
    });
}

/// The running clock, in milliseconds.
fn now_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// The USD-M `ORDER_TRADE_UPDATE` that fills order `1_000 + index` with trade
/// `1_000 + index`, and the `userTrades` row in which the venue states the same
/// trade. Both carry the running clock less two seconds: a correction reads
/// the venue from the newest recorded fill up to the running clock, and a fill
/// recorded at the running clock is newer than each of them by more than the
/// read's one-second overlap.
fn filled_trade(index: usize) -> (String, i64, String) {
    filled_trade_at(index, now_ms() - 2_000)
}

/// The filled trade `index` as `filled_trade` states it, at venue time
/// `now_ms`.
fn filled_trade_at(index: usize, now_ms: i64) -> (String, i64, String) {
    let id = 1_000 + index;
    (
        format!(
            r#"{{"e":"ORDER_TRADE_UPDATE","E":{now_ms},"T":{now_ms},"o":{{"s":"BTCUSDT","c":"web_filled{id}","S":"BUY","o":"LIMIT","f":"GTC","q":"0.001","p":"50000","ap":"50000","x":"TRADE","X":"FILLED","i":{id},"l":"0.001","z":"0.001","L":"50000","n":"0.02","N":"USDT","T":{now_ms},"t":{id},"m":false,"rp":"0","ps":"BOTH","R":false}}}}"#
        ),
        now_ms,
        format!(
            r#"{{"symbol":"BTCUSDT","id":{id},"orderId":{id},"side":"BUY","price":"50000","qty":"0.001","realizedPnl":"0","marginAsset":"USDT","quoteQty":"50","commission":"0.02","commissionAsset":"USDT","time":{now_ms},"positionSide":"BOTH","buyer":true,"maker":false}}"#
        ),
    )
}

/// Add the filled trade `index` at venue time `time_ms` to the venue's history
/// as `row`, and the order it fills, so the venue answers a read of either.
fn add_filled_trade(venue: &Venue, index: usize, time_ms: i64, row: String) {
    let id = 1_000 + index;
    venue.add_futures_trade(time_ms, row);
    venue.add_futures_order(
        i64::try_from(id).unwrap(),
        format!(
            r#"{{"symbol":"BTCUSDT","orderId":{id},"clientOrderId":"web_filled{id}","price":"50000","origQty":"0.001","executedQty":"0.001","cumQuote":"50","status":"FILLED","timeInForce":"GTC","type":"LIMIT","side":"BUY","positionSide":"BOTH","reduceOnly":false,"time":{time_ms},"updateTime":{time_ms}}}"#
        ),
    );
}

/// Send `trades` filled trades from `first` during an outage, each also in the
/// venue's trade history. The user stream buffers 16 frames, so frames go out
/// in eights and each eight is published, as a fill and an order update each,
/// before the next.
async fn send_filled_trades(
    venue: &Venue,
    published: &std::sync::atomic::AtomicUsize,
    first: usize,
    trades: usize,
) {
    let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
    let before = published.load(std::sync::atomic::Ordering::Relaxed);
    let end = first + trades;
    for start in (first..end).step_by(8) {
        let stop = (start + 8).min(end);
        for index in start..stop {
            let (frame, time_ms, row) = filled_trade(index);
            add_filled_trade(venue, index, time_ms, row);
            send_futures_event(venue, &frame).await;
        }
        let expected = before + 2 * (stop - first);
        while published.load(std::sync::atomic::Ordering::Relaxed) < expected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "every filled trade is published"
            );
            tokio::task::yield_now().await;
        }
    }
}
/// The private events published on the futures wallet so far, counted as
/// they arrive.
async fn published_futures_events(instance: &Instance) -> Arc<std::sync::atomic::AtomicUsize> {
    let mut stream = instance
        .handlers
        .stream_private_events(tonic::Request::new(v1::SubscribePrivateStreamRequest {
            context: Some(context(None)),
            account: scope().account,
            scopes: vec![v1::PrivateStreamScope {
                wallet: v1::WalletKind::Futures as i32,
                market_type: v1::MarketType::Futures as i32,
            }],
            additional_event_kinds: Vec::new(),
        }))
        .await
        .unwrap()
        .into_inner();
    let published = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = Arc::clone(&published);
    tokio::spawn(async move {
        while let Some(Ok(item)) = stream.next().await {
            if matches!(item.item, Some(v1::private_stream_item::Item::Event(_))) {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    });
    published
}

/// One query on the case database.
async fn query_case(sql: &str) -> Vec<tokio_postgres::Row> {
    let (client, connection) = tokio_postgres::connect(
        &std::env::var("DATABASE_URL").unwrap(),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    let connection = tokio::spawn(connection);
    let rows = client.query(sql, &[]).await.unwrap();
    connection.abort();
    rows
}

/// The case database's executions, in the order the store wrote them.
async fn written_trades() -> Vec<String> {
    query_case("SELECT trade_id FROM exi.executions ORDER BY xmin::text::bigint")
        .await
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The case database's terminal orders.
async fn terminal_orders() -> i64 {
    query_case("SELECT count(*) FROM exi.orders WHERE state = 'TERMINAL'").await[0].get(0)
}

/// Write the filled trade before an outage and wait until the source's first
/// round has finished, so the only round after the outage is one the case
/// asks for. Answers the count of private events published from then on.
async fn trade_before_an_outage(
    venue: &Venue,
    instance: &Instance,
) -> Arc<std::sync::atomic::AtomicUsize> {
    let (frame, time_ms, row) = filled_trade(0);
    add_filled_trade(venue, 0, time_ms, row);
    send_futures_event(venue, &frame).await;
    let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
    while written_trades().await.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the fill before the outage is written"
        );
        tokio::task::yield_now().await;
    }
    corrected_open_orders(instance, futures_scope(), None, 0).await;
    published_futures_events(instance).await
}

/// Record, through a store of the case's own, a fill of the outage trades'
/// instrument stated at the running clock, as a placement reply records one.
async fn record_newer_fill() {
    let mut newer = fill(0, "web_newer", "beta");
    newer.trade_id = "newer".into();
    newer.exchange_order_id = "newer".into();
    newer.instrument = Some(futures_instrument());
    newer.transact_time = Some(v1::Timestamp {
        epoch_value: now_ms(),
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceTransaction as i32,
    });
    assert!(
        FactStore::from_env(1)
            .record_execution(&futures_scope(), &newer, &observed())
            .await
            .unwrap(),
        "the newer fill is recorded"
    );
}

/// What a case observed through an outage.
struct Outage {
    /// The executions, in the order the store wrote them.
    written: Vec<String>,
    /// The source's record problem, read during the outage.
    problem: Option<v1::Problem>,
}

/// Write one filled trade, stop Postgres, send `trades` filled trades on the
/// account's USD-M user stream, then start Postgres again, record a newer fill
/// when `newer_fill` asks for one, and read the venue fresh once: that one
/// correction flushes the source's queue and reads the instruments the queue
/// could not hold.
async fn trades_through_an_outage(
    postgres: &postgres_support::Postgres,
    trades: usize,
    newer_fill: bool,
) -> Outage {
    let venue = Venue::start().await;
    venue.answer_futures_open_orders("[]");
    let instance = venue.instance();
    apply(&instance, &venue.request(0)).await;
    let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
    let published = trade_before_an_outage(&venue, &instance).await;
    postgres.stop();
    send_filled_trades(&venue, &published, 1, trades).await;
    let problem = open_orders(
        &instance,
        futures_scope(),
        picture_context(None, false),
        None,
    )
    .await
    .freshness
    .and_then(|freshness| freshness.record_problem);
    postgres.start();
    if newer_fill {
        record_newer_fill().await;
    }
    // A venue-fresh read waits for a correction of its own: one round, which
    // flushes the queue before it reads the venue.
    corrected_open_orders(&instance, futures_scope(), None, 0).await;
    let written = written_trades().await;
    stop.send(true).unwrap();
    assert_eq!(
        worker.await.unwrap(),
        Ok(()),
        "the private account worker stops"
    );
    Outage { written, problem }
}

// Rule: a fact the store did not answer for is written again at its source's
// next correction, in the order it arrived (implementation/streams.md); 1,024
// facts stay under the pending cap. Module/interfaces: a USD-M user stream
// during a Postgres outage -> the source's pending queue -> the correction's
// flush -> exi.executions and exi.orders. Control: the fill written before
// the outage keeps its place ahead of the flushed ones.
#[test]
fn queued_facts_flush_in_order_after_an_outage() {
    postgres_support::run(|postgres| async move {
        // Each filled trade is a fill and an order update: 1,024 facts.
        let trades = 512;
        let expected: Vec<String> = (0..=trades)
            .map(|index| (1_000 + index).to_string())
            .collect();
        assert_eq!(
            trades_through_an_outage(&postgres, trades, false)
                .await
                .written,
            expected,
            "every queued fill is written, in the order it arrived"
        );
    });
}

// Rule: a source queues at most 4,096 fills; a fill past that cap is counted
// on the source's status, which names the oldest such fill, and its
// instrument is read again at the next correction from the fill's own time,
// even when a newer fill of it was recorded meanwhile, so the record gains the
// fill from the venue in that one round, which flushes the queue before it
// reads. Order updates are never capped (implementation/streams.md,
// governance § Tracking).
// Module/interfaces: a USD-M user stream during a Postgres outage -> the
// pending cap -> the source status -> a fill recorded by another writer -> the
// correction's flush and fills read -> exi.executions and exi.orders. Control:
// each fill is recorded once, so a fill the venue read supplies again is not a
// second execution, and the newer fill stays.
#[test]
fn a_fill_past_the_pending_cap_is_read_again_from_the_venue() {
    postgres_support::run(|postgres| async move {
        let trades = 4_096 + 4;
        let outage = trades_through_an_outage(&postgres, trades, true).await;
        let detail = outage
            .problem
            .map(|problem| problem.detail)
            .unwrap_or_default();
        assert!(
            detail.starts_with(
                "4 facts the store did not answer for were not queued, the oldest fill 5097 of \
                 order 5097 on instrument://binance/futures/BTCUSDT;"
            ),
            "the source reports the fills past the cap and names the oldest: {detail}"
        );
        assert_eq!(
            terminal_orders().await,
            i64::try_from(trades + 1).unwrap(),
            "every order update is written"
        );
        // A fill the venue read repeats can take an enrichment that rewrites
        // its row, so the comparison is by trade, not by write order.
        let mut written = outage.written;
        written.sort();
        let missing: Vec<String> = (0..=trades)
            .map(|index| (1_000 + index).to_string())
            .filter(|trade| written.binary_search(trade).is_err())
            .collect();
        assert!(
            missing.is_empty(),
            "every fill is written; missing {missing:?}"
        );
        assert!(
            written.binary_search(&"newer".to_owned()).is_ok(),
            "the newer fill stays"
        );
        assert_eq!(written.len(), trades + 2, "each fill is written once");
    });
}

/// The account's private worker on a loopback venue, with one filled trade
/// written and its source's first round finished.
struct PastCap {
    venue: Venue,
    instance: Instance,
    stop: tokio::sync::watch::Sender<bool>,
    worker: tokio::task::JoinHandle<Result<(), exi_gateway::WorkerFailure>>,
    published: Arc<std::sync::atomic::AtomicUsize>,
}

/// The trade index of the one fill `PastCap::overflow_at` sends past the cap:
/// trade and order 5097.
const PAST_CAP: usize = 4_096 + 1;

impl PastCap {
    async fn start() -> Self {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders("[]");
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        let published = trade_before_an_outage(&venue, &instance).await;
        Self {
            venue,
            instance,
            stop,
            worker,
            published,
        }
    }

    /// Stop Postgres, queue 4,096 filled trades, then send one more, stated
    /// at venue time `time_ms` and added to the venue's history only then, as
    /// `history` writes its row, so its fill goes past the cap. Answers the
    /// source's record problem.
    async fn overflow_at(
        &self,
        postgres: &postgres_support::Postgres,
        time_ms: i64,
        history: impl FnOnce(String) -> String,
    ) -> String {
        self.queue_to_the_cap(postgres).await;
        self.send_past_cap(time_ms, history).await
    }

    /// Stop Postgres and queue 4,096 filled trades.
    async fn queue_to_the_cap(&self, postgres: &postgres_support::Postgres) {
        postgres.stop();
        send_filled_trades(&self.venue, &self.published, 1, PAST_CAP - 1).await;
    }

    /// Send the filled trade past the cap, as `overflow_at` does.
    async fn send_past_cap(&self, time_ms: i64, history: impl FnOnce(String) -> String) -> String {
        let before = self.published.load(std::sync::atomic::Ordering::Relaxed);
        let (frame, time_ms, row) = filled_trade_at(PAST_CAP, time_ms);
        add_filled_trade(&self.venue, PAST_CAP, time_ms, history(row));
        send_futures_event(&self.venue, &frame).await;
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        while self.published.load(std::sync::atomic::Ordering::Relaxed) < before + 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the filled trade past the cap is published"
            );
            tokio::task::yield_now().await;
        }
        self.source_problem().await.unwrap_or_default()
    }

    /// The record problem of the source-level read.
    async fn source_problem(&self) -> Option<String> {
        open_orders(
            &self.instance,
            futures_scope(),
            picture_context(None, false),
            None,
        )
        .await
        .freshness
        .and_then(|freshness| freshness.record_problem)
        .map(|problem| problem.detail)
    }

    /// The instrument's recorded fills coverage end in epoch seconds, while
    /// Postgres runs.
    async fn coverage_end(&self, postgres: &postgres_support::Postgres) -> Option<f64> {
        let client = postgres.client().await;
        client
            .query_opt(
                "SELECT EXTRACT(EPOCH FROM end_time_exclusive)::double precision
                   FROM exi.account_corrections WHERE instrument_id = $1",
                &[&"instrument://binance/futures/BTCUSDT"],
            )
            .await
            .unwrap()
            .map(|row| row.get(0))
    }

    /// The instrument's recorded fills coverage start in epoch seconds, while
    /// Postgres runs.
    async fn coverage_start(&self, postgres: &postgres_support::Postgres) -> Option<f64> {
        let client = postgres.client().await;
        client
            .query_opt(
                "SELECT EXTRACT(EPOCH FROM start_time)::double precision
                   FROM exi.account_corrections WHERE instrument_id = $1",
                &[&"instrument://binance/futures/BTCUSDT"],
            )
            .await
            .unwrap()
            .map(|row| row.get(0))
    }

    /// Start Postgres again and read the venue fresh once: one round, which
    /// flushes the queue before it reads. Answers the picture's freshness and
    /// the written trades, sorted.
    async fn recover(
        &self,
        postgres: &postgres_support::Postgres,
    ) -> (v1::AccountFreshness, Vec<String>) {
        postgres.start();
        let freshness = *corrected_open_orders(&self.instance, futures_scope(), None, 0)
            .await
            .freshness
            .expect("the corrected picture carries freshness");
        let mut written = written_trades().await;
        written.sort();
        (freshness, written)
    }

    async fn stop(self) {
        self.stop.send(true).unwrap();
        assert_eq!(
            self.worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    }

    /// Stop the account's worker and drop its runtime, as EXI's exit does.
    /// Answers the venue, whose state root keeps what the runtime wrote.
    async fn exit(self) -> Venue {
        let PastCap {
            venue,
            instance,
            stop,
            worker,
            ..
        } = self;
        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
        drop(instance);
        venue
    }
}

/// A new EXI on `venue`'s state root, with the stored key loaded and the
/// account's worker running, as after a restart.
async fn restart(
    venue: &Venue,
) -> (
    Instance,
    tokio::sync::watch::Sender<bool>,
    tokio::task::JoinHandle<Result<(), exi_gateway::WorkerFailure>>,
) {
    let instance = venue.instance();
    instance.credentials.load_stored().await.unwrap();
    let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
    (instance, stop, worker)
}

/// The problem the source reports for the one fill past the cap.
const PAST_CAP_PROBLEM: &str = "1 facts the store did not answer for were not queued, the oldest \
                                fill 5097 of order 5097 on instrument://binance/futures/BTCUSDT";

// Rule: coverage read before a fact arrived does not stand for it, so a fill
// past the cap whose venue time lies inside coverage recorded before the fill
// arrived is read again from its own time, and the source's problem clears
// once a round that started after it has read its instrument complete from
// there; the problem names that fill (implementation/streams.md,
// contract/streaming.md). Module/interfaces: recorded coverage -> a USD-M user
// stream during a Postgres outage -> the pending cap -> the source status ->
// the correction's fills read start -> exi.executions. Control: the late
// fill's trade is in the venue's history only after the coverage was
// recorded, as a venue row that appears late does, and the 4,096 queued fills
// are written by the flush.
#[test]
fn a_fill_past_the_cap_inside_earlier_coverage_is_read_again() {
    postgres_support::run(|postgres| async move {
        let case = PastCap::start().await;
        query_case(
            "INSERT INTO exi.account_corrections (venue, account_uid, wallet, market_type,
                 instrument_id, start_time, end_time_exclusive, corrected_at)
             SELECT venue, account_uid, wallet, market_type, instrument_id,
                 now() - interval '100 seconds', now(), now()
             FROM exi.executions WHERE trade_id = '1000'
             ON CONFLICT (venue, account_uid, wallet, market_type, instrument_id) DO UPDATE
             SET start_time = EXCLUDED.start_time,
                 end_time_exclusive = EXCLUDED.end_time_exclusive,
                 corrected_at = EXCLUDED.corrected_at",
        )
        .await;
        let during = case
            .overflow_at(&postgres, now_ms() - 50_000, std::convert::identity)
            .await;
        assert!(
            during.starts_with(PAST_CAP_PROBLEM),
            "the source names the fill past the cap: {during}"
        );
        let (freshness, written) = case.recover(&postgres).await;
        assert!(
            written.binary_search(&"5097".to_owned()).is_ok(),
            "the fill inside the earlier coverage is written"
        );
        assert_eq!(written.len(), PAST_CAP + 1, "each fill is written once");
        assert_eq!(
            freshness.record_problem.map(|problem| problem.detail),
            None,
            "the source's problem clears once the round read the instrument from the fill on"
        );
        case.stop().await;
    });
}

// Rule: the evidence of a fill past the cap clears only when a round's read
// covered the fill's venue time; a host clock behind the venue's keeps it
// until the read reaches that time (implementation/streams.md).
// Module/interfaces: a USD-M user stream during a Postgres outage -> the
// pending cap -> the correction's fills read up to the host clock -> the
// source status. Control: the 4,096 queued fills are written, so the round
// ran and read the instrument.
#[test]
fn a_fill_past_the_cap_ahead_of_the_host_clock_keeps_its_problem() {
    postgres_support::run(|postgres| async move {
        let case = PastCap::start().await;
        let during = case
            .overflow_at(&postgres, now_ms() + 120_000, std::convert::identity)
            .await;
        assert!(
            during.starts_with(PAST_CAP_PROBLEM),
            "the source names the fill past the cap: {during}"
        );
        let (freshness, written) = case.recover(&postgres).await;
        assert_eq!(
            written.len(),
            PAST_CAP,
            "the queued fills are written, and the read up to the host clock does not reach the \
             fill past the cap"
        );
        let after = freshness
            .record_problem
            .map(|problem| problem.detail)
            .unwrap_or_default();
        assert!(
            after.starts_with(PAST_CAP_PROBLEM),
            "the problem stays until a read covers the fill's venue time: {after}"
        );
        assert!(freshness.gap, "the source is not settled");
        case.stop().await;
    });
}

// Rule: a fills recovery whose window starts before the venue's documented
// history reads from the boundary instead, so the pre-boundary fact the queue
// dropped is not read, its evidence retires with the typed refusal that names
// the boundary, coverage begins at the boundary, and the source settles
// (implementation/streams.md). Module/interfaces: a USD-M user stream during
// a Postgres outage -> the pending cap -> the correction's fills read, whose
// start predates the venue's three-month fills history -> the source status
// and the recorded coverage. Control: the venue's history holds the
// pre-boundary row, so only the boundary keeps it out of the read.
#[test]
fn a_fill_past_the_cap_before_the_venues_fills_history_retires_with_the_boundary() {
    postgres_support::run(|postgres| async move {
        let case = PastCap::start().await;
        // One hundred days back is before the venue's three-month history.
        let during = case
            .overflow_at(
                &postgres,
                now_ms() - 100 * 86_400_000,
                std::convert::identity,
            )
            .await;
        assert!(
            during.starts_with(PAST_CAP_PROBLEM),
            "the source names the fill past the cap: {during}"
        );
        let (freshness, written) = case.recover(&postgres).await;
        assert!(
            written.binary_search(&"5097".to_owned()).is_err(),
            "the pre-boundary fill is not read from the venue's history"
        );
        let start = case
            .coverage_start(&postgres)
            .await
            .expect("the clamped round records the instrument's coverage");
        let day = 86_400.0;
        let now_s = now_ms() as f64 / 1_000.0;
        assert!(
            start > now_s - 95.0 * day && start < now_s - 85.0 * day,
            "coverage begins at the three-month boundary, not at the dropped fill: {start}"
        );
        assert_eq!(
            freshness.record_problem.map(|problem| problem.detail),
            None,
            "the pre-boundary evidence retires with the refusal"
        );
        assert!(!freshness.gap, "the retained range settles the source");
        case.stop().await;
    });
}

// Rule: a fact the store refuses is reported as a refusal and does not block
// settling, so a refused row in the read of an instrument with a fill past
// the cap does not keep that fill's problem once the read wrote it
// (implementation/streams.md; the operator's answer on refusals).
// Module/interfaces: a fill the record holds with other economics -> a USD-M
// user stream during a Postgres outage -> the pending cap -> the correction's
// fills read, which the store refuses one row of -> the source status and the
// instrument's fills read. Control: the fills read reports the refusal.
#[test]
fn a_refused_row_does_not_hold_a_fill_past_the_cap() {
    postgres_support::run(|postgres| async move {
        let case = PastCap::start().await;
        record_conflicting_fill("5098").await;
        let time_ms = now_ms() - 2_000;
        let during = case
            .overflow_at(&postgres, time_ms, std::convert::identity)
            .await;
        assert!(
            during.starts_with(PAST_CAP_PROBLEM),
            "the source names the fill past the cap: {during}"
        );
        let (_, _, refused_row) = filled_trade_at(PAST_CAP + 1, time_ms);
        case.venue.add_futures_trade(time_ms, refused_row);
        let (freshness, written) = case.recover(&postgres).await;
        assert!(
            written.binary_search(&"5097".to_owned()).is_ok(),
            "the fill past the cap is written"
        );
        assert_eq!(
            freshness.record_problem.map(|problem| problem.detail),
            None,
            "the refused row does not keep the fill's problem"
        );
        assert!(!freshness.gap, "the source is settled");
        let refusal = futures_fills_problem(&case.instance)
            .await
            .expect("the fills read reports the refusal");
        assert_eq!(
            refusal.category,
            v1::ProblemCategory::Internal as i32,
            "the refusal is reported as the store's own problem: {}",
            refusal.detail
        );
        case.stop().await;
    });
}

// Rule: a contract refusal is reported and does not hold the instrument's
// coverage back, because re-reading the row gives the same refusal; a fill no
// queue kept still holds its read, so its problem and the gap stay
// (implementation/streams.md). Module/interfaces: a USD-M user stream during a
// Postgres outage -> the pending cap -> the correction's fills read, whose row
// of that fill names an order EXI cannot read -> the source status and the
// recorded coverage. Control: the 4,096 queued fills are written, so the round
// ran and read the instrument.
#[test]
fn an_inexpressible_row_holds_a_fill_past_the_cap() {
    postgres_support::run(|postgres| async move {
        let case = PastCap::start().await;
        let covered_before = case.coverage_end(&postgres).await;
        let during = case
            .overflow_at(&postgres, now_ms() - 2_000, |row| {
                row.replace(r#""orderId":5097"#, r#""orderId":9097"#)
            })
            .await;
        assert!(
            during.starts_with(PAST_CAP_PROBLEM),
            "the source names the fill past the cap: {during}"
        );
        let (freshness, written) = case.recover(&postgres).await;
        assert_eq!(
            written.len(),
            PAST_CAP,
            "the queued fills are written, and the fill past the cap is not"
        );
        let after = freshness
            .record_problem
            .map(|problem| problem.detail)
            .unwrap_or_default();
        assert!(
            after.starts_with(PAST_CAP_PROBLEM),
            "the inexpressible row keeps the fill's problem: {after}"
        );
        assert!(freshness.gap, "the source is not settled");
        let covered_after = case
            .coverage_end(&postgres)
            .await
            .expect("the refused round records the instrument's coverage");
        assert!(
            covered_before.is_none_or(|before| covered_after > before),
            "a row the record will never express does not hold coverage: \
             {covered_before:?} -> {covered_after}"
        );
        case.stop().await;
    });
}

/// The problem a restarted source reports for the facts the stopped process
/// held before it has read them. The queue's oldest fill here is newer than
/// the fill past the cap, so that fill is named.
const RESTORED_PROBLEM: &str = "facts the store did not answer for were not recorded, before this \
                                source started and 0 since, the oldest fill 5097 of order 5097 \
                                on instrument://binance/futures/BTCUSDT";

/// Queue 4,096 filled trades through an outage and send one more past the cap,
/// stated two seconds after them, then exit EXI, start Postgres again and
/// record a newer fill of the instrument. The exit loses the queue, the queued
/// trades' order updates included, and its evidence names the instrument from
/// the oldest queued fill, so the restarted source reads it from there; the
/// past-cap fill's own evidence is what the coverage rules below exercise.
/// Answers the venue.
async fn exit_with_a_fill_past_the_cap(postgres: &postgres_support::Postgres) -> Venue {
    let case = PastCap::start().await;
    case.queue_to_the_cap(postgres).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let during = case
        .send_past_cap(now_ms() - 2_000, std::convert::identity)
        .await;
    assert!(
        during.starts_with(PAST_CAP_PROBLEM),
        "the source names the fill past the cap: {during}"
    );
    let venue = case.exit().await;
    postgres.start();
    record_newer_fill().await;
    venue
}

// Rule: the evidence of a fill past the cap outlasts a restart, so the
// restarted source reads that fill's instrument although nothing else selects
// it, and the evidence leaves the file once a round has read it
// (implementation/streams.md, governance § Tracking). Module/interfaces: a
// USD-M user stream during a Postgres outage -> the pending cap -> the overflow
// evidence file -> a new EXI on the same state root -> its correction's fills
// read, which reads the fill's order from the venue -> exi.executions and the
// file. Control: the futures instrument has no open order and ended flat, so
// the new EXI's snapshot selects nothing.
#[test]
fn a_restart_reads_a_fill_past_the_cap_on_a_flat_instrument() {
    postgres_support::run(|postgres| async move {
        let venue = exit_with_a_fill_past_the_cap(&postgres).await;
        let (instance, stop, worker) = restart(&venue).await;
        let freshness = *corrected_open_orders(&instance, futures_scope(), None, 0)
            .await
            .freshness
            .expect("the corrected picture carries freshness");
        assert!(
            written_trades().await.contains(&"5097".to_owned()),
            "the restarted source reads the fill past the cap"
        );
        assert_eq!(
            freshness.record_problem.map(|problem| problem.detail),
            None,
            "the problem clears once the restarted source read the fill"
        );
        assert_eq!(
            std::fs::read_to_string(venue.state_root.path().join("private-overflow.json")).unwrap(),
            r#"{"version":1,"entries":[]}"#,
            "the evidence leaves the file"
        );
        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

// Rule: a restarted source reads an instrument with evidence of a fill past
// the cap from no later than that fill's venue time, so neither a fill
// recorded since nor a missing coverage row moves the read past it
// (implementation/streams.md, governance § Tracking). Module/interfaces: a
// USD-M user stream during a Postgres outage -> the pending cap -> the overflow
// evidence file -> a fill recorded by another writer -> a new EXI on the same
// state root, whose snapshot holds a BTCUSDT position -> its correction's fills
// read start -> exi.executions. Control: the instrument has no coverage row,
// the position selects it for the read without the evidence, and the newer
// fill stays.
#[test]
fn a_restart_reads_a_fill_past_the_cap_from_its_own_time() {
    postgres_support::run(|postgres| async move {
        let venue = exit_with_a_fill_past_the_cap(&postgres).await;
        assert!(
            query_case(
                "SELECT 1 FROM exi.account_corrections
                 WHERE instrument_id = 'instrument://binance/futures/BTCUSDT'"
            )
            .await
            .is_empty(),
            "the instrument has no coverage row"
        );
        venue.answer_rows("[]", &format!("[{POSITION_ROW}]"));
        let (instance, stop, worker) = restart(&venue).await;
        corrected_open_orders(&instance, futures_scope(), None, 0).await;
        let mut written = written_trades().await;
        written.sort();
        assert!(
            written.binary_search(&"5097".to_owned()).is_ok(),
            "the restarted source reads the fill past the cap from its own time"
        );
        assert!(
            written.binary_search(&"newer".to_owned()).is_ok(),
            "the newer fill stays"
        );
        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

// Rule: the queue's instruments are evidence too, so a fill queued during an
// outage is read from the venue after a restart although the queue itself died
// and the restarted snapshot selects nothing (implementation/streams.md).
// Module/interfaces: a USD-M user stream during a Postgres outage -> the
// queue's evidence file -> a new EXI on the same state root -> its correction's
// fills read -> exi.executions and the file. Control: the futures instrument
// has no open order and ended flat, so the snapshot selects nothing, and a
// newer fill recorded before the restart moves a read from recorded fills past
// the queued ones.
#[test]
fn a_restart_reads_a_queued_fill_on_a_flat_instrument() {
    postgres_support::run(|postgres| async move {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders("[]");
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        let published = trade_before_an_outage(&venue, &instance).await;
        postgres.stop();
        send_filled_trades(&venue, &published, 1, 2).await;
        let path = venue.state_root.path().join("private-overflow.json");
        let during = std::fs::read_to_string(&path)
            .expect("the queue's instruments are written while the facts wait");
        assert!(
            during.contains("instrument://binance/futures/BTCUSDT")
                && during.contains(r#""queued":true"#),
            "the file names the queued fill's instrument: {during}"
        );
        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
        drop(instance);
        postgres.start();
        record_newer_fill().await;
        let (instance, stop, worker) = restart(&venue).await;
        let freshness = *corrected_open_orders(&instance, futures_scope(), None, 0)
            .await
            .freshness
            .expect("the corrected picture carries freshness");
        let written = written_trades().await;
        assert!(
            written.contains(&"1001".to_owned()) && written.contains(&"1002".to_owned()),
            "the restarted source reads the queued fills: {written:?}"
        );
        assert!(
            written.contains(&"newer".to_owned()),
            "the newer fill stays: {written:?}"
        );
        assert_eq!(
            freshness.record_problem.map(|problem| problem.detail),
            None,
            "the problem clears once the restarted source read the queued fills"
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            r#"{"version":1,"entries":[]}"#,
            "the evidence leaves the file"
        );
        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

// Rule: an overflow evidence file EXI cannot read whole, or of a format
// version it does not read, is refused, never read as empty, because an empty
// read loses the evidence of the facts past the cap; a file without a version
// is version 1, and a field EXI does not know is ignored
// (implementation/streams.md, operations/configuration.md).
// Module/interfaces: a USD-M user stream during a Postgres outage -> the
// pending cap -> the overflow evidence file, cut short, emptied, missing an
// entry's fields or of version 2 -> a new EXI's execution runtime on the same
// state root. Control: the whole file without its version and with a field
// EXI does not know is taken up, and a fills read of the instrument reports
// the fill as one from before its source started.
#[test]
fn a_damaged_overflow_evidence_file_is_refused() {
    postgres_support::run(|postgres| async move {
        let case = PastCap::start().await;
        let during = case
            .overflow_at(&postgres, now_ms() - 2_000, std::convert::identity)
            .await;
        assert!(
            during.starts_with(PAST_CAP_PROBLEM),
            "the source names the fill past the cap: {during}"
        );
        let venue = case.exit().await;
        let path = venue.state_root.path().join("private-overflow.json");
        let whole = std::fs::read(&path).expect("the evidence of the fill past the cap is written");
        let refused = format!(
            "EXI cannot read its private overflow evidence {}: ",
            path.display()
        );
        for (damaged, why) in [
            (&whole[..whole.len() / 2], "EOF while parsing"),
            (&whole[..0], "EOF while parsing"),
            (br#"{"entries":[{}]}"#.as_slice(), "missing field"),
            (
                br#"{"version":2,"entries":[]}"#.as_slice(),
                "it is format version 2, and this EXI reads only version 1",
            ),
        ] {
            std::fs::write(&path, damaged).unwrap();
            let refusal = venue
                .try_instance()
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default();
            assert!(
                refusal.starts_with(&refused) && refusal.contains(why),
                "EXI refuses the file {:?}: {refusal:?}",
                String::from_utf8_lossy(damaged)
            );
        }
        let whole = String::from_utf8(whole).unwrap();
        assert!(
            whole.starts_with(r#"{"version":1,"#),
            "the file names its version: {whole}"
        );
        std::fs::write(
            &path,
            whole.replacen(r#"{"version":1,"#, r#"{"written_by":"a later EXI","#, 1),
        )
        .unwrap();
        postgres.start();
        let instance = venue.instance();
        instance.credentials.load_stored().await.unwrap();
        let restored = futures_fills_problem(&instance)
            .await
            .map(|problem| problem.detail)
            .unwrap_or_default();
        assert!(
            restored.starts_with(RESTORED_PROBLEM),
            "the whole file is taken up: {restored}"
        );
    });
}

/// What a source's problem adds while its overflow evidence is not in the file.
const NOT_DURABLE: &str = "EXI could not write this evidence to its state root, so a restart \
                           before that correction loses it";

// Rule: overflow evidence a failed write left out of the file is written again
// until a write succeeds, and until then the source's problem says a restart
// would lose it (implementation/streams.md). Module/interfaces: a USD-M user
// stream during a Postgres outage -> the pending cap -> an evidence write the
// state root refuses -> the source status -> the next fill past the cap -> the
// evidence file. Control: the file then holds the first fill past the cap,
// which no later write changed.
#[test]
fn a_failed_evidence_write_is_written_again() {
    postgres_support::run(|postgres| async move {
        let case = PastCap::start().await;
        let path = case.venue.state_root.path().join("private-overflow.json");
        // A directory where the file goes refuses the rename over it.
        std::fs::create_dir(&path).unwrap();
        let during = case
            .overflow_at(&postgres, now_ms() - 2_000, std::convert::identity)
            .await;
        assert!(
            during.starts_with(PAST_CAP_PROBLEM) && during.contains(NOT_DURABLE),
            "the source says the evidence is not durable: {during}"
        );
        std::fs::remove_dir(&path).unwrap();
        send_filled_trades(&case.venue, &case.published, PAST_CAP + 1, 1).await;
        let after = case.source_problem().await.unwrap_or_default();
        assert!(
            after.starts_with("2 facts the store did not answer for were not queued")
                && !after.contains(NOT_DURABLE),
            "the evidence is written again: {after}"
        );
        let written = std::fs::read_to_string(&path).expect("the evidence file is written");
        assert!(
            written.contains("fill 5097 of order 5097"),
            "the file holds the first fill past the cap: {written}"
        );
        postgres.start();
        case.stop().await;
    });
}

// Rule: a fact that goes into a source's empty queue outside a correction
// round brings the source's next round forward, so a fact queued through a
// short outage is written once the store answers again, not at the hourly round
// (implementation/streams.md). Module/interfaces: a USD-M user stream during a
// Postgres outage -> the source's pending queue -> the next round, which no
// read asks for -> its flush -> exi.executions. Control: the source's round
// before the outage finished, so its next scheduled round is an hour away.
#[test]
fn an_unanswered_write_brings_the_next_round_forward() {
    postgres_support::run(|postgres| async move {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders("[]");
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        let published = trade_before_an_outage(&venue, &instance).await;
        postgres.stop();
        send_filled_trades(&venue, &published, 1, 1).await;
        postgres.start();
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        while !written_trades().await.contains(&"1001".to_owned()) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the queued fill is written without a read asking for a round"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

// Rule: the queue's evidence leaves the file once the flush writes the
// instrument's last queued fill, so a recovered source does not read the
// instrument from an old time on a later restart (implementation/streams.md).
// Module/interfaces: a USD-M user stream during a Postgres outage -> the
// queue's evidence file -> the store's recovery -> the queue's flush -> the
// evidence file. Control: the queued fill is written, and the file is empty
// afterwards.
#[test]
fn a_flush_clears_the_queues_evidence() {
    postgres_support::run(|postgres| async move {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders("[]");
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        let published = trade_before_an_outage(&venue, &instance).await;
        postgres.stop();
        send_filled_trades(&venue, &published, 1, 1).await;
        let path = venue.state_root.path().join("private-overflow.json");
        assert!(
            std::fs::read_to_string(&path)
                .unwrap_or_default()
                .contains(r#""queued":true"#),
            "the queued fill's instrument is evidence"
        );
        postgres.start();
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        loop {
            let written = std::fs::read_to_string(&path).unwrap_or_default();
            if written == r#"{"version":1,"entries":[]}"# {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the flush clears the queue's evidence: {written}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            written_trades().await.contains(&"1001".to_owned()),
            "the queued fill is written"
        );
        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

/// `live` as the venue reports it canceled, at stated time 10.
fn canceled(live: &v1::OrderRecord) -> v1::OrderRecord {
    v1::OrderRecord {
        state: v1::OrderState::Terminal as i32,
        terminal_reason: Some(v1::TerminalOrderReason::Canceled as i32),
        venue_status: Some("CANCELED".into()),
        terminal_time_absence: Some(v1::TerminalTimeAbsence::NativeNotProvided as i32),
        source_time: Some(time(10, v1::TimestampKind::SourceEvent)),
        executed_quantity: Some(decimal("0.0000000000000001")),
        cumulative_quote_quantity: Some(decimal("0.0000000000012345")),
        cumulative_quote_quantity_origin: Some(v1::ValueOrigin::Venue as i32),
        ..live.clone()
    }
}

// Rule: an order the venue reported terminal stays terminal in the record; a
// later live update of it is not applied, and the write says it kept the
// order terminal. This keeps the record right for a terminal order the
// account picture no longer holds. Module/interface: FactStore
// upsert_venue_order / order_by_exchange_id / open_orders. Control: the
// terminal update itself replaces the live state, and neither write before it
// reports a kept terminal order.
#[test]
fn a_terminal_order_refuses_a_later_live_update() {
    postgres_support::run(|_postgres| async move {
        let store = FactStore::from_env(2);
        let live = order(ALPHA_ID, "order-7");
        assert!(
            !store.upsert_venue_order(&live, &observed()).await.unwrap(),
            "a new order is no kept terminal order"
        );
        assert!(
            !store
                .upsert_venue_order(&canceled(&live), &observed())
                .await
                .unwrap(),
            "the terminal update is applied, not refused"
        );
        let state = |stored: Option<exi_gateway::StoredOrder>| {
            let stored = stored.expect("the order is recorded");
            (stored.state, stored.venue_status)
        };
        assert_eq!(
            state(
                store
                    .order_by_exchange_id(&scope(), &instrument(), "order-7")
                    .await
                    .unwrap()
            ),
            (v1::OrderState::Terminal, Some("CANCELED".to_owned())),
            "the terminal update replaces the live state"
        );

        let mut late = live;
        late.source_time = Some(time(20, v1::TimestampKind::SourceEvent));
        assert!(
            store.upsert_venue_order(&late, &observed()).await.unwrap(),
            "the write says it kept the order terminal"
        );
        assert_eq!(
            state(
                store
                    .order_by_exchange_id(&scope(), &instrument(), "order-7")
                    .await
                    .unwrap()
            ),
            (v1::OrderState::Terminal, Some("CANCELED".to_owned())),
            "a later live update leaves the order terminal"
        );
        assert!(
            store.open_orders(&scope(), None).await.unwrap().is_empty(),
            "the order is not reported live again"
        );
    });
}

// Rule: a late live update of an order the record holds terminal and the
// account picture does not hold, as for an order the picture forgot past its
// retention, does not open that order in the picture; the event is still
// published (implementation/streams.md, governance § Tracking).
// Module/interfaces: FactStore upsert_venue_order -> a USD-M user-stream event
// the decoder accepts -> the record's kept-terminal answer -> account picture
// -> GetOpenOrders without a venue-fresh read. Control: the same live event of
// an order the record does not hold opens it.
#[test]
fn a_late_live_update_does_not_reopen_an_order_the_picture_forgot() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders("[]");
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        corrected_open_orders(&instance, futures_scope(), None, 0).await;
        let mut ended = order("web_resting41", "41");
        let reference = ended.order.as_mut().unwrap();
        reference.account_scope = Some(futures_scope());
        reference.instrument = Some(futures_instrument());
        assert!(
            !FactStore::from_env(1)
                .upsert_venue_order(&canceled(&ended), &observed())
                .await
                .unwrap(),
            "the record holds order 41 terminal"
        );

        let published = published_futures_events(&instance).await;
        send_futures_event(&venue, &resting_order_event(41, "NEW")).await;
        send_futures_event(&venue, &resting_order_event(42, "NEW")).await;
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        while published.load(std::sync::atomic::Ordering::Relaxed) < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "both live updates are published"
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(
            order_ids(
                &open_orders(
                    &instance,
                    futures_scope(),
                    picture_context(None, false),
                    None,
                )
                .await
            ),
            ["42"],
            "the late live update leaves order 41 out of the picture"
        );

        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

// Rule: a correction does not apply its own open-order read of an order the
// picture forgot while that correction was in flight, even when the store
// does not answer at apply (`record_and_publish`'s `forgot_order` guard,
// implementation/streams.md). Module/interfaces: in-flight correction ->
// 12,289 terminal order events while Postgres is stopped -> correction's
// open-order read listing the forgotten order and a held live control order ->
// GetOpenOrders without a venue-fresh read. Control: the live order the
// picture still holds is applied.
#[test]
fn a_correction_skips_a_forgotten_order_when_the_store_does_not_answer() {
    postgres_support::run(|postgres| async move {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders("[]");
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        corrected_open_orders(&instance, futures_scope(), None, 0).await;

        let published = published_futures_events(&instance).await;
        send_futures_event(&venue, &resting_order_event(41, "NEW")).await;
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        while published.load(std::sync::atomic::Ordering::Relaxed) < 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "order 41 opens before the correction starts"
            );
            tokio::task::yield_now().await;
        }

        let held_control = r#"{"symbol":"BTCUSDT","orderId":99000,"clientOrderId":"web_resting99000","price":"50000","origQty":"0.001","executedQty":"0","cumQuote":"0","status":"NEW","timeInForce":"GTC","type":"LIMIT","side":"BUY","positionSide":"BOTH","reduceOnly":false,"time":1767225600000,"updateTime":1767225600000}"#;
        venue.answer_futures_open_orders(&format!("[{FUTURES_ORDER_ROW},{held_control}]"));
        let (entered, release) = venue.hold_futures_open_orders();

        let fresh = read_open_orders(
            &instance,
            futures_scope(),
            picture_context(None, true),
            None,
        );
        let drive = async {
            entered
                .await
                .expect("correction enters /fapi/v1/openOrders");
            postgres.stop();

            let before = published.load(std::sync::atomic::Ordering::Relaxed);
            send_futures_event(&venue, &resting_order_event(41, "CANCELED")).await;
            let total_terminal = 12_289_u32;
            let first = 10_000_u32;
            let end = first + (total_terminal - 1);
            for start in (first..end).step_by(8) {
                let stop_id = (start + 8).min(end);
                for id in start..stop_id {
                    send_futures_event(&venue, &resting_order_event(id, "CANCELED")).await;
                }
                let expected = before + 1 + usize::try_from(stop_id - first).unwrap();
                let batch_deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
                while published.load(std::sync::atomic::Ordering::Relaxed) < expected {
                    assert!(
                        tokio::time::Instant::now() < batch_deadline,
                        "terminal events are published while Postgres is stopped"
                    );
                    tokio::task::yield_now().await;
                }
            }
            let expected_total = before + usize::try_from(total_terminal).unwrap();
            let final_deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
            while published.load(std::sync::atomic::Ordering::Relaxed) < expected_total {
                assert!(
                    tokio::time::Instant::now() < final_deadline,
                    "all 12,289 terminal events finish publishing"
                );
                tokio::task::yield_now().await;
            }
            release.send(()).expect("correction openOrders releases");
        };
        let (_, ()) = tokio::join!(fresh, drive);

        let visible = order_ids(
            &open_orders(
                &instance,
                futures_scope(),
                picture_context(None, false),
                None,
            )
            .await,
        );
        assert!(
            !visible.iter().any(|id| id == "41"),
            "order 41 forgotten while the correction ran must not reopen when the store did not answer: {visible:?}"
        );
        assert!(
            visible.iter().any(|id| id == "99000"),
            "control order not forgotten by the picture must apply despite store outage: {visible:?}"
        );

        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
        postgres.start();
    });
}

// Rule: a source's queue stays in its state while a flush writes it, and each
// fact leaves only when its own write is answered, so a flush stopped at an
// await loses none (implementation/streams.md). Module/interfaces: a USD-M
// user stream during a Postgres outage -> the source's pending queue -> a
// correction's flush, held on a table lock and stopped with its worker's
// runtime -> a new worker's correction -> exi.executions and exi.orders.
// Control: the fill written before the outage is written once.
#[test]
fn an_interrupted_flush_keeps_the_queue() {
    postgres_support::run(|postgres| async move {
        let trades = 8;
        let venue = Venue::start().await;
        venue.answer_futures_open_orders("[]");
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        // A worker runs on a runtime of its own so that shutting it down
        // stops its tasks at the await they are in, as an abort or a panic
        // would.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let first = {
            let _entered = runtime.enter();
            start_private_worker(&instance, v1::ExiVenue::Binance)
        };
        let published = trade_before_an_outage(&venue, &instance).await;
        postgres.stop();
        send_filled_trades(&venue, &published, 1, trades).await;
        // Take the worker down while the store is still down: the queue stays
        // in the source's state, and no worker is left to flush it between
        // the store's return and the lock below.
        tokio::task::spawn_blocking(move || runtime.shutdown_timeout(PICTURE_DEADLINE))
            .await
            .unwrap();
        drop(first);
        postgres.start();

        let (lock, connection) = tokio_postgres::connect(
            &std::env::var("DATABASE_URL").unwrap(),
            tokio_postgres::NoTls,
        )
        .await
        .unwrap();
        let connection = tokio::spawn(connection);
        lock.batch_execute("BEGIN; LOCK TABLE exi.executions")
            .await
            .unwrap();
        // A worker starts a round at once, which flushes the queue before it
        // reads the venue; the flush waits on the lock. Shutting that
        // worker's runtime down stops its task at the await it is in, as an
        // abort or a panic would.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let interrupted = {
            let _entered = runtime.enter();
            start_private_worker(&instance, v1::ExiVenue::Binance)
        };
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        loop {
            let waiting: i64 = query_case(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO exi.executions%'",
            )
            .await[0]
                .get(0);
            if waiting > 0 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the flush waits on the lock"
            );
            tokio::task::yield_now().await;
        }
        tokio::task::spawn_blocking(move || runtime.shutdown_timeout(PICTURE_DEADLINE))
            .await
            .unwrap();
        drop(interrupted);
        lock.batch_execute("ROLLBACK").await.unwrap();
        connection.abort();

        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        corrected_open_orders(&instance, futures_scope(), None, 0).await;
        let mut written = written_trades().await;
        written.sort();
        let expected: Vec<String> = (0..=trades)
            .map(|index| (1_000 + index).to_string())
            .collect();
        assert_eq!(written, expected, "every queued fill is written once");
        assert_eq!(
            terminal_orders().await,
            i64::try_from(trades + 1).unwrap(),
            "every queued order update is written"
        );
        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

/// The fills a read of the futures instrument and kind answers with.
async fn futures_fills_batch(instance: &Instance) -> v1::FillBatch {
    let answered = instance
        .handlers
        .get_fills(tonic::Request::new(v1::GetFillsRequest {
            account_scope: Some(futures_scope()),
            instrument: Some(futures_instrument()),
            context: Some(picture_context(None, false)),
            limit: 1_000,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    match answered.outcome {
        Some(v1::get_fills_result::Outcome::Batch(batch)) => batch,
        other => panic!("the record must answer the fills read: {other:?}"),
    }
}

/// The record problem a read of the futures fills instrument and kind
/// reports.
async fn futures_fills_problem(instance: &Instance) -> Option<v1::Problem> {
    futures_fills_batch(instance)
        .await
        .freshness
        .and_then(|freshness| freshness.record_problem)
}

/// Record a futures fill under `trade` whose economics differ from the
/// venue's fill of that trade, so the record refuses the venue's fill.
async fn record_conflicting_fill(trade: &str) {
    let mut recorded = fill(0, &format!("web_{trade}"), "beta");
    recorded.instrument = Some(futures_instrument());
    recorded.trade_id = trade.to_owned();
    recorded.exchange_order_id = trade.to_owned();
    recorded.price = Some(decimal("49999"));
    recorded.quantity = Some(decimal("0.001"));
    recorded.transact_time = Some(time(1_000, v1::TimestampKind::SourceTransaction));
    assert!(
        FactStore::from_env(1)
            .record_execution(&futures_scope(), &recorded, &observed())
            .await
            .unwrap(),
        "the conflicting fill is recorded"
    );
}

/// Send each filled trade's frame and wait until its fill and its order
/// update are published.
async fn send_refused_trades(
    venue: &Venue,
    published: &Arc<std::sync::atomic::AtomicUsize>,
    frames: &[String],
) {
    let before = published.load(std::sync::atomic::Ordering::Relaxed);
    for frame in frames {
        send_futures_event(venue, frame).await;
    }
    let expected = before + 2 * frames.len();
    let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
    while published.load(std::sync::atomic::Ordering::Relaxed) < expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "every refused trade is published"
        );
        tokio::task::yield_now().await;
    }
}

// Rule: a fact the store refuses is reported where its instrument and kind
// are read; the one the source keeps for that scope is reported as its own
// problem, and a refusal past it is counted there with the refusal's own
// problem, is not retried and makes no correction evidence, so the source
// settles. Each distinct fact is counted once, so a fact delivered again is
// not counted again. Module/interfaces: a USD-M user stream -> the source's
// refused facts -> a fills read's freshness. Control: the source-level read
// and the same instrument's order read carry no refusal problem.
#[test]
fn a_refusal_past_the_one_kept_is_counted_on_its_instrument_and_kind() {
    postgres_support::run(|_postgres| async move {
        let venue = Venue::start().await;
        venue.answer_futures_open_orders("[]");
        let instance = venue.instance();
        apply(&instance, &venue.request(0)).await;
        for trade in ["1001", "1002"] {
            record_conflicting_fill(trade).await;
        }
        let (stop, worker) = start_private_worker(&instance, v1::ExiVenue::Binance);
        let deadline = tokio::time::Instant::now() + PICTURE_DEADLINE;
        // Let the source finish its first round, so the picture answers.
        loop {
            let answered = read_open_orders(
                &instance,
                futures_scope(),
                picture_context(None, false),
                None,
            )
            .await;
            if matches!(
                &answered.outcome,
                Some(v1::get_open_orders_result::Outcome::Batch(_))
            ) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the source's first round finishes: {answered:?}"
            );
            tokio::task::yield_now().await;
        }
        let published = published_futures_events(&instance).await;
        let mut frames = Vec::new();
        for index in 1..=2 {
            let (frame, time_ms, row) = filled_trade(index);
            venue.add_futures_trade(time_ms, row);
            frames.push(frame);
        }
        send_refused_trades(&venue, &published, &frames).await;
        let problem = loop {
            if let Some(problem) = futures_fills_problem(&instance).await {
                break problem;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the fills read reports the refusals"
            );
            tokio::task::yield_now().await;
        };
        assert!(
            problem.detail.starts_with(
                "1 refusal past the one kept for this instrument and kind was not kept: "
            ),
            "the second refusal is counted on its instrument and kind: {}",
            problem.detail
        );
        assert!(
            problem.detail.contains("; the kept refusal: "),
            "the kept refusal is reported with the count: {}",
            problem.detail
        );
        assert_eq!(
            problem.category,
            v1::ProblemCategory::Internal as i32,
            "the report is the refusal's own problem, not a dependency"
        );
        // The same two facts delivered again are the same two refusals.
        send_refused_trades(&venue, &published, &frames).await;
        let repeated = loop {
            if let Some(repeated) = futures_fills_problem(&instance).await {
                break repeated;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the repeated delivery is refused"
            );
            tokio::task::yield_now().await;
        };
        assert_eq!(
            repeated
                .detail
                .split("; the kept refusal")
                .next()
                .map(str::to_owned),
            problem
                .detail
                .split("; the kept refusal")
                .next()
                .map(str::to_owned),
            "each distinct fact is counted once"
        );
        // The counted refusal is scoped to its instrument and kind: the
        // source's own status and the same instrument's order read do not
        // report it.
        for (instrument, read) in [
            (None, "the source-level read"),
            (Some(futures_instrument()), "the instrument's order read"),
        ] {
            let freshness = open_orders(
                &instance,
                futures_scope(),
                picture_context(None, false),
                instrument,
            )
            .await
            .freshness
            .expect("an open-order read carries freshness");
            assert!(
                freshness.record_problem.is_none(),
                "the refusal is not reported on {read}"
            );
        }
        // The source is settled: the counted refusal is not correction
        // evidence and does not hold the round's settle test.
        let batch = corrected_open_orders(&instance, futures_scope(), None, 0).await;
        let freshness = batch
            .freshness
            .expect("the corrected picture carries freshness");
        assert!(!freshness.gap, "the source is settled");
        assert!(
            freshness.last_corrected_at.is_some(),
            "the correction applied"
        );
        stop.send(true).unwrap();
        assert_eq!(
            worker.await.unwrap(),
            Ok(()),
            "the private account worker stops"
        );
    });
}

// Rule: `OrderExecutionConstraint::Rpi` and `OrderExecutionConstraint::Gtd`
// (with `expires_at`) persist and reload through Postgres intact.
// Module/interface: `FactStore::upsert_venue_order` and `order_by_exchange_id`.
#[test]
fn rpi_and_gtd_orders_round_trip_through_fact_store() {
    postgres_support::run(|_postgres| async move {
        let store = registered_store(2);
        let mut rpi = order(ALPHA_ID, "order-rpi");
        rpi.execution_constraint = Some(v1::OrderExecutionConstraint::Rpi as i32);
        rpi.validate_contract().unwrap();
        store.upsert_venue_order(&rpi, &observed()).await.unwrap();
        let stored_rpi = store
            .order_by_exchange_id(&scope(), &instrument(), "order-rpi")
            .await
            .unwrap()
            .expect("RPI order stored");
        let loaded_rpi = store.order_record(&stored_rpi, None).await.unwrap();
        loaded_rpi.validate_contract().unwrap();
        assert_eq!(
            loaded_rpi.execution_constraint,
            Some(v1::OrderExecutionConstraint::Rpi as i32)
        );
        assert_eq!(loaded_rpi.expires_at, None);

        let expiry = time(86_400_000, v1::TimestampKind::SourceEvent);
        let mut gtd = order("bn_a1_gtd_01", "order-gtd");
        gtd.execution_constraint = Some(v1::OrderExecutionConstraint::Gtd as i32);
        gtd.expires_at = Some(expiry.clone());
        gtd.validate_contract().unwrap();
        store.upsert_venue_order(&gtd, &observed()).await.unwrap();
        let stored_gtd = store
            .order_by_exchange_id(&scope(), &instrument(), "order-gtd")
            .await
            .unwrap()
            .expect("GTD order stored");
        let loaded_gtd = store.order_record(&stored_gtd, None).await.unwrap();
        loaded_gtd.validate_contract().unwrap();
        assert_eq!(
            loaded_gtd.execution_constraint,
            Some(v1::OrderExecutionConstraint::Gtd as i32)
        );
        assert_eq!(loaded_gtd.expires_at, Some(expiry));
    });
}
