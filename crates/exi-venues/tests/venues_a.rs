//! Offline venue conformance for Binance, Bybit, OKX and MEXC, and the lookup
//! that attributes a client order ID by the registered prefixes on every venue.
//!
//! Governing rules: `docs/governance.md` (venue facts, commands, venue
//! shape), each venue guide under `docs/venues/`, the contract public
//! matrix, and the retained public catalogs named below. The tests exercise
//! only public `exi-venues` interfaces. They prove deterministic mapping,
//! request construction and decoding; they do not prove live authentication,
//! transport acceptance or economic effects.
// The helpers and imports only the capture tests use are unused without `corpora`.
#![cfg_attr(not(feature = "corpora"), allow(dead_code, unused_imports))]

use exi_contract::{public_matrix, v1, FOREIGN_NAMESPACE};
#[cfg(feature = "corpora")]
use exi_test::corpora;
use exi_venues::kline_interval::canonical_chart_kline_interval;
use exi_venues::namespaces::{Namespaces, Registrations};
use exi_venues::venue::declaration::PublicSessionLimit;
use exi_venues::venue::{format_venue_decimal, parse_venue_decimal, RawVenueFrame};
use exi_venues::venue_registry::{self, binance, bybit, mexc, okx};
use exi_venues::{
    SecretValue, VenueConfig, VenueCredentials, VenueDefinition, VenueEndpoints, VenueHttpSettings,
};
use std::collections::BTreeSet;

const CLIENT_ORDER_ID: &str = "gam0123456789abcde";

fn decimal(text: &str) -> v1::ExactDecimal {
    parse_venue_decimal(text.as_bytes()).expect("documented decimal must decode")
}

fn decimal_text(value: &v1::ExactDecimal) -> String {
    format_venue_decimal(value).expect("decoded catalog decimal must format")
}

fn observed_at() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1_791_434_672_138,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

#[cfg(feature = "corpora")]
#[test]
fn binance_production_rate_refusals_keep_bans_distinct_from_throttles() {
    let bytes = corpora::read("binance/rest-refusals-20261022/responses.txt");
    let responses = std::str::from_utf8(&bytes).unwrap();
    for line in responses.lines() {
        let (status, message) = line
            .strip_prefix("HTTP ")
            .unwrap()
            .split_once(" code -1003: ")
            .unwrap();
        let status: u16 = status.parse().unwrap();
        for scope in [
            binance::BinanceRestScope::Spot,
            binance::BinanceRestScope::Futures,
        ] {
            let failure = binance::BinanceApiFailure::classify(status, Some(-1003), message, scope);
            assert_eq!(
                failure.kind,
                match status {
                    418 => binance::BinanceFailureKind::IpBan,
                    429 => binance::BinanceFailureKind::RateLimited,
                    _ => panic!("unexpected retained refusal"),
                }
            );
            assert_eq!(failure.message, message);
        }
    }
}

#[cfg(feature = "corpora")]
fn binance_symbol_body(path: &str, symbol: &str) -> Vec<u8> {
    let body = corpora::read(path);
    let mut document: serde_json::Value =
        serde_json::from_slice(&body).expect("retained Binance catalog must be JSON");
    let row = document["symbols"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .find(|row| row["symbol"].as_str() == Some(symbol))
        })
        .cloned()
        .unwrap_or_else(|| panic!("retained Binance catalog must contain {symbol}"));
    document["symbols"] = serde_json::Value::Array(vec![row]);
    serde_json::to_vec(&document).expect("selected Binance catalog row must encode")
}

fn credentials(passphrase: Option<&str>) -> VenueCredentials {
    VenueCredentials {
        api_key: SecretValue::new("test-api-key".to_owned()),
        api_secret: SecretValue::new("test-secret".to_owned()),
        api_passphrase: passphrase.map(|value| SecretValue::new(value.to_owned())),
    }
}

fn http_settings() -> VenueHttpSettings {
    VenueHttpSettings {
        spot_receive_window_ms: 5_000,
        futures_receive_window_ms: 5_000,
        timeout_ms: 5_000,
        pool_max_idle_per_host: 1,
        pool_idle_timeout_ms: 5_000,
        connect_timeout_ms: 5_000,
        tcp_keepalive_ms: 5_000,
    }
}

fn mexc_config() -> VenueConfig {
    VenueConfig {
        venue: v1::ExiVenue::Mexc,
        http: http_settings(),
        settings: exi_venues::venue::settings::VenueSettings::new(
            mexc::config::Settings::bootstrap(),
        ),
        credentials: Some(credentials(None)),
        account: None,
        endpoints_override: None,
    }
}

fn instrument(venue: v1::ExiVenue, market: v1::MarketType, symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: exi_contract::format_instrument_id(venue, market, symbol),
        venue: venue as i32,
        market_type: market as i32,
        venue_symbol: symbol.to_owned(),
    }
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

fn mutation(scope: &v1::ExecutionAccountScope) -> v1::MutationIdentity {
    let account = scope
        .account
        .clone()
        .expect("test account scope has identity");
    v1::MutationIdentity {
        command_id: "command-a".to_owned(),
        namespace: Some("gamma".to_owned()),
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account),
            namespace: "gamma".to_owned(),
        })),
    }
}

fn read_context(scope: &v1::ExecutionAccountScope) -> v1::ReadContext {
    let account = scope.account.clone().expect("test scope has account");
    v1::ReadContext {
        namespace: Some("gamma".to_owned()),
        venue_fresh: Some(true),
        whole_account: false,
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account),
            namespace: "gamma".to_owned(),
        })),
    }
}

fn place_order(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    wallet: v1::WalletKind,
    order_type: v1::OrderType,
    constraint: Option<v1::OrderExecutionConstraint>,
    quantity: &str,
) -> v1::PlaceOrderRequest {
    let scope = account_scope(venue, wallet);
    v1::PlaceOrderRequest {
        mutation: Some(mutation(&scope)),
        account_scope: Some(scope),
        instrument: Some(instrument(venue, market, "ETHUSDT")),
        side: v1::OrderSide::Buy as i32,
        order_type: order_type as i32,
        size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(decimal(quantity))),
        }),
        price: (order_type == v1::OrderType::Limit).then(|| decimal("2000.01")),
        execution_constraint: constraint.map(|value| value as i32),
        reduce_only: false,
        position_side: v1::PositionSide::OneWay as i32,
        margin_side_effect: v1::MarginSideEffect::None as i32,
        client_order_id: CLIENT_ORDER_ID.to_owned(),
        risk_reducing_exit: None,
        margin_mode: if venue == v1::ExiVenue::Okx && market == v1::MarketType::Futures {
            v1::MarginMode::Cross as i32
        } else {
            v1::MarginMode::Unspecified as i32
        },
        read_back: false,
    }
}

fn find_record<'a>(
    snapshot: &'a v1::CatalogSnapshot,
    symbol: &str,
) -> &'a v1::InstrumentCatalogRecord {
    snapshot
        .instruments
        .iter()
        .find(|record| {
            record
                .instrument
                .as_ref()
                .is_some_and(|instrument| instrument.venue_symbol == symbol)
        })
        .unwrap_or_else(|| panic!("decoded catalog must contain {symbol}"))
}

fn filter_text(
    value: &Option<v1::ExactDecimal>,
    venue: &str,
    market: &str,
    field: &str,
) -> Option<String> {
    value.as_ref().map(|value| {
        format_venue_decimal(value)
            .unwrap_or_else(|error| panic!("{venue} {market} {field} must format: {error}"))
    })
}

#[test]
fn documented_request_signatures_are_exact() {
    // The preimages follow each venue's authentication page. The literal
    // signatures were calculated independently with OpenSSL HMAC-SHA256.
    let binance_builder = binance::BinanceRequestBuilder::new(
        VenueDefinition::for_venue(v1::ExiVenue::Binance).production_endpoints(),
        &credentials(None),
        5_000,
    )
    .expect("Binance documented receive window must be accepted");
    let binance_request = binance_builder
        .prepare(
            binance::BinanceEndpoint::SpotOrder,
            binance::BinanceHttpMethod::Post,
            [
                ("symbol", "LTCBTC"),
                ("side", "BUY"),
                ("type", "LIMIT"),
                ("timeInForce", "GTC"),
                ("quantity", "1"),
                ("price", "0.1"),
            ],
            1_499_827_319_559,
        )
        .expect("Binance documented request must build");
    let binance_query = binance_request
        .url
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        binance_query
            .last()
            .map(|(key, value)| (key.as_str(), value.as_str())),
        Some((
            "signature",
            "c51a88e22dc770ce009fee43dcca0bb52c493885654181d29599317cfda1d08b"
        )),
        "Binance must sign the exact encoded query bytes"
    );

    let bybit_lifecycle = bybit::BybitPrivateLifecycleCodec::new(
        &VenueDefinition::for_venue(v1::ExiVenue::Bybit).production_endpoints(),
        &credentials(None),
    )
    .expect("Bybit unified private endpoint must build");
    let bybit_message: serde_json::Value = serde_json::from_str(
        bybit_lifecycle
            .authentication_message(1_499_827_319_559)
            .expect("Bybit documented authentication must build")
            .expose_secret(),
    )
    .expect("Bybit authentication must be JSON");
    assert_eq!(
        bybit_message
            .pointer("/args/2")
            .and_then(serde_json::Value::as_str),
        Some("fa457163d936af931f35167c9d5980efc6716638eda9dd4c233e84152cf9d1bf"),
        "Bybit must sign GET/realtime followed by the expiry"
    );

    let okx_lifecycle = okx::OkxPrivateLifecycleCodec::new(
        &VenueDefinition::for_venue(v1::ExiVenue::Okx).production_endpoints(),
        &credentials(Some("test-passphrase")),
    )
    .expect("OKX private endpoint and passphrase must build");
    let okx_message: serde_json::Value = serde_json::from_str(
        okx_lifecycle
            .authentication_message(1_597_026_383_085)
            .expect("OKX documented authentication must build")
            .expose_secret(),
    )
    .expect("OKX authentication must be JSON");
    assert_eq!(
        okx_message
            .pointer("/args/0/sign")
            .and_then(serde_json::Value::as_str),
        Some("oU2IZDT6weIcYGivOqv4pw37iM5XCbmASdht2LLXxxM="),
        "OKX must base64-encode the HMAC of timestamp, method and login path"
    );

    let mexc_builder = mexc::MexcRequestBuilder::new(&mexc_config(), v1::MarketType::Spot)
        .expect("MEXC spot request builder must accept its configured window");
    let mexc_call = mexc::MexcRestCall::new(
        mexc::MexcEndpoint::SpotOrder,
        mexc::MexcHttpMethod::Get,
        [("symbol", "BTCUSDT")],
        None,
    )
    .expect("MEXC documented signed query must build");
    let mexc_request = mexc_builder
        .prepare(&mexc_call, 1_499_827_319_559)
        .expect("MEXC documented signed query must prepare");
    let mexc_query = mexc_request
        .url
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        mexc_query
            .last()
            .map(|(key, value)| (key.as_str(), value.as_str())),
        Some((
            "signature",
            "63f8a8683be9d16796459666c9fad394d1624e739656b6f18431537c9ad9ce83"
        )),
        "MEXC spot must sign the exact query bytes and put the signature in the query"
    );
}

#[cfg(feature = "corpora")]
#[test]
fn retained_catalogs_preserve_symbols_filters_and_contract_sizes() {
    let cases = [
        (
            v1::ExiVenue::Binance,
            v1::MarketType::Spot,
            "binance/spot-20261008/catalogs/000.body",
            "ETHUSDT",
            "0.01",
            "0.0001",
            Some("0.0001"),
            Some("9000"),
            Some("5"),
            Some("0.01"),
            Some("1000000"),
            None,
        ),
        (
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            "binance/futures-20261008/catalogs/000.body",
            "ETHUSDT",
            "0.01",
            "0.001",
            Some("0.001"),
            Some("10000"),
            Some("20"),
            Some("39.86"),
            Some("306177"),
            None,
        ),
        (
            v1::ExiVenue::Bybit,
            v1::MarketType::Spot,
            "bybit/spot-20261008/catalogs/000.body",
            "ETHUSDT",
            "0.01",
            "0.00001",
            None,
            Some("8118"),
            Some("5"),
            None,
            None,
            None,
        ),
        (
            v1::ExiVenue::Okx,
            v1::MarketType::Spot,
            "okx/spot-20261008/catalogs/000.body",
            "ETH-USDT",
            "0.01",
            "0.000001",
            Some("0.0001"),
            Some("999999999999"),
            None,
            None,
            None,
            None,
        ),
        (
            v1::ExiVenue::Okx,
            v1::MarketType::Futures,
            "okx/futures-20261008/catalogs/000.body",
            "ETH-USDT-SWAP",
            "0.01",
            "0.001",
            Some("0.001"),
            Some("10000000"),
            None,
            None,
            None,
            Some("0.1"),
        ),
        (
            v1::ExiVenue::Mexc,
            v1::MarketType::Spot,
            "mexc/spot-20261008/catalogs/000.body",
            "ETHUSDT",
            "0.01",
            "0.00001",
            Some("0.0001"),
            None,
            Some("1"),
            None,
            None,
            None,
        ),
        (
            v1::ExiVenue::Mexc,
            v1::MarketType::Futures,
            "mexc/futures-20261008/catalogs/000.body",
            "ETH_USDT",
            "0.01",
            "0.01",
            Some("0.01"),
            Some("2000"),
            None,
            None,
            None,
            Some("0.01"),
        ),
    ];

    for (
        venue,
        market,
        path,
        native_symbol,
        tick,
        step,
        minimum_quantity,
        maximum_quantity,
        minimum_notional,
        minimum_price,
        maximum_price,
        contract_size,
    ) in cases
    {
        let body = corpora::read(path);
        let snapshot = match venue {
            v1::ExiVenue::Binance => binance::decode_catalog(market, &body, observed_at())
                .map_err(|error| error.to_string()),
            v1::ExiVenue::Bybit => bybit::decode_catalog(market, &body, observed_at())
                .map_err(|error| error.to_string()),
            v1::ExiVenue::Okx => {
                okx::decode_catalog(market, &body, observed_at()).map_err(|error| error.to_string())
            }
            v1::ExiVenue::Mexc => mexc::decode_catalog(market, &body, observed_at())
                .map_err(|error| error.to_string()),
            _ => unreachable!(),
        }
        .unwrap_or_else(|error| {
            panic!("{venue:?} {market:?} retained catalog must decode: {error}")
        });
        let record = find_record(&snapshot, "ETHUSDT");
        let identity = record
            .instrument
            .as_ref()
            .expect("catalog record must carry identity");
        let provenance = record
            .provenance
            .as_ref()
            .expect("catalog record must carry native provenance");
        let filters = record
            .filters
            .as_ref()
            .expect("catalog record must carry filters");
        assert_eq!(
            identity.venue_symbol, "ETHUSDT",
            "canonical symbol must be stable"
        );
        assert_eq!(
            provenance.native_symbol, native_symbol,
            "{venue:?} {market:?} native symbol must round-trip through catalog provenance"
        );
        assert_eq!(
            decimal_text(filters.tick_size.as_ref().expect("tick must be stated")),
            tick,
            "{venue:?} {market:?} tick must match the retained venue catalog"
        );
        assert_eq!(
            filter_text(&filters.step_size, "venue", "market", "step"),
            Some(step.to_owned()),
            "{venue:?} {market:?} step must match the retained venue catalog"
        );
        assert_eq!(
            filter_text(&filters.min_quantity, "venue", "market", "minimum quantity").as_deref(),
            minimum_quantity,
            "{venue:?} {market:?} minimum quantity must match the retained venue catalog"
        );
        assert_eq!(
            filter_text(&filters.max_quantity, "venue", "market", "maximum quantity").as_deref(),
            maximum_quantity,
            "{venue:?} {market:?} maximum quantity must match the retained venue catalog"
        );
        assert_eq!(
            filter_text(&filters.min_notional, "venue", "market", "minimum notional").as_deref(),
            minimum_notional,
            "{venue:?} {market:?} minimum notional or its absence must match the venue statement"
        );
        assert_eq!(
            filter_text(&filters.min_price, "venue", "market", "minimum price").as_deref(),
            minimum_price,
            "{venue:?} {market:?} minimum price band must match the retained venue catalog"
        );
        assert_eq!(
            filter_text(&filters.max_price, "venue", "market", "maximum price").as_deref(),
            maximum_price,
            "{venue:?} {market:?} maximum price band must match the retained venue catalog"
        );
        assert_eq!(
            provenance
                .contract_size
                .as_ref()
                .map(decimal_text)
                .as_deref(),
            contract_size,
            "{venue:?} {market:?} contract size must match the retained venue catalog"
        );
    }

    let bybit_futures_bodies = [
        corpora::read("bybit/futures-20261008/catalogs/000.body"),
        corpora::read("bybit/futures-20261008/catalogs/001.body"),
    ];
    let bybit_snapshot = bybit::decode_catalog_pages(
        v1::MarketType::Futures,
        bybit_futures_bodies.iter().map(Vec::as_slice),
        observed_at(),
    )
    .expect("all retained Bybit futures catalog pages must decode");
    let bybit_eth = find_record(&bybit_snapshot, "ETHUSDT");
    let bybit_filters = bybit_eth
        .filters
        .as_ref()
        .expect("Bybit filters must exist");
    assert_eq!(
        filter_text(
            &bybit_filters.min_notional,
            "Bybit",
            "futures",
            "minimum notional"
        )
        .as_deref(),
        Some("5"),
        "Bybit futures minimum notional must match minNotionalValue"
    );

    let okx_identity = find_record(
        &okx::decode_catalog(
            v1::MarketType::Futures,
            &corpora::read("okx/futures-20261008/catalogs/000.body"),
            observed_at(),
        )
        .expect("OKX futures catalog must decode"),
        "ETHUSDT",
    )
    .instrument
    .clone()
    .expect("OKX record must carry identity");
    let okx_native = okx::native_instrument(&okx_identity).expect("canonical OKX symbol must map");
    assert_eq!(
        okx_native.native_instrument_id, "ETH-USDT-SWAP",
        "OKX canonical-to-native mapping must preserve the retained instrument id"
    );
    assert_eq!(
        mexc::mexc_futures_wire_symbol("ETHUSDT").as_deref(),
        Some("ETH_USDT"),
        "MEXC canonical-to-native mapping must insert the documented separator"
    );
}

fn binance_parameter<'a>(call: &'a binance::BinanceRestCall, name: &str) -> Option<&'a str> {
    call.parameters()
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

fn bybit_parameter(call: &bybit::BybitRestCall, name: &str) -> Option<String> {
    call.parameters()
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.query_value())
}

fn okx_parameter(call: &okx::OkxRestCall, name: &str) -> Option<String> {
    call.parameters()
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.text())
}

fn mexc_query<'a>(call: &'a mexc::MexcRestCall, name: &str) -> Option<&'a str> {
    call.query()
        .iter()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

#[cfg(feature = "corpora")]
#[test]
fn order_builders_cover_declared_order_forms_and_refusals() {
    for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
        let wallet = if market == v1::MarketType::Spot {
            v1::WalletKind::Spot
        } else {
            v1::WalletKind::Futures
        };
        for (constraint, expected) in [
            (v1::OrderExecutionConstraint::Gtc, "GTC"),
            (v1::OrderExecutionConstraint::Ioc, "IOC"),
            (v1::OrderExecutionConstraint::Fok, "FOK"),
            (v1::OrderExecutionConstraint::PostOnly, "GTX"),
        ] {
            let request = place_order(
                v1::ExiVenue::Binance,
                market,
                wallet,
                v1::OrderType::Limit,
                Some(constraint),
                "0.01",
            );
            let call =
                binance::BinanceExecutionCodec::place_order(&request).unwrap_or_else(|error| {
                    panic!("Binance {market:?} {constraint:?} must build: {error}")
                });
            if market == v1::MarketType::Spot
                && constraint == v1::OrderExecutionConstraint::PostOnly
            {
                assert_eq!(
                    binance_parameter(&call, "type"),
                    Some("LIMIT_MAKER"),
                    "Binance spot post-only must use LIMIT_MAKER"
                );
                assert_eq!(
                    binance_parameter(&call, "timeInForce"),
                    None,
                    "Binance spot LIMIT_MAKER must not invent a timeInForce"
                );
            } else {
                assert_eq!(
                    binance_parameter(&call, "timeInForce"),
                    Some(expected),
                    "Binance {market:?} {constraint:?} must use the documented token"
                );
            }
            assert_eq!(
                binance_parameter(&call, "newClientOrderId"),
                Some(CLIENT_ORDER_ID),
                "Binance must preserve the EXI client-order-id namespace"
            );
        }
        let market_call = binance::BinanceExecutionCodec::place_order(&place_order(
            v1::ExiVenue::Binance,
            market,
            wallet,
            v1::OrderType::Market,
            None,
            "0.01",
        ))
        .expect("Binance market order must build");
        assert_eq!(binance_parameter(&market_call, "type"), Some("MARKET"));
    }

    let mut binance_hedge = place_order(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        v1::WalletKind::Futures,
        v1::OrderType::Market,
        None,
        "0.01",
    );
    binance_hedge.side = v1::OrderSide::Sell as i32;
    binance_hedge.reduce_only = true;
    binance_hedge.position_side = v1::PositionSide::Long as i32;
    let binance_hedge_call = binance::BinanceExecutionCodec::place_order(&binance_hedge)
        .expect("Binance futures reduce-only long-side close must build");
    assert_eq!(
        binance_parameter(&binance_hedge_call, "reduceOnly"),
        Some("true")
    );
    assert_eq!(
        binance_parameter(&binance_hedge_call, "positionSide"),
        Some("LONG")
    );

    for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
        let wallet = if market == v1::MarketType::Spot {
            v1::WalletKind::Spot
        } else {
            v1::WalletKind::Futures
        };
        for (constraint, expected) in [
            (v1::OrderExecutionConstraint::Gtc, "GTC"),
            (v1::OrderExecutionConstraint::Ioc, "IOC"),
            (v1::OrderExecutionConstraint::Fok, "FOK"),
            (v1::OrderExecutionConstraint::PostOnly, "PostOnly"),
        ] {
            let call = bybit::BybitExecutionCodec::place_order(&place_order(
                v1::ExiVenue::Bybit,
                market,
                wallet,
                v1::OrderType::Limit,
                Some(constraint),
                "0.01",
            ))
            .unwrap_or_else(|error| panic!("Bybit {market:?} {constraint:?} must build: {error}"));
            assert_eq!(
                bybit_parameter(&call, "timeInForce").as_deref(),
                Some(expected),
                "Bybit {market:?} {constraint:?} must use the documented token"
            );
            assert_eq!(
                bybit_parameter(&call, "orderLinkId").as_deref(),
                Some(CLIENT_ORDER_ID),
                "Bybit must preserve the EXI client-order-id namespace"
            );
        }
        let market_call = bybit::BybitExecutionCodec::place_order(&place_order(
            v1::ExiVenue::Bybit,
            market,
            wallet,
            v1::OrderType::Market,
            None,
            "0.01",
        ))
        .expect("Bybit market order must build");
        assert_eq!(
            bybit_parameter(&market_call, "orderType").as_deref(),
            Some("Market")
        );
    }

    let mut bybit_hedge = place_order(
        v1::ExiVenue::Bybit,
        v1::MarketType::Futures,
        v1::WalletKind::Futures,
        v1::OrderType::Market,
        None,
        "0.01",
    );
    bybit_hedge.side = v1::OrderSide::Sell as i32;
    bybit_hedge.reduce_only = true;
    bybit_hedge.position_side = v1::PositionSide::Short as i32;
    let bybit_hedge_call = bybit::BybitExecutionCodec::place_order(&bybit_hedge)
        .expect("Bybit futures reduce-only short-side order must build");
    assert_eq!(
        bybit_parameter(&bybit_hedge_call, "reduceOnly").as_deref(),
        Some("true")
    );
    assert_eq!(
        bybit_parameter(&bybit_hedge_call, "positionIdx").as_deref(),
        Some("2")
    );

    let okx_spot_body = corpora::read("okx/spot-20261008/catalogs/000.body");
    let okx_futures_body = corpora::read("okx/futures-20261008/catalogs/000.body");
    okx::decode_catalog(v1::MarketType::Spot, &okx_spot_body, observed_at())
        .expect("OKX spot mapping must load");
    okx::decode_catalog(v1::MarketType::Futures, &okx_futures_body, observed_at())
        .expect("OKX futures mapping must load");
    for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
        let wallet = if market == v1::MarketType::Spot {
            v1::WalletKind::Spot
        } else {
            v1::WalletKind::Futures
        };
        let quantity = "0.2";
        for (constraint, expected) in [
            (v1::OrderExecutionConstraint::Gtc, "limit"),
            (v1::OrderExecutionConstraint::Ioc, "ioc"),
            (v1::OrderExecutionConstraint::Fok, "fok"),
            (v1::OrderExecutionConstraint::PostOnly, "post_only"),
        ] {
            let call = okx::OkxExecutionCodec::place_order(&place_order(
                v1::ExiVenue::Okx,
                market,
                wallet,
                v1::OrderType::Limit,
                Some(constraint),
                quantity,
            ))
            .unwrap_or_else(|error| panic!("OKX {market:?} {constraint:?} must build: {error}"));
            assert_eq!(
                okx_parameter(&call, "ordType").as_deref(),
                Some(expected),
                "OKX {market:?} {constraint:?} must use the documented token"
            );
            assert_eq!(
                okx_parameter(&call, "clOrdId").as_deref(),
                Some(CLIENT_ORDER_ID),
                "OKX must preserve the compact alphanumeric EXI namespace"
            );
        }
        let market_call = okx::OkxExecutionCodec::place_order(&place_order(
            v1::ExiVenue::Okx,
            market,
            wallet,
            v1::OrderType::Market,
            None,
            quantity,
        ))
        .expect("OKX market order must build");
        assert_eq!(
            okx_parameter(&market_call, "ordType").as_deref(),
            Some("market")
        );
    }
    let optimal = okx::OkxExecutionCodec::place_order(&place_order(
        v1::ExiVenue::Okx,
        v1::MarketType::Futures,
        v1::WalletKind::Futures,
        v1::OrderType::OptimalLimitIoc,
        None,
        "0.2",
    ))
    .expect("OKX futures optimal-limit IOC must build");
    assert_eq!(
        okx_parameter(&optimal, "ordType").as_deref(),
        Some("optimal_limit_ioc")
    );
    let optimal_spot = okx::OkxExecutionCodec::place_order(&place_order(
        v1::ExiVenue::Okx,
        v1::MarketType::Spot,
        v1::WalletKind::Spot,
        v1::OrderType::OptimalLimitIoc,
        None,
        "0.2",
    ));
    assert!(
        optimal_spot.is_err(),
        "OKX spot must refuse futures-only optimal-limit IOC"
    );
    let mut okx_hedge = place_order(
        v1::ExiVenue::Okx,
        v1::MarketType::Futures,
        v1::WalletKind::Futures,
        v1::OrderType::Market,
        None,
        "0.2",
    );
    okx_hedge.position_side = v1::PositionSide::Long as i32;
    assert!(
        okx::OkxExecutionCodec::place_order(&okx_hedge).is_err(),
        "OKX must refuse a hedge side because this request shape selects net mode only"
    );

    let mexc_spot_gtc = mexc::MexcSpotExecutionCodec::place_order(&place_order(
        v1::ExiVenue::Mexc,
        v1::MarketType::Spot,
        v1::WalletKind::Spot,
        v1::OrderType::Limit,
        Some(v1::OrderExecutionConstraint::Gtc),
        "0.01",
    ))
    .expect("MEXC spot GTC must build");
    assert_eq!(mexc_query(mexc_spot_gtc.submit(), "type"), Some("LIMIT"));
    let mexc_spot_post = mexc::MexcSpotExecutionCodec::place_order(&place_order(
        v1::ExiVenue::Mexc,
        v1::MarketType::Spot,
        v1::WalletKind::Spot,
        v1::OrderType::Limit,
        Some(v1::OrderExecutionConstraint::PostOnly),
        "0.01",
    ))
    .expect("MEXC spot post-only must build");
    assert_eq!(
        mexc_query(mexc_spot_post.submit(), "type"),
        Some("LIMIT_MAKER")
    );
    let mexc_spot_market = mexc::MexcSpotExecutionCodec::place_order(&place_order(
        v1::ExiVenue::Mexc,
        v1::MarketType::Spot,
        v1::WalletKind::Spot,
        v1::OrderType::Market,
        None,
        "0.01",
    ))
    .expect("MEXC spot market must build");
    assert_eq!(
        mexc_query(mexc_spot_market.submit(), "type"),
        Some("MARKET")
    );
    assert!(
        mexc::MexcSpotExecutionCodec::place_order(&place_order(
            v1::ExiVenue::Mexc,
            v1::MarketType::Spot,
            v1::WalletKind::Spot,
            v1::OrderType::Limit,
            Some(v1::OrderExecutionConstraint::Ioc),
            "0.01",
        ))
        .is_err(),
        "MEXC spot must refuse the IOC form it does not declare"
    );

    mexc::decode_catalog(
        v1::MarketType::Futures,
        &corpora::read("mexc/futures-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("MEXC futures contract sizes must load");
    let mexc_settings = mexc::config::MexcFuturesOrderSettings::new(
        mexc::config::MexcFuturesOpenType::Cross,
        Some(10),
    )
    .expect("documented MEXC leverage must build");
    let mexc_futures = mexc::MexcFuturesExecutionCodec::new(mexc_settings);
    for (constraint, expected_type) in [
        (v1::OrderExecutionConstraint::Gtc, 1),
        (v1::OrderExecutionConstraint::PostOnly, 2),
    ] {
        let plan = mexc_futures
            .place_order(&place_order(
                v1::ExiVenue::Mexc,
                v1::MarketType::Futures,
                v1::WalletKind::Futures,
                v1::OrderType::Limit,
                Some(constraint),
                "0.02",
            ))
            .unwrap_or_else(|error| panic!("MEXC futures {constraint:?} must build: {error}"));
        let body: serde_json::Value = serde_json::from_str(
            plan.submit()
                .body()
                .expect("MEXC futures placement must have JSON body"),
        )
        .expect("MEXC futures placement body must be JSON");
        assert_eq!(
            body["type"], expected_type,
            "MEXC futures type code must match docs"
        );
        assert_eq!(
            body["vol"], "2",
            "MEXC must convert 0.02 ETH to two contracts"
        );
        assert_eq!(
            body["externalOid"], CLIENT_ORDER_ID,
            "MEXC futures must preserve the EXI namespace"
        );
    }
    let mexc_futures_market = mexc_futures
        .place_order(&place_order(
            v1::ExiVenue::Mexc,
            v1::MarketType::Futures,
            v1::WalletKind::Futures,
            v1::OrderType::Market,
            None,
            "0.02",
        ))
        .expect("MEXC futures market must build");
    let body: serde_json::Value = serde_json::from_str(
        mexc_futures_market
            .submit()
            .body()
            .expect("MEXC market placement must have JSON body"),
    )
    .expect("MEXC market body must be JSON");
    assert_eq!(
        body["type"], 5,
        "MEXC market order type is documented code 5"
    );
    assert!(
        mexc_futures
            .place_order(&place_order(
                v1::ExiVenue::Mexc,
                v1::MarketType::Futures,
                v1::WalletKind::Futures,
                v1::OrderType::Limit,
                Some(v1::OrderExecutionConstraint::Fok),
                "0.02",
            ))
            .is_err(),
        "MEXC futures must refuse FOK because the selected native form declares only GTC and post-only"
    );
}

/// The venues these cases decode for.
const VENUES: [v1::ExiVenue; 4] = [
    v1::ExiVenue::Binance,
    v1::ExiVenue::Bybit,
    v1::ExiVenue::Okx,
    v1::ExiVenue::Mexc,
];

/// The registrations these cases decode under: one namespace's `gam` prefix on each venue.
fn gamma_registrations() -> Registrations {
    Registrations::from_rows(VENUES.map(|venue| (venue, "gam".to_owned(), "gamma".to_owned())))
        .expect("one namespace's prefixes never overlap another's")
}

fn gamma_namespaces() -> Namespaces {
    let namespaces = Namespaces::default();
    namespaces.replace(gamma_registrations());
    namespaces
}

#[test]
fn compact_client_order_ids_decode_within_each_venue_rule() {
    let registrations = gamma_registrations();
    for venue in VENUES {
        let declaration = venue_registry::declaration(venue);
        assert!(
            declaration.client_order_id.accepts(CLIENT_ORDER_ID),
            "{venue:?} must accept the compact gamma client-order-id namespace"
        );
        assert_eq!(
            registrations.owner(venue as i32, CLIENT_ORDER_ID),
            "gamma",
            "{venue:?} must attribute the compact id to gamma"
        );
    }
    assert!(
        !venue_registry::declaration(v1::ExiVenue::Okx)
            .client_order_id
            .accepts("eps-1"),
        "OKX must refuse epsilon's hyphenated id under its alphanumeric-only venue rule"
    );
    assert_eq!(
        registrations.owner(v1::ExiVenue::Okx as i32, "foreign123"),
        FOREIGN_NAMESPACE,
        "an OKX id under no registered prefix must remain foreign"
    );
}

/// A client order ID belongs to the namespace that registered a prefix it starts
/// with on its venue; an ID under no prefix there, or no ID, is foreign. Only the
/// start is judged, so any tail after a prefix keeps the owner. The fixture
/// registers prefixes shaped like one consumer's on all eight venues, with no
/// hyphenated prefix on OKX, whose rule refuses `-`.
///
/// Interface: `Registrations::owner`, `Namespaces::owner` and `Namespaces::replace`.
#[test]
fn registered_prefixes_attribute_client_order_ids_on_every_venue() {
    let venues = [
        (v1::ExiVenue::Binance, "bn"),
        (v1::ExiVenue::Bybit, "bb"),
        (v1::ExiVenue::Mexc, "mx"),
        (v1::ExiVenue::Okx, "ok"),
        (v1::ExiVenue::Kraken, "kr"),
        (v1::ExiVenue::Kucoin, "kc"),
        (v1::ExiVenue::Coinbase, "cb"),
        (v1::ExiVenue::Gateio, "gt"),
    ];
    let compact = |venue: v1::ExiVenue| matches!(venue, v1::ExiVenue::Okx | v1::ExiVenue::Kraken);
    let mut rows = Vec::new();
    for (venue, code) in venues {
        for state in ["1", "2", "3"] {
            let prefix = if compact(venue) {
                format!("{code}a{state}")
            } else {
                format!("{code}_a{state}_")
            };
            rows.push((venue, prefix, "alpha"));
        }
        for market in ["1", "2"] {
            let prefix = if compact(venue) {
                format!("{code}b{market}")
            } else {
                format!("{code}_b{market}_")
            };
            rows.push((venue, prefix, "beta"));
        }
        rows.push((venue, "gam".to_owned(), "gamma"));
        if venue != v1::ExiVenue::Okx {
            rows.push((venue, "delta-".to_owned(), "delta"));
            rows.push((venue, "eps-".to_owned(), "epsilon"));
        }
    }
    for (venue, prefix, _) in &rows {
        assert!(
            venue_registry::declaration(*venue)
                .client_order_id
                .accepts(prefix),
            "{venue:?} must accept prefix {prefix}"
        );
    }
    let registrations = Registrations::from_rows(
        rows.into_iter()
            .map(|(venue, prefix, namespace)| (venue, prefix, namespace.to_owned())),
    )
    .expect("no two namespaces' prefixes overlap on a venue");
    for (venue, code) in venues {
        let v = venue as i32;
        let mut owned = vec![("gamma", "gam0123456789abcde".to_owned())];
        for state in ["1", "2", "3"] {
            owned.push((
                "alpha",
                if compact(venue) {
                    format!("{code}a{state}tabcde234567ab")
                } else {
                    format!("{code}_a{state}_BTCUSDT_t0123456789abcdef")
                },
            ));
        }
        for market in ["1", "2"] {
            owned.push((
                "beta",
                if compact(venue) {
                    format!("{code}b{market}01234567")
                } else {
                    format!("{code}_b{market}_BTCUSDT_01234567")
                },
            ));
        }
        if venue != v1::ExiVenue::Okx {
            owned.push(("delta", "delta-BTCUSDT-123".to_owned()));
            owned.push(("epsilon", "eps-123".to_owned()));
        }
        for (namespace, id) in &owned {
            assert_eq!(registrations.owner(v, id), *namespace, "{venue:?}/{id}");
            assert_eq!(
                registrations.owner(v, &format!("{id}! ")),
                *namespace,
                "{venue:?}: a tail after the prefix is not judged"
            );
            assert_eq!(
                registrations.owner(v, &format!("x{id}")),
                FOREIGN_NAMESPACE,
                "{venue:?}: x{id} starts with no prefix"
            );
        }
        for foreign in ["", "venue-generated-id", "GAM0123", "ga", "eps", "delta"] {
            assert_eq!(
                registrations.owner(v, foreign),
                FOREIGN_NAMESPACE,
                "{venue:?}/{foreign:?}"
            );
        }
    }
    for unregistered in ["eps-123", "delta-123", "bn_a1_BTCUSDT_t0123456789abcdef"] {
        assert_eq!(
            registrations.owner(v1::ExiVenue::Okx as i32, unregistered),
            FOREIGN_NAMESPACE,
            "OKX holds no prefix of {unregistered}"
        );
    }

    let namespaces = Namespaces::default();
    let id = "bn_a1_BTCUSDT_t0123456789abcdef";
    assert_eq!(
        namespaces.owner(v1::ExiVenue::Binance as i32, id),
        FOREIGN_NAMESPACE,
        "an ID is foreign before its prefix is registered"
    );
    namespaces.replace(registrations);
    assert_eq!(
        namespaces.owner(v1::ExiVenue::Binance as i32, id),
        "alpha",
        "the next lookup after a registration carries the owner"
    );
}

/// OKX's candlestick channels up to one day, with their period and whether
/// they open on UTC. The channels without `utc` open on Hong Kong time
/// (UTC+8). Source:
/// www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-candlesticks-channel.
const OKX_CANDLE_CHANNELS: [(&str, i64, bool); 14] = [
    ("candle1m", 60_000, false),
    ("candle3m", 180_000, false),
    ("candle5m", 300_000, false),
    ("candle15m", 900_000, false),
    ("candle30m", 1_800_000, false),
    ("candle1H", 3_600_000, false),
    ("candle2H", 7_200_000, false),
    ("candle4H", 14_400_000, false),
    ("candle6H", 21_600_000, false),
    ("candle12H", 43_200_000, false),
    ("candle1D", 86_400_000, false),
    ("candle6Hutc", 21_600_000, true),
    ("candle12Hutc", 43_200_000, true),
    ("candle1Dutc", 86_400_000, true),
];

#[cfg(feature = "corpora")]
#[test]
fn okx_candle_subscriptions_open_on_utc_interval_boundaries() {
    okx::decode_catalog(
        v1::MarketType::Futures,
        &corpora::read("okx/futures-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("retained OKX catalog must load before subscribing");
    let hong_kong_offset_ms = 8 * 3_600_000;
    let intervals =
        exi_contract::public_kline_interval_variants(v1::ExiVenue::Okx, v1::MarketType::Futures);
    assert!(!intervals.is_empty(), "OKX futures declares candle feeds");
    for interval in intervals {
        let interval_ms = canonical_chart_kline_interval(interval)
            .and_then(|metadata| metadata.boundary.fixed_duration_ms())
            .expect("an admitted interval has a canonical duration");
        let topic = okx::topic_for_feed(&v1::FeedKey {
            instrument: Some(instrument(
                v1::ExiVenue::Okx,
                v1::MarketType::Futures,
                "ETHUSDT",
            )),
            family: v1::EventFamily::Kline as i32,
            parameters: Some(v1::FeedParameters {
                interval: Some(interval.to_owned()),
                ..Default::default()
            }),
        })
        .expect("an admitted OKX candle feed must have a topic");
        // A Hong Kong-time candle lies on the UTC grid only when eight hours
        // is a whole number of its periods.
        assert!(
            OKX_CANDLE_CHANNELS.iter().any(|(channel, period_ms, utc)| {
                *channel == topic.channel
                    && *period_ms == interval_ms
                    && (*utc || hong_kong_offset_ms % interval_ms == 0)
            }),
            "OKX {interval} candles subscribe {}, which does not open on UTC boundaries",
            topic.channel
        );
    }
}

#[test]
fn declarations_limits_and_public_matrix_match_the_venue_guides() {
    let expected = [
        (
            v1::ExiVenue::Binance,
            6_usize,
            15_usize,
            6_000_u32,
            2_400_u32,
        ),
        (v1::ExiVenue::Bybit, 6, 13, 600, 600),
        (v1::ExiVenue::Okx, 6, 15, 20, 20),
        (v1::ExiVenue::Mexc, 6, 9, 20, 20),
    ];
    for (venue, spot_family_count, futures_family_count, spot_capacity, futures_capacity) in
        expected
    {
        let declaration = venue_registry::declaration(venue);
        assert_eq!(
            declaration.public_markets().collect::<BTreeSet<_>>(),
            BTreeSet::from([v1::MarketType::Spot, v1::MarketType::Futures]),
            "{venue:?} guide declares both public markets"
        );
        assert!(
            declaration.execution_markets().all(|market| matches!(
                market.market,
                v1::MarketType::Spot | v1::MarketType::Futures
            )),
            "{venue:?} execution declaration must contain only its two guide markets"
        );
        assert!(
            declaration
                .supports_operation(v1::MarketType::Spot, v1::ExecutionOperation::PlaceOrder,)
                && declaration.supports_operation(
                    v1::MarketType::Futures,
                    v1::ExecutionOperation::PlaceOrder,
                ),
            "{venue:?} guide declares placement for spot and futures"
        );
        assert_eq!(
            public_matrix::supported_families(venue, v1::MarketType::Spot).len(),
            spot_family_count,
            "{venue:?} spot family count must match its guide and public matrix"
        );
        assert_eq!(
            public_matrix::supported_families(venue, v1::MarketType::Futures).len(),
            futures_family_count,
            "{venue:?} futures family count must match its guide and public matrix"
        );
        assert_eq!(
            declaration.rest.spot_capacity, spot_capacity,
            "{venue:?} spot REST budget must match the declared venue budget"
        );
        assert_eq!(
            declaration.rest.futures_capacity, futures_capacity,
            "{venue:?} futures REST budget must match the declared venue budget"
        );
    }

    assert!(
        public_matrix::is_supported(
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            v1::EventFamily::TopTraderRatio,
        ),
        "Binance futures guide declares top-trader ratios"
    );
    assert!(
        !public_matrix::is_supported(
            v1::ExiVenue::Mexc,
            v1::MarketType::Futures,
            v1::EventFamily::Bbo,
        ),
        "MEXC futures guide states no BBO channel"
    );
    assert!(
        public_matrix::is_supported(
            v1::ExiVenue::Okx,
            v1::MarketType::Futures,
            v1::EventFamily::TakerVolume,
        ),
        "OKX futures guide declares REST taker volume"
    );
    assert!(
        public_matrix::is_supported(
            v1::ExiVenue::Bybit,
            v1::MarketType::Futures,
            v1::EventFamily::Liquidation,
        ),
        "Bybit futures guide declares all-liquidation"
    );

    assert_eq!(
        binance::BinanceExecutionCodec::account_identity().request_weight(),
        20,
        "Binance spot account read must charge the documented weight 20"
    );
    assert_eq!(
        bybit::BybitExecutionCodec::place_order(&place_order(
            v1::ExiVenue::Bybit,
            v1::MarketType::Spot,
            v1::WalletKind::Spot,
            v1::OrderType::Market,
            None,
            "0.01",
        ))
        .expect("Bybit placement must build")
        .weight(),
        1,
        "Bybit REST call must charge one request unit"
    );
    assert!(
        matches!(
            venue_registry::declaration(v1::ExiVenue::Binance).public_session_limit,
            PublicSessionLimit::Topics(1)
        ),
        "Binance guide declares one public topic per session"
    );
}

/// OKX's statistics periods up to one day, with their length and whether they
/// open on UTC. The periods without `utc` open on Hong Kong time (UTC+8).
/// Source: www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-contract-taker-volume.
const OKX_STATISTIC_PERIODS: [(&str, i64, bool); 12] = [
    ("5m", 300_000, false),
    ("15m", 900_000, false),
    ("30m", 1_800_000, false),
    ("1H", 3_600_000, false),
    ("2H", 7_200_000, false),
    ("4H", 14_400_000, false),
    ("6H", 21_600_000, false),
    ("12H", 43_200_000, false),
    ("1D", 86_400_000, false),
    ("6Hutc", 21_600_000, true),
    ("12Hutc", 43_200_000, true),
    ("1Dutc", 86_400_000, true),
];

fn okx_statistic_feed(family: v1::EventFamily, interval: &str) -> v1::FeedKey {
    v1::FeedKey {
        instrument: Some(instrument(
            v1::ExiVenue::Okx,
            v1::MarketType::Futures,
            "ETHUSDT",
        )),
        family: family as i32,
        parameters: Some(v1::FeedParameters {
            interval: Some(interval.to_owned()),
            ..Default::default()
        }),
    }
}

#[cfg(feature = "corpora")]
#[test]
fn okx_statistics_poll_utc_periods_and_publish_only_closed_ones() {
    okx::decode_catalog(
        v1::MarketType::Futures,
        &corpora::read("okx/futures-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("retained OKX catalog must load before planning statistics");
    let base = url::Url::parse("https://example.invalid").expect("test endpoint must parse");
    let endpoints = VenueEndpoints {
        spot_rest: base.clone(),
        futures_rest: base.clone(),
        spot_public_ws: base.clone(),
        futures_public_ws: base.clone(),
        spot_business_ws: base.clone(),
        futures_business_ws: base.clone(),
        spot_private_ws: base.clone(),
        futures_private_ws: base,
    };
    let supplement = venue_registry::venue(v1::ExiVenue::Okx)
        .expect("OKX venue must be registered")
        .supplement()
        .expect("OKX statistics supplement must be registered");
    let hong_kong_offset_ms = 8 * 3_600_000;
    for family in [
        v1::EventFamily::TakerVolume,
        v1::EventFamily::LongShortRatio,
        v1::EventFamily::TopTraderRatio,
        v1::EventFamily::OiHistory,
    ] {
        let intervals = exi_contract::public_metric_interval_variants(
            v1::ExiVenue::Okx,
            v1::MarketType::Futures,
            family,
        );
        assert!(!intervals.is_empty(), "OKX declares {family:?} intervals");
        for interval in intervals {
            let interval_ms = canonical_chart_kline_interval(interval)
                .and_then(|metadata| metadata.boundary.fixed_duration_ms())
                .expect("an admitted interval has a canonical duration");
            let plan = supplement
                .plan(
                    &endpoints,
                    okx_statistic_feed(family, interval),
                    1,
                    observed_at().epoch_value,
                )
                .expect("OKX statistics plan must build");
            let query = |name: &str| {
                plan.url
                    .query_pairs()
                    .find(|(key, _)| key == name)
                    .map(|(_, value)| value.into_owned())
            };
            let period = query("period").expect("OKX statistics state a period");
            // A Hong Kong-time period lies on the UTC grid only when eight
            // hours is a whole number of periods.
            assert!(
                OKX_STATISTIC_PERIODS.iter().any(|(token, period_ms, utc)| {
                    *token == period
                        && *period_ms == interval_ms
                        && (*utc || hong_kong_offset_ms % interval_ms == 0)
                }),
                "OKX {family:?} {interval} reads period {period}, which is not UTC-aligned"
            );
            // The newest row may be open, so the answer must hold a second.
            // OKX returns 100 rows when no limit is sent.
            assert!(
                query("limit").is_none_or(|limit| limit.parse::<u32>().is_ok_and(|n| n >= 2)),
                "OKX {family:?} {interval} must ask for a closed period behind the open one"
            );
        }
    }

    // Stand-in until the poll decoder has a capture target: OKX's answer to
    // taker-volume-contract?instId=SOL-USDT-SWAP&period=6Hutc&unit=0&limit=2,
    // read 2026-10-22T20:45:35Z. Its first row is the open 18:00Z period.
    let answer = br#"{"code":"0","data":[["1792692000000","0","192916.64999999999633"],["1792670400000","1216400.44999999999124","1040984.82000000000468"]],"msg":""}"#;
    let receive_ms = 1_792_701_935_000;
    let period_ms = canonical_chart_kline_interval("6h")
        .and_then(|metadata| metadata.boundary.fixed_duration_ms())
        .expect("6h has a canonical duration");
    let rows: serde_json::Value = serde_json::from_slice(answer).expect("stand-in must be JSON");
    let newest_closed = rows["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| row[0].as_str()?.parse::<i64>().ok())
        .filter(|open_ms| open_ms + period_ms <= receive_ms)
        .max()
        .expect("stand-in holds a closed period");
    let receive = v1::Timestamp {
        epoch_value: receive_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    };
    let events = supplement
        .decode(
            RawVenueFrame::new(
                v1::ExiVenue::Okx,
                v1::MarketType::Futures,
                1,
                &receive,
                answer,
            )
            .expect("OKX response frame must be valid"),
            None,
            &okx_statistic_feed(v1::EventFamily::TakerVolume, "6h"),
        )
        .expect("OKX statistics answer must decode");
    let opens: Vec<i64> = events
        .iter()
        .flat_map(|event| &event.contract().source_timestamps)
        .filter(|time| time.kind == v1::TimestampKind::SourceEvent as i32)
        .map(|time| match v1::TimeUnit::try_from(time.unit) {
            Ok(v1::TimeUnit::Seconds) => time.epoch_value * 1_000,
            Ok(v1::TimeUnit::Milliseconds) => time.epoch_value,
            Ok(v1::TimeUnit::Microseconds) => time.epoch_value / 1_000,
            Ok(v1::TimeUnit::Nanoseconds) => time.epoch_value / 1_000_000,
            _ => panic!("a source time states its unit"),
        })
        .collect();
    assert!(
        opens.contains(&newest_closed),
        "OKX statistics must publish the newest closed period"
    );
    assert!(
        opens
            .iter()
            .all(|open_ms| open_ms + period_ms <= receive_ms),
        "OKX statistics must not publish a period still open at receipt: {opens:?}"
    );
}

#[cfg(feature = "corpora")]
#[test]
fn execution_constraints_keep_lowest_order_caps_and_explicit_notional_absence() {
    let binance_spot = binance::BinanceExecutionResponseDecoder::decode_execution_constraints(
        v1::MarketType::Spot,
        "ETHUSDT",
        &binance_symbol_body("binance/spot-20261008/catalogs/000.body", "ETHUSDT"),
    )
    .expect("Binance spot constraints must decode");
    assert_eq!(binance_spot.venue_symbol_live_order_cap, Some(200));
    assert_eq!(
        binance_spot
            .minimum_notional
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("5")
    );
    let binance_futures = binance::BinanceExecutionResponseDecoder::decode_execution_constraints(
        v1::MarketType::Futures,
        "ETHUSDT",
        &binance_symbol_body("binance/futures-20261008/catalogs/000.body", "ETHUSDT"),
    )
    .expect("Binance futures constraints must decode");
    assert_eq!(binance_futures.venue_symbol_live_order_cap, Some(200));

    let bybit_spot = bybit::BybitExecutionResponseDecoder::decode_execution_constraints(
        v1::MarketType::Spot,
        "ETHUSDT",
        &corpora::read("bybit/spot-20261008/catalogs/000.body"),
    )
    .expect("Bybit spot constraints must decode");
    assert_eq!(
        decimal_text(&bybit_spot.minimum_notional.expect("Bybit states a floor")),
        "5"
    );
    let bybit_futures = bybit::BybitExecutionResponseDecoder::decode_execution_constraints(
        v1::MarketType::Futures,
        "ETHUSDT",
        &corpora::read("bybit/futures-20261008/catalogs/000.body"),
    )
    .expect("Bybit futures constraints must decode");
    assert_eq!(
        decimal_text(
            &bybit_futures
                .minimum_notional
                .expect("Bybit states a floor")
        ),
        "5"
    );

    let mexc_spot_snapshot = mexc::decode_catalog(
        v1::MarketType::Spot,
        &corpora::read("mexc/spot-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("MEXC spot catalog constraints must decode");
    let mexc_spot = find_record(&mexc_spot_snapshot, "ETHUSDT")
        .filters
        .as_ref()
        .expect("MEXC spot filters must exist");
    assert_eq!(
        mexc_spot.min_notional.as_ref().map(decimal_text).as_deref(),
        Some("1"),
        "MEXC spot quoteAmountPrecision is its published minimum amount"
    );
    let mexc_futures_snapshot = mexc::decode_catalog(
        v1::MarketType::Futures,
        &corpora::read("mexc/futures-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("MEXC futures catalog constraints must decode");
    let mexc_futures = find_record(&mexc_futures_snapshot, "ETHUSDT")
        .filters
        .as_ref()
        .expect("MEXC futures filters must exist");
    assert!(
        mexc_futures.min_notional.is_none(),
        "MEXC futures guide explicitly states no minimum notional"
    );

    let okx_snapshot = okx::decode_catalog(
        v1::MarketType::Futures,
        &corpora::read("okx/futures-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("OKX catalog must decode");
    let okx_rules = find_record(&okx_snapshot, "ETHUSDT")
        .filters
        .as_ref()
        .expect("OKX filters must exist");
    assert_eq!(
        decimal_text(okx_rules.tick_size.as_ref().expect("OKX tick")),
        "0.01"
    );
    assert_eq!(
        decimal_text(okx_rules.step_size.as_ref().expect("OKX step")),
        "0.001"
    );
}

fn serve_once(body: Vec<u8>) -> (url::Url, std::thread::JoinHandle<()>) {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").expect("loopback listener must bind");
    let address = listener
        .local_addr()
        .expect("loopback listener must have address");
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("loopback request must arrive");
        let mut reader = BufReader::new(
            stream
                .try_clone()
                .expect("loopback request stream must clone"),
        );
        loop {
            let mut line = String::new();
            reader
                .read_line(&mut line)
                .expect("loopback request headers must read");
            if line == "\r\n" {
                break;
            }
        }
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .expect("loopback response headers must write");
        stream
            .write_all(&body)
            .expect("loopback response body must write");
    });
    (
        url::Url::parse(&format!("http://{address}")).expect("loopback venue origin must parse"),
        server,
    )
}

async fn public_execution_constraints(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    body: Vec<u8>,
) -> exi_venues::venue::execution_seam::ExecutionConstraintValues {
    use exi_venues::venue::language::CallScope;
    use std::collections::BTreeMap;
    use std::net::{IpAddr, Ipv4Addr};

    if venue == v1::ExiVenue::Okx {
        okx::decode_catalog(market, &body, observed_at())
            .expect("OKX public constraint read needs retained native mapping");
    }
    let (origin, server) = serve_once(body);
    let adapter = venue_registry::venue(venue).expect("tested venue adapter must exist");
    let credentials = credentials((venue == v1::ExiVenue::Okx).then_some("passphrase"));
    let settings = adapter
        .settings(&BTreeMap::new(), Some(&credentials))
        .expect("venue default settings must build");
    let mut endpoints = VenueDefinition::for_venue(venue).production_endpoints();
    endpoints.spot_rest = origin.clone();
    endpoints.futures_rest = origin;
    let config = VenueConfig {
        venue,
        http: http_settings(),
        settings,
        credentials: Some(credentials),
        account: Some(exi_venues::VenueAccount {
            account_uid: "account-a".to_owned(),
            venue_account_id: (venue == v1::ExiVenue::Okx).then(|| "native-account-a".to_owned()),
        }),
        endpoints_override: Some(endpoints),
    };
    let authority = exi_venues::RestAuthority::new(
        std::slice::from_ref(&config),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        exi_venues::SafetyReservations::default(),
        exi_venues::clock::WallClock::System,
    )
    .expect("loopback REST authority must build");
    let execution = adapter
        .execution(
            &config,
            reqwest::Client::new(),
            authority,
            Namespaces::default(),
        )
        .expect("venue execution surface must build");
    let result = execution
        .execution_constraints(
            CallScope::new("venue-tests", None),
            &instrument(venue, market, "ETHUSDT"),
        )
        .await
        .unwrap_or_else(|failure| panic!("{venue:?} {market:?} constraints failed: {failure:?}"));
    server.join().expect("loopback venue server must finish");
    result
}

#[cfg(feature = "corpora")]
#[tokio::test(flavor = "current_thread")]
async fn public_execution_constraints_use_each_lowest_documented_order_cap() {
    let cases = [
        (
            v1::ExiVenue::Binance,
            v1::MarketType::Spot,
            binance_symbol_body("binance/spot-20261008/catalogs/000.body", "ETHUSDT"),
            200,
        ),
        (
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            binance_symbol_body("binance/futures-20261008/catalogs/000.body", "ETHUSDT"),
            200,
        ),
        (
            v1::ExiVenue::Bybit,
            v1::MarketType::Spot,
            corpora::read("bybit/spot-20261008/catalogs/000.body"),
            500,
        ),
        (
            v1::ExiVenue::Bybit,
            v1::MarketType::Futures,
            corpora::read("bybit/futures-20261008/catalogs/000.body"),
            500,
        ),
        (
            v1::ExiVenue::Okx,
            v1::MarketType::Spot,
            corpora::read("okx/spot-20261008/catalogs/000.body"),
            500,
        ),
        (
            v1::ExiVenue::Okx,
            v1::MarketType::Futures,
            corpora::read("okx/futures-20261008/catalogs/000.body"),
            500,
        ),
        (
            v1::ExiVenue::Mexc,
            v1::MarketType::Spot,
            corpora::read("mexc/spot-20261008/catalogs/000.body"),
            500,
        ),
        (
            v1::ExiVenue::Mexc,
            v1::MarketType::Futures,
            corpora::read("mexc/futures-20261008/catalogs/000.body"),
            50,
        ),
    ];
    for (venue, market, body, expected_cap) in cases {
        let constraints = public_execution_constraints(venue, market, body).await;
        assert_eq!(
            constraints.venue_symbol_live_order_cap,
            Some(expected_cap),
            "{venue:?} {market:?} must publish the lowest documented live-order cap"
        );
    }
}

#[test]
fn margin_tiers_keep_native_bounds_deductions_and_additive_steps() {
    let binance_scope = account_scope(v1::ExiVenue::Binance, v1::WalletKind::Futures);
    let binance_instrument = instrument(v1::ExiVenue::Binance, v1::MarketType::Futures, "ETHUSDT");
    let binance_request = v1::GetLeverageBracketsRequest {
        context: Some(read_context(&binance_scope)),
        account_scope: Some(binance_scope),
        instrument: Some(binance_instrument),
    };
    let binance_tiers = binance::BinanceExecutionResponseDecoder::decode_leverage_brackets(
        &binance_request,
        br#"[{"symbol":"ETHUSDT","notionalCoef":"1.50","brackets":[{"bracket":1,"initialLeverage":75,"notionalCap":10000,"notionalFloor":0,"maintMarginRatio":"0.0065","cum":"0"},{"bracket":2,"initialLeverage":50,"notionalCap":50000,"notionalFloor":10000,"maintMarginRatio":"0.01","cum":"35"}]}]"#,
        1_700_000_000_000,
        "https://developers.binance.com/docs/derivatives/usds-margined-futures/account/rest-api/Notional-and-Leverage-Brackets".to_owned(),
        None,
    )
    .expect("Binance documented leverage brackets must decode");
    let table = binance_tiers
        .table
        .expect("Binance bracket table must be present");
    assert_eq!(
        table.tiers.len(),
        2,
        "Binance must keep every documented tier"
    );
    assert_eq!(
        table.tiers[1]
            .maintenance_deduction
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("35"),
        "Binance must keep the venue's cumulative maintenance deduction"
    );
    assert_eq!(
        binance_tiers
            .notional_coefficient
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("1.5"),
        "Binance must carry notionalCoef without applying it"
    );

    let bybit_instrument = instrument(v1::ExiVenue::Bybit, v1::MarketType::Futures, "ETHUSDT");
    let bybit_tiers = venue_registry::venue(v1::ExiVenue::Bybit)
        .expect("Bybit adapter must exist")
        .risk_tiers(v1::MarketType::Futures)
        .expect("Bybit futures risk tiers must be declared")
        .decode(
            br#"{"retCode":0,"retMsg":"OK","result":{"category":"linear","nextPageCursor":"","list":[{"id":1,"symbol":"ETHUSDT","riskLimitValue":"2000000","maintenanceMargin":"0.005","initialMargin":"0.01","maxLeverage":"100","mmDeduction":""}]}}"#,
            &bybit_instrument,
        )
        .expect("Bybit documented risk-limit row must decode");
    assert_eq!(
        bybit_tiers[0]
            .notional_cap
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("2000000"),
        "Bybit must keep the tier's notional cap"
    );
    assert!(
        bybit_tiers[0].maintenance_deduction.is_none(),
        "Bybit's empty deduction must remain absent"
    );

    let mexc_instrument = instrument(v1::ExiVenue::Mexc, v1::MarketType::Futures, "ETHUSDT");
    let mexc_tiers = venue_registry::venue(v1::ExiVenue::Mexc)
        .expect("MEXC adapter must exist")
        .risk_tiers(v1::MarketType::Futures)
        .expect("MEXC futures risk tiers must be declared")
        .decode(
            br#"{"success":true,"code":0,"data":{"symbol":"ETH_USDT","riskLimitType":"BY_VOLUME","riskLimitMode":"INCREASE","riskLimitCustom":null,"riskBaseVol":"10000","riskIncrVol":"5000","maintenanceMarginRate":"0.005","riskIncrMmr":"0.001","initialMarginRate":"0.01","riskIncrImr":"0.002","riskLevelLimit":3,"liquidationFeeRate":"0.0005"}}"#,
            &mexc_instrument,
        )
        .expect("MEXC documented additive risk schedule must decode");
    assert_eq!(
        mexc_tiers.len(),
        3,
        "MEXC additive schedule must produce its three levels"
    );
    assert_eq!(
        mexc_tiers[2]
            .contract_quantity_cap
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("20000"),
        "MEXC level three cap must be base plus two increments"
    );
    assert_eq!(
        mexc_tiers[2]
            .maintenance_margin_rate
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("0.007"),
        "MEXC level three maintenance rate must be base plus two increments"
    );
    assert!(
        mexc_tiers
            .iter()
            .all(|tier| tier.maximum_leverage.is_none()),
        "MEXC additive schedule states no per-tier maximum leverage"
    );
}

#[cfg(feature = "corpora")]
#[test]
fn settled_funding_keeps_source_time_rate_and_documented_period() {
    use exi_venues::venue::historical::FundingRatePageRequest;

    const SETTLEMENT_MS: i64 = 1_700_000_000_000;
    let boundary_rows = Vec::new();
    let cases: [(v1::ExiVenue, &[u8], Option<u64>); 4] = [
        (
            v1::ExiVenue::Binance,
            br#"[{"symbol":"ETHUSDT","fundingTime":1700000000000,"fundingRate":"0.0001","markPrice":"2000","rateType":"Regular"}]"#,
            None,
        ),
        (
            v1::ExiVenue::Bybit,
            br#"{"retCode":0,"retMsg":"OK","result":{"category":"linear","list":[{"symbol":"ETHUSDT","fundingRate":"0.0001","fundingRateTimestamp":"1700000000000"}]}}"#,
            None,
        ),
        (
            v1::ExiVenue::Okx,
            br#"{"code":"0","msg":"","data":[{"instId":"ETH-USDT-SWAP","fundingTime":"1700000000000","realizedRate":"0.0001"}]}"#,
            None,
        ),
        (
            v1::ExiVenue::Mexc,
            br#"{"success":true,"code":0,"data":{"currentPage":1,"totalPage":1,"resultList":[{"symbol":"ETH_USDT","settleTime":1700000000000,"fundingRate":"0.0001","collectCycle":8}]}}"#,
            Some(8 * 60 * 60 * 1_000),
        ),
    ];

    okx::decode_catalog(
        v1::MarketType::Futures,
        &corpora::read("okx/futures-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("OKX funding decoder needs retained native mapping");
    for (venue, body, expected_interval_ms) in cases {
        let identity = instrument(venue, v1::MarketType::Futures, "ETHUSDT");
        let request = FundingRatePageRequest {
            instrument: &identity,
            start_ms: SETTLEMENT_MS,
            end_exclusive_ms: SETTLEMENT_MS + 60_000,
            observed_at_ms: SETTLEMENT_MS + 60_000,
            page_size: 10,
            boundary_rows: &boundary_rows,
        };
        let page = venue_registry::venue(venue)
            .expect("venue adapter must exist")
            .funding_history(v1::MarketType::Futures)
            .expect("venue guide declares futures funding history")
            .decode_funding_rates(body, &request)
            .unwrap_or_else(|error| {
                panic!("{venue:?} documented funding row must decode: {error}")
            });
        assert_eq!(
            page.rates.len(),
            1,
            "{venue:?} must return the stated settlement"
        );
        let rate = &page.rates[0];
        assert_eq!(
            rate.funding_time.as_ref().map(|time| time.epoch_value),
            Some(SETTLEMENT_MS),
            "{venue:?} must preserve the venue settlement time"
        );
        assert_eq!(
            rate.rate.as_ref().map(decimal_text).as_deref(),
            Some("0.0001"),
            "{venue:?} must preserve the settled rate, not a prediction"
        );
        assert_eq!(
            rate.interval_ms, expected_interval_ms,
            "{venue:?} must carry a period only when the venue states it"
        );
    }
}

#[cfg(feature = "corpora")]
#[test]
fn okx_margin_tiers_use_the_native_instrument_family() {
    let body = corpora::read("okx/futures-20261008/catalogs/000.body");
    let snapshot = okx::decode_catalog(v1::MarketType::Futures, &body, observed_at())
        .expect("OKX catalog must decode");
    let identity = find_record(&snapshot, "ETHUSDT")
        .instrument
        .as_ref()
        .expect("OKX record must carry identity");
    let raw: serde_json::Value =
        serde_json::from_slice(&body).expect("retained OKX catalog must be JSON");
    let stated_family = raw["data"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|row| row["instId"] == "ETH-USDT-SWAP")
        .and_then(|row| row["instFamily"].as_str())
        .expect("retained OKX catalog must state ETH-USDT-SWAP's instFamily");
    let risk_tiers = venue_registry::venue(v1::ExiVenue::Okx)
        .expect("OKX adapter must exist")
        .risk_tiers(v1::MarketType::Futures)
        .expect("OKX futures risk tiers must be declared");
    let mut url = url::Url::parse("https://example.invalid").expect("test endpoint must parse");
    risk_tiers
        .request(&mut url, identity)
        .expect("OKX position-tier request must build");
    assert_eq!(
        url.query_pairs()
            .find(|(name, _)| name == "instFamily")
            .map(|(_, value)| value.into_owned()),
        Some(stated_family.to_owned()),
        "OKX position tiers must ask for the family the catalog states"
    );
    let tiers = risk_tiers
        .decode(
            br#"{"code":"0","msg":"","data":[{"instFamily":"ETH-USDT","tier":"1","minSz":"0","maxSz":"1000","mmr":"0.0065","imr":"0.01","maxLever":"100"}]}"#,
            identity,
        )
        .expect("OKX documented position tier must match the catalog's native family");
    assert_eq!(
        tiers[0]
            .contract_quantity_cap
            .as_ref()
            .map(decimal_text)
            .as_deref(),
        Some("1000"),
        "OKX must keep the documented contract-count cap"
    );
}

fn decoded_private_frame(
    outcome: exi_venues::PrivateFrameOutcome,
) -> exi_venues::DecodedPrivateFrame {
    match outcome {
        exi_venues::PrivateFrameOutcome::Data(frame) => frame,
        exi_venues::PrivateFrameOutcome::SessionInvalidated { .. } => {
            panic!("documented business event must not invalidate its session")
        }
    }
}

fn private_payload_kinds(frame: &exi_venues::DecodedPrivateFrame) -> Vec<&'static str> {
    frame
        .events
        .iter()
        .map(|event| match event.payload.payload.as_ref() {
            Some(v1::private_event_payload::Payload::Order(_)) => "order",
            Some(v1::private_event_payload::Payload::Fill(_)) => "fill",
            Some(v1::private_event_payload::Payload::BalanceUpdate(_)) => "balance",
            Some(v1::private_event_payload::Payload::PositionUpdate(_)) => "position",
            Some(v1::private_event_payload::Payload::PositionPatch(_)) => "position",
            Some(_) => "other",
            None => "empty",
        })
        .collect()
}

#[cfg(feature = "corpora")]
#[test]
fn private_stream_examples_decode_orders_fills_balances_and_positions() {
    let binance_spot_scope = account_scope(v1::ExiVenue::Binance, v1::WalletKind::Spot);
    let binance_spot = decoded_private_frame(
        binance::BinancePrivateFrameDecoder::decode(
            binance::BinancePrivateSessionKind::SpotWsApi,
            &binance_spot_scope,
            format!(
                r#"{{"e":"executionReport","E":1700000000100,"s":"ETHUSDT","c":"{CLIENT_ORDER_ID}","C":"","S":"BUY","o":"LIMIT","f":"GTC","q":"1","p":"2000","x":"TRADE","X":"PARTIALLY_FILLED","i":4293153,"l":"0.1","z":"0.1","L":"2000","Y":"200","Z":"200","n":"0.2","N":"USDT","T":1700000000000,"t":12345,"m":false}}"#
            )
            .as_bytes(),
        )
        .expect("Binance documented spot executionReport must decode"),
    );
    assert_eq!(
        private_payload_kinds(&binance_spot),
        ["fill", "order"],
        "Binance executionReport TRADE must publish its fill and order facts separately"
    );

    let binance_futures_scope = account_scope(v1::ExiVenue::Binance, v1::WalletKind::Futures);
    let binance_account = decoded_private_frame(
        binance::BinancePrivateFrameDecoder::decode(
            binance::BinancePrivateSessionKind::FuturesListenKey,
            &binance_futures_scope,
            br#"{"e":"ACCOUNT_UPDATE","E":1700000000100,"T":1700000000000,"a":{"B":[{"a":"USDT","wb":"1000"}],"P":[{"s":"ETHUSDT","pa":"0.5","ep":"2000","up":"10","mt":"cross","ps":"LONG"}]}}"#,
        )
        .expect("Binance documented futures account update must decode"),
    );
    assert_eq!(
        private_payload_kinds(&binance_account),
        ["balance", "position"],
        "Binance ACCOUNT_UPDATE must keep both balance and position facts"
    );

    let bybit_scope = account_scope(v1::ExiVenue::Bybit, v1::WalletKind::Futures);
    let namespaces = gamma_namespaces();
    let bybit_order = decoded_private_frame(
        bybit::BybitPrivateFrameDecoder::decode(
            &bybit_scope,
            format!(
                r#"{{"topic":"order.linear","creationTime":"1700000000100","data":[{{"category":"linear","symbol":"ETHUSDT","orderId":"order-1","orderLinkId":"{CLIENT_ORDER_ID}","orderStatus":"PartiallyFilled","cumExecQty":"0.1","cumExecValue":"200","updatedTime":"1700000000000","positionIdx":0}}]}}"#
            )
            .as_bytes(),
            &namespaces,
        )
        .expect("Bybit documented order update must decode"),
    );
    assert_eq!(private_payload_kinds(&bybit_order), ["order"]);
    let bybit_fill = decoded_private_frame(
        bybit::BybitPrivateFrameDecoder::decode(
            &bybit_scope,
            format!(
                r#"{{"topic":"execution.linear","creationTime":"1700000000100","data":[{{"category":"linear","symbol":"ETHUSDT","orderId":"order-1","orderLinkId":"{CLIENT_ORDER_ID}","side":"Buy","execId":"trade-1","execPrice":"2000","execQty":"0.1","execValue":"200","execFee":"0.2","feeCurrency":"USDT","isMaker":false,"execTime":"1700000000000","execType":"Trade","positionIdx":0}}]}}"#
            )
            .as_bytes(),
            &namespaces,
        )
        .expect("Bybit documented execution update must decode"),
    );
    assert_eq!(private_payload_kinds(&bybit_fill), ["fill"]);
    let bybit_wallet = decoded_private_frame(
        bybit::BybitPrivateFrameDecoder::decode(
            &bybit_scope,
            br#"{"topic":"wallet","creationTime":"1700000000100","data":[{"accountType":"UNIFIED","coin":[{"coin":"USDT","walletBalance":"1000","equity":"1010","borrowAmount":"0","accruedInterest":"0","unrealisedPnl":"10","locked":"5"}]}]}"#,
            &namespaces,
        )
        .expect("Bybit documented wallet update must decode"),
    );
    assert_eq!(private_payload_kinds(&bybit_wallet), ["balance"]);
    let bybit_position = decoded_private_frame(
        bybit::BybitPrivateFrameDecoder::decode(
            &bybit_scope,
            br#"{"topic":"position.linear","creationTime":"1700000000100","data":[{"category":"linear","symbol":"ETHUSDT","side":"Buy","size":"0.5","positionIdx":"0","positionValue":"1000","avgPrice":"2000","markPrice":"2020","unrealisedPnl":"10","liqPrice":"1500","leverage":"10","updatedTime":"1700000000000"}]}"#,
            &namespaces,
        )
        .expect("Bybit documented position update must decode"),
    );
    assert_eq!(private_payload_kinds(&bybit_position), ["position"]);

    okx::decode_catalog(
        v1::MarketType::Futures,
        &corpora::read("okx/futures-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("OKX private decoder needs retained native mapping");
    let okx_scope = account_scope(v1::ExiVenue::Okx, v1::WalletKind::Futures);
    let mut okx_decoder = okx::OkxPrivateFrameDecoder::new("account-a".to_owned());
    let okx_order = decoded_private_frame(
        okx_decoder
            .decode(
                &okx_scope,
                format!(
                    r#"{{"arg":{{"channel":"orders","uid":"account-a"}},"data":[{{"instType":"SWAP","instId":"ETH-USDT-SWAP","ordId":"order-1","clOrdId":"{CLIENT_ORDER_ID}","state":"partially_filled","ordType":"limit","uTime":"1700000000000","tradeId":"trade-1","fillSz":"1","fillPx":"2000","fillTime":"1700000000000","fillFee":"-0.2","fillFeeCcy":"USDT","fillPnl":"0","posSide":"net","reduceOnly":"false","side":"buy","accFillSz":"1","px":"2000","sz":"2","execType":"T"}}]}}"#
                )
                .as_bytes(),
            )
            .expect("OKX documented order update with execution must decode"),
    );
    assert_eq!(
        private_payload_kinds(&okx_order),
        ["fill", "order"],
        "OKX orders row with fillSz must publish fill and order separately"
    );
    let okx_account = decoded_private_frame(
        okx_decoder
            .decode(
                &okx_scope,
                br#"{"arg":{"channel":"account","uid":"account-a"},"data":[{"uTime":"1700000000000","details":[{"ccy":"USDT","cashBal":"1000","availBal":"900","eq":"1010","liab":"0","upl":"10"}]}]}"#,
            )
            .expect("OKX documented account update must decode"),
    );
    assert_eq!(private_payload_kinds(&okx_account), ["balance"]);
    let okx_position = decoded_private_frame(
        okx_decoder
            .decode(
                &okx_scope,
                br#"{"arg":{"channel":"positions","uid":"account-a"},"data":[{"instType":"SWAP","instId":"ETH-USDT-SWAP","posSide":"net","pos":"5","uTime":"1700000000000","pTime":"1700000000100","posId":"position-1","avgPx":"2000","markPx":"2020","notionalUsd":"1010","upl":"10","lever":"10","mgnMode":"cross"}]}"#,
            )
            .expect("OKX documented position update must decode"),
    );
    assert_eq!(private_payload_kinds(&okx_position), ["position"]);

    mexc::decode_catalog(
        v1::MarketType::Futures,
        &corpora::read("mexc/futures-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("MEXC private decoder needs retained contract size");
    let mexc_scope = account_scope(v1::ExiVenue::Mexc, v1::WalletKind::Futures);
    let mut mexc_decoder = mexc::MexcFuturesPrivateFrameDecoder::default();
    let mexc_order = decoded_private_frame(
        mexc_decoder
            .decode(
                &mexc_scope,
                format!(
                    r#"{{"channel":"push.personal.order","ts":1700000000100,"data":{{"orderId":"1","externalOid":"{CLIENT_ORDER_ID}","side":1,"orderType":1,"symbol":"ETH_USDT","vol":"2","dealVol":"0","state":1,"createTime":1700000000000,"version":1}}}}"#
                )
                .as_bytes(),
            )
            .expect("MEXC documented futures order update must decode"),
    );
    assert_eq!(private_payload_kinds(&mexc_order), ["order"]);
    let mexc_fill = decoded_private_frame(
        mexc_decoder
            .decode(
                &mexc_scope,
                format!(
                    r#"{{"channel":"push.personal.order.deal","ts":1700000000100,"data":{{"orderId":"1","externalOid":"{CLIENT_ORDER_ID}","side":1,"id":"trade-1","symbol":"ETH_USDT","price":"2000","vol":"1","timestamp":1700000000000,"feeCurrency":"USDT","fee":"0.2","isTaker":true}}}}"#
                )
                .as_bytes(),
            )
            .expect("MEXC documented futures deal update must decode"),
    );
    assert_eq!(private_payload_kinds(&mexc_fill), ["fill"]);
    let mexc_asset = decoded_private_frame(
        mexc_decoder
            .decode(
                &mexc_scope,
                br#"{"channel":"push.personal.asset","ts":1700000000100,"data":{"currency":"USDT","positionMargin":"100","frozenBalance":"5","availableBalance":"900","bonus":"0"}}"#,
            )
            .expect("MEXC documented futures asset update must decode"),
    );
    assert_eq!(private_payload_kinds(&mexc_asset), ["balance"]);
    let mexc_position = decoded_private_frame(
        mexc_decoder
            .decode(
                &mexc_scope,
                br#"{"channel":"push.personal.position","ts":1700000000100,"data":{"symbol":"ETH_USDT","holdVol":"2","contractSize":"0.01","positionType":1,"fairPrice":"2020","holdAvgPrice":"2000","unrealizedPnl":"10","updateTime":1700000000000,"leverage":10,"openType":2,"state":1,"version":1}}"#,
            )
            .expect("MEXC documented futures position update must decode"),
    );
    assert_eq!(private_payload_kinds(&mexc_position), ["position"]);
}

#[cfg(feature = "corpora")]
#[test]
fn mexc_private_position_uses_catalog_contract_size() {
    mexc::decode_catalog(
        v1::MarketType::Futures,
        &corpora::read("mexc/futures-20261008/catalogs/000.body"),
        observed_at(),
    )
    .expect("MEXC retained catalog must decode");
    let scope = account_scope(v1::ExiVenue::Mexc, v1::WalletKind::Futures);
    let frame = decoded_private_frame(
        mexc::MexcFuturesPrivateFrameDecoder::default()
            .decode(
                &scope,
                br#"{"channel":"push.personal.position","ts":1700000000100,"data":{"symbol":"ETH_USDT","holdVol":"2","positionType":1,"fairPrice":"2020","holdAvgPrice":"2000","unrealizedPnl":"10","updateTime":1700000000000,"leverage":10,"openType":2,"state":1,"version":1}}"#,
            )
            .expect("MEXC position without inline contractSize must use the retained catalog"),
    );
    assert_eq!(private_payload_kinds(&frame), ["position"]);
}

fn get_transfer_request(venue: v1::ExiVenue, transfer_id: &str) -> v1::GetTransferRequest {
    let scope = account_scope(venue, v1::WalletKind::Spot);
    v1::GetTransferRequest {
        context: Some(read_context(&scope)),
        account: scope.account,
        transfer_id: Some(v1::get_transfer_request::TransferId::ExchangeTransferId(
            transfer_id.to_owned(),
        )),
        asset: Some("USDT".to_owned()),
    }
}

#[test]
fn rest_transfer_examples_preserve_identity_wallets_status_amount_and_time() {
    let binance_scope = account_scope(v1::ExiVenue::Binance, v1::WalletKind::Spot);
    let binance_request = v1::TransferRequest {
        mutation: Some(mutation(&binance_scope)),
        account: binance_scope.account,
        source_wallet: v1::WalletKind::Spot as i32,
        destination_wallet: v1::WalletKind::Futures as i32,
        asset: "USDT".to_owned(),
        amount: Some(decimal("10.5")),
    };
    let binance_transfer = binance::BinanceExecutionResponseDecoder::decode_transfer(
        &binance_request,
        br#"{"tranId":13526853623}"#,
        1_700_000_000_000,
    )
    .expect("Binance documented universal-transfer acknowledgement must decode");
    assert_eq!(
        binance_transfer.exchange_transfer_id.as_deref(),
        Some("13526853623"),
        "Binance must preserve its native transfer id"
    );
    assert!(
        binance_transfer.status.is_none(),
        "Binance acknowledgement states no transfer status"
    );

    let bybit_request = get_transfer_request(v1::ExiVenue::Bybit, "transfer-1");
    let bybit_transfer = bybit::BybitExecutionResponseDecoder::decode_transfer_history(
        &bybit_request,
        br#"{"retCode":0,"retMsg":"OK","time":1700000000100,"result":{"list":[{"transferId":"transfer-1","coin":"USDT","amount":"10.5","fromAccountType":"UNIFIED","toAccountType":"FUND","status":"SUCCESS","timestamp":"1700000000000"}]}}"#,
    )
    .expect("Bybit documented internal-transfer history row must decode");
    assert_eq!(bybit_transfer.source_wallet, v1::WalletKind::Unified as i32);
    assert_eq!(
        bybit_transfer.destination_wallet,
        v1::WalletKind::Funding as i32
    );
    assert_eq!(
        bybit_transfer.status,
        Some(v1::TransferStatus::Completed as i32)
    );
    assert_eq!(
        bybit_transfer.amount.as_ref().map(decimal_text).as_deref(),
        Some("10.5")
    );
    assert_eq!(
        bybit_transfer
            .update_time
            .as_ref()
            .map(|time| time.epoch_value),
        Some(1_700_000_000_000)
    );

    let okx_request = get_transfer_request(v1::ExiVenue::Okx, "transfer-2");
    let okx_transfer = okx::OkxExecutionResponseDecoder::decode_transfer_by_id(
        &okx_request,
        br#"{"code":"0","msg":"","data":[{"transId":"transfer-2","from":"18","to":"6","ccy":"USDT","amt":"10.5","state":"success"}]}"#,
        1_700_000_000_000,
    )
    .expect("OKX documented transfer-state row must decode");
    assert_eq!(okx_transfer.source_wallet, v1::WalletKind::Unified as i32);
    assert_eq!(
        okx_transfer.destination_wallet,
        v1::WalletKind::Funding as i32
    );
    assert_eq!(
        okx_transfer.status,
        Some(v1::TransferStatus::Completed as i32)
    );
    assert_eq!(
        okx_transfer.amount.as_ref().map(decimal_text).as_deref(),
        Some("10.5")
    );

    let mexc_request = get_transfer_request(v1::ExiVenue::Mexc, "transfer-3");
    let mexc_transfer = mexc::MexcFuturesExecutionResponseDecoder::decode_transfer_history(
        &mexc_request,
        br#"{"tranId":"transfer-3","asset":"USDT","amount":"10.5","fromAccountType":"SPOT","toAccountType":"FUTURES","status":"SUCCESS","timestamp":1700000000000}"#,
    )
    .expect("MEXC documented universal-transfer history row must decode");
    assert_eq!(mexc_transfer.source_wallet, v1::WalletKind::Spot as i32);
    assert_eq!(
        mexc_transfer.destination_wallet,
        v1::WalletKind::Futures as i32
    );
    assert_eq!(
        mexc_transfer.status,
        Some(v1::TransferStatus::Completed as i32)
    );
    assert_eq!(
        mexc_transfer.amount.as_ref().map(decimal_text).as_deref(),
        Some("10.5")
    );
    assert_eq!(
        mexc_transfer
            .update_time
            .as_ref()
            .map(|time| time.epoch_value),
        Some(1_700_000_000_000)
    );
}

#[test]
fn documented_error_codes_map_to_typed_refusal_kinds() {
    use exi_venues::venue::dispatch::VenueFailureKind;

    assert_eq!(
        binance::BinanceApiFailure::classify(
            400,
            Some(-2013),
            "Order does not exist.",
            binance::BinanceRestScope::Spot,
        )
        .kind,
        VenueFailureKind::NotFound,
        "Binance -2013 must state that the venue holds no order"
    );
    assert_eq!(
        bybit::BybitApiFailure::classify(400, Some(110_001), "Order does not exist").kind,
        VenueFailureKind::NotFound,
        "Bybit 110001 must state that the venue holds no order"
    );
    assert_eq!(
        mexc::MexcApiFailure::classify(
            v1::MarketType::Spot,
            400,
            Some(-2011),
            "Unknown order sent.",
        )
        .kind,
        VenueFailureKind::NotFound,
        "MEXC -2011 must state that the venue holds no order"
    );
    assert_eq!(
        mexc::MexcApiFailure::classify(
            v1::MarketType::Futures,
            200,
            Some(2_042),
            "Duplicate order ID",
        )
        .kind,
        VenueFailureKind::IdempotentSuccess,
        "MEXC futures duplicate order id must map to idempotent success"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn okx_documented_error_code_maps_to_typed_refusal_kind() {
    use exi_venues::venue::dispatch::VenueFailureKind;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").expect("loopback listener must bind");
    let address = listener
        .local_addr()
        .expect("loopback listener must have address");
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("OKX loopback request must arrive");
        let mut reader = BufReader::new(
            stream
                .try_clone()
                .expect("loopback request stream must clone"),
        );
        loop {
            let mut line = String::new();
            reader
                .read_line(&mut line)
                .expect("loopback request headers must read");
            if line == "\r\n" {
                break;
            }
        }
        let body = br#"{"code":"51008","msg":"Order placement failed due to insufficient balance.","data":[]}"#;
        write!(
            stream,
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .expect("loopback response headers must write");
        stream
            .write_all(body)
            .expect("loopback response body must write");
    });

    let origin =
        url::Url::parse(&format!("http://{address}")).expect("loopback OKX origin must parse");
    let mut endpoints = VenueDefinition::for_venue(v1::ExiVenue::Okx).production_endpoints();
    endpoints.spot_rest = origin.clone();
    endpoints.futures_rest = origin;
    let client =
        okx::OkxRestClient::new(reqwest::Client::new(), endpoints, &credentials(Some("p")))
            .expect("OKX loopback client must build");
    let failure = client
        .request(&okx::OkxExecutionCodec::server_time())
        .await
        .expect_err("OKX 51008 must be a refusal");
    match failure {
        okx::OkxRestClientError::Api(failure) => assert_eq!(
            failure.kind,
            VenueFailureKind::InsufficientBalance,
            "OKX 51008 must map to the insufficient-balance refusal"
        ),
        other => panic!("OKX 51008 returned the wrong failure surface: {other}"),
    }
    server.join().expect("OKX loopback server must finish");
}
