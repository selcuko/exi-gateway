//! The retained full production linear catalog (no continuation) holds dated
//! futures beside perpetuals, named by the documented `contractType`. The
//! contract classes a rejection: an identity-class one is a by-design
//! exclusion, and a quality-class one is unusable metadata on a nameable
//! instrument.
#![cfg(feature = "corpora")]

use exi_contract::{rejection_class, v1, CatalogRejectionClass, ValidateContract};
use exi_venues::venue_registry::bybit;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

fn linear_body() -> Vec<u8> {
    exi_test::corpora::read("bybit/linear-catalog-20261022/catalog.body")
}

fn spot_body() -> Vec<u8> {
    exi_test::corpora::read("bybit/spot-20261008/catalogs/000.body")
}

fn decode(body: &[u8]) -> v1::CatalogSnapshot {
    decode_market(v1::MarketType::Futures, body)
}

fn decode_market(market_type: v1::MarketType, body: &[u8]) -> v1::CatalogSnapshot {
    let raw: Value = serde_json::from_slice(body).unwrap();
    let observed_at = v1::Timestamp {
        epoch_value: raw["time"].as_i64().unwrap(),
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    };
    let catalog = bybit::decode_catalog(market_type, body, observed_at).unwrap();
    catalog.validate_contract().unwrap();
    catalog
}

fn exact_decimal(value: &str) -> v1::ExactDecimal {
    exi_venues::venue::parse_venue_decimal(value.as_bytes()).unwrap()
}

fn trading_rows<'a>(raw: &'a Value, contract_type: &str) -> Vec<&'a Value> {
    raw["result"]["list"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["contractType"] == contract_type && row["status"] == "Trading")
        .collect()
}

fn admitted(catalog: &v1::CatalogSnapshot) -> BTreeSet<&str> {
    catalog
        .instruments
        .iter()
        .map(|record| record.instrument.as_ref().unwrap().venue_symbol.as_str())
        .collect()
}

#[test]
fn bybit_dated_futures_are_named_terminal_market_refusals() {
    let body = linear_body();
    let raw: Value = serde_json::from_slice(&body).unwrap();
    let catalog = decode(&body);
    let symbols = admitted(&catalog);
    let perpetuals = trading_rows(&raw, "LinearPerpetual");
    assert!(!perpetuals.is_empty());
    for row in perpetuals {
        let symbol = row["symbol"].as_str().unwrap();
        assert!(symbols.contains(symbol), "{row}");
        let filters = catalog
            .instruments
            .iter()
            .find(|record| record.instrument.as_ref().unwrap().venue_symbol == symbol)
            .unwrap()
            .filters
            .as_ref()
            .unwrap();
        assert_eq!(
            filters.max_quantity.as_ref(),
            Some(&exact_decimal(
                row["lotSizeFilter"]["maxOrderQty"].as_str().unwrap()
            )),
            "{symbol} limit maximum"
        );
        assert_eq!(
            filters.market_max_quantity.as_ref(),
            Some(&exact_decimal(
                row["lotSizeFilter"]["maxMktOrderQty"].as_str().unwrap()
            )),
            "{symbol} market maximum"
        );
    }
    let dated = trading_rows(&raw, "LinearFutures");
    assert!(!dated.is_empty());
    for row in dated {
        let symbol = row["symbol"].as_str().unwrap();
        if symbols.contains(symbol) {
            // Support for dated futures must carry the venue's delivery time.
            let record = catalog
                .instruments
                .iter()
                .find(|record| record.instrument.as_ref().unwrap().venue_symbol == symbol)
                .unwrap();
            assert!(record.provenance.as_ref().unwrap().expiry_time.is_some());
            continue;
        }
        let rejection = catalog
            .rejections
            .iter()
            .find(|rejection| rejection.problem.as_ref().unwrap().detail.contains(symbol))
            .unwrap_or_else(|| panic!("{symbol} is refused without its name"));
        assert_eq!(
            rejection.reason,
            v1::CatalogRejectionReason::UnsupportedMarket as i32
        );
        let problem = rejection.problem.as_ref().unwrap();
        assert_eq!(problem.category, v1::ProblemCategory::Capability as i32);
        assert_eq!(
            problem.retry_disposition,
            v1::RetryDisposition::Terminal as i32
        );
    }
}

#[test]
fn bybit_retained_catalogs_and_client_ids_follow_documented_fields() {
    let client_order_id = bybit::declaration::DECLARATION.client_order_id;
    assert!(client_order_id.accepts("bb_a1_BTCUSDT_a1b2c3d4"));
    assert!(!client_order_id.accepts("bb_a1_BTCUSDT.a1b2c3d4"));
    assert!(!client_order_id.accepts("bb_a1_BTCUSDT:a1b2c3d4"));
    assert!(!client_order_id.accepts("bb_a1_BTCUSDT/a1b2c3d4"));

    let mut raw_spot: Value = serde_json::from_slice(&spot_body()).unwrap();
    let mut spot_limits = BTreeMap::new();
    for row in raw_spot["result"]["list"].as_array_mut().unwrap() {
        let symbol = row["symbol"].as_str().unwrap().to_owned();
        let lot = row["lotSizeFilter"].as_object_mut().unwrap();
        spot_limits.insert(
            symbol,
            (
                lot["maxLimitOrderQty"].as_str().unwrap().to_owned(),
                lot["maxMarketOrderQty"].as_str().unwrap().to_owned(),
            ),
        );
        lot.remove("minOrderQty");
        lot.remove("maxOrderQty");
    }
    let spot_symbol = raw_spot["result"]["list"][0]["symbol"]
        .as_str()
        .unwrap()
        .to_owned();
    let spot_body = serde_json::to_vec(&raw_spot).unwrap();
    let spot = decode_market(v1::MarketType::Spot, &spot_body);
    assert_eq!(spot.instruments.len(), spot_limits.len());
    for record in &spot.instruments {
        let symbol = record.instrument.as_ref().unwrap().venue_symbol.as_str();
        let filters = record.filters.as_ref().unwrap();
        let (limit, market) = &spot_limits[symbol];
        assert!(filters.min_quantity.is_none(), "{symbol}");
        assert!(filters.market_min_quantity.is_none(), "{symbol}");
        assert_eq!(
            filters.max_quantity.as_ref(),
            Some(&exact_decimal(limit)),
            "{symbol} limit maximum"
        );
        assert_eq!(
            filters.market_max_quantity.as_ref(),
            Some(&exact_decimal(market)),
            "{symbol} market maximum"
        );
    }

    let execution = bybit::BybitExecutionResponseDecoder::decode_execution_constraints(
        v1::MarketType::Spot,
        &spot_symbol,
        &spot_body,
    )
    .unwrap();
    assert!(execution.minimum_quantity.is_none());
    assert_eq!(
        execution.maximum_quantity,
        exact_decimal(&spot_limits[spot_symbol.as_str()].0)
    );

    let mut raw_linear: Value = serde_json::from_slice(&linear_body()).unwrap();
    let mut pending_symbol = None;
    let mut missing_market_max_symbol = None;
    for row in raw_linear["result"]["list"].as_array_mut().unwrap() {
        if row["contractType"] != "LinearPerpetual" {
            continue;
        }
        if pending_symbol.is_none() {
            let symbol = row["symbol"].as_str().unwrap().to_owned();
            row["status"] = Value::String("PendingOpen".to_owned());
            pending_symbol = Some(symbol);
        } else if missing_market_max_symbol.is_none() {
            let symbol = row["symbol"].as_str().unwrap().to_owned();
            row["lotSizeFilter"]
                .as_object_mut()
                .unwrap()
                .remove("maxMktOrderQty");
            missing_market_max_symbol = Some(symbol);
        }
    }
    let linear = decode_market(
        v1::MarketType::Futures,
        &serde_json::to_vec(&raw_linear).unwrap(),
    );
    let pending = linear
        .instruments
        .iter()
        .find(|record| {
            record.instrument.as_ref().unwrap().venue_symbol == pending_symbol.as_deref().unwrap()
        })
        .unwrap();
    assert_eq!(
        pending.status,
        Some(v1::InstrumentStatus::PreTrading as i32)
    );
    let missing_market_max = linear
        .instruments
        .iter()
        .find(|record| {
            record.instrument.as_ref().unwrap().venue_symbol
                == missing_market_max_symbol.as_deref().unwrap()
        })
        .unwrap()
        .filters
        .as_ref()
        .unwrap();
    assert!(missing_market_max.max_quantity.is_some());
    assert!(missing_market_max.market_max_quantity.is_none());
}

#[test]
fn bybit_unusable_perpetual_metadata_stays_a_retryable_quality_refusal() {
    let mut raw: Value = serde_json::from_slice(&linear_body()).unwrap();
    // Planted defect: one real perpetual row states no tick size.
    let row = raw["result"]["list"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["contractType"] == "LinearPerpetual")
        .unwrap();
    let symbol = row["symbol"].as_str().unwrap().to_owned();
    row["priceFilter"]["tickSize"] = Value::Null;
    let catalog = decode(&serde_json::to_vec(&raw).unwrap());
    assert!(!admitted(&catalog).contains(symbol.as_str()));
    let rejection = catalog
        .rejections
        .iter()
        .find(|rejection| rejection.venue_symbol.as_deref() == Some(symbol.as_str()))
        .unwrap();
    assert!(matches!(
        rejection_class(rejection.reason),
        CatalogRejectionClass::Quality
    ));
    let problem = rejection.problem.as_ref().unwrap();
    assert_eq!(problem.category, v1::ProblemCategory::Upstream as i32);
    assert_eq!(
        problem.retry_disposition,
        v1::RetryDisposition::Retryable as i32
    );
}
