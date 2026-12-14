//! Coinbase Global Derivatives standard-margin formula parameter lookup,
//! transcription verification against `corpora/coinbase/deterministic/`,
//! public catalog `max_leverage == C1` cross-checking, and untiered refusal.
//!
//! Governing rules: `docs/venues/coinbase.md` and `docs/guides/catalog.md`.
//! None of these tests contacts a venue.

use exi_contract::{format_instrument_id, v1, ValidateContract};
use exi_venues::venue::adapter::{MarginTermsSource, Venue};
use exi_venues::venue::parse_venue_decimal;
use exi_venues::venue_registry::coinbase;
use std::path::Path;

fn fixture_bytes(name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../corpora/coinbase/deterministic")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()))
}

fn receive_at() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1_700_000_000_000,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

fn observed_at() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1_700_000_000_000,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Producer as i32,
    }
}

fn futures_instrument(symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Coinbase,
            v1::MarketType::Futures,
            symbol,
        ),
        venue: v1::ExiVenue::Coinbase as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: symbol.to_owned(),
    }
}

fn decimal_f64(value: &v1::ExactDecimal) -> f64 {
    let negative = value.unscaled.first().is_some_and(|byte| byte & 0x80 != 0);
    let mut unscaled: i128 = if negative { -1 } else { 0 };
    for byte in &value.unscaled {
        unscaled = (unscaled << 8) | i128::from(*byte);
    }
    (unscaled as f64) / 10_f64.powi(value.scale)
}

// Rule: Coinbase declares account-gated standard-margin formula parameters,
// every transcribed instrument matches the published table, every field carries
// its documentation URL, the worked example reproduces published L(150),
// catalog `max_leverage == C1` passes on matching catalogs and refuses on
// drifted leverage, and untiered RWA contracts refuse.
// Module/interface: `coinbase::VENUE.margin_terms`, `standard_margin_formula`,
// and `coinbase::catalog::decode_catalog`.
#[test]
fn coinbase_standard_margin_transcription_and_catalog_crosscheck() {
    let declaration = coinbase::VENUE
        .margin_terms()
        .expect("Coinbase declares margin terms");
    assert!(matches!(
        declaration.source,
        MarginTermsSource::AccountStandardMarginFormula
    ));
    declaration
        .method
        .validate_contract()
        .expect("Coinbase margin method is contract-valid");
    assert_eq!(
        declaration
            .method
            .initial_margin_basis
            .as_ref()
            .unwrap()
            .value,
        v1::MarginInitialBasis::StandardMarginCurve as i32
    );
    assert_eq!(
        declaration.method.maintenance_basis.as_ref().unwrap().value,
        v1::MarginMaintenanceBasis::FractionOfInitialMargin as i32
    );

    // Load the synthetic Coinbase Global catalog covering all 6 tiers + RWA.
    let catalog_body = fixture_bytes("global_catalog_sample.json");
    coinbase::catalog::decode_catalog(v1::MarketType::Futures, &[&catalog_body], receive_at())
        .expect("synthetic Coinbase futures catalog decodes");

    let fixture: serde_json::Value =
        serde_json::from_slice(&fixture_bytes("standard_margin_terms.json"))
            .expect("transcription fixture parses");
    for row in fixture["instruments"]
        .as_array()
        .expect("instruments array")
    {
        let symbol = row["venue_symbol"].as_str().unwrap();
        let inst = futures_instrument(symbol);
        let formula = coinbase::VENUE
            .standard_margin_formula(&inst, observed_at(), "private/get_account_summary".into())
            .unwrap_or_else(|problem| panic!("{symbol} formula resolves: {problem:?}"));
        formula
            .validate_contract()
            .unwrap_or_else(|error| panic!("{symbol} formula validates: {error:?}"));
        assert_eq!(
            formula.tier.as_ref().unwrap().tier,
            row["tier"].as_str().unwrap(),
            "tier for {symbol}"
        );
        let expect_dec = |key: &str| {
            parse_venue_decimal(row[key].as_str().unwrap().as_bytes()).expect("fixture decimal")
        };
        assert_eq!(
            formula.start_leverage_c1.as_ref().unwrap().value,
            Some(expect_dec("c1")),
            "C1 for {symbol}"
        );
        assert_eq!(
            formula.end_leverage_c2.as_ref().unwrap().value,
            Some(expect_dec("c2")),
            "C2 for {symbol}"
        );
        assert_eq!(
            formula.extended_leverage_c3.as_ref().unwrap().value,
            Some(expect_dec("c3")),
            "C3 for {symbol}"
        );
        assert_eq!(
            formula.steepness_c4.as_ref().unwrap().value,
            Some(expect_dec("c4")),
            "C4 for {symbol}"
        );
        assert_eq!(
            formula.max_amount_nmax.as_ref().unwrap().value,
            Some(expect_dec("nmax")),
            "NMax for {symbol}"
        );
        assert_eq!(
            formula
                .maintenance_to_initial_numerator
                .as_ref()
                .unwrap()
                .value,
            Some(parse_venue_decimal(b"2").unwrap())
        );
        assert_eq!(
            formula
                .maintenance_to_initial_denominator
                .as_ref()
                .unwrap()
                .value,
            Some(parse_venue_decimal(b"3").unwrap())
        );
    }

    // Verify the venue's worked example numerically: BTC Tier 1, N = 150 -> L(150) ≈ 25.51.
    let btc = coinbase::VENUE
        .standard_margin_formula(
            &futures_instrument("BTCUSDCPERP"),
            observed_at(),
            "private/get_account_summary".into(),
        )
        .expect("BTC formula resolves");
    let c1 = decimal_f64(
        btc.start_leverage_c1
            .as_ref()
            .unwrap()
            .value
            .as_ref()
            .unwrap(),
    );
    let c2 = decimal_f64(
        btc.end_leverage_c2
            .as_ref()
            .unwrap()
            .value
            .as_ref()
            .unwrap(),
    );
    let c3 = decimal_f64(
        btc.extended_leverage_c3
            .as_ref()
            .unwrap()
            .value
            .as_ref()
            .unwrap(),
    );
    let c4 = decimal_f64(btc.steepness_c4.as_ref().unwrap().value.as_ref().unwrap());
    let nmax = decimal_f64(
        btc.max_amount_nmax
            .as_ref()
            .unwrap()
            .value
            .as_ref()
            .unwrap(),
    );
    let n = fixture["worked_example"]["position_size_n"]
        .as_f64()
        .unwrap();
    let expected_l = fixture["worked_example"]["published_leverage_approx"]
        .as_f64()
        .unwrap();
    let exponent = ((n / nmax - c3) / (1.0 - c3)).max(0.0).powf(c4);
    let computed_l = c1 * (c1 / c2).powf(-exponent);
    assert!(
        (computed_l - expected_l).abs() < 0.02,
        "worked example L(150)={computed_l:.4} should match published ~{expected_l}"
    );

    // Untiered RWA perpetual must return a typed refusal.
    let rwa_err = coinbase::VENUE
        .standard_margin_formula(
            &futures_instrument("AAPLUSDCPERP"),
            observed_at(),
            "private/get_account_summary".into(),
        )
        .expect_err("untiered RWA perpetual must refuse");
    assert!(
        rwa_err.detail.contains("AAPLUSDCPERP"),
        "refusal should name the instrument: {rwa_err:?}"
    );

    // Silent re-tiering control: a catalog row whose max_leverage disagrees
    // with the published tier C1 must fail the cross-check visibly.
    let mut drifted: serde_json::Value = serde_json::from_slice(&catalog_body).unwrap();
    drifted["result"][0]["max_leverage"] = serde_json::json!(20);
    let drifted_body = serde_json::to_vec(&drifted).unwrap();
    coinbase::catalog::decode_catalog(v1::MarketType::Futures, &[&drifted_body], receive_at())
        .expect("drifted synthetic catalog decodes");
    let drift_err = coinbase::VENUE
        .standard_margin_formula(
            &futures_instrument("BTCUSDCPERP"),
            observed_at(),
            "private/get_account_summary".into(),
        )
        .expect_err("drifted catalog max_leverage must fail C1 cross-check");
    assert!(
        drift_err.detail.contains("max_leverage"),
        "drift error should name max_leverage: {drift_err:?}"
    );
}
