//! Published standard-margin parameters for Coinbase Global Derivatives linear
//! USDC perpetuals.
//!
//! Coinbase Global Derivatives runs on the Deribit-powered Retail Advanced
//! Trade API (`drb.coinbase.com`). Cross Standard Margin (`cross_sm`) defines:
//!   IM(N) = 1 / L(N)
//!   MM(N) = (2 / 3) * IM(N)
//!   L(N) = C1 * (C1 / C2)^(-max(0, (N / NMax - C3) / (1 - C3))^C4)
//!
//! EXI carries the venue's published parameters and computes no margin values.
//! Every parameter cites its official documentation URL. RWA perpetuals are
//! untiered in this schedule and are refused with a typed unsupported problem.

use exi_contract::v1;

use crate::venue::language::unsupported_problem;
use crate::venue::{compare_venue_decimals, parse_venue_decimal};

pub const STANDARD_MARGIN_URL: &str =
    "https://support.deribit.com/hc/en-us/articles/25944811528477-Standard-Margin";
pub const REQUIREMENTS_BY_INSTRUMENT_URL: &str =
    "https://support.deribit.com/hc/en-us/articles/39858424876829-Standard-Margin-Requirements-by-Instrument";
pub const MARGIN_TYPES_URL: &str =
    "https://help.coinbase.com/en/coinbase/derivatives/global-derivatives-margin-types";

#[derive(Debug, Clone, Copy)]
pub struct TierParameters {
    pub label: &'static str,
    pub c1: &'static str,
    pub c2: &'static str,
    pub c3: &'static str,
    pub c4: &'static str,
}

/// Published six-tier parameters from `STANDARD_MARGIN_URL`.
pub const TIERS: [TierParameters; 6] = [
    TierParameters {
        label: "Tier 1",
        c1: "50",
        c2: "4",
        c3: "0.05",
        c4: "0.40",
    },
    TierParameters {
        label: "Tier 2",
        c1: "50",
        c2: "4",
        c3: "0.04",
        c4: "0.40",
    },
    TierParameters {
        label: "Tier 3",
        c1: "50",
        c2: "2",
        c3: "0.04",
        c4: "0.40",
    },
    TierParameters {
        label: "Tier 4",
        c1: "25",
        c2: "4",
        c3: "0.03",
        c4: "0.35",
    },
    TierParameters {
        label: "Tier 5",
        c1: "25",
        c2: "2",
        c3: "0.02",
        c4: "0.30",
    },
    TierParameters {
        label: "Tier 6",
        c1: "10",
        c2: "2",
        c3: "0.02",
        c4: "0.25",
    },
];

/// Published `(base_asset, tier_number_1_based, max_amount_nmax)` table for
/// linear perpetuals from `STANDARD_MARGIN_URL` and
/// `REQUIREMENTS_BY_INSTRUMENT_URL`.
pub const LINEAR_PERPETUAL_PARAMS: &[(&str, usize, &str)] = &[
    ("1000BONK", 6, "307881773"),
    ("1000MOG", 6, "4436557232"),
    ("1000PEPE", 4, "1410000000"),
    ("1000SHIB", 5, "874125874"),
    ("AAVE", 3, "34165"),
    ("ADA", 3, "31277368"),
    ("AERO", 6, "1091862"),
    ("ALGO", 4, "13361839"),
    ("ALT", 5, "46879186"),
    ("APE", 4, "7032349"),
    ("APT", 3, "972510"),
    ("ARB", 4, "6840257"),
    ("ASTER", 5, "9884158"),
    ("ATOM", 4, "562556"),
    ("AVAX", 4, "443656"),
    ("AVNT", 6, "6371050"),
    ("BASED1", 6, "7312614"),
    ("BCH", 5, "24100"),
    ("BERA", 5, "3301056"),
    ("BILL", 6, "106640125"),
    ("BNB", 4, "6386"),
    ("BOME", 6, "728721337"),
    ("BTC", 1, "1769"),
    ("CASHCAT", 6, "2055197"),
    ("CFX", 6, "13865779"),
    ("CHIP", 6, "10686958"),
    ("COIN50", 3, "8860"),
    ("COMP", 3, "44863"),
    ("CRV", 5, "8386916"),
    ("DASH", 3, "41400"),
    ("DOGE", 4, "80310104"),
    ("DOT", 2, "4238725"),
    ("DYDX", 5, "7412898"),
    ("EDGEX", 6, "874337"),
    ("EIGEN", 6, "3109195"),
    ("ENA", 3, "22785272"),
    ("ETC", 3, "86048"),
    ("ETH", 1, "54916"),
    ("ETHFI", 6, "982190"),
    ("EURC", 2, "26136958"),
    ("FARTCOIN", 5, "18400000"),
    ("FET", 6, "5279831"),
    ("FIL", 5, "3003905"),
    ("GRAM", 6, "259795"),
    ("GRASS", 6, "583163"),
    ("HBAR", 2, "84184532"),
    ("HYPE", 3, "210047"),
    ("ICP", 3, "253979"),
    ("INJ", 5, "190791"),
    ("INX", 6, "119066518"),
    ("JASMY", 6, "117702448"),
    ("JTO", 6, "1477250"),
    ("JUP", 6, "2455876"),
    ("LDO", 5, "2280502"),
    ("LINK", 3, "767731"),
    ("LIT", 6, "148730"),
    ("LTC", 2, "84135"),
    ("MEGA", 5, "22860801"),
    ("MERL", 6, "18243514"),
    ("MON", 5, "39360781"),
    ("MORPHO", 6, "355682"),
    ("NEAR", 4, "1160712"),
    ("NIGHT", 6, "20811655"),
    ("ONDO", 4, "2288853"),
    ("OP", 5, "5845674"),
    ("OPG", 6, "2619270"),
    ("OPN", 6, "7104868"),
    ("PAXG", 2, "1152"),
    ("PEARL", 6, "179441"),
    ("PENDLE", 6, "273973"),
    ("PENGU", 6, "119688809"),
    ("PNUT", 6, "9129085"),
    ("POL", 3, "6775068"),
    ("PONS", 5, "2983739"),
    ("PRL", 6, "2977608"),
    ("PUMP", 5, "1693766938"),
    ("PYTH", 6, "7823502"),
    ("QNT", 6, "1819"),
    ("RENDER", 4, "562240"),
    ("RESOLV", 6, "19167579"),
    ("ROBO", 6, "36795627"),
    ("RUNE", 6, "849473"),
    ("S", 6, "18968134"),
    ("SAGA", 6, "9790210"),
    ("SEI", 4, "17235436"),
    ("SOL", 1, "430919"),
    ("STRK", 5, "15579560"),
    ("SUI", 4, "7539962"),
    ("TAO", 5, "26881"),
    ("TIA", 4, "2308936"),
    ("TOWNS", 5, "169573643"),
    ("TRUMP", 6, "1402918"),
    ("TRX", 4, "2178276"),
    ("UNI", 3, "1106239"),
    ("VIRTUAL", 6, "1431229"),
    ("VVV", 6, "54900"),
    ("W", 6, "83381973"),
    ("WIF", 5, "9442871"),
    ("WLD", 5, "11084017"),
    ("WLFI", 6, "17164435"),
    ("XLM", 4, "24091741"),
    ("XPL", 5, "7656186"),
    ("XRP", 1, "30700000"),
    ("ZEC", 5, "6648"),
    ("ZRO", 6, "185292"),
];

pub fn margin_method() -> v1::MarginMethod {
    v1::MarginMethod {
        opening_fee_in_order_cost: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: STANDARD_MARGIN_URL.to_owned(),
        }),
        closing_fee: Some(v1::MarginClosingFeeFact {
            value: v1::MarginClosingFee::Unpublished as i32,
            documentation_url: STANDARD_MARGIN_URL.to_owned(),
        }),
        initial_margin_basis: Some(v1::MarginInitialBasisFact {
            value: v1::MarginInitialBasis::StandardMarginCurve as i32,
            documentation_url: STANDARD_MARGIN_URL.to_owned(),
        }),
        tier_exposure_basis: Some(v1::MarginTierExposureFact {
            value: v1::MarginTierExposure::Unpublished as i32,
            documentation_url: STANDARD_MARGIN_URL.to_owned(),
        }),
        maintenance_basis: Some(v1::MarginMaintenanceBasisFact {
            value: v1::MarginMaintenanceBasis::FractionOfInitialMargin as i32,
            documentation_url: STANDARD_MARGIN_URL.to_owned(),
        }),
        resting_order_loss: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: STANDARD_MARGIN_URL.to_owned(),
        }),
        available_balance_basis: Some(v1::MarginAvailableBalanceFact {
            value: v1::MarginAvailableBalance::Unpublished as i32,
            documentation_url: MARGIN_TYPES_URL.to_owned(),
        }),
        missing_tier_deduction: Some(v1::MarginMissingDeductionFact {
            value: v1::MarginMissingDeduction::None as i32,
            documentation_url: STANDARD_MARGIN_URL.to_owned(),
        }),
        hedge_close_reduce_only: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: MARGIN_TYPES_URL.to_owned(),
        }),
        opening_order_balance_test: Some(v1::MarginOpeningBalanceTestFact {
            value: v1::MarginOpeningBalanceTest::Unpublished as i32,
            documentation_url: MARGIN_TYPES_URL.to_owned(),
        }),
    }
}

fn decimal_fact(value: &str, url: &str) -> v1::MarginDecimalFact {
    v1::MarginDecimalFact {
        value: Some(parse_venue_decimal(value.as_bytes()).expect("static published decimal")),
        documentation_url: url.to_owned(),
    }
}

/// Resolves the published Coinbase Cross Standard Margin parameters for one
/// linear USDC perpetual. When the Coinbase futures catalog is loaded, verifies
/// that the instrument's public `max_leverage` equals the published tier `C1`
/// so silent venue re-tiering fails visibly instead of returning stale bounds.
pub fn standard_margin_formula(
    instrument: &v1::InstrumentIdentity,
    observed_at: v1::Timestamp,
    source_endpoint: String,
) -> Result<v1::StandardMarginFormula, v1::Problem> {
    let catalog_entry =
        super::catalog::by_canonical(v1::MarketType::Futures, &instrument.venue_symbol).ok();
    let base = match catalog_entry.as_ref() {
        Some(entry) => entry.base.as_str(),
        None => instrument
            .venue_symbol
            .strip_suffix("USDCPERP")
            .ok_or_else(|| {
                unsupported_problem(&format!(
                    "Coinbase standard margin parameters are declared for linear USDC perpetuals only; got {}",
                    instrument.venue_symbol
                ))
            })?,
    };
    let (_, tier_index, nmax) = LINEAR_PERPETUAL_PARAMS
        .binary_search_by_key(&base, |(symbol, _, _)| *symbol)
        .ok()
        .map(|index| LINEAR_PERPETUAL_PARAMS[index])
        .ok_or_else(|| {
            unsupported_problem(&format!(
                "no published Coinbase standard-margin tier parameters for {}",
                instrument.venue_symbol
            ))
        })?;
    let tier = TIERS[tier_index - 1];
    let c1_decimal = parse_venue_decimal(tier.c1.as_bytes()).expect("static C1");
    if let Some(catalog_leverage) = catalog_entry
        .as_ref()
        .and_then(|entry| entry.max_leverage.as_ref())
    {
        let matches = compare_venue_decimals(catalog_leverage, &c1_decimal)
            .map(|ordering| ordering == std::cmp::Ordering::Equal)
            .unwrap_or(false);
        if !matches {
            return Err(unsupported_problem(&format!(
                "Coinbase catalog max_leverage for {} disagrees with published {} C1 ({})",
                instrument.venue_symbol, tier.label, tier.c1
            )));
        }
    }
    Ok(v1::StandardMarginFormula {
        instrument: Some(instrument.clone()),
        tier: Some(v1::MarginTierLabelFact {
            tier: tier.label.to_owned(),
            documentation_url: REQUIREMENTS_BY_INSTRUMENT_URL.to_owned(),
        }),
        start_leverage_c1: Some(decimal_fact(tier.c1, STANDARD_MARGIN_URL)),
        end_leverage_c2: Some(decimal_fact(tier.c2, STANDARD_MARGIN_URL)),
        extended_leverage_c3: Some(decimal_fact(tier.c3, STANDARD_MARGIN_URL)),
        steepness_c4: Some(decimal_fact(tier.c4, STANDARD_MARGIN_URL)),
        max_amount_nmax: Some(decimal_fact(nmax, REQUIREMENTS_BY_INSTRUMENT_URL)),
        maintenance_to_initial_numerator: Some(decimal_fact("2", STANDARD_MARGIN_URL)),
        maintenance_to_initial_denominator: Some(decimal_fact("3", STANDARD_MARGIN_URL)),
        observed_at: Some(observed_at),
        source_endpoint,
    })
}
