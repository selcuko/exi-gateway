//! The coverage-map guard.
//!
//! Two statements must agree with the code, and this test is the cross-check:
//! `coverage/map.toml` states the tiers the suite registers, and
//! `src/registry.rs` states the rule and control inventory. The compiled
//! `Rule::ALL`, `RestRule::ALL`, decode mutations and REST controls are the
//! authority; the manifest and the registry are projections, so the test
//! compares their order, labels and names exactly.
//!
//! The test then reads the real map through the same shared loader, scanner
//! and checks the standalone checker uses, and asserts the map judges clean:
//! no finding and no failed exercise minimum. A planted defect fails here as it
//! fails the standalone coverage check, without a second checker.
//!
//! Every smoke-graded claim records a control. The test requires each one to
//! name its control, state a gap reason and account for exactly one stated
//! control; a control claim removed from the map, or a control added to a pass
//! without its claim, fails here. Every registry control is compared with the
//! compiled inventory: the decode mutations, the REST controls and reported
//! controls, and `controls.rs`'s replay and agreement lists that the passes
//! read.
//!
//! The suite passes the control lists to the check by value in the tier, so
//! the test includes the modules that hold them by `#[path]`; it never
//! includes `main.rs`, so the binary's tests do not run twice. The registry is
//! the value-only module `main.rs` declares, and its `tiers()` projection is
//! the same one the executable accepts commands from and this guard compares
//! with the map.

#![allow(dead_code)]

#[path = "../src/controls.rs"]
mod controls;
#[path = "../src/registry.rs"]
mod registry;
#[path = "../src/rest.rs"]
mod rest;
#[path = "../src/rules.rs"]
mod rules;
#[path = "../src/selfcheck.rs"]
mod selfcheck;

use exi_capture::{capture_format, decimal, evidence, facts, replay, rest_format, rest_replay};
use exi_test::coverage::{self, manifest, Grade, Members};
use exi_test::findings::Findings;
use exi_test::source;
use std::path::{Path, PathBuf};

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("the suite crate lies two directories below the repository root")
        .to_owned()
}

fn map_directory() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("coverage")
}

fn loaded() -> manifest::Manifest {
    manifest::load(&map_directory().join("map.toml"))
        .unwrap_or_else(|error| panic!("the map's map.toml does not load: {error}"))
}

#[test]
fn the_map_registration_matches_the_suite_inventory() {
    let manifest = loaded();
    let stated: Vec<(&str, Vec<&str>)> = manifest
        .tiers
        .iter()
        .map(|tier| {
            (
                tier.name.as_str(),
                tier.scenarios.iter().map(String::as_str).collect(),
            )
        })
        .collect();
    let inventory: Vec<(&str, Vec<&str>)> = registry::tiers()
        .iter()
        .map(|tier| (tier.name, tier.scenarios.to_vec()))
        .collect();
    assert_eq!(stated, inventory);
}

#[test]
fn the_rule_inventory_matches_the_compiled_rules() {
    let stated: Vec<(registry::Stage, &str)> = registry::RULES
        .iter()
        .map(|rule| (rule.stage, rule.label))
        .collect();
    let compiled: Vec<(registry::Stage, &str)> = rules::Rule::ALL
        .iter()
        .map(|rule| (registry::Stage::Decode, rule.label()))
        .chain(
            rest::RestRule::ALL
                .iter()
                .map(|rule| (registry::Stage::Rest, rule.label())),
        )
        .collect();
    assert_eq!(stated, compiled);
}

#[test]
fn the_decode_controls_match_the_compiled_mutations() {
    let stated: Vec<(registry::Stage, &str, &str)> = registry::DECODE_CONTROLS
        .iter()
        .map(|control| (control.stage, control.rule, control.name))
        .collect();
    let compiled: Vec<(registry::Stage, &str, &str)> = selfcheck::mutations()
        .iter()
        .map(|mutation| {
            (
                registry::Stage::Decode,
                mutation.rule.label(),
                mutation.name,
            )
        })
        .collect();
    assert_eq!(stated, compiled);
}

#[test]
fn the_rest_controls_match_the_compiled_inventory() {
    let stated: Vec<(registry::Stage, &str, &str)> = registry::REST_CONTROLS
        .iter()
        .map(|control| (control.stage, control.rule, control.name))
        .collect();
    let compiled: Vec<(registry::Stage, &str, &str)> = rest::control_inventory()
        .into_iter()
        .map(|(rule, name)| (registry::Stage::Rest, rule, name))
        .collect();
    assert_eq!(stated, compiled);

    let stated: Vec<(&str, &str)> = registry::REST_REPORTED_CONTROLS
        .iter()
        .map(|control| (control.rule, control.name))
        .collect();
    let compiled: Vec<(&str, &str)> = rest::REPORTED_CONTROLS
        .iter()
        .map(|(rule, name)| (rule.label(), *name))
        .collect();
    assert_eq!(stated, compiled);

    assert_eq!(
        registry::REST_REQUEST_SYMBOL_CONTROL.rule,
        rest::RestRule::RequestSymbol.label()
    );
    assert_eq!(
        registry::REST_REQUEST_SYMBOL_CONTROL.stage,
        registry::Stage::Rest
    );
}

#[test]
fn the_map_judges_clean() {
    let manifest = loaded();
    let repo = repository_root();
    let coverage = map_directory();
    let crates_directory = manifest::crates_directory(&coverage)
        .unwrap_or_else(|error| panic!("the map lies in no suite crate: {error}"));
    manifest
        .verify_crates(&crates_directory)
        .unwrap_or_else(|error| panic!("the map names a crate the repository lacks: {error}"));

    let left_out: Vec<&str> = manifest
        .scan
        .left_out_traits
        .iter()
        .map(String::as_str)
        .collect();
    let off_features: Vec<&str> = manifest
        .scan
        .off_features
        .iter()
        .map(String::as_str)
        .collect();
    let skipped: Vec<&str> = manifest
        .scan
        .skipped_modules
        .iter()
        .map(String::as_str)
        .collect();
    let config = source::Config {
        left_out_traits: &left_out,
        off_features: &off_features,
        skipped_modules: &skipped,
        declarations: &[],
    };
    let crates = manifest.crates();
    let scan = source::scan(&repo, &crates_directory, &crates, &config);
    let map = manifest.read(&repo, &coverage);
    let registered = manifest
        .registered(&coverage)
        .unwrap_or_else(|error| panic!("the map's known registers do not load: {error}"));
    let rules = manifest.rules();
    let members = Members::new(&map.groups);

    let mut findings = Findings::default();
    coverage::minimums(&mut findings, &scan, &map, &registered, &rules, &crates);
    let mut texts = scan.problems.clone();
    texts.extend(coverage::unmapped(&scan, &members));
    texts.extend(coverage::stale(&scan, &map.groups, &members));
    texts.extend(coverage::check_inventory(&map.groups, &rules));
    texts.extend(map.problems.iter().cloned());
    texts.extend(coverage::claim_text(&map));
    texts.extend(coverage::scenarios(&registered, &map));
    texts.extend(coverage::unknown_units(&map, &scan, &members, &[]));
    texts.extend(coverage::oracles(&map));
    texts.extend(coverage::hot_budgets(&map, &members));
    texts.extend(coverage::known(&registered, &map));
    assert!(texts.is_empty(), "{texts:?}");
    assert!(
        findings.found().is_empty(),
        "failed minimums: {:?}",
        findings
            .found()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
    );

    // The map is exercised, not only finding-free.
    assert!(!map.groups.is_empty());
    assert!(!coverage::claims(&map).is_empty());
    assert!(map
        .groups
        .iter()
        .flat_map(|group| &group.units)
        .any(|unit| unit.hot));
    let grades = coverage::grades(&map, &members);
    assert!(grades
        .values()
        .any(|grade| matches!(grade, Grade::Partial | Grade::Good | Grade::Smoke)));
    // No tier measures a map budget, so the map states no `budgets/`
    // directory; the reader treats that absence as an empty budget set. A
    // schema problem here would make every map with no budget fail.
    assert!(!coverage.join("budgets").exists());
    assert!(map.budgets.is_empty());
}

#[test]
fn the_replay_and_agreement_controls_match_the_passes() {
    let stated: Vec<(registry::Stage, &str, &str)> = registry::REPLAY_CONTROLS
        .iter()
        .map(|control| (control.stage, control.rule, control.name))
        .collect();
    let compiled: Vec<(registry::Stage, &str, &str)> = controls::REPLAY
        .iter()
        .map(|(rule, name)| (registry::Stage::Replay, *rule, *name))
        .collect();
    assert_eq!(stated, compiled);

    assert_eq!(
        (
            registry::AGREEMENT_CONTROL.stage,
            registry::AGREEMENT_CONTROL.rule,
            registry::AGREEMENT_CONTROL.name,
        ),
        (
            registry::Stage::Agreement,
            controls::AGREEMENT.0,
            controls::AGREEMENT.1,
        )
    );
}

#[test]
fn every_control_claim_accounts_for_one_stated_control() {
    let manifest = loaded();
    let repo = repository_root();
    let coverage = map_directory();
    let map = manifest.read(&repo, &coverage);

    let mut claimed: Vec<(registry::Stage, &str, &str)> = Vec::new();
    let mut unit_claims = 0_usize;
    for located in coverage::claims(&map) {
        match located.claim.grade {
            Grade::Smoke => {
                assert!(
                    !located.claim.gaps.iter().all(|gap| gap.trim().is_empty()),
                    "a control claim states no gap reason: {}: {}",
                    located.file,
                    located.claim.judges
                );
                claimed.push(control_claim(located.claim).unwrap_or_else(|| {
                    panic!(
                        "a smoke claim does not name its control: {}: {}",
                        located.file, located.claim.judges
                    )
                }));
            }
            Grade::Partial | Grade::Good => unit_claims += 1,
        }
    }

    let mut stated: Vec<(registry::Stage, &str, &str)> = Vec::new();
    for control in registry::DECODE_CONTROLS
        .iter()
        .chain(registry::REST_CONTROLS)
        .chain(registry::REST_REPORTED_CONTROLS)
        .chain(registry::REPLAY_CONTROLS)
    {
        stated.push((control.stage, control.rule, control.name));
    }
    stated.push((
        registry::REST_REQUEST_SYMBOL_CONTROL.stage,
        registry::REST_REQUEST_SYMBOL_CONTROL.rule,
        registry::REST_REQUEST_SYMBOL_CONTROL.name,
    ));
    stated.push((
        registry::AGREEMENT_CONTROL.stage,
        registry::AGREEMENT_CONTROL.rule,
        registry::AGREEMENT_CONTROL.name,
    ));

    claimed.sort_unstable();
    stated.sort_unstable();
    assert_eq!(claimed, stated);
    assert!(unit_claims > 0);
}

/// The control a smoke claim records, from its `Control: <name> (<stage>
/// <rule>).` opening. A replay control names only its stage; `demand` judges
/// admission and `read` judges epoch.
fn control_claim(claim: &coverage::Claim) -> Option<(registry::Stage, &str, &str)> {
    let rest = claim.judges.strip_prefix("Control: ")?;
    let (name, tail) = rest.split_once(" (")?;
    let (inside, _) = tail.split_once("). ")?;
    if inside == "replay" {
        let rule = match name {
            "demand" => "admission",
            "read" => "epoch",
            _ => name,
        };
        return Some((registry::Stage::Replay, rule, name));
    }
    if inside == "agreement" {
        // The agreement tier prints no rule labels; its control is named only.
        return Some((registry::Stage::Agreement, "", name));
    }
    let (stage, rule) = inside.split_once(' ')?;
    let stage = match stage {
        "decode" => registry::Stage::Decode,
        "REST" => registry::Stage::Rest,
        "agreement" => registry::Stage::Agreement,
        _ => return None,
    };
    Some((stage, rule, name))
}
