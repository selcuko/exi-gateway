//! The coverage-map checker.
//!
//! `exi-test-coverage --repo PATH --map PATH` reads one map's `map.toml`, scans
//! the crates it names in the directory that holds the map's suite crate,
//! reads the map's groups, claims, budgets and known registers, and judges the
//! map with the shared checks. It names files relative to `--repo`. It prints
//! one `coverage-finding` line per finding, one `coverage-not-judged` line for
//! a check that could not judge its subject, and one `coverage-group` line per
//! group plus the map total. A final `coverage-claims` line accounts for every
//! claim: a `partial` or `good` claim is a claim on a unit's own behavior, and
//! a `smoke` claim records a control-level judgment with its stated gap.
//!
//! The checker names its rule prefixes and its group line; the check functions
//! and the map types are shared with a suite's guard test. It reads no clock,
//! network, environment value or Git state, so its output is deterministic.
//!
//! Exit 0: every check ran, with no finding and no not-judged rule.
//! Exit 1: a finding, a failed exercise minimum or a not-judged rule.
//! Exit 2: a usage or read error before any check; the message names it on
//! stderr and no stdout is printed.

use exi_test::coverage::{self, manifest, Grade, Members};
use exi_test::findings::Findings;
use exi_test::source;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;

/// The subject every map rule states on a finding.
const SUBJECT: &str = "coverage map";

struct Options {
    repo: PathBuf,
    map: PathBuf,
}

fn main() -> ExitCode {
    match run() {
        Ok(clean) => {
            if clean {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Err(error) => {
            eprintln!("exi-test-coverage: {error}");
            ExitCode::from(2)
        }
    }
}

/// Read, scan and judge one map; `Ok(false)` when a rule reported.
fn run() -> Result<bool, String> {
    let options = options()?;
    let manifest_path = options.map.join("map.toml");
    let manifest = manifest::load(&manifest_path)?;
    let crates_directory = manifest::crates_directory(&options.map)?;
    manifest.verify_crates(&crates_directory)?;

    let left_out_traits: Vec<&str> = manifest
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
    let skipped_modules: Vec<&str> = manifest
        .scan
        .skipped_modules
        .iter()
        .map(String::as_str)
        .collect();
    let config = source::Config {
        left_out_traits: &left_out_traits,
        off_features: &off_features,
        skipped_modules: &skipped_modules,
        declarations: &[],
    };
    let crates = manifest.crates();
    let scan = source::scan(&options.repo, &crates_directory, &crates, &config);
    let map = manifest.read(&options.repo, &options.map);
    let (registered, known_error) = match manifest.registered(&options.map) {
        Ok(registered) => (registered, None),
        Err(error) => (manifest.registrations(), Some(error)),
    };
    let rules = manifest.rules();
    let members = Members::new(&map.groups);

    let mut findings = Findings::default();
    coverage::minimums(&mut findings, &scan, &map, &registered, &rules, &crates);
    judge(&mut findings, "coverage.scan", scan.problems.clone());
    judge(
        &mut findings,
        "coverage.unmapped",
        coverage::unmapped(&scan, &members),
    );
    judge(
        &mut findings,
        "coverage.stale",
        coverage::stale(&scan, &map.groups, &members),
    );
    judge(
        &mut findings,
        "coverage.inventory",
        coverage::check_inventory(&map.groups, &rules),
    );
    // Every claim is accounted for by its grade: a `smoke` claim records a
    // control-level judgment, so it must state the gap that says what only the
    // planted defect judges; a `partial` or `good` claim is a claim on the
    // unit's own behavior. A control claim without that reason would be a
    // claim the group summary hides, so it is a claim-text finding.
    let claims = coverage::claims(&map);
    let mut unit_claims = 0_usize;
    let mut control_claims = 0_usize;
    let mut control_limits = Vec::new();
    for located in &claims {
        match located.claim.grade {
            Grade::Smoke => {
                control_claims += 1;
                if located.claim.gaps.iter().all(|gap| gap.trim().is_empty()) {
                    control_limits.push(format!(
                        "{}: scenario {}'s control claim on {} states no gap reason",
                        located.file, located.name, located.claim.unit
                    ));
                }
                if !located.claim.judges.starts_with("Control: ") {
                    control_limits.push(format!(
                        "{}: scenario {}'s smoke claim on {} does not name the control it records",
                        located.file, located.name, located.claim.unit
                    ));
                }
            }
            Grade::Partial | Grade::Good => unit_claims += 1,
        }
    }
    let mut schema = map.problems.clone();
    schema.extend(coverage::claim_text(&map));
    schema.extend(control_limits);
    judge(&mut findings, "coverage.schema", schema);
    judge(
        &mut findings,
        "coverage.scenarios",
        coverage::scenarios(&registered, &map),
    );
    judge(
        &mut findings,
        "coverage.unknown_unit",
        coverage::unknown_units(&map, &scan, &members, &[]),
    );
    judge(&mut findings, "coverage.oracle", coverage::oracles(&map));
    judge(
        &mut findings,
        "coverage.budget",
        coverage::hot_budgets(&map, &members),
    );
    if known_error.is_none() {
        judge(
            &mut findings,
            "coverage.known",
            coverage::known(&registered, &map),
        );
    }

    for finding in findings.found() {
        println!("coverage-finding {finding}");
    }
    if let Some(error) = &known_error {
        println!("coverage-not-judged coverage.known: {error}");
    }
    report(&map, &members);
    println!(
        "coverage-claims total={} unit={} control={}",
        claims.len(),
        unit_claims,
        control_claims
    );
    Ok(findings.found().is_empty() && known_error.is_none())
}

/// Judge one rule: every text is a finding on the map.
fn judge(findings: &mut Findings, rule: &str, texts: Vec<String>) {
    findings.judge(rule, SUBJECT, texts);
}

/// One line per group and one for the map: units, grades, hot and high-risk.
fn report(map: &coverage::Map, members: &Members<'_>) {
    let grades = coverage::grades(map, members);
    let mut totals: BTreeMap<&str, usize> = BTreeMap::new();
    for group in &map.groups {
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        for unit in &group.units {
            let grade = match grades.get(unit.id.as_str()) {
                None => "none",
                Some(Grade::Smoke) => "smoke",
                Some(Grade::Partial) => "partial",
                Some(Grade::Good) => "good",
            };
            *counts.entry(grade).or_default() += 1;
            *counts.entry("units").or_default() += 1;
            if unit.hot {
                *counts.entry("hot").or_default() += 1;
            }
            if unit.risk == coverage::Risk::High {
                *counts.entry("high_risk").or_default() += 1;
            }
        }
        for (key, count) in &counts {
            *totals.entry(key).or_default() += count;
        }
        println!("coverage-group group={} {}", group.code, line(&counts));
    }
    println!("coverage-group group=all {}", line(&totals));
}

fn line(counts: &BTreeMap<&str, usize>) -> String {
    [
        "units",
        "none",
        "smoke",
        "partial",
        "good",
        "hot",
        "high_risk",
    ]
    .iter()
    .map(|key| format!("{key}={}", counts.get(key).copied().unwrap_or(0)))
    .collect::<Vec<_>>()
    .join(" ")
}

fn options() -> Result<Options, String> {
    let mut repo = None;
    let mut map = None;
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--repo" => {
                repo = Some(PathBuf::from(
                    arguments.next().ok_or("--repo needs a path")?,
                ));
            }
            "--map" => {
                map = Some(PathBuf::from(arguments.next().ok_or("--map needs a path")?));
            }
            other => {
                return Err(format!(
                    "unknown argument {other}; usage: exi-test-coverage --repo PATH --map PATH"
                ));
            }
        }
    }
    let repo = repo.ok_or("usage: exi-test-coverage --repo PATH --map PATH")?;
    let map = map.ok_or("usage: exi-test-coverage --repo PATH --map PATH")?;
    if !repo.is_dir() {
        return Err(format!("{}: not a directory", repo.display()));
    }
    if !map.is_dir() {
        return Err(format!("{}: not a directory", map.display()));
    }
    Ok(Options { repo, map })
}
