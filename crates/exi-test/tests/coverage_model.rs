//! The coverage map's model, reader and resolution against a small manifest.

use exi_test::coverage::{
    self, Claim, ExternalClaims, Grade, Members, NamedClaims, OracleKind, Roots,
};
use exi_test::temp::Scratch;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};

const G01: &str = r#"
title = "First group"

[[unit]]
id = "G01.1"
name = "The decision"
category = "pure-decision"
hot = true
risk = "high"
members = ["demo_lib::decide", "demo_lib::rules::*", "demo_lib::rules::inner::special"]

[[unit]]
id = "G01.2"
name = "The writer"
category = "store-operation"
hot = false
risk = "low"
no_budget = "the fixture writes nothing"
members = ["operation:demo_insert"]
"#;

const G02: &str = r#"
title = "Second group"

[[unit]]
id = "G02.1"
name = "The inner rule"
category = "mapping-encoding"
hot = false
risk = "medium"
members = ["demo_lib::rules::inner::*"]
"#;

const SCENARIOS: &str = r#"
[[scenario]]
name = "map"
claims = []

[[scenario]]
name = "decide"
[[scenario.claim]]
unit = "demo_lib::decide"
grade = "good"
judges = "the decision against an independent table"
oracle = "an independent table"
oracle_kind = "independent"
known = [17]
gaps = ["the fixture states one gap"]

[[scenario.claim]]
unit = "demo_lib::rules::inner::check"
grade = "smoke"
judges = "the inner rule's pinned output"
oracle = "a pinned table"
oracle_kind = "pinned-shared"
"#;

const BUDGETS: &str = r#"
[[budget]]
subject = "coverage map"
measure = "units"
kind = "derived"
limit = 2
reason = "one per group"
units = ["G01.1", "demo_lib::rules::inner::check"]
"#;

const EMPTY_SCENARIOS: &str = r#"
[[scenario]]
name = "map"
claims = []
"#;

static NEXT: AtomicU32 = AtomicU32::new(0);

/// A scratch directory holding the small manifest:
///
/// - two group files, one with an operation member and one with a nested glob;
/// - the `coverage` tier's claims, and a `books` tier registered without a file;
/// - an external claims file, which the reader must not call a stray;
/// - one unregistered claims file, which must be a stray;
/// - one budget file naming a unit by id and by item path.
fn manifest(name: &str) -> Scratch {
    let scratch = scratch(name);
    let root = scratch.path();
    write(root, "coverage/units/G01.toml", G01);
    write(root, "coverage/units/G02.toml", G02);
    write(root, "coverage/scenarios/coverage.toml", SCENARIOS);
    write(root, "coverage/scenarios/exi.toml", EMPTY_SCENARIOS);
    write(root, "coverage/scenarios/stray.toml", EMPTY_SCENARIOS);
    write(root, "budgets/coverage.toml", BUDGETS);
    scratch
}

fn scratch(name: &str) -> Scratch {
    let unique = NEXT.fetch_add(1, Ordering::Relaxed);
    let directory = std::env::temp_dir().join(format!(
        "exi-test-coverage-model-{}-{unique}-{name}",
        std::process::id()
    ));
    Scratch::create(directory).expect("a scratch directory")
}

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().expect("a parent directory"))
        .expect("the fixture directories");
    std::fs::write(path, text).expect("a fixture file");
}

fn roots<'a>(
    repository: &'a Path,
    coverage: &'a Path,
    budgets: &'a Path,
    tiers: &'a [&'a str],
    external: &'a [&'a str],
) -> Roots<'a> {
    Roots {
        repo: repository,
        coverage,
        budgets,
        tiers,
        external,
    }
}

fn claim(unit: &str, grade: Grade) -> Claim {
    Claim {
        unit: unit.to_owned(),
        grade,
        judges: "the fixture".to_owned(),
        oracle: "the fixture".to_owned(),
        oracle_kind: OracleKind::Independent,
        known: Vec::new(),
        gaps: Vec::new(),
    }
}

#[test]
fn read_loads_units_tiers_strays_and_budgets() {
    let scratch = manifest("read");
    let repo = scratch.path();
    let coverage_dir = repo.join("coverage");
    let budgets_dir = repo.join("budgets");
    let map = coverage::read(&roots(
        repo,
        &coverage_dir,
        &budgets_dir,
        &["coverage", "books"],
        &["exi"],
    ));

    assert!(map.problems.is_empty(), "{:?}", map.problems);
    assert_eq!(
        map.groups
            .iter()
            .map(|group| group.code.as_str())
            .collect::<Vec<_>>(),
        ["G01", "G02"]
    );
    assert_eq!(map.groups[0].title, "First group");
    assert_eq!(map.groups[0].units.len(), 2);
    assert_eq!(map.groups[0].units[0].id, "G01.1");
    assert_eq!(map.groups[0].units[0].members.len(), 3);
    assert_eq!(
        map.groups[0].units[1].no_budget.as_deref(),
        Some("the fixture writes nothing")
    );

    assert_eq!(map.tiers.len(), 2);
    assert_eq!(map.tiers[0].tier, "coverage");
    assert_eq!(
        map.tiers[0].path.as_deref(),
        Some("coverage/scenarios/coverage.toml")
    );
    assert_eq!(map.tiers[0].scenarios.len(), 2);
    assert_eq!(map.tiers[0].scenarios[1].name, "decide");
    assert_eq!(map.tiers[0].scenarios[1].claim.len(), 2);
    assert_eq!(
        map.tiers[0].scenarios[1].claim[0].known[0].as_integer(),
        Some(17)
    );
    assert_eq!(
        map.tiers[0].scenarios[1].claim[1].oracle_kind,
        OracleKind::PinnedShared
    );

    // A registered tier with no claims file states none; it is not a problem.
    assert_eq!(map.tiers[1].tier, "books");
    assert_eq!(
        map.tiers[1].path.as_deref(),
        Some("coverage/scenarios/books.toml")
    );
    assert!(map.tiers[1].scenarios.is_empty());

    assert_eq!(map.strays, vec!["coverage/scenarios/stray.toml".to_owned()]);

    // The reader loads budgets but never another suite's claims file.
    assert_eq!(map.budgets.len(), 1);
    assert_eq!(map.budgets[0].0, "coverage");
    assert_eq!(map.budgets[0].1.subject, "coverage map");
    assert_eq!(map.budgets[0].1.units.len(), 2);
    assert!(map.external.is_empty());
}

#[test]
fn read_treats_a_missing_budgets_directory_as_empty() {
    let scratch = manifest("no-budgets");
    let repo = scratch.path();
    let coverage_dir = repo.join("coverage");
    // The EXI map has no `budgets/` directory: no tier measures a budget, and
    // an absent directory is an empty budget set, not a schema problem.
    let missing = repo.join("absent-budgets");
    assert!(!missing.exists());
    let map = coverage::read(&roots(
        repo,
        &coverage_dir,
        &missing,
        &["coverage", "books"],
        &["exi"],
    ));

    assert!(map.problems.is_empty(), "{:?}", map.problems);
    assert!(map.budgets.is_empty());
    assert_eq!(map.groups.len(), 2);
    assert_eq!(map.tiers.len(), 2);
}

#[test]
fn read_reports_each_schema_problem() {
    let scratch = scratch("problems");
    let repo = scratch.path();
    write(
        repo,
        "coverage/units/G01.toml",
        r#"
title = "Bad group"

[[unit]]
id = "G01.1"
name = "The unit"
category = "pure-decision"
hot = false
risk = "low"
members = ["demo_lib::unit"]
owner = "nobody"
"#,
    );
    write(
        repo,
        "coverage/scenarios/coverage.toml",
        "[[scenario]]\nname = \"map\"\nclaims = []\nowner = \"nobody\"\n",
    );
    write(
        repo,
        "budgets/coverage.toml",
        r#"
[[budget]]
subject = "coverage map"
measure = "units"
kind = "derived"
limit = 1
reason = ""
"#,
    );
    let coverage_dir = repo.join("coverage");
    let budgets_dir = repo.join("budgets");
    let map = coverage::read(&roots(
        repo,
        &coverage_dir,
        &budgets_dir,
        &["coverage"],
        &[],
    ));

    assert_eq!(map.problems.len(), 3, "{:?}", map.problems);
    assert!(map.problems[0].starts_with("coverage/units/G01.toml: "));
    assert!(map.problems[1].starts_with("coverage/scenarios/coverage.toml: "));
    assert!(map.problems[2].ends_with(": units of coverage map states no reason"));
}

#[test]
fn parsers_state_the_group_and_claims_and_refuse_unknown_keys() {
    let group = coverage::parse_units("G01", G01).expect("a group");
    assert_eq!(group.code, "G01");
    assert_eq!(group.title, "First group");
    assert_eq!(group.units.len(), 2);

    let claims = coverage::parse_scenarios(SCENARIOS).expect("scenario claims");
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[0].name, "map");
    assert_eq!(claims[0].claims.as_ref().map(Vec::len), Some(0));
    assert_eq!(claims[1].claim[0].grade, Grade::Good);
    assert_eq!(claims[1].claim[0].gaps, ["the fixture states one gap"]);
    assert_eq!(claims[1].claim[1].oracle_kind, OracleKind::PinnedShared);

    assert!(coverage::parse_units(
        "G01",
        "title = \"T\"\n[[unit]]\nid = \"G01.1\"\nname = \"n\"\ncategory = \"pure-decision\"\nhot = false\nrisk = \"low\"\nmembers = [\"demo_lib::n\"]\nowner = 1\n"
    )
    .is_err());
    assert!(
        coverage::parse_scenarios("[[scenario]]\nname = \"map\"\nclaims = []\nowner = 1\n")
            .is_err()
    );
}

#[test]
fn members_resolve_exact_before_glob_and_longer_glob_before_shorter() {
    assert_eq!(
        coverage::specificity("demo_lib::decide", "demo_lib::decide"),
        Some((1, 16))
    );
    assert_eq!(
        coverage::specificity("demo_lib::rules::*", "demo_lib::rules::check"),
        Some((0, 17))
    );
    assert_eq!(
        coverage::specificity("demo_lib::rules::inner::*", "demo_lib::rules::other"),
        None
    );
    assert_eq!(
        coverage::specificity("demo_lib::decide", "demo_lib::decide_now"),
        None
    );

    let scratch = manifest("members");
    let repo = scratch.path();
    let coverage_dir = repo.join("coverage");
    let budgets_dir = repo.join("budgets");
    let map = coverage::read(&roots(
        repo,
        &coverage_dir,
        &budgets_dir,
        &["coverage"],
        &["exi"],
    ));
    let members = Members::new(&map.groups);

    assert_eq!(
        members
            .unit_of("demo_lib::decide")
            .map(|unit| unit.id.as_str()),
        Some("G01.1")
    );
    assert_eq!(
        members
            .unit_of("demo_lib::rules::other")
            .map(|unit| unit.id.as_str()),
        Some("G01.1")
    );
    // A longer glob outranks the shorter one that also names this item.
    assert_eq!(
        members
            .unit_of("demo_lib::rules::inner::check")
            .map(|unit| unit.id.as_str()),
        Some("G02.1")
    );
    // An exact member outranks the glob that also names this item.
    assert_eq!(
        members
            .unit_of("demo_lib::rules::inner::special")
            .map(|unit| unit.id.as_str()),
        Some("G01.1")
    );
    assert!(members.unit_of("demo_lib::nowhere").is_none());
    assert_eq!(
        members.unit_by_id("G02.1").map(|unit| unit.name.as_str()),
        Some("The inner rule")
    );
    assert!(members.unit_by_id("G99.1").is_none());
    assert_eq!(
        members.budgeted("G01.1").map(|unit| unit.id.as_str()),
        Some("G01.1")
    );
    assert_eq!(
        members
            .budgeted("demo_lib::rules::inner::check")
            .map(|unit| unit.id.as_str()),
        Some("G02.1")
    );
    assert!(members.budgeted("demo_lib::nowhere").is_none());

    assert_eq!(
        coverage::units(&map.groups)
            .map(|unit| unit.id.as_str())
            .collect::<Vec<_>>(),
        ["G01.1", "G01.2", "G02.1"]
    );
}

#[test]
fn grades_take_the_highest_claim_across_tiers_and_external_files() {
    let scratch = manifest("grades");
    let repo = scratch.path();
    let coverage_dir = repo.join("coverage");
    let budgets_dir = repo.join("budgets");
    let mut map = coverage::read(&roots(
        repo,
        &coverage_dir,
        &budgets_dir,
        &["coverage"],
        &["exi"],
    ));
    let members = Members::new(&map.groups);
    let grades = coverage::grades(&map, &members);
    assert_eq!(grades.len(), 2);
    assert_eq!(grades.get("G01.1"), Some(&Grade::Good));
    assert_eq!(grades.get("G02.1"), Some(&Grade::Smoke));

    // An external suite's claim raises a grade, a lower one never lowers it,
    // and a claim that names no unit states no grade.
    map.external.push(ExternalClaims {
        file: "coverage/scenarios/exi.toml".to_owned(),
        entries: vec![NamedClaims {
            name: "rule".to_owned(),
            claim: vec![
                claim("demo_lib::rules::inner::check", Grade::Partial),
                claim("demo_lib::rules::inner::special", Grade::Smoke),
                claim("demo_lib::nowhere", Grade::Good),
            ],
        }],
    });
    let members = Members::new(&map.groups);
    let grades = coverage::grades(&map, &members);
    assert_eq!(grades.len(), 2);
    assert_eq!(grades.get("G01.1"), Some(&Grade::Good));
    assert_eq!(grades.get("G02.1"), Some(&Grade::Partial));
}
