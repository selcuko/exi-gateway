//! The coverage-map checks judged against small, in-memory maps and scans.
//!
//! The suite owns the rule names (`coverage.unmapped`, `coverage.stale`, …) and
//! the report lines; these tests judge the generic check functions and their
//! exact message shapes. Each test names the suite rule its check backs.

use exi_test::budget::{Budget, Kind as BudgetKind};
use exi_test::coverage::{
    self, Category, Claim, ExternalClaims, Grade, Group, GroupRange, InventoryRules, Map, Members,
    NamedClaims, OracleKind, PathHint, Registered, Risk, ScenarioClaims, TierClaims, Unit,
};
use exi_test::source::{Alias, Item, Kind as ItemKind, Scan};

fn item(path: &str, file: &str, kind: ItemKind) -> Item {
    Item {
        path: path.to_owned(),
        kind,
        file: file.to_owned(),
        left_out: false,
        class: None,
    }
}

fn scan(items: Vec<Item>, aliases: Vec<Alias>) -> Scan {
    Scan {
        items,
        aliases,
        problems: Vec::new(),
    }
}

fn unit(id: &str, hot: bool, no_budget: Option<&str>, members: &[&str]) -> Unit {
    Unit {
        id: id.to_owned(),
        name: format!("unit {id}"),
        category: Category::PureDecision,
        hot,
        risk: Risk::Low,
        no_budget: no_budget.map(str::to_owned),
        members: members.iter().map(|member| (*member).to_owned()).collect(),
    }
}

fn group(code: &str, title: &str, units: Vec<Unit>) -> Group {
    Group {
        code: code.to_owned(),
        title: title.to_owned(),
        units,
    }
}

fn claim(unit: &str, grade: Grade, oracle_kind: OracleKind, known: Vec<toml::Value>) -> Claim {
    Claim {
        unit: unit.to_owned(),
        grade,
        judges: "the scenario judges this".to_owned(),
        oracle: "the source".to_owned(),
        oracle_kind,
        known,
        gaps: Vec::new(),
    }
}

fn scenario(name: &str, claims: Vec<Claim>) -> ScenarioClaims {
    ScenarioClaims {
        name: name.to_owned(),
        claim: claims,
        claims: None,
    }
}

fn tier(name: &str, path: &str, scenarios: Vec<ScenarioClaims>) -> TierClaims {
    TierClaims {
        tier: name.to_owned(),
        path: Some(path.to_owned()),
        scenarios,
    }
}

fn external(file: &str, entries: Vec<(&str, Vec<Claim>)>) -> ExternalClaims {
    ExternalClaims {
        file: file.to_owned(),
        entries: entries
            .into_iter()
            .map(|(name, claim)| NamedClaims {
                name: name.to_owned(),
                claim,
            })
            .collect(),
    }
}

fn budget(measure: &str, subject: &str, units: &[&str]) -> Budget {
    Budget {
        subject: subject.to_owned(),
        measure: measure.to_owned(),
        kind: BudgetKind::Ceiling,
        limit: 10,
        reason: "a measured ceiling".to_owned(),
        units: units.iter().map(|unit| (*unit).to_owned()).collect(),
    }
}

fn rules() -> InventoryRules<'static> {
    InventoryRules {
        groups: GroupRange { first: 1, last: 14 },
        operation_prefix: "operation:",
    }
}

/// `coverage.unmapped`: only must-map items a unit does not own are findings.
#[test]
fn unmapped_names_every_must_map_item_no_unit_owns() {
    let groups = vec![group(
        "G01",
        "Owned",
        vec![
            unit("G01.owned", false, None, &["demo_lib::owned"]),
            unit("G01.covered", false, None, &["demo_lib::covered::*"]),
        ],
    )];
    let members = Members::new(&groups);
    let mut left_out = item(
        "demo_lib::left_out",
        "crates/demo-lib/src/lib.rs",
        ItemKind::Function,
    );
    left_out.left_out = true;
    let scan = scan(
        vec![
            item(
                "demo_lib::owned",
                "crates/demo-lib/src/lib.rs",
                ItemKind::Function,
            ),
            item(
                "demo_lib::covered::item",
                "crates/demo-lib/src/covered.rs",
                ItemKind::Function,
            ),
            item(
                "demo_lib::loose",
                "crates/demo-lib/src/lib.rs",
                ItemKind::Function,
            ),
            item(
                "operation:insert",
                "crates/demo-lib/src/store.rs",
                ItemKind::Declared,
            ),
            item(
                "demo_lib::CONST",
                "crates/demo-lib/src/lib.rs",
                ItemKind::Constant,
            ),
            left_out,
        ],
        Vec::new(),
    );
    assert_eq!(
        coverage::unmapped(&scan, &members),
        vec![
            "crates/demo-lib/src/lib.rs: demo_lib::loose is in no unit".to_owned(),
            "crates/demo-lib/src/store.rs: operation:insert is in no unit".to_owned(),
        ]
    );
}

/// `coverage.stale`: a member that names nothing, a glob every item it names
/// leaves for a more specific member, and an alias a member may name.
#[test]
fn stale_reports_members_that_name_nothing_and_globs_a_more_specific_member_beats() {
    let groups = vec![
        group(
            "G01",
            "One",
            vec![unit(
                "G01.broad",
                false,
                None,
                &["demo_lib::broad::*", "demo_lib::gone"],
            )],
        ),
        group(
            "G02",
            "Two",
            vec![unit(
                "G02.narrow",
                false,
                None,
                &["demo_lib::broad::kept", "demo_lib::nowhere::*"],
            )],
        ),
        group(
            "G03",
            "Three",
            vec![unit("G03.alias", false, None, &["demo_lib::Alias"])],
        ),
    ];
    let members = Members::new(&groups);
    let scan = scan(
        vec![item(
            "demo_lib::broad::kept",
            "crates/demo-lib/src/lib.rs",
            ItemKind::Function,
        )],
        vec![Alias {
            path: "demo_lib::Alias".to_owned(),
            target: "demo_lib::broad::kept".to_owned(),
        }],
    );
    assert_eq!(
        coverage::stale(&scan, &groups, &members),
        vec![
            "unit G01.broad: member demo_lib::broad::* names only items more specific members name"
                .to_owned(),
            "unit G01.broad: member demo_lib::gone names nothing in the source".to_owned(),
            "unit G02.narrow: member demo_lib::nowhere::* names nothing in the source".to_owned(),
        ]
    );
}

/// `coverage.inventory`: a well-formed map has no finding.
#[test]
fn inventory_accepts_a_well_formed_map() {
    let mut store = unit(
        "G01.store",
        true,
        Some("the store waits for the archive to come back"),
        &["operation:insert"],
    );
    store.category = Category::StoreOperation;
    let groups = vec![group(
        "G01",
        "Group one",
        vec![unit("G01.plain", false, None, &["demo_lib::plain"]), store],
    )];
    assert_eq!(
        coverage::check_inventory(&groups, &rules()),
        Vec::<String>::new()
    );
}

/// `coverage.inventory`: every shape defect keeps its message and its order.
#[test]
fn inventory_reports_each_shape_defect_in_order() {
    let groups = vec![
        Group {
            code: "G15".to_owned(),
            title: " ".to_owned(),
            units: Vec::new(),
        },
        group(
            "G01",
            "Group one",
            vec![
                Unit {
                    id: "G99.copy".to_owned(),
                    name: " ".to_owned(),
                    category: Category::PureDecision,
                    hot: false,
                    risk: Risk::Low,
                    no_budget: Some(" ".to_owned()),
                    members: Vec::new(),
                },
                {
                    let mut store = unit("G01.store", false, None, &["operation:insert"]);
                    store.category = Category::PureDecision;
                    store
                },
                unit("G01.same", false, None, &["demo_lib::shared"]),
                unit("G01.same", false, None, &["demo_lib::shared", "not_a_path"]),
            ],
        ),
    ];
    assert_eq!(
        coverage::check_inventory(&groups, &rules()),
        vec![
            "units/G15.toml is not a group file G01 … G14".to_owned(),
            "units/G15.toml has no title".to_owned(),
            "units/G15.toml names no unit".to_owned(),
            "unit G99.copy is in units/G01.toml but its id does not start with G01.".to_owned(),
            "unit G99.copy has no name".to_owned(),
            "unit G99.copy states an empty no_budget reason".to_owned(),
            "unit G99.copy has no member".to_owned(),
            "unit G01.store holds an operation but is not in the store-operation category"
                .to_owned(),
            "unit G01.same is stated twice".to_owned(),
            "member demo_lib::shared is in both unit G01.same and unit G01.same".to_owned(),
            "unit G01.same: member not_a_path is not an item path, an operation or a module glob"
                .to_owned(),
        ]
    );
}

/// `coverage.inventory`: the group range and the operation prefix are the
/// suite's values, not the crate's.
#[test]
fn inventory_uses_the_suite_group_range_and_operation_prefix() {
    let rules = InventoryRules {
        groups: GroupRange { first: 2, last: 3 },
        operation_prefix: "op:",
    };
    let mut store = unit("G01.store", false, None, &["op:insert"]);
    store.category = Category::PureDecision;
    let groups = vec![group("G01", "Out of range", vec![store])];
    assert_eq!(
        coverage::check_inventory(&groups, &rules),
        vec![
            "units/G01.toml is not a group file G02 … G03".to_owned(),
            "unit G01.store holds an operation but is not in the store-operation category"
                .to_owned(),
        ]
    );
}

/// `coverage.schema`: claims carry their file and scenario; a claim with no
/// judgment and one with an empty gap are findings, in claim order.
#[test]
fn claims_locate_each_claim_and_claim_text_reports_blank_fields() {
    let mut no_judges = claim(
        "demo_lib::a",
        Grade::Partial,
        OracleKind::Independent,
        Vec::new(),
    );
    no_judges.judges = " ".to_owned();
    let mut no_oracle = claim(
        "demo_lib::b",
        Grade::Partial,
        OracleKind::Independent,
        Vec::new(),
    );
    no_oracle.oracle = String::new();
    let mut empty_gap = claim(
        "demo_lib::c",
        Grade::Partial,
        OracleKind::Independent,
        Vec::new(),
    );
    empty_gap.gaps = vec![" ".to_owned()];
    let mut external_no_judges = claim(
        "demo_lib::e",
        Grade::Partial,
        OracleKind::Independent,
        Vec::new(),
    );
    external_no_judges.judges = String::new();
    let map = Map {
        tiers: vec![tier(
            "t01",
            "crates/demo/coverage/scenarios/t01.toml",
            vec![scenario(
                "first",
                vec![
                    no_judges,
                    no_oracle,
                    empty_gap,
                    claim(
                        "demo_lib::d",
                        Grade::Partial,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                ],
            )],
        )],
        external: vec![external(
            "crates/demo/coverage/scenarios/other.toml",
            vec![("rule-a", vec![external_no_judges])],
        )],
        ..Map::default()
    };
    let located: Vec<(&str, &str, &str)> = coverage::claims(&map)
        .iter()
        .map(|located| (located.file, located.name, located.claim.unit.as_str()))
        .collect();
    assert_eq!(
        located,
        vec![
            (
                "crates/demo/coverage/scenarios/t01.toml",
                "first",
                "demo_lib::a"
            ),
            (
                "crates/demo/coverage/scenarios/t01.toml",
                "first",
                "demo_lib::b"
            ),
            (
                "crates/demo/coverage/scenarios/t01.toml",
                "first",
                "demo_lib::c"
            ),
            (
                "crates/demo/coverage/scenarios/t01.toml",
                "first",
                "demo_lib::d"
            ),
            (
                "crates/demo/coverage/scenarios/other.toml",
                "rule-a",
                "demo_lib::e"
            ),
        ]
    );
    assert_eq!(
        coverage::claim_text(&map),
        vec![
            "crates/demo/coverage/scenarios/t01.toml: scenario first's claim on demo_lib::a states no judgment or no oracle".to_owned(),
            "crates/demo/coverage/scenarios/t01.toml: scenario first's claim on demo_lib::b states no judgment or no oracle".to_owned(),
            "crates/demo/coverage/scenarios/t01.toml: scenario first's claim on demo_lib::c states an empty gap".to_owned(),
            "crates/demo/coverage/scenarios/other.toml: scenario rule-a's claim on demo_lib::e states no judgment or no oracle".to_owned(),
        ]
    );
}

/// `coverage.scenarios`: a missing listing, an unregistered one, a duplicate,
/// a claimless scenario and a misused `claims = []`, then a stray file.
#[test]
fn scenarios_reports_registration_listing_and_claim_shape_defects() {
    let file = "crates/demo/coverage/scenarios/t01.toml";
    let mut empty_shape = scenario(
        "empty_shape",
        vec![claim(
            "demo_lib::a",
            Grade::Partial,
            OracleKind::Independent,
            Vec::new(),
        )],
    );
    empty_shape.claims = Some(Vec::new());
    let mut listed_shape = scenario("listed_shape", Vec::new());
    listed_shape.claims = Some(vec![toml::Value::String("a claim".to_owned())]);
    let map = Map {
        tiers: vec![tier(
            "t01",
            file,
            vec![
                scenario("listed_only", Vec::new()),
                scenario("listed_only", Vec::new()),
                scenario("silent", Vec::new()),
                empty_shape,
                listed_shape,
            ],
        )],
        strays: vec!["crates/demo/coverage/scenarios/stray.toml".to_owned()],
        ..Map::default()
    };
    let registered = vec![Registered {
        tier: "t01".to_owned(),
        scenarios: vec![
            "missing".to_owned(),
            "silent".to_owned(),
            "empty_shape".to_owned(),
            "listed_shape".to_owned(),
        ],
        known: Vec::new(),
    }];
    assert_eq!(
        coverage::scenarios(&registered, &map),
        vec![
            format!("{file}: registered scenario t01/missing is not listed"),
            format!("{file}: scenario listed_only is not registered in tier t01"),
            format!(
                "{file}: scenario listed_only states no claim; one that claims no unit says claims = []"
            ),
            format!("{file}: scenario listed_only is not registered in tier t01"),
            format!("{file}: scenario listed_only is listed twice"),
            format!(
                "{file}: scenario listed_only states no claim; one that claims no unit says claims = []"
            ),
            format!(
                "{file}: scenario silent states no claim; one that claims no unit says claims = []"
            ),
            format!("{file}: scenario empty_shape says claims = [] and also states claims"),
            format!(
                "{file}: scenario listed_shape lists claims in claims = [...]; each claim is a [[scenario.claim]] table"
            ),
            "crates/demo/coverage/scenarios/stray.toml: no registered tier has this name"
                .to_owned(),
        ]
    );
}

/// `coverage.unknown_unit`: an item the scan does not find, a re-export, an
/// item in no unit, an unregistered hint path, and a budget naming no unit.
#[test]
fn unknown_units_reports_unknown_paths_aliases_hints_and_budgets() {
    let groups = vec![group(
        "G01",
        "One",
        vec![unit("G01.a", false, None, &["demo_lib::a"])],
    )];
    let members = Members::new(&groups);
    let scan = scan(
        vec![
            item(
                "demo_lib::a",
                "crates/demo-lib/src/lib.rs",
                ItemKind::Function,
            ),
            item(
                "demo_lib::loose",
                "crates/demo-lib/src/lib.rs",
                ItemKind::Function,
            ),
            item(
                "demo_lib::b",
                "crates/demo-lib/src/lib.rs",
                ItemKind::Function,
            ),
        ],
        vec![Alias {
            path: "demo_lib::Alias".to_owned(),
            target: "demo_lib::a".to_owned(),
        }],
    );
    let hints = vec![PathHint {
        prefix: "demo_lib::seam::",
        text: "a path in the demo seam; name the item where the demo defines it",
    }];
    let map = Map {
        tiers: vec![tier(
            "t01",
            "crates/demo/coverage/scenarios/t01.toml",
            vec![scenario(
                "s",
                vec![
                    claim(
                        "demo_lib::a",
                        Grade::Partial,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::loose",
                        Grade::Partial,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::missing",
                        Grade::Partial,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::Alias",
                        Grade::Partial,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::seam::Thing",
                        Grade::Partial,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                ],
            )],
        )],
        budgets: vec![
            (
                "t01".to_owned(),
                budget("bytes", "the demo subject", &["demo_lib::missing"]),
            ),
            ("t01".to_owned(), budget("rows", "by id", &["G01.a"])),
            (
                "t01".to_owned(),
                budget("count", "by member", &["demo_lib::a"]),
            ),
        ],
        ..Map::default()
    };
    let file = "crates/demo/coverage/scenarios/t01.toml";
    assert_eq!(
        coverage::unknown_units(&map, &scan, &members, &hints),
        vec![
            format!("{file}: scenario s claims demo_lib::loose is in no unit"),
            format!("{file}: scenario s claims demo_lib::missing names nothing in the source"),
            format!(
                "{file}: scenario s claims demo_lib::Alias is a re-export; name the item where it is defined, demo_lib::a"
            ),
            format!(
                "{file}: scenario s claims demo_lib::seam::Thing, a path in the demo seam; name the item where the demo defines it"
            ),
            "budgets/t01.toml: bytes of the demo subject limits demo_lib::missing names nothing in the source".to_owned(),
        ]
    );
}

/// `coverage.oracle`: a good or hot claim on a fake or unpinned shared oracle
/// is a finding; a partial claim on the same oracle is not.
#[test]
fn oracles_caps_good_claims_on_fake_or_unpinned_shared_oracles() {
    let map = Map {
        tiers: vec![tier(
            "t01",
            "crates/demo/coverage/scenarios/t01.toml",
            vec![scenario(
                "s",
                vec![
                    claim("demo_lib::a", Grade::Good, OracleKind::FakeOnly, Vec::new()),
                    claim(
                        "demo_lib::b",
                        Grade::Good,
                        OracleKind::UnpinnedShared,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::c",
                        Grade::Good,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::d",
                        Grade::Partial,
                        OracleKind::FakeOnly,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::e",
                        Grade::Smoke,
                        OracleKind::PinnedShared,
                        Vec::new(),
                    ),
                ],
            )],
        )],
        external: vec![external(
            "crates/demo/coverage/scenarios/other.toml",
            vec![(
                "rule-a",
                vec![claim(
                    "demo_lib::f",
                    Grade::Good,
                    OracleKind::FakeOnly,
                    Vec::new(),
                )],
            )],
        )],
        ..Map::default()
    };
    let file = "crates/demo/coverage/scenarios/t01.toml";
    assert_eq!(
        coverage::oracles(&map),
        vec![
            format!(
                "{file}: scenario s grades demo_lib::a good on a fake-only oracle, which caps it at partial"
            ),
            format!(
                "{file}: scenario s grades demo_lib::b good on an unpinned shared oracle, which caps it at partial"
            ),
            "crates/demo/coverage/scenarios/other.toml: scenario rule-a grades demo_lib::f good on a fake-only oracle, which caps it at partial".to_owned(),
        ]
    );
}

/// `coverage.budget`: a hot unit needs a budget or a reason, and a budgeted
/// unit must not still state a reason.
#[test]
fn hot_budgets_requires_a_budget_or_a_reason_and_never_both() {
    let groups = vec![group(
        "G01",
        "One",
        vec![
            unit("G01.unbudgeted", true, None, &["demo_lib::unbudgeted"]),
            unit(
                "G01.reasoned",
                true,
                Some("the venue serves it outside the harness"),
                &["demo_lib::reasoned"],
            ),
            unit(
                "G01.both",
                false,
                Some("the reason is stale"),
                &["demo_lib::both"],
            ),
            unit("G01.by_id", true, None, &["demo_lib::by_id"]),
            unit("G01.by_member", true, None, &["demo_lib::by_member"]),
        ],
    )];
    let map = Map {
        groups,
        budgets: vec![
            (
                "t01".to_owned(),
                budget("bytes", "an unknown unit", &["demo_lib::missing"]),
            ),
            ("t01".to_owned(), budget("rows", "by id", &["G01.by_id"])),
            (
                "t01".to_owned(),
                budget("rows", "by member", &["demo_lib::by_member"]),
            ),
            (
                "t01".to_owned(),
                budget("rows", "with a stale reason", &["G01.both"]),
            ),
        ],
        ..Map::default()
    };
    let members = Members::new(&map.groups);
    assert_eq!(
        coverage::hot_budgets(&map, &members),
        vec![
            "hot unit G01.unbudgeted has no budget naming it and no no_budget reason".to_owned(),
            "unit G01.both states a no_budget reason, but a budget names it".to_owned(),
        ]
    );
}

/// `coverage.known`: a citation is a positive issue number in a register; a
/// register entry is cited by its own tier's claims.
#[test]
fn known_checks_citation_text_register_membership_and_unused_entries() {
    let file = "crates/demo/coverage/scenarios/t01.toml";
    let map = Map {
        tiers: vec![tier(
            "t01",
            file,
            vec![scenario(
                "s",
                vec![
                    claim(
                        "demo_lib::a",
                        Grade::Partial,
                        OracleKind::Independent,
                        vec![toml::Value::Integer(1)],
                    ),
                    claim(
                        "demo_lib::b",
                        Grade::Partial,
                        OracleKind::Independent,
                        vec![toml::Value::Integer(2)],
                    ),
                    claim(
                        "demo_lib::c",
                        Grade::Partial,
                        OracleKind::Independent,
                        vec![toml::Value::String("plan #10".to_owned())],
                    ),
                ],
            )],
        )],
        external: vec![external(
            "crates/demo/coverage/scenarios/other.toml",
            vec![(
                "rule-a",
                vec![claim(
                    "demo_lib::d",
                    Grade::Partial,
                    OracleKind::Independent,
                    vec![toml::Value::Integer(3)],
                )],
            )],
        )],
        ..Map::default()
    };
    let registered = vec![
        Registered {
            tier: "t01".to_owned(),
            scenarios: vec!["s".to_owned()],
            known: vec![(1, "records.oracle".to_owned(), "a subject".to_owned())],
        },
        Registered {
            tier: "t02".to_owned(),
            scenarios: Vec::new(),
            known: vec![(3, "other.rule".to_owned(), "another subject".to_owned())],
        },
    ];
    assert_eq!(
        coverage::known(&registered, &map),
        vec![
            format!(
                "{file}: scenario s cites #2 for demo_lib::b, which no tier's known-defect register holds"
            ),
            format!(
                r#"{file}: scenario s cites "plan #10" for demo_lib::c, which is not an issue number"#
            ),
            "tier t02: known defect #3 (other.rule, another subject) is cited by no claim, so it names no claimed unit".to_owned(),
        ]
    );
}

/// `coverage.*` grades: a unit takes its highest claim, from tier and external
/// claims alike, and a claim on nothing names no unit.
#[test]
fn grades_take_the_highest_claim_including_external_claims() {
    let groups = vec![group(
        "G01",
        "One",
        vec![
            unit("G01.a", false, None, &["demo_lib::a"]),
            unit("G01.b", false, None, &["demo_lib::b"]),
            unit("G01.glob", false, None, &["demo_lib::covered::*"]),
        ],
    )];
    let members = Members::new(&groups);
    let map = Map {
        tiers: vec![tier(
            "t01",
            "crates/demo/coverage/scenarios/t01.toml",
            vec![scenario(
                "s",
                vec![
                    claim(
                        "demo_lib::a",
                        Grade::Smoke,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::a",
                        Grade::Good,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::b",
                        Grade::Partial,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::covered::item",
                        Grade::Smoke,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::missing",
                        Grade::Good,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                ],
            )],
        )],
        external: vec![external(
            "crates/demo/coverage/scenarios/other.toml",
            vec![(
                "rule-a",
                vec![
                    claim(
                        "demo_lib::a",
                        Grade::Partial,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "demo_lib::b",
                        Grade::Good,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                ],
            )],
        )],
        ..Map::default()
    };
    let grades = coverage::grades(&map, &members);
    assert_eq!(grades.len(), 3);
    assert_eq!(grades["G01.a"], Grade::Good);
    assert_eq!(grades["G01.b"], Grade::Good);
    assert_eq!(grades["G01.glob"], Grade::Smoke);
}

/// Every generic check runs on one small non-empty map, and the counts the
/// suite turns into exercise minimums see something to judge.
#[test]
fn a_healthy_map_exercises_every_check_and_every_minimum_count() {
    let mut store = unit(
        "G01.store",
        false,
        None,
        &["operation:insert", "demo_lib::hot"],
    );
    store.category = Category::StoreOperation;
    let groups = vec![group(
        "G01",
        "One",
        vec![unit("G01.a", true, None, &["demo_lib::a"]), store],
    )];
    let scan = scan(
        vec![
            item(
                "demo_lib::a",
                "crates/demo-lib/src/lib.rs",
                ItemKind::Function,
            ),
            item(
                "demo_lib::hot",
                "crates/demo-lib/src/lib.rs",
                ItemKind::Function,
            ),
            item(
                "operation:insert",
                "crates/demo-lib/src/store.rs",
                ItemKind::Declared,
            ),
        ],
        Vec::new(),
    );
    let map = Map {
        groups,
        tiers: vec![tier(
            "t01",
            "crates/demo/coverage/scenarios/t01.toml",
            vec![scenario(
                "s",
                vec![
                    claim(
                        "demo_lib::a",
                        Grade::Good,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                    claim(
                        "operation:insert",
                        Grade::Good,
                        OracleKind::Independent,
                        Vec::new(),
                    ),
                ],
            )],
        )],
        external: vec![external(
            "crates/demo/coverage/scenarios/other.toml",
            vec![(
                "rule-a",
                vec![claim(
                    "demo_lib::a",
                    Grade::Partial,
                    OracleKind::Independent,
                    Vec::new(),
                )],
            )],
        )],
        budgets: vec![(
            "t01".to_owned(),
            budget("rows", "the hot unit", &["demo_lib::a"]),
        )],
        ..Map::default()
    };
    let members = Members::new(&map.groups);
    let registered = vec![Registered {
        tier: "t01".to_owned(),
        scenarios: vec!["s".to_owned()],
        known: Vec::new(),
    }];
    assert!(coverage::check_inventory(&map.groups, &rules()).is_empty());
    assert!(coverage::unmapped(&scan, &members).is_empty());
    assert!(coverage::stale(&scan, &map.groups, &members).is_empty());
    assert!(coverage::scenarios(&registered, &map).is_empty());
    assert!(coverage::claim_text(&map).is_empty());
    assert!(coverage::unknown_units(&map, &scan, &members, &[]).is_empty());
    assert!(coverage::oracles(&map).is_empty());
    assert!(coverage::hot_budgets(&map, &members).is_empty());
    assert!(coverage::known(&registered, &map).is_empty());
    assert_eq!(coverage::grades(&map, &members).len(), 2);

    let must_map = scan.items.iter().filter(|item| item.must_map()).count();
    let claims = coverage::claims(&map).len();
    let hot = coverage::units(&map.groups).filter(|unit| unit.hot).count();
    assert!(must_map >= 1);
    assert!(!map.groups.is_empty());
    assert!(hot >= 1);
    assert!(claims >= 1);
    assert!(!registered.is_empty());
    assert!(!map.budgets.is_empty());
    assert!(!map.external.is_empty());

    let mut findings = exi_test::findings::Findings::default();
    findings.minimum("functions scanned in demo-lib", must_map as u64, 1);
    findings.minimum("unit groups read", map.groups.len() as u64, 1);
    findings.minimum("hot units read", hot as u64, 1);
    findings.minimum("claims read", claims as u64, 1);
    assert!(!findings.failed());
    findings.minimum("unit groups read", 1, 14);
    let finding = findings.found().last().expect("the minimum reports");
    assert_eq!(finding.rule, "exercise");
    assert_eq!(finding.subject, "unit groups read");
    assert_eq!(finding.text, "saw 1, at least 14 are needed to judge it");
}
