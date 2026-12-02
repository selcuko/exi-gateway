//! The generic coverage-map checks.
//!
//! Each function returns the finding texts of one judgment. A suite supplies
//! its facts — its inventory rules, path hints, registry and map — and judges
//! the returned texts under its own rule name; no function here names a rule,
//! a suite, a group count or an operation prefix. The group range, operation
//! prefix and refused path prefixes are [`InventoryRules`] and [`PathHint`]
//! values.
//!
//! The reader's unreadable input stays on [`Map::problems`], and [`claim_text`]
//! judges the claims' own text; the suite judges both together as its schema
//! rule. A path the suite refuses is a [`PathHint`], and another suite's claims
//! enter as [`super::ExternalClaims`]; the suite owns the seam and cross-suite
//! checks. [`minimums`] is the one non-vacuity check: it counts the scan,
//! groups, units, claims and registry and records a failed
//! [`crate::findings::Findings::minimum`] for a set too small to judge the map.

use super::{
    specificity, units, Category, Grade, Group, GroupRange, InventoryRules, LocatedClaim, Map,
    Members, OracleKind, PathHint, Registered, TierClaims,
};
use crate::findings::Findings;
use crate::known::issue_of;
use crate::source::Scan;
use std::collections::{BTreeMap, BTreeSet};

/// The expected path of a tier's claims file.
///
/// The reader states it for every registered tier, present or absent, so a map
/// the reader built has no fallback. A map built by hand states it too.
fn tier_file(tier: &TierClaims) -> &str {
    tier.path.as_deref().unwrap_or_default()
}

/// The inventory's own rules: a group file in the suite's range with a title,
/// unit ids unique and prefixed by their group, each unit with a name and at
/// least one member, each member an item path, an operation or a module glob
/// named by no other member, a unit holding an operation in the store-operation
/// category, and a `no_budget` reason that says something.
pub fn check_inventory(groups: &[Group], rules: &InventoryRules<'_>) -> Vec<String> {
    let mut found = Vec::new();
    let mut ids = BTreeSet::new();
    let mut owners: BTreeMap<&str, &str> = BTreeMap::new();
    let range = rules.groups.first..=rules.groups.last;
    let span = format!("G{:02} … G{:02}", rules.groups.first, rules.groups.last);
    for group in groups {
        let code_ok = group.code.len() == 3
            && group.code.starts_with('G')
            && group.code[1..]
                .parse::<u8>()
                .is_ok_and(|n| range.contains(&n));
        if !code_ok {
            found.push(format!(
                "units/{}.toml is not a group file {span}",
                group.code
            ));
        }
        if group.title.trim().is_empty() {
            found.push(format!("units/{}.toml has no title", group.code));
        }
        if group.units.is_empty() {
            found.push(format!("units/{}.toml names no unit", group.code));
        }
        for unit in &group.units {
            if !unit.id.starts_with(&format!("{}.", group.code)) {
                found.push(format!(
                    "unit {} is in units/{}.toml but its id does not start with {}.",
                    unit.id, group.code, group.code
                ));
            }
            if !ids.insert(unit.id.as_str()) {
                found.push(format!("unit {} is stated twice", unit.id));
            }
            if unit.name.trim().is_empty() {
                found.push(format!("unit {} has no name", unit.id));
            }
            if unit
                .no_budget
                .as_ref()
                .is_some_and(|reason| reason.trim().is_empty())
            {
                found.push(format!("unit {} states an empty no_budget reason", unit.id));
            }
            if unit.members.is_empty() {
                found.push(format!("unit {} has no member", unit.id));
            }
            if unit.category != Category::StoreOperation
                && unit
                    .members
                    .iter()
                    .any(|member| member.starts_with(rules.operation_prefix))
            {
                found.push(format!(
                    "unit {} holds an operation but is not in the store-operation category",
                    unit.id
                ));
            }
            for member in &unit.members {
                if !member_shape(member, rules.operation_prefix) {
                    found.push(format!(
                        "unit {}: member {member} is not an item path, an operation or a module glob",
                        unit.id
                    ));
                }
                if let Some(other) = owners.insert(member.as_str(), unit.id.as_str()) {
                    found.push(format!(
                        "member {member} is in both unit {other} and unit {}",
                        unit.id
                    ));
                }
            }
        }
    }
    found
}

fn member_shape(member: &str, operation_prefix: &str) -> bool {
    if let Some(name) = member.strip_prefix(operation_prefix) {
        return !name.is_empty() && !name.contains(char::is_whitespace);
    }
    let path = member.strip_suffix("::*").unwrap_or(member);
    let segments: Vec<&str> = path.split("::").collect();
    segments.len() >= 2
        && segments.iter().all(|segment| {
            !segment.is_empty()
                && segment
                    .chars()
                    .all(|character| character.is_alphanumeric() || character == '_')
        })
}

/// Check 1: every function and operation the scan found that no member names.
pub fn unmapped(scan: &Scan, members: &Members<'_>) -> Vec<String> {
    scan.items
        .iter()
        .filter(|item| item.must_map() && members.unit_of(&item.path).is_none())
        .map(|item| format!("{}: {} is in no unit", item.file, item.path))
        .collect()
}

/// Check 1: every member that names nothing the scan found, or a glob that
/// every item it names leaves for a more specific member.
pub fn stale(scan: &Scan, groups: &[Group], members: &Members<'_>) -> Vec<String> {
    let paths = scan.paths();
    let mut won: BTreeSet<&str> = BTreeSet::new();
    for path in &paths {
        if let Some(member) = members.winning_member(path) {
            won.insert(member);
        }
    }
    let mut found = Vec::new();
    for unit in units(groups) {
        for member in &unit.members {
            if !won.contains(member.as_str()) {
                let named = paths.iter().any(|path| specificity(member, path).is_some());
                found.push(if named {
                    format!(
                        "unit {}: member {member} names only items more specific members name",
                        unit.id
                    )
                } else {
                    format!(
                        "unit {}: member {member} names nothing in the source",
                        unit.id
                    )
                });
            }
        }
    }
    found
}

/// Check 2: a registered scenario missing from its tier's file, a listed
/// scenario the tier does not register, a scenario listed twice, a scenario
/// that states no claim and does not say it claims none, and a claims file
/// whose tier is not registered.
pub fn scenarios(registered: &[Registered], map: &Map) -> Vec<String> {
    let mut found = Vec::new();
    for tier in registered {
        let claims = map.tiers.iter().find(|claims| claims.tier == tier.tier);
        let listed: Vec<&super::ScenarioClaims> = claims
            .map(|claims| claims.scenarios.iter().collect())
            .unwrap_or_default();
        let file = claims.map(tier_file).unwrap_or_default();
        for name in &tier.scenarios {
            if !listed.iter().any(|scenario| &scenario.name == name) {
                found.push(format!(
                    "{file}: registered scenario {}/{name} is not listed",
                    tier.tier
                ));
            }
        }
        let mut seen = BTreeSet::new();
        for scenario in &listed {
            if !tier.scenarios.contains(&scenario.name) {
                found.push(format!(
                    "{file}: scenario {} is not registered in tier {}",
                    scenario.name, tier.tier
                ));
            }
            if !seen.insert(scenario.name.as_str()) {
                found.push(format!(
                    "{file}: scenario {} is listed twice",
                    scenario.name
                ));
            }
            match (&scenario.claims, scenario.claim.is_empty()) {
                (None, true) => found.push(format!(
                    "{file}: scenario {} states no claim; one that claims no unit says claims = []",
                    scenario.name
                )),
                (Some(values), _) if !values.is_empty() => found.push(format!(
                    "{file}: scenario {} lists claims in claims = [...]; each claim is a [[scenario.claim]] table",
                    scenario.name
                )),
                (Some(_), false) => found.push(format!(
                    "{file}: scenario {} says claims = [] and also states claims",
                    scenario.name
                )),
                _ => {}
            }
        }
    }
    for stray in &map.strays {
        found.push(format!("{stray}: no registered tier has this name"));
    }
    found
}

/// Every claim with where it is stated: the file and the scenario or rule.
/// Tier claims come first, then external claims, each in file order.
pub fn claims(map: &Map) -> Vec<LocatedClaim<'_>> {
    let mut all = Vec::new();
    for tier in &map.tiers {
        let file = tier_file(tier);
        for scenario in &tier.scenarios {
            for claim in &scenario.claim {
                all.push(LocatedClaim {
                    file,
                    name: &scenario.name,
                    claim,
                });
            }
        }
    }
    for external in &map.external {
        for entry in &external.entries {
            for claim in &entry.claim {
                all.push(LocatedClaim {
                    file: &external.file,
                    name: &entry.name,
                    claim,
                });
            }
        }
    }
    all
}

/// A claim that does not state what it judges or its oracle, or states an
/// empty gap.
pub fn claim_text(map: &Map) -> Vec<String> {
    let mut found = Vec::new();
    for located in claims(map) {
        let (file, scenario, claim) = (located.file, located.name, located.claim);
        if claim.judges.trim().is_empty() || claim.oracle.trim().is_empty() {
            found.push(format!(
                "{file}: scenario {scenario}'s claim on {} states no judgment or no oracle",
                claim.unit
            ));
        }
        if claim.gaps.iter().any(|gap| gap.trim().is_empty()) {
            found.push(format!(
                "{file}: scenario {scenario}'s claim on {} states an empty gap",
                claim.unit
            ));
        }
    }
    found
}

/// Why a claim's or budget's unit path names no unit, if it does not.
fn unresolved(
    path: &str,
    scan: &Scan,
    members: &Members<'_>,
    hints: &[PathHint],
) -> Option<String> {
    if let Some(hint) = hints.iter().find(|hint| path.starts_with(hint.prefix)) {
        return Some(format!("{path}, {}", hint.text));
    }
    if scan.aliases.iter().any(|alias| alias.path == path) {
        return Some(format!(
            "{path} is a re-export; name the item where it is defined, {}",
            scan.resolve_alias(path)
        ));
    }
    if !scan.items.iter().any(|item| item.path == path) {
        return Some(format!("{path} names nothing in the source"));
    }
    members
        .unit_of(path)
        .is_none()
        .then(|| format!("{path} is in no unit"))
}

/// Check 3: a claim, or a budget's units list, that names no unit.
pub fn unknown_units(
    map: &Map,
    scan: &Scan,
    members: &Members<'_>,
    hints: &[PathHint],
) -> Vec<String> {
    let mut found = Vec::new();
    for located in claims(map) {
        let (file, scenario) = (located.file, located.name);
        if let Some(why) = unresolved(&located.claim.unit, scan, members, hints) {
            found.push(format!("{file}: scenario {scenario} claims {why}"));
        }
    }
    for (tier, budget) in &map.budgets {
        for unit in &budget.units {
            if members.unit_by_id(unit).is_some() {
                continue;
            }
            if let Some(why) = unresolved(unit, scan, members, hints) {
                found.push(format!(
                    "budgets/{tier}.toml: {} of {} limits {why}",
                    budget.measure, budget.subject
                ));
            }
        }
    }
    found
}

/// Check 4: a claim graded above partial whose oracle is a fake or shared
/// code no table pins.
pub fn oracles(map: &Map) -> Vec<String> {
    claims(map)
        .into_iter()
        .filter(|located| {
            let claim = located.claim;
            claim.grade > Grade::Partial
                && matches!(
                    claim.oracle_kind,
                    OracleKind::FakeOnly | OracleKind::UnpinnedShared
                )
        })
        .map(|located| {
            let claim = located.claim;
            format!(
                "{}: scenario {} grades {} good on {} oracle, which caps it at partial",
                located.file,
                located.name,
                claim.unit,
                match claim.oracle_kind {
                    OracleKind::FakeOnly => "a fake-only",
                    _ => "an unpinned shared",
                }
            )
        })
        .collect()
}

/// Check 5: a hot unit that no budget names and that states no reason, and
/// a unit that a budget names but that still states a reason for having
/// none.
pub fn hot_budgets(map: &Map, members: &Members<'_>) -> Vec<String> {
    let budgeted: BTreeSet<&str> = map
        .budgets
        .iter()
        .flat_map(|(_, budget)| budget.units.iter())
        .filter_map(|unit| members.budgeted(unit).map(|unit| unit.id.as_str()))
        .collect();
    let mut found = Vec::new();
    for unit in units(&map.groups) {
        let named = budgeted.contains(unit.id.as_str());
        if unit.hot && !named && unit.no_budget.is_none() {
            found.push(format!(
                "hot unit {} has no budget naming it and no no_budget reason",
                unit.id
            ));
        }
        if named && unit.no_budget.is_some() {
            found.push(format!(
                "unit {} states a no_budget reason, but a budget names it",
                unit.id
            ));
        }
    }
    found
}

/// Check 8: a claim's known defect that is not an issue number or that no
/// tier's known-defect register holds, and a tier's known-defect entry whose
/// issue no claim of that tier names.
pub fn known(registered: &[Registered], map: &Map) -> Vec<String> {
    let held: BTreeSet<u32> = registered
        .iter()
        .flat_map(|tier| tier.known.iter())
        .map(|(issue, _, _)| *issue)
        .collect();
    let mut found = Vec::new();
    for located in claims(map) {
        let (file, scenario, claim) = (located.file, located.name, located.claim);
        for value in &claim.known {
            match issue_of(value) {
                Some(issue) if held.contains(&issue) => {}
                Some(issue) => found.push(format!(
                    "{file}: scenario {scenario} cites #{issue} for {}, which no tier's known-defect register holds",
                    claim.unit
                )),
                None => found.push(format!(
                    "{file}: scenario {scenario} cites {value} for {}, which is not an issue number",
                    claim.unit
                )),
            }
        }
    }
    for tier in registered {
        let cited: BTreeSet<u32> = map
            .tiers
            .iter()
            .filter(|claims| claims.tier == tier.tier)
            .flat_map(|claims| claims.scenarios.iter())
            .flat_map(|scenario| scenario.claim.iter())
            .flat_map(|claim| claim.known.iter())
            .filter_map(issue_of)
            .collect();
        for (issue, rule, subject) in &tier.known {
            if !cited.contains(issue) {
                found.push(format!(
                    "tier {}: known defect #{issue} ({rule}, {subject}) is cited by no claim, so it names no claimed unit",
                    tier.tier
                ));
            }
        }
    }
    found
}

/// Every exercise minimum: each declared crate yielded a scanned item, the
/// declared group range is present, and the map holds a unit, a hot unit, a
/// claim and a registered tier.
///
/// A map below a minimum is an `exercise` finding in `findings`, not a pass.
/// The texts are stable: a failed minimum is what a smaller map reports, and
/// the checker and the suite's guard test read the same function.
pub fn minimums(
    findings: &mut Findings,
    scan: &Scan,
    map: &Map,
    registered: &[Registered],
    rules: &InventoryRules<'_>,
    crates: &[&str],
) {
    for name in crates {
        let prefix = format!("{}::", name.replace('-', "_"));
        let functions = scan
            .items
            .iter()
            .filter(|item| item.must_map() && item.path.starts_with(&prefix))
            .count();
        findings.minimum(&format!("functions scanned in {name}"), functions as u64, 1);
    }
    let groups = group_count(rules.groups);
    findings.minimum("unit groups read", map.groups.len() as u64, groups as u64);
    findings.minimum("units read", units(&map.groups).count() as u64, 1);
    findings.minimum(
        "hot units read",
        units(&map.groups).filter(|unit| unit.hot).count() as u64,
        1,
    );
    findings.minimum("claims read", claims(map).len() as u64, 1);
    findings.minimum("tiers registered", registered.len() as u64, 1);
}

/// How many group files a range states.
fn group_count(range: GroupRange) -> u16 {
    u16::from(range.last) - u16::from(range.first) + 1
}
