//! Reading a suite's coverage map from its data files.
//!
//! The map's directories are suite data; a suite states them as [`Roots`]. A
//! group file under `units/` states a group and its units, a scenario file
//! under `scenarios/` states a tier's claims, and `budgets/` holds the tier
//! budget files; a map with no `budgets/` directory has no budgets. The reader
//! records every file it cannot read in
//! [`Map::problems`] and keeps going, so one schema defect reports as a
//! finding instead of hiding the rest of the map. Another suite's claims
//! files are read by the suite that owns their schema; `read` only excludes
//! them from the stray list.

use super::model::{Group, Map, ScenarioClaims, TierClaims, Unit};
use crate::budget;
use crate::source::{relative, stem};
use serde::Deserialize;
use std::path::{Path, PathBuf};

/// The two directories and the registry a map read needs.
#[derive(Debug, Clone, Copy)]
pub struct Roots<'a> {
    pub repo: &'a Path,
    pub coverage: &'a Path,
    pub budgets: &'a Path,
    pub tiers: &'a [&'a str],
    /// Other suites' claims-file stems, which are not strays.
    pub external: &'a [&'a str],
}

/// Read a suite's map.
///
/// Every `units/*.toml` is parsed as a group, every registered tier's
/// `scenarios/<tier>.toml` as its claim file (absent is allowed), every other
/// claims file is a stray unless [`Roots::external`] names it, and every
/// `budgets/*.toml` is loaded as budgets.
pub fn read(roots: &Roots<'_>) -> Map {
    let mut map = Map::default();
    for path in toml_files(&roots.coverage.join("units"), &mut map.problems) {
        let code = stem(&path);
        match std::fs::read_to_string(&path) {
            Ok(text) => match parse_units(&code, &text) {
                Ok(group) => map.groups.push(group),
                Err(error) => map
                    .problems
                    .push(format!("{}: {error}", relative(roots.repo, &path))),
            },
            Err(error) => map
                .problems
                .push(format!("{}: {error}", relative(roots.repo, &path))),
        }
    }
    for tier in roots.tiers {
        let path = roots
            .coverage
            .join("scenarios")
            .join(format!("{tier}.toml"));
        let mut claims = TierClaims {
            tier: (*tier).to_owned(),
            path: Some(relative(roots.repo, &path)),
            scenarios: Vec::new(),
        };
        match std::fs::read_to_string(&path) {
            Ok(text) => match parse_scenarios(&text) {
                Ok(scenarios) => claims.scenarios = scenarios,
                Err(error) => map
                    .problems
                    .push(format!("{}: {error}", relative(roots.repo, &path))),
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => map
                .problems
                .push(format!("{}: {error}", relative(roots.repo, &path))),
        }
        map.tiers.push(claims);
    }
    for path in toml_files(&roots.coverage.join("scenarios"), &mut map.problems) {
        let name = stem(&path);
        if !roots.external.contains(&name.as_str()) && !roots.tiers.contains(&name.as_str()) {
            map.strays.push(relative(roots.repo, &path));
        }
    }
    if roots.budgets.exists() {
        for path in toml_files(roots.budgets, &mut map.problems) {
            match budget::load(&path) {
                Ok(found) => map
                    .budgets
                    .extend(found.into_iter().map(|budget| (stem(&path), budget))),
                Err(error) => map.problems.push(error),
            }
        }
    }
    map
}

/// The `.toml` files in a directory, sorted by path; a directory that cannot
/// be read is a problem.
fn toml_files(directory: &Path, problems: &mut Vec<String>) -> Vec<PathBuf> {
    match std::fs::read_dir(directory) {
        Ok(entries) => {
            let mut paths: Vec<PathBuf> = entries
                .filter_map(Result::ok)
                .map(|entry| entry.path())
                .filter(|path| {
                    path.extension()
                        .is_some_and(|extension| extension == "toml")
                })
                .collect();
            paths.sort();
            paths
        }
        Err(error) => {
            problems.push(format!("{}: {error}", directory.display()));
            Vec::new()
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UnitFile {
    title: String,
    #[serde(default)]
    unit: Vec<Unit>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScenarioFile {
    #[serde(default)]
    scenario: Vec<ScenarioClaims>,
}

/// One group file's units: the file's stem is the group's code.
pub fn parse_units(code: &str, text: &str) -> Result<Group, String> {
    let file: UnitFile = toml::from_str(text).map_err(|error| error.to_string())?;
    Ok(Group {
        code: code.to_owned(),
        title: file.title,
        units: file.unit,
    })
}

/// One tier's claims file.
pub fn parse_scenarios(text: &str) -> Result<Vec<ScenarioClaims>, String> {
    let file: ScenarioFile = toml::from_str(text).map_err(|error| error.to_string())?;
    Ok(file.scenario)
}
