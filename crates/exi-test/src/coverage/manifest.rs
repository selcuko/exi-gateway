//! The coverage map's one configuration source.
//!
//! A map states its scan configuration, inventory shape and registered tiers
//! in `map.toml`, beside the `units/`, `scenarios/`, `budgets/` and `known/`
//! data. The checker and a suite's guard test read this one file through
//! [`load`], so the scan configuration and inventory shape exist once. The
//! file states no rule, claim or budget content; those stay in the data files.
//!
//! The registration is a projection of a suite's compiled registry when that
//! suite has one; the suite's guard test is the cross-check. This module only
//! reads and validates what the manifest states.
//!
//! The scanned crates are found from the map's own location, through
//! [`crates_directory`], so the map judges the same crates wherever the
//! workspace keeps them.

use super::read::{read, Roots};
use super::{GroupRange, InventoryRules, Map, Registered};
use crate::known;
use serde::Deserialize;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// The scan configuration a manifest states.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanConfig {
    /// The Cargo package names the scan covers.
    pub crates: Vec<String>,
    /// Standard traits whose implementation methods the scan leaves out.
    pub left_out_traits: Vec<String>,
    /// Features a production build does not enable.
    pub off_features: Vec<String>,
    /// Modules the scan neither enters nor names.
    pub skipped_modules: Vec<String>,
}

/// The inventory shape a manifest states.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryShape {
    /// The first group file's number.
    pub first_group: u8,
    /// The last group file's number.
    pub last_group: u8,
    /// The member prefix that marks a store operation.
    pub operation_prefix: String,
}

/// One registered tier and the scenario names it registers.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TierRegistration {
    pub name: String,
    pub scenarios: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManifestFile {
    scan: ScanConfig,
    inventory: InventoryShape,
    #[serde(default)]
    tier: Vec<TierRegistration>,
}

/// A suite's coverage-map configuration and registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub scan: ScanConfig,
    pub inventory: InventoryShape,
    pub tiers: Vec<TierRegistration>,
}

impl Manifest {
    /// The inventory shape as the shared checks take it.
    pub fn rules(&self) -> InventoryRules<'_> {
        InventoryRules {
            groups: GroupRange {
                first: self.inventory.first_group,
                last: self.inventory.last_group,
            },
            operation_prefix: &self.inventory.operation_prefix,
        }
    }

    /// The declared crates, as the scan takes them.
    pub fn crates(&self) -> Vec<&str> {
        self.scan.crates.iter().map(String::as_str).collect()
    }

    /// Every declared crate's directory and manifest exist under
    /// `crates_directory`.
    ///
    /// A missing crate is a read error, not an empty scan: a map that covers a
    /// crate the repository no longer holds would otherwise judge vacuously.
    pub fn verify_crates(&self, crates_directory: &Path) -> Result<(), String> {
        for name in &self.scan.crates {
            let directory = crates_directory.join(name);
            if !directory.join("Cargo.toml").is_file() {
                return Err(format!("{}: no Cargo.toml", directory.display()));
            }
        }
        Ok(())
    }

    /// Read the map named by this manifest.
    ///
    /// Every registered tier's `scenarios/<tier>.toml` is read, `budgets/` is
    /// its budget set (a missing directory is none), and a missing `known/`
    /// file is an empty register. The map states no external claims.
    pub fn read(&self, repo: &Path, coverage: &Path) -> Map {
        let tiers = self.tier_names();
        let budgets = coverage.join("budgets");
        let roots = Roots {
            repo,
            coverage,
            budgets: &budgets,
            tiers: &tiers,
            external: &[],
        };
        read(&roots)
    }

    /// The registration the map states, with each tier's known-defect
    /// register loaded through the one loader.
    pub fn registered(&self, coverage: &Path) -> Result<Vec<Registered>, String> {
        let mut registered = self.registrations();
        for (tier, entry) in registered.iter_mut().zip(&self.tiers) {
            let path = coverage.join("known").join(format!("{}.toml", entry.name));
            tier.known = known::load(&path)?
                .into_iter()
                .map(|known| (known.issue, known.rule, known.subject))
                .collect();
        }
        Ok(registered)
    }

    /// The tier and scenario registration, with no known-defect entries.
    pub fn registrations(&self) -> Vec<Registered> {
        self.tiers
            .iter()
            .map(|tier| Registered {
                tier: tier.name.clone(),
                scenarios: tier.scenarios.clone(),
                known: Vec::new(),
            })
            .collect()
    }

    fn tier_names(&self) -> Vec<&str> {
        self.tiers.iter().map(|tier| tier.name.as_str()).collect()
    }
}

/// The directory that holds the crates a map scans.
///
/// A map is the `coverage/` directory of its suite's crate, and that crate
/// sits beside the crates it covers, so this is the map's grandparent.
pub fn crates_directory(coverage: &Path) -> Result<PathBuf, String> {
    coverage
        .parent()
        .and_then(Path::parent)
        .map(Path::to_owned)
        .ok_or_else(|| format!("{}: not a directory inside a crate", coverage.display()))
}

/// Load and validate one map's `map.toml`.
pub fn load(path: &Path) -> Result<Manifest, String> {
    let text =
        std::fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))?;
    parse(&text).map_err(|error| format!("{}: {error}", path.display()))
}

/// A manifest from a map's `map.toml` text.
pub fn parse(text: &str) -> Result<Manifest, String> {
    let file: ManifestFile = toml::from_str(text).map_err(|error| error.to_string())?;
    validate(&file)?;
    Ok(Manifest {
        scan: file.scan,
        inventory: file.inventory,
        tiers: file.tier,
    })
}

fn validate(file: &ManifestFile) -> Result<(), String> {
    let mut crates = BTreeSet::new();
    if file.scan.crates.is_empty() {
        return Err("the manifest names no crate".to_owned());
    }
    for name in &file.scan.crates {
        if name.trim().is_empty() {
            return Err("the manifest names an empty crate".to_owned());
        }
        if name.contains('/') || name.contains('\\') {
            return Err(format!("crate {name} is not a package name"));
        }
        if !crates.insert(name.as_str()) {
            return Err(format!("crate {name} is named twice"));
        }
    }
    for name in &file.scan.left_out_traits {
        if name.trim().is_empty() {
            return Err("the manifest names an empty left-out trait".to_owned());
        }
    }
    for name in &file.scan.off_features {
        if name.trim().is_empty() {
            return Err("the manifest names an empty off-feature".to_owned());
        }
    }
    for name in &file.scan.skipped_modules {
        if name.trim().is_empty() {
            return Err("the manifest names an empty skipped module".to_owned());
        }
    }
    if !(1..=99).contains(&file.inventory.first_group) {
        return Err(format!(
            "first_group {} is not between 1 and 99",
            file.inventory.first_group
        ));
    }
    if !(1..=99).contains(&file.inventory.last_group) {
        return Err(format!(
            "last_group {} is not between 1 and 99",
            file.inventory.last_group
        ));
    }
    if file.inventory.first_group > file.inventory.last_group {
        return Err(format!(
            "first_group {} comes after last_group {}",
            file.inventory.first_group, file.inventory.last_group
        ));
    }
    if file.inventory.operation_prefix.trim().is_empty() {
        return Err("the manifest states an empty operation prefix".to_owned());
    }
    if file.tier.is_empty() {
        return Err("the manifest names no registered tier".to_owned());
    }
    let mut tiers = BTreeSet::new();
    for tier in &file.tier {
        if !is_tier_name(&tier.name) {
            return Err(format!("tier {} is not a lower-case tier name", tier.name));
        }
        if !tiers.insert(tier.name.as_str()) {
            return Err(format!("tier {} is stated twice", tier.name));
        }
        if tier.scenarios.is_empty() {
            return Err(format!("tier {} names no scenario", tier.name));
        }
        let mut scenarios = BTreeSet::new();
        for scenario in &tier.scenarios {
            if scenario.trim().is_empty() {
                return Err(format!("tier {} names an empty scenario", tier.name));
            }
            if !scenarios.insert(scenario.as_str()) {
                return Err(format!(
                    "tier {} states scenario {scenario} twice",
                    tier.name
                ));
            }
        }
    }
    Ok(())
}

/// A tier name is a file stem: lower-case ASCII letters, digits and `-`.
fn is_tier_name(name: &str) -> bool {
    !name.is_empty()
        && name.chars().all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-'
        })
}
