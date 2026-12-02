//! The coverage map's records: units, groups, claims and the map they form.
//!
//! One group file states units, one scenario file per tier states claims, and
//! a suite may add another suite's claims as [`ExternalClaims`]. The reader
//! [`super::read`] fills a [`Map`] from the files; this module only states the
//! shapes, so a check can read them without knowing where they were read from.
//! The types carry no suite name, group count or operation prefix.

use crate::budget::Budget;
use serde::Deserialize;

/// How completely a unit's claims exercise it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Grade {
    Smoke,
    Partial,
    Good,
}

/// Where the expectation a unit is judged against comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OracleKind {
    Independent,
    PinnedShared,
    UnpinnedShared,
    FakeOnly,
}

/// What a unit does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Category {
    PureDecision,
    MappingEncoding,
    /// Holds the store operations the suite declares: the members its
    /// operation prefix names.
    StoreOperation,
    PostgresStatement,
    IoOrchestration,
    StateMachine,
    WireProtocol,
    Lifecycle,
}

/// How much a defect in a unit would hurt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Risk {
    Low,
    Medium,
    High,
}

/// One coverage unit.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Unit {
    pub id: String,
    pub name: String,
    pub category: Category,
    pub hot: bool,
    pub risk: Risk,
    pub no_budget: Option<String>,
    pub members: Vec<String>,
}

/// One group of units, read from one group file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Group {
    /// The file's stem, such as `G01`.
    pub code: String,
    pub title: String,
    pub units: Vec<Unit>,
}

/// One scenario claim about one unit.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub unit: String,
    pub grade: Grade,
    pub judges: String,
    pub oracle: String,
    pub oracle_kind: OracleKind,
    /// Known-issue citations this claim states, uninterpreted.
    #[serde(default)]
    pub known: Vec<toml::Value>,
    #[serde(default)]
    pub gaps: Vec<String>,
}

/// One scenario's claims. A scenario that judges no unit says `claims = []`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScenarioClaims {
    pub name: String,
    #[serde(default)]
    pub claim: Vec<Claim>,
    pub claims: Option<Vec<toml::Value>>,
}

/// One registered tier's scenario claims.
#[derive(Debug, Clone, PartialEq)]
pub struct TierClaims {
    pub tier: String,
    /// The expected relative path of the tier's claims file, stated for every
    /// registered tier; the file itself may be absent.
    pub path: Option<String>,
    pub scenarios: Vec<ScenarioClaims>,
}

/// Claims from another suite's file, such as an EXI claims file.
#[derive(Debug, Clone, PartialEq)]
pub struct NamedClaims {
    pub name: String,
    pub claim: Vec<Claim>,
}

/// One external claims file, read by the suite that owns it.
#[derive(Debug, Clone, PartialEq)]
pub struct ExternalClaims {
    /// Repository-relative.
    pub file: String,
    pub entries: Vec<NamedClaims>,
}

/// The registration a registry manifest states.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registered {
    pub tier: String,
    pub scenarios: Vec<String>,
    pub known: Vec<(u32, String, String)>,
}

/// A suite's whole coverage map, as read from the repository.
#[derive(Debug, Clone, Default)]
pub struct Map {
    pub groups: Vec<Group>,
    pub tiers: Vec<TierClaims>,
    pub external: Vec<ExternalClaims>,
    pub budgets: Vec<(String, Budget)>,
    /// Claims files whose tier is not registered.
    pub strays: Vec<String>,
    /// What could not be read, each a schema finding.
    pub problems: Vec<String>,
}

/// One claim at the place its file states it.
#[derive(Debug, Clone, Copy)]
pub struct LocatedClaim<'a> {
    pub file: &'a str,
    pub name: &'a str,
    pub claim: &'a Claim,
}
