//! The coverage map: groups, units, claims, resolution and the checks.
//!
//! A suite states its map as data under `coverage/`: group files, scenario
//! claims, budgets and (for another suite's claims) external files. This
//! module owns the model, the reader, member resolution and the generic
//! checks; it names no rule, no suite, no group count and no operation prefix.
//! The suite supplies [`InventoryRules`], [`PathHint`] values and its own rule
//! names, and prints the findings.
//!
//! The model types are in `model`, the reader and its parsers in `read`, and
//! member resolution with [`grades`] in `resolve`. The generic checks are in
//! `checks` ([`unmapped`], [`stale`], [`check_inventory`], [`scenarios`],
//! [`claim_text`], [`unknown_units`], [`oracles`], [`hot_budgets`] and
//! [`known`]); [`claims`] locates every claim for a suite's own checks.
//! [`minimums`] is the one non-vacuity check, and `manifest` is the one reader
//! of a map's `map.toml`.

mod checks;
pub mod manifest;
mod model;
mod read;
mod resolve;

pub use checks::{
    check_inventory, claim_text, claims, hot_budgets, known, minimums, oracles, scenarios, stale,
    unknown_units, unmapped,
};
pub use model::{
    Category, Claim, ExternalClaims, Grade, Group, LocatedClaim, Map, NamedClaims, OracleKind,
    Registered, Risk, ScenarioClaims, TierClaims, Unit,
};
pub use read::{parse_scenarios, parse_units, read, Roots};
pub use resolve::{grades, specificity, units, Members};

/// The first and last group numbers an inventory must have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupRange {
    pub first: u8,
    pub last: u8,
}

/// A suite's inventory shape and operation naming.
#[derive(Debug, Clone, Copy)]
pub struct InventoryRules<'a> {
    pub groups: GroupRange,
    /// A member that names a store operation starts with this.
    pub operation_prefix: &'a str,
}

/// A path prefix a suite refuses in a claim, with the reason to print.
#[derive(Debug, Clone, Copy)]
pub struct PathHint {
    pub prefix: &'static str,
    pub text: &'static str,
}
