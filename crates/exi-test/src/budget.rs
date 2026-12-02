//! The budget manifest and the ledger's figure judgment.
//!
//! A budget limits a count that the same input and code reproduce. A
//! `derived` figure follows from the construction, and its reason gives the
//! arithmetic; it must equal its limit, because a lower figure can mean a
//! skipped step. A `ceiling` is an observed figure; it fails only above its
//! limit, and a figure below it is reported so review can lower the ceiling.
//!
//! The manifests are suite data at `budgets/<tier>.toml`; this crate owns only
//! the shape and the parser. The suite states the path.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;

/// Whether a budget's figure must equal its limit or stay at or below it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Derived,
    Ceiling,
}

impl Kind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Derived => "derived",
            Self::Ceiling => "ceiling",
        }
    }
}

/// One stated limit on one measure of one subject.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    pub subject: String,
    pub measure: String,
    pub kind: Kind,
    pub limit: u64,
    /// Why the limit is what it is: for a derived figure, its arithmetic.
    pub reason: String,
    /// The coverage-map units the budget limits.
    #[serde(default)]
    pub units: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BudgetFile {
    #[serde(default)]
    budget: Vec<Budget>,
}

/// The budgets a tier's file states. A tier without a file states none.
pub fn load(path: &Path) -> Result<Vec<Budget>, String> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("{}: {error}", path.display())),
    };
    parse(&text).map_err(|error| format!("{}: {error}", path.display()))
}

/// Budgets from a budget file's text.
pub fn parse(text: &str) -> Result<Vec<Budget>, String> {
    let file: BudgetFile = toml::from_str(text).map_err(|error| error.to_string())?;
    let mut seen = BTreeSet::new();
    for budget in &file.budget {
        if budget.reason.trim().is_empty() {
            return Err(format!(
                "{} of {} states no reason",
                budget.measure, budget.subject
            ));
        }
        if !seen.insert((budget.subject.as_str(), budget.measure.as_str())) {
            return Err(format!(
                "{} of {} is budgeted twice",
                budget.measure, budget.subject
            ));
        }
    }
    Ok(file.budget)
}
