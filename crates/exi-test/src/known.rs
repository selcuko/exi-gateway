//! The known-defect manifest and the one loader.
//!
//! A known defect is a confirmed defect the suite reaches before its fix
//! lands: the issue that records it in the project's issue tracker, the rule
//! that reports it and the exact subject it reports. The register lives in
//! suite data at `known/<tier>.toml`; this crate owns the schema, the loader
//! and the issue-value check the coverage tier uses. A missing file is an
//! empty register.

use serde::Deserialize;
use std::collections::BTreeSet;
use std::path::Path;

/// A confirmed defect the suite reaches before its fix lands.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Known {
    /// The number of the issue that records it in the issue tracker.
    pub issue: u32,
    pub rule: String,
    pub subject: String,
}

impl Known {
    pub fn new(issue: u32, rule: impl Into<String>, subject: impl Into<String>) -> Self {
        Self {
            issue,
            rule: rule.into(),
            subject: subject.into(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KnownFile {
    #[serde(default)]
    known: Vec<Known>,
}

/// The known defects a tier's file states. A tier without a file states none.
pub fn load(path: &Path) -> Result<Vec<Known>, String> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("{}: {error}", path.display())),
    };
    parse(&text).map_err(|error| format!("{}: {error}", path.display()))
}

/// Known defects from a register file's text.
pub fn parse(text: &str) -> Result<Vec<Known>, String> {
    let file: KnownFile = toml::from_str(text).map_err(|error| error.to_string())?;
    let mut seen = BTreeSet::new();
    for known in &file.known {
        if known.issue == 0 {
            return Err("a known defect states issue 0".to_owned());
        }
        if known.rule.trim().is_empty() {
            return Err(format!("known defect #{} states no rule", known.issue));
        }
        if known.subject.trim().is_empty() {
            return Err(format!(
                "known defect #{} of {} states no subject",
                known.issue, known.rule
            ));
        }
        if !seen.insert((known.issue, known.rule.as_str(), known.subject.as_str())) {
            return Err(format!(
                "known defect #{} of {} names {} twice",
                known.issue, known.rule, known.subject
            ));
        }
    }
    Ok(file.known)
}

/// A positive integer issue number, as a claims file states it.
pub fn issue_of(value: &toml::Value) -> Option<u32> {
    match value {
        toml::Value::Integer(issue) if (1..=i64::from(u32::MAX)).contains(issue) => {
            Some(*issue as u32)
        }
        _ => None,
    }
}
