//! Findings and planted controls.
//!
//! A scenario judges a rule on a real subject and registers the rule's planted
//! control: the same judgment on a planted defect, which must report it on
//! every run. A control that reported nothing is a finding. The store also
//! records judged-claim counts, unjudged reasons and named
//! `Caught`/`Missed`/`NoSubject` control outcomes, which the suite judges a
//! tier with when it ends.

use std::collections::{BTreeMap, BTreeSet};

/// One thing a judgment found wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finding {
    pub rule: String,
    pub subject: String,
    pub text: String,
}

impl Finding {
    pub fn new(rule: &str, subject: &str, text: impl Into<String>) -> Self {
        Self {
            rule: rule.to_owned(),
            subject: subject.to_owned(),
            text: text.into(),
        }
    }
}

impl std::fmt::Display for Finding {
    /// `[rule] subject: text`, or `[rule] text` when the subject is empty.
    ///
    /// The empty-subject form keeps the EXI suite's `[{rule}] {text}` lines.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.subject.is_empty() {
            write!(formatter, "[{}] {}", self.rule, self.text)
        } else {
            write!(formatter, "[{}] {}: {}", self.rule, self.subject, self.text)
        }
    }
}

/// What a planted control did when the suite ran the same judgment on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlOutcome {
    /// The control reported the defect, with its subject and finding count.
    Caught {
        subject: String,
        new_findings: usize,
    },
    /// The control reported nothing, which fails the tier.
    Missed { subject: String },
    /// No subject could be planted; reported as not judged and not a failure.
    NoSubject,
}

/// One planted control's registered name and outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Control {
    pub rule: String,
    pub name: String,
    pub outcome: ControlOutcome,
}

/// What one scenario judged and found.
#[derive(Debug, Default)]
pub struct Findings {
    found: Vec<Finding>,
    /// Distinct judged rules and their claim counts. A suite may count the
    /// rules alone, or require a non-zero count per rule.
    judged: BTreeMap<String, usize>,
    /// Rules with a registered control.
    controlled: BTreeSet<String>,
    /// Claims the suite could not judge, by reason.
    unjudged: BTreeMap<String, usize>,
    /// Every named control outcome, including `NoSubject`.
    controls: Vec<Control>,
}

impl Findings {
    /// Judge `rule` on a real subject: each text is a finding.
    pub fn judge(&mut self, rule: &str, subject: &str, texts: impl IntoIterator<Item = String>) {
        self.judged.entry(rule.to_owned()).or_insert(0);
        self.found.extend(
            texts
                .into_iter()
                .map(|text| Finding::new(rule, subject, text)),
        );
    }

    /// Judge `rule` on a real subject: a finding unless it holds.
    pub fn check(&mut self, rule: &str, subject: &str, holds: bool, text: impl FnOnce() -> String) {
        self.judge(rule, subject, (!holds).then(text));
    }

    /// `rule`'s planted control: `texts` is what the same judgment reported on
    /// a planted defect, and it must not be empty.
    pub fn control(&mut self, rule: &str, subject: &str, texts: impl IntoIterator<Item = String>) {
        self.controlled.insert(rule.to_owned());
        if texts.into_iter().next().is_none() {
            self.found.push(Finding::new(
                "control",
                rule,
                format!("the defect planted in {subject} was not reported"),
            ));
        }
    }

    /// `rule`'s planted control: `reported` is whether the judgment reported
    /// the defect planted in `subject`.
    pub fn control_check(&mut self, rule: &str, subject: &str, reported: bool) {
        self.control(rule, subject, reported.then(|| "reported".to_owned()));
    }

    /// Register one named control outcome. Every outcome, `NoSubject`
    /// included, registers the rule as controlled; only `Missed` fails.
    pub fn record_control(&mut self, control: Control) {
        self.controlled.insert(control.rule.clone());
        self.controls.push(control);
    }

    /// Record `claims` judged claims for `rule`.
    pub fn judged_n(&mut self, rule: &str, claims: usize) {
        *self.judged.entry(rule.to_owned()).or_insert(0) += claims;
    }

    /// Record one judged claim for `rule`.
    pub fn judged(&mut self, rule: &str) {
        self.judged_n(rule, 1);
    }

    /// Record `claims` claims the suite could not judge, by reason.
    pub fn unjudged_n(&mut self, reason: impl Into<String>, claims: usize) {
        *self.unjudged.entry(reason.into()).or_insert(0) += claims;
    }

    /// Record one claim the suite could not judge, by reason.
    pub fn unjudged(&mut self, reason: impl Into<String>) {
        self.unjudged_n(reason, 1);
    }

    /// An exercise minimum: a judgment that saw less than `least` of `what`
    /// could not run, and fails.
    pub fn minimum(&mut self, what: &str, observed: u64, least: u64) {
        if observed < least {
            self.found.push(Finding::new(
                "exercise",
                what,
                format!("saw {observed}, at least {least} are needed to judge it"),
            ));
        }
    }

    /// A finding outside any judgment, such as a scenario that could not
    /// build its subject.
    pub fn fail(&mut self, rule: &str, subject: &str, text: impl Into<String>) {
        self.found.push(Finding::new(rule, subject, text));
    }

    /// Findings, in insertion order.
    pub fn found(&self) -> &[Finding] {
        &self.found
    }

    /// Findings recorded under `rule`.
    pub fn count(&self, rule: &str) -> usize {
        self.found
            .iter()
            .filter(|finding| finding.rule == rule)
            .count()
    }

    /// Distinct judged rules and their claim counts.
    pub fn judged_counts(&self) -> &BTreeMap<String, usize> {
        &self.judged
    }

    /// Claims judged for `rule`; zero when the rule was never judged.
    pub fn judged_count(&self, rule: &str) -> usize {
        self.judged.get(rule).copied().unwrap_or(0)
    }

    /// Unjudged claims by reason.
    pub fn unjudged_counts(&self) -> &BTreeMap<String, usize> {
        &self.unjudged
    }

    /// Every recorded control outcome, in recording order.
    pub fn controls(&self) -> &[Control] {
        &self.controls
    }

    /// The rules with a registered control.
    pub fn controlled_rules(&self) -> &BTreeSet<String> {
        &self.controlled
    }

    /// True for any finding or any `Missed` control. `NoSubject` and an
    /// unjudged reason do not fail.
    pub fn failed(&self) -> bool {
        !self.found.is_empty()
            || self
                .controls
                .iter()
                .any(|control| matches!(control.outcome, ControlOutcome::Missed { .. }))
    }

    /// Take another set of findings into this one: findings append, judged and
    /// unjudged counts sum, controlled rules union, controls append.
    pub fn absorb(&mut self, other: Findings) {
        self.found.extend(other.found);
        for (rule, claims) in other.judged {
            *self.judged.entry(rule).or_insert(0) += claims;
        }
        self.controlled.extend(other.controlled);
        for (reason, claims) in other.unjudged {
            *self.unjudged.entry(reason).or_insert(0) += claims;
        }
        self.controls.extend(other.controls);
    }
}
