//! The EXI suite's compiled inventory: the registered tiers, the decode and
//! REST rule labels, and the controls planted for each rule.
//!
//! `main.rs` compiles this module and its command dispatch accepts only the
//! tiers [`tiers`] projects, so the executable and the coverage guard read one
//! projection. The coverage guard compares this module with the map's
//! `[[tier]]` registration and with the suite's compiled rule and control
//! registries. The checking binary cannot compile the suite, so this is the
//! suite-side value the guard includes by `#[path]`; the checking binary reads
//! the same tiers from `coverage/map.toml`. It states values only: it reads no
//! manifest, runs no scenario and holds no unit or claim data.
//!
//! When the suite adopts the shared runner, the four scenario functions build
//! `Tier` values in this module; the names, scenario lists and rule and
//! control labels below do not change. The guard's cross-check is the reason
//! each list is stated once here rather than left implicit in each pass.

#![allow(dead_code)] // The executable reads `tiers`; the coverage guard reads the rest.

/// One registered tier and the scenario names it registers, in registry order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Tier {
    pub name: &'static str,
    pub scenarios: &'static [&'static str],
}

/// The four tiers the executable registers, in registry order.
pub(crate) const TIERS: &[Tier] = &[
    Tier {
        name: "decode",
        scenarios: &["all"],
    },
    Tier {
        name: "binary",
        scenarios: &["all"],
    },
    Tier {
        name: "sdk",
        scenarios: &["all"],
    },
    Tier {
        name: "agreement",
        scenarios: &["all"],
    },
];

/// The executable's tier projection: the commands it accepts and the scenario
/// names each registers, in registry order.
///
/// `main.rs` accepts a command only when it appears here, and the coverage
/// guard compares this one projection with `map.toml`'s `[[tier]]` tables.
pub(crate) fn tiers() -> &'static [Tier] {
    TIERS
}

/// Which part of the suite states a rule or a control.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Stage {
    Decode,
    Rest,
    Replay,
    Agreement,
}

/// One rule label and the pass that judges it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rule {
    pub stage: Stage,
    pub label: &'static str,
}

/// The fourteen decode rules and the thirteen REST rules, in judging order.
pub(crate) const RULES: &[Rule] = &[
    Rule {
        stage: Stage::Decode,
        label: "provenance",
    },
    Rule {
        stage: Stage::Decode,
        label: "catalog",
    },
    Rule {
        stage: Stage::Decode,
        label: "decode",
    },
    Rule {
        stage: Stage::Decode,
        label: "coverage",
    },
    Rule {
        stage: Stage::Decode,
        label: "family",
    },
    Rule {
        stage: Stage::Decode,
        label: "symbol",
    },
    Rule {
        stage: Stage::Decode,
        label: "value",
    },
    Rule {
        stage: Stage::Decode,
        label: "identity",
    },
    Rule {
        stage: Stage::Decode,
        label: "chain",
    },
    Rule {
        stage: Stage::Decode,
        label: "time",
    },
    Rule {
        stage: Stage::Decode,
        label: "parameters",
    },
    Rule {
        stage: Stage::Decode,
        label: "magnitude",
    },
    Rule {
        stage: Stage::Decode,
        label: "book",
    },
    Rule {
        stage: Stage::Decode,
        label: "contract",
    },
    Rule {
        stage: Stage::Rest,
        label: "provenance",
    },
    Rule {
        stage: Stage::Rest,
        label: "catalog",
    },
    Rule {
        stage: Stage::Rest,
        label: "request-symbol",
    },
    Rule {
        stage: Stage::Rest,
        label: "outcome",
    },
    Rule {
        stage: Stage::Rest,
        label: "scope",
    },
    Rule {
        stage: Stage::Rest,
        label: "bound",
    },
    Rule {
        stage: Stage::Rest,
        label: "value",
    },
    Rule {
        stage: Stage::Rest,
        label: "time",
    },
    Rule {
        stage: Stage::Rest,
        label: "identity",
    },
    Rule {
        stage: Stage::Rest,
        label: "order",
    },
    Rule {
        stage: Stage::Rest,
        label: "magnitude",
    },
    Rule {
        stage: Stage::Rest,
        label: "book",
    },
    Rule {
        stage: Stage::Rest,
        label: "contract",
    },
];

/// One planted control: the rule it proves and the name the run reports. The
/// agreement tier prints no rule labels, so its control's `rule` is empty and
/// only its name is compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Control {
    pub stage: Stage,
    pub rule: &'static str,
    pub name: &'static str,
}

/// The twenty decode controls, one or more per decode rule.
pub(crate) const DECODE_CONTROLS: &[Control] = &[
    Control {
        stage: Stage::Decode,
        rule: "provenance",
        name: "a recorded frame is omitted",
    },
    Control {
        stage: Stage::Decode,
        rule: "catalog",
        name: "a demanded instrument is missing from the catalog",
    },
    Control {
        stage: Stage::Decode,
        rule: "decode",
        name: "the decoder refuses a frame",
    },
    Control {
        stage: Stage::Decode,
        rule: "coverage",
        name: "a topic publishes nothing",
    },
    Control {
        stage: Stage::Decode,
        rule: "coverage",
        name: "a skipped classification publishes a trade",
    },
    Control {
        stage: Stage::Decode,
        rule: "family",
        name: "a trade under another family",
    },
    Control {
        stage: Stage::Decode,
        rule: "symbol",
        name: "a symbol no frame states",
    },
    Control {
        stage: Stage::Decode,
        rule: "value",
        name: "a price with a digit no frame states",
    },
    Control {
        stage: Stage::Decode,
        rule: "identity",
        name: "a trade id no frame states",
    },
    Control {
        stage: Stage::Decode,
        rule: "identity",
        name: "a trade side the frame does not state",
    },
    Control {
        stage: Stage::Decode,
        rule: "chain",
        name: "a predecessor no chain states",
    },
    Control {
        stage: Stage::Decode,
        rule: "time",
        name: "a venue time read in the wrong unit",
    },
    Control {
        stage: Stage::Decode,
        rule: "time",
        name: "a receive time the frame was not given",
    },
    Control {
        stage: Stage::Decode,
        rule: "parameters",
        name: "an interval or depth that was not demanded",
    },
    Control {
        stage: Stage::Decode,
        rule: "magnitude",
        name: "a price a thousand times too large",
    },
    Control {
        stage: Stage::Decode,
        rule: "magnitude",
        name: "a trade's price and quantity swapped",
    },
    Control {
        stage: Stage::Decode,
        rule: "magnitude",
        name: "a funding rate in currency units",
    },
    Control {
        stage: Stage::Decode,
        rule: "book",
        name: "a BBO with its sides swapped",
    },
    Control {
        stage: Stage::Decode,
        rule: "book",
        name: "a candle with its high and low swapped",
    },
    Control {
        stage: Stage::Decode,
        rule: "contract",
        name: "an event the wire contract refuses",
    },
];

/// The twelve REST mutation controls, the defects planted in one real answer
/// and judged by the same rules.
pub(crate) const REST_CONTROLS: &[Control] = &[
    Control {
        stage: Stage::Rest,
        rule: "outcome",
        name: "a successful venue answer is refused",
    },
    Control {
        stage: Stage::Rest,
        rule: "scope",
        name: "a page names another scope",
    },
    Control {
        stage: Stage::Rest,
        rule: "bound",
        name: "a page exceeds its page size",
    },
    Control {
        stage: Stage::Rest,
        rule: "value",
        name: "a value with a digit the answer does not state",
    },
    Control {
        stage: Stage::Rest,
        rule: "time",
        name: "a venue time read in the wrong unit",
    },
    Control {
        stage: Stage::Rest,
        rule: "identity",
        name: "an id the answer does not state",
    },
    Control {
        stage: Stage::Rest,
        rule: "order",
        name: "records in reverse order",
    },
    Control {
        stage: Stage::Rest,
        rule: "magnitude",
        name: "a price a thousand times too large",
    },
    Control {
        stage: Stage::Rest,
        rule: "magnitude",
        name: "a trade's price and quantity swapped",
    },
    Control {
        stage: Stage::Rest,
        rule: "magnitude",
        name: "a funding rate in currency units",
    },
    Control {
        stage: Stage::Rest,
        rule: "book",
        name: "a candle with its high and low swapped",
    },
    Control {
        stage: Stage::Rest,
        rule: "contract",
        name: "an answer the wire contract refuses",
    },
];

/// The two REST controls the pass reports beside the mutations: a changed byte
/// that no longer matches the retained answer's hash, and a demanded
/// instrument the catalog drops.
pub(crate) const REST_REPORTED_CONTROLS: &[Control] = &[
    Control {
        stage: Stage::Rest,
        rule: "provenance",
        name: "a retained answer differs from its hash",
    },
    Control {
        stage: Stage::Rest,
        rule: "catalog",
        name: "a called instrument is missing from the catalog",
    },
];

/// The request-symbol control family: for a retained instrument request the
/// pass plants the normalized symbol, another instrument's native symbol and
/// the same native symbol under the other retained market.
pub(crate) const REST_REQUEST_SYMBOL_CONTROL: Control = Control {
    stage: Stage::Rest,
    rule: "request-symbol",
    name: "a request names another instrument, market or the normalized symbol",
};

/// The eight replay controls. `rule` is the replay finding each control
/// proves; `name` is the control's label in the tier output.
pub(crate) const REPLAY_CONTROLS: &[Control] = &[
    Control {
        stage: Stage::Replay,
        rule: "admission",
        name: "admission",
    },
    Control {
        stage: Stage::Replay,
        rule: "delivery",
        name: "delivery",
    },
    Control {
        stage: Stage::Replay,
        rule: "epoch",
        name: "epoch",
    },
    Control {
        stage: Stage::Replay,
        rule: "value",
        name: "value",
    },
    Control {
        stage: Stage::Replay,
        rule: "composite",
        name: "composite",
    },
    Control {
        stage: Stage::Replay,
        rule: "skip-gap",
        name: "skip-gap",
    },
    Control {
        stage: Stage::Replay,
        rule: "admission",
        name: "demand",
    },
    Control {
        stage: Stage::Replay,
        rule: "epoch",
        name: "read",
    },
];

/// The agreement tier's one control: a paired candle price carries a digit the
/// independent REST statement does not state. The agreement tier prints no rule
/// labels, so the control states an empty rule and is named by its label.
pub(crate) const AGREEMENT_CONTROL: Control = Control {
    stage: Stage::Agreement,
    rule: "",
    name: "candle-price",
};
