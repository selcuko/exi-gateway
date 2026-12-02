//! The replay and agreement passes' compiled control inventory.
//!
//! One entry per control a pass plants: the rule label the pass requires the
//! control to report and the name the pass prints. The agreement tier prints no
//! rule labels, so its rule is empty. The passes read this list, so adding a
//! control without its entry, or an entry without its control, is a code change
//! in one place; the coverage guard compares the list with the map's control
//! claims and the registry's inventory.

/// The eight replay controls. The first six are the replayed received-contract
/// controls; `demand` omits a demanded feed and `read` stops the consumer
/// after its first event.
pub(crate) const REPLAY: &[(&str, &str)] = &[
    ("admission", "admission"),
    ("delivery", "delivery"),
    ("epoch", "epoch"),
    ("value", "value"),
    ("composite", "composite"),
    ("skip-gap", "skip-gap"),
    ("admission", "demand"),
    ("epoch", "read"),
];

/// The agreement tier's one control: a paired candle price carries a digit the
/// independent REST statement does not state. The tier prints no rule labels,
/// so the rule is empty and the control is named by its label.
pub(crate) const AGREEMENT: (&str, &str) = ("", "candle-price");
