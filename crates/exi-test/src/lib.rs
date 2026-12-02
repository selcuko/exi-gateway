//! The coverage map, source scan and findings store the EXI suite judges with.
//!
//! A suite states its coverage map as data. [`coverage`] reads it and judges it
//! with generic checks over what [`source`] scans in the crates the map names.
//! [`findings::Findings`] records what a judgment found, its planted controls
//! and its claim counts. [`budget`] and [`known`] hold the budget and
//! known-defect manifest shapes and their loaders, [`temp::Scratch`] is a
//! scratch directory removed on drop, and [`corpora`] reads the retained
//! captures a test needs from the directory `EXI_CORPORA` names. The crate
//! names no suite, rule, tier or scanned crate: the suite supplies them and
//! prints the findings. The library prints nothing; the `exi-test-coverage`
//! checker is its one printing layer.
//! Its `src/` holds no `#[cfg(test)]` tests; the integration tests under
//! `tests/` exercise the scan and the coverage model as library tests, and are
//! not a kept suite.
//!
//! # Module direction
//!
//! `coverage` uses `source`, `budget`, `known` and `findings`; the other
//! modules use none. There is no cycle and no dependency on a suite crate.

pub mod budget;
pub mod corpora;
pub mod coverage;
pub mod findings;
pub mod known;
pub mod source;
pub mod temp;
