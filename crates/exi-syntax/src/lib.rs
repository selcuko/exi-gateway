//! Lossless syntax of venue text.
//!
//! [`decimal`] lexes a decimal token exactly and carries it to a declared
//! scale. [`json`] parses a JSON document and keeps every number's lexeme.
//! Neither knows a venue, a transport or a store, and the crate has no
//! dependencies.

#![forbid(unsafe_code)]

pub mod decimal;
pub mod json;
