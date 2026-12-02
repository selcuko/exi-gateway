//! Retained venue captures and the readers over them.
//!
//! `capture_format` and `rest_format` are what the capture tools write.
//! `evidence` and `rest_replay` read a retained capture back and check it
//! against its own provenance; `replay` drives EXI's venue decoders over its
//! frames, with the venue `facts` and exact `decimal`s the passes read. The
//! EXI suite judges what they decode; a consumer's test suite can read the
//! same captures through them.

pub mod capture_format;
pub mod decimal;
pub mod evidence;
pub mod facts;
pub mod replay;
pub mod rest_format;
pub mod rest_replay;
