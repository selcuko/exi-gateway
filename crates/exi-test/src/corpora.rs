//! The retained venue captures a test reads.
//!
//! A test that reads a real capture compiles only with its crate's `corpora`
//! feature, and reads the capture at run time from the directory `EXI_CORPORA`
//! names. No capture is compiled into a test, so the compiled test depends
//! neither on the captures nor on where they are.

use std::path::{Path, PathBuf};

/// The corpora directory `EXI_CORPORA` names.
pub fn root() -> PathBuf {
    std::env::var_os("EXI_CORPORA").map(PathBuf::from).expect(
        "EXI_CORPORA is unset: set it to the directory that holds the retained captures, \
             such as a checkout's corpora/",
    )
}

/// The corpora directory: `EXI_CORPORA` when it is set, otherwise the
/// checkout's `corpora/`, so a case that also runs over the repository's
/// fixtures needs no environment.
pub fn dir() -> PathBuf {
    std::env::var_os("EXI_CORPORA").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../corpora"),
        PathBuf::from,
    )
}

/// The bytes of the capture file at `relative` under the corpora directory.
pub fn read(relative: impl AsRef<Path>) -> Vec<u8> {
    let path = root().join(relative);
    std::fs::read(&path).unwrap_or_else(|error| {
        panic!(
            "retained capture {} must be readable: {error}",
            path.display()
        )
    })
}

/// The text of the capture file at `relative` under the corpora directory.
pub fn read_to_string(relative: impl AsRef<Path>) -> String {
    let path = root().join(relative);
    std::fs::read_to_string(&path).unwrap_or_else(|error| {
        panic!(
            "retained capture {} must be readable text: {error}",
            path.display()
        )
    })
}
