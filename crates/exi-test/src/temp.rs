//! A scratch directory removed on drop.

use std::path::{Path, PathBuf};

/// A scratch directory removed on drop. The suite chooses the path and the
/// fallback; this type only removes, creates and removes again.
pub struct Scratch(PathBuf);

impl Scratch {
    pub fn create(directory: PathBuf) -> Result<Self, String> {
        // A removal failure leaves the directory to `create_dir_all`, as the
        // suite does today: only the creation failure is reported.
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory)
            .map_err(|error| format!("{}: {error}", directory.display()))?;
        Ok(Self(directory))
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
