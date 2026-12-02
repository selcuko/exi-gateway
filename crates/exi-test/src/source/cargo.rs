//! Cargo target discovery: the library and binary roots of one covered crate.
//!
//! A crate is named by its package and its declared targets. The library root
//! is the `[lib]` path or `src/lib.rs`; a binary is a `[[bin]]` target, and,
//! unless the package sets `autobins = false`, `src/main.rs` and each binary
//! under `src/bin/` that no `[[bin]]` names, as Cargo finds them. Only targets
//! under `src/` are roots, because only those are moved when Cargo builds.
//!
//! Discovery reads the manifest as Cargo does, so a root is the file the
//! compiler builds rather than a file the scan guesses.

use crate::source::stem;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// A crate's library and binary roots, each with the crate name its items are
/// named under.
///
/// The errors are the manifest problems a scan reports for the crate: a
/// manifest that cannot be read or parsed, or a `[[bin]]` that states one of
/// its name and path.
pub(crate) fn roots(directory: &Path) -> Result<Vec<(String, PathBuf)>, String> {
    #[derive(serde::Deserialize)]
    struct Manifest {
        package: Package,
        lib: Option<Target>,
        #[serde(default)]
        bin: Vec<Target>,
    }
    #[derive(serde::Deserialize)]
    struct Package {
        name: String,
        autobins: Option<bool>,
    }
    #[derive(serde::Deserialize)]
    struct Target {
        name: Option<String>,
        path: Option<String>,
    }
    let manifest_path = directory.join("Cargo.toml");
    let text = std::fs::read_to_string(&manifest_path)
        .map_err(|error| format!("{}: {error}", manifest_path.display()))?;
    let manifest: Manifest =
        toml::from_str(&text).map_err(|error| format!("{}: {error}", manifest_path.display()))?;
    let package = manifest.package.name.replace('-', "_");
    let mut roots = Vec::new();
    let library = manifest
        .lib
        .and_then(|target| target.path)
        .unwrap_or_else(|| "src/lib.rs".to_owned());
    if directory.join(&library).is_file() {
        roots.push((package.clone(), directory.join(library)));
    }
    let mut declared = BTreeSet::new();
    for target in manifest.bin {
        let (Some(name), Some(path)) = (target.name, target.path) else {
            return Err(format!(
                "{}: a [[bin]] without a name and a path",
                manifest_path.display()
            ));
        };
        declared.insert(directory.join(&path));
        if path.starts_with("src/") {
            roots.push((name.replace('-', "_"), directory.join(path)));
        }
    }
    if manifest.package.autobins == Some(false) {
        return Ok(roots);
    }
    let mut found = vec![(package, directory.join("src/main.rs"))];
    if let Ok(entries) = std::fs::read_dir(directory.join("src/bin")) {
        for path in entries.filter_map(Result::ok).map(|entry| entry.path()) {
            let name = stem(&path);
            if path.is_dir() {
                found.push((name, path.join("main.rs")));
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                found.push((name, path));
            }
        }
    }
    found.sort();
    roots.extend(
        found
            .into_iter()
            .filter(|(_, path)| path.is_file() && !declared.contains(path))
            .map(|(name, path)| (name.replace('-', "_"), path)),
    );
    Ok(roots)
}
