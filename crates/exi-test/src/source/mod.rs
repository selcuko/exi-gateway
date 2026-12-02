//! The generic source scan: item discovery, aliases and declared calls.
//!
//! The scan turns a suite's crate list and one [`Config`] into the items a
//! coverage map must name. A suite states its own crate list, left-out traits,
//! off-features, skipped modules and declaration calls; this module holds no
//! suite constant.
//!
//! [`scan`] discovers each covered crate's Cargo targets, follows their module
//! declarations and names every item and alias it finds. [`pub_uses`] reads a
//! suite seam's public re-exports, and [`declared`] reads the functions and
//! enum variants one file declares. [`stem`], [`relative`], [`Scan::paths`],
//! [`Scan::resolve_alias`] and [`Item::must_map`] support them.
//!
//! The walk calls the extraction in [`cargo`], [`cfg`], [`declaration`] and
//! [`uses`]; each holds one part of the scan's rules.

use std::collections::BTreeSet;
use std::path::Path;

mod cargo;
mod cfg;
mod declaration;
mod declared;
mod uses;
mod walk;

/// What a scanned item is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Function,
    Declared,
    Constant,
    Type,
    Module,
}

/// One item the scan found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub path: String,
    pub kind: Kind,
    /// Repository-relative.
    pub file: String,
    /// A method of a trait named in [`Config::left_out_traits`].
    pub left_out: bool,
    /// A declared call's class argument, the last segment of a path such as
    /// `Deadline::Payload`.
    pub class: Option<String>,
}

impl Item {
    /// Whether the coverage map must name this item.
    pub fn must_map(&self) -> bool {
        matches!(self.kind, Kind::Function | Kind::Declared) && !self.left_out
    }
}

/// A `use` alias: the path it names and the target it resolves to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alias {
    pub path: String,
    pub target: String,
}

/// A `pub use crate::…` target a suite seam re-exports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reexport {
    pub file: String,
    pub target: String,
}

/// What one scan found, and the problems it could not resolve.
#[derive(Debug, Default, Clone)]
pub struct Scan {
    pub items: Vec<Item>,
    pub aliases: Vec<Alias>,
    pub problems: Vec<String>,
}

impl Scan {
    /// The paths of every item and every alias.
    pub fn paths(&self) -> BTreeSet<&str> {
        self.items
            .iter()
            .map(|item| item.path.as_str())
            .chain(self.aliases.iter().map(|alias| alias.path.as_str()))
            .collect()
    }

    /// Follow one alias, or return `path` unchanged.
    pub fn resolve_alias<'a>(&'a self, path: &'a str) -> &'a str {
        self.aliases
            .iter()
            .find(|alias| alias.path == path)
            .map_or(path, |alias| alias.target.as_str())
    }
}

/// A call such as `Operation::new("name", Deadline::Class)` that declares a
/// named item. The first argument must be a string literal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Declaration {
    /// The type and associated function, e.g. `("Operation", "new")`.
    pub call: (&'static str, &'static str),
    /// The item path's prefix, e.g. `"operation:"`.
    pub prefix: &'static str,
    /// The argument index of a path whose last segment is the item's class.
    pub class_argument: Option<usize>,
}

/// A suite's one scan configuration.
#[derive(Debug, Clone, Copy)]
pub struct Config<'a> {
    /// Standard traits whose implementation methods the scan leaves out.
    pub left_out_traits: &'a [&'a str],
    /// Features a production build does not enable.
    pub off_features: &'a [&'a str],
    /// Modules the scan neither enters nor names, as full module paths.
    pub skipped_modules: &'a [&'a str],
    /// Calls that declare a named item.
    pub declarations: &'a [Declaration],
}

/// The functions and enum variants one file declares.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Declared {
    pub functions: BTreeSet<String>,
    pub variants: BTreeSet<String>,
}

/// Scan every covered crate, each a directory under `crates_directory`, naming
/// files relative to `repo`.
///
/// A manifest the scan cannot read, a target it cannot name and a module file
/// it cannot find are problems in the returned [`Scan`], not errors: the scan
/// reports every crate it can and the suite judges the problems.
pub fn scan(repo: &Path, crates_directory: &Path, crates: &[&str], config: &Config<'_>) -> Scan {
    walk::scan(repo, crates_directory, crates, config)
}

/// Every `pub use crate::…` target under a module directory, as
/// `<crate_name>::<path>`; used for a suite seam.
///
/// The directory's `mod.rs` is the entry. An inline module is entered as a
/// module; a file module resolves only to `<name>.rs`, and a missing or
/// unparseable file is an error naming the file relative to `repo`.
pub fn pub_uses(repo: &Path, crate_name: &str, directory: &Path) -> Result<Vec<Reexport>, String> {
    uses::pub_uses(repo, crate_name, directory)
}

/// The functions and enum variants one file declares, at any depth and
/// including test functions. Unlike [`scan`], it reads one file and follows no
/// module declaration.
pub fn declared(path: &Path) -> Result<Declared, String> {
    self::declared::declared(path)
}

/// A path's file stem.
pub fn stem(path: &Path) -> String {
    path.file_stem()
        .map(|stem| stem.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// A path relative to the repository root.
pub fn relative(repo: &Path, path: &Path) -> String {
    path.strip_prefix(repo)
        .unwrap_or(path)
        .to_string_lossy()
        .into_owned()
}
