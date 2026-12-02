//! The source scan against a small temporary crate.
//!
//! Each test writes a crate under a fresh scratch directory's `crates/`, scans
//! that directory and reads the items and problems back through the public
//! [`exi_test::source::scan`]. The crate names are generic: the scan holds no
//! suite's names or paths. One test lays the crates out under `packages/` and
//! finds them from a map's location.

use exi_test::coverage::manifest;
use exi_test::source::{scan, Config, Declaration, Item, Kind, Scan};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A temporary repository root, removed when the test ends.
struct Scratch {
    root: PathBuf,
}

impl Scratch {
    fn new(name: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "exi-test-source-{}-{name}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create the scratch root");
        Self { root }
    }

    fn path(&self) -> &Path {
        &self.root
    }

    /// The directory the tests write their crates in.
    fn crates(&self) -> PathBuf {
        self.root.join("crates")
    }

    fn write(&self, relative: &str, text: &str) {
        let path = self.root.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create a scratch directory");
        }
        std::fs::write(&path, text).expect("write a scratch file");
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn empty_config() -> Config<'static> {
    Config {
        left_out_traits: &[],
        off_features: &[],
        skipped_modules: &[],
        declarations: &[],
    }
}

fn config<'a>(
    declarations: &'a [Declaration],
    left_out_traits: &'a [&'a str],
    off_features: &'a [&'a str],
    skipped_modules: &'a [&'a str],
) -> Config<'a> {
    Config {
        left_out_traits,
        off_features,
        skipped_modules,
        declarations,
    }
}

fn paths(scan: &Scan) -> BTreeSet<&str> {
    scan.items.iter().map(|item| item.path.as_str()).collect()
}

fn item<'a>(scan: &'a Scan, path: &str) -> &'a Item {
    scan.items
        .iter()
        .find(|item| item.path == path)
        .unwrap_or_else(|| {
            panic!(
                "no scanned item {path}; scanned: {:?}",
                scan.items
                    .iter()
                    .map(|item| item.path.as_str())
                    .collect::<Vec<_>>()
            )
        })
}

fn reported(scan: &Scan, text: &str) -> bool {
    scan.problems.iter().any(|problem| problem.contains(text))
}

/// A map's crates are found beside its suite crate, whatever the workspace
/// calls their directory, and the scan names files from the repository root.
#[test]
fn a_map_finds_its_crates_beside_its_suite_crate() {
    let scratch = Scratch::new("layout");
    scratch.write(
        "packages/laid-out/Cargo.toml",
        "[package]\nname = \"laid-out\"\n",
    );
    scratch.write("packages/laid-out/src/lib.rs", "pub fn found() {}\n");
    let parsed = manifest::parse(
        r#"
[scan]
crates = ["laid-out"]
left_out_traits = []
off_features = []
skipped_modules = []

[inventory]
first_group = 1
last_group = 1
operation_prefix = "operation:"

[[tier]]
name = "unit"
scenarios = ["all"]
"#,
    )
    .expect("a valid map.toml");
    let map = scratch.path().join("packages/demo-suite/coverage");

    let crates = manifest::crates_directory(&map).expect("a map inside a crate");
    assert_eq!(crates, scratch.path().join("packages"));
    parsed
        .verify_crates(&crates)
        .expect("the named crate exists");
    assert!(parsed.verify_crates(&scratch.crates()).is_err());
    let scan = scan(scratch.path(), &crates, &parsed.crates(), &empty_config());
    assert!(scan.problems.is_empty(), "{:?}", scan.problems);
    assert_eq!(
        item(&scan, "laid_out::found").file,
        "packages/laid-out/src/lib.rs"
    );
}

#[test]
fn cargo_roots_name_library_and_binary_targets() {
    let scratch = Scratch::new("roots");
    scratch.write(
        "crates/root-crate/Cargo.toml",
        r#"[package]
name = "root-crate"

[lib]
path = "src/library.rs"

[[bin]]
name = "root-tool"
path = "src/tool.rs"
"#,
    );
    scratch.write(
        "crates/root-crate/src/library.rs",
        "pub fn from_library() {}\n",
    );
    scratch.write("crates/root-crate/src/tool.rs", "fn main() {}\n");
    scratch.write("crates/root-crate/src/main.rs", "fn main() {}\n");
    scratch.write("crates/root-crate/src/bin/extra.rs", "fn main() {}\n");

    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["root-crate"],
        &empty_config(),
    );
    assert!(scan.problems.is_empty(), "{:?}", scan.problems);
    let paths = paths(&scan);
    for expected in [
        "root_crate::from_library",
        "root_tool::main",
        "root_crate::main",
        "extra::main",
    ] {
        assert!(paths.contains(expected), "missing {expected} in {paths:?}");
    }
}

#[test]
fn autobins_false_leaves_only_declared_targets() {
    let scratch = Scratch::new("autobins");
    scratch.write(
        "crates/no-auto/Cargo.toml",
        r#"[package]
name = "no-auto"
autobins = false

[[bin]]
name = "declared-bin"
path = "src/declared.rs"
"#,
    );
    scratch.write("crates/no-auto/src/lib.rs", "pub fn lib_item() {}\n");
    scratch.write("crates/no-auto/src/declared.rs", "fn main() {}\n");
    scratch.write("crates/no-auto/src/main.rs", "fn main() {}\n");
    scratch.write("crates/no-auto/src/bin/ignored.rs", "fn main() {}\n");

    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["no-auto"],
        &empty_config(),
    );
    assert!(scan.problems.is_empty(), "{:?}", scan.problems);
    let paths = paths(&scan);
    assert!(paths.contains("no_auto::lib_item"), "{paths:?}");
    assert!(paths.contains("declared_bin::main"), "{paths:?}");
    assert!(!paths.contains("no_auto::main"), "{paths:?}");
    assert!(!paths.contains("ignored::main"), "{paths:?}");
}

#[test]
fn a_bin_without_a_name_and_a_path_is_a_problem() {
    let scratch = Scratch::new("broken-bin");
    scratch.write(
        "crates/broken/Cargo.toml",
        r#"[package]
name = "broken"

[[bin]]
path = "src/tool.rs"
"#,
    );
    scratch.write("crates/broken/src/lib.rs", "pub fn item() {}\n");
    scratch.write("crates/broken/src/tool.rs", "fn main() {}\n");

    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["broken"],
        &empty_config(),
    );
    assert!(scan.items.is_empty(), "{:?}", scan.items);
    assert_eq!(scan.problems.len(), 1, "{:?}", scan.problems);
    assert!(
        scan.problems[0].starts_with("broken: "),
        "{:?}",
        scan.problems
    );
    assert!(
        reported(&scan, "a [[bin]] without a name and a path"),
        "{:?}",
        scan.problems
    );
}

#[test]
fn the_walk_follows_modules_and_names_items() {
    let scratch = Scratch::new("walk");
    scratch.write(
        "crates/walked-crate/Cargo.toml",
        r#"[package]
name = "walked-crate"
"#,
    );
    scratch.write(
        "crates/walked-crate/src/lib.rs",
        r#"pub mod outer;

mod inline {
    pub fn inside() {}
}

pub const LIMIT: u64 = 1;

pub struct Marker;

mod missing;

#[path = "elsewhere.rs"]
mod elsewhere;

pub mod folder;

macro_rules! declare {
    ($name:ident) => {
        pub fn $name() {}
    };
}

declare!(from_macro);
"#,
    );
    scratch.write(
        "crates/walked-crate/src/outer.rs",
        "pub fn helper() {}\n\npub mod nested;\n",
    );
    scratch.write(
        "crates/walked-crate/src/outer/nested.rs",
        "pub fn deep() {}\n",
    );
    scratch.write(
        "crates/walked-crate/src/folder/mod.rs",
        "pub fn folder_item() {}\n",
    );

    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["walked-crate"],
        &empty_config(),
    );
    assert_eq!(item(&scan, "walked_crate::outer").kind, Kind::Module);
    assert_eq!(
        item(&scan, "walked_crate::outer::helper").kind,
        Kind::Function
    );
    assert_eq!(
        item(&scan, "walked_crate::outer::nested").kind,
        Kind::Module
    );
    assert_eq!(
        item(&scan, "walked_crate::outer::nested::deep").kind,
        Kind::Function
    );
    assert_eq!(item(&scan, "walked_crate::inline").kind, Kind::Module);
    assert_eq!(
        item(&scan, "walked_crate::inline::inside").kind,
        Kind::Function
    );
    assert_eq!(item(&scan, "walked_crate::LIMIT").kind, Kind::Constant);
    assert_eq!(item(&scan, "walked_crate::Marker").kind, Kind::Type);
    assert_eq!(item(&scan, "walked_crate::folder").kind, Kind::Module);
    assert_eq!(
        item(&scan, "walked_crate::folder::folder_item").kind,
        Kind::Function
    );
    assert_eq!(item(&scan, "walked_crate::from_macro").kind, Kind::Function);
    assert_eq!(scan.problems.len(), 2, "{:?}", scan.problems);
    assert!(
        reported(&scan, "no file for module walked_crate::missing"),
        "{:?}",
        scan.problems
    );
    assert!(
        reported(
            &scan,
            "module elsewhere sets #[path = \"elsewhere.rs\"], which names no file"
        ),
        "{:?}",
        scan.problems
    );
}

#[test]
fn a_path_module_is_scanned_under_its_declaration_path() {
    let scratch = Scratch::new("path-module");
    scratch.write(
        "crates/path-crate/Cargo.toml",
        r#"[package]
name = "path-crate"
"#,
    );
    scratch.write(
        "crates/path-crate/src/lib.rs",
        "#[path = \"venue/tree/mod.rs\"]\npub mod tree;\n",
    );
    scratch.write(
        "crates/path-crate/src/venue/tree/mod.rs",
        "pub fn from_path() {}\n\npub mod leaf;\n\n#[path = \"extra/other.rs\"]\npub mod other;\n",
    );
    scratch.write(
        "crates/path-crate/src/venue/tree/leaf.rs",
        "pub fn deep() {}\n",
    );
    scratch.write(
        "crates/path-crate/src/venue/tree/extra/other.rs",
        "pub fn elsewhere() {}\n",
    );

    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["path-crate"],
        &empty_config(),
    );
    assert!(scan.problems.is_empty(), "{:?}", scan.problems);
    assert_eq!(item(&scan, "path_crate::tree").kind, Kind::Module);
    assert_eq!(
        item(&scan, "path_crate::tree::from_path").kind,
        Kind::Function
    );
    assert_eq!(item(&scan, "path_crate::tree::leaf").kind, Kind::Module);
    assert_eq!(
        item(&scan, "path_crate::tree::leaf::deep").kind,
        Kind::Function
    );
    assert_eq!(
        item(&scan, "path_crate::tree::other::elsewhere").kind,
        Kind::Function
    );
}

#[test]
fn a_non_literal_path_is_a_problem() {
    let scratch = Scratch::new("path-nonliteral");
    scratch.write(
        "crates/bad-path/Cargo.toml",
        r#"[package]
name = "bad-path"
"#,
    );
    scratch.write(
        "crates/bad-path/src/lib.rs",
        "const FILE: &str = \"leaf.rs\";\n\n#[path = FILE]\nmod leaf;\n",
    );

    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["bad-path"],
        &empty_config(),
    );
    assert!(
        reported(
            &scan,
            "module leaf sets a #[path] that is not a string literal"
        ),
        "{:?}",
        scan.problems
    );
    assert!(
        paths(&scan).contains("bad_path::FILE"),
        "{:?}",
        paths(&scan)
    );
}

#[test]
fn impl_items_are_named_under_their_type() {
    let scratch = Scratch::new("impls");
    scratch.write(
        "crates/impl-crate/Cargo.toml",
        r#"[package]
name = "impl-crate"
"#,
    );
    scratch.write(
        "crates/impl-crate/src/lib.rs",
        r#"use crate::deep::Shape as Renamed;

pub mod deep;

pub struct Local;

impl Local {
    pub fn method(&self) {}
    pub const K: u8 = 0;
}

impl Renamed {
    pub fn aliased(&self) {}
}

mod inner {
    use super::*;

    impl Local {
        pub fn globbed(&self) {}
    }
}

pub trait Handler {
    fn handle(&self);
}

impl<F: Fn()> Handler for F {
    fn handle(&self) {}
}

pub trait Defaulted {
    fn area(&self) -> u64 {
        0
    }

    fn sides(&self) -> u64;
}

pub struct Own;

impl std::fmt::Display for Own {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Ok(())
    }
}

impl PartialEq for Own {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
"#,
    );
    scratch.write("crates/impl-crate/src/deep.rs", "pub struct Shape;\n");

    let declarations = [];
    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["impl-crate"],
        &config(&declarations, &["Display"], &[], &[]),
    );
    assert!(scan.problems.is_empty(), "{:?}", scan.problems);
    assert_eq!(
        item(&scan, "impl_crate::Local::method").kind,
        Kind::Function
    );
    assert_eq!(item(&scan, "impl_crate::Local::K").kind, Kind::Constant);
    assert_eq!(
        item(&scan, "impl_crate::deep::Shape::aliased").kind,
        Kind::Function
    );
    assert_eq!(
        item(&scan, "impl_crate::Local::globbed").kind,
        Kind::Function
    );
    assert_eq!(
        item(&scan, "impl_crate::Handler::handle").kind,
        Kind::Function
    );
    assert_eq!(
        item(&scan, "impl_crate::Defaulted::area").kind,
        Kind::Function
    );
    assert!(!paths(&scan).contains("impl_crate::Defaulted::sides"));
    let fmt = item(&scan, "impl_crate::Own::fmt");
    assert!(fmt.left_out, "Display's method is left out");
    assert!(!item(&scan, "impl_crate::Own::eq").left_out);
}

#[test]
fn cfg_and_off_feature_gate_the_walk() {
    let scratch = Scratch::new("cfg");
    scratch.write(
        "crates/cfg-crate/Cargo.toml",
        r#"[package]
name = "cfg-crate"
"#,
    );
    scratch.write(
        "crates/cfg-crate/src/lib.rs",
        r#"#[cfg(test)]
pub fn only_test() {}

#[cfg(feature = "suite")]
pub fn seam() {}

#[cfg(not(feature = "suite"))]
pub fn outside() {}

#[cfg(any(test, feature = "suite"))]
pub fn gated() {}

#[cfg(not(test))]
pub fn production() {}

#[cfg(not(unix))]
pub fn platform() {}

#[test]
fn case() {}

pub fn ordinary() {}
"#,
    );

    let declarations = [];
    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["cfg-crate"],
        &config(&declarations, &[], &["suite"], &[]),
    );
    assert!(scan.problems.is_empty(), "{:?}", scan.problems);
    let paths = paths(&scan);
    for expected in ["ordinary", "outside", "production", "platform"] {
        let path = format!("cfg_crate::{expected}");
        assert!(paths.contains(path.as_str()), "missing {path} in {paths:?}");
    }
    for absent in [
        "cfg_crate::only_test",
        "cfg_crate::seam",
        "cfg_crate::gated",
        "cfg_crate::case",
    ] {
        assert!(!paths.contains(absent), "{absent} was scanned: {paths:?}");
    }
}

#[test]
fn declarations_are_named_by_prefix_and_class() {
    const DECLARATIONS: [Declaration; 1] = [Declaration {
        call: ("Operation", "new"),
        prefix: "operation:",
        class_argument: Some(1),
    }];
    let scratch = Scratch::new("declarations");
    scratch.write(
        "crates/declared-crate/Cargo.toml",
        r#"[package]
name = "declared-crate"
"#,
    );
    scratch.write(
        "crates/declared-crate/src/lib.rs",
        r#"pub fn body() {
    let _ = Operation::new("body.item", Deadline::Payload);
}

pub fn nested() {
    fn inner() {
        let _ = Operation::new("nested.item", Deadline::Payload);
    }
    inner();
}

pub const CONST: Operation = Operation::new("const.item", Deadline::Payload);

pub static STATIC: Operation = Operation::new("static.item", Deadline::Payload);

pub fn macros() {
    let _ = vec![Operation::new("macro.item", Deadline::Payload)];
    let _ = vec![Operation::new];
}

pub fn nameless() {
    let _ = Operation::new(NAME, Deadline::Payload);
}

pub fn uncalled() {
    let _ = Operation::new;
}
"#,
    );

    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["declared-crate"],
        &config(&DECLARATIONS, &[], &[], &[]),
    );
    for name in [
        "operation:body.item",
        "operation:nested.item",
        "operation:const.item",
        "operation:static.item",
        "operation:macro.item",
    ] {
        let declared = item(&scan, name);
        assert_eq!(declared.kind, Kind::Declared);
        assert_eq!(declared.class.as_deref(), Some("Payload"));
    }
    assert!(
        !paths(&scan).contains("declared_crate::nested::inner"),
        "a nested function is part of its function"
    );
    assert_eq!(scan.problems.len(), 3, "{:?}", scan.problems);
    assert!(
        reported(
            &scan,
            "Operation::new whose name argument is not a string literal"
        ),
        "{:?}",
        scan.problems
    );
    assert!(
        reported(&scan, "Operation::new the scan cannot read as a call"),
        "{:?}",
        scan.problems
    );
}

#[test]
fn skipped_modules_are_neither_entered_nor_named() {
    let scratch = Scratch::new("skipped");
    scratch.write(
        "crates/skipped-crate/Cargo.toml",
        r#"[package]
name = "skipped-crate"
"#,
    );
    scratch.write(
        "crates/skipped-crate/src/lib.rs",
        "pub mod hidden;\n\npub mod open;\n",
    );
    scratch.write("crates/skipped-crate/src/hidden.rs", "pub fn inside() {}\n");
    scratch.write("crates/skipped-crate/src/open.rs", "pub fn inside() {}\n");

    let declarations = [];
    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["skipped-crate"],
        &config(&declarations, &[], &[], &["skipped_crate::hidden"]),
    );
    assert!(scan.problems.is_empty(), "{:?}", scan.problems);
    let paths = paths(&scan);
    assert!(!paths.contains("skipped_crate::hidden"), "{paths:?}");
    assert!(
        !paths.contains("skipped_crate::hidden::inside"),
        "{paths:?}"
    );
    assert!(paths.contains("skipped_crate::open::inside"), "{paths:?}");
}

#[test]
fn aliases_are_recorded_and_resolved() {
    let scratch = Scratch::new("aliases");
    scratch.write(
        "crates/alias-crate/Cargo.toml",
        r#"[package]
name = "alias-crate"
"#,
    );
    scratch.write(
        "crates/alias-crate/src/lib.rs",
        "pub mod deep;\n\npub use crate::deep::Thing as Alias;\n",
    );
    scratch.write("crates/alias-crate/src/deep.rs", "pub struct Thing;\n");

    let scan = scan(
        scratch.path(),
        &scratch.crates(),
        &["alias-crate"],
        &empty_config(),
    );
    assert!(scan.problems.is_empty(), "{:?}", scan.problems);
    assert_eq!(scan.aliases.len(), 1, "{:?}", scan.aliases);
    assert_eq!(scan.aliases[0].path, "alias_crate::Alias");
    assert_eq!(scan.aliases[0].target, "alias_crate::deep::Thing");
    assert!(scan.paths().contains("alias_crate::Alias"));
    assert_eq!(
        scan.resolve_alias("alias_crate::Alias"),
        "alias_crate::deep::Thing"
    );
    assert_eq!(
        scan.resolve_alias("alias_crate::deep::Thing"),
        "alias_crate::deep::Thing"
    );
}
