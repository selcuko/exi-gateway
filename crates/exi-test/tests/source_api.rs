//! The scan's public extraction: a suite seam's `pub use` targets and the
//! declarations of one file, judged on a small temporary crate.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

use exi_test::source::{declared, pub_uses, relative, Alias, Declared, Item, Kind, Reexport, Scan};
use exi_test::temp::Scratch;

fn scratch(name: &str) -> Scratch {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let count = NEXT.fetch_add(1, Ordering::Relaxed);
    let directory = std::env::temp_dir().join(format!(
        "exi-test-source-{}-{count}-{name}",
        std::process::id()
    ));
    Scratch::create(directory).expect("scratch directory")
}

fn write(root: &Path, path: &str, text: &str) {
    let path = root.join(path);
    std::fs::create_dir_all(path.parent().expect("a parent directory")).expect("fixture directory");
    std::fs::write(&path, text).expect("fixture file");
}

const MANIFEST: &str = r#"
[package]
name = "seam-lib"
version = "0.1.0"
edition = "2021"
"#;

const SEAM: &str = r#"
mod inline {
    pub use crate::inner::Alpha;
}

mod file;

pub use crate::inner::{Delta, Epsilon as E};

use crate::inner::Private;

pub use other_crate::Thing;

pub(crate) use crate::inner::CrateVisible;
"#;

const SEAM_FILE: &str = r#"
pub use crate::inner::Beta;
pub use crate::inner::Gamma as Renamed;

use crate::inner::NotPublic;
"#;

#[test]
fn pub_uses_reads_the_seam_directory() {
    let scratch = scratch("pub-uses");
    let root = scratch.path();
    write(root, "crates/seam-lib/Cargo.toml", MANIFEST);
    write(root, "crates/seam-lib/src/seam/mod.rs", SEAM);
    write(root, "crates/seam-lib/src/seam/file.rs", SEAM_FILE);
    let directory = root.join("crates/seam-lib/src/seam");

    let expected = vec![
        Reexport {
            file: "crates/seam-lib/src/seam/mod.rs".to_owned(),
            target: "seam_lib::inner::Alpha".to_owned(),
        },
        Reexport {
            file: "crates/seam-lib/src/seam/file.rs".to_owned(),
            target: "seam_lib::inner::Beta".to_owned(),
        },
        Reexport {
            file: "crates/seam-lib/src/seam/file.rs".to_owned(),
            target: "seam_lib::inner::Gamma".to_owned(),
        },
        Reexport {
            file: "crates/seam-lib/src/seam/mod.rs".to_owned(),
            target: "seam_lib::inner::Delta".to_owned(),
        },
        Reexport {
            file: "crates/seam-lib/src/seam/mod.rs".to_owned(),
            target: "seam_lib::inner::Epsilon".to_owned(),
        },
        Reexport {
            file: "crates/seam-lib/src/seam/mod.rs".to_owned(),
            target: "seam_lib::inner::CrateVisible".to_owned(),
        },
    ];
    assert_eq!(pub_uses(root, "seam_lib", &directory), Ok(expected));
}

#[test]
fn pub_uses_names_the_target_under_the_crate_it_is_given() {
    let scratch = scratch("pub-uses-name");
    let root = scratch.path();
    write(
        root,
        "crates/seam-lib/src/seam/mod.rs",
        "pub use crate::inner::Alpha;\n",
    );
    let directory = root.join("crates/seam-lib/src/seam");
    let expected = vec![Reexport {
        file: "crates/seam-lib/src/seam/mod.rs".to_owned(),
        target: "other_lib::inner::Alpha".to_owned(),
    }];
    assert_eq!(pub_uses(root, "other_lib", &directory), Ok(expected));
}

#[test]
fn pub_uses_reports_a_module_with_no_file() {
    let scratch = scratch("pub-uses-missing");
    let root = scratch.path();
    write(root, "crates/seam-lib/src/seam/mod.rs", "mod folder;\n");
    write(
        root,
        "crates/seam-lib/src/seam/folder/mod.rs",
        "pub use crate::inner::Alpha;\n",
    );
    let directory = root.join("crates/seam-lib/src/seam");
    let error = pub_uses(root, "seam_lib", &directory).expect_err("a module with no file");
    assert_eq!(
        relative(root, &directory.join("folder.rs")),
        "crates/seam-lib/src/seam/folder.rs"
    );
    assert!(
        error.contains("crates/seam-lib/src/seam/folder.rs"),
        "{error}"
    );
}

#[test]
fn pub_uses_reports_a_missing_entry() {
    let scratch = scratch("pub-uses-entry");
    let root = scratch.path();
    let directory = root.join("crates/seam-lib/src/seam");
    std::fs::create_dir_all(&directory).expect("fixture directory");
    let error = pub_uses(root, "seam_lib", &directory).expect_err("a missing entry");
    assert!(error.contains("crates/seam-lib/src/seam/mod.rs"), "{error}");
}

const DECLARATIONS: &str = r#"
pub fn free() {}

fn helper() {}

#[test]
fn test_only() {}

pub enum Kind {
    Alpha,
    Beta(u8),
}

pub mod nested {
    pub fn nested_fn() {}

    pub enum Inner {
        One,
    }
}

pub struct Thing;

impl Thing {
    pub fn method(&self) {}

    fn private(&self) {}
}

impl std::fmt::Display for Thing {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("thing")
    }
}
"#;

#[test]
fn declared_reads_functions_and_variants() {
    let scratch = scratch("declared");
    let root = scratch.path();
    write(root, "crates/seam-lib/src/lib.rs", DECLARATIONS);

    let units = declared(&root.join("crates/seam-lib/src/lib.rs")).expect("a readable file");
    let expected_functions: BTreeSet<String> = [
        "free",
        "helper",
        "test_only",
        "nested_fn",
        "Thing::method",
        "Thing::private",
        "Thing::fmt",
    ]
    .map(str::to_owned)
    .into();
    let expected_variants: BTreeSet<String> = ["Kind::Alpha", "Kind::Beta", "Inner::One"]
        .map(str::to_owned)
        .into();
    assert_eq!(
        units,
        Declared {
            functions: expected_functions,
            variants: expected_variants,
        }
    );
}

#[test]
fn declared_reports_a_missing_file() {
    let scratch = scratch("declared-missing");
    let root = scratch.path();
    let error = declared(&root.join("crates/seam-lib/src/missing.rs")).expect_err("a missing file");
    assert!(error.contains("src/missing.rs"), "{error}");
}

#[test]
fn scan_paths_hold_aliases_and_items() {
    let scan = Scan {
        items: vec![Item {
            path: "seam_lib::free".to_owned(),
            kind: Kind::Function,
            file: "crates/seam-lib/src/lib.rs".to_owned(),
            left_out: false,
            class: None,
        }],
        aliases: vec![Alias {
            path: "seam_lib::imports::Alias".to_owned(),
            target: "seam_lib::inner::Target".to_owned(),
        }],
        problems: Vec::new(),
    };
    assert_eq!(
        scan.paths(),
        BTreeSet::from(["seam_lib::free", "seam_lib::imports::Alias"])
    );
    assert_eq!(
        scan.resolve_alias("seam_lib::imports::Alias"),
        "seam_lib::inner::Target"
    );
    assert_eq!(scan.resolve_alias("seam_lib::free"), "seam_lib::free");
}
