//! The extraction the scan's module walk calls: cfg exclusion, declared
//! calls, `use` resolution and aliases.
//!
//! The walk itself is a separate change, so the library has no caller for
//! these modules yet and its own build cannot reach them. The test compiles
//! the same files the library compiles and judges their rules directly against
//! a small temporary crate.

use std::collections::BTreeSet;

// The included modules resolve these through `super`, as they do under
// `source`; the test body uses only some of them.
#[allow(unused_imports)]
use exi_test::source::{relative, Alias, Config, Declaration, Item, Kind, Reexport, Scan};

#[path = "../src/source/cfg.rs"]
mod cfg;
#[path = "../src/source/declaration.rs"]
mod declaration;
#[path = "../src/source/uses.rs"]
mod uses;

fn item(source: &str) -> syn::Item {
    syn::parse_str(source).expect("a fixture item")
}

fn items(source: &str) -> Vec<syn::Item> {
    syn::parse_file(source).expect("a fixture file").items
}

const OFF_FEATURES: [&str; 1] = ["suite"];

#[test]
fn attributes_states_the_scan_input() {
    for (source, count) in [
        ("fn f() {}", 0),
        ("#[test] fn f() {}", 1),
        ("#[cfg(test)] #[inline] fn f() {}", 2),
        ("#[cfg(test)] mod module { }", 1),
        ("#[cfg(unix)] use crate::inner::Thing;", 1),
    ] {
        let item = item(source);
        assert_eq!(cfg::attributes(&item).len(), count, "{source}");
    }
}

#[test]
fn test_detection_reads_the_last_attribute_segment() {
    for source in [
        "#[test] fn f() {}",
        "#[tokio::test] async fn f() {}",
        "#[rstest::test] fn f() {}",
    ] {
        let item = item(source);
        assert!(cfg::is_test(cfg::attributes(&item)), "{source}");
    }
    for source in [
        "fn f() {}",
        "#[cfg(test)] fn f() {}",
        "#[cfg_attr(test, ignore)] fn f() {}",
        "#[inline] fn f() {}",
    ] {
        let item = item(source);
        assert!(!cfg::is_test(cfg::attributes(&item)), "{source}");
    }
}

#[test]
fn compiled_follows_test_and_off_features() {
    let off = OFF_FEATURES;
    let cases = [
        // No condition is known to fail: a production build compiles it.
        ("fn f() {}", true),
        ("#[test] fn f() {}", true),
        ("#[inline] fn f() {}", true),
        ("#[cfg_attr(test, allow(dead_code))] fn f() {}", true),
        // `test` is unset.
        ("#[cfg(test)] fn f() {}", false),
        ("#[cfg(not(test))] fn f() {}", true),
        // A suite's off-feature is off.
        ("#[cfg(feature = \"suite\")] fn f() {}", false),
        ("#[cfg(not(feature = \"suite\"))] fn f() {}", true),
        ("#[cfg(feature = \"other\")] fn f() {}", true),
        // `all` and `any`, with a known and an unknown arm.
        ("#[cfg(all(test, unix))] fn f() {}", false),
        ("#[cfg(all(not(test), unix))] fn f() {}", true),
        ("#[cfg(all(feature = \"suite\", unix))] fn f() {}", false),
        ("#[cfg(any(test, unix))] fn f() {}", true),
        ("#[cfg(any(feature = \"suite\", test))] fn f() {}", false),
        // A condition they do not decide counts as compiled.
        ("#[cfg(unix)] fn f() {}", true),
        ("#[cfg(not(unix))] fn f() {}", true),
        ("#[cfg(bogus)] fn f() {}", true),
        ("#[cfg(bogus(value))] fn f() {}", true),
        // Every `cfg` attribute must hold.
        ("#[cfg(test)] #[cfg(unix)] fn f() {}", false),
        ("#[cfg(not(test))] #[cfg(unix)] fn f() {}", true),
        // `all()` holds and `any()` does not.
        ("#[cfg(all())] fn f() {}", true),
        ("#[cfg(any())] fn f() {}", false),
    ];
    for (source, expected) in cases {
        let item = item(source);
        assert_eq!(
            cfg::compiled(cfg::attributes(&item), &off),
            expected,
            "{source}"
        );
    }
}

#[test]
fn compiled_reads_the_features_it_is_given() {
    let item = item("#[cfg(feature = \"suite\")] fn f() {}");
    assert!(!cfg::compiled(cfg::attributes(&item), &["suite"]));
    assert!(cfg::compiled(cfg::attributes(&item), &[]));
}

const DECLARATIONS: [Declaration; 1] = [Declaration {
    call: ("Operation", "new"),
    prefix: "operation:",
    class_argument: Some(1),
}];

const CONFIG: Config<'static> = Config {
    left_out_traits: &[],
    off_features: &OFF_FEATURES,
    skipped_modules: &[],
    declarations: &DECLARATIONS,
};

const FILE: &str = "src/lib.rs";

const DECLARED: &str = r#"
pub const DIRECT: Operation = Operation::new("direct", Deadline::Payload);

pub static STATIC: Operation = Operation::new("static", Deadline::Payload);

pub fn calls() {
    let _ = Operation::new("call", Deadline::Payload);
    let _ = Operation::new("noclass", deadline());
    let _ = Operation::new(NAME, Deadline::Payload);
    let _ = Operation::new;
    let _ = wrap(Operation::new("argument", Deadline::Payload));
    let _ = Other::new("ignored", Deadline::Payload);
    #[cfg(test)]
    fn test_only() {
        let _ = Operation::new("test-only", Deadline::Payload);
    }
    #[cfg(feature = "suite")]
    fn suite_only() {
        let _ = Operation::new("suite-only", Deadline::Payload);
    }
    #[cfg(unix)]
    fn platform() {
        let _ = Operation::new("platform", Deadline::Payload);
    }
    fn nested() {
        let _ = Operation::new("nested", Deadline::Payload);
    }
    let _ = vec![Operation::new("macro", Deadline::Payload)];
    let _ = vec![Operation::new];
}

pub trait Build {
    fn make() -> Operation {
        Operation::new("trait", Deadline::Payload)
    }
}

pub struct Holder;

impl Holder {
    pub fn build() -> Operation {
        Operation::new("method", Deadline::Payload)
    }

    const MADE: Operation = Operation::new("method-const", Deadline::Payload);
}
"#;

fn scan(source: &str) -> Scan {
    let parsed = syn::parse_file(source).expect("a fixture file");
    let mut scan = Scan::default();
    for item in &parsed.items {
        match item {
            syn::Item::Fn(function) => {
                declaration::block(&mut scan, &CONFIG, &function.block, FILE);
            }
            syn::Item::Const(constant) => {
                declaration::expression(&mut scan, &CONFIG, &constant.expr, FILE);
            }
            syn::Item::Static(item) => {
                declaration::expression(&mut scan, &CONFIG, &item.expr, FILE);
            }
            syn::Item::Trait(item) => {
                for member in &item.items {
                    declaration::trait_item(&mut scan, &CONFIG, member, FILE);
                }
            }
            syn::Item::Impl(item) => {
                for member in &item.items {
                    declaration::impl_item(&mut scan, &CONFIG, member, FILE);
                }
            }
            syn::Item::Macro(item) => {
                declaration::macro_body(&mut scan, &CONFIG, &item.mac, FILE);
            }
            _ => {}
        }
    }
    scan
}

#[test]
fn declarations_are_found_in_expressions_nested_items_and_macros() {
    let scan = scan(DECLARED);
    let found: Vec<(&str, Option<&str>)> = scan
        .items
        .iter()
        .map(|item| (item.path.as_str(), item.class.as_deref()))
        .collect();
    assert_eq!(
        found,
        vec![
            ("operation:direct", Some("Payload")),
            ("operation:static", Some("Payload")),
            ("operation:call", Some("Payload")),
            ("operation:noclass", None),
            ("operation:argument", Some("Payload")),
            ("operation:platform", Some("Payload")),
            ("operation:nested", Some("Payload")),
            ("operation:macro", Some("Payload")),
            ("operation:trait", Some("Payload")),
            ("operation:method", Some("Payload")),
            ("operation:method-const", Some("Payload")),
        ]
    );
    for item in &scan.items {
        assert_eq!(item.kind, Kind::Declared);
        assert_eq!(item.file, FILE);
        assert!(!item.left_out);
    }
    assert_eq!(
        scan.problems,
        vec![
            "src/lib.rs: Operation::new whose name argument is not a string literal",
            "src/lib.rs: Operation::new the scan cannot read as a call",
            "src/lib.rs: Operation::new the scan cannot read as a call",
        ]
    );
}

#[test]
fn a_declaration_without_a_class_argument_records_no_class() {
    const PLAIN: [Declaration; 1] = [Declaration {
        call: ("Operation", "new"),
        prefix: "operation:",
        class_argument: None,
    }];
    let config = Config {
        declarations: &PLAIN,
        ..CONFIG
    };
    let parsed =
        syn::parse_file("pub fn f() { let _ = Operation::new(\"plain\", Deadline::Payload); }")
            .expect("a fixture file");
    let syn::Item::Fn(function) = &parsed.items[0] else {
        panic!("a function");
    };
    let mut scan = Scan::default();
    declaration::block(&mut scan, &config, &function.block, FILE);
    assert_eq!(scan.items.len(), 1);
    assert_eq!(scan.items[0].path, "operation:plain");
    assert_eq!(scan.items[0].class, None);
}

#[test]
fn every_configured_declaration_uses_its_own_prefix() {
    const TWO: [Declaration; 2] = [
        Declaration {
            call: ("Operation", "new"),
            prefix: "operation:",
            class_argument: Some(1),
        },
        Declaration {
            call: ("Marker", "mark"),
            prefix: "marker:",
            class_argument: None,
        },
    ];
    let config = Config {
        declarations: &TWO,
        ..CONFIG
    };
    let parsed = syn::parse_file(
        r#"
pub fn f() {
    Marker::mark("one");
    let _ = Operation::new("two", Deadline::Payload);
}
"#,
    )
    .expect("a fixture file");
    let syn::Item::Fn(function) = &parsed.items[0] else {
        panic!("a function");
    };
    let mut scan = Scan::default();
    declaration::block(&mut scan, &config, &function.block, FILE);
    assert_eq!(scan.problems, Vec::<String>::new());
    let found: Vec<(&str, Option<&str>)> = scan
        .items
        .iter()
        .map(|item| (item.path.as_str(), item.class.as_deref()))
        .collect();
    assert_eq!(
        found,
        vec![("marker:one", None), ("operation:two", Some("Payload"))]
    );
}

const MACROS: &str = r#"
macro_rules! make {
    ($name:ident) => {
        fn $name() {}
    };
    ($name:ident, $kind:ident) => {
        mod $name {}
    };
}

macro_rules! value {
    ($expression:expr) => {
        $expression
    };
}
"#;

const INVOCATIONS: &str = r#"
make!(alpha);
make!(beta, ignored);
value!(picked);
"#;

#[test]
fn a_local_macro_that_declares_a_function_is_named_by_its_invocations() {
    let macros = declaration::function_macros(&items(MACROS));
    assert_eq!(macros, BTreeSet::from(["make".to_owned()]));
    let found: Vec<Option<String>> = items(INVOCATIONS)
        .iter()
        .filter_map(|item| match item {
            syn::Item::Macro(item) => Some(declaration::macro_function(item, &macros)),
            _ => None,
        })
        .collect();
    assert_eq!(
        found,
        vec![Some("alpha".to_owned()), Some("beta".to_owned()), None]
    );
}

#[test]
fn a_macro_definition_declares_no_function_by_its_own_ident() {
    let macros = declaration::function_macros(&items(MACROS));
    let defined: Vec<Option<String>> = items(MACROS)
        .iter()
        .filter_map(|item| match item {
            syn::Item::Macro(item) => Some(declaration::macro_function(item, &macros)),
            _ => None,
        })
        .collect();
    assert_eq!(defined, vec![None, None]);
}

const CRATES: [&str; 2] = ["demo-store", "demo-book"];

fn module() -> Vec<String> {
    vec!["demo_store".to_owned(), "imports".to_owned()]
}

#[test]
fn absolute_paths_start_from_the_module_that_declares_them() {
    let module = module();
    let local = BTreeSet::from(["rows".to_owned()]);
    let cases = [
        (
            "crate::report::summarize",
            Some("demo_store::report::summarize"),
        ),
        ("self::rows::Row", Some("demo_store::imports::rows::Row")),
        (
            "super::report::summarize",
            Some("demo_store::report::summarize"),
        ),
        ("rows::Row", Some("demo_store::imports::rows::Row")),
        (
            "demo_store::report::summarize",
            Some("demo_store::report::summarize"),
        ),
        (
            "demo_book::depth::Snapshot",
            Some("demo_book::depth::Snapshot"),
        ),
        ("std::fmt::Display", None),
        ("other::Thing", None),
    ];
    for (path, expected) in cases {
        assert_eq!(
            uses::absolute(&module, &local, path, &CRATES),
            expected.map(str::to_owned),
            "{path}"
        );
    }
}

#[test]
fn absolute_paths_follow_every_super() {
    let module = vec![
        "demo_store".to_owned(),
        "imports".to_owned(),
        "rest".to_owned(),
    ];
    let local = BTreeSet::new();
    assert_eq!(
        uses::absolute(&module, &local, "super::super::report", &CRATES),
        Some("demo_store::report".to_owned())
    );
    assert_eq!(
        uses::absolute(&module, &local, "super::page::Page", &CRATES),
        Some("demo_store::imports::page::Page".to_owned())
    );
}

#[test]
fn use_trees_flatten_into_names_and_globs() {
    let item: syn::ItemUse =
        syn::parse_str("use crate::a::{B, c::D, E as F, G::*};").expect("a use item");
    let mut found = Vec::new();
    uses::use_paths(&item.tree, &mut Vec::new(), &mut found);
    assert_eq!(
        found,
        vec![
            ("B".to_owned(), "crate::a::B".to_owned()),
            ("D".to_owned(), "crate::a::c::D".to_owned()),
            ("F".to_owned(), "crate::a::E".to_owned()),
        ]
    );
    let mut globs = Vec::new();
    uses::use_globs(&item.tree, &mut Vec::new(), &mut globs);
    assert_eq!(globs, vec!["crate::a::G".to_owned()]);
}

#[test]
fn a_scope_names_where_an_impl_type_may_be_declared() {
    let module = module();
    let local = BTreeSet::from(["types".to_owned()]);
    let parsed = items(
        r#"
use crate::inner::Thing;
use crate::glob::*;
#[cfg(test)]
use crate::test_only::Hidden;
"#,
    );
    let scope = uses::Scope::of(&parsed, &module, &local, &CRATES, &OFF_FEATURES);
    assert_eq!(
        scope.owners(&module, &local, &["Thing".to_owned()]),
        vec![
            "demo_store::inner::Thing".to_owned(),
            "demo_store::imports::Thing".to_owned(),
            "demo_store::glob::Thing".to_owned(),
        ]
    );
    assert_eq!(
        scope.owners(
            &module,
            &local,
            &["crate".to_owned(), "inner".to_owned(), "Thing".to_owned()]
        ),
        vec!["demo_store::inner::Thing".to_owned()]
    );
    assert_eq!(
        scope.owners(&module, &local, &["types".to_owned(), "Thing".to_owned()]),
        vec!["demo_store::imports::types::Thing".to_owned()]
    );
    assert_eq!(
        scope.owners(&module, &local, &["Hidden".to_owned()]),
        vec![
            "demo_store::imports::Hidden".to_owned(),
            "demo_store::glob::Hidden".to_owned(),
        ]
    );
}

#[test]
fn aliases_are_the_non_private_uses_that_resolve() {
    let module = module();
    let local = BTreeSet::new();
    let parsed = items(
        r#"
pub use crate::inner::Thing;
use crate::inner::Private;
#[cfg(test)]
pub use crate::inner::TestOnly;
#[cfg(feature = "suite")]
pub use crate::inner::SuiteOnly;
pub use crate::inner::{A, B as C};
pub use self::local::Local;
pub use demo_book::depth::Snapshot;
pub use std::fmt::Display;
"#,
    );
    let aliases = uses::aliases(&parsed, &module, &local, &CRATES, &OFF_FEATURES);
    let found: Vec<(&str, &str)> = aliases
        .iter()
        .map(|alias| (alias.path.as_str(), alias.target.as_str()))
        .collect();
    assert_eq!(
        found,
        vec![
            ("demo_store::imports::Thing", "demo_store::inner::Thing"),
            ("demo_store::imports::A", "demo_store::inner::A"),
            ("demo_store::imports::C", "demo_store::inner::B"),
            (
                "demo_store::imports::Local",
                "demo_store::imports::local::Local"
            ),
            (
                "demo_store::imports::Snapshot",
                "demo_book::depth::Snapshot"
            ),
        ]
    );
}

#[test]
fn pub_uses_reads_inline_and_file_modules() {
    let directory = std::env::temp_dir().join(format!(
        "exi-test-source-extraction-{}-pub-uses",
        std::process::id()
    ));
    let scratch = exi_test::temp::Scratch::create(directory).expect("a scratch directory");
    let seam = scratch.path().join("crates/demo-lib/src/seam");
    std::fs::create_dir_all(&seam).expect("the seam directory");
    std::fs::write(
        seam.join("mod.rs"),
        "mod inline {\n    pub use crate::inner::Alpha;\n}\n\nmod file;\n\npub use crate::inner::Beta;\n",
    )
    .expect("the seam entry");
    std::fs::write(seam.join("file.rs"), "pub use crate::inner::Gamma as G;\n")
        .expect("the seam file");
    let exports = uses::pub_uses(scratch.path(), "demo_lib", &seam).expect("a readable seam");
    let targets: Vec<&str> = exports
        .iter()
        .map(|export| export.target.as_str())
        .collect();
    assert_eq!(
        targets,
        vec![
            "demo_lib::inner::Alpha",
            "demo_lib::inner::Gamma",
            "demo_lib::inner::Beta",
        ]
    );
}
