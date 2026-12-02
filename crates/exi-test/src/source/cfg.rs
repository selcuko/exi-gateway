//! Whether the scan compiles an item: `cfg(test)`, an off-feature and test
//! functions.
//!
//! The scan reads a production build: `test` is unset, and a suite's
//! `off_features` are off. An item under any other condition, such as a
//! platform's or its negation, counts as compiled, so both arms of a platform
//! `cfg` are scanned.

/// An item's attributes, through the item kinds the scan walks.
pub(crate) fn attributes(item: &syn::Item) -> &[syn::Attribute] {
    match item {
        syn::Item::Const(item) => &item.attrs,
        syn::Item::Enum(item) => &item.attrs,
        syn::Item::Fn(item) => &item.attrs,
        syn::Item::Impl(item) => &item.attrs,
        syn::Item::Macro(item) => &item.attrs,
        syn::Item::Mod(item) => &item.attrs,
        syn::Item::Static(item) => &item.attrs,
        syn::Item::Struct(item) => &item.attrs,
        syn::Item::Trait(item) => &item.attrs,
        syn::Item::Type(item) => &item.attrs,
        syn::Item::Union(item) => &item.attrs,
        syn::Item::Use(item) => &item.attrs,
        _ => &[],
    }
}

/// Whether a test attribute marks the function: `#[test]` or a runtime's
/// `#[…::test]`.
pub(crate) fn is_test(attributes: &[syn::Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        attribute
            .path()
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "test")
    })
}

/// Whether an item is compiled in a production build: no `cfg` on it is known
/// to fail there. A condition is known only where `test`, which is unset, and
/// a feature in `off_features`, which the build leaves off, decide it; an item
/// under a condition they do not decide counts as compiled.
pub(crate) fn compiled(attributes: &[syn::Attribute], off_features: &[&str]) -> bool {
    attributes
        .iter()
        .filter(|attribute| attribute.path().is_ident("cfg"))
        .all(|attribute| {
            attribute
                .parse_args::<syn::Meta>()
                .ok()
                .and_then(|meta| holds(&meta, off_features))
                != Some(false)
        })
}

/// Whether a `cfg` condition holds in a production build, or `None` where that
/// is unknown.
fn holds(meta: &syn::Meta, off_features: &[&str]) -> Option<bool> {
    match meta {
        syn::Meta::Path(path) if path.is_ident("test") => Some(false),
        syn::Meta::NameValue(pair) if off_feature(pair, off_features) => Some(false),
        syn::Meta::List(list) => {
            let nested = list
                .parse_args_with(
                    syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
                )
                .ok()?;
            let values: Vec<Option<bool>> = nested
                .iter()
                .map(|meta| holds(meta, off_features))
                .collect();
            if list.path.is_ident("not") {
                match values.as_slice() {
                    [value] => value.map(|value| !value),
                    _ => None,
                }
            } else if list.path.is_ident("all") {
                if values.contains(&Some(false)) {
                    Some(false)
                } else {
                    values.iter().all(Option::is_some).then_some(true)
                }
            } else if list.path.is_ident("any") {
                if values.contains(&Some(true)) {
                    Some(true)
                } else {
                    values
                        .iter()
                        .all(|value| *value == Some(false))
                        .then_some(false)
                }
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Whether a name-value meta is `feature = "<off_feature>"`.
fn off_feature(pair: &syn::MetaNameValue, off_features: &[&str]) -> bool {
    if !pair.path.is_ident("feature") {
        return false;
    }
    let syn::Expr::Lit(syn::ExprLit {
        lit: syn::Lit::Str(value),
        ..
    }) = &pair.value
    else {
        return false;
    };
    off_features.iter().any(|off| value.value() == *off)
}
