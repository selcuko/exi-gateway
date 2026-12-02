//! The functions and enum variants one file declares, for a claim that names
//! a function in another suite.
//!
//! Unlike the scan, this reader parses one file on its own and follows no
//! module declaration: a claim names the file that declares the item.

use std::path::Path;

use super::Declared;

/// What one file declares, at any depth, test functions included.
pub(crate) fn declared(path: &Path) -> Result<Declared, String> {
    let text =
        std::fs::read_to_string(path).map_err(|error| format!("{}: {error}", path.display()))?;
    let parsed = syn::parse_file(&text).map_err(|error| format!("{}: {error}", path.display()))?;
    let mut declared = Declared::default();
    declared_items(&parsed.items, &mut declared);
    Ok(declared)
}

fn declared_items(items: &[syn::Item], declared: &mut Declared) {
    for item in items {
        match item {
            syn::Item::Fn(function) => {
                declared.functions.insert(function.sig.ident.to_string());
            }
            syn::Item::Enum(item) => {
                for variant in &item.variants {
                    declared
                        .variants
                        .insert(format!("{}::{}", item.ident, variant.ident));
                }
            }
            syn::Item::Impl(item) => {
                let owner = type_path(&item.self_ty)
                    .and_then(|path| path.last().cloned())
                    .unwrap_or_default();
                for member in &item.items {
                    if let syn::ImplItem::Fn(function) = member {
                        declared
                            .functions
                            .insert(format!("{owner}::{}", function.sig.ident));
                    }
                }
            }
            syn::Item::Mod(module) => {
                if let Some((_, content)) = &module.content {
                    declared_items(content, declared);
                }
            }
            _ => {}
        }
    }
}

/// The path segments of an impl block's type, through references and groups
/// and without generics.
pub(crate) fn type_path(ty: &syn::Type) -> Option<Vec<String>> {
    match ty {
        syn::Type::Path(path) => {
            let segments: Vec<String> = path
                .path
                .segments
                .iter()
                .map(|segment| segment.ident.to_string())
                .collect();
            (!segments.is_empty()).then_some(segments)
        }
        syn::Type::Reference(reference) => type_path(&reference.elem),
        syn::Type::Paren(inner) => type_path(&inner.elem),
        syn::Type::Group(inner) => type_path(&inner.elem),
        _ => None,
    }
}
