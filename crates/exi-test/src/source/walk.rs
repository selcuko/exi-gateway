//! The module walk: a crate's Cargo roots to the items a coverage map names.
//!
//! The walk parses each root with `syn` and follows `mod` declarations, so it
//! sees exactly the modules the compiler builds. A `#[path = "…"]` module
//! resolves its literal from the declaring file's directory, scans the
//! resolved file as the module and keeps the declaration path; that module's
//! own children resolve from the resolved file's directory. A non-literal or
//! missing `#[path]` is a scan problem. It names every item by its
//! path: a free function or constant by its module path, a method by its type's
//! path where the type is declared, a blanket implementation's method by its
//! trait's path, and a declared call as the prefix its suite config states plus
//! the call's first argument.
//!
//! Items under `#[cfg(test)]`, test functions and modules the suite skips are
//! left out, as are features the suite states a production build does not
//! enable. An item under a `cfg` those do not decide, such as a platform's, is
//! scanned whichever arm it is on. This module holds no suite constant: a
//! [`Config`] supplies every suite fact.
//!
//! A declared call is recognized in any expression, nested item or macro body
//! by the type and function the suite names, and its first argument must be a
//! string literal. A path to the call that is not called, or a call whose first
//! argument is not a literal, is a problem.

use super::cargo;
use super::cfg::{attributes, compiled, is_test};
use super::declaration;
use super::declared::type_path;
use super::uses::{self, Scope};
use super::{Config, Item, Kind, Scan};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// Scan the named crates, each a directory under `crates_directory`.
pub(crate) fn scan(
    repo: &Path,
    crates_directory: &Path,
    crates: &[&str],
    config: &Config<'_>,
) -> Scan {
    let mut scan = Scan::default();
    let mut owned = Vec::new();
    for name in crates {
        let directory = crates_directory.join(name);
        match cargo::roots(&directory) {
            Ok(roots) => {
                for (crate_name, root) in roots {
                    let mut walker = Walker {
                        repo,
                        scan: &mut scan,
                        owned: &mut owned,
                        crates,
                        config,
                    };
                    walker.file(&root, &[crate_name], root_children(&root), true);
                }
            }
            Err(error) => scan.problems.push(format!("{name}: {error}")),
        }
    }
    name_owned(&mut scan, owned);
    scan
}

/// An item of an impl block, named under its type once every type is known.
struct Owned {
    /// The item's index in the scan.
    index: usize,
    /// Where the impl's type may be declared, most likely first.
    owners: Vec<String>,
    name: String,
}

/// Name each impl block's items under the first of its type's possible paths
/// that declares a type. An item whose type the scan does not declare keeps
/// the path of the module holding the impl block.
fn name_owned(scan: &mut Scan, owned: Vec<Owned>) {
    let types: BTreeSet<String> = scan
        .items
        .iter()
        .filter(|item| item.kind == Kind::Type)
        .map(|item| item.path.clone())
        .collect();
    for item in owned {
        let declared = item
            .owners
            .iter()
            .map(|owner| scan.resolve_alias(owner).to_owned())
            .find(|owner| types.contains(owner));
        if let Some(owner) = declared {
            scan.items[item.index].path = format!("{owner}::{}", item.name);
        }
    }
}

/// The directory a root file's `mod` declarations resolve in.
fn root_children(root: &Path) -> PathBuf {
    root.parent().map(Path::to_owned).unwrap_or_default()
}

struct Walker<'a, 'c> {
    repo: &'a Path,
    scan: &'a mut Scan,
    owned: &'a mut Vec<Owned>,
    crates: &'a [&'a str],
    config: &'a Config<'c>,
}

impl Walker<'_, '_> {
    /// Scan one module file: `module` is its path, `children` the directory
    /// its `mod` declarations resolve in.
    fn file(&mut self, path: &Path, module: &[String], children: PathBuf, root: bool) {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) => {
                self.scan
                    .problems
                    .push(format!("{}: {error}", super::relative(self.repo, path)));
                return;
            }
        };
        let parsed = match syn::parse_file(&text) {
            Ok(parsed) => parsed,
            Err(error) => {
                self.scan
                    .problems
                    .push(format!("{}: {error}", super::relative(self.repo, path)));
                return;
            }
        };
        let file = super::relative(self.repo, path);
        if !root {
            self.scan.items.push(Item {
                path: module.join("::"),
                kind: Kind::Module,
                file: file.clone(),
                left_out: false,
                class: None,
            });
        }
        self.items(&parsed.items, module, &children, &file);
    }

    fn push(&mut self, path: String, kind: Kind, file: &str) {
        self.scan.items.push(Item {
            path,
            kind,
            file: file.to_owned(),
            left_out: false,
            class: None,
        });
    }

    fn items(&mut self, items: &[syn::Item], module: &[String], children: &Path, file: &str) {
        let local: BTreeSet<String> = items
            .iter()
            .filter_map(|item| match item {
                syn::Item::Mod(module) => Some(module.ident.to_string()),
                _ => None,
            })
            .collect();
        let off_features = self.config.off_features;
        let scope = Scope::of(items, module, &local, self.crates, off_features);
        self.scan.aliases.extend(uses::aliases(
            items,
            module,
            &local,
            self.crates,
            off_features,
        ));
        let function_macros = declaration::function_macros(items);
        for item in items {
            if !compiled(attributes(item), off_features) {
                continue;
            }
            match item {
                syn::Item::Fn(function) => {
                    if is_test(&function.attrs) {
                        continue;
                    }
                    let path = joined(module, &function.sig.ident.to_string());
                    self.push(path, Kind::Function, file);
                    declaration::block(self.scan, self.config, &function.block, file);
                }
                syn::Item::Const(constant) => {
                    let path = joined(module, &constant.ident.to_string());
                    self.push(path, Kind::Constant, file);
                    declaration::expression(self.scan, self.config, &constant.expr, file);
                }
                syn::Item::Static(item) => {
                    let path = joined(module, &item.ident.to_string());
                    self.push(path, Kind::Constant, file);
                    declaration::expression(self.scan, self.config, &item.expr, file);
                }
                syn::Item::Struct(item) => {
                    self.push(joined(module, &item.ident.to_string()), Kind::Type, file);
                }
                syn::Item::Enum(item) => {
                    self.push(joined(module, &item.ident.to_string()), Kind::Type, file);
                }
                syn::Item::Union(item) => {
                    self.push(joined(module, &item.ident.to_string()), Kind::Type, file);
                }
                syn::Item::Type(item) => {
                    self.push(joined(module, &item.ident.to_string()), Kind::Type, file);
                }
                syn::Item::Trait(item) => {
                    let owner = joined(module, &item.ident.to_string());
                    self.push(owner.clone(), Kind::Type, file);
                    for member in &item.items {
                        if let syn::TraitItem::Fn(function) = member {
                            if let (Some(block), true) = (
                                &function.default,
                                compiled(&function.attrs, self.config.off_features),
                            ) {
                                let path = format!("{owner}::{}", function.sig.ident);
                                self.push(path, Kind::Function, file);
                                declaration::block(self.scan, self.config, block, file);
                            }
                        } else {
                            declaration::trait_item(self.scan, self.config, member, file);
                        }
                    }
                }
                syn::Item::Impl(item) => {
                    self.implementation(item, module, &local, &scope, file);
                }
                syn::Item::Macro(item) => {
                    if let Some(name) = declaration::macro_function(item, &function_macros) {
                        self.push(joined(module, &name), Kind::Function, file);
                    }
                    declaration::macro_body(self.scan, self.config, &item.mac, file);
                }
                syn::Item::Mod(item) => {
                    let name = item.ident.to_string();
                    let mut nested = module.to_vec();
                    nested.push(name.clone());
                    if self
                        .config
                        .skipped_modules
                        .iter()
                        .any(|skipped| *skipped == nested.join("::").as_str())
                    {
                        continue;
                    }
                    let declared = item
                        .attrs
                        .iter()
                        .find(|attribute| attribute.path().is_ident("path"));
                    match (&item.content, declared) {
                        (Some((_, content)), None) => {
                            self.push(nested.join("::"), Kind::Module, file);
                            self.items(content, &nested, &children.join(&name), file);
                        }
                        (Some(_), Some(_)) => {
                            self.scan.problems.push(format!(
                                "{file}: module {name} sets #[path] on an inline module, which the scan does not follow"
                            ));
                        }
                        (None, Some(attribute)) => {
                            let Some(literal) = path_literal(attribute) else {
                                self.scan.problems.push(format!(
                                    "{file}: module {name} sets a #[path] that is not a string literal"
                                ));
                                continue;
                            };
                            let declaring = self.repo.join(file);
                            let directory = declaring.parent().unwrap_or(Path::new(""));
                            let resolved = directory.join(&literal);
                            if !resolved.is_file() {
                                self.scan.problems.push(format!(
                                    "{file}: module {name} sets #[path = \"{literal}\"], which names no file"
                                ));
                                continue;
                            }
                            let resolved_children =
                                resolved.parent().map(Path::to_owned).unwrap_or_default();
                            self.file(&resolved, &nested, resolved_children, false);
                        }
                        (None, None) => {
                            let flat = children.join(format!("{name}.rs"));
                            let folder = children.join(&name).join("mod.rs");
                            if flat.is_file() {
                                self.file(&flat, &nested, children.join(&name), false);
                            } else if folder.is_file() {
                                self.file(&folder, &nested, children.join(&name), false);
                            } else {
                                self.scan.problems.push(format!(
                                    "{file}: no file for module {}",
                                    nested.join("::")
                                ));
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    fn implementation(
        &mut self,
        item: &syn::ItemImpl,
        module: &[String],
        local: &BTreeSet<String>,
        scope: &Scope,
        file: &str,
    ) {
        let Some(ty) = type_path(&item.self_ty) else {
            self.scan.problems.push(format!(
                "{file}: an impl block whose type the scan cannot name"
            ));
            return;
        };
        // A blanket implementation, for one of its own type parameters, names
        // its methods under the trait it implements.
        let blanket = match ty.as_slice() {
            [name] => item
                .generics
                .type_params()
                .any(|parameter| parameter.ident == *name),
            _ => false,
        };
        let ty = match &item.trait_ {
            Some((_, path, _)) if blanket => path
                .segments
                .iter()
                .map(|segment| segment.ident.to_string())
                .collect(),
            _ => ty,
        };
        let owners = scope.owners(module, local, &ty);
        let owner = joined(module, ty.last().map_or("", String::as_str));
        let trait_name = item.trait_.as_ref().and_then(|(_, path, _)| {
            path.segments
                .last()
                .map(|segment| segment.ident.to_string())
        });
        let left_out =
            trait_name.is_some_and(|name| self.config.left_out_traits.contains(&name.as_str()));
        for member in &item.items {
            let (name, kind) = match member {
                syn::ImplItem::Fn(function) => {
                    if !compiled(&function.attrs, self.config.off_features)
                        || is_test(&function.attrs)
                    {
                        continue;
                    }
                    declaration::block(self.scan, self.config, &function.block, file);
                    (function.sig.ident.to_string(), Kind::Function)
                }
                syn::ImplItem::Const(constant) => {
                    if !compiled(&constant.attrs, self.config.off_features) {
                        continue;
                    }
                    declaration::expression(self.scan, self.config, &constant.expr, file);
                    (constant.ident.to_string(), Kind::Constant)
                }
                other => {
                    declaration::impl_item(self.scan, self.config, other, file);
                    continue;
                }
            };
            self.owned.push(Owned {
                index: self.scan.items.len(),
                owners: owners.clone(),
                name: name.clone(),
            });
            self.scan.items.push(Item {
                path: format!("{owner}::{name}"),
                kind,
                file: file.to_owned(),
                left_out: left_out && kind == Kind::Function,
                class: None,
            });
        }
    }
}

fn joined(module: &[String], name: &str) -> String {
    format!("{}::{name}", module.join("::"))
}

/// The string literal of a `#[path = "…"]` attribute.
///
/// A `#[path]` written any other way, such as `#[path]` or `#[path = CONCAT]`,
/// has no file to resolve and is a scan problem. The literal is relative to
/// the declaring file's directory; the resolved file's directory is where that
/// module's own `mod` declarations resolve, as `rustc` resolves a path
/// attribute.
fn path_literal(attribute: &syn::Attribute) -> Option<String> {
    let syn::Meta::NameValue(name_value) = &attribute.meta else {
        return None;
    };
    let syn::Expr::Lit(syn::ExprLit {
        lit: syn::Lit::Str(literal),
        ..
    }) = &name_value.value
    else {
        return None;
    };
    Some(literal.value())
}
