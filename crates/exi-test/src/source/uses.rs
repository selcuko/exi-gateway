//! `use` resolution: the names a module imports, the paths those names and
//! globs name, and the public re-exports a suite's seam states.
//!
//! A `use` path is made absolute from the module that declares it, through
//! `crate`, `self`, `super`, a module declared beside it, or a scanned crate's
//! name. A path into a crate the scan does not cover resolves to nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::cfg::compiled;
use super::{relative, Alias, Reexport};

/// The names a module's `use` items bring into scope, made absolute.
#[derive(Default)]
pub(crate) struct Scope<'a> {
    names: BTreeMap<String, String>,
    globs: Vec<String>,
    crates: &'a [&'a str],
}

impl<'a> Scope<'a> {
    /// The scope one module's items state.
    pub(crate) fn of(
        items: &[syn::Item],
        module: &[String],
        local: &BTreeSet<String>,
        crates: &'a [&'a str],
        off_features: &[&str],
    ) -> Self {
        let mut scope = Self {
            crates,
            ..Self::default()
        };
        for item in items {
            let syn::Item::Use(item) = item else {
                continue;
            };
            if !compiled(&item.attrs, off_features) {
                continue;
            }
            let mut found = Vec::new();
            use_paths(&item.tree, &mut Vec::new(), &mut found);
            for (name, target) in found {
                if let Some(target) = absolute(module, local, &target, crates) {
                    scope.names.insert(name, target);
                }
            }
            let mut globs = Vec::new();
            use_globs(&item.tree, &mut Vec::new(), &mut globs);
            scope.globs.extend(
                globs
                    .iter()
                    .filter_map(|target| absolute(module, local, target, crates)),
            );
        }
        scope
    }

    /// Where an impl block's type may be declared: through a `use`, in the
    /// module itself, or through a glob `use`.
    pub(crate) fn owners(
        &self,
        module: &[String],
        local: &BTreeSet<String>,
        ty: &[String],
    ) -> Vec<String> {
        match ty {
            [name] => self
                .names
                .get(name)
                .cloned()
                .into_iter()
                .chain(std::iter::once(joined(module, name)))
                .chain(self.globs.iter().map(|glob| format!("{glob}::{name}")))
                .collect(),
            _ => absolute(module, local, &ty.join("::"), self.crates)
                .into_iter()
                .collect(),
        }
    }
}

/// The aliases a module's non-private `use` items declare, made absolute.
///
/// A module walks its items once for names and once through this function for
/// aliases; an item gated out of a production build declares neither.
pub(crate) fn aliases(
    items: &[syn::Item],
    module: &[String],
    local: &BTreeSet<String>,
    crates: &[&str],
    off_features: &[&str],
) -> Vec<Alias> {
    let mut aliases = Vec::new();
    for item in items {
        let syn::Item::Use(item) = item else {
            continue;
        };
        if !compiled(&item.attrs, off_features) || matches!(item.vis, syn::Visibility::Inherited) {
            continue;
        }
        let mut found = Vec::new();
        use_paths(&item.tree, &mut Vec::new(), &mut found);
        for (name, target) in found {
            if let Some(target) = absolute(module, local, &target, crates) {
                aliases.push(Alias {
                    path: joined(module, &name),
                    target,
                });
            }
        }
    }
    aliases
}

/// Every `pub use crate::…` re-export under `directory`, named under
/// `crate_name`, from the directory's `mod.rs` and the modules it declares.
pub(crate) fn pub_uses(
    repo: &Path,
    crate_name: &str,
    directory: &Path,
) -> Result<Vec<Reexport>, String> {
    let mut exports = Vec::new();
    reexport_file(
        repo,
        &directory.join("mod.rs"),
        directory,
        crate_name,
        &mut exports,
    )?;
    Ok(exports)
}

fn reexport_file(
    repo: &Path,
    path: &Path,
    children: &Path,
    crate_name: &str,
    exports: &mut Vec<Reexport>,
) -> Result<(), String> {
    let file = relative(repo, path);
    let text = std::fs::read_to_string(path).map_err(|error| format!("{file}: {error}"))?;
    let parsed = syn::parse_file(&text).map_err(|error| format!("{file}: {error}"))?;
    reexport_items(repo, &parsed.items, crate_name, &file, children, exports)
}

fn reexport_items(
    repo: &Path,
    items: &[syn::Item],
    crate_name: &str,
    file: &str,
    children: &Path,
    exports: &mut Vec<Reexport>,
) -> Result<(), String> {
    for item in items {
        match item {
            syn::Item::Use(item) if !matches!(item.vis, syn::Visibility::Inherited) => {
                let mut found = Vec::new();
                use_paths(&item.tree, &mut Vec::new(), &mut found);
                for (_, target) in found {
                    if let Some(rest) = target.strip_prefix("crate::") {
                        exports.push(Reexport {
                            file: file.to_owned(),
                            target: format!("{crate_name}::{rest}"),
                        });
                    }
                }
            }
            syn::Item::Mod(module) => {
                let name = module.ident.to_string();
                match &module.content {
                    Some((_, content)) => {
                        reexport_items(
                            repo,
                            content,
                            crate_name,
                            file,
                            &children.join(&name),
                            exports,
                        )?;
                    }
                    None => {
                        let path = children.join(format!("{name}.rs"));
                        reexport_file(repo, &path, &children.join(&name), crate_name, exports)?;
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn joined(module: &[String], name: &str) -> String {
    format!("{}::{name}", module.join("::"))
}

/// Flatten a `use` tree into (declared name, named path) pairs. A glob
/// declares no name of its own and is left out.
pub(crate) fn use_paths(
    tree: &syn::UseTree,
    prefix: &mut Vec<String>,
    found: &mut Vec<(String, String)>,
) {
    match tree {
        syn::UseTree::Path(path) => {
            prefix.push(path.ident.to_string());
            use_paths(&path.tree, prefix, found);
            prefix.pop();
        }
        syn::UseTree::Name(name) => {
            let ident = name.ident.to_string();
            let mut target = prefix.clone();
            target.push(ident.clone());
            found.push((ident, target.join("::")));
        }
        syn::UseTree::Rename(rename) => {
            let mut target = prefix.clone();
            target.push(rename.ident.to_string());
            found.push((rename.rename.to_string(), target.join("::")));
        }
        syn::UseTree::Group(group) => {
            for tree in &group.items {
                use_paths(tree, prefix, found);
            }
        }
        syn::UseTree::Glob(_) => {}
    }
}

/// The paths a `use` tree's globs import from.
pub(crate) fn use_globs(tree: &syn::UseTree, prefix: &mut Vec<String>, found: &mut Vec<String>) {
    match tree {
        syn::UseTree::Path(path) => {
            prefix.push(path.ident.to_string());
            use_globs(&path.tree, prefix, found);
            prefix.pop();
        }
        syn::UseTree::Group(group) => {
            for tree in &group.items {
                use_globs(tree, prefix, found);
            }
        }
        syn::UseTree::Glob(_) => found.push(prefix.join("::")),
        syn::UseTree::Name(_) | syn::UseTree::Rename(_) => {}
    }
}

/// A `use` path made absolute from the module that declares it, or `None` for
/// a path into a crate the scan does not cover. `local` holds the modules
/// declared beside the `use`, which a relative path starts from.
pub(crate) fn absolute(
    module: &[String],
    local: &BTreeSet<String>,
    path: &str,
    crates: &[&str],
) -> Option<String> {
    let mut segments: Vec<&str> = path.split("::").collect();
    let first = segments.first().copied().unwrap_or_default();
    let mut base: Vec<String> = if first == "crate" {
        segments.remove(0);
        vec![module[0].clone()]
    } else if first == "self" {
        segments.remove(0);
        module.to_vec()
    } else if first == "super" {
        let mut base = module.to_vec();
        while segments.first() == Some(&"super") {
            segments.remove(0);
            base.pop();
        }
        base
    } else if local.contains(first) {
        module.to_vec()
    } else if crates.iter().any(|name| name.replace('-', "_") == first) {
        Vec::new()
    } else {
        return None;
    };
    base.extend(segments.into_iter().map(str::to_owned));
    Some(base.join("::"))
}
