//! The declared calls a suite configures: a call such as
//! `Operation::new("name", Deadline::Class)` that declares a named item.
//!
//! The scan reads such a call in any expression, any item declared inside a
//! function body and any macro token body. The first argument must be a string
//! literal; the class argument is a path whose last segment names the item's
//! class. A call that is not called, or whose name is not a string literal, is
//! a problem.
//!
//! A local `macro_rules!` macro whose rule declares `fn $name`, where `$name`
//! is the rule's first `ident` fragment, declares a function at each
//! invocation; the invocation's first argument names it.
//!
//! The module walk calls these functions per item; they append to the scan's
//! items and problems and name items by the declaration's prefix.

use std::collections::BTreeSet;

use syn::parse::discouraged::Speculative;
use syn::parse::{ParseStream, Parser};

use super::cfg::{attributes, compiled, is_test};
use super::{Config, Declaration, Item, Kind, Scan};

/// The local `macro_rules!` macros a rule of which declares a function named
/// by the rule's first fragment, as `($name:ident, …) => { fn $name(…) … }`.
pub(crate) fn function_macros(items: &[syn::Item]) -> BTreeSet<String> {
    items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Macro(item) if item.mac.path.is_ident("macro_rules") => {
                let name = item.ident.as_ref()?;
                item.mac
                    .parse_body_with(rules_declare_function)
                    .unwrap_or(false)
                    .then(|| name.to_string())
            }
            _ => None,
        })
        .collect()
}

/// The function an item macro's invocation declares, where its macro is one of
/// `macros`: the invocation's first argument.
pub(crate) fn macro_function(item: &syn::ItemMacro, macros: &BTreeSet<String>) -> Option<String> {
    use syn::ext::IdentExt;
    let name = item.mac.path.get_ident()?;
    if item.ident.is_some() || !macros.contains(&name.to_string()) {
        return None;
    }
    item.mac
        .parse_body_with(|input: ParseStream<'_>| {
            let first = input.call(syn::Ident::parse_any)?;
            skip_rest(input)?;
            Ok(first.to_string())
        })
        .ok()
}

/// Record the declarations in a block's statements.
pub(crate) fn block(scan: &mut Scan, config: &Config<'_>, block: &syn::Block, file: &str) {
    for statement in &block.stmts {
        match statement {
            syn::Stmt::Local(local) => {
                if let Some(init) = &local.init {
                    expression(scan, config, &init.expr, file);
                    if let Some((_, diverge)) = &init.diverge {
                        expression(scan, config, diverge, file);
                    }
                }
            }
            syn::Stmt::Expr(expression, _) => self::expression(scan, config, expression, file),
            syn::Stmt::Item(item) => nested_item(scan, config, item, file),
            syn::Stmt::Macro(statement) => macro_body(scan, config, &statement.mac, file),
        }
    }
}

/// Record the declarations in an item declared inside a function body, which
/// is part of that function.
pub(crate) fn nested_item(scan: &mut Scan, config: &Config<'_>, item: &syn::Item, file: &str) {
    if !compiled(attributes(item), config.off_features) {
        return;
    }
    match item {
        syn::Item::Fn(function) => {
            if !is_test(&function.attrs) {
                block(scan, config, &function.block, file);
            }
        }
        syn::Item::Const(constant) => expression(scan, config, &constant.expr, file),
        syn::Item::Static(item) => expression(scan, config, &item.expr, file),
        syn::Item::Impl(item) => {
            for member in &item.items {
                impl_item(scan, config, member, file);
            }
        }
        syn::Item::Trait(item) => {
            for member in &item.items {
                trait_item(scan, config, member, file);
            }
        }
        syn::Item::Mod(item) => {
            for nested in item.content.iter().flat_map(|(_, content)| content) {
                nested_item(scan, config, nested, file);
            }
        }
        syn::Item::Macro(item) => macro_body(scan, config, &item.mac, file),
        _ => {}
    }
}

/// Record the declarations in an impl block's member.
pub(crate) fn impl_item(scan: &mut Scan, config: &Config<'_>, item: &syn::ImplItem, file: &str) {
    match item {
        syn::ImplItem::Fn(function) => {
            if compiled(&function.attrs, config.off_features) && !is_test(&function.attrs) {
                block(scan, config, &function.block, file);
            }
        }
        syn::ImplItem::Const(constant) => {
            if compiled(&constant.attrs, config.off_features) {
                expression(scan, config, &constant.expr, file);
            }
        }
        syn::ImplItem::Macro(item) => {
            if compiled(&item.attrs, config.off_features) {
                macro_body(scan, config, &item.mac, file);
            }
        }
        _ => {}
    }
}

/// Record the declarations in a trait's member.
pub(crate) fn trait_item(scan: &mut Scan, config: &Config<'_>, item: &syn::TraitItem, file: &str) {
    match item {
        syn::TraitItem::Fn(function) => {
            if let (Some(block), true) = (
                &function.default,
                compiled(&function.attrs, config.off_features),
            ) {
                self::block(scan, config, block, file);
            }
        }
        syn::TraitItem::Const(constant) => {
            if let (Some((_, value)), true) = (
                &constant.default,
                compiled(&constant.attrs, config.off_features),
            ) {
                expression(scan, config, value, file);
            }
        }
        syn::TraitItem::Macro(item) => {
            if compiled(&item.attrs, config.off_features) {
                macro_body(scan, config, &item.mac, file);
            }
        }
        _ => {}
    }
}

/// Record the declarations in an expression and in every expression, nested
/// item and macro body inside it.
pub(crate) fn expression(scan: &mut Scan, config: &Config<'_>, expression: &syn::Expr, file: &str) {
    use syn::Expr;
    let mut inner: Vec<&Expr> = Vec::new();
    match expression {
        Expr::Call(call) => {
            let declaration = match &*call.func {
                Expr::Path(function) => declaration_of(&function.path, config.declarations),
                _ => None,
            };
            if let Some(declaration) = declaration {
                let name = match call.args.first() {
                    Some(Expr::Lit(syn::ExprLit {
                        lit: syn::Lit::Str(name),
                        ..
                    })) => Some(name.value()),
                    _ => None,
                };
                let class = class_of(&call.args, declaration);
                record(
                    scan,
                    vec![Found::Call {
                        declaration,
                        name,
                        class,
                    }],
                    Ok(()),
                    file,
                );
            } else {
                inner.push(&call.func);
            }
            inner.extend(&call.args);
        }
        Expr::Path(path) => {
            if let Some(declaration) = declaration_of(&path.path, config.declarations) {
                record(scan, vec![Found::Uncalled { declaration }], Ok(()), file);
            }
        }
        Expr::MethodCall(call) => {
            inner.push(&call.receiver);
            inner.extend(&call.args);
        }
        Expr::Array(array) => inner.extend(&array.elems),
        Expr::Tuple(tuple) => inner.extend(&tuple.elems),
        Expr::Struct(value) => {
            inner.extend(value.fields.iter().map(|field| &field.expr));
            inner.extend(value.rest.as_deref());
        }
        Expr::Assign(pair) => inner.extend([&*pair.left, &*pair.right]),
        Expr::Binary(pair) => inner.extend([&*pair.left, &*pair.right]),
        Expr::Index(pair) => inner.extend([&*pair.expr, &*pair.index]),
        Expr::Repeat(pair) => inner.extend([&*pair.expr, &*pair.len]),
        Expr::Range(range) => {
            inner.extend(range.start.as_deref());
            inner.extend(range.end.as_deref());
        }
        Expr::Await(one) => inner.push(&one.base),
        Expr::Field(one) => inner.push(&one.base),
        Expr::Cast(one) => inner.push(&one.expr),
        Expr::Group(one) => inner.push(&one.expr),
        Expr::Let(one) => inner.push(&one.expr),
        Expr::Paren(one) => inner.push(&one.expr),
        Expr::RawAddr(one) => inner.push(&one.expr),
        Expr::Reference(one) => inner.push(&one.expr),
        Expr::Try(one) => inner.push(&one.expr),
        Expr::Unary(one) => inner.push(&one.expr),
        Expr::Closure(one) => inner.push(&one.body),
        Expr::Break(one) => inner.extend(one.expr.as_deref()),
        Expr::Return(one) => inner.extend(one.expr.as_deref()),
        Expr::Yield(one) => inner.extend(one.expr.as_deref()),
        Expr::If(branch) => {
            inner.push(&branch.cond);
            block(scan, config, &branch.then_branch, file);
            if let Some((_, otherwise)) = &branch.else_branch {
                inner.push(otherwise);
            }
        }
        Expr::Match(choice) => {
            inner.push(&choice.expr);
            for arm in &choice.arms {
                if let Some((_, guard)) = &arm.guard {
                    inner.push(guard);
                }
                inner.push(&arm.body);
            }
        }
        Expr::ForLoop(looped) => {
            inner.push(&looped.expr);
            block(scan, config, &looped.body, file);
        }
        Expr::While(looped) => {
            inner.push(&looped.cond);
            block(scan, config, &looped.body, file);
        }
        Expr::Loop(looped) => block(scan, config, &looped.body, file),
        Expr::Block(block) => self::block(scan, config, &block.block, file),
        Expr::Async(block) => self::block(scan, config, &block.block, file),
        Expr::Const(block) => self::block(scan, config, &block.block, file),
        Expr::TryBlock(block) => self::block(scan, config, &block.block, file),
        Expr::Unsafe(block) => self::block(scan, config, &block.block, file),
        Expr::Macro(call) => macro_body(scan, config, &call.mac, file),
        Expr::Verbatim(tokens) => {
            let mut found = Vec::new();
            let scanned = (|input: ParseStream<'_>| {
                token_declarations(input, config.declarations, &mut found)
            })
            .parse2(tokens.clone());
            record(scan, found, scanned, file);
        }
        _ => {}
    }
    for expression in inner {
        self::expression(scan, config, expression, file);
    }
}

/// Record the declarations a macro's tokens make, whatever its syntax.
pub(crate) fn macro_body(scan: &mut Scan, config: &Config<'_>, mac: &syn::Macro, file: &str) {
    let mut found = Vec::new();
    let scanned = mac.parse_body_with(|input: ParseStream<'_>| {
        token_declarations(input, config.declarations, &mut found)
    });
    record(scan, found, scanned, file);
}

/// What the scan read where source names a declaration's call.
enum Found {
    /// A call: its first argument's literal, or `None` where it is not one,
    /// and the last segment of its class argument, where that is a path.
    Call {
        declaration: Declaration,
        name: Option<String>,
        class: Option<String>,
    },
    /// The path not called, such as a function pointer to it, which declares
    /// no item the scan can read.
    Uncalled { declaration: Declaration },
}

/// The declaration a path names, where its last two segments are the
/// declaration's type and associated function.
fn declaration_of(path: &syn::Path, declarations: &[Declaration]) -> Option<Declaration> {
    let mut segments = path.segments.iter().rev();
    let function = segments.next()?;
    let owner = segments.next()?;
    declarations.iter().copied().find(|declaration| {
        owner.ident == declaration.call.0 && function.ident == declaration.call.1
    })
}

/// The last segment of a declaration's class argument, where that argument is
/// a path.
fn class_of(
    arguments: &syn::punctuated::Punctuated<syn::Expr, syn::Token![,]>,
    declaration: Declaration,
) -> Option<String> {
    let index = declaration.class_argument?;
    match arguments.get(index) {
        Some(syn::Expr::Path(path)) => last_segment(&path.path),
        _ => None,
    }
}

fn last_segment(path: &syn::Path) -> Option<String> {
    path.segments
        .last()
        .map(|segment| segment.ident.to_string())
}

/// Record each declaration found, and a problem for one whose name is not a
/// string literal or that is not called.
///
/// A problem names the declaration call and the argument the scan reads; it
/// uses no suite's own vocabulary, because the same scan serves both suites.
fn record(scan: &mut Scan, found: Vec<Found>, scanned: syn::Result<()>, file: &str) {
    for found in found {
        match found {
            Found::Call {
                declaration,
                name: Some(name),
                class,
            } => scan.items.push(Item {
                path: format!("{}{name}", declaration.prefix),
                kind: Kind::Declared,
                file: file.to_owned(),
                left_out: false,
                class,
            }),
            Found::Call {
                declaration,
                name: None,
                ..
            } => scan.problems.push(format!(
                "{file}: {}::{} whose name argument is not a string literal",
                declaration.call.0, declaration.call.1
            )),
            Found::Uncalled { declaration } => scan.problems.push(format!(
                "{file}: {}::{} the scan cannot read as a call",
                declaration.call.0, declaration.call.1
            )),
        }
    }
    if let Err(error) = scanned {
        scan.problems
            .push(format!("{file}: a macro the scan cannot read: {error}"));
    }
}

/// A declaration call's arguments, read from their tokens.
fn call_arguments(input: ParseStream<'_>, declaration: Declaration) -> Found {
    let name = input.parse::<syn::LitStr>().ok().map(|name| name.value());
    let class = declaration
        .class_argument
        .and_then(|index| class_argument(input, index));
    Found::Call {
        declaration,
        name,
        class,
    }
}

/// The last segment of the path at argument `index` of the call whose first
/// argument has already been read, where those tokens are a path.
fn class_argument(input: ParseStream<'_>, index: usize) -> Option<String> {
    let input = input.fork();
    for _ in 0..index {
        while !input.is_empty() && !input.peek(syn::Token![,]) {
            skip_token(&input).ok()?;
        }
        input.parse::<syn::Token![,]>().ok()?;
    }
    input
        .call(syn::Path::parse_mod_style)
        .ok()
        .and_then(|path| last_segment(&path))
}

/// Every declaration path in a token stream, at any depth, and the arguments
/// of each one called. Each step consumes at least one token.
fn token_declarations(
    input: ParseStream<'_>,
    declarations: &[Declaration],
    found: &mut Vec<Found>,
) -> syn::Result<()> {
    while !input.is_empty() {
        let content;
        if input.peek(syn::token::Paren) {
            syn::parenthesized!(content in input);
        } else if input.peek(syn::token::Bracket) {
            syn::bracketed!(content in input);
        } else if input.peek(syn::token::Brace) {
            syn::braced!(content in input);
        } else {
            let ahead = input.fork();
            let declaration = ahead
                .call(syn::Path::parse_mod_style)
                .ok()
                .and_then(|path| declaration_of(&path, declarations));
            let Some(declaration) = declaration else {
                skip_token(input)?;
                continue;
            };
            input.advance_to(&ahead);
            if !input.peek(syn::token::Paren) {
                found.push(Found::Uncalled { declaration });
                continue;
            }
            syn::parenthesized!(content in input);
            found.push(call_arguments(&content.fork(), declaration));
        }
        token_declarations(&content, declarations, found)?;
    }
    Ok(())
}

fn skip_token(input: ParseStream<'_>) -> syn::Result<()> {
    input.step(|cursor| {
        cursor
            .token_tree()
            .map(|(_, rest)| ((), rest))
            .ok_or_else(|| cursor.error("no token"))
    })
}

fn skip_rest(input: ParseStream<'_>) -> syn::Result<()> {
    while !input.is_empty() {
        skip_token(input)?;
    }
    Ok(())
}

/// The contents of the parenthesized, bracketed or braced group next in
/// `input`.
fn delimited(input: ParseStream<'_>) -> syn::Result<syn::parse::ParseBuffer<'_>> {
    let content;
    if input.peek(syn::token::Paren) {
        syn::parenthesized!(content in input);
    } else if input.peek(syn::token::Bracket) {
        syn::bracketed!(content in input);
    } else {
        syn::braced!(content in input);
    }
    Ok(content)
}

/// Whether a rule of a `macro_rules!` body declares `fn $name`, where
/// `$name:ident` is the rule's first fragment.
fn rules_declare_function(input: ParseStream<'_>) -> syn::Result<bool> {
    let mut declares = false;
    while !input.is_empty() {
        let matcher = delimited(input)?;
        let fragment = first_fragment(&matcher.fork());
        skip_rest(&matcher)?;
        input.parse::<syn::Token![=>]>()?;
        let body = delimited(input)?;
        if let Some(name) = fragment {
            declares |= declares_function(&body, &name)?;
        }
        skip_rest(&body)?;
        if input.peek(syn::Token![;]) {
            input.parse::<syn::Token![;]>()?;
        }
    }
    Ok(declares)
}

/// The name of a macro rule's first fragment, where it is an `ident`.
fn first_fragment(matcher: ParseStream<'_>) -> Option<String> {
    use syn::ext::IdentExt;
    matcher.parse::<syn::Token![$]>().ok()?;
    let name = matcher.call(syn::Ident::parse_any).ok()?;
    matcher.parse::<syn::Token![:]>().ok()?;
    let kind = matcher.call(syn::Ident::parse_any).ok()?;
    (kind == "ident").then(|| name.to_string())
}

/// Whether a macro rule's body declares `fn $name`, at any depth.
fn declares_function(input: ParseStream<'_>, name: &str) -> syn::Result<bool> {
    use syn::ext::IdentExt;
    let mut declares = false;
    while !input.is_empty() {
        if input.peek(syn::token::Paren)
            || input.peek(syn::token::Bracket)
            || input.peek(syn::token::Brace)
        {
            let content = delimited(input)?;
            declares |= declares_function(&content, name)?;
            continue;
        }
        let ahead = input.fork();
        declares |= ahead.parse::<syn::Token![fn]>().is_ok()
            && ahead.parse::<syn::Token![$]>().is_ok()
            && ahead
                .call(syn::Ident::parse_any)
                .is_ok_and(|ident| ident == name);
        skip_token(input)?;
    }
    Ok(declares)
}
