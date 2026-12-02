//! Pure JSON syntax for venue wire payloads.
//!
//! This module owns syntax only. It intentionally has no transport, venue,
//! financial, persistence, retry, or runtime-policy dependencies.

use std::borrow::Cow;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub start: usize,
    pub end: usize,
}

impl Span {
    #[must_use]
    pub const fn new(start: usize, end: usize) -> Self {
        Self { start, end }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PathSegment {
    Member { name: String, occurrence: usize },
    Index(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyntaxKind {
    InputTooLarge,
    NestingTooDeep,
    NodeLimit,
    ObjectMemberLimit,
    ArrayItemLimit,
    StringTooLarge,
    UnexpectedEnd,
    UnexpectedToken,
    TrailingData,
    ExpectedColon,
    ExpectedCommaOrEnd,
    InvalidEscape,
    InvalidUnicodeEscape,
    InvalidUtf8,
    ControlCharacter,
    InvalidNumber,
    DuplicateMember,
}

/// Whether one document may repeat an object member name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberAmbiguity {
    /// Keep every occurrence; [`Value::get`] reads the last.
    Retain,
    /// Refuse the document at the second occurrence.
    Refuse,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub kind: SyntaxKind,
    pub path: Vec<PathSegment>,
    pub span: Span,
}

impl Diagnostic {
    #[must_use]
    pub fn json_path(&self) -> String {
        let mut rendered = String::from("$");
        for segment in &self.path {
            match segment {
                PathSegment::Member { name, occurrence } => {
                    rendered.push('.');
                    rendered.push_str(name);
                    if *occurrence > 0 {
                        rendered.push('#');
                        rendered.push_str(&(occurrence + 1).to_string());
                    }
                }
                PathSegment::Index(index) => {
                    rendered.push('[');
                    rendered.push_str(&index.to_string());
                    rendered.push(']');
                }
            }
        }
        rendered
    }
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{:?} at {} bytes {}..{}",
            self.kind,
            self.json_path(),
            self.span.start,
            self.span.end
        )
    }
}

impl std::error::Error for Diagnostic {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_input_bytes: usize,
    pub max_depth: usize,
    pub max_nodes: usize,
    pub max_object_members: usize,
    pub max_array_items: usize,
    pub max_string_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_input_bytes: 8 * 1_048_576,
            max_depth: 128,
            max_nodes: 1_000_000,
            max_object_members: 100_000,
            max_array_items: 100_000,
            max_string_bytes: 1_048_576,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Document<S = String> {
    root: Value<S>,
    source_len: usize,
}

impl<S> Document<S> {
    #[must_use]
    pub const fn root(&self) -> &Value<S> {
        &self.root
    }

    #[must_use]
    pub const fn source_len(&self) -> usize {
        self.source_len
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Member<S = String> {
    pub name: S,
    pub name_span: Span,
    pub span: Span,
    pub value: Value<S>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value<S = String> {
    Null { span: Span },
    Bool { value: bool, span: Span },
    Number { lexeme: S, span: Span },
    String { value: S, lexeme: S, span: Span },
    Array { items: Vec<Value<S>>, span: Span },
    Object { members: Vec<Member<S>>, span: Span },
}

impl<S: AsRef<str>> Value<S> {
    #[must_use]
    pub const fn span(&self) -> Span {
        match self {
            Self::Null { span }
            | Self::Bool { span, .. }
            | Self::Number { span, .. }
            | Self::String { span, .. }
            | Self::Array { span, .. }
            | Self::Object { span, .. } => *span,
        }
    }

    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String { value, .. } => Some(value.as_ref()),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool { value, .. } => Some(*value),
            _ => None,
        }
    }

    #[must_use]
    pub fn number_lexeme(&self) -> Option<&str> {
        match self {
            Self::Number { lexeme, .. } => Some(lexeme.as_ref()),
            _ => None,
        }
    }

    /// Return the exact quoted token, including its original escapes.
    #[must_use]
    pub fn string_lexeme(&self) -> Option<&str> {
        match self {
            Self::String { lexeme, .. } => Some(lexeme.as_ref()),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_i64(&self) -> Option<i64> {
        self.number_lexeme()?.parse().ok()
    }

    #[must_use]
    pub fn as_u64(&self) -> Option<u64> {
        self.number_lexeme()?.parse().ok()
    }

    #[must_use]
    pub fn as_array(&self) -> Option<&[Value<S>]> {
        match self {
            Self::Array { items, .. } => Some(items),
            _ => None,
        }
    }

    #[must_use]
    pub fn members(&self) -> Option<&[Member<S>]> {
        match self {
            Self::Object { members, .. } => Some(members),
            _ => None,
        }
    }

    /// Public-family lookup uses the last occurrence while the document retains
    /// every occurrence for strict authenticated projections.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Value<S>> {
        self.members()?
            .iter()
            .rev()
            .find(|member| member.name.as_ref() == name)
            .map(|member| &member.value)
    }

    #[must_use]
    pub fn occurrences(&self, name: &str) -> Vec<&Member<S>> {
        self.members()
            .into_iter()
            .flatten()
            .filter(|member| member.name.as_ref() == name)
            .collect()
    }

    #[must_use]
    pub fn contains_key(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    #[must_use]
    pub fn get_idx(&self, index: usize) -> Option<&Value<S>> {
        self.as_array()?.get(index)
    }

    #[must_use]
    pub fn get_str(&self, name: &str) -> Option<&str> {
        self.get(name)?.as_str()
    }

    #[must_use]
    pub fn get_i64(&self, name: &str) -> Option<i64> {
        self.get(name)?.as_i64()
    }

    #[must_use]
    pub fn get_u64(&self, name: &str) -> Option<u64> {
        self.get(name)?.as_u64()
    }

    #[must_use]
    pub fn get_bool(&self, name: &str) -> Option<bool> {
        self.get(name)?.as_bool()
    }
}

pub fn parse(source: &[u8], ambiguity: MemberAmbiguity) -> Result<Document, Diagnostic> {
    parse_with_limits(source, Limits::default(), ambiguity)
}

pub fn parse_with_limits(
    source: &[u8],
    limits: Limits,
    ambiguity: MemberAmbiguity,
) -> Result<Document, Diagnostic> {
    parse_stored(source, limits, ambiguity, str::to_owned)
}

/// Borrow unescaped strings and numeric lexemes from one transient document.
/// Syntax, limits, duplicate members and diagnostics use the same parser.
pub fn parse_borrowed(
    source: &[u8],
    ambiguity: MemberAmbiguity,
) -> Result<Document<Cow<'_, str>>, Diagnostic> {
    parse_stored(source, Limits::default(), ambiguity, Cow::Borrowed)
}

fn parse_stored<'a, S: AsRef<str> + From<String>>(
    source: &'a [u8],
    limits: Limits,
    ambiguity: MemberAmbiguity,
    store: fn(&'a str) -> S,
) -> Result<Document<S>, Diagnostic> {
    if source.len() > limits.max_input_bytes {
        return Err(Diagnostic {
            kind: SyntaxKind::InputTooLarge,
            path: Vec::new(),
            span: Span::new(0, source.len()),
        });
    }
    let mut parser = Parser {
        source,
        store,
        offset: 0,
        path: Vec::new(),
        limits,
        ambiguity,
        nodes: 0,
    };
    parser.skip_whitespace();
    let root = parser.value(0)?;
    parser.skip_whitespace();
    if parser.offset != source.len() {
        return Err(parser.error(SyntaxKind::TrailingData, parser.offset, parser.offset + 1));
    }
    Ok(Document {
        root,
        source_len: source.len(),
    })
}

struct Parser<'a, S> {
    store: fn(&'a str) -> S,
    source: &'a [u8],
    offset: usize,
    path: Vec<PathSegment>,
    limits: Limits,
    ambiguity: MemberAmbiguity,
    nodes: usize,
}

impl<S: AsRef<str> + From<String>> Parser<'_, S> {
    fn value(&mut self, depth: usize) -> Result<Value<S>, Diagnostic> {
        if depth > self.limits.max_depth {
            return Err(self.point_error(SyntaxKind::NestingTooDeep));
        }
        self.nodes = self.nodes.saturating_add(1);
        if self.nodes > self.limits.max_nodes {
            return Err(self.point_error(SyntaxKind::NodeLimit));
        }
        self.skip_whitespace();
        match self.peek() {
            Some(b'n') => self.literal(b"null", |span| Value::Null { span }),
            Some(b't') => self.literal_bool(b"true", true),
            Some(b'f') => self.literal_bool(b"false", false),
            Some(b'"') => {
                let (value, lexeme, span) = self.string()?;
                Ok(Value::String {
                    value,
                    lexeme,
                    span,
                })
            }
            Some(b'[') => self.array(depth),
            Some(b'{') => self.object(depth),
            Some(b'-' | b'0'..=b'9') => self.number(),
            Some(_) => Err(self.point_error(SyntaxKind::UnexpectedToken)),
            None => Err(self.point_error(SyntaxKind::UnexpectedEnd)),
        }
    }

    fn literal(
        &mut self,
        expected: &[u8],
        constructor: fn(Span) -> Value<S>,
    ) -> Result<Value<S>, Diagnostic> {
        let start = self.offset;
        if !self.remaining().starts_with(expected) {
            return Err(self.point_error(SyntaxKind::UnexpectedToken));
        }
        self.offset += expected.len();
        Ok(constructor(Span::new(start, self.offset)))
    }

    fn literal_bool(&mut self, expected: &[u8], value: bool) -> Result<Value<S>, Diagnostic> {
        let start = self.offset;
        if !self.remaining().starts_with(expected) {
            return Err(self.point_error(SyntaxKind::UnexpectedToken));
        }
        self.offset += expected.len();
        Ok(Value::Bool {
            value,
            span: Span::new(start, self.offset),
        })
    }

    fn number(&mut self) -> Result<Value<S>, Diagnostic> {
        let start = self.offset;
        self.consume_if(b'-');
        match self.peek() {
            Some(b'0') => {
                self.offset += 1;
                if self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
                    return Err(self.point_error(SyntaxKind::InvalidNumber));
                }
            }
            Some(b'1'..=b'9') => {
                self.offset += 1;
                self.consume_digits();
            }
            _ => return Err(self.point_error(SyntaxKind::InvalidNumber)),
        }
        if self.consume_if(b'.') {
            let fraction_start = self.offset;
            self.consume_digits();
            if self.offset == fraction_start {
                return Err(self.point_error(SyntaxKind::InvalidNumber));
            }
        }
        if self.peek().is_some_and(|byte| matches!(byte, b'e' | b'E')) {
            self.offset += 1;
            if self.peek().is_some_and(|byte| matches!(byte, b'+' | b'-')) {
                self.offset += 1;
            }
            let exponent_start = self.offset;
            self.consume_digits();
            if self.offset == exponent_start {
                return Err(self.point_error(SyntaxKind::InvalidNumber));
            }
        }
        let lexeme =
            std::str::from_utf8(&self.source[start..self.offset]).expect("JSON numbers are ASCII");
        let lexeme = (self.store)(lexeme);
        Ok(Value::Number {
            lexeme,
            span: Span::new(start, self.offset),
        })
    }

    fn array(&mut self, depth: usize) -> Result<Value<S>, Diagnostic> {
        let start = self.offset;
        self.offset += 1;
        let mut items = Vec::new();
        self.skip_whitespace();
        if self.consume_if(b']') {
            return Ok(Value::Array {
                items,
                span: Span::new(start, self.offset),
            });
        }
        loop {
            if items.len() >= self.limits.max_array_items {
                return Err(self.point_error(SyntaxKind::ArrayItemLimit));
            }
            self.path.push(PathSegment::Index(items.len()));
            let value = self.value(depth + 1);
            self.path.pop();
            items.push(value?);
            self.skip_whitespace();
            if self.consume_if(b']') {
                break;
            }
            if !self.consume_if(b',') {
                return Err(self.point_error(SyntaxKind::ExpectedCommaOrEnd));
            }
            self.skip_whitespace();
        }
        Ok(Value::Array {
            items,
            span: Span::new(start, self.offset),
        })
    }

    fn object(&mut self, depth: usize) -> Result<Value<S>, Diagnostic> {
        let start = self.offset;
        self.offset += 1;
        let mut members: Vec<Member<S>> = Vec::new();
        self.skip_whitespace();
        if self.consume_if(b'}') {
            return Ok(Value::Object {
                members,
                span: Span::new(start, self.offset),
            });
        }
        loop {
            if members.len() >= self.limits.max_object_members {
                return Err(self.point_error(SyntaxKind::ObjectMemberLimit));
            }
            if self.peek() != Some(b'"') {
                return Err(self.point_error(SyntaxKind::UnexpectedToken));
            }
            let member_start = self.offset;
            let (name, _name_lexeme, name_span) = self.string()?;
            self.skip_whitespace();
            if !self.consume_if(b':') {
                return Err(self.point_error(SyntaxKind::ExpectedColon));
            }
            let occurrence = members
                .iter()
                .filter(|member| member.name.as_ref() == name.as_ref())
                .count();
            self.path.push(PathSegment::Member {
                name: name.as_ref().to_owned(),
                occurrence,
            });
            if occurrence > 0 && self.ambiguity == MemberAmbiguity::Refuse {
                let duplicate =
                    self.error(SyntaxKind::DuplicateMember, name_span.start, name_span.end);
                self.path.pop();
                return Err(duplicate);
            }
            let value = self.value(depth + 1);
            self.path.pop();
            let value = value?;
            members.push(Member {
                name,
                name_span,
                span: Span::new(member_start, value.span().end),
                value,
            });
            self.skip_whitespace();
            if self.consume_if(b'}') {
                break;
            }
            if !self.consume_if(b',') {
                return Err(self.point_error(SyntaxKind::ExpectedCommaOrEnd));
            }
            self.skip_whitespace();
        }
        Ok(Value::Object {
            members,
            span: Span::new(start, self.offset),
        })
    }

    fn string(&mut self) -> Result<(S, S, Span), Diagnostic> {
        let start = self.offset;
        self.offset += 1;
        let content_start = self.offset;
        while self
            .peek()
            .is_some_and(|byte| (0x20..=0x7f).contains(&byte) && byte != b'"' && byte != b'\\')
        {
            self.offset += 1;
            if self.offset - content_start > self.limits.max_string_bytes {
                return Err(self.error(SyntaxKind::StringTooLarge, start, self.offset));
            }
        }
        if self.peek() == Some(b'"') {
            let text = std::str::from_utf8(&self.source[content_start..self.offset])
                .expect("ASCII string");
            self.offset += 1;
            let lexeme =
                std::str::from_utf8(&self.source[start..self.offset]).expect("ASCII string");
            return Ok((
                (self.store)(text),
                (self.store)(lexeme),
                Span::new(start, self.offset),
            ));
        }
        self.offset = content_start;
        let mut output = String::new();
        loop {
            if self.offset.saturating_sub(start + 1) > self.limits.max_string_bytes {
                return Err(self.error(SyntaxKind::StringTooLarge, start, self.offset));
            }
            let Some(byte) = self.peek() else {
                return Err(self.point_error(SyntaxKind::UnexpectedEnd));
            };
            match byte {
                b'"' => {
                    self.offset += 1;
                    let lexeme = std::str::from_utf8(&self.source[start..self.offset])
                        .expect("a valid JSON string is UTF-8");
                    return Ok((
                        S::from(output),
                        (self.store)(lexeme),
                        Span::new(start, self.offset),
                    ));
                }
                b'\\' => {
                    self.offset += 1;
                    self.escape(&mut output)?;
                }
                0x00..=0x1f => return Err(self.point_error(SyntaxKind::ControlCharacter)),
                0x20..=0x7f => {
                    output.push(byte as char);
                    self.offset += 1;
                }
                _ => {
                    let width = utf8_width(byte);
                    if width == 0 || self.offset + width > self.source.len() {
                        return Err(self.point_error(SyntaxKind::InvalidUtf8));
                    }
                    let text = std::str::from_utf8(&self.source[self.offset..self.offset + width])
                        .map_err(|_| self.point_error(SyntaxKind::InvalidUtf8))?;
                    output.push_str(text);
                    self.offset += width;
                }
            }
            if output.len() > self.limits.max_string_bytes {
                return Err(self.error(SyntaxKind::StringTooLarge, start, self.offset));
            }
        }
    }

    fn escape(&mut self, output: &mut String) -> Result<(), Diagnostic> {
        let Some(escaped) = self.peek() else {
            return Err(self.point_error(SyntaxKind::UnexpectedEnd));
        };
        self.offset += 1;
        match escaped {
            b'"' => output.push('"'),
            b'\\' => output.push('\\'),
            b'/' => output.push('/'),
            b'b' => output.push('\u{0008}'),
            b'f' => output.push('\u{000c}'),
            b'n' => output.push('\n'),
            b'r' => output.push('\r'),
            b't' => output.push('\t'),
            b'u' => {
                let first = self.hex_quad()?;
                let scalar = if (0xd800..=0xdbff).contains(&first) {
                    if !self.remaining().starts_with(b"\\u") {
                        return Err(self.point_error(SyntaxKind::InvalidUnicodeEscape));
                    }
                    self.offset += 2;
                    let second = self.hex_quad()?;
                    if !(0xdc00..=0xdfff).contains(&second) {
                        return Err(self.point_error(SyntaxKind::InvalidUnicodeEscape));
                    }
                    0x10000 + (((first - 0xd800) as u32) << 10) + (second - 0xdc00) as u32
                } else if (0xdc00..=0xdfff).contains(&first) {
                    return Err(self.point_error(SyntaxKind::InvalidUnicodeEscape));
                } else {
                    first as u32
                };
                output.push(
                    char::from_u32(scalar)
                        .ok_or_else(|| self.point_error(SyntaxKind::InvalidUnicodeEscape))?,
                );
            }
            _ => return Err(self.point_error(SyntaxKind::InvalidEscape)),
        }
        Ok(())
    }

    fn hex_quad(&mut self) -> Result<u16, Diagnostic> {
        let start = self.offset;
        if start + 4 > self.source.len() {
            return Err(self.point_error(SyntaxKind::UnexpectedEnd));
        }
        let mut value = 0u16;
        for _ in 0..4 {
            let digit = match self.source[self.offset] {
                b'0'..=b'9' => self.source[self.offset] - b'0',
                b'a'..=b'f' => self.source[self.offset] - b'a' + 10,
                b'A'..=b'F' => self.source[self.offset] - b'A' + 10,
                _ => {
                    return Err(self.error(
                        SyntaxKind::InvalidUnicodeEscape,
                        start,
                        self.offset + 1,
                    ))
                }
            };
            value = (value << 4) | u16::from(digit);
            self.offset += 1;
        }
        Ok(value)
    }

    fn skip_whitespace(&mut self) {
        while self
            .peek()
            .is_some_and(|byte| matches!(byte, b' ' | b'\n' | b'\r' | b'\t'))
        {
            self.offset += 1;
        }
    }

    fn consume_digits(&mut self) {
        while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
            self.offset += 1;
        }
    }

    fn consume_if(&mut self, expected: u8) -> bool {
        if self.peek() == Some(expected) {
            self.offset += 1;
            true
        } else {
            false
        }
    }

    fn peek(&self) -> Option<u8> {
        self.source.get(self.offset).copied()
    }

    fn remaining(&self) -> &[u8] {
        &self.source[self.offset..]
    }

    fn point_error(&self, kind: SyntaxKind) -> Diagnostic {
        let end = (self.offset + 1).min(self.source.len());
        self.error(kind, self.offset, end)
    }

    fn error(&self, kind: SyntaxKind, start: usize, end: usize) -> Diagnostic {
        Diagnostic {
            kind,
            path: self.path.clone(),
            span: Span::new(start, end),
        }
    }
}

fn utf8_width(first: u8) -> usize {
    match first {
        0xc2..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf4 => 4,
        _ => 0,
    }
}
