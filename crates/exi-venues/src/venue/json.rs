use exi_contract::v1;
use serde::de::{Deserialize, Deserializer, Visitor};
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use std::borrow::{Borrow, Cow};
use std::collections::BTreeMap;
use std::fmt;

use super::{parse_venue_decimal, VenueDecodeError};

/// A JSON object whose members own their names and source tokens. The public
/// frame decoders read [`RawFields`] instead; the REST, private and supplement
/// readers still read this form.
pub type RawObject = BTreeMap<String, Box<RawValue>>;

/// A JSON object read in place: every member borrows its name and source
/// token from the document, so reading one allocates only the map's nodes,
/// plus a copy of any name that carries an escape.
pub type RawFields<'a> = BTreeMap<RawKey<'a>, &'a RawValue>;

/// The member lookup the raw accessors share, for an owned or a borrowed
/// object.
pub trait RawMembers {
    fn member(&self, name: &str) -> Option<&RawValue>;
}

impl RawMembers for RawObject {
    fn member(&self, name: &str) -> Option<&RawValue> {
        self.get(name).map(AsRef::as_ref)
    }
}

impl RawMembers for RawFields<'_> {
    fn member(&self, name: &str) -> Option<&RawValue> {
        self.get(name).copied()
    }
}

/// A member name borrowed from the document, or its unescaped copy when the
/// name carries an escape. It compares as its text, so a [`RawFields`] is
/// looked up by `&str`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RawKey<'a>(Cow<'a, str>);

impl RawKey<'_> {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for RawKey<'_> {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for RawKey<'a> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct NameVisitor;

        impl<'de> Visitor<'de> for NameVisitor {
            type Value = RawKey<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an object member name")
            }

            fn visit_borrowed_str<E: serde::de::Error>(
                self,
                name: &'de str,
            ) -> Result<Self::Value, E> {
                Ok(RawKey(Cow::Borrowed(name)))
            }

            fn visit_str<E: serde::de::Error>(self, name: &str) -> Result<Self::Value, E> {
                Ok(RawKey(Cow::Owned(name.to_owned())))
            }

            fn visit_string<E: serde::de::Error>(self, name: String) -> Result<Self::Value, E> {
                Ok(RawKey(Cow::Owned(name)))
            }
        }

        deserializer.deserialize_str(NameVisitor)
    }
}

pub fn object<'a>(
    value: &'a Value,
    field_name: &'static str,
) -> Result<&'a Map<String, Value>, VenueDecodeError> {
    value.as_object().ok_or(VenueDecodeError::TypeMismatch {
        field: field_name,
        expected: "object",
    })
}

pub fn field<'a>(
    object: &'a Map<String, Value>,
    name: &'static str,
) -> Result<&'a Value, VenueDecodeError> {
    object.get(name).ok_or(VenueDecodeError::MissingField(name))
}

pub fn string(object: &Map<String, Value>, name: &'static str) -> Result<String, VenueDecodeError> {
    field(object, name)?
        .as_str()
        .map(ToOwned::to_owned)
        .ok_or(VenueDecodeError::TypeMismatch {
            field: name,
            expected: "string",
        })
}

/// A string field the venue must fill; an empty string is refused.
pub fn nonempty_string(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<String, VenueDecodeError> {
    field(object, name)?
        .as_str()
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .ok_or(VenueDecodeError::TypeMismatch {
            field: name,
            expected: "non-empty string",
        })
}

pub fn integer(object: &Map<String, Value>, name: &'static str) -> Result<i64, VenueDecodeError> {
    field(object, name)?
        .as_i64()
        .ok_or(VenueDecodeError::TypeMismatch {
            field: name,
            expected: "integer",
        })
}

pub fn unsigned(object: &Map<String, Value>, name: &'static str) -> Result<u64, VenueDecodeError> {
    field(object, name)?
        .as_u64()
        .ok_or(VenueDecodeError::TypeMismatch {
            field: name,
            expected: "unsigned integer",
        })
}

pub fn boolean(object: &Map<String, Value>, name: &'static str) -> Result<bool, VenueDecodeError> {
    field(object, name)?
        .as_bool()
        .ok_or(VenueDecodeError::TypeMismatch {
            field: name,
            expected: "boolean",
        })
}

pub fn optional_i64(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<i64>, VenueDecodeError> {
    object
        .get(name)
        .map(|value| {
            value.as_i64().ok_or(VenueDecodeError::TypeMismatch {
                field: name,
                expected: "integer",
            })
        })
        .transpose()
}

pub fn optional_u64(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<u64>, VenueDecodeError> {
    object
        .get(name)
        .map(|value| {
            value.as_u64().ok_or(VenueDecodeError::TypeMismatch {
                field: name,
                expected: "unsigned integer",
            })
        })
        .transpose()
}

pub fn optional_bool(
    object: &Map<String, Value>,
    name: &'static str,
) -> Result<Option<bool>, VenueDecodeError> {
    object
        .get(name)
        .map(|value| {
            value.as_bool().ok_or(VenueDecodeError::TypeMismatch {
                field: name,
                expected: "boolean",
            })
        })
        .transpose()
}

/// The member at `name` read as `T`, or the missing-field refusal, or the
/// type refusal naming the `expected` shape.
fn member_as<'a, T: Deserialize<'a>>(
    object: &'a impl RawMembers,
    name: &'static str,
    expected: &'static str,
) -> Result<T, VenueDecodeError> {
    let raw = raw_field(object, name)?;
    serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
        field: name,
        expected,
    })
}

pub fn raw_object_field(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<RawObject, VenueDecodeError> {
    member_as(object, name, "object")
}

/// The object member at `name`, read in place.
pub fn raw_fields_field<'a>(
    object: &'a impl RawMembers,
    name: &'static str,
) -> Result<RawFields<'a>, VenueDecodeError> {
    member_as(object, name, "object")
}

pub fn raw_array_field(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<Vec<RawObject>, VenueDecodeError> {
    member_as(object, name, "array of objects")
}

pub fn decimal(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    decimal_value(
        object
            .member(name)
            .ok_or(VenueDecodeError::MissingField(name))?,
        name,
    )
}

/// An empty string is the venues' spelling of "no value here", never a decimal.
pub fn optional_decimal(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<Option<v1::ExactDecimal>, VenueDecodeError> {
    object
        .member(name)
        .filter(|value| value.get() != r#""""#)
        .map(|value| decimal_value(value, name))
        .transpose()
}

pub fn decimal_value(
    value: &RawValue,
    name: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    let token = value.get().as_bytes();
    if !token
        .first()
        .is_some_and(|byte| matches!(*byte, b'"' | b'-' | b'0'..=b'9'))
    {
        return Err(VenueDecodeError::TypeMismatch {
            field: name,
            expected: "decimal string or number",
        });
    }
    parse_venue_decimal(token).map_err(|error| VenueDecodeError::InvalidDecimal {
        field: name,
        message: error.to_string(),
    })
}

/// A decimal the venue may send as a JSON number in exponent notation, such as
/// `-2.900729166667e-06`. The exponent only moves the decimal point, so the read
/// stays exact.
pub fn optional_exponent_decimal(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<Option<v1::ExactDecimal>, VenueDecodeError> {
    optional_decimal(object, name)
}

/// A decimal the venue sends as a bare string outside JSON. It is read as the
/// quoted token would be: text that is not empty and neither starts nor ends
/// with a quote unquotes to itself, so it is lexed in place; any other text is
/// quoted first, which keeps its refusal.
pub fn decimal_text(value: &str, name: &'static str) -> Result<v1::ExactDecimal, VenueDecodeError> {
    let parsed = if value.is_empty() || value.starts_with('"') || value.ends_with('"') {
        parse_venue_decimal(format!("\"{value}\"").as_bytes())
    } else {
        parse_venue_decimal(value.as_bytes())
    };
    parsed.map_err(|error| VenueDecodeError::InvalidDecimal {
        field: name,
        message: error.to_string(),
    })
}

/// The value at `index` of one positional row.
pub fn row_value<'a>(
    row: &'a [impl Borrow<RawValue>],
    index: usize,
    name: &'static str,
) -> Result<&'a RawValue, VenueDecodeError> {
    row.get(index)
        .map(Borrow::borrow)
        .ok_or(VenueDecodeError::MissingField(name))
}

pub fn ladder(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<Vec<v1::DepthLevel>, VenueDecodeError> {
    let raw = object
        .member(name)
        .ok_or(VenueDecodeError::MissingField(name))?;
    let rows: Vec<Vec<&RawValue>> =
        serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
            field: name,
            expected: "array of depth levels",
        })?;
    rows.iter()
        .map(|row| {
            let price = row
                .first()
                .ok_or(VenueDecodeError::MissingField("depth_level.price"))?;
            let quantity = row
                .get(1)
                .ok_or(VenueDecodeError::MissingField("depth_level.quantity"))?;
            Ok(v1::DepthLevel {
                price: Some(decimal_value(price, "depth_level.price")?),
                quantity: Some(decimal_value(quantity, "depth_level.quantity")?),
                source_sequence: None,
            })
        })
        .collect()
}

/// The raw member at `name`, or the missing-field refusal.
pub fn raw_field<'a>(
    object: &'a impl RawMembers,
    name: &'static str,
) -> Result<&'a RawValue, VenueDecodeError> {
    object
        .member(name)
        .ok_or(VenueDecodeError::MissingField(name))
}

/// A required string member, read from its own token instead of a JSON tree.
pub fn raw_string(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<String, VenueDecodeError> {
    let raw = raw_field(object, name)?;
    serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
        field: name,
        expected: "string",
    })
}

/// A required string member that must not be empty.
pub fn raw_nonempty_string(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<String, VenueDecodeError> {
    raw_nonempty_str(object, name).map(Cow::into_owned)
}

/// A required non-empty string member, borrowed from its token. Only a string
/// that carries an escape is copied, because its text differs from the token.
pub fn raw_nonempty_str<'a>(
    object: &'a impl RawMembers,
    name: &'static str,
) -> Result<Cow<'a, str>, VenueDecodeError> {
    let token = raw_field(object, name)?.get();
    serde_json::from_str::<&str>(token)
        .map(Cow::Borrowed)
        .or_else(|_| serde_json::from_str::<String>(token).map(Cow::Owned))
        .ok()
        .filter(|value| !value.is_empty())
        .ok_or(VenueDecodeError::TypeMismatch {
            field: name,
            expected: "non-empty string",
        })
}

/// A required string member where a missing member, another type and an empty
/// string are all the missing-field refusal.
pub fn raw_required_string(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<String, VenueDecodeError> {
    object
        .member(name)
        .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
        .filter(|value| !value.is_empty())
        .ok_or(VenueDecodeError::MissingField(name))
}

pub fn raw_integer(object: &impl RawMembers, name: &'static str) -> Result<i64, VenueDecodeError> {
    let raw = raw_field(object, name)?;
    serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
        field: name,
        expected: "integer",
    })
}

pub fn raw_unsigned(object: &impl RawMembers, name: &'static str) -> Result<u64, VenueDecodeError> {
    let raw = raw_field(object, name)?;
    serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
        field: name,
        expected: "unsigned integer",
    })
}

pub fn raw_boolean(object: &impl RawMembers, name: &'static str) -> Result<bool, VenueDecodeError> {
    let raw = raw_field(object, name)?;
    serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
        field: name,
        expected: "boolean",
    })
}

/// A string member when present; a missing member reads as absent and any
/// other type is refused.
pub fn raw_optional_string(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<Option<String>, VenueDecodeError> {
    object
        .member(name)
        .map(|raw| {
            serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
                field: name,
                expected: "string",
            })
        })
        .transpose()
}

/// A string member that must not be empty when present.
pub fn raw_optional_nonempty_string(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<Option<String>, VenueDecodeError> {
    raw_optional_string(object, name).map(|value| value.filter(|value| !value.is_empty()))
}

/// A string member's text, with a missing member and any other type reading as
/// absent.
pub fn raw_text(object: &impl RawMembers, name: &'static str) -> Option<String> {
    object
        .member(name)
        .and_then(|raw| serde_json::from_str(raw.get()).ok())
}

pub fn raw_optional_bool(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<Option<bool>, VenueDecodeError> {
    object
        .member(name)
        .map(|raw| {
            serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
                field: name,
                expected: "boolean",
            })
        })
        .transpose()
}

/// An array of objects, each read in place. A member that is not an array and
/// an array holding a non-object row keep their separate refusals.
pub fn raw_fields_rows<'a>(
    object: &'a impl RawMembers,
    name: &'static str,
) -> Result<Vec<RawFields<'a>>, VenueDecodeError> {
    let raw = raw_field(object, name)?;
    match serde_json::from_str(raw.get()) {
        Ok(rows) => Ok(rows),
        Err(_) => {
            if serde_json::from_str::<Vec<&RawValue>>(raw.get()).is_ok() {
                Err(VenueDecodeError::TypeMismatch {
                    field: name,
                    expected: "array of objects",
                })
            } else {
                Err(VenueDecodeError::TypeMismatch {
                    field: name,
                    expected: "array",
                })
            }
        }
    }
}

pub fn raw_optional_i64(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<Option<i64>, VenueDecodeError> {
    object
        .member(name)
        .map(|raw| {
            serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
                field: name,
                expected: "integer",
            })
        })
        .transpose()
}

pub fn raw_optional_u64(
    object: &impl RawMembers,
    name: &'static str,
) -> Result<Option<u64>, VenueDecodeError> {
    object
        .member(name)
        .map(|raw| {
            serde_json::from_str(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
                field: name,
                expected: "unsigned integer",
            })
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn members(text: &str) -> RawObject {
        serde_json::from_str(text).expect("test object parses")
    }

    #[test]
    fn nonempty_str_borrows_unless_the_token_carries_an_escape() {
        let plain = members(r#"{"feed":"book"}"#);
        assert!(matches!(
            raw_nonempty_str(&plain, "feed"),
            Ok(Cow::Borrowed("book"))
        ));
        let escaped = members(r#"{"feed":"spot\/book"}"#);
        assert!(matches!(
            raw_nonempty_str(&escaped, "feed"),
            Ok(Cow::Owned(text)) if text == "spot/book"
        ));
        for text in [r#"{"feed":""}"#, r#"{"feed":7}"#, r#"{"feed":null}"#] {
            let refusal = VenueDecodeError::TypeMismatch {
                field: "feed",
                expected: "non-empty string",
            };
            assert_eq!(raw_nonempty_str(&members(text), "feed"), Err(refusal));
        }
        assert_eq!(
            raw_nonempty_str(&members("{}"), "feed"),
            Err(VenueDecodeError::MissingField("feed"))
        );
    }

    const LADDERS: &str = r#"{"bids":[["0.1","2"],[3,"0.00000001","x",{"n":1}]],"empty":[],"short":[["1"]],"bare":[[]],"flat":"1"}"#;

    /// The shared depth ladder's values and refusals, for any object form.
    fn ladder_cases(object: &impl RawMembers) {
        let decimal = |token: &str| parse_venue_decimal(token.as_bytes()).expect("test decimal");
        let level = |price: &str, quantity: &str| v1::DepthLevel {
            price: Some(decimal(price)),
            quantity: Some(decimal(quantity)),
            source_sequence: None,
        };
        assert_eq!(
            ladder(object, "bids"),
            Ok(vec![
                level("\"0.1\"", "\"2\""),
                level("3", "\"0.00000001\"")
            ])
        );
        assert_eq!(ladder(object, "empty"), Ok(Vec::new()));
        assert_eq!(
            ladder(object, "short"),
            Err(VenueDecodeError::MissingField("depth_level.quantity"))
        );
        assert_eq!(
            ladder(object, "bare"),
            Err(VenueDecodeError::MissingField("depth_level.price"))
        );
        assert_eq!(
            ladder(object, "flat"),
            Err(VenueDecodeError::TypeMismatch {
                field: "flat",
                expected: "array of depth levels",
            })
        );
        assert_eq!(
            ladder(object, "asks"),
            Err(VenueDecodeError::MissingField("asks"))
        );
    }

    /// Every ladder caller, WebSocket or REST, reads the first two tokens of
    /// each row as price and quantity, skips the rest of the row, and keeps
    /// the same refusals whether its object is owned or borrowed.
    #[test]
    fn ladder_reads_row_tokens_from_either_object_form() {
        ladder_cases(&members(LADDERS));
        let borrowed: RawFields<'_> = serde_json::from_str(LADDERS).expect("test object parses");
        ladder_cases(&borrowed);
    }

    /// An escaped member name matches its unescaped text, and the last of
    /// duplicate members wins whichever of them is escaped, in both object
    /// forms.
    #[test]
    fn escaped_and_duplicate_names_read_alike_in_either_form() {
        for (text, members_read, token) in [
            (r#"{"a\/b":1}"#, 1, "1"),
            (r#"{"a/b":1,"a/b":2}"#, 1, "2"),
            (r#"{"a/b":1,"a\/b":2}"#, 1, "2"),
            (r#"{"a\/b":1,"a/b":2}"#, 1, "2"),
        ] {
            let owned = members(text);
            let borrowed: RawFields<'_> = serde_json::from_str(text).expect("test object parses");
            assert_eq!(
                owned.member("a/b").map(RawValue::get),
                Some(token),
                "{text}"
            );
            assert_eq!(
                borrowed.member("a/b").map(RawValue::get),
                Some(token),
                "{text}"
            );
            assert_eq!(
                (owned.len(), borrowed.len()),
                (members_read, members_read),
                "{text}"
            );
        }
    }

    /// The row reader returns each row in place and keeps two separate
    /// refusals: a member that is not an array, and an array holding a row
    /// that is not an object.
    #[test]
    fn fields_rows_read_in_place_and_keep_both_refusals() {
        let text = r#"{"rows":[{"p":"1"},{"p":"2"}],"empty":[],"flat":"x","mixed":[{"p":"1"},3]}"#;
        let object: RawFields<'_> = serde_json::from_str(text).expect("test object parses");
        let read = |rows: Vec<RawFields<'_>>| {
            rows.iter()
                .map(|row| row.member("p").map(|token| token.get().to_owned()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            raw_fields_rows(&object, "rows").map(read),
            Ok(vec![Some(r#""1""#.to_owned()), Some(r#""2""#.to_owned())])
        );
        assert_eq!(raw_fields_rows(&object, "empty").map(read), Ok(Vec::new()));
        let mismatch = |field: &'static str, expected: &'static str| {
            Err(VenueDecodeError::TypeMismatch { field, expected })
        };
        assert_eq!(
            raw_fields_rows(&object, "flat").map(read),
            mismatch("flat", "array")
        );
        assert_eq!(
            raw_fields_rows(&object, "mixed").map(read),
            mismatch("mixed", "array of objects")
        );
        assert_eq!(
            raw_fields_rows(&object, "absent").map(read),
            Err(VenueDecodeError::MissingField("absent"))
        );
    }

    /// `decimal_text` reads bare text exactly as its quoted token, including
    /// every refusal, whether the text is lexed in place or quoted first.
    #[test]
    fn decimal_text_reads_as_its_quoted_token() {
        for text in [
            "0.00000001",
            "1500",
            "-2.5",
            "1e-8",
            "0001.10",
            ".5",
            "1.",
            " 1",
            "abc",
            "1\"2",
            "",
            "\"",
            "\"1",
            "1\"",
            "\"1\"",
        ] {
            let quoted = parse_venue_decimal(format!("\"{text}\"").as_bytes()).map_err(|error| {
                VenueDecodeError::InvalidDecimal {
                    field: "text",
                    message: error.to_string(),
                }
            });
            assert_eq!(decimal_text(text, "text"), quoted, "{text:?}");
        }
    }
}
