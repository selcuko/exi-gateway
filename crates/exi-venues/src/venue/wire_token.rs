//! One venue scalar kept as its verbatim source token.
//!
//! Identifiers and money arrive as either a JSON string or a bare JSON number.
//! Holding the source token — never a parsed number — keeps every digit the
//! venue wrote and keeps the decimal lexer the sole reader of those digits.

use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

#[derive(Debug, Clone)]
pub struct WireToken(Box<RawValue>);

impl WireToken {
    /// The verbatim source token, quotes included when the venue quoted it.
    pub fn json_token(&self) -> &[u8] {
        self.0.get().as_bytes()
    }

    /// Decoded text: a JSON string yields its unescaped value, every other
    /// scalar yields its exact source lexeme.
    pub fn as_string(&self) -> String {
        let token = self.0.get();
        if token.starts_with('"') {
            serde_json::from_str(token).expect("RawValue holds one validated JSON value")
        } else {
            token.to_owned()
        }
    }

    /// The literal `0` token, for venues that omit an optional amount.
    pub fn zero() -> Self {
        Self(RawValue::from_string("0".to_owned()).expect("0 is a JSON number"))
    }

    /// A token holding one already-parsed integer identifier, for a venue that
    /// reports an order id the decoder reads as a number rather than as a token.
    pub fn from_i64(value: i64) -> Self {
        Self(RawValue::from_string(value.to_string()).expect("an integer is a JSON number"))
    }
}

impl<'de> Deserialize<'de> for WireToken {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        match raw.get().as_bytes().first() {
            Some(b'"' | b'-' | b'0'..=b'9') => Ok(Self(raw)),
            _ => Err(D::Error::custom(
                "venue scalar must be a JSON string or number",
            )),
        }
    }
}

/// Rows a venue sends either bare or wrapped in an array.
///
/// Dispatch is on the source token, not `#[serde(untagged)]`: serde's untagged
/// buffering cannot carry a [`WireToken`], so an untagged enum over any row
/// holding one compiles and then refuses every live document.
#[derive(Debug)]
pub struct OneOrMany<T>(pub Vec<T>);

impl<'de, T: DeserializeOwned> Deserialize<'de> for OneOrMany<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        let token = raw.get().trim_start();
        if token.starts_with('[') {
            serde_json::from_str(token).map(Self)
        } else {
            serde_json::from_str(token).map(|row| Self(vec![row]))
        }
        .map_err(D::Error::custom)
    }
}
