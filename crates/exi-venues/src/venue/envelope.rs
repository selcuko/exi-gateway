//! Borrowed top-level envelope reads for public control-frame classification.
//!
//! A public session classifies every text frame before the decoder reads it.
//! Classification needs a few top-level members and most frames carry none of
//! them, so the envelope is scanned once and each wanted member is borrowed in
//! place instead of building a `serde_json::Value` tree.
//!
//! A member that is read keeps `Value`'s semantics: a duplicate key takes its
//! last occurrence, an escaped key matches its unescaped name, a value of the
//! wrong type reads as absent, and a nested control object materializes as the
//! same `Value` a whole-document parse would build.
//!
//! The probe's acceptance boundary is wider than that parse's in two places,
//! because unknown members take serde's ignored-value path and read members are
//! borrowed as raw text:
//!
//! - There is no recursion limit. A member nested deeper than 128 levels is
//!   skipped when unknown, while the envelope and every other member still
//!   classify. A read member nested that deep is absent to a typed read, while
//!   a nullness test (`is_null`) sees it as present and non-null.
//! - A skipped string's escapes are consumed without surrogate-pairing
//!   validation, so a lone-surrogate escape is accepted. A read member whose
//!   raw text contains one is absent to a typed read, while a nullness test
//!   (`is_null`) sees it as present and non-null.

use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use serde_json::Value;
use std::borrow::Cow;
use std::fmt;

use super::json::RawKey;

/// The top-level members the venue control classifiers read.
#[derive(Default)]
pub(crate) struct Envelope<'a> {
    pub(crate) arg: Option<&'a RawValue>,
    pub(crate) channel: Option<&'a RawValue>,
    pub(crate) code: Option<&'a RawValue>,
    pub(crate) data: Option<&'a RawValue>,
    pub(crate) error: Option<&'a RawValue>,
    pub(crate) event: Option<&'a RawValue>,
    pub(crate) feed: Option<&'a RawValue>,
    pub(crate) id: Option<&'a RawValue>,
    pub(crate) kind: Option<&'a RawValue>,
    pub(crate) message: Option<&'a RawValue>,
    pub(crate) method: Option<&'a RawValue>,
    pub(crate) msg: Option<&'a RawValue>,
    pub(crate) op: Option<&'a RawValue>,
    pub(crate) payload: Option<&'a RawValue>,
    pub(crate) product_ids: Option<&'a RawValue>,
    pub(crate) req_id: Option<&'a RawValue>,
    pub(crate) result: Option<&'a RawValue>,
    pub(crate) ret_msg: Option<&'a RawValue>,
    pub(crate) success: Option<&'a RawValue>,
}

/// Reads the envelope of one JSON object; anything else is refused.
pub(crate) fn parse(text: &str) -> Option<Envelope<'_>> {
    serde_json::from_str(text).ok()
}

struct EnvelopeVisitor;

impl<'de> Visitor<'de> for EnvelopeVisitor {
    type Value = Envelope<'de>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut envelope = Envelope::default();
        while let Some(key) = map.next_key::<RawKey<'de>>()? {
            match key.as_str() {
                "arg" => envelope.arg = Some(map.next_value()?),
                "channel" => envelope.channel = Some(map.next_value()?),
                "code" => envelope.code = Some(map.next_value()?),
                "data" => envelope.data = Some(map.next_value()?),
                "error" => envelope.error = Some(map.next_value()?),
                "event" => envelope.event = Some(map.next_value()?),
                "feed" => envelope.feed = Some(map.next_value()?),
                "id" => envelope.id = Some(map.next_value()?),
                "message" => envelope.message = Some(map.next_value()?),
                "method" => envelope.method = Some(map.next_value()?),
                "msg" => envelope.msg = Some(map.next_value()?),
                "op" => envelope.op = Some(map.next_value()?),
                "payload" => envelope.payload = Some(map.next_value()?),
                "product_ids" => envelope.product_ids = Some(map.next_value()?),
                "req_id" => envelope.req_id = Some(map.next_value()?),
                "result" => envelope.result = Some(map.next_value()?),
                "ret_msg" => envelope.ret_msg = Some(map.next_value()?),
                "success" => envelope.success = Some(map.next_value()?),
                "type" => envelope.kind = Some(map.next_value()?),
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(envelope)
    }
}

impl<'de> Deserialize<'de> for Envelope<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(EnvelopeVisitor)
    }
}

/// A string member, unescaped only when it is read.
pub(crate) fn text(value: Option<&RawValue>) -> Option<Cow<'_, str>> {
    let raw = value?;
    if raw.get().as_bytes().first() != Some(&b'"') {
        return None;
    }
    serde_json::from_str(raw.get()).ok()
}

/// An unsigned integer member.
pub(crate) fn unsigned(value: Option<&RawValue>) -> Option<u64> {
    serde_json::from_str(value?.get()).ok()
}

/// A signed integer member.
pub(crate) fn integer(value: Option<&RawValue>) -> Option<i64> {
    serde_json::from_str(value?.get()).ok()
}

/// A boolean member.
pub(crate) fn boolean(value: Option<&RawValue>) -> Option<bool> {
    serde_json::from_str(value?.get()).ok()
}

/// Whether the member is present and null.
pub(crate) fn is_null(value: &RawValue) -> bool {
    value.get() == "null"
}

/// An object or array member that classification needs to inspect.
pub(crate) fn value(value: Option<&RawValue>) -> Option<Value> {
    serde_json::from_str(value?.get()).ok()
}
