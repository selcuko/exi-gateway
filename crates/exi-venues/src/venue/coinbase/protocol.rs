use exi_contract::{v1, ContractValidationError};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::borrow::Cow;
use thiserror::Error;

use crate::venue::{
    parse_venue_decimal, CatalogBuildError, CatalogNotRead, RawMembers, VenueDecimalError,
};

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("Coinbase response is malformed: {0}")]
    Malformed(&'static str),
    #[error("Coinbase response is missing field {0}")]
    Missing(&'static str),
    #[error("Coinbase catalog has no instrument {0}")]
    UnknownInstrument(String),
    #[error("{0}")]
    CatalogNotRead(#[from] CatalogNotRead),
    #[error("Coinbase catalog identity collision: {0}")]
    Collision(String),
    #[error("Coinbase catalog lock is poisoned")]
    Lock,
    #[error("Coinbase source fact is not established: {0}")]
    Unestablished(&'static str),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Catalog(#[from] CatalogBuildError),
}

pub fn decode<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, ProtocolError> {
    serde_json::from_slice(bytes).map_err(|_| ProtocolError::Malformed("JSON"))
}

pub fn read<'a, T: Deserialize<'a>>(
    row: &'a impl RawMembers,
    key: &'static str,
) -> Result<T, ProtocolError> {
    let raw = row.member(key).ok_or(ProtocolError::Missing(key))?;
    decode(raw.get().as_bytes())
}

/// A string member borrowed from its token, with `read`'s refusals. Only a
/// string that carries an escape is copied.
pub fn text<'a>(
    row: &'a impl RawMembers,
    key: &'static str,
) -> Result<Cow<'a, str>, ProtocolError> {
    let raw = row.member(key).ok_or(ProtocolError::Missing(key))?;
    match serde_json::from_str::<&str>(raw.get()) {
        Ok(text) => Ok(Cow::Borrowed(text)),
        Err(_) => decode::<String>(raw.get().as_bytes()).map(Cow::Owned),
    }
}

pub fn optional<'a, T: Deserialize<'a>>(
    row: &'a impl RawMembers,
    key: &'static str,
) -> Result<Option<T>, ProtocolError> {
    row.member(key)
        .filter(|raw| raw.get() != "null")
        .map(|raw| decode(raw.get().as_bytes()))
        .transpose()
}

pub fn decimal(
    row: &impl RawMembers,
    key: &'static str,
) -> Result<v1::ExactDecimal, ProtocolError> {
    raw_decimal(row.member(key).ok_or(ProtocolError::Missing(key))?)
}

pub fn optional_decimal(
    row: &impl RawMembers,
    key: &'static str,
) -> Result<Option<v1::ExactDecimal>, ProtocolError> {
    row.member(key)
        .filter(|raw| !matches!(raw.get(), "null" | "\"\""))
        .map(raw_decimal)
        .transpose()
}

/// Convert a native decimal into the contract's unit before imposing its
/// scale bound. A fractional fee at scale 20 can have exact bps at scale 16.
pub fn scaled_decimal(
    row: &impl RawMembers,
    key: &'static str,
    power_of_ten: i32,
) -> Result<v1::ExactDecimal, ProtocolError> {
    let raw = row.member(key).ok_or(ProtocolError::Missing(key))?;
    exi_contract::exact_decimal::parse_venue_decimal_with_power(raw.get().as_bytes(), power_of_ten)
        .map_err(Into::into)
}

pub fn raw_decimal(raw: &RawValue) -> Result<v1::ExactDecimal, ProtocolError> {
    parse_venue_decimal(raw.get().as_bytes()).map_err(Into::into)
}

pub fn integer(row: &impl RawMembers, key: &'static str) -> Result<i64, ProtocolError> {
    let raw = row.member(key).ok_or(ProtocolError::Missing(key))?;
    serde_json::from_str(raw.get())
        .or_else(|_| {
            serde_json::from_str::<String>(raw.get())
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| serde_json::Error::io(std::io::Error::other("invalid integer")))
        })
        .map_err(|_| ProtocolError::Malformed(key))
}

pub fn rfc3339(value: &str, kind: v1::TimestampKind) -> Result<v1::Timestamp, ProtocolError> {
    let date = time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
        .map_err(|_| ProtocolError::Malformed("RFC3339 timestamp"))?;
    let nanos = date.unix_timestamp_nanos();
    for (divisor, unit) in [
        (1_i128, v1::TimeUnit::Nanoseconds),
        (1_000, v1::TimeUnit::Microseconds),
        (1_000_000, v1::TimeUnit::Milliseconds),
        (1_000_000_000, v1::TimeUnit::Seconds),
    ] {
        if nanos.rem_euclid(divisor) == 0 {
            if let Ok(epoch_value) = i64::try_from(nanos.div_euclid(divisor)) {
                return Ok(v1::Timestamp {
                    epoch_value,
                    unit: unit as i32,
                    kind: kind as i32,
                });
            }
        }
    }
    Err(ProtocolError::Malformed("exact timestamp range"))
}

pub fn timestamp_ms(epoch_value: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::{RawFields, RawObject};

    const ROW: &str = r#"{"side":"bid","event_time":"2026-11-05T00:00:00\/Z","n":7}"#;

    /// `text` borrows a plain string, copies only an escaped one, and refuses
    /// a missing member and another type exactly as `read::<String>` does, in
    /// both object forms.
    fn text_cases(row: &impl RawMembers) {
        assert!(matches!(text(row, "side"), Ok(Cow::Borrowed("bid"))));
        assert!(matches!(
            text(row, "event_time"),
            Ok(Cow::Owned(value)) if value == "2026-11-05T00:00:00/Z"
        ));
        assert_eq!(
            read::<String>(row, "event_time").expect("the escaped string reads"),
            "2026-11-05T00:00:00/Z"
        );
        assert!(matches!(
            text(row, "n"),
            Err(ProtocolError::Malformed("JSON"))
        ));
        assert!(matches!(
            read::<String>(row, "n"),
            Err(ProtocolError::Malformed("JSON"))
        ));
        assert!(matches!(
            text(row, "absent"),
            Err(ProtocolError::Missing("absent"))
        ));
        assert!(matches!(
            read::<String>(row, "absent"),
            Err(ProtocolError::Missing("absent"))
        ));
    }

    #[test]
    fn text_borrows_unless_escaped_and_keeps_reads_refusals() {
        let borrowed: RawFields<'_> = serde_json::from_str(ROW).expect("test row parses");
        text_cases(&borrowed);
        let owned: RawObject = serde_json::from_str(ROW).expect("test row parses");
        text_cases(&owned);
    }
}
