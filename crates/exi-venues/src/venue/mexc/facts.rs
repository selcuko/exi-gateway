//! Exact scalar projection of MEXC's public and private JSON.
use exi_contract::v1;
use serde_json::Value;

pub(super) fn document(body: &[u8]) -> Result<Value, String> {
    crate::venue::authenticated_from_slice(body).map_err(|e| e.to_string())
}
pub(super) fn payload(document: &Value) -> Result<&Value, String> {
    if document.get("success").is_some_and(|v| v != true)
        || document.get("code").is_some_and(|v| v != 0)
    {
        return Err(format!("MEXC reports {}", document));
    }
    document
        .get("data")
        .ok_or_else(|| "MEXC omitted data".to_owned())
}
pub(super) fn field<'a>(row: &'a Value, key: &str) -> Result<&'a Value, String> {
    row.get(key)
        .filter(|v| !v.is_null())
        .ok_or_else(|| format!("MEXC omitted {key}"))
}
pub(super) fn text(value: &Value) -> Result<String, String> {
    match value {
        Value::String(s) => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        _ => Err("MEXC scalar is not a string or number".to_owned()),
    }
}
pub(super) fn token(row: &Value, key: &str) -> Result<String, String> {
    text(field(row, key)?)
}
pub(super) fn integer(row: &Value, key: &str) -> Result<i64, String> {
    token(row, key)?
        .parse()
        .map_err(|_| format!("MEXC {key} is not an integer"))
}
pub(super) fn decimal(value: &Value) -> Result<v1::ExactDecimal, String> {
    crate::venue::parse_venue_decimal(text(value)?.as_bytes()).map_err(|e| e.to_string())
}
pub(super) fn amount(row: &Value, key: &str) -> Result<v1::ExactDecimal, String> {
    decimal(field(row, key)?)
}
pub(super) fn optional_amount(row: &Value, key: &str) -> Result<Option<v1::ExactDecimal>, String> {
    row.get(key)
        .filter(|v| !v.is_null())
        .map(decimal)
        .transpose()
}
pub(super) fn rows(value: &Value) -> Result<&[Value], String> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| "MEXC expected an array".to_owned())
}
pub(super) fn source_time(ms: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    }
}
pub(super) fn quantity(
    value: v1::ExactDecimal,
    unit: v1::HistoricalValueUnit,
    asset: Option<String>,
) -> v1::HistoricalQuantity {
    v1::HistoricalQuantity {
        value: Some(value),
        unit: unit as i32,
        asset,
    }
}
