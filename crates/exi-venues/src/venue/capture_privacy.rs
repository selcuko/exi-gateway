//! The account-identifier rule for retained private venue bytes. The private
//! capture tool refuses a body this rule matches before writing it, and the
//! EXI suite refuses a retained one.

use serde_json::Value;

/// A field name with ASCII letters and digits only, lowercased, so
/// `accountId`, `account_id` and `AccountID` compare equal.
#[must_use]
pub fn normalized_key(key: &str) -> String {
    key.chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

fn identifier_key(key: &str) -> bool {
    matches!(
        normalized_key(key).as_str(),
        "accountid"
            | "accountuid"
            | "accountnumber"
            | "customerid"
            | "memberid"
            | "subaccountid"
            | "subaccountuid"
            | "userid"
            | "uid"
            | "walletid"
    )
}

fn json_has_identifier(value: &Value) -> bool {
    match value {
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            (identifier_key(key) && !value.is_null() && value.as_str() != Some(""))
                || json_has_identifier(value)
        }),
        Value::Array(items) => items.iter().any(json_has_identifier),
        _ => false,
    }
}

/// Whether a JSON or form-encoded body states an account identifier under an
/// identifier field name. An empty or null value states none.
#[must_use]
pub fn contains_account_identifier(bytes: &[u8]) -> bool {
    if serde_json::from_slice::<Value>(bytes)
        .ok()
        .is_some_and(|value| json_has_identifier(&value))
    {
        return true;
    }
    url::form_urlencoded::parse(bytes).any(|(key, value)| identifier_key(&key) && !value.is_empty())
}
