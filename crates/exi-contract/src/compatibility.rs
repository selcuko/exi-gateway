//! Non-Protobuf compatibility seams that survive discovery negotiation.
//!
//! Contract 20.0.0 removed `NegotiateContract`, `Describe`, `Health` and
//! `StreamHealth`: a consumer reads readiness once and compares the reported
//! build identity locally, so nothing here negotiates a feature set.

use crate::contract_version;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedContractVersionError {
    Malformed,
    Incompatible { actual: u32, expected: u32 },
}

impl fmt::Display for FeedContractVersionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed => {
                formatter.write_str("feed contract version is not canonical MAJOR.MINOR.PATCH")
            }
            Self::Incompatible { actual, expected } => write!(
                formatter,
                "feed contract major {actual} is incompatible with {expected}"
            ),
        }
    }
}

impl std::error::Error for FeedContractVersionError {}

/// Validate the persisted text identity used at non-Protobuf storage seams.
/// Wire identity and policy persistence share the generated contract major.
pub fn require_compatible_feed_contract_version(
    value: &str,
) -> Result<(), FeedContractVersionError> {
    let mut parts = value.split('.');
    let parsed = [parts.next(), parts.next(), parts.next()]
        .map(|part| parse_canonical_component(part.ok_or(FeedContractVersionError::Malformed)))
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    if parts.next().is_some() {
        return Err(FeedContractVersionError::Malformed);
    }
    let expected = contract_version().major;
    if parsed[0] != expected {
        return Err(FeedContractVersionError::Incompatible {
            actual: parsed[0],
            expected,
        });
    }
    Ok(())
}

fn parse_canonical_component(
    part: Result<&str, FeedContractVersionError>,
) -> Result<u32, FeedContractVersionError> {
    let part = part?;
    if part.is_empty()
        || (part.len() > 1 && part.starts_with('0'))
        || !part.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(FeedContractVersionError::Malformed);
    }
    part.parse()
        .map_err(|_| FeedContractVersionError::Malformed)
}
