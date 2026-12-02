use crate::v1;
use prost::Message;
use sha2::{Digest, Sha256};
use std::error::Error;
use std::fmt;

/// Version of the deterministic Protobuf canonical encoder used by EXI digests.
pub const CANONICAL_ENCODER_VERSION: u32 = 1;

/// A canonical digest cannot be constructed without an explicit semantic domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanonicalDigestError;

impl fmt::Display for CanonicalDigestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("canonical digest domain must be specified")
    }
}

impl Error for CanonicalDigestError {}

/// Hash deterministic Protobuf bytes under the versioned EXI semantic domain.
pub fn canonical_digest<M: Message>(
    domain: v1::CanonicalDigestDomain,
    message: &M,
) -> Result<[u8; 32], CanonicalDigestError> {
    canonical_digest_bytes(domain, &message.encode_to_vec())
}

/// Hash already-encoded deterministic Protobuf bytes under the EXI semantic domain.
pub fn canonical_digest_bytes(
    domain: v1::CanonicalDigestDomain,
    payload: &[u8],
) -> Result<[u8; 32], CanonicalDigestError> {
    let mut digest = Sha256::new();
    digest.update(canonical_domain_separator(domain)?);
    digest.update(payload);
    Ok(digest.finalize().into())
}

/// Return the exact domain separator prepended to deterministic Protobuf bytes.
pub fn canonical_domain_separator(
    domain: v1::CanonicalDigestDomain,
) -> Result<&'static [u8], CanonicalDigestError> {
    use v1::CanonicalDigestDomain as Domain;
    Ok(match domain {
        Domain::ExecutionConstraints => b"exi.v1/execution-constraints/v1\0",
        Domain::Unspecified => return Err(CanonicalDigestError),
    })
}
