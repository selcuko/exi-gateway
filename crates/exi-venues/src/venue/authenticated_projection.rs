//! Authenticated venue documents pass the shared lossless syntax authority
//! before any operation-specific serde projection reads them. Repeated object
//! members are a syntax refusal there, so nothing downstream has to guess
//! which occurrence a venue meant.

use exi_syntax::json::{parse, MemberAmbiguity};
use serde::Deserialize;
use std::io;

pub fn from_slice<'de, T>(source: &'de [u8]) -> serde_json::Result<T>
where
    T: Deserialize<'de>,
{
    parse(source, MemberAmbiguity::Refuse).map_err(projection_error)?;
    let mut deserializer = serde_json::Deserializer::from_slice(source);
    let value = T::deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(value)
}

pub fn from_str<'de, T>(source: &'de str) -> serde_json::Result<T>
where
    T: Deserialize<'de>,
{
    from_slice(source.as_bytes())
}

fn projection_error(error: impl ToString) -> serde_json::Error {
    serde_json::Error::io(io::Error::new(
        io::ErrorKind::InvalidData,
        error.to_string(),
    ))
}
