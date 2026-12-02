use crate::{ContractValidationError, ValidateContract};
use prost::Message;
use std::error::Error;
use std::fmt;

/// Failure while structurally validating or decoding one generated EXI message.
#[derive(Debug)]
pub enum ContractCodecError {
    Validation(ContractValidationError),
    Decode(prost::DecodeError),
}

impl fmt::Display for ContractCodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(error) => write!(formatter, "EXI contract validation failed: {error}"),
            Self::Decode(error) => write!(formatter, "EXI Protobuf decode failed: {error}"),
        }
    }
}

impl Error for ContractCodecError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Validation(error) => Some(error),
            Self::Decode(error) => Some(error),
        }
    }
}

impl From<ContractValidationError> for ContractCodecError {
    fn from(error: ContractValidationError) -> Self {
        Self::Validation(error)
    }
}

impl From<prost::DecodeError> for ContractCodecError {
    fn from(error: prost::DecodeError) -> Self {
        Self::Decode(error)
    }
}

/// Validate and encode one generated EXI DTO into canonical Protobuf bytes.
pub fn encode_validated<M>(message: &M) -> Result<Vec<u8>, ContractCodecError>
where
    M: Message + ValidateContract,
{
    message.validate_contract()?;
    Ok(message.encode_to_vec())
}

/// Decode one generated EXI DTO and fail closed on structural contract drift.
pub fn decode_validated<M>(bytes: &[u8]) -> Result<M, ContractCodecError>
where
    M: Message + Default + ValidateContract,
{
    let message = M::decode(bytes)?;
    message.validate_contract()?;
    Ok(message)
}
