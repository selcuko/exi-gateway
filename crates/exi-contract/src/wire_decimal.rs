//! Exact wire decimals as book values: ordered by value, and kept with the
//! scale the venue stated.

use crate::orderbook::BookValue;
use crate::{v1, ContractValidationError, ValidateContract};
use exi_syntax::decimal::FINANCIAL_DECIMAL_SCALE;
use num_bigint::BigInt;
use std::cmp::Ordering;
use std::fmt;

/// The book's own scale bound, finer than any book price or size.
const BOOK_DECIMAL_SCALE: i32 = FINANCIAL_DECIMAL_SCALE as i32;

/// A validated wire value with a fixed-point ordering key at the book's maximum
/// scale. BigInt provides exact integer scaling without an i128 overflow. The
/// original wire value remains the output authority, including its scale.
#[derive(Debug, Clone)]
pub struct WireDecimal {
    wire: v1::ExactDecimal,
    units: BigInt,
}

impl TryFrom<v1::ExactDecimal> for WireDecimal {
    type Error = ContractValidationError;

    fn try_from(wire: v1::ExactDecimal) -> Result<Self, Self::Error> {
        wire.validate_contract()?;
        let exponent = u32::try_from(BOOK_DECIMAL_SCALE - wire.scale).map_err(|_| {
            ContractValidationError::InvalidValue {
                field: "book_decimal.scale",
            }
        })?;
        let units =
            BigInt::from_signed_bytes_be(&wire.unscaled) * BigInt::from(10_u8).pow(exponent);
        Ok(Self { wire, units })
    }
}

impl WireDecimal {
    pub fn as_wire(&self) -> &v1::ExactDecimal {
        &self.wire
    }
}

impl Default for WireDecimal {
    fn default() -> Self {
        Self {
            wire: v1::ExactDecimal {
                unscaled: vec![0],
                scale: 0,
            },
            units: BigInt::from(0_u8),
        }
    }
}

impl PartialEq for WireDecimal {
    fn eq(&self, other: &Self) -> bool {
        self.units == other.units
    }
}

impl Eq for WireDecimal {}

impl PartialOrd for WireDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for WireDecimal {
    fn cmp(&self, other: &Self) -> Ordering {
        self.units.cmp(&other.units)
    }
}

impl fmt::Display for WireDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}e{}",
            BigInt::from_signed_bytes_be(&self.wire.unscaled),
            -self.wire.scale
        )
    }
}

impl BookValue for WireDecimal {
    /// Equal values can carry different wire scales.
    const EQUAL_IS_IDENTICAL: bool = false;
    fn compare_zero(&self) -> Ordering {
        self.units.cmp(&BigInt::from(0_u8))
    }
    fn format_price(&self) -> String {
        self.to_string()
    }
    fn format_quantity(&self) -> String {
        self.to_string()
    }
}
