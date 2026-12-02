//! EXI wire encoding of a decimal token. Syntax belongs to
//! [`exi_syntax::decimal::lex_decimal_token`]; this module only carries a
//! lexed token into the `ExactDecimal` wire form and enforces the wire's own
//! bounds.

use crate::v1;
use crate::{MAX_DECIMAL_SOURCE_SCALE, MAX_DECIMAL_UNSCALED_BYTES, MIN_DECIMAL_SOURCE_SCALE};
use exi_syntax::decimal::{
    lex_financial_decimal_token, lex_financial_decimal_token_with_power, round_decimal_token,
    DecimalRefusal, DecimalToken, FINANCIAL_DECIMAL_PRECISION, FINANCIAL_DECIMAL_SCALE,
};
use std::error::Error;
use std::fmt;

const SIGNED_MAGNITUDE_BITS: u32 = (MAX_DECIMAL_UNSCALED_BYTES * 8 - 1) as u32;
// Shifted down from i128::MAX/MIN; `1_i128 << 127` overflows at 16 bytes.
const MAX_POSITIVE_UNSCALED: i128 = i128::MAX >> (i128::BITS - 1 - SIGNED_MAGNITUDE_BITS);
const MAX_NEGATIVE_MAGNITUDE: i128 = i128::MIN >> (i128::BITS - 1 - SIGNED_MAGNITUDE_BITS);

/// Failure while carrying one decimal token into the EXI wire form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExactDecimalWireError {
    /// The token is not an exact decimal.
    Token(DecimalRefusal),
    /// The token's scale is outside the wire's evidenced window.
    SourceScaleOutOfRange {
        /// Scale the token was written at.
        scale: i32,
        /// Lowest scale the wire carries.
        minimum: i32,
        /// Highest scale the wire carries.
        maximum: i32,
    },
    /// The unscaled integer exceeds the signed wire bound.
    MagnitudeTooWide,
}

impl From<DecimalRefusal> for ExactDecimalWireError {
    fn from(refusal: DecimalRefusal) -> Self {
        Self::Token(refusal)
    }
}

impl fmt::Display for ExactDecimalWireError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Token(refusal) => refusal.fmt(formatter),
            Self::SourceScaleOutOfRange {
                scale,
                minimum,
                maximum,
            } => write!(
                formatter,
                "decimal source scale {scale} is outside [{minimum}, {maximum}]"
            ),
            Self::MagnitudeTooWide => {
                formatter.write_str("decimal unscaled integer exceeds the signed wire bound")
            }
        }
    }
}

impl Error for ExactDecimalWireError {}

/// Lex a decimal token and encode it in the EXI wire form.
pub fn parse_exact_decimal_token(token: &[u8]) -> Result<v1::ExactDecimal, ExactDecimalWireError> {
    encode_exact_decimal(lex_financial_decimal_token(token)?)
}

/// Parse a financial token after an exact power-of-ten unit conversion.
pub fn parse_scaled_exact_decimal_token(
    token: &[u8],
    power: i32,
) -> Result<v1::ExactDecimal, ExactDecimalWireError> {
    encode_exact_decimal(lex_financial_decimal_token_with_power(token, power)?)
}

/// Encode a lexed token as `ExactDecimal`. A scale below the wire's minimum is
/// carried at scale zero by materialising the trailing zeros the exponent
/// implies — exact, never a rounding.
pub fn encode_exact_decimal(
    token: DecimalToken,
) -> Result<v1::ExactDecimal, ExactDecimalWireError> {
    let token = if token.scale > i32::from(FINANCIAL_DECIMAL_SCALE) {
        DecimalToken {
            unscaled: round_decimal_token(
                token,
                FINANCIAL_DECIMAL_SCALE,
                FINANCIAL_DECIMAL_PRECISION,
            )?,
            scale: i32::from(FINANCIAL_DECIMAL_SCALE),
        }
    } else {
        token
    };
    if token.scale > MAX_DECIMAL_SOURCE_SCALE {
        return Err(ExactDecimalWireError::SourceScaleOutOfRange {
            scale: token.scale,
            minimum: MIN_DECIMAL_SOURCE_SCALE,
            maximum: MAX_DECIMAL_SOURCE_SCALE,
        });
    }
    let (unscaled, scale) = if token.scale < MIN_DECIMAL_SOURCE_SCALE {
        let factor = token
            .scale
            .checked_neg()
            .and_then(|exponent| u32::try_from(exponent).ok())
            .and_then(|exponent| 10_i128.checked_pow(exponent))
            .ok_or(ExactDecimalWireError::MagnitudeTooWide)?;
        (
            token
                .unscaled
                .checked_mul(factor)
                .ok_or(ExactDecimalWireError::MagnitudeTooWide)?,
            0,
        )
    } else {
        (token.unscaled, token.scale)
    };

    let limit = if unscaled < 0 {
        MAX_NEGATIVE_MAGNITUDE
    } else {
        MAX_POSITIVE_UNSCALED
    };
    if unscaled.unsigned_abs() > limit.unsigned_abs() {
        return Err(ExactDecimalWireError::MagnitudeTooWide);
    }

    let full_width = unscaled.to_be_bytes();
    let mut start = 0;
    while start < full_width.len() - 1 {
        let redundant_positive = full_width[start] == 0 && full_width[start + 1] & 0x80 == 0;
        let redundant_negative = full_width[start] == 0xff && full_width[start + 1] & 0x80 != 0;
        if !redundant_positive && !redundant_negative {
            break;
        }
        start += 1;
    }

    Ok(v1::ExactDecimal {
        unscaled: full_width[start..].to_vec(),
        scale,
    })
}
