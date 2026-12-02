//! The one decimal syntax authority: token text -> exact [`DecimalToken`],
//! and [`DecimalToken`] -> a scaled integer at a declared scale and precision.
//!
//! Every reader of a decimal in text lexes here. Financial digits beyond
//! [`FINANCIAL_DECIMAL_SCALE`] are rounded half to even at ingress.

use std::error::Error;
use std::fmt;

/// Maximum fractional digits for every financial value.
pub const FINANCIAL_DECIMAL_SCALE: i8 = 16;
/// Significant digits a financial value keeps at the financial scale: 22
/// integer digits and 16 fractional digits.
pub const FINANCIAL_DECIMAL_PRECISION: u8 = 38;

/// One decimal token lexed without numeric coercion: the exact value is
/// `unscaled * 10^-scale`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecimalToken {
    /// Signed significand exactly as written.
    pub unscaled: i128,
    /// Decimal exponent: fractional digits minus any `e` exponent.
    pub scale: i32,
}

/// Why one decimal token has no exact value at the requested storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecimalRefusal {
    /// The token is empty.
    Empty,
    /// The token is not a plain decimal: `-?digits(.digits)?([eE][+-]?digits)?`.
    InvalidSyntax,
    /// The `e` exponent does not fit the decimal scale.
    ExponentOutOfRange,
    /// The significand exceeds `i128`.
    MagnitudeTooWide,
    /// Reaching the destination scale would discard nonzero digits.
    InexactScaleReduction {
        /// Scale the token was written at.
        source_scale: i32,
        /// Scale the destination keeps.
        destination_scale: i8,
    },
    /// The scaled value exceeds the destination precision.
    PrecisionOverflow {
        /// Significant digits the destination keeps.
        precision: u8,
    },
}

impl fmt::Display for DecimalRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(formatter, "decimal token is empty"),
            Self::InvalidSyntax => write!(formatter, "decimal token is not a plain decimal"),
            Self::ExponentOutOfRange => write!(formatter, "decimal exponent is out of range"),
            Self::MagnitudeTooWide => {
                write!(formatter, "decimal significand exceeds the i128 range")
            }
            Self::InexactScaleReduction {
                source_scale,
                destination_scale,
            } => write!(
                formatter,
                "decimal written at scale {source_scale} loses digits at storage scale {destination_scale}"
            ),
            Self::PrecisionOverflow { precision } => write!(
                formatter,
                "decimal exceeds the {precision} significant digits storage keeps"
            ),
        }
    }
}

impl Error for DecimalRefusal {}

/// Lex one decimal token exactly. Accepts `-?digits(.digits)?([eE][+-]?digits)?`
/// and nothing else: no quotes, no leading `+`, no redundant leading zero, no
/// surrounding whitespace.
pub fn lex_decimal_token(token: &[u8]) -> Result<DecimalToken, DecimalRefusal> {
    lex_decimal(token, None, 0)
}

/// Lex a financial token, rounding half to even before its coefficient enters i128.
/// Long fractional tails therefore cannot cause a significand overflow.
pub fn lex_financial_decimal_token(token: &[u8]) -> Result<DecimalToken, DecimalRefusal> {
    lex_financial_decimal_token_with_power(token, 0)
}

/// Decode a venue financial value after an exact power-of-ten unit conversion.
/// Rounding follows conversion, so scaling a mantissa cannot discard needed digits.
pub fn lex_financial_decimal_token_with_power(
    token: &[u8],
    power: i32,
) -> Result<DecimalToken, DecimalRefusal> {
    lex_decimal(token, Some(i32::from(FINANCIAL_DECIMAL_SCALE)), power)
}

fn lex_decimal(
    token: &[u8],
    maximum_scale: Option<i32>,
    power: i32,
) -> Result<DecimalToken, DecimalRefusal> {
    if token.is_empty() {
        return Err(DecimalRefusal::Empty);
    }

    let mut position = 0;
    let negative = token[position] == b'-';
    position += usize::from(negative);

    let integer_start = position;
    while position < token.len() && token[position].is_ascii_digit() {
        position += 1;
    }
    let integer_digits = position - integer_start;
    if integer_digits == 0 || (integer_digits > 1 && token[integer_start] == b'0') {
        return Err(DecimalRefusal::InvalidSyntax);
    }

    let mut fractional_digits = 0_usize;
    if token.get(position) == Some(&b'.') {
        position += 1;
        let fractional_start = position;
        while position < token.len() && token[position].is_ascii_digit() {
            position += 1;
        }
        fractional_digits = position - fractional_start;
        if fractional_digits == 0 {
            return Err(DecimalRefusal::InvalidSyntax);
        }
    }
    let mantissa_end = position;

    let mut exponent = 0_i64;
    if token
        .get(position)
        .is_some_and(|byte| matches!(*byte, b'e' | b'E'))
    {
        position += 1;
        let exponent_negative = match token.get(position) {
            Some(b'-') => {
                position += 1;
                true
            }
            Some(b'+') => {
                position += 1;
                false
            }
            _ => false,
        };
        let exponent_start = position;
        while position < token.len() && token[position].is_ascii_digit() {
            exponent = exponent
                .checked_mul(10)
                .and_then(|value| value.checked_add(i64::from(token[position] - b'0')))
                .ok_or(DecimalRefusal::ExponentOutOfRange)?;
            position += 1;
        }
        if position == exponent_start {
            return Err(DecimalRefusal::InvalidSyntax);
        }
        if exponent_negative {
            exponent = -exponent;
        }
    }
    if position != token.len() {
        return Err(DecimalRefusal::InvalidSyntax);
    }

    let scale = i64::try_from(fractional_digits)
        .ok()
        .and_then(|digits| digits.checked_sub(exponent))
        .and_then(|scale| i32::try_from(scale).ok())
        .and_then(|scale| scale.checked_sub(power))
        .ok_or(DecimalRefusal::ExponentOutOfRange)?;

    let reduction = maximum_scale.map_or(0, |maximum| scale.saturating_sub(maximum).max(0));
    let digit_count = integer_digits + fractional_digits;
    let retained = digit_count.saturating_sub(reduction as usize);
    let mut narrow = 0_u64;
    let mut wide: Option<i128> = None;
    let mut digit_index = 0;
    let mut guard = 0;
    let mut sticky = false;
    for byte in &token[integer_start..mantissa_end] {
        if *byte == b'.' {
            continue;
        }
        let digit = *byte - b'0';
        let signed_digit = if negative {
            -i128::from(digit)
        } else {
            i128::from(digit)
        };
        if digit_index < retained {
            if let Some(value) = wide {
                wide = Some(
                    value
                        .checked_mul(10)
                        .and_then(|value| value.checked_add(signed_digit))
                        .ok_or(DecimalRefusal::MagnitudeTooWide)?,
                );
            } else if let Some(value) = narrow
                .checked_mul(10)
                .and_then(|value| value.checked_add(u64::from(digit)))
            {
                narrow = value;
            } else {
                let value = if negative {
                    -i128::from(narrow)
                } else {
                    i128::from(narrow)
                };
                wide = Some(
                    value
                        .checked_mul(10)
                        .and_then(|value| value.checked_add(signed_digit))
                        .ok_or(DecimalRefusal::MagnitudeTooWide)?,
                );
            }
        } else if digit_index == retained && reduction as usize <= digit_count {
            guard = digit;
        } else {
            sticky |= digit != 0;
        }
        digit_index += 1;
    }
    let mut unscaled = wide.unwrap_or_else(|| {
        if negative {
            -i128::from(narrow)
        } else {
            i128::from(narrow)
        }
    });
    if guard > 5 || (guard == 5 && (sticky || unscaled % 2 != 0)) {
        unscaled = if negative {
            unscaled.checked_sub(1)
        } else {
            unscaled.checked_add(1)
        }
        .ok_or(DecimalRefusal::MagnitudeTooWide)?;
    }
    Ok(DecimalToken {
        unscaled,
        scale: scale - reduction,
    })
}

/// Project a lexed token onto a storage scale and precision. Scale reduction
/// is exact division only; a nonzero remainder is refused.
pub fn project_decimal_token(
    token: DecimalToken,
    scale: i8,
    precision: u8,
) -> Result<i128, DecimalRefusal> {
    if token.unscaled == 0 {
        return Ok(0);
    }
    let scale_delta = i32::from(scale)
        .checked_sub(token.scale)
        .ok_or(DecimalRefusal::MagnitudeTooWide)?;
    let projected = if scale_delta >= 0 {
        10_i128
            .checked_pow(scale_delta.unsigned_abs())
            .and_then(|factor| token.unscaled.checked_mul(factor))
            .ok_or(DecimalRefusal::MagnitudeTooWide)?
    } else {
        let divisor = 10_i128
            .checked_pow(scale_delta.unsigned_abs())
            .ok_or(DecimalRefusal::MagnitudeTooWide)?;
        if token.unscaled % divisor != 0 {
            return Err(DecimalRefusal::InexactScaleReduction {
                source_scale: token.scale,
                destination_scale: scale,
            });
        }
        token.unscaled / divisor
    };
    within_precision(projected, precision)
}

/// Project a token onto a storage scale, rounding half to even when it has
/// more fractional digits than the scale. A value too large for the precision
/// is still refused.
pub fn round_decimal_token(
    token: DecimalToken,
    scale: i8,
    precision: u8,
) -> Result<i128, DecimalRefusal> {
    if token.unscaled == 0 {
        return Ok(0);
    }
    let scale_delta = i32::from(scale)
        .checked_sub(token.scale)
        .ok_or(DecimalRefusal::MagnitudeTooWide)?;
    if scale_delta >= 0 {
        return project_decimal_token(token, scale, precision);
    }
    if scale_delta <= -39 {
        return Ok(0);
    }
    let divisor = 10_i128
        .checked_pow(scale_delta.unsigned_abs())
        .ok_or(DecimalRefusal::MagnitudeTooWide)?;
    let truncated = token.unscaled / divisor;
    let twice_remainder = (token.unscaled % divisor).unsigned_abs() * 2;
    let away_from_zero = match twice_remainder.cmp(&divisor.unsigned_abs()) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Equal => truncated % 2 != 0,
    };
    let rounded = if away_from_zero {
        truncated
            .checked_add(token.unscaled.signum())
            .ok_or(DecimalRefusal::MagnitudeTooWide)?
    } else {
        truncated
    };
    within_precision(rounded, precision)
}

fn within_precision(value: i128, precision: u8) -> Result<i128, DecimalRefusal> {
    let precision_limit = 10_u128
        .checked_pow(u32::from(precision))
        .ok_or(DecimalRefusal::MagnitudeTooWide)?;
    if value.unsigned_abs() >= precision_limit {
        return Err(DecimalRefusal::PrecisionOverflow { precision });
    }
    Ok(value)
}

/// Render a scaled integer as a plain decimal token with exactly `scale` places.
#[must_use]
pub fn format_fixed_decimal(value: i128, scale: i8) -> String {
    let Ok(fractional_digits) = usize::try_from(scale) else {
        return value.to_string();
    };
    if fractional_digits == 0 {
        return value.to_string();
    }
    let divisor = 10_i128.pow(fractional_digits as u32);
    let magnitude = value.unsigned_abs();
    let sign = if value < 0 { "-" } else { "" };
    let integer = magnitude / divisor.unsigned_abs();
    let fraction = magnitude % divisor.unsigned_abs();
    format!("{sign}{integer}.{fraction:0>fractional_digits$}")
}
