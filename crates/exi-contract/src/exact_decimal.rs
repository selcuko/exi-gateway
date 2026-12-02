//! Exact arithmetic over wire decimals: venue tokens in, canonical fixed text
//! out, and checked sums, products, quotients and comparisons between.

use crate::v1;
use crate::{
    encode_exact_decimal, parse_exact_decimal_token, parse_scaled_exact_decimal_token,
    ContractValidationError, ExactDecimalWireError, ValidateContract, MAX_DECIMAL_UNSCALED_BYTES,
};
use exi_syntax::decimal::{DecimalToken, FINANCIAL_DECIMAL_SCALE};
use num_bigint::{BigInt, Sign};
use std::cmp::Ordering;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum VenueDecimalError {
    #[error("venue decimal token is not a complete quoted string or JSON number")]
    InvalidJsonToken,
    #[error(transparent)]
    Wire(#[from] ExactDecimalWireError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error("decimal arithmetic exceeded the EXI signed wire bound")]
    ArithmeticOverflow,
}

/// True when `value` is exactly zero at any scale.
#[must_use]
pub fn is_zero_decimal(value: &v1::ExactDecimal) -> bool {
    value.unscaled.iter().all(|byte| *byte == 0)
}

pub fn format_venue_decimal(decimal: &v1::ExactDecimal) -> Result<String, VenueDecimalError> {
    let mut formatted = String::new();
    format_venue_decimal_into(&mut formatted, decimal)?;
    Ok(formatted)
}

/// Append `decimal`'s canonical fixed form to `out`.
///
/// The wire bounds keep the coefficient within `i128` and the scale within
/// `[-1, 16]`, so the widest body is a sign, 39 digits, a point and 16 zeros.
pub fn format_venue_decimal_into(
    out: &mut String,
    decimal: &v1::ExactDecimal,
) -> Result<(), VenueDecimalError> {
    decimal.validate_contract()?;
    let signed = decode_signed(&decimal.unscaled);
    let negative = signed < 0;
    let mut digits = [0_u8; 39];
    let mut first = digits.len();
    let mut magnitude = signed.unsigned_abs();
    loop {
        first -= 1;
        digits[first] = b'0' + u8::try_from(magnitude % 10).expect("digit fits u8");
        magnitude /= 10;
        if magnitude == 0 {
            break;
        }
    }
    let digits = &digits[first..];
    let mut body = [0_u8; 57];
    let start = usize::from(negative);
    if negative {
        body[0] = b'-';
    }
    let mut length = start;
    let mut point = false;
    match decimal.scale.cmp(&0) {
        std::cmp::Ordering::Equal => {
            body[length..length + digits.len()].copy_from_slice(digits);
            length += digits.len();
        }
        std::cmp::Ordering::Less if signed == 0 => {
            body[length..length + digits.len()].copy_from_slice(digits);
            length += digits.len();
        }
        std::cmp::Ordering::Less => {
            let zeros = usize::try_from(-decimal.scale)
                .map_err(|_| VenueDecimalError::ArithmeticOverflow)?;
            body[length..length + digits.len()].copy_from_slice(digits);
            length += digits.len();
            body[length..length + zeros].fill(b'0');
            length += zeros;
        }
        std::cmp::Ordering::Greater => {
            let scale = usize::try_from(decimal.scale)
                .map_err(|_| VenueDecimalError::ArithmeticOverflow)?;
            point = true;
            if digits.len() > scale {
                let split = digits.len() - scale;
                body[length..length + split].copy_from_slice(&digits[..split]);
                length += split;
                body[length] = b'.';
                length += 1;
                body[length..length + scale].copy_from_slice(&digits[split..]);
                length += scale;
            } else {
                let zeros = scale - digits.len();
                body[length] = b'0';
                body[length + 1] = b'.';
                length += 2;
                body[length..length + zeros].fill(b'0');
                length += zeros;
                body[length..length + digits.len()].copy_from_slice(digits);
                length += digits.len();
            }
        }
    }
    if point {
        while body[length - 1] == b'0' {
            length -= 1;
        }
        if body[length - 1] == b'.' {
            length -= 1;
        }
    }
    out.push_str(std::str::from_utf8(&body[..length]).expect("decimal digits are ASCII"));
    Ok(())
}

pub fn multiply_decimal_power_of_ten(
    decimal: &v1::ExactDecimal,
    exponent: u32,
) -> Result<v1::ExactDecimal, VenueDecimalError> {
    decimal.validate_contract()?;
    let mut signed = decode_signed(&decimal.unscaled);
    let exponent = i32::try_from(exponent).map_err(|_| VenueDecimalError::ArithmeticOverflow)?;
    let scale = if decimal.scale >= exponent {
        decimal.scale - exponent
    } else {
        let power = u32::try_from(exponent - decimal.scale)
            .map_err(|_| VenueDecimalError::ArithmeticOverflow)?;
        let factor = 10_i128
            .checked_pow(power)
            .ok_or(VenueDecimalError::ArithmeticOverflow)?;
        signed = signed
            .checked_mul(factor)
            .ok_or(VenueDecimalError::ArithmeticOverflow)?;
        0
    };
    Ok(v1::ExactDecimal {
        unscaled: encode_signed(signed)?,
        scale,
    })
}

pub fn add_venue_decimals(
    left: &v1::ExactDecimal,
    right: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, VenueDecimalError> {
    left.validate_contract()?;
    right.validate_contract()?;
    let scale = left.scale.max(right.scale);
    let left = rescale_signed(decode_signed(&left.unscaled), left.scale, scale)?;
    let right = rescale_signed(decode_signed(&right.unscaled), right.scale, scale)?;
    Ok(v1::ExactDecimal {
        unscaled: encode_signed(
            left.checked_add(right)
                .ok_or(VenueDecimalError::ArithmeticOverflow)?,
        )?,
        scale,
    })
}

pub fn multiply_venue_decimals(
    left: &v1::ExactDecimal,
    right: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, VenueDecimalError> {
    left.validate_contract()?;
    right.validate_contract()?;
    let product = BigInt::from_signed_bytes_be(&left.unscaled)
        * BigInt::from_signed_bytes_be(&right.unscaled);
    let scale = left
        .scale
        .checked_add(right.scale)
        .ok_or(VenueDecimalError::ArithmeticOverflow)?;
    encode_financial_bigint(product, scale)
}

pub fn divide_venue_decimals_exact(
    dividend: &v1::ExactDecimal,
    divisor: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, VenueDecimalError> {
    dividend.validate_contract()?;
    divisor.validate_contract()?;
    let common_scale = dividend.scale.max(divisor.scale);
    let mut numerator = BigInt::from_signed_bytes_be(&dividend.unscaled)
        * BigInt::from(10_u8).pow((common_scale - dividend.scale) as u32);
    let mut denominator = BigInt::from_signed_bytes_be(&divisor.unscaled)
        * BigInt::from(10_u8).pow((common_scale - divisor.scale) as u32);
    if denominator == BigInt::from(0) {
        return Err(VenueDecimalError::ArithmeticOverflow);
    }
    if denominator.sign() == Sign::Minus {
        numerator = -numerator;
        denominator = -denominator;
    }
    let mut a = numerator.magnitude().clone();
    let mut b = denominator.magnitude().clone();
    while b != num_bigint::BigUint::from(0_u8) {
        let remainder = &a % &b;
        a = b;
        b = remainder;
    }
    let gcd = BigInt::from(a);
    numerator /= &gcd;
    denominator /= gcd;
    let mut twos = 0_u32;
    while &denominator % 2_u8 == BigInt::from(0) {
        denominator /= 2_u8;
        twos += 1;
    }
    let mut fives = 0_u32;
    while &denominator % 5_u8 == BigInt::from(0) {
        denominator /= 5_u8;
        fives += 1;
    }
    if denominator != BigInt::from(1) {
        return Err(VenueDecimalError::ArithmeticOverflow);
    }
    let scale = twos.max(fives);
    numerator *= BigInt::from(2_u8).pow(scale - twos) * BigInt::from(5_u8).pow(scale - fives);
    encode_financial_bigint(
        numerator,
        i32::try_from(scale).map_err(|_| VenueDecimalError::ArithmeticOverflow)?,
    )
}

/// `dividend / divisor`, rounded half to even to the financial scale. The
/// quotient carries two guard digits and a sticky digit for a nonzero
/// remainder, so a tie is never decided by digits it dropped.
pub fn divide_venue_decimals_rounded(
    dividend: &v1::ExactDecimal,
    divisor: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, VenueDecimalError> {
    dividend.validate_contract()?;
    divisor.validate_contract()?;
    let common_scale = dividend.scale.max(divisor.scale);
    let mut numerator = BigInt::from_signed_bytes_be(&dividend.unscaled)
        * BigInt::from(10_u8).pow((common_scale - dividend.scale) as u32);
    let mut denominator = BigInt::from_signed_bytes_be(&divisor.unscaled)
        * BigInt::from(10_u8).pow((common_scale - divisor.scale) as u32);
    if denominator == BigInt::from(0) {
        return Err(VenueDecimalError::ArithmeticOverflow);
    }
    if denominator.sign() == Sign::Minus {
        numerator = -numerator;
        denominator = -denominator;
    }
    let guard = u32::try_from(FINANCIAL_DECIMAL_SCALE)
        .map_err(|_| VenueDecimalError::ArithmeticOverflow)?
        + 2;
    let scaled = numerator * BigInt::from(10_u8).pow(guard);
    let remainder = &scaled % &denominator;
    let sticky = match remainder.sign() {
        Sign::NoSign => 0,
        Sign::Plus => 1,
        Sign::Minus => -1,
    };
    let value = (scaled / denominator) * 10_u8 + sticky;
    encode_financial_bigint(
        value,
        i32::try_from(guard + 1).map_err(|_| VenueDecimalError::ArithmeticOverflow)?,
    )
}

pub fn negate_venue_decimal(
    value: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, VenueDecimalError> {
    value.validate_contract()?;
    let negated = decode_signed(&value.unscaled)
        .checked_neg()
        .ok_or(VenueDecimalError::ArithmeticOverflow)?;
    let negated = v1::ExactDecimal {
        unscaled: encode_signed(negated)?,
        scale: value.scale,
    };
    negated.validate_contract()?;
    Ok(negated)
}

pub fn compare_venue_decimals(
    left: &v1::ExactDecimal,
    right: &v1::ExactDecimal,
) -> Result<Ordering, VenueDecimalError> {
    left.validate_contract()?;
    right.validate_contract()?;
    let scale = left.scale.max(right.scale);
    Ok(
        rescale_signed(decode_signed(&left.unscaled), left.scale, scale)?.cmp(&rescale_signed(
            decode_signed(&right.unscaled),
            right.scale,
            scale,
        )?),
    )
}

/// True when `value` lands exactly on the `step` grid (`value` is an
/// integer multiple of `step`) — an exact i128 remainder at their common
/// scale, never a division, so there is no rounding to get wrong.
pub fn is_decimal_grid_aligned(
    value: &v1::ExactDecimal,
    step: &v1::ExactDecimal,
) -> Result<bool, VenueDecimalError> {
    value.validate_contract()?;
    step.validate_contract()?;
    let scale = value.scale.max(step.scale);
    let value_scaled = rescale_signed(decode_signed(&value.unscaled), value.scale, scale)?;
    let step_scaled = rescale_signed(decode_signed(&step.unscaled), step.scale, scale)?;
    if step_scaled == 0 {
        return Err(VenueDecimalError::ArithmeticOverflow);
    }
    let remainder = value_scaled
        .checked_rem(step_scaled)
        .ok_or(VenueDecimalError::ArithmeticOverflow)?;
    Ok(remainder == 0)
}

fn rescale_signed(
    value: i128,
    source_scale: i32,
    target_scale: i32,
) -> Result<i128, VenueDecimalError> {
    let exponent = u32::try_from(target_scale - source_scale)
        .map_err(|_| VenueDecimalError::ArithmeticOverflow)?;
    let factor = 10_i128
        .checked_pow(exponent)
        .ok_or(VenueDecimalError::ArithmeticOverflow)?;
    value
        .checked_mul(factor)
        .ok_or(VenueDecimalError::ArithmeticOverflow)
}

fn decode_signed(bytes: &[u8]) -> i128 {
    let mut full_width = if bytes[0] & 0x80 == 0 {
        [0_u8; 16]
    } else {
        [0xff_u8; 16]
    };
    let offset = full_width.len() - bytes.len();
    full_width[offset..].copy_from_slice(bytes);
    i128::from_be_bytes(full_width)
}

fn encode_signed(value: i128) -> Result<Vec<u8>, VenueDecimalError> {
    let full_width = value.to_be_bytes();
    let mut start = 0;
    while start < full_width.len() - 1 {
        let redundant_positive = full_width[start] == 0 && full_width[start + 1] & 0x80 == 0;
        let redundant_negative = full_width[start] == 0xff && full_width[start + 1] & 0x80 != 0;
        if !redundant_positive && !redundant_negative {
            break;
        }
        start += 1;
    }
    let encoded = full_width[start..].to_vec();
    if encoded.len() > MAX_DECIMAL_UNSCALED_BYTES {
        return Err(VenueDecimalError::ArithmeticOverflow);
    }
    Ok(encoded)
}

pub fn parse_venue_decimal(token: &[u8]) -> Result<v1::ExactDecimal, VenueDecimalError> {
    Ok(parse_exact_decimal_token(unquote_venue_token(token)?)?)
}

/// Parse a venue decimal whose unit has a fixed power-of-ten conversion.
pub fn parse_venue_decimal_with_power(
    token: &[u8],
    power: i32,
) -> Result<v1::ExactDecimal, VenueDecimalError> {
    Ok(parse_scaled_exact_decimal_token(
        unquote_venue_token(token)?,
        power,
    )?)
}

fn encode_financial_bigint(
    mut value: BigInt,
    mut scale: i32,
) -> Result<v1::ExactDecimal, VenueDecimalError> {
    let destination = i32::from(FINANCIAL_DECIMAL_SCALE);
    if scale > destination {
        let divisor = BigInt::from(10_u8).pow((scale - destination) as u32);
        let quotient = &value / &divisor;
        let remainder = (&value % &divisor).magnitude() * 2_u8;
        let round_away = remainder > *divisor.magnitude()
            || (remainder == *divisor.magnitude() && &quotient % 2_u8 != BigInt::from(0));
        value = if round_away {
            quotient + if value.sign() == Sign::Minus { -1 } else { 1 }
        } else {
            quotient
        };
        scale = destination;
    }
    let unscaled = i128::try_from(value).map_err(|_| VenueDecimalError::ArithmeticOverflow)?;
    encode_exact_decimal(DecimalToken { unscaled, scale }).map_err(Into::into)
}

/// Venues spell decimals as JSON strings or bare JSON numbers. The quotes are
/// JSON syntax, so they are stripped here and never reach the decimal lexer.
fn unquote_venue_token(token: &[u8]) -> Result<&[u8], VenueDecimalError> {
    match (token.first(), token.last()) {
        (Some(b'"'), Some(b'"')) if token.len() >= 3 => Ok(&token[1..token.len() - 1]),
        (Some(b'"'), _) | (_, Some(b'"')) => Err(VenueDecimalError::InvalidJsonToken),
        _ => Ok(token),
    }
}
