//! Exact decimals for judging. A venue lexeme and a contract value are both
//! read as a scaled integer; no binary float touches a value.

use exi_contract::v1;
use std::cmp::Ordering;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal {
    pub unscaled: i128,
    pub scale: u32,
}

impl Decimal {
    pub const fn integer(value: i128) -> Self {
        Self {
            unscaled: value,
            scale: 0,
        }
    }

    pub fn from_contract(value: &v1::ExactDecimal) -> Option<Self> {
        let mut acc: i128 = if value.unscaled.first().is_some_and(|byte| byte & 0x80 != 0) {
            -1
        } else {
            0
        };
        for byte in &value.unscaled {
            acc = acc.checked_mul(256)?.checked_add(i128::from(*byte))?;
        }
        if value.scale < 0 {
            let factor = 10i128.checked_pow(value.scale.unsigned_abs())?;
            Some(Self {
                unscaled: acc.checked_mul(factor)?,
                scale: 0,
            })
        } else {
            Some(Self {
                unscaled: acc,
                scale: u32::try_from(value.scale).ok()?,
            })
        }
    }

    /// The contract encoding of this value: big-endian two's complement.
    pub fn to_contract(self) -> v1::ExactDecimal {
        let bytes = self.unscaled.to_be_bytes();
        let negative = self.unscaled < 0;
        let fill = if negative { 0xff } else { 0x00 };
        let mut start = 0;
        while start + 1 < bytes.len()
            && bytes[start] == fill
            && (bytes[start + 1] & 0x80 != 0) == negative
        {
            start += 1;
        }
        v1::ExactDecimal {
            unscaled: bytes[start..].to_vec(),
            scale: i32::try_from(self.scale).unwrap_or(i32::MAX),
        }
    }

    /// A venue token: plain decimal or scientific notation, exactly.
    pub fn parse(text: &str) -> Option<Self> {
        let text = text.trim();
        if text.is_empty() {
            return None;
        }
        let (mantissa, exponent) = match text.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
            None => (text, 0),
        };
        let negative = mantissa.starts_with('-');
        let mantissa = mantissa
            .strip_prefix('-')
            .or_else(|| mantissa.strip_prefix('+'))
            .unwrap_or(mantissa);
        let (whole, fraction) = match mantissa.split_once('.') {
            Some((whole, fraction)) => (whole, fraction),
            None => (mantissa, ""),
        };
        if whole.is_empty() && fraction.is_empty() {
            return None;
        }
        if !whole.bytes().all(|byte| byte.is_ascii_digit())
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        let digits = format!("{whole}{fraction}");
        let mut unscaled: i128 = digits.parse().ok()?;
        if negative {
            unscaled = -unscaled;
        }
        let scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
        if scale < 0 {
            unscaled = unscaled.checked_mul(10i128.checked_pow(scale.unsigned_abs())?)?;
            Some(Self { unscaled, scale: 0 })
        } else {
            Some(Self {
                unscaled,
                scale: u32::try_from(scale).ok()?,
            })
        }
    }

    /// The value with trailing zeros removed, so equal numbers share a key.
    pub fn key(&self) -> (i128, u32) {
        let mut unscaled = self.unscaled;
        let mut scale = self.scale;
        if unscaled == 0 {
            return (0, 0);
        }
        while scale > 0 && unscaled % 10 == 0 {
            unscaled /= 10;
            scale -= 1;
        }
        (unscaled, scale)
    }

    /// The source value at the ruled scale, rounded independently of EXI.
    pub fn rounded_financial(self) -> Self {
        let scale = u32::try_from(exi_syntax::decimal::FINANCIAL_DECIMAL_SCALE)
            .expect("the financial decimal scale is nonnegative");
        if self.scale <= scale {
            return self;
        }
        let Some(divisor) = 10_i128.checked_pow(self.scale - scale) else {
            // Even i128's largest magnitude is below half of 10^39.
            return Self { unscaled: 0, scale };
        };
        let mut unscaled = self.unscaled / divisor;
        let remainder = (self.unscaled % divisor).unsigned_abs();
        let half = divisor.unsigned_abs() / 2;
        if remainder > half || (remainder == half && unscaled % 2 != 0) {
            unscaled = unscaled
                .checked_add(self.unscaled.signum())
                .expect("a coefficient divided by at least ten has room for one rounding unit");
        }
        Self { unscaled, scale }
    }

    pub fn multiply(self, other: Self) -> Option<Self> {
        Some(Self {
            unscaled: self.unscaled.checked_mul(other.unscaled)?,
            scale: self.scale.checked_add(other.scale)?,
        })
    }

    pub fn aligned(&self, scale: u32) -> Option<i128> {
        if scale < self.scale {
            return None;
        }
        self.unscaled
            .checked_mul(10i128.checked_pow(scale - self.scale)?)
    }

    /// Numeric order, or `None` when aligning the two would overflow.
    pub fn compare(&self, other: &Self) -> Option<Ordering> {
        let scale = self.scale.max(other.scale);
        Some(self.aligned(scale)?.cmp(&other.aligned(scale)?))
    }

    /// The value as an integer count of `10^-exponent` units, when exact.
    pub fn exact_units(&self, exponent: u32) -> Option<i128> {
        if self.scale <= exponent {
            return self.aligned(exponent);
        }
        let divisor = 10i128.checked_pow(self.scale - exponent)?;
        (self.unscaled % divisor == 0).then(|| self.unscaled / divisor)
    }

    /// Exact render, bounded: a hostile scale cannot ask for gigabytes.
    pub fn render(&self) -> String {
        let negative = self.unscaled < 0;
        let digits = self.unscaled.unsigned_abs().to_string();
        let scale = self.scale as usize;
        let body = if scale == 0 {
            digits
        } else if scale > 64 {
            format!("{digits}e-{scale}")
        } else if digits.len() > scale {
            format!(
                "{}.{}",
                &digits[..digits.len() - scale],
                &digits[digits.len() - scale..]
            )
        } else {
            format!("0.{}{}", "0".repeat(scale - digits.len()), digits)
        };
        if negative {
            format!("-{body}")
        } else {
            body
        }
    }
}

/// Replace `value` with `change` of it. False, leaving it as it was, when the
/// value or its change has no exact form.
pub fn rewrite(value: &mut v1::ExactDecimal, change: impl Fn(Decimal) -> Option<Decimal>) -> bool {
    match Decimal::from_contract(value).and_then(change) {
        Some(changed) => {
            *value = changed.to_contract();
            true
        }
        None => false,
    }
}

/// The first price an event states, where a control plants its defect.
pub fn first_price(event: &mut v1::NormalizedMarketEvent) -> Option<&mut v1::ExactDecimal> {
    use v1::normalized_event_payload::Payload as P;
    match event.payload.as_mut()?.payload.as_mut()? {
        P::Trade(trade) => trade.price.as_mut(),
        P::Bbo(bbo) => bbo.bid_price.as_mut(),
        P::MarkPrice(mark) => mark.mark_price.as_mut(),
        P::IndexPrice(index) => index.index_price.as_mut(),
        P::Kline(kline) => kline.open.as_mut(),
        _ => None,
    }
}
