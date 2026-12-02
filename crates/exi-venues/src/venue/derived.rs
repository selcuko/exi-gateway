//! Values EXI computes exactly from venue values, published with a DERIVED
//! origin.

use exi_contract::v1;

use super::{
    add_venue_decimals, divide_venue_decimals_rounded, multiply_venue_decimals,
    parse_venue_decimal, VenueDecimalError,
};

/// The long and short shares behind a stated long/short ratio `r`, when every
/// counted account is long or short: `r / (1 + r)` and `1 / (1 + r)`, each
/// rounded half to even to the financial scale.
pub fn shares_from_ratio(
    ratio: &v1::ExactDecimal,
) -> Result<(v1::ExactDecimal, v1::ExactDecimal), VenueDecimalError> {
    let one = parse_venue_decimal(b"1")?;
    let total = add_venue_decimals(&one, ratio)?;
    Ok((
        divide_venue_decimals_rounded(ratio, &total)?,
        divide_venue_decimals_rounded(&one, &total)?,
    ))
}

/// A quote value as a base quantity times a price.
pub fn quote_value(
    base_quantity: &v1::ExactDecimal,
    price: &v1::ExactDecimal,
) -> Result<v1::ExactDecimal, VenueDecimalError> {
    multiply_venue_decimals(base_quantity, price)
}
