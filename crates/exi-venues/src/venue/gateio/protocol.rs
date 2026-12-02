use crate::venue::catalog::CatalogLookup;
use crate::venue::{parse_venue_decimal, CatalogNotRead, RawObject, VenueDecimalError};
use exi_contract::{v1, ContractValidationError};
use serde::de::DeserializeOwned;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("Gate response is missing or invalid: {0}")]
    Field(&'static str),
    #[error("Gate source unavailable: {0}")]
    Unavailable(&'static str),
    #[error("{0}")]
    CatalogNotRead(#[from] CatalogNotRead),
    #[error("Gate refused trailing request {code}: {message}")]
    Native { code: i32, message: String },
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Catalog(#[from] super::GateCatalogError),
}

pub fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(body).map_err(|_| Error::Field("JSON"))
}

pub fn read<T: DeserializeOwned>(row: &RawObject, key: &'static str) -> Result<T, Error> {
    decode(row.get(key).ok_or(Error::Field(key))?.get().as_bytes())
}

pub fn optional<T: DeserializeOwned>(
    row: &RawObject,
    key: &'static str,
) -> Result<Option<T>, Error> {
    row.get(key)
        .filter(|v| v.get() != "null")
        .map(|v| decode(v.get().as_bytes()))
        .transpose()
}

pub fn text(row: &RawObject, key: &'static str) -> Result<String, Error> {
    let raw = row.get(key).ok_or(Error::Field(key))?.get();
    if raw.starts_with('"') {
        decode(raw.as_bytes())
    } else {
        Ok(raw.to_owned())
    }
}

pub fn decimal(row: &RawObject, key: &'static str) -> Result<v1::ExactDecimal, Error> {
    Ok(parse_venue_decimal(
        row.get(key).ok_or(Error::Field(key))?.get().as_bytes(),
    )?)
}

pub fn optional_decimal(
    row: &RawObject,
    key: &'static str,
) -> Result<Option<v1::ExactDecimal>, Error> {
    row.get(key)
        .filter(|v| !matches!(v.get(), "null" | "\"\""))
        .map(|v| parse_venue_decimal(v.get().as_bytes()).map_err(Into::into))
        .transpose()
}

pub fn time(
    row: &RawObject,
    key: &'static str,
    decimal_power: i32,
) -> Result<v1::Timestamp, Error> {
    let token = exi_syntax::decimal::lex_decimal_token(text(row, key)?.as_bytes())
        .map_err(|_| Error::Field(key))?;
    let power = decimal_power - token.scale;
    let epoch = if power >= 0 {
        token
            .unscaled
            .checked_mul(10_i128.checked_pow(power as u32).ok_or(Error::Field(key))?)
            .ok_or(Error::Field(key))?
    } else {
        let divisor = 10_i128
            .checked_pow((-power) as u32)
            .ok_or(Error::Field(key))?;
        if token.unscaled % divisor != 0 {
            return Err(Error::Field(key));
        }
        token.unscaled / divisor
    };
    Ok(v1::Timestamp {
        epoch_value: i64::try_from(epoch).map_err(|_| Error::Field(key))?,
        unit: v1::TimeUnit::Nanoseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    })
}

pub fn nanos(time: &v1::Timestamp) -> i128 {
    i128::from(time.epoch_value)
        * match v1::TimeUnit::try_from(time.unit).expect("typed timestamp unit") {
            v1::TimeUnit::Seconds => 1_000_000_000,
            v1::TimeUnit::Milliseconds => 1_000_000,
            v1::TimeUnit::Microseconds => 1_000,
            v1::TimeUnit::Nanoseconds => 1,
            v1::TimeUnit::Unspecified => unreachable!("typed timestamp unit"),
        }
}

pub fn observed() -> v1::Timestamp {
    crate::venue::dispatch::producer_timestamp_ms(crate::venue::private_runner::epoch_ms())
}

/// Classify an instrument identity against its market's catalog in one read.
pub fn instrument_lookup(
    identity: &v1::InstrumentIdentity,
) -> Result<CatalogLookup<super::GateInstrument>, Error> {
    Ok(super::catalog_lookup(
        v1::MarketType::try_from(identity.market_type).expect("typed market"),
        &identity.venue_symbol,
    )?)
}

fn absent() -> Error {
    Error::Unavailable("instrument is absent from Gate's catalog")
}

pub fn instrument(
    identity: &v1::InstrumentIdentity,
) -> Result<std::sync::Arc<super::GateInstrument>, Error> {
    instrument_lookup(identity)?.resolve(|| CatalogNotRead.into(), absent)
}

/// The instrument's Gate record: `not_read` while its market's catalog has not
/// been read, else `failed` with why it cannot be resolved.
pub fn resolved_instrument<E>(
    identity: &v1::InstrumentIdentity,
    not_read: E,
    failed: impl Fn(String) -> E,
) -> Result<std::sync::Arc<super::GateInstrument>, E> {
    let unresolved = |error: Error| failed(error.to_string());
    instrument_lookup(identity)
        .map_err(unresolved)?
        .resolve(|| not_read, || unresolved(absent()))
}

pub fn identity(native: &super::GateInstrument) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: exi_contract::format_instrument_id(
            v1::ExiVenue::Gateio,
            native.market,
            &native.canonical_symbol,
        ),
        venue: v1::ExiVenue::Gateio as i32,
        market_type: native.market as i32,
        venue_symbol: native.canonical_symbol.clone(),
    }
}

pub fn path(native: &super::GateInstrument, suffix: &str) -> String {
    if native.market == v1::MarketType::Spot {
        format!("/api/v4/spot/{suffix}")
    } else {
        format!(
            "/api/v4/{}/{}/{suffix}",
            if native.delivery {
                "delivery"
            } else {
                "futures"
            },
            native
                .settlement_asset
                .as_ref()
                .expect("derivative settlement")
                .to_ascii_lowercase()
        )
    }
}

pub fn absolute(value: v1::ExactDecimal) -> Result<v1::ExactDecimal, Error> {
    if value.unscaled[0] & 0x80 != 0 {
        Ok(crate::venue::negate_venue_decimal(&value)?)
    } else {
        Ok(value)
    }
}

pub fn side(value: &str) -> Result<i32, Error> {
    match value {
        "buy" => Ok(v1::OrderSide::Buy as i32),
        "sell" => Ok(v1::OrderSide::Sell as i32),
        _ => Err(Error::Field("side")),
    }
}

pub fn private_instrument(
    identity: &v1::InstrumentIdentity,
) -> Result<std::sync::Arc<super::GateInstrument>, Error> {
    let native = instrument(identity)?;
    if native.market == v1::MarketType::Futures
        && (native.delivery || native.settlement_asset.as_deref() != Some("USDT"))
    {
        return Err(Error::Unavailable("Gate private scope is classic Spot and USDT perpetuals; additional public products grant no execution lane"));
    }
    Ok(native)
}
