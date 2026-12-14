use exi_contract::v1;
use exi_contract::{admitted_depth_levels, format_instrument_id, ValidateContract};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock, RwLock};
use thiserror::Error;

use crate::public_matrix::supported_family_ids;
use crate::venue::catalog::{CatalogLookup, MarketInstruments};
use crate::venue::{
    divide_venue_decimals_exact, is_decimal_grid_aligned, multiply_venue_decimals,
    parse_venue_decimal, CatalogBuildError, CatalogIssue, CatalogNotRead, CatalogSnapshotBuilder,
    VenueDecimalError,
};

const CATALOG_REJECTION_ERROR_ID: u32 = 7_648;
const SPOT_METADATA_ENDPOINT: &str =
    "https://openapi.okx.com/api/v5/public/instruments?instType=SPOT";
const FUTURES_METADATA_ENDPOINT: &str =
    "https://openapi.okx.com/api/v5/public/instruments?instType=SWAP";

#[derive(Debug, Error)]
pub enum OkxCatalogError {
    #[error("invalid OKX public-instruments JSON")]
    Malformed,
    #[error("OKX public-instruments returned an upstream failure")]
    UpstreamFailure,
    #[error("OKX catalog contains conflicting canonical instrument {0}")]
    ConflictingCanonicalInstrument(String),
    #[error("OKX catalog metadata lock was poisoned")]
    LockPoisoned,
    #[error("instrument identity is not a valid OKX public instrument")]
    InvalidInstrumentIdentity,
    #[error("OKX catalog has no native instrument for {0}")]
    UnknownInstrument(String),
    #[error("{0}")]
    CatalogNotRead(#[from] CatalogNotRead),
    #[error("OKX instrument metadata is unusable: {0}")]
    UnusableInstrument(String),
    #[error(transparent)]
    Build(#[from] CatalogBuildError),
}

#[derive(Debug, Clone)]
pub struct OkxInstrument {
    pub canonical_symbol: String,
    pub native_instrument_id: String,
    pub index_instrument_id: Option<String>,
    /// Settlement asset for derivative economic facts; absent for cash spot.
    pub settlement_asset: Option<String>,
    /// Trading-fee group advertised by the instrument catalog. Fee responses
    /// must be matched against this exact group; deprecated family-wide rates
    /// are never used as substitutes.
    pub fee_group_id: String,
    /// Quantity grid used on the OKX wire (base units for spot, contracts for swaps).
    pub native_quantity_step: v1::ExactDecimal,
    /// Base-asset quantity represented by one derivative contract.
    pub base_quantity_per_contract: Option<v1::ExactDecimal>,
    pub price_tick: v1::ExactDecimal,
    pub base_quantity_step: v1::ExactDecimal,
    pub minimum_base_quantity: v1::ExactDecimal,
    pub maximum_base_quantity: Option<v1::ExactDecimal>,
}

impl OkxInstrument {
    pub fn base_quantity(
        &self,
        wire_quantity: &v1::ExactDecimal,
    ) -> Result<v1::ExactDecimal, VenueDecimalError> {
        match &self.base_quantity_per_contract {
            Some(contract_value) => multiply_venue_decimals(wire_quantity, contract_value),
            None => Ok(wire_quantity.clone()),
        }
    }

    pub fn contract_quantity(
        &self,
        base_quantity: &v1::ExactDecimal,
    ) -> Result<v1::ExactDecimal, VenueDecimalError> {
        let contract_quantity = match &self.base_quantity_per_contract {
            Some(contract_value) => divide_venue_decimals_exact(base_quantity, contract_value),
            None => Ok(base_quantity.clone()),
        }?;
        if !is_decimal_grid_aligned(&contract_quantity, &self.native_quantity_step)? {
            return Err(VenueDecimalError::ArithmeticOverflow);
        }
        Ok(contract_quantity)
    }
}

#[derive(Default)]
struct CatalogState {
    by_canonical: MarketInstruments<OkxInstrument>,
    by_native: MarketInstruments<OkxInstrument>,
    by_index: BTreeMap<String, Arc<OkxInstrument>>,
    loaded_markets: BTreeSet<i32>,
}

static CATALOG: OnceLock<RwLock<CatalogState>> = OnceLock::new();

fn catalog() -> &'static RwLock<CatalogState> {
    CATALOG.get_or_init(|| RwLock::new(CatalogState::default()))
}

/// Classify a canonical symbol against one market's catalog in one read.
pub fn catalog_lookup(
    market_type: v1::MarketType,
    canonical_symbol: &str,
) -> Result<CatalogLookup<OkxInstrument>, OkxCatalogError> {
    catalog()
        .read()
        .map_err(|_| OkxCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog.by_canonical.lookup(
                &catalog.loaded_markets,
                market_type as i32,
                canonical_symbol,
            )
        })
}

/// Classify an OKX instrument identity against its market's catalog in one read.
pub fn native_instrument_lookup(
    identity: &v1::InstrumentIdentity,
) -> Result<CatalogLookup<OkxInstrument>, OkxCatalogError> {
    identity
        .validate_contract()
        .map_err(|_| OkxCatalogError::InvalidInstrumentIdentity)?;
    if identity.venue != v1::ExiVenue::Okx as i32 {
        return Err(OkxCatalogError::InvalidInstrumentIdentity);
    }
    let market_type = v1::MarketType::try_from(identity.market_type)
        .map_err(|_| OkxCatalogError::InvalidInstrumentIdentity)?;
    catalog_lookup(market_type, &identity.venue_symbol)
}

pub fn native_instrument(
    identity: &v1::InstrumentIdentity,
) -> Result<Arc<OkxInstrument>, OkxCatalogError> {
    native_instrument_lookup(identity)?.resolve(
        || CatalogNotRead.into(),
        || OkxCatalogError::UnknownInstrument(identity.venue_symbol.clone()),
    )
}

pub fn instrument_for_native(
    market_type: v1::MarketType,
    native_instrument_id: &str,
) -> Result<Option<Arc<OkxInstrument>>, OkxCatalogError> {
    catalog()
        .read()
        .map_err(|_| OkxCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog
                .by_native
                .get(market_type as i32, native_instrument_id)
        })
}

/// Classify a native instrument ID against one market's catalog in one read.
pub fn native_lookup(
    market_type: v1::MarketType,
    native_instrument_id: &str,
) -> Result<CatalogLookup<OkxInstrument>, OkxCatalogError> {
    catalog()
        .read()
        .map_err(|_| OkxCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog.by_native.lookup(
                &catalog.loaded_markets,
                market_type as i32,
                native_instrument_id,
            )
        })
}

pub fn instrument_for_index(
    native_index_instrument_id: &str,
) -> Result<Option<Arc<OkxInstrument>>, OkxCatalogError> {
    catalog()
        .read()
        .map_err(|_| OkxCatalogError::LockPoisoned)
        .map(|catalog| catalog.by_index.get(native_index_instrument_id).cloned())
}

#[derive(Debug, Deserialize)]
struct InstrumentsResponse {
    code: String,
    #[serde(default)]
    data: Vec<WireInstrument>,
}

#[derive(Debug, Deserialize)]
struct WireInstrument {
    #[serde(rename = "instType")]
    instrument_type: String,
    #[serde(rename = "instId")]
    instrument_id: String,
    #[serde(rename = "instFamily", default)]
    instrument_family: String,
    #[serde(rename = "uly", default)]
    underlying: String,
    #[serde(rename = "baseCcy", default)]
    base_currency: String,
    #[serde(rename = "quoteCcy", default)]
    quote_currency: String,
    #[serde(rename = "settleCcy", default)]
    settlement_currency: String,
    state: String,
    #[serde(rename = "tickSz")]
    tick_size: String,
    #[serde(rename = "lotSz")]
    lot_size: String,
    #[serde(rename = "minSz")]
    minimum_size: String,
    #[serde(rename = "maxLmtSz", default)]
    maximum_limit_size: String,
    #[serde(rename = "maxMktSz", default)]
    maximum_market_size: String,
    #[serde(rename = "ctVal", default)]
    contract_value: String,
    #[serde(rename = "ctMult", default)]
    contract_multiplier: String,
    #[serde(rename = "ctValCcy", default)]
    contract_value_currency: String,
    #[serde(rename = "ctType", default)]
    contract_type: String,
    #[serde(rename = "groupId", default)]
    fee_group_id: String,
}

pub fn decode_catalog(
    market_type: v1::MarketType,
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, OkxCatalogError> {
    let response: InstrumentsResponse =
        serde_json::from_slice(body).map_err(|_| OkxCatalogError::Malformed)?;
    if response.code != "0" {
        return Err(OkxCatalogError::UpstreamFailure);
    }
    let scope = v1::CatalogScope {
        venue: v1::ExiVenue::Okx as i32,
        market_type: market_type as i32,
    };
    let mut builder = CatalogSnapshotBuilder::new(scope, observed_at)?;
    let mut accepted = Vec::new();
    let mut canonical_seen = BTreeMap::new();
    for instrument in response.data {
        if !belongs_to_supported_scope(market_type, &instrument) {
            continue;
        }
        let native = instrument.instrument_id.clone();
        match catalog_record(market_type, instrument) {
            Ok((record, metadata)) => {
                if let Some(previous) = canonical_seen.insert(
                    metadata.canonical_symbol.clone(),
                    metadata.native_instrument_id.clone(),
                ) {
                    if previous != metadata.native_instrument_id {
                        return Err(OkxCatalogError::ConflictingCanonicalInstrument(
                            metadata.canonical_symbol,
                        ));
                    }
                }
                builder.accept(record)?;
                accepted.push(metadata);
            }
            Err(issue) => builder.reject(rejection(&native, issue))?,
        }
    }
    let snapshot = builder.build()?;
    install_scope(market_type, accepted)?;
    Ok(snapshot)
}

/// One instrument's rules from a public instruments read of it, decoded as the
/// catalog decodes them: sizes in base-asset units.
pub fn decode_instrument_rules(
    market_type: v1::MarketType,
    native_instrument_id: &str,
    body: &[u8],
) -> Result<OkxInstrument, OkxCatalogError> {
    let response: InstrumentsResponse =
        serde_json::from_slice(body).map_err(|_| OkxCatalogError::Malformed)?;
    if response.code != "0" {
        return Err(OkxCatalogError::UpstreamFailure);
    }
    let instrument = response
        .data
        .into_iter()
        .find(|instrument| instrument.instrument_id == native_instrument_id)
        .ok_or_else(|| OkxCatalogError::UnknownInstrument(native_instrument_id.to_owned()))?;
    catalog_record(market_type, instrument)
        .map(|(_, metadata)| metadata)
        .map_err(|issue| OkxCatalogError::UnusableInstrument(issue.detail))
}

fn belongs_to_supported_scope(market_type: v1::MarketType, instrument: &WireInstrument) -> bool {
    match market_type {
        v1::MarketType::Spot => {
            // A Spot response names Spot rows; an unmaterialized pre-open row
            // with neither currency is outside every served scope.
            instrument.instrument_type == "SPOT"
                && !(instrument.state == "preopen"
                    && instrument.base_currency.is_empty()
                    && instrument.quote_currency.is_empty())
        }
        v1::MarketType::Futures => {
            if instrument.instrument_type != "SWAP" {
                return true;
            }
            if (!instrument.settlement_currency.is_empty()
                && instrument.settlement_currency != "USDT")
                || (!instrument.contract_type.is_empty() && instrument.contract_type != "linear")
            {
                return false;
            }
            let family = if instrument.instrument_family.is_empty() {
                instrument.underlying.as_str()
            } else {
                instrument.instrument_family.as_str()
            };
            let mut parts = family.split('-');
            let (Some(base), Some(quote), None) = (parts.next(), parts.next(), parts.next()) else {
                return true;
            };
            if quote != "USDT" {
                return false;
            }
            instrument.contract_value_currency.is_empty()
                || instrument.contract_value_currency == base
        }
        v1::MarketType::Unspecified => true,
    }
}

fn catalog_record(
    market_type: v1::MarketType,
    instrument: WireInstrument,
) -> Result<(v1::InstrumentCatalogRecord, OkxInstrument), CatalogIssue> {
    let expected_type = match market_type {
        v1::MarketType::Spot => "SPOT",
        v1::MarketType::Futures => "SWAP",
        v1::MarketType::Unspecified => {
            return Err(CatalogIssue::unsupported_market("unspecified market type"))
        }
    };
    if instrument.instrument_type != expected_type {
        return Err(CatalogIssue::unsupported_market(
            "instrument type disagrees with requested scope",
        ));
    }
    let status = instrument_status(&instrument.state).ok_or_else(|| {
        CatalogIssue::invalid_identity(format!("unknown OKX instrument state {}", instrument.state))
    })?;
    let post_only = instrument.state == "post_only";
    let (base_asset, quote_asset, index_instrument_id, contract_value, settlement_asset) =
        match market_type {
            v1::MarketType::Spot => {
                let base = required_text(&instrument.base_currency, "baseCcy")?;
                let quote = required_text(&instrument.quote_currency, "quoteCcy")?;
                if quote != "USDT" {
                    return Err(CatalogIssue::unsupported_market(
                        "only USDT-quoted spot instruments are supported",
                    ));
                }
                (base, quote, None, None, None)
            }
            v1::MarketType::Futures => {
                let family = required_text(
                    if instrument.instrument_family.is_empty() {
                        &instrument.underlying
                    } else {
                        &instrument.instrument_family
                    },
                    "instFamily/uly",
                )?;
                let (base, quote) = split_pair(&family)?;
                if quote != "USDT"
                    || instrument.settlement_currency != "USDT"
                    || instrument.contract_type != "linear"
                    || instrument.contract_value_currency != base
                {
                    return Err(CatalogIssue::unsupported_market(
                        "only linear USDT swaps with base-denominated ctVal are supported",
                    ));
                }
                // One contract is worth ctVal * ctMult of the base asset. Reading
                // ctVal alone forks every instrument whose multiplier is not 1.
                let base_per_contract = multiply_venue_decimals(
                    &required_decimal(&instrument.contract_value, "ctVal")?,
                    &required_decimal(&instrument.contract_multiplier, "ctMult")?,
                )
                .map_err(|error| {
                    CatalogIssue::invalid_decimal(format!(
                        "invalid OKX ctVal*ctMult contract value: {error}"
                    ))
                })?;
                (
                    base.to_owned(),
                    quote.to_owned(),
                    Some(family),
                    Some(base_per_contract),
                    Some(instrument.settlement_currency.clone()),
                )
            }
            v1::MarketType::Unspecified => unreachable!(),
        };
    // Futures scope admits only linear USDT SWAP rows, and OKX swaps are perpetual.
    let futures_contract = settlement_asset
        .clone()
        .map(|settlement_asset| v1::FuturesContract {
            kind: v1::FuturesContractKind::LinearPerpetual as i32,
            settlement_asset,
        });
    let canonical_symbol = format!("{base_asset}{quote_asset}");
    if canonical_symbol.is_empty()
        || !canonical_symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return Err(CatalogIssue::invalid_identity(
            "canonical OKX symbol is not uppercase alphanumeric".to_owned(),
        ));
    }
    let scale = contract_value.as_ref();
    let native_quantity_step = required_decimal(&instrument.lot_size, "lotSz")?;
    let lot_size = match scale {
        Some(scale) => multiply_venue_decimals(&native_quantity_step, scale).map_err(|error| {
            CatalogIssue::invalid_decimal(format!(
                "invalid OKX lotSz base-quantity conversion: {error}"
            ))
        })?,
        None => native_quantity_step.clone(),
    };
    let minimum_size = normalized_decimal(&instrument.minimum_size, "minSz", scale)?;
    let maximum_limit =
        optional_normalized_decimal(&instrument.maximum_limit_size, "maxLmtSz", scale)?;
    let maximum_market = match market_type {
        v1::MarketType::Spot => None,
        v1::MarketType::Futures => {
            optional_normalized_decimal(&instrument.maximum_market_size, "maxMktSz", scale)?
        }
        v1::MarketType::Unspecified => unreachable!(),
    };
    let price_tick = required_decimal(&instrument.tick_size, "tickSz")?;
    let native_symbol = instrument.instrument_id;
    let quantity_precision = Some(native_quantity_step.scale);
    let metadata = OkxInstrument {
        canonical_symbol: canonical_symbol.clone(),
        native_instrument_id: native_symbol.clone(),
        index_instrument_id,
        settlement_asset,
        fee_group_id: required_text(&instrument.fee_group_id, "groupId")?,
        native_quantity_step,
        base_quantity_per_contract: contract_value,
        price_tick: price_tick.clone(),
        base_quantity_step: lot_size.clone(),
        minimum_base_quantity: minimum_size.clone(),
        maximum_base_quantity: maximum_limit.clone(),
    };
    let record = v1::InstrumentCatalogRecord {
        spot_commission_assets: None,
        restrictions: post_only.then_some(v1::InstrumentTradingRestrictions {
            post_only: Some(true),
            ..Default::default()
        }),
        futures_contract,

        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format_instrument_id(v1::ExiVenue::Okx, market_type, &canonical_symbol),
            venue: v1::ExiVenue::Okx as i32,
            market_type: market_type as i32,
            venue_symbol: canonical_symbol,
        }),
        status: Some(status as i32),
        base_asset: base_asset.clone(),
        quote_asset: quote_asset.clone(),
        filters: Some(v1::InstrumentTradingFilters {
            market_take_bound: None,
            price_tick_steps: Vec::new(),
            tick_size: Some(price_tick),
            step_size: Some(lot_size.clone()),
            min_price: None,
            max_price: None,
            min_quantity: Some(minimum_size.clone()),
            max_quantity: maximum_limit.clone(),
            // OKX's instrument endpoint publishes no notional rule.
            min_notional: None,
            market_min_quantity: Some(minimum_size),
            market_max_quantity: maximum_market,
            market_step_size: Some(lot_size),
            percent_price_multiplier_down: None,
            percent_price_multiplier_up: None,
        }),
        supported_families: supported_family_ids(v1::ExiVenue::Okx, market_type),
        provenance: Some(v1::InstrumentMetadataProvenance {
            expiry_time: None,
            public_data_alias_native_symbol: None,
            settlement_asset: None,
            instrument_type: None,

            source_endpoint: match market_type {
                v1::MarketType::Spot => SPOT_METADATA_ENDPOINT,
                v1::MarketType::Futures => FUTURES_METADATA_ENDPOINT,
                v1::MarketType::Unspecified => unreachable!(),
            }
            .to_owned(),
            native_symbol: native_symbol.clone(),
            alternate_symbol: None,
            websocket_symbol: Some(native_symbol),
            quantity_unit: if market_type == v1::MarketType::Spot {
                v1::InstrumentQuantityUnit::BaseAsset as i32
            } else {
                v1::InstrumentQuantityUnit::Contract as i32
            },
            contract_size: metadata.base_quantity_per_contract.clone(),
            quantity_precision,
            native_base_asset: Some(base_asset),
            native_quote_asset: Some(quote_asset),
        }),
        admitted_depth_levels: admitted_depth_levels(v1::ExiVenue::Okx, market_type),
    };
    record
        .validate_contract()
        .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?;
    Ok((record, metadata))
}

fn install_scope(
    market_type: v1::MarketType,
    instruments: Vec<OkxInstrument>,
) -> Result<(), OkxCatalogError> {
    let mut state = catalog()
        .write()
        .map_err(|_| OkxCatalogError::LockPoisoned)?;
    let market = market_type as i32;
    state.by_canonical.remove_market(market);
    state.by_native.remove_market(market);
    if market_type == v1::MarketType::Futures {
        state.by_index.clear();
    }
    for instrument in instruments {
        let instrument = Arc::new(instrument);
        state.by_canonical.insert(
            market,
            instrument.canonical_symbol.clone(),
            Arc::clone(&instrument),
        );
        state.by_native.insert(
            market,
            instrument.native_instrument_id.clone(),
            Arc::clone(&instrument),
        );
        if let Some(index_instrument_id) = &instrument.index_instrument_id {
            state
                .by_index
                .insert(index_instrument_id.clone(), instrument);
        }
    }
    state.loaded_markets.insert(market);
    Ok(())
}

fn instrument_status(value: &str) -> Option<v1::InstrumentStatus> {
    match value {
        "live" => Some(v1::InstrumentStatus::Trading),
        "preopen" => Some(v1::InstrumentStatus::PreTrading),
        "suspend" | "rebase" => Some(v1::InstrumentStatus::Halted),
        "post_only" => Some(v1::InstrumentStatus::Trading),
        "expired" | "test" => Some(v1::InstrumentStatus::Delisted),
        _ => None,
    }
}

fn split_pair(value: &str) -> Result<(&str, &str), CatalogIssue> {
    let mut parts = value.split('-');
    let base = parts.next().filter(|value| !value.is_empty());
    let quote = parts.next().filter(|value| !value.is_empty());
    match (base, quote, parts.next()) {
        (Some(base), Some(quote), None) => Ok((base, quote)),
        _ => Err(CatalogIssue::invalid_identity(format!(
            "invalid OKX instrument family {value}"
        ))),
    }
}

fn required_text(value: &str, field: &'static str) -> Result<String, CatalogIssue> {
    (!value.trim().is_empty())
        .then(|| value.to_owned())
        .ok_or_else(|| missing(field))
}

fn required_decimal(value: &str, field: &'static str) -> Result<v1::ExactDecimal, CatalogIssue> {
    if value.is_empty() {
        return Err(missing(field));
    }
    let token = format!("\"{value}\"");
    parse_venue_decimal(token.as_bytes())
        .map_err(|error| CatalogIssue::invalid_decimal(format!("invalid OKX {field}: {error}")))
}

fn normalized_decimal(
    value: &str,
    field: &'static str,
    factor: Option<&v1::ExactDecimal>,
) -> Result<v1::ExactDecimal, CatalogIssue> {
    let value = required_decimal(value, field)?;
    let Some(factor) = factor else {
        return Ok(value);
    };
    multiply_venue_decimals(&value, factor).map_err(|error| {
        CatalogIssue::invalid_decimal(format!(
            "invalid OKX {field} base-quantity conversion: {error}"
        ))
    })
}

fn optional_normalized_decimal(
    value: &str,
    field: &'static str,
    factor: Option<&v1::ExactDecimal>,
) -> Result<Option<v1::ExactDecimal>, CatalogIssue> {
    if value.is_empty() {
        return Ok(None);
    }
    normalized_decimal(value, field, factor).map(Some)
}

fn missing(field: &'static str) -> CatalogIssue {
    CatalogIssue::missing_metadata(format!("OKX public-instruments omitted {field}"))
}

fn rejection(native_symbol: &str, issue: CatalogIssue) -> v1::CatalogInstrumentRejection {
    let detail = format!("OKX instrument {native_symbol}: {}", issue.detail);
    CatalogIssue { detail, ..issue }.rejection(
        CATALOG_REJECTION_ERROR_ID,
        "OKX catalog instrument rejected",
        Some(
            native_symbol
                .strip_suffix("-SWAP")
                .unwrap_or(native_symbol)
                .replace('-', ""),
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observed_at() -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: 1_792_695_025_940,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        }
    }

    fn fixture(name: &str) -> serde_json::Value {
        let path = format!(
            "{}/../../corpora/okx/deterministic/{name}",
            env!("CARGO_MANIFEST_DIR")
        );
        serde_json::from_slice(&std::fs::read(path).expect("the synthetic OKX fixture is readable"))
            .expect("the synthetic OKX fixture is JSON")
    }

    /// A response to a Spot request names Spot rows, so a row of another
    /// instrument type is outside the requested scope instead of being
    /// admitted and then rejected as an unsupported market.
    #[test]
    fn a_spot_response_excludes_a_row_of_another_instrument_type() {
        let mut body = fixture("catalog_spot.json");
        let swap = fixture("catalog_swap.json")["data"][0].clone();
        body["data"]
            .as_array_mut()
            .expect("data is an array")
            .push(swap);
        let body = serde_json::to_vec(&body).expect("the derived catalog is JSON");
        let snapshot = decode_catalog(v1::MarketType::Spot, &body, observed_at())
            .expect("the catalog decodes");
        assert_eq!(
            snapshot.instruments.len(),
            1,
            "only the Spot row is in the Spot scope"
        );
        assert!(
            snapshot.rejections.is_empty(),
            "an out-of-scope row is not a Spot rejection"
        );
    }
}
