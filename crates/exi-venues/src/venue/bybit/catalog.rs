use exi_contract::v1;
use exi_contract::{admitted_depth_levels, ValidateContract};
use serde::Deserialize;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

use crate::public_matrix::supported_family_ids;
use crate::venue::{parse_venue_decimal, CatalogBuildError, CatalogIssue, CatalogSnapshotBuilder};

use super::ws::{BYBIT_FUTURES_DISCOVERY_URL, BYBIT_SPOT_DISCOVERY_URL};

const CATALOG_REJECTION_ERROR_ID: u32 = 7_612;

#[derive(Debug, Error)]
pub enum BybitCatalogError {
    #[error("invalid Bybit instruments-info JSON")]
    Malformed,
    #[error("Bybit instruments-info returned an upstream failure")]
    UpstreamFailure,
    #[error("Bybit instruments-info pages disagree for instrument {0}")]
    ConflictingInstrument(String),
    #[error(transparent)]
    Build(#[from] CatalogBuildError),
}

#[derive(Debug, Deserialize)]
struct InstrumentsResponse {
    #[serde(rename = "retCode")]
    return_code: i64,
    result: InstrumentsResult,
}

#[derive(Debug, Deserialize)]
struct InstrumentsResult {
    category: String,
    list: Vec<BybitInstrument>,
    #[serde(rename = "nextPageCursor", default)]
    next_page_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BybitInstrument {
    symbol: String,
    status: String,
    #[serde(rename = "baseCoin")]
    base_coin: Option<String>,
    #[serde(rename = "quoteCoin")]
    quote_coin: Option<String>,
    #[serde(default, rename = "settleCoin")]
    settle_coin: Option<String>,
    #[serde(default, rename = "contractType")]
    contract_type: Option<String>,
    #[serde(rename = "priceFilter")]
    price_filter: Option<PriceFilter>,
    #[serde(rename = "lotSizeFilter")]
    lot_size_filter: Option<LotSizeFilter>,
}

#[derive(Debug, Deserialize)]
struct PriceFilter {
    #[serde(rename = "tickSize")]
    tick_size: Option<String>,
    #[serde(rename = "minPrice")]
    min_price: Option<String>,
    #[serde(rename = "maxPrice")]
    max_price: Option<String>,
}

#[derive(Debug, Deserialize)]
struct LotSizeFilter {
    #[serde(rename = "qtyStep")]
    quantity_step: Option<String>,
    #[serde(rename = "basePrecision")]
    base_precision: Option<String>,
    #[serde(rename = "minOrderQty")]
    min_quantity: Option<String>,
    #[serde(rename = "maxOrderQty")]
    max_quantity: Option<String>,
    #[serde(rename = "maxLimitOrderQty")]
    max_limit_quantity: Option<String>,
    #[serde(rename = "maxMarketOrderQty")]
    spot_max_market_quantity: Option<String>,
    #[serde(rename = "maxMktOrderQty")]
    futures_max_market_quantity: Option<String>,
    #[serde(rename = "minNotionalValue", alias = "minOrderAmt")]
    min_notional: Option<String>,
}

#[derive(PartialEq)]
enum CatalogOutcome {
    Accepted(Box<v1::InstrumentCatalogRecord>),
    Rejected(v1::CatalogInstrumentRejection),
}

pub fn decode_catalog(
    market_type: v1::MarketType,
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, BybitCatalogError> {
    decode_catalog_pages(market_type, std::iter::once(body), observed_at)
}

pub fn next_catalog_cursor(
    market_type: v1::MarketType,
    body: &[u8],
) -> Result<Option<String>, BybitCatalogError> {
    let response = decode_response(market_type, body)?;
    Ok(response
        .result
        .next_page_cursor
        .filter(|cursor| !cursor.is_empty()))
}

/// Settlement-asset discovery uses every native linear row, even when an
/// unrelated price/quantity rule prevents that row's public trading admission.
pub(super) fn linear_settlement_assets<'a>(
    bodies: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Vec<String>, BybitCatalogError> {
    let mut assets = BTreeSet::new();
    for body in bodies {
        for instrument in decode_response(v1::MarketType::Futures, body)?.result.list {
            let asset = instrument
                .settle_coin
                .filter(|asset| !asset.is_empty() && asset.trim() == asset)
                .ok_or(BybitCatalogError::Malformed)?;
            assets.insert(asset);
        }
    }
    if assets.is_empty() {
        return Err(BybitCatalogError::Malformed);
    }
    Ok(assets.into_iter().collect())
}

pub fn decode_catalog_pages<'a>(
    market_type: v1::MarketType,
    bodies: impl IntoIterator<Item = &'a [u8]>,
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, BybitCatalogError> {
    let scope = v1::CatalogScope {
        venue: v1::ExiVenue::Bybit as i32,
        market_type: market_type as i32,
    };
    let mut outcomes = BTreeMap::new();
    for body in bodies {
        let response = decode_response(market_type, body)?;
        for instrument in response.result.list {
            let symbol = instrument.symbol.clone();
            let outcome = match catalog_record(market_type, instrument) {
                Ok(record) => CatalogOutcome::Accepted(Box::new(record)),
                Err(issue) => CatalogOutcome::Rejected(rejection(&symbol, issue)),
            };
            match outcomes.entry(symbol.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(outcome);
                }
                Entry::Occupied(entry) if entry.get() == &outcome => {}
                Entry::Occupied(_) => {
                    return Err(BybitCatalogError::ConflictingInstrument(symbol));
                }
            }
        }
    }
    let mut builder = CatalogSnapshotBuilder::new(scope, observed_at)?;
    for outcome in outcomes.into_values() {
        match outcome {
            CatalogOutcome::Accepted(record) => builder.accept(*record)?,
            CatalogOutcome::Rejected(rejection) => builder.reject(rejection)?,
        }
    }
    builder.build().map_err(Into::into)
}

fn decode_response(
    market_type: v1::MarketType,
    body: &[u8],
) -> Result<InstrumentsResponse, BybitCatalogError> {
    let response: InstrumentsResponse =
        serde_json::from_slice(body).map_err(|_| BybitCatalogError::Malformed)?;
    if response.return_code != 0 {
        return Err(BybitCatalogError::UpstreamFailure);
    }
    let expected_category = match market_type {
        v1::MarketType::Spot => "spot",
        v1::MarketType::Futures => "linear",
        v1::MarketType::Unspecified => return Err(BybitCatalogError::Malformed),
    };
    if response.result.category != expected_category {
        return Err(BybitCatalogError::Malformed);
    }
    Ok(response)
}

fn catalog_record(
    market_type: v1::MarketType,
    instrument: BybitInstrument,
) -> Result<v1::InstrumentCatalogRecord, CatalogIssue> {
    if instrument.contract_type.as_deref() == Some("LinearFutures") {
        return Err(CatalogIssue::unsupported_market(format!(
            "Bybit dated linear future {} is not supported",
            instrument.symbol
        )));
    }
    let status = instrument_status(&instrument.status).ok_or_else(|| {
        CatalogIssue::invalid_identity(format!(
            "unknown Bybit instrument status {}",
            instrument.status
        ))
    })?;
    let base_asset = required_text(instrument.base_coin, "baseCoin")?;
    let quote_asset = required_text(instrument.quote_coin, "quoteCoin")?;
    let filters = trading_filters(
        market_type,
        instrument.price_filter,
        instrument.lot_size_filter,
    )?;
    let native_symbol = instrument.symbol;
    let quantity_precision = filters.step_size.as_ref().map(|value| value.scale);
    let market = match market_type {
        v1::MarketType::Spot => "spot",
        v1::MarketType::Futures => "futures",
        v1::MarketType::Unspecified => {
            return Err(CatalogIssue::invalid_identity(
                "unspecified Bybit market type".to_owned(),
            ))
        }
    };
    // The linear category's only admitted futures type; LinearFutures is
    // refused above.
    let futures_contract = match (market_type, instrument.contract_type.as_deref()) {
        (v1::MarketType::Futures, Some("LinearPerpetual")) => Some(v1::FuturesContract {
            kind: v1::FuturesContractKind::LinearPerpetual as i32,
            settlement_asset: required_text(instrument.settle_coin.clone(), "settleCoin")?,
        }),
        (v1::MarketType::Futures, other) => {
            return Err(CatalogIssue::invalid_identity(format!(
                "unknown Bybit linear contract type {}",
                other.unwrap_or("(absent)")
            )))
        }
        _ => None,
    };
    let record = v1::InstrumentCatalogRecord {
        spot_commission_assets: None,
        restrictions: None,
        futures_contract,

        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format!("instrument://bybit/{market}/{native_symbol}"),
            venue: v1::ExiVenue::Bybit as i32,
            market_type: market_type as i32,
            venue_symbol: native_symbol.clone(),
        }),
        status: Some(status as i32),
        base_asset: base_asset.clone(),
        quote_asset: quote_asset.clone(),
        filters: Some(filters),
        supported_families: supported_family_ids(v1::ExiVenue::Bybit, market_type),
        provenance: Some(v1::InstrumentMetadataProvenance {
            expiry_time: None,
            public_data_alias_native_symbol: None,
            settlement_asset: instrument.settle_coin,
            instrument_type: instrument.contract_type,

            source_endpoint: match market_type {
                v1::MarketType::Spot => BYBIT_SPOT_DISCOVERY_URL,
                v1::MarketType::Futures => BYBIT_FUTURES_DISCOVERY_URL,
                v1::MarketType::Unspecified => unreachable!(),
            }
            .to_owned(),
            native_symbol: native_symbol.clone(),
            alternate_symbol: None,
            websocket_symbol: Some(native_symbol),
            quantity_unit: v1::InstrumentQuantityUnit::BaseAsset as i32,
            contract_size: None,
            quantity_precision,
            native_base_asset: Some(base_asset),
            native_quote_asset: Some(quote_asset),
        }),
        admitted_depth_levels: admitted_depth_levels(v1::ExiVenue::Bybit, market_type),
    };
    record
        .validate_contract()
        .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?;
    Ok(record)
}

fn instrument_status(status: &str) -> Option<v1::InstrumentStatus> {
    match status {
        "Trading" => Some(v1::InstrumentStatus::Trading),
        "PreLaunch" => Some(v1::InstrumentStatus::PreTrading),
        "PendingOpen" => Some(v1::InstrumentStatus::PreTrading),
        "Settling" | "Delivering" => Some(v1::InstrumentStatus::Halted),
        "Closed" => Some(v1::InstrumentStatus::Delisted),
        _ => None,
    }
}

fn trading_filters(
    market_type: v1::MarketType,
    price: Option<PriceFilter>,
    lot: Option<LotSizeFilter>,
) -> Result<v1::InstrumentTradingFilters, CatalogIssue> {
    let price = price.ok_or_else(|| missing("priceFilter"))?;
    let lot = lot.ok_or_else(|| missing("lotSizeFilter"))?;
    let step = lot
        .quantity_step
        .as_deref()
        .or(lot.base_precision.as_deref());
    let step_size = required_decimal(step, "qtyStep/basePrecision")?;
    let (min_quantity, max_quantity, market_min_quantity, market_max_quantity) = match market_type {
        v1::MarketType::Spot => (
            None,
            optional_decimal(lot.max_limit_quantity.as_deref(), "maxLimitOrderQty")?,
            None,
            optional_decimal(lot.spot_max_market_quantity.as_deref(), "maxMarketOrderQty")?,
        ),
        v1::MarketType::Futures => {
            let min_quantity = optional_decimal(lot.min_quantity.as_deref(), "minOrderQty")?;
            (
                min_quantity.clone(),
                optional_decimal(lot.max_quantity.as_deref(), "maxOrderQty")?,
                min_quantity,
                optional_decimal(lot.futures_max_market_quantity.as_deref(), "maxMktOrderQty")?,
            )
        }
        v1::MarketType::Unspecified => {
            unreachable!("Bybit market type is validated before instrument decoding")
        }
    };
    Ok(v1::InstrumentTradingFilters {
        market_take_bound: None,
        price_tick_steps: Vec::new(),
        tick_size: Some(required_decimal(price.tick_size.as_deref(), "tickSize")?),
        step_size: Some(step_size.clone()),
        min_price: optional_decimal(price.min_price.as_deref(), "minPrice")?,
        max_price: optional_decimal(price.max_price.as_deref(), "maxPrice")?,
        min_quantity: min_quantity.clone(),
        max_quantity: max_quantity.clone(),
        // Every spot (minOrderAmt) and linear (minNotionalValue) instrument carries the
        // field, so an absence here is an unread endpoint, not a declared zero floor.
        min_notional: optional_decimal(lot.min_notional.as_deref(), "minNotionalValue")?,
        market_min_quantity,
        market_max_quantity,
        market_step_size: Some(step_size),
        percent_price_multiplier_down: None,
        percent_price_multiplier_up: None,
    })
}

fn required_text(value: Option<String>, name: &'static str) -> Result<String, CatalogIssue> {
    value
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| missing(name))
}

fn missing(name: &'static str) -> CatalogIssue {
    CatalogIssue::missing_metadata(format!("Bybit instruments-info omitted {name}"))
}

fn required_decimal(
    value: Option<&str>,
    name: &'static str,
) -> Result<v1::ExactDecimal, CatalogIssue> {
    parse_decimal(value.ok_or_else(|| missing(name))?, name)
}

fn optional_decimal(
    value: Option<&str>,
    name: &'static str,
) -> Result<Option<v1::ExactDecimal>, CatalogIssue> {
    value
        .filter(|value| !value.is_empty())
        .map(|value| parse_decimal(value, name))
        .transpose()
}

fn parse_decimal(value: &str, name: &'static str) -> Result<v1::ExactDecimal, CatalogIssue> {
    let token = format!("\"{value}\"");
    parse_venue_decimal(token.as_bytes())
        .map_err(|error| CatalogIssue::invalid_decimal(format!("invalid Bybit {name}: {error}")))
}

fn rejection(symbol: &str, issue: CatalogIssue) -> v1::CatalogInstrumentRejection {
    issue.rejection(
        CATALOG_REJECTION_ERROR_ID,
        "Bybit catalog instrument rejected",
        Some(symbol.to_owned()),
    )
}
