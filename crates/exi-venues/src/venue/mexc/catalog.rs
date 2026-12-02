use exi_contract::v1;
use exi_contract::{admitted_depth_levels, ValidateContract};
use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock, RwLock};

use crate::public_matrix::supported_family_ids;
use crate::venue::catalog::CatalogLookup;
use crate::venue::{
    divide_venue_decimals_exact, is_decimal_grid_aligned, multiply_venue_decimals,
    parse_venue_decimal, CatalogBuildError, CatalogIssue, CatalogNotRead, CatalogSnapshotBuilder,
    VenueDecimalError,
};

use super::ws::{MEXC_FUTURES_DISCOVERY_URL, MEXC_SPOT_DISCOVERY_URL};

const CATALOG_REJECTION_ERROR_ID: u32 = 7_613;

#[derive(Debug, Error)]
pub enum MexcCatalogError {
    #[error("invalid MEXC instrument catalog JSON")]
    Malformed,
    #[error("MEXC instrument catalog returned an upstream failure")]
    UpstreamFailure,
    #[error("MEXC instrument read names no such instrument")]
    UnknownInstrument,
    #[error("{0}")]
    CatalogNotRead(#[from] CatalogNotRead),
    #[error("MEXC instrument metadata is unusable: {0}")]
    UnusableInstrument(String),
    #[error(transparent)]
    Build(#[from] CatalogBuildError),
    #[error("MEXC futures catalog registry lock was poisoned")]
    LockPoisoned,
}

/// One futures contract's size, as the last futures catalog read stated it.
/// MEXC counts futures orders and fills in contracts; EXI's contract counts
/// base units.
#[derive(Debug, Clone)]
pub struct FuturesContract {
    contract_size: v1::ExactDecimal,
    volume_unit: v1::ExactDecimal,
}

impl FuturesContract {
    /// The base-asset quantity one contract holds.
    #[must_use]
    pub fn contract_size(&self) -> v1::ExactDecimal {
        self.contract_size.clone()
    }

    pub fn base_quantity(
        &self,
        contracts: &v1::ExactDecimal,
    ) -> Result<v1::ExactDecimal, VenueDecimalError> {
        multiply_venue_decimals(contracts, &self.contract_size)
    }

    /// The contract count of a base quantity, refused unless it is a whole
    /// number of the contract's volume unit.
    pub fn contracts(
        &self,
        base_quantity: &v1::ExactDecimal,
    ) -> Result<v1::ExactDecimal, VenueDecimalError> {
        let contracts = divide_venue_decimals_exact(base_quantity, &self.contract_size)?;
        if !is_decimal_grid_aligned(&contracts, &self.volume_unit)? {
            return Err(VenueDecimalError::ArithmeticOverflow);
        }
        Ok(contracts)
    }
}

static SPOT_ASSETS: OnceLock<RwLock<BTreeMap<String, (String, String)>>> = OnceLock::new();
pub(super) fn spot_assets(symbol: &str) -> Result<Option<(String, String)>, MexcCatalogError> {
    SPOT_ASSETS
        .get_or_init(|| RwLock::new(BTreeMap::new()))
        .read()
        .map_err(|_| MexcCatalogError::LockPoisoned)
        .map(|assets| assets.get(symbol).cloned())
}

/// The futures contracts by native symbol; `None` until the first futures
/// catalog read.
type FuturesContracts = Option<BTreeMap<String, Arc<FuturesContract>>>;

static FUTURES_CONTRACTS: OnceLock<RwLock<FuturesContracts>> = OnceLock::new();

fn futures_contracts() -> &'static RwLock<FuturesContracts> {
    FUTURES_CONTRACTS.get_or_init(|| RwLock::new(None))
}

/// The contract a native futures symbol names, from the last futures catalog
/// read; `None` until a catalog read has stated it.
pub fn futures_contract(
    native_symbol: &str,
) -> Result<Option<Arc<FuturesContract>>, MexcCatalogError> {
    futures_contracts()
        .read()
        .map_err(|_| MexcCatalogError::LockPoisoned)
        .map(|contracts| contracts.as_ref()?.get(native_symbol).cloned())
}

/// Whether a futures catalog has been read since EXI started. A reader that
/// asks before its lookups can trust a miss once this is true: the store is
/// never emptied.
pub fn futures_catalog_read() -> Result<bool, MexcCatalogError> {
    futures_contracts()
        .read()
        .map_err(|_| MexcCatalogError::LockPoisoned)
        .map(|contracts| contracts.is_some())
}

/// Classify a native futures symbol against the futures catalog in one read.
pub fn futures_contract_lookup(
    native_symbol: &str,
) -> Result<CatalogLookup<FuturesContract>, MexcCatalogError> {
    futures_contracts()
        .read()
        .map_err(|_| MexcCatalogError::LockPoisoned)
        .map(|contracts| match contracts.as_ref() {
            None => CatalogLookup::NotLoaded,
            Some(contracts) => contracts
                .get(native_symbol)
                .cloned()
                .map_or(CatalogLookup::Missing, CatalogLookup::Present),
        })
}

#[derive(Debug, Deserialize)]
struct SpotResponse {
    symbols: Vec<SpotInstrument>,
}

#[derive(Debug, Deserialize)]
struct SpotInstrument {
    symbol: String,
    status: String,
    #[serde(rename = "baseAsset")]
    base_asset: Option<String>,
    #[serde(rename = "quoteAsset")]
    quote_asset: Option<String>,
    #[serde(rename = "isSpotTradingAllowed")]
    spot_trading_allowed: Option<bool>,
    #[serde(rename = "quotePrecision")]
    quote_precision: Option<u32>,
    #[serde(rename = "quoteAssetPrecision")]
    quote_asset_precision: Option<u32>,
    #[serde(rename = "baseAssetPrecision")]
    base_asset_precision: Option<u32>,
    #[serde(rename = "baseSizePrecision")]
    base_size_precision: Option<Value>,
    #[serde(rename = "quoteAmountPrecision")]
    quote_amount_precision: Option<Value>,
    #[serde(default)]
    filters: Vec<SpotFilter>,
}

#[derive(Debug, Deserialize)]
struct SpotFilter {
    #[serde(rename = "filterType")]
    filter_type: String,
    #[serde(flatten)]
    values: serde_json::Map<String, Value>,
}

#[derive(Debug, Deserialize)]
struct FuturesResponse {
    success: Option<bool>,
    code: Option<i64>,
    data: Vec<FuturesInstrument>,
}

#[derive(Debug, Deserialize)]
struct FuturesInstrument {
    symbol: String,
    state: Option<i32>,
    #[serde(rename = "apiAllowed")]
    api_allowed: Option<bool>,
    #[serde(rename = "baseCoin")]
    base_coin: Option<String>,
    #[serde(rename = "quoteCoin")]
    quote_coin: Option<String>,
    #[serde(rename = "settleCoin")]
    settle_coin: Option<String>,
    #[serde(rename = "priceUnit")]
    price_unit: Option<Value>,
    #[serde(rename = "volUnit")]
    volume_unit: Option<Value>,
    #[serde(rename = "contractSize")]
    contract_size: Option<Value>,
    #[serde(rename = "minVol")]
    min_volume: Option<Value>,
    #[serde(rename = "maxVol")]
    max_volume: Option<Value>,
    #[serde(rename = "limitMaxVol")]
    limit_max_volume: Option<Value>,
    #[serde(rename = "maxNumOrders")]
    max_num_orders: Option<[u32; 2]>,
}

pub fn decode_catalog(
    market_type: v1::MarketType,
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, MexcCatalogError> {
    let scope = v1::CatalogScope {
        venue: v1::ExiVenue::Mexc as i32,
        market_type: market_type as i32,
    };
    let mut builder = CatalogSnapshotBuilder::new(scope, observed_at)?;
    match market_type {
        v1::MarketType::Spot => {
            let response: SpotResponse =
                serde_json::from_slice(body).map_err(|_| MexcCatalogError::Malformed)?;
            let mut assets = BTreeMap::new();
            for instrument in response.symbols {
                let symbol = instrument.symbol.clone();
                match spot_record(instrument) {
                    Ok(record) => {
                        assets.insert(
                            symbol,
                            (record.base_asset.clone(), record.quote_asset.clone()),
                        );
                        builder.accept(record)?;
                    }
                    Err(issue) => {
                        builder.reject(rejection(&symbol, Some(symbol.clone()), issue))?
                    }
                }
            }
            let snapshot = builder.build()?;
            SPOT_ASSETS
                .get_or_init(|| RwLock::new(BTreeMap::new()))
                .write()
                .map_err(|_| MexcCatalogError::LockPoisoned)?
                .extend(assets);
            Ok(snapshot)
        }
        v1::MarketType::Futures => {
            let response: FuturesResponse =
                serde_json::from_slice(body).map_err(|_| MexcCatalogError::Malformed)?;
            if response.success == Some(false) || response.code.is_some_and(|code| code != 0) {
                return Err(MexcCatalogError::UpstreamFailure);
            }
            let mut contracts = BTreeMap::new();
            for instrument in response.data {
                let symbol = instrument.symbol.clone();
                match futures_record(instrument) {
                    Ok((record, contract)) => {
                        builder.accept(record)?;
                        contracts.insert(symbol, Arc::new(contract));
                    }
                    Err(issue) => builder.reject(rejection(
                        &symbol,
                        normalize_futures_symbol(&symbol).ok(),
                        issue,
                    ))?,
                }
            }
            let snapshot = builder.build()?;
            // The map is merged, never replaced: a catalog read that states
            // fewer contracts than the last one would otherwise take the sizes
            // of the contracts it omits with it, and the private frames naming
            // them would be refused until some later read restored them.
            futures_contracts()
                .write()
                .map_err(|_| MexcCatalogError::LockPoisoned)?
                .get_or_insert_with(BTreeMap::new)
                .extend(contracts);
            Ok(snapshot)
        }
        v1::MarketType::Unspecified => Err(MexcCatalogError::Malformed),
    }
}

/// One instrument's filters from a public instrument read, decoded as the
/// catalog decodes them: sizes in base-asset units.
pub fn decode_instrument_filters(
    market_type: v1::MarketType,
    native_symbol: &str,
    body: &[u8],
) -> Result<(v1::InstrumentTradingFilters, Option<u32>), MexcCatalogError> {
    let mut live_order_cap = Some(super::declaration::SPOT_LIVE_ORDER_CAP);
    let record = match market_type {
        v1::MarketType::Spot => {
            let response: SpotResponse =
                serde_json::from_slice(body).map_err(|_| MexcCatalogError::Malformed)?;
            let instrument = response
                .symbols
                .into_iter()
                .find(|instrument| instrument.symbol == native_symbol)
                .ok_or(MexcCatalogError::UnknownInstrument)?;
            spot_record(instrument)
        }
        v1::MarketType::Futures => {
            let response: FuturesResponse =
                serde_json::from_slice(body).map_err(|_| MexcCatalogError::Malformed)?;
            if response.success == Some(false) || response.code.is_some_and(|code| code != 0) {
                return Err(MexcCatalogError::UpstreamFailure);
            }
            let instrument = response
                .data
                .into_iter()
                .find(|instrument| instrument.symbol == native_symbol)
                .ok_or(MexcCatalogError::UnknownInstrument)?;
            // [hedged mode, one-way mode]; use the bound valid for either.
            // https://www.mexc.com/api-docs/futures/market-endpoints/get-contract-info
            live_order_cap = instrument.max_num_orders.map(|caps| caps[0].min(caps[1]));
            futures_record(instrument).map(|(record, _)| record)
        }
        v1::MarketType::Unspecified => return Err(MexcCatalogError::Malformed),
    }
    .map_err(|issue| MexcCatalogError::UnusableInstrument(issue.detail))?;
    record
        .filters
        .map(|filters| (filters, live_order_cap))
        .ok_or(MexcCatalogError::UnknownInstrument)
}

fn spot_record(instrument: SpotInstrument) -> Result<v1::InstrumentCatalogRecord, CatalogIssue> {
    // An online symbol without the trading flag has no stated status.
    let status = match (instrument.status.as_str(), instrument.spot_trading_allowed) {
        ("1", Some(true)) => Some(v1::InstrumentStatus::Trading),
        ("1", Some(false)) => Some(v1::InstrumentStatus::Halted),
        ("1", None) => None,
        ("2", _) => Some(v1::InstrumentStatus::Halted),
        ("3", _) => Some(v1::InstrumentStatus::Delisted),
        _ => {
            return Err(CatalogIssue::invalid_identity(format!(
                "unknown MEXC spot status {}",
                instrument.status
            )))
        }
    };
    let base_asset = required_text(instrument.base_asset, "baseAsset")?;
    let quote_asset = required_text(instrument.quote_asset, "quoteAsset")?;
    let price_filter = filter(&instrument.filters, "PRICE_FILTER");
    let lot_filter = filter(&instrument.filters, "LOT_SIZE");
    let market_lot_filter = filter(&instrument.filters, "MARKET_LOT_SIZE");
    let notional_filter = filter(&instrument.filters, "MIN_NOTIONAL");
    let tick_size = match filter_decimal(price_filter, "tickSize")? {
        Some(value) => value,
        None => precision_unit(
            instrument
                .quote_asset_precision
                .or(instrument.quote_precision)
                .ok_or_else(|| missing("PRICE_FILTER.tickSize/quotePrecision"))?,
            "quotePrecision",
        )?,
    };
    let step_size = match filter_decimal(lot_filter, "stepSize")? {
        Some(value) => value,
        None => precision_unit(
            instrument
                .base_asset_precision
                .ok_or_else(|| missing("baseAssetPrecision"))?,
            "baseAssetPrecision",
        )?,
    };
    let min_quantity = filter_decimal(lot_filter, "minQty")?.or(instrument
        .base_size_precision
        .as_ref()
        .map(|value| exact_decimal(value, "baseSizePrecision"))
        .transpose()?);
    let max_quantity = filter_decimal(lot_filter, "maxQty")?;
    let quantity_precision = Some(step_size.scale);
    let filters = v1::InstrumentTradingFilters {
        market_take_bound: None,
        price_tick_steps: Vec::new(),
        tick_size: Some(tick_size),
        step_size: Some(step_size.clone()),
        min_price: filter_decimal(price_filter, "minPrice")?,
        max_price: filter_decimal(price_filter, "maxPrice")?,
        min_quantity: min_quantity.clone(),
        max_quantity: max_quantity.clone(),
        min_notional: filter_decimal(notional_filter, "minNotional")?.or(instrument
            .quote_amount_precision
            .as_ref()
            .map(|value| exact_decimal(value, "quoteAmountPrecision"))
            .transpose()?),
        market_min_quantity: filter_decimal(market_lot_filter, "minQty")?
            .or_else(|| min_quantity.clone()),
        market_max_quantity: filter_decimal(market_lot_filter, "maxQty")?
            .or_else(|| max_quantity.clone()),
        market_step_size: filter_decimal(market_lot_filter, "stepSize")?.or(Some(step_size)),
        percent_price_multiplier_down: None,
        percent_price_multiplier_up: None,
    };
    let native_symbol = instrument.symbol;
    let provenance = v1::InstrumentMetadataProvenance {
        expiry_time: None,
        public_data_alias_native_symbol: None,
        settlement_asset: None,
        instrument_type: None,

        source_endpoint: MEXC_SPOT_DISCOVERY_URL.to_owned(),
        native_symbol: native_symbol.clone(),
        alternate_symbol: None,
        websocket_symbol: Some(native_symbol.clone()),
        quantity_unit: v1::InstrumentQuantityUnit::BaseAsset as i32,
        contract_size: None,
        quantity_precision,
        native_base_asset: Some(base_asset.clone()),
        native_quote_asset: Some(quote_asset.clone()),
    };
    catalog_record(
        v1::MarketType::Spot,
        native_symbol,
        status,
        base_asset,
        quote_asset,
        filters,
        provenance,
        None,
    )
}

fn futures_record(
    instrument: FuturesInstrument,
) -> Result<(v1::InstrumentCatalogRecord, FuturesContract), CatalogIssue> {
    let canonical_symbol = normalize_futures_symbol(&instrument.symbol)?;
    // An enabled contract without the API flag has no stated status.
    let status = match (instrument.state, instrument.api_allowed) {
        (Some(0), Some(true)) => Some(v1::InstrumentStatus::Trading),
        (Some(0), Some(false)) | (Some(1 | 4), _) => Some(v1::InstrumentStatus::Halted),
        (Some(0), None) => None,
        (Some(2 | 3), _) => Some(v1::InstrumentStatus::Delisted),
        _ => {
            return Err(CatalogIssue::invalid_identity(
                "unknown MEXC futures contract state".to_owned(),
            ))
        }
    };
    let base_asset = required_text(instrument.base_coin, "baseCoin")?;
    let quote_asset = required_text(instrument.quote_coin, "quoteCoin")?;
    // MEXC documents its contract API as "USDT perpetual contract trading" and
    // settleCoin as the "liquidation currency".
    let settlement_asset = required_text(instrument.settle_coin, "settleCoin")?;
    if settlement_asset != quote_asset {
        return Err(CatalogIssue::unsupported_market(format!(
            "MEXC contract settles in {settlement_asset}, not its quote asset"
        )));
    }
    let futures_contract = v1::FuturesContract {
        kind: v1::FuturesContractKind::LinearPerpetual as i32,
        settlement_asset,
    };
    let tick_size = required_value(instrument.price_unit.as_ref(), "priceUnit")?;
    let native_symbol = instrument.symbol;
    let native_step_size = required_value(instrument.volume_unit.as_ref(), "volUnit")?;
    let contract_size = required_value(instrument.contract_size.as_ref(), "contractSize")?;
    let step_size = multiply_venue_decimals(&native_step_size, &contract_size)
        .map_err(|error| invalid_decimal("volUnit*contractSize", error.to_string()))?;
    let min_quantity = optional_value(instrument.min_volume.as_ref(), "minVol")?
        .map(|value| multiply_venue_decimals(&value, &contract_size))
        .transpose()
        .map_err(|error| invalid_decimal("minVol*contractSize", error.to_string()))?;
    let market_max_quantity = optional_value(instrument.max_volume.as_ref(), "maxVol")?
        .map(|value| multiply_venue_decimals(&value, &contract_size))
        .transpose()
        .map_err(|error| invalid_decimal("maxVol*contractSize", error.to_string()))?;
    let max_quantity = optional_value(instrument.limit_max_volume.as_ref(), "limitMaxVol")?
        .map(|value| multiply_venue_decimals(&value, &contract_size))
        .transpose()
        .map_err(|error| invalid_decimal("limitMaxVol*contractSize", error.to_string()))?;
    let contract = FuturesContract {
        contract_size: contract_size.clone(),
        volume_unit: native_step_size.clone(),
    };
    let provenance = v1::InstrumentMetadataProvenance {
        expiry_time: None,
        public_data_alias_native_symbol: None,
        settlement_asset: None,
        instrument_type: None,

        source_endpoint: MEXC_FUTURES_DISCOVERY_URL.to_owned(),
        native_symbol: native_symbol.clone(),
        alternate_symbol: (native_symbol != canonical_symbol).then_some(canonical_symbol.clone()),
        websocket_symbol: Some(native_symbol),
        quantity_unit: v1::InstrumentQuantityUnit::Contract as i32,
        contract_size: Some(contract_size),
        quantity_precision: Some(native_step_size.scale),
        native_base_asset: Some(base_asset.clone()),
        native_quote_asset: Some(quote_asset.clone()),
    };
    catalog_record(
        v1::MarketType::Futures,
        canonical_symbol,
        status,
        base_asset,
        quote_asset,
        v1::InstrumentTradingFilters {
            market_take_bound: None,
            price_tick_steps: Vec::new(),
            tick_size: Some(tick_size),
            step_size: Some(step_size.clone()),
            min_price: None,
            max_price: None,
            min_quantity: min_quantity.clone(),
            max_quantity,
            // MEXC contract/detail publishes no notional rule for futures.
            min_notional: None,
            market_min_quantity: min_quantity,
            market_max_quantity,
            market_step_size: Some(step_size),
            percent_price_multiplier_down: None,
            percent_price_multiplier_up: None,
        },
        provenance,
        Some(futures_contract),
    )
    .map(|record| (record, contract))
}

#[allow(clippy::too_many_arguments)]
fn catalog_record(
    market_type: v1::MarketType,
    symbol: String,
    status: Option<v1::InstrumentStatus>,
    base_asset: String,
    quote_asset: String,
    filters: v1::InstrumentTradingFilters,
    provenance: v1::InstrumentMetadataProvenance,
    futures_contract: Option<v1::FuturesContract>,
) -> Result<v1::InstrumentCatalogRecord, CatalogIssue> {
    let market = if market_type == v1::MarketType::Spot {
        "spot"
    } else {
        "futures"
    };
    let record = v1::InstrumentCatalogRecord {
        spot_commission_assets: None,
        restrictions: None,
        futures_contract,

        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format!("instrument://mexc/{market}/{symbol}"),
            venue: v1::ExiVenue::Mexc as i32,
            market_type: market_type as i32,
            venue_symbol: symbol.clone(),
        }),
        status: status.map(|status| status as i32),
        base_asset: base_asset.clone(),
        quote_asset: quote_asset.clone(),
        filters: Some(filters),
        supported_families: supported_family_ids(v1::ExiVenue::Mexc, market_type),
        provenance: Some(provenance),
        admitted_depth_levels: admitted_depth_levels(v1::ExiVenue::Mexc, market_type),
    };
    record
        .validate_contract()
        .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?;
    Ok(record)
}

fn filter<'a>(filters: &'a [SpotFilter], kind: &str) -> Option<&'a SpotFilter> {
    filters.iter().find(|filter| filter.filter_type == kind)
}

fn filter_decimal(
    filter: Option<&SpotFilter>,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, CatalogIssue> {
    filter
        .and_then(|filter| filter.values.get(field))
        .map(|value| exact_decimal(value, field))
        .transpose()
}

fn precision_unit(places: u32, field: &'static str) -> Result<v1::ExactDecimal, CatalogIssue> {
    if places > 18 {
        return Err(CatalogIssue::invalid_decimal(format!(
            "MEXC {field} precision exceeds 18 places"
        )));
    }
    let text = if places == 0 {
        "1".to_owned()
    } else {
        format!("0.{}1", "0".repeat(places.saturating_sub(1) as usize))
    };
    parse_text_decimal(&text, field)
}

fn required_value(
    value: Option<&Value>,
    field: &'static str,
) -> Result<v1::ExactDecimal, CatalogIssue> {
    exact_decimal(value.ok_or_else(|| missing(field))?, field)
}

fn optional_value(
    value: Option<&Value>,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, CatalogIssue> {
    value.map(|value| exact_decimal(value, field)).transpose()
}

fn exact_decimal(value: &Value, field: &'static str) -> Result<v1::ExactDecimal, CatalogIssue> {
    let token = value.to_string();
    parse_venue_decimal(token.as_bytes())
        .map_err(|error| CatalogIssue::invalid_decimal(format!("invalid MEXC {field}: {error}")))
}

fn parse_text_decimal(text: &str, field: &'static str) -> Result<v1::ExactDecimal, CatalogIssue> {
    let token = format!("\"{text}\"");
    parse_venue_decimal(token.as_bytes())
        .map_err(|error| CatalogIssue::invalid_decimal(format!("invalid MEXC {field}: {error}")))
}

fn required_text(value: Option<String>, field: &'static str) -> Result<String, CatalogIssue> {
    value
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| missing(field))
}

fn normalize_futures_symbol(symbol: &str) -> Result<String, CatalogIssue> {
    symbol
        .strip_suffix("_USDT")
        .filter(|base| !base.is_empty())
        .map(|base| format!("{base}USDT"))
        .ok_or_else(|| {
            CatalogIssue::invalid_identity(format!("invalid MEXC futures symbol {symbol}"))
        })
}

fn missing(field: &'static str) -> CatalogIssue {
    CatalogIssue::missing_metadata(format!("MEXC instrument catalog omitted {field}"))
}

fn invalid_decimal(field: &'static str, detail: String) -> CatalogIssue {
    CatalogIssue::invalid_decimal(format!("invalid MEXC {field}: {detail}"))
}

fn rejection(
    symbol: &str,
    venue_symbol: Option<String>,
    issue: CatalogIssue,
) -> v1::CatalogInstrumentRejection {
    let detail = format!("MEXC instrument {symbol}: {}", issue.detail);
    CatalogIssue { detail, ..issue }.rejection(
        CATALOG_REJECTION_ERROR_ID,
        "MEXC catalog instrument rejected",
        venue_symbol,
    )
}
