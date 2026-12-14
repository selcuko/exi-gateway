use exi_contract::v1;
use exi_contract::{admitted_depth_levels, format_instrument_id, ValidateContract};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock, RwLock, RwLockReadGuard};
use thiserror::Error;

use crate::public_matrix::supported_family_ids;
use crate::venue::catalog::{CatalogLookup, MarketInstruments};
use crate::venue::execution_seam::ExecutionConstraintValues;
use crate::venue::{
    multiply_venue_decimals, parse_venue_decimal, CatalogBuildError, CatalogIssue, CatalogNotRead,
    CatalogSnapshotBuilder, VenueDecimalError,
};

use super::asset::canonical_asset;

const CATALOG_REJECTION_ERROR_ID: u32 = 7_649;
const SPOT_METADATA_ENDPOINT: &str = "https://api.kraken.com/0/public/AssetPairs";
const FUTURES_METADATA_ENDPOINT: &str = "https://futures.kraken.com/derivatives/api/v3/instruments";

#[derive(Debug, Error)]
pub enum KrakenCatalogError {
    #[error("invalid Kraken catalog JSON")]
    Malformed,
    #[error("Kraken catalog returned an upstream failure")]
    UpstreamFailure,
    #[error("Kraken catalog contains conflicting canonical instrument {0}")]
    ConflictingCanonicalInstrument(String),
    #[error("Kraken catalog metadata lock was poisoned")]
    LockPoisoned,
    #[error("Kraken instrument read does not list {0}")]
    UnknownInstrument(String),
    #[error("{0}")]
    CatalogNotRead(#[from] CatalogNotRead),
    #[error("Kraken instrument rules are unusable: {0}")]
    UnusableInstrument(String),
    #[error(transparent)]
    Build(#[from] CatalogBuildError),
}

#[derive(Debug, Clone)]
pub struct KrakenInstrument {
    pub canonical_symbol: String,
    pub native_symbol: String,
    pub alternate_symbol: Option<String>,
    pub websocket_symbol: String,
    pub base_asset: String,
    pub quote_asset: String,
    pub instrument_type: String,
    pub contract_size: Option<v1::ExactDecimal>,
    pub price_tick: v1::ExactDecimal,
    pub quantity_step: v1::ExactDecimal,
    pub price_precision: u32,
    pub quantity_precision: u32,
    pub min_quantity: Option<v1::ExactDecimal>,
    pub max_quantity: Option<v1::ExactDecimal>,
    pub min_notional: Option<v1::ExactDecimal>,
    pub supported_families: Vec<i32>,
}

impl KrakenInstrument {
    /// The quote value of a futures contract count at a price: contracts times
    /// the contract size, times the price unless the contract is inverse (an
    /// inverse contract's size is already in the quote currency). Absent when
    /// the catalog states no contract size.
    pub fn futures_quote_value(
        &self,
        contracts: &v1::ExactDecimal,
        price: &v1::ExactDecimal,
    ) -> Result<Option<v1::ExactDecimal>, VenueDecimalError> {
        let Some(contract_size) = &self.contract_size else {
            return Ok(None);
        };
        let contract_value = multiply_venue_decimals(contracts, contract_size)?;
        if self.instrument_type == "futures_inverse" {
            Ok(Some(contract_value))
        } else {
            multiply_venue_decimals(&contract_value, price).map(Some)
        }
    }
}

#[derive(Default)]
struct CatalogState {
    by_canonical: MarketInstruments<KrakenInstrument>,
    by_wire: MarketInstruments<KrakenInstrument>,
    loaded_markets: BTreeSet<i32>,
}

static CATALOG: OnceLock<RwLock<CatalogState>> = OnceLock::new();

fn catalog() -> &'static RwLock<CatalogState> {
    CATALOG.get_or_init(|| RwLock::new(CatalogState::default()))
}

/// A read of the process-wide catalog. A decoder creates one for the frame it
/// is decoding and drops it before returning, so its borrows cannot outlive
/// that frame; a decoder reads an instrument without cloning it.
pub struct CatalogRead(RwLockReadGuard<'static, CatalogState>);

impl CatalogRead {
    pub fn instrument_for_wire(
        &self,
        market_type: v1::MarketType,
        wire_symbol: &str,
    ) -> Option<&KrakenInstrument> {
        self.0.by_wire.get_ref(market_type as i32, wire_symbol)
    }
}

pub fn read_catalog() -> Result<CatalogRead, KrakenCatalogError> {
    catalog()
        .read()
        .map(CatalogRead)
        .map_err(|_| KrakenCatalogError::LockPoisoned)
}

/// Classify a canonical symbol against one market's catalog in one read.
pub fn catalog_lookup(
    market_type: v1::MarketType,
    canonical_symbol: &str,
) -> Result<CatalogLookup<KrakenInstrument>, KrakenCatalogError> {
    catalog()
        .read()
        .map_err(|_| KrakenCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog.by_canonical.lookup(
                &catalog.loaded_markets,
                market_type as i32,
                canonical_symbol,
            )
        })
}

pub fn instrument_for_wire(
    market_type: v1::MarketType,
    wire_symbol: &str,
) -> Result<Option<Arc<KrakenInstrument>>, KrakenCatalogError> {
    catalog()
        .read()
        .map_err(|_| KrakenCatalogError::LockPoisoned)
        .map(|catalog| catalog.by_wire.get(market_type as i32, wire_symbol))
}

/// Classify a wire symbol against one market's catalog in one read.
pub fn catalog_lookup_wire(
    market_type: v1::MarketType,
    wire_symbol: &str,
) -> Result<CatalogLookup<KrakenInstrument>, KrakenCatalogError> {
    catalog()
        .read()
        .map_err(|_| KrakenCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog
                .by_wire
                .lookup(&catalog.loaded_markets, market_type as i32, wire_symbol)
        })
}

#[derive(Debug, Deserialize)]
struct SpotResponse {
    error: Vec<String>,
    result: BTreeMap<String, SpotInstrument>,
}

#[derive(Debug, Deserialize)]
struct SpotInstrument {
    altname: Option<String>,
    wsname: Option<String>,
    base: Option<String>,
    quote: Option<String>,
    pair_decimals: Option<i32>,
    lot_decimals: Option<i32>,
    lot_multiplier: Option<Box<RawValue>>,
    ordermin: Option<Box<RawValue>>,
    costmin: Option<Box<RawValue>>,
    tick_size: Option<Box<RawValue>>,
    status: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FuturesResponse {
    result: String,
    instruments: Vec<FuturesInstrument>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FuturesInstrument {
    symbol: Option<String>,
    r#type: Option<String>,
    base: Option<String>,
    quote: Option<String>,
    pair: Option<String>,
    tick_size: Option<Box<RawValue>>,
    contract_size: Option<Box<RawValue>>,
    contract_value_trade_precision: Option<Box<RawValue>>,
    funding_rate_coefficient: Option<Box<RawValue>>,
    last_trading_time: Option<String>,
    tradeable: Option<bool>,
    post_only: Option<bool>,
    suspended: Option<bool>,
    is_expired: Option<bool>,
}

pub fn decode_catalog(
    market_type: v1::MarketType,
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, KrakenCatalogError> {
    match market_type {
        v1::MarketType::Spot => decode_spot_catalog(body, observed_at),
        v1::MarketType::Futures => decode_futures_catalog(body, observed_at),
        v1::MarketType::Unspecified => Err(KrakenCatalogError::Malformed),
    }
}

fn decode_spot_catalog(
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, KrakenCatalogError> {
    let response: SpotResponse =
        serde_json::from_slice(body).map_err(|_| KrakenCatalogError::Malformed)?;
    if !response.error.is_empty() {
        return Err(KrakenCatalogError::UpstreamFailure);
    }
    let mut builder = builder(v1::MarketType::Spot, observed_at)?;
    let mut accepted = Vec::new();
    let mut canonical_seen = BTreeMap::new();
    for (native_symbol, instrument) in response.result {
        let venue_symbol = instrument
            .altname
            .as_deref()
            .zip(instrument.wsname.as_deref())
            .and_then(|(alternate, websocket)| canonical_spot_symbol(alternate, websocket).ok());
        match spot_catalog_record(&native_symbol, instrument) {
            Ok((record, metadata)) => {
                require_unique_canonical(&mut canonical_seen, &metadata)?;
                builder.accept(record)?;
                accepted.push(metadata);
            }
            Err(issue) => builder.reject(rejection(Some(&native_symbol), venue_symbol, issue))?,
        }
    }
    let snapshot = builder.build()?;
    install_scope(v1::MarketType::Spot, accepted)?;
    Ok(snapshot)
}

fn decode_futures_catalog(
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, KrakenCatalogError> {
    let response: FuturesResponse =
        serde_json::from_slice(body).map_err(|_| KrakenCatalogError::Malformed)?;
    if response.result != "success" {
        return Err(KrakenCatalogError::UpstreamFailure);
    }
    let mut builder = builder(v1::MarketType::Futures, observed_at)?;
    let mut accepted = Vec::new();
    let mut canonical_seen = BTreeMap::new();
    for instrument in response.instruments {
        let native_symbol = instrument.symbol.clone();
        let venue_symbol = native_symbol
            .as_deref()
            .and_then(|symbol| canonical_futures_symbol(symbol).ok());
        match futures_catalog_record(instrument) {
            Ok((record, metadata)) => {
                require_unique_canonical(&mut canonical_seen, &metadata)?;
                builder.accept(record)?;
                accepted.push(metadata);
            }
            Err(issue) => {
                builder.reject(rejection(native_symbol.as_deref(), venue_symbol, issue))?
            }
        }
    }
    let snapshot = builder.build()?;
    install_scope(v1::MarketType::Futures, accepted)?;
    Ok(snapshot)
}

/// One instrument's execution rules from a fresh public read. A rule Kraken
/// does not publish is absent.
pub fn decode_instrument_rules(
    market_type: v1::MarketType,
    native_symbol: &str,
    body: &[u8],
) -> Result<ExecutionConstraintValues, KrakenCatalogError> {
    let unknown = || KrakenCatalogError::UnknownInstrument(native_symbol.to_owned());
    let unusable = |issue: CatalogIssue| KrakenCatalogError::UnusableInstrument(issue.detail);
    match market_type {
        v1::MarketType::Spot => {
            let response: SpotResponse =
                serde_json::from_slice(body).map_err(|_| KrakenCatalogError::Malformed)?;
            if !response.error.is_empty() {
                return Err(KrakenCatalogError::UpstreamFailure);
            }
            let instrument = response
                .result
                .into_iter()
                .find_map(|(symbol, instrument)| (symbol == native_symbol).then_some(instrument))
                .ok_or_else(unknown)?;
            let (_, metadata) = spot_catalog_record(native_symbol, instrument).map_err(unusable)?;
            Ok(ExecutionConstraintValues {
                no_minimum_notional: false,
                price_tick_steps: Vec::new(),
                price_tick: metadata.price_tick,
                quantity_step: Some(metadata.quantity_step),
                minimum_quantity: metadata.min_quantity,
                minimum_notional: metadata.min_notional,
                maximum_quantity: None,
                venue_symbol_live_order_cap: Some(super::declaration::SPOT_SYMBOL_LIVE_ORDER_CAP),
            })
        }
        v1::MarketType::Futures => {
            let response: FuturesResponse =
                serde_json::from_slice(body).map_err(|_| KrakenCatalogError::Malformed)?;
            if response.result != "success" {
                return Err(KrakenCatalogError::UpstreamFailure);
            }
            let instrument = response
                .instruments
                .into_iter()
                .find(|instrument| instrument.symbol.as_deref() == Some(native_symbol))
                .ok_or_else(unknown)?;
            let (_, metadata) = futures_catalog_record(instrument).map_err(unusable)?;
            Ok(ExecutionConstraintValues {
                // https://docs.kraken.com/api-reference/instrument-details/get-instruments
                no_minimum_notional: true,
                price_tick_steps: Vec::new(),
                price_tick: metadata.price_tick,
                quantity_step: Some(metadata.quantity_step),
                // Kraken Futures publishes no order or cost minimum.
                minimum_quantity: None,
                minimum_notional: None,
                maximum_quantity: metadata.max_quantity,
                venue_symbol_live_order_cap: None,
            })
        }
        v1::MarketType::Unspecified => Err(KrakenCatalogError::Malformed),
    }
}

fn builder(
    market_type: v1::MarketType,
    observed_at: v1::Timestamp,
) -> Result<CatalogSnapshotBuilder, KrakenCatalogError> {
    Ok(CatalogSnapshotBuilder::new(
        v1::CatalogScope {
            venue: v1::ExiVenue::Kraken as i32,
            market_type: market_type as i32,
        },
        observed_at,
    )?)
}

fn spot_catalog_record(
    native_symbol: &str,
    instrument: SpotInstrument,
) -> Result<(v1::InstrumentCatalogRecord, KrakenInstrument), CatalogIssue> {
    let alternate_symbol = required_text(instrument.altname.as_deref(), "altname")?;
    let websocket_v1_symbol = required_text(instrument.wsname.as_deref(), "wsname")?;
    let native_base_asset = required_text(instrument.base.as_deref(), "base")?;
    let native_quote_asset = required_text(instrument.quote.as_deref(), "quote")?;
    let canonical_symbol = canonical_spot_symbol(&alternate_symbol, &websocket_v1_symbol)?;
    let (base_asset, quote_asset) = split_pair(&websocket_v1_symbol, '/')?;
    // `wsname` is Kraken's WebSocket v1 name (`XBT/USDT`). EXI speaks WebSocket
    // v2, which names each asset by its common code (`BTC/USDT`) and refuses the
    // v1 spelling (docs/venues/kraken.md).
    let websocket_symbol = format!("{base_asset}/{quote_asset}");
    let lot_decimals = instrument
        .lot_decimals
        .ok_or_else(|| missing("lot_decimals"))?;
    let pair_decimals = instrument
        .pair_decimals
        .ok_or_else(|| missing("pair_decimals"))?;
    let lot_multiplier = required_decimal(instrument.lot_multiplier.as_deref(), "lot_multiplier")?;
    let step_size = multiply_venue_decimals(
        &decimal_step(lot_decimals, "lot_decimals")?,
        &lot_multiplier,
    )
    .map_err(|error| invalid_decimal("lot_multiplier", error.to_string()))?;
    let tick_size = required_decimal(instrument.tick_size.as_deref(), "tick_size")?;
    let minimum_quantity = required_decimal(instrument.ordermin.as_deref(), "ordermin")?;
    let minimum_notional = required_decimal(instrument.costmin.as_deref(), "costmin")?;
    let status_text = required_text(instrument.status.as_deref(), "status")?;
    let status = spot_status(&status_text)?;
    let post_only = (status_text == "post_only").then_some(v1::InstrumentTradingRestrictions {
        post_only: Some(true),
        ..Default::default()
    });
    let supported_families = supported_family_ids(v1::ExiVenue::Kraken, v1::MarketType::Spot);
    let metadata = KrakenInstrument {
        canonical_symbol: canonical_symbol.clone(),
        native_symbol: native_symbol.to_owned(),
        alternate_symbol: Some(alternate_symbol.clone()),
        websocket_symbol: websocket_symbol.clone(),
        base_asset: base_asset.clone(),
        quote_asset: quote_asset.clone(),
        instrument_type: "spot".to_owned(),
        contract_size: None,
        price_tick: tick_size.clone(),
        quantity_step: step_size.clone(),
        price_precision: u32::try_from(pair_decimals)
            .map_err(|_| invalid_decimal("pair_decimals", "must be nonnegative".to_owned()))?,
        quantity_precision: u32::try_from(lot_decimals)
            .map_err(|_| invalid_decimal("lot_decimals", "must be nonnegative".to_owned()))?,
        min_quantity: Some(minimum_quantity.clone()),
        max_quantity: None,
        min_notional: Some(minimum_notional.clone()),
        supported_families: supported_families.clone(),
    };
    let record = record(
        v1::MarketType::Spot,
        canonical_symbol,
        base_asset,
        quote_asset,
        status,
        tick_size,
        step_size,
        Some(minimum_quantity),
        None,
        Some(minimum_notional),
        supported_families,
        post_only,
        v1::InstrumentMetadataProvenance {
            expiry_time: None,
            public_data_alias_native_symbol: None,
            settlement_asset: None,
            instrument_type: None,

            source_endpoint: SPOT_METADATA_ENDPOINT.to_owned(),
            native_symbol: native_symbol.to_owned(),
            alternate_symbol: Some(alternate_symbol),
            websocket_symbol: Some(websocket_symbol),
            quantity_unit: v1::InstrumentQuantityUnit::BaseAsset as i32,
            contract_size: None,
            quantity_precision: Some(lot_decimals),
            native_base_asset: Some(native_base_asset),
            native_quote_asset: Some(native_quote_asset),
        },
        None,
    )?;
    Ok((record, metadata))
}

fn futures_catalog_record(
    instrument: FuturesInstrument,
) -> Result<(v1::InstrumentCatalogRecord, KrakenInstrument), CatalogIssue> {
    let native_symbol = required_text(instrument.symbol.as_deref(), "symbol")?;
    let instrument_type = required_text(instrument.r#type.as_deref(), "type")?;
    if !matches!(
        instrument_type.as_str(),
        "flexible_futures" | "futures_inverse"
    ) {
        return Err(CatalogIssue::unsupported_market(format!(
            "unsupported Kraken Futures instrument type {instrument_type}"
        )));
    }
    let native_base_asset = required_text(instrument.base.as_deref(), "base")?;
    let native_quote_asset = required_text(instrument.quote.as_deref(), "quote")?;
    let base_asset = canonical_asset(&native_base_asset)
        .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?;
    let quote_asset = canonical_asset(&native_quote_asset)
        .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?;
    let canonical_symbol = canonical_futures_symbol(&native_symbol)?;
    let precision = required_i32(
        instrument.contract_value_trade_precision.as_deref(),
        "contractValueTradePrecision",
    )?;
    let step_size = decimal_step(precision, "contractValueTradePrecision")?;
    let tick_size = required_decimal(instrument.tick_size.as_deref(), "tickSize")?;
    let contract_size = required_decimal(instrument.contract_size.as_deref(), "contractSize")?;
    let expiry_time = instrument
        .last_trading_time
        .as_deref()
        .map(|value| {
            crate::venue::historical::rfc3339_epoch_ms(
                value,
                "invalid Kraken Futures lastTradingTime",
            )
            .map(crate::venue::historical::source_timestamp_ms)
            .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))
        })
        .transpose()?;
    let post_only = instrument.post_only.ok_or_else(|| missing("postOnly"))?;
    let status = futures_status(
        instrument.tradeable.ok_or_else(|| missing("tradeable"))?,
        instrument.suspended == Some(true),
        instrument.is_expired.ok_or_else(|| missing("isExpired"))?,
    );
    let alternate_symbol = instrument.pair.filter(|value| !value.trim().is_empty());
    let mut supported_families =
        supported_family_ids(v1::ExiVenue::Kraken, v1::MarketType::Futures);
    let perpetual = expiry_time.is_none() && instrument.funding_rate_coefficient.is_some();
    if !perpetual {
        supported_families.retain(|family| *family != v1::EventFamily::FundingRate as i32);
    }
    let inverse = instrument_type == "futures_inverse";
    let settlement_asset = if inverse {
        base_asset.clone()
    } else {
        quote_asset.clone()
    };
    // A contract with a last trading time is dated; flexible futures are
    // linear and futures_inverse contracts inverse.
    let futures_contract = v1::FuturesContract {
        kind: match (inverse, expiry_time.is_none()) {
            (false, true) => v1::FuturesContractKind::LinearPerpetual,
            (true, true) => v1::FuturesContractKind::InversePerpetual,
            (false, false) => v1::FuturesContractKind::LinearDated,
            (true, false) => v1::FuturesContractKind::InverseDated,
        } as i32,
        settlement_asset: settlement_asset.clone(),
    };
    let metadata = KrakenInstrument {
        canonical_symbol: canonical_symbol.clone(),
        native_symbol: native_symbol.clone(),
        alternate_symbol: alternate_symbol.clone(),
        websocket_symbol: native_symbol.clone(),
        base_asset: base_asset.clone(),
        quote_asset: quote_asset.clone(),
        instrument_type: instrument_type.clone(),
        contract_size: Some(contract_size.clone()),
        price_tick: tick_size.clone(),
        quantity_step: step_size.clone(),
        price_precision: u32::try_from(tick_size.scale.max(0))
            .map_err(|_| invalid_decimal("tickSize", "scale is invalid".to_owned()))?,
        quantity_precision: u32::try_from(precision.max(0))
            .map_err(|_| invalid_decimal("contractValueTradePrecision", "is invalid".to_owned()))?,
        min_quantity: None,
        max_quantity: None,
        // Kraken Futures instruments publish no cost minimum; AssetPairs costmin is spot-only.
        min_notional: None,
        supported_families: supported_families.clone(),
    };
    let record = record(
        v1::MarketType::Futures,
        canonical_symbol,
        base_asset,
        quote_asset,
        status,
        tick_size,
        step_size.clone(),
        None,
        None,
        None,
        supported_families,
        post_only.then_some(v1::InstrumentTradingRestrictions {
            post_only: Some(true),
            ..Default::default()
        }),
        v1::InstrumentMetadataProvenance {
            expiry_time,
            public_data_alias_native_symbol: None,
            settlement_asset: Some(settlement_asset),
            instrument_type: Some(instrument_type),

            source_endpoint: FUTURES_METADATA_ENDPOINT.to_owned(),
            native_symbol: native_symbol.clone(),
            alternate_symbol,
            websocket_symbol: Some(native_symbol),
            quantity_unit: v1::InstrumentQuantityUnit::Contract as i32,
            contract_size: Some(contract_size),
            quantity_precision: Some(precision),
            native_base_asset: Some(native_base_asset),
            native_quote_asset: Some(native_quote_asset),
        },
        Some(futures_contract),
    )?;
    Ok((record, metadata))
}

#[allow(clippy::too_many_arguments)]
fn record(
    market_type: v1::MarketType,
    canonical_symbol: String,
    base_asset: String,
    quote_asset: String,
    status: v1::InstrumentStatus,
    tick_size: v1::ExactDecimal,
    step_size: v1::ExactDecimal,
    min_quantity: Option<v1::ExactDecimal>,
    max_quantity: Option<v1::ExactDecimal>,
    min_notional: Option<v1::ExactDecimal>,
    supported_families: Vec<i32>,
    restrictions: Option<v1::InstrumentTradingRestrictions>,
    provenance: v1::InstrumentMetadataProvenance,
    futures_contract: Option<v1::FuturesContract>,
) -> Result<v1::InstrumentCatalogRecord, CatalogIssue> {
    let record = v1::InstrumentCatalogRecord {
        spot_commission_assets: None,
        restrictions,
        futures_contract,

        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format_instrument_id(
                v1::ExiVenue::Kraken,
                market_type,
                &canonical_symbol,
            ),
            venue: v1::ExiVenue::Kraken as i32,
            market_type: market_type as i32,
            venue_symbol: canonical_symbol,
        }),
        status: Some(status as i32),
        base_asset,
        quote_asset,
        filters: Some(v1::InstrumentTradingFilters {
            market_take_bound: None,
            price_tick_steps: Vec::new(),
            tick_size: Some(tick_size),
            step_size: Some(step_size.clone()),
            min_price: None,
            max_price: None,
            min_quantity: min_quantity.clone(),
            max_quantity,
            min_notional,
            market_min_quantity: min_quantity,
            market_max_quantity: None,
            market_step_size: Some(step_size),
            percent_price_multiplier_down: None,
            percent_price_multiplier_up: None,
        }),
        supported_families,
        provenance: Some(provenance),
        admitted_depth_levels: admitted_depth_levels(v1::ExiVenue::Kraken, market_type),
    };
    record
        .validate_contract()
        .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?;
    Ok(record)
}

fn require_unique_canonical(
    seen: &mut BTreeMap<String, String>,
    metadata: &KrakenInstrument,
) -> Result<(), KrakenCatalogError> {
    if let Some(previous) = seen.insert(
        metadata.canonical_symbol.clone(),
        metadata.native_symbol.clone(),
    ) {
        if previous != metadata.native_symbol {
            return Err(KrakenCatalogError::ConflictingCanonicalInstrument(
                metadata.canonical_symbol.clone(),
            ));
        }
    }
    Ok(())
}

fn install_scope(
    market_type: v1::MarketType,
    instruments: Vec<KrakenInstrument>,
) -> Result<(), KrakenCatalogError> {
    let mut state = catalog()
        .write()
        .map_err(|_| KrakenCatalogError::LockPoisoned)?;
    let market = market_type as i32;
    state.by_canonical.remove_market(market);
    state.by_wire.remove_market(market);
    let mut ambiguous_wire_symbols = std::collections::BTreeSet::new();
    for instrument in instruments {
        let instrument = Arc::new(instrument);
        state.by_canonical.insert(
            market,
            instrument.canonical_symbol.clone(),
            Arc::clone(&instrument),
        );
        for symbol in [
            Some(instrument.native_symbol.clone()),
            instrument.alternate_symbol.clone(),
            Some(instrument.websocket_symbol.clone()),
            Some(instrument.canonical_symbol.clone()),
        ]
        .into_iter()
        .flatten()
        {
            if ambiguous_wire_symbols.contains(&symbol) {
                continue;
            }
            if state
                .by_wire
                .get(market, &symbol)
                .is_some_and(|existing| existing.canonical_symbol != instrument.canonical_symbol)
            {
                state.by_wire.remove(market, &symbol);
                ambiguous_wire_symbols.insert(symbol);
                continue;
            }
            state
                .by_wire
                .insert(market, symbol, Arc::clone(&instrument));
        }
    }
    state.loaded_markets.insert(market);
    Ok(())
}

fn canonical_spot_symbol(
    alternate_symbol: &str,
    websocket_symbol: &str,
) -> Result<String, CatalogIssue> {
    let wire_pair = websocket_symbol.replace('/', "");
    if !alternate_symbol.eq_ignore_ascii_case(&wire_pair) {
        return Err(CatalogIssue::invalid_identity(
            "Kraken altname and WebSocket pair identify different symbols".to_owned(),
        ));
    }
    let (base, quote) = split_pair(websocket_symbol, '/')?;
    Ok(format!("{base}{quote}"))
}

fn canonical_futures_symbol(native_symbol: &str) -> Result<String, CatalogIssue> {
    if native_symbol.is_empty()
        || !native_symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(CatalogIssue::invalid_identity(
            "Kraken Futures symbol is not uppercase alphanumeric/underscore".to_owned(),
        ));
    }
    Ok(native_symbol.replace('_', ""))
}

fn split_pair(value: &str, delimiter: char) -> Result<(String, String), CatalogIssue> {
    let mut parts = value.split(delimiter);
    let base = parts.next().filter(|value| !value.is_empty());
    let quote = parts.next().filter(|value| !value.is_empty());
    match (base, quote, parts.next()) {
        (Some(base), Some(quote), None) => Ok((
            canonical_asset(base)
                .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?,
            canonical_asset(quote)
                .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?,
        )),
        _ => Err(CatalogIssue::invalid_identity(format!(
            "invalid Kraken pair {value}"
        ))),
    }
}

fn spot_status(value: &str) -> Result<v1::InstrumentStatus, CatalogIssue> {
    match value {
        "online" | "limit_only" | "reduce_only" | "post_only" => Ok(v1::InstrumentStatus::Trading),
        "cancel_only" | "maintenance" => Ok(v1::InstrumentStatus::Halted),
        _ => Err(CatalogIssue::invalid_identity(format!(
            "unknown Kraken Spot status {value}"
        ))),
    }
}

const fn futures_status(tradeable: bool, suspended: bool, expired: bool) -> v1::InstrumentStatus {
    if expired {
        v1::InstrumentStatus::Delisted
    } else if !tradeable || suspended {
        v1::InstrumentStatus::Halted
    } else {
        v1::InstrumentStatus::Trading
    }
}

fn decimal_step(precision: i32, field: &'static str) -> Result<v1::ExactDecimal, CatalogIssue> {
    if !(-18..=18).contains(&precision) {
        return Err(invalid_decimal(
            field,
            "precision exceeds the EXI exact-decimal bound".to_owned(),
        ));
    }
    let token = if precision > 0 {
        format!("0.{}1", "0".repeat((precision - 1) as usize))
    } else {
        format!("1{}", "0".repeat((-precision) as usize))
    };
    parse_venue_decimal(token.as_bytes()).map_err(|error| invalid_decimal(field, error.to_string()))
}

fn required_decimal(
    value: Option<&RawValue>,
    field: &'static str,
) -> Result<v1::ExactDecimal, CatalogIssue> {
    let value = value.ok_or_else(|| missing(field))?;
    parse_venue_decimal(value.get().as_bytes())
        .map_err(|error| invalid_decimal(field, error.to_string()))
}

fn required_i32(value: Option<&RawValue>, field: &'static str) -> Result<i32, CatalogIssue> {
    let token = value.ok_or_else(|| missing(field))?.get();
    if token.starts_with('"') || token.ends_with('"') {
        return Err(invalid_decimal(field, "expected an integer".to_owned()));
    }
    token
        .parse()
        .map_err(|_| invalid_decimal(field, "expected an integer".to_owned()))
}

fn required_text(value: Option<&str>, field: &'static str) -> Result<String, CatalogIssue> {
    value
        .filter(|value| !value.trim().is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| missing(field))
}

fn missing(field: &'static str) -> CatalogIssue {
    CatalogIssue::missing_metadata(format!("Kraken catalog omitted {field}"))
}

fn invalid_decimal(field: &'static str, detail: String) -> CatalogIssue {
    CatalogIssue::invalid_decimal(format!("invalid Kraken {field}: {detail}"))
}

fn rejection(
    native_symbol: Option<&str>,
    venue_symbol: Option<String>,
    issue: CatalogIssue,
) -> v1::CatalogInstrumentRejection {
    let detail = match native_symbol {
        Some(native_symbol) => format!("Kraken instrument {native_symbol}: {}", issue.detail),
        None => format!("Kraken instrument without symbol: {}", issue.detail),
    };
    CatalogIssue { detail, ..issue }.rejection(
        CATALOG_REJECTION_ERROR_ID,
        "Kraken catalog instrument rejected",
        venue_symbol,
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

    fn fixture(name: &str) -> Vec<u8> {
        std::fs::read(format!(
            "{}/../../corpora/kraken/deterministic/{name}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .expect("the synthetic Kraken fixture is readable")
    }

    fn decode_spot_status(status: &str) -> v1::InstrumentCatalogRecord {
        let mut body: serde_json::Value =
            serde_json::from_slice(&fixture("spot-asset-pairs.body")).expect("fixture is JSON");
        body["result"]["ETHUSDT"]["status"] = serde_json::Value::String(status.to_owned());
        let body = serde_json::to_vec(&body).expect("the derived catalog is JSON");
        decode_catalog(v1::MarketType::Spot, &body, observed_at())
            .expect("the derived Kraken Spot catalog decodes")
            .instruments
            .into_iter()
            .find(|record| {
                record
                    .instrument
                    .as_ref()
                    .is_some_and(|instrument| instrument.venue_symbol == "ETHUSDT")
            })
            .expect("the derived catalog lists ETHUSDT")
    }

    /// Kraken's `post_only` pair status leaves the pair trading and states the
    /// restriction, as its maker-only order rule does; `cancel_only` stays
    /// halted.
    #[test]
    fn spot_post_only_is_trading_with_the_restriction() {
        let post_only = decode_spot_status("post_only");
        assert_eq!(post_only.status, Some(v1::InstrumentStatus::Trading as i32));
        assert_eq!(
            post_only
                .restrictions
                .as_ref()
                .and_then(|restrictions| restrictions.post_only),
            Some(true)
        );
        assert_eq!(
            decode_spot_status("cancel_only").status,
            Some(v1::InstrumentStatus::Halted as i32)
        );
    }

    /// Kraken Futures says a post-only market is not a suspended one, so the
    /// instrument keeps trading and states the restriction.
    #[test]
    fn futures_post_only_is_trading_with_the_restriction() {
        let mut body: serde_json::Value =
            serde_json::from_slice(&fixture("futures-instruments.body")).expect("fixture is JSON");
        let row = body["instruments"]
            .as_array_mut()
            .expect("instruments are an array")
            .iter_mut()
            .find(|row| row["symbol"] == "PF_ETHUSD")
            .expect("the fixture lists PF_ETHUSD");
        row["postOnly"] = serde_json::Value::Bool(true);
        let body = serde_json::to_vec(&body).expect("the derived catalog is JSON");
        let record = decode_catalog(v1::MarketType::Futures, &body, observed_at())
            .expect("the derived Kraken Futures catalog decodes")
            .instruments
            .into_iter()
            .find(|record| {
                record
                    .instrument
                    .as_ref()
                    .is_some_and(|instrument| instrument.venue_symbol == "PFETHUSD")
            })
            .expect("the derived catalog lists PFETHUSD");
        assert_eq!(record.status, Some(v1::InstrumentStatus::Trading as i32));
        assert_eq!(
            record
                .restrictions
                .as_ref()
                .and_then(|restrictions| restrictions.post_only),
            Some(true)
        );
    }
}
