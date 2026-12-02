use crate::public_matrix::supported_family_ids;
use crate::venue::catalog::{CatalogLookup, MarketInstruments};
use crate::venue::{
    multiply_venue_decimals, parse_venue_decimal, CatalogBuildError, CatalogIssue,
    CatalogSnapshotBuilder, VenueDecimalError,
};
use exi_contract::v1;
use exi_contract::{admitted_depth_levels, format_instrument_id, ValidateContract};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock, RwLock};
use thiserror::Error;

const CATALOG_REJECTION_ERROR_ID: u32 = 7_650;
const SPOT_METADATA_ENDPOINT: &str = "https://api.kucoin.com/api/v2/symbols";
const FUTURES_METADATA_ENDPOINT: &str = "https://api-futures.kucoin.com/api/v1/contracts/active";

#[derive(Debug, Error)]
pub enum KucoinCatalogError {
    #[error("invalid KuCoin catalog JSON")]
    Malformed,
    #[error("KuCoin catalog returned an upstream failure")]
    UpstreamFailure,
    #[error("KuCoin catalog contains conflicting canonical instrument {0}")]
    ConflictingCanonicalInstrument(String),
    #[error("KuCoin catalog metadata lock was poisoned")]
    LockPoisoned,
    #[error(transparent)]
    Build(#[from] CatalogBuildError),
}

#[derive(Debug, Clone)]
pub struct KucoinInstrument {
    pub canonical_symbol: String,
    pub native_symbol: String,
    pub index_symbol: Option<String>,
    pub quote_asset: String,
    pub alternate_symbol: Option<String>,
    pub settlement_asset: String,
    pub contract_size: Option<v1::ExactDecimal>,
    pub price_tick: v1::ExactDecimal,
    pub quantity_step: v1::ExactDecimal,
    pub min_quantity: Option<v1::ExactDecimal>,
    pub max_quantity: Option<v1::ExactDecimal>,
    pub market_max_quantity: Option<v1::ExactDecimal>,
}

impl KucoinInstrument {
    pub fn base_quantity(
        &self,
        wire_quantity: &v1::ExactDecimal,
    ) -> Result<v1::ExactDecimal, VenueDecimalError> {
        match &self.contract_size {
            Some(contract_size) => multiply_venue_decimals(wire_quantity, contract_size),
            None => Ok(wire_quantity.clone()),
        }
    }
}

#[derive(Default)]
struct CatalogState {
    by_canonical: MarketInstruments<KucoinInstrument>,
    by_wire: MarketInstruments<KucoinInstrument>,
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
) -> Result<CatalogLookup<KucoinInstrument>, KucoinCatalogError> {
    catalog()
        .read()
        .map_err(|_| KucoinCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog.by_canonical.lookup(
                &catalog.loaded_markets,
                market_type as i32,
                canonical_symbol,
            )
        })
}

pub fn instrument_for_canonical(
    market_type: v1::MarketType,
    canonical_symbol: &str,
) -> Result<Option<Arc<KucoinInstrument>>, KucoinCatalogError> {
    catalog()
        .read()
        .map_err(|_| KucoinCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog
                .by_canonical
                .get(market_type as i32, canonical_symbol)
        })
}

pub fn instrument_for_wire(
    market_type: v1::MarketType,
    wire_symbol: &str,
) -> Result<Option<Arc<KucoinInstrument>>, KucoinCatalogError> {
    catalog()
        .read()
        .map_err(|_| KucoinCatalogError::LockPoisoned)
        .map(|catalog| catalog.by_wire.get(market_type as i32, wire_symbol))
}

/// Classify a wire symbol against one market's catalog in one read.
pub fn catalog_lookup_wire(
    market_type: v1::MarketType,
    wire_symbol: &str,
) -> Result<CatalogLookup<KucoinInstrument>, KucoinCatalogError> {
    catalog()
        .read()
        .map_err(|_| KucoinCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog
                .by_wire
                .lookup(&catalog.loaded_markets, market_type as i32, wire_symbol)
        })
}

/// One market's instruments, or `None` while its catalog has not been read.
pub fn loaded_instruments(
    market_type: v1::MarketType,
) -> Result<Option<Vec<KucoinInstrument>>, KucoinCatalogError> {
    let market = market_type as i32;
    catalog()
        .read()
        .map_err(|_| KucoinCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog.loaded_markets.contains(&market).then(|| {
                catalog
                    .by_canonical
                    .values(market)
                    .map(|instrument| (**instrument).clone())
                    .collect()
            })
        })
}

pub fn instruments(
    market_type: v1::MarketType,
) -> Result<Vec<KucoinInstrument>, KucoinCatalogError> {
    catalog()
        .read()
        .map_err(|_| KucoinCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog
                .by_canonical
                .values(market_type as i32)
                .map(|instrument| (**instrument).clone())
                .collect()
        })
}

#[derive(Debug, Deserialize)]
struct SpotResponse {
    code: String,
    data: Vec<SpotInstrument>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpotInstrument {
    symbol: Option<String>,
    name: Option<String>,
    base_currency: Option<String>,
    quote_currency: Option<String>,
    fee_currency: Option<String>,
    base_min_size: Option<Box<RawValue>>,
    base_max_size: Option<Box<RawValue>>,
    base_increment: Option<Box<RawValue>>,
    price_increment: Option<Box<RawValue>>,
    min_funds: Option<Box<RawValue>>,
    enable_trading: Option<bool>,
    callauction_is_enabled: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct FuturesResponse {
    code: String,
    data: Vec<FuturesInstrument>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FuturesInstrument {
    symbol: Option<String>,
    index_symbol: Option<String>,
    display_symbol: Option<String>,
    r#type: Option<String>,
    base_currency: Option<String>,
    quote_currency: Option<String>,
    settle_currency: Option<String>,
    expire_date: Option<i64>,
    max_order_qty: Option<Box<RawValue>>,
    market_max_order_qty: Option<Box<RawValue>>,
    max_price: Option<Box<RawValue>>,
    lot_size: Option<Box<RawValue>>,
    tick_size: Option<Box<RawValue>>,
    multiplier: Option<Box<RawValue>>,
    is_inverse: Option<bool>,
    status: Option<String>,
    market_stage: Option<String>,
}

pub fn decode_catalog(
    market_type: v1::MarketType,
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, KucoinCatalogError> {
    match market_type {
        v1::MarketType::Spot => decode_spot_catalog(body, observed_at),
        v1::MarketType::Futures => decode_futures_catalog(body, observed_at),
        v1::MarketType::Unspecified => Err(KucoinCatalogError::Malformed),
    }
}

fn decode_spot_catalog(
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, KucoinCatalogError> {
    let response: SpotResponse =
        serde_json::from_slice(body).map_err(|_| KucoinCatalogError::Malformed)?;
    if response.code != "200000" {
        return Err(KucoinCatalogError::UpstreamFailure);
    }
    let mut builder = builder(v1::MarketType::Spot, observed_at)?;
    let mut accepted = Vec::new();
    let mut canonical_seen = BTreeMap::new();
    for instrument in response.data {
        let symbol = instrument
            .symbol
            .as_deref()
            .zip(instrument.base_currency.as_deref())
            .zip(instrument.quote_currency.as_deref())
            .and_then(|((native, base), quote)| {
                let base = validated_native_asset(base.to_owned()).ok()?;
                let quote = validated_native_asset(quote.to_owned()).ok()?;
                canonical_spot_symbol(
                    native,
                    &base,
                    &quote,
                    &canonical_asset(&base),
                    &canonical_asset(&quote),
                )
                .ok()
            });
        match spot_catalog_record(instrument) {
            Ok((record, metadata)) => {
                require_unique_canonical(&mut canonical_seen, &metadata)?;
                builder.accept(record)?;
                accepted.push(metadata);
            }
            Err(issue) => builder.reject(rejection(symbol, issue))?,
        }
    }
    let snapshot = builder.build()?;
    install_scope(v1::MarketType::Spot, accepted)?;
    Ok(snapshot)
}

fn decode_futures_catalog(
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, KucoinCatalogError> {
    let response: FuturesResponse =
        serde_json::from_slice(body).map_err(|_| KucoinCatalogError::Malformed)?;
    if response.code != "200000" {
        return Err(KucoinCatalogError::UpstreamFailure);
    }
    let mut builder = builder(v1::MarketType::Futures, observed_at)?;
    let mut accepted = Vec::new();
    let mut canonical_seen = BTreeMap::new();
    for instrument in response.data {
        let symbol = instrument
            .symbol
            .as_deref()
            .zip(instrument.base_currency.as_deref())
            .zip(instrument.quote_currency.as_deref())
            .zip(instrument.r#type.as_deref())
            .and_then(|(((native, base), quote), kind)| {
                let base = validated_native_asset(base.to_owned()).ok()?;
                let quote = validated_native_asset(quote.to_owned()).ok()?;
                let perpetual = perpetual_contract(kind).ok()?;
                canonical_futures_symbol(
                    native,
                    &base,
                    &quote,
                    &canonical_asset(&base),
                    &canonical_asset(&quote),
                    perpetual,
                )
                .ok()
            });
        match futures_catalog_record(instrument) {
            Ok((record, metadata)) => {
                require_unique_canonical(&mut canonical_seen, &metadata)?;
                builder.accept(record)?;
                accepted.push(metadata);
            }
            Err(issue) => builder.reject(rejection(symbol, issue))?,
        }
    }
    let snapshot = builder.build()?;
    install_scope(v1::MarketType::Futures, accepted)?;
    Ok(snapshot)
}

fn builder(
    market_type: v1::MarketType,
    observed_at: v1::Timestamp,
) -> Result<CatalogSnapshotBuilder, KucoinCatalogError> {
    Ok(CatalogSnapshotBuilder::new(
        v1::CatalogScope {
            venue: v1::ExiVenue::Kucoin as i32,
            market_type: market_type as i32,
        },
        observed_at,
    )?)
}

fn spot_catalog_record(
    instrument: SpotInstrument,
) -> Result<(v1::InstrumentCatalogRecord, KucoinInstrument), CatalogIssue> {
    let native_symbol = required_text(instrument.symbol.as_deref(), "symbol")?;
    let alternate_symbol = required_text(instrument.name.as_deref(), "name")?;
    let native_base_asset = validated_native_asset(required_text(
        instrument.base_currency.as_deref(),
        "baseCurrency",
    )?)?;
    let native_quote_asset = validated_native_asset(required_text(
        instrument.quote_currency.as_deref(),
        "quoteCurrency",
    )?)?;
    let base_asset = canonical_asset(&native_base_asset);
    let quote_asset = canonical_asset(&native_quote_asset);
    let canonical_symbol = canonical_spot_symbol(
        &native_symbol,
        &native_base_asset,
        &native_quote_asset,
        &base_asset,
        &quote_asset,
    )?;
    let step_size = required_decimal(instrument.base_increment.as_deref(), "baseIncrement")?;
    let tick_size = required_decimal(instrument.price_increment.as_deref(), "priceIncrement")?;
    let minimum_quantity = required_decimal(instrument.base_min_size.as_deref(), "baseMinSize")?;
    let maximum_quantity = required_decimal(instrument.base_max_size.as_deref(), "baseMaxSize")?;
    let minimum_notional = required_decimal(instrument.min_funds.as_deref(), "minFunds")?;
    let enabled = instrument
        .enable_trading
        .ok_or_else(|| missing("enableTrading"))?;
    let call_auction = instrument
        .callauction_is_enabled
        .ok_or_else(|| missing("callauctionIsEnabled"))?;
    let status = if enabled {
        v1::InstrumentStatus::Trading
    } else if call_auction {
        v1::InstrumentStatus::PreTrading
    } else {
        v1::InstrumentStatus::Halted
    };
    let supported_families = supported_family_ids(v1::ExiVenue::Kucoin, v1::MarketType::Spot);
    let metadata = KucoinInstrument {
        canonical_symbol: canonical_symbol.clone(),
        native_symbol: native_symbol.clone(),
        index_symbol: None,
        quote_asset: quote_asset.clone(),
        alternate_symbol: (alternate_symbol != native_symbol).then_some(alternate_symbol.clone()),
        settlement_asset: quote_asset.clone(),
        contract_size: None,
        price_tick: tick_size.clone(),
        quantity_step: step_size.clone(),
        min_quantity: Some(minimum_quantity.clone()),
        max_quantity: Some(maximum_quantity.clone()),
        market_max_quantity: Some(maximum_quantity.clone()),
    };
    let mut record = record(
        v1::MarketType::Spot,
        canonical_symbol,
        base_asset.clone(),
        quote_asset.clone(),
        status,
        tick_size,
        step_size.clone(),
        None,
        Some(minimum_quantity.clone()),
        Some(maximum_quantity.clone()),
        Some(minimum_notional),
        Some(minimum_quantity),
        Some(maximum_quantity),
        Some(step_size.clone()),
        supported_families,
        v1::InstrumentMetadataProvenance {
            expiry_time: None,
            public_data_alias_native_symbol: None,
            settlement_asset: None,
            instrument_type: None,

            source_endpoint: SPOT_METADATA_ENDPOINT.to_owned(),
            native_symbol: native_symbol.clone(),
            alternate_symbol: (alternate_symbol != native_symbol).then_some(alternate_symbol),
            websocket_symbol: Some(native_symbol),
            quantity_unit: v1::InstrumentQuantityUnit::BaseAsset as i32,
            contract_size: None,
            quantity_precision: Some(step_size.scale),
            native_base_asset: Some(native_base_asset),
            native_quote_asset: Some(native_quote_asset),
        },
        None,
    )?;
    // https://www.kucoin.com/docs-new/rest/spot-trading/market-data/get-symbol
    // feeCurrency is instrument-specific, including the documented exceptions.
    if let Some(asset) = instrument.fee_currency {
        let asset = canonical_asset(&validated_native_asset(asset)?);
        record.spot_commission_assets = Some(v1::SpotCommissionAssets {
            buy_asset: asset.clone(),
            sell_asset: asset,
        });
    }
    Ok((record, metadata))
}

fn futures_catalog_record(
    instrument: FuturesInstrument,
) -> Result<(v1::InstrumentCatalogRecord, KucoinInstrument), CatalogIssue> {
    let native_symbol = required_text(instrument.symbol.as_deref(), "symbol")?;
    let alternate_symbol = required_text(instrument.display_symbol.as_deref(), "displaySymbol")?;
    // https://www.kucoin.com/docs-new/rest/futures-trading/market-data/get-all-symbols
    // states FFWCSX for perpetual and FFICSX for delivery contracts. expireDate
    // also appears on perpetuals scheduled for delisting, so it does not decide.
    let contract_type = required_text(instrument.r#type.as_deref(), "type")?;
    let perpetual = perpetual_contract(&contract_type)?;
    let native_base_asset = validated_native_asset(required_text(
        instrument.base_currency.as_deref(),
        "baseCurrency",
    )?)?;
    let native_quote_asset = validated_native_asset(required_text(
        instrument.quote_currency.as_deref(),
        "quoteCurrency",
    )?)?;
    let native_settlement_asset = validated_native_asset(required_text(
        instrument.settle_currency.as_deref(),
        "settleCurrency",
    )?)?;
    let base_asset = canonical_asset(&native_base_asset);
    let quote_asset = canonical_asset(&native_quote_asset);
    let settlement_asset = canonical_asset(&native_settlement_asset);
    let canonical_symbol = canonical_futures_symbol(
        &native_symbol,
        &native_base_asset,
        &native_quote_asset,
        &base_asset,
        &quote_asset,
        perpetual,
    )?;
    let native_step_size = required_decimal(instrument.lot_size.as_deref(), "lotSize")?;
    let tick_size = required_decimal(instrument.tick_size.as_deref(), "tickSize")?;
    let contract_size = required_decimal(instrument.multiplier.as_deref(), "multiplier")?;
    let native_maximum = required_decimal(instrument.max_order_qty.as_deref(), "maxOrderQty")?;
    let native_market_maximum = required_decimal(
        instrument.market_max_order_qty.as_deref(),
        "marketMaxOrderQty",
    )?;
    let maximum_price = required_decimal(instrument.max_price.as_deref(), "maxPrice")?;
    let inverse = instrument.is_inverse.ok_or_else(|| missing("isInverse"))?;
    if inverse {
        return Err(CatalogIssue::unsupported_market(
            "inverse KuCoin contracts require price-dependent base quantities".to_owned(),
        ));
    }
    let step_size = multiply_venue_decimals(&native_step_size, &contract_size)
        .map_err(|error| invalid_decimal("lotSize*multiplier", error))?;
    let maximum_quantity = multiply_venue_decimals(&native_maximum, &contract_size)
        .map_err(|error| invalid_decimal("maxOrderQty*multiplier", error))?;
    let market_maximum = multiply_venue_decimals(&native_market_maximum, &contract_size)
        .map_err(|error| invalid_decimal("marketMaxOrderQty*multiplier", error))?;
    let status = futures_status(
        required_text(instrument.status.as_deref(), "status")?.as_str(),
        required_text(instrument.market_stage.as_deref(), "marketStage")?.as_str(),
    )?;
    let mut supported_families =
        supported_family_ids(v1::ExiVenue::Kucoin, v1::MarketType::Futures);
    if !perpetual {
        supported_families.retain(|family| *family != v1::EventFamily::FundingRate as i32);
    }
    let metadata = KucoinInstrument {
        canonical_symbol: canonical_symbol.clone(),
        native_symbol: native_symbol.clone(),
        index_symbol: instrument.index_symbol.clone(),
        quote_asset: quote_asset.clone(),
        alternate_symbol: (alternate_symbol != native_symbol).then_some(alternate_symbol.clone()),
        settlement_asset: settlement_asset.clone(),
        contract_size: Some(contract_size.clone()),
        price_tick: tick_size.clone(),
        quantity_step: step_size.clone(),
        min_quantity: None,
        max_quantity: Some(maximum_quantity.clone()),
        market_max_quantity: Some(market_maximum.clone()),
    };
    // KuCoin contracts/active publishes no minimum quantity and no notional
    // rule.
    let record = record(
        v1::MarketType::Futures,
        canonical_symbol,
        base_asset.clone(),
        quote_asset.clone(),
        status,
        tick_size,
        step_size.clone(),
        Some(maximum_price),
        None,
        Some(maximum_quantity),
        None,
        None,
        Some(market_maximum),
        Some(step_size.clone()),
        supported_families,
        v1::InstrumentMetadataProvenance {
            // A delivery date, or a perpetual's scheduled delisting.
            expiry_time: instrument
                .expire_date
                .map(crate::venue::historical::source_timestamp_ms),
            public_data_alias_native_symbol: None,
            settlement_asset: None,
            instrument_type: None,

            source_endpoint: FUTURES_METADATA_ENDPOINT.to_owned(),
            native_symbol: native_symbol.clone(),
            alternate_symbol: (alternate_symbol != native_symbol).then_some(alternate_symbol),
            websocket_symbol: Some(native_symbol),
            quantity_unit: v1::InstrumentQuantityUnit::Contract as i32,
            contract_size: Some(contract_size),
            quantity_precision: Some(step_size.scale),
            native_base_asset: Some(native_base_asset),
            native_quote_asset: Some(native_quote_asset),
        },
        // Inverse contracts are refused above.
        Some(v1::FuturesContract {
            kind: if perpetual {
                v1::FuturesContractKind::LinearPerpetual
            } else {
                v1::FuturesContractKind::LinearDated
            } as i32,
            settlement_asset: settlement_asset.clone(),
        }),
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
    max_price: Option<v1::ExactDecimal>,
    min_quantity: Option<v1::ExactDecimal>,
    max_quantity: Option<v1::ExactDecimal>,
    min_notional: Option<v1::ExactDecimal>,
    market_min_quantity: Option<v1::ExactDecimal>,
    market_max_quantity: Option<v1::ExactDecimal>,
    market_step_size: Option<v1::ExactDecimal>,
    supported_families: Vec<i32>,
    provenance: v1::InstrumentMetadataProvenance,
    futures_contract: Option<v1::FuturesContract>,
) -> Result<v1::InstrumentCatalogRecord, CatalogIssue> {
    let record = v1::InstrumentCatalogRecord {
        spot_commission_assets: None,
        restrictions: None,
        futures_contract,

        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format_instrument_id(
                v1::ExiVenue::Kucoin,
                market_type,
                &canonical_symbol,
            ),
            venue: v1::ExiVenue::Kucoin as i32,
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
            step_size: Some(step_size),
            min_price: None,
            max_price,
            min_quantity,
            max_quantity,
            min_notional,
            market_min_quantity,
            market_max_quantity,
            market_step_size,
            percent_price_multiplier_down: None,
            percent_price_multiplier_up: None,
        }),
        supported_families,
        provenance: Some(provenance),
        admitted_depth_levels: admitted_depth_levels(v1::ExiVenue::Kucoin, market_type),
    };
    record
        .validate_contract()
        .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?;
    Ok(record)
}

fn require_unique_canonical(
    seen: &mut BTreeMap<String, String>,
    metadata: &KucoinInstrument,
) -> Result<(), KucoinCatalogError> {
    if let Some(previous) = seen.insert(
        metadata.canonical_symbol.clone(),
        metadata.native_symbol.clone(),
    ) {
        if previous != metadata.native_symbol {
            return Err(KucoinCatalogError::ConflictingCanonicalInstrument(
                metadata.canonical_symbol.clone(),
            ));
        }
    }
    Ok(())
}

fn install_scope(
    market_type: v1::MarketType,
    instruments: Vec<KucoinInstrument>,
) -> Result<(), KucoinCatalogError> {
    let mut state = catalog()
        .write()
        .map_err(|_| KucoinCatalogError::LockPoisoned)?;
    let market = market_type as i32;
    state.by_canonical.remove_market(market);
    state.by_wire.remove_market(market);
    state.loaded_markets.insert(market);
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
            Some(instrument.canonical_symbol.clone()),
        ]
        .into_iter()
        .flatten()
        {
            state
                .by_wire
                .insert(market, symbol, Arc::clone(&instrument));
        }
    }
    Ok(())
}

fn canonical_spot_symbol(
    native_symbol: &str,
    native_base_asset: &str,
    native_quote_asset: &str,
    canonical_base_asset: &str,
    canonical_quote_asset: &str,
) -> Result<String, CatalogIssue> {
    let mut parts = native_symbol.split('-');
    if parts.next() != Some(native_base_asset)
        || parts.next() != Some(native_quote_asset)
        || parts.next().is_some()
    {
        return Err(CatalogIssue::invalid_identity(format!(
            "KuCoin Spot symbol {native_symbol} contradicts its asset fields"
        )));
    }
    Ok(format!("{canonical_base_asset}{canonical_quote_asset}"))
}

fn perpetual_contract(kind: &str) -> Result<bool, CatalogIssue> {
    match kind {
        "FFWCSX" => Ok(true),
        "FFICSX" => Ok(false),
        other => Err(CatalogIssue::invalid_identity(format!(
            "unknown KuCoin contract type {other}"
        ))),
    }
}

fn canonical_futures_symbol(
    native_symbol: &str,
    native_base_asset: &str,
    native_quote_asset: &str,
    canonical_base_asset: &str,
    canonical_quote_asset: &str,
    perpetual: bool,
) -> Result<String, CatalogIssue> {
    let native = native_symbol.replace('-', "").to_ascii_uppercase();
    let canonical = if perpetual {
        let expected = format!("{native_base_asset}{native_quote_asset}M");
        if native != expected {
            return Err(CatalogIssue::invalid_identity(format!(
                "KuCoin perpetual symbol {native_symbol} contradicts its asset fields"
            )));
        }
        format!("{canonical_base_asset}{canonical_quote_asset}")
    } else if native_base_asset == canonical_base_asset {
        native
    } else {
        native.replacen(native_base_asset, canonical_base_asset, 1)
    };
    if canonical.is_empty()
        || !canonical
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return Err(CatalogIssue::invalid_identity(format!(
            "invalid KuCoin Futures symbol {native_symbol}"
        )));
    }
    Ok(canonical)
}

fn validated_native_asset(value: String) -> Result<String, CatalogIssue> {
    let value = value.to_ascii_uppercase();
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return Err(CatalogIssue::invalid_identity(
            "KuCoin asset is not uppercase alphanumeric".to_owned(),
        ));
    }
    Ok(value)
}

fn canonical_asset(value: &str) -> String {
    match value {
        "XBT" => "BTC".to_owned(),
        _ => value.to_owned(),
    }
}

fn futures_status(value: &str, market_stage: &str) -> Result<v1::InstrumentStatus, CatalogIssue> {
    match (value, market_stage) {
        ("Open", "NORMAL") => Ok(v1::InstrumentStatus::Trading),
        ("Open", _) => Ok(v1::InstrumentStatus::PreTrading),
        ("Closed" | "Settled", _) => Ok(v1::InstrumentStatus::Delisted),
        ("Halted", _) => Ok(v1::InstrumentStatus::Halted),
        _ => Err(CatalogIssue::unsupported_market(format!(
            "unsupported KuCoin Futures status {value}/{market_stage}"
        ))),
    }
}

fn required_decimal(
    value: Option<&RawValue>,
    field: &'static str,
) -> Result<v1::ExactDecimal, CatalogIssue> {
    parse_venue_decimal(value.ok_or_else(|| missing(field))?.get().as_bytes())
        .map_err(|error| invalid_decimal(field, error))
}

fn required_text(value: Option<&str>, field: &'static str) -> Result<String, CatalogIssue> {
    value
        .filter(|value| !value.trim().is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| missing(field))
}

fn missing(field: &'static str) -> CatalogIssue {
    CatalogIssue::missing_metadata(format!("KuCoin catalog omitted {field}"))
}

fn invalid_decimal(field: &'static str, error: VenueDecimalError) -> CatalogIssue {
    CatalogIssue::invalid_decimal(format!("invalid KuCoin {field}: {error}"))
}

fn rejection(venue_symbol: Option<String>, issue: CatalogIssue) -> v1::CatalogInstrumentRejection {
    issue.rejection(
        CATALOG_REJECTION_ERROR_ID,
        "KuCoin catalog instrument rejected",
        venue_symbol,
    )
}
