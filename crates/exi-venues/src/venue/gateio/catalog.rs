use crate::public_matrix::supported_family_ids;
use crate::venue::catalog::{CatalogLookup, MarketInstruments};
use crate::venue::{
    divide_venue_decimals_exact, multiply_venue_decimals, parse_venue_decimal, CatalogBuildError,
    CatalogIssue, CatalogSnapshotBuilder, VenueDecimalError,
};
use exi_contract::{admitted_depth_levels, format_instrument_id, v1, ValidateContract};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock, RwLock};
use thiserror::Error;

const CATALOG_REJECTION_ERROR_ID: u32 = 7_680;
const SPOT_METADATA_ENDPOINT: &str = "https://api.gateio.ws/api/v4/spot/currency_pairs";

#[derive(Debug, Error)]
pub enum GateCatalogError {
    #[error("invalid Gate catalog JSON")]
    Malformed,
    #[error("Gate catalog contains conflicting canonical instrument {0}")]
    ConflictingCanonicalInstrument(String),
    #[error("Gate catalog metadata lock was poisoned")]
    LockPoisoned,
    #[error(transparent)]
    Build(#[from] CatalogBuildError),
}

#[derive(Debug, Clone)]
pub struct GateInstrument {
    pub market: v1::MarketType,
    pub canonical_symbol: String,
    pub native_symbol: String,
    pub base_asset: String,
    pub quote_asset: String,
    pub price_tick: v1::ExactDecimal,
    pub quantity_step: Option<v1::ExactDecimal>,
    pub minimum_quantity: Option<v1::ExactDecimal>,
    pub maximum_quantity: Option<v1::ExactDecimal>,
    pub minimum_quote_amount: Option<v1::ExactDecimal>,
    pub maximum_quote_amount: Option<v1::ExactDecimal>,
    pub market_maximum_quantity: Option<v1::ExactDecimal>,
    pub market_maximum_quote_amount: Option<v1::ExactDecimal>,
    pub contract_multiplier: Option<v1::ExactDecimal>,
    pub maximum_open_orders: Option<u32>,
    pub delivery: bool,
    pub inverse: bool,
    pub settlement_asset: Option<String>,
}

impl GateInstrument {
    pub fn base_quantity(
        &self,
        native: &v1::ExactDecimal,
    ) -> Result<v1::ExactDecimal, VenueDecimalError> {
        match &self.contract_multiplier {
            Some(multiplier) => multiply_venue_decimals(native, multiplier),
            None => Ok(native.clone()),
        }
    }

    pub fn native_quantity(
        &self,
        base: &v1::ExactDecimal,
    ) -> Result<v1::ExactDecimal, VenueDecimalError> {
        match &self.contract_multiplier {
            Some(multiplier) => divide_venue_decimals_exact(base, multiplier),
            None => Ok(base.clone()),
        }
    }
}

#[derive(Default)]
struct CatalogState {
    by_canonical: MarketInstruments<GateInstrument>,
    by_native: MarketInstruments<GateInstrument>,
    loaded_markets: BTreeSet<i32>,
}

static CATALOG: OnceLock<RwLock<CatalogState>> = OnceLock::new();

fn catalog() -> &'static RwLock<CatalogState> {
    CATALOG.get_or_init(|| RwLock::new(CatalogState::default()))
}

/// Classify a canonical symbol against one market's catalog in one read.
pub fn catalog_lookup(
    market: v1::MarketType,
    canonical_symbol: &str,
) -> Result<CatalogLookup<GateInstrument>, GateCatalogError> {
    catalog()
        .read()
        .map_err(|_| GateCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog
                .by_canonical
                .lookup(&catalog.loaded_markets, market as i32, canonical_symbol)
        })
}

pub fn instrument_for_canonical(
    market: v1::MarketType,
    canonical_symbol: &str,
) -> Result<Option<Arc<GateInstrument>>, GateCatalogError> {
    catalog()
        .read()
        .map_err(|_| GateCatalogError::LockPoisoned)
        .map(|catalog| catalog.by_canonical.get(market as i32, canonical_symbol))
}

pub fn instrument_for_native(
    market: v1::MarketType,
    native_symbol: &str,
) -> Result<Option<Arc<GateInstrument>>, GateCatalogError> {
    catalog()
        .read()
        .map_err(|_| GateCatalogError::LockPoisoned)
        .map(|catalog| catalog.by_native.get(market as i32, native_symbol))
}

/// Classify a native symbol against one market's catalog in one read.
pub fn native_lookup(
    market: v1::MarketType,
    native_symbol: &str,
) -> Result<CatalogLookup<GateInstrument>, GateCatalogError> {
    catalog()
        .read()
        .map_err(|_| GateCatalogError::LockPoisoned)
        .map(|catalog| {
            catalog
                .by_native
                .lookup(&catalog.loaded_markets, market as i32, native_symbol)
        })
}

#[derive(Deserialize)]
struct SpotRow {
    id: Option<String>,
    base: Option<String>,
    quote: Option<String>,
    precision: Option<i32>,
    amount_precision: Option<i32>,
    trade_status: Option<String>,
    min_base_amount: Option<Box<RawValue>>,
    max_base_amount: Option<Box<RawValue>>,
    min_quote_amount: Option<Box<RawValue>>,
    max_quote_amount: Option<Box<RawValue>>,
    market_order_max_stock: Option<Box<RawValue>>,
    market_order_max_money: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
struct FuturesRow {
    name: Option<String>,
    r#type: Option<String>,
    status: Option<String>,
    quanto_multiplier: Option<Box<RawValue>>,
    order_price_round: Option<Box<RawValue>>,
    order_size_min: Option<Box<RawValue>>,
    order_size_max: Option<Box<RawValue>>,
    market_order_size_max: Option<Box<RawValue>>,
    enable_decimal: Option<bool>,
    orders_limit: Option<u32>,
    expire_time: Option<i64>,
    in_delisting: Option<bool>,
}

pub fn decode_catalog(
    market: v1::MarketType,
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, GateCatalogError> {
    decode_catalog_pages(market, &[body], observed_at)
}

pub const ADDITIONAL_CATALOG_PATHS: &[&str] = &[
    "/api/v4/delivery/usdt/contracts",
    "/api/v4/delivery/btc/contracts",
    "/api/v4/futures/btc/contracts",
    "/api/v4/futures/usd1/contracts",
];

pub fn decode_catalog_pages(
    market: v1::MarketType,
    bodies: &[&[u8]],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, GateCatalogError> {
    let mut builder = CatalogSnapshotBuilder::new(
        v1::CatalogScope {
            venue: v1::ExiVenue::Gateio as i32,
            market_type: market as i32,
        },
        observed_at,
    )?;
    let mut accepted = Vec::new();
    let mut canonical_seen = BTreeMap::new();
    for (index, body) in bodies.iter().enumerate() {
        let rows: Vec<Box<RawValue>> =
            serde_json::from_slice(body).map_err(|_| GateCatalogError::Malformed)?;
        let (delivery_settle, settlement) = match index {
            0 => (None, "USDT"),
            1 => (Some("USDT"), "USDT"),
            2 => (Some("BTC"), "BTC"),
            3 => (None, "BTC"),
            4 => (None, "USD1"),
            _ => return Err(GateCatalogError::Malformed),
        };
        for row in rows {
            let native_symbol = native_symbol(market, row.get());
            let decoded = match market {
                v1::MarketType::Spot => spot_catalog_record(row.get()),
                v1::MarketType::Futures => {
                    futures_catalog_record(row.get(), delivery_settle, settlement)
                }
                v1::MarketType::Unspecified => return Err(GateCatalogError::Malformed),
            };
            match decoded {
                Ok((record, metadata)) => {
                    require_unique_canonical(&mut canonical_seen, &metadata)?;
                    builder.accept(record)?;
                    accepted.push(metadata);
                }
                Err(issue) => builder.reject(rejection(native_symbol.as_deref(), issue))?,
            }
        }
    }
    let snapshot = builder.build()?;
    install_scope(market, accepted)?;
    Ok(snapshot)
}

fn spot_catalog_record(
    body: &str,
) -> Result<(v1::InstrumentCatalogRecord, GateInstrument), CatalogIssue> {
    let row: SpotRow = serde_json::from_str(body)
        .map_err(|_| CatalogIssue::missing_metadata("invalid Gate Spot row".to_owned()))?;
    let native_symbol = required_token(row.id.as_deref(), "id")?;
    let base_asset = required_asset(row.base.as_deref(), "base")?;
    let quote_asset = required_asset(row.quote.as_deref(), "quote")?;
    if native_symbol != format!("{base_asset}_{quote_asset}") {
        return Err(CatalogIssue::invalid_identity(
            "Gate Spot id contradicts base and quote".to_owned(),
        ));
    }
    let canonical_symbol = format!("{base_asset}{quote_asset}");
    let status = spot_status(required_text(row.trade_status.as_deref(), "trade_status")?.as_str())?;
    let price_tick = precision_increment(row.precision, "precision")?;
    let quantity_step = precision_increment(row.amount_precision, "amount_precision")?;
    let minimum_quantity = optional_amount(row.min_base_amount.as_deref(), "min_base_amount")?;
    let maximum_quantity = optional_amount(row.max_base_amount.as_deref(), "max_base_amount")?;
    let minimum_quote_amount =
        optional_amount(row.min_quote_amount.as_deref(), "min_quote_amount")?;
    let maximum_quote_amount =
        optional_amount(row.max_quote_amount.as_deref(), "max_quote_amount")?;
    let market_maximum_quantity = stated_unlimited_amount(
        row.market_order_max_stock.as_deref(),
        "market_order_max_stock",
    )?;
    let market_maximum_quote_amount = stated_unlimited_amount(
        row.market_order_max_money.as_deref(),
        "market_order_max_money",
    )?;
    let metadata = GateInstrument {
        market: v1::MarketType::Spot,
        canonical_symbol: canonical_symbol.clone(),
        native_symbol: native_symbol.clone(),
        base_asset: base_asset.clone(),
        quote_asset: quote_asset.clone(),
        price_tick: price_tick.clone(),
        quantity_step: Some(quantity_step.clone()),
        minimum_quantity: minimum_quantity.clone(),
        maximum_quantity: maximum_quantity.clone(),
        minimum_quote_amount: minimum_quote_amount.clone(),
        maximum_quote_amount,
        market_maximum_quantity: market_maximum_quantity.clone(),
        market_maximum_quote_amount,
        contract_multiplier: None,
        maximum_open_orders: None,
        delivery: false,
        inverse: false,
        settlement_asset: None,
    };
    let record = record(
        v1::MarketType::Spot,
        &metadata,
        status,
        v1::InstrumentTradingFilters {
            market_take_bound: None,
            tick_size: Some(price_tick),
            step_size: Some(quantity_step.clone()),
            min_price: None,
            max_price: None,
            min_quantity: minimum_quantity.clone(),
            max_quantity: maximum_quantity.clone(),
            min_notional: minimum_quote_amount,
            market_min_quantity: minimum_quantity,
            market_max_quantity: market_maximum_quantity,
            market_step_size: Some(quantity_step),
            percent_price_multiplier_down: None,
            percent_price_multiplier_up: None,
            price_tick_steps: Vec::new(),
        },
        v1::InstrumentMetadataProvenance {
            expiry_time: None,
            source_endpoint: SPOT_METADATA_ENDPOINT.to_owned(),
            native_symbol: native_symbol.clone(),
            alternate_symbol: None,
            websocket_symbol: Some(native_symbol.clone()),
            quantity_unit: v1::InstrumentQuantityUnit::BaseAsset as i32,
            contract_size: None,
            quantity_precision: metadata.quantity_step.as_ref().map(|step| step.scale),
            native_base_asset: Some(base_asset),
            native_quote_asset: Some(quote_asset),
            public_data_alias_native_symbol: None,
            settlement_asset: Some(metadata.quote_asset.clone()),
            instrument_type: Some("spot".to_owned()),
        },
    )?;
    Ok((record, metadata))
}

fn futures_catalog_record(
    body: &str,
    delivery_settle: Option<&str>,
    settlement: &str,
) -> Result<(v1::InstrumentCatalogRecord, GateInstrument), CatalogIssue> {
    let row: FuturesRow = serde_json::from_str(body)
        .map_err(|_| CatalogIssue::missing_metadata("invalid Gate Futures row".to_owned()))?;
    let native_symbol = required_token(row.name.as_deref(), "name")?;
    let delivery = delivery_settle.is_some();
    let underlying = if delivery {
        native_symbol
            .rsplit_once('_')
            .map(|(underlying, _)| underlying)
            .ok_or_else(|| {
                CatalogIssue::invalid_identity("delivery name has no expiry".to_owned())
            })?
    } else {
        native_symbol.as_str()
    };
    let (base, quote) = underlying
        .split_once('_')
        .ok_or_else(|| CatalogIssue::invalid_identity("contract has no pair".to_owned()))?;
    let inverse = row.r#type.as_deref() == Some("inverse");
    if !(row.r#type.as_deref() == Some("direct") && quote == settlement
        || inverse && quote == "USD" && settlement == "BTC")
    {
        return Err(CatalogIssue::unsupported_market(
            "contract is outside the admitted settlement products".to_owned(),
        ));
    }
    let base_asset = base.to_owned();
    let status = if delivery {
        if row.in_delisting.ok_or_else(|| {
            CatalogIssue::missing_metadata("delivery omitted in_delisting".to_owned())
        })? {
            v1::InstrumentStatus::Halted
        } else {
            v1::InstrumentStatus::Trading
        }
    } else {
        futures_status(required_text(row.status.as_deref(), "status")?.as_str())?
    };
    let enable_decimal = if delivery {
        false
    } else {
        row.enable_decimal.ok_or_else(|| {
            CatalogIssue::missing_metadata("Gate catalog omitted enable_decimal".to_owned())
        })?
    };
    let contract_multiplier = if inverse {
        None
    } else {
        Some(required_positive_amount(
            row.quanto_multiplier.as_deref(),
            "quanto_multiplier",
        )?)
    };
    let quantity_step = if !enable_decimal {
        contract_multiplier.clone()
    } else {
        None
    };
    let native_minimum = optional_amount(row.order_size_min.as_deref(), "order_size_min")?
        .filter(|v| !crate::venue::is_zero_decimal(v));
    let native_maximum = required_positive_amount(row.order_size_max.as_deref(), "order_size_max")?;
    let native_market_maximum = optional_amount(
        row.market_order_size_max.as_deref(),
        "market_order_size_max",
    )?
    .filter(|v| !crate::venue::is_zero_decimal(v))
    .unwrap_or_else(|| native_maximum.clone());
    let minimum_quantity = native_minimum
        .as_ref()
        .zip(contract_multiplier.as_ref())
        .map(|(v, m)| multiply(v, m, "minimum quantity"))
        .transpose()?;
    let maximum_quantity = contract_multiplier
        .as_ref()
        .map(|m| multiply(&native_maximum, m, "maximum quantity"))
        .transpose()?;
    let market_maximum_quantity = contract_multiplier
        .as_ref()
        .map(|m| multiply(&native_market_maximum, m, "market maximum quantity"))
        .transpose()?;
    let price_tick =
        required_positive_amount(row.order_price_round.as_deref(), "order_price_round")?;
    let metadata = GateInstrument {
        market: v1::MarketType::Futures,
        canonical_symbol: native_symbol.replace('_', ""),
        native_symbol: native_symbol.clone(),
        base_asset: base_asset.clone(),
        quote_asset: quote.to_owned(),
        price_tick: price_tick.clone(),
        quantity_step: quantity_step.clone(),
        minimum_quantity: minimum_quantity.clone(),
        maximum_quantity: maximum_quantity.clone(),
        minimum_quote_amount: None,
        maximum_quote_amount: None,
        market_maximum_quantity: market_maximum_quantity.clone(),
        market_maximum_quote_amount: None,
        contract_multiplier: contract_multiplier.clone(),
        maximum_open_orders: row.orders_limit,
        delivery,
        inverse,
        settlement_asset: Some(settlement.to_owned()),
    };
    let record = record(
        v1::MarketType::Futures,
        &metadata,
        status,
        v1::InstrumentTradingFilters {
            market_take_bound: None,
            tick_size: Some(price_tick),
            step_size: quantity_step.clone(),
            min_price: None,
            max_price: None,
            min_quantity: minimum_quantity,
            max_quantity: maximum_quantity,
            min_notional: None,
            market_min_quantity: None,
            market_max_quantity: market_maximum_quantity,
            market_step_size: quantity_step.clone(),
            percent_price_multiplier_down: None,
            percent_price_multiplier_up: None,
            price_tick_steps: Vec::new(),
        },
        v1::InstrumentMetadataProvenance {
            expiry_time: if delivery {
                Some(crate::venue::historical::source_timestamp_ms(
                    row.expire_time.ok_or_else(|| {
                        CatalogIssue::missing_metadata("delivery expiry is absent".to_owned())
                    })? * 1_000,
                ))
            } else {
                None
            },
            source_endpoint: if delivery {
                format!(
                    "https://api.gateio.ws/api/v4/delivery/{}/contracts",
                    delivery_settle
                        .expect("delivery settlement")
                        .to_ascii_lowercase()
                )
            } else {
                format!(
                    "https://api.gateio.ws/api/v4/futures/{}/contracts",
                    settlement.to_ascii_lowercase()
                )
            },
            native_symbol: native_symbol.clone(),
            alternate_symbol: None,
            websocket_symbol: Some(native_symbol.clone()),
            quantity_unit: v1::InstrumentQuantityUnit::Contract as i32,
            contract_size: contract_multiplier,
            quantity_precision: quantity_step.as_ref().map(|step| step.scale),
            native_base_asset: Some(base_asset),
            native_quote_asset: Some(quote.to_owned()),
            public_data_alias_native_symbol: None,
            settlement_asset: metadata.settlement_asset.clone(),
            instrument_type: row.r#type.clone(),
        },
    )?;
    Ok((record, metadata))
}

fn record(
    market: v1::MarketType,
    metadata: &GateInstrument,
    status: v1::InstrumentStatus,
    filters: v1::InstrumentTradingFilters,
    provenance: v1::InstrumentMetadataProvenance,
) -> Result<v1::InstrumentCatalogRecord, CatalogIssue> {
    // Gate's `direct` contracts are linear and `inverse` contracts inverse;
    // delivery contracts are dated.
    let futures_contract =
        metadata
            .settlement_asset
            .clone()
            .map(|settlement_asset| v1::FuturesContract {
                kind: match (metadata.inverse, metadata.delivery) {
                    (false, false) => v1::FuturesContractKind::LinearPerpetual,
                    (true, false) => v1::FuturesContractKind::InversePerpetual,
                    (false, true) => v1::FuturesContractKind::LinearDated,
                    (true, true) => v1::FuturesContractKind::InverseDated,
                } as i32,
                settlement_asset,
            });
    let record = v1::InstrumentCatalogRecord {
        spot_commission_assets: None,
        futures_contract,
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format_instrument_id(
                v1::ExiVenue::Gateio,
                market,
                &metadata.canonical_symbol,
            ),
            venue: v1::ExiVenue::Gateio as i32,
            market_type: market as i32,
            venue_symbol: metadata.canonical_symbol.clone(),
        }),
        status: Some(status as i32),
        base_asset: metadata.base_asset.clone(),
        quote_asset: metadata.quote_asset.clone(),
        filters: Some(filters),
        supported_families: if metadata.delivery
            || metadata
                .settlement_asset
                .as_deref()
                .is_some_and(|s| s != "USDT")
        {
            let mut families = vec![
                v1::EventFamily::MarkPrice as i32,
                v1::EventFamily::IndexPrice as i32,
            ];
            if !metadata.inverse {
                families.extend([v1::EventFamily::Trade as i32, v1::EventFamily::Kline as i32]);
            }
            families
        } else {
            supported_family_ids(v1::ExiVenue::Gateio, market)
        },
        provenance: Some(provenance),
        admitted_depth_levels: if metadata.delivery
            || metadata
                .settlement_asset
                .as_deref()
                .is_some_and(|s| s != "USDT")
        {
            Vec::new()
        } else {
            admitted_depth_levels(v1::ExiVenue::Gateio, market)
        },
        restrictions: None,
    };
    record
        .validate_contract()
        .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?;
    Ok(record)
}

fn install_scope(
    market: v1::MarketType,
    instruments: Vec<GateInstrument>,
) -> Result<(), GateCatalogError> {
    let mut state = catalog()
        .write()
        .map_err(|_| GateCatalogError::LockPoisoned)?;
    let market = market as i32;
    state.by_canonical.remove_market(market);
    state.by_native.remove_market(market);
    state.loaded_markets.insert(market);
    for instrument in instruments {
        let instrument = Arc::new(instrument);
        state.by_canonical.insert(
            market,
            instrument.canonical_symbol.clone(),
            Arc::clone(&instrument),
        );
        state
            .by_native
            .insert(market, instrument.native_symbol.clone(), instrument);
    }
    Ok(())
}

fn require_unique_canonical(
    seen: &mut BTreeMap<String, String>,
    metadata: &GateInstrument,
) -> Result<(), GateCatalogError> {
    if let Some(previous) = seen.insert(
        metadata.canonical_symbol.clone(),
        metadata.native_symbol.clone(),
    ) {
        if previous != metadata.native_symbol {
            return Err(GateCatalogError::ConflictingCanonicalInstrument(
                metadata.canonical_symbol.clone(),
            ));
        }
    }
    Ok(())
}

fn native_symbol(market: v1::MarketType, body: &str) -> Option<String> {
    let row = serde_json::from_str::<serde_json::Value>(body).ok()?;
    row.get(if market == v1::MarketType::Spot {
        "id"
    } else {
        "name"
    })
    .and_then(serde_json::Value::as_str)
    .map(ToOwned::to_owned)
}

fn required_text(value: Option<&str>, field: &'static str) -> Result<String, CatalogIssue> {
    value
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| CatalogIssue::missing_metadata(format!("Gate catalog omitted {field}")))
}

fn required_token(value: Option<&str>, field: &'static str) -> Result<String, CatalogIssue> {
    let value = required_text(value, field)?;
    if !value.bytes().all(|byte| {
        byte.is_ascii_uppercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-' | b'.')
    }) {
        return Err(CatalogIssue::invalid_identity(format!(
            "invalid Gate {field}"
        )));
    }
    Ok(value)
}

fn required_asset(value: Option<&str>, field: &'static str) -> Result<String, CatalogIssue> {
    let value = required_text(value, field)?;
    if !valid_asset(&value) {
        return Err(CatalogIssue::invalid_identity(format!(
            "invalid Gate {field} asset"
        )));
    }
    Ok(value)
}

fn valid_asset(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

fn precision_increment(
    value: Option<i32>,
    field: &'static str,
) -> Result<v1::ExactDecimal, CatalogIssue> {
    let scale = value
        .filter(|value| *value >= 0)
        .ok_or_else(|| CatalogIssue::missing_metadata(format!("Gate catalog omitted {field}")))?;
    let increment = exi_contract::encode_exact_decimal(exi_syntax::decimal::DecimalToken {
        unscaled: 1,
        scale,
    })
    .map_err(|error| CatalogIssue::invalid_decimal(format!("invalid Gate {field}: {error}")))?;
    increment
        .validate_contract()
        .map_err(|error| CatalogIssue::invalid_decimal(format!("invalid Gate {field}: {error}")))?;
    Ok(increment)
}

fn optional_amount(
    raw: Option<&RawValue>,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, CatalogIssue> {
    let value = raw
        .map(|raw| {
            parse_venue_decimal(raw.get().as_bytes()).map_err(|error| {
                CatalogIssue::invalid_decimal(format!("invalid Gate {field}: {error}"))
            })
        })
        .transpose()?;
    if value.as_ref().is_some_and(|value| {
        value
            .unscaled
            .first()
            .is_some_and(|first| first & 0x80 != 0)
    }) {
        return Err(CatalogIssue::invalid_decimal(format!(
            "Gate {field} is negative"
        )));
    }
    Ok(value)
}

fn stated_unlimited_amount(
    raw: Option<&RawValue>,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, CatalogIssue> {
    Ok(optional_amount(raw, field)?.filter(|value| !crate::venue::is_zero_decimal(value)))
}

fn required_positive_amount(
    raw: Option<&RawValue>,
    field: &'static str,
) -> Result<v1::ExactDecimal, CatalogIssue> {
    let value = optional_amount(raw, field)?
        .ok_or_else(|| CatalogIssue::missing_metadata(format!("Gate catalog omitted {field}")))?;
    if crate::venue::is_zero_decimal(&value) {
        return Err(CatalogIssue::invalid_decimal(format!(
            "Gate {field} is zero"
        )));
    }
    Ok(value)
}

fn multiply(
    left: &v1::ExactDecimal,
    right: &v1::ExactDecimal,
    field: &'static str,
) -> Result<v1::ExactDecimal, CatalogIssue> {
    multiply_venue_decimals(left, right)
        .map_err(|error| CatalogIssue::invalid_decimal(format!("invalid Gate {field}: {error}")))
}

fn spot_status(value: &str) -> Result<v1::InstrumentStatus, CatalogIssue> {
    match value {
        "tradable" => Ok(v1::InstrumentStatus::Trading),
        "buyable" | "sellable" | "untradable" => Ok(v1::InstrumentStatus::Halted),
        _ => Err(CatalogIssue::unsupported_market(format!(
            "unsupported Gate Spot status {value}"
        ))),
    }
}

fn futures_status(value: &str) -> Result<v1::InstrumentStatus, CatalogIssue> {
    match value {
        "trading" => Ok(v1::InstrumentStatus::Trading),
        "prelaunch" => Ok(v1::InstrumentStatus::PreTrading),
        "delisting" | "circuit_breaker" => Ok(v1::InstrumentStatus::Halted),
        "delisted" => Ok(v1::InstrumentStatus::Delisted),
        _ => Err(CatalogIssue::unsupported_market(format!(
            "unsupported Gate Futures status {value}"
        ))),
    }
}

fn rejection(native_symbol: Option<&str>, issue: CatalogIssue) -> v1::CatalogInstrumentRejection {
    issue.rejection(
        CATALOG_REJECTION_ERROR_ID,
        "Gate catalog instrument rejected",
        native_symbol.map(|symbol| symbol.replace('_', "")),
    )
}
