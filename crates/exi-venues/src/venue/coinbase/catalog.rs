use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock, RwLock};

use exi_contract::{format_instrument_id, public_matrix, v1};

use crate::venue::catalog::{CatalogLookup, MarketInstruments};
use crate::venue::{CatalogIssue, CatalogNotRead, CatalogSnapshotBuilder, RawObject};

use super::protocol::{self, ProtocolError};

pub const SPOT_CATALOG_PATH: &str = "/api/v3/brokerage/market/products";
pub const GLOBAL_CATALOG_PATH: &str = "/api/v2/public/get_instruments";

pub fn next_catalog_cursor(
    market: v1::MarketType,
    body: &[u8],
) -> Result<Option<String>, ProtocolError> {
    if market != v1::MarketType::Spot {
        return Ok(None);
    }
    let envelope: RawObject = protocol::decode(body)?;
    let pagination: RawObject = protocol::read(&envelope, "pagination")?;
    if !protocol::read::<bool>(&pagination, "has_next")? {
        return Ok(None);
    }
    let cursor: String = protocol::read(&pagination, "next_cursor")?;
    if cursor.is_empty() {
        return Err(ProtocolError::Malformed("catalog continuation is empty"));
    }
    Ok(Some(cursor))
}

#[derive(Debug, Clone)]
pub struct Instrument {
    pub market: v1::MarketType,
    pub canonical: String,
    pub native: String,
    pub base: String,
    pub quote: String,
    pub settlement: Option<String>,
    pub alias: Option<String>,
    pub tick: v1::ExactDecimal,
    pub tick_steps: Vec<v1::PriceTickStep>,
    pub step: Option<v1::ExactDecimal>,
    pub minimum_size: Option<v1::ExactDecimal>,
    pub maximum_size: Option<v1::ExactDecimal>,
    pub minimum_notional: Option<v1::ExactDecimal>,
    pub contract_size: Option<v1::ExactDecimal>,
    pub max_leverage: Option<v1::ExactDecimal>,
    pub price_index: Option<String>,
    pub trading_disabled: Option<bool>,
    pub is_disabled: Option<bool>,
    pub cancel_only: Option<bool>,
    pub limit_only: Option<bool>,
    pub post_only: Option<bool>,
    pub view_only: Option<bool>,
}

impl Instrument {
    pub fn identity(&self) -> v1::InstrumentIdentity {
        v1::InstrumentIdentity {
            instrument_id: format_instrument_id(
                v1::ExiVenue::Coinbase,
                self.market,
                &self.canonical,
            ),
            venue: v1::ExiVenue::Coinbase as i32,
            market_type: self.market as i32,
            venue_symbol: self.canonical.clone(),
        }
    }
}

#[derive(Default)]
struct Catalog {
    canonical: MarketInstruments<Instrument>,
    native: MarketInstruments<Instrument>,
    loaded_markets: BTreeSet<i32>,
    spot_without_trading: bool,
}

static CATALOG: OnceLock<RwLock<Catalog>> = OnceLock::new();

fn catalog() -> &'static RwLock<Catalog> {
    CATALOG.get_or_init(|| RwLock::new(Catalog::default()))
}

/// Classify a canonical symbol against one market's catalog in one read.
pub fn lookup_canonical(
    market: v1::MarketType,
    symbol: &str,
) -> Result<CatalogLookup<Instrument>, ProtocolError> {
    lookup_with_state(market, symbol).map(|(result, _)| result)
}

/// Read the lookup and the spot recheck condition from the same listing.
pub(super) fn lookup_with_state(
    market: v1::MarketType,
    symbol: &str,
) -> Result<(CatalogLookup<Instrument>, bool), ProtocolError> {
    let catalog = catalog().read().map_err(|_| ProtocolError::Lock)?;
    Ok((
        catalog
            .canonical
            .lookup(&catalog.loaded_markets, market as i32, symbol),
        market == v1::MarketType::Spot && catalog.spot_without_trading,
    ))
}

pub(super) fn has_trading_instrument(snapshot: &v1::CatalogSnapshot) -> bool {
    snapshot
        .instruments
        .iter()
        .any(|row| row.status == Some(v1::InstrumentStatus::Trading as i32))
}

/// The instrument a canonical symbol names. A catalog not read yet is its own
/// error, apart from a read catalog that lacks the symbol.
pub fn by_canonical(
    market: v1::MarketType,
    symbol: &str,
) -> Result<Arc<Instrument>, ProtocolError> {
    lookup_canonical(market, symbol)?.resolve(
        || CatalogNotRead.into(),
        || ProtocolError::UnknownInstrument(symbol.to_owned()),
    )
}

/// The instrument a native product names, with the same two misses.
pub fn by_native(market: v1::MarketType, symbol: &str) -> Result<Arc<Instrument>, ProtocolError> {
    let catalog = catalog().read().map_err(|_| ProtocolError::Lock)?;
    catalog
        .native
        .lookup(&catalog.loaded_markets, market as i32, symbol)
        .resolve(
            || CatalogNotRead.into(),
            || ProtocolError::UnknownInstrument(symbol.to_owned()),
        )
}

pub fn instruments(market: v1::MarketType) -> Result<Vec<Instrument>, ProtocolError> {
    Ok(catalog()
        .read()
        .map_err(|_| ProtocolError::Lock)?
        .canonical
        .values(market as i32)
        .map(|value| (**value).clone())
        .collect())
}

pub fn decode_catalog(
    market: v1::MarketType,
    bodies: &[&[u8]],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, ProtocolError> {
    let mut builder = CatalogSnapshotBuilder::new(
        v1::CatalogScope {
            venue: v1::ExiVenue::Coinbase as i32,
            market_type: market as i32,
        },
        observed_at,
    )?;
    let mut accepted = BTreeMap::<String, Instrument>::new();
    for body in bodies {
        let envelope: RawObject = protocol::decode(body)?;
        let rows: Vec<RawObject> = match market {
            v1::MarketType::Spot => protocol::read(&envelope, "products")?,
            v1::MarketType::Futures => protocol::read(&envelope, "result")?,
            v1::MarketType::Unspecified => return Err(ProtocolError::Malformed("market")),
        };
        for row in rows {
            let decoded = match market {
                v1::MarketType::Spot => spot(&row),
                v1::MarketType::Futures => global(&row, &mut builder),
                v1::MarketType::Unspecified => unreachable!(),
            };
            let (instrument, status) = match decoded {
                Ok(Some(value)) => value,
                Ok(None) => continue,
                Err(error) => {
                    builder.reject(CatalogIssue::missing_metadata(error.to_string()).rejection(
                        7_680,
                        "Coinbase catalog metadata is unusable",
                        None,
                    ))?;
                    continue;
                }
            };
            if let Some(previous) = accepted.get(&instrument.canonical) {
                if previous.native != instrument.native {
                    return Err(ProtocolError::Collision(instrument.canonical));
                }
                return Err(ProtocolError::Malformed("duplicate catalog row"));
            }
            builder.accept(record(&instrument, status))?;
            accepted.insert(instrument.canonical.clone(), instrument);
        }
    }
    let snapshot = builder.build()?;
    let mut state = catalog().write().map_err(|_| ProtocolError::Lock)?;
    if market == v1::MarketType::Spot {
        state.spot_without_trading = !has_trading_instrument(&snapshot);
    }
    let market = market as i32;
    state.canonical.remove_market(market);
    state.native.remove_market(market);
    state.loaded_markets.insert(market);
    for instrument in accepted.into_values() {
        let native_symbol = instrument.native.clone();
        let canonical_symbol = instrument.canonical.clone();
        let instrument = Arc::new(instrument);
        state
            .native
            .insert(market, native_symbol, Arc::clone(&instrument));
        state.canonical.insert(market, canonical_symbol, instrument);
    }
    Ok(snapshot)
}

fn pair(base: &str, quote: &str) -> Result<String, ProtocolError> {
    if base.is_empty()
        || quote.is_empty()
        || base == quote
        || !base
            .bytes()
            .chain(quote.bytes())
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
    {
        return Err(ProtocolError::Malformed("asset identity"));
    }
    Ok(format!("{base}{quote}"))
}

fn spot(
    row: &RawObject,
) -> Result<Option<(Instrument, Option<v1::InstrumentStatus>)>, ProtocolError> {
    let product_type: String = protocol::read(row, "product_type")?;
    let venue: Option<String> = protocol::optional(row, "product_venue")?;
    if product_type != "SPOT" || venue.as_deref().is_some_and(|venue| venue != "CBE") {
        return Ok(None);
    }
    let native: String = protocol::read(row, "product_id")?;
    let base: String = protocol::read(row, "base_currency_id")?;
    let quote: String = protocol::read(row, "quote_currency_id")?;
    let canonical = pair(&base, &quote)?;
    if native != format!("{base}-{quote}") {
        return Err(ProtocolError::Malformed(
            "native product disagrees with assets",
        ));
    }
    let disabled: Option<bool> = protocol::optional(row, "is_disabled")?;
    let trading_disabled: Option<bool> = protocol::optional(row, "trading_disabled")?;
    let status: String = protocol::read(row, "status")?;
    let status = match (status.as_str(), disabled, trading_disabled) {
        (_, Some(true), _) | (_, _, Some(true)) | ("offline", _, _) => {
            Some(v1::InstrumentStatus::Halted)
        }
        ("online", _, _) => Some(v1::InstrumentStatus::Trading),
        _ => None,
    };
    let alias: Option<String> = protocol::optional(row, "alias")?;
    Ok(Some((
        Instrument {
            market: v1::MarketType::Spot,
            canonical,
            native,
            base,
            quote,
            settlement: None,
            alias: alias.filter(|value| !value.is_empty()),
            tick: protocol::decimal(row, "price_increment")?,
            tick_steps: Vec::new(),
            step: Some(protocol::decimal(row, "base_increment")?),
            minimum_size: protocol::optional_decimal(row, "base_min_size")?,
            maximum_size: protocol::optional_decimal(row, "base_max_size")?,
            minimum_notional: protocol::optional_decimal(row, "quote_min_size")?,
            contract_size: None,
            max_leverage: None,
            price_index: None,
            trading_disabled,
            is_disabled: disabled,
            cancel_only: protocol::optional(row, "cancel_only")?,
            limit_only: protocol::optional(row, "limit_only")?,
            post_only: protocol::optional(row, "post_only")?,
            view_only: protocol::optional(row, "view_only")?,
        },
        status,
    )))
}

fn global(
    row: &RawObject,
    builder: &mut CatalogSnapshotBuilder,
) -> Result<Option<(Instrument, Option<v1::InstrumentStatus>)>, ProtocolError> {
    let native: String = protocol::read(row, "instrument_name")?;
    let kind: String = protocol::read(row, "kind")?;
    let instrument_type: String = protocol::read(row, "instrument_type")?;
    let base: String = protocol::read(row, "base_currency")?;
    let quote: String = protocol::read(row, "quote_currency")?;
    let settlement: String = protocol::read(row, "settlement_currency")?;
    let counter: String = protocol::read(row, "counter_currency")?;
    let settlement_period: String = protocol::read(row, "settlement_period")?;
    if kind != "future"
        || instrument_type != "linear"
        || quote != "USDC"
        || settlement != "USDC"
        || counter != "USDC"
    {
        return Ok(None);
    }
    if settlement_period != "perpetual" {
        let symbol: String = native
            .chars()
            .filter(|character| character.is_ascii_alphanumeric())
            .map(|character| character.to_ascii_uppercase())
            .collect();
        builder.reject(
            CatalogIssue::unsupported_market(format!(
                "dated Coinbase linear USDC future has settlement period {settlement_period}"
            ))
            .rejection(
                7_680,
                "Coinbase catalog instrument is unsupported",
                Some(symbol),
            ),
        )?;
        return Ok(None);
    }
    if native != format!("{base}_{quote}-PERPETUAL") {
        return Err(ProtocolError::Malformed(
            "perpetual identity disagrees with assets",
        ));
    }
    let tick = protocol::decimal(row, "tick_size")?;
    let rows: Vec<RawObject> = protocol::read(row, "tick_size_steps")?;
    let mut tick_steps = Vec::new();
    let mut prior = None;
    for row in rows {
        let threshold = protocol::decimal(&row, "above_price")?;
        let step = protocol::decimal(&row, "tick_size")?;
        let unordered = prior
            .as_ref()
            .map(|prior| crate::venue::compare_venue_decimals(&threshold, prior))
            .transpose()?
            .is_some_and(|order| order != std::cmp::Ordering::Greater);
        if unordered || !crate::venue::is_decimal_grid_aligned(&step, &tick)? {
            return Err(ProtocolError::Malformed("native tick ladder ordering/grid"));
        }
        prior = Some(threshold.clone());
        tick_steps.push(v1::PriceTickStep {
            minimum_price: Some(threshold),
            tick_size: Some(step),
        });
    }
    let canonical = format!("{}PERP", pair(&base, &quote)?);
    let active: bool = protocol::read(row, "is_active")?;
    let state: String = protocol::read(row, "state")?;
    let status = match (active, state.as_str()) {
        (true, "open") => Some(v1::InstrumentStatus::Trading),
        (false, _) | (_, "closed") => Some(v1::InstrumentStatus::Halted),
        _ => None,
    };
    // Amount is base quantity on this explicitly selected linear lane; the
    // separate contracts field is converted only with this catalog factor.
    let size = protocol::decimal(row, "contract_size")?;
    Ok(Some((
        Instrument {
            market: v1::MarketType::Futures,
            canonical,
            native,
            base,
            quote,
            settlement: Some(settlement),
            alias: None,
            tick,
            tick_steps,
            step: protocol::optional_decimal(row, "qty_tick_size")?,
            minimum_size: protocol::optional_decimal(row, "min_trade_amount")?,
            maximum_size: None,
            minimum_notional: None,
            contract_size: Some(size),
            max_leverage: protocol::optional_decimal(row, "max_leverage")?,
            price_index: protocol::optional(row, "price_index")?,
            trading_disabled: None,
            is_disabled: None,
            cancel_only: None,
            limit_only: None,
            post_only: None,
            view_only: None,
        },
        status,
    )))
}

fn record(
    instrument: &Instrument,
    status: Option<v1::InstrumentStatus>,
) -> v1::InstrumentCatalogRecord {
    v1::InstrumentCatalogRecord {
        spot_commission_assets: None,
        // Only futures rows state a settlement asset, and the global catalog
        // admits only linear USDC perpetuals.
        futures_contract: instrument.settlement.clone().map(|settlement_asset| {
            v1::FuturesContract {
                kind: v1::FuturesContractKind::LinearPerpetual as i32,
                settlement_asset,
            }
        }),
        instrument: Some(instrument.identity()),
        status: status.map(|status| status as i32),
        base_asset: instrument.base.clone(),
        quote_asset: instrument.quote.clone(),
        filters: Some(v1::InstrumentTradingFilters {
            market_take_bound: None,
            tick_size: Some(instrument.tick.clone()),
            price_tick_steps: instrument.tick_steps.clone(),
            step_size: instrument.step.clone(),
            min_quantity: instrument.minimum_size.clone(),
            max_quantity: instrument.maximum_size.clone(),
            min_notional: instrument.minimum_notional.clone(),
            ..Default::default()
        }),
        supported_families: if instrument.alias.is_some() {
            Vec::new()
        } else {
            public_matrix::supported_family_ids(v1::ExiVenue::Coinbase, instrument.market)
        },
        restrictions: Some(v1::InstrumentTradingRestrictions {
            cancel_only: instrument.cancel_only,
            limit_only: instrument.limit_only,
            post_only: instrument.post_only,
            view_only: instrument.view_only,
            trading_disabled: instrument.trading_disabled,
            is_disabled: instrument.is_disabled,
        }),
        provenance: Some(v1::InstrumentMetadataProvenance {
            source_endpoint: match instrument.market {
                v1::MarketType::Spot => format!("https://api.coinbase.com{SPOT_CATALOG_PATH}"),
                _ => format!("https://drb.coinbase.com{GLOBAL_CATALOG_PATH}"),
            },
            native_symbol: instrument.native.clone(),
            alternate_symbol: instrument.alias.clone(),
            websocket_symbol: instrument
                .alias
                .is_none()
                .then(|| instrument.native.clone()),
            public_data_alias_native_symbol: instrument.alias.clone(),
            settlement_asset: instrument.settlement.clone(),
            instrument_type: (instrument.market == v1::MarketType::Futures)
                .then(|| "linear".to_owned()),
            quantity_unit: v1::InstrumentQuantityUnit::BaseAsset as i32,
            contract_size: instrument.contract_size.clone(),
            native_base_asset: Some(instrument.base.clone()),
            native_quote_asset: Some(instrument.quote.clone()),
            ..Default::default()
        }),
        admitted_depth_levels: if instrument.alias.is_some() {
            Vec::new()
        } else {
            exi_contract::admitted_depth_levels(v1::ExiVenue::Coinbase, instrument.market)
        },
    }
}
