use exi_contract::v1;
use exi_contract::{admitted_depth_levels, ValidateContract};
use serde::Deserialize;
use thiserror::Error;

use crate::public_matrix::supported_family_ids;
use crate::venue::{parse_venue_decimal, CatalogBuildError, CatalogIssue, CatalogSnapshotBuilder};

use super::ws::{BINANCE_FUTURES_DISCOVERY_URL, BINANCE_SPOT_DISCOVERY_URL};

const CATALOG_REJECTION_ERROR_ID: u32 = 7_611;

#[derive(Debug, Error)]
pub enum BinanceCatalogError {
    #[error("invalid Binance exchangeInfo JSON")]
    Malformed,
    #[error(transparent)]
    Build(#[from] CatalogBuildError),
}

#[derive(Debug, Deserialize)]
struct ExchangeInfo {
    symbols: Vec<BinanceInstrument>,
}

#[derive(Debug, Deserialize)]
struct BinanceInstrument {
    symbol: String,
    #[serde(alias = "contractStatus")]
    status: String,
    #[serde(default)]
    pair: Option<String>,
    #[serde(default, rename = "contractSize")]
    contract_size: Option<Box<serde_json::value::RawValue>>,
    #[serde(default, rename = "deliveryDate")]
    delivery_date: Option<i64>,
    #[serde(default, rename = "baseAsset")]
    base_asset: Option<String>,
    #[serde(default, rename = "quoteAsset")]
    quote_asset: Option<String>,
    #[serde(default, rename = "marginAsset")]
    margin_asset: Option<String>,
    #[serde(default, rename = "contractType")]
    contract_type: Option<String>,
    #[serde(default, rename = "marketTakeBound")]
    market_take_bound: Option<String>,
    #[serde(default)]
    filters: Vec<BinanceFilter>,
}

#[derive(Debug, Deserialize)]
struct BinanceFilter {
    #[serde(rename = "filterType")]
    filter_type: String,
    #[serde(default, rename = "tickSize")]
    tick_size: Option<String>,
    #[serde(default, rename = "stepSize")]
    step_size: Option<String>,
    #[serde(default, rename = "minPrice")]
    min_price: Option<String>,
    #[serde(default, rename = "maxPrice")]
    max_price: Option<String>,
    #[serde(default, rename = "minQty")]
    min_quantity: Option<String>,
    #[serde(default, rename = "maxQty")]
    max_quantity: Option<String>,
    #[serde(default, rename = "minNotional")]
    min_notional: Option<String>,
    #[serde(default)]
    notional: Option<String>,
    #[serde(default, rename = "multiplierDown")]
    multiplier_down: Option<String>,
    #[serde(default, rename = "multiplierUp")]
    multiplier_up: Option<String>,
}

pub fn decode_catalog(
    market_type: v1::MarketType,
    body: &[u8],
    observed_at: v1::Timestamp,
) -> Result<v1::CatalogSnapshot, BinanceCatalogError> {
    let info: ExchangeInfo =
        serde_json::from_slice(body).map_err(|_| BinanceCatalogError::Malformed)?;
    let scope = v1::CatalogScope {
        venue: v1::ExiVenue::Binance as i32,
        market_type: market_type as i32,
    };
    let mut builder = CatalogSnapshotBuilder::new(scope, observed_at)?;
    for instrument in info.symbols {
        let symbol = instrument.symbol.clone();
        match catalog_record(market_type, instrument) {
            Ok(record) => builder.accept(record)?,
            Err(issue) => builder.reject(rejection(&symbol, issue))?,
        }
    }
    builder.build().map_err(Into::into)
}

fn catalog_record(
    market_type: v1::MarketType,
    instrument: BinanceInstrument,
) -> Result<v1::InstrumentCatalogRecord, CatalogIssue> {
    let status = instrument_status(market_type, &instrument.status).ok_or_else(|| {
        CatalogIssue::invalid_identity(format!(
            "unknown Binance instrument status {}",
            instrument.status
        ))
    })?;
    let base_asset = required_metadata(instrument.base_asset, "baseAsset")?;
    let quote_asset = required_metadata(instrument.quote_asset, "quoteAsset")?;
    if instrument.contract_size.is_some() {
        return Err(CatalogIssue::unsupported_market(
            "Binance COIN-M instruments are unsupported",
        ));
    }
    let mut filters = trading_filters(&instrument.filters)?;
    filters.market_take_bound =
        optional_decimal(instrument.market_take_bound.as_deref(), "marketTakeBound")?;
    let expiry = if matches!(
        instrument.contract_type.as_deref(),
        Some("PERPETUAL" | "TRADIFI_PERPETUAL")
    ) {
        None
    } else {
        instrument
            .delivery_date
            .map(crate::venue::historical::source_timestamp_ms)
    };
    let futures_contract = (market_type == v1::MarketType::Futures)
        .then(|| {
            futures_contract(
                instrument.contract_type.as_deref(),
                instrument.margin_asset.clone(),
            )
        })
        .transpose()?;
    let native_symbol = instrument.symbol;
    let quantity_precision = filters.step_size.as_ref().map(|value| value.scale);
    let market = match market_type {
        v1::MarketType::Spot => "spot",
        v1::MarketType::Futures => "futures",
        v1::MarketType::Unspecified => {
            return Err(CatalogIssue::invalid_identity(
                "unspecified Binance market type".to_owned(),
            ))
        }
    };
    let record = v1::InstrumentCatalogRecord {
        spot_commission_assets: None,
        restrictions: None,
        futures_contract,

        instrument: Some(v1::InstrumentIdentity {
            instrument_id: format!("instrument://binance/{market}/{native_symbol}"),
            venue: v1::ExiVenue::Binance as i32,
            market_type: market_type as i32,
            venue_symbol: native_symbol.clone(),
        }),
        status: Some(status as i32),
        base_asset: base_asset.clone(),
        quote_asset: quote_asset.clone(),
        filters: Some(filters),
        supported_families: supported_family_ids(v1::ExiVenue::Binance, market_type),
        provenance: Some(v1::InstrumentMetadataProvenance {
            expiry_time: expiry,
            public_data_alias_native_symbol: None,
            settlement_asset: instrument.margin_asset,
            instrument_type: instrument.contract_type,

            source_endpoint: match market_type {
                v1::MarketType::Spot => BINANCE_SPOT_DISCOVERY_URL,
                v1::MarketType::Futures => BINANCE_FUTURES_DISCOVERY_URL,
                v1::MarketType::Unspecified => unreachable!(),
            }
            .to_owned(),
            native_symbol: native_symbol.clone(),
            alternate_symbol: instrument.pair,
            websocket_symbol: Some(native_symbol),
            quantity_unit: v1::InstrumentQuantityUnit::BaseAsset as i32,
            contract_size: None,
            quantity_precision,
            native_base_asset: Some(base_asset),
            native_quote_asset: Some(quote_asset),
        }),
        admitted_depth_levels: admitted_depth_levels(v1::ExiVenue::Binance, market_type),
    };
    record
        .validate_contract()
        .map_err(|error| CatalogIssue::invalid_identity(error.to_string()))?;
    Ok(record)
}

fn instrument_status(market_type: v1::MarketType, status: &str) -> Option<v1::InstrumentStatus> {
    match market_type {
        v1::MarketType::Spot => match status {
            "TRADING" => Some(v1::InstrumentStatus::Trading),
            "END_OF_DAY" => Some(v1::InstrumentStatus::Delisted),
            "HALT" | "BREAK" | "CANCEL_ONLY" => Some(v1::InstrumentStatus::Halted),
            _ => None,
        },
        v1::MarketType::Futures => match status {
            "PENDING_TRADING" => Some(v1::InstrumentStatus::PreTrading),
            "TRADING" => Some(v1::InstrumentStatus::Trading),
            "PRE_DELIVERING"
            | "DELIVERING"
            | "DELIVERED"
            | "PRE_SETTLE"
            | "SETTLING"
            | "TRADING_HALT"
            | "TRADING_CANCEL_ONLY" => Some(v1::InstrumentStatus::Halted),
            "CLOSE" => Some(v1::InstrumentStatus::Delisted),
            _ => None,
        },
        v1::MarketType::Unspecified => None,
    }
}

/// USD-M contracts are linear. The contract types are those Binance's
/// exchangeInfo documents, plus TradFi perpetuals.
fn futures_contract(
    contract_type: Option<&str>,
    margin_asset: Option<String>,
) -> Result<v1::FuturesContract, CatalogIssue> {
    let perpetual = match contract_type {
        Some("PERPETUAL" | "TRADIFI_PERPETUAL" | "PERPETUAL_DELIVERING") => true,
        Some(
            "CURRENT_MONTH"
            | "NEXT_MONTH"
            | "CURRENT_QUARTER"
            | "NEXT_QUARTER"
            | "CURRENT_QUARTER_DELIVERING"
            | "NEXT_QUARTER_DELIVERING",
        ) => false,
        other => {
            return Err(CatalogIssue::invalid_identity(format!(
                "unknown Binance contract type {}",
                other.unwrap_or("(absent)")
            )))
        }
    };
    let kind = match perpetual {
        true => v1::FuturesContractKind::LinearPerpetual,
        false => v1::FuturesContractKind::LinearDated,
    };
    Ok(v1::FuturesContract {
        kind: kind as i32,
        settlement_asset: required_metadata(margin_asset, "marginAsset")?,
    })
}

fn required_metadata(value: Option<String>, name: &str) -> Result<String, CatalogIssue> {
    value
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            CatalogIssue::missing_metadata(format!("Binance exchangeInfo omitted {name}"))
        })
}

fn trading_filters(
    filters: &[BinanceFilter],
) -> Result<v1::InstrumentTradingFilters, CatalogIssue> {
    let price = filters
        .iter()
        .find(|filter| filter.filter_type == "PRICE_FILTER");
    let lot = filters
        .iter()
        .find(|filter| filter.filter_type == "LOT_SIZE");
    let market_lot = filters
        .iter()
        .find(|filter| filter.filter_type == "MARKET_LOT_SIZE");
    let notional = filters
        .iter()
        .find(|filter| matches!(filter.filter_type.as_str(), "MIN_NOTIONAL" | "NOTIONAL"));
    let percent = filters
        .iter()
        .find(|filter| filter.filter_type == "PERCENT_PRICE");

    let tick_size = required_decimal(
        price.and_then(|value| value.tick_size.as_deref()),
        "tickSize",
    )?;
    let step_size = required_decimal(lot.and_then(|value| value.step_size.as_deref()), "stepSize")?;
    Ok(v1::InstrumentTradingFilters {
        market_take_bound: None,
        price_tick_steps: Vec::new(),
        tick_size: Some(tick_size),
        step_size: Some(step_size),
        min_price: optional_decimal(
            price.and_then(|value| value.min_price.as_deref()),
            "minPrice",
        )?,
        max_price: optional_decimal(
            price.and_then(|value| value.max_price.as_deref()),
            "maxPrice",
        )?,
        min_quantity: optional_decimal(
            lot.and_then(|value| value.min_quantity.as_deref()),
            "minQty",
        )?,
        max_quantity: optional_decimal(
            lot.and_then(|value| value.max_quantity.as_deref()),
            "maxQty",
        )?,
        // Every spot and futures symbol carries a NOTIONAL/MIN_NOTIONAL filter, so an
        // absence here is an unread endpoint, not a declared zero floor.
        min_notional: optional_decimal(
            notional.and_then(|value| value.min_notional.as_deref().or(value.notional.as_deref())),
            "minNotional",
        )?,
        market_min_quantity: optional_decimal(
            market_lot.and_then(|value| value.min_quantity.as_deref()),
            "marketMinQty",
        )?,
        market_max_quantity: optional_decimal(
            market_lot.and_then(|value| value.max_quantity.as_deref()),
            "marketMaxQty",
        )?,
        market_step_size: optional_positive_decimal(
            market_lot.and_then(|value| value.step_size.as_deref()),
            "marketStepSize",
        )?,
        percent_price_multiplier_down: optional_decimal(
            percent.and_then(|value| value.multiplier_down.as_deref()),
            "multiplierDown",
        )?,
        percent_price_multiplier_up: optional_decimal(
            percent.and_then(|value| value.multiplier_up.as_deref()),
            "multiplierUp",
        )?,
    })
}

fn required_decimal(value: Option<&str>, name: &str) -> Result<v1::ExactDecimal, CatalogIssue> {
    let value = value.ok_or_else(|| {
        CatalogIssue::missing_metadata(format!("Binance exchangeInfo omitted {name}"))
    })?;
    parse_decimal(value, name)
}

fn optional_decimal(
    value: Option<&str>,
    name: &str,
) -> Result<Option<v1::ExactDecimal>, CatalogIssue> {
    value
        .filter(|value| !value.is_empty())
        .map(|value| parse_decimal(value, name))
        .transpose()
}

fn optional_positive_decimal(
    value: Option<&str>,
    name: &str,
) -> Result<Option<v1::ExactDecimal>, CatalogIssue> {
    match value {
        Some(value)
            if value
                .bytes()
                .any(|byte| byte.is_ascii_digit() && byte != b'0') =>
        {
            parse_decimal(value, name).map(Some)
        }
        _ => Ok(None),
    }
}

fn parse_decimal(value: &str, name: &str) -> Result<v1::ExactDecimal, CatalogIssue> {
    let token = format!("\"{value}\"");
    parse_venue_decimal(token.as_bytes())
        .map_err(|error| CatalogIssue::invalid_decimal(format!("invalid Binance {name}: {error}")))
}

fn rejection(symbol: &str, issue: CatalogIssue) -> v1::CatalogInstrumentRejection {
    issue.rejection(
        CATALOG_REJECTION_ERROR_ID,
        "Binance catalog instrument rejected",
        Some(symbol.to_owned()),
    )
}
