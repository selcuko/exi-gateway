//! MEXC contract-count and position-value schedules from contract detail.
//! https://www.mexc.io/api-docs/futures/market-endpoints/get-contract-info

use exi_contract::v1;
use serde::Deserialize;
use url::Url;

use crate::venue::public_seam::{RiskTierVenue, RiskTierVenueError};
use crate::venue::{add_venue_decimals, multiply_venue_decimals, parse_venue_decimal, WireToken};

pub struct RiskLimits;

#[derive(Deserialize)]
struct Response {
    success: bool,
    code: i64,
    #[serde(alias = "msg")]
    message: Option<String>,
    data: Option<Contract>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Contract {
    symbol: String,
    risk_limit_type: LimitType,
    risk_limit_mode: LimitMode,
    risk_limit_custom: Option<Vec<CustomTier>>,
    risk_base_vol: WireToken,
    risk_incr_vol: WireToken,
    maintenance_margin_rate: WireToken,
    risk_incr_mmr: WireToken,
    initial_margin_rate: WireToken,
    risk_incr_imr: WireToken,
    risk_level_limit: u32,
    liquidation_fee_rate: Option<WireToken>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum LimitType {
    ByVolume,
    ByValue,
}

#[derive(Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum LimitMode {
    Custom,
    Increase,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CustomTier {
    level: u32,
    max_vol: WireToken,
    mmr: WireToken,
    imr: WireToken,
    max_leverage: Option<WireToken>,
}

impl RiskTierVenue for RiskLimits {
    fn request(
        &self,
        url: &mut Url,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<u32, RiskTierVenueError> {
        let symbol = super::mexc_futures_wire_symbol(&instrument.venue_symbol).ok_or(
            RiskTierVenueError::MalformedResponse("MEXC futures requires a USDT symbol"),
        )?;
        // Reuse the catalog's endpoint, which serves the documented risk fields.
        url.set_path("/api/v1/contract/detail");
        url.query_pairs_mut().clear().append_pair("symbol", &symbol);
        Ok(1)
    }

    fn decode(
        &self,
        body: &[u8],
        instrument: &v1::InstrumentIdentity,
    ) -> Result<Vec<v1::RiskTier>, RiskTierVenueError> {
        let contract = contract(body)?;
        if Some(contract.symbol.as_str())
            != super::mexc_futures_wire_symbol(&instrument.venue_symbol).as_deref()
        {
            return Err(RiskTierVenueError::MalformedResponse(
                "MEXC contract detail names another symbol",
            ));
        }
        let limit_type = contract.risk_limit_type;
        match contract.risk_limit_mode {
            LimitMode::Custom => contract
                .risk_limit_custom
                .ok_or(RiskTierVenueError::MalformedResponse(
                    "MEXC custom risk schedule is missing riskLimitCustom",
                ))?
                .into_iter()
                .map(|row| {
                    let mut tier = v1::RiskTier {
                        tier: row.level,
                        maintenance_margin_rate: Some(decimal(&row.mmr)?),
                        initial_margin_rate: Some(decimal(&row.imr)?),
                        maximum_leverage: row.max_leverage.as_ref().map(decimal).transpose()?,
                        ..Default::default()
                    };
                    set_cap(&mut tier, limit_type, decimal(&row.max_vol)?);
                    Ok(tier)
                })
                .collect(),
            LimitMode::Increase => (0..contract.risk_level_limit)
                .map(|offset| {
                    let mut tier = v1::RiskTier {
                        tier: offset + 1,
                        maintenance_margin_rate: Some(increment(
                            &contract.maintenance_margin_rate,
                            &contract.risk_incr_mmr,
                            offset,
                        )?),
                        initial_margin_rate: Some(increment(
                            &contract.initial_margin_rate,
                            &contract.risk_incr_imr,
                            offset,
                        )?),
                        // No per-tier leverage, lower bound or deduction is stated.
                        ..Default::default()
                    };
                    set_cap(
                        &mut tier,
                        limit_type,
                        increment(&contract.risk_base_vol, &contract.risk_incr_vol, offset)?,
                    );
                    Ok(tier)
                })
                .collect(),
        }
    }

    fn clearance_fee(
        &self,
        body: &[u8],
    ) -> Result<Option<v1::LiquidationClearanceFee>, RiskTierVenueError> {
        contract(body)?
            .liquidation_fee_rate
            .map(|rate| {
                Ok(v1::LiquidationClearanceFee {
                    fee: Some(v1::liquidation_clearance_fee::Fee::Rate(decimal(&rate)?)),
                    source:
                        "https://www.mexc.io/api-docs/futures/market-endpoints/get-contract-info"
                            .to_owned(),
                })
            })
            .transpose()
    }
}

fn contract(body: &[u8]) -> Result<Contract, RiskTierVenueError> {
    let response: Response = serde_json::from_slice(body)
        .map_err(|_| RiskTierVenueError::MalformedResponse("invalid MEXC contract detail JSON"))?;
    if !response.success || response.code != 0 {
        return Err(RiskTierVenueError::UpstreamFailure {
            code: response.code,
            message: response.message.unwrap_or_default(),
        });
    }
    response.data.ok_or(RiskTierVenueError::MalformedResponse(
        "MEXC contract detail is missing data",
    ))
}

fn decimal(value: &WireToken) -> Result<v1::ExactDecimal, RiskTierVenueError> {
    Ok(parse_venue_decimal(value.json_token())?)
}

fn increment(
    base: &WireToken,
    step: &WireToken,
    offset: u32,
) -> Result<v1::ExactDecimal, RiskTierVenueError> {
    let offset = parse_venue_decimal(offset.to_string().as_bytes())?;
    Ok(add_venue_decimals(
        &decimal(base)?,
        &multiply_venue_decimals(&decimal(step)?, &offset)?,
    )?)
}

fn set_cap(tier: &mut v1::RiskTier, limit_type: LimitType, cap: v1::ExactDecimal) {
    match limit_type {
        LimitType::ByVolume => tier.contract_quantity_cap = Some(cap),
        LimitType::ByValue => tier.notional_cap = Some(cap),
    }
}
