//! OKX's isolated swap tiers, in contracts, for one instrument family.
//! https://www.okx.com/docs-v5/en/#public-data-rest-api-get-position-tiers

use exi_contract::v1;
use serde::Deserialize;
use url::Url;

use crate::venue::public_seam::{RiskTierVenue, RiskTierVenueError};
use crate::venue::{parse_venue_decimal, WireToken};

const TIER_MARGIN_MODE: &str = "isolated";

pub struct RiskLimits;

#[derive(Deserialize)]
struct PositionTiersResponse {
    code: String,
    msg: String,
    data: Vec<PositionTier>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PositionTier {
    inst_family: String,
    tier: String,
    min_sz: WireToken,
    max_sz: WireToken,
    mmr: WireToken,
    imr: WireToken,
    max_lever: WireToken,
}

impl RiskLimits {
    fn instrument_family(
        instrument: &v1::InstrumentIdentity,
    ) -> Result<String, RiskTierVenueError> {
        // The catalog's instFamily (or uly), as the fee-rate read sends it.
        let unresolved =
            |error: super::OkxCatalogError| RiskTierVenueError::NativeInstrument(error.to_string());
        let native = super::catalog::native_instrument_lookup(instrument)
            .map_err(unresolved)?
            .resolve(
                || RiskTierVenueError::CatalogNotRead,
                || {
                    unresolved(super::OkxCatalogError::UnknownInstrument(
                        instrument.venue_symbol.clone(),
                    ))
                },
            )?;
        native
            .index_instrument_id
            .clone()
            .ok_or_else(|| RiskTierVenueError::NativeInstrument("no OKX instFamily".to_owned()))
    }
}

impl RiskTierVenue for RiskLimits {
    fn request(
        &self,
        url: &mut Url,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<u32, RiskTierVenueError> {
        url.set_path("/api/v5/public/position-tiers");
        url.query_pairs_mut()
            .clear()
            .append_pair("instType", "SWAP")
            .append_pair("tdMode", TIER_MARGIN_MODE)
            .append_pair("instFamily", &Self::instrument_family(instrument)?);
        // OKX documents this endpoint at 10 requests per 2 seconds
        // (https://www.okx.com/docs-v5/en/#public-data-rest-api-get-position-tiers);
        // the shared declaration reserves 20 units for that same window.
        Ok(2)
    }

    fn decode(
        &self,
        body: &[u8],
        instrument: &v1::InstrumentIdentity,
    ) -> Result<Vec<v1::RiskTier>, RiskTierVenueError> {
        let response: PositionTiersResponse = serde_json::from_slice(body)
            .map_err(|_| RiskTierVenueError::MalformedResponse("invalid OKX position-tier JSON"))?;
        if response.code != "0" {
            return Err(RiskTierVenueError::UpstreamFailure {
                code: response
                    .code
                    .parse()
                    .map_err(|_| RiskTierVenueError::MalformedResponse("invalid OKX error code"))?,
                message: response.msg,
            });
        }
        let instrument_family = Self::instrument_family(instrument)?;
        response
            .data
            .into_iter()
            .map(|row| {
                if row.inst_family != instrument_family {
                    return Err(RiskTierVenueError::MalformedResponse(
                        "OKX position tier names another instrument family",
                    ));
                }
                Ok(v1::RiskTier {
                    tier: row.tier.parse().map_err(|_| {
                        RiskTierVenueError::MalformedResponse("invalid OKX position tier number")
                    })?,
                    contract_quantity_floor: Some(decimal(&row.min_sz)?),
                    contract_quantity_cap: Some(decimal(&row.max_sz)?),
                    maintenance_margin_rate: Some(decimal(&row.mmr)?),
                    initial_margin_rate: Some(decimal(&row.imr)?),
                    maximum_leverage: Some(decimal(&row.max_lever)?),
                    // OKX publishes no notional bounds or maintenance deduction.
                    ..Default::default()
                })
            })
            .collect()
    }

    fn clearance_fee(
        &self,
        _body: &[u8],
    ) -> Result<Option<v1::LiquidationClearanceFee>, RiskTierVenueError> {
        // OKX's clearance fee depends on the liquidation tier, not one rate
        // stated for this complete table.
        Ok(None)
    }
}

fn decimal(value: &WireToken) -> Result<v1::ExactDecimal, RiskTierVenueError> {
    Ok(parse_venue_decimal(value.json_token())?)
}
