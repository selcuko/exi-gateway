//! Gate's public futures and delivery risk tiers:
//! https://www.gate.com/docs/developers/apiv4/en/futures/#query-risk-limit-tiers
//! https://www.gate.com/docs/developers/apiv4/en/delivery/#query-risk-limit-tiers

use exi_contract::v1;
use serde::Deserialize;
use url::Url;

use crate::venue::public_seam::{RiskTierVenue, RiskTierVenueError};
use crate::venue::{parse_venue_decimal, WireToken};

pub struct RiskLimits;

#[derive(Deserialize)]
struct RiskLimitRow {
    tier: u32,
    risk_limit: WireToken,
    initial_rate: WireToken,
    maintenance_rate: WireToken,
    leverage_max: WireToken,
    deduction: Option<WireToken>,
}

impl RiskTierVenue for RiskLimits {
    fn request(
        &self,
        url: &mut Url,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<u32, RiskTierVenueError> {
        let native = super::protocol::resolved_instrument(
            instrument,
            RiskTierVenueError::CatalogNotRead,
            RiskTierVenueError::NativeInstrument,
        )?;
        url.set_path(&super::protocol::path(&native, "risk_limit_tiers"));
        url.query_pairs_mut()
            .clear()
            .append_pair("contract", &native.native_symbol);
        Ok(1)
    }

    fn decode(
        &self,
        body: &[u8],
        _instrument: &v1::InstrumentIdentity,
    ) -> Result<Vec<v1::RiskTier>, RiskTierVenueError> {
        let rows: Vec<RiskLimitRow> = serde_json::from_slice(body)
            .map_err(|_| RiskTierVenueError::MalformedResponse("invalid Gate risk-limit JSON"))?;
        rows.into_iter()
            .map(|row| {
                Ok(v1::RiskTier {
                    tier: row.tier,
                    // Limits and deductions are values in the settlement currency.
                    notional_cap: Some(decimal(&row.risk_limit)?),
                    maintenance_margin_rate: Some(decimal(&row.maintenance_rate)?),
                    maintenance_deduction: row.deduction.as_ref().map(decimal).transpose()?,
                    maximum_leverage: Some(decimal(&row.leverage_max)?),
                    initial_margin_rate: Some(decimal(&row.initial_rate)?),
                    // Gate states no lower bounds or open-ended tier.
                    ..Default::default()
                })
            })
            .collect()
    }

    fn clearance_fee(
        &self,
        _body: &[u8],
    ) -> Result<Option<v1::LiquidationClearanceFee>, RiskTierVenueError> {
        Ok(Some(v1::LiquidationClearanceFee {
            fee: Some(v1::liquidation_clearance_fee::Fee::Rate(
                parse_venue_decimal(b"0.00075").expect("Gate's published liquidation fee"),
            )),
            source: "https://www.gate.com/help/futures/futures-logic/22159/liquidation-mechanism"
                .to_owned(),
        }))
    }
}

fn decimal(value: &WireToken) -> Result<v1::ExactDecimal, RiskTierVenueError> {
    Ok(parse_venue_decimal(value.json_token())?)
}
