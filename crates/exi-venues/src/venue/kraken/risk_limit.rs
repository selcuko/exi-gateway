//! Professional futures margin schedules from `GET /derivatives/api/v3/instruments`.
//! https://docs.kraken.com/api-reference/instrument-details/get-instruments

use exi_contract::v1;
use serde::Deserialize;
use url::Url;

use crate::venue::public_seam::{RiskTierVenue, RiskTierVenueError};
use crate::venue::{parse_venue_decimal, WireToken};

pub struct RiskLimits;

#[derive(Deserialize)]
struct InstrumentsResponse {
    result: String,
    instruments: Vec<Instrument>,
}

#[derive(Deserialize)]
struct Instrument {
    symbol: String,
    #[serde(rename = "marginLevels")]
    margin_levels: Vec<MarginLevel>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarginLevel {
    contracts: Option<WireToken>,
    num_non_contract_units: Option<WireToken>,
    initial_margin: WireToken,
    maintenance_margin: WireToken,
}

impl RiskTierVenue for RiskLimits {
    fn request(
        &self,
        url: &mut Url,
        _instrument: &v1::InstrumentIdentity,
    ) -> Result<u32, RiskTierVenueError> {
        url.set_path("/derivatives/api/v3/instruments");
        url.set_query(None);
        Ok(1)
    }

    fn decode(
        &self,
        body: &[u8],
        instrument: &v1::InstrumentIdentity,
    ) -> Result<Vec<v1::RiskTier>, RiskTierVenueError> {
        let response: InstrumentsResponse = serde_json::from_slice(body).map_err(|_| {
            RiskTierVenueError::MalformedResponse("invalid Kraken instruments JSON")
        })?;
        if response.result != "success" {
            return Err(RiskTierVenueError::MalformedResponse(
                "Kraken instruments response was not successful",
            ));
        }
        let levels = response
            .instruments
            .into_iter()
            .find(|row| row.symbol.replace('_', "") == instrument.venue_symbol)
            .ok_or(RiskTierVenueError::MalformedResponse(
                "Kraken instruments response omitted the requested symbol",
            ))?
            .margin_levels;
        levels
            .iter()
            .enumerate()
            .map(|(index, row)| {
                let next = levels.get(index + 1);
                // Kraken numbers no tiers; preserve schedule order, using the
                // next published lower bound as this tier's upper boundary.
                Ok(v1::RiskTier {
                    tier: u32::try_from(index + 1).map_err(|_| {
                        RiskTierVenueError::MalformedResponse("Kraken tier number exceeds uint32")
                    })?,
                    notional_floor: row
                        .num_non_contract_units
                        .as_ref()
                        .map(decimal)
                        .transpose()?,
                    notional_cap: next
                        .and_then(|row| row.num_non_contract_units.as_ref())
                        .map(decimal)
                        .transpose()?,
                    contract_quantity_floor: row.contracts.as_ref().map(decimal).transpose()?,
                    contract_quantity_cap: next
                        .and_then(|row| row.contracts.as_ref())
                        .map(decimal)
                        .transpose()?,
                    initial_margin_rate: Some(decimal(&row.initial_margin)?),
                    maintenance_margin_rate: Some(decimal(&row.maintenance_margin)?),
                    open_ended: next.is_none(),
                    ..Default::default()
                })
            })
            .collect()
    }

    fn clearance_fee(
        &self,
        _body: &[u8],
    ) -> Result<Option<v1::LiquidationClearanceFee>, RiskTierVenueError> {
        // The instruments response omits the fee. Kraken's full and partial
        // liquidation rules differ; neither is a stated rate in this response.
        // https://support.kraken.com/articles/360048917612-fee-schedule
        Ok(None)
    }
}

fn decimal(value: &WireToken) -> Result<v1::ExactDecimal, RiskTierVenueError> {
    Ok(parse_venue_decimal(value.json_token())?)
}
