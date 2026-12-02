//! KuCoin's public isolated-margin risk tiers, in settlement-currency notional.
//! https://www.kucoin.com/docs-new/rest/futures-trading/positions/get-isolated-margin-risk-limit

use exi_contract::v1;
use serde::Deserialize;
use url::Url;

use crate::venue::public_seam::{RiskTierVenue, RiskTierVenueError};
use crate::venue::{parse_venue_decimal, WireToken};

pub struct RiskLimits;

#[derive(Deserialize)]
struct RiskLimitResponse {
    code: String,
    msg: Option<String>,
    data: Option<Vec<RiskLimitRow>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RiskLimitRow {
    symbol: String,
    level: u32,
    min_risk_limit: WireToken,
    max_risk_limit: WireToken,
    maintain_margin: WireToken,
    initial_margin: WireToken,
    max_leverage: WireToken,
}

fn native_symbol(instrument: &v1::InstrumentIdentity) -> Result<String, RiskTierVenueError> {
    super::catalog::catalog_lookup(v1::MarketType::Futures, &instrument.venue_symbol)
        .map_err(|error| RiskTierVenueError::NativeInstrument(error.to_string()))?
        .resolve(
            || RiskTierVenueError::CatalogNotRead,
            || {
                RiskTierVenueError::NativeInstrument(
                    "KuCoin risk-tier instrument is absent from the catalog".to_owned(),
                )
            },
        )
        .map(|native| native.native_symbol.clone())
}

impl RiskTierVenue for RiskLimits {
    fn request(
        &self,
        url: &mut Url,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<u32, RiskTierVenueError> {
        url.set_path(&format!(
            "/api/v1/contracts/risk-limit/{}",
            native_symbol(instrument)?
        ));
        url.set_query(None);
        Ok(5)
    }

    fn decode(
        &self,
        body: &[u8],
        instrument: &v1::InstrumentIdentity,
    ) -> Result<Vec<v1::RiskTier>, RiskTierVenueError> {
        let response: RiskLimitResponse = serde_json::from_slice(body)
            .map_err(|_| RiskTierVenueError::MalformedResponse("invalid KuCoin risk-limit JSON"))?;
        if response.code != "200000" {
            return Err(RiskTierVenueError::UpstreamFailure {
                code: response.code.parse().map_err(|_| {
                    RiskTierVenueError::MalformedResponse("invalid KuCoin error code")
                })?,
                message: response
                    .msg
                    .unwrap_or_else(|| "KuCoin returned an error without a message".to_owned()),
            });
        }
        let native = native_symbol(instrument)?;
        response
            .data
            .ok_or(RiskTierVenueError::MalformedResponse(
                "KuCoin risk-limit response has no data",
            ))?
            .into_iter()
            .map(|row| {
                if row.symbol != native {
                    return Err(RiskTierVenueError::MalformedResponse(
                        "KuCoin risk-limit row names another symbol",
                    ));
                }
                Ok(v1::RiskTier {
                    tier: row.level,
                    notional_floor: Some(decimal(&row.min_risk_limit)?),
                    notional_cap: Some(decimal(&row.max_risk_limit)?),
                    maintenance_margin_rate: Some(decimal(&row.maintain_margin)?),
                    initial_margin_rate: Some(decimal(&row.initial_margin)?),
                    maximum_leverage: Some(decimal(&row.max_leverage)?),
                    // The endpoint publishes no maintenance deduction.
                    ..Default::default()
                })
            })
            .collect()
    }

    fn clearance_fee(
        &self,
        _body: &[u8],
    ) -> Result<Option<v1::LiquidationClearanceFee>, RiskTierVenueError> {
        // KuCoin charges a liquidation fee, but this endpoint does not state it.
        // https://www.kucoin.com/support/48142946141508
        Ok(None)
    }
}

fn decimal(value: &WireToken) -> Result<v1::ExactDecimal, RiskTierVenueError> {
    Ok(parse_venue_decimal(value.json_token())?)
}
