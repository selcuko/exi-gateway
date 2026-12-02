//! Bybit's public risk-limit tiers for one linear symbol
//! (`GET /v5/market/risk-limit`).

use exi_contract::v1;
use serde::Deserialize;
use url::Url;

use crate::venue::public_seam::{RiskTierVenue, RiskTierVenueError};
use crate::venue::{parse_venue_decimal, WireToken};

pub struct RiskLimits;

#[derive(Debug, Deserialize)]
struct RiskLimitResponse {
    #[serde(rename = "retCode")]
    return_code: i64,
    #[serde(rename = "retMsg")]
    return_message: Option<String>,
    result: Option<RiskLimitResult>,
}

#[derive(Debug, Deserialize)]
struct RiskLimitResult {
    category: String,
    list: Vec<RiskLimitRow>,
    #[serde(default, rename = "nextPageCursor")]
    next_page_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RiskLimitRow {
    id: u32,
    symbol: String,
    risk_limit_value: WireToken,
    maintenance_margin: WireToken,
    initial_margin: WireToken,
    max_leverage: WireToken,
    #[serde(default)]
    mm_deduction: Option<WireToken>,
}

impl RiskTierVenue for RiskLimits {
    /// Bybit charges no separate liquidation fee on linear contracts: the taker
    /// fee to close is inside the bankruptcy price.
    fn clearance_fee(
        &self,
        _body: &[u8],
    ) -> Result<Option<v1::LiquidationClearanceFee>, RiskTierVenueError> {
        Ok(Some(v1::LiquidationClearanceFee {
            fee: Some(v1::liquidation_clearance_fee::Fee::NotDeclared(
                v1::ClearanceFeeNotDeclared {},
            )),
            source: "https://www.bybit.com/en/help-center/article/Bankruptcy-Price-Perpetual-and-Expiry-Contracts"
                .to_owned(),
        }))
    }

    fn request(
        &self,
        url: &mut Url,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<u32, RiskTierVenueError> {
        url.set_path("/v5/market/risk-limit");
        url.query_pairs_mut()
            .clear()
            .append_pair("category", "linear")
            .append_pair("symbol", &instrument.venue_symbol);
        Ok(1)
    }

    fn decode(
        &self,
        body: &[u8],
        instrument: &v1::InstrumentIdentity,
    ) -> Result<Vec<v1::RiskTier>, RiskTierVenueError> {
        let response: RiskLimitResponse = serde_json::from_slice(body)
            .map_err(|_| RiskTierVenueError::MalformedResponse("invalid Bybit risk-limit JSON"))?;
        if response.return_code != 0 {
            return Err(RiskTierVenueError::UpstreamFailure {
                code: response.return_code,
                message: response
                    .return_message
                    .unwrap_or_else(|| "Bybit returned an error without a message".to_owned()),
            });
        }
        let result = response
            .result
            .ok_or(RiskTierVenueError::MalformedResponse(
                "Bybit risk-limit response is missing result",
            ))?;
        if result.category != "linear" {
            return Err(RiskTierVenueError::MalformedResponse(
                "Bybit risk-limit response is not for the linear category",
            ));
        }
        // One symbol's tiers fit one page; a continuation would leave tiers unread.
        if result
            .next_page_cursor
            .is_some_and(|cursor| !cursor.is_empty())
        {
            return Err(RiskTierVenueError::MalformedResponse(
                "Bybit risk-limit response continues on another page",
            ));
        }
        result
            .list
            .into_iter()
            .map(|row| {
                if row.symbol != instrument.venue_symbol {
                    return Err(RiskTierVenueError::MalformedResponse(
                        "Bybit risk-limit row names another symbol",
                    ));
                }
                Ok(v1::RiskTier {
                    tier: row.id,
                    notional_cap: Some(decimal(&row.risk_limit_value)?),
                    // Bybit states no lower bound for a tier.
                    notional_floor: None,
                    maintenance_margin_rate: Some(decimal(&row.maintenance_margin)?),
                    // Bybit sends "" when it states no deduction.
                    maintenance_deduction: row
                        .mm_deduction
                        .filter(|value| !value.as_string().is_empty())
                        .map(|value| decimal(&value))
                        .transpose()?,
                    maximum_leverage: Some(decimal(&row.max_leverage)?),
                    initial_margin_rate: Some(decimal(&row.initial_margin)?),
                    ..Default::default()
                })
            })
            .collect()
    }
}

fn decimal(value: &WireToken) -> Result<v1::ExactDecimal, RiskTierVenueError> {
    Ok(parse_venue_decimal(value.json_token())?)
}
