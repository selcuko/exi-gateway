//! The compiled venue modules and their single registry.

use crate::venue::adapter::Venue;
use crate::venue::declaration::VenueDeclaration;

// The contract keeps this explicit venue extension. Its wire names stay here
// and in the owning folder; the generated service signatures keep theirs.
use exi_contract::v1;
pub use exi_contract::v1::{
    apply_okx_account_configuration_result::Outcome as ApplyConfigurationOutcome,
    get_okx_account_configuration_result::Outcome as ReadConfigurationOutcome,
    ApplyOkxAccountConfigurationRequest as ApplyConfigurationRequest,
    ApplyOkxAccountConfigurationResult as ApplyConfigurationResult,
    GetOkxAccountConfigurationRequest as ReadConfigurationRequest,
    GetOkxAccountConfigurationResult as ReadConfigurationResult,
};

#[path = "venue/binance/mod.rs"]
pub mod binance;
#[path = "venue/bybit/mod.rs"]
pub mod bybit;
#[path = "venue/coinbase/mod.rs"]
pub mod coinbase;
#[path = "venue/gateio/mod.rs"]
pub mod gateio;
#[path = "venue/kraken/mod.rs"]
pub mod kraken;
#[path = "venue/kucoin/mod.rs"]
pub mod kucoin;
#[path = "venue/mexc/mod.rs"]
pub mod mexc;
#[path = "venue/okx/mod.rs"]
pub mod okx;

pub static VENUES: &[&dyn Venue] = &[
    &binance::VENUE,
    &bybit::VENUE,
    &coinbase::VENUE,
    &gateio::VENUE,
    &mexc::VENUE,
    &okx::VENUE,
    &kraken::VENUE,
    &kucoin::VENUE,
];

#[must_use]
pub fn venue(code: v1::ExiVenue) -> Option<&'static dyn Venue> {
    VENUES
        .iter()
        .copied()
        .find(|adapter| adapter.declaration().venue == code)
}

pub fn declarations() -> impl Iterator<Item = &'static VenueDeclaration> {
    VENUES.iter().map(|adapter| adapter.declaration())
}

#[must_use]
pub fn find_declaration(code: v1::ExiVenue) -> Option<&'static VenueDeclaration> {
    venue(code).map(|adapter| adapter.declaration())
}

#[must_use]
pub fn declaration(code: v1::ExiVenue) -> &'static VenueDeclaration {
    find_declaration(code).unwrap_or_else(|| panic!("venue {code:?} has no declaration"))
}

/// The client identity semantics of a declared venue and market.
///
/// An undeclared venue or market states [`v1::PlacementIdentitySemantics::Unspecified`].
#[must_use]
pub fn placement_identity_semantics(
    venue: v1::ExiVenue,
    market: v1::MarketType,
) -> v1::PlacementIdentitySemantics {
    find_declaration(venue)
        .and_then(|declaration| declaration.market(market))
        .map_or(v1::PlacementIdentitySemantics::Unspecified, |declared| {
            declared.placement_identity_semantics
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(deprecated)]
    fn every_market_declares_its_placement_identity_semantics() {
        for declaration in declarations() {
            for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
                let Some(declared) = declaration.market(market) else {
                    continue;
                };
                let expected = if (declaration.venue, market)
                    == (v1::ExiVenue::Coinbase, v1::MarketType::Futures)
                {
                    v1::PlacementIdentitySemantics::NonuniqueLabel
                } else {
                    v1::PlacementIdentitySemantics::UniqueClientId
                };
                assert_eq!(declared.placement_identity_semantics, expected);
                assert_eq!(
                    placement_identity_semantics(declaration.venue, market),
                    expected
                );
                assert_eq!(
                    exi_contract::placement_identity_semantics(declaration.venue, market),
                    expected,
                    "the deprecated contract view agrees with the declaration"
                );
            }
        }
        assert_eq!(
            placement_identity_semantics(v1::ExiVenue::Unspecified, v1::MarketType::Spot),
            v1::PlacementIdentitySemantics::Unspecified
        );
    }
}
