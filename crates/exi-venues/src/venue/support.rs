//! Venue support, read from the declarations.
//!
//! Nothing here is a table of its own: every market and operation a venue
//! serves comes from that venue's `declaration.rs`.

use exi_contract::{v1, EXI_VENUE_VALUES};

use crate::venue::declaration::VenueDeclaration;
use crate::venue_registry::declaration;

/// Contract venue label, absent for the unspecified venue.
#[must_use]
pub const fn venue_token(venue: v1::ExiVenue) -> Option<&'static str> {
    match venue {
        v1::ExiVenue::Unspecified => None,
        venue => Some(exi_contract::venue_label(venue)),
    }
}

pub fn concrete_venues() -> impl Iterator<Item = v1::ExiVenue> {
    EXI_VENUE_VALUES.iter().map(|value| {
        v1::ExiVenue::try_from(*value).expect("generated concrete venue value must remain valid")
    })
}

/// The declared support of one compiled venue.
#[must_use]
pub fn adapter_support(venue: v1::ExiVenue) -> &'static VenueDeclaration {
    declaration(venue)
}

#[must_use]
pub fn supports_operation(
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    operation: v1::ExecutionOperation,
) -> bool {
    declaration(venue).supports_operation(market_type, operation)
}
