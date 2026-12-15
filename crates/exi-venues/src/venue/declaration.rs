//! What a venue cannot be asked, declared once per venue.
//!
//! A declaration is plain data: the facts the service needs before it can
//! talk to the venue, and the venue cannot publish. Endpoints, credential
//! names, which markets serve which operations, REST budgets, the paths of the
//! catalog and time reads, a page cap, and a few per-venue rules the shared
//! code reads as flags. Each field names the shared site it replaced.
//!
//! Wire facts stay in the contract crate, which is their single source: which
//! public families and depths a venue publishes (`public_matrix`,
//! `public_feed_support`), and which Kline intervals it serves with which
//! venue token. A declaration never restates them; the validator checks that
//! the two agree where both have a say.
//!
//! A fact the venue can be asked, an instrument's tick, step or status, is a
//! catalog fact refreshed on the venue's period, and is never declared.

use std::time::Duration;

use exi_contract::{public_matrix, v1, MAX_CLIENT_ORDER_ID_LENGTH};
use thiserror::Error;

use crate::config_types::VenueDefinition;
use crate::rest_authority::DecayingRateLimitDefinition;

pub struct VenueDeclaration {
    pub venue: v1::ExiVenue,
    /// The venue serves the released account-configuration extension.
    pub administration: bool,
    /// The neutral account-configuration READ/APPLY surface.
    pub account_configuration: bool,
    /// Credential environment names and production endpoint defaults.
    pub definition: VenueDefinition,
    pub markets: &'static [MarketDeclaration],
    /// The wallets the venue's execution serves. A call naming another wallet
    /// is refused as not declared before any venue contact.
    pub wallets: &'static [v1::WalletKind],
    /// The venue's REST rate limits.
    pub rest: RestRateDeclaration,
    /// Public subscription sharding.
    pub public_session_limit: PublicSessionLimit,
    /// Fixed or initial historical-page weight.
    pub historical_request_weight: u32,
    /// Bounded authenticated-history iteration.
    pub history_paging: super::paging::HistoryPaging,
    /// The largest venue-clock offset an exchange-time read accepts.
    pub clock_offset_tolerance_ms: i64,
    /// The venue only republishes a book snapshot on resubscribe, so a book
    /// integrity failure is recovered by subscribing that book's topic again.
    pub book_recovery_resubscribes: bool,
    /// The venue's public WebSocket servers accept permessage-deflate and
    /// compress what they send, so each public connection offers it. The
    /// comment at each declaration quotes the venue's answer.
    pub public_deflate: bool,
    /// The client order ids the venue accepts. The wire states the widest
    /// bound and charset every venue admits; a narrower venue states its own
    /// here, and the shared layer refuses a call carrying an id outside it
    /// before any venue contact.
    pub client_order_id: ClientOrderIdRule,
}

/// How many bytes of a client order id the venue accepts, and its character
/// rule. A venue's own client order ids are its fact; the contract knows
/// nothing narrower than the wire bound.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ClientOrderIdRule {
    pub max_bytes: Option<usize>,
    /// Use letters and digits only when no additional ASCII set is declared.
    pub alphanumeric_only: bool,
    /// ASCII punctuation accepted in addition to letters and digits.
    pub additional_ascii_characters: Option<&'static [u8]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientOrderIdViolation {
    TooLong,
    InvalidCharacter,
}

impl ClientOrderIdRule {
    pub const fn new(max_bytes: usize, alphanumeric_only: bool) -> Self {
        Self {
            max_bytes: Some(max_bytes),
            alphanumeric_only,
            additional_ascii_characters: None,
        }
    }

    pub const fn with_additional_ascii_characters(mut self, characters: &'static [u8]) -> Self {
        self.additional_ascii_characters = Some(characters);
        self
    }

    pub const fn wire_only() -> Self {
        Self {
            max_bytes: None,
            alphanumeric_only: false,
            additional_ascii_characters: None,
        }
    }

    /// Whether the venue accepts this value as a client order id: `validate`
    /// finds no violation. The shared layer refuses a command whose id the
    /// venue does not accept.
    #[must_use]
    pub fn accepts(&self, value: &str) -> bool {
        self.validate(value).is_ok()
    }

    /// Check the byte bound first, then the venue's narrower charset.
    pub fn validate(&self, value: &str) -> Result<(), ClientOrderIdViolation> {
        if self.max_bytes.is_some_and(|maximum| value.len() > maximum) {
            return Err(ClientOrderIdViolation::TooLong);
        }
        let valid_characters = match self.additional_ascii_characters {
            Some(additional) => value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || additional.contains(&byte)),
            None => {
                !self.alphanumeric_only || value.bytes().all(|byte| byte.is_ascii_alphanumeric())
            }
        };
        if !valid_characters {
            return Err(ClientOrderIdViolation::InvalidCharacter);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub enum SpotCommissionAssetRule {
    Received,
    Quote,
}

pub struct MarketDeclaration {
    pub market: v1::MarketType,
    /// Ordinary commission, excluding discount tokens. Instrument-specific
    /// fee assets, when published by the catalog, stay on its record.
    pub spot_commission_asset_rule: Option<SpotCommissionAssetRule>,
    /// The market's public surface is served without credentials.
    pub public: bool,
    /// The execution operations the market serves.
    pub operations: &'static [v1::ExecutionOperation],
    /// The catalog read.
    pub catalog: RestPath,
    /// How the catalog read is paged.
    pub catalog_paging: CatalogPaging,
    /// What one catalog page costs the venue.
    pub catalog_weight: u32,
    /// The exchange-time read.
    pub time: RestPath,
    /// What the exchange-time read costs the venue.
    pub time_weight: u32,
    /// The most candles one historical page may ask for, when the venue caps
    /// it below the caller's page size.
    pub kline_page_cap: Option<u32>,
    /// How many of the most recent candles of each interval the venue's
    /// history serves, when it serves fewer than all.
    pub kline_retention_candles: Option<u32>,
    /// The oldest fills the venue's fills-history read still serves, where
    /// its documentation states a boundary. Absent where it states none;
    /// the recovery guard then never claims one.
    pub fills_history_retention: Option<FillsHistoryRetention>,
    /// The selected API's client identity semantics for a placement.
    pub placement_identity_semantics: v1::PlacementIdentitySemantics,
    /// How the venue sequences its depth stream.
    pub depth: DepthSequence,
}

/// The fills-history retention a venue documents for the endpoint EXI reads,
/// in the venue's own unit.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FillsHistoryRetention {
    /// A fixed window before now, in days.
    Days(u32),
    /// Calendar months before now, as the venue states them.
    CalendarMonths(u16),
}

impl FillsHistoryRetention {
    /// The first millisecond the venue still serves, against a window that
    /// ends at `now_ms`. `None` when the arithmetic leaves the representable
    /// calendar; no boundary is then claimed.
    pub fn boundary_ms(&self, now_ms: i64) -> Option<i64> {
        match self {
            FillsHistoryRetention::Days(days) => now_ms
                .checked_sub(i64::from(*days).checked_mul(86_400_000)?)
                .map(|boundary| boundary.max(0)),
            FillsHistoryRetention::CalendarMonths(months) => {
                calendar_months_before(now_ms, *months)
            }
        }
    }
}

/// The instant `months` calendar months before `now_ms`, with the day
/// clamped to the month's end when the date does not exist. `None` when the
/// arithmetic leaves the representable calendar or the millisecond range.
pub fn calendar_months_before(now_ms: i64, months: u16) -> Option<i64> {
    let instant = time::OffsetDateTime::from_unix_timestamp(now_ms / 1000).ok()?;
    let total = instant
        .year()
        .checked_mul(12)?
        .checked_add(instant.month() as i32 - 1)?
        .checked_sub(i32::from(months))?;
    let month = time::Month::try_from(u8::try_from(total.rem_euclid(12) + 1).ok()?).ok()?;
    let mut day = instant.day();
    let date = loop {
        match time::Date::from_calendar_date(total.div_euclid(12), month, day) {
            Ok(date) => break date,
            Err(_) if day > 1 => day -= 1,
            Err(_) => return None,
        }
    };
    instant
        .replace_date(date)
        .unix_timestamp()
        .checked_mul(1000)?
        .checked_add(now_ms.rem_euclid(1000))
}

/// How a venue pages its catalog: one body, or a cursor the venue returns in
/// each page and the reader appends as a query parameter until the venue ends
/// the listing. A repeated cursor is an ingress failure.
#[derive(Clone, Copy)]
pub enum CatalogPaging {
    Single,
    Cursor { parameter: &'static str },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicSessionLimit {
    Topics(usize),
    ArgumentChars(usize),
}

#[derive(Clone, Copy)]
pub struct RestPath {
    pub path: &'static str,
    pub query: Option<&'static str>,
}

impl RestPath {
    pub const fn new(path: &'static str) -> Self {
        Self { path, query: None }
    }

    pub const fn with_query(path: &'static str, query: &'static str) -> Self {
        Self {
            path,
            query: Some(query),
        }
    }
}

/// How the venue's depth stream sequences relate, read by the relay's gap
/// check and by the book. When a depth delta whose last source sequence does
/// not pass the last applied one is stale: not a gap, and not applied.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StaleDeltaRule {
    Never,
    /// Only until the connection has applied its first delta.
    BeforeFirstDelta,
    Always,
}

pub use exi_contract::DepthSequenceScope as DepthContinuity;

#[derive(Clone, Copy)]
pub struct DepthSequence {
    pub continuity: DepthContinuity,
    pub stale_delta: StaleDeltaRule,
    /// A backwards sequence move that both prior watermarks agree on is the
    /// venue's declared reset, not a gap.
    pub declared_reset_on_backwards: bool,
    /// The venue sends its WebSocket snapshots on a stream of their own, in
    /// no order with its deltas. A snapshot then opens a broken delta chain
    /// but never moves a continuous one.
    pub snapshots_on_own_stream: bool,
}

impl DepthSequence {
    pub const PLAIN: Self = Self {
        continuity: DepthContinuity::InstrumentSequence,
        stale_delta: StaleDeltaRule::Never,
        declared_reset_on_backwards: false,
        snapshots_on_own_stream: false,
    };
}

#[derive(Clone, Copy)]
pub struct RestRateDeclaration {
    /// Whether a native quota is established. Local accounting capacities are
    /// never published as native limits when this is false.
    pub native_limit_published: bool,
    pub shared_capacity: u32,
    pub spot_capacity: u32,
    pub futures_capacity: u32,
    pub window: Duration,
    pub decaying: [Option<DecayingRateLimitDefinition>; 3],
}

impl RestRateDeclaration {
    pub const fn fixed(capacity: u32, window: Duration) -> Self {
        Self {
            native_limit_published: true,
            shared_capacity: capacity,
            spot_capacity: capacity,
            futures_capacity: capacity,
            window,
            decaying: [None, None, None],
        }
    }
}

impl VenueDeclaration {
    #[must_use]
    pub fn market(&self, market: v1::MarketType) -> Option<&'static MarketDeclaration> {
        self.markets.iter().find(|entry| entry.market == market)
    }

    /// The markets that serve at least one execution operation.
    pub fn execution_markets(&self) -> impl Iterator<Item = &'static MarketDeclaration> {
        self.markets
            .iter()
            .filter(|entry| !entry.operations.is_empty())
    }

    pub fn public_markets(&self) -> impl Iterator<Item = v1::MarketType> + '_ {
        self.markets
            .iter()
            .filter(|entry| entry.public)
            .map(|entry| entry.market)
    }

    #[must_use]
    pub fn supports_operation(
        &self,
        market: v1::MarketType,
        operation: v1::ExecutionOperation,
    ) -> bool {
        self.market(market)
            .is_some_and(|entry| entry.operations.contains(&operation))
    }
}

/// A declaration the service refuses to serve from.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("venue {venue:?} declaration: {detail}")]
pub struct DeclarationError {
    pub venue: v1::ExiVenue,
    pub detail: String,
}

fn refuse(venue: v1::ExiVenue, detail: impl Into<String>) -> DeclarationError {
    DeclarationError {
        venue,
        detail: detail.into(),
    }
}

fn validate_placement_identity_semantics(
    venue: v1::ExiVenue,
    label: &str,
    semantics: v1::PlacementIdentitySemantics,
) -> Result<(), DeclarationError> {
    if semantics == v1::PlacementIdentitySemantics::Unspecified {
        return Err(refuse(
            venue,
            format!("{label} declares no placement identity semantics"),
        ));
    }
    Ok(())
}

/// Every rule a declaration must pass before EXI binds a listener.
///
/// Incompleteness is what this catches, not incorrectness: a wrong endpoint
/// string is a live verification's finding, not the validator's.
pub fn validate(declared: &[&'static VenueDeclaration]) -> Result<(), DeclarationError> {
    for (index, declaration) in declared.iter().enumerate() {
        let venue = declaration.venue;
        if venue == v1::ExiVenue::Unspecified {
            return Err(refuse(venue, "declares the unspecified venue"));
        }
        if declared[..index].iter().any(|other| other.venue == venue) {
            return Err(refuse(venue, "declared twice"));
        }
        if declaration.markets.is_empty() {
            return Err(refuse(venue, "declares no market"));
        }
        if matches!(
            declaration.public_session_limit,
            PublicSessionLimit::Topics(0) | PublicSessionLimit::ArgumentChars(0)
        ) {
            return Err(refuse(venue, "public session limit is zero"));
        }
        if let Some(maximum) = declaration.client_order_id.max_bytes {
            if maximum == 0 {
                return Err(refuse(venue, "client order id bound is zero"));
            }
            if maximum > MAX_CLIENT_ORDER_ID_LENGTH {
                return Err(refuse(
                    venue,
                    format!("client order id bound {maximum} is above the {MAX_CLIENT_ORDER_ID_LENGTH}-byte wire bound"),
                ));
            }
        }
        for (market_index, market) in declaration.markets.iter().enumerate() {
            let label = format!("{:?}", market.market);
            if market.market == v1::MarketType::Unspecified {
                return Err(refuse(venue, "declares the unspecified market"));
            }
            if market.depth.continuity
                != exi_contract::public_depth_sequence_scope(venue, market.market)
            {
                return Err(refuse(
                    venue,
                    format!("{label} depth sequence scope disagrees with the contract"),
                ));
            }
            if declaration.markets[..market_index]
                .iter()
                .any(|other| other.market == market.market)
            {
                return Err(refuse(venue, format!("{label} declared twice")));
            }
            if !market.public && market.operations.is_empty() {
                return Err(refuse(
                    venue,
                    format!("{label} is neither public nor served by any operation"),
                ));
            }
            for path in [market.catalog.path, market.time.path] {
                if !path.starts_with('/') {
                    return Err(refuse(
                        venue,
                        format!("{label} REST path {path:?} is not absolute"),
                    ));
                }
            }
            if market.catalog_weight == 0 {
                return Err(refuse(venue, format!("{label} catalog read costs nothing")));
            }
            if market.time_weight == 0 {
                return Err(refuse(
                    venue,
                    format!("{label} exchange-time read costs nothing"),
                ));
            }
            if market.kline_page_cap == Some(0) {
                return Err(refuse(venue, format!("{label} Kline page cap is zero")));
            }
            if market.kline_retention_candles == Some(0) {
                return Err(refuse(venue, format!("{label} Kline retention is zero")));
            }
            if let Some(retention) = market.fills_history_retention {
                let empty = match retention {
                    FillsHistoryRetention::Days(days) => days == 0,
                    FillsHistoryRetention::CalendarMonths(months) => months == 0,
                };
                if empty || retention.boundary_ms(0).is_none() {
                    return Err(refuse(
                        venue,
                        format!("{label} fills-history retention is empty or leaves the calendar"),
                    ));
                }
            }
            validate_placement_identity_semantics(
                venue,
                &label,
                market.placement_identity_semantics,
            )?;
            if let CatalogPaging::Cursor { parameter } = market.catalog_paging {
                if parameter.is_empty() {
                    return Err(refuse(
                        venue,
                        format!("{label} catalog paging names no parameter"),
                    ));
                }
            }
            let contract_families = public_matrix::supported_families(venue, market.market);
            if market.public == contract_families.is_empty() {
                return Err(refuse(
                    venue,
                    format!(
                        "{label} is declared public={} but the contract lists {} public families",
                        market.public,
                        contract_families.len()
                    ),
                ));
            }
        }
        if declaration.rest.window.is_zero() {
            return Err(refuse(venue, "REST budget window is zero"));
        }
        if declaration.clock_offset_tolerance_ms <= 0 {
            return Err(refuse(venue, "clock offset tolerance is not positive"));
        }
    }
    // Configuration dispatch selects the requested venue and account; several
    // declarations can serve it without a first-owner choice.
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unspecified_placement_identity_semantics_are_refused() {
        let error = validate_placement_identity_semantics(
            v1::ExiVenue::Binance,
            "Spot",
            v1::PlacementIdentitySemantics::Unspecified,
        )
        .expect_err("an unspecified semantics value is refused");
        assert_eq!(
            error.detail,
            "Spot declares no placement identity semantics"
        );
        validate_placement_identity_semantics(
            v1::ExiVenue::Binance,
            "Spot",
            v1::PlacementIdentitySemantics::UniqueClientId,
        )
        .expect("a stated semantics value is accepted");
    }

    // A day boundary subtracts a fixed window, clamped at the epoch; a
    // month boundary keeps the calendar, clamping the day when the target
    // month lacks it and carrying the window end's sub-second part.
    #[test]
    fn fills_history_retention_names_the_first_served_millisecond() {
        let days = FillsHistoryRetention::Days(7);
        assert_eq!(
            days.boundary_ms(1_700_000_365_000),
            Some(1_700_000_365_000 - 7 * 86_400_000)
        );
        assert_eq!(days.boundary_ms(86_400_000), Some(0));
        let months = FillsHistoryRetention::CalendarMonths(3);
        // 2023-03-31T00:00:00.500Z minus three calendar months is
        // 2022-12-31T00:00:00.500Z.
        assert_eq!(
            months.boundary_ms(1_680_220_800_500),
            Some(1_672_444_800_500)
        );
        // One calendar month back from 2023-03-31 clamps to February's end.
        let february = FillsHistoryRetention::CalendarMonths(1);
        assert_eq!(
            february.boundary_ms(1_680_220_800_000),
            Some(1_677_542_400_000)
        );
    }
}
