use exi_contract::v1;
use exi_contract::wire_decimal::WireDecimal;
use exi_contract::{validate_market_type, validate_venue, ContractValidationError};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

use crate::UnsequencedMarketEvent;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum VenueDecodeError {
    #[error("invalid raw venue frame contract: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("raw venue frame payload is empty")]
    EmptyPayload,
    #[error("raw venue frame connection epoch must be nonzero")]
    ZeroConnectionEpoch,
    #[error("raw venue frame receive timestamp must have RECEIVE meaning")]
    InvalidReceiveTimestamp,
    #[error("malformed venue frame: {0}")]
    MalformedFrame(&'static str),
    #[error("venue catalog has no instrument for subscription {0}")]
    CatalogSubscriptionMissing(String),
    #[error("venue frame is missing required field {0}")]
    MissingField(&'static str),
    #[error("venue frame field {field} has the wrong type; expected {expected}")]
    TypeMismatch {
        field: &'static str,
        expected: &'static str,
    },
    #[error("venue frame decimal {field} is invalid: {message}")]
    InvalidDecimal {
        field: &'static str,
        message: String,
    },
    #[error("venue channel is unsupported")]
    UnsupportedChannel,
    #[error("venue source sequence is invalid")]
    InvalidSourceSequence,
    #[error("venue integrity check {check} failed: expected {expected}, actual {actual}")]
    IntegrityCheckFailed {
        check: &'static str,
        expected: u32,
        actual: u32,
    },
    #[error("native book update is invalid: {0}")]
    BookIntegrity(String),
}

/// The bounded class of a refused frame, as `/metrics` labels it. It names the
/// kind of refusal, never the free-form error text, so one series stays one
/// class however many frames fail it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RefusalReason {
    Contract,
    EmptyPayload,
    ZeroConnectionEpoch,
    InvalidReceiveTimestamp,
    MalformedFrame,
    CatalogSubscriptionMissing,
    MissingField,
    TypeMismatch,
    InvalidDecimal,
    UnsupportedChannel,
    InvalidSourceSequence,
    IntegrityCheckFailed,
    BookIntegrity,
}

impl RefusalReason {
    /// Every reason, in the order the counters keep them.
    pub const ALL: [Self; 13] = [
        Self::Contract,
        Self::EmptyPayload,
        Self::ZeroConnectionEpoch,
        Self::InvalidReceiveTimestamp,
        Self::MalformedFrame,
        Self::CatalogSubscriptionMissing,
        Self::MissingField,
        Self::TypeMismatch,
        Self::InvalidDecimal,
        Self::UnsupportedChannel,
        Self::InvalidSourceSequence,
        Self::IntegrityCheckFailed,
        Self::BookIntegrity,
    ];

    /// The number of reasons a scope counts.
    pub const COUNT: usize = Self::ALL.len();

    /// The lowercase label `/metrics` gives this reason.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Contract => "contract",
            Self::EmptyPayload => "empty_payload",
            Self::ZeroConnectionEpoch => "zero_connection_epoch",
            Self::InvalidReceiveTimestamp => "invalid_receive_timestamp",
            Self::MalformedFrame => "malformed_frame",
            Self::CatalogSubscriptionMissing => "catalog_subscription_missing",
            Self::MissingField => "missing_field",
            Self::TypeMismatch => "type_mismatch",
            Self::InvalidDecimal => "invalid_decimal",
            Self::UnsupportedChannel => "unsupported_channel",
            Self::InvalidSourceSequence => "invalid_source_sequence",
            Self::IntegrityCheckFailed => "integrity_check_failed",
            Self::BookIntegrity => "book_integrity",
        }
    }

    /// This reason's place in a scope's counters.
    #[must_use]
    pub const fn index(self) -> usize {
        match self {
            Self::Contract => 0,
            Self::EmptyPayload => 1,
            Self::ZeroConnectionEpoch => 2,
            Self::InvalidReceiveTimestamp => 3,
            Self::MalformedFrame => 4,
            Self::CatalogSubscriptionMissing => 5,
            Self::MissingField => 6,
            Self::TypeMismatch => 7,
            Self::InvalidDecimal => 8,
            Self::UnsupportedChannel => 9,
            Self::InvalidSourceSequence => 10,
            Self::IntegrityCheckFailed => 11,
            Self::BookIntegrity => 12,
        }
    }
}

// Every entry of `ALL` must sit at the index `index()` gives it, so the
// order of `ALL` and the positions above cannot drift apart without a
// compile error. Adding a variant requires a new arm above, and this check
// then fails until `ALL` carries the variant at that position.
const _: () = {
    let mut index = 0;
    while index < RefusalReason::ALL.len() {
        assert!(RefusalReason::ALL[index].index() == index);
        index += 1;
    }
};

impl VenueDecodeError {
    /// The bounded class this refusal counts under.
    #[must_use]
    pub fn refusal_reason(&self) -> RefusalReason {
        match self {
            Self::Contract(_) => RefusalReason::Contract,
            Self::EmptyPayload => RefusalReason::EmptyPayload,
            Self::ZeroConnectionEpoch => RefusalReason::ZeroConnectionEpoch,
            Self::InvalidReceiveTimestamp => RefusalReason::InvalidReceiveTimestamp,
            Self::MalformedFrame(_) => RefusalReason::MalformedFrame,
            Self::CatalogSubscriptionMissing(_) => RefusalReason::CatalogSubscriptionMissing,
            Self::MissingField(_) => RefusalReason::MissingField,
            Self::TypeMismatch { .. } => RefusalReason::TypeMismatch,
            Self::InvalidDecimal { .. } => RefusalReason::InvalidDecimal,
            Self::UnsupportedChannel => RefusalReason::UnsupportedChannel,
            Self::InvalidSourceSequence => RefusalReason::InvalidSourceSequence,
            Self::IntegrityCheckFailed { .. } => RefusalReason::IntegrityCheckFailed,
            Self::BookIntegrity(_) => RefusalReason::BookIntegrity,
        }
    }
}

impl From<exi_contract::orderbook::BookUpdateError<WireDecimal, WireDecimal>> for VenueDecodeError {
    fn from(error: exi_contract::orderbook::BookUpdateError<WireDecimal, WireDecimal>) -> Self {
        Self::BookIntegrity(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_refusal_reason_keeps_its_counter_slot() {
        assert_eq!(RefusalReason::ALL.len(), RefusalReason::COUNT);
        for reason in RefusalReason::ALL {
            assert_eq!(
                RefusalReason::ALL[reason.index()],
                reason,
                "every reason indexes back to itself in ALL"
            );
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RawVenueFrame<'a> {
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    connection_epoch: u64,
    receive_timestamp: &'a v1::Timestamp,
    payload: &'a [u8],
}

impl<'a> RawVenueFrame<'a> {
    pub fn new(
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        connection_epoch: u64,
        receive_timestamp: &'a v1::Timestamp,
        payload: &'a [u8],
    ) -> Result<Self, VenueDecodeError> {
        validate_venue(venue as i32)?;
        validate_market_type(market_type as i32)?;
        if connection_epoch == 0 {
            return Err(VenueDecodeError::ZeroConnectionEpoch);
        }
        exi_contract::ValidateContract::validate_contract(receive_timestamp)?;
        if receive_timestamp.kind != v1::TimestampKind::Receive as i32 {
            return Err(VenueDecodeError::InvalidReceiveTimestamp);
        }
        if payload.is_empty() {
            return Err(VenueDecodeError::EmptyPayload);
        }
        Ok(Self {
            venue,
            market_type,
            connection_epoch,
            receive_timestamp,
            payload,
        })
    }

    #[must_use]
    pub const fn venue(&self) -> v1::ExiVenue {
        self.venue
    }

    #[must_use]
    pub const fn market_type(&self) -> v1::MarketType {
        self.market_type
    }

    #[must_use]
    pub const fn connection_epoch(&self) -> u64 {
        self.connection_epoch
    }

    #[must_use]
    pub const fn receive_timestamp(&self) -> &v1::Timestamp {
        self.receive_timestamp
    }

    #[must_use]
    pub const fn payload(&self) -> &[u8] {
        self.payload
    }
}

pub trait VenueFrameDecoder: Send {
    fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError>;

    /// Native checksum/projection decoders already own a ladder. The book
    /// service reads that owner instead of reconstructing a second mutable
    /// copy from its raw-feed projection. Stateless decoders declare absence.
    fn native_book(
        &self,
        _instrument: &v1::InstrumentIdentity,
    ) -> Result<NativeBook<'_>, VenueDecodeError> {
        Ok(NativeBook::NotMaintained)
    }

    /// Release native reconstruction state after acquisition removes its last
    /// depth interest. BBO or unrelated feeds do not keep a depth ladder alive.
    fn retain_feeds(&mut self, _active_feeds: &[v1::FeedKey]) {}

    /// A queued frame for an already retired topic must not recreate its
    /// native ladder after the acquisition demand edge removed it.
    fn retire_feed(&mut self, _feed: &v1::FeedKey) {}

    /// What a frame this decoder refused names, read from its envelope. Empty
    /// when the envelope does not say, and the failure is then the session's.
    fn frame_subjects(&self, _frame: RawVenueFrame<'_>) -> Vec<FrameSubject> {
        Vec::new()
    }

    /// Depth delta feeds whose chain the last decoded frame broke by a check
    /// the venue's sequences cannot show, such as a checksum. Their deltas
    /// were still returned; the relay reports the break.
    fn take_broken_chains(&mut self) -> Vec<v1::FeedKey> {
        Vec::new()
    }
}

/// The depth-delta products acquisition keeps active, per market and venue
/// symbol. A venue whose one delta stream serves several depth products labels
/// each delta once for every active product.
#[derive(Debug, Default)]
pub struct ActiveDeltaDepths(BTreeMap<i32, BTreeMap<String, BTreeSet<u32>>>);

impl ActiveDeltaDepths {
    pub fn retain(&mut self, venue: v1::ExiVenue, active_feeds: &[v1::FeedKey]) {
        self.0.clear();
        for feed in active_feeds {
            let Some(instrument) = &feed.instrument else {
                continue;
            };
            if instrument.venue != venue as i32 || feed.family != v1::EventFamily::DepthDelta as i32
            {
                continue;
            }
            if let Some(levels) = feed
                .parameters
                .as_ref()
                .and_then(|parameters| parameters.depth_levels)
            {
                self.0
                    .entry(instrument.market_type)
                    .or_default()
                    .entry(instrument.venue_symbol.clone())
                    .or_default()
                    .insert(levels);
            }
        }
    }

    pub fn levels(&self, market: v1::MarketType, venue_symbol: &str) -> Vec<u32> {
        self.0
            .get(&(market as i32))
            .and_then(|symbols| symbols.get(venue_symbol))
            .map(|levels| levels.iter().copied().collect())
            .unwrap_or_default()
    }
}

/// One instrument and family a frame names, in the feed key's own symbol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameSubject {
    pub venue_symbol: String,
    pub family: v1::EventFamily,
}

pub enum NativeBook<'a> {
    NotMaintained,
    AwaitingSnapshot,
    Current {
        levels: &'a exi_contract::orderbook::OrderBook<WireDecimal, WireDecimal>,
        point: &'a NativeBookPoint,
        retained_levels_per_side: Option<usize>,
    },
}

/// The native event actually applied to a ladder, independent of a finite raw
/// feed projection or EXI's own event sequence.
pub struct NativeBookPoint {
    pub connection_epoch: u64,
    pub venue_timestamps: Vec<v1::Timestamp>,
    pub venue_sequence: Option<u64>,
    pub received_at: v1::Timestamp,
}

impl NativeBookPoint {
    pub fn new(
        frame: &RawVenueFrame<'_>,
        timestamps: Vec<v1::Timestamp>,
        sequence: Option<u64>,
    ) -> Self {
        Self {
            connection_epoch: frame.connection_epoch(),
            venue_timestamps: timestamps,
            venue_sequence: sequence,
            received_at: *frame.receive_timestamp(),
        }
    }
}
