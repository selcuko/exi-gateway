use crate::{MarketStreamError, UnsequencedMarketEvent};
use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};
use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum VenueEventDraftError {
    #[error("invalid normalized venue event contract: {0}")]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    MarketStream(#[from] MarketStreamError),
    #[error("connection epoch must be nonzero")]
    ZeroConnectionEpoch,
    #[error("source sequence values must be nonzero and ordered")]
    InvalidSourceSequence,
    #[error("source timestamp list cannot contain producer timestamps")]
    InvalidSourceTimestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceSequence {
    pub first: u64,
    pub last: u64,
    pub previous: Option<u64>,
}

impl SourceSequence {
    pub fn new(first: u64, last: u64, previous: Option<u64>) -> Result<Self, VenueEventDraftError> {
        if first == 0 || last < first || previous == Some(0) {
            return Err(VenueEventDraftError::InvalidSourceSequence);
        }
        Ok(Self {
            first,
            last,
            previous,
        })
    }

    pub fn new_inclusive_zero(
        first: u64,
        last: u64,
        previous: Option<u64>,
    ) -> Result<Self, VenueEventDraftError> {
        if last < first {
            return Err(VenueEventDraftError::InvalidSourceSequence);
        }
        Ok(Self {
            first,
            last,
            previous,
        })
    }
}

pub struct VenueEventDraft {
    event: v1::NormalizedMarketEvent,
}

impl VenueEventDraft {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        feed_key: v1::FeedKey,
        source_kind: v1::SourceKind,
        source_channel: Option<v1::SourceChannel>,
        connection_epoch: u64,
        receive_timestamp: v1::Timestamp,
        payload: v1::NormalizedEventPayload,
    ) -> Result<Self, VenueEventDraftError> {
        payload.validate_contract()?;
        receive_timestamp.validate_contract()?;
        if connection_epoch == 0 {
            return Err(VenueEventDraftError::ZeroConnectionEpoch);
        }
        if receive_timestamp.kind != v1::TimestampKind::Receive as i32 {
            return Err(VenueEventDraftError::InvalidSourceTimestamp);
        }
        if source_kind == v1::SourceKind::Unspecified
            || source_channel == Some(v1::SourceChannel::Unspecified)
        {
            return Err(ContractValidationError::InvalidEnum {
                field: "venue_event_draft.source",
                value: 0,
            }
            .into());
        }
        Ok(Self {
            event: v1::NormalizedMarketEvent {
                identity: None,
                feed_key: Some(feed_key),
                conflation: None,
                source_kind: source_kind as i32,
                source_channel: source_channel.map(|channel| channel as i32),
                connection_epoch,
                source_sequence_first: None,
                source_sequence_last: None,
                source_sequence_previous: None,
                source_timestamps: Vec::new(),
                receive_timestamp: Some(receive_timestamp),
                payload: Some(payload),
            },
        })
    }

    #[must_use]
    pub fn with_source_sequence(mut self, sequence: SourceSequence) -> Self {
        self.event.source_sequence_first = Some(sequence.first);
        self.event.source_sequence_last = Some(sequence.last);
        self.event.source_sequence_previous = sequence.previous;
        self
    }

    pub fn with_source_timestamp(
        mut self,
        timestamp: v1::Timestamp,
    ) -> Result<Self, VenueEventDraftError> {
        timestamp.validate_contract()?;
        if timestamp.kind == v1::TimestampKind::Producer as i32 {
            return Err(VenueEventDraftError::InvalidSourceTimestamp);
        }
        self.event.source_timestamps.push(timestamp);
        Ok(self)
    }

    pub fn build(self) -> Result<UnsequencedMarketEvent, VenueEventDraftError> {
        Ok(UnsequencedMarketEvent::new(self.event)?)
    }
}
