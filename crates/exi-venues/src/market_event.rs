use exi_contract::{v1, ContractValidationError, ValidateContract};
use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum MarketStreamError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error("normalized event already has an EXI identity")]
    AlreadySequenced,
    #[error("subscriber-specific conflation cannot be set before fanout")]
    PreFanoutConflation,
    #[error("market-stream sequence state lock was poisoned")]
    LockPoisoned,
    #[error("feed-sequence space is exhausted for {feed_key:?}")]
    FeedSequenceExhausted { feed_key: Box<v1::FeedKey> },
    #[error("events do not share one producer and feed-key namespace")]
    SequenceNamespaceMismatch,
    #[error("feed sequences are not contiguous: expected {expected}, received {received}")]
    NonContiguousSequence { expected: u64, received: u64 },
    #[error("event conflation does not exactly cover the subscriber's skipped range")]
    CursorConflationMismatch,
}

#[derive(Debug)]
pub struct UnsequencedMarketEvent {
    event: v1::NormalizedMarketEvent,
}

impl UnsequencedMarketEvent {
    pub fn new(event: v1::NormalizedMarketEvent) -> Result<Self, MarketStreamError> {
        if event.identity.is_some() {
            return Err(MarketStreamError::AlreadySequenced);
        }
        if event.conflation.is_some() {
            return Err(MarketStreamError::PreFanoutConflation);
        }
        event
            .feed_key
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "normalized_market_event.feed_key",
            })?
            .validate_contract()?;
        Ok(Self { event })
    }

    #[must_use]
    pub fn contract(&self) -> &v1::NormalizedMarketEvent {
        &self.event
    }

    #[must_use]
    pub fn into_contract(self) -> v1::NormalizedMarketEvent {
        self.event
    }
}
