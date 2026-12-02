//! Private-stream continuity of one venue private source.
//!
//! A private event is a fact and is published the moment it decodes. Each
//! venue private source has its own coordinator: it assigns the source's
//! private sequence, stamps the envelope with the full account-wallet scope,
//! and holds exactly what the contract carries for that source — its stream
//! epoch, last private sequence, state, repair reason and problem. A source's
//! epoch, gap or failure never changes another source.
//!
//! Startup, a reconnect, a rejected frame and a venue-reported source-sequence
//! gap each start one bounded repair round of that source
//! ([`PrivateStreamState::Repairing`]). The round reads what the source covers
//! once; events arriving during it still apply.

use exi_contract::v1;
use exi_contract::ContractValidationError;
use thiserror::Error;

pub use exi_venues::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};

#[derive(Debug, Error)]
pub enum PrivateStreamError {
    #[error("private-stream account venue {actual} does not match expected venue {expected:?}")]
    WrongVenue { expected: v1::ExiVenue, actual: i32 },
    #[error("private-stream timestamp must be nonnegative")]
    InvalidTimestamp,
    #[error("private-stream sequence exhausted")]
    SequenceExhausted,
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

/// One venue fact to publish on a source: a decoded stream event, or a fact a
/// venue read or command reply returned.
#[derive(Debug, Clone)]
pub struct SourceFact {
    pub scope: v1::ExecutionAccountScope,
    pub market_type: i32,
    pub payload: v1::PrivateEventPayload,
    pub source_timestamp: Option<v1::Timestamp>,
    pub source_sequence: Option<u64>,
    pub venue_event_id: Option<String>,
    pub received_at_ms: i64,
}

/// Assigns one source's private sequence, tracks its epoch and holds its state.
#[derive(Debug, Clone)]
pub struct PrivateStreamCoordinator {
    account: v1::AccountIdentity,
    producer: v1::ProducerIdentity,
    scopes: Vec<v1::PrivateStreamScope>,
    stream_epoch: u64,
    next_private_sequence: u64,
    state: v1::PrivateStreamState,
    repair_reason: Option<v1::PrivateStreamRepairReason>,
    problem: Option<v1::Problem>,
}

impl PrivateStreamCoordinator {
    pub fn new(
        expected_venue: v1::ExiVenue,
        account: v1::AccountIdentity,
        producer: v1::ProducerIdentity,
        scopes: Vec<v1::PrivateStreamScope>,
    ) -> Result<Self, PrivateStreamError> {
        if account.venue != expected_venue as i32 {
            return Err(PrivateStreamError::WrongVenue {
                expected: expected_venue,
                actual: account.venue,
            });
        }
        Ok(Self {
            account,
            producer,
            scopes,
            stream_epoch: 0,
            next_private_sequence: 1,
            state: v1::PrivateStreamState::Connecting,
            repair_reason: None,
            problem: None,
        })
    }

    /// The source's worker started. The first start of this process repairs
    /// for its initial connect; a restarted worker opens a new epoch.
    pub fn start(
        &mut self,
        observed_at_ms: i64,
    ) -> Result<v1::PrivateStreamStatus, PrivateStreamError> {
        let reason = if self.stream_epoch == 0 {
            v1::PrivateStreamRepairReason::InitialConnect
        } else {
            v1::PrivateStreamRepairReason::Reconnect
        };
        self.advance_epoch();
        self.state = v1::PrivateStreamState::Repairing;
        self.repair_reason = Some(reason);
        self.problem = None;
        self.status(observed_at_ms)
    }

    /// A lost or venue-invalidated session. Events resume at private sequence 1
    /// of the replacement epoch.
    pub fn reconnect(
        &mut self,
        observed_at_ms: i64,
    ) -> Result<v1::PrivateStreamStatus, PrivateStreamError> {
        self.advance_epoch();
        self.state = v1::PrivateStreamState::Repairing;
        self.repair_reason = Some(v1::PrivateStreamRepairReason::Reconnect);
        self.status(observed_at_ms)
    }

    /// Marks the bounded repair round running. Repeating the call while a round
    /// is already running keeps the first reason: the round in flight is the
    /// one the status describes. The epoch is kept.
    pub fn begin_repair(
        &mut self,
        reason: v1::PrivateStreamRepairReason,
        problem: Option<v1::Problem>,
        observed_at_ms: i64,
    ) -> Result<v1::PrivateStreamStatus, PrivateStreamError> {
        if self.state != v1::PrivateStreamState::Repairing {
            self.state = v1::PrivateStreamState::Repairing;
            self.repair_reason = Some(reason);
        }
        if problem.is_some() {
            self.problem = problem;
        }
        self.status(observed_at_ms)
    }

    /// A completed correction of a connected source: its events are current.
    /// `problem` names what the round could not cover, such as one
    /// instrument's fills.
    pub fn complete_repair(
        &mut self,
        problem: Option<v1::Problem>,
        observed_at_ms: i64,
    ) -> Result<v1::PrivateStreamStatus, PrivateStreamError> {
        self.state = v1::PrivateStreamState::Current;
        self.repair_reason = None;
        self.problem = problem;
        self.status(observed_at_ms)
    }

    /// A failed repair round leaves the source degraded until a later round
    /// succeeds.
    pub fn fail_repair(
        &mut self,
        problem: v1::Problem,
        observed_at_ms: i64,
    ) -> Result<v1::PrivateStreamStatus, PrivateStreamError> {
        self.state = v1::PrivateStreamState::Degraded;
        self.repair_reason = None;
        self.problem = Some(problem);
        self.status(observed_at_ms)
    }

    /// The source stopped: its stream is closed, and the problem says why.
    pub fn closed(
        &mut self,
        problem: v1::Problem,
        observed_at_ms: i64,
    ) -> Result<v1::PrivateStreamStatus, PrivateStreamError> {
        self.state = v1::PrivateStreamState::Closed;
        self.repair_reason = None;
        self.problem = Some(problem);
        self.status(observed_at_ms)
    }

    #[must_use]
    pub const fn stream_epoch(&self) -> u64 {
        self.stream_epoch
    }

    #[must_use]
    pub const fn state(&self) -> v1::PrivateStreamState {
        self.state
    }

    pub fn status(
        &self,
        observed_at_ms: i64,
    ) -> Result<v1::PrivateStreamStatus, PrivateStreamError> {
        let last_private_sequence = self.next_private_sequence.checked_sub(1).filter(|v| *v > 0);
        Ok(v1::PrivateStreamStatus {
            account: Some(self.account.clone()),
            stream_epoch: self.stream_epoch,
            state: self.state as i32,
            last_private_sequence,
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)?),
            problem: self.problem.clone(),
            repair_reason: self.repair_reason.map(|reason| reason as i32),
            freshness: None,
            scopes: self.scopes.clone(),
        })
    }

    /// The envelope of one fact on this source, with the next private sequence.
    pub fn envelope(
        &mut self,
        fact: SourceFact,
    ) -> Result<v1::PrivateEventEnvelope, PrivateStreamError> {
        let sequence = self.next_private_sequence;
        let next = sequence
            .checked_add(1)
            .ok_or(PrivateStreamError::SequenceExhausted)?;
        let envelope = v1::PrivateEventEnvelope {
            market_type: fact.market_type,
            identity: Some(v1::PrivateEventIdentity {
                producer: Some(self.producer.clone()),
                stream_epoch: self.stream_epoch,
                private_sequence: sequence,
                source_sequence: fact.source_sequence,
                venue_event_id: fact.venue_event_id,
            }),
            source_timestamp: fact.source_timestamp,
            receive_timestamp: Some(timestamp(fact.received_at_ms, v1::TimestampKind::Receive)?),
            payload: Some(fact.payload),
            scope: Some(fact.scope),
            namespace: None,
            freshness: None,
        };
        self.next_private_sequence = next;
        Ok(envelope)
    }

    fn advance_epoch(&mut self) {
        self.stream_epoch = self.stream_epoch.saturating_add(1);
        self.next_private_sequence = 1;
    }
}

fn timestamp(epoch_ms: i64, kind: v1::TimestampKind) -> Result<v1::Timestamp, PrivateStreamError> {
    if epoch_ms < 0 {
        return Err(PrivateStreamError::InvalidTimestamp);
    }
    Ok(v1::Timestamp {
        epoch_value: epoch_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    })
}
