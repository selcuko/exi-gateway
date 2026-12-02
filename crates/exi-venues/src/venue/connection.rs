use std::time::Duration;
use thiserror::Error;

pub const DEFAULT_RECONNECT_CAP_MS: u64 = 30_000;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ReconnectPolicyError {
    #[error("reconnect floor must be nonzero")]
    ZeroFloor,
    #[error("reconnect cap must be greater than or equal to its floor")]
    CapBelowFloor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconnectPolicy {
    floor_ms: u64,
    cap_ms: u64,
}

impl ReconnectPolicy {
    pub fn new(floor_ms: u64, cap_ms: u64) -> Result<Self, ReconnectPolicyError> {
        if floor_ms == 0 {
            return Err(ReconnectPolicyError::ZeroFloor);
        }
        if cap_ms < floor_ms {
            return Err(ReconnectPolicyError::CapBelowFloor);
        }
        Ok(Self { floor_ms, cap_ms })
    }

    #[must_use]
    pub fn base_delay(self, iteration: u32) -> Duration {
        let multiplier = 1_u64 << iteration.min(8);
        Duration::from_millis(self.floor_ms.saturating_mul(multiplier).min(self.cap_ms))
    }

    #[must_use]
    pub fn delay_with_entropy(self, iteration: u32, entropy: u64) -> Duration {
        let base_ms = self.base_delay(iteration).as_millis() as u64;
        let lower_ms = base_ms / 2;
        let span = base_ms - lower_ms;
        let jitter_ms = if span == 0 { 0 } else { entropy % (span + 1) };
        Duration::from_millis(lower_ms + jitter_ms)
    }
}

#[must_use]
pub fn reconnect_delay(floor_ms: u64, iteration: u32, entropy: u64) -> Duration {
    ReconnectPolicy::new(floor_ms, DEFAULT_RECONNECT_CAP_MS)
        .expect("the default reconnect cap exceeds every configured reconnect floor")
        .delay_with_entropy(iteration, entropy)
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ConnectionEpochError {
    #[error("connection epoch must start above zero")]
    ZeroEpoch,
    #[error("connection epoch space exhausted")]
    Exhausted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionEpoch(u64);

impl ConnectionEpoch {
    pub fn new(epoch: u64) -> Result<Self, ConnectionEpochError> {
        if epoch == 0 {
            return Err(ConnectionEpochError::ZeroEpoch);
        }
        Ok(Self(epoch))
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    pub fn reconnect(&mut self) -> Result<u64, ConnectionEpochError> {
        self.0 = self
            .0
            .checked_add(1)
            .ok_or(ConnectionEpochError::Exhausted)?;
        Ok(self.0)
    }
}
