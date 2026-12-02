use exi_contract::v1;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ExiClockError {
    #[error("system clock is before the Unix epoch")]
    BeforeEpoch,
    #[error("system timestamp exceeds the EXI wire range")]
    OutOfRange,
}

/// Where a schedule reads the time since the Unix epoch.
#[derive(Clone, Copy, Debug)]
pub enum WallClock {
    /// The system clock, read on every call.
    System,
    /// `epoch` at the Tokio instant `at`, plus the Tokio time elapsed since.
    /// Under a paused Tokio clock, wall time and Tokio's monotonic time move
    /// together.
    Stated {
        epoch: Duration,
        at: tokio::time::Instant,
    },
}

impl WallClock {
    pub fn since_epoch(self) -> Result<Duration, ExiClockError> {
        match self {
            Self::System => elapsed_now(),
            Self::Stated { epoch, at } => epoch
                .checked_add(at.elapsed())
                .ok_or(ExiClockError::OutOfRange),
        }
    }

    /// Milliseconds since the Unix epoch.
    pub fn epoch_ms(self) -> Result<i64, ExiClockError> {
        i64::try_from(self.since_epoch()?.as_millis()).map_err(|_| ExiClockError::OutOfRange)
    }

    /// A receive timestamp for a frame read now.
    pub fn receive_timestamp(self) -> Result<v1::Timestamp, ExiClockError> {
        let nanoseconds =
            i64::try_from(self.since_epoch()?.as_nanos()).map_err(|_| ExiClockError::OutOfRange)?;
        Ok(v1::Timestamp {
            epoch_value: nanoseconds,
            unit: v1::TimeUnit::Nanoseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        })
    }
}

pub fn receive_timestamp_now() -> Result<v1::Timestamp, ExiClockError> {
    WallClock::System.receive_timestamp()
}

pub fn producer_timestamp_now() -> Result<v1::Timestamp, ExiClockError> {
    let microseconds =
        i64::try_from(elapsed_now()?.as_micros()).map_err(|_| ExiClockError::OutOfRange)?;
    Ok(v1::Timestamp {
        epoch_value: microseconds,
        unit: v1::TimeUnit::Microseconds as i32,
        kind: v1::TimestampKind::Producer as i32,
    })
}

/// Wall-clock epoch milliseconds. Safety-gate freshness must anchor here, not on
/// a monotonic `Instant`: a VM suspend (Mac sleep) freezes the monotonic clock so
/// a stale snapshot keeps reading fresh, whereas the wall clock resyncs forward on
/// resume and correctly ages the snapshot out.
pub fn epoch_ms_now() -> Result<i64, ExiClockError> {
    WallClock::System.epoch_ms()
}

fn elapsed_now() -> Result<Duration, ExiClockError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ExiClockError::BeforeEpoch)
}

pub fn timestamp_scalar(timestamp: &v1::Timestamp) -> i128 {
    let multiplier = match v1::TimeUnit::try_from(timestamp.unit)
        .expect("validated timestamp has a known unit")
    {
        v1::TimeUnit::Nanoseconds => 1,
        v1::TimeUnit::Microseconds => 1_000,
        v1::TimeUnit::Milliseconds => 1_000_000,
        v1::TimeUnit::Seconds => 1_000_000_000,
        v1::TimeUnit::Unspecified => unreachable!("validated timestamp unit is nonzero"),
    };
    i128::from(timestamp.epoch_value) * multiplier
}
