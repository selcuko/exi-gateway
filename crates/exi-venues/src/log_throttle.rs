//! A rate limiter for a log line a caller can provoke in bulk. Each
//! `LogThrottle` instance owns one interval and one suppressed count
//! since its last admission. A caller may hold one instance per scope it
//! throttles or share one instance process-wide; either way, the instance
//! admits at most one line per interval and counts the events it
//! suppresses toward the next admitted line. The tail counted after the
//! last emitted line goes unreported if events stop before the next
//! interval.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::rest_authority::process_elapsed_millis;

/// Allocation-free, lock-free gate for per-event logs: at most one line
/// per interval, carrying the count it stands for. The count totals every
/// event this instance suppressed since its last admission. The tail
/// counted after the last emitted line goes unreported if events stop
/// before the next interval.
#[derive(Debug)]
pub struct LogThrottle {
    interval_millis: u64,
    next_millis: AtomicU64,
    suppressed: AtomicU64,
}

impl LogThrottle {
    pub const fn new(interval_millis: u64) -> Self {
        Self {
            interval_millis,
            next_millis: AtomicU64::new(0),
            suppressed: AtomicU64::new(0),
        }
    }

    /// `Some(suppressed)` when the caller should emit its line now, where
    /// `suppressed` counts the events this instance suppressed since its
    /// last admission. `None` when the caller should suppress its line and
    /// count the event toward the next admitted line.
    pub fn admit(&self) -> Option<u64> {
        self.admit_at(process_elapsed_millis())
    }

    /// [`Self::admit`] at a stated millisecond. The caller that reads a clock
    /// passes its own; a test passes a made-up one.
    pub fn admit_at(&self, now: u64) -> Option<u64> {
        let next = self.next_millis.load(Ordering::Relaxed);
        if now < next
            || self
                .next_millis
                .compare_exchange(
                    next,
                    now.saturating_add(self.interval_millis),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_err()
        {
            self.suppressed.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        Some(self.suppressed.swap(0, Ordering::Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_line_per_interval_carries_the_count_it_stands_for() {
        let throttle = LogThrottle::new(30_000);
        assert_eq!(
            throttle.admit_at(1_000),
            Some(0),
            "the first event is logged"
        );
        assert_eq!(throttle.admit_at(1_001), None);
        assert_eq!(throttle.admit_at(30_999), None);
        assert_eq!(
            throttle.admit_at(31_000),
            Some(2),
            "the next line reports the two it suppressed"
        );
        assert_eq!(throttle.admit_at(31_001), None);
        assert_eq!(throttle.admit_at(61_000), Some(1));
    }
}
