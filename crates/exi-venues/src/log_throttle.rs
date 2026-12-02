//! One process-wide rate limiter for a log line a venue can provoke in bulk.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::rest_authority::process_elapsed_millis;

/// Allocation-free, lock-free gate for per-event logs: at most one line per
/// interval, carrying the count it stands for. The tail counted after the last
/// emitted line goes unreported if events stop before the next interval.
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

    /// `Some(suppressed)` when the caller should emit its line now.
    pub fn admit(&self) -> Option<u64> {
        let now = process_elapsed_millis();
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
