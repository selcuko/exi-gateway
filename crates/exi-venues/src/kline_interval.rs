//! Canonical chart Kline intervals and their boundary arithmetic.

/// Canonical Kline boundary arithmetic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KlineIntervalBoundary {
    /// One fixed positive duration in milliseconds.
    Fixed {
        /// Exact positive interval duration.
        duration_ms: i64,
    },
    /// One calendar-relative interval whose venue adapter owns alignment.
    Calendar {
        /// Canonical calendar unit.
        unit: &'static str,
        /// Positive count of calendar units.
        count: u32,
    },
}

impl KlineIntervalBoundary {
    /// The duration of a fixed interval; `None` for a calendar interval.
    #[must_use]
    pub const fn fixed_duration_ms(self) -> Option<i64> {
        match self {
            Self::Fixed { duration_ms } => Some(duration_ms),
            Self::Calendar { .. } => None,
        }
    }
}

/// Metadata for one canonical chart interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KlineIntervalMetadata {
    /// Canonical interval token.
    pub token: &'static str,
    /// Fixed or calendar boundary arithmetic.
    pub boundary: KlineIntervalBoundary,
}

/// All canonical chart interval identities.
pub const KLINE_CANONICAL_INTERVALS: [KlineIntervalMetadata; 17] = [
    KlineIntervalMetadata {
        token: "1s",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 1000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "1m",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 60000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "3m",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 180000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "5m",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 300000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "15m",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 900000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "30m",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 1800000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "1h",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 3600000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "2h",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 7200000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "4h",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 14400000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "6h",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 21600000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "8h",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 28800000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "12h",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 43200000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "1d",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 86400000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "3d",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 259200000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "1w",
        boundary: KlineIntervalBoundary::Calendar {
            unit: "week",
            count: 1_u32,
        },
    },
    KlineIntervalMetadata {
        token: "15d",
        boundary: KlineIntervalBoundary::Fixed {
            duration_ms: 1296000000_i64,
        },
    },
    KlineIntervalMetadata {
        token: "1M",
        boundary: KlineIntervalBoundary::Calendar {
            unit: "month",
            count: 1_u32,
        },
    },
];

/// Resolve one input to its canonical chart interval metadata.
#[must_use]
pub fn canonical_chart_kline_interval(interval: &str) -> Option<KlineIntervalMetadata> {
    KLINE_CANONICAL_INTERVALS
        .iter()
        .copied()
        .find(|candidate| candidate.token == interval)
}
