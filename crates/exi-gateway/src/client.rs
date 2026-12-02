use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

pub(crate) use exi_venues::client_id::{normalize_client_id, NEUTRAL_CLIENT_ID};
pub(crate) use exi_venues::venue::language::CallScope;

#[derive(Debug, Clone, PartialEq)]
pub struct ExiClient {
    client_id: Arc<str>,
    deadline: Option<Instant>,
}

impl ExiClient {
    #[must_use]
    pub(crate) fn neutral() -> Self {
        Self {
            client_id: Arc::from(NEUTRAL_CLIENT_ID),
            deadline: None,
        }
    }

    #[must_use]
    pub fn new(client_id: &str) -> Self {
        Self {
            client_id: Arc::from(normalize_client_id(client_id)),
            deadline: None,
        }
    }

    #[must_use]
    pub(crate) fn with_deadline(self, deadline: Option<Instant>) -> Self {
        Self { deadline, ..self }
    }

    #[must_use]
    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    #[must_use]
    pub(crate) const fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    #[must_use]
    pub(crate) fn scope(&self) -> CallScope<'_> {
        CallScope::new(&self.client_id, self.deadline)
    }
}

/// gRPC wire timeout: decimal digits followed by a unit (`H`, `M`, `S`, `m`, `u`, `n`).
pub(crate) fn grpc_timeout_budget(value: &str) -> Option<Duration> {
    let unit = value.chars().last()?;
    let amount: u64 = value.get(..value.len() - unit.len_utf8())?.parse().ok()?;
    match unit {
        'H' => amount.checked_mul(3_600).map(Duration::from_secs),
        'M' => amount.checked_mul(60).map(Duration::from_secs),
        'S' => Some(Duration::from_secs(amount)),
        'm' => Some(Duration::from_millis(amount)),
        'u' => Some(Duration::from_micros(amount)),
        'n' => Some(Duration::from_nanos(amount)),
        _ => None,
    }
}
