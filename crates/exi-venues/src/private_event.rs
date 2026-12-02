use exi_contract::v1;

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedPrivateEvent {
    pub market_type: v1::MarketType,
    pub source_timestamp: v1::Timestamp,
    pub source_sequence: Option<u64>,
    pub venue_event_id: String,
    pub payload: v1::PrivateEventPayload,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DecodedPrivateFrame {
    pub events: Vec<DecodedPrivateEvent>,
    /// Why each event of this frame that did not decode was rejected. The
    /// frame's other events stand on their own.
    pub rejected: Vec<String>,
    pub requires_snapshot_reconciliation: bool,
}

impl DecodedPrivateFrame {
    /// A frame whose events all decoded.
    #[must_use]
    pub fn events(
        events: Vec<DecodedPrivateEvent>,
        requires_snapshot_reconciliation: bool,
    ) -> Self {
        Self {
            events,
            rejected: Vec::new(),
            requires_snapshot_reconciliation,
        }
    }

    /// Keep one independently decoded event, or record why it was rejected.
    pub fn push<E: std::fmt::Display>(&mut self, event: Result<DecodedPrivateEvent, E>) {
        match event {
            Ok(event) => self.events.push(event),
            Err(error) => self.rejected.push(error.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum PrivateFrameOutcome {
    Data(DecodedPrivateFrame),
    SessionInvalidated { source_timestamp: v1::Timestamp },
}
