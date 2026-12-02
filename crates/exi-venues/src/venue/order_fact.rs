use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};

/// What one venue-reported order status means in EXI's order model.
///
/// A venue status is provenance, never EXI state: each decoder classifies the
/// raw text with this type, keeps the text itself in `venue_status`, and
/// refuses a status it cannot classify deterministically.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VenueOrderState {
    /// The venue reports the order as still able to execute.
    Live,
    /// The venue reports the order as finished, with the reason it finished.
    Terminal(v1::TerminalOrderReason),
}

impl VenueOrderState {
    pub const fn state(self) -> v1::OrderState {
        match self {
            Self::Live => v1::OrderState::Live,
            Self::Terminal(_) => v1::OrderState::Terminal,
        }
    }

    pub const fn terminal_reason(self) -> Option<v1::TerminalOrderReason> {
        match self {
            Self::Live => None,
            Self::Terminal(reason) => Some(reason),
        }
    }
}

/// The venue provenance of one decoded order fact.
pub struct OrderProvenance<'a> {
    pub state: VenueOrderState,
    /// Raw venue status text exactly as the venue reported it, empty when the
    /// venue reports no status text for this fact.
    pub venue_status: &'a str,
    /// The venue's own cumulative filled quantity, when it reports one.
    pub venue_cumulative_filled_quantity: Option<v1::ExactDecimal>,
    /// When EXI observed the fact.
    pub observed_at: v1::Timestamp,
    /// The venue's own time for a terminal transition, when it reports one.
    pub terminal_at: Option<v1::Timestamp>,
}

impl<'a> OrderProvenance<'a> {
    pub fn new(state: VenueOrderState, venue_status: &'a str, observed_at: v1::Timestamp) -> Self {
        Self {
            state,
            venue_status,
            venue_cumulative_filled_quantity: None,
            observed_at,
            terminal_at: None,
        }
    }

    pub fn with_venue_cumulative_filled_quantity(mut self, value: v1::ExactDecimal) -> Self {
        self.venue_cumulative_filled_quantity = Some(value);
        self
    }

    pub fn with_terminal_at(mut self, value: v1::Timestamp) -> Self {
        self.terminal_at = Some(value);
        self
    }

    /// Writes the state and provenance fields of one decoded order fact.
    ///
    /// A live order carries no terminal reason or terminal time; a terminal
    /// order carries both, so a venue that reports an order terminal without a
    /// time for the transition fails validation instead of inventing one.
    pub fn apply(self, record: &mut v1::OrderRecord) -> Result<(), ContractValidationError> {
        record.state = self.state.state() as i32;
        record.terminal_reason = self.state.terminal_reason().map(i32::from);
        record.terminal_at = match self.state {
            VenueOrderState::Live => None,
            VenueOrderState::Terminal(_) => self.terminal_at,
        };
        record.venue_status = (!self.venue_status.is_empty()).then(|| self.venue_status.to_owned());
        record.venue_cumulative_filled_quantity = self.venue_cumulative_filled_quantity;
        record.observed_at = Some(self.observed_at);
        record.validate_contract()
    }
}
