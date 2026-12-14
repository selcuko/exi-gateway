use crate::v1;
use crate::validation::{
    known_nonzero_enum, validate_positive_decimal, validate_positive_duration,
    validate_required_timestamp_kind, validate_source_timestamp,
};
use crate::{ContractValidationError, ValidateContract};

fn required<'a, T: ValidateContract>(
    value: Option<&'a T>,
    field: &'static str,
) -> Result<&'a T, ContractValidationError> {
    let value = value.ok_or(ContractValidationError::MissingField { field })?;
    value.validate_contract()?;
    Ok(value)
}

/// Convert the requested publication interval without losing subsecond units.
pub fn book_publish_interval_ns(value: &v1::Duration) -> Result<u64, ContractValidationError> {
    validate_positive_duration("book.minimum_publish_interval", Some(value))?;
    let factor = match v1::TimeUnit::try_from(value.unit) {
        Ok(v1::TimeUnit::Nanoseconds) => 1,
        Ok(v1::TimeUnit::Microseconds) => 1_000,
        Ok(v1::TimeUnit::Milliseconds) => 1_000_000,
        Ok(v1::TimeUnit::Seconds) => 1_000_000_000,
        _ => {
            return Err(ContractValidationError::InvalidValue {
                field: "book.minimum_publish_interval.unit",
            })
        }
    };
    value
        .duration_value
        .checked_mul(factor)
        .ok_or(ContractValidationError::InvalidValue {
            field: "book.minimum_publish_interval",
        })
}

impl ValidateContract for v1::FullBookDepth {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        Ok(())
    }
}

impl ValidateContract for v1::BookSubscriptionRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.instrument.as_ref(), "book_subscription.instrument")?;
        match self.depth.as_ref() {
            Some(v1::book_subscription_request::Depth::LevelsPerSide(levels)) if *levels > 0 => {}
            Some(v1::book_subscription_request::Depth::FullDepth(_)) => {}
            _ => {
                return Err(ContractValidationError::InvalidValue {
                    field: "book_subscription.depth",
                })
            }
        }
        let interval = required(
            self.minimum_publish_interval.as_ref(),
            "book_subscription.minimum_publish_interval",
        )?;
        book_publish_interval_ns(interval)?;
        known_nonzero_enum::<v1::DemandClass>("book_subscription.demand_class", self.demand_class)?;
        Ok(())
    }
}

impl ValidateContract for v1::BookCoverage {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        for (complete, boundary, field) in [
            (
                self.bids_complete,
                self.bid_floor.as_ref(),
                "book_coverage.bid_floor",
            ),
            (
                self.asks_complete,
                self.ask_ceiling.as_ref(),
                "book_coverage.ask_ceiling",
            ),
        ] {
            match (complete, boundary) {
                (true, None) => {}
                (false, Some(value)) => validate_positive_decimal(field, value)?,
                _ => return Err(ContractValidationError::InvalidValue { field }),
            }
        }
        Ok(())
    }
}

impl v1::BookSnapshot {
    /// Validate every field except the level arrays.
    ///
    /// A snapshot a producer builds from an exact-decimal book carries
    /// levels that are valid by construction, so the producer checks the
    /// header it assembles and skips the per-level pass; a snapshot from an
    /// untrusted source still needs the full `validate_contract`.
    pub fn validate_contract_header(&self) -> Result<(), ContractValidationError> {
        required(self.instrument.as_ref(), "book_snapshot.instrument")?;
        match known_nonzero_enum::<v1::BookState>("book_snapshot.state", self.state)? {
            v1::BookState::Current if self.problem.is_none() => {}
            v1::BookState::Stale if self.problem.is_some() => {}
            _ => {
                return Err(ContractValidationError::InvalidValue {
                    field: "book_snapshot.state",
                })
            }
        }
        for timestamp in &self.venue_timestamps {
            validate_source_timestamp("book_snapshot.venue_timestamps", timestamp)?;
        }
        validate_required_timestamp_kind(
            "book_snapshot.source_received_at",
            self.source_received_at.as_ref(),
            v1::TimestampKind::Receive,
        )?;
        validate_required_timestamp_kind(
            "book_snapshot.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        required(self.coverage.as_ref(), "book_snapshot.coverage")?;
        if let Some(problem) = &self.problem {
            problem.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::BookSnapshot {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.validate_contract_header()?;
        for level in self.bid_levels.iter().chain(&self.ask_levels) {
            let price = required(level.price.as_ref(), "book_snapshot.level.price")?;
            let quantity = required(level.quantity.as_ref(), "book_snapshot.level.quantity")?;
            validate_positive_decimal("book_snapshot.level.price", price)?;
            validate_positive_decimal("book_snapshot.level.quantity", quantity)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::BookUnavailable {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.instrument.as_ref(), "book_unavailable.instrument")?;
        required(self.problem.as_ref(), "book_unavailable.problem")?;
        validate_required_timestamp_kind(
            "book_unavailable.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::BookStreamItem {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.item.as_ref() {
            Some(v1::book_stream_item::Item::Snapshot(value)) => value.validate_contract(),
            Some(v1::book_stream_item::Item::Unavailable(value)) => value.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "book_stream_item.item",
            }),
        }
    }
}
