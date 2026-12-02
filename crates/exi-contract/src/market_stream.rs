use crate::v1;
use crate::validation::{
    known_nonzero_enum, require_nonzero_u64, validate_optional_source_timestamp,
    validate_positive_duration, validate_required_timestamp_kind, validate_timestamp_kind,
};
use crate::{ContractValidationError, ValidateContract};
use prost::Message;
use std::collections::HashSet;

impl ValidateContract for v1::FeedDemand {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.feed_key
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_demand.feed_key",
            })?
            .validate_contract()?;
        if self.refresh_interval.is_some() {
            validate_positive_duration(
                "feed_demand.refresh_interval",
                self.refresh_interval.as_ref(),
            )?;
        }
        Ok(())
    }
}

/// Validates a stream's feed demands: each is well formed and names a distinct
/// feed. Whether EXI serves a feed is an admission answer, not validation.
pub(crate) fn validate_feed_demands(
    field: &'static str,
    feeds: &[v1::FeedDemand],
) -> Result<(), ContractValidationError> {
    if feeds.is_empty() {
        return Err(ContractValidationError::MissingField { field });
    }
    let mut unique_feed_keys = HashSet::with_capacity(feeds.len());
    for feed in feeds {
        feed.validate_contract()?;
        let feed_key = feed
            .feed_key
            .as_ref()
            .expect("validated demand always has a feed key");
        if !unique_feed_keys.insert(feed_key.encode_to_vec()) {
            return Err(ContractValidationError::InvalidValue { field });
        }
    }
    Ok(())
}

impl ValidateContract for v1::FeedAdmissionResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.feed_key
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_admission_result.feed_key",
            })?
            .validate_contract()?;
        let disposition = known_nonzero_enum::<v1::FeedAdmissionDisposition>(
            "feed_admission_result.disposition",
            self.disposition,
        )?;
        match (disposition, self.problem.as_ref()) {
            (v1::FeedAdmissionDisposition::Admitted, None) => Ok(()),
            (v1::FeedAdmissionDisposition::Admitted, Some(_)) => {
                Err(ContractValidationError::InvalidValue {
                    field: "feed_admission_result.problem",
                })
            }
            (_, Some(problem)) => problem.validate_contract(),
            (_, None) => Err(ContractValidationError::MissingField {
                field: "feed_admission_result.problem",
            }),
        }
    }
}

impl ValidateContract for v1::FeedSequenceNamespace {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.producer
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_sequence_namespace.producer",
            })?
            .validate_contract()?;
        self.feed_key
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_sequence_namespace.feed_key",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::FeedSequenceRange {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_nonzero_u64("feed_sequence_range.first", self.first)?;
        require_nonzero_u64("feed_sequence_range.last", self.last)?;
        if self.first > self.last {
            return Err(ContractValidationError::InvalidValue {
                field: "feed_sequence_range",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::FeedGap {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.namespace
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_gap.namespace",
            })?
            .validate_contract()?;
        if let Some(range) = &self.missing_feed_sequences {
            range.validate_contract()?;
        }
        known_nonzero_enum::<v1::FeedGapCause>("feed_gap.cause", self.cause)?;
        known_nonzero_enum::<v1::FeedGapRecovery>("feed_gap.recovery", self.recovery)?;
        validate_required_timestamp_kind(
            "feed_gap.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        validate_optional_source_timestamp(
            "feed_gap.last_good_source_timestamp",
            self.last_good_source_timestamp.as_ref(),
        )?;
        validate_optional_source_timestamp(
            "feed_gap.first_recovered_source_timestamp",
            self.first_recovered_source_timestamp.as_ref(),
        )?;
        if let Some(connection_epoch) = self.connection_epoch {
            require_nonzero_u64("feed_gap.connection_epoch", connection_epoch)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::FeedConflation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.superseded_feed_sequences
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_conflation.superseded_feed_sequences",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::FeedReset {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.namespace
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_reset.namespace",
            })?
            .validate_contract()?;
        known_nonzero_enum::<v1::FeedResetCause>("feed_reset.cause", self.cause)?;
        known_nonzero_enum::<v1::FeedResetPhase>("feed_reset.phase", self.phase)?;
        require_nonzero_u64("feed_reset.connection_epoch", self.connection_epoch)?;
        if let Some(range) = &self.invalidated_feed_sequences {
            range.validate_contract()?;
        }
        validate_required_timestamp_kind(
            "feed_reset.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::FeedConnectionStatus {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.namespace
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_connection_status.namespace",
            })?
            .validate_contract()?;
        require_nonzero_u64(
            "feed_connection_status.connection_epoch",
            self.connection_epoch,
        )?;
        known_nonzero_enum::<v1::FeedConnectionState>("feed_connection_status.state", self.state)?;
        known_nonzero_enum::<v1::FeedContinuityState>(
            "feed_connection_status.continuity",
            self.continuity,
        )?;
        validate_required_timestamp_kind(
            "feed_connection_status.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(problem) = &self.problem {
            problem.validate_contract()?;
        }
        if let Some(succession) = &self.succession {
            let namespace = self
                .namespace
                .as_ref()
                .expect("validated status has a namespace");
            let predecessor =
                succession
                    .predecessor
                    .as_ref()
                    .ok_or(ContractValidationError::MissingField {
                        field: "feed_succession.predecessor",
                    })?;
            predecessor.validate_contract()?;
            if self.continuity != v1::FeedContinuityState::Continuous as i32
                || predecessor.feed_key != namespace.feed_key
                || predecessor.producer == namespace.producer
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "feed_connection_status.succession",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::OpenSpanCandle {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::open_span_candle::Outcome;

        let feed_key = self
            .feed_key
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "open_span_candle.feed_key",
            })?;
        feed_key.validate_contract()?;
        if feed_key.family != v1::EventFamily::Kline as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "open_span_candle.feed_key.family",
            });
        }
        let observed_at =
            self.observed_at
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "open_span_candle.observed_at",
                })?;
        match self.outcome.as_ref() {
            Some(Outcome::Candle(candle)) => {
                candle.validate_contract()?;
                if candle.is_final != Some(false) {
                    return Err(ContractValidationError::InvalidValue {
                        field: "open_span_candle.candle.is_final",
                    });
                }
                validate_timestamp_kind(
                    "open_span_candle.observed_at",
                    observed_at,
                    v1::TimestampKind::Receive,
                )
            }
            Some(Outcome::Problem(problem)) => {
                problem.validate_contract()?;
                validate_timestamp_kind(
                    "open_span_candle.observed_at",
                    observed_at,
                    v1::TimestampKind::Receive,
                )
                .or_else(|_| {
                    validate_timestamp_kind(
                        "open_span_candle.observed_at",
                        observed_at,
                        v1::TimestampKind::Producer,
                    )
                })
            }
            None => Err(ContractValidationError::MissingField {
                field: "open_span_candle.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::MarketStreamItem {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::market_stream_item::Item;

        match self.item.as_ref() {
            Some(Item::Event(event)) => event.validate_contract(),
            Some(Item::Gap(gap)) => gap.validate_contract(),
            Some(Item::Reset(reset)) => reset.validate_contract(),
            Some(Item::Connection(connection)) => connection.validate_contract(),
            Some(Item::Admission(admission)) => admission.validate_contract(),
            Some(Item::OpenSpanCandle(candle)) => candle.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "market_stream_item.item",
            }),
        }
    }
}
