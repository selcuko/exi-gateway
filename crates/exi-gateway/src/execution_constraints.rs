//! EXI's in-memory copy of each instrument's venue-published execution rules.
//!
//! A copy is the venue's answer at its observation time. The grid pre-check
//! and `GetExecutionConstraints` read it; a missing or suspect copy is
//! captured again on demand, and a failed capture is reported beside the copy
//! it could not replace.

use exi_contract::v1;
use exi_contract::{canonical_digest, constraints_digest_material, ValidateContract};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::RwLock;
use thiserror::Error;

pub(crate) use exi_venues::venue::execution_seam::ExecutionConstraintValues;

#[derive(Debug, Error)]
pub(crate) enum ExecutionConstraintError {
    #[error("execution-constraint registry lock was poisoned")]
    LockPoisoned,
    #[error("the venue's instrument rules are invalid: {0}")]
    InvalidObservation(&'static str),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct InstrumentKey {
    venue: i32,
    market_type: i32,
    venue_symbol: String,
}

impl InstrumentKey {
    fn from_instrument(instrument: &v1::InstrumentIdentity) -> Self {
        Self {
            venue: instrument.venue,
            market_type: instrument.market_type,
            venue_symbol: instrument.venue_symbol.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ConstraintDecimal {
    unscaled: Vec<u8>,
    scale: i32,
}

impl ConstraintDecimal {
    fn positive(
        value: &v1::ExactDecimal,
        field: &'static str,
    ) -> Result<Self, ExecutionConstraintError> {
        value
            .validate_contract()
            .map_err(|_| ExecutionConstraintError::InvalidObservation(field))?;
        let decimal = Self {
            unscaled: value.unscaled.clone(),
            scale: value.scale,
        };
        if decimal.signed() <= 0 {
            return Err(ExecutionConstraintError::InvalidObservation(field));
        }
        Ok(decimal)
    }

    fn to_contract(&self) -> v1::ExactDecimal {
        v1::ExactDecimal {
            unscaled: self.unscaled.clone(),
            scale: self.scale,
        }
    }

    fn signed(&self) -> i128 {
        let mut bytes = if self.unscaled[0] & 0x80 == 0 {
            [0_u8; 16]
        } else {
            [0xff_u8; 16]
        };
        let offset = bytes.len() - self.unscaled.len();
        bytes[offset..].copy_from_slice(&self.unscaled);
        i128::from_be_bytes(bytes)
    }

    fn compare_positive(&self, other: &Self) -> Ordering {
        let target_scale = self.scale.max(other.scale);
        let left = scaled_digits(self.signed(), self.scale, target_scale);
        let right = scaled_digits(other.signed(), other.scale, target_scale);
        left.len().cmp(&right.len()).then_with(|| left.cmp(&right))
    }
}

fn scaled_digits(value: i128, source_scale: i32, target_scale: i32) -> String {
    let exponent = usize::try_from(target_scale - source_scale).unwrap_or(0);
    let mut digits = value.to_string();
    digits.extend(std::iter::repeat_n('0', exponent));
    digits
}

/// One venue answer: the rules and EXI's observation time of them.
#[derive(Debug, Clone, PartialEq)]
struct ConstraintObservation {
    price_tick: ConstraintDecimal,
    price_tick_steps: Vec<v1::PriceTickStep>,
    quantity_step: Option<ConstraintDecimal>,
    minimum_quantity: Option<ConstraintDecimal>,
    minimum_notional: Option<ConstraintDecimal>,
    no_minimum_notional: bool,
    maximum_quantity: Option<ConstraintDecimal>,
    venue_symbol_live_order_cap: Option<u32>,
    observed_at_ms: i64,
}

impl ConstraintObservation {
    fn new(
        values: &ExecutionConstraintValues,
        observed_at_ms: i64,
    ) -> Result<Self, ExecutionConstraintError> {
        for step in &values.price_tick_steps {
            step.validate_contract()
                .map_err(|_| ExecutionConstraintError::InvalidObservation("price_tick_steps"))?;
        }
        let observation = Self {
            price_tick: ConstraintDecimal::positive(&values.price_tick, "price_tick")?,
            price_tick_steps: values.price_tick_steps.clone(),
            quantity_step: values
                .quantity_step
                .as_ref()
                .map(|value| ConstraintDecimal::positive(value, "quantity_step"))
                .transpose()?,
            minimum_quantity: values
                .minimum_quantity
                .as_ref()
                .map(|value| ConstraintDecimal::positive(value, "minimum_quantity"))
                .transpose()?,
            minimum_notional: values
                .minimum_notional
                .as_ref()
                .map(|value| ConstraintDecimal::positive(value, "minimum_notional"))
                .transpose()?,
            maximum_quantity: values
                .maximum_quantity
                .as_ref()
                .map(|value| ConstraintDecimal::positive(value, "maximum_quantity"))
                .transpose()?,
            no_minimum_notional: values.no_minimum_notional,
            venue_symbol_live_order_cap: values.venue_symbol_live_order_cap,
            observed_at_ms,
        };
        if observation.venue_symbol_live_order_cap == Some(0) {
            return Err(ExecutionConstraintError::InvalidObservation(
                "venue_symbol_live_order_cap",
            ));
        }
        if observation.observed_at_ms <= 0 {
            return Err(ExecutionConstraintError::InvalidObservation("observed_at"));
        }
        if let (Some(maximum), Some(minimum)) =
            (&observation.maximum_quantity, &observation.minimum_quantity)
        {
            if maximum.compare_positive(minimum) == Ordering::Less {
                return Err(ExecutionConstraintError::InvalidObservation(
                    "maximum_quantity",
                ));
            }
        }
        Ok(observation)
    }
}

#[derive(Debug, Default)]
struct ConstraintEntry {
    observation: Option<ConstraintObservation>,
    // A grid refusal casts doubt on the copy; the next demand captures again
    // before the copy is trusted. The copy stays until a capture replaces it.
    suspect: bool,
    // The last capture attempt's failure, cleared by a successful capture.
    refresh_failure: Option<v1::OperationFailure>,
    // Completed capture attempts; a caller that waited through one uses it.
    attempts: u64,
}

#[derive(Debug, Default)]
pub(crate) struct ExecutionConstraintRegistry {
    entries: RwLock<BTreeMap<InstrumentKey, ConstraintEntry>>,
}

/// The two grid values the send-time pre-check needs.
pub(crate) struct GridConstraints {
    pub(crate) price_tick: v1::ExactDecimal,
    pub(crate) price_tick_steps: Vec<v1::PriceTickStep>,
    pub(crate) quantity_step: Option<v1::ExactDecimal>,
}

impl ExecutionConstraintRegistry {
    /// Completed capture attempts for the instrument.
    pub(crate) fn attempts(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<u64, ExecutionConstraintError> {
        let entries = self
            .entries
            .read()
            .map_err(|_| ExecutionConstraintError::LockPoisoned)?;
        Ok(entries
            .get(&InstrumentKey::from_instrument(instrument))
            .map_or(0, |entry| entry.attempts))
    }

    /// Whether a demand must capture before it can use the copy: there is no
    /// copy, or a grid refusal made it suspect.
    pub(crate) fn needs_capture(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<bool, ExecutionConstraintError> {
        let entries = self
            .entries
            .read()
            .map_err(|_| ExecutionConstraintError::LockPoisoned)?;
        Ok(entries
            .get(&InstrumentKey::from_instrument(instrument))
            .is_none_or(|entry| entry.observation.is_none() || entry.suspect))
    }

    /// Replace the copy with the venue's new answer. An answer that breaks the
    /// contract changes nothing; the caller records it as a failure.
    pub(crate) fn publish(
        &self,
        instrument: &v1::InstrumentIdentity,
        values: &ExecutionConstraintValues,
        observed_at_ms: i64,
    ) -> Result<(), ExecutionConstraintError> {
        let observation = ConstraintObservation::new(values, observed_at_ms)?;
        let mut entries = self
            .entries
            .write()
            .map_err(|_| ExecutionConstraintError::LockPoisoned)?;
        let entry = entries
            .entry(InstrumentKey::from_instrument(instrument))
            .or_default();
        entry.attempts += 1;
        entry.observation = Some(observation);
        entry.suspect = false;
        entry.refresh_failure = None;
        Ok(())
    }

    /// Record a capture attempt that produced no copy. The previous copy stays.
    pub(crate) fn record_failure(
        &self,
        instrument: &v1::InstrumentIdentity,
        failure: v1::OperationFailure,
    ) -> Result<(), ExecutionConstraintError> {
        let mut entries = self
            .entries
            .write()
            .map_err(|_| ExecutionConstraintError::LockPoisoned)?;
        let entry = entries
            .entry(InstrumentKey::from_instrument(instrument))
            .or_default();
        entry.attempts += 1;
        entry.refresh_failure = Some(failure);
        Ok(())
    }

    /// A grid refusal is evidence the venue's grid may have moved since the
    /// copy was read: the next demand captures again.
    pub(crate) fn mark_suspect(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<(), ExecutionConstraintError> {
        let mut entries = self
            .entries
            .write()
            .map_err(|_| ExecutionConstraintError::LockPoisoned)?;
        if let Some(entry) = entries.get_mut(&InstrumentKey::from_instrument(instrument)) {
            entry.suspect = true;
        }
        Ok(())
    }

    /// The copy's tick and step, or the last capture failure when EXI holds no
    /// copy (`None` when no capture was attempted).
    pub(crate) fn grid(
        &self,
        instrument: &v1::InstrumentIdentity,
    ) -> Result<Result<GridConstraints, Option<v1::OperationFailure>>, ExecutionConstraintError>
    {
        let entries = self
            .entries
            .read()
            .map_err(|_| ExecutionConstraintError::LockPoisoned)?;
        let Some(entry) = entries.get(&InstrumentKey::from_instrument(instrument)) else {
            return Ok(Err(None));
        };
        Ok(match &entry.observation {
            Some(observation) => Ok(GridConstraints {
                price_tick: observation.price_tick.to_contract(),
                price_tick_steps: observation.price_tick_steps.clone(),
                quantity_step: observation
                    .quantity_step
                    .as_ref()
                    .map(ConstraintDecimal::to_contract),
            }),
            None => Err(entry.refresh_failure.clone()),
        })
    }

    /// The copy under the caller's scope, with the last refresh failure beside
    /// it; or the last capture failure when EXI holds no copy.
    pub(crate) fn answer(
        &self,
        scope: &v1::ExecutionConstraintsScope,
    ) -> Result<
        Result<v1::InstrumentExecutionConstraints, Option<v1::OperationFailure>>,
        ExecutionConstraintError,
    > {
        let instrument =
            scope
                .instrument
                .as_ref()
                .ok_or(ExecutionConstraintError::InvalidObservation(
                    "scope.instrument",
                ))?;
        let entries = self
            .entries
            .read()
            .map_err(|_| ExecutionConstraintError::LockPoisoned)?;
        let Some(entry) = entries.get(&InstrumentKey::from_instrument(instrument)) else {
            return Ok(Err(None));
        };
        let Some(observation) = &entry.observation else {
            return Ok(Err(entry.refresh_failure.clone()));
        };
        let refresh_problem = entry.refresh_failure.clone().map(failure_problem);
        constraint_contract(scope, observation, refresh_problem).map(Ok)
    }
}

/// The problem a failure carries.
pub(crate) fn failure_problem(failure: v1::OperationFailure) -> v1::Problem {
    exi_venues::venue::dispatch::private_failure_problem(failure)
}

fn constraint_contract(
    scope: &v1::ExecutionConstraintsScope,
    observation: &ConstraintObservation,
    refresh_problem: Option<v1::Problem>,
) -> Result<v1::InstrumentExecutionConstraints, ExecutionConstraintError> {
    let revision = u64::try_from(observation.observed_at_ms)
        .map_err(|_| ExecutionConstraintError::InvalidObservation("observed_at"))?;
    let mut constraints = v1::InstrumentExecutionConstraints {
        scope: Some(scope.clone()),
        price_tick: Some(observation.price_tick.to_contract()),
        price_tick_steps: observation.price_tick_steps.clone(),
        quantity_step: observation
            .quantity_step
            .as_ref()
            .map(ConstraintDecimal::to_contract),
        minimum_quantity: observation
            .minimum_quantity
            .as_ref()
            .map(ConstraintDecimal::to_contract),
        minimum_notional: observation
            .minimum_notional
            .as_ref()
            .map(ConstraintDecimal::to_contract),
        maximum_quantity: observation
            .maximum_quantity
            .as_ref()
            .map(ConstraintDecimal::to_contract),
        no_minimum_notional: observation.no_minimum_notional,
        venue_symbol_live_order_cap: observation.venue_symbol_live_order_cap,
        constraints_revision: revision,
        constraints_digest_sha256: Vec::new(),
        observed_at: Some(v1::Timestamp {
            epoch_value: observation.observed_at_ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        }),
        refresh_problem,
    };
    constraints.constraints_digest_sha256 = canonical_digest(
        v1::CanonicalDigestDomain::ExecutionConstraints,
        &constraints_digest_material(&constraints),
    )
    .expect("execution-constraints digest domain is known")
    .to_vec();
    constraints
        .validate_contract()
        .map_err(|_| ExecutionConstraintError::InvalidObservation("constraints"))?;
    Ok(constraints)
}
