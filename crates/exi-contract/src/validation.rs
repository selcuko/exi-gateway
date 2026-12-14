use crate::feed_id::is_instrument_id;
use crate::v1;
use crate::{MAX_CLIENT_ORDER_ID_LENGTH, MAX_DECIMAL_UNSCALED_BYTES, MIN_DECIMAL_SOURCE_SCALE};
use std::error::Error;
use std::fmt;

/// Structural validation failure for a generated EXI contract value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContractValidationError {
    MissingField {
        field: &'static str,
    },
    InvalidEnum {
        field: &'static str,
        value: i32,
    },
    InvalidFormat {
        field: &'static str,
    },
    InvalidValue {
        field: &'static str,
    },
    ResourceLimit {
        field: &'static str,
        actual: usize,
        maximum: usize,
    },
    DecimalScaleOutOfRange {
        scale: i32,
        minimum: i32,
        maximum: i32,
    },
    NonCanonicalDecimal,
}

impl fmt::Display for ContractValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingField { field } => write!(formatter, "missing required field {field}"),
            Self::InvalidEnum { field, value } => {
                write!(formatter, "invalid enum value {value} for {field}")
            }
            Self::InvalidFormat { field } => write!(formatter, "invalid format for {field}"),
            Self::InvalidValue { field } => write!(formatter, "invalid value for {field}"),
            Self::ResourceLimit {
                field,
                actual,
                maximum,
            } => write!(
                formatter,
                "resource limit exceeded for {field}: {actual} > {maximum}"
            ),
            Self::DecimalScaleOutOfRange {
                scale,
                minimum,
                maximum,
            } => write!(
                formatter,
                "decimal source scale {scale} is outside [{minimum}, {maximum}]"
            ),
            Self::NonCanonicalDecimal => formatter.write_str("decimal integer is not canonical"),
        }
    }
}

impl Error for ContractValidationError {}

/// Validate invariants that Protobuf itself cannot express.
pub trait ValidateContract {
    fn validate_contract(&self) -> Result<(), ContractValidationError>;
}

pub fn validate_venue(value: i32) -> Result<v1::ExiVenue, ContractValidationError> {
    known_nonzero_enum::<v1::ExiVenue>("venue", value)
}

pub fn validate_market_type(value: i32) -> Result<v1::MarketType, ContractValidationError> {
    known_nonzero_enum::<v1::MarketType>("market_type", value)
}

impl ValidateContract for v1::ExactDecimal {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.unscaled.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "exact_decimal.unscaled",
            });
        }
        if self.unscaled.len() > MAX_DECIMAL_UNSCALED_BYTES {
            return Err(ContractValidationError::ResourceLimit {
                field: "exact_decimal.unscaled",
                actual: self.unscaled.len(),
                maximum: MAX_DECIMAL_UNSCALED_BYTES,
            });
        }
        if !(MIN_DECIMAL_SOURCE_SCALE..=i32::from(exi_syntax::decimal::FINANCIAL_DECIMAL_SCALE))
            .contains(&self.scale)
        {
            return Err(ContractValidationError::DecimalScaleOutOfRange {
                scale: self.scale,
                minimum: MIN_DECIMAL_SOURCE_SCALE,
                maximum: i32::from(exi_syntax::decimal::FINANCIAL_DECIMAL_SCALE),
            });
        }
        if self.unscaled.len() > 1 {
            let first = self.unscaled[0];
            let second_negative = self.unscaled[1] & 0x80 != 0;
            if (first == 0x00 && !second_negative) || (first == 0xff && second_negative) {
                return Err(ContractValidationError::NonCanonicalDecimal);
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::InstrumentIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let venue = validate_venue(self.venue)?;
        let market_type = validate_market_type(self.market_type)?;
        if !is_venue_symbol(&self.venue_symbol) {
            return Err(ContractValidationError::InvalidFormat {
                field: "instrument.venue_symbol",
            });
        }
        if !is_instrument_id(&self.instrument_id, venue, market_type, &self.venue_symbol) {
            return Err(ContractValidationError::InvalidFormat {
                field: "instrument.instrument_id",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::AccountIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        // Empty names EXI's one account for the venue; a named UID selects
        // one of several.
        if !self.account_uid.is_empty() {
            require_trimmed("account.account_uid", &self.account_uid)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::Timestamp {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::TimeUnit>("timestamp.unit", self.unit)?;
        known_nonzero_enum::<v1::TimestampKind>("timestamp.kind", self.kind)?;
        Ok(())
    }
}

impl ValidateContract for v1::Duration {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::TimeUnit>("duration.unit", self.unit)?;
        Ok(())
    }
}

impl ValidateContract for v1::ProducerIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_trimmed("producer.instance_id", &self.instance_id)
    }
}

impl ValidateContract for v1::EventIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.producer
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "event_identity.producer",
            })?
            .validate_contract()?;
        if self.feed_sequence == 0 {
            return Err(ContractValidationError::InvalidValue {
                field: "event_identity.feed_sequence",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::FieldViolation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_trimmed("field_violation.field_path", &self.field_path)?;
        known_nonzero_enum::<v1::FieldViolationCode>("field_violation.code", self.code)?;
        Ok(())
    }
}

pub(crate) fn validate_authenticated_origin(
    field: &'static str,
    origin: &str,
) -> Result<(), ContractValidationError> {
    require_trimmed(field, origin)?;
    let authority = origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"))
        .ok_or(ContractValidationError::InvalidValue { field })?;
    if authority.is_empty()
        || authority.contains('/')
        || authority.contains('?')
        || authority.contains('#')
        || authority.chars().any(char::is_whitespace)
    {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

impl ValidateContract for v1::AuthenticatedTransportIncidentRef {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_authenticated_origin("authenticated_transport_incident_ref.origin", &self.origin)?;
        require_trimmed(
            "authenticated_transport_incident_ref.incident_id",
            &self.incident_id,
        )?;
        validate_required_timestamp_kind(
            "authenticated_transport_incident_ref.next_probe_at",
            self.next_probe_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::HistoricalRefusal {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::HistoricalRefusalReason>(
            "historical_refusal.reason",
            self.reason,
        )?;
        if let Some(oldest_retained_time) = &self.oldest_retained_time {
            oldest_retained_time.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::FillsHistoryRefusal {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::HistoricalRefusalReason>(
            "fills_history_refusal.reason",
            self.reason,
        )?;
        if let Some(oldest_retained_time) = &self.oldest_retained_time {
            oldest_retained_time.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::Problem {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.error_id == 0 {
            return Err(ContractValidationError::InvalidValue {
                field: "problem.error_id",
            });
        }
        known_nonzero_enum::<v1::ProblemCategory>("problem.category", self.category)?;
        require_trimmed("problem.title", &self.title)?;
        known_nonzero_enum::<v1::RetryDisposition>(
            "problem.retry_disposition",
            self.retry_disposition,
        )?;
        if let Some(retry_after) = &self.retry_after {
            retry_after.validate_contract()?;
        }
        for violation in &self.field_violations {
            violation.validate_contract()?;
        }
        if let Some(incident) = &self.authenticated_transport_incident {
            incident.validate_contract()?;
        }
        if let Some(refusal) = &self.historical_refusal {
            refusal.validate_contract()?;
            if self.category != v1::ProblemCategory::Capability as i32
                || self.retry_disposition != v1::RetryDisposition::Terminal as i32
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "problem.historical_refusal",
                });
            }
        }
        if let Some(instrument) = &self.instrument {
            instrument.validate_contract()?;
        }
        if let Some(refusal) = &self.fills_history_refusal {
            refusal.validate_contract()?;
            if self.category != v1::ProblemCategory::Capability as i32
                || self.retry_disposition != v1::RetryDisposition::Terminal as i32
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "problem.fills_history_refusal",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::RowRefusal {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.row.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "row_refusal.row",
            });
        }
        if let Some(instrument) = &self.instrument {
            instrument.validate_contract()?;
        }
        self.problem
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "row_refusal.problem",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::RiskTier {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.tier == 0 {
            return Err(ContractValidationError::InvalidValue {
                field: "risk_tier.tier",
            });
        }
        let quantity_bound =
            self.contract_quantity_cap.is_some() || self.contract_quantity_floor.is_some();
        if (quantity_bound && (self.notional_cap.is_some() || self.notional_floor.is_some()))
            || (self.open_ended
                == (self.notional_cap.is_some() || self.contract_quantity_cap.is_some()))
        {
            return Err(ContractValidationError::InvalidValue {
                field: "risk_tier.bounds",
            });
        }
        for (field, value) in [
            ("risk_tier.notional_cap", self.notional_cap.as_ref()),
            (
                "risk_tier.contract_quantity_cap",
                self.contract_quantity_cap.as_ref(),
            ),
            ("risk_tier.maximum_leverage", self.maximum_leverage.as_ref()),
        ] {
            if let Some(value) = value {
                validate_positive_decimal(field, value)?;
            }
        }
        validate_nonnegative_decimal(
            "risk_tier.maintenance_margin_rate",
            self.maintenance_margin_rate
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "risk_tier.maintenance_margin_rate",
                })?,
        )?;
        for (field, value) in [
            ("risk_tier.notional_floor", self.notional_floor.as_ref()),
            (
                "risk_tier.contract_quantity_floor",
                self.contract_quantity_floor.as_ref(),
            ),
            (
                "risk_tier.maintenance_deduction",
                self.maintenance_deduction.as_ref(),
            ),
            (
                "risk_tier.initial_margin_rate",
                self.initial_margin_rate.as_ref(),
            ),
        ] {
            if let Some(value) = value {
                validate_nonnegative_decimal(field, value)?;
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::RiskTierTable {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let instrument = self
            .instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "risk_tier_table.instrument",
            })?;
        instrument.validate_contract()?;
        if instrument.market_type != v1::MarketType::Futures as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "risk_tier_table.instrument.market_type",
            });
        }
        if self.tiers.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "risk_tier_table.tiers",
            });
        }
        for (index, tier) in self.tiers.iter().enumerate() {
            tier.validate_contract()?;
            if tier.open_ended && index + 1 != self.tiers.len() {
                return Err(ContractValidationError::InvalidValue {
                    field: "risk_tier_table.tiers.open_ended",
                });
            }
            if self.tiers[..index]
                .iter()
                .any(|prior| prior.tier == tier.tier)
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "risk_tier_table.tiers",
                });
            }
        }
        require_trimmed("risk_tier_table.source_endpoint", &self.source_endpoint)?;
        if let Some(fee) = &self.clearance_fee {
            match fee.fee.as_ref() {
                Some(v1::liquidation_clearance_fee::Fee::Rate(rate)) => {
                    validate_nonnegative_decimal("risk_tier_table.clearance_fee.rate", rate)?;
                }
                Some(v1::liquidation_clearance_fee::Fee::NotDeclared(_)) => {}
                None => {
                    return Err(ContractValidationError::MissingField {
                        field: "risk_tier_table.clearance_fee.fee",
                    });
                }
            }
            require_trimmed("risk_tier_table.clearance_fee.source", &fee.source)?;
        }
        // An account read stamps its producer time, a public read its receive time.
        let field = "risk_tier_table.observed_at";
        let observed_at = self
            .observed_at
            .as_ref()
            .ok_or(ContractValidationError::MissingField { field })?;
        validate_timestamp_kind(field, observed_at, v1::TimestampKind::Producer)
            .or_else(|_| validate_timestamp_kind(field, observed_at, v1::TimestampKind::Receive))
    }
}

pub(crate) fn validate_row_refusals(
    refusals: &[v1::RowRefusal],
) -> Result<(), ContractValidationError> {
    refusals
        .iter()
        .try_for_each(ValidateContract::validate_contract)
}

pub(crate) fn known_nonzero_enum<T>(
    field: &'static str,
    value: i32,
) -> Result<T, ContractValidationError>
where
    T: TryFrom<i32>,
{
    if value == 0 {
        return Err(ContractValidationError::InvalidEnum { field, value });
    }
    T::try_from(value).map_err(|_| ContractValidationError::InvalidEnum { field, value })
}

pub(crate) fn require_trimmed(
    field: &'static str,
    value: &str,
) -> Result<(), ContractValidationError> {
    if value.is_empty() {
        return Err(ContractValidationError::MissingField { field });
    }
    if value.trim() != value {
        return Err(ContractValidationError::InvalidFormat { field });
    }
    Ok(())
}

/// An asset code is the venue's own spelling, which may be any script
/// (Binance lists `币安人生`); only an empty, padded or control-bearing value is refused.
pub(crate) fn require_asset(
    field: &'static str,
    value: &str,
) -> Result<(), ContractValidationError> {
    if value.is_empty() {
        return Err(ContractValidationError::MissingField { field });
    }
    if value.trim() != value || value.chars().any(char::is_control) {
        return Err(ContractValidationError::InvalidFormat { field });
    }
    Ok(())
}

/// Whether a token is a non-empty ASCII uppercase-letter/digit/underscore sequence.
///
/// Venue symbols and canonical FeedId symbols share this one lexical rule.
#[must_use]
pub fn is_venue_symbol(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

pub(crate) fn require_venue_symbol(
    field: &'static str,
    value: &str,
) -> Result<(), ContractValidationError> {
    if !is_venue_symbol(value) {
        return Err(ContractValidationError::InvalidFormat { field });
    }
    Ok(())
}

/// The wire's client-order-id rule: at most [`MAX_CLIENT_ORDER_ID_LENGTH`]
/// bytes of letters, digits, `-`, `_`, `.`, `:` or `/`. It is the widest rule
/// any venue accepts, and the contract names no venue's own: which bound and
/// charset a venue accepts is a fact of that venue's declaration, refused by
/// the shared venue layer before any venue contact.
pub(crate) fn validate_client_order_id(
    field: &'static str,
    value: &str,
    venue: i32,
) -> Result<(), ContractValidationError> {
    require_trimmed(field, value)?;
    validate_venue(venue)?;
    if value.len() > MAX_CLIENT_ORDER_ID_LENGTH || !value.bytes().all(is_client_order_id_byte) {
        return Err(ContractValidationError::InvalidFormat { field });
    }
    Ok(())
}

pub(crate) fn validate_optional_rebate(
    rebate_field: &'static str,
    rebate: Option<&v1::ExactDecimal>,
    rebate_asset_field: &'static str,
    rebate_asset: Option<&str>,
) -> Result<(), ContractValidationError> {
    match (rebate, rebate_asset) {
        (Some(rebate), Some(rebate_asset)) => {
            validate_positive_decimal(rebate_field, rebate)?;
            require_asset(rebate_asset_field, rebate_asset)
        }
        (Some(_), None) => Err(ContractValidationError::MissingField {
            field: rebate_asset_field,
        }),
        (None, Some(_)) => Err(ContractValidationError::InvalidValue {
            field: rebate_asset_field,
        }),
        (None, None) => Ok(()),
    }
}

pub(crate) fn require_sha256(
    field: &'static str,
    value: &[u8],
) -> Result<(), ContractValidationError> {
    if value.len() != 32 {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

pub(crate) fn validate_positive_duration(
    field: &'static str,
    duration: Option<&v1::Duration>,
) -> Result<(), ContractValidationError> {
    let Some(duration) = duration else {
        return Ok(());
    };
    duration.validate_contract()?;
    if duration.duration_value == 0 {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

pub(crate) fn require_nonzero_u64(
    field: &'static str,
    value: u64,
) -> Result<(), ContractValidationError> {
    if value == 0 {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

pub(crate) fn validate_timestamp_kind(
    field: &'static str,
    timestamp: &v1::Timestamp,
    expected: v1::TimestampKind,
) -> Result<(), ContractValidationError> {
    timestamp.validate_contract()?;
    if timestamp.kind != expected as i32 {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

pub(crate) fn validate_required_timestamp_kind(
    field: &'static str,
    timestamp: Option<&v1::Timestamp>,
    expected: v1::TimestampKind,
) -> Result<(), ContractValidationError> {
    let timestamp = timestamp.ok_or(ContractValidationError::MissingField { field })?;
    validate_timestamp_kind(field, timestamp, expected)
}

pub(crate) fn validate_source_timestamp(
    field: &'static str,
    timestamp: &v1::Timestamp,
) -> Result<(), ContractValidationError> {
    timestamp.validate_contract()?;
    let kind = v1::TimestampKind::try_from(timestamp.kind).map_err(|_| {
        ContractValidationError::InvalidEnum {
            field,
            value: timestamp.kind,
        }
    })?;
    if !matches!(
        kind,
        v1::TimestampKind::SourceEvent | v1::TimestampKind::SourceTransaction
    ) {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

pub(crate) fn validate_source_or_producer_timestamp(
    field: &'static str,
    timestamp: &v1::Timestamp,
) -> Result<(), ContractValidationError> {
    timestamp.validate_contract()?;
    let kind = v1::TimestampKind::try_from(timestamp.kind).map_err(|_| {
        ContractValidationError::InvalidEnum {
            field,
            value: timestamp.kind,
        }
    })?;
    if !matches!(
        kind,
        v1::TimestampKind::SourceEvent
            | v1::TimestampKind::SourceTransaction
            | v1::TimestampKind::Producer
    ) {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

pub(crate) fn validate_optional_source_timestamp(
    field: &'static str,
    timestamp: Option<&v1::Timestamp>,
) -> Result<(), ContractValidationError> {
    match timestamp {
        Some(timestamp) => validate_source_timestamp(field, timestamp),
        None => Ok(()),
    }
}

pub(crate) fn validate_positive_decimal(
    field: &'static str,
    decimal: &v1::ExactDecimal,
) -> Result<(), ContractValidationError> {
    decimal.validate_contract()?;
    if decimal.unscaled[0] & 0x80 != 0 || decimal.unscaled.iter().all(|byte| *byte == 0) {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

/// A value that may be derived names its origin exactly when it is present.
pub(crate) fn validate_value_origin(
    field: &'static str,
    value_present: bool,
    origin: Option<i32>,
) -> Result<(), ContractValidationError> {
    match (value_present, origin) {
        (true, Some(origin)) => {
            known_nonzero_enum::<v1::ValueOrigin>(field, origin)?;
            Ok(())
        }
        (false, None) => Ok(()),
        (true, None) => Err(ContractValidationError::MissingField { field }),
        (false, Some(_)) => Err(ContractValidationError::InvalidValue { field }),
    }
}

pub(crate) fn validate_nonnegative_decimal(
    field: &'static str,
    decimal: &v1::ExactDecimal,
) -> Result<(), ContractValidationError> {
    decimal.validate_contract()?;
    if decimal.unscaled[0] & 0x80 != 0 {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

fn is_client_order_id_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':' | b'/')
}
