use crate::v1;
use crate::validation::{
    known_nonzero_enum, require_asset, require_nonzero_u64, require_trimmed, require_venue_symbol,
    validate_market_type, validate_nonnegative_decimal, validate_positive_decimal,
    validate_positive_duration, validate_required_timestamp_kind, validate_timestamp_kind,
    validate_venue,
};
use crate::{ContractValidationError, ValidateContract, MAX_HISTORICAL_KLINE_PAGE_SIZE};
use prost::Message;
use sha2::{Digest, Sha256};

/// What one catalog rejection says about the scope that produced it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogRejectionClass {
    /// The venue symbol is outside the contract's identity grammar. A by-design
    /// exclusion: the scope stays healthy and the instrument is simply absent.
    Identity,
    /// The instrument is nameable but the venue published unusable metadata.
    /// The scope is degraded because a tradable instrument was lost.
    Quality,
}

/// Classify one catalog rejection reason. An unknown or unspecified reason is
/// quality-class, so an unclassified defect never silently reads as healthy.
#[must_use]
pub fn rejection_class(reason: i32) -> CatalogRejectionClass {
    match v1::CatalogRejectionReason::try_from(reason) {
        Ok(v1::CatalogRejectionReason::InvalidIdentity)
        | Ok(v1::CatalogRejectionReason::InvalidSymbol)
        | Ok(v1::CatalogRejectionReason::UnsupportedMarket) => CatalogRejectionClass::Identity,
        Ok(v1::CatalogRejectionReason::MissingMetadata)
        | Ok(v1::CatalogRejectionReason::InvalidDecimal)
        | Ok(v1::CatalogRejectionReason::Unspecified)
        | Err(_) => CatalogRejectionClass::Quality,
    }
}

/// The state of one catalog answer, judged from its own rows: out-of-grammar
/// symbols are excluded by design, and only unusable venue metadata on a
/// nameable instrument degrades it.
#[must_use]
pub fn catalog_scope_state(
    instruments: &[v1::InstrumentCatalogRecord],
    rejections: &[v1::CatalogInstrumentRejection],
) -> v1::CatalogScopeState {
    let degraded = rejections
        .iter()
        .any(|rejection| rejection_class(rejection.reason) == CatalogRejectionClass::Quality);
    match (instruments.is_empty(), degraded) {
        (false, false) => v1::CatalogScopeState::Ready,
        (false, true) => v1::CatalogScopeState::Degraded,
        (true, _) => v1::CatalogScopeState::Unready,
    }
}

/// Return the continuation fingerprint for one historical-Kline query.
///
/// Continuation is deliberately excluded so every page of the same bounded
/// query carries one stable identity. Timestamp units are normalized to the
/// coarsest exact representation, so equal instants have one identity without
/// overflowing the generated `i64` scalar.
#[must_use]
pub fn historical_kline_query_fingerprint(request: &v1::HistoricalKlineRequest) -> [u8; 32] {
    let mut canonical = request.clone();
    canonical.continuation = None;
    // The class orders work; it is not part of what is asked.
    canonical.demand_class = 0;
    canonicalize_timestamp(&mut canonical.start_time);
    canonicalize_timestamp(&mut canonical.end_time_exclusive);
    Sha256::digest(canonical.encode_to_vec()).into()
}

pub(crate) fn canonicalize_timestamp(timestamp: &mut Option<v1::Timestamp>) {
    let Some(timestamp) = timestamp else {
        return;
    };
    let multiplier = match v1::TimeUnit::try_from(timestamp.unit) {
        Ok(v1::TimeUnit::Seconds) => 1_000_000_000_i128,
        Ok(v1::TimeUnit::Milliseconds) => 1_000_000_i128,
        Ok(v1::TimeUnit::Microseconds) => 1_000_i128,
        Ok(v1::TimeUnit::Nanoseconds) => 1_i128,
        Ok(v1::TimeUnit::Unspecified) | Err(_) => return,
    };
    let nanos = i128::from(timestamp.epoch_value) * multiplier;
    for (unit, candidate_multiplier) in [
        (v1::TimeUnit::Seconds, 1_000_000_000_i128),
        (v1::TimeUnit::Milliseconds, 1_000_000_i128),
        (v1::TimeUnit::Microseconds, 1_000_i128),
        (v1::TimeUnit::Nanoseconds, 1_i128),
    ] {
        if nanos.rem_euclid(candidate_multiplier) == 0 {
            if let Ok(epoch_value) = i64::try_from(nanos / candidate_multiplier) {
                timestamp.epoch_value = epoch_value;
                timestamp.unit = unit as i32;
                return;
            }
        }
    }
    unreachable!("a valid timestamp is representable in its original unit")
}

impl ValidateContract for v1::CatalogScope {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        validate_market_type(self.market_type)?;
        Ok(())
    }
}

impl ValidateContract for v1::GetCatalogStateRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        Ok(())
    }
}

impl ValidateContract for v1::CatalogScopeObservation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.scope
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "catalog_scope_observation.scope",
            })?
            .validate_contract()?;
        if self.validated {
            validate_required_timestamp_kind(
                "catalog_scope_observation.observed_at",
                self.observed_at.as_ref(),
                v1::TimestampKind::Receive,
            )?;
        } else {
            if self.observed_at.is_some() {
                return Err(ContractValidationError::InvalidValue {
                    field: "catalog_scope_observation.observed_at",
                });
            }
            if self.problem.is_none() {
                return Err(ContractValidationError::MissingField {
                    field: "catalog_scope_observation.problem",
                });
            }
        }
        if let Some(problem) = &self.problem {
            problem.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::GetCatalogStateResponse {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        for scope in &self.scopes {
            scope.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::InstrumentTradingFilters {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_positive_decimal("instrument_filters.tick_size", self.tick_size.as_ref())?;
        for step in &self.price_tick_steps {
            step.validate_contract()?;
        }
        optional_positive_decimal("instrument_filters.step_size", self.step_size.as_ref())?;
        optional_nonnegative_decimal("instrument_filters.min_price", self.min_price.as_ref())?;
        optional_nonnegative_decimal("instrument_filters.max_price", self.max_price.as_ref())?;
        optional_nonnegative_decimal(
            "instrument_filters.min_quantity",
            self.min_quantity.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "instrument_filters.max_quantity",
            self.max_quantity.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "instrument_filters.min_notional",
            self.min_notional.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "instrument_filters.market_min_quantity",
            self.market_min_quantity.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "instrument_filters.market_max_quantity",
            self.market_max_quantity.as_ref(),
        )?;
        optional_positive_decimal(
            "instrument_filters.market_step_size",
            self.market_step_size.as_ref(),
        )?;
        optional_positive_decimal(
            "instrument_filters.percent_price_multiplier_down",
            self.percent_price_multiplier_down.as_ref(),
        )?;
        optional_positive_decimal(
            "instrument_filters.percent_price_multiplier_up",
            self.percent_price_multiplier_up.as_ref(),
        )?;
        optional_nonnegative_decimal(
            "instrument_filters.market_take_bound",
            self.market_take_bound.as_ref(),
        )
    }
}

impl ValidateContract for v1::PriceTickStep {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_nonnegative_decimal(
            "price_tick_step.minimum_price",
            self.minimum_price
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "price_tick_step.minimum_price",
                })?,
        )?;
        required_positive_decimal("price_tick_step.tick_size", self.tick_size.as_ref())
    }
}

impl ValidateContract for v1::InstrumentMetadataProvenance {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(expiry) = &self.expiry_time {
            required_source_event_time("instrument_metadata_provenance.expiry_time", Some(expiry))?;
        }
        require_trimmed(
            "instrument_metadata_provenance.source_endpoint",
            &self.source_endpoint,
        )?;
        require_trimmed(
            "instrument_metadata_provenance.native_symbol",
            &self.native_symbol,
        )?;
        if let Some(value) = &self.alternate_symbol {
            require_trimmed("instrument_metadata_provenance.alternate_symbol", value)?;
        }
        if let Some(value) = &self.websocket_symbol {
            require_trimmed("instrument_metadata_provenance.websocket_symbol", value)?;
        }
        if let Some(value) = &self.native_base_asset {
            require_trimmed("instrument_metadata_provenance.native_base_asset", value)?;
        }
        if let Some(value) = &self.native_quote_asset {
            require_trimmed("instrument_metadata_provenance.native_quote_asset", value)?;
        }
        for (field, value) in [
            (
                "instrument_metadata_provenance.public_data_alias_native_symbol",
                &self.public_data_alias_native_symbol,
            ),
            (
                "instrument_metadata_provenance.instrument_type",
                &self.instrument_type,
            ),
        ] {
            if let Some(value) = value {
                require_trimmed(field, value)?;
            }
        }
        if let Some(asset) = &self.settlement_asset {
            require_asset("instrument_metadata_provenance.settlement_asset", asset)?;
        }
        known_nonzero_enum::<v1::InstrumentQuantityUnit>(
            "instrument_metadata_provenance.quantity_unit",
            self.quantity_unit,
        )?;
        optional_positive_decimal(
            "instrument_metadata_provenance.contract_size",
            self.contract_size.as_ref(),
        )?;
        if self
            .quantity_precision
            .is_some_and(|value| !(-18..=18).contains(&value))
        {
            return Err(ContractValidationError::InvalidValue {
                field: "instrument_metadata_provenance.quantity_precision",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::InstrumentCatalogRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let instrument = self
            .instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "instrument_catalog_record.instrument",
            })?;
        instrument.validate_contract()?;
        if let Some(status) = self.status {
            known_nonzero_enum::<v1::InstrumentStatus>("instrument_catalog_record.status", status)?;
        }
        if let Some(assets) = &self.spot_commission_assets {
            require_asset("spot_commission_assets.buy_asset", &assets.buy_asset)?;
            require_asset("spot_commission_assets.sell_asset", &assets.sell_asset)?;
        }
        match (
            &self.futures_contract,
            instrument.market_type == v1::MarketType::Futures as i32,
        ) {
            (Some(contract), true) => {
                known_nonzero_enum::<v1::FuturesContractKind>(
                    "futures_contract.kind",
                    contract.kind,
                )?;
                require_asset(
                    "futures_contract.settlement_asset",
                    &contract.settlement_asset,
                )?;
            }
            (None, true) => {
                return Err(ContractValidationError::MissingField {
                    field: "instrument_catalog_record.futures_contract",
                })
            }
            (Some(_), false) => {
                return Err(ContractValidationError::InvalidValue {
                    field: "instrument_catalog_record.futures_contract",
                })
            }
            (None, false) => {}
        }
        require_asset("instrument_catalog_record.base_asset", &self.base_asset)?;
        require_asset("instrument_catalog_record.quote_asset", &self.quote_asset)?;
        if self.base_asset == self.quote_asset {
            return Err(ContractValidationError::InvalidValue {
                field: "instrument_catalog_record.asset_pair",
            });
        }
        self.filters
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "instrument_catalog_record.filters",
            })?
            .validate_contract()?;
        if self.supported_families.is_empty()
            && self
                .provenance
                .as_ref()
                .is_none_or(|provenance| provenance.public_data_alias_native_symbol.is_none())
        {
            return Err(ContractValidationError::MissingField {
                field: "instrument_catalog_record.supported_families",
            });
        }
        for (index, family) in self.supported_families.iter().copied().enumerate() {
            known_nonzero_enum::<v1::EventFamily>(
                "instrument_catalog_record.supported_families",
                family,
            )?;
            if self.supported_families[..index].contains(&family) {
                return Err(ContractValidationError::InvalidValue {
                    field: "instrument_catalog_record.supported_families",
                });
            }
        }
        // Every venue's row states where its facts came from.
        self.provenance
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "instrument_catalog_record.provenance",
            })?;
        if let Some(provenance) = &self.provenance {
            provenance.validate_contract()?;
        }
        for (index, admitted) in self.admitted_depth_levels.iter().enumerate() {
            admitted.validate_contract()?;
            if !self.supported_families.contains(&admitted.family) {
                return Err(ContractValidationError::InvalidValue {
                    field: "instrument_catalog_record.admitted_depth_levels",
                });
            }
            if self.admitted_depth_levels[..index]
                .iter()
                .any(|existing| existing.family == admitted.family)
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "instrument_catalog_record.admitted_depth_levels",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::AdmittedDepthLevels {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let family =
            known_nonzero_enum::<v1::EventFamily>("admitted_depth_levels.family", self.family)?;
        if !matches!(
            family,
            v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot
        ) {
            return Err(ContractValidationError::InvalidValue {
                field: "admitted_depth_levels.family",
            });
        }
        if self.levels_per_side.is_empty() && !self.native_full {
            return Err(ContractValidationError::MissingField {
                field: "admitted_depth_levels.levels_per_side",
            });
        }
        for (index, levels) in self.levels_per_side.iter().copied().enumerate() {
            if levels == 0 || self.levels_per_side[..index].contains(&levels) {
                return Err(ContractValidationError::InvalidValue {
                    field: "admitted_depth_levels.levels_per_side",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::CatalogInstrumentRejection {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if let Some(venue_symbol) = &self.venue_symbol {
            require_venue_symbol("catalog_instrument_rejection.venue_symbol", venue_symbol)?;
        }
        known_nonzero_enum::<v1::CatalogRejectionReason>(
            "catalog_instrument_rejection.reason",
            self.reason,
        )?;
        self.problem
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "catalog_instrument_rejection.problem",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::CatalogSnapshot {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = self
            .scope
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "catalog_snapshot.scope",
            })?;
        scope.validate_contract()?;
        let state =
            known_nonzero_enum::<v1::CatalogScopeState>("catalog_snapshot.state", self.state)?;
        validate_required_timestamp_kind(
            "catalog_snapshot.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Receive,
        )?;
        for (index, instrument) in self.instruments.iter().enumerate() {
            instrument.validate_contract()?;
            let identity =
                instrument
                    .instrument
                    .as_ref()
                    .ok_or(ContractValidationError::MissingField {
                        field: "instrument_catalog_record.instrument",
                    })?;
            if identity.venue != scope.venue || identity.market_type != scope.market_type {
                return Err(ContractValidationError::InvalidValue {
                    field: "catalog_snapshot.instruments.scope",
                });
            }
            if self.instruments[..index]
                .iter()
                .any(|previous| previous.instrument == instrument.instrument)
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "catalog_snapshot.instruments",
                });
            }
        }
        for rejection in &self.rejections {
            rejection.validate_contract()?;
        }
        if let Some(problem) = &self.refresh_problem {
            problem.validate_contract()?;
        }
        if self.historical_kline_retention_candles == Some(0) {
            return Err(ContractValidationError::InvalidValue {
                field: "catalog_snapshot.historical_kline_retention_candles",
            });
        }
        if state == v1::CatalogScopeState::Ready && self.instruments.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "catalog_snapshot.instruments",
            });
        }
        if state == v1::CatalogScopeState::Ready
            && self.rejections.iter().any(|rejection| {
                rejection_class(rejection.reason) == CatalogRejectionClass::Quality
            })
        {
            return Err(ContractValidationError::InvalidValue {
                field: "catalog_snapshot.state",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::ListCatalogRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.scope
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "list_catalog_request.scope",
            })?
            .validate_contract()?;
        if let Some(venue_symbol) = &self.venue_symbol {
            require_venue_symbol("list_catalog_request.venue_symbol", venue_symbol)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::ListCatalogResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::list_catalog_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Snapshot(snapshot)) => snapshot.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "list_catalog_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::FundingRateSnapshot {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.value
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "funding_rate_snapshot.value",
            })?
            .validate_contract()?;
        if let Some(source_timestamp) = &self.source_timestamp {
            validate_timestamp_kind(
                "funding_rate_snapshot.source_timestamp",
                source_timestamp,
                v1::TimestampKind::SourceEvent,
            )?;
        }
        validate_required_timestamp_kind(
            "funding_rate_snapshot.receive_timestamp",
            self.receive_timestamp.as_ref(),
            v1::TimestampKind::Receive,
        )?;
        if let Some(interval) = &self.settlement_interval {
            validate_positive_duration(
                "funding_rate_snapshot.settlement_interval",
                Some(interval),
            )?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::FundingRateQueryItem {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::funding_rate_query_item::Outcome;

        let instrument = self
            .instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "funding_rate_query_item.instrument",
            })?;
        instrument.validate_contract()?;
        match self.outcome.as_ref() {
            Some(Outcome::Snapshot(snapshot)) => {
                require_futures_instrument("funding_rate_query_item.instrument", instrument)?;
                snapshot.validate_contract()
            }
            Some(Outcome::NotObserved(_)) => {
                require_futures_instrument("funding_rate_query_item.instrument", instrument)
            }
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "funding_rate_query_item.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::FundingRateBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_unique_funding_items(&self.items)
    }
}

impl ValidateContract for v1::GetFundingRatesRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_unique_instruments("get_funding_rates_request.instruments", &self.instruments)
    }
}

impl ValidateContract for v1::GetFundingRatesResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_funding_rates_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Batch(batch)) => batch.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "get_funding_rates_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::OpenInterestSnapshot {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.value
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "open_interest_snapshot.value",
            })?
            .validate_contract()?;
        if let Some(source_timestamp) = &self.source_timestamp {
            validate_timestamp_kind(
                "open_interest_snapshot.source_timestamp",
                source_timestamp,
                v1::TimestampKind::SourceEvent,
            )?;
        }
        validate_required_timestamp_kind(
            "open_interest_snapshot.receive_timestamp",
            self.receive_timestamp.as_ref(),
            v1::TimestampKind::Receive,
        )
    }
}

impl ValidateContract for v1::OpenInterestQueryItem {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::open_interest_query_item::Outcome;

        let instrument = self
            .instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "open_interest_query_item.instrument",
            })?;
        instrument.validate_contract()?;
        match self.outcome.as_ref() {
            Some(Outcome::Snapshot(snapshot)) => {
                require_futures_instrument("open_interest_query_item.instrument", instrument)?;
                snapshot.validate_contract()
            }
            Some(Outcome::NotObserved(_)) => {
                require_futures_instrument("open_interest_query_item.instrument", instrument)
            }
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "open_interest_query_item.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::OpenInterestBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.items.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "open_interest_batch.items",
            });
        }
        for (index, item) in self.items.iter().enumerate() {
            item.validate_contract()?;
            if self.items[..index]
                .iter()
                .any(|previous| previous.instrument == item.instrument)
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "open_interest_batch.items",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::GetOpenInterestRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_unique_instruments("get_open_interest_request.instruments", &self.instruments)
    }
}

impl ValidateContract for v1::GetOpenInterestResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_open_interest_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Batch(batch)) => batch.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "get_open_interest_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::SignedDuration {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::TimeUnit>("signed_duration.unit", self.unit)?;
        Ok(())
    }
}

impl ValidateContract for v1::GetExchangeTimeRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.scope
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "get_exchange_time_request.scope",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::ExchangeTimeSnapshot {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.scope
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "exchange_time_snapshot.scope",
            })?
            .validate_contract()?;
        validate_required_timestamp_kind(
            "exchange_time_snapshot.server_time",
            self.server_time.as_ref(),
            v1::TimestampKind::SourceEvent,
        )?;
        validate_required_timestamp_kind(
            "exchange_time_snapshot.receive_timestamp",
            self.receive_timestamp.as_ref(),
            v1::TimestampKind::Receive,
        )?;
        self.clock_offset
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "exchange_time_snapshot.clock_offset",
            })?
            .validate_contract()?;
        self.round_trip_time
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "exchange_time_snapshot.round_trip_time",
            })?
            .validate_contract()?;
        self.freshness
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "exchange_time_snapshot.freshness",
            })?
            .validate_contract()?;
        known_nonzero_enum::<v1::ExchangeClockSafety>(
            "exchange_time_snapshot.safety",
            self.safety,
        )?;
        Ok(())
    }
}

impl ValidateContract for v1::GetExchangeTimeResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_exchange_time_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Snapshot(snapshot)) => snapshot.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "get_exchange_time_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::RateLimitWindow {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::RateLimitWindowKind>("rate_limit_window.kind", self.kind)?;
        let window = self
            .window
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "rate_limit_window.window",
            })?;
        validate_positive_duration("rate_limit_window.window", Some(window))?;
        if let Some(limit) = self.limit {
            require_nonzero_u64("rate_limit_window.limit", limit)?;
        }
        known_nonzero_enum::<v1::RateCountSource>(
            "rate_limit_window.used_source",
            self.used_source,
        )?;
        if self.limit.is_some_and(|limit| self.reserved > limit) {
            return Err(ContractValidationError::InvalidValue {
                field: "rate_limit_window.reserved",
            });
        }
        if let Some(resets_at) = &self.resets_at {
            validate_timestamp_kind(
                "rate_limit_window.resets_at",
                resets_at,
                v1::TimestampKind::Producer,
            )?;
        }
        if let Some(retry_after) = &self.retry_after {
            retry_after.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::RateLimitState {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = self
            .scope
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "rate_limit_state.scope",
            })?;
        scope.validate_contract()?;
        let scope_kind = known_nonzero_enum::<v1::RateLimitScopeKind>(
            "rate_limit_state.scope_kind",
            self.scope_kind,
        )?;
        if let Some(account) = &self.account {
            account.validate_contract()?;
            if account.venue != scope.venue {
                return Err(ContractValidationError::InvalidValue {
                    field: "rate_limit_state.account.venue",
                });
            }
        }
        let account_required = matches!(
            scope_kind,
            v1::RateLimitScopeKind::Uid | v1::RateLimitScopeKind::Account
        );
        if account_required != self.account.is_some() {
            return Err(ContractValidationError::InvalidValue {
                field: "rate_limit_state.account",
            });
        }
        known_nonzero_enum::<v1::RateLimitOperationClass>(
            "rate_limit_state.operation_class",
            self.operation_class,
        )?;
        if self.windows.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "rate_limit_state.windows",
            });
        }
        for (index, window) in self.windows.iter().enumerate() {
            window.validate_contract()?;
            if self.windows[..index]
                .iter()
                .any(|previous| previous.kind == window.kind && previous.window == window.window)
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "rate_limit_state.windows",
                });
            }
        }
        known_nonzero_enum::<v1::RateLimitAvailability>(
            "rate_limit_state.availability",
            self.availability,
        )?;
        validate_required_timestamp_kind(
            "rate_limit_state.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::GetRateLimitStateRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.scope
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "get_rate_limit_state_request.scope",
            })?
            .validate_contract()?;
        if let Some(operation_class) = self.operation_class {
            known_nonzero_enum::<v1::RateLimitOperationClass>(
                "get_rate_limit_state_request.operation_class",
                operation_class,
            )?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::RateLimitStateBatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.states.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "rate_limit_state_batch.states",
            });
        }
        for state in &self.states {
            state.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::GetRateLimitStateResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_rate_limit_state_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Batch(batch)) => batch.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "get_rate_limit_state_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::HistoricalKlineContinuation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_required_timestamp_kind(
            "historical_kline_continuation.next_open_time",
            self.next_open_time.as_ref(),
            v1::TimestampKind::SourceEvent,
        )?;
        if self.query_fingerprint_sha256.len() != 32 {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_kline_continuation.query_fingerprint_sha256",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalKlineRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "historical_kline_request.instrument",
            })?
            .validate_contract()?;
        require_trimmed("historical_kline_request.interval", &self.interval)?;
        known_nonzero_enum::<v1::DemandClass>(
            "historical_kline_request.demand_class",
            self.demand_class,
        )?;
        let start = required_source_event_time(
            "historical_kline_request.start_time",
            self.start_time.as_ref(),
        )?;
        let end = required_source_event_time(
            "historical_kline_request.end_time_exclusive",
            self.end_time_exclusive.as_ref(),
        )?;
        if start >= end {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_kline_request.time_range",
            });
        }
        if self.page_size == 0 || self.page_size > MAX_HISTORICAL_KLINE_PAGE_SIZE {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_kline_request.page_size",
            });
        }
        if let Some(continuation) = &self.continuation {
            continuation.validate_contract()?;
            let next = timestamp_nanos(continuation.next_open_time.as_ref().ok_or(
                ContractValidationError::MissingField {
                    field: "historical_kline_continuation.next_open_time",
                },
            )?)?;
            if next <= start || next >= end {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_kline_request.continuation",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalKline {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let open =
            required_source_event_time("historical_kline.open_time", self.open_time.as_ref())?;
        let close = crate::market_data::required_close_time(
            "historical_kline.close_time",
            self.close_time.as_ref(),
        )?;
        if open >= close {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_kline.time_range",
            });
        }
        let value = self
            .value
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "historical_kline.value",
            })?;
        value.validate_contract()?;
        let value_open = timestamp_nanos(value.open_time.as_ref().ok_or(
            ContractValidationError::MissingField {
                field: "kline.open_time",
            },
        )?)?;
        let value_close = timestamp_nanos(value.close_time.as_ref().ok_or(
            ContractValidationError::MissingField {
                field: "kline.close_time",
            },
        )?)?;
        if value_open != open || value_close != close {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_kline.value.time_range",
            });
        }
        if value.is_final != Some(true) {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_kline.value.is_final",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalKlinePage {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "historical_kline_page.instrument",
            })?
            .validate_contract()?;
        let mut previous_open = None;
        let mut interval: Option<&str> = None;
        for kline in &self.klines {
            kline.validate_contract()?;
            let open = timestamp_nanos(kline.open_time.as_ref().ok_or(
                ContractValidationError::MissingField {
                    field: "historical_kline.open_time",
                },
            )?)?;
            if previous_open.is_some_and(|previous| open <= previous) {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_kline_page.klines.order",
                });
            }
            previous_open = Some(open);
            let current_interval = kline
                .value
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "historical_kline.value",
                })?
                .interval
                .as_str();
            if interval.is_some_and(|expected| expected != current_interval) {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_kline_page.klines.interval",
                });
            }
            interval = Some(current_interval);
        }
        if let Some(continuation) = &self.continuation {
            continuation.validate_contract()?;
            let next = timestamp_nanos(continuation.next_open_time.as_ref().ok_or(
                ContractValidationError::MissingField {
                    field: "historical_kline_continuation.next_open_time",
                },
            )?)?;
            if previous_open.is_some_and(|previous| next <= previous) {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_kline_page.continuation",
                });
            }
        }
        if let Some(observed_at) = &self.observed_at {
            validate_timestamp_kind(
                "historical_kline_page.observed_at",
                observed_at,
                v1::TimestampKind::Receive,
            )?;
        } else if !self.klines.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "historical_kline_page.observed_at",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalKlineResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::historical_kline_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Page(page)) => page.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "historical_kline_result.outcome",
            }),
        }
    }
}

/// The page identity of a mark-price query, without its continuation and class.
#[must_use]
pub fn historical_mark_price_kline_query_fingerprint(
    request: &v1::HistoricalMarkPriceKlineRequest,
) -> [u8; 32] {
    let mut canonical = request.clone();
    canonical.continuation = None;
    canonical.demand_class = 0;
    canonicalize_timestamp(&mut canonical.start_time);
    canonicalize_timestamp(&mut canonical.end_time_exclusive);
    Sha256::digest(canonical.encode_to_vec()).into()
}

/// The page identity of a funding-rate query, without its continuation and class.
#[must_use]
pub fn historical_funding_rate_query_fingerprint(
    request: &v1::HistoricalFundingRateRequest,
) -> [u8; 32] {
    let mut canonical = request.clone();
    canonical.continuation = None;
    canonical.demand_class = 0;
    canonicalize_timestamp(&mut canonical.start_time);
    canonicalize_timestamp(&mut canonical.end_time_exclusive);
    Sha256::digest(canonical.encode_to_vec()).into()
}

/// A history request's futures instrument, class and half-open window.
fn futures_history_window(
    field: &'static str,
    instrument: Option<&v1::InstrumentIdentity>,
    demand_class: i32,
    start_time: Option<&v1::Timestamp>,
    end_time_exclusive: Option<&v1::Timestamp>,
) -> Result<(i128, i128), ContractValidationError> {
    let instrument = instrument.ok_or(ContractValidationError::MissingField { field })?;
    instrument.validate_contract()?;
    if instrument.market_type != v1::MarketType::Futures as i32 {
        return Err(ContractValidationError::InvalidValue { field });
    }
    known_nonzero_enum::<v1::DemandClass>(field, demand_class)?;
    let start = required_source_event_time(field, start_time)?;
    let end = required_source_event_time(field, end_time_exclusive)?;
    if start >= end {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok((start, end))
}

impl ValidateContract for v1::HistoricalMarkPriceKlineRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let (start, end) = futures_history_window(
            "historical_mark_price_kline_request",
            self.instrument.as_ref(),
            self.demand_class,
            self.start_time.as_ref(),
            self.end_time_exclusive.as_ref(),
        )?;
        require_trimmed(
            "historical_mark_price_kline_request.interval",
            &self.interval,
        )?;
        if self.page_size == 0 || self.page_size > MAX_HISTORICAL_KLINE_PAGE_SIZE {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_mark_price_kline_request.page_size",
            });
        }
        if let Some(continuation) = &self.continuation {
            continuation.validate_contract()?;
            let next = timestamp_nanos(continuation.next_open_time.as_ref().ok_or(
                ContractValidationError::MissingField {
                    field: "historical_kline_continuation.next_open_time",
                },
            )?)?;
            if next <= start || next >= end {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_mark_price_kline_request.continuation",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalMarkPriceKline {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let open = required_source_event_time(
            "historical_mark_price_kline.open_time",
            self.open_time.as_ref(),
        )?;
        let close = crate::market_data::required_close_time(
            "historical_mark_price_kline.close_time",
            self.close_time.as_ref(),
        )?;
        if open >= close {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_mark_price_kline.time_range",
            });
        }
        for (field, value) in [
            ("historical_mark_price_kline.open", self.open.as_ref()),
            ("historical_mark_price_kline.high", self.high.as_ref()),
            ("historical_mark_price_kline.low", self.low.as_ref()),
            ("historical_mark_price_kline.close", self.close.as_ref()),
        ] {
            required_positive_decimal(field, value)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalMarkPriceKlinePage {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "historical_mark_price_kline_page.instrument",
            })?
            .validate_contract()?;
        let mut previous_open = None;
        for kline in &self.klines {
            kline.validate_contract()?;
            let open = timestamp_nanos(kline.open_time.as_ref().ok_or(
                ContractValidationError::MissingField {
                    field: "historical_mark_price_kline.open_time",
                },
            )?)?;
            if previous_open.is_some_and(|previous| open <= previous) {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_mark_price_kline_page.klines.order",
                });
            }
            previous_open = Some(open);
        }
        if let Some(continuation) = &self.continuation {
            continuation.validate_contract()?;
            let next = timestamp_nanos(continuation.next_open_time.as_ref().ok_or(
                ContractValidationError::MissingField {
                    field: "historical_kline_continuation.next_open_time",
                },
            )?)?;
            if previous_open.is_some_and(|previous| next <= previous) {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_mark_price_kline_page.continuation",
                });
            }
        }
        if let Some(observed_at) = &self.observed_at {
            validate_timestamp_kind(
                "historical_mark_price_kline_page.observed_at",
                observed_at,
                v1::TimestampKind::Receive,
            )?;
        } else if !self.klines.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "historical_mark_price_kline_page.observed_at",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalMarkPriceKlineResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::historical_mark_price_kline_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Page(page)) => page.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "historical_mark_price_kline_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::HistoricalFundingRateIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_source_event_time(
            "historical_funding_rate_identity.funding_time",
            self.funding_time.as_ref(),
        )?;
        if let Some(kind) = &self.rate_type {
            require_trimmed("historical_funding_rate_identity.rate_type", kind)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalFundingRateContinuation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let start = required_source_event_time(
            "historical_funding_rate_continuation.start_time",
            self.start_time.as_ref(),
        )?;
        let end = required_source_event_time(
            "historical_funding_rate_continuation.end_time_exclusive",
            self.end_time_exclusive.as_ref(),
        )?;
        if start >= end || self.query_fingerprint_sha256.len() != 32 {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_funding_rate_continuation",
            });
        }
        for (index, row) in self.boundary_rows.iter().enumerate() {
            row.validate_contract()?;
            let time = timestamp_nanos(
                row.funding_time
                    .as_ref()
                    .expect("validated identity has a time"),
            )?;
            if time < start || time >= end || self.boundary_rows[..index].contains(row) {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_funding_rate_continuation.boundary_rows",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalFundingRateRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let (start, end) = futures_history_window(
            "historical_funding_rate_request",
            self.instrument.as_ref(),
            self.demand_class,
            self.start_time.as_ref(),
            self.end_time_exclusive.as_ref(),
        )?;
        if self.page_size == 0 || self.page_size > MAX_HISTORICAL_KLINE_PAGE_SIZE {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_funding_rate_request.page_size",
            });
        }
        if let Some(continuation) = &self.continuation {
            continuation.validate_contract()?;
            let remaining_start = timestamp_nanos(
                continuation
                    .start_time
                    .as_ref()
                    .expect("validated continuation has a start"),
            )?;
            let remaining_end = timestamp_nanos(
                continuation
                    .end_time_exclusive
                    .as_ref()
                    .expect("validated continuation has an end"),
            )?;
            if remaining_start < start || remaining_end > end {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_funding_rate_request.continuation",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalFundingRate {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_source_event_time(
            "historical_funding_rate.funding_time",
            self.funding_time.as_ref(),
        )?;
        self.rate
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "historical_funding_rate.rate",
            })?
            .validate_contract()?;
        if let Some(mark) = &self.mark_price {
            required_positive_decimal("historical_funding_rate.mark_price", Some(mark))?;
        }
        if let Some(kind) = &self.rate_type {
            require_trimmed("historical_funding_rate.rate_type", kind)?;
        }
        if self.interval_ms == Some(0) {
            return Err(ContractValidationError::InvalidValue {
                field: "historical_funding_rate.interval_ms",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::HistoricalFundingRatePage {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "historical_funding_rate_page.instrument",
            })?
            .validate_contract()?;
        let mut previous = None;
        for rate in &self.rates {
            rate.validate_contract()?;
            let time = timestamp_nanos(
                rate.funding_time
                    .as_ref()
                    .expect("validated funding rate has a time"),
            )?;
            let identity = (time, rate.rate_type.as_deref());
            if previous.is_some_and(|previous| identity <= previous) {
                return Err(ContractValidationError::InvalidValue {
                    field: "historical_funding_rate_page.rates.order",
                });
            }
            previous = Some(identity);
        }
        if let Some(continuation) = &self.continuation {
            continuation.validate_contract()?;
        }
        validate_required_timestamp_kind(
            "historical_funding_rate_page.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Receive,
        )
    }
}

impl ValidateContract for v1::HistoricalFundingRateResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::historical_funding_rate_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Page(page)) => page.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "historical_funding_rate_result.outcome",
            }),
        }
    }
}

impl ValidateContract for v1::GetRiskTiersRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let instrument = self
            .instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "get_risk_tiers_request.instrument",
            })?;
        instrument.validate_contract()?;
        if instrument.market_type != v1::MarketType::Futures as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "get_risk_tiers_request.instrument.market_type",
            });
        }
        known_nonzero_enum::<v1::DemandClass>(
            "get_risk_tiers_request.demand_class",
            self.demand_class,
        )?;
        Ok(())
    }
}

impl ValidateContract for v1::GetRiskTiersResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::get_risk_tiers_result::Outcome;

        match self.outcome.as_ref() {
            Some(Outcome::Table(table)) => table.validate_contract(),
            Some(Outcome::Problem(problem)) => problem.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "get_risk_tiers_result.outcome",
            }),
        }
    }
}

pub(crate) fn required_positive_decimal(
    field: &'static str,
    decimal: Option<&v1::ExactDecimal>,
) -> Result<(), ContractValidationError> {
    validate_positive_decimal(
        field,
        decimal.ok_or(ContractValidationError::MissingField { field })?,
    )
}

fn optional_positive_decimal(
    field: &'static str,
    decimal: Option<&v1::ExactDecimal>,
) -> Result<(), ContractValidationError> {
    match decimal {
        Some(decimal) => validate_positive_decimal(field, decimal),
        None => Ok(()),
    }
}

fn optional_nonnegative_decimal(
    field: &'static str,
    decimal: Option<&v1::ExactDecimal>,
) -> Result<(), ContractValidationError> {
    match decimal {
        Some(decimal) => validate_nonnegative_decimal(field, decimal),
        None => Ok(()),
    }
}

fn validate_unique_instruments(
    field: &'static str,
    instruments: &[v1::InstrumentIdentity],
) -> Result<(), ContractValidationError> {
    if instruments.is_empty() {
        return Err(ContractValidationError::MissingField { field });
    }
    for (index, instrument) in instruments.iter().enumerate() {
        instrument.validate_contract()?;
        if instruments[..index].contains(instrument) {
            return Err(ContractValidationError::InvalidValue { field });
        }
    }
    Ok(())
}

fn validate_unique_funding_items(
    items: &[v1::FundingRateQueryItem],
) -> Result<(), ContractValidationError> {
    if items.is_empty() {
        return Err(ContractValidationError::MissingField {
            field: "funding_rate_batch.items",
        });
    }
    for (index, item) in items.iter().enumerate() {
        item.validate_contract()?;
        if items[..index]
            .iter()
            .any(|previous| previous.instrument == item.instrument)
        {
            return Err(ContractValidationError::InvalidValue {
                field: "funding_rate_batch.items",
            });
        }
    }
    Ok(())
}

fn require_futures_instrument(
    field: &'static str,
    instrument: &v1::InstrumentIdentity,
) -> Result<(), ContractValidationError> {
    if instrument.market_type != v1::MarketType::Futures as i32 {
        return Err(ContractValidationError::InvalidValue { field });
    }
    Ok(())
}

pub(crate) fn required_source_event_time(
    field: &'static str,
    timestamp: Option<&v1::Timestamp>,
) -> Result<i128, ContractValidationError> {
    let timestamp = timestamp.ok_or(ContractValidationError::MissingField { field })?;
    validate_timestamp_kind(field, timestamp, v1::TimestampKind::SourceEvent)?;
    timestamp_nanos(timestamp)
}

pub(crate) fn timestamp_nanos(timestamp: &v1::Timestamp) -> Result<i128, ContractValidationError> {
    let unit = known_nonzero_enum::<v1::TimeUnit>("timestamp.unit", timestamp.unit)?;
    let multiplier = match unit {
        v1::TimeUnit::Nanoseconds => 1_i128,
        v1::TimeUnit::Microseconds => 1_000_i128,
        v1::TimeUnit::Milliseconds => 1_000_000_i128,
        v1::TimeUnit::Seconds => 1_000_000_000_i128,
        v1::TimeUnit::Unspecified => unreachable!(),
    };
    Ok(i128::from(timestamp.epoch_value) * multiplier)
}
