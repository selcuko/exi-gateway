use exi_contract::v1;
use exi_contract::{
    catalog_scope_state, is_venue_symbol, rejection_class, CatalogRejectionClass,
    ContractValidationError, ValidateContract,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CatalogBuildError {
    #[error("invalid catalog contract value: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("catalog observation timestamp must have RECEIVE meaning")]
    InvalidObservationTimestamp,
    #[error("catalog record does not match the requested venue/market scope")]
    ScopeMismatch,
    #[error("catalog contains a duplicate instrument identity")]
    DuplicateInstrument,
    #[error("catalog contains a duplicate rejection identity")]
    DuplicateRejection,
}

/// Why a venue's catalog decoder refused one instrument.
pub struct CatalogIssue {
    pub reason: v1::CatalogRejectionReason,
    pub detail: String,
}

impl CatalogIssue {
    pub fn invalid_identity(detail: impl Into<String>) -> Self {
        Self::new(v1::CatalogRejectionReason::InvalidIdentity, detail)
    }

    pub fn missing_metadata(detail: impl Into<String>) -> Self {
        Self::new(v1::CatalogRejectionReason::MissingMetadata, detail)
    }

    pub fn invalid_decimal(detail: impl Into<String>) -> Self {
        Self::new(v1::CatalogRejectionReason::InvalidDecimal, detail)
    }

    pub fn unsupported_market(detail: impl Into<String>) -> Self {
        Self::new(v1::CatalogRejectionReason::UnsupportedMarket, detail)
    }

    fn new(reason: v1::CatalogRejectionReason, detail: impl Into<String>) -> Self {
        Self {
            reason,
            detail: detail.into(),
        }
    }

    /// The rejection the catalog records. A candidate symbol that is not
    /// valid under the contract grammar is not recorded as the venue symbol.
    #[must_use]
    pub fn rejection(
        self,
        error_id: u32,
        title: &str,
        canonical_symbol: Option<String>,
    ) -> v1::CatalogInstrumentRejection {
        let venue_symbol = canonical_symbol.filter(|symbol| is_venue_symbol(symbol));
        let (category, retry_disposition) = match rejection_class(self.reason as i32) {
            CatalogRejectionClass::Identity => (
                v1::ProblemCategory::Capability,
                v1::RetryDisposition::Terminal,
            ),
            CatalogRejectionClass::Quality => (
                v1::ProblemCategory::Upstream,
                v1::RetryDisposition::Retryable,
            ),
        };
        v1::CatalogInstrumentRejection {
            venue_symbol,
            reason: self.reason as i32,
            problem: Some(v1::Problem {
                error_id,
                category: category as i32,
                title: title.to_owned(),
                detail: self.detail,
                retry_disposition: retry_disposition as i32,
                retry_after: None,
                field_violations: Vec::new(),
                authenticated_transport_incident: None,
                historical_refusal: None,
                instrument: None,
                fills_history_refusal: None,
            }),
        }
    }
}

pub struct CatalogSnapshotBuilder {
    scope: v1::CatalogScope,
    observed_at: v1::Timestamp,
    instruments: Vec<v1::InstrumentCatalogRecord>,
    rejections: Vec<v1::CatalogInstrumentRejection>,
}

impl CatalogSnapshotBuilder {
    pub fn new(
        scope: v1::CatalogScope,
        observed_at: v1::Timestamp,
    ) -> Result<Self, CatalogBuildError> {
        scope.validate_contract()?;
        observed_at.validate_contract()?;
        if observed_at.kind != v1::TimestampKind::Receive as i32 {
            return Err(CatalogBuildError::InvalidObservationTimestamp);
        }
        Ok(Self {
            scope,
            observed_at,
            instruments: Vec::new(),
            rejections: Vec::new(),
        })
    }

    pub fn accept(
        &mut self,
        instrument: v1::InstrumentCatalogRecord,
    ) -> Result<(), CatalogBuildError> {
        instrument.validate_contract()?;
        let identity = instrument
            .instrument
            .as_ref()
            .expect("catalog record was validated as having an identity");
        if identity.venue != self.scope.venue || identity.market_type != self.scope.market_type {
            return Err(CatalogBuildError::ScopeMismatch);
        }
        if self
            .instruments
            .iter()
            .any(|existing| existing.instrument == instrument.instrument)
        {
            return Err(CatalogBuildError::DuplicateInstrument);
        }
        self.instruments.push(instrument);
        Ok(())
    }

    pub fn reject(
        &mut self,
        rejection: v1::CatalogInstrumentRejection,
    ) -> Result<(), CatalogBuildError> {
        rejection.validate_contract()?;
        if rejection.venue_symbol.is_some()
            && self.rejections.iter().any(|existing| {
                existing.venue_symbol == rejection.venue_symbol
                    && existing.reason == rejection.reason
            })
        {
            return Err(CatalogBuildError::DuplicateRejection);
        }
        self.rejections.push(rejection);
        Ok(())
    }

    pub fn build(mut self) -> Result<v1::CatalogSnapshot, CatalogBuildError> {
        self.instruments.sort_by(|left, right| {
            left.instrument
                .as_ref()
                .map(|identity| identity.venue_symbol.as_str())
                .cmp(
                    &right
                        .instrument
                        .as_ref()
                        .map(|identity| identity.venue_symbol.as_str()),
                )
        });
        self.rejections.sort_by(|left, right| {
            left.venue_symbol
                .as_deref()
                .cmp(&right.venue_symbol.as_deref())
                .then_with(|| left.reason.cmp(&right.reason))
        });
        let state = catalog_scope_state(&self.instruments, &self.rejections);
        let historical_kline_retention_candles = v1::ExiVenue::try_from(self.scope.venue)
            .ok()
            .zip(v1::MarketType::try_from(self.scope.market_type).ok())
            .and_then(|(venue, market)| {
                crate::venue_registry::find_declaration(venue)?.market(market)
            })
            .and_then(|market| market.kline_retention_candles);
        let snapshot = v1::CatalogSnapshot {
            scope: Some(self.scope),
            state: state as i32,
            observed_at: Some(self.observed_at),
            instruments: self.instruments,
            rejections: self.rejections,
            refresh_problem: None,
            historical_kline_retention_candles,
        };
        snapshot.validate_contract()?;
        Ok(snapshot)
    }
}

/// What one read of a venue's catalog says about a canonical symbol.
#[derive(Debug)]
pub enum CatalogLookup<T> {
    /// The market's catalog has not been read since EXI started.
    NotLoaded,
    /// The market's catalog was read and does not carry the symbol.
    Missing,
    /// The market's catalog was read and carries the instrument.
    Present(Arc<T>),
}

impl<T> CatalogLookup<T> {
    /// The instrument, or the caller's error for a catalog not read yet or
    /// for a read catalog that lacks the symbol.
    pub fn resolve<E>(
        self,
        not_read: impl FnOnce() -> E,
        missing: impl FnOnce() -> E,
    ) -> Result<Arc<T>, E> {
        match self {
            Self::Present(instrument) => Ok(instrument),
            Self::NotLoaded => Err(not_read()),
            Self::Missing => Err(missing()),
        }
    }
}

/// The cause a venue error carries when the catalog it needed has not been
/// read yet. Dispatch finds it in the error's source chain and answers with
/// the retryable catalog problem.
#[derive(Debug, Error)]
#[error("the venue catalog for this market has not been read yet")]
pub struct CatalogNotRead;

/// The problem a request answers while the catalog it needs has not been read
/// since EXI started. Discovery publishes a market's snapshot only after the
/// venue adapter installed it, so a retry once discovery completes finds it.
pub const CATALOG_NOT_DISCOVERED_ERROR_ID: u32 = 7_614;

#[must_use]
pub fn catalog_not_discovered_problem() -> v1::Problem {
    super::language::problem(
        CATALOG_NOT_DISCOVERED_ERROR_ID,
        v1::ProblemCategory::Dependency,
        "Catalog discovery has not completed",
        "EXI has no validated catalog snapshot for this venue and market.",
        v1::RetryDisposition::Retryable,
    )
}

/// Instruments of one catalog, grouped by market.
///
/// Values are shared, so resolving an event's instrument copies a reference
/// instead of the record, and a lookup borrows the symbol rather than
/// allocating a map key. A venue installs a market's scope wholesale, so an
/// entry is immutable after insertion.
pub struct MarketInstruments<T> {
    by_market: BTreeMap<i32, BTreeMap<String, Arc<T>>>,
}

impl<T> Default for MarketInstruments<T> {
    fn default() -> Self {
        Self {
            by_market: BTreeMap::new(),
        }
    }
}

impl<T> MarketInstruments<T> {
    #[must_use]
    pub fn get(&self, market: i32, symbol: &str) -> Option<Arc<T>> {
        self.by_market.get(&market)?.get(symbol).cloned()
    }

    #[must_use]
    pub fn get_ref(&self, market: i32, symbol: &str) -> Option<&T> {
        self.by_market.get(&market)?.get(symbol).map(AsRef::as_ref)
    }

    /// Classify a symbol against one market, given the markets whose catalog
    /// has been read.
    ///
    /// The caller reads `loaded_markets` and these instruments under the same
    /// lock. Read separately, a scope installed between the two reads makes a
    /// catalog still loading look read and lacking the symbol.
    #[must_use]
    pub fn lookup(
        &self,
        loaded_markets: &BTreeSet<i32>,
        market: i32,
        symbol: &str,
    ) -> CatalogLookup<T> {
        if !loaded_markets.contains(&market) {
            return CatalogLookup::NotLoaded;
        }
        self.get(market, symbol)
            .map_or(CatalogLookup::Missing, CatalogLookup::Present)
    }

    pub fn insert(&mut self, market: i32, symbol: String, instrument: Arc<T>) {
        self.by_market
            .entry(market)
            .or_default()
            .insert(symbol, instrument);
    }

    pub fn remove(&mut self, market: i32, symbol: &str) -> Option<Arc<T>> {
        self.by_market.get_mut(&market)?.remove(symbol)
    }

    pub fn remove_market(&mut self, market: i32) {
        self.by_market.remove(&market);
    }

    pub fn values(&self, market: i32) -> impl Iterator<Item = &Arc<T>> {
        self.by_market
            .get(&market)
            .into_iter()
            .flat_map(BTreeMap::values)
    }
}
