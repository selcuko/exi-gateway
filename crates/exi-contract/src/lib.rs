//! Canonical EXI wire contract generated from `exi.v1` Protobuf sources.

/// Generated version-one EXI contract types.
pub mod v1 {
    tonic::include_proto!("exi.v1");
}

mod account_configuration;
mod account_history;
mod book;
mod canonical;
mod codec;
mod compatibility;
mod conditional_orders;
mod credentials;
mod decimal;
pub mod exact_decimal;
mod execution_constraints;
mod feed_id;
mod history;
mod margin_terms;
mod market_data;
mod market_stream;
pub mod orderbook;
mod private_stream;
mod public_catalog;
mod public_feed_support;
pub mod public_matrix;
mod service_status;
mod services;
mod trading;
mod transport_facts;
mod validation;
pub mod wire_decimal;

pub use book::book_publish_interval_ns;
pub use canonical::{
    canonical_digest, canonical_digest_bytes, canonical_domain_separator, CanonicalDigestError,
    CANONICAL_ENCODER_VERSION,
};
pub use codec::{decode_validated, encode_validated, ContractCodecError};
pub use compatibility::{require_compatible_feed_contract_version, FeedContractVersionError};
pub use decimal::{
    encode_exact_decimal, parse_exact_decimal_token, parse_scaled_exact_decimal_token,
    ExactDecimalWireError,
};
pub use execution_constraints::constraints_digest_material;
pub use feed_id::{
    family_name, format_feed_id, format_instrument_id, market_label, parse_family_name,
    parse_feed_id, parse_market_name, parse_venue_name, venue_label, FeedIdError,
};
pub use market_data::payload_family;
/// Families whose unsequenced publications are independently timed observations
/// during EXI handover. A later observation supersedes an earlier one; it does
/// not establish that two observations are the same venue event.
pub fn independent_observation_family(family: v1::EventFamily) -> bool {
    matches!(
        family,
        v1::EventFamily::Bbo
            | v1::EventFamily::MarkPrice
            | v1::EventFamily::IndexPrice
            | v1::EventFamily::FundingRate
            | v1::EventFamily::OpenInterest
            | v1::EventFamily::TickerStats
    )
}
pub use private_stream::{additional_private_event_kind, private_stream_state_is_current};
pub use public_catalog::{
    catalog_scope_state, historical_funding_rate_query_fingerprint,
    historical_kline_query_fingerprint, historical_mark_price_kline_query_fingerprint,
    rejection_class, CatalogRejectionClass,
};
pub use public_feed_support::{
    admitted_depth_levels, binance_kline_interval_token, bybit_kline_interval_token,
    canonical_bybit_kline_interval, canonical_mexc_kline_interval, historical_kline_interval_token,
    mexc_kline_interval_token, public_depth_acquisition,
    public_depth_book_joins_across_connections, public_depth_level_variants,
    public_depth_sequence_scope, public_kline_interval_variants, public_metric_interval_variants,
    public_native_full_depth, supported_historical_kline_intervals,
    validate_public_feed_parameters, DepthAcquisition, DepthSequenceScope, PublicFeedAdmission,
    PublicFeedParameterError, PublicFeedTransportParameters, BINANCE_DIFF_DEPTH_LEVELS,
    BINANCE_REST_DEPTH_SEED_LEVELS, BYBIT_ORDERBOOK_DEPTH_LEVELS, GATE_ORDERBOOK_DEPTH_LEVELS,
    MEXC_ORDERBOOK_DEPTH_LEVELS,
};
#[allow(deprecated)]
pub use trading::{
    native_execution_entries_only, placement_identity_semantics, validate_open_order_batch,
    ValidateVenueRead,
};
pub use validation::{
    is_venue_symbol, validate_market_type, validate_venue, ContractValidationError,
    ValidateContract,
};

include!(concat!(env!("OUT_DIR"), "/exi_contract_metadata.rs"));

/// Deterministic descriptor set from which all language bindings are generated.
pub const FILE_DESCRIPTOR_SET: &[u8] = tonic::include_file_descriptor_set!("exi_v1_descriptor");
/// Package identity of this corrected SDK/contract crate; wire identity remains
/// the generated [`contract_version`] value.
pub const SDK_PACKAGE_VERSION: &str = env!("CARGO_PKG_VERSION");
/// Maximum canonical signed-unscaled width evidenced by active venue inputs.
pub const MAX_DECIMAL_UNSCALED_BYTES: usize = v1::ExactDecimalWireBound::MaxUnscaledBytes as usize;
/// Minimum source scale evidenced by active venue inputs.
pub const MIN_DECIMAL_SOURCE_SCALE: i32 = v1::ExactDecimalWireBound::MinSourceScale as i32;
/// Maximum source scale evidenced by active venue inputs.
pub const MAX_DECIMAL_SOURCE_SCALE: i32 = v1::ExactDecimalWireBound::MaxSourceScale as i32;
/// Terminal `Problem.error_id` of a historical-Kline window the venue no longer serves.
pub const HISTORICAL_KLINE_OUTSIDE_VENUE_RETENTION_ERROR_ID: u32 =
    v1::HistoricalKlineProblemId::OutsideVenueRetention as u32;
/// Maximum client-order-ID length the wire accepts, as letters, digits, `-`,
/// `_`, `.`, `:` or `/`. A venue's own bound and charset are facts of that
/// venue's declaration.
pub const MAX_CLIENT_ORDER_ID_LENGTH: usize = 36;
/// The namespace of every client order ID no registered prefix covers. No
/// consumer registers it.
pub const FOREIGN_NAMESPACE: &str = "foreign";
/// Maximum rows in one published history page; callers page through any volume.
pub const MAX_HISTORICAL_KLINE_PAGE_SIZE: u32 = 1_000;

/// Return the generated wire representation of [`CONTRACT_VERSION`].
#[must_use]
pub const fn contract_version() -> v1::ContractVersion {
    v1::ContractVersion {
        major: CONTRACT_VERSION_MAJOR,
        minor: CONTRACT_VERSION_MINOR,
        patch: CONTRACT_VERSION_PATCH,
    }
}
