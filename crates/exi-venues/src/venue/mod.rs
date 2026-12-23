pub mod adapter;
pub mod administration_seam;
mod authenticated_projection;
mod authenticated_transport;
pub mod capture_privacy;
pub(crate) mod catalog;
mod connection;
pub mod continuity;
pub mod declaration;
mod decoder;
pub mod derived;
mod diagnostics;
pub mod dispatch;
pub(crate) mod envelope;
mod event;
pub mod execution_seam;
pub mod historical;
pub mod history_acquisition;
mod hmac;
mod json;
pub mod language;
mod order_fact;
pub mod paging;
pub mod private_runner;
pub mod private_seam;
pub mod public_seam;
pub mod public_session;
pub mod rotation;
mod schema;
pub mod settings;
pub mod signing;
pub mod supplement_seam;
mod support;
mod wire_token;

pub use authenticated_projection::{
    from_slice as authenticated_from_slice, from_str as authenticated_from_str,
};
pub use authenticated_transport::{
    answer_timestamp_refusal, bounded_body, encode_form,
    failure_text as authenticated_failure_text,
    response_body_failure as authenticated_response_body_failure,
    send_failure as authenticated_send_failure, AuthenticatedTransportFailurePhase,
    BoundedBodyError,
};
pub use catalog::{
    catalog_not_discovered_problem, CatalogBuildError, CatalogIssue, CatalogNotRead,
    CatalogSnapshotBuilder, CATALOG_NOT_DISCOVERED_ERROR_ID,
};
pub use connection::{
    reconnect_delay, ConnectionEpoch, ConnectionEpochError, ReconnectPolicy, ReconnectPolicyError,
    DEFAULT_RECONNECT_CAP_MS,
};
pub use decoder::{
    ActiveDeltaDepths, FrameSubject, NativeBook, NativeBookPoint, RawVenueFrame, RefusalReason,
    VenueDecodeError, VenueFrameDecoder,
};
pub use diagnostics::error_chain;
pub use event::{
    build_source_event, build_ws_event, depth_parameters, empty_parameters, frame_feed_key,
    interval_parameters, source_sequence, source_sequence_inclusive_zero, source_timestamp,
};
pub use hmac::{hmac_sha256, hmac_sha256_hex, hmac_sha512};
pub use json::{
    boolean, decimal, decimal_text, decimal_value, field, integer, ladder, nonempty_string, object,
    optional_bool, optional_decimal, optional_exponent_decimal, optional_i64, optional_u64,
    raw_array_field, raw_boolean, raw_field, raw_fields_field, raw_fields_rows, raw_integer,
    raw_nonempty_str, raw_nonempty_string, raw_object_field, raw_optional_bool, raw_optional_i64,
    raw_optional_nonempty_string, raw_optional_string, raw_optional_u64, raw_required_string,
    raw_string, raw_text, raw_unsigned, row_value, string, unsigned, RawFields, RawKey, RawMembers,
    RawObject,
};
pub use order_fact::{OrderProvenance, VenueOrderState};
// Exact decimal arithmetic over the wire contract lives in
// `exi_contract::exact_decimal`, beside the wire form it computes on;
// re-exported here so venue call sites keep their `crate::venue::*` path.
pub use exi_contract::exact_decimal::{
    add_venue_decimals, compare_venue_decimals, divide_venue_decimals_exact,
    divide_venue_decimals_rounded, format_venue_decimal, format_venue_decimal_into,
    is_decimal_grid_aligned, is_zero_decimal, multiply_decimal_power_of_ten,
    multiply_venue_decimals, negate_venue_decimal, parse_venue_decimal, VenueDecimalError,
};
pub use schema::{SourceSequence, VenueEventDraft, VenueEventDraftError};
pub use support::{adapter_support, concrete_venues, supports_operation, venue_token};
pub use wire_token::{OneOrMany, WireToken};
