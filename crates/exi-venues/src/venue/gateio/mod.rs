//! Gate API v4 public history and classic Spot/USDT-perpetual accounts.

mod account;
mod batch;
pub mod catalog;
mod conditional;
mod configuration;
pub mod declaration;
mod execution;
pub mod historical;
mod history;
mod inventory;
mod private;
mod protocol;
mod public;
mod public_adapter;
mod public_supplement;
mod response;
mod rest;
mod risk_limit;
mod session;
mod ws;

pub use catalog::{
    catalog_lookup, decode_catalog, instrument_for_canonical, instrument_for_native,
    GateCatalogError, GateInstrument,
};
pub use public::GateFrameDecoder;
pub use public_adapter::{Adapter, VENUE};
pub use session::{run_session, GateSessionCommand, GateSessionConfig, GateSessionError};
pub use ws::{
    canonical_kline_interval, classify_control_frame, topic_for_admission, GateControlFrame,
    GateWsError, GateWsRoute, GateWsTopic,
};
