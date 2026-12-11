pub mod config;
mod public_adapter;
mod public_history;
mod public_supplement;
pub use public_adapter::{Adapter, VENUE};
mod asset;
mod authenticated;
mod catalog;
pub mod declaration;
pub mod dispatch;
pub mod historical;
pub mod private_worker;
pub use private_worker::KrakenPrivateConnector;
mod account_history;
mod coverage_dispatch;
mod execution;
mod orders;
mod private_session;
mod private_stream;
mod public;
mod response;
mod risk_limit;
mod session;
mod ws;

pub use authenticated::{
    KrakenApiFailure, KrakenFailureKind, KrakenRestClient, KrakenRestClientError,
};
pub use catalog::{decode_catalog, KrakenCatalogError};
pub use execution::{KrakenExecutionCodec, KrakenRestCall};
pub use private_session::{
    KrakenPrivateLifecycleCodec, KRAKEN_FUTURES_PRIVATE_FEEDS, KRAKEN_PRIVATE_KEEPALIVE_INTERVAL,
    KRAKEN_SPOT_PRIVATE_CHANNELS,
};
pub use private_stream::KrakenPrivateFrameDecoder;
pub use public::KrakenFrameDecoder;
pub use response::{
    FuturesFillQuotePage, FuturesFillQuoteRefusal, FuturesFillQuoteRow, FuturesFillTotals,
    FuturesOpenOrderFillScope, FuturesOrderHistoryMatch, KrakenExecutionResponseDecoder,
    KrakenResponseError,
};
pub use session::{run_session, KrakenSessionCommand, KrakenSessionConfig, KrakenSessionError};
pub use ws::{
    classify_control_frame, topic_for_admission, topic_for_feed, KrakenControlFrame, KrakenWsError,
    KrakenWsRoute, KrakenWsTopic, SPOT_HEARTBEAT_MESSAGE,
};
