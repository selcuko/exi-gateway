mod public_adapter;
mod public_supplement;
pub use public_adapter::{Adapter, VENUE};
mod authenticated;
mod catalog;
pub mod declaration;
pub mod dispatch;
mod private_session;
pub mod private_worker;
pub use private_worker::{run_kucoin_worker, KucoinPrivateConnector};
mod execution;
pub mod historical;
mod history;
mod orders;
mod private_history;
mod private_stream;
mod public;
mod response;
mod risk_limit;
mod session;
mod supplement;
mod ws;

pub use authenticated::{
    KucoinApiFailure, KucoinFailureKind, KucoinRawResponse, KucoinRequestBuilder,
    KucoinRequestError, KucoinRestClient, KucoinRestClientError, KucoinSigner, KucoinTimeOffset,
    PreparedKucoinRequest,
};
pub use catalog::{decode_catalog, KucoinCatalogError};
pub use catalog::{instrument_for_canonical, instruments};
pub use execution::{
    KucoinExecutionCodec, KucoinExecutionCodecError, KucoinHttpMethod, KucoinParameterValue,
    KucoinRatePool, KucoinRestCall,
};
pub use private_stream::{
    KucoinPrivateFillReference, KucoinPrivateFrameDecoder, KucoinPrivateStreamDecodeError,
};
pub use public::KucoinFrameDecoder;
pub use response::{KucoinExecutionConstraintSnapshot, KucoinLoanHistoryItem};
pub use response::{KucoinExecutionResponseDecoder, KucoinResponseError};
pub use session::{
    run_session, run_shadow, KucoinSessionCommand, KucoinSessionConfig, KucoinSessionError,
};
pub use supplement::KucoinSupplementDecoder;
pub use ws::{
    classify_control_frame, depth_levels, ping_request, subscription_request, topic_for_feed,
    KucoinControlFrame, KucoinWsError, KucoinWsRoute, KucoinWsTopic, KUCOIN_FUTURES_DEPTH_LEVELS,
    KUCOIN_SPOT_DEPTH_LEVELS,
};
