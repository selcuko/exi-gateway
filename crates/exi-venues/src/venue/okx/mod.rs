mod public_adapter;
mod public_supplement;
pub use public_adapter::{Adapter, VENUE};
pub use public_supplement::{taker_volume_period_ms, taker_volume_rows_after};
pub mod administration;
mod authenticated;
mod catalog;
pub mod declaration;
pub mod dispatch;
pub mod historical;
mod history;
pub mod private_worker;
mod risk_limit;
pub use administration::{ObservedConfiguration, OkxAdministration, OkxApplyError};
pub use private_worker::OkxPrivateConnector;
mod account_history;
mod execution;
mod orders;
mod private_session;
mod private_stream;
mod public;
mod response;
mod session;
mod ws;

pub use authenticated::{
    OkxApiFailure, OkxFailureKind, OkxRawResponse, OkxRequestBuilder, OkxRequestError,
    OkxRestClient, OkxRestClientError, OkxSigner, OkxTimeOffset, PreparedOkxRequest,
};
pub use catalog::native_instrument;
pub use catalog::{decode_catalog, OkxCatalogError};
pub use execution::{
    OkxEndpoint, OkxExecutionCodec, OkxExecutionCodecError, OkxHttpMethod, OkxParameterValue,
    OkxRestCall,
};
pub use private_session::{
    private_subscription_id, OkxPrivateControlFrame, OkxPrivateLifecycleCodec,
    OkxPrivateSessionError, OKX_PRIVATE_CHANNELS, OKX_PRIVATE_KEEPALIVE_INTERVAL,
    OKX_PRIVATE_SUBSCRIPTION_IDS,
};
pub use private_stream::{OkxPrivateFrameDecoder, OkxPrivateStreamDecodeError};
pub use public::OkxFrameDecoder;
pub use response::{OkxAccountConfiguration, OkxExecutionResponseDecoder, OkxResponseError};
pub use session::{run_session, OkxSessionCommand, OkxSessionConfig, OkxSessionError};
pub use ws::{
    classify_control_frame, kline_channel, subscription_request, topic_for_admission,
    topic_for_feed, OkxControlFrame, OkxWsError, OkxWsRoute, OkxWsTopic, MAX_ARGS_PER_SUBSCRIBE,
};
