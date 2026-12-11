pub mod acquisition;
mod acquisition_queue;
pub mod administration;
pub mod binding;
pub mod book;
mod book_delivery;
mod book_source;
pub mod boot;
pub mod catalog;
pub mod cli;
mod client;
use exi_venues::clock;
pub mod config;
pub mod credentials;
pub mod demand;
mod depth_sequence;
pub mod execution;
mod execution_constraints;
pub mod fact_store;
pub mod grpc;
pub mod historical;
pub mod identity;
pub mod market_stream;
pub mod measurements;
mod namespaces;
mod private_service;
pub mod private_stream;
pub use exi_contract::public_matrix;
pub mod market_hub;
mod market_stream_wire;
pub mod public_pipeline;
pub use exi_venues::rest_authority;
pub mod rollout_handshake;
pub mod runtime;
pub use exi_venues::scheduler;
pub mod service;
mod subscriber_delivery;
pub mod subscription;
pub mod supplement;
mod transport_fact_stream;
pub use exi_venues::venue;
mod venue_execution;

pub use administration::{AdministrationBuildError, AdministrationRuntime};
pub use binding::{BoundPrivateService, PrivateServiceBinding, ServiceBindingError};
pub use book_delivery::BookSubscription;
pub use boot::{
    capture_rest_share_from_settings, rest_share_from_settings, start_exi_serving, BootError,
    ExiBootPlan, ExiServing, RuntimeShape, REST_IP_SHARE_DIVISOR_KEY, TRADING_HEADROOM_DIVISOR_KEY,
};
pub use cli::{parse_process_arguments, ExiCliError, ExiCliFlags};
pub use client::ExiClient;
pub use clock::{ExiClockError, WallClock};
pub use config::{
    ConfigError, ExiConfig, RestShare, SecretValue, VenueAccount, VenueConfig, VenueCredentials,
    VenueEndpoints, VenueHttpSettings,
};
pub use credentials::{CredentialAuthority, CredentialError, StoredCredentialLoad};
pub use execution::{ExecutionRuntime, ExecutionRuntimeError, SupervisedVenueAccount};
pub use fact_store::{
    FactStore, FactStoreAvailability, FactStoreError, FactStoreObservation, StoredOrder,
};
pub use grpc::{
    ExiGrpcHandlers, ExiGrpcServer, GrpcHttp2Limits, GrpcServeError, PrivateItemStream,
};
pub use identity::{
    build_identity_report, new_runtime_instance_id, runtime_build_identity, source_sha_is_unknown,
    BuildIdentityReport, RuntimeIdentityError,
};
pub use private_stream::{
    DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome, PrivateStreamError,
};
pub use rest_authority::{
    rest_endpoint_bucket, AuthenticatedTransportPermit, AuthenticatedTransportRequestKind,
    RateCacheWriter, RestAuthority, RestAuthorityError, RestOrigin, RestPermit,
    VenueRestRateLimits,
};
pub use runtime::{
    wait_for_shutdown_signal, ExiHandle, ExiSupervisor, SupervisedWorker, SupervisorError,
    SupervisorPolicy, WorkerFailure, WorkerFuture, WorkerSpec,
};
pub use scheduler::{
    AdmissionRejection, AdmissionRejectionReason, BudgetDefinition, BudgetKey, BudgetMode,
    BudgetWindowSnapshot, DispatchedRequest, RequestBudgetCosts, RequestScope, RestScheduler,
    RestWorkClass, SafetyReservations, ScheduledRequest, SchedulerConfig, SchedulerConfigError,
    SchedulerError, SchedulerRequestError,
};
pub use service::{
    ExiServiceEndpointConfig, ExiServiceRuntime, ServiceBootstrapError, SERVICE_BIND_KEY,
};

pub use acquisition::{
    PhysicalTopicCommand, SupervisedPublicAcquisition, VenueAcquisitionLane,
    VenueSubscriptionDriver, VenueSubscriptionDriverError,
};
pub use catalog::{
    catalog_demand_channel, CatalogDemandRefresh, CatalogDemandRefreshReceiver, CatalogDiscovery,
    CatalogDiscoveryError, CatalogRefreshReport, CatalogRegistry,
};
pub use demand::{DemandClass, DemandError, DemandManager, EffectiveDemand};
pub use historical::{
    HistoricalKlineService, HistoricalKlineServiceError, HistoricalObservation,
    HistoricalObservationKind, HistoricalObserver, OpenSpanKline,
};
pub use market_hub::{
    HubSubscription, MarketStreamDelivery, MarketStreamHub, MarketStreamHubError,
    MarketStreamLimits,
};
pub use market_stream::{
    MarketEventSequencer, MarketStreamError, SequencedMarketEvent, UnsequencedMarketEvent,
};
pub use public_pipeline::{PublicFramePipeline, PublicFramePipelineError};
pub use subscription::{
    PhysicalSubscriptionDriver, PhysicalSubscriptionManager, SubscriptionManagerError,
};
pub use supplement::{PublicSupplementCache, PublicSupplementCacheError, PublicSupplementPoller};
