//! Ordered EXI startup.
//!
//! The startup sequence is a single ordered pass: bootstrap configuration →
//! build identity → execution runtime construction → typed handlers → bound
//! gRPC face → worker supervisor. Venue metadata is fetched only when requested.
//! The listener is bound before its task is spawned, and [`start_exi_serving`]
//! returns only after both faces have reported in on this runtime:
//!
//! * **gRPC** — the built server is polling its listener for incoming
//!   connections. This fires from inside the accept loop
//!   ([`ExiGrpcServer::on_first_accept`]), so it is evidence that all services
//!   were mounted and the listener is armed with this runtime's reactor.
//! * **worker supervisor** — the supervisor task began executing, before it
//!   enters its own run loop.
//!
//! A face that fails before reporting fails startup. After startup the
//! container healthcheck calls `GetIdentity` on the service bind, so a gRPC
//! worker that accepts connections but cannot complete a request is unhealthy.

use crate::measurements::{MeasuredSources, Measurements};
use crate::{
    catalog_demand_channel, new_runtime_instance_id, runtime_build_identity, source_sha_is_unknown,
    wait_for_shutdown_signal, AdministrationRuntime, CatalogDemandRefreshReceiver,
    CatalogDiscovery, CatalogRefreshReport, CatalogRegistry, CredentialAuthority, DemandManager,
    ExecutionRuntime, ExiConfig, ExiHandle, ExiServiceEndpointConfig, ExiSupervisor,
    GrpcHttp2Limits, HistoricalKlineService, MarketStreamHub, MarketStreamLimits,
    PublicFramePipeline, PublicSupplementCache, PublicSupplementPoller, RestAuthority,
    StoredCredentialLoad, SupervisedPublicAcquisition, SupervisedVenueAccount, SupervisorPolicy,
    VenueAcquisitionLane, VenueSubscriptionDriver, WorkerSpec,
};
use crate::{ExiGrpcHandlers, ExiGrpcServer, FactStore, RestShare};
use exi_contract::v1;
use std::error::Error;
use std::ffi::OsString;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

/// Refuse to start when a venue's declaration is incomplete, or when a venue
/// the contract names has no declaration.
///
/// A missing venue fact is a defect of the build, not a condition at runtime,
/// so it fails the process here rather than one request at a time.
fn verify_venue_declarations() -> Result<(), BootError> {
    exi_venues::venue::declaration::validate(
        &exi_venues::venue_registry::declarations().collect::<Vec<_>>(),
    )?;
    for venue in exi_venues::venue_registry::VENUES {
        if let Some(terms) = venue.margin_terms() {
            exi_contract::ValidateContract::validate_contract(&terms.method)?;
        }
    }
    let undeclared = crate::venue::concrete_venues()
        .filter(|venue| exi_venues::venue_registry::find_declaration(*venue).is_none())
        .collect::<Vec<_>>();
    if !undeclared.is_empty() {
        return Err(format!(
            "the contract names venues this build does not declare: {undeclared:?}"
        )
        .into());
    }
    Ok(())
}

const HTTP2_STREAM_WINDOW_BYTES: u32 = 8 * 1_048_576;
const HTTP2_CONNECTION_WINDOW_BYTES: u32 = 16 * 1_048_576;
// A full capture stream bursts past a thousand queued records. 16,384 records
// hold about 12 s at the peak measured rate, 1,362 items/s; at the 237-byte
// mean that is about 3.9 MB, so the byte bound still caps large items.
const SUBSCRIBER_QUEUE_RECORDS: usize = 16_384;
const SUBSCRIBER_QUEUE_BYTES: usize = 16 * 1_048_576;
/// The measurement-only `/metrics` port, on the service bind's address unless
/// `EXI_MEASUREMENT_BIND` names another socket address: two EXI processes on one
/// host, a successor beside the EXI it replaces, bind different ones.
const MEASUREMENT_PORT: u16 = 9305;
const MEASUREMENT_BIND_KEY: &str = "EXI_MEASUREMENT_BIND";
const STATE_ROOT_KEY: &str = "EXI_STATE_ROOT";
pub const REST_IP_SHARE_DIVISOR_KEY: &str = "EXI_REST_IP_SHARE_DIVISOR";
pub const TRADING_HEADROOM_DIVISOR_KEY: &str = "EXI_TRADING_HEADROOM_DIVISOR";
const CGROUP_CPU_MAX_PATH: &str = "/sys/fs/cgroup/cpu.max";

const FACE_GRPC: &str = "gRPC";
const FACE_SUPERVISOR: &str = "worker supervisor";
const FACE_MEASUREMENTS: &str = "measurements";
const SERVICE_CATALOG_DISCOVERY: &str = "catalog discovery";
const SERVING_FACES: usize = 2;
const CATALOG_REFRESH_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

/// Startup failures are terminal for the process, so the boot sequence reports
/// them as the process exit error rather than a routable typed error.
pub type BootError = Box<dyn Error + Send + Sync>;

/// Everything the boot sequence needs, resolved before any listener is bound.
pub struct ExiBootPlan {
    config: ExiConfig,
    endpoint: ExiServiceEndpointConfig,
    /// The general EXI state root. It holds REST usage and IP-ban deadlines; the
    /// catalog copy lives in memory, and durable order, execution and
    /// movement facts live in Postgres.
    state_root: PathBuf,
    rest_share: RestShare,
    /// Present when this process succeeds a running EXI.
    rollout_handshake: Option<crate::rollout_handshake::RolloutHandshakePlan>,
}

impl ExiBootPlan {
    /// A plan that spends the default share, [`RestShare::default`].
    #[must_use]
    pub fn new(config: ExiConfig, endpoint: ExiServiceEndpointConfig, state_root: PathBuf) -> Self {
        Self {
            config,
            endpoint,
            state_root,
            rest_share: RestShare::default(),
            rollout_handshake: None,
        }
    }

    /// Read a successor's plan. An absent file is an ordinary start.
    pub fn with_rollout_handshake_plan_file(mut self, path: &Path) -> Result<Self, BootError> {
        self.rollout_handshake = crate::rollout_handshake::RolloutHandshakePlan::load(path)?;
        Ok(self)
    }

    pub fn with_controlled_origin_file(mut self, path: &Path) -> Result<Self, BootError> {
        self.config = self.config.with_controlled_origin_file(path)?;
        Ok(self)
    }

    pub fn from_env() -> Result<Self, BootError> {
        let config = ExiConfig::public()?;
        Ok(Self {
            config,
            endpoint: ExiServiceEndpointConfig::from_env()?,
            state_root: state_root()?,
            rest_share: rest_share_from_settings(std::env::var_os)?,
            rollout_handshake: None,
        })
    }
}

/// The share of each venue's limits this EXI spends, from its two divisor
/// settings. `setting` returns a setting's value, or `None` when it is absent.
/// An absent divisor takes its default; a value that is not a positive
/// integer fails the boot.
pub fn rest_share_from_settings(
    setting: impl Fn(&'static str) -> Option<OsString>,
) -> Result<RestShare, BootError> {
    let defaults = RestShare::default();
    let divisor = |key: &'static str, default: NonZeroU32| -> Result<NonZeroU32, BootError> {
        let Some(value) = setting(key) else {
            return Ok(default);
        };
        value
            .to_str()
            .and_then(|text| text.parse().ok())
            .ok_or_else(|| {
                format!(
                    "{key}={} is not a positive integer",
                    value.to_string_lossy()
                )
                .into()
            })
    };
    Ok(RestShare {
        ip_share_divisor: divisor(REST_IP_SHARE_DIVISOR_KEY, defaults.ip_share_divisor)?,
        trading_headroom_divisor: divisor(
            TRADING_HEADROOM_DIVISOR_KEY,
            defaults.trading_headroom_divisor,
        )?,
    })
}

/// The share a capture example spends. A capture must name
/// `EXI_REST_IP_SHARE_DIVISOR` because its absent default is the whole per-IP
/// limit, which a capture run beside the running EXIs would spend.
pub fn capture_rest_share_from_settings(
    setting: impl Fn(&'static str) -> Option<OsString>,
) -> Result<RestShare, BootError> {
    if setting(REST_IP_SHARE_DIVISOR_KEY).is_none() {
        return Err(format!(
            "{REST_IP_SHARE_DIVISOR_KEY} must be set for a capture: its absent default would \
             spend the whole per-IP REST limit"
        )
        .into());
    }
    rest_share_from_settings(setting)
}

/// The runtime shape that decides how many workers the serving path has. In a
/// container this follows the cgroup CPU quota, not the host CPU count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeShape {
    pub worker_threads: usize,
    pub available_parallelism: usize,
}

impl RuntimeShape {
    fn observe() -> Result<Self, BootError> {
        Ok(Self {
            worker_threads: tokio::runtime::Handle::current().metrics().num_workers(),
            available_parallelism: std::thread::available_parallelism()?.get(),
        })
    }
}

/// A started EXI process: the gRPC face bound and running, the worker
/// supervisor running, and the shutdown path wired.
pub struct ExiServing {
    service_address: SocketAddr,
    shape: RuntimeShape,
    shutdown_tx: watch::Sender<bool>,
    workers: JoinSet<Result<&'static str, String>>,
    handle: ExiHandle,
    supervisor_task: JoinHandle<()>,
    market_data_hub: Arc<MarketStreamHub>,
}

impl ExiServing {
    #[must_use]
    pub const fn service_address(&self) -> SocketAddr {
        self.service_address
    }

    #[must_use]
    pub const fn shape(&self) -> RuntimeShape {
        self.shape
    }

    /// Serves until a shutdown signal arrives, or until a serving face exits on
    /// its own — which is always a failure, because every face is expected to
    /// outlive startup.
    pub async fn run_until_shutdown(mut self) -> Result<(), BootError> {
        let exit_error = tokio::select! {
            signal = wait_for_shutdown_signal() => {
                signal?;
                None
            }
            worker = self.workers.join_next() => {
                Some(match worker {
                    Some(Ok(Ok(name))) => format!("EXI {name} service exited before shutdown"),
                    Some(Ok(Err(error))) => format!("EXI runtime service failed: {error}"),
                    Some(Err(error)) => format!("EXI runtime service task failed: {error}"),
                    None => "every EXI runtime service exited before shutdown".to_owned(),
                })
            }
        };
        let drained = self.stop().await;
        if let Some(error) = exit_error {
            return Err(error.into());
        }
        drained
    }

    /// Requests shutdown and drains every serving face and the supervisor.
    pub async fn stop(mut self) -> Result<(), BootError> {
        self.handle.request_shutdown();
        let supervisor_result = self.supervisor_task.await;
        self.market_data_hub.close_subscribers();
        self.shutdown_tx.send_replace(true);
        let mut failure = None;
        while let Some(worker) = self.workers.join_next().await {
            match worker {
                Err(error) if failure.is_none() => failure = Some(error.to_string()),
                Err(_) => {}
                Ok(Ok(_)) => {}
                Ok(Err(error)) if failure.is_none() => failure = Some(error),
                Ok(Err(_)) => {}
            }
        }
        if let Err(error) = supervisor_result {
            if failure.is_none() {
                failure = Some(error.to_string());
            }
        }
        match failure {
            Some(error) => Err(error.into()),
            None => Ok(()),
        }
    }
}

/// Runs the ordered startup sequence and returns once EXI is serving.
pub async fn start_exi_serving(plan: ExiBootPlan) -> Result<ExiServing, BootError> {
    let ExiBootPlan {
        mut config,
        endpoint: service_config,
        state_root,
        rest_share,
        rollout_handshake,
    } = plan;

    verify_venue_declarations()?;
    config.bind_local_defaults()?;

    let identity = runtime_build_identity()?;
    let instance_id = new_runtime_instance_id(&identity)?;
    tracing::info!(
        source_git_sha = %identity.source_git_sha,
        target_triple = %identity.target_triple,
        contract_version = exi_contract::CONTRACT_VERSION,
        "EXI runtime identity verified"
    );
    if source_sha_is_unknown(&identity.source_git_sha) {
        tracing::warn!(
            source_git_sha = %identity.source_git_sha,
            "EXI build has no source SHA — non-Docker dev build (image builds write /etc/exi/source-sha)"
        );
    }
    let producer = v1::ProducerIdentity {
        instance_id: instance_id.clone(),
    };
    let catalog_registry = Arc::new(CatalogRegistry::new(&config)?);
    let supplement_cache = Arc::new(PublicSupplementCache::new());
    let service = service_config.load()?;
    let egress_ip = non_unspecified_ip(service.endpoint.binding.address().ip());
    let rest_authority = RestAuthority::with_share(
        &config.venues,
        egress_ip,
        &[],
        rest_share,
        crate::SafetyReservations::default(),
        crate::WallClock::System,
    )?;
    let rate_cache_writer =
        rest_authority.attach_persistent_rate_cache(state_root.join("rest-rate-cache.json"))?;
    let transport_facts = Arc::clone(rest_authority.transport_facts());
    let market_data_rest = rest_authority.clone();
    let administration = Arc::new(AdministrationRuntime::from_config(
        &config,
        rest_authority.clone(),
    )?);
    // One durable fact store per process. It is a hard dependency for mutations
    // and fact reads and no dependency at all for the public half, so a missing
    // or unreachable Postgres fails only the calls that need a durable fact.
    // One connection per private source an account can run (spot and
    // futures), plus one for commands and reads. Each venue serves at most one
    // stored key, and a connection opens only when first used.
    let fact_store = Arc::new(FactStore::from_env(2 * config.venues.len() + 1));
    if !fact_store.configured() {
        if config
            .venues
            .iter()
            .any(|venue| venue.credentials.is_some())
        {
            tracing::warn!(
                "DATABASE_URL is not configured: durable venue facts are unavailable and no mutation will be dispatched"
            );
        } else {
            // A public-only EXI, started without a store.
            tracing::info!("DATABASE_URL is not configured: this EXI serves public paths only");
        }
    }
    let execution = Arc::new(ExecutionRuntime::from_config(
        &config,
        rest_authority.clone(),
        Arc::clone(&fact_store),
        Arc::clone(&catalog_registry),
        &state_root,
    )?);
    let credentials = Arc::new(CredentialAuthority::new(
        config.clone(),
        Arc::clone(&execution),
        Arc::clone(&administration),
        rest_authority,
        Arc::clone(&fact_store),
    ));
    // Serve with the registered namespaces and stored keys from the first
    // call. When the store cannot be read yet, account calls answer with the
    // store's problem until a supervised load succeeds; the migration and both
    // reads below run under client-side deadlines, so a store that stops
    // answering delays the listener below by a bounded time.
    // Without a fact store there are no stored keys, so nothing is loaded or
    // retried: an EXI that serves only public paths runs this way, and the
    // line above already names the missing store.
    let stored_keys_pending = if fact_store.configured() {
        match credentials.load_stored().await {
            Ok(()) => false,
            Err(error) => {
                tracing::warn!(%error, "EXI's stored venue keys are unreadable; no account is served until they load");
                true
            }
        }
    } else {
        false
    };
    let mut handlers = ExiGrpcHandlers::new(
        identity,
        Arc::clone(&catalog_registry),
        Arc::clone(&supplement_cache),
        transport_facts,
        producer.clone(),
    )
    .with_execution(Arc::clone(&execution))
    .with_administration(administration)
    .with_credentials(Arc::clone(&credentials));
    let historical_klines = Arc::new(HistoricalKlineService::new(
        &config,
        market_data_rest.clone(),
    )?);
    handlers = handlers.with_public_catalog(Arc::clone(&historical_klines));
    let measured_sources = MeasuredSources {
        market_hub: None,
        public_frames: None,
        rest_authority: market_data_rest.clone(),
        historical: Some(Arc::clone(&historical_klines)),
    };
    let catalog_discovery = Arc::new(CatalogDiscovery::new(
        &config,
        catalog_registry,
        market_data_rest.clone(),
    )?);
    let (catalog_refresh, catalog_refresh_rx) = catalog_demand_channel();
    handlers = handlers.with_catalog_refresh(catalog_refresh.clone());
    let supervisor_policy = SupervisorPolicy::default();
    let mut supervised_workers = private_account_workers(&execution, &producer, supervisor_policy);
    if stored_keys_pending {
        supervised_workers.push(WorkerSpec::new(
            "stored venue keys",
            Arc::new(StoredCredentialLoad::new(credentials)),
        ));
    }
    let (market_data_worker, demand, market_data_hub, books, public_frames) =
        build_market_data_worker(
            &config,
            producer,
            supplement_cache,
            &market_data_rest,
            &catalog_refresh,
        )?;
    let control = rollout_handshake
        .as_ref()
        .and_then(|plan| plan.strict.clone());
    let predecessor = rollout_handshake.map(|plan| {
        tracing::info!(predecessor = %plan.predecessor_endpoint, "EXI starts as a successor");
        crate::rollout_handshake::Predecessor::new(plan)
    });
    handlers = handlers
        .with_market_data(demand, Arc::clone(&market_data_hub))
        .with_books(books)
        .with_predecessor(predecessor.clone());
    let measured_sources = MeasuredSources {
        market_hub: Some(Arc::clone(&market_data_hub)),
        public_frames: Some(public_frames),
        ..measured_sources
    };
    let measurements = handlers.measurements();
    supervised_workers.push(market_data_worker);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    if let (Some(plan), Some(predecessor)) = (control, predecessor) {
        plan.serve(
            Arc::clone(&market_data_hub),
            predecessor,
            shutdown_rx.clone(),
        )?;
    }
    let endpoint = service.endpoint;
    let bound = endpoint.binding.bind().await?;
    let service_address = bound.local_addr()?;
    tracing::info!(address = %service_address, "EXI gRPC service listening");
    let measurement_address = match std::env::var(MEASUREMENT_BIND_KEY) {
        Ok(value) => value.parse::<SocketAddr>().map_err(|error| {
            format!("{MEASUREMENT_BIND_KEY}={value} is not a socket address: {error}")
        })?,
        Err(std::env::VarError::NotPresent) => {
            SocketAddr::new(service_address.ip(), MEASUREMENT_PORT)
        }
        Err(error) => return Err(format!("{MEASUREMENT_BIND_KEY}: {error}").into()),
    };
    let measurement_listener = tokio::net::TcpListener::bind(measurement_address).await?;
    tracing::info!(address = %measurement_listener.local_addr()?, "EXI measurements listening");
    let server = ExiGrpcServer::new(handlers).with_http2_limits(GrpcHttp2Limits::new(
        NonZeroU32::new(HTTP2_STREAM_WINDOW_BYTES).expect("window is nonzero"),
        NonZeroU32::new(HTTP2_CONNECTION_WINDOW_BYTES).expect("window is nonzero"),
    ));

    let (running_tx, mut running_rx) = mpsc::channel::<&'static str>(SERVING_FACES);
    let mut workers = JoinSet::new();
    let server_shutdown = shutdown_rx.clone();
    // Reported from inside the accept loop, not from the top of the task: the
    // face counts as running once the transport is built and polling for
    // connections, so a server that never begins polling cannot make this
    // process look started.
    let grpc_running = running_tx.clone();
    let server = server.on_first_accept(move || {
        // Capacity is one slot per face and each face reports once, so the only
        // way this fails is a boot that already gave up and dropped the receiver.
        let _ = grpc_running.try_send(FACE_GRPC);
    });
    workers.spawn(async move {
        server
            .serve(bound, wait_for_runtime_shutdown(server_shutdown))
            .await
            .map(|()| FACE_GRPC)
            .map_err(|error| error.to_string())
    });

    // Drained with every other worker so the newest rate-cache bytes land
    // before exit: a lost cache re-spends the venue budget into -1003.
    workers.spawn(rate_cache_writer.run(shutdown_rx.clone()));

    workers.spawn(serve_measurements(
        measurement_listener,
        Arc::new((measurements, measured_sources)),
        shutdown_rx.clone(),
    ));

    let catalog_shutdown = shutdown_rx.clone();
    workers.spawn(serve_catalog_discovery(
        catalog_discovery,
        catalog_refresh_rx,
        catalog_shutdown,
        CATALOG_REFRESH_INTERVAL,
    ));

    let (supervisor, handle) = ExiSupervisor::new(supervised_workers, supervisor_policy)?;
    let supervisor_running = running_tx.clone();
    let supervisor_task = tokio::spawn(async move {
        if supervisor_running.send(FACE_SUPERVISOR).await.is_err() {
            tracing::error!("EXI boot abandoned the worker supervisor");
            return;
        }
        supervisor.run().await;
    });
    drop(running_tx);

    // A face that dies before reporting must fail startup, not stall it: the
    // gRPC face reports from its accept loop, so an error raised while
    // building its transport would otherwise leave this loop waiting forever.
    let mut running = Vec::with_capacity(SERVING_FACES);
    while running.len() < SERVING_FACES {
        tokio::select! {
            face = running_rx.recv() => match face {
                Some(face) => running.push(face),
                None => {
                    return Err(format!(
                        "EXI serving faces stopped before startup completed: {running:?} of {SERVING_FACES} running"
                    )
                    .into())
                }
            },
            worker = workers.join_next() => {
                return Err(match worker {
                    Some(Ok(Ok(name))) => format!("EXI {name} face exited during startup"),
                    Some(Ok(Err(error))) => {
                        format!("EXI serving face failed during startup: {error}")
                    }
                    Some(Err(error)) => {
                        format!("EXI serving face task failed during startup: {error}")
                    }
                    None => "EXI startup spawned no serving faces".to_owned(),
                }
                .into())
            }
        }
    }

    let shape = RuntimeShape::observe()?;
    tracing::info!(
        service_address = %service_address,
        worker_threads = shape.worker_threads,
        available_parallelism = shape.available_parallelism,
        cgroup_cpu_max = %cgroup_cpu_max(Path::new(CGROUP_CPU_MAX_PATH)),
        "EXI serving, idle awaiting demand"
    );

    Ok(ExiServing {
        service_address,
        shape,
        shutdown_tx,
        workers,
        handle,
        supervisor_task,
        market_data_hub,
    })
}

type MeasurementState = Arc<(Arc<Measurements>, MeasuredSources)>;

/// Serves `/metrics` until shutdown. Each scrape reads every owner once.
async fn serve_measurements(
    listener: tokio::net::TcpListener,
    state: MeasurementState,
    shutdown: watch::Receiver<bool>,
) -> Result<&'static str, String> {
    let app = axum::Router::new()
        .route("/metrics", axum::routing::get(render_measurements))
        .with_state(state);
    axum::serve(listener, app)
        .with_graceful_shutdown(wait_for_runtime_shutdown(shutdown))
        .await
        .map(|()| FACE_MEASUREMENTS)
        .map_err(|error| error.to_string())
}

async fn render_measurements(
    axum::extract::State(state): axum::extract::State<MeasurementState>,
) -> ([(axum::http::HeaderName, &'static str); 1], String) {
    let (measurements, sources) = &*state;
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        measurements.render(sources),
    )
}

async fn serve_catalog_discovery(
    catalog_discovery: Arc<CatalogDiscovery>,
    mut demand: CatalogDemandRefreshReceiver,
    shutdown: watch::Receiver<bool>,
    sweep_interval: Duration,
) -> Result<&'static str, String> {
    // Read every configured scope at boot; EXI keeps no catalog across
    // restarts. A lookup miss demands a scope refresh, and the periodic sweep
    // re-reads every scope. Each scope refreshes in its own task, so one
    // venue's failure, panic included, stays with that scope. The next sweep
    // is due one interval after the last one started, so demanded refreshes
    // in between cannot postpone it. A scope whose read was refused for
    // longer than a read waits is read again when the refusal ends.
    let mut sweep = true;
    let mut next_sweep = tokio::time::Instant::now();
    let mut scheduled = ScheduledScopes::new();
    loop {
        if sweep {
            next_sweep = tokio::time::Instant::now() + sweep_interval;
            tokio::select! {
                report = catalog_discovery.refresh_all() => {
                    log_catalog_refresh(&report);
                    for snapshot in &report.snapshots {
                        if let Some(scope) = &snapshot.scope {
                            schedule_catalog_read(&mut scheduled, scope, Ok(snapshot));
                        }
                    }
                    for failure in &report.failures {
                        schedule_catalog_read(&mut scheduled, &failure.scope, Err(&failure.problem));
                    }
                },
                () = wait_for_runtime_shutdown(shutdown.clone()) => return Ok(SERVICE_CATALOG_DISCOVERY),
            }
        }
        sweep = false;
        let next_scheduled = scheduled.values().map(|(due, _)| *due).min();
        let (scope, completed) = tokio::select! {
            () = wait_for_runtime_shutdown(shutdown.clone()) => return Ok(SERVICE_CATALOG_DISCOVERY),
            demanded = demand.recv() => match demanded {
                Some(request) => request,
                None => return Ok(SERVICE_CATALOG_DISCOVERY),
            },
            () = tokio::time::sleep_until(next_sweep) => {
                sweep = true;
                continue;
            }
            () = tokio::time::sleep_until(next_scheduled.unwrap_or(next_sweep)), if next_scheduled.is_some() => {
                let key = scheduled
                    .iter()
                    .min_by_key(|(_, (due, _))| *due)
                    .map(|(key, _)| *key)
                    .expect("a scope is due");
                let (_, scope) = scheduled.remove(&key).expect("the due scope is scheduled");
                if !demand.begin_scheduled(&scope) {
                    continue;
                }
                (scope, None)
            }
        };
        // A lookup miss, an expired refusal or a venue recheck. The
        // periodic sweep still bounds the full-catalog cadence.
        let refreshed = tokio::select! {
            refreshed = catalog_discovery.refresh_isolated(&scope, completed.is_none()) => refreshed,
            () = wait_for_runtime_shutdown(shutdown.clone()) => return Ok(SERVICE_CATALOG_DISCOVERY),
        };
        // An admission probe that cannot obtain the budget leaves the
        // existing schedule alone. A published observation always updates it.
        if completed.is_none()
            || !matches!(&refreshed, Err(problem) if problem.retry_after.is_some())
        {
            schedule_catalog_read(&mut scheduled, &scope, refreshed.as_ref());
        }
        let success = refreshed.is_ok();
        match refreshed {
            Ok(snapshot) => log_catalog_refresh(&CatalogRefreshReport {
                snapshots: vec![snapshot],
                failures: Vec::new(),
            }),
            Err(problem) => {
                tracing::warn!(
                    venue = scope.venue,
                    market_type = scope.market_type,
                    detail = %problem.detail,
                    "EXI on-demand catalog scope refresh failed"
                );
            }
        }
        if let Some(completed) = completed {
            let _ = completed.send(success);
        } else {
            demand.complete(&scope);
        }
    }
}

/// One next read per scope. A venue's refusal takes precedence over any
/// earlier recheck. Neither kind of retry moves the periodic sweep.
type ScheduledScopes =
    std::collections::BTreeMap<(i32, i32), (tokio::time::Instant, v1::CatalogScope)>;

fn schedule_catalog_read(
    scheduled: &mut ScheduledScopes,
    scope: &v1::CatalogScope,
    result: Result<&v1::CatalogSnapshot, &v1::Problem>,
) {
    let key = (scope.venue, scope.market_type);
    let refusal = result
        .err()
        .and_then(|problem| problem.retry_after.as_deref())
        .map(crate::demand::duration_from_contract);
    let recheck = exi_venues::venue_registry::venue(scope.venue())
        .is_some_and(|adapter| adapter.recheck_catalog(scope.market_type(), result.ok()));
    if let Some(delay) =
        refusal.or_else(|| recheck.then_some(crate::catalog::CATALOG_RECHECK_INTERVAL))
    {
        if recheck && result.is_ok() {
            tracing::warn!(
                venue = scope.venue().as_str_name(),
                market_type = scope.market_type().as_str_name(),
                delay_seconds = delay.as_secs(),
                "EXI will recheck a catalog with no trading instruments"
            );
        }
        scheduled.insert(key, (tokio::time::Instant::now() + delay, *scope));
    } else {
        scheduled.remove(&key);
    }
}

fn log_catalog_refresh(report: &crate::CatalogRefreshReport) {
    let instrument_count = report
        .snapshots
        .iter()
        .map(|snapshot| snapshot.instruments.len())
        .sum::<usize>();
    tracing::info!(
        refreshed_scopes = report.snapshots.len(),
        instruments = instrument_count,
        failed_scopes = report.failures.len(),
        "EXI public catalog refresh completed"
    );
    for snapshot in &report.snapshots {
        let Some(scope) = snapshot.scope else {
            continue;
        };
        let count = |status: v1::InstrumentStatus| {
            snapshot
                .instruments
                .iter()
                .filter(|row| row.status == Some(status as i32))
                .count()
        };
        tracing::info!(
            venue = scope.venue().as_str_name(),
            market_type = scope.market_type().as_str_name(),
            state = snapshot.state().as_str_name(),
            observed_at = ?snapshot.observed_at,
            instruments = snapshot.instruments.len(),
            trading = count(v1::InstrumentStatus::Trading),
            halted = count(v1::InstrumentStatus::Halted),
            rejections = snapshot.rejections.len(),
            "EXI published a public catalog scope"
        );
    }
    for failure in &report.failures {
        tracing::warn!(
            venue = failure.scope.venue,
            market_type = failure.scope.market_type,
            detail = %failure.problem.detail,
            "EXI public catalog scope refresh failed"
        );
    }
}

/// One supervised private worker per venue that serves an account, restarted
/// alone. It follows whichever key the venue holds.
fn private_account_workers(
    execution: &Arc<ExecutionRuntime>,
    producer: &v1::ProducerIdentity,
    policy: SupervisorPolicy,
) -> Vec<WorkerSpec> {
    execution
        .account_venues()
        .map(|venue| {
            WorkerSpec::new(
                format!("private account {}", exi_contract::venue_label(venue)),
                Arc::new(SupervisedVenueAccount::new(
                    Arc::clone(execution),
                    venue,
                    producer.clone(),
                    policy,
                )),
            )
        })
        .collect()
}

type MarketDataWorker = (
    WorkerSpec,
    Arc<DemandManager>,
    Arc<MarketStreamHub>,
    Arc<crate::book::BookRuntime>,
    Arc<PublicFramePipeline>,
);

fn build_market_data_worker(
    config: &ExiConfig,
    producer: v1::ProducerIdentity,
    supplement_cache: Arc<PublicSupplementCache>,
    rest_authority: &RestAuthority,
    catalog_refresh: &crate::CatalogDemandRefresh,
) -> Result<MarketDataWorker, BootError> {
    let limits = MarketStreamLimits::new(SUBSCRIBER_QUEUE_RECORDS, SUBSCRIBER_QUEUE_BYTES);
    let hub = Arc::new(MarketStreamHub::new(producer, limits)?);
    let demand = Arc::new(DemandManager::new(
        config.venues.iter().map(|venue| venue.venue),
    ));
    let books = Arc::new(crate::book::BookRuntime::new(Arc::clone(&demand)));
    let pipeline = Arc::new(
        PublicFramePipeline::new(hub.as_ref().clone(), Arc::clone(&supplement_cache))
            .with_books(Arc::clone(&books))
            .with_inputs(Arc::clone(rest_authority.venue_inputs())),
    );
    // One acquisition lane per configured venue. A lane owns its venue's
    // transport, depth chains, retries, and REST poll cycle; the hub,
    // sequencer, demand manager, REST admission authority and supplement
    // cache stay shared.
    let mut lanes = Vec::with_capacity(config.venues.len());
    for venue in config.venues.iter().map(|venue| venue.venue) {
        let (driver, commands) = VenueSubscriptionDriver::for_venue(
            venue,
            rest_authority.share().trading_headroom_divisor,
        );
        let supplement = Arc::new(
            PublicSupplementPoller::for_venue(
                config,
                venue,
                Arc::clone(&demand),
                Arc::clone(&hub),
                Arc::clone(&supplement_cache),
                rest_authority.clone(),
                crate::WallClock::System,
            )?
            .with_books(Arc::clone(&books)),
        );
        lanes.push(VenueAcquisitionLane::new(
            config.clone(),
            venue,
            Arc::clone(&demand),
            Arc::new(driver),
            commands,
            Arc::clone(&pipeline),
            supplement,
            catalog_refresh.clone(),
        ));
    }
    let worker = WorkerSpec::new(
        "public acquisition",
        Arc::new(SupervisedPublicAcquisition::new(lanes)),
    );
    Ok((worker, demand, hub, books, pipeline))
}

/// The general EXI state root. It holds the REST-rate cache, the venue IP
/// bans and the private sources' overflow evidence; a local or development
/// boot without one configured keeps them under a private temporary
/// directory.
fn state_root() -> Result<PathBuf, std::io::Error> {
    if let Some(root) = std::env::var_os(STATE_ROOT_KEY) {
        return Ok(PathBuf::from(root));
    }
    let dir = std::env::temp_dir().join("exi-state");
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

async fn wait_for_runtime_shutdown(mut shutdown: watch::Receiver<bool>) {
    while !*shutdown.borrow() {
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

fn non_unspecified_ip(address: IpAddr) -> IpAddr {
    if address.is_unspecified() {
        Ipv4Addr::LOCALHOST.into()
    } else {
        address
    }
}

fn cgroup_cpu_max(path: &Path) -> String {
    std::fs::read_to_string(path).map_or_else(
        |_| "unavailable".to_owned(),
        |value| value.trim().to_owned(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CatalogDemandRefresh, SafetyReservations, WallClock};
    use axum::response::IntoResponse;
    use std::sync::atomic::{AtomicU16, Ordering};
    #[cfg(feature = "corpora")]
    use std::sync::Mutex;

    /// Longer than a catalog read waits through, and within the 90 s a
    /// deploy candidate's acceptance waits for its catalog.
    #[cfg(feature = "corpora")]
    const REFUSAL: Duration = Duration::from_secs(75);

    type Discovery = (Arc<CatalogRegistry>, Arc<CatalogDiscovery>, JoinHandle<()>);
    type Worker = (
        CatalogDemandRefresh,
        watch::Sender<bool>,
        JoinHandle<Result<&'static str, String>>,
    );

    /// Holds Tokio's paused clock still until the returned task is aborted or
    /// 30 s of real time pass. The clock moves only when the case advances it,
    /// and a case advances it only while no loopback exchange is in flight.
    fn hold_clock() -> JoinHandle<()> {
        const BOUND: std::time::Duration = std::time::Duration::from_secs(30);
        tokio::spawn(async {
            let started = std::time::Instant::now();
            while started.elapsed() < BOUND {
                tokio::task::yield_now().await;
            }
        })
    }

    /// Yields until `done` holds, for at most 10 s of real time.
    async fn settled(mut done: impl FnMut() -> bool) -> bool {
        let started = std::time::Instant::now();
        while started.elapsed() < std::time::Duration::from_secs(10) {
            if done() {
                return true;
            }
            tokio::task::yield_now().await;
        }
        done()
    }

    /// Catalog discovery for `venue`'s two scopes, with every catalog read
    /// answered by `answers` on loopback.
    async fn discovery_against(venue: v1::ExiVenue, answers: axum::Router) -> Discovery {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address: url::Url = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, answers).await.unwrap();
        });
        let mut config = ExiConfig::public().unwrap();
        config.venues.retain(|configured| configured.venue == venue);
        for configured in &mut config.venues {
            let mut endpoints = configured.endpoints();
            endpoints.spot_rest = address.clone();
            endpoints.futures_rest = address.clone();
            configured.endpoints_override = Some(endpoints);
        }
        let registry = Arc::new(CatalogRegistry::new(&config).unwrap());
        let authority = RestAuthority::new(
            &config.venues,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            SafetyReservations::default(),
            WallClock::System,
        )
        .unwrap();
        let discovery =
            Arc::new(CatalogDiscovery::new(&config, Arc::clone(&registry), authority).unwrap());
        (registry, discovery, server)
    }

    fn run_discovery(discovery: Arc<CatalogDiscovery>, sweep_interval: Duration) -> Worker {
        let (refresh, demand) = catalog_demand_channel();
        let (stop, shutdown) = watch::channel(false);
        let worker = tokio::spawn(serve_catalog_discovery(
            discovery,
            demand,
            shutdown,
            sweep_interval,
        ));
        (refresh, stop, worker)
    }

    fn scope(venue: v1::ExiVenue, market_type: v1::MarketType) -> v1::CatalogScope {
        v1::CatalogScope {
            venue: venue as i32,
            market_type: market_type as i32,
        }
    }

    fn lookup(registry: &CatalogRegistry, scope: &v1::CatalogScope) -> v1::ListCatalogResult {
        registry
            .list(&v1::ListCatalogRequest {
                scope: Some(*scope),
                ..Default::default()
            })
            .unwrap()
    }

    /// The problem stated beside the scope's catalog, or for a scope without
    /// one, the problem that stands in for it.
    fn scope_problem(registry: &CatalogRegistry, scope: &v1::CatalogScope) -> Option<v1::Problem> {
        match lookup(registry, scope).outcome {
            Some(v1::list_catalog_result::Outcome::Snapshot(snapshot)) => snapshot.refresh_problem,
            Some(v1::list_catalog_result::Outcome::Problem(problem)) => Some(problem),
            None => unreachable!("a validated catalog answer has an outcome"),
        }
    }

    fn reports(registry: &CatalogRegistry, scope: &v1::CatalogScope, detail: &str) -> bool {
        scope_problem(registry, scope).is_some_and(|problem| problem.detail.contains(detail))
    }

    /// A capture has no default share: run beside the running EXIs, an absent
    /// divisor would spend the whole per-IP REST limit, so it refuses to start
    /// until the operator names its share.
    #[test]
    fn a_capture_refuses_an_absent_rest_share_divisor() {
        let error = capture_rest_share_from_settings(|_| None)
            .expect_err("an absent divisor must refuse the capture");
        assert!(error.to_string().contains(REST_IP_SHARE_DIVISOR_KEY));

        let share = capture_rest_share_from_settings(|key| {
            (key == REST_IP_SHARE_DIVISOR_KEY).then(|| OsString::from("3"))
        })
        .expect("a named divisor configures the capture share");
        assert_eq!(share.ip_share_divisor.get(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_scheduled_read_shares_demand_and_respects_the_venue_delay() {
        use futures_util::FutureExt;
        let spot = scope(v1::ExiVenue::Coinbase, v1::MarketType::Spot);
        let mut scheduled = ScheduledScopes::new();
        let problem = v1::Problem {
            retry_after: Some(Box::new(v1::Duration {
                duration_value: 120,
                unit: v1::TimeUnit::Seconds as i32,
            })),
            ..Default::default()
        };
        schedule_catalog_read(&mut scheduled, &spot, Err(&problem));
        assert_eq!(
            scheduled[&(spot.venue, spot.market_type)].0,
            tokio::time::Instant::now() + Duration::from_secs(120)
        );

        let (refresh, mut demand) = crate::catalog_demand_channel();
        refresh.request(&spot);
        assert!(!demand.begin_scheduled(&spot));
        assert_eq!(demand.recv().await.unwrap().0, spot);
        demand.complete(&spot);
        assert!(demand.begin_scheduled(&spot));
        refresh.request(&spot);
        assert!(demand.recv().now_or_never().is_none());
        demand.complete(&spot);
        refresh.request(&spot);
        assert_eq!(demand.recv().await.unwrap().0, spot);
    }

    #[tokio::test(start_paused = true)]
    async fn a_halted_spot_catalog_is_rechecked_until_trading_resumes() {
        use exi_venues::venue::historical::{HistoricalInterval, KlinePageRequest};
        let _guard = crate::catalog::COINBASE_CATALOG_TEST.lock().await;
        let clock = hold_clock();
        let reads = Arc::new(AtomicU16::new(0));
        let mut fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../corpora/coinbase/deterministic/spot-reopen.json"
        ))
        .unwrap();
        fixture["halted"]["products"]
            .as_array_mut()
            .expect("the halted fixture lists products")
            .push(serde_json::json!({
                "product_type": "SPOT",
                "product_venue": "CBE",
                "product_id": "ALIAS-USD",
                "base_currency_id": "ALIAS",
                "quote_currency_id": "USD",
                "price_increment": "0.01",
                "base_increment": "0.001",
                "status": "offline",
                "alias": "ALIAS-USDT"
            }));
        let answers = axum::Router::new().fallback({
            let reads = Arc::clone(&reads);
            move |uri: axum::http::Uri| {
                let answer = if uri.path() != "/api/v3/brokerage/market/products" {
                    axum::http::StatusCode::NOT_FOUND.into_response()
                } else {
                    match reads.fetch_add(1, Ordering::SeqCst) {
                        0 => fixture["halted"].to_string().into_response(),
                        1 => axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response(),
                        _ => fixture["open"].to_string().into_response(),
                    }
                };
                async move { answer }
            }
        });
        let (registry, discovery, server) =
            discovery_against(v1::ExiVenue::Coinbase, answers).await;
        let spot = scope(v1::ExiVenue::Coinbase, v1::MarketType::Spot);
        let futures = scope(v1::ExiVenue::Coinbase, v1::MarketType::Futures);
        let (_refresh, stop, worker) = run_discovery(discovery, Duration::from_secs(600));
        let status = || match lookup(&registry, &spot).outcome {
            Some(v1::list_catalog_result::Outcome::Snapshot(snapshot)) => {
                snapshot.instruments.first().and_then(|row| row.status)
            }
            _ => None,
        };
        let coinbase = exi_venues::venue_registry::venue(v1::ExiVenue::Coinbase)
            .expect("Coinbase is registered");
        let interval = |market_type: v1::MarketType, token: &str| {
            crate::historical::historical_interval_for_test(
                v1::ExiVenue::Coinbase,
                market_type,
                token,
            )
        };
        let spot_interval = interval(v1::MarketType::Spot, "5m")
            .expect("Coinbase spot supports five-minute candles");
        let futures_interval = interval(v1::MarketType::Futures, "5m")
            .expect("Coinbase futures supports five-minute candles");
        let candle_url = |market_type: v1::MarketType,
                          interval: HistoricalInterval,
                          symbol: &str| {
            let instrument = v1::InstrumentIdentity {
                instrument_id: exi_contract::format_instrument_id(
                    v1::ExiVenue::Coinbase,
                    market_type,
                    symbol,
                ),
                venue: v1::ExiVenue::Coinbase as i32,
                market_type: market_type as i32,
                venue_symbol: symbol.to_owned(),
            };
            let request =
                KlinePageRequest::open_span(&instrument, market_type, interval, 1_800_000_000_000)
                    .expect("the candle request plans");
            let mut url = url::Url::parse("https://example.invalid").expect("a build-only origin");
            coinbase.kline_request(&mut url, &request).map(|()| url)
        };
        let refusal = |market_type: v1::MarketType, interval: HistoricalInterval, symbol: &str| {
            let error = candle_url(market_type, interval, symbol)
                .expect_err("the candle request is refused");
            crate::historical::problem(&error.into())
        };
        let assert_catalog_unavailable = |symbol: &str| {
            let problem = refusal(v1::MarketType::Spot, spot_interval, symbol);
            assert_eq!(problem.error_id, 7_644, "{symbol}: {problem:?}");
            assert_eq!(
                problem.category,
                v1::ProblemCategory::Dependency as i32,
                "{symbol}: {problem:?}"
            );
            assert_eq!(
                problem.retry_disposition,
                v1::RetryDisposition::Retryable as i32,
                "{symbol}: {problem:?}"
            );
            assert!(
                problem.field_violations.is_empty(),
                "{symbol} must not answer with an interval violation: {problem:?}"
            );
        };
        let assert_terminal = |label: &str, problem: &v1::Problem| {
            assert_eq!(problem.error_id, 7_642, "{label}: {problem:?}");
            assert_eq!(
                problem.category,
                v1::ProblemCategory::Capability as i32,
                "{label}: {problem:?}"
            );
            assert_eq!(
                problem.retry_disposition,
                v1::RetryDisposition::Terminal as i32,
                "{label}: {problem:?}"
            );
        };
        assert!(
            settled(|| status() == Some(v1::InstrumentStatus::Halted as i32)
                && reports(&registry, &futures, "HTTP 404"))
            .await
        );
        // A spot catalog with no trading instruments cannot establish that a
        // symbol is absent; a halted product it lists still resolves by name.
        assert_catalog_unavailable("ABCUSD");
        let halted = candle_url(v1::MarketType::Spot, spot_interval, "XYZUSD")
            .expect("the halted product resolves by name");
        assert_eq!(
            halted.path(),
            "/api/v3/brokerage/market/products/XYZ-USD/candles"
        );
        // A listed alias-only product and an unsupported interval stay terminal
        // during the halt.
        let alias_only = refusal(v1::MarketType::Spot, spot_interval, "ALIASUSD");
        assert_terminal("listed alias-only product", &alias_only);
        assert!(
            alias_only.detail.contains("alias"),
            "the refusal names the alias: {alias_only:?}"
        );
        let unsupported = crate::historical::problem(
            &interval(v1::MarketType::Spot, "3m")
                .expect_err("Coinbase spot does not support three-minute candles"),
        );
        assert_terminal("unsupported spot candle interval", &unsupported);
        assert!(
            unsupported.detail.contains("interval"),
            "the refusal names the interval: {unsupported:?}"
        );
        // The spot halt does not make a missing futures symbol retryable.
        exi_venues::venue_registry::coinbase::catalog::decode_catalog(
            v1::MarketType::Futures,
            &[
                include_str!("../../../corpora/coinbase/deterministic/global_catalog_sample.json")
                    .as_bytes(),
            ],
            v1::Timestamp {
                epoch_value: 1_800_000_000_000,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
        )
        .expect("the synthetic Coinbase futures catalog decodes");
        let missing_futures = refusal(v1::MarketType::Futures, futures_interval, "ZZZUSDCPERP");
        assert_terminal(
            "missing futures symbol during a spot halt",
            &missing_futures,
        );
        tokio::task::yield_now().await;
        assert!(scope_problem(&registry, &spot).is_none());
        tokio::time::advance(Duration::from_secs(59)).await;
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            settled(|| reports(&registry, &spot, "HTTP 503")).await,
            "{} reads, {:?}",
            reads.load(Ordering::SeqCst),
            scope_problem(&registry, &spot)
        );
        tokio::task::yield_now().await;
        assert_eq!(status(), Some(v1::InstrumentStatus::Halted as i32));
        // The failed recheck leaves that catalog answer in force.
        assert_catalog_unavailable("ABCUSD");
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(settled(|| status() == Some(v1::InstrumentStatus::Trading as i32)).await);
        assert!(scope_problem(&registry, &spot).is_none());
        // The open catalog lists ABCUSD; a symbol it lacks is unsupported.
        let open = candle_url(v1::MarketType::Spot, spot_interval, "ABCUSD")
            .expect("the open catalog forms the native request");
        assert_eq!(
            open.path(),
            "/api/v3/brokerage/market/products/ABC-USD/candles"
        );
        let absent = refusal(v1::MarketType::Spot, spot_interval, "ZZZUSD");
        assert_terminal("missing spot symbol in an open catalog", &absent);
        tokio::time::advance(Duration::from_secs(180)).await;
        tokio::task::yield_now().await;
        assert_eq!(reads.load(Ordering::SeqCst), 3);
        stop.send(true).unwrap();
        worker.await.unwrap().unwrap();
        server.abort();
        clock.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_demanded_refresh_does_not_postpone_the_next_sweep() {
        // Binance spot answers its n-th read with HTTP 500 + n and Binance
        // futures with HTTP 510 + n, so each read leaves its own problem and
        // its end is observable. Only a sweep reads Binance spot.
        let (spot_reads, futures_reads) =
            (Arc::new(AtomicU16::new(500)), Arc::new(AtomicU16::new(510)));
        let answers = axum::Router::new().fallback({
            let (spot_reads, futures_reads) = (Arc::clone(&spot_reads), Arc::clone(&futures_reads));
            move |uri: axum::http::Uri| {
                let reads = if uri.path() == "/api/v3/exchangeInfo" {
                    &spot_reads
                } else {
                    &futures_reads
                };
                let status = reads.fetch_add(1, Ordering::SeqCst) + 1;
                async move {
                    axum::http::StatusCode::from_u16(status)
                        .unwrap()
                        .into_response()
                }
            }
        });
        let clock = hold_clock();
        let (registry, discovery, server) = discovery_against(v1::ExiVenue::Binance, answers).await;
        let spot = scope(v1::ExiVenue::Binance, v1::MarketType::Spot);
        let futures = scope(v1::ExiVenue::Binance, v1::MarketType::Futures);
        let (refresh, stop, worker) = run_discovery(discovery, Duration::from_secs(600));
        assert!(
            settled(|| reports(&registry, &spot, "HTTP 501")
                && reports(&registry, &futures, "HTTP 511"))
            .await,
            "the boot sweep reads both scopes"
        );

        // 500 s on, a lookup miss demands Binance futures, 100 s before the
        // next sweep is due.
        tokio::time::advance(Duration::from_secs(500)).await;
        refresh.consider(&futures, &lookup(&registry, &futures));
        assert!(
            settled(|| reports(&registry, &futures, "HTTP 512")).await,
            "the demanded read runs"
        );
        tokio::time::advance(Duration::from_secs(100)).await;
        assert!(
            settled(|| reports(&registry, &spot, "HTTP 502")).await,
            "the sweep due 600 s after the last one must run although a lookup was refreshed since"
        );
        assert!(settled(|| reports(&registry, &futures, "HTTP 513")).await);
        stop.send(true).unwrap();
        worker.await.unwrap().unwrap();
        server.abort();
        clock.abort();
    }

    /// Bybit's catalog venue. Bybit spot's n-th read is refused at once with
    /// HTTP 502 + n, so each spot read leaves its own problem. Bybit futures'
    /// read number `refused` gets HTTP 429 with a `Retry-After` of `REFUSAL`;
    /// its other reads get the retained catalog. The venue keeps when each
    /// Bybit futures read arrived.
    #[cfg(feature = "corpora")]
    fn bybit_futures_refused_once(
        refused: usize,
    ) -> (axum::Router, Arc<Mutex<Vec<tokio::time::Instant>>>) {
        let catalog: &'static [u8] =
            exi_test::corpora::read("bybit/linear-catalog-20261022/catalog.body").leak();
        let reads = Arc::new(Mutex::new(Vec::new()));
        let arrived = Arc::clone(&reads);
        let spot_reads = Arc::new(AtomicU16::new(502));
        let answers = axum::Router::new().fallback(move |uri: axum::http::Uri| {
            let linear = uri
                .query()
                .is_some_and(|query| query.contains("category=linear"));
            let answer = if linear {
                let mut reads = arrived.lock().unwrap();
                reads.push(tokio::time::Instant::now());
                Ok(reads.len())
            } else {
                Err(spot_reads.fetch_add(1, Ordering::SeqCst) + 1)
            };
            async move {
                match answer {
                    Ok(read) if read == refused => (
                        axum::http::StatusCode::TOO_MANY_REQUESTS,
                        [(
                            axum::http::header::RETRY_AFTER,
                            REFUSAL.as_secs().to_string(),
                        )],
                    )
                        .into_response(),
                    Ok(_) => catalog.into_response(),
                    Err(status) => axum::http::StatusCode::from_u16(status)
                        .unwrap()
                        .into_response(),
                }
            }
        });
        (answers, reads)
    }

    #[cfg(feature = "corpora")]
    #[tokio::test(start_paused = true)]
    async fn a_refused_catalog_scope_is_read_again_when_its_refusal_ends() {
        // The boot sweep's read validates Bybit futures; the read a lookup
        // miss demands next is refused for longer than a read waits.
        let (answers, reads) = bybit_futures_refused_once(2);
        let clock = hold_clock();
        let (registry, discovery, server) = discovery_against(v1::ExiVenue::Bybit, answers).await;
        let spot = scope(v1::ExiVenue::Bybit, v1::MarketType::Spot);
        let futures = scope(v1::ExiVenue::Bybit, v1::MarketType::Futures);
        let (refresh, stop, worker) = run_discovery(discovery, CATALOG_REFRESH_INTERVAL);
        assert!(
            settled(|| registry.has_snapshot(&futures) && reports(&registry, &spot, "HTTP 503"))
                .await,
            "the boot sweep reads both scopes"
        );
        let unlisted = registry
            .list(&v1::ListCatalogRequest {
                scope: Some(futures.clone()),
                venue_symbol: Some("EXIUNLISTEDUSDT".into()),
                ..Default::default()
            })
            .unwrap();
        refresh.consider(&futures, &unlisted);
        assert!(
            settled(|| reports(&registry, &futures, "HTTP 429")).await,
            "the refused read is reported beside the copy"
        );

        // Nothing is in flight. A second before the refusal ends, the venue
        // has not been asked again.
        tokio::time::advance(REFUSAL - Duration::from_secs(1)).await;
        for _ in 0..1_000 {
            tokio::task::yield_now().await;
        }
        assert_eq!(reads.lock().unwrap().len(), 2);
        assert!(reports(&registry, &futures, "HTTP 429"));
        // The refused scope waits without holding the worker: a lookup miss
        // on Bybit spot is read before the clock moves again.
        refresh.consider(&spot, &lookup(&registry, &spot));
        assert!(
            settled(|| reports(&registry, &spot, "HTTP 504")).await,
            "another scope's demanded read must not wait behind the refused scope"
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            settled(|| scope_problem(&registry, &futures).is_none()).await,
            "the scope must be read again when its refusal ends, not at the next sweep"
        );
        let reads = reads.lock().unwrap().clone();
        assert_eq!(reads.len(), 3);
        assert_eq!(reads[2] - reads[1], REFUSAL);
        stop.send(true).unwrap();
        worker.await.unwrap().unwrap();
        server.abort();
        clock.abort();
    }

    #[cfg(feature = "corpora")]
    #[tokio::test(start_paused = true)]
    async fn a_boot_sweep_refused_for_75_seconds_validates_the_scope_within_90_seconds() {
        // A deploy candidate's acceptance waits 90 s for its catalog. The boot
        // sweep's read of Bybit futures is refused for longer than a read
        // waits.
        let (answers, reads) = bybit_futures_refused_once(1);
        let clock = hold_clock();
        let (registry, discovery, server) = discovery_against(v1::ExiVenue::Bybit, answers).await;
        let spot = scope(v1::ExiVenue::Bybit, v1::MarketType::Spot);
        let futures = scope(v1::ExiVenue::Bybit, v1::MarketType::Futures);
        let booted = tokio::time::Instant::now();
        let (_refresh, stop, worker) = run_discovery(discovery, CATALOG_REFRESH_INTERVAL);
        assert!(
            settled(|| reports(&registry, &futures, "HTTP 429")
                && reports(&registry, &spot, "HTTP 503"))
            .await,
            "the boot sweep's read is refused"
        );
        // Nothing is in flight until the refusal ends.
        tokio::time::advance(REFUSAL).await;
        assert!(
            settled(|| registry.has_snapshot(&futures)).await,
            "the scope must be validated when its refusal ends, not at the next sweep"
        );
        assert!(booted.elapsed() <= Duration::from_secs(90));
        let reads = reads.lock().unwrap().clone();
        assert_eq!(reads.len(), 2);
        assert_eq!(reads[1] - reads[0], REFUSAL);
        stop.send(true).unwrap();
        worker.await.unwrap().unwrap();
        server.abort();
        clock.abort();
    }
}

#[cfg(all(test, feature = "corpora"))]
mod catalog_tests {
    use super::*;
    use crate::market_hub::{HubSubscription, MarketStreamDelivery};
    use futures_util::{SinkExt, StreamExt};
    use serde_json::{json, Value};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::WebSocketStream;
    use v1::{
        FeedConnectionState as S, FeedContinuityState as T, FeedGapCause as G, FeedGapRecovery as R,
    };

    /// How long a held loopback exchange may take in real time.
    const HOLD_LIMIT: Duration = Duration::from_secs(5);

    /// The problem EXI reports when a public WebSocket path is unavailable.
    const PUBLIC_WS_UNAVAILABLE: u32 = 7_630;

    /// ETH_USDT frames retained from a Gate Spot public capture, in capture
    /// order.
    const TRADES: [&str; 3] = [
        r#"{"time":1791816679,"time_ms":1791816679234,"channel":"spot.trades","event":"update","result":{"id":265419380,"id_market":265419380,"create_time":1791816679,"create_time_ms":"1791816679233.714000","side":"sell","currency_pair":"ETH_USDT","amount":"1.7518","price":"2520.03","range":"265419380-265419380","stock":"ETH","money":"USDT","trade_mode":0}}"#,
        r#"{"time":1791816679,"time_ms":1791816679895,"channel":"spot.trades","event":"update","result":{"id":265419381,"id_market":265419381,"create_time":1791816679,"create_time_ms":"1791816679894.673000","side":"buy","currency_pair":"ETH_USDT","amount":"0.002","price":"2520.04","range":"265419381-265419381","stock":"ETH","money":"USDT","trade_mode":0}}"#,
        r#"{"time":1791816680,"time_ms":1791816680404,"channel":"spot.trades","event":"update","result":{"id":265419382,"id_market":265419382,"create_time":1791816680,"create_time_ms":"1791816680403.887000","side":"sell","currency_pair":"ETH_USDT","amount":"9.3338","price":"2520.03","range":"265419382-265419382","stock":"ETH","money":"USDT","trade_mode":0}}"#,
    ];
    const BOOK_TICKERS: [&str; 2] = [
        r#"{"time":1791816679,"time_ms":1791816679116,"channel":"spot.book_ticker","event":"update","result":{"t":1791816679101,"u":28758149011,"s":"ETH_USDT","b":"2520.03","B":"0.5723","a":"2520.04","A":"1.8869"}}"#,
        r#"{"time":1791816679,"time_ms":1791816679159,"channel":"spot.book_ticker","event":"update","result":{"t":1791816679153,"u":28758149044,"s":"ETH_USDT","b":"2520.03","B":"0.5723","a":"2520.04","A":"2.9181"}}"#,
    ];

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Feed {
        /// The feed whose acknowledgement the peer withholds.
        Trade,
        /// The acknowledged neighbour on the same connection.
        Bbo,
    }

    /// One hub item, reduced to what the cases judge: a status's state,
    /// continuity, epoch and problem; a gap's cause, recovery and epoch; an
    /// event's epoch.
    #[derive(Debug, PartialEq, Eq)]
    enum Seen {
        Status(Feed, S, T, u64, u32),
        Gap(Feed, G, R, Option<u64>),
        Event(Feed, u64),
    }

    fn continuous(feed: Feed) -> Seen {
        Seen::Status(feed, S::Connected, T::Continuous, 1, 0)
    }

    fn timed_out(feed: Feed) -> Seen {
        Seen::Status(feed, S::Connected, T::Gapped, 1, PUBLIC_WS_UNAVAILABLE)
    }

    fn interrupted(feed: Feed) -> Seen {
        Seen::Gap(feed, G::NetworkInterruption, R::ContinueCurrent, Some(1))
    }

    fn event(feed: Feed) -> Seen {
        Seen::Event(feed, 1)
    }

    /// Await `future` with the paused clock held still, or `None` once the
    /// real-time bound passes.
    async fn held<F: std::future::Future>(future: F) -> Option<F::Output> {
        let started = std::time::Instant::now();
        tokio::pin!(future);
        while started.elapsed() < HOLD_LIMIT {
            tokio::select! {
                biased;
                output = &mut future => return Some(output),
                () = tokio::task::yield_now() => {}
            }
        }
        None
    }

    fn feed_key(family: &str) -> v1::FeedKey {
        exi_contract::parse_feed_id(&format!("feed://gateio/spot/ETHUSDT/{family}"))
            .expect("the case feed id is canonical")
    }

    /// The peer's acceptance of one subscription request.
    fn acceptance(request: &Value) -> Message {
        Message::text(
            json!({
                "time": request["time"],
                "channel": request["channel"],
                "event": "subscribe",
                "payload": request["payload"],
                "result": {"status": "success"},
            })
            .to_string(),
        )
    }

    /// One Gate.io lane, built as boot builds it, with its spot WebSocket
    /// served by the peer and a hub subscriber demanding both feeds.
    struct Chain {
        _shutdown: watch::Sender<bool>,
        stream: HubSubscription,
        peer: WebSocketStream<TcpStream>,
        trade: v1::FeedKey,
        bbo: v1::FeedKey,
        /// The trade subscription request, which the peer has not answered.
        trade_request: Value,
    }

    impl Chain {
        /// Start the lane and serve its connection until the peer has accepted
        /// the book-ticker subscription and the hub has reported that feed
        /// connected. Returns the items read until then.
        async fn start() -> (Self, Vec<Seen>) {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("the peer binds a loopback port");
            let mut config = ExiConfig::public().expect("public configuration builds");
            config
                .venues
                .retain(|venue| venue.venue == v1::ExiVenue::Gateio);
            let gate = &mut config.venues[0];
            let mut endpoints = gate.endpoints();
            endpoints.spot_public_ws = format!(
                "ws://{}",
                listener.local_addr().expect("the peer has an address")
            )
            .parse()
            .expect("the peer's URL parses");
            gate.endpoints_override = Some(endpoints);
            let catalog = CatalogRegistry::new(&config).expect("the registry builds");
            catalog
                .decode_and_publish(
                    v1::CatalogScope {
                        venue: v1::ExiVenue::Gateio as i32,
                        market_type: v1::MarketType::Spot as i32,
                    },
                    &exi_test::corpora::read("gateio/spot-20261012/catalogs/000.body"),
                    v1::Timestamp {
                        epoch_value: 1,
                        unit: v1::TimeUnit::Milliseconds as i32,
                        kind: v1::TimestampKind::Receive as i32,
                    },
                )
                .expect("the retained Gate.io spot catalog loads");
            let rest_authority = RestAuthority::new(
                &config.venues,
                Ipv4Addr::LOCALHOST.into(),
                crate::SafetyReservations::default(),
                crate::WallClock::System,
            )
            .expect("the REST authority builds");
            let (worker, demand, hub, _, _) = build_market_data_worker(
                &config,
                v1::ProducerIdentity {
                    instance_id: "gate-deadline".to_owned(),
                },
                Arc::new(PublicSupplementCache::new()),
                &rest_authority,
                &catalog_demand_channel().0,
            )
            .expect("boot's market-data worker builds");
            let (shutdown, worker_shutdown) = watch::channel(false);
            tokio::spawn(crate::runtime::supervise_worker(
                worker,
                worker_shutdown,
                SupervisorPolicy::default(),
            ));

            let (trade, bbo) = (feed_key("trade"), feed_key("bbo"));
            let demanded = [&trade, &bbo].map(|key| v1::FeedDemand {
                feed_key: Some(key.clone()),
                conflatable: false,
                refresh_interval: None,
                open_span_candle: false,
            });
            let admission = demand
                .admit_stream(&demanded, &catalog, None)
                .await
                .expect("admission reads the catalog");
            assert_eq!(admission.feeds.len(), 2, "{:?}", admission.results);
            let interest = demand
                .open_stream(crate::demand::DemandClass::Ordinary, &admission.feeds)
                .expect("demand opens");
            let stream = hub
                .subscribe("gate-deadline".to_owned(), admission, interest)
                .expect("the hub takes the subscriber");

            // The kernel completes the TCP connection in real time. A paused
            // clock could race ahead to the lane's connect timeout before the
            // peer gets the socket. Freeze time before exchanging any frames.
            let (socket, _) = tokio::time::timeout(HOLD_LIMIT, listener.accept())
                .await
                .expect("the connection reaches the peer")
                .expect("the lane connects");
            tokio::time::pause();
            let mut peer = held(tokio_tungstenite::accept_async(socket))
                .await
                .expect("the WebSocket handshake finishes")
                .expect("the WebSocket handshake succeeds");
            // Gate.io subscribes each topic when the connection opens.
            let mut requests = Vec::new();
            for _ in 0..2 {
                let request = held(peer.next())
                    .await
                    .expect("a subscription request arrives")
                    .expect("the connection stays open")
                    .expect("the request is readable");
                let Message::Text(text) = request else {
                    panic!("a subscription request is text: {request:?}");
                };
                requests.push(serde_json::from_str::<Value>(&text).expect("a request is JSON"));
            }
            let channel = |name: &str| {
                requests
                    .iter()
                    .find(|request| request["channel"] == name)
                    .unwrap_or_else(|| panic!("no {name} request in {requests:?}"))
                    .clone()
            };
            let (trade_request, bbo_request) =
                (channel("spot.trades"), channel("spot.book_ticker"));
            held(peer.send(acceptance(&bbo_request)))
                .await
                .expect("the acceptance is written")
                .expect("the connection stays open");
            let mut chain = Self {
                _shutdown: shutdown,
                stream,
                peer,
                trade,
                bbo,
                trade_request,
            };
            let seen = chain.read_through(&continuous(Feed::Bbo)).await;
            (chain, seen)
        }

        /// Write frames to the lane's connection, holding the clock.
        async fn send(&mut self, frames: &[&str]) {
            for frame in frames {
                held(self.peer.send(Message::text((*frame).to_owned())))
                    .await
                    .expect("the frame is written")
                    .expect("the connection stays open");
            }
        }

        /// Accept the trade subscription after its deadline.
        async fn accept_trade_late(&mut self) {
            let acceptance = acceptance(&self.trade_request);
            held(self.peer.send(acceptance))
                .await
                .expect("the acceptance is written")
                .expect("the connection stays open");
        }

        fn reduce(&self, delivery: MarketStreamDelivery) -> Option<Seen> {
            use v1::market_stream_item::Item;
            let feed = |key: Option<&v1::FeedKey>| {
                if key == Some(&self.trade) {
                    Feed::Trade
                } else if key == Some(&self.bbo) {
                    Feed::Bbo
                } else {
                    panic!("an item names a feed the case did not demand: {key:?}")
                }
            };
            let namespaced = |namespace: Option<&v1::FeedSequenceNamespace>| {
                feed(namespace.and_then(|namespace| namespace.feed_key.as_ref()))
            };
            match delivery.into_owned_item().item {
                Some(Item::Admission(_)) => None,
                Some(Item::Connection(status)) => Some(Seen::Status(
                    namespaced(status.namespace.as_ref()),
                    status.state(),
                    status.continuity(),
                    status.connection_epoch,
                    status.problem.map_or(0, |problem| problem.error_id),
                )),
                Some(Item::Gap(gap)) => Some(Seen::Gap(
                    namespaced(gap.namespace.as_ref()),
                    gap.cause(),
                    gap.recovery(),
                    gap.connection_epoch,
                )),
                Some(Item::Event(event)) => Some(Seen::Event(
                    feed(event.feed_key.as_ref()),
                    event.connection_epoch,
                )),
                item => panic!("the case expects no such item: {item:?}"),
            }
        }

        fn delivered(
            item: Option<Result<MarketStreamDelivery, tonic::Status>>,
        ) -> MarketStreamDelivery {
            item.expect("the hub stream stays open")
                .expect("the hub stream does not fail")
        }

        /// The next item, letting the clock move. With nothing in transit,
        /// the clock moves to the trade subscription's deadline.
        async fn next_at_deadline(&mut self) -> Seen {
            loop {
                let delivery = Self::delivered(self.stream.next().await);
                if let Some(seen) = self.reduce(delivery) {
                    return seen;
                }
            }
        }

        /// The items up to and including `last`, holding the clock.
        async fn read_through(&mut self, last: &Seen) -> Vec<Seen> {
            let mut seen = Vec::new();
            while seen.last() != Some(last) {
                let Some(item) = held(self.stream.next()).await else {
                    panic!("{last:?} did not arrive within {HOLD_LIMIT:?}; read {seen:?}");
                };
                seen.extend(self.reduce(Self::delivered(item)));
            }
            seen
        }
    }

    /// A feed that never streamed meets its deadline: only it reports the
    /// interruption, on the open connection, and it is not refused, so a late
    /// acceptance restores it.
    #[tokio::test]
    async fn withheld_acknowledgement_times_out_one_feed_and_a_late_one_restores_it() {
        let (mut chain, seen) = Chain::start().await;
        assert_eq!(seen, [continuous(Feed::Bbo)]);

        let mut seen = vec![chain.next_at_deadline().await];
        chain.send(&BOOK_TICKERS[..1]).await;
        seen.extend(chain.read_through(&event(Feed::Bbo)).await);
        assert_eq!(
            seen,
            [
                timed_out(Feed::Trade),
                interrupted(Feed::Trade),
                event(Feed::Bbo)
            ]
        );

        chain.accept_trade_late().await;
        chain.send(&BOOK_TICKERS[1..]).await;
        assert_eq!(
            chain.read_through(&event(Feed::Bbo)).await,
            [continuous(Feed::Trade), event(Feed::Bbo)]
        );
    }

    /// Data establishes a feed whose acknowledgement is withheld. Its deadline
    /// still interrupts it, its data keeps arriving on the same connection,
    /// and a late acceptance changes nothing.
    #[tokio::test]
    async fn data_establishes_a_withheld_feed_that_survives_its_deadline() {
        let (mut chain, seen) = Chain::start().await;
        assert_eq!(seen, [continuous(Feed::Bbo)]);

        chain.send(&TRADES[..1]).await;
        assert_eq!(
            chain.read_through(&event(Feed::Trade)).await,
            [continuous(Feed::Trade), event(Feed::Trade)]
        );

        let mut seen = vec![chain.next_at_deadline().await];
        chain.send(&[TRADES[1], BOOK_TICKERS[0]]).await;
        seen.extend(chain.read_through(&event(Feed::Bbo)).await);
        assert_eq!(
            seen,
            [
                timed_out(Feed::Trade),
                interrupted(Feed::Trade),
                event(Feed::Trade),
                continuous(Feed::Trade),
                event(Feed::Bbo),
            ]
        );

        chain.accept_trade_late().await;
        chain.send(&[TRADES[2], BOOK_TICKERS[1]]).await;
        assert_eq!(
            chain.read_through(&event(Feed::Bbo)).await,
            [event(Feed::Trade), event(Feed::Bbo)]
        );
    }
}
