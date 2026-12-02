use exi_contract::CONTRACT_VERSION;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tracing::{error, info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleState {
    Starting,
    Running,
    Draining,
    Stopped,
}

impl LifecycleState {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Draining => "draining",
            Self::Stopped => "stopped",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SupervisorPolicy {
    pub reconnect_delay: Duration,
    pub shutdown_grace: Duration,
}

impl Default for SupervisorPolicy {
    fn default() -> Self {
        Self {
            reconnect_delay: Duration::from_secs(1),
            shutdown_grace: Duration::from_secs(5),
        }
    }
}

#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error("worker shutdown grace must be nonzero")]
    ZeroShutdownGrace,
}

/// Why a supervised worker stopped. A retryable failure restarts that worker
/// alone; a fatal one leaves it stopped until shutdown.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WorkerFailure {
    #[error("{0}")]
    Retryable(String),
    #[error("{0}")]
    Fatal(String),
}

pub type WorkerFuture = Pin<Box<dyn Future<Output = Result<(), WorkerFailure>> + Send + 'static>>;

pub trait SupervisedWorker: Send + Sync {
    fn run(&self, shutdown: watch::Receiver<bool>) -> WorkerFuture;
}

/// One independently restarted worker and the name its logs carry.
#[derive(Clone)]
pub struct WorkerSpec {
    name: String,
    worker: Arc<dyn SupervisedWorker>,
}

impl WorkerSpec {
    #[must_use]
    pub fn new(name: impl Into<String>, worker: Arc<dyn SupervisedWorker>) -> Self {
        Self {
            name: name.into(),
            worker,
        }
    }
}

pub struct ExiSupervisor {
    shutdown: watch::Receiver<bool>,
    workers: Vec<WorkerSpec>,
    policy: SupervisorPolicy,
}

#[derive(Clone)]
pub struct ExiHandle {
    shutdown: watch::Sender<bool>,
}

impl ExiSupervisor {
    pub fn new(
        workers: Vec<WorkerSpec>,
        policy: SupervisorPolicy,
    ) -> Result<(Self, ExiHandle), SupervisorError> {
        if policy.shutdown_grace.is_zero() {
            return Err(SupervisorError::ZeroShutdownGrace);
        }
        let (shutdown, shutdown_rx) = watch::channel(false);
        Ok((
            Self {
                shutdown: shutdown_rx,
                workers,
                policy,
            },
            ExiHandle { shutdown },
        ))
    }

    pub async fn run(mut self) {
        self.transition(LifecycleState::Starting, "EXI supervisor starting");
        let mut managers = JoinSet::new();
        for worker in self.workers.iter().cloned() {
            managers.spawn(supervise_worker(worker, self.shutdown.clone(), self.policy));
        }
        self.transition(LifecycleState::Running, "EXI supervisor running");

        loop {
            tokio::select! {
                _ = wait_for_shutdown(&mut self.shutdown) => break,
                joined = managers.join_next(), if !managers.is_empty() => {
                    if let Some(Err(join_error)) = joined {
                        error!(error = %join_error, "EXI worker manager terminated unexpectedly");
                    }
                }
            }
        }

        self.transition(LifecycleState::Draining, "EXI supervisor draining");
        while let Some(joined) = managers.join_next().await {
            if let Err(join_error) = joined {
                error!(error = %join_error, "EXI worker manager failed while draining");
            }
        }
        self.transition(LifecycleState::Stopped, "EXI supervisor stopped");
    }

    fn transition(&self, lifecycle: LifecycleState, message: &'static str) {
        info!(
            lifecycle = lifecycle.as_str(),
            worker_count = self.workers.len(),
            contract_version = CONTRACT_VERSION,
            "{message}"
        );
    }
}

impl ExiHandle {
    pub fn request_shutdown(&self) {
        self.shutdown.send_replace(true);
    }
}

pub(crate) async fn supervise_worker(
    spec: WorkerSpec,
    mut shutdown: watch::Receiver<bool>,
    policy: SupervisorPolicy,
) {
    let mut restart_count = 0_u64;
    loop {
        if *shutdown.borrow() {
            return;
        }
        let mut worker_task = tokio::spawn(spec.worker.run(shutdown.clone()));
        let worker_result = tokio::select! {
            result = &mut worker_task => result,
            _ = wait_for_shutdown(&mut shutdown) => {
                drain_worker(&mut worker_task, policy.shutdown_grace).await;
                return;
            }
        };
        if *shutdown.borrow() {
            return;
        }
        let failure = match worker_result {
            Ok(Ok(())) => WorkerFailure::Retryable("worker exited before shutdown".to_owned()),
            Ok(Err(failure)) => failure,
            Err(_) => WorkerFailure::Retryable("worker panicked".to_owned()),
        };
        match &failure {
            WorkerFailure::Fatal(detail) => {
                error!(
                    worker = spec.name.as_str(),
                    detail = detail.as_str(),
                    restart_count,
                    "EXI worker stopped and is not restarted"
                );
                wait_for_shutdown(&mut shutdown).await;
                return;
            }
            WorkerFailure::Retryable(detail) => warn!(
                worker = spec.name.as_str(),
                detail = detail.as_str(),
                restart_count,
                "EXI worker failed; restarting it alone"
            ),
        }
        restart_count = restart_count.saturating_add(1);
        if wait_delay_or_shutdown(policy.reconnect_delay, &mut shutdown).await {
            return;
        }
    }
}

async fn drain_worker(worker: &mut JoinHandle<Result<(), WorkerFailure>>, grace: Duration) {
    if tokio::time::timeout(grace, &mut *worker).await.is_err() {
        worker.abort();
        let _ = worker.await;
    }
}

async fn wait_delay_or_shutdown(delay: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return true;
    }
    tokio::select! {
        () = tokio::time::sleep(delay) => false,
        _ = wait_for_shutdown(shutdown) => true,
    }
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(unix)]
pub async fn wait_for_shutdown_signal() -> std::io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
pub async fn wait_for_shutdown_signal() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}
