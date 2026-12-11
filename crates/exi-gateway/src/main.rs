use exi_gateway::boot::{start_exi_serving, ExiBootPlan};
use exi_gateway::parse_process_arguments;
use std::error::Error;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::reload;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::Layer;
use tracing_subscriber::{fmt, EnvFilter};

/// The Pyroscope receiver EXI sends CPU profiles to. Unset or empty, EXI sends
/// none.
const PYROSCOPE_URL_KEY: &str = "EXI_PYROSCOPE_URL";

/// The receiver `EXI_PYROSCOPE_URL` names, if any. A value that is not an
/// http or https URL with a host stops EXI before it binds a listener.
fn profiler_url() -> Result<Option<String>, Box<dyn Error + Send + Sync>> {
    let url = match std::env::var(PYROSCOPE_URL_KEY) {
        Ok(url) if url.is_empty() => return Ok(None),
        Ok(url) => url,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(format!("{PYROSCOPE_URL_KEY} is not valid Unicode (value redacted)").into())
        }
    };
    validate_profiler_url(&url)?;
    Ok(Some(url))
}

/// Check a configured profiler receiver URL. The refusal never repeats the
/// value, which may carry credentials in its userinfo or query, or be mistaken
/// for one; it names the setting and the required form instead.
fn validate_profiler_url(url: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    match url::Url::parse(url) {
        Ok(parsed) if matches!(parsed.scheme(), "http" | "https") && parsed.host().is_some() => {
            Ok(())
        }
        _ => Err(format!(
            "{PYROSCOPE_URL_KEY} is not an http or https URL with a host (value redacted)"
        )
        .into()),
    }
}

/// Non-blocking stdout log writer. Formatted records are handed to a bounded
/// channel drained by a dedicated thread, so a full stdout pipe (a paused
/// reader, a stalled collector) back-pressures only the logging thread and can
/// never wedge a Tokio runtime worker mid-log. When the channel is full records
/// are dropped rather than blocking the producer; the count of dropped records
/// is surfaced into the stream so the loss is never silent.
mod log_writer {
    use std::io::{self, Write};
    use std::mem;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::mpsc::{sync_channel, RecvTimeoutError, SyncSender, TrySendError};
    use std::sync::Arc;
    use std::thread::{self, JoinHandle};
    use std::time::Duration;
    use tracing_subscriber::fmt::MakeWriter;

    const CHANNEL_CAPACITY: usize = 8_192;
    const SHUTDOWN_POLL: Duration = Duration::from_millis(200);

    #[derive(Clone)]
    pub struct NonBlockingStdout {
        tx: SyncSender<Vec<u8>>,
        dropped: Arc<AtomicU64>,
    }

    /// Flushes buffered records on shutdown. The subscriber holds a sender for
    /// the life of the process, so the drain thread cannot be woken by the
    /// channel closing; instead the guard sets a shutdown flag (the drain thread
    /// polls it) and then joins. Held in `main` for the whole process.
    pub struct DrainGuard {
        shutdown: Arc<AtomicBool>,
        handle: Option<JoinHandle<()>>,
    }

    impl Drop for DrainGuard {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Release);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    /// Per-event buffer: the fmt layer writes one formatted record into it and
    /// drops it, at which point the whole record is enqueued atomically so
    /// records from different worker threads never interleave.
    pub struct RecordBuf {
        tx: SyncSender<Vec<u8>>,
        dropped: Arc<AtomicU64>,
        buf: Vec<u8>,
    }

    impl Write for RecordBuf {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.buf.extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Drop for RecordBuf {
        fn drop(&mut self) {
            if self.buf.is_empty() {
                return;
            }
            let record = mem::take(&mut self.buf);
            if let Err(TrySendError::Full(_)) = self.tx.try_send(record) {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    impl<'a> MakeWriter<'a> for NonBlockingStdout {
        type Writer = RecordBuf;

        fn make_writer(&'a self) -> Self::Writer {
            RecordBuf {
                tx: self.tx.clone(),
                dropped: Arc::clone(&self.dropped),
                buf: Vec::new(),
            }
        }
    }

    #[must_use]
    pub fn non_blocking_stdout() -> (NonBlockingStdout, DrainGuard) {
        let (tx, rx) = sync_channel::<Vec<u8>>(CHANNEL_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        let drain_dropped = Arc::clone(&dropped);
        let shutdown = Arc::new(AtomicBool::new(false));
        let drain_shutdown = Arc::clone(&shutdown);
        let handle = thread::Builder::new()
            .name("exi-log-writer".to_owned())
            .spawn(move || {
                let mut out = io::stdout();
                let write_record = |out: &mut io::Stdout, record: &[u8]| {
                    let missed = drain_dropped.swap(0, Ordering::Relaxed);
                    if missed > 0 {
                        let _ = writeln!(
                            out,
                            "{{\"level\":\"WARN\",\"target\":\"exi-log-writer\",\"message\":\"dropped {missed} log records under stdout backpressure\"}}"
                        );
                    }
                    let _ = out.write_all(record);
                };
                loop {
                    match rx.recv_timeout(SHUTDOWN_POLL) {
                        Ok(record) => write_record(&mut out, &record),
                        Err(RecvTimeoutError::Timeout) => {
                            if drain_shutdown.load(Ordering::Acquire) {
                                while let Ok(record) = rx.try_recv() {
                                    write_record(&mut out, &record);
                                }
                                break;
                            }
                        }
                        Err(RecvTimeoutError::Disconnected) => break,
                    }
                }
                let _ = out.flush();
            })
            .expect("spawn exi-log-writer thread");
        (
            NonBlockingStdout { tx, dropped },
            DrainGuard {
                shutdown,
                handle: Some(handle),
            },
        )
    }
}

fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let flags = parse_process_arguments(std::env::args_os().skip(1))?;
    let telemetry = exi_telemetry::provider("exi", profiler_url()?.as_deref())?;
    // Non-blocking log writer: a full stdout pipe must never wedge a runtime
    // worker mid-log. The guard drains a dedicated thread and must outlive the
    // subscriber so buffered records flush on shutdown.
    let (log_writer, _log_guard) = log_writer::non_blocking_stdout();
    let base_directives = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_owned());
    let filter = EnvFilter::try_new(&base_directives).unwrap_or_else(|_| EnvFilter::new("info"));
    let (filter, reload_handle) = reload::Layer::new(filter);
    tracing_subscriber::registry()
        .with(
            fmt::layer()
                .json()
                .with_writer(log_writer)
                .with_filter(filter),
        )
        .with(exi_telemetry::layer(
            &telemetry,
            "exi",
            exi_telemetry::exi_target,
        ))
        .init();

    let mut plan = ExiBootPlan::from_env()?;
    if let Some(path) = flags.controlled_origin.as_deref() {
        plan = plan.with_controlled_origin_file(path)?;
    }
    if let Some(path) = flags.rollout_handshake_plan.as_deref() {
        plan = plan.with_rollout_handshake_plan_file(path)?;
    }
    let result = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async {
            tokio::spawn(runtime_verbosity_toggle(reload_handle, base_directives));
            start_exi_serving(plan).await?.run_until_shutdown().await
        });
    telemetry.shutdown();
    result
}

/// SIGUSR1 flips the `exi` targets between its configured level and debug at runtime, so a live wedge is traced without a restart.
async fn runtime_verbosity_toggle<S>(
    reload_handle: reload::Handle<EnvFilter, S>,
    base_directives: String,
) where
    S: 'static,
{
    let Ok(mut signal) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())
    else {
        return;
    };
    let mut verbose = false;
    while signal.recv().await.is_some() {
        verbose = !verbose;
        let directives = if verbose {
            format!("{base_directives},exi=debug")
        } else {
            base_directives.clone()
        };
        let Ok(filter) = EnvFilter::try_new(&directives) else {
            continue;
        };
        if reload_handle.reload(filter).is_ok() {
            tracing::info!(verbose, directives = %directives, "runtime log verbosity toggled");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{validate_profiler_url, PYROSCOPE_URL_KEY};

    /// Every rejected value is redacted: it may carry credentials, and a
    /// value the parser reads as a scheme can be a secret too. The refusal
    /// still names the setting and the form it requires.
    #[test]
    fn profiler_url_validation_redacts_a_rejected_url() {
        for value in [
            "ftp://operator:super-secret@127.0.0.1:9999/profiles?token=super-secret",
            "not a url with super-secret",
            "super-secret",
        ] {
            let error = validate_profiler_url(value).unwrap_err().to_string();
            assert!(error.contains(PYROSCOPE_URL_KEY), "{error}");
            assert!(
                error.contains("is not an http or https URL with a host"),
                "{error}"
            );
            assert!(error.contains("value redacted"), "{error}");
            assert!(!error.contains(value), "{value:?} is echoed: {error}");
        }
    }

    /// An http or https URL with a host is accepted.
    #[test]
    fn profiler_url_validation_accepts_http_and_https_with_a_host() {
        assert!(validate_profiler_url("http://127.0.0.1:4040").is_ok());
        assert!(validate_profiler_url("https://pyroscope.example/profile").is_ok());
        assert!(validate_profiler_url("ftp://127.0.0.1:9999").is_err());
        assert!(validate_profiler_url("http://").is_err());
    }
}
