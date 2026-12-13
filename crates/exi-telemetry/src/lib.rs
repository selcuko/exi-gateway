//! EXI's request tracing and its optional CPU profiling.
//!
//! [`provider`] starts the OTLP trace exporter and, given a Pyroscope receiver,
//! a CPU profiler. [`layer`] exports the spans whose target the process
//! accepts, under the instrumentation scope it names. [`server_span`] opens a
//! request span under an incoming W3C trace context, and [`PostgresTraceExt`]
//! traces a Postgres driver call inside a traced operation.

mod cpu_backend;

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry::global;
use opentelemetry::trace::{TraceContextExt, TracerProvider};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use opentelemetry_sdk::Resource;
use pyroscope::pyroscope::{PyroscopeAgent, PyroscopeAgentRunning};
use pyroscope::session::Session;
use tracing::{field, Instrument, Span, Subscriber};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::Layer;

const PROFILE_SAMPLE_RATE_HZ: u32 = 100;

pub struct Telemetry {
    traces: SdkTracerProvider,
    profiles: Option<CpuProfiler>,
}

pub struct CpuProfiler {
    agent: PyroscopeAgent<PyroscopeAgentRunning>,
}

impl CpuProfiler {
    /// Send the samples taken since the agent's last 10-second upload, as the
    /// agent's own stop does, and leave its threads to the process exit. The
    /// agent's shutdown would join a timer thread that wakes only at the next
    /// 10-second wall-clock mark. The send is a loopback POST bounded by the
    /// SDK's 10-second request timeout.
    pub fn shutdown(mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let reports = self.agent.backend.report()?;
        Session::new(now / 10 * 10 + 10, self.agent.config.clone(), reports)?.send()?;
        Ok(())
    }
}

impl Telemetry {
    /// Flush traces, then send the final CPU profile. A failure in either step
    /// is logged and does not decide the process's exit result; the batch
    /// trace flush runs even when the profile upload fails.
    pub fn shutdown(self) {
        run_shutdown(
            || self.traces.shutdown().map_err(|error| error.to_string()),
            self.profiles
                .map(|profiles| move || profiles.shutdown().map_err(|error| error.to_string())),
        );
    }
}

/// Run the two shutdown steps in order, logging each failure. The steps are
/// closures so a test can prove a failed profile upload cannot skip the trace
/// flush, and that no failure escapes as the process's result.
fn run_shutdown(
    traces: impl FnOnce() -> Result<(), String>,
    profiles: Option<impl FnOnce() -> Result<(), String>>,
) {
    if let Err(error) = traces() {
        tracing::warn!(%error, "trace flush failed at telemetry shutdown");
    }
    if let Some(profiles) = profiles {
        if let Err(error) = profiles() {
            tracing::warn!(%error, "CPU profile upload failed at telemetry shutdown");
        }
    }
}

/// Start sampling this process's CPU and sending the profiles to the Pyroscope
/// receiver at `url`.
pub fn profiler(
    service: &'static str,
    url: &str,
) -> Result<CpuProfiler, Box<dyn std::error::Error + Send + Sync>> {
    let agent = PyroscopeAgent::builder(url, service)
        .backend(cpu_backend::backend(PROFILE_SAMPLE_RATE_HZ))
        .build()?
        .start()?;
    Ok(CpuProfiler { agent })
}

/// Trace this process, and profile it when `profiler_url` names a Pyroscope
/// receiver. Without one the process sends no profiles.
pub fn provider(
    service: &'static str,
    profiler_url: Option<&str>,
) -> Result<Telemetry, Box<dyn std::error::Error + Send + Sync>> {
    global::set_text_map_propagator(TraceContextPropagator::new());
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .build()?;
    let traces = SdkTracerProvider::builder()
        .with_resource(Resource::builder().with_service_name(service).build())
        .with_sampler(Sampler::AlwaysOn)
        .with_batch_exporter(exporter)
        .build();
    let profiles = profiler_url.map(|url| profiler(service, url)).transpose()?;
    Ok(Telemetry { traces, profiles })
}

/// Export the spans whose target `exported_target` accepts, under the
/// instrumentation scope `scope`.
pub fn layer<S>(
    telemetry: &Telemetry,
    scope: &'static str,
    exported_target: fn(&str) -> bool,
) -> impl Layer<S> + Send + Sync + 'static
where
    S: Subscriber + for<'a> LookupSpan<'a> + Send + Sync + 'static,
{
    tracing_opentelemetry::layer()
        .with_tracer(telemetry.traces.tracer(scope))
        .with_filter(filter_fn(move |metadata| {
            metadata.is_span() && exported_target(metadata.target())
        }))
}

/// Whether a span target is EXI's: the `exi` binary's or an `exi_*` crate's.
pub fn exi_target(target: &str) -> bool {
    target == "exi" || target.starts_with("exi::") || target.starts_with("exi_")
}

pub fn server_span<'a>(
    method: &str,
    path: &str,
    headers: impl Iterator<Item = (&'a str, &'a str)>,
) -> Span {
    let carrier: HashMap<_, _> = headers
        .map(|(name, value)| (name.to_ascii_lowercase(), value.to_owned()))
        .collect();
    let parent = global::get_text_map_propagator(|propagator| propagator.extract(&carrier));
    let span = tracing::info_span!("request", otel.name = %format!("{method} {path}"), otel.kind = "server", http.request.method = method, url.path = path, trace_id = field::Empty, http.response.status_code = field::Empty, otel.status_code = field::Empty);
    span.set_parent(parent);
    record_trace_id(&span);
    span
}

pub fn record_trace_id(span: &Span) {
    let context = span.context();
    span.record(
        "trace_id",
        context.span().span_context().trace_id().to_string(),
    );
}

/// Trace a Postgres driver's future without recording its bind values, inside
/// a traced operation only: a background loop's statements would each start a
/// trace of one span.
pub trait PostgresTraceExt<T, E>:
    std::future::Future<Output = Result<T, E>> + Send + Sized
{
    fn trace_postgres(
        self,
        operation: &'static str,
    ) -> impl std::future::Future<Output = Result<T, E>> + Send {
        async move {
            let traced = Span::current().context().span().span_context().is_valid();
            if !traced {
                return self.await;
            }
            let span = tracing::info_span!(
                "postgres",
                otel.name = %format!("postgres.{operation}"),
                otel.kind = "client",
                db.system.name = "postgresql",
                db.operation.name = operation,
                trace_id = field::Empty,
                otel.status_code = field::Empty,
            );
            record_trace_id(&span);
            let result = self.instrument(span.clone()).await;
            if result.is_err() {
                span.record("otel.status_code", "ERROR");
            }
            result
        }
    }
}

impl<F, T, E> PostgresTraceExt<T, E> for F where F: std::future::Future<Output = Result<T, E>> + Send
{}

#[cfg(test)]
mod tests {
    use super::run_shutdown;
    use std::cell::RefCell;

    /// A profile upload that fails is logged rather than returned, so the
    /// process's own exit result survives; the trace flush runs first.
    #[test]
    fn shutdown_flushes_traces_before_a_failing_profile_upload() {
        let steps = RefCell::new(Vec::new());
        run_shutdown(
            || {
                steps.borrow_mut().push("traces");
                Ok(())
            },
            Some(|| {
                steps.borrow_mut().push("profiles");
                Err("receiver is unreachable".to_owned())
            }),
        );
        assert_eq!(*steps.borrow(), ["traces", "profiles"]);
    }

    /// A failed trace flush is logged rather than returned, and still leaves
    /// the final profile upload to run.
    #[test]
    fn shutdown_sends_the_profile_after_a_failed_trace_flush() {
        let steps = RefCell::new(Vec::new());
        run_shutdown(
            || {
                steps.borrow_mut().push("traces");
                Err("collector is unreachable".to_owned())
            },
            Some(|| {
                steps.borrow_mut().push("profiles");
                Ok(())
            }),
        );
        assert_eq!(*steps.borrow(), ["traces", "profiles"]);
    }

    #[test]
    fn server_span_propagates_traceparent_and_starts_root_when_omitted() {
        use opentelemetry::global;
        use opentelemetry::trace::{TraceContextExt, TracerProvider};
        use opentelemetry_sdk::propagation::TraceContextPropagator;
        use opentelemetry_sdk::trace::SdkTracerProvider;
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        use tracing_subscriber::layer::SubscriberExt;

        global::set_text_map_propagator(TraceContextPropagator::new());
        let provider = SdkTracerProvider::builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        tracing::subscriber::with_default(subscriber, || {
            let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
            let span_id = "00f067aa0ba902b7";
            let traceparent = format!("00-{trace_id}-{span_id}-01");
            let linked = super::server_span(
                "POST",
                "/exi.v1.CatalogService/ListCatalog",
                std::iter::once(("Traceparent", traceparent.as_str())),
            );
            assert_eq!(
                linked
                    .context()
                    .span()
                    .span_context()
                    .trace_id()
                    .to_string(),
                trace_id
            );

            // Even inside an active client span, omitting `traceparent` opens a
            // separate valid root trace instead of inheriting the ambient span.
            let _ambient = linked.enter();
            let root = super::server_span(
                "POST",
                "/exi.v1.CatalogService/ListCatalog",
                std::iter::empty(),
            );
            let root_ctx = root.context();
            let root_span = root_ctx.span();
            let sc = root_span.span_context();
            assert!(
                sc.is_valid(),
                "omitted traceparent still starts a valid root trace"
            );
            assert_ne!(sc.trace_id().to_string(), trace_id);
        });
    }
}
