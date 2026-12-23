//! EXI's measurement-only `/metrics`.
//!
//! Each series is read from the part of EXI that owns it when Prometheus
//! scrapes. Each has a named reader: an operator's display of EXI's
//! measurements, an operator's dashboard of the process's CPU time and venue
//! REST response time, the freeze evidence report for venue inputs, or the
//! replay tier for its completion signal. The series are counts or gauges per
//! venue, venue input cell, consumer stream, client or Tokio worker; the
//! runtime's own task counts; the process's CPU time; and the duration
//! histogram of venue REST response time per venue, market and REST item: none
//! sums venues, streams or clients, none is labelled by feed, and none states
//! readiness, health or a verdict.

use crate::rest_authority::{RestAuthority, RestMeasurements, RestWindowReading};
use crate::{BudgetKey, HistoricalKlineService, MarketStreamHub, PublicFramePipeline};
use exi_contract::v1;
use exi_venues::venue_inputs::{enum_label, Outcome, ResponseTimes, REST_RESPONSE_BOUNDS_SECONDS};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Items and bytes one consumer stream sent, and its queue's depth and
/// high-water mark.
#[derive(Default)]
pub struct StreamCounters {
    items_sent: AtomicU64,
    bytes_sent: AtomicU64,
    queue_records: AtomicU64,
    queue_high_water_records: AtomicU64,
    queue_capacity_records: AtomicU64,
}

impl StreamCounters {
    pub(crate) fn sent(&self, bytes: usize) {
        self.items_sent.fetch_add(1, Ordering::Relaxed);
        self.bytes_sent
            .fetch_add(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// An item entered the queue, which now holds `depth_records`.
    pub(crate) fn queued(&self, depth_records: usize) {
        self.queue_depth(depth_records);
        self.queue_high_water_records.fetch_max(
            u64::try_from(depth_records).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// The queue's depth when an item entered it or the stream read it. The
    /// stream reads its queue only after it has counted the item it took
    /// last as sent. The release pairs with the scrape's acquire, so a scrape
    /// that reads a depth of 0 also reads every such count.
    pub(crate) fn queue_depth(&self, depth_records: usize) {
        self.queue_records.store(
            u64::try_from(depth_records).unwrap_or(u64::MAX),
            Ordering::Release,
        );
    }

    pub(crate) fn set_queue_capacity(&self, records: usize) {
        self.queue_capacity_records.store(
            u64::try_from(records).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

struct OpenStream {
    client: Arc<str>,
    kind: v1::ConsumerStreamKind,
    counters: Arc<StreamCounters>,
}

/// The consumer-side counts EXI keeps for `/metrics`.
#[derive(Default)]
pub struct Measurements {
    streams: Mutex<BTreeMap<u64, OpenStream>>,
    fell_behind: Mutex<BTreeMap<(Arc<str>, i32), u64>>,
    client_requests: Mutex<BTreeMap<Arc<str>, u64>>,
}

impl Measurements {
    pub(crate) fn open_stream(
        &self,
        stream_id: u64,
        client: &str,
        kind: v1::ConsumerStreamKind,
    ) -> Arc<StreamCounters> {
        let counters = Arc::new(StreamCounters::default());
        // The client's fell-behind counter exists from its first stream, so
        // Prometheus sees its first ending as an increase from 0.
        lock(&self.fell_behind)
            .entry((Arc::from(client), kind as i32))
            .or_insert(0);
        lock(&self.streams).insert(
            stream_id,
            OpenStream {
                client: Arc::from(client),
                kind,
                counters: Arc::clone(&counters),
            },
        );
        counters
    }

    /// A closed stream's series leave `/metrics`; Prometheus marks them stale.
    pub(crate) fn close_stream(&self, stream_id: u64) {
        lock(&self.streams).remove(&stream_id);
    }

    /// A consumer stream EXI ended because its consumer fell behind.
    pub(crate) fn stream_fell_behind(&self, client: &str, kind: v1::ConsumerStreamKind) {
        *lock(&self.fell_behind)
            .entry((Arc::from(client), kind as i32))
            .or_insert(0) += 1;
    }

    /// One gRPC call, a stream open included, by its client id.
    pub(crate) fn client_request(&self, client: &str) {
        let mut requests = lock(&self.client_requests);
        match requests.get_mut(client) {
            Some(count) => *count += 1,
            None => {
                requests.insert(Arc::from(client), 1);
            }
        }
    }

    /// The exposition text Prometheus scrapes.
    #[must_use]
    pub fn render(&self, sources: &MeasuredSources) -> String {
        let mut text = Exposition::default();
        if let Some(hub) = &sources.market_hub {
            render_venue_events(&mut text, hub);
        }
        if let Some(pipeline) = &sources.public_frames {
            render_venue_frames(&mut text, pipeline);
        }
        match sources.rest_authority.measurements() {
            Ok(rest) => render_rest(&mut text, &rest),
            Err(error) => tracing::warn!(%error, "EXI REST measurements could not be read"),
        }
        if let Some(historical) = &sources.historical {
            render_clocks(&mut text, &historical.exchange_time_snapshots());
        }
        let inputs = sources.rest_authority.venue_inputs();
        text.family(
            "exi_venue_inputs_total",
            "counter",
            "Venue inputs decoded, refused, failed or cancelled, by evidence cell.",
            inputs.snapshot().into_iter().flat_map(|(cell, counts)| {
                let (venue, market) = cell.venue_market();
                Outcome::ALL
                    .into_iter()
                    .zip(counts)
                    .map(move |(outcome, count)| {
                        (
                            vec![
                                ("venue", venue.clone()),
                                ("market", market.clone()),
                                ("surface", cell.surface.to_owned()),
                                ("item", cell.item.clone()),
                                ("outcome", outcome.label().to_owned()),
                            ],
                            count as f64,
                        )
                    })
            }),
        );
        text.histogram(
            "exi_venue_rest_response_seconds",
            "Time from sending a venue REST request to its response headers.",
            inputs.response_times().into_iter().map(|(cell, times)| {
                let (venue, market) = cell.venue_market();
                (
                    vec![("venue", venue), ("market", market), ("item", cell.item)],
                    times,
                )
            }),
        );
        self.render_consumers(&mut text);
        render_runtime(&mut text);
        render_process_cpu(&mut text);
        text.0
    }

    fn render_consumers(&self, text: &mut Exposition) {
        let streams = lock(&self.streams)
            .iter()
            .map(|(stream_id, stream)| {
                (
                    [
                        ("client", stream.client.to_string()),
                        (
                            "kind",
                            enum_label(stream.kind.as_str_name(), "CONSUMER_STREAM_KIND_"),
                        ),
                        ("stream", stream_id.to_string()),
                    ],
                    Arc::clone(&stream.counters),
                )
            })
            .collect::<Vec<_>>();
        let queued = streams
            .iter()
            .filter(|(_, counters)| counters.queue_capacity_records.load(Ordering::Relaxed) > 0)
            .collect::<Vec<_>>();
        // Read before the items sent: see StreamCounters::queue_depth.
        text.family(
            "exi_consumer_stream_queue_records",
            "gauge",
            "The records one market-data stream's queue held when an item last entered it or the stream last read it.",
            queued.iter().map(|(labels, counters)| {
                (
                    labels.to_vec(),
                    counters.queue_records.load(Ordering::Acquire) as f64,
                )
            }),
        );
        text.family(
            "exi_consumer_stream_items_sent_total",
            "counter",
            "Items EXI sent on one consumer stream.",
            streams.iter().map(|(labels, counters)| {
                (
                    labels.to_vec(),
                    counters.items_sent.load(Ordering::Relaxed) as f64,
                )
            }),
        );
        text.family(
            "exi_consumer_stream_bytes_sent_total",
            "counter",
            "Encoded bytes of the items EXI sent on one consumer stream.",
            streams.iter().map(|(labels, counters)| {
                (
                    labels.to_vec(),
                    counters.bytes_sent.load(Ordering::Relaxed) as f64,
                )
            }),
        );
        text.family(
            "exi_consumer_stream_queue_high_water_records",
            "gauge",
            "The most records one market-data stream's queue held since it opened.",
            queued.iter().map(|(labels, counters)| {
                (
                    labels.to_vec(),
                    counters.queue_high_water_records.load(Ordering::Relaxed) as f64,
                )
            }),
        );
        text.family(
            "exi_consumer_stream_queue_capacity_records",
            "gauge",
            "The records one market-data stream's queue may hold.",
            queued.iter().map(|(labels, counters)| {
                (
                    labels.to_vec(),
                    counters.queue_capacity_records.load(Ordering::Relaxed) as f64,
                )
            }),
        );
        let fell_behind = lock(&self.fell_behind).clone();
        text.family(
            "exi_consumer_streams_fell_behind_total",
            "counter",
            "Consumer streams EXI ended because the consumer fell behind.",
            fell_behind.iter().filter_map(|((client, kind), count)| {
                let kind = v1::ConsumerStreamKind::try_from(*kind).ok()?;
                Some((
                    vec![
                        ("client", client.to_string()),
                        (
                            "kind",
                            enum_label(kind.as_str_name(), "CONSUMER_STREAM_KIND_"),
                        ),
                    ],
                    *count as f64,
                ))
            }),
        );
        let requests = lock(&self.client_requests).clone();
        text.family(
            "exi_client_requests_total",
            "counter",
            "gRPC calls EXI received, stream opens included, by client id.",
            requests
                .iter()
                .map(|(client, count)| (vec![("client", client.to_string())], *count as f64)),
        );
    }
}

/// The parts of EXI a scrape reads besides the consumer counts.
pub struct MeasuredSources {
    pub market_hub: Option<Arc<MarketStreamHub>>,
    pub public_frames: Option<Arc<PublicFramePipeline>>,
    pub rest_authority: RestAuthority,
    pub historical: Option<Arc<HistoricalKlineService>>,
}

fn render_venue_frames(text: &mut Exposition, pipeline: &PublicFramePipeline) {
    text.family(
        "exi_venue_frames_applied_total",
        "counter",
        "Public venue frames EXI's acquisition lane has finished with, data and control alike.",
        pipeline
            .frames_applied()
            .filter_map(|(venue, market, count)| {
                Some((
                    vec![
                        ("venue", venue_label(venue as i32)?),
                        ("market", enum_label(market.as_str_name(), "MARKET_TYPE_")),
                    ],
                    count as f64,
                ))
            }),
    );
    text.family(
        "exi_venue_frames_refused_total",
        "counter",
        "Public venue frames EXI's decoder refused, by bounded reason.",
        pipeline
            .frame_refusals()
            .filter(|(_, _, _, count)| *count > 0)
            .filter_map(|(venue, market, reason, count)| {
                Some((
                    vec![
                        ("venue", venue_label(venue as i32)?),
                        ("market", enum_label(market.as_str_name(), "MARKET_TYPE_")),
                        ("reason", reason.label().to_owned()),
                    ],
                    count as f64,
                ))
            }),
    );
}

fn render_venue_events(text: &mut Exposition, hub: &MarketStreamHub) {
    let events = match hub.venue_events_published() {
        Ok(events) => events,
        Err(error) => {
            tracing::warn!(%error, "EXI market-event counts could not be read");
            return;
        }
    };
    text.family(
        "exi_venue_events_published_total",
        "counter",
        "Market events EXI published to its consumers, per venue.",
        events.into_iter().filter_map(|(venue, count)| {
            Some((vec![("venue", venue_label(venue)?)], count as f64))
        }),
    );
}

fn render_rest(text: &mut Exposition, rest: &RestMeasurements) {
    text.family(
        "exi_venue_rest_requests_total",
        "counter",
        "REST requests EXI admitted to a venue.",
        rest.venues.iter().filter_map(|(venue, requests, _)| {
            Some((
                vec![("venue", venue_label(*venue as i32)?)],
                *requests as f64,
            ))
        }),
    );
    text.family(
        "exi_venue_rest_weight_total",
        "counter",
        "The venue-published weight of the REST requests EXI admitted.",
        rest.venues.iter().filter_map(|(venue, _, weight)| {
            Some((vec![("venue", venue_label(*venue as i32)?)], *weight as f64))
        }),
    );
    let windows = rest
        .windows
        .iter()
        .filter_map(|window| Some((budget_labels(&window.key)?, window)))
        .collect::<Vec<_>>();
    let gauges: [WindowGauge; 5] = [
        (
            "exi_rest_window_capacity_weight",
            "The weight EXI lets one REST budget window spend.",
            |window| f64::from(window.capacity),
        ),
        (
            "exi_rest_window_used_weight",
            "The weight EXI counted against one REST budget window so far.",
            |window| f64::from(window.used),
        ),
        (
            "exi_rest_window_reserved_weight",
            "The part of one REST budget window EXI reserves for its safety classes.",
            |window| f64::from(window.reserved),
        ),
        (
            "exi_rest_window_length_seconds",
            "The length of one REST budget window.",
            |window| window.window.as_secs_f64(),
        ),
        (
            "exi_rest_window_resets_in_seconds",
            "Time until EXI refills one REST budget window.",
            |window| window.resets_in.as_secs_f64(),
        ),
    ];
    for (name, help, value) in gauges {
        text.family(
            name,
            "gauge",
            help,
            windows
                .iter()
                .map(|(labels, window)| (labels.clone(), value(window))),
        );
    }
    let pools = rest
        .decaying
        .iter()
        .filter_map(|pool| {
            Some((
                vec![
                    ("venue", venue_label(pool.venue as i32)?),
                    (
                        "market",
                        enum_label(pool.market_type.as_str_name(), "MARKET_TYPE_"),
                    ),
                    (
                        "kind",
                        enum_label(pool.kind.as_str_name(), "RATE_LIMIT_WINDOW_KIND_"),
                    ),
                ],
                pool,
            ))
        })
        .filter(|(_, pool)| pool.units_per_point > 0)
        .collect::<Vec<_>>();
    text.family(
        "exi_rest_pool_used_points",
        "gauge",
        "The points EXI counted in one decaying REST pool, after decay.",
        pools.iter().map(|(labels, pool)| {
            (
                labels.clone(),
                pool.used_units as f64 / pool.units_per_point as f64,
            )
        }),
    );
    text.family(
        "exi_rest_pool_capacity_points",
        "gauge",
        "The points one decaying REST pool holds.",
        pools.iter().map(|(labels, pool)| {
            (
                labels.clone(),
                pool.capacity_units as f64 / pool.units_per_point as f64,
            )
        }),
    );
    text.family(
        "exi_rest_pool_decay_points_per_second",
        "gauge",
        "The points one decaying REST pool sheds per second.",
        pools.iter().map(|(labels, pool)| {
            (
                labels.clone(),
                pool.decay_units_per_ms as f64 * 1000.0 / pool.units_per_point as f64,
            )
        }),
    );
}

/// A budget-window gauge: its name, help text and value.
type WindowGauge = (&'static str, &'static str, fn(&RestWindowReading) -> f64);

fn render_clocks(text: &mut Exposition, snapshots: &[v1::ExchangeTimeSnapshot]) {
    let readings = snapshots
        .iter()
        .filter_map(|snapshot| {
            let scope = snapshot.scope.as_ref()?;
            let market = v1::MarketType::try_from(scope.market_type).ok()?;
            Some((
                vec![
                    ("venue", venue_label(scope.venue)?),
                    ("market", enum_label(market.as_str_name(), "MARKET_TYPE_")),
                ],
                snapshot,
            ))
        })
        .collect::<Vec<_>>();
    text.family(
        "exi_venue_clock_offset_seconds",
        "gauge",
        "The venue clock minus EXI's, at the last GetExchangeTime answer.",
        readings.iter().filter_map(|(labels, snapshot)| {
            let offset = snapshot.clock_offset.as_ref()?;
            Some((
                labels.clone(),
                duration_seconds(offset.duration_value, offset.unit)?,
            ))
        }),
    );
    text.family(
        "exi_venue_clock_round_trip_seconds",
        "gauge",
        "The round trip of the last GetExchangeTime read.",
        readings.iter().filter_map(|(labels, snapshot)| {
            let round_trip = snapshot.round_trip_time.as_ref()?;
            Some((
                labels.clone(),
                duration_seconds(
                    i64::try_from(round_trip.duration_value).ok()?,
                    round_trip.unit,
                )?,
            ))
        }),
    );
    text.family(
        "exi_venue_clock_observed_timestamp_seconds",
        "gauge",
        "When EXI received the last GetExchangeTime answer.",
        readings.iter().filter_map(|(labels, snapshot)| {
            let received = snapshot.receive_timestamp.as_ref()?;
            Some((
                labels.clone(),
                duration_seconds(received.epoch_value, received.unit)?,
            ))
        }),
    );
}

fn render_runtime(text: &mut Exposition) {
    let metrics = tokio::runtime::Handle::current().metrics();
    let workers = metrics.num_workers();
    text.family(
        "exi_runtime_workers",
        "gauge",
        "Worker threads of EXI's Tokio runtime.",
        std::iter::once((Vec::new(), workers as f64)),
    );
    text.family(
        "exi_runtime_worker_busy_seconds_total",
        "counter",
        "Time one Tokio worker spent running tasks.",
        (0..workers).map(|worker| {
            (
                vec![("worker", worker.to_string())],
                metrics.worker_total_busy_duration(worker).as_secs_f64(),
            )
        }),
    );
    text.family(
        "exi_runtime_alive_tasks",
        "gauge",
        "Tasks alive in EXI's Tokio runtime.",
        std::iter::once((Vec::new(), metrics.num_alive_tasks() as f64)),
    );
    text.family(
        "exi_runtime_global_queue_depth",
        "gauge",
        "Tasks waiting in the runtime's shared queue.",
        std::iter::once((Vec::new(), metrics.global_queue_depth() as f64)),
    );
}

/// The user and system CPU time of every thread of the process, under the
/// name Prometheus clients give it.
fn render_process_cpu(text: &mut Exposition) {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: `usage` is a writable `rusage`, which getrusage fills.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        let error = std::io::Error::last_os_error();
        tracing::warn!(%error, "EXI process CPU time could not be read");
        return;
    }
    // SAFETY: a zeroed `rusage` is valid, and getrusage succeeded.
    let usage = unsafe { usage.assume_init() };
    let seconds = |time: libc::timeval| time.tv_sec as f64 + time.tv_usec as f64 / 1e6;
    text.family(
        "process_cpu_seconds_total",
        "counter",
        "Total user and system CPU time spent in seconds.",
        std::iter::once((
            Vec::new(),
            seconds(usage.ru_utime) + seconds(usage.ru_stime),
        )),
    );
}

fn budget_labels(key: &BudgetKey) -> Option<Vec<(&'static str, String)>> {
    let (venue, scope, subject) = match key {
        BudgetKey::Venue(venue) => (*venue, "venue", String::new()),
        BudgetKey::Ip { venue, .. } => (*venue, "ip", String::new()),
        BudgetKey::Uid { venue, venue_uid } => (*venue, "uid", venue_uid.clone()),
        BudgetKey::Account { venue, account_uid } => (*venue, "account", account_uid.clone()),
        BudgetKey::Endpoint {
            venue,
            endpoint_bucket,
        } => (*venue, "endpoint", endpoint_bucket.clone()),
    };
    Some(vec![
        ("venue", venue_label(venue as i32)?),
        ("scope", scope.to_owned()),
        ("subject", subject),
    ])
}

fn venue_label(venue: i32) -> Option<String> {
    v1::ExiVenue::try_from(venue)
        .ok()
        .filter(|venue| *venue != v1::ExiVenue::Unspecified)
        .map(|venue| enum_label(venue.as_str_name(), "EXI_VENUE_"))
}

fn duration_seconds(value: i64, unit: i32) -> Option<f64> {
    let per_second = match v1::TimeUnit::try_from(unit).ok()? {
        v1::TimeUnit::Seconds => 1.0,
        v1::TimeUnit::Milliseconds => 1e3,
        v1::TimeUnit::Microseconds => 1e6,
        v1::TimeUnit::Nanoseconds => 1e9,
        v1::TimeUnit::Unspecified => return None,
    };
    Some(value as f64 / per_second)
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    // A poisoned lock only means a writer panicked mid-increment; the counts
    // it guards are still counts.
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Prometheus text exposition, version 0.0.4.
#[derive(Default)]
struct Exposition(String);

impl Exposition {
    fn family<I>(&mut self, name: &str, kind: &str, help: &str, samples: I)
    where
        I: IntoIterator<Item = (Vec<(&'static str, String)>, f64)>,
    {
        let _ = writeln!(self.0, "# HELP {name} {help}");
        let _ = writeln!(self.0, "# TYPE {name} {kind}");
        for (labels, value) in samples {
            self.sample(name, &labels, value);
        }
    }

    /// A histogram over [`REST_RESPONSE_BOUNDS_SECONDS`].
    fn histogram<I>(&mut self, name: &str, help: &str, samples: I)
    where
        I: IntoIterator<Item = (Vec<(&'static str, String)>, ResponseTimes)>,
    {
        let _ = writeln!(self.0, "# HELP {name} {help}");
        let _ = writeln!(self.0, "# TYPE {name} histogram");
        let bucket = format!("{name}_bucket");
        for (mut labels, times) in samples {
            let mut cumulative = 0;
            for (bound, count) in REST_RESPONSE_BOUNDS_SECONDS.iter().zip(times.buckets) {
                cumulative += count;
                labels.push(("le", bound.to_string()));
                self.sample(&bucket, &labels, cumulative as f64);
                labels.pop();
            }
            labels.push(("le", "+Inf".to_owned()));
            self.sample(&bucket, &labels, times.count as f64);
            labels.pop();
            self.sample(&format!("{name}_sum"), &labels, times.sum.as_secs_f64());
            self.sample(&format!("{name}_count"), &labels, times.count as f64);
        }
    }

    fn sample(&mut self, name: &str, labels: &[(&'static str, String)], value: f64) {
        self.0.push_str(name);
        if !labels.is_empty() {
            self.0.push('{');
            for (index, (label, value)) in labels.iter().enumerate() {
                if index > 0 {
                    self.0.push(',');
                }
                let _ = write!(self.0, "{label}=\"{}\"", escape_label(value));
            }
            self.0.push('}');
        }
        let _ = writeln!(self.0, " {value}");
    }
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
