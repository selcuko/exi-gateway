//! Manual public capture through EXI's catalog, admission and session seams.

use exi_capture::capture_format::{
    encode_message, file_digest, CaptureManifest, CatalogResponse, Completion, FeedRequest,
    FrameRecord, SessionOutcome, SessionRecord, SessionRequest, CURRENT_CAPTURE_SCHEMA,
};
use exi_contract::{public_matrix, v1};
use exi_gateway::catalog::{CatalogObservation, CatalogObserver};
use exi_gateway::{
    capture_rest_share_from_settings, CatalogDiscovery, CatalogRegistry, ExiConfig, RestAuthority,
    RestShare, SafetyReservations,
};
use exi_venues::clock::receive_timestamp_now;
use exi_venues::venue::public_seam::PhysicalTopic;
use exi_venues::venue::public_session::PublicSessionEvent;
use exi_venues::venue_registry;
use futures_util::{stream::FuturesUnordered, stream::SelectAll, StreamExt};
use serde::Serialize;
use std::collections::BTreeMap;
use std::error::Error;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Seek, SeekFrom, Write};
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

type Fallible<T> = Result<T, Box<dyn Error>>;

const DEFAULT_MAX_BYTES: u64 = 64 * 1024 * 1024;
const CATALOG_TIMEOUT: Duration = Duration::from_secs(120);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

struct Arguments {
    venue: v1::ExiVenue,
    market: v1::MarketType,
    instrument: String,
    seconds: u64,
    max_bytes: u64,
    output: PathBuf,
    revision: String,
    egress_ip: IpAddr,
}

impl Arguments {
    fn read() -> Fallible<Self> {
        let mut fields = BTreeMap::new();
        let mut args = std::env::args().skip(1);
        while let Some(key) = args.next() {
            let value = args.next().ok_or("each capture option requires a value")?;
            if fields.insert(key, value).is_some() {
                return Err("duplicate capture option".into());
            }
        }
        let max_bytes = fields
            .remove("--max-bytes")
            .map(|value| value.parse())
            .transpose()?
            .unwrap_or(DEFAULT_MAX_BYTES);
        let mut take = |name: &str| fields.remove(name).ok_or_else(|| format!("missing {name}"));
        let venue = exi_contract::parse_venue_name(&take("--venue")?).ok_or("unknown venue")?;
        let market = exi_contract::parse_market_name(&take("--market")?).ok_or("unknown market")?;
        let instrument = take("--instrument")?;
        let seconds = take("--seconds")?.parse()?;
        let output = take("--output")?.into();
        let revision = take("--revision")?;
        let egress_ip: IpAddr = take("--egress-ip")?.parse()?;
        if !fields.is_empty()
            || seconds == 0
            || max_bytes < 4
            || egress_ip.is_unspecified()
            || instrument.is_empty()
            || !matches!(revision.len(), 40 | 64)
            || !revision.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err("invalid capture identity or bounds".into());
        }
        Ok(Self {
            venue,
            market,
            instrument,
            seconds,
            max_bytes,
            output,
            revision,
            egress_ip,
        })
    }
}

struct FileBudget {
    used: u64,
    limit: u64,
}

impl FileBudget {
    fn reserve(&mut self, bytes: usize) -> io::Result<()> {
        let used = self
            .used
            .checked_add(u64::try_from(bytes).map_err(io::Error::other)?)
            .filter(|used| *used <= self.limit)
            .ok_or_else(|| io::Error::other("capture reached its hashed-file byte bound"))?;
        self.used = used;
        Ok(())
    }
}

struct CatalogSink {
    directory: PathBuf,
    budget: Arc<Mutex<FileBudget>>,
    records: Mutex<Vec<CatalogResponse>>,
}

impl CatalogObserver for CatalogSink {
    fn max_response_bytes(&self) -> io::Result<usize> {
        let budget = self
            .budget
            .lock()
            .map_err(|_| io::Error::other("capture budget lock poisoned"))?;
        usize::try_from(budget.limit - budget.used).map_err(io::Error::other)
    }

    fn observe(&self, response: CatalogObservation<'_>) -> io::Result<()> {
        self.budget
            .lock()
            .map_err(|_| io::Error::other("capture budget lock poisoned"))?
            .reserve(response.body.len())?;
        let mut records = self
            .records
            .lock()
            .map_err(|_| io::Error::other("catalog evidence lock poisoned"))?;
        let index = u32::try_from(records.len()).map_err(io::Error::other)?;
        let relative = format!("catalogs/{index:03}.body");
        let mut file = new_file(self.directory.join(&relative))?;
        file.write_all(response.body)?;
        records.push(CatalogResponse {
            index,
            file: relative,
            requested_url: response.requested_url.to_string(),
            effective_url: response.effective_url.to_string(),
            status: response.status,
            observed_at: encode_message(response.observed_at),
        });
        file.sync_all()
    }
}

fn new_file(path: PathBuf) -> io::Result<File> {
    OpenOptions::new().write(true).create_new(true).open(path)
}

fn timestamp_ms() -> Fallible<i64> {
    let timestamp = receive_timestamp_now()?;
    match timestamp.unit() {
        v1::TimeUnit::Nanoseconds => Ok(timestamp.epoch_value / 1_000_000),
        v1::TimeUnit::Microseconds => Ok(timestamp.epoch_value / 1_000),
        v1::TimeUnit::Milliseconds => Ok(timestamp.epoch_value),
        _ => Err("capture clock has an unsupported unit".into()),
    }
}

fn json_line(value: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(value)?;
    bytes.push(b'\n');
    Ok(bytes)
}

struct Capture {
    directory: PathBuf,
    manifest: CaptureManifest,
    catalogs: Arc<CatalogSink>,
    budget: Arc<Mutex<FileBudget>>,
    frames: BufWriter<File>,
    frame_records: BufWriter<File>,
    session_records: BufWriter<File>,
    session_counts: BTreeMap<u64, u64>,
}

impl Capture {
    fn create(args: &Arguments) -> Fallible<Self> {
        if let Some(parent) = args.output.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::create_dir(&args.output)?;
        std::fs::create_dir(args.output.join("catalogs"))?;
        let manifest = CaptureManifest {
            capture_schema: CURRENT_CAPTURE_SCHEMA.to_owned(),
            venue: exi_contract::venue_label(args.venue).to_owned(),
            market: exi_contract::market_label(args.market).to_owned(),
            source_revision: args.revision.clone(),
            requested_instrument: args.instrument.clone(),
            requested_duration_seconds: args.seconds,
            completion: Completion::Failed,
            stop_detail: "capture has not finalized".to_owned(),
            start_ms: None,
            end_ms: timestamp_ms()?,
            elapsed_ns: None,
            frame_count: 0,
            symbols: Vec::new(),
            per_stream: BTreeMap::new(),
            files: BTreeMap::new(),
            catalogs: Vec::new(),
            feeds: Vec::new(),
            sessions: Vec::new(),
        };
        new_file(args.output.join("manifest.toml"))?
            .write_all(toml::to_string_pretty(&manifest)?.as_bytes())?;
        let mut frames = BufWriter::new(new_file(args.output.join("frames.bin"))?);
        frames.write_all(&0_u32.to_le_bytes())?;
        let budget = Arc::new(Mutex::new(FileBudget {
            used: 4,
            limit: args.max_bytes,
        }));
        Ok(Self {
            directory: args.output.clone(),
            manifest,
            catalogs: Arc::new(CatalogSink {
                directory: args.output.clone(),
                budget: budget.clone(),
                records: Mutex::new(Vec::new()),
            }),
            budget,
            frames,
            frame_records: BufWriter::new(new_file(args.output.join("frames.jsonl"))?),
            session_records: BufWriter::new(new_file(args.output.join("sessions.jsonl"))?),
            session_counts: BTreeMap::new(),
        })
    }

    fn session_outcome(&mut self, id: u64, route: &str, outcome: SessionOutcome) -> Fallible<()> {
        let line = json_line(&SessionRecord {
            session_id: id,
            route: route.to_owned(),
            observed_at: encode_message(&receive_timestamp_now()?),
            outcome,
        })?;
        self.budget
            .lock()
            .map_err(|_| io::Error::other("capture budget lock poisoned"))?
            .reserve(line.len())?;
        self.session_records.write_all(&line)?;
        Ok(())
    }

    fn event(&mut self, id: u64, route: &str, event: PublicSessionEvent) -> Fallible<()> {
        let outcome = match event {
            PublicSessionEvent::Frame {
                connection_epoch,
                receive_timestamp,
                payload,
            } => return self.frame(id, route, connection_epoch, receive_timestamp, &payload),
            PublicSessionEvent::Connected {
                connection_epoch,
                reconnected,
            } => SessionOutcome::Connected {
                connection_epoch,
                reconnected,
            },
            PublicSessionEvent::SubscriptionRefused {
                connection_epoch,
                topics,
                detail,
            } => SessionOutcome::SubscriptionFailure {
                connection_epoch,
                topics,
                detail: Some(detail),
            },
            PublicSessionEvent::SubscriptionTimedOut {
                connection_epoch,
                topics,
                detail,
            } => SessionOutcome::SubscriptionFailure {
                connection_epoch,
                topics,
                detail: Some(detail),
            },
            PublicSessionEvent::SubscriptionAcknowledged { .. }
            | PublicSessionEvent::SubscriptionAttributionUnavailable { .. }
            | PublicSessionEvent::ControlHandled { .. } => return Ok(()),
            PublicSessionEvent::Ready { connection_epoch } => {
                SessionOutcome::SubscriptionHealthy { connection_epoch }
            }
            PublicSessionEvent::PingSent { connection_epoch } => {
                SessionOutcome::PingSent { connection_epoch }
            }
            PublicSessionEvent::PongReceived { connection_epoch } => {
                SessionOutcome::PongReceived { connection_epoch }
            }
            PublicSessionEvent::RateLimitedClose {
                connection_epoch,
                code,
            } => SessionOutcome::RateLimitedClose {
                connection_epoch,
                code: Some(code),
            },
            PublicSessionEvent::ConnectionEnded {
                connection_epoch,
                detail,
            } => SessionOutcome::ConnectionEnded {
                connection_epoch: Some(connection_epoch),
                detail: Some(detail),
            },
        };
        self.session_outcome(id, route, outcome)
    }

    fn frame(
        &mut self,
        id: u64,
        route: &str,
        connection_epoch: u64,
        receive_timestamp: v1::Timestamp,
        payload: &[u8],
    ) -> Fallible<()> {
        let count = self
            .manifest
            .frame_count
            .checked_add(1)
            .ok_or("frame count exhausted")?;
        let length = u32::try_from(payload.len())?;
        let session_index = self.session_counts.entry(id).or_default();
        let next_session_index = session_index
            .checked_add(1)
            .ok_or("session count exhausted")?;
        let record = json_line(&FrameRecord {
            index: self.manifest.frame_count,
            session_id: id,
            session_frame_index: *session_index,
            route: route.to_owned(),
            connection_epoch,
            receive_timestamp: Some(encode_message(&receive_timestamp)),
            receive_failure: None,
        })?;
        let bytes = payload
            .len()
            .checked_add(4)
            .and_then(|size| size.checked_add(record.len()))
            .ok_or("capture byte count overflow")?;
        self.budget
            .lock()
            .map_err(|_| io::Error::other("capture budget lock poisoned"))?
            .reserve(bytes)?;
        self.frames.write_all(&length.to_le_bytes())?;
        self.frames.write_all(payload)?;
        self.frame_records.write_all(&record)?;
        *session_index = next_session_index;
        self.manifest.frame_count = count;
        Ok(())
    }

    fn finalize(mut self, completion: Completion, detail: String) -> Fallible<()> {
        self.frames.flush()?;
        self.frames.get_mut().seek(SeekFrom::Start(0))?;
        self.frames
            .get_mut()
            .write_all(&self.manifest.frame_count.to_le_bytes())?;
        self.frames.get_ref().sync_all()?;
        self.frame_records.flush()?;
        self.frame_records.get_ref().sync_all()?;
        self.session_records.flush()?;
        self.session_records.get_ref().sync_all()?;
        self.manifest.catalogs = std::mem::take(
            &mut *self
                .catalogs
                .records
                .lock()
                .map_err(|_| "catalog lock poisoned")?,
        );
        for file in ["frames.bin", "frames.jsonl", "sessions.jsonl"]
            .into_iter()
            .chain(
                self.manifest
                    .catalogs
                    .iter()
                    .map(|record| record.file.as_str()),
            )
        {
            self.manifest
                .files
                .insert(file.to_owned(), file_digest(&self.directory.join(file))?);
        }
        self.manifest.completion = completion;
        self.manifest.stop_detail = detail;
        self.manifest.end_ms = timestamp_ms()?;
        let text = toml::to_string_pretty(&self.manifest)?;
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(self.directory.join("manifest.toml"))?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        println!(
            "{}: {} frames; {:?}; {}",
            self.directory.display(),
            self.manifest.frame_count,
            self.manifest.completion,
            self.manifest.stop_detail
        );
        Ok(())
    }
}

fn parameters(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    family: v1::EventFamily,
    instrument: &v1::InstrumentIdentity,
) -> Fallible<v1::FeedParameters> {
    match family {
        v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot => {
            if exi_contract::public_native_full_depth(venue, market, family) {
                return Ok(v1::FeedParameters {
                    depth_extent: Some(v1::DepthExtent::NativeFull as i32),
                    ..Default::default()
                });
            }
            for levels in exi_contract::public_depth_level_variants(venue, market, family) {
                let parameters = v1::FeedParameters {
                    depth_levels: Some(*levels),
                    ..Default::default()
                };
                let feed = v1::FeedKey {
                    instrument: Some(instrument.clone()),
                    family: family as i32,
                    parameters: Some(parameters.clone()),
                };
                if exi_contract::validate_public_feed_parameters(&feed).is_ok() {
                    return Ok(parameters);
                }
            }
            Err("declared depth has no admitted parameter variant".into())
        }
        v1::EventFamily::Kline => {
            let intervals = exi_contract::public_kline_interval_variants(venue, market);
            let interval = intervals
                .iter()
                .find(|interval| **interval == "1m")
                .or_else(|| intervals.first())
                .ok_or("declared Kline has no interval")?;
            Ok(v1::FeedParameters {
                interval: Some((*interval).to_owned()),
                ..Default::default()
            })
        }
        _ => Ok(v1::FeedParameters::default()),
    }
}

async fn observe(
    args: &Arguments,
    share: RestShare,
    capture: &mut Capture,
) -> Fallible<Completion> {
    let mut config = ExiConfig::public()?;
    config.bind_local_defaults()?;
    config.venues.retain(|config| config.venue == args.venue);
    let venue_config = config
        .venues
        .first()
        .ok_or("venue has no public configuration")?;
    let venue = venue_registry::venue(args.venue).ok_or("venue has no adapter")?;
    let registry = Arc::new(CatalogRegistry::new(&config)?);
    let authority = RestAuthority::with_share(
        &config.venues,
        args.egress_ip,
        &[],
        share,
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )?;
    let discovery = CatalogDiscovery::new(&config, registry, authority.clone())?
        .with_observer(capture.catalogs.clone());
    let scope = v1::CatalogScope {
        venue: args.venue as i32,
        market_type: args.market as i32,
    };
    let catalog = tokio::time::timeout(CATALOG_TIMEOUT, discovery.refresh(&scope)).await??;
    let mut matching = catalog.instruments.iter().filter(|record| {
        record
            .provenance
            .as_ref()
            .is_some_and(|source| source.native_symbol == args.instrument)
    });
    let record = matching
        .next()
        .ok_or("requested native instrument is not admitted by the captured catalog")?;
    if matching.next().is_some() {
        return Err("native instrument has ambiguous catalog identity".into());
    }
    let instrument = record
        .instrument
        .as_ref()
        .ok_or("catalog record has no identity")?;
    capture
        .manifest
        .symbols
        .push(instrument.venue_symbol.clone());
    let mut shards: Vec<Vec<PhysicalTopic>> = Vec::new();
    for support in public_matrix::supported_families(args.venue, args.market)
        .iter()
        .filter(|support| support.websocket)
    {
        let feed = v1::FeedKey {
            instrument: Some(instrument.clone()),
            family: support.family as i32,
            parameters: Some(parameters(
                args.venue,
                args.market,
                support.family,
                instrument,
            )?),
        };
        let mut request = FeedRequest {
            feed_key: encode_message(&feed),
            family: support.family.as_str_name().to_owned(),
            session_id: None,
            topic: None,
            mapping_failure: None,
        };
        let topic = exi_contract::validate_public_feed_parameters(&feed)
            .map_err(|error| error.to_string())
            .and_then(|admission| {
                venue
                    .topic(&admission, &feed)
                    .map_err(|error| error.to_string())
            });
        match topic {
            Err(error) => request.mapping_failure = Some(error),
            Ok(topic) => {
                let existing = shards.iter().position(|shard| shard.contains(&topic));
                let index = existing
                    .or_else(|| {
                        shards.iter().position(|shard| {
                            shard[0].route() == topic.route()
                                && venue
                                    .declaration()
                                    .public_session_limit
                                    .admits(shard, &topic)
                        })
                    })
                    .unwrap_or_else(|| {
                        shards.push(Vec::new());
                        shards.len() - 1
                    });
                request.session_id = Some(u64::try_from(index)? + 1);
                request.topic = Some(topic.subscription_id());
                if existing.is_none() {
                    shards[index].push(topic);
                }
            }
        }
        capture.manifest.feeds.push(request);
    }
    if shards.is_empty() {
        return Err("no declared public WS feed could be mapped".into());
    }
    capture.manifest.start_ms = Some(timestamp_ms()?);
    let began = Instant::now();
    let deadline = began
        .checked_add(Duration::from_secs(args.seconds))
        .ok_or("deadline overflow")?;
    let mut runs = FuturesUnordered::new();
    let mut streams = SelectAll::new();
    let mut commands = Vec::new();
    let mut active = BTreeMap::new();
    for (index, topics) in shards.into_iter().enumerate() {
        let id = u64::try_from(index)? + 1;
        let route = topics[0].route();
        capture.manifest.sessions.push(SessionRequest {
            session_id: id,
            route: route.label.to_owned(),
            topics: topics.iter().map(PhysicalTopic::subscription_id).collect(),
        });
        let session = venue.session(venue_config, authority.clone(), id, route, topics, 1)?;
        commands.push(session.commands);
        active.insert(id, route.label);
        runs.push(async move { (id, route.label, session.run.await) });
        streams.push(
            session
                .events
                .map(move |event| (id, route.label, event))
                .boxed(),
        );
    }
    let mut completion = Completion::Completed;
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    let mut outcomes = Vec::new();
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => break,
            result = &mut interrupt => { result?; completion = Completion::Interrupted; break; }
            result = runs.next(), if !runs.is_empty() => {
                if let Some((id, route, result)) = result {
                    active.remove(&id);
                    let failure = result.err().map(|error| error.to_string());
                    if failure.is_some() { completion = Completion::Failed; }
                    outcomes.push((id, route, failure));
                    if runs.is_empty() { completion = Completion::Failed; break; }
                }
            }
            event = streams.next() => {
                match event {
                    Some((id, route, event)) => capture.event(id, route, event)?,
                    None => { completion = Completion::Failed; break; }
                }
            }
        }
    }
    runs.clear();
    commands.clear();
    tokio::time::timeout(DRAIN_TIMEOUT, async {
        while let Some((id, route, event)) = streams.next().await {
            capture.event(id, route, event)?;
        }
        Ok::<(), Box<dyn Error>>(())
    })
    .await??;
    capture.manifest.elapsed_ns = Some(began.elapsed().as_nanos().to_string());
    for (id, route, failure) in outcomes {
        capture.session_outcome(id, route, SessionOutcome::RunEnded { failure })?;
    }
    for (id, route) in active {
        capture.session_outcome(id, route, SessionOutcome::RunEnded { failure: None })?;
    }
    Ok(completion)
}

#[tokio::main]
async fn main() -> Fallible<()> {
    let args = Arguments::read()?;
    // The capture spends the share EXI's own divisor settings give it, and
    // refuses to start without the divisor: the absent default is the whole
    // per-IP limit.
    let share =
        capture_rest_share_from_settings(std::env::var_os).map_err(|error| error.to_string())?;
    let mut capture = Capture::create(&args)?;
    let result = observe(&args, share, &mut capture).await;
    let (completion, detail) = match &result {
        Ok(completion) => (
            match completion {
                Completion::Completed => Completion::Completed,
                Completion::Interrupted => Completion::Interrupted,
                Completion::Failed => Completion::Failed,
            },
            format!("{completion:?}; session futures stopped and published queues drained"),
        ),
        Err(error) => (Completion::Failed, error.to_string()),
    };
    let complete = completion == Completion::Completed;
    capture.finalize(completion, format!(
        "{detail}; hashed-file bound={} bytes excluding manifest; catalog bound=120s; drain bound=5s; declared egress IP={}; only published market frames retained; target attempts, raw WS controls/errors and native topic counts unavailable; REST-only families require separate evidence",
        args.max_bytes,
        args.egress_ip,
    ))?;
    result?;
    if !complete {
        return Err("capture was not completed; partial evidence retained".into());
    }
    Ok(())
}
