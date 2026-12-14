//! The unmodified EXI against retained public bytes, through its existing
//! controlled-origin rail. Transport replies are scaffolding, never an oracle.

use crate::decimal::Decimal;
use crate::evidence::{self, Corpus, CorpusKind};
use crate::facts;
use crate::loopback::{controlled_origin, plan, reject, serve, Plan, SubscriptionReply};
use crate::replay::{capture_input_unavailable, read_view, FrameTokens, FrameView};
use exi_contract::{v1, ValidateContract};
use futures_util::StreamExt;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fmt::Write;
use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

// Bounds each run end and each subscription-trial stage end.
pub(crate) const JUDGE_DEADLINE: Duration = Duration::from_secs(45);
// Each demanded feed reaching its second connected epoch renews this bound
// once. It also bounds the wait for a subscription trial's first request.
const STALL_DEADLINE: Duration = Duration::from_secs(180);
// How often the suite reads EXI's measurements while it waits for completion.
const COMPLETION_POLL: Duration = Duration::from_millis(20);
const REPLAY_CONCURRENCY: usize = 2;
// How long a launched EXI has to log its bound addresses. EXI binds both
// listeners early in its boot; the bound is for a loaded host's process start.
const LISTEN_DEADLINE: Duration = Duration::from_secs(60);

/// How many captures replay at once. `EXI_REPLAY_CONCURRENCY` selects it; an
/// invalid or zero value refuses the run instead of changing what is judged.
fn replay_concurrency() -> Result<usize, Box<dyn Error>> {
    let Some(value) = std::env::var_os("EXI_REPLAY_CONCURRENCY") else {
        return Ok(REPLAY_CONCURRENCY);
    };
    let count = value
        .to_str()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|count| *count > 0)
        .ok_or("EXI_REPLAY_CONCURRENCY must be a positive count")?;
    Ok(count)
}

pub(crate) struct Supervised {
    child: Option<Child>,
    trial: String,
    pub(crate) root: PathBuf,
    pub(crate) servers: Vec<JoinHandle<()>>,
    pub(crate) failed: bool,
    pub(crate) endpoint: String,
    pub(crate) venue_endpoint: String,
    pub(crate) metrics_endpoint: String,
}

impl Drop for Supervised {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.kill();
            let _ = child.wait();
        }
        if self.failed {
            if let Ok(log) = std::fs::read_to_string(self.root.join("exi.log")) {
                let tail: String = log
                    .chars()
                    .rev()
                    .take(8192)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect();
                eprintln!(
                    "{} binary child log (bounded failure tail):\n{tail}",
                    self.trial
                );
            }
        }
        for server in &self.servers {
            server.abort();
        }
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn demand(corpus: &Corpus, views: &[FrameView]) -> Vec<v1::FeedKey> {
    let families = [v1::EventFamily::Trade, v1::EventFamily::Bbo];
    crate::replay::capture_demand_with_views(corpus, views)
        .0
        .into_iter()
        .filter(|feed| {
            families.contains(&feed.family())
                && !(corpus.venue == v1::ExiVenue::Coinbase
                    && corpus.market == v1::MarketType::Futures
                    && feed.family() == v1::EventFamily::Bbo)
        })
        .collect()
}

fn feed_id(key: &v1::FeedKey) -> Result<String, Box<dyn Error>> {
    Ok(exi_contract::format_feed_id(key)?)
}

#[derive(Default)]
struct Observed {
    admitted: BTreeSet<String>,
    events: Vec<v1::NormalizedMarketEvent>,
    epochs: BTreeMap<String, BTreeSet<u64>>,
    gaps: Vec<v1::FeedGap>,
    connections: Vec<v1::FeedConnectionStatus>,
    data_before_connected: Vec<String>,
}

fn observe(items: &[v1::MarketStreamItem]) -> Result<Observed, Box<dyn Error>> {
    let mut observed = Observed::default();
    for item in items {
        match &item.item {
            Some(v1::market_stream_item::Item::Admission(admission))
                if admission.disposition() == v1::FeedAdmissionDisposition::Admitted =>
            {
                if let Some(key) = &admission.feed_key {
                    observed.admitted.insert(feed_id(key)?);
                }
            }
            Some(v1::market_stream_item::Item::Connection(status)) => {
                observed.connections.push(status.clone());
                if status.state() != v1::FeedConnectionState::Connected {
                    continue;
                }
                if let Some(key) = status
                    .namespace
                    .as_ref()
                    .and_then(|namespace| namespace.feed_key.as_ref())
                {
                    observed
                        .epochs
                        .entry(feed_id(key)?)
                        .or_default()
                        .insert(status.connection_epoch);
                }
            }
            Some(v1::market_stream_item::Item::Event(event)) => {
                if let Some(key) = &event.feed_key {
                    let feed = feed_id(key)?;
                    if !observed
                        .epochs
                        .get(&feed)
                        .is_some_and(|epochs| epochs.contains(&event.connection_epoch))
                    {
                        observed.data_before_connected.push(feed);
                    }
                }
                observed.events.push(event.as_ref().clone());
            }
            Some(v1::market_stream_item::Item::Gap(gap)) => {
                observed.gaps.push(gap.clone());
            }
            _ => {}
        }
    }
    Ok(observed)
}

fn prices(event: &v1::NormalizedMarketEvent) -> Vec<&v1::ExactDecimal> {
    use v1::normalized_event_payload::Payload;
    match event
        .payload
        .as_ref()
        .and_then(|payload| payload.payload.as_ref())
    {
        Some(Payload::Trade(trade)) => trade.price.iter().collect(),
        Some(Payload::Bbo(bbo)) => bbo.bid_price.iter().chain(bbo.ask_price.iter()).collect(),
        _ => Vec::new(),
    }
}

fn findings(
    observed: &Observed,
    wanted: &BTreeSet<String>,
    tokens: &FrameTokens,
    judge_prices: bool,
    partial: bool,
    ruled_skip_feeds: &BTreeSet<String>,
    subscription: Option<(&SubscriptionTrial, &Collected)>,
) -> Vec<(&'static str, String)> {
    let mut failures = Vec::new();
    if let Some((trial, collected)) = subscription {
        use v1::{FeedConnectionState as S, FeedContinuityState as T};
        use SubscriptionCase as C;
        let report =
            |failures: &mut Vec<_>, detail: String| failures.push(("subscription", detail));
        if trial.case.establishes_on_data() {
            for feed in &observed.data_before_connected {
                report(
                    &mut failures,
                    format!("{feed}: data preceded its connected status"),
                );
            }
            for key in std::iter::once(&trial.target).chain(trial.neighbour.iter()) {
                let names = |namespace: &Option<v1::FeedSequenceNamespace>| {
                    namespace
                        .as_ref()
                        .and_then(|namespace| namespace.feed_key.as_ref())
                        == Some(key)
                };
                let last = observed
                    .connections
                    .iter()
                    .rev()
                    .find(|status| names(&status.namespace));
                if !last.is_some_and(|status| {
                    status.state() == S::Connected
                        && status.continuity() == T::Continuous
                        && status.problem.is_none()
                }) {
                    report(
                        &mut failures,
                        format!(
                            "{} did not finish connected and continuous",
                            feed_id(key).expect("case feed")
                        ),
                    );
                }
                if !observed
                    .events
                    .iter()
                    .any(|event| event.feed_key.as_ref() == Some(key))
                {
                    report(
                        &mut failures,
                        format!(
                            "{} delivered no retained data",
                            feed_id(key).expect("case feed")
                        ),
                    );
                }
            }
            // Every case that establishes on data plays six stages.
            let expected_stages = 6;
            if collected.checkpoints.len() != expected_stages {
                report(
                    &mut failures,
                    format!(
                        "expected {expected_stages} playback stages, saw {}",
                        collected.checkpoints.len()
                    ),
                );
            }
            let target = |namespace: &Option<v1::FeedSequenceNamespace>| {
                namespace
                    .as_ref()
                    .and_then(|namespace| namespace.feed_key.as_ref())
                    == Some(&trial.target)
            };
            let data_stages: &[usize] = match trial.case {
                C::DataFirst => &[1, 4],
                _ => &[],
            };
            for &stage in data_stages {
                if let (Some(&start), Some(&end)) = (
                    collected.checkpoints.get(stage - 1),
                    collected.checkpoints.get(stage),
                ) {
                    let epoch = if stage == 1 { 1 } else { 2 };
                    if collected.items[..start].iter().any(|item| {
                        matches!(
                            &item.item,
                            Some(v1::market_stream_item::Item::Connection(status))
                                if target(&status.namespace) && status.connection_epoch == epoch
                                    && status.state() == S::Connected
                        )
                    }) {
                        report(
                            &mut failures,
                            format!("connected before the data trigger in epoch {epoch}"),
                        );
                    }
                    let triggered = &collected.items[start..end];
                    let first_data = triggered.iter().position(|item| {
                        matches!(
                            &item.item,
                            Some(v1::market_stream_item::Item::Event(event))
                                if event.feed_key.as_ref() == Some(&trial.target)
                                    && event.connection_epoch == epoch
                        )
                    });
                    if !first_data.is_some_and(|first| {
                        triggered[..first].iter().any(|item| {
                            matches!(
                                &item.item,
                                Some(v1::market_stream_item::Item::Connection(status))
                                    if target(&status.namespace) && status.connection_epoch == epoch
                                        && status.state() == S::Connected
                            )
                        })
                    }) {
                        report(&mut failures, format!("data trigger lacked connected status before its first event in epoch {epoch}"));
                    }
                }
            }
            if trial.case == C::AddedAfterReconnect {
                if observed.gaps.iter().any(|gap| target(&gap.namespace)) {
                    report(
                        &mut failures,
                        "a newly added topic received a gap".to_owned(),
                    );
                }
                if !observed.events.iter().any(|event| {
                    event.feed_key.as_ref() == Some(&trial.target) && event.connection_epoch == 2
                }) {
                    report(
                        &mut failures,
                        "new topic did not stream on the reconnected session".to_owned(),
                    );
                }
            }
            let acknowledgement_stages: &[usize] = match trial.case {
                C::DataFirst => &[2, 5],
                _ => &[],
            };
            for &stage in acknowledgement_stages {
                if let (Some(&start), Some(&end)) = (
                    collected.checkpoints.get(stage - 1),
                    collected.checkpoints.get(stage),
                ) {
                    if collected.items[start..end].iter().any(|item| {
                        matches!(
                            &item.item,
                            Some(
                                v1::market_stream_item::Item::Connection(_)
                                    | v1::market_stream_item::Item::Gap(_)
                            )
                        )
                    }) {
                        report(
                            &mut failures,
                            format!(
                                "late acknowledgement changed a status or gap at stage {stage}"
                            ),
                        );
                    }
                }
            }
            return failures;
        }
        let expected_stages = if trial.case == C::Unattributable {
            3
        } else if trial.case == C::Depth {
            6
        } else {
            5
        };
        if collected.checkpoints.len() != expected_stages || collected.subscriptions.len() != 2 {
            report(&mut failures, format!("expected {expected_stages} playback stages and two connections; saw {} stages and {} subscription batches", collected.checkpoints.len(), collected.subscriptions.len()));
        }
        for (connection, requests) in collected.subscriptions.iter().enumerate() {
            let named = requests
                .iter()
                .any(|request| request.contains(&trial.topic));
            if named == (connection == 1 && trial.case == C::Dropped) {
                report(
                    &mut failures,
                    format!(
                        "connection {} did not preserve the venue's retry/drop policy for {}",
                        connection + 1,
                        trial.topic
                    ),
                );
            }
        }
        if trial.case != C::Dropped
            && collected.subscriptions.len() == 2
            && collected.subscriptions[0] != collected.subscriptions[1]
        {
            report(
                &mut failures,
                "reconnect changed the subscribed topics".to_owned(),
            );
        }
        for (is_target, key) in std::iter::once((true, &trial.target))
            .chain(trial.neighbour.iter().map(|key| (false, key)))
        {
            let feed = feed_id(key).expect("recorded feed identity");
            if !observed.admitted.contains(&feed) {
                report(&mut failures, format!("case feed was not admitted: {feed}"));
            }
            let depth = key.family() == v1::EventFamily::DepthDelta;
            let refused = trial.refused(is_target);
            let mut start = 0;
            for (stage, &end) in collected.checkpoints.iter().enumerate() {
                let seen =
                    observe(&collected.items[start..end]).expect("received contract feed identity");
                let (states, gaps) = stage_statuses(&collected.items[start..end], key);
                start = end;
                let (expected, expected_gaps) = trial.expected_statuses(is_target, key, stage);
                if states != expected {
                    report(
                        &mut failures,
                        format!("{feed} stage {stage}: statuses {states:?}, expected {expected:?}"),
                    );
                }
                if gaps != expected_gaps {
                    report(
                        &mut failures,
                        format!("{feed} stage {stage}: gaps {gaps:?}, expected {expected_gaps:?}"),
                    );
                }
                let events: Vec<_> = seen
                    .events
                    .iter()
                    .filter(|event| event.feed_key.as_ref() == Some(key))
                    .collect();
                if refused
                    && (stage < 4 || matches!(trial.case, C::Repeat | C::Dropped))
                    && !events.is_empty()
                {
                    report(
                        &mut failures,
                        format!("{feed} emitted data while refused, stage {stage}"),
                    );
                }
                if stage == 4 && !(is_target && matches!(trial.case, C::Repeat | C::Dropped)) {
                    let published = if depth {
                        let mut snapshot = key.clone();
                        snapshot.family = v1::EventFamily::DepthSnapshot as i32;
                        seen.events
                            .iter()
                            .find(|event| event.feed_key.as_ref() == Some(&snapshot))
                    } else {
                        events.first().copied()
                    };
                    if !published.is_some_and(|event| {
                        event.connection_epoch == 2
                            && (!refused
                                || depth
                                || event
                                    .identity
                                    .as_ref()
                                    .is_some_and(|identity| identity.feed_sequence == 1))
                    }) {
                        report(
                            &mut failures,
                            format!(
                                "{feed} lacks accepted epoch-2 data with its first sequence intact"
                            ),
                        );
                    }
                }
                if stage == 5
                    && !events.first().is_some_and(|event| {
                        event.connection_epoch == 2
                            && event
                                .identity
                                .as_ref()
                                .is_some_and(|identity| identity.feed_sequence == 1)
                    })
                {
                    report(
                        &mut failures,
                        format!("{feed} did not start its accepted delta sequence at 1"),
                    );
                }
            }
        }
        return failures;
    }
    for feed in wanted {
        if !observed.admitted.contains(feed) {
            failures.push((
                "admission",
                format!("demanded feed was never admitted: {feed}"),
            ));
        }
        if !observed.events.iter().any(|event| {
            event
                .feed_key
                .as_ref()
                .and_then(|key| feed_id(key).ok())
                .as_ref()
                == Some(feed)
        }) {
            failures.push((
                "delivery",
                format!("no event reached the consumer for demanded retained subject: {feed}"),
            ));
        }
        // A loaded host can miss the first connection's connected status, so
        // the reconnect's epoch above 1 is the evidence, not two observed
        // epochs.
        if !observed
            .epochs
            .get(feed)
            .is_some_and(|epochs| epochs.iter().any(|epoch| *epoch > 1))
        {
            failures.push((
                "epoch",
                format!("feed did not report a new connected epoch after the forced close: {feed}"),
            ));
        }
    }
    for gap in &observed.gaps {
        let feed = gap
            .namespace
            .as_ref()
            .and_then(|namespace| namespace.feed_key.as_ref())
            .and_then(|key| feed_id(key).ok());
        if gap.cause() == v1::FeedGapCause::DecoderRejection
            && feed
                .as_ref()
                .is_some_and(|feed| ruled_skip_feeds.contains(feed))
        {
            failures.push((
                "skip-gap",
                format!(
                    "decoder rejection gap reached the consumer on a ruled-skip replay feed: {}",
                    feed.expect("a matched gap names its feed")
                ),
            ));
        }
    }
    for event in &observed.events {
        if judge_prices {
            for price in prices(event) {
                if !Decimal::from_contract(price)
                    .is_some_and(|price| tokens.decimal_keys.contains(&price.key()))
                {
                    failures.push((
                        "value",
                        "a reported price was not stated by the retained input".to_owned(),
                    ));
                }
            }
        }
        if partial
            && event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref())
                .is_some_and(|payload| {
                    matches!(
                        payload,
                        v1::normalized_event_payload::Payload::Bbo(_)
                            | v1::normalized_event_payload::Payload::DepthSnapshot(_)
                    )
                })
            && event
                .feed_key
                .as_ref()
                .and_then(|key| feed_id(key).ok())
                .and_then(|feed| observed.epochs.get(&feed))
                .and_then(|epochs| epochs.first())
                .is_some_and(|first| event.connection_epoch > *first)
        {
            failures.push((
                "composite",
                "a composite was published after reconnect supplied only authentic one-sided bytes"
                    .to_owned(),
            ));
        }
    }
    failures
}

fn ruled_skip_inputs<'a>(
    corpus: &Corpus,
    skipped: impl Iterator<Item = &'a Result<Option<String>, String>>,
    wanted: &[v1::FeedKey],
) -> Result<(usize, BTreeSet<String>), Box<dyn Error>> {
    let mut count = 0;
    let mut feeds = BTreeSet::new();
    facts::for_venue(corpus.venue).ok_or("capture has no independent frame reader")?;
    for skip in skipped {
        let Some(symbol) = skip.as_ref().map_err(String::as_str)? else {
            continue;
        };
        let mut matched = false;
        for key in wanted {
            if key.family() == v1::EventFamily::Trade
                && key
                    .instrument
                    .as_ref()
                    .is_some_and(|instrument| instrument.venue_symbol.eq_ignore_ascii_case(symbol))
            {
                feeds.insert(feed_id(key)?);
                matched = true;
            }
        }
        if !matched {
            return Err("ruled skipped input has no matching demanded Trade feed".into());
        }
        count += 1;
    }
    Ok((count, feeds))
}

pub(crate) async fn launch(
    exi: &PathBuf,
    corpus: &Corpus,
    trial: &str,
    controlled: bool,
    predecessor: Option<&str>,
) -> Result<(Supervised, Arc<Plan>, tonic::transport::Channel), Box<dyn Error>> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let rejected = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let port = listener.local_addr()?.port();
    let rejected_port = rejected.local_addr()?.port();
    static NEXT_INSTANCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let instance = NEXT_INSTANCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!("exi-replay-{}-{instance}", std::process::id()));
    std::fs::create_dir(&root)?;
    let mut supervised = Supervised {
        child: None,
        trial: format!("{} {trial}", corpus.name()),
        root: root.clone(),
        servers: Vec::new(),
        failed: true,
        endpoint: String::new(),
        venue_endpoint: format!("http://127.0.0.1:{port}"),
        metrics_endpoint: String::new(),
    };
    let origin = root.join("controlled-origin.json");
    std::fs::write(&origin, controlled_origin(port, rejected_port, corpus))?;
    let plan = Arc::new(plan(corpus, port, controlled)?);
    supervised
        .servers
        .push(tokio::spawn(serve(listener, Arc::clone(&plan))));
    supervised.servers.push(tokio::spawn(reject(rejected)));
    let log = std::fs::File::create(root.join("exi.log"))?;
    let mut command = Command::new(exi);
    // EXI binds both listeners on ports the kernel assigns and logs each bound
    // address. A port the suite chose and released could be taken before EXI
    // binds it. The child runs at EXI's default `info` filter: the suite reads
    // its info lines, which a caller's `RUST_LOG` could hide.
    command
        .arg("--controlled-origin")
        .arg(&origin)
        .env("EXI_SERVICE_BIND", "127.0.0.1:0")
        .env("EXI_STATE_ROOT", root.join("cache"))
        .env("EXI_MEASUREMENT_BIND", "127.0.0.1:0")
        .env_remove("RUST_LOG")
        .env_remove("DATABASE_URL")
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log));
    if let Some(endpoint) = predecessor {
        let path = root.join("rollout-handshake.json");
        std::fs::write(
            &path,
            serde_json::json!({"predecessor_endpoint": endpoint}).to_string(),
        )?;
        command.arg("--succession-plan").arg(path);
    }
    supervised.child = Some(command.spawn()?);
    let started = Instant::now();
    // Wait while the child lives: a loaded host starts EXI slowly, and only its
    // exit says it will never serve. The bound addresses alone have a deadline,
    // so a child that serves without logging them cannot stall the tier.
    let channel = loop {
        if supervised.endpoint.is_empty() {
            if let Some((service, measurements)) =
                listening(&std::fs::read_to_string(root.join("exi.log"))?)
            {
                supervised.endpoint = format!("http://{service}");
                supervised.metrics_endpoint = format!("http://{measurements}/metrics");
            } else if started.elapsed() > LISTEN_DEADLINE {
                return Err(format!(
                    "EXI did not log both \"EXI gRPC service listening\" and \"EXI measurements listening\" within {} s",
                    LISTEN_DEADLINE.as_secs()
                )
                .into());
            }
        }
        if !supervised.endpoint.is_empty() {
            if let Ok(channel) =
                tonic::transport::Endpoint::from_shared(supervised.endpoint.clone())?
                    .connect()
                    .await
            {
                break channel;
            }
        }
        if let Some(status) = supervised
            .child
            .as_mut()
            .and_then(|child| child.try_wait().transpose())
        {
            return Err(format!("EXI exited before serving its loopback face: {}", status?).into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    Ok((supervised, plan, channel))
}

/// The gRPC and measurement addresses EXI logged after binding them, once it
/// has logged both. A record still being written does not parse; the next
/// poll reads it whole.
fn listening(log: &str) -> Option<(String, String)> {
    let mut service = None;
    let mut measurements = None;
    for line in log.lines() {
        let Ok(record) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        let address = record["fields"]["address"].as_str().map(str::to_owned);
        match record["fields"]["message"].as_str() {
            Some("EXI gRPC service listening") => service = address,
            Some("EXI measurements listening") => measurements = address,
            _ => {}
        }
    }
    service.zip(measurements)
}

struct Collected {
    items: Vec<v1::MarketStreamItem>,
    partial: bool,
    ruled_skip_count: usize,
    ruled_skip_feeds: BTreeSet<String>,
    supervised: Supervised,
    checkpoints: Vec<usize>,
    subscriptions: Vec<Vec<String>>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SubscriptionCase {
    Repeat,
    Accept,
    Dropped,
    Unnamed,
    Unattributable,
    Depth,
    Unsubscribe,
    DataFirst,
    AddedAfterReconnect,
}

impl SubscriptionCase {
    fn establishes_on_data(self) -> bool {
        matches!(self, Self::DataFirst | Self::AddedAfterReconnect)
    }

    /// What a stage waits for besides completion, as
    /// docs/operations/test-suite.md tabulates. Stage 0 begins at the
    /// first subscription request.
    fn stage_end(self, stage: usize) -> StageEnd {
        use SubscriptionCase as C;
        let mut end = StageEnd::default();
        match (self, stage) {
            (C::AddedAfterReconnect, 0) => end.connected = Some((false, 1)),
            (C::AddedAfterReconnect, 3) => end.connected = Some((false, 2)),
            (C::AddedAfterReconnect, 4) => {
                end.request = true;
                end.connected = Some((true, 2));
            }
            (C::AddedAfterReconnect, 2) | (C::DataFirst, 3) => end.request = true,
            _ if self.establishes_on_data() => {}
            (_, 2) => {
                end.request = true;
                end.statuses = true;
            }
            (_, 0 | 3) | (C::Unnamed | C::Unsubscribe, 1) => end.statuses = true,
            _ => {}
        }
        end
    }
}

/// What ends one subscription stage besides completion.
#[derive(Default)]
struct StageEnd {
    /// A subscription request reached loopback after the stage's action.
    request: bool,
    /// The connection statuses and gaps the judge expects for the stage.
    statuses: bool,
    /// A connected status in this epoch for the target (true) or neighbour.
    connected: Option<(bool, u64)>,
}

type StageStatus = (v1::FeedConnectionState, v1::FeedContinuityState, u64, u32);
type StageGap = (v1::FeedGapCause, v1::FeedGapRecovery, Option<u64>);

/// One feed's connection statuses (state, continuity, epoch, problem) and
/// gaps (cause, recovery, epoch) among a stage's items.
fn stage_statuses(
    items: &[v1::MarketStreamItem],
    key: &v1::FeedKey,
) -> (Vec<StageStatus>, Vec<StageGap>) {
    let names = |namespace: &Option<v1::FeedSequenceNamespace>| {
        namespace
            .as_ref()
            .and_then(|namespace| namespace.feed_key.as_ref())
            == Some(key)
    };
    let mut statuses = Vec::new();
    let mut gaps = Vec::new();
    for item in items {
        match &item.item {
            Some(v1::market_stream_item::Item::Connection(status))
                if names(&status.namespace) && status.connection_epoch > 0 =>
            {
                statuses.push((
                    status.state(),
                    status.continuity(),
                    status.connection_epoch,
                    status
                        .problem
                        .as_ref()
                        .map_or(0, |problem| problem.error_id),
                ));
            }
            Some(v1::market_stream_item::Item::Gap(gap)) if names(&gap.namespace) => {
                gaps.push((gap.cause(), gap.recovery(), gap.connection_epoch));
            }
            _ => {}
        }
    }
    (statuses, gaps)
}

struct SubscriptionTrial {
    case: SubscriptionCase,
    target: v1::FeedKey,
    neighbour: Option<v1::FeedKey>,
    topic: String,
    frames: Vec<usize>,
}

impl SubscriptionTrial {
    /// Whether the case refuses this feed's subscription.
    fn refused(&self, is_target: bool) -> bool {
        use SubscriptionCase as C;
        is_target && !matches!(self.case, C::Unnamed | C::Unattributable)
    }

    /// The connection statuses and gaps the judge expects for one case feed
    /// in a stage of a case that does not establish on data.
    fn expected_statuses(
        &self,
        is_target: bool,
        key: &v1::FeedKey,
        stage: usize,
    ) -> (Vec<StageStatus>, Vec<StageGap>) {
        use v1::{
            FeedConnectionState as S, FeedContinuityState as T, FeedGapCause as G,
            FeedGapRecovery as R,
        };
        use SubscriptionCase as C;
        let depth = key.family() == v1::EventFamily::DepthDelta;
        let continuity = if depth { T::ResetRequired } else { T::Gapped };
        let recovery = if depth {
            R::ResetFromSnapshot
        } else {
            R::ContinueCurrent
        };
        let refused = self.refused(is_target);
        let problem = |state, epoch| (state, continuity, epoch, 7630);
        let continuous = |epoch| (S::Connected, T::Continuous, epoch, 0);
        let statuses = match stage {
            0 if is_target && self.case == C::Unsubscribe => vec![],
            0 if is_target && refused => vec![problem(S::Connected, 1)],
            0 => vec![continuous(1)],
            1 if self.case == C::Unnamed || (is_target && self.case == C::Unsubscribe) => {
                vec![problem(S::Connected, 1)]
            }
            1 => vec![],
            2 if self.case == C::Unattributable => {
                vec![problem(S::Reconnecting, 1), problem(S::Connected, 2)]
            }
            2 if refused => vec![],
            2 => vec![problem(S::Reconnecting, 1)],
            3 if is_target && self.case == C::Dropped => vec![],
            3 => vec![problem(S::Connected, 2)],
            4 if is_target && matches!(self.case, C::Repeat | C::Dropped) => vec![],
            4 => vec![continuous(2)],
            5 => vec![],
            _ => unreachable!("subscription playback stage"),
        };
        let gaps = match stage {
            1 if self.case == C::Unnamed => vec![(G::NetworkInterruption, recovery, Some(1))],
            2 if self.case == C::Unattributable => vec![
                (G::NetworkInterruption, recovery, Some(1)),
                (G::ConnectionReplaced, recovery, Some(2)),
            ],
            2 if !refused => vec![(G::NetworkInterruption, recovery, Some(1))],
            3 if !(is_target && matches!(self.case, C::Repeat | C::Dropped)) => {
                vec![(G::ConnectionReplaced, recovery, Some(2))]
            }
            _ => vec![],
        };
        (statuses, gaps)
    }

    /// The first condition other than completion that the stage still waits
    /// for, given the items it has received and whether a subscription
    /// request reached loopback since its action.
    fn stage_waits(
        &self,
        stage: usize,
        requested: bool,
        items: &[v1::MarketStreamItem],
    ) -> Option<String> {
        let end = self.case.stage_end(stage);
        if end.request && !requested {
            return Some("no subscription request reached loopback".to_owned());
        }
        if end.statuses {
            for (is_target, key) in std::iter::once((true, &self.target))
                .chain(self.neighbour.iter().map(|key| (false, key)))
            {
                let seen = stage_statuses(items, key);
                let expected = self.expected_statuses(is_target, key, stage);
                if seen != expected {
                    return Some(format!(
                        "{}: statuses and gaps {seen:?}, expected {expected:?}",
                        feed_id(key).expect("recorded feed identity")
                    ));
                }
            }
        }
        if let Some((target, epoch)) = end.connected {
            let key = if target {
                Some(&self.target)
            } else {
                self.neighbour.as_ref()
            };
            if !key.is_some_and(|key| {
                stage_statuses(items, key).0.iter().any(|status| {
                    status.0 == v1::FeedConnectionState::Connected && status.2 == epoch
                })
            }) {
                return Some(format!("no connected status in epoch {epoch}"));
            }
        }
        None
    }
}

/// One sample's labels and value.
pub(crate) type Sample<'a> = (BTreeMap<&'a str, &'a str>, f64);

/// The samples of one family in a Prometheus text exposition.
pub(crate) fn samples<'a>(
    text: &'a str,
    family: &'a str,
) -> impl Iterator<Item = Result<Sample<'a>, Box<dyn Error>>> + 'a {
    text.lines()
        .filter_map(move |line| line.strip_prefix(family)?.strip_prefix('{'))
        .map(|line| {
            let (labels, value) = line.split_once("} ").ok_or("sample has no value")?;
            let labels = labels
                .split(',')
                .map(|label| {
                    let (name, value) = label.split_once('=').ok_or("label has no value")?;
                    Ok((name, value.trim_matches('"')))
                })
                .collect::<Result<_, Box<dyn Error>>>()?;
            Ok((labels, value.parse()?))
        })
}

/// Whether EXI has finished with every frame loopback wrote and the suite
/// has every item EXI sent it. Completion needs loopback's script to have
/// finished and EXI's applied-frame count for the capture's scope to equal
/// loopback's write count, and then, in a later scrape, the suite's stream to
/// have an empty queue and a sent count equal to the items the suite received.
struct Completion {
    client: reqwest::Client,
    endpoint: String,
    venue: String,
    market: String,
    applied: bool,
    unmet: String,
}

impl Completion {
    fn new(supervised: &Supervised, corpus: &Corpus) -> Self {
        Self {
            client: reqwest::Client::new(),
            endpoint: supervised.metrics_endpoint.clone(),
            venue: exi_venues::venue_inputs::enum_label(corpus.venue.as_str_name(), "EXI_VENUE_"),
            market: exi_venues::venue_inputs::enum_label(
                corpus.market.as_str_name(),
                "MARKET_TYPE_",
            ),
            applied: false,
            unmet: "EXI's measurements were not read".to_owned(),
        }
    }

    /// Start again for a new stage.
    fn reset(&mut self) {
        self.applied = false;
    }

    /// One scrape. `received` counts the items the suite's current stream
    /// delivered; that stream is EXI's newest market-data stream.
    async fn check(&mut self, plan: &Plan, received: u64) -> Result<bool, Box<dyn Error>> {
        // Completion cannot hold while loopback's script runs, so EXI is not
        // read until it has finished.
        if !plan.finished()? {
            self.applied = false;
            self.unmet = "loopback was still writing a connection's frames or waiting for EXI to reconnect one it closed".to_owned();
            return Ok(false);
        }
        let written = plan.written.load(Ordering::SeqCst);
        let text = self
            .client
            .get(&self.endpoint)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        let mut applied = None;
        for sample in samples(&text, "exi_venue_frames_applied_total") {
            let (labels, value) = sample?;
            if labels.get("venue") == Some(&self.venue.as_str())
                && labels.get("market") == Some(&self.market.as_str())
            {
                applied = Some(value as u64);
            }
        }
        let mut streams = BTreeMap::<u64, (Option<u64>, Option<u64>)>::new();
        for (family, sent) in [
            ("exi_consumer_stream_queue_records", false),
            ("exi_consumer_stream_items_sent_total", true),
        ] {
            for sample in samples(&text, family) {
                let (labels, value) = sample?;
                if labels.get("kind") != Some(&"market_data") {
                    continue;
                }
                let stream = streams
                    .entry(
                        labels
                            .get("stream")
                            .ok_or("sample has no stream")?
                            .parse()?,
                    )
                    .or_default();
                if sent {
                    stream.1 = Some(value as u64);
                } else {
                    stream.0 = Some(value as u64);
                }
            }
        }
        let (queue, sent) = streams.values().next_back().copied().unwrap_or_default();
        if applied != Some(written) {
            self.applied = false;
            self.unmet = format!(
                "EXI had applied {} of the {written} frames loopback wrote",
                applied.map_or_else(|| "none".to_owned(), |count| count.to_string())
            );
            return Ok(false);
        }
        let drained = queue == Some(0) && sent == Some(received);
        if self.applied && drained {
            return Ok(true);
        }
        if !drained {
            self.unmet = format!(
                "the stream's queue held {queue:?} records and EXI had sent {sent:?} items; the suite received {received}"
            );
        }
        self.applied = true;
        Ok(false)
    }
}

pub(crate) async fn playback(
    supervised: &Supervised,
    action: serde_json::Value,
) -> Result<(), Box<dyn Error>> {
    let response = reqwest::Client::new()
        .post(format!("{}/__replay", supervised.venue_endpoint))
        .header("content-type", "application/json")
        .body(action.to_string())
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;
    let response: serde_json::Value = serde_json::from_slice(&response)?;
    if response["connections"] != 1 {
        return Err(format!("subscription case expected one venue socket: {response}").into());
    }
    Ok(())
}

struct CaptureInput {
    expected: Vec<v1::FeedKey>,
    tokens: FrameTokens,
    non_json: bool,
    skipped: Vec<Result<Option<String>, String>>,
    retained_skip: Result<(usize, BTreeSet<String>), String>,
    subscription_subjects: BTreeMap<i32, (usize, String)>,
}

/// All trials launch the same binary and read its generated stream here.
/// Subscription cases also drive the loopback replies and retained frame order.
/// The full run and each subscription stage end on completion; the demand
/// control ends once every requested feed has reconnected, and the read
/// control at its first event.
async fn collect(
    exi: &PathBuf,
    corpus: &Corpus,
    trial: &str,
    input: &CaptureInput,
    requested: &[v1::FeedKey],
    subscription: Option<&SubscriptionTrial>,
) -> Result<Collected, Box<dyn Error>> {
    let (supervised, plan, channel) =
        launch(exi, corpus, trial, subscription.is_some(), None).await?;
    let (sender, mut requests) = tokio::sync::mpsc::unbounded_channel();
    if subscription.is_some() {
        *plan.subscriptions.lock().expect("subscription controls") = Some(sender);
    }
    let partial = !plan.partial.is_empty();
    let retained_skip = input.retained_skip.as_ref().map_err(String::as_str)?;
    // The plan holds unchanged payload copies in corpus order within each
    // route. Walk each route's subsequence to reuse its source frame's facts.
    let selected = plan.frames.values().flat_map(|frames| {
        let mut retained = corpus.frames.iter().zip(&input.skipped);
        frames.iter().map(move |payload| {
            retained
                .find(|(frame, _)| frame.payload == *payload)
                .expect("plan payloads are an ordered subset of corpus frames")
                .1
        })
    });
    let selected_skip = ruled_skip_inputs(corpus, selected, &input.expected)?;
    if *retained_skip != selected_skip {
        return Err("replay source selection omitted a ruled skipped input".into());
    }
    let (ruled_skip_count, ruled_skip_feeds) = selected_skip;
    let wanted: BTreeSet<String> = requested.iter().map(feed_id).collect::<Result<_, _>>()?;
    let mut client = v1::market_data_service_client::MarketDataServiceClient::new(channel);
    let mut stream = client
        .stream_market_data(v1::MarketStreamRequest {
            consumer: "exi-suite-binary".to_owned(),
            demand_class: v1::DemandClass::Ordinary as i32,
            feeds: requested
                .iter()
                .filter(|key| {
                    !subscription.is_some_and(|trial| {
                        trial.case == SubscriptionCase::AddedAfterReconnect && *key == &trial.target
                    })
                })
                .cloned()
                .map(|key| v1::FeedDemand {
                    feed_key: Some(key),
                    conflatable: false,
                    refresh_interval: None,
                    open_span_candle: false,
                })
                .collect(),
        })
        .await?
        .into_inner();
    let completes = subscription.is_some() || trial == "full";
    let mut completion = Completion::new(&supervised, corpus);
    let mut poll = tokio::time::interval(COMPLETION_POLL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Only a feed's first reconnect renews the bound. Replayed events and
    // later reconnects cannot keep a missing feed waiting indefinitely.
    let mut last_progress = Instant::now();
    // When the run's end, or the current stage's, began to be awaited.
    let mut awaited: Option<Instant> = None;
    let mut items = Vec::new();
    // Items the current stream delivered.
    let mut received = 0_u64;
    let mut checkpoints = Vec::new();
    let mut subscriptions = Vec::new();
    // Reply, retained data while refused, reconnect with replies withheld,
    // the second reply, then retained data (a snapshot for the depth case).
    let mut stage = 0;
    let mut stage_start = 0;
    let mut requested_in_stage = false;
    let mut connected: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
    // Each feed renews the stall bound once, when it first reports a connected
    // epoch above the first connection's epoch 1. A missed first status does
    // not hide the reconnect.
    let mut progressed: BTreeSet<String> = BTreeSet::new();
    let mut all_connected = wanted.is_empty();
    loop {
        if !completes && all_connected {
            break;
        }
        // What the run or stage still waits for besides completion.
        let waits = match subscription {
            Some(trial) if awaited.is_some() => {
                trial.stage_waits(stage, requested_in_stage, &items[stage_start..])
            }
            Some(_) => Some("no subscription request reached loopback".to_owned()),
            None if all_connected => None,
            None => Some("not every demanded feed reconnected".to_owned()),
        };
        let deadline = awaited.map_or(last_progress + STALL_DEADLINE, |start| {
            start + JUDGE_DEADLINE
        });
        let request = tokio::select! {
            () = tokio::time::sleep_until(deadline.into()) => {
                let unmet = waits.unwrap_or_else(|| completion.unmet.clone());
                return Err(match (subscription, awaited) {
                    (None, None) => "replay stalled before every demanded feed reconnected".into(),
                    (None, Some(_)) => format!(
                        "replay did not complete within {JUDGE_DEADLINE:?}: {unmet}"
                    )
                    .into(),
                    (Some(_), None) => format!("{unmet} within {STALL_DEADLINE:?}").into(),
                    (Some(_), Some(_)) => format!(
                        "stage {stage} did not end within {JUDGE_DEADLINE:?}: {unmet}"
                    )
                    .into(),
                });
            }
            _ = poll.tick(), if completes && waits.is_none() => {
                if !completion.check(&plan, received).await? {
                    continue;
                }
                let Some(trial) = subscription else {
                    break;
                };
                checkpoints.push(items.len());
                let last_stage = match trial.case {
                    SubscriptionCase::Depth
                    | SubscriptionCase::AddedAfterReconnect
                    | SubscriptionCase::DataFirst => 5,
                    SubscriptionCase::Unattributable => 2,
                    _ => 4,
                };
                if stage == last_stage {
                    break;
                }
                stage += 1;
                stage_start = items.len();
                requested_in_stage = false;
                completion.reset();
                awaited = Some(Instant::now());
                if stage == 4 && trial.case == SubscriptionCase::AddedAfterReconnect {
                    let updated = client
                        .stream_market_data(v1::MarketStreamRequest {
                            consumer: "exi-suite-binary-added".to_owned(),
                            demand_class: v1::DemandClass::Ordinary as i32,
                            feeds: requested
                                .iter()
                                .cloned()
                                .map(|key| v1::FeedDemand {
                                    feed_key: Some(key),
                                    conflatable: false,
                                    refresh_interval: None,
                                    open_span_candle: false,
                                })
                                .collect(),
                        })
                        .await?
                        .into_inner();
                    stream = updated;
                    received = 0;
                    continue;
                }
                let action = if trial.case.establishes_on_data() {
                    match (trial.case, stage) {
                        (SubscriptionCase::DataFirst, 2 | 5)
                        | (SubscriptionCase::AddedAfterReconnect, 3) => {
                            json!({"action":"subscriptions","reply":SubscriptionReply::Accept,"topic":trial.topic})
                        }
                        (SubscriptionCase::DataFirst, 3)
                        | (SubscriptionCase::AddedAfterReconnect, 2) => json!({"action":"drop"}),
                        (SubscriptionCase::AddedAfterReconnect, 1) => {
                            json!({"action":"frames","indices":&trial.frames[1..],"delay_ms":0})
                        }
                        _ => json!({"action":"frames","indices":trial.frames,"delay_ms":0}),
                    }
                } else {
                    match stage {
                        1 if trial.case == SubscriptionCase::Unnamed => {
                            json!({"action":"subscriptions","reply":SubscriptionReply::UnattributedRefusal,"topic":trial.topic})
                        }
                        1 if trial.case == SubscriptionCase::Unsubscribe => {
                            json!({"action":"subscriptions","reply":SubscriptionReply::Refuse,"topic":trial.topic})
                        }
                        1 if trial.case == SubscriptionCase::Unattributable => {
                            json!({"action":"frames","indices":trial.frames,"delay_ms":0})
                        }
                        1 => {
                            json!({"action":"frames","indices":if trial.neighbour.is_some() { &trial.frames[1..] } else { &[] },"delay_ms":0})
                        }
                        4 if trial.case == SubscriptionCase::Depth => {
                            json!({"action":"frames","indices":[trial.frames[0]],"delay_ms":0})
                        }
                        5 => json!({"action":"frames","indices":[trial.frames[1]],"delay_ms":0}),
                        4 => {
                            json!({"action":"frames","indices":if matches!(trial.case, SubscriptionCase::Repeat | SubscriptionCase::Dropped) { &trial.frames[1..] } else { &trial.frames[..] },"delay_ms":0})
                        }
                        2 => json!({"action":"drop"}),
                        3 => {
                            json!({"action":"subscriptions","reply":if trial.case == SubscriptionCase::Repeat { SubscriptionReply::Refuse } else { SubscriptionReply::Accept },"topic":trial.topic})
                        }
                        _ => unreachable!("subscription playback stage"),
                    }
                };
                playback(&supervised, action).await?;
                continue;
            }
            request = requests.recv(), if subscription.is_some() => request,
            item = stream.next() => {
                let item = match item {
                    Some(Ok(item)) => item,
                    Some(Err(error)) => {
                        return Err(format!("replay stream failed: {error}").into());
                    }
                    None => {
                        if subscription.is_none() && all_connected {
                            break;
                        }
                        return Err(
                            "replay stream closed before every demanded feed reconnected".into(),
                        );
                    }
                };
                received += 1;
                if let Some(v1::market_stream_item::Item::Connection(status)) = &item.item {
                    if status.state() == v1::FeedConnectionState::Connected {
                        if let Some(key) = status
                            .namespace
                            .as_ref()
                            .and_then(|namespace| namespace.feed_key.as_ref())
                        {
                            let feed = feed_id(key)?;
                            if wanted.contains(&feed) {
                                let epoch = status.connection_epoch;
                                let epochs = connected.entry(feed.clone()).or_default();
                                if epochs.insert(epoch)
                                    && epoch > 1
                                    && progressed.insert(feed)
                                {
                                    last_progress = Instant::now();
                                }
                            }
                        }
                    }
                }
                let event = matches!(item.item, Some(v1::market_stream_item::Item::Event(_)));
                items.push(item);
                if subscription.is_some() {
                    continue;
                }
                if trial == "read" && event {
                    break;
                }
                all_connected = wanted.iter().all(|feed| {
                    connected
                        .get(feed)
                        .is_some_and(|epochs| epochs.iter().any(|epoch| *epoch > 1))
                });
                if all_connected && awaited.is_none() {
                    awaited = Some(Instant::now());
                }
                continue;
            }
        };
        let Some(request) = request else {
            return Err("loopback's subscription channel closed".into());
        };
        subscriptions.push(request);
        let trial = subscription.expect("controlled subscription");
        requested_in_stage = true;
        if stage == 0 {
            let reply = match trial.case {
                SubscriptionCase::Unattributable | SubscriptionCase::DataFirst => {
                    SubscriptionReply::Withhold
                }
                SubscriptionCase::Unnamed | SubscriptionCase::AddedAfterReconnect => {
                    SubscriptionReply::Accept
                }
                SubscriptionCase::Unsubscribe => SubscriptionReply::Unsubscribe,
                _ => SubscriptionReply::Refuse,
            };
            playback(
                &supervised,
                json!({"action":"subscriptions","reply":reply,"topic":trial.topic}),
            )
            .await?;
            awaited.get_or_insert_with(Instant::now);
        }
        if stage == 4 && trial.case == SubscriptionCase::AddedAfterReconnect {
            playback(&supervised, json!({"action":"subscriptions","reply":SubscriptionReply::Accept,"topic":trial.topic})).await?;
        }
    }
    Ok(Collected {
        items,
        partial,
        ruled_skip_count,
        ruled_skip_feeds,
        supervised,
        checkpoints,
        subscriptions,
    })
}

struct ControlContext<'a> {
    exi: &'a PathBuf,
    corpus: &'a Corpus,
    input: &'a CaptureInput,
    wanted: &'a BTreeSet<String>,
    healthy: &'a BTreeSet<String>,
    tokens: &'a FrameTokens,
    failures: &'a [(&'static str, String)],
    partial: bool,
    judge_prices: bool,
    ruled_skip_feeds: &'a BTreeSet<String>,
}

async fn control(
    context: &ControlContext<'_>,
    control: &'static str,
    rule: &'static str,
) -> Result<(String, bool), Box<dyn Error>> {
    let omitted = if control == "demand" {
        context
            .input
            .expected
            .iter()
            .enumerate()
            .find_map(|(index, key)| {
                let feed = feed_id(key).ok()?;
                (context.input.expected.len() > 1 && context.healthy.contains(&feed))
                    .then_some((index, feed))
            })
    } else {
        None
    };
    if (control == "demand" && omitted.is_none())
        || (control == "read"
            && !context
                .wanted
                .iter()
                .any(|feed| context.healthy.contains(feed)))
    {
        return Ok((
            format!(
                "      control {control}: not judged; no independently expected real subject{}",
                if control == "demand" {
                    " with another requested feed"
                } else {
                    " with reconnect"
                }
            ),
            false,
        ));
    }
    let requested: Vec<v1::FeedKey> = context
        .input
        .expected
        .iter()
        .enumerate()
        .filter(|(index, _)| omitted.as_ref().is_none_or(|(omitted, _)| index != omitted))
        .map(|(_, key)| key.clone())
        .collect();
    let mut trial = collect(
        context.exi,
        context.corpus,
        control,
        context.input,
        &requested,
        None,
    )
    .await?;
    let trial_observed = observe(&trial.items)?;
    let trial_findings = findings(
        &trial_observed,
        context.wanted,
        context.tokens,
        context.judge_prices,
        context.partial,
        context.ruled_skip_feeds,
        None,
    );
    let retained_delivery = trial_observed.events.iter().any(|event| {
        event
            .feed_key
            .as_ref()
            .and_then(|key| feed_id(key).ok())
            .is_some_and(|feed| {
                context.wanted.contains(&feed)
                    && omitted.as_ref().is_none_or(|(_, omitted)| &feed != omitted)
            })
    });
    let caught = retained_delivery
        && (control != "read" || trial_observed.events.len() == 1)
        && trial_findings
            .iter()
            .filter(|(found, _)| *found == rule)
            .count()
            > context
                .failures
                .iter()
                .filter(|(found, _)| *found == rule)
                .count();
    trial.supervised.failed = !caught;
    if caught {
        let detail = omitted.map_or_else(
            || "stopped after the first real event".to_owned(),
            |(_, feed)| format!("omitted {feed}"),
        );
        // Only events are counted. How many status items the control reads
        // before it stops depends on whether it read a feed's status before
        // EXI coalesced a newer one into it.
        Ok((
            format!(
                "      control {control}: caught through collector and judge; {detail}; {} events",
                trial_observed.events.len()
            ),
            false,
        ))
    } else {
        Ok((
            format!("      control {control}: MISSED or invalid collection"),
            true,
        ))
    }
}

async fn one(
    exi: &PathBuf,
    corpus: Corpus,
    input: CaptureInput,
) -> Result<(String, bool), Box<dyn Error>> {
    macro_rules! emit {
        ($buffer:expr, $($arg:tt)*) => {
            writeln!($buffer, $($arg)*).expect("writing to a String cannot fail")
        };
    }
    let mut output = String::new();
    if corpus.venue == v1::ExiVenue::Bybit
        && matches!(corpus.kind, CorpusKind::Versioned | CorpusKind::VersionedV2)
    {
        output.push_str(&crate::binary_evidence::run(exi, &corpus).await?);
    }
    // The expected set comes from retained evidence before any trial and stays
    // fixed when a control changes the request or how far the consumer reads.
    let wanted: BTreeSet<String> = input
        .expected
        .iter()
        .map(feed_id)
        .collect::<Result<_, _>>()?;
    let tokens = &input.tokens;
    let non_json = input.non_json;
    let Collected {
        items,
        partial,
        ruled_skip_count,
        ruled_skip_feeds,
        mut supervised,
        ..
    } = collect(exi, &corpus, "full", &input, &input.expected, None).await?;
    let channel = tonic::transport::Endpoint::from_shared(supervised.endpoint.clone())?
        .connect()
        .await?;
    let mut catalog = v1::catalog_service_client::CatalogServiceClient::new(channel);
    let state = catalog
        .get_catalog_state(v1::GetCatalogStateRequest {})
        .await?
        .into_inner();
    state.validate_contract()?;
    let scope = v1::CatalogScope {
        venue: corpus.venue as i32,
        market_type: corpus.market as i32,
    };
    let observation = state
        .scopes
        .iter()
        .find(|observation| observation.scope.as_ref() == Some(&scope))
        .ok_or("GetCatalogState omitted the run's catalog scope")?;
    if observation.validated {
        emit!(
            &mut output,
            "      catalog state: validated snapshot with receive time"
        );
    } else {
        emit!(
            &mut output,
            "      catalog state: not judged; no loaded catalog for the scope"
        );
    }
    let observed = observe(&items)?;
    let failures = findings(
        &observed,
        &wanted,
        tokens,
        !non_json,
        partial,
        &ruled_skip_feeds,
        None,
    );
    emit!(
        &mut output,
        "{:<20} binary: {} events, {} admitted feeds, {} feeds with reconnect",
        corpus.name(),
        observed.events.len(),
        observed.admitted.len(),
        observed
            .epochs
            .values()
            .filter(|epochs| epochs.iter().any(|epoch| *epoch > 1))
            .count()
    );
    emit!(&mut output, "      judged: requested feed admission, consumer delivery, connected-epoch advancement{}{}",if non_json {""} else {", stated prices"},if partial {", no composite after authentic one-sided reconnect input"} else {""});
    if !partial {
        emit!(
            &mut output,
            "      not judged: composite leakage; no admitted authentic one-sided replay subject"
        );
    }
    if corpus.venue == v1::ExiVenue::Coinbase && corpus.market == v1::MarketType::Futures {
        emit!(&mut output, "      not judged here: global BBO/book/open-interest quantities use base-coin units; no manufactured demand");
    }
    if non_json {
        emit!(&mut output, "      not judged: protobuf financial-value membership; no independent reader in this tier");
    }
    if ruled_skip_count > 0 {
        emit!(&mut output, "      judged: no consumer decoder-rejection gap on replay feeds containing {ruled_skip_count} ruled skipped inputs; other frames on those feeds share this bounded observation");
    }
    emit!(&mut output, "      not judged: quantities/conversions, per-field assignment and other feeds (decode tier owns them); live venue control replies and TLS; private/execution");
    for (rule, detail) in &failures {
        emit!(&mut output, "      [{rule}] {detail}");
    }
    // Small real-output controls: alter the received contract records, never
    // the child or a captured market frame. Reader validation stays shared
    // with the decode tier; it is not claimed as a new binary-tier oracle.
    let mut controls_failed = false;
    for &(rule, _) in &crate::controls::REPLAY[..6] {
        let mut planted = items.clone();
        let mut subject = false;
        if rule == "value" && !non_json {
            for item in &mut planted {
                if let Some(v1::market_stream_item::Item::Event(event)) = &item.item {
                    if prices(event).is_empty() {
                        continue;
                    }
                    let mut changed = event.clone();
                    if crate::selfcheck::plant_unstated_digit(&mut changed)
                        && prices(&changed).iter().any(|price| {
                            Decimal::from_contract(price)
                                .is_some_and(|price| !tokens.decimal_keys.contains(&price.key()))
                        })
                    {
                        item.item = Some(v1::market_stream_item::Item::Event(changed));
                        subject = true;
                        break;
                    }
                }
            }
        }
        if rule == "composite" && partial {
            for item in &items {
                if let Some(v1::market_stream_item::Item::Event(event)) = &item.item {
                    if !event
                        .payload
                        .as_ref()
                        .and_then(|payload| payload.payload.as_ref())
                        .is_some_and(|payload| {
                            matches!(payload, v1::normalized_event_payload::Payload::Bbo(_))
                        })
                    {
                        continue;
                    }
                    let reconnect = event
                        .feed_key
                        .as_ref()
                        .and_then(|key| feed_id(key).ok())
                        .and_then(|feed| observed.epochs.get(&feed))
                        .and_then(|epochs| epochs.iter().nth(1))
                        .copied();
                    if let Some(epoch) = reconnect.filter(|epoch| *epoch > event.connection_epoch) {
                        let mut changed = event.clone();
                        changed.connection_epoch = epoch;
                        let mut clone = item.clone();
                        clone.item = Some(v1::market_stream_item::Item::Event(changed));
                        planted.push(clone);
                        subject = true;
                        break;
                    }
                }
            }
        }
        if rule == "skip-gap" && !ruled_skip_feeds.is_empty() {
            for item in &mut planted {
                if let Some(v1::market_stream_item::Item::Gap(gap)) = &mut item.item {
                    let feed = gap
                        .namespace
                        .as_ref()
                        .and_then(|namespace| namespace.feed_key.as_ref())
                        .and_then(|key| feed_id(key).ok());
                    if feed
                        .as_ref()
                        .is_some_and(|feed| ruled_skip_feeds.contains(feed))
                        && gap.cause() != v1::FeedGapCause::DecoderRejection
                    {
                        gap.cause = v1::FeedGapCause::DecoderRejection as i32;
                        subject = true;
                        break;
                    }
                }
            }
            if !subject {
                for item in &items {
                    if let Some(v1::market_stream_item::Item::Connection(status)) = &item.item {
                        let feed = status
                            .namespace
                            .as_ref()
                            .and_then(|namespace| namespace.feed_key.as_ref())
                            .and_then(|key| feed_id(key).ok());
                        if status.state() == v1::FeedConnectionState::Connected
                            && feed
                                .as_ref()
                                .is_some_and(|feed| ruled_skip_feeds.contains(feed))
                        {
                            let mut changed = item.clone();
                            changed.item = Some(v1::market_stream_item::Item::Gap(v1::FeedGap {
                                namespace: status.namespace.clone(),
                                cause: v1::FeedGapCause::DecoderRejection as i32,
                                recovery: v1::FeedGapRecovery::ContinueCurrent as i32,
                                observed_at: status.observed_at.clone(),
                                connection_epoch: Some(status.connection_epoch),
                                ..Default::default()
                            }));
                            planted.push(changed);
                            subject = true;
                            break;
                        }
                    }
                }
            }
        }
        for item in &mut planted {
            match &mut item.item {
                Some(v1::market_stream_item::Item::Admission(admission))
                    if rule == "admission"
                        && admission.disposition() == v1::FeedAdmissionDisposition::Admitted =>
                {
                    admission.disposition =
                        v1::FeedAdmissionDisposition::RejectedUnsupported as i32;
                    subject = true;
                }
                Some(v1::market_stream_item::Item::Event(_)) if rule == "delivery" => {
                    item.item = None;
                    subject = true;
                }
                Some(v1::market_stream_item::Item::Connection(status))
                    if rule == "epoch" && status.state() == v1::FeedConnectionState::Connected =>
                {
                    status.connection_epoch = 1;
                    subject = true;
                }
                _ => {}
            }
        }
        let caught = findings(
            &observe(&planted)?,
            &wanted,
            tokens,
            !non_json,
            partial,
            &ruled_skip_feeds,
            None,
        )
        .iter()
        .filter(|(found, _)| *found == rule)
        .count()
            > failures.iter().filter(|(found, _)| *found == rule).count();
        if !subject {
            emit!(
                &mut output,
                "      control {rule}: not judged; no real published subject"
            );
            if rule == "skip-gap" && !ruled_skip_feeds.is_empty() {
                controls_failed = true;
            }
        } else if caught {
            emit!(
                &mut output,
                "      control {rule}: caught in received contract output"
            );
        } else {
            emit!(&mut output, "      control {rule}: MISSED");
            controls_failed = true;
        }
    }
    supervised.failed = !failures.is_empty() || controls_failed;
    drop(supervised);
    // These faults happen before collection: a real request omits one feed,
    // or a real consumer stops after its first event. The ordinary judge sees
    // each trial against the same independent expected set as the full run.
    let healthy: BTreeSet<String> = wanted
        .iter()
        .filter(|feed| {
            observed.admitted.contains(*feed)
                && observed
                    .epochs
                    .get(*feed)
                    .is_some_and(|epochs| epochs.iter().any(|epoch| *epoch > 1))
                && observed.events.iter().any(|event| {
                    event
                        .feed_key
                        .as_ref()
                        .and_then(|key| feed_id(key).ok())
                        .as_deref()
                        == Some(feed.as_str())
                })
        })
        .cloned()
        .collect();
    let context = ControlContext {
        exi,
        corpus: &corpus,
        input: &input,
        wanted: &wanted,
        healthy: &healthy,
        tokens,
        failures: &failures,
        partial,
        judge_prices: !non_json,
        ruled_skip_feeds: &ruled_skip_feeds,
    };
    let (demand_rule, demand_name) = crate::controls::REPLAY[6];
    let (read_rule, read_name) = crate::controls::REPLAY[7];
    let (demand, read) = tokio::join!(
        control(&context, demand_name, demand_rule),
        control(&context, read_name, read_rule)
    );
    for (name, result) in [demand_name, read_name].into_iter().zip([demand, read]) {
        match result {
            Ok((line, failed)) => {
                emit!(&mut output, "{line}");
                controls_failed |= failed;
            }
            Err(error) => {
                emit!(&mut output, "      ERROR control {name}: {error}\n");
                controls_failed = true;
            }
        }
    }
    use v1::EventFamily as F;
    use SubscriptionCase as C;
    let cases: &[(SubscriptionCase, v1::EventFamily, Option<v1::EventFamily>)] =
        match (corpus.venue, corpus.market) {
            (v1::ExiVenue::Bybit, v1::MarketType::Futures) => &[
                (C::Accept, F::Trade, None),
                (C::Depth, F::DepthDelta, None),
                (C::DataFirst, F::DepthDelta, None),
            ],
            (v1::ExiVenue::Okx, v1::MarketType::Spot) => &[
                (C::Dropped, F::Bbo, Some(F::TickerStats)),
                (C::DataFirst, F::Bbo, Some(F::TickerStats)),
            ],
            (v1::ExiVenue::Gateio, v1::MarketType::Spot) => &[
                (C::Repeat, F::Trade, Some(F::Bbo)),
                (C::Unnamed, F::Trade, Some(F::Bbo)),
                (C::Unsubscribe, F::Trade, Some(F::Bbo)),
                (C::AddedAfterReconnect, F::Bbo, Some(F::Trade)),
            ],
            (v1::ExiVenue::Mexc, v1::MarketType::Futures) => &[(C::Unattributable, F::Trade, None)],
            _ => &[],
        };
    let trials = cases.iter().map(|&(case, family, neighbour_family)| {
        let corpus = &corpus;
        let input = &input;
        move || async move {
            let mut output = String::new();
            let mut failed = false;
            let subject = |family| {
                let key = corpus
                    .recorded_demand
                    .as_ref()?
                    .iter()
                    .find(|key| key.family() == family)?;
                let frame_family = if family == F::DepthDelta {
                    F::DepthSnapshot
                } else {
                    family
                };
                let (index, topic) = input.subscription_subjects.get(&(frame_family as i32))?;
                Some((key.clone(), *index, topic.clone()))
            };
            let Some((target, index, mut topic)) = subject(family) else {
                emit!(&mut output, "      subscription {case:?}: not judged; no recorded demand and retained source subject");
                return Ok((output, false));
            };
            let mut frames = vec![index];
            if family == F::DepthDelta {
                let Some((delta, _)) = input.subscription_subjects.get(&(F::DepthDelta as i32)) else {
                    emit!(
                        &mut output,
                        "      subscription {case:?}: not judged; no retained depth delta"
                    );
                    return Ok((output, false));
                };
                frames.push(*delta);
            }
            let neighbour = if let Some(family) = neighbour_family {
                let Some((key, index, _)) = subject(family) else {
                    emit!(
                        &mut output,
                        "      subscription {case:?}: not judged; no retained neighbour"
                    );
                    return Ok((output, false));
                };
                frames.push(index);
                Some(key)
            } else if case == C::Unattributable {
                // Two futures instruments share one reply family. Their identities
                // come from the retained catalog; only the captured one has data.
                let mut neighbour = None;
                for body in &corpus.catalogs {
                    let catalog: serde_json::Value = serde_json::from_slice(body)?;
                    for row in catalog["data"].as_array().into_iter().flatten() {
                        if row["quoteCoin"] != "USDT" || row["state"] != 0 {
                            continue;
                        }
                        let Some(base) = row["baseCoin"].as_str() else {
                            continue;
                        };
                        let symbol = format!("{base}USDT");
                        if target
                            .instrument
                            .as_ref()
                            .is_some_and(|instrument| instrument.venue_symbol != symbol)
                        {
                            let mut key = target.clone();
                            key.instrument = Some(v1::InstrumentIdentity {
                                instrument_id: exi_contract::format_instrument_id(
                                    corpus.venue,
                                    corpus.market,
                                    &symbol,
                                ),
                                venue: corpus.venue as i32,
                                market_type: corpus.market as i32,
                                venue_symbol: symbol,
                            });
                            neighbour = Some(key);
                            break;
                        }
                    }
                    if neighbour.is_some() {
                        break;
                    }
                }
                if neighbour.is_none() {
                    emit!(&mut output, "      subscription {case:?}: not judged; retained catalog has no second futures instrument");
                    return Ok((output, false));
                }
                topic = "sub.deal".to_owned();
                neighbour
            } else {
                None
            };
            let trial = SubscriptionTrial {
                case,
                target,
                neighbour,
                topic,
                frames,
            };
            let requested: Vec<_> = std::iter::once(trial.target.clone())
                .chain(trial.neighbour.clone())
                .collect();
            let name = format!("subscription {case:?}");
            match collect(
                exi,
                corpus,
                &name,
                input,
                &requested,
                Some(&trial),
            )
            .await
            {
                Ok(mut collected) => {
                    let observed = observe(&collected.items)?;
                    let findings = findings(
                        &observed,
                        &BTreeSet::new(),
                        tokens,
                        false,
                        false,
                        &BTreeSet::new(),
                        Some((&trial, &collected)),
                    );
                    collected.supervised.failed = !findings.is_empty();
                    failed |= collected.supervised.failed;
                    emit!(
                        &mut output,
                        "      {name}: {} stages, {} events, {} findings",
                        collected.checkpoints.len(),
                        observed.events.len(),
                        findings.len()
                    );
                    for (rule, detail) in findings {
                        emit!(&mut output, "      [{rule}] {detail}");
                    }
                }
                Err(error) => {
                    emit!(&mut output, "      ERROR {name}: {error}");
                    failed = true;
                }
            }
            Ok::<_, Box<dyn Error>>((output, failed))
        }
    });
    // Each trial runs on its own thread, so synchronous work in one trial
    // does not hold up another trial's reads.
    thread::scope(|scope| {
        let trials: Vec<_> = trials
            .map(|trial| {
                scope.spawn(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("a subscription trial runtime");
                    runtime.block_on(trial()).map_err(|error| error.to_string())
                })
            })
            .collect();
        for trial in trials {
            let (lines, failed) = trial.join().expect("a subscription trial thread")?;
            output.push_str(&lines);
            controls_failed |= failed;
        }
        Ok::<_, String>(())
    })?;
    let failed = !failures.is_empty() || controls_failed;
    Ok((output, failed))
}

/// Catalog routes EXI reads for the captured scope that the capture did not
/// retain, when the frames state contract counts. EXI forms one catalog from
/// every route and needs it to convert those counts; the replay serves only
/// retained bytes, so with a route missing the capture cannot be judged.
fn unretained_catalogs(
    corpus: &Corpus,
    views: &[FrameView],
) -> Result<Vec<String>, Box<dyn Error>> {
    if !matches!(corpus.kind, CorpusKind::Versioned | CorpusKind::VersionedV2) {
        return Ok(Vec::new());
    }
    facts::for_venue(corpus.venue).ok_or("capture has no independent frame reader")?;
    let contract_counts = views
        .iter()
        .any(|view| view.json && !view.facts.quantities.is_empty());
    if !contract_counts {
        return Ok(Vec::new());
    }
    let manifest: evidence::CaptureManifest = toml::from_str(&std::fs::read_to_string(
        corpus.directory.join("manifest.toml"),
    )?)?;
    let target = |url: &url::Url| {
        format!(
            "{}{}",
            url.path(),
            url.query()
                .map(|query| format!("?{query}"))
                .unwrap_or_default()
        )
    };
    let mut retained = BTreeSet::new();
    for response in &manifest.catalogs {
        if (200..300).contains(&response.status) {
            retained.insert(target(&url::Url::parse(&response.requested_url)?));
        }
    }
    let catalog = exi_venues::venue_registry::declaration(corpus.venue)
        .market(corpus.market)
        .ok_or("captured market is not declared for its venue")?
        .catalog;
    let adapter =
        exi_venues::venue_registry::venue(corpus.venue).ok_or("captured venue has no adapter")?;
    let mut base = url::Url::parse("http://127.0.0.1:1/")?;
    base.set_path(catalog.path);
    base.set_query(catalog.query);
    let mut requested = vec![target(&base)];
    for path in adapter.additional_catalog_paths(corpus.market) {
        let mut url = base.clone();
        url.set_path(path);
        url.set_query(None);
        requested.push(target(&url));
    }
    for url in adapter.additional_catalog_urls(corpus.market, &base) {
        requested.push(target(&url));
    }
    Ok(requested
        .into_iter()
        .filter(|route| !retained.contains(route))
        .collect())
}

fn gate_funding_instruments(
    corpus: &Corpus,
) -> Result<(v1::InstrumentIdentity, Option<v1::InstrumentIdentity>), Box<dyn Error>> {
    let adapter =
        exi_venues::venue_registry::venue(v1::ExiVenue::Gateio).ok_or("Gate is not registered")?;
    let catalog_bodies = corpus
        .catalogs
        .iter()
        .map(Vec::as_slice)
        .collect::<Vec<_>>();
    let catalog = adapter.decode_catalog(
        v1::MarketType::Futures,
        &catalog_bodies,
        corpus
            .catalog_time
            .clone()
            .ok_or("Gate Futures capture has no catalog time")?,
    )?;
    let perpetual = catalog
        .instruments
        .iter()
        .find_map(|record| {
            record
                .instrument
                .as_ref()
                .filter(|instrument| instrument.venue_symbol == "ETHUSDT")
                .cloned()
        })
        .ok_or("Gate catalog has no ETHUSDT perpetual")?;
    let delivery = catalog.instruments.iter().find_map(|record| {
        record
            .provenance
            .as_ref()
            .is_some_and(|provenance| provenance.expiry_time.is_some())
            .then(|| record.instrument.clone())
            .flatten()
    });
    Ok((perpetual, delivery))
}

async fn history_retention(
    exi: &PathBuf,
    service_corpus: &Corpus,
    perpetual: v1::InstrumentIdentity,
    delivery: Option<v1::InstrumentIdentity>,
) -> Result<String, Box<dyn Error>> {
    let (mut supervised, _, channel) =
        launch(exi, service_corpus, "history-retention", false, None).await?;
    let source = |epoch_value| v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    };
    let funding_request = |instrument| v1::HistoricalFundingRateRequest {
        instrument: Some(instrument),
        start_time: Some(source(1_577_836_800_000)),
        end_time_exclusive: Some(source(1_577_836_860_000)),
        page_size: 1,
        continuation: None,
        demand_class: v1::DemandClass::Ordinary as i32,
    };
    let mut client = v1::catalog_service_client::CatalogServiceClient::new(channel);
    let outside = loop {
        let response = client
            .get_historical_funding_rates(funding_request(perpetual.clone()))
            .await?
            .into_inner();
        // EXI answers the retryable catalog problem until it has read the
        // Gate futures catalog the service corpus serves.
        match response.outcome {
            Some(v1::historical_funding_rate_result::Outcome::Problem(problem))
                if problem.error_id == exi_venues::venue::CATALOG_NOT_DISCOVERED_ERROR_ID =>
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Some(outcome) => break outcome,
            None => return Err("Gate pre-retention funding window returned no outcome".into()),
        }
    };
    let outside = match outside {
        v1::historical_funding_rate_result::Outcome::Problem(problem) => problem,
        v1::historical_funding_rate_result::Outcome::Page(_) => {
            return Err("Gate pre-retention funding window returned a page".into());
        }
    };
    if outside.error_id != 7_642
        || outside.title != "Funding-history window is outside venue retention"
    {
        return Err(format!(
            "Gate pre-retention funding window returned problem {} ({}) detail {:?} with refusal {:?}",
            outside.error_id, outside.title, outside.detail, outside.historical_refusal
        )
        .into());
    }
    let refusal = outside
        .historical_refusal
        .as_ref()
        .ok_or("Gate retention problem omitted its structured refusal")?;
    if refusal.reason != v1::HistoricalRefusalReason::OutsideVenueRetention as i32
        || refusal.oldest_retained_time.is_none()
    {
        return Err("Gate retention problem returned the wrong structured refusal".into());
    }
    let unsupported_scope = if let Some(delivery) = delivery {
        let unsupported = client
            .get_historical_funding_rates(funding_request(delivery))
            .await?
            .into_inner();
        let unsupported = match unsupported.outcome {
            Some(v1::historical_funding_rate_result::Outcome::Problem(problem)) => problem,
            Some(v1::historical_funding_rate_result::Outcome::Page(_)) => {
                return Err("Gate delivery funding scope returned a page".into());
            }
            None => return Err("Gate delivery funding scope returned no outcome".into()),
        };
        if unsupported.error_id != 7_642
            || unsupported.title != "Funding-history scope is not declared"
            || unsupported.historical_refusal.is_some()
        {
            return Err("Gate delivery funding scope returned the wrong service problem".into());
        }
        "delivery scope returned its unsupported problem without a retention reason"
    } else {
        "not judged for unsupported scope; no delivery contract retained"
    };

    supervised.failed = false;
    drop(supervised);
    Ok(format!(
        "history retention: {unsupported_scope}; perpetual pre-retention window returned OUTSIDE_VENUE_RETENTION"
    ))
}

pub fn run(exi: PathBuf, root: PathBuf) -> Result<bool, Box<dyn Error>> {
    if !exi.is_file() {
        return Err("--exi must name the built unmodified EXI binary".into());
    }
    let concurrency = replay_concurrency()?;
    let directories = if root.join("manifest.toml").is_file() {
        vec![root]
    } else {
        let (directories, structural) = evidence::discover(&root)?;
        if !structural.is_empty() {
            return Err(structural.join("; ").into());
        }
        directories
    };
    enum Task {
        Ready(String, bool),
        Run(Corpus, Box<CaptureInput>),
    }
    let mut tasks = Vec::new();
    let mut selected = BTreeSet::new();
    let mut history_corpora = Vec::new();
    let mut history_service_corpus = None;
    let mut reseed_corpus = None;
    let mut okx_recovery_corpus = None;
    for directory in directories {
        let corpus = evidence::read(&directory)?;
        selected.insert(corpus.venue as i32);
        let gate_history = corpus.venue == v1::ExiVenue::Gateio
            && corpus.market == v1::MarketType::Futures
            && corpus.kind != CorpusKind::RestSupplement
            && corpus.catalog_time.is_some()
            && !corpus.catalogs.is_empty();
        if gate_history {
            let (perpetual, delivery) = gate_funding_instruments(&corpus)?;
            history_corpora.push((directory.clone(), perpetual, delivery));
        }
        if corpus.kind == CorpusKind::RestSupplement {
            tasks.push(Task::Ready(
                format!(
                    "{:<20} binary: not judged; retained input is a REST supplement\n",
                    corpus.name()
                ),
                false,
            ));
            continue;
        }
        let (views, skipped): (Vec<_>, Vec<_>) = corpus
            .frames
            .iter()
            .map(|frame| read_view(&corpus, &frame.payload))
            .unzip();
        let expected = demand(&corpus, &views);
        if expected.is_empty() {
            tasks.push(Task::Ready(
                format!(
                    "{:<20} binary: not judged; capture states no addressable Trade/BBO demand\n",
                    corpus.name()
                ),
                false,
            ));
            continue;
        }
        if let Some(unavailable) = capture_input_unavailable(&views) {
            tasks.push(Task::Ready(
                format!(
                    "{:<20} binary: not judged; {}\n      not judged: requested feed admission, consumer delivery, values, connected epochs and composite leakage\n      controls: not judged; no runnable subject without the required raw input\n",
                    corpus.name(),
                    unavailable.detail()
                ),
                false,
            ));
            continue;
        }
        let unretained = unretained_catalogs(&corpus, &views)?;
        if gate_history && unretained.is_empty() {
            history_service_corpus.get_or_insert(directory.clone());
        }
        if corpus.venue == v1::ExiVenue::Kraken
            && corpus.market == v1::MarketType::Futures
            && unretained.is_empty()
            && crate::reseed::book_frames(&corpus).is_some()
        {
            reseed_corpus.get_or_insert(directory.clone());
        }
        if corpus.venue == v1::ExiVenue::Okx
            && unretained.is_empty()
            && crate::okx_recovery::book_frames(&corpus).is_some()
        {
            okx_recovery_corpus.get_or_insert(directory.clone());
        }
        if !unretained.is_empty() {
            tasks.push(Task::Ready(
                format!(
                    "{:<20} binary: not judged; the capture lacks catalog responses this EXI requests: {}\n      not judged: requested feed admission, consumer delivery, values, connected epochs and composite leakage\n      controls: not judged; no runnable subject without the required raw input\n",
                    corpus.name(),
                    unretained.join(", ")
                ),
                false,
            ));
            continue;
        }
        let retained_skip = ruled_skip_inputs(&corpus, skipped.iter(), &expected)
            .map_err(|error| error.to_string());
        let non_json = views.iter().any(|view| !view.json);
        let mut subscription_subjects = BTreeMap::new();
        for (index, view) in views.iter().enumerate() {
            if let Some(topic) = &view.facts.topic {
                for family in &view.facts.families {
                    subscription_subjects
                        .entry(*family as i32)
                        .or_insert_with(|| (index, topic.clone()));
                }
            }
        }
        let mut tokens = FrameTokens::default();
        for mut view in views {
            tokens.decimals.append(&mut view.tokens.decimals);
            tokens.decimal_keys.extend(view.tokens.decimal_keys);
            tokens.strings.extend(view.tokens.strings);
            tokens.identities.extend(view.tokens.identities);
            tokens.instants_ns.extend(view.tokens.instants_ns);
        }
        tasks.push(Task::Run(
            corpus,
            Box::new(CaptureInput {
                expected,
                tokens,
                non_json,
                skipped,
                retained_skip,
                subscription_subjects,
            }),
        ));
    }
    let total = tasks.len();
    let mut ready = BTreeMap::new();
    let mut queue = VecDeque::new();
    for (index, task) in tasks.into_iter().enumerate() {
        match task {
            Task::Ready(message, failed) => {
                ready.insert(index, (message, failed));
            }
            Task::Run(corpus, input) => queue.push_back((index, corpus, *input)),
        }
    }
    let queue = Arc::new(Mutex::new(queue));
    let (sender, receiver) = mpsc::channel::<(usize, Result<(String, bool), String>)>();
    let mut workers = Vec::new();
    for _ in 0..concurrency {
        let queue = Arc::clone(&queue);
        let sender = sender.clone();
        let exi = exi.clone();
        workers.push(thread::Builder::new().spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a replay worker runtime");
            loop {
                let next = queue.lock().expect("the replay queue").pop_front();
                let Some((index, corpus, input)) = next else {
                    break;
                };
                let name = corpus.name().to_owned();
                let result = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    runtime.block_on(one(&exi, corpus, input))
                })) {
                    Ok(result) => result.map_err(|error| format!("{name} binary: {error}")),
                    Err(panic) => {
                        let detail = panic
                            .downcast_ref::<String>()
                            .map(String::as_str)
                            .or_else(|| panic.downcast_ref::<&str>().copied())
                            .unwrap_or("non-string panic payload");
                        Err(format!("{name} binary: worker panicked: {detail}"))
                    }
                };
                if sender.send((index, result)).is_err() {
                    break;
                }
            }
        })?);
    }
    drop(sender);
    let mut failed = false;
    let mut next = 0;
    loop {
        while let Some((message, failed_here)) = ready.remove(&next) {
            print!("{message}");
            failed |= failed_here;
            next += 1;
        }
        if next >= total {
            break;
        }
        let Ok((index, result)) = receiver.recv() else {
            break;
        };
        match result {
            Ok((message, failed_here)) => {
                ready.insert(index, (message, failed_here));
            }
            Err(message) => {
                ready.insert(index, (format!("      ERROR {message}\n"), true));
            }
        }
    }
    for worker in workers {
        if worker.join().is_err() {
            failed = true;
        }
    }
    for (message, failed_here) in ready.into_values() {
        print!("{message}");
        failed |= failed_here;
    }
    let history_service_corpus = history_service_corpus
        .map(|directory| evidence::read(&directory))
        .transpose()?;
    for (directory, perpetual, delivery) in history_corpora {
        let corpus = evidence::read(&directory)?;
        let name = corpus.name();
        let service_corpus = history_service_corpus
            .as_ref()
            .ok_or("Gate history service has no catalog-complete Gate Futures capture")?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        match runtime.block_on(history_retention(&exi, service_corpus, perpetual, delivery)) {
            Ok(message) => println!("{name} {message}"),
            Err(error) => {
                println!("{name} history retention: ERROR {error}");
                failed = true;
            }
        }
    }
    match reseed_corpus {
        Some(directory) => {
            let corpus = evidence::read(&directory)?;
            let name = corpus.name();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            match runtime.block_on(crate::reseed::run(&exi, &corpus)) {
                Ok(message) => println!("{name} handover reseed: {message}"),
                Err(error) => {
                    println!("{name} handover reseed: ERROR {error}");
                    failed = true;
                }
            }
        }
        None => println!("handover reseed: not judged; no Kraken futures book capture selected"),
    }
    match okx_recovery_corpus {
        Some(directory) => {
            let corpus = evidence::read(&directory)?;
            let name = corpus.name();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            match runtime.block_on(crate::okx_recovery::run(&exi, &corpus)) {
                Ok(message) => println!("{name} okx book recovery: {message}"),
                Err(error) => {
                    println!("{name} okx book recovery: ERROR {error}");
                    failed = true;
                }
            }
        }
        None => println!("okx book recovery: not judged; no OKX books capture selected"),
    }
    for declaration in exi_venues::venue_registry::declarations() {
        if !selected.contains(&(declaration.venue as i32)) {
            println!(
                "{} binary: not judged; no raw capture selected",
                exi_contract::venue_label(declaration.venue)
            );
        }
    }
    Ok(failed)
}
