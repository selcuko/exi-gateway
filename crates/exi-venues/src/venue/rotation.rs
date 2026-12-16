//! Scheduled renewal trials share the public driver and isolate candidate events.

use super::continuity::Boundary;
use super::public_seam::PublicWsRoute;
use super::public_session::{
    run_session, PublicSessionEvent as Event, SessionFailure, SessionVenue,
};
use super::{RawVenueFrame, VenueFrameDecoder};
use exi_contract::v1;
use futures_util::{future::BoxFuture, stream::FuturesUnordered, StreamExt};
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep_until, Instant};

const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_FRAMES: usize = 8192;

/// Opt in only for routes with attributable acknowledgements, stable trade
/// IDs and inclusive depth ranges. The adapter retains its token, connection
/// and snapshot policies. Both drivers use its ordinary subscription logic.
pub(crate) trait ScheduledSession: SessionVenue + Clone {
    const LIFETIME: Duration;
    const LEAD: Duration;

    fn route(&self) -> PublicWsRoute;
    fn candidate(&self, epoch: u64) -> Self;
    fn subscriptions(&self) -> Vec<String>;
    fn apply(&mut self, command: Self::Command) -> (bool, Vec<String>);
    fn snapshot(
        &self,
        delta: v1::FeedKey,
    ) -> impl std::future::Future<Output = Option<u64>> + Send + 'static;
}

#[derive(Debug, Default)]
pub struct Report {
    pub incumbent_epoch: u64,
    pub candidate_epoch: u64,
    pub incumbent_bytes: usize,
    pub candidate_bytes: usize,
    pub seed_attempts: usize,
    pub demanded: usize,
    pub matched: usize,
    pub seed_completions: usize,
    pub failure: Option<&'static str>,
}

type SessionResult<V> = Result<(), SessionFailure<<V as SessionVenue>::Error>>;

struct Driver<V: SessionVenue> {
    commands: mpsc::Sender<V::Command>,
    events: mpsc::Receiver<Event>,
    run: BoxFuture<'static, SessionResult<V>>,
}

impl<V: SessionVenue> Driver<V> {
    fn new(venue: V) -> Self {
        let (commands, rx) = mpsc::channel(128);
        let (tx, events) = mpsc::channel(1);
        Self {
            commands,
            events,
            run: Box::pin(run_session(venue, rx, tx)),
        }
    }
}

/// Run a trial outside the publishing gateway. The supervisor holds the
/// standalone lease true only while no process succession is in progress.
/// A lost lease cancels the overlap. A slow report reader cannot stall capture.
pub(crate) async fn run_shadow<V: ScheduledSession<Command: Clone>>(
    mut config: V,
    mut commands: mpsc::Receiver<V::Command>,
    events: mpsc::Sender<Event>,
    mut standalone: watch::Receiver<bool>,
    reports: mpsc::Sender<Report>,
) -> SessionResult<V> {
    let Driver {
        commands: tx,
        events: mut input,
        run: incumbent,
    } = Driver::new(config.clone());
    let observe = async {
        let mut armed = None;
        let mut trial: Option<Trial<V>> = None;
        let mut epoch = config.first_connection_epoch();
        let mut acknowledged = HashSet::new();
        let mut lease_open = true;
        let mut commands_open = true;
        let mut pending = None;
        loop {
            tokio::select! {
                () = events.closed() => return Ok(()),
                changed = standalone.changed(), if lease_open => {
                    lease_open = changed.is_ok();
                    if let Some(active) = trial.take() {
                        active.finish(&reports, Some("process succession"));
                    }
                }
                () = async { sleep_until(armed.unwrap()).await }, if armed.is_some() => {
                    let deadline = armed.take().unwrap() + V::LEAD;
                    if lease_open && *standalone.borrow() && Instant::now() < deadline && epoch < u64::MAX {
                        let subscriptions = config.subscriptions();
                        if !subscriptions.is_empty() {
                            trial = Some(Trial::start(config.candidate(epoch + 1), subscriptions, epoch, deadline));
                        }
                    }
                }
                result = async { trial.as_mut().unwrap().step().await }, if trial.is_some() => {
                    if let Err(reason) = result {
                        trial.take().unwrap().finish(&reports, reason);
                    }
                }
                next = async {
                    let permit = tx.reserve().await.ok()?;
                    commands.recv().await.map(|command| (permit, command))
                }, if commands_open => {
                    let Some((permit, command)) = next else {
                        commands_open = false;
                        continue;
                    };
                    let (subscribe, keys) = config.apply(command.clone());
                    if !subscribe {
                        for key in &keys {
                            acknowledged.remove(key);
                        }
                    }
                    if let Some(active) = &mut trial {
                        if let Err(reason) = active.command(command.clone(), subscribe, keys) {
                            trial.take().unwrap().finish(&reports, Some(reason));
                        }
                    }
                    permit.send(command);
                }
                permit = events.reserve(), if pending.is_some() => {
                    let Ok(permit) = permit else { return Ok(()) };
                    permit.send(pending.take().unwrap());
                }
                event = input.recv(), if pending.is_none() => {
                    let Some(event) = event else { return Ok(()) };
                    match &event {
                        Event::Connected { connection_epoch, .. } => {
                            epoch = *connection_epoch;
                            acknowledged.clear();
                            armed = Some(Instant::now() + (V::LIFETIME - V::LEAD));
                        }
                        Event::SubscriptionAcknowledged { topics, .. } => acknowledged.extend(topics.iter().cloned()),
                        Event::ConnectionEnded { .. } => {
                            armed = None;
                            if let Some(active) = trial.take() {
                                let early = Instant::now() < active.deadline;
                                active.finish(&reports, early.then_some("incumbent ended"));
                            }
                        }
                        Event::SubscriptionRefused { .. } | Event::SubscriptionTimedOut { .. } => {
                            armed = None;
                            if let Some(active) = trial.take() {
                                active.finish(&reports, Some("incumbent subscription failed"));
                            }
                        }
                        Event::Frame { .. } => {
                            if let Some(active) = &mut trial {
                                if let Err(reason) = active.frame(&event, Some(&acknowledged)) {
                                    trial.take().unwrap().finish(&reports, Some(reason));
                                }
                            }
                        }
                        _ => {}
                    }
                    pending = Some(event);
                }
            }
        }
    };
    tokio::select! {
        result = incumbent => result,
        result = observe => result,
    }
}

type Seed = BoxFuture<'static, (String, Option<u64>)>;

struct Trial<V: ScheduledSession> {
    config: V,
    decoders: [Box<dyn VenueFrameDecoder>; 2],
    deadline: Instant,
    report: Report,
    driver: Driver<V>,
    feeds: HashMap<String, Boundary>,
    withdrawn: HashSet<String>,
    seeds: FuturesUnordered<Seed>,
    frames: usize,
}

impl<V: ScheduledSession> Trial<V> {
    fn start(config: V, subscriptions: Vec<String>, epoch: u64, deadline: Instant) -> Self {
        let feeds = subscriptions
            .into_iter()
            .map(|key| (key, Boundary::default()))
            .collect();
        let route = config.route();
        let adapter = crate::venue_registry::venue(route.venue).expect("registered session venue");
        Self {
            decoders: std::array::from_fn(|_| adapter.decoder(route.market)),
            driver: Driver::new(config.clone()),
            config,
            deadline,
            feeds,
            seeds: FuturesUnordered::new(),
            report: Report {
                incumbent_epoch: epoch,
                candidate_epoch: epoch + 1,
                ..Report::default()
            },
            withdrawn: HashSet::new(),
            frames: 0,
        }
    }

    fn command(
        &mut self,
        command: V::Command,
        subscribe: bool,
        keys: Vec<String>,
    ) -> Result<(), &'static str> {
        for key in keys {
            if subscribe {
                // A late acknowledgement or seed cannot serve a new generation.
                if self.withdrawn.contains(&key) {
                    return Err("topic readmitted");
                }
                self.feeds.entry(key).or_default();
            } else if self.feeds.remove(&key).is_some() {
                self.withdrawn.insert(key);
            }
        }
        self.driver
            .commands
            .try_send(command)
            .map_err(|_| "candidate command overflow")
    }

    async fn step(&mut self) -> Result<(), Option<&'static str>> {
        tokio::select! {
            biased;
            () = sleep_until(self.deadline) => return Err(None),
            event = self.driver.events.recv() => match event {
                Some(e @ Event::Frame { .. }) => self.frame(&e, None).map_err(Some)?,
                Some(Event::SubscriptionAcknowledged { topics, .. }) => for key in topics {
                    if let Some(feed) = self.feeds.get_mut(&key) {
                        feed.acknowledged = true;
                    }
                },
                Some(Event::SubscriptionRefused { .. } | Event::SubscriptionTimedOut { .. }) => return Err(Some("candidate subscription failed")),
                Some(Event::ConnectionEnded { .. } | Event::RateLimitedClose { .. }) | None => return Err(Some("candidate ended")),
                _ => {}
            },
            Some((key, sequence)) = self.seeds.next(), if !self.seeds.is_empty() => {
                if let Some(feed) = self.feeds.get_mut(&key) {
                    feed.seed = sequence;
                    self.report.seed_completions += usize::from(sequence.is_some());
                }
            }
            _ = &mut self.driver.run => return Err(Some("candidate stopped")),
        }
        Ok(())
    }

    fn finish(mut self, reports: &mpsc::Sender<Report>, failure: Option<&'static str>) {
        self.report.failure = failure;
        self.report.demanded = self.feeds.len();
        if failure.is_none() {
            self.report.matched = self.feeds.values().filter(|b| b.matches()).count();
        }
        let _ = reports.try_send(self.report);
    }

    fn frame(
        &mut self,
        event: &Event,
        incumbent: Option<&HashSet<String>>,
    ) -> Result<(), &'static str> {
        let Event::Frame {
            connection_epoch,
            receive_timestamp,
            payload,
        } = event
        else {
            unreachable!()
        };
        let candidate = incumbent.is_none();
        let bytes = if candidate {
            &mut self.report.candidate_bytes
        } else {
            &mut self.report.incumbent_bytes
        };
        *bytes += payload.len();
        self.frames += 1;
        if self.frames > MAX_FRAMES
            || self.report.incumbent_bytes + self.report.candidate_bytes > MAX_BYTES
        {
            return Err("comparison overflow");
        }
        let route = self.config.route();
        let frame = RawVenueFrame::new(
            route.venue,
            route.market,
            *connection_epoch,
            receive_timestamp,
            payload,
        )
        .map_err(|_| "invalid frame")?;
        let drafts = self.decoders[usize::from(candidate)]
            .decode(frame)
            .map_err(|_| "decode failed")?;
        for draft in drafts {
            let event = draft.into_contract();
            let feed = event.feed_key.as_ref().ok_or("missing feed")?;
            let admission =
                exi_contract::validate_public_feed_parameters(feed).map_err(|_| "invalid feed")?;
            let key = crate::venue_registry::venue(route.venue)
                .ok_or("unknown venue")?
                .topic(&admission, feed)
                .map_err(|_| "unknown topic")?
                .subscription_id();
            let Some(boundary) = self.feeds.get_mut(&key) else {
                continue;
            };
            if !incumbent.map_or(boundary.acknowledged, |keys| keys.contains(&key)) {
                continue;
            }
            if candidate {
                if boundary.candidate.is_empty()
                    && feed.family == v1::EventFamily::DepthDelta as i32
                {
                    self.report.seed_attempts += 1;
                    let read = self.config.snapshot(feed.clone());
                    self.seeds.push(Box::pin(async move { (key, read.await) }));
                }
                boundary.candidate.push(event);
            } else {
                boundary.incumbent.push(event);
            }
        }
        Ok(())
    }
}
