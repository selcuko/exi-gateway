//! EXI's rollout handshake transfers public feeds through bounded overlap.
//!
//! For each feed a subscriber asks for, the successor subscribes to the same
//! feed on the predecessor and relays its items unchanged, while its own venue
//! connection runs and is compared with them. When the predecessor's stream
//! ends, a joined feed continues after the last relayed event. The successor
//! drops its own copies up to that event and publishes a `CONTINUOUS` status
//! naming the predecessor's namespace. An unjoinable feed reports a gap.

use crate::demand::DemandManager;
use crate::market_hub::MarketStreamHub;
use crate::{SequencedMarketEvent, UnsequencedMarketEvent};
use exi_contract::v1;
use exi_venues::venue::continuity::venue_key_prefix;
use prost::Message;
use serde::Deserialize;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio_stream::StreamExt;
use tonic::metadata::MetadataValue;
use tonic::transport::Endpoint;

pub(crate) const RELAY_CLIENT_ID: &str = "exi-successor";
/// Bounds the predecessor's answer to one relay request: its connection and
/// its admission of every requested feed.
const RELAY_ADMISSION_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const ROLLOUT_HANDSHAKE_ERROR_ID: u32 = 7_636;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RolloutHandshakePlan {
    pub predecessor_endpoint: String,
    pub strict: Option<crate::market_hub::strict::Plan>,
}

#[derive(Debug, Error)]
pub enum RolloutHandshakePlanError {
    #[error("rollout handshake plan {path} is unreadable: {source}")]
    Unreadable {
        path: String,
        source: std::io::Error,
    },
    #[error("rollout handshake plan {path} is invalid: {detail}")]
    Invalid { path: String, detail: String },
}

impl RolloutHandshakePlan {
    /// The plan of a successor start. An absent file is an ordinary start.
    pub fn load(path: &Path) -> Result<Option<Self>, RolloutHandshakePlanError> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(source) => {
                return Err(RolloutHandshakePlanError::Unreadable {
                    path: path.display().to_string(),
                    source,
                })
            }
        };
        let invalid = |detail: String| RolloutHandshakePlanError::Invalid {
            path: path.display().to_string(),
            detail,
        };
        let plan: Self =
            serde_json::from_slice(&bytes).map_err(|error| invalid(error.to_string()))?;
        Endpoint::from_shared(plan.predecessor_endpoint.clone())
            .map_err(|error| invalid(format!("predecessor_endpoint: {error}")))?;
        Ok(Some(plan))
    }
}

/// The predecessor this process succeeds, until its stream ends.
pub struct Predecessor {
    endpoint: String,
    gone: AtomicBool,
    strict: bool,
    committed: tokio::sync::watch::Sender<bool>,
}

impl Predecessor {
    #[must_use]
    pub fn new(plan: RolloutHandshakePlan) -> Arc<Self> {
        Arc::new(Self {
            endpoint: plan.predecessor_endpoint,
            gone: AtomicBool::new(false),
            strict: plan.strict.is_some(),
            committed: tokio::sync::watch::channel(false).0,
        })
    }

    pub(crate) fn committed(&self) {
        self.gone.store(true, Ordering::SeqCst);
        self.committed.send_replace(true);
    }

    /// Until the predecessor's stream ends this process still relays.
    pub(crate) fn is_gone(&self) -> bool {
        self.gone.load(Ordering::SeqCst)
    }

    /// Relay these demanded feeds from the predecessor, returning once it has
    /// answered for each of them. A feed it refuses is this process's own from
    /// the start. Without an answer the stream must not open: the consumer
    /// would receive this process's events while it still reads the
    /// predecessor's.
    pub(crate) async fn relay(
        self: &Arc<Self>,
        hub: &MarketStreamHub,
        demand: &Arc<DemandManager>,
        demand_class: i32,
        demands: &[v1::FeedDemand],
    ) -> Result<Option<impl std::future::Future<Output = ()> + Send + 'static>, tonic::Status> {
        if self.gone.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let demanded = demands
            .iter()
            .filter_map(|demand| demand.feed_key.clone())
            .collect::<Vec<_>>();
        let feeds = hub
            .begin_relay_checked(&demanded, self.strict)
            .map_err(|error| tonic::Status::internal(error.to_string()))?;
        if feeds.is_empty() {
            return Ok(None);
        }
        let request = v1::MarketStreamRequest {
            consumer: RELAY_CLIENT_ID.to_owned(),
            demand_class,
            feeds: demands
                .iter()
                .filter(|demand| {
                    demand
                        .feed_key
                        .as_ref()
                        .is_some_and(|key| feeds.contains(key))
                })
                .map(relay_demand)
                .collect(),
        };
        let opened =
            tokio::time::timeout(RELAY_ADMISSION_TIMEOUT, self.open(request, feeds.len())).await;
        if self.strict && !matches!(&opened, Ok(Ok((_, refused))) if refused.is_empty()) {
            return Err(tonic::Status::unavailable(
                "strict rollout requires full predecessor admission",
            ));
        }
        let (stream, refused) = match opened {
            Ok(Ok(opened)) => opened,
            Ok(Err(RelayOpenError::Unreachable(detail))) => {
                tracing::warn!(endpoint = %self.endpoint, %detail, "predecessor EXI is unreachable; this process serves its own feeds");
                self.gone.store(true, Ordering::SeqCst);
                hand_over(hub, demand, &feeds).map_err(tonic::Status::internal)?;
                return Ok(None);
            }
            Ok(Err(RelayOpenError::Refused(status))) => {
                hand_over(hub, demand, &feeds).map_err(tonic::Status::internal)?;
                return Err(tonic::Status::unavailable(format!(
                    "the predecessor EXI refused the relay: {}",
                    status.message()
                )));
            }
            Err(_) => {
                hand_over(hub, demand, &feeds).map_err(tonic::Status::internal)?;
                return Err(tonic::Status::unavailable(
                    "the predecessor EXI did not answer the relay in time",
                ));
            }
        };
        hand_over(hub, demand, &refused).map_err(tonic::Status::internal)?;
        let relayed = feeds
            .into_iter()
            .filter(|feed| !refused.contains(feed))
            .collect::<Vec<_>>();
        hub.relay_admitted(&relayed)
            .map_err(|error| tonic::Status::internal(error.to_string()))?;
        tracing::info!(endpoint = %self.endpoint, feeds = relayed.len(), refused = refused.len(), "relaying feeds from the predecessor EXI");
        let predecessor = Arc::clone(self);
        let hub = hub.clone();
        let demand = Arc::clone(demand);
        // The caller registers the subscriber before polling a single relay item.
        Ok(Some(async move {
            predecessor.pump(hub, demand, stream, relayed).await
        }))
    }

    async fn open(
        &self,
        request: v1::MarketStreamRequest,
        feeds: usize,
    ) -> Result<(tonic::Streaming<v1::MarketStreamItem>, Vec<v1::FeedKey>), RelayOpenError> {
        let mut expected = request
            .feeds
            .iter()
            .filter_map(|demand| demand.feed_key.as_ref())
            .cloned()
            .collect::<std::collections::HashSet<_>>();
        let channel = Endpoint::from_shared(self.endpoint.clone())
            .map_err(|error| RelayOpenError::Unreachable(error.to_string()))?
            .connect()
            .await
            .map_err(|error| RelayOpenError::Unreachable(error.to_string()))?;
        let mut request = tonic::Request::new(request);
        request.metadata_mut().insert(
            "x-exi-client-id",
            MetadataValue::from_static(RELAY_CLIENT_ID),
        );
        let mut stream = v1::market_data_service_client::MarketDataServiceClient::new(channel)
            .stream_market_data(request)
            .await
            .map_err(RelayOpenError::Refused)?
            .into_inner();
        let mut refused = Vec::new();
        let mut answered = 0;
        while answered < feeds {
            let item = stream
                .message()
                .await
                .map_err(RelayOpenError::Refused)?
                .ok_or_else(|| {
                    RelayOpenError::Refused(tonic::Status::unavailable(
                        "relay ended before admission",
                    ))
                })?;
            let Some(v1::market_stream_item::Item::Admission(admission)) = item.item else {
                return Err(RelayOpenError::Refused(tonic::Status::data_loss(
                    "relay item before admission",
                )));
            };
            if !admission
                .feed_key
                .as_ref()
                .is_some_and(|key| expected.remove(key))
            {
                return Err(RelayOpenError::Refused(tonic::Status::data_loss(
                    "unexpected predecessor admission",
                )));
            }
            answered += 1;
            if admission.disposition != v1::FeedAdmissionDisposition::Admitted as i32 {
                refused.extend(admission.feed_key);
            }
        }
        Ok((stream, refused))
    }

    /// Relay every item until the predecessor's stream ends, then hand every
    /// relayed feed over to this process's own connection.
    async fn pump(
        self: Arc<Self>,
        hub: MarketStreamHub,
        demand: Arc<DemandManager>,
        mut stream: tonic::Streaming<v1::MarketStreamItem>,
        feeds: Vec<v1::FeedKey>,
    ) {
        let mut committed = self.committed.subscribe();
        let end = loop {
            let next = tokio::select! {
                biased;
                _ = committed.wait_for(|done| *done) => return,
                next = stream.next() => next,
            };
            match next {
                Some(Ok(item)) => {
                    if let Err(error) = hub.relay_item(item) {
                        break format!("relay publication failed: {error}");
                    }
                }
                Some(Err(status)) => break status.message().to_owned(),
                None => break "the predecessor ended the stream".to_owned(),
            }
        };
        if self.strict && hub.relay_lost() {
            return;
        }
        self.gone.store(true, Ordering::SeqCst);
        tracing::info!(endpoint = %self.endpoint, feeds = feeds.len(), %end, "predecessor relay ended; handing feeds over");
        if let Err(error) = hand_over(&hub, &demand, &feeds) {
            tracing::error!(%error, "handing relayed feeds over failed");
        }
    }
}

enum RelayOpenError {
    /// No connection: the predecessor is gone.
    Unreachable(String),
    Refused(tonic::Status),
}

/// Hand these feeds over, then ask for a fresh venue snapshot of each depth
/// book a consumer cannot carry across connections by its venue sequence. The
/// handover drops the snapshot this process's connection sent while it
/// relayed, and such a consumer cannot continue the predecessor's book without
/// a snapshot of this connection.
fn hand_over(
    hub: &MarketStreamHub,
    demand: &DemandManager,
    feeds: &[v1::FeedKey],
) -> Result<(), String> {
    hub.end_relay(feeds).map_err(|error| error.to_string())?;
    for feed in feeds {
        if feed.family == v1::EventFamily::DepthDelta as i32 && needs_seed(feed) {
            demand
                .request_feed_resync(feed)
                .map_err(|error| error.to_string())?;
        }
    }
    Ok(())
}

pub(crate) fn needs_seed(feed: &v1::FeedKey) -> bool {
    venue_market(feed).is_some_and(|(venue, market)| {
        !exi_contract::public_depth_book_joins_across_connections(venue, market)
    })
}

/// The outcome of one feed's handover, published by the hub.
#[derive(Debug)]
pub(crate) enum Handover {
    /// The feed continues the predecessor's namespace with nothing missing.
    Continuous {
        rollout_handshake: v1::FeedSuccession,
        connection_epoch: u64,
        drafts: Vec<UnsequencedMarketEvent>,
    },
    /// The two streams could not be joined; the consumer sees a gap. `status`
    /// is the own connection's, when it is down.
    Reset {
        connection_epoch: Option<u64>,
        status: Option<v1::MarketStreamItem>,
        drafts: Vec<UnsequencedMarketEvent>,
        reason: GapReason,
    },
    /// Nothing was relayed: the feed is this process's own from now on.
    Released {
        status: Option<v1::MarketStreamItem>,
        drafts: Vec<UnsequencedMarketEvent>,
    },
}

/// Why a feed handed over with a gap, for the successor's log.
#[derive(Debug)]
pub(crate) struct GapReason {
    pub(crate) cause: &'static str,
    /// Relayed events since the own stream came up that it never carried.
    pub(crate) unmatched_relayed: usize,
    pub(crate) last_unmatched_order: Option<u64>,
    pub(crate) first_own_order: Option<u64>,
}

struct Pending {
    key: Vec<u8>,
    /// A native identifier locates a candidate. Its payload must agree too.
    identity_len: usize,
    order: Option<u64>,
    /// The venue sequence this event's chain names as the one before it.
    follows: Option<u64>,
    /// The last venue sequence this event carries.
    sequence: Option<u64>,
    bytes: usize,
    /// Observed before the current own connection. Old copies can still
    /// cancel each other but cannot establish a new overlap.
    before_own_live: bool,
}

/// One feed between its relayed and its own events.
pub(crate) struct FeedHandover {
    /// Explicitly demanded, rather than carried only as a delta's paired snapshot.
    pub(crate) demanded: bool,
    /// A snapshot whose key has no cadence can rely on this demanded delta.
    pub(crate) anchor_delta: Option<v1::FeedKey>,
    pub(crate) relay_admitted: bool,
    relay_continuous: bool,
    relay_ended: bool,
    predecessor: Option<v1::FeedSequenceNamespace>,
    after_feed_sequence: Option<u64>,
    relay_epoch: Option<u64>,
    relay_interrupted: bool,
    last_rule: Option<Rule>,
    pub(crate) relay_sequence: Option<u64>,
    trade_group: Option<u64>,
    trade_without_id: bool,
    frozen: bool,
    last_relayed_order: Option<u64>,
    /// The own connection reported itself continuous or published an event.
    own_live: bool,
    own_published: bool,
    /// Relayed events not yet seen in the own stream.
    relayed: VecDeque<Pending>,
    /// Own events not yet seen in the relay, after the last match.
    own: VecDeque<(Pending, UnsequencedMarketEvent)>,
    aligned: bool,
    /// Own events missing from the relay inside a proved overlap. Retain
    /// them for a forced reset under the same byte limit as the pending tail.
    skipped: Vec<UnsequencedMarketEvent>,
    bytes: usize,
    byte_limit: usize,
    failure: Option<&'static str>,
    /// The own connection reported a gap since the last match.
    own_disrupted: bool,
    own_epoch: Option<u64>,
    own_status: Option<v1::MarketStreamItem>,
}

impl FeedHandover {
    pub(crate) fn new(
        byte_limit: usize,
        demanded: bool,
        anchor_delta: Option<v1::FeedKey>,
    ) -> Self {
        Self {
            demanded,
            anchor_delta,
            relay_admitted: false,
            relay_continuous: false,
            relay_ended: false,
            predecessor: None,
            after_feed_sequence: None,
            relay_epoch: None,
            relay_interrupted: false,
            last_rule: None,
            relay_sequence: None,
            trade_group: None,
            trade_without_id: false,
            frozen: false,
            last_relayed_order: None,
            own_live: false,
            own_published: false,
            relayed: VecDeque::new(),
            own: VecDeque::new(),
            aligned: false,
            skipped: Vec::new(),
            bytes: 0,
            byte_limit,
            failure: None,
            own_disrupted: false,
            own_epoch: None,
            own_status: None,
        }
    }

    pub(crate) fn relaying(&self) -> bool {
        !self.relay_ended
    }

    fn blocker(&self) -> Option<&'static str> {
        if !self.relay_admitted {
            Some("the predecessor has not admitted the relay")
        } else if self.failure.is_some() {
            self.failure
        } else if self.own_epoch.is_none() {
            Some("the own connection has not reported")
        } else if self.own_down() {
            Some("the own connection is down")
        } else if self.own_disrupted || self.own.front().is_some_and(|(own, _)| own.before_own_live)
        {
            Some("the own stream has not recovered from a gap")
        } else {
            None
        }
    }

    /// A match proves overlap even if the relay is temporarily ahead.
    /// The final cut still has to account for the exact tail.
    fn awaiting_overlap(&self) -> bool {
        (!self.aligned || !self.own.is_empty())
            && self.unmatched().is_some()
            && !self.own_continues_relay()
    }

    fn unmatched(&self) -> Option<&Pending> {
        self.relayed.back().filter(|event| !event.before_own_live)
    }

    fn own_continues_relay(&self) -> bool {
        matches!(
            (self.own.front().and_then(|(own, _)| own.follows), self.unmatched().and_then(|event| event.sequence)),
            (Some(follows), Some(last)) if follows == last
        )
    }

    /// Current acquisition, not proof that the feed can join without a gap.
    pub(crate) fn is_ready(&self) -> bool {
        self.own_published && self.blocker().is_none() && !self.awaiting_overlap()
    }

    pub(crate) fn relay_is_continuous(&self) -> bool {
        self.relay_admitted && self.relaying() && self.relay_continuous && self.failure.is_none()
    }

    pub(crate) fn own_connection_is_continuous(&self) -> bool {
        !self.own_disrupted
            && matches!(
                self.own_status.as_ref().and_then(|item| item.item.as_ref()),
                Some(v1::market_stream_item::Item::Connection(connection))
                    if connection.state == v1::FeedConnectionState::Connected as i32
                        && connection.continuity == v1::FeedContinuityState::Continuous as i32
            )
    }

    /// A quiet feed has a live own connection but has not published an event.
    /// A pending connection or observed disruption blocks predecessor retirement.
    pub(crate) fn is_quiet(&self) -> bool {
        !self.own_published
            && self.blocker().is_none()
            && self.own_live
            && self.unmatched().is_none()
    }

    /// Explain a demanded feed that prevented predecessor retirement.
    pub(crate) fn readiness_blocker(&self) -> &'static str {
        if let Some(reason) = self.blocker() {
            reason
        } else if self.awaiting_overlap() {
            "the own stream has not established overlap with the relay"
        } else {
            "the own stream has not become live"
        }
    }

    /// The own connection is live again, first or after a disruption, such
    /// as a book anchored by a new snapshot. Its stream is complete from now
    /// on, and what was relayed before reached the consumer already.
    fn own_came_up(&mut self) {
        if !self.own_live || self.own_disrupted {
            self.own_live = true;
            self.own_disrupted = false;
            for relayed in &mut self.relayed {
                relayed.before_own_live = true;
            }
        }
    }

    pub(crate) fn fail_relay(&mut self) {
        self.failure = Some("the predecessor relay ended before commit");
    }

    pub(crate) fn freeze(&mut self, frozen: bool) {
        self.frozen = frozen;
        if !frozen && matches!(self.last_rule, Some(Rule::State)) {
            self.retain_own(|_| false);
        }
    }

    pub(crate) fn epochs(&self) -> (Option<u64>, Option<u64>) {
        (self.relay_epoch, self.own_epoch)
    }

    pub(crate) fn cursor(&self) -> Option<u64> {
        self.after_feed_sequence
    }

    pub(crate) fn pending_bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn suffix(&self) -> impl Iterator<Item = &v1::NormalizedMarketEvent> {
        self.own.iter().map(|(_, draft)| draft.contract())
    }

    pub(crate) fn snapshot_ready(&self, predecessor: &str) -> bool {
        self.is_ready()
            && !self.relay_interrupted
            && self.predecessor.as_ref().is_none_or(|n| {
                n.producer
                    .as_ref()
                    .is_some_and(|p| p.instance_id == predecessor)
            })
    }

    pub(crate) fn can_freeze(&self, predecessor: &str) -> bool {
        self.is_ready()
            && !self.relay_interrupted
            && self.after_feed_sequence.is_some()
            && self
                .predecessor
                .as_ref()
                .and_then(|n| n.producer.as_ref())
                .is_some_and(|p| p.instance_id == predecessor)
            && !self.trade_without_id
            && match self.last_rule {
                Some(Rule::Matched) => self.aligned || self.own_continues_relay(),
                Some(Rule::Independent) => self.last_relayed_order.is_some(),
                Some(Rule::State) | None => false,
            }
    }

    pub(crate) fn at_boundary(&self) -> bool {
        self.blocker().is_none()
            && (self.relayed.is_empty() || self.own_continues_relay())
            && self.trade_group.is_none_or(|group| {
                self.own
                    .front()
                    .is_some_and(|(event, _)| event.sequence.is_some_and(|next| next > group))
            })
    }

    /// Compare the retained backup against the candidate suffix without
    /// advancing the frozen predecessor cursor.
    pub(crate) fn backup_matches(
        &self,
        event: &SequencedMarketEvent,
        index: usize,
    ) -> Option<bool> {
        match Rule::of(event.message(), event.feed_key()) {
            Rule::Independent => return Some(true),
            Rule::State => return Some(false),
            Rule::Matched => {}
        }
        let (candidate, _) = self.own.get(index)?;
        let shares = shares_sequence(event.feed_key());
        let key = venue_key(event.message(), event.feed_key(), shares);
        let incoming = Pending::of(event.message(), key, shares, event.encoded_len());
        Some(candidate.key == incoming.key)
    }

    /// The predecessor now relays this feed. Own events before this point
    /// reached the consumer from the predecessor directly.
    pub(crate) fn relay_admitted(&mut self) {
        self.relay_admitted = true;
        self.retain_own(|_| false);
    }

    fn observe_relay_epoch(&mut self, epoch: u64) {
        self.relay_interrupted |= self
            .relay_epoch
            .replace(epoch)
            .is_some_and(|old| old != epoch);
    }

    pub(crate) fn relayed_status(
        &mut self,
        namespace: &v1::FeedSequenceNamespace,
        item: &v1::MarketStreamItem,
    ) {
        if self.predecessor.get_or_insert_with(|| namespace.clone()) != namespace {
            self.failure = Some("the relay changed producer");
        }
        if let Some(v1::market_stream_item::Item::Connection(connection)) = item.item.as_ref() {
            self.observe_relay_epoch(connection.connection_epoch);
        }
        self.relay_continuous = matches!(
            item.item.as_ref(),
            Some(v1::market_stream_item::Item::Connection(connection))
                if connection.state == v1::FeedConnectionState::Connected as i32
                    && connection.continuity == v1::FeedContinuityState::Continuous as i32
        );
        self.relay_interrupted |= !self.relay_continuous;
    }

    pub(crate) fn relayed_event(&mut self, event: &SequencedMarketEvent) {
        let namespace = self
            .predecessor
            .get_or_insert_with(|| v1::FeedSequenceNamespace {
                producer: Some(event.producer().clone()),
                feed_key: Some(event.feed_key().clone()),
            });
        if namespace.producer.as_ref() != Some(event.producer()) {
            self.failure = Some("the relay changed producer");
        } else if self
            .after_feed_sequence
            .is_some_and(|last| last.checked_add(1) != Some(event.feed_sequence()))
        {
            self.failure = Some("the relay feed sequence is not contiguous");
        }
        self.after_feed_sequence = Some(event.feed_sequence());
        let shares = shares_sequence(event.feed_key());
        let pending = Pending::of(
            event.message(),
            venue_key(event.message(), event.feed_key(), shares),
            shares,
            event.encoded_len(),
        );
        self.last_relayed_order = pending.order.max(self.last_relayed_order);
        self.observe_relay_epoch(event.message().connection_epoch);
        self.relay_interrupted |= event.message().conflation.is_some();
        let rule = Rule::of(event.message(), event.feed_key());
        self.last_rule = Some(rule);
        self.relay_sequence = event.message().source_sequence_last;
        if let Some(v1::normalized_event_payload::Payload::Trade(trade)) = event
            .message()
            .payload
            .as_ref()
            .and_then(|p| p.payload.as_ref())
        {
            self.trade_group = pending.sequence;
            self.trade_without_id |= trade.trade_id.as_deref().is_none_or(str::is_empty);
        }
        match rule {
            Rule::State => self.relay_continuous = true,
            Rule::Independent => {
                let last = self.last_relayed_order;
                self.retain_own(|own| own.order.is_some_and(|order| Some(order) > last));
            }
            Rule::Matched => {
                let position = self
                    .own
                    .iter()
                    .position(|(own, _)| own.same_identity(&pending));
                self.bytes += pending.bytes;
                self.relayed.push_back(pending);
                if let Some(position) = position {
                    self.matched(position, self.relayed.len() - 1);
                }
                self.bound();
            }
        }
    }

    pub(crate) fn own_event(&mut self, draft: UnsequencedMarketEvent) -> Option<Handover> {
        let mut event = draft.into_contract();
        let bytes = event.encoded_len();
        self.observe_epoch(event.connection_epoch);
        self.own_live = true;
        self.own_published = true;
        if !self.relay_admitted {
            return self.finish();
        }
        let feed_key = event
            .feed_key
            .as_ref()
            .expect("decoded event always has a validated feed key");
        let shares = shares_sequence(feed_key);
        let rule = Rule::of(&event, feed_key);
        // The key is built from the draft in place and the draft is restored
        // before it is queued, so an own event's comparison key clones no
        // content.
        let key = venue_key_own(&mut event, shares);
        let pending = Pending::of(&event, key, shares, bytes);
        match rule {
            // An own state taken while the relay ran can be older than the
            // relayed one and would rewind it: a book's delta chain continues
            // without a snapshot, and the relay delivers its own candle updates.
            // One taken after the relay ended is new.
            // A new state is whole, whatever the own stream missed before it.
            Rule::State => {
                self.own_disrupted = false;
                if self.relay_ended || self.frozen {
                    self.keep_own(pending, event);
                    self.bound();
                }
            }
            Rule::Independent => {
                if pending
                    .order
                    .is_some_and(|order| Some(order) > self.last_relayed_order)
                {
                    self.keep_own(pending, event);
                    self.bound();
                }
            }
            Rule::Matched => {
                let position = self
                    .relayed
                    .iter()
                    .position(|relayed| relayed.same_identity(&pending));
                self.keep_own(pending, event);
                if let Some(position) = position {
                    self.matched(self.own.len() - 1, position);
                }
                self.bound();
            }
        }
        self.finish()
    }

    /// Before the first shared point the two subscriptions can start at
    /// different offsets. Inside the overlap a skipped own event is evidence
    /// against succession, even when the next pair agrees.
    fn matched(&mut self, own_position: usize, relay_position: usize) {
        for delivered in self.relayed.drain(..relay_position) {
            self.bytes -= delivered.bytes;
        }
        let relayed = self.relayed.pop_front().expect("matched relay event");
        self.bytes -= relayed.bytes;
        for (own, draft) in self.own.drain(..own_position) {
            if self.aligned {
                self.failure = Some("the relay skipped an own event");
                self.skipped.push(draft);
            } else {
                self.bytes -= own.bytes;
            }
        }
        let (own, draft) = self.own.pop_front().expect("matched own event");
        if own.key == relayed.key {
            self.bytes -= own.bytes;
            if !own.before_own_live && !relayed.before_own_live {
                self.aligned = true;
                self.own_disrupted = false;
            }
        } else {
            self.failure = Some("one venue identity carried different payloads");
            self.skipped.push(draft);
        }
    }

    /// Keep one own event until the relay reaches or ends before it.
    fn keep_own(&mut self, pending: Pending, event: v1::NormalizedMarketEvent) {
        self.bytes += pending.bytes;
        self.own.push_back((
            pending,
            UnsequencedMarketEvent::new(event).expect("an own draft stays a valid draft"),
        ));
    }

    fn interrupt(&mut self) {
        self.own_disrupted = true;
        self.own_live = false;
        self.own_published = false;
        self.aligned = false;
        for (own, _) in &mut self.own {
            own.before_own_live = true;
        }
        for relayed in &mut self.relayed {
            relayed.before_own_live = true;
        }
    }

    fn observe_epoch(&mut self, epoch: u64) {
        if self
            .own_epoch
            .replace(epoch)
            .is_some_and(|old| old != epoch)
        {
            self.interrupt();
        }
    }

    /// Record an own status the consumer does not see before the handover.
    pub(crate) fn own_status(&mut self, item: &v1::MarketStreamItem) -> Option<Handover> {
        match item.item.as_ref() {
            Some(v1::market_stream_item::Item::Connection(connection)) => {
                self.observe_epoch(connection.connection_epoch);
                if connection.state == v1::FeedConnectionState::Connected as i32
                    && connection.continuity == v1::FeedContinuityState::Continuous as i32
                {
                    self.own_came_up();
                } else {
                    self.interrupt();
                }
                self.own_status = Some(item.clone());
            }
            Some(v1::market_stream_item::Item::Gap(gap)) => {
                self.own_epoch = gap.connection_epoch.or(self.own_epoch);
                self.interrupt();
            }
            Some(v1::market_stream_item::Item::Reset(reset)) => {
                self.own_epoch = Some(reset.connection_epoch);
                self.interrupt();
            }
            _ => {}
        }
        self.finish()
    }

    /// `producer` is the predecessor's, learned from any feed it relayed; a
    /// quiet feed that relayed nothing still continues its namespace.
    pub(crate) fn end_relay(
        &mut self,
        feed_key: &v1::FeedKey,
        producer: Option<&v1::ProducerIdentity>,
    ) -> Option<Handover> {
        self.relay_ended = true;
        if self.relay_admitted && self.predecessor.is_none() {
            self.predecessor = producer.map(|producer| v1::FeedSequenceNamespace {
                producer: Some(producer.clone()),
                feed_key: Some(feed_key.clone()),
            });
        }
        self.finish()
    }

    fn finish(&mut self) -> Option<Handover> {
        if !self.relay_ended {
            return None;
        }
        let Some(predecessor) = self.predecessor.clone() else {
            return Some(Handover::Released {
                status: self.own_status.take(),
                drafts: self.take_own(),
            });
        };
        // Events relayed before the own connection came up need no copy.
        let unmatched = self.unmatched();
        let own_passed_relay = matches!(
            (self.own.back().and_then(|(own, _)| own.order), unmatched.and_then(|relayed| relayed.order)),
            (Some(own), Some(relayed)) if own > relayed
        );
        let own_down = self.own_down();
        if let Some(connection_epoch) = self.own_epoch {
            if (unmatched.is_none() || self.own_continues_relay())
                && self.own_published
                && self.blocker().is_none()
            {
                return Some(Handover::Continuous {
                    rollout_handshake: v1::FeedSuccession {
                        predecessor: Some(predecessor),
                        after_feed_sequence: self.after_feed_sequence,
                    },
                    connection_epoch,
                    drafts: self.take_own(),
                });
            }
        }
        let unmatched_relayed = self
            .relayed
            .iter()
            .filter(|relayed| !relayed.before_own_live)
            .count();
        let reason = GapReason {
            cause: if let Some(reason) = self.blocker() {
                reason
            } else if own_passed_relay {
                "own stream passed the last relayed event without matching it"
            } else {
                "own stream has not joined the last relayed event"
            },
            unmatched_relayed,
            last_unmatched_order: unmatched.and_then(|relayed| relayed.order),
            first_own_order: self.own.front().and_then(|(own, _)| own.order),
        };
        Some(Handover::Reset {
            connection_epoch: self.own_epoch,
            status: self.own_status.take().filter(|_| own_down),
            drafts: self.take_own(),
            reason,
        })
    }

    /// The own connection last reported itself not connected: it cannot reach
    /// the relayed events, and the consumer must learn its state.
    fn own_down(&self) -> bool {
        matches!(
            self.own_status.as_ref().and_then(|item| item.item.as_ref()),
            Some(v1::market_stream_item::Item::Connection(connection))
                if connection.state != v1::FeedConnectionState::Connected as i32
        )
    }

    fn retain_own(&mut self, keep: impl Fn(&Pending) -> bool) {
        let mut bytes = self.bytes;
        self.own.retain(|(own, _)| {
            let kept = keep(own);
            if !kept {
                bytes -= own.bytes;
            }
            kept
        });
        self.bytes = bytes;
    }

    /// Past the byte limit the two streams cannot be joined; the feed hands
    /// over with a reset and keeps only the facts a handover needs.
    fn bound(&mut self) {
        if self.bytes > self.byte_limit {
            self.failure = Some("buffers passed the subscriber byte limit");
            self.relayed.clear();
            self.own.clear();
            self.skipped.clear();
            self.bytes = 0;
        }
    }

    fn take_own(&mut self) -> Vec<UnsequencedMarketEvent> {
        self.bytes = 0;
        self.relayed.clear();
        let mut drafts = std::mem::take(&mut self.skipped);
        drafts.extend(self.own.drain(..).map(|(_, draft)| draft));
        drafts
    }
}

impl Pending {
    fn same_identity(&self, other: &Self) -> bool {
        self.key[..self.identity_len] == other.key[..other.identity_len]
    }

    fn of(event: &v1::NormalizedMarketEvent, mut key: Vec<u8>, shares: bool, bytes: usize) -> Self {
        let identity_len = key.len();
        if matches!(key.first(), Some(b't' | b's' | b'k')) {
            if let Some(payload) = &event.payload {
                payload
                    .encode(&mut key)
                    .expect("encoding into a Vec cannot fail");
            }
        }
        if let Some((open, close)) = candle_times(event) {
            // A candle is placed by its open, not by the trade ids it carries,
            // and the next candle opens a millisecond after it closes.
            return Self {
                key,
                identity_len,
                order: Some(open),
                follows: open.checked_sub(NANOS_PER_MILLI),
                sequence: close,
                bytes,
                before_own_live: false,
            };
        }
        Self {
            key,
            identity_len,
            order: venue_order(event, shares),
            // Several trades can share a sequence. Its successor cannot
            // prove the last trade of the preceding group was delivered.
            follows: event
                .source_sequence_previous
                .or_else(|| {
                    event
                        .source_sequence_first
                        .and_then(|first| first.checked_sub(1))
                })
                .filter(|_| {
                    shares
                        && !matches!(
                            event.payload.as_ref().and_then(|p| p.payload.as_ref()),
                            Some(v1::normalized_event_payload::Payload::Trade(_))
                        )
                }),
            sequence: event.source_sequence_last.filter(|_| shares),
            bytes,
            before_own_live: false,
        }
    }
}

/// How a feed's relayed and own events are joined.
#[derive(Clone, Copy)]
enum Rule {
    /// A state the next one replaces: a depth snapshot, whose delta chain
    /// carries the book across the handover, or an unfinished candle, whose
    /// updates each connection samples at its own moments. Own states before
    /// the handover are not published.
    State,
    /// A REST poll, or a pushed whole value without a venue sequence, which
    /// each process observes at its own moments: own observations newer than
    /// the last relayed one are new facts.
    Independent,
    /// A pushed venue event both processes receive: matched one for one.
    Matched,
}

impl Rule {
    fn of(event: &v1::NormalizedMarketEvent, feed_key: &v1::FeedKey) -> Self {
        let unfinished_candle = matches!(
            event.payload.as_ref().and_then(|payload| payload.payload.as_ref()),
            Some(v1::normalized_event_payload::Payload::Kline(kline)) if kline.is_final != Some(true)
        );
        let family = v1::EventFamily::try_from(feed_key.family).ok();
        let unsequenced_value = (event.source_sequence_last.is_none()
            || !shares_sequence(feed_key))
            && family.is_some_and(exi_contract::independent_observation_family);
        if unfinished_candle || family == Some(v1::EventFamily::DepthSnapshot) {
            Self::State
        } else if event.source_kind == v1::SourceKind::RestPoll as i32 || unsequenced_value {
            Self::Independent
        } else {
            Self::Matched
        }
    }
}

/// The content branch's key: a marker byte and the event's message. One
/// handover compares one feed's events, so the feed key stays out of the
/// comparison bytes and the publish path clones no key to build it.
fn encode_content(event: &mut v1::NormalizedMarketEvent, feed: &v1::FeedKey) -> Vec<u8> {
    let separate = venue_market(feed)
        .and_then(|(venue, _)| exi_venues::venue_registry::venue(venue))
        .is_some_and(|adapter| adapter.separate_send_time(event));
    let sent = separate.then(|| event.source_timestamps.remove(0));
    let mut key = Vec::with_capacity(1 + event.encoded_len());
    // A send time alone cannot match another frame's engine time.
    key.push(if separate { b'e' } else { b'c' });
    event
        .encode(&mut key)
        .expect("encoding into a Vec cannot fail");
    if let Some(time) = sent {
        event.source_timestamps.insert(0, time);
    }
    key
}

/// The venue key of an event another EXI published.
fn venue_key(event: &v1::NormalizedMarketEvent, feed: &v1::FeedKey, shares: bool) -> Vec<u8> {
    if let Some(key) = venue_key_prefix(event, shares) {
        return key;
    }
    let mut content = v1::NormalizedMarketEvent {
        source_kind: event.source_kind,
        source_channel: event.source_channel,
        source_sequence_first: shares.then_some(event.source_sequence_first).flatten(),
        source_sequence_last: shares.then_some(event.source_sequence_last).flatten(),
        source_sequence_previous: shares.then_some(event.source_sequence_previous).flatten(),
        source_timestamps: event.source_timestamps.clone(),
        payload: event.payload.clone(),
        ..v1::NormalizedMarketEvent::default()
    };
    encode_content(&mut content, feed)
}

/// The fields the content comparison drops. An own event is restored from
/// them, so its draft is queued exactly as it arrived.
struct Assigned {
    feed_key: Option<v1::FeedKey>,
    connection_epoch: u64,
    receive_timestamp: Option<v1::Timestamp>,
    source_sequence_first: Option<u64>,
    source_sequence_last: Option<u64>,
    source_sequence_previous: Option<u64>,
}

/// The venue key of the successor's own event. The event is owned here, so
/// the comparison's dropped fields are cleared in place and restored instead
/// of cloning the whole message to clear a copy.
fn venue_key_own(event: &mut v1::NormalizedMarketEvent, shares: bool) -> Vec<u8> {
    if let Some(key) = venue_key_prefix(event, shares) {
        return key;
    }
    let saved = Assigned {
        feed_key: event.feed_key.take(),
        connection_epoch: std::mem::take(&mut event.connection_epoch),
        receive_timestamp: event.receive_timestamp.take(),
        source_sequence_first: event.source_sequence_first,
        source_sequence_last: event.source_sequence_last,
        source_sequence_previous: event.source_sequence_previous,
    };
    if !shares {
        event.source_sequence_first = None;
        event.source_sequence_last = None;
        event.source_sequence_previous = None;
    }
    let key = encode_content(event, saved.feed_key.as_ref().expect("validated own feed"));
    event.feed_key = saved.feed_key;
    event.connection_epoch = saved.connection_epoch;
    event.receive_timestamp = saved.receive_timestamp;
    event.source_sequence_first = saved.source_sequence_first;
    event.source_sequence_last = saved.source_sequence_last;
    event.source_sequence_previous = saved.source_sequence_previous;
    key
}

/// Venue order: the venue's sequence, or else its latest stated time.
fn venue_order(event: &v1::NormalizedMarketEvent, shares: bool) -> Option<u64> {
    event.source_sequence_last.filter(|_| shares).or_else(|| {
        event
            .source_timestamps
            .iter()
            .filter_map(timestamp_nanos)
            .max()
    })
}

/// Whether another connection's copy of the event carries the same venue
/// sequence. Only an instrument sequence is shared; another connection can
/// number an event differently from the number this connection assigns.
fn shares_sequence(feed_key: &v1::FeedKey) -> bool {
    venue_market(feed_key).is_none_or(|(venue, market)| {
        exi_contract::public_depth_sequence_scope(venue, market)
            == exi_contract::DepthSequenceScope::InstrumentSequence
    })
}

/// The venue and market a feed names.
fn venue_market(feed_key: &v1::FeedKey) -> Option<(v1::ExiVenue, v1::MarketType)> {
    let instrument = feed_key.instrument.as_ref()?;
    Some((
        v1::ExiVenue::try_from(instrument.venue).ok()?,
        v1::MarketType::try_from(instrument.market_type).ok()?,
    ))
}

const NANOS_PER_MILLI: u64 = 1_000_000;

/// A Kline's open and, when stated, close, in nanoseconds.
fn candle_times(event: &v1::NormalizedMarketEvent) -> Option<(u64, Option<u64>)> {
    match event
        .payload
        .as_ref()
        .and_then(|payload| payload.payload.as_ref())
    {
        Some(v1::normalized_event_payload::Payload::Kline(kline)) => Some((
            kline.open_time.as_ref().and_then(timestamp_nanos)?,
            kline.close_time.as_ref().and_then(timestamp_nanos),
        )),
        _ => None,
    }
}

fn timestamp_nanos(timestamp: &v1::Timestamp) -> Option<u64> {
    let scale: i64 = match v1::TimeUnit::try_from(timestamp.unit).ok()? {
        v1::TimeUnit::Nanoseconds => 1,
        v1::TimeUnit::Microseconds => 1_000,
        v1::TimeUnit::Milliseconds => 1_000_000,
        v1::TimeUnit::Seconds => 1_000_000_000,
        v1::TimeUnit::Unspecified => return None,
    };
    u64::try_from(timestamp.epoch_value.checked_mul(scale)?).ok()
}

/// The problem a reset handover reports on the successor's namespace.
pub(crate) fn unjoined_problem() -> v1::Problem {
    v1::Problem {
        error_id: ROLLOUT_HANDSHAKE_ERROR_ID,
        category: v1::ProblemCategory::Upstream as i32,
        title: "successor could not join the predecessor's stream".to_owned(),
        detail: "this feed's events from the replaced EXI and from this EXI did not line up; events between them may be missing".to_owned(),
        retry_disposition: v1::RetryDisposition::Retryable as i32,
        ..Default::default()
    }
}

/// The demand this process relays for one consumer demand: every value, not
/// conflated, and without an open-span candle, which the successor answers
/// for its own consumers.
fn relay_demand(demand: &v1::FeedDemand) -> v1::FeedDemand {
    v1::FeedDemand {
        conflatable: false,
        open_span_candle: false,
        ..demand.clone()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::demand::{AdmittedFeed, DemandClass, StreamAdmission};
    use crate::market_hub::{HubSubscription, MarketStreamLimits};

    /// The predecessor relays every value and answers no open span: the
    /// successor reads the open span for its own consumers.
    #[test]
    fn a_relayed_demand_asks_for_every_value_and_no_open_span() {
        let demand = v1::FeedDemand {
            feed_key: Some(feed_key()),
            conflatable: true,
            refresh_interval: Some(v1::Duration {
                duration_value: 5,
                unit: v1::TimeUnit::Seconds as i32,
            }),
            open_span_candle: true,
        };
        assert_eq!(
            relay_demand(&demand),
            v1::FeedDemand {
                conflatable: false,
                open_span_candle: false,
                ..demand
            }
        );
    }

    fn timestamp(value: i64) -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: value,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        }
    }

    fn decimal(value: u8) -> v1::ExactDecimal {
        v1::ExactDecimal {
            unscaled: vec![value],
            scale: 0,
        }
    }

    fn feed_key() -> v1::FeedKey {
        v1::FeedKey {
            instrument: Some(v1::InstrumentIdentity {
                instrument_id: "BTCUSDT".to_owned(),
                venue_symbol: "BTC-USDT".to_owned(),
                venue: v1::ExiVenue::Binance as i32,
                market_type: v1::MarketType::Spot as i32,
            }),
            family: v1::EventFamily::Bbo as i32,
            parameters: None,
        }
    }

    /// An own draft of a family whose comparison key encodes its content.
    fn own_draft() -> v1::NormalizedMarketEvent {
        v1::NormalizedMarketEvent {
            identity: None,
            feed_key: Some(feed_key()),
            conflation: None,
            source_kind: v1::SourceKind::Websocket as i32,
            source_channel: Some(v1::SourceChannel::BookTicker as i32),
            connection_epoch: 9,
            source_sequence_first: Some(4),
            source_sequence_last: Some(6),
            source_sequence_previous: Some(3),
            source_timestamps: vec![timestamp(1)],
            receive_timestamp: Some(timestamp(2)),
            payload: Some(v1::NormalizedEventPayload {
                payload: Some(v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
                    bid_price: Some(decimal(1)),
                    bid_quantity: Some(decimal(2)),
                    ask_price: Some(decimal(3)),
                    ask_quantity: Some(decimal(4)),
                })),
            }),
        }
    }

    /// The own side clears the assigned fields in place; the relayed side
    /// clears them on a copy. Both must build one comparison key, and the own
    /// draft must be queued exactly as it arrived.
    #[test]
    fn own_venue_key_matches_the_relayed_form_and_restores_the_draft() {
        for shares_sequence in [false, true] {
            let mut event = own_draft();
            let arrived = event.clone();
            let own = venue_key_own(&mut event, shares_sequence);
            assert_eq!(event, arrived, "an own draft is restored after its key");
            assert_eq!(
                own,
                venue_key(&arrived, &feed_key(), shares_sequence),
                "both sides build one comparison key"
            );
        }
    }

    /// A trade's id is the whole comparison key, so that branch must leave
    /// the own draft untouched.
    #[test]
    fn a_trade_id_key_leaves_the_own_draft_alone() {
        let mut event = own_draft();
        event.payload = Some(v1::NormalizedEventPayload {
            payload: Some(v1::normalized_event_payload::Payload::Trade(
                v1::TradePayload {
                    price: Some(decimal(1)),
                    quantity: Some(decimal(2)),
                    side: v1::MarketSide::Buy as i32,
                    trade_id: Some("42".to_owned()),
                },
            )),
        });
        let arrived = event.clone();
        let own = venue_key_own(&mut event, false);
        assert_eq!(event, arrived, "an own draft is restored after its key");
        assert_eq!(own.first(), Some(&b't'));
        assert_eq!(own, venue_key(&arrived, &feed_key(), false));
    }

    pub(crate) fn kraken_futures_delta() -> v1::FeedKey {
        exi_contract::parse_feed_id(
            "feed://kraken/futures/PFETHUSD/depth_delta?depth_extent=native_full",
        )
        .expect("a canonical Kraken futures delta feed")
    }

    pub(crate) fn binance_spot_delta() -> v1::FeedKey {
        exi_contract::parse_feed_id("feed://binance/spot/BTCUSDT/depth_delta?depth_levels=1000")
            .expect("a canonical Binance spot delta feed")
    }

    /// One depth update of `feed` as a connection reports it: one bid level at
    /// the venue's last price and the connection's own number.
    pub(crate) fn depth_delta(
        feed: &v1::FeedKey,
        seq: u64,
        quantity: u8,
    ) -> v1::NormalizedMarketEvent {
        let kraken = feed
            .instrument
            .as_ref()
            .is_some_and(|instrument| instrument.venue == v1::ExiVenue::Kraken as i32);
        v1::NormalizedMarketEvent {
            identity: None,
            feed_key: Some(feed.clone()),
            conflation: None,
            source_kind: v1::SourceKind::Websocket as i32,
            // Kraken's futures book states its channel; Binance's depth stream
            // states none.
            source_channel: kraken.then_some(v1::SourceChannel::KrakenFuturesBook as i32),
            connection_epoch: 1,
            source_sequence_first: Some(seq),
            source_sequence_last: Some(seq),
            source_sequence_previous: Some(seq - 1),
            source_timestamps: vec![timestamp(1_800_000_000_000)],
            receive_timestamp: Some(v1::Timestamp {
                epoch_value: 1_800_000_000_001,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            }),
            payload: Some(v1::NormalizedEventPayload {
                payload: Some(v1::normalized_event_payload::Payload::DepthDelta(
                    v1::DepthDeltaPayload {
                        bid_levels: vec![v1::DepthLevel {
                            price: Some(decimal(5)),
                            quantity: Some(decimal(quantity)),
                            source_sequence: None,
                        }],
                        ask_levels: Vec::new(),
                    },
                )),
            }),
        }
    }

    /// The predecessor's copy of one event, numbered in its own namespace.
    pub(crate) fn relayed_depth(
        producer: &str,
        feed_sequence: u64,
        mut event: v1::NormalizedMarketEvent,
    ) -> v1::MarketStreamItem {
        event.identity = Some(v1::EventIdentity {
            producer: Some(v1::ProducerIdentity {
                instance_id: producer.to_owned(),
            }),
            feed_sequence,
        });
        v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Event(Box::new(event))),
        }
    }

    fn relay(handover: &mut FeedHandover, seq: u64, event: v1::NormalizedMarketEvent) {
        let Some(v1::market_stream_item::Item::Event(event)) =
            relayed_depth("predecessor", seq, event).item
        else {
            unreachable!()
        };
        handover.relayed_event(&SequencedMarketEvent::relayed(*event).unwrap());
    }

    fn own(handover: &mut FeedHandover, event: v1::NormalizedMarketEvent) {
        assert!(handover
            .own_event(UnsequencedMarketEvent::new(event).unwrap())
            .is_none());
    }

    #[test]
    fn a_later_match_cannot_erase_a_missing_or_conflicting_update() {
        let feed = binance_spot_delta();
        for relay_first in [true, false] {
            for conflict in [true, false] {
                let mut h = FeedHandover::new(4096, true, None);
                h.relay_admitted();
                relay(&mut h, 1, depth_delta(&feed, 7, 1));
                own(&mut h, depth_delta(&feed, 7, 1));
                assert!(h.is_ready());
                if relay_first {
                    if conflict {
                        relay(&mut h, 2, depth_delta(&feed, 8, 3));
                    }
                    relay(&mut h, 2 + u64::from(conflict), depth_delta(&feed, 9, 4));
                }
                own(&mut h, depth_delta(&feed, 8, 2));
                own(&mut h, depth_delta(&feed, 9, 4));
                if !relay_first {
                    if conflict {
                        relay(&mut h, 2, depth_delta(&feed, 8, 3));
                    }
                    relay(&mut h, 2 + u64::from(conflict), depth_delta(&feed, 9, 4));
                }
                assert!(!h.is_ready(), "a contradiction must block retirement");
                let Some(Handover::Reset { drafts, .. }) = h.end_relay(&feed, None) else {
                    panic!("a forced retirement must report the gap");
                };
                assert_eq!(drafts.len(), 1);
                assert_eq!(drafts[0].contract(), &depth_delta(&feed, 8, 2));
            }
        }
    }

    #[test]
    fn every_ordered_interleaving_releases_only_the_new_tail() {
        let feed = binance_spot_delta();
        // Four predecessor and five successor events, preserving each
        // connection's order. The successor's fifth event is always new.
        for schedule in (0_u16..512).filter(|bits| bits.count_ones() == 4) {
            let mut h = FeedHandover::new(4096, true, None);
            h.relay_admitted();
            let (mut left, mut right) = (1, 1);
            for bit in 0..9 {
                if schedule & (1 << bit) != 0 {
                    relay(&mut h, left, depth_delta(&feed, left + 10, 1));
                    left += 1;
                } else {
                    own(&mut h, depth_delta(&feed, right + 10, 1));
                    right += 1;
                }
            }
            assert!(h.is_ready());
            let Some(Handover::Continuous {
                drafts,
                rollout_handshake,
                ..
            }) = h.end_relay(&feed, None)
            else {
                panic!("ordered overlap must join for {schedule:b}");
            };
            assert_eq!(rollout_handshake.after_feed_sequence, Some(4));
            assert_eq!(drafts.len(), 1);
            assert_eq!(drafts[0].contract(), &depth_delta(&feed, 15, 1));
            assert_eq!(h.bytes, 0);
        }
    }

    #[test]
    fn trade_identity_requires_equal_economics_and_cannot_bridge_by_sequence() {
        let feed = exi_contract::parse_feed_id("feed://binance/spot/BTCUSDT/trade").unwrap();
        let trade = |id: Option<&str>, seq, quantity| {
            let mut event = depth_delta(&feed, seq, 1);
            event.payload = Some(v1::NormalizedEventPayload {
                payload: Some(v1::normalized_event_payload::Payload::Trade(
                    v1::TradePayload {
                        trade_id: id.map(str::to_owned),
                        price: Some(decimal(2)),
                        quantity: Some(decimal(quantity)),
                        side: v1::MarketSide::Buy as i32,
                    },
                )),
            });
            event
        };
        let mut group = FeedHandover::new(4096, true, None);
        group.relay_admitted();
        relay(&mut group, 1, trade(Some("41"), 8, 1));
        own(&mut group, trade(Some("41"), 8, 1));
        assert!(group.can_freeze("predecessor"));
        assert!(!group.at_boundary());
        own(&mut group, trade(Some("42"), 8, 1));
        own(&mut group, trade(Some("43"), 9, 1));
        assert!(!group.at_boundary());
        relay(&mut group, 2, trade(Some("42"), 8, 1));
        assert!(group.at_boundary());

        for (left, right) in [
            (trade(Some("42"), 8, 1), trade(Some("42"), 8, 2)),
            (trade(Some("42"), 8, 1), trade(Some("43"), 9, 1)),
            (trade(None, 8, 1), trade(None, 8, 2)),
        ] {
            let mut h = FeedHandover::new(4096, true, None);
            h.relay_admitted();
            relay(&mut h, 19, left);
            own(&mut h, right.clone());
            assert!(!h.is_ready());
            let Some(Handover::Reset { drafts, .. }) = h.end_relay(&feed, None) else {
                panic!("unproved trade overlap");
            };
            assert_eq!(drafts.len(), 1);
            assert_eq!(drafts[0].contract(), &right);
        }
    }

    #[test]
    fn stale_copies_do_not_repair_an_interrupted_stream() {
        let feed = binance_spot_delta();
        let mut h = FeedHandover::new(4096, true, None);
        h.relay_admitted();
        own(&mut h, depth_delta(&feed, 7, 1));
        h.own_status(&v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Gap(v1::FeedGap::default())),
        });
        relay(&mut h, 19, depth_delta(&feed, 7, 1));
        own(&mut h, depth_delta(&feed, 8, 2));
        assert!(!h.is_ready());
        relay(&mut h, 20, depth_delta(&feed, 8, 2));
        assert!(h.is_ready());
        assert!(matches!(
            h.end_relay(&feed, None),
            Some(Handover::Continuous { .. })
        ));
    }

    #[test]
    fn a_busy_relay_requires_overlap_and_dense_delivery() {
        let feed = binance_spot_delta();
        for next in [18, 19, 20, 21] {
            let mut h = FeedHandover::new(4096, true, None);
            h.relay_admitted();
            h.own_status(&v1::MarketStreamItem {
                item: Some(v1::market_stream_item::Item::Connection(
                    v1::FeedConnectionStatus {
                        connection_epoch: 1,
                        continuity: v1::FeedContinuityState::Continuous as i32,
                        state: v1::FeedConnectionState::Connected as i32,
                        ..Default::default()
                    },
                )),
            });
            assert!(h.is_quiet());
            relay(&mut h, 19, depth_delta(&feed, 7, 1));
            assert!(!h.is_quiet());
            assert!(!h.is_ready());
            own(&mut h, depth_delta(&feed, 7, 1));
            assert!(h.is_ready());
            relay(&mut h, next, depth_delta(&feed, 8, 2));
            own(&mut h, depth_delta(&feed, 8, 2));
            assert_eq!(h.is_ready(), next == 20);
            assert_eq!(
                matches!(h.end_relay(&feed, None), Some(Handover::Continuous { .. })),
                next == 20
            );
        }
    }

    #[test]
    fn a_down_connection_cannot_claim_a_continuous_cut() {
        let feed = binance_spot_delta();
        let mut h = FeedHandover::new(4096, true, None);
        h.relay_admitted();
        relay(&mut h, 1, depth_delta(&feed, 7, 1));
        own(&mut h, depth_delta(&feed, 7, 1));
        h.own_status(&v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Connection(
                v1::FeedConnectionStatus {
                    connection_epoch: 1,
                    continuity: v1::FeedContinuityState::Continuous as i32,
                    state: v1::FeedConnectionState::Disconnected as i32,
                    ..Default::default()
                },
            )),
        });
        assert!(!h.is_ready() && !h.is_quiet());
        assert!(matches!(
            h.end_relay(&feed, None),
            Some(Handover::Reset {
                status: Some(_),
                ..
            })
        ));
    }

    #[test]
    fn overflow_blocks_retirement() {
        let feed = binance_spot_delta();
        let mut h = FeedHandover::new(1, true, None);
        h.relay_admitted();
        own(&mut h, depth_delta(&feed, 7, 1));
        assert!(!h.is_ready());
        assert!(!h.is_quiet());
    }

    #[test]
    fn level2_matches_engine_time_and_changes_across_envelopes() {
        let feed = exi_contract::parse_feed_id(
            "feed://coinbase/spot/BTCUSD/depth_delta?depth_extent=native_full",
        )
        .unwrap();
        let update = |seq, sent, engine, quantity| {
            let mut event = depth_delta(&feed, seq, quantity);
            event.source_channel = Some(v1::SourceChannel::CoinbaseLevel2 as i32);
            event.source_sequence_previous = None;
            event.source_timestamps = vec![timestamp(sent), timestamp(engine)];
            event
        };
        for (engine, quantity, joins) in [(10, 2, true), (9, 2, false), (10, 3, false)] {
            let mut h = FeedHandover::new(4096, true, None);
            h.relay_admitted();
            relay(&mut h, 71, update(8, 12, 10, 2));
            own(&mut h, update(52, 14, engine, quantity));
            assert_eq!(h.is_ready(), joins);
            let next = update(60, 19, 17, 4);
            own(&mut h, next.clone());
            if joins {
                let Some(Handover::Continuous {
                    drafts,
                    rollout_handshake,
                    ..
                }) = h.end_relay(&feed, None)
                else {
                    panic!("the same update joins");
                };
                assert_eq!(rollout_handshake.after_feed_sequence, Some(71));
                assert_eq!(drafts.len(), 1);
                assert_eq!(drafts[0].contract(), &next);
            } else {
                assert!(matches!(
                    h.end_relay(&feed, None),
                    Some(Handover::Reset { .. })
                ));
            }
        }
    }

    /// A consumer of one depth delta feed, a hub relaying it from the
    /// predecessor, and the demand that owns the stream.
    pub(crate) fn relaying_consumer(
        venue: v1::ExiVenue,
        feed: &v1::FeedKey,
    ) -> (MarketStreamHub, Arc<DemandManager>, HubSubscription) {
        let demand = Arc::new(DemandManager::new([venue]));
        let admitted = vec![AdmittedFeed {
            feed_key: feed.clone(),
            conflatable: false,
            refresh_interval: None,
            open_span_candle: false,
        }];
        let interest = demand
            .open_stream(DemandClass::Ordinary, &admitted)
            .expect("the stream opens");
        let hub = MarketStreamHub::new(
            v1::ProducerIdentity {
                instance_id: "successor".to_owned(),
            },
            MarketStreamLimits::new(256, 1 << 20),
        )
        .expect("the hub starts");
        let subscription = hub
            .subscribe(
                "handover-consumer".to_owned(),
                StreamAdmission {
                    results: Vec::new(),
                    feeds: admitted,
                },
                interest,
            )
            .expect("the consumer subscribes");
        hub.begin_relay(std::slice::from_ref(feed))
            .expect("the relay begins");
        hub.relay_admitted(std::slice::from_ref(feed))
            .expect("the predecessor admits the relay");
        (hub, demand, subscription)
    }

    /// Everything the consumer's stream holds now.
    pub(crate) fn drain(subscription: &mut HubSubscription) -> Vec<v1::MarketStreamItem> {
        use futures_util::Stream;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        let waker = futures_util::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        let mut items = Vec::new();
        loop {
            match Pin::new(&mut *subscription).poll_next(&mut context) {
                Poll::Ready(Some(Ok(delivery))) => items.push(delivery.into_owned_item()),
                Poll::Ready(Some(Err(status))) => {
                    panic!("the consumer's stream failed: {status}")
                }
                Poll::Ready(None) | Poll::Pending => break,
            }
        }
        items
    }

    fn pending_resyncs(demand: &DemandManager, venue: v1::ExiVenue) -> Vec<v1::FeedKey> {
        demand
            .pending_book_resyncs(venue)
            .expect("the demand reads")
            .into_iter()
            .flat_map(|request| request.feeds)
            .collect()
    }

    /// A book whose venue numbers each connection on its own cannot carry the
    /// predecessor's chain into the successor's connection. The handover ends
    /// with a gap, and the successor must still ask for a fresh snapshot so the
    /// consumer's book seeds from the successor's own connection.
    #[test]
    fn a_gapped_book_handover_asks_for_a_fresh_snapshot() {
        let feed = kraken_futures_delta();
        let (hub, demand, mut subscription) = relaying_consumer(v1::ExiVenue::Kraken, &feed);
        drain(&mut subscription);
        hub.relay_item(relayed_depth("predecessor", 1, depth_delta(&feed, 7, 1)))
            .expect("the predecessor's update is relayed");
        let held = hub
            .publish(UnsequencedMarketEvent::new(depth_delta(&feed, 7, 2)).expect("a valid draft"))
            .expect("the own update is taken");
        assert!(held.is_none(), "the handover holds the own update");
        hand_over(&hub, &demand, std::slice::from_ref(&feed)).expect("the feeds hand over");
        let items = drain(&mut subscription);
        assert!(
            items.iter().any(|item| matches!(
                item.item.as_ref(),
                Some(v1::market_stream_item::Item::Gap(gap))
                    if gap.cause == v1::FeedGapCause::ConnectionReplaced as i32
                        && gap.recovery == v1::FeedGapRecovery::ResetFromSnapshot as i32
            )),
            "the unjoined book hands over with a gap: {items:?}"
        );
        assert_eq!(
            pending_resyncs(&demand, v1::ExiVenue::Kraken),
            vec![feed],
            "the gapped handover asks for a fresh snapshot"
        );
    }

    /// A joined handover names the predecessor's namespace, but such a book
    /// still cannot carry its chain across connections: the successor asks for
    /// a fresh snapshot here too, so the outcome does not decide the reseed.
    #[test]
    fn a_joined_book_handover_asks_for_a_fresh_snapshot() {
        let feed = kraken_futures_delta();
        let (hub, demand, mut subscription) = relaying_consumer(v1::ExiVenue::Kraken, &feed);
        drain(&mut subscription);
        hub.relay_item(relayed_depth("predecessor", 1, depth_delta(&feed, 7, 1)))
            .expect("the predecessor's update is relayed");
        let held = hub
            .publish(UnsequencedMarketEvent::new(depth_delta(&feed, 7, 1)).expect("a valid draft"))
            .expect("the own update is taken");
        assert!(held.is_none(), "the handover holds the own update");
        hand_over(&hub, &demand, std::slice::from_ref(&feed)).expect("the feeds hand over");
        let items = drain(&mut subscription);
        assert!(
            items.iter().any(|item| matches!(
                item.item.as_ref(),
                Some(v1::market_stream_item::Item::Connection(connection))
                    if connection.succession.is_some()
                        && connection.continuity == v1::FeedContinuityState::Continuous as i32
            )),
            "the handover continues the predecessor's namespace: {items:?}"
        );
        assert_eq!(
            pending_resyncs(&demand, v1::ExiVenue::Kraken),
            vec![feed],
            "the joined book asks for a fresh snapshot too"
        );
    }

    /// A venue that shares one book sequence across connections keeps the
    /// predecessor's chain, so its handover asks for no fresh snapshot.
    #[test]
    fn a_book_that_joins_across_connections_asks_for_no_snapshot() {
        let feed = binance_spot_delta();
        let (hub, demand, mut subscription) = relaying_consumer(v1::ExiVenue::Binance, &feed);
        drain(&mut subscription);
        hub.relay_item(relayed_depth("predecessor", 1, depth_delta(&feed, 7, 1)))
            .expect("the predecessor's update is relayed");
        hand_over(&hub, &demand, std::slice::from_ref(&feed)).expect("the feeds hand over");
        drain(&mut subscription);
        assert!(
            pending_resyncs(&demand, v1::ExiVenue::Binance).is_empty(),
            "a book that joins across connections asks for no snapshot"
        );
    }
}
