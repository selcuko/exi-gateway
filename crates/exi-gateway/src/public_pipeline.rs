use crate::venue::{RawVenueFrame, RefusalReason, VenueDecodeError, VenueFrameDecoder};
use crate::{
    ExiClockError, MarketStreamError, MarketStreamHub, MarketStreamHubError, PublicSupplementCache,
    PublicSupplementCacheError, SequencedMarketEvent, UnsequencedMarketEvent,
};
use exi_contract::{v1, ContractValidationError, ValidateContract};
use exi_venues::log_throttle::LogThrottle;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use thiserror::Error;

/// The contract's event families, from the lowest to the highest value.
const FAMILY_CELLS: usize = v1::EventFamily::Kline as usize + 1;

#[derive(Debug, Error)]
pub enum PublicFramePipelineError {
    #[error("book publication failed: {0}")]
    Book(Box<tonic::Status>),
    #[error("EXI has no public decoder for {venue:?}/{market_type:?}")]
    UnsupportedScope {
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
    },
    #[error(transparent)]
    Decode(#[from] VenueDecodeError),
    #[error(transparent)]
    SupplementCache(#[from] PublicSupplementCacheError),
    #[error(transparent)]
    Sequence(#[from] MarketStreamError),
    #[error(transparent)]
    Publish(#[from] MarketStreamHubError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

impl From<tonic::Status> for PublicFramePipelineError {
    fn from(status: tonic::Status) -> Self {
        Self::Book(Box::new(status))
    }
}

impl PublicFramePipelineError {
    pub(crate) fn is_shared_dependency_failure(&self) -> bool {
        matches!(
            self,
            Self::Publish(MarketStreamHubError::LockPoisoned)
                | Self::Book(_)
                | Self::Sequence(MarketStreamError::LockPoisoned)
                | Self::SupplementCache(PublicSupplementCacheError::LockPoisoned)
                | Self::Clock(_)
        )
    }
}

pub struct PublicFramePipeline {
    books: Option<Arc<crate::book::BookRuntime>>,
    inputs: Arc<exi_venues::venue_inputs::VenueInputs>,
    decoders: Vec<ScopedDecoder>,
    hub: MarketStreamHub,
    supplement_cache: Arc<PublicSupplementCache>,
}

struct ScopedDecoder {
    venue: v1::ExiVenue,
    market_type: v1::MarketType,
    decoder: Mutex<Box<dyn VenueFrameDecoder>>,
    /// One family's cell counters, built when the scope first counts that
    /// family, so a frame adds to them without the process-wide count lock or
    /// a fresh item label.
    counts: Vec<OnceLock<Arc<exi_venues::venue_inputs::CellCounts>>>,
    /// Venue frames the scope's acquisition lane has finished with.
    frames_applied: AtomicU64,
    /// Frames this scope refused, one counter per bounded reason: raw-frame
    /// validation refusals and decoder refusals alike.
    refusals: [AtomicU64; RefusalReason::COUNT],
    /// The refusal-warning gate owned by this scope alone. It admits one
    /// warning per interval for this venue and market; the admitted warning
    /// carries the triggering refusal's reason, while its suppressed count
    /// totals every refusal this scope suppressed since the previous
    /// admission, whatever reason each carried.
    refusal_log: LogThrottle,
}

impl ScopedDecoder {
    /// Count one refused frame under its bounded reason. The counter is
    /// incremented immediately, in memory, when the refusal is counted.
    /// Prometheus reads the counters only when it scrapes `/metrics`, so a
    /// scrape after the increment sees this refusal and an earlier scrape
    /// does not.
    fn refuse(&self, error: &VenueDecodeError) {
        self.refusals[error.refusal_reason().index()].fetch_add(1, Ordering::Relaxed);
    }

    /// A decoder that panicked mid-frame is replaced by a fresh one, so the
    /// panic is its lane's failure and not every later frame's.
    fn lock(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, Box<dyn VenueFrameDecoder>>, PublicFramePipelineError>
    {
        match self.decoder.lock() {
            Ok(decoder) => Ok(decoder),
            Err(poisoned) => {
                let mut decoder = poisoned.into_inner();
                *decoder = exi_venues::venue_registry::venue(self.venue)
                    .ok_or(PublicFramePipelineError::UnsupportedScope {
                        venue: self.venue,
                        market_type: self.market_type,
                    })?
                    .decoder(self.market_type);
                self.decoder.clear_poison();
                Ok(decoder)
            }
        }
    }
}

impl PublicFramePipeline {
    #[must_use]
    pub fn new(hub: MarketStreamHub, supplement_cache: Arc<PublicSupplementCache>) -> Self {
        Self {
            books: None,
            inputs: Arc::default(),
            decoders: exi_venues::venue_registry::declarations()
                .flat_map(|declaration| {
                    let adapter = exi_venues::venue_registry::venue(declaration.venue)
                        .expect("declared venue has a public implementation");
                    declaration
                        .public_markets()
                        .map(move |market| ScopedDecoder {
                            venue: declaration.venue,
                            market_type: market,
                            decoder: Mutex::new(adapter.decoder(market)),
                            counts: (0..FAMILY_CELLS).map(|_| OnceLock::new()).collect(),
                            frames_applied: AtomicU64::new(0),
                            refusals: std::array::from_fn(|_| AtomicU64::new(0)),
                            refusal_log: LogThrottle::new(30_000),
                        })
                })
                .collect(),
            hub,
            supplement_cache,
        }
    }

    pub(crate) fn with_inputs(
        mut self,
        inputs: Arc<exi_venues::venue_inputs::VenueInputs>,
    ) -> Self {
        self.inputs = inputs;
        self
    }

    pub(crate) fn with_books(mut self, books: Arc<crate::book::BookRuntime>) -> Self {
        self.books = Some(books);
        self
    }

    fn scope(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
    ) -> Result<&ScopedDecoder, PublicFramePipelineError> {
        self.decoders
            .iter()
            .find(|decoder| decoder.venue == venue && decoder.market_type == market_type)
            .ok_or(PublicFramePipelineError::UnsupportedScope { venue, market_type })
    }

    fn decoder(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
    ) -> Result<std::sync::MutexGuard<'_, Box<dyn VenueFrameDecoder>>, PublicFramePipelineError>
    {
        self.scope(venue, market_type)?.lock()
    }

    /// Count one venue frame the scope's lane has finished with. The count
    /// is taken after the frame's publication. It is relaxed, so it orders no
    /// other memory: a reader that needs the frame's items queued reads the
    /// queues in a later scrape, as the replay tier does.
    pub(crate) fn frame_applied(&self, venue: v1::ExiVenue, market_type: v1::MarketType) {
        if let Some(scope) = self
            .decoders
            .iter()
            .find(|decoder| decoder.venue == venue && decoder.market_type == market_type)
        {
            scope.frames_applied.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Each public scope's count of venue frames its lane has finished with.
    pub(crate) fn frames_applied(
        &self,
    ) -> impl Iterator<Item = (v1::ExiVenue, v1::MarketType, u64)> + '_ {
        self.decoders.iter().map(|scope| {
            (
                scope.venue,
                scope.market_type,
                scope.frames_applied.load(Ordering::Relaxed),
            )
        })
    }

    /// Each public scope's count of refused frames per bounded reason.
    pub(crate) fn frame_refusals(
        &self,
    ) -> impl Iterator<Item = (v1::ExiVenue, v1::MarketType, RefusalReason, u64)> + '_ {
        self.decoders.iter().flat_map(|scope| {
            RefusalReason::ALL.into_iter().map(move |reason| {
                (
                    scope.venue,
                    scope.market_type,
                    reason,
                    scope.refusals[reason.index()].load(Ordering::Relaxed),
                )
            })
        })
    }

    /// Whether the refusal warning for this scope may be emitted now, and,
    /// when it may, how many refusals of this scope the line stands for.
    /// The count covers every refusal this scope suppressed since its last
    /// admitted warning, whatever reason each carried; the caller logs the
    /// triggering refusal's reason with it.
    pub(crate) fn admit_refusal_log(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
    ) -> Option<u64> {
        self.scope(venue, market_type).ok()?.refusal_log.admit()
    }

    /// [`Self::admit_refusal_log`] at a stated millisecond, for tests.
    #[cfg(test)]
    pub(crate) fn admit_refusal_log_at(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        now: u64,
    ) -> Option<u64> {
        self.scope(venue, market_type)
            .ok()?
            .refusal_log
            .admit_at(now)
    }

    fn observe_book(&self, event: &SequencedMarketEvent) -> Result<(), PublicFramePipelineError> {
        let Some(books) = &self.books else {
            return Ok(());
        };
        if !matches!(
            v1::EventFamily::try_from(event.feed_key().family),
            Ok(v1::EventFamily::DepthSnapshot | v1::EventFamily::DepthDelta)
        ) {
            return Ok(());
        }
        let instrument = event
            .feed_key()
            .instrument
            .as_ref()
            .expect("validated source has an instrument");
        if books.generation(&instrument.instrument_id)?.is_none() {
            return Ok(());
        }
        let venue = v1::ExiVenue::try_from(instrument.venue).expect("validated source venue");
        let market_type =
            v1::MarketType::try_from(instrument.market_type).expect("validated source market");
        let decoder = self.decoder(venue, market_type)?;
        books.observe(event, decoder.native_book(instrument))?;
        Ok(())
    }

    /// Replace one venue's slice of the hub's active feed set. Each venue
    /// acquisition lane reconciles its own transport against its own demand, so
    /// it publishes exactly its own venue's active feeds.
    pub(crate) fn replace_active_feeds_for_venue(
        &self,
        venue: v1::ExiVenue,
        active_feeds: &[v1::FeedKey],
    ) -> Result<(), PublicFramePipelineError> {
        self.hub
            .replace_active_feeds_for_venue(venue, active_feeds)?;
        for decoder in self
            .decoders
            .iter()
            .filter(|decoder| decoder.venue == venue)
        {
            decoder.lock()?.retain_feeds(active_feeds);
        }
        Ok(())
    }

    /// Decode one frame into its events, and the delta feeds whose chain the
    /// decoder saw it break.
    pub(crate) fn decode_frame(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        connection_epoch: u64,
        receive_timestamp: &v1::Timestamp,
        payload: &[u8],
    ) -> Result<(Vec<UnsequencedMarketEvent>, Vec<v1::FeedKey>), PublicFramePipelineError> {
        let frame = match RawVenueFrame::new(
            venue,
            market_type,
            connection_epoch,
            receive_timestamp,
            payload,
        ) {
            Ok(frame) => frame,
            Err(error) => {
                if let Ok(scope) = self.scope(venue, market_type) {
                    scope.refuse(&error);
                    // A frame that fails raw validation names no family, so
                    // it counts as a refused input of unknown family, as a
                    // refused frame whose envelope names no family does.
                    self.record_refused_unknown(venue, market_type);
                }
                return Err(error.into());
            }
        };
        let scope = self.scope(venue, market_type)?;
        let mut decoder = scope.lock()?;
        let drafts = match decoder.decode(frame) {
            Ok(drafts) => {
                // One count per family per frame: the frame adds to each
                // family's cached counters once, not once per event.
                let mut families = std::collections::BTreeMap::<i32, u64>::new();
                for draft in &drafts {
                    let feed = draft.contract().feed_key.as_ref().expect("decoded feed");
                    *families.entry(feed.family).or_default() += 1;
                }
                for (family, count) in families {
                    let family = v1::EventFamily::try_from(family).expect("decoded family");
                    self.input(
                        scope,
                        family,
                        exi_venues::venue_inputs::Outcome::Decoded,
                        count,
                    );
                }
                drafts
            }
            Err(error) => {
                scope.refuse(&error);
                let families: std::collections::BTreeSet<_> = decoder
                    .frame_subjects(frame)
                    .into_iter()
                    .map(|subject| subject.family as i32)
                    .collect();
                if families.is_empty() {
                    self.record_refused_unknown(venue, market_type);
                }
                for family in families {
                    self.input(
                        scope,
                        v1::EventFamily::try_from(family).expect("frame family"),
                        exi_venues::venue_inputs::Outcome::Refused,
                        1,
                    );
                }
                return Err(error.into());
            }
        };
        let broken = decoder.take_broken_chains();
        for draft in &drafts {
            let feed = draft
                .contract()
                .feed_key
                .as_ref()
                .expect("decoded event has a validated feed");
            if !self.hub.feed_is_active(feed)? {
                decoder.retire_feed(feed);
            }
        }
        Ok((drafts, broken))
    }

    fn input(
        &self,
        scope: &ScopedDecoder,
        family: v1::EventFamily,
        outcome: exi_venues::venue_inputs::Outcome,
        count: u64,
    ) {
        let cell = || exi_venues::venue_inputs::Cell {
            venue: scope.venue as i32,
            market: scope.market_type as i32,
            surface: "public",
            item: exi_venues::venue_inputs::enum_label(family.as_str_name(), "EVENT_FAMILY_"),
        };
        match scope.counts.get(family as usize) {
            Some(counts) => counts
                .get_or_init(|| self.inputs.counters(cell()))
                .add(outcome, count),
            None => self.inputs.record(cell(), outcome, count),
        }
    }

    /// Count one refused input whose family no envelope named.
    fn record_refused_unknown(&self, venue: v1::ExiVenue, market_type: v1::MarketType) {
        self.inputs.record(
            exi_venues::venue_inputs::Cell {
                venue: venue as i32,
                market: market_type as i32,
                surface: "public",
                item: "unknown".to_owned(),
            },
            exi_venues::venue_inputs::Outcome::Refused,
            1,
        );
    }

    /// The venue symbols and families a refused frame names, when its envelope
    /// says.
    pub(crate) fn refused_frame_subjects(
        &self,
        venue: v1::ExiVenue,
        market_type: v1::MarketType,
        connection_epoch: u64,
        receive_timestamp: &v1::Timestamp,
        payload: &[u8],
    ) -> Result<Vec<crate::venue::FrameSubject>, PublicFramePipelineError> {
        let Ok(frame) = RawVenueFrame::new(
            venue,
            market_type,
            connection_epoch,
            receive_timestamp,
            payload,
        ) else {
            // A frame that fails raw validation has no envelope to read
            // subjects from. Naming none makes the caller handle the
            // refusal at its session, as for a refused frame whose
            // envelope names nothing.
            return Ok(Vec::new());
        };
        Ok(self.decoder(venue, market_type)?.frame_subjects(frame))
    }

    /// Sequence and publish decoded events in order. An event on a feed whose
    /// last status reported a gap also reports that feed recovered, except a
    /// depth delta, which needs a snapshot.
    pub(crate) fn publish_decoded(
        &self,
        drafts: Vec<UnsequencedMarketEvent>,
    ) -> Result<(), PublicFramePipelineError> {
        for draft in drafts {
            self.supplement_cache.observe(&draft)?;
            // A feed a successor still relays from its predecessor holds the event.
            let Some(event) = self.hub.publish(draft)? else {
                continue;
            };
            self.observe_book(&event)?;
            if v1::EventFamily::try_from(event.feed_key().family) != Ok(v1::EventFamily::DepthDelta)
                && self.hub.feed_has_open_gap(event.feed_key())?
            {
                publish_feed_recovered(
                    &self.hub,
                    event.feed_key(),
                    event.message().connection_epoch,
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn publish_feed_problem(
        &self,
        feed_keys: &[v1::FeedKey],
        connection_epoch: u64,
        connection_state: v1::FeedConnectionState,
        gap_cause: Option<v1::FeedGapCause>,
        problem: v1::Problem,
    ) -> Result<(), PublicFramePipelineError> {
        if let Some(books) = &self.books {
            books.source_failed(feed_keys, problem.clone())?;
        }
        publish_feed_problem(
            &self.hub,
            feed_keys,
            connection_epoch,
            connection_state,
            gap_cause,
            problem,
        )
    }

    /// A depth delta that does not continue its chain. The consumer rebuilds
    /// from the next snapshot; the delta itself is still relayed.
    pub(crate) fn publish_source_gap(
        &self,
        delta_feed: &v1::FeedKey,
        connection_epoch: u64,
        problem: v1::Problem,
    ) -> Result<(), PublicFramePipelineError> {
        self.publish_feed_problem(
            std::slice::from_ref(delta_feed),
            connection_epoch,
            v1::FeedConnectionState::Connected,
            Some(v1::FeedGapCause::SourceSequence),
            problem,
        )
    }

    pub(crate) fn publish_feed_connected(
        &self,
        feed_keys: &[v1::FeedKey],
        connection_epoch: u64,
        reconnected: bool,
        reconnect_problem: v1::Problem,
    ) -> Result<(), PublicFramePipelineError> {
        if reconnected {
            return self.publish_feed_problem(
                feed_keys,
                connection_epoch,
                v1::FeedConnectionState::Connected,
                Some(v1::FeedGapCause::ConnectionReplaced),
                reconnect_problem,
            );
        }
        for feed_key in feed_keys {
            // A depth delta chain is continuous only once a snapshot anchors it.
            publish_feed_continuity(
                &self.hub,
                feed_key,
                connection_epoch,
                if v1::EventFamily::try_from(feed_key.family) == Ok(v1::EventFamily::DepthDelta) {
                    v1::FeedContinuityState::ResetRequired
                } else {
                    v1::FeedContinuityState::Continuous
                },
            )?;
        }
        Ok(())
    }

    pub(crate) fn publish_feed_recovered(
        &self,
        feed_key: &v1::FeedKey,
        connection_epoch: u64,
    ) -> Result<(), PublicFramePipelineError> {
        publish_feed_recovered(&self.hub, feed_key, connection_epoch)
    }
}

/// Report one problem on each feed: its connection status, and a gap when the
/// problem lost values for a named cause. A venue that refused or failed a
/// request answered, so its problem carries no network gap.
pub(crate) fn publish_feed_problem(
    hub: &MarketStreamHub,
    feed_keys: &[v1::FeedKey],
    connection_epoch: u64,
    connection_state: v1::FeedConnectionState,
    gap_cause: Option<v1::FeedGapCause>,
    problem: v1::Problem,
) -> Result<(), PublicFramePipelineError> {
    let observed_at = crate::clock::producer_timestamp_now()?;
    for feed_key in feed_keys {
        feed_key.validate_contract()?;
        let is_depth_delta =
            v1::EventFamily::try_from(feed_key.family) == Ok(v1::EventFamily::DepthDelta);
        let namespace = v1::FeedSequenceNamespace {
            producer: Some(hub.producer().clone()),
            feed_key: Some(feed_key.clone()),
        };
        hub.publish_connection(v1::FeedConnectionStatus {
            namespace: Some(namespace.clone()),
            connection_epoch,
            state: connection_state as i32,
            continuity: if is_depth_delta {
                v1::FeedContinuityState::ResetRequired as i32
            } else {
                v1::FeedContinuityState::Gapped as i32
            },
            observed_at: Some(observed_at),
            problem: Some(problem.clone()),
            succession: None,
        })?;
        if let Some(cause) = gap_cause {
            hub.publish_gap(v1::FeedGap {
                namespace: Some(namespace),
                missing_feed_sequences: None,
                cause: cause as i32,
                recovery: if is_depth_delta {
                    v1::FeedGapRecovery::ResetFromSnapshot as i32
                } else {
                    v1::FeedGapRecovery::ContinueCurrent as i32
                },
                observed_at: Some(observed_at),
                last_good_source_timestamp: None,
                first_recovered_source_timestamp: None,
                connection_epoch: Some(connection_epoch),
            })?;
        }
    }
    Ok(())
}

pub(crate) fn publish_feed_recovered(
    hub: &MarketStreamHub,
    feed_key: &v1::FeedKey,
    connection_epoch: u64,
) -> Result<(), PublicFramePipelineError> {
    publish_feed_continuity(
        hub,
        feed_key,
        connection_epoch,
        v1::FeedContinuityState::Continuous,
    )
}

fn publish_feed_continuity(
    hub: &MarketStreamHub,
    feed_key: &v1::FeedKey,
    connection_epoch: u64,
    continuity: v1::FeedContinuityState,
) -> Result<(), PublicFramePipelineError> {
    hub.publish_connection(v1::FeedConnectionStatus {
        namespace: Some(v1::FeedSequenceNamespace {
            producer: Some(hub.producer().clone()),
            feed_key: Some(feed_key.clone()),
        }),
        connection_epoch,
        state: v1::FeedConnectionState::Connected as i32,
        continuity: continuity as i32,
        observed_at: Some(crate::clock::producer_timestamp_now()?),
        problem: None,
        succession: None,
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::measurements::{MeasuredSources, Measurements};
    use crate::scheduler::SafetyReservations;
    use crate::{ExiConfig, MarketStreamLimits, RestAuthority, WallClock};
    use std::net::{IpAddr, Ipv4Addr};

    fn receive_timestamp() -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: 1_700_000_000_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        }
    }

    fn pipeline() -> Arc<PublicFramePipeline> {
        let hub = MarketStreamHub::new(
            v1::ProducerIdentity {
                instance_id: "refusal-storm-test".to_owned(),
            },
            MarketStreamLimits::new(64, 1_048_576),
        )
        .expect("hub builds");
        Arc::new(PublicFramePipeline::new(
            hub,
            Arc::new(PublicSupplementCache::new()),
        ))
    }

    fn pipeline_with_inputs() -> (
        Arc<PublicFramePipeline>,
        Arc<exi_venues::venue_inputs::VenueInputs>,
    ) {
        let hub = MarketStreamHub::new(
            v1::ProducerIdentity {
                instance_id: "refusal-metrics-test".to_owned(),
            },
            MarketStreamLimits::new(64, 1_048_576),
        )
        .expect("hub builds");
        let inputs = Arc::default();
        (
            Arc::new(
                PublicFramePipeline::new(hub, Arc::new(PublicSupplementCache::new()))
                    .with_inputs(Arc::clone(&inputs)),
            ),
            inputs,
        )
    }

    fn refusal_count(
        pipeline: &PublicFramePipeline,
        venue: v1::ExiVenue,
        market: v1::MarketType,
        reason: RefusalReason,
    ) -> u64 {
        pipeline
            .frame_refusals()
            .find(|(v, m, r, _)| *v == venue && *m == market && *r == reason)
            .map(|(_, _, _, count)| count)
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn raw_frame_validation_refusals_count_both_metrics_and_name_no_subjects() {
        let (pipeline, inputs) = pipeline_with_inputs();
        let venue = v1::ExiVenue::Coinbase;
        let market = v1::MarketType::Spot;
        let receive = receive_timestamp();
        let mut source_event = receive;
        source_event.kind = v1::TimestampKind::SourceEvent as i32;
        let mut unspecified_unit = receive;
        unspecified_unit.unit = v1::TimeUnit::Unspecified as i32;

        // Every raw-frame validation shape refuses under its own reason,
        // names no subject, and counts as a refused input of unknown family.
        type RawCase<'a> = (
            &'a str,
            u64,
            &'a v1::Timestamp,
            &'a [u8],
            RefusalReason,
            &'a str,
        );
        let cases: &[RawCase<'_>] = &[
            (
                "empty payload",
                1,
                &receive,
                b"",
                RefusalReason::EmptyPayload,
                "empty_payload",
            ),
            (
                "zero connection epoch",
                0,
                &receive,
                b"frame",
                RefusalReason::ZeroConnectionEpoch,
                "zero_connection_epoch",
            ),
            (
                "non-receive timestamp",
                1,
                &source_event,
                b"frame",
                RefusalReason::InvalidReceiveTimestamp,
                "invalid_receive_timestamp",
            ),
            (
                "contract-invalid timestamp",
                1,
                &unspecified_unit,
                b"frame",
                RefusalReason::Contract,
                "contract",
            ),
        ];
        for (name, epoch, timestamp, payload, reason, label) in cases {
            let error = pipeline
                .decode_frame(venue, market, *epoch, timestamp, payload)
                .expect_err(name);
            let PublicFramePipelineError::Decode(decode_error) = error else {
                panic!("{name} refuses as a decode error");
            };
            assert_eq!(decode_error.refusal_reason(), *reason, "{name}");
            assert_eq!(decode_error.refusal_reason().label(), *label, "{name}");
            assert_eq!(
                pipeline
                    .refused_frame_subjects(venue, market, *epoch, timestamp, payload)
                    .expect("a raw-frame refusal names no subjects"),
                Vec::new(),
                "{name} has no envelope to name subjects from"
            );
        }

        // A normal decode refusal counts under its own reason as well.
        let error = pipeline
            .decode_frame(venue, market, 1, &receive, b"not-json")
            .expect_err("the decoder refuses a non-JSON frame");
        let PublicFramePipelineError::Decode(decode_error) = error else {
            panic!("a non-JSON frame refuses as a decode error");
        };
        assert_eq!(decode_error.refusal_reason(), RefusalReason::MalformedFrame);
        assert_eq!(decode_error.refusal_reason().label(), "malformed_frame");
        assert_eq!(
            pipeline
                .refused_frame_subjects(venue, market, 1, &receive, b"not-json")
                .expect("a non-JSON frame names no subjects"),
            Vec::new(),
            "a non-JSON envelope names no subjects"
        );
        assert_eq!(
            pipeline
                .frames_applied()
                .find(|(v, m, _)| *v == venue && *m == market)
                .map(|(_, _, count)| count),
            Some(0),
            "decode_frame alone does not count refused frames as applied"
        );

        for reason in [
            RefusalReason::EmptyPayload,
            RefusalReason::ZeroConnectionEpoch,
            RefusalReason::InvalidReceiveTimestamp,
            RefusalReason::Contract,
            RefusalReason::MalformedFrame,
        ] {
            assert_eq!(
                refusal_count(&pipeline, venue, market, reason),
                1,
                "{reason:?}"
            );
        }
        let unknown = inputs
            .snapshot()
            .into_iter()
            .find(|(cell, _)| {
                cell.venue == venue as i32
                    && cell.market == market as i32
                    && cell.surface == "public"
                    && cell.item == "unknown"
            })
            .expect("refusals count as unknown-family inputs")
            .1;
        assert_eq!(
            unknown[exi_venues::venue_inputs::Outcome::Refused as usize],
            5,
            "each raw and decode refusal counts once as a refused input"
        );
        assert_eq!(
            unknown[exi_venues::venue_inputs::Outcome::Decoded as usize],
            0
        );

        // A frame that passes raw validation still names its subjects when
        // the decoder reads its envelope, so a refusal of such a frame is
        // charged to the feeds it names rather than to its session.
        assert_eq!(
            pipeline
                .refused_frame_subjects(
                    v1::ExiVenue::Binance,
                    v1::MarketType::Spot,
                    1,
                    &receive,
                    br#"{"e":"trade","s":"BTCUSDT"}"#,
                )
                .expect("a valid envelope names its subjects"),
            vec![crate::venue::FrameSubject {
                venue_symbol: "BTCUSDT".to_owned(),
                family: v1::EventFamily::Trade,
            }]
        );

        // Each scope owns its warning gate: admitting a warning for one
        // scope neither admits nor suppresses the other's.
        assert_eq!(pipeline.admit_refusal_log_at(venue, market, 1_000), Some(0));
        assert_eq!(
            pipeline.admit_refusal_log_at(venue, v1::MarketType::Futures, 1_000),
            Some(0)
        );
        assert_eq!(pipeline.admit_refusal_log_at(venue, market, 1_001), None);
        assert_eq!(
            pipeline.admit_refusal_log_at(venue, v1::MarketType::Futures, 1_001),
            None
        );
        assert_eq!(
            pipeline.admit_refusal_log_at(venue, v1::MarketType::Futures, 31_000),
            Some(1)
        );
        assert_eq!(
            pipeline.admit_refusal_log_at(venue, market, 31_000),
            Some(1)
        );
    }

    #[tokio::test]
    async fn a_decoder_rejection_storm_counts_bounded_reasons_and_throttles_its_warning() {
        let pipeline = pipeline();
        let venue = v1::ExiVenue::Coinbase;
        let market = v1::MarketType::Spot;
        let receive = receive_timestamp();

        // The refusal warning is bounded: one line per interval, carrying the
        // number of refusals it stands for.
        assert_eq!(pipeline.admit_refusal_log_at(venue, market, 1_000), Some(0));
        assert_eq!(pipeline.admit_refusal_log_at(venue, market, 1_001), None);
        assert_eq!(pipeline.admit_refusal_log_at(venue, market, 30_999), None);
        assert_eq!(
            pipeline.admit_refusal_log_at(venue, market, 31_000),
            Some(2),
            "the next line reports the two it suppressed"
        );
        assert_eq!(pipeline.admit_refusal_log_at(venue, market, 31_001), None);
        assert_eq!(
            pipeline.admit_refusal_log_at(venue, market, 61_000),
            Some(1)
        );

        // One accepted frame: the decoder expresses it and counts no refusal.
        pipeline
            .decode_frame(venue, market, 1, &receive, br#"{"channel":"heartbeats"}"#)
            .expect("the decoder expresses a heartbeat");
        pipeline.frame_applied(venue, market);

        // A storm of one refused shape counts once per frame under one reason.
        for _ in 0..64 {
            let error = pipeline
                .decode_frame(venue, market, 1, &receive, b"not-json")
                .expect_err("the decoder refuses a non-JSON frame");
            assert!(matches!(error, PublicFramePipelineError::Decode(_)));
            pipeline.frame_applied(venue, market);
        }

        let config = ExiConfig::public().expect("public config builds");
        let rest = RestAuthority::new(
            &config.venues,
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            SafetyReservations::default(),
            WallClock::System,
        )
        .expect("authority builds");
        let text = Measurements::default().render(&MeasuredSources {
            market_hub: None,
            public_frames: Some(Arc::clone(&pipeline)),
            rest_authority: rest,
            historical: None,
        });
        assert!(
            text.contains(
                "exi_venue_frames_refused_total{venue=\"coinbase\",market=\"spot\",reason=\"malformed_frame\"} 64"
            ),
            "{text}"
        );
        assert!(
            text.contains("exi_venue_frames_applied_total{venue=\"coinbase\",market=\"spot\"} 65"),
            "{text}"
        );
        assert_eq!(
            text.matches("exi_venue_frames_refused_total{").count(),
            1,
            "only the refused reason has a series"
        );
    }
}
