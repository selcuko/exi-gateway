use crate::venue::{RawVenueFrame, VenueDecodeError, VenueFrameDecoder};
use crate::{
    ExiClockError, MarketStreamError, MarketStreamHub, MarketStreamHubError, PublicSupplementCache,
    PublicSupplementCacheError, SequencedMarketEvent, UnsequencedMarketEvent,
};
use exi_contract::{v1, ContractValidationError, ValidateContract};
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
}

impl ScopedDecoder {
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
        let frame = RawVenueFrame::new(
            venue,
            market_type,
            connection_epoch,
            receive_timestamp,
            payload,
        )?;
        let scope = self.scope(venue, market_type)?;
        let mut decoder = scope.lock()?;
        let drafts = match decoder.decode(frame) {
            Ok(drafts) => {
                self.count_decoded(
                    scope,
                    drafts.iter().map(|draft| {
                        draft
                            .contract()
                            .feed_key
                            .as_ref()
                            .expect("decoded feed")
                            .family
                    }),
                );
                drafts
            }
            Err(error) => {
                let families: std::collections::BTreeSet<_> = decoder
                    .frame_subjects(frame)
                    .into_iter()
                    .map(|subject| subject.family as i32)
                    .collect();
                if families.is_empty() {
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

    /// Add to each family's cached counter once per frame.
    fn count_decoded(&self, scope: &ScopedDecoder, families: impl Iterator<Item = i32>) {
        use exi_venues::venue_inputs::Outcome;
        let mut counts = [0_u64; FAMILY_CELLS];
        for family in families {
            if let Some(count) = counts.get_mut(family as usize) {
                *count += 1;
            } else {
                let family = v1::EventFamily::try_from(family).expect("decoded family");
                self.input(scope, family, Outcome::Decoded, 1);
            }
        }
        for (family, count) in counts.into_iter().enumerate() {
            if count != 0 {
                let family = v1::EventFamily::try_from(family as i32).expect("decoded family");
                self.input(scope, family, Outcome::Decoded, count);
            }
        }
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
        let frame = RawVenueFrame::new(
            venue,
            market_type,
            connection_epoch,
            receive_timestamp,
            payload,
        )?;
        Ok(self.decoder(venue, market_type)?.frame_subjects(frame))
    }

    /// Publish one decoded event. A non-delta event also recovers an open
    /// gap on its feed. A depth delta needs a snapshot for recovery.
    pub(crate) fn publish_decoded(
        &self,
        draft: UnsequencedMarketEvent,
    ) -> Result<(), PublicFramePipelineError> {
        self.supplement_cache.observe(&draft)?;
        // A feed a successor still relays from its predecessor holds the event.
        let Some(event) = self.hub.publish(draft)? else {
            return Ok(());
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

    #[test]
    fn decoded_counts_keep_each_public_family_and_outcome_separate() {
        use v1::EventFamily::{DepthDelta, Kline, Trade};
        let hub = MarketStreamHub::new(
            v1::ProducerIdentity {
                instance_id: "input-counts".into(),
            },
            crate::market_hub::MarketStreamLimits::new(64, 1_048_576),
        )
        .unwrap();
        let pipeline = PublicFramePipeline::new(hub, Arc::new(PublicSupplementCache::new()));
        let scope = pipeline
            .scope(v1::ExiVenue::Kucoin, v1::MarketType::Spot)
            .unwrap();
        let cell = |item: &str| exi_venues::venue_inputs::Cell {
            venue: v1::ExiVenue::Kucoin as i32,
            market: v1::MarketType::Spot as i32,
            surface: "public",
            item: item.to_owned(),
        };

        pipeline.count_decoded(scope, std::iter::empty());
        assert!(pipeline.inputs.snapshot().is_empty());
        pipeline.count_decoded(scope, [Trade as i32; 2].into_iter());
        assert_eq!(
            pipeline.inputs.snapshot(),
            [(cell("trade"), [2, 0, 0, 0])].into()
        );
        pipeline.count_decoded(
            scope,
            [Kline, DepthDelta, Trade, Kline, DepthDelta]
                .into_iter()
                .map(|family| family as i32),
        );
        assert_eq!(
            pipeline.inputs.snapshot(),
            [
                (cell("depth_delta"), [2, 0, 0, 0]),
                (cell("trade"), [3, 0, 0, 0]),
                (cell("kline"), [2, 0, 0, 0]),
            ]
            .into()
        );
    }
}
