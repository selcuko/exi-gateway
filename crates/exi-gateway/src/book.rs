//! Explicit book interests and their views. Raw-feed owners never enter this
//! registry. Acquisition supplies proved snapshots and reports source loss.

// tonic 0.11 Status is unboxed (176 bytes).
#![allow(clippy::result_large_err)]

use crate::book_delivery::{book_view, BookSubscription, BookViewPublisher, BookWaker};
use crate::book_source::{
    coverage_for_snapshot, wire_levels, BookSourceError, SourceBook, SourceDepth,
};
use crate::clock::producer_timestamp_now;
use crate::venue::{NativeBook, VenueDecodeError};
use crate::{DemandClass, DemandManager};
use exi_contract::{v1, ValidateContract};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use tonic::Status;

struct BookView {
    class: DemandClass,
    publisher: BookViewPublisher,
}

struct BookOwner {
    generation: u64,
    instrument: v1::InstrumentIdentity,
    feeds: Vec<v1::FeedKey>,
    views: BTreeMap<u64, BookView>,
    latest: Arc<v1::BookStreamItem>,
    resync_count: u64,
    depth: SourceDepth,
    source: Option<SourceBook>,
    /// Set while an observation changes this owner. A panic leaves it set.
    observing: bool,
}

impl BookOwner {
    fn stage_item(&self, item: &Arc<v1::BookStreamItem>) -> Result<Vec<BookWaker>, Status> {
        let mut wakers = Vec::with_capacity(self.views.len());
        for view in self.views.values() {
            if let Some(waker) = view.publisher.stage(Arc::clone(item))? {
                wakers.push(waker);
            }
        }
        Ok(wakers)
    }

    fn mark_stale(
        &mut self,
        problem: v1::Problem,
        observed_at: v1::Timestamp,
    ) -> Result<Vec<BookWaker>, Status> {
        if let Some(source) = &mut self.source {
            source.invalidate();
        }
        let mut item = (*self.latest).clone();
        match item.item.as_mut().expect("book owner has a publication") {
            v1::book_stream_item::Item::Snapshot(snapshot) => {
                if snapshot.state == v1::BookState::Stale as i32 {
                    return Ok(Vec::new());
                }
                self.resync_count = self
                    .resync_count
                    .checked_add(1)
                    .ok_or_else(|| Status::internal("book resync count exhausted"))?;
                snapshot.state = v1::BookState::Stale as i32;
                snapshot.resync_count = self.resync_count;
                snapshot.problem = Some(problem);
                snapshot.observed_at = Some(observed_at);
            }
            v1::book_stream_item::Item::Unavailable(unavailable) => {
                if unavailable.problem.as_ref() == Some(&problem) {
                    return Ok(Vec::new());
                }
                unavailable.problem = Some(problem);
                unavailable.observed_at = Some(observed_at);
            }
        }
        self.latest = Arc::new(item);
        self.stage_item(&self.latest)
    }

    fn prepare_snapshot(&mut self, snapshot: v1::BookSnapshot) -> Result<Vec<BookWaker>, Status> {
        // The staged snapshot's levels come off an exact-decimal book, so
        // they are valid by construction and staging checks only the header
        // fields a producer assembles.
        snapshot
            .validate_contract_header()
            .map_err(invalid_contract)?;
        self.latest = Arc::new(v1::BookStreamItem {
            item: Some(v1::book_stream_item::Item::Snapshot(snapshot)),
        });
        self.stage_item(&self.latest)
    }

    /// Trading while any trading view remains.
    fn class(&self) -> DemandClass {
        if self
            .views
            .values()
            .any(|view| view.class == DemandClass::Trading)
        {
            DemandClass::Trading
        } else {
            DemandClass::Ordinary
        }
    }
}

#[derive(Default)]
struct BookOwners {
    next_id: u64,
    instruments: BTreeMap<String, BookOwner>,
}

pub struct BookRuntime {
    demand: Arc<DemandManager>,
    owners: Mutex<BookOwners>,
}

impl BookRuntime {
    pub(crate) fn new(demand: Arc<DemandManager>) -> Self {
        Self {
            demand,
            owners: Mutex::new(BookOwners::default()),
        }
    }

    /// A panic while the lock is held poisons it. An owner whose observation
    /// panicked may hold a half-applied update, so the next holder marks it
    /// stale, as a source failure does, before anything reads it. That
    /// invalidates its source: until a snapshot replaces its levels, coverage
    /// and sequences, a delta only waits, so no level the panic left is
    /// published. Every other owner is untouched.
    fn lock(&self) -> Result<(MutexGuard<'_, BookOwners>, Vec<BookWaker>), Status> {
        let mut owners = match self.owners.lock() {
            Ok(owners) => return Ok((owners, Vec::new())),
            Err(poisoned) => poisoned.into_inner(),
        };
        let observed_at = producer_timestamp_now().map_err(internal)?;
        let mut wakers = Vec::new();
        for (instrument_id, owner) in owners
            .instruments
            .iter_mut()
            .filter(|(_, owner)| owner.observing)
        {
            wakers.extend(owner.mark_stale(
                source_problem("book observation panicked".to_owned()),
                observed_at.clone(),
            )?);
            // The panic may have stopped a stale publication part way, which
            // `mark_stale` does not repeat. A view that already has this state
            // drops the repeat.
            wakers.extend(owner.stage_item(&owner.latest)?);
            self.demand
                .request_book_resync(instrument_id)
                .map_err(internal)?;
            owner.observing = false;
            tracing::error!(
                instrument_id = %instrument_id,
                "book observation panicked; the book is stale until it resynchronizes"
            );
        }
        self.owners.clear_poison();
        Ok((owners, wakers))
    }

    /// The caller resolves native source feeds through the venue adapter. All
    /// views of an instrument must address that same continuously held source.
    pub(crate) fn subscribe(
        self: &Arc<Self>,
        request: v1::BookSubscriptionRequest,
        feeds: Vec<v1::FeedKey>,
        depth: SourceDepth,
    ) -> Result<BookSubscription, Status> {
        request.validate_contract().map_err(invalid_contract)?;
        let instrument = request
            .instrument
            .as_ref()
            .expect("validated book instrument")
            .clone();
        let class = DemandClass::from_contract(request.demand_class);
        let observed_at = producer_timestamp_now().map_err(internal)?;
        let (mut owners, mut wakers) = self.lock()?;
        let id = owners
            .next_id
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("book view identity space exhausted"))?;
        owners.next_id = id;
        let existing = owners.instruments.get(&instrument.instrument_id);
        if let Some(owner) = existing {
            if owner.instrument != instrument || owner.feeds != feeds || owner.depth != depth {
                drop(owners);
                wake_all(wakers);
                return Err(Status::failed_precondition(
                    "book instrument source changed while subscribed",
                ));
            }
            if owner.views.len() >= u32::MAX as usize {
                drop(owners);
                wake_all(wakers);
                return Err(Status::resource_exhausted(
                    "book subscriber count exhausted",
                ));
            }
        }
        let effective_class = if class == DemandClass::Trading
            || existing.is_some_and(|owner| owner.class() == DemandClass::Trading)
        {
            DemandClass::Trading
        } else {
            DemandClass::Ordinary
        };
        let latest = match existing {
            Some(owner) => Arc::clone(&owner.latest),
            None => {
                let unavailable = v1::BookUnavailable {
                    instrument: Some(instrument.clone()),
                    problem: Some(v1::Problem {
                        error_id: 7_480,
                        category: v1::ProblemCategory::Dependency as i32,
                        title: "Book bootstrap pending".into(),
                        detail: "The selected native source has not supplied a proved book yet."
                            .into(),
                        retry_disposition: v1::RetryDisposition::Retryable as i32,
                        ..Default::default()
                    }),
                    observed_at: Some(observed_at),
                };
                Arc::new(v1::BookStreamItem {
                    item: Some(v1::book_stream_item::Item::Unavailable(unavailable)),
                })
            }
        };
        // Until registration succeeds, dropping this unexposed stream must not
        // re-enter the owner lock. Arm its lifetime only after demand admission.
        let runtime = Arc::downgrade(self);
        let instrument_id = instrument.instrument_id.clone();
        let (publisher, mut subscription) = book_view(&request)?;
        if let Some(waker) = publisher.stage(Arc::clone(&latest))? {
            wakers.push(waker);
        }
        if existing.is_some() {
            if let Err(error) = self
                .demand
                .set_book_class(&instrument.instrument_id, effective_class)
            {
                drop(owners);
                wake_all(wakers);
                return Err(internal(error));
            }
        } else if let Err(error) = self.set_interest(&instrument, effective_class, &feeds) {
            drop(owners);
            wake_all(wakers);
            return Err(error);
        }
        let owner = owners
            .instruments
            .entry(instrument.instrument_id.clone())
            .or_insert_with(|| BookOwner {
                generation: id,
                instrument,
                feeds,
                views: BTreeMap::new(),
                latest,
                resync_count: 0,
                depth,
                source: None,
                observing: false,
            });
        owner.views.insert(id, BookView { class, publisher });
        subscription.on_release(move || {
            if let Some(runtime) = runtime.upgrade() {
                if let Err(error) = runtime.release(&instrument_id, id) {
                    tracing::error!(instrument_id, %error, "failed to release book interest");
                }
            }
        });
        drop(owners);
        wake_all(wakers);
        Ok(subscription)
    }

    fn set_interest(
        &self,
        instrument: &v1::InstrumentIdentity,
        class: DemandClass,
        feeds: &[v1::FeedKey],
    ) -> Result<(), Status> {
        let admissions = self
            .demand
            .set_book_interest(instrument, class, feeds.to_vec())
            .map_err(internal)?;
        if let Some(rejected) = admissions
            .iter()
            .find(|result| result.disposition != v1::FeedAdmissionDisposition::Admitted as i32)
        {
            return Err(Status::failed_precondition(
                rejected
                    .problem
                    .as_ref()
                    .map_or("book source admission refused", |problem| {
                        problem.title.as_str()
                    })
                    .to_owned(),
            ));
        }
        Ok(())
    }

    fn release(&self, instrument_id: &str, view_id: u64) -> Result<(), Status> {
        let (mut owners, wakers) = self.lock()?;
        let removed = {
            let Some(owner) = owners.instruments.get_mut(instrument_id) else {
                drop(owners);
                wake_all(wakers);
                return Ok(());
            };
            let Some(removed) = owner.views.remove(&view_id) else {
                drop(owners);
                wake_all(wakers);
                return Ok(());
            };
            // Keep `removed` alive until `owners` and `demand` are both settled
            // so dropping its `BookViewPublisher` never wakes under the lock.
            if owner.views.is_empty() {
                if let Err(error) = self.demand.remove_book_interest(instrument_id) {
                    owner.views.insert(view_id, removed);
                    drop(owners);
                    wake_all(wakers);
                    return Err(internal(error));
                }
                owners.instruments.remove(instrument_id);
            } else if let Err(error) = self.demand.set_book_class(instrument_id, owner.class()) {
                owner.views.insert(view_id, removed);
                drop(owners);
                wake_all(wakers);
                return Err(internal(error));
            }
            removed
        };
        drop(owners);
        drop(removed);
        wake_all(wakers);
        Ok(())
    }

    /// A source task carries this generation through bootstrap and recovery.
    /// A late result from a released owner cannot seed its replacement.
    pub(crate) fn generation(&self, instrument_id: &str) -> Result<Option<u64>, Status> {
        let (owners, wakers) = self.lock()?;
        let generation = owners
            .instruments
            .get(instrument_id)
            .map(|owner| owner.generation);
        drop(owners);
        wake_all(wakers);
        Ok(generation)
    }

    pub(crate) fn observe(
        &self,
        event: &crate::SequencedMarketEvent,
        native: Result<NativeBook<'_>, VenueDecodeError>,
    ) -> Result<(), Status> {
        let feed = event.feed_key();
        let Some(instrument) = &feed.instrument else {
            return Ok(());
        };
        let (mut owners, wakers) = self.lock()?;
        let Some(owner) = owners.instruments.get_mut(&instrument.instrument_id) else {
            drop(owners);
            wake_all(wakers);
            return Ok(());
        };
        if !owner.feeds.contains(feed) {
            drop(owners);
            wake_all(wakers);
            return Ok(());
        }
        let observed_at = producer_timestamp_now().map_err(internal)?;
        owner.observing = true;
        let result = match native {
            Err(error) => Err(error.to_string()),
            Ok(NativeBook::AwaitingSnapshot) => Err(BookSourceError::SnapshotRequired.to_string()),
            Ok(NativeBook::NotMaintained) => owner
                .source
                .get_or_insert_with(|| SourceBook::new(owner.instrument.clone(), owner.depth))
                .observe(
                    event.message(),
                    feed,
                    observed_at.clone(),
                    owner.resync_count,
                )
                .map_err(|error| error.to_string()),
            Ok(NativeBook::Current {
                levels,
                point,
                retained_levels_per_side,
            }) => {
                if point.connection_epoch != event.message().connection_epoch {
                    Err(BookSourceError::ConnectionChanged.to_string())
                } else if matches!(owner.depth, SourceDepth::Bounded(limit) if Some(limit) != retained_levels_per_side)
                {
                    Err("native book depth differs from selected source".to_owned())
                } else {
                    coverage_for_snapshot(levels, owner.depth)
                        .map(|coverage| {
                            let view = levels.snapshot();
                            Some(v1::BookSnapshot {
                                instrument: Some(owner.instrument.clone()),
                                state: v1::BookState::Current as i32,
                                bid_levels: wire_levels(view.bids()),
                                ask_levels: wire_levels(view.asks()),
                                venue_timestamps: point.venue_timestamps.clone(),
                                venue_sequence: point.venue_sequence,
                                source_received_at: Some(point.received_at.clone()),
                                coverage: Some(coverage),
                                problem: None,
                                observed_at: Some(observed_at.clone()),
                                resync_count: owner.resync_count,
                            })
                        })
                        .map_err(|error| error.to_string())
                }
            }
        };
        let observed = match result {
            Ok(Some(snapshot)) => owner.prepare_snapshot(snapshot),
            Ok(None) => Ok(Vec::new()),
            Err(detail) => owner
                .mark_stale(source_problem(detail), observed_at)
                .and_then(|staged| {
                    self.demand
                        .request_book_resync(&instrument.instrument_id)
                        .map_err(internal)?;
                    Ok(staged)
                }),
        };
        let error = match observed {
            Ok(staged) => {
                wake_all(staged);
                None
            }
            Err(error) => Some(error),
        };
        owner.observing = false;
        drop(owners);
        wake_all(wakers);
        match error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub(crate) fn source_failed(
        &self,
        feeds: &[v1::FeedKey],
        problem: v1::Problem,
    ) -> Result<(), Status> {
        let observed_at = producer_timestamp_now().map_err(internal)?;
        let (mut owners, mut wakers) = self.lock()?;
        for owner in owners
            .instruments
            .values_mut()
            .filter(|owner| owner.feeds.iter().any(|feed| feeds.contains(feed)))
        {
            wakers.extend(owner.mark_stale(problem.clone(), observed_at.clone())?);
            self.demand
                .request_book_resync(&owner.instrument.instrument_id)
                .map_err(internal)?;
        }
        drop(owners);
        wake_all(wakers);
        Ok(())
    }
}

fn wake_all(wakers: Vec<BookWaker>) {
    for waker in wakers {
        waker.wake();
    }
}

fn internal(error: impl std::fmt::Display) -> Status {
    Status::internal(error.to_string())
}
fn invalid_contract(error: exi_contract::ContractValidationError) -> Status {
    Status::invalid_argument(error.to_string())
}

pub(crate) fn source_problem(detail: String) -> v1::Problem {
    v1::Problem {
        error_id: 7_481,
        category: v1::ProblemCategory::Upstream as i32,
        title: "Book source requires resynchronization".into(),
        detail,
        retry_disposition: v1::RetryDisposition::Retryable as i32,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::{parse_venue_decimal, SourceSequence, VenueEventDraft};
    use crate::{MarketEventSequencer, UnsequencedMarketEvent};
    use futures_util::{FutureExt, StreamExt};
    use std::time::Duration;

    fn level(price: &str, quantity: &str) -> v1::DepthLevel {
        v1::DepthLevel {
            price: Some(parse_venue_decimal(price.as_bytes()).unwrap()),
            quantity: Some(parse_venue_decimal(quantity.as_bytes()).unwrap()),
            source_sequence: None,
        }
    }

    fn sequenced_level(price: &str, quantity: &str, sequence: u64) -> v1::DepthLevel {
        v1::DepthLevel {
            price: Some(parse_venue_decimal(price.as_bytes()).unwrap()),
            quantity: Some(parse_venue_decimal(quantity.as_bytes()).unwrap()),
            source_sequence: Some(sequence),
        }
    }

    fn depth(
        feed_key: &v1::FeedKey,
        source_kind: v1::SourceKind,
        sequence: u64,
        payload: v1::normalized_event_payload::Payload,
    ) -> UnsequencedMarketEvent {
        VenueEventDraft::new(
            feed_key.clone(),
            source_kind,
            None,
            1,
            v1::Timestamp {
                epoch_value: 1_000,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
            v1::NormalizedEventPayload {
                payload: Some(payload),
            },
        )
        .unwrap()
        .with_source_sequence(SourceSequence::new(sequence, sequence, None).unwrap())
        .build()
        .unwrap()
    }

    async fn next_snapshot(view: &mut BookSubscription) -> v1::BookSnapshot {
        let item = tokio::time::timeout(Duration::from_secs(5), view.next())
            .await
            .expect("the view publishes within five seconds")
            .expect("the view stays open")
            .expect("the view does not fail");
        match item.item {
            Some(v1::book_stream_item::Item::Snapshot(snapshot)) => snapshot,
            other => panic!("the view publishes a snapshot, not {other:?}"),
        }
    }

    /// A sequenced event reaches the book without its feed key in the message.
    /// A REST-seeded Binance spot book joins the delta it held before its
    /// snapshot, applies the next live delta, and serves each as current.
    #[tokio::test]
    async fn seeded_book_applies_sequenced_deltas() {
        let instrument = v1::InstrumentIdentity {
            instrument_id: "instrument://binance/spot/BTCUSDT".to_owned(),
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Spot as i32,
            venue_symbol: "BTCUSDT".to_owned(),
        };
        let plan = exi_venues::venue_registry::venue(v1::ExiVenue::Binance)
            .unwrap()
            .book_source(&instrument)
            .unwrap();
        assert!(matches!(plan.depth, SourceDepth::Seeded(_)));
        let feed = |family: v1::EventFamily| {
            plan.feeds
                .iter()
                .find(|feed| feed.family == family as i32)
                .unwrap()
                .clone()
        };
        let (snapshot_feed, delta_feed) = (
            feed(v1::EventFamily::DepthSnapshot),
            feed(v1::EventFamily::DepthDelta),
        );
        let books = Arc::new(BookRuntime::new(Arc::new(DemandManager::new([
            v1::ExiVenue::Binance,
        ]))));
        let mut view = books
            .subscribe(
                v1::BookSubscriptionRequest {
                    instrument: Some(instrument.clone()),
                    depth: Some(v1::book_subscription_request::Depth::LevelsPerSide(8)),
                    minimum_publish_interval: Some(v1::Duration {
                        duration_value: 1,
                        unit: v1::TimeUnit::Nanoseconds as i32,
                    }),
                    demand_class: v1::DemandClass::Trading as i32,
                },
                plan.feeds.clone(),
                plan.depth,
            )
            .unwrap();
        let pending = tokio::time::timeout(Duration::from_secs(5), view.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            pending.item,
            Some(v1::book_stream_item::Item::Unavailable(_))
        ));
        let sequencer = MarketEventSequencer::new(v1::ProducerIdentity {
            instance_id: "book-test".to_owned(),
        })
        .unwrap();
        let observe = |draft| {
            let event = sequencer.sequence(draft).unwrap();
            assert_eq!(event.message().feed_key, None);
            books
                .observe(&event, Ok(NativeBook::NotMaintained))
                .unwrap();
        };
        let delta = |sequence, bid_levels, ask_levels| {
            depth(
                &delta_feed,
                v1::SourceKind::Websocket,
                sequence,
                v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                    bid_levels,
                    ask_levels,
                }),
            )
        };

        observe(delta(101, vec![level("100", "5")], Vec::new()));
        observe(depth(
            &snapshot_feed,
            v1::SourceKind::RestPoll,
            100,
            v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
                bid_levels: vec![level("100", "2")],
                ask_levels: vec![level("101", "3")],
            }),
        ));
        let joined = next_snapshot(&mut view).await;
        assert_eq!(joined.state, v1::BookState::Current as i32);
        assert_eq!(joined.venue_sequence, Some(101));
        assert_eq!(joined.bid_levels, vec![level("100", "5")]);
        assert_eq!(joined.ask_levels, vec![level("101", "3")]);

        observe(delta(102, Vec::new(), vec![level("101", "4")]));
        let live = next_snapshot(&mut view).await;
        assert_eq!(live.state, v1::BookState::Current as i32);
        assert_eq!(live.venue_sequence, Some(102));
        assert_eq!(live.bid_levels, vec![level("100", "5")]);
        assert_eq!(live.ask_levels, vec![level("101", "4")]);
    }

    /// KuCoin's join procedure discards a delta whose sequence ends at or below
    /// the REST snapshot it joins, and applies the first delta past it. The
    /// book stays current instead of breaking its chain on the discarded delta.
    /// Both of KuCoin's depth markets declare that rule.
    #[tokio::test]
    async fn kucoin_book_discards_a_delta_the_snapshot_includes() {
        for (market, symbol) in [
            (v1::MarketType::Spot, "BTC_USDT"),
            (v1::MarketType::Futures, "XBTUSDTM"),
        ] {
            let books = Arc::new(BookRuntime::new(Arc::new(DemandManager::new([
                v1::ExiVenue::Kucoin,
            ]))));
            let sequencer = MarketEventSequencer::new(v1::ProducerIdentity {
                instance_id: "kucoin-book-test".to_owned(),
            })
            .unwrap();
            let observe = |draft| {
                let event = sequencer.sequence(draft).unwrap();
                books
                    .observe(&event, Ok(NativeBook::NotMaintained))
                    .unwrap();
            };
            let mut book =
                SeededBook::open_market(&books, v1::ExiVenue::Kucoin, market, "kucoin", symbol)
                    .await;
            // The REST snapshot answered ahead of the stream, so its sequence
            // already includes the delta the stream delivers next.
            observe(book.snapshot(40986347594));
            let joined = book.next().await;
            assert_eq!(
                joined.venue_sequence,
                Some(40986347594),
                "{market:?} book joined its snapshot"
            );
            // A delta that ends below the snapshot and one that ends at it are
            // both older than the joined state.
            for stale in [40986347543, 40986347594] {
                observe(book.delta(stale));
                assert!(
                    book.view.next().now_or_never().is_none(),
                    "{market:?} book neither applied nor broke on a delta the snapshot includes"
                );
            }
            observe(book.delta(40986347595));
            let live = book.next().await;
            assert_eq!(live.state, v1::BookState::Current as i32);
            assert_eq!(live.venue_sequence, Some(40986347595));
        }
    }

    /// A spot delta whose range straddles the seed applies only the rows the
    /// seed has not reached: each spot change row carries its own sequence,
    /// and the join drops a row at or below the seed's sequence as the
    /// venue's example does.
    #[tokio::test]
    async fn kucoin_spot_straddling_delta_skips_rows_the_seed_includes() {
        let books = Arc::new(BookRuntime::new(Arc::new(DemandManager::new([
            v1::ExiVenue::Kucoin,
        ]))));
        let sequencer = MarketEventSequencer::new(v1::ProducerIdentity {
            instance_id: "kucoin-straddle-test".to_owned(),
        })
        .unwrap();
        let observe = |draft| {
            let event = sequencer.sequence(draft).unwrap();
            books
                .observe(&event, Ok(NativeBook::NotMaintained))
                .unwrap();
        };
        let mut book = SeededBook::open_market(
            &books,
            v1::ExiVenue::Kucoin,
            v1::MarketType::Spot,
            "kucoin",
            "BTC_USDT",
        )
        .await;
        // The REST snapshot answered ahead of the stream, so its sequence
        // sits inside the range of the delta the stream delivers next.
        observe(book.snapshot(600));
        let joined = book.next().await;
        assert_eq!(joined.venue_sequence, Some(600));
        assert_eq!(joined.bid_levels, vec![level("100", "2")]);
        let straddling = VenueEventDraft::new(
            book.delta_feed.clone(),
            v1::SourceKind::Websocket,
            None,
            1,
            v1::Timestamp {
                epoch_value: 1_000,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            },
            v1::NormalizedEventPayload {
                payload: Some(v1::normalized_event_payload::Payload::DepthDelta(
                    v1::DepthDeltaPayload {
                        bid_levels: vec![
                            sequenced_level("100", "7", 600),
                            sequenced_level("99", "4", 601),
                        ],
                        ask_levels: Vec::new(),
                    },
                )),
            },
        )
        .unwrap()
        .with_source_sequence(SourceSequence::new(599, 601, None).unwrap())
        .build()
        .unwrap();
        observe(straddling);
        let live = book.next().await;
        assert_eq!(live.state, v1::BookState::Current as i32);
        assert_eq!(live.venue_sequence, Some(601));
        // The row at the seed's sequence is already in the seed, so it does
        // not rewind its price; the row past the seed applies.
        assert_eq!(live.bid_levels, vec![level("100", "2"), level("99", "4")]);
    }

    /// The spot seed is UTA's full-depth answer, so the book holds the venue's
    /// whole spot book and both sides are complete with no price boundary. A
    /// seed exactly as deep as the declared level count would bound both sides
    /// there; a delta that then takes that depth leaves the book current
    /// instead of reporting the proved region exhausted.
    #[tokio::test]
    async fn kucoin_spot_full_depth_seed_covers_both_sides() {
        let books = Arc::new(BookRuntime::new(Arc::new(DemandManager::new([
            v1::ExiVenue::Kucoin,
        ]))));
        let sequencer = MarketEventSequencer::new(v1::ProducerIdentity {
            instance_id: "kucoin-cover-test".to_owned(),
        })
        .unwrap();
        let observe = |draft| {
            let event = sequencer.sequence(draft).unwrap();
            books
                .observe(&event, Ok(NativeBook::NotMaintained))
                .unwrap();
        };
        let mut book = SeededBook::open(&books, v1::ExiVenue::Kucoin, "kucoin", "BTC_USDT").await;
        let depth_levels = exi_contract::public_depth_level_variants(
            v1::ExiVenue::Kucoin,
            v1::MarketType::Spot,
            v1::EventFamily::DepthDelta,
        )[0];
        let bids = (0..depth_levels)
            .map(|offset| level(&(1_000 - offset).to_string(), "5"))
            .collect::<Vec<_>>();
        let asks = (0..depth_levels)
            .map(|offset| level(&(1_001 + offset).to_string(), "5"))
            .collect::<Vec<_>>();
        observe(depth(
            &book.snapshot_feed,
            v1::SourceKind::RestPoll,
            40986347594,
            v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
                bid_levels: bids,
                ask_levels: asks,
            }),
        ));
        let seeded = book.next().await;
        assert_eq!(
            seeded.coverage,
            Some(v1::BookCoverage {
                bids_complete: true,
                asks_complete: true,
                bid_floor: None,
                ask_ceiling: None,
            }),
            "the full-depth spot seed covers both sides with no price boundary"
        );
        let consumed = (0..depth_levels)
            .map(|offset| level(&(1_000 - offset).to_string(), "0"))
            .collect::<Vec<_>>();
        observe(depth(
            &book.delta_feed,
            v1::SourceKind::Websocket,
            40986347595,
            v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                bid_levels: consumed,
                ask_levels: Vec::new(),
            }),
        ));
        let live = book.next().await;
        assert_eq!(live.state, v1::BookState::Current as i32);
        assert!(
            live.bid_levels.is_empty(),
            "the venue-proved empty bid side keeps the book current"
        );
    }

    /// A view whose waker panics makes the observation that publishes to it
    /// panic while the owner lock is held.
    struct PanicOnWake;

    impl std::task::Wake for PanicOnWake {
        fn wake(self: Arc<Self>) {
            panic!("book view waker panicked");
        }
    }

    struct SeededBook {
        instrument: v1::InstrumentIdentity,
        feeds: Vec<v1::FeedKey>,
        snapshot_feed: v1::FeedKey,
        delta_feed: v1::FeedKey,
        depth: SourceDepth,
        view: BookSubscription,
    }

    impl SeededBook {
        async fn open(
            books: &Arc<BookRuntime>,
            venue: v1::ExiVenue,
            path: &str,
            symbol: &str,
        ) -> Self {
            Self::open_market(books, venue, v1::MarketType::Spot, path, symbol).await
        }

        async fn open_market(
            books: &Arc<BookRuntime>,
            venue: v1::ExiVenue,
            market: v1::MarketType,
            path: &str,
            symbol: &str,
        ) -> Self {
            let market_label = match market {
                v1::MarketType::Spot => "spot",
                v1::MarketType::Futures => "futures",
                v1::MarketType::Unspecified => unreachable!("a book names its venue market"),
            };
            let instrument = v1::InstrumentIdentity {
                instrument_id: format!("instrument://{path}/{market_label}/{symbol}"),
                venue: venue as i32,
                market_type: market as i32,
                venue_symbol: symbol.to_owned(),
            };
            let plan = exi_venues::venue_registry::venue(venue)
                .unwrap()
                .book_source(&instrument)
                .unwrap();
            assert!(matches!(
                plan.depth,
                SourceDepth::Seeded(_) | SourceDepth::Complete
            ));
            let feed = |family: v1::EventFamily| {
                plan.feeds
                    .iter()
                    .find(|feed| feed.family == family as i32)
                    .unwrap()
                    .clone()
            };
            let mut view = books
                .subscribe(Self::request(&instrument), plan.feeds.clone(), plan.depth)
                .unwrap();
            let pending = view.next().await.unwrap().unwrap();
            assert!(matches!(
                pending.item,
                Some(v1::book_stream_item::Item::Unavailable(_))
            ));
            Self {
                instrument,
                snapshot_feed: feed(v1::EventFamily::DepthSnapshot),
                delta_feed: feed(v1::EventFamily::DepthDelta),
                feeds: plan.feeds,
                depth: plan.depth,
                view,
            }
        }

        fn request(instrument: &v1::InstrumentIdentity) -> v1::BookSubscriptionRequest {
            v1::BookSubscriptionRequest {
                instrument: Some(instrument.clone()),
                depth: Some(v1::book_subscription_request::Depth::LevelsPerSide(8)),
                minimum_publish_interval: Some(v1::Duration {
                    duration_value: 1,
                    unit: v1::TimeUnit::Nanoseconds as i32,
                }),
                demand_class: v1::DemandClass::Ordinary as i32,
            }
        }

        fn snapshot(&self, sequence: u64) -> UnsequencedMarketEvent {
            depth(
                &self.snapshot_feed,
                v1::SourceKind::RestPoll,
                sequence,
                v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
                    bid_levels: vec![level("100", "2")],
                    ask_levels: vec![level("101", "3")],
                }),
            )
        }

        fn delta(&self, sequence: u64) -> UnsequencedMarketEvent {
            depth(
                &self.delta_feed,
                v1::SourceKind::Websocket,
                sequence,
                v1::normalized_event_payload::Payload::DepthDelta(v1::DepthDeltaPayload {
                    bid_levels: vec![level("100", &sequence.to_string())],
                    ask_levels: Vec::new(),
                }),
            )
        }

        /// The next push of this view, which must be a book snapshot.
        async fn next(&mut self) -> v1::BookSnapshot {
            next_snapshot(&mut self.view).await
        }

        /// Register a panicking waker on the drained view.
        fn arm_panic(&mut self) {
            let waker = std::task::Waker::from(Arc::new(PanicOnWake));
            assert!(self
                .view
                .poll_next_unpin(&mut std::task::Context::from_waker(&waker))
                .is_pending());
        }
    }

    fn assert_panicked_stale(snapshot: &v1::BookSnapshot, resync_count: u64) {
        assert_eq!(snapshot.state, v1::BookState::Stale as i32);
        assert_eq!(snapshot.resync_count, resync_count);
        assert_eq!(
            snapshot
                .problem
                .as_ref()
                .map(|problem| problem.detail.as_str()),
            Some("book observation panicked")
        );
    }

    /// A panic under the owner lock costs only the instrument whose
    /// observation panicked. The next holder of the lock marks that
    /// instrument's book stale, requests its resync and sends the stale book
    /// to every view before anything reads it; another instrument of the same
    /// venue and one of another venue keep observing, and the panicked book
    /// resynchronizes from a fresh snapshot.
    #[tokio::test]
    async fn panicked_observation_costs_only_its_instrument() {
        let demand = Arc::new(DemandManager::new([
            v1::ExiVenue::Binance,
            v1::ExiVenue::Kucoin,
        ]));
        let books = Arc::new(BookRuntime::new(Arc::clone(&demand)));
        let sequencer = MarketEventSequencer::new(v1::ProducerIdentity {
            instance_id: "book-test".to_owned(),
        })
        .unwrap();
        let observe = |draft| {
            books.observe(
                &sequencer.sequence(draft).unwrap(),
                Ok(NativeBook::NotMaintained),
            )
        };
        let observe_panics = |draft| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| observe(draft))).is_err()
        };
        // Acquisition acknowledges each resync it starts, so a request seen
        // after this is the repair's own.
        let acknowledge_resyncs = || {
            for venue in [v1::ExiVenue::Binance, v1::ExiVenue::Kucoin] {
                for request in demand.pending_book_resyncs(venue).unwrap() {
                    demand.acknowledge_book_resync(&request).unwrap();
                }
            }
        };
        let resyncs = |venue| {
            demand
                .pending_book_resyncs(venue)
                .unwrap()
                .into_iter()
                .map(|request| request.instrument)
                .collect::<Vec<_>>()
        };
        let mut btc = SeededBook::open(&books, v1::ExiVenue::Binance, "binance", "BTCUSDT").await;
        let mut eth = SeededBook::open(&books, v1::ExiVenue::Binance, "binance", "ETHUSDT").await;
        let mut kcs = SeededBook::open(&books, v1::ExiVenue::Kucoin, "kucoin", "BTC_USDT").await;
        for book in [&mut btc, &mut eth, &mut kcs] {
            observe(book.snapshot(100)).unwrap();
            assert_eq!(book.next().await.state, v1::BookState::Current as i32);
            observe(book.delta(101)).unwrap();
            assert_eq!(book.next().await.venue_sequence, Some(101));
        }

        // A panic while a current book is published.
        acknowledge_resyncs();
        btc.arm_panic();
        assert!(observe_panics(btc.delta(102)));
        observe(eth.delta(102)).expect("another instrument of the venue keeps observing");
        assert_eq!(eth.next().await.venue_sequence, Some(102));
        observe(kcs.delta(102)).expect("an instrument of another venue keeps observing");
        assert_eq!(kcs.next().await.venue_sequence, Some(102));
        assert_panicked_stale(&btc.next().await, 1);
        assert_eq!(resyncs(v1::ExiVenue::Binance), [btc.instrument.clone()]);
        assert!(resyncs(v1::ExiVenue::Kucoin).is_empty());

        // The invalidated book does not continue its chain; a fresh snapshot
        // joins the delta that waited for it.
        observe(btc.delta(103)).unwrap();
        assert!(btc.view.next().now_or_never().is_none());
        observe(btc.snapshot(102)).unwrap();
        let resynced = btc.next().await;
        assert_eq!(resynced.state, v1::BookState::Current as i32);
        assert_eq!(resynced.venue_sequence, Some(103));
        assert_eq!(resynced.resync_count, 1);

        // A later panic is handled the same way. Here the first holder of
        // the lock is a new view, and it receives the stale book.
        acknowledge_resyncs();
        btc.arm_panic();
        assert!(observe_panics(btc.delta(104)));
        let mut second = books
            .subscribe(
                SeededBook::request(&btc.instrument),
                btc.feeds.clone(),
                btc.depth,
            )
            .expect("a new view of the panicked instrument subscribes");
        assert_panicked_stale(&next_snapshot(&mut second).await, 2);
        assert_eq!(resyncs(v1::ExiVenue::Binance), [btc.instrument.clone()]);
        observe(eth.delta(103)).expect("another instrument keeps observing after a later panic");
        assert_eq!(eth.next().await.venue_sequence, Some(103));
        assert_panicked_stale(&btc.next().await, 2);
        observe(btc.delta(105)).unwrap();
        observe(btc.snapshot(104)).unwrap();
        assert_eq!(btc.next().await.venue_sequence, Some(105));
        assert_eq!(next_snapshot(&mut second).await.venue_sequence, Some(105));

        // A panic while a stale book is published, here after a sequence
        // gap, stops that publication at the first view. The second view
        // still receives the stale book.
        acknowledge_resyncs();
        btc.arm_panic();
        assert!(observe_panics(btc.delta(107)));
        observe(eth.delta(104)).expect("another instrument keeps observing");
        assert_eq!(eth.next().await.venue_sequence, Some(104));
        assert_eq!(
            next_snapshot(&mut second).await.state,
            v1::BookState::Stale as i32
        );
        assert_eq!(btc.next().await.state, v1::BookState::Stale as i32);
        assert_eq!(resyncs(v1::ExiVenue::Binance), [btc.instrument.clone()]);

        // The delta that broke the chain waits in the invalidated book, and
        // the next snapshot joins it.
        observe(btc.snapshot(106)).unwrap();
        assert_eq!(btc.next().await.venue_sequence, Some(107));
    }

    /// A waker panic inside `source_failed` happens after every matching owner
    /// is invalidated, marked stale and queued for resynchronization, and after
    /// the owner lock is released.
    #[tokio::test]
    async fn panicked_source_failed_updates_all_owners_and_resyncs() {
        let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
        let books = Arc::new(BookRuntime::new(Arc::clone(&demand)));
        let sequencer = MarketEventSequencer::new(v1::ProducerIdentity {
            instance_id: "book-source-failed-panic".to_owned(),
        })
        .unwrap();
        let observe = |draft| {
            books
                .observe(
                    &sequencer.sequence(draft).unwrap(),
                    Ok(NativeBook::NotMaintained),
                )
                .unwrap();
        };
        let mut btc = SeededBook::open(&books, v1::ExiVenue::Binance, "binance", "BTCUSDT").await;
        let mut eth = SeededBook::open(&books, v1::ExiVenue::Binance, "binance", "ETHUSDT").await;
        observe(btc.snapshot(100));
        observe(eth.snapshot(200));
        assert_eq!(btc.next().await.state, v1::BookState::Current as i32);
        assert_eq!(eth.next().await.state, v1::BookState::Current as i32);

        btc.arm_panic();
        eth.arm_panic();
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            books.source_failed(
                &[btc.delta_feed.clone(), eth.delta_feed.clone()],
                source_problem("connection replaced".to_owned()),
            )
        }));
        assert!(failed.is_err(), "panicking waker must propagate");

        let pending = demand.pending_book_resyncs(v1::ExiVenue::Binance).unwrap();
        assert_eq!(pending.len(), 2, "both owners must request resync");
        assert!(books
            .generation(&btc.instrument.instrument_id)
            .unwrap()
            .is_some());
        assert_eq!(btc.next().await.state, v1::BookState::Stale as i32);
        assert_eq!(eth.next().await.state, v1::BookState::Stale as i32);
    }

    /// A waker panic when a released view's publisher drops leaves neither
    /// the owner nor its demand behind.
    #[tokio::test]
    async fn panicked_release_removes_owner_and_demand() {
        let demand = Arc::new(DemandManager::new([v1::ExiVenue::Binance]));
        let books = Arc::new(BookRuntime::new(Arc::clone(&demand)));
        let mut btc = SeededBook::open(&books, v1::ExiVenue::Binance, "binance", "BTCUSDT").await;
        btc.arm_panic();
        let released = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(btc.view)));
        assert!(released.is_err(), "panicking drop waker must propagate");
        assert_eq!(
            books.generation(&btc.instrument.instrument_id).unwrap(),
            None,
            "the owner must leave even when dropping the view panics"
        );
        assert!(
            demand
                .effective_snapshot_for_venue(v1::ExiVenue::Binance)
                .unwrap()
                .feed_keys
                .is_empty(),
            "demand must be cleared before the view drops"
        );
        assert!(
            demand
                .venue_trading_feed_keys(v1::ExiVenue::Binance)
                .unwrap()
                .is_empty(),
            "trading class must be cleared before the view drops"
        );
    }
}
