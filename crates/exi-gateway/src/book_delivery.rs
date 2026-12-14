//! Per-view book delivery. Ordinary snapshots coalesce; loss of continuity
//! cannot disappear behind a later recovery while a subscriber is rate limited.

// tonic 0.11 Status is unboxed (176 bytes).
#![allow(clippy::result_large_err)]

use exi_contract::{book_publish_interval_ns, v1, ValidateContract};
use futures_util::{task::AtomicWaker, Stream};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::{Instant, Sleep};
use tonic::Status;

#[derive(Default)]
struct PendingBookView {
    current: Option<Arc<v1::BookStreamItem>>,
    stale: Option<Arc<v1::BookStreamItem>>,
    last_stale: Option<bool>,
    failure: Option<Status>,
    closed: bool,
}

#[derive(Default)]
struct BookViewDelivery {
    pending: Mutex<PendingBookView>,
    wake: AtomicWaker,
}

pub(crate) struct BookViewPublisher(Arc<BookViewDelivery>);

/// Wakes one book view outside the runtime's `owners` lock.
pub(crate) struct BookWaker(Arc<BookViewDelivery>);

impl BookWaker {
    pub(crate) fn wake(self) {
        self.0.wake.wake();
    }
}

/// The stream itself owns the view's lifetime, including cancellation before
/// the first poll. No background task or owner lease keeps a dropped view alive.
pub struct BookSubscription {
    delivery: Arc<BookViewDelivery>,
    levels_per_side: Option<usize>,
    interval: Duration,
    next_current: Instant,
    timer: Pin<Box<Sleep>>,
    release: Option<Box<dyn FnOnce() + Send + Sync>>,
    finished: bool,
    last_published: Option<v1::BookStreamItem>,
}

pub(crate) fn book_view(
    request: &v1::BookSubscriptionRequest,
) -> Result<(BookViewPublisher, BookSubscription), Status> {
    request
        .validate_contract()
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let levels_per_side = match request.depth.as_ref() {
        Some(v1::book_subscription_request::Depth::LevelsPerSide(levels)) => Some(
            usize::try_from(*levels)
                .map_err(|_| Status::invalid_argument("book depth exceeds addressable size"))?,
        ),
        Some(v1::book_subscription_request::Depth::FullDepth(_)) => None,
        None => return Err(Status::invalid_argument("book depth is required")),
    };
    let interval_ns = book_publish_interval_ns(
        request
            .minimum_publish_interval
            .as_ref()
            .expect("validated book request has an interval"),
    )
    .map_err(|error| Status::invalid_argument(error.to_string()))?;
    let interval = Duration::from_nanos(interval_ns);
    let now = Instant::now();
    now.checked_add(interval).ok_or_else(|| {
        Status::invalid_argument("book interval exceeds the monotonic clock range")
    })?;
    let delivery = Arc::new(BookViewDelivery::default());
    Ok((
        BookViewPublisher(Arc::clone(&delivery)),
        BookSubscription {
            delivery,
            levels_per_side,
            interval,
            next_current: now,
            timer: Box::pin(tokio::time::sleep_until(now)),
            release: None,
            finished: false,
            last_published: None,
        },
    ))
}

impl BookViewPublisher {
    /// Queue `item` on this view and return its waker so callers can notify it
    /// after releasing locks.
    pub(crate) fn stage(&self, item: Arc<v1::BookStreamItem>) -> Result<Option<BookWaker>, Status> {
        let stale = match item.item.as_ref() {
            Some(v1::book_stream_item::Item::Snapshot(snapshot)) => {
                snapshot.state == v1::BookState::Stale as i32
            }
            Some(v1::book_stream_item::Item::Unavailable(_)) => true,
            None => return Err(Status::internal("book publication has no item")),
        };
        let mut pending = self
            .0
            .pending
            .lock()
            .map_err(|_| Status::internal("book delivery lock was poisoned"))?;
        if pending.closed || pending.failure.is_some() {
            return Ok(None);
        }
        let transition = stale && pending.last_stale != Some(true);
        pending.last_stale = Some(stale);
        if transition {
            pending.current = None;
            if pending.stale.is_some() {
                pending.failure = Some(Status::resource_exhausted(
                    "book subscriber did not drain continuity transitions",
                ));
            } else {
                pending.stale = Some(item);
            }
        } else {
            pending.current = Some(item);
        }
        Ok(pending
            .failure
            .is_none()
            .then(|| BookWaker(Arc::clone(&self.0))))
    }
}

impl Drop for BookViewPublisher {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.0.pending.lock() {
            pending.closed = true;
        }
        self.0.wake.wake();
    }
}

enum NextBookView {
    Send(Arc<v1::BookStreamItem>, bool),
    Wait,
    End,
    Fail(Status),
}

impl Stream for BookSubscription {
    type Item = Result<v1::BookStreamItem, Status>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }
        // Register before reading the mailbox, so publication between reading
        // it and returning Pending cannot leave the stream asleep.
        this.delivery.wake.register(context.waker());
        let next = match this.delivery.pending.lock() {
            Err(_) => NextBookView::Fail(Status::internal("book delivery lock was poisoned")),
            Ok(mut pending) => {
                if let Some(failure) = pending.failure.take() {
                    NextBookView::Fail(failure)
                } else if let Some(stale) = pending.stale.take() {
                    NextBookView::Send(stale, false)
                } else if pending.current.is_some() && Instant::now() >= this.next_current {
                    NextBookView::Send(pending.current.take().expect("current item exists"), true)
                } else if pending.closed {
                    NextBookView::End
                } else {
                    NextBookView::Wait
                }
            }
        };
        match next {
            NextBookView::Send(item, ordinary) => {
                let item = view_item(&item, this.levels_per_side);
                if ordinary
                    && this
                        .last_published
                        .as_ref()
                        .is_some_and(|previous| same_view(previous, &item))
                {
                    context.waker().wake_by_ref();
                    return Poll::Pending;
                }
                if ordinary {
                    let Some(deadline) = Instant::now().checked_add(this.interval) else {
                        this.finish();
                        return Poll::Ready(Some(Err(Status::internal(
                            "book publication deadline exceeded the monotonic clock range",
                        ))));
                    };
                    this.next_current = deadline;
                }
                this.last_published = Some(item.clone());
                Poll::Ready(Some(Ok(item)))
            }
            NextBookView::Wait => {
                // Arm a timer only while there is a coalesced item to deliver.
                // Idle views do not wake periodically.
                let has_current = match this.delivery.pending.lock() {
                    Ok(pending) => pending.current.is_some(),
                    Err(_) => {
                        context.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                };
                if has_current {
                    this.timer.as_mut().reset(this.next_current);
                    if this.timer.as_mut().poll(context).is_ready() {
                        context.waker().wake_by_ref();
                    }
                }
                Poll::Pending
            }
            NextBookView::End => {
                this.finish();
                Poll::Ready(None)
            }
            NextBookView::Fail(failure) => {
                this.finish();
                Poll::Ready(Some(Err(failure)))
            }
        }
    }
}

/// The outgoing snapshot for this view: the source item's header and only the
/// levels the view names, so a push copies the view rather than the raw book.
/// A full-depth view takes the whole item.
fn view_item(item: &v1::BookStreamItem, levels_per_side: Option<usize>) -> v1::BookStreamItem {
    let (Some(levels), Some(v1::book_stream_item::Item::Snapshot(snapshot))) =
        (levels_per_side, item.item.as_ref())
    else {
        return item.clone();
    };
    v1::BookStreamItem {
        item: Some(v1::book_stream_item::Item::Snapshot(v1::BookSnapshot {
            instrument: snapshot.instrument.clone(),
            state: snapshot.state,
            bid_levels: snapshot.bid_levels.iter().take(levels).cloned().collect(),
            ask_levels: snapshot.ask_levels.iter().take(levels).cloned().collect(),
            venue_timestamps: snapshot.venue_timestamps.clone(),
            venue_sequence: snapshot.venue_sequence,
            source_received_at: snapshot.source_received_at.clone(),
            coverage: snapshot.coverage.clone(),
            problem: snapshot.problem.clone(),
            observed_at: snapshot.observed_at.clone(),
            resync_count: snapshot.resync_count,
        })),
    }
}

/// Source traffic may change only levels outside this view, or only its as-of
/// point. Such traffic updates the owner but does not create another view push.
fn same_view(previous: &v1::BookStreamItem, next: &v1::BookStreamItem) -> bool {
    use v1::book_stream_item::Item;
    match (previous.item.as_ref(), next.item.as_ref()) {
        (Some(Item::Snapshot(previous)), Some(Item::Snapshot(next))) => {
            previous.instrument == next.instrument
                && previous.state == next.state
                && previous.bid_levels == next.bid_levels
                && previous.ask_levels == next.ask_levels
                && previous.coverage == next.coverage
                && previous.problem == next.problem
        }
        (Some(Item::Unavailable(previous)), Some(Item::Unavailable(next))) => {
            previous.instrument == next.instrument && previous.problem == next.problem
        }
        _ => false,
    }
}

impl BookSubscription {
    pub(crate) fn on_release(&mut self, release: impl FnOnce() + Send + Sync + 'static) {
        self.release = Some(Box::new(release));
    }

    fn finish(&mut self) {
        self.finished = true;
        self.last_published = None;
        if let Ok(mut pending) = self.delivery.pending.lock() {
            pending.closed = true;
            pending.current = None;
            pending.stale = None;
        }
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

impl Drop for BookSubscription {
    fn drop(&mut self) {
        self.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::{book_view, BookSubscription, BookViewPublisher};
    use exi_contract::v1;
    use futures_util::StreamExt;
    use std::sync::Arc;
    use std::time::Duration;

    const VIEW: usize = 3;

    fn instrument() -> v1::InstrumentIdentity {
        v1::InstrumentIdentity {
            instrument_id: "instrument://binance/spot/SYNTH".to_owned(),
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Spot as i32,
            venue_symbol: "SYNTH".to_owned(),
        }
    }

    fn request(depth: v1::book_subscription_request::Depth) -> v1::BookSubscriptionRequest {
        v1::BookSubscriptionRequest {
            instrument: Some(instrument()),
            depth: Some(depth),
            minimum_publish_interval: Some(v1::Duration {
                duration_value: 1,
                unit: v1::TimeUnit::Nanoseconds as i32,
            }),
            demand_class: v1::DemandClass::Ordinary as i32,
        }
    }

    fn level(index: u64) -> v1::DepthLevel {
        v1::DepthLevel {
            price: Some(v1::ExactDecimal {
                unscaled: vec![index as u8],
                scale: 0,
            }),
            quantity: Some(v1::ExactDecimal {
                unscaled: vec![index as u8],
                scale: 0,
            }),
            source_sequence: None,
        }
    }

    fn levels(count: usize, offset: u64) -> Vec<v1::DepthLevel> {
        (1..=count as u64)
            .map(|index| level(index + offset))
            .collect()
    }

    fn item(
        state: v1::BookState,
        bid_levels: Vec<v1::DepthLevel>,
        ask_levels: Vec<v1::DepthLevel>,
    ) -> Arc<v1::BookStreamItem> {
        Arc::new(v1::BookStreamItem {
            item: Some(v1::book_stream_item::Item::Snapshot(v1::BookSnapshot {
                instrument: Some(instrument()),
                state: state as i32,
                bid_levels,
                ask_levels,
                venue_timestamps: Vec::new(),
                venue_sequence: Some(1),
                source_received_at: None,
                coverage: None,
                problem: None,
                observed_at: None,
                resync_count: 0,
            })),
        })
    }

    fn stage(publisher: &BookViewPublisher, item: Arc<v1::BookStreamItem>) {
        if let Some(waker) = publisher.stage(item).unwrap() {
            waker.wake();
        }
    }

    async fn next(subscription: &mut BookSubscription) -> v1::BookStreamItem {
        tokio::time::timeout(Duration::from_secs(5), subscription.next())
            .await
            .expect("the view pushes within five seconds")
            .expect("the view stays open")
            .expect("the view does not fail")
    }

    fn snapshot(item: v1::BookStreamItem) -> v1::BookSnapshot {
        match item.item {
            Some(v1::book_stream_item::Item::Snapshot(snapshot)) => snapshot,
            other => panic!("the view pushes a snapshot, not {other:?}"),
        }
    }

    /// A bounded view pushes the first levels of the raw snapshot it holds.
    #[tokio::test]
    async fn a_bounded_view_pushes_only_the_levels_it_names() {
        let (publisher, mut subscription) = book_view(&request(
            v1::book_subscription_request::Depth::LevelsPerSide(VIEW as u32),
        ))
        .unwrap();
        stage(
            &publisher,
            item(v1::BookState::Current, levels(8, 0), levels(8, 100)),
        );
        let view = snapshot(next(&mut subscription).await);
        assert_eq!(view.bid_levels, levels(8, 0)[..VIEW]);
        assert_eq!(view.ask_levels, levels(8, 100)[..VIEW]);
    }

    /// A source change that touches only levels beyond the view is coalesced
    /// away; a change inside the view still pushes.
    #[tokio::test]
    async fn a_change_beyond_the_view_is_suppressed() {
        let (publisher, mut subscription) = book_view(&request(
            v1::book_subscription_request::Depth::LevelsPerSide(VIEW as u32),
        ))
        .unwrap();
        stage(
            &publisher,
            item(v1::BookState::Current, levels(8, 0), levels(8, 100)),
        );
        let first = snapshot(next(&mut subscription).await);

        stage(
            &publisher,
            item(v1::BookState::Current, levels(9, 0), levels(9, 100)),
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(50), subscription.next())
                .await
                .is_err(),
            "the deeper source must not reach a bounded view"
        );

        let mut bids = levels(8, 0);
        bids[0] = level(9_999);
        stage(
            &publisher,
            item(v1::BookState::Current, bids, levels(8, 100)),
        );
        let changed = snapshot(next(&mut subscription).await);
        assert_eq!(changed.bid_levels[0], level(9_999));
        assert_ne!(changed.bid_levels, first.bid_levels);
    }

    /// A stale transition bypasses the requested rate and arrives truncated.
    #[tokio::test]
    async fn a_stale_transition_pushes_immediately() {
        let mut request = request(v1::book_subscription_request::Depth::LevelsPerSide(
            VIEW as u32,
        ));
        request.minimum_publish_interval = Some(v1::Duration {
            duration_value: 60,
            unit: v1::TimeUnit::Seconds as i32,
        });
        let (publisher, mut subscription) = book_view(&request).unwrap();
        stage(
            &publisher,
            item(v1::BookState::Current, levels(8, 0), levels(8, 100)),
        );
        next(&mut subscription).await;

        stage(
            &publisher,
            item(v1::BookState::Stale, levels(8, 0), levels(8, 100)),
        );
        let stale = snapshot(next(&mut subscription).await);
        assert_eq!(stale.state, v1::BookState::Stale as i32);
        assert_eq!(stale.bid_levels, levels(8, 0)[..VIEW]);
        assert_eq!(stale.ask_levels, levels(8, 100)[..VIEW]);
    }

    /// A full-depth view keeps the whole raw snapshot.
    #[tokio::test]
    async fn a_full_depth_view_keeps_every_level() {
        let (publisher, mut subscription) = book_view(&request(
            v1::book_subscription_request::Depth::FullDepth(v1::FullBookDepth::default()),
        ))
        .unwrap();
        stage(
            &publisher,
            item(v1::BookState::Current, levels(8, 0), levels(9, 100)),
        );
        let view = snapshot(next(&mut subscription).await);
        assert_eq!(view.bid_levels, levels(8, 0));
        assert_eq!(view.ask_levels, levels(9, 100));
    }
}
