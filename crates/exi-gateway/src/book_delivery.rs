//! Per-view book delivery. Ordinary snapshots coalesce; loss of continuity
//! cannot disappear behind a later recovery while a subscriber is rate limited.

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
                let mut item = (*item).clone();
                if let (Some(levels), Some(v1::book_stream_item::Item::Snapshot(snapshot))) =
                    (this.levels_per_side, item.item.as_mut())
                {
                    snapshot.bid_levels.truncate(levels);
                    snapshot.ask_levels.truncate(levels);
                }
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
