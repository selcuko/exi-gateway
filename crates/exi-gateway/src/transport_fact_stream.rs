//! The operator's transport-fact stream and the consumer-stream facts it
//! carries.

use crate::measurements::{Measurements, StreamCounters};
use exi_contract::v1;
use exi_contract::v1::transport_fact_item::Item;
use exi_venues::TransportFacts;
use prost::Message;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::Stream;
use tonic::{Code, Status};

pub type TransportFactStream =
    Pin<Box<dyn Stream<Item = Result<v1::TransportFactItem, Status>> + Send + 'static>>;

/// The facts open now, `current_facts_sent`, then every change. A subscriber
/// that falls behind has its stream ended and subscribes again.
// tonic 0.11 Status is unboxed (176 bytes).
#[allow(clippy::result_large_err)]
pub fn transport_fact_stream(
    facts: &TransportFacts,
    producer: &v1::ProducerIdentity,
) -> Result<TransportFactStream, Status> {
    let now = crate::clock::producer_timestamp_now()
        .map_err(|error| Status::internal(format!("EXI clock: {error}")))?;
    let now_epoch_ms = crate::clock::epoch_ms_now()
        .map_err(|error| Status::internal(format!("EXI clock: {error}")))?;
    let (open, changes) = facts.subscribe(now_epoch_ms);
    let sent = v1::TransportFactItem {
        item: Some(Item::CurrentFactsSent(v1::CurrentTransportFactsSent {
            sent_at: Some(now),
            producer: Some(producer.clone()),
        })),
    };
    let current = tokio_stream::iter(open.into_iter().chain(std::iter::once(sent)).map(Ok));
    // Tonic ends the response at the first error, so a lagging subscriber
    // receives its reason and nothing after it.
    let later = tokio_stream::StreamExt::map(BroadcastStream::new(changes), |change| {
        change.map_err(|BroadcastStreamRecvError::Lagged(missed)| {
            tracing::warn!(
                missed,
                "the transport-fact subscriber fell behind; its stream ends"
            );
            Status::resource_exhausted("the transport-fact subscriber fell behind; subscribe again")
        })
    });
    Ok(Box::pin(tokio_stream::StreamExt::chain(current, later)))
}

/// Publishes a consumer stream's fact when it opens, and again with its close
/// time when the stream is dropped. While open, the stream's counts are on
/// `/metrics`.
pub struct ConsumerStreamGuard {
    facts: Arc<TransportFacts>,
    fact: v1::ConsumerStreamFact,
    measurements: Arc<Measurements>,
    counters: Arc<StreamCounters>,
}

impl ConsumerStreamGuard {
    /// `fact` carries everything but its stream id and times.
    pub fn open(
        facts: Arc<TransportFacts>,
        measurements: Arc<Measurements>,
        mut fact: v1::ConsumerStreamFact,
    ) -> Self {
        fact.stream_id = facts.next_stream_id();
        let counters = measurements.open_stream(fact.stream_id, &fact.client_id, fact.kind());
        match crate::clock::producer_timestamp_now() {
            Ok(opened_at) => {
                fact.opened_at = Some(opened_at);
                facts.publish(Item::ConsumerStream(Box::new(fact.clone())));
            }
            Err(error) => {
                tracing::error!(%error, "a consumer stream fact has no observation time");
            }
        }
        Self {
            facts,
            fact,
            measurements,
            counters,
        }
    }

    #[must_use]
    pub fn counters(&self) -> Arc<StreamCounters> {
        Arc::clone(&self.counters)
    }

    fn record<T: ConsumerStreamItem>(&self, item: &Result<T, Status>) {
        let fell_behind = match item {
            Ok(item) => {
                self.counters.sent(item.wire_len());
                item.ends_behind()
            }
            Err(status) => status.code() == Code::ResourceExhausted,
        };
        if fell_behind {
            self.measurements
                .stream_fell_behind(&self.fact.client_id, self.fact.kind());
        }
    }
}

impl Drop for ConsumerStreamGuard {
    fn drop(&mut self) {
        self.measurements.close_stream(self.fact.stream_id);
        if self.fact.opened_at.is_none() {
            return;
        }
        match crate::clock::producer_timestamp_now() {
            Ok(closed_at) => {
                let mut fact = self.fact.clone();
                fact.closed_at = Some(closed_at);
                self.facts.publish(Item::ConsumerStream(Box::new(fact)));
            }
            Err(error) => {
                tracing::error!(%error, "a closed consumer stream fact has no observation time");
            }
        }
    }
}

/// An item a consumer stream sends. `wire_len` is the item's encoded length,
/// which a stream item may compute without materializing an owned message; the
/// item that ends a stream because its consumer fell behind says so.
pub trait ConsumerStreamItem {
    fn wire_len(&self) -> usize;

    fn ends_behind(&self) -> bool {
        false
    }
}

impl ConsumerStreamItem for v1::MarketStreamItem {
    fn wire_len(&self) -> usize {
        self.encoded_len()
    }

    fn ends_behind(&self) -> bool {
        matches!(
            &self.item,
            Some(v1::market_stream_item::Item::Gap(gap))
                if gap.cause == v1::FeedGapCause::SubscriberOverflow as i32
        )
    }
}

impl ConsumerStreamItem for crate::MarketStreamDelivery {
    fn wire_len(&self) -> usize {
        self.wire_len()
    }

    fn ends_behind(&self) -> bool {
        match self {
            Self::Event(_) => false,
            Self::Status(item) => item.ends_behind(),
        }
    }
}

impl ConsumerStreamItem for v1::PrivateStreamItem {
    fn wire_len(&self) -> usize {
        self.encoded_len()
    }
}

impl ConsumerStreamItem for v1::BookStreamItem {
    fn wire_len(&self) -> usize {
        self.encoded_len()
    }
}

/// A consumer stream that counts what it sends and publishes its close when
/// it is dropped.
pub struct TrackedStream<S> {
    inner: S,
    guard: ConsumerStreamGuard,
}

impl<S> TrackedStream<S> {
    pub fn new(inner: S, guard: ConsumerStreamGuard) -> Self {
        Self { inner, guard }
    }
}

impl<S, T> Stream for TrackedStream<S>
where
    S: Stream<Item = Result<T, Status>> + Unpin,
    T: ConsumerStreamItem,
{
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = Pin::new(&mut self.inner).poll_next(cx);
        if let Poll::Ready(Some(item)) = &polled {
            self.guard.record(item);
        }
        polled
    }
}
