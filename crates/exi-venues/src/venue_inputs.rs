//! Counts of actual venue inputs, independent of consumer delivery and caches,
//! and the response time of each venue REST answer.

use exi_contract::v1;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Upper bounds, in seconds, of the venue REST response-time buckets. A round
/// trip to Binance futures REST through its CDN is about a quarter second, and
/// between 0.2 and 1.5 s the bounds keep answers one, two and three such round
/// trips long apart; the last is the ten-second history request timeout.
pub const REST_RESPONSE_BOUNDS_SECONDS: [f64; 12] = [
    0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.75, 1.0, 1.5, 2.5, 5.0, 10.0,
];

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cell {
    pub venue: i32,
    pub market: i32,
    pub surface: &'static str,
    pub item: String,
}

impl Cell {
    /// The contract's lowercase venue and market names that label the cell.
    #[must_use]
    pub fn venue_market(&self) -> (String, String) {
        let venue = v1::ExiVenue::try_from(self.venue).expect("typed venue input");
        let market = v1::MarketType::try_from(self.market).expect("typed venue market");
        (
            enum_label(venue.as_str_name(), "EXI_VENUE_"),
            enum_label(market.as_str_name(), "MARKET_TYPE_"),
        )
    }
}

/// One cell's venue REST response times, from the send to the response
/// headers.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResponseTimes {
    /// Answers above the previous bound and at or below this one. An answer
    /// above the last bound is in `count` only.
    pub buckets: [u64; REST_RESPONSE_BOUNDS_SECONDS.len()],
    pub count: u64,
    pub sum: Duration,
}

#[derive(Default)]
pub struct VenueInputs {
    counts: Mutex<BTreeMap<Cell, [u64; 2]>>,
    response_times: Mutex<BTreeMap<Cell, ResponseTimes>>,
}

impl VenueInputs {
    pub fn record(&self, cell: Cell, decoded: bool, count: u64) {
        self.counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(cell)
            .or_default()[usize::from(!decoded)] += count;
    }

    pub fn snapshot(&self) -> BTreeMap<Cell, [u64; 2]> {
        self.counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn response_times(&self) -> BTreeMap<Cell, ResponseTimes> {
        self.response_times
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn observe_response(&self, cell: &Cell, elapsed: Duration) {
        let mut response_times = self
            .response_times
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let times = response_times.entry(cell.clone()).or_default();
        let seconds = elapsed.as_secs_f64();
        if let Some(bucket) = REST_RESPONSE_BOUNDS_SECONDS
            .iter()
            .position(|bound| seconds <= *bound)
        {
            times.buckets[bucket] += 1;
        }
        times.count += 1;
        times.sum += elapsed;
    }

    /// The scope ends at the venue decoder, before persistence or publication.
    /// Only HTTP responses observed inside it contribute; local answers do not.
    pub async fn rest<T>(
        self: &Arc<Self>,
        venue: v1::ExiVenue,
        market: v1::MarketType,
        item: impl Into<String>,
        read: impl Future<Output = T>,
        decoded: impl FnOnce(&T) -> bool,
    ) -> T {
        let observation = Arc::new(RestObservation {
            inputs: Arc::clone(self),
            cell: Cell {
                venue: venue as i32,
                market: market as i32,
                surface: "rest",
                item: item.into(),
            },
            answers: Mutex::new(Vec::new()),
        });
        REST_INPUT
            .scope(Arc::clone(&observation), async {
                let result = read.await;
                let decoded = decoded(&result);
                for answer in observation
                    .answers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .iter_mut()
                {
                    if answer.is_none() {
                        *answer = Some(decoded);
                    }
                }
                result
            })
            .await
    }
}

struct RestObservation {
    inputs: Arc<VenueInputs>,
    cell: Cell,
    answers: Mutex<Vec<Option<bool>>>,
}

impl Drop for RestObservation {
    fn drop(&mut self) {
        for decoded in self
            .answers
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            self.inputs
                .record(self.cell.clone(), decoded.unwrap_or(false), 1);
        }
    }
}

tokio::task_local! {
    static REST_INPUT: Arc<RestObservation>;
    static COMMAND: ();
}

/// A command's own venue requests count and are timed like a read's, but
/// neither they nor their rate permits have spans: the spans time reads.
pub async fn command<T>(command: impl Future<Output = T>) -> T {
    COMMAND.scope((), command).await
}

/// One execution call's venue work: a call that carries a mutation is a
/// command.
pub async fn execution<T>(
    call: &crate::venue::language::ExecutionCall,
    work: impl Future<Output = T>,
) -> T {
    if call.mutation().is_some() {
        command(work).await
    } else {
        work.await
    }
}

/// A maintenance read has its own operation cell inside the caller's scope.
pub async fn rest_operation<T>(
    item: &'static str,
    read: impl Future<Output = T>,
    decoded: impl FnOnce(&T) -> bool,
) -> T {
    match REST_INPUT.try_with(Arc::clone) {
        Ok(parent) => {
            parent
                .inputs
                .rest(
                    v1::ExiVenue::try_from(parent.cell.venue).expect("typed venue input"),
                    v1::MarketType::try_from(parent.cell.market).expect("typed venue market"),
                    item,
                    read,
                    decoded,
                )
                .await
        }
        Err(_) => read.await,
    }
}

/// The wait for one rate permit of the current REST read: a span under the
/// caller's span, labelled with the read's cell, that ends when dropped.
#[must_use]
pub fn permit_span() -> tracing::Span {
    cell_span("venue.rest.permit")
}

/// One venue request of the current REST read. Its span, under the caller's
/// span, runs from `start` through the response body and ends when this is
/// dropped; its response time runs from `start` to the response headers.
pub struct RestRequest {
    span: tracing::Span,
    sent: Instant,
}

impl RestRequest {
    /// Called just before the request is sent.
    #[must_use]
    pub fn start() -> Self {
        Self {
            span: cell_span("venue.rest.request"),
            sent: Instant::now(),
        }
    }

    /// Called only after an HTTP response arrives, never at request
    /// admission. An error status is the venue's typed answer, so it counts
    /// as decoded.
    pub fn received(&self, status: reqwest::StatusCode) {
        let elapsed = self.sent.elapsed();
        let _ = REST_INPUT.try_with(|observation| {
            observation
                .answers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((!status.is_success()).then_some(true));
            observation
                .inputs
                .observe_response(&observation.cell, elapsed);
        });
        self.span
            .record("http.response.status_code", status.as_u16());
    }
}

/// A span only inside a traced call's REST read: a command or background work
/// outside any trace records none.
fn cell_span(name: &'static str) -> tracing::Span {
    if tracing::Span::current().is_none() || COMMAND.try_with(|()| ()).is_ok() {
        return tracing::Span::none();
    }
    REST_INPUT
        .try_with(|observation| {
            let (venue, market) = observation.cell.venue_market();
            tracing::info_span!(
                "venue_rest",
                otel.name = name,
                venue = venue.as_str(),
                market = market.as_str(),
                item = observation.cell.item.as_str(),
                http.response.status_code = tracing::field::Empty,
            )
        })
        .unwrap_or_else(|_| tracing::Span::none())
}

/// A venue error that EXI typed from its native code counts as decoded.
pub fn rest_decoded() {
    mark_last(true);
}

/// An answer EXI could not express: an unrepresentable row.
pub fn rest_refused() {
    mark_last(false);
}

fn mark_last(decoded: bool) {
    let _ = REST_INPUT.try_with(|observation| {
        if let Some(answer) = observation
            .answers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .last_mut()
        {
            *answer = Some(decoded);
        }
    });
}

pub fn enum_label(name: &str, prefix: &str) -> String {
    name.strip_prefix(prefix)
        .unwrap_or(name)
        .to_ascii_lowercase()
}
