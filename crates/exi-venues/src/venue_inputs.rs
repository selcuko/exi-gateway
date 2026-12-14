//! Counts of actual venue inputs, independent of consumer delivery and caches,
//! and the response time of each venue REST answer.

use exi_contract::v1;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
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

/// What became of one observed venue answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// EXI expressed the answer. A venue error EXI typed is decoded.
    Decoded,
    /// EXI could not express the answer.
    Refused,
    /// The read ended in an error after the answer arrived.
    Failed,
    /// The read was abandoned before EXI classified the answer.
    Cancelled,
}

impl Outcome {
    /// Every outcome, in the order `/metrics` prints them.
    pub const ALL: [Self; 4] = [Self::Decoded, Self::Refused, Self::Failed, Self::Cancelled];

    /// The lowercase label `/metrics` gives this outcome.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Decoded => "decoded",
            Self::Refused => "refused",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// The number of outcomes every cell counts.
const OUTCOMES: usize = Outcome::ALL.len();

/// One cell's counts. A recorder that counts often keeps the handle and adds
/// without taking the process-wide lock.
#[derive(Default)]
pub struct CellCounts {
    outcomes: [AtomicU64; OUTCOMES],
}

impl CellCounts {
    pub fn add(&self, outcome: Outcome, count: u64) {
        self.outcomes[outcome.index()].fetch_add(count, Ordering::Relaxed);
    }

    fn snapshot(&self) -> [u64; OUTCOMES] {
        std::array::from_fn(|index| self.outcomes[index].load(Ordering::Relaxed))
    }
}

#[derive(Default)]
pub struct VenueInputs {
    counts: Mutex<BTreeMap<Cell, Arc<CellCounts>>>,
    response_times: Mutex<BTreeMap<Cell, ResponseTimes>>,
}

impl VenueInputs {
    /// One cell's counters, for a recorder that keeps the handle and counts
    /// without the process-wide lock.
    pub fn counters(&self, cell: Cell) -> Arc<CellCounts> {
        Arc::clone(
            self.counts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(cell)
                .or_default(),
        )
    }

    pub fn record(&self, cell: Cell, outcome: Outcome, count: u64) {
        self.counters(cell).add(outcome, count);
    }

    pub fn snapshot(&self) -> BTreeMap<Cell, [u64; OUTCOMES]> {
        self.counts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(cell, counts)| (cell.clone(), counts.snapshot()))
            .collect()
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
    /// `outcome` classifies the read's answers the decoder did not: a read that
    /// expressed its answer is decoded, one whose answer could not be expressed
    /// is refused, and one that ended in an error after the answer arrived is
    /// failed.
    pub async fn rest<T>(
        self: &Arc<Self>,
        venue: v1::ExiVenue,
        market: v1::MarketType,
        item: impl Into<String>,
        read: impl Future<Output = T>,
        outcome: impl FnOnce(&T) -> Outcome,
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
                let outcome = outcome(&result);
                let failed = {
                    let mut answers = observation
                        .answers
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let mut failed = 0;
                    for answer in answers.iter_mut() {
                        if answer.is_none() {
                            *answer = Some(outcome);
                            if outcome == Outcome::Failed {
                                failed += 1;
                            }
                        }
                    }
                    failed
                };
                if failed > 0 {
                    let (venue, market) = observation.cell.venue_market();
                    tracing::warn!(
                        venue = venue.as_str(),
                        market = market.as_str(),
                        item = observation.cell.item.as_str(),
                        answers = failed,
                        "venue read failed after its answer arrived"
                    );
                }
                result
            })
            .await
    }
}

/// The outcome for a read's answers: decoded when the read succeeded, failed
/// when it ended in an error after an answer arrived.
pub fn read_outcome<T, E>(result: &Result<T, E>) -> Outcome {
    if result.is_ok() {
        Outcome::Decoded
    } else {
        Outcome::Failed
    }
}

struct RestObservation {
    inputs: Arc<VenueInputs>,
    cell: Cell,
    answers: Mutex<Vec<Option<Outcome>>>,
}

impl Drop for RestObservation {
    fn drop(&mut self) {
        let mut cancelled = 0;
        for answer in self
            .answers
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            let outcome = match *answer {
                Some(outcome) => outcome,
                None => {
                    cancelled += 1;
                    Outcome::Cancelled
                }
            };
            self.inputs.record(self.cell.clone(), outcome, 1);
        }
        if cancelled > 0 {
            let (venue, market) = self.cell.venue_market();
            tracing::warn!(
                venue = venue.as_str(),
                market = market.as_str(),
                item = self.cell.item.as_str(),
                answers = cancelled,
                "venue read was cancelled after its answer arrived"
            );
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
    outcome: impl FnOnce(&T) -> Outcome,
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
                    outcome,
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
                .push((!status.is_success()).then_some(Outcome::Decoded));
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
    mark_last(Outcome::Decoded);
}

/// An answer EXI could not express: an unrepresentable row.
pub fn rest_refused() {
    mark_last(Outcome::Refused);
}

fn mark_last(outcome: Outcome) {
    let _ = REST_INPUT.try_with(|observation| {
        if let Some(answer) = observation
            .answers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .last_mut()
        {
            *answer = Some(outcome);
        }
    });
}

pub fn enum_label(name: &str, prefix: &str) -> String {
    name.strip_prefix(prefix)
        .unwrap_or(name)
        .to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;

    fn cell() -> Cell {
        Cell {
            venue: v1::ExiVenue::Bybit as i32,
            market: v1::MarketType::Spot as i32,
            surface: "rest",
            item: "list_open_orders".to_owned(),
        }
    }

    fn counts(inputs: &VenueInputs) -> [u64; OUTCOMES] {
        inputs.snapshot().remove(&cell()).unwrap_or_default()
    }

    fn answer(status: StatusCode) {
        RestRequest::start().received(status);
    }

    #[tokio::test]
    async fn a_typed_venue_error_answer_is_decoded() {
        let inputs = Arc::new(VenueInputs::default());
        let result = inputs
            .rest(
                v1::ExiVenue::Bybit,
                v1::MarketType::Spot,
                "list_open_orders",
                async {
                    answer(StatusCode::BAD_REQUEST);
                    Err::<(), ()>(())
                },
                read_outcome,
            )
            .await;
        assert!(result.is_err());
        assert_eq!(counts(&inputs), [1, 0, 0, 0]);
    }

    #[tokio::test]
    async fn a_refused_answer_is_refused() {
        let inputs = Arc::new(VenueInputs::default());
        inputs
            .rest(
                v1::ExiVenue::Bybit,
                v1::MarketType::Spot,
                "list_open_orders",
                async {
                    answer(StatusCode::OK);
                    rest_refused();
                },
                |_| Outcome::Decoded,
            )
            .await;
        assert_eq!(counts(&inputs), [0, 1, 0, 0]);
    }

    #[tokio::test]
    async fn an_answered_read_that_ends_in_an_error_is_failed() {
        let inputs = Arc::new(VenueInputs::default());
        let result = inputs
            .rest(
                v1::ExiVenue::Bybit,
                v1::MarketType::Spot,
                "list_open_orders",
                async {
                    answer(StatusCode::OK);
                    Err::<(), ()>(())
                },
                read_outcome,
            )
            .await;
        assert!(result.is_err());
        assert_eq!(counts(&inputs), [0, 0, 1, 0]);
    }

    #[tokio::test]
    async fn a_cancelled_read_is_cancelled() {
        let inputs = Arc::new(VenueInputs::default());
        let (answered, wait) = tokio::sync::oneshot::channel();
        let task = {
            let inputs = Arc::clone(&inputs);
            tokio::spawn(async move {
                inputs
                    .rest(
                        v1::ExiVenue::Bybit,
                        v1::MarketType::Spot,
                        "list_open_orders",
                        async move {
                            answer(StatusCode::OK);
                            let _ = answered.send(());
                            std::future::pending::<()>().await;
                        },
                        |_| Outcome::Decoded,
                    )
                    .await
            })
        };
        wait.await.unwrap();
        task.abort();
        let _ = task.await;
        assert_eq!(counts(&inputs), [0, 0, 0, 1]);
    }

    #[test]
    fn one_cells_counts_are_shared_across_handles() {
        let inputs = VenueInputs::default();
        inputs.counters(cell()).add(Outcome::Decoded, 2);
        inputs.counters(cell()).add(Outcome::Failed, 1);
        assert_eq!(counts(&inputs), [2, 0, 1, 0]);
    }
}
