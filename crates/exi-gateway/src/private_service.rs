//! The private stream of one account, scoped per venue private source.
//!
//! A source is one venue private session with its wallet and markets. Each
//! source runs its own worker loop and owns its epoch, state, gap, correction
//! round, account picture and record problems. A down source, a rejected
//! frame, a sequence gap or a failed correction changes only that source. A
//! subscriber receives the statuses of the sources covering its scopes; a
//! lagging subscriber ends only its own stream.

mod picture;

mod overflow;
pub(crate) use overflow::OverflowFile;
mod publisher;
use publisher::*;
mod source;
use source::*;
mod round;
use round::*;

use crate::clock::producer_timestamp_now;
use crate::execution::{
    dependency_problem, invalid_problem, retryable_failure, terminal_failure, unsupported_failure,
};
use crate::fact_store::{CorrectionInstrument, FactStore, FactStoreError};
use crate::private_stream::{PrivateStreamCoordinator, SourceFact};
use crate::rest_authority::AuthenticatedTransportCallOrigin;
use crate::venue_execution::{
    AccountProjectionRead, NativeVenueExecution, CORRECTION_FALLBACK_MS, PROMPT_CORRECTION_MS,
};
use crate::{PrivateStreamError, RestAuthority, RestOrigin, VenueConfig};
use exi_contract::v1;
use exi_contract::ValidateContract;
use exi_venues::namespaces::Namespaces;
use exi_venues::venue::language::{authentication_failure, problem, EXI_POSTPONED_ERROR_ID};
use exi_venues::venue::private_runner::{
    epoch_ms, session_proved_healthy, wait_for_reconnect, PrivateRestScope, PrivateSource,
    PrivateSourceEvent,
};
use exi_venues::venue::private_seam::PrivateConnector;
use exi_venues::PrivateFrameOutcome;
use futures_util::FutureExt;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicI64, AtomicPtr, Ordering};
use std::sync::{Arc, Mutex as SyncMutex, PoisonError};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

// A waiter past this deadline evidences a held-across-await defect; the owner callsite is logged so a wedge names its holder.
const PRIVATE_STATE_LOCK_STALL_WARNING: Duration = Duration::from_secs(5);

const PRIVATE_BROADCAST_CAPACITY: usize = 4_096;
const PRIVATE_SUBSCRIBER_CAPACITY: usize = 1_024;
const PRIVATE_SOURCE_CAPACITY: usize = 4_096;
const PRIVATE_COMMAND_CAPACITY: usize = 64;
// The fills and native execution entries one source queues for the store, by
// count and by encoded size. Past either, the next correction reads the fact's
// instrument from the venue again instead.
const PENDING_FACTS: usize = 4_096;
const PENDING_BYTES: usize = 8 << 20;
// The refused facts one source keeps, one per instrument and fact kind.
const REFUSED_FACTS: usize = 256;
// One correction round's venue reads stop at this deadline.
const CORRECTION_ROUND_DEADLINE: Duration = Duration::from_secs(55);
const CORRECTION_WAIT_LIMIT: Duration = Duration::from_secs(60);
// 7332 was the repair read's clock refusal; 7333 names a rejected private frame.
const PRIVATE_FRAME_REJECTED_ERROR_ID: u32 = 7_333;

/// State behind a sync mutex with owner attribution: sections never await,
/// and an async mutex's wait queue starves waiters under cancellation churn.
struct TrackedMutex<T> {
    inner: SyncMutex<T>,
    owner_callsite: AtomicPtr<std::panic::Location<'static>>,
    owner_since_ms: AtomicI64,
}

struct TrackedGuard<'a, T> {
    mutex: &'a TrackedMutex<T>,
    guard: std::sync::MutexGuard<'a, T>,
}

impl<T> std::ops::Deref for TrackedGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T> std::ops::DerefMut for TrackedGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

impl<T> Drop for TrackedGuard<'_, T> {
    fn drop(&mut self) {
        self.mutex.owner_since_ms.store(0, Ordering::Release);
    }
}

impl<T> TrackedMutex<T> {
    fn new(state: T) -> Self {
        Self {
            inner: SyncMutex::new(state),
            owner_callsite: AtomicPtr::new(std::ptr::null_mut()),
            owner_since_ms: AtomicI64::new(0),
        }
    }

    #[track_caller]
    fn lock(&self) -> TrackedGuard<'_, T> {
        let waiter = std::panic::Location::caller();
        let waited = std::time::Instant::now();
        // Poisoning is meaningless here: sections are short, pure state mutations.
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let waited = waited.elapsed();
        if waited >= PRIVATE_STATE_LOCK_STALL_WARNING {
            let owner = self.owner_callsite.load(Ordering::Acquire);
            let owner_label = if owner.is_null() {
                "unknown".to_owned()
            } else {
                let location = unsafe { &*owner };
                format!("{}:{}", location.file(), location.line())
            };
            tracing::error!(
                waiter = %format!("{}:{}", waiter.file(), waiter.line()),
                prior_owner = %owner_label,
                waited_ms = waited.as_millis() as u64,
                "private-state mutex acquire stalled past deadline"
            );
        }
        self.owner_callsite.store(
            waiter as *const std::panic::Location<'static> as *mut std::panic::Location<'static>,
            Ordering::Release,
        );
        self.owner_since_ms.store(epoch_ms(), Ordering::Release);
        TrackedGuard { mutex: self, guard }
    }
}

#[derive(Debug, Error)]
pub(crate) enum PrivateServiceError {
    #[error("private-stream account is not configured")]
    NotConfigured,
    #[error("private-stream runtime is not active")]
    NotActive,
    #[error("private-stream subscription names a scope no private source of this account carries")]
    InvalidScope,
    #[error("private-stream connector construction failed")]
    ConnectorConstruction,
    #[error("private-stream runtime is already active")]
    AlreadyActive,
    #[error("a private source worker exited before shutdown")]
    WorkerExited,
    #[error("private-stream runtime lock is poisoned")]
    RuntimeLockPoisoned,
    #[error(transparent)]
    Stream(#[from] PrivateStreamError),
    #[error(transparent)]
    Contract(#[from] exi_contract::ContractValidationError),
}

/// Why the account picture does not answer a read of one scope.
#[derive(Debug, Clone)]
pub(crate) enum PictureRefusal {
    /// No private source of this account carries the wallet and market.
    NotCarried,
    /// The venue refused the credentials of the source that carries it.
    Authentication(v1::Problem),
    /// The source has not observed the scope, or its correction failed.
    Unavailable(v1::Problem),
}

impl PictureRefusal {
    pub(crate) fn failure(self, operation: v1::ExecutionOperation) -> v1::OperationFailure {
        match self {
            Self::NotCarried => unsupported_failure(
                operation,
                "no private source of this account carries the wallet and market",
            ),
            Self::Authentication(problem) => authentication_failure(problem),
            Self::Unavailable(problem)
                if problem.retry_disposition == v1::RetryDisposition::Terminal as i32 =>
            {
                terminal_failure(problem)
            }
            Self::Unavailable(problem) => retryable_failure(problem),
        }
    }
}

/// Why one venue fact is not in the durable record. Its problem names the fact.
#[derive(Debug, Clone)]
pub(crate) enum FactRecordProblem {
    /// The store did not answer; the fact is written again at the next
    /// correction of its source.
    Unavailable(v1::Problem),
    /// The store refuses the fact itself; it is reported and never retried.
    Refused(v1::Problem),
}

impl FactRecordProblem {
    fn from_store(fact: &str, error: &FactStoreError) -> Self {
        let problem = named_problem(fact, error.problem());
        if error.is_deterministic() {
            Self::Refused(problem)
        } else {
            Self::Unavailable(problem)
        }
    }

    pub(crate) fn into_problem(self) -> v1::Problem {
        match self {
            Self::Unavailable(problem) | Self::Refused(problem) => problem,
        }
    }
}

fn named_problem(fact: &str, mut problem: v1::Problem) -> v1::Problem {
    problem.detail = format!("{fact} was not recorded: {}", problem.detail);
    problem
}

/// Which durable facts a read answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FactKind {
    Order,
    Fill,
    NativeEntry,
    Transfer,
}

/// The identity of one durable fact: its instrument and kind, so its record
/// problem is charged to that fact and read only where it applies. Its name
/// is built only when a problem names it (`fact_name`).
#[derive(Debug, Clone)]
struct FactIdentity {
    instrument_id: Option<String>,
    kind: FactKind,
    /// The fact carries the identity the record keys it by.
    keyed: bool,
}

/// The identity of a durable fact; `None` for a payload the record does not
/// hold.
fn fact_identity(payload: &v1::private_event_payload::Payload) -> Option<FactIdentity> {
    use v1::private_event_payload::Payload;
    match payload {
        Payload::Order(record) => {
            let reference = record.order.as_ref();
            let instrument_id = reference
                .and_then(|reference| reference.instrument.as_ref())
                .map(|instrument| instrument.instrument_id.clone());
            let id = reference.and_then(|reference| {
                reference
                    .exchange_order_id
                    .as_deref()
                    .or(reference.client_order_id.as_deref())
            });
            Some(FactIdentity {
                keyed: id.is_some() && instrument_id.is_some(),
                instrument_id,
                kind: FactKind::Order,
            })
        }
        Payload::NativeExecutionEntry(entry) => {
            let instrument_id = entry
                .instrument
                .as_ref()
                .map(|instrument| instrument.instrument_id.clone());
            Some(FactIdentity {
                keyed: instrument_id.is_some() && !entry.entry_id.is_empty(),
                instrument_id,
                kind: FactKind::NativeEntry,
            })
        }
        Payload::Fill(fill) => {
            let instrument_id = fill
                .instrument
                .as_ref()
                .map(|instrument| instrument.instrument_id.clone());
            Some(FactIdentity {
                keyed: instrument_id.is_some() && !fill.trade_id.is_empty(),
                instrument_id,
                kind: FactKind::Fill,
            })
        }
        Payload::TransferUpdate(update) => Some(FactIdentity {
            instrument_id: None,
            kind: FactKind::Transfer,
            keyed: update.transfer.is_some(),
        }),
        _ => None,
    }
}

/// The name a record problem gives one durable fact.
fn fact_name(
    scope: &v1::ExecutionAccountScope,
    payload: &v1::private_event_payload::Payload,
) -> String {
    use v1::private_event_payload::Payload;
    match payload {
        Payload::Order(record) => {
            let reference = record.order.as_ref();
            let instrument = reference
                .and_then(|reference| reference.instrument.as_ref())
                .map(|instrument| instrument.instrument_id.as_str());
            let id = reference.and_then(|reference| {
                reference
                    .exchange_order_id
                    .as_deref()
                    .or(reference.client_order_id.as_deref())
            });
            match (id, instrument) {
                (Some(id), Some(instrument)) => format!(
                    "order {id} of {instrument} in wallet {}",
                    wallet_name(scope.wallet)
                ),
                _ => format!(
                    "an order in wallet {} without its identity",
                    wallet_name(scope.wallet)
                ),
            }
        }
        Payload::NativeExecutionEntry(entry) => {
            format!("native execution entry {}", entry.entry_id)
        }
        Payload::Fill(fill) => match &fill.instrument {
            Some(instrument) => format!(
                "fill {} of order {} on {}",
                fill.trade_id, fill.exchange_order_id, instrument.instrument_id
            ),
            None => format!(
                "fill {} of order {} without its instrument",
                fill.trade_id, fill.exchange_order_id
            ),
        },
        Payload::TransferUpdate(update) => match update.transfer.as_ref() {
            Some(transfer) => format!(
                "transfer {} of {}",
                transfer
                    .exchange_transfer_id
                    .as_deref()
                    .unwrap_or("without a venue id"),
                transfer.asset
            ),
            None => "a transfer update without its transfer".to_owned(),
        },
        _ => "a private event".to_owned(),
    }
}

fn native_entry_history(instrument: &v1::InstrumentIdentity) -> bool {
    exi_contract::native_execution_entries_only(
        v1::ExiVenue::try_from(instrument.venue).unwrap_or_default(),
        v1::MarketType::try_from(instrument.market_type).unwrap_or_default(),
    )
}

fn wallet_name(wallet: i32) -> &'static str {
    v1::WalletKind::try_from(wallet).map_or("UNKNOWN", |wallet| wallet.as_str_name())
}

/// A fact the store did not answer for, kept until its own write succeeds.
#[derive(Clone)]
struct PendingFact {
    scope: v1::ExecutionAccountScope,
    payload: v1::private_event_payload::Payload,
    identity: FactIdentity,
    problem: v1::Problem,
}

/// Keep a source's store answer: a written fact clears the unanswered mark,
/// and the first write the store did not answer sets it.
fn note_store_answer(
    state: &mut SourceState,
    identity: &FactIdentity,
    written: &Result<impl Sized, FactRecordProblem>,
) {
    match written {
        Ok(_) if identity.keyed => state.store_unanswered = None,
        Err(FactRecordProblem::Unavailable(problem)) => {
            state
                .store_unanswered
                .get_or_insert_with(|| problem.clone());
        }
        _ => {}
    }
}

/// Settle one pending queue for exactly this payload: a written or refused
/// payload leaves it, an unanswered one stays in its place or joins at the
/// end. Other updates of the same fact keep their own entries.
fn settle_pending(
    pending: &mut Vec<PendingFact>,
    identity: &FactIdentity,
    scope: &v1::ExecutionAccountScope,
    payload: &v1::private_event_payload::Payload,
    written: Option<&FactRecordProblem>,
) {
    let exact = |fact: &PendingFact| fact.payload == *payload;
    match written {
        Some(FactRecordProblem::Unavailable(problem)) => {
            match pending.iter_mut().find(|fact| exact(fact)) {
                Some(fact) => fact.problem = problem.clone(),
                None => pending.push(PendingFact {
                    scope: scope.clone(),
                    payload: payload.clone(),
                    identity: identity.clone(),
                    problem: problem.clone(),
                }),
            }
        }
        None | Some(FactRecordProblem::Refused(_)) => pending.retain(|fact| !exact(fact)),
    }
}

/// A fact the store refuses, reported where its instrument and kind are read,
/// and never retried.
struct RefusedFact {
    identity: FactIdentity,
    payload: v1::private_event_payload::Payload,
    problem: v1::Problem,
}

/// The refusals past the one kept for their instrument and kind, counted
/// there with the refusal's own problem. A store refusal is deterministic, so
/// a fact read again is refused again; the counted facts' ids keep each
/// distinct fact counted once. A counted refusal is not retried, makes no
/// instrument correction evidence and leaves the source settled.
struct CountedRefusals {
    instrument_id: Option<String>,
    kind: FactKind,
    /// The distinct facts counted, with the problem each refusal reported.
    facts: BTreeMap<String, v1::Problem>,
}

impl CountedRefusals {
    fn counts(&self, identity: &FactIdentity) -> bool {
        self.instrument_id == identity.instrument_id && self.kind == identity.kind
    }

    /// The problem a read of this instrument and kind gets: the counted
    /// refusal's own problem and the count, and the kept refusal's own problem
    /// when there is one.
    fn problem(&self, kept: Option<&RefusedFact>) -> v1::Problem {
        let count = self.facts.len();
        let Some(mut problem) = self.facts.values().next().cloned() else {
            return kept.map_or_else(v1::Problem::default, |kept| kept.problem.clone());
        };
        let (noun, verb) = if count == 1 {
            ("refusal", "was")
        } else {
            ("refusals", "were")
        };
        problem.detail = format!(
            "{count} {noun} past the one kept for this instrument and kind {verb} not kept: {}",
            problem.detail
        );
        if let Some(kept) = kept {
            problem.detail = format!(
                "{}; the kept refusal: {}",
                problem.detail, kept.problem.detail
            );
        }
        problem
    }
}

/// The id a repeated delivery of a fact carries, so a refusal past the one
/// kept is counted once. A fill's trade and a native entry's entry are the
/// ids the record keys them by; an order update and a transfer update are
/// named by their venue identity and venue time.
fn fact_id(payload: &v1::private_event_payload::Payload) -> Option<String> {
    use v1::private_event_payload::Payload;
    match payload {
        Payload::Fill(fill) if !fill.trade_id.is_empty() => {
            Some(format!("trade {}", fill.trade_id))
        }
        Payload::NativeExecutionEntry(entry) if !entry.entry_id.is_empty() => {
            Some(format!("entry {}", entry.entry_id))
        }
        Payload::Order(record) => {
            let reference = record.order.as_ref()?;
            let identity = reference
                .exchange_order_id
                .as_deref()
                .or(reference.client_order_id.as_deref())?;
            Some(match record.source_time.as_ref() {
                Some(time) => format!("order {identity} at {} {}", time.unit, time.epoch_value),
                None => format!("order {identity} in state {}", record.state),
            })
        }
        Payload::TransferUpdate(update) => {
            let transfer = update.transfer.as_ref()?;
            let identity = transfer.exchange_transfer_id.as_deref()?;
            Some(match transfer.update_time.as_ref() {
                Some(time) => format!("transfer {identity} at {} {}", time.unit, time.epoch_value),
                None => format!("transfer {identity}"),
            })
        }
        _ => None,
    }
}

/// Which pending and refused facts a read or event answers for. A pending
/// fact is reported on its source, or on its instrument; a refused fact only
/// where its instrument and kind are read, so one conflicting fact never
/// makes the whole source look stale.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RecordScope<'a> {
    instrument_id: Option<&'a str>,
    kind: Option<FactKind>,
}

impl<'a> RecordScope<'a> {
    pub(crate) fn instrument(
        instrument: Option<&'a v1::InstrumentIdentity>,
        kind: FactKind,
    ) -> Self {
        Self {
            instrument_id: instrument.map(|instrument| instrument.instrument_id.as_str()),
            kind: Some(
                if kind == FactKind::Fill && instrument.is_some_and(native_entry_history) {
                    FactKind::NativeEntry
                } else {
                    kind
                },
            ),
        }
    }
}

/// Record writes that belong to the account rather than one source: loans and
/// transfers a command reply returned, and facts of a wallet no source
/// carries. Each stays until its own write succeeds.
#[derive(Default)]
struct AccountPending {
    loans: Vec<(v1::ExecutionAccountScope, v1::LoanMutationSuccess)>,
    transfers: Vec<v1::TransferRecord>,
    facts: Vec<PendingFact>,
}

/// One item on the account's broadcast, with the markets of the source that
/// published it: a wallet-level item reaches every subscriber of that wallet
/// on those markets.
#[derive(Clone)]
struct Broadcast {
    item: v1::PrivateStreamItem,
    markets: Arc<[i32]>,
}

/// One venue private source: the scopes it carries and everything the
/// private stream knows about them.
struct SourceShared {
    source: PrivateSource,
    scopes: Vec<v1::PrivateStreamScope>,
    markets: Arc<[i32]>,
    /// The wallets whose balances, orders and positions this source's picture
    /// holds.
    wallets: Vec<v1::WalletKind>,
    state: TrackedMutex<SourceState>,
    // Advances when a correction round of this source finishes, so
    // `correct_now` waits on an edge instead of polling a clock.
    rounds: watch::Sender<u64>,
    /// Wakes the source's worker when a fact the store did not answer goes
    /// into its empty queue, so the worker brings its next round forward.
    queued: tokio::sync::Notify,
}

impl SourceShared {
    fn carries_fact(&self, wallet: i32, market_type: i32) -> bool {
        self.wallets
            .iter()
            .any(|candidate| *candidate as i32 == wallet)
            && self.markets.contains(&market_type)
    }

    fn covers(&self, selection: &CorrectionInstrument) -> bool {
        self.carries_fact(selection.scope.wallet, selection.instrument.market_type)
    }

    /// Whether this source of `account` takes up the overflow evidence of
    /// `selection`.
    fn claims(&self, account: &v1::AccountIdentity, selection: &CorrectionInstrument) -> bool {
        selection.scope.account.as_ref() == Some(account) && self.covers(selection)
    }
}

struct SourceState {
    stream: Option<PrivateStreamCoordinator>,
    connected: bool,
    /// The venue refused this source's credentials; it no longer retries.
    authentication: Option<v1::Problem>,
    source_problem: Option<v1::Problem>,
    picture: picture::AccountPicture,
    /// The facts the store did not answer for, in arrival order. Fills and
    /// native execution entries count against `PENDING_FACTS` and
    /// `PENDING_BYTES`; order and transfer updates never do, because the venue
    /// cannot be read for them again.
    pending: VecDeque<PendingFact>,
    /// The fills and native execution entries in `pending`, and their encoded
    /// size.
    pending_capped: (usize, usize),
    refused: Vec<RefusedFact>,
    /// The refusals past the one kept for their instrument and kind, counted
    /// there; they are not retried and make no correction evidence.
    refused_past_kept: Vec<CountedRefusals>,
    /// The facts no queue keeps, and the instruments the next correction
    /// reads for them.
    overflow: Overflow,
    repair_round: Option<u64>,
    repair_generation: u64,
    /// When the round in flight started, so a fact that overflowed after it
    /// started waits for the round after it.
    round_started_ms: i64,
    correction_problem: Option<v1::Problem>,
    /// The store did not answer a call of this source. Until a write
    /// succeeds or the next correction round starts, the source's worker queues its facts without
    /// contacting the store, so an outage holds the worker for two connect
    /// timeouts per round at most: the round's flush before its venue read and
    /// its flush before it applies what it read.
    store_unanswered: Option<v1::Problem>,
    /// Evidence a round could not read yet; the next round reads it again.
    fills_pending: FillsPending,
}

/// The fills and native execution entries of one source that no queue keeps
/// or that its queue still waits to write. Each one's instrument is correction
/// evidence, read from where its recorded coverage ends, so the record gains
/// the fact from the venue.
struct Overflow {
    /// Fills and native execution entries the store did not answer for since
    /// this process started.
    unqueued: usize,
    /// Each instrument with a fact no queue keeps.
    instruments: Vec<OverflowInstrument>,
    /// Each instrument with a fact still in the queue. It is written with the
    /// same file, so a restart reads the instrument from the queue's oldest
    /// fact even though the queue itself dies with the process.
    queued: Vec<QueuedInstrument>,
    /// The queue's evidence changed since its last write, because a fact left
    /// the queue. The next flush, round or correction writes it again.
    queued_dirty: bool,
    /// Where each change to `instruments` and `queued` is written, so a
    /// restart keeps it.
    file: Arc<OverflowFile>,
    /// Why the last write of `instruments` or `queued` failed. Until a write
    /// succeeds, the next fact past the cap and each round write them again.
    unwritten: Option<String>,
}

/// One instrument with facts no queue holds.
#[derive(Clone)]
struct OverflowInstrument {
    selection: CorrectionInstrument,
    /// When the last of them overflowed.
    last_ms: i64,
    /// The venue time and the name of the oldest of them, which the record
    /// problem names.
    oldest_time: Option<v1::Timestamp>,
    oldest: String,
    /// Where the instrument's read starts no later: the venue time of the
    /// oldest of them, moved on only over windows that a round started after
    /// the last of them read and recorded. Coverage read before a fact arrived
    /// does not stand for it.
    earliest: Option<v1::Timestamp>,
    /// Every fact here is a native execution entry. A native-entry-only fills
    /// read answers those without proving ordinary fill coverage, so its
    /// windows can move this evidence on where they cannot move coverage.
    native_entries_only: bool,
    /// A process before this one held the evidence, so `unqueued` does not
    /// count its facts.
    restored: bool,
    /// The evidence includes facts that were queued. The instrument is read
    /// after a restart even though the queue itself does not survive it.
    from_queue: bool,
}

/// One instrument's queued facts: the facts wait in the source's queue, and
/// the oldest of them is evidence that a restart reads the instrument from
/// there. The evidence leaves the file once the last of them is written.
struct QueuedInstrument {
    selection: CorrectionInstrument,
    /// The queued facts the pending cap counts.
    count: usize,
    /// The venue time of the oldest queued fact; the instrument's read starts
    /// no later.
    earliest: Option<v1::Timestamp>,
    /// The venue time and the name of the oldest queued fact, which a
    /// restarted source's problem names.
    oldest_time: Option<v1::Timestamp>,
    oldest: String,
    /// Whether every queued fact seen for this entry is a native execution entry.
    native_entries_only: bool,
}

/// Whether `time` is older than `than`. A fact without a venue time is never
/// older than one with a time, and any time is older than an unknown one.
fn older(time: Option<&v1::Timestamp>, than: Option<&v1::Timestamp>) -> bool {
    time.is_some_and(|time| than.is_none_or(|than| picture::nanos(time) < picture::nanos(than)))
}

impl OverflowInstrument {
    /// Merge one instrument's queued evidence into the evidence of its facts
    /// no queue held: the read starts at the older of the two, and the problem
    /// names the older fact.
    fn merge_queued(&mut self, queued: &QueuedInstrument) {
        if older(queued.oldest_time.as_ref(), self.oldest_time.as_ref()) {
            self.oldest_time = queued.oldest_time.clone();
            self.oldest = queued.oldest.clone();
        }
        if older(queued.earliest.as_ref(), self.earliest.as_ref()) {
            self.earliest = queued.earliest.clone();
        }
        self.native_entries_only &= queued.native_entries_only;
        self.from_queue = true;
    }

    /// The evidence of an instrument with only queued facts.
    fn of_queue(queued: &QueuedInstrument) -> Self {
        Self {
            selection: queued.selection.clone(),
            last_ms: 0,
            oldest_time: queued.oldest_time.clone(),
            oldest: queued.oldest.clone(),
            earliest: queued.earliest.clone(),
            native_entries_only: queued.native_entries_only,
            restored: false,
            from_queue: true,
        }
    }
}
/// Instruments whose fills read failed and moved assets whose spot pairs EXI
/// could not name. A round consumes its evidence when it applies its snapshot,
/// so evidence it could not read is kept here until a round reads it.
#[derive(Clone, Default)]
struct FillsPending {
    instruments: Vec<CorrectionInstrument>,
    assets: BTreeMap<i32, BTreeSet<String>>,
}

impl FillsPending {
    fn is_empty(&self) -> bool {
        self.instruments.is_empty() && self.assets.is_empty()
    }
}

/// The encoded size of a fill or native execution entry, the facts the
/// pending cap counts; `None` for every other fact.
fn capped_size(payload: &v1::private_event_payload::Payload) -> Option<usize> {
    use prost::Message;
    match payload {
        v1::private_event_payload::Payload::Fill(fill) => Some(fill.encoded_len()),
        v1::private_event_payload::Payload::NativeExecutionEntry(entry) => {
            Some(entry.encoded_len())
        }
        _ => None,
    }
}

/// The venue time a fills read finds a fill or native execution entry at.
fn fact_time(payload: &v1::private_event_payload::Payload) -> Option<v1::Timestamp> {
    use v1::private_event_payload::Payload;
    match payload {
        Payload::Fill(fill) => fill.transact_time.clone(),
        Payload::NativeExecutionEntry(entry) => {
            entry.trade_time.clone().or(entry.sequence_time.clone())
        }
        _ => None,
    }
}

/// The instrument a correction reads for a fact, when the fact names one.
fn correction_instrument(
    scope: &v1::ExecutionAccountScope,
    payload: &v1::private_event_payload::Payload,
) -> Option<CorrectionInstrument> {
    use v1::private_event_payload::Payload;
    let instrument = match payload {
        Payload::Fill(fill) => fill.instrument.as_ref(),
        Payload::NativeExecutionEntry(entry) => entry.instrument.as_ref(),
        Payload::Order(record) => record
            .order
            .as_ref()
            .and_then(|reference| reference.instrument.as_ref()),
        _ => None,
    }?;
    Some(CorrectionInstrument {
        scope: scope.clone(),
        instrument: instrument.clone(),
    })
}

impl SourceState {
    fn new(native_entries_only: bool, overflow_file: Arc<OverflowFile>) -> Self {
        let mut picture = picture::AccountPicture::new();
        picture.native_entries_only = native_entries_only;
        Self {
            stream: None,
            connected: false,
            authentication: None,
            source_problem: None,
            picture,
            pending: VecDeque::new(),
            pending_capped: (0, 0),
            refused: Vec::new(),
            refused_past_kept: Vec::new(),
            overflow: Overflow {
                unqueued: 0,
                instruments: Vec::new(),
                queued: Vec::new(),
                queued_dirty: false,
                file: overflow_file,
                unwritten: None,
            },
            repair_round: None,
            repair_generation: 0,
            round_started_ms: 0,
            correction_problem: None,
            store_unanswered: None,
            fills_pending: FillsPending::default(),
        }
    }

    /// The first fact in `scope` the record does not hold.
    fn record_problem(&self, scope: RecordScope<'_>) -> Option<v1::Problem> {
        // The count of facts no queue holds comes first: a fact goes past the
        // cap only while the queue is full, and the queue's own problem would
        // hide the count for the whole outage. Evidence of queued facts that
        // could not be written comes next, because a restart loses those facts
        // without a trace.
        if let Some(problem) = self.overflow_problem(scope) {
            return Some(problem);
        }
        if let Some(problem) = self.queued_evidence_problem(scope) {
            return Some(problem);
        }
        let pending = self.pending.iter().find(|fact| {
            scope
                .instrument_id
                .is_none_or(|id| fact.identity.instrument_id.as_deref() == Some(id))
        });
        if let Some(fact) = pending {
            return Some(fact.problem.clone());
        }
        let (Some(instrument_id), Some(kind)) = (scope.instrument_id, scope.kind) else {
            return None;
        };
        let kept = self.refused.iter().find(|fact| {
            fact.identity.kind == kind
                && fact.identity.instrument_id.as_deref() == Some(instrument_id)
        });
        if let Some(counted) = self.refused_past_kept.iter().find(|counted| {
            counted.instrument_id.as_deref() == Some(instrument_id) && counted.kind == kind
        }) {
            return Some(counted.problem(kept));
        }
        kept.map(|fact| fact.problem.clone())
    }

    /// Take up the evidence a stopped process held for this source's
    /// instruments: the next correction reads them from where it says.
    fn restore_overflow(&mut self, instruments: Vec<OverflowInstrument>) {
        for instrument in instruments {
            if !self
                .fills_pending
                .instruments
                .contains(&instrument.selection)
            {
                self.fills_pending
                    .instruments
                    .push(instrument.selection.clone());
            }
            self.overflow.instruments.push(instrument);
        }
    }

    /// The facts the store did not answer for that no queue keeps, reported on
    /// the source and on each of their instruments until a correction has read
    /// them. The problem names the oldest of them in the read's scope. Facts a
    /// process before this one held are not counted. Evidence a restarted
    /// source takes up may name facts that were queued rather than past the
    /// cap; `from_queue` keeps the problem truthful about them.
    fn overflow_problem(&self, scope: RecordScope<'_>) -> Option<v1::Problem> {
        let overflow = &self.overflow;
        let restored = overflow
            .instruments
            .iter()
            .any(|instrument| instrument.restored);
        if overflow.unqueued == 0 && !restored {
            return None;
        }
        let restored_from_queue = overflow
            .instruments
            .iter()
            .any(|instrument| instrument.restored && instrument.from_queue);
        let oldest = overflow
            .instruments
            .iter()
            .filter(|candidate| {
                scope
                    .instrument_id
                    .is_none_or(|id| candidate.selection.instrument.instrument_id == id)
            })
            .min_by_key(|candidate| {
                let nanos = candidate.oldest_time.as_ref().and_then(picture::nanos);
                (nanos.is_none(), nanos)
            });
        let oldest = match (oldest, scope.instrument_id) {
            (Some(oldest), _) => format!(", the oldest {}", oldest.oldest),
            (None, Some(_)) => return None,
            (None, None) => String::new(),
        };
        let counted = if restored && restored_from_queue {
            format!(
                "facts the store did not answer for were not recorded, before this source started \
                 and {} since",
                overflow.unqueued
            )
        } else if restored {
            format!(
                "facts the store did not answer for were not queued, before this source started \
                 and {} since",
                overflow.unqueued
            )
        } else {
            format!(
                "{} facts the store did not answer for were not queued",
                overflow.unqueued
            )
        };
        let durable = match &overflow.unwritten {
            Some(error) if !overflow.instruments.is_empty() => format!(
                "; EXI could not write this evidence to its state root, so a restart before that \
                 correction loses it: {error}"
            ),
            _ => String::new(),
        };
        Some(dependency_problem(&format!(
            "{counted}{oldest}; the next correction reads their instruments from the venue \
             again{durable}"
        )))
    }

    /// The queue's evidence could not be written to the state root, so a
    /// restart before the queue is flushed loses the queued facts without
    /// leaving their instruments to read.
    fn queued_evidence_problem(&self, scope: RecordScope<'_>) -> Option<v1::Problem> {
        if scope.instrument_id.is_some_and(|id| {
            !self
                .overflow
                .queued
                .iter()
                .any(|queued| queued.selection.instrument.instrument_id == id)
        }) {
            return None;
        }
        let error = self.overflow.unwritten.as_ref()?;
        let (count, _) = self.pending_capped;
        if count == 0 || self.overflow.queued.is_empty() {
            return None;
        }
        Some(dependency_problem(&format!(
            "{count} facts the store did not answer for are queued and EXI could not write their \
             instruments to its state root, so a restart before they are written loses them: \
             {error}"
        )))
    }

    /// Write this source's evidence, without `cleared`, and keep why the write
    /// failed until one succeeds. The queue's evidence is written with the
    /// evidence of facts no queue kept, so a restart reads every instrument
    /// whose facts this source never recorded.
    fn write_overflow(&mut self, cleared: &[CorrectionInstrument]) {
        let mut current = self.overflow.instruments.clone();
        for queued in self
            .overflow
            .queued
            .iter()
            .filter(|queued| queued.count > 0)
        {
            match current
                .iter_mut()
                .find(|instrument| instrument.selection == queued.selection)
            {
                Some(instrument) => instrument.merge_queued(queued),
                None => current.push(OverflowInstrument::of_queue(queued)),
            }
        }
        // An instrument whose queued evidence still names a fact keeps its
        // entry even when a correction read through its facts past the cap:
        // the queued fact dies with the process and the read did not cover it.
        let cleared: Vec<CorrectionInstrument> = cleared
            .iter()
            .filter(|selection| {
                !current
                    .iter()
                    .any(|instrument| instrument.selection == **selection)
            })
            .cloned()
            .collect();
        self.overflow.unwritten = self.overflow.file.write(&current, &cleared).err();
    }

    fn freshness(
        &self,
        observed_at: &v1::Timestamp,
        scope: RecordScope<'_>,
    ) -> v1::AccountFreshness {
        let mut freshness = self.picture.freshness(observed_at);
        if scope.kind == Some(FactKind::NativeEntry) {
            freshness.native_entries_only = true;
            freshness.fills_account_wide = false;
        }
        freshness.record_problem = self.record_problem(scope);
        freshness
    }

    /// Settle the record of exactly this payload. Other updates of the same
    /// fact, such as a newer state of one order, keep their own entries. A
    /// fact the store did not answer for joins the end of the queue, unless
    /// it is a fill or native execution entry past the cap; a refused fact
    /// joins the refused list, unless its instrument and kind already have
    /// one there or the list is full. A fill or native execution entry
    /// neither keeps is counted and its instrument becomes correction
    /// evidence; a refusal neither keeps is counted on its own instrument and
    /// kind, which does not make it correction evidence.
    fn settle(
        &mut self,
        identity: &FactIdentity,
        scope: &v1::ExecutionAccountScope,
        payload: &v1::private_event_payload::Payload,
        written: Option<&FactRecordProblem>,
    ) {
        match written {
            Some(FactRecordProblem::Unavailable(problem)) => {
                if let Some(size) = capped_size(payload) {
                    let (count, bytes) = self.pending_capped;
                    if count >= PENDING_FACTS || bytes + size > PENDING_BYTES {
                        self.overflow.unqueued += 1;
                        self.overflow_evidence(scope, payload);
                        return;
                    }
                    self.pending_capped = (count + 1, bytes + size);
                    self.queue_evidence(scope, payload);
                }
                self.pending.push_back(PendingFact {
                    scope: scope.clone(),
                    payload: payload.clone(),
                    identity: identity.clone(),
                    problem: problem.clone(),
                });
            }
            None | Some(FactRecordProblem::Refused(_)) => {
                if self.unqueue(payload) {
                    self.overflow.queued_dirty = true;
                }
            }
        }
        self.settle_refused(identity, scope, payload, written);
    }

    /// Settle the refused list for exactly this payload, as `settle` does.
    fn settle_refused(
        &mut self,
        identity: &FactIdentity,
        scope: &v1::ExecutionAccountScope,
        payload: &v1::private_event_payload::Payload,
        written: Option<&FactRecordProblem>,
    ) {
        let exact = |fact: &RefusedFact| fact.payload == *payload;
        match written {
            None => self.refused.retain(|fact| !exact(fact)),
            Some(FactRecordProblem::Refused(problem)) => {
                if self.refused.iter().any(exact) {
                    return;
                }
                let kept = self.refused.iter().any(|fact| {
                    fact.identity.kind == identity.kind
                        && fact.identity.instrument_id == identity.instrument_id
                });
                if !kept && self.refused.len() < REFUSED_FACTS {
                    self.refused.push(RefusedFact {
                        identity: identity.clone(),
                        payload: payload.clone(),
                        problem: problem.clone(),
                    });
                    return;
                }
                // The store refuses a fact deterministically, so the same fact
                // read again is refused again; its id keeps it counted once.
                let id = fact_id(payload).unwrap_or_else(|| fact_name(scope, payload));
                let index = match self
                    .refused_past_kept
                    .iter()
                    .position(|counted| counted.counts(identity))
                {
                    Some(index) => index,
                    None => {
                        self.refused_past_kept.push(CountedRefusals {
                            instrument_id: identity.instrument_id.clone(),
                            kind: identity.kind,
                            facts: BTreeMap::new(),
                        });
                        self.refused_past_kept.len() - 1
                    }
                };
                self.refused_past_kept[index]
                    .facts
                    .entry(id)
                    .or_insert_with(|| problem.clone());
            }
            Some(FactRecordProblem::Unavailable(_)) => {}
        }
    }

    /// Remove every queued copy of exactly this payload. Answers whether a
    /// copy the pending cap counts left the queue, so the caller marks the
    /// queue's evidence for its next write.
    fn unqueue(&mut self, payload: &v1::private_event_payload::Payload) -> bool {
        let mut removed = false;
        let mut index = 0;
        while index < self.pending.len() {
            if self.pending[index].payload != *payload {
                index += 1;
                continue;
            }
            let Some(fact) = self.pending.remove(index) else {
                break;
            };
            let Some(size) = capped_size(&fact.payload) else {
                continue;
            };
            let (count, bytes) = self.pending_capped;
            self.pending_capped = (count - 1, bytes - size);
            self.release_queue_evidence(&fact.scope, &fact.payload);
            removed = true;
        }
        removed
    }

    /// Whether the queue holds exactly this payload at `index`.
    fn queued_at(&self, index: usize, payload: &v1::private_event_payload::Payload) -> bool {
        self.pending
            .get(index)
            .is_some_and(|fact| fact.payload == *payload)
    }

    /// Remove the queued fact at `index`. Answers whether it is one the
    /// pending cap counts.
    fn dequeue(&mut self, index: usize) -> bool {
        let Some(fact) = self.pending.remove(index) else {
            return false;
        };
        let Some(size) = capped_size(&fact.payload) else {
            return false;
        };
        let (count, bytes) = self.pending_capped;
        self.pending_capped = (count - 1, bytes - size);
        self.release_queue_evidence(&fact.scope, &fact.payload);
        true
    }

    /// Make a queued fact's instrument evidence before the fact waits for the
    /// store: a restart then reads the instrument from the oldest fact the
    /// queue held. The first queued fact of an instrument, and a fact older
    /// than the one its evidence names, are written before the source relies
    /// on them; a later fact of the same instrument changes nothing.
    fn queue_evidence(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        payload: &v1::private_event_payload::Payload,
    ) {
        let Some(selection) = correction_instrument(scope, payload) else {
            return;
        };
        let time = fact_time(payload);
        let changed = match self
            .overflow
            .queued
            .iter_mut()
            .find(|queued| queued.selection == selection)
        {
            Some(queued) => {
                queued.count += 1;
                let was_native = queued.native_entries_only;
                queued.native_entries_only &= matches!(
                    payload,
                    v1::private_event_payload::Payload::NativeExecutionEntry(_)
                );
                let mut changed = was_native != queued.native_entries_only;
                if older(time.as_ref(), queued.oldest_time.as_ref()) {
                    queued.oldest_time = time.clone();
                    queued.oldest = fact_name(scope, payload);
                    changed = true;
                }
                if older(time.as_ref(), queued.earliest.as_ref()) {
                    queued.earliest = time;
                    changed = true;
                }
                changed
            }
            None => {
                self.overflow.queued.push(QueuedInstrument {
                    selection,
                    count: 1,
                    earliest: time.clone(),
                    oldest_time: time,
                    oldest: fact_name(scope, payload),
                    native_entries_only: matches!(
                        payload,
                        v1::private_event_payload::Payload::NativeExecutionEntry(_)
                    ),
                });
                true
            }
        };
        if changed {
            self.write_overflow(&[]);
        }
    }

    /// The queue's evidence no longer counts a fact that left it. The
    /// instrument's entry leaves the file when the next refresh finds its
    /// count at zero.
    fn release_queue_evidence(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        payload: &v1::private_event_payload::Payload,
    ) {
        let Some(selection) = correction_instrument(scope, payload) else {
            return;
        };
        let Some(queued) = self
            .overflow
            .queued
            .iter_mut()
            .find(|queued| queued.selection == selection)
        else {
            return;
        };
        queued.count = queued.count.saturating_sub(1);
        self.overflow.queued_dirty = true;
    }

    /// Drop the queue evidence of an instrument whose last queued fact left
    /// the queue. The write happens with the next flush, round or correction;
    /// until then the file names a fact already written, which only makes a
    /// restart read more.
    fn refresh_queue_evidence(&mut self) {
        if !self.overflow.queued_dirty {
            return;
        }
        let cleared: Vec<CorrectionInstrument> = self
            .overflow
            .queued
            .iter()
            .filter(|queued| queued.count == 0)
            .map(|queued| queued.selection.clone())
            .collect();
        self.overflow.queued.retain(|queued| queued.count > 0);
        self.overflow.queued_dirty = false;
        if !cleared.is_empty() {
            self.write_overflow(&cleared);
        }
    }

    /// Make a fact's instrument correction evidence, so the next correction
    /// reads it from where its recorded coverage ends. Evidence that changes,
    /// or that a failed write left out of the file, is written to the file
    /// before the fact is dropped.
    fn overflow_evidence(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        payload: &v1::private_event_payload::Payload,
    ) {
        let Some(selection) = correction_instrument(scope, payload) else {
            return;
        };
        let now = epoch_ms();
        let time = fact_time(payload);
        let changed = match self
            .overflow
            .instruments
            .iter_mut()
            .find(|candidate| candidate.selection == selection)
        {
            Some(instrument) => {
                instrument.last_ms = now;
                let was_native = instrument.native_entries_only;
                instrument.native_entries_only &= matches!(
                    payload,
                    v1::private_event_payload::Payload::NativeExecutionEntry(_)
                );
                let oldest = older(time.as_ref(), instrument.oldest_time.as_ref());
                if oldest {
                    instrument.oldest_time = time.clone();
                    instrument.oldest = fact_name(scope, payload);
                }
                let earliest = older(time.as_ref(), instrument.earliest.as_ref());
                if earliest {
                    instrument.earliest = time;
                }
                oldest || earliest || was_native != instrument.native_entries_only
            }
            None => {
                self.overflow.instruments.push(OverflowInstrument {
                    selection: selection.clone(),
                    last_ms: now,
                    oldest_time: time.clone(),
                    oldest: fact_name(scope, payload),
                    earliest: time,
                    native_entries_only: matches!(
                        payload,
                        v1::private_event_payload::Payload::NativeExecutionEntry(_)
                    ),
                    restored: false,
                    from_queue: false,
                });
                true
            }
        };
        if changed || self.overflow.unwritten.is_some() {
            self.write_overflow(&[]);
        }
        if !self.fills_pending.instruments.contains(&selection) {
            self.fills_pending.instruments.push(selection);
        }
    }

    /// The status a subscriber or an operator reads. It reports the source's
    /// own state, never a proof about the account.
    fn visible_status(&self) -> Option<v1::PrivateStreamStatus> {
        let mut status = self.stream.as_ref()?.status(epoch_ms()).ok()?;
        status.freshness = producer_timestamp_now()
            .ok()
            .map(|observed_at| self.freshness(&observed_at, RecordScope::default()));
        Some(status)
    }
}

/// What the record did with one fact.
#[derive(Clone, Copy)]
struct Recorded {
    /// A new fact or newly proved ownership, which subscribers must receive.
    new: bool,
    /// The record holds the order terminal and kept it so against this live
    /// state.
    kept_terminal: bool,
}

impl Recorded {
    const NEW: Self = Recorded {
        new: true,
        kept_terminal: false,
    };
}

/// Write one durable fact.
async fn record_fact(
    store: &FactStore,
    account: &v1::AccountIdentity,
    scope: &v1::ExecutionAccountScope,
    payload: &v1::private_event_payload::Payload,
) -> Result<Recorded, FactRecordProblem> {
    let fact = || fact_name(scope, payload);
    // The event's scope is the fact's identity. An event whose scope is not this
    // account's is a decoder defect, and it is refused rather than written under
    // the wrong account.
    if scope.account.as_ref() != Some(account) {
        return Err(FactRecordProblem::Refused(named_problem(
            &fact(),
            invalid_problem("a private event carries another account's scope"),
        )));
    }
    let observed_at = producer_timestamp_now().map_err(|error| {
        FactRecordProblem::Unavailable(named_problem(
            &fact(),
            dependency_problem(&error.to_string()),
        ))
    })?;
    let written = match payload {
        v1::private_event_payload::Payload::Order(record) => {
            let observed_at = record.observed_at.clone().unwrap_or(observed_at);
            return store
                .upsert_venue_order(record, &observed_at)
                .await
                .map(|kept_terminal| Recorded {
                    new: true,
                    kept_terminal,
                })
                .map_err(|error| FactRecordProblem::from_store(&fact(), &error));
        }
        v1::private_event_payload::Payload::Fill(fill) => {
            store.record_execution(scope, fill, &observed_at).await
        }
        v1::private_event_payload::Payload::LedgerEntry(record) => store
            .upsert_account_ledger(record, &observed_at)
            .await
            .map(|()| true),
        v1::private_event_payload::Payload::NativeExecutionEntry(entry) => {
            store
                .record_native_execution_entry(scope, entry, &observed_at)
                .await
        }
        v1::private_event_payload::Payload::TransferUpdate(update) => {
            let Some(transfer) = update.transfer.as_ref() else {
                return Err(FactRecordProblem::Refused(named_problem(
                    &fact(),
                    invalid_problem("a private transfer update carries no transfer"),
                )));
            };
            store
                .upsert_observed_transfer(transfer, &observed_at)
                .await
                .map(|()| true)
        }
        _ => Ok(true),
    };
    written
        .map(|new| Recorded {
            new,
            kept_terminal: false,
        })
        .map_err(|error| FactRecordProblem::from_store(&fact(), &error))
}

/// Record a run of fills, each its own statement, sent together on one
/// connection so their round trips overlap. Each answer is the one
/// `record_fact` gives that fill, in order. When the store cannot take the run
/// at all, only the first fill is answered and the rest were not sent.
async fn record_fills(
    store: &FactStore,
    account: &v1::AccountIdentity,
    fills: &[(
        &v1::ExecutionAccountScope,
        &v1::private_event_payload::Payload,
    )],
) -> Vec<Result<bool, FactRecordProblem>> {
    use v1::private_event_payload::Payload;
    let Some((first_scope, first)) = fills.first() else {
        return Vec::new();
    };
    let observed_at = match producer_timestamp_now() {
        Ok(observed_at) => observed_at,
        Err(error) => {
            return vec![Err(FactRecordProblem::Unavailable(named_problem(
                &fact_name(first_scope, first),
                dependency_problem(&error.to_string()),
            )))]
        }
    };
    let ours = |scope: &v1::ExecutionAccountScope| scope.account.as_ref() == Some(account);
    let sent: Vec<(&v1::ExecutionAccountScope, &v1::FillRecord)> = fills
        .iter()
        .filter_map(|(scope, payload)| match payload {
            Payload::Fill(fill) if ours(scope) => Some((*scope, fill.as_ref())),
            _ => None,
        })
        .collect();
    let written = match store.record_executions(&sent, &observed_at).await {
        Ok(written) => written,
        Err(error) => {
            return vec![Err(FactRecordProblem::from_store(
                &fact_name(first_scope, first),
                &error,
            ))]
        }
    };
    let mut written = written.into_iter();
    let mut answers = Vec::with_capacity(fills.len());
    for (scope, payload) in fills {
        answers.push(match payload {
            Payload::Fill(_) if ours(scope) => match written.next() {
                Some(Ok(written)) => Ok(written),
                Some(Err(error)) => Err(FactRecordProblem::from_store(
                    &fact_name(scope, payload),
                    &error,
                )),
                None => Err(FactRecordProblem::Unavailable(named_problem(
                    &fact_name(scope, payload),
                    dependency_problem("the fill was not sent"),
                ))),
            },
            // `record_fact` refuses another account's fact without the store.
            _ => record_fact(store, account, scope, payload)
                .await
                .map(|recorded| recorded.new),
        });
    }
    answers
}

#[derive(Clone)]
struct PrivateTransportRecovery {
    authority: RestAuthority,
    origins: Vec<(PrivateSource, RestOrigin)>,
}

impl PrivateTransportRecovery {
    fn new(
        authority: RestAuthority,
        config: &VenueConfig,
        sources: &[PrivateSource],
    ) -> Result<Self, PrivateServiceError> {
        let mut origins = Vec::new();
        for source in sources {
            let endpoints = config.endpoints();
            let urls = source.rest_scopes.iter().map(|scope| match scope {
                PrivateRestScope::Spot => &endpoints.spot_rest,
                PrivateRestScope::Futures => &endpoints.futures_rest,
            });
            for url in urls {
                let origin = RestOrigin::from_url(url)
                    .map_err(|_| PrivateServiceError::ConnectorConstruction)?;
                if !origins.iter().any(|(candidate_source, candidate_origin)| {
                    candidate_source == source && candidate_origin == &origin
                }) {
                    origins.push((*source, origin));
                }
            }
        }
        Ok(Self { authority, origins })
    }

    fn accelerate(&self, source: PrivateSource) {
        for (_, origin) in self
            .origins
            .iter()
            .filter(|(candidate, _)| *candidate == source)
        {
            if let Err(error) = self
                .authority
                .accelerate_authenticated_transport_probe(origin)
            {
                tracing::warn!(%error, origin = origin.as_str(), "failed to accelerate authenticated transport probe from private stream");
            }
        }
    }
}

pub(crate) struct PrivateAccountService {
    account: v1::AccountIdentity,
    connector: Arc<dyn PrivateConnector>,
    transport_recovery: PrivateTransportRecovery,
    backend: Arc<NativeVenueExecution>,
    publisher: Publisher,
    sources: Vec<Arc<SourceShared>>,
    runtime: Arc<SyncMutex<Option<PrivateRuntimeHandle>>>,
}

struct PrivateRuntimeHandle {
    /// One command channel per source, in source order. A restarted source
    /// loop replaces its own.
    commands: Vec<mpsc::Sender<SourceCommand>>,
}

struct PrivateRuntimeLease {
    runtime: Arc<SyncMutex<Option<PrivateRuntimeHandle>>>,
}

impl Drop for PrivateRuntimeLease {
    fn drop(&mut self) {
        if let Ok(mut runtime) = self.runtime.lock() {
            runtime.take();
        }
    }
}

enum SourceCommand {
    /// A venue-fresh read asks for one correction round of this source.
    CorrectionDemand,
    /// A round's venue read finished; the source's worker applies it.
    RoundRead {
        round_id: u64,
        /// The round read only the wallets' open orders.
        order_only: bool,
        read: Box<Result<AccountProjectionRead, v1::Problem>>,
    },
}

/// How one correction round of a source ended.
struct RoundOutcome {
    /// The round could not correct the source's picture.
    problem: Option<v1::Problem>,
    /// What the round could not cover, such as an instrument whose fills read
    /// stopped or a row it could not express; the source stays current.
    coverage_problem: Option<v1::Problem>,
    /// Evidence is pending, so the next round comes on the fills backoff
    /// rather than the hourly fallback.
    fills_pending: bool,
}

impl RoundOutcome {
    fn failed(problem: v1::Problem) -> Self {
        Self {
            problem: Some(problem),
            coverage_problem: None,
            fills_pending: false,
        }
    }
}

/// What every run of one source's loop shares.
struct SourceRun {
    venue: v1::ExiVenue,
    producer: v1::ProducerIdentity,
    client_id: String,
    shutdown: watch::Receiver<bool>,
}

/// How one run of a source's loop ended.
struct SourceExit {
    index: usize,
    result: Result<(), PrivateServiceError>,
    healthy: bool,
    failures: u32,
}

impl PrivateAccountService {
    pub(crate) fn new(
        config: &VenueConfig,
        account: v1::AccountIdentity,
        backend: Arc<NativeVenueExecution>,
        authority: RestAuthority,
        fact_store: Arc<FactStore>,
        overflow_file: Arc<OverflowFile>,
    ) -> Result<Self, PrivateServiceError> {
        let markets = crate::venue::adapter_support(config.venue)
            .execution_markets()
            .map(|market| market.market)
            .collect::<Vec<_>>();
        if markets.is_empty() {
            return Err(PrivateServiceError::NotConfigured);
        }
        let credentials = config
            .credentials
            .as_ref()
            .ok_or(PrivateServiceError::ConnectorConstruction)?;
        let http = config
            .http
            .client()
            .map_err(|_| PrivateServiceError::ConnectorConstruction)?;
        let connector = exi_venues::venue_registry::venue(config.venue)
            .ok_or(PrivateServiceError::ConnectorConstruction)?
            .private_connector(
                config,
                credentials,
                http,
                authority.clone(),
                fact_store.namespaces().clone(),
            )
            .map_err(|_| PrivateServiceError::ConnectorConstruction)?;
        let declared = private_sources_for_markets(connector.sources(), &markets)?;
        let transport_facts = Arc::clone(authority.transport_facts());
        let transport_recovery = PrivateTransportRecovery::new(authority, config, &declared)?;
        let (sender, _) = broadcast::channel(PRIVATE_BROADCAST_CAPACITY);
        let sources = declared
            .into_iter()
            .map(|source| {
                let scopes = source
                    .markets
                    .iter()
                    .filter(|market| markets.contains(market))
                    .map(|market| v1::PrivateStreamScope {
                        wallet: source.wallet as i32,
                        market_type: *market as i32,
                    })
                    .collect::<Vec<_>>();
                let (rounds, _) = watch::channel(0_u64);
                let shared = Arc::new(SourceShared {
                    source,
                    markets: scopes.iter().map(|scope| scope.market_type).collect(),
                    scopes,
                    wallets: backend.source_wallets(source.wallet),
                    state: TrackedMutex::new(SourceState::new(
                        source
                            .markets
                            .iter()
                            .filter(|market| markets.contains(market))
                            .any(|market| {
                                exi_contract::native_execution_entries_only(config.venue, *market)
                            }),
                        Arc::clone(&overflow_file),
                    )),
                    rounds,
                    queued: tokio::sync::Notify::new(),
                });
                let restored = overflow_file.restore(|selection| shared.claims(&account, selection));
                for instrument in &restored {
                    tracing::warn!(
                        source = ?source,
                        account_uid = %account.account_uid,
                        wallet = instrument.selection.scope.wallet,
                        instrument = %instrument.selection.instrument.instrument_id,
                        oldest = %instrument.oldest,
                        read_from = %overflow::time_text(instrument.earliest.as_ref()),
                        "a private source took up overflow evidence; its first correction reads the instrument from there"
                    );
                }
                shared.state.lock().restore_overflow(restored);
                shared
            })
            .collect();
        Ok(Self {
            publisher: Publisher {
                account: account.clone(),
                store: fact_store,
                sender,
                pending: Arc::new(SyncMutex::new(AccountPending::default())),
                transport_facts,
            },
            account,
            connector,
            transport_recovery,
            backend,
            sources,
            runtime: Arc::new(SyncMutex::new(None)),
        })
    }

    pub(crate) async fn run(
        &self,
        producer: v1::ProducerIdentity,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(), PrivateServiceError> {
        producer.validate_contract()?;
        let venue = v1::ExiVenue::try_from(self.account.venue)
            .map_err(|_| PrivateServiceError::NotConfigured)?;
        let run = SourceRun {
            venue,
            client_id: private_client_id(&producer.instance_id),
            producer,
            shutdown: shutdown.clone(),
        };
        let tasks = (0..self.sources.len())
            .map(|index| self.source_task(index, &run, 0))
            .collect::<Vec<_>>();
        let lease = {
            let mut runtime = self
                .runtime
                .lock()
                .map_err(|_| PrivateServiceError::RuntimeLockPoisoned)?;
            if runtime.is_some() {
                return Err(PrivateServiceError::AlreadyActive);
            }
            *runtime = Some(PrivateRuntimeHandle {
                commands: tasks.iter().map(|(_, sender)| sender.clone()).collect(),
            });
            PrivateRuntimeLease {
                runtime: Arc::clone(&self.runtime),
            }
        };
        let mut loops = JoinSet::new();
        for (index, (task, _)) in tasks.into_iter().enumerate() {
            loops.spawn(run_source_once(index, task));
        }
        while let Some(joined) = loops.join_next().await {
            let exit = match joined {
                Ok(exit) => exit,
                Err(error) => {
                    tracing::error!(%error, "a private source task was cancelled");
                    continue;
                }
            };
            let Err(error) = exit.result else {
                continue;
            };
            if *shutdown.borrow() {
                continue;
            }
            // A source that stopped restarts on its own after the reconnect
            // backoff; the account's other sources keep running.
            let source = self.sources[exit.index].source;
            tracing::error!(source = ?source, %error, "a private source stopped; it restarts after the reconnect backoff");
            let mut failures = exit.failures;
            let mut waiting = shutdown.clone();
            let (task, sender) = self.source_task(exit.index, &run, failures);
            if let Ok(mut runtime) = self.runtime.lock() {
                if let Some(slot) = runtime
                    .as_mut()
                    .and_then(|runtime| runtime.commands.get_mut(exit.index))
                {
                    *slot = sender;
                }
            }
            let index = exit.index;
            let healthy = exit.healthy;
            loops.spawn(async move {
                if wait_for_reconnect(&mut waiting, &mut failures, healthy).await {
                    return SourceExit {
                        index,
                        result: Ok(()),
                        healthy: false,
                        failures,
                    };
                }
                let mut task = task;
                task.failures = failures;
                run_source_once(index, task).await
            });
        }
        drop(lease);
        Ok(())
    }

    /// One run of source `index`'s loop, with a fresh command channel.
    fn source_task(
        &self,
        index: usize,
        run: &SourceRun,
        failures: u32,
    ) -> (SourceTask, mpsc::Sender<SourceCommand>) {
        let shared = &self.sources[index];
        let (sender, commands) = mpsc::channel(PRIVATE_COMMAND_CAPACITY);
        let task = SourceTask {
            shared: Arc::clone(shared),
            commands,
            round: RoundSource {
                shared: Arc::clone(shared),
                backend: Arc::clone(&self.backend),
                account: self.account.clone(),
                client_id: run.client_id.clone(),
                commands: sender.clone(),
            },
            publisher: self.publisher.clone(),
            venue: run.venue,
            producer: run.producer.clone(),
            connector: Arc::clone(&self.connector),
            transport_recovery: self.transport_recovery.clone(),
            shutdown: run.shutdown.clone(),
            failures,
        };
        (task, sender)
    }

    /// A subscriber reads the current private stream of its scopes. There is
    /// no cursor and no acknowledgement: the current statuses and the live
    /// broadcast are all EXI has to offer, and a consumer that reconnects asks
    /// EXI for the facts it owns. A subscriber never starts a correction, and
    /// one that falls behind ends its own stream only.
    pub(crate) async fn subscribe(
        &self,
        scopes: Vec<v1::PrivateStreamScope>,
        additional_event_kinds: Vec<i32>,
        namespace: Option<String>,
        fell_behind: Box<dyn FnOnce() + Send>,
    ) -> Result<mpsc::Receiver<v1::PrivateStreamItem>, PrivateServiceError> {
        if scopes.is_empty()
            || scopes.iter().any(|scope| {
                !self
                    .sources
                    .iter()
                    .any(|source| source.scopes.contains(scope))
            })
        {
            return Err(PrivateServiceError::InvalidScope);
        }
        let mut broadcast = {
            let runtime = self
                .runtime
                .lock()
                .map_err(|_| PrivateServiceError::RuntimeLockPoisoned)?;
            runtime.as_ref().ok_or(PrivateServiceError::NotActive)?;
            self.publisher.sender.subscribe()
        };
        let covering = self
            .sources
            .iter()
            .filter(|source| source.scopes.iter().any(|scope| scopes.contains(scope)))
            .cloned()
            .collect::<Vec<_>>();
        let initial = covering
            .iter()
            .filter_map(|source| source.state.lock().visible_status())
            .collect::<Vec<_>>();
        let mut admitted_kinds = Vec::new();
        let admissions = additional_event_kinds.into_iter().map(|kind| {
            let supported = covering.iter().any(|source| self.connector.additional_event_kinds(source.source, namespace.as_deref()).iter().any(|k| *k as i32 == kind));
            let has_ownership = namespace.is_none() || kind == v1::AdditionalPrivateEventKind::ConditionalOrder as i32;
            let outcome = if supported && has_ownership {
                admitted_kinds.push(kind);
                v1::additional_private_event_admission::Outcome::Accepted(v1::AdditionalPrivateEventAccepted {})
            } else {
                v1::additional_private_event_admission::Outcome::Problem(crate::venue::history_acquisition::history_problem(v1::HistoricalPageProblemId::SourceMappingUnavailable,"the selected private sources do not admit this additional kind and ownership scope"))
            };
            v1::PrivateStreamItem { item: Some(v1::private_stream_item::Item::AdditionalEventAdmission(v1::AdditionalPrivateEventAdmission { kind, outcome: Some(outcome) })) }
        }).collect::<Vec<_>>();
        let (sender, receiver) = mpsc::channel(PRIVATE_SUBSCRIBER_CAPACITY);
        tracing::info!(scope_count = scopes.len(), "private subscriber connected");
        tokio::spawn(async move {
            let _disconnect = PrivateSubscriberSpan;
            for admission in admissions {
                if sender.send(admission).await.is_err() {
                    return;
                }
            }
            for status in initial {
                if sender.send(status_item(status)).await.is_err() {
                    return;
                }
            }
            loop {
                match broadcast.recv().await {
                    Ok(published) => {
                        if item_matches_scopes(
                            &published,
                            &scopes,
                            namespace.as_deref(),
                            &admitted_kinds,
                        ) && sender.send(published.item).await.is_err()
                        {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(
                            skipped,
                            "a private subscriber fell behind; its stream ends and no other subscriber or source is affected"
                        );
                        fell_behind();
                        return;
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        for source in &covering {
                            let status = source.state.lock().visible_status();
                            if let Some(status) = status {
                                let _ = sender.send(status_item(status)).await;
                            }
                        }
                        return;
                    }
                }
            }
        });
        Ok(receiver)
    }

    pub(crate) async fn record_loan(
        &self,
        scope: &v1::ExecutionAccountScope,
        record: &v1::LoanMutationSuccess,
    ) -> Option<v1::Problem> {
        let observed_at = match producer_timestamp_now() {
            Ok(time) => time,
            Err(error) => return Some(dependency_problem(&error.to_string())),
        };
        let error = self
            .publisher
            .store
            .upsert_observed_loan(scope, record, &observed_at)
            .await
            .err()?;
        let fact = format!(
            "loan movement {} of {}",
            record
                .exchange_transaction_id
                .as_deref()
                .unwrap_or("without a venue id"),
            record.asset
        );
        match FactRecordProblem::from_store(&fact, &error) {
            FactRecordProblem::Refused(problem) => {
                tracing::error!(detail = %problem.detail, "the record refuses a loan movement; it is reported and not retried");
                Some(problem)
            }
            FactRecordProblem::Unavailable(problem) => {
                let mut pending = self
                    .publisher
                    .pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                let fact = (scope.clone(), record.clone());
                if !pending.loans.contains(&fact) {
                    pending.loans.push(fact);
                }
                Some(problem)
            }
        }
    }

    pub(crate) async fn record_transfer(&self, record: &v1::TransferRecord) -> Option<v1::Problem> {
        let observed_at = match producer_timestamp_now() {
            Ok(time) => time,
            Err(error) => return Some(dependency_problem(&error.to_string())),
        };
        let error = self
            .publisher
            .store
            .upsert_observed_transfer(record, &observed_at)
            .await
            .err()?;
        let fact = format!(
            "transfer {} of {}",
            record
                .exchange_transfer_id
                .as_deref()
                .unwrap_or("without a venue id"),
            record.asset
        );
        match FactRecordProblem::from_store(&fact, &error) {
            FactRecordProblem::Refused(problem) => {
                tracing::error!(detail = %problem.detail, "the record refuses a transfer; it is reported and not retried");
                Some(problem)
            }
            FactRecordProblem::Unavailable(problem) => {
                let mut pending = self
                    .publisher
                    .pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if !pending.transfers.contains(record) {
                    pending.transfers.push(record.clone());
                }
                Some(problem)
            }
        }
    }

    /// The source that carries reads of one wallet, and of one market when
    /// the read names an instrument.
    fn source_for_read(
        &self,
        wallet: i32,
        market_type: Option<i32>,
    ) -> Result<(usize, &Arc<SourceShared>), PictureRefusal> {
        self.sources
            .iter()
            .enumerate()
            .find(|(_, source)| match market_type {
                Some(market_type) => source.carries_fact(wallet, market_type),
                None => source
                    .wallets
                    .iter()
                    .any(|candidate| *candidate as i32 == wallet),
            })
            .ok_or(PictureRefusal::NotCarried)
    }

    pub(crate) fn picture_account(
        &self,
        wallet: i32,
    ) -> Result<v1::AccountSnapshot, PictureRefusal> {
        let (_, source) = self.source_for_read(wallet, None)?;
        let observed_at = producer_timestamp_now()
            .map_err(|error| PictureRefusal::Unavailable(dependency_problem(&error.to_string())))?;
        let state = source.state.lock();
        if let Some(problem) = &state.authentication {
            return Err(PictureRefusal::Authentication(problem.clone()));
        }
        let missing_picture = || {
            PictureRefusal::Unavailable(dependency_problem(
                "the account picture has not observed this wallet",
            ))
        };
        // A unified native source answers the logical wallets from its one
        // picture and keeps the requested wallet. A Spot view carries no
        // positions and none of their refused rows.
        let mut account = match state.picture.account(wallet, &observed_at) {
            Some(account) => account,
            None if source.source.wallet == v1::WalletKind::Unified => {
                let mut account = state
                    .picture
                    .account(v1::WalletKind::Unified as i32, &observed_at)
                    .ok_or_else(missing_picture)?;
                if let Some(scope) = account.account_scope.as_mut() {
                    scope.wallet = wallet;
                }
                if wallet == v1::WalletKind::Spot as i32 {
                    account.positions.clear();
                    let refused_positions = state
                        .picture
                        .refused_positions(v1::WalletKind::Unified as i32);
                    account
                        .refused_rows
                        .retain(|row| !refused_positions.contains(row));
                }
                account
            }
            None => return Err(missing_picture()),
        };
        let record_problem = state.record_problem(RecordScope::default());
        let freshness = account
            .freshness
            .iter_mut()
            .chain(
                account
                    .balances
                    .iter_mut()
                    .filter_map(|balance| balance.freshness.as_mut()),
            )
            .chain(
                account
                    .positions
                    .iter_mut()
                    .filter_map(|position| position.freshness.as_mut()),
            );
        for freshness in freshness {
            freshness.record_problem = record_problem.clone();
        }
        account.validate_contract().map_err(|error| {
            PictureRefusal::Unavailable(dependency_problem(&format!(
                "the account picture is incomplete: {error}"
            )))
        })?;
        Ok(account)
    }

    /// Whether one of this account's sources takes up the overflow evidence
    /// of `selection`.
    pub(crate) fn claims_overflow(&self, selection: &CorrectionInstrument) -> bool {
        self.sources
            .iter()
            .any(|source| source.claims(&self.account, selection))
    }

    /// An open order of any of this account's sources whose client order ID
    /// starts with `prefix`; `Err` while a source's picture has not completed
    /// its first correction, since it cannot tell.
    pub(crate) fn open_order_under(&self, prefix: &str) -> Result<Option<v1::OrderReference>, ()> {
        for source in &self.sources {
            let state = source.state.lock();
            if state.picture.accounts.is_empty() {
                return Err(());
            }
            if let Some(order) = state.picture.open_order_under(prefix) {
                return Ok(Some(order.clone()));
            }
        }
        Ok(None)
    }

    pub(crate) fn picture_orders(
        &self,
        wallet: i32,
        instrument: Option<&v1::InstrumentIdentity>,
        namespace: Option<&str>,
    ) -> Result<v1::OrderRecordBatch, PictureRefusal> {
        let (_, source) =
            self.source_for_read(wallet, instrument.map(|instrument| instrument.market_type))?;
        let observed_at = producer_timestamp_now()
            .map_err(|error| PictureRefusal::Unavailable(dependency_problem(&error.to_string())))?;
        let state = source.state.lock();
        if let Some(problem) = &state.authentication {
            return Err(PictureRefusal::Authentication(problem.clone()));
        }
        if state.picture.accounts.is_empty() {
            return Err(PictureRefusal::Unavailable(dependency_problem(
                "the account picture has not completed its first correction",
            )));
        }
        let freshness = state.freshness(
            &observed_at,
            RecordScope::instrument(instrument, FactKind::Order),
        );
        let mut orders = state
            .picture
            .open_orders(Some(wallet), instrument, namespace);
        for order in &mut orders {
            order.freshness = Some(freshness.clone());
        }
        Ok(v1::OrderRecordBatch {
            orders,
            observed_at: Some(observed_at),
            freshness: Some(Box::new(freshness)),
            refused_rows: state.picture.refused_orders(wallet, instrument),
        })
    }

    /// The freshness of one wallet, or of one instrument's facts of one kind
    /// in it: the source carrying it and the facts in that scope.
    pub(crate) fn freshness(
        &self,
        wallet: i32,
        instrument: Option<&v1::InstrumentIdentity>,
        kind: FactKind,
    ) -> Result<v1::AccountFreshness, PictureRefusal> {
        let (_, source) =
            self.source_for_read(wallet, instrument.map(|instrument| instrument.market_type))?;
        let observed_at = producer_timestamp_now()
            .map_err(|error| PictureRefusal::Unavailable(dependency_problem(&error.to_string())))?;
        let state = source.state.lock();
        Ok(state.freshness(&observed_at, RecordScope::instrument(instrument, kind)))
    }

    /// Run one correction round of the source carrying this wallet and market,
    /// and answer its outcome. Only a venue-fresh read asks for one, and its
    /// round is consumer work: EXI's estimate never holds it back.
    pub(crate) async fn correct_now(
        &self,
        wallet: i32,
        market_type: Option<i32>,
    ) -> Result<(), PictureRefusal> {
        let (index, source) = self.source_for_read(wallet, market_type)?;
        // Watch the round counter before reading the refusal, so a refusal
        // that lands in between still wakes this read.
        let mut rounds = source.rounds.subscribe();
        let before = *rounds.borrow_and_update();
        {
            let state = source.state.lock();
            if let Some(problem) = &state.authentication {
                return Err(PictureRefusal::Authentication(problem.clone()));
            }
            if let Some(problem) = &state.source_problem {
                return Err(PictureRefusal::Unavailable(problem.clone()));
            }
        }
        let commands = self
            .runtime
            .lock()
            .map_err(|_| {
                PictureRefusal::Unavailable(dependency_problem("private runtime lock failed"))
            })?
            .as_ref()
            .and_then(|runtime| runtime.commands.get(index).cloned())
            .ok_or_else(|| {
                PictureRefusal::Unavailable(dependency_problem(
                    "the private source worker is not running",
                ))
            })?;
        commands
            .send(SourceCommand::CorrectionDemand)
            .await
            .map_err(|_| {
                PictureRefusal::Unavailable(dependency_problem("the private source worker stopped"))
            })?;
        tokio::time::timeout(CORRECTION_WAIT_LIMIT, async {
            while *rounds.borrow_and_update() == before {
                rounds.changed().await.map_err(|_| {
                    PictureRefusal::Unavailable(dependency_problem(
                        "the private source worker stopped",
                    ))
                })?;
            }
            Ok(())
        })
        .await
        .map_err(|_| {
            PictureRefusal::Unavailable(dependency_problem(
                "account correction did not finish within 60 seconds",
            ))
        })??;
        let state = source.state.lock();
        if let Some(problem) = &state.authentication {
            return Err(PictureRefusal::Authentication(problem.clone()));
        }
        state
            .correction_problem
            .clone()
            .map_or(Ok(()), |problem| Err(PictureRefusal::Unavailable(problem)))
    }

    /// Record and publish a returned page before correction reads another page.
    /// A store that did not answer stops the read; a fact the store refuses is
    /// reported on its instrument and the read goes on.
    pub(crate) async fn observe_fill_window(
        &self,
        window: v1::FillsWindowBatch,
    ) -> Result<(), v1::Problem> {
        let scope = window
            .account_scope
            .ok_or_else(|| dependency_problem("fill page lacks account scope"))?;
        let instrument = window
            .instrument
            .ok_or_else(|| dependency_problem("fill page lacks instrument"))?;
        if window.native_entries_only {
            if let Ok((_, shared)) =
                self.source_for_read(scope.wallet, Some(instrument.market_type))
            {
                let mut state = shared.state.lock();
                state.picture.native_entries_only = true;
                state.picture.gap = true;
            }
        }
        let mut unavailable = None;
        for fill in window.fills {
            let source_time = fill.transact_time.clone();
            let observed = self
                .observe_fact(
                    scope.clone(),
                    instrument.market_type,
                    v1::PrivateEventPayload {
                        payload: Some(v1::private_event_payload::Payload::Fill(Box::new(fill))),
                    },
                    source_time,
                )
                .await;
            if let Some(FactRecordProblem::Unavailable(problem)) = observed {
                unavailable.get_or_insert(problem);
            }
        }
        for entry in window.native_entries {
            let source_time = entry.trade_time.clone().or(entry.sequence_time.clone());
            let observed = self
                .observe_fact(
                    scope.clone(),
                    instrument.market_type,
                    v1::PrivateEventPayload {
                        payload: Some(v1::private_event_payload::Payload::NativeExecutionEntry(
                            Box::new(entry),
                        )),
                    },
                    source_time,
                )
                .await;
            if let Some(FactRecordProblem::Unavailable(problem)) = observed {
                unavailable.get_or_insert(problem);
            }
        }
        unavailable.map_or(Ok(()), Err)
    }

    /// Record and publish a fact a venue read or command reply returned, on
    /// the source that carries its scope. It never waits behind a source's
    /// worker or correction.
    pub(crate) async fn observe_fact(
        &self,
        scope: v1::ExecutionAccountScope,
        market_type: i32,
        payload: v1::PrivateEventPayload,
        source_timestamp: Option<v1::Timestamp>,
    ) -> Option<FactRecordProblem> {
        let fact = SourceFact {
            scope,
            market_type,
            payload,
            source_timestamp,
            source_sequence: None,
            venue_event_id: None,
            received_at_ms: epoch_ms(),
        };
        match self
            .sources
            .iter()
            .find(|source| source.carries_fact(fact.scope.wallet, market_type))
        {
            Some(source) => self.publisher.publish_fact(source, fact).await,
            None => self.publisher.record_uncarried(fact).await,
        }
    }
}

fn status_item(status: v1::PrivateStreamStatus) -> v1::PrivateStreamItem {
    v1::PrivateStreamItem {
        item: Some(v1::private_stream_item::Item::Status(Box::new(status))),
    }
}

/// A payload about a whole wallet rather than one instrument's market.
fn wallet_level(event: &v1::PrivateEventEnvelope) -> bool {
    use v1::private_event_payload::Payload;
    matches!(
        event
            .payload
            .as_ref()
            .and_then(|payload| payload.payload.as_ref()),
        Some(Payload::BalanceUpdate(_) | Payload::AccountUpdate(_))
    )
}

fn item_matches_scopes(
    published: &Broadcast,
    scopes: &[v1::PrivateStreamScope],
    namespace: Option<&str>,
    admitted_kinds: &[i32],
) -> bool {
    use v1::private_stream_item::Item;
    // A wallet-level item matches every subscribed market of its source.
    let matches_wallet = |wallet: i32| {
        scopes
            .iter()
            .any(|scope| scope.wallet == wallet && published.markets.contains(&scope.market_type))
    };
    match published.item.item.as_ref() {
        Some(Item::AdditionalEventAdmission(_)) => false,
        Some(Item::Event(event)) => {
            if event
                .payload
                .as_ref()
                .and_then(exi_contract::additional_private_event_kind)
                .is_some_and(|kind| !admitted_kinds.contains(&(kind as i32)))
            {
                return false;
            }
            let Some(wallet) = event.scope.as_ref().map(|scope| scope.wallet) else {
                return false;
            };
            let matches_scope = if wallet_level(event) {
                matches_wallet(wallet)
            } else {
                scopes
                    .iter()
                    .any(|scope| scope.market_type == event.market_type && scope.wallet == wallet)
            };
            let matches_owner = namespace.is_none_or(|namespace| {
                event
                    .namespace
                    .as_deref()
                    .is_none_or(|owner| owner == namespace)
            });
            matches_scope && matches_owner
        }
        Some(Item::Correction(correction)) => {
            let matches_scope = correction
                .account_scope
                .as_ref()
                .is_some_and(|account| matches_wallet(account.wallet));
            let matches_owner = namespace.is_none_or(|namespace| {
                correction
                    .namespace
                    .as_deref()
                    .is_none_or(|owner| owner == namespace)
            });
            matches_scope && matches_owner
        }
        Some(Item::Status(status)) => status.scopes.iter().any(|scope| scopes.contains(scope)),
        None => false,
    }
}

fn private_client_id(instance_id: &str) -> String {
    format!("exi-private-session:{instance_id}")
}

fn private_sources_for_markets(
    declared: &[PrivateSource],
    markets: &[v1::MarketType],
) -> Result<Vec<PrivateSource>, PrivateServiceError> {
    let sources = declared
        .iter()
        .copied()
        .filter(|source| source.markets.iter().any(|market| markets.contains(market)))
        .collect::<Vec<_>>();
    if sources.is_empty() {
        return Err(PrivateServiceError::ConnectorConstruction);
    }
    Ok(sources)
}

struct PrivateSubscriberSpan;

impl Drop for PrivateSubscriberSpan {
    fn drop(&mut self) {
        tracing::debug!("private subscriber disconnected");
    }
}

fn store_unanswered(shared: &SourceShared) -> Option<v1::Problem> {
    shared.state.lock().store_unanswered.clone()
}

/// The problem of a failed store call; one the store did not answer marks the
/// source so its worker makes no further store call this round.
fn note_store_error(shared: &SourceShared, error: &FactStoreError) -> v1::Problem {
    let problem = error.problem();
    if !error.is_deterministic() {
        shared
            .state
            .lock()
            .store_unanswered
            .get_or_insert_with(|| problem.clone());
    }
    problem
}

fn correction_fact(
    scope: v1::ExecutionAccountScope,
    market_type: i32,
    payload: v1::private_event_payload::Payload,
    source_timestamp: Option<v1::Timestamp>,
) -> SourceFact {
    SourceFact {
        scope,
        market_type,
        payload: v1::PrivateEventPayload {
            payload: Some(payload),
        },
        source_timestamp,
        source_sequence: None,
        venue_event_id: None,
        received_at_ms: epoch_ms(),
    }
}

pub(crate) fn attribute_order(
    record: &mut v1::OrderRecord,
    namespaces: &Namespaces,
) -> Result<(), v1::Problem> {
    let reference = record
        .order
        .as_ref()
        .ok_or_else(|| dependency_problem("venue order lacks identity"))?;
    let instrument = reference
        .instrument
        .as_ref()
        .ok_or_else(|| dependency_problem("venue order lacks instrument"))?;
    // A label the order already carries is the one its fact was recorded
    // with; resolving it again could answer differently after a registration
    // and leave the stream event and the stored row in different namespaces.
    if record
        .namespace
        .as_deref()
        .is_some_and(|namespace| !namespace.is_empty())
    {
        return Ok(());
    }
    record.namespace = Some(namespaces.owner(
        instrument.venue,
        reference.client_order_id.as_deref().unwrap_or(""),
    ));
    Ok(())
}

/// Whether a refused venue row may still be expressed by a later read. A
/// refusal a dependency owns, such as a catalog that has not been read, can;
/// a contract refusal cannot, because re-reading the row gives the same
/// refusal.
pub(crate) fn refusal_holds_coverage(refusal: &v1::RowRefusal) -> bool {
    refusal
        .problem
        .as_ref()
        .is_some_and(|problem| problem.retry_disposition == v1::RetryDisposition::Retryable as i32)
}

/// Attribute one private payload to its owning namespace, which the event
/// envelope carries.
fn attribute_payload(
    account: &v1::AccountIdentity,
    payload: &mut v1::PrivateEventPayload,
    namespaces: &Namespaces,
) -> Result<Option<String>, v1::Problem> {
    use v1::private_event_payload::Payload;
    let Some(payload) = payload.payload.as_mut() else {
        return Ok(None);
    };
    match payload {
        Payload::ConditionalOrder(record) => {
            let client_id = record.parent_client_conditional_id.as_deref().unwrap_or("");
            Ok(Some(namespaces.owner(account.venue, client_id)))
        }
        Payload::Order(record) => {
            attribute_order(record, namespaces)?;
            Ok(record.namespace.clone())
        }
        Payload::NativeExecutionEntry(entry) => {
            entry.namespace = Some(namespaces.owner(
                account.venue,
                entry.client_order_id.as_deref().unwrap_or(""),
            ));
            Ok(entry.namespace.clone())
        }
        Payload::Fill(fill) => {
            fill.namespace = Some(namespaces.owner(account.venue, &fill.client_order_id));
            Ok(fill.namespace.clone())
        }
        Payload::TransferUpdate(update) => Ok(update.transfer.as_mut().and_then(|transfer| {
            transfer
                .namespace
                .get_or_insert_with(|| "foreign".to_owned());
            transfer.namespace.clone()
        })),
        Payload::OrderAbsent(absent) => {
            let Some(selector) = &absent.order else {
                return Ok(None);
            };
            let client_id = match &selector.order_id {
                Some(v1::order_selector::OrderId::ClientOrderId(id)) => id.as_str(),
                _ => "",
            };
            Ok(Some(namespaces.owner(account.venue, client_id)))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use exi_venues::namespaces::Registrations;
    use v1::private_event_payload::Payload;

    const MARKETS: &[v1::MarketType] = &[v1::MarketType::Futures];

    fn account() -> v1::AccountIdentity {
        v1::AccountIdentity {
            venue: v1::ExiVenue::Binance as i32,
            account_uid: "private-routing".into(),
        }
    }

    fn scope() -> v1::ExecutionAccountScope {
        v1::ExecutionAccountScope {
            account: Some(account()),
            wallet: v1::WalletKind::Futures as i32,
        }
    }

    fn instrument() -> v1::InstrumentIdentity {
        v1::InstrumentIdentity {
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: "BTCUSDT".into(),
            instrument_id: "instrument://binance/futures/BTCUSDT".into(),
        }
    }

    fn order(
        exchange_order_id: &str,
        client_order_id: Option<&str>,
        state: v1::OrderState,
        source_ms: i64,
    ) -> v1::OrderRecord {
        v1::OrderRecord {
            order: Some(v1::OrderReference {
                account_scope: Some(scope()),
                instrument: Some(instrument()),
                client_order_id: client_order_id.map(str::to_owned),
                exchange_order_id: Some(exchange_order_id.into()),
            }),
            state: state as i32,
            source_time: Some(v1::Timestamp {
                epoch_value: source_ms,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::SourceTransaction as i32,
            }),
            ..Default::default()
        }
    }

    fn fact(record: v1::OrderRecord) -> SourceFact {
        SourceFact {
            scope: scope(),
            market_type: v1::MarketType::Futures as i32,
            payload: v1::PrivateEventPayload {
                payload: Some(v1::private_event_payload::Payload::Order(Box::new(record))),
            },
            source_timestamp: None,
            source_sequence: None,
            venue_event_id: None,
            received_at_ms: 1,
        }
    }

    fn shared() -> Arc<SourceShared> {
        let scopes = vec![v1::PrivateStreamScope {
            wallet: v1::WalletKind::Futures as i32,
            market_type: v1::MarketType::Futures as i32,
        }];
        let mut state = SourceState::new(
            false,
            Arc::new(
                OverflowFile::load(&std::env::temp_dir().join("exi-private-routing-test"))
                    .expect("no evidence file holds no evidence"),
            ),
        );
        state.stream = Some(
            PrivateStreamCoordinator::new(
                v1::ExiVenue::Binance,
                account(),
                v1::ProducerIdentity {
                    instance_id: "private-routing".into(),
                },
                scopes.clone(),
            )
            .expect("the source's scopes match its account"),
        );
        Arc::new(SourceShared {
            source: PrivateSource {
                label: "test",
                wallet: v1::WalletKind::Futures,
                markets: MARKETS,
                rest_scopes: &[],
            },
            scopes,
            markets: vec![v1::MarketType::Futures as i32].into(),
            wallets: vec![v1::WalletKind::Futures],
            state: TrackedMutex::new(state),
            rounds: watch::channel(0).0,
            queued: tokio::sync::Notify::new(),
        })
    }

    fn event_namespace(broadcast: &Broadcast) -> Option<&str> {
        match broadcast.item.item.as_ref() {
            Some(v1::private_stream_item::Item::Event(event)) => event.namespace.as_deref(),
            _ => None,
        }
    }

    fn payload_namespace(broadcast: &Broadcast) -> Option<&str> {
        match broadcast.item.item.as_ref() {
            Some(v1::private_stream_item::Item::Event(event)) => match event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref())
            {
                Some(Payload::Order(record)) => record.namespace.as_deref(),
                _ => None,
            },
            _ => None,
        }
    }

    // Rule: Tracking; EXI labels a fact when it records it, and a label the
    // fact already carries is not resolved again. Module/interface:
    // attribute_order under the store's registrations. Control: an order that
    // carries no label takes the owner its client ID names.
    #[test]
    fn an_order_that_carries_a_namespace_is_not_attributed_again() {
        let namespaces = Namespaces::default();
        namespaces.replace(
            Registrations::from_rows([(
                v1::ExiVenue::Binance,
                "bn_".to_owned(),
                "alpha".to_owned(),
            )])
            .expect("one prefix"),
        );
        let mut recorded = order("42", Some("bn_1"), v1::OrderState::Live, 1);
        recorded.namespace = Some("foreign".into());
        attribute_order(&mut recorded, &namespaces).expect("the order states an identity");
        assert_eq!(
            recorded.namespace.as_deref(),
            Some("foreign"),
            "the label the fact was recorded with is kept"
        );

        let mut unattributed = order("43", Some("bn_2"), v1::OrderState::Live, 1);
        attribute_order(&mut unattributed, &namespaces).expect("the order states an identity");
        assert_eq!(unattributed.namespace.as_deref(), Some("alpha"));
    }

    // Rule: Tracking; a fact's stream event and its stored row carry the one
    // label resolved when the fact is recorded, so a registration committed
    // between that label and the record does not split them.
    // Module/interface: attribute_order -> Publisher::record_and_publish.
    // Control: a registration in place before the fact is labeled gives the
    // owner on both.
    #[tokio::test]
    async fn a_fact_keeps_the_namespace_it_was_recorded_with() {
        let store = Arc::new(FactStore::from_env(1));
        let mut record = order("42", Some("bn_1"), v1::OrderState::Live, 1);
        attribute_order(&mut record, store.namespaces()).expect("the order states an identity");
        assert_eq!(record.namespace.as_deref(), Some("foreign"));
        // The registration commits after the fact is labeled and before it is
        // recorded.
        store.namespaces().replace(
            Registrations::from_rows([(
                v1::ExiVenue::Binance,
                "bn_".to_owned(),
                "alpha".to_owned(),
            )])
            .expect("one prefix"),
        );
        let (sender, mut published) = broadcast::channel(8);
        let publisher = Publisher {
            account: account(),
            store,
            sender,
            pending: Arc::new(SyncMutex::new(AccountPending::default())),
            transport_facts: Arc::new(exi_venues::TransportFacts::default()),
        };
        let shared = shared();
        let scopes = shared.scopes.clone();

        publisher
            .record_and_publish(&shared, fact(record), false)
            .await;
        let event = published.recv().await.expect("the fact is published");
        assert_eq!(
            event_namespace(&event),
            Some("foreign"),
            "the event carries the label the fact was recorded with"
        );
        assert_eq!(
            payload_namespace(&event),
            event_namespace(&event),
            "the label stored on the row and the event's label are the same"
        );
        assert!(item_matches_scopes(&event, &scopes, Some("foreign"), &[]));
    }

    // Rule: a later fact about a known order that states no client order ID is
    // pushed to the namespace that owns the order, not to the foreign namespace
    // its own missing label names. Module/interface: Publisher
    // record_and_publish -> the picture's merged owner -> the broadcast
    // envelope and the named-subscription filter. Control: a fact about an
    // order the picture does not hold keeps its own foreign label.
    #[tokio::test]
    async fn a_later_fact_without_a_client_id_is_pushed_to_its_orders_namespace() {
        let store = Arc::new(FactStore::from_env(1));
        store.namespaces().replace(
            Registrations::from_rows([(
                v1::ExiVenue::Binance,
                "bn_".to_owned(),
                "alpha".to_owned(),
            )])
            .expect("one prefix"),
        );
        let (sender, mut published) = broadcast::channel(8);
        let publisher = Publisher {
            account: account(),
            store,
            sender,
            pending: Arc::new(SyncMutex::new(AccountPending::default())),
            transport_facts: Arc::new(exi_venues::TransportFacts::default()),
        };
        let shared = shared();
        let scopes = shared.scopes.clone();

        publisher
            .record_and_publish(
                &shared,
                fact(order("42", Some("bn_1"), v1::OrderState::Live, 1)),
                false,
            )
            .await;
        let first = published.recv().await.expect("the first fact is published");
        assert_eq!(event_namespace(&first), Some("alpha"));
        assert!(item_matches_scopes(&first, &scopes, Some("alpha"), &[]));

        publisher
            .record_and_publish(
                &shared,
                fact(order("42", None, v1::OrderState::Live, 2)),
                false,
            )
            .await;
        let later = published.recv().await.expect("the later fact is published");
        assert_eq!(
            event_namespace(&later),
            Some("alpha"),
            "the client ID the picture holds names the owner"
        );
        assert!(
            item_matches_scopes(&later, &scopes, Some("alpha"), &[]),
            "the owner's named subscription receives the later fact"
        );
        assert!(
            !item_matches_scopes(&later, &scopes, Some("foreign"), &[]),
            "a foreign subscriber does not receive it"
        );

        publisher
            .record_and_publish(
                &shared,
                fact(order("99", None, v1::OrderState::Live, 3)),
                false,
            )
            .await;
        let unknown = published
            .recv()
            .await
            .expect("the unknown order's fact is published");
        assert_eq!(
            event_namespace(&unknown),
            Some("foreign"),
            "an order the picture does not hold keeps its own label"
        );
    }

    /// A state root of the test's own, removed when the test ends.
    struct Scratch {
        root: std::path::PathBuf,
    }

    impl Scratch {
        fn new(name: &str) -> Self {
            let root = std::env::temp_dir()
                .join(format!("exi-private-queue-{}-{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir_all(&root).expect("the state root is created");
            Self { root }
        }

        fn state(&self) -> SourceState {
            SourceState::new(
                false,
                Arc::new(OverflowFile::load(&self.root).expect("the evidence file loads")),
            )
        }

        fn file(&self) -> String {
            std::fs::read_to_string(self.root.join("private-overflow.json"))
                .expect("the evidence file is written")
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn queue_scope() -> v1::ExecutionAccountScope {
        v1::ExecutionAccountScope {
            account: Some(v1::AccountIdentity {
                venue: v1::ExiVenue::Binance as i32,
                account_uid: "alpha".to_owned(),
            }),
            wallet: v1::WalletKind::Futures as i32,
        }
    }

    fn queue_instrument() -> v1::InstrumentIdentity {
        v1::InstrumentIdentity {
            instrument_id: "instrument://binance/futures/BTCUSDT".to_owned(),
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: "BTCUSDT".to_owned(),
        }
    }

    fn time(epoch_value: i64) -> v1::Timestamp {
        v1::Timestamp {
            epoch_value,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceTransaction as i32,
        }
    }

    fn selection() -> CorrectionInstrument {
        CorrectionInstrument {
            scope: queue_scope(),
            instrument: queue_instrument(),
        }
    }

    fn fill(id: &str, at: i64) -> Payload {
        Payload::Fill(Box::new(v1::FillRecord {
            instrument: Some(queue_instrument()),
            exchange_order_id: id.to_owned(),
            trade_id: id.to_owned(),
            transact_time: Some(time(at)),
            ..Default::default()
        }))
    }

    fn queue_order(id: &str, at: i64) -> Payload {
        Payload::Order(Box::new(v1::OrderRecord {
            order: Some(v1::OrderReference {
                account_scope: Some(queue_scope()),
                instrument: Some(queue_instrument()),
                exchange_order_id: Some(id.to_owned()),
                ..Default::default()
            }),
            source_time: Some(time(at)),
            ..Default::default()
        }))
    }

    /// Settle a fact the store did not answer for, as a publisher does during
    /// an outage.
    fn settle_unavailable(state: &mut SourceState, payload: &Payload) {
        let identity = fact_identity(payload).expect("the fact carries an identity");
        let problem = FactRecordProblem::Unavailable(named_problem(
            "a fill",
            dependency_problem("Postgres did not answer"),
        ));
        state.settle(&identity, &queue_scope(), payload, Some(&problem));
    }

    // Rule: the oldest fill or native execution entry a source still queues
    // for one instrument is durable evidence, so a restart reads the
    // instrument from there although the queue itself dies with the process
    // (implementation/streams.md). Unit: a store that did not answer a fill ->
    // the queue's evidence -> the evidence file. Control: a live fact
    // recorded on a source whose queue is empty makes no evidence.
    #[test]
    fn a_queued_fill_makes_its_instrument_evidence() {
        let scratch = Scratch::new("queued-fill");
        let mut state = scratch.state();
        settle_unavailable(&mut state, &fill("1001", 1_000));
        assert_eq!(state.overflow.queued.len(), 1, "one instrument is evidence");
        assert_eq!(state.overflow.queued[0].count, 1);
        assert_eq!(
            state.overflow.queued[0]
                .earliest
                .as_ref()
                .map(|time| time.epoch_value),
            Some(1_000)
        );
        let written = scratch.file();
        assert!(
            written.contains(r#""instrument_id":"instrument://binance/futures/BTCUSDT""#),
            "the file names the instrument: {written}"
        );
        assert!(
            written.contains("fill 1001 of order 1001 on instrument://binance/futures/BTCUSDT"),
            "the file names the oldest fact: {written}"
        );
        assert!(
            written.contains(r#""queued":true"#),
            "the entry says its fact was queued: {written}"
        );
    }

    // Rule: a queued fact older than the one the evidence names moves the
    // instrument's read start; a later one changes nothing.
    #[test]
    fn an_older_queued_fill_moves_the_instruments_evidence() {
        let scratch = Scratch::new("older-fill");
        let mut state = scratch.state();
        settle_unavailable(&mut state, &fill("newer", 2_000));
        settle_unavailable(&mut state, &fill("older", 1_000));
        let queued = &state.overflow.queued[0];
        assert_eq!(queued.count, 2);
        assert_eq!(
            queued.earliest.as_ref().map(|time| time.epoch_value),
            Some(1_000)
        );
        assert!(
            queued.oldest.contains("fill older of order older"),
            "the oldest fact is named: {}",
            queued.oldest
        );
        assert!(
            scratch.file().contains("fill older of order older"),
            "the older fact is written: {}",
            scratch.file()
        );
    }

    // Rule: a queued order update is not correction evidence, because no
    // correction reads an order update again (implementation/streams.md).
    #[test]
    fn a_queued_order_update_makes_no_evidence() {
        let scratch = Scratch::new("queued-order");
        let mut state = scratch.state();
        settle_unavailable(&mut state, &queue_order("1001", 1_000));
        assert_eq!(state.pending.len(), 1, "the order update is queued");
        assert!(
            state.overflow.queued.is_empty(),
            "an order update makes no instrument evidence"
        );
        assert!(
            !scratch.root.join("private-overflow.json").exists(),
            "no evidence file is written"
        );
    }

    // Rule: a restart reads the queue's instruments from the oldest queued
    // fact's venue time, and reports that facts were not recorded before it
    // started (implementation/streams.md).
    #[test]
    fn a_restart_reads_a_queued_fills_instrument_from_its_time() {
        let scratch = Scratch::new("restart-queued");
        {
            let mut state = scratch.state();
            settle_unavailable(&mut state, &fill("old", 1_000));
        }
        let file = Arc::new(OverflowFile::load(&scratch.root).expect("the evidence file loads"));
        let restored = file.restore(|_| true);
        let mut state = SourceState::new(false, file);
        state.restore_overflow(restored);
        assert_eq!(state.overflow.instruments.len(), 1);
        let evidence = &state.overflow.instruments[0];
        assert!(evidence.restored && evidence.from_queue);
        assert_eq!(
            evidence.earliest.as_ref().map(|time| time.epoch_value),
            Some(1_000),
            "the read starts no later than the queued fill"
        );
        assert!(
            state.fills_pending.instruments.contains(&selection()),
            "the next correction reads the instrument"
        );
        let detail = state
            .record_problem(RecordScope::default())
            .expect("the source reports the unrecorded facts")
            .detail;
        assert!(
            detail.starts_with(
                "facts the store did not answer for were not recorded, before this source \
                 started and 0 since"
            ),
            "the problem is truthful about the queued facts: {detail}"
        );
        assert!(
            detail.contains(
                "the oldest fill old of order old on instrument://binance/futures/BTCUSDT"
            ),
            "the problem names the oldest fact: {detail}"
        );
    }

    // Rule: evidence of facts no queue held keeps the wording a file without
    // the queue's marker has always had, so a file an earlier EXI wrote is
    // read as before (implementation/streams.md).
    #[test]
    fn a_file_without_the_queue_marker_is_past_cap_evidence() {
        let scratch = Scratch::new("legacy-file");
        let venue = v1::ExiVenue::Binance as i32;
        let milliseconds = v1::TimeUnit::Milliseconds as i32;
        let transaction = v1::TimestampKind::SourceTransaction as i32;
        std::fs::write(
            scratch.root.join("private-overflow.json"),
            format!(
                r#"{{"version":1,"entries":[{{"selection":{{"account":{{"venue":{venue},"account_uid":"alpha"}},"wallet":{},"instrument":{{"venue":{venue},"market_type":{},"venue_symbol":"BTCUSDT","instrument_id":"instrument://binance/futures/BTCUSDT"}}}},"oldest":"fill past of order past on instrument://binance/futures/BTCUSDT","oldest_time":{{"epoch_value":1700000000000,"unit":{milliseconds},"kind":{transaction}}},"earliest":{{"epoch_value":1700000000000,"unit":{milliseconds},"kind":{transaction}}}}}]}}"#,
                v1::WalletKind::Futures as i32,
                v1::MarketType::Futures as i32,
            ),
        )
        .expect("the legacy file is written");
        let file = Arc::new(OverflowFile::load(&scratch.root).expect("the legacy file loads"));
        let restored = file.restore(|_| true);
        let mut state = SourceState::new(false, file);
        state.restore_overflow(restored);
        assert!(!state.overflow.instruments[0].from_queue);
        let detail = state
            .record_problem(RecordScope::default())
            .expect("the source reports the unrecorded facts")
            .detail;
        assert!(
            detail.starts_with(
                "facts the store did not answer for were not queued, before this source started \
                 and 0 since"
            ),
            "the legacy wording is kept: {detail}"
        );
    }

    // Rule: the queue's evidence leaves the file once the flush wrote the
    // instrument's last queued fill; while some remain it may name an older,
    // already written fact, which only makes a restart read more.
    #[test]
    fn the_queues_evidence_leaves_when_the_last_queued_fact_is_written() {
        let scratch = Scratch::new("flushed-queue");
        let mut state = scratch.state();
        settle_unavailable(&mut state, &fill("first", 1_000));
        settle_unavailable(&mut state, &fill("second", 2_000));
        assert!(state.dequeue(0), "the first fill is the queue's head");
        state.refresh_queue_evidence();
        assert_eq!(state.overflow.queued[0].count, 1);
        assert!(
            scratch.file().contains("fill first of order first"),
            "the evidence keeps naming the older fact: {}",
            scratch.file()
        );
        assert!(state.dequeue(0), "the second fill is the queue's head");
        state.refresh_queue_evidence();
        assert!(state.overflow.queued.is_empty());
        assert_eq!(
            scratch.file(),
            r#"{"version":1,"entries":[]}"#,
            "the instrument leaves the file"
        );
    }

    // Rule: an instrument's queued evidence and its evidence of facts past the
    // cap share one file entry; the queued fact's time wins while it is queued,
    // and the entry stays for the facts past the cap once the queue empties.
    #[test]
    fn queued_evidence_merges_with_past_cap_evidence() {
        let scratch = Scratch::new("merged-evidence");
        let mut state = scratch.state();
        state.overflow.instruments.push(OverflowInstrument {
            selection: selection(),
            last_ms: 0,
            oldest_time: Some(time(5_000)),
            oldest: "fill past of order past on instrument://binance/futures/BTCUSDT".to_owned(),
            earliest: Some(time(5_000)),
            native_entries_only: false,
            restored: false,
            from_queue: false,
        });
        settle_unavailable(&mut state, &fill("queued", 1_000));
        let written = scratch.file();
        assert!(
            written.contains("fill queued of order queued"),
            "the queued fact is the oldest: {written}"
        );
        assert!(state.dequeue(0));
        state.refresh_queue_evidence();
        let written = scratch.file();
        assert!(
            written.contains("fill past of order past"),
            "the past-cap fact stays: {written}"
        );
        assert!(
            !written.contains(r#""queued":true"#),
            "the entry no longer names a queued fact: {written}"
        );
        assert_eq!(state.overflow.instruments.len(), 1);
    }

    // Rule: queue evidence a failed write left out of the file is reported on
    // the source, and a write that succeeds clears the report
    // (implementation/streams.md).
    #[test]
    fn queue_evidence_the_file_does_not_hold_is_reported() {
        let scratch = Scratch::new("failed-write");
        let mut state = scratch.state();
        // A directory where the file goes refuses the rename over it.
        std::fs::create_dir(scratch.root.join("private-overflow.json"))
            .expect("the file path is occupied");
        settle_unavailable(&mut state, &fill("1001", 1_000));
        assert!(state.overflow.unwritten.is_some(), "the write did not land");
        let detail = state
            .record_problem(RecordScope::default())
            .expect("the source reports the durability problem")
            .detail;
        assert!(
            detail.contains("EXI could not write their instruments to its state root"),
            "the problem names the lost evidence: {detail}"
        );
        std::fs::remove_dir(scratch.root.join("private-overflow.json"))
            .expect("the file path is free");
        state.write_overflow(&[]);
        assert!(state.overflow.unwritten.is_none());
        let detail = state
            .record_problem(RecordScope::default())
            .expect("the queued fact's own problem remains")
            .detail;
        assert!(
            detail.contains("Postgres did not answer"),
            "the queue's own problem is reported once the evidence is durable: {detail}"
        );
        assert!(scratch.file().contains(r#""queued":true"#));
    }

    // Rule: overflowing a fill onto native-entry-only evidence clears
    // `native_entries_only` and persists that transition to disk even when the
    // fill is newer than the existing `oldest_time` and `earliest`, and legacy
    // files without the field restore as mixed (`native_entries_only: false`)
    // (implementation/streams.md). Module/interface: `SourceState::overflow_evidence`
    // and `OverflowFile`. Control: native-only evidence persists `true`, and
    // reloading after a newer fill restores `false`.
    #[test]
    fn overflow_native_entries_only_transition_persists_and_round_trips() {
        let root = std::env::temp_dir().join(format!(
            "exi-overflow-native-flag-{}-{}",
            std::process::id(),
            epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        let file = Arc::new(OverflowFile::load(&root).expect("load empty root"));
        let mut state = SourceState::new(false, Arc::clone(&file));
        let native = v1::private_event_payload::Payload::NativeExecutionEntry(Box::new(
            v1::NativeExecutionEntry {
                entry_id: "entry-1".into(),
                trade_time: Some(v1::Timestamp {
                    epoch_value: 1_000,
                    unit: v1::TimeUnit::Milliseconds as i32,
                    kind: v1::TimestampKind::SourceTransaction as i32,
                }),
                instrument: Some(instrument()),
                ..Default::default()
            },
        ));
        state.overflow_evidence(&scope(), &native);
        let restored_native = OverflowFile::load(&root)
            .expect("reload after native overflow")
            .restore(|_| true);
        assert_eq!(restored_native.len(), 1);
        assert!(restored_native[0].native_entries_only);

        let newer_fill = v1::private_event_payload::Payload::Fill(Box::new(v1::FillRecord {
            trade_id: "trade-2".into(),
            exchange_order_id: "order-2".into(),
            instrument: Some(instrument()),
            transact_time: Some(v1::Timestamp {
                epoch_value: 2_000,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::SourceTransaction as i32,
            }),
            ..Default::default()
        }));
        state.overflow_evidence(&scope(), &newer_fill);
        assert!(!state.overflow.instruments[0].native_entries_only);
        let restored_mixed = OverflowFile::load(&root)
            .expect("reload after mixed overflow")
            .restore(|_| true);
        assert_eq!(restored_mixed.len(), 1);
        assert!(
            !restored_mixed[0].native_entries_only,
            "true->false transition is persisted even when oldest and earliest stay unchanged"
        );

        let raw: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("private-overflow.json")).unwrap())
                .unwrap();
        let mut legacy = raw.clone();
        legacy["entries"][0]
            .as_object_mut()
            .unwrap()
            .remove("native_entries_only");
        std::fs::write(
            root.join("private-overflow.json"),
            serde_json::to_vec(&legacy).unwrap(),
        )
        .unwrap();
        let restored_legacy = OverflowFile::load(&root)
            .expect("reload legacy format without native_entries_only")
            .restore(|_| true);
        assert_eq!(restored_legacy.len(), 1);
        assert!(!restored_legacy[0].native_entries_only);

        let _ = std::fs::remove_dir_all(&root);
    }

    // One private source over a synthetic venue seam and a synthetic session,
    // so a case drives its rounds on a paused clock without a venue or a store.

    use exi_venues::venue::dispatch::AuthenticatedFillHistory;
    use exi_venues::venue::execution_seam::{
        ExecutionConstraintValues, KeyStatement, ProjectionWallets, RecordedOrderIdentities,
        ResyncInstruments, VenueExecution, VenueFuture,
    };
    use exi_venues::venue::language::{
        CallScope, DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch,
    };
    use exi_venues::venue::private_runner::{PrivateRestScope, PrivateSource, PrivateSourceEvent};
    use exi_venues::venue::private_seam::{PrivateConnector, PrivateDecodeError, PrivateDecoder};
    use exi_venues::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};
    use std::sync::atomic::AtomicBool;

    static SYNTHETIC_SOURCES: [PrivateSource; 1] = [PrivateSource {
        label: "synthetic",
        wallet: v1::WalletKind::Spot,
        markets: &[v1::MarketType::Spot],
        rest_scopes: &[PrivateRestScope::Spot],
    }];

    fn synthetic_source() -> PrivateSource {
        PrivateSource {
            label: "synthetic",
            wallet: v1::WalletKind::Spot,
            markets: &[v1::MarketType::Spot],
            rest_scopes: &[PrivateRestScope::Spot],
        }
    }

    fn synthetic_account() -> v1::AccountIdentity {
        v1::AccountIdentity {
            venue: v1::ExiVenue::Binance as i32,
            account_uid: "synthetic".into(),
        }
    }

    fn synthetic_scope() -> v1::ExecutionAccountScope {
        v1::ExecutionAccountScope {
            account: Some(synthetic_account()),
            wallet: v1::WalletKind::Spot as i32,
        }
    }

    fn synthetic_instrument() -> v1::InstrumentIdentity {
        v1::InstrumentIdentity {
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Spot as i32,
            venue_symbol: "BTCUSDT".into(),
            instrument_id: "instrument://binance/spot/BTCUSDT".into(),
        }
    }

    fn synthetic_time() -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: exi_venues::venue::private_runner::epoch_ms(),
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        }
    }

    fn synthetic_source_time() -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: exi_venues::venue::private_runner::epoch_ms(),
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceTransaction as i32,
        }
    }

    fn synthetic_refusal() -> v1::RowRefusal {
        v1::RowRefusal {
            row: r#"{"symbol":"BTCUSDT","orderId":31,"type":"TRAILING_STOP_LOSS"}"#.into(),
            problem: Some(dependency_problem(
                "the venue row cannot be expressed in the contract",
            )),
            instrument: None,
        }
    }

    /// The terminal update a synthetic frame carries for an order the venue's
    /// open-order read refused.
    fn synthetic_terminal_order() -> v1::OrderRecord {
        v1::OrderRecord {
            order: Some(v1::OrderReference {
                account_scope: Some(synthetic_scope()),
                instrument: Some(synthetic_instrument()),
                client_order_id: None,
                exchange_order_id: Some("31".into()),
            }),
            state: v1::OrderState::Terminal as i32,
            source_time: Some(synthetic_source_time()),
            ..Default::default()
        }
    }

    struct SyntheticVenue {
        refuse_row: Arc<AtomicBool>,
        reads: Arc<SyncMutex<Vec<String>>>,
    }

    impl SyntheticVenue {
        fn batch(&self, orders: Vec<v1::OrderRecord>) -> v1::OrderRecordBatch {
            v1::OrderRecordBatch {
                orders,
                refused_rows: if self.refuse_row.load(Ordering::SeqCst) {
                    vec![synthetic_refusal()]
                } else {
                    Vec::new()
                },
                observed_at: Some(synthetic_time()),
                ..Default::default()
            }
        }
    }

    impl VenueExecution for SyntheticVenue {
        fn validate(&self, _call: &ExecutionCall) -> Result<(), v1::Problem> {
            Ok(())
        }

        fn execute<'a>(
            &'a self,
            _caller: CallScope<'a>,
            _account: &'a v1::AccountIdentity,
            call: &'a ExecutionCall,
            _mutation: Option<MutationDispatch>,
            _fill_history: &'a mut Option<AuthenticatedFillHistory>,
            _recorded_orders: &'a dyn RecordedOrderIdentities,
        ) -> VenueFuture<'a, Result<ExecutionReply, DispatchFailure>> {
            Box::pin(async move {
                self.reads
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(call.operation().as_str_name().to_ascii_lowercase());
                match call {
                    ExecutionCall::GetAccountSnapshot(request) => {
                        let snapshot = v1::AccountSnapshot {
                            account_scope: request.account_scope.clone(),
                            observed_at: Some(synthetic_time()),
                            source_update_time: Some(synthetic_source_time()),
                            permissions: Some(v1::AccountPermissions::default()),
                            ..Default::default()
                        };
                        Ok(ExecutionReply::GetAccountSnapshot(
                            v1::GetAccountSnapshotResult {
                                outcome: Some(v1::get_account_snapshot_result::Outcome::Snapshot(
                                    Box::new(snapshot),
                                )),
                            },
                        ))
                    }
                    ExecutionCall::GetOpenOrders(_) => {
                        Ok(ExecutionReply::GetOpenOrders(v1::GetOpenOrdersResult {
                            outcome: Some(v1::get_open_orders_result::Outcome::Batch(
                                self.batch(Vec::new()),
                            )),
                        }))
                    }
                    ExecutionCall::GetPositions(_) => {
                        Ok(ExecutionReply::GetPositions(v1::GetPositionsResult {
                            outcome: Some(v1::get_positions_result::Outcome::Batch(
                                v1::PositionBatch {
                                    observed_at: Some(synthetic_time()),
                                    ..Default::default()
                                },
                            )),
                        }))
                    }
                    other => panic!("an order-only round must not read {other:?}"),
                }
            })
        }

        fn projection_wallets(&self, selected: &[v1::WalletKind]) -> ProjectionWallets {
            ProjectionWallets::selected(selected, |_| false)
        }

        fn resync_instruments(
            &self,
            _wallet: v1::WalletKind,
        ) -> Result<ResyncInstruments, v1::Problem> {
            Ok(ResyncInstruments::Unfiltered)
        }

        fn execution_constraints<'a>(
            &'a self,
            _caller: CallScope<'a>,
            _instrument: &'a v1::InstrumentIdentity,
        ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>> {
            Box::pin(async move { Err(v1::OperationFailure::default()) })
        }

        fn key_statement<'a>(
            &'a self,
            _caller: CallScope<'a>,
            _account: &'a v1::AccountIdentity,
        ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>> {
            Box::pin(async move { Err(v1::OperationFailure::default()) })
        }
    }

    struct SyntheticDecoder;

    impl PrivateDecoder for SyntheticDecoder {
        fn input_cell(
            &self,
            _source: PrivateSource,
            _payload: &[u8],
        ) -> (Vec<v1::MarketType>, &'static str) {
            (vec![v1::MarketType::Spot], "synthetic")
        }

        fn decode(
            &mut self,
            _scope: &v1::ExecutionAccountScope,
            _source: PrivateSource,
            payload: &[u8],
            _authoritative_fill: Option<&v1::FillRecord>,
        ) -> Result<PrivateFrameOutcome, PrivateDecodeError> {
            if payload != b"terminal-order" {
                return Err(PrivateDecodeError::WrongSource);
            }
            Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
                vec![DecodedPrivateEvent {
                    market_type: v1::MarketType::Spot,
                    source_timestamp: synthetic_time(),
                    source_sequence: None,
                    venue_event_id: "synthetic-event".into(),
                    payload: v1::PrivateEventPayload {
                        payload: Some(Payload::Order(Box::new(synthetic_terminal_order()))),
                    },
                }],
                false,
            )))
        }

        fn reset_connection(&mut self, _source: PrivateSource) {}
    }

    struct SyntheticConnector {
        events: Arc<SyncMutex<Option<mpsc::Sender<PrivateSourceEvent>>>>,
    }

    impl PrivateConnector for SyntheticConnector {
        fn sources(&self) -> &'static [PrivateSource] {
            &SYNTHETIC_SOURCES
        }

        fn decoder(&self, _account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder> {
            Box::new(SyntheticDecoder)
        }

        fn spawn(
            &self,
            _sources: &[PrivateSource],
            _account: v1::AccountIdentity,
            _client_id: String,
            events: mpsc::Sender<PrivateSourceEvent>,
            _shutdown: watch::Receiver<bool>,
        ) -> JoinSet<()> {
            *self.events.lock().unwrap_or_else(PoisonError::into_inner) = Some(events);
            JoinSet::new()
        }
    }

    struct SyntheticSource {
        shared: Arc<SourceShared>,
        reads: Arc<SyncMutex<Vec<String>>>,
        events: Arc<SyncMutex<Option<mpsc::Sender<PrivateSourceEvent>>>>,
        rounds: watch::Receiver<u64>,
        stop: watch::Sender<bool>,
        task: JoinHandle<Result<(), PrivateServiceError>>,
    }

    impl SyntheticSource {
        async fn send(&self, event: PrivateSourceEvent) {
            until(|| {
                self.events
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .is_some()
            })
            .await;
            let sender = self
                .events
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
                .expect("the source's session took its event sender");
            sender
                .send(event)
                .await
                .expect("the source's session receives its event");
        }

        fn refused_rows(&self) -> usize {
            self.shared
                .state
                .lock()
                .picture
                .refused_orders(v1::WalletKind::Spot as i32, None)
                .len()
        }

        fn rounds(&self) -> u64 {
            *self.rounds.borrow()
        }

        fn reads(&self) -> usize {
            self.reads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
        }

        fn reads_since(&self, from: usize) -> BTreeMap<String, u64> {
            let reads = self.reads.lock().unwrap_or_else(PoisonError::into_inner);
            let mut counted = BTreeMap::new();
            for read in reads.iter().skip(from) {
                *counted.entry(read.clone()).or_insert(0) += 1;
            }
            counted
        }

        async fn stop(self) {
            self.stop
                .send(true)
                .expect("the source's stop watch is open");
            assert!(
                self.task
                    .await
                    .expect("the source's loop task joins")
                    .is_ok(),
                "the synthetic source stops"
            );
        }
    }

    /// A source over a synthetic venue and session: its rounds read only the
    /// case's venue seam, and nothing is dispatched.
    fn synthetic_source_run(refuse_row: Arc<AtomicBool>) -> (SyntheticSource, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "exi-private-prompt-{}-{}",
            std::process::id(),
            exi_venues::venue::private_runner::epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("the case's state root");
        let scopes = vec![v1::PrivateStreamScope {
            wallet: v1::WalletKind::Spot as i32,
            market_type: v1::MarketType::Spot as i32,
        }];
        let mut state = SourceState::new(
            false,
            Arc::new(
                OverflowFile::load(&root)
                    .expect("an empty directory loads empty overflow evidence"),
            ),
        );
        state.stream = Some(
            PrivateStreamCoordinator::new(
                v1::ExiVenue::Binance,
                synthetic_account(),
                v1::ProducerIdentity {
                    instance_id: "synthetic".into(),
                },
                scopes.clone(),
            )
            .expect("the source's scopes match its account"),
        );
        let (rounds, rounds_receiver) = watch::channel(0_u64);
        let shared = Arc::new(SourceShared {
            source: synthetic_source(),
            scopes,
            markets: vec![v1::MarketType::Spot as i32].into(),
            wallets: vec![v1::WalletKind::Spot],
            state: TrackedMutex::new(state),
            rounds,
            queued: tokio::sync::Notify::new(),
        });
        let store = Arc::new(FactStore::from_env(1));
        let credentials = exi_venues::VenueCredentials {
            api_key: exi_venues::SecretValue::new("synthetic-key".to_owned()),
            api_secret: exi_venues::SecretValue::new("synthetic-secret".to_owned()),
            api_passphrase: None,
        };
        let ws = url::Url::parse("ws://127.0.0.1:1").expect("a loopback url");
        let rest = url::Url::parse("http://127.0.0.1:1").expect("a loopback url");
        let venue_config = crate::VenueConfig {
            venue: v1::ExiVenue::Binance,
            http: exi_venues::VenueHttpSettings {
                spot_receive_window_ms: 5_000,
                futures_receive_window_ms: 5_000,
                timeout_ms: 5_000,
                pool_max_idle_per_host: 1,
                pool_idle_timeout_ms: 1_000,
                connect_timeout_ms: 1_000,
                tcp_keepalive_ms: 1_000,
            },
            settings: exi_venues::venue_registry::venue(v1::ExiVenue::Binance)
                .expect("the venue is declared")
                .settings(&std::collections::BTreeMap::new(), Some(&credentials))
                .expect("the declared venue takes its settings"),
            credentials: Some(credentials),
            account: Some(exi_venues::VenueAccount {
                account_uid: "synthetic".into(),
                venue_account_id: None,
            }),
            endpoints_override: Some(crate::VenueEndpoints {
                spot_rest: rest.clone(),
                futures_rest: rest,
                spot_public_ws: ws.clone(),
                futures_public_ws: ws.clone(),
                spot_business_ws: ws.clone(),
                futures_business_ws: ws.clone(),
                spot_private_ws: ws.clone(),
                futures_private_ws: ws,
            }),
        };
        let catalog = Arc::new(
            crate::CatalogRegistry::new(&crate::ExiConfig {
                venues: vec![venue_config.clone()],
            })
            .expect("the venue's catalog scope is valid"),
        );
        let declaration = exi_venues::venue_registry::venue(v1::ExiVenue::Binance)
            .expect("the venue is declared")
            .declaration();
        let reads = Arc::new(SyncMutex::new(Vec::new()));
        let backend = Arc::new(NativeVenueExecution::with_venue(
            Box::new(SyntheticVenue {
                refuse_row,
                reads: Arc::clone(&reads),
            }),
            declaration,
            Arc::clone(&store),
            catalog,
        ));
        let (sender, _) = broadcast::channel(PRIVATE_BROADCAST_CAPACITY);
        let publisher = Publisher {
            account: synthetic_account(),
            store,
            sender,
            pending: Arc::new(SyncMutex::new(AccountPending::default())),
            transport_facts: Arc::new(exi_venues::TransportFacts::default()),
        };
        let (commands, command_receiver) = mpsc::channel(PRIVATE_COMMAND_CAPACITY);
        let events = Arc::new(SyncMutex::new(None));
        let connector = Arc::new(SyntheticConnector {
            events: Arc::clone(&events),
        });
        let (stop, shutdown) = watch::channel(false);
        let authority = RestAuthority::new_with_authenticated_accounts(
            &[venue_config],
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            &[synthetic_account()],
            exi_venues::SafetyReservations::default(),
            crate::WallClock::System,
        )
        .expect("the synthetic venue's authority is valid");
        let task = tokio::spawn(run_source(SourceTask {
            shared: Arc::clone(&shared),
            commands: command_receiver,
            round: RoundSource {
                shared: Arc::clone(&shared),
                backend: Arc::clone(&backend),
                account: synthetic_account(),
                client_id: "synthetic".into(),
                commands,
            },
            publisher: publisher.clone(),
            venue: v1::ExiVenue::Binance,
            producer: v1::ProducerIdentity {
                instance_id: "synthetic".into(),
            },
            connector,
            transport_recovery: PrivateTransportRecovery {
                authority,
                origins: Vec::new(),
            },
            shutdown,
            failures: 0,
        }));
        (
            SyntheticSource {
                shared,
                reads,
                events,
                rounds: rounds_receiver,
                stop,
                task,
            },
            root,
        )
    }

    fn read_delta(
        before: &BTreeMap<String, u64>,
        after: &BTreeMap<String, u64>,
        read: &str,
    ) -> u64 {
        after
            .get(read)
            .copied()
            .unwrap_or(0)
            .saturating_sub(before.get(read).copied().unwrap_or(0))
    }

    /// An order-only round's reads: exactly one open-orders read, and none of
    /// an account, position or fills read.
    fn order_only_reads_sound(
        before: &BTreeMap<String, u64>,
        after: &BTreeMap<String, u64>,
    ) -> bool {
        read_delta(before, after, "execution_operation_list_open_orders") == 1
            && [
                "execution_operation_account_snapshot",
                "execution_operation_positions",
                "execution_operation_fills",
            ]
            .iter()
            .all(|read| read_delta(before, after, read) == 0)
    }

    async fn until(mut condition: impl FnMut() -> bool) {
        for _ in 0..20_000 {
            if condition() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("the source did not reach the state its case waits for");
    }

    // Rule: a stream event that ends an order starts no round, so a refused
    // order row it leaves behind does not move the round counter and stays
    // reported; the scheduled round comes within sixty seconds, reads only the
    // wallets' open orders and clears the row without moving the counter
    // (implementation/streams.md). Control: the event's own terminal status is
    // not a round.
    #[tokio::test(start_paused = true)]
    async fn a_stream_terminal_status_starts_no_round_and_the_prompt_round_clears_the_row() {
        let refused = Arc::new(AtomicBool::new(true));
        let (source, root) = synthetic_source_run(Arc::clone(&refused));
        until(|| {
            let state = source.shared.state.lock();
            state.picture.holds_refused_orders() && !state.picture.accounts.is_empty()
        })
        .await;
        source
            .send(PrivateSourceEvent::Ready {
                source: synthetic_source(),
                generation: 1,
            })
            .await;
        // The session's ready event restarts the round; its completion is the
        // baseline the stream event must not move.
        until(|| source.rounds() >= 2).await;
        let rounds_before = source.rounds();
        // This case's store answers nothing, so every written fact joins its
        // queue. Keeping this event's fact already queued stops the queue's
        // notify from scheduling an ordinary round of its own, so the prompt
        // floor is the only thing that brings the next round forward.
        source.shared.state.lock().pending.push_back(PendingFact {
            scope: synthetic_scope(),
            payload: Payload::Order(Box::new(synthetic_terminal_order())),
            identity: FactIdentity {
                instrument_id: Some(synthetic_instrument().instrument_id),
                kind: FactKind::Order,
                keyed: true,
            },
            problem: dependency_problem("the store did not answer"),
        });
        source
            .send(PrivateSourceEvent::Frame {
                source: synthetic_source(),
                generation: 1,
                payload: b"terminal-order".to_vec(),
                authoritative_fill: None,
                received_at_ms: exi_venues::venue::private_runner::epoch_ms(),
            })
            .await;
        until(|| {
            source
                .shared
                .state
                .lock()
                .picture
                .holds_order(&synthetic_terminal_order())
        })
        .await;
        assert_eq!(
            source.rounds(),
            rounds_before,
            "an accepted terminal status starts no round"
        );
        assert_eq!(
            source.refused_rows(),
            1,
            "the stream event leaves the refused row reported"
        );

        let before = source.reads();
        refused.store(false, Ordering::SeqCst);
        tokio::time::advance(Duration::from_secs(60)).await;
        until(|| source.refused_rows() == 0).await;
        assert_eq!(
            source.rounds(),
            rounds_before,
            "the prompt round's settlement moves no round counter"
        );
        let after = source.reads_since(before);
        assert!(
            order_only_reads_sound(&BTreeMap::new(), &after),
            "the prompt round reads only open orders: {after:?}"
        );
        source.stop().await;
        let _ = std::fs::remove_dir_all(root);
    }

    // Rule: while a refused order row persists, the source holds a sixty-second
    // cadence of one open-orders read per interval, and reads no balances,
    // positions or fills (implementation/streams.md). Control: when the row
    // clears, the ordinary schedule takes over.
    #[tokio::test(start_paused = true)]
    async fn a_persisting_refused_row_holds_a_sixty_second_order_only_cadence() {
        let refused = Arc::new(AtomicBool::new(true));
        let (source, root) = synthetic_source_run(Arc::clone(&refused));
        until(|| {
            let state = source.shared.state.lock();
            state.picture.holds_refused_orders() && !state.picture.accounts.is_empty()
        })
        .await;
        for _ in 0..2 {
            let (ready_at, read) = scheduled_round_at(
                tokio::time::Instant::now() + Duration::from_secs(3_600),
                tokio::time::Instant::now(),
                true,
            );
            assert_eq!(read, RoundRead::OpenOrders);
            assert_eq!(
                ready_at,
                tokio::time::Instant::now() + Duration::from_secs(60),
                "a refused row caps the wait at sixty seconds"
            );
            let before = source.reads();
            tokio::time::advance(Duration::from_secs(60)).await;
            until(|| {
                source
                    .reads_since(before)
                    .contains_key("execution_operation_list_open_orders")
            })
            .await;
            let interval = source.reads_since(before);
            assert!(
                order_only_reads_sound(&BTreeMap::new(), &interval),
                "each interval reads one open-orders page and no account row: {interval:?}"
            );
            assert_eq!(source.refused_rows(), 1, "the venue still refuses the row");
        }
        let sooner = tokio::time::Instant::now() + Duration::from_secs(10);
        assert_eq!(
            scheduled_round_at(sooner, tokio::time::Instant::now(), true),
            (sooner, RoundRead::Projection),
            "a round the backoff scheduled sooner still runs sooner and reads the projection"
        );
        refused.store(false, Ordering::SeqCst);
        let before = source.reads();
        tokio::time::advance(Duration::from_secs(60)).await;
        until(|| source.refused_rows() == 0).await;
        let interval = source.reads_since(before);
        assert!(
            order_only_reads_sound(&BTreeMap::new(), &interval),
            "the round that refuses nothing reads only open orders: {interval:?}"
        );
        let (ready_at, read) = scheduled_round_at(
            tokio::time::Instant::now() + Duration::from_secs(3_600),
            tokio::time::Instant::now(),
            false,
        );
        assert_eq!(read, RoundRead::Projection);
        assert_eq!(
            ready_at,
            tokio::time::Instant::now() + Duration::from_secs(3_600),
            "the floor stops applying once the row is clear"
        );
        source.stop().await;
        let _ = std::fs::remove_dir_all(root);
    }

    // Rule: the cadence case's guard names the failure it is there for. Control:
    // exactly one open-orders read in the interval passes.
    #[test]
    fn a_prompt_round_that_reads_balances_or_fills_trips_its_guard() {
        let before = BTreeMap::new();
        let sound = BTreeMap::from([("execution_operation_list_open_orders".to_owned(), 1)]);
        assert!(order_only_reads_sound(&before, &sound));
        for read in [
            "execution_operation_account_snapshot",
            "execution_operation_positions",
            "execution_operation_fills",
        ] {
            let mut reads = sound.clone();
            reads.insert(read.to_owned(), 1);
            assert!(
                !order_only_reads_sound(&before, &reads),
                "a prompt round that also reads {read} fails the guard"
            );
        }
        let mut twice = sound.clone();
        twice.insert("execution_operation_list_open_orders".to_owned(), 2);
        assert!(
            !order_only_reads_sound(&before, &twice),
            "more than one open-orders read in an interval fails the guard"
        );
    }
}
