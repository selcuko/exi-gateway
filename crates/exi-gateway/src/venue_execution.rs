use crate::catalog::CatalogRegistry;
use crate::client::CallScope;
use crate::clock::{epoch_ms_now, producer_timestamp_now};
use crate::execution::{
    dependency_problem, problem, retryable_failure, terminal_failure, ExecutionCall,
    VenueExecutionOutcome,
};
use crate::execution_constraints::{failure_problem, ExecutionConstraintRegistry};
use crate::fact_store::{CorrectionInstrument, FactStore};
use crate::venue::{format_venue_decimal, is_decimal_grid_aligned};
use crate::{RestAuthority, VenueConfig};
use exi_contract::v1;
use exi_venues::venue::declaration::VenueDeclaration;
pub(crate) use exi_venues::venue::dispatch::VenueExecutionWithHistory;
use exi_venues::venue::dispatch::{
    client_order_id_refusal, dispatch_failure_reply, open_orders_reply_batch,
    positions_reply_batch, validation_failure,
};
use exi_venues::venue::execution_seam::{
    ExecutionBuildError, KeyStatement, ResyncInstruments, VenueExecution,
};
use exi_venues::venue::language::{DispatchFailure, MutationDispatch};
use futures_util::stream::{self, StreamExt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;
use thiserror::Error;

// 7329 to 7331 are the durable fact store's own identities (fact_store.rs).
// 7332 is the repair read's clock refusal; 7333 is a refused batch row
// (exi-venues venue/dispatch.rs).
// The private repair read fans one open-order read out per wallet; this bounds
// the fan-out for every venue. A venue bounds its own fill enrichment.
const MAX_PROJECTION_ORDER_READ_CONCURRENCY: usize = 4;

// 7320 and 7321 named the retired private worker readiness failures and are
// never reused; 7322 is PRE_DISPATCH_REFUSED_ERROR_ID (execution.rs).
const GRID_MISALIGNED_ERROR_ID: u32 = 7_323;
const GRID_UNCAPTURED_ERROR_ID: u32 = 7_324;
const GRID_UNEVALUABLE_ERROR_ID: u32 = 7_325;
/// Which of an order leg's two grid checks a refusal is about.
#[derive(Clone, Copy)]
enum GridLeg {
    Price,
    Size,
}

impl GridLeg {
    fn value_name(self) -> &'static str {
        match self {
            Self::Price => "price",
            Self::Size => "size",
        }
    }

    fn step_name(self) -> &'static str {
        match self {
            Self::Price => "price_tick",
            Self::Size => "quantity_step",
        }
    }
}

/// What one private source's correction round read from the venue. A refused
/// position row travels in its wallet's snapshot.
pub(crate) struct AccountProjectionRead {
    pub snapshots: Vec<v1::AccountSnapshot>,
    pub open_orders: Vec<v1::OrderRecord>,
    pub refused_orders: Vec<RefusedOrderRow>,
    /// Per wallet, the position rows this round refused. Each wallet's
    /// snapshot carries them too; a view without positions leaves them out.
    pub refused_positions: BTreeMap<i32, Vec<v1::RowRefusal>>,
    pub absences: Vec<v1::OrderAbsent>,
    pub fills: FillsCorrection,
    /// Per wallet, moved assets whose spot pairs this round could not name.
    pub unresolved_assets: BTreeMap<i32, BTreeSet<String>>,
    /// Why some of the round's evidence could not be read.
    pub evidence_problem: Option<v1::Problem>,
}

/// A venue row an open-order read refused, with the wallet and the instrument
/// that read named. A `RowRefusal` names its own instrument when its decoder
/// read one before refusing, and no namespace either way.
#[derive(Clone)]
pub(crate) struct RefusedOrderRow {
    pub wallet: i32,
    pub instrument_id: Option<String>,
    pub refusal: v1::RowRefusal,
}

impl RefusedOrderRow {
    /// The instrument whose reads of the row's wallet the refusal belongs to:
    /// the one the venue row states, else the one the read that refused it
    /// named. `None` leaves the row charged to every read of the wallet.
    pub(crate) fn charged_instrument_id(&self) -> Option<&str> {
        self.refusal
            .instrument
            .as_ref()
            .map(|instrument| instrument.instrument_id.as_str())
            .or(self.instrument_id.as_deref())
    }
}

/// One fills correction. Each instrument is read on its own: one
/// instrument's failed read neither stops the others nor is charged to them.
pub(crate) struct FillsCorrection {
    /// The instruments this correction selected, whether or not each
    /// read completes.
    pub declared: Vec<CorrectionInstrument>,
    pub windows: Vec<v1::FillsWindowBatch>,
    /// Why no instrument was read, such as an unreadable catalog.
    pub problem: Option<v1::Problem>,
    /// Instruments whose read stopped, each with its own problem.
    pub failed: Vec<(CorrectionInstrument, v1::Problem)>,
    /// Instruments whose window would start before the venue's fills
    /// history, each with the typed refusal that names the boundary.
    pub retention: Vec<(CorrectionInstrument, v1::Problem)>,
}

impl FillsCorrection {
    fn stopped(problem: v1::Problem) -> Self {
        Self {
            declared: Vec::new(),
            windows: Vec::new(),
            problem: Some(problem),
            failed: Vec::new(),
            retention: Vec::new(),
        }
    }
}

/// Start a correction round after a private source goes an hour without one.
pub(crate) const CORRECTION_FALLBACK_MS: i64 = 3_600_000;

/// The longest a private source waits to correct a refused open-order row. The
/// row is replaced only by a correction whose open-order read refuses nothing,
/// and the stream event that ends the order starts no round, so while one rests
/// the source reads the wallets' open orders again within this bound.
pub(crate) const PROMPT_CORRECTION_MS: i64 = 60_000;

/// The instruments a correction round reads fills for, and the moved assets
/// whose spot pairs it could not name yet.
pub(crate) struct RoundEvidence {
    pub(crate) selected: Vec<CorrectionInstrument>,
    /// Per instrument, the venue time of the oldest fact no queue held; its read
    /// starts no later.
    pub(crate) earliest: Vec<(CorrectionInstrument, v1::Timestamp)>,
    pub(crate) unresolved_assets: BTreeMap<i32, BTreeSet<String>>,
    pub(crate) problem: Option<v1::Problem>,
}

/// Reads a correction round's evidence from its own snapshots and the orders
/// open at its start or now.
pub(crate) type FillsEvidence<'a> = dyn Fn(&[v1::AccountSnapshot], &[&v1::OrderRecord]) -> Result<RoundEvidence, v1::Problem>
    + Sync
    + 'a;

#[derive(Debug, Error)]
pub enum VenueExecutionError {
    #[error(transparent)]
    Build(#[from] ExecutionBuildError),
}

/// One configured account's venue execution behind the seam, with the two
/// core registries every venue's calls read and write.
pub(crate) struct NativeVenueExecution {
    venue: Box<dyn VenueExecution>,
    pub(crate) inputs: Arc<exi_venues::venue_inputs::VenueInputs>,
    /// The venue's own declaration: the facts the shared layer enforces on
    /// every call before the venue sees it.
    declaration: &'static VenueDeclaration,
    execution_constraints: Arc<ExecutionConstraintRegistry>,
    // One capture at a time per instrument (market type, venue symbol); a
    // caller that waited through a capture uses it.
    capture_locks: std::sync::Mutex<CaptureLocks>,
    fact_store: Arc<FactStore>,
    catalog: Arc<CatalogRegistry>,
}

type CaptureLocks = std::collections::BTreeMap<(i32, String), Arc<tokio::sync::Mutex<()>>>;

impl NativeVenueExecution {
    pub(crate) fn new(
        config: &VenueConfig,
        authority: RestAuthority,
        execution_constraints: Arc<ExecutionConstraintRegistry>,
        fact_store: Arc<FactStore>,
        catalog: Arc<CatalogRegistry>,
    ) -> Result<Self, VenueExecutionError> {
        let http = config
            .http
            .client()
            .map_err(|_| ExecutionBuildError::ClientConstruction)?;
        let adapter = exi_venues::venue_registry::venue(config.venue)
            .ok_or(ExecutionBuildError::ClientConstruction)?;
        let declaration = adapter.declaration();
        let inputs = Arc::clone(authority.venue_inputs());
        let venue = adapter.execution(config, http, authority, fact_store.namespaces().clone())?;
        Ok(Self {
            venue,
            inputs,
            declaration,
            execution_constraints,
            capture_locks: std::sync::Mutex::default(),
            fact_store,
            catalog,
        })
    }

    /// A backend over a unit case's own venue seam: its reads reach the case,
    /// not a venue.
    #[cfg(test)]
    pub(crate) fn with_venue(
        venue: Box<dyn VenueExecution>,
        declaration: &'static VenueDeclaration,
        fact_store: Arc<FactStore>,
        catalog: Arc<CatalogRegistry>,
    ) -> Self {
        Self {
            venue,
            inputs: Arc::default(),
            declaration,
            execution_constraints: Arc::new(ExecutionConstraintRegistry::default()),
            capture_locks: std::sync::Mutex::default(),
            fact_store,
            catalog,
        }
    }

    /// What the venue says about the key this execution signs with.
    pub(crate) fn public_history_key(&self) -> Option<exi_venues::SecretValue> {
        self.venue.public_history_key()
    }

    pub(crate) async fn key_statement(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
    ) -> Result<KeyStatement, v1::OperationFailure> {
        self.inputs
            .rest(
                self.declaration.venue,
                v1::MarketType::Unspecified,
                "api_key_information",
                self.venue.key_statement(caller, account),
                exi_venues::venue_inputs::read_outcome,
            )
            .await
    }

    /// Read the instrument's execution rules from the venue and replace EXI's
    /// copy, or record why the read produced none. `force` reads even when the
    /// copy is current and trusted (a venue-fresh read); otherwise the venue is
    /// read only when EXI holds no copy or a grid refusal made it suspect. The
    /// only bound is the venue's own: a stated retry-after answers the read
    /// before any venue contact.
    pub(crate) async fn capture_execution_constraints(
        &self,
        caller: CallScope<'_>,
        instrument: &v1::InstrumentIdentity,
        force: bool,
    ) {
        let registry = self.execution_constraints.as_ref();
        let needed = |registry: &ExecutionConstraintRegistry| {
            force || registry.needs_capture(instrument).unwrap_or(true)
        };
        if !needed(registry) {
            return;
        }
        let Ok(seen) = registry.attempts(instrument) else {
            return;
        };
        let lock = match self.capture_locks.lock() {
            Ok(mut locks) => Arc::clone(
                locks
                    .entry((instrument.market_type, instrument.venue_symbol.clone()))
                    .or_default(),
            ),
            Err(_) => {
                tracing::error!("the execution-constraint capture locks were poisoned");
                return;
            }
        };
        let _capture = lock.lock().await;
        if registry
            .attempts(instrument)
            .is_ok_and(|attempts| attempts != seen)
            || !needed(registry)
        {
            return;
        }
        // A caller with no budget left would abandon the read mid-flight.
        if caller.deadline_elapsed() {
            return;
        }
        let recorded = match self
            .inputs
            .rest(
                self.declaration.venue,
                v1::MarketType::try_from(instrument.market_type).expect("typed constraint market"),
                "execution_constraints",
                self.venue.execution_constraints(caller, instrument),
                exi_venues::venue_inputs::read_outcome,
            )
            .await
        {
            Ok(values) => match epoch_ms_now() {
                Ok(observed_at_ms) => match registry.publish(instrument, &values, observed_at_ms) {
                    Ok(()) => Ok(()),
                    Err(error) => registry.record_failure(
                        instrument,
                        terminal_failure(problem(
                            GRID_UNEVALUABLE_ERROR_ID,
                            v1::ProblemCategory::Internal,
                            "venue instrument rules could not be expressed",
                            &error.to_string(),
                            v1::RetryDisposition::Terminal,
                        )),
                    ),
                },
                Err(error) => registry.record_failure(
                    instrument,
                    retryable_failure(dependency_problem(&error.to_string())),
                ),
            },
            Err(failure) => {
                tracing::warn!(
                    symbol = %instrument.venue_symbol,
                    failure = ?failure.failure,
                    "venue instrument-rule read failed"
                );
                registry.record_failure(instrument, failure)
            }
        };
        if let Err(error) = recorded {
            tracing::warn!(
                symbol = %instrument.venue_symbol,
                error = %error,
                "execution-constraint registry did not record the venue read"
            );
        }
    }

    /// The grid pre-check: an order leg (a `PlaceOrder`, or a
    /// `CancelReplaceOrder`'s replacement) is sent only when its price and base
    /// quantity lie on the venue's published tick and step. EXI captures the
    /// grid on this demand when it holds no copy or its copy is suspect. With
    /// no copy after that, the leg is refused with the capture's failure; a leg
    /// off the grid is refused and marks the copy suspect, so the next leg
    /// captures again.
    pub(crate) async fn check_grid(
        &self,
        caller: CallScope<'_>,
        call: &ExecutionCall,
    ) -> Result<(), Box<v1::OperationFailure>> {
        for leg in call.order_preflight_calls() {
            Box::pin(self.check_grid(caller, &leg)).await?;
        }
        let Some((_, instrument)) = call.grid_leg_scope() else {
            return Ok(());
        };
        let (price, size) = match call {
            ExecutionCall::PlaceOrder(request) => (request.price.as_ref(), request.size.as_ref()),
            ExecutionCall::CancelReplaceOrder(request) => (
                request.replacement_price.as_ref(),
                request.replacement_size.as_ref(),
            ),
            _ => (None, None),
        };
        let edit_size = if let ExecutionCall::EditOrder(request) = call {
            Some(v1::OrderSize {
                size: request
                    .quantity
                    .clone()
                    .map(v1::order_size::Size::BaseQuantity),
            })
        } else {
            None
        };
        let (price, size) = if let ExecutionCall::EditOrder(request) = call {
            (request.price.as_ref(), edit_size.as_ref())
        } else {
            (price, size)
        };
        let caller = caller.with_execution_context(call.execution_context());
        self.capture_execution_constraints(caller, instrument, false)
            .await;
        let grid = match self.execution_constraints.grid(instrument) {
            Ok(Ok(grid)) => grid,
            Ok(Err(capture_failure)) => {
                return Err(Box::new(grid_uncaptured_failure(
                    instrument,
                    capture_failure,
                )));
            }
            Err(error) => {
                return Err(Box::new(retryable_failure(dependency_problem(&format!(
                    "the venue price/size grid for {} cannot be read: {error}",
                    instrument.venue_symbol
                )))));
            }
        };
        if let Some(price) = price {
            let mut tick = &grid.price_tick;
            for step in &grid.price_tick_steps {
                let threshold = step.minimum_price.as_ref().ok_or_else(|| {
                    Box::new(retryable_failure(dependency_problem(
                        "native price step lacks its threshold",
                    )))
                })?;
                if exi_venues::venue::compare_venue_decimals(price, threshold).map_err(|error| {
                    Box::new(retryable_failure(dependency_problem(&error.to_string())))
                })? != std::cmp::Ordering::Less
                {
                    tick = step.tick_size.as_ref().ok_or_else(|| {
                        Box::new(retryable_failure(dependency_problem(
                            "native price step lacks its tick",
                        )))
                    })?;
                }
            }
            self.refuse_unless_on_grid(instrument, GridLeg::Price, price, tick)?;
        }
        if let Some(v1::order_size::Size::BaseQuantity(quantity)) =
            size.and_then(|size| size.size.as_ref())
        {
            if let Some(step) = &grid.quantity_step {
                self.refuse_unless_on_grid(instrument, GridLeg::Size, quantity, step)?;
            }
        }
        Ok(())
    }

    pub(crate) fn carried_client_order_ids<'a>(
        &self,
        call: &'a ExecutionCall,
    ) -> impl Iterator<Item = (&'static str, &'a str)> {
        exi_venues::venue::dispatch::carried_client_order_ids(call, self.venue.as_ref())
    }

    pub(crate) fn validate(&self, call: &ExecutionCall) -> Result<(), Box<v1::OperationFailure>> {
        if let Err(problem) =
            client_order_id_refusal(&self.declaration.client_order_id, call, self.venue.as_ref())
        {
            return Err(Box::new(terminal_failure(problem)));
        }
        self.venue
            .validate(call)
            .map_err(|problem| Box::new(validation_failure(call, problem)))
    }

    /// Refuse unless `value` is an exact multiple of `step`. Either refusal
    /// marks the copy suspect: the venue's grid may have moved since it was
    /// read.
    fn refuse_unless_on_grid(
        &self,
        instrument: &v1::InstrumentIdentity,
        leg: GridLeg,
        value: &v1::ExactDecimal,
        step: &v1::ExactDecimal,
    ) -> Result<(), Box<v1::OperationFailure>> {
        let problem = match is_decimal_grid_aligned(value, step) {
            Ok(true) => return Ok(()),
            Ok(false) => grid_misaligned_problem(&format!(
                "{} {} is not a multiple of {} {} for {}",
                leg.value_name(),
                format_venue_decimal(value).unwrap_or_default(),
                leg.step_name(),
                format_venue_decimal(step).unwrap_or_default(),
                instrument.venue_symbol,
            )),
            Err(error) => grid_unevaluable_problem(&format!(
                "{} against {} for {} could not be evaluated: {error}",
                leg.value_name(),
                leg.step_name(),
                instrument.venue_symbol,
            )),
        };
        if let Err(error) = self.execution_constraints.mark_suspect(instrument) {
            tracing::warn!(
                error = %error,
                "the grid pre-check could not mark the copy suspect"
            );
        }
        Err(Box::new(terminal_failure(problem)))
    }

    pub(crate) async fn execute(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        call: &ExecutionCall,
    ) -> VenueExecutionOutcome {
        let execution = self.execute_with_history(caller, account, call).await;
        if let Some(history) = execution.fill_history.as_ref() {
            tracing::debug!(
                source_identity = history.source_identity,
                page_count = history.page_count,
                exhaustion = ?history.exhaustion,
                "authenticated fill history classified"
            );
        }
        if let VenueExecutionOutcome::RetryableNotApplied { kind, .. } = &execution.outcome {
            // Structured service logging: a request that produced no venue fact
            // leaves no durable record, so the transport phase it never passed is
            // reported here.
            tracing::debug!(kind = ?kind, "venue dispatch produced no venue effect");
        }
        execution.outcome
    }

    pub(crate) async fn execute_with_history(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        call: &ExecutionCall,
    ) -> VenueExecutionWithHistory {
        // Every call reaches its venue here, mutations and reads alike, and a
        // read carries a client order id too: an order read's selector and a
        // fill page's filter. The mutation pre-flight refuses those before
        // dispatch; this catches the reads that do not pass it.
        if let Err(problem) =
            client_order_id_refusal(&self.declaration.client_order_id, call, self.venue.as_ref())
        {
            return VenueExecutionWithHistory {
                outcome: VenueExecutionOutcome::Definitive(Box::new(dispatch_failure_reply(
                    call,
                    terminal_failure(problem),
                ))),
                fill_history: None,
            };
        }
        let caller = caller.with_execution_context(call.execution_context());
        let mutation = call.mutation().is_some().then(|| {
            if call.is_risk_reducing_mutation() {
                MutationDispatch::RiskReducing
            } else {
                MutationDispatch::RiskIncreasing
            }
        });
        let mut fill_history = None;
        let result = self
            .inputs
            .rest(
                self.declaration.venue,
                v1::MarketType::try_from(
                    call.market_type()
                        .unwrap_or(v1::MarketType::Unspecified as i32),
                )
                .expect("typed execution market"),
                exi_venues::venue_inputs::enum_label(
                    call.operation().as_str_name(),
                    "EXECUTION_OPERATION_",
                ),
                async {
                    exi_venues::venue_inputs::execution(
                        call,
                        self.venue.execute(
                            caller,
                            account,
                            call,
                            mutation,
                            &mut fill_history,
                            self.fact_store.as_ref(),
                        ),
                    )
                    .await
                    .map(|mut reply| {
                        crate::execution::refuse_invalid_rows(&mut reply);
                        reply
                    })
                },
                exi_venues::venue_inputs::read_outcome,
            )
            .await;
        let result = result.map(|mut reply| {
            crate::execution::keep_requested_assets(call, &mut reply);
            let account_read = matches!(
                &reply,
                crate::execution::ExecutionReply::GetAccountSnapshot(_)
                    | crate::execution::ExecutionReply::GetBalances(_)
                    | crate::execution::ExecutionReply::GetPositions(_)
            );
            if !account_read {
                return reply;
            }
            // A clock failure keeps the venue's reply with the time it carries.
            let Ok(observed_at) = producer_timestamp_now() else {
                return reply;
            };
            match &mut reply {
                crate::execution::ExecutionReply::GetAccountSnapshot(result) => {
                    if let Some(v1::get_account_snapshot_result::Outcome::Snapshot(snapshot)) =
                        &mut result.outcome
                    {
                        snapshot.observed_at = Some(observed_at);
                    }
                }
                crate::execution::ExecutionReply::GetBalances(result) => {
                    if let Some(v1::get_balances_result::Outcome::Batch(batch)) =
                        &mut result.outcome
                    {
                        batch.observed_at = Some(observed_at);
                    }
                }
                crate::execution::ExecutionReply::GetPositions(result) => {
                    if let Some(v1::get_positions_result::Outcome::Batch(batch)) =
                        &mut result.outcome
                    {
                        batch.observed_at = Some(observed_at);
                    }
                }
                _ => {}
            }
            reply
        });
        let outcome = match result {
            Ok(reply) => {
                VenueExecutionOutcome::Definitive(Box::new(absent_from_not_found(call, reply)))
            }
            Err(DispatchFailure::Operation(failure)) => {
                VenueExecutionOutcome::Definitive(Box::new(absent_from_not_found(
                    call,
                    dispatch_failure_reply(call, *failure),
                )))
            }
            Err(DispatchFailure::RetryableNotApplied { failure, kind }) => {
                VenueExecutionOutcome::RetryableNotApplied { failure, kind }
            }
            // The venue did not answer and no reply arrived. The caller's
            // recorded fact stands; the contract has no indeterminate outcome
            // to carry it.
            Err(DispatchFailure::Ambiguous(problem)) => VenueExecutionOutcome::Unavailable {
                problem: Box::new(problem),
            },
        };
        VenueExecutionWithHistory {
            outcome,
            fill_history,
        }
    }

    /// The wallets one private source covers: its own wallet and the wallets
    /// the venue keeps that source's balances, orders and positions under.
    pub(crate) fn source_wallets(&self, wallet: v1::WalletKind) -> Vec<v1::WalletKind> {
        let projection = self.venue.projection_wallets(&[wallet]);
        let mut wallets = vec![wallet];
        for candidate in projection
            .balances
            .into_iter()
            .chain(projection.orders)
            .chain(projection.positions)
        {
            if !wallets.contains(&candidate) {
                wallets.push(candidate);
            }
        }
        wallets
    }

    /// The venue's spot instruments whose base and quote assets are both in
    /// `assets`.
    pub(crate) fn spot_pairs(
        &self,
        venue: i32,
        assets: &BTreeSet<String>,
    ) -> Result<Vec<v1::InstrumentIdentity>, v1::Problem> {
        self.catalog.spot_pairs(venue, assets).map_err(|error| {
            dependency_problem(&format!(
                "fills correction cannot name the spot pairs of changed balances: {error}"
            ))
        })
    }

    /// One private source's correction read: current open orders, balances and
    /// positions of its wallet, and the fills of the instruments `evidence`
    /// names from them.
    pub(crate) async fn account_projection(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        source_wallet: v1::WalletKind,
        evidence: &FillsEvidence<'_>,
        known_orders: &[v1::OrderRecord],
    ) -> Result<AccountProjectionRead, v1::Problem> {
        let selected_wallets = &[source_wallet];
        let started = Instant::now();
        // `caller` declares whose round this is: EXI's scheduled round runs on
        // the origin's recovery lane, and a round a consumer's venue-fresh read
        // asked for runs as consumer work, which is always sent.
        let context = v1::ReadContext {
            namespace: None,
            whole_account: true,
            venue_fresh: Some(true),
            context: None,
        };
        let projection = self.venue.projection_wallets(selected_wallets);
        let (wallets, order_wallets, position_wallets) =
            (projection.balances, projection.orders, projection.positions);
        let balance_reads = wallets.iter().map(|&wallet| {
            let scope = account_scope(account, wallet);
            let context = context.clone();
            async move {
                self.execute(
                    caller,
                    account,
                    &ExecutionCall::GetAccountSnapshot(v1::GetAccountSnapshotRequest {
                        context: Some(context),
                        account_scope: Some(scope),
                    }),
                )
                .await
            }
        });
        let open_order_reads =
            self.projection_open_orders(caller, account, &context, &order_wallets, None);
        let position_reads = position_wallets.iter().map(|&wallet| {
            let scope = account_scope(account, wallet);
            let context = context.clone();
            async move {
                let reply = self
                    .execute(
                        caller,
                        account,
                        &ExecutionCall::GetPositions(v1::GetPositionsRequest {
                            context: Some(context),
                            account_scope: Some(scope.clone()),
                            instrument: None,
                        }),
                    )
                    .await;
                (scope, reply)
            }
        });
        // Rate authority applies no backpressure; keep the per-instrument fan-out
        // bounded or a token-bucket burst wedges the repair read.
        let (balance_replies, open_order_replies, position_replies) = tokio::join!(
            futures_util::future::join_all(balance_reads),
            open_order_reads,
            futures_util::future::join_all(position_reads),
        );
        let mut snapshots = Vec::new();
        for reply in balance_replies {
            match reply {
                VenueExecutionOutcome::Definitive(reply) => match *reply {
                    crate::execution::ExecutionReply::GetAccountSnapshot(result) => match result
                        .outcome
                    {
                        Some(v1::get_account_snapshot_result::Outcome::Snapshot(snapshot)) => {
                            snapshots.push(*snapshot)
                        }
                        Some(v1::get_account_snapshot_result::Outcome::Failure(failure)) => {
                            return Err(exi_venues::venue::dispatch::private_failure_problem(
                                *failure,
                            ));
                        }
                        None => return Err(dependency_problem("account snapshot has no outcome")),
                    },
                    _ => return Err(dependency_problem("account snapshot reply is mismatched")),
                },
                VenueExecutionOutcome::Unavailable { problem } => return Err(*problem),
                _ => return Err(dependency_problem("account snapshot query was deferred")),
            }
        }
        let (mut open_orders, refused_orders) = open_order_replies?;
        let mut refused_positions = BTreeMap::<i32, Vec<v1::RowRefusal>>::new();
        for (scope, reply) in position_replies {
            let batch = positions_reply_batch(reply)?;
            let snapshot = snapshots
                .iter_mut()
                .find(|snapshot| snapshot.account_scope.as_ref() == Some(&scope))
                .ok_or_else(|| {
                    dependency_problem(
                        "venue projection maps positions to a wallet without an account snapshot",
                    )
                })?;
            snapshot.positions = batch.positions;
            refused_positions
                .entry(scope.wallet)
                .or_default()
                .extend(batch.refused_rows.iter().cloned());
            snapshot.refused_rows.extend(batch.refused_rows);
        }
        let absences = self
            .projection_absences(caller, account, &context, known_orders, &mut open_orders)
            .await?;
        let orders = known_orders.iter().chain(&open_orders).collect::<Vec<_>>();
        // Fill reads resolve venue IDs through the record. Write only this
        // round's venue answers, not the older known orders. Keep publication
        // and pending-fact handling in apply_correction, including on failure.
        let record_orders = async {
            for record in &open_orders {
                if caller.deadline_elapsed() {
                    return Err(dependency_problem(
                        "correction order persistence exceeded the caller deadline",
                    ));
                }
                if record
                    .order
                    .as_ref()
                    .and_then(|reference| reference.account_scope.as_ref())
                    .and_then(|scope| scope.account.as_ref())
                    != Some(account)
                {
                    return Err(dependency_problem(
                        "corrected order lacks this account's scope",
                    ));
                }
                let observed_at = producer_timestamp_now()
                    .map_err(|error| dependency_problem(&error.to_string()))?;
                self.fact_store
                    .upsert_venue_order(record, record.observed_at.as_ref().unwrap_or(&observed_at))
                    .await
                    .map_err(|error| error.problem())?;
            }
            Ok(())
        };
        let order_record_problem = match caller.deadline() {
            Some(deadline) => tokio::time::timeout_at(deadline, record_orders)
                .await
                .unwrap_or_else(|_| {
                    Err(dependency_problem(
                        "correction order persistence exceeded the caller deadline",
                    ))
                }),
            None => record_orders.await,
        }
        .err();
        let (fills, unresolved_assets, evidence_problem) = match evidence(&snapshots, &orders) {
            Ok(found) => (
                match &order_record_problem {
                    // The snapshot consumes this evidence, so keep every
                    // selected instrument pending when persistence stops fills.
                    Some(problem) => FillsCorrection {
                        declared: found.selected.clone(),
                        windows: Vec::new(),
                        problem: None,
                        retention: Vec::new(),
                        failed: found
                            .selected
                            .iter()
                            .map(|selection| (selection.clone(), problem.clone()))
                            .collect(),
                    },
                    None => {
                        self.correct_fills(
                            caller,
                            account,
                            &context,
                            FillsSelection::Evidence {
                                selected: &found.selected,
                                earliest: &found.earliest,
                            },
                            |_| std::future::ready(Ok(())),
                        )
                        .await
                    }
                },
                found.unresolved_assets,
                order_record_problem.or(found.problem),
            ),
            Err(problem) => (
                FillsCorrection::stopped(order_record_problem.unwrap_or(problem)),
                BTreeMap::new(),
                None,
            ),
        };
        tracing::info!(
            wallet = ?source_wallet,
            wallet_count = snapshots.len(),
            orders = open_orders.len(),
            absences = absences.len(),
            fill_instruments = fills.declared.len(),
            fill_windows = fills.windows.len(),
            failed_fill_instruments = fills.failed.len(),
            total_ms = started.elapsed().as_millis() as u64,
            "account correction read completed"
        );
        Ok(AccountProjectionRead {
            snapshots,
            open_orders,
            refused_orders,
            refused_positions,
            absences,
            fills,
            unresolved_assets,
            evidence_problem,
        })
    }

    /// One order-only correction read: the open orders of `wallets`, the rows
    /// those reads refused, and the known orders the venue no longer lists. It
    /// reads no balances, positions or fills, and applies no account update.
    ///
    /// `instruments` narrows each wallet's read to the named instruments; a
    /// caller that passes `None` reads every instrument the venue declares for
    /// the wallet's private open orders. A refused row names no instrument yet,
    /// so the order-only round passes `None`; the instrument narrowing wires
    /// here when a row names its instrument.
    pub(crate) async fn open_orders_projection(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        wallets: &[v1::WalletKind],
        known_orders: &[v1::OrderRecord],
        instruments: Option<&[v1::InstrumentIdentity]>,
    ) -> Result<AccountProjectionRead, v1::Problem> {
        let context = v1::ReadContext {
            namespace: None,
            whole_account: true,
            venue_fresh: Some(true),
            context: None,
        };
        let (mut open_orders, refused_orders) = self
            .projection_open_orders(caller, account, &context, wallets, instruments)
            .await?;
        let absences = self
            .projection_absences(caller, account, &context, known_orders, &mut open_orders)
            .await?;
        Ok(AccountProjectionRead {
            snapshots: Vec::new(),
            open_orders,
            refused_orders,
            refused_positions: BTreeMap::new(),
            absences,
            fills: FillsCorrection {
                declared: Vec::new(),
                windows: Vec::new(),
                problem: None,
                failed: Vec::new(),
                retention: Vec::new(),
            },
            unresolved_assets: BTreeMap::new(),
            evidence_problem: None,
        })
    }

    /// Each wallet's open-order reads, with the row each read refused. Only the
    /// named wallets are read; `instruments` narrows each read where a caller
    /// knows them.
    async fn projection_open_orders(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        context: &v1::ReadContext,
        wallets: &[v1::WalletKind],
        instruments: Option<&[v1::InstrumentIdentity]>,
    ) -> Result<(Vec<v1::OrderRecord>, Vec<RefusedOrderRow>), v1::Problem> {
        let mut reads = Vec::new();
        for &wallet in wallets {
            let scope = account_scope(account, wallet);
            let selections: Vec<Option<v1::InstrumentIdentity>> = match instruments {
                Some(instruments) => instruments.iter().cloned().map(Some).collect(),
                None => self.private_open_order_instruments(wallet)?,
            };
            for instrument in selections {
                let context = context.clone();
                let scope = scope.clone();
                reads.push(async move {
                    let instrument_id = instrument
                        .as_ref()
                        .map(|instrument| instrument.instrument_id.clone());
                    let reply = self
                        .execute(
                            caller,
                            account,
                            &ExecutionCall::GetOpenOrders(v1::GetOpenOrdersRequest {
                                context: Some(context),
                                account_scope: Some(scope),
                                instrument,
                            }),
                        )
                        .await;
                    (wallet, instrument_id, reply)
                });
            }
        }
        // Rate authority applies no backpressure; keep the per-instrument
        // fan-out bounded or a token-bucket burst wedges the repair read.
        let replies = stream::iter(reads)
            .buffer_unordered(MAX_PROJECTION_ORDER_READ_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        let mut open_orders = Vec::new();
        let mut refused_orders = Vec::new();
        for (wallet, instrument_id, reply) in replies {
            let batch = open_orders_reply_batch(reply)?;
            open_orders.extend(batch.orders);
            refused_orders.extend(
                batch
                    .refused_rows
                    .into_iter()
                    .map(|refusal| RefusedOrderRow {
                        wallet: wallet as i32,
                        instrument_id: instrument_id.clone(),
                        refusal,
                    }),
            );
        }
        Ok((open_orders, refused_orders))
    }

    /// The known orders the venue no longer lists: each absent answer is
    /// recorded, and an order the venue still states joins the read's orders.
    async fn projection_absences(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        context: &v1::ReadContext,
        known_orders: &[v1::OrderRecord],
        open_orders: &mut Vec<v1::OrderRecord>,
    ) -> Result<Vec<v1::OrderAbsent>, v1::Problem> {
        let mut absences = Vec::new();
        for known in known_orders {
            let reference = known
                .order
                .as_ref()
                .ok_or_else(|| dependency_problem("known order lacks identity"))?;
            if open_orders.iter().any(|current| {
                current
                    .order
                    .as_ref()
                    .is_some_and(|current| same_order_identity(current, reference))
            }) {
                continue;
            }
            let selector = v1::OrderSelector {
                account_scope: reference.account_scope.clone(),
                instrument: reference.instrument.clone(),
                order_id: reference
                    .exchange_order_id
                    .clone()
                    .map(v1::order_selector::OrderId::ExchangeOrderId)
                    .or_else(|| {
                        reference
                            .client_order_id
                            .clone()
                            .map(v1::order_selector::OrderId::ClientOrderId)
                    }),
            };
            let answer = self
                .execute(
                    caller,
                    account,
                    &ExecutionCall::GetOrder(v1::GetOrderRequest {
                        context: Some(context.clone()),
                        order: Some(selector),
                    }),
                )
                .await;
            // An omitted order stays unchanged, and correction stays in a gap,
            // until this exact venue identity read answers it.
            match answer {
                VenueExecutionOutcome::Definitive(reply) => match *reply {
                    crate::execution::ExecutionReply::GetOrder(result) => match result.outcome {
                        Some(v1::get_order_result::Outcome::Order(record)) => {
                            open_orders.push(*record)
                        }
                        Some(v1::get_order_result::Outcome::Absent(absent)) => {
                            absences.push(*absent)
                        }
                        Some(v1::get_order_result::Outcome::Failure(failure)) => {
                            return Err(exi_venues::venue::dispatch::private_failure_problem(
                                *failure,
                            ));
                        }
                        None => {
                            return Err(dependency_problem(
                                "omitted order identity has no venue outcome",
                            ));
                        }
                    },
                    _ => {
                        return Err(dependency_problem(
                            "omitted order identity reply is mismatched",
                        ));
                    }
                },
                VenueExecutionOutcome::Unavailable { problem } => return Err(*problem),
                _ => {
                    return Err(dependency_problem(
                        "omitted order identity query was deferred",
                    ));
                }
            }
        }
        Ok(absences)
    }

    pub(crate) async fn correct_named_fills<F, Fut>(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetFillsWindowRequest,
        mut observe: F,
    ) -> (
        bool,
        Option<v1::Problem>,
        Option<v1::Problem>,
        Vec<v1::RowRefusal>,
        bool,
    )
    where
        F: FnMut(v1::FillsWindowBatch) -> Fut,
        Fut: std::future::Future<Output = Result<(), v1::Problem>>,
    {
        let Some(context) = request.context.as_ref() else {
            return (
                false,
                Some(dependency_problem("fill window has no read context")),
                None,
                Vec::new(),
                false,
            );
        };
        let mut observed = false;
        let mut refused_rows = Vec::new();
        let mut native_entries_only = false;
        let fills = self
            .correct_fills(
                caller,
                account,
                context,
                FillsSelection::Named(request),
                |window| {
                    observed = true;
                    refused_rows.extend(window.refused_rows.iter().cloned());
                    native_entries_only |= window.native_entries_only;
                    observe(window)
                },
            )
            .await;
        let problem = fills
            .problem
            .or_else(|| fills.failed.into_iter().next().map(|(_, problem)| problem));
        let read_problem = fills
            .retention
            .into_iter()
            .next()
            .map(|(_, problem)| problem);
        (
            observed,
            problem,
            read_problem,
            refused_rows,
            native_entries_only,
        )
    }

    async fn correct_fills<F, Fut>(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        context: &v1::ReadContext,
        selection: FillsSelection<'_>,
        mut observe: F,
    ) -> FillsCorrection
    where
        F: FnMut(v1::FillsWindowBatch) -> Fut,
        Fut: std::future::Future<Output = Result<(), v1::Problem>>,
    {
        // A named window is the consumer's own read; the round's evidence
        // selects EXI's automatic correction.
        let selected = match selection {
            FillsSelection::Named(request) => {
                let Some((scope, instrument)) = request
                    .account_scope
                    .as_ref()
                    .zip(request.instrument.as_ref())
                else {
                    return FillsCorrection::stopped(dependency_problem(
                        "named fill window lacks scope",
                    ));
                };
                vec![CorrectionInstrument {
                    scope: scope.clone(),
                    instrument: instrument.clone(),
                }]
            }
            FillsSelection::Evidence { selected, .. } => selected.to_vec(),
        };
        let named = match selection {
            FillsSelection::Named(request) => Some(request),
            FillsSelection::Evidence { .. } => None,
        };
        let earliest: &[(CorrectionInstrument, v1::Timestamp)] = match selection {
            FillsSelection::Evidence { earliest, .. } => earliest,
            FillsSelection::Named(_) => &[],
        };
        let selected_end = match named {
            Some(request) => request
                .end_time_exclusive
                .as_ref()
                .ok_or_else(|| "named fill window lacks its end".to_owned())
                .and_then(timestamp_ceil_ms),
            None => producer_timestamp_now()
                .map_err(|error| error.to_string())
                .and_then(|time| exi_venues::venue::dispatch::timestamp_ms(&time)),
        };
        let end_ms = match selected_end {
            Ok(value) => value,
            Err(error) => return FillsCorrection::stopped(dependency_problem(&error)),
        };
        // An instrument with no coverage and no recorded fill starts one
        // fallback period back.
        let initial = transaction_time(end_ms.saturating_sub(CORRECTION_FALLBACK_MS));
        let mut correction = FillsCorrection {
            declared: selected.clone(),
            windows: Vec::new(),
            problem: None,
            failed: Vec::new(),
            retention: Vec::new(),
        };
        for selection in &selected {
            let read = self
                .correct_instrument_fills(
                    InstrumentFillsRead {
                        caller,
                        account,
                        context,
                        named,
                        selection,
                        initial: &initial,
                        not_after: earliest
                            .iter()
                            .find(|(candidate, _)| candidate == selection)
                            .map(|(_, time)| time),
                        end_ms,
                    },
                    &mut observe,
                    &mut correction.windows,
                    &mut correction.retention,
                )
                .await;
            if let Err(problem) = read {
                // EXI's own rate estimate postponed the read; the venue was not
                // called, and the next round reads the instrument again.
                if problem.error_id == exi_venues::venue::language::EXI_POSTPONED_ERROR_ID {
                    tracing::info!(
                        instrument = %selection.instrument.venue_symbol,
                        market_type = selection.instrument.market_type,
                        wallet = selection.scope.wallet,
                        "fills correction of one instrument postponed by EXI's rate estimate"
                    );
                } else {
                    tracing::warn!(
                        instrument = %selection.instrument.venue_symbol,
                        market_type = selection.instrument.market_type,
                        wallet = selection.scope.wallet,
                        error_id = problem.error_id,
                        detail = %problem.detail,
                        "fills correction of one instrument stopped; the others continue"
                    );
                }
                correction.failed.push((selection.clone(), problem));
            }
        }
        correction
    }

    /// Read one instrument's fills over its window in day-sized pages. A page
    /// that cannot prove completeness is split until it can.
    async fn correct_instrument_fills<F, Fut>(
        &self,
        read: InstrumentFillsRead<'_>,
        observe: &mut F,
        windows: &mut Vec<v1::FillsWindowBatch>,
        retention: &mut Vec<(CorrectionInstrument, v1::Problem)>,
    ) -> Result<(), v1::Problem>
    where
        F: FnMut(v1::FillsWindowBatch) -> Fut,
        Fut: std::future::Future<Output = Result<(), v1::Problem>>,
    {
        let InstrumentFillsRead {
            caller,
            account,
            context,
            named,
            selection,
            initial,
            not_after,
            end_ms,
        } = read;
        let start = match named {
            Some(request) => request
                .start_time
                .clone()
                .ok_or_else(|| dependency_problem("named fill window lacks its start"))?,
            None => {
                let start = self
                    .fact_store
                    .correction_start(selection, initial)
                    .await
                    .map_err(|error| error.problem())?;
                // A fact no queue held is read from no later than the time its
                // source gives, even when a newer fill or coverage was recorded
                // since: that coverage may have been read before the fact
                // arrived.
                let earlier = not_after.filter(|bound| {
                    matches!(
                        (
                            exi_venues::venue::dispatch::timestamp_ms(bound),
                            exi_venues::venue::dispatch::timestamp_ms(&start),
                        ),
                        (Ok(bound), Ok(start)) if bound < start
                    )
                });
                earlier.cloned().unwrap_or(start)
            }
        };
        let mut start_ms = exi_venues::venue::dispatch::timestamp_ms(&start)
            .map_err(|error| dependency_problem(&error))?;
        // A page is read again at the previous boundary. Execution identity,
        // not timestamp arithmetic, removes repeated venue facts.
        if named.is_none() {
            start_ms = start_ms.saturating_sub(1_000).max(0);
        }
        // The venue's documented fills history starts at a boundary. A
        // window that would start before it reads from the boundary instead,
        // because the venue never served the difference, and the instrument's
        // read reports the refusal, which no retry moves. A named window
        // keeps the consumer's requested start and carries the refusal
        // beside its answer.
        let retention_boundary = self
            .declaration
            .market(v1::MarketType::try_from(selection.instrument.market_type).unwrap_or_default())
            .and_then(|market| market.fills_history_retention)
            .and_then(|declared| declared.boundary_ms(end_ms));
        if let Some(boundary) = retention_boundary.filter(|boundary| start_ms < *boundary) {
            if named.is_none() {
                start_ms = boundary;
            }
            retention.push((
                selection.clone(),
                exi_venues::venue::language::fills_history_refusal_problem(
                    selection.instrument.clone(),
                    v1::Timestamp {
                        epoch_value: boundary,
                        unit: v1::TimeUnit::Milliseconds as i32,
                        kind: v1::TimestampKind::Producer as i32,
                    },
                    "the venue's fills history starts at the reported boundary; the read covers the retained range",
                ),
            ));
        }
        let mut intervals = Vec::new();
        while start_ms < end_ms {
            let next_ms = start_ms.saturating_add(86_400_000).min(end_ms);
            intervals.push((start_ms, next_ms));
            start_ms = next_ms;
        }
        intervals.reverse();
        let mut attempts = 0_u32;
        while let Some((chunk_start_ms, chunk_end_ms)) = intervals.pop() {
            if (named.is_none() && attempts >= 256) || caller.deadline_elapsed() {
                return Err(dependency_problem(
                    "fills correction stopped before its complete window; coverage did not advance over the remaining range",
                ));
            }
            attempts = attempts.saturating_add(1);
            let request = v1::GetFillsRequest {
                context: Some(context.clone()),
                account_scope: Some(selection.scope.clone()),
                instrument: Some(selection.instrument.clone()),
                client_order_id: None,
                exchange_order_id: None,
                start_time: Some(transaction_time(chunk_start_ms)),
                end_time_exclusive: Some(transaction_time(chunk_end_ms)),
                limit: 1_000,
            };
            let read = self
                .execute_with_history(caller, account, &ExecutionCall::GetFills(request))
                .await;
            let complete = read.fill_history.as_ref().is_some_and(|history| {
                matches!(
                    history.exhaustion,
                    exi_venues::venue::dispatch::AuthenticatedHistoryExhaustion::Exhausted
                )
            });
            let (mut fills, native_entries, native_entries_only, refused_rows) = match read.outcome
            {
                VenueExecutionOutcome::Definitive(reply) => match *reply {
                    crate::execution::ExecutionReply::GetFills(result) => match result.outcome {
                        Some(v1::get_fills_result::Outcome::Batch(batch)) => (
                            batch.fills,
                            batch.native_entries,
                            batch.native_entries_only,
                            batch.refused_rows,
                        ),
                        Some(v1::get_fills_result::Outcome::Failure(failure)) => {
                            return Err(exi_venues::venue::dispatch::private_failure_problem(
                                *failure,
                            ));
                        }
                        _ => {
                            return Err(dependency_problem(
                                "venue fills correction returned no complete batch",
                            ));
                        }
                    },
                    _ => {
                        return Err(dependency_problem(
                            "venue fills correction returned another reply type",
                        ));
                    }
                },
                VenueExecutionOutcome::Unavailable { problem } => return Err(*problem),
                _ => {
                    return Err(dependency_problem(
                        "venue fills correction query was deferred",
                    ));
                }
            };
            if fills.iter().any(|fill| {
                fill.transact_time
                    .as_ref()
                    .is_none_or(|time| exi_venues::venue::dispatch::timestamp_ms(time).is_err())
            }) {
                return Err(dependency_problem(
                    "venue fills correction contains an invalid transaction time",
                ));
            }
            fills.retain(|fill| {
                fill.transact_time
                    .as_ref()
                    .and_then(|time| exi_venues::venue::dispatch::timestamp_ms(time).ok())
                    .is_some_and(|time| time >= chunk_start_ms && time < chunk_end_ms)
            });
            let mut batch = v1::FillsWindowBatch {
                account_scope: Some(selection.scope.clone()),
                instrument: Some(selection.instrument.clone()),
                start_time: Some(transaction_time(chunk_start_ms)),
                end_time_exclusive: Some(transaction_time(chunk_end_ms)),
                fills,
                native_entries,
                native_entries_only,
                freshness: None,
                refused_rows,
            };
            // Deliver each observed page before another venue read can block
            // or the caller cancels. Coverage still requires complete reads.
            if let Err(problem) = observe(batch.clone()).await {
                // The venue's page is kept; it proves no coverage.
                batch.freshness = Some(Box::new(v1::AccountFreshness {
                    gap: true,
                    ..Default::default()
                }));
                if named.is_none() {
                    windows.push(batch);
                }
                return Err(problem);
            }
            // The page's unique native facts were recorded before trimming the
            // bounded answer. Neither another source clock nor receipt is used.
            batch.native_entries.retain(|entry| {
                entry
                    .trade_time
                    .as_ref()
                    .and_then(|time| exi_venues::venue::dispatch::timestamp_ms(time).ok())
                    .is_some_and(|time| time >= chunk_start_ms && time < chunk_end_ms)
            });
            if native_entries_only {
                if !complete {
                    batch.freshness = Some(Box::new(v1::AccountFreshness {
                        gap: true,
                        native_entries_only: true,
                        ..Default::default()
                    }));
                    if named.is_none() {
                        windows.push(batch);
                    }
                    return Err(dependency_problem(
                        "native entry acquisition did not establish bounded source-window exhaustion",
                    ));
                }
                batch.freshness = Some(Box::new(v1::AccountFreshness {
                    gap: false,
                    native_entries_only: true,
                    ..Default::default()
                }));
            }
            if !complete {
                // Keep every returned fact even when the page cannot prove
                // coverage. Smaller reads may redeliver it under the full
                // execution key; only those complete reads advance coverage.
                batch.freshness = Some(Box::new(v1::AccountFreshness {
                    gap: true,
                    ..Default::default()
                }));
                if named.is_none() {
                    windows.push(batch);
                }
                if chunk_end_ms - chunk_start_ms <= 1 {
                    return Err(dependency_problem(
                        "venue fills page remains incomplete at one millisecond; correction coverage did not advance",
                    ));
                }
                let midpoint_ms = chunk_start_ms + (chunk_end_ms - chunk_start_ms) / 2;
                intervals.push((midpoint_ms, chunk_end_ms));
                intervals.push((chunk_start_ms, midpoint_ms));
                continue;
            }
            if named.is_none() {
                windows.push(batch);
            }
        }
        Ok(())
    }

    fn private_open_order_instruments(
        &self,
        wallet: v1::WalletKind,
    ) -> Result<Vec<Option<v1::InstrumentIdentity>>, v1::Problem> {
        Ok(match self.venue.resync_instruments(wallet)? {
            ResyncInstruments::Unfiltered => vec![None],
            ResyncInstruments::Instruments(instruments) => {
                instruments.into_iter().map(Some).collect()
            }
        })
    }
}

/// Which instruments a fills correction reads.
#[derive(Clone, Copy)]
enum FillsSelection<'a> {
    /// One named window of one instrument.
    Named(&'a v1::GetFillsWindowRequest),
    /// The instruments a correction round's evidence names, and for some of
    /// them the venue time their read starts no later than.
    Evidence {
        selected: &'a [CorrectionInstrument],
        earliest: &'a [(CorrectionInstrument, v1::Timestamp)],
    },
}

/// One instrument's fills read within a correction.
struct InstrumentFillsRead<'a> {
    caller: CallScope<'a>,
    account: &'a v1::AccountIdentity,
    context: &'a v1::ReadContext,
    named: Option<&'a v1::GetFillsWindowRequest>,
    selection: &'a CorrectionInstrument,
    initial: &'a v1::Timestamp,
    /// A venue time the read starts no later than.
    not_after: Option<&'a v1::Timestamp>,
    end_ms: i64,
}

fn transaction_time(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceTransaction as i32,
    }
}

fn account_scope(
    account: &v1::AccountIdentity,
    wallet: v1::WalletKind,
) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: wallet as i32,
    }
}

/// A venue's "no such order" on an identity read is the `Absent` fact, at the
/// time EXI observed it.
fn absent_from_not_found(
    call: &ExecutionCall,
    reply: crate::execution::ExecutionReply,
) -> crate::execution::ExecutionReply {
    let ExecutionCall::GetOrder(request) = call else {
        return reply;
    };
    let mut result = match reply {
        crate::execution::ExecutionReply::GetOrder(result) => result,
        other => return other,
    };
    let not_found = matches!(
        &result.outcome,
        Some(v1::get_order_result::Outcome::Failure(failure))
            if matches!(failure.failure, Some(v1::operation_failure::Failure::NotFound(_)))
    );
    if not_found {
        if let (Some(order), Ok(observed_at)) = (request.order.clone(), producer_timestamp_now()) {
            result.outcome = Some(v1::get_order_result::Outcome::Absent(Box::new(
                v1::OrderAbsent {
                    order: Some(order),
                    observed_at: Some(observed_at),
                    acceptance_observed: None,
                    execution_observed: None,
                },
            )));
        }
    }
    crate::execution::ExecutionReply::GetOrder(result)
}

/// The refusal of an order leg whose grid EXI holds no copy of: the capture's
/// own failure, with the venue's retry-after when it stated one.
fn grid_uncaptured_failure(
    instrument: &v1::InstrumentIdentity,
    capture_failure: Option<v1::OperationFailure>,
) -> v1::OperationFailure {
    let (cause, retry_after) = match capture_failure {
        Some(failure) => {
            let retry_after = match &failure.failure {
                Some(v1::operation_failure::Failure::Throttled(value)) => value.retry_after.clone(),
                Some(v1::operation_failure::Failure::Retryable(value)) => value.retry_after.clone(),
                _ => None,
            };
            let problem = failure_problem(failure);
            (
                format!("{}: {}", problem.title, problem.detail),
                retry_after,
            )
        }
        None => ("no venue read was made".to_owned(), None),
    };
    let mut failure = retryable_failure(grid_uncaptured_problem(&format!(
        "no venue price_tick/quantity_step for {}: {cause}",
        instrument.venue_symbol
    )));
    if let Some(v1::operation_failure::Failure::Retryable(value)) = failure.failure.as_mut() {
        value.retry_after = retry_after;
    }
    failure
}

fn grid_misaligned_problem(detail: &str) -> v1::Problem {
    problem(
        GRID_MISALIGNED_ERROR_ID,
        v1::ProblemCategory::InvalidArgument,
        "order violates venue price/size grid",
        detail,
        v1::RetryDisposition::Terminal,
    )
}

fn grid_uncaptured_problem(detail: &str) -> v1::Problem {
    problem(
        GRID_UNCAPTURED_ERROR_ID,
        v1::ProblemCategory::Dependency,
        "venue price/size grid is not captured for this instrument",
        detail,
        v1::RetryDisposition::Retryable,
    )
}

fn grid_unevaluable_problem(detail: &str) -> v1::Problem {
    problem(
        GRID_UNEVALUABLE_ERROR_ID,
        v1::ProblemCategory::Contract,
        "venue price/size grid check could not be evaluated",
        detail,
        v1::RetryDisposition::Terminal,
    )
}

fn same_order_identity(left: &v1::OrderReference, right: &v1::OrderReference) -> bool {
    left.account_scope == right.account_scope
        && left.instrument == right.instrument
        && (left
            .exchange_order_id
            .as_ref()
            .is_some_and(|id| right.exchange_order_id.as_ref() == Some(id))
            || left
                .client_order_id
                .as_ref()
                .is_some_and(|id| right.client_order_id.as_ref() == Some(id)))
}

fn timestamp_ceil_ms(timestamp: &v1::Timestamp) -> Result<i64, String> {
    let factor = match v1::TimeUnit::try_from(timestamp.unit).unwrap_or_default() {
        v1::TimeUnit::Nanoseconds => 1_i128,
        v1::TimeUnit::Microseconds => 1_000,
        v1::TimeUnit::Milliseconds => 1_000_000,
        v1::TimeUnit::Seconds => 1_000_000_000,
        v1::TimeUnit::Unspecified => return Err("timestamp unit is unspecified".to_owned()),
    };
    let nanos = i128::from(timestamp.epoch_value)
        .checked_mul(factor)
        .ok_or_else(|| "timestamp exceeds nanoseconds".to_owned())?;
    let millis = nanos.div_euclid(1_000_000) + i128::from(nanos.rem_euclid(1_000_000) != 0);
    i64::try_from(millis).map_err(|_| "timestamp exceeds milliseconds".to_owned())
}
