use crate::catalog::CatalogRegistry;
use crate::clock::producer_timestamp_now;
use crate::execution_constraints::ExecutionConstraintRegistry;
use crate::fact_store::{timestamp_instant, CorrectionInstrument, FactStore, FactStoreError};
use crate::namespaces::NamespaceRegistry;
use crate::private_service::{
    FactKind, FactRecordProblem, OverflowFile, PrivateAccountService, PrivateServiceError,
};
use crate::{
    ExiClient, ExiConfig, RestAuthority, SupervisedWorker, VenueConfig, WorkerFailure, WorkerFuture,
};
use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};
use exi_venues::venue::dispatch::{
    dispatch_failure_reply as failure_reply_for, unexpressible_order_result,
    IDEMPOTENT_NOOP_ERROR_ID,
};
use exi_venues::venue::execution_seam::KeyStatement;
use exi_venues::venue::language::CallScope;
pub(crate) use exi_venues::venue::language::{
    dependency_problem, invalid_problem, not_found_failure, problem, retryable_failure,
    terminal_failure, unsupported_failure, ExecutionCall, ExecutionReply, VenueExecutionOutcome,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use thiserror::Error;
use tokio::sync::watch;

#[derive(Debug, Error)]
pub enum ExecutionRuntimeError {
    #[error("EXI execution account is not configured")]
    MissingAccount,
    #[error("the addressed account UID is not configured on this EXI")]
    AccountNotDeclared,
    #[error("EXI does not serve this scope: {0}")]
    ScopeNotDeclared(&'static str),
    #[error("EXI execution account has no configured credential")]
    MissingCredentials,
    #[error("EXI execution venue declares no execution market")]
    MissingExecutionMarket,
    #[error("EXI execution context is invalid: {0}")]
    ContextInvalid(&'static str),
    #[error("EXI execution data integrity violation: {0}")]
    DataIntegrityViolation(&'static str),
    #[error("EXI execution contract violation: {0}")]
    ContractViolation(&'static str),
    #[error("EXI execution account operation set is invalid")]
    InvalidOperation,
    #[error("EXI execution internal error")]
    Internal,
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Clock(#[from] crate::ExiClockError),
    #[error(transparent)]
    Venue(#[from] crate::venue_execution::VenueExecutionError),
    #[error("EXI private-stream capability is unavailable")]
    Private,
    /// EXI has not loaded the registered namespaces and stored keys from its
    /// store yet.
    #[error("{}", .0.detail)]
    Waiting(v1::Problem),
    /// The private overflow evidence file does not parse whole. EXI does not
    /// start rather than read it as empty and lose the evidence.
    #[error("EXI cannot read its private overflow evidence {path}: {detail}")]
    OverflowEvidence { path: String, detail: String },
}

impl From<PrivateServiceError> for ExecutionRuntimeError {
    fn from(_error: PrivateServiceError) -> Self {
        Self::Private
    }
}

/// Why EXI does not serve the account a request names.
#[derive(Debug, Clone)]
enum AccountRefusal {
    NotConfigured,
    NotDeclared,
    /// An empty UID while the venue serves more than one account.
    UnnamedAccount,
    /// The store is configured and EXI has not loaded the registered
    /// namespaces and stored keys from it yet; the store's problem.
    Waiting(v1::Problem),
}

impl AccountRefusal {
    fn detail(&self) -> &str {
        match self {
            Self::NotConfigured => "account is not configured on this EXI instance",
            Self::NotDeclared => "the addressed account UID is not configured on this EXI",
            Self::UnnamedAccount => {
                "the venue serves several accounts on this EXI; the request must name one"
            }
            Self::Waiting(problem) => &problem.detail,
        }
    }

    /// A scope EXI does not serve is not declared; a wait for the store is
    /// retryable.
    fn failure(self, operation: v1::ExecutionOperation) -> v1::OperationFailure {
        match self {
            Self::Waiting(problem) => retryable_failure(problem),
            refusal => unsupported_failure(operation, refusal.detail()),
        }
    }
}

impl From<AccountRefusal> for ExecutionRuntimeError {
    fn from(refusal: AccountRefusal) -> Self {
        match refusal {
            AccountRefusal::NotConfigured => Self::MissingAccount,
            AccountRefusal::NotDeclared | AccountRefusal::UnnamedAccount => {
                Self::AccountNotDeclared
            }
            AccountRefusal::Waiting(problem) => Self::Waiting(problem),
        }
    }
}

pub(crate) struct AccountRuntime {
    account: v1::AccountIdentity,
    markets: BTreeSet<i32>,
    operations_by_market: BTreeMap<i32, BTreeSet<i32>>,
    backend: Arc<crate::venue_execution::NativeVenueExecution>,
    fact_store: Arc<FactStore>,
    private: PrivateAccountService,
}

impl AccountRuntime {
    pub(crate) fn account(&self) -> &v1::AccountIdentity {
        &self.account
    }

    /// What the venue says about the key this runtime signs with.
    pub(crate) async fn key_statement(
        &self,
        client_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<KeyStatement, v1::OperationFailure> {
        self.backend
            .key_statement(CallScope::new(client_id, Some(deadline)), &self.account)
            .await
    }
}

fn operation_enabled(runtime: &AccountRuntime, market_type: Option<i32>, operation: i32) -> bool {
    match market_type {
        Some(market_type) => runtime
            .operations_by_market
            .get(&market_type)
            .is_some_and(|operations| operations.contains(&operation)),
        None => runtime
            .operations_by_market
            .values()
            .any(|operations| operations.contains(&operation)),
    }
}

type AccountRuntimeSlot = watch::Sender<Option<Arc<AccountRuntime>>>;

pub struct ExecutionRuntime {
    /// Each served account follows only its own credential generation.
    accounts: RwLock<BTreeMap<(i32, String), AccountRuntimeSlot>>,
    account_changes: watch::Sender<()>,
    venues: BTreeSet<i32>,
    execution_constraints: Arc<ExecutionConstraintRegistry>,
    builder: Option<AccountBuilder>,
    registry: Option<NamespaceRegistry>,
}

/// What a replacement account runtime is built from.
struct AccountBuilder {
    rest_authority: RestAuthority,
    fact_store: Arc<FactStore>,
    catalog: Arc<CatalogRegistry>,
    overflow_file: Arc<OverflowFile>,
}

/// One venue's private sources, following whichever key the venue holds.
pub struct SupervisedVenueAccount {
    execution: Arc<ExecutionRuntime>,
    venue: v1::ExiVenue,
    producer: v1::ProducerIdentity,
    policy: crate::SupervisorPolicy,
}

struct SupervisedAccountSlot {
    execution: Arc<ExecutionRuntime>,
    slot: watch::Sender<Option<Arc<AccountRuntime>>>,
    producer: v1::ProducerIdentity,
}

impl ExecutionRuntime {
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            accounts: RwLock::new(BTreeMap::new()),
            account_changes: watch::channel(()).0,
            venues: BTreeSet::new(),
            execution_constraints: Arc::new(ExecutionConstraintRegistry::default()),
            builder: None,
            registry: None,
        }
    }

    /// A slot for every venue that serves an account, each empty until the
    /// venue's key is installed. The private sources' overflow evidence is
    /// kept under `state_root`; a file there that does not parse whole is
    /// refused.
    pub fn from_config(
        config: &ExiConfig,
        rest_authority: RestAuthority,
        fact_store: Arc<FactStore>,
        catalog: Arc<CatalogRegistry>,
        state_root: &std::path::Path,
    ) -> Result<Self, ExecutionRuntimeError> {
        let overflow_file = Arc::new(OverflowFile::load(state_root)?);
        let venues = config
            .venues
            .iter()
            .filter(|venue| {
                crate::venue::adapter_support(venue.venue)
                    .execution_markets()
                    .next()
                    .is_some()
            })
            .map(|venue| venue.venue as i32)
            .collect();
        Ok(Self {
            accounts: RwLock::new(BTreeMap::new()),
            account_changes: watch::channel(()).0,
            venues,
            execution_constraints: Arc::new(ExecutionConstraintRegistry::default()),
            registry: Some(NamespaceRegistry::new(Arc::clone(&fact_store))),
            builder: Some(AccountBuilder {
                rest_authority,
                fact_store,
                catalog,
                overflow_file,
            }),
        })
    }

    pub(crate) fn registry(&self) -> Result<&NamespaceRegistry, FactStoreError> {
        self.registry.as_ref().ok_or(FactStoreError::NotConfigured)
    }

    /// The store problem account calls answer with until EXI has loaded the
    /// registered namespaces and stored keys; `None` without a store.
    pub(crate) fn waiting(&self) -> Option<v1::Problem> {
        self.registry.as_ref().and_then(NamespaceRegistry::waiting)
    }

    pub(crate) async fn register_namespace(
        &self,
        request: &v1::RegisterNamespaceRequest,
    ) -> v1::RegisterNamespaceResult {
        use v1::register_namespace_result::Outcome;
        let outcome = match self.registry() {
            Ok(registry) => registry.register(request).await,
            Err(error) => Err(Box::new(error.refusal())),
        };
        v1::RegisterNamespaceResult {
            outcome: Some(match outcome {
                Ok(registration) => Outcome::Registration(registration),
                Err(failure) => Outcome::Failure(*failure),
            }),
        }
    }

    pub(crate) async fn remove_namespace_prefix(
        &self,
        request: &v1::RemoveNamespacePrefixRequest,
    ) -> v1::RemoveNamespacePrefixResult {
        use v1::remove_namespace_prefix_result::Outcome;
        let outcome = match self.registry() {
            Ok(registry) => {
                registry
                    .remove(request, |venue, prefix| {
                        self.open_order_under(venue, prefix)
                    })
                    .await
            }
            Err(error) => Err(Box::new(error.refusal())),
        };
        v1::RemoveNamespacePrefixResult {
            outcome: Some(match outcome {
                Ok(registration) => Outcome::Registration(registration),
                Err(failure) => Outcome::Failure(*failure),
            }),
        }
    }

    /// Refuse a removal while an account EXI serves at `venue` holds an open
    /// order whose client order ID starts with `prefix`, or has no picture to
    /// tell.
    fn open_order_under(
        &self,
        venue: v1::ExiVenue,
        prefix: &str,
    ) -> Result<(), Box<v1::OperationFailure>> {
        let runtimes: Vec<Arc<AccountRuntime>> = self
            .accounts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|((candidate, _), _)| *candidate == venue as i32)
            .filter_map(|(_, slot)| slot.borrow().clone())
            .collect();
        for runtime in runtimes {
            let account = &runtime.account.account_uid;
            let venue = exi_contract::venue_label(venue);
            match runtime.private.open_order_under(prefix) {
                Ok(None) => {}
                Ok(Some(order)) => {
                    return Err(Box::new(terminal_failure(invalid_problem(&format!(
                        "EXI holds open order {} ({:?}) of account {account} at {venue} under prefix {prefix:?}; a prefix is removed once no open order lies under it",
                        order.exchange_order_id.as_deref().unwrap_or("without an exchange id"),
                        order.client_order_id.as_deref().unwrap_or_default(),
                    )))));
                }
                Err(()) => {
                    return Err(Box::new(retryable_failure(dependency_problem(&format!(
                        "the picture of account {account} at {venue} has not completed its first correction, so EXI cannot tell whether an open order lies under prefix {prefix:?}"
                    )))));
                }
            }
        }
        Ok(())
    }

    /// Build the account runtime a venue configuration describes, without
    /// installing it.
    pub(crate) fn build_account(
        &self,
        venue: &VenueConfig,
    ) -> Result<Arc<AccountRuntime>, ExecutionRuntimeError> {
        let AccountBuilder {
            rest_authority,
            fact_store,
            catalog,
            overflow_file,
        } = self
            .builder
            .as_ref()
            .ok_or(ExecutionRuntimeError::MissingAccount)?;
        if !self.venues.contains(&(venue.venue as i32)) {
            return Err(ExecutionRuntimeError::MissingAccount);
        }
        let account = venue
            .account
            .as_ref()
            .ok_or(ExecutionRuntimeError::MissingAccount)?
            .account_identity(venue.venue);
        rest_authority
            .register_authenticated_account(&account)
            .map_err(|_| ExecutionRuntimeError::Internal)?;
        Ok(Arc::new(account_runtime(
            venue,
            rest_authority,
            Arc::clone(&self.execution_constraints),
            Arc::clone(fact_store),
            Arc::clone(catalog),
            Arc::clone(overflow_file),
        )?))
    }

    /// Replace only this account's runtime. Other accounts keep their workers,
    /// credentials and readers. Retired slots stay for a later key generation.
    pub(crate) fn install(
        &self,
        venue: v1::ExiVenue,
        account_uid: &str,
        runtime: Option<Arc<AccountRuntime>>,
    ) -> Result<Option<Arc<AccountRuntime>>, ExecutionRuntimeError> {
        if !self.venues.contains(&(venue as i32)) || account_uid.is_empty() {
            return Err(ExecutionRuntimeError::AccountNotDeclared);
        }
        if runtime.as_ref().is_some_and(|runtime| {
            runtime.account.venue != venue as i32 || runtime.account.account_uid != account_uid
        }) {
            return Err(ExecutionRuntimeError::ContextInvalid(
                "account runtime differs from its slot",
            ));
        }
        let slot = self
            .accounts
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry((venue as i32, account_uid.to_owned()))
            .or_insert_with(|| watch::channel(None).0)
            .clone();
        let previous = slot.send_replace(runtime);
        self.account_changes.send_replace(());
        Ok(previous)
    }

    pub(crate) fn current_account(
        &self,
        venue: v1::ExiVenue,
        account_uid: &str,
    ) -> Option<v1::AccountIdentity> {
        self.accounts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(venue as i32, account_uid.to_owned()))
            .and_then(|slot| {
                slot.borrow()
                    .as_ref()
                    .map(|runtime| runtime.account.clone())
            })
    }

    /// Log the private overflow evidence no served account's sources take
    /// up, such as that of an account whose key is gone.
    pub(crate) fn log_unclaimed_overflow(&self) {
        let Some(builder) = &self.builder else {
            return;
        };
        let runtimes: Vec<Arc<AccountRuntime>> = self
            .accounts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter_map(|slot| slot.borrow().clone())
            .collect();
        builder.overflow_file.log_unclaimed(|selection| {
            runtimes
                .iter()
                .any(|runtime| runtime.private.claims_overflow(selection))
        });
    }

    /// Remove the private-source facts of an account EXI no longer serves
    /// with the key those sources ran on.
    fn publish_sources_stopped(&self, account: &v1::AccountIdentity) {
        let Some(AccountBuilder { rest_authority, .. }) = &self.builder else {
            return;
        };
        let observed_at = match producer_timestamp_now() {
            Ok(time) => time,
            Err(error) => {
                tracing::error!(%error, "private sources stopped without a clock reading");
                return;
            }
        };
        rest_authority.transport_facts().publish(
            v1::transport_fact_item::Item::PrivateSourcesStopped(v1::PrivateSourcesStopped {
                account: Some(account.clone()),
                observed_at: Some(observed_at),
            }),
        );
    }

    /// Venue declarations, independent of which accounts currently hold keys.
    pub(crate) fn account_venues(&self) -> impl Iterator<Item = v1::ExiVenue> + '_ {
        self.venues
            .iter()
            .filter_map(|venue| v1::ExiVenue::try_from(*venue).ok())
    }

    /// A named UID selects that account. An empty UID keeps its contract-23
    /// meaning, the venue's one account, and is refused while the venue
    /// serves several.
    fn resolve_account(
        &self,
        account: &v1::AccountIdentity,
    ) -> Result<Arc<AccountRuntime>, AccountRefusal> {
        if let Some(problem) = self.waiting() {
            return Err(AccountRefusal::Waiting(problem));
        }
        let accounts = self
            .accounts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if account.account_uid.is_empty() {
            let mut served = accounts
                .iter()
                .filter(|((venue, _), _)| *venue == account.venue)
                .filter_map(|(_, slot)| slot.borrow().clone());
            let runtime = served.next().ok_or(AccountRefusal::NotConfigured)?;
            if served.next().is_some() {
                return Err(AccountRefusal::UnnamedAccount);
            }
            return Ok(runtime);
        }
        let runtime = accounts
            .get(&(account.venue, account.account_uid.clone()))
            .ok_or(AccountRefusal::NotDeclared)?
            .borrow()
            .clone();
        runtime.ok_or(AccountRefusal::NotConfigured)
    }

    pub(crate) fn public_history_key(
        &self,
        account: &v1::AccountIdentity,
    ) -> Result<(v1::AccountIdentity, exi_venues::SecretValue), v1::Problem> {
        let runtime = self
            .resolve_account(account)
            .map_err(|refusal| match refusal {
                AccountRefusal::Waiting(problem) => problem,
                refusal => crate::venue::language::invalid_problem(refusal.detail()),
            })?;
        let key = runtime.backend.public_history_key().ok_or_else(|| {
            crate::venue::language::dependency_problem(
                "the served account has no key for public history",
            )
        })?;
        Ok((runtime.account.clone(), key))
    }

    pub(crate) async fn get_execution_constraints(
        &self,
        _client: &ExiClient,
        mut request: v1::GetExecutionConstraintsRequest,
    ) -> Result<v1::GetExecutionConstraintsResult, ExecutionRuntimeError> {
        let operation = v1::ExecutionOperation::ExecutionConstraints;
        let requested = request
            .scope
            .as_ref()
            .and_then(|scope| scope.account_scope.as_ref())
            .and_then(|account_scope| account_scope.account.as_ref())
            .ok_or(ExecutionRuntimeError::ContractViolation(
                "missing execution-constraints account",
            ))?;
        requested.validate_contract()?;
        let runtime = match self.resolve_account(requested) {
            Ok(runtime) => runtime,
            Err(refusal) => {
                return Ok(execution_constraints_failure(refusal.failure(operation)));
            }
        };
        bind_scope_account(
            request
                .scope
                .as_mut()
                .and_then(|scope| scope.account_scope.as_mut()),
            &runtime.account,
        );
        let context = request
            .context
            .as_ref()
            .ok_or(ExecutionRuntimeError::ContractViolation(
                "missing execution-constraints read context",
            ))?;
        context.validate_contract()?;
        let scope = request
            .scope
            .as_ref()
            .ok_or(ExecutionRuntimeError::ContractViolation(
                "missing execution-constraints scope",
            ))?;
        let account_scope =
            scope
                .account_scope
                .as_ref()
                .ok_or(ExecutionRuntimeError::ContractViolation(
                    "missing execution-constraints account scope",
                ))?;
        let account =
            account_scope
                .account
                .as_ref()
                .ok_or(ExecutionRuntimeError::ContractViolation(
                    "missing execution-constraints account",
                ))?;
        account.validate_contract()?;
        let instrument =
            scope
                .instrument
                .as_ref()
                .ok_or(ExecutionRuntimeError::ContractViolation(
                    "missing execution-constraints instrument",
                ))?;
        instrument.validate_contract()?;
        let call_scope = context
            .context
            .as_ref()
            .expect("validated context")
            .namespace
            .as_str();
        let op_enabled =
            operation_enabled(&runtime, Some(instrument.market_type), operation as i32);
        let market_supported = crate::venue::supports_operation(
            v1::ExiVenue::try_from(account.venue).map_err(|_| ExecutionRuntimeError::Internal)?,
            v1::MarketType::try_from(instrument.market_type)
                .map_err(|_| ExecutionRuntimeError::Internal)?,
            operation,
        );
        if !runtime.markets.contains(&instrument.market_type) || !op_enabled || !market_supported {
            let ops: Vec<i32> = runtime
                .operations_by_market
                .get(&instrument.market_type)
                .into_iter()
                .flat_map(|operations| operations.iter().copied())
                .collect();
            tracing::warn!(operation=?operation as i32, enabled=?ops, market_in_runtime=?runtime.markets.contains(&instrument.market_type), "execution-constraint rejected");
            return Ok(execution_constraints_failure(unsupported_failure(
                operation,
                "execution-constraint queries are unsupported by the venue adapter",
            )));
        }
        // EXI answers from its in-memory copy with the copy's observation time
        // and the last refresh failure beside it. A venue-fresh read reads the
        // venue first; so does a read with no copy or a suspect one.
        runtime
            .backend
            .capture_execution_constraints(
                ExiClient::new(call_scope)
                    .scope()
                    .with_execution_context(context.context.as_deref()),
                instrument,
                context.venue_fresh == Some(true),
            )
            .await;
        Ok(match self.execution_constraints.answer(scope) {
            Ok(Ok(constraints)) => v1::GetExecutionConstraintsResult {
                outcome: Some(v1::get_execution_constraints_result::Outcome::Constraints(
                    Box::new(constraints),
                )),
            },
            Ok(Err(Some(failure))) => execution_constraints_failure(failure),
            Ok(Err(None)) => execution_constraints_failure(retryable_failure(dependency_problem(
                "the caller's deadline elapsed before the venue instrument rules were read",
            ))),
            Err(error) => {
                tracing::warn!(
                    symbol = %instrument.venue_symbol,
                    error = %error,
                    "execution constraints could not be answered"
                );
                execution_constraints_failure(retryable_failure(dependency_problem(
                    &error.to_string(),
                )))
            }
        })
    }

    /// Subscribe to the private stream. There is no cursor and no recovery of
    /// withheld payloads: a consumer that reconnects asks EXI for the facts of
    /// the intents it owns.
    pub async fn subscribe_private(
        &self,
        _client: &ExiClient,
        request: v1::SubscribePrivateStreamRequest,
        fell_behind: Box<dyn FnOnce() + Send>,
    ) -> Result<tokio::sync::mpsc::Receiver<v1::PrivateStreamItem>, ExecutionRuntimeError> {
        request.validate_contract()?;
        let account = request
            .account
            .as_ref()
            .expect("validated private subscription has an account");
        let runtime = self.resolve_account(account)?;
        for scope in &request.scopes {
            if !runtime.markets.contains(&scope.market_type) {
                return Err(ExecutionRuntimeError::ScopeNotDeclared(
                    "the venue declares no execution for this private subscription market",
                ));
            }
        }
        runtime
            .private
            .subscribe(
                request.scopes,
                request.additional_event_kinds,
                request.context.and_then(|context| context.namespace),
                fell_behind,
            )
            .await
            .map_err(|error| match error {
                PrivateServiceError::InvalidScope => ExecutionRuntimeError::ContextInvalid(
                    "private subscription names a scope no private source of this account carries",
                ),
                error => error.into(),
            })
    }

    /// Execute one domain call.
    ///
    /// A mutation is admitted on the mechanical checks EXI owns. EXI never
    /// refuses one because of its own private view or worker state: whether an
    /// unavailable private view may carry a new entry is the owning consumer's
    /// trading-policy decision. A batch answer lists the rows EXI cannot
    /// express beside the rows it answers.
    pub(crate) async fn execute(
        &self,
        client: &ExiClient,
        call: ExecutionCall,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        self.route(client, call).await
    }

    async fn route(
        &self,
        client: &ExiClient,
        mut call: ExecutionCall,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        call.validate_contract()?;
        let operation = call.operation();
        let runtime = match self.resolve_account(call.account()) {
            Ok(runtime) => runtime,
            Err(refusal) => {
                return Ok(failure_reply_for(&call, refusal.failure(operation)));
            }
        };
        call.bind_account(&runtime.account);
        let account = runtime.account.clone();
        if !operation_enabled(&runtime, call.market_type(), operation as i32) {
            return Ok(failure_reply_for(
                &call,
                unsupported_failure(operation, "operation is unsupported by the venue"),
            ));
        }
        if let Some(market_type) = call.market_type() {
            let venue = v1::ExiVenue::try_from(account.venue)
                .map_err(|_| ExecutionRuntimeError::Internal)?;
            let market_type = v1::MarketType::try_from(market_type)
                .map_err(|_| ExecutionRuntimeError::Internal)?;
            if !crate::venue::supports_operation(venue, market_type, operation) {
                return Ok(failure_reply_for(
                    &call,
                    unsupported_failure(
                        operation,
                        "operation is unsupported for this venue market",
                    ),
                ));
            }
        }
        if call
            .wallets()
            .into_iter()
            .any(|wallet| !wallet_declared(&account, wallet))
        {
            return Ok(failure_reply_for(
                &call,
                unsupported_failure(operation, "the venue does not serve this wallet"),
            ));
        }
        match call {
            ExecutionCall::GetTransfer(_) | ExecutionCall::GetOrder(_) => {
                return self.answer_order(client, &runtime, &call).await;
            }
            ExecutionCall::GetOpenOrders(_)
            | ExecutionCall::GetAccountSnapshot(_)
            | ExecutionCall::GetBalances(_)
            | ExecutionCall::GetPositions(_) => {
                return self.answer_picture(&runtime, &call).await;
            }
            ExecutionCall::GetFills(_) => return self.answer_fills(client, &runtime, &call).await,
            ExecutionCall::GetFundingIncome(_)
            | ExecutionCall::GetExternalTransfers(_)
            | ExecutionCall::GetBorrowInterest(_) => {
                return self.answer_movement_history(client, &runtime, &call).await;
            }
            ExecutionCall::PlaceBatchOrders(_)
            | ExecutionCall::CancelBatchOrders(_)
            | ExecutionCall::EditBatchOrders(_)
            | ExecutionCall::PlaceConditionalOrder(_)
            | ExecutionCall::EditConditionalOrder(_)
            | ExecutionCall::CancelConditionalOrder(_)
            | ExecutionCall::PlaceOrder(_)
            | ExecutionCall::EditOrder(_)
            | ExecutionCall::SetLeverage(_)
            | ExecutionCall::SetMarginModel(_)
            | ExecutionCall::CancelOrder(_)
            | ExecutionCall::CancelAllOrders(_)
            | ExecutionCall::CancelReplaceOrder(_)
            | ExecutionCall::Transfer(_)
            | ExecutionCall::MutateLoan(_) => {}
            _ => {
                let mut reply = venue_answer(
                    &call,
                    runtime
                        .backend
                        .execute(client.scope(), &account, &call)
                        .await,
                );
                if matches!(
                    call,
                    ExecutionCall::GetOrderHistory(_)
                        | ExecutionCall::GetTransferHistory(_)
                        | ExecutionCall::GetAccountLedger(_)
                ) {
                    self.observe_reply(&runtime, &call, &mut reply).await;
                }
                return Ok(reply);
            }
        }
        // No mutation is sent whose fact cannot be recorded. A cancel that
        // produces no durable fact is still a venue mutation, and its target
        // order's fact must be recordable when the venue's answer arrives, so
        // every mutation pays this check before any venue contact.
        if let Err(error) = runtime.fact_store.ready().await {
            return Ok(failure_reply_for(&call, error.refusal()));
        }
        if let Some(failure) = namespace_refusal(&runtime, &call)? {
            return Ok(failure_reply_for(&call, failure));
        }
        if let Err(failure) = runtime.backend.validate(&call) {
            return Ok(failure_reply_for(&call, *failure));
        }
        if let Err(failure) = runtime.backend.check_grid(client.scope(), &call).await {
            return Ok(failure_reply_for(&call, *failure));
        }
        // The grid capture may have observed a record outage after initial
        // admission. Recheck immediately before the mutation is sent.
        if let Err(error) = runtime.fact_store.ready().await {
            return Ok(failure_reply_for(&call, error.refusal()));
        }
        self.execute_mutation(client, &runtime, call).await
    }

    /// Send the caller's placement once and resolve a lost reply by venue identity.
    async fn execute_placement(
        &self,
        client: &ExiClient,
        runtime: &AccountRuntime,
        call: ExecutionCall,
        request: v1::PlaceOrderRequest,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        let unique_client_id = request.instrument.as_ref().is_some_and(|instrument| {
            exi_venues::venue_registry::placement_identity_semantics(
                v1::ExiVenue::try_from(instrument.venue).unwrap_or_default(),
                v1::MarketType::try_from(instrument.market_type).unwrap_or_default(),
            ) == v1::PlacementIdentitySemantics::UniqueClientId
        });
        let outcome = runtime
            .backend
            .execute(client.scope(), &runtime.account, &call)
            .await;
        match outcome {
            VenueExecutionOutcome::Definitive(mut reply) => {
                if let ExecutionReply::PlaceOrder(result) = reply.as_mut() {
                    if request.read_back
                        && unique_client_id
                        && matches!(
                            result.outcome,
                            Some(v1::place_order_result::Outcome::Acknowledged(_))
                        )
                    {
                        let read = self
                            .read_placed_order(
                                client,
                                runtime,
                                request.mutation.as_ref(),
                                request.account_scope.clone(),
                                request.instrument.clone(),
                                request.client_order_id.clone(),
                            )
                            .await?;
                        match &read.outcome {
                            Some(v1::get_order_result::Outcome::Order(order)) => {
                                result.outcome =
                                    Some(v1::place_order_result::Outcome::Accepted(order.clone()));
                                result.record_problem = read.record_problem.clone();
                            }
                            _ => result.identity_reads.push(read),
                        }
                        return Ok(*reply);
                    }
                }
                // A venue that refuses a placement because the state it asked
                // for already holds is stating that an order under this client
                // id exists. When that order is still live, answer it, so a
                // caller that retried a placement learns what it placed instead
                // of reading a refusal as "nothing was placed". An order that
                // already finished means the venue refused the placement and the
                // id is not available for reuse, so the venue's own answer
                // stands.
                if let ExecutionReply::PlaceOrder(result) = reply.as_ref() {
                    let idempotent_failure = match result.outcome.as_ref() {
                        Some(v1::place_order_result::Outcome::Failure(failure))
                            if matches!(
                                failure.failure.as_ref(),
                                Some(v1::operation_failure::Failure::Terminal(terminal))
                                    if terminal.problem.as_ref().is_some_and(|problem| {
                                        problem.error_id == IDEMPOTENT_NOOP_ERROR_ID
                                    })
                            ) =>
                        {
                            Some((**failure).clone())
                        }
                        _ => None,
                    };
                    if let Some(transport_failure) = idempotent_failure.filter(|_| unique_client_id)
                    {
                        let read = self
                            .read_placed_order(
                                client,
                                runtime,
                                request.mutation.as_ref(),
                                request.account_scope.clone(),
                                request.instrument.clone(),
                                request.client_order_id.clone(),
                            )
                            .await?;
                        if let Some(v1::get_order_result::Outcome::Order(order)) =
                            read.outcome.as_ref()
                        {
                            if order.state == v1::OrderState::Live as i32 {
                                return Ok(ExecutionReply::PlaceOrder(v1::PlaceOrderResult {
                                    fills: Vec::new(),
                                    refused_rows: Vec::new(),
                                    outcome: Some(v1::place_order_result::Outcome::Accepted(
                                        order.clone(),
                                    )),
                                    record_problem: read.record_problem.clone(),
                                    identity_reads: vec![read],
                                }));
                            }
                        }
                        return Ok(failure_reply_for(&call, transport_failure));
                    }
                }
                self.observe_reply(runtime, &call, reply.as_mut()).await;
                Ok(*reply)
            }
            // The venue refused the placement, or EXI never sent it: there is
            // no identity to read.
            VenueExecutionOutcome::RetryableNotApplied { failure, .. } => {
                Ok(failure_reply_for(&call, *failure))
            }
            VenueExecutionOutcome::Unavailable { problem } if !unique_client_id => {
                // A nonunique label query establishes neither identity nor absence.
                // The transport fact is the answer; no placement is resent.
                Ok(failure_reply_for(&call, retryable_failure(*problem)))
            }
            VenueExecutionOutcome::Unavailable { problem } => {
                self.placement_identity_answer(
                    client,
                    runtime,
                    &request,
                    retryable_failure(*problem),
                )
                .await
            }
        }
    }

    async fn placement_identity_answer(
        &self,
        client: &ExiClient,
        runtime: &AccountRuntime,
        request: &v1::PlaceOrderRequest,
        transport_failure: v1::OperationFailure,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        let result = self
            .read_placed_order(
                client,
                runtime,
                request.mutation.as_ref(),
                request.account_scope.clone(),
                request.instrument.clone(),
                request.client_order_id.clone(),
            )
            .await?;
        let outcome = match result.outcome.as_ref() {
            Some(v1::get_order_result::Outcome::Order(order)) => {
                v1::place_order_result::Outcome::Accepted(order.clone())
            }
            Some(v1::get_order_result::Outcome::Absent(absent)) => {
                let mut failure =
                    not_found_failure("the venue holds no order under this client id");
                if let Some(v1::operation_failure::Failure::NotFound(fact)) =
                    failure.failure.as_mut()
                {
                    fact.observed_at = absent.observed_at.clone();
                }
                v1::place_order_result::Outcome::Failure(Box::new(failure))
            }
            _ => v1::place_order_result::Outcome::Failure(Box::new(transport_failure)),
        };
        Ok(ExecutionReply::PlaceOrder(v1::PlaceOrderResult {
            fills: Vec::new(),
            refused_rows: Vec::new(),
            outcome: Some(outcome),
            record_problem: result.record_problem.clone(),
            identity_reads: vec![result],
        }))
    }

    /// One venue-fresh read of an order EXI placed, by the client id it was
    /// placed under.
    async fn read_placed_order(
        &self,
        client: &ExiClient,
        runtime: &AccountRuntime,
        mutation: Option<&v1::MutationIdentity>,
        account_scope: Option<v1::ExecutionAccountScope>,
        instrument: Option<v1::InstrumentIdentity>,
        client_order_id: String,
    ) -> Result<v1::GetOrderResult, ExecutionRuntimeError> {
        let mutation = mutation.ok_or(ExecutionRuntimeError::Internal)?;
        let read = ExecutionCall::GetOrder(v1::GetOrderRequest {
            context: Some(v1::ReadContext {
                context: mutation.context.clone(),
                namespace: mutation.namespace.clone(),
                whole_account: false,
                venue_fresh: Some(true),
            }),
            order: Some(v1::OrderSelector {
                account_scope,
                instrument,
                order_id: Some(v1::order_selector::OrderId::ClientOrderId(client_order_id)),
            }),
        });
        let ExecutionReply::GetOrder(result) = self.answer_order(client, runtime, &read).await?
        else {
            return Err(ExecutionRuntimeError::Internal);
        };
        Ok(result)
    }

    /// Send once. A lost order reply is followed only by venue reads of the
    /// order identities it names; a movement has no identity to read, so its
    /// lost reply is answered with the transport fact.
    async fn execute_mutation(
        &self,
        client: &ExiClient,
        runtime: &AccountRuntime,
        call: ExecutionCall,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        if let ExecutionCall::PlaceOrder(request) = &call {
            return self
                .execute_placement(client, runtime, call.clone(), request.clone())
                .await;
        }
        if let ExecutionCall::CancelAllOrders(request) = &call {
            if !request.whole_account.unwrap_or(false) {
                return self.cancel_namespace(client, runtime, request).await;
            }
        }
        let transport_failure = match runtime
            .backend
            .execute(client.scope(), &runtime.account, &call)
            .await
        {
            VenueExecutionOutcome::Definitive(mut reply) => {
                match (&call, reply.as_mut()) {
                    (
                        ExecutionCall::PlaceBatchOrders(request),
                        ExecutionReply::PlaceBatchOrders(result),
                    ) => {
                        if let Some(v1::place_batch_orders_result::Outcome::Batch(batch)) =
                            &mut result.outcome
                        {
                            for item in &mut batch.item_results {
                                let Some(v1::batch_place_item_result::Outcome::Result(result)) =
                                    &mut item.outcome
                                else {
                                    continue;
                                };
                                let order = request
                                    .items
                                    .iter()
                                    .find(|r| r.client_item_id == item.client_item_id)
                                    .and_then(|i| i.request.as_ref())
                                    .ok_or(ExecutionRuntimeError::Internal)?;
                                if order.read_back
                                    && matches!(
                                        result.outcome,
                                        Some(v1::place_order_result::Outcome::Acknowledged(_))
                                    )
                                {
                                    let read = self
                                        .read_placed_order(
                                            client,
                                            runtime,
                                            order.mutation.as_ref(),
                                            order.account_scope.clone(),
                                            order.instrument.clone(),
                                            order.client_order_id.clone(),
                                        )
                                        .await?;
                                    if let Some(v1::get_order_result::Outcome::Order(order)) =
                                        &read.outcome
                                    {
                                        result.outcome =
                                            Some(v1::place_order_result::Outcome::Accepted(
                                                order.clone(),
                                            ));
                                        result.record_problem = read.record_problem.clone();
                                    }
                                    result.identity_reads.push(read);
                                }
                            }
                        }
                    }
                    (
                        ExecutionCall::EditBatchOrders(request),
                        ExecutionReply::EditBatchOrders(result),
                    ) => {
                        if let Some(v1::edit_batch_orders_result::Outcome::Batch(batch)) =
                            &mut result.outcome
                        {
                            for item in &mut batch.item_results {
                                let Some(v1::batch_edit_item_result::Outcome::Result(result)) =
                                    &mut item.outcome
                                else {
                                    continue;
                                };
                                let original = request
                                    .items
                                    .iter()
                                    .find(|r| r.client_item_id == item.client_item_id)
                                    .and_then(|i| i.request.as_ref())
                                    .ok_or(ExecutionRuntimeError::Internal)?;
                                if original.read_back
                                    && matches!(
                                        result.outcome,
                                        Some(v1::edit_order_result::Outcome::Submitted(_))
                                    )
                                {
                                    let query = ExecutionCall::GetOrder(v1::GetOrderRequest {
                                        context: Some(v1::ReadContext {
                                            venue_fresh: Some(true),
                                            whole_account: true,
                                            context: original
                                                .mutation
                                                .as_ref()
                                                .and_then(|m| m.context.clone()),
                                            ..Default::default()
                                        }),
                                        order: original.order.clone(),
                                    });
                                    if let ExecutionReply::GetOrder(read) =
                                        self.answer_order(client, runtime, &query).await?
                                    {
                                        result.identity_reads.push(read);
                                    }
                                }
                            }
                        }
                    }
                    _ => {}
                }

                if let (ExecutionCall::EditOrder(request), ExecutionReply::EditOrder(result)) =
                    (&call, reply.as_mut())
                {
                    if request.read_back
                        && matches!(
                            result.outcome,
                            Some(v1::edit_order_result::Outcome::Submitted(_))
                        )
                    {
                        let selector = match &result.outcome {
                            Some(v1::edit_order_result::Outcome::Submitted(ack)) => {
                                ack.order.as_ref().map(|order| v1::OrderSelector {
                                    account_scope: order.account_scope.clone(),
                                    instrument: order.instrument.clone(),
                                    order_id: order
                                        .exchange_order_id
                                        .clone()
                                        .map(v1::order_selector::OrderId::ExchangeOrderId)
                                        .or_else(|| {
                                            order
                                                .client_order_id
                                                .clone()
                                                .map(v1::order_selector::OrderId::ClientOrderId)
                                        }),
                                })
                            }
                            _ => None,
                        };
                        if let Some(selector) = selector {
                            let read = ExecutionCall::GetOrder(v1::GetOrderRequest {
                                context: Some(v1::ReadContext {
                                    venue_fresh: Some(true),
                                    whole_account: true,
                                    context: request
                                        .mutation
                                        .as_ref()
                                        .and_then(|mutation| mutation.context.clone()),
                                    ..Default::default()
                                }),
                                order: Some(selector),
                            });
                            if let ExecutionReply::GetOrder(answer) =
                                self.answer_order(client, runtime, &read).await?
                            {
                                result.identity_reads.push(answer);
                            }
                        }
                    }
                }
                if let (
                    ExecutionCall::CancelReplaceOrder(request),
                    ExecutionReply::CancelReplaceOrder(result),
                ) = (&call, reply.as_mut())
                {
                    if request.read_back {
                        self.read_back_replacement(client, runtime, request, result)
                            .await?;
                    }
                }
                self.observe_reply(runtime, &call, reply.as_mut()).await;
                return Ok(*reply);
            }
            VenueExecutionOutcome::RetryableNotApplied { failure, .. } => {
                return Ok(failure_reply_for(&call, *failure));
            }
            VenueExecutionOutcome::Unavailable { problem } => retryable_failure(*problem),
        };
        let mutation = call.mutation().ok_or(ExecutionRuntimeError::Internal)?;
        let context = v1::ReadContext {
            context: mutation.context.clone(),
            namespace: mutation.namespace.clone(),
            whole_account: false,
            venue_fresh: Some(true),
        };
        let mut selectors = Vec::new();
        match &call {
            ExecutionCall::CancelOrder(request) => selectors.extend(request.order.clone()),
            ExecutionCall::EditOrder(request) => selectors.extend(request.order.clone()),
            ExecutionCall::CancelReplaceOrder(request) => {
                selectors.extend(request.canceled_order.clone());
                if let Some(canceled) = &request.canceled_order {
                    selectors.push(v1::OrderSelector {
                        account_scope: canceled.account_scope.clone(),
                        instrument: canceled.instrument.clone(),
                        order_id: Some(v1::order_selector::OrderId::ClientOrderId(
                            request.replacement_client_order_id.clone(),
                        )),
                    });
                }
            }
            _ => {}
        }
        let mut answers = Vec::new();
        for selector in selectors {
            if let ExecutionReply::GetOrder(answer) = self
                .answer_order(
                    client,
                    runtime,
                    &ExecutionCall::GetOrder(v1::GetOrderRequest {
                        context: Some(context.clone()),
                        order: Some(selector),
                    }),
                )
                .await?
            {
                answers.push(answer);
            }
        }
        let mut reply = failure_reply_for(&call, transport_failure);
        match &mut reply {
            ExecutionReply::EditOrder(result) => result.identity_reads = answers,
            ExecutionReply::CancelOrder(result) => result.identity_reads = answers,
            ExecutionReply::CancelReplaceOrder(result) => result.identity_reads = answers,
            _ => {}
        }
        Ok(reply)
    }

    /// Replace an acknowledged replacement leg with the order the venue states
    /// on one read; a read that states none is attached as it answered.
    async fn read_back_replacement(
        &self,
        client: &ExiClient,
        runtime: &AccountRuntime,
        request: &v1::CancelReplaceOrderRequest,
        result: &mut v1::CancelReplaceOrderResult,
    ) -> Result<(), ExecutionRuntimeError> {
        let Some(v1::cancel_replace_order_result::Outcome::Replaced(success)) =
            result.outcome.as_mut()
        else {
            return Ok(());
        };
        let Some(reference) = success
            .replacement_acknowledgement
            .as_ref()
            .and_then(|acknowledgement| acknowledgement.order.clone())
        else {
            return Ok(());
        };
        let read = self
            .read_placed_order(
                client,
                runtime,
                request.mutation.as_ref(),
                reference.account_scope,
                reference.instrument,
                request.replacement_client_order_id.clone(),
            )
            .await?;
        match &read.outcome {
            Some(v1::get_order_result::Outcome::Order(order)) => {
                success.replacement_order = Some(*order.clone());
                success.replacement_acknowledgement = None;
            }
            _ => result.identity_reads.push(read),
        }
        Ok(())
    }

    /// Cancel every order the current picture holds for the caller's
    /// namespace. Each cancel is sent and answers for itself in `results`: a
    /// failed cancel neither stops the rest nor fails the command. A picture
    /// row EXI cannot express answers with its refusal too, since no cancel was
    /// sent for it, so the answer does not read as covering that row. The
    /// answer carries the picture's freshness, so a selection made during a
    /// gap shows as such; the gap refuses nothing.
    async fn cancel_namespace(
        &self,
        client: &ExiClient,
        runtime: &AccountRuntime,
        request: &v1::CancelAllOrdersRequest,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        let call = ExecutionCall::CancelAllOrders(request.clone());
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(ExecutionRuntimeError::Internal)?;
        let namespace = request
            .mutation
            .as_ref()
            .and_then(|mutation| mutation.namespace.as_deref());
        // The time of the picture the sweep selects from.
        let observed_at = producer_timestamp_now()?;
        let batch = match runtime.private.picture_orders(
            scope.wallet,
            request.instrument.as_ref(),
            namespace,
        ) {
            Ok(batch) => batch,
            Err(refusal) => return Ok(failure_reply_for(&call, refusal.failure(call.operation()))),
        };
        let freshness = batch.freshness;
        let refused_rows = batch.refused_rows;
        let mut results = Vec::with_capacity(batch.orders.len().saturating_add(refused_rows.len()));
        for record in batch.orders {
            let Some(reference) = record.order else {
                results.push(cancel_failure(retryable_failure(dependency_problem(
                    "a picture order carries no identity; no cancel was sent",
                ))));
                continue;
            };
            let selector = v1::OrderSelector {
                account_scope: reference.account_scope,
                instrument: reference.instrument,
                order_id: reference
                    .exchange_order_id
                    .map(v1::order_selector::OrderId::ExchangeOrderId)
                    .or_else(|| {
                        reference
                            .client_order_id
                            .map(v1::order_selector::OrderId::ClientOrderId)
                    }),
            };
            // A cancel whose fact cannot be recorded is not sent; the others are.
            let mut result = if let Err(error) = runtime.fact_store.ready().await {
                cancel_failure(error.refusal())
            } else {
                let cancel = ExecutionCall::CancelOrder(v1::CancelOrderRequest {
                    mutation: request.mutation.clone(),
                    order: Some(selector.clone()),
                });
                // Each selected order uses the ordinary send-once cancellation
                // path, including its identity read if the venue reply is lost.
                // EXI's own error on one order is that order's answer.
                match Box::pin(self.execute_mutation(client, runtime, cancel)).await {
                    Ok(ExecutionReply::CancelOrder(result)) => result,
                    Ok(_) => cancel_failure(retryable_failure(dependency_problem(
                        "the cancel produced another reply type",
                    ))),
                    Err(error) => cancel_failure(retryable_failure(dependency_problem(&format!(
                        "EXI could not complete this cancel: {error}"
                    )))),
                }
            };
            // Cancelling one order of a Spot order list cancels the whole list,
            // so a sibling leg's cancel answers that the venue holds no such
            // order. One venue read settles it: a cancelled terminal record is
            // the answer, and any other answer leaves the refusal in place
            // with the read beside it.
            if matches!(
                &result.outcome,
                Some(v1::cancel_order_result::Outcome::Failure(failure))
                    if matches!(
                        failure.failure,
                        Some(v1::operation_failure::Failure::NotFound(_))
                    )
            ) {
                let read = ExecutionCall::GetOrder(v1::GetOrderRequest {
                    context: Some(v1::ReadContext {
                        context: request
                            .mutation
                            .as_ref()
                            .and_then(|mutation| mutation.context.clone()),
                        namespace: namespace.map(str::to_owned),
                        whole_account: false,
                        venue_fresh: Some(true),
                    }),
                    order: Some(selector.clone()),
                });
                match self.answer_order(client, runtime, &read).await {
                    Ok(ExecutionReply::GetOrder(read)) => {
                        if let Some(order) = canceled_settlement(&read) {
                            result.outcome = Some(v1::cancel_order_result::Outcome::Canceled(
                                Box::new(v1::CancelOrderSuccess {
                                    order: Some(order.clone()),
                                }),
                            ));
                        }
                        result.identity_reads.push(read);
                    }
                    Ok(_) => {}
                    Err(error) => tracing::warn!(
                        venue = runtime.account.venue,
                        order = ?selector.order_id,
                        error = %error,
                        "EXI namespace cancel-all: the settling read failed"
                    ),
                }
            }
            if let Some(v1::cancel_order_result::Outcome::Failure(failure)) = &result.outcome {
                tracing::warn!(
                    venue = runtime.account.venue,
                    order = ?selector.order_id,
                    failure = ?failure.failure,
                    "EXI namespace cancel-all: one cancel failed"
                );
            }
            results.push(result);
        }
        let failed_count = results
            .iter()
            .filter(|result| {
                matches!(
                    result.outcome,
                    Some(v1::cancel_order_result::Outcome::Failure(_))
                )
            })
            .count();
        tracing::info!(
            venue = runtime.account.venue,
            namespace,
            selected = results.len(),
            failed_count,
            refused_rows = refused_rows.len(),
            "EXI namespace cancel-all completed"
        );
        Ok(ExecutionReply::CancelAllOrders(cancel_all_answer(
            results,
            refused_rows,
            observed_at,
            freshness,
        )))
    }

    /// Identity reads always contact the venue. Record availability is separate.
    async fn answer_order(
        &self,
        client: &ExiClient,
        runtime: &AccountRuntime,
        call: &ExecutionCall,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        match runtime
            .backend
            .execute(client.scope(), &runtime.account, call)
            .await
        {
            VenueExecutionOutcome::Definitive(mut reply) => {
                self.observe_reply(runtime, call, reply.as_mut()).await;
                if let (ExecutionCall::GetOrder(request), ExecutionReply::GetOrder(result)) =
                    (call, reply.as_mut())
                {
                    if let Some(namespace) = request
                        .context
                        .as_ref()
                        .and_then(|context| context.namespace.as_deref())
                    {
                        if result.outcome.as_ref().is_some_and(|outcome| matches!(outcome, v1::get_order_result::Outcome::Order(order) if order.namespace.as_deref() != Some(namespace))) {
                            result.outcome = Some(v1::get_order_result::Outcome::Failure(Box::new(terminal_failure(invalid_problem("the venue order belongs to another namespace")))));
                        }
                    }
                }
                if let (ExecutionCall::GetTransfer(request), ExecutionReply::GetTransfer(result)) =
                    (call, reply.as_mut())
                {
                    if let Some(namespace) = request
                        .context
                        .as_ref()
                        .and_then(|context| context.namespace.as_deref())
                    {
                        if result.outcome.as_ref().is_some_and(|outcome| matches!(outcome, v1::get_transfer_result::Outcome::Transfer(record) if record.namespace.as_deref() != Some(namespace))) {
                            result.outcome = Some(v1::get_transfer_result::Outcome::Failure(terminal_failure(invalid_problem("the venue transfer belongs to another or unproved namespace"))));
                        }
                    }
                }
                Ok(*reply)
            }
            VenueExecutionOutcome::RetryableNotApplied { failure, .. } => {
                Ok(failure_reply_for(call, *failure))
            }
            VenueExecutionOutcome::Unavailable { problem } => {
                Ok(failure_reply_for(call, retryable_failure(*problem)))
            }
        }
    }

    async fn observe_order_fact(
        &self,
        runtime: &AccountRuntime,
        record: &mut v1::OrderRecord,
    ) -> Result<Option<v1::Problem>, ExecutionRuntimeError> {
        if let Err(problem) =
            crate::private_service::attribute_order(record, runtime.fact_store.namespaces())
        {
            return Ok(Some(problem));
        }
        let reference = record
            .order
            .as_ref()
            .ok_or(ExecutionRuntimeError::Internal)?;
        let scope = reference
            .account_scope
            .as_ref()
            .ok_or(ExecutionRuntimeError::Internal)?;
        let instrument = reference
            .instrument
            .as_ref()
            .ok_or(ExecutionRuntimeError::Internal)?;
        let observed_at = producer_timestamp_now()?;
        record.observed_at = Some(observed_at.clone());
        let problem = runtime
            .private
            .observe_fact(
                scope.clone(),
                instrument.market_type,
                v1::PrivateEventPayload {
                    payload: Some(v1::private_event_payload::Payload::Order(Box::new(
                        record.clone(),
                    ))),
                },
                record.source_time.clone(),
            )
            .await
            .map(FactRecordProblem::into_problem);
        record.freshness = runtime
            .private
            .freshness(scope.wallet, Some(instrument), FactKind::Order)
            .ok();
        if let Some(freshness) = &mut record.freshness {
            freshness.record_problem = problem.clone();
        }
        Ok(problem)
    }

    /// Record and attribute the facts in a venue reply. A failure here is
    /// reported beside the reply and logged; the venue's answer is never lost.
    async fn observe_reply(
        &self,
        runtime: &AccountRuntime,
        call: &ExecutionCall,
        reply: &mut ExecutionReply,
    ) {
        if let Err(error) = self.try_observe_reply(runtime, call, reply).await {
            tracing::warn!(
                operation = ?call.operation(),
                error = %error,
                "EXI could not record a venue reply"
            );
            let problem =
                dependency_problem(&format!("EXI could not record the venue reply: {error}"));
            match reply {
                ExecutionReply::PlaceOrder(result) => result.record_problem = Some(problem),
                ExecutionReply::CancelOrder(result) => result.record_problem = Some(problem),
                ExecutionReply::CancelReplaceOrder(result) => result.record_problem = Some(problem),
                ExecutionReply::EditOrder(result) => result.record_problem = Some(problem),
                ExecutionReply::PlaceConditionalOrder(result) => {
                    result.record_problem = Some(problem)
                }
                ExecutionReply::EditConditionalOrder(result) => {
                    result.record_problem = Some(problem)
                }
                ExecutionReply::GetOrder(result) => result.record_problem = Some(problem),
                ExecutionReply::Transfer(result) => result.record_problem = Some(problem),
                ExecutionReply::GetTransfer(result) => result.record_problem = Some(problem),
                ExecutionReply::MutateLoan(result) => result.record_problem = Some(problem),
                _ => {}
            }
        }
    }

    async fn try_observe_reply(
        &self,
        runtime: &AccountRuntime,
        call: &ExecutionCall,
        reply: &mut ExecutionReply,
    ) -> Result<(), ExecutionRuntimeError> {
        match (call, &mut *reply) {
            (
                ExecutionCall::PlaceBatchOrders(request),
                ExecutionReply::PlaceBatchOrders(result),
            ) => {
                if let Some(v1::place_batch_orders_result::Outcome::Batch(batch)) =
                    &mut result.outcome
                {
                    for item in &mut batch.item_results {
                        let Some(v1::batch_place_item_result::Outcome::Result(result)) =
                            &mut item.outcome
                        else {
                            continue;
                        };
                        let original = request
                            .items
                            .iter()
                            .find(|i| i.client_item_id == item.client_item_id)
                            .and_then(|i| i.request.clone())
                            .ok_or(ExecutionRuntimeError::Internal)?;
                        let mut single = ExecutionReply::PlaceOrder(result.clone());
                        Box::pin(self.observe_reply(
                            runtime,
                            &ExecutionCall::PlaceOrder(original),
                            &mut single,
                        ))
                        .await;
                        let ExecutionReply::PlaceOrder(observed) = single else {
                            return Err(ExecutionRuntimeError::Internal);
                        };
                        *result = observed;
                    }
                }
                return Ok(());
            }
            (ExecutionCall::EditBatchOrders(request), ExecutionReply::EditBatchOrders(result)) => {
                if let Some(v1::edit_batch_orders_result::Outcome::Batch(batch)) =
                    &mut result.outcome
                {
                    for item in &mut batch.item_results {
                        let Some(v1::batch_edit_item_result::Outcome::Result(result)) =
                            &mut item.outcome
                        else {
                            continue;
                        };
                        let original = request
                            .items
                            .iter()
                            .find(|i| i.client_item_id == item.client_item_id)
                            .and_then(|i| i.request.clone())
                            .ok_or(ExecutionRuntimeError::Internal)?;
                        let mut single = ExecutionReply::EditOrder(result.clone());
                        Box::pin(self.observe_reply(
                            runtime,
                            &ExecutionCall::EditOrder(original),
                            &mut single,
                        ))
                        .await;
                        let ExecutionReply::EditOrder(observed) = single else {
                            return Err(ExecutionRuntimeError::Internal);
                        };
                        *result = observed;
                    }
                }
                return Ok(());
            }
            (
                ExecutionCall::CancelBatchOrders(request),
                ExecutionReply::CancelBatchOrders(result),
            ) => {
                if let Some(v1::cancel_batch_orders_result::Outcome::Batch(batch)) =
                    &mut result.outcome
                {
                    for item in &mut batch.item_results {
                        let Some(v1::batch_cancel_item_result::Outcome::Result(result)) =
                            &mut item.outcome
                        else {
                            continue;
                        };
                        let original = request
                            .items
                            .iter()
                            .find(|i| i.client_item_id == item.client_item_id)
                            .and_then(|i| i.request.clone())
                            .ok_or(ExecutionRuntimeError::Internal)?;
                        let mut single = ExecutionReply::CancelOrder(result.clone());
                        Box::pin(self.observe_reply(
                            runtime,
                            &ExecutionCall::CancelOrder(original),
                            &mut single,
                        ))
                        .await;
                        let ExecutionReply::CancelOrder(observed) = single else {
                            return Err(ExecutionRuntimeError::Internal);
                        };
                        *result = observed;
                    }
                }
                return Ok(());
            }
            _ => {}
        }
        let returned = match reply {
            ExecutionReply::PlaceOrder(result) => Some((&result.fills, &result.refused_rows)),
            ExecutionReply::EditOrder(result) => Some((&result.fills, &result.refused_rows)),
            ExecutionReply::CancelReplaceOrder(result) => {
                Some((&result.fills, &result.refused_rows))
            }
            ExecutionReply::PlaceConditionalOrder(result) => {
                Some((&result.fills, &result.refused_rows))
            }
            ExecutionReply::EditConditionalOrder(result) => {
                Some((&result.fills, &result.refused_rows))
            }
            _ => None,
        };
        let mut returned_problem = None;
        if let Some((fills, refused)) = returned {
            let scope = match call {
                ExecutionCall::PlaceConditionalOrder(request) => request.account_scope.as_ref(),
                ExecutionCall::EditConditionalOrder(request) => request
                    .selector
                    .as_ref()
                    .and_then(|selector| selector.account_scope.as_ref()),
                _ => call.grid_leg_scope().map(|(scope, _)| scope),
            }
            .ok_or(ExecutionRuntimeError::Internal)?;
            for fill in fills {
                let instrument = fill
                    .instrument
                    .as_ref()
                    .ok_or(ExecutionRuntimeError::Internal)?;
                if let Some(problem) = runtime
                    .private
                    .observe_fact(
                        scope.clone(),
                        instrument.market_type,
                        v1::PrivateEventPayload {
                            payload: Some(v1::private_event_payload::Payload::Fill(Box::new(
                                fill.clone(),
                            ))),
                        },
                        fill.transact_time.clone(),
                    )
                    .await
                {
                    returned_problem.get_or_insert(problem.into_problem());
                }
            }
            if !refused.is_empty() {
                returned_problem.get_or_insert_with(|| {
                    dependency_problem(
                        "the native mutation returned financial rows EXI cannot express",
                    )
                });
            }
        }
        match reply {
            ExecutionReply::PlaceBatchOrders(result) => {
                if let Some(v1::place_batch_orders_result::Outcome::Batch(batch)) =
                    &mut result.outcome
                {
                    for item in &mut batch.item_results {
                        if let Some(v1::batch_place_item_result::Outcome::Result(result)) =
                            &mut item.outcome
                        {
                            if let Some(v1::place_order_result::Outcome::Accepted(order)) =
                                &mut result.outcome
                            {
                                result.record_problem = self
                                    .observe_order_fact(runtime, order)
                                    .await
                                    .unwrap_or_else(|error| {
                                        Some(dependency_problem(&error.to_string()))
                                    });
                            }
                        }
                    }
                }
            }
            ExecutionReply::EditBatchOrders(result) => {
                if let Some(v1::edit_batch_orders_result::Outcome::Batch(batch)) =
                    &mut result.outcome
                {
                    for item in &mut batch.item_results {
                        if let Some(v1::batch_edit_item_result::Outcome::Result(result)) =
                            &mut item.outcome
                        {
                            if let Some(v1::edit_order_result::Outcome::ObservedOrder(order)) =
                                &mut result.outcome
                            {
                                result.record_problem = self
                                    .observe_order_fact(runtime, order)
                                    .await
                                    .unwrap_or_else(|error| {
                                        Some(dependency_problem(&error.to_string()))
                                    });
                            }
                        }
                    }
                }
            }
            ExecutionReply::CancelBatchOrders(result) => {
                if let Some(v1::cancel_batch_orders_result::Outcome::Batch(batch)) =
                    &mut result.outcome
                {
                    for item in &mut batch.item_results {
                        if let Some(v1::batch_cancel_item_result::Outcome::Result(result)) =
                            &mut item.outcome
                        {
                            if let Some(v1::cancel_order_result::Outcome::Canceled(success)) =
                                &mut result.outcome
                            {
                                if let Some(order) = &mut success.order {
                                    result.record_problem = self
                                        .observe_order_fact(runtime, order)
                                        .await
                                        .unwrap_or_else(|error| {
                                            Some(dependency_problem(&error.to_string()))
                                        });
                                }
                            }
                        }
                    }
                }
            }
            ExecutionReply::GetOrderHistory(result) => {
                if let Some(v1::get_order_history_result::Outcome::Page(page)) = &mut result.outcome
                {
                    let scope = page
                        .account_scope
                        .as_ref()
                        .ok_or(ExecutionRuntimeError::Internal)?;
                    let mut problem = None;
                    for record in &mut page.records {
                        if let Some(p) = self.observe_order_fact(runtime, record).await? {
                            problem.get_or_insert(p);
                        }
                    }
                    page.freshness = record_problem_freshness(runtime, scope.wallet, None, problem)
                        .map(Box::new);
                }
            }
            ExecutionReply::GetTransferHistory(result) => {
                if let Some(v1::get_transfer_history_result::Outcome::Page(page)) =
                    &mut result.outcome
                {
                    let mut problem = None;
                    for record in &page.records {
                        if let Some(p) = runtime.private.record_transfer(record).await {
                            problem.get_or_insert(p);
                        }
                    }
                    let wallet = match call {
                        ExecutionCall::GetTransferHistory(r) => r.source_wallet,
                        _ => return Err(ExecutionRuntimeError::Internal),
                    };
                    page.freshness =
                        record_problem_freshness(runtime, wallet, None, problem).map(Box::new);
                }
            }
            ExecutionReply::GetAccountLedger(result) => {
                if let Some(v1::get_account_ledger_result::Outcome::Page(page)) =
                    &mut result.outcome
                {
                    let scope = page
                        .account_scope
                        .as_ref()
                        .ok_or(ExecutionRuntimeError::Internal)?;
                    let mut problem = None;
                    let observed_at = page
                        .observed_at
                        .as_ref()
                        .ok_or(ExecutionRuntimeError::Internal)?;
                    for record in &page.records {
                        if let Err(error) = runtime
                            .fact_store
                            .upsert_account_ledger(record, observed_at)
                            .await
                        {
                            problem.get_or_insert_with(|| error.problem());
                        }
                    }
                    page.freshness = record_problem_freshness(runtime, scope.wallet, None, problem)
                        .map(Box::new);
                }
            }
            ExecutionReply::EditOrder(result) => {
                if let Some(v1::edit_order_result::Outcome::ObservedOrder(order)) =
                    &mut result.outcome
                {
                    result.record_problem = self.observe_order_fact(runtime, order).await?;
                }
                for read in &mut result.identity_reads {
                    if let Some(v1::get_order_result::Outcome::Order(order)) = &mut read.outcome {
                        read.record_problem = self.observe_order_fact(runtime, order).await?;
                    }
                }
            }
            ExecutionReply::CancelAllOrders(result) => {
                if let Some(v1::cancel_all_orders_result::Outcome::Canceled(success)) =
                    &mut result.outcome
                {
                    // Each order's record failure is that order's problem.
                    for order_result in &mut success.results {
                        if let Some(v1::cancel_order_result::Outcome::Canceled(canceled)) =
                            &mut order_result.outcome
                        {
                            if let Some(record) = &mut canceled.order {
                                order_result.record_problem =
                                    match self.observe_order_fact(runtime, record).await {
                                        Ok(problem) => problem,
                                        Err(error) => Some(dependency_problem(&format!(
                                            "EXI could not record this cancel: {error}"
                                        ))),
                                    };
                            }
                        }
                    }
                }
            }
            ExecutionReply::PlaceOrder(result) => {
                if let Some(v1::place_order_result::Outcome::Accepted(record)) = &mut result.outcome
                {
                    result.record_problem = self.observe_order_fact(runtime, record).await?;
                }
            }
            ExecutionReply::CancelOrder(result) => {
                if let Some(v1::cancel_order_result::Outcome::Canceled(success)) =
                    &mut result.outcome
                {
                    if let Some(record) = &mut success.order {
                        result.record_problem = self.observe_order_fact(runtime, record).await?;
                    }
                }
            }
            ExecutionReply::CancelReplaceOrder(result) => {
                if let Some(v1::cancel_replace_order_result::Outcome::Replaced(success)) =
                    &mut result.outcome
                {
                    for record in [&mut success.canceled_order, &mut success.replacement_order]
                        .into_iter()
                        .flatten()
                    {
                        if let Some(problem) = self.observe_order_fact(runtime, record).await? {
                            result.record_problem = Some(problem);
                        }
                    }
                }
            }
            ExecutionReply::GetOrder(result) => match &mut result.outcome {
                Some(v1::get_order_result::Outcome::Order(record)) => {
                    result.record_problem = self.observe_order_fact(runtime, record).await?;
                }
                Some(v1::get_order_result::Outcome::Absent(absent)) => {
                    let selector = absent
                        .order
                        .as_ref()
                        .ok_or(ExecutionRuntimeError::Internal)?;
                    let scope = selector
                        .account_scope
                        .as_ref()
                        .ok_or(ExecutionRuntimeError::Internal)?;
                    let instrument = selector
                        .instrument
                        .as_ref()
                        .ok_or(ExecutionRuntimeError::Internal)?;
                    let (client_id, exchange_id) = match &selector.order_id {
                        Some(v1::order_selector::OrderId::ClientOrderId(id)) => {
                            (Some(id.as_str()), None)
                        }
                        Some(v1::order_selector::OrderId::ExchangeOrderId(id)) => {
                            (None, Some(id.as_str()))
                        }
                        None => return Err(ExecutionRuntimeError::Internal),
                    };
                    let order = match (client_id, exchange_id) {
                        (Some(id), _) => {
                            runtime
                                .fact_store
                                .order_by_client_id(scope, instrument, id)
                                .await
                        }
                        (_, Some(id)) => {
                            runtime
                                .fact_store
                                .order_by_exchange_id(scope, instrument, id)
                                .await
                        }
                        _ => unreachable!(),
                    };
                    let executions = runtime
                        .fact_store
                        .order_executions(scope, instrument, client_id, exchange_id, 1)
                        .await;
                    match (order, executions) {
                        (Ok(order), Ok(executions)) => {
                            absent.acceptance_observed = Some(order.is_some());
                            absent.execution_observed = Some(!executions.is_empty());
                        }
                        (Err(error), _) | (_, Err(error)) => {
                            result.record_problem = Some(error.problem());
                            absent.acceptance_observed = None;
                            absent.execution_observed = None;
                        }
                    }
                    if let Some(problem) = runtime
                        .private
                        .observe_fact(
                            scope.clone(),
                            instrument.market_type,
                            v1::PrivateEventPayload {
                                payload: Some(v1::private_event_payload::Payload::OrderAbsent(
                                    *absent.clone(),
                                )),
                            },
                            None,
                        )
                        .await
                    {
                        result.record_problem = Some(problem.into_problem());
                    }
                }
                _ => {
                    result.record_problem = runtime.fact_store.observe().await.problem();
                }
            },
            ExecutionReply::Transfer(result) => {
                if let Some(v1::transfer_result::Outcome::Transfer(record)) = &mut result.outcome {
                    record.namespace = call
                        .mutation()
                        .and_then(|mutation| mutation.namespace.clone())
                        .or_else(|| Some("foreign".to_owned()));
                    result.record_problem = runtime.private.record_transfer(record).await;
                }
            }
            ExecutionReply::GetTransfer(result) => {
                if let Some(v1::get_transfer_result::Outcome::Transfer(record)) =
                    &mut result.outcome
                {
                    record.namespace.get_or_insert_with(|| "foreign".to_owned());
                    result.record_problem = runtime.private.record_transfer(record).await;
                    if result.record_problem.is_none() {
                        if let Some(venue_id) = record.exchange_transfer_id.as_deref() {
                            match runtime
                                .fact_store
                                .transfer_movement(&runtime.account, venue_id)
                                .await
                            {
                                Ok(Some(stored)) => record.namespace = stored.namespace,
                                Ok(None) => {}
                                Err(error) => result.record_problem = Some(error.problem()),
                            }
                        }
                    }
                } else {
                    result.record_problem = runtime.fact_store.observe().await.problem();
                }
            }
            ExecutionReply::MutateLoan(result) => {
                if let Some(v1::loan_mutation_result::Outcome::Success(record)) =
                    &mut result.outcome
                {
                    let ExecutionCall::MutateLoan(request) = call else {
                        return Err(ExecutionRuntimeError::Internal);
                    };
                    record.namespace = request
                        .mutation
                        .as_ref()
                        .and_then(|mutation| mutation.namespace.clone())
                        .or_else(|| Some("foreign".to_owned()));
                    let scope = request
                        .account_scope
                        .as_ref()
                        .ok_or(ExecutionRuntimeError::Internal)?;
                    result.record_problem = runtime.private.record_loan(scope, record).await;
                }
            }
            _ => {}
        }
        if let Some(problem) = returned_problem {
            match reply {
                ExecutionReply::PlaceOrder(result) => {
                    result.record_problem.get_or_insert(problem);
                }
                ExecutionReply::EditOrder(result) => {
                    result.record_problem.get_or_insert(problem);
                }
                ExecutionReply::CancelReplaceOrder(result) => {
                    result.record_problem.get_or_insert(problem);
                }
                ExecutionReply::PlaceConditionalOrder(result) => {
                    result.record_problem.get_or_insert(problem);
                }
                ExecutionReply::EditConditionalOrder(result) => {
                    result.record_problem.get_or_insert(problem);
                }
                _ => {}
            }
        }
        if let ExecutionReply::CancelAllOrders(result) = reply {
            if let Some(v1::cancel_all_orders_result::Outcome::Canceled(success)) =
                &mut result.outcome
            {
                for result in &mut success.results {
                    if let Some(problem) = self
                        .observe_identity_reads(runtime, &mut result.identity_reads)
                        .await
                    {
                        result.record_problem.get_or_insert(problem);
                    }
                }
            }
        }
        let identity_reads = match reply {
            ExecutionReply::PlaceOrder(result) => {
                Some((&mut result.identity_reads, &mut result.record_problem))
            }
            ExecutionReply::CancelOrder(result) => {
                Some((&mut result.identity_reads, &mut result.record_problem))
            }
            ExecutionReply::CancelReplaceOrder(result) => {
                Some((&mut result.identity_reads, &mut result.record_problem))
            }
            ExecutionReply::PlaceConditionalOrder(result) => {
                Some((&mut result.identity_reads, &mut result.record_problem))
            }
            ExecutionReply::EditConditionalOrder(result) => {
                Some((&mut result.identity_reads, &mut result.record_problem))
            }
            _ => None,
        };
        if let Some((reads, record_problem)) = identity_reads {
            if let Some(problem) = self.observe_identity_reads(runtime, reads).await {
                record_problem.get_or_insert(problem);
            }
        }
        Ok(())
    }

    async fn observe_identity_reads(
        &self,
        runtime: &AccountRuntime,
        reads: &mut [v1::GetOrderResult],
    ) -> Option<v1::Problem> {
        let mut problem = None;
        for read in reads {
            if let Some(v1::get_order_result::Outcome::Order(record)) = &mut read.outcome {
                let observed = match self.observe_order_fact(runtime, record).await {
                    Ok(problem) => problem,
                    Err(error) => Some(dependency_problem(&format!(
                        "EXI could not record an identity read: {error}"
                    ))),
                };
                if let Some(observed) = observed {
                    read.record_problem = Some(observed.clone());
                    problem.get_or_insert(observed);
                }
            }
        }
        problem
    }

    async fn answer_picture(
        &self,
        runtime: &AccountRuntime,
        call: &ExecutionCall,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        let private = &runtime.private;
        let (scope, context) = match call {
            ExecutionCall::GetAccountSnapshot(request) => {
                (request.account_scope.as_ref(), request.context.as_ref())
            }
            ExecutionCall::GetBalances(request) => {
                (request.account_scope.as_ref(), request.context.as_ref())
            }
            ExecutionCall::GetPositions(request) => {
                (request.account_scope.as_ref(), request.context.as_ref())
            }
            ExecutionCall::GetOpenOrders(request) => {
                (request.account_scope.as_ref(), request.context.as_ref())
            }
            _ => return Err(ExecutionRuntimeError::Internal),
        };
        let scope = scope.ok_or(ExecutionRuntimeError::Internal)?;
        let instrument = match call {
            ExecutionCall::GetOpenOrders(request) => request.instrument.as_ref(),
            ExecutionCall::GetPositions(request) => request.instrument.as_ref(),
            _ => None,
        };
        // A venue-fresh read asks for the venue's answer: a correction that
        // fails is answered as that failure, never with the picture.
        if context.is_some_and(|context| context.venue_fresh == Some(true)) {
            if let Err(refusal) = private
                .correct_now(
                    scope.wallet,
                    instrument.map(|instrument| instrument.market_type),
                )
                .await
            {
                return Ok(failure_reply_for(call, refusal.failure(call.operation())));
            }
        }
        if let ExecutionCall::GetOpenOrders(request) = call {
            return Ok(
                match private.picture_orders(
                    scope.wallet,
                    request.instrument.as_ref(),
                    context.and_then(|context| context.namespace.as_deref()),
                ) {
                    Ok(batch) => ExecutionReply::GetOpenOrders(v1::GetOpenOrdersResult {
                        outcome: Some(v1::get_open_orders_result::Outcome::Batch(batch)),
                    }),
                    Err(refusal) => failure_reply_for(call, refusal.failure(call.operation())),
                },
            );
        }
        let snapshot = match private.picture_account(scope.wallet) {
            Ok(snapshot) => snapshot,
            Err(refusal) => {
                return Ok(failure_reply_for(call, refusal.failure(call.operation())));
            }
        };
        Ok(match call {
            ExecutionCall::GetAccountSnapshot(_) => {
                ExecutionReply::GetAccountSnapshot(v1::GetAccountSnapshotResult {
                    outcome: Some(v1::get_account_snapshot_result::Outcome::Snapshot(
                        Box::new(snapshot),
                    )),
                })
            }
            ExecutionCall::GetBalances(request) => {
                let refused_rows = balance_refused_rows(&snapshot.refused_rows);
                ExecutionReply::GetBalances(v1::GetBalancesResult {
                    outcome: Some(v1::get_balances_result::Outcome::Batch(v1::BalanceBatch {
                        account_scope: snapshot.account_scope,
                        observed_at: snapshot.observed_at,
                        balances: snapshot
                            .balances
                            .into_iter()
                            .filter(|balance| {
                                request.assets.is_empty() || request.assets.contains(&balance.asset)
                            })
                            .collect(),
                        freshness: snapshot.freshness.map(Box::new),
                        refused_rows,
                    })),
                })
            }
            ExecutionCall::GetPositions(request) => {
                ExecutionReply::GetPositions(v1::GetPositionsResult {
                    outcome: Some(v1::get_positions_result::Outcome::Batch(
                        v1::PositionBatch {
                            account_scope: snapshot.account_scope,
                            observed_at: snapshot.observed_at,
                            positions: snapshot
                                .positions
                                .into_iter()
                                .filter(|position| {
                                    request.instrument.as_ref().is_none_or(|instrument| {
                                        position.instrument.as_ref() == Some(instrument)
                                    })
                                })
                                .collect(),
                            freshness: snapshot.freshness.map(Box::new),
                            refused_rows: snapshot.refused_rows,
                        },
                    )),
                })
            }
            _ => return Err(ExecutionRuntimeError::Internal),
        })
    }

    /// Answer `GetFills` from the record. A venue-fresh read first reads the
    /// venue and records what it returned; if the record cannot take or give
    /// back those fills, the venue's own batch is the answer, with the record
    /// problem beside it.
    async fn answer_fills(
        &self,
        client: &ExiClient,
        runtime: &AccountRuntime,
        call: &ExecutionCall,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        let ExecutionCall::GetFills(request) = call else {
            return Err(ExecutionRuntimeError::Internal);
        };
        let Some(scope) = request.account_scope.as_ref() else {
            return Err(ExecutionRuntimeError::DataIntegrityViolation(
                "validated fills request has no account scope",
            ));
        };
        let mut venue_batch = None;
        let mut record_problem = None;
        if request
            .context
            .as_ref()
            .is_some_and(|context| context.venue_fresh == Some(true))
        {
            let reply = match runtime
                .backend
                .execute(client.scope(), &runtime.account, call)
                .await
            {
                VenueExecutionOutcome::Definitive(reply) => *reply,
                outcome => return Ok(venue_answer(call, outcome)),
            };
            let ExecutionReply::GetFills(result) = reply else {
                return Err(ExecutionRuntimeError::Internal);
            };
            let Some(v1::get_fills_result::Outcome::Batch(batch)) = result.outcome else {
                // The venue refused the read. That refusal is the answer.
                return Ok(ExecutionReply::GetFills(result));
            };
            for fill in &batch.fills {
                let Some(instrument) = fill.instrument.as_ref() else {
                    continue;
                };
                if let Some(problem) = runtime
                    .private
                    .observe_fact(
                        scope.clone(),
                        instrument.market_type,
                        v1::PrivateEventPayload {
                            payload: Some(v1::private_event_payload::Payload::Fill(Box::new(
                                fill.clone(),
                            ))),
                        },
                        fill.transact_time.clone(),
                    )
                    .await
                {
                    record_problem.get_or_insert(problem.into_problem());
                }
            }
            for entry in &batch.native_entries {
                if let Some(instrument) = &entry.instrument {
                    if let Some(problem) = runtime
                        .private
                        .observe_fact(
                            scope.clone(),
                            instrument.market_type,
                            v1::PrivateEventPayload {
                                payload: Some(
                                    v1::private_event_payload::Payload::NativeExecutionEntry(
                                        Box::new(entry.clone()),
                                    ),
                                ),
                            },
                            entry.trade_time.clone().or(entry.sequence_time.clone()),
                        )
                        .await
                    {
                        record_problem.get_or_insert(problem.into_problem());
                    }
                }
            }
            venue_batch = Some(batch);
        }
        let native_entries_only = venue_batch
            .as_ref()
            .is_some_and(|batch| batch.native_entries_only)
            || runtime
                .private
                .freshness(scope.wallet, request.instrument.as_ref(), FactKind::Fill)
                .is_ok_and(|freshness| freshness.native_entries_only);
        if native_entries_only {
            let entries = runtime.fact_store.native_execution_entries(request).await;
            let mut batch = match entries {
                Ok(native_entries) if record_problem.is_none() => v1::FillBatch {
                    account_scope: Some(scope.clone()),
                    fills: Vec::new(),
                    native_entries,
                    native_entries_only: true,
                    freshness: None,
                    refused_rows: venue_batch
                        .map(|batch| batch.refused_rows)
                        .unwrap_or_default(),
                },
                result => {
                    if let Err(error) = result {
                        record_problem.get_or_insert(error.problem());
                        if venue_batch.is_none() {
                            return Ok(failure_reply_for(call, error.refusal()));
                        }
                    }
                    venue_batch.ok_or(ExecutionRuntimeError::Internal)?
                }
            };
            let mut freshness = record_problem_freshness(
                runtime,
                scope.wallet,
                request.instrument.as_ref(),
                record_problem,
            );
            if let Some(freshness) = &mut freshness {
                freshness.native_entries_only = true;
                freshness.fills_account_wide = false;
            }
            batch.freshness = freshness.map(Box::new);
            return Ok(ExecutionReply::GetFills(v1::GetFillsResult {
                outcome: Some(v1::get_fills_result::Outcome::Batch(batch)),
            }));
        }
        let native_entries = match runtime.fact_store.native_execution_entries(request).await {
            Ok(entries) => entries,
            Err(error) if venue_batch.is_some() => {
                record_problem.get_or_insert(error.problem());
                Vec::new()
            }
            Err(error) => return Ok(failure_reply_for(call, error.refusal())),
        };
        if record_problem.is_none() {
            match runtime.fact_store.fills(request).await {
                Ok(fills) => {
                    return Ok(ExecutionReply::GetFills(v1::GetFillsResult {
                        outcome: Some(v1::get_fills_result::Outcome::Batch(v1::FillBatch {
                            account_scope: Some(scope.clone()),
                            fills,
                            native_entries,
                            native_entries_only: false,
                            freshness: runtime
                                .private
                                .freshness(
                                    scope.wallet,
                                    request.instrument.as_ref(),
                                    FactKind::Fill,
                                )
                                .ok()
                                .map(Box::new),
                            refused_rows: venue_batch
                                .map(|batch| batch.refused_rows)
                                .unwrap_or_default(),
                        })),
                    }));
                }
                Err(error) if venue_batch.is_some() => record_problem = Some(error.problem()),
                Err(error) => return Ok(failure_reply_for(call, error.refusal())),
            }
        }
        let mut batch = venue_batch.ok_or(ExecutionRuntimeError::Internal)?;
        tracing::warn!(
            problem = ?record_problem,
            "GetFills answered with the venue's batch because the record could not"
        );
        batch.freshness = record_problem_freshness(
            runtime,
            scope.wallet,
            request.instrument.as_ref(),
            record_problem,
        )
        .map(Box::new);
        Ok(ExecutionReply::GetFills(v1::GetFillsResult {
            outcome: Some(v1::get_fills_result::Outcome::Batch(batch)),
        }))
    }

    /// Answer a funding-income, external-transfer or borrow-interest read with
    /// the venue's own answer or the transport fact, recording every movement
    /// the venue returned. A record that cannot take them is logged; it never
    /// holds back the venue's answer.
    async fn answer_movement_history(
        &self,
        client: &ExiClient,
        runtime: &AccountRuntime,
        call: &ExecutionCall,
    ) -> Result<ExecutionReply, ExecutionRuntimeError> {
        let reply = match runtime
            .backend
            .execute(client.scope(), &runtime.account, call)
            .await
        {
            VenueExecutionOutcome::Definitive(reply) => *reply,
            outcome => return Ok(venue_answer(call, outcome)),
        };
        record_movements(runtime, call, &reply).await;
        Ok(reply)
    }

    pub(crate) async fn get_fills_window(
        &self,
        client: &ExiClient,
        mut request: v1::GetFillsWindowRequest,
        sender: &tokio::sync::mpsc::Sender<v1::FillsWindowItem>,
    ) -> Result<v1::FillsWindowItem, ExecutionRuntimeError> {
        request.validate_contract()?;
        let requested = request
            .account_scope
            .as_ref()
            .and_then(|scope| scope.account.as_ref())
            .ok_or(ExecutionRuntimeError::Internal)?;
        let runtime = match self.resolve_account(requested) {
            Ok(runtime) => runtime,
            Err(refusal) => {
                return Ok(fills_window_refusal(
                    refusal.failure(v1::ExecutionOperation::Fills),
                ));
            }
        };
        bind_scope_account(request.account_scope.as_mut(), &runtime.account);
        let account = &runtime.account;
        if !operation_enabled(
            &runtime,
            request
                .instrument
                .as_ref()
                .map(|instrument| instrument.market_type),
            v1::ExecutionOperation::Fills as i32,
        ) {
            return Ok(fills_window_refusal(unsupported_failure(
                v1::ExecutionOperation::Fills,
                "fills reads are not configured for this account and market",
            )));
        }
        if request
            .account_scope
            .as_ref()
            .is_some_and(|scope| !wallet_declared(account, scope.wallet))
        {
            return Ok(fills_window_refusal(unsupported_failure(
                v1::ExecutionOperation::Fills,
                "the venue does not serve this wallet",
            )));
        }
        let private = &runtime.private;
        let mut record_problem = None;
        let mut read_problem = None;
        let mut venue_refused_rows = Vec::new();
        let mut native_entries_only = request
            .instrument
            .as_ref()
            .is_some_and(native_entry_history);
        if request
            .context
            .as_ref()
            .is_some_and(|context| context.venue_fresh == Some(true))
        {
            let (observed, stop_problem, retention_problem, refused_rows, native_only) = runtime
                .backend
                .correct_named_fills(client.scope(), account, &request, |window| {
                    private.observe_fill_window(window)
                })
                .await;
            venue_refused_rows = refused_rows;
            native_entries_only |= native_only;
            read_problem = retention_problem;
            match stop_problem {
                Some(problem) if !observed => return Ok(fills_window_problem(problem)),
                Some(problem) => {
                    tracing::warn!(
                        problem = ?problem,
                        "a named fill window read stopped early; coverage does not advance"
                    );
                    record_problem = Some(problem);
                }
                None if venue_refused_rows
                    .iter()
                    .any(crate::private_service::refusal_holds_coverage) =>
                {
                    tracing::warn!(
                        "a named fill window has a refused row a later read may express; coverage does not advance"
                    );
                }
                None if native_entries_only => {}
                None => {
                    if !venue_refused_rows.is_empty() {
                        tracing::warn!(
                            rows = venue_refused_rows.len(),
                            "a named fill window refused rows the record will never express; coverage advances"
                        );
                    }
                    record_problem = record_named_coverage(&runtime, &request).await;
                }
            }
        }
        let wallet = request
            .account_scope
            .as_ref()
            .ok_or(ExecutionRuntimeError::Internal)?
            .wallet;
        let freshness =
            record_problem_freshness(&runtime, wallet, request.instrument.as_ref(), None)
                .ok_or(ExecutionRuntimeError::Internal)?;
        let mut batch = v1::FillsWindowBatch {
            account_scope: request.account_scope.clone(),
            instrument: request.instrument.clone(),
            start_time: request.start_time.clone(),
            end_time_exclusive: request.end_time_exclusive.clone(),
            freshness: Some(Box::new(freshness)),
            native_entries_only,
            refused_rows: venue_refused_rows,
            ..Default::default()
        };
        if !native_entries_only {
            let mut after = None;
            loop {
                let (fills, cursor) = match runtime
                    .fact_store
                    .fills_window_page(&request, after.as_ref())
                    .await
                {
                    Ok(page) => page,
                    Err(error) => return Ok(fills_window_refusal(error.refusal())),
                };
                if cursor.is_none() {
                    break;
                }
                after = cursor;
                batch.fills = fills;
                refuse_invalid_fills_window_rows(&mut batch);
                if sender.send(fills_window_chunk(&mut batch)).await.is_err() {
                    return Err(ExecutionRuntimeError::Internal);
                }
            }
        }
        let mut after = None;
        loop {
            let (entries, cursor) = match runtime
                .fact_store
                .native_execution_entries_window_page(&request, after.as_ref())
                .await
            {
                Ok(page) => page,
                Err(error) => return Ok(fills_window_refusal(error.refusal())),
            };
            if cursor.is_none() {
                break;
            }
            after = cursor;
            batch.native_entries = entries;
            refuse_invalid_fills_window_rows(&mut batch);
            if sender.send(fills_window_chunk(&mut batch)).await.is_err() {
                return Err(ExecutionRuntimeError::Internal);
            }
        }
        if !batch.refused_rows.is_empty()
            && sender.send(fills_window_chunk(&mut batch)).await.is_err()
        {
            return Err(ExecutionRuntimeError::Internal);
        }
        let mut freshness = record_problem_freshness(
            &runtime,
            wallet,
            request.instrument.as_ref(),
            record_problem,
        )
        .ok_or(ExecutionRuntimeError::Internal)?;
        freshness.native_entries_only = native_entries_only;
        if native_entries_only {
            freshness.fills_account_wide = false;
            freshness.gap = true;
        }
        match runtime.fact_store.fills_coverage(&request).await {
            Ok(Some((start, end))) => {
                let nanos = |time: &v1::Timestamp| timestamp_instant(Some(time)).ok().flatten();
                if request
                    .start_time
                    .as_ref()
                    .is_some_and(|time| nanos(time) < nanos(&start))
                    || request
                        .end_time_exclusive
                        .as_ref()
                        .is_some_and(|time| nanos(time) > nanos(&end))
                {
                    freshness.gap = true;
                }
                freshness.correction_start_time = Some(start);
                freshness.correction_end_time_exclusive = Some(end);
            }
            Ok(None) => {
                freshness.gap = true;
                freshness.correction_start_time = None;
                freshness.correction_end_time_exclusive = None;
            }
            Err(error) => return Ok(fills_window_refusal(error.refusal())),
        }
        Ok(v1::FillsWindowItem {
            item: Some(v1::fills_window_item::Item::Completion(
                v1::FillsWindowCompletion {
                    account_scope: request.account_scope,
                    instrument: request.instrument,
                    start_time: request.start_time,
                    end_time_exclusive: request.end_time_exclusive,
                    freshness: Some(Box::new(freshness)),
                    native_entries_only,
                    read_problem,
                },
            )),
        })
    }

    pub(crate) async fn get_funding_income(
        &self,
        client: &ExiClient,
        request: v1::GetFundingIncomeRequest,
        sender: &tokio::sync::mpsc::Sender<v1::FundingIncomeItem>,
    ) -> Result<v1::FundingIncomeItem, ExecutionRuntimeError> {
        let instrument = request.instrument.clone();
        let start_time = request.start_time.clone();
        let end_time_inclusive = request.end_time_inclusive.clone();
        let reply = self
            .execute(client, ExecutionCall::GetFundingIncome(request))
            .await?;
        let ExecutionReply::GetFundingIncome(result) = reply else {
            return Err(ExecutionRuntimeError::Internal);
        };
        match result.outcome {
            Some(v1::get_funding_income_result::Outcome::Failure(failure)) => {
                Ok(v1::FundingIncomeItem {
                    item: Some(v1::funding_income_item::Item::Failure(*failure)),
                })
            }
            Some(v1::get_funding_income_result::Outcome::Batch(batch)) => {
                let mut records = batch.records.into_iter();
                let mut refused_rows = batch.refused_rows;
                loop {
                    let records: Vec<_> = records.by_ref().take(1_000).collect();
                    if records.is_empty() && refused_rows.is_empty() {
                        break;
                    }
                    let item = v1::FundingIncomeItem {
                        item: Some(v1::funding_income_item::Item::Chunk(
                            v1::FundingIncomeChunk {
                                records,
                                refused_rows: std::mem::take(&mut refused_rows),
                            },
                        )),
                    };
                    if sender.send(item).await.is_err() {
                        return Err(ExecutionRuntimeError::Internal);
                    }
                }
                Ok(v1::FundingIncomeItem {
                    item: Some(v1::funding_income_item::Item::Completion(
                        v1::FundingIncomeCompletion {
                            account_scope: batch.account_scope,
                            instrument,
                            start_time,
                            end_time_inclusive,
                        },
                    )),
                })
            }
            None => Err(ExecutionRuntimeError::Internal),
        }
    }
}

impl SupervisedVenueAccount {
    #[must_use]
    pub fn new(
        execution: Arc<ExecutionRuntime>,
        venue: v1::ExiVenue,
        producer: v1::ProducerIdentity,
        policy: crate::SupervisorPolicy,
    ) -> Self {
        Self {
            execution,
            venue,
            producer,
            policy,
        }
    }
}

impl SupervisedWorker for SupervisedVenueAccount {
    fn run(&self, mut shutdown: watch::Receiver<bool>) -> WorkerFuture {
        let execution = Arc::clone(&self.execution);
        let venue = self.venue;
        let producer = self.producer.clone();
        let policy = self.policy;
        Box::pin(async move {
            let mut changed = execution.account_changes.subscribe();
            let mut started = BTreeSet::new();
            let mut workers = tokio::task::JoinSet::new();
            loop {
                if *shutdown.borrow() {
                    break;
                }
                changed.borrow_and_update();
                let slots: Vec<_> = execution
                    .accounts
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .iter()
                    .filter(|((served_venue, _), _)| *served_venue == venue as i32)
                    .map(|((_, uid), slot)| (uid.clone(), slot.clone()))
                    .collect();
                for (uid, slot) in slots {
                    if started.insert(uid.clone()) {
                        let worker = crate::WorkerSpec::new(
                            format!(
                                "private account {} {}",
                                exi_contract::venue_label(venue),
                                uid
                            ),
                            Arc::new(SupervisedAccountSlot {
                                execution: Arc::clone(&execution),
                                slot,
                                producer: producer.clone(),
                            }),
                        );
                        workers.spawn(crate::runtime::supervise_worker(
                            worker,
                            shutdown.clone(),
                            policy,
                        ));
                    }
                }
                tokio::select! {
                    _ = changed.changed() => {},
                    _ = shutdown.changed() => break,
                    joined = workers.join_next(), if !workers.is_empty() => {
                        if let Some(Err(error)) = joined {
                            tracing::error!(%error, "private account manager terminated unexpectedly");
                        }
                    }
                }
            }
            while let Some(joined) = workers.join_next().await {
                if let Err(error) = joined {
                    tracing::error!(%error, "private account manager failed while draining");
                }
            }
            Ok(())
        })
    }
}

impl SupervisedWorker for SupervisedAccountSlot {
    fn run(&self, mut shutdown: watch::Receiver<bool>) -> WorkerFuture {
        let execution = Arc::clone(&self.execution);
        let slot = self.slot.clone();
        let producer = self.producer.clone();
        Box::pin(async move {
            let mut installed = slot.subscribe();
            loop {
                let current = installed.borrow_and_update().clone();
                let Some(runtime) = current else {
                    tokio::select! {
                        _ = installed.changed() => continue,
                        _ = shutdown.changed() => return Ok(()),
                    }
                };
                let (stop, stopped) = watch::channel(false);
                let private_runtime = Arc::clone(&runtime);
                let run_producer = producer.clone();
                let mut private_run = tokio::spawn(async move {
                    private_runtime.private.run(run_producer, stopped).await
                });
                let replaced = tokio::select! {
                    joined = &mut private_run => {
                        execution.publish_sources_stopped(&runtime.account);
                        return private_run_failure(joined);
                    },
                    _ = installed.changed() => true,
                    _ = shutdown.changed() => false,
                };
                let _ = stop.send(true);
                let joined = private_run.await;
                if !replaced {
                    return private_run_failure(joined);
                }
                if let Err(failure) = private_run_failure(joined) {
                    tracing::warn!(
                        ?failure,
                        "a replaced private account stopped with a failure"
                    );
                }
                execution.publish_sources_stopped(&runtime.account);
            }
        })
    }
}

fn private_run_failure(
    joined: Result<Result<(), PrivateServiceError>, tokio::task::JoinError>,
) -> Result<(), WorkerFailure> {
    match joined {
        Ok(result) => result.map_err(|error| {
            tracing::warn!(error = %error, "EXI private account worker failed");
            WorkerFailure::Retryable(format!("private account worker failed: {error}"))
        }),
        Err(error) => {
            tracing::warn!(error = %error, "EXI private account task failed");
            Err(WorkerFailure::Retryable(format!(
                "private account task failed: {error}"
            )))
        }
    }
}

fn account_runtime(
    venue: &VenueConfig,
    rest_authority: &RestAuthority,
    execution_constraints: Arc<ExecutionConstraintRegistry>,
    fact_store: Arc<FactStore>,
    catalog: Arc<CatalogRegistry>,
    overflow_file: Arc<OverflowFile>,
) -> Result<AccountRuntime, ExecutionRuntimeError> {
    let account_config = venue
        .account
        .as_ref()
        .ok_or(ExecutionRuntimeError::MissingAccount)?;
    if venue.credentials.is_none() {
        return Err(ExecutionRuntimeError::MissingCredentials);
    }
    let account = account_config.account_identity(venue.venue);
    let operations_by_market = crate::venue::adapter_support(venue.venue)
        .execution_markets()
        .map(|market| {
            (
                market.market as i32,
                market
                    .operations
                    .iter()
                    .map(|operation| *operation as i32)
                    .collect(),
            )
        })
        .collect::<BTreeMap<i32, BTreeSet<i32>>>();
    if operations_by_market.is_empty() {
        return Err(ExecutionRuntimeError::MissingExecutionMarket);
    }
    let markets = operations_by_market
        .keys()
        .copied()
        .collect::<BTreeSet<_>>();
    let backend = Arc::new(crate::venue_execution::NativeVenueExecution::new(
        venue,
        rest_authority.clone(),
        execution_constraints,
        Arc::clone(&fact_store),
        catalog,
    )?);
    let private = PrivateAccountService::new(
        venue,
        account.clone(),
        Arc::clone(&backend),
        rest_authority.clone(),
        Arc::clone(&fact_store),
        overflow_file,
    )?;
    Ok(AccountRuntime {
        account,
        markets,
        operations_by_market,
        backend,
        fact_store,
        private,
    })
}

/// Names the resolved account in a request scope, so the answer and the record
/// carry its stable UID even when the request left the UID empty.
fn bind_scope_account(
    scope: Option<&mut v1::ExecutionAccountScope>,
    account: &v1::AccountIdentity,
) {
    if let Some(scope) = scope {
        scope.account = Some(account.clone());
    }
}

fn fills_window_refusal(failure: v1::OperationFailure) -> v1::FillsWindowItem {
    v1::FillsWindowItem {
        item: Some(v1::fills_window_item::Item::Failure(failure)),
    }
}

fn fills_window_problem(problem: v1::Problem) -> v1::FillsWindowItem {
    let failure = if problem.retry_disposition == v1::RetryDisposition::Terminal as i32 {
        terminal_failure(problem)
    } else {
        retryable_failure(problem)
    };
    fills_window_refusal(failure)
}

fn execution_constraints_failure(
    failure: v1::OperationFailure,
) -> v1::GetExecutionConstraintsResult {
    v1::GetExecutionConstraintsResult {
        outcome: Some(v1::get_execution_constraints_result::Outcome::Failure(
            Box::new(failure),
        )),
    }
}

/// Whether the venue declares the wallet (`VenueDeclaration.wallets`).
fn wallet_declared(account: &v1::AccountIdentity, wallet: i32) -> bool {
    v1::ExiVenue::try_from(account.venue).is_ok_and(|venue| {
        crate::venue::adapter_support(venue)
            .wallets
            .iter()
            .any(|declared| *declared as i32 == wallet)
    })
}

/// One order's failed cancel inside a cancel-all.
fn cancel_failure(failure: v1::OperationFailure) -> v1::CancelOrderResult {
    v1::CancelOrderResult {
        outcome: Some(v1::cancel_order_result::Outcome::Failure(failure)),
        record_problem: None,
        identity_reads: Vec::new(),
    }
}

/// The namespace cancel-all answer: the result of every cancel it sent, then
/// the row's own refusal for every picture row it could not express. A row EXI
/// cannot express was not cancelled and the answer says so beside the others.
fn cancel_all_answer(
    mut results: Vec<v1::CancelOrderResult>,
    refused_rows: Vec<v1::RowRefusal>,
    observed_at: v1::Timestamp,
    freshness: Option<Box<v1::AccountFreshness>>,
) -> v1::CancelAllOrdersResult {
    results.extend(refused_rows.into_iter().map(unexpressible_order_result));
    v1::CancelAllOrdersResult {
        outcome: Some(v1::cancel_all_orders_result::Outcome::Canceled(
            v1::CancelAllOrdersSuccess {
                results,
                venue_canceled_count: None,
                observed_at: Some(observed_at),
                freshness,
            },
        )),
    }
}

/// The cancelled terminal record a cancel-all's settling read answered with,
/// when the venue stated one. Any other answer leaves that cancel's refusal.
fn canceled_settlement(read: &v1::GetOrderResult) -> Option<&v1::OrderRecord> {
    let Some(v1::get_order_result::Outcome::Order(order)) = &read.outcome else {
        return None;
    };
    (order.state == v1::OrderState::Terminal as i32
        && order.terminal_reason == Some(v1::TerminalOrderReason::Canceled as i32))
    .then_some(order)
}

/// The venue's answer, or the transport fact when none arrived.
fn venue_answer(call: &ExecutionCall, outcome: VenueExecutionOutcome) -> ExecutionReply {
    match outcome {
        VenueExecutionOutcome::Definitive(reply) => *reply,
        VenueExecutionOutcome::RetryableNotApplied { failure, .. } => {
            failure_reply_for(call, *failure)
        }
        VenueExecutionOutcome::Unavailable { problem } => {
            failure_reply_for(call, retryable_failure(*problem))
        }
    }
}

/// A mutation names its consumer's namespace. A new client order id and a
/// client-id selector must start with one of that namespace's registered
/// prefixes on the venue. A cancel
/// by the venue's own order id is sent without a prior read.
fn namespace_refusal(
    runtime: &AccountRuntime,
    call: &ExecutionCall,
) -> Result<Option<v1::OperationFailure>, ExecutionRuntimeError> {
    let Some(mutation) = call.mutation() else {
        return Ok(None);
    };
    let namespace = mutation
        .namespace
        .as_deref()
        .ok_or(ExecutionRuntimeError::Internal)?;
    for (_, id) in runtime.backend.carried_client_order_ids(call) {
        if runtime
            .fact_store
            .namespaces()
            .owner(runtime.account.venue, id)
            != namespace
        {
            return Ok(Some(terminal_failure(invalid_problem(
                "the client order identity belongs to another namespace",
            ))));
        }
    }
    Ok(None)
}

fn native_entry_history(instrument: &v1::InstrumentIdentity) -> bool {
    exi_contract::native_execution_entries_only(
        v1::ExiVenue::try_from(instrument.venue).unwrap_or_default(),
        v1::MarketType::try_from(instrument.market_type).unwrap_or_default(),
    )
}

/// The account freshness that tells a consumer the record is unavailable
/// beside a venue answer.
fn record_problem_freshness(
    runtime: &AccountRuntime,
    wallet: i32,
    instrument: Option<&v1::InstrumentIdentity>,
    record_problem: Option<v1::Problem>,
) -> Option<v1::AccountFreshness> {
    let mut freshness = match runtime
        .private
        .freshness(wallet, instrument, FactKind::Fill)
    {
        Ok(freshness) => freshness,
        // No source reports this scope, so nothing proves it continuous.
        Err(_) => v1::AccountFreshness {
            last_observed_at: Some(producer_timestamp_now().ok()?),
            gap: true,
            ..Default::default()
        },
    };
    freshness.record_problem = record_problem;
    Some(freshness)
}

/// Record every movement a venue history read returned. A movement the record
/// cannot take is that movement's problem: each is logged, and the others are
/// still recorded.
async fn record_movements(runtime: &AccountRuntime, call: &ExecutionCall, reply: &ExecutionReply) {
    let observed_at = match producer_timestamp_now() {
        Ok(observed_at) => observed_at,
        Err(error) => {
            tracing::warn!(error = %error, "EXI could not time the movements it read");
            return;
        }
    };
    let store = &runtime.fact_store;
    let mut failures = Vec::new();
    match (call, reply) {
        (ExecutionCall::GetFundingIncome(request), ExecutionReply::GetFundingIncome(result)) => {
            let (Some(scope), Some(v1::get_funding_income_result::Outcome::Batch(batch))) =
                (request.account_scope.as_ref(), result.outcome.as_ref())
            else {
                return;
            };
            for record in &batch.records {
                if let Err(error) = store
                    .upsert_funding_income(scope, record, &observed_at)
                    .await
                {
                    failures.push(error.problem());
                }
            }
        }
        (ExecutionCall::GetExternalTransfers(_), ExecutionReply::GetExternalTransfers(result)) => {
            let Some(v1::get_external_transfers_result::Outcome::Batch(batch)) =
                result.outcome.as_ref()
            else {
                return;
            };
            for record in &batch.transfers {
                if let Err(error) = store.upsert_external_transfer(record, &observed_at).await {
                    failures.push(error.problem());
                }
            }
        }
        (ExecutionCall::GetBorrowInterest(request), ExecutionReply::GetBorrowInterest(result)) => {
            let (Some(scope), Some(v1::get_borrow_interest_result::Outcome::Batch(batch))) =
                (request.account_scope.as_ref(), result.outcome.as_ref())
            else {
                return;
            };
            for record in &batch.records {
                if let Err(error) = store
                    .upsert_borrow_interest(scope, &request.asset, record, &observed_at)
                    .await
                {
                    failures.push(error.problem());
                }
            }
        }
        _ => {}
    }
    for problem in failures {
        tracing::warn!(
            operation = ?call.operation(),
            problem = ?problem,
            "EXI could not record a movement a venue history read returned"
        );
    }
}

/// Record that the fills of a completely read named window are in the record,
/// up to the time EXI observed the read: a window that ends later is covered
/// only to that time. Coverage never advances past a fill of the instrument
/// the record refused; the answer's freshness names that fill.
async fn record_named_coverage(
    runtime: &AccountRuntime,
    request: &v1::GetFillsWindowRequest,
) -> Option<v1::Problem> {
    let (Some(scope), Some(instrument), Some(start), Some(end)) = (
        request.account_scope.as_ref(),
        request.instrument.as_ref(),
        request.start_time.as_ref(),
        request.end_time_exclusive.as_ref(),
    ) else {
        return Some(dependency_problem("named fill window lacks its bounds"));
    };
    let observed_at = match producer_timestamp_now() {
        Ok(observed_at) => observed_at,
        Err(error) => return Some(dependency_problem(&error.to_string())),
    };
    let nanos = |time: &v1::Timestamp| timestamp_instant(Some(time)).ok().flatten();
    let covered_end = if nanos(&observed_at) < nanos(end) {
        &observed_at
    } else {
        end
    };
    if nanos(covered_end) <= nanos(start) {
        return None;
    }
    let recorded = runtime
        .private
        .freshness(scope.wallet, Some(instrument), FactKind::Fill)
        .is_ok_and(|freshness| freshness.record_problem.is_none());
    if !recorded {
        return None;
    }
    let selection = CorrectionInstrument {
        scope: scope.clone(),
        instrument: instrument.clone(),
    };
    runtime
        .fact_store
        .record_correction(&selection, start, covered_end, &observed_at)
        .await
        .err()
        .map(|error| error.problem())
}

fn fills_window_chunk(batch: &mut v1::FillsWindowBatch) -> v1::FillsWindowItem {
    v1::FillsWindowItem {
        item: Some(v1::fills_window_item::Item::Chunk(v1::FillsWindowChunk {
            fills: std::mem::take(&mut batch.fills),
            native_entries: std::mem::take(&mut batch.native_entries),
            refused_rows: std::mem::take(&mut batch.refused_rows),
        })),
    }
}

/// Keep every venue row EXI can express; a row it read but cannot express
/// under the contract is listed with its reason and logged. Every
/// venue reply passes here, whether it answers a call or feeds a correction.
/// A transfer read that names assets is answered with those assets' records
/// only, whether or not the venue filters by asset itself.
pub(crate) fn keep_requested_assets(call: &ExecutionCall, reply: &mut ExecutionReply) {
    let (
        ExecutionCall::GetExternalTransfers(request),
        ExecutionReply::GetExternalTransfers(result),
    ) = (call, reply)
    else {
        return;
    };
    if request.assets.is_empty() {
        return;
    }
    if let Some(v1::get_external_transfers_result::Outcome::Batch(batch)) = &mut result.outcome {
        batch
            .transfers
            .retain(|transfer| request.assets.contains(&transfer.asset));
    }
}

pub(crate) fn refuse_invalid_rows(reply: &mut ExecutionReply) {
    match reply {
        ExecutionReply::GetOpenOrders(result) => {
            if let Some(v1::get_open_orders_result::Outcome::Batch(batch)) = &mut result.outcome {
                let orders = std::mem::take(&mut batch.orders);
                let header = batch.clone();
                batch.orders = keep_valid_rows(orders, &mut batch.refused_rows, |rows| {
                    exi_contract::validate_open_order_batch(&v1::OrderRecordBatch {
                        orders: rows.to_vec(),
                        ..header.clone()
                    })
                });
            }
        }
        ExecutionReply::GetAccountSnapshot(result) => {
            if let Some(v1::get_account_snapshot_result::Outcome::Snapshot(snapshot)) =
                &mut result.outcome
            {
                refuse_invalid_snapshot_rows(snapshot);
            }
        }
        ExecutionReply::GetBalances(result) => {
            if let Some(v1::get_balances_result::Outcome::Batch(batch)) = &mut result.outcome {
                let balances = std::mem::take(&mut batch.balances);
                let header = batch.clone();
                batch.balances = keep_valid_rows(balances, &mut batch.refused_rows, |rows| {
                    v1::BalanceBatch {
                        balances: rows.to_vec(),
                        ..header.clone()
                    }
                    .validate_contract()
                });
            }
        }
        ExecutionReply::GetPositions(result) => {
            if let Some(v1::get_positions_result::Outcome::Batch(batch)) = &mut result.outcome {
                let positions = std::mem::take(&mut batch.positions);
                let header = batch.clone();
                batch.positions = keep_valid_rows(positions, &mut batch.refused_rows, |rows| {
                    v1::PositionBatch {
                        positions: rows.to_vec(),
                        ..header.clone()
                    }
                    .validate_contract()
                });
            }
        }
        ExecutionReply::GetFills(result) => {
            if let Some(v1::get_fills_result::Outcome::Batch(batch)) = &mut result.outcome {
                let native_entries = std::mem::take(&mut batch.native_entries);
                let fills = std::mem::take(&mut batch.fills);
                let header = batch.clone();
                batch.native_entries =
                    keep_valid_rows(native_entries, &mut batch.refused_rows, |rows| {
                        v1::FillBatch {
                            native_entries: rows.to_vec(),
                            ..header.clone()
                        }
                        .validate_contract()
                    });
                batch.fills = keep_valid_rows(fills, &mut batch.refused_rows, |rows| {
                    v1::FillBatch {
                        fills: rows.to_vec(),
                        ..header.clone()
                    }
                    .validate_contract()
                });
            }
        }
        ExecutionReply::GetFundingIncome(result) => {
            if let Some(v1::get_funding_income_result::Outcome::Batch(batch)) = &mut result.outcome
            {
                let records = std::mem::take(&mut batch.records);
                let header = batch.clone();
                batch.records = keep_valid_rows(records, &mut batch.refused_rows, |rows| {
                    v1::FundingIncomeBatch {
                        records: rows.to_vec(),
                        ..header.clone()
                    }
                    .validate_contract()
                });
            }
        }
        ExecutionReply::GetExternalTransfers(result) => {
            if let Some(v1::get_external_transfers_result::Outcome::Batch(batch)) =
                &mut result.outcome
            {
                let transfers = std::mem::take(&mut batch.transfers);
                let header = batch.clone();
                batch.transfers = keep_valid_rows(transfers, &mut batch.refused_rows, |rows| {
                    v1::ExternalTransferBatch {
                        transfers: rows.to_vec(),
                        ..header.clone()
                    }
                    .validate_contract()
                });
            }
        }
        ExecutionReply::GetBorrowInterest(result) => {
            if let Some(v1::get_borrow_interest_result::Outcome::Batch(batch)) = &mut result.outcome
            {
                let records = std::mem::take(&mut batch.records);
                let header = batch.clone();
                batch.records = keep_valid_rows(records, &mut batch.refused_rows, |rows| {
                    v1::BorrowInterestBatch {
                        records: rows.to_vec(),
                        ..header.clone()
                    }
                    .validate_contract()
                });
            }
        }
        _ => {}
    }
}

/// A wallet's balance answer carries the refused rows that concern the wallet's
/// own values. A refused position row states an instrument, so the position
/// read carries it; it does not make the balance read incomplete.
fn balance_refused_rows(refused_rows: &[v1::RowRefusal]) -> Vec<v1::RowRefusal> {
    refused_rows
        .iter()
        .filter(|row| row.instrument.is_none())
        .cloned()
        .collect()
}

fn refuse_invalid_snapshot_rows(snapshot: &mut v1::AccountSnapshot) {
    let balances = std::mem::take(&mut snapshot.balances);
    let positions = std::mem::take(&mut snapshot.positions);
    let header = snapshot.clone();
    let mut refused = std::mem::take(&mut snapshot.refused_rows);
    let balances = keep_valid_rows(balances, &mut refused, |rows| {
        v1::AccountSnapshot {
            balances: rows.to_vec(),
            ..header.clone()
        }
        .validate_contract()
    });
    let positions = keep_valid_rows(positions, &mut refused, |rows| {
        v1::AccountSnapshot {
            balances: balances.clone(),
            positions: rows.to_vec(),
            ..header.clone()
        }
        .validate_contract()
    });
    snapshot.balances = balances;
    snapshot.positions = positions;
    snapshot.refused_rows = refused;
}

fn refuse_invalid_fills_window_rows(batch: &mut v1::FillsWindowBatch) {
    let native_entries = std::mem::take(&mut batch.native_entries);
    let fills = std::mem::take(&mut batch.fills);
    let header = batch.clone();
    batch.native_entries = keep_valid_rows(native_entries, &mut batch.refused_rows, |rows| {
        v1::FillsWindowBatch {
            native_entries: rows.to_vec(),
            ..header.clone()
        }
        .validate_contract()
    });
    batch.fills = keep_valid_rows(fills, &mut batch.refused_rows, |rows| {
        v1::FillsWindowBatch {
            fills: rows.to_vec(),
            ..header.clone()
        }
        .validate_contract()
    });
}

/// Keep the rows the batch can carry. When the whole batch is valid nothing
/// changes; a batch that is invalid without any row is left for the response
/// check to report.
/// The instrument a refused row states, when its record type carries one.
/// A row without an instrument stays charged to every read of its wallet.
trait RowInstrument {
    fn row_instrument(&self) -> Option<&v1::InstrumentIdentity>;
}

impl RowInstrument for v1::OrderRecord {
    fn row_instrument(&self) -> Option<&v1::InstrumentIdentity> {
        self.order.as_ref()?.instrument.as_ref()
    }
}

impl RowInstrument for v1::PositionRecord {
    fn row_instrument(&self) -> Option<&v1::InstrumentIdentity> {
        self.instrument.as_ref()
    }
}

impl RowInstrument for v1::FillRecord {
    fn row_instrument(&self) -> Option<&v1::InstrumentIdentity> {
        self.instrument.as_ref()
    }
}

impl RowInstrument for v1::NativeExecutionEntry {
    fn row_instrument(&self) -> Option<&v1::InstrumentIdentity> {
        self.instrument.as_ref()
    }
}

impl RowInstrument for v1::FundingIncomeRecord {
    fn row_instrument(&self) -> Option<&v1::InstrumentIdentity> {
        self.instrument.as_ref()
    }
}

impl RowInstrument for v1::BalanceRecord {
    fn row_instrument(&self) -> Option<&v1::InstrumentIdentity> {
        None
    }
}

impl RowInstrument for v1::ExternalTransferRecord {
    fn row_instrument(&self) -> Option<&v1::InstrumentIdentity> {
        None
    }
}

impl RowInstrument for v1::BorrowInterestRecord {
    fn row_instrument(&self) -> Option<&v1::InstrumentIdentity> {
        None
    }
}

fn keep_valid_rows<T>(
    rows: Vec<T>,
    refused: &mut Vec<v1::RowRefusal>,
    batch_valid: impl Fn(&[T]) -> Result<(), ContractValidationError>,
) -> Vec<T>
where
    T: ValidateContract + Clone + std::fmt::Debug + RowInstrument,
{
    if batch_valid(&rows).is_ok() || batch_valid(&[]).is_err() {
        return rows;
    }
    let mut kept = Vec::with_capacity(rows.len());
    for row in rows {
        if let Err(error) = row.validate_contract() {
            refused.push(row_refusal(&row, &error));
        } else {
            kept.push(row);
        }
    }
    if batch_valid(&kept).is_ok() {
        return kept;
    }
    // A rule across rows, such as a repeated identity, refuses the later row.
    let mut accepted: Vec<T> = Vec::with_capacity(kept.len());
    for row in kept {
        accepted.push(row);
        if let Err(error) = batch_valid(&accepted) {
            let row = accepted.pop().expect("the row was just added");
            refused.push(row_refusal(&row, &error));
        }
    }
    accepted
}

fn row_refusal<T: std::fmt::Debug + RowInstrument>(
    row: &T,
    error: &ContractValidationError,
) -> v1::RowRefusal {
    exi_venues::venue::dispatch::naming_instrument(
        exi_venues::venue::dispatch::row_refusal(format!("{row:?}"), &error.to_string()),
        row.row_instrument(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn producer_time() -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: 1_767_225_600_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        }
    }

    fn scope() -> v1::ExecutionAccountScope {
        v1::ExecutionAccountScope {
            account: Some(v1::AccountIdentity {
                venue: v1::ExiVenue::Binance as i32,
                account_uid: "cancel-all-refusal".into(),
            }),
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

    fn submitted() -> v1::CancelOrderResult {
        v1::CancelOrderResult {
            outcome: Some(v1::cancel_order_result::Outcome::Submitted(Box::new(
                v1::CancelSubmissionAcknowledgement {
                    order: Some(v1::OrderSelector {
                        account_scope: Some(scope()),
                        instrument: Some(instrument()),
                        order_id: Some(v1::order_selector::OrderId::ExchangeOrderId("71".into())),
                    }),
                    venue_status: None,
                    observed_at: Some(producer_time()),
                    source_time: None,
                },
            ))),
            record_problem: None,
            identity_reads: Vec::new(),
        }
    }

    fn picture_row_refusal() -> v1::RowRefusal {
        v1::RowRefusal {
            row: r#"{"orderId":72,"type":"STOP_LOSS"}"#.into(),
            instrument: None,
            problem: Some(v1::Problem {
                error_id: exi_venues::venue::dispatch::ROW_REFUSAL_ERROR_ID,
                category: v1::ProblemCategory::Contract as i32,
                title: "venue row cannot be expressed in the contract".into(),
                detail: "Missing(execution.orderData)".into(),
                retry_disposition: v1::RetryDisposition::Terminal as i32,
                ..Default::default()
            }),
        }
    }

    // Rule: a refused position row states an instrument, so the position read
    // carries it while the wallet's balance read stays complete; a refused row
    // that states no instrument still reaches the balance read. Module/
    // interface: `balance_refused_rows`. Control: the same rows on positions
    // and the account snapshot, which carry every refusal.
    #[test]
    fn a_refused_position_row_does_not_make_the_balance_read_incomplete() {
        let position = picture_row_refusal();
        let wallet = v1::RowRefusal {
            row: r#"{"asset":"USDT"}"#.into(),
            instrument: None,
            ..position.clone()
        };
        let mut tagged = position.clone();
        tagged.instrument = Some(instrument());
        let carried = balance_refused_rows(&[tagged.clone(), wallet.clone()]);
        assert!(
            carried.iter().all(|row| row.instrument.is_none()),
            "the balance answer carries the wallet's own refusals only"
        );
        assert_eq!(carried.len(), 1, "the position refusal stays off balances");
        assert_eq!(
            balance_refused_rows(&[wallet.clone()]),
            vec![wallet],
            "a refusal that states no instrument still makes the balance read incomplete"
        );
    }

    // Rule: a batch answer carries every row EXI can express, and a row it
    // cannot express is refused on its own beside the others (governance
    // Scope). Module/interface: `cancel_all_answer` over one sent cancel and
    // one picture row the namespace cancel-all could not express. Control:
    // the same answer without that row carries only the sent cancel.
    #[test]
    fn a_namespace_cancel_all_answers_a_refused_picture_row_beside_its_orders() {
        let answer = cancel_all_answer(
            vec![submitted()],
            vec![picture_row_refusal()],
            producer_time(),
            None,
        );
        answer
            .validate_contract()
            .expect("the cancel-all answer satisfies the contract");
        let Some(v1::cancel_all_orders_result::Outcome::Canceled(success)) = &answer.outcome else {
            panic!("the cancellation answer is the command's success");
        };
        assert_eq!(success.results.len(), 2, "one sent cancel and one refusal");
        let Some(v1::cancel_order_result::Outcome::Failure(failure)) = &success.results[1].outcome
        else {
            panic!("the picture row is answered as its own failure");
        };
        let Some(v1::operation_failure::Failure::Terminal(terminal)) = &failure.failure else {
            panic!("a shape the contract cannot express answers terminal");
        };
        let problem = terminal.problem.as_ref().expect("a terminal problem");
        assert_eq!(
            (
                problem.error_id,
                problem.category,
                problem.retry_disposition
            ),
            (
                exi_venues::venue::dispatch::ROW_REFUSAL_ERROR_ID,
                v1::ProblemCategory::Contract as i32,
                v1::RetryDisposition::Terminal as i32
            ),
            "the row keeps the refusal it was recorded with"
        );
        assert!(
            problem.detail.contains("72")
                && problem.detail.contains("Missing(execution.orderData)")
                && problem.detail.contains("sent no cancel"),
            "the answer names the row, its reason and that no cancel was sent: {}",
            problem.detail
        );

        let without_refusal =
            cancel_all_answer(vec![submitted()], Vec::new(), producer_time(), None);
        without_refusal
            .validate_contract()
            .expect("the answer without a refusal satisfies the contract");
        let Some(v1::cancel_all_orders_result::Outcome::Canceled(success)) =
            &without_refusal.outcome
        else {
            panic!("the cancellation answer is the command's success");
        };
        assert_eq!(
            success.results.len(),
            1,
            "an answer with no refused row carries only the sent cancel"
        );
    }
}
