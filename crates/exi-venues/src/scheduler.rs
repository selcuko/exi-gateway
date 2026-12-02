use crate::config_types::RestShare;
use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};
use std::collections::{HashMap, HashSet};
use std::net::IpAddr;
use thiserror::Error;

const SAFETY_CLASS_COUNT: usize = 4;
const RESERVATION_CLASS_COUNT: usize = SAFETY_CLASS_COUNT + 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RestWorkClass {
    PrivateSessionMaintenance,
    ClockCorrectness,
    CancelRiskReduction,
    Reconciliation,
    RiskIncreasingEntry,
    PublicSupplement,
    HistoricalBackfill,
    TradingMarketData,
}

impl RestWorkClass {
    const fn reservation_index(self) -> Option<usize> {
        match self {
            Self::PrivateSessionMaintenance => Some(0),
            Self::ClockCorrectness => Some(1),
            Self::CancelRiskReduction => Some(2),
            Self::Reconciliation => Some(3),
            Self::TradingMarketData => Some(SAFETY_CLASS_COUNT),
            Self::RiskIncreasingEntry => None,
            Self::PublicSupplement | Self::HistoricalBackfill => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SafetyReservations {
    pub private_session: u32,
    pub clock_correctness: u32,
    pub cancel_risk_reduction: u32,
    pub reconciliation: u32,
}

impl Default for SafetyReservations {
    fn default() -> Self {
        Self {
            private_session: 1,
            clock_correctness: 1,
            cancel_risk_reduction: 1,
            reconciliation: 1,
        }
    }
}

impl SafetyReservations {
    pub const NONE: Self = Self {
        private_session: 0,
        clock_correctness: 0,
        cancel_risk_reduction: 0,
        reconciliation: 0,
    };

    const fn as_array(self) -> [u32; SAFETY_CLASS_COUNT] {
        [
            self.private_session,
            self.clock_correctness,
            self.cancel_risk_reduction,
            self.reconciliation,
        ]
    }

    fn total(self) -> Option<u32> {
        self.as_array()
            .into_iter()
            .try_fold(0_u32, u32::checked_add)
    }

    const fn all_safety_classes_reserved(self) -> bool {
        self.private_session > 0
            && self.clock_correctness > 0
            && self.cancel_risk_reduction > 0
            && self.reconciliation > 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetMode {
    Concurrent,
    VenueWindow,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum BudgetKey {
    Venue(v1::ExiVenue),
    Ip {
        venue: v1::ExiVenue,
        egress_ip: IpAddr,
    },
    Uid {
        venue: v1::ExiVenue,
        venue_uid: String,
    },
    Account {
        venue: v1::ExiVenue,
        account_uid: String,
    },
    Endpoint {
        venue: v1::ExiVenue,
        endpoint_bucket: String,
    },
}

impl BudgetKey {
    const fn venue(&self) -> v1::ExiVenue {
        match self {
            Self::Venue(venue)
            | Self::Ip { venue, .. }
            | Self::Uid { venue, .. }
            | Self::Account { venue, .. }
            | Self::Endpoint { venue, .. } => *venue,
        }
    }

    const fn requires_safety_reservation(&self) -> bool {
        true
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BudgetDefinition {
    key: BudgetKey,
    capacity: u32,
    mode: BudgetMode,
    reservations: SafetyReservations,
}

impl BudgetDefinition {
    pub fn new(
        key: BudgetKey,
        capacity: u32,
        mode: BudgetMode,
        reservations: SafetyReservations,
    ) -> Result<Self, SchedulerConfigError> {
        validate_venue(key.venue())?;
        validate_budget_key(&key)?;
        if capacity == 0 {
            return Err(SchedulerConfigError::ZeroBudgetCapacity);
        }
        let reserved = reservations
            .total()
            .ok_or(SchedulerConfigError::BudgetReservationOverflow)?;
        if reserved > capacity {
            return Err(SchedulerConfigError::ReservationsExceedCapacity);
        }
        if key.requires_safety_reservation() && !reservations.all_safety_classes_reserved() {
            return Err(SchedulerConfigError::MissingSafetyReservation);
        }
        Ok(Self {
            key,
            capacity,
            mode,
            reservations,
        })
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchedulerConfigError {
    #[error("budget capacity must be nonzero")]
    ZeroBudgetCapacity,
    #[error("budget reservation sum overflowed")]
    BudgetReservationOverflow,
    #[error("budget reservations exceed total capacity")]
    ReservationsExceedCapacity,
    #[error("every scheduler budget must reserve every safety class")]
    MissingSafetyReservation,
    #[error("scheduler budget keys must be unique")]
    DuplicateBudget,
    #[error("scheduler must configure at least one budget")]
    MissingBudgets,
    #[error("budget key contains an invalid value: {0}")]
    InvalidBudgetKey(&'static str),
    #[error("scheduler venue is unspecified")]
    UnspecifiedVenue,
}

#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    budgets: Vec<BudgetDefinition>,
    share: RestShare,
}

impl SchedulerConfig {
    /// Budgets that spend the default share, [`RestShare::default`].
    pub fn new(budgets: Vec<BudgetDefinition>) -> Result<Self, SchedulerConfigError> {
        if budgets.is_empty() {
            return Err(SchedulerConfigError::MissingBudgets);
        }
        let mut keys = HashSet::with_capacity(budgets.len());
        for definition in &budgets {
            if !keys.insert(definition.key.clone()) {
                return Err(SchedulerConfigError::DuplicateBudget);
            }
        }
        Ok(Self {
            budgets,
            share: RestShare::default(),
        })
    }

    #[must_use]
    pub fn with_share(mut self, share: RestShare) -> Self {
        self.share = share;
        self
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RequestScope {
    venue: v1::ExiVenue,
    egress_ip: IpAddr,
    venue_uid: Option<String>,
    account: Option<v1::AccountIdentity>,
    endpoint_bucket: String,
}

impl RequestScope {
    pub fn new(
        venue: v1::ExiVenue,
        egress_ip: IpAddr,
        venue_uid: Option<String>,
        account: Option<v1::AccountIdentity>,
        endpoint_bucket: impl Into<String>,
    ) -> Result<Self, SchedulerRequestError> {
        validate_venue_request(venue)?;
        if let Some(uid) = &venue_uid {
            require_trimmed("venue_uid", uid)?;
        }
        if let Some(account) = &account {
            account.validate_contract()?;
            if account.venue != venue as i32 {
                return Err(SchedulerRequestError::AccountVenueMismatch);
            }
        }
        let endpoint_bucket = endpoint_bucket.into();
        require_trimmed("endpoint_bucket", &endpoint_bucket)?;
        Ok(Self {
            venue,
            egress_ip,
            venue_uid,
            account,
            endpoint_bucket,
        })
    }

    #[must_use]
    pub const fn venue(&self) -> v1::ExiVenue {
        self.venue
    }

    #[must_use]
    pub const fn egress_ip(&self) -> IpAddr {
        self.egress_ip
    }

    #[must_use]
    pub fn venue_uid(&self) -> Option<&str> {
        self.venue_uid.as_deref()
    }

    #[must_use]
    pub const fn account(&self) -> Option<&v1::AccountIdentity> {
        self.account.as_ref()
    }

    #[must_use]
    pub fn endpoint_bucket(&self) -> &str {
        &self.endpoint_bucket
    }

    fn charges(&self, costs: RequestBudgetCosts) -> Vec<BudgetCharge> {
        let mut charges = Vec::with_capacity(5);
        charges.push(BudgetCharge {
            key: BudgetKey::Venue(self.venue),
            cost: costs.venue,
        });
        charges.push(BudgetCharge {
            key: BudgetKey::Ip {
                venue: self.venue,
                egress_ip: self.egress_ip,
            },
            cost: costs.ip,
        });
        if let (Some(venue_uid), Some(cost)) = (&self.venue_uid, costs.uid) {
            charges.push(BudgetCharge {
                key: BudgetKey::Uid {
                    venue: self.venue,
                    venue_uid: venue_uid.clone(),
                },
                cost,
            });
        }
        if let (Some(account), Some(cost)) = (&self.account, costs.account) {
            charges.push(BudgetCharge {
                key: BudgetKey::Account {
                    venue: self.venue,
                    account_uid: account.account_uid.clone(),
                },
                cost,
            });
        }
        charges.push(BudgetCharge {
            key: BudgetKey::Endpoint {
                venue: self.venue,
                endpoint_bucket: self.endpoint_bucket.clone(),
            },
            cost: costs.endpoint,
        });
        charges
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestBudgetCosts {
    pub venue: u32,
    pub ip: u32,
    pub uid: Option<u32>,
    pub account: Option<u32>,
    pub endpoint: u32,
}

impl RequestBudgetCosts {
    /// A zero cost is a request the venue states it does not count against
    /// that limit.
    #[must_use]
    pub const fn new(
        venue: u32,
        ip: u32,
        uid: Option<u32>,
        account: Option<u32>,
        endpoint: u32,
    ) -> Self {
        Self {
            venue,
            ip,
            uid,
            account,
            endpoint,
        }
    }
}

#[derive(Debug, Error)]
pub enum SchedulerRequestError {
    #[error("invalid account contract: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("scheduler venue is unspecified")]
    UnspecifiedVenue,
    #[error("account identity venue does not match request venue")]
    AccountVenueMismatch,
    #[error("request UID cost and UID scope must either both be present or both be absent")]
    UidCostScopeMismatch,
    #[error(
        "request account cost and account scope must either both be present or both be absent"
    )]
    AccountCostScopeMismatch,
    #[error("request ID must be nonempty and whitespace-trimmed")]
    InvalidRequestId,
    #[error("request scope contains an invalid value: {0}")]
    InvalidScope(&'static str),
}

#[derive(Debug)]
pub struct ScheduledRequest<T> {
    request_id: String,
    client_id: String,
    class: RestWorkClass,
    scope: RequestScope,
    charges: Vec<BudgetCharge>,
    work: T,
}

impl<T> ScheduledRequest<T> {
    pub fn new(
        request_id: impl Into<String>,
        client_id: &str,
        class: RestWorkClass,
        scope: RequestScope,
        costs: RequestBudgetCosts,
        work: T,
    ) -> Result<Self, SchedulerRequestError> {
        let request_id = request_id.into();
        if request_id.is_empty() || request_id.trim() != request_id {
            return Err(SchedulerRequestError::InvalidRequestId);
        }
        if scope.venue_uid.is_some() != costs.uid.is_some() {
            return Err(SchedulerRequestError::UidCostScopeMismatch);
        }
        if scope.account.is_some() != costs.account.is_some() {
            return Err(SchedulerRequestError::AccountCostScopeMismatch);
        }
        let charges = scope.charges(costs);
        Ok(Self {
            request_id,
            client_id: crate::client_id::normalize_client_id(client_id).to_owned(),
            class,
            scope,
            charges,
            work,
        })
    }

    #[must_use]
    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    #[must_use]
    pub const fn class(&self) -> RestWorkClass {
        self.class
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BudgetCharge {
    key: BudgetKey,
    cost: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionRejectionReason {
    DuplicateRequestId,
    UnknownBudget(BudgetKey),
    BudgetExhausted(BudgetKey),
    DispatchIdExhausted,
}

#[derive(Debug)]
pub struct AdmissionRejection<T> {
    pub reason: AdmissionRejectionReason,
    pub request: ScheduledRequest<T>,
}

#[derive(Debug)]
pub struct DispatchedRequest<T> {
    pub dispatch_id: u64,
    pub request_id: String,
    pub client_id: String,
    pub class: RestWorkClass,
    pub scope: RequestScope,
    pub work: T,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BudgetWindowSnapshot {
    pub key: BudgetKey,
    pub capacity: u32,
    pub used: u32,
    pub reserved: u32,
    /// The venue's own count, while EXI has sent nothing since that it charges.
    pub venue_used: Option<u64>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchedulerError {
    #[error("unknown dispatch ID {0}")]
    UnknownDispatch(u64),
    #[error("unknown budget key")]
    UnknownBudget,
    #[error("only venue-window budgets can be refilled")]
    BudgetIsNotVenueWindow,
}

#[derive(Debug)]
struct BudgetState {
    own_used: u64,
    history_capacity: u32,
    trading_active: bool,
    mode: BudgetMode,
    shared_capacity: u32,
    shared_available: u32,
    reserved_capacity: [u32; RESERVATION_CLASS_COUNT],
    reserved_available: [u32; RESERVATION_CLASS_COUNT],
    venue_used: Option<u64>,
}

impl BudgetState {
    fn from_definition(definition: &BudgetDefinition, share: RestShare) -> Self {
        let headroom = share.trading_headroom_divisor.get();
        let mut reserved_capacity = [0; RESERVATION_CLASS_COUNT];
        reserved_capacity[..SAFETY_CLASS_COUNT]
            .copy_from_slice(&definition.reservations.as_array());
        let reserved_total = definition
            .reservations
            .total()
            .expect("validated reservation total cannot overflow");
        let public_capacity = definition.capacity - reserved_total;
        let trading_capacity = if matches!(
            definition.key,
            BudgetKey::Venue(_) | BudgetKey::Ip { .. } | BudgetKey::Endpoint { .. }
        ) {
            public_capacity / headroom
        } else {
            0
        };
        reserved_capacity[SAFETY_CLASS_COUNT] = trading_capacity;
        let shared_capacity = public_capacity - trading_capacity;
        let process_share = definition.capacity / share.ip_share_divisor.get();
        Self {
            own_used: 0,
            history_capacity: process_share - process_share / headroom,
            trading_active: false,
            mode: definition.mode,
            shared_capacity,
            shared_available: shared_capacity,
            reserved_capacity,
            reserved_available: reserved_capacity,
            venue_used: None,
        }
    }

    fn plan(&self, class: RestWorkClass, cost: u32) -> Option<TokenAllocation> {
        if class == RestWorkClass::HistoricalBackfill
            && cost > 0
            && self.own_used + u64::from(cost) > u64::from(self.history_capacity)
        {
            return None;
        }
        let reserved = class
            .reservation_index()
            .map_or(0, |index| self.reserved_available[index].min(cost));
        let shared = (cost - reserved).min(self.shared_available);
        let borrowed_trading = cost - reserved - shared;
        let available = if !self.trading_active
            && !matches!(
                class,
                RestWorkClass::TradingMarketData | RestWorkClass::HistoricalBackfill
            ) {
            self.reserved_available[SAFETY_CLASS_COUNT]
        } else {
            0
        };
        (borrowed_trading <= available).then_some(TokenAllocation {
            shared,
            reserved,
            borrowed_trading,
        })
    }

    /// The largest allocation this budget can still make for `cost`, including
    /// none. A request whose own count says there is no headroom is still
    /// charged as far as that count reaches instead of being refused, so the
    /// count stays an estimate rather than a second admission rule.
    fn plan_partial(&self, class: RestWorkClass, cost: u32) -> TokenAllocation {
        let reserved = class
            .reservation_index()
            .map_or(0, |index| self.reserved_available[index].min(cost));
        let shared = (cost - reserved).min(self.shared_available);
        let trading_headroom = if !self.trading_active && class != RestWorkClass::TradingMarketData
        {
            self.reserved_available[SAFETY_CLASS_COUNT]
        } else {
            0
        };
        TokenAllocation {
            shared,
            reserved,
            borrowed_trading: (cost - reserved - shared).min(trading_headroom),
        }
    }

    fn consume(&mut self, class: RestWorkClass, allocation: TokenAllocation) {
        self.shared_available -= allocation.shared;
        self.reserved_available[SAFETY_CLASS_COUNT] -= allocation.borrowed_trading;
        if let Some(index) = class.reservation_index() {
            self.reserved_available[index] -= allocation.reserved;
        }
    }

    fn complete(&mut self, class: RestWorkClass, allocation: TokenAllocation) {
        if self.mode == BudgetMode::VenueWindow {
            return;
        }
        self.shared_available += allocation.shared;
        self.reserved_available[SAFETY_CLASS_COUNT] += allocation.borrowed_trading;
        if let Some(index) = class.reservation_index() {
            self.reserved_available[index] += allocation.reserved;
        }
    }

    fn refill(&mut self) {
        self.own_used = 0;
        self.shared_available = self.shared_capacity;
        self.reserved_available = self.reserved_capacity;
        self.venue_used = None;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TokenAllocation {
    shared: u32,
    reserved: u32,
    borrowed_trading: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct BudgetAllocation {
    key: BudgetKey,
    cost: u32,
    tokens: TokenAllocation,
}

#[derive(Debug)]
struct InFlight {
    request_id: String,
    class: RestWorkClass,
    allocations: Vec<BudgetAllocation>,
}

pub struct RestScheduler {
    budgets: HashMap<BudgetKey, BudgetState>,
    active_request_ids: HashSet<String>,
    in_flight: HashMap<u64, InFlight>,
    next_dispatch_id: u64,
    share: RestShare,
}

impl RestScheduler {
    #[must_use]
    pub fn new(config: SchedulerConfig) -> Self {
        let budgets = config
            .budgets
            .iter()
            .map(|definition| {
                (
                    definition.key.clone(),
                    BudgetState::from_definition(definition, config.share),
                )
            })
            .collect();
        Self {
            budgets,
            active_request_ids: HashSet::new(),
            in_flight: HashMap::new(),
            next_dispatch_id: 1,
            share: config.share,
        }
    }

    pub fn try_dispatch<T>(
        &mut self,
        request: ScheduledRequest<T>,
    ) -> Result<DispatchedRequest<T>, Box<AdmissionRejection<T>>> {
        // A dispatched request is governed by the venue's weighted request
        // budgets below. QueueLimits bounds work waiting in a lane; it must
        // not turn into an engine-wide concurrency cap for requests that are
        // already ready to dispatch. The venue is the source of truth for
        // admissible request pressure.
        let mut reason = self.admission_rejection(&request);
        let allocations = if reason.is_none() {
            self.plan_allocations(&request)
        } else {
            None
        };
        if reason.is_none() && allocations.is_none() {
            reason = self
                .first_exhausted_budget(&request)
                .map(AdmissionRejectionReason::BudgetExhausted);
        }
        let next_dispatch_id = self.next_dispatch_id.checked_add(1);
        if reason.is_none() && next_dispatch_id.is_none() {
            reason = Some(AdmissionRejectionReason::DispatchIdExhausted);
        }
        if let Some(reason) = reason {
            return Err(Box::new(AdmissionRejection { reason, request }));
        }

        let dispatch_id = self.next_dispatch_id;
        self.next_dispatch_id = next_dispatch_id.expect("dispatch ID availability was checked");
        let allocations = allocations.expect("budget availability was checked");
        for allocation in &allocations {
            self.budgets
                .get_mut(&allocation.key)
                .expect("allocation was planned against a configured budget")
                .consume(request.class, allocation.tokens);
        }
        self.count_own_charges(&request.charges);
        self.active_request_ids.insert(request.request_id.clone());
        self.in_flight.insert(
            dispatch_id,
            InFlight {
                request_id: request.request_id.clone(),
                class: request.class,
                allocations,
            },
        );
        Ok(DispatchedRequest {
            dispatch_id,
            request_id: request.request_id,
            client_id: request.client_id,
            class: request.class,
            scope: request.scope,
            work: request.work,
        })
    }

    /// Dispatches one request without letting an exhausted budget refuse it.
    ///
    /// A consumer command or read is sent: the venue's own answer decides
    /// whether it was admissible, so the request goes out and the budget is
    /// charged whatever headroom it still has. The charge keeps the budget an
    /// honest estimate instead of a second admission rule. Structural
    /// admission (duplicate identity, unknown budget, dispatch identity space)
    /// still refuses, because those are not venue counts.
    pub fn try_dispatch_unmetered<T>(
        &mut self,
        request: ScheduledRequest<T>,
    ) -> Result<DispatchedRequest<T>, Box<AdmissionRejection<T>>> {
        let next_dispatch_id = self.next_dispatch_id.checked_add(1);
        let reason = self.admission_rejection(&request).or_else(|| {
            next_dispatch_id
                .is_none()
                .then_some(AdmissionRejectionReason::DispatchIdExhausted)
        });
        if let Some(reason) = reason {
            return Err(Box::new(AdmissionRejection { reason, request }));
        }

        let dispatch_id = self.next_dispatch_id;
        self.next_dispatch_id = next_dispatch_id.expect("dispatch ID availability was checked");
        let allocations = self.plan_partial_allocations(&request);
        for allocation in &allocations {
            self.budgets
                .get_mut(&allocation.key)
                .expect("allocation was planned against a configured budget")
                .consume(request.class, allocation.tokens);
        }
        self.count_own_charges(&request.charges);
        self.active_request_ids.insert(request.request_id.clone());
        self.in_flight.insert(
            dispatch_id,
            InFlight {
                request_id: request.request_id.clone(),
                class: request.class,
                allocations,
            },
        );
        Ok(DispatchedRequest {
            dispatch_id,
            request_id: request.request_id,
            client_id: request.client_id,
            class: request.class,
            scope: request.scope,
            work: request.work,
        })
    }

    fn admission_rejection<T>(
        &self,
        request: &ScheduledRequest<T>,
    ) -> Option<AdmissionRejectionReason> {
        if self.active_request_ids.contains(&request.request_id) {
            return Some(AdmissionRejectionReason::DuplicateRequestId);
        }
        for charge in &request.charges {
            if !self.budgets.contains_key(&charge.key) {
                return Some(AdmissionRejectionReason::UnknownBudget(charge.key.clone()));
            }
        }
        None
    }

    fn plan_allocations<T>(&self, request: &ScheduledRequest<T>) -> Option<Vec<BudgetAllocation>> {
        request
            .charges
            .iter()
            .map(|charge| {
                self.budgets
                    .get(&charge.key)?
                    .plan(request.class, charge.cost)
                    .map(|tokens| BudgetAllocation {
                        key: charge.key.clone(),
                        cost: charge.cost,
                        tokens,
                    })
            })
            .collect()
    }

    /// Plans the largest allocation every budget can still make, including
    /// none. Used where an exhausted estimate must not refuse the request.
    fn plan_partial_allocations<T>(&self, request: &ScheduledRequest<T>) -> Vec<BudgetAllocation> {
        request
            .charges
            .iter()
            .filter_map(|charge| {
                self.budgets
                    .get(&charge.key)
                    .map(|budget| BudgetAllocation {
                        key: charge.key.clone(),
                        cost: charge.cost,
                        tokens: budget.plan_partial(request.class, charge.cost),
                    })
            })
            .collect()
    }

    fn first_exhausted_budget<T>(&self, request: &ScheduledRequest<T>) -> Option<BudgetKey> {
        request.charges.iter().find_map(|charge| {
            self.budgets
                .get(&charge.key)
                .and_then(|budget| budget.plan(request.class, charge.cost))
                .is_none()
                .then(|| charge.key.clone())
        })
    }

    /// A request EXI sends is not in the venue's last count, so each budget it
    /// charges reports EXI's own count from here on.
    fn count_own_charges(&mut self, charges: &[BudgetCharge]) {
        for charge in charges.iter().filter(|charge| charge.cost > 0) {
            if let Some(budget) = self.budgets.get_mut(&charge.key) {
                budget.own_used += u64::from(charge.cost);
                budget.venue_used = None;
            }
        }
    }

    pub fn complete(&mut self, dispatch_id: u64) -> Result<(), SchedulerError> {
        let in_flight = self
            .in_flight
            .remove(&dispatch_id)
            .ok_or(SchedulerError::UnknownDispatch(dispatch_id))?;
        for allocation in in_flight.allocations {
            let budget = self
                .budgets
                .get_mut(&allocation.key)
                .expect("in-flight allocation must retain its configured budget");
            if budget.mode == BudgetMode::Concurrent {
                budget.own_used -= u64::from(allocation.cost);
            }
            budget.complete(in_flight.class, allocation.tokens);
        }
        self.active_request_ids.remove(&in_flight.request_id);
        Ok(())
    }

    /// Add a budget the scheduler does not hold yet. Returns whether it was
    /// added; an existing budget keeps its state.
    pub fn add_budget(&mut self, definition: &BudgetDefinition) -> bool {
        if self.budgets.contains_key(&definition.key) {
            return false;
        }
        self.budgets.insert(
            definition.key.clone(),
            BudgetState::from_definition(definition, self.share),
        );
        true
    }

    pub fn refill_venue_window(&mut self, key: &BudgetKey) -> Result<(), SchedulerError> {
        let budget = self
            .budgets
            .get_mut(key)
            .ok_or(SchedulerError::UnknownBudget)?;
        if budget.mode != BudgetMode::VenueWindow {
            return Err(SchedulerError::BudgetIsNotVenueWindow);
        }
        budget.refill();
        Ok(())
    }

    pub fn exhaust_venue_window(&mut self, key: &BudgetKey) -> Result<(), SchedulerError> {
        let budget = self
            .budgets
            .get_mut(key)
            .ok_or(SchedulerError::UnknownBudget)?;
        if budget.mode != BudgetMode::VenueWindow {
            return Err(SchedulerError::BudgetIsNotVenueWindow);
        }
        budget.shared_available = 0;
        budget.reserved_available = [0; RESERVATION_CLASS_COUNT];
        budget.venue_used = None;
        Ok(())
    }

    pub(crate) fn set_trading_market_data_active(&mut self, venue: v1::ExiVenue, active: bool) {
        for (key, budget) in &mut self.budgets {
            if key.venue() == venue {
                budget.trading_active = active;
            }
        }
    }

    pub fn observe_venue_usage(
        &mut self,
        key: &BudgetKey,
        used: u64,
    ) -> Result<(), SchedulerError> {
        let budget = self
            .budgets
            .get_mut(key)
            .ok_or(SchedulerError::UnknownBudget)?;
        if budget.mode != BudgetMode::VenueWindow {
            return Err(SchedulerError::BudgetIsNotVenueWindow);
        }
        budget.venue_used = Some(used);
        let used = u32::try_from(used).unwrap_or(u32::MAX);
        let capacity = budget.shared_capacity + budget.reserved_capacity.iter().sum::<u32>();
        let available = capacity.saturating_sub(used);
        let mut remaining = available;
        for (reserved, capacity) in budget
            .reserved_available
            .iter_mut()
            .zip(budget.reserved_capacity)
        {
            *reserved = capacity.min(remaining);
            remaining -= *reserved;
        }
        budget.shared_available = remaining;
        Ok(())
    }

    /// The whole budget: the shared part and every reservation, whichever
    /// class may spend it.
    #[must_use]
    pub fn budget_total_snapshot(&self, key: &BudgetKey) -> Option<BudgetWindowSnapshot> {
        let state = self.budgets.get(key)?;
        let reserved = state.reserved_capacity.iter().sum::<u32>();
        let capacity = state.shared_capacity + reserved;
        let available = state.shared_available + state.reserved_available.iter().sum::<u32>();
        Some(BudgetWindowSnapshot {
            key: key.clone(),
            capacity,
            used: capacity.saturating_sub(available),
            reserved,
            venue_used: state.venue_used,
        })
    }

    #[must_use]
    pub fn budget_window_snapshot(
        &self,
        key: &BudgetKey,
        class: RestWorkClass,
    ) -> Option<BudgetWindowSnapshot> {
        let state = self.budgets.get(key)?;
        let (reserved, reserved_available) = class
            .reservation_index()
            .map(|index| {
                (
                    state.reserved_capacity[index],
                    state.reserved_available[index],
                )
            })
            .unwrap_or((0, 0));
        let idle_trading = !state.trading_active && class != RestWorkClass::TradingMarketData;
        let capacity = state.shared_capacity
            + reserved
            + if idle_trading {
                state.reserved_capacity[SAFETY_CLASS_COUNT]
            } else {
                0
            };
        let available = state.shared_available
            + reserved_available
            + if idle_trading {
                state.reserved_available[SAFETY_CLASS_COUNT]
            } else {
                0
            };
        Some(BudgetWindowSnapshot {
            key: key.clone(),
            capacity,
            used: capacity - available,
            reserved,
            venue_used: state.venue_used,
        })
    }
}

fn validate_venue(venue: v1::ExiVenue) -> Result<(), SchedulerConfigError> {
    if venue == v1::ExiVenue::Unspecified {
        return Err(SchedulerConfigError::UnspecifiedVenue);
    }
    Ok(())
}

fn validate_venue_request(venue: v1::ExiVenue) -> Result<(), SchedulerRequestError> {
    if venue == v1::ExiVenue::Unspecified {
        return Err(SchedulerRequestError::UnspecifiedVenue);
    }
    Ok(())
}

fn validate_budget_key(key: &BudgetKey) -> Result<(), SchedulerConfigError> {
    match key {
        BudgetKey::Uid { venue_uid, .. } => {
            require_trimmed_config("venue_uid", venue_uid)?;
        }
        BudgetKey::Account { account_uid, .. } => {
            require_trimmed_config("account_uid", account_uid)?;
        }
        BudgetKey::Endpoint {
            endpoint_bucket, ..
        } => require_trimmed_config("endpoint_bucket", endpoint_bucket)?,
        BudgetKey::Venue(_) | BudgetKey::Ip { .. } => {}
    }
    Ok(())
}

fn require_trimmed_config(field: &'static str, value: &str) -> Result<(), SchedulerConfigError> {
    if value.is_empty() || value.trim() != value {
        return Err(SchedulerConfigError::InvalidBudgetKey(field));
    }
    Ok(())
}

fn require_trimmed(field: &'static str, value: &str) -> Result<(), SchedulerRequestError> {
    if value.is_empty() || value.trim() != value {
        return Err(SchedulerRequestError::InvalidScope(field));
    }
    Ok(())
}
