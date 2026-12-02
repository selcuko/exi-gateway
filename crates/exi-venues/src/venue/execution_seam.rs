//! The seam between the core's execution runtime and one venue's execution.
//!
//! The core holds one `Box<dyn VenueExecution>` per configured account and
//! never names the venue behind it. A venue implements the trait from its own
//! folder: it validates a call, executes it against the venue, says which
//! wallets a repair read covers and where a resync finds its instruments, and
//! reads an instrument's execution rules from the venue's public instrument
//! data.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use exi_contract::v1;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::venue::dispatch::AuthenticatedFillHistory;
use crate::venue::language::{
    CallScope, DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch,
};

/// The refusal text for an order type a venue's codec does not place.
#[must_use]
pub const fn unsupported_order_type(order_type: v1::OrderType) -> &'static str {
    match order_type {
        v1::OrderType::Limit => "limit order type",
        v1::OrderType::Market => "market order type",
        v1::OrderType::OptimalLimitIoc => "optimal-limit IOC order type",
        v1::OrderType::Unspecified => "unspecified order type",
    }
}

/// The client id a transfer carries, derived from its command id so a retried
/// command sends the same id.
pub fn transfer_client_id(command_id: &str) -> String {
    let digest = Sha256::digest(command_id.as_bytes());
    let mut value = String::with_capacity(32);
    value.push('b');
    for byte in digest.iter().take(16) {
        use std::fmt::Write as _;
        let _ = write!(value, "{byte:02x}");
    }
    value.truncate(32);
    value
}

/// A venue future the core can hold behind `dyn`.
pub type VenueFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Venue-reported client identities already recorded for a bounded fill page.
pub trait RecordedOrderIdentities: Send + Sync {
    fn client_order_ids<'a>(
        &'a self,
        scope: &'a v1::ExecutionAccountScope,
        instrument: &'a v1::InstrumentIdentity,
        exchange_order_ids: &'a [String],
    ) -> VenueFuture<'a, Result<BTreeMap<String, String>, v1::Problem>>;
}

/// Why a venue's execution could not be built from its configuration.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionBuildError {
    #[error("venue execution client construction failed")]
    ClientConstruction,
    #[error(transparent)]
    Settings(#[from] crate::venue::settings::VenueSettingsError),
}

/// The execution rules a venue publishes for one instrument. A rule the venue
/// does not publish is `None`; EXI never supplies a value of its own.
pub struct ExecutionConstraintValues {
    pub price_tick: v1::ExactDecimal,
    pub price_tick_steps: Vec<v1::PriceTickStep>,
    pub quantity_step: Option<v1::ExactDecimal>,
    pub minimum_quantity: Option<v1::ExactDecimal>,
    pub minimum_notional: Option<v1::ExactDecimal>,
    pub no_minimum_notional: bool,
    pub maximum_quantity: Option<v1::ExactDecimal>,
    pub venue_symbol_live_order_cap: Option<u32>,
}

/// Which wallets the private repair read covers for balances, open orders
/// and positions.
pub struct ProjectionWallets {
    pub balances: Vec<v1::WalletKind>,
    pub orders: Vec<v1::WalletKind>,
    pub positions: Vec<v1::WalletKind>,
}

impl ProjectionWallets {
    /// The selected wallets for balances and orders; positions only where the
    /// filter admits the wallet.
    pub fn selected(selected: &[v1::WalletKind], positions: fn(v1::WalletKind) -> bool) -> Self {
        let wallets = selected.to_vec();
        Self {
            orders: wallets.clone(),
            positions: wallets
                .iter()
                .copied()
                .filter(|wallet| positions(*wallet))
                .collect(),
            balances: wallets,
        }
    }
}

/// Where the private resync finds the instruments whose open orders it reads
/// for one wallet.
pub enum ResyncInstruments {
    /// One unfiltered open-orders read.
    Unfiltered,
    /// One read per instrument, the venue's own catalog listing them.
    Instruments(Vec<v1::InstrumentIdentity>),
}

/// What a venue states about the key a client signs with. A value the venue
/// does not state is absent, never filled in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeyStatement {
    /// The venue's own permission names, verbatim.
    pub permissions: Vec<String>,
    pub expires_at_ms: Option<i64>,
    pub ip_restricted: Option<bool>,
    pub withdrawals_enabled: Option<bool>,
    /// The venue's own id for the account the key belongs to, when its key
    /// read states one.
    pub venue_account_id: Option<String>,
}

pub trait VenueExecution: Send + Sync {
    /// The currently served key, for native key-required public reads only.
    fn public_history_key(&self) -> Option<crate::SecretValue> {
        None
    }

    /// Client IDs sent for native conditional children. Local correlation IDs
    /// stay outside native identity and namespace checks.
    fn conditional_leg_client_ids<'a>(
        &self,
        _request: &'a v1::PlaceConditionalOrderRequest,
    ) -> Box<dyn Iterator<Item = &'a str> + 'a> {
        Box::new(std::iter::empty())
    }

    /// Refuse a call the venue cannot carry before any venue contact.
    fn validate(&self, call: &ExecutionCall) -> Result<(), v1::Problem>;

    /// Carry one call to the venue and read its answer.
    fn execute<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
        call: &'a ExecutionCall,
        mutation: Option<MutationDispatch>,
        fill_history: &'a mut Option<AuthenticatedFillHistory>,
        recorded_orders: &'a dyn RecordedOrderIdentities,
    ) -> VenueFuture<'a, Result<ExecutionReply, DispatchFailure>>;

    fn projection_wallets(&self, selected: &[v1::WalletKind]) -> ProjectionWallets;

    /// Where the private resync finds the instruments whose open orders it
    /// reads; an error is the venue's catalog being unavailable.
    fn resync_instruments(&self, wallet: v1::WalletKind) -> Result<ResyncInstruments, v1::Problem>;

    /// Read one instrument's execution rules from the venue's public
    /// instrument data: tick, step, minimum quantity, and the minimum
    /// notional, maximum quantity and per-symbol open-order cap where the
    /// venue publishes them. No credential and no fee read: fee rates are an
    /// account read (`GetFeeRates`). Every venue implements this for every
    /// market that declares `PlaceOrder`; the core's grid pre-check and
    /// `GetExecutionConstraints` read nothing else. The core captures on demand
    /// and stamps its own observation time. A failure is the venue's refusal
    /// or the transport fact of the read (`dispatch::read_failure`).
    fn execution_constraints<'a>(
        &'a self,
        caller: CallScope<'a>,
        instrument: &'a v1::InstrumentIdentity,
    ) -> VenueFuture<'a, Result<ExecutionConstraintValues, v1::OperationFailure>>;

    /// Sign one read with this client's key and report what the venue states
    /// about the key. A refusal is the venue's own answer to that key.
    fn key_statement<'a>(
        &'a self,
        caller: CallScope<'a>,
        account: &'a v1::AccountIdentity,
    ) -> VenueFuture<'a, Result<KeyStatement, v1::OperationFailure>>;
}
