//! The durable Postgres fact store for EXI orders, executions and movements.
//!
//! Statements use the `exi` schema and preserve venue execution economics. EXI
//! creates and migrates that schema itself (`schema`): the first connection the
//! store opens applies every pending migration before any statement runs.
//!
//! `DATABASE_URL` is the bootstrap rail. A missing or unreachable store, or a
//! migration that fails, makes the store unavailable rather than fatal: EXI's
//! public market data, catalog and historical paths have no dependency on it.
//! Record reads report
//! unavailability; a venue reply remains available with its record problem.
//! The next operation reconnects after a failed connection; a failed migration
//! is tried again after a bounded backoff, and its reason is logged once per
//! change.
//!
//! Two rules shape every value here:
//!
//! * exact financial values are canonical decimal strings — an amount is never
//!   parsed through a float and never re-rendered from a different authority
//!   than the one that supplied it;
//! * a repeated write with the same economics and attribution is a no-op;
//!   changed attribution may be published again, while conflicting economics
//!   fail visibly.
//!
//! Terminal clocks and their typed absence are read from the linked immutable
//! `exi.order_updates` fact, never inferred from a projection clock. Native
//! execution entries retain distinct source versions independently of positive
//! fills. `exi.movements` uses `movement_action` for loan actions and external
//! transfer directions.
use exi_telemetry::PostgresTraceExt;
mod rows;
mod schema;
pub(crate) use rows::timestamp_instant;
use rows::*;

use crate::clock::producer_timestamp_now;
use crate::execution::{problem, retryable_failure, terminal_failure};
use exi_contract::v1;
use exi_contract::ValidateContract;
use exi_contract::{
    market_label, parse_exact_decimal_token, parse_market_name, parse_venue_name, venue_label,
};
use exi_venues::namespaces::Namespaces;
use futures_util::TryStreamExt;
use prost::Message;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};
use thiserror::Error;
use time::OffsetDateTime;
use tokio::sync::{
    Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard, OnceCell, Semaphore, SemaphorePermit,
};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls, Row, Statement};

/// The store is not configured or not reachable. Retryable: the caller keeps
/// its durable state and retries.
const FACT_STORE_UNAVAILABLE_ERROR_ID: u32 = 7_329;
/// A fact EXI already holds under this natural key carries different economics.
const FACT_STORE_CONFLICT_ERROR_ID: u32 = 7_330;
/// A fact cannot be stored or read back exactly.
const FACT_STORE_INVALID_ERROR_ID: u32 = 7_331;

/// Bounded so a hung Postgres endpoint cannot stall a mutation behind a
/// connection attempt.
const FACT_STORE_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a failed migration waits before the next connection tries it
/// again, doubling from the first to the cap.
const MIGRATION_RETRY_FIRST: Duration = Duration::from_secs(1);
const MIGRATION_RETRY_MAX: Duration = Duration::from_secs(30);

const ORDER_COLUMNS: &str = "venue, account_uid, wallet, market_type, \
     instrument_id, venue_symbol, client_order_id, exchange_order_id, state, terminal_reason, \
     side, order_type, original_size, original_size_kind, price, execution_constraint, \
     position_side, reduce_only, margin_mode, margin_side_effect, \
     venue_status, venue_cumulative_filled_quantity, source_time, observed_at, namespace, namespace_provenance, source_time_kind, \
     position_side_origin, (SELECT fact_bytes FROM exi.order_updates \
         WHERE fact_sha256 = orders.source_fact_sha256) AS source_fact_bytes";

// The columns and placeholders both order inserts name. They are literals, so
// every order statement is a constant and no write formats its SQL.
macro_rules! order_insert_columns {
    () => {
        "venue, account_uid, wallet, market_type, \
         instrument_id, venue_symbol, client_order_id, exchange_order_id, state, terminal_reason, \
         side, order_type, original_size, original_size_kind, price, execution_constraint, \
         position_side, reduce_only, margin_mode, margin_side_effect, command_id, session_id, \
         venue_status, venue_cumulative_filled_quantity, source_time, observed_at, namespace, namespace_provenance, source_time_kind, \
         position_side_origin"
    };
}

macro_rules! order_insert_values {
    () => {
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, \
         $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30"
    };
}

const ORDER_UPDATE_INSERT: &str = concat!(
    "INSERT INTO exi.order_updates (",
    order_insert_columns!(),
    ", fact_sha256, fact_bytes) VALUES (",
    order_insert_values!(),
    ", $31, $32) ON CONFLICT DO NOTHING"
);

const ORDER_INSERT: &str = concat!(
    "INSERT INTO exi.orders (",
    order_insert_columns!(),
    ", source_fact_sha256, client_order_id_unique) VALUES (",
    order_insert_values!(),
    ", $31, $32) ON CONFLICT DO NOTHING"
);

// An order's client ID, compared at one statement parameter. Only an API that
// declares the client ID unique is looked up by it, and its rows carry
// `client_order_id_unique`. That flag and the equality, which rules out a
// NULL client ID, meet the condition of the partial index
// `exi_orders_client_identity`, so Postgres reads it instead of every order row.
macro_rules! client_order_id_is {
    ($parameter:literal) => {
        concat!(
            "client_order_id = ",
            $parameter,
            " AND client_order_id_unique"
        )
    };
}

// A venue order fact's update of the row it found, under the identity that
// found it.
macro_rules! order_update {
    ($identity:expr) => {
        concat!(
            "UPDATE exi.orders SET
                 state = CASE WHEN state = 'TERMINAL' THEN state ELSE $1 END,
                 terminal_reason =
                     CASE WHEN state = 'TERMINAL' AND $1 <> 'TERMINAL'
                          THEN terminal_reason ELSE $2 END,
                 exchange_order_id = COALESCE($3, exchange_order_id),
                 side = COALESCE($4, side),
                 order_type = COALESCE($5, order_type),
                 original_size = COALESCE($6, original_size),
                 original_size_kind = COALESCE($20, original_size_kind),
                 price = COALESCE($7, price),
                 execution_constraint = COALESCE($8, execution_constraint),
                 position_side = COALESCE($9, position_side),
                 position_side_origin =
                     CASE WHEN $9::text IS NULL THEN position_side_origin ELSE $26 END,
                 reduce_only = COALESCE($10, reduce_only),
                 venue_status =
                     CASE WHEN state = 'TERMINAL' AND $1 <> 'TERMINAL'
                          THEN venue_status ELSE COALESCE($11, venue_status) END,
                 venue_cumulative_filled_quantity =
                     CASE WHEN state = 'TERMINAL' AND $1 <> 'TERMINAL'
                          THEN venue_cumulative_filled_quantity
                          ELSE COALESCE($12, venue_cumulative_filled_quantity) END,
                 source_time =
                     CASE WHEN state = 'TERMINAL' AND $1 <> 'TERMINAL'
                          THEN source_time ELSE COALESCE($13, source_time) END,
                 observed_at = $14,
                 namespace = CASE WHEN namespace = 'foreign' THEN $21 ELSE namespace END,
                 namespace_provenance =
                     CASE WHEN namespace = 'foreign'
                          THEN $22 ELSE namespace_provenance END,
                 client_order_id = COALESCE(client_order_id, $28),
                 source_time_kind = COALESCE($23, source_time_kind),
                 source_fact_sha256 = $27
             WHERE venue = $15 AND account_uid = $16 AND wallet = $17
               AND venue_symbol = $18 AND ",
            $identity,
            "
               AND instrument_id = $24 AND market_type = $25
               AND NOT (state = 'TERMINAL' AND $1 <> 'TERMINAL')
               AND ((state = 'LIVE' AND $1 = 'TERMINAL')
                    OR NOT (source_time IS NOT NULL AND $13::timestamptz IS NOT NULL
                            AND source_time_kind IS NOT DISTINCT FROM $23::integer AND source_time > $13))"
        )
    };
}

const ORDER_UPDATE_BY_EXCHANGE_ID: &str = order_update!("exchange_order_id = $19");
const ORDER_UPDATE_BY_CLIENT_ID: &str = order_update!(client_order_id_is!("$19"));

// Whether the order row an update found is terminal, under the identity that
// found it.
macro_rules! order_terminal {
    ($identity:expr) => {
        concat!(
            "SELECT 1 FROM exi.orders WHERE venue = $1 AND account_uid = $2 AND wallet = $3
               AND venue_symbol = $4 AND instrument_id = $5 AND market_type = $6 AND ",
            $identity,
            " AND state = 'TERMINAL'"
        )
    };
}

const ORDER_TERMINAL_BY_EXCHANGE_ID: &str = order_terminal!("exchange_order_id = $7");
const ORDER_TERMINAL_BY_CLIENT_ID: &str = order_terminal!(client_order_id_is!("$7"));

const EXECUTION_COLUMNS: &str = "venue, account_uid, wallet, market_type, \
     instrument_id, venue_symbol, trade_id, client_order_id, exchange_order_id, side, price, \
     quantity, quote_quantity, commission, commission_asset, is_maker, rebate, rebate_asset, \
     realized_pnl, realized_pnl_asset, transact_time, namespace, transact_time_ns::text AS transact_time_ns, \
     quote_quantity_origin, is_maker_origin, native_execution_type, forced_cause, position_side";

/// The four enrichments a repeated fill can add to the execution row it found.
const EXECUTION_ATTRIBUTION_ENRICHMENT: &str = "UPDATE exi.executions SET client_order_id = $7, namespace = CASE WHEN namespace = 'foreign' THEN $8 ELSE namespace END, namespace_provenance = CASE WHEN namespace = 'foreign' THEN $9 ELSE namespace_provenance END WHERE venue = $1 AND account_uid = $2 AND wallet = $3 AND market_type = $4 AND instrument_id = $5 AND trade_id = $6";
const EXECUTION_METADATA_ENRICHMENT: &str = "UPDATE exi.executions SET native_execution_type = COALESCE(native_execution_type, $7), forced_cause = COALESCE(forced_cause, $8), position_side = COALESCE(position_side, $9), realized_pnl = COALESCE(realized_pnl, $10), realized_pnl_asset = COALESCE(realized_pnl_asset, $11) WHERE venue = $1 AND account_uid = $2 AND wallet = $3 AND market_type = $4 AND instrument_id = $5 AND trade_id = $6";
const EXECUTION_QUOTE_ENRICHMENT: &str = "UPDATE exi.executions SET quote_quantity = $7, quote_quantity_origin = $8 WHERE venue = $1 AND account_uid = $2 AND wallet = $3 AND market_type = $4 AND instrument_id = $5 AND trade_id = $6 AND quote_quantity_origin = 'DERIVED'";
const EXECUTION_IS_MAKER_ENRICHMENT: &str = "UPDATE exi.executions SET is_maker = $7, is_maker_origin = $8 WHERE venue = $1 AND account_uid = $2 AND wallet = $3 AND market_type = $4 AND instrument_id = $5 AND trade_id = $6 AND is_maker IS NULL";

fn execution_for_update_statement() -> String {
    format!(
        "SELECT {EXECUTION_COLUMNS} FROM exi.executions
         WHERE venue = $1 AND account_uid = $2
           AND wallet = $3 AND instrument_id = $4 AND trade_id = $5
           AND market_type = $6 FOR UPDATE"
    )
}

const EXECUTION_INSERT: &str = "INSERT INTO exi.executions (
         venue, account_uid, wallet, market_type, instrument_id,
         venue_symbol, trade_id, client_order_id, exchange_order_id, side, price,
         quantity, quote_quantity, commission, commission_asset, is_maker, rebate,
         rebate_asset, realized_pnl, realized_pnl_asset, transact_time, observed_at, namespace, namespace_provenance, transact_time_ns,
         quote_quantity_origin, is_maker_origin, native_execution_type, forced_cause, position_side
     ) VALUES (
         $1, $2,$3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
         $16, $17, $18, $19, $20, $21, $22, $23, $24, $25::text::numeric,
         $26, $27, $28, $29, $30
     )
     ON CONFLICT DO NOTHING";

/// One fill's validated `EXECUTION_INSERT` values.
struct ExecutionInsert<'a> {
    fill: &'a v1::FillRecord,
    instrument: &'a v1::InstrumentIdentity,
    venue: &'static str,
    account_uid: &'a str,
    wallet: &'static str,
    market: &'static str,
    side: &'static str,
    price: String,
    quantity: String,
    quote_quantity: String,
    commission: String,
    rebate: Option<String>,
    realized_pnl: Option<String>,
    transact: OffsetDateTime,
    transact_ns: String,
    observed: OffsetDateTime,
    namespace: String,
    provenance: &'static str,
    quote_quantity_origin: Option<&'static str>,
    is_maker_origin: Option<&'static str>,
    forced_cause: Option<&'static str>,
    position_side: Option<&'static str>,
}

impl<'a> ExecutionInsert<'a> {
    fn new(
        namespaces: &Namespaces,
        scope: &'a v1::ExecutionAccountScope,
        fill: &'a v1::FillRecord,
        observed_at: &v1::Timestamp,
    ) -> Result<Self, FactStoreError> {
        fill.validate_contract()
            .map_err(|error| invalid(error.to_string()))?;
        let account = required_account(scope)?;
        let instrument = required_instrument(fill.instrument.as_ref())?;
        if fill.trade_id.is_empty() {
            return Err(invalid("fill record carries no venue trade id"));
        }
        let price = required_decimal("fill_record.price", fill.price.as_ref())?;
        let quantity = required_decimal("fill_record.quantity", fill.quantity.as_ref())?;
        let quote_quantity =
            required_decimal("fill_record.quote_quantity", fill.quote_quantity.as_ref())?;
        let commission = required_decimal("fill_record.commission", fill.commission.as_ref())?;
        let transact_time = fill
            .transact_time
            .as_ref()
            .ok_or_else(|| invalid("fill record carries no transaction time"))?;
        let side = known_order_side(fill.side)?;
        let namespace = fill
            .namespace
            .as_deref()
            .filter(|namespace| !namespace.is_empty())
            .map_or_else(
                || namespaces.owner(account.venue, &fill.client_order_id),
                str::to_owned,
            );
        let venue = venue_label(required_instrument_venue(instrument)?);
        let wallet = wallet_label(scope.wallet)?;
        let observed = to_offset_date_time(observed_at)?;
        let transact = to_offset_date_time(transact_time)?;
        Ok(Self {
            fill,
            instrument,
            venue,
            account_uid: &account.account_uid,
            wallet,
            market: market_label(required_market(instrument)?),
            side: order_side_name(side)?,
            price: decimal_text(price)?,
            quantity: decimal_text(quantity)?,
            quote_quantity: decimal_text(quote_quantity)?,
            commission: decimal_text(commission)?,
            rebate: fill.rebate.as_ref().map(decimal_text).transpose()?,
            realized_pnl: fill.realized_pnl.as_ref().map(decimal_text).transpose()?,
            transact_ns: transact.unix_timestamp_nanos().to_string(),
            transact,
            observed,
            provenance: if namespace == "foreign" {
                "unproved"
            } else {
                "native-client-id"
            },
            namespace,
            quote_quantity_origin: value_origin_name(fill.quote_quantity_origin)?,
            is_maker_origin: fill
                .is_maker_origin
                .map(value_origin_name)
                .transpose()?
                .flatten(),
            forced_cause: fill
                .forced_cause
                .map(|value| {
                    v1::ForcedExecutionCause::try_from(value).map(|cause| cause.as_str_name())
                })
                .transpose()
                .map_err(|_| invalid("execution forced cause is invalid"))?,
            position_side: fill
                .position_side
                .map(|value| v1::PositionSide::try_from(value).map(|side| side.as_str_name()))
                .transpose()
                .map_err(|_| invalid("execution position side is invalid"))?,
        })
    }

    /// The values of `EXECUTION_INSERT`, in its placeholder order.
    fn params(&self) -> [&(dyn ToSql + Sync); 30] {
        [
            &self.venue,
            &self.account_uid,
            &self.wallet,
            &self.market,
            &self.instrument.instrument_id,
            &self.instrument.venue_symbol,
            &self.fill.trade_id,
            &self.fill.client_order_id,
            &self.fill.exchange_order_id,
            &self.side,
            &self.price,
            &self.quantity,
            &self.quote_quantity,
            &self.commission,
            &self.fill.commission_asset,
            &self.fill.is_maker,
            &self.rebate,
            &self.fill.rebate_asset,
            &self.realized_pnl,
            &self.fill.realized_pnl_asset,
            &self.transact,
            &self.observed,
            &self.namespace,
            &self.provenance,
            &self.transact_ns,
            &self.quote_quantity_origin,
            &self.is_maker_origin,
            &self.fill.native_execution_type,
            &self.forced_cause,
            &self.position_side,
        ]
    }
}

const NATIVE_ENTRY_SELECT: &str = "SELECT source_time_ns::text AS window_time_ns, entry_id, source_bytes, observed_at, namespace, client_order_id, (SELECT COUNT(*) FROM exi.native_execution_entries other WHERE other.venue=entry.venue AND other.account_uid=entry.account_uid AND other.wallet=entry.wallet AND other.market_type=entry.market_type AND other.instrument_id=entry.instrument_id AND other.entry_id=entry.entry_id) AS source_versions FROM exi.native_execution_entries entry";

const FILL_WINDOW_TIME_NS: &str =
    "COALESCE(transact_time_ns, EXTRACT(EPOCH FROM transact_time) * 1000000000)";

fn native_window_statement() -> String {
    format!("{NATIVE_ENTRY_SELECT} WHERE venue=$1 AND account_uid=$2 AND wallet=$3 AND market_type=$4 AND instrument_id=$5 AND source_time_ns >= $6::text::numeric AND source_time_ns < $7::text::numeric AND ($8::text IS NULL OR namespace=$8) AND ($9::text IS NULL OR (source_time_ns, entry_id) > ($9::text::numeric, $10::text)) ORDER BY source_time_ns, entry_id LIMIT 1000")
}

fn fills_window_statement() -> String {
    format!("SELECT {EXECUTION_COLUMNS}, {FILL_WINDOW_TIME_NS}::text AS window_time_ns FROM exi.executions WHERE venue = $1 AND account_uid = $2 AND wallet = $3 AND market_type = $4 AND instrument_id = $5 AND {FILL_WINDOW_TIME_NS} >= $6::text::numeric AND {FILL_WINDOW_TIME_NS} < $7::text::numeric AND ($8::text IS NULL OR namespace = $8) AND ($9::text IS NULL OR ({FILL_WINDOW_TIME_NS}, trade_id) > ($9::text::numeric, $10::text)) ORDER BY {FILL_WINDOW_TIME_NS}, trade_id LIMIT 1000")
}

pub(crate) struct HistoryCursor {
    time_ns: String,
    id: String,
}

const MOVEMENT_COLUMNS: &str = "kind, venue, account_uid, wallet, \
     destination_wallet, asset, amount, principal, interest, interest_rate, \
     isolated_venue_symbol, venue_symbol, movement_action, status, source_status, \
     exchange_transfer_id, transaction_id, venue_transaction_id, network, address, fee, \
     fee_asset, command_id, session_id, source_time, namespace";

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CorrectionInstrument {
    pub(crate) scope: v1::ExecutionAccountScope,
    pub(crate) instrument: v1::InstrumentIdentity,
}

/// Why a durable fact operation could not be answered.
#[derive(Debug, Error)]
pub enum FactStoreError {
    /// No `DATABASE_URL` is configured, so no fact can be recorded or read.
    #[error("EXI durable fact store is not configured: DATABASE_URL is unset")]
    NotConfigured,
    /// The configured store could not be reached or did not answer.
    #[error("EXI durable fact store is unavailable: {0}")]
    Unavailable(#[source] tokio_postgres::Error),
    /// The connection attempt did not answer inside its bound.
    #[error("EXI durable fact store did not answer within {0:?}")]
    TimedOut(Duration),
    /// EXI could not bring its schema to the version this build declares.
    #[error("EXI durable fact store schema could not be migrated: {detail}")]
    Migration { detail: String },
    /// A fact under this natural key already exists with different economics.
    #[error("EXI durable fact store holds a different fact under this identity: {detail}")]
    Conflict { detail: String },
    /// A fact cannot be stored, or a stored fact cannot be read back exactly.
    #[error("EXI durable fact store fact is invalid: {detail}")]
    Invalid { detail: String },
}

impl FactStoreError {
    /// The typed service cause this failure carries. It names the fact store so
    /// a caller can tell a store outage from a venue outage.
    #[must_use]
    pub fn problem(&self) -> v1::Problem {
        match self {
            Self::NotConfigured => problem(
                FACT_STORE_UNAVAILABLE_ERROR_ID,
                v1::ProblemCategory::Dependency,
                "durable fact store unavailable",
                "DATABASE_URL is not configured, so EXI cannot record or read durable venue facts",
                v1::RetryDisposition::Retryable,
            ),
            Self::Unavailable(source) => problem(
                FACT_STORE_UNAVAILABLE_ERROR_ID,
                v1::ProblemCategory::Dependency,
                "durable fact store unavailable",
                &format!("the durable venue fact store did not answer: {source}"),
                v1::RetryDisposition::Retryable,
            ),
            Self::TimedOut(elapsed) => problem(
                FACT_STORE_UNAVAILABLE_ERROR_ID,
                v1::ProblemCategory::Dependency,
                "durable fact store unavailable",
                &format!("the durable venue fact store did not answer within {elapsed:?}"),
                v1::RetryDisposition::Retryable,
            ),
            Self::Migration { detail } => problem(
                FACT_STORE_UNAVAILABLE_ERROR_ID,
                v1::ProblemCategory::Dependency,
                "durable fact store unavailable",
                &format!("EXI could not migrate the durable venue fact store's schema: {detail}"),
                v1::RetryDisposition::Retryable,
            ),
            Self::Conflict { detail } => problem(
                FACT_STORE_CONFLICT_ERROR_ID,
                v1::ProblemCategory::Internal,
                "durable fact conflict",
                detail,
                v1::RetryDisposition::Terminal,
            ),
            Self::Invalid { detail } => problem(
                FACT_STORE_INVALID_ERROR_ID,
                v1::ProblemCategory::Internal,
                "durable fact is invalid",
                detail,
                v1::RetryDisposition::Terminal,
            ),
        }
    }

    /// The store refuses this fact itself, so writing it again gets the same
    /// answer; an unavailable store may accept it later.
    #[must_use]
    pub const fn is_deterministic(&self) -> bool {
        matches!(self, Self::Conflict { .. } | Self::Invalid { .. })
    }

    /// The refusal a fact read or a mutation returns while the store cannot
    /// answer. The caller keeps its durable state and nothing is fabricated.
    #[must_use]
    pub fn refusal(&self) -> v1::OperationFailure {
        match self {
            Self::Conflict { .. } | Self::Invalid { .. } => terminal_failure(self.problem()),
            Self::NotConfigured
            | Self::Unavailable(_)
            | Self::TimedOut(_)
            | Self::Migration { .. } => retryable_failure(self.problem()),
        }
    }
}

/// The failure of one statement that ran inside an explicit transaction. The
/// connection lock is already held there, so this classifier never touches it;
/// the next operation reconnects on its own if the socket ended.
fn statement_failure(source: tokio_postgres::Error) -> FactStoreError {
    if let Some(database_error) = source.as_db_error() {
        if database_error.code() == &SqlState::UNIQUE_VIOLATION {
            return conflict(database_error.message().to_owned());
        }
    }
    FactStoreError::Unavailable(source)
}

fn invalid(detail: impl Into<String>) -> FactStoreError {
    FactStoreError::Invalid {
        detail: detail.into(),
    }
}

fn conflict(detail: impl Into<String>) -> FactStoreError {
    FactStoreError::Conflict {
        detail: detail.into(),
    }
}

/// What the store last observed about itself. `Health` reports it per scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactStoreAvailability {
    /// No `DATABASE_URL` is configured.
    Unconfigured,
    /// The configured store did not answer, or its schema could not be
    /// migrated, on the last attempt.
    Unavailable,
    /// The last attempt connected and answered.
    Available,
}

#[derive(Debug, Clone)]
pub struct FactStoreObservation {
    pub availability: FactStoreAvailability,
    pub detail: String,
    pub observed_at: Option<v1::Timestamp>,
}

impl FactStoreObservation {
    /// The service cause this observation carries, or `None` while the store is
    /// answering.
    #[must_use]
    pub fn problem(&self) -> Option<v1::Problem> {
        match self.availability {
            FactStoreAvailability::Available => None,
            FactStoreAvailability::Unconfigured => Some(FactStoreError::NotConfigured.problem()),
            FactStoreAvailability::Unavailable => Some(unavailable_problem(&self.detail)),
        }
    }
}

/// The retryable problem of a store EXI cannot use yet, with its reason.
pub(crate) fn unavailable_problem(detail: &str) -> v1::Problem {
    problem(
        FACT_STORE_UNAVAILABLE_ERROR_ID,
        v1::ProblemCategory::Dependency,
        "durable fact store unavailable",
        detail,
        v1::RetryDisposition::Retryable,
    )
}

/// Which natural identity found a stored order row.
enum OrderRowIdentity {
    Exchange(String),
    Client(String),
}

/// One stored order row, exactly as `exi.orders` holds it.
#[derive(Debug, Clone)]
pub struct StoredOrder {
    pub account_scope: v1::ExecutionAccountScope,
    pub instrument: v1::InstrumentIdentity,
    pub client_order_id: Option<String>,
    pub exchange_order_id: Option<String>,
    pub state: v1::OrderState,
    pub terminal_reason: Option<v1::TerminalOrderReason>,
    pub side: Option<v1::OrderSide>,
    pub order_type: Option<v1::OrderType>,
    pub original_size: Option<v1::ExactDecimal>,
    /// BASE or QUOTE denomination reported with the original venue quantity.
    pub original_size_kind: Option<String>,
    pub price: Option<v1::ExactDecimal>,
    pub execution_constraint: Option<v1::OrderExecutionConstraint>,
    pub position_side: Option<v1::PositionSide>,
    /// Absent for a row written before origins were recorded.
    pub position_side_origin: Option<v1::ValueOrigin>,
    pub reduce_only: Option<bool>,
    /// Venue-reported margin mode, absent in historical records that omitted it.
    pub margin_mode: Option<v1::MarginMode>,
    /// Venue-reported margin side effect when available.
    pub margin_side_effect: Option<v1::MarginSideEffect>,
    pub venue_status: Option<String>,
    pub venue_cumulative_filled_quantity: Option<v1::ExactDecimal>,
    pub source_time: Option<v1::Timestamp>,
    pub observed_at: v1::Timestamp,
    pub namespace: String,
    pub source_time_kind: Option<i32>,
    pub source_fact: Option<v1::OrderRecord>,
}

/// The store handle. One per EXI process, shared by every account runtime
/// through a small pool, so one slow statement holds only its own connection.
pub struct FactStore {
    database_url: Option<String>,
    connections: Vec<AsyncMutex<Option<PooledConnection>>>,
    available: Semaphore,
    observation: Mutex<FactStoreObservation>,
    /// Set once this process has brought the schema to its declared version.
    migrated: OnceCell<()>,
    /// When a failed migration may be attempted again, and the last reason.
    migration: Mutex<MigrationRetry>,
    /// The registered namespaces every recorded fact is attributed by.
    namespaces: Namespaces,
}

/// The last failed schema migration and when the next attempt is due. The same
/// failure repeats until the schema or the database changes, so every call
/// does not pay a connection and a shape query for the same answer. Every
/// `schema::migrate` error is treated the same way, a transient one included.
#[derive(Debug, Default)]
struct MigrationRetry {
    refusal: Option<MigrationRefusal>,
}

#[derive(Debug)]
struct MigrationRefusal {
    detail: String,
    attempts: u32,
    next_attempt: Instant,
}

impl MigrationRetry {
    /// The failure reason while the next attempt is not due yet.
    fn blocked(&self, now: Instant) -> Option<&str> {
        self.refusal
            .as_ref()
            .filter(|refusal| now < refusal.next_attempt)
            .map(|refusal| refusal.detail.as_str())
    }

    /// Record a failed migration. Answers whether its reason differs from the
    /// last one, so a repeated failure is logged once per change.
    fn refused(&mut self, detail: &str, now: Instant) -> bool {
        let attempts = self
            .refusal
            .as_ref()
            .map_or(1, |refusal| refusal.attempts.saturating_add(1));
        let changed = self
            .refusal
            .as_ref()
            .is_none_or(|refusal| refusal.detail != detail);
        let wait = MIGRATION_RETRY_FIRST
            .saturating_mul(1u32 << attempts.saturating_sub(1).min(5))
            .min(MIGRATION_RETRY_MAX);
        self.refusal = Some(MigrationRefusal {
            detail: detail.to_owned(),
            attempts,
            next_attempt: now + wait,
        });
        changed
    }

    /// The migration answered; a later failure is a new one.
    fn succeeded(&mut self) {
        self.refusal = None;
    }
}

/// One connection and the statements prepared on it, so a repeated statement
/// is one round trip.
struct PooledConnection {
    client: Client,
    statements: HashMap<String, Statement>,
}

impl PooledConnection {
    async fn prepared(&mut self, sql: &str) -> Result<Statement, tokio_postgres::Error> {
        if let Some(statement) = self.statements.get(sql) {
            return Ok(statement.clone());
        }
        let statement = self.client.prepare(sql).trace_postgres("prepare").await?;
        self.statements.insert(sql.to_owned(), statement.clone());
        Ok(statement)
    }
}

/// A pool connection held for one statement or one transaction.
struct PooledGuard<'a> {
    connection: AsyncMutexGuard<'a, Option<PooledConnection>>,
    _permit: SemaphorePermit<'a>,
}

impl PooledGuard<'_> {
    fn connection(&mut self) -> Result<&mut PooledConnection, FactStoreError> {
        self.connection
            .as_mut()
            .ok_or(FactStoreError::NotConfigured)
    }

    fn client(&mut self) -> Result<&mut Client, FactStoreError> {
        Ok(&mut self.connection()?.client)
    }
}

impl exi_venues::venue::execution_seam::RecordedOrderIdentities for FactStore {
    fn client_order_ids<'a>(
        &'a self,
        scope: &'a v1::ExecutionAccountScope,
        instrument: &'a v1::InstrumentIdentity,
        exchange_order_ids: &'a [String],
    ) -> exi_venues::venue::execution_seam::VenueFuture<
        'a,
        Result<BTreeMap<String, String>, v1::Problem>,
    > {
        Box::pin(async move {
            self.recorded_client_order_ids(scope, instrument, exchange_order_ids)
                .await
                .map_err(|error| error.problem())
        })
    }
}

impl FactStore {
    async fn recorded_client_order_ids(
        &self,
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        exchange_order_ids: &[String],
    ) -> Result<BTreeMap<String, String>, FactStoreError> {
        let account = required_account(scope)?;
        if account.venue != instrument.venue {
            return Err(invalid(
                "fill attribution account and instrument venues differ",
            ));
        }
        let rows = self
            .query(
                "SELECT exchange_order_id, client_order_id FROM exi.orders
             WHERE venue = $1 AND account_uid = $2
               AND wallet = $3 AND market_type = $4 AND instrument_id = $5
               AND exchange_order_id = ANY($6) AND client_order_id <> ''
             UNION
             SELECT exchange_order_id, client_order_id FROM exi.executions
             WHERE venue = $1 AND account_uid = $2
               AND wallet = $3 AND market_type = $4 AND instrument_id = $5
               AND exchange_order_id = ANY($6) AND client_order_id <> ''",
                &[
                    &venue_label(required_account_venue(account)?),
                    &account.account_uid,
                    &wallet_label(scope.wallet)?,
                    &market_label(required_market(instrument)?),
                    &instrument.instrument_id,
                    &exchange_order_ids,
                ],
            )
            .await?;
        let mut identities = BTreeMap::new();
        for row in rows {
            let order_id = required_text(&row, "exchange_order_id")?;
            let client_id = required_text(&row, "client_order_id")?;
            if identities
                .insert(order_id, client_id.clone())
                .is_some_and(|known| known != client_id)
            {
                return Err(conflict(
                    "venue order id has conflicting recorded client identities",
                ));
            }
        }
        Ok(identities)
    }

    /// Read the bootstrap rail. A missing `DATABASE_URL` leaves the store
    /// unconfigured; EXI still boots and serves its public half.
    #[must_use]
    pub fn from_env(connection_count: usize) -> Self {
        let database_url = std::env::var("DATABASE_URL")
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        let availability = if database_url.is_some() {
            FactStoreAvailability::Unavailable
        } else {
            FactStoreAvailability::Unconfigured
        };
        let connection_count = connection_count.max(1);
        Self {
            database_url,
            connections: (0..connection_count)
                .map(|_| AsyncMutex::new(None))
                .collect(),
            available: Semaphore::new(connection_count),
            observation: Mutex::new(FactStoreObservation {
                availability,
                detail: "no durable fact operation has run yet".to_owned(),
                observed_at: None,
            }),
            migrated: OnceCell::new(),
            migration: Mutex::new(MigrationRetry::default()),
            namespaces: Namespaces::default(),
        }
    }

    #[must_use]
    pub fn configured(&self) -> bool {
        self.database_url.is_some()
    }

    /// The registered namespaces, shared with the registry that changes them
    /// and with every venue path that attributes a client order ID.
    #[must_use]
    pub fn namespaces(&self) -> &Namespaces {
        &self.namespaces
    }

    fn observation(&self) -> FactStoreObservation {
        self.observation
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Probe the store and report what was observed.
    pub async fn observe(&self) -> FactStoreObservation {
        if let Err(error) = self.connect().await {
            self.record_unavailable(&error);
        }
        self.observation()
    }

    fn record(&self, availability: FactStoreAvailability, detail: String) {
        let observed_at = producer_timestamp_now().ok();
        let mut observation = self
            .observation
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *observation = FactStoreObservation {
            availability,
            detail,
            observed_at,
        };
    }

    fn record_available(&self) {
        self.record(
            FactStoreAvailability::Available,
            "the durable venue fact store answered".to_owned(),
        );
    }

    fn record_unavailable(&self, error: &FactStoreError) {
        if matches!(error, FactStoreError::NotConfigured) {
            self.record(
                FactStoreAvailability::Unconfigured,
                "DATABASE_URL is not configured".to_owned(),
            );
            return;
        }
        self.record(FactStoreAvailability::Unavailable, error.to_string());
    }

    /// A pool connection, opening one on first use and after any loss. This is
    /// the whole reconnect policy: the store heals on the next operation. A
    /// failed migration backs off instead of paying a connection and a shape
    /// query on every call.
    ///
    /// The guard is held for the duration of one statement, which is what lets
    /// an explicit transaction borrow the client exclusively.
    async fn connect(&self) -> Result<PooledGuard<'_>, FactStoreError> {
        let Some(database_url) = self.database_url.as_deref() else {
            self.record_unavailable(&FactStoreError::NotConfigured);
            return Err(FactStoreError::NotConfigured);
        };
        let refusal = self
            .migration
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .blocked(Instant::now())
            .map(str::to_owned);
        if let Some(detail) = refusal {
            let error = FactStoreError::Migration { detail };
            self.record_unavailable(&error);
            return Err(error);
        }
        let permit = self
            .available
            .acquire()
            .await
            .map_err(|_| FactStoreError::NotConfigured)?;
        // A permit guarantees a free slot: every other slot holder holds a permit.
        let mut cached = self
            .connections
            .iter()
            .find_map(|slot| slot.try_lock().ok())
            .ok_or(FactStoreError::NotConfigured)?;
        if cached
            .as_ref()
            .is_some_and(|connection| connection.client.is_closed())
        {
            *cached = None;
        }
        if cached.is_some() {
            return Ok(PooledGuard {
                connection: cached,
                _permit: permit,
            });
        }
        let connect = tokio_postgres::connect(database_url, NoTls).trace_postgres("connect");
        let connected = tokio::time::timeout(FACT_STORE_CONNECT_TIMEOUT, connect).await;
        let (mut client, connection) = match connected {
            Ok(Ok(pair)) => pair,
            Ok(Err(source)) => {
                let error = FactStoreError::Unavailable(source);
                self.record_unavailable(&error);
                return Err(error);
            }
            Err(_) => {
                let error = FactStoreError::TimedOut(FACT_STORE_CONNECT_TIMEOUT);
                self.record_unavailable(&error);
                return Err(error);
            }
        };
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::warn!(error = %error, "EXI durable fact store connection ended");
            }
        });
        // Other connections opened meanwhile wait here for this one's run. A
        // failed run leaves the cell empty, so the next connection tries again.
        let migration =
            tokio::time::timeout(schema::MIGRATION_TIMEOUT, schema::migrate(&mut client));
        if let Err(error) = self
            .migrated
            .get_or_try_init(|| async {
                migration
                    .await
                    .unwrap_or_else(|_| Err(FactStoreError::TimedOut(schema::MIGRATION_TIMEOUT)))
            })
            .await
        {
            let detail = match &error {
                FactStoreError::Migration { detail } => detail.clone(),
                other => other.to_string(),
            };
            let log = self
                .migration
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .refused(&detail, Instant::now());
            if log {
                tracing::error!(%error, "EXI could not migrate its schema; credentialed accounts stay unavailable until a migration succeeds");
            }
            self.record_unavailable(&error);
            return Err(error);
        }
        self.migration
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .succeeded();
        *cached = Some(PooledConnection {
            client,
            statements: HashMap::new(),
        });
        self.record_available();
        Ok(PooledGuard {
            connection: cached,
            _permit: permit,
        })
    }

    /// Prove that the record can be written before sending a venue mutation.
    /// Zero-row inserts exercise current permissions, read-only state and table
    /// availability without writing a financial fact. They run as one implicit
    /// transaction in a single round trip.
    pub async fn ready(&self) -> Result<(), FactStoreError> {
        let result = tokio::time::timeout(FACT_STORE_CONNECT_TIMEOUT, async {
            let mut guard = self.connect().await?;
            guard
                .client()?
                .batch_execute(
                    "INSERT INTO exi.orders SELECT * FROM exi.orders WHERE FALSE;
                     INSERT INTO exi.order_updates SELECT * FROM exi.order_updates WHERE FALSE;
                     INSERT INTO exi.executions SELECT * FROM exi.executions WHERE FALSE;
                     INSERT INTO exi.native_execution_entries SELECT * FROM exi.native_execution_entries WHERE FALSE;
                     INSERT INTO exi.movements SELECT * FROM exi.movements WHERE FALSE;",
                ).trace_postgres("batch_execute")
                .await
                .map_err(statement_failure)
        })
        .await
        .unwrap_or(Err(FactStoreError::TimedOut(FACT_STORE_CONNECT_TIMEOUT)));
        match &result {
            Ok(()) => self.record_available(),
            Err(error) => self.record_unavailable(error),
        }
        result
    }

    /// A unique violation is not an outage: it is the natural key refusing a
    /// second fact, and it is reported as the conflict it is. A connection a
    /// failure closed is replaced on its next use.
    fn statement_error(&self, source: tokio_postgres::Error) -> FactStoreError {
        if let Some(database_error) = source.as_db_error() {
            if database_error.code() == &SqlState::UNIQUE_VIOLATION {
                return conflict(database_error.message().to_owned());
            }
        }
        let error = FactStoreError::Unavailable(source);
        self.record_unavailable(&error);
        error
    }

    /// A pool connection and the prepared form of `sql` on it.
    async fn statement(&self, sql: &str) -> Result<(PooledGuard<'_>, Statement), FactStoreError> {
        let mut guard = self.connect().await?;
        match guard.connection()?.prepared(sql).await {
            Ok(statement) => Ok((guard, statement)),
            Err(source) => Err(self.statement_error(source)),
        }
    }

    /// A statement the server refused is dropped from the connection's cache,
    /// so a schema change re-prepares it on the next use.
    fn finish<T>(
        &self,
        guard: &mut PooledGuard<'_>,
        sql: &str,
        outcome: Result<T, tokio_postgres::Error>,
    ) -> Result<T, FactStoreError> {
        outcome.map_err(|source| {
            if let Ok(connection) = guard.connection() {
                connection.statements.remove(sql);
            }
            self.statement_error(source)
        })
    }

    async fn query(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<Row>, FactStoreError> {
        let (mut guard, statement) = self.statement(sql).await?;
        let outcome = guard
            .client()?
            .query(&statement, params)
            .trace_postgres("query")
            .await;
        self.finish(&mut guard, sql, outcome)
    }

    async fn query_opt(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, FactStoreError> {
        let (mut guard, statement) = self.statement(sql).await?;
        let outcome = guard
            .client()?
            .query_opt(&statement, params)
            .trace_postgres("query_opt")
            .await;
        self.finish(&mut guard, sql, outcome)
    }

    async fn execute(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, FactStoreError> {
        let (mut guard, statement) = self.statement(sql).await?;
        let outcome = guard
            .client()?
            .execute(&statement, params)
            .trace_postgres("execute")
            .await;
        self.finish(&mut guard, sql, outcome)
    }

    // -- orders ------------------------------------------------------------

    pub async fn order_by_client_id(
        &self,
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        client_order_id: &str,
    ) -> Result<Option<StoredOrder>, FactStoreError> {
        let account = required_account(scope)?;
        let venue = venue_label(required_instrument_venue(instrument)?);
        let wallet = wallet_label(scope.wallet)?;
        if exi_venues::venue_registry::placement_identity_semantics(
            required_instrument_venue(instrument)?,
            required_market(instrument)?,
        ) != v1::PlacementIdentitySemantics::UniqueClientId
        {
            return Err(invalid("a nonunique client label is not an order selector"));
        }
        let row = self
            .query_opt(
                &order_select(client_order_id_is!("$5")),
                &[
                    &venue,
                    &account.account_uid,
                    &wallet,
                    &instrument.venue_symbol,
                    &client_order_id,
                ],
            )
            .await?;
        match row {
            Some(row) => Ok(Some(stored_order(&row)?)),
            None => Ok(None),
        }
    }

    pub async fn order_by_exchange_id(
        &self,
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        exchange_order_id: &str,
    ) -> Result<Option<StoredOrder>, FactStoreError> {
        let account = required_account(scope)?;
        let venue = venue_label(required_instrument_venue(instrument)?);
        let wallet = wallet_label(scope.wallet)?;
        let row = self
            .query_opt(
                &order_select("exchange_order_id = $5"),
                &[
                    &venue,
                    &account.account_uid,
                    &wallet,
                    &instrument.venue_symbol,
                    &exchange_order_id,
                ],
            )
            .await?;
        match row {
            Some(row) => Ok(Some(stored_order(&row)?)),
            None => Ok(None),
        }
    }

    /// Upsert one venue order fact. A terminal order never returns to a live
    /// state: the venue's own terminal fact ends the state ladder. Answers
    /// `true` when the order row is terminal and this live state was not
    /// applied to it; the update still joins the order's update history.
    pub async fn upsert_venue_order(
        &self,
        record: &v1::OrderRecord,
        observed_at: &v1::Timestamp,
    ) -> Result<bool, FactStoreError> {
        let mut immutable = record.clone();
        immutable.observed_at = None;
        immutable.freshness = None;
        immutable.namespace = None;
        let bytes = immutable.encode_to_vec();
        let hash = format!("{:x}", Sha256::digest(&bytes));
        let reference = record
            .order
            .as_ref()
            .ok_or_else(|| invalid("order record carries no order reference"))?;
        let scope = required_scope(reference.account_scope.as_ref())?;
        let instrument = required_instrument(reference.instrument.as_ref())?;
        let state = known_order_state(record.state)?;
        let client_id_unique = exi_venues::venue_registry::placement_identity_semantics(
            required_instrument_venue(instrument)?,
            required_market(instrument)?,
        ) == v1::PlacementIdentitySemantics::UniqueClientId;
        if !client_id_unique && reference.exchange_order_id.is_none() {
            return Err(invalid(
                "a nonunique client label requires the venue order ID",
            ));
        }
        let terminal_reason = match record.terminal_reason {
            Some(reason) => Some(known_terminal_reason(reason)?),
            None => None,
        };
        // The schema declares no terminal-time column. A terminal order's own
        // venue time is the venue's time for the source event that ended the
        // order, and `source_time` is exactly that column, so the terminal time
        // is carried there rather than invented.
        let source_time = record.source_time.as_ref().or(record.terminal_at.as_ref());
        let (size, size_kind) = match record.original_size.as_ref() {
            Some(size) => {
                let (text, variant) = request_size_text(size)?;
                (Some(text), Some(variant))
            }
            None => (None, None),
        };
        let price = record.price.as_ref().map(decimal_text).transpose()?;
        let constraint = record
            .execution_constraint
            .map(order_execution_constraint_name)
            .transpose()?;
        let venue_cumulative = record
            .venue_cumulative_filled_quantity
            .as_ref()
            .map(decimal_text)
            .transpose()?;
        let exchange_order_id = reference.exchange_order_id.as_deref();
        let client_order_id = reference.client_order_id.as_deref();
        if exchange_order_id.is_none() && client_order_id.is_none() {
            return Err(invalid(
                "order record carries neither a client order id nor a venue order id",
            ));
        }
        let account = required_account(scope)?;
        let wallet = wallet_label(scope.wallet)?;
        let venue = venue_label(required_instrument_venue(instrument)?);
        let observed = to_offset_date_time(observed_at)?;
        let state_name = order_state_name(state)?;
        let terminal_reason_text = terminal_reason.map(terminal_reason_name).transpose()?;
        let source = source_time.map(to_offset_date_time).transpose()?;
        let side = optional_side_name(record.side)?;
        let order_type = optional_order_type_name(record.order_type)?;
        let position_side = optional_position_side_name(record.position_side)?;
        let position_side_origin = record
            .position_side_origin
            .map(value_origin_name)
            .transpose()?
            .flatten();
        let command_id: Option<&str> = None;
        let session_id: Option<&str> = None;
        let namespace = record
            .namespace
            .as_deref()
            .filter(|namespace| !namespace.is_empty())
            .map_or_else(
                || {
                    self.namespaces
                        .owner(account.venue, client_order_id.unwrap_or(""))
                },
                str::to_owned,
            );
        let provenance = if namespace == "foreign" {
            "unproved"
        } else {
            "native-client-id"
        };
        let source_time_kind = source_time.map(|time| time.kind);
        self.execute(
            ORDER_UPDATE_INSERT,
            &[
                &venue,
                &account.account_uid,
                &wallet,
                &market_label(required_market(instrument)?),
                &instrument.instrument_id,
                &instrument.venue_symbol,
                &client_order_id,
                &exchange_order_id,
                &state_name,
                &terminal_reason_text,
                &side,
                &order_type,
                &size,
                &size_kind,
                &price,
                &constraint,
                &position_side,
                &record.reduce_only,
                &Option::<String>::None,
                &Option::<String>::None,
                &command_id,
                &session_id,
                &record.venue_status,
                &venue_cumulative,
                &source,
                &observed,
                &namespace,
                &provenance,
                &source_time_kind,
                &position_side_origin,
                &hash,
                &bytes,
            ],
        )
        .await?;
        // The order this fact belongs to is the row its venue id names, or the
        // row its client order id names. Two deliveries of the same truth can
        // arrive at once (a private event and a targeted read), so a losing
        // insert is not a conflict: it re-resolves and updates.
        for attempt in 0..2 {
            let Some(identity) = self
                .find_order_row(scope, instrument, exchange_order_id, client_order_id)
                .await?
            else {
                let inserted = self
                    .execute(
                        ORDER_INSERT,
                        &[
                            &venue,
                            &account.account_uid,
                            &wallet,
                            &market_label(required_market(instrument)?),
                            &instrument.instrument_id,
                            &instrument.venue_symbol,
                            &client_order_id,
                            &exchange_order_id,
                            &state_name,
                            &terminal_reason_text,
                            &side,
                            &order_type,
                            &size,
                            &size_kind,
                            &price,
                            &constraint,
                            &position_side,
                            &record.reduce_only,
                            // A venue order fact was not built from a placement
                            // request, so it records no request margin selector.
                            // A row it creates this way stays distinguishable
                            // from one that recorded them.
                            &Option::<String>::None,
                            &Option::<String>::None,
                            &command_id,
                            &session_id,
                            &record.venue_status,
                            &venue_cumulative,
                            &source,
                            &observed,
                            &namespace,
                            &provenance,
                            &source_time_kind,
                            &position_side_origin,
                            &hash,
                            &client_id_unique,
                        ],
                    )
                    .await?;
                if inserted == 1 {
                    return Ok(false);
                }
                continue;
            };
            // Use the identity that found the row so a later venue observation
            // can add its exchange ID to an existing client-ID observation.
            let (sql, identity_value) = match &identity {
                OrderRowIdentity::Exchange(exchange_order_id) => {
                    (ORDER_UPDATE_BY_EXCHANGE_ID, exchange_order_id.as_str())
                }
                OrderRowIdentity::Client(client_order_id) => {
                    (ORDER_UPDATE_BY_CLIENT_ID, client_order_id.as_str())
                }
            };
            let affected = self
                .execute(
                    sql,
                    &[
                        &state_name,
                        &terminal_reason_text,
                        &exchange_order_id,
                        &side,
                        &order_type,
                        &size,
                        &price,
                        &constraint,
                        &position_side,
                        &record.reduce_only,
                        &record.venue_status,
                        &venue_cumulative,
                        &source,
                        &observed,
                        &venue,
                        &account.account_uid,
                        &wallet,
                        &instrument.venue_symbol,
                        &identity_value,
                        // $21: the variant the venue fact's own size is stated
                        // in, moving with $6 so the stored pair stays one pair.
                        &size_kind,
                        &namespace,
                        &provenance,
                        &source_time_kind,
                        &instrument.instrument_id,
                        &market_label(required_market(instrument)?),
                        // $26: moves with the side in $9.
                        &position_side_origin,
                        &hash,
                        // $28: fills a client ID the row does not yet state.
                        &client_order_id,
                    ],
                )
                .await?;
            if affected == 1 {
                return Ok(false);
            }
            if affected == 0 {
                // The update matched nothing: the row is terminal against a live
                // state, or holds a newer state on the same clock.
                if state_name == "TERMINAL" {
                    return Ok(false);
                }
                let terminal = match &identity {
                    OrderRowIdentity::Exchange(_) => ORDER_TERMINAL_BY_EXCHANGE_ID,
                    OrderRowIdentity::Client(_) => ORDER_TERMINAL_BY_CLIENT_ID,
                };
                return Ok(self
                    .query_opt(
                        terminal,
                        &[
                            &venue,
                            &account.account_uid,
                            &wallet,
                            &instrument.venue_symbol,
                            &instrument.instrument_id,
                            &market_label(required_market(instrument)?),
                            &identity_value,
                        ],
                    )
                    .await?
                    .is_some());
            }
            if attempt == 1 {
                break;
            }
        }
        Err(conflict(
            "the venue order fact did not land on a durable order row",
        ))
    }

    /// Whether an order row selected by `identity` exists in this scope. The
    /// probe reads no column and validates nothing; `find_order_row` records
    /// what the update does with a row a read would refuse.
    async fn order_row_exists(
        &self,
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        identity: &str,
        value: &str,
    ) -> Result<bool, FactStoreError> {
        let account = required_account(scope)?;
        Ok(self
            .query_opt(
                &order_exists(identity),
                &[
                    &venue_label(required_instrument_venue(instrument)?),
                    &account.account_uid,
                    &wallet_label(scope.wallet)?,
                    &instrument.venue_symbol,
                    &value,
                ],
            )
            .await?
            .is_some())
    }

    /// The identity of the stored order row this venue fact belongs to, if one
    /// exists.
    ///
    /// The identity is a presence probe, not a read: it neither decodes the
    /// row nor validates its labels, observation time or stored fact. A row
    /// that matches reaches the update without that validation, where a read
    /// would have refused it. The update replaces `observed_at` and
    /// `source_fact_sha256` and fills the columns the venue fact states; a row
    /// whose recorded market or instrument differs from the fact takes no
    /// update.
    async fn find_order_row(
        &self,
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        exchange_order_id: Option<&str>,
        client_order_id: Option<&str>,
    ) -> Result<Option<OrderRowIdentity>, FactStoreError> {
        if let Some(exchange_order_id) = exchange_order_id {
            if self
                .order_row_exists(
                    scope,
                    instrument,
                    "exchange_order_id = $5",
                    exchange_order_id,
                )
                .await?
            {
                return Ok(Some(OrderRowIdentity::Exchange(
                    exchange_order_id.to_owned(),
                )));
            }
        }
        if let Some(client_order_id) = client_order_id.filter(|_| {
            exi_venues::venue_registry::placement_identity_semantics(
                v1::ExiVenue::try_from(instrument.venue).unwrap_or_default(),
                v1::MarketType::try_from(instrument.market_type).unwrap_or_default(),
            ) == v1::PlacementIdentitySemantics::UniqueClientId
        }) {
            if self
                .order_row_exists(
                    scope,
                    instrument,
                    client_order_id_is!("$5"),
                    client_order_id,
                )
                .await?
            {
                return Ok(Some(OrderRowIdentity::Client(client_order_id.to_owned())));
            }
        }
        Ok(None)
    }

    /// Venue-reported live orders; retained legacy requests are excluded.
    pub async fn open_orders(
        &self,
        scope: &v1::ExecutionAccountScope,
        instrument: Option<&v1::InstrumentIdentity>,
    ) -> Result<Vec<StoredOrder>, FactStoreError> {
        let account = required_account(scope)?;
        let sql = format!(
            "SELECT {ORDER_COLUMNS} FROM exi.orders
             WHERE venue = $1 AND account_uid = $2
               AND wallet = $3 AND state = 'LIVE'
               AND ($4::text IS NULL OR venue_symbol = $4)
             ORDER BY observed_at DESC, venue_symbol,
                      COALESCE(client_order_id, exchange_order_id)"
        );
        let venue = venue_label(required_account_venue(account)?);
        let wallet = wallet_label(scope.wallet)?;
        let venue_symbol = instrument.map(|instrument| instrument.venue_symbol.as_str());
        let rows = self
            .query(
                &sql,
                &[&venue, &account.account_uid, &wallet, &venue_symbol],
            )
            .await?;
        rows.iter().map(stored_order).collect()
    }

    /// The requested execution facts of one order, newest first.
    pub async fn order_executions(
        &self,
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        client_order_id: Option<&str>,
        exchange_order_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<v1::FillRecord>, FactStoreError> {
        let mut fills = Vec::new();
        self.for_each_execution(
            scope,
            instrument,
            client_order_id,
            exchange_order_id,
            Some(limit),
            |fill| {
                fills.push(fill);
                Ok(())
            },
        )
        .await?;
        Ok(fills)
    }

    /// Stream one order's execution facts, newest first, into `each` while
    /// this read holds its pool connection.
    async fn for_each_execution(
        &self,
        scope: &v1::ExecutionAccountScope,
        instrument: &v1::InstrumentIdentity,
        client_order_id: Option<&str>,
        exchange_order_id: Option<&str>,
        limit: Option<i64>,
        mut each: impl FnMut(v1::FillRecord) -> Result<(), FactStoreError>,
    ) -> Result<(), FactStoreError> {
        let account = required_account(scope)?;
        let sql = format!(
            "SELECT {EXECUTION_COLUMNS} FROM exi.executions
             WHERE venue = $1 AND account_uid = $2
               AND wallet = $3 AND instrument_id = $4 AND market_type = $8
               AND ($5::text IS NULL OR client_order_id = $5)
               AND ($6::text IS NULL OR exchange_order_id = $6)
             ORDER BY transact_time DESC, trade_id DESC
             LIMIT $7"
        );
        let venue = venue_label(required_instrument_venue(instrument)?);
        let wallet = wallet_label(scope.wallet)?;
        let market = market_label(required_market(instrument)?);
        let (mut guard, statement) = self.statement(&sql).await?;
        let params: &[&(dyn ToSql + Sync)] = &[
            &venue,
            &account.account_uid,
            &wallet,
            &instrument.instrument_id,
            &client_order_id,
            &exchange_order_id,
            &limit,
            &market,
        ];
        let outcome = guard
            .client()?
            .query_raw(&statement, params.iter().copied())
            .trace_postgres("query_raw")
            .await;
        let rows = self.finish(&mut guard, &sql, outcome)?;
        futures_util::pin_mut!(rows);
        while let Some(row) = rows
            .try_next()
            .await
            .map_err(|error| self.statement_error(error))?
        {
            each(stored_fill(&row)?)?;
        }
        Ok(())
    }

    /// Build an order from retained source facts. Derived execution totals
    /// use every fill; venue-stated totals keep their source authority.
    ///
    /// `request_size` is the caller's exact placement size while this process
    /// still holds it, and it wins: the request is the authority for the size
    /// the caller wrote. Otherwise the record reports the row's own stored pair,
    /// whose value and kind are written together — the caller's request for a
    /// row that recorded one, the venue's own size for a row EXI never placed.
    pub async fn order_record(
        &self,
        stored: &StoredOrder,
        request_size: Option<&v1::OrderSize>,
    ) -> Result<v1::OrderRecord, FactStoreError> {
        if stored.state == v1::OrderState::Terminal {
            let fact = stored
                .source_fact
                .as_ref()
                .ok_or_else(|| invalid("terminal order lacks a proved immutable source fact"))?;
            match (&fact.terminal_at, fact.terminal_time_absence) {
                (Some(time), None) if time.kind == v1::TimestampKind::SourceEvent as i32 => {}
                (None, Some(value))
                    if value == v1::TerminalTimeAbsence::NativeNotProvided as i32 => {}
                _ => {
                    return Err(invalid(
                        "terminal source fact does not establish its source clock or typed absence",
                    ));
                }
            }
        }
        let mut executed = ExactSum::default();
        let mut quoted = ExactSum::default();
        self.for_each_execution(
            &stored.account_scope,
            &stored.instrument,
            stored.client_order_id.as_deref(),
            stored.exchange_order_id.as_deref(),
            None,
            |fill| {
                executed.add(
                    fill.quantity
                        .as_ref()
                        .ok_or_else(|| invalid("stored execution carries no quantity"))?,
                )?;
                quoted.add(
                    fill.quote_quantity
                        .as_ref()
                        .ok_or_else(|| invalid("stored execution carries no quote quantity"))?,
                )?;
                Ok(())
            },
        )
        .await?;
        let folded_executed = executed.into_exact_decimal()?;
        let mut folded_quote = Some(quoted.into_exact_decimal()?);
        // Source-stated economics remain the order's authority even when the
        // same lane also publishes ordinary fills. A partial local fill walk
        // must not replace a native total with zero or a smaller projection.
        let source = stored.source_fact.as_ref();
        if let Some(native) = source.and_then(|fact| fact.executed_quantity.as_ref()) {
            let matches = crate::venue::compare_venue_decimals(native, &folded_executed)
                .map_err(|error| invalid(error.to_string()))?
                == std::cmp::Ordering::Equal;
            if !matches {
                folded_quote = None;
            }
        }
        let executed_quantity = Some(
            source
                .and_then(|fact| fact.executed_quantity.clone())
                .unwrap_or(folded_executed),
        );
        let source_quote = source.and_then(|fact| fact.cumulative_quote_quantity.clone());
        let cumulative_quote_quantity_origin = if source_quote.is_some() {
            source.and_then(|fact| fact.cumulative_quote_quantity_origin)
        } else {
            folded_quote
                .as_ref()
                .map(|_| v1::ValueOrigin::Derived as i32)
        };
        let cumulative_quote_quantity = source_quote.or(folded_quote);
        // The row keeps the variant its size is denominated in, so a caller's
        // quote-denominated placement is never read back as a base quantity.
        let original_size = match request_size {
            Some(size) => Some(size.clone()),
            None => stored.original_size.as_ref().map(|value| v1::OrderSize {
                size: Some(match stored.original_size_kind.as_deref() {
                    Some("QUOTE") => v1::order_size::Size::QuoteQuantity(value.clone()),
                    _ => v1::order_size::Size::BaseQuantity(value.clone()),
                }),
            }),
        };
        let position_side_origin = stored.position_side.map(|_| {
            let origin = match stored.position_side_origin {
                Some(origin) => origin,
                // No venue states a spot order's position side; it is the
                // market's structure.
                None if stored.instrument.market_type == v1::MarketType::Spot as i32 => {
                    v1::ValueOrigin::Derived
                }
                None => v1::ValueOrigin::Unrecorded,
            };
            origin as i32
        });
        Ok(v1::OrderRecord {
            cumulative_quote_quantity_origin,
            position_side_origin,
            order: Some(v1::OrderReference {
                account_scope: Some(stored.account_scope.clone()),
                instrument: Some(stored.instrument.clone()),
                client_order_id: stored.client_order_id.clone(),
                exchange_order_id: stored.exchange_order_id.clone(),
            }),
            side: stored.side.map(i32::from),
            order_type: stored.order_type.map(i32::from),
            original_size,
            price: stored.price.clone(),
            execution_constraint: stored.execution_constraint.map(i32::from),
            expires_at: stored
                .source_fact
                .as_ref()
                .and_then(|fact| fact.expires_at.clone()),
            executed_quantity,
            cumulative_quote_quantity,
            state: stored.state as i32,
            position_side: stored.position_side.map(i32::from),
            reduce_only: stored.reduce_only,
            venue_status: stored.venue_status.clone(),
            terminal_reason: stored.terminal_reason.map(i32::from),
            terminal_at: stored
                .source_fact
                .as_ref()
                .and_then(|fact| fact.terminal_at.clone()),
            terminal_time_absence: stored
                .source_fact
                .as_ref()
                .and_then(|fact| fact.terminal_time_absence),
            venue_cumulative_filled_quantity: stored.venue_cumulative_filled_quantity.clone(),
            observed_at: Some(timestamp_with_kind(
                &stored.observed_at,
                v1::TimestampKind::Producer,
            )),
            source_time: match &stored.source_fact {
                Some(fact) => fact.source_time.clone(),
                None => stored
                    .source_time
                    .as_ref()
                    .zip(stored.source_time_kind)
                    .map(|(value, kind)| v1::Timestamp {
                        kind,
                        ..value.clone()
                    }),
            },
            namespace: Some(stored.namespace.clone()),
            freshness: None,
        })
    }

    /// Retain each source version under its stable native entry identity. A
    /// conflicting version is durable before the conflict is reported; it is
    /// never folded into positive fills or overwritten.
    pub async fn record_native_execution_entry(
        &self,
        scope: &v1::ExecutionAccountScope,
        entry: &v1::NativeExecutionEntry,
        observed_at: &v1::Timestamp,
    ) -> Result<bool, FactStoreError> {
        scope
            .validate_contract()
            .map_err(|error| invalid(error.to_string()))?;
        entry
            .validate_contract()
            .map_err(|error| invalid(error.to_string()))?;
        let account = required_account(scope)?;
        let instrument = required_instrument(entry.instrument.as_ref())?;
        if account.venue != instrument.venue {
            return Err(invalid("native entry belongs to another venue"));
        }
        let mut source = entry.clone();
        source.observed_at = None;
        source.namespace = None;
        source.client_order_id = None;
        let bytes = source.encode_to_vec();
        let digest = format!("{:x}", Sha256::digest(&bytes));
        let namespace = entry
            .namespace
            .as_deref()
            .filter(|namespace| !namespace.is_empty())
            .map_or_else(
                || {
                    self.namespaces.owner(
                        account.venue,
                        entry.client_order_id.as_deref().unwrap_or(""),
                    )
                },
                str::to_owned,
            );
        let source_ns = entry
            .trade_time
            .as_ref()
            .map(|time| {
                to_offset_date_time(time).map(|time| time.unix_timestamp_nanos().to_string())
            })
            .transpose()?;
        let venue = venue_label(required_instrument_venue(instrument)?);
        let wallet = wallet_label(scope.wallet)?;
        let market = market_label(required_market(instrument)?);
        let observed = to_offset_date_time(observed_at)?;
        let inserted = self.execute(
            "INSERT INTO exi.native_execution_entries (venue, account_uid, wallet, market_type, instrument_id, venue_symbol, entry_id, native_kind, source_sha256, source_bytes, source_time_ns, observed_at, namespace, client_order_id, exchange_order_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::text::numeric,$12,$13,$14,$15) ON CONFLICT (venue, account_uid, wallet, market_type, instrument_id, entry_id, source_sha256) DO UPDATE SET namespace=EXCLUDED.namespace, client_order_id=EXCLUDED.client_order_id WHERE EXCLUDED.client_order_id IS NOT NULL AND (exi.native_execution_entries.client_order_id IS DISTINCT FROM EXCLUDED.client_order_id OR exi.native_execution_entries.namespace IS DISTINCT FROM EXCLUDED.namespace)",
            &[&venue, &account.account_uid, &wallet, &market, &instrument.instrument_id, &instrument.venue_symbol,
              &entry.entry_id, &entry.native_kind, &digest, &bytes, &source_ns, &observed, &namespace,
              &entry.client_order_id, &entry.exchange_order_id],
        ).await?;
        let rows = self.query(
            "SELECT source_sha256 FROM exi.native_execution_entries WHERE venue=$1 AND account_uid=$2 AND wallet=$3 AND market_type=$4 AND instrument_id=$5 AND entry_id=$6 LIMIT 2",
            &[&venue, &account.account_uid, &wallet, &market, &instrument.instrument_id, &entry.entry_id],
        ).await?;
        if rows.len() > 1 {
            return Err(conflict(format!(
                "native entry {} has conflicting retained source versions",
                entry.entry_id
            )));
        }
        Ok(inserted == 1)
    }

    /// Bounded native entry read. No source time is fabricated for a timeless
    /// entry; time-window reads include only entries with stated source clocks.
    pub async fn native_execution_entries(
        &self,
        request: &v1::GetFillsRequest,
    ) -> Result<Vec<v1::NativeExecutionEntry>, FactStoreError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let account = required_account(scope)?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let venue = venue_label(required_instrument_venue(instrument)?);
        let wallet = wallet_label(scope.wallet)?;
        let market = market_label(required_market(instrument)?);
        let source_ns = |time: &v1::Timestamp| {
            to_offset_date_time(time).map(|time| time.unix_timestamp_nanos().to_string())
        };
        let start = request.start_time.as_ref().map(source_ns).transpose()?;
        let end = request
            .end_time_exclusive
            .as_ref()
            .map(source_ns)
            .transpose()?;
        let namespace = request
            .context
            .as_ref()
            .and_then(|context| context.namespace.as_deref());
        let limit = i64::from(request.limit);
        let rows = self.query(
            &format!("{NATIVE_ENTRY_SELECT} WHERE venue=$1 AND account_uid=$2 AND wallet=$3 AND market_type=$4 AND instrument_id=$5 AND ($6::text IS NULL OR client_order_id=$6) AND ($7::text IS NULL OR exchange_order_id=$7) AND ($8::text IS NULL OR source_time_ns >= $8::numeric) AND ($9::text IS NULL OR source_time_ns < $9::numeric) AND ($10::text IS NULL OR namespace=$10) ORDER BY source_time_ns DESC NULLS LAST, entry_id DESC LIMIT $11"),
            &[&venue, &account.account_uid, &wallet, &market, &instrument.instrument_id, &request.client_order_id,
              &request.exchange_order_id, &start, &end, &namespace, &limit],
        ).await?;
        rows.iter().map(stored_native_entry).collect()
    }

    pub(crate) async fn native_execution_entries_window_page(
        &self,
        request: &v1::GetFillsWindowRequest,
        after: Option<&HistoryCursor>,
    ) -> Result<(Vec<v1::NativeExecutionEntry>, Option<HistoryCursor>), FactStoreError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let account = required_account(scope)?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let start = request
            .start_time
            .as_ref()
            .ok_or_else(|| invalid("native entry window lacks start"))?;
        let end = request
            .end_time_exclusive
            .as_ref()
            .ok_or_else(|| invalid("native entry window lacks end"))?;
        let namespace = request
            .context
            .as_ref()
            .and_then(|context| context.namespace.as_deref());
        let rows = self
            .query(
                &native_window_statement(),
                &[
                    &venue_label(required_account_venue(account)?),
                    &account.account_uid,
                    &wallet_label(scope.wallet)?,
                    &market_label(required_market(instrument)?),
                    &instrument.instrument_id,
                    &to_offset_date_time(start)?
                        .unix_timestamp_nanos()
                        .to_string(),
                    &to_offset_date_time(end)?.unix_timestamp_nanos().to_string(),
                    &namespace,
                    &after.map(|cursor| cursor.time_ns.as_str()),
                    &after.map(|cursor| cursor.id.as_str()),
                ],
            )
            .await?;
        let cursor = rows.last().map(|row| HistoryCursor {
            time_ns: row.get("window_time_ns"),
            id: row.get("entry_id"),
        });
        Ok((
            rows.iter()
                .map(stored_native_entry)
                .collect::<Result<_, _>>()?,
            cursor,
        ))
    }

    // -- executions --------------------------------------------------------

    /// Store one execution fact per account, wallet, market,
    /// canonical instrument and venue trade id.
    ///
    /// An insert-only fill is one autocommit statement through the cached
    /// prepared statement. A fill the record already holds takes the
    /// transaction that reads its row `FOR UPDATE` and applies the attribution
    /// and metadata enrichment the repeat can prove; the row lock holds until
    /// that transaction commits, so a concurrent delivery never observes a
    /// half-enriched execution. Returns true for a new fact or newly proved
    /// ownership, which must reach subscribers that could not see the foreign
    /// record.
    pub async fn record_execution(
        &self,
        scope: &v1::ExecutionAccountScope,
        fill: &v1::FillRecord,
        observed_at: &v1::Timestamp,
    ) -> Result<bool, FactStoreError> {
        let insert = ExecutionInsert::new(&self.namespaces, scope, fill, observed_at)?;
        if self.execute(EXECUTION_INSERT, &insert.params()).await? == 1 {
            return Ok(true);
        }
        self.reconcile_execution(&insert).await
    }

    /// Store fills as `record_execution` does, in order, on one connection.
    /// Each insert is its own autocommit statement, sent without waiting for
    /// the answer to the one before, so the round trips overlap while the
    /// server runs the inserts in the order sent. A fill the record already
    /// holds then takes the conflict transaction on its own. The answers come
    /// back in input order; the outer error is a connection or statement that
    /// failed before any fill was sent.
    pub(crate) async fn record_executions(
        &self,
        fills: &[(&v1::ExecutionAccountScope, &v1::FillRecord)],
        observed_at: &v1::Timestamp,
    ) -> Result<Vec<Result<bool, FactStoreError>>, FactStoreError> {
        let inserts: Vec<Result<ExecutionInsert<'_>, FactStoreError>> = fills
            .iter()
            .map(|(scope, fill)| ExecutionInsert::new(&self.namespaces, scope, fill, observed_at))
            .collect();
        let sent = {
            let (mut guard, statement) = self.statement(EXECUTION_INSERT).await?;
            let outcomes = {
                let client = &*guard.client()?;
                futures_util::future::join_all(inserts.iter().filter_map(|insert| {
                    let insert = insert.as_ref().ok()?;
                    let statement = &statement;
                    Some(async move {
                        let params = insert.params();
                        client
                            .execute(statement, &params)
                            .trace_postgres("execute")
                            .await
                    })
                }))
                .await
            };
            outcomes
                .into_iter()
                .map(|outcome| self.finish(&mut guard, EXECUTION_INSERT, outcome))
                .collect::<Vec<_>>()
        };
        let mut sent = sent.into_iter();
        let mut answers = Vec::with_capacity(inserts.len());
        for insert in inserts {
            answers.push(match insert {
                Err(error) => Err(error),
                Ok(insert) => match sent.next() {
                    Some(Ok(1)) => Ok(true),
                    Some(Ok(_)) => self.reconcile_execution(&insert).await,
                    Some(Err(error)) => Err(error),
                    None => Err(invalid("a valid fill was not sent")),
                },
            });
        }
        Ok(answers)
    }

    /// The insert lost to the row already under this identity. Read that row
    /// under a lock and apply what this delivery proves as one unit.
    async fn reconcile_execution(
        &self,
        insert: &ExecutionInsert<'_>,
    ) -> Result<bool, FactStoreError> {
        let ExecutionInsert {
            fill,
            instrument,
            venue,
            account_uid,
            wallet,
            provenance,
            quote_quantity_origin,
            is_maker_origin,
            ..
        } = *insert;
        let namespace = insert.namespace.as_str();
        let mut guard = self.connect().await?;
        let for_update_sql = execution_for_update_statement();
        let for_update = guard
            .connection()?
            .prepared(&for_update_sql)
            .await
            .map_err(statement_failure)?;
        let attribution = guard
            .connection()?
            .prepared(EXECUTION_ATTRIBUTION_ENRICHMENT)
            .await
            .map_err(statement_failure)?;
        let metadata = guard
            .connection()?
            .prepared(EXECUTION_METADATA_ENRICHMENT)
            .await
            .map_err(statement_failure)?;
        let quote = guard
            .connection()?
            .prepared(EXECUTION_QUOTE_ENRICHMENT)
            .await
            .map_err(statement_failure)?;
        let maker = guard
            .connection()?
            .prepared(EXECUTION_IS_MAKER_ENRICHMENT)
            .await
            .map_err(statement_failure)?;
        let outcome: Result<bool, FactStoreError> = async {
            let client = guard.client()?;
            let transaction = client
                .transaction()
                .trace_postgres("transaction")
                .await
                .map_err(statement_failure)?;
            let existing = transaction
                .query_opt(
                    &for_update,
                    &[
                        &venue,
                        &account_uid,
                        &wallet,
                        &instrument.instrument_id,
                        &fill.trade_id,
                        &market_label(required_market(instrument)?),
                    ],
                )
                .trace_postgres("query_opt")
                .await
                .map_err(statement_failure)?;
            let Some(existing) = existing else {
                return Err(conflict(
                    "a unique conflict left no execution under the full execution identity",
                ));
            };
            let stored = stored_fill(&existing)?;
            if !fills_agree(&stored, fill)? {
                return Err(conflict(format!(
                    "venue trade id {} already names different execution economics",
                    fill.trade_id
                )));
            }
            let stored_namespace = required_text(&existing, "namespace")?;
            if stored_namespace != "foreign"
                && namespace != "foreign"
                && stored_namespace != namespace
            {
                return Err(conflict(
                    "execution ownership conflicts with its recorded namespace",
                ));
            }
            let attribution_enriched = (stored.client_order_id.is_empty()
                && !fill.client_order_id.is_empty())
                || (stored_namespace == "foreign" && namespace != "foreign");
            if attribution_enriched {
                transaction
                    .execute(
                        &attribution,
                        &[
                            &venue,
                            &account_uid,
                            &wallet,
                            &market_label(required_market(instrument)?),
                            &instrument.instrument_id,
                            &fill.trade_id,
                            &fill.client_order_id,
                            &namespace,
                            &provenance,
                        ],
                    )
                    .trace_postgres("execute")
                    .await
                    .map_err(statement_failure)?;
            }
            let execution_metadata_enriched = (stored.native_execution_type.is_none()
                && fill.native_execution_type.is_some())
                || (stored.forced_cause.is_none() && fill.forced_cause.is_some())
                || (stored.position_side.is_none() && fill.position_side.is_some())
                || (stored.realized_pnl.is_none() && fill.realized_pnl.is_some())
                || (stored.realized_pnl_asset.is_none() && fill.realized_pnl_asset.is_some());
            if execution_metadata_enriched {
                let cause = fill
                    .forced_cause
                    .map(|value| {
                        v1::ForcedExecutionCause::try_from(value).map(|cause| cause.as_str_name())
                    })
                    .transpose()
                    .map_err(|_| invalid("execution forced cause is invalid"))?;
                transaction
                    .execute(
                        &metadata,
                        &[
                            &venue,
                            &account_uid,
                            &wallet,
                            &market_label(required_market(instrument)?),
                            &instrument.instrument_id,
                            &fill.trade_id,
                            &fill.native_execution_type,
                            &cause,
                            &fill
                                .position_side
                                .map(|value| {
                                    v1::PositionSide::try_from(value).map(|side| side.as_str_name())
                                })
                                .transpose()
                                .map_err(|_| invalid("execution position side is invalid"))?,
                            &fill.realized_pnl.as_ref().map(decimal_text).transpose()?,
                            &fill.realized_pnl_asset,
                        ],
                    )
                    .trace_postgres("execute")
                    .await
                    .map_err(statement_failure)?;
            }
            // A venue-stated quote amount replaces a derivation, never another venue fact.
            // Quote-only enrichment does not trigger publication.
            if stored.quote_quantity_origin == v1::ValueOrigin::Derived as i32
                && fill.quote_quantity_origin == v1::ValueOrigin::Venue as i32
            {
                transaction
                    .execute(
                        &quote,
                        &[
                            &venue,
                            &account_uid,
                            &wallet,
                            &market_label(required_market(instrument)?),
                            &instrument.instrument_id,
                            &fill.trade_id,
                            &insert.quote_quantity,
                            &quote_quantity_origin,
                        ],
                    )
                    .trace_postgres("execute")
                    .await
                    .map_err(statement_failure)?;
            }
            // A later observation that states the side of the book fills the gap
            // the first one left.
            if stored.is_maker.is_none() && fill.is_maker.is_some() {
                transaction
                    .execute(
                        &maker,
                        &[
                            &venue,
                            &account_uid,
                            &wallet,
                            &market_label(required_market(instrument)?),
                            &instrument.instrument_id,
                            &fill.trade_id,
                            &fill.is_maker,
                            &is_maker_origin,
                        ],
                    )
                    .trace_postgres("execute")
                    .await
                    .map_err(statement_failure)?;
            }
            transaction
                .commit()
                .trace_postgres("commit")
                .await
                .map_err(statement_failure)?;
            Ok(attribution_enriched || execution_metadata_enriched)
        }
        .await;
        // A statement the server refused may have been invalidated by a schema
        // change, and this path bypasses `finish`; drop every statement
        // prepared on the connection so the next use re-prepares it.
        if matches!(&outcome, Err(FactStoreError::Unavailable(_))) {
            if let Ok(connection) = guard.connection() {
                connection.statements.clear();
            }
        }
        outcome
    }

    /// A bounded newest-first record read with exact scope and optional time bounds.
    pub async fn fills(
        &self,
        request: &v1::GetFillsRequest,
    ) -> Result<Vec<v1::FillRecord>, FactStoreError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let account = required_account(scope)?;
        let start_ns = request
            .start_time
            .as_ref()
            .map(|time| {
                to_offset_date_time(time).map(|time| time.unix_timestamp_nanos().to_string())
            })
            .transpose()?;
        let end_ns = request
            .end_time_exclusive
            .as_ref()
            .map(|time| {
                to_offset_date_time(time).map(|time| time.unix_timestamp_nanos().to_string())
            })
            .transpose()?;
        let namespace = request
            .context
            .as_ref()
            .and_then(|context| context.namespace.as_deref());
        let rows = self.query(
            &format!("SELECT {EXECUTION_COLUMNS} FROM exi.executions
                WHERE venue = $1 AND account_uid = $2
                  AND wallet = $3 AND market_type = $4 AND instrument_id = $5
                  AND ($6::text IS NULL OR client_order_id = $6)
                  AND ($7::text IS NULL OR exchange_order_id = $7)
                  AND ($8::text IS NULL OR COALESCE(transact_time_ns, EXTRACT(EPOCH FROM transact_time)*1000000000) >= $8::text::numeric)
                  AND ($9::text IS NULL OR COALESCE(transact_time_ns, EXTRACT(EPOCH FROM transact_time)*1000000000) < $9::text::numeric)
                  AND ($10::text IS NULL OR namespace = $10)
                ORDER BY COALESCE(transact_time_ns, EXTRACT(EPOCH FROM transact_time)*1000000000) DESC, trade_id DESC LIMIT $11"),
            &[&venue_label(required_instrument_venue(instrument)?), &account.account_uid,
              &wallet_label(scope.wallet)?,
              &market_label(required_market(instrument)?), &instrument.instrument_id,
              &request.client_order_id, &request.exchange_order_id, &start_ns, &end_ns,
              &namespace, &i64::from(request.limit)],
        ).await?;
        rows.iter().map(stored_fill).collect()
    }

    // -- movements ---------------------------------------------------------

    /// Upsert a transfer a private event observed. The row it belongs to is the
    /// initiated one when the caller identity matches, and its own venue
    /// reference otherwise; either way one movement keeps one row.
    pub async fn upsert_observed_transfer(
        &self,
        record: &v1::TransferRecord,
        observed_at: &v1::Timestamp,
    ) -> Result<(), FactStoreError> {
        let account = required_account_identity(record.account.as_ref())?;
        let amount = required_decimal("transfer_record.amount", record.amount.as_ref())?;
        // A venue that states no status leaves the column as the venue last stated it.
        let status = record
            .status
            .map(known_transfer_status)
            .transpose()?
            .map(transfer_status_name);
        let update_time = record
            .update_time
            .as_ref()
            .ok_or_else(|| invalid("transfer record carries no update time"))?;
        let venue = venue_label(required_account_venue(account)?);
        let command_id = record
            .mutation
            .as_ref()
            .map(|mutation| mutation.command_id.as_str());
        let namespace = record.namespace.as_deref().unwrap_or("foreign");
        let provenance = if namespace == "foreign" {
            "unproved"
        } else {
            "venue-acknowledgement"
        };
        let mut guard = self.connect().await?;
        let client = guard.client()?;
        let transaction = client
            .transaction()
            .trace_postgres("transaction")
            .await
            .map_err(statement_failure)?;
        let existing = match command_id {
            Some(command_id) => transaction
                .query_opt(
                    &format!(
                        "SELECT {MOVEMENT_COLUMNS} FROM exi.movements
                             WHERE venue = $1 AND account_uid = $2
                               AND kind = 'TRANSFER' AND command_id = $3"
                    ),
                    &[&venue, &account.account_uid, &command_id],
                )
                .trace_postgres("query_opt")
                .await
                .map_err(statement_failure)?,
            None => None,
        };
        let existing = match (existing, record.exchange_transfer_id.as_deref()) {
            (Some(row), _) => Some(row),
            (None, Some(exchange_transfer_id)) => transaction
                .query_opt(
                    &format!(
                        "SELECT {MOVEMENT_COLUMNS} FROM exi.movements
                         WHERE venue = $1 AND account_uid = $2
                           AND exchange_transfer_id = $3"
                    ),
                    &[&venue, &account.account_uid, &exchange_transfer_id],
                )
                .trace_postgres("query_opt")
                .await
                .map_err(statement_failure)?,
            (None, None) => None,
        };
        match existing {
            Some(row) => {
                let stored = transfer_record(&row)?;
                if !decimal_values_agree(&required_text(&row, "amount")?, amount)?
                    || stored.asset != record.asset
                    || stored.source_wallet != record.source_wallet
                    || stored.destination_wallet != record.destination_wallet
                    || stored.namespace.as_deref().is_some_and(|owner| {
                        owner != "foreign" && namespace != "foreign" && owner != namespace
                    })
                {
                    return Err(conflict(
                        "an observed transfer names different economics under this movement identity",
                    ));
                }
                // The row the identity lookup found is the row this observation
                // resolves, by whichever identity found it.
                let stored_command_id: Option<String> = row.get("command_id");
                let stored_transfer_id: Option<String> = row.get("exchange_transfer_id");
                let (identity, value) = match stored_command_id.as_deref() {
                    Some(command_id) => ("command_id = $7", command_id),
                    None => (
                        "exchange_transfer_id = $7",
                        stored_transfer_id.as_deref().ok_or_else(|| {
                            invalid("an observed transfer carries no movement identity")
                        })?,
                    ),
                };
                transaction
                    .execute(
                        &format!(
                            "UPDATE exi.movements SET
                                 exchange_transfer_id = COALESCE($1, exchange_transfer_id),
                                 status = COALESCE($2, status), source_time = $3, observed_at = $4,
                                 namespace = CASE WHEN $8 = 'foreign' THEN namespace ELSE $8 END,
                                 namespace_provenance = CASE WHEN $8 = 'foreign' THEN namespace_provenance ELSE $9 END
                             WHERE venue = $5 AND account_uid = $6
                               AND kind = 'TRANSFER' AND {identity}"
                        ),
                        &[
                            &record.exchange_transfer_id,
                            &status,
                            &to_offset_date_time(update_time)?,
                            &to_offset_date_time(observed_at)?,
                            &venue,
                            &account.account_uid,
                            &value,
                            &namespace,
                            &provenance,
                        ],
                    ).trace_postgres("execute")
                    .await
                    .map_err(statement_failure)?;
            }
            None => {
                transaction
                    .execute(
                        "INSERT INTO exi.movements (
                             kind, venue, account_uid, wallet,
                             destination_wallet, asset, amount, status, exchange_transfer_id,
                             command_id, session_id, source_time, observed_at,
                             namespace, namespace_provenance
                         ) VALUES (
                             'TRANSFER', $1, $2,$3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14
                         )",
                        &[
                            &venue,
                            &account.account_uid,
                            &wallet_label(record.source_wallet)?,
                            &wallet_label(record.destination_wallet)?,
                            &record.asset,
                            &decimal_text(amount)?,
                            &status,
                            &record.exchange_transfer_id,
                            &command_id,
                            &Option::<&str>::None,
                            &to_offset_date_time(update_time)?,
                            &to_offset_date_time(observed_at)?,
                            &namespace,
                            &provenance,
                        ],
                    )
                    .trace_postgres("execute")
                    .await
                    .map_err(statement_failure)?;
            }
        }
        transaction
            .commit()
            .trace_postgres("commit")
            .await
            .map_err(statement_failure)?;
        Ok(())
    }

    /// The transfer movement named by its venue reference.
    pub async fn transfer_movement(
        &self,
        account: &v1::AccountIdentity,
        exchange_transfer_id: &str,
    ) -> Result<Option<v1::TransferRecord>, FactStoreError> {
        let venue = venue_label(required_account_venue(account)?);
        let row = self
            .query_opt(
                &format!(
                    "SELECT {MOVEMENT_COLUMNS} FROM exi.movements
                     WHERE venue = $1 AND account_uid = $2
                       AND kind = 'TRANSFER' AND exchange_transfer_id = $3"
                ),
                &[&venue, &account.account_uid, &exchange_transfer_id],
            )
            .await?;
        match row {
            Some(row) => Ok(Some(transfer_record(&row)?)),
            None => Ok(None),
        }
    }

    /// Upsert funding income keyed by the venue's own transaction id.
    pub(crate) async fn upsert_account_ledger(
        &self,
        record: &v1::AccountLedgerRecord,
        observed_at: &v1::Timestamp,
    ) -> Result<(), FactStoreError> {
        record
            .validate_contract()
            .map_err(|e| invalid(e.to_string()))?;
        let scope = record
            .account_scope
            .as_ref()
            .ok_or_else(|| invalid("ledger scope is absent"))?;
        let account = required_account(scope)?;
        let venue = venue_label(required_account_venue(account)?);
        let wallet = wallet_label(scope.wallet)?;
        let amount = required_decimal(
            "account_ledger.signed_amount",
            record.signed_amount.as_ref(),
        )?;
        let source_time = to_offset_date_time(
            record
                .source_time
                .as_ref()
                .ok_or_else(|| invalid("ledger source time is absent"))?,
        )?;
        self.execute(
            "INSERT INTO exi.account_ledger (venue, account_uid, wallet, native_kind, native_id, asset, signed_amount, source_time, order_id, transfer_id, funding_id, observed_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT DO NOTHING",
            &[&venue,&account.account_uid,&wallet,&record.native_kind,&record.native_id,&record.asset,&decimal_text(amount)?,&source_time,&record.order_id,&record.transfer_id,&record.funding_id,&to_offset_date_time(observed_at)?],
        ).await?;
        let row = self.query_opt(
            "SELECT asset,signed_amount,source_time,order_id,transfer_id,funding_id FROM exi.account_ledger
             WHERE venue=$1 AND account_uid=$2 AND wallet=$3 AND native_kind=$4 AND native_id=$5",
            &[&venue,&account.account_uid,&wallet,&record.native_kind,&record.native_id],
        ).await?.ok_or_else(|| invalid("the ledger fact was unreadable after its insert"))?;
        if required_text(&row, "asset")? != record.asset
            || !decimal_values_agree(&required_text(&row, "signed_amount")?, amount)?
            || row.get::<_, OffsetDateTime>("source_time") != source_time
            || row.get::<_, Option<String>>("order_id") != record.order_id
            || row.get::<_, Option<String>>("transfer_id") != record.transfer_id
            || row.get::<_, Option<String>>("funding_id") != record.funding_id
        {
            return Err(conflict(
                "native account-ledger identity carries different economics or correlations",
            ));
        }
        Ok(())
    }

    pub async fn upsert_funding_income(
        &self,
        scope: &v1::ExecutionAccountScope,
        record: &v1::FundingIncomeRecord,
        observed_at: &v1::Timestamp,
    ) -> Result<(), FactStoreError> {
        let account = required_account(scope)?;
        let instrument = required_instrument(record.instrument.as_ref())?;
        let income = required_decimal("funding_income_record.income", record.income.as_ref())?;
        let transact_time = record
            .transact_time
            .as_ref()
            .ok_or_else(|| invalid("funding income record carries no transaction time"))?;
        if record.transaction_id.is_empty() {
            return Err(invalid("funding income record carries no transaction ID"));
        }
        let venue = venue_label(required_instrument_venue(instrument)?);
        let inserted = self
            .execute(
                "INSERT INTO exi.movements (
                     kind, venue, account_uid, wallet, asset, amount,
                     venue_symbol, movement_action, venue_transaction_id, source_time, observed_at,
                     funding_position_side, funding_position_side_origin, funding_position_quantity,
                     funding_side_rate, funding_trade_price, funding_native_side
                 ) VALUES (
                     'FUNDING_INCOME', $1, $2,$3, $4, $5, $6, $7, $8, $9, $10,
                     $11, $12, $13, $14, $15, $16
                 )
                 ON CONFLICT DO NOTHING",
                &[
                    &venue,
                    &account.account_uid,
                    &wallet_label(scope.wallet)?,
                    &record.asset,
                    &decimal_text(income)?,
                    &instrument.venue_symbol,
                    &record.income_type,
                    &record.transaction_id,
                    &to_offset_date_time(transact_time)?,
                    &to_offset_date_time(observed_at)?,
                    &record
                        .position_side
                        .map(|side| v1::PositionSide::try_from(side).map(|side| side.as_str_name()))
                        .transpose()
                        .map_err(|_| invalid("funding position side is invalid"))?,
                    &record
                        .position_side_origin
                        .map(|origin| {
                            v1::ValueOrigin::try_from(origin).map(|origin| origin.as_str_name())
                        })
                        .transpose()
                        .map_err(|_| invalid("funding position origin is invalid"))?,
                    &record
                        .settlement_position_quantity
                        .as_ref()
                        .map(decimal_text)
                        .transpose()?,
                    &record
                        .settlement_side_rate
                        .as_ref()
                        .map(decimal_text)
                        .transpose()?,
                    &record
                        .native_trade_price
                        .as_ref()
                        .map(decimal_text)
                        .transpose()?,
                    &record.native_side,
                ],
            )
            .await?;
        if inserted == 1 {
            return Ok(());
        }
        let row = self
            .query_opt(
                "SELECT amount, asset, wallet, venue_symbol, source_time, movement_action, funding_position_side, funding_position_side_origin,
                        funding_position_quantity, funding_side_rate, funding_trade_price, funding_native_side FROM exi.movements
                 WHERE venue = $1 AND account_uid = $2
                   AND kind = 'FUNDING_INCOME' AND venue_transaction_id = $3",
                &[&venue, &account.account_uid, &record.transaction_id],
            )
            .await?
            .ok_or_else(|| invalid("the funding income row was not readable after its insert"))?;
        let agrees = decimal_values_agree(&required_text(&row, "amount")?, income)?
            && required_text(&row, "asset")? == record.asset
            && required_text(&row, "wallet")? == wallet_label(scope.wallet)?
            && row.get::<_, Option<String>>("venue_symbol").as_deref()
                == Some(instrument.venue_symbol.as_str())
            && row.get::<_, Option<OffsetDateTime>>("source_time")
                == Some(to_offset_date_time(transact_time)?)
            && required_text(&row, "movement_action")? == record.income_type;
        if agrees {
            for (column, value) in [
                (
                    "funding_position_quantity",
                    record.settlement_position_quantity.as_ref(),
                ),
                ("funding_side_rate", record.settlement_side_rate.as_ref()),
                ("funding_trade_price", record.native_trade_price.as_ref()),
            ] {
                if let (Some(stored), Some(value)) = (row.get::<_, Option<String>>(column), value) {
                    if !decimal_values_agree(&stored, value)? {
                        return Err(conflict(
                            "funding settlement detail disagrees with the recorded row",
                        ));
                    }
                }
            }
            let side = record
                .position_side
                .map(|side| v1::PositionSide::try_from(side).map(|side| side.as_str_name()))
                .transpose()
                .map_err(|_| invalid("funding side is invalid"))?;
            if matches!((row.get::<_,Option<String>>("funding_position_side"),side),(Some(a),Some(b)) if a!=b)
            {
                return Err(conflict(
                    "funding position side disagrees with the recorded row",
                ));
            }
            if matches!((row.get::<_,Option<String>>("funding_native_side"), &record.native_side),(Some(a),Some(b)) if &a!=b)
            {
                return Err(conflict(
                    "funding native side disagrees with the recorded row",
                ));
            }
            self.execute("UPDATE exi.movements SET funding_position_side=COALESCE(funding_position_side,$4), funding_position_side_origin=COALESCE(funding_position_side_origin,$5), funding_position_quantity=COALESCE(funding_position_quantity,$6), funding_side_rate=COALESCE(funding_side_rate,$7), funding_trade_price=COALESCE(funding_trade_price,$8), funding_native_side=COALESCE(funding_native_side,$9) WHERE venue=$1 AND account_uid=$2 AND kind='FUNDING_INCOME' AND venue_transaction_id=$3",
                &[&venue,&account.account_uid,&record.transaction_id,&side,&record.position_side_origin.map(|origin|v1::ValueOrigin::try_from(origin).map(|origin|origin.as_str_name())).transpose().map_err(|_|invalid("funding side origin is invalid"))?,&record.settlement_position_quantity.as_ref().map(decimal_text).transpose()?,&record.settlement_side_rate.as_ref().map(decimal_text).transpose()?,&record.native_trade_price.as_ref().map(decimal_text).transpose()?,&record.native_side]).await?;
            Ok(())
        } else {
            Err(conflict(format!(
                "venue transaction {} already names different funding income",
                record.transaction_id
            )))
        }
    }

    /// The stored funding income inside one request's window.
    pub async fn funding_income(
        &self,
        request: &v1::GetFundingIncomeRequest,
    ) -> Result<Vec<v1::FundingIncomeRecord>, FactStoreError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let account = required_account(scope)?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let start = request
            .start_time
            .as_ref()
            .ok_or_else(|| invalid("funding income request carries no start time"))?;
        let end = request
            .end_time_inclusive
            .as_ref()
            .ok_or_else(|| invalid("funding income request carries no end time"))?;
        let rows = self
            .query(
                "SELECT asset, amount, venue_symbol, movement_action, venue_transaction_id,
                        source_time, venue, namespace, funding_position_side, funding_position_side_origin,
                        funding_position_quantity, funding_side_rate, funding_trade_price, funding_native_side
                 FROM exi.movements
                 WHERE venue = $1 AND account_uid = $2
                   AND wallet = $3 AND venue_symbol = $4 AND kind = 'FUNDING_INCOME'
                   AND source_time >= $5 AND source_time <= $6
                 ORDER BY source_time, venue_transaction_id",
                &[
                    &venue_label(required_instrument_venue(instrument)?),
                    &account.account_uid,
                    &wallet_label(scope.wallet)?,
                    &instrument.venue_symbol,
                    &to_offset_date_time(start)?,
                    &to_offset_date_time(end)?,
                ],
            )
            .await?;
        rows.iter().map(funding_income_record).collect()
    }

    /// Upsert one borrow-interest observation.
    ///
    /// The venue exposes no transaction id for a borrow-interest row, so its
    /// natural identity is the tuple the migration declares: scoped asset,
    /// source time, principal and interest.
    pub async fn upsert_borrow_interest(
        &self,
        scope: &v1::ExecutionAccountScope,
        asset: &str,
        record: &v1::BorrowInterestRecord,
        observed_at: &v1::Timestamp,
    ) -> Result<(), FactStoreError> {
        let account = required_account(scope)?;
        let principal = required_decimal(
            "borrow_interest_record.principal",
            record.principal.as_ref(),
        )?;
        let interest =
            required_decimal("borrow_interest_record.interest", record.interest.as_ref())?;
        let source_time = record
            .timestamp
            .as_ref()
            .ok_or_else(|| invalid("borrow interest record carries no timestamp"))?;
        self.execute(
            "INSERT INTO exi.movements (
                 kind, venue, account_uid, wallet, asset, principal, interest,
                 interest_rate, isolated_venue_symbol, source_time, observed_at
             ) VALUES (
                 'BORROW_INTEREST', $1, $2,$3, $4, $5, $6, $7, $8, $9, $10
             )
             ON CONFLICT DO NOTHING",
            &[
                &venue_label(required_account_venue(account)?),
                &account.account_uid,
                &wallet_label(scope.wallet)?,
                &asset,
                &decimal_text(principal)?,
                &decimal_text(interest)?,
                &record
                    .interest_rate
                    .as_ref()
                    .map(decimal_text)
                    .transpose()?,
                &record.isolated_venue_symbol,
                &to_offset_date_time(source_time)?,
                &to_offset_date_time(observed_at)?,
            ],
        )
        .await?;
        Ok(())
    }

    /// The stored borrow interest inside one request's window.
    pub async fn borrow_interest(
        &self,
        request: &v1::GetBorrowInterestRequest,
    ) -> Result<Vec<v1::BorrowInterestRecord>, FactStoreError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let account = required_account(scope)?;
        let start = request
            .start_time
            .as_ref()
            .ok_or_else(|| invalid("borrow interest request carries no start time"))?;
        let end = request
            .end_time_exclusive
            .as_ref()
            .ok_or_else(|| invalid("borrow interest request carries no end time"))?;
        let rows = self
            .query(
                "SELECT asset, interest, principal, interest_rate, isolated_venue_symbol,
                        source_time
                 FROM exi.movements
                 WHERE venue = $1 AND account_uid = $2
                   AND wallet = $3 AND asset = $4 AND kind = 'BORROW_INTEREST'
                   AND source_time >= $5 AND source_time < $6
                 ORDER BY source_time, principal, interest",
                &[
                    &venue_label(required_account_venue(account)?),
                    &account.account_uid,
                    &wallet_label(scope.wallet)?,
                    &request.asset,
                    &to_offset_date_time(start)?,
                    &to_offset_date_time(end)?,
                ],
            )
            .await?;
        rows.iter().map(borrow_interest_record).collect()
    }

    /// Upsert one external deposit or withdrawal observation.
    ///
    /// The schema declares no direction column for this subtype, so
    /// `movement_action` carries the direction token rather than inventing a second
    /// identity. A later observation of the same movement updates its status,
    /// fee and transaction id instead of inserting a second row.
    pub async fn upsert_external_transfer(
        &self,
        record: &v1::ExternalTransferRecord,
        observed_at: &v1::Timestamp,
    ) -> Result<(), FactStoreError> {
        let account = required_account_identity(record.account.as_ref())?;
        let amount = required_decimal("external_transfer_record.amount", record.amount.as_ref())?;
        let kind = external_transfer_kind_name(known_external_transfer_kind(record.kind)?);
        let status = record
            .status
            .map(known_external_transfer_status)
            .transpose()?
            .map(external_transfer_status_name);
        let source_time = record
            .update_time
            .as_ref()
            .ok_or_else(|| invalid("external transfer record carries no update time"))?;
        let fee = record.fee.as_ref().map(decimal_text).transpose()?;
        let venue = venue_label(required_account_venue(account)?);
        let source = to_offset_date_time(source_time)?;
        let observed = to_offset_date_time(observed_at)?;
        let amount_text = decimal_text(amount)?;
        // A venue that advances a withdrawal from pending to completed moves its
        // own update time, so the source time inside the declared observed tuple
        // is not a stable identity. Exactly one identity is used, strongest
        // first: the exchange transfer id, then the venue transaction id, and
        // only then the declared observed tuple.
        let (
            selector_exchange,
            selector_transaction,
            selector_network,
            selector_address,
            selector_source,
        ) = if record.exchange_transfer_id.is_some() {
            (
                record.exchange_transfer_id.as_deref(),
                None,
                None,
                None,
                None,
            )
        } else if record.transaction_id.is_some() {
            (None, record.transaction_id.as_deref(), None, None, None)
        } else {
            (
                None,
                None,
                record.network.as_deref(),
                record.address.as_deref(),
                Some(source),
            )
        };
        for attempt in 0..2 {
            let existing = self
                .query_opt(
                    "SELECT exchange_transfer_id, transaction_id, source_time
                     FROM exi.movements
                     WHERE venue = $1 AND account_uid = $2
                       AND kind = 'EXTERNAL_TRANSFER' AND asset = $3
                       AND ($4::text IS NULL OR exchange_transfer_id = $4)
                       AND ($5::text IS NULL OR transaction_id = $5)
                       AND ($6::text IS NULL OR COALESCE(network, '') = $6)
                       AND ($7::text IS NULL OR COALESCE(address, '') = $7)
                       AND ($8::timestamptz IS NULL OR source_time = $8)
                     ORDER BY observed_at DESC
                     LIMIT 1",
                    &[
                        &venue,
                        &account.account_uid,
                        &record.asset,
                        &selector_exchange,
                        &selector_transaction,
                        &selector_network,
                        &selector_address,
                        &selector_source,
                    ],
                )
                .await?;
            let Some(row) = existing else {
                let inserted = self
                    .execute(
                        "INSERT INTO exi.movements (
                             kind, venue, account_uid, asset, amount, movement_action,
                             status, source_status, exchange_transfer_id, transaction_id, network,
                             address, fee, fee_asset, source_time, observed_at
                         ) VALUES (
                             'EXTERNAL_TRANSFER', $1, $2,$3, $4, $5, $6, $7, $8, $9, $10,
                             $11, $12, $13, $14, $15
                         )
                         ON CONFLICT DO NOTHING",
                        &[
                            &venue,
                            &account.account_uid,
                            &record.asset,
                            &amount_text,
                            &kind,
                            &status,
                            &record.source_status,
                            &record.exchange_transfer_id,
                            &record.transaction_id,
                            &record.network,
                            &record.address,
                            &fee,
                            &record.fee_asset,
                            &source,
                            &observed,
                        ],
                    )
                    .await?;
                if inserted == 1 {
                    return Ok(());
                }
                continue;
            };
            // The update names the row's own strongest identity, so it always
            // lands on exactly the row this observation is about.
            let row_exchange: Option<String> = row.get("exchange_transfer_id");
            let row_transaction: Option<String> = row.get("transaction_id");
            let row_source: OffsetDateTime = row.get("source_time");
            let (
                row_selector_exchange,
                row_selector_transaction,
                row_selector_network,
                row_selector_address,
                row_selector_source,
            ) = match (&row_exchange, &row_transaction) {
                (Some(_), _) => (row_exchange.clone(), None, None, None, None),
                (None, Some(_)) => (None, row_transaction.clone(), None, None, None),
                (None, None) => (
                    None,
                    None,
                    record.network.clone(),
                    record.address.clone(),
                    Some(row_source),
                ),
            };
            let affected = self
                .execute(
                    "UPDATE exi.movements SET
                         status = $1, source_status = $2,
                         transaction_id = COALESCE($3, transaction_id),
                         exchange_transfer_id = COALESCE($4, exchange_transfer_id),
                         fee = COALESCE($5, fee), fee_asset = COALESCE($6, fee_asset),
                         observed_at = $7
                     WHERE venue = $8 AND account_uid = $9
                       AND kind = 'EXTERNAL_TRANSFER' AND asset = $10
                       AND ($11::text IS NULL OR exchange_transfer_id = $11)
                       AND ($12::text IS NULL OR transaction_id = $12)
                       AND ($13::text IS NULL OR COALESCE(network, '') = $13)
                       AND ($14::text IS NULL OR COALESCE(address, '') = $14)
                       AND ($15::timestamptz IS NULL OR source_time = $15)",
                    &[
                        &status,
                        &record.source_status,
                        &record.transaction_id,
                        &record.exchange_transfer_id,
                        &fee,
                        &record.fee_asset,
                        &observed,
                        &venue,
                        &account.account_uid,
                        &record.asset,
                        &row_selector_exchange,
                        &row_selector_transaction,
                        &row_selector_network,
                        &row_selector_address,
                        &row_selector_source,
                    ],
                )
                .await?;
            if affected == 1 {
                return Ok(());
            }
            if attempt == 1 {
                break;
            }
        }
        Err(conflict(
            "the observed external transfer did not land on a durable movement row",
        ))
    }
}

// -- row helpers -----------------------------------------------------------

impl FactStore {
    pub async fn upsert_observed_loan(
        &self,
        scope: &v1::ExecutionAccountScope,
        record: &v1::LoanMutationSuccess,
        observed_at: &v1::Timestamp,
    ) -> Result<(), FactStoreError> {
        record
            .validate_contract()
            .map_err(|error| invalid(error.to_string()))?;
        let account = required_account(scope)?;
        let transaction_id = record
            .exchange_transaction_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| invalid("venue loan answer carries no native transaction id"))?;
        let amount = required_decimal("loan.amount", record.amount.as_ref())?;
        let time = record
            .transact_time
            .as_ref()
            .ok_or_else(|| invalid("venue loan answer carries no transaction time"))?;
        let namespace = record.namespace.as_deref().unwrap_or("foreign");
        let venue = venue_label(required_account_venue(account)?);
        let provenance = if namespace == "foreign" {
            "unproved"
        } else {
            "venue-acknowledgement"
        };
        let wallet = wallet_label(scope.wallet)?;
        let action = loan_action_name(known_loan_action(record.action)?);
        let mut guard = self.connect().await?;
        let client = guard.client()?;
        let transaction = client
            .transaction()
            .trace_postgres("transaction")
            .await
            .map_err(statement_failure)?;
        let inserted = transaction.execute(
            "INSERT INTO exi.movements (kind, venue, account_uid, wallet, asset, amount, movement_action, status, venue_transaction_id, source_time, observed_at, namespace, namespace_provenance) VALUES ('LOAN_MUTATION',$1,$2,$3,$4,$5,$6,'COMPLETED',$7,$8,$9,$10,$11) ON CONFLICT DO NOTHING",
            &[&venue, &account.account_uid, &wallet, &record.asset, &decimal_text(amount)?, &action, &transaction_id, &to_offset_date_time(time)?, &to_offset_date_time(observed_at)?, &namespace, &provenance],
        ).trace_postgres("execute").await.map_err(statement_failure)?;
        if inserted == 0 {
            let row = transaction.query_one("SELECT asset, amount, movement_action, source_time, namespace FROM exi.movements WHERE kind = 'LOAN_MUTATION' AND venue = $1 AND account_uid = $2 AND wallet = $3 AND venue_transaction_id = $4", &[&venue, &account.account_uid, &wallet, &transaction_id]).trace_postgres("query_one").await.map_err(statement_failure)?;
            let stored_namespace = required_text(&row, "namespace")?;
            if required_text(&row, "asset")? != record.asset
                || required_text(&row, "movement_action")? != action
                || !decimal_values_agree(&required_text(&row, "amount")?, amount)?
                || timestamp_instant(timestamp_value(&row, "source_time")?.as_ref())?
                    != timestamp_instant(Some(time))?
                || (stored_namespace != "foreign"
                    && namespace != "foreign"
                    && stored_namespace != namespace)
            {
                return Err(conflict(
                    "venue loan transaction id names different economics",
                ));
            }
            if stored_namespace == "foreign" && namespace != "foreign" {
                transaction.execute("UPDATE exi.movements SET namespace = $5, namespace_provenance = $6 WHERE kind = 'LOAN_MUTATION' AND venue = $1 AND account_uid = $2 AND wallet = $3 AND venue_transaction_id = $4", &[&venue, &account.account_uid, &wallet, &transaction_id, &namespace, &provenance]).trace_postgres("execute").await.map_err(statement_failure)?;
            }
        }
        transaction
            .commit()
            .trace_postgres("commit")
            .await
            .map_err(statement_failure)?;
        Ok(())
    }

    pub(crate) async fn correction_start(
        &self,
        selection: &CorrectionInstrument,
        initial_start: &v1::Timestamp,
    ) -> Result<v1::Timestamp, FactStoreError> {
        let account = required_account(&selection.scope)?;
        let venue = venue_label(required_account_venue(account)?);
        let wallet = wallet_label(selection.scope.wallet)?;
        let market = market_label(required_market(&selection.instrument)?);
        let row = self.query_opt(
            "SELECT end_time_exclusive FROM exi.account_corrections WHERE venue = $1 AND account_uid = $2 AND wallet = $3 AND market_type = $4 AND instrument_id = $5",
            &[&venue, &account.account_uid, &wallet, &market, &selection.instrument.instrument_id],
        ).await?;
        if let Some(row) = row {
            return Ok(timestamp_with_kind(
                &timestamp_from_offset(row.get("end_time_exclusive"))?,
                v1::TimestampKind::SourceTransaction,
            ));
        }
        // The first correction overlaps the latest recorded execution. Earlier
        // history stays outside this new coverage until a named read proves it.
        let row = self.query_opt(
            "SELECT transact_time FROM exi.executions WHERE venue = $1 AND account_uid = $2 AND wallet = $3 AND market_type = $4 AND instrument_id = $5 ORDER BY transact_time DESC LIMIT 1",
            &[&venue, &account.account_uid, &wallet, &market, &selection.instrument.instrument_id],
        ).await?;
        match row {
            Some(row) => Ok(timestamp_with_kind(
                &timestamp_from_offset(row.get("transact_time"))?,
                v1::TimestampKind::SourceTransaction,
            )),
            None => Ok(initial_start.clone()),
        }
    }

    pub(crate) async fn record_correction(
        &self,
        selection: &CorrectionInstrument,
        start: &v1::Timestamp,
        end: &v1::Timestamp,
        observed_at: &v1::Timestamp,
    ) -> Result<(), FactStoreError> {
        let account = required_account(&selection.scope)?;
        self.execute(
            "INSERT INTO exi.account_corrections (venue, account_uid, wallet, market_type, instrument_id, start_time, end_time_exclusive, corrected_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (venue,account_uid,wallet,market_type,instrument_id) DO UPDATE SET start_time = LEAST(exi.account_corrections.start_time, EXCLUDED.start_time), end_time_exclusive = GREATEST(exi.account_corrections.end_time_exclusive, EXCLUDED.end_time_exclusive), corrected_at = EXCLUDED.corrected_at WHERE EXCLUDED.start_time <= exi.account_corrections.end_time_exclusive AND EXCLUDED.end_time_exclusive >= exi.account_corrections.start_time",
            &[&venue_label(required_account_venue(account)?), &account.account_uid, &wallet_label(selection.scope.wallet)?, &market_label(required_market(&selection.instrument)?), &selection.instrument.instrument_id, &to_offset_date_time(start)?, &to_offset_date_time(end)?, &to_offset_date_time(observed_at)?],
        ).await?;
        Ok(())
    }

    pub(crate) async fn fills_coverage(
        &self,
        request: &v1::GetFillsWindowRequest,
    ) -> Result<Option<(v1::Timestamp, v1::Timestamp)>, FactStoreError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let account = required_account(scope)?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let row = self.query_opt("SELECT start_time, end_time_exclusive FROM exi.account_corrections WHERE venue = $1 AND account_uid = $2 AND wallet = $3 AND market_type = $4 AND instrument_id = $5", &[&venue_label(required_account_venue(account)?), &account.account_uid, &wallet_label(scope.wallet)?, &market_label(required_market(instrument)?), &instrument.instrument_id]).await?;
        // Coverage bounds are EXI's own read window, not venue times.
        row.map(|row| {
            Ok((
                timestamp_with_kind(
                    &timestamp_from_offset(row.get("start_time"))?,
                    v1::TimestampKind::Producer,
                ),
                timestamp_with_kind(
                    &timestamp_from_offset(row.get("end_time_exclusive"))?,
                    v1::TimestampKind::Producer,
                ),
            ))
        })
        .transpose()
    }

    pub(crate) async fn fills_window_page(
        &self,
        request: &v1::GetFillsWindowRequest,
        after: Option<&HistoryCursor>,
    ) -> Result<(Vec<v1::FillRecord>, Option<HistoryCursor>), FactStoreError> {
        let scope = required_scope(request.account_scope.as_ref())?;
        let account = required_account(scope)?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        let start = request
            .start_time
            .as_ref()
            .ok_or_else(|| invalid("fill window lacks start"))?;
        let end = request
            .end_time_exclusive
            .as_ref()
            .ok_or_else(|| invalid("fill window lacks end"))?;
        let namespace = request
            .context
            .as_ref()
            .and_then(|context| context.namespace.as_deref());
        let rows = self
            .query(
                &fills_window_statement(),
                &[
                    &venue_label(required_account_venue(account)?),
                    &account.account_uid,
                    &wallet_label(scope.wallet)?,
                    &market_label(required_market(instrument)?),
                    &instrument.instrument_id,
                    &to_offset_date_time(start)?
                        .unix_timestamp_nanos()
                        .to_string(),
                    &to_offset_date_time(end)?.unix_timestamp_nanos().to_string(),
                    &namespace,
                    &after.map(|cursor| cursor.time_ns.as_str()),
                    &after.map(|cursor| cursor.id.as_str()),
                ],
            )
            .await?;
        let cursor = rows.last().map(|row| HistoryCursor {
            time_ns: row.get("window_time_ns"),
            id: row.get("trade_id"),
        });
        Ok((
            rows.iter().map(stored_fill).collect::<Result<_, _>>()?,
            cursor,
        ))
    }
}

fn exact_transaction_timestamp(value: &str) -> Result<v1::Timestamp, FactStoreError> {
    let nanos = value
        .parse::<i128>()
        .map_err(|_| invalid("stored execution nanoseconds are invalid"))?;
    for (unit, factor) in [
        (v1::TimeUnit::Nanoseconds, 1),
        (v1::TimeUnit::Microseconds, 1_000),
        (v1::TimeUnit::Milliseconds, 1_000_000),
        (v1::TimeUnit::Seconds, 1_000_000_000),
    ] {
        if nanos % factor == 0 {
            if let Ok(epoch_value) = i64::try_from(nanos / factor) {
                return Ok(v1::Timestamp {
                    epoch_value,
                    unit: unit as i32,
                    kind: v1::TimestampKind::SourceTransaction as i32,
                });
            }
        }
    }
    Err(invalid(
        "stored execution time cannot be represented exactly",
    ))
}

// -- venue credentials ------------------------------------------------------
//
// EXI stores venue key generations. Only the active generation carries key
// material; a retired generation keeps its record without it.

/// One stored key generation. `material` is present only while it is active.
#[derive(Clone)]
pub(crate) struct StoredCredential {
    pub(crate) generation: v1::CredentialGeneration,
    pub(crate) material: Option<v1::CredentialMaterial>,
}

const CREDENTIAL_COLUMNS: &str = "venue, generation, label, key_hint, account_uid,
    api_key, api_secret, api_passphrase, futures_api_key, futures_api_secret,
    permissions, venue_expires_at, ip_restricted, withdrawals_enabled,
    statement_observed_at, operator_expires_at, loaded_at, retired_at, venue_account_id, native_account_uid";
// The key form's native UID is independent of the EXI routing UID.

impl FactStore {
    /// Every recorded generation, newest first per venue.
    pub(crate) async fn credentials(&self) -> Result<Vec<StoredCredential>, FactStoreError> {
        let rows = self
            .query(
                &format!(
                    "SELECT {CREDENTIAL_COLUMNS} FROM exi.venue_credentials
                     ORDER BY venue, generation DESC"
                ),
                &[],
            )
            .await?;
        rows.iter().map(stored_credential).collect()
    }

    /// Store `generation` as this account's active key, retiring the one it
    /// replaces at the same instant. `expected_active` is the generation the
    /// caller saw as active; a different active generation is a conflict.
    pub(crate) async fn activate_credential(
        &self,
        generation: &v1::CredentialGeneration,
        material: &v1::CredentialMaterial,
        expected_active: Option<u64>,
    ) -> Result<(), FactStoreError> {
        let venue = credential_venue(generation.venue)?;
        let statement = generation
            .venue_statement
            .as_ref()
            .ok_or_else(|| invalid("a credential generation carries no venue statement"))?;
        let account_uid = statement
            .account
            .as_ref()
            .map(|account| account.account_uid.clone())
            .ok_or_else(|| invalid("a credential statement names no account"))?;
        let loaded_at = to_offset_date_time(
            generation
                .loaded_at
                .as_ref()
                .ok_or_else(|| invalid("a credential generation carries no load time"))?,
        )?;
        let observed_at = to_offset_date_time(
            statement
                .observed_at
                .as_ref()
                .ok_or_else(|| invalid("a credential statement carries no observation time"))?,
        )?;
        let venue_expires_at = statement
            .expires_at
            .as_ref()
            .map(to_offset_date_time)
            .transpose()?;
        let operator_expires_at = generation
            .operator_expires_at
            .as_ref()
            .map(to_offset_date_time)
            .transpose()?;
        let generation_number = i64::try_from(generation.generation)
            .map_err(|_| invalid("a credential generation is outside the storable range"))?;
        let expected = expected_active
            .map(i64::try_from)
            .transpose()
            .map_err(|_| {
                invalid("the expected credential generation is outside the storable range")
            })?;
        let mut guard = self.connect().await?;
        let client = guard.client()?;
        let outcome = async {
            let transaction = client.transaction().trace_postgres("transaction").await?;
            let active = transaction
                .query_opt(
                    "SELECT generation FROM exi.venue_credentials
                     WHERE venue = $1 AND account_uid = $2 AND retired_at IS NULL FOR UPDATE",
                    &[&venue, &account_uid],
                ).trace_postgres("query_opt")
                .await?
                .map(|row| row.get::<_, i64>("generation"));
            if active != expected {
                return Ok(Some(format!(
                    "the account's active key is generation {active:?}, not {expected:?}"
                )));
            }
            transaction
                .execute(
                    "UPDATE exi.venue_credentials
                     SET retired_at = $3, api_key = NULL, api_secret = NULL,
                         api_passphrase = NULL, futures_api_key = NULL,
                         futures_api_secret = NULL
                     WHERE venue = $1 AND account_uid = $2 AND retired_at IS NULL",
                    &[&venue, &account_uid, &loaded_at],
                ).trace_postgres("execute")
                .await?;
            transaction
                .execute(
                    "INSERT INTO exi.venue_credentials (
                        venue, generation, label, key_hint, account_uid,
                        api_key, api_secret, api_passphrase, futures_api_key,
                        futures_api_secret, permissions, venue_expires_at,
                        ip_restricted, withdrawals_enabled, statement_observed_at,
                        operator_expires_at, loaded_at, retired_at, venue_account_id, native_account_uid
                     ) VALUES (
                        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                        $15, $16, $17, NULL, $18, $19
                     )",
                    &[
                        &venue,
                        &generation_number,
                        &generation.label,
                        &generation.key_hint,
                        &account_uid,
                        &material.api_key,
                        &material.api_secret,
                        &material.api_passphrase,
                        &material.futures_api_key,
                        &material.futures_api_secret,
                        &statement.permissions,
                        &venue_expires_at,
                        &statement.ip_restricted,
                        &statement.withdrawals_enabled,
                        &observed_at,
                        &operator_expires_at,
                        &loaded_at,
                        &statement.venue_account_id,
                        &material.account_uid,
                    ],
                ).trace_postgres("execute")
                .await?;
            transaction.commit().trace_postgres("commit").await?;
            Ok::<_, tokio_postgres::Error>(None)
        }
        .await;
        drop(guard);
        match outcome {
            Ok(None) => Ok(()),
            Ok(Some(detail)) => Err(conflict(detail)),
            Err(source) => Err(self.statement_error(source)),
        }
    }

    /// Retire the venue's active key if it is `generation`, dropping its
    /// material. Returns the retired record.
    pub(crate) async fn retire_credential(
        &self,
        venue: v1::ExiVenue,
        generation: u64,
        retired_at: &v1::Timestamp,
    ) -> Result<StoredCredential, FactStoreError> {
        let label = credential_venue(venue as i32)?;
        let generation_number = i64::try_from(generation)
            .map_err(|_| invalid("a credential generation is outside the storable range"))?;
        let row = self
            .query_opt(
                &format!(
                    "UPDATE exi.venue_credentials
                     SET retired_at = $3, api_key = NULL, api_secret = NULL,
                         api_passphrase = NULL, futures_api_key = NULL,
                         futures_api_secret = NULL
                     WHERE venue = $1 AND generation = $2 AND retired_at IS NULL
                     RETURNING {CREDENTIAL_COLUMNS}"
                ),
                &[
                    &label,
                    &generation_number,
                    &to_offset_date_time(retired_at)?,
                ],
            )
            .await?
            .ok_or_else(|| {
                conflict(format!(
                    "generation {generation} is not the venue's active key"
                ))
            })?;
        stored_credential(&row)
    }
}

/// One registered prefix as `exi.namespace_prefixes` holds it; the venue is
/// its label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredPrefix {
    pub(crate) venue: String,
    pub(crate) prefix: String,
    pub(crate) namespace: String,
}

/// One change to the registered prefixes.
pub(crate) enum PrefixChange<'a> {
    /// Add each `(venue label, prefix)` pair the namespace does not hold yet.
    Register {
        namespace: &'a str,
        pairs: &'a [(String, String)],
    },
    /// Remove one pair the namespace holds.
    Remove {
        namespace: &'a str,
        venue: &'a str,
        prefix: &'a str,
    },
}

/// What a change did.
pub(crate) enum PrefixWrite {
    /// The change is committed; every stored row after it.
    Written(Vec<StoredPrefix>),
    /// The caller's rules refused the change; nothing was written.
    Refused(v1::OperationFailure),
    /// The record attributes a client order ID under a prefix the change adds
    /// to another namespace; nothing was written.
    Attributed {
        venue: String,
        prefix: String,
        client_order_id: String,
        namespace: String,
    },
}

/// The first recorded client order ID under one of the pairs `$1`, `$2` whose
/// label is neither foreign nor `$3`. `starts_with`, because `_` in a prefix
/// would be a `LIKE` wildcard.
const ATTRIBUTED_UNDER_PREFIX: &str = "SELECT r.venue, r.prefix, t.client_order_id, t.namespace
     FROM unnest($1::text[], $2::text[]) AS r(venue, prefix)
     JOIN (
         SELECT venue, client_order_id, namespace FROM exi.orders
         UNION ALL SELECT venue, client_order_id, namespace FROM exi.order_updates
         UNION ALL SELECT venue, client_order_id, namespace FROM exi.executions
         UNION ALL SELECT venue, client_order_id, namespace FROM exi.native_execution_entries
     ) AS t ON t.venue = r.venue AND starts_with(t.client_order_id, r.prefix)
     WHERE t.namespace NOT IN ('foreign', $3)
     LIMIT 1";

const NAMESPACE_PREFIXES: &str =
    "SELECT venue, prefix, namespace FROM exi.namespace_prefixes ORDER BY venue, prefix";

impl FactStore {
    /// Every registered prefix.
    pub(crate) async fn namespace_prefixes(&self) -> Result<Vec<StoredPrefix>, FactStoreError> {
        Ok(self
            .query(NAMESPACE_PREFIXES, &[])
            .await?
            .iter()
            .map(stored_prefix)
            .collect())
    }

    /// Apply one change in a transaction that holds the table's exclusive
    /// lock, so the changes of every EXI on this store apply one at a time.
    /// `judge` sees every stored row first and may refuse the change.
    pub(crate) async fn change_namespace_prefixes(
        &self,
        change: PrefixChange<'_>,
        judge: impl FnOnce(&[StoredPrefix]) -> Option<v1::OperationFailure> + Send,
    ) -> Result<PrefixWrite, FactStoreError> {
        let mut guard = self.connect().await?;
        let client = guard.client()?;
        let outcome = async {
            let transaction = client.transaction().trace_postgres("transaction").await?;
            transaction
                .batch_execute("LOCK TABLE exi.namespace_prefixes IN EXCLUSIVE MODE")
                .trace_postgres("batch_execute")
                .await?;
            let mut rows: Vec<StoredPrefix> = transaction
                .query(NAMESPACE_PREFIXES, &[])
                .trace_postgres("query")
                .await?
                .iter()
                .map(stored_prefix)
                .collect();
            if let Some(failure) = judge(&rows) {
                return Ok(PrefixWrite::Refused(failure));
            }
            match change {
                PrefixChange::Register { namespace, pairs } => {
                    let added: Vec<&(String, String)> = pairs
                        .iter()
                        .filter(|(venue, prefix)| {
                            !rows.iter().any(|row| {
                                row.venue == *venue
                                    && row.prefix == *prefix
                                    && row.namespace == namespace
                            })
                        })
                        .collect();
                    let venues: Vec<&str> = added.iter().map(|(venue, _)| venue.as_str()).collect();
                    let prefixes: Vec<&str> =
                        added.iter().map(|(_, prefix)| prefix.as_str()).collect();
                    if let Some(row) = transaction
                        .query_opt(ATTRIBUTED_UNDER_PREFIX, &[&venues, &prefixes, &namespace])
                        .trace_postgres("query_opt")
                        .await?
                    {
                        return Ok(PrefixWrite::Attributed {
                            venue: row.get("venue"),
                            prefix: row.get("prefix"),
                            client_order_id: row.get("client_order_id"),
                            namespace: row.get("namespace"),
                        });
                    }
                    transaction
                        .execute(
                            "INSERT INTO exi.namespace_prefixes (venue, prefix, namespace)
                             SELECT venue, prefix, $3 FROM unnest($1::text[], $2::text[])
                                 AS r(venue, prefix)",
                            &[&venues, &prefixes, &namespace],
                        )
                        .trace_postgres("execute")
                        .await?;
                    rows.extend(added.into_iter().map(|(venue, prefix)| StoredPrefix {
                        venue: venue.clone(),
                        prefix: prefix.clone(),
                        namespace: namespace.to_owned(),
                    }));
                }
                PrefixChange::Remove {
                    namespace,
                    venue,
                    prefix,
                } => {
                    transaction
                        .execute(
                            "DELETE FROM exi.namespace_prefixes
                             WHERE venue = $1 AND prefix = $2 AND namespace = $3",
                            &[&venue, &prefix, &namespace],
                        )
                        .trace_postgres("execute")
                        .await?;
                    rows.retain(|row| {
                        !(row.venue == venue && row.prefix == prefix && row.namespace == namespace)
                    });
                }
            }
            transaction.commit().trace_postgres("commit").await?;
            Ok::<_, tokio_postgres::Error>(PrefixWrite::Written(rows))
        }
        .await;
        drop(guard);
        outcome.map_err(|source| self.statement_error(source))
    }
}

fn stored_prefix(row: &Row) -> StoredPrefix {
    StoredPrefix {
        venue: row.get("venue"),
        prefix: row.get("prefix"),
        namespace: row.get("namespace"),
    }
}

fn credential_venue(venue: i32) -> Result<String, FactStoreError> {
    let venue = v1::ExiVenue::try_from(venue)
        .ok()
        .filter(|venue| *venue != v1::ExiVenue::Unspecified)
        .ok_or_else(|| invalid("a credential names no venue"))?;
    Ok(venue_label(venue).to_owned())
}

fn stored_credential(row: &Row) -> Result<StoredCredential, FactStoreError> {
    let venue = parse_venue_name(&required_text(row, "venue")?)
        .ok_or_else(|| invalid("a stored credential names an unknown venue"))?;
    let generation = u64::try_from(row.get::<_, i64>("generation"))
        .map_err(|_| invalid("a stored credential generation is negative"))?;
    let required_time = |column: &str| {
        timestamp_value(row, column)?
            .ok_or_else(|| invalid(format!("a stored credential carries no {column}")))
    };
    let statement = v1::CredentialVenueStatement {
        account: Some(v1::AccountIdentity {
            venue: venue as i32,
            account_uid: required_text(row, "account_uid")?,
        }),
        permissions: row.get::<_, Vec<String>>("permissions"),
        expires_at: timestamp_value(row, "venue_expires_at")?,
        ip_restricted: row.get("ip_restricted"),
        withdrawals_enabled: row.get("withdrawals_enabled"),
        observed_at: Some(required_time("statement_observed_at")?),
        venue_account_id: row.get("venue_account_id"),
    };
    let api_key: Option<String> = row.get("api_key");
    let api_secret: Option<String> = row.get("api_secret");
    let material = match (api_key, api_secret) {
        (Some(api_key), Some(api_secret)) => Some(v1::CredentialMaterial {
            api_key,
            api_secret,
            api_passphrase: row.get("api_passphrase"),
            account_uid: row.get("native_account_uid"),
            futures_api_key: row.get("futures_api_key"),
            futures_api_secret: row.get("futures_api_secret"),
        }),
        (None, None) => None,
        _ => return Err(invalid("a stored credential carries half a key")),
    };
    Ok(StoredCredential {
        generation: v1::CredentialGeneration {
            venue: venue as i32,
            generation,
            label: required_text(row, "label")?,
            key_hint: required_text(row, "key_hint")?,
            venue_statement: Some(statement),
            operator_expires_at: timestamp_value(row, "operator_expires_at")?,
            loaded_at: Some(required_time("loaded_at")?),
            retired_at: timestamp_value(row, "retired_at")?,
        },
        material,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rule: a failed migration is not attempted by every store call. The next
    // attempt waits on an interval that doubles from the first to the cap,
    // and a repeated refusal is logged once per change of reason.
    // Module/interface: `MigrationRetry`, which `connect` consults before it
    // opens a connection. Control: a successful migration clears the refusal.
    #[test]
    fn a_refused_schema_backs_off_and_logs_once_per_reason() {
        let now = Instant::now();
        let mut retry = MigrationRetry::default();
        assert!(retry.blocked(now).is_none(), "nothing was refused yet");
        assert!(
            retry.refused("the exi schema differs", now),
            "the first refusal is logged"
        );
        assert_eq!(
            retry.blocked(now + Duration::from_millis(999)),
            Some("the exi schema differs"),
            "a call inside the first wait makes no attempt"
        );
        assert!(
            retry.blocked(now + MIGRATION_RETRY_FIRST).is_none(),
            "the next attempt is due when the first wait ends"
        );
        assert!(
            !retry.refused("the exi schema differs", now),
            "a repeated refusal with the same reason is not logged again"
        );
        assert!(
            retry.blocked(now + Duration::from_millis(1_999)).is_some(),
            "the wait doubles"
        );
        assert!(retry.blocked(now + Duration::from_secs(2)).is_none());
        assert!(
            retry.refused("a migration statement timed out", now),
            "a changed reason is logged"
        );
        assert!(
            retry.blocked(now + Duration::from_secs(4)).is_none(),
            "a changed reason starts a longer wait"
        );

        for _ in 0..4 {
            retry.refused("a migration statement timed out", now);
        }
        assert!(
            retry.blocked(now + Duration::from_secs(29)).is_some(),
            "the wait is capped"
        );
        assert!(retry.blocked(now + MIGRATION_RETRY_MAX).is_none());

        retry.succeeded();
        assert!(
            retry.blocked(now).is_none(),
            "a successful migration clears the refusal"
        );
        assert!(
            retry.refused("the exi schema differs", now),
            "a refusal after a success is logged"
        );
    }
}
