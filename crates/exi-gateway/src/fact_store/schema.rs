//! EXI's own Postgres schema, `exi`, and the migrations that build it.
//!
//! The store migrates the schema on the first connection it opens, before any
//! statement reads or writes a fact. The whole run is one transaction under a
//! transaction-scoped advisory lock, so a second EXI on the same database waits
//! for the first and then finds nothing pending. `exi.schema_version` records
//! each applied version.
//!
//! Version 1 is the baseline. On a schema that holds no object it creates every
//! table. On a schema that already holds objects it records the baseline and
//! changes nothing, but only when the objects are exactly the ones the baseline
//! creates, as `schema/shape.sql` describes them; any other schema is refused
//! with its first difference, and the transaction rolls back.
//!
//! Every migration after the baseline only adds objects an older build neither
//! reads nor writes, so an older build runs on a newer schema: it logs the
//! versions it does not know and proceeds.
//!
//! The transaction bounds its waits. A lock it cannot take within
//! `LOCK_TIMEOUT`, or a statement that runs longer than `STATEMENT_TIMEOUT`,
//! fails the migration with that reason, so a stalled lock holder delays a
//! booting EXI by a bounded time instead of keeping it from serving.

use std::collections::BTreeSet;
use std::time::Duration;

use exi_telemetry::PostgresTraceExt;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Transaction};

use super::FactStoreError;

/// As long as a connection attempt may take, so a mutation's readiness check
/// that gives up on the migration leaves no session queued behind the lock
/// much longer than it waited itself.
const LOCK_TIMEOUT: Duration = super::FACT_STORE_CONNECT_TIMEOUT;
/// EXI's migrations are small DDL; one that runs this long is waiting on
/// something it does not report.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);
/// Client-side deadline covering migration connect/lock/statement waits so a
/// Postgres socket that stops answering mid-handshake cannot stall boot.
pub(super) const MIGRATION_TIMEOUT: Duration = Duration::from_secs(40);
const BASELINE_VERSION: i32 = 1;
const BASELINE: &str = include_str!("schema/baseline.sql");
/// The shape the baseline creates, one `shape.sql` line per line.
const BASELINE_SHAPE: &str = include_str!("schema/baseline-shape.txt");
const SHAPE: &str = include_str!("schema/shape.sql");
/// The ledger's name keys the lock, so every EXI takes the same one.
const LOCK: &str = "SELECT pg_advisory_xact_lock(hashtextextended('exi.schema_version', 0))";
const LEDGER: &str = "CREATE TABLE exi.schema_version (
        version integer PRIMARY KEY,
        applied_at timestamp with time zone NOT NULL
    );
    COMMENT ON TABLE exi.schema_version IS
        'Schema migrations EXI applied; version 1 is the baseline, created or adopted'";
/// Migrations after the baseline, in version order. Each runs once, in the
/// transaction that records it.
const MIGRATIONS: &[(i32, &str)] = &[(2, include_str!("schema/namespace_prefixes.sql"))];

/// Apply every migration the ledger does not record.
pub(super) async fn migrate(client: &mut Client) -> Result<(), FactStoreError> {
    let transaction = client
        .transaction()
        .trace_postgres("transaction")
        .await
        .map_err(failed)?;
    transaction
        .batch_execute(&format!(
            "SET LOCAL lock_timeout = '{}ms'; SET LOCAL statement_timeout = '{}ms'; {LOCK}",
            LOCK_TIMEOUT.as_millis(),
            STATEMENT_TIMEOUT.as_millis(),
        ))
        .trace_postgres("batch_execute")
        .await
        .map_err(failed)?;
    let present = transaction
        .query_one(
            "SELECT to_regnamespace('exi') IS NOT NULL, to_regclass('exi.schema_version') IS NOT NULL",
            &[],
        )
        .trace_postgres("query_one")
        .await
        .map_err(failed)?;
    let (schema_exists, ledger_exists): (bool, bool) = (present.get(0), present.get(1));
    let recorded: BTreeSet<i32> = if ledger_exists {
        transaction
            .query("SELECT version FROM exi.schema_version", &[])
            .trace_postgres("query")
            .await
            .map_err(failed)?
            .iter()
            .map(|row| row.get(0))
            .collect()
    } else {
        BTreeSet::new()
    };
    let unknown: Vec<i32> = recorded
        .iter()
        .copied()
        .filter(|version| {
            *version != BASELINE_VERSION && !MIGRATIONS.iter().any(|(known, _)| known == version)
        })
        .collect();
    if !unknown.is_empty() {
        tracing::warn!(
            versions = ?unknown,
            "the exi schema records migrations a newer EXI applied that this build does not know; it proceeds, because each of them only adds"
        );
    }
    if !recorded.contains(&BASELINE_VERSION) {
        let created = baseline(&transaction, schema_exists).await?;
        if !ledger_exists {
            transaction
                .batch_execute(LEDGER)
                .trace_postgres("batch_execute")
                .await
                .map_err(failed)?;
        }
        record(&transaction, BASELINE_VERSION).await?;
        if created {
            tracing::info!("EXI created its schema from the baseline");
        } else {
            tracing::info!(
                "EXI adopted the existing exi schema as its baseline; no row or object changed"
            );
        }
    }
    for (version, statements) in MIGRATIONS {
        if recorded.contains(version) {
            continue;
        }
        transaction
            .batch_execute(statements)
            .trace_postgres("batch_execute")
            .await
            .map_err(|source| {
                failure(format!("migration {version} failed: {}", reason(&source)))
            })?;
        record(&transaction, *version).await?;
        tracing::info!(version, "EXI applied a schema migration");
    }
    transaction
        .commit()
        .trace_postgres("commit")
        .await
        .map_err(failed)
}

/// Create the baseline in a schema with no object, or adopt one whose objects
/// are exactly the baseline's. Whether it created anything.
async fn baseline(
    transaction: &Transaction<'_>,
    schema_exists: bool,
) -> Result<bool, FactStoreError> {
    let shape: BTreeSet<String> = transaction
        .query(SHAPE, &[])
        .trace_postgres("query")
        .await
        .map_err(failed)?
        .iter()
        .map(|row| row.get(0))
        .collect();
    if shape.is_empty() {
        // An existing empty schema is used as it is: creating it again would
        // need the database's CREATE privilege.
        let create = if schema_exists {
            ""
        } else {
            "CREATE SCHEMA exi;"
        };
        transaction
            .batch_execute(&format!("{create}{BASELINE}"))
            .trace_postgres("batch_execute")
            .await
            .map_err(|source| failure(format!("the baseline failed: {}", reason(&source))))?;
        return Ok(true);
    }
    let expected: BTreeSet<&str> = BASELINE_SHAPE.lines().collect();
    let missing: Vec<&str> = expected
        .iter()
        .copied()
        .filter(|line| !shape.contains(*line))
        .collect();
    let unexpected: Vec<&str> = shape
        .iter()
        .map(String::as_str)
        .filter(|line| !expected.contains(line))
        .collect();
    if missing.is_empty() && unexpected.is_empty() {
        return Ok(false);
    }
    Err(failure(format!(
        "the exi schema differs from EXI's baseline, so EXI does not adopt it: {} baseline line(s) missing{}; {} line(s) not in the baseline{}",
        missing.len(),
        first(&missing),
        unexpected.len(),
        first(&unexpected),
    )))
}

async fn record(transaction: &Transaction<'_>, version: i32) -> Result<(), FactStoreError> {
    transaction
        .execute(
            "INSERT INTO exi.schema_version (version, applied_at) VALUES ($1, now())",
            &[&version],
        )
        .trace_postgres("execute")
        .await
        .map(drop)
        .map_err(failed)
}

fn first(lines: &[&str]) -> String {
    lines
        .first()
        .map(|line| format!(", first `{line}`"))
        .unwrap_or_default()
}

fn failed(source: tokio_postgres::Error) -> FactStoreError {
    failure(reason(&source))
}

/// A wait the transaction's bounds cut short is named as that bound.
fn reason(source: &tokio_postgres::Error) -> String {
    match source.code() {
        Some(code) if *code == SqlState::LOCK_NOT_AVAILABLE => format!(
            "the migration waited longer than {LOCK_TIMEOUT:?} for a lock another session holds"
        ),
        Some(code) if *code == SqlState::QUERY_CANCELED => {
            format!("a migration statement ran longer than {STATEMENT_TIMEOUT:?}")
        }
        _ => source.to_string(),
    }
}

fn failure(detail: String) -> FactStoreError {
    FactStoreError::Migration { detail }
}
