# Runtime

The running server is the `exi-gateway` Rust crate. It imports all wire types and
validation from `exi-contract`; it does not maintain a second set of
messages inside the service.

## Process entry and logging

`main.rs` does five things before it starts the service:

1. parse the supported command-line flags;
2. create a bounded, non-blocking JSON writer for stdout;
3. install the `RUST_LOG` filter, using `info` when it is absent or malformed;
4. install a Unix `SIGUSR1` toggle that adds `exi=debug` verbosity;
5. build `ExiBootPlan` and run it until shutdown.

The stdout queue holds 8,192 records. If the pipe is full, EXI drops log records
instead of blocking a Tokio worker. The drain thread reports the number dropped
in a later warning.

## Startup order

`ExiBootPlan::from_env` resolves configuration, listener addresses, and the
state root before binding a socket. `start_exi_serving` then follows this order:

```text
validate compiled venue declarations
    → bind local defaults
    → validate build identity and create producer ID
    → build the catalog registry, supplement cache, and shared REST/scheduler state
    → attach the persistent REST usage cache
    → create the fact store, administration and execution runtimes, and credential authority
    → migrate the store's schema, then load the registered namespaces and stored venue keys, when DATABASE_URL is configured
    → build history, catalog, and market-data runtimes and configure gRPC handlers
    → bind the gRPC listener
    → bind the configured measurements listener
    → start gRPC, rate-cache, measurements, catalog tasks, and the worker supervisor
    → wait for the gRPC and supervisor serving reports
```

Both listeners must bind before serving tasks start; a measurements bind
failure fails startup. The registered namespaces and stored keys load before
the first call, the namespaces first, so no account's private source starts
before its namespaces are known. If the store is unreadable, a supervised
loader retries, and until a load succeeds every call that resolves an account
answers with the store's retryable problem 7329: the ExecutionService calls,
`StreamPrivateEvents` as `UNAVAILABLE`, and the AdministrationService account
calls `GetAccountConfiguration`, `ApplyAccountConfiguration`, the two OKX
account-configuration calls, `GetApiKeyInformation` and `GetSubAccounts`.
`GetIdentity`, `StreamTransportFacts` and the public paths serve throughout.
When the load succeeds, each account's sources start as at any boot, with a
snapshot and a fills correction. Without `DATABASE_URL`, no load or retry runs
and an account call keeps its not-declared refusal. See
[Venue keys](../operations/configuration.md#venue-keys).

Starting the process does not claim that every venue is reachable or
authenticated. Catalog discovery starts an eager refresh of configured scopes
at boot, then refreshes on lookup misses and periodic sweeps. A sweep refreshes
every scope concurrently and ends when every scope has; lookup misses are read
one scope at a time. A sweep is due six hours after the previous one started,
and lookup misses refreshed in between do not move it. Each scope's refresh
runs in its own task, so a failure in one venue's catalog, a panic included,
fails that scope only. A catalog read is EXI's own work: it is charged to the
venue's REST budget at the weight the venue declares. An exhausted estimate or
a venue refusal delays the read when it ends within a minute, the longest
window a catalog read's limit refills in.
One that lasts longer, such as a venue's IP ban or an estimate a signed refusal
pushed out, fails that scope's read at once, so it holds neither the sweep nor
another scope's refresh. A venue's deadline then refuses the scope's later
reads without a request until it passes (§ [Commands](../governance.md#commands)).
Discovery reads such a scope again when that refusal ends, whether or not a
lookup asks for it: a 75-second deferral after 75 seconds, a five-hour ban
after five hours. The read is due at the end of the refusal recorded on the
scope, so it neither asks the venue earlier nor waits inside the read, and
other scopes are read in the meantime. A failed read, including one refused
this way, becomes the scope's reported problem in place of any earlier one: a
scope without a copy answers it, and a scope with a copy states it beside the
unchanged copy. A refused read is reported with category `RATE_LIMIT`, and
`retry_after` holds the time the refusal still had to run when the read was
refused. The scope keeps that problem until its next read, and `retry_after`
does not count down meanwhile. A refusal the read waits through is not
reported; the read's own outcome is. A refresh offered by stream admission and
deferred by the budget or the venue leaves the scope as it was. A retained
cache can answer while refresh is in progress; each call reports its own
failure.

A historical candle, mark-price, funding, risk-tier or public history request,
a command, or a venue-fresh account or history read that looks its instrument
up in a catalog EXI has not read yet is answered with the retryable problem
7614, `Catalog discovery has not completed`. A command refused this way is not
sent. A venue answer that names an instrument of such a catalog refuses the
read with 7614, or only that row where the read refuses rows one by one; an
answer to a command already sent stays ambiguous.

When a loaded catalog lacks an instrument, EXI refuses the read before sending
a venue request. Candles, mark prices and funding normally report unsupported
scope (7642). For [Coinbase spot candles](../venues/coinbase.md), a missing
symbol while no spot product is trading reports a retryable dependency
failure (7644). The risk-tier reader reports an unresolved instrument as
7646. A request whose path reads no catalog, such as an account read answered
from the picture, is independent of catalog discovery.

The durable fact store keeps a small connection pool, one connection per
private source an account can run plus one for commands and reads, and
prepares each statement once per connection. Keys load at run time, so the pool
is sized for one stored key per configured venue and opens a connection only
when it is first used.

## Schema migrations

EXI creates and migrates its Postgres schema, `exi`, itself. The migrations are
built into the binary (`fact_store/schema.rs`), and `exi.schema_version`
records each version EXI applied. The first connection the fact store opens
applies every pending migration before any statement runs. At boot that
connection is the stored-key load, so the schema is current before EXI serves
an account. The run is one transaction under a transaction-scoped advisory
lock keyed by the ledger's name: a second EXI starting beside the first waits
for the lock and then finds nothing pending.

Version 1 is the baseline. When the `exi` schema is absent or holds no object,
the baseline creates every table, and the schema too when it is absent. When
the schema already holds objects, the baseline records itself and changes
nothing, but only if those objects are exactly the ones it creates.
`schema/shape.sql` describes the schema one line per relation, column in
table order, constraint, index, comment, trigger, rule, policy, function and
type, leaving out owners, grants and storage. A relation also states its
replica identity when it is not the default, and a relation that inherits or
is a partition states its parent; an index states when it is invalid, not
ready, or the relation's replica identity. The description must equal
the baseline's line for line. This is how EXI adopts an `exi` schema that a
deployment built before EXI managed it. Any other schema is refused with its
first differing line, and the transaction writes nothing.

Version 2 adds `exi.namespace_prefixes`, the registered namespaces. Every
migration after the baseline only adds objects an older EXI neither reads nor
writes. An EXI whose ledger records a version it does not know, because a
newer EXI applied it, logs those versions and proceeds, so a rollback to an
older bundle runs on the newer schema: such an EXI ignores the registration
table and its own ledger rows.

The migration transaction bounds its SQL waits and EXI wraps the migration and
the boot load of the registered namespaces and stored keys with client-side
timeouts: a lock it cannot take within 5 seconds, a statement running longer
than 30 seconds, the store's connection bound, or the client-side migration or
store-load timeout fails the boot attempt with that reason. A stalled or
unreachable store therefore delays a booting EXI by a bounded time; the
stored-key load fails, the listener binds, and the supervised loader tries
again.

A failed migration makes the store unavailable, as an unreachable store does.
EXI logs the reason, and every call that needs the store answers with a
retryable dependency problem carrying it. The stored-key load fails with it too, so
EXI serves no account until a migration succeeds, while the public paths,
which never use the store, keep serving. A failed migration is not attempted
by every call: the next attempt waits on a backoff that starts at one second
and doubles to thirty seconds while failures continue, whatever their reason,
and only a successful migration starts it over. Every `schema::migrate` error
takes that backoff, a transient connection, lock or statement failure
included, so a transient failure can delay recovery by up to thirty seconds. A
repeated failure is logged once per change of reason, so a refused schema
costs one connection and one shape query per wait, and a schema the operator
corrects is adopted without a restart.

The role in `DATABASE_URL` creates the ledger table in `exi`, and on a new
database the schema and its tables, so it needs `CREATE` on the schema, and on
the database when the schema is absent.

## Namespace registrations

`namespaces.rs` keeps the registered namespaces. The table
`exi.namespace_prefixes` holds one row per venue and prefix, naming the
namespace that holds it; removing a prefix deletes its row, and the record of
orders and fills keeps the attribution history. Memory holds the same table,
loaded once before the stored keys. A row whose venue this build does not
implement, as after a rollback to a build without that venue, is logged and
left out; two namespaces' overlapping rows fail the load, and accounts keep
waiting with that reason.

One change runs at a time in a process. A registration the namespace already
holds is answered from the copy this process loaded, without touching the
store. That copy takes only this process's commits, so the answer is exact
while this process is the only one changing the registrations; a second EXI on
the same store answers from the copy it loaded, and a peer's change does not
reach it. The holder a removal checks first, and whether a shorter prefix of
the namespace still covers every ID under the removed one, come from the same
copy. Any other change runs in one transaction that takes `LOCK TABLE ... IN
EXCLUSIVE MODE`, reads every row, applies the rules of
[governance](../governance.md#the-logic-exi-owns), writes, and commits; memory
takes the committed rows. The table lock keeps two EXIs on one store from
interleaving writes; it does not refresh either process's copy. The record
check reads `exi.orders`, `exi.order_updates`, `exi.executions` and
`exi.native_execution_entries` for a client order ID that starts with one of
the new prefixes and carries another namespace's label, in one statement for
all of them. The open-order check reads each served account's picture, not the
record, so an order of an account EXI no longer serves does not block a
removal.

Attribution reads the registrations through one shared handle,
`exi_venues::namespaces::Namespaces`, which the fact store holds and the
registry replaces after each commit. An account runtime passes the same handle
to its venue execution and private connector when it is built, and every
lookup reads the handle anew, so a registration applies to the next fact
without restarting a source. A lookup scans the venue's prefixes under a read
lock and answers with the namespace of the first one the client order ID
starts with; prefixes of different namespaces never overlap, so the first
match decides. An ID that starts with none, or an empty one, is foreign.

## Authenticated transport containment

`RestAuthority` owns one process-local circuit per canonical authenticated REST
origin (`scheme://host:effective-port`). It composes availability admission with
the existing rate scheduler; it does not replace rate or request-weight
accounting.

Public history uses the same authority, with the [declared process share](../operations/configuration.md#history-weight-share)
kept outside trading and account capacity. Every sent request charges the
local count, including unattributed requests and consumer attempts sent after
the estimate is spent. Venue usage headers update the shared-IP observation
without erasing that local count. `acquire_history` waits for the next capacity
window within the call's existing deadline. Decaying pools replenish the local
share at the venue's rate divided by the share divisor, as well as limiting its
burst. All history readers use it, including key-bearing public reads and
requests labelled as trading. Local exhaustion returns the existing EXI
postponement problem, `7308`; venue deferrals keep their separate meaning.

The first classified transport failure opens the origin. EXI's own recovery
work then shares one paced read-only probe. Consumer commands and reads still
attempt transport and report that attempt's answer; an exhausted local estimate
does not hold them back. A venue-issued deferral with a stated deadline applies
to matching requests until expiry. A deferral is scoped to the origin, to one
account's new orders on one market, or to one public venue and market, so an
account order-count refusal does not block unrelated reads. A complete decoded venue reply closes the
circuit. WebSocket recovery can accelerate a probe but cannot close the circuit.
Consumer attempts and deferred internal work have separate counters.

Circuit state resets at process start. Order facts do not: a boot-time
authenticated read encounters the same admission path, and a restarted process
rebuilds its order view from the venue and the private stream.

The gRPC report is emitted from inside the accept loop, and the worker
supervisor reports before entering its run loop. Startup returns once both are
scheduled and armed; a face that fails first fails startup. The native
deployment probe then calls `GetIdentity` ([identity and status](../operations/health.md#native-process-probe)).

## Supervision and shutdown

The supervisor moves through:

```text
Starting → Running → Draining → Stopped
```

The supervisor runs each worker on its own: the public acquisition worker and
one private worker per configured account. An unexpected worker exit is logged
with the worker's name, and the worker restarts alone after one second when
retry is allowed.

Each private account coordinator runs in its own task. The supervisor owns and
cancels that task with the account lifecycle.

`ExiServing::run_until_shutdown` waits for SIGINT/SIGTERM or for a serving face
to exit unexpectedly. During normal shutdown it:

- signals the worker supervisor and waits for it to finish;
- closes market-data subscribers;
- signals the gRPC, rate-cache, measurements, and catalog tasks;
- joins those tasks;
- flushes traces and stops the CPU profiler; a failed trace flush or profile
  upload is logged and does not change the process's exit result;
- flushes the non-blocking logger as `main` exits.

The supervisor gives each worker five seconds to finish and then aborts it.
Inside the public acquisition worker, each venue lane has four seconds to finish
its own teardown before it is aborted. The later joins of the gRPC, rate-cache, measurements,
and catalog tasks have no deadline in `ExiServing::stop`. If a serving face dies
before a shutdown signal, the process exits with failure.

## Listener and state settings

[Configuration](../operations/configuration.md#process-settings) owns the
listener, source-stamp and state-root settings. The state root holds the REST
usage cache, so a restart within the same minute starts from the usage the
venue last reported.

Current orders and positions are reconstructed from authenticated snapshots and
private events after startup; the state root does not hold them.

The catalog copy, the historical Kline cache and subscriber queues live only in
memory. They are bounded views, not financial records or the market-data
archive, and every answer from them states when EXI read the venue. The
Kline cache holds only candles a venue read returned, and a later read replaces
a candle it disagrees with. EXI answers a page with the candles it holds from
its first open on, and reads the venue from the first open it holds no candle
for, asking for the rest of the caller's page size. The page ends where a full
venue read would end, and each held candle is as EXI last read it. The page
states the earliest time EXI read one of its candles. When the venue answers
the unheld part with no candle, the page does not continue from it. The two
most recently closed Kline intervals bypass cache admission so venue-side late
revisions remain visible to callers: a page that reaches the last closed candle
reads them from the venue.

Historical, risk-tier, Kline and exchange-time HTTP requests use the caller's
remaining gRPC deadline, or 10 seconds when no deadline is supplied. The HTTP
client has no timeout that shortens a longer caller deadline. Cancellation also
ends the read. The Python SDK supplies a 60-second unary deadline.

Funding and additive history follow each venue's pagination and rate budget
within the caller's deadline. The 1,000-row page size is one published page;
callers page through any volume. Background catalog refreshes retain their
30-second HTTP timeout and do not wait on a catalog RPC's caller.

## Module map

The service owns process composition, delivery, and state. `exi-venues`
owns venue protocols, shared transport and scheduling, and the common adapter
language:

| Area | Crate | Modules |
| --- | --- | --- |
| Contract boundary | `exi-gateway` | `binding`, `client`, `grpc`, `identity` |
| Process and control | `exi-gateway` | `boot`, `cli`, `config`, `runtime`, `service` |
| Shared clock | `exi-venues` | `clock` |
| Outbound REST and scheduling | `exi-venues` | `rest_authority`, `scheduler`; shared transmission-phase classification lives in `venue/authenticated_transport` |
| Public acquisition | `exi-gateway` | `acquisition`, `acquisition_queue`, `catalog`, `demand`, `depth_sequence`, `historical`, `market_stream`, `public_pipeline`, `market_hub`, `subscriber_delivery`, `subscription`, `supplement`; see [Stream implementation](streams.md) for what each owns |
| The book | `exi-gateway` | `book`, `book_delivery`, `book_source` |
| Execution, credentials, and private state | `exi-gateway` | `administration`, `credentials`, `execution`, `execution_constraints`, `fact_store`, `private_service`, `private_stream`, `venue_execution` |
| Operational evidence | `exi-gateway` | `measurements`, `transport_fact_stream` |
| Venue registry and interfaces | `exi-venues` | `venue_registry`, `venue/adapter`, `venue/execution_seam`, `venue/private_seam`, `venue/public_seam` |
| Native venue work | `exi-venues` | One folder per venue under `venue/`, including its `declaration` |
| Decimal and JSON syntax | `exi-syntax` | `decimal`, `json` |
| Request tracing and CPU profiling | `exi-telemetry` | The crate root and `cpu_backend` |

`public_matrix` is re-exported from the contract crate rather than implemented
as another EXI module. There is no `delivery` module; per-instrument book
delivery and per-subscriber stream delivery are separate modules, listed
above.

The book (§ [The book](../governance.md#the-book)) tracks each instrument a
consumer has asked for: `book` holds the explicit interests and their views,
`book_source` joins the raw depth relay's deltas to a fresh snapshot and
detects a gap or a crossed book, and `book_delivery` pushes each view's
snapshot at its subscriber's rate, coalescing ordinary pushes and delivering a
stale transition immediately. `fact_store` is the durable Postgres store for
orders, executions and movements (§ [Startup order](#startup-order)).
`exi_telemetry::server_span` extracts incoming W3C `traceparent` headers
case-insensitively to link gRPC requests into the caller's trace, and opens a
fresh root trace when a request omits `traceparent`.

## Current limits

| Limit | Boot value |
| --- | ---: |
| gRPC HTTP/2 stream window | 8 MiB |
| gRPC HTTP/2 connection window | 16 MiB |
| Per-subscriber queue | 16,384 records / 16 MiB |
| Catalog refresh | 6 hours, plus demand-triggered reads and scheduled rechecks |

These numbers describe this implementation, not the wire contract. Consumers
see their effects through gaps, resets, rate-limit results, and typed status.

A venue adapter can request another read of one scope after a failed read
or a published observation. Discovery schedules it a minute later unless
the venue specifies a retry time. A new observation replaces the schedule
for that scope. The [Coinbase spot adapter](../venues/coinbase.md) uses this
to detect reopening. EXI logs the venue, market, state, observation time and
counts of instruments, trading instruments, halted instruments and rejections
for each published scope.
