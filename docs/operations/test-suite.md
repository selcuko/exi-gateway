# Test suite

The EXI test suite judges what EXI's venue code reports against what the venue
actually sent. It lives in `crates/exi-suite`, outside the venue crate, and
runs offline: it needs retained venue bytes, never a venue connection or a
credential. The capture format, the capture readers and the decode passes
live in `crates/exi-capture`, which the capture tools share.

```bash
make test-corpora EXI_CORPORA=/path/to/corpora EXI_TEST_BIN=/path/to/bin
```

The tiers that read real venue captures run where the captures are kept. This
repository publishes only the two synthetic fixture sets under `corpora/`; the
maintainer keeps the real captures and runs these tiers over them, and a pull
request that needs that evidence links the run.

`make test-corpora` runs `make corpora-prepare`, then `make corpora-run`.
`make corpora-prepare` runs the external Rust tests with the `corpora`
features, reading the captures under `EXI_CORPORA`, then builds `exi` and
`exi-suite` and copies both binaries into `EXI_TEST_BIN`. `make corpora-run`
runs decode, loopback integration, the Python SDK and agreement from those
copies over `EXI_CORPORA`. Each tier prints `time -p` output followed by one
`exi-tier name=… status=… exit=… wall_seconds=…` line.

Without captures, `make test` runs every external Rust test against the
synthetic fixtures, `make test-postgres` runs the Postgres store tests, and
`make coverage-map` checks the coverage map. `make verify` runs those three, and
a maintainer runs it on Linux and macOS before a change merges.

The decode and agreement tiers execute the suite binary over every retained
frame, and the workspace crates it links are the hot code. The development
profile optimizes each of them at opt-level 1, so the heavy tiers run optimized
without a second build profile or a duplicate dependency set. The list reaches
the smallest crate the suite links, because at opt-level 0 and 1 rustc reuses a
generic function an upstream crate already compiled. `exi-gateway` itself stays at
0. Debug assertions and overflow checks stay on, and decode and agreement
output is identical to an unoptimized build. The test profile pins the same
packages back to 0, so the unit test binaries keep their compile cost.

## Where its expectations come from

Every rule compares EXI's output with something EXI did not produce: the
capture's bytes, manifest and receive clock, the venue's documentation, the
contract and its public matrix, or the [governance](../governance.md) page.
Nothing is compared against a stored output of EXI, so a failure cannot be
fixed by refreshing a file. Either the decoder changed what it reports, or the
capture and a rule disagree, and both need a reviewed decision.

## Tiers and commands

| Tier | Run one tier | Judges |
| --- | --- | --- |
| Coverage | `make coverage-map` | The EXI source inventory: every must-map item in the crates the map names (`exi-gateway`, `exi-venues` and `exi-contract`) is in a unit, every member and claim resolves, and the map's groups, claims, budgets and known registers are complete and consistent |
| Decode | `make corpora-run` | Retained frames through the venue and catalog decoders; retained REST answers through EXI's history readers |
| Unit | `make test`, `make test-postgres` and `make corpora-prepare` | Every external test in `exi-gateway`, `exi-venues`, `exi-contract`, `exi-test` and `exi-suite`, through `cargo test --locked`; the Postgres tests start a throwaway Postgres 16 on a Unix socket in its own directory, with no TCP port, and EXI's own migrations build each case's schema |
| Integration | `make corpora-run` | The unmodified binary against captures from all eight venues, plus Python SDK catalog, admission, stream lifecycle, transport facts and rollout reports |
| Agreement | `make corpora-run` | A confirmed 1m WebSocket candle and the independent REST statement of that minute on OKX, Binance and Bybit |

The public-session timer tests, `exi-venues/tests/session_timers.rs`, the
Gate.io acknowledgement-deadline cases in `exi-gateway/src/boot.rs`, the
heartbeat phase of `exi-suite/tests/kraken_keepalive.rs` and the supplement
poller's UTC-cadence case in `exi-gateway/tests/core_runtime.rs` run production or
representative intervals on a paused Tokio clock rather than lowered
wall-clock constants, so each case keeps its margin without waiting on the
host clock. The cadence case reads a stated wall clock that moves with the
paused clock. Tokio moves a paused clock to its next timer whenever the
runtime idles, even while a request, an answer or a frame is in transit
through a loopback socket. While one the test waits for is in transit, the
test holds the clock by yielding, under a real-time bound so a broken path
fails instead of hanging. A loopback venue's own delay before it answers is a
timer, and the clock may move to it. With nothing in transit, the clock may
move to the next timer.

The Kraken futures session case, `exi-suite/tests/kraken_keepalive.rs`, reads an
`exi-public-keepalive-probe/1` capture; `corpora/README.md` owns that schema
and its files. A loopback peer replays the captured subscription
acknowledgement and snapshot, withholds Kraken's unsolicited server pings so
only EXI's own heartbeat is tested, answers the first three pings with the
captured protocol pongs, then stops answering. The case asserts one connection
epoch, one acknowledgement, one snapshot, four pings, three pongs, and that the
unanswered ping loses to the Futures read-idle replacement. It judges one
retained protocol sample, not a live venue session; the shared driver's timer
matrix stays in `session_timers.rs`.

The supplement-epoch, catalog-miss, catalog-ban, KuCoin bucket-grid and
history-reserve cases in `core_runtime.rs` and `venues_b.rs`, and the catalog
discovery cases in `exi-gateway`'s `boot.rs`, also run on a paused clock. From
before their first loopback exchange a yielding task holds the clock still. It
then moves only by explicit advances to the poll, budget reset, sweep or
refusal end a case waits for, and the catalog-ban and KuCoin cases never
advance it.
The history-reserve case checks one millisecond before its refill that the
read is still waiting and unsent. The persisted-ban expiry in `binance_limits.rs` pauses the clock
after its child-process part, which makes no later exchange, and advances it
past the stored deadline. A fixture that needs a date uses a stated wall clock
given to the REST authority or the poller, or a fixed stamp, never the host
clock. The Postgres picture cases keep the running clock, since a real
Postgres answers them; a read repeats as soon as the runtime has run its
other ready tasks, so a case waits only for the work it observes.

## Coverage map

`crates/exi-suite/coverage/` holds the map. `map.toml` is its one
configuration and registration source: the scanned crates, the left-out
traits, the inventory shape and the four registered tiers (`decode`, `binary`,
`sdk`, `agreement`). `units/G01.toml` …
`units/G08.toml` map every function and declared operation in `exi-gateway`,
`exi-venues` and `exi-contract` to a unit, `scenarios/<tier>.toml`
states each tier's claims, and `budgets/` and `known/` are absent because no
tier measures a map budget or cites a known defect today.

`make coverage-map` reads that map, scans the three crates with `exi-test`'s
scanner and judges it with its checks. The checker finds the scanned crates
beside `exi-suite`, the crate that holds the map, so it does not depend on the
workspace's directory names. It compiles `exi-test` alone: no
server, capture or suite. `exi-test`'s own library tests run in the unit tier. The map states one group range and
one `#[path]` resolution rule; `venue_registry.rs` declares the eight venue
trees that way, and the scanner follows them.
`crates/exi-suite/tests/coverage_map.rs` runs in the unit tier and compares
the map's registration and the suite's rule and control inventory with the
compiled lists; it also asserts the real map judges clean. Each claim is either
a claim on a unit's own behavior (`partial` or `good`) or a control claim
(`smoke`) that states the gap its planted defect does not judge. The checker
prints the accounting (`total`, `unit`, `control`), and the guard requires each
control claim to name exactly one of the suite's stated controls. A unit no
claim names is `none` in the group summary: that count is the map's visible
gap, and the checker reports it rather than treating it as judged. The map does
not cover macro-generated impl methods or the generated contract surface; the
external crate tests and the contract generation own those.
A test that reads a retained capture compiles only with its crate's `corpora`
feature (`exi-gateway`, `exi-venues` and `exi-suite`) and reads the capture at
run time from the directory `EXI_CORPORA` names; no capture is compiled into a
test. The Postgres tests compile only with `exi-gateway`'s `postgres` feature.
A plain `cargo test` therefore needs neither the captures nor Postgres.
`make corpora-prepare` turns the `corpora` features on and passes the
`EXI_CORPORA` it is given; `make test-postgres` turns the `postgres` feature on.
The cases over the synthetic sets, `corpora/okx/deterministic/` and
`corpora/kraken/deterministic/`, read nothing else, so a plain `cargo test`
runs them. Each set holds the catalogs its cases load, hand-authored like its
answers. A venue's catalog is process-wide and a load replaces its market's
instruments, so these cases form a test binary of their own,
`exi-suite/tests/synthetic_sets.rs`, where no retained catalog replaces the
set's while a case reads it.
`make test` is one `cargo test --workspace --locked`, so every library, binary
and integration test runs once. With parallel test execution, a Postgres test binary starts one
throwaway Postgres 16 and gives each case an empty database of its own, which
EXI's first store connection migrates; the binary stops the cluster once no
case is running. The cases that judge EXI's schema against one a deployment
built before EXI managed it (adoption, a refused schema, and the baseline's
equality with that schema) clone a template database built once per cluster
from `crates/exi-gateway/tests/fixtures/adopted-schema.sql`, the `pg_dump`
recording of that schema. The case that judges an EXI whose store is unreachable stops the
cluster and starts it again; cases run one at a time, so no other case sees
the stop. A single-threaded run retires the cluster after each case and
recreates it for the next.

The Postgres tests run the PostgreSQL 16 server binaries in the directory
`EXI_POSTGRES_BIN` names. Unset, they use the PGDG package's
`/usr/lib/postgresql/16/bin` on Linux, built with LZ4 support, and Homebrew's
`postgresql@16` on macOS. A case that judges a statement's plan loads the
`auto_explain` module, which each of these builds ships.

## Conformance matrix

The decode tier prints every declared venue and market with the catalog,
execution-constraint, margin-term, fee-rate, history, private-frame, command
and account-read categories, followed by all 15 public families. Each row
states the adapter state, its retained-capture evidence and the
conformance-audit issue, and, when a use inventory is given, which consumers
use the cell. An unsupported public-family row also prints the venue's current
API documentation citation from its declaration.

The public-family declaration has no absence default. Each cell is explicitly
supported, missing or unsupported. The command exits non-zero when a cell is
unstated, so a new family or venue cannot inherit `NotApplicable`. A supported
row can still say `none` under evidence; later capture work turns that visible
gap into evidence without changing the venue declaration.

EXI knows no consumer, so a deployment states its own use in a use inventory:
a TOML file with one or more `[[consumer]]` tables — each holding a one-word
`label`, a single-line `description` and non-empty `cells`, the capabilities it
uses keyed by `"<venue> <market>"` in the matrix's own labels — and an optional
`[unused]` table listing supported cells intentionally left unused. `exi-suite
decode <corpora> <inventory>` validates the inventory against the declared
matrix before reading any capture, refusing empty consumer lists, empty
consumers, multi-line descriptions, cells listed in both a consumer and
`[unused]`, and cells the matrix does not print. Its use column prints the
listing consumers' labels, `unused` for cells listed in `[unused]` or not
supported, or `unlisted` for a supported cell listed in neither, and prints
each consumer's description below the matrix. `make corpora-run` gives none, so
its matrix has no use column. On the capture-only stage's venues the fee-rate,
private-frame, command and account-read rows are `excluded`. The command is
offline: it replays retained public captures and makes no venue or production
request.

An execution-constraint row is `unsupported` for a market the venue declares
market-data only (KuCoin Futures), which has no execution operations to judge.

The maintainer's evidence report for a freeze stage reads this matrix with the
maintainer's use inventory, reports any command failure with its stderr,
refuses a matrix without a use column or with any `unlisted` supported stage
cell, and prints the inventory path it used. It reads the running candidate's
`exi_venue_inputs_total` series and prints each supported, used cell's decoded
count, rule-of-three target and refusal count. A refusal is an answer EXI could
not express; an answer it typed as a venue error is decoded, and a read that
failed or was cancelled counts under its own outcome rather than as a refusal.
It names the candidate revision and start time, says the deployment's EXIs
serve every stage's cells, sums them when a cell is served by more than one,
and exits non-zero for a missing or short cell or any refusal; an explicitly
`unused` cell is reported as a probe cycle and does not block the gate. The
count is the counter's value since the candidate process started; a restart
after that start refuses the report.

When a used cell's seven-day rate is zero, the report uses 100,000 for trades,
BBO and depth, 1,000 for other public families, and 30 for everything else.

The Binance refusal cases retain production status, native code and message
fields from a production EXI's log in a retained Binance capture.
They judge 418/-1003 as an IP ban and 429/-1003 as a rate refusal; the capture
does not retain raw HTTP bytes or headers. The restart case launches the
ordinary EXI binary twice against loopback with a persisted future ban,
requests the banned market's clock, and observes a rate-limit refusal and no
connection to that market's host. Separate cases check public/signed admission, later-deadline
retention, expiry from the stored deadline, and that funding history admits no
more than Binance's documented 500 requests in five minutes.

Every tier runs offline. The integration tier starts local processes and
loopback listeners, uses temporary state, and removes them when it exits.
Each EXI process binds its gRPC and measurement listeners on ports the kernel
assigns, and the tier reads both bound addresses from the process's log; a
process that has not logged them within 60 seconds fails the tier. The
tier needs no container, database, venue connection or credential. Separate
capture tools acquire evidence. `exi-gateway`'s `private_capture` example
retains private frames and authenticated REST answers for snapshot, balances,
order placement, edit and cancellation. It omits credential material and
account identifiers; its format is described in `corpora/README.md`. A dry run validates
the venue adapter calls without making a venue request. Acquisition does not
make those inputs passing evidence: the suite judges no private capture's
values. It does refuse a retained private body that states an account
identifier: `exi-suite/tests/private_corpus_identifiers.rs` reads every body of an
`exi-private-capture/1` capture and every retained documented private example
with the rule the capture command applies before it writes a
body, and a planted account UID is its control.

Integration and suite-wide tests live under each crate's `tests/` directory,
and production modules may also carry `#[cfg(test)]` unit modules; `cargo test --locked`
runs both. Other EXI test changes can add files under a crate's `tests/`
directory without changing this wiring.

## What the decode tier judges

Each capture is decoded twice: once with the capture's own connection epochs,
so a value stated earlier in the same epoch may carry into a composite, and
once with a new epoch before every frame, so nothing may carry.

| Rule | Holds | Source of the expectation |
| --- | --- | --- |
| provenance | A versioned capture's hashes, frame records, sessions and stream counts agree; a legacy manifest's streams appear in its bytes | The manifest |
| catalog | The retained catalog bodies decode, and every demanded instrument is in them | The venue's catalog response |
| decode | Every frame with the required retained input decodes | The venue's bytes and captured catalog metadata |
| coverage | Topics with judgeable market facts publish; a documented skipped input succeeds without publishing | The venue's bytes, documentation and the [venue guides](../venues/index.md) |
| family | Every published family is declared for the venue and market, and carries its own payload | The contract's public matrix |
| symbol | Every symbol is stated by the frame or recorded by the capture | The venue's bytes |
| value | Every exact value was stated in the epoch, or is a contract count the venue documents, converted by the factor the retained catalog states | The venue's bytes and documentation |
| identity | Trade ids, trade sides and sequence bounds are the frame's | The venue's bytes |
| chain | A reported predecessor is stated by the frame, or is where the same feed's previous event ended in this epoch, or was stated by a history frame such as Kraken's trade snapshot | The capture's own sequence chain |
| time | EXI copies the receive time it was given; a venue time is one the frame states, in any unit, and every time lies within a day of the capture | The capture's clock and bytes |
| parameters | An event of a demanded feed carries the demanded interval and depth | The capture's recorded demand |
| magnitude | One instrument's reported prices stay within half to twice its median captured trade price; a funding rate stays within the suite's 5% per-period bound | Raw venue trade-price fields and the suite's funding-rate bound |
| book | A BBO and a depth snapshot are not crossed; a candle's low and high bound its open and close | Market structure |
| contract | The event, stamped as EXI's market hub stamps it, passes the contract's validation | The contract |

Kraken states only `seq`. EXI reports the previous frame's `seq` as predecessor
after checking they are consecutive. The chain rule checks that predecessor
against the capture's own sequence.

Older Kraken futures captures record EXI's former 1,000-level demand. Replay
uses their unchanged raw bytes with native-full demand and reports that
translation. Native-full book prices are judged against their source values
and the contract, without a band around trade prices: real resting orders can
be far from the market. The retained full-book case checks every snapshot
level and each delta against Kraken's bytes.

## Every rule must be able to fail

On each run, every applicable rule is handed a deliberately broken copy of
real decoded output. Controls include a price a thousand times too large, a
venue time in the wrong unit, swapped trade price and quantity, and an
unstated predecessor. The provenance control omits a recorded frame; the
catalog control removes a demanded instrument. These control frame accounting and catalog membership, not every
artifact-integrity check. The run fails when a rule misses its control. A
control with no subject is reported as not judged.

[Binance's zero-value individual trade rule](../venues/binance.md#individual-futures-trades-with-zero-price-and-quantity) skips the matching frames. Decode checks success and zero published
events. Its control inserts a real decoded trade into one such frame's output
and requires a coverage finding. The raw input stays in frame accounting and
binary replay, while its economic meaning remains unjudged. The rule does not
classify `NA` as a venue-defined marker or change ordinary zero book
quantities.

Price references come from explicit trade-price fields in the retained bytes,
with native symbols resolved by raw catalog fields. EXI's decoded prices never
set their own reference. An instrument with no captured price reference, a
non-JSON frame without an independent reader, or an exact comparison that
cannot be represented is not judged.

A MEXC futures capture without catalog metadata cannot establish the
conversion of contract quantities. Its quantity-dependent frames remain
unjudged. Raw frame and topic accounting still apply. A capture with the
metadata present receives the ordinary decode and publication checks. Coinbase
global book, BBO and open-interest quantities are judged in base coin, as stated
by the global instrument schema.

## REST history

The loopback case `history_waits_outside_the_trading_and_account_reserve`
spends the history share with named, unattributed and trading-labelled calls,
serving a retained 1,500-candle Binance response. History must stop below Binance's
documented 2,400 weight per minute and end as EXI postponement (`7308`) with
no venue request; the retained answer's usage header must not reopen it.
Trading and account requests must still reach loopback, and a read whose
deadline passes the next refill must wait and then be sent. It makes no claim
about private venue execution.

The decode tier also judges EXI's REST history readers: trade candles, the
open span's forming candle, mark-price candles, funding history, the additive
history operations (trades, BBO, mark and index prices, index and
premium-index candles, open interest, ratios, taker volume, liquidations,
continuous candles, recent depth commits and recent index prices) and the
catalog they read first.

Each REST history capture ties reader calls to the venue answers that
EXI's own readers received. `exi-gateway`'s `rest_capture` example takes them: the readers ask
every reader kind for one venue, market and native instrument, and a loopback
relay forwards each request to the venue and keeps the answer. The manifest
records its path and query plus the request headers that the venue adapter
declares as selecting the answer. It never records authentication headers,
signatures, timestamps, nonces or keys. The pass serves those bytes from
loopback origins, asks the venue's reader the same question again and judges
the answer.

The replay serves an answer only when the current request has the recorded
answer-selecting headers. A mismatch reports the capture as stale. Captures
from before request-header recording still work for venues that declare no
selector; superseded captures stay retained and carry their stale reason in
the manifest. Gate's [API v4 changelog](https://www.gate.com/docs/developers/apiv4/en/#changelog)
documents `X-Gate-Size-Decimal: 1` as selecting decimal futures size fields.

The Gate decimal-size capture from 2026-10-22 retains direct read-only probes
with `X-Gate-Size-Decimal: 1`; its manifests distinguish those probes from
native-reader acquisition. The REST tier judges candles, trades, open interest,
taker history and liquidation outcomes. The external Gate case also judges
catalog minimum quantities and depth/statistics supplements against the raw
tokens and catalog multiplier. The direct-probe manifest records whether the
size-decimal header was sent, and the capture also keeps Gate's answer to the
same candle request without the header. The case serves EXI the answer its own
futures request headers select, and the decoded volumes must equal the decimal
answer's sizes. The capture relay forwards the reader's end-to-end headers.
The external case also sends the retained `history_trades.body` and
`history_stats.body` through EXI's history readers, compares their decimal
contract sizes with the raw tokens, and plants a truncation control that must
fail. A reader refusal for a retained body is reported as a finding.

The retained requests come from EXI's request builders, so they are never an
expectation. They only pick the answer to serve. When a reader asks for
something the capture does not hold (another path, query, answer-selecting
header or production host), or leaves a retained answer unasked, the call is
not judged and the report names both requests. A new capture restores the
judgment. The rules:

| Rule | Holds | Source of the expectation |
| --- | --- | --- |
| provenance | Each retained file has the size and SHA-256 the manifest records, and the manifest hashes exactly the files its records name | The capture's manifest |
| catalog | The retained catalog decodes and names every called instrument | The venue's catalog response |
| request-symbol | For a retained REST request that names an instrument, the symbol it names is the venue's own symbol of that instrument in that market, as the retained catalog holds it. Gate futures candlesticks alone may prefix that symbol with `mark_` or `index_`. An index or currency selector on its own, or a request with no instrument selector, is outside the rule. A call that names no instrument of its own is reported as `not judged: no instrument in the request`; an unknown selector or unavailable matching catalog is also not judged | The retained request and venue catalog |
| outcome | A venue success becomes a page and an error becomes a refusal. A client error other than 429 is reported. A Gate liquidation answer with two orders at one time and no order id must be refused | HTTP status and the venue's documented answer envelope |
| scope | A page names the requested instrument, index or scope | The request |
| bound | Records plus refused rows stay within the page size | The request |
| value | Every value is stated by the answer, or is a contract count converted by the retained catalog's factor, the magnitude of a Gate futures size whose sign states the side, or a ratio equal to the quotient of the two proportions the same answer states, rounded half to even at 16 places | The venue's bytes and documentation |
| time | A venue time is stated by the answer, a page record lies in the requested window, a candle closes inside its own interval, and every time lies within a day of the request | The bytes, the request and the schema's intervals |
| identity | Trade ids, sequences and versions are the answer's | The bytes |
| order | A page and a funding list are oldest first | The contract |
| magnitude | Prices lie within half to twice the median close of the capture's raw candle answer; a funding rate stays within the suite's 5% bound | Raw closes read by documented column, and the suite's funding-rate bound |
| book | A candle's low and high bound its open and close; a BBO is not crossed | Market structure |
| contract | The answer passes the contract's validation | The contract |

Every REST answer rule gets a planted defect in a real answer on each run, as
the stream rules do. For every venue and market with a retained catalog and
instrument request, request-symbol controls plant EXI's normalized symbol,
another instrument's native symbol and the same native symbol under the other
retained market. An identical normalized and native form is reported as
unavailable. Every control that can run must be a finding, and a cell where no
control can run fails the self-check. The provenance control changes one byte
of a retained answer in memory, so its hash no longer holds. A capture whose
files fail their hashes is not judged at all.

Some answers are printed as not judged, with the reason: a call where EXI
makes no venue read (no reader for that venue and market, or parameters the
reader refuses locally); a call whose requests the capture does not hold; a
refusal for retention, cursor progress or an
acquisition bound after a venue success, because the reach of the venue's list
needs a venue reader the suite does not have; and values of rows EXI refused.
The order of a candle decoder's rows is not judged because EXI's service sorts
and trims those pages.

Some readers compare a window or its rows with the wall clock: Binance futures
statistics, trades and history candles, Bybit index and premium-index candles,
OKX trades, statistics and funding-rate history, Gate.io funding-rate history,
and KuCoin index prices and open interest. The pass
gives each call a REST authority whose wall clock states the time the capture
recorded for that call: its first answer's observation time, or the catalog's
for a call without an answer. A retained window is therefore judged as it was
when it was captured, however old the capture is.

The last part of the output lists every reader for each venue and market as
judged, refused or not captured.

## Documented private wallet reads

A retained set holds Bybit's documented
wallet-balance answer and wallet-stream frame. They are documentation examples,
not an account capture; the manifest names their pages and every value the
suite substitutes. `exi-suite/tests/bybit_unified_wallets.rs` decodes the
REST answer through Bybit's ordinary response decoder under the Spot and
Futures scopes, and the frame through the private-stream decoder, and checks
each decoded value against its documented field. The documented row states 0
for the locked amount, accrued interest, borrowed amount and spot borrow, so a
third case gives every field of both rows a distinct value, a nonzero spot
borrow included, and checks that each contract field takes its own.

`exi-gateway/tests/postgres.rs` runs EXI's private worker against a loopback Bybit
that answers the correction's REST reads and relays a wallet frame. After the
correction and the frame, Unified, Spot and Futures account reads all answer
with the requested wallet. The frame's values replace the corrected ones with
its time, its spot borrow included, and a coin it names for the first time
carries its spot borrow. Spot carries no position and no refused position row
while Futures carries both, and a coin stating no `locked` is answered beside
the others. These cases judge decoding, the contract and the account picture;
they do not replay authentication or account effects, or judge how a consumer
derives a free balance.

## Private sessions over loopback

Two cases in `exi-suite/tests/venues_b.rs` run a venue's private connector
against a loopback WebSocket peer with a fixed test key. Coinbase's binds its
portfolio through a loopback REST answer and then publishes a documented user
order. Binance Spot's signs its user data subscription. The peer checks the
signature against its own HMAC of the documented payload and answers. It then
sends a documented `executionReport`, a ping, the documented
`outboundAccountPosition`, and the same event with 4,000 balances, which is
larger than the WebSocket library's 128 KiB read buffer, and closes. The case
requires every frame to arrive unchanged and decode, the pong to carry the
ping's payload, the session to go on after the ping, and the close to end the
session as a lost connection. Neither case authenticates with a venue or
reaches an account.

## Compressed public sessions

`exi-venues/tests/public_session_deflate.rs` runs the public session driver
against a loopback peer that frames and compresses on its own: raw deflate
through flate2, a sync flush with its 4-byte tail removed, and RSV1 on a
message's first frame. Every retained frame of Binance, Bybit, Coinbase,
KuCoin and OKX must reach the driver byte for byte under each answer those
venues give to the offer: context kept, the server's context reset, both
contexts reset, and the offer declined. Before the frames, the peer inflates
EXI's own subscriptions with one inflater per connection where EXI may keep
its context and a fresh one per message where it may not. A compressed
message split over three frames, with a ping between the first two, must
arrive whole and the ping must be answered with its payload. An answer of
`client_max_window_bits=8` must fail the connection.

`exi-venues/tests/public_session_deflate_memory.rs` opens 100 sessions the
peer declines and 100 it accepts in one process and reads the resident set
around each hundred. Compression may add at most 0.5 MB to a connection. The
file holds that one case, so its test binary runs nothing else meanwhile.

## Agreement between venue sources

The agreement tier binds a retained WebSocket capture to raw REST responses by
the WebSocket manifest's hash. It compares open, high, low, close, base volume
and quote volume for each named, confirmed minute. Binance and Bybit futures
must have a raw catalog establishing the supported linear volume units. An
unfinished candle, failed acquisition, venue error or unsupported reader is
not judged.

Both raw sources must agree before the decoded candle is judged. If they
disagree, the report names the source disagreement; it does not choose a
winner. Each applicable run changes a real decoded candle price to confirm
that the check catches it. A stored copy of EXI's own output is not an
independent venue source. Cross-venue price observations are diagnostic:
instrument, quote, contract, market and time window matter, and a difference
alone is not a decoder defect.

## Replay through the binary

The binary tier serves the capture's bytes over loopback, starts the ordinary
EXI binary, and reads its generated client as a consumer. It checks requested
feed admission, delivery, recorded prices and a new connection epoch after a
forced reconnect. When Bybit futures supplies an authentic one-sided ticker
frame, it also checks that EXI publishes no composite from facts carried over
the reconnect. Other inputs cannot establish that claim.

The replay tier runs four captures at a time, each with its own report; the
Make targets set `EXI_REPLAY_CONCURRENCY=4`, and the binary uses two when the
variable is unset.
A zero or invalid count refuses the run before any capture is prepared. A
capture with both controls starts three EXI processes plus one per applicable
subscription trial:
one for the full run, then two for the concurrent demand and read controls, then
one per concurrent subscription trial. The reports print in discovery order.
Until every demanded feed has reported a connected epoch above the first
connection's epoch, the three-minute bound resets only when a demanded feed
does so for the first time. A loaded host can miss the first connection's
connected status; the reconnect's epoch still proves the reconnect, so one
epoch above the first connection is the evidence rather than two observed
epochs. Each feed can reset the bound once; market events, later epochs,
repeated status and gap items do not extend it. Expiry before all feeds
reconnect fails the replay instead of judging it.

Once every demanded feed has reconnected, the full run ends on completion:
EXI has finished with every frame loopback wrote, and the suite holds every
item EXI sent it. Loopback counts the text and binary frames it writes after
the venue's handshake, data and control replies alike, on every connection; it
writes every route frame on each connection. EXI counts each public venue
frame in `exi_venue_frames_applied_total{venue, market}` once its
acquisition lane has finished with it: published, refused or dropped with a
replaced session. A control frame, such as an acknowledgement, a refusal or a
pong, counts after the lane has applied every event the session reported for
it. A frame that asks for a new connection, or that the session cannot
classify, ends its connection and counts after the session reports that end.
Completion therefore needs EXI to read every frame loopback writes: loopback
writes nothing on a connection after a frame that ends it, and a connection
EXI ends on its own, on a timer or by replacing its session, can leave frames
uncounted and hold the run until its bound, which names how many frames EXI
applied. No retained capture or trial does either.

Completion cannot hold while loopback's script still runs: while a connection
is still writing its frames, or a route loopback closed after its first
connection has not been replaced by EXI's reconnect. Loopback counts a route's
physical connections, not the subscription set its 100 ms settle collected, so
a subscription burst a loaded host splits cannot leave a completed route
looking unreplaced. Once the script has finished,
the suite reads EXI's `/metrics` every 20 ms. Completion holds when EXI's count
for the capture's venue and market equals loopback's and then, in a later
scrape, the suite's stream reports an empty queue in
`exi_consumer_stream_queue_records` and a
`exi_consumer_stream_items_sent_total` equal to the items the suite
received. EXI counts a frame only after it has queued the frame's items, and a
stream reads its queue again only after it has counted the item it took last,
so no grace period follows. For a partial plan, completion covers the
one-sided frame, so a composite fact published from pre-reconnect facts after
it reaches the judge. If completion does not hold within 45 seconds of the
final feed's reconnect, the replay fails and names the condition that was not
met. The demand control ends once every requested feed has reconnected, and
the read control at its first event; neither waits for completion. A
control's line counts only events: how many status items it reads before it
stops depends on whether it read a feed's status before EXI
[coalesced](../contract/streaming.md#conflation-and-overflow) a newer one into
it.

A subscription trial drives each stage with one action: a reply, retained
frames, a dropped connection or, for the added feed, a new stream. Stage 0
begins when EXI's first subscription request reaches loopback, within three
minutes, and every later stage begins with its action. Each stage ends on
completion over every frame loopback has written, once the condition the
table below gives it holds:

- **F**: completion only.
- **S**: the connection statuses and gaps the judge expects for each case feed
  in the stage, then completion.
- **R**: a subscription request after the stage's action, which follows EXI's
  reconnect, then the statuses and gaps the judge expects where it states
  them, then completion.
- **C**: the accepted feed's connected status for the stage's connection
  epoch, then completion.

| Case (captures) | 0 | 1 | 2 | 3 | 4 | 5 |
| --- | --- | --- | --- | --- | --- | --- |
| Accept (`bybit/futures-20261008`) | S | F | R | S | F | |
| Depth (`bybit/futures-20261008`) | S | F | R | S | F | F |
| DataFirst (`bybit/futures-20261008` and both `okx/spot`) | F | F | F | R | F | F |
| Dropped (both `okx/spot`) | S | F | R | S | F | |
| Repeat (both `gateio/spot`) | S | F | R | S | F | |
| Unnamed (both `gateio/spot`) | S | S | R | S | F | |
| Unsubscribe (both `gateio/spot`) | S | S | R | S | F | |
| AddedAfterReconnect (both `gateio/spot`) | C | F | R | C | the added feed's request, then C | F |
| Unattributable (`mexc/futures-20261008`) | S | F | R | | | |

That is 16 trials and 84 stages. A stage that has not ended 45 seconds after
it began fails its trial and names the condition it was waiting for. Market
events do not extend a stage, and no stage ends on elapsed time, so nothing
EXI publishes while it handles a frame loopback wrote can fall into a later
stage. A reaction EXI finishes later, such as a request it sends or a REST
read it starts, is read only where the table waits for it. No stage waits for
an EXI deadline. Two short fixed waits remain: loopback lets a new
connection's remaining subscription requests arrive for 100 ms before it
writes data, and EXI waits 125 to 250 ms before each reconnect, which every
full run and every stage marked R includes. The 100 ms settle no longer
decides a connection's generation, so a split burst delays no stage's end.
Coinbase spot reads subscription requests until one second of silence, ten
times the former wait, so a subscription a loaded host delivers slowly is read
rather than reported as a missing one.

DataFirst still depends on the real clock. It withholds the target
subscription's acknowledgement on the first connection in stage 0 until the
acceptance in stage 2, and the target subscription's request on the reconnect
in stage 3 until the acceptance in stage 5; on the first connection the other
subscriptions are answered as usual, while on the reconnect the controlled
loopback answers only the target subscription's acceptance at stages 2 and 5. The
trial fails if EXI's 10-second acknowledgement deadline fires in stage 0 or 3,
where the deadline's connected status would precede the data, or in stage 2
or 5, which expect no status or gap. The stages of each window end on
completion, well inside 10 seconds, so the deadline fires inside one only if
the host stalls EXI or the suite for that long.

Gate.io's acknowledgement deadline is judged in the unit tier. The cases in
`exi-gateway/src/boot.rs` build the market-data worker as boot does, serve Gate.io
spot from an in-process WebSocket peer that accepts the book-ticker
subscription and withholds the trade subscription's acknowledgement, and read
a hub subscriber. They judge that the trade feed's data establishes it, with
no connected status before the data; that the deadline gives only that feed a
problem status and a `NETWORK_INTERRUPTION` gap, on the open connection,
without refusing it; that its data continues in the same epoch; and that a
late acceptance restores a feed that never streamed and changes nothing on one
that did. The shared driver's deadline timing is judged in
`exi-venues/tests/session_timers.rs`.

The expected feeds come from the capture's recorded demand. Legacy captures
use the suite's independent envelope readers for Binance, Bybit and MEXC;
production decoder discovery does not set expectations. A legacy envelope
without an independently addressable subject supplies no demand and is not
judged by binary replay.

The replay requests Trade and BBO where the capture supports them. Coinbase
global requests Trade only; MEXC spot protobuf financial values have no
independent reader in this tier. Quantities, conversions and other families
belong to the decode tier. Controls change actual received contract records
for admission, delivery, epoch, price and composite publication where a real
subject exists.

Two controls exercise the same collector and judge on every applicable run.
One requests all but one expected feed, keeping at least one other feed. The
other requests every expected feed but stops reading after the first real
event. Each launches a fresh unmodified binary against the retained bytes,
keeps the full expected set fixed, and must produce an additional admission
or reconnect finding. An empty control collection fails. A single expected
feed cannot establish partial demand, and a capture with no real delivered
subject cannot establish partial reading; those controls are not judged.
These controls establish feed obligations and reading through reconnect,
not receipt of every item the venue might publish.

For a capture containing the documented Binance skip, binary replay also checks that
the consumer receives no `DecoderRejection` gap on its affected feed. A control
changes a real received transport record to carry that gap. Network gaps from
the forced reconnect retain their own cause. The binary tier judges this
consumer behavior; decode owns the per-frame publication rule.

The replay serves only retained catalog bodies. EXI forms one catalog from the
declared catalog route and the venue's additional routes, and needs it to
convert contract counts. When a versioned capture's frames state contract
counts and the capture lacks one of those routes, the harness reports the
capture as not judged and names the missing routes, before launching EXI. It
never invents a catalog body. A capture whose frames already state base-asset
quantities can be judged without the additional contract-count catalog routes.
A synthetic set is no capture and the replay never reads one: its catalogs are
hand-authored like its answers, and only the unit cases over those answers
read them.

`EXI_REPLAY_CORPUS` selects one capture or a directory containing captures and
defaults to `EXI_TEST_CORPUS`. A selection without the versioned Bybit futures
capture reports the SDK cases as not judged.
The harness uses only loopback endpoints, removes `DATABASE_URL` from EXI's
environment, and gives it a temporary state directory. On exits the harness
controls it kills its child and removes the servers and directory. A signal
that kills the harness itself leaves its child and directory.

The binary tier also replays each versioned Bybit capture through one controlled
session and compares every public evidence cell's counter increase with the
decode tier's event count. It then changes one retained trade's price to invalid
text and requires exactly one additional `trade` refusal, with no decoded
increase or change to another cell. The source shape and price field follow
[Bybit's public trade stream](https://bybit-exchange.github.io/docs/v5/websocket/public/trade).
The capture stays unchanged. This judges the measurement plumbing; the existing
decode rules judge the venue values.

The binary tier's handover reseed case runs two unmodified processes over one
retained Kraken futures book capture: a predecessor, and a successor whose
rollout plan names it, each with its own controlled loopback venue. A consumer
streams the book's delta feed from the successor. Both venues send the
capture's snapshot and the updates after it, and the predecessor's reach the
consumer through the relay. The predecessor then stops, and the successor must
subscribe the book again. Its venue answers with the snapshot and updates
renumbered above everything the connection carried, which Kraken's numbering of
a resubscription allows ([Kraken's book feed](../venues/kraken.md#futures-book-feed)).
After the handover status the consumer must receive the successor's snapshot,
then its updates continuing it. The case runs the succession twice: once with
the successor's own copies delivered, and once with the successor's own
connection quiet so the handover cannot join the two streams and must report a
gap. Both must reseed the consumer from the successor's fresh snapshot. The
case judges the
[handover's fresh snapshot](../contract/streaming.md#a-successor-continues-its-predecessors-feeds).

## Python SDK integration

`make corpora-run` runs the SDK cases after the Rust replay. `make sdk`
generates the SDK they import; no SDK or service source is changed. The suite
invokes standard-library `unittest` with `uv run --locked --managed-python --extra exi`.
The SDK tier runs from `crates/` and resolves the checkout at runtime, so the
prebuilt binary needs no build directory.

The Rust capture reader supplies the retained Bybit futures catalog, demand,
and frames. The cases call the generated Python client that consumers use. They
check catalog identity and exact tick/lot values, per-feed admission, snapshot
and delta order, native and EXI sequences, reconnect epochs, resubscription,
and the operator's initial transport-fact snapshot followed by stream changes.
A reordered pair of retained deltas exercises the raw relay's venue-order rule.
These depth cases establish Bybit behavior; the eight-venue Rust replay keeps
its existing Trade/BBO coverage and limits.

The SDK cases wait up to 180 seconds for one stream item. That bound is a
hang detector rather than a timing requirement, and it leaves room for a host
that runs the tier several times slower than its peers.

One case runs in the SDK tier's `Surface` class, so its setup opens a client on
the loopback EXI, but it sends no request and never reaches a venue. It builds a
Binance spot OCO request and a USD-M conditional request, encodes and decodes
each through the SDK, and requires the unset trigger to survive and a leg that
sets both triggers to be refused. The OCO's take-profit leg is a post-only limit
with no trigger and its stop-loss leg carries one; the USD-M leg takes its
trigger from the envelope. The case judges the
SDK's handling of a union that `crates/exi-contract/optional-oneofs.json`
declares optional; the contract crate's test checks that file against the Rust
validation. The requests are built as valid contract messages, with each leg
carrying the envelope's scope, instrument and mutation context.

EXI has no service-wide status or readiness RPC. Identity and scoped transport
facts are checked through gRPC. A second unmodified process uses the existing
rollout plan, and the suite checks the readiness report consumed by deployment:
blocked before its own feed arrives, ready after overlap, and blocked after its
own venue socket drops. This does not judge predecessor retirement or the full
rollout handshake.

`loopback.rs` is the shared venue server. It serves retained REST responses
and WebSocket bytes, with the existing protocol acknowledgements. Its control
endpoint sends retained frame indices in the requested order, optionally after
a delay, sends retained Kraken futures frames with `seq` raised by an offset,
or closes the socket. A case can also learn of each later subscription request
once its automatic acknowledgement is sent. REST response dispatch is the seam for later
documented private responses; no private behavior is implemented here.

## Reading the output

Each capture prints one line with its frames, events and findings, then its
findings by rule, then what it could not judge and why, such as a frame that is
not JSON or a contract count with no catalog factor to convert it. For each
rule, the report prints at most ten findings and then a count of the rest, except
the request-symbol rule, whose findings print in full. After
the captures come the claims each rule judged, the self-check, and a coverage
table of the public families each venue and market declares, with the ones no
capture shows. The table counts observed decoded families; it does not certify
every field. Each capture lists its field gaps. A declared family with no
evidence is printed as such, never as a pass.

## Evidence

Captures live under `corpora/<venue>/<market>/`; `corpora/README.md` owns their
layout and change discipline.
Paired WebSocket and REST candles cover the agreement tier's supported venues.
The manifests and suite report identify each capture's inputs and missing
observations. Completing acquisition establishes no claim about every family
or event the venue might publish.

## What it does not judge

- A misassignment inside one frame that keeps both values within the magnitude
  band and breaks no book rule.
- Behavior only a live venue session shows: subscription limits, signing, and
  keepalive against a real venue's own timing.
- Live private authentication and account effects. Unit cases can judge private
  decoding against explicitly labelled documentation examples; Bybit execution
  types use retained REST and stream examples with documented-type controls.
  Binance Spot trigger orders use an OCO stop-loss leg's placement report and
  open-order row from a production EXI's log, with a stream event in Binance's
  documented shape.
  Binance Spot order-list cancel answers and an `executionReport` with a null
  `C` use Binance's documented shapes, carrying the logged orders' values where
  the records have them. The whole-account cancel-all answer's order-list
  element and its unreported FILLED and PENDING_NEW report states use the
  documented shape hand-authored in
  `corpora/binance/deterministic/cancel-all-order-list.json`.
  Market, conditional and TP/SL order rows, and rows with no client order ID,
  use documented Bybit, Gate, KuCoin and MEXC order answers with
  documented-rule substitutions. OKX and Kraken orders and
  fills whose client order ID starts with no registered prefix, or that carry
  none, the units their order sizes are stated in, and OKX's acknowledgement of
  a conditional placement use answers, frames and catalogs hand-authored in
  each venue's shape, in
  `corpora/okx/deterministic/` and `corpora/kraken/deterministic/`. Bybit
  unified-wallet rows use Bybit's documented wallet answer and frame with
  substituted values.
- A family or message type no capture contains, which the coverage table lists.
- A subscription-acknowledgement deadline firing in the running binary. Gate.io's
  is judged in-process, as [Replay through the binary](#replay-through-the-binary)
  states, without the process boundary, the gRPC stream or the real clock.
- EXI output that arrives after its replay run or its subscription trial's
  last stage has ended and that EXI did not publish while handling a frame
  loopback wrote, such as a timer's later effect or the result of a REST read
  a frame started; [Replay through the binary](#replay-through-the-binary)
  states when each ends.
- REST history that needs an API key, or a history operation that a venue
  serves from an origin it chooses by host name, such as Binance COIN-M
  statistics.
