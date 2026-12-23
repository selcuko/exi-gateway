# Identity and status

EXI reports no service-wide or venue-wide state. A failure shows up on the call
or stream it affects, with its scope, and in EXI's logs. One venue that is down
does not change what EXI answers for another venue.

| Surface | Question |
| --- | --- |
| `DiscoveryService.GetIdentity` | Which build is running, and which contract version does it speak? |
| `exi-healthcheck` | Does the named gRPC listener return a valid identity? |
| `/metrics` on the measurement listener | How much does each venue, consumer stream, client and Tokio worker carry, how much CPU time has the process used, and how long do venue REST answers take? |

## Identify the process

`GetIdentity` returns a `BuildIdentity`: the contract version, the exact 40-character
source commit, the target triple, and a producer timestamp set when the
runtime creates its identity. A consumer compares the contract version itself;
the answer carries no health, venue or capability state.

## Learn what EXI serves

EXI publishes no capability list. A consumer's configuration names the venues,
accounts, markets and operations it uses. A call for something this EXI does
not serve is refused with a typed failure on that call.

## Where a failure appears

| Scope | Where to read it |
| --- | --- |
| Public feed | The admission, gap and connection items on `StreamMarketData` for that feed |
| Book | The state, problem and `resync_count` of each `StreamBook` snapshot |
| Command or read | The call's own `OperationFailure`; a fact that could not be recorded rides the reply as `record_problem` |
| Account picture | The freshness each account reply carries |
| Authenticated transport | The `authenticated_transport_incident` on a failed call, naming the origin and the next probe time |
| Venue time and REST budget | `CatalogService.GetExchangeTime` and `CatalogService.GetRateLimitState` |
| Any of the above, for the operator | An operator's display fed by `AdministrationService.StreamTransportFacts` |

EXI also logs each worker failure and restart with the worker's name, each
venue lane restart, transport containment opening and recovering, and catalog
refresh failures.

## Transport facts for the operator

`AdministrationService.StreamTransportFacts` pushes EXI's transport facts for
an operator's display: public WebSocket sessions, private sources, contained
authenticated origins, venue deferrals, consumer streams, and the key each venue
serves (a `CredentialGeneration`, without key material). A subscription
receives every fact open now, then `current_facts_sent` with EXI's producer
identity, then each change. When a venue's key is replaced or retired, EXI
sends the old generation with `retired_at`, then `private_sources_stopped` for
the account whose private sources stopped with it. Each fact names its own
scope and time; the stream carries no readiness and no totals.

A subscriber that falls behind has its stream ended with `RESOURCE_EXHAUSTED`
and subscribes again. No consumer reads this stream to decide anything.

## Measurements for the operator

EXI serves `/metrics` at its [measurement listener](configuration.md#process-settings) for Prometheus. It holds measurements
only: per venue, the market events EXI published and the REST requests and
weight it admitted; per venue and market, the public venue frames its
acquisition lane has finished with and those its decoder refused; each REST
budget window and decaying pool as EXI counts it; the last `GetExchangeTime`
answer per venue and market; per
consumer stream, the items and bytes sent and, for market data, the queue's
current depth and high-water mark; per client, gRPC calls and streams ended
because the client fell behind; each Tokio worker's busy time; the process's
user and system CPU time, `process_cpu_seconds_total`; and per venue, market
and REST item, the response time of each REST answer EXI counts as a venue
input.

No series sums venues, streams or clients or states health, and no consumer
reads them ([governance](../governance.md#the-rest)). An operator's display
reads EXI's measurements; an operator's dashboard shows the process's CPU time
and the venue REST response time, which the display does not read. The
replay tier reads the applied frames, `exi_venue_frames_applied_total`, and a
market-data stream's current queue depth, `exi_consumer_stream_queue_records`,
from `/metrics` directly to end a run
([test suite](test-suite.md#replay-through-the-binary)). A consumer stream's
series leave `/metrics` when it closes.

A completed frame can be a rejected frame or a control message.
`exi_venue_frames_applied_total` stays the count of every frame the lane has
finished with, so the replay tier keeps its completion signal. A decoder
refusal also increments `exi_venue_frames_refused_total` for its `venue`,
`market` and bounded `reason`. The reason labels are `contract`,
`empty_payload`, `zero_connection_epoch`, `invalid_receive_timestamp`,
`malformed_frame`, `catalog_subscription_missing`, `missing_field`,
`type_mismatch`, `invalid_decimal`, `unsupported_channel`,
`invalid_source_sequence`, `integrity_check_failed` and `book_integrity`. They
name the class of refusal, never the error's free-form text, and a series
appears when its scope first refuses that reason. An accepted frame increments
only the applied count. `exi_venue_frames_refused_total` and
`exi_venue_inputs_total` both increment immediately, in memory, when
the lane finishes or refuses the frame; Prometheus reads them only when it
scrapes `/metrics`, so a refusal is visible on the next scrape after the
increment, not at the moment of refusal.

To see refusals by event family, read `exi_venue_inputs_total` with
`surface="public"` and `outcome="refused"`, grouped by venue and market. An
unidentifiable family has `item="unknown"`; a raw-frame validation refusal
names no family and is counted under
`exi_venue_inputs_total{surface="public", item="unknown", outcome="refused"}`.
Decoded counts measure events by
family. One frame can produce several events, so dividing these counts by
completed frames does not give a success rate.

The venue-frame refusal warning line in EXI's log is bounded per venue and
market scope:
each scope emits at most one line per interval, and scopes throttle
independently. A line carries the reason of the refusal that triggered it and
a suppressed count of every refusal that scope suppressed since its previous
line, whatever reason each carried. Suppressed refusals still increment
`exi_venue_frames_refused_total` and `exi_venue_inputs_total` immediately,
so the log's bound does not bound the counts.

## Native process probe

Use `exi-healthcheck --address IP:PORT` with the running service's listener.
The helper calls `GetIdentity` with client ID `healthcheck`, requires a reply
within two seconds, validates it against the contract, and prints its identity.
A deployment's process probe uses this form.

```text
exi-healthcheck --address 127.0.0.1:50051
exi-healthcheck --print-build-identity
```

The loopback example uses the default listener; use the addressed service's
configured listener. `--print-build-identity` reports the helper's own contract,
target and source stamp without contacting a server. Native units select that
stamp through `EXI_SOURCE_SHA_FILE`.

## Reading common failures

| Observation | Start here |
| --- | --- |
| Probe is called without an address | Supply `--address IP:PORT`; the no-argument helper expects Linux container PID 1 |
| Identity call times out or fails | The gRPC worker is not completing requests, even if the listener exists |
| A call returns an unsupported failure | The consumer asked for something this EXI does not serve; it is not an outage |
| A failed call carries a transport incident | The authenticated origin is contained; EXI's own probe decides when it recovers, and consumer calls still attempt transport |
| EXI stops at boot because it cannot read its private overflow evidence | [Private overflow evidence](#private-overflow-evidence) |

## Private overflow evidence

`private-overflow.json` under `EXI_STATE_ROOT` names each instrument with a
fill or native execution entry that a private source did not record, whether
the fact was past its queue or still in it when the source stopped
([private path](../implementation/streams.md#private-path)). An entry holds the
account, wallet and instrument, the oldest fact it covers and that fact's venue
time, whether every fact it names is a native execution entry, and `earliest`,
the venue time the instrument's read starts from. An entry that covers a queued
fact also carries `queued: true`. EXI removes an entry once a correction has
read the instrument from there and the store answered every fact of that read,
or once the flush writes the instrument's last queued fact when no past-cap fact
keeps it; a read that returned only native execution entries carries an entry
whose every fact is one, and no other. EXI rewrites the file whole on each
change, so stop EXI before you change the file.

**EXI refuses to start on the file.** The error names the file and why: it
does not parse whole, or it is a format version this EXI does not read, which a
later EXI wrote. Move the file aside in the same directory, keeping its bytes,
for example to `private-overflow.refused.json`. Then either repair it or start
without it:

- To repair it, write the entries the kept bytes still show as
  `{"version":1,"entries":[…]}`, each entry with its `selection`, `oldest`,
  `oldest_time` and `earliest`, with `queued` when the kept bytes say it,
  and with `native_entries_only` when every fact it names is a native execution
  entry, to `private-overflow.json`, and start EXI. For a later version,
  starting the EXI that wrote it also reads it.
- To start without it, start EXI with no `private-overflow.json`. No source
  then reads those instruments for the facts the file named, and no problem
  reports them: a fact the venue still serves stays unrecorded until a read
  covers it. For each instrument the kept bytes name, a venue-fresh
  `GetFillsWindow` from the entry's `earliest` to now records what the venue
  still serves.

**An entry that cannot clear.** An entry stays while its read cannot complete:
the venue answers a row EXI cannot express, a fill's evidence meets only
native-entry history, or the account's key is gone, which
EXI logs at start as an entry no source takes up. Its source's problem and gap
stay. To dismiss it,
first record what the venue still serves with a venue-fresh `GetFillsWindow` of
the instrument from the entry's `earliest` to now, while the account is served.
Then stop EXI, copy the file aside, remove the entry from `entries`, and start
EXI. The source no longer reads the instrument for those facts and its problem
clears; a fact that read did not record stays unrecorded, and nothing in EXI
reports it.
