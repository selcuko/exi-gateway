# EMP-0103: Keep a private queue's instruments as restart evidence

- **Status:** Accepted and landed
- **Issue:** #103 (closes #45)
- **Implementation:** PR #89 (`480fac3`, `ebf9b9b`, merged at `1882000`), [governance](../docs/governance.md), [streams](../docs/implementation/streams.md), [health](../docs/operations/health.md), [configuration](../docs/operations/configuration.md)

## Problem and evidence

A private source's pending queue (`SourceState.pending` in
`crates/exi-gateway/src/private_service.rs`) lives only in process memory.
While evidence of fills and native execution entries past the pending cap was
written to `private-overflow.json`, a queued fill or native execution entry on
an instrument that the restarted snapshot did not select was never read again
after a restart. Evidence: #45 and the queue and overflow restart paths.

## Decision

When a fill or native execution entry enters `SourceState.pending`, EXI writes
its instrument and the oldest queued fact's venue time to
`private-overflow.json` with `queued: true` before waiting. An older queued
fact moves that start time earlier, and the flush removes the queued entry once
it writes the instrument's last queued fact (unless past-cap facts keep the
instrument in the file). A restarted source restores `queued: true` entries
without counting them toward `unqueued`, reads those instruments from the venue,
and clears them through the existing overflow path. Format version stays `1`
and earlier readers ignore the optional `queued` field. Queued order and
transfer updates are not persisted.

## Coverage, cost, and alternatives

- **Venue coverage:** Every private source across every venue; no venue cell or
  Postgres schema changes. Recovery reads use existing authenticated fills and
  native-entry reads.
- **Contract and version effect:** None on the wire contract; the evidence file
  adds an optional `queued` field with no version bump or migration.
- **Cost:** No new dependency; file writes while facts enter or leave the queue,
  and at most the existing pending cap (4,096 facts) re-read per instrument
  after a restart.
- **Alternatives rejected:** Persisting and replaying the whole queue in full
  requires queue serialization/replay and still would not cover order updates
  read nowhere else; left as a separate decision.
- **Evidence:** Unit tests in `crates/exi-gateway/src/private_service.rs` and
  Postgres tests in `crates/exi-gateway/tests/postgres.rs` cover queue
  evidence persistence, merging with past-cap evidence, restart recovery on a
  flat instrument, and clearing on flush; `Verify` passed on `linux-x64` and
  `macos-arm64`.
