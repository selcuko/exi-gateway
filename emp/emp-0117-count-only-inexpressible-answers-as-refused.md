# EMP-0117: Count only inexpressible answers as refused, with failed and cancelled counted separately

- **Status:** Accepted and landed
- **Issue:** #120
- **Implementation:** PR #121 (`618cfad`, merged at `cd428d5`),
  [governance](../docs/governance.md),
  [test suite](../docs/operations/test-suite.md)

## Problem and evidence

`exi_venue_inputs_total{outcome="refused"}` mixed three unrelated outcomes
(#14): a venue row or typed answer EXI could not express; every earlier 2xx
answer of a call that later ended in an error (classified by a `Result::is_ok`
predicate); and a read cancelled after its answer arrived (counted on drop).
The last two emitted no warning line. On a trading deployment, the counter
reported refusals for Bybit and MEXC futures account reads with no warning line
and no refused row in the account pictures (#14). Because the freeze evidence
report requires zero refusals per proven cell, reads that merely failed tripped
the gate (#37). Non-2xx answers and classified venue errors already counted
`decoded`, leaving the `Result::is_ok` predicate and drop path as the stale
`refused` sources.

## Decision

Narrow `outcome="refused"` strictly to answers EXI could not express: row
refusals, rejected typed decoders, undecodable historical pages, and typed
administration failures. Correctly typed venue errors continue to count
`decoded`. Split the remaining non-refusal failures into two separate outcomes:

- `failed` for a read that ended in an error after its answer arrived;
- `cancelled` for a read abandoned before classification.

Both emit a warning line naming venue, market, item and answer count so no
outcome is silent, and `/metrics` exposes all four outcomes (`decoded`,
`refused`, `failed`, `cancelled`) for every evidence cell.

## Coverage, cost, and alternatives

- **Venue coverage:** No cell changes its venue, market, surface or item
  labels; the outcome vocabulary widens from two values to four. The evidence
  report selects `outcome="refused"` explicitly; `failed` and `cancelled` are
  reported without failing a proven cell.
- **Contract and version effect:** None; `/metrics` is measurement-only and no
  wire field changes.
- **Cost:** Each decode scope caches one counter handle per event family
  (16 `OnceLock` slots per scope, 32 B of `AtomicU64` per cell) and increments
  with a single relaxed atomic per family per frame, removing the process-wide
  count lock and per-frame item-label allocation on the public decode hot path.
- **Alternatives rejected:** Folding failed and cancelled reads into one
  `failed` label loses the distinction between an errored read and an abandoned
  read; keeping `refused` for every venue error continues failing cells on
  correctly refused venue requests.
- **Evidence:** Unit tests in `crates/exi-venues/src/venue_inputs.rs` covering
  all four outcomes and shared cell counters; `crates/exi-gateway/tests/core_runtime.rs`
  asserting all four outcomes and typed HTTP-400 counting `decoded`; and
  `crates/exi-suite/src/binary_evidence.rs` asserting forbidden outcomes stay
  zero.
