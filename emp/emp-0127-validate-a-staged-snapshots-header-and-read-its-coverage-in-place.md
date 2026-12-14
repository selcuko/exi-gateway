# EMP-0127: Validate a staged snapshot's header and read its coverage in place

- **Status:** Accepted and landed
- **Issue:** #151 (refs #143; the publish-time materialization redesign stays
  open there)
- **Implementation:** PR #152 (`57f6957`, merged at `7fd97b0`),
  [validation](../docs/contract/validation.md)

## Problem and evidence

Every applied delta built a full `v1::BookSnapshot` and then paid passes the
book's own invariants already covered: the staging gate validated every level
of the snapshot (`prepare_snapshot` in `crates/exi-gateway/src/book.rs`)
although the levels are exact decimals the intake validated on entry
(`exact_levels` in `crates/exi-gateway/src/book_source.rs`), the join's own
construction validated the whole snapshot a second time, and the coverage pass
cloned the entire book (`levels.snapshot()`) to name a side's boundary level
on every applied delta — including books whose sides are complete and name no
boundary at all. On the benched path (Binance USDⓈ-M depth through the joined
`SourceBook`, ~7,400 resting levels) each of 861 updates paid these passes
while the 1 ms publish timer coalesced them into pushes.

## Decision

`exi-contract` gains `BookSnapshot::validate_contract_header`, the half of the
snapshot's validation that covers every field except the level arrays;
`validate_contract` keeps the header plus the unchanged per-level pass, so an
untrusted snapshot still validates in full. The staging gate checks the
header only, the join's snapshot construction drops its own validation, and
`coverage_for_snapshot` reads a side's boundary level in place through
`OrderBook::nth_level`. Intake, supplement reads and served responses still
validate in full. Materializing the bounded snapshot only when a view is ready
to publish stays a separate redesign: native books live in the decoder and
cannot be held lazily without a copy.

## Coverage, cost, and alternatives

- **Venue coverage:** None; applies uniformly to every venue's book join, and
  the native Kraken arm gains the same header-only staging.
- **Contract and version effect:** Additive Rust API on the open `28.1.0`
  train with a changelog entry; no proto or descriptor change, and published
  books stay byte-identical.
- **Cost:** Lower: two full-level validation passes and one full-book
  materialization leave the per-delta path; no allocation added anywhere.
- **Alternatives rejected:** Keeping the full staging validation re-walks
  levels the intake already validated on every delta; validating nothing at
  staging leaves producer-assembled header fields ungated.
- **Evidence:** Five interleaved passes per mode on `exi-site/tools/bench`
  against the unbroken Binance USD-M `BTCUSDT` capture (867 frames, 861
  updates, ~7,400 levels, Apple M2 8-core, load 3.0–4.1), `exi-before` at
  `809dfd2` against `exi-after` at `57f6957`:
  - Unpaced throughput 1,167.7 → **1,228.5 updates/s** (+5.2%; ranges
    1,147–1,176 and 1,227–1,242 do not overlap).
  - 10× paced p50 2,564 → **2,499 µs** (−65 µs; ranges 2,540–2,592 and
    2,478–2,533 do not overlap); p99 unchanged within overlapping noise.
  - Exact-decimal reference cross-check: 1,000 levels compared, **0
    deep-level differences** on every pass; CCXT Python 4.5.95 measured
    4,769 updates/s unpaced and 1,210 µs paced p50.
  - Suites green on Rust 1.88: contract tests (385), gateway library tests
    (57), `kucoin_depth` (5), and the Postgres tier (50/50).
