# EMP-0128: Materialize a book snapshot from borrowed levels

- **Status:** Accepted and landed
- **Issue:** #178 (refs #143)
- **Implementation:** PR #179,
  [book source](../crates/exi-gateway/src/book_source.rs)

## Problem and evidence

Issue #143 records the remaining book-owner throughput ceiling after
EMP-0124 (#141) and EMP-0127 (#152). EMP-0127 measured 1,228.5 unpaced
updates/s and 2,499 µs paced p50 in its session; it leaves upstream decode
and publish-time materialization as the next step. Across sessions only
interleaved same-session comparisons are evidence because host load drifted
about 15% between earlier sessions.

On the retained 861-update, 7,431-level Binance USD-M BTCUSDT depth capture,
each applied delta still built a full intermediate `BookSnapshot`, cloned
every level into it, then cloned every `WireDecimal` again into wire levels.
`SourceBook::snapshot` (`crates/exi-gateway/src/book_source.rs`) called
`self.levels.snapshot()` and then `wire_levels(levels.bids()/asks())`; the
native Kraken arm repeated the same materialization in
`crates/exi-gateway/src/book.rs`. A 1 ms sample of the post-0127 binary put
`SourceBook::snapshot` inclusive in about 61% of non-blocked samples and
`OrderBook::top_levels`/`WireDecimal::clone` in about 30%; this was
indicative, not acceptance.

## Decision

`OrderBook::top_bid_levels` and `top_ask_levels` already return borrowed,
best-first iterators (`crates/exi-contract/src/orderbook.rs`). `wire_levels`
now takes an iterator of borrowed `(&WireDecimal, &WireDecimal)` pairs, and
`SourceBook::snapshot` and the native `Book::Current` arm consume those
iterators directly. Bids stay descending, asks ascending, and `as_wire()`
keeps each exact decimal's original unscaled bytes and scale. No contract,
validation, timer, live-book content or lifecycle change.

## Coverage, cost, and alternatives

- **Venue coverage:** None. All venue book joins and the native Kraken arm
  share the helper and keep their current wire bytes.
- **Contract and version effect:** None; no Proto, descriptor or contract
  change and no consumer action.
- **Compile and runtime cost:** Lower runtime cost: one intermediate snapshot
  and its boxed level array per applied delta and about 9.8M `WireDecimal`
  clones per bench pass leave the hot path. Compile cost is neutral.
- **Alternatives rejected:** Keeping the intermediate snapshot leaves the
  measured copy in the per-delta path. Materializing only when a view is due
  (and possibly only to its deepest subscribed depth) is the larger redesign
  deferred by EMP-0127; it touches `BookOwner.latest`, the timer, new-subscriber
  bootstrap, stale/rate/same-view logic and native decoders. Removing the
  duplicate payload validation first touches the trust boundary.
- **Risk and reversal:** One gateway module and the shared helper; a wrong
  order would be consumer-visible but is pinned by the new unit test and
  existing depth tests. A revert needs no data migration or contract change.

## Evidence

A new unit test builds asymmetric bid/ask levels at different exact scales
and asserts best-first order, exact `unscaled`/`scale`, and byte-identical
snapshot output versus the previous implementation. Existing book-delivery,
seeded-delta and Kraken depth/corpora suites stay green.

`exi-site/tools/bench`, same retained 861-update capture, five interleaved
passes per mode of before (`69adf6e`) and this change in one session (Apple
M2 8-core, load average 45.1 at start and 43.0 at end):

- Unpaced median **1,038.2 -> 2,026.1 updates/s** (+95.2%); ranges
  672.9-1,186.5 and 1,249.9-2,208.4 do not overlap.
- 10x paced p50 median **2,922 -> 2,367 µs**, ranges do not overlap; p99
  median 8,441 -> 8,625 µs, ranges overlap (within noise).
- Every pass compared 1,000 levels with **0 deep-level differences** and
  delivered all 861 updates.
- `cargo fmt --all -- --check`, workspace Clippy with `-D warnings`, and
  `cargo test --workspace --locked` pass.
