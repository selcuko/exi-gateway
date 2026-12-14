# EMP-0124: Push a book view's snapshot without cloning the full raw book

- **Status:** Accepted and landed
- **Issue:** #141 (closes #50; upstream decode/validate follow-up tracked in #143)
- **Implementation:** PR #133 (`08dfd5d`), [governance](../docs/governance.md)

## Problem and evidence

`crates/exi-gateway/src/book_delivery.rs` cloned the book owner's entire raw
snapshot (`(*item).clone()`, up to ~14,500 levels in #50's 60-minute capture)
on every ordinary `StreamBook` push and only then truncated it to
`levels_per_side`. Every bounded-depth push paid O(raw depth) `malloc`/`free`
and `WireDecimal` cloning. The baseline recorded in #50 (upstream `cb4aee8`,
2,995 updates, Apple M2 8-core) measured 696 upd/s unpaced and 3.3 ms p50 /
6.7 ms p99 at 10× pace (24 → 50 MiB memory).

## Decision

Construct each bounded-depth push in `book_delivery.rs` directly from the
source `Arc<BookStreamItem>` — copying header fields plus only the first
`levels_per_side` bids and asks — reducing delivery copy cost from O(raw depth)
to O(view depth) while full-depth views keep the whole `Arc` snapshot. Keep
`same_view` comparing the truncated view, keep immediate stale-transition
pushes, and construct `BookSnapshot` exhaustively so future proto fields fail
compilation rather than dropping silently.

Keep Tokio's `Sleep` publish timer unchanged and state the 1 ms runtime tick
floor explicitly in [governance](../docs/governance.md): the requested
`minimum_publish_interval` is an upper bound on push rate, not a
sub-millisecond delivery guarantee.

## Coverage, cost, and alternatives

- **Venue coverage:** Applies uniformly to every venue's `StreamBook` views;
  no venue cell changes shape.
- **Contract and version effect:** None; internal delivery optimization and
  governance documentation only.
- **Cost:** Zero new dependencies and lower per-push heap allocations.
- **Alternatives rejected:** Replacing Tokio's 1 ms `Sleep` with spin-wait or
  high-resolution timers adds CPU cost for sub-millisecond pacing that
  governance does not promise; moving per-delta validation/decode off the book
  owner is tracked separately in #143.
- **Evidence:** Five interleaved passes per mode on `exi-site/tools/bench`
  against an unbroken Binance USD-M `BTCUSDT` `depth@100ms` capture (867
  frames, 861 updates, 7,431 final levels, Apple M2 8-core):
  - 10× paced p50 send→visible latency dropped from **2.51 ms** (`d43533f`,
    range 2.50–2.52 ms) to **2.24 ms** (`6053fcb`, range 2.19–2.29 ms; −266 µs
    / −10.6%, non-overlapping; −32% vs #50's 3.3 ms baseline); p99 stayed
    ~6.44 ms (vs 6.35 ms pre-#133, 6.7 ms baseline).
  - Unpaced throughput measured **1,373 upd/s** (vs 1,356 upd/s pre-#133 and
    696 upd/s in #50; the 1 ms timer coalesced 861 updates into 9 pushes,
    proving the remaining gap to CCXT Python's 4,775 upd/s sits upstream).
  - Exact-decimal reference book cross-check (`analyze.py`) passed on every
    pass with 1,000 levels compared and **0 deep-level differences** (vs
    88–145 for CCXT Python 4.5.95).
  - Unit tests in `crates/exi-gateway/src/book_delivery.rs` cover bounded
    truncation, full-depth passthrough, `same_view`, and immediate stale
    transitions.
