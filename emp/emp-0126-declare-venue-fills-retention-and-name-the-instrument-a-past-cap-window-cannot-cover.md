# EMP-0126: Declare venue fills retention and name the instrument a past-cap window cannot cover

- **Status:** Accepted and landed
- **Issue:** #150 (fixes #47)
- **Implementation:** PR #156 (`c510da0`, merged at `8fb04aa`),
  [streams](../docs/implementation/streams.md)

## Problem and evidence

Issue #47 records the loss: a fill that enters EXI live, is dropped past the
fact queue's cap, and predates what its venue still serves was recovered by
a correction whose window started before the venue's retention — and nothing
reported it. Completeness was judged only by page exhaustion
(`AuthenticatedHistoryExhaustion::Exhausted`), so a pre-retention page
answered "complete" over a range the venue never served; no `GetFills` codec
checked retention; and the round's merged problem could name instruments only
in free text.

A primary-doc audit of every venue's fills endpoint (quotes and URLs on file
in the issue) states the boundaries: Binance USDⓈ-M three months, Bybit's
shared execution endpoint two years, OKX three months, KuCoin spot seven days
and futures three months, MEXC spot the last month; Binance spot, Kraken,
Gate, MEXC futures and Coinbase Advanced Trade state no cap, and Coinbase
Global's fills read queries the indefinitely persisted historical archive
first.

## Decision

Each market's declaration states the fills-history retention its venue
documents, in the venue's own unit; the calendar-month arithmetic Binance's
ledgers already used is one shared helper both sides call. A recovery window
that starts before the boundary reads from it through a retention-refusal
outcome of its own: coverage advances over what the venue serves, the
pre-boundary evidence a queue dropped retires with the typed refusal instead
of waiting for a window that can never cover it, and the fills backoff does
not requeue the instrument, because the boundary does not move on retry. The
refusal is typed: `Problem` gains `instrument`, validated the way a refused
row's naming field is, and `fills_history_refusal`, validated Capability and
Terminal the way a historical refusal is. A named `GetFillsWindow` passes its
request through unchanged and carries the refusal on its completion's read
problem, beside its record freshness.

## Coverage, cost, and alternatives

- **Venue coverage:** the guard fires only where the venue documents a cap —
  Binance USDⓈ-M, Bybit, OKX, KuCoin, MEXC spot. Every venue that states no
  boundary behaves exactly as before.
- **Contract and version effect:** additive fields on the open `28.1.0`
  train, descriptor and SDK inputs regenerated; consumers need no action. The
  Rust side boxes the new fields, and the workspace's large-error threshold
  moves to 144 for the contract-sized `Problem`.
- **Cost:** one comparison per correction start; declaration data in eight
  venue files; one new outcome path beside the per-instrument failure path.
- **Alternatives rejected:** adapter-side guards in eight venues (the guard
  protects the shared window derivation, which lives once); routing the
  refusal through the failure path (it stops coverage, holds evidence, and
  retries a boundary that will not move); text-only naming (exact naming is
  typed elsewhere, and one stream problem cannot carry per-instrument names
  in text dependably); widening the historical refusal to fills (its
  documented meaning is a public historical read's refusal).
- **Evidence:** a Postgres-tier recovery drives a fill one hundred days back
  past the cap on Binance USDⓈ-M — the round reads from the three-month
  boundary (coverage records at the boundary, not at the dropped fill), the
  pre-boundary fill is not read from the venue's history, and the source's
  record problem clears and it settles. A round-level unit test proves the
  pre-boundary evidence retires with the typed refusal naming the instrument;
  contract tests cover the new fields' validation; the shared calendar
  helper is unit-tested including month-end clamping. Suites green on Rust
  1.88: `exi-venues` lib (27), gateway library tests (59), the Postgres tier
  (51/51).
