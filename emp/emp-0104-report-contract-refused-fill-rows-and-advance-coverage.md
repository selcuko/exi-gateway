# EMP-0104: Report contract-refused fill rows and advance coverage

- **Status:** Accepted and landed
- **Issue:** #62
- **Implementation:** PR #114 (`a7882a8`), [streams](../docs/implementation/streams.md)

## Problem and evidence

When an authenticated fills read returns a row EXI cannot express in the
contract, re-reading the same row produces the same terminal refusal. Previously,
every entry in `refused_rows` held back the instrument's fills coverage on every
correction round (`crates/exi-gateway/src/private_service/round.rs`) and held
named fill window coverage (`crates/exi-gateway/src/execution.rs`), causing
indefinite stalls on Kraken Spot trades omitted by `QueryOrders` and Kraken
Futures executions with `orderData: null`. Evidence: #62.

## Decision

Keep both Kraken omissions as `RetryDisposition::Terminal` contract refusals
because EXI must not fabricate `commission` (`FillRecord.commission`) or missing
order ownership. Classify row refusals by `Problem.retry_disposition` via
`refusal_holds_coverage` (`crates/exi-gateway/src/private_service.rs`):

- A dependency refusal (`RetryDisposition::Retryable`, such as an unread catalog)
  continues to hold correction coverage and named fill coverage because a later
  read may express it.
- A terminal contract refusal does not hold ordinary correction coverage or
  named fill coverage; `fills_round_problem` reports the instrument, refused row
  count, and refusal detail on the round's `fills_problem`, while coverage
  advances past those rows.
- Past-cap overflow evidence still waits until a read answers every fact of the
  instrument without refused rows, so contract refusals inside a recovery window
  do not clear unqueued evidence prematurely.

## Coverage, cost, and alternatives

- **Venue coverage:** Applies uniformly across all authenticated fill decoders
  using `RetryDisposition`; no venue-specific workaround in gateway coverage.
- **Contract and version effect:** None on protobuf schemas or wire versions;
  reuses existing `Problem.retry_disposition` and `RowRefusal`.
- **Cost:** Zero new allocations or dependencies on the read hot path; stops
  repeated fills-window retries on permanent contract refusals.
- **Alternatives rejected:** Silently skipping foreign refused rows or
  fabricating default `fee` / ownership values violates contract non-fabrication
  rules; holding coverage for all refused rows causes permanent retry stalls.
- **Evidence:** Unit tests in
  `crates/exi-gateway/src/private_service/round.rs`, Postgres test
  `an_inexpressible_row_holds_a_fill_past_the_cap` in
  `crates/exi-gateway/tests/postgres.rs`, and Kraken synthetic-suite tests in
  `crates/exi-suite/tests/synthetic_sets.rs`; `Verify` passed on `linux-x64` and
  `macos-arm64`.
