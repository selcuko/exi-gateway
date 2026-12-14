# EMP-0118: A refused row names its instrument

- **Status:** Accepted and landed
- **Issue:** #123
- **Implementation:** PR #135 (`a6c6ea5`, `c6be878`, merged at `ff7acc5`),
  [execution guide](../docs/guides/execution.md),
  [streams](../docs/implementation/streams.md)

## Problem and evidence

Account-picture reads carry the rows a correction refused (#11). Previously
`RowRefusal` carried only `row` and `problem`
(`crates/exi-contract/proto/exi/v1/common.proto`), so the account picture's
scope computation marked every instrument's read of that wallet incomplete
whenever any refused row existed, and a refused position row travelled in the
wallet snapshot so balance reads turned incomplete too. Because whole-wallet
reads dominate (Binance, Bybit, Kraken, Coinbase and Gate read open orders
unfiltered), one refused row on one instrument blocked consumers of unrelated
instruments on the same wallet until the row disappeared and a later correction
cleared it (#11).

## Decision

Add an optional `InstrumentIdentity instrument` field to `RowRefusal`. Every
venue decoder tags the instrument on a refused row whenever the venue row
states it and the decoder can read it before refusing; rows whose instrument
cannot be read before refusing (such as catalog misses or JSON-shape refusals)
omit the field and stay unscoped rather than guessing.

In the account picture, a refused row naming an instrument makes only that
instrument's reads and whole-wallet reads incomplete; every other instrument's
read of the same wallet stays complete. A refused position row no longer makes
balance reads incomplete.

## Coverage, cost, and alternatives

- **Venue coverage:** Per-decoder tagging across all authenticated adapters
  (Binance, Bybit, OKX, Kraken, KuCoin, MEXC, Gate and Coinbase); the Coinbase
  global-derivatives literal-text refusal path stays unscoped.
- **Contract and version effect:** Additive minor contract bump from `28.0.1`
  to `28.1.0` (`RowRefusal.instrument`), regenerated via `make codegen` across
  descriptors, Python SDK and schema docs. No existing field or meaning changed.
- **Cost:** One optional proto field, one scope-computation branch, and
  per-decoder tagging using the instrument the decoder already resolved at the
  refusal site — no extra parse and nothing on a hot path.
- **Alternatives rejected:** Naming a namespace instead of an instrument was
  rejected because the decoder cannot attribute a row to a namespace without a
  client order ID the row may omit; re-correcting the whole wallet on every
  refusal is bounded separately by EMP-0123.
- **Evidence:** Per-decoder unit tests in
  `crates/exi-venues/tests/refusal_instrument.rs`, contract tests in
  `crates/exi-contract/tests/core_contract.rs`, account-picture scope tests in
  `crates/exi-gateway/src/private_service/picture.rs`, and Postgres store tests
  in `crates/exi-gateway/tests/postgres.rs`.
