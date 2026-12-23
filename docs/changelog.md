# Changelog

This changelog records consumer-visible EXI releases: what changed in the
contract and the server, how a release is compatible with the one before it,
and what a consumer has to do. Commit history remains implementation history;
it is not a substitute for the compatibility and migration facts below.

Every release carries one version for all of its packages. See
[versioning](versioning.md).

## 29.1.1

Compatibility: patch release from `29.1.0`. The `exi.v1` wire contract and
generated SDK modules are unchanged.

- Public venue-frame refusals now increment
  `exi_venue_frames_refused_total{venue,market,reason}` under a bounded set of
  refusal reason labels, handle raw-frame validation failures as session-scoped
  decoder rejections without restarting the acquisition lane, and throttle
  venue-frame refusal warnings per venue and market scope.
- Public WebSocket sessions on Bybit (spot and futures), KuCoin futures, and
  MEXC spot reset accumulated reconnect backoff after 60 seconds of sustained
  healthy service with all subscriptions acknowledged and no later
  acknowledgement pending, matching Kraken spot.
- Unrecognized Kraken Futures `trade` feed `type` values remain refused with
  `DecoderRejection` discontinuity evidence and now emit a throttled warning
  carrying bounded, sanitized previews of `product_id` and `type`.

This release publishes:

- the `exi-gateway` Python SDK on PyPI (imported as `exi` and `exi.v1`);
- the `exi-contract` and `exi-syntax` crates on crates.io at version 29.1.1;
- the server binaries `exi` and `exi-healthcheck` for
  `x86_64-unknown-linux-gnu` and `aarch64-apple-darwin`.

Consumer action: compatible with `29.1.0` consumers; rolling succession applies
without a contract-major restart. Update Rust and Python pins to `29.1.1` when
adopting the release.

## 29.1.0

Compatibility: major release from `28.0.1`. The wire contract adds optional
fields and enum values; every existing field, value and meaning is unchanged.
`exi-contract`'s generated Rust API moves to tonic 0.13 and prost 0.13: its
generated traits and message types use those dependency versions, so Rust
consumers rebuild against `exi-contract` 29. This release supersedes the
unpublished 28.1.0 and 29.0.0 trains.

- An optional [strict handover](implementation/streams.md#strict-handover)
  control socket lets a deployment prove and commit a planned switch while
  the predecessor still serves. Consumers opting in check succession cursors
  and their delivery checkpoint before retirement. The stream wire format
  for succession and plans with only a predecessor endpoint stay compatible.

- `RowRefusal` gains `instrument`: the instrument the venue row states, where
  the decoder could read it before refusing. A refused open-order row makes
  only that instrument's reads of its wallet incomplete, and a refused position
  row no longer makes the wallet's balance reads incomplete. A refusal raised
  before the decoder could read the instrument states none and keeps the
  whole-wallet scope.
- `OrderExecutionConstraint` gains `ORDER_EXECUTION_CONSTRAINT_RPI` (Bybit
  retail price improvement, excluded from Open-API matching and kept distinct
  from post-only) and `ORDER_EXECUTION_CONSTRAINT_GTD` (Binance USD-M good till
  date). `OrderRecord` gains `expires_at`, present when and only when
  `execution_constraint` is `ORDER_EXECUTION_CONSTRAINT_GTD`.
- `MarginTerms` gains optional `standard_margin_formula` and
  `account_margin_model`, alongside `StandardMarginFormula`,
  `MarginDecimalFact`, `MarginTierLabelFact`,
  `MARGIN_INITIAL_BASIS_STANDARD_MARGIN_CURVE`, and
  `MARGIN_MAINTENANCE_BASIS_FRACTION_OF_INITIAL_MARGIN`. Coinbase Global
  Derivatives declares account-gated `GetMarginTerms`, serving published
  standard-margin parameters for `cross_sm` accounts and refusing `cross_pm`
  accounts with a typed problem naming the model.
- `exi-contract`'s `BookSnapshot` gains `validate_contract_header`, the half
  of its validation that covers every field except the level arrays. A
  producer that builds a snapshot from an exact-decimal book checks the
  header it assembles without walking the levels again; validating an
  untrusted snapshot still checks everything.
- `DepthLevel` gains `source_sequence`, present on a depth-delta row whose
  venue change row carries its own sequence. KuCoin Spot populates it, and
  the join drops a straddling row at or below the seed's sequence exactly as
  the venue's example does; published book levels and every other venue
  leave the field absent.
- `exi-contract` is built with tonic 0.13.1 and prost 0.13.5; its generated
  traits and message types use those versions. h2 0.4 replaces h2 0.3 and
  clears RUSTSEC-2026-0258.
- `Problem` gains `instrument`, the instrument a problem names exactly, and
  `fills_history_refusal`, a terminal refusal carrying the first instant the
  venue still serves. EXI declares each venue's documented fills-history
  retention; a recovery window that starts before it reads from the boundary,
  reports the refusal, and retires the pre-boundary evidence with it, and a
  completed `GetFillsWindow` carries its own read problem beside its record
  freshness.
- A venue market's declaration gains `placement_identity_semantics`, and the
  gateway reads it there. Coinbase futures keeps `NONUNIQUE_LABEL`; the
  older `exi-contract::placement_identity_semantics` helper is deprecated in
  favor of the declaration.
- EXI rechecks Coinbase spot after a failed catalog read or a listing with
  no trading products. If the listing omits a product on an active stream,
  a matching frame prompts a scoped read and a new session. The consumer
  receives a decoder gap and resumes depth from a fresh snapshot.
  A missing spot symbol during a halt of all products now returns a
  retryable dependency problem for candle history.

This release publishes:

- the `exi.v1` contract at version 29.1.0: the Protobuf sources, the
  descriptor `exi_v1_descriptor.bin` and its SHA-256 digests;
- the `exi-contract` and `exi-syntax` crates on crates.io;
- the `exi` Python SDK on PyPI, whose modules import as `exi` and `exi.v1`;
- the server binaries `exi` and `exi-healthcheck`.

Consumer action: consumers move to 29, because `GetIdentity` requires a
matching major. Rebuild Rust consumers against `exi-contract` 29 and its
tonic 0.13 and prost 0.13 types; the wire additions need no message-shape
migration. A consumer that reads `RowRefusal` can attribute a refused row to
the instrument the venue stated instead of treating the whole wallet as
incomplete, and a consumer that reads `OrderRecord` can recognize `RPI` and
`GTD` (with `expires_at`) orders. A consumer that reads depth deltas can also
see each KuCoin spot row's own sequence in `DepthLevel.source_sequence`.

## 28.0.1

Compatibility: patch release from `28.0.0`. The `exi.v1` wire contract and
generated SDK modules are unchanged.

This release publishes:

- the `exi-gateway` Python SDK on PyPI (imported as `exi` and `exi.v1`);
- the `exi-contract` and `exi-syntax` crates on crates.io at version 28.0.1;
- the server binaries `exi` and `exi-healthcheck` for
  `x86_64-unknown-linux-gnu` and `aarch64-apple-darwin`.

Consumer action: install the Python SDK with `pip install exi-gateway==28.0.1`;
imports remain `exi` and `exi.v1`.

## 28.0.0

Compatibility: first public release; there is no earlier public release to
compare with. The contract was developed and versioned before this repository
was published, which is why the first public version is 28.0.0.

This release publishes:

- the `exi.v1` contract at version 28.0.0: the Protobuf sources, the
  descriptor `exi_v1_descriptor.bin` and its SHA-256 digests;
- the `exi-contract` and `exi-syntax` crates on crates.io;
- the `exi` Python SDK on PyPI, whose modules import as `exi` and `exi.v1`;
- the server binaries `exi` and `exi-healthcheck` for
  `x86_64-unknown-linux-gnu` and `aarch64-apple-darwin`. Linux needs glibc 2.35+,
  OpenSSL 3 and CA certificates.

The contract has five services: discovery, catalog, market data, execution and
administration. Binance and Bybit, spot and USD-M futures, are supported. OKX,
Gate, KuCoin, MEXC, Kraken and Coinbase are market data only and experimental.
See [venue facts](venues/index.md).

Consumer action: build Rust consumers against `exi-contract` 28 and Python
consumers against `exi` 28, call `GetIdentity`, and refuse a server whose
contract major differs or whose minor is older than the client's. See the
[quickstart](quickstart.md).
