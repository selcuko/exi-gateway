# EMP-0119: Time-in-force values for RPI and GTD orders with their expiry

- **Status:** Accepted and landed
- **Issue:** #124 (closes #13)
- **Implementation:** [Bybit](../docs/venues/bybit.md),
  [Binance](../docs/venues/binance.md),
  [KuCoin](../docs/venues/kucoin.md),
  [changelog](../docs/changelog.md)

## Problem and evidence

Order rows carrying Bybit `RPI` time in force (`bybit/response.rs`) or Binance
USD-M `GTD` time in force with `goodTillDate` (`binance/response.rs`) were
refused because `OrderExecutionConstraint` had no values for them (#13),
making reads of that wallet incomplete while such orders rested. Two further
forms in #13 stay refused by decision: Binance USD-M trigger-type rows in
ordinary order reads (carried by the conditional surface) and KuCoin `GTT`
(whose order documentation mis-states the expiry parameter's units).

## Decision

Extend `OrderExecutionConstraint` with `ORDER_EXECUTION_CONSTRAINT_RPI` (5)
and `ORDER_EXECUTION_CONSTRAINT_GTD` (6), and add `optional Timestamp expires_at = 31`
to `OrderRecord`:

- Bybit `RPI` decodes as `ORDER_EXECUTION_CONSTRAINT_RPI` with no expiry, kept
  distinct from `POST_ONLY` because RPI orders are excluded from Open-API
  matching.
- Binance USD-M `GTD` decodes as `ORDER_EXECUTION_CONSTRAINT_GTD` with
  `expires_at` (`TimestampKind::SourceEvent`, milliseconds) from `goodTillDate`
  (REST) or `gtd` (private stream). A `GTD` row missing a positive expiry
  refuses and names its instrument. Binance Spot `GTD` stays refused.
- Contract validation requires `expires_at` when and only when
  `execution_constraint` is `ORDER_EXECUTION_CONSTRAINT_GTD`.
- All venue placement codecs refuse `RPI` and `GTD` as unsupported.
- `FactStore` persists and reloads `RPI`, `GTD`, and `expires_at` via the
  existing `execution_constraint` text column and stored protobuf `fact_bytes`.
- Binance USD-M trigger-type rows in ordinary order reads and KuCoin `GTT`
  rows keep their refusal, each documented on its venue page.

## Coverage, cost, and alternatives

- **Venue coverage:** Bybit gains `RPI` order decoding; Binance USD-M gains
  `GTD` with expiry. No other venue's rows change.
- **Contract and version effect:** Additive change in the open `28.1.0` minor
  release train (baseline `28.0.1`), regenerated via `make codegen`. No
  existing field, value or meaning changed.
- **Cost:** Two enum variants and one optional field; decoders read fields the
  rows already carry, with no hot-path or Postgres schema migration cost.
- **Alternatives rejected:** Mapping `RPI` to `POST_ONLY` loses its Open-API
  matching exclusion; decoding `GTD` without `expires_at` reports a half fact;
  admitting KuCoin `GTT` before its expiry units are verified risks wrong
  timestamps.
- **Evidence:** Contract validation tests in
  `crates/exi-contract/tests/core_contract.rs`, synthetic venue decoder and
  refusal tests in `crates/exi-venues/tests/time_in_force.rs`, and Postgres
  round-trip tests in `crates/exi-gateway/tests/postgres.rs`.
