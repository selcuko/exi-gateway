# EMP-0120: Seed the KuCoin spot book from the public full-depth snapshot

- **Status:** Accepted and landed
- **Issue:** #131
- **Implementation:** PR #137 (`1a15b1f`, merged at `1cab683`),
  [governance](../docs/governance.md),
  [KuCoin](../docs/venues/kucoin.md)

## Problem and evidence

KuCoin spot book views previously seeded from the credential-free 100-level
REST snapshot (`/api/v1/market/orderbook/level2_100`, weight 2), leaving both
sides marked incomplete past the 100th level. A touch move past the seed's
deepest level raised `CoverageExhausted` and invalidated the book, forcing a
paced re-seed (1 s ×5, then 30 s doubling to 600 s) that produced tens of
seconds of staleness (#27). KuCoin's classic full-depth endpoint moved behind
authentication and is disqualified by EXI's credential-free public book rule.

KuCoin moved its UTA public REST full-depth endpoint
(`GET /api/ua/v2/market/orderbook?tradeType=SPOT&symbol=...&limit=FULL`, weight
250) from private to public. A public capture without credentials proved the
join: one FULL snapshot returned 53,597 rows (14,836 bids, 38,761 asks;
1,302,637 bytes) carrying an integer `sequence` and no `time` field, and its
sequence lay inside the classic `/market/level2` WebSocket continuum (20,643
messages over 60 s, 0 message gaps). Replaying every WebSocket row with
row-sequence greater than the snapshot sequence against the FULL seed
reproduced a `level2_100` reference taken 31 s later with exact string equality
on the top 10 bids and asks and zero mismatches across all 100 levels per side.

## Decision

Seed KuCoin spot books from the UTA public FULL endpoint and declare native
full depth for KuCoin spot, so both sides report complete coverage with no
price boundary and every requested view depth derives from the one complete
book. Keep the classic `/market/level2` delta stream, its symbols-per-topic
budget, and the existing re-seed pacing unchanged. Respect the UTA payload
shape in the decoder and join: parse integer `sequence`, record EXI's
observation time because the snapshot states no venue time, drop per-row deltas
with row-sequence at or below the seed sequence, and check continuity by
message `sequenceStart`/`sequenceEnd`.

## Coverage, cost, and alternatives

- **Venue coverage:** KuCoin spot gains complete full-depth book coverage;
  KuCoin futures stays as declared.
- **Contract and version effect:** None; complete sides and native-full depth
  extent already exist in the contract (also declared by Coinbase spot/futures
  and Kraken futures).
- **Cost:** One seed grows from 200 rows / weight 2 to ~53,597 rows / ~1.30 MB
  / weight 250 against the VIP0 public pool (2,000 / 30 s per IP), and the
  resident spot book holds full venue depth; mass re-seeds ride the existing
  1 s ×5 → 30 s → 600 s pacing. The delta decode path is unchanged.
- **Alternatives rejected:** `limit=500` (weight 50) leaves a depth boundary so
  `CoverageExhausted` survives; keeping `level2_100` leaves #27 open; the
  classic full endpoint requires credentials and violates the credential-free
  public book rule.
- **Evidence:** The public join capture recorded in #131, synthetic deterministic
  fixture `corpora/kucoin/deterministic/spot_uta_orderbook_full.json`, and
  suite tests in `crates/exi-suite/tests/kucoin_depth.rs`.
