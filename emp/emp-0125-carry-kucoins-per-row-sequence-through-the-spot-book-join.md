# EMP-0125: Carry KuCoin's per-row sequence through the spot book join

- **Status:** Accepted and landed
- **Issue:** #148 (fixes #117)
- **Implementation:** PR #154 (`ccf4180`, merged at `e737beb`),
  [KuCoin venue page](../docs/venues/kucoin.md)

## Problem and evidence

KuCoin's documented spot join discards, inside a delta whose range straddles
the seed snapshot, the change rows at or below the snapshot's sequence. The
decoder parsed each row's sequence and discarded it (`raw_u64(row[2])` in
`delta_ladder`, `crates/exi-venues/src/venue/kucoin/public.rs`), so the
emitted `v1::DepthLevel` carried only price and quantity and the join could
drop deltas only whole by their message-level `source_sequence_last`
(`crates/exi-gateway/src/book_source.rs`). A delta that straddled the seed
was applied whole, so a row at or below the seed could rewind its price until
the next row for that price arrived; the venue page recorded that deviation
as current behavior, and EMP-0120's decision had expected row-level discards
the implementation could not express. The synthetic fixture
`corpora/kucoin/deterministic/spot_level2_price_zero.json` showed the rows
do carry their own sequence.

## Decision

`DepthLevel` gains `optional uint64 source_sequence = 3`, absent when a
venue's row carries no sequence and never synthesized. KuCoin's spot
`delta_ladder` keeps each priced row's sequence instead of discarding it.
The join filters, on the first delta applied after a seed, every row whose
`source_sequence` is at or below the book's seed watermark; rows without the
field always apply, and every later delta is past the seed. Published book
levels never carry the field: `wire_levels` constructs price and quantity
only, so a consumer's snapshot bytes do not grow. Futures change rows carry
no row sequence, so a straddling futures delta still applies whole.

## Coverage, cost, and alternatives

- **Venue coverage:** KuCoin Spot gains the venue example's row-level step;
  KuCoin Futures and every other venue are unchanged, with the field absent.
- **Contract and version effect:** additive field on the open `28.1.0`
  train; the descriptor and SDK inputs regenerated through `make codegen`.
  Consumers need no action: existing protobuf readers ignore an unknown
  optional field, and published levels leave it absent.
- **Cost:** the row's sequence was already parsed; one integer comparison
  per row, only within the first delta after a seed.
- **Alternatives rejected:** a venue branch in the join (the core stays
  venue-agnostic; a venue fact the join needs belongs in the contract as
  data); dropping the whole straddling delta (it loses the delta's rows above
  the seed and stales the book where the venue keeps it current); filtering
  in the relay's depth chain (transport proofs stay message-level by design;
  book assembly belongs to the join).
- **Evidence:** the synthetic fixture `spot_level2_row_sequences.json` with
  per-row sequences; `kucoin_depth` asserts each emitted level carries its
  row's sequence with its price and quantity; a book test seeds at sequence
  600 and applies a straddling 599–601 delta whose row at 600 is skipped
  while its row at 601 applies, leaving the seed's price unrewound. Suites
  green on Rust 1.88: contract (384), `exi-venues` lib (26), gateway library
  (58), `kucoin_depth` (6), Postgres tier (50/50).
