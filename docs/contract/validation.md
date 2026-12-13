# Validation and semantics

Protobuf can say that a field is bytes, an integer, or one member of a oneof. It
cannot say that decimal bytes are minimally encoded, that an instrument ID
matches its venue and symbol, or that exactly one result variant is active.

EXI therefore has two contract layers:

1. the `exi.v1` descriptor defines wire shape;
2. `crates/exi-contract/src/` defines valid values, relationships between
   fields, canonical bytes, and deterministic digests.

The Rust server validates requests before dispatch and responses before return.
The Python DTOs apply the same checks during construction and decode. The
[schema reference](schema/index.md) covers the descriptor; this page explains
the main semantic rules.

## Exact decimals

`ExactDecimal` represents:

```text
value = signed_unscaled_integer × 10^(-scale)
```

The [financial setting](../governance.md#facts) caps every financial
value at 16 fractional digits. Ingress encoders normalize a venue token before
checking the signed representation. The Python DTO constructor normalizes before
applying representation bounds. Excess fractional digits do not refuse a value.

`unscaled` is the shortest big-endian two's-complement byte string for the
signed integer. It never passes through IEEE-754.

| Rule | Accepted form |
| --- | --- |
| Zero | One byte: `00` |
| Integer width | 1–16 bytes |
| Canonical financial scale | `-1` through `16` |
| Redundant positive sign byte | Rejected, for example `00 01` |
| Redundant negative sign byte | Rejected, for example `ff fe` |
| Source fractional digits beyond 16 | Round half to even after unit conversion |
| Source scale below -1 | Materialize trailing zeroes and use scale 0 when the integer still fits |

Examples:

| Source | Signed integer | Bytes | Scale | Exact value |
| --- | ---: | --- | ---: | ---: |
| `0` | 0 | `00` | 0 | `0` |
| `12.34` | 1234 | `04 d2` | 2 | `12.34` |
| `-1.25` | -125 | `83` | 2 | `-1.25` |
| `1e1` | 1 | `01` | -1 | `10` |
| `1e2` | 100 after normalization | `64` | 0 | `100` |

Rust producers use `parse_exact_decimal_token` or `encode_exact_decimal`.
Python callers construct the DTO directly:

```python
from exi import ExactDecimal

price = ExactDecimal(unscaled=bytes.fromhex("04d2"), scale=2)
```

Individual fields can impose tighter rules. Prices and quantities are usually
positive; other values may allow zero or a sign. The `.proto` file gives the
field type, while the corresponding Rust contract module supplies these value
checks.

## Presence and oneofs

An ordinary proto3 scalar has no presence bit. Its zero value looks the same
whether the sender wrote it or omitted it. Message fields, explicit `optional`
scalars, and oneof variants do carry presence.

EXI uses meaningful oneofs for results and stream items. When the contract says
one outcome is required, exactly one variant must be set. Do not treat a set of
default scalar fields as success:

```python
result = await client.catalog.list_catalog(request)
if result.problem is not None:
    raise RuntimeError(result.problem.detail)
snapshot = result.snapshot
assert snapshot is not None
```

The generated reference separates semantic oneofs from the synthetic oneofs
protoc creates to implement optional scalar presence.

Funding side origin is required with a side; a missing size or side remains
absent.

## Identities

| Identity | Main rule |
| --- | --- |
| `InstrumentIdentity` | Concrete venue and market, venue symbol matching `[A-Z0-9_]+`, and exact `instrument://venue/market/SYMBOL` ID using lowercase venue/market labels |
| `AccountIdentity` | Concrete venue and a trimmed account UID; an empty UID names the venue's one account and is refused while the venue serves several |
| Asset code | The venue's own spelling in any script, non-empty, trimmed and free of control characters |
| `ProducerIdentity` | Non-empty trimmed runtime instance ID |
| `EventIdentity` | Producer plus nonzero feed sequence; the enclosing `FeedKey` completes it |
| `FeedKey` | Fully parameterized and valid for its event family |
| Mutation identity | Non-empty trimmed command ID and a valid namespace; an execution context, when present, must name the same namespace |
| Order reference | Account scope and instrument must agree, the caller client order ID must satisfy the venue's rule, and at least one of the caller ID or the venue order ID must be present |
| Namespace registration | A namespace of 1 to 64 bytes of `[a-z0-9_.-]` other than `foreign`, and at least one prefix, each a valid client order ID on a concrete venue; a repeated prefix counts once |

A FeedId is `feed://venue/market/SYMBOL/family` followed by its declared query
parameters in canonical order. The symbol is one path segment and uses the same
`[A-Z0-9_]+` rule as `InstrumentIdentity`; `/`, `?`, `&` and `=` remain the
identifier's separators.

The contract accepts non-empty client order IDs of at most 36 bytes using ASCII
letters, digits, `-`, `_`, `.`, `:` or `/`. Venue declarations narrow this rule
before venue contact: Binance and KuCoin allow 36 bytes of that character set,
Bybit 36 bytes of ASCII letters, digits, `-` or `_`, MEXC 32 bytes, Gate.io 28
bytes, and Kraken 18 bytes; OKX allows 32 bytes of ASCII alphanumeric characters
only. Coinbase admits the full contract rule. A registered
namespace prefix meets the same venue rule; EXI refuses one that does not as a
terminal failure that names the field.

## Timestamps and durations

A `Timestamp` says both the unit and what the clock means. A field name is not
enough to infer either.

| Kind | Meaning |
| --- | --- |
| `SOURCE_EVENT` | Venue time for a market or source event |
| `SOURCE_TRANSACTION` | Venue time for an authenticated transaction or mutation |
| `RECEIVE` | Time EXI received the source material |
| `DECODE` | Decode time where a field explicitly asks for it |
| `PRODUCER` | Time created by EXI or another contract producer |
| `DERIVED` | Time EXI computed exactly from venue values, such as an unstated Kline close |

The base validator requires a known nonzero unit and kind. The field-specific
validator then checks the expected kind. Common examples are:

| Field family | Expected kind |
| --- | --- |
| Build identity, account snapshots, and order observations | `PRODUCER` |
| Catalog snapshots and validated catalog scope observations | `RECEIVE` |
| Public/private receive timestamps | `RECEIVE` |
| Authenticated fills, funding income, transfers, and loan commands | `SOURCE_TRANSACTION` |
| Public source timestamps | `SOURCE_EVENT`, unless the field explicitly admits another source kind |
| Venue-history query windows | Source time, not producer observation time |

`Duration` carries an unsigned value and explicit `TimeUnit`. A field may also
require it to be nonzero.

## Problems and operation failures

A valid `Problem` has a nonzero error ID, known category, non-empty title, known
retry disposition, and valid optional retry/field details.

| Retry disposition | What it tells the caller |
| --- | --- |
| `TERMINAL` | The same unchanged operation should not be retried; change the request or repair a prerequisite |
| `RETRYABLE` | Retry may be safe under caller policy and any `retry_after` |

Execution methods usually put an `OperationFailure` inside their result oneof.
Other services often use a `Problem` result. Both are valid contract outcomes,
not transport errors.

At the Rust gRPC boundary:

- invalid request data → `INVALID_ARGUMENT`;
- EXI creates an invalid response → `INTERNAL` and the payload is withheld;
- an optional runtime is absent → `UNAVAILABLE` where no typed domain result can
  be formed;
- normal venue, support, and rate-limit failures → typed result variants.

The Python transport raises `RpcTransportError` for gRPC failures. Otherwise it
returns the result DTO and the caller inspects its active variant.

## Generated artifacts

The Rust crate exposes generated types, validation/canonical helpers, and
`FILE_DESCRIPTOR_SET`. The Python package exposes DTOs, enums, clients,
descriptor bytes, canonical helpers, and contract/tool constants.

The generated [service reference](services.md) records the current contract
version and source/descriptor hashes. Code generation pins the protoc,
protobuf, gRPC, prost, and tonic versions used to create both language surfaces.
