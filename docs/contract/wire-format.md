# Wire format

EXI uses Protobuf package `exi.v1`. The generated
[schema reference](schema/index.md) contains every message, field, enum, and
oneof. This page is the short guide to the shared building blocks; the stricter
value rules are in [Validation and semantics](validation.md).

## Exact decimals

```proto
message ExactDecimal {
  bytes unscaled = 1;
  sint32 scale = 2;
}
```

The value is `signed_unscaled_integer × 10^(-scale)`. `unscaled` is a minimal
big-endian two's-complement integer. Zero is one `00` byte. The current wire
accepts 1–16 bytes and scales from -1 through 28.

Redundant sign bytes, missing integer bytes, and out-of-range scales are
invalid. Money, price, quantity, fee, spread, and PnL must not pass through a
binary float. See the [exact examples](validation.md#exact-decimals).

## Time

`Timestamp` carries three facts:

| Field | Meaning |
| --- | --- |
| `epoch_value` | Signed count from the Unix epoch |
| `unit` | Nanoseconds, microseconds, milliseconds, or seconds |
| `kind` | Source event, source transaction, receive, decode, producer, or derived time |

`Duration` carries an unsigned value and the same unit enum. Keep the unit and
kind; normalizing them away loses provenance.

## Common identities

- `InstrumentIdentity`: canonical instrument ID, venue, market, and venue
  symbol. The symbol matches `[A-Z0-9_]+`; the complete identity is
  `instrument://venue/market/SYMBOL`;
- `AccountIdentity`: venue and account UID. A named UID selects that
  configured account; an empty UID names the venue's one account and is
  refused while the venue serves several. Public feeds carry no account
  dimension;
- `ProducerIdentity`: one runtime instance;
- `EventIdentity`: producer and nonzero sequence, completed by the envelope's
  `FeedKey`.

Domain files add order, execution-constraint, account-scope, and mutation
identities. Use the full generated type rather than a symbol or order ID that
happens to look unique.

Feed identifiers use `feed://venue/market/SYMBOL/family`. The symbol occupies
one slash-delimited segment, so an underscore inside it cannot be confused with
the path, query, or query-parameter separators.

## Problems and operation failures

`Problem` carries an error ID, category, title, optional detail, retry
disposition, optional `retry_after`, and field violations.

Execution methods use `OperationFailure`, whose active variant distinguishes
terminal, retryable, unsupported, authentication, throttled, and not-found
outcomes. Other result messages often use a success/problem
oneof.

These are different from gRPC status. Invalid input at the server boundary maps
to `INVALID_ARGUMENT`; an invalid server-generated response maps to `INTERNAL`.

## Presence and unions

Messages, explicit optional scalars, and oneof variants carry presence. Ordinary
proto3 scalars do not. Inspect the active result, failure, payload, constraint,
or stream-item variant instead of treating default values as success.

## Canonical bytes and digests

`encode_validated` validates before Protobuf encoding.
`decode_validated` decodes and then validates. Canonical digests combine
deterministic payload bytes with a versioned domain separator named by
`CanonicalDigestDomain`.

The generated [service reference](services.md) publishes the descriptor bytes'
SHA-256. Rust and Python consume the same checked-in descriptor.
