# Python SDK

The `exi-gateway` package (imported as `exi` and `exi.v1`) is generated from
the same `exi.v1` descriptor used by the Rust contract. It provides validated,
immutable DTOs, async service clients, exact-decimal helpers, and the
contract/build metadata needed during local compatibility checks.

Record `exi.CONTRACT_VERSION` and the server's build identity with deployment
evidence.

## Install it

Install the release that matches the server's contract major and is no newer
than its minor:

```bash
pip install exi-gateway==28.0.1
```

The package's version is the release version, the same number as the server,
`exi-contract` and `exi-syntax`. Its only runtime dependencies are `grpcio` and
`protobuf`, at the exact versions the package pins.

From a checkout of this repository, `make sdk` generates the SDK under
`python/src` instead, and `uv build python` builds the wheel from it.

## Package layout

| Path | What it contains |
| --- | --- |
| `src/exi/v1/` | Raw generated Protobuf modules and type stubs |
| `src/exi/dto.py` | Frozen keyword-only DTOs and validation |
| `src/exi/enums.py` | `IntEnum` wrappers for contract enums |
| `src/exi/client.py` | Five service clients and `ExiClient` |
| `src/exi/transport.py` | Async gRPC byte transport |
| `src/exi/contract.py` | Version, descriptor, hashes, and canonical helpers |
| `src/exi/feed_identity.py` | Feed and instrument identity parsing/formatting |
| `src/exi/errors.py` | DTO, decode, transport, and operation errors |

Files with a `DO NOT EDIT` header are generated. Rebuild them with
`make codegen`; the repository's contract checks detect drift.

## Connect and check the contract version

Before domain calls, call `GetIdentity` and compare the server major and
minimum minor locally. Keep the returned build identity with operational
evidence. Read it again when a reconnect reaches another EXI process.

The [read-only quickstart](../quickstart.md) contains a complete executable
example. There is no negotiation call, required-feature list or
execution-session activation.

Authenticated adapters bind account, namespace and operation context when they
are composed. Requests carry that context; credentials remain in EXI.

## Choose a service client

`ExiClient` groups the generated clients:

```python
client.discovery
client.execution
client.administration
client.market_data
client.catalog
```

Each method validates the request DTO, encodes deterministic Protobuf bytes,
calls the descriptor method path, decodes the response, and validates the
result. The [service reference](../contract/services.md) lists every method.

## Transport behavior

| Behavior | Current SDK implementation |
| --- | --- |
| Channel | `grpc.aio.insecure_channel` |
| Network trust | Plaintext inside an operator-controlled private network |
| Unary deadline | Fixed 60 seconds |
| Server-stream deadline | None; cancellation or channel close ends it |
| Metadata | Normalized `x-exi-client-id`, plus caller metadata except attempts to replace that key |
| Missing or invalid client ID | Normalized to `unattributed` |
| gRPC error | `RpcTransportError(code, detail)` |
| Shutdown | Explicit `await client.close()` |

A client ID is 1–128 trimmed ASCII characters using letters, digits, period,
underscore, hyphen, or colon. Invalid input becomes `unattributed`.

The channel is plaintext because membership of the private network is the
trust decision. Do not expose the EXI listener outside that network or add a
different client-side security scheme.

## Construct exact decimals

Build `ExactDecimal` from canonical signed-unscaled bytes. Do not round-trip a
financial value through `float`:

```python
from exi import ExactDecimal

price_12_34 = ExactDecimal(unscaled=bytes.fromhex("04d2"), scale=2)
negative_1_25 = ExactDecimal(unscaled=bytes.fromhex("83"), scale=2)
zero = ExactDecimal(unscaled=b"\x00", scale=0)
```

The DTO rounds excess fractional digits half to even to the shared 16-digit
scale. It rejects empty or redundant sign bytes and a normalized value outside
the wire's signed representation. `exi.financial_decimal` exposes
`FINANCIAL_DECIMAL_SCALE` and `round_financial_decimal` for Decimal callers;
the rounding does not depend on the ambient Decimal context. The full rules and
examples are in
[Validation and semantics](../contract/validation.md#exact-decimals).

## Inspect result variants

Generated methods return result DTOs. They do not raise the exported
`OperationError` subclasses for an `OperationFailure` inside a successful gRPC
response.

```python
result = await client.execution.get_order(request)
if result.failure is not None:
    handle_failure(result.failure)
elif result.absent is not None:
    handle_absent(result.absent)
else:
    assert result.order is not None
    consume(result.order)
```

The exception boundary is:

- bad DTO construction → `ContractValidationError`;
- bad Protobuf or a decoded value that violates the contract →
  `ContractDecodeError`, or a `StreamDecodeFailure` item on a stream;
- failed gRPC transport → `RpcTransportError`;
- typed `Problem` or `OperationFailure` in a valid response → normal result
  data that the caller must inspect.

## Read streams

Streaming methods return async generators. A frame the SDK cannot decode is
yielded as a `StreamDecodeFailure` carrying the `ContractDecodeError` and the
frame size, not raised, so one bad frame does not end the stream. The frame
names no feed, so treat it as a gap on every feed the stream carries:

```python
from exi import FeedAdmissionDisposition, StreamDecodeFailure

async for item in client.market_data.stream_market_data(request):
    if isinstance(item, StreamDecodeFailure):
        log_undecodable_frame(item.error, item.frame_size_bytes)
        invalidate_every_feed_of_this_stream()
    elif item.event is not None:
        consume_event(item.event)
    elif item.gap is not None:
        retain_gap_and_apply_recovery(item.gap)
    elif item.reset is not None:
        reset_projection(item.reset)
    elif item.admission is not None:
        admission = item.admission
        if admission.disposition == FeedAdmissionDisposition.FEED_ADMISSION_DISPOSITION_ADMITTED:
            assert admission.problem is None
            record_admitted_feed(admission.feed_key)
        else:
            assert admission.problem is not None
            record_refused_feed(admission.feed_key, admission.problem)
    else:
        assert item.connection is not None
        observe_connection(item.connection)
```

The handler names stand for application code. `retain_gap_and_apply_recovery`
keeps the gap visible and follows its `recovery`: `CONTINUE_CURRENT` keeps
reading, but does not establish continuity. If continuity is lost, invalidate
the affected projection state even when the stream stays open.
`RESET_FROM_SNAPSHOT` rebuilds from the next snapshot on the same stream, and
`TERMINATE_STREAM` ends the stream before opening a new one. Do not reconnect
on every gap; a new subscription can receive the same open gap.

Treat a disconnected interval as a gap and restore local projections as needed.
Notify dependent listeners and discard cached BBOs and forming candles on
disconnection or producer replacement; a new mark price cannot refresh an old BBO.
Match each event or status to the current demanded feed before updating local
state. An upstream gap, reset or disconnect invalidates only that projection;
an already-queued event from an old candle interval must not repopulate it.
Public streams have no resume cursor or replay. An open generator or live socket
does not prove continuity. Admissions, gaps, resets, and private-stream
states are covered in [Streaming contracts](../contract/streaming.md).

## Descriptor and canonical helpers

The package exports descriptor bytes, source and descriptor hashes, tool
versions, canonical digest functions, and feed-identity parsers/formatters. They
are generated from the same release artifacts as the Rust contract crate.

## Adopt contract 24.1 additions

Use an SDK of contract 24.1 or later before using the new native history,
batch, conditional and passive-inventory calls. The [Bybit reader](../venues/bybit.md)
implements its admitted routes; unimplemented venue calls retain typed
unavailable or capability failures. Preserve exact decimals and native
scope/kind/units.

Expanded catalog products require `include_additional_futures_products=True`.
New private payloads require explicit `additional_event_kinds`, with per-kind
admission results. Leaving those fields empty preserves existing request and
stream behavior. Financial wire decoding stays strict; venue ingress rounds
half to even at at most 16 fractional digits before sending exact values.
