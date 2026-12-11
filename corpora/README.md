# Corpora

This directory holds the venue payloads that EXI's tests read without a venue
connection. The repository publishes only synthetic fixtures. Real venue
captures are kept by the maintainer and never committed here; the tiers that
read them run where they are kept (see the
[test suite](../docs/operations/test-suite.md)).

## The synthetic fixtures

`binance/deterministic/`, `okx/deterministic/` and `kraken/deterministic/` hold
hand-authored payloads written from each venue's public API schema. Their
manifests label them as synthetic assurance fixtures with
`contains_production_facts = false`: they contain no captured or private facts
and must never be presented as venue captures. They keep documented failure
cases reviewable and deterministic, and `cargo test` reads them by their
relative paths.

A new test case that needs venue input adds a synthetic fixture of this kind.
Its manifest states its venue, markets, families, provenance and that it holds
no production facts.

## Real captures

Tests that read real captures compile only with each crate's `corpora`
feature, and read the captures at run time from the directory `EXI_CORPORA`
names. `make test-corpora EXI_CORPORA=<dir>` runs them, together with the
decode, replay, SDK and agreement tiers.

A capture directory is `<venue>/<market>-<date>/`. Its `manifest.toml` names
the capture schema, the source revision that took it, the venue, market and
instruments, the capture window and its limits, and the size and SHA-256 of
every retained file. A direct keepalive probe writes `manifest.json` instead.
The capture tools are the `public_capture`,
`history_capture`, `rest_capture` and `private_capture` examples of
`exi-gateway`; they record the revision actually run and write only into a new
directory. Each example refuses to start unless `EXI_REST_IP_SHARE_DIVISOR`
is set: a capture run beside the running EXIs must not spend the whole per-IP
REST limit.

Raw market frames are kept in `frames.bin`, little-endian and length-prefixed:

```text
<u32 LE frame_count>
repeated frame_count times:
  <u32 LE payload_len> <payload_len bytes>
```

Each payload is one raw venue frame. This framing is not EXI's wire format.

| Schema | What it retains |
| --- | --- |
| `exi-public-capture/1`, `/2` | Market frames in `frames.bin`, one route, session, epoch and receive-time record per frame in `frames.jsonl`, session outcomes in `sessions.jsonl`, and the exact catalog responses under `catalogs/` |
| `exi-public-rest/1` | Exact catalog responses under `catalogs/` and the exact answers to EXI's REST history readers under `responses/`, each with its request, status and headers in the manifest |
| `exi-private-capture/1` | Exact private WebSocket frames under `frames/` and authenticated REST answers under `responses/`; credentials, query strings, request headers and account identifiers are never written, and a body that states an account identifier is refused |
| `exi-public-keepalive-probe/1` | Public-session payloads in `websocket.bin`, one session, direction, opcode, receive-time and elapsed-time row per payload in `websocket.jsonl`, and a `manifest.json` with each session's outcome, the probe's REST answers and its proof limit |

A direct keepalive probe records one or more sessions on one public WebSocket:
an unprompted session, sessions that answer the probe's pings with protocol
pongs, a session subscribed to the venue's heartbeat feed, and a session that
sends a JSON ping request to show whether the venue accepts that form.
`websocket.bin` uses the same length-prefixed framing as `frames.bin`, and
each `websocket.jsonl` row names the session it belongs to, whether the probe
sent or received the payload, its WebSocket opcode, its receive time and its
elapsed time. The session case reads this schema; the decode tier does not.

## Change discipline

- Do not hand-edit captured bytes or bless output to hide a decoder change.
- A connector change must preserve exact decoding of any corpus it claims to
  support.
- Preserve exact financial tokens; do not round-trip fixture values through a
  binary float.
- Capture new venue payloads only through an EXI-owned operation; consumers do
  not connect directly to a venue.
