# Venue adapters

Each implemented venue has one folder under `crates/exi-venues/src/venue/`.
That folder owns its declaration, request construction, decoding, sessions and
execution orchestration. Shared code consumes typed values through required
interfaces. This is the implementation of governance's
[Venues and shape](../governance.md#venues-and-shape).

## Declaration and registry

`venue_registry.rs` owns the module declarations and the single `VENUES`
list. Each entry implements `Venue`, which supplies its declaration and
constructs the execution, private, public and administration objects. The
service dispatches through those interfaces.

`venue/<venue>/declaration.rs` holds facts the venue cannot be asked: default
endpoints, credential names, supported markets and operations, request paths,
budgets, page policies and protocol rules used by shared code. Boot validates
the declarations before serving. Instrument rules still come from catalog
reads; public families, depths and Kline intervals remain contract vocabulary.

A request's weight is the venue's published figure, declared in its folder;
EXI never infers a weight from traffic. When a venue reports its own count in
its answers, as Binance does per API in `x-mbx-used-weight-1m`, EXI sets that
API's budget from the count after every answer. The budgets pace only EXI's own
work; a consumer call is always sent. When a budget postpones EXI's own read,
EXI reports the problem `EXI postponed its own request` (7308), not an exchange
failure, and a private source keeps its status until the retry time.

The manual acceptance check searches both EXI crates for venue names outside
the venue folders. Only the registry and contract-generated administration RPC
signatures may match. Adding a venue therefore adds its folder and one registry
entry in these crates; its wire vocabulary is a separate contract change.

## Shared adapter code

| Module | Job |
| --- | --- |
| `authenticated_projection` | Decode authenticated JSON while detecting duplicate keys |
| `catalog` | Build normalized instrument records and reject incomplete facts through one `CatalogIssue` |
| `connection` | Track connection epochs and bounded reconnect policy |
| `public_session` | Run every venue's public WebSocket session: connection epochs, reconnect backoff, connection-attempt, acknowledgement and heartbeat deadlines, and the events reported |
| `private_runner` | Run each private source's sessions in turn with one supervise loop and one reconnect backoff |
| `decoder` / `schema` / `event` | Decode raw frames into normalized event drafts |
| `hmac` | Shared SHA-256 and SHA-512 signing |
| `json` / `wire_token` | Strict venue JSON and scalar extraction |
| `support` | Read capabilities, markets, operations and recovery facts from declarations |
| `paging` | Walk a bounded history using the declared cursor and limit policy |
| `dispatch` | Construct order queries and map shared failure kinds into typed failures |
| `order_fact` | Apply the live/terminal state, reason and time rule to decoded orders |

Exact decimal parsing and checked venue arithmetic (`parse_venue_decimal`,
`add_venue_decimals`, and the rest) live in `exi_contract::exact_decimal`,
beside the wire form they compute on, and are re-exported into
`crate::venue`; no `exact_decimal` module lives in this folder. The native
ladder a decoder or book source keeps is `exi_contract::orderbook::OrderBook`
over `exi_contract::wire_decimal::WireDecimal`, which keeps each level's
price and quantity at the scale the venue stated.

Text syntax sits below the venue code in `exi-syntax`, a crate with no
dependencies. Its `decimal` module lexes every decimal token and holds the
financial decimal scale; its `json` module is the lossless JSON parser
`authenticated_projection` runs. The chart Kline interval table and its
boundary arithmetic live in `exi_venues::kline_interval`.

A venue plugs into `public_session` through `SessionVenue` and into
`private_runner` through `PrivateSession`. The public-session relay also runs
once, in the service's acquisition code.
Native request builders, response decoders, error-code tables and source-time
field selection remain in their venue folders. Differences in paging policy
remain declared data. These boundaries implement
[The logic EXI owns](../governance.md#the-logic-exi-owns).

## Public session reconnects

A public session that uses the ordinary `ClearOnCleanEnd` rule reconnects on a
bounded backoff: the wait starts at the configured floor with jitter and
doubles up to the cap. A connection that ends cleanly restarts the wait at the
floor before any acknowledgement: a Close frame, a rate-limit close included,
and a clean EOF all take that path. Binance's public sessions use
`ClearOnConnect` instead, so a connection that opened is always followed by the
floor wait, whatever ended it. Private sessions have their own policy in
`private_runner`: a one-second floor doubling to a 30-second cap with no
jitter, plus a separate 30-second healthy reset after Ready.

For those `ClearOnCleanEnd` public sessions, a transport failure or a missed
heartbeat starts a fresh sequence only when the connection had served a full
minute after a nonempty, attributable subscription acknowledgement, with no
acknowledgement still required and no later refusal. A transport failure or
missed heartbeat on a socket that opened and died before that minute, a refused
or unacknowledged topic, a failed dial and a second failure before the minute is
up all keep the current sequence. The retry log reports the attempt, the
connection epoch, and the scheduled and elapsed wait.

The rule applies to the public Kraken spot, Bybit spot and futures, KuCoin
futures and MEXC spot sessions. Every other public route keeps its own rule,
and every private session keeps the private one. A reconnect is a new
connection epoch whatever its wait, and the new connection's gap, book reset,
seed and continuity requirements are unchanged.

## Compiled support

Each venue's declaration states its markets, wallets, operations and request
limits. These describe compiled support, not the accounts configured in one
process or the venue's current availability. The [venue guides](../venues/index.md)
explain each adapter's mappings and unsupported operations. The contract's
public matrix owns public families, native depth products and Kline intervals.

`SupplementVenue` supplies polled market facts for feeds that request them.
The registry supplies it through the same venue interface as streaming feeds;
the owning folder implements its native reads. Private commands and reads use
the operations in that market's declaration. A contracted RPC without an
implemented native mapping returns a typed refusal.

## Venue directories do not have to match

Each venue includes only the modules its protocol needs. Common names are:

- `catalog` for instrument metadata and filters;
- `declaration` for the venue's service facts;
- `dispatch` for execution orchestration;
- `public_adapter` for public interface methods and factories;
- `private_worker` for the venue's private sessions and the frames they forward;
- `ws` / `session` for the venue's public connection target, subscription
  messages, ping form and frame classifier;
- `private_session` / `private_stream` for the private lifecycle (URL,
  authentication, tokens, keepalive) and account events;
- `execution` for commands, signing, and response classification;
- `authenticated` for account reads and mutations;
- `response` for strict venue response decoding.

Other helpers depend on the protocol, such as OKX/Kraken client-order
IDs or MEXC spot Protobuf frames. Different directory shapes do not imply
missing pass-through layers.

OKX and MEXC count futures orders and fills in contracts, while EXI's contract
counts base units. Each converts in its own folder with the contract size its
last catalog read stated: base quantities become contracts on the way out, and
contracts become base quantities on the way in. A contract the catalog has not
stated is refused, not guessed.

## Endpoints, credentials, and rate limits

Each venue declaration provides its default endpoints. EXI loads active keys
from `exi.venue_credentials` at boot; the operator applies, rotates, and retires keys
through `AdministrationService`. The OKX and KuCoin account UIDs are fields of that stored
key material, not process environment variables. A credential request can name
an EXI account UID separately from native key fields. See [Venue keys](../operations/configuration.md#venue-keys) for the
distinction between EXI's UID and the venue's own account id. Endpoint
overrides are accepted only through the complete loopback controlled-origin
document described in [Configuration](../operations/configuration.md#controlled-origin-mode).

REST calls go through `RestAuthority` and the bounded scheduler. Adapters do not
create an alternate rate-limit authority. Public/private WebSocket sessions are
supervised workers, and their connection epochs feed each feed's or source's own status.
A venue whose public servers compress what they send declares
`public_deflate`, and each of its public connections offers permessage-deflate.
The WebSocket library inflates every message before the session reads it, and
compresses EXI's own subscriptions and pings once the venue accepts. An answer
the library cannot honour fails the connection like any other connect failure.
Private sessions are never compressed. The library is tungstenite 0.30 with
its open permessage-deflate change, vendored in `exi-venues/vendor/tungstenite`.

Every executable authenticated adapter uses
`venue/authenticated_transport.rs` for transmission fate. Request construction,
DNS, TCP connect, and TLS handshake failures before request bytes can leave are
proved not sent. Mid-write, post-write/response wait, timeout, response-body, and
undecodable-response failures remain maybe sent. Venue API rejections are
decoded application replies: they prove REST transport recovered and retain
their existing venue-specific classification.

Session-token/listen-key upkeep, account reads, and execution
share the same exact-origin circuit. Binance spot calls to `api.binance.com`
share one proof lane, and Binance futures keeps its own when its configured
origin differs. Binance executes on the spot and futures wallets only; it
serves no cross-margin or portfolio-margin execution. KuCoin
executes on spot only; its futures market serves market data and history.

## Documentation

Declared weights, budgets, clock tolerances and session limits stay beside
their source citations in `venue/<venue>/declaration.rs`. Read those declarations
for exact settings; the [venue guides](../venues/index.md) explain routes,
message meanings and verification limits. Keep code-derived inventories there
or in the generated reference instead of maintaining a second support table.
