# Contract overview

EXI speaks one Protobuf package: `exi.v1`. The `.proto` files define what
can cross the gRPC boundary. The Rust contract crate adds the value and
cross-field checks that Protobuf cannot express. Everything else—the server,
Python SDK, and descriptor reference—is built from those
sources.

## Which source decides what

| Question | Source |
| --- | --- |
| Which services, RPCs, fields, tags, wire types, presence rules, and oneofs exist? | Protobuf source and generated descriptor |
| What is the contract version? | `Cargo.toml` `[workspace.package] version`, the release version; `contract-version.txt` is its generated copy |
| Which values are valid, and how are canonical bytes/digests formed? | `exi-contract/src/` |
| Which Rust and Python symbols are generated? | Descriptor plus the language generator |
| Which RPCs and venue operations does this server currently provide? | `exi-gateway/src/` and the dispatch matrix—not the wire contract alone; a call EXI does not serve is refused as not declared |

The [schema reference](schema/index.md) is generated from the descriptor and
contains every symbol. [Validation and semantics](validation.md) explains the
important rules that live in the contract crate.

## Five services

| Service | What it covers |
| --- | --- |
| `DiscoveryService` | Build identity and contract version, nothing else |
| `ExecutionService` | Commands, account and venue-fact reads, movements, and private events |
| `AdministrationService` | Credential lifecycle, transport facts, key and sub-account inventory, and account configuration |
| `MarketDataService` | Public market-data streams, each carrying its own feed interest, and book streams |
| `CatalogService` | Instruments, public supplements, venue time, rate limits, and public history |

The generated [service reference](services.md) has the exact RPC paths. A method
can exist in the contract without being mounted or configured by this server;
[RPC dispatch](../implementation/rpc-dispatch.md) lists what is mounted, and a
call to a scope EXI does not serve is refused on that call as not declared.

### Account configuration

`AdministrationService` reads and changes account settings through two pairs of
RPCs. `GetAccountConfiguration` and `ApplyAccountConfiguration` are the neutral
pair. Seven venues declare it: Binance, Bybit, Coinbase, Gate, Kraken, MEXC and
OKX; KuCoin does not, and a call for it is refused as not declared. The venue
pages say which settings each one reads and changes. KuCoin's admitted wallets
are Classic spot, cross margin and funding, while the neutral account
configuration scope admits only futures or unified wallets. Coinbase and OKX serve the
read only, and their apply answers an unsupported failure. MEXC applies
position mode and leverage but has no margin-mode route. Kraken serves
futures instruments only.

`GetOkxAccountConfiguration` and `ApplyOkxAccountConfiguration` are OKX's own
typed pair, for the account and leverage changes the neutral apply does not
serve. The [administration guide](../guides/administration.md) walks through
both.

### Observe catalog acquisition

`CatalogService.GetCatalogState` returns every scope in EXI's in-memory
catalog registry. `validated` means the registry holds a contract-validated
snapshot, including a snapshot with rejected rows; it does not promise that
every instrument is available. `observed_at` is the snapshot's venue-read time,
with kind `RECEIVE`. Before the first snapshot, it is absent and `problem`
carries the existing refresh failure or not-discovered reason. A later refresh
failure remains beside the retained snapshot.

This read takes no venue action: it neither requests a catalog refresh nor
reads a venue. Rollout tools can poll it while the candidate acquires its
catalog through the ordinary discovery worker. `ListCatalog` remains the
instrument read and may request a refresh after a lookup miss.

## How the schema is divided

Shared files define identities, exact values, timestamps and problems. Domain
files separate execution and private account facts from public feeds, catalog
reads and book views. Administration has its own credential and transport-fact
messages in `credentials.proto` and `transport_facts.proto`; `book.proto`
defines book subscriptions and snapshots. The generated [schema index](schema/index.md)
contains the complete file and symbol inventory.

## Historical refusals

`Problem.historical_refusal` identifies a terminal refusal of a historical
read. `HISTORICAL_REFUSAL_REASON_OUTSIDE_VENUE_RETENTION` means that the
requested history window starts before the venue still serves it.
`oldest_retained_time` states the first retained instant when
EXI can derive it from the venue's rule or observe it in the venue response.
Validation requires a known refusal reason, a valid timestamp when present,
and a containing problem with category `CAPABILITY` and retry disposition
`TERMINAL`.

`Problem.fills_history_refusal` identifies the same refusal for a fills read:
the recovery window starts before the venue's documented fills history,
`oldest_retained_time` states the boundary, and `Problem.instrument` names
the instrument the problem is about. A completed fills window carries its own
read problem beside its record freshness.

Existing problem numbers remain stable. Historical Kline problem 7651 still
names an old candle window, and funding history keeps its existing capability
problem number. Consumers distinguish retention through the typed reason, not
the title or detail text. An unsupported scope has no `historical_refusal`.
A consumer can end a backward walk at an outside-retention refusal and treat
an unsupported scope as a different terminal outcome.

## Rust contract crate

`exi_contract::v1` contains the generated Protobuf types and client/server
traits. The crate also provides:

- `ValidateContract` and validated encode/decode;
- exact-decimal token parsing and encoding;
- local contract-version comparison and feed-version compatibility;
- canonical digest helpers and their domains;
- feed and instrument identity parsing/formatting;
- public-feed admission and venue-parameter helpers;
- descriptor bytes, hashes, and tool versions.

The build pins prost, tonic, and vendored protoc. It generates both client and
server traits without choosing how a process will transport them.

## Python SDK

`python/src/exi/` contains immutable DTOs, enums, async
clients, transport helpers, typed errors, identity helpers, canonical helpers,
descriptor bytes, and version constants. Raw Protobuf modules live under
`src/exi/v1/`.

The generated clients cover every descriptor RPC. They do not compare contract
versions on their own, and a typed operation failure remains a result variant
rather than always becoming an exception. See the [Python SDK guide](../clients/python.md).

## From source to documentation

```text
Cargo.toml [workspace.package] version
    → make codegen → contract-version.txt
Protobuf + generated version copy
    → exi-contract build.rs
        → Rust types, traits, descriptor, and build metadata
    → scripts/generate_exi_python.py
        → Python modules, DTOs, clients, and hashes
    → scripts/generate_exi_docs.py
        → service and schema reference pages
```

Use `make codegen` when the contract or SDK artifacts change. Use `make docs`
to regenerate the untracked descriptor reference and build the site, with
documentation warnings reported as errors.
