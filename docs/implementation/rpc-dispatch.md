# RPC dispatch

`ExiGrpcHandlers` implements the five tonic server traits generated from the
descriptor. The [service reference](../contract/services.md) lists every method;
this page shows what the checked-in server mounts and how a call moves through
the boundary.

## One unary call

```text
tonic request
    → read x-exi-client-id and grpc-timeout metadata
    → validate the request contract
    → call the runtime, or form an explicit unsupported result
    → convert runtime errors to a typed outcome or gRPC status
    → validate the response contract
    → return through tonic
```

For a stream, EXI validates and identifies the opening request before wrapping
the runtime receiver. The stream path validates each item before delivery.

## What production boot mounts

| Service or RPC group | Availability | Current behavior |
| --- | --- | --- |
| `DiscoveryService.GetIdentity` | Mounted | Answers the build identity and contract version |
| `ExecutionService.*` | Mounted | Runs through `ExecutionRuntime`; venue/account/context support appears as typed results |
| `ExecutionService.StreamPrivateEvents` | Mounted | Opens the configured account stream or returns the exact context/account problem |
| Account-configuration RPCs (`GetAccountConfiguration`, `ApplyAccountConfiguration`, and the OKX pair) | Mounted | Use `AdministrationRuntime` for the venues that declare account configuration; the OKX pair serves OKX scopes only |
| `AdministrationService` credential RPCs | Mounted in normal boot | `GetCredentials`, `ValidateCredential`, `ApplyCredential`, and `RetireCredential` use `CredentialAuthority`; see [Venue keys](../operations/configuration.md#venue-keys) |
| `AdministrationService.StreamTransportFacts` | Mounted | Streams the current transport facts and subsequent changes |
| `MarketDataService.StreamMarketData` | Mounted; runtime-dependent | Uses the configured demand manager and market hub; otherwise `UNAVAILABLE` |
| `MarketDataService.StreamBook` | Mounted; runtime-dependent | Uses the configured shared book runtime; otherwise `UNAVAILABLE` |
| `CatalogService.ListCatalog` | Mounted | Reads the catalog registry and can request refresh for the named scope |
| `CatalogService.GetFundingRates`, `GetOpenInterest` | Mounted | Read the last streamed values from `supplement_cache`, or return `NotObserved`; they make no venue read |
| Catalog time, rate, and history | Mounted in normal boot | Use `HistoricalKlineService` and its REST authority; venue support remains a typed result |

`ExiGrpcServer::serve` mounts all five services; availability of their runtime
components is separate from mounting. A call to a venue, market, wallet or
operation EXI does not serve is refused on that call as not declared; there is
no list to read beforehand.

## Handler components

| Field | Job |
| --- | --- |
| `identity` | Build identity and contract-version answer |
| `catalog_registry` | Cached normalized instrument catalogs |
| `supplement_cache` | Last streamed funding-rate and open-interest values, including `NotObserved` |
| `execution` | Commands, account and venue-fact reads, movements, and private stream |
| `administration` | Account configuration and OKX account administration |
| `market_demand` | Per-feed admission and the interest of every open stream and book view |
| `market_hub` | Public live streams and subscriber queues |
| `books` | Shared live books and per-subscriber views |
| `historical_klines` | Bounded history, exchange-time reads, and REST rate state |
| `catalog_refresh` | Demand-triggered catalog discovery |
| `transport_facts` | Current transport facts and their changes |
| `producer` | Runtime producer identity for transport-fact stream items |
| `credentials` | Stored key generations and credential lifecycle commands |
| `measurements` | Consumer request and stream counters rendered by `/metrics` |

Production boot replaces disabled execution and administration placeholders
with configured runtimes. Boot always configures the public market-data fields.

## Client metadata and deadlines

| Metadata | Handling |
| --- | --- |
| `x-exi-client-id` | Parsed into `ExiClient`; missing or invalid data becomes the neutral identity |
| `grpc-timeout` | Converted to an `Instant` deadline for deadline-aware runtimes |

The generated Python transport removes any caller attempt to set
`x-exi-client-id`, supplies its normalized value, and uses `unattributed` when
the input is invalid.

The Python transport sets a 60-second unary deadline. A caller can shorten its
wait with cancellation, for example through `asyncio.timeout`. EXI propagates
the remaining gRPC deadline into historical, risk-tier, Kline and exchange-time
HTTP requests; without a caller deadline, each request uses 10 seconds.
`ReadContext` selects ownership and freshness; it carries no deadline.

## How errors leave the boundary

| Condition | Result |
| --- | --- |
| Invalid request contract | gRPC `INVALID_ARGUMENT` |
| Valid domain failure | Active `Problem` or `OperationFailure` result variant |
| Optional runtime absent and no domain result can be formed | gRPC `UNAVAILABLE` |
| EXI creates a response that fails its own validation | gRPC `INTERNAL`; invalid payload withheld |
| Python gRPC transport failure | `RpcTransportError` |

A successful gRPC response can still contain a typed failure. Consumers need
to inspect both the transport status and the active result variant.
