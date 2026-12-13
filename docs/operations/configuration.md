# Configuration

EXI reads environment variables only for things the process needs at boot:
listener placement, the Postgres connection, logging, the state directory, its
share of each venue's REST limits, and where it sends CPU
profiles. Venue keys live in EXI's own store, and trading policy belongs
elsewhere.

## Process settings

| Name | Default when absent | Read by | Purpose |
| --- | --- | --- | --- |
| `EXI_SERVICE_BIND` | `127.0.0.1:50051` | `service.rs` | Private gRPC listener |
| `EXI_STATE_ROOT` | The OS temporary directory plus `exi-state` | `boot.rs` | Directory of `rest-rate-cache.json`, the REST usage cache, and `private-overflow.json`, the private sources' overflow evidence |
| `EXI_MEASUREMENT_BIND` | The service IP on port `9305` | `boot.rs` | Measurement listener; two EXIs on one host need different ports |
| `EXI_SOURCE_SHA_FILE` | No bundle stamp selected | `identity.rs` | File containing the bundle source commit; native service units set it |
| `RUST_LOG` | `info` | `main.rs` | Initial tracing filter |
| `DATABASE_URL` | No durable fact or key store; public paths only | `fact_store.rs`, used by `boot.rs` | Postgres connection for durable venue facts and stored keys; EXI creates and migrates its `exi` schema there |
| `EXI_REST_IP_SHARE_DIVISOR` | `1`, the whole per-IP limit | `boot.rs` | This EXI budgets one over this number of each venue's per-IP REST limit ([history weight share](#history-weight-share)) |
| `EXI_TRADING_HEADROOM_DIVISOR` | `4`, a quarter | `boot.rs` | One over this number is kept for trading in each of the three trading reserves below |
| `EXI_PYROSCOPE_URL` | No CPU profiling; an empty value means the same | `main.rs` | Pyroscope receiver EXI sends its CPU profiles to, an http or https URL |

EXI brings the `exi` schema to its own version on its first store connection,
creating it on a new database
([schema migrations](../implementation/runtime.md#schema-migrations)). The
role in `DATABASE_URL` therefore needs `CREATE` on that schema, and on the
database when the schema does not exist yet.

The listener address must pass the private-address check. A production
deployment points the state root at a persistent directory, so a restart within
the same minute keeps the usage each venue last reported, and a restart keeps
the private sources' overflow evidence. The temporary default is for local
work.

Each divisor must be a positive integer, and a non-empty `EXI_PYROSCOPE_URL`
an http or https URL with a host. Any other value, an empty divisor included,
stops EXI at boot with an error that names the setting, before it binds a
listener; a rejected profiler URL is reported without its value, which may
carry credentials. A capture example requires `EXI_REST_IP_SHARE_DIVISOR` to
be set rather than taking EXI's default of 1, because a capture run beside the
running EXIs would otherwise spend the whole per-IP limit; `corpora/README.md`
owns the capture format.

`EXI_TRADING_HEADROOM_DIVISOR` sizes three trading reserves, each its budget
or queue divided by the setting:

- the part of the per-IP share that history may not spend, kept for trading
  and account requests ([history weight share](#history-weight-share));
- the part of each venue, IP and public endpoint REST budget, after the safety
  reservations, that ordinary work may not spend while the venue has trading
  demand;
- the part of each acquisition lane's command and event queues that ordinary
  frames may not take while the venue has trading demand
  ([lanes](../implementation/streams.md#one-lane-per-venue)).

At 1, each reserve is the whole budget or queue: history gets nothing at all,
and ordinary demand gets nothing while the venue has trading demand. EXI
accepts that value.

`ExiServiceEndpointConfig::from_settings` rejects duplicate or unknown keys in
an explicit settings map. `from_env` reads only the listener variable and
ignores unrelated process variables.

## Venue keys

EXI keeps each account's key in `exi.venue_credentials` in the trading Postgres
database. It reads no key from its
environment. At boot it loads every account's active key before serving; when the
store cannot be read, EXI serves no account until a supervised load succeeds.
An EXI started without `DATABASE_URL` has no store and so no key: it serves the
public paths only, and loads and retries nothing.

An operator tool adds, rotates and retires keys through `AdministrationService`:

- `ValidateCredential` signs a read with the key and returns what the venue
  says about it: the venue's own id for the key's account, its permission
  names, and the expiry, IP restriction and withdrawal permission when the
  venue states them. Nothing is stored. Where the operator types the account
  UID (OKX, KuCoin), a key the venue states for another account is refused.
- `ApplyCredential` reads the key again, stores it as the venue's next
  generation, and replaces that account's runtime without restarting
  EXI. Calls already running finish on the old key; that account's private
  sources stop and restart on the new one. When the current key's venue
  account is known, a key the venue states for another account, or for no
  account, is refused.
- `RetireCredential` retires one exact active generation. The other accounts
  on that venue remain served.
- `GetCredentials` lists each venue's key form and every generation.

A retired generation keeps its record without key material. No RPC returns key
material; a generation carries a hint of the key's first and last four
characters.

Each venue's form lists the fields its key is made of, and every listed field
is required:

| Venue | Fields |
| --- | --- |
| Binance, Bybit, MEXC, Gate | API key, API secret |
| Coinbase | CDP key identifier, ES256 P-256 PEM private key |
| OKX | API key, API secret, passphrase, account UID |
| KuCoin | API key, API secret, passphrase, account UID |
| Kraken | API key, API secret, futures API key, futures API secret |

The OKX account UID is the UID OKX returns for the key's account; it is not
derived from a symbol or label. Kraken Spot and Derivatives use different keys,
and a Kraken key needs both pairs.

The venue's account id comes from the key read: Binance's spot account `uid`,
Bybit's `userID`, OKX's and KuCoin's `uid`, MEXC's `/api/v3/uid`, and Kraken's
`iban` from its key information. A venue that states none leaves it absent.

One EXI serves several accounts at a venue. A credential
request may name its stable EXI UID separately from the key form's native UID;
an empty UID keeps the venue's one account, named by the key form's UID or
`main-account`. Private calls and streams name a configured identity, or leave
the UID empty while the venue serves one account; an unconfigured UID is
refused. Existing `main-account` and native-UID identities remain unchanged. A
label, namespace or symbol never selects an account.

Adding an account preserves the existing account's key and financial rows.
Rotation must prove the same native account where it is recorded; retirement
does not free an identity to name a different venue account. The operator view
selects an account row and shows only that account's generations and private
sources. Public acquisition and actual origin limits remain shared.

## Compiled HTTP defaults

| Setting | Default |
| --- | ---: |
| Spot/Futures receive window | 5,000 ms |
| Request timeout | 10,000 ms |
| Connect timeout | 5,000 ms |
| Maximum idle connections per host | 4 |
| Pool idle timeout | 90,000 ms |
| TCP keepalive | 30,000 ms |

Normal environment variables do not change venue URLs or these values. Each
adapter compiles its default REST and public/business/private WebSocket rails.

## History weight share

Each EXI budgets a share of every venue's declared REST capacity: the capacity
divided by `EXI_REST_IP_SHARE_DIVISOR`. It keeps that share divided by
`EXI_TRADING_HEADROOM_DIVISOR` for trading and account work, and history may
spend the rest. The venue declarations retain the full venue limits. Trading
and account requests still go through and count toward the share's total.

| Divisors | Binance USD-M, 2,400 weight per minute | Binance funding history, 500 requests per five minutes |
| --- | --- | --- |
| Unset, so 1 and 4 | History stops when the process's attempts reach 1,800 | 125 kept, 375 available to history |
| 3 and 4, for three EXIs behind one egress address | A share of 800; history stops at 600 | A share of 166, with 41 kept and 125 available to history |

The share is process-local, not coordination between hosts. When several EXIs
send from one egress address, each sets the share divisor to their count, so
that their history together stays inside the venue's per-IP limit. A history
caller's client ID and demand class do not change its share. The scheduler
waits for a refill only when it fits the existing call deadline; without a
deadline the candle path returns postponement immediately.
The additive history readers retain their existing acquisition deadline. The
[governance rule](../governance.md#commands) owns the distinction between EXI
postponement and a venue refusal.

## Controlled-origin mode

`--controlled-origin <path>` is a local verification tool. It loads one JSON
document at boot and replaces every venue endpoint with an explicit loopback
rail.

The document must contain one object per concrete `ExiVenue` in the contract,
keyed by its uppercase label: currently `BINANCE`, `BYBIT`, `MEXC`,
`OKX`, `KRAKEN`, `KUCOIN`, `COINBASE`, and `GATEIO`. Every object must carry
all required endpoint fields. Missing or extra venue keys or endpoint fields fail.

Every URL needs loopback host, explicit port, the expected HTTP/WebSocket
scheme, and no username, password, query, or fragment. This mode is not a
general production endpoint override.

## Command-line flags

| Flag | Effect |
| --- | --- |
| `--controlled-origin <path>` | Load one complete loopback endpoint document |
| `--succession-plan <path>` | Start as the successor of the EXI the plan names, when the file exists |

Unknown, duplicate, or malformed arguments fail before runtime construction.
Each flag takes one path and may appear once.

## Rollout handshake plan

A deployment that replaces EXI without a capture gap writes a plan for the new
process and passes its path with `--succession-plan`:

```json
{"predecessor_endpoint": "http://127.0.0.1:50051"}
```

An absent file is an ordinary start, so the same flag can stay on a canonical
service unit's command. A present file must be valid JSON with exactly that
field and a valid endpoint, or EXI does not start. The successor relays each
demanded feed from the predecessor and hands it over when the predecessor's
stream ends ([streaming contract](../contract/streaming.md#a-successor-continues-its-predecessors-feeds)).
The deployment stops the predecessor once the successor's
[readiness gate](../implementation/streams.md#rollout-handshake) passes.

A successor that cannot connect to its predecessor treats it as gone and serves
its own feeds. One that connects but is refused, or gets no admission within
five seconds, refuses the consumer's stream rather than serve a consumer that
may still read the predecessor. A successor still relaying refuses to be relayed
itself, so a plan naming the process's own address fails visibly. Remove the
plan once the predecessor is gone; a later restart is then an ordinary start.

Both processes share the host-local REST usage cache directory. Each writes the REST usage
cache through a temporary file of its own, so neither can rename the other's
partial bytes.

## Where state lives

| Data | Location | Lifetime |
| --- | --- | --- |
| Durable venue facts (orders, executions, movements) | `exi` tables in the trading Postgres database | Durable; `DATABASE_URL` is the bootstrap rail |
| Venue keys and their generations | `exi.venue_credentials` | Durable; a retired generation keeps no key material |
| Applied schema migrations | `exi.schema_version` | Durable; one row per version EXI applied |
| Registered namespaces | `exi.namespace_prefixes`, and process memory | Durable; one row per venue and prefix, deleted when its namespace removes it |
| REST usage cache | `rest-rate-cache.json` under `EXI_STATE_ROOT` | Disposable; rewritten as venues report usage and flushed on graceful shutdown; only the current minute is read back |
| Private overflow evidence | `private-overflow.json` under `EXI_STATE_ROOT` | Durable; each instrument with a fill or native execution entry a private source did not record, past its queue or still in it when the source stopped, until a correction reads it or the flush writes its last queued fact ([private path](../implementation/streams.md#private-path)); a file EXI cannot read whole, or of another format version, stops EXI at boot ([recovery](health.md#private-overflow-evidence)) |
| Catalog copy | Process memory | Read from the venue at boot, on a lookup miss and every six hours |
| Historical Kline response cache | Process memory | Bounded and non-durable |
| Subscriber queues | Process memory | Bounded live delivery buffers; no replay |
| Current private account projection | Process memory | Rebuilt from authenticated snapshots and events after startup |

The caches are not monetary records or a market-data archive.

Host env files hold the bootstrap database credential, and `exi.venue_credentials`
holds venue keys. Never copy either into docs, logs, release manifests, or
generated site files.
