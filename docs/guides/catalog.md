# Catalog and public reads

Use CatalogService for instrument filters, venue time, REST budget and bounded
historical pages. Its funding-rate and open-interest reads return the last
values carried by EXI's streams, not fresh venue reads.

## Choose the exact scope

Instrument catalog and historical Kline reads name a venue and market type;
clock and rate-limit reads name their own venue scope. Funding-rate and
open-interest requests instead name a list of exact `InstrumentIdentity`
values. Code and wire use `ETHUSDT`; prose uses `ETH/USDT`.

Take the scope from the consumer's own configuration. For venue reads, EXI
publishes no list of the scopes it serves; a request for one it does not serve
is refused on the call with that reason. Cached supplement queries instead
answer for each requested instrument from the process's observations. Their
`NotObserved` result does not prove EXI can acquire that instrument's feed;
the feed's admission answers that question.

## Read the instrument catalog

`ListCatalog` returns either a `CatalogSnapshot` or a `Problem`. Each record
contains the normalized instrument identity, trading filters, admitted feed
parameters, and observation evidence.

For spot instruments, `spot_commission_assets` names the commission asset for
each order side. Binance, Bybit, MEXC and OKX charge the received asset;
Coinbase charges the quote asset. KuCoin uses the instrument's `feeCurrency`
for both sides when its catalog states one. Kraken and Gate leave the field
absent. These are ordinary commission rules; discount-token payment is not
covered. Fee rates remain a separate account read.

Catalog discovery follows the venue's cursor until the listing ends, without
an internal page ceiling. Each request has a 30-second timeout. A repeated
cursor or an expired request is an upstream failure. Venue REST budgets pace
each request. History reads have no shared page, response-byte or 30-second
deadline cap; they follow native paging until the caller's deadline, or use a
10-second per-request timeout when none is supplied.

If a filter is missing, report it as unavailable for work that needs that
filter. Do not borrow a value from another venue or make up a safe-looking
default. Gate's decimal-sized perpetuals are the current example: the venue
publishes no quantity increment, so public feeds remain addressable while a
read that needs a step, for execution, display, import or replay, is refused.

An explicitly absent native quantity increment stays absent. Contract size and
minimum size do not establish that increment. Provenance retains native symbols,
settlement assets, quantity units and any public-data alias; an alias does not
authorize relabeling another instrument's feed. The catalog also declares
complete native depth separately from finite level counts.

Every futures record states `futures_contract`: whether the contract is linear
or inverse, perpetual or dated, and the canonical asset it settles in. A spot
record never carries it. Read the contract's kind there, not from the venue's
own type string in provenance. A futures row EXI cannot classify from the
venue's stated fields is rejected on its own, like any other unusable row.

## Read public supplements

| RPC | Returns |
| --- | --- |
| `GetFundingRates` | Last streamed funding-rate value per instrument, a problem or `NotObserved` |
| `GetOpenInterest` | Last streamed open-interest value per instrument, a problem or `NotObserved` |
| `GetExchangeTime` | Venue time and local timing evidence |
| `GetRateLimitState` | Current shared venue REST budget |

Funding-rate and open-interest snapshots include EXI's receive time and the
venue's source time when stated. These calls make no venue read and do not
expire the cached value. `NotObserved` means no EXI stream has carried that
instrument's value since this process started; a spot request returns an
unsupported problem. The caller judges age from the timestamps. Keeping a feed
stream demanded is what lets new observations reach this cache.

Support can vary across the venue matrix. An unsupported result means this
adapter does not provide the read; it is not permission for the consumer to
call the venue around EXI.

## Read margin terms and risk tiers

`GetMarginTerms` on ExecutionService reads one futures instrument's current
risk tiers and documented margin method. It asks the venue on every call.
The tier table retains its source endpoint and observation time; each method
fact cites its venue documentation. These are current terms, not historical
terms for an earlier price window.

| Venue | Tier source for `GetMarginTerms` | Scope |
| --- | --- | --- |
| [Binance](../venues/binance.md#private-operations) | Account: signed `GET /fapi/v1/leverageBracket` | USD-M; requires `account_scope` |
| [Bybit](../venues/bybit.md#account-commands-and-histories) | Public: `GET /v5/market/risk-limit` | Linear contracts |
| [MEXC](../venues/mexc.md#order-records-and-contract-sizes) | Public: `GET /api/v1/contract/detail` | USDT contracts; custom or incremental schedules |
| [OKX](../venues/okx.md#public-history) | Public: `GET /api/v5/public/position-tiers` | SWAP instrument family with `tdMode=isolated` |
| [Kraken](../venues/kraken.md#rest-orders-and-account-reads) | Public: `GET /derivatives/api/v3/instruments` | Professional `marginLevels`, not retail or portfolio margin |
| [KuCoin](../venues/kucoin.md#public-history) | Public: `GET /api/v1/contracts/risk-limit/{symbol}` | Classic isolated futures margin |
| [Gate](../venues/gateio.md#instruments-and-quantities) | Public: `GET /api/v4/futures/{settle}/risk_limit_tiers` or `GET /api/v4/delivery/{settle}/risk_limit_tiers` | Catalog-selected perpetual or delivery contract |
| [Coinbase](../venues/coinbase.md#instruments-and-public-acquisition) | Account: `private/get_account_summary` + published standard-margin curve parameters (`standard_margin_formula`) | Linear USDC perpetuals on `cross_sm` accounts; requires `account_scope`; `cross_pm` and untiered contracts refuse |

Public sources need no account scope. `GetRiskTiers` remains available for
those public tables; Binance instead serves the account read
[`GetLeverageBrackets`](execution.md#read-order-and-execution-facts).
Neither read changes account settings.

A tier may use notional bounds or contract-count bounds. Read the stated
unit before comparing exposure with it. Kraken's final tier is open-ended;
it has no finite upper bound. Maximum leverage can be absent, including on
Kraken's schedule and MEXC's incremental schedule. Do not assume every tier
has a notional cap or a maximum leverage. The margin method states how to
treat a missing deduction; `UNPUBLISHED` identifies a method fact the venue
does not state.

Liquidation clearance fees retain their own provenance when available.
Bybit's `not_declared` means no separate clearance fee; Binance and MEXC can
state a rate, and Gate declares its published rate. An absent fee remains
unknown, not zero. Clearance fees are separate from trading commissions.
The generated [ExecutionService reference](../contract/services.md#executionservice)
defines the fields and margin-method values.

## Page through historical Klines

`GetHistoricalKlines` takes one venue, market, symbol, interval, bounded time
window, and page request. The response contains one bounded page and its
continuation. The caller repeats synchronously until the chosen window ends or
a typed terminal result stops it.

MEXC spot accepts at most 500 candles per venue request. EXI bounds both that
request's time window and its limit to 500 candles, then continues at the next
candle open. A larger caller page size still requires multiple pages; it does
not let the continuation skip candles beyond the venue limit. This follows
MEXC's [Kline endpoint limit](https://www.mexc.com/api-docs/spot-v3/market-data-endpoints/klinecandlestick-data).

The reader serves exactly the intervals a venue publishes for the requested
scope, and an interval outside them is refused before the venue is contacted.
MEXC spot admits `1m`, `5m`, `15m`, `30m`, `1h`, `4h`, `1d`, `1w`, and `1M`.
Gate Spot and USDT perpetuals admit `1m`, `5m`, `15m`, `30m`, `1h`, `4h`,
`8h`, and `1d`.

MEXC spot's `8h` stream interval is not admitted because its historical reader
has no counterpart, so no closed `8h` candle can ever be read. Weekly history
is a calendar interval whose alignment belongs to the venue adapter: Binance
and MEXC open on Monday, while Kraken and KuCoin open on Thursday. An admitted
interval that can only ever fail is not a capability.

Some venues serve only their most recent candles. `CatalogSnapshot`
`historical_kline_retention_candles` states how many candles of each interval
the venue's history serves, and is absent when EXI declares no limit. Kraken
spot declares 720, about 12 hours of `1m`. A page that asks for an older open
is refused with the terminal `CAPABILITY` problem 7651
(`HISTORICAL_KLINE_PROBLEM_ID_OUTSIDE_VENUE_RETENTION`): no retry can read it,
so treat the window as a gap the venue cannot fill. The problem also carries
`historical_refusal.reason = OUTSIDE_VENUE_RETENTION` and the first open the
venue still returned. An unsupported Kline scope has no historical refusal.

A page whose returned candles stop short of the window it asked for is
truncated. Its continuation advances only past the candles that came back, so
the unfetched remainder is requested again rather than recorded as absent. A
page that covers its window continues exactly at that window's exclusive end,
and a page that returns nothing is left as an empty page rather than read as a
truncation signal.

EXI does not turn these reads into a durable job queue. A consumer that
imports history owns its own scheduling, retries and storage.

KuCoin spot historical Kline volume and turnover can carry more fractional
places than the instrument's increments, from fills sized in the quote asset.
EXI rounds venue financial values half to even at at most 16 fractional
places on ingress. Native order tick/lot rules remain separate from reporting
executed or resting quantities; an off-grid published value is retained.

Preserve every decimal and source timestamp returned by the page. A successful
page says only that EXI returned that page; it does not prove the venue published
every possible event in the window.

## Page through mark-price and funding history

`GetHistoricalMarkPriceKlines` pages closed mark-price candles the way
`GetHistoricalKlines` pages trade candles: the same interval tokens, page
sizes, venue-clock close boundary and continuation. A candle carries the
venue's open, high, low and close, its open time, and a derived close time,
the next open minus one millisecond. It has no volume. EXI keeps no copy and
reads the venue on every call. Bybit linear serves it from
[`GET /v5/market/mark-price-kline`](https://bybit-exchange.github.io/docs/v5/market/mark-kline).
OKX serves it from
[`GET /api/v5/market/history-mark-price-candles`](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-mark-price-candlesticks-history),
using the catalog's native instrument ID and at most 100 candles per request.
EXI bounds the requested time slice to that cap before fetching, discards
unconfirmed candles, and returns the next slice's open time as the continuation.
Coinbase's global-derivatives gateway serves 5-minute mark-price history only
for a subset of options; every future and perpetual returns an empty list
([official note](https://docs.cdp.coinbase.com/api-reference/market-data/public-get_mark_price_history)).
Its admitted instruments are perpetuals, so Coinbase futures declares no
mark-price candle reader and the call returns the terminal capability problem.

`GetHistoricalFundingRates` reads settled funding rates over a half-open
window. A page lists each settlement time and rate as the venue states them,
oldest first. Its continuation names the part of the window it did not read;
the caller sends it back unchanged. Bybit linear serves it from
[`GET /v5/market/funding/history`](https://bybit-exchange.github.io/docs/v5/market/history-fund-rate),
which answers at most 200 rows, newest first, so a full Bybit page leaves the
window's older part for the next call. A window with no settlement returns an
empty page; it does not state that the venue had no funding interval there.

Binance uses its USD-M settlement endpoint. KuCoin's settlement reader uses
[`GET /api/ua/v2/market/funding-rate-history`](https://www.kucoin.com/docs-new/v2/rest/ua/get-history-funding-rate.md)
with the catalog's native contract symbol. The same normalizer accepts the
retained Classic response shape. Neither current guide publishes a count
parameter or cap; EXI bounds the answer locally and preserves its unread
window. OKX uses
[`GET /api/v5/public/funding-rate-history`](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-funding-rate-history),
at most 400 rows per request. EXI reads `realizedRate`, the settlement value;
`fundingRate` is a prediction. Both venues answer newest first, and EXI returns
each page oldest first with the shared boundary-identity continuation.

OKX documents up to three months of funding history. EXI returns a terminal
capability problem if any part of the requested window precedes that boundary,
computed as three calendar months before the read starts. The problem carries
`historical_refusal.reason = OUTSIDE_VENUE_RETENTION` and that derived
boundary. A consumer can end its backward walk there. An empty old-window response is
not an exhausted list. Responses observed beyond that documented limit promise
no additional retention. Both KuCoin and OKX settlement readers round financial
tokens half to even to at most 16 fractional digits at EXI ingress, including
long fractional tails ([financial representation](../governance.md#facts)).

Coinbase reads the global-derivatives gateway's
[`public/get_funding_rate_history`](https://docs.cdp.coinbase.com/api-reference/market-data/public-get_funding_rate_history)
for one perpetual. The gateway documents no row cap or oldest-history
guarantee, and it omits a row stamped exactly at `start_timestamp` while keeping
one at `end_timestamp`. EXI bounds the page, pages the half-open window locally
and asks from one millisecond before its start.

KuCoin's current UTA route supplies separate mark and index candles. EXI reads
`MARK_PRICE` for the existing mark call and `INDEX_PRICE` for index candles;
it never substitutes one for the other. UTA weeks open on Monday, while the
Classic trade-candle reader keeps Thursday. The
[KuCoin facts](../venues/kucoin.md) describe these calendars, source limits and
private evidence limits.

The exact request and response types are in the generated
[CatalogService reference](../contract/services.md#catalogservice).

## Adopt the additive history reads

CatalogService supports native trade kinds, BBO/mark/index observations, index price
candles, OI/ratio/taker statistics, liquidation orders, continuous candles and
premium-rate candles. An index, currency statistic and contract group has its
own identity. Aggregates remain aggregates, liquidation orders remain orders,
and price candles supply no invented volume. See the generated
[CatalogService reference](../contract/services.md#catalogservice) for the exact
requests and records.

[Binance](../venues/binance.md#public-history) implements its admitted native
trade, index-candle, continuous-candle, premium-rate and statistic sources.
[OKX](../venues/okx.md#public-history) implements its admitted trade, index-candle
and statistics sources. The [Bybit chapter](../venues/bybit.md#public-history)
names its implemented reads, native limits and units. KuCoin implements recent
trades, index observations and candles, premium candles and interval OI; the
[KuCoin chapter](../venues/kucoin.md#public-history) describes its native sources.
Reads without an admitted source return terminal source-mapping problem 7904.
Kraken serves individual trades, recent Spot spreads, futures mark observations
and index candles; its [venue page](../venues/kraken.md#public-history) states
unavailable mappings. Each venue owns its native limits and units.

The shared acquisition serves 1–1,000 records in one published page and follows
each venue's pagination and rate budget within the caller's deadline. Without a
caller deadline, each upstream request retains its 10-second bound. Native
smaller limits still apply. The page bound prices one published page's
response size and latency; venue native maxima differ (300 to 2,000 rows),
and a continuation serves the rest. A page refuses
overflow instead of reporting a trimmed success. A continuation lets
callers page through any volume and binds the original operation, scope,
kind, interval, window, page size, selected credential account and native
starting ID. Inclusive boundaries retain delivered native identities; a
dense page without provable cursor progress refuses with 7902.

`GetRecentDepthCommits` selects a bounded count of complete versioned changes,
with source time absent when unstated. It promises no historical recovery.
`GetRecentIndexPrices` selects only a native one-hour chart; it has no time
window or cursor. MEXC futures implements recent depth commits; Coinbase
global implements recent index observations. Other unsupported scopes return a
typed unavailable result.

`ListCatalogRequest.include_additional_futures_products` defaults to false. Binance selects COIN-M from the same catalog
snapshot while ordinary requests keep their existing USD-M selection. Gate
selects BTC- and USD1-settled perpetuals and dated delivery contracts. Other
unimplemented additional product selections return unavailable. Optional
expiry belongs to catalog provenance. Public products enable no private
execution or live feed.
