# Bybit

EXI's declared Bybit values, including endpoints and request weights, are in
`crates/exi-venues/src/venue/bybit/declaration.rs`. Topic mapping is in
`bybit/ws.rs`.

## Instrument catalog

The linear catalog admits perpetuals. Rows whose documented
[`contractType`](https://bybit-exchange.github.io/docs/v5/market/instrument#response-parameters)
is `LinearFutures` are refused as an unsupported market, with the native symbol
in the detail. This is a terminal capability refusal. A retained full linear
catalog contains 40 such dated futures; the EXI suite checks every one and the
870 admitted perpetuals.

Futures `PreLaunch` and `PendingOpen` map to pre-trading, following Bybit's
[status definitions](https://bybit-exchange.github.io/docs/v5/enum#status).
Spot has no stated minimum quantity because Bybit says it no longer checks
`minOrderQty`; its limit and market maxima come from `maxLimitOrderQty` and
`maxMarketOrderQty`. Linear maxima come from `maxOrderQty` and `maxMktOrderQty`;
a missing market maximum stays absent. These fields are defined by Bybit's
[Get Instruments Info](https://bybit-exchange.github.io/docs/v5/market/instrument).

## REST bans

Spot and futures share the `api.bybit.com` REST host. An HTTP 403 whose body
says `access too frequent` is an IP ban, so it stops public and signed REST
requests for both markets. Bybit lifts the ban automatically after at least
ten minutes. EXI keeps that deadline across restarts in `rest-ip-bans.json`
beside its existing rate cache.

A public read's 403 is that ban, and EXI records it for both markets. A rate
refusal (`429`, or retcodes `10006` and `10018`) is the account's UID limit on
one endpoint instead: EXI records it against that endpoint and account, and
leaves the venue-wide and egress-IP budgets, which pace every endpoint of the
origin, untouched.

## WebSocket routes

Bybit serves public market data on several routes and EXI declares two of
them: spot, and the route Bybit lists as "USDT, USDC perpetual & USDT Futures"
([Connect](https://bybit-exchange.github.io/docs/v5/ws/connect)). Bybit serves inverse contracts on a separate `wss://stream.bybit.com/v5/public/inverse` route,
which EXI does not declare.

| Route | URL |
| --- | --- |
| Spot | `wss://stream.bybit.com/v5/public/spot` |
| USDT and USDC perpetual, USDT futures | `wss://stream.bybit.com/v5/public/linear` |

EXI subscribes to these topics:

| EXI family | Topic | Market |
| --- | --- | --- |
| Trade | `publicTrade.{symbol}` | spot, futures |
| BBO | `orderbook.1.{symbol}` | spot |
| BBO, ticker stats | `tickers.{symbol}` | futures for BBO, both markets for stats |
| Depth delta, depth snapshot | `orderbook.{levels}.{symbol}` | spot, futures |
| Mark price, index price, funding rate, open interest | `tickers.{symbol}` | futures |
| Kline | `kline.{interval}.{symbol}` | spot, futures |
| Liquidation | `allLiquidation.{symbol}` | futures |

A subscription is acknowledged with `{"success": true, "op": "subscribe", …}`.
An acknowledgement with a request ID establishes the batch's feed connection statuses; it supplies no market event.

When a failed subscription names topics in `ret_msg`, EXI drops those topics
from the session, reports only their refusal, and subscribes the other topics
in the batch again. Reconnects keep the dropped topics out. Bybit's
[subscription protocol](https://bybit-exchange.github.io/docs/v5/ws/connect#understanding-the-subscription-response)
defines request correlation and acknowledgements; retained live spot and
linear replies to a full subscription batch establish the two topic-naming
refusal forms. The EXI suite checks a ten-topic batch,
its surviving subscription and its reconnect request against those replies.
The live retry acknowledged all nine surviving topics on both routes; spot
delivered eight topics in 30 seconds and linear delivered all nine.

## Connection rules

The spot and linear routes accept permessage-deflate. To the offer
`permessage-deflate; client_max_window_bits` they answered
`permessage-deflate; server_no_context_takeover; client_no_context_takeover` on
2026-11-25 and again on 2026-12-01, so each message, Bybit's and EXI's alike, is
compressed on its own. Every public connection offers the extension.

## Statistics and liquidations

`allLiquidation.{symbol}` pushes every liquidation every 500 ms ([All Liquidation](https://bybit-exchange.github.io/docs/v5/websocket/public/all-liquidation)). Its `S` is
the liquidated position's side: `Buy` means a long is liquidated, so EXI
publishes the liquidation order's side, `Sell`. `p` is the bankruptcy
price and `v` the executed size in the base asset.

Two statistics are polled over REST, once per feed interval (`5m`, `15m`, `30m`,
`1h`, `4h` or `1d`):

| EXI family | Read | Values |
| --- | --- | --- |
| Long/short ratio | `GET /v5/market/account-ratio`, `limit=1` | `buyRatio` and `sellRatio` are the long and short shares of all position holders, as fractions. Bybit states no ratio, so EXI publishes their exact quotient with `ratio_origin` `DERIVED`. |
| Open-interest history | `GET /v5/market/open-interest`, `limit=1`, then `GET /v5/market/mark-price-kline`, `limit=2` | `openInterest` is both sides in the base asset. Bybit states no quote value, so EXI multiplies it by the open of the mark candle that starts at the bucket time, with `open_interest_quote_origin` `DERIVED`. A bucket with no such candle in the answer is refused. |

## The ticker restates only what changed

A `tickers.{symbol}` message carries only changed fields. The spot route
supplies no mark price, index price or funding rate.
`price24hPcnt` is a fractional 24-hour price change: Bybit's documented
`-0.158315` example means `-15.8315%` ([ticker](https://bybit-exchange.github.io/docs/v5/websocket/public/ticker)).

A ticker is not a snapshot, and EXI's BBO is composed across
messages. The rule EXI follows:

- **A composite fact is published only when the connection epoch in progress
  has stated every part of it.** A bid-only message never publishes a BBO.
- **A part the venue stated earlier in the same epoch is carried** into the
  composite, with the message that states the rest.
- **A connection change discards every carried part.** Nothing stated before a
  reconnect is part of any fact published after it.
- **A family the message does not state is not published at all.** A ticker
  that carries no mark price publishes no mark-price event; the absent value
  is never reported as zero, empty, or a value from an earlier message.

This is the market-data form of [the value rule](../governance.md#facts): EXI
reports the venue's value exactly, an exact derivation, or a typed absence, and
never a default, a guess, or an older value as a newer one.

### What the retained capture shows

Replayed through the venue decoder, the retained futures capture shows the rule.
The full message publishes one BBO plus mark price, index price, funding rate,
open interest and ticker stats. Each single-sided message publishes one BBO whose
changed side is the message's and whose other side is the previous message's, and
publishes no mark-price, index-price, funding-rate, open-interest or stats event.
A single-sided message decoded at the start of a new connection epoch publishes
nothing, and so does one decoded on a decoder that has never seen a full one.

The capture is a retained Bybit futures public feed: its frames and manifest.
The [test suite](../operations/test-suite.md)'s decode tier holds three parts of the rule above against these bytes: no value is reported
that the connection epoch did not state, in this message or an earlier one;
every topic the capture carries publishes something; and no published BBO is
crossed, which is what catches a swapped side. The carry itself — that a
single-sided message completes a BBO from the epoch's earlier messages — is not
judged by the suite.

## Kline and trade messages carry lists

One `kline.{interval}.{symbol}` message may carry several candles and one
`publicTrade.{symbol}` message carries a list of trades: the retained capture's
trade messages yielded up to eleven trades each. Neither message maps to
exactly one contract event.

## Internal transfer history

`GetTransfer` reads one internal transfer by the venue's transfer id from
`GET /v5/asset/transfer/query-inter-transfer-list`, weight 1, with the `transferId` filter ([Get Internal Transfer Records](https://bybit-exchange.github.io/docs/v5/asset/transfer/inter-transfer-list)). The venue answers
a list, so EXI accepts only the row that names the requested id. A row's
`fromAccountType` and `toAccountType` are the venue's account types: `UNIFIED` reads back as
the unified wallet, `FUND` as the funding wallet and `SPOT` as the spot
wallet. Another account type is refused rather than mapped, because EXI cannot
address it. A status of `SUCCESS`, `PENDING` or `FAILED` is reported;
another value is no status.

## Unified account wallets

Bybit serves Spot and linear derivatives from one Unified Trading Account. Its
wallet endpoint accepts `accountType=UNIFIED`; Bybit says there is no separate
Spot wallet. Its REST
[wallet balance](https://bybit-exchange.github.io/docs/v5/account/wallet-balance)
and private [wallet stream](https://bybit-exchange.github.io/docs/v5/websocket/private/wallet)
both state each coin's `walletBalance`, `equity`, `borrowAmount`,
`unrealisedPnl`, `locked`, `accruedInterest` and `spotBorrow` in the unified
row, and one decoder reads that row for both. The wallet stream sends no
snapshot when the subscription succeeds, so the REST correction seeds the
picture; each wallet event then updates the values it states, a coin it names
for the first time included, and each value keeps the time of the event that
stated it.

How EXI answers the Spot and Futures wallet scopes from that one picture is
stated in governance § [Venues and shape](../governance.md#venues-and-shape).
The positions of a Unified or Futures read come from `GET /v5/position/list`,
together with the position rows that read refused, each naming the instrument
its row states. A coin row that states no `locked` is answered without one.

`walletBalance` is gross of `spotBorrow`: Bybit states a coin's equity as
`walletBalance - spotBorrow + unrealisedPnl` plus its option value. Bybit
documents `locked` on every row. The
[test suite](../operations/test-suite.md#documented-private-wallet-reads) states
what the EXI suite judges here.

## Next borrow rate

Bybit states an hourly borrow rate per VIP tier ([Get VIP Margin Data](https://bybit-exchange.github.io/docs/v5/spot-margin-uta/vip-margin)) and per borrow
record in its borrow history, and never for one account's next borrowing, so
`GetNextBorrowRate` answers a typed refusal naming the rate the venue does not state.
`GetBorrowInterest` reports the rate the venue stated on each record.

## Public history

History RPCs use the configured REST base and shared
[history acquisition bounds](../guides/catalog.md#adopt-the-additive-history-reads).
Financial values pass through the shared 16-place,
half-even decimal parser.

| RPC | Native source and meaning | Bound |
| --- | --- | --- |
| `GetHistoricalTrades` | `recent-trade`, spot or linear. Individual and block trades retain their native execution IDs and base-asset quantities. | 60 spot or 1,000 linear observations. No native time/ID cursor. A start before the observed recent set is unavailable; a dense window exceeding the requested page size refuses. |
| `GetHistoricalIndexPriceKlines` | `index-price-kline`, linear. Catalog facts prove the native symbol and quote asset. | At most 1,000 candles. Closed candles only; no invented volume. |
| `GetHistoricalRateKlines` | `premium-index-price-kline`, linear perpetuals. OHLC economic rates, separate from price candles and settled funding. | At most 1,000 candles. Closed candles only. |
| `GetHistoricalOpenInterest` | `open-interest`, one linear instrument and interval. `openInterest` is both sides in the catalog's base asset. When stated, `additional_values[0]` is the native `singleOpenInterest`, in the same unit. | At most 200 rows; windows before the instrument launch refuse. |
| `GetHistoricalLongShortRatios` | `account-ratio`, USDT linear accounts. Native long/short fractions describe all position holders; their checked quotient is rounded by the shared decimal parser. | At most 500 rows. The source's earliest start is 2020-07-20 UTC, also bounded by the instrument launch. A zero short fraction yields a visible row refusal. |

Ordinary closed Klines, mark-price candles and settled funding history retain
their existing readers. Index and premium-index candles use the same interval
boundary arithmetic, including calendar months and Monday-based weeks.
Statistics accept `5m`, `15m`, `30m`, `1h`, `4h` and `1d`. Continuations bind the
original query, narrow the remaining half-open window and keep delivered
identities at an inclusive boundary. Repeated cursors or a page with no new
identity refuse. Empty results establish only the queried observation, not
complete market history.

Bybit has no admitted historical source for BBO, depth snapshots/deltas,
point mark/index prices, top-trader ratios, taker volumes, liquidations or
ticker statistics. Current snapshots and Bybit's portal files do not
replace those sources. Inverse and options products are outside the existing
Bybit catalog lanes.

## Account commands and histories

`GetMarginTerms` and `GetRiskTiers` read linear tiers from public
`GET /v5/market/risk-limit`, without an account scope. Margin terms also
include Bybit's documented method; see
[margin terms and risk tiers](../guides/catalog.md#read-margin-terms-and-risk-tiers).
`GetExecutionConstraints` reports 500 live orders per futures symbol. Spot's
500-order allowance is shared across all symbols in the account.

EXI sends every Bybit order command over REST. Private WebSockets carry
account events. Native REST commands use the existing signing,
transport containment, timestamp repair and request accounting. A batch is
one native submission, limited to ten spot or twenty linear orders, with a
separate result for every client item. A lost or undecodable leg returns its
observed transport phase. Placement/amend acknowledgements state no fill or
order state. Cancellation needs a terminal identity read. Requested readbacks
and returned order facts reuse the existing recording path.

Spot cross-margin `MARGIN_BUY` sends `isLeverage=1`, Bybit's documented
[borrowing flag](https://bybit-exchange.github.io/docs/v5/order/create-order#request-parameters).
Spot reduce-only is refused on every wallet. `AUTO_REPAY` and
`AUTO_BORROW_REPAY` are refused because the order API has no per-order
repayment instruction. Single orders, native batch legs and conditional order
legs use the same builder. The EXI suite checks request construction and local
refusal, not borrowing effects.

| Operation | Native route | Evidence limit |
| --- | --- | --- |
| Amend and native place/amend/cancel batches | `order/amend`, `order/create-batch`, `order/amend-batch`, `order/cancel-batch` | Static request/response and cap review; authentication, correlated acceptance, readback and recording effects remain unverified. |
| Price-trigger placement; conditional trigger/price/quantity amendment and cancellation | `order/create`, `order/amend`, `order/cancel` | One fixed order leg on linear futures. A trigger edit reads the exact native identity and preserves its comparator; comparator-changing edits, spot comparator selection, linked groups and position-sized `position/trading-stop` forms refuse because they cannot preserve the selected specification. Venue trigger effects remain unverified. |
| Order and conditional history | `order/history`, with `StopOrder` for conditional reads | One instrument, at most 50 rows and seven days per request. Bybit's canceled/rejected/deactivated history is recent, and orders beyond seven days require fills. Spot market order quantities keep the stated `baseCoin`/`quoteCoin` unit; missing units refuse the row. Source retention is not a completeness promise. Private history has no credentialed verification here. |
| Closed-position history | `position/closed-pnl` | One linear instrument, at most 100 rows and seven days. Native closure quantity, prices and PnL retain catalog units and settlement asset. The exact sum of stated open/close fees is exposed only when both are present. Economic effects remain unverified. |
| Account ledger | `account/transaction-log`, `asset/fundinghistory` | UNIFIED: at most 50 rows and seven days, with optional instrument/type filters. FUND: at most 100 rows and seven days, with second-resolution times, native ID and signed direction/amount. UNIFIED publishes two years of availability; FUND states no oldest boundary. An empty page proves only the queried observation. UNIFIED `change` is the native signed currency movement, not a manufactured fill or funding event. |
| Internal transfer history and limits | `asset/transfer/query-inter-transfer-list`, `asset/transfer/query-account-coin-balance` | Same UID and distinct `UNIFIED`/`FUND` account types only. History uses at most 50 rows and seven days; limits expose stated `transferBalance`, with unstated bounds absent. Transfers and available amounts remain unverified. |
| Passive deposit and withdrawal history | `asset/deposit/query-record`, `asset/deposit/query-internal-record`, `asset/withdraw/query-record` | An omitted kind selects deposits and withdrawals; every selected asset is queried. Each source/asset follows native cursors in pages of at most 50 rows up to the requested limit, with no combined-list refusal. Off-chain deposit times retain the venue's seconds unit. Recent source windows only. Status text is retained when no typed mapping is established. Authentication, permissions and money movements remain unverified. |
| Key information | `user/query-api` | Active key only, with native permissions/status/expiry and internal key ID; no key material. Permission observations remain unverified. |
| Sub-account inventory | `user/submembers` | Every request uses the paginated route, with native pages of at most 100 rows and a continuation until the source ends. A larger requested page size still returns a native page and its continuation. Master-key permissions and large-account entitlement remain unverified. Inventory creates no served account or management permission. |

Funding income reads the [UTA transaction log](https://bybit-exchange.github.io/docs/v5/account/transaction-log)
with `accountType=UNIFIED`, `category=linear`, `type=SETTLEMENT` and the
instrument catalog's `settleCoin` as `currency`. Each request uses `limit=50`;
longer time ranges run as consecutive windows of at most seven days, following
every native cursor. Bybit states `"nextPageCursor": null` on an empty
transaction-log page; EXI's Bybit readers treat `null` like an empty cursor, as
the last page. Income is the signed `funding` field, including for USDC
settlements whose `cashFlow` also carries session PnL. A retained Bybit
documentation example of a funding entry supplies the EXI suite's decoder
evidence. Credentialed history and account effects remain unverified.

Account histories require explicit `whole_account`. Namespace-scoped history reads
are not admitted. Conditional history/status records leave specifications
absent when the venue row cannot reconstruct the exact original order leg and
its request context. Triggered and active/filled history and private-event
records, and `Cancelled` rows with positive `cumExecQty`, return the venue's stated
`orderId` and optional `orderLinkId` as child order identities. History and
private-event records retain the conditional order's `orderLinkId` as `parent_client_conditional_id`;
command acknowledgements retain it when the venue returns it. The shared
private-event rule uses that parent for namespace attribution. Private events
keep their client selector, and child references retain the native ID.
Cross-account movement, address creation, withdrawal submission/cancellation,
key/sub-account management, earn, collateral-loan and conversion products
remain unsupported. Existing admitted margin borrow/repay, fee and
account-configuration operations stay on their existing paths. Unselected
controls are not repurposed as leverage or margin actions.

Account configuration reads the native unified margin mode and instrument
position/leverage facts. Its commands set explicit long/short leverage,
account-wide cross/isolated margin mode or instrument-scoped one-way/hedge
position mode. Their venue acceptance and resulting settings remain unverified.

The [funding-wallet history](https://bybit-exchange.github.io/docs/v5/asset/fund-history)
states its ID, currency, amount, direction and Unix-second time. It adds no loan
or conversion product operation.

The existing private order source also emits conditional-order records to
consumers that explicitly request `AdditionalPrivateEventKind::ConditionalOrder`.
An unchanged subscription keeps its existing vocabulary. Categorized spot and
linear order/execution messages and linear position messages use the same
decoders. Bybit supplies no admitted ledger or position-history WS source, so
those additional kinds refuse. EXI uses the full `execution` topic; the
[fast topic](https://bybit-exchange.github.io/docs/v5/websocket/private/fast-execution)
omits fee economics and cannot replace it. Private authentication, event
admission, reconnect, repair and all account effects remain unverified.

REST execution history and the private execution stream use one
[`execType`](https://bybit-exchange.github.io/docs/v5/enum#exectype) rule:
`Trade`, `BlockTrade`, `BustTrade` and `AdlTrade` are fills. Every other type
is a native execution entry, retaining its kind, identity, time and stated
amounts without assigning ordinary-fill economics. REST pagination retains
those entries alongside fills. Bybit's REST and stream documentation examples
of executions, retained, supply the EXI suite's inputs; type substitutions are schema controls, not observed account events.

Execution history accepts either the exchange order ID (`orderId`) or client
order ID (`orderLinkId`). Each native page requests at most the venue's
[100-row maximum](https://bybit-exchange.github.io/docs/v5/order/execution), and
reads follow the returned cursor. When both IDs are supplied, Bybit gives
`orderId` priority.

The shared execution endpoint serves two years of trade history, so a fills
recovery whose window starts earlier reads from that boundary and reports the
typed refusal naming the first instant the venue still serves. Both spot and
linear reads use the endpoint.

Bybit defines [`Triggered`](https://bybit-exchange.github.io/docs/v5/enum#orderstatus)
as the conditional order's transition from `Untriggered` to `New`. EXI reports
that order as `LIVE`, retaining `Triggered` in `venue_status`, because it can
still execute. The private stream also retains its conditional-order record
and child identity. Documentation-shaped EXI suite cases judge this mapping
and execution request parameters; live trigger delivery and filtered history
still require a venue key.

## Order rows

The open-order read sends no `orderFilter`, so Bybit returns every kind of
order, conditional and TP/SL orders included. Order reads, open-order reads,
order history and command readbacks read each row by one rule. A row's
`orderType` is its order type; on a conditional or TP/SL row it is the type of
the order Bybit places once the trigger fires
([open orders](https://bybit-exchange.github.io/docs/v5/order/open-order#response-parameters)).
A `Limit` row carries its `price` and `timeInForce`. A `Limit` row with
`timeInForce` `RPI` (retail price improvement, a post-only order excluded from
Open-API matching) decodes as `ORDER_EXECUTION_CONSTRAINT_RPI`, kept distinct
from `ORDER_EXECUTION_CONSTRAINT_POST_ONLY`
([time in force](https://bybit-exchange.github.io/docs/v5/enum#timeinforce)).
A `Market` row carries neither: Bybit matches a market order as an IOC limit
order at a protection price and states both on the row
([place order](https://bybit-exchange.github.io/docs/v5/order/create-order#request-parameters)).
Until it triggers, a conditional or TP/SL order is held under its own IDs with
status `Untriggered`, and EXI reports it live with that venue status. The order
record has no trigger field, so `triggerPrice`, `stopOrderType` and the TP/SL
prices are not carried.

`orderLinkId` is optional when an order is placed, and Bybit states it empty for
an order placed without one, such as from its app. EXI names that order by its
`orderId` alone, with no client order ID, on every read and on the private order
stream, and its namespace is `foreign`.

## Verification limits

The [test suite](../operations/test-suite.md) judges public history readers
against retained replies. Index and premium-index candles carry a derived
close time; open-interest and long/short-ratio pages return oldest first.
Older retention, full historical coverage and live transport behavior remain
outside that offline judgment. Private authentication and economic effects
require credentialed verification.
