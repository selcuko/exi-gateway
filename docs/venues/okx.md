# OKX

EXI's declared OKX values, including endpoints and request weights, are in
`crates/exi-venues/src/venue/okx/declaration.rs`.

## Client order ids

EXI reports every order and fill OKX states, whatever its `clOrdId`. The ID
belongs to the namespace that registered a prefix it starts with on OKX. OKX
accepts only letters and digits in `clOrdId`, so a prefix with any other
character, such as a hyphen, is refused at registration. An ID under no
registered prefix is foreign, and so is an order placed without one, such as
from OKX's app, for which OKX states an empty `clOrdId`.

The account-wide open-order read omits `instType`, so OKX returns the orders of
every product. A row of a product EXI does not declare, such as a margin or
option order, is refused with its `instType`. A read that names an instrument
applies the same check: a row whose `instId` matches but whose `instType` names
another product, such as a `MARGIN` order on the Spot pair `ETH-USDT`, is
refused with its `instType` instead of being reported as the requested
instrument.

OKX documents `tgtCcy` for Spot market orders only, and sizes such an order in
the unit it names. EXI reports the `sz` of a `quote_ccy` order as a quote
quantity and that of a `base_ccy` order as a base quantity. A row that omits
`tgtCcy`, or states it empty, takes OKX's documented default for the
[place-order request](https://www.okx.com/docs-v5/en/#order-book-trading-trade-post-place-order):
a buy is sized in quote currency and a sell in base currency. OKX states a
Spot market order's filled quantity in base units whatever its `tgtCcy`, so
EXI reads `fillSz` and `accFillSz` that way. Every other order's `sz` is in base
units on Spot and in contracts on swaps, and EXI does not read its `tgtCcy`.
EXI sends `tgtCcy=base_ccy` with every Spot market order it places, including a
conditional order's market leg.

An OCO's legs share one `trade/order-algo` body, so they must agree on every
setting either leg states; a setting only one leg states refuses the pair. A
Spot market leg's `tgtCcy` is the exception: it sets the body's unit and does
not refuse the pair, whichever leg comes first.

A row of the `orders` channel states an order and, when it executed, a fill.
A row whose order EXI cannot express, such as a Spot market order whose
`tgtCcy` names a unit EXI does not read, still reports its fill, and the order
is refused beside it. A row in hedge mode (`posSide` `long` or `short`) is
refused whole.
Neither `orders` nor REST `fills-history` populates `position_side` on
`FillRecord` directly (one-way swap fills are attributed from a stored order
when the publisher has one). A fill's commission is reported as `fillFee`
states it:
a zero commission or a maker rebate keeps its stated `fillFeeCcy`, with the
commission zero and the rebate carried beside its asset.

## Public instrument catalog

The catalog reads [Get instruments](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-instruments)
and admits USDT-quoted spot rows and linear USDT swaps. A row of another
instrument type is outside the requested scope and is omitted. A Spot row is
omitted before rejection only when `state == "preopen"` and both `baseCcy` and
`quoteCcy` are empty; every other Spot row reaches normal admission or
rejection. OKX documents `preopen` rows as products that have not reached
trading start and recommends checking for `live` before placing orders. The
retained `LIT-EUR` pre-open row has no instrument currencies yet, so it is not
a catalog instrument.

OKX's `maxMktSz` is a contract count for swaps but a USDT amount for spot;
EXI therefore leaves the spot market-order maximum absent because the contract
has no quote-amount maximum field. An instrument whose state is `post_only`
remains trading with `restrictions.post_only = true`; OKX says only post-only
orders are accepted while existing post-only orders may be amended or
cancelled.

## Public history

The history reads use the configured REST rail, charging every upstream request
to the shared rate budget. They follow the caller's deadline, or the 10-second
per-request bound when the caller supplies none. Native caps still apply. A
continuation binds the original scope, kind, interval, window and page size.
Exhausting a query does not establish complete history.

| Read | Native source and limits | Returned facts |
| --- | --- | --- |
| Trades | `market/history-trades`, 100 rows, three calendar months | Individual trade ID, time, taker side, price and native quantity. Spot quantities use the base asset; swap quantities remain contracts. Time starts the query and trade IDs continue it, preserving trades at the same millisecond. |
| Index candles | `market/history-index-candles`, 100 rows, recent years with no stated oldest date | Closed OHLC candles only (`confirm=1`), without volume. Lowercase fixed-period aliases use UTC; native `6H`, `12H`, `1D`, `1W` and `1M` keep UTC+8 openings. Explicit `utc` tokens retain UTC openings. |
| Instrument OI | `rubik/stat/contracts/open-interest-history`, 100 rows, latest 1,440 observations | Contracts, crypto quantity and the separately stated USD value. |
| Instrument account ratio | `rubik/stat/contracts/long-short-account-ratio-contract`, 100 rows, latest 1,440 observations | The native account ratio; no derived long/short percentages. |
| Top-trader ratios | `rubik/stat/contracts/long-short-{account,position}-ratio-contract-top-trader`, 100 rows, latest 1,440 observations | Separate account and position kinds, with the stated top 5% population by open position value. |
| Instrument taker volume | `rubik/stat/taker-volume-contract`, 100 rows, latest 1,440 observations | Separate sell and buy volumes, requested in contracts. |
| Currency statistics | `rubik/stat/contracts/open-interest-volume`, `contracts/long-short-account-ratio`, `margin/loan-ratio` | Currency-wide USD OI, account ratio or margin-loan ratio. Native periods are `5m`, `1H`, `1D`, with respective two-, 30- and 180-day limits. No executable pair is assigned. |

Instrument statistics also retain their documented 2024 start limits. Native
period text is returned with statistics, including its calendar basis.
Currency queries bound their number of buckets locally because those routes
have no count parameter. Their native `begin` and `end` are inclusive; EXI
serves the requested half-open window.

The official [funding-rate history](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-funding-rate-history)
serves up to three months. Funding history refuses an older window with
`OUTSIDE_VENUE_RETENTION` and the derived first retained instant.

The live trade feeds subscribe to OKX's `trades-all` channel on the business
WebSocket route and tag each event with `SOURCE_CHANNEL_OKX_TRADES`. Unlike
aggregated trade streams such as Binance's `@aggTrade`, `trades-all` delivers
individual trades (one record per trade).

The live candle feeds use OKX's UTC channels for every admitted interval of six
hours or longer: `candle6Hutc`, `candle12Hutc` and `candle1Dutc`. OKX lists the
`utc` channel names separately from the UTC+8 channels in its [WebSocket
candlesticks documentation](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-candlesticks-channel).

OKX book streams carry `seqId` and `prevSeqId`; a broken chain is recovered by
resubscribing the affected `books` topic, which gives the topic a fresh
snapshot without reconnecting the other public feeds. OKX's current [order
book channel documentation](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel)
marks the checksum field as deprecated and fixed at `0`, so EXI uses the
sequence fields already decoded by the adapter.

`GetMarginTerms` and `GetRiskTiers` read public
`GET /api/v5/public/position-tiers` with `instType=SWAP`, `tdMode=isolated`
and the instrument family. Bounds are contract counts. Margin terms describe
the isolated method selected by this read, not the account's current margin
mode. OKX documents this endpoint at [10 requests per 2 seconds](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-position-tiers),
so EXI charges two units against its shared 20-unit two-second budget. See
[margin terms and risk tiers](../guides/catalog.md#read-margin-terms-and-risk-tiers).

OKX's [isolated maintenance formula](https://www.okx.com/help/vii-introduction-to-the-isolated-mode-of-single-multi-currency-portfolio-margin)
applies each side's tier rate to its full marked position value, so
`missing_tier_deduction` is `NONE`. Initial margin uses entry price, and each
held side selects its own tier. `closing_fee`, `available_balance_basis` and `opening_order_balance_test` are
`UNPUBLISHED`: OKX adds marked value times the taker rate to the isolated
liquidation threshold without stating an order-level closing-fee reserve,
excludes isolated unrealized PnL from available funds in ways that depend on
account mode and borrowing state, and states order-currency cost checks that
need live account measurements to confirm.
`opening_fee_in_order_cost` and `resting_order_loss` are
`UNPUBLISHED` too: OKX reserves an estimated trading fee without stating it is
the taker fee, and states order loss in opening cost but not for every resting
order. EXI holds no OKX key, so the account measurements that would settle
these remain open.

Historical BBO, books, liquidations and ticker statistics have no admitted
REST source. Mark/index candles do not become point observations, continuous
candles or premium-rate candles. OKX's
[taker-volume read](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-taker-volume)
is currency-scoped for Spot, not per instrument, so Spot taker volume is
unsupported; currency taker volume also remains unavailable through the typed
RPC because its official fields do not establish a quantity unit. These
outcomes identify a source or mapping limit; they do not substitute current
snapshots or portal files.

Financial ingress follows [EXI's decimal rule](../governance.md#facts).

## Polled instrument statistics

Four USDT-swap statistics are polled once per feed interval (`5m`, `15m`,
`30m`, `1h`, `2h`, `4h`, `6h`, `12h` or `1d`). The six-hour and longer reads
use OKX's UTC periods `6Hutc`, `12Hutc` and `1Dutc`. Each read is for one
`instId`. OKX documents these periods in its
[contract statistics API](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-contract-taker-volume).

OKX can revise a taker-volume row for several minutes after its period ends, so
EXI publishes a row no sooner than ten minutes after its period ends. Ordinarily
EXI publishes it on the next poll; after a missed poll or restart, it can
publish the row later when it catches up. EXI publishes every eligible row
present in the response, oldest first, and remembers the latest period delivered
to a subscriber for each active feed.
Irregular polls and one failed poll do not skip or repeat rows while the
response still contains them. The first poll after a process start or a new
feed schedule publishes all eligible rows in its response; rows delivered
before that reset can appear again if still present, and EXI does not request
older rows for backfill. More than one missed poll can leave older periods out
of the response, so those periods can be skipped. Each request includes one
open row, the rows inside the ten-minute margin, and two rows that can become
eligible across one missed poll: `3 + ceil(10 minutes / period)` rows.

The four families are:

| EXI family | Read | Values |
| --- | --- | --- |
| Taker volume | `/api/v5/rubik/stat/taker-volume-contract`, `unit=0` | `[ts, sellVol, buyVol]` in the base currency |
| Long/short ratio | `/api/v5/rubik/stat/contracts/long-short-account-ratio-contract` | `[ts, longShortAcctRatio]`. OKX states no shares, so EXI derives them as r / (1 + r) and 1 / (1 + r), `shares_origin` `DERIVED`. |
| Top-trader ratio | `/api/v5/rubik/stat/contracts/long-short-account-ratio-contract-top-trader` | the top 5 % of traders' account ratio, shares derived the same way |
| Open-interest history | `/api/v5/rubik/stat/contracts/open-interest-history` | `[ts, oi, oiCcy, oiUsd]`: `oiCcy` as base quantity and `oiUsd` as USD; no quote value is stated |

For a supported USDT swap, the [open-interest channel](https://www.okx.com/docs-v5/en/#public-data-websocket-open-interest-channel)
and [instrument history](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-contract-open-interest-history)
state three units for the same instrument: `oi` in contracts, `oiCcy` in coin
and `oiUsd` in USD. Live and polled OI payloads use `oiCcy` for
`open_interest` and `oiUsd` for `open_interest_usd`, leaving quote absent.
USD is not the swap's USDT quote asset.

## Native orders and passive account reads

Every admitted OKX order command uses its REST endpoint, including batches
and algo orders. WebSockets deliver private events. The adapters use the
existing signer, REST accounting and source supervisor. Native
place/cancel/amend batches contain at most 20 items. Results
retain item correlation, individual venue refusals and unanswered legs with
the observed transport phase. An acknowledgement states submission, without
batch atomicity, a child fill or terminal cancellation.

| Operation | Native route | Evidence limit |
| --- | --- | --- |
| Ordinary amend | `trade/amend-order` | Static payload, grid and identity review; venue acceptance and resulting order state unverified. |
| Native batches | `trade/batch-orders`, `cancel-batch-orders`, `amend-batch-orders` | Static caps and per-item correlation; authentication, partial acceptance, transport and economic effects unverified. |
| Conditional place/read/amend/cancel | `trade/order-algo`, `amend-algos`, `cancel-algos`, `orders-algo-pending`, `orders-algo-history` | Price triggers, market trailing orders and compatible OCO legs; native OTO/OTOCO and trailing amendment are unavailable. Static native forms and selectors; effects, child identities and private delivery unverified. History selects one native form and one state (`live`, `effective`, `canceled`, `order_failed`). |
| Completed order history | `trade/orders-history-archive` | Three-month, creation-time query with order-ID paging. Namespace filtering uses registered native client IDs. Venue completeness and retention acceptance unverified. |
| Updated position history | `account/positions-history` | Swap rows retain `posId`, update time, native closure kind and stated cumulative closure economics. Account-wide only. A same-time group exceeding the requested bound refuses. Venue effects unverified. |
| Trading/funding ledger | `account/bills-archive`, `asset/bills-history` | Account-wide signed asset movements and bill IDs. Trading history is three months; funding history starts on 2021-02-01 and may be delayed. Source delivery and accounting effects unverified. |
| Same-account transfer history | Funding bill types 130/131 | Unified↔Funding direction, asset, amount, time and native `billId` as the returned reference; status remains absent. No namespace ownership is inferred. Effects and completeness unverified. |
| Transfer submission and query | `asset/transfer`, `asset/transfer-state` | Submission returns the acknowledgement and `transId` without a follow-up state read; status stays absent. `GetTransfer` remains a separate read by transfer ID. |
| Transfer limits | `asset/balances`, `account/max-withdrawal` | Only the source-stated available amount for the selected direction and asset. No minimum or maximum is invented; actual transferability unverified. |
| Execution constraints | `public/instruments` | No ordinary-order minimum notional; spot `maxMktSz` is a USDT amount and is not served as a base-quantity maximum; 500 pending orders per symbol on spot and futures. |
| Account configuration | `account/config` | `GetAccountConfiguration` maps `net_mode` to one-way and `long_short_mode` to hedge, account-wide. Cross/isolated is selected per order by `tdMode`, so this read leaves margin mode absent. The neutral configuration interface is read-only; OKX-specific setting commands remain separate. |
| Key information | `account/config` | Only stated permissions of the currently configured key. Key ID, expiry and omitted permissions remain absent; explicit generation selection is unavailable. Authentication and permissions unverified. |
| Sub-account inventory | `users/subaccount/list` | Exact UID, normal/frozen status and creation time. Inclusive boundary identities prevent timestamp ties from being skipped. Entitlement and returned identities unverified. |

Conditional placement sends the parent `algoClOrdId`. Leg client IDs are local
request correlation and are not applied on OKX. Acknowledgements, reads and
business events return child order IDs only when the venue supplies them, with
child client IDs absent. An acknowledgement with no child ID has an empty child
list. Parent and child IDs remain distinct.

Business channels `orders-algo` and `algo-advance` have their own supervised
source and epoch. Conditional payloads require explicit opt-in; unchanged
subscriptions retain their payload vocabulary. Native child order IDs remain
distinct from parent IDs. Ledger and position-history event kinds have no
admitted native stream here. Risk/greeks and unrepresentable algo products
remain outside these typed payloads.

Fills history retrieves the last three months
([transaction details](https://www.okx.com/docs-v5/en/#order-book-trading-trade-get-transaction-details-last-3-months)),
so a fills recovery whose window starts earlier reads from that boundary and
reports the typed refusal naming the first instant the venue still serves.
Spot and swap reads use the same endpoint.

Withdrawals, address generation, sub-account/key management, cross-account
transfers, earn, new loan/convert products, options/delivery execution, bots
and institutional groups remain unsupported. Dedicated OKX account
configuration and fee readers own settings and fee observations.

## Connection rules

The public and business routes answer a permessage-deflate offer with bare
`permessage-deflate`, which lets OKX keep its compression context across
messages. In paired ten-minute spot captures on 2026-12-01, the compressed
connection still received 64 % of the bytes the uncompressed one did, so EXI's
public connections make no offer.

## Verification limits

The [test suite](../operations/test-suite.md) judges public history readers
against retained venue replies. Index candle closes are the next interval's
open less one millisecond, marked as derived. Private authentication, accepted
commands, fills, fees, transfers, reconnect repair and durable economic effects
require credentialed verification.
