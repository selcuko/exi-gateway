# MEXC

EXI's MEXC endpoints, request weights and rate windows live in
`crates/exi-venues/src/venue/mexc/declaration.rs`. Signing is in
`mexc/authenticated.rs`.

## Spot catalog

MEXC's `baseAssetPrecision` states the number of base-quantity decimal places,
so EXI derives the quantity step as one unit at that precision.
`baseSizePrecision` independently states the minimum order quantity and does
not define the step. This follows the [official exchange-information fields](https://mexcdevelop.github.io/apidocs/spot_v3_en/#exchange-information).

The [current exchange-information reference](https://www.mexc.com/api-docs/spot-v3/market-data-endpoints/exchange-information)
documents IP weight 25, and Spot gives each IP-limited endpoint an independent
limit of 500 per 10 seconds. EXI charges 10 because its one MEXC budget uses
the conservative futures window of 20 units per 2 seconds and every declared
weight must fit. The window therefore admits at most two catalog reads per 2
seconds; ten reads carry 250 of the venue's 500 documented weight per 10
seconds. Status `1` is online, `2` is paused and `3` is offline. EXI reports
them as trading, halted and delisted;
`isSpotTradingAllowed=false` also halts an online instrument.
`quoteAmountPrecisionMarket` states a distinct market-order minimum notional,
but the instrument-filter contract has no field for that value, so EXI cannot
carry it.

MEXC Spot publishes `PERCENT_PRICE_BY_SIDE` with `bidMultiplierUp` and
`askMultiplierDown`; the retained Spot catalog carries only that filter, so only
the tick size, the quantity step, the minimum quantity and the minimum notional
fall back to `quoteAssetPrecision`, `baseAssetPrecision`, `baseSizePrecision`
and `quoteAmountPrecision`; the minimum and maximum price and the maximum
quantity have no fallback and are absent. MEXC futures publishes
`bidLimitPriceRate`, `askLimitPriceRate`, `marketOrderPriceLimitRate1` and
`marketOrderPriceLimitRate2`, but EXI drops those bands from its catalog and
execution constraints. Enforcing either market's band requires the venue's
reference price at order time, which EXI does not capture, so an outside order
is refused by MEXC, not before submission by EXI.

For futures, MEXC describes [`maxVol` as "Maximum order size (contracts)" and
`limitMaxVol` as "Max contracts per limit order"](https://www.mexc.com/api-docs/futures/market-endpoints/get-contract-info).
EXI uses `limitMaxVol` as the limit maximum and `maxVol` as the other maximum,
converting each contract count to base quantity. A rejected catalog row's
problem names MEXC's native symbol; EXI does not invent a canonical identity.

## Client order ids

The caller's client order ID travels to MEXC unchanged. EXI applies the
contract's 32-byte `[A-Za-z0-9-_.:/]` bound and checks that the declared
namespace owns that ID. No venue-local grammar replaces the contract's space.

A duplicate-ID refusal causes an identity read. EXI returns the venue's order
when it remains live, or the venue's refusal when that order is terminal.
Reusing a client ID does not create another placement.

A client order ID is optional when an order is placed. MEXC's
[account-trade example](https://mexcdevelop.github.io/apidocs/spot_v3_en/)
states `clientOrderId` null for a trade without one. EXI reads a spot REST
order row whose `clientOrderId` is null or empty as an order placed without a
client order ID: it names the order by its `orderId` alone, on order reads,
open orders and cancel answers, and its namespace is `foreign`. A row that
leaves `clientOrderId` out is refused. A fill of such an order has no client
order ID to carry, and EXI refuses it.

MEXC's documented spot order push example and the push's field table carry no
`clientId`, a field MEXC's published schema defines. Protobuf cannot tell an
empty `clientId` from one not sent, and whether the push carries it for an
order placed through the API is not established, so EXI requires it. A push
without `clientId` is refused and its source repairs. The repair's open-order
read states such an order while it is open, when its row states
`clientOrderId` null or empty; a filled order is in no open-order read, and
its fills stay refused.

A futures row states the `externalOid` MEXC assigns to an order placed without
one, `_m_` and 32 hexadecimal characters in MEXC's
[documented rows](https://mexcdevelop.github.io/apidocs/contract_v1_en/); EXI
reads it as the client order ID, and it belongs to no consumer namespace.

## Transfer history

`GetTransfer` reads one universal transfer by its native ID through
`GET /api/v3/capital/transfer/tranId` on the spot wallet API. It reports the
wallets, asset, amount, status and venue time. `SUCCESS`, `PENDING` and `FAILED`
have typed mappings; an unrecognized status remains absent.

## A missing order

Spot code `-2013` on an order read and `-2011` on cancellation state that the
venue holds no such order. A futures lookup by client ID can return a success
envelope without an order row. EXI maps these answers to `OrderAbsent`.

## Spot request signing and listen keys

MEXC signs the spot query string. Spot parameters travel in that signed query,
including order, cancel and transfer mutations; the request builder refuses a
spot JSON body. Futures requests sign and send their JSON body.

The private spot session obtains a listen key with
`POST /api/v3/userDataStream`, renews it with `PUT` and closes it with `DELETE`.
All three calls are signed. Renewal and closure include `listenKey` in the
query. The session sends `{"method":"PING"}` every 20 seconds and ends if the
next ping finds no `PONG`.

## Spot cancel answers

Spot cancel replies name orders without a terminal time. After acceptance,
EXI reads each named order with `GET /api/v3/order` and returns that record.
Cancel-replace submits its replacement before this read.

A cancel reply's `clientOrderId` is the cancel request's own
([cancel order](https://mexcdevelop.github.io/apidocs/spot_v3_en/)): the
documented reply states `origClientOrderId` `myOrder1` and `clientOrderId`
`cancelMyOrder1`, and both orders in the documented cancel-all reply share one
`clientOrderId`. EXI names a cancelled order by its `origClientOrderId`, or by
the client order ID the cancel selected, and the returned record states the
client order ID the order's own read states. When the cancel named a client
order ID and the read states none or another, EXI refuses the answer as a
mismatch.

## Key permissions

The spot account reply's `canTrade`, `canDeposit` and `canWithdraw` describe
the account, not the key. EXI carries its `permissions` array as permission
names and leaves key withdrawal, expiry and IP-restriction observations absent.
The account snapshot retains the three account flags.

## Private streams

Spot uses `spot@private.orders.v3.api.pb`, `spot@private.deals.v3.api.pb` and
`spot@private.account.v3.api.pb`. The decoder uses the wrapper's `sendTime`
for event time and the account patch's transaction time. A nonzero
`privateAccount.time` also contributes to the event identity.

Futures handles `push.personal.order`, `push.personal.order.deal`,
`push.personal.asset`, `push.personal.position` and `push.personal.position.mode`.
Event-bearing channels use the frame's `ts`; position-mode messages update
decoder state without emitting an event. The session requests order, deal,
asset and position updates through `personal.filter`.

Asset events carry available and frozen balances, with no cash balance or
per-row time. A consumer needing current futures cash balance asks for a
venue-fresh read. Order pushes can repeat executions also delivered by the deal
channel. [Execution identity](../governance.md#tracking) owns their deduplication.

Deal, fill and order rows may supply only `orderId`. Before decoding a spot or
futures fills page, EXI reads those IDs from its durable record under the same
account, wallet, market and instrument. The lookup includes terminal orders
outside the in-memory cache. A requested client ID filters results; it does
not establish ownership. Missing recorded identities refuse their own rows.
A failed lookup or expired caller deadline fails the read.

Position pushes are decoded, but their delivery on ordinary fills is not
established. The account picture also receives venue reads and correction
rounds; subscribing to the channel alone does not prove complete delivery.

## Order records and contract sizes

`GetMarginTerms` and `GetRiskTiers` read public
`GET /api/v1/contract/detail?symbol=<native symbol>`. MEXC's schedule may use
contract counts or position value, with custom tiers or published increments.
The incremental schedule states no per-tier maximum leverage. Margin terms
also carry the documented method; see the
[catalog guide](../guides/catalog.md#read-margin-terms-and-risk-tiers).

MEXC's [liquidation FAQ](https://www.mexc.com/support/article/faq-on-liquidation-for-futures-trading-8123281969561)
calculates maintenance from each position's average entry value, with the
liquidation fee separate. EXI declares `HELD_SIDES_AT_ENTRY_PRICE` and no tier
deduction. The [contract API](https://mexcdevelop.github.io/apidocs/contract_v1_en/)
does not accept the `reduceOnly` parameter for hedge closes.

The [margin guide](https://www.mexc.com/support/article/mexc-margin-calculation-guide-312054740132052992)
establishes `POSITION_AT_ENTRY_PRICE` for initial margin in both cross and
isolated modes. Its example requires `50.1 USDT` for `500 USDT` at `10` times
leverage with a `0.02%` opening fee, without stating whether adverse opening
loss or a closing-fee reserve can add to opening order cost; the opening
balance test therefore remains `UNPUBLISHED`.

Tier exposure remains `UNPUBLISHED`: opening limits include pending opening
contracts, but the aggregation scope and value-based valuation are unresolved.
Closing-fee reservation is also `UNPUBLISHED`: MEXC's
[terminology guide](https://www.mexc.com/support/article/futures-trading-page-terminology-guide-7951093588505)
includes closing fees in position margin without specifying the reserve
arithmetic. Resting-order loss and available balance need account measurements.
The opening fee in order cost is `UNPUBLISHED`: MEXC's estimated opening fee
depends on maker or taker execution, and whether an unfilled order reserves
the taker fee is still open.

`GetExecutionConstraints` reports that futures have no minimum notional.
Its futures live-order cap is the smaller of the contract's two
`maxNumOrders` values, for hedge and one-way modes. Spot's 500-order allowance
is shared across all symbols in the account.

Futures `orderType=5` identifies a market order. Limit orders carry the
constraint codes `1` GTC, `2` post-only, `3` IOC and `4` FOK; the decoder applies
them only to limit orders.

A spot order states its time in force through its type
([enum definitions](https://mexcdevelop.github.io/apidocs/spot_v3_en/)):
`LIMIT` is GTC, `LIMIT_MAKER` post-only, `IMMEDIATE_OR_CANCEL` IOC and
`FILL_OR_KILL` FOK. A `MARKET` order carries no price and no time in force.

MEXC publishes futures orders, fills and public quantities in contracts. EXI
converts them to base units with the catalog's contract size. The public
conversion covers trades, depth, REST book seeds, candle volume and open
interest. Prices and quote amounts keep their stated units. A quantity-bearing
public topic needs its catalog entry; funding messages without quantity do not.

The futures private session reads `/api/v1/contract/detail` before connecting.
Catalog reads merge contract sizes into the map. A failed read leaves the
session running, with undecodable frames reported individually. Position rows use a supplied `contractSize`, or the catalog size when absent; zero `holdVol` reports a zero position quantity.

The native contract list includes contracts outside EXI's `_USDT` mapping.
Those unrelated entries do not fail a position read; a position on an unmapped
contract is refused as its own row.

## Ticker stats

Spot ticker stats come from `spot@public.miniTicker.v3.api.pb@<symbol>@24H`,
whose rolling fields cover the trailing 24 hours: `price`, `high`, `low`,
`quantity` (base volume) and `volume` (quote turnover). The change is
`zonedRate`, MEXC's fraction over the subscribed 24H zone (`-0.0001` is
−0.01 %). `rate` covers the UTC+8 day and is not used.

Futures `push.ticker` messages supply ticker stats, mark price, index price and
open interest. The stats are `lastPrice`,
`high24Price`, `lower24Price`, `volume24` (contracts, converted to base
quantity by the contract size) and `amount24` (quote turnover). The change is
not published: `riseFallRate` and its arrays cover the UTC+8 day and longer
periods, never a rolling 24 hours.

## Live funding rate

Futures `FundingRate` events come from `push.funding.rate`. The live frame's
`rate` field supplies the rate and `nextSettleTime` supplies the next settlement
time. MEXC describes this channel as “Get the contract funding rate, and keep
updating”; its [futures public channels](https://mexcdevelop.github.io/apidocs/contract_v1_en/#public-channels)
reference lists `fundingRate` and `nextSettleTime` (“next liquidate time”). The
`push.ticker` field `fundingRate` remains in EXI's `MarkPrice` event, but does
not create a second `FundingRate` event.

## Live candles

MEXC's spot and futures candle streams never mark a candle final. EXI
publishes each candle with `is_final=false` and publishes no final. A consumer
reads the closed candles from MEXC's history through EXI. Spot does not admit
the stream's `8h`, because its history has none.

## Public history

The [spot reference](https://mexcdevelop.github.io/apidocs/spot_v3_en/)
and [futures reference](https://mexcdevelop.github.io/apidocs/contract_v1_en/)
describe the native routes EXI reads.

`GetHistoricalTrades` distinguishes spot individual trades from aggregates.
Individual trades are a recent list: a request starting before its observed
oldest row receives unavailable. MEXC currently returns null spot trade and
aggregate IDs. EXI preserves those absences and source times. A full aggregate
page without native IDs receives a no-progress problem; EXI cannot prove an
inclusive boundary from time alone. Futures trades keep their stated contract
counts and native IDs. Neither market supplies a block-trade history route.

Futures fair-price candles use `GetHistoricalMarkPriceKlines`; index candles
use `GetHistoricalIndexPriceKlines` with the native contract symbol, such as
`ETH_USDT`, as the index identity. Index candles contain prices and no volume.
EXI reads venue time to omit the running bucket. These routes do not establish
historical mark or index point observations. Funding history uses the official
[numbered settlement list](https://mexcdevelop.github.io/apidocs/contract_v1_en/#get-contract-funding-rate-history),
retaining the stated rate, settlement time and collection interval. Older
pages continue until the caller's deadline, with a 10-second timeout per
request when no caller deadline is supplied. EXI keeps an inclusive boundary
while a native page has undelivered rows, then moves below its oldest
settlement to seek the next page.
A window before the observed oldest settlement receives
`OUTSIDE_VENUE_RETENTION` with that source settlement as its boundary, without
a claimed fixed retention duration.

`GetRecentDepthCommits` returns complete recent change frames with native versions and
contract quantities. Source time remains absent. Receipt time is measured when
the HTTP body arrives. These frames are neither full book snapshots nor
historical time-window coverage. MEXC
supplies no historical BBO, complete books, OI, ratios, taker-volume or
liquidation source in the selected lanes.

The spot candle declaration requests at most 500 buckets and the futures
reader at most 2,000. Ordinary futures candle volume converts to base units.
The [test suite](../operations/test-suite.md) judges retained public history
replies offline.

## Additional account reads and commands

Order commands use REST. Native placement batches keep each item's client
correlation and separate acceptance, refusal and unanswered transport phase.
An identity-read failure leaves correlated outcomes intact and marks unresolved
items separately. Spot accepts one native batch route; futures placement batches
require venue permission and are documented as under maintenance. Futures batch
cancellation uses native order IDs and acknowledges submission, without inventing a terminal
order state. Each placement leg uses the existing namespace, price/quantity
grid, requested readback and fact-recording rules. No single-order loop
substitutes for a batch.

`EditOrder` amends one futures limit order through
`POST /api/v1/private/order/change_limit_order`. EXI first reads the selected
order to obtain its native order ID, then sends the requested price and
quantity, converting base quantity to contracts. The reply acknowledges the
same order ID; it does not establish the resulting order state.

Order history uses spot `allOrders` and futures `history_orders`. Spot retains
only the latest seven days and documents no history cursor. EXI refuses a
full spot page it cannot continue. Futures order and conditional queries
accept at most 90 days per window; a longer request is refused without clipping.
Numbered histories retain query-bound continuations and advance by native page
number, including pages sharing a minimum timestamp. A namespace-selected order
read returns only that registered client-ID space; position, ledger and transfer
histories require a whole-account read because their rows carry no ownership
provenance.

The spot account trade list keeps the last month, so a fills recovery whose
window starts earlier reads from that boundary and reports the typed refusal
naming the first instant the venue still serves. The futures deal-history
reads publish no retention boundary, so none is claimed for futures.

Position history preserves native closure prices, contract counts and stated
realized PnL in USDT. The account ledger exposes the futures asset-transfer
successful records with their IN/OUT direction, state and native IDs. It does not invent
trade or funding entries. Same-account transfer history keeps the venue's
wallets, asset, amount, status and time. MEXC retains
[the last six months](https://www.mexc.com/api-docs/spot-v3/wallet-endpoints/query-user-universal-transfer-history)
of same-account transfers. EXI uses venue time to refuse windows containing
older history and names the unserved interval. Passive deposit and withdrawal
history uses the native recent seven-day view; this RPC cannot select the API's
older windows. A full list without a native continuation is refused.

Fees come from spot `tradeFee` and futures `tiered_fee_rate`, converted exactly
from fractions to the existing basis-point fields. The futures reply cannot
carry the separately stated discount fields. Sub-account inventory exposes
UID, the literal isFreeze value and creation time without enrolling credentials.

Plan and stop history and cancellation use distinct selector domains:
`plan:<native ID>` and `stop:<native ID>`. Child references carry the venue's
actual order ID with client ID absent; a parent ID never becomes a child ID.
The records expose identities and native status. Their specification remains
absent where the contract cannot express the native lifecycle or stop group.
`parent_client_conditional_id` stays absent because neither
documented list states a parent client ID. Plan/stop routes have no native
trailing form. Cancellation retains its acknowledgement; the response states
no child identity, individual fill or ordinary order observation to add.
Plan placement is unavailable in the selected shape: the published route
requires an expiry and supplies no parent client-ID parameter. Native stop-price
edits cannot select the request's trigger reference and comparator. Spot
amend, batch amend, spot conditional/batch cancellation, transfer-limit reads
and information about the configured API key also remain unavailable.

Account configuration reads account-wide position mode and per-contract long
and short leverage. The selected contract's
`GET /api/v1/private/position/leverage` reply also supplies margin mode:
`openType=1` is isolated and `2` is cross. Different modes on the two sides
cannot fit the single configuration value and return a refusal.
APPLY changes account-wide position mode or both identified
position leverage targets. An absent target requires a native `openType` the
request does not select, so that request is refused. Margin-mode changes,
position-margin movement and the disabled risk-level mutation are outside the
represented setting actions.

Each refusal names the setting operation it cannot serve:
`DERIVATIVES_CONFIGURATION` for a wallet that is not futures and for a
position mode that names an instrument, `SET_LEVERAGE` for a leverage setting
without a native position target, and `SET_MARGIN_MODEL` for any margin-mode
change.

Closed-position notifications support the explicit position-history opt-in.
The published plan/stop filter names lack frame schemas, so their conditional
notification opt-in remains unavailable. Risk and ADL fields have no admitted
payload mapping. Existing subscriptions keep their vocabulary.

Every new private route has documentation and compilation evidence only.
Venue permission, signing acceptance, partial batches, cursor stability,
configuration effects, economics and event delivery have not been exercised.
Unsupported operations include no withdrawal commands, deposit-address generation,
account/key management, cross-account transfer, earn, loan, convert, broker
or additional private product lane.
