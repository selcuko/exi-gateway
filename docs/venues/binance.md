# Binance

EXI's declared Binance values, including endpoints and request weights, are in
`crates/exi-venues/src/venue/binance/declaration.rs`. Topic mapping is in
`binance/ws.rs`.

## Bans and funding pacing

An HTTP 418 is an IP ban even when its native code is -1003; a 429/-1003 is a
rate refusal. A ban stops public and signed REST requests on the market whose
API host answered it: Spot (`api`), or futures, where USD-M `fapi` and COIN-M
`dapi` are banned together. The other market keeps sending. The ban lasts
until its stated Retry-After expires, including after an EXI restart.
EXI keeps the deadline in `rest-ip-bans.json` beside its existing rate cache.
The separate file is written immediately, without the usage cache's debounce.
Binance [tracks repeat bans and increases their duration](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info#ip-limits);
[Retry-After states how long to wait](https://developers.binance.com/en/docs/products/spot/rest-api#ip-limits).

USD-M `/fapi/v1/fundingRate` has a separate
[500-request, five-minute IP window shared with fundingInfo](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data#get-funding-rate-history).
Every funding-history page spends one request in that pool, shared by callers
and instruments in the EXI process. Other REST weights keep their existing
behavior. EXI does not currently request `fundingInfo`.

## Historical Spot candles

Some Spot historical candles state a close at their open or partway through
the interval. EXI derives their inclusive close from the open and requested
interval, marks that timestamp as derived, and preserves every published
price, volume and trade count. Canonical venue closes keep their source-event
provenance. Futures historical candles retain their venue close timestamps.

## Public history

EXI reads Spot and USD-M public history. Dated USD-M contracts use the same
catalog, public-stream and history declarations as USD-M perpetuals. Financial
values follow [EXI's decimal rule](../governance.md#facts).

Binance COIN-M instruments are unsupported. Their exchange-information rows
return terminal `UNSUPPORTED_MARKET` catalog rejections with the detail
`Binance COIN-M instruments are unsupported`; EXI serves no COIN-M catalog
record, live feed or instrument-scoped history.

| Read | Native source and meaning |
| --- | --- |
| `GetHistoricalTrades` | Spot recent/older/block/aggregate lists and USD-M recent/older/aggregate lists. Individual, block and aggregate IDs remain separate. Older lookup uses `native_start_id`; Spot block lookup requires it. Derivative older lookup requires a served key. |
| `GetHistoricalKlines` | Ordinary Spot and USD-M candles. |
| `GetHistoricalMarkPriceKlines` | USD-M mark candles, with native OHLC and close times and no volume. |
| `GetHistoricalFundingRates` | Settled USD-M `/fapi/v1/fundingRate` lists, at most 1,000 rows per request. Dated contracts have no settled funding. A `Regular` row is the ordinary settlement and carries no rate type, as on other venues; a `Special` row (an extra stock-dividend rate) keeps `rate_type` `Special`. |
| `GetHistoricalIndexPriceKlines` | Native USD-M index pairs with their catalog-proved quote asset; prices only. |
| `GetHistoricalContinuousKlines` | Native USD-M pair and contract-period groups; volume is base quantity. |
| `GetHistoricalRateKlines` | USD-M premium-index rate candles. They are neither index prices nor settled funding. |
| OI, global/top ratios and taker history | USD-M instrument statistics. Top-account and top-position populations stay distinct. Top USD-M ratios require a served key. |

The USD-M statistic feeds that publish interval rows ask for their newest row
only (`limit=1`). Binance states in its
[open-interest statistics](https://developers.binance.com/legacy-docs/derivatives/usds-margined-futures/market-data/rest-api/Open-Interest-Statistics)
documentation that each row's `timestamp` is the end of its period and that an
omitted window returns the most recent data, so the newest row is a closed
bucket. The answer contains no open bucket, so a later read has no in-progress
value to revise, and a second row would repeat the bucket the previous read
already returned. A failed read leaves a gap; `GetHistoricalOpenInterest`
reads the bucket the feed missed.

A candle or mark-candle request sends as `limit` the caller's page size,
capped at the candles its window can hold. USD-M weighs a
[candle](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Kline-Candlestick-Data)
and a
[mark-candle](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Mark-Price-Kline-Candlestick-Data)
request by that limit, and EXI charges the same weight: a 420-candle window
costs 2, where a limit of 1,000 would cost 5.

An unchanged catalog request includes USD-M perpetual and dated contracts.
Setting `include_additional_futures_products` also returns the COIN-M terminal
rejections from the same catalog snapshot; it does not produce COIN-M records.
USD-M `PERPETUAL` and `TRADIFI_PERPETUAL` contract types have no expiry;
the latter's 2100 `deliveryDate` sentinel does not make it a dated contract
([exchange information](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Exchange-Information)).

Recent trade lists cannot answer a window before their returned observations.
Derivative older trade lookup keeps only a month; aggregate lookup keeps 48
hours and uses windows shorter than an hour. Statistics keep only the latest
month/30 days. The current
shared REST authority charges native IP weights and observes venue feedback.
The venue's own refusal establishes a quota refusal.

Every new page binds the complete original query. Native trade IDs advance
without discarding same-time trades; distinct bucket times advance independently
of row-decoding refusals. Only native timestamps inside the requested half-open
range are returned. Overflow, a repeated native cursor or an unproved mapping refuses.
An exhausted query proves neither complete venue publication nor an unstated
oldest-history boundary.

Funding history accepts settlements before 2024. Binance documents the
[`GET /fapi/v1/fundingRate` response](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Get-Funding-Rate-History)
as a funding-time, funding-rate, mark-price and rate-type history. Older rows
can state an empty mark price; EXI leaves that optional price absent and retains
the settlement time and rate.

Binance offers no admitted historical BBO, book snapshot/delta, liquidation
execution, ticker-stat history, or mark/index **point** history. Mark/index
candles stay candles. `uiKlines` supplies display-optimized candles and does not
replace ordinary candles. Those requests return typed unavailable outcomes.

## Catalog status and price bands

Catalog status mapping follows Binance's market-specific
[exchange-information documentation](https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/general).
Spot `TRADING` maps to `Trading`; `END_OF_DAY` maps to `Delisted`; and `HALT`,
`BREAK` and `CANCEL_ONLY` map to `Halted`. Binance's [Spot API enum definitions](https://developers.binance.com/en/docs/products/spot/enums)
list these symbol statuses, while the [Spot glossary](https://developers.binance.com/en/docs/products/spot/faqs/spot_glossary)
says that `TRADING` permits orders, `HALT` and `BREAK` make the symbol
unavailable for trading, and `CANCEL_ONLY` permits only cancel and amend operations.

USD-M `PENDING_TRADING` maps to `PreTrading`, `TRADING` to `Trading`, and
`PRE_DELIVERING`, `DELIVERING`, `DELIVERED`, `PRE_SETTLE`, `SETTLING`,
`TRADING_HALT` and `TRADING_CANCEL_ONLY` to `Halted`. `CLOSE` maps to
`Delisted`. Binance's [public API definitions](https://developers.binance.com/zh-CN/docs/products/derivatives-trading-usds-futures/common-definition)
list these contract statuses, including `TRADING_HALT` and
`TRADING_CANCEL_ONLY`. A status not documented for the market remains a
catalog rejection.

Binance Spot exchange information publishes `PERCENT_PRICE_BY_SIDE`, but EXI's
catalog reads only `PERCENT_PRICE`, so neither it nor the execution constraints
carries that side-specific band. Enforcing it requires Binance's reference price
at order time, which EXI does not capture, so an order outside the band is
refused by Binance, not before submission by EXI.

## Private operations

Private dispatch serves Spot and USD-M wallets.

`GetFundingIncome` reads both `FUNDING_FEE` and `SPECIAL_FUNDING_FEE`, retaining
each row's native income kind. Binance uses the latter for TradFi dividend
funding ([change log](https://developers.binance.com/docs/derivatives/change-log)).
Each kind pages from the last timestamp inclusively and removes previously
returned `(incomeType, tranId)` identities at that boundary
([income history](https://developers.binance.com/docs/derivatives/usds-margined-futures/account/rest-api/Get-Income-History)).
A short native page ends that kind's read. A full page confined to one
millisecond has no documented continuation within that millisecond; a repeated
boundary returns a typed terminal refusal because the time cursor cannot advance.

`GetMarginTerms` reads USD-M's account-specific tiers through the signed
`GET /fapi/v1/leverageBracket`, as `GetLeverageBrackets` does. It requires an
account scope and adds the documented margin method. The
[catalog guide](../guides/catalog.md#read-margin-terms-and-risk-tiers)
explains tier units, optional values and provenance.

Spot linked lists send each leg's client order ID; the shared native-ID and
namespace checks include those IDs. USD-M algo placement sends the parent
`clientAlgoId` and omits the leg client ID, so that local correlation ID is
not checked as a native identity.

The contract keeps the venue-stated `listClientOrderId` or `clientAlgoId` in
`parent_client_conditional_id`, separately from child references. USD-M algo
acknowledgements set `venue_assigns_child_client_ids`; Spot list acknowledgements
set it false because each leg's client ID is sent. Returned Spot `orderReports`
use the existing order decoder and reach shared recording through
`identity_reads`; unrepresentable reports remain `refused_rows` beside the
acknowledgement, each naming the instrument its row states where the decoder
read it. These RESULT replies do not state individual fills, so EXI
does not derive fills from cumulative execution amounts. Native USD-M trailing
records preserve the selector kind; price and trailing algos share the same
cancel route. Conditional amendment remains unsupported.

EXI reads a Spot stop-loss or take-profit order as the order it places once its
stop price is hit
([spot glossary](https://developers.binance.com/docs/binance-spot-api-docs/faqs/spot_glossary)):
`STOP_LOSS_LIMIT` and `TAKE_PROFIT_LIMIT` as a LIMIT order at the row's `price`
and `timeInForce`, and `STOP_LOSS` and `TAKE_PROFIT` as a MARKET order.
Until the stop price is hit, Binance holds the order under its own IDs and
states it `NEW` with `isWorking` false; EXI reports it live with venue status
`NEW`. The order record has no trigger field, so `stopPrice`, `isWorking` and
`workingTime` are not carried. Every Binance Spot order row EXI decodes —
list reports, order and open-order reads, amend, cancel and cancel-replace
answers, cancel-all rows, order history and `executionReport` events — reads
these four types by this one rule.
USD-M's `TAKE_PROFIT` is a limit order, so the four types are read on Spot rows
only. A USD-M trigger-type row in an ordinary order read remains a refused row;
USD-M conditional orders belong to the conditional surface.

A USD-M limit row with `timeInForce` `GTD` decodes as
`ORDER_EXECUTION_CONSTRAINT_GTD` with `expires_at` from `goodTillDate` (or `gtd`
on the private order stream), a mandatory millisecond timestamp retained at
second precision
([query order](https://developers.binance.com/legacy-docs/derivatives/usds-margined-futures/trade/rest-api/Query-Order)).
A `GTD` row without a positive expiry timestamp is refused.

Cancelling one order of a Spot order list cancels the whole list
([cancel order list](https://developers.binance.com/docs/binance-spot-api-docs/rest-api/trading-endpoints#delete-order-list)).
Binance then answers `DELETE /api/v3/order` with the list object, in the shape
it documents for cancelling a list, not with the order row its
[cancel order](https://developers.binance.com/docs/binance-spot-api-docs/rest-api/trading-endpoints#delete-order)
section shows; that section does not state the list answer. EXI answers the
cancel with the list's `orderReports` row for the order the request named, read
as a single cancel's row is; an answer that reports no such order is refused.
The cancel answer holds one order, so the list's other orders are not in it;
their state arrives as any order's does, on the private stream or from an order
read. A namespace cancel-all selects the namespace's open orders and sends one
cancel for each. Cancelling one order of an open list cancels the whole list,
so a sibling leg's cancel answers that the venue holds no such order (`-2011`).
An answer that the venue holds no such order is settled with one read of that
order: a cancelled terminal record is the cancel's answer, while any other
answer leaves the venue's refusal with the read beside it. The whole-account
cancel-all answer
(`DELETE /api/v3/openOrders`) states each open list as the list object, and
each order among its `orderReports` is answered by the state it states: a
terminal report through its record, whose terminal reason is the venue's, and
a report the venue has not made terminal as a cancellation submission
([cancel all open orders](https://developers.binance.com/docs/binance-spot-api-docs/rest-api/trading-endpoints#delete-open-orders)).

A USD-M algo record names its triggered order from `actualOrderId`, and an
`ALGO_UPDATE` event from `ai`. Binance documents that ID as a string, empty
until the algo order triggers
([query algo order](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade#query-algo-order)).
EXI reads both a string and a JSON integer, because no live answer shows which
form Binance sends. An absent or null ID, an empty string or zero names no
child order. Any other string or integer must state an unsigned 64-bit integer,
and the child's exchange order ID is that integer in plain decimal. Any other
value is refused: a history read refuses that row, and a placement
acknowledgement or stream frame carrying it does not decode.

| Operation | Implementation and limit |
| --- | --- |
| Ordinary amendment | USD-M `PUT /fapi/v1/order`, after a native order read proves its side and LIMIT type. Spot `PUT /api/v3/order/amend/keepPriority` reduces total quantity only when the requested price matches the pre-read price, preserving the client label. An untriggered Spot `STOP_LOSS_LIMIT` or `TAKE_PROFIT_LIMIT` leg decodes as `LIMIT` in that pre-read and therefore sends the keep-priority amend; Binance's answer decides (Binance documents `amend/keepPriority` for `LIMIT`, `STOP_LOSS_LIMIT`, `TAKE_PROFIT_LIMIT`, and order-list orders). Price-changing Spot amendments refuse. |
| Native place/cancel/edit batches | USD-M `batchOrders`, at most five place/edit or ten cancel items. Cancels require one symbol and one ID kind. Every item keeps its request ID and native outcome or transport refusal with the observed phase, including lost or malformed batch replies. All nested grid/namespace checks precede the one batch mutation. |
| Conditional submission/cancellation | Spot OCO/OTO/OTOCO lists, including integral BIPS trailing legs in above/below roles; USD-M price-trigger and fractional-callback trailing algo orders. Native IDs remain distinct from child order IDs. Unsupported references/forms and conditional amendment refuse before mutation; no trigger emulation or implicit cancel/place. |
| Order and conditional history | Instrument-selected bounded native all-order/all-list/all-algo reads. Native IDs drive continuation. These account-wide reads require `whole_account` with no strategy namespace. |
| Account ledger | Bounded USD-M `income`, preserving native income kind, transaction ID, signed amount, asset and source time. Pages use `startTime`, `endTime` and `limit`; each continuation restarts at the last inclusive time and removes income-type/transaction-ID pairs already returned at that boundary, including refused rows whose identities parse. An unidentifiable or out-of-window row is refused on its own and contributes no boundary identity; it may be reported again on a later page that returns it. The requested limit is the caller's page size plus the boundary count, up to Binance's maximum of 1,000. A full maximum-size page containing no new identity returns a typed terminal refusal because the time cursor cannot advance. Binance's [income history documentation](https://developers.binance.com/docs/derivatives/usds-margined-futures/account/rest-api/Get-Income-History) defines inclusive time bounds and transaction IDs unique within each income type; its [change log](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/change-log) specifies time paging. Paging assumes Binance fills pages oldest first, which its income documentation does not promise; a page with descending timestamps is refused. `GetFundingIncome` makes the same assumption and refuses descending pages before building its boundary. Equal-time ledger rows are sorted by income type and transaction ID. A native page shorter than the sent `limit` ends the read. Exact duplicate/conflict readback retains immutable facts in trading Postgres `exi.account_ledger`; a persistence problem is visible in page freshness. |
| Same-account transfer history/limits | Spot↔USD-M universal-transfer history, at most 100 rows per native page. History requires `whole_account` with no strategy namespace because native rows supply no namespace provenance. USD-M→Spot available transfer amount uses that asset's native `maxWithdrawAmount`. No admitted Spot→USD-M limit source exists; a Spot balance does not replace it. |
| Key information | The served key's native permission booleans from `apiRestrictions`; omitted facts stay absent. A requested EXI credential generation is refused because this native read does not state it. |
| Sub-account inventory | The passive `sub-account/list` read. Its documented email-only rows cannot supply the contract's native UID, so they produce a typed source refusal; email is not substituted for UID. Empty/native-UID-bearing pages retain bounded inventory semantics. |
| Position history | No admitted USD-M position-closure source. Fills and income cannot supply invented closure records. |

Order commands and account history use authenticated REST. They share the
existing signing, scheduler, response decoding and transport observations.
COIN-M counters are not reported as USD-M usage.

An `executionReport` names a cancelled order's own client ID in `C` and the
cancel request's in `c`. Binance shows an empty `C` as `""` in its
[order update](https://developers.binance.com/docs/binance-spot-api-docs/user-data-stream#order-update)
and states it as null in its
[change log](https://developers.binance.com/docs/binance-spot-api-docs/CHANGELOG#2019-11-13);
EXI reads both as no original client ID, and the order is named by `c`.
A Spot user-data event that fails its typed parse is rejected with the labels
of its required text keys that are null or absent, such as `X` or `B[].f`, so
the rejection names its cause. The labels are fixed key names and carry no
value.

`listStatus` and `ALGO_UPDATE` supply conditional events to explicitly opted-in
subscribers. Their native list/algo ID stays in the event identity, their client
conditional ID is also retained in `parent_client_conditional_id` for namespace
attribution, and child IDs remain separate. A `listStatus` event that states no
list client order id (`C` null, absent or empty) is admitted with the native list
id as the selector and no client conditional ID; the child order IDs stay named.
Binance's [FIX `ListStatus`](https://developers.binance.com/docs/binance-spot-api-docs/fix-api#liststatus-n)
marks the list's `ListID` and `ClListID` optional, while the child `ClOrdID`
stays required.
Account-configuration, margin-risk and trade-lite notices request the existing
bounded source repair without inventing a configuration snapshot, complete fill
or fee. A Spot or USD-M trade update that omits its conditional commission
fields likewise requests the bounded fill repair while retaining its complete
order fact ([Spot order update](https://developers.binance.com/docs/binance-spot-api-docs/user-data-stream#order-update),
[USD-M order update](https://developers.binance.com/docs/derivatives/usds-margined-futures/user-data-streams/Event-Order-Update)).
Spot external-lock deltas preserve the stated locked amount, and stream termination
invalidates only its source. Ledger/position-history opt-ins remain
unavailable: these native notices do not provide the required ledger/closure
identities. Empty opt-in keeps the existing event vocabulary.

Existing maker/taker fee and leverage/margin/position-mode reads remain the
accepted facts. Leverage settings are positive integers; the venue's
symbol-specific bracket, not the former global 125× value, supplies the maximum
([2026-10-09 change](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/change-log)).
Tax/special/discount fee components, OPO/OPOCO lists and additional setting
actions have no exact contract mapping. Multi-assets margin
remains read-only. Margin/portfolio wallets, private COIN-M/options/delivery
lanes, address generation, withdrawals, sub-account/key management, earn, new
loan and convert products remain excluded.

The USDⓈ-M account trade list keeps the past three months, so a fills
recovery whose window starts earlier reads from that boundary and reports the
typed refusal naming the first instant the venue still serves. Spot's account
trade list publishes no retention boundary, so no boundary is claimed for it.

Authentication, permissions, order acceptance, correlated batch legs,
conditional triggering, private reconnect/repair, fills/fees/funding economics,
wallet movement and native history retention are unverified at Binance. Static
official-source review and compilation do not establish those effects.

## Verification limits

The [test suite](../operations/test-suite.md) judges public history readers
against retained venue replies. USD-M top-trader ratios need a key, so those
reads are outside its REST pass. The retained USD-M and COIN-M catalogs judge
dated-contract admission and the COIN-M refusal. Private account behavior
requires credentialed verification.

## WebSocket routes

Binance USDⓈ-M futures serves its streams on three routed paths ([WebSocket change notice](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Important-WebSocket-Change-Notice)):

| Path | What Binance lists there |
| --- | --- |
| `wss://fstream.binance.com/public` | High-frequency data: `<symbol>@bookTicker`, `<symbol>@depth<levels>`, `<symbol>@depth` |
| `wss://fstream.binance.com/market` | Regular market data: `<symbol>@aggTrade`, `<symbol>@markPrice`, `<symbol>@kline_<interval>`, `<symbol>@ticker` |
| `wss://fstream.binance.com/private` | User data |

EXI subscribes to these futures topics:

| EXI family | Topic | Path |
| --- | --- | --- |
| Trade | `<symbol>@trade` | `/public` |
| BBO | `<symbol>@bookTicker` | `/public` |
| Depth delta | `<symbol>@depth@100ms` | `/public` |
| Depth snapshot | `<symbol>@depth<levels>@100ms` | `/public` |
| Mark price, index price, funding rate | `<symbol>@markPrice@1s` | `/market` |
| Kline | `<symbol>@kline_<interval>` | `/market` |
| Liquidation | `<symbol>@forceOrder` | `/market` |
| Ticker stats | `<symbol>@ticker` | `/market` |

EXI routes individual futures trades to `/public`. Spot uses
`wss://stream.binance.com` with no route split; its ticker statistics use
`<symbol>@ticker`.

Ticker stats are Binance's rolling 24-hour window (`24hrTicker`): `c` last
price, `h` and `l` high and low, `v` base volume, `q` quote volume. `P` is the
change in percent, carried as stated: `-0.009` is −0.009 %.

## Individual futures trades with zero price and quantity

An individual futures `trade` record with `X="NA"`, exact price zero and exact
quantity zero produces no normalized event. The decoder parses both zeros
through the shared exact decimal reader and succeeds without changing the
connection, subscription, epoch or feed status.

The info message is `skipping individual futures trade with zero price and quantity`. It includes the actual `X` token, symbol
and combined topic when present, plus the suppressed-message count. The shared
log throttle emits it at most once per 30 seconds per process; the log is not
a complete count of skipped frames.

This rule assigns no economic meaning to `NA`. Other classifications,
aggregate trades, spot trades and zero book quantities follow their ordinary
decoders. The [test suite](../operations/test-suite.md#every-rule-must-be-able-to-fail)
checks that these retained inputs publish no event and cause no decoder-rejection
gap during binary replay.

## Connection rules

From Binance's [futures connection rules](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams):

- A connection carries at most 1,024 streams.
- A connection accepts at most 10 incoming messages per second.
- A connection is valid for 24 hours.
- The server pings every 3 minutes and closes a connection that sends no pong
  within 10 minutes.
- A connection that exceeds a limit is disconnected, and an IP that is
  disconnected repeatedly may be banned.

EXI sends two messages when a connection opens: `SET_PROPERTY` for the combined
format, then one `SUBSCRIBE` naming every topic of the session.

The spot and USD-M stream hosts accept permessage-deflate. To the offer
`permessage-deflate; client_max_window_bits` they answered
`permessage-deflate; server_no_context_takeover; client_max_window_bits=15` on
2026-11-25 and again on 2026-12-01, so Binance compresses each message on its
own. Every public connection offers the extension, and EXI's own messages are
compressed with a context kept across them.

## Public session sharding

EXI opens one public connection per topic. A reset interrupts that topic's feed
without interrupting the other sessions. The session settings live in
`binance/declaration.rs`.
