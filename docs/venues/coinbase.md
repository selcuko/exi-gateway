# Coinbase

EXI uses personal Advanced Trade for spot and the retail global-derivatives
gateway for eligible linear USDC perpetuals.
Private account binding, settlement and financial operations require
credentialed verification.

## Instruments and public acquisition

The catalog preserves native product names such as `BTC-USDT` and
`BTC_USDC-PERPETUAL`, with canonical identities `BTCUSDT` and `BTCUSDCPERP`.
It checks native names against their base, quote and settlement fields and
refuses canonical collisions. USD, USDC and USDT remain separate assets.
The global catalog serves linear USDC perpetuals and records dated linear USDC
futures as unsupported instrument rejections, following the
[global instrument schema](https://docs.cdp.coinbase.com/api-reference/coinbase-deribit-app-api/adv-starbase-openapi.json).
An explicit public-data alias stays in provenance; EXI does not relabel the
aliased feed as the requested instrument. Catalog paging follows the venue's
`pagination.next_cursor` while `has_next` is true. Variable price tick ladders
are retained in catalog filters and execution constraints. The send-time check
uses the tick for the requested price region.

During maintenance a spot catalog can contain only halted products. EXI
publishes what Coinbase reports, including halts and removals. It
[checks again](../implementation/runtime.md) when no spot instrument is
trading or the read fails, including at startup.

A candle request can still name a listed product while trading is halted.
If a spot symbol is missing while no spot product is trading, EXI
[reports a retryable dependency failure](../implementation/runtime.md).
Once a spot product is trading, a missing spot symbol is a terminal
refusal. An unsupported interval or an alias-only product remains terminal.

A spot frame can also name a subscribed product missing from a partially
populated catalog. The acquisition lane requests a spot read and subscribes
the session again in a new connection epoch. A lookup miss on a live topic
can request one read per minute. The first restart waits a second. Further
misses within that minute delay each resubscription by five seconds so that
a slow read can finish without holding the socket until the next read.
EXI discards queued frames from the retired session. Depth consumers need
a fresh snapshot after the gap.

Rejected catalog rows carry no symbol. Feed admission cannot match an
instrument to that metadata rejection, so an instrument still absent after a
successful scoped refresh receives the generic catalog problem 7619. See
[feed admission](../guides/market-data.md#opening-a-stream) for when a refresh
can run and how to retry a refused feed.

`GetMarginTerms` requires an account scope and reads the account's margin model
from `private/get_account_summary`
([margin types](https://help.coinbase.com/en/coinbase/derivatives/global-derivatives-margin-types)).
For a Cross Standard Margin (`cross_sm`) account, EXI returns the published
standard-margin curve parameters (`C1`–`C4`, tier assignment, `NMax`, and the
`2/3` maintenance-to-initial ratio) in `MarginTerms.standard_margin_formula`,
each citing its official documentation URL
([standard margin](https://support.deribit.com/hc/en-us/articles/25944811528477-Standard-Margin),
[requirements by instrument](https://support.deribit.com/hc/en-us/articles/39858424876829-Standard-Margin-Requirements-by-Instrument)),
and computes no margin values. When the futures catalog is loaded, EXI
cross-checks the instrument's public `max_leverage` against its tier `C1` and
refuses if they disagree. Cross Portfolio Margin (`cross_pm`) accounts and
untiered contracts (such as RWA perpetuals) receive a typed unsupported refusal
naming the reason. Futures execution constraints state that there is no minimum
notional; the native minimum is a base quantity. The futures
`venue_symbol_live_order_cap` is the lowest documented per-instrument cap for
USDC-settled futures, 100 under standard margin
([account order and size limits](https://support.deribit.com/hc/en-us/articles/31424960796061-Account-order-and-size-limits-default)).
Coinbase's public trading documentation states a maximum of 500 open orders
per product per profile
([trading](https://docs.cdp.coinbase.com/exchange/concepts/trading)); spot
returns that as its per-symbol cap.

Spot uses these channels on `advanced-trade-ws.coinbase.com`:

| Publication | Channel |
| --- | --- |
| BBO | `level2`; every best bid or ask price or size change after both sides exist |
| Depth delta and snapshot | `level2` |
| Ticker statistics | `ticker` |
| Trades | `market_trades` |
| Five-minute live candles | `candles` |
| Connection liveness | `heartbeats` |

Level2 replaces quantities at each stated price; zero removes the level. BBO
uses the frame's venue time, and a new snapshot republishes the top. The full
native ladder uses `depth_extent=native_full`, without a finite level cap.
A product subscribed again on the same connection answers with a fresh `level2`
snapshot. `sequence_num` counts every message of the connection, so that
snapshot is numbered above everything the connection carried before it.
For rollout comparison of level2 updates, the
[AsyncAPI schema](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/advanced-trade-asyncapi.json)
distinguishes the envelope's server send time from each change's trading
engine time. When the normalized update carries separate engine times, EXI
compares those times and the ordered changes, leaving out the send time.
Otherwise EXI compares all timestamps. The published update retains every
timestamp in either case.

Historical candle intervals come from the separate REST declaration.
[Coinbase's channel reference](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels) describes these channels.

Spot public trades state the maker's side. EXI reverses `BUY` and `SELL` to
publish the taker side the contract states; private order sides and global
trade directions keep their own meaning. This follows the `MarketTrade.side` definition in
the [official AsyncAPI schema](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/advanced-trade-asyncapi.json).

Connection counters cover channels and products, including subscription
replies. The session checks continuity
across every envelope. One instrument's subsequence may skip numbers; those
skips alone are not a book gap. A consumer that rebuilds the book from stored
events orders that scope by capture order and keeps the original native
counters. Ordered level2 events in one frame retain their array order and
share the envelope's native counter; a repeated counter in that frame is not a
reset.

Global public streams use `streams.drb.coinbase.com`. Trades must carry amounts
that agree exactly with their contract counts and the catalog's contract size.
The global reader also publishes complete books, BBO, open interest and native
liquidation markers. Book changes carry their actual `prev_change_id`; they
replace amounts at the stated levels and delete only a stated zero. For linear
futures, book, BBO and open-interest amounts are in the underlying base coin.
Coinbase's [global instrument schema](https://docs.cdp.coinbase.com/api-reference/coinbase-deribit-app-api/adv-starbase-openapi.json)
defines linear-futures amount units as the underlying base currency coin. Its
native quantity increment remains absent when
`qty_tick_size` is absent; `lot_size` counts fee lots and supplies no increment.
The funding event maps the gateway's instantaneous `current_funding` to `rate`
and its projected settlement-window accumulation `funding_8h` to
`predicted_rate`, following the [official ticker field definitions](https://docs.cdp.coinbase.com/api-reference/coinbase-deribit-app-api/adv-starbase-openapi.json).

## Connection rules

Both public hosts accept permessage-deflate. To the offer
`permessage-deflate; client_max_window_bits`, Advanced Trade answered
`permessage-deflate; server_no_context_takeover; client_no_context_takeover`,
so each message is compressed on its own, and the futures stream answered
`permessage-deflate; client_max_window_bits=15`, keeping its context across
messages. Both answers were observed on 2026-11-25 and again on 2026-12-01.
Every public connection offers the extension.

## History and capture

The spot historical reader uses seconds and a bounded candle request; the
global reader uses milliseconds and resolution tokens. Both filter returned
opens to the requested half-open window. An end bucket outside the window
does not enter the page. A successful page establishes only that named read.

`GetHistoricalTrades` reads Advanced Trade's public ticker history for spot
and the gateway's instrument trade list for perpetuals. It preserves each
native trade ID, source time, exact price and base-asset quantity. Spot sides
are maker sides and are reversed to report the taker; gateway directions are
already taker sides. Gateway amounts retain the catalog's contract-size check.
The reads use the configured REST endpoints and the shared paging and rate
accounting. No Exchange product or account substitutes for either lane.

Advanced Trade accepts whole-second start/end bounds while its trades carry
finer timestamps. Pages retain the IDs at that boundary and request the
boundary again. If the admitted page cannot advance, the reply reports
`NO_CURSOR_PROGRESS`. Gateway continuations use `trade_seq`: its API refuses
a sequence bound combined with a timestamp bound on the same end of the
request. Both readers filter to the requested half-open window. Neither an
empty page nor the last continuation proves complete venue history. The
venue publishes no oldest trade-history guarantee.

`GetRecentIndexPrices` returns the gateway's native `1h` chart for an index and quote
asset stated by its catalog. It carries exact observation prices and times,
with granularity absent when unstated. The source has no absolute time cursor,
so arbitrary index history and index candles are unavailable.

`GetHistoricalMarkPriceKlines` has no Coinbase reader. The gateway's
[`public/get_mark_price_history`](https://docs.cdp.coinbase.com/api-reference/market-data/public-get_mark_price_history)
returns 5-minute mark-price points only for the subset of options that
participates in volatility-index calculations; every other instrument,
including the admitted linear perpetuals, returns an empty list. EXI therefore
reads no mark-price candle history for the admitted instruments, and the call
answers the terminal unsupported-scope problem. The Advanced Trade spot lane has
no mark price, and the Exchange and International Exchange APIs are not
admitted lanes.

`GetHistoricalFundingRates` reads the gateway's
[`public/get_funding_rate_history`](https://docs.cdp.coinbase.com/api-reference/market-data/public-get_funding_rate_history)
for one perpetual. Each row's `interest_1h` becomes one settled funding row
with a one-hour interval; `interest_8h` is a projected accumulation with no
field in the settled-rate contract and is not carried. The gateway omits a row
stamped exactly at `start_timestamp` and keeps one at `end_timestamp`, so the
reader asks from one millisecond before its half-open window. The endpoint
documents no row cap or oldest-history guarantee. EXI asks for the caller's
page size, which the contract bounds at 1,000 rows, and returns the unread part
of the window as the continuation. An answer establishes only the rows the
gateway returned; it does not state that no older settlement exists.
Bankruptcy settlements still have no admitted individual-liquidation mapping.
The [test suite](../operations/test-suite.md)
judges the public readers against retained replies; private operations are
outside that suite.

A complete Coinbase book feed carries the native-full extent in its FeedId.

Financial values follow [EXI's decimal rule](../governance.md#facts).

The candles channel can carry a bucket again after its close with revised
values and provides no closure signal. EXI therefore publishes every Coinbase
stream candle as forming, for spot and futures. A consumer takes final candles
from history.

## Credentials and private facts

The credential form accepts the full CDP key identifier and an ES256 P-256 PEM
private key. PEM newlines pass unchanged to EXI. Spot REST JWTs bind the request
method, host and path; WebSocket JWTs use the channel authentication form.
Global HTTP exchanges a fresh URI-bound CDP JWT at `POST /api/v2/public/auth`
and carries the returned bearer token on private JSON-RPC calls. Renewal uses
the returned lifetime. The main private WebSocket authenticates with
`public/auth`, renews before expiry, acknowledges subscriptions and answers
heartbeat tests. An extended account read pins its native UID for the
credential generation. Rows naming another UID or an isolated subaccount are
refused. These paths have not been validated with account keys.

Both lanes implement placement, exact order reads, open orders, cancellation,
namespace cancel-all and native price/quantity edits. `EditOrder` preserves the
order's identities; a spot submission acknowledgment stays distinct from the
resulting order. Cancel-replace submits a new limit order only after a native
terminal cancellation. Global post-only placement requests rejection instead
of venue price adjustment. Nonunique global labels never trigger resubmission.
Returned mutation fills are recorded separately from their order fact.

Order commands use REST. Private WebSockets carry notifications, authentication,
subscription and heartbeat traffic; they implement no order-command route.
Conditional replies use the contract's parent and child identity fields. Replies keep the
venue-stated parent client ID separately from the native selector. Only the
parent client ID is submitted; replies report that the venue assigns child
client IDs and retain only child identities the venue states. Gateway placement
and edit replies send returned order facts and fills through EXI's existing
recorder, with row refusals and recording problems exposed to the caller.
Advanced Trade's fills read publishes no retention boundary, so none is
claimed for spot. The Global fills read asks the venue's indefinitely
persisted historical archive first, so no boundary is claimed for futures
either.
Spot placement and edit replies acknowledge submission without an order state
or fill. The table records the native mappings:

| Operation | Advanced Trade spot | Retail gateway perpetuals |
| --- | --- | --- |
| Native batch cancellation | One `orders/batch_cancel` request with results correlated by native order ID; success is submission, not terminal cancellation | No native batch route selecting an explicit list of order IDs |
| Batch placement/edit | No compatible native per-item batch reply; scaled/TWAP orders are algorithms with their own child identities | No compatible native batch route |
| Price condition | Native GTC stop-limit on last price, with explicit stop direction | Native stop/take market or limit orders on last, mark or index price |
| Trailing condition | Unavailable | Absolute-distance market trailing stop; no activation-price or fractional-offset parameter |
| Linked orders | Native bracket OCO and attached-bracket OTOCO; a bracket fixes its stop-limit price 5% beyond the trigger and inherits the stated size | Native OCO, OTO and OTOCO; child client IDs may be assigned by the venue |
| Conditional edit/cancel/read | Native edit and batch-cancel submission, exact native selector, and historical order pages | Native edit/cancel, exact native selector, and historical order pages; nonunique labels cannot select a mutation |
| Order history | Native cursor through each placement source, filtered by creation time, product and ownership | Both historical and recent native stores; indexing delay remains a source limit |
| Account ledger | No broad ledger on the selected API | Native transaction-log `change`, ID, kind, asset and time across the account summaries' currencies; whole-account read required |
| Key information | Active key's venue-stated `can_view`, `can_trade` and `can_transfer`; explicit generation selection is unavailable | Spot key observations do not establish gateway trading permission |
| Sub-account inventory | The configured key reads the gateway's inventory; it enrolls no account | Read-only native UIDs; complete native inventory paged to the caller |
| Own-wallet transfer | `POST /api/v3/brokerage/portfolios/move_funds`, between the served spot portfolio and the derivatives portfolio identified by `GET /api/v3/brokerage/portfolios?portfolio_type=INTX` | Both spot→derivatives and derivatives→spot are served. The reply names the portfolios but supplies no transfer ID or status; both remain absent. |
| Account configuration | No derivatives configuration for the spot wallet | `GetAccountConfiguration` reads `private/get_account_summary` with `currency=USDC` and `extended=true`. `cross_sm` and `cross_pm` report account-wide cross margin; the native model is retained. Position mode remains absent and the neutral interface is read-only. |

Native previews and detailed fee/risk fields have no contract result mapping.
Existing fee, leverage and margin-model RPCs retain their narrower meanings.
Position settlements and transaction logs do not state a complete
position-closure history. Transfer queries and passive external-transfer
records remain unsupported on these retail lanes. Exchange, INTX trading,
Prime, US derivatives,
options/combo, earn, loan, convert and account/key management stay outside the
accepted private scope.

The sub-account endpoint has no cursor. EXI rereads its complete native
inventory and continues after the last returned native UID; this does not
establish an atomic inventory across reads.

Both private sources admit opt-in conditional-order events. The spot
[user-channel schema](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/advanced-trade-asyncapi.json)
identifies stop-limit notifications as `STOP_LIMIT`; the gateway's
order notifications include stop, take, trailing and linked identities.
These events carry the venue-stated parent client ID for namespace attribution.
Ordinary order events remain available to unchanged subscriptions. Spot's user
schema states no bracket relationship, so a bracket notification without that
relationship does not establish a conditional group. Ledger and position-history
event kinds have no admitted source and retain their typed refusal.

Every private addition has only official-schema, signing and compilation
evidence. Authentication, retail entitlement, native acceptance, child-ID
assignment, private notifications, history cursors and durable economic effects
have not been exercised. The ordinary-fill and adjustment limits below apply.

Generic derivatives RPCs read main-account margin and instrument leverage,
set or clear a custom leverage override, and set the native margin model. They
create no subaccount and send no collateral transfer. Native account totals
carry their denomination; aggregate cross-collateral availability is not
published as one asset's free balance.

Spot cancellation success means submission, not a terminal canceled order.
Coinbase's `last_update_time` describes the last fill or creation and cannot date
cancellation, rejection or expiry. Such a terminal order carries `NATIVE_NOT_PROVIDED`
when the venue supplies no terminal event time. [The order reference](https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/rest-api/orders/get-order) describes the
timestamp fields.

Execution history retains native `entry_id`, kind, exact economics, trade time
and sequence time independently of positive fills. Correction and reversal
entries have no proved ordinary-fill accounting algebra. Regular `FILL` rows
are normalized separately. Coinbase's
[trading rules §1.91](https://www.coinbase.com/legal/trading_rules) and
[transaction reference](https://docs.cdp.coinbase.com/coinbase-app/track-apis/transactions#advanced-trade-fill)
state that Advanced Trade commission is charged in the quote asset. Durable
order reads keep venue-stated totals with their original provenance; those
totals do not prove settlement. A window with an unresolved adjustment or
unrepresentable fill does not advance ordinary coverage, and settlement that
depends on that window waits for it.

A caller's orders belong to its namespace through the prefixes it registers for
Coinbase. The wire's 36-byte client-ID bound is local. The [global schema](https://docs.cdp.coinbase.com/api-reference/coinbase-deribit-app-api/adv-starbase-openapi.json) limits labels to 64 characters. Global
labels are nonunique and cannot select exactly one order or justify a
placement retry.
