# Kraken

EXI's declared Kraken values are in
`crates/exi-venues/src/venue/kraken/declaration.rs`. The public decoders are
in `kraken/public.rs`.

## Spot WebSocket symbols

EXI's spot connections use WebSocket v2, `wss://ws.kraken.com/v2`. Kraken's pair list
(`/0/public/AssetPairs`) gives each pair's `wsname`, which is the v1 name and keeps
Kraken's legacy asset codes: `XBT/USDT`, `XDG/USD`. WebSocket v2 uses common
asset codes. EXI builds its spot WebSocket symbols from `wsname`, converting
`XBT` to `BTC` and `XDG` to `DOGE`: `BTC/USDT` and `DOGE/USD`.
Pairs such as `ETH/USDT` keep the same spelling.

## Spot reconnects

[Kraken recommends a prompt retry after an isolated drop](https://docs.kraken.com/exchange/guides/websockets/introduction).
Once a Spot public connection has run for a minute after its subscriptions
were acknowledged, a transport failure or missed heartbeat starts a fresh
retry sequence. The first wait uses the configured floor with jitter.
Failed connection attempts and short sessions continue to back off. The
wait log reports the attempt, connection epoch, scheduled and elapsed time.
Every reconnect still starts a new connection epoch and requires a fresh book.

## Instrument status

Kraken's [AssetPairs response](https://docs.kraken.com/api-reference/market-data/get-tradable-asset-pairs)
states a Spot pair's `status`, and its
[futures instrument response](https://docs.kraken.com/api-reference/instrument-details/get-instruments)
states a contract's `postOnly` flag. `online`, `limit_only`, `reduce_only` and
`post_only` stay trading; `cancel_only` and `maintenance` are halted, and an
expired futures contract is delisted. A `post_only` instrument states
`restrictions.post_only`: Kraken's
[error guide](https://docs.kraken.com/exchange/guides/general/errors) says a
market in post-only mode accepts maker orders, and its futures instruments say
a post-only market is not suspended.

## Spot book checksum

Kraken's [WebSocket v2 book checksum](https://docs.kraken.com/exchange/guides/websockets/book-checksum-v2)
hashes the top ten ask and bid levels using the exact formatted digits the
server wrote on the `book` channel (decimal point removed, leading zeros
dropped, trailing zeros preserved). EXI retains each level's raw wire digits
at decode rather than re-rendering from `AssetPairs` `pair_decimals` and
`lot_decimals`, so pairs whose `book` channel display precision exceeds their
catalog precision validate against the exact text Kraken sent.

Spot book messages carry a checksum and no sequence number
([book channel](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/book)),
so a consumer cannot carry a spot book across connections by number
(`public_depth_book_joins_across_connections` is false). A subscription answers
with a snapshot; after a rollout handover EXI subscribes the book again on the
successor's connection for that snapshot.

Every Spot book snapshot and update is relayed unchanged. A snapshot whose
checksum does not match its stated top of book is still relayed; EXI drops the
reconstructed ladder and reports the symbol's depth feeds broken so each takes
a fresh snapshot.

The [WebSocket v2 status channel](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/status)
reports connection and exchange state. EXI consumes these control updates
without publishing market data.

## Spot ticker

EXI subscribes to Kraken's WebSocket v2 spot `ticker` channel with
`event_trigger=bbo` and an initial snapshot. Kraken re-delivers an unchanged
top-of-book observation repeatedly. Every copy keeps the source timestamp of
the observation it repeats, so the first copy of an observation can arrive
seconds after that timestamp, and a copy can disagree with a live update that
is already current. EXI publishes each copy as a BBO event with that source
timestamp.

A BBO capture run's sequence continuity is therefore judged only in feed
sequence order within receive-hour partitions.
Event-time order is not a continuity check.

## Futures connection keepalive

EXI sends an empty WebSocket protocol ping every 30 seconds on public futures
connections, through the shared session heartbeat. Kraken answers with a
protocol pong. Kraken's
[WebSocket keepalive guidance](https://docs.kraken.com/exchange/guides/futures/websockets)
asks for a ping request at least every 60 seconds. The retained capture shows
the form Kraken accepts: an empty protocol ping is answered with a protocol
pong, while a JSON ping request is refused with Kraken's
`Bad websocket message` alert. The connection is replaced after 60 seconds
without a received frame, and an unanswered ping also replaces it at its own
60-second deadline even while other frames arrive; sending a ping does not
reset the received-frame timer.

A retained capture of a quiet futures feed also contains unsolicited protocol
pings from Kraken, which EXI answers.
Those frames keep an otherwise quiet session active too. Quiet demand alone
therefore does not imply a reconnect or a consumer gap.

## Futures trade feed

The `trade` feed on `wss://futures.kraken.com/ws/v1` sends one message per
trade, with `product_id`, `uid`, `side`, `type`, `time` in milliseconds, `qty`,
`price` and `seq`. `qty` and `price` are JSON numbers, for example
`"qty":0.012`.

Kraken documents four values of `type`
([trade feed](https://docs.kraken.com/api/docs/futures-api/websocket/trade)):

| Type | Kraken's description |
| --- | --- |
| `fill` | A normal buyer and seller |
| `liquidation` | A user liquidated from their position |
| `termination` | A user terminated |
| `block` | A component of a block trade |

EXI decodes `liquidation`, `partialLiquidation` and `termination` as a trade
event and a liquidation event, and `fill` and `block` as a trade event. Any
other type is refused, so a new value shows up as a decoder-rejection gap
rather than as a wrong event. The warning for an unrecognized type is emitted
at most once per 30 seconds per decoder scope. It carries bounded, sanitized
previews and truncation flags for both `product_id` and the received `type`,
and reports the count suppressed since the previous emitted warning; the tail
after the last emitted warning goes unreported if events stop before the next
interval.

## Futures catalog

Kraken's [instrument response](https://docs.kraken.com/api-reference/instrument-details/get-instruments)
states each contract's `type`, `lastTradingTime`, trading flags and
`maxPositionSize`. EXI reports the native type and expiry, maps a stated
`suspended` market to halted, and does not publish the position limit as an
order-quantity filter. Kraken's contract specifications state that
[linear contracts settle in the quote currency](https://support.kraken.com/articles/4844359082772-linear-multi-collateral-derivatives-contract-specifications)
and [inverse contracts settle in the base currency](https://support.kraken.com/articles/360022835911-inverse-crypto-collateral-perpetual-contract-specifications-derivatives);
EXI reports that settlement asset with the native contract type.

## Futures ticker

The [ticker feed](https://docs.kraken.com/exchange/api-reference/futures-websocket/ticker)
can carry BBO, mark and index prices, funding, open interest and ticker stats.
EXI builds each family from its own fields. It publishes a BBO only when both
prices and sizes are stated; a one-sided BBO produces no BBO. More generally,
a partial frame publishes only the families it states, with no values filled
in, and a frame with no family inputs produces no events.

For a perpetual ticker that states market data, an omitted
`relative_funding_rate` means zero, as Kraken documents. EXI publishes that
zero-rate `FundingRate` event; a dated contract publishes none.
An unstated prediction or funding time remains absent.

## Futures book feed

The book feed sends one message per changed level: `product_id`, `side` (`buy`
or `sell`), `seq`, `price`, `qty` and `timestamp`. A quantity of zero removes
the level.

Kraken's [book channel](https://docs.kraken.com/exchange/api-reference/futures-websocket/book)
states `seq` as "The subscription message sequence number", and EXI subscribes
one product per subscription. The number therefore runs densely through one
book within one subscription, and a resubscription on the same connection
starts again at its snapshot, which the venue numbers no lower than any update
the connection carried before it. Another connection can number the same update
differently, so the number does not identify an update across connections. EXI
declares this scope as `ConnectionInstrumentSequence`. Within one subscription
a skipped number is a gap, and the first update after a snapshot must continue
it. Neither EXI's rollout handover nor a consumer joins a book across
connections by number.

EXI relays the complete snapshot and each venue level update unchanged, with
native-full depth extent and Kraken's sequence and millisecond timestamp.
The book channel accepts no depth selection. EXI maintains its book separately; a consumer can
still request a bounded book view. A broken book chain does not suppress the
raw venue update.

## Client order ids

EXI reports every order and fill Kraken states, whatever its client order ID.
The ID belongs to the namespace that registered a prefix it starts with on
Kraken. Kraken accepts ASCII client IDs, including hyphens, within its 18-byte
bound, and a prefix must fit the same rule. A registration covers both Kraken
markets: a futures row carrying an ID under a namespace's prefix belongs to that
namespace, whatever market the rest of the ID names. An ID under no registered
prefix is foreign, and so is an order placed without one, for which Kraken
states no ID.

A Spot trade row names its order but not the order's client ID, so EXI reads
the orders the trades name with `QueryOrders` and takes the ID from there. A
trade whose order that read states without an ID is foreign; a trade whose
order the read does not state is refused.

A Spot `executions` trade row may state no `cl_ord_id`: Kraken documents the
field as optional and its trade example omits it. EXI takes the ID an earlier
`executions` row of the same order on that connection stated, and a fill whose
order the connection has not named is foreign. A fill's owner can therefore
arrive with the order's acceptance row rather than with its trade row.

A Spot order whose `oflags` carry `viqc` states its `vol` in the quote asset,
which Kraken supports for buy market orders, and EXI reports it as a quote
quantity. Executed volume is in the base asset.

An ID establishes ownership only. EXI does not infer reduce-only intent from
its action letters, and futures fills need no such inference to be decoded.

## Live candles

Kraken's spot `ohlc` channel never marks a candle final. EXI publishes each
spot candle with `is_final=false` and publishes no final. A consumer reads the
closed spot candles from Kraken's
[OHLC history](https://docs.kraken.com/api/docs/rest-api/get-ohlc-data) through
EXI. That history keeps only the latest 720 candles of an interval: 12 hours at
1m, so a window outside the venue's retained candles is unavailable. Kraken
futures has no live Kline feed.

## Public history

Kraken history uses the shared paging, REST accounting and 16-place half-even
financial ingress. The [catalog guide](../guides/catalog.md#adopt-the-additive-history-reads)
explains the requested half-open windows and acquisition bounds. Exhausting a
native query establishes neither complete venue publication nor indefinite
retention.

Kraken's [Spot REST limits](https://docs.kraken.com/exchange/guides/rest/ratelimits)
state an absolute Unix retry time in `EService:Throttled:<timestamp>`. EXI maps
that refusal to the public or authenticated venue deferral for the affected
market and uses the stated timestamp as its deadline.

| Read | Native source and returned facts | Limit |
| --- | --- | --- |
| Individual trades, Spot | `/0/public/Trades`; native trade IDs, prices, base quantities and taker sides | Native `last` repeats the boundary trade. EXI keeps delivered IDs at that time and excludes only those IDs on continuation. |
| Individual executions, futures | `/api/history/v3/market/{tradeable}/executions`; native execution UID, time, price, contract quantity, taker side and stated USD value | Native sort-bound continuation, at most 1,000 rows; oldest date unstated. |
| BBO, Spot | `/0/public/Spread`; native time and bid/ask prices, quantities absent | Approximately 200 recent observations. A start before the observed retained set returns 7901. Pages keep same-second groups whole; a group that cannot fit returns 7902. |
| Mark observations, futures | `/api/history/v3/market/{tradeable}/price`; native time and price | Missing native IDs stay absent. Native continuation and unstated oldest date. |
| Mark candles, futures | `/api/charts/v1/mark/{symbol}/{resolution}` | Closed OHLC prices through the existing mark-candle RPC; volume is not supplied. |
| Index candles, futures | `/api/charts/v1/spot/{symbol}/{resolution}` | The index identity uses the native futures chart symbol and catalog quote asset. Closed OHLC prices, with closure judged against Kraken's exchange time. |
| Settled funding, futures | [`/derivatives/api/v3/historical-funding-rates`](https://docs.kraken.com/api-reference/historical-funding-rates/historical-funding-rates), selected by native symbol | No native time, count or page selector; EXI filters and pages the returned list locally. A window that starts before the oldest returned period is outside venue retention. |

Spot OHLC keeps its existing latest-720-candle retention, including the native
uncommitted candle. EXI returns closed candles and refuses an older cursor with
`OUTSIDE_VENUE_RETENTION`; the boundary is the first source open in Kraken's
answer.
Futures trade candles retain their existing reader and intervals.
Kraken's futures chart resolutions include `1w` beside `1m` through `1d`.
EXI admits the chart intervals through `1d` for its mark and index candle
reads and its public Kline inventory; a weekly request is refused as
unsupported. Weekly futures candles would add a capability that no feed or
history call requests. The legacy
recent-trade `/derivatives/api/v3/history` list keeps only seven days or the
latest trading-engine restart, whichever is shorter; the admitted individual
execution reader uses the paged market-history source instead.

`GetHistoricalFundingRates` uses `relativeFundingRate`, the economic rate;
`fundingRate` is currency-valued. Kraken timestamps the start of the hourly
period. EXI adds one hour to obtain settlement time and omits settlements
after the response's server time. A request before the first returned period
receives `OUTSIDE_VENUE_RETENTION` with that source period start. Funding
analytics remain buckets and are not used as settlements.

The live futures long/short feed polls
`GET /api/charts/v1/analytics/{symbol}/long-short-info` for the requested
interval, with `since`, `to` and `interval` in seconds. It accepts `1m`, `5m`,
`15m`, `30m`, `1h`, `4h`, `12h`, `1d` and `1w`. EXI converts `longPercent`
and `shortPercent` to fractions and derives their quotient with origin
`DERIVED`. It does not use Kraken's `ratio`, which is a rounded long share.
This polled feed does not add a historical ratio RPC.

Order events are individual order changes without an L2 seed. Orderbook
analytics contain bucketed prices and liquidity summaries, not complete levels.
They cannot supply historical snapshots, deltas or depth commits. Spread
analytics are buckets rather than a proved BBO series. OI arrays are OHLC with
no admitted scalar/unit mapping. Historical long/short and top-trader reads
remain unmapped. Trade-volume and aggressor
arrays do not state separate buy/sell volumes; liquidation-volume arrays are
aggregates without individual order prices or IDs. These reads return mapping
problem 7904.

## REST orders and account reads

Order commands have one REST path. Kraken WebSocket trading commands are not
implemented. Existing single place/cancel/query, account, balance, fill,
funding-income, fee, own-wallet transfer and Spot external-transfer reads stay
on their existing native paths. Futures fees use the admitted derivatives
asset-class request to Spot TradeVolume; deprecated futures fee schedules
are not substituted.

A Futures open-order read states each partially filled order's cumulative
quote quantity from Kraken's account execution history
([execution events](https://docs.kraken.com/api-reference/account-history/get-execution-events)).
It reads once per native symbol that carries a partially filled order, from
the earliest such order's `receivedTime`, filtered by `tradeable`, sorted
ascending, and pages that account-wide history at 100 executions per page
through Kraken's native continuation token. The `tradeable` filter does not
narrow the answer to the snapshot's orders, so the read pages the executions
of every order on that symbol since that time, including orders outside every
registered namespace, and sums only the snapshot's orders. Each page is one
signed history request.

An execution element that does not decode is charged to the order it names,
and that order's open-order row is refused with the decoder's reason; an
element whose order cannot be read is charged to every partially filled order
of that symbol. The rest of the open-order snapshot still applies.

Spot has no per-instrument cancel-all. `CancelAllOrders` reads the whole Spot
open-order answer and sends one cancel per open order EXI can express. An open
row it cannot express, such as an app-placed stop-loss, is not cancellable by
EXI and does not block the other cancels: that row is answered as its own
failure that names the row and the decoder's reason, and no cancel is sent for
it. The refusal keeps the decoder's disposition: a row refused while the
catalog it needs has not been read answers retryable, and a row whose shape the
contract cannot express answers terminal.

| Operation | Native route and behavior | Capability limit |
| --- | --- | --- |
| Amend | Spot AmendOrder; futures editorder | Spot keeps order IDs; futures uses `qtyMode=ABSOLUTE`. Submission is an acknowledgement; requested read-back uses the existing observer. |
| Native batches | Spot AddOrderBatch / CancelOrderBatch; futures batchorder | Spot place: 15 orders on one pair; cancel: 50 IDs. Futures: 500 instructions. Spot has no amend batch. Repeated cancel/edit targets cannot be correlated separately. No single-order mutation loop emulates a batch. |
| Batch outcomes | Native ordinal correlation on Spot placement; native tags or IDs on futures | Every item has its own result or a transport refusal with the observed phase. Spot's partial count-only cancel answer cannot identify successful legs. Complete cancellation still needs native terminal read-back. No automatic batch retry. |
| Conditional submission | Spot AddOrder stop/take-profit/trailing forms and conditional-close OTO; futures sendorder triggers | Send the parent client ID. Kraken chooses child client IDs, which may inherit the parent ID; `venue_assigns_child_client_ids=true` states this in acknowledgements. Return only reported child IDs. OCO/OTOCO, trailing activation prices and relative trailing-limit offsets are unavailable in these mappings. |
| Conditional changes | Native AmendOrder / editorder and CancelOrder / cancelorder | Explicit price/size amendments. Changing trigger kind/reference/comparator is unavailable; there is no cancel/place replacement. |
| Order and conditional history | Spot ClosedOrders with native cursor; futures orders / triggers | Native source events and statuses, exact source times and ownership filters. Spot reads closure history. Unrepresentable rows are refused individually. Futures order history supplies no invented cumulative quote value or fill completeness. |
| Position history | Futures `/api/history/v3/positions` | Native position-change IDs, times, contract quantities and stated economics/assets. No admitted Spot margin-position history in the served Spot wallet. |
| Ledger | Spot Ledgers; futures account-log | Whole-account reads. Spot preserves signed asset movements. Futures old/new balance or position rows lack the contract's signed native movement and are returned as row refusals. |
| Same-account transfer history | Spot Ledgers with transfer subtypes | `spottofutures` and `spotfromfutures` prove both served wallets. Native asset, amount magnitude, reference ID and time; status remains unstated. Other transfer directions and transfer-limit reads are unavailable. |
| Transfer query | `GetTransfer` is not declared | The same-account history read does not provide a lookup by transfer ID. |
| Margin terms and risk tiers | Public `GET /derivatives/api/v3/instruments`, professional `marginLevels` | Contract-count or notional bounds; the next published lower bound closes each tier, and the final tier is open-ended. Maximum leverage is absent. Retail and portfolio schedules are not selected. |
| Execution constraints | Spot AssetPairs and futures instruments | Spot uses the lowest documented open-order tier, 60 per pair. Futures documents no minimum notional. |
| Key information | Spot GetApiKeyInfo and futures API-key check | Current configured pair, whole-account only; permissions and expiry where stated, no key material or historical-generation selection. |
| Sub-account inventory | Futures subaccounts | Native UIDs, paged without creating served identities or transfer authority. Native trading-status reads and institutional Spot management are not mapped. |
| Configuration | Futures leveragepreferences GET / PUT | Per multi-collateral instrument. A custom maximum selects isolated margin; removing it selects cross. The read reports account-wide one-way position mode. Unequal side leverage, hedge mode, account-wide margin-model switches and an unstated effective maximum are unavailable. |

Futures acknowledgements
retain the native parent `cliOrdId` or trigger `clientId`; history and private
events retain the native parent independently of the conditional selector and
child IDs. Spot acknowledgements supply no parent client ID, so that field
remains absent until a native history or stream row states it. Shared event
attribution uses `parent_client_conditional_id`; an unstated parent belongs to
`foreign`. Native trailing forms retain the `TRAILING` selector kind, including
subsequent edits and cancels on the same REST routes.

Futures conditional, ordinary amend and native batch place/edit replies carry
returned order observations through `identity_reads` to the shared financial
recorder. Execution-only replies retain their stated pre-execution order
observation and child IDs. Native execution rows omit the execution time and
commission required by `FillRecord`, so they
appear individually in `refused_rows`, each naming the instrument its row
states; the acknowledgement and native child identities remain available.
Recording problems accompany the result. Spot submission replies state no
financial rows. These mappings follow Kraken's
[send-order](https://docs.kraken.com/api-reference/order-management/send-order),
[edit-order](https://docs.kraken.com/api-reference/order-management/edit-order)
and [batch](https://docs.kraken.com/api-reference/order-management/batch-order-management)
response schemas; private venue acceptance remains unverified.

Private histories bind the original account UID, wallet, ownership, instrument,
window, filters, operation and page size in their continuation. The authenticated
client selects the configured served account; native derivative UUIDs are not
compared with EXI's local account UID. Native row UIDs are checked against the
native response header. Spot's fixed native pages are split at the requested
page size. Continuations retain the current native cursor and consumed row IDs
until that page is exhausted, then advance to Kraken's next cursor. This applies
to orders, conditionals, ledger entries and same-account transfers.

Futures history has its own 100-token pool replenished over ten minutes.
Account-log costs depend on count; futures batch cost is `9 + instruction count`.
These use the shared scheduler and transport admission. Estimates pace EXI's
own work; consumer attempts are charged and the venue decides acceptance.
Public calls do not inherit these private quotas. The legacy rate-state selector
does not expose the separate history pool.

## Additional private events and scope

An explicit opt-in admits conditional updates on Spot executions and futures
open-orders-verbose, and signed Spot ledger entries on balances. Native parent
client IDs establish namespace ownership while payload selectors retain native
conditional IDs. Parent/child links use venue-stated references; a missing link
or owner stays unproved. That source's client-ID mapping clears on reconnect.
Events with an unproved conditional owner do not pass a namespace filter.

Spot execution status updates may omit `order_type` and `symbol`. Ordinary
status rows need neither field to be skipped by the fill decoder. Conditional
updates use the instrument, kind and parent client ID already stated on that
connection when those fields are omitted. Those facts clear on reconnect.

An unchanged subscription keeps its existing payload vocabulary. Sources,
epochs and failure boundaries remain under the existing supervisor. A futures
cancel notification without its order/time keeps the existing reconciliation
behavior rather than receiving a made-up source time. Position-history stream
kind remains unavailable: the admitted existing feeds provide current positions,
not the position-history record. Account-log/notification subscriptions and
export polling/download have no additional selected mapping in EXI.

Withdrawals, address generation/management, cross-account transfers,
sub-account or venue-key management, Earn, new loan/convert/RFQ products,
institutional/Embed and additional private product lanes remain excluded.
Cancel-on-disconnect and other new account actions have no selected RPC.
Read-only address lookup is unsupported.

## Verification limits

The [test suite](../operations/test-suite.md) judges retained public WebSocket
and history replies with independent source facts and planted defects. Private
venue acceptance is outside the suite.

Every private route above has documentation, signing/shape review and compilation
evidence only. Authentication, permissions, field spelling, pair/account binding,
correlated venue acceptance, fills/fees, monetary effects, durable read-back and
private reconnect behavior have not been exercised against Kraken.
