# KuCoin

KuCoin serves public spot and futures data. Its private lane uses Classic
spot, cross margin and funding wallets. Futures execution is unsupported; UTA
private accounts and other product lanes are unsupported. The implementation
is under `crates/exi-venues/src/venue/kucoin/`.

## Public spot renewal trial

The public session retires at 23 hours. The standalone `kucoin::run_shadow`
entry point opens one candidate a minute before retirement. The caller keeps
the standalone signal true only while no process succession is underway.
Losing that signal cancels the candidate and any outstanding snapshot reads.
The gateway continues to use the ordinary session driver. Only the incumbent
sends events to the consumer, including the connection end at retirement.

The shared rotation driver mirrors demand and checks acknowledged topics.
It compares every candidate observation with the corresponding suffix of the
incumbent stream. Trades must agree on native ID, economics, source time and
sequence, including the number and order of repeats. A depth comparison
requires a fresh [snapshot](#depth) and a matching sequence of deltas that
continues past it. If the snapshot predates the candidate stream, buffered
incumbent deltas must cover each sequence up to the shared range. The same
sequence check applies before and after that boundary. Both sockets must
report a common delta beyond the seed. A quiet topic, missing seed or
unsupported family stays unproved. Withdrawing and readmitting a topic ends
the comparison so a late acknowledgement cannot prove the new subscription.

The comparison holds up to 8,192 observations with a combined input size of
4 MiB across both sockets and all topics. Each pair releases its space as
soon as it matches. Depth retains the verified sequence. Trades retain one
charged copy of each distinct ID and its economics so a conflicting repeat
cannot pass. A missing snapshot or mismatch leaves that topic unproved.
A refusal, overflow or connection failure ends the trial while the incumbent
continues serving.

The report separates cumulative input bytes from peak buffered count and
input size. It records snapshot attempts, decoded seeds, the count of
incumbent deltas used before the shared range, the first time all current
topics aligned and how many still match at retirement. It names each
unproved topic and the reason. Changing demand clears that first match.
The next one still measures time from launch.

The candidate uses the same token authority and rate pool. The trial adds
one token request and at most one full snapshot request per active depth
topic with candidate data.

## Live candles

KuCoin's spot and futures candle topics never mark a candle final. EXI
publishes each candle with `is_final=false` and publishes no final. A consumer
reads the closed candles from KuCoin's history through EXI.

## Depth

EXI builds the spot and futures books from the venue's level 2 increment
topics and joins each to a REST snapshot by KuCoin's own
procedure. The snapshot can answer ahead of the stream, so the first deltas
after it can carry sequences the snapshot already contains. The book discards
a delta whose `sequenceEnd` is at or below the joined snapshot's sequence and
applies the first delta that passes it. KuCoin states the rule for
[spot](https://www.kucoin.com/docs-new/3470068w0.md) and
[futures](https://www.kucoin.com/docs-new/3470082w0.md).

The spot seed is UTA's credential-free full-depth answer,
[`GET /api/ua/v2/market/orderbook?tradeType=SPOT&symbol=…&limit=FULL`](https://www.kucoin.com/docs-new/v2/rest/ua/get-orderbook).
It holds the venue's whole spot book, so EXI keeps every level the snapshot
lists and marks both sides complete with no price boundary; a touch that moves
past the deepest seeded level no longer invalidates the book. The answer
states an integer `sequence` and rows `[price, size]` with no per-row sequence
and no time, so the book carries EXI's observation time and no venue time.
Futures keeps `GET /api/v1/level2/snapshot`.

KuCoin's join example also ignores the change rows at or below the snapshot's
sequence inside a delta whose range straddles it. Each spot change row
carries its own sequence, so the book drops a straddling row at or below the
seed's sequence and applies the rows the seed has not reached. A futures
change row carries no sequence of its own, so a straddling futures delta
applies whole.

A spot change row whose price is 0 is a sequence-only update: the
[level 2 guide](https://www.kucoin.com/docs-new/3470068w0.md) says to ignore
the row and advance the sequence. EXI drops the row while decoding, so the
message keeps its sequence and no zero-price level reaches a book or the depth
relay. A change row whose size is 0 removes the price it names.

## Public history

`GetHistoricalTrades` reads Classic's recent spot or futures trades. It retains
native trade IDs when published, sequences, nanosecond source times and taker
sides. Spot quantities are base assets; futures quantities remain contracts in
this typed history. A window older than the observed recent page returns a
terminal retention problem. Neither current snapshots nor portal files replace
older trades. The
[spot guide](https://www.kucoin.com/docs-new/rest/spot-trading/market-data/get-trade-history.md)
and [futures guide](https://www.kucoin.com/docs-new/rest/futures-trading/market-data/get-trade-history.md)
describe these recent-only sources.

`GetHistoricalIndexPrices` reads Classic index observations. The catalog's
`indexSymbol` and quote asset prove the requested index identity. The response
retains the venue's millisecond granularity. `GetHistoricalIndexPriceKlines`
reads UTA index OHLC for the corresponding native contract. An index is not an
executable instrument, and an index candle is not a mark candle.
See the [index guide](https://www.kucoin.com/docs-new/rest/futures-trading/market-data/get-spot-index-price.md)
and [UTA candle guide](https://www.kucoin.com/docs-new/v2/rest/ua/get-klines.md).

`GetHistoricalMarkPriceKlines` reads UTA `MARK_PRICE` candles.
`GetHistoricalRateKlines` reads `PREMIUM_INDEX`, preserving economic rates
including negative values. Neither reader invents volume. UTA weekly opens are
Monday; the retained Classic trade-candle reader keeps its Thursday calendar.
Each close is derived from its own next interval boundary. UTA's short-interval
retention is checked before acquisition: the official [UTA candle guide](https://www.kucoin.com/docs-new/v2/rest/ua/get-klines)
states that futures intervals below eight hours begin on 2025-01-01. Classic
trade candles and UTA mark candles refuse an earlier window with
`OUTSIDE_VENUE_RETENTION` and that derived boundary. Unsupported intervals
remain a separate refusal.

The funding reader serves UTA settlement history through `GetHistoricalFundingRates`, from
`api.kucoin.com`: the futures host answers that route with 404. Its one normalizer
also accepts the retained Classic response shape. It preserves the native
contract, settlement time and published rate; it does not substitute
predictions or premium candles. UTA returns at most 100 newest-first rows, so
a full answer continues from its oldest timestamp until the requested window
is exhausted. See the [UTA funding guide](https://www.kucoin.com/docs-new/v2/rest/ua/get-history-funding-rate.md).

`GetHistoricalOpenInterest` reads UTA's interval history for one futures
instrument. Quantities stay in the documented contract unit. The source's
interval-specific retention and launch boundary are checked before the read.
See the [OI guide](https://www.kucoin.com/docs-new/v2/rest/ua/get-futures-open-interest.md).

Native limits, retention and weights live in the KuCoin declaration and
readers. These reads use the shared acquisition and query-bound continuation
seams. Native same-time identities are retained at inclusive boundaries.
Financial tokens follow [EXI's decimal rule](../governance.md#facts).

Live open interest and open-interest history are polled. Open interest is
`openInterest` from `GET /api/v1/contracts/{symbol}`, in contracts, converted to
base quantity; the read states no time, so the event carries none. History
reads UTA's three newest interval rows (`pageSize=3`, interval `5m`, `15m`,
`30m`, `1h`, `4h` or `1d`). KuCoin states a bucket's row seconds before the
mark candle that starts with it, and a row of the interval still open is not
known to be final. EXI therefore publishes the newest listed bucket whose
interval had ended when the read's last answer, the candles, arrived. A read
that wakes on a boundary publishes the bucket that ended there, so each bucket
arrives just after its interval ends, one interval after its bucket time. A
read at another time, such as an EXI's first read, whose rows arrive before a
boundary and whose candles arrive after it publishes the bucket that ended at
that boundary, from a row answer that reached EXI up to one candle round trip
before that bucket's interval ended. A read that lists rows but none whose
interval has ended is refused.

KuCoin states no quote value, so EXI multiplies open interest by the open of
the UTA `MARK_PRICE` candle that starts at the bucket time, tagged `DERIVED`.
EXI asks for the candles once the rows have arrived, for the window from three
intervals before that moment to that moment by EXI's clock. The published
bucket's interval had ended when the candles' answer arrived, which is within
EXI's REST request timeout of the request and far less than an interval after
it, so the bucket started before the request. It started after the window's
start unless KuCoin's newest rows lag by more than two intervals. A published
bucket whose candle that window does not list is refused as a malformed frame.

KuCoin publishes no public liquidation, taker-volume, long/short-ratio or
top-trader-ratio source, live or historical. Those four futures cells are not
applicable; taker volume can be computed from the
archived KuCoin trades where a reader needs it.

KuCoin supplies no admitted historical BBO, book snapshot/delta, standalone
mark observations, ratio, taker-volume, liquidation or continuous-contract
source for these calls. They return typed unavailable results. A current
snapshot or candle close does not manufacture one of those facts.

`GetMarginTerms` and `GetRiskTiers` read Classic isolated USDT perpetual tiers from
public `GET /api/v1/contracts/risk-limit/{symbol}`, using the catalog's native
contract symbol. Bounds are notional values in the settlement currency.
This public read enables no futures execution. The
[catalog guide](../guides/catalog.md#read-margin-terms-and-risk-tiers)
explains the method facts and optional tier values.

The isolated method includes the opening taker fee, reserves no closing fee,
and computes held initial margin as entry value divided by leverage.
Principal maintenance uses each held side's marked value and selected tier,
with no tier deduction. Each declared fact carries its KuCoin source URL.
The maintenance citation uses KuCoin's
[supplemental notice](https://www.kucoin.com/announcement/nl-kucoin-s-supplemental-notice-on-the-optimization-of-the-isolated-margin-calculation-formula),
which excludes estimated funding fees. Its liquidation fee is separate; the
public tier reader supplies no clearance-fee rate.

The [opening-cost rule](https://www.kucoin.com/support/48142946141513) declares
`INITIAL_MARGIN_AND_ENTRY_FEE_WITHIN_AVAILABLE`: order value divided by
leverage plus the opening taker fee, without an exit reserve. The published
`50 USDT` order at `10` times leverage and `0.06%` taker fee costs `5.03 USDT`.

Tier selection remains `UNPUBLISHED` because KuCoin's published isolated-margin
schedule uses each side's entry value together with the user's selected risk
level, which the public schedule does not determine. Available balance remains `UNPUBLISHED`:
its notice gives the mixed cross/isolated formula, but the cited account
example has no positions, orders or frozen funds. Resting-order loss and
automatic hedge-close treatment need account measurements.

## Classic private operations

Ordinary spot and cross-margin orders use their own Classic HF routes. Margin
requests explicitly select cross margin and the requested native borrow/repay
side effects. Fee reads, balances, passive deposits/withdrawals and explicit
margin borrow/repay keep their existing paths.

A market order row carries no price and no time in force. KuCoin states a
market order with price 0 and its default `GTC`, and says time in force does
not apply to market orders
([order by clientOid](https://www.kucoin.com/docs-new/rest/spot-trading/orders/get-order-by-clientoid)).
A limit order row with `timeInForce` `GTT` remains a refused row, because
KuCoin's order documentation mis-states the expiry parameter's units.

KuCoin sizes a market order by `size` or by `funds`, the amount of the priced
asset, which is the quote currency
([add order](https://www.kucoin.com/docs-new/rest/spot-trading/orders/add-order)).
EXI reports a market row that states a positive `funds` and no positive `size`
as a quote quantity and a market row that states a positive `size` as a base
quantity. A market row that states neither is refused.

`GetExecutionConstraints` reports 200 active spot orders per pair; KuCoin also
documents a shared account allowance of 2,000. The spot catalog's
`feeCurrency` supplies the ordinary commission asset for both order sides.

Own-wallet transfers use `POST /api/v3/accounts/universal-transfer`. EXI
returns the acknowledgement's `orderId` as the transfer reference, with status
absent and EXI's observation time. It makes no follow-up ledger read.
`GetTransfer` is not declared; a ledger entry is not a lookup by transfer ID.

EXI supports native spot batch placement, spot alteration, bounded closed
order and ledger reads, conditional reads/cancellation, transfer quotas, key
permission information and sub-account inventory. Batch responses are matched
by native client ID. An unnamed result carries a transport refusal with an
uncertain effect; it is not assigned to an item by position. Per-item batch
`read_back` requests refuse before placement in this mapping. Native alteration
returns the new order identity and an acknowledgement, not a fabricated fill
or terminal result. A one-legged stop requires matching leg and conditional
client IDs because Classic has one native clientOid. OCO placement cannot
honor independent leg client IDs in the current request shape, so it refuses
before dispatch. Native OCO records can still be read and canceled.

Order history requires an instrument and checks the status-specific retention
before dispatch. Namespace filtering uses the contract's client-ID authority.
Ledger history is whole-account only where the venue cannot prove consumer
ownership. It retains native wallet identity, signed asset movements and
business kinds; missing correlations imply no settlement or ownership. Spot HF
ledgers retain seven days and margin HF ledgers three. A window reaching before
the applicable boundary returns a typed refusal identifying its unavailable
part before dispatch, including when a continuation has aged past retention.
See the [spot ledger guide](https://www.kucoin.com/docs-new/rest/account-info/account-funding/get-account-ledgers-tradehf)
and [margin ledger guide](https://www.kucoin.com/docs-new/rest/account-info/account-funding/get-account-ledgers-marginhf).
Conditional `stop` reads select current untriggered orders; `oco` selects the
native OCO list. Both preserve a returned `clientOid` as
`parent_client_conditional_id`. Placement acknowledgements retain the same ID
when returned; the Classic margin stop reply includes it, while the spot reply
states only a native order ID. Neither read claims complete terminal stop history.

Classic open orders, external transfer history and loan history walk the
venue's pages.
Each answer names its own page, and that page must be the one EXI asked the
venue for; an answer naming another page is refused. The walk continues on the
page EXI read, never on the page the answer claims, so an answer that names a
page the venue did not serve stops the walk instead of keeping it running. A
walk also checks the caller's deadline between pages, so a call nobody waits
for stops rather than spending the account's REST budget to its end.

The Classic spot and margin sources are supervised separately. Native
`tradeType` separates their order and stop frames. Opted-in conditional events
keep native IDs, statuses and source times in whole-account subscriptions.
When a frame states `clientOid`, its conditional record retains it as the parent
client ID for the shared namespace rule.
The [stop channel](https://www.kucoin.com/docs-new/3470139w0) supplies no client
ID, so a named-namespace conditional subscription receives a typed refusal
before events. Ordinary fills still require the
existing authoritative fill read; a stop notification proves no fill economics.
Ledger and position-history event kinds remain unavailable without an admitted
source.

There is no current Classic ordinary batch cancel/edit or conditional edit
mapping. Interest history omits the principal required by `GetBorrowInterest`.
Wallet ledgers do not document the exact directional pairing required by
`GetTransferHistory`. These calls refuse rather than invent fields or emulate
commands. `GetAccountLedger` exposes the ledger facts that can be represented.
An explicit key-generation selection returns a typed refusal before the active
key-info reader is called. Omitted generation selects the active key; key
material is never returned.

Spot trade history keeps filled orders for seven days, and futures trade
history retains up to three months, so a fills recovery whose window starts
earlier than the venue's stated boundary reads from it and reports the typed
refusal naming the first instant the venue still serves.

## Connection rules

The spot and futures servers a public token names answer a permessage-deflate
offer by accepting it, then send every message uncompressed: on 2026-12-01, none
of 6,326 messages on three connections carried the compressed bit. An offer
would give each connection a compression codec and save nothing, so EXI's
public connections make none.

## Account configuration

The neutral account-configuration contract admits only a futures or unified
wallet scope. KuCoin's admitted execution lane uses the Classic spot, cross
margin and funding wallets; futures execution and UTA private accounts are not
served. Its venue declaration therefore does not declare account configuration,
and a neutral read or apply for a KuCoin account is refused as not declared.

## Evidence limits

The [test suite](../operations/test-suite.md) judges public stream and history
readers against retained venue replies. A funding capture containing only the
futures host's refusal cannot judge the UTA reader on `api.kucoin.com`; it needs
a capture of the addressed route. Missing observations remain unjudged.
Offline observations establish their selected inputs, not whole retention or
complete venue publication.

The private operations below has official-source and build evidence only:

| Operation | Evidence still absent |
| --- | --- |
| Margin orders, cancellation and fills | Native account permissions, accepted orders, fees and ordinary-fill economics |
| Spot native batch placement | Native item correlation, partial effects, lost replies and retry/idempotence behavior |
| Spot alteration | Replacement identity, cancellation effects and readback on the served account |
| Conditional placement/cancellation/reads | Trigger/cancel effects, child identities and stop client-ID behavior; Classic OCO guides also carry an abandoned marker |
| Order history | Native retention, ordering, cursor progress and consumer ownership on a served UID |
| Ledger history | Native pagination, signed movements, wallet migration and durable effects |
| Transfer quotas | Native source/destination availability and economic effects of a transfer |
| Key information | Authentication, served-UID binding, permissions and generation selection |
| Sub-account inventory | Master-account entitlement, native child identities and pagination |
| Private conditional events | Native subscription acceptance, wallet separation, reconnect and ownership correlation |

Compilation establishes neither venue acceptance nor trading readiness.
Withdrawals, address generation, account/key management, new loan/earn/convert
products and deferred private product lanes remain excluded.
