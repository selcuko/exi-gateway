# From feed demand to market events

Suppose a display and a recorder both need Binance spot ETH/USDT trades. Each
opens its own `StreamMarketData` stream naming the feeds it wants. EXI combines
the interest of every open stream, manages the venue subscriptions, and delivers
normalized events to each stream. Closing a stream releases its interest.

Three things happen along that path: EXI admits the requested feeds, subscribes
at the venue, and delivers events. An admission does not establish the other
two, so a feed can be admitted while its venue is still connecting.

## Opening a stream

A **feed** identifies the venue, market, instrument, event family, and required
parameters, for example a depth level or Kline interval. EXI validates the
complete `FeedKey` and never chooses parameters for the caller.

`MarketStreamRequest` carries the stream's whole interest:

| Field | Meaning |
| --- | --- |
| `consumer` | A name for EXI's logs. It grants nothing and sets no priority. |
| `demand_class` | `TRADING` or `ORDINARY`, declared by the consumer. |
| `feeds` | One `FeedDemand` per feed: the `feed_key`, whether EXI may conflate it for this stream, for some feeds a `refresh_interval`, and for a Kline feed whether the stream wants the [open span's candle](#the-open-spans-candle). |

The stream's first items are one `admission` per requested feed, in request
order. Each feed is admitted or refused on its own; a refused feed carries a
problem and never affects the others. A feed is refused when its key is
invalid, when EXI does not serve its venue, market, family or parameters, or
when its `refresh_interval` breaks the rules below.

On a miss in a loaded catalog, EXI offers the feed's exact venue and market to
the catalog discovery worker. Admission waits for at most one scoped catalog
read per missing scope, only if the worker can take it immediately. It never
waits behind a periodic sweep or sleeps for a REST budget or venue deferral.
An instrument still absent after a successful read is refused as
`REJECTED_INVALID`, with catalog problem 7619. A symbol retained as a catalog
metadata rejection is still known. Before discovery loads that scope, or when
the worker is busy or the read fails or is deferred, ordinary admission
continues without a membership refusal or refresh error. A truly unlisted
instrument can therefore be admitted when the hand-off is declined. The
existing parameter and venue checks still apply.

The refusal lasts for that stream. After the venue lists the instrument, open a
new stream: admission refreshes a missing entry and admits the listed feed.

```mermaid
sequenceDiagram
    participant Consumer
    participant EXI
    participant Venue
    Consumer->>EXI: StreamMarketData(class, feeds)
    EXI-->>Consumer: One admission per feed
    EXI-->>Consumer: Current status of each admitted feed
    EXI->>Venue: Subscribe
    Venue-->>EXI: Venue event
    EXI->>EXI: Normalize and sequence
    EXI-->>Consumer: Market event
```

After the admissions come the current connection status and open gap of each
admitted feed, then live items. A connected socket alone does not show that
usable data is arriving; read each feed's connection and continuity state.

A consumer that wants a different feed set opens a new stream and closes the
old one. A feed stays acquired while any open stream or book view demands it.

## Classes

A feed is acquired as trading while any trading stream or trading book view
demands it, and as ordinary otherwise. EXI serves trading work first: trading
and ordinary topics use separate venue sessions, each venue's queues keep part
of their room for trading, and REST budgets keep part of the remaining venue
capacity for trading reads while trading demand exists. The part is a quarter
unless the EXI's operator sets
[`EXI_TRADING_HEADROOM_DIVISOR`](../operations/configuration.md#process-settings).

A class change does not replace a live venue session. A feed that becomes
trading keeps its session, and that session's frames take the trading share of
the queue while any feed on it is trading.

`GetHistoricalKlines` also takes a `demand_class`. A trading read waits only for
a deferral the venue stated. An ordinary read is metered against the ordinary
share, so a recorder's backfill cannot spend the room trading reads need. When
the call carries a gRPC deadline, EXI waits for that deferral or budget to free
if it frees before the deadline. Without a deadline, or when it frees later, the
read returns a rate-limit problem with `retry_after`.

## Refresh intervals

EXI reads nothing on its own schedule. Two kinds of feed are read over REST,
and each is read at the shortest of its key's `snapshot_cadence` and the
`refresh_interval` every open stream declares for it:

- a REST-polled feed, such as Binance futures open interest or taker volume;
- a depth snapshot read from the venue's REST book, such as Binance's
  1,000-level book or MEXC's 2,000-level spot book.

Either kind needs a `refresh_interval` when its key names no
`snapshot_cadence`. A `refresh_interval` on any other feed is refused,
including a depth snapshot the venue pushes on its stream: that snapshot
arrives when the venue sends it, and EXI does not time it. A REST depth
snapshot also arrives whenever its delta chain starts or recovers; see the next
section.

Every response is relayed, including one that repeats the previous value.
Polled events carry connection epoch 1: a REST poll has no connection. When a
read fails, the feed's connection status carries the problem:

| Failure | Connection state | Gap item |
| --- | --- | --- |
| The venue answered with an error | `CONNECTED`, with the venue's HTTP status and body excerpt | None |
| The venue or EXI's own budget deferred the read | `CONNECTED`, with the wait | None |
| No answer arrived | `DISCONNECTED` | `NETWORK_INTERRUPTION` |
| The answer could not be decoded | `CONNECTED` | `DECODER_REJECTION` |

A feed whose reads keep failing is read at a doubling interval, at most hourly,
until one succeeds. A public HTTP 418 or 429 with a `Retry-After` is recorded
as the venue's deferral; EXI sends no public read to that venue and market
until it expires.

## Depth deltas and snapshots

EXI relays depth as the venue sends it. A depth delta stream carries every
delta in venue order with its source sequences, and also the events, gaps and
connection statuses of its paired snapshot feed (the same instrument and
depth), so the snapshots that anchor the chain arrive in the same order the
venue produced them.

A depth product is one depth per side. These are the only depths EXI admits
live, for both the delta and the snapshot family unless the row says
otherwise; the book (`StreamBook`) uses the deepest of each venue and market:

| Venue | Spot | Futures | Snapshot |
| --- | --- | --- | --- |
| Binance | 1,000; 5,000; snapshots alone at 5, 10 and 20 | 1,000; snapshots alone at 5, 10 and 20 | 1,000 and 5,000 REST read; 5, 10 and 20 on the stream |
| Bybit | 50; 1,000 | 50; 1,000 | On the stream |
| OKX | 400 | 400 | On the stream |
| MEXC | 20; 2,000 | 20; 1,500 | 20 on the stream; 2,000 and 1,500 REST read |
| Kraken | 100; 1,000 | Complete native depth | On the stream |
| KuCoin | 100 | 1,000 | REST read |
| Gate | 100 | 100 | REST read |
| Coinbase | Complete native depth | Complete native depth | On each market's stream |

A complete native product uses `depth_extent=native_full` instead of
`depth_levels`. These fields are mutually exclusive. A consumer that stores or
replays the feed keeps that extent; a full ladder has no invented finite cap.
Coinbase spot checks native connection counters across all envelopes. An
instrument's own subsequence can skip those counters without a book gap;
reconstruction uses its represented capture order and retains native numbers.
A [Kraken futures](../venues/kraken.md#futures-book-feed) sequence proves a
chain within one connection and joins nothing across connections.

Binance's and MEXC's products of one market share one delta stream, so they
carry the same deltas and differ only in the snapshot that anchors them. MEXC
uses a 2,000-level spot REST snapshot. A Binance spot read at
5,000 costs 250 request weight against the venue's 6,000 a minute.

For a product whose snapshot is a REST read, EXI reads one when a chain starts
on a connection and after each loss of continuity, and publishes it on the
paired snapshot feed with the delta connection's epoch. Deltas keep flowing while that read runs, so
some deltas precede the snapshot they follow. A consumer joins them: it drops
deltas whose last sequence is at or below the snapshot's and applies the rest
in order. Failed snapshot reads are retried five times a second apart, then at
30 seconds doubling to ten minutes, and each failure is reported on the
snapshot feed.

When a delta does not continue its chain under the venue's sequence rules, EXI
sends a `gap` with cause `SOURCE_SEQUENCE` and recovery `RESET_FROM_SNAPSHOT`
before relaying that delta. Kraken's books also carry a checksum: an update the
ladder cannot take is relayed unchanged after the same gap, and only that
book's topic is subscribed again so the venue sends a fresh snapshot. A delta
the venue's rules call stale is relayed and is not a gap. EXI sends no `reset`
items.

A delta feed is `CONTINUOUS` only once EXI has proved its chain: by the
venue's own snapshot on the stream, or by a REST snapshot whose sequence
reaches the first delta relayed since continuity was lost. A new connection, a
source gap, a session exit and a refused frame each lower the feed to
`RESET_REQUIRED` until the next proof. A REST snapshot that is older than
those deltas proves nothing, and EXI reads again.

MEXC futures sends its 20-level snapshot on a channel of its own,
`push.depth.full`, several times a second and in no order with the merged
delta ranges of `push.depth`. Such a snapshot proves a chain that lost
continuity, but it never moves a continuous chain: a snapshot a few versions
behind the deltas is not a gap. The venue's declaration says which markets
send snapshots this way.

`StreamBook` does this joining for its views; see the book's own stream.

## Closed candles from Coinbase, MEXC, Kraken spot and KuCoin

These streams never mark a candle final. EXI publishes each of their candles
as the forming one, with `is_final=false`, and publishes no final for it. It does not
read the venue's history to confirm a close. Binance, Bybit, OKX and Gate keep
their stream's close flag.

A consumer of these feeds closes a candle itself, at the boundary or at the
next candle's first update, or reads the closed candle with `GetHistoricalKlines` after
the interval ends. A history read reports the venue's values at the time of
that read; closure does not imply that the venue cannot revise them.

MEXC spot admits nine intervals and refuses the `8h` its stream offers,
because its historical reader has no `8h` and no closed candle could ever be
read for it.

## The open span's candle

A Kline stream's first event is the venue's next frame, which on a quiet
instrument waits for its next trade. A stream that sets `open_span_candle` on
a Kline feed's demand gets the span's candle at once instead: EXI reads it from
the venue once over REST when the stream is admitted and sends it as one
`open_span_candle` item, marked forming. The
[streaming contract](../contract/streaming.md#open-span-candle) states the item
and its problems.

Each venue's REST candle answer lists the span still open, so the candle is
the venue's own. Retained REST captures of each venue's open-span candle
answer show the row that opens the span arriving before the span ends:

| Venue | Spot | Futures | Evidence |
| --- | --- | --- | --- |
| Binance | Yes | Yes | Retained answer; the row's close time is after the receive time |
| Bybit | Yes | Yes | Retained answer, with the venue's `time` before the span ends |
| OKX | Yes | Yes | Retained answer; the row states `confirm` `0`, which [OKX documents](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-candlesticks-history) as uncompleted |
| Gate | Yes | Yes | Retained answer received before the span ends; spot also states its window-closed flag `false` |
| KuCoin | Yes | Yes | Retained answer received before the span ends |
| MEXC | Yes | Yes | Retained answer received before the span ends |
| Coinbase | Yes | Yes | Retained answer; futures also states the venue's `usOut` time before the span ends |
| Kraken | Yes | No Kline feed | Retained answer received before the span ends; Kraken's [OHLC documentation](https://docs.kraken.com/api/docs/rest-api/get-ohlc-data/) states that the last entry is the current, not-yet-committed timeframe |

KuCoin's [candle documentation](https://www.kucoin.com/docs-new/rest/spot-trading/market-data/get-klines)
states that no candle is published for an interval without trades, so there an
open span with no trade yet answers with problem 7652, never a candle EXI
builds. The stream then waits for the venue's first frame, as without the
demand.

## Reading the stream

| Item | Meaning and consumer action |
| --- | --- |
| `admission` | The answer for one requested feed. Only the first items of a stream. |
| `event` | A normalized market event. Process its payload and keep its sequence progress. |
| `connection` | A feed's connection and continuity state. A problem invalidates cached state and unfinished candles even when the connection state is `CONNECTED`. |
| `gap` | Lost or unprovable continuity for one feed. Follow the stated recovery. |
| `open_span_candle` | The answer to this stream's open-span demand for one Kline feed: the venue's forming candle, or the problem that stands for it. It has no feed sequence. |

Keep the producer identity, exact feed key, and last processed feed sequence.
The producer identifies the running EXI instance; the sequence records how far
this consumer got within that feed. Keep financial values as exact decimals
through storage and display.

The event reaching a consumer establishes delivery to that consumer. For a
recorder, storage is another step: receiving an event, queuing its rows and
the store's acknowledgement are separate.

## When a consumer falls behind

Each stream has its own queue of at most 16,384 records and 16 MiB, so a
consumer that stops reading cannot make EXI grow without bound. At 1,362 items
per second, the busiest capture stream measured, the record bound holds about
12 seconds of a consumer that stops reading.

A feed declared `conflatable` may have its one unread value replaced by a newer
value that supersedes it: a newer BBO, mark, index, funding, open-interest or
ticker state, a newer full depth snapshot, or a newer update of the same
unfinished candle. The replacement moves to the back of the queue and its
`conflation.superseded_feed_sequences` names what it replaced. Nothing
supersedes a trade, a liquidation, a depth delta or a metric history point, so
`conflatable` changes nothing for those feeds.

When an item cannot be queued and nothing it may replace is queued, the stream
ends after one `gap` with cause `SUBSCRIBER_OVERFLOW` and recovery
`TERMINATE_STREAM` for that feed. Other streams are unaffected, and EXI logs a
warning naming the consumer and feed. Reopening does not recover the lost
range; the consumer records the gap and restores from its own authoritative
data.

## Reconnecting after a drop

Public streams have no replay. Open a new stream with the whole feed set. The
admissions and the current gap and connection statuses precede live events;
they describe EXI's upstream observations, not what a disconnected consumer
received.

When its stream ends, a consumer treats its cached quotes as stale and drops
unfinished candles until fresh observations restore them. Reopening a stream
does not fill a missed window; repairing stored history is separate work
through EXI's history reads.

When EXI shuts down, every stream delivers what is already queued for it and
then ends with `UNAVAILABLE`. The replacement has
a new producer identity; call `GetIdentity`, compare versions, and open new
streams.

## Where a failure lands

A failure is charged to the smallest scope that owns it. A venue frame EXI
cannot decode gaps the feeds its envelope names, or the feeds of its session
when the envelope names none (MEXC spot's protobuf frames). A subscription the
venue refuses by topic reports `CONNECTED` with problem 7630 and `GAPPED`
(`RESET_REQUIRED` for a depth delta), without a network gap. That refusal
remains the feed's latest status across disconnects and reconnects; the feed
emits no other items until its subscription is acknowledged or its data
arrives. Another refusal updates the problem at the new connection epoch.

An attributable acknowledgement or the first data on that connection restores
the feed with `CONNECTED`, the replacement problem and a
`CONNECTION_REPLACED` gap at that connection's
epoch. Continuity remains `GAPPED` until delivery resumes; a depth delta
remains `RESET_REQUIRED` until its snapshot anchors the chain. Healthy
neighbours still report `RECONNECTING` with `NETWORK_INTERRUPTION`, then
`CONNECTED` with `CONNECTION_REPLACED` when acknowledged or when data arrives.
The connected status precedes the first data event. A later acknowledgement
for an established topic publishes nothing. A topic first added after a session
reconnect gets new-feed status, without a replacement gap. Replacement history
resets when the session is replaced or exits. Batch acceptance
establishes every topic of that batch. An unsubscribe acknowledgement
establishes none.

| Venue | Refused topic subscribed again on reconnect? | Subscription acknowledgement attribution |
| --- | --- | --- |
| Binance | Yes | Request ID identifies a hot-subscription batch; URL boot topics have no acknowledgement. |
| Bybit | No for an explicitly named refused topic; otherwise yes | Request ID identifies the batch; an unidentified reply gives active topics connection-level status, without clearing attributed refusals. |
| OKX | No for an attributed argument refusal; otherwise yes | Request ID identifies the batch; all its arguments must resolve before accepted topics are reported. |
| Kraken | No for an attributed refusal | Spot request ID or futures topic key identifies the topic. |
| KuCoin | Yes | Request ID identifies the topic. |
| Gate.io | Yes | Channel and payload identify the topic. |
| MEXC | Yes | A full spot topic echo or an unambiguous futures family identifies the request; ambiguous families and send order do not. |
| Coinbase | Yes | Spot membership establishes the requested batch; futures request ID identifies the topic. |

The table applies to spot and futures. A removed topic stays refused until a
new session subscribes it and receives an acknowledgement or data;
disconnecting and reconnecting the same session does not restore it. Releasing all demand for
the topic and requesting it again also starts a new subscription.

Topics whose acknowledgement cannot be attributed retain connection-level
status. A refusal that names no topic changes only that session's statuses and
network gaps; it removes no subscriptions. A subscription with no
acknowledgement times out 10 seconds after the session sent it, and a ping
with no answer times out at its answer deadline. The session reports each
timeout when its deadline falls due. A connection attempt that does not open
within 10 seconds ends as a failed connection and is retried on the reconnect
backoff. An acknowledgement timeout also
retains its problem status, `NETWORK_INTERRUPTION` gap and existing retry
policy; it does not retain a refusal across reconnects. Attribution remains
available for a late reply on the same connection. Data restores continuity
without an acknowledgement; a depth delta still needs its snapshot. A feed
the venue adapter cannot subscribe, or an event EXI cannot publish, is reported
on that feed. A session that exits reports its feeds and starts again after a
delay of 1 second doubling to 60. Only a failure of the venue's own acquisition
machinery restarts that venue's lane, and no other venue is touched.

For the contract-level gap semantics, see
[Streaming contracts](../contract/streaming.md). For the implementation, see
[Stream implementation](../implementation/streams.md).
