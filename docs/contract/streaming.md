# Streaming contracts

EXI streams normalized market data, book snapshots and private account facts:

- `MarketDataService.StreamMarketData` for normalized public market data;
- `MarketDataService.StreamBook` for native-level snapshots of one live book;
- `ExecutionService.StreamPrivateEvents` for authenticated account facts and the
  private stream's own state.

The public stream makes continuity explicit. A live socket tells you that bytes
can arrive now; it does not prove that no event was lost before now.

This page covers the wire behavior. The Rust queues and worker
supervision are described in [Stream implementation](../implementation/streams.md).

## Public interest lives on the stream

A `MarketStreamRequest` is the stream's whole interest:

```text
StreamMarketData(consumer, demand_class, feeds[FeedDemand])
    → one admission per feed
    → current status of each admitted feed
    → live events, gaps and connection statuses
```

`consumer` is a name for logs; it grants nothing. `demand_class` is `TRADING`
or `ORDINARY`, and a feed is acquired as trading while any trading stream
demands it. Each `FeedDemand` names one distinct `FeedKey`, whether EXI may
conflate it for this stream, and for a REST-polled feed or a depth snapshot read
over REST the `refresh_interval` the consumer asks for. An interval on any other
feed, including a snapshot the venue pushes, is refused. A Kline feed's demand
may also ask for its [open-span candle](#open-span-candle).

The first items are one `FeedAdmissionResult` per requested feed, in request
order. Each feed is admitted or refused on its own; a refused feed carries a
problem and never affects another feed. Closing the stream releases its
interest. A consumer that changes its feed set opens a new stream.

A stream's items are an event, gap, reset or connection status of an admitted
feed, with sequence identity `(producer, FeedKey, feed_sequence)`, or the
answer to its open-span demand, which has none. A depth delta
feed's stream also carries the events, gaps and connection statuses of its
paired snapshot feed, the one with the same instrument and depth, in venue
order. Each `NormalizedMarketEvent.source_channel` names the venue feed the
event came from; in particular, `SOURCE_CHANNEL_OKX_TRADES` comes from OKX's
individual `trades-all` channel and carries one record per trade rather than
aggregated trades.

EXI sends current continuity observations and new live events. There is no
replay or resume cursor. A disconnected consumer marks its local projection
stale and opens a fresh stream. The server cannot know which events that
consumer received before the connection ended. The consumer keeps the loss
visible and rebuilds from its own authoritative data where necessary.

## Conflation and overflow

A feed declared `conflatable` may have its one unread value replaced by a newer
value that supersedes it. The replacement carries
`conflation.superseded_feed_sequences`, the exact range it replaced. Values
supersede one another only when they are current states, full depth snapshots,
or updates of the same unfinished candle; for any other feed the flag has no
effect.

Status items are coalesced whatever the flag. A feed's newer
`FeedConnectionStatus` replaces its unread one, and a newer `FeedGap` without
`missing_feed_sequences` replaces an unread one with the same cause and
recovery. Either replacement happens only among the feed's status items queued
since its last event, and the newer item takes the older one's place in the
queue, so the feed's order against its events holds. A gap that names missing
sequences is never replaced. A venue reconnecting over and over therefore
leaves each of its feeds with its latest connection state and gap instead of
filling the queue.

A stream whose queue cannot take an item it may not conflate or coalesce ends
with one gap for that feed: cause `SUBSCRIBER_OVERFLOW`, recovery
`TERMINATE_STREAM`. Only that stream ends.

## Open-span candle

A `FeedDemand` on a Kline feed may set `open_span_candle`. The stream then
receives at most one `open_span_candle` item for that feed, after its
admission and current statuses. EXI reads the venue's candle for the span open
when the stream was admitted, once over REST at the stream's demand class:

- `candle` is the venue's candle for that span with `is_final` false, and
  `observed_at` is when EXI received the answer (`RECEIVE`).
- `problem` stands for the candle when the venue's answer lists none for that
  span (7652, `UPSTREAM`, `TERMINAL`) or the read failed or was deferred (the
  historical-Kline problems, including EXI's postponement). `observed_at` is
  `RECEIVE` when the venue answered and `PRODUCER` when it did not.

The item carries no producer or feed sequence. It reaches only the stream that
asked, so every other stream's events and feed sequences are unchanged. EXI
leaves the candle out once an event of that span or a later one has reached
the stream; the stream then has the venue's own value. Later venue events
follow as usual. A stream that does not set the field receives no such item and
causes no read. Setting it on any other family refuses that feed as
`REJECTED_INVALID` with problem 7653.

## Gaps and resets are normal contract data

A gap may come from the source, decoder rejection, connection replacement, EXI
restart, subscriber overflow, network interruption, or fact queue overflow.

The recovery disposition tells the consumer whether to continue, terminate, or
reset from a snapshot. EXI relays depth unchanged, so a depth gap says only
that the chain broke; the consumer rebuilds from the next snapshot. EXI
currently sends no `FeedReset` items. `FeedConnectionStatus` reports connection
and continuity separately. Do not derive either one from WebSocket state.

## Subscribe to private account state

`SubscribePrivateStreamRequest` names:

- the read context with an explicit execution context;
- one exact account;
- one or more wallet/market scopes.

There is no cursor. A private item is an event, a status or an
`AccountCorrection`, and EXI keeps no delivery obligation beyond the live
stream. A correction reports tracking evidence, not a venue fact. After the
correction notices, EXI publishes the resulting account snapshot once per
wallet as an account-update event.

Each `PrivateEventEnvelope` carries the full account and wallet scope and one
fact: a balance, position, account or transfer update, a `FillRecord`, an
`OrderRecord`, an `OrderAbsent` or a `PrivatePositionPatch`. Balance and
position patches carry their native source time; balance patches also say
whether the values are deltas. Missing patch fields remain unchanged. See the
generated [private-stream schema](schema/private_stream.md) for the full payload
definitions.

## Private-stream states

| State | Meaning |
| --- | --- |
| `CONNECTING` | The session is not established |
| `REPAIRING` | One bounded repair round is running |
| `CURRENT` | Events are being published under the current stream epoch |
| `DEGRADED` | The stream is running with a problem |
| `CLOSED` | The private stream is closed |

Each `PrivateStreamStatus` describes one venue private source: the wallet and market pairs
in `scopes`, and that source's state, stream epoch, last private sequence,
optional repair reason and typed problem. A subscriber receives the status of
every source covering a scope it asked for, and an event carries the epoch of
the source that produced it. A down source, a rejected frame or a gap changes
only its own source.

Startup, reconnects, rejected frames, source-sequence gaps, venue-fresh reads
and the hourly correction trigger a round for that source; see
[tracking](../governance.md#tracking). A rejected frame keeps the epoch,
and the frame's events that decoded on their own still apply. A venue
authentication refusal closes the source with that problem, and the source
does not retry. Subscribing starts no repair, and a subscriber that falls
behind has only its own stream ended.

`AccountFreshness.gap` and `record_problem` describe the scope of the read or
event that carries them: the source carrying that wallet and market, and the
facts of that instrument. A record problem names the fact the store did not
record. A fact the store refuses appears only on reads that name its
instrument and fact kind, never on the source status.

The state is an observation of EXI's own operating state. It gates no mutation,
and whether an unavailable private view may carry a new entry is the owning
consumer's trading-policy decision.

## A successor continues its predecessor's feeds

EXI's rollout handshake can start a new EXI beside the running one. The new
process, the successor, reads a startup plan naming the running process, its predecessor.
For each feed a consumer asks the successor for, the successor subscribes to
the same feed on the predecessor and opens its own venue connection.

Until a feed hands over, the successor relays the predecessor's events and
statuses unchanged, with the predecessor's producer, sequences and connection
epochs. A consumer that reads both EXIs during the move drops the overlap by
`(producer, feed, feed_sequence)`, as for any repeated delivery.

With [strict control](../implementation/streams.md#strict-handover), the
deployment commits a proved set while both processes run. It checks each
consumer's exact delivery checkpoint before stopping the predecessor.
Without strict control each feed hands over on relay end.

For a continuous handover the successor publishes a
`FeedConnectionStatus` on its own namespace with continuity `CONTINUOUS` and
`succession` set: the predecessor's namespace and the last predecessor sequence
it relayed. Every later event is the successor's own. No venue event is missing
or repeated across the two namespaces. The handover point comes from venue
identity: a trade's id, a final candle's open time, a depth event's venue
sequence where every connection shares it, or else the event's whole normalized
content. An identifier alone cannot join conflicting payloads.
[Coinbase spot](../venues/coinbase.md) and [Kraken futures](../venues/kraken.md#futures-book-feed)
number each connection on its own, so their depth events join by content.
Strict control requires an uninterrupted seed at the cut. In ordinary mode, once
the delta feed of a book a consumer cannot carry across connections by its venue
sequence hands over, the successor subscribes the book again on its own
connection: the successor's snapshot follows the handover, then its deltas
continuing it. Those books are Coinbase spot's, Kraken futures' and
[Kraken spot's](../venues/kraken.md#spot-book-checksum), which carries no
sequence. A consumer that proves such a book by its sequence seeds the
successor's book from that snapshot; a consumer that follows the `CONTINUOUS`
succession keeps its book and applies the snapshot
([rollout handshake](../implementation/streams.md#rollout-handshake)).
A shared venue sequence that runs straight on from the last relayed event to the
successor's first own one also joins the two streams, except for trades where
several events can share a sequence. REST-polled values, and
pushed BBO, mark, index, funding, open-interest and ticker values without a
venue sequence, continue from the first one newer than the last relayed one.

When a feed's two streams cannot be joined, the successor hands it over with a
gap instead: a `GAPPED` status (`RESET_REQUIRED` for a depth delta) and a gap
with cause `CONNECTION_REPLACED`, problem 7636. When the successor's own
connection for the feed is down, the status is that connection's, with its own
state and problem. A consumer treats either as a reconnect.

Leave the predecessor's stream before the predecessor stops. A consumer still
reading the predecessor after a feed hands over receives each later venue
event twice, under two producers.

## When transport ends

Gap, reset, status, and problem items are contract data. A gRPC stream
error or a clean socket close is only a transport event.

A public disconnect is a consumer-side gap even if the venue connection stayed
healthy. The consumer opens a new stream with its whole feed set.
A private consumer resubscribes and restores its picture and fills from EXI's
read surfaces. Neither stream replays missed events.
