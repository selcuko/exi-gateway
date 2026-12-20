# Stream implementation

Public market data and private account data share the gRPC boundary, but their
internals solve different problems. Public streaming has to fan out high-volume
events within bounded memory. Private streaming has to rebuild the account
projection after gaps and reconnects.

The consumer-visible rules are in
[Streaming contracts](../contract/streaming.md) and
[From feed demand to market events](../guides/market-data.md).

## Public path

Boot builds this path for every configured venue:

```mermaid
flowchart TB
    G[StreamMarketData] --> D[DemandManager]
    G --> H[MarketStreamHub]
    D --> S[VenueSubscriptionDriver per venue]
    S --> A[VenueAcquisitionLane per venue]
    A --> P[PublicFramePipeline]
    P --> H
    U[PublicSupplementPoller per venue] --> H
    H --> C[Subscriber queues]
```

| Module | Job |
| --- | --- |
| `demand` | Per-feed admission, each open stream's class and feeds, book interest, and the derived class of every demanded feed |
| `subscription` / `acquisition` | Turn demand into venue subscriptions, run sessions, and track each depth chain |
| `public_pipeline` | Decode frames, publish events, and report feed problems |
| `market_stream` | Assign feed sequences and build conflated replacements |
| `market_hub` | Sequence and fan out each event, keep each feed's current status, and register streams |
| `subscriber_delivery` | One stream's bounded queue and its conflation |
| `depth_sequence` | The venue rules that say whether a delta continues its chain |
| `supplement` | REST polls and depth snapshot reads through the shared REST budget |

A `StreamMarketData` call admits each requested feed on its own, registers the
stream's class and admitted feeds with `DemandManager`, and registers a
subscriber with the hub. Dropping the stream drops both registrations. A feed's
class is trading while any trading stream or book view demands it.

For each admitted Kline feed whose demand asks for its
[open-span candle](../contract/streaming.md#open-span-candle), the handler
starts one read once the subscriber exists. `HistoricalKlineService` takes the
venue's time, asks the venue's kline request for the one-candle page of the
span open then, through the public REST budget at the stream's class, and keeps
the row that opens the span. The span comes from the venue clock that history
reads share; the candle itself is read for that stream alone and never cached.
The subscriber's queue records the newest candle open it has queued for that
feed, so the hub can leave out a candle the venue's own frames already
overtook.

The hub sequences each event and pushes it to subscribers under one lock, so a
feed's events reach every subscriber in sequence order whichever task produced
them. A depth snapshot also reaches the subscribers of its paired delta feed.

Each fully parameterized feed keeps its own counter for the producer's lifetime,
including while nobody demands it. When acquisition and the last subscriber
release a feed, the hub drops its publication tracking and statuses after every
allocated event has been published; it retains only the feed key and counter
state. Reopening the feed continues that counter, not another feed's higher
number. A new producer starts new counters. This does not replay events or prove
that the venue published nothing while the feed was inactive.

## One lane per venue

Each venue has one `VenueAcquisitionLane`. It owns its queues, sessions, depth
chains and their snapshot reads, and REST poll cycle. The hub, demand manager
and REST authority are shared, with one producer identity and one sequence
namespace per feed.

Trading and ordinary topics use separate WebSocket sessions, so a blocked
ordinary session cannot hold up a trading session on the same venue. A topic
has one upstream session even when several streams demand it. A class change
does not replace a live session. Each session carries trading priority while
any feed on it is trading and returns to ordinary when none is; the lane
changes only the queue share its frames take.

Each command and event queue holds at most 1,024 records. While a venue has
trading demand, trading keeps the queue's records divided by
`EXI_TRADING_HEADROOM_DIVISOR` and can use other free slots; ordinary work
occupies the rest. At the default divisor, 4, trading keeps 256 and ordinary
work can occupy 768. Frames share one FIFO, preserving their order. A full
session command channel replaces that session rather than blocking the lane's
receive loop.

The REST scheduler distinguishes trading market data from ordinary polls and
history. Venue, IP and public endpoint budgets reserve the capacity left after
the existing safety reservations, divided by the same divisor, while the venue
has trading demand: one quarter by default
([configuration](../operations/configuration.md#process-settings)). Ordinary
reads, including a consumer's ordinary history read, are metered and cannot
spend that room; a trading consumer read is refused only by a deferral the
venue stated. Trading market data cannot spend the private-session, clock,
cancellation, or reconciliation reservations.

### Depth chains

The lane follows every depth delta feed's chain without holding a delta back.
For each delta it applies the venue's declared rules in `depth_sequence`: a
stale delta is relayed and ignored; a delta that does not continue the chain
first publishes a `SOURCE_SEQUENCE` gap and is then relayed. A decoder can also
report a chain it saw break by a check the sequences cannot show; Kraken's
checksum is one. Kraken's decoder then drops its ladder, relays the venue's own
update, and the lane subscribes only that book's topic again.

A chain is published as `CONTINUOUS` only when proved: by a snapshot the venue
sends on the stream, or by a REST snapshot whose sequence reaches the first
delta relayed since continuity was lost. Every report that lowers a delta
feed's continuity, and every new connection, starts a new loss.

Whether a depth product's snapshot is a REST read is the contract's per-product
fact (`public_depth_acquisition`), not a venue setting: all of KuCoin's and
Gate's, all of Binance's except the 5/10/20 partial books, and MEXC's 2,000 and
1,500. Gate joins its 100-level absolute-update stream to a sequence-bearing
REST snapshot. For such a product the lane reads a REST snapshot after each
loss once a delta has arrived to prove it against. Where one delta stream serves several products,
the venue's decoder labels each delta once per active product
(`ActiveDeltaDepths`), so each product keeps its own chain. It
retries a failed or unproving read five times a second apart, then at 30
seconds doubling to 600 seconds with per-feed jitter. A read taken before the
latest loss does not prove the chain. A failed read is the snapshot feed's
problem. The book's resync request asks the lane for a fresh read the same way;
on Kraken, OKX and Coinbase it subscribes the book's topic again, and on Bybit
(which sends its own snapshots without per-topic resubscription) it replaces
the session.

### REST polls

The lane's `PublicSupplementPoller` reads each REST-served feed at the shortest of its key's
snapshot cadence and the refresh intervals open streams declare, and nothing
else. A failed read is retried one second later. The delay doubles for each
further consecutive failure, up to an hour; after it passes the feed's
interval, the feed is read less often than it asked. A success resets it and
rejoins the cadence. The short first retry keeps a transient failure at the
start of a feed's life from leaving the feed unread for a whole interval. A
read EXI's own REST budget defers is not a failure: the feed is asked again
once the budget allows, at least a second later, with no problem reported and
its failure streak unchanged. The poller classifies each read as trading or
ordinary from the declared demand of the feed, or of the delta feed a snapshot
anchors.

A poll plans every due read before its first fetch. A read whose decode needs a
second request, such as KuCoin's open-interest row and its mark candle, plans
that request again once the first has answered, so a time window in it ends at
EXI's clock after that answer even when a boundary passed between plan and
fetch. It covers what the first answer stated unless EXI's clock is behind the
venue's by more than the venue's delay in stating it.

### Failure scope

A lane charges each failure to the feed or session it belongs to:

| Failure | Charged to |
| --- | --- |
| The venue adapter cannot subscribe a feed | That feed, reported once until it leaves demand |
| A subscription or REST poll for a feed its venue adapter looks up in a catalog that is still loading | Nothing: the feed stays pending and no problem is reported. The subscription is tried again after 1 second doubling to 64, the REST poll each second |
| An event EXI cannot sequence or publish | That event's feed |
| A frame the decoder refuses | The feeds its envelope names, else its session's feeds; on Kraken a refused snapshot re-subscribes only the named topics |
| A Coinbase spot frame for a subscribed product absent from the catalog | The session's feeds receive a decoder gap. EXI requests a [catalog read](runtime.md) and replaces the session to obtain fresh snapshots |
| A Kraken update its ladder cannot take | That delta feed: a gap, the update relayed, and its topic subscribed again |
| A subscription refusal naming no known topic | That session's feeds |
| A session that exits | That session, started again after 1 second doubling to 60 |
| A REST read or snapshot read that fails | The feeds it served |
| A decoder that panicked | Its venue's lane, which restarts; the venue and market's decoder is rebuilt on the next frame |
| A book observation that panicked | Its book, marked stale with a resync requested; on a WebSocket frame or a REST poll also its venue's lane, which restarts |

The lane itself restarts only when its own machinery fails: a closed queue, a
poisoned lock of its own, or a panic inside the lane. A restart reports every
active feed of that venue and touches no other venue. A lane task that fails
outside that boundary is restarted alone as well. A failed shared dependency,
such as the hub lock, ends public acquisition as a whole.

A book observation runs inside the lane for a WebSocket frame and in the
lane's REST poller for a poll, so a panic there restarts the lane: every book
of that venue goes stale and resynchronizes, and for a WebSocket frame the
venue and market's decoder, which the observation holds, is rebuilt. A panic
in a book's snapshot read fails that read alone and costs only its
instrument. Either way the next holder of the book lock marks the panicked
book stale and asks for its resync; other venues and the acquisition worker
keep running.

## Memory is bounded, so continuity can end

`MarketStreamHub` retains no replay events. Each subscriber queue is limited to
16,384 records and 16 MiB.

A conflatable feed's one unread value can be replaced by a newer superseding
value, which moves to the back and names the sequences it replaced. Anything
else that does not fit ends that stream with one `SUBSCRIBER_OVERFLOW` gap,
delivered after what is already queued. The hub logs a warning with the
consumer, subscriber and feed when this happens.

## Rollout handshake

A process started with a [rollout handshake plan](../operations/configuration.md#rollout-handshake-plan)
holds a `Predecessor`. When a consumer's market-data stream is admitted, the
gRPC handler asks the predecessor for the same feeds, with conflation off, and
waits for its admission before the consumer's stream opens. `rollout_handshake.rs`
owns that relay and each feed's `FeedHandover`; `MarketStreamHub` keeps the
handovers under its own lock, so relayed items, own events and own statuses are
ordered by one mutex.

### Strict handover

The optional [control socket](../operations/configuration.md#rollout-handshake-plan)
accepts one newline-terminated JSON object per connection and returns one JSON
object followed by EOF. A process owns one attempt. Send
`{"action":"status","attempt_id":"transfer-1"}` to read its phase, producer
IDs (`predecessor` and `successor`), `cursors`, `reason` and `peak_bytes`.
Use those producer IDs and the same attempt ID on each command. A stale
attempt receives no reply.

1. Send `prepare` with `feeds`, the sorted canonical IDs of all demanded
   feeds. While `relaying`, retry after the missing evidence arrives. A
   quiet subscription needs activity because the relay carries no shared
   subscription watermark. A readiness log alone cannot authorize retirement.
2. In `holding`, poll `status`. The hub fixes the last delivered predecessor
   sequence and both connection epochs per feed, including paired snapshots.
   An empty snapshot cursor means no snapshot was relayed. Both inputs
   continue. The hub keeps later predecessor events in delivery order and
   checks the successor through the fixed boundary and against that backup.
   A trade needs an ID and matching economics. A shared trade group needs
   evidence of the next group. A forming candle cannot prove a close.
3. In `prepared`, save the complete cursor map before sending `commit`.
   The hub checks the proof and delivery capacity again under the delivery
   lock. It publishes succession markers and the successor suffix once,
   with snapshots before deltas. A lost reply calls for `status`. A
   `committed` result requires the same cursors and a delivery checkpoint
   from each consumer before the deployment stops the predecessor.
4. Send `abort` to abandon a hold. A changed subscriber, status, epoch,
   conflicting suffix, capacity shortfall or three-second hold timeout also
   aborts. The hub drains the backup in order and continues relaying.
   `aborted` and `committed` are final decisions. A lost relay can break
   the attempt. A missing reply, `broken` or `committing` authorizes
   neither retirement nor switching back.

The combined retained event budget is the subscriber byte limit.
`peak_bytes` counts encoded event bytes, including pending events at
prepare. Delivery also needs free queue records and bytes. Only lossless
subscribers can participate.

Coinbase spot and both Kraken books require a raw snapshot on the same
successor connection at the matched boundary before any suffix delta.
The hub does not interrupt acquisition to request one. If no such snapshot
arrives in time the whole attempt aborts. A snapshot taken after a missed
update cannot recover that update.

### Relay and handover on stream end

While a feed relays, the hub delivers relayed items unchanged and does not
retain relayed statuses for later subscribers. A new subscriber's first items
omit a relayed feed's own statuses. Own events and statuses go to the feed's
handover instead of to subscribers; a handover created after the own connection
already reported starts from that report. The handover matches own events
against relayed ones by venue identity: a trade's id, a final candle's open
time, a venue sequence, or else the whole normalized content apart from
identity, connection epoch, receive time and conflation. Only a sequence that
every connection shares (`DepthSequenceScope::InstrumentSequence`) is a venue
sequence here. Coinbase spot (`ConnectionOrdered`) and
[Kraken futures](../venues/kraken.md#futures-book-feed)
(`ConnectionInstrumentSequence`) number each connection's messages on their
own, so another connection can number the same event differently, and the
handover ignores the number for identity and order. A
[Coinbase spot level2 update](../venues/coinbase.md) with distinct engine
times also excludes the envelope's send time.

A matching native identifier requires equal payloads. Trades without an ID
use the full content comparison because several can share a sequence.
Before the first match the two subscriptions may start at different points.
After that match, an own event skipped by the relay or different payloads
under one identifier block retirement. A later match cannot clear that
failure. If the relay ends anyway, EXI reports a gap and releases the
unpaired own events before the remaining tail, subject to the same buffer
limit. A change of predecessor or a break in the relay's feed sequence also
precludes continuous succession.

REST-polled values, and pushed BBO, mark, index, funding,
open-interest and ticker values without a venue sequence, are compared by venue
time instead: each process observes them at its own moments, so the two
streams need not carry the same value. Own depth
snapshots and own unfinished candles taken while the relay ran are dropped: a
snapshot can be older than the relayed deltas, and each connection samples a
forming candle at its own moments. A consumer that proves a book's join by its
venue sequence cannot join the successor's deltas to the predecessor's book
where the contract says the book does not join across
connections (`public_depth_book_joins_across_connections`): Coinbase spot,
[Kraken futures](../venues/kraken.md#futures-book-feed), and
[Kraken spot](../venues/kraken.md#spot-book-checksum), whose book carries no
sequence. Without strict control, when the relay ends the successor asks for a fresh snapshot
of each such book (`DemandManager::request_feed_resync`), and acquisition
subscribes the book again on its connection, as it does to recover a broken book.
The venue answers with a snapshot numbered no lower than anything the connection
carried, and the deltas after it continue it, so such a consumer seeds the
successor's book from that snapshot. A consumer that follows a `CONTINUOUS`
succession keeps its book and applies the successor's snapshot that follows. A
succession that reports a gap is treated the same way: the depth delta's
`RESET_REQUIRED` status and the gap say the chain broke, and the successor's
fresh snapshot that follows seeds the book, so a gapped succession does not
leave it unseeded until the consumer reconnects. The venue's updates between
the unsubscribe and that snapshot reach no consumer, and no gap is published
for them.

A feed's own stream is live once its connection reports `CONTINUOUS` or it
publishes an event. Events relayed before that need no own copy: the own
stream never carries them and the consumer already has them. The same holds
when the own connection reports `CONTINUOUS` again after a disruption, as when
a new snapshot anchors its book; that report also clears the disruption, and so
does a new own snapshot or candle state. Copies from a disrupted own
connection cannot establish overlap for its replacement.

A live connection alone permits retirement only while there is no unmatched
traffic since it came up. When both streams must carry the same events,
the first match or a continuing sequence establishes overlap. The relay
can then lead temporarily. If both sides have pending events, readiness
waits for them to match or prove a continuing sequence. An overflow,
contradiction, disconnected own stream or unresolved disruption blocks
readiness. Retirement of a quiet feed still reports an unproved join as a gap.

Readiness judges the feeds the consumer explicitly demanded. The snapshot
paired with a delta feed remains in the relay and handover, but is not a second
readiness requirement unless a consumer explicitly demands it too. The delta's
own acquisition still has to become ready. This avoids holding the predecessor
for an undemanded snapshot after the delta stream is live. A later demand for
that same snapshot adds it to the gate. A demanded snapshot whose key has no
snapshot cadence can also be ready through its paired
delta: the snapshot's admitted relay must be continuous, and the explicitly
demanded delta must be ready with its own connection reporting `CONNECTED` and
`CONTINUOUS`. A relay gap, reset or disconnection removes that readiness until
the relay reports continuous again or supplies a whole snapshot.

This lets a failed supplemental anchor read leave readiness to the recovered
delta stream, without asking for another snapshot solely to retire the
predecessor. A consumer's separate refresh interval still schedules reads and
reports failures.
Snapshot keys with a cadence and snapshots demanded without their delta still
need their own acquisition. The handover outcome remains independent:
an unproved snapshot join is reported as a gap.

The hub logs `EXI rollout readiness changed` with the relay count and demanded
feed counts. Readiness to retire the predecessor is a nonempty admitted relay,
no refused feeds, and `ready: true` for every opened relay; the predecessor's
admission alone is not evidence of a live venue feed. The no-cadence snapshot
case above requires both relay continuity and the delta's own recovered
connection. Warnings do not reject a successor that passes readiness and
handover. At rollback
shutdown, the successor names each demanded feed still blocking readiness and
the reason the feed is blocked.

When the relay stream ends, each feed hands over immediately. It can continue
if nothing relayed since its own stream came up is unmatched, or if its first
own event follows the last relayed event's venue sequence (its stated previous
sequence, or its first sequence less one, is that event's last). Trade sequences
cannot establish this boundary because a group can contain several trades. Candles are
placed by their open time, not the trade ids they carry, and an own candle that opens one
millisecond after the last relayed candle closed continues it. The hub publishes the
`CONTINUOUS` status with
`succession`, then the own events the handover held, then sequences new events
as usual. A feed whose buffers passed the subscriber byte limit, whose own
stream reported a gap after its last match, or whose own stream passed the last
relayed event without matching it, hands over with a gap instead. A feed whose
own connection last reported itself not connected hands over at once with a
gap and that status. A feed whose own connection never reported and that has
nothing left to match, such as a paired snapshot no consumer demands, becomes
this process's own without a status. Each gapped handover's warning names its
cause and, when the own stream passed the relay, how many relayed events it
never carried. When the relay ends, the hub warns for each feed whose own
stream was not yet live. Once no relayed feed is left, the hub logs `every
relayed feed handed over` with the counts of continuous, gapped and released
handovers.

When EXI shuts down, `close_subscribers` stops delivery to every subscriber,
and each stream delivers what is already queued before it ends with
`UNAVAILABLE`, so a successor's relay carries everything its predecessor
published.

The depth chain check runs on decoded drafts before the hub, so holding own
deltas does not break it. EXI's book view observes only published events, so a
successor's book is stale after a handover until its next snapshot.

## Private path

Private work is scoped per venue private source. A source is one venue session
with its wallet and markets, such as Binance spot or Binance futures. Each
source runs its own worker loop with its own session, decoder, `PrivateStreamCoordinator`
(epoch, private sequence, state, repair reason and problem), account picture,
correction round and record problems. A down futures source, a rejected frame
or a sequence gap changes only that source.

Each venue session turns raw frames into `DecodedPrivateFrame` values. An event
that does not decode is listed in the frame's rejections and the frame's other
events still apply; the rejection is logged and reported on the source's
status, and the source repairs in the same epoch.

The source's worker applies its events to its picture and records the venue
facts. Startup, reconnect, sequence gap, a rejected frame, a venue-fresh ask and
an hour without any of these run that source's bounded correction
(`CORRECTION_FALLBACK_MS`). Its snapshot covers the balances, positions and
open orders of its wallet. The round task then compares the snapshot with the
live picture (`picture::fills_evidence`) and reads fills only for instruments
with an open order, a changed position, or a spot pair whose base and quote
holdings both changed, and for instruments with a fill or native execution
entry past the pending cap (below); the spot pairs come from EXI's catalog
copy. Each
instrument is read on its own: a failed read of one instrument stops only that
instrument, is named on the source's status, and leaves the others' coverage
to advance. A row the round's snapshot or open-order read could not express is
named there too, while the source stays current: the row stays in the picture
and reads of its scope answer it in `refused_rows`. A row that states an
instrument charges that instrument's reads of its wallet and whole-wallet
reads; one that states none stays charged to every read of the wallet. The
problem clears at the next round that refuses no such row. A fills failure
never fails the round's snapshot.

While the picture holds a refused open-order row, the next scheduled
correction comes no later than sixty seconds after the round that left it
(`PROMPT_CORRECTION_MS`). That round reads only the open orders of the wallets
whose picture holds a refused row, over the instruments the venue declares for
their private open orders. It reads no balances, positions or fills, and it
applies an order-only update: it replaces the refused rows and applies the
read's orders and absences, and leaves balances, positions, position refusals,
correction scopes, the last correction time and the gap flag as they were. It
publishes no balance update and cannot fail the source's repair status. A round
that refuses nothing clears the rows, and the ordinary triggers take over. The
floor caps the wait rather than moving a round earlier: a round the fills or
problem backoff already scheduled sooner still runs sooner and reads the whole
projection, and neither backoff changes.

The source keeps
what a round could not read (`FillsPending`): failed instruments, and moved
assets whose pairs the catalog could not name yet, for example before EXI's
first catalog read. The next round reads them, and while any remain the next
round comes on a backoff from 1 s doubling up to the hourly fallback. The
next scheduled round, a retry or the hourly fallback, is held on the monotonic
clock and starts when it falls due, so a wall-clock step does not move it. A
live WebSocket alone does not prove that no event was missed, and an
incomplete fill page leaves a gap.

A fact returned by a command reply or a read is recorded and published on its
source directly; the reply never waits behind a source's worker or correction.
Such a fact's write and publication run to completion even when the caller goes
away, so a command or read fact the record holds is always published. A source's
worker records and publishes its own events and its round's facts inline; of a
correction, only the round's venue read runs in its own task. A worker aborted
while awaiting a write or push can therefore lose that push. A later correction
re-records the same fill; the store answers that it already holds it, so the
lost fill push is not replayed. A write the store answered is already durable.
A new fill is one autocommit statement, the connection's
[prepared](runtime.md#startup-order) `INSERT`. Only a fill the store already
holds opens a transaction, which locks that row and applies the ownership,
execution metadata, venue quote and maker flag the repeat proves.

A source keeps one refused fact per instrument and fact kind, and at most 256.
A refused fact it keeps is logged, never retried, and reported as that fact's
record problem on reads that name its instrument and fact kind, such as fills
reads of that instrument; it is kept out of the source status. A refusal past
the one kept is counted on its own instrument and fact kind, with the
refusal's own problem and the count, and reported on reads of that instrument
and kind; it is not retried, it does not make its instrument correction
evidence, and it leaves the source settled. Each distinct fact is counted
once, so a fact a correction reads again is not counted again. To keep that
count exact, the source holds each counted fact's id and problem, not the
fact, for as long as it runs. A fact the store did not answer for is reported
on its source and written again at the source's next correction, in arrival
order; that exact update leaves the queue only after its own write succeeds,
and other updates of the same order keep their own entries. After the store
leaves one write unanswered, the source's worker queues its facts, correction
included, without contacting the store.
The next round flushes the queue before it reads the venue, so it reads with
every queued order recorded and writes each fill it reads in that round; it
flushes again before it applies what it read. The queue stays in the source's
state during a flush, so a flush that stops at any await loses no fact. A
flush stops at the first write the store does not answer; that fact and every
later one keep their place at the front of the queue, and the round still
reads the venue. A run of queued fills
is sent together on one connection, each its own statement, so their round
trips overlap; every other fact is sent on its own. An unreachable store
therefore holds the source's worker for two connect timeouts per round at most,
and a round that met it reports the store problem. The next round after such a
round comes on a retry delay of 1 s, doubling up to 30 s. A fact recorded on a
source that goes into its empty queue wakes the source's worker. If no round is
in flight and the queue still holds facts, the worker brings the next round
forward to that delay, so the queue does not wait for the hourly round: once
the store answers again, the next round writes it. A source's facts are those
of its stream and of the command replies and reads of its scopes. An
account-level record, a loan or transfer a command reply returned or a fact of
a wallet no source carries, wakes no worker; the next round of any of the
account's sources writes it.
When an older order update is written after a newer state the picture holds,
the venue message behind that state is written again after it, as received,
never a record merged from several messages. A fact of a wallet no source
carries is queued the same way.

A source queues at most 4,096 fills and native execution entries, and at most
8 MiB of them, encoded. A fill or native execution entry past that cap is not
held: the source counts it, reports a `dependency` record problem with that
count and the name of the oldest such fact on its status and on reads of its
instrument, ahead of any queued fact's own problem, and makes its instrument
correction evidence. The next correction reads that instrument from where its
recorded coverage ends, or from the oldest such fact's venue time when that is
earlier. Neither a fill nor coverage recorded since moves the read past that
fact, because coverage read before the fact arrived does not stand for it.
Only a complete window that a round started after the last such fact reads,
and whose every fact the store answered, moves the read on, and only when it
covers where the read starts. A fact the store refuses there is reported as a
refusal and does not hold the read back, because the store refuses it again on
every read. A fills read that returns only native execution entries cannot
record ordinary fills coverage, so its window moves on only evidence whose
every fact is a native execution entry, and only when the store answered every
entry in the window; a fill's evidence still waits for a window that proves
the ordinary fills were read. A row the venue answered that EXI cannot express
is refused with its reason. A refusal a dependency owns, such as a catalog that
has not been read, holds the read back, because a later read may express it;
while such a row stays, the problem and the gap stay with it. A refusal the
contract owns holds no coverage back, because re-reading the row gives the same
refusal: the round reports it on its fills problem beside the instrument and
advances coverage past it, and the fill stays absent from the record. The
evidence rule above is unchanged: a fill no queue kept holds its read from that
fact's venue time until a read answers every fact of the instrument, so a
contract refusal inside such a read keeps the evidence and its problem with it.
Coverage advances over a window whose every fact was recorded or refused by the
contract, so the record gains a fact the store did not answer for from the
venue ([Tracking](../governance.md#tracking)). The problem
the end of a read of the instrument that did not stop. A host clock behind the
venue's therefore keeps it until the read reaches the fact's venue time. The
read finds the fact only while the venue still serves its history. Order and
transfer updates are always queued, because no correction reads them again.

Where the venue documents a fills-history boundary, the recovery reads from
it: the window's start moves to the boundary, the round reports the typed
refusal naming the instrument and the first instant the venue still serves,
the pre-boundary evidence retires with that refusal instead of waiting for a
window that can never cover it, and the fills backoff does not requeue the
instrument, because the boundary does not move on retry.

The evidence outlasts a restart. Each instrument's evidence, whether every
fact it holds is a native execution entry, the name and venue time of its
oldest fact and where its read starts, is kept in
`private-overflow.json` under EXI's state root
([where state lives](../operations/configuration.md#where-state-lives)),
outside Postgres, because Postgres is the store that did not answer. Each
change is written to a temporary file, synced, and renamed over that file
before the source drops the fact or relies on the change. When a write fails,
the source keeps the evidence and writes it again at its next fact past the cap
and at each round until a write succeeds; until then its problem adds that a
restart before the correction loses the evidence.

A queued fact makes its instrument evidence too, because the queue itself lives
in the process. When a fill or native execution entry goes into a source's
queue, the file names its instrument with the oldest queued fact's venue time,
written before the fact waits; an older queued fact moves the time, and a later
one changes nothing. The flush drops the instrument's entry once it has written
the instrument's last queued fact, so a recovered source does not read the
instrument for a fact it recorded. The entry may name a fact the flush has
since written, which only makes a restart read more. The instrument's queued
evidence shares the file's entry with the evidence of its facts past the cap:
the read starts at the older of the two times, and the entry leaves once
neither needs it.

A source takes up the evidence of its own instruments when it starts, after a
restart or a key change, and reads them at its first correction, under the rule
above. EXI logs each instrument a source takes up and, once the stored keys
load, each entry no served account's sources take up, such as one of an
account whose key is gone; no correction reads such an entry. A source's
problem then states that facts the store did not answer for are missing before
the source started, and counts only those since, because the count is not kept.

The file names its format version; a file without one is version 1. EXI
ignores a field it does not know, so a field a later EXI adds does not stop an
earlier one. An entry that covers queued facts says so; an entry without that
field covers only facts no queue kept, as a file an earlier EXI wrote does. A
file of another version, or one EXI cannot read whole, stops EXI at boot with an
error naming the file. It is never read as empty, because that would lose the
evidence; [Identity and status](../operations/health.md#private-overflow-evidence)
says how to recover. The queue itself is not kept: order and transfer updates
it held, and a fill or native execution entry whose venue time it cannot name,
die with the process. A queued fill or native execution entry the venue no
longer serves stays unrecorded once its instrument's read covers its time.

A source's picture keeps its newest 12,288 terminal orders and forgets the
oldest first; it never forgets a live order. A later fact about an order the
picture holds keeps the client order ID the picture knows when the fact states
none, and keeps the namespace the order was recorded under for the picture's
reads and the published event, so an update that omits the ID does not move a
known order to the foreign namespace. The picture applies the label its fact
carries instead of resolving the owner again; the store applies the same rule
to its row.
The store does not apply a live update over a terminal row, and its write
says when it kept an order terminal
that way; the picture then does not apply that update to an order it does not
hold, so a late live update does not reopen a forgotten order. The update is
still published. A correction does not apply its open-order read to an order
the picture forgot while that correction was in flight. When no correction is
in flight and the store does not answer the write, the picture cannot know
that the order ended: a late live update of a forgotten order then shows it
open until a correction's open-order read omits it and its identity read
answers.

A venue authentication refusal stops that source's retries and closes it with
the refusal; picture reads and venue-fresh reads of its scopes answer the
authentication failure. Only the venue's own credential code counts; a bare
HTTP 401 or 403 without one keeps the reconnect backoff. Subscribers read from
one bounded broadcast. A subscriber that falls behind has its own stream ended;
no source reconnects and no other subscriber sees a change.

The stream state gates no mutation. A consumer that must not act on an
unavailable private view decides that from the reported state and its own
trading policy.

One raw execution frame decodes into facts rather than a report: a `FillRecord`
when the frame reports an execution, and an `OrderRecord` when it reports the
order's state and cumulative quantities, under the frame's full account and
wallet scope. A frame that reports only a per-execution quantity produces the
fill fact alone, because the order's executed and quote quantities derive from
the execution facts EXI holds rather than from a claim the frame does not carry.

## Worker failure and shutdown

`ExiSupervisor` runs both public acquisition and private account workers. An
unexpected exit is logged, waits the configured reconnect delay, and starts a
new connection epoch when retry is allowed. A private source whose session
task exits unexpectedly closes with that problem while the account's other
sources keep running, and restarts on its own after the private reconnect
backoff with a new epoch.

Shutdown ends every public stream with `UNAVAILABLE` before draining the hub
and signals private workers through the shared shutdown watch. Nothing is
replayed; a consumer opens new streams on the replacement process.
