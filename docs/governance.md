<!-- doc-status: living -->

# EXI governance

This page says what EXI holds, what it does, what it never does, what a
consumer owes it in return, and how it treats venues. It describes behavior a
consumer can observe from outside, plus two constraints on implementation: a
venue is a plug-in, and logic exists once. The [contract](contract/overview.md) says what crosses the
wire, and the [implementation chapters](implementation/runtime.md) say how the current server does it.

## Status of this page

This page owns EXI behavior. Changes to its meaning need the operator's
approval; behavior outside EXI belongs to the page that owns it. The
[contract](contract/overview.md) is a versioned wire promise. A disagreement
between it and this page is drift to resolve through a contract release.

## What EXI is

EXI is the boundary between its consumers and the trading venues. A
consumer's venue streams, credentialed calls and venue REST reads all go
through it, and it turns each venue's own shapes into one typed contract.

It is dumb in one exact sense: it never states a venue fact the venue did not
state.
It is not passive: it watches the venue continuously and tells each consumer
what the venue said the moment the venue says it.

Three parties meet at the boundary, and each is the only authority on one
thing:

- The **venue** is the only authority on venue facts: whether an order exists,
  what state it is in, what filled, what the account holds.
- The **consumer** that sends a command, such as a trading engine or an
  operator tool, is the only authority on intent: what it asked for, why, and
  what it does with the answer.
- **EXI** carries commands out and venue facts in, keeps the venue facts it has
  seen, and holds no opinion of its own about an order's fate.

## What EXI holds

Beyond credentials, connections, in-memory copies of venue reads, its own
counters and the namespaces consumers register, EXI holds exactly three things
built from venue facts: two about an account and one about an instrument.

**The picture** is the current state of the account: balances, positions, for
a margin account its borrowings, and every accepted order with the last state
the venue reported for it. It is the
state EXI maintains so it does not have to ask the venue every time something
changes. Each venue event mutates it directly, and a full venue snapshot
replaces it at EXI's own cadence and after every stream gap
(§ [Tracking](#tracking)).

**The record** is the durable, lowest-level log of orders and fills, the rows
closest to the venue, written from what the venue reported. Each row carries
the namespace of the consumer whose intent it belongs to, or the foreign
namespace for an order in no registered space, so one venue account can serve
more than one owner and each owner reads back its own rows. A consumer keeps
its own higher-level ledger (lots, reservations, plans) above the record; EXI's
rows do not replace it.

**The book** is the current order book of an instrument, kept in step with
the venue's own book from the venue's depth stream, for every instrument at
least one consumer has asked for. It is the
account picture's twin for market data, updated as fast as the venue publishes
(§ [The book](#the-book)).

**Copies of venue reads**, such as the catalog, execution constraints, fee
rates and historical Klines, live in memory only, never on disk. Each answer
from a copy states when EXI observed it from the venue, and a failed refresh is
reported beside the copy, not hidden behind it. Whether a copy is fresh enough
is the consumer's decision. A copy never stands for "the venue has nothing
here".

**Registered namespaces** are consumer declarations, not venue facts. A
namespace is a set of client-order-ID prefixes per venue, which its consumer
registers with `RegisterNamespace`. EXI attributes every order and fill by
them (§ [Tracking](#tracking)). It keeps them in its Postgres store, so they
survive a restart, and loads them before it serves an account
(§ [The logic EXI owns](#the-logic-exi-owns)).

What EXI does not hold:

- **Intent.** A request the venue has not accepted is not an order. EXI writes
  no "an order was requested" row, and no read ever reports a request as a
  resting order.
- **Sent commands.** EXI keeps no durable record of commands it sent. If EXI
  restarts mid-command, it rebuilds the picture from a full snapshot, and the
  command it did not answer is the consumer's to settle
  (§ [What a consumer owes](#what-a-consumer-owes)).
- **A state of its own knowledge.** EXI reports venue facts and transport
  facts, each at its time (§ [Facts](#facts)). It has no "unknown",
  "ambiguous" or "indeterminate" to report, and a page, log line or field that
  says so about EXI is drift.
- **A health of its own.** EXI is a boundary made of independent parts, not one
  application with one health. It keeps no readiness, no service-wide or
  venue-wide state, and no list of what it can do for a consumer (§ [Scope](#scope)).

## What EXI does

### Facts

Every fact EXI answers or pushes is one of two kinds, each at a stated
time:

1. **A venue fact.** What the venue said, typed: an order record, a batch, a
   stream event, a balance, a refusal carrying the venue's own code and
   message, the venue's statement that it holds no order or no transfer under
   an id, or a book view selecting the requested native price levels from the
   venue's depth, at the venue's sequence. It carries the venue's time
   where the venue gave one, and the time EXI observed it where the venue
   produced no event, which is the case for "holds no order under this id".
2. **A transport fact.** The venue is unreachable, the stream is gone, a
   request was sent at `T1` and the connection closed at `T2` with no
   response, a book EXI cannot prove is in step with the venue's, stated with
   the sequence it was last current to. Each states what happened and when.
   Elapsed time never turns a transport fact into a venue fact.

There is no third kind. An inference EXI could draw from its picture or its
record is not a fact, and a response EXI cannot express in the contract is
reported as an internal failure with its reason, not dressed as either kind.

A value the venue did not state is a typed absence, never a value EXI fills
in: no default minimum notional, no transfer status, no count and no fee
rounding the venue did not give. A policy the venue does not publish, such as
how a consumer rounds fees, comes from the consumer's own configuration.

Every value EXI reports is one of three things:

1. **The venue's value**, with every financial decimal rounded half to even
   to at most 16 fractional digits at ingress.
   Excess precision does not refuse an event, row, chunk, or file. Executed
   and resting quantities may be off the venue's lot grid: keep the rounded
   publication, retaining float-noise snapping only within its error bound.
   Venue tick and lot rules still quantize requested orders.
2. **An exact derivation** from venue values or the market's fixed structure,
   labelled as derived where a value can be either. A calculation that is
   exact is not an estimate, and EXI makes it:
   a candle's close is its next open minus 1 ms, and a fill's quote quantity
   is its price times its quantity. A product with a possibly rounded factor,
   such as an average price, is not exact and is not reported.
3. **A typed absence.**

Financial derivations use checked exact arithmetic and round their result to
this same setting. The rounding rule applies to prices, quantities, fees,
economic rates, notionals and PnL. It does not change timestamps or identifiers.

EXI never reports a default, a guess, or an older value as a newer one.

### Scope

A failure is charged to the smallest scope that owns it: a row, an
instrument, a feed, a wallet source, a market, an account or a venue. It never
changes what EXI answers for another scope, and nothing venue-wide or EXI-wide
is derived from it.

- A batch answer carries every row EXI can express. A row it cannot express is
  refused on its own, with its reason, beside the others.
- A fact the record refuses is that fact's problem, reported with it. It does
  not make the record unavailable for the rest of the account.
- Each feed on a market-data stream is admitted or refused on its own. A
  failure is charged to the feed or the venue connection that failed; a venue
  connection that closes gaps the feeds it carried and no others
  (§ [The rest](#the-rest)).
- A private source's gap, failed correction or undecodable frame is charged to
  that source, and one instrument's failed fills read to that instrument. A
  consumer that falls behind has only its own stream ended
  (§ [Tracking](#tracking)).
- A venue whose configuration is bad at startup does not stop EXI. EXI logs
  the reason at boot, starts every other venue, and answers every call to the
  broken venue or scope with that typed configuration reason. A stored key that cannot be served at startup leaves only that account
  unavailable; EXI logs why and serves the other configured accounts,
  including accounts at the same venue.
- When a venue refuses an account's credentials, EXI stops retrying and reports
  that refusal on that account's calls. Other accounts and the venue's public
  surface are unaffected.

A failure is reported where it happens: on the call or stream it affects, with
its scope, and in EXI's logs. EXI also pushes its transport facts on a stream
for an operator's display: its public sessions, private sources, contained
authenticated origins, venue deferrals and consumer streams, each with its own
scope and time. No consumer reads that stream to decide anything. Nothing
summarizes EXI as a whole.

### Commands

EXI sends every order command over REST on every venue, including native
batches and conditional orders. It implements no WebSocket order route.

Place, cancel, cancel-all, cancel-replace, transfer, and the other mutations
the contract lists. A private command names its venue, account UID and
namespace, and EXI holds that account's credentials. One EXI serves several
accounts at the same venue: private reads, streams and commands route by
account UID, while public market data and transport limits stay shared.
An empty account UID names the venue's one account and is refused while the
venue serves several; an unconfigured UID is refused. A namespace or symbol
does not choose another account. Every answer retains the addressed account's
UID. EXI sends exactly
what it was asked to send and answers with the venue fact the venue returned:
the accepted record, an acknowledgement when the venue states only the order's
ids, or the refusal with the venue's code. A command that sets `read_back`
gets one order read after an acknowledgement. A cancel-all is scoped to the
caller's namespace by default; it cancels every namespace's
orders only when the caller explicitly names the whole account.

When the response does not arrive, because EXI's deadline on the venue request
passed, a gateway answered 5xx, or the connection reset after the request left,
EXI does not answer with a state name. If the venue is reachable, EXI reads the
identity itself and answers the command with that venue fact at the read's
time: the accepted record, or "the venue holds no order under this id". If the
venue is not reachable, EXI answers with the transport fact, and the consumer
reads the identity once it is. Either way the consumer receives a fact and
decides what it means for its intent.

EXI answers a command without sending it only for these reasons. Six are
EXI's own:

- The request is invalid under the contract, named by field.
- A client order ID the command carries is outside the caller's namespace: it
  starts with none of the prefixes the namespace registered at that venue, or,
  for a caller naming the foreign namespace, it starts with a prefix another
  namespace registered. A cancel by the venue's own order ID carries no client
  order ID and is sent.
- EXI has not yet loaded the registered namespaces and stored keys from its
  store. Until it has, every call that resolves an account, a read included,
  answers with the store's unavailability, a retryable problem, while public
  data is served. An EXI with no store configured serves no account and keeps
  the not-declared refusal below.
- The record cannot be written, because a fill the venue reports with nowhere
  durable to receive it would be a destroyed financial fact.
- The call names a scope EXI does not serve: a venue without credentials, a
  wallet or market EXI does not track, an account that is not EXI's, or an
  operation the venue does not declare. The answer is a typed not-declared
  refusal, never a retryable outage. A venue
  whose configuration was bad at boot answers with its typed configuration
  reason (§ [Scope](#scope)).
- A place or cancel-replace leg whose price or base quantity is off the
  instrument's tick or step grid. EXI captures that grid on demand from the
  venue's public instrument data, for every venue and market that declares
  placement, without a fee read. When EXI holds no copy or its copy is suspect,
  the command itself triggers a new capture; a failed capture refuses the leg
  with that failure, and a leg off the grid is refused and marks the copy
  suspect, so the next leg captures again.

The last reason is the venue's: when the venue has said not to send until a
stated time, a ban or a retry-after, EXI answers at once with that venue fact
and does not send; every command until that time gets the same answer, and
when to try again is the consumer's. That is the venue's statement, not EXI's
view. An IP ban applies to public and signed REST calls on the market whose
API host stated it, through EXI's egress; the [venue guide](venues/index.md)
names which hosts share a market. EXI persists its deadline before returning
the refusal and loads it before starting venue work after a restart. A later
ban can extend that deadline, never shorten it.

Nothing else holds a command back. Private-stream state and the picture's
freshness are observations reported beside the answer. A command or read that
arrives while a venue circuit is contained is still sent, and if the venue is
still failing the answer is the transport fact from that attempt; containment
paces EXI's own probes, never a consumer's command. The same holds for EXI's
own count of request weight and order rate: when the count says the next
request would exceed the venue's limit, the request is still sent, and the
venue's answer, a refusal with a retry-after if that is what it says, is the
fact. The count is an observation a consumer can read.

A public history read, one of the catalog service's history calls, is the
one exception. Every EXI behind one egress IP spends the same venue limit, so
each EXI budgets a declared share of each venue's per-IP limit and keeps part
of that share for trading and account requests. Every client's requests count
against the share, including a client that names no id. A history read that
would touch the kept part waits for capacity within its deadline, then is
refused as EXI's own postponement, never as a venue answer. The same holds for
an endpoint the venue paces by its own published request window, which the
[venue guide](venues/index.md) names. Trading and account requests are sent as
above.

### Tracking

EXI subscribes to the venue's private stream for every configured account.
Tracking of an order starts when the venue accepts it: the acceptance carries
the venue's order id, and from then on the order has a lifecycle the venue
reports. EXI follows it from the venue's own events, on the stream or in a
read answer, through accepted, partially filled, filled, canceled, expired and
rejected. Each transition is written to the record with its venue time when
the venue states one, applied to the picture, and pushed to the owning consumer
at once. A venue-reported terminal status without a native terminal time carries
an explicit native-time absence and the separate observation time. Creation,
last-fill and receive times do not become terminal event times.
The state EXI holds for an order is the last thing the venue said about it.

An ordinary fill is recorded once under its full execution identity: venue,
account, wallet, market, instrument and venue trade ID.
EXI suppresses an unchanged fact with unchanged attribution, whether it
arrives on the stream or in a fills read. A proved attribution change may
publish the same execution identity again; it does not create another
execution. Consumers deduplicate financial application by that identity. There
is no separate ownership-correction event or delivery guarantee.

Some venues also report execution entries that are not ordinary positive
fills, including reversals and corrections. EXI retains those as separate
native execution-entry facts under their stable entry identity, with the
venue's entry kind, references and exact stated economics. It does not convert
an adjustment into a positive fill, infer an unstated link to another entry,
or apply an invented correction algebra. Ordinary fill identity and economic
meaning remain unchanged.

Balances and positions move the same way. When the venue reports that an
order filled and the account now holds 1100 USDT where it held 1000, the
picture becomes 1100 and that change is pushed to the owner at once, stamped
with the venue's event time. EXI does not read the venue first to confirm; a
stream event is the venue's answer, and reading again would only produce a
second venue answer for EXI to choose between.

The picture can miss an event. EXI corrects it when something says it may
have: EXI's start, a reconnect of the source's private session, a sequence gap,
a frame it could not decode, and a venue-fresh read. A source that sees none of
these for an hour is corrected then. No configuration sets either. Each
correction belongs to one venue private source:
its balance, position and open-order snapshots cover that source's wallet.

Fills correction reads only the instruments where the correction itself shows
that a fill may be missing:

- each instrument with an order open when the correction starts or open in the
  venue's answer, because only an order can fill;
- each position whose quantity the snapshot changed against the picture;
- each spot pair whose base and quote holdings, free and locked together, both
  changed against the picture. A trade moves both legs of its pair. A deposit,
  withdrawal or transfer between wallets moves one asset and names no pair.

After EXI starts, the picture is empty, so every holding and open position
counts as changed and is read once. Each instrument is read on its own, from
where its recorded coverage ends, and the correction names the completed
half-open time window. A fill or native execution entry that a source did not
record, whether past its queue or still queued when the source stopped, makes
its instrument read too, from no later than that fact's venue time, which can be
before recorded coverage ends; that evidence outlasts a restart. A fills read that fails, for one instrument or for all,
is reported on the source's status; the correction's balances, positions and
open orders still apply, and the source stays current. Evidence a correction
could not read, an instrument whose read failed or a moved holding whose pair
EXI could not yet name, is read by the next correction, which then comes after
one second, doubling up to the hourly fallback while any remains.
EXI records every fill the venue returns, including one outside the selected
set when a venue supplies account-wide history. An incomplete page or window
does not advance correction time or claim currentness. A holding does not imply
complete trade history. Where a snapshot differs from the picture, EXI applies
the venue value unless a newer comparable event arrived during the read, and
publishes a correction with both values and their honest clock kinds. The
correction notice reports tracking evidence; it is not a venue fact.

An open order the snapshot omits is not ended by the omission and does not
leave the picture: it stays there unchanged while EXI reads its identity from
the venue at once, and the venue's answer is what changes it: its terminal
record at the venue's time, or "holds no order under this id" at the time EXI
observed that answer (§ [Facts](#facts)).

Every value pushed or read from the picture carries two times: the venue time
of the last event applied to it, and the time of the last full snapshot it was
corrected against, the venue's time where the venue gave one and EXI's
observation time otherwise, stated as such. After a gap the picture says so
until the snapshot lands.

A namespace owns every client order id at a venue that starts with one of the
prefixes it registered there, so an order whose acceptance EXI never received
is still tracked: the venue's stream names it by client order id, and the first
venue event about it reaches its owner. An order whose id starts with no
registered prefix is foreign and is pushed under a namespace that says so,
which any consumer may subscribe to. Pushes about an order go to the namespace
that owns it; balances and positions are the account's and every namespace on
the account receives their changes.

EXI labels each fact from its client order id against the registrations it
holds when it records the fact. A fact recorded before the id's prefix was
registered is foreign; a later fact about the same order that states the id
carries the owner it names, and gives that owner and the id to the order's
record row when the row is foreign and states no id. A later fact that states
no client order id keeps the namespace the order was recorded under, and its
push goes there, so a known order is never moved to the foreign namespace.
A stored foreign fill that the venue delivers again once its owner is
registered is recorded again with the owner, a republished attribution change.

A push a consumer did not receive is not replayed, and EXI keeps no
per-consumer position in its stream. A consumer's reconnect is a gap on the
consumer's side: it reads the picture and the fills since the last venue time
it holds, keyed by trade id, and is current again. No cursor into EXI's
account stream exists, because the picture and the record already hold what a
cursor would replay.

That covers late acceptance too. A request can time out on our side, an
identity read at `T` can return "the venue holds no order under this id", and
the venue can still create the order after `T`. Neither answer was wrong; each
was the venue fact at its time. Tracking delivers the acceptance to the owner
the moment it arrives, and what the owner does with an order that appears
under an id it has already given up on is the owner's rule. EXI's part is
delivery.

EXI knows when a private source has lost its stream: a disconnect, a
reconnect, a sequence gap where the venue numbers its events, or a frame it
could not decode. It signals the gap on that source's status, to every
consumer of a scope the source carries, with the last venue time it holds,
then runs that source's snapshot and fills correction and pushes what the
venue answered. A gap, a failed correction or a rejected frame is charged to
its source, one instrument's failed fills read to that instrument, and a
consumer that falls behind has only its own stream ended; none of them changes
another source's state, epoch or events.
Re-reading the venue after a gap refreshes facts about orders the venue holds.
The gap correction never asks the venue about requests the venue has not
accepted, and never closes one; the only identity reads EXI starts on its own
are the four named in § [The logic EXI owns](#the-logic-exi-owns).

The mechanics that keep the picture sound are bookkeeping, not judgment.
Events apply in venue order. An event older than the state it would change is
still written to the record and pushed with its venue time, but it is not
applied over that state. A fill applies once, by trade id; an order update
applies once, by order id and venue update time. A snapshot replaces balances,
positions and every order it lists rather than merging them, and an open order
it omits is held as described above until the identity read answers.

### The book

EXI keeps one book per instrument that a consumer has asked for, and keeps it
in step with the venue's book by the venue's own protocol: a full snapshot,
then every change the venue publishes, applied in the venue's
order. The book EXI holds is what the venue said the book was as of the last
change applied, and nothing else. EXI keeps the raw book as deep as the venue
publishes it; every view a consumer asks for is derived from that one raw book
and never kept as a second book. Each venue and market's deepest native depth
product is available beside its shallower ones, and the book uses the deepest;
a public book never depends on an account's credentials, so KuCoin spot's book
uses its credential-free full-depth product.

A consumer subscribes to a **view** and names the number of native price
levels per side and the fastest rate at which it wants pushes. Full depth is
a view like any other: every level EXI holds. EXI preserves the venue's exact
prices and quantities; it does not group or round price levels. A consumer
whose display needs grouped levels groups them itself, exactly.

Book views are an explicit opt-in. A BBO or raw-depth subscription does not
implicitly subscribe to the book service, so a consumer that takes only BBO
starts no book reconstruction. Consumers that need depth subscribe to the book
separately.

Each book subscription explicitly declares trading or ordinary acquisition
priority. A book shared by both uses trading priority while any trading
subscriber remains, then returns to ordinary priority. EXI does not infer a
book subscriber's class from its name or client identifier. This selects the
existing acquisition priority; it does not change rate limits or let a
subscriber claim a second raw book.

What a subscriber receives is a **snapshot of its view**: the complete set of
levels the view describes, with the venue sequence and venue time when the
venue supplies them, and EXI's observation time stated separately. A venue
timestamp gives the as-of time; it is not a substitute for a missing sequence
check. A protocol without a venue sequence uses its native ordered updates
and integrity checks, and EXI does not invent a venue sequence. Current
snapshots are pushed when the view changes, no faster than the subscriber's
requested rate, with changes between pushes coalesced into the next one. The
transition into stale state is pushed immediately, even inside that interval.
This is the only rate-cap exception: a recovered current snapshot obeys the
requested rate. The requested rate is an upper bound on pushes, not a guarantee
of pacing accuracy: an interval below the runtime's one-millisecond timer tick
is still served no faster than that tick.
A subscriber never receives a delta and never has to apply one; a
consumer that wants the venue's raw depth stream takes it from the public
relay (§ [The rest](#the-rest)), not from the book.

The book goes stale the moment EXI cannot prove it is in step: a sequence
gap, a stream loss, a crossed book (a bid at or above an ask), a fresh
snapshot that cannot be joined to the stream's sequence. A stale book is
pushed as stale, with the last proved source sequence/time it holds, until EXI has taken
a fresh venue snapshot and replayed the changes since; it is never withheld
and never pushed as current. Each snapshot carries the book's state and its
count of resyncs, so a stream that keeps dropping is visible to every
subscriber of that book.

A book is kept while at least one consumer's book stream subscribes to any
view of it and released when the last such stream ends; the interest lives on
the stream. Which instruments are hot
is therefore consumer demand, never a list EXI keeps on its own.

### Reads

An **identity read** (one order by client or exchange id) goes to the venue,
and the venue's answer is what the consumer receives; the picture and the
record are updated from it. This is the read for a request the consumer holds
no venue fact for, after an EXI restart mid-command for instance, and the
picture cannot answer it because the venue never accepted such an order. A
synthesized answer here is a wrong decision downstream.

An **account read** (open orders, balances, positions) is answered from the
picture with its two times, unless the consumer asks for a venue-fresh answer,
in which case EXI takes the snapshot, corrects the picture, and answers with
what the venue said. The read returns the whole account, each order carrying
its namespace, and a consumer may ask for its own namespace's orders only;
balances and positions are the account's and are answered to every namespace.

A **history read** (fills over a window, terminal orders over a window) is
answered from the record, with the venue observation time it is current to. A
consumer that asks for a venue-fresh answer gets the venue's own history read,
and what it returns is recorded.

When the record cannot be written, a read is still answered and the consumer
is told the record is unavailable beside the answer; a command is refused
(§ [Commands](#commands)).

### The rest

**Transport.** Credentials, connections and whatever a venue requires to keep
them alive, reconnects, request weight and order-count accounting, and
containment of a venue circuit that is failing. EXI is the only holder of
venue credentials. It keeps each venue's key and every earlier generation in
its own store, loads the keys at boot, and on the operator's request validates
a key with the venue, applies it in place of the venue's current key without a
restart, or retires it. It never returns key
material.

**Normalization.** One typed contract for every venue. Money, price and
quantity are exact decimals. Venue-native identifiers are preserved unchanged.
Every timestamp states its kind: a venue event time, a venue transaction time,
or the moment EXI itself observed something.

**Public streams.** Market data goes to its consumers as the venue sends it:
trades, klines, the raw depth stream and the rest. A consumer opens a
market-data stream, names its class, trading or capture, and the feeds it
wants. EXI admits or refuses each feed on its own, and closing the stream
releases its interest. No session, lease or demand record exists beside the
stream.

Each feed declares whether EXI may conflate it, and each stream and history
call declares its class. EXI conflates only a feed that allows it, counts
request weight per venue and serves trading-class work first. It never infers
a class or a conflation rule from a consumer's name or a feed's family. That
rule covers a feed's values. A feed's status items are coalesced for every
feed: a newer connection status, or a newer gap without a sequence range of
the same cause and recovery, replaces the feed's unread one queued since its
last event, so a venue that keeps reconnecting cannot fill a stream's queue.

A stream may ask for a Kline feed's open-span candle. For that stream only,
EXI reads the venue's candle for the span open when the stream is admitted,
once over REST at the stream's class, and sends it as a forming candle unless a
venue event of that span or a later one has already reached the stream. The
venue's own events follow as before. Where the venue's answer lists no candle
for that span, or the read fails or is deferred, the stream gets that problem
instead, never a candle EXI builds. A stream that does not ask sees no change
and causes no read.

The raw depth relay passes every venue snapshot and delta, in venue order and
with its sequence. It withholds, drops and relabels nothing; joining a
snapshot to its deltas and finding a gap belong to EXI's book and to a
consumer that joins the raw stream itself. The book
(§ [The book](#the-book)) is derived from the raw depth stream; the relay
itself stays raw.

A native stream that publishes its complete book is addressed by an explicit
native-full depth extent, not a fabricated numeric level count. Its raw feed
identity stays native-full wherever a consumer carries it. A finite
native product and a consumer's bounded book view keep their existing,
distinct meanings.

**Rollout handshake.** The successor relays the predecessor's events unchanged
until it takes over. A continuous handover names the predecessor's namespace
and final relayed sequence. Each venue event crosses the boundary once.
Independent observations keep their own sampling semantics.

A [strict handover](implementation/streams.md#strict-handover) commits the
whole admitted set while the predecessor still runs. The deployment waits
for every consumer to acknowledge the cut and its delivery checkpoint before
retirement. Silence cannot prove overlap. A missing proof keeps the relay
serving. A connection-local book requires an uninterrupted seed at the cut.
An uncertain commit bars both rollback and retirement until resolved. The
consumer owns durability and crash recovery.

A plan without strict control hands over on relay end and reports a gap for
each unproved join. An unplanned disconnect remains a gap.

**Naming.** This mechanism is EXI's rollout handshake.

EXI does scheduled public work only at a cadence a consumer declared: a
periodic depth snapshot or a supplement read runs because a feed asked for it,
at the feed's cadence. Its first read is immediate. After each successful read,
the next is due at the first future multiple of that interval since the Unix
epoch, so instances with the same effective interval share UTC boundaries.
Missed boundaries are skipped. Failures and venue-budget deferrals keep their
retry timing; a successful retry rejoins the cadence. A changed interval applies
after the next successful read; shortening it can bring that read forward.
Clock skew, request latency and venue limits can separate actual observations.
The scheduled boundary changes neither venue nor receive timestamps and does
not establish event identity. Each producer remains distinct.
History candles keep their finality.

A periodic REST feed's `connection_epoch` identifies its acquisition lifetime.
It stays the same while any periodic interest remains, including overlapping
consumers and cadence changes. After that interest reaches zero, renewed
interest starts a new epoch, even if both changes happen before the poller
wakes. A book that needs only an immediate seed does not keep periodic interest
alive. An in-flight read belongs to the epoch that requested it; its result or
failure is not published into a renewed lifetime. Feeds sharing a REST URL
share the read while retaining their own epochs. Direct depth seeds keep the
delta connection's epoch. The producer identity stays the same, and its
per-feed sequence continues across periodic acquisition lifetimes.

**No Kline confirmation.** EXI does not read a venue's history to confirm a
candle. Where a venue's stream never marks a candle final (Coinbase spot and
futures, Kraken spot, KuCoin spot and futures, MEXC spot and futures), EXI
streams only the forming candle, marked not final, and publishes no final for
it. A consumer that needs those venues' closed candles reads them from EXI's
history. A venue whose stream marks the close keeps that flag.

**Public delivery.** A public stream is not replayed after a drop.
EXI retains live delivery queues and continuity
observations, but no reconnect cursor or replay ring. The consumer treats its
lost connection as a gap and restores any projection from its own authoritative
data before using it again. Book views are described in
§ [The book](#the-book).

**The catalog.** Instrument identity, symbols, tick and lot rules, and the
other exact instrument facts, taken from the venue's own published catalog and
answered with the time EXI observed it (§ [What EXI holds](#what-exi-holds)).

**Identity.** One call answers the build EXI is running and the contract
version it serves, and nothing else: no health, no venues, no grants. Its
[native process probe](operations/health.md#native-process-probe) tests that gRPC is serving. Everything else a consumer or operator
needs to see about a failure is on the call or stream it affects and in EXI's
logs (§ [Scope](#scope)).

**Measurements.** EXI serves a measurement-only `/metrics` for Prometheus at
its [configured listener](operations/configuration.md#process-settings). Each series
is a count or gauge per venue, venue input cell, consumer stream, client or
Tokio worker; one of the Tokio runtime's own task counts; the process's CPU
time; or the duration histogram of venue REST response time per venue, market
and REST item. The process's CPU time is `process_cpu_seconds_total`, the user
and system time of all the process's threads, under the name Prometheus
clients give it. Each series has a named reader: an operator's display of
EXI's measurements, an operator's dashboard of the process's CPU time and
venue REST response time, the freeze evidence report for venue inputs, or the
replay tier for its completion signal (both below). No series sums venues, streams or clients, is labelled by feed,
or states readiness, health or a verdict, and nothing a consumer decides reads
it. The series are described in
[identity and status](operations/health.md#measurements-for-the-operator).
The EXI freeze evidence report reads `exi_venue_inputs_total{venue, market, surface, item, outcome}` to judge inputs by venue, market, public/private/REST surface, family/frame-kind/operation item and outcome. An outcome is `decoded` when EXI expressed the venue's answer, a typed venue error included; `refused` when EXI could not express it; `failed` when a read ended in an error after its answer arrived; and `cancelled` when a read was abandoned before EXI classified its answer.
The replay tier reads `exi_venue_frames_applied_total{venue, market}`, the
public venue frames an acquisition lane has finished with, and one
market-data stream's `exi_consumer_stream_queue_records` and
`exi_consumer_stream_items_sent_total`, to end a run when EXI has finished
with what it was sent ([test suite](operations/test-suite.md#replay-through-the-binary)).

## Venues and shape

**Public data needs no credentials.** EXI serves the public surface of every
implemented venue without an account: public market streams, the catalog,
historical reads. A venue is classified by whether credentials exist for it.
With none, it is a public venue and EXI offers that surface. With credentials,
it is a credentialed venue and EXI also offers execution, the private stream
and the account picture. A credentialed call to a public venue is refused as
not declared (§ [Commands](#commands)). This is EXI's classification of what it is
configured to do for that venue; which venues a consumer may route to stays
the consumer's own declaration.

**An implemented venue is implemented in full.** There is no partial venue.
Every venue under EXI supports the whole common surface, public and
credentialed, for each market it executes, and works end to end. A venue whose
adapter cannot do part of that is not implemented, and a venue whose part stops
working is a defect to fix, not a lesser tier to document. Two exceptions
narrow what is executed. KuCoin futures keeps market data only and has no
execution. Binance's cross-margin and
portfolio-margin wallets are unsupported.

**Everything above the adapters speaks the common language.** The one typed
contract, the same calls with the same meaning for every venue. A consumer does
not know or care which venue it is using; its usage is identical unless it
deliberately uses a venue-specific feature, which the contract names as such.
Where a venue offers more than the common surface, the common part is shared
and the extra part is an explicit extension, never a different shape of the
common part.

Bybit serves Spot and linear derivatives from one unified account. The shared
private service answers that account's Spot and Futures wallet reads from its
one picture, keeps the requested wallet in the answer, and returns the native
unified balance shape. A Spot read carries no positions and none of the
position rows the correction refused
([Bybit](venues/bybit.md#unified-account-wallets)). A wallet the account's
private source does not carry gets the not-declared refusal of
§ [Commands](#commands).

**A venue is a plug-in.** Adding one means a new folder under the venues tree
and one declaration. Nothing above the adapter changes. If adding a venue
requires a change in a second place, that second place is drift.

**Logic exists once.** Pagination, signing, failure classification,
normalization, reconnect and probe timing, timestamp handling: each lives in one place and
every adapter uses it. Two implementations of one behavior are drift, whichever
one is right.

**EXI holds no business logic and knows no consumer.** No EXI code names a
consumer, a model or a namespace, or treats one consumer's orders differently
from another's. A consumer's orders carry its namespace's prefix inside the
venue's client-order-ID field. Each consumer registers its prefixes with EXI,
and EXI attributes orders by the registered prefixes; each consumer manages its
own namespace and IDs. A prefix must satisfy the venue's client-order-ID length
and character rules.

**Venue logic is shared.** A venue's folder supplies that venue's data:
endpoints, field mappings, published tiers and limits. Shared EXI code turns
that data into common facts for every venue: margin method and tiers, order
caps, minimum notional and account configuration. A consumer takes these facts
from EXI and needs no venue rule of its own.

### Adding a venue

A new venue is one folder under `crates/exi-venues/src/venue/` and one
entry in `venue_registry.rs`. It fills the existing seams with that venue's
data; it adds no framework and no logic another venue already has.

1. **Declaration.** Endpoints, markets, wallets, operations, paging and rate
   limits, and the venue's client-order-ID rules (length and characters).
   Declare only what the venue serves.
2. **Catalog.** Every instrument in the declared markets, with its symbols,
   assets, settlement, contract size, ticks, lots and status, read from the
   venue.
3. **Execution constraints.** Price tick, quantity step and bounds, minimum
   notional or the documented statement that there is none, and the
   per-symbol order cap. A cap that depends on account state uses the lowest
   documented value.
4. **Margin.** The documented margin method and the source of its tiers, in
   notional or contract quantity, and the account configuration the venue
   reports. The folder supplies the mapping; shared code produces the facts.
5. **Transfers.** The wallet pairs the venue documents. EXI records the
   acknowledgement and the venue's transfer ID when it gives one, and queries by
   that ID where the venue offers a query.
6. **History.** Klines, funding and mark history as the venue publishes them,
   following its pagination. Its retention limits are its own.

What the venue does not offer is reported as not offered, citing its
documentation; it is never filled with a default.

## The contract

The contract is backwards compatible. A consumer built against one contract
version works against every later server of the same major version without
change. Within a major version the contract only gains: no field, value, RPC or meaning is removed,
renamed or changed. A surface that is superseded stays served as it was and is
marked so; it is not removed within that major.

**Retirement cutovers.** A breaking major may remove obsolete surfaces after
maintained consumers are migrated and the complete server/consumer rollback
is proved. Each stage owns its cutover and retirement; previous compatible bundles
remain rollback artifacts, not a second implementation in the new server. The
[versioning](versioning.md) page carries tag identity and bump rules, and the
[compatibility](contract/compatibility.md) page the wire mechanics; where
either disagrees with this section, this section governs and the difference
is drift.

**Discovery.** Before a consumer does anything else it learns one thing from
EXI, from the identity call: the contract version EXI serves. That is the
whole of discovery. There is no negotiation. The contract is backwards
compatible, so the consumer compares its own version with EXI's and proceeds
or refuses on its own; EXI does not accept or reject a consumer. A consumer
does not learn from EXI what EXI can do for it. Its own configuration names
the venues, markets, wallets and feeds it uses, and EXI refuses a call it does
not serve with a typed not-declared refusal on that call. There is no second
vocabulary beside the contract version for saying what EXI can do; a
capability is either in the contract version EXI serves or it is not.

## EMPs and the freeze

EXI changes rarely, because it holds very little logic. Until the core stage
freezes, a change is a fix for a defect or a change that closes one of the
coverage gaps listed in the repository's issue labelled `freeze-gaps`. A change
that alters the contract, behavior across venues, a capability, EXI's compile
or runtime cost, or this process starts as an EMP.

An EMP — an EXI modification proposal — is one GitHub issue in this
repository, labelled `emp`, and it carries a number in the order the proposal
was filed. The issue title carries the number, and a number is never reused.
A new EMP takes the next number above every number in the tracker and in the
[archive index](https://github.com/selcuko/exi-gateway/tree/main/emp),
which also names the numbers assigned before
this repository existed.

The issue is where the EMP is written, discussed and ratified. It states:

- the problem and the evidence for it, such as a measurement, capture, log
  line or probe answer;
- the behavior a consumer observes after the change;
- the venue coverage it adds or changes, cell by cell, and the venue citation
  for every cell it declares unsupported;
- the contract and version effect, and what a consumer must do;
- the compile and runtime cost it adds or removes, measured where the change
  touches a build or a hot path;
- the captures and suite cases that prove it;
- the alternatives considered and why they lose.

A new capture or suite case needs no EMP; changing a retained capture or
weakening a suite rule does. A defect whose expected output the venue's
documentation or this page already states needs no EMP. A new capability,
venue, market or consumer need is not a defect: it needs an operator ruling
and a scoped change that ends with captures and proven cells.

The operator ratifies an EMP by an answer. The agent records the answer on the
issue, adds `emp/ratified`, and removes `emp`; nothing else authorizes the
label.

An EMP enters the repository only when it is accepted and done: its
implementation has landed and its evidence has passed. The change that
completes it adds its row to the archive index and writes
`emp/emp-NNNN-<slug>.md` from the issue. When the evidence can pass only after
the merge, the record follows in its own change once it does. Until then the
issue is the only record. A preserved EMP is never deleted. A superseded EMP
keeps its file and carries `Superseded` with its successor; the successor
carries `Supersedes`.

The preserved file is a historical decision record, not authority. The rule
the EMP decides lives in the page that owns its subject; the file states what
was decided, why, and links the implementation. AGENTS.md states this once for
the repository.

A ratified EMP is the scope of the pull request that implements it. The pull
request links the issue with `Fixes #N` or `Refs #N`; the issue closes when the
change lands and its evidence passes, and the closing comment names the
resolving commits. A rejected or withdrawn EMP closes with the reason. An EMP
that waits for capacity stays `emp` and takes `parked`.

### Evaluating an EMP

The same structure judges an EMP before work starts and the pull request that
implements it. The EMP review judges the proposal; the pull request review
judges the evidence.

Seven gates must all pass. A failed gate blocks implementation and names the
missing evidence; a score is recorded for comparison only, never as a pass.

1. **Problem and evidence.** The problem is real and evidenced by a
   measurement, capture, log, probe answer or documented behavior. A number
   names how it was measured; an estimate is labelled as one.
2. **One change, smallest shape.** The EMP is one scoped change with an owner.
   A simpler shape was considered and rejected for a stated reason. Unrelated
   cleanup, a broad rewrite or an option no requirement asks for fails this
   gate.
3. **EXI invariants.** The change keeps the rules the owning pages state: no
   venue fact EXI was not given, a typed absence for an unstated value, no
   default, exact decimals, preserved native identity and the contract's
   compatibility rules. Behavior that differs by venue names each venue and its
   citation.
4. **Verification that can fail.** The acceptance evidence fails on a wrong
   result: a capture with a suite case, a byte-identical comparison, a
   benchmark with a stated threshold or a reproducible operational measurement.
   A green suite alone is not acceptance evidence.
5. **Cost and budget.** The compile cost, runtime cost and coverage effect are
   stated, and measured where the change touches a build, a hot path or the
   venue matrix. An unmeasured cost claim is a plan to measure, not a finding.
   A change to decode, fanout or payloads states its process CPU cost per
   1,000 feeds, measured on a running deployment, against the CPU budget that
   deployment states.
6. **Risk and reversal.** Failure modes, blast radius and rollback are stated.
   A durable-data action names its authorization; a frozen-path change names
   its ratification.
7. **Decisions.** The operator's ratification is recorded. Every open question
   has an owner and a decision point, and a pull request does not settle one
   silently.

After the gates, score six criteria from 1 to 5: expected effect (30%), evidence
strength (25%), scope discipline (15%), risk and reversal (10%), cost and
schedule realism (10%) and sequencing (10%). Three means adequate and five
means strong. With every gate passed, a weighted score of 4.0 or more is ready
to implement, 3.0 to 3.9 is revise before implementation, and below 3.0 is
reject or defer. A failed gate is never overridden by a score.

The review is one comment: the seven gates with missing evidence named, the six
scores, the weighted result, the verdict and the exact revisions required. The
pull request review repeats gates 1 to 6 against the implementation: the diff
stays inside the EMP, the evidence is reproduced, measurements name their host
or CI run, the affected pages are updated and the version effect is classified.

Until the core stage is declared, review asks for the EMP link and no check
refuses a change. The core stage freezes the surface below once
the maintainer's evidence report for it passes; from then on a pull request that
changes a frozen path carries a `Ratified: #N` line naming an issue labelled
`emp/ratified`, and a freeze check refuses it otherwise. The pull request that
declares the stage adds that check to `make verify`. The
capture-only stage freezes its six venue folders after their read cells prove.
After the core stage freezes, a fix in a capture-only venue folder that needs a
core-stage path takes the exception path.

| Stage | Frozen surface |
| --- | --- |
| Core | `crates/exi-gateway/`, `crates/exi-contract/`, `crates/exi-syntax/`, `crates/exi-telemetry/`, `python/`, `scripts/generate_exi_python.py`, `crates/exi-venues/` except the six capture-only venue folders, migrations that change the `exi` schema, `docs/governance.md`, and `docs/contract/` |
| Capture-only | `crates/exi-venues/src/venue/{okx,gateio,kucoin,mexc,kraken,coinbase}/` |

The core stage's evidence gate proves Binance spot and USD-M, Bybit spot and
linear, private and command cells included, and the per-scope catalog-state
read. The capture-only stage proves per venue the catalog, the feeds the
recorder's capture policy selects, the history readers the recorder and a
backtester call, and the constraints and margin terms a backtester's admission
reads. Capture-only private and command code
freezes unproven; trading on one of those venues is a new scoped change, not a
defect fix.

### Defect exception

After a stage freezes, a behavior defect on its surface changes through the
exception path:

1. The issue is titled `EXI defect: <venue> <cell>` and states the venue input
   (a capture, log lines or a probe answer), EXI's output, and the expected
   output with its source: the venue's documentation or a section of this page.
2. The operator ratifies by an answer. The agent records it on the issue and
   adds `emp/ratified`.
3. The pull request carries `Fixes #N` and `Ratified: #N`, a new capture
   directory, and one suite case that fails on master and passes on the head.
   It changes that cell's code only. A contract change is a patch; a minor
   needs its own ratification; a major is not allowed.
4. The freeze check refuses a pull request that changes a frozen path without
   the line and the label.
5. The merge lands EXI under the ordinary merge authorization.

## What EXI never does

One rule, stated once: EXI never adds a venue fact the venue did not state. The
forms that takes:

- It never records intent, and never durably records a sent command (§ [What EXI holds](#what-exi-holds)).
- It never advances a state the venue did not report. No transition happens
  because time passed, and no order becomes terminal because it was missing
  from a list. The venue's terminal event, or the venue's answer to an identity
  read, is the only thing that ends a tracked order.
- It never concludes. "This placement produced no order" is a conclusion the
  consumer draws from venue facts. EXI supplies the facts, including "the venue
  holds no order under this id"; it does not draw the conclusion, and it does
  not close a request on the venue's behalf.
- It never manufactures a fact. A venue refusal is reported as a refusal with
  the venue's own code and text. A time EXI observed something is never
  relabelled as a venue event time. A value the venue did not state is a typed
  absence, never a default (§ [Facts](#facts)).
- It never retries, resends or cancels on its own judgment. A consumer's retry
  must follow the addressed API's documented duplicate-submission semantics.
  Reusing a client order ID prevents a second placement only where that API
  actually guarantees it. A nonunique order label is not an idempotency key.
  EXI reports venue and transport facts; the consumer settles an unanswered
  command without a universal duplicate-suppression promise.
- It never gates a command on its own view of the venue. Stream state is an
  observation; § [Commands](#commands) names every answer given without
  sending, and none of them is a view.
- It never substitutes. When the asked venue, account, scope, instrument or
  value is unavailable, EXI says so and never answers with another one.
- It never charges a failure to a wider scope than the one that owns it, and
  never summarizes itself or a venue as a whole (§ [Scope](#scope)).
- It never reports a state of its own knowledge (§ [Facts](#facts)).

## What a consumer owes

A consumer that sends commands through EXI:

- registers its namespace's client-order-ID prefixes at start, before its
  first order, and again on every connect, since registering again changes
  nothing; it removes only a prefix it no longer sends under;
- records its own intent durably before sending, under a client order id in
  its own namespace;
- subscribes to its namespace's events and takes each order transition, fill
  and balance change from that push, not from polling;
- reads its account state from the picture, asks for a venue-fresh answer when
  it needs one, and reads by identity for a request it holds no venue fact
  for;
- reuses the same mutation identity when it retries, and never sends a second
  order to cover a response that did not arrive;
- decides what each fact means for its intent: a venue fact settles what the
  venue held at that time, a transport fact tells it to read the identity once
  the venue is reachable, and an order the venue accepts under one of its ids
  after it gave up on the request is its own to adopt or cancel;
- owns every command EXI did not answer because EXI restarted mid-command;
  its own durable intent row is what survives, and its identity read is what
  settles the request;
- compares its contract version with the one the identity call reports;
- names in its own configuration the venues, markets, wallets and feeds it
  uses, and treats a not-declared refusal as a fact about that configuration,
  not an outage;
- declares on each market-data stream its class and feeds, whether each feed
  may be conflated, and any snapshot or supplement cadence it needs;
- decides from the observation time a copied answer carries whether it is fresh
  enough;
- keeps any policy the venue does not publish, such as fee rounding, in its own
  configuration;
- acts only on orders in its own namespace: it reports an order outside that
  namespace and does not cancel it;
- trades on an account of its own. Consumers share an account only under a
  rule of their deployment that keeps each out of every wallet whose balance
  another consumer holds;
- decides for itself whether to trade.

## The logic EXI owns

This is the complete list of decisions EXI makes for itself:

- **Contract validation.** An invalid request is refused before venue contact
  with the field that failed. A response EXI builds that does not satisfy the
  contract is refused as an internal failure, and the reason is reported to
  the caller and logged, never discarded.
- **Failure classification.** What the venue said becomes terminal, retryable,
  throttled, authentication or not-found. What transport did becomes
  unreachable, no response, or stream gone; a circuit that keeps failing is
  reported as contained on the calls it affects and in EXI's logs, not as an
  answer.
- **Scope charging.** Charging each failure to the smallest scope that owns
  it, and stopping retries for an account whose credentials the venue refused
  (§ [Scope](#scope)).
- **Four identity reads it starts itself:** on a command whose response did
  not arrive, on an open order a snapshot omits, on an order a venue's
  cancel answer names without stating a time, so the cancel is answered with
  the venue's record of that order (MEXC spot), and on a namespace
  cancel-all's answer that the venue holds no such order, so an order a
  sibling cancel in the same sweep cancelled as part of a list is answered
  with the venue's cancelled record. In each, the venue's answer is applied
  and nothing is decided after it.
- **Honoring a venue's stated retry-after or ban:** answering with that
  venue fact and sending nothing until the venue's time has passed.
- **The grid check.** Capturing an instrument's tick and step grid on demand,
  refusing an order leg off that grid, and recapturing a copy that is missing
  or suspect (§ [Commands](#commands)).
- **Classifying a venue by its credentials**, public or credentialed, and
  refusing a scope it does not serve as not declared.
- **Answering a history read from the record** rather than the venue, with
  the observation time it is current to.
- **Connection and stream lifecycle.** Whatever a venue requires to keep a
  credentialed connection alive, reconnects, gap detection.
- **Picture bookkeeping.** Applying venue events in venue order, keying fills
  by trade id and order updates by order id and venue time so each applies
  once, routing each event to the namespace that owns its client order id,
  selecting from the picture the orders a namespace-scoped cancel-all covers,
  starting a correction on its events or after an hour without one, selecting
  from each correction's own evidence the instruments whose fills it reads,
  publishing each correction a snapshot makes.
- **Book bookkeeping.** Applying the venue's depth changes in sequence,
  detecting a gap or a crossed book and resyncing from a fresh venue snapshot,
  selecting each subscribed view's native levels, coalescing current pushes to
  the subscriber's rate while reporting stale transitions immediately,
  applying the explicitly declared acquisition priority, and keeping a book
  only while a subscription wants it.
- **Market-data composition.** Publishing a composite fact only when the
  connection epoch in progress has stated every part of it, carrying a part the
  venue stated earlier in the same epoch, discarding every carried part when the
  connection changes, and publishing nothing at all for a family the message
  does not state ([venue facts](venues/index.md)).
- **Serving declared market-data work.** Admitting each feed on its own,
  conflating only a feed that allows it, serving trading-class work first,
  running only the cadences consumers declared, and withholding an open-span
  candle from a stream a venue event of that span or a later one already
  reached (§ [The rest](#the-rest)).
- **Copies of venue reads.** Refreshing each in-memory copy and reporting its
  observation time and last failed refresh (§ [What EXI holds](#what-exi-holds)).
- **Schema migration.** Creating and migrating its own Postgres tables at
  boot, under a lock so a second EXI waits, before it serves an account. It
  adopts tables that already exist only when they are exactly its baseline,
  and changes no row doing so. A migration that fails leaves credentialed
  accounts unavailable with that reason; public data is still served. A
  migration waits a bounded time for a lock or a statement, so a stalled
  store delays a booting EXI instead of keeping it from serving. Every
  migration after the baseline only adds, so an older EXI runs on a newer
  schema and logs the versions it does not know.
- **Namespace registration.** Keeping each namespace's prefixes and loading
  them, with the stored keys, before it serves an account; until then, the
  calls that resolve an account wait (§ [Commands](#commands)). Registering
  is all or nothing and a repeat changes nothing. EXI refuses a prefix that
  overlaps another namespace's on the same venue, where one starts with the
  other, while one namespace's own prefixes may nest; a prefix the venue's
  client-order-ID rule refuses; and a prefix under which the record already
  attributes a client order ID to another namespace, so a namespace that has
  recorded facts under a prefix keeps that prefix at that venue for good.
  Removing a prefix nobody holds succeeds and changes nothing. EXI refuses a
  removal of another namespace's prefix. It refuses a removal while it holds
  an open order under the prefix, and refuses it as retryable naming the
  account while a picture at that venue has not completed its first
  correction, unless the namespace also keeps a shorter prefix at that venue
  that every client order ID under the removed one starts with. Each change
  holds the registrations' table lock, so the changes of every EXI on one
  store apply one at a time.
- **Rate-limit accounting and circuit containment.** Counting request weight and order rate against the venue's limits, holding a public history read back from the part of EXI's declared per-IP share kept for trading and account requests (§ [Commands](#commands)), and pacing EXI's own probes of a failing venue.
- **Timestamp kinds.** Stating, on every time it reports, whether the venue gave it or EXI observed it.

Everything else is a consumer's: retry policy, order fate, position, risk,
money.
