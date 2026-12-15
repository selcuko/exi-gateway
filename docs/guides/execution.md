# Execution workflow

ExecutionService is the route for credentialed account reads and venue
commands. The consumer decides whether to trade. EXI checks the requested venue,
account, operation, command identity, exact values and mechanical availability.

## Start with the identity call

Call `GetIdentity` and compare the contract version locally. The consumer's own
configuration names the venue, market, wallet and operations it uses; EXI
refuses a call it does not serve with a typed not-declared refusal. Bind an
`ExecutionContext` to the venue and the consumer's namespace; every
authenticated request carries it. One EXI serves several accounts at a venue.
A named UID selects that configured account; an empty UID names the venue's
one account and is refused while the venue serves several. An unconfigured UID
is refused. Every answer retains the addressed account. No execution session
is opened or retained.

EXI validates the account, supported operation, namespace, exact values and
instrument constraints. Mutation facts must be writable before venue contact.
The namespace on a read or mutation must agree with its execution context;
`whole_account=true` explicitly selects all owners for an account read.

EXI's account-wide correction reads have no consumer context. Their internal
validator requires `whole_account=true` with no namespace and still checks the
account and request fields. Public RPCs always require the caller's context;
metadata and identity reads made for a consumer retain that context.

Connection, private-stream, credential and transport state are reported on
the call or stream they affect. The consumer decides whether those
observations permit trading. A valid call
still attempts transport while EXI's circuit is open or its rate estimate is
exhausted. Only a venue-issued deferral with a stated, unexpired deadline holds
that attempt back. EXI's own recovery reads remain paced separately.

Returned movement provenance can carry a stored command identity without a
live context. It records correlation; a new mutation still requires its own
explicit execution context.

## Register the namespace

A namespace is the set of client-order-ID prefixes, per venue, that start
every ID its consumer sends. Call `RegisterNamespace` with all of them at
start, before the first order, and again on every connect. A registration
that EXI already holds is answered from memory, and each call answers with
every prefix the namespace holds afterwards. One table can go to every EXI:
EXI accepts a prefix for any venue it implements, whether or not it serves an
account there.

EXI attributes every order and fill by the registered prefixes, and refuses a
command that carries a client order ID starting with none of the caller's
prefixes at that venue. An order or fill EXI records before its prefix is
registered is foreign; later facts about it carry the owner.

```python
from exi import ExiVenue, NamespacePrefix, RegisterNamespaceRequest

result = await client.execution.register_namespace(
    RegisterNamespaceRequest(
        namespace="desk",
        prefixes=(
            NamespacePrefix(venue=ExiVenue.EXI_VENUE_BINANCE, prefix="desk_"),
            NamespacePrefix(venue=ExiVenue.EXI_VENUE_OKX, prefix="desk"),
        ),
    )
)
if result.failure is not None:
    handle_failure(result.failure)
```

The call is all or nothing. A typed terminal failure names the reason:

- the prefix breaks the venue's client-order-ID rule, such as `_` on OKX, and
  the failure names the field;
- the prefix overlaps another namespace's on the same venue, so one starts
  with the other; a namespace's own prefixes may nest;
- EXI's record already attributes a client order ID under the prefix to
  another namespace. A namespace that has recorded facts under a prefix keeps
  it at that venue for good.

`RemoveNamespacePrefix` removes one prefix. Remove only a prefix the
namespace no longer sends under. EXI refuses the removal while it holds an
open order under the prefix, naming that order, and refuses it as retryable
naming the account while a picture at that venue has not completed its first
correction, unless the namespace also keeps a shorter prefix at that venue
that every client order ID under the removed one starts with. It refuses
another namespace's prefix. Removing a prefix nobody holds succeeds and
changes nothing.

Both calls need EXI's store. Without one, or while it is unreachable, they
answer with the retryable store problem 7329, as account calls do until EXI
has loaded the registrations and stored keys at boot.

## Give every command one identity

Place, edit, cancel, cancel-all, cancel-replace, account-setting, transfer and loan requests carry a
`MutationIdentity`. Reusing it means retrying the same request. Using the same
identity for different economics is a contract error.

Construct money, price, quantity, fees, spreads, and PnL with `ExactDecimal`.
Do not pass those values through a binary float first.

Every mutation returns one active result: success, or a typed terminal,
retryable, unsupported, authentication, throttled, or not-found failure. There
is no indeterminate outcome. EXI stores only the order facts a venue reports.
If a reply is lost while the venue is reachable, EXI reads that exact order
identity from the venue and returns the timed answer. It does not resend or
infer a terminal order. If EXI restarts during the command, the consumer's
durable intent and a later venue identity read settle it. An absence is a timed
`OrderAbsent` answer, not an order row.

Placement identity follows the addressed API. A unique client ID can select
an order; a nonunique label cannot. The venue declaration states that meaning
for each market.
When a label may have reached the venue, a label-only read proves neither
absence nor uniqueness and cannot justify a resend. Use a venue order ID when
the source provides one.

A cancellation can acknowledge only that the venue accepted its submission.
`CancelSubmissionAcknowledgement` does not end the order. A terminal
`OrderRecord` supplies the actual final state and either its source-event time
or explicit `NATIVE_NOT_PROVIDED` terminal-time absence.

If an attempted call reports a transport failure, preserve the problem's structured
origin, incident ID, and next-probe timestamp. A request proved not sent changes
no order fact; replan it from current authority. A request that may have been
sent requires an identity read when the venue is reachable. Do not place a
second order to cover a lost reply.

## Keep private account state current

Positions keep `LONG` and `SHORT` separately. Read both sides for a hedge
account; one signed net value loses its holdings. `leverage_value` is exact,
and a liquidation price is present only when the venue states it. A published
liquidation or ADL cause identifies the venue event; the consumer owns its
trading response. Native execution type and fee currency remain unchanged.

Realized PnL is carried only together with the currency the venue states it
in. Funding income keeps only stated settlement details. Bybit's signed
settlement size permits a side with `DERIVED` origin. Binance net instrument
income alone proves no hedge side. Native trade price is separate from
settlement mark price.

Open `StreamPrivateEvents` for one account and explicit wallet/market scopes.
Each scope must be one a venue private source of the account carries; another
scope is refused. There is no cursor: an item is an event, a status or an
`AccountCorrection`, and EXI promises no delivery beyond the live stream.
Correction notices describe tracking changes; the resulting account snapshot
follows as an account-update event once per wallet. Events and statuses carry the
epoch and private sequence of their own source, so a gap is visible even though
nothing is resumed from a saved position. A subscriber that falls behind has
its stream ended and resubscribes; no other subscriber is affected.

Each event carries its full account and wallet scope, then its payload. An
ordinary execution arrives as a `FillRecord`; native adjustments retain their
separate `NativeExecutionEntry` identities and exact economics; orders use `OrderRecord` or `OrderAbsent`.

When EXI derives an order's totals from recorded fills, it streams every fill
for that order through the exact-decimal sum. The number of fills does not
make those totals unavailable. Venue-stated totals retain their authority
([governance](../governance.md#what-exi-holds)).

Account facts include balance, position, account and transfer updates, plus
partial `PrivatePositionPatch` values. Missing patch fields remain unchanged.
The [streaming contract](../contract/streaming.md#subscribe-to-private-account-state)
and generated schema describe these payloads.

Balance updates carry one required `PrivateBalancePatch`: the native fields,
their source time and whether the supplied values are deltas. Missing fields
leave the existing value unchanged. Consumers keep free, locked and wallet
balances distinct.

A unified wallet's event reaches every subscriber of that wallet. Its patch
states no `free`
([Bybit](../venues/bybit.md#unified-account-wallets)).

The account picture applies those events directly. Each venue private source
has its own picture and correction. After EXI starts, after a reconnect, gap or
undecodable frame on that source, on a venue-fresh read of its scope, and after
an hour without any of these, EXI compares the source's balances, positions and
open orders with the venue. Fills correction then reads, one instrument at a
time, the instruments where that comparison shows a fill may be missing: those
with an open order, a position the snapshot changed, or a spot pair whose base
and quote holdings both changed ([governance](../governance.md#tracking)).
Freshness names every instrument the correction selected, including one whose
read failed this round, each wallet/instrument pair actually covered, their
common completed time window, and the gap and record problems of the scope
read. A partial venue page does not mark the window current. A failed fills
read is reported on the source's status and does not undo the snapshot. A
venue-fresh read whose snapshot fails answers that failure, not the picture.
A row the correction's balance, position or open-order read could not express
is answered from the picture in `refused_rows`, with its reason, until a
correction no longer refuses it (the row is expressed or gone). A stream event
starts no correction unless it opens a gap, so a refusal can outlive its row
until the next correction: the hourly one, a venue-fresh read of the scope, or
a gap. A refused row names the instrument its venue row states, where the
decoder read it before refusing. A refused open-order row makes that
instrument's reads of the wallet incomplete, and a whole-wallet read of it;
every other instrument's read of the same wallet is complete. A row that states
no instrument stays charged to every read of its wallet, because EXI cannot
attribute it.

A refused position row travels with the wallet's snapshot, so
`GetAccountSnapshot` and `GetPositions` carry it. The wallet's `GetBalances`
answer carries only the refusals that concern the wallet's own values, so a
refused position row does not make the balance read incomplete. A refused row
names no namespace, so every namespace's `GetOpenOrders` of a charged
instrument carries it. A namespace cancel-all answers each such row with its
own failure beside the cancels it sent: the row, its reason, and that no cancel
was sent for it.

Fill attribution uses venue-reported client IDs already recorded for the same
account, wallet, market and instrument. A restart does not require those known
orders to be queried again. A previously foreign execution can acquire proved
ownership on redelivery; EXI publishes that enrichment under the same execution
identity and preserves its economics. Correction records the orders it has
just read before reading their fills. If those order writes fail or exceed the
caller deadline, fill correction stops and keeps its selected instruments
pending; the discovered orders still follow normal publication and retry.

`PrivateStreamStatus` reports what one source is doing: connecting, repairing,
current, degraded, or closed, with its scopes, repair reason, problem and last
private sequence. Startup, a reconnect, a rejected frame or a source-sequence
gap starts one bounded repair round of that source. A source whose credentials
the venue refused is closed with that refusal and does not retry. A completed
correction whose read refused a row names that row, its wallet and its reason
in the status problem and leaves the source current; the next correction that
refuses no such row clears it. The state is an observation, so a consumer that
must not trade on an unavailable private view decides that itself, per scope.

## Read order and execution facts

Bind the consumer namespace once when constructing its authenticated adapter
family. Shared request factories carry that identity on mutations and owner
reads; the process name does not select it. A raw `ReadContext` must select a
namespace or set `whole_account=true`, never both. Mutation ownership is
required. Cancel-all affects that owner unless `whole_account=true` explicitly
selects every owner. Balances and positions remain account-wide in either case.

Order state is EXI's own small vocabulary: `LIVE` or `TERMINAL`
with a reason of `FILLED`, `CANCELED`, `REJECTED` or `EXPIRED`. The venue's own
status text stays in `OrderRecord.venue_status` as provenance, and an absent
order is a `GetOrder` outcome rather than an order state.

- `GetOrder` reads one order by account, instrument, and caller or venue order
  ID. It returns the order fact, an explicit `OrderAbsent`, or a typed failure.
- `GetOpenOrders` reads the current picture for one execution scope. A named
  namespace filters its orders. An omitted order remains until its venue
  identity read answers.
- `GetFills` reads bounded execution facts for one instrument, optionally
  narrowed by client or exchange order ID. A `FillRecord` carries the executed
  price, quantity, quote quantity, commission, and any rebate or realized PnL.
  Execution identity binds account, wallet, market, canonical
  instrument and venue trade ID. Equal native symbols in another market do not
  select that market's fills or contribute to an order's executed totals.
  It returns the newest matching records, up to the requested limit, and
  applies any supplied half-open time bounds. Venue replies enter the same
  account owner as private-stream fills before this read answers. For recovery,
  use `GetFillsWindow` and treat the range as complete only after its completion.
- Native execution entries remain separate from `FillRecord`. Their entry ID,
  kind, assets and independent source clocks survive durable reads. A batch's
  `native_entries_only` flag states that ordinary-fill economics are unavailable,
  including when the native page is empty. Do not book a correction or reversal
  as a positive fill or infer an adjustment rule from its kind alone.
- `GetFillsWindow` streams an exact half-open transaction-time window from the
  record in bounded chunks of fills, native entries and refused rows. Fills
  arrive ordered by transaction time, then trade ID; native entries follow the
  last fill. The stream ends with exactly one completion or one failure. The
  completion carries scope, instrument, window bounds, freshness and
  `native_entries_only`. Consumers apply records under their durable identities
  and mark the range complete only after receiving the completion; a stream
  that ends without it delivered an incomplete window. The consumer chooses
  the interval its recovery needs. There is no record-count limit; EXI reads
  its record in pages of 1,000 rows. A venue-fresh request first corrects that
  named range from the venue. If the record read fails, the stream fails instead
  of answering from venue pages.
- `GetAccountSnapshot`, `GetBalances`, and `GetPositions` read the account-wide
  picture. They carry last applied venue time and correction evidence.
- `GetExecutionConstraints` reads the authoritative constraints used to judge
  executable intent. EXI reads the venue when it has no copy, a grid refusal has
  marked the copy suspect, or the caller asks for `venue_fresh`. The copy has no
  age-based expiry, and EXI adds no one-per-minute retry limit; a venue-stated
  retry-after can defer the read. A failed refresh returns any retained
  observation with its original revision and `observed_at`, alongside
  `refresh_problem`. With no copy, it returns a failure. The consumer judges
  freshness from the observation time, not the read time.
  `no_minimum_notional=true` means the venue documents no ordinary-order
  minimum notional. False with an absent `minimum_notional` means unknown.
  Per-symbol live-order caps are served for Bybit, OKX, MEXC, KuCoin spot
  and Kraken spot. Kraken uses its lowest documented account tier, 60 orders
  per pair. Bybit and MEXC spot share their allowance across the account;
  the returned cap does not reserve that allowance for one symbol.
- `GetLeverageBrackets` reads one futures instrument's risk tiers for the
  addressed account from the venue, every time. Binance USD-M answers from its signed
  [`GET /fapi/v1/leverageBracket`](https://developers.binance.com/docs/derivatives/usds-margined-futures/account/rest-api/Notional-and-Leverage-Brackets).
  Each `RiskTier` keeps the venue's tier number, notional cap and floor,
  maintenance margin rate, maintenance deduction (`cum`) and maximum leverage.
  The snapshot names the account, the source URL and when EXI read it, and
  carries `notionalCoef` when Binance states one. EXI does not apply that
  coefficient, decide whether a bound is inclusive or pick a tier. The tiers
  are current policy: using them with older prices does not make them the
  tiers of that time. In the same call EXI reads the public USD-M
  [`exchangeInfo`](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Exchange-Information)
  and puts the symbol's `liquidationFee` on the table as its clearance fee
  `rate`, with that URL as its source; a row that states none leaves the fee
  absent. The read changes no leverage, margin type or position mode.

`FillRecord.quote_quantity_origin` distinguishes a venue-stated cost (`VENUE`)
from EXI's exact derivation (`DERIVED`); older records can carry `UNRECORDED`.
When the other execution fields agree, a derived quote and a venue-stated cost
can differ without conflicting. EXI replaces a stored derived quote with the
venue-stated amount and origin, but a later derivation does not replace a venue
value. Quotes with the same origin, or an unrecorded origin, still have to agree
exactly. Quote-only enrichment changes durable reads without republishing the
fill. It does not correct an amount a consumer already booked.

`OrderRecord` stores state and venue provenance. Source-stated executed and
quote totals remain linked to their immutable source fact; a partial local
fill walk does not replace a native total with zero. Where the source states
no total, an exact recorded execution fold may supply it with derived origin.
Absent economics remain absent. Quote origin identifies venue-stated, derived
or unrecorded values. Native totals do not establish ordinary-fill settlement.
`venue_cumulative_filled_quantity`, `venue_status` and `observed_at` retain the
source statement and observation clock. Read the fills for settlement. A
foreign order that EXI did not place carries no caller request fields.

Read [Failures and retries](failures.md) before writing retry code. The
generated [ExecutionService reference](../contract/services.md#executionservice)
contains every request and result type.

`GetTransfer` accepts a venue transfer reference. It does not translate a
command ID through EXI's history. Recorded transfers retain the original command
ID and namespace as provenance; reconstructed records omit the caller's
execution context. A native reply may omit its venue reference.
Python transfer and loan adapters return that reference or `None`; they never
return a command ID in its place. Portfolio events retain a separate local
correlation ID when the venue supplies no reference.

When the venue answers a read in pages, as for funding income or a transfer
found by searching the venue's history, EXI follows the venue's continuation
until the venue reports the end. No internal page count ends the read or
truncates its answer. A cursor the venue repeats, or a page number, offset or
time that does not move forward, is an upstream failure.
`GetFundingIncome` delivers funding records and refused rows in bounded stream
chunks, then exactly one completion carrying scope, instrument and window
bounds, or one failure that ends the stream.

## Adopt native batches, conditional forms and account history

Contract 24.1.0 adds native batch place/cancel/edit calls and native
price-trigger, trailing and OCO/OTO/OTOCO forms. An acknowledgement establishes
submission only. Conditional IDs stay distinct from child order IDs. Batch
legs retain their own results or transport refusals with the observed phase;
there is no batch atomicity or automatic retry after possible dispatch.
Unsupported forms refuse without emulation or cancel/place substitution.

All order commands use REST on every venue. Private WebSockets deliver events;
they do not submit orders. On OKX, conditional placement sends the parent
`algoClOrdId`. Leg client IDs are local request correlation and are not applied
at the venue. Child references contain only the order IDs OKX supplies, with
client IDs absent; the child list stays empty until OKX states an ID.

Contract 24.2 adds `venue_assigns_child_client_ids` to the acknowledgement.
When true, the venue chooses child client IDs; requested leg IDs are not
guaranteed. An absent flag leaves that limit unstated. `child_orders` contains
only venue-stated identities.
`parent_client_conditional_id` preserves the parent independently of those
children and the native conditional selector.

Conditional placement and edit replies retain returned fills, refused financial
rows and child identity reads even when the command outcome is a failure.
EXI records fills and observed child orders through its existing financial
recorder. Read `record_problem` alongside the venue outcome and each identity
read; an acknowledgement alone still proves no fill or terminal state.

Keep a returned selector's optional `kind` when editing or canceling it.
`TRAILING` selects the venue's native trailing route where implemented;
omission keeps the existing conditional route. Conditional history returns the
same selector, so a later command can address the native order family.

Bounded order, position, ledger and same-account transfer histories retain
UID, wallet, ownership, native identity, source times, optional economics,
freshness and row refusals. Missing PnL or fee assets cannot be inferred.
Transfer limits carry only venue-stated values for the selected asset and
direction. [Binance](../venues/binance.md#private-operations) implements its
admitted native operations and states the forms and sources it cannot express.
[OKX](../venues/okx.md#native-orders-and-passive-account-reads)
implements its admitted native REST adapters. The
[Bybit chapter](../venues/bybit.md#account-commands-and-histories) names its
implemented operations and native representation limits. The
[Kraken chapter](../venues/kraken.md#rest-orders-and-account-reads) names its native
REST routes and representation limits. Unimplemented
operations return typed capability failures. Private acceptance and economic
effects remain unverified.

To adopt additional private payloads, set `additional_event_kinds` explicitly.
Each requested kind receives an admission or problem before events. Every
connector admits only its declared kinds. OKX admits conditional records from
its business source; Binance and Bybit admit conditional-order events. Kraken
admits conditional updates on both wallets and ledger entries on Spot.
Unavailable kinds receive explicit refusals. An empty opt-in keeps the old
payload vocabulary. The existing supervisor retains each source's epoch,
repair and failure scope. Conditional events use the record's
`parent_client_conditional_id` for namespace attribution; a native selector or
venue-assigned child ID does not establish the parent's owner. A venue must
populate that field before its conditional events reach named-namespace
subscribers. An absent parent has the existing `foreign` attribution.
Ledger and position-history facts without ownership
provenance require an account-wide subscription.
