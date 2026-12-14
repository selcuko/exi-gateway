# Gate

EXI acquires live Spot and USDT-perpetual data from Gate. Public history also
covers BTC- and USD1-settled perpetuals and dated delivery contracts selected
through `ListCatalog.include_additional_futures_products`. Private REST and
streams use the classic Spot and USDT-perpetual account lanes. Their venue
acceptance requires credentialed verification.

## Instruments and quantities

Spot catalog rows come from `GET /api/v4/spot/currency_pairs`; perpetual rows
come from `GET /api/v4/futures/usdt/contracts`. Canonical identities remove
the native underscore, so `BTC_USDT` is `BTCUSDT`. Spot keeps every published
quote asset. The unchanged catalog selection keeps USDT direct perpetuals. The additional
selection keeps each product's native symbol, settlement asset and delivery
expiry. Delivery names retain their date: `ETH_USDT_20261023` becomes
`ETHUSDT20261023`. Additional products expose their history families; EXI
refuses live subscriptions and private execution on those products.

Perpetual sizes are native contract counts. EXI requests Gate's decimal-size
representation on WebSocket and every futures REST request with
`X-Gate-Size-Decimal: 1`, and converts each size to base quantity with the
catalog's exact `quanto_multiplier`. A decimal-sized contract can have no published
quantity increment. Its catalog `step_size` stays absent; that does not block
public feeds, but a consumer that needs an execution or replay grid must
report the missing rule. Gate's [current futures WebSocket reference](https://www.gate.com/docs/developers/futures/ws/en/) and [REST contract reference](https://www.gate.com/docs/developers/apiv4/en/futures/) describe those units.

`GetMarginTerms` and `GetRiskTiers` read public
`/api/v4/futures/{settle}/risk_limit_tiers` or
`/api/v4/delivery/{settle}/risk_limit_tiers`, selected from the catalog, with
the native `contract` parameter. Limits and deductions use the settlement
currency. For USDT perpetuals, margin terms declare `LARGER_SIDE_AT_MARK`:
the larger of long positions plus opening buys and short positions plus
opening sells, valued at mark and excluding reducers. Gate's
[risk-limit rule](https://www.gate.com/help/futures/futures-logic/22162/risk-limit)
states the formula. `resting_order_loss` and `available_balance_basis` remain
`UNPUBLISHED` until read-only account measurements settle them. The
proposed wallet-minus-occupied-margin rule has only a deprecated-field account
example; it does not establish the treatment of current cross-account fields.
No new method value is established by that example. See
[margin terms and risk tiers](../guides/catalog.md#read-margin-terms-and-risk-tiers).
Futures execution constraints state that there is no minimum notional.
The spot catalog leaves `spot_commission_assets` absent: individual fills
state `fee_currency`, but Gate declares no definite market-wide charge rule.

Gate's [liquidation mechanism](https://www.gate.com/help/futures/futures-logic/22159/liquidation-mechanism)
states a liquidation fee rate of 0.075%, which EXI declares as a
liquidation-clearance fee rate of `0.00075`.

## Public acquisition

| Market | Families |
| --- | --- |
| Spot | trade, BBO, 100-level depth delta and snapshot, ticker statistics, Kline |
| USDT perpetual | Spot families plus mark price, index price, funding rate, open interest, liquidations, and the polled statistics below |

Trades use `spot.trades` or `futures.trades`; the signed futures size states the taker
side. BBO uses `book_ticker`. Ticker streams supply 24-hour fields and, for
perpetuals, mark, index and funding values. Candlesticks use the venue's
final-window flag. The [Spot WebSocket reference](https://www.gate.com/docs/developers/apiv4/ws/en/) describes the channels.

Gate depth updates state the first and last native update IDs and absolute
quantities. EXI joins them to `with_id=true` REST snapshots at 100 levels.
Spot reads `/api/v4/spot/order_book`; perpetuals read
`/api/v4/futures/usdt/order_book`. A sequence gap or connection change starts
a new REST seed. The snapshot and delta FeedIds remain separate feeds.

Perpetual open interest is the ticker's `total_size`, contracts converted to base
quantity by the quanto multiplier; Gate states no quote value there.
Liquidations come from `futures.public_liquidates`, which merges a contract's liquidation orders
within one aggregation period into one push. `size` is the signed order
size in contracts, positive a buy as in `futures.trades`; `price` is the order
price.

Four statistics are polled from `GET /api/v4/futures/usdt/contract_stats`
(`limit=1`, interval `5m`, `15m`, `30m`, `1h`, `4h` or `1d`). One answer serves
all four families of a contract and interval:

| EXI family | Fields |
| --- | --- |
| Taker volume | `long_taker_size` as buy and `short_taker_size` as sell, contracts converted to base quantity |
| Long/short ratio | `lsr_account`. Gate states no shares, so EXI derives them as r / (1 + r) and 1 / (1 + r), `shares_origin` `DERIVED`. |
| Top-trader ratio | `top_lsr_account`, shares derived the same way |
| Open-interest history | `open_interest` in contracts, converted to base quantity, and `open_interest_usd` as stated with unit `QuoteAsset` and asset `USD`; `open_interest_quote` is absent |

Live and historical Klines support `1m`, `5m`, `15m`, `30m`, `1h`, `4h`,
`8h`, and `1d`. Spot history preserves base and quote volume from the venue's
separate fields. Perpetual history converts contract volume to base quantity
and keeps `sum` as quote volume.

## Public history

Gate's [Spot currency-pair schema](https://www.gate.com/docs/developers/apiv4/en/spot/)
lists quantity limits but no per-pair pending-order cap. EXI therefore leaves
Spot `maximum_open_orders` absent.

A page exhausts the selected API query, not the venue's entire publication.
Derivative trade requests send `X-Gate-Size-Decimal: 1` so fractional contract
counts and their signed taker side survive the venue response.

| Read | Native source and meaning |
| --- | --- |
| Individual trades | `spot/trades`, `futures/{settle}/trades`, `delivery/{settle}/trades`; exact native IDs. Spot quantities are base assets; derivatives retain contract counts. |
| Trade candles | Existing Kline RPC; direct derivative volume uses the catalog multiplier. Inverse contract volume cannot satisfy its required base-volume meaning and is unavailable. |
| Mark candles | Existing mark-candle RPC; `candlesticks` with `mark_<contract>`, including delivery and inverse price series. |
| Index candles | `GetHistoricalIndexPriceKlines`; `index_<contract>` and its catalog quote asset. OHLC has no invented volume. |
| Settled funding | Existing funding RPC; official [perpetual funding history](https://www.gate.com/docs/developers/apiv4/en/futures/#futures-market-historical-funding-rate) rows `t` and `r`. Delivery contracts have no perpetual funding. |
| Historical OI | Perpetual `contract_stats`: contract counts and the stated quote-valued OI. |
| Ratios | `lsr_account` counts position holders; top accounts use `top_lsr_account`, top positions use `top_lsr_size`. No proportions are manufactured. |
| Taker volume | Native `long_taker_size` and `short_taker_size`, in contracts; these are not relabeled buy/sell volume. |
| Liquidation orders | Perpetual `liq_orders`: signed order size determines Buy/Sell, with native order price and contract quantity. `left` is reserved and supplies no executed quantity. The public response has no order ID; colliding times or a full response without a cursor refuse. |

Gate supplies no admitted historical BBO, full book, depth delta or ticker-stat
series. It supplies price candles rather than historical mark/index point
observations. Unsupported scopes and kinds return typed problems.

EXI extrapolates Gate's observed funding retention to a 180-day window.
Earlier windows receive `OUTSIDE_VENUE_RETENTION` with that boundary tagged
`DERIVED`; Gate does not state an exact first retained instant. A delivery
contract returns `NativeInstrument` as an unsupported funding scope, not a
retention refusal. Candle and
liquidation oldest retention remain unstated. Liquidation queries use a one-hour
span. Statistics request both `from` and `to` and continue through the requested
range even when an acquired segment is empty or short.

Gate's [futures statistics endpoint](https://www.gate.com/docs/developers/apiv4/en/futures/)
ignores `from` on history reads and returns up to `limit` samples ending at
`to`, or one additional sample when `to` is itself a sample time. EXI sends
`to` one second before each requested segment ends and keeps only rows in the
caller's half-open window. Gate's explicit HTTP retention errors remain
unavailable.

The shared history seam enforces its existing request, byte and deadline bounds. The
[global quota table](https://www.gate.com/docs/developers/apiv4/en/#frequency-limit-rule)
states public quotas per endpoint. EXI consumes Gate's remaining/reset headers and shares the existing rate accounting and native deferral handling;
its aggregate dispatch budget is not reported as an endpoint's native quota.

## Private account lanes

One API v4 key and secret serve the admitted classic account lanes; key mode
`1` is classic, while legacy unified mode remains excluded. The key-information
read uses `account/main_keys` and reports the supported permission observations
without key material. `sub_accounts?type=0` is passive inventory only; it
neither enrolls a sub-account nor grants access to it.

Order commands use REST. Ordinary placement, cancellation, amendment, query,
open orders and cancel-all use `spot/orders` or `futures/usdt/orders`. Native
batches retain each leg's result and an unanswered leg's transport phase. An
undecodable item carries its own transport refusal while other outcomes remain.
Batches are not atomic and are not retried after possible dispatch. Published
batch limits are four Spot pairs with ten orders per pair, ten perpetual
placements, twenty cancellations, five Spot amendments and ten perpetual
amendments.

A market order row carries no price and no time in force. Gate states a Spot
market order with `ioc` or `fok`, and a perpetual one with price 0 and `ioc`
([Spot order](https://github.com/gateio/gateapi-python/blob/master/docs/Order.md),
[futures order](https://github.com/gateio/gateapi-python/blob/master/docs/FuturesOrder.md));
the order itself has neither. Order reads, open orders, command answers and
order events read rows by this one rule.

Price-triggered orders use `price_orders`; perpetual amendment uses
`price_orders/amend`. Spot offers no price-order amendment. EXI sends the
parent client label and returns only venue-stated child order IDs. Acknowledgements set
`venue_assigns_child_client_ids`: requested leg labels are not applied. Price
orders report child order IDs without a child client ID. Records preserve the
parent from the returned `put.text` or `initial.text`; acknowledgements with
only a native ID leave it absent. Private price-order events use that parent
for namespace attribution. Linked OCO/OTO/OTOCO forms remain unavailable.

USDT-perpetual trailing orders use the native
[`autoorder/v1/trail` routes](https://www.gate.com/docs/developers/apiv4/en/futures/#create-trail-order)
and contract 24.2.0's `TRAILING` selector kind. Preserve the kind for cancel and
edit commands. Placement carries one market leg, the parent `text`, signed
contract quantity, last/index/mark reference and exact absolute distance or
fraction converted to a native percentage. Activation follows the leg side:
sells activate at or above the stated price, buys at or below it.
Native updates change quantity, activation price, reference or offset; a
quantity update reads the native detail to retain its sign. A limit-price edit
is unavailable because trailing execution is at market.

Trailing history selects `native_kinds=["trailing"]` on the Futures wallet.
The native list uses `start_at`, `end_at`, creation-time sorting and numbered
pages; EXI retains the requested half-open window and continuation. Records
keep `TRAILING`, returned parent `text` and actual `suborder_id`/`suborder_text`.
The documented price-order list cannot select a historical window, so that
source remains unavailable. Oldest trailing retention and private pagination
are unverified. No ordinary fill or full order observation appears in the
documented conditional replies; placement/edit financial lists remain empty.
Later fills use the existing private fill path.

A client label must fit Gate's 28-byte bound; EXI sends `t-` before the unchanged
label and attributes it by the prefixes consumers register. Gate is executable
like every venue; its private paths are not yet proved with a Gate key.

| Read or command | Implementation and source limit |
| --- | --- |
| Balances and account snapshot | `spot/accounts`, `futures/usdt/accounts`; source fields stay optional where unstated. Snapshots retain both balance and position row refusals, each position row naming the instrument it states. Per Gate's [`FuturesAccount` schema](https://github.com/gateio/gateapi-python/blob/master/docs/FuturesAccount.md), portfolio-credit accounts (`enable_credit = true`) and non-classic `margin_mode` values (`1` cross-currency, `2` combined) are refused; classic accounts (`margin_mode` `0` or omitted) map `available` to `available_balance`, while new-classic `cross_available` remains separate until read-only account measurements settle `available_balance_basis`. |
| Positions | Native positions, contract-to-base conversion and published direction, prices, leverage and PnL; no computed PnL. |
| Fills | `spot/my_trades`; explicit-window futures reads use [`my_trades_timerange`](https://www.gate.com/docs/developers/apiv4/en/futures/#query-personal-trading-records-by-time-range), whose fill ID is `trade_id`. Recent reads and private streams use `id`. Ordinary fill economics remain exact. Multiple fee assets are retained as native source entries rather than a fabricated single-asset commission. |
| Funding income and account ledger | `account_book`; signed movements, native IDs and kinds. Account-wide reads are required where rows cannot prove consumer ownership. |
| Order history | Spot finished orders and futures `orders_timerange`; native continuations retain the requested scope and window. |
| Position history | Gate's close/position-history rows omit the native record ID this contract requires; typed unavailable, not an invented ID or computed closure. |
| Fees | Authenticated Spot fee and per-instrument futures fee reads; negative published fees retain rebates. |
| Configuration | Account-wide position mode; instrument margin mode and leverage through the existing configuration interface. No unrelated account-setting action is added. |
| Own-wallet movement | Spot ↔ USDT futures through `wallet/transfers`; lookup by `tx_id`. Observation time remains producer time when the venue supplies no transfer time. No chronological transfer-list or exact transfer-limit source is admitted. |
| External transfers | Read-only deposit and withdrawal history from the native recent window. Address generation and money leaving Gate are excluded. |

The private sources subscribe to Spot orders, user trades, balances and price
orders, and to USDT-perpetual orders, user trades, balances, positions and auto
orders. They use the existing source supervisor, epochs and repair reads.
Conditional payloads require the existing explicit opt-in. Ledger and
position-history event kinds remain unavailable where the streams omit the
required identity. WebSocket order commands are not implemented.

Withdrawals, address generation, sub-account/key management, new margin loans,
earn, convert, copy trading, bots, institutional and new private product lanes
remain unsupported. Permission inventory grants none of those actions.

## Evidence limits

The [test suite](../operations/test-suite.md) judges the public history readers
and stream decoders against retained venue replies. A liquidation answer with
two orders at one time and no order ID is refused because the reader cannot
continue that boundary without losing an identity.

Every private endpoint above has documentation and build evidence only.
Signing acceptance, entitlements, returned private fields, order effects,
batch correlation, child IDs, fees, transfers, reconnect and durable effects
remain unverified against Gate. Compilation is not venue acceptance.
