# Administration workflow

AdministrationService manages venue credentials, streams transport facts for
an operator's display, and reads or changes account configuration.

## Manage venue credentials

An operator tool calls these RPCs on the operator's behalf. `GetCredentials` returns the
required key form for each venue and the recorded generations, without key
material. `ValidateCredential` signs venue reads with a candidate key and
returns the venue's statement; it stores nothing.

`ApplyCredential` validates the key again, stores the next generation and
replaces only the requested account's authenticated runtime. Its stable EXI
UID is separate from a native UID required by the key form; an empty UID
keeps the venue's one account.
`RetireCredential` names the venue and the exact active generation; other
accounts remain served. Both operations change stored credentials and require the
operator's selected action. Venue-stated permissions and expiry remain distinct
from an operator-supplied expiry.

## Observe transport facts

An operator tool subscribes to `StreamTransportFacts` for its display. EXI
sends the facts open at subscription, a `current_facts_sent` marker identifying
the producer, then changes. Each fact names its own scope and observation time;
the stream does not summarize a venue's health or grant trading permission.
See the generated [AdministrationService reference](../contract/services.md#administrationservice)
for request and result types.

## Read and apply account settings

`GetAccountConfiguration` names an explicit account and futures or unified
wallet, plus an optional instrument. Each setting states whether the endpoint
applies it to the account or that instrument. Binance reads account mode from
`GET /fapi/v1/accountConfig` and symbol settings from
`GET /fapi/v1/symbolConfig`; Bybit reads `GET /v5/account/info` and the selected
symbol's `GET /v5/position/list`. The native margin-mode text remains available
when the neutral cross/isolated enum cannot express it.

`ApplyAccountConfiguration` sends one typed setting. Binance leverage is one
integer for both sides, margin type is per symbol, and position mode is
account-wide. Bybit receives both exact buy and sell leverage values; its
unified margin mode is account-wide and the admitted position-mode action
targets one symbol. The adapter sends the venue's method and charges its
declared request weight. A successful reply is an acknowledgement; a later
READ is a separate fact about the resulting settings.

The operation runs even when the requested value is current. READ evidence
never applies a setting. An account without a configured owner is refused on
that call, independently of the other accounts.

## Read OKX account configuration

`GetOkxAccountConfiguration` takes a valid read context and the exact OKX
account identity. An optional leverage target narrows the read. The result
contains account mode, position mode, and the admitted leverage facts, or an
explicit failure.

EXI publishes no list of administration support. If this EXI serves no OKX
account, the call is refused with that reason. A transport problem shows on
the call itself.

## Apply an OKX configuration

`ApplyOkxAccountConfiguration` changes venue state. Give the request a unique
mutation identity and send only the target the operator selected.

The result is applied or a typed failure. A lost reply reports the transport
and later read evidence available to EXI. Read the exact account configuration
and compare it with the original request before deciding whether another
command is needed. EXI emits no indeterminate outcome.

OKX support says nothing about the account modes available at another venue.
Unsupported venue/account combinations return an explicit failure.

## Read key and sub-account inventory

Contract 24.1 adds `GetApiKeyInformation` and `GetSubAccounts`.
[Bybit](../venues/bybit.md) serves active-key and native sub-account inventory
reads; [Kraken](../venues/kraken.md) serves its configured key pair and account.
Unimplemented reads return typed capability failures. Key information preserves venue identity and permission observations
without key material; an omitted permission is unstated. Sub-account inventory
is paged and creates no served execution identity, management permission or
cross-account transfer authority. Neither call manages venue keys or accounts.
