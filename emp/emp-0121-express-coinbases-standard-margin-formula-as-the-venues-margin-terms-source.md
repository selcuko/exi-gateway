# EMP-0121: Express Coinbase's standard-margin formula as the venue's margin-terms source

- **Status:** Accepted and landed
- **Issue:** #132 (closes #43)
- **Implementation:** [Coinbase](../docs/venues/coinbase.md),
  [catalog guide](../docs/guides/catalog.md),
  [changelog](../docs/changelog.md)

## Problem and evidence

`GetMarginTerms` remained not declared for Coinbase because Coinbase Global
Derivatives (`drb.coinbase.com`, Deribit-powered Retail Advanced Trade API)
publishes a continuous standard-margin leverage curve (`IM = 1 / L(N)`,
`MM = 2/3 · IM`, parameterized by `C1`–`C4`, tier assignment, and `NMax`)
rather than a discrete `RiskTier` step schedule (#43). Encoding samples of the
continuous curve as `RiskTier` rows would invent step boundaries the venue does
not state, while serving standard terms without checking the account's margin
model would understate maintenance margin for Cross Portfolio (`cross_pm`)
accounts (`0.8 · IM` / scenario matrix).

## Decision

Extend `margin_terms.proto` additively within the open `28.1.0` minor release
train (baseline `28.0.1`) with `StandardMarginFormula`, `MarginDecimalFact`,
`MarginTierLabelFact`, `MarginTerms.standard_margin_formula`,
`MarginTerms.account_margin_model`,
`MARGIN_INITIAL_BASIS_STANDARD_MARGIN_CURVE`, and
`MARGIN_MAINTENANCE_BASIS_FRACTION_OF_INITIAL_MARGIN`. Keep `MarginTerms.table`
at field 1 and validate that exactly one of `table` and
`standard_margin_formula` is present.

Add `MarginTermsSource::AccountStandardMarginFormula` and
`Venue::standard_margin_formula` to the venue seam, and implement them for
Coinbase:

- `GetMarginTerms` requires `account_scope` for Coinbase and reads the
  account's margin model through `GetDerivativesConfiguration`
  (`private/get_account_summary`).
- For a `cross_sm` (`CrossStandard`) account, EXI serves the instrument's
  published tier assignment, `C1`–`C4`, `NMax`, and `2/3` ratio from the
  official standard-margin tables, each field carrying its documentation URL,
  computing no margin values.
- When the Coinbase futures catalog is loaded, EXI cross-checks the
  instrument's public `max_leverage` against the tier's `C1` and refuses with
  a typed problem if they disagree, catching silent re-tiering.
- For `cross_pm` or other account models, and for untiered contracts (such as
  RWA perpetuals), EXI returns a typed unsupported refusal naming the model or
  instrument.

## Coverage, cost, and alternatives

- **Venue coverage:** Coinbase futures gains `GetMarginTerms`, closing the
  final undeclared venue cell in #43 (all eight futures venues now declare).
- **Contract and version effect:** Additive fields, messages, and enum values
  in the open `28.1.0` minor release train, regenerated via `make codegen`.
- **Cost:** One additional authenticated `private/get_account_summary` read per
  `GetMarginTerms` call (none on any hot path) and static parameter tables.
- **Alternatives rejected:** Encoding 10/25/50/75/100%-of-`NMax` samples as
  `RiskTier` rows invents step boundaries; declaring standard terms without
  account gating misstates `cross_pm` accounts; keeping Coinbase not-declared
  leaves #43 open.
- **Evidence:** Contract validation tests in
  `crates/exi-contract/tests/core_contract.rs`, transcription fixture under
  `corpora/coinbase/deterministic/`, formula/cross-check tests in
  `crates/exi-venues/tests/coinbase_margin_terms.rs`, gRPC account-gating tests
  in `crates/exi-gateway/tests/core_runtime.rs`, and updated declaration check
  in `crates/exi-suite/tests/venues_b.rs`.
