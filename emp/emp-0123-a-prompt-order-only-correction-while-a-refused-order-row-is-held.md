# EMP-0123: A prompt order-only correction while a refused order row is held

- **Status:** Accepted and landed
- **Issue:** #134 (originally filed as EMP-0122; renumbered to EMP-0123 after #113 claimed EMP-0122 in #136)
- **Implementation:** PR #138 (`908e6e7`, merged at `7534a98`),
  [streams](../docs/implementation/streams.md)

## Problem and evidence

A refused order row held in the account picture (`refused_orders`) is cleared
only by a correction whose open-order read refuses nothing. Because a private
WebSocket frame whose events all apply starts no correction, the stream event
that ends a refused order neither clears the refused row nor triggers a round.
A consumer reading without venue-fresh stays blocked until the hourly fallback
(`CORRECTION_FALLBACK_MS`, 3,600,000 ms) or an unrelated trigger (#15), and
the refused row is not fills evidence so the one-second-doubling fills backoff
never covers it. An earlier withdrawn one-minute full-correction build measured
2–5% of Binance's per-minute weight while a refusal rested, and 20–40% of
Kraken Spot when balance reads were included.

## Decision

While the account picture holds a refused order row at a round's end, cap the
wait to the next correction at sixty seconds — strictly a ceiling on the wait,
never a pull-forward over the fills or problem backoffs. Run that prompt round
as an order-only correction: issue only `GetOpenOrders` for wallets holding a
refused order row (narrowed to the refused rows' named instruments where
available via EMP-0118, and wallet-scoped for unscoped refusals).

Apply an order-only update that replaces refused order rows and merges the
read's orders and absences while leaving balances, positions, position
refusals, correction scopes, last-correction time and the gap flag untouched.
Do not publish a balance update, do not feed fills evidence, and do not fail
the source's repair status. Once a prompt round refuses nothing, the refused
rows clear and ordinary correction triggers resume.

## Coverage, cost, and alternatives

- **Venue coverage:** Applies uniformly to every credentialed venue; no cell
  changes shape.
- **Contract and version effect:** None; internal private-service correction
  cadence and read selection only.
- **Cost:** One ceiling constant and an order-only apply path reusing existing
  open-order reads; zero balance or position reads during a prompt round.
  Declared order-only per-minute weight while one row rests: Binance Spot 1.33%,
  Binance futures 1.67%, Bybit 0.03%, Kraken Spot 5%, Kraken futures 0.07%,
  MEXC 0.17%, Gate 0.08%, Coinbase 0.13%; KuCoin Spot falls from 7.5% (300
  loaded pairs) to one pair whenever the refused row names its instrument;
  OKX local weight declares 0.17% (venue docs price it at 25, so no headroom
  claim is made).
- **Alternatives rejected:** Pulling the fills backoff forward conflicts with
  fills cadence; a one-minute full correction includes balance reads (20–40% on
  Kraken Spot); waiting for the hourly fallback leaves #15 open.
- **Evidence:** Unit and fake-clock cadence tests in
  `crates/exi-gateway/src/private_service/{picture,round,source}.rs` and
  Postgres integration tests in `crates/exi-gateway/tests/postgres.rs`
  verifying sixty-second clearance with zero balance or position reads.
