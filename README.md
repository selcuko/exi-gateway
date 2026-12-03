# EXI

Every cryptocurrency venue speaks its own dialect. Each has its own REST and
WebSocket APIs, its own way of writing decimals, its own errors and rate
limits, and its own order states. A trading system that talks to several
venues ends up carrying a translation layer for each one, and each layer
decides on its own how to round a price, what a missing field means and when a
refusal is worth a retry.

EXI is one self-hosted gateway that does that translation once. It connects to
the venues, holds your venue API credentials, and serves every venue through
one versioned gRPC contract, `exi.v1`. Your programs talk to EXI; EXI talks to
the venues.

EXI keeps four promises:

- **Exact decimals.** Prices, quantities and balances travel as exact decimal
  values, never through a binary float.
- **Typed absence.** A value the venue did not state is reported as absent,
  never filled with a default.
- **Venue facts only.** EXI reports what the venue said, with the venue's own
  identifiers and times, and invents no fact.
- **Refusals reported as refusals.** A request EXI or the venue refused comes
  back as a typed problem that says who refused it and whether a retry can
  help.

[Governance](docs/governance.md) states what EXI does and never does, in full.

## Venues

| Venue | Support |
| --- | --- |
| Binance | Supported: spot and USD-M futures |
| Bybit | Supported: spot and USD-M futures |
| OKX | Market data only, experimental |
| Gate | Market data only, experimental |
| KuCoin | Market data only, experimental |
| MEXC | Market data only, experimental |
| Kraken | Market data only, experimental |
| Coinbase | Market data only, experimental |

The [venue pages](docs/venues/index.md) say which markets each adapter serves
and what it reads and sends.

## Install

- **Server:** download the archive for `x86_64-unknown-linux-gnu` or
  `aarch64-apple-darwin` from the
  [releases](https://github.com/selcuko/exi-gateway/releases), check it against
  `SHA256SUMS`, and run `bin/exi`. Linux needs glibc 2.35+, OpenSSL 3 and CA
  certificates.
- **Python SDK:** `pip install exi-gateway` (imports as `exi`).
- **Rust contract:** add `exi-contract` to your `Cargo.toml`.

The [quickstart](docs/quickstart.md) starts the server, connects to it and
reads one public catalog, with no venue keys and no database. The rest of the
documentation lives under [docs/](docs/index.md).

## Security

EXI holds venue credentials and can trade with them, and its gRPC listener has
no TLS and no client authentication. Run it on loopback or on a private
network that only trusted clients reach. [SECURITY.md](SECURITY.md) explains
how to deploy it and how to report a vulnerability.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Contributions are signed off under the
Developer Certificate of Origin.

## Trademarks

EXI is not affiliated with, endorsed by or sponsored by any venue it connects
to. Venue names are trademarks of their owners and are used only to say which
venue API EXI talks to. The name EXI is unrelated to the W3C Efficient XML
Interchange format.

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or
the [MIT license](LICENSE-MIT), at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this work by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.
