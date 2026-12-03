# Quickstart

This is the smallest useful EXI check. It starts the released server on your
own machine, opens a gRPC channel, checks the running contract and build
identity, and fetches one public instrument catalog. It needs no venue
credentials and no Postgres, and it changes no account state.

## Run the server

Download the archive for your platform from the
[`v28.0.1` release](https://github.com/selcuko/exi-gateway/releases/tag/v28.0.1)
together with `SHA256SUMS`, and check the archive before you unpack it. On an
Apple silicon Mac:

```bash
shasum -a 256 --ignore-missing -c SHA256SUMS
tar -xzf exi-28.0.1-aarch64-apple-darwin.tar.gz
cd exi-28.0.1-aarch64-apple-darwin
./bin/exi
```

On Linux on x86-64, use `exi-28.0.1-x86_64-unknown-linux-gnu.tar.gz` and
`sha256sum --ignore-missing -c SHA256SUMS`. Linux needs glibc 2.35+, OpenSSL 3
and CA certificates; on an older system, build from source as described below.

Without any setting, EXI listens on `127.0.0.1:50051` and serves public market
data only. Its gRPC listener has no TLS and no client authentication, so keep
it on loopback or a private network; see [Security](https://github.com/selcuko/exi-gateway/blob/main/SECURITY.md)
before you expose it anywhere else. [Configuration](operations/configuration.md)
lists every setting.

## Connect and make the read

In another terminal, install the Python SDK of the same release:

```bash
pip install exi-gateway==28.0.1
```

Save the following as `exi_quickstart.py`. Change `target` if EXI is not on the
local host. Change the catalog scope only when you mean to read another venue or
market.

```python
import asyncio

from exi import (
    CONTRACT_VERSION_MAJOR,
    CONTRACT_VERSION_MINOR,
    CatalogScope,
    ExiClient,
    ExiVenue,
    IdentityRequest,
    ListCatalogRequest,
    MarketType,
    create_transport,
)


async def main() -> None:
    target = "127.0.0.1:50051"
    transport = create_transport(target, client_id="exi-docs-quickstart")
    client = ExiClient(transport)
    try:
        identity = (await client.discovery.get_identity(IdentityRequest())).identity
        version = identity.contract_version
        if version.major != CONTRACT_VERSION_MAJOR or version.minor < CONTRACT_VERSION_MINOR:
            raise RuntimeError(f"incompatible EXI contract: {version}")
        print(
            "EXI",
            identity.contract_version,
            identity.source_git_sha,
            identity.target_triple,
        )

        catalog = await client.catalog.list_catalog(
            ListCatalogRequest(
                scope=CatalogScope(
                    venue=ExiVenue.EXI_VENUE_BINANCE,
                    market_type=MarketType.MARKET_TYPE_SPOT,
                )
            )
        )
        if catalog.problem is not None:
            raise RuntimeError(
                f"catalog unavailable: {catalog.problem.title}: {catalog.problem.detail}"
            )
        assert catalog.snapshot is not None
        print("catalog instruments", len(catalog.snapshot.instruments))
    finally:
        await client.close()


asyncio.run(main())
```

Then run it:

```bash
python exi_quickstart.py
```

Binance refuses connections from some regions. If the catalog read reports
that Binance refused it, set the scope to `ExiVenue.EXI_VENUE_KRAKEN` with
`MarketType.MARKET_TYPE_SPOT` and run it again.

## What you have proved

A successful run proves four things about the endpoint you selected:

- it answered over gRPC;
- its contract version is compatible with this consumer;
- it returned a valid build identity;
- it returned a typed catalog snapshot for the exact scope in the request.

It says nothing yet about account credentials, private-stream state, exposure
permission, or support for every venue operation. EXI publishes no list of
those: each call answers for its own scope, and a scope this EXI does not serve
is refused on the call.

## Build from source

You need Rust through `rustup` (the repository's `rust-toolchain.toml` selects
the version), [`uv`](https://docs.astral.sh/uv/), GNU Make and Bash. From a
clone of the repository:

```bash
make build
make sdk
cargo run --locked -p exi-gateway --bin exi
```

`make sdk` writes the generated SDK under `python/src`. Run the quickstart
against it with the repository's locked environment:

```bash
PYTHONPATH=python/src uv run --locked --extra exi python exi_quickstart.py
```

[Development](operations/development.md) lists the other Make targets.

## Continue from here

- Public feeds: [Market-data workflow](guides/market-data.md)
- Instrument details and historical Klines: [Catalog workflow](guides/catalog.md)
- Account reads and commands: [Execution workflow](guides/execution.md)
- Failure handling: [Failures and retries](guides/failures.md)
