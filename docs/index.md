# EXI

EXI is a self-hosted gateway between its consumers and cryptocurrency trading
venues. It opens public and private streams, makes venue REST calls, holds
credentials, sends account commands, and turns each venue's responses into one
typed gRPC contract, `exi.v1`.

The site holds the documentation of each release; its version chooser selects
one.

Most readers need to keep two things separate:

1. **The contract** says what can cross the boundary and which values are valid.
2. **The current server** is one Rust implementation of that contract.

A field in the Protobuf descriptor is a wire promise. A module inside the Rust
server is not.

## Where each answer comes from

| If you need to know… | Read or inspect… |
| --- | --- |
| Which behavior and responsibilities EXI owns | [Governance](governance.md) |
| Which RPCs, fields, tags, oneofs, and streaming shapes exist | The `exi.v1` Protobuf descriptor and [generated reference](contract/services.md) |
| Which values are accepted and how they are encoded | The Rust contract crate and [validation guide](contract/validation.md) |
| Whether a client and server can work together | [Compatibility](contract/compatibility.md) and the build identity from `GetIdentity` |
| How this server currently boots, dispatches, and supervises work | The [runtime guide](implementation/runtime.md) |
| How to call EXI from Python | The generated [Python SDK](clients/python.md) |
| How to run and configure EXI | [Configuration](operations/configuration.md) and [identity and status](operations/health.md) |

## The current contract

The [service reference](contract/services.md) is generated from the checked-in
descriptor. It shows the contract version, source and descriptor hashes, all
five services, every RPC, and links to every message and enum. Those values are
generated so the hand-written guides do not have to copy them.

## How source becomes a running service

```mermaid
flowchart TB
    P[Protobuf source] --> D[Descriptor]
    P --> RUST[Rust contract types]
    RULES[Validation and canonical encoding] --> RUST
    D --> PY[Python DTOs and clients]
    D --> DOCS[Generated schema reference]
    RUST --> SERVER[EXI Rust server]
    SERVER --> VENUES[Venue adapters]
```

The descriptor covers wire shape: field numbers, types, presence, oneofs,
services, and stream direction. The contract crate adds rules Protobuf cannot
express, such as exact-decimal encoding and cross-field checks. Both the server
and generated SDK use those artifacts.

## Source map

| Part | Repository path |
| --- | --- |
| Protobuf contract | `crates/exi-contract/proto/exi/v1/` |
| Release and contract version declaration | `Cargo.toml` `[workspace.package] version` (`contract-version.txt` is generated from it) |
| Validation and canonical encoding | `crates/exi-contract/src/` |
| Descriptor and hashes | `crates/exi-contract/generated/` |
| Rust server | `crates/exi-gateway/src/` |
| Venue adapters | `crates/exi-venues/src/venue/` |
| Python SDK packaging | `python/` |
| SDK generation | `scripts/generate_exi_python.py` |
| Reference generation | `scripts/generate_exi_docs.py` |
| Make targets | `Makefile` |

## Choose a route

- **Connect for the first time:** [quickstart](quickstart.md)
- **Consume public data:** [catalog reads](guides/catalog.md), then
  [market-data streams](guides/market-data.md)
- **Read accounts or send commands:** [execution workflow](guides/execution.md),
  then [failures and retries](guides/failures.md)
- **Manage venue keys, observe transport facts or change OKX configuration:**
  [administration](guides/administration.md)
- **Implement against the contract:** [contract overview](contract/overview.md),
  [validation](contract/validation.md), and [streaming](contract/streaming.md)
- **Maintain the Rust service:** [runtime](implementation/runtime.md),
  [RPC dispatch](implementation/rpc-dispatch.md), and
  [stream internals](implementation/streams.md)
- **Run EXI:** [configuration](operations/configuration.md) and
  [identity and status](operations/health.md)
- **Build or release it:** [development](operations/development.md),
  [versioning](versioning.md), and the [changelog](changelog.md)
