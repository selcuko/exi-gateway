# exi-contract

The versioned `exi.v1` contract of [EXI](https://github.com/selcuko/exi-gateway),
a self-hosted gRPC gateway to cryptocurrency trading venues, as Rust code.

The crate holds the Protobuf sources and their generated Rust types, the tonic
service traits and clients, the canonical descriptor and its SHA-256 digests,
and the rules Protobuf cannot express: exact-decimal encoding, cross-field
validation and canonical digests. Both the EXI server and its consumers build
against it.

```toml
[dependencies]
exi-contract = "28"
```

The crate's version is the EXI release it belongs to, and the release's contract
version. A consumer compares the server's version from `GetIdentity` before
making domain calls: the major must match and the server's minor must be at
least the client's. See [compatibility](https://github.com/selcuko/exi-gateway/blob/main/docs/contract/compatibility.md)
and the [contract overview](https://github.com/selcuko/exi-gateway/blob/main/docs/contract/overview.md).

Licensed under either of the Apache License, Version 2.0 or the MIT license, at
your option.
