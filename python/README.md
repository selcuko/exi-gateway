# exi-gateway

The typed, asynchronous Python SDK for [EXI](https://github.com/selcuko/exi-gateway),
a self-hosted gRPC gateway to cryptocurrency trading venues. It is generated
from the `exi.v1` contract's descriptor: immutable DTOs with the contract's
validation, async clients for the five services, exact-decimal helpers, and the
contract version and descriptor digests a client checks against the server. Its
modules import as `exi` and `exi.v1`.

```bash
pip install exi-gateway==28.0.1
```

The package's version is the EXI release it was generated from. Use the
release whose contract major equals the server's and whose minor is no newer.
The [quickstart](https://github.com/selcuko/exi-gateway/blob/main/docs/quickstart.md)
connects to a server, checks its identity and reads one catalog, and the
[SDK guide](https://github.com/selcuko/exi-gateway/blob/main/docs/clients/python.md)
covers the clients and DTOs.

In the repository, the source under `src/` is generated output that Git does
not track: `make sdk` writes it from the committed contract artifacts. Do not
edit generated modules.

Licensed under either of the Apache License, Version 2.0 or the MIT license, at
your option.
