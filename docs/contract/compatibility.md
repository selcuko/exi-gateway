# Compatibility

A consumer reads `DiscoveryService.GetIdentity` before making domain calls.
The response identifies the running build and the contract version it serves,
and nothing else. The consumer compares versions locally: majors must match and
the server minor must be at least the consumer minor. Patch versions identify
releases but do not affect this comparison.

There is no negotiation or feature handshake. An incompatible version, or a
server that does not implement the identity call, stops dependent work. A
reconnect reads the new process's identity again.

## Name what you use

EXI publishes no list of venues, capabilities or operations. The consumer's own
configuration names the venue, market, wallet and feeds it uses. A call for a
scope this EXI does not serve, such as a venue without credentials or an
operation the venue does not declare, is refused on that call with a typed
not-declared reason. That refusal is terminal: it describes the consumer's
configuration, not an outage, and retrying it changes nothing.

```text
connect
    → GetIdentity
    → compare contract versions locally
    → name the venue, market and namespace from the consumer's configuration
    → open a market-data stream or use an explicit execution context
    → make domain calls; a scope EXI does not serve is refused on the call
```

Within a major, compatible additions preserve existing consumer behavior.
[Governance](../governance.md#the-contract) owns that promise and the
[versioning policy](../versioning.md) owns release identity.

The generated [service reference](services.md) publishes contract, source and
descriptor identities. The SDK is generated from that descriptor through Make.
