# Security

## What EXI holds and can do

EXI holds venue API credentials, in its Postgres store and in memory, and
sends orders, cancels and transfers with them. Whoever can call EXI's gRPC
listener can read the accounts EXI holds keys for and trade on them.

The gRPC listener has no TLS and no client authentication: anyone who can
reach it can read accounts and trade. The measurement listener, which serves
metrics, is also unauthenticated.

## How to deploy it

- Bind the listener to loopback or to a private network that only trusted
  clients reach. EXI refuses to start on an address that fails its
  private-address check; see
  [configuration](docs/operations/configuration.md).
- Give remote clients access only through an authenticating TLS proxy that you
  control.
- Keep the measurement listener on the same private network.
- Give the venue API keys EXI holds only the permissions you need it to use,
  and restrict them to your egress addresses where the venue allows it.

## Supported versions

Security fixes go into the latest release of the current major version.

## Reporting a vulnerability

Report a vulnerability through GitHub's private vulnerability reporting: open
the repository's **Security** tab and choose **Report a vulnerability**. Do not
open a public issue for it.
