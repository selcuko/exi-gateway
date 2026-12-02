# Venue facts

These pages explain each venue adapter's current routes, message mappings,
units and unsupported operations. The source under
`crates/exi-venues/src/venue/<venue>/` shows the implementation; venue
references explain the native fields. The [test suite](../operations/test-suite.md)
describes what retained public captures can establish and what remains unjudged.

Numbers EXI declares, such as request weights, budgets, clock tolerance and the
per-connection topic limit, stay in `crates/exi-venues/src/venue/<venue>/declaration.rs`,
where each value already cites its source. These pages link to those values
rather than copying them. [Venue adapters](../implementation/venue-adapters.md)
explains how the declarations are used.

EXI is not affiliated with, endorsed by or sponsored by any of these venues.
Their names are trademarks of their owners and are used only to say which
venue API EXI talks to.

- [Binance](binance.md)
- [Bybit](bybit.md)
- [Coinbase](coinbase.md)
- [Gate](gateio.md)
- [Kraken](kraken.md)
- [KuCoin](kucoin.md)
- [MEXC](mexc.md)
- [OKX](okx.md)
