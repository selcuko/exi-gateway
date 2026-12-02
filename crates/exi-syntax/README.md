# exi-syntax

The lossless syntax of venue text used by [EXI](https://github.com/selcuko/exi-gateway)
and its contract crate, `exi-contract`: exact decimal tokens and JSON documents
read without converting a number through a binary float. It has no
dependencies.

```toml
[dependencies]
exi-syntax = "28"
```

Its version is the EXI release it belongs to; `exi-contract` depends on the
`exi-syntax` of its own release.

Licensed under either of the Apache License, Version 2.0 or the MIT license, at
your option.
