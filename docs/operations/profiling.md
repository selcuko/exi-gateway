# Profiling

`Cargo.toml` defines two local profiling profiles alongside `release`, and
`make profile` runs the decode tier under timing and CPU sampling without
changing runtime behavior.

## Build profiles

| Profile | Inherited settings | Purpose and quotability |
| --- | --- | --- |
| `exi-debug` | `release`, `strip = false`, `debug = 2`, `lto = "thin"`, `codegen-units = 4`, `incremental = false` | Faster-linking local profiling build with symbols and line tables intact; timings are not quotable |
| `profiling` | `release`, `strip = false`, `debug = 2` | Release-codegen build with full debug info for final attribution; timings are not quotable |
| `release` | `lto = "fat"`, `codegen-units = 1`, `strip = true` (keeps `exi-gateway` symbols) | Production build; the only profile whose latency and CPU timings are quotable |

## Target and variables

```bash
make profile
make profile EXI_PROFILE=profiling EXI_PROFILE_CORPUS=/path/to/corpora
```

`make profile` builds `exi` and `exi-suite` with `$(EXI_PROFILE)`, runs
`exi-suite decode` once under `/usr/bin/time` (`-l` on macOS, `-v` on Linux),
and runs it again under `samply` on macOS or `perf` on Linux.

| Variable | Default | Meaning |
| --- | --- | --- |
| `EXI_PROFILE` | `exi-debug` | Cargo build profile (`exi-debug`, `profiling`, or `release`) |
| `EXI_PROFILE_CORPUS` | `corpora` | Capture root passed to `exi-suite decode` |
| `EXI_PROFILE_TRACE_RATE` | `1000` | Sampling frequency in Hz passed to `samply` or `perf` |
| `EXI_PROFILE_OUT` | `$(CARGO_TARGET_DIR)/exi-profile` (`target/exi-profile`) | Output directory for `env.txt`, `decode.log`, `time.log`, and the recorded trace |
