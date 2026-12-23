# Development

The `Makefile` at the repository root holds every development command. Run
`make help` for the list. Python runs through `uv run --locked`, so every
target uses the locked tooling environment.

## Prerequisites

- Bash and GNU Make;
- Rust through `rustup`; `rust-toolchain.toml` selects the toolchain;
- [`uv`](https://docs.astral.sh/uv/), which provides Python and the locked
  tooling environment;
- PostgreSQL 16 server binaries, for `make test-postgres` only.

Buf and cargo-deny are downloaded by the targets that need them into `.tools/`,
at pinned versions checked against their published SHA-256.

## Commands

| Command | What it does |
| --- | --- |
| `make build` | Build every crate |
| `make test` | Run every Rust test that needs no real capture and no Postgres |
| `make test-postgres` | Run the Postgres store tests against a throwaway PostgreSQL 16 |
| `make lint` | Check formatting, run Clippy with warnings as errors, and lint and type-check the scripts |
| `make coverage-map` | Check the test suite's coverage map against EXI's source |
| `make codegen` | Write `contract-version.txt`, export the committed SDK inputs from Rust, and regenerate the descriptor artifacts and the Python SDK |
| `make sdk` | Generate the untracked Python SDK under `python/src` from the committed inputs, without compiling Rust |
| `make contract-check` | Run the release check with Buf, compare the committed SDK inputs with the Rust exports, prove SDK generation deterministic, and build the documentation |
| `make docs` | Regenerate the contract reference and build the site, with warnings as errors |
| `make docs-serve` | Regenerate the contract reference and serve the site locally |
| `make audit` | Check every dependency's license, source and advisories with cargo-deny |
| `make package-check` | Check the published crates' and the SDK's package contents, versions and licenses, and run the quickstart against a freshly built `exi` |
| `make test-corpora` | Run the tiers that read real captures; see [Test suite](test-suite.md) |
| `make profile` | Build with `exi-debug`, time the decode tier, and record a CPU trace; see [Profiling](profiling.md) |
| `make dco` | Require a `Signed-off-by` naming the author on every commit after `BASE`, or on every commit when `BASE` is unset |
| `make verify` | Run `lint`, `test`, `test-postgres`, `coverage-map`, `contract-check`, `audit`, `package-check` and `dco` |

GitHub Actions verifies pull requests, pushes to `main` and manual runs of the
Verify workflow by running the gates each change's inputs select. The Rust
gates — `lint`, `test`, `test-postgres` and `coverage-map` — run on Linux
x86-64 and macOS ARM64 self-hosted runners, and the contract, documentation,
license and packaging gates run on Linux. A gate whose inputs the change does
not touch reports itself skipped, and one `Required` job aggregates the gates
and the sign-off check, so branch protection requires only that context. A
compiling job runs under the shared compile cache through
`scripts/exi_cache.py`, which the runner host's variables enable; a pull
request from another repository runs the same gates without it.
Each job starts and stops its own compile server: its socket, locks and
temporary files live in the job's temporary directory, so a runner cleanup
that kills that server cannot stop another job's compilation. Jobs still
share the build root's slots, Cargo home and compile store.

Within the build root a slot's target is given up when it passes 15 GiB or
when no build used it for 48 hours. The whole root, the shared Cargo home
included, is held to 30 GiB by giving up its least recently built slot
targets first; a slot another build holds is left for a later build. The slot
the current build is about to use is given up only after every older lockable
target, when the root is still over the cap. When free space on the build
volume falls below its headroom, every lockable slot target is cleared as well.

[Versioning](../versioning.md) describes the release targets.

## Generation order

```text
Protobuf + version + Rust value rules
    → contract build and descriptor
    → Python SDK and descriptor artifacts
    → generated descriptor reference + maintained guides
    → static site
```

Hand-written pages explain how to use the contract. They do not copy the full
RPC, message, enum, or hash inventory that the generator already owns.

If Protobuf or Rust contract validation changed, run `make codegen` first. A
perfectly deterministic Markdown page built from an old descriptor is still
the wrong page.

## What the reference generator checks

`scripts/generate_exi_docs.py`:

- verifies the descriptor hash;
- confirms descriptor and source file sets agree;
- writes counts, hashes, method paths, comments, every field and enum, every
  service/RPC, and meaningful oneofs;
- distinguishes optional-presence oneofs from semantic unions;
- writes one page per Protobuf source file;
- deletes generated pages the current descriptor no longer produces.

## Generated pages are outputs, not sources

Git does not track `docs/contract/services.md` or `docs/contract/schema/*.md`.
`scripts/generate_exi_docs.py` declares those paths in `OUTPUT_PATTERNS`,
`scripts/docs_generated_pages.py` turns that declaration into the managed
`.gitignore` block, and every site build regenerates the pages first.

`make docs` reports when the `.gitignore` block no longer matches the declared
outputs or a generated page has been added back to the index. After changing
an output path, run `uv run --locked python scripts/docs_generated_pages.py`
and commit `.gitignore`.

## Troubleshooting

| Failure | Response |
| --- | --- |
| `uv.lock needs to be updated` | Run `uv lock`, inspect the diff, and commit it |
| Descriptor hash mismatch | Stop and rebuild and review the contract artifacts with `make codegen` |
| Generated page tracked again | Run `git rm --cached` for the listed pages; `make docs` names them |
| Protobuf breaking change | Restore compatibility or make a major release |
| Descriptor shape changed in a patch | Use the minor or major bump required by compatibility |
| Version declarations disagree | Set `[workspace.package] version` and the `exi-syntax` requirement in `Cargo.toml`, then run `make codegen` |
| MkDocs warning | Fix it; `make docs` treats warnings as errors |
