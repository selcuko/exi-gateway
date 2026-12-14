# Contributing

Thank you for helping. This page says how a change gets into EXI.

## Start with an issue when the change is large

A change to the contract, to behavior across venues, to a capability, to EXI's
compile or runtime cost, or to the change process itself starts as an EMP: an
issue labelled `emp` that states the problem, its evidence and the proposed
change. [Governance](docs/governance.md#emps-and-the-freeze) says what an EMP
contains and how it is judged. A defect fix whose expected behavior the
venue's documentation or the governance page already states needs no EMP.

## Sign off your commits

EXI uses the [Developer Certificate of Origin 1.1](https://developercertificate.org/).
By adding a `Signed-off-by` line to a commit, you certify what it says: that
you wrote the change or otherwise have the right to submit it under the
project's licenses. Sign off with:

```bash
git commit -s
```

The line must name the commit's author. `make dco BASE=origin/main` checks every
commit of your branch.

## Open a pull request

Open pull requests against `main`. Before you do, run:

```bash
make lint test
```

GitHub Actions verifies pull requests and pushes to `main` with the gates
each change's inputs select, and one `Required` job aggregates them with the
sign-off check, so a documentation-only change skips the Rust build. A
compiling job runs under the runner host's shared compile cache; a pull request
from another repository runs the same gates without it. Maintainers still run
the capture tiers when a change needs real-capture
evidence and comment the result on the pull request.
[Development](docs/operations/development.md) lists the prerequisites and every
target.

A behavior change updates the documentation page that describes it in the same
pull request.

## Generated files

Files under `crates/exi-contract/generated/`, `contract-version.txt` and the
SDK under `python/src/` are generated. Change them only through `make codegen`,
after changing their sources: the Protobuf files, the version in `Cargo.toml`,
or the Rust code the SDK inputs are exported from.

## Test inputs

Never commit a real venue capture, and never commit anything taken from a
venue account. A test that needs venue input uses a synthetic fixture under
`corpora/`, written from the venue's public documentation; see
[corpora/README.md](corpora/README.md). A change that needs evidence from real
captures is judged by the maintainer, who runs the capture tiers and links the
result in the pull request.

## License

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this work by you, as defined in the Apache-2.0 license, shall
be dual licensed under the Apache License, Version 2.0 and the MIT license,
without any additional terms or conditions.
