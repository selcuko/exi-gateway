# EMP-0122: Verify changes through the shared compile cache

- **Status:** Accepted and landed
- **Issue:** #113
- **Implementation:** PR #122 (`db380e6`, `906a252`, `390c261`, `033dfbc`,
  `9495c96`, merged at `5ab5eb7`),
  [development](../docs/operations/development.md)

## Problem and evidence

The Verify workflow rebuilt the whole Rust workspace from scratch on every
run: each job started with an empty registry and an empty target, compiled
about four hundred crates, and discarded the result. The audit in #113
measured the workflow's first hours: 18 job-minutes per run on average, a
39-minute macOS run under contention, and a proposal that changed only
documentation costing 48.6 job-minutes, while the compile store the runner
hosts already serve never received a request from these jobs.

## Decision

Every job that compiles runs inside the shared compile cache through
`scripts/exi_cache.py`: it takes a numbered compile slot under the host's
build root, links the checkout at the slot's stable workspace path so a
crate's compiled path is the same in every job, compiles through the pinned
compile server backed by the store, and reports its hits and misses beside
the tier lines. A host without the build root, the server or the store
compiles without the cache instead of failing the gates. The host-coupled
values reach the workflow through repository variables, and a pull request
from another repository runs the same gates without the cache.

The workflow verifies the gates each change's inputs select: the Rust gates
run on both platforms, the contract, documentation, license and packaging
gates run on Linux, and one required job aggregates the gates with the
sign-off check, so a change that touches no gate's inputs reports that gate
skipped. Superseded main runs finish instead of being cancelled, the
Postgres gates prove the server starts before they compile and print the
server log when it does not, and the pinned Buf and cargo-deny archives live
in a directory the host's jobs share.

## Coverage, cost, and alternatives

- **Venue coverage:** None; no venue cell, contract or wire change.
- **Contract and version effect:** None on the wire contract or the
  version.
- **Cost:** No new dependency or service; the runner hosts keep the build
  root, slots and store they already serve. Measured on the landing change's
  own verification: the Rust gates' hit rate settled at 91.9 percent
  (Linux) and 87.0 percent (macOS), the Linux gate completes in about four
  minutes and the macOS gate in about four and a half, and a second run of
  the same change spends a fraction of the first's compile work; what
  remains is test execution.
- **Alternatives rejected:** Restoring the target directory through the
  hoster's cache keys a target by commit, misses on most source changes and
  cannot cross hosts; hoster-hosted runners rebuild cold every time and
  would isolate nothing a job cannot already read; a merge queue would have
  removed the duplicated post-merge verification but is not available for
  this account, so superseded main runs are kept instead of cancelled.
