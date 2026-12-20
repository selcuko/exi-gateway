# Versioning and releases

EXI uses one version, `MAJOR.MINOR.PATCH`, for everything it releases: the
server binaries, the `exi-contract` and `exi-syntax` crates and the
`exi-gateway` Python package (imported as `exi`). A release moves all four
together, so a consumer pins one number. The number is useful for comparison,
but it is not the release by itself. A release is the exact Git object named by
the annotated tag `vMAJOR.MINOR.PATCH`.

This page carries tag identity and bump rules. [EXI governance](governance.md)
rules on compatibility and discovery; consumers compare the version from
`GetIdentity` locally before making domain calls.

## When to change each number

| Change | Version bump |
| --- | --- |
| Breaks wire shape, generated source, validation, canonical encoding, identity, or outcome meaning, or the Rust API of `exi-contract` or `exi-syntax` | Major |
| Adds an RPC, field, enum value, feature, or compatible semantic capability | Minor |
| Corrects docs, comments, SDK behavior, or compatibility without changing the admitted contract, or changes the server or venue adapters without changing the admitted contract | Patch |

A major is reserved for a breaking change and should be rare. Making a field
optional is compatible only when existing consumers can still read every
permitted response; allowing its absence to break an existing reader requires
a major. Message shape alone does not establish compatibility: validation and
canonical encoding are part of the promise too.

Existing field numbers, enum values and problem IDs never change meaning. A
changed meaning gets a new ID; the old ID is reserved when retired. See
[compatibility](contract/compatibility.md) for the consumer's version comparison.

Field numbers and enum values that may have been emitted, stored, or consumed
remain reserved after deletion. A tag is never moved or reused.

Live consumer version checks require a matching major and a sufficient server
minor. Build consumers for the new major before using it.

A rollout handshake never crosses a contract major: a deployment checks the
candidate's compiled contract against the predecessor and the consumer whose
streams move before creating a successor, and refuses a major change with an
explicit reason. Use an intentional restart cutover with matching consumers
for that change; keep the previous matched composition for rollback. This
prevents a failed handshake from becoming the first evidence of consumer
incompatibility. It does not make a major restart uninterrupted.

## What identifies one release

The release record ties together:

- the version and its annotated tag;
- the exact source commit;
- the Protobuf source and descriptor SHA-256 values;
- the compatibility notes and consumer action in the [changelog](changelog.md).

Runtime builds are separate from contract releases. Two binaries can implement
the same contract version while carrying different source commits or target
triples.

## Where the version is declared

`[workspace.package] version` in the root `Cargo.toml` is the only hand-edited
declaration. Every crate inherits it. The workspace's `exi-syntax` dependency
names the same version as `=MAJOR.MINOR.PATCH`, so a published `exi-contract`
depends on the `exi-syntax` of its own release; a version bump changes both
numbers in one commit, and `make contract-check` refuses them disagreeing.

`make codegen` writes `contract-version.txt` and the generated descriptor,
refreshes the committed FeedId manifest and decimal scale from Rust, and
regenerates the Python SDK from them. The SDK's `pyproject.toml` resolves its
package version from the generated `exi.contract.SDK_PACKAGE_VERSION` instead
of carrying a second literal. Run `make codegen` and `make contract-check`
after changing the version or the contract sources.

## Checks before merge

`make contract-check` runs in `make verify`, which a maintainer runs on every
pull request before it merges. It refuses:

- a declaration set that disagrees;
- generated artifacts older than the Protobuf sources;
- a changelog entry naming a compatibility baseline that no tag releases;
- a release-owned file changed under an already released version;
- a wire change Buf rejects against that released baseline.

It also compares the committed SDK inputs with the Rust exports, regenerates
the SDK twice to prove the generator deterministic, and builds the
documentation site. The first release has no earlier tag, so for it the check
verifies the declarations, the generated chain and the changelog heading only.

## Release trains

A train is one unpublished version. The first contract change merges with a
bump to the next version. While that version has no tag, further changes may
merge under the same version: each updates the generated artifacts and the
version's changelog section, and `make contract-check` accepts the change
because its refusal applies only to a release-owned change under a published
tag. A version bump before publication supersedes the open version; the
skipped number is never tagged.

## Publishing a release

A maintainer publishes a release by dispatching the **release** workflow on
`main` with the workspace version. `dry_run` checks and builds without tagging
or publishing. The workflow runs the steps below as jobs, one release at a
time, and stops for approval in the GitHub `release` environment before it
publishes. `bash scripts/release.sh check` validates the same inputs as the tag
step without writing a tag.

Registry credentials come from trusted publishing: the publish job exchanges
its GitHub OIDC identity for short-lived crates.io and PyPI tokens, so no
long-lived registry token is stored. The one-time setup is a GitHub `release`
environment restricted to `main` with required reviewers, a crates.io trusted
publisher for `exi-syntax` and `exi-contract`, and a PyPI trusted publisher for
`exi-gateway`, each naming this repository, the workflow `release.yml` and the
`release` environment.

The same steps run by hand from a checkout of `main`:

1. `make release-tag` checks that the `exi-syntax` requirement and the SDK's
   generated version equal the workspace version, runs `make contract-check`,
   and creates and pushes the annotated tag `v<version>` on `main`'s head, with
   the changelog section as its message.
2. `make release-archive`, on an Apple silicon Mac, builds `exi` and
   `exi-healthcheck` with the release profile from a fresh clone of the tag,
   packs the archive with both licenses, the README and the third-party license
   notices, and copies it into `dist/`. It refuses a build identity that does
   not state the version, the tag's commit and the host's target triple.
   `make release-archive-linux`, on a Linux x86-64 host with Docker, runs the
   same step in one throwaway `ubuntu:22.04` container, so the archive runs on
   glibc 2.35 or later with OpenSSL 3. There it also refuses binaries that need
   a `GLIBC_` symbol above 2.35, an OpenSSL symbol above `OPENSSL_3.0.0`, a
   library other than glibc's, `libgcc_s`, `libssl` and `libcrypto`, or a
   library `ldd` cannot resolve. The archive is copied into the publishing
   Mac's `dist/`.
3. `make release-sdk` builds the SDK's wheel and source distribution from a
   fresh clone of the tag into `dist/`.
4. `make release-publish`, from a clean checkout of the pushed tag, writes
   `SHA256SUMS` and creates the GitHub release with the changelog section as
   its notes, attaching both archives, `SHA256SUMS`, the wheel, the source
   distribution and the descriptor. It then publishes `exi-syntax`, then
   `exi-contract`, to crates.io and `exi-gateway` to PyPI, every release, so
   the four packages always share the number. It reads a registry token from
   `CARGO_REGISTRY_TOKEN` or `UV_PUBLISH_TOKEN` when one is set, else from the
   maintainer's keychain; with no PyPI token, `uv publish` uses trusted
   publishing.

Each step can run again after a failure: `make release-tag` reuses a tag that
already names `main`'s head, and `make release-publish` uploads only the assets
the release lacks, refuses an asset whose bytes differ, and skips a package the
registry already has at that version. A published release that is wrong is
yanked from crates.io and PyPI and followed by the next patch release; its tag
is never moved.
