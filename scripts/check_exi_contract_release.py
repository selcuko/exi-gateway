"""Check EXI release identity, SemVer discipline, and compatibility."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import io
import re
import subprocess
import tarfile
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path

from google.protobuf.descriptor_pb2 import FileDescriptorSet

ROOT = Path(
    os.environ.get("EXI_RELEASE_SOURCE_ROOT", Path(__file__).resolve().parents[1])
).resolve()
CONTRACT_ROOT = ROOT / "crates" / "exi-contract"
CONTRACT_VERSION_FILE = CONTRACT_ROOT / "contract-version.txt"
WORKSPACE_CARGO_FILE = ROOT / "Cargo.toml"
CONTRACT_LOCK_FILE = ROOT / "Cargo.lock"
PROTO_ROOT = CONTRACT_ROOT / "proto"
GENERATED_ROOT = CONTRACT_ROOT / "generated"
DESCRIPTOR_FILE = GENERATED_ROOT / "exi_v1_descriptor.bin"
PROTO_SOURCE_HASH_FILE = GENERATED_ROOT / "proto-source.sha256"
DESCRIPTOR_HASH_FILE = GENERATED_ROOT / "descriptor.sha256"
FEED_IDENTITY_FILE = GENERATED_ROOT / "feed-identity-contract-v1.json"
CHANGELOG_FILE = ROOT / "docs" / "changelog.md"
DESCRIPTOR_RELATIVE = Path("crates/exi-contract/generated/exi_v1_descriptor.bin")
TAG_PREFIX = "v"
VERSION_PATTERN = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
BASELINE_PATTERN = re.compile(r"^Compatibility:.*?from `([0-9]+\.[0-9]+\.[0-9]+)`")
# What a consumer of the contract receives: the Protobuf definitions, the
# generated descriptor and its hashes, the crate's API, the declared version and
# the Python SDK. A change to any of them under an existing version fails the
# release checks. The generator is not owned: it is the program that produces
# the descriptor, and it is visible only through its output, which is. A rustfmt
# pass over `crates/exi-contract/build.rs` therefore no longer demands a
# release, while generator drift still fails through the `--check` modes and
# through the generated files themselves.
RELEASE_OWNED_PATHS = (
    "crates/exi-contract/proto",
    "crates/exi-contract/generated",
    "crates/exi-contract/src",
    "crates/exi-contract/contract-version.txt",
    "crates/exi-contract/optional-oneofs.json",
    "python",
    "scripts/generate_exi_python.py",
)


@dataclass(frozen=True, order=True)
class Version:
    major: int
    minor: int
    patch: int

    @classmethod
    def parse(cls, value: str) -> Version:
        match = VERSION_PATTERN.fullmatch(value)
        if match is None:
            raise ValueError(f"EXI version is not canonical MAJOR.MINOR.PATCH: {value!r}")
        return cls(*(int(part) for part in match.groups()))

    def __str__(self) -> str:
        return f"{self.major}.{self.minor}.{self.patch}"


def _git_text(*arguments: str) -> str:
    completed = subprocess.run(
        ["git", *arguments],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def _git_bytes(*arguments: str) -> bytes:
    completed = subprocess.run(
        ["git", *arguments],
        cwd=ROOT,
        check=True,
        capture_output=True,
    )
    return completed.stdout


def _git_succeeds(*arguments: str) -> bool:
    return (
        subprocess.run(
            ["git", *arguments],
            cwd=ROOT,
            check=False,
            capture_output=True,
        ).returncode
        == 0
    )


def _read_version() -> Version:
    """The generated version file, which `make codegen` writes from the manifest."""
    return Version.parse(CONTRACT_VERSION_FILE.read_text(encoding="utf-8").strip())


def _cargo_version() -> Version:
    """The one hand-edited version declaration, shared by every package.

    The workspace's `exi-syntax` requirement must name the same version, so
    the published `exi-contract` depends on the `exi-syntax` of its release.
    """
    workspace = tomllib.loads(WORKSPACE_CARGO_FILE.read_text(encoding="utf-8")).get("workspace")
    if not isinstance(workspace, dict):
        raise ValueError(f"{WORKSPACE_CARGO_FILE} has no [workspace]")
    package = workspace.get("package")
    if not isinstance(package, dict) or not isinstance(package.get("version"), str):
        raise ValueError(f"{WORKSPACE_CARGO_FILE} has no literal workspace.package.version")
    declared = Version.parse(package["version"])
    dependencies = workspace.get("dependencies")
    syntax = dependencies.get("exi-syntax") if isinstance(dependencies, dict) else None
    requirement = syntax.get("version") if isinstance(syntax, dict) else None
    if requirement != f"={declared}":
        raise ValueError(
            f"{WORKSPACE_CARGO_FILE} requires exi-syntax {requirement!r}; "
            f"the workspace version {declared} needs '={declared}'"
        )
    return declared


def _lock_version() -> Version:
    packages = tomllib.loads(CONTRACT_LOCK_FILE.read_text(encoding="utf-8")).get("package")
    if not isinstance(packages, list):
        raise ValueError(f"{CONTRACT_LOCK_FILE} holds no package entries")
    matching = [
        entry
        for entry in packages
        if isinstance(entry, dict) and entry.get("name") == "exi-contract"
    ]
    if len(matching) != 1:
        raise ValueError(f"{CONTRACT_LOCK_FILE} does not lock exactly one exi-contract")
    version = matching[0].get("version")
    if not isinstance(version, str):
        raise ValueError(f"{CONTRACT_LOCK_FILE} locks exi-contract without a version")
    return Version.parse(version)


def _proto_source_sha256() -> str:
    """The digest the generator records for the Protobuf sources.

    This mirrors `_proto_source_sha256` in `scripts/generate_exi_python.py`. The
    two live in different process entry points, and a divergence fails loudly
    here rather than passing quietly.
    """
    digest = hashlib.sha256()
    for proto_file in sorted(PROTO_ROOT.rglob("*.proto")):
        relative = proto_file.relative_to(PROTO_ROOT).as_posix()
        digest.update(relative.encode())
        digest.update(b"\x00")
        digest.update(proto_file.read_bytes())
        digest.update(b"\x00")
    return digest.hexdigest()


def _verify_generated_chain(declared: Version) -> None:
    """Prove the tracked generated artifacts came from this proto and version.

    Every release failure that reached master had a stale or disagreeing
    generated artifact behind it: a declaration in two states, or a descriptor
    that no longer matched its proto. This walks the chain from the proto files
    to the tracked descriptor and manifest without regenerating anything, so it
    costs no toolchain and can run on every pull request.

    The Python SDK tree is generated output that Git does not track, so it is
    absent from a plain checkout and this check never reads it. The generator's
    own `--check` mode is what proves the SDK is a faithful rendering of these
    tracked artifacts.
    """
    descriptor = DESCRIPTOR_FILE.read_bytes()
    recorded_proto = PROTO_SOURCE_HASH_FILE.read_text(encoding="utf-8").split()[0]
    computed_proto = _proto_source_sha256()
    if recorded_proto != computed_proto:
        raise ValueError(
            "the generated artifacts predate the Protobuf sources: "
            f"{PROTO_SOURCE_HASH_FILE} records {recorded_proto}, the sources hash to "
            f"{computed_proto}; run make codegen"
        )
    recorded_descriptor = DESCRIPTOR_HASH_FILE.read_text(encoding="utf-8").split()[0]
    computed_descriptor = hashlib.sha256(descriptor).hexdigest()
    if recorded_descriptor != computed_descriptor:
        raise ValueError(
            f"{DESCRIPTOR_HASH_FILE} records {recorded_descriptor} while "
            f"{DESCRIPTOR_FILE.name} hashes to {computed_descriptor}"
        )
    feed_identity = FEED_IDENTITY_FILE.read_bytes()
    manifest: object = json.loads(feed_identity)
    if not isinstance(manifest, dict):
        raise ValueError(f"{FEED_IDENTITY_FILE} is not a JSON object")
    generated_version = manifest.get("contract_version")
    if generated_version != str(declared):
        raise ValueError(
            f"{FEED_IDENTITY_FILE} declares {generated_version!r} while the contract "
            f"declares {declared}; run make codegen"
        )


def _require_changelog_baseline(version: Version, releases: dict[Version, str]) -> None:
    """Require a pending release to name a baseline a consumer can obtain.

    Release 15.0.0 was published naming `14.1.0`, a version that was never
    tagged and never can be. The compatibility line is prose, but the version it
    names is a fact this check can hold to the released tags.
    """
    changelog = CHANGELOG_FILE.read_text(encoding="utf-8")
    match = re.search(
        rf"^## {re.escape(str(version))}(?:\s|$)(.*?)(?=^## |\Z)",
        changelog,
        re.MULTILINE | re.DOTALL,
    )
    if match is None:
        raise ValueError(f"{CHANGELOG_FILE} has no release heading for {version}")
    named = set()
    for line in match.group(1).splitlines():
        found = BASELINE_PATTERN.match(line)
        if found:
            named.add(Version.parse(found.group(1)))
    if not named:
        raise ValueError(
            f"the {version} changelog entry names no compatibility baseline; "
            "state it as `Compatibility: … release from `MAJOR.MINOR.PATCH``"
        )
    unreleased = sorted(named - set(releases))
    if unreleased:
        raise ValueError(
            "the compatibility baseline is not a released tag: "
            + ", ".join(str(item) for item in unreleased)
            + f"; released baselines are {', '.join(str(item) for item in sorted(releases))}"
        )


def _released_tags() -> dict[Version, str]:
    tags = _git_text("tag", "--merged", "HEAD", "--list", f"{TAG_PREFIX}*").splitlines()
    released: dict[Version, str] = {}
    for tag in tags:
        version = Version.parse(tag.removeprefix(TAG_PREFIX))
        if version in released:
            raise ValueError(f"duplicate EXI release tags for {version}")
        released[version] = tag
    return released


def _normalized_descriptor(payload: bytes) -> bytes:
    descriptor = FileDescriptorSet.FromString(payload)
    for file in descriptor.file:
        file.ClearField("source_code_info")
    return descriptor.SerializeToString(deterministic=True)


def _tagged_descriptor(tag: str) -> bytes:
    path = f"{tag}:{DESCRIPTOR_RELATIVE.as_posix()}"
    if not _git_succeeds("cat-file", "-e", path):
        raise ValueError(f"{tag} holds no EXI descriptor")
    return _git_bytes("show", path)


def _contract_shape_changed(baseline_tag: str) -> bool:
    baseline = _tagged_descriptor(baseline_tag)
    current = (ROOT / DESCRIPTOR_RELATIVE).read_bytes()
    return _normalized_descriptor(baseline) != _normalized_descriptor(current)


def _changed_release_paths(baseline_tag: str) -> list[str]:
    output = _git_text(
        "diff",
        "--name-only",
        baseline_tag,
        "--",
        *RELEASE_OWNED_PATHS,
    )
    return output.splitlines() if output else []


def _require_changelog(version: Version, *, dated: bool = False) -> None:
    changelog = CHANGELOG_FILE.read_text(encoding="utf-8")
    suffix = r" — [0-9]{4}-[0-9]{2}-[0-9]{2}$" if dated else r"(?:\s|$)"
    heading = re.compile(rf"^## {re.escape(str(version))}{suffix}", re.MULTILINE)
    if heading.search(changelog) is None:
        requirement = "dated release heading" if dated else "release heading"
        raise ValueError(f"{CHANGELOG_FILE} has no {requirement} for {version}")


def _tag_target(tag: str) -> str | None:
    if not _git_succeeds("rev-parse", "--verify", f"refs/tags/{tag}"):
        return None
    return _git_text("rev-list", "-n", "1", tag)


def _verify_annotated_tag(tag: str, expected_target: str) -> None:
    if _git_text("cat-file", "-t", f"refs/tags/{tag}") != "tag":
        raise ValueError(f"release tag {tag} is not annotated")
    local_tag_object = _git_text("rev-parse", f"refs/tags/{tag}")
    remote_lines = _git_text(
        "ls-remote",
        "--tags",
        "origin",
        f"refs/tags/{tag}",
        f"refs/tags/{tag}^{{}}",
    ).splitlines()
    remote = {
        reference: sha for line in remote_lines for sha, reference in [line.split(maxsplit=1)]
    }
    if remote.get(f"refs/tags/{tag}") != local_tag_object:
        raise ValueError(f"local and origin annotated tag objects differ for {tag}")
    if remote.get(f"refs/tags/{tag}^{{}}") != expected_target:
        raise ValueError(f"origin annotated tag {tag} does not peel to source {expected_target}")


def _verify_exact_release_tag(tag: str, source_sha: str, version: Version) -> None:
    _verify_annotated_tag(tag, source_sha)

    main_lines = _git_text("ls-remote", "--heads", "origin", "main").splitlines()
    if len(main_lines) != 1:
        raise ValueError("origin has no unique main head")
    main_sha = main_lines[0].split(maxsplit=1)[0]
    if not _git_succeeds("cat-file", "-e", f"{main_sha}^{{commit}}"):
        raise ValueError("origin/main commit is not present locally; fetch origin main")
    if not _git_succeeds("merge-base", "--is-ancestor", source_sha, main_sha):
        raise ValueError(f"release source {source_sha} is not reachable from origin main")
    # The publication date is recorded on the GitHub release.
    _require_changelog(version)


def _run_buf(buf: Path, baseline_tag: str) -> None:
    if not buf.is_file():
        raise ValueError(f"Buf executable is missing at {buf}; run make contract-check")
    # Buf would clone this repository to read the tag, which a blob-filtered CI
    # checkout cannot serve; git itself fetches the blobs the archive needs.
    archive = _git_bytes("archive", baseline_tag, "crates/exi-contract/proto")
    with tempfile.TemporaryDirectory() as baseline:
        with tarfile.open(fileobj=io.BytesIO(archive)) as members:
            members.extractall(baseline, filter="data")
        subprocess.run(
            [
                str(buf),
                "breaking",
                "proto",
                "--against",
                str(Path(baseline) / "crates" / "exi-contract" / "proto"),
                "--config",
                "buf.yaml",
            ],
            cwd=CONTRACT_ROOT,
            check=True,
        )


def check(buf: Path) -> None:
    declared = _cargo_version()
    written = _read_version()
    locked = _lock_version()
    if written != declared or locked != declared:
        raise ValueError(
            "EXI contract version declarations disagree: "
            f"{WORKSPACE_CARGO_FILE.name}={declared} is the authority, "
            f"contract-version.txt={written}, Cargo.lock={locked}"
        )
    _verify_generated_chain(declared)

    releases = _released_tags()
    if releases and declared < max(releases):
        raise ValueError(f"EXI contract {declared} is older than released {max(releases)}")

    candidate_tag = f"{TAG_PREFIX}{declared}"
    candidate_target = _tag_target(candidate_tag)
    source_sha = _git_text("rev-parse", "HEAD")
    if candidate_target is not None and candidate_target != source_sha:
        if not _git_succeeds("merge-base", "--is-ancestor", candidate_target, source_sha):
            raise ValueError(f"released tag {candidate_tag} is not an ancestor of HEAD")
        changed_paths = _changed_release_paths(candidate_tag)
        if changed_paths:
            rendered = "\n  ".join(changed_paths)
            raise ValueError(
                f"release-owned EXI files changed without a version bump from {declared}:\n  "
                f"{rendered}"
            )
        print(f"EXI contract {declared} matches released baseline {candidate_tag}")
        return

    lower_releases = {version: tag for version, tag in releases.items() if version < declared}
    if not lower_releases:
        # The first release has no baseline to compare with: the declarations and
        # the generated chain checked above are its whole check.
        _require_changelog(declared)
        if candidate_target == source_sha:
            _verify_exact_release_tag(candidate_tag, source_sha, declared)
        print(f"EXI release check passed: first release {declared}, no baseline to compare")
        return
    baseline_version = max(lower_releases)
    baseline_tag = lower_releases[baseline_version]

    _require_changelog(declared)
    _require_changelog_baseline(declared, releases)
    shape_changed = _contract_shape_changed(baseline_tag)
    if declared.major == baseline_version.major:
        _run_buf(buf, baseline_tag)
        if shape_changed and declared.minor <= baseline_version.minor:
            raise ValueError(
                "the Protobuf descriptor shape changed without a minor or major version bump: "
                f"baseline={baseline_version}, declared={declared}"
            )

    if candidate_target == source_sha:
        baseline_target = _tag_target(baseline_tag)
        if baseline_target is None:
            raise ValueError(f"compatibility baseline tag disappeared: {baseline_tag}")
        _verify_annotated_tag(baseline_tag, baseline_target)
        _verify_exact_release_tag(candidate_tag, source_sha, declared)

    print(
        "EXI release check passed: "
        f"baseline={baseline_tag}, declared={declared}, descriptor_shape_changed={shape_changed}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--buf", type=Path, required=True)
    arguments = parser.parse_args()
    check(arguments.buf.resolve())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
