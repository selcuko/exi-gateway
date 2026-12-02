"""Manage untracked reference pages for the current and released documentation.

Each generator declares its owned paths in `OUTPUT_PATTERNS`. This module uses
those declarations to maintain the `.gitignore` block, write and prune generated
pages, and report generated files that are still tracked. Definitions and other
source inputs remain tracked; generated pages are rebuilt on demand.
"""

from __future__ import annotations

import argparse
import fnmatch
import importlib
import subprocess
import sys
from pathlib import Path
from types import ModuleType

SCRIPTS_DIR = Path(__file__).resolve().parent
ROOT = SCRIPTS_DIR.parent
GITIGNORE_FILE = ROOT / ".gitignore"
BEGIN_MARKER = "# BEGIN generated documentation pages — written by scripts/docs_generated_pages.py"
END_MARKER = "# END generated documentation pages"

# The generators that own untracked documentation pages. Each one exposes
# `OUTPUT_PATTERNS`; this tuple is the only registry of those generators.
GENERATOR_MODULES = ("generate_exi_docs",)

# Running `python scripts/<generator>.py` already puts this directory first on
# the path; an explicit entry keeps the import working when the module is loaded
# through any other entry point.
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))


def _generator(name: str) -> ModuleType:
    # Imported here rather than at module scope: the generators import this
    # module for `write_pages`, so a top-level import would be circular.
    return importlib.import_module(name)


def _validate(pattern: str) -> None:
    directory, separator, name = pattern.rpartition("/")
    if not separator or pattern.startswith("/") or pattern.endswith("/"):
        raise ValueError(f"generated page pattern must be a repository-relative file: {pattern!r}")
    if any(character in directory for character in "*?["):
        raise ValueError(f"generated page pattern may only glob its file name: {pattern!r}")
    if not name:
        raise ValueError(f"generated page pattern has no file name: {pattern!r}")


def matches(relative: str, pattern: str) -> bool:
    """Report whether one repository-relative path matches one output pattern.

    Globs never cross a directory boundary, which is exactly how Git reads the
    same pattern in `.gitignore`.
    """
    directory, _, name = pattern.rpartition("/")
    path_directory, _, path_name = relative.rpartition("/")
    return path_directory == directory and fnmatch.fnmatchcase(path_name, name)


def patterns() -> tuple[str, ...]:
    """Return every generated-page pattern, in generator declaration order."""
    collected: list[str] = []
    for name in GENERATOR_MODULES:
        declared = _generator(name).OUTPUT_PATTERNS
        if not declared:
            raise ValueError(f"{name} declares no OUTPUT_PATTERNS")
        for pattern in declared:
            _validate(pattern)
            if pattern in collected:
                raise ValueError(f"{name} repeats generated page pattern {pattern!r}")
            collected.append(pattern)
    return tuple(collected)


def _owned_files(owned: tuple[str, ...]) -> set[Path]:
    found: set[Path] = set()
    for pattern in owned:
        directory, _, name = pattern.rpartition("/")
        parent = ROOT / directory
        if not parent.is_dir():
            continue
        found.update(path for path in parent.glob(name) if path.is_file())
    return found


def write_pages(rendered: dict[Path, str], owned: tuple[str, ...]) -> None:
    """Write every rendered page and delete owned pages the render no longer produces.

    A generator may only write inside the patterns it declares, so the
    `.gitignore` block and the render can never disagree about one file.
    """
    for pattern in owned:
        _validate(pattern)
    for path in rendered:
        relative = path.relative_to(ROOT).as_posix()
        if not any(matches(relative, pattern) for pattern in owned):
            raise ValueError(f"{relative} is outside the declared output patterns {owned}")
    for path in sorted(_owned_files(owned) - set(rendered)):
        path.unlink()
        print(f"removed {path.relative_to(ROOT)}")
    for path, text in sorted(rendered.items()):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        print(f"wrote {path.relative_to(ROOT)}")


def _split_gitignore() -> tuple[list[str], list[str]]:
    lines = GITIGNORE_FILE.read_text(encoding="utf-8").splitlines()
    starts = [index for index, line in enumerate(lines) if line == BEGIN_MARKER]
    ends = [index for index, line in enumerate(lines) if line == END_MARKER]
    if len(starts) != 1 or len(ends) != 1 or ends[0] < starts[0]:
        raise ValueError(
            f"{GITIGNORE_FILE.name} needs exactly one managed block delimited by "
            f"{BEGIN_MARKER!r} and {END_MARKER!r}"
        )
    return lines[: starts[0] + 1], lines[ends[0] :]


def _tracked(owned: tuple[str, ...]) -> list[str]:
    completed = subprocess.run(
        ["git", "ls-files", "--", *owned],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.split()


def sync() -> int:
    head, tail = _split_gitignore()
    body = list(patterns())
    GITIGNORE_FILE.write_text("\n".join([*head, *body, *tail]) + "\n", encoding="utf-8")
    print(f"wrote {len(body)} generated page patterns into {GITIGNORE_FILE.name}")
    return 0


def check() -> int:
    failed = False
    owned = patterns()
    head, tail = _split_gitignore()
    lines = GITIGNORE_FILE.read_text(encoding="utf-8").splitlines()
    actual = lines[len(head) : len(lines) - len(tail)]
    if actual != list(owned):
        print(
            f"{GITIGNORE_FILE.name} block is stale; run `uv run --locked python scripts/docs_generated_pages.py`\n"
            f"  ignored: {actual}\n  declared: {list(owned)}",
            file=sys.stderr,
        )
        failed = True
    tracked = _tracked(owned)
    if tracked:
        print(
            "generated documentation pages must not be tracked; run "
            "`git rm --cached` for:\n  " + "\n  ".join(tracked),
            file=sys.stderr,
        )
        failed = True
    if not failed:
        print(f"{len(owned)} generated page patterns are ignored and untracked")
    return int(failed)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="fail when the .gitignore block is stale or a generated page is tracked",
    )
    parser.add_argument(
        "--list-outputs",
        action="store_true",
        help="print every declared generated page pattern",
    )
    arguments = parser.parse_args()
    if arguments.list_outputs:
        print("\n".join(patterns()))
        return 0
    return check() if arguments.check else sync()


if __name__ == "__main__":
    raise SystemExit(main())
