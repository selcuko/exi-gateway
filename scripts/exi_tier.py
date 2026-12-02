"""Run one EXI test tier and report its measured cost."""

from __future__ import annotations

import argparse
import subprocess
import time
from collections.abc import Sequence


def run(name: str, command: Sequence[str]) -> int:
    started = time.monotonic()
    # Bash measures the child and every descendant it waits for. RUSAGE_CHILDREN
    # in this process would see only the immediate child, not make's cargo
    # grandchildren.
    timed = ["/bin/bash", "-c", 'time -p "$@"', "bash", *command]
    completed = subprocess.run(timed, check=False)
    exit_code = completed.returncode
    status = "passed" if exit_code == 0 else "failed"
    wall = time.monotonic() - started
    print(
        f"exi-tier name={name} status={status} exit={exit_code} wall_seconds={wall:.1f}",
        flush=True,
    )
    return exit_code


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", required=True, help="the tier name printed in the summary")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="the command after --")
    arguments = parser.parse_args()
    command = list(arguments.command)
    if command[:1] == ["--"]:
        command = command[1:]
    if not command:
        parser.error("a command is required after --")
    raise SystemExit(run(arguments.name, command))


if __name__ == "__main__":
    main()
