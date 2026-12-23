"""Run one command inside the shared native compile cache.

The cache serves every job that compiles Rust on a runner host. A job
acquires a numbered compile slot under the build root, links its checkout at
the slot's stable workspace path, and compiles from there with the compile
server, which keeps compiled crates in the store. The slot target and the
shared Cargo home survive the job, so a later job reuses what this one built.
The compile server belongs to the job: its socket, locks and temporary files
live in the job's temporary directory, so a runner cleanup that kills the
server one job started cannot stop another job's compilation.

Every host-coupled value arrives through the environment and the command
runs unchanged when any of them is absent: a host without the build root, a
missing compile server, or a store that does not answer compiles without the
cache instead of failing. The gates a change must pass stay the gates.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import fcntl
import json
import os
import shlex
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.error
import urllib.request
import uuid
from collections.abc import Iterator, Mapping
from pathlib import Path

# The shared build root. It holds the Cargo home every job compiles from, the
# store credential, and one numbered directory per compile slot.
ROOT_ENV = "EXI_COMPILE_CACHE_ROOT"
# The store's WebDAV endpoint, with the space this repository compiles into.
STORE_ENV = "EXI_COMPILE_CACHE_STORE"
# The user the store's space asks for.
USER_ENV = "EXI_COMPILE_CACHE_USER"
# The name of the credential file under the build root.
CREDENTIAL_NAME = "credential"
# Set on every command that already holds a compile slot, so a nested call
# runs its command inside the slot it already has instead of taking another.
SLOT_ENV = "EXI_COMPILE_CACHE_SLOT"

# The compile server is asked with this bound on each request: the server's
# start makes three requests to the store within the ten seconds it allows
# itself, so a store that answers more slowly could not start it at all.
STORE_ANSWER_S = 3.0
# A store that gave no answer is asked again after each of these pauses, so a
# brief outage does not turn a build into one without the store.
STORE_RETRY_PAUSES_S = (1.0, 2.0, 4.0)

# A compile slot's target grows to tens of gigabytes. The volume keeps this
# much free for everything else on it, or a quarter of itself where that is
# less.
SLOT_HEADROOM_BYTES = 100_000_000_000
# A target keeps every version of every crate it ever built, so a slot gives
# its target up when it passes this size or when no build used it for two
# days. The whole build root keeps at most this much: over the limit the least
# recently built slot targets are given up first.
SLOT_LIMIT_BYTES = 15 * 1024**3
SLOT_IDLE_S = 2 * 86_400
SPACE_LIMIT_BYTES = 30 * 1024**3

# The record of corpora identities and stamped times.
CORPORA_RECORD = "corpora.json"

# Directories under crates/ whose contents no compiler or build script in
# this workspace reads.
UNRECORDED_CRATE_DIRECTORIES = {"target", "__pycache__", ".git"}


def source_paths(root: Path) -> Iterator[tuple[Path, list[str] | None]]:
    """Rust inputs, each directory with its entries and each file with None.

    The Rust workspace reads the root-level manifest, lock and toolchain
    files and everything under crates/. A file outside this surface and
    outside corpora/ is read by no compiler, so it stays outside the record
    and keeps the time the checkout gave it.
    """
    for directory, directories, files in os.walk(root / "crates"):
        directories[:] = [name for name in directories if name not in UNRECORDED_CRATE_DIRECTORIES]
        yield Path(directory), sorted(directories + files)
        for name in files:
            yield Path(directory) / name, None
    for name in sorted(entry.name for entry in root.iterdir() if entry.is_file()):
        yield root / name, None


def remove(path: Path) -> None:
    """Remove a recorded file or directory, if present."""
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


def record_source_times(
    root: Path, record: Path, *, recorded: bool, restore: bool
) -> tuple[int, int]:
    """Keep each recorded time newer than any unit that could hold other bytes.

    Cargo compares a unit's inputs with the unit's start time. At command
    exit, record rewritten inputs at the current time, including a write
    followed by a reversion: matching final bytes alone cannot describe
    intermediate builds.
    """
    now_ns = time.time_ns()
    times = []
    for path, entries in source_paths(root):
        previous = record / path.relative_to(root)
        rewritten = not restore and (
            not previous.exists() or path.stat().st_mtime_ns > previous.stat().st_mtime_ns
        )
        if entries is None:
            unchanged = previous.is_file() and previous.read_bytes() == path.read_bytes()
            if not unchanged:
                remove(previous)
                previous.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, previous)
        else:
            unchanged = previous.is_dir() and sorted(os.listdir(previous)) == entries
            if not unchanged:
                if not previous.is_dir():
                    remove(previous)
                    previous.mkdir(parents=True)
                for name in set(os.listdir(previous)).difference(entries):
                    remove(previous / name)
        times.append(
            (
                path,
                previous,
                previous.stat().st_mtime_ns if recorded and unchanged and not rewritten else now_ns,
            )
        )
    # Filling the record changes its directories' times, so they are set last.
    for path, previous, modified_ns in times:
        if restore:
            os.utime(path, ns=(path.stat().st_atime_ns, modified_ns))
        os.utime(previous, ns=(modified_ns, modified_ns))
    return sum(modified_ns != now_ns for _, _, modified_ns in times), len(times)


def corpora_identity(root: Path) -> tuple[str, bool] | None:
    """The Git tree of corpora and whether the checkout holds other bytes.

    The tree names the bytes every checkout of the commit has. A file under
    corpora/ that Git reports as changed, untracked or ignored means the
    checkout no longer matches that tree.
    """
    environment = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
    try:
        tree = subprocess.run(
            ("git", "rev-parse", "HEAD:corpora"),
            cwd=root,
            env=environment,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        status = subprocess.run(
            (
                "git",
                "status",
                "--porcelain",
                "--untracked-files=normal",
                "--ignored=matching",
                "--",
                "corpora",
            ),
            cwd=root,
            env=environment,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    return (tree, bool(status.strip())) if tree else None


def recorded_corpora(path: Path) -> dict[str, object] | None:
    """The recorded corpus identity and times, or None when it is unreadable."""
    try:
        value = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def keep_corpus_times(root: Path, record: Path, built: Path) -> dict[str, object] | None:
    """Give corpora the time of the last command that saw the same Git identity.

    Tests embed corpus bytes, so Cargo must rebuild them when the bytes
    change. A command records the tree and the times it stamps before it
    compiles, and writes the record again when it ends. A command killed
    after the first write leaves the identity it was building, so a later
    job at another tree cannot restore the previous command's times; a kill
    before that write has compiled nothing. A clean checkout whose corpora
    tree matches that record restores its times, but only while the record
    is at least as new as the slot's completion stamp: a build that did not
    write the record may have compiled units from another tree. A different
    tree, a dirty tree or a checkout Git cannot identify gets the current
    time. A dirty tree is stamped every build because the record names the
    committed tree's bytes, not the working tree's. A recorded time later
    than now is clamped to now, so a clock step or a corrupted record does
    not make every job rebuild. When Git has no identity, the record is
    removed: no later command may restore times this one could not name.

    Returns the record for the command to write at its start and end, or
    None when Git has no identity.
    """
    corpora = root / "corpora"
    identity = corpora_identity(root)
    now_ns = time.time_ns()
    path = record / CORPORA_RECORD
    recorded = recorded_corpora(path)
    recorded_times: dict[str, object] = {}
    if (
        identity is not None
        and not identity[1]
        and recorded is not None
        and recorded.get("tree") == identity[0]
        and recorded.get("dirty") is False
        and path.is_file()
        and (not built.is_file() or path.stat().st_mtime_ns >= built.stat().st_mtime_ns)
    ):
        times = recorded.get("times")
        if isinstance(times, dict):
            recorded_times = {str(name): value for name, value in times.items()}
    times_record: dict[str, int] = {}
    for file in corpora.rglob("*"):
        if file.is_file():
            relative = file.relative_to(corpora).as_posix()
            modified_ns = recorded_times.get(relative)
            if not isinstance(modified_ns, int) or modified_ns > now_ns:
                modified_ns = now_ns
            os.utime(file, ns=(file.stat().st_atime_ns, modified_ns))
            times_record[relative] = modified_ns
    if identity is None:
        path.unlink(missing_ok=True)
        return None
    return {"tree": identity[0], "dirty": identity[1], "times": times_record}


def write_corpus_record(record: Path, value: Mapping[str, object] | None) -> None:
    """Write the corpus record of the identity and times this command stamps.

    The start write leaves the identity a command killed before its exit was
    building. The exit write follows the completion stamp, so the next job
    sees a record at least as new as that stamp.
    """
    if value is None:
        return
    path = record / CORPORA_RECORD
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


def keep_source_times(
    root: Path, target: Path, record: Path, built: Path
) -> dict[str, object] | None:
    """Give each Rust input the time this target first saw its present state.

    Cargo judges a unit fresh by comparing source times with that unit's last
    build, and a checkout stamps each file with the time it was written. The
    record holds the inputs of the target's last command. An input equal to
    its record keeps the record's time, so Cargo reuses every unit built from
    it since. A changed input gets the current time, which is later than
    every artifact in the target, so a unit that no intervening command
    compiled is rebuilt too. A build that kept no record leaves a compiled
    unit newer than the last recorded command, so every input then counts as
    changed.
    """
    recorded = built.is_file() and all(
        outputs.stat().st_mtime_ns <= built.stat().st_mtime_ns
        for pattern in ("*/deps", "*/*/deps")
        for outputs in target.glob(pattern)
    )
    kept, total = record_source_times(root, record, recorded=recorded, restore=True)
    record_entry = keep_corpus_times(root, record, built)
    print(
        f"{kept} of {total} Rust inputs keep their recorded times.",
        file=sys.stderr,
        flush=True,
    )
    return record_entry


def link_workspace(root: Path, workspace: Path) -> None:
    """Link the checkout's entries at the path Cargo builds this target from.

    Cargo and rustc then see the same workspace and crate paths in every job,
    so a path a unit embeds, such as CARGO_MANIFEST_DIR, stays true when a
    later job reuses the unit: it resolves into the checkout of the job that
    holds the target. Every file stays in the checkout, so generated output
    lands there. The workspace manifest and lock are the exception: Cargo
    loads them before it compiles, and the copy keeps the checkout's own.
    """
    if workspace.exists():
        shutil.rmtree(workspace)
    workspace.mkdir(parents=True)
    for entry in root.iterdir():
        (workspace / entry.name).symlink_to(entry)
    for name in ("Cargo.toml", "Cargo.lock"):
        linked = workspace / name
        if linked.is_symlink() or linked.is_file():
            linked.unlink()
        source = root / name
        if source.is_file():
            linked.write_bytes(source.read_bytes())


def cargo_launcher(root: Path, workspace: Path, launcher: Path, cargo: Path, target: Path) -> None:
    """Write the `cargo` that runs a command for the checkout from the workspace.

    It names the slot's target on cargo's command line, not in the
    environment: the compile cache keys a crate on every CARGO_* variable
    rustc sees, so CARGO_TARGET_DIR would put the slot's path into every
    crate's key and a crate compiled in one slot would never be a hit in
    another. Recipes keep reading CARGO_TARGET_DIR.
    """
    launcher.parent.mkdir(exist_ok=True)
    target_dir = f"build.target-dir={json.dumps(str(target))}"
    launcher.write_text(
        f"""#!/bin/sh
checkout={shlex.quote(str(root))}
workspace={shlex.quote(str(workspace))}
if [ "$(pwd -P)" = "$checkout" ]; then cd "$workspace"; fi
for argument do
    shift
    case $argument in
        "$checkout"/*) argument=$workspace${{argument#"$checkout"}} ;;
    esac
    set -- "$@" "$argument"
done
unset CARGO_TARGET_DIR
exec {shlex.quote(str(cargo))} --config {shlex.quote(target_dir)} "$@"
"""
    )
    launcher.chmod(0o755)


@contextlib.contextmanager
def stable_workspace(
    checkout: Path, target: Path, cargo: Path, environment: Mapping[str, str]
) -> Iterator[Path]:
    """Build this checkout from the target's own workspace path.

    Yields the directory whose `cargo` every command must find first.
    """
    target.mkdir(parents=True, exist_ok=True)
    with (target / ".exi-sources.lock").open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        checkout = checkout.resolve()
        slot = target.parent.resolve()
        record = slot / "sources"
        built = record / "built"
        workspace = slot / "workspace"
        launcher = slot / "bin/cargo"
        record_entry = keep_source_times(checkout, target, record, built)
        # A command killed before its exit must leave the identity it
        # stamped, so a later job at another tree cannot restore the previous
        # record's times.
        write_corpus_record(record, record_entry)
        link_workspace(checkout, workspace)
        cargo_launcher(checkout, workspace, launcher, cargo, target)
        try:
            yield launcher.parent
        finally:
            shutil.rmtree(workspace)
            record_source_times(checkout, record, recorded=True, restore=False)
            built.touch()
            write_corpus_record(record, record_entry)


def slot_space(directory: Path) -> tuple[int, int]:
    """Free bytes on the cache volume, and the free bytes it has to keep."""
    usage = shutil.disk_usage(directory)
    return usage.free, min(SLOT_HEADROOM_BYTES, usage.total // 4)


def slot_idle(slot: Path) -> str | None:
    """Why a slot no build used for the idle limit gives its target up, or None."""
    built = slot / "sources/built"
    if built.exists() and time.time() - built.stat().st_mtime > SLOT_IDLE_S:
        return "no build used it for two days"
    return None


def slot_size(slot: Path) -> int | None:
    """The bytes one slot's target holds, cached for the idle limit.

    Walking a target that holds tens of gigabytes takes seconds, so the
    measurement is kept beside the source record for the idle limit. A zero
    record or a failed measurement is not trusted, so the next job measures
    again.
    """
    record = slot / "sources/size"
    size: int | None = None
    if record.is_file() and time.time() - record.stat().st_mtime <= SLOT_IDLE_S:
        try:
            size = int(record.read_text().strip())
        except (OSError, ValueError):
            size = None
        if size == 0:
            # A cached zero is not trusted; measure again.
            record.unlink(missing_ok=True)
            size = None
    if size is None:
        measured = subprocess.run(
            ("du", "-sk", str(slot / "target")), capture_output=True, text=True, check=False
        )
        fields = measured.stdout.split()
        if measured.returncode == 0 and fields:
            try:
                size = int(fields[0]) * 1024
            except ValueError:
                size = None
        if size is not None:
            record.parent.mkdir(parents=True, exist_ok=True)
            record.write_text(f"{size}\n")
    return size


def slot_full(slot: Path) -> str | None:
    """Why a slot whose target passed the size limit gives its target up, or None."""
    size = slot_size(slot)
    if size is not None and size > SLOT_LIMIT_BYTES:
        return f"it holds {size} bytes, over the limit of {SLOT_LIMIT_BYTES}"
    return None


def slot_built(slot: Path) -> float:
    """When a build last used the slot; an unbuilt slot sorts oldest."""
    built = slot / "sources/built"
    try:
        return built.stat().st_mtime
    except OSError:
        return 0.0


def space_bytes(space: Path) -> int | None:
    """The bytes the whole build root holds, or None when du cannot tell."""
    measured = subprocess.run(
        ("du", "-sk", str(space)), capture_output=True, text=True, check=False
    )
    fields = measured.stdout.split()
    if measured.returncode == 0 and fields:
        try:
            return int(fields[0]) * 1024
        except ValueError:
            return None
    return None


def remove_slot_target(slot: Path, reason: str) -> None:
    """Move a slot's target out of use, then delete it and its measurement.

    Renaming first lets a dying compiler keep writing into the old directory
    while a later build starts fresh; a later clear retries an unfinished
    removal.
    """
    target = slot / "target"
    if target.exists():
        print(f"Removing {target}: {reason}.", file=sys.stderr, flush=True)
        target.rename(slot / (".target-trash-" + uuid.uuid4().hex))
    (slot / "sources/size").unlink(missing_ok=True)
    for trash in slot.glob(".target-trash-*"):
        shutil.rmtree(trash, ignore_errors=True)


def limit_space(space: Path, current: Path) -> None:
    """Give up least recently built slot targets while the root is over its cap.

    The caller holds the current slot's compile lock because the build is about
    to use its target. Older slots another build holds are skipped. If no
    other target can be given up and the root is still over its cap, the
    current slot's target is removed last: its build starts cold rather than
    leave the root over the cap.
    """
    while True:
        usage = space_bytes(space)
        if usage is None or usage <= SPACE_LIMIT_BYTES:
            return
        cleared = False
        reason = f"the build root holds {usage} bytes, over its limit of {SPACE_LIMIT_BYTES}"
        for slot in sorted(space.glob("slot-*"), key=slot_built):
            if not (slot / "target").exists():
                continue
            if slot == current:
                continue
            with (slot / "compile.lock").open("a+") as handle:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    continue
                remove_slot_target(slot, reason)
                cleared = True
                break
        if not cleared and (current / "target").exists():
            remove_slot_target(current, reason)
            cleared = True
        if not cleared:
            return


@contextlib.contextmanager
def compile_directory(space: Path) -> Iterator[Path]:
    """Take any free numbered slot; the clearing rules run under its lock.

    A host has one slot per four logical CPUs with a minimum of one, so
    concurrent jobs share the cache instead of each starting every compile,
    and the host keeps headroom for its other work. Rename a target before
    removal so a dying compiler can keep writing into the old directory
    while the new build uses a fresh path; a later clear retries any
    unfinished removals. A build root over its whole-size limit gives up its
    least recently built slot targets first.
    """
    count = max(1, (os.cpu_count() or 1) // 4)
    started = time.monotonic()
    with contextlib.ExitStack() as wait:
        waiting = False
        while True:
            for number in range(count):
                # Slot numbers are the same paths on every host of a space,
                # so a crate compiled in one is a hit in the others.
                directory = space / f"slot-{number}"
                free_bytes, headroom = slot_space(space)
                if not directory.exists() and free_bytes < headroom:
                    continue
                directory.mkdir(exist_ok=True)
                with (directory / "compile.lock").open("a+") as handle:
                    try:
                        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        continue
                    wait.close()
                    print(
                        f"Acquired {directory} after waiting"
                        f" {time.monotonic() - started:.1f} seconds ({count} compile slots).",
                        file=sys.stderr,
                        flush=True,
                    )
                    free_bytes, headroom = slot_space(directory)
                    low = free_bytes < headroom
                    for idle in space.glob("slot-*"):
                        with contextlib.ExitStack() as clearing:
                            if idle != directory:
                                other = clearing.enter_context((idle / "compile.lock").open("a+"))
                                try:
                                    fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
                                except BlockingIOError:
                                    continue
                            if low:
                                reason: str | None = (
                                    f"free space {free_bytes} bytes is below"
                                    f" headroom {headroom} bytes"
                                )
                            else:
                                # The per-slot size check measures only the
                                # slot this build took; the whole-root check
                                # below measures the root.
                                reason = slot_idle(idle) or (
                                    slot_full(idle) if idle == directory else None
                                )
                            if reason:
                                remove_slot_target(idle, reason)
                            for trash in idle.glob(".target-trash-*"):
                                shutil.rmtree(trash, ignore_errors=True)
                    if not low:
                        limit_space(space, directory)
                    yield directory
                    return
            if not waiting:
                print(
                    f"Waiting for a compile slot: all {count} slots of {space} are busy.",
                    file=sys.stderr,
                    flush=True,
                )
                waiting = True
            time.sleep(1)


def store_answers(endpoint: str, user: str | None, password: str | None) -> bool:
    """Whether the compile store serves this space to this host.

    The compile server refuses to start against a store it cannot reach or
    may not use, and every compile then fails. A running server waits up to a
    minute on each read from a store that stopped answering, so every build
    asks first, outside the server's lifecycle lock. A store that gives no
    answer, or answers with a server error, is asked again after each of
    STORE_RETRY_PAUSES_S; a client error such as a refused password is final.
    """
    request = urllib.request.Request(endpoint + "/")
    if password is not None:
        credential = base64.b64encode(f"{user or ''}:{password}".encode()).decode()
        request.add_header("Authorization", "Basic " + credential)
    reason = "no answer"
    for pause in (*STORE_RETRY_PAUSES_S, None):
        try:
            with urllib.request.urlopen(request, timeout=STORE_ANSWER_S):
                return True
        except urllib.error.HTTPError as error:
            reason = str(error)
            # A refused password or a missing space does not change; a server
            # error on the store's side may.
            if error.code < 500:
                break
        except OSError as error:
            reason = str(error)
        if pause is None:
            break
        print(
            f"The compile store at {endpoint} failed ({reason}); asking again in {pause:.0f} s.",
            file=sys.stderr,
            flush=True,
        )
        time.sleep(pause)
    print(
        f"The compile store at {endpoint} is not available ({reason}); compiling without it.",
        file=sys.stderr,
        flush=True,
    )
    return False


@contextlib.contextmanager
def shared_server(cache: Path, environment: Mapping[str, str]) -> Iterator[None]:
    """A compile server serves every client that holds the client lock.

    The first client starts the server and the last client stops it. The
    client lock says which clients are alive, not that the server is: a
    runner's cleanup may have killed the server while these clients still
    hold it. A client that enters with no server listening also starts one,
    and a client that finds it gone while compiling starts one through
    sccache_client, whose TMPDIR is the cache directory rather than the job's
    temporary directory.
    """
    with (cache / ".clients.lock").open("a+") as clients:
        with (cache / ".server.lock").open("a+") as lifecycle:
            fcntl.flock(lifecycle, fcntl.LOCK_EX)
            first = False
            try:
                fcntl.flock(clients, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                first = True
            if first or not server_listening(cache):
                try:
                    if first:
                        # Recover a server left by a killed client. Its temporary
                        # files must outlive any one build's temporary directory.
                        server_environment = dict(environment, TMPDIR=str(cache))
                        subprocess.run(
                            ("sccache", "--stop-server"),
                            env=server_environment,
                            capture_output=True,
                            check=False,
                        )
                    start_shared_server(cache, environment)
                finally:
                    if first:
                        fcntl.flock(clients, fcntl.LOCK_UN)
            fcntl.flock(clients, fcntl.LOCK_SH)
        completed = False
        try:
            yield
            completed = True
        finally:
            with (cache / ".server.lock").open("a+") as lifecycle:
                fcntl.flock(lifecycle, fcntl.LOCK_EX)
                fcntl.flock(clients, fcntl.LOCK_UN)
                try:
                    fcntl.flock(clients, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass
                else:
                    try:
                        stopped = subprocess.run(
                            ("sccache", "--stop-server"),
                            env=environment,
                            capture_output=True,
                            check=False,
                        )
                        if completed and stopped.returncode != 0 and server_listening(cache):
                            stopped.check_returncode()
                    finally:
                        fcntl.flock(clients, fcntl.LOCK_UN)


def server_listening(cache: Path) -> bool:
    """Whether a server accepts a connection on the shared socket."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
        probe.settimeout(1.0)
        try:
            probe.connect(str(cache / ".server.sock"))
        except OSError:
            return False
    return True


def start_shared_server(cache: Path, environment: Mapping[str, str]) -> None:
    """Start a server that serves on the shared socket.

    A client may start a server, and another client may start one at the same
    time. A failed explicit start is success when a server now answers.
    """
    server_environment = dict(environment, TMPDIR=str(cache))
    started = subprocess.run(("sccache", "--start-server"), env=server_environment, check=False)
    if started.returncode != 0 and not server_listening(cache):
        started.check_returncode()


def sccache_client(cache: Path, binary: Path) -> Path:
    """The sccache command builds run, with its own TMPDIR in the cache directory.

    A client that finds no server starts one, and that server inherits the
    client's TMPDIR. The server outlives the job that started it while the
    job's temporary directory does not, so the client must not run with the
    job's TMPDIR. This launcher sets it to the cache directory for the sccache
    process alone; the rest of the build keeps the job's temporary directory.
    It uses bash, not a POSIX sh: dash drops the hyphenated `CARGO_BIN_EXE_*`
    names Cargo hands its rustc wrapper.
    """
    launcher = cache / "bin/sccache"
    launcher.parent.mkdir(parents=True, exist_ok=True)
    contents = (
        f'#!/bin/bash\nTMPDIR={shlex.quote(str(cache))} exec {shlex.quote(str(binary))} "$@"\n'
    )
    try:
        if launcher.read_text() == contents:
            return launcher
    except OSError:
        pass
    partial = launcher.with_name(f".sccache-{os.getpid()}")
    partial.write_text(contents)
    partial.chmod(0o755)
    os.replace(partial, launcher)
    return launcher


def pinned_toolchain(checkout: Path) -> tuple[str, list[str]] | None:
    """The channel and components the checkout pins, or None without a pin.

    The toolchain file is the one authority for what compiles this
    workspace; a checkout that pins no channel keeps the host's own
    selection.
    """
    path = checkout / "rust-toolchain.toml"
    if not path.is_file():
        return None
    with path.open("rb") as handle:
        settings = tomllib.load(handle)
    toolchain = settings.get("toolchain")
    if not isinstance(toolchain, dict):
        return None
    channel = toolchain.get("channel")
    if not isinstance(channel, str) or not channel:
        return None
    components = toolchain.get("components", [])
    if not isinstance(components, list):
        components = []
    return channel, [name for name in components if isinstance(name, str)]


def compiler(environment: Mapping[str, str], checkout: Path) -> tuple[str, str]:
    """The real compiler and cargo this workspace's toolchain selects.

    The checkout's pinned toolchain outranks the host's own selection and
    is installed where the host lacks it: an exported compiler, a rustup
    override or the default toolchain would compile the workspace with a
    compiler its packages refuse, and the compile server would probe
    `rustc +stable` through a rustup proxy and install that unrelated
    toolchain, so both must see the compiler the pinned toolchain
    provides.
    """
    variables = dict(environment)
    # A host-side rustup selection must not outrank the checkout's pin.
    variables.pop("RUSTUP_TOOLCHAIN", None)
    pinned = pinned_toolchain(checkout)
    if pinned is None:
        configured = variables.get("RUSTC")
        if configured:
            return configured, str(Path(configured).with_name("cargo"))
        selection: tuple[str, ...] = ("rustup", "which", "rustc")
    else:
        channel, components = pinned
        install = ["rustup", "toolchain", "install", channel, "--profile", "minimal"]
        install.extend(argument for name in components for argument in ("--component", name))
        subprocess.run(install, env=variables, check=True)
        selection = ("rustup", "which", "--toolchain", channel, "rustc")
    rustc = subprocess.check_output(selection, cwd=checkout, env=variables, text=True).strip()
    return rustc, str(Path(rustc).with_name("cargo"))


@contextlib.contextmanager
def compilation_environment(
    checkout: Path,
    target: Path,
    cache: Path,
    environment: Mapping[str, str],
    store: tuple[str, str | None, str | None] | None,
) -> Iterator[dict[str, str]]:
    """Share one compile server and build from the target's own workspace path.

    *cache* holds the server's socket and locks. The compiled units live in
    the store, and a build the store does not answer compiles without the
    compile server (store_answers). A build the store answers but whose
    server cannot start also compiles without it.
    """
    cache.mkdir(parents=True, exist_ok=True)
    if store is not None and shutil.which("sccache") is None:
        print(
            "No compile server is installed on this host; compiling without it.",
            file=sys.stderr,
            flush=True,
        )
        store = None
    # The calling environment's CARGO_* variables were dropped where this
    # environment was assembled, and the ones set there name the paths every
    # host shares; dropping them again would lose the shared Cargo home, and
    # a crate would then key on whatever home it fell back to.
    variables = dict(environment)
    # The interpreter supervising this command is not its build target.
    variables.pop("VIRTUAL_ENV", None)
    rustc, cargo = compiler(variables, checkout)
    sccache_binary = shutil.which("sccache")
    sccache = sccache_client(cache, Path(sccache_binary)) if sccache_binary is not None else None
    paths = [str(Path(rustc).parent), variables.get("PATH", "")]
    if sccache is not None:
        paths.insert(0, str(sccache.parent))
    variables.update(
        PATH=os.pathsep.join(paths),
        RUSTC=rustc,
        # The compile server cannot store a crate compiled incrementally.
        CARGO_INCREMENTAL="0",
        # A test binary links every crate's debug information, and types and
        # variables are most of it. Nothing in CI reads them; line tables keep
        # file and line in a backtrace.
        CARGO_PROFILE_DEV_DEBUG="line-tables-only",
    )
    uncached = dict(variables)
    variables.update(
        RUSTC_WRAPPER=str(sccache) if sccache is not None else "sccache",
        SCCACHE_SERVER_UDS=str(cache / ".server.sock"),
        SCCACHE_IDLE_TIMEOUT="0",
        CC="sccache cc",
        CXX="sccache c++",
        SCCACHE_DIRECT="false",
    )
    if store is not None:
        endpoint, user, password = store
        variables["SCCACHE_WEBDAV_ENDPOINT"] = endpoint
        if user is not None:
            variables["SCCACHE_WEBDAV_USERNAME"] = user
        if password is not None:
            variables["SCCACHE_WEBDAV_PASSWORD"] = password
    with contextlib.ExitStack() as stack:
        if store is None or not store_answers(*store):
            variables = uncached
        else:
            try:
                stack.enter_context(shared_server(cache, variables))
            except subprocess.CalledProcessError:
                # The store answered and then went away, or answered too
                # slowly for the server's start requests to fit their bound.
                print(
                    "The compile cache server did not start; compiling without it.",
                    file=sys.stderr,
                    flush=True,
                )
                variables = uncached
        launchers = stack.enter_context(stable_workspace(checkout, target, Path(cargo), variables))
        variables["PATH"] = os.pathsep.join((str(launchers), variables["PATH"]))
        yield variables


def read_store(root: Path) -> tuple[str, str | None, str | None] | None:
    """The store endpoint, its user and this host's credential, or None."""
    endpoint = os.environ.get(STORE_ENV)
    if not endpoint:
        print(
            "No compile store is configured; compiling without the shared cache.",
            file=sys.stderr,
            flush=True,
        )
        return None
    credential = root / CREDENTIAL_NAME
    password = credential.read_text().strip() if credential.is_file() else None
    return endpoint, os.environ.get(USER_ENV), password


@contextlib.contextmanager
def cache_environment(checkout: Path, build_root: Path) -> Iterator[dict[str, str]]:
    """One command's build: a compile slot, the shared Cargo home, the store.

    The compile cache keys a crate on every CARGO_* variable rustc sees, so
    the calling environment's are dropped and the ones set here are the same
    on every host.
    """
    store = read_store(build_root)
    with (
        compile_directory(build_root) as directory,
        tempfile.TemporaryDirectory(prefix="exi-cache-") as temporary,
    ):
        environment = {
            name: value for name, value in os.environ.items() if not name.startswith("CARGO_")
        }
        environment.update(
            # Registry packages are versioned individually. A lock change must
            # not move their paths, so every build of this root shares one
            # Cargo home.
            CARGO_HOME=str(build_root / "cargo"),
            CARGO_TARGET_DIR=str(directory / "target"),
            TMPDIR=temporary,
            SLOT_ENV=str(directory),
        )
        # The compile server belongs to its job: the runner cleanup kills the
        # processes a job started, so one job's cleanup must not kill a server
        # another job compiles through. Its socket and locks live in this
        # job's temporary directory; the slots, Cargo home and store stay shared.
        server = Path(temporary) / "server"
        with compilation_environment(
            checkout, directory / "target", server, environment, store
        ) as cached:
            yield cached


def counter(stats: Mapping[str, object], name: str) -> int:
    """One counter from the compile server's report, whatever shape it takes.

    The report nests each counter's total under per-language counts, so every
    integer below the named entry is summed.
    """

    def total(value: object) -> int:
        if isinstance(value, int):
            return value
        if isinstance(value, dict):
            return sum(total(inner) for inner in value.values())
        return 0

    return total(stats.get(name))


def show_stats(environment: Mapping[str, str]) -> None:
    """Print the compile server's counters for this job's logs.

    A cache that silently stops hitting is a regression, so every job reports
    its hits and misses next to the tier lines.
    """
    if environment.get("RUSTC_WRAPPER") != "sccache":
        return
    completed = subprocess.run(
        ("sccache", "--show-stats", "--stats-format", "json"),
        env=dict(environment),
        capture_output=True,
        text=True,
        check=False,
    )
    try:
        stats = json.loads(completed.stdout).get("stats", {})
    except ValueError:
        return
    hits = counter(stats, "cache_hits")
    misses = counter(stats, "cache_misses")
    print(f"exi-cache hits={hits} misses={misses}", file=sys.stderr, flush=True)


def pinned_environment(checkout: Path) -> dict[str, str]:
    """The calling environment with the checkout's pinned toolchain selected.

    The cache resolves the checkout's toolchain pin even when the host exports
    a different RUSTUP_TOOLCHAIN. Without a cache root the caller's own rustup
    selection must not outrank the pin either. A host without a pin or with no
    rustup keeps its calling environment.
    """
    environment = dict(os.environ)
    if pinned_toolchain(checkout) is None:
        return environment
    try:
        rustc, _cargo = compiler(environment, checkout)
    except (OSError, subprocess.SubprocessError) as error:
        print(
            f"Could not resolve the pinned toolchain ({error}); running unchanged.",
            file=sys.stderr,
            flush=True,
        )
        return environment
    environment.pop("RUSTUP_TOOLCHAIN", None)
    environment["PATH"] = os.pathsep.join((str(Path(rustc).parent), environment.get("PATH", "")))
    environment["RUSTC"] = rustc
    return environment


def run_plain(command: list[str], environment: Mapping[str, str] | None = None) -> int:
    """Run the command without the cache, optionally in the given environment."""
    completed = subprocess.run(command, env=environment, check=False)
    return completed.returncode


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", nargs=argparse.REMAINDER, help="the command after --")
    arguments = parser.parse_args()
    command = list(arguments.command)
    if command[:1] == ["--"]:
        del command[0]
    if not command:
        parser.error("a command is required after --")
    if os.environ.get(SLOT_ENV):
        # This command already runs inside a compile slot; a nested slot would
        # deadlock the host's pool.
        print(
            "This command already holds a compile slot; running it unchanged.",
            file=sys.stderr,
            flush=True,
        )
        raise SystemExit(run_plain(command))
    configured = os.environ.get(ROOT_ENV)
    root = Path(configured) if configured else None
    if root is None or not root.is_dir() or not os.access(root, os.W_OK):
        print(
            "No shared build root is configured or writable; compiling without the cache.",
            file=sys.stderr,
            flush=True,
        )
        raise SystemExit(run_plain(command, pinned_environment(Path.cwd())))
    checkout = Path.cwd()
    with cache_environment(checkout, root) as environment:
        started = time.monotonic()
        completed = subprocess.run(command, env=environment, check=False)
        print(
            f"Command exited with status {completed.returncode} after"
            f" {time.monotonic() - started:.1f} seconds.",
            file=sys.stderr,
            flush=True,
        )
        show_stats(environment)
        raise SystemExit(completed.returncode)


if __name__ == "__main__":
    main()
