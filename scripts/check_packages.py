"""Check what a release publishes: the two crates, the SDK wheel and the server.

`make package-check` runs this after `make sdk`. It refuses a published crate
whose package lacks a license file, packages that disagree on the version, and
a wheel that lacks a license file or cannot be installed into a fresh
environment, imported, and used for the quickstart's `GetIdentity` call against
the `exi` this checkout builds.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PUBLISHED_CRATES = ("exi-syntax", "exi-contract")
LICENSE_FILES = ("LICENSE-MIT", "LICENSE-APACHE")
SERVER_START_SECONDS = 60
# Runs in the fresh environment: the installed SDK's version, its imports, and
# the quickstart's identity call against the server at the given address.
IDENTITY_CHECK = """
import asyncio
import importlib.metadata
import sys

import exi
import exi.v1
from exi import ExiClient, IdentityRequest, create_transport

version, target = sys.argv[1], sys.argv[2]
installed = importlib.metadata.version("exi-gateway")
if installed != version or exi.contract.SDK_PACKAGE_VERSION != version:
    raise SystemExit(
        f"the installed exi-gateway is {installed}; the workspace version is {version}"
    )


async def main() -> None:
    client = ExiClient(create_transport(target, client_id="exi-package-check"))
    try:
        identity = (await client.discovery.get_identity(IdentityRequest())).identity
    finally:
        await client.close()
    served = identity.contract_version
    if f"{served.major}.{served.minor}.{served.patch}" != version:
        raise SystemExit(f"exi serves contract {served}; the workspace version is {version}")
    print(f"GetIdentity answered contract {version} from {identity.source_git_sha}")


asyncio.run(main())
"""


def _run(*arguments: str, cwd: Path = ROOT) -> str:
    completed = subprocess.run(arguments, cwd=cwd, check=True, capture_output=True, text=True)
    return completed.stdout


def _workspace_version() -> str:
    manifest = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    version = manifest["workspace"]["package"]["version"]
    if not isinstance(version, str):
        raise SystemExit("Cargo.toml has no literal workspace.package.version")
    return version


def _check_crates(version: str) -> None:
    metadata = json.loads(_run("cargo", "metadata", "--locked", "--no-deps", "--format-version=1"))
    versions = {package["name"]: package["version"] for package in metadata["packages"]}
    for crate in PUBLISHED_CRATES:
        if versions.get(crate) != version:
            raise SystemExit(
                f"{crate} is {versions.get(crate)}; the workspace version is {version}"
            )
        listed = set(
            _run("cargo", "package", "--locked", "--allow-dirty", "--list", "-p", crate).split()
        )
        missing = [name for name in LICENSE_FILES if name not in listed]
        if missing:
            raise SystemExit(f"the {crate} package lacks {', '.join(missing)}")
        print(f"{crate} {version} packages {len(listed)} files, both licenses included")


def _build_wheel(version: str, output: Path) -> Path:
    _run("uv", "build", "--wheel", "--out-dir", str(output), "python")
    wheels = sorted(output.glob("exi_gateway-*.whl"))
    if len(wheels) != 1:
        raise SystemExit(f"uv build wrote {len(wheels)} wheels into {output}")
    wheel = wheels[0]
    if not wheel.name.startswith(f"exi_gateway-{version}-"):
        raise SystemExit(f"the wheel {wheel.name} is not version {version}")
    with zipfile.ZipFile(wheel) as archive:
        licenses = {Path(name).name for name in archive.namelist() if "/licenses/" in name}
    missing = [name for name in LICENSE_FILES if name not in licenses]
    if missing:
        raise SystemExit(f"the wheel {wheel.name} lacks {', '.join(missing)}")
    print(f"{wheel.name} includes both licenses")
    return wheel


def _fresh_environment(wheel: Path, directory: Path) -> Path:
    environment = directory / "venv"
    _run("uv", "venv", "--quiet", "--python", "3.12", str(environment))
    python = environment / "bin" / "python"
    _run("uv", "pip", "install", "--quiet", "--python", str(python), str(wheel))
    return python


def _serve(directory: Path) -> tuple[subprocess.Popen[bytes], str]:
    _run("cargo", "build", "--locked", "-p", "exi-gateway", "--bin", "exi")
    log_path = directory / "exi.log"
    environment = {
        key: value for key, value in os.environ.items() if key not in {"DATABASE_URL", "RUST_LOG"}
    }
    environment.update(
        EXI_SERVICE_BIND="127.0.0.1:0",
        EXI_MEASUREMENT_BIND="127.0.0.1:0",
        EXI_STATE_ROOT=str(directory / "state"),
    )
    with log_path.open("wb") as log:
        # The server comes from the target directory this build uses, which a
        # compile cache or a caller may move off the checkout.
        target = Path(os.environ.get("CARGO_TARGET_DIR", "target"))
        if not target.is_absolute():
            target = ROOT / target
        server = subprocess.Popen(
            [str(target / "debug" / "exi")],
            cwd=directory,
            env=environment,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    deadline = time.monotonic() + SERVER_START_SECONDS
    while time.monotonic() < deadline and server.poll() is None:
        for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                fields = json.loads(line).get("fields", {})
            except json.JSONDecodeError:
                continue
            if fields.get("message") == "EXI gRPC service listening":
                return server, str(fields["address"])
        time.sleep(0.2)
    server.kill()
    tail = log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
    raise SystemExit(f"exi did not log its gRPC address within {SERVER_START_SECONDS}s:\n{tail}")


def main() -> int:
    version = _workspace_version()
    _check_crates(version)
    with tempfile.TemporaryDirectory(prefix="exi-package-check-") as temporary:
        directory = Path(temporary)
        wheel = _build_wheel(version, directory / "dist")
        python = _fresh_environment(wheel, directory)
        server, address = _serve(directory)
        try:
            subprocess.run([str(python), "-c", IDENTITY_CHECK, version, address], check=True)
        finally:
            server.terminate()
            server.wait(timeout=30)
    return 0


if __name__ == "__main__":
    sys.exit(main())
