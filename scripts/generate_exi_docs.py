"""Generate browsable EXI contract reference pages from the canonical descriptor."""

from __future__ import annotations

import argparse
import hashlib
import re
import subprocess
import sys
import warnings
from pathlib import Path

from google.protobuf.descriptor_pb2 import (
    DescriptorProto,
    EnumDescriptorProto,
    FieldDescriptorProto,
    FileDescriptorProto,
    FileDescriptorSet,
    MethodDescriptorProto,
    ServiceDescriptorProto,
)

# Run as a script, ``sys.path[0]`` is ``scripts`` and the repo root is nowhere
# on the path.
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.docs_generated_pages import write_pages

CONTRACT_ROOT = ROOT / "crates" / "exi-contract"
PROTO_ROOT = CONTRACT_ROOT / "proto"
VERSION_FILE = CONTRACT_ROOT / "contract-version.txt"
GENERATED_ROOT = CONTRACT_ROOT / "generated"
DESCRIPTOR_FILE = GENERATED_ROOT / "exi_v1_descriptor.bin"
DESCRIPTOR_HASH_FILE = GENERATED_ROOT / "descriptor.sha256"
SOURCE_HASH_FILE = GENERATED_ROOT / "proto-source.sha256"
OUTPUT_ROOT = ROOT / "docs" / "contract"
SERVICES_OUTPUT = OUTPUT_ROOT / "services.md"
SCHEMA_OUTPUT = OUTPUT_ROOT / "schema"
# Git does not track these pages. `scripts/docs_generated_pages.py` reads the
# declaration below for the `.gitignore` block and tracking report, and
# `write_pages` refuses any rendered path outside it.
OUTPUT_PATTERNS = (
    SERVICES_OUTPUT.relative_to(ROOT).as_posix(),
    f"{SCHEMA_OUTPUT.relative_to(ROOT).as_posix()}/*.md",
)

PACKAGE = "exi.v1"
GENERATED_HEADER = "<!-- GENERATED FILE. DO NOT EDIT. -->"
CONTRACT_VERSION = VERSION_FILE.read_text(encoding="utf-8").strip()

SCALAR_TYPES = {
    FieldDescriptorProto.TYPE_DOUBLE: "double",
    FieldDescriptorProto.TYPE_FLOAT: "float",
    FieldDescriptorProto.TYPE_INT64: "int64",
    FieldDescriptorProto.TYPE_UINT64: "uint64",
    FieldDescriptorProto.TYPE_INT32: "int32",
    FieldDescriptorProto.TYPE_FIXED64: "fixed64",
    FieldDescriptorProto.TYPE_FIXED32: "fixed32",
    FieldDescriptorProto.TYPE_BOOL: "bool",
    FieldDescriptorProto.TYPE_STRING: "string",
    FieldDescriptorProto.TYPE_BYTES: "bytes",
    FieldDescriptorProto.TYPE_UINT32: "uint32",
    FieldDescriptorProto.TYPE_SFIXED32: "sfixed32",
    FieldDescriptorProto.TYPE_SFIXED64: "sfixed64",
    FieldDescriptorProto.TYPE_SINT32: "sint32",
    FieldDescriptorProto.TYPE_SINT64: "sint64",
}


def _read_hash(path: Path) -> str:
    value = path.read_text(encoding="utf-8").strip().split()[0]
    if not re.fullmatch(r"[0-9a-f]{64}", value):
        raise ValueError(f"{path} does not contain one lowercase SHA-256 digest")
    return value


def _proto_source_hash() -> str:
    digest = hashlib.sha256()
    for path in sorted(PROTO_ROOT.rglob("*.proto")):
        relative = path.relative_to(PROTO_ROOT).as_posix()
        # Git's text checkout can expose CRLF on Windows while the canonical
        # generated artifact was produced from LF bytes on a supported host.
        payload = path.read_bytes().replace(b"\r\n", b"\n")
        digest.update(relative.encode())
        digest.update(b"\0")
        digest.update(payload)
        digest.update(b"\0")
    return digest.hexdigest()


def _load_descriptor() -> tuple[bytes, list[FileDescriptorProto]]:
    descriptor = DESCRIPTOR_FILE.read_bytes()
    expected_hash = _read_hash(DESCRIPTOR_HASH_FILE)
    actual_hash = hashlib.sha256(descriptor).hexdigest()
    if actual_hash != expected_hash:
        raise ValueError(f"descriptor digest mismatch: expected {expected_hash}, got {actual_hash}")
    parsed = FileDescriptorSet.FromString(descriptor)
    files = sorted(
        (item for item in parsed.file if item.package == PACKAGE),
        key=lambda item: item.name,
    )
    if not files:
        raise ValueError(f"descriptor contains no {PACKAGE} files")
    descriptor_names = {item.name for item in files}
    source_names = {path.relative_to(PROTO_ROOT).as_posix() for path in PROTO_ROOT.rglob("*.proto")}
    if descriptor_names != source_names:
        missing = sorted(source_names - descriptor_names)
        stale = sorted(descriptor_names - source_names)
        raise ValueError(f"descriptor/source file drift: missing={missing}, stale={stale}")
    return descriptor, files


def _comments(file: FileDescriptorProto) -> dict[tuple[int, ...], str]:
    comments: dict[tuple[int, ...], str] = {}
    for location in file.source_code_info.location:
        parts = [
            *(value.strip() for value in location.leading_detached_comments if value.strip()),
            location.leading_comments.strip(),
            location.trailing_comments.strip(),
        ]
        rendered = "\n\n".join(value for value in parts if value)
        if rendered:
            comments[tuple(location.path)] = rendered
    return comments


def _inline(value: str | None) -> str:
    if not value:
        return "—"
    return re.sub(r"\s+", " ", value).strip().replace("|", r"\|")


def _paragraph(value: str | None) -> list[str]:
    if not value:
        return []
    paragraphs = [re.sub(r"\s+", " ", item).strip() for item in value.split("\n\n")]
    return [item for item in paragraphs if item]


def _short_type(value: str) -> str:
    return value.removeprefix(f".{PACKAGE}.")


def _field_type(field: FieldDescriptorProto) -> str:
    if field.type_name:
        return _short_type(field.type_name)
    return SCALAR_TYPES.get(field.type, f"unknown-type-{field.type}")


def _field_presence(field: FieldDescriptorProto) -> str:
    if field.label == FieldDescriptorProto.LABEL_REPEATED:
        return "repeated"
    if field.proto3_optional:
        return "optional"
    if field.HasField("oneof_index"):
        return "oneof"
    if field.type in (FieldDescriptorProto.TYPE_MESSAGE, FieldDescriptorProto.TYPE_GROUP):
        return "singular with presence"
    return "singular without presence"


def _meaningful_oneof(message: DescriptorProto, index: int) -> bool:
    return any(
        field.HasField("oneof_index") and field.oneof_index == index and not field.proto3_optional
        for field in message.field
    )


def _message_lines(
    message: DescriptorProto,
    message_index: int,
    comments: dict[tuple[int, ...], str],
) -> list[str]:
    lines = [f"### `message {message.name}`", ""]
    for paragraph in _paragraph(comments.get((4, message_index))):
        lines.extend([paragraph, ""])

    oneofs = [
        oneof.name
        for index, oneof in enumerate(message.oneof_decl)
        if _meaningful_oneof(message, index)
    ]
    if oneofs:
        lines.extend([f"**Oneofs:** {', '.join(f'`{name}`' for name in oneofs)}", ""])

    if not message.field:
        lines.extend(["This message has no fields.", ""])
        return lines

    lines.extend(
        [
            "| Field | Tag | Type | Cardinality and presence | Oneof | Source comment |",
            "| --- | ---: | --- | --- | --- | --- |",
        ]
    )
    for field_index, field in enumerate(message.field):
        oneof = "—"
        if field.HasField("oneof_index") and not field.proto3_optional:
            oneof = f"`{message.oneof_decl[field.oneof_index].name}`"
        lines.append(
            f"| `{field.name}` | {field.number} | `{_field_type(field)}` | "
            f"{_field_presence(field)} | {oneof} | "
            f"{_inline(comments.get((4, message_index, 2, field_index)))} |"
        )
    expected_source_hash = _read_hash(SOURCE_HASH_FILE)
    actual_source_hash = _proto_source_hash()
    if actual_source_hash != expected_source_hash:
        raise ValueError(
            "Protobuf source digest mismatch: "
            f"expected {expected_source_hash}, got {actual_source_hash}; "
            "run and review full EXI codegen before documentation generation"
        )
    lines.append("")
    return lines


def _enum_lines(
    enum: EnumDescriptorProto,
    enum_index: int,
    comments: dict[tuple[int, ...], str],
) -> list[str]:
    lines = [f"### `enum {enum.name}`", ""]
    for paragraph in _paragraph(comments.get((5, enum_index))):
        lines.extend([paragraph, ""])
    lines.extend(["| Value | Number | Source comment |", "| --- | ---: | --- |"])
    for value_index, value in enumerate(enum.value):
        lines.append(
            f"| `{value.name}` | {value.number} | "
            f"{_inline(comments.get((5, enum_index, 2, value_index)))} |"
        )
    lines.append("")
    return lines


def _streaming(method: MethodDescriptorProto) -> str:
    if method.client_streaming and method.server_streaming:
        return "bidirectional"
    if method.client_streaming:
        return "request"
    if method.server_streaming:
        return "response"
    return "—"


def _service_lines(
    service: ServiceDescriptorProto,
    service_index: int,
    comments: dict[tuple[int, ...], str],
) -> list[str]:
    lines = [f"### `service {service.name}`", ""]
    for paragraph in _paragraph(comments.get((6, service_index))):
        lines.extend([paragraph, ""])
    lines.extend(
        [
            "| RPC | Request | Response | Streaming | Source comment |",
            "| --- | --- | --- | --- | --- |",
        ]
    )
    for method_index, method in enumerate(service.method):
        lines.append(
            f"| `{method.name}` | `{_short_type(method.input_type)}` | "
            f"`{_short_type(method.output_type)}` | {_streaming(method)} | "
            f"{_inline(comments.get((6, service_index, 2, method_index)))} |"
        )
    lines.append("")
    return lines


def _report_service_comments(files: list[FileDescriptorProto]) -> None:
    missing: list[str] = []
    for file in files:
        comments = _comments(file)
        for service_index, service in enumerate(file.service):
            if not comments.get((6, service_index)):
                missing.append(f"service {service.name}")
            for method_index, method in enumerate(service.method):
                if not comments.get((6, service_index, 2, method_index)):
                    missing.append(f"RPC {service.name}.{method.name}")
    if missing:
        warnings.warn("EXI descriptions missing: " + ", ".join(missing), stacklevel=2)


def _message_links(files: list[FileDescriptorProto]) -> dict[str, str]:
    links: dict[str, str] = {}
    for file in files:
        page = Path(file.name).stem
        for message in file.message_type:
            links[f".{PACKAGE}.{message.name}"] = f"schema/{page}.md#message-{message.name.lower()}"
    return links


def _type_link(type_name: str, links: dict[str, str]) -> str:
    short = _short_type(type_name)
    link = links.get(type_name)
    return f"[`{short}`]({link})" if link else f"`{short}`"


def _schema_page(file: FileDescriptorProto, source_base: str) -> str:
    comments = _comments(file)
    source = f"crates/exi-contract/proto/{file.name}"
    lines = [
        GENERATED_HEADER,
        f"<!-- Source: {source} -->",
        "<!-- Descriptor: crates/exi-contract/generated/exi_v1_descriptor.bin -->",
        "<!-- Generator: scripts/generate_exi_docs.py -->",
        "",
        f"# `{Path(file.name).name}`",
        "",
        f"Canonical package: `{file.package}`.",
        "",
        f"Source: [`{source}`]({source_base}/{source}).",
        "",
        "| Symbol kind | Count |",
        "| --- | ---: |",
        f"| Messages | {len(file.message_type)} |",
        f"| Enums | {len(file.enum_type)} |",
        f"| Services | {len(file.service)} |",
        "",
    ]
    if file.enum_type:
        lines.extend(["## Enums", ""])
        for enum_index, enum in enumerate(file.enum_type):
            lines.extend(_enum_lines(enum, enum_index, comments))
    if file.message_type:
        lines.extend(["## Messages", ""])
        for message_index, message in enumerate(file.message_type):
            lines.extend(_message_lines(message, message_index, comments))
    if file.service:
        lines.extend(["## Services", ""])
        for service_index, service in enumerate(file.service):
            lines.extend(_service_lines(service, service_index, comments))
    return "\n".join(lines).rstrip() + "\n"


def _contract_counts(files: list[FileDescriptorProto]) -> dict[str, int]:
    messages = [message for file in files for message in file.message_type]
    meaningful_oneofs = sum(
        1
        for message in messages
        for index, _oneof in enumerate(message.oneof_decl)
        if _meaningful_oneof(message, index)
    )
    synthetic_oneofs = sum(
        1
        for message in messages
        for index, _oneof in enumerate(message.oneof_decl)
        if any(
            field.HasField("oneof_index") and field.oneof_index == index and field.proto3_optional
            for field in message.field
        )
    )
    return {
        "files": len(files),
        "messages": len(messages),
        "fields": sum(len(message.field) for message in messages),
        "enums": sum(len(file.enum_type) for file in files),
        "services": sum(len(file.service) for file in files),
        "rpcs": sum(len(service.method) for file in files for service in file.service),
        "meaningful_oneofs": meaningful_oneofs,
        "synthetic_oneofs": synthetic_oneofs,
    }


def _schema_index(files: list[FileDescriptorProto], counts: dict[str, int]) -> str:
    lines = [
        GENERATED_HEADER,
        "<!-- Source: crates/exi-contract/generated/exi_v1_descriptor.bin -->",
        "<!-- Generator: scripts/generate_exi_docs.py -->",
        "",
        "# Schema reference",
        "",
        "This reference is generated from the canonical `exi.v1` descriptor. "
        "Source comments are reproduced where the Protobuf source provides them; "
        "a dash means the source has no comment for that symbol or field.",
        "",
        "| Contract measure | Count |",
        "| --- | ---: |",
        f"| Protobuf files | {counts['files']} |",
        f"| Services | {counts['services']} |",
        f"| RPCs | {counts['rpcs']} |",
        f"| Messages | {counts['messages']} |",
        f"| Fields | {counts['fields']} |",
        f"| Enums | {counts['enums']} |",
        f"| Semantic oneofs | {counts['meaningful_oneofs']} |",
        f"| Synthetic optional-presence oneofs | {counts['synthetic_oneofs']} |",
        "",
        "## Source files",
        "",
        "| File | Messages | Enums | Services |",
        "| --- | ---: | ---: | ---: |",
    ]
    for file in files:
        name = Path(file.name).name
        lines.append(
            f"| [`{name}`]({Path(name).stem}.md) | {len(file.message_type)} | "
            f"{len(file.enum_type)} | {len(file.service)} |"
        )
    lines.extend(
        [
            "",
            "Protobuf shape does not express every accepted-value invariant. Use the "
            "[validation and semantics guide](../validation.md) with these generated pages.",
            "",
        ]
    )
    return "\n".join(lines)


def _services_page(
    files: list[FileDescriptorProto],
    counts: dict[str, int],
    source_mode: str,
    source_sha: str,
    source_base: str,
) -> str:
    version = VERSION_FILE.read_text(encoding="utf-8").strip()
    descriptor_hash = _read_hash(DESCRIPTOR_HASH_FILE)
    source_hash = _read_hash(SOURCE_HASH_FILE)
    service_records = [
        (service, service_index, _comments(file))
        for file in files
        for service_index, service in enumerate(file.service)
    ]
    message_links = _message_links(files)
    lines = [
        GENERATED_HEADER,
        "<!-- Source: crates/exi-contract/generated/exi_v1_descriptor.bin -->",
        "<!-- Generator: scripts/generate_exi_docs.py -->",
        "",
        "# Service reference",
        "",
        "This page is generated from the canonical descriptor, not from a hand-maintained "
        "RPC list.",
        "",
        "Source descriptor: "
        f"[`crates/exi-contract/generated/exi_v1_descriptor.bin`]({source_base}/crates/exi-contract/generated/exi_v1_descriptor.bin).",
        "",
        "## Contract identity",
        "",
        "| Identity | Value |",
        "| --- | --- |",
        f"| Build view | {'Current source' if source_mode == 'current' else 'Contract release'} |",
        f"| Source Git SHA | `{source_sha}` |",
        f"| Package | `{PACKAGE}` |",
        f"| Contract version | `{version}` |",
        f"| Protobuf source SHA-256 | `{source_hash}` |",
        f"| Descriptor SHA-256 | `{descriptor_hash}` |",
        f"| Messages / fields / enums | {counts['messages']} / {counts['fields']} / "
        f"{counts['enums']} |",
        "",
        "## Services",
        "",
        "| Service | RPC count |",
        "| --- | ---: |",
    ]
    lines.extend(
        f"| `{service.name}` | {len(service.method)} |"
        for service, _service_index, _comments_by_path in service_records
    )
    lines.extend(["", "## RPCs", ""])
    for service, service_index, comments in service_records:
        lines.extend([f"### `{service.name}`", ""])
        for paragraph in _paragraph(comments.get((6, service_index))):
            lines.extend([paragraph, ""])
        lines.extend(
            [
                f"Method prefix: `/{PACKAGE}.{service.name}/`.",
                "",
                "| RPC | Purpose | Contract | Streaming |",
                "| --- | --- | --- | --- |",
            ]
        )
        for method_index, method in enumerate(service.method):
            lines.append(
                f"| `{method.name}` | "
                f"{_inline(comments.get((6, service_index, 2, method_index)))} | "
                f"{_type_link(method.input_type, message_links)} → "
                f"{_type_link(method.output_type, message_links)} | {_streaming(method)} |"
            )
        lines.append("")
    lines.extend(
        [
            "## Schema sources",
            "",
            "| File | Messages | Enums | Services |",
            "| --- | ---: | ---: | ---: |",
        ]
    )
    for file in files:
        name = Path(file.name).name
        lines.append(
            f"| [`{name}`](schema/{Path(name).stem}.md) | {len(file.message_type)} | "
            f"{len(file.enum_type)} | {len(file.service)} |"
        )
    lines.extend(
        [
            "",
            "The generated [schema reference](schema/index.md) contains every message, "
            "field, enum value, meaningful oneof, service, and RPC present in the descriptor. "
            "Missing service or RPC descriptions are reported for follow-up. "
            "Accepted-value rules that Protobuf cannot express are documented in the "
            "[validation and semantics guide](validation.md).",
            "",
        ]
    )
    return "\n".join(lines)


def render(source_mode: str = "release") -> dict[Path, str]:
    source_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    reference = source_sha if source_mode == "current" else f"v{CONTRACT_VERSION}"
    source_base = f"https://github.com/selcuko/exi-gateway/blob/{reference}"
    _descriptor, files = _load_descriptor()
    _report_service_comments(files)
    counts = _contract_counts(files)
    rendered = {
        SERVICES_OUTPUT: _services_page(files, counts, source_mode, source_sha, source_base),
        SCHEMA_OUTPUT / "index.md": _schema_index(files, counts),
    }
    rendered.update(
        {
            SCHEMA_OUTPUT / f"{Path(file.name).stem}.md": _schema_page(file, source_base)
            for file in files
        }
    )
    return rendered


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--list-outputs",
        action="store_true",
        help="print the generated page patterns this generator owns",
    )
    parser.add_argument("--source-mode", choices=("current", "release"), default="release")
    arguments = parser.parse_args()
    if arguments.list_outputs:
        print("\n".join(OUTPUT_PATTERNS))
        return 0
    write_pages(render(arguments.source_mode), OUTPUT_PATTERNS)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
