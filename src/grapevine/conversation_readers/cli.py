"""Private operator entry point. No service, upload, import, or execution mode."""
from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path

from grapevine.canonical import canonical_json

from .capture import (
    _new_dir,
    _regular,
    _write,
    capture_legacy_json,
    export_sqlite_snapshot,
    snapshot_sqlite,
)
from .core import MAX_ARTIFACT_BYTES, ReaderHold, ScopeBinding, canonical_archive_bytes
from .reconcile import compare_observations


def _read(path: Path) -> bytes:
    _regular(path)
    with path.open("rb") as stream:
        raw = stream.read(MAX_ARTIFACT_BYTES + 1)
    if len(raw) > MAX_ARTIFACT_BYTES:
        raise ReaderHold("source-byte-budget")
    return raw


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    backup = commands.add_parser("sqlite-snapshot", help="restricted consistent DB custody")
    backup.add_argument("--source", type=Path, required=True)
    backup.add_argument("--source-locator", required=True)
    backup.add_argument("--max-bytes", type=int, default=512 * 1024 * 1024)
    backup.add_argument("--timeout-seconds", type=float, default=30)
    sql = commands.add_parser("sqlite-export", help="qualified legacy rows only; not all schemas")
    sql.add_argument("--snapshot", type=Path, required=True)
    sql.add_argument("--snapshot-sha256", required=True)
    legacy = commands.add_parser("legacy-json", help="exact selected copied JSON files")
    legacy.add_argument("--source-root", type=Path, required=True)
    legacy.add_argument("--selection", type=Path, required=True)
    overlap = commands.add_parser("compare", help="report overlap; never merge or infer deletion")
    overlap.add_argument("--left", type=Path, required=True)
    overlap.add_argument("--right", type=Path, required=True)
    for command in (backup, sql, legacy, overlap):
        command.add_argument("--output", type=Path, required=True,
                             help="new private directory; existing paths are never overwritten")
    for command in (sql, legacy):
        command.add_argument("--binding", type=Path, required=True)
        command.add_argument("--binding-locator", required=True)
        command.add_argument("--artifact-locator", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "sqlite-snapshot":
            receipt = snapshot_sqlite(args.source, args.output, source_locator=args.source_locator,
                max_bytes=args.max_bytes, timeout_seconds=args.timeout_seconds)
            files = {"snapshot.sqlite3": receipt["snapshot"]}
        elif args.command == "compare":
            report = compare_observations(_read(args.left), _read(args.right))
            _new_dir(args.output)
            files = {"overlap.json": _write(args.output / "overlap.json",
                                            canonical_json(report) + b"\n")}
        else:
            binding = ScopeBinding(_read(args.binding), args.binding_locator)
            binding.validated()
            if args.command == "sqlite-export":
                raw, archive = export_sqlite_snapshot(args.snapshot,
                    expected_sha256=args.snapshot_sha256, binding=binding,
                    artifact_locator=args.artifact_locator)
                _new_dir(args.output)
                files = {"export.json": _write(args.output / "export.json", raw)}
            else:
                raw, archive = capture_legacy_json(args.source_root, _read(args.selection),
                    args.output, binding=binding, artifact_locator=args.artifact_locator)
                files = {}
            files["binding.json"] = _write(args.output / "binding.json", binding.raw)
            files["archive.json"] = _write(args.output / "archive.json",
                                           canonical_archive_bytes(archive))
        summary = {"complete": True, "command": args.command, "files": files,
                   "networkCalls": 0, "nativeImports": 0, "publicationAuthority": False}
        _write(args.output / "operator-receipt.json", canonical_json(summary) + b"\n")
        print(json.dumps(summary))  # hashes/counts only, never source rows/authentication
        return 0
    except (OSError, sqlite3.Error, ReaderHold, KeyError, TypeError, ValueError) as error:
        print(json.dumps({"complete": False, "command": args.command,
                          "code": error.code if isinstance(error, ReaderHold)
                          else "capture-or-export-refused"}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
