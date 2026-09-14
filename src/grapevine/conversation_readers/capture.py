"""Bounded private capture, separate from pure readers and publication authority.

No OpenCode initializer, migrations, HTTP, provider or Garden calls. A completed
SQLite backup is a derived consistent database, NOT an original DB/WAL byte copy.
Unknown tables and credential columns stay in that restricted artifact.
"""
from __future__ import annotations

import os
import sqlite3
import stat
import time
from collections.abc import Callable
from contextlib import closing
from pathlib import Path

from grapevine.canonical import canonical_json, sha256_bytes

from .core import MAX_ARTIFACT_BYTES, MAX_RECORDS, ReaderHold, ScopeBinding, decode, locator, obj
from .opencode import read_legacy_json_export, read_sqlite_export


def _regular(path: Path) -> os.stat_result:
    value = path.lstat()
    if not stat.S_ISREG(value.st_mode) or path.is_symlink():
        raise ReaderHold("capture-regular-file-required")
    return value


def _digest_file(path: Path, limit: int) -> dict:
    import hashlib

    digest = hashlib.sha256()
    length = 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            length += len(chunk)
            if length > limit:
                raise ReaderHold("capture-byte-budget")
            digest.update(chunk)
    return {"sha256": digest.hexdigest(), "bytes": length}


def _new_dir(path: Path) -> None:
    if path.exists() or path.is_symlink():
        raise ReaderHold("capture-destination-exists")
    path.mkdir(mode=0o700, parents=False)


def _write(path: Path, raw: bytes) -> dict:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    return {"sha256": sha256_bytes(raw), "bytes": len(raw)}


def _read_only(path: Path) -> sqlite3.Connection:
    # immutable=1 would ignore a real WAL. This connection uses SQLite locking.
    connection = sqlite3.connect(path.resolve().as_uri() + "?mode=ro&cache=private",
                                 uri=True, timeout=0.2, isolation_level=None)
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA trusted_schema=OFF")
    except sqlite3.Error:
        connection.close()
        raise
    return connection


def snapshot_sqlite(
    source: Path, output: Path, *, source_locator: str,
    max_bytes: int = 512 * 1024 * 1024, timeout_seconds: float = 30,
    progress: Callable[[int, int], None] | None = None,
) -> dict:
    """Pin a read transaction and back up its committed state, including WAL.

    The source is never opened writable. SQLite may maintain shared-memory read
    locks/index bookkeeping; this is not a zero-filesystem-metadata-write claim.
    A live writer can continue in WAL mode, but the bounded read transaction may
    delay checkpoint truncation. Qualification so far uses synthetic/copied input.
    On failure, retain the private incomplete destination and a failed receipt.
    """
    source_locator = locator(source_locator)
    if not 0 < timeout_seconds <= 120 or not 0 < max_bytes <= 1024 * 1024 * 1024:
        raise ReaderHold("capture-limit")
    original = _regular(source)
    if original.st_size > max_bytes:
        raise ReaderHold("capture-byte-budget")
    _new_dir(output)
    started = time.monotonic()
    receipt = {
        "schema": "opencode.sqlite-capture.v1", "complete": False,
        "sourceLocator": source_locator, "sourceOpenMode": "read-only",
        "captureTransformation": "sqlite-online-backup-pinned-read-v1",
        "originalPhysicalFilesCopied": False, "sourceDatabaseWrites": 0,
        "sharedMemoryBookkeepingMayOccur": True,
        "custodyAudience": "restricted-operator-only-including-auth",
        "publicationAuthority": False, "connectionsClosed": False,
        "sourceCompleteness": "supplied database state; omitted files/history not inferred",
        "sourceCutover": False,
    }
    target = output / "snapshot.sqlite3"
    try:
        _write(target, b"")

        def deadline() -> None:
            if time.monotonic() - started > timeout_seconds:
                raise ReaderHold("capture-deadline")

        def step(status: int, remaining: int, total: int) -> None:
            deadline()
            if total * receipt["pageSize"] > max_bytes:
                raise ReaderHold("capture-byte-budget")
            if status not in {sqlite3.SQLITE_OK, sqlite3.SQLITE_DONE,
                              sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                raise ReaderHold("capture-backup-refused")
            if progress:
                progress(remaining, total)

        with closing(_read_only(source)) as reader, closing(sqlite3.connect(target)) as writer:
            reader.set_progress_handler(
                lambda: int(time.monotonic() - started > timeout_seconds), 1000
            )
            reader.execute("BEGIN")
            reader.execute("SELECT count(*) FROM sqlite_schema").fetchone()  # establish snapshot
            receipt["journalMode"] = reader.execute("PRAGMA journal_mode").fetchone()[0]
            receipt["pageSize"] = reader.execute("PRAGMA page_size").fetchone()[0]
            receipt["pageCount"] = reader.execute("PRAGMA page_count").fetchone()[0]
            if receipt["pageSize"] * receipt["pageCount"] > max_bytes:
                raise ReaderHold("capture-byte-budget")
            reader.backup(writer, pages=16, progress=step, sleep=0.01)
            deadline()
            # Only the NEW destination is made standalone; source policy is untouched.
            writer.execute("PRAGMA journal_mode=DELETE").fetchone()
            writer.set_progress_handler(
                lambda: int(time.monotonic() - started > timeout_seconds), 1000
            )
            if writer.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                raise ReaderHold("capture-integrity-check")
            reader.rollback()
        current = _regular(source)
        if (current.st_dev, current.st_ino) != (original.st_dev, original.st_ino):
            raise ReaderHold("capture-source-path-replaced")
        receipt["snapshot"] = {"member": target.name, **_digest_file(target, max_bytes)}
        receipt["complete"] = True
    except (OSError, sqlite3.Error, ReaderHold) as error:
        receipt["error"] = error.code if isinstance(error, ReaderHold) else "capture-io-or-sqlite"
        raise ReaderHold(receipt["error"]) from error
    finally:
        receipt["connectionsClosed"] = True
        receipt["elapsedMs"] = round((time.monotonic() - started) * 1000)
        _write(output / "receipt.json", canonical_json(receipt) + b"\n")
    return receipt


def export_sqlite_snapshot(
    snapshot: Path, *, expected_sha256: str, binding: ScopeBinding,
    artifact_locator: str,
) -> tuple[bytes, dict]:
    """Selected legacy session/message/part rows from a hash-bound private snapshot.

    Unknown tables remain in the DB artifact. New session_message/session_share
    membership contracts explicitly HOLD until their exact source semantics are
    qualified; current deployed schema has these tables, so this exporter does
    not yet claim to cover that population. Row JSON is a labelled derived SQL
    value encoding; message/part.data strings remain byte-exact UTF-8 values.
    """
    scope, _ = binding.validated()
    artifact_locator = locator(artifact_locator)
    _regular(snapshot)
    if _digest_file(snapshot, 1024 * 1024 * 1024)["sha256"] != expected_sha256:
        raise ReaderHold("snapshot-hash-mismatch")
    session_id = scope["source"]["nativeId"]
    records = []
    with closing(_read_only(snapshot)) as connection:
        started = time.monotonic()
        connection.set_progress_handler(lambda: int(time.monotonic() - started > 30), 1000)
        connection.row_factory = sqlite3.Row
        connection.execute("BEGIN")
        tables = dict(connection.execute("SELECT name,type FROM sqlite_schema WHERE type IN "
                                         "('table','view')"))
        # 2026-09-14: the deployed schema carries session_message/session_share
        # as empty tables (measured: zero rows), so PRESENCE alone no longer
        # holds. The promise stands unchanged: any ROW is an unqualified
        # membership/sharing contract and refuses, witnessed inside this same
        # read transaction; a non-table object of either name stays a hold.
        for shared in ("session_message", "session_share"):
            if shared in tables:
                if tables[shared] != "table":
                    raise ReaderHold("sqlite-membership-or-sharing-contract-unqualified")
                (shared_rows,) = connection.execute(
                    f'SELECT count(*) FROM "{shared}"').fetchone()
                if shared_rows:
                    raise ReaderHold("sqlite-membership-or-sharing-contract-unqualified")
        required = {"session": {"id"}, "message": {"id", "session_id", "data"},
                    "part": {"id", "session_id", "message_id", "data"}}
        size = 0
        for table, columns in required.items():
            if tables.get(table) != "table":
                raise ReaderHold("sqlite-source-table-required")
            actual = {row[1] for row in connection.execute(f'PRAGMA table_info("{table}")')}
            if not columns <= actual:
                raise ReaderHold("sqlite-source-columns")
            key = "id" if table == "session" else "session_id"
            # Refuse large selected values before sqlite3 materializes a row into
            # Python. Bounds include unknown/auth columns, not merely visible text.
            sizes = "+".join('coalesce(length(CAST("' + name.replace('"', '""') +
                             '" AS BLOB)),0)' for name in sorted(actual))
            count, length, largest = connection.execute(
                f'SELECT count(*),coalesce(sum({sizes}),0),coalesce(max({sizes}),0) '
                f'FROM "{table}" WHERE "{key}"=?', (session_id,)
            ).fetchone()
            if (count + len(records) > MAX_RECORDS or length + size > MAX_ARTIFACT_BYTES
                    or largest > MAX_ARTIFACT_BYTES // 4):
                raise ReaderHold("selected-export-budget")
            # Explicit deterministic export order, NOT an asserted historical chronology.
            cursor = connection.execute(f'SELECT * FROM "{table}" WHERE "{key}"=? '
                                        'ORDER BY id COLLATE BINARY', (session_id,))
            for row in cursor:
                value = dict(row)
                try:
                    raw = canonical_json(value)
                except (TypeError, ValueError) as error:
                    raise ReaderHold("sqlite-row-value-encoding-unqualified") from error
                size += len(raw)
                if size > MAX_ARTIFACT_BYTES or len(records) >= MAX_RECORDS:
                    raise ReaderHold("selected-export-budget")
                records.append({"table": table, "locator": f"{table}/{len(records)}",
                                "recordJson": raw.decode()})
        connection.rollback()
    records.append({"table": "custody", "locator": "capture/source-database", "recordJson":
                    canonical_json({"snapshotSha256": expected_sha256,
                        "rowEncoding": "derived-sql-values-json-v1; exact data TEXT values",
                        "order": "table-order-then-id-binary-not-chronology"}).decode()})
    raw = canonical_json({"schema": "opencode.sqlite-export.v1",
                          "instance": scope["source"]["instance"],
                          "recordOrder": "retained-export-order", "records": records})
    archive = read_sqlite_export(raw, artifact_locator=artifact_locator, binding=binding)
    if _digest_file(snapshot, 1024 * 1024 * 1024)["sha256"] != expected_sha256:
        raise ReaderHold("snapshot-changed-during-export")
    return raw, archive


def capture_legacy_json(
    root: Path, selection: bytes, output: Path, *, binding: ScopeBinding,
    artifact_locator: str,
) -> tuple[bytes, dict]:
    """Read an explicit source file selection twice; retain every first-read byte.

    Supports actual OpenCode storage/session, message, part and older nested
    project layouts via exact selected paths, without running their migrations.
    Matching reads are NOT a writer fence or proof of a complete directory census.
    """
    scope, _ = binding.validated()
    selected = obj(decode(selection))
    if set(selected) != {"schema", "source", "records"} or selected["schema"] != \
            "opencode.json-file-selection.v1" or selected["source"] != scope["source"]:
        raise ReaderHold("json-file-selection-binding")
    rows = selected["records"]
    if not isinstance(rows, list) or not 0 < len(rows) <= MAX_RECORDS:
        raise ReaderHold("json-file-selection-budget")
    root = root.resolve(strict=True)
    if output.resolve().is_relative_to(root):
        raise ReaderHold("capture-output-inside-source")
    paths = []
    for row in rows:
        if set(obj(row)) != {"kind", "path"} or row["kind"] not in {
            "session", "message", "part", "message-deletion", "custody"
        }:
            raise ReaderHold("json-file-selection-row")
        relative = locator(row["path"])
        path = root / relative
        if path.resolve(strict=True) != path or not path.is_relative_to(root):
            raise ReaderHold("json-file-symlink-or-escape")
        _regular(path)
        paths.append(path)
    if len(set(paths)) != len(paths):
        raise ReaderHold("duplicate-json-file-selection")
    _new_dir(output)
    receipt = {"schema": "opencode.json-file-capture.v1", "complete": False,
               "selectionSha256": sha256_bytes(selection), "files": [], "sourceWrites": 0,
               "writerBoundary": "not-established", "directoryCompleteness": "not-asserted",
               "custodyAudience": "restricted-operator-only-including-auth"}
    try:
        records = []
        size = 0
        for index, (path, row) in enumerate(zip(paths, rows, strict=True)):
            with path.open("rb") as stream:
                raw = stream.read(MAX_ARTIFACT_BYTES + 1)
            size += len(raw)
            if size > MAX_ARTIFACT_BYTES:
                raise ReaderHold("selected-export-budget")
            member = f"source-{index:06}.json"
            proof = _write(output / member, raw)
            receipt["files"].append({"sourceLocator": row["path"], "member": member, **proof})
            try:
                record_json = raw.decode("utf-8")
            except UnicodeError as error:
                raise ReaderHold("source-json-utf8-required") from error
            records.append({"kind": row["kind"], "locator": row["path"],
                            "recordJson": record_json})
        _write(output / "selection.json", selection)
        for path, expected in zip(paths, receipt["files"], strict=True):
            _regular(path)
            if _digest_file(path, MAX_ARTIFACT_BYTES) != {
                "sha256": expected["sha256"], "bytes": expected["bytes"]
            }:
                raise ReaderHold("json-file-changed-between-reads")
        raw = canonical_json({"schema": "opencode.json-export.v1",
            "instance": scope["source"]["instance"],
            "recordOrder": "retained-export-order", "records": records})
        archive = read_legacy_json_export(raw, artifact_locator=artifact_locator, binding=binding)
        receipt["export"] = _write(output / "export.json", raw)
        receipt["complete"] = True
        return raw, archive
    except (OSError, ReaderHold) as error:
        receipt["error"] = error.code if isinstance(error, ReaderHold) else "json-file-io"
        raise ReaderHold(receipt["error"]) from error
    finally:
        receipt["filesClosed"] = True
        _write(output / "receipt.json", canonical_json(receipt) + b"\n")
