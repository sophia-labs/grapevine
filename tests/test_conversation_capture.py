from __future__ import annotations

import json
import sqlite3
import time
from contextlib import closing

import pytest
from conversation_fixture import SECRET, scope, source_export

from grapevine.canonical import canonical_json, sha256_bytes
from grapevine.conversation_readers.capture import (
    capture_legacy_json,
    export_sqlite_snapshot,
    snapshot_sqlite,
)
from grapevine.conversation_readers.core import ReaderHold


def database(path, *, padding=False):
    writer = sqlite3.connect(path)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("PRAGMA wal_autocheckpoint=0")
    writer.executescript("""
        CREATE TABLE session(id TEXT PRIMARY KEY, title TEXT, parent_id TEXT,
                             mcp_auth TEXT, llm_auth TEXT, owner_user_id TEXT);
        CREATE TABLE message(id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER,
                             time_updated INTEGER, data TEXT);
        CREATE TABLE part(id TEXT PRIMARY KEY, session_id TEXT, message_id TEXT,
                          time_created INTEGER, time_updated INTEGER, data TEXT);
        CREATE TABLE future_rows(id INTEGER PRIMARY KEY, opaque BLOB);
    """)
    original = source_export()
    for record in original["records"]:
        table, value = record["table"], json.loads(record["recordJson"])
        if table == "session":
            value = {"id": value["id"], "title": value["title"],
                     "parent_id": value["parentID"], "mcp_auth": SECRET, "llm_auth": SECRET,
                     "owner_user_id": "alice"}
        columns = ",".join(value)
        writer.execute(f"INSERT INTO {table}({columns}) VALUES ({','.join('?' for _ in value)})",
                       tuple(value.values()))
    writer.execute("INSERT INTO future_rows VALUES(1, ?)", (b"\x00\xffunknown-source",))
    if padding:
        writer.executemany("INSERT INTO future_rows VALUES(?, ?)",
                           [(index, bytes([index % 256]) * 4096) for index in range(2, 202)])
    writer.commit()
    return writer


def capture_and_export(tmp_path):
    source = tmp_path / "source.db"
    with closing(database(source)):
        receipt = snapshot_sqlite(source, tmp_path / "capture", source_locator="copy/source.db")
    raw, archive = export_sqlite_snapshot(
        tmp_path / "capture/snapshot.sqlite3", expected_sha256=receipt["snapshot"]["sha256"],
        binding=scope(), artifact_locator="capture/selected-export.json",
    )
    return receipt, raw, archive


def test_committed_wal_is_captured_without_source_db_or_wal_mutation(tmp_path):
    source = tmp_path / "source.db"
    with closing(database(source)):
        before = [source.read_bytes(), source.with_name("source.db-wal").read_bytes()]
        receipt = snapshot_sqlite(source, tmp_path / "capture", source_locator="copy/source.db")
        assert before == [source.read_bytes(), source.with_name("source.db-wal").read_bytes()]
    assert receipt["complete"] and receipt["connectionsClosed"]
    assert receipt["journalMode"] == "wal" and not receipt["originalPhysicalFilesCopied"]
    assert (tmp_path / "capture").stat().st_mode & 0o777 == 0o700
    assert (tmp_path / "capture/snapshot.sqlite3").stat().st_mode & 0o777 == 0o600
    with closing(sqlite3.connect(tmp_path / "capture/snapshot.sqlite3")) as reopened:
        assert reopened.execute("SELECT count(*) FROM message").fetchone() == (2,)
        assert reopened.execute("SELECT opaque FROM future_rows").fetchone() == (
            b"\x00\xffunknown-source",)
        assert reopened.execute("SELECT mcp_auth FROM session").fetchone() == (SECRET,)
        assert reopened.execute("PRAGMA journal_mode").fetchone() == ("delete",)


def test_pinned_backup_does_not_mix_concurrent_wal_commit(tmp_path):
    source = tmp_path / "source.db"
    with closing(database(source, padding=True)) as writer:
        commits = []

        def update_after_first_pages(remaining, total):
            if commits:
                return
            assert remaining > 0 and total > 16
            writer.execute("UPDATE session SET title='new title'")
            stored = writer.execute("SELECT data FROM part WHERE id='p-text'").fetchone()[0]
            row = json.loads(stored)
            row["text"] = "new body"
            writer.execute("UPDATE part SET data=? WHERE id='p-text'",
                           (canonical_json(row).decode(),))
            writer.commit()
            commits.append(True)

        snapshot_sqlite(source, tmp_path / "capture", source_locator="synthetic/source.db",
                        progress=update_after_first_pages)
        assert commits == [True]
        assert writer.execute("SELECT title FROM session").fetchone() == ("new title",)
    with closing(sqlite3.connect(tmp_path / "capture/snapshot.sqlite3")) as reopened:
        assert reopened.execute("SELECT title FROM session").fetchone() == ("Same display label",)
        part = json.loads(reopened.execute("SELECT data FROM part WHERE id='p-text'").fetchone()[0])
        assert part["text"] == "Inspect café ☕"


def test_uncommitted_writer_state_is_not_captured(tmp_path):
    source = tmp_path / "source.db"
    with closing(database(source)) as writer:
        writer.execute("UPDATE session SET title='uncommitted'")
        snapshot_sqlite(source, tmp_path / "capture", source_locator="synthetic/source.db")
        writer.rollback()
    with closing(sqlite3.connect(tmp_path / "capture/snapshot.sqlite3")) as reopened:
        assert reopened.execute("SELECT title FROM session").fetchone() == ("Same display label",)


def test_capture_timeout_keeps_failure_and_closes_connections(tmp_path):
    source = tmp_path / "source.db"
    with closing(database(source, padding=True)) as writer:
        with pytest.raises(ReaderHold, match="capture-deadline"):
            snapshot_sqlite(source, tmp_path / "capture", source_locator="synthetic/source.db",
                            timeout_seconds=0.02, progress=lambda *_: time.sleep(0.03))
        writer.execute("UPDATE session SET title='still writable'")
        writer.commit()
    receipt = json.loads((tmp_path / "capture/receipt.json").read_bytes())
    assert not receipt["complete"] and receipt["connectionsClosed"]
    assert receipt["error"] == "capture-deadline"


@pytest.mark.parametrize("case", ["existing-output", "symlink", "page-budget", "malformed"])
def test_capture_fails_closed(tmp_path, case):
    source = tmp_path / "source.db"
    with closing(database(source, padding=True)):
        output = tmp_path / "capture"
        if case == "existing-output":
            output.mkdir()
        elif case == "symlink":
            link = tmp_path / "link.db"
            link.symlink_to(source)
            source = link
        elif case == "malformed":
            source = tmp_path / "bad.db"
            source.write_bytes(b"not a SQLite database")
        with pytest.raises(ReaderHold):
            snapshot_sqlite(source, output, source_locator="synthetic/source.db",
                            max_bytes=8192 if case == "page-budget" else 1024 * 1024)


def test_snapshot_export_uses_actual_reader_and_exact_data_values(tmp_path):
    receipt, raw, archive = capture_and_export(tmp_path)
    export = json.loads(raw)
    assert len(archive["messages"]) == 2
    assert sum(len(message["parts"]) for message in archive["messages"]) == 4
    assert SECRET not in canonical_json(archive).decode()
    originals = {json.loads(row["recordJson"])["id"]: json.loads(row["recordJson"])["data"]
                 for row in source_export()["records"] if row["table"] in {"message", "part"}}
    for row in export["records"]:
        if row["table"] in {"message", "part"}:
            parsed = json.loads(row["recordJson"])
            assert parsed["data"] == originals[parsed["id"]]
    assert receipt["snapshot"]["sha256"] in raw.decode()
    assert all(message["authorRef"] is None for message in archive["messages"])


def test_large_unprojected_column_is_refused_before_python_row_encoding(tmp_path, monkeypatch):
    from grapevine.conversation_readers import capture

    source = tmp_path / "source.db"
    with closing(database(source)) as writer:
        writer.execute("UPDATE session SET mcp_auth=?",
                       ("x" * (capture.MAX_ARTIFACT_BYTES // 4 + 1),))
        writer.commit()
        receipt = snapshot_sqlite(source, tmp_path / "capture",
                                  source_locator="synthetic/source.db")
    original = capture.canonical_json

    def no_large_python_row(value):
        if isinstance(value, dict) and len(value.get("mcp_auth", "")) > 1000:
            raise AssertionError("large row reached Python encoder")
        return original(value)

    monkeypatch.setattr(capture, "canonical_json", no_large_python_row)
    with pytest.raises(ReaderHold, match="selected-export-budget"):
        export_sqlite_snapshot(tmp_path / "capture/snapshot.sqlite3",
            expected_sha256=receipt["snapshot"]["sha256"], binding=scope(),
            artifact_locator="synthetic/export.json")


@pytest.mark.parametrize("case", ["wrong-hash", "owner", "share", "membership",
                                  "sharing-table", "sharing-view"])
def test_sqlite_export_rejects_unqualified_boundary(tmp_path, case):
    source = tmp_path / "source.db"
    with closing(database(source)) as writer:
        if case == "owner":
            writer.execute("UPDATE session SET owner_user_id='mallory'")
        elif case == "share":
            writer.execute("ALTER TABLE session ADD COLUMN share_url TEXT")
            writer.execute("UPDATE session SET share_url='https://example.invalid/shared'")
        elif case in {"membership", "sharing-table"}:
            # 2026-09-14: presence alone no longer holds; a ROW still does.
            table = "session_message" if case == "membership" else "session_share"
            writer.execute(f"CREATE TABLE {table}(id TEXT)")
            writer.execute(f"INSERT INTO {table} VALUES ('shared-row')")
        elif case == "sharing-view":
            writer.execute("CREATE VIEW session_share AS SELECT id FROM session")
        writer.commit()
        receipt = snapshot_sqlite(source, tmp_path / "capture",
                                  source_locator="synthetic/source.db")
    with pytest.raises(ReaderHold):
        export_sqlite_snapshot(tmp_path / "capture/snapshot.sqlite3",
            expected_sha256="0" * 64 if case == "wrong-hash" else receipt["snapshot"]["sha256"],
            binding=scope(), artifact_locator="synthetic/export.json")


def test_sqlite_export_accepts_present_but_empty_sharing_tables(tmp_path):
    """The deployed schema's exact shape: both tables exist with zero rows."""
    source = tmp_path / "source.db"
    with closing(database(source)) as writer:
        writer.execute("CREATE TABLE session_message(id TEXT)")
        writer.execute("CREATE TABLE session_share(id TEXT)")
        writer.commit()
        receipt = snapshot_sqlite(source, tmp_path / "capture",
                                  source_locator="synthetic/source.db")
    raw, archive = export_sqlite_snapshot(
        tmp_path / "capture/snapshot.sqlite3",
        expected_sha256=receipt["snapshot"]["sha256"],
        binding=scope(), artifact_locator="synthetic/export.json")
    assert archive["messages"], "empty-table schema must still export the session"


def legacy_files(root):
    root.mkdir()
    records = []
    for record in source_export(legacy=True)["records"]:
        value = json.loads(record["recordJson"])
        kind = record["kind"]
        if kind == "session":
            relative = f"storage/session/project1/{value['id']}.json"
        elif kind == "message":
            relative = f"storage/message/42/{value['id']}.json"
        else:
            relative = f"storage/part/{value['messageID']}/{value['id']}.json"
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes((json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode())
        records.append({"kind": kind, "path": relative})
    return canonical_json({"schema": "opencode.json-file-selection.v1",
                           "source": json.loads(scope().raw)["source"], "records": records})


def test_copied_legacy_layout_exact_bytes_and_reader_join(tmp_path):
    root = tmp_path / "input"
    selection = legacy_files(root)
    before = {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*.json")}
    raw, archive = capture_legacy_json(root, selection, tmp_path / "capture",
        binding=scope(), artifact_locator="capture/export.json")
    assert before == {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*.json")}
    for row in json.loads(raw)["records"]:
        assert row["recordJson"].encode() == before[row["locator"]]
    assert len(archive["messages"]) == 2 and SECRET not in canonical_json(archive).decode()
    receipt = json.loads((tmp_path / "capture/receipt.json").read_bytes())
    assert receipt["complete"] and receipt["writerBoundary"] == "not-established"
    for row in receipt["files"]:
        assert sha256_bytes((tmp_path / "capture" / row["member"]).read_bytes()) == row["sha256"]


def test_changed_legacy_copy_is_retained_but_not_accepted(tmp_path, monkeypatch):
    from grapevine.conversation_readers import capture

    root = tmp_path / "input"
    selection = legacy_files(root)
    original_digest = capture._digest_file
    changed = []

    def change_before_readback(path, limit):
        if not changed:
            path.write_bytes(b'{"id":"new observation"}')
            changed.append(True)
        return original_digest(path, limit)

    monkeypatch.setattr(capture, "_digest_file", change_before_readback)
    with pytest.raises(ReaderHold, match="changed-between-reads"):
        capture_legacy_json(root, selection, tmp_path / "capture", binding=scope(),
                            artifact_locator="capture/export.json")
    receipt = json.loads((tmp_path / "capture/receipt.json").read_bytes())
    assert not receipt["complete"] and receipt["filesClosed"]
    assert b"Same display label" in (tmp_path / "capture/source-000000.json").read_bytes()


def test_legacy_destination_cannot_write_inside_source(tmp_path):
    root = tmp_path / "input"
    selection = legacy_files(root)
    with pytest.raises(ReaderHold, match="capture-output-inside-source"):
        capture_legacy_json(root, selection, root / "capture", binding=scope(),
                            artifact_locator="capture/export.json")
    assert not (root / "capture").exists()


@pytest.mark.parametrize("case", ["duplicate", "foreign", "escape", "symlink"])
def test_legacy_selection_negative(tmp_path, case):
    root = tmp_path / "input"
    selection = json.loads(legacy_files(root))
    if case == "duplicate":
        selection["records"].append(selection["records"][0])
    elif case == "foreign":
        selection["source"]["instance"] = "another-source"
    elif case == "escape":
        selection["records"][0]["path"] = "../outside.json"
    else:
        target = root / selection["records"][0]["path"]
        link = root / "symlink.json"
        link.symlink_to(target)
        selection["records"][0]["path"] = "symlink.json"
    with pytest.raises(ReaderHold):
        capture_legacy_json(root, canonical_json(selection), tmp_path / "capture",
                            binding=scope(), artifact_locator="capture/export.json")
