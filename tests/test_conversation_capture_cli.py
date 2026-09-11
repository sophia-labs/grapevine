from __future__ import annotations

import json
import subprocess
import sys
from contextlib import closing

import pytest
from conversation_fixture import SECRET, scope, source_export
from test_conversation_capture import database, legacy_files

from grapevine.canonical import canonical_json
from grapevine.conversation_readers import (
    canonical_archive_bytes,
    read_legacy_json_export,
    read_sqlite_export,
)
from grapevine.conversation_readers.core import ReaderHold
from grapevine.conversation_readers.reconcile import compare_observations


def archive(*, legacy=False, edited=False, instance="fixture-cloud1-A"):
    reader = read_legacy_json_export if legacy else read_sqlite_export
    return reader(canonical_json(source_export(legacy=legacy, edited=edited, instance=instance)),
        artifact_locator="json/export.json" if legacy else "sqlite/export.json",
        binding=scope(instance=instance))


def test_overlap_is_source_qualified_and_not_a_merge():
    a, b = canonical_archive_bytes(archive()), canonical_archive_bytes(archive(legacy=True))
    result = compare_observations(a, b)
    assert len(result["overlaps"]) == 2
    assert {row["disposition"] for row in result["overlaps"]} == {
        "same-visible-content-distinct-custody"}
    assert not result["sourceRecordsEqual"] and not result["automaticMerge"]
    assert not result["absenceMeansDeletion"] and not result["authorOrAgentSynthesis"]


def test_changed_text_and_absence_are_retained_observations():
    a, b = archive(), archive(edited=True)
    report = compare_observations(canonical_archive_bytes(a), canonical_archive_bytes(b))
    assert "different-observations-retain-both" in {
        row["disposition"] for row in report["overlaps"]}
    b["messages"].pop()
    report = compare_observations(canonical_archive_bytes(a), canonical_archive_bytes(b))
    assert len(report["observedOnlyLeft"]) == 1 and not report["absenceMeansDeletion"]


@pytest.mark.parametrize("case", ["realm", "owner", "graph", "duplicate", "forged-id"])
def test_overlap_refuses_guessing_identity(case):
    a, b = archive(), archive(instance="different-realm" if case == "realm" else "fixture-cloud1-A")
    if case == "owner":
        b["ownerPrincipal"] = "user:mallory"
        b["audience"]["ownerPrincipal"] = "user:mallory"
    elif case == "graph":
        b["graphId"] = "guessed-from-title"
    elif case == "duplicate":
        b["messages"].append(b["messages"][0])
    elif case == "forged-id":
        b["conversationId"] = "forged"
    with pytest.raises(ReaderHold):
        compare_observations(canonical_archive_bytes(a), canonical_archive_bytes(b))


def invoke(*args):
    command = [sys.executable, "-m", "grapevine.conversation_readers.cli", *map(str, args)]
    result = subprocess.run(command,
                            capture_output=True, text=True, timeout=15)
    assert SECRET not in result.stdout + result.stderr
    return result, json.loads(result.stdout)


def test_actual_cli_sqlite_capture_export_and_no_overwrite(tmp_path):
    source = tmp_path / "source.db"
    with closing(database(source)):
        result, proof = invoke("sqlite-snapshot", "--source", source,
            "--source-locator", "synthetic/source.db", "--output", tmp_path / "capture")
    assert result.returncode == 0 and proof["complete"]
    binding = tmp_path / "binding.json"
    binding.write_bytes(scope().raw)
    arguments = ["sqlite-export", "--snapshot", tmp_path / "capture/snapshot.sqlite3",
        "--snapshot-sha256", proof["files"]["snapshot.sqlite3"]["sha256"],
        "--binding", binding, "--binding-locator", "synthetic/binding.json",
        "--artifact-locator", "synthetic/captured-export.json", "--output", tmp_path / "export"]
    result, proof = invoke(*arguments)
    assert result.returncode == 0 and not proof["publicationAuthority"]
    original = (tmp_path / "export/archive.json").read_bytes()
    assert b"Inspect caf" in original and SECRET.encode() not in original
    result, proof = invoke(*arguments)
    assert result.returncode == 2 and proof["code"] == "capture-destination-exists"
    assert (tmp_path / "export/archive.json").read_bytes() == original


def test_actual_cli_legacy_copy_and_overlap_report(tmp_path):
    source = tmp_path / "input"
    selection = tmp_path / "selection.json"
    selection.write_bytes(legacy_files(source))
    binding = tmp_path / "binding.json"
    binding.write_bytes(scope().raw)
    result, proof = invoke("legacy-json", "--source-root", source, "--selection", selection,
        "--binding", binding, "--binding-locator", "synthetic/binding.json",
        "--artifact-locator", "synthetic/captured-json-export.json", "--output", tmp_path / "copy")
    assert result.returncode == 0 and proof["complete"]
    result, proof = invoke("compare", "--left", tmp_path / "copy/archive.json",
        "--right", tmp_path / "copy/archive.json", "--output", tmp_path / "comparison")
    assert result.returncode == 0 and proof["complete"]
    report = json.loads((tmp_path / "comparison/overlap.json").read_bytes())
    assert not report["automaticMerge"] and report["sourceRecordsEqual"]
