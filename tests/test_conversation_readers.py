from __future__ import annotations

import copy
import json
import os
from pathlib import Path

import pytest
from conversation_fixture import SECRET, row, scope, source_export
from jsonschema import Draft202012Validator

from grapevine.canonical import canonical_json, sha256_bytes
from grapevine.conversation_readers import (
    ReaderHold,
    ScopeBinding,
    canonical_archive_bytes,
    read_legacy_json_export,
    read_sqlite_export,
    unsupported_flat_rdf,
)
from grapevine.conversation_readers.core import entity_id, identity


def read(value=None, binding=None, legacy=False):
    reader = read_legacy_json_export if legacy else read_sqlite_export
    return reader(canonical_json(value or source_export(legacy=legacy)),
                  artifact_locator="synthetic/export.json", binding=binding or scope())


def mutate_record(export, index, fn):
    record = export["records"][index]
    value = json.loads(record["recordJson"])
    fn(value)
    record["recordJson"] = canonical_json(value).decode()


def test_actual_reader_outputs_validate_against_shared_native_schema():
    schema_path = Path(os.environ["CONVERSATION_ARCHIVE_SCHEMA"])
    schema = json.loads(schema_path.read_bytes())
    for legacy in (False, True):
        result = read(legacy=legacy)
        Draft202012Validator(schema).validate(result)
        assert result["messages"][1]["occurredAt"] is None
        assert result["messages"][0]["occurredAt"] == "2026-09-11T22:00:00.123Z"
        assert result["parentConversationId"] == entity_id(
            "conversation", identity("fixture-cloud1-A", "parent-41")
        )


def test_sqlite_and_json_share_identity_but_not_custody_revision():
    sqlite, legacy = read(), read(legacy=True)
    assert sqlite["conversationId"] == legacy["conversationId"]
    for left, right in zip(sqlite["messages"], legacy["messages"], strict=True):
        assert left["messageId"] == right["messageId"]
        assert [p["partId"] for p in left["parts"]] == [p["partId"] for p in right["parts"]]
        assert [p["content"] for p in left["parts"]] == [p["content"] for p in right["parts"]]
    assert sqlite["revision"] != legacy["revision"]


def test_exact_record_hashes_replay_and_edit_identity():
    source = source_export()
    before = canonical_json(source)
    first, again = read(source), read(source)
    assert canonical_archive_bytes(first) == canonical_archive_bytes(again)
    assert canonical_json(source) == before
    edited = read(source_export(edited=True))
    assert first["conversationId"] == edited["conversationId"]
    assert first["messages"][0]["parts"][0]["partId"] == edited["messages"][0]["parts"][0]["partId"]
    assert first["revision"] != edited["revision"]
    assert canonical_archive_bytes(first) != canonical_archive_bytes(edited)
    for raw_row, ref in zip(source["records"], first["revision"]["sourceRecords"][1:], strict=True):
        assert ref["recordSha256"] == sha256_bytes(raw_row["recordJson"].encode())
        assert ref["artifactSha256"] == sha256_bytes(before)


def test_instance_namespace_and_identity_basis_isolate_same_native_ids():
    first = read()
    other = read(source_export(instance="fixture-cloud1-B"), scope(instance="fixture-cloud1-B"))
    assert first["conversationId"] != other["conversationId"]
    assert first["messages"][0]["messageId"] != other["messages"][0]["messageId"]
    native = identity("realm", "42")
    located = identity("realm", "42", "record-locator")
    zulip = {**native, "namespace": "zulip"}
    assert len({entity_id("message", item) for item in (native, located, zulip)}) == 3


def test_tools_unknown_parts_and_credential_exclusion():
    result = read()
    parts = result["messages"][1]["parts"]
    assert [part["kind"] for part in parts] == ["tool-activity", "tool-activity", "unknown"]
    assert result["messages"][0]["parts"][0]["content"] == "Inspect café ☕"
    assert result["messages"][0]["parts"][0]["mediaType"] == "text/plain"
    assert json.loads(parts[0]["content"])["state"] == "running"
    assert json.loads(parts[0]["content"])["output"] is None
    assert json.loads(parts[1]["content"])["output"] == "Found it"
    assert json.loads(parts[1]["content"])["extensions"]["sourceStateFields"]["attachments"]
    assert json.loads(parts[2]["content"])["payload"] == {"ordered": [3, 1, 2], "x": False}
    assert SECRET.encode() not in canonical_archive_bytes(result)
    assert parts[0]["redactions"][0]["sourceLocator"] == "/state/input/headers/Authorization"
    assert all(message["authorRef"] is None for message in result["messages"])
    assert b"agt:" not in canonical_archive_bytes(result)


@pytest.mark.parametrize("audience", [
    {"kind": "unknown", "ownerPrincipal": "user:alice"},
    {"kind": "graph-wide", "ownerPrincipal": "user:alice"},
    {"kind": "owner-only", "ownerPrincipal": "user:bob"},
])
def test_audience_holds(audience):
    with pytest.raises(ReaderHold, match="unresolved-or-shared-audience"):
        read(binding=scope(audience=audience))


def test_missing_scope_wrong_source_and_observed_owner_conflict():
    bad = json.loads(scope().raw)
    del bad["ownerPrincipal"]
    with pytest.raises(ReaderHold, match="scope-binding-shape"):
        read(binding=ScopeBinding(canonical_json(bad), "binding.json"))
    with pytest.raises(ReaderHold, match="source-instance-mismatch"):
        read(binding=scope(instance="wrong"))
    with pytest.raises(ReaderHold, match="exact-conversation-required"):
        read(binding=scope(session_id="another"))
    export = source_export()
    mutate_record(export, 0, lambda value: value.update(owner_user_id="bob"))
    with pytest.raises(ReaderHold, match="source-owner-conflict"):
        read(export)


def test_old_nested_parts_are_position_qualified_without_fabricated_native_ids():
    export = source_export(legacy=True)
    export["records"] = export["records"][:2]
    value = {"id": "m-user", "role": "user", "metadata": {"sessionID": "42"},
             "parts": [{"type": "text", "text": "A"},
                       {"type": "tool-invocation", "toolInvocation": {
                           "state": "partial-call", "toolCallId": "c", "args": {}}},
                       {"type": "source-url", "sourceId": "u", "url": "https://example.test"}]}
    export["records"][1] = row("message", "m-user", value, legacy=True)
    result = read(export, legacy=True)
    assert [part["source"]["identityBasis"] for part in result["messages"][0]["parts"]] == [
        "record-locator", "record-locator", "record-locator"
    ]
    assert result["messages"][0]["parts"][2]["kind"] == "attachment"
    assert result["messages"][0]["occurredAt"] is None


def test_delete_has_evidence_no_body_and_originals_stay_in_source_revision():
    export = source_export()
    export["records"].append(row("message-deletion", "m-user", {
        "id": "m-user", "sessionID": "42", "entity": "message",
        "evidenceKind": "explicit-source-message-delete", "deletedAt": 1789164999000,
    }))
    result = read(export)
    message = result["messages"][0]
    assert message["state"] == "deleted" and not message["parts"]
    assert message["deletionSourceRef"] == result["revision"]["sourceRecords"][-1]
    assert len(result["revision"]["sourceRecords"]) == len(export["records"]) + 1
    partial = source_export()
    partial["records"] = partial["records"][:2]
    remaining = read(partial)
    assert remaining["messages"][0]["state"] == "present"
    assert len(remaining["messages"]) == 1
    assert remaining["completeness"]["status"] == "unknown"


@pytest.mark.parametrize("field,value", [
    ("availability", "access-lost"), ("availability", "unavailable"), ("accessLost", True),
])
def test_access_loss_and_unavailable_hold(field, value):
    export = source_export(legacy=True)
    mutate_record(export, 3, lambda part: part.update({field: value}))
    with pytest.raises(ReaderHold, match="source-unavailable-or-access-lost"):
        read(export, legacy=True)


def test_duplicate_foreign_orphan_and_malformed_records_refuse_without_silent_skips():
    duplicate = source_export()
    record = copy.deepcopy(duplicate["records"][1])
    record["locator"] = "another-message.json"
    duplicate["records"].append(record)
    with pytest.raises(ReaderHold, match="duplicate-message-identity"):
        read(duplicate)
    foreign = source_export()
    mutate_record(foreign, 3, lambda value: value.update(message_id="wrong"))
    with pytest.raises(ReaderHold, match="sqlite-row-payload-identity-mismatch"):
        read(foreign)
    orphan = source_export()
    orphan["records"] = [record for record in orphan["records"] if record["table"] != "message"]
    with pytest.raises(ReaderHold, match="orphan-source-part"):
        read(orphan)
    malformed = source_export()
    malformed["records"][2]["recordJson"] = '{"secret":"' + SECRET
    with pytest.raises(ReaderHold) as error:
        read(malformed)
    assert str(error.value) == "malformed-source-json" and SECRET not in str(error.value)


def test_raw_json_duplicates_and_budget_refuse():
    with pytest.raises(ReaderHold, match="duplicate-json-key"):
        read_sqlite_export(b'{"schema":1,"schema":2}', artifact_locator="x", binding=scope())
    with pytest.raises(ReaderHold, match="source-byte-budget"):
        read_sqlite_export(b" " * (16 * 1024 * 1024 + 1), artifact_locator="x", binding=scope())
    with pytest.raises(ReaderHold, match="source-order-not-explicit"):
        read({**source_export(), "recordOrder": "guess-from-title"})


def test_unknown_flat_rdf_is_explicit_hold():
    with pytest.raises(ReaderHold, match="legacy-flat-rdf-lineage-and-reader-unqualified"):
        unsupported_flat_rdf(b"synthetic RDF, not a source population claim")


def test_readers_have_no_filesystem_network_database_or_runtime_effect(monkeypatch):
    import builtins
    import socket
    import sqlite3

    def prohibited(*args, **kwargs):
        raise AssertionError("reader attempted an effect")

    monkeypatch.setattr(builtins, "open", prohibited)
    monkeypatch.setattr(socket, "socket", prohibited)
    monkeypatch.setattr(sqlite3, "connect", prohibited)
    assert read()["messages"]
    assert read(legacy=True)["messages"]
