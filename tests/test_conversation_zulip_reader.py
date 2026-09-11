from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from conversation_fixture import zulip_sources
from jsonschema import Draft202012Validator

from grapevine.canonical import canonical_json, sha256_bytes
from grapevine.conversation_readers import ReaderHold, read_grapevine_snapshot
from grapevine.events import normalize_backfill_message


def read(raw=None, binding=None, selection=None):
    initial, scope, chosen, _ = zulip_sources()
    return read_grapevine_snapshot(
        initial if raw is None else raw, artifact_locator="synthetic/zulip-events.jsonl",
        binding=binding or scope, selection=selection or chosen,
        selection_locator="synthetic/zulip-selection.json",
    )


def test_existing_grapevine_normalizer_to_shared_schema_and_exact_normalized_record_hash():
    raw, _, _, provider = zulip_sources()
    archive = read()
    schema = json.loads(Path(os.environ["CONVERSATION_ARCHIVE_SCHEMA"]).read_bytes())
    Draft202012Validator(schema).validate(archive)
    message = archive["messages"][0]
    assert message["source"]["namespace"] == "zulip"
    assert message["source"]["nativeId"] == "42"
    assert message["sourceRef"]["recordSha256"] == sha256_bytes(raw)
    assert message["sourceRef"]["recordSha256"] != sha256_bytes(canonical_json(provider))
    assert message["authorRef"] is None and archive["title"] is None
    assert message["parts"][0]["content"] == provider["content"]
    assert message["parts"][0]["mediaType"] == "text/html"
    assert message["parts"][0]["kind"] == "unknown"  # Inert HTML; no renderer is certified.


def test_exact_realm_and_source_revision_ids():
    first = read()
    raw, binding, selection, _ = zulip_sources(realm="synthetic.zulip-B")
    other = read(raw, binding, selection)
    assert first["conversationId"] != other["conversationId"]
    assert first["messages"][0]["messageId"] != other["messages"][0]["messageId"]
    raw, binding, selection, _ = zulip_sources(content="<p>New observation.</p>")
    revised = read(raw, binding, selection)
    assert first["conversationId"] == revised["conversationId"]
    assert first["messages"][0]["messageId"] == revised["messages"][0]["messageId"]
    assert first["revision"] != revised["revision"]


@pytest.mark.parametrize("mutation", [
    {"last_edit_timestamp": 1789164010}, {"accessLost": True},
    {"availability": "unavailable"}, {"type": "stream"},
    {"display_recipient": [{"id": 7}, {"id": 8}]},
])
def test_unrepresented_edits_unavailable_and_mixed_audience_hold(mutation):
    _, _, _, provider = zulip_sources()
    provider.update(mutation)
    event = normalize_backfill_message(provider, graph_id="synthetic-conversations",
                                      realm_id="synthetic.zulip-A", observed_at_ms=1789164000123)
    with pytest.raises(ReaderHold):
        read(canonical_json(event.as_dict()) + b"\n")


def test_scope_missing_source_and_forged_event_hold():
    raw, binding, selected, _ = zulip_sources()
    choice = json.loads(selected)
    choice["ownerPrincipal"] = "user:bob"
    with pytest.raises(ReaderHold, match="zulip-selection-scope-mismatch"):
        read(raw, binding, canonical_json(choice))
    with pytest.raises(ReaderHold, match="zulip-selection-cardinality"):
        read(b"")
    forged = json.loads(raw)
    forged["payload"]["message"]["content"] = "Changed without changing event identity"
    with pytest.raises(ReaderHold, match="grapevine-source-event-identity-mismatch"):
        read(canonical_json(forged) + b"\n")
