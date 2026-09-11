"""Small synthetic exports; running this file invokes the actual readers.

No source database, private conversation, network or runtime is consulted.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from grapevine.canonical import canonical_json, sha256_bytes
from grapevine.conversation_readers import (
    ScopeBinding,
    canonical_archive_bytes,
    read_grapevine_snapshot,
    read_legacy_json_export,
    read_sqlite_export,
)
from grapevine.conversation_readers.core import identity
from grapevine.events import normalize_backfill_message

SECRET = "synthetic-credential-do-not-publish"


def scope(instance="fixture-cloud1-A", session_id="42", owner="user:alice", audience=None):
    value = {
        "schema": "sophia.conversation-source-binding.v1",
        "source": identity(instance, session_id),
        "ownerPrincipal": owner,
        "graphId": "synthetic-conversations",
        "audience": audience or {"kind": "owner-only", "ownerPrincipal": owner},
    }
    return ScopeBinding(canonical_json(value), "synthetic/binding.json")


def row(table, native_id, value, *, legacy=False):
    return {
        "kind" if legacy else "table": table,
        "locator": f"{table}/{native_id}.json",
        "recordJson": canonical_json(value).decode(),
    }


def source_export(*, legacy=False, instance="fixture-cloud1-A", edited=False):
    session = {
        "id": "42", "title": "Same display label", "parentID": "parent-41",
        "mcp_auth": {"mnemosyne": {"Authorization": SECRET, "X-User-ID": "mallory"}},
        "llm_auth": SECRET,
    }
    human = {"id": "m-user", "sessionID": "42", "role": "user",
             "time": {"created": 1789164000123}}
    assistant = {"id": "m-assistant", "sessionID": "42", "role": "assistant",
                 "parentID": "m-user", "modelID": "Same display label"}
    parts = [
        {"id": "p-text", "sessionID": "42", "messageID": "m-user", "type": "text",
         "text": "Edited café ☕" if edited else "Inspect café ☕", "futureMetadata": {"x": 1}},
        {"id": "p-call", "sessionID": "42", "messageID": "m-assistant", "type": "tool",
         "tool": "lookup", "callID": "call-1", "state": {"status": "running",
         "input": {"query": "test", "headers": {"Authorization": SECRET}}}},
        {"id": "p-result", "sessionID": "42", "messageID": "m-assistant", "type": "tool",
         "tool": "lookup", "callID": "call-1", "state": {"status": "completed",
         "input": {"query": "test"}, "output": "Found it", "time": {"start": 100, "end": 102},
         "attachments": [{"mime": "image/png", "url": "artifact:unfetched-image"}]}},
        {"id": "p-future", "sessionID": "42", "messageID": "m-assistant",
         "type": "future-source-part", "payload": {"ordered": [3, 1, 2], "x": False}},
    ]
    records = [row("session", "42", session, legacy=legacy)]
    for message in [human, assistant]:
        value = message if legacy else {
            "id": message["id"], "session_id": "42", "time_created": 123,
            "data": canonical_json(message).decode(),
        }
        records.append(row("message", message["id"], value, legacy=legacy))
    for part in parts:
        value = part if legacy else {
            "id": part["id"], "session_id": "42", "message_id": part["messageID"],
            "time_created": 456, "data": canonical_json(part).decode(),
        }
        records.append(row("part", part["id"], value, legacy=legacy))
    return {
        "schema": "opencode.json-export.v1" if legacy else "opencode.sqlite-export.v1",
        "instance": instance, "recordOrder": "retained-export-order", "records": records,
    }


def emit(output: Path):
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    files = {}
    binding = scope()
    outputs = {"binding.json": binding.raw}
    for name, legacy, edited in [("sqlite", False, False), ("json", True, False),
                                  ("sqlite-edit", False, True)]:
        raw = canonical_json(source_export(legacy=legacy, edited=edited))
        reader = read_legacy_json_export if legacy else read_sqlite_export
        archive = reader(raw, artifact_locator=f"synthetic/{name}-source.json", binding=binding)
        outputs[f"{name}-source.json"] = raw
        outputs[f"{name}-archive.json"] = canonical_archive_bytes(archive)
    for name, raw in outputs.items():
        path = output / name
        with path.open("xb") as stream:
            stream.write(raw)
        path.chmod(0o600)
        files[name] = {"sha256": sha256_bytes(raw), "bytes": len(raw)}
    receipt = {"schema": "conversation-reader-synthetic-fixture.v1", "files": files,
               "privateCorpusRead": False, "runtimeEffects": False}
    (output / "receipt.json").write_bytes(canonical_json(receipt) + b"\n")
    print(json.dumps({"directory": str(output), "files": files}))


def zulip_sources(realm="synthetic.zulip-A", content="<p>A preserved Zulip message.</p>"):
    binding_value = {
        "schema": "sophia.conversation-source-binding.v1",
        "source": identity(realm, "configured-thread-7", namespace="zulip"),
        "ownerPrincipal": "user:alice", "graphId": "synthetic-conversations",
        "audience": {"kind": "owner-only", "ownerPrincipal": "user:alice"},
    }
    binding = ScopeBinding(canonical_json(binding_value), "synthetic/zulip-binding.json")
    selection = canonical_json({
        "schema": "grapevine.conversation-selection.v1", "realmId": realm,
        "conversationNativeId": "configured-thread-7", "graphId": "synthetic-conversations",
        "ownerPrincipal": "user:alice", "ownerZulipUserId": 7, "messageIds": [42],
    })
    provider_message = {
        "id": 42, "type": "private", "sender_id": 7,
        "sender_full_name": "Same display label", "display_recipient": [{"id": 7}],
        "timestamp": 1789164000, "content": content, "content_type": "text/html",
    }
    event = normalize_backfill_message(
        provider_message, graph_id="synthetic-conversations", realm_id=realm,
        observed_at_ms=1789164000123,
    )
    raw = canonical_json(event.as_dict()) + b"\n"
    return raw, binding, selection, provider_message


def emit_zulip(output: Path):
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    files = {}
    for name, realm, content in [
        ("zulip", "synthetic.zulip-A", "<p>A preserved Zulip message.</p>"),
        ("zulip-other-realm", "synthetic.zulip-B", "<p>A preserved Zulip message.</p>"),
        ("zulip-revision", "synthetic.zulip-A", "<p>A newly observed version.</p>"),
    ]:
        raw, binding, selection, provider = zulip_sources(realm, content)
        archive = read_grapevine_snapshot(
            raw, artifact_locator=f"synthetic/{name}-events.jsonl", binding=binding,
            selection=selection, selection_locator=f"synthetic/{name}-selection.json",
        )
        for suffix, value in {
            "events.jsonl": raw, "binding.json": binding.raw, "selection.json": selection,
            "provider-message.json": canonical_json(provider),
            "archive.json": canonical_archive_bytes(archive),
        }.items():
            path = output / f"{name}-{suffix}"
            with path.open("xb") as stream:
                stream.write(value)
            path.chmod(0o600)
            files[path.name] = {"sha256": sha256_bytes(value), "bytes": len(value)}
    receipt = {"schema": "conversation-reader-synthetic-zulip-fixture.v1", "files": files,
               "liveRealmCalls": 0, "runtimeEffects": False}
    (output / "receipt.json").write_bytes(canonical_json(receipt) + b"\n")
    print(json.dumps({"directory": str(output), "files": files}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--zulip", action="store_true")
    args = parser.parse_args()
    (emit_zulip if args.zulip else emit)(args.output)
