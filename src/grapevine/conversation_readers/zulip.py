"""Narrow upsert-only adapter for a retained, independently selected SourceEvent snapshot."""
from __future__ import annotations

from datetime import UTC, datetime, timedelta

from grapevine.canonical import canonical_json, sha256_bytes
from grapevine.events import SourceEvent

from .core import (
    MAX_ARTIFACT_BYTES,
    MAX_RECORDS,
    SCHEMA,
    ReaderHold,
    ScopeBinding,
    decode,
    entity_id,
    identity,
    obj,
    redact,
    source_ref,
)


def read_grapevine_snapshot(
    raw: bytes, *, artifact_locator: str, binding: ScopeBinding,
    selection: bytes, selection_locator: str,
) -> dict:
    """Produce the shared profile from actual Grapevine-normalized event JSONL.

    This first adapter accepts private-to-self, unedited message upserts only.
    Neither source participation nor the current audience is guessed from labels.
    The caller retains raw provider responses separately if it has captured them.
    """
    scope, proof = binding.validated(namespace="zulip")
    chosen = obj(decode(selection))
    if set(chosen) != {
        "schema", "realmId", "conversationNativeId", "graphId", "ownerPrincipal",
        "ownerZulipUserId", "messageIds",
    } or chosen["schema"] != "grapevine.conversation-selection.v1":
        raise ReaderHold("zulip-selection-shape")
    source = scope["source"]
    if (chosen["realmId"] != source["instance"]
            or chosen["conversationNativeId"] != source["nativeId"]
            or chosen["graphId"] != scope["graphId"]
            or chosen["ownerPrincipal"] != scope["ownerPrincipal"]):
        raise ReaderHold("zulip-selection-scope-mismatch")
    owner_id = chosen["ownerZulipUserId"]
    message_ids = chosen["messageIds"]
    if not isinstance(owner_id, int) or isinstance(owner_id, bool) or owner_id < 1:
        raise ReaderHold("zulip-owner-mapping-required")
    if (not isinstance(message_ids, list) or not message_ids or len(message_ids) > MAX_RECORDS
            or any(not isinstance(item, int) or isinstance(item, bool) or item < 1
                   for item in message_ids) or len(set(message_ids)) != len(message_ids)):
        raise ReaderHold("zulip-exact-message-selection-required")
    if not isinstance(raw, bytes) or len(raw) > MAX_ARTIFACT_BYTES:
        raise ReaderHold("source-byte-budget")
    lines = raw.splitlines(keepends=True)
    if len(lines) != len(message_ids):
        raise ReaderHold("zulip-selection-cardinality")
    selection_proof = source_ref(selection, selection_locator, selection, "selection")
    refs, messages = [], []
    for index, (line, expected_id) in enumerate(zip(lines, message_ids, strict=True)):
        try:
            event = SourceEvent.parse(obj(decode(line)))
        except (ValueError, TypeError, KeyError) as exc:
            raise ReaderHold("malformed-grapevine-source-event") from exc
        if event.realm_id != source["instance"] or event.graph_id != scope["graphId"]:
            raise ReaderHold("zulip-source-realm-or-graph-mismatch")
        if event.kind != "zulip.message.upsert":
            raise ReaderHold("zulip-edits-deletes-or-access-loss-unqualified")
        expected_event_id = "gv_" + sha256_bytes(canonical_json({
            "realm_id": event.realm_id, "native_cursor": event.native_cursor,
            "kind": event.kind, "payload": event.payload,
        }))
        if event.event_id != expected_event_id:
            raise ReaderHold("grapevine-source-event-identity-mismatch")
        message = obj(event.payload.get("message"))
        if message.get("id") != expected_id:
            raise ReaderHold("zulip-source-message-selection-mismatch")
        if (message.get("edit_history") or message.get("last_edit_timestamp") is not None
                or message.get("deleted") or message.get("accessLost")
                or message.get("availability") in ("unavailable", "access-lost")):
            raise ReaderHold("zulip-edits-deletes-or-access-loss-unqualified")
        recipients = message.get("display_recipient")
        if (message.get("type") != "private" or message.get("sender_id") != owner_id
                or not isinstance(recipients, list) or len(recipients) != 1
                or obj(recipients[0]).get("id") != owner_id):
            raise ReaderHold("zulip-shared-audience-unqualified")
        content = message.get("content")
        media_type = message.get("content_type")
        if not isinstance(content, str) or media_type not in (
            "text/plain", "text/markdown", "text/html"
        ):
            raise ReaderHold("zulip-source-content-type-unqualified")
        timestamp = message.get("timestamp")
        if not isinstance(timestamp, int) or isinstance(timestamp, bool) or timestamp < 0:
            raise ReaderHold("zulip-source-timestamp-required")
        try:
            occurred_at = (datetime(1970, 1, 1, tzinfo=UTC) + timedelta(
                seconds=timestamp
            )).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        except (ValueError, OverflowError) as exc:
            raise ReaderHold("zulip-source-timestamp-range") from exc
        # Hash the exact retained JSONL line, including its line ending. This is
        # normalized Grapevine testimony, explicitly NOT a raw HTTP-response hash.
        ref = source_ref(raw, artifact_locator, line, f"events/line/{index + 1}")
        refs.append(ref)
        message_source = identity(event.realm_id, str(expected_id), namespace="zulip")
        part_source = identity(
            event.realm_id, f"messages/{expected_id}/content", "record-locator", namespace="zulip"
        )
        sanitized, redactions = redact(content, "/payload/message/content")
        messages.append({
            "messageId": entity_id("message", message_source), "source": message_source,
            "sourceRef": ref, "state": "present", "deletionSourceRef": None,
            "role": "participant", "authorRef": None, "occurredAt": occurred_at, "replyTo": None,
            "parts": [{"partId": entity_id("part", part_source), "source": part_source,
                       "kind": "text" if media_type == "text/plain" else "unknown",
                       "mediaType": media_type, "content": sanitized,
                       "sourceRef": ref, "redactions": redactions}],
        })
    return {
        "schema": SCHEMA, "conversationId": entity_id("conversation", source),
        "parentConversationId": None, "ownerPrincipal": scope["ownerPrincipal"],
        "graphId": scope["graphId"],
        "audience": {"kind": "owner-only", "ownerPrincipal": scope["ownerPrincipal"],
                     "evidence": [proof, selection_proof]},
        "source": source, "revision": {"sourceRecords": [proof, selection_proof, *refs]},
        "title": None, "messages": messages,
        "completeness": {"status": "partial", "reason": "Selected upsert-only Grapevine "
                         "normalized event snapshot; raw provider responses, earlier edits, "
                         "access changes, attachment bytes and unseen messages not certified"},
    }
