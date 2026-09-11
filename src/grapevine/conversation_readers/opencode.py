from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from grapevine.canonical import canonical_json

from .core import (
    MAX_RECORDS,
    SCHEMA,
    ReaderHold,
    ScopeBinding,
    decode,
    entity_id,
    identity,
    locator,
    obj,
    redact,
    source_ref,
    text,
)


@dataclass(frozen=True)
class Record:
    table: str
    value: dict
    ref: dict


@dataclass(frozen=True)
class Boundary:
    """One source conversation, in explicit export order, without I/O or inference."""

    records: tuple[Record, ...]
    format: str


def _export(raw: bytes, artifact_locator: str, schema: str) -> tuple[dict, list[dict]]:
    value = obj(decode(raw))
    if value.get("schema") != schema:
        raise ReaderHold("unsupported-source-export")
    if set(value) != {"schema", "instance", "recordOrder", "records"}:
        raise ReaderHold("source-export-shape")
    text(value["instance"])
    locator(artifact_locator)
    if value["recordOrder"] != "retained-export-order":
        raise ReaderHold("source-order-not-explicit")
    records = value["records"]
    if not isinstance(records, list) or len(records) > MAX_RECORDS:
        raise ReaderHold("source-record-budget")
    if len({locator(obj(record).get("locator")) for record in records}) != len(records):
        raise ReaderHold("duplicate-source-locator")
    return value, records


def read_sqlite_export(raw: bytes, *, artifact_locator: str, binding: ScopeBinding) -> dict:
    """Decode a bounded JSON row export, never opening or migrating a live SQLite DB.

    Each recordJson is the exact retained UTF-8 JSON row. message/part.data retain
    their original serialized JSON strings. The exporter supplies selected row
    order; the reader does not invent chronology from timestamps.
    """
    export, rows = _export(raw, artifact_locator, "opencode.sqlite-export.v1")
    records = []
    for row in rows:
        if set(row) != {"table", "locator", "recordJson"}:
            raise ReaderHold("sqlite-export-row-shape")
        table = row["table"]
        if not isinstance(table, str) or table not in {
            "session", "message", "part", "message-deletion", "custody"
        }:
            raise ReaderHold("unsupported-sqlite-table")
        record_raw = row["recordJson"]
        if not isinstance(record_raw, str):
            raise ReaderHold("exact-record-json-required")
        record_raw = record_raw.encode("utf-8")
        value = obj(decode(record_raw))
        if table in {"message", "part"}:
            if not isinstance(value.get("data"), str):
                raise ReaderHold("sqlite-data-json-required")
            payload = obj(decode(value["data"].encode("utf-8")))
            for column, field in (("id", "id"), ("session_id", "sessionID")):
                actual = text(value.get(column))
                if field in payload and payload[field] != actual:
                    raise ReaderHold("sqlite-row-payload-identity-mismatch")
                payload[field] = actual
            if table == "part":
                message_id = text(value.get("message_id"))
                if "messageID" in payload and payload["messageID"] != message_id:
                    raise ReaderHold("sqlite-row-payload-identity-mismatch")
                payload["messageID"] = message_id
            # Column timestamps remain raw custody; no manufactured payload times.
            value = payload
        elif table == "session":
            value = dict(value)
            if "parent_id" in value:
                if "parentID" in value and value["parentID"] != value["parent_id"]:
                    raise ReaderHold("sqlite-parent-mismatch")
                value["parentID"] = value["parent_id"]
        records.append(Record(table, value, source_ref(
            raw, artifact_locator, record_raw, row["locator"]
        )))
    return _project(Boundary(tuple(records), "opencode.sqlite-export.v1"), export, binding)


def read_legacy_json_export(raw: bytes, *, artifact_locator: str, binding: ScopeBinding) -> dict:
    """Read retained v1 nested/v2 separate JSON records without OpenCode initialization.

    The exporter tags the record kind from its source layout and preserves each
    file's exact bytes as recordJson. All joins are checked against payload IDs;
    a filename, title, or graph mentioned in a tool never grants identity.
    """
    export, rows = _export(raw, artifact_locator, "opencode.json-export.v1")
    records = []
    for row in rows:
        if set(row) != {"kind", "locator", "recordJson"}:
            raise ReaderHold("json-export-row-shape")
        if not isinstance(row["kind"], str) or row["kind"] not in {
            "session", "message", "part", "message-deletion", "custody"
        }:
            raise ReaderHold("unsupported-json-record-kind")
        record_raw = row["recordJson"]
        if not isinstance(record_raw, str):
            raise ReaderHold("exact-record-json-required")
        record_raw = record_raw.encode("utf-8")
        records.append(Record(row["kind"], obj(decode(record_raw)), source_ref(
            raw, artifact_locator, record_raw, row["locator"]
        )))
    return _project(Boundary(tuple(records), "opencode.json-export.v1"), export, binding)


def _session_of(value: dict) -> str:
    top = value.get("sessionID")
    nested = obj(value.get("metadata", {})).get("sessionID")
    if top is not None and nested is not None and top != nested:
        raise ReaderHold("message-session-mismatch")
    return text(top if top is not None else nested)


def _occurred_at(value: dict) -> str | None:
    time = value.get("time", obj(value.get("metadata", {})).get("time", {}))
    stamp = obj(time).get("created")
    if stamp is None:
        return None
    if not isinstance(stamp, int) or isinstance(stamp, bool) or stamp < 0:
        raise ReaderHold("unsupported-source-timestamp")
    try:
        return (datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=stamp)).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")
    except (OverflowError, ValueError) as exc:
        raise ReaderHold("unsupported-source-timestamp") from exc


def _qualified_key(session_id: str, message_id: str, part_id: str | None = None) -> str:
    # OpenCode IDs are ordinarily global; explicitly qualify containers anyway.
    parts = [session_id, message_id] + ([] if part_id is None else [part_id])
    return canonical_json(parts).decode("utf-8")


def _part_content(value: dict) -> tuple[str, str, str]:
    """Source-neutral presentation; exact unprojected metadata stays in sourceRef."""
    kind = value.get("type")
    if not isinstance(kind, str):
        raise ReaderHold("source-part-type-required")
    if kind in {"text", "reasoning"}:
        return kind, "text/plain", value["text"]
    if kind in {"file", "source-url"}:
        content = {
            "uri": value.get("url"), "mediaType": value.get("mime", value.get("mediaType")),
            "name": value.get("filename", value.get("title")), "availability": "not-captured",
            "extensions": {key: item for key, item in value.items() if key not in {
                "id", "sessionID", "messageID", "type", "url", "mime", "mediaType",
                "filename", "title",
            }},
        }
        return (
            "attachment", "application/vnd.sophia.attachment+json", canonical_json(content).decode()
        )
    if kind in {"tool", "tool-invocation"}:
        legacy = kind == "tool-invocation"
        state = obj(value.get("toolInvocation" if legacy else "state", {}))
        native_state = state.get("state" if legacy else "status")
        if native_state is not None and not isinstance(native_state, str):
            raise ReaderHold("source-tool-state-type")
        normalized_state = (
            {"partial-call": "pending", "call": "running", "result": "completed"}.get(
                native_state, "unknown"
            ) if legacy else native_state if native_state in {
                "pending", "running", "completed", "error"
            } else "unknown"
        )
        known_state = {"state", "toolName", "toolCallId", "args", "result"} if legacy else {
            "status", "input", "output", "error"
        }
        content = {
            "toolName": state.get("toolName") if legacy else value.get("tool"),
            "callId": state.get("toolCallId") if legacy else value.get("callID"),
            "state": normalized_state,
            "input": state.get("args" if legacy else "input"),
            "output": state.get("result" if legacy else "output"),
            "error": None if legacy else state.get("error"),
            "extensions": {
                "sourceState": native_state,
                "sourcePart": {key: item for key, item in value.items() if key not in {
                    "id", "sessionID", "messageID", "type", "tool", "callID", "state",
                    "toolInvocation",
                }},
                "sourceStateFields": {key: item for key, item in state.items()
                                      if key not in known_state},
            },
        }
        for field in ("toolName", "callId"):
            if content[field] is not None and not isinstance(content[field], str):
                raise ReaderHold("source-tool-identity-type")
        return (
            "tool-activity", "application/vnd.sophia.tool-activity+json",
            canonical_json(content).decode(),
        )
    return "unknown", "application/vnd.opencode.part+json", canonical_json(value).decode()


def _require_available(value: dict) -> None:
    availability = value.get("availability")
    if availability is not None and not isinstance(availability, str):
        raise ReaderHold("source-availability-type")
    if availability in {"unavailable", "access-lost", "unknown"}:
        raise ReaderHold("source-unavailable-or-access-lost")
    if value.get("accessLost") or value.get("sourceAccessLost"):
        raise ReaderHold("source-unavailable-or-access-lost")
    kind = value.get("type")
    if isinstance(kind, str) and kind in {"text", "reasoning"} and not isinstance(
        value.get("text"), str
    ):
        raise ReaderHold("source-body-unavailable")


def _project(boundary: Boundary, export: dict, binding: ScopeBinding) -> dict:
    scope, proof = binding.validated()
    source = scope["source"]
    instance, session_id = source["instance"], source["nativeId"]
    if export["instance"] != instance:
        raise ReaderHold("source-instance-mismatch")
    sessions = [record for record in boundary.records if record.table == "session"]
    if len(sessions) != 1 or sessions[0].value.get("id") != session_id:
        raise ReaderHold("exact-conversation-required")
    session = sessions[0].value
    # An observed share is a hold even if the external binding says owner-only.
    if session.get("share") or session.get("share_url"):
        raise ReaderHold("source-sharing-needs-disposition")
    source_owner = session.get("owner_user_id")
    if source_owner is not None and source_owner != scope["ownerPrincipal"].split(":", 1)[1]:
        raise ReaderHold("source-owner-conflict")
    if session.get("time_deleted") is not None or session.get("deleted"):
        raise ReaderHold("conversation-deletion-needs-disposition")

    messages: dict[str, Record] = {}
    separate_parts: dict[str, list[Record]] = {}
    deletions: dict[str, Record] = {}
    ordered: list[str] = []
    for record in boundary.records:
        _require_available(record.value)
        if record.table in {"session", "custody"}:
            continue
        value = record.value
        if _session_of(value) != session_id:
            raise ReaderHold("foreign-conversation-record")
        native_id = text(value.get("id"))
        if record.table == "message":
            if native_id in messages:
                raise ReaderHold("duplicate-message-identity")
            messages[native_id] = record
            ordered.append(native_id)
        elif record.table == "part":
            separate_parts.setdefault(text(value.get("messageID")), []).append(record)
        else:
            if native_id in deletions:
                raise ReaderHold("duplicate-deletion-identity")
            if (value.get("entity") != "message"
                    or value.get("evidenceKind") != "explicit-source-message-delete"):
                raise ReaderHold("explicit-deletion-evidence-required")
            if (not isinstance(value.get("deletedAt"), int)
                    or isinstance(value["deletedAt"], bool) or value["deletedAt"] < 0):
                raise ReaderHold("explicit-deletion-evidence-required")
            deletions[native_id] = record
    if set(separate_parts) - set(messages):
        raise ReaderHold("orphan-source-part")
    ordered += [native_id for native_id in deletions if native_id not in messages]

    output = []
    for native_id in ordered:
        record = messages.get(native_id, deletions.get(native_id))
        assert record is not None
        value = record.value
        message_source = identity(instance, _qualified_key(session_id, native_id))
        deleted = native_id in deletions
        parts = []
        if not deleted:
            nested = value.get("parts")
            if nested is not None and (not isinstance(nested, list) or native_id in separate_parts):
                raise ReaderHold("ambiguous-part-layout")
            selected = (
                [(obj(part), record.ref, index) for index, part in enumerate(nested)]
                if nested is not None
                else [(part.value, part.ref, None) for part in separate_parts.get(native_id, [])]
            )
            seen = set()
            for part, ref, index in selected:
                _require_available(part)
                if "sessionID" in part and part["sessionID"] != session_id:
                    raise ReaderHold("foreign-conversation-part")
                if "messageID" in part and part["messageID"] != native_id:
                    raise ReaderHold("foreign-message-part")
                if "id" in part:
                    part_source = identity(instance, _qualified_key(
                        session_id, native_id, text(part["id"])
                    ))
                else:
                    if index is None:
                        raise ReaderHold("source-part-identity-required")
                    part_source = identity(
                        instance, _qualified_key(session_id, native_id) + f"#/parts/{index}",
                        "record-locator",
                    )
                part_id = entity_id("part", part_source)
                if part_id in seen:
                    raise ReaderHold("duplicate-part-identity")
                seen.add(part_id)
                sanitized, redactions = redact(part, "" if index is None else f"/parts/{index}")
                kind, media_type, content = _part_content(sanitized)
                parts.append({
                    "partId": part_id,
                    "source": part_source,
                    "kind": kind,
                    "mediaType": media_type,
                    "content": content,
                    "sourceRef": ref,
                    "redactions": redactions,
                })
        role = value.get("role", "unknown" if deleted else None)
        reply = value.get("parentID")
        if reply == native_id:
            raise ReaderHold("self-reply")
        output.append({
            "messageId": entity_id("message", message_source),
            "source": message_source,
            "sourceRef": record.ref,
            "state": "deleted" if deleted else "present",
            "deletionSourceRef": deletions[native_id].ref if deleted else None,
            "role": text(role),
            "authorRef": None,  # A role/model/auth header is not an authenticated participant.
            "occurredAt": _occurred_at(value),
            "replyTo": entity_id("message", identity(
                instance, _qualified_key(session_id, text(reply))
            )) if reply is not None else None,
            "parts": parts,
        })
    parent = session.get("parentID")
    if parent == session_id:
        raise ReaderHold("self-parent-conversation")
    title = session.get("title")
    if title is not None and not isinstance(title, str):
        raise ReaderHold("source-title-type")
    title, title_redactions = redact(title)
    # The v1 envelope has no title-redaction slot: don't hide a credential-shaped title.
    if title_redactions:
        raise ReaderHold("credential-bearing-title")
    return {
        "schema": SCHEMA,
        "conversationId": entity_id("conversation", source),
        "parentConversationId": entity_id("conversation", identity(instance, text(parent)))
        if parent is not None else None,
        "ownerPrincipal": scope["ownerPrincipal"],
        "graphId": scope["graphId"],
        "audience": {"kind": "owner-only", "ownerPrincipal": scope["ownerPrincipal"],
                     "evidence": [proof]},
        "source": source,
        "revision": {"sourceRecords": [proof, *[record.ref for record in boundary.records]]},
        "title": title,
        "messages": output,
        "completeness": {
            "status": "unknown",
            "reason": f"{boundary.format}; selected export only; omitted history, source access "
                      "loss and missing attachment bytes are not inferred; locator-derived "
                      "part identities describe positions, not cross-edit semantic identity",
        },
    }


def unsupported_flat_rdf(_: bytes, **__: Any) -> dict:
    raise ReaderHold("legacy-flat-rdf-lineage-and-reader-unqualified")
