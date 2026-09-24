"""Pure Demi letter codec and a derived view of retained Zulip source events.

Nothing here sends, acknowledges, authorizes a seat, or launches a runtime.
Callers must first restrict source events to the reader's authorized targets.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from typing import Any

from .canonical import canonical_json, milliseconds_to_rfc3339, sha256_bytes
from .events import SourceEvent

ENVELOPE_SCHEMA = "sophia.demi.correspondence.v1"
PROJECTION_DEFINITION = "urn:sophia:grapevine:projection:demi_correspondence_v1"
HEADER = "Demi correspondence · v1\n\n"
TRAILER = "\n\n```demi-correspondence-v1\n"
MAX_ENCODED_BYTES = 65_536  # Local resource bound; not the server's advertised maximum.
_TOKEN = re.compile(r"^[^\s\x00-\x1f\x7f]{1,256}$")
_SHA = re.compile(r"^[0-9a-f]{64}$")
_REQUIRED = frozenset(
    {"schema", "namespace", "epoch", "messageId", "conversationId", "kind",
     "fromSeat", "toSeat", "body"}
)


def _validate(value: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError("correspondence envelope must be an object")
    if not _REQUIRED.issubset(value) or set(value) - _REQUIRED - {
        "replyTo", "recipientZulipUserId"
    }:
        raise ValueError("correspondence envelope has missing or unknown fields")
    if value["schema"] != ENVELOPE_SCHEMA:
        raise ValueError("unsupported correspondence schema")
    for key in ("namespace", "epoch", "messageId", "conversationId", "fromSeat", "toSeat"):
        if not isinstance(value[key], str) or not _TOKEN.fullmatch(value[key]):
            raise ValueError(f"invalid correspondence {key}")
    if value["kind"] not in ("request", "reply", "receipt"):
        raise ValueError("unsupported correspondence kind")
    body = value["body"]
    if not isinstance(body, str) or "\x00" in body:
        raise ValueError("correspondence body must be NUL-free text")
    try:
        if len(body.encode("utf-8")) > MAX_ENCODED_BYTES:
            raise ValueError("correspondence body exceeds local bound")
    except UnicodeError as error:
        raise ValueError("correspondence body is not UTF-8 text") from error
    if "recipientZulipUserId" in value and not _user_id(value["recipientZulipUserId"]):
        raise ValueError("recipientZulipUserId must be a positive integer")
    target = value.get("replyTo")
    if value["kind"] == "request":
        if target is not None or "replyTo" in value:
            raise ValueError("a request cannot carry replyTo")
    else:
        if not isinstance(target, Mapping) or set(target) != {
            "namespace", "epoch", "messageId", "sha256"
        }:
            raise ValueError("reply/receipt requires an exact scoped target and digest")
        for key in ("namespace", "epoch", "messageId"):
            if not isinstance(target[key], str) or not _TOKEN.fullmatch(target[key]):
                raise ValueError(f"invalid replyTo {key}")
        if not isinstance(target["sha256"], str) or not _SHA.fullmatch(target["sha256"]):
            raise ValueError("replyTo sha256 is invalid")
        if _key(value) == _key(target):
            raise ValueError("a letter cannot answer or receipt itself")
    # Return a detached JSON value, not caller-owned nested mappings.
    try:
        return json.loads(canonical_json(value))
    except (TypeError, UnicodeError) as error:
        raise ValueError("envelope is not canonical JSON text") from error


def envelope_digest(envelope: Mapping[str, Any]) -> str:
    """Digest the whole canonical envelope, including exact Markdown body bytes."""
    return sha256_bytes(canonical_json(_validate(envelope)))


def encode_envelope(envelope: Mapping[str, Any]) -> str:
    value = _validate(envelope)
    body = value.pop("body")
    value["bodySha256"] = sha256_bytes(body.encode("utf-8"))
    content = HEADER + body + TRAILER + canonical_json(value).decode("utf-8") + "\n```"
    if len(content.encode("utf-8")) > MAX_ENCODED_BYTES:
        raise ValueError("encoded correspondence exceeds local bound")
    return content


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate correspondence JSON key")
        result[key] = value
    return result


def decode_envelope(content: str) -> dict[str, Any] | None:
    """Return None for ordinary text; malformed recognized v1 text raises ValueError."""
    if not isinstance(content, str):
        raise ValueError("correspondence content must be text")
    if not content.startswith(HEADER):
        return None
    try:
        if len(content.encode("utf-8")) > MAX_ENCODED_BYTES:
            raise ValueError("encoded correspondence exceeds local bound")
        body, metadata = content[len(HEADER):].rsplit(TRAILER, 1)
        if not metadata.endswith("\n```"):
            raise ValueError("correspondence metadata trailer is incomplete")
        value = json.loads(metadata[:-4], object_pairs_hook=_unique_object)
        if not isinstance(value, dict) or "body" in value:
            raise ValueError("correspondence metadata must be an object without body")
        digest = value.pop("bodySha256", None)
        if digest != sha256_bytes(body.encode("utf-8")):
            raise ValueError("correspondence body digest mismatch")
        value["body"] = body
        return _validate(value)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ValueError("correspondence metadata is not valid UTF-8 JSON") from error


def is_correspondence_content(content: Any) -> bool:
    """Recognize even malformed/future letter framing for the no-runtime boundary."""
    return isinstance(content, str) and (
        content.startswith("Demi correspondence · ") or "```demi-correspondence" in content
    )


def _key(value: Mapping[str, Any]) -> tuple[str, str, str]:
    return (value["namespace"], value["epoch"], value["messageId"])


def _user_id(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _event_order(event: SourceEvent) -> tuple[Any, ...]:
    at = event.subject_at_ms
    if event.kind == "zulip.message.upsert":
        last_edit = event.payload.get("message", {}).get("last_edit_timestamp")
        if _user_id(last_edit):
            at = max(at, last_edit * 1000)
    rank = {"zulip.message.upsert": 0, "zulip.message.update": 1,
            "zulip.message.delete": 2}.get(event.kind, 0)
    return (at, rank, event.witness, event.seq, event.event_id)


def project_correspondence(
    events: Iterable[SourceEvent], *, source_snapshot: str
) -> list[dict[str, Any]]:
    """Rebuild testimony without mutating its ledger or interpreting it as a command.

    Same ID/digest repeats collapse logically. Different envelopes sharing an ID
    conflict, including edits: no winning body is selected. Unknown/malformed
    chatter stays in the source ledger, outside this derived correspondence view.
    """
    ordered = sorted(events, key=_event_order)
    if not isinstance(source_snapshot, str) or not source_snapshot.startswith("urn:"):
        raise ValueError("correspondence requires its source snapshot URN")
    if not ordered:
        return []
    if len({(event.graph_id, event.realm_id) for event in ordered}) != 1:
        raise ValueError("correspondence cannot merge graph or realm scopes")
    graph_id, realm_id = ordered[0].graph_id, ordered[0].realm_id
    # Native messages track lifecycle and attribution; letters track immutable variants.
    messages: dict[int, dict[str, Any]] = {}
    letters: dict[tuple[str, str, str], dict[str, Any]] = {}

    def observe(message: dict[str, Any], content: Any, event: SourceEvent, *, edited: bool):
        if not isinstance(content, str):
            return
        try:
            envelope = decode_envelope(content)
        except ValueError:
            return  # Source event is retained; it is not a malformed trusted command.
        if envelope is None:
            return
        key = _key(envelope)
        digest = envelope_digest(envelope)
        letter = letters.setdefault(key, {"versions": {}, "message_ids": set()})
        version = letter["versions"].setdefault(
            digest, {"envelope": envelope, "observations": []}
        )
        observation = {
            "event_id": event.event_id,
            "source_ref": event.source_ref,
            "zulip_message_id": message["message_id"],
            "sender_user_id": message.get("sender_user_id"),
            "editor_user_id": message.get("editor_user_id"),
            "stream_id": message.get("stream_id"),
            "topic": message.get("topic"),
            "message_type": message.get("message_type"),
            "recipient_user_ids": message.get("recipient_user_ids", []),
            "edited_source": edited,
        }
        if observation not in version["observations"]:
            version["observations"].append(observation)
        letter["message_ids"].add(message["message_id"])
        message["letters"].add(key)

    for event in ordered:
        if event.kind == "zulip.message.upsert":
            raw = event.payload["message"]
            message_id = raw["id"]
        elif event.kind in ("zulip.message.update", "zulip.message.delete"):
            message_id = event.payload["message_id"]
            raw = None
        else:
            continue
        message = messages.setdefault(message_id, {
            "message_id": message_id, "letters": set(), "event_ids": set(),
            "lifecycle_status": "source-incomplete", "last_at_ms": event.subject_at_ms,
        })
        message["event_ids"].add(event.event_id)
        message["last_at_ms"] = max(message["last_at_ms"], _event_order(event)[0])
        if raw is not None:
            recipients = raw.get("display_recipient")
            message.update({
                "sender_user_id": raw.get("sender_id") if _user_id(raw.get("sender_id")) else None,
                "stream_id": raw.get("stream_id"), "topic": raw.get("subject"),
                "message_type": raw.get("type"),
                "recipient_user_ids": sorted({r["id"] for r in recipients
                    if isinstance(r, Mapping) and _user_id(r.get("id"))})
                    if isinstance(recipients, list) else [],
            })
            # A later backfill cannot resurrect an observed deletion.
            if message["lifecycle_status"] != "deleted":
                message["lifecycle_status"] = "active"
            if raw.get("content_type") == "text/x-markdown":
                observe(message, raw.get("content"), event,
                        edited=bool(raw.get("last_edit_timestamp") or raw.get("edit_history")))
        elif event.kind == "zulip.message.delete":
            message["lifecycle_status"] = "deleted"
        else:
            patch = event.payload["patch"]
            message["editor_user_id"] = patch.get("user_id")
            # orig_content is testimony about a prior version, not a new authenticated send.
            observe(message, patch.get("orig_content"), event, edited=True)
            if "stream_id" in patch:
                message["stream_id"] = patch["stream_id"]
            if "subject" in patch:
                message["topic"] = patch["subject"]
            if "content" in patch:
                observe(message, patch["content"], event, edited=True)
                if message["lifecycle_status"] != "deleted":
                    message["lifecycle_status"] = "edited"

    records = []
    for key, letter in sorted(letters.items()):
        versions = [{"sha256": digest, "envelope": version["envelope"],
                     "observations": sorted(version["observations"], key=canonical_json)}
                    for digest, version in sorted(letter["versions"].items())]
        unique = len(versions) == 1
        envelope = versions[0]["envelope"] if unique else None
        native = [messages[mid] for mid in sorted(letter["message_ids"])]
        event_ids = sorted({eid for message in native for eid in message["event_ids"]})
        lifecycle = {message["lifecycle_status"] for message in native}
        record = {
            "object_type": "GrapevineCorrespondence", "schema_version": 1,
            "subject": "urn:sophia:grapevine:correspondence:sha256:"
                + sha256_bytes(canonical_json([graph_id, realm_id, *key])),
            "projection_definition": PROJECTION_DEFINITION,
            "as_of": milliseconds_to_rfc3339(max(m["last_at_ms"] for m in native)),
            "graph_id": graph_id, "realm_id": realm_id,
            "namespace": key[0], "epoch": key[1], "message_id": key[2],
            "envelope": envelope, "envelope_sha256": versions[0]["sha256"] if unique else None,
            "kind": envelope["kind"] if envelope else None,
            "conversation_id": envelope["conversationId"] if envelope else None,
            "from_seat": envelope["fromSeat"] if envelope else None,
            "to_seat": envelope["toSeat"] if envelope else None,
            "seat_identity": "claimed", "versions": versions,
            "message_ids": sorted(letter["message_ids"]),
            "source_messages": [{k: v for k, v in message.items()
                                 if k not in ("letters", "event_ids")}
                                for message in native],
            "lifecycle_status": "conflicted" if not unique else
                next(iter(lifecycle)) if len(lifecycle) == 1 else "mixed-source-lifecycle",
            "duplicate_status": "conflict" if not unique else
                "identical-repeat" if len(native) > 1 else "unique",
            "relation_status": "not-applicable", "receipt_status": "not-a-receipt",
            "execution_status": "not-implied",
            "evidence": {"source_snapshot": source_snapshot,
                         "projection_definition": PROJECTION_DEFINITION,
                         "event_ids": event_ids, "event_count": len(event_ids)},
        }
        records.append(record)
    by_key = {(r["namespace"], r["epoch"], r["message_id"]): r for r in records}
    for record in records:
        _relate(record, by_key)
    return sorted(records, key=lambda record: record["subject"])


def _relate(record: dict[str, Any], by_key: Mapping[tuple[str, str, str], dict[str, Any]]):
    envelope = record["envelope"]
    if envelope is None:
        record["relation_status"] = "conflicted"
        record["receipt_status"] = "unqualified-conflict"
        return
    target_ref = envelope.get("replyTo")
    if target_ref is None:
        return
    target = by_key.get(_key(target_ref))
    relation = "target-missing"
    if target:
        if target["envelope"] is None:
            relation = "target-conflicted"
        elif target["envelope_sha256"] != target_ref["sha256"]:
            relation = "target-digest-mismatch"
        elif target["conversation_id"] != envelope["conversationId"]:
            relation = "conversation-mismatch"
        elif (target["from_seat"], target["to_seat"]) != (
            envelope["toSeat"], envelope["fromSeat"]
        ):
            relation = "address-mismatch"
        elif envelope["kind"] == "reply" and target["kind"] != "request":
            relation = "reply-target-not-request"
        elif envelope["kind"] == "receipt" and target["kind"] == "receipt":
            relation = "receipt-target-is-receipt"
        else:
            relation = "linked"
            record["target_subject"] = target["subject"]
    record["relation_status"] = relation
    if envelope["kind"] != "receipt":
        return
    if relation != "linked":
        record["receipt_status"] = "unqualified-" + relation
        return
    assert target is not None
    addressed = target["envelope"].get("recipientZulipUserId")
    observations = record["versions"][0]["observations"]
    senders = {o["sender_user_id"] for o in observations if not o["edited_source"]}
    if addressed is None:
        record["receipt_status"] = "claimed-only"
    elif not senders:
        record["receipt_status"] = "unqualified-edited-or-incomplete-source"
    elif senders != {addressed}:
        record["receipt_status"] = "unqualified-wrong-zulip-sender"
    else:
        record["receipt_status"] = "addressed-zulip-user-receipt"
    # This observes an account's explicit receipt, never an authenticated seat/body.
