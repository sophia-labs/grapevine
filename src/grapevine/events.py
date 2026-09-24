from __future__ import annotations

import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .canonical import canonical_json, sha256_bytes

SOURCE_SCHEMA = "sophia.grapevine.source-event.v1"
EVENT_ID_RE = re.compile(r"^gv_[0-9a-f]{64}$")
GRAPH_ID_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$")
SUPPORTED_KINDS = frozenset(
    {
        "zulip.message.upsert",
        "zulip.message.update",
        "zulip.message.delete",
        "zulip.reaction.add",
        "zulip.reaction.remove",
        "zulip.participant.upsert",
        "zulip.subscription.upsert",
        "zulip.queue.reset",
        "grapevine.identity.linked",
    }
)


@dataclass(frozen=True)
class SourceEvent:
    event_id: str
    observed_at_ms: int
    subject_at_ms: int
    witness: str
    seq: int
    kind: str
    graph_id: str
    realm_id: str
    native_cursor: str
    payload: dict[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema": SOURCE_SCHEMA,
            "event_id": self.event_id,
            "observed_at_ms": self.observed_at_ms,
            "subject_at_ms": self.subject_at_ms,
            "witness": self.witness,
            "seq": self.seq,
            "kind": self.kind,
            "graph_id": self.graph_id,
            "realm_id": self.realm_id,
            "native_cursor": self.native_cursor,
            "payload": self.payload,
        }

    @property
    def digest(self) -> str:
        return sha256_bytes(canonical_json(self.as_dict()))

    @property
    def source_ref(self) -> str:
        return f"urn:sophia:grapevine:source-event:{self.event_id}"

    @classmethod
    def parse(cls, value: Mapping[str, Any]) -> SourceEvent:
        if value.get("schema") != SOURCE_SCHEMA:
            raise ValueError("unsupported Grapevine source-event schema")
        event = cls(
            event_id=_text(value, "event_id"),
            observed_at_ms=_positive_int(value, "observed_at_ms"),
            subject_at_ms=_positive_int(value, "subject_at_ms"),
            witness=_text(value, "witness"),
            seq=_nonnegative_int(value, "seq"),
            kind=_text(value, "kind"),
            graph_id=_text(value, "graph_id"),
            realm_id=_text(value, "realm_id"),
            native_cursor=_text(value, "native_cursor"),
            payload=dict(_mapping(value, "payload")),
        )
        event.validate()
        return event

    def validate(self) -> None:
        if not EVENT_ID_RE.fullmatch(self.event_id):
            raise ValueError("event_id is not a Grapevine content identity")
        if self.kind not in SUPPORTED_KINDS:
            raise ValueError(f"unsupported source event kind: {self.kind}")
        if not GRAPH_ID_RE.fullmatch(self.graph_id) or len(self.graph_id) > 40:
            raise ValueError("graph_id is invalid")
        if len(self.witness) > 256 or any(character.isspace() for character in self.witness):
            raise ValueError("witness is invalid")
        if len(self.realm_id) > 256 or len(self.native_cursor) > 512:
            raise ValueError("source address is too long")


def normalize_zulip_event(
    raw: Mapping[str, Any],
    *,
    graph_id: str,
    realm_id: str,
    witness: str,
    observed_at_ms: int | None = None,
) -> SourceEvent | None:
    event_type = raw.get("type")
    if event_type in {"heartbeat", "restart", "web_reload_client"}:
        return None
    seq = raw.get("id")
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
        raise ValueError("Zulip queue event id must be a nonnegative integer")
    observed = observed_at_ms or int(time.time() * 1000)
    kind, payload, subject_at = _normalize_payload(raw, observed)
    native_cursor = f"queue:{witness}:event:{seq}"
    identity = {
        "realm_id": realm_id,
        "native_cursor": native_cursor,
        "kind": kind,
        "payload": payload,
    }
    event = SourceEvent(
        event_id=f"gv_{sha256_bytes(canonical_json(identity))}",
        observed_at_ms=observed,
        subject_at_ms=subject_at,
        witness=witness,
        seq=seq,
        kind=kind,
        graph_id=graph_id,
        realm_id=realm_id,
        native_cursor=native_cursor,
        payload=payload,
    )
    event.validate()
    return event


def normalize_backfill_message(
    message: Mapping[str, Any],
    *,
    graph_id: str,
    realm_id: str,
    observed_at_ms: int | None = None,
) -> SourceEvent:
    message_id = _message_id(message)
    observed = observed_at_ms or int(time.time() * 1000)
    timestamp = _message_timestamp_ms(message, observed)
    payload = {"message": _json_object(message)}
    native_cursor = f"history:message:{message_id}:version:{_message_version(message)}"
    identity = {
        "realm_id": realm_id,
        "native_cursor": native_cursor,
        "kind": "zulip.message.upsert",
        "payload": payload,
    }
    event = SourceEvent(
        event_id=f"gv_{sha256_bytes(canonical_json(identity))}",
        observed_at_ms=observed,
        subject_at_ms=timestamp,
        witness=f"zulip-history:{realm_id}",
        seq=message_id,
        kind="zulip.message.upsert",
        graph_id=graph_id,
        realm_id=realm_id,
        native_cursor=native_cursor,
        payload=payload,
    )
    event.validate()
    return event


def queue_reset_event(
    *,
    graph_id: str,
    realm_id: str,
    queue_id: str,
    feature_level: int,
    observed_at_ms: int | None = None,
) -> SourceEvent:
    observed = observed_at_ms or int(time.time() * 1000)
    payload = {"queue_id_sha256": sha256_bytes(queue_id.encode()), "feature_level": feature_level}
    native_cursor = f"queue-reset:{payload['queue_id_sha256']}"
    identity = {
        "realm_id": realm_id,
        "native_cursor": native_cursor,
        "kind": "zulip.queue.reset",
        "payload": payload,
    }
    return SourceEvent(
        event_id=f"gv_{sha256_bytes(canonical_json(identity))}",
        observed_at_ms=observed,
        subject_at_ms=observed,
        witness=f"zulip-queue:{payload['queue_id_sha256'][:20]}",
        seq=0,
        kind="zulip.queue.reset",
        graph_id=graph_id,
        realm_id=realm_id,
        native_cursor=native_cursor,
        payload=payload,
    )


def identity_link_event(
    *,
    graph_id: str,
    realm_id: str,
    cognito_sub: str,
    cognito_email: str,
    zulip_user_id: int,
    zulip_api_email: str,
    observed_at_ms: int | None = None,
) -> SourceEvent:
    observed = observed_at_ms or int(time.time() * 1000)
    payload = {
        "cognito_sub": cognito_sub,
        "cognito_email": cognito_email,
        "zulip_user_id": zulip_user_id,
        "zulip_api_email": zulip_api_email,
    }
    version = sha256_bytes(canonical_json(payload))
    native_cursor = f"identity-link:{sha256_bytes(cognito_sub.encode())}:version:{version}"
    identity = {
        "realm_id": realm_id,
        "native_cursor": native_cursor,
        "kind": "grapevine.identity.linked",
        "payload": payload,
    }
    event = SourceEvent(
        event_id=f"gv_{sha256_bytes(canonical_json(identity))}",
        observed_at_ms=observed,
        subject_at_ms=observed,
        witness=f"cognito-gateway:{sha256_bytes(cognito_sub.encode())[:20]}",
        seq=int(version[:13], 16),
        kind="grapevine.identity.linked",
        graph_id=graph_id,
        realm_id=realm_id,
        native_cursor=native_cursor,
        payload=payload,
    )
    event.validate()
    return event


def _normalize_payload(
    raw: Mapping[str, Any], observed_at_ms: int
) -> tuple[str, dict[str, Any], int]:
    event_type = str(raw.get("type", ""))
    if event_type == "message":
        message = _mapping(raw, "message")
        return (
            "zulip.message.upsert",
            {"message": _json_object(message)},
            _message_timestamp_ms(message, observed_at_ms),
        )
    if event_type == "update_message":
        message_id = _required_int(raw, "message_id")
        patch = {
            key: _json_value(value)
            for key, value in raw.items()
            if key not in {"id", "type", "message_id"}
        }
        edit_timestamp = raw.get("edit_timestamp")
        subject_at = (
            int(edit_timestamp) * 1000 if isinstance(edit_timestamp, int) else observed_at_ms
        )
        return "zulip.message.update", {"message_id": message_id, "patch": patch}, subject_at
    if event_type == "delete_message":
        return (
            "zulip.message.delete",
            {
                "message_id": _required_int(raw, "message_id"),
                "message_type": raw.get("message_type"),
            },
            observed_at_ms,
        )
    if event_type == "reaction" and raw.get("op") in {"add", "remove"}:
        operation = str(raw["op"])
        return (
            f"zulip.reaction.{operation}",
            {
                "message_id": _required_int(raw, "message_id"),
                "user_id": _required_int(raw, "user_id"),
                "emoji_name": _required_text(raw, "emoji_name"),
                "emoji_code": _required_text(raw, "emoji_code"),
                "reaction_type": _required_text(raw, "reaction_type"),
            },
            observed_at_ms,
        )
    if event_type == "realm_user":
        person = raw.get("person") or raw.get("user")
        if not isinstance(person, Mapping):
            raise ValueError("realm_user event omitted participant")
        return "zulip.participant.upsert", {"participant": _json_object(person)}, observed_at_ms
    if event_type == "subscription":
        return "zulip.subscription.upsert", {"event": _json_object(raw)}, observed_at_ms
    raise ValueError(f"unsupported Zulip event type: {event_type or '(missing)'}")


def subject_time_uses_observation(event: SourceEvent) -> bool:
    """Whether normalization used a local clock rather than a source timestamp.

    Equality of those clocks cannot establish this: an explicit timestamp may
    happen to equal the local observation clock on the first delivery.
    """
    if event.kind == "zulip.message.upsert":
        value = event.payload.get("message", {}).get("timestamp")
        return not (isinstance(value, int) and not isinstance(value, bool) and value > 0)
    if event.kind == "zulip.message.update":
        return not isinstance(event.payload.get("patch", {}).get("edit_timestamp"), int)
    return True


def _message_version(message: Mapping[str, Any]) -> str:
    fields = {
        "id": _message_id(message),
        "content": message.get("content", ""),
        "last_edit_timestamp": message.get("last_edit_timestamp"),
        "stream_id": message.get("stream_id"),
        "subject": message.get("subject"),
        "reactions": message.get("reactions", []),
    }
    return sha256_bytes(canonical_json(fields))


def _message_id(message: Mapping[str, Any]) -> int:
    return _required_int(message, "id")


def _message_timestamp_ms(message: Mapping[str, Any], fallback: int) -> int:
    value = message.get("timestamp")
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value * 1000
    return fallback


def _json_object(value: Mapping[str, Any]) -> dict[str, Any]:
    return {str(key): _json_value(item) for key, item in value.items()}


def _json_value(value: Any) -> Any:
    if value is None or isinstance(value, str | int | float | bool):
        return value
    if isinstance(value, Mapping):
        return _json_object(value)
    if isinstance(value, list | tuple):
        return [_json_value(item) for item in value]
    raise ValueError(f"Zulip payload contains a non-JSON value: {type(value).__name__}")


def _mapping(value: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    candidate = value.get(key)
    if not isinstance(candidate, Mapping):
        raise ValueError(f"{key} must be an object")
    return candidate


def _text(value: Mapping[str, Any], key: str) -> str:
    candidate = value.get(key)
    if not isinstance(candidate, str) or not candidate:
        raise ValueError(f"{key} must be a non-empty string")
    return candidate


def _required_text(value: Mapping[str, Any], key: str) -> str:
    return _text(value, key)


def _required_int(value: Mapping[str, Any], key: str) -> int:
    candidate = value.get(key)
    if not isinstance(candidate, int) or isinstance(candidate, bool) or candidate < 1:
        raise ValueError(f"{key} must be a positive integer")
    return candidate


def _positive_int(value: Mapping[str, Any], key: str) -> int:
    return _required_int(value, key)


def _nonnegative_int(value: Mapping[str, Any], key: str) -> int:
    candidate = value.get(key)
    if not isinstance(candidate, int) or isinstance(candidate, bool) or candidate < 0:
        raise ValueError(f"{key} must be a nonnegative integer")
    return candidate
