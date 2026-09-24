from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from .canonical import canonical_json, content_subject, milliseconds_to_rfc3339, sha256_bytes
from .correspondence import is_correspondence_content, project_correspondence
from .events import SourceEvent

PROJECTION_DEFINITION = "urn:sophia:grapevine:projection:zulip_conversation_v1"
MENTION_RE = re.compile(r"@\*\*[^|*]+\|([0-9]+)\*\*")


@dataclass(frozen=True)
class AgentBinding:
    zulip_user_id: int
    agent_ref: str
    definition_document_id: str = "domain-agent-definition"
    operation_id: str = "grapevine.respond"
    label: str = "Agent"

    @classmethod
    def parse(cls, value: Mapping[str, Any]) -> AgentBinding:
        user_id = value.get("zulipUserId", value.get("zulip_user_id"))
        agent_ref = value.get("agentRef", value.get("agent_ref"))
        definition = value.get(
            "definitionDocumentId",
            value.get("definition_document_id", "domain-agent-definition"),
        )
        operation_id = value.get("operationId", value.get("operation_id", "grapevine.respond"))
        label = value.get("label", "Agent")
        if not isinstance(user_id, int) or isinstance(user_id, bool) or user_id < 1:
            raise ValueError("agent binding zulipUserId must be a positive integer")
        if not isinstance(agent_ref, str) or not agent_ref.startswith("urn:"):
            raise ValueError("agent binding agentRef must be an absolute URN")
        if not isinstance(definition, str) or not definition:
            raise ValueError("agent binding definitionDocumentId is required")
        if not isinstance(operation_id, str) or not operation_id:
            raise ValueError("agent binding operationId is required")
        if not isinstance(label, str) or not label.strip() or len(label) > 100:
            raise ValueError("agent binding label is invalid")
        return cls(user_id, agent_ref, definition, operation_id, label.strip())


@dataclass(frozen=True)
class ProjectionPacket:
    packet: dict[str, Any]
    records: tuple[dict[str, Any], ...]

    @property
    def source_snapshot(self) -> Mapping[str, Any]:
        return self.packet["source_snapshot"]

    @property
    def subject(self) -> str:
        return str(self.packet["subject"])

    def as_dict(self) -> dict[str, Any]:
        return self.packet


@dataclass
class _State:
    value: dict[str, Any]
    subject_at_ms: int
    event_id: str
    evidence: list[str]


def project(
    events: Iterable[SourceEvent],
    *,
    agent_bindings: Sequence[AgentBinding] = (),
) -> ProjectionPacket:
    ordered = sorted(
        events,
        key=lambda event: (
            event.subject_at_ms,
            _kind_rank(event.kind),
            event.witness,
            event.seq,
            event.event_id,
        ),
    )
    if not ordered:
        raise ValueError("Grapevine will not manufacture a projection from empty testimony")
    graph_ids = {event.graph_id for event in ordered}
    realm_ids = {event.realm_id for event in ordered}
    if len(graph_ids) != 1 or len(realm_ids) != 1:
        raise ValueError("one projection packet must contain exactly one graph and Zulip realm")

    messages: dict[int, _State] = {}
    participants: dict[int, _State] = {}
    streams: dict[int, _State] = {}
    topics: dict[str, _State] = {}
    reactions: dict[str, _State] = {}
    identity_links: dict[str, _State] = {}
    queue_generations: list[str] = []

    for event in ordered:
        if event.kind == "zulip.message.upsert":
            message = _object(event.payload, "message")
            _upsert_message(
                messages,
                participants,
                streams,
                topics,
                reactions,
                message,
                event,
            )
        elif event.kind == "zulip.message.update":
            _update_message(messages, streams, topics, event)
        elif event.kind == "zulip.message.delete":
            message_id = _integer(event.payload, "message_id")
            state = messages.get(message_id)
            if state is None:
                state = _State(
                    value={"message_id": message_id, "lifecycle_status": "deleted"},
                    subject_at_ms=event.subject_at_ms,
                    event_id=event.event_id,
                    evidence=[event.event_id],
                )
                messages[message_id] = state
            else:
                _apply_state(
                    state,
                    {**state.value, "lifecycle_status": "deleted", "content": None},
                    event,
                )
        elif event.kind.startswith("zulip.reaction."):
            _apply_reaction(reactions, event)
        elif event.kind == "zulip.participant.upsert":
            participant = _object(event.payload, "participant")
            _upsert_participant(participants, participant, event)
        elif event.kind == "zulip.subscription.upsert":
            _apply_subscription(streams, event)
        elif event.kind == "zulip.queue.reset":
            queue_generations.append(str(event.payload["queue_id_sha256"]))
        elif event.kind == "grapevine.identity.linked":
            cognito_sub = _text(event.payload, "cognito_sub")
            zulip_user_id = _integer(event.payload, "zulip_user_id")
            value = {
                "cognito_sub": cognito_sub,
                "cognito_email": _text(event.payload, "cognito_email"),
                "zulip_user_id": zulip_user_id,
                "zulip_api_email": _text(event.payload, "zulip_api_email"),
                "lifecycle_status": "active",
            }
            _upsert(identity_links, cognito_sub, value, event)
            if zulip_user_id not in participants:
                _upsert_participant(
                    participants,
                    {
                        "user_id": zulip_user_id,
                        "email": value["zulip_api_email"],
                        "full_name": None,
                        "is_bot": False,
                    },
                    event,
                )

    snapshot_bytes = (
        b"\n".join(
            canonical_json(event.as_dict())
            for event in sorted(
                ordered, key=lambda event: (event.witness, event.seq, event.event_id)
            )
        )
        + b"\n"
    )
    snapshot_sha = sha256_bytes(snapshot_bytes)
    captured_at_ms = max(event.observed_at_ms for event in ordered)
    snapshot_body = {
        "source_system": "grapevine",
        "source_authority": "zulip-and-cognito-gateway-testimony",
        "source_ref": f"zulip-realm:{next(iter(realm_ids))}",
        "captured_at": milliseconds_to_rfc3339(captured_at_ms),
        "sha256": snapshot_sha,
        "bytes": len(snapshot_bytes),
        "line_count": len(ordered),
        "unique_event_count": len({event.event_id for event in ordered}),
    }
    snapshot = {
        "object_type": "SourceSnapshot",
        "schema_version": 1,
        "subject": content_subject("source-snapshot", snapshot_body),
        **snapshot_body,
    }
    bindings = {binding.zulip_user_id: binding for binding in agent_bindings}
    records: list[dict[str, Any]] = []
    records.extend(_participant_records(participants, bindings, snapshot["subject"]))
    records.extend(_stream_records(streams, snapshot["subject"]))
    records.extend(_topic_records(topics, snapshot["subject"]))
    records.extend(_message_records(messages, bindings, snapshot["subject"]))
    records.extend(_reaction_records(reactions, snapshot["subject"]))
    records.extend(_identity_link_records(identity_links, snapshot["subject"]))
    records.extend(project_correspondence(ordered, source_snapshot=snapshot["subject"]))
    records.sort(key=lambda record: record["subject"])

    packet_body = {
        "projection_definition": PROJECTION_DEFINITION,
        "graph_id": next(iter(graph_ids)),
        "realm_id": next(iter(realm_ids)),
        "as_of": milliseconds_to_rfc3339(captured_at_ms),
        "source_snapshot": snapshot["subject"],
        "record_subjects": [record["subject"] for record in records],
    }
    packet = {
        "object_type": "GrapevineProjectionEvaluation",
        "schema_version": 1,
        "subject": content_subject("projection-evaluation", packet_body),
        "outcome": "ok",
        "computation_status": "ok",
        **packet_body,
        "projection": {
            "definition": PROJECTION_DEFINITION,
            "engine": {"name": "grapevine-python-fold", "version": "1"},
            "canonicalization": "sorted-key-json-utf8-v1",
        },
        "source_snapshot": snapshot,
        "queue_generation_sha256": sorted(set(queue_generations)),
        "records": records,
    }
    return ProjectionPacket(packet=packet, records=tuple(records))


def addressed_agent_bindings(
    event: SourceEvent,
    bindings: Sequence[AgentBinding],
) -> tuple[AgentBinding, ...]:
    if event.kind != "zulip.message.upsert":
        return ()
    message = _object(event.payload, "message")
    # A letter is testimony, including when malformed. Reading or importing it
    # does not grant runtime authority even if its body contains agent mentions.
    if is_correspondence_content(message.get("content")):
        return ()
    sender_id = message.get("sender_id")
    targets = _message_agent_user_ids(message)
    return tuple(
        binding
        for binding in bindings
        if binding.zulip_user_id != sender_id and binding.zulip_user_id in targets
    )


def _upsert_message(
    messages: dict[int, _State],
    participants: dict[int, _State],
    streams: dict[int, _State],
    topics: dict[str, _State],
    reactions: dict[str, _State],
    message: Mapping[str, Any],
    event: SourceEvent,
) -> None:
    message_id = _integer(message, "id")
    sender_id = _integer(message, "sender_id")
    _upsert_participant(
        participants,
        {
            "user_id": sender_id,
            "email": message.get("sender_email"),
            "full_name": message.get("sender_full_name"),
            "is_bot": bool(message.get("is_me", False)),
        },
        event,
    )
    message_type = str(message.get("type", "stream"))
    stream_id = message.get("stream_id") if message_type == "stream" else None
    stream_name = message.get("display_recipient") if message_type == "stream" else None
    topic = message.get("subject") if message_type == "stream" else None
    if isinstance(stream_id, int) and not isinstance(stream_id, bool):
        _upsert(
            streams,
            stream_id,
            {
                "stream_id": stream_id,
                "name": str(stream_name or ""),
                "lifecycle_status": "active",
            },
            event,
        )
        if isinstance(topic, str):
            topic_key = _topic_key(stream_id, topic)
            _upsert(
                topics,
                topic_key,
                {
                    "topic_key": topic_key,
                    "stream_id": stream_id,
                    "name": topic,
                    "lifecycle_status": "active",
                },
                event,
            )
    value = {
        "message_id": message_id,
        "message_type": message_type,
        "sender_user_id": sender_id,
        "stream_id": stream_id,
        "stream_name": stream_name,
        "topic": topic,
        "content": str(message.get("content", "")),
        "created_at_ms": _timestamp_seconds(message.get("timestamp"), event.subject_at_ms),
        "edited_at_ms": _optional_timestamp_seconds(message.get("last_edit_timestamp")),
        "mentioned_user_ids": sorted(_message_agent_user_ids(message)),
        "lifecycle_status": "active",
    }
    for mentioned_user_id in value["mentioned_user_ids"]:
        if mentioned_user_id not in participants:
            _upsert_participant(
                participants,
                {
                    "user_id": mentioned_user_id,
                    "email": None,
                    "full_name": None,
                    "is_bot": False,
                },
                event,
            )
    _upsert(messages, message_id, value, event)
    for reaction in message.get("reactions", []):
        if isinstance(reaction, Mapping):
            reaction_event = SourceEvent(
                **{
                    **event.__dict__,
                    "kind": "zulip.reaction.add",
                    "payload": {
                        "message_id": message_id,
                        "user_id": reaction.get("user_id"),
                        "emoji_name": reaction.get("emoji_name"),
                        "emoji_code": reaction.get("emoji_code"),
                        "reaction_type": reaction.get("reaction_type"),
                    },
                }
            )
            _apply_reaction(reactions, reaction_event)


def _update_message(
    messages: dict[int, _State],
    streams: dict[int, _State],
    topics: dict[str, _State],
    event: SourceEvent,
) -> None:
    message_id = _integer(event.payload, "message_id")
    patch = _object(event.payload, "patch")
    state = messages.get(message_id)
    if state is None:
        base: dict[str, Any] = {
            "message_id": message_id,
            "message_type": "unknown",
            "lifecycle_status": "partial",
        }
        state = _State(base, 0, "", [])
        messages[message_id] = state
    value = dict(state.value)
    if "content" in patch:
        value["content"] = patch["content"]
    if "subject" in patch:
        value["topic"] = patch["subject"]
    if "stream_id" in patch:
        value["stream_id"] = patch["stream_id"]
    if "stream_name" in patch:
        value["stream_name"] = patch["stream_name"]
    if "edit_timestamp" in patch:
        value["edited_at_ms"] = _optional_timestamp_seconds(patch["edit_timestamp"])
    stream_id = value.get("stream_id")
    topic = value.get("topic")
    if isinstance(stream_id, int) and isinstance(topic, str):
        topic_key = _topic_key(stream_id, topic)
        _upsert(
            topics,
            topic_key,
            {
                "topic_key": topic_key,
                "stream_id": stream_id,
                "name": topic,
                "lifecycle_status": "active",
            },
            event,
        )
    _apply_state(state, value, event)


def _upsert_participant(
    participants: dict[int, _State], participant: Mapping[str, Any], event: SourceEvent
) -> None:
    user_id_value = participant.get("user_id", participant.get("id"))
    if not isinstance(user_id_value, int) or isinstance(user_id_value, bool) or user_id_value < 1:
        raise ValueError("Zulip participant omitted user id")
    value = {
        "user_id": user_id_value,
        "email": participant.get("email"),
        "full_name": participant.get("full_name"),
        "is_bot": bool(participant.get("is_bot", False)),
        "is_active": bool(participant.get("is_active", True)),
    }
    _upsert(participants, user_id_value, value, event)


def _apply_subscription(streams: dict[int, _State], event: SourceEvent) -> None:
    raw = _object(event.payload, "event")
    subscriptions = raw.get("subscriptions") or raw.get("streams") or []
    if isinstance(subscriptions, Mapping):
        subscriptions = [subscriptions]
    if not isinstance(subscriptions, list):
        return
    for subscription in subscriptions:
        if not isinstance(subscription, Mapping):
            continue
        stream_id = subscription.get("stream_id")
        if not isinstance(stream_id, int) or isinstance(stream_id, bool):
            continue
        _upsert(
            streams,
            stream_id,
            {
                "stream_id": stream_id,
                "name": str(subscription.get("name", "")),
                "description": subscription.get("description"),
                "lifecycle_status": "active" if raw.get("op") != "remove" else "removed",
            },
            event,
        )


def _apply_reaction(reactions: dict[str, _State], event: SourceEvent) -> None:
    message_id = _integer(event.payload, "message_id")
    user_id = _integer(event.payload, "user_id")
    emoji_code = _text(event.payload, "emoji_code")
    reaction_type = _text(event.payload, "reaction_type")
    key = f"{message_id}:{user_id}:{reaction_type}:{emoji_code}"
    value = {
        "reaction_key": key,
        "message_id": message_id,
        "user_id": user_id,
        "emoji_name": _text(event.payload, "emoji_name"),
        "emoji_code": emoji_code,
        "reaction_type": reaction_type,
        "lifecycle_status": "active" if event.kind.endswith(".add") else "removed",
    }
    _upsert(reactions, key, value, event)


def _upsert(states: dict[Any, _State], key: Any, value: dict[str, Any], event: SourceEvent) -> None:
    state = states.get(key)
    if state is None:
        states[key] = _State(value, event.subject_at_ms, event.event_id, [event.event_id])
    else:
        _apply_state(state, {**state.value, **value}, event)


def _apply_state(state: _State, value: dict[str, Any], event: SourceEvent) -> None:
    state.evidence.append(event.event_id)
    if (event.subject_at_ms, event.event_id) >= (state.subject_at_ms, state.event_id):
        state.value = value
        state.subject_at_ms = event.subject_at_ms
        state.event_id = event.event_id


def _participant_records(
    states: Mapping[int, _State],
    bindings: Mapping[int, AgentBinding],
    snapshot: str,
) -> list[dict[str, Any]]:
    records = []
    for key, state in states.items():
        binding = bindings.get(key)
        records.append(
            _record(
                "GrapevineParticipant",
                f"urn:sophia:grapevine:zulip-user:{key}",
                {
                    **state.value,
                    "agent_ref": binding.agent_ref if binding else None,
                },
                state,
                snapshot,
            )
        )
    return records


def _stream_records(states: Mapping[int, _State], snapshot: str) -> list[dict[str, Any]]:
    return [
        _record(
            "GrapevineStream",
            f"urn:sophia:grapevine:zulip-stream:{key}",
            state.value,
            state,
            snapshot,
        )
        for key, state in states.items()
    ]


def _topic_records(states: Mapping[str, _State], snapshot: str) -> list[dict[str, Any]]:
    return [
        _record(
            "GrapevineTopic",
            f"urn:sophia:grapevine:zulip-topic:sha256:{sha256_bytes(key.encode())}",
            state.value,
            state,
            snapshot,
        )
        for key, state in states.items()
    ]


def _message_records(
    states: Mapping[int, _State], bindings: Mapping[int, AgentBinding], snapshot: str
) -> list[dict[str, Any]]:
    records = []
    for key, state in states.items():
        mentioned = state.value.get("mentioned_user_ids", [])
        sender = state.value.get("sender_user_id")
        value = {
            **state.value,
            "sender_agent_ref": bindings[sender].agent_ref if sender in bindings else None,
            "addressed_agent_refs": sorted(
                bindings[user_id].agent_ref for user_id in mentioned if user_id in bindings
            ),
        }
        records.append(
            _record(
                "GrapevineMessage",
                f"urn:sophia:grapevine:zulip-message:{key}",
                value,
                state,
                snapshot,
            )
        )
    return records


def _reaction_records(states: Mapping[str, _State], snapshot: str) -> list[dict[str, Any]]:
    return [
        _record(
            "GrapevineReaction",
            f"urn:sophia:grapevine:zulip-reaction:sha256:{sha256_bytes(key.encode())}",
            state.value,
            state,
            snapshot,
        )
        for key, state in states.items()
    ]


def _identity_link_records(states: Mapping[str, _State], snapshot: str) -> list[dict[str, Any]]:
    return [
        _record(
            "GrapevineIdentityLink",
            f"urn:sophia:grapevine:identity-link:sha256:{sha256_bytes(key.encode())}",
            state.value,
            state,
            snapshot,
        )
        for key, state in states.items()
    ]


def _record(
    object_type: str,
    subject: str,
    value: Mapping[str, Any],
    state: _State,
    snapshot: str,
) -> dict[str, Any]:
    event_ids = sorted(set(state.evidence))
    return {
        "object_type": object_type,
        "schema_version": 1,
        "subject": subject,
        "projection_definition": PROJECTION_DEFINITION,
        "as_of": milliseconds_to_rfc3339(state.subject_at_ms),
        **value,
        "evidence": {
            "source_snapshot": snapshot,
            "projection_definition": PROJECTION_DEFINITION,
            "event_ids": event_ids,
            "event_count": len(event_ids),
        },
    }


def _message_agent_user_ids(message: Mapping[str, Any]) -> set[int]:
    targets: set[int] = set()
    content = message.get("content")
    if isinstance(content, str):
        targets.update(int(match) for match in MENTION_RE.findall(content))
    mentioned = message.get("mentioned_user_ids")
    if isinstance(mentioned, list):
        targets.update(
            value for value in mentioned if isinstance(value, int) and not isinstance(value, bool)
        )
    if message.get("type") in {"private", "direct"}:
        recipients = message.get("display_recipient")
        if isinstance(recipients, list):
            for recipient in recipients:
                if isinstance(recipient, Mapping):
                    user_id = recipient.get("id")
                    if isinstance(user_id, int) and not isinstance(user_id, bool):
                        targets.add(user_id)
    return targets


def _topic_key(stream_id: int, name: str) -> str:
    return f"{stream_id}:{name.casefold()}"


def _kind_rank(kind: str) -> int:
    if kind.endswith(".upsert") or kind == "zulip.reaction.add":
        return 0
    if kind.endswith(".update"):
        return 1
    if kind.endswith(".delete") or kind == "zulip.reaction.remove":
        return 2
    return 3


def _timestamp_seconds(value: Any, fallback_ms: int) -> int:
    return value * 1000 if isinstance(value, int) and not isinstance(value, bool) else fallback_ms


def _optional_timestamp_seconds(value: Any) -> int | None:
    return value * 1000 if isinstance(value, int) and not isinstance(value, bool) else None


def _object(value: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    candidate = value.get(key)
    if not isinstance(candidate, Mapping):
        raise ValueError(f"{key} must be an object")
    return candidate


def _integer(value: Mapping[str, Any], key: str) -> int:
    candidate = value.get(key)
    if not isinstance(candidate, int) or isinstance(candidate, bool) or candidate < 1:
        raise ValueError(f"{key} must be a positive integer")
    return candidate


def _text(value: Mapping[str, Any], key: str) -> str:
    candidate = value.get(key)
    if not isinstance(candidate, str) or not candidate:
        raise ValueError(f"{key} must be a non-empty string")
    return candidate
