from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

from .events import SourceEvent
from .identity import MessageTarget
from .projector import AgentBinding


class AgentReplyError(RuntimeError):
    """An untrusted Agent result disagrees with the host-selected Zulip turn."""


@dataclass(frozen=True)
class AgentReplyPlan:
    event_id: str
    agent_ref: str
    disposition: Literal["responded", "no_action", "needs_human"]
    target_id: str
    reply_to_message_id: int | str
    text: str | None
    note: str | None

    @classmethod
    def from_operation_result(
        cls,
        value: Any,
        *,
        event: SourceEvent,
        binding: AgentBinding,
        target: MessageTarget,
        reply_to: int | str | None = None,
    ) -> AgentReplyPlan:
        result = _mapping(value, "operation result")
        candidate = result.get("response", result)
        body = _mapping(candidate, "operation response")
        if body.get("schema") != "sophia.grapevine.agent-reply.v1":
            raise AgentReplyError("reply-schema-invalid")
        disposition = body.get("disposition")
        if disposition not in {"responded", "no_action", "needs_human"}:
            raise AgentReplyError("reply-disposition-invalid")
        # The backend names the message a reply answers (a Zulip message id, a Matrix event id).
        message_id = _source_message_id(event) if reply_to is None else reply_to
        if body.get("eventId") != event.event_id:
            raise AgentReplyError("reply-event-mismatch")
        if body.get("agentRef") != binding.agent_ref:
            raise AgentReplyError("reply-agent-mismatch")
        if body.get("targetId") != target.target_id:
            raise AgentReplyError("reply-target-mismatch")
        if body.get("replyToMessageId") != message_id:
            raise AgentReplyError("reply-message-mismatch")

        expected = {
            "schema",
            "eventId",
            "agentRef",
            "disposition",
            "targetId",
            "replyToMessageId",
        }
        text: str | None = None
        note: str | None = None
        if disposition == "responded":
            expected.add("text")
            text = body.get("text")
            if not isinstance(text, str) or not text.strip() or len(text) > 10_000:
                raise AgentReplyError("reply-text-invalid")
            text = text.strip()
        elif disposition == "needs_human":
            expected.add("note")
            note = body.get("note")
            if not isinstance(note, str) or not note.strip() or len(note) > 2_000:
                raise AgentReplyError("reply-note-invalid")
            note = note.strip()
        if set(body) != expected:
            raise AgentReplyError("reply-fields-not-canonical")
        return cls(
            event.event_id,
            binding.agent_ref,
            disposition,
            target.target_id,
            message_id,
            text,
            note,
        )

    def as_dict(self) -> dict[str, object]:
        value: dict[str, object] = {
            "schema": "sophia.grapevine.agent-reply.v1",
            "eventId": self.event_id,
            "agentRef": self.agent_ref,
            "disposition": self.disposition,
            "targetId": self.target_id,
            "replyToMessageId": self.reply_to_message_id,
        }
        if self.text is not None:
            value["text"] = self.text
        if self.note is not None:
            value["note"] = self.note
        return value


def target_for_event(event: SourceEvent, targets: tuple[MessageTarget, ...]) -> MessageTarget:
    message = _mapping(event.payload.get("message"), "source message")
    if message.get("type") != "stream":
        raise AgentReplyError("agent-direct-message-not-supported")
    channel = message.get("display_recipient")
    topic = message.get("subject")
    if not isinstance(channel, str) or not isinstance(topic, str):
        raise AgentReplyError("source-target-invalid")
    matches = [target for target in targets if target.channel == channel and target.topic == topic]
    if len(matches) != 1:
        raise AgentReplyError("source-target-not-allowlisted")
    return matches[0]


def _source_message_id(event: SourceEvent) -> int:
    message = _mapping(event.payload.get("message"), "source message")
    message_id = message.get("id")
    if not isinstance(message_id, int) or isinstance(message_id, bool) or message_id < 1:
        raise AgentReplyError("source-message-id-invalid")
    return message_id


def _mapping(value: Any, label: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise AgentReplyError(f"{label.replace(' ', '-')}-invalid")
    return value
