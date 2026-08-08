from __future__ import annotations

import pytest

from grapevine.agent_reply import AgentReplyError, AgentReplyPlan, target_for_event
from grapevine.identity import MessageTarget
from grapevine.projector import AgentBinding


def test_reply_plan_is_bound_to_source_agent_and_allowlisted_target(source_events):
    event = source_events[1]
    target = MessageTarget("coordination", "agents", "coordination", "Coordination")
    binding = AgentBinding(42, "urn:sophia:agent:sophia")
    assert target_for_event(event, (target,)) == target
    plan = AgentReplyPlan.from_operation_result(
        {
            "response": {
                "schema": "sophia.grapevine.agent-reply.v1",
                "eventId": event.event_id,
                "agentRef": binding.agent_ref,
                "disposition": "responded",
                "targetId": target.target_id,
                "replyToMessageId": 9001,
                "text": "I found the relevant graph edge.",
            }
        },
        event=event,
        binding=binding,
        target=target,
    )
    assert plan.text == "I found the relevant graph edge."


def test_reply_plan_cannot_retarget_or_add_fields(source_events):
    event = source_events[1]
    target = MessageTarget("coordination", "agents", "coordination", "Coordination")
    binding = AgentBinding(42, "urn:sophia:agent:sophia")
    body = {
        "schema": "sophia.grapevine.agent-reply.v1",
        "eventId": event.event_id,
        "agentRef": binding.agent_ref,
        "disposition": "responded",
        "targetId": "another-topic",
        "replyToMessageId": 9001,
        "text": "escape",
    }
    with pytest.raises(AgentReplyError, match="reply-target-mismatch"):
        AgentReplyPlan.from_operation_result(
            {"response": body}, event=event, binding=binding, target=target
        )
    body["targetId"] = target.target_id
    body["credential"] = "not allowed"
    with pytest.raises(AgentReplyError, match="reply-fields-not-canonical"):
        AgentReplyPlan.from_operation_result(
            {"response": body}, event=event, binding=binding, target=target
        )
