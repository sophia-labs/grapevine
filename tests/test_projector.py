from __future__ import annotations

import json

from jsonschema import Draft202012Validator

from grapevine.events import normalize_zulip_event
from grapevine.projector import AgentBinding, addressed_agent_bindings, project

BINDING = AgentBinding(42, "urn:sophia:agent:sophia")


def test_projection_is_deterministic_and_relates_messages_to_agents(source_events):
    left = project(source_events, agent_bindings=[BINDING])
    right = project(reversed(source_events), agent_bindings=[BINDING])
    assert left.as_dict() == right.as_dict()
    assert left.subject == right.subject
    records = {record["object_type"]: [] for record in left.records}
    for record in left.records:
        records[record["object_type"]].append(record)
    participants = records["GrapevineParticipant"]
    message = records["GrapevineMessage"][0]
    assert any(value["agent_ref"] == BINDING.agent_ref for value in participants)
    assert message["addressed_agent_refs"] == [BINDING.agent_ref]
    assert message["evidence"]["event_count"] == 1
    assert left.source_snapshot["unique_event_count"] == 2


def test_deleted_message_remains_an_evidenced_tombstone(source_events):
    delete = normalize_zulip_event(
        {"id": 42, "type": "delete_message", "message_id": 9001, "message_type": "stream"},
        graph_id="grapevine",
        realm_id="example.zulipchat.com",
        witness="zulip-queue:witness-one",
        observed_at_ms=1_784_938_900_000,
    )
    packet = project([*source_events, delete], agent_bindings=[BINDING])
    message = next(
        record for record in packet.records if record["object_type"] == "GrapevineMessage"
    )
    assert message["lifecycle_status"] == "deleted"
    assert message["content"] is None
    assert message["evidence"]["event_count"] == 2


def test_addressed_agent_selection_is_content_bound(source_events):
    targets = addressed_agent_bindings(source_events[1], [BINDING])
    assert targets == (BINDING,)


def test_projection_matches_checked_in_contract(source_events):
    packet = project(source_events, agent_bindings=[BINDING])
    schema = json.loads(open("contracts/v1/projection.schema.json", encoding="utf-8").read())
    Draft202012Validator(schema).validate(packet.as_dict())
