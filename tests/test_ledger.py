from __future__ import annotations

from dataclasses import replace

import pytest

from grapevine.ledger import EventLedger, QueueCursor, SourceConflict


def test_append_is_durable_idempotent_and_conflict_detecting(tmp_path, source_events):
    path = tmp_path / "ledger.sqlite"
    ledger = EventLedger(path)
    first = ledger.append(source_events[1], now_ms=1)
    replay = ledger.append(source_events[1], now_ms=2)
    assert not first.replay
    assert replay.replay
    assert first.digest == replay.digest
    assert ledger.count() == 1
    ledger.close()

    reopened = EventLedger(path)
    assert reopened.get(first.event_id) == source_events[1]
    assert reopened.snapshot_bytes().endswith(b"\n")
    conflict = replace(
        source_events[1],
        event_id="gv_" + "a" * 64,
        payload={"message": {"id": 9001, "content": "different"}},
    )
    with pytest.raises(SourceConflict):
        reopened.append(conflict)
    reopened.close()


def test_queue_cursor_is_a_separate_resume_hint(tmp_path):
    ledger = EventLedger(tmp_path / "ledger.sqlite")
    cursor = QueueCursor("queue", "witness", 42, 481)
    ledger.save_queue_cursor(cursor, now_ms=100)
    assert ledger.load_queue_cursor() == cursor
    ledger.clear_queue_cursor()
    assert ledger.load_queue_cursor() is None
    ledger.close()


def test_agent_turn_commits_plan_then_delivery_and_refuses_changed_replay(tmp_path):
    ledger = EventLedger(tmp_path / "ledger.sqlite")
    receipt, created = ledger.begin_agent_turn(
        event_id="gv_" + "1" * 64,
        agent_ref="urn:sophia:agent:sophia",
        request_sha256="2" * 64,
        now_ms=1,
    )
    assert created and receipt.state == "offered"
    plan = {
        "schema": "sophia.grapevine.agent-reply.v1",
        "eventId": receipt.event_id,
        "agentRef": receipt.agent_ref,
        "disposition": "responded",
        "targetId": "coordination",
        "replyToMessageId": 9001,
        "text": "answer",
    }
    assert (
        ledger.record_agent_plan(
            event_id=receipt.event_id, agent_ref=receipt.agent_ref, plan=plan, now_ms=2
        ).state
        == "planned"
    )
    delivered = ledger.commit_agent_delivery(
        event_id=receipt.event_id,
        agent_ref=receipt.agent_ref,
        zulip_message_id=9002,
        now_ms=3,
    )
    assert delivered.state == "sent" and delivered.zulip_message_id == 9002
    replay, created = ledger.begin_agent_turn(
        event_id=receipt.event_id,
        agent_ref=receipt.agent_ref,
        request_sha256="2" * 64,
        now_ms=4,
    )
    assert not created and replay == delivered
    with pytest.raises(SourceConflict):
        ledger.begin_agent_turn(
            event_id=receipt.event_id,
            agent_ref=receipt.agent_ref,
            request_sha256="3" * 64,
            now_ms=5,
        )
    ledger.close()
