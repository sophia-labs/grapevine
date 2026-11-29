"""A Grapevine restart mid-turn, against the fake session host: whatever completed while it was
down is said once, commands not yet accepted are sent again under the same commandId, turns not
yet decided are taken, and an expired resume point is rebuilt. Nothing is said twice, nothing is
lost.

The "kill" cancels the service's task where it is, in this process: nothing is said or flushed on
the way out, and every ledger write so far is already committed (SQLite, synchronous=FULL).
"""

from __future__ import annotations

import asyncio

import pytest
from fake_session_host import Answer
from session_stack import AGENT_A, A, Stack

from grapevine.session_turns import command_id_for


@pytest.fixture
async def stack(tmp_path):
    s = Stack(tmp_path)
    s.rules()
    await s.start_chat()
    try:
        yield s
    finally:
        await s.close()


def event_id(service, matrix_id: str) -> str:
    return next(
        e.event_id for e in service.ledger.events() if e.payload["event"]["event_id"] == matrix_id
    )


async def running(stack) -> None:
    await stack.until(
        "a turn running", lambda: any(s.running for s in stack.host.sessions.values())
    )


async def test_what_completed_while_grapevine_was_down_is_said_once(stack):
    stack.host.answer = lambda s, c: Answer(output="answered while you were away", delay=1.5)
    service = await stack.start_grapevine()
    root = stack.say("general", "A, a long one", mentions=(A,))
    await running(stack)
    command_id = command_id_for(event_id(service, root), AGENT_A)
    await stack.kill_grapevine()
    [session] = stack.host.sessions.values()
    await stack.until("the turn done", lambda: session.commands[command_id].state == "completed")
    assert stack.said_by("general", root, A) == [], "nothing said while Grapevine was down"
    service = await stack.start_grapevine()
    await stack.until("the reply", lambda: stack.said_by("general", root, A))
    await stack.quiet("general", root, 1.0)
    [reply] = stack.said_by("general", root, A)
    assert reply["content"]["body"] == "answered while you were away"
    assert service.ledger.session_command(command_id)["state"] == "completed"
    resumed = [since for sid, since in stack.host.streams_opened if sid == session.session_id]
    assert resumed[-1] not in (None, "", "0"), "the stream was resumed, not read from the start"


async def test_a_reply_said_but_not_recorded_is_not_said_again(stack):
    """The narrowest crash: the message went out, the ledger did not yet know. The send is the
    same transaction again (keyed by session and command), so the homeserver keeps one."""
    service = await stack.start_grapevine()
    root = stack.say("general", "A, hello", mentions=(A,))
    await stack.until("the reply", lambda: stack.said_by("general", root, A))
    command_id = command_id_for(event_id(service, root), AGENT_A)
    [session] = stack.host.sessions.values()
    await stack.kill_grapevine()
    from grapevine.ledger import EventLedger

    ledger = EventLedger(stack.root / "gv" / "grapevine.sqlite")
    ledger.update_session_command(command_id, state="sent", said_ref=None)
    with ledger._connection:
        ledger._connection.execute("UPDATE session_threads SET last_seq = 0")
    ledger.close()
    service = await stack.start_grapevine()
    await stack.until(
        "the command settled again",
        lambda: service.ledger.session_command(command_id)["state"] == "completed",
    )
    await stack.quiet("general", root, 1.0)
    assert len(stack.said_by("general", root, A)) == 1
    assert len(session.commands) == 1


async def test_a_command_in_flight_is_sent_again_under_the_same_command_id(stack):
    stack.host.create_gate = asyncio.Event()
    service = await stack.start_grapevine()
    root = stack.say("general", "A, are you there?", mentions=(A,))
    await stack.until("the create in flight", lambda: stack.host.requests)
    await asyncio.sleep(0.2)
    command_id = command_id_for(event_id(service, root), AGENT_A)
    assert service.ledger.session_command(command_id)["state"] == "unsent"
    await stack.kill_grapevine()
    stack.host.create_gate.set()  # the host takes it after the client is gone (or never)
    await asyncio.sleep(0.3)
    service = await stack.start_grapevine()
    await stack.until("the reply", lambda: stack.said_by("general", root, A))
    await stack.quiet("general", root, 1.0)
    assert len(stack.said_by("general", root, A)) == 1
    creates = [
        r for r in stack.host.requests if r[0] == "POST" and r[1].endswith("/agent-sessions")
    ]
    assert len(creates) == 2, "sent once before the restart and once after"
    prompts = stack.host.commands_named("prompt")
    assert [c.command_id for c in prompts] == [command_id], "one command, the same id"


async def test_a_turn_not_yet_decided_is_taken_after_a_restart(stack):
    stack.rules(minSecondsBetweenTurns=3)
    service = await stack.start_grapevine()
    root = stack.say("general", "A, one", mentions=(A,))
    await stack.until("the first reply", lambda: stack.said_by("general", root, A))
    second = stack.say("general", "A, two", mentions=(A,), thread=root)
    await stack.until(
        "the second turn waiting",
        lambda: (
            any(
                c["state"] == "pending"
                for c in service.ledger.session_commands()
                if c["event_id"] != event_id(service, root)
            )
            if any(e.payload["event"]["event_id"] == second for e in service.ledger.events())
            else False
        ),
    )
    await stack.kill_grapevine()
    service = await stack.start_grapevine()
    await stack.until("the second reply", lambda: len(stack.said_by("general", root, A)) == 2)
    await stack.quiet("general", root, 1.0)
    assert len(stack.said_by("general", root, A)) == 2


async def test_an_expired_resume_point_is_rebuilt_from_the_commands(stack):
    stack.host.answer = lambda s, c: Answer(output="kept in the record", delay=1.0)
    service = await stack.start_grapevine()
    root = stack.say("general", "A, remember this", mentions=(A,))
    await running(stack)
    command_id = command_id_for(event_id(service, root), AGENT_A)
    await stack.kill_grapevine()
    [session] = stack.host.sessions.values()
    await stack.until("the turn done", lambda: session.commands[command_id].state == "completed")
    stack.host.prune(session.session_id, session.head)  # only the newest event is kept
    service = await stack.start_grapevine()
    await stack.until("the reply", lambda: stack.said_by("general", root, A))
    await stack.quiet("general", root, 1.0)
    [reply] = stack.said_by("general", root, A)
    assert reply["content"]["body"] == "kept in the record"
    assert [sid for sid, _ in stack.host.expired] == [session.session_id], "it was a 410"
    assert service.ledger.session_thread(session.session_id)["last_seq"] == session.head
