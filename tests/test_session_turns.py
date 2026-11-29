"""Session turns against the fake session host: a thread is one session per Agent, each reply a
command, the session's events said in the thread."""

from __future__ import annotations

import asyncio
import time

import pytest
from fake_session_host import Answer
from session_stack import AGENT_A, SAM, VERA, A, B, Stack

from grapevine.conduct import COMMAND_KEY
from grapevine.session_turns import command_id_for, thread_key_for


@pytest.fixture
async def stack(tmp_path):
    s = Stack(tmp_path)
    s.rules()
    await s.start_chat()
    try:
        yield s
    finally:
        await s.close()


async def test_a_mention_is_a_command_and_its_reply_is_said_in_the_thread(stack):
    service = await stack.start_grapevine()
    root = stack.say("general", "A, is the fence holding?", mentions=(A,))
    reply = (await stack.until("the reply", lambda: stack.said_by("general", root, A)))[0]
    assert reply["content"]["body"] == "heard: A, is the fence holding?"
    assert reply["content"]["m.relates_to"]["event_id"] == root
    command_id = command_id_for(
        next(e for e in service.ledger.events() if e.payload["event"]["event_id"] == root).event_id,
        AGENT_A,
    )
    assert reply["content"][COMMAND_KEY] == command_id
    [created] = [c for c in stack.host.commands_named("prompt")]
    assert created.command_id == command_id and created.client_id == VERA
    thread = service.ledger.session_thread(created.session_id)
    assert thread["thread_key"] == thread_key_for(stack.rooms["general"], root)
    assert service.ledger.session_command(command_id)["state"] == "completed"
    assert service.health.payload()["replies"] == "sessions"
    assert stack.garden.invocations == [], "no Operation ran"
    # A second message in the thread continues the same session.
    stack.say("general", "A, and the gate?", mentions=(A,), thread=root)
    await stack.until("the second reply", lambda: len(stack.said_by("general", root, A)) == 2)
    assert len(stack.host.sessions) == 1


async def test_a_slow_agent_in_one_room_holds_up_no_other(stack):
    async def answer(session, command):
        slow = "slow" in command.payload["text"]
        return Answer(output="done " + command.payload["text"], delay=3.0 if slow else 0)

    stack.host.answer = answer
    await stack.start_grapevine()
    slow_root = stack.say("general", "A, a slow one", mentions=(A,))
    await asyncio.sleep(0.3)
    fast_root = stack.say("kitchen", "A, a quick one", mentions=(A,))
    started = time.monotonic()
    await stack.until("the quick reply", lambda: stack.said_by("kitchen", fast_root, A))
    quick = time.monotonic() - started
    assert not stack.said_by("general", slow_root, A), "the slow one is still running"
    await stack.until("the slow reply", lambda: stack.said_by("general", slow_root, A), within=10)
    assert quick < 2.0, quick


async def test_outcomes_and_failures_as_the_room_sees_them(stack):
    answers = {
        "quiet": Answer(outcome="no_reply"),
        "person": Answer(output="I need a person for this.", outcome="needs_person"),
        "key": Answer(fail="model_key_missing"),
        "broken": Answer(fail="internal"),
    }
    stack.host.answer = lambda s, c: answers[c.payload["text"].split()[-1]]
    service = await stack.start_grapevine()
    roots = {name: stack.say("general", f"A, {name}", mentions=(A,)) for name in answers}
    for name, root in roots.items():
        await stack.until(
            name,
            lambda r=root: service.ledger.session_commands(
                thread_key=thread_key_for(stack.rooms["general"], r), states=("completed", "failed")
            ),
        )
    await stack.quiet("general", roots["broken"], 0.5)
    assert stack.said_by("general", roots["quiet"], A) == [], "no_reply says nothing"
    [asked] = stack.said_by("general", roots["person"], A)
    assert asked["content"]["body"] == "I need a person for this."
    assert VERA in asked["content"]["m.mentions"]["user_ids"], "needs_person mentions the driver"
    [key] = stack.said_by("general", roots["key"], A)
    assert "no model key is set up" in key["content"]["body"]
    assert "gardend chat key set" in key["content"]["body"]
    [broken] = stack.said_by("general", roots["broken"], A)
    assert "something went wrong in Sophia Compute" in broken["content"]["body"]


async def test_a_redelivered_message_is_one_command_and_one_reply(stack):
    service = await stack.start_grapevine()
    root = stack.say("general", "A, once", mentions=(A,))
    await stack.until("the reply", lambda: stack.said_by("general", root, A))
    source = next(e for e in service.ledger.events() if e.payload["event"]["event_id"] == root)
    await service._invoke_agents([source])  # as if the homeserver delivered it again
    await asyncio.sleep(0.5)
    assert len(stack.said_by("general", root, A)) == 1
    assert len(stack.host.commands_named("prompt")) == 1
    assert B not in {e["sender"] for e in stack.thread("general", root)}


async def test_someone_else_in_the_thread_chimes_and_the_starter_still_drives(stack):
    await stack.start_grapevine()
    root = stack.say("general", "A, my question", mentions=(A,))
    await stack.until("the reply", lambda: stack.said_by("general", root, A))
    stack.say("general", "A, mine too", who=SAM, mentions=(A,), thread=root)
    await stack.until("the second reply", lambda: len(stack.said_by("general", root, A)) == 2)
    [session] = stack.host.sessions.values()
    assert session.driver == VERA
    assert [(c.name, c.client_id) for c in session.commands.values()] == [
        ("prompt", VERA),
        ("chime", SAM),
    ]
