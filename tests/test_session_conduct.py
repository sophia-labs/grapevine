"""Conduct over session turns, against the fake session host: the breakers count commands, the
token budget is the thread's usage, "stop" cancels the running turn."""

from __future__ import annotations

import asyncio

import pytest
from fake_session_host import Answer
from session_stack import AGENT_A, SENDER, VERA, A, B, Stack

from grapevine.session_turns import thread_key_for


@pytest.fixture
async def stack(tmp_path):
    s = Stack(tmp_path)
    await s.start_chat()
    try:
        yield s
    finally:
        await s.close()


def volley(session, command):
    """Each Agent hands the turn to the other: a deterministic endless volley."""
    other = B if session.agent_key.endswith("agent-a") else A
    return Answer(output=f"{other} your turn ({command.command_id[-6:]})")


async def test_a_volley_between_two_agents_trips_max_pair_volleys_counted_by_command(stack):
    stack.rules(maxPairVolleys=3)
    stack.host.answer = volley
    service = await stack.start_grapevine()
    root = stack.say("general", "A, start", mentions=(A,))
    await stack.until("the trip", lambda: stack.said_by("general", root, SENDER), within=20)
    await stack.quiet("general", root, 1.0)
    assert [e["sender"] for e in stack.said_by("general", root, A, B)] == [A, B, A]
    [notice] = stack.said_by("general", root, SENDER)
    assert notice["content"]["body"] == (
        "I have stopped: 3 turns of two agents answering each other. Reply here to continue."
    )
    sent = [c for s in stack.host.sessions.values() for c in s.commands.values()]
    assert len(sent) == 3, "the fourth turn was never sent"
    b_session = next(s for s in stack.host.sessions.values() if s.agent_key.endswith("agent-b"))
    assert b_session.driver == VERA, "the person who started the thread drives every session"
    [chime] = b_session.commands.values()
    assert chime.client_id == A and chime.name == "chime", "an Agent's message is a chime"
    assert chime.request["speaker"] == {"name": A, "kind": "agent", "agentUri": AGENT_A}
    # The commands' state in the ledger: three answered, the fourth refused by conduct.
    states = sorted(
        c["state"]
        for c in service.ledger.session_commands(
            thread_key=thread_key_for(stack.rooms["general"], root)
        )
    )
    assert states == ["completed", "completed", "completed", "refused"]


async def test_the_token_budget_is_the_threads_usage_and_the_sessions_budget(stack):
    stack.rules(threadTokenBudget=60, maxAgentTurnsPerThread=40)
    service = await stack.start_grapevine()  # each answer costs 20 tokens (fake's usage)
    root = stack.say("general", "A, one", mentions=(A,))
    await stack.until("the first", lambda: stack.said_by("general", root, A))
    for n, text in enumerate(("A, two", "A, three"), start=2):
        stack.say("general", text, mentions=(A,), thread=root)
        await stack.until(text, lambda n=n: len(stack.said_by("general", root, A)) == n)
    key = thread_key_for(stack.rooms["general"], root)
    assert service.ledger.thread_tokens(key) == 60
    stack.say("general", "A, four", mentions=(A,), thread=root)
    await stack.until("the trip", lambda: stack.said_by("general", root, SENDER))
    [notice] = stack.said_by("general", root, SENDER)
    assert notice["content"]["body"] == (
        "I have stopped: this thread has used its budget of 60 tokens. Start a new thread to go on."
    )
    [session] = stack.host.sessions.values()
    assert (session.turns_limit, session.tokens_limit) == (40, 60), "passed as the session budget"
    assert len(session.commands) == 3 and session.tokens_spent == 60


async def test_the_host_refusing_for_its_budget_is_said_plainly(stack):
    stack.rules(maxAgentTurnsPerThread=1)
    await stack.start_grapevine()
    root = stack.say("general", "A, one", mentions=(A,))
    await stack.until("the first", lambda: stack.said_by("general", root, A))
    # A person's ask resets Grapevine's counters, but the session's budget is the thread's
    # whole life: Sophia Compute refuses the message at submission, and the room is told.
    stack.say("general", "A, two", mentions=(A,), thread=root)
    await stack.until("the line", lambda: len(stack.said_by("general", root, A)) == 2)
    line = stack.said_by("general", root, A)[1]["content"]
    assert line["body"] == (
        "I have stopped: this thread's budget is spent. Start a new thread to go on."
    )
    assert line["org.sophia.grapevine.notice"] == "turn-failed", "a notice: never a turn"
    assert stack.said_by("general", root, SENDER) == []


async def test_stop_cancels_the_running_turn_and_holds_the_thread(stack):
    stack.rules()
    stack.host.answer = lambda s, c: Answer(output="too late", delay=10)
    service = await stack.start_grapevine()
    root = stack.say("general", "A, take your time", mentions=(A,))
    await stack.until(
        "the turn running",
        lambda: any(s.running is not None for s in stack.host.sessions.values()),
    )
    stack.say("general", "stop", thread=root)
    await stack.until("the cancel", lambda: stack.host.commands_named("cancel"))
    key = thread_key_for(stack.rooms["general"], root)
    await stack.until(
        "the command settled",
        lambda: service.ledger.session_commands(thread_key=key, states=("failed",)),
    )
    await asyncio.sleep(0.5)
    assert stack.said_by("general", root, A) == [], "nothing said for a cancelled turn"
    assert [e["content"]["body"] for e in stack.said_by("general", root, SENDER)] == [
        "Stopped, as asked. Reply here to continue."
    ]
    [command] = service.ledger.session_commands(thread_key=key, states=("failed",))
    assert command["outcome"] == "cancelled"
    # The thread waited for a person: a person's ask is answered again.
    stack.host.answer = lambda s, c: Answer(output="back")
    stack.say("general", "A, go on", mentions=(A,), thread=root, who=VERA)
    await stack.until("a reply after a person", lambda: stack.said_by("general", root, A))
