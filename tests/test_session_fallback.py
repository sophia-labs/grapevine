"""Sessions when the door serves them, the Operation path when it does not: decided per turn,
said once in the log, and shown in /healthz."""

from __future__ import annotations

import logging
import time

import aiohttp
import pytest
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


async def healthz(stack) -> dict:
    async with aiohttp.ClientSession() as http:
        async with http.get(f"http://127.0.0.1:{stack.port}/healthz") as response:
            return await response.json()


REFUSALS = [
    ((404, None), "the engine or Sophia Compute has no session route"),
    ((403, "sessions_grant_required"), "Grapevine's grant does not include agent sessions"),
    ((503, "service_not_ready"), "Sophia Compute is starting"),
    ((503, "service_not_installed"), "Sophia Compute is not installed"),
    ((503, "service_unavailable"), "Sophia Compute is not running"),
    ((502, "service_transport_failed"), "the engine could not reach Sophia Compute"),
]


@pytest.mark.parametrize("refusal,reason", REFUSALS)
async def test_without_sessions_the_operation_answers_and_healthz_says_why(
    stack, refusal, reason, caplog
):
    stack.host.refuse = refusal
    service = await stack.start_grapevine()
    caplog.set_level(logging.WARNING, logger="grapevine.session_turns")
    roots = []
    for n in range(2):
        roots.append(stack.say("general", f"A, number {n}", mentions=(A,)))
        await stack.until(f"reply {n}", lambda r=roots[-1]: stack.said_by("general", r, A))
    for root in roots:
        assert stack.said_by("general", root, A)[0]["content"]["body"] == "the Operation answered"
    assert len(stack.garden.invocations) == 2
    health = await healthz(stack)
    assert health["replies"] == "operations" and health["replies_reason"] == reason
    said = [r.getMessage() for r in caplog.records if r.getMessage().startswith("replies:")]
    assert said == [f"replies: operations ({reason})"], "said once"
    event = next(e for e in service.ledger.events() if e.payload["event"]["event_id"] == roots[0])
    assert service.ledger.session_command(command_id_for(event.event_id, AGENT_A))["state"] == (
        "operation"
    )
    # The door serves sessions again: the next turn is a session command, and healthz says so.
    stack.host.refuse = None
    root = stack.say("general", "A, now?", mentions=(A,))
    await stack.until("the session reply", lambda: stack.said_by("general", root, A))
    assert stack.said_by("general", root, A)[0]["content"]["body"] == "heard: A, now?"
    assert len(stack.garden.invocations) == 2
    health = await healthz(stack)
    assert health["replies"] == "sessions"


async def test_sessions_then_the_operation_when_the_door_stops_serving_them(stack):
    await stack.start_grapevine()
    root = stack.say("general", "A, one", mentions=(A,))
    await stack.until("the session reply", lambda: stack.said_by("general", root, A))
    assert (await healthz(stack))["replies"] == "sessions"
    stack.host.refuse = (404, None)  # an engine without the routes (a downgrade)
    stack.say("general", "A, two", mentions=(A,), thread=root)
    await stack.until("the second reply", lambda: len(stack.said_by("general", root, A)) == 2)
    assert stack.said_by("general", root, A)[1]["content"]["body"] == "the Operation answered"
    health = await healthz(stack)
    assert health["replies"] == "operations"
    assert health["replies_reason"] == "the engine or Sophia Compute has no session route"


async def test_on_the_operation_path_a_slow_room_holds_up_no_other(stack):
    stack.host.refuse = (404, None)
    stack.garden.slow_rooms = {"general"}
    await stack.start_grapevine()
    slow = stack.say("general", "A, slow", mentions=(A,))
    fast = stack.say("kitchen", "A, quick", mentions=(A,))
    started = time.monotonic()
    await stack.until("the quick reply", lambda: stack.said_by("kitchen", fast, A))
    assert time.monotonic() - started < 2.0
    assert not stack.said_by("general", slow, A)
    await stack.until("the slow reply", lambda: stack.said_by("general", slow, A), within=10)
