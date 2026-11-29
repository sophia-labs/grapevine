"""The fake session host does what the session contract says, so tests against it mean something."""

from __future__ import annotations

import asyncio
import json

import aiohttp
import pytest
from fake_session_host import Answer, FakeSessionHost

BASE = "/o/user:owner/g/grapevine/agent-sessions"
THREAD = "!room:s/$root"


def create(command_id="$e1", client="@ana:s", text="hello", **extra):
    return {
        "agent": {"definitionDocumentId": "doc-1"},
        "threadKey": THREAD,
        "clientId": client,
        "commandId": command_id,
        "text": text,
        **extra,
    }


@pytest.fixture
async def host():
    fake = FakeSessionHost(token="t", keepalive_seconds=0.2)
    await fake.start()
    async with aiohttp.ClientSession(fake.url, headers={"authorization": "Bearer t"}) as http:
        yield fake, http
    await fake.close()


async def post(http, path, body):
    async with http.post(path, json=body) as response:
        return response.status, await response.json()


async def events(http, sid, since=None):
    params = {} if since is None else {"since": str(since)}
    async with http.get(f"{BASE}/{sid}/events", params=params) as response:
        return response.status, await response.json()


async def settled(http, sid, command_id, within=5.0):
    deadline = asyncio.get_running_loop().time() + within
    while asyncio.get_running_loop().time() < deadline:
        _, seen = await events(http, sid)
        ends = [
            e
            for e in seen
            if e["commandId"] == command_id and e["type"] in {"command.completed", "command.failed"}
        ]
        if ends:
            return seen
        await asyncio.sleep(0.05)
    raise AssertionError("never settled")


async def test_create_continue_and_both_idempotencies(host):
    fake, http = host
    status, first = await post(http, BASE, create(budget={"turns": 5, "tokens": 1000}))
    assert status == 202 and first["created"] and first["driver"] == "@ana:s"
    status, again = await post(http, BASE, create(budget={"turns": 5, "tokens": 1000}))
    assert status == 200 and again["duplicate"] and again["sessionId"] == first["sessionId"]
    assert again["created"] is True, "a retry of the creating command says created"
    status, conflict = await post(http, BASE, create(text="something else"))
    assert status == 409 and conflict["code"] == "command_conflict"
    status, chime = await post(http, BASE, create("$e2", client="@ben:s", text="me too"))
    assert status == 202 and not chime["created"] and chime["command"]["kind"] == "chime"
    status, refused = await post(http, BASE, create("$e3", client="@ben:s", kind="prompt"))
    assert status == 409 and refused["code"] == "not_driver"
    other = {**create(), "threadKey": "!room:s/$other"}
    status, elsewhere = await post(http, BASE, other)
    assert status == 409 and elsewhere["code"] == "command_conflict"
    status, odd = await post(http, BASE, {**create("$e9"), "extra": 1})
    assert status == 400 and odd["code"] == "request_invalid"
    async with http.get(
        f"{BASE}/thread", params={"threadKey": THREAD, "definitionDocumentId": "doc-1"}
    ) as response:
        found = await response.json()
    assert found["sessionId"] == first["sessionId"] and found["state"] == "live"
    async with http.get(
        f"{BASE}/thread", params={"threadKey": "!x:s/$y", "builtin": "workspace-chat"}
    ) as response:
        assert response.status == 404 and (await response.json())["code"] == "thread_not_found"
    seen = await settled(http, first["sessionId"], "$e2")
    completed = [e for e in seen if e["type"] == "message.completed"]
    assert [e["commandId"] for e in completed] == ["$e1", "$e2"], "in order, each named"
    assert completed[0]["payload"]["value"]["outcome"] == "reply"


async def test_outcomes_failures_budget_and_cancel(host):
    fake, http = host
    answers = iter(
        [
            Answer(outcome="no_reply"),
            Answer(output="a person, please", outcome="needs_person"),
            Answer(fail="model_key_missing"),
            Answer(output="slow", delay=5),
        ]
    )
    fake.answer = lambda s, c: next(answers)
    _, first = await post(http, BASE, create(budget={"turns": 4, "tokens": 70}))
    sid = first["sessionId"]
    for n in (2, 3, 4):
        await post(http, BASE, create(f"$e{n}"))
    await settled(http, sid, "$e3")
    status, exhausted = await post(http, BASE, create("$e5"))
    assert status == 409 and exhausted["code"] == "budget_exhausted"
    # $e4 is the slow one: cancel ends it at once.
    for _ in range(50):
        if (
            fake.sessions[sid].running is not None
            and fake.sessions[sid].running.command_id == "$e4"
        ):
            break
        await asyncio.sleep(0.05)
    status, _ = await post(
        http, f"{BASE}/{sid}/commands", {"commandId": "x1", "name": "cancel", "clientId": "@b:s"}
    )
    assert status == 202
    seen = await settled(http, sid, "$e4")
    by = {(e["type"], e["commandId"]) for e in seen}
    outcomes = [e["payload"]["value"]["outcome"] for e in seen if e["type"] == "message.completed"]
    assert outcomes == ["no_reply", "needs_person"]
    codes = [e["payload"]["value"]["code"] for e in seen if e["type"] == "turn.failed"]
    assert codes == ["model_key_missing", "cancelled"]
    assert ("budget.exhausted", "$e5") in by
    # Tokens: 20 per answered turn; a turn the remaining tokens cannot admit fails.
    fake2 = fake.sessions[sid]
    assert fake2.tokens_spent == 60


async def test_sse_resume_keepalive_and_an_expired_resume_point(host):
    fake, http = host
    _, first = await post(http, BASE, create())
    sid = first["sessionId"]
    await settled(http, sid, "$e1")
    head = fake.sessions[sid].head
    async with http.get(
        f"{BASE}/{sid}/events",
        headers={"accept": "text/event-stream", "Last-Event-ID": str(head - 2)},
    ) as response:
        lines = []
        while len([x for x in lines if x.startswith("id:")]) < 2 or ":keepalive" not in lines:
            lines.append((await response.content.readline()).decode().strip())
    assert lines[0] == ":ok"
    ids = [int(x.split(":")[1]) for x in lines if x.startswith("id:")]
    assert ids == [head - 1, head]
    data = [json.loads(x[5:]) for x in lines if x.startswith("data:")]
    assert data[-1]["seq"] == head
    fake.prune(sid, head)
    async with http.get(f"{BASE}/{sid}/events", params={"since": "1"}) as response:
        gone = await response.json()
        assert response.status == 410 and gone["code"] == "resume_point_expired"
        assert gone["headSeq"] == head and gone["oldestSeq"] == head
    status, latest = await events(http, sid, head - 1)
    assert status == 200 and [e["seq"] for e in latest] == [head]


async def test_refusals_stand_in_for_the_door(host):
    fake, http = host
    fake.refuse = (404, None)
    async with http.post(BASE, json=create()) as response:
        assert response.status == 404
    fake.refuse = (403, "sessions_grant_required")
    status, body = await post(http, BASE, create())
    assert status == 403 and body["code"] == "sessions_grant_required"


async def test_an_agent_never_drives_and_cancel_with_nothing_running(host):
    fake, http = host
    agent = {"name": "@_grapevine_a:s", "kind": "agent", "agentUri": "urn:sophia:agent:a"}
    status, refused = await post(http, BASE, create(client="@_grapevine_a:s", speaker=agent))
    assert status == 400 and refused["code"] == "request_invalid", (
        "an Agent's create names a driver"
    )
    status, made = await post(
        http, BASE, create(client="@_grapevine_a:s", speaker=agent, driver="@ana:s")
    )
    assert status == 202 and made["driver"] == "@ana:s" and made["command"]["kind"] == "chime"
    sid = made["sessionId"]
    await settled(http, sid, "$e1")
    status, nothing = await post(
        http, f"{BASE}/{sid}/commands", {"commandId": "x", "name": "cancel", "clientId": "@b:s"}
    )
    assert status == 200 and nothing == {
        "command": None,
        "duplicate": False,
        "nothingRunning": True,
        "code": "nothing_running",
    }
    async with http.get(f"{BASE}/{sid}/commands") as response:
        assert (await response.json())["commands"] == [], "the opening message is not a row"
    async with http.get(f"{BASE}/{sid}") as response:
        result = (await response.json())["session"]["result"]
    assert result["status"] == "completed" and result["output"].startswith("heard:")
