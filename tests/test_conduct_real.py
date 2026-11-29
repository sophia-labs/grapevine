"""Conduct against a real engine and Sophia Compute, when ``GRAPEVINE_TEST_GARDEND`` and
``GRAPEVINE_TEST_COMPUTE`` are set; the chat side is the spec-written fake homeserver.

Two Agents, A and B, are each answered by a program workflow (no model) that always mentions the
other: a deterministic endless volley. The rules are written into the graph by the owner and read
by Grapevine at each decision; every trip is one line in the thread and a gv:BreakerTrip in the
graph. Grapevine holds a token with the narrow grapevine grant on the one graph.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import time
from pathlib import Path

import aiohttp
import pytest
from fake_homeserver import FakeHomeserver, Registration

from grapevine.conduct_gate import home_iri, room_iri, trips_graph
from grapevine.config import Config
from grapevine.garden import term_text
from grapevine.local_setup import local_setup, program_text_reply
from grapevine.service import GrapevineService

ENGINE = os.environ.get("GRAPEVINE_TEST_GARDEND", "")
COMPUTE = os.environ.get("GRAPEVINE_TEST_COMPUTE", "")
SERVER = "sophia.localhost"
AS_TOKEN, HS_TOKEN = "a" * 40, "h" * 40
A, B = f"@_grapevine_a:{SERVER}", f"@_grapevine_b:{SERVER}"
AGENT_A, AGENT_B = "urn:sophia:agent:a", "urn:sophia:agent:b"
VERA = f"@vera:{SERVER}"
SENDER = f"@_grapevine:{SERVER}"
GV = "http://mnemosyne.dev/grapevine#"
HOUSE = "urn:sophia:conduct:house"

pytestmark = pytest.mark.skipif(
    not (
        ENGINE and Path(ENGINE).is_file() and COMPUTE and (Path(COMPUTE) / "service.json").is_file()
    ),
    reason="set GRAPEVINE_TEST_GARDEND and GRAPEVINE_TEST_COMPUTE to run conduct for real",
)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Engine:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.home = root / "home"
        self.services = root / "services"
        self.services.mkdir(parents=True)
        (self.services / "choreograph").symlink_to(Path(COMPUTE).resolve())
        self.env = {
            "PATH": os.environ["PATH"],
            "HOME": str(root),
            "GARDEN_SERVICES_DIR": str(self.services),
        }
        self.port = free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.log = open(root / "engine.log", "wb")  # noqa: SIM115 (closed in stop)
        self.process = subprocess.Popen(  # noqa: ASYNC220 (the engine under test)
            [ENGINE, "serve", "--profile", str(self.home), "--port", str(self.port)],
            env=self.env,
            stdout=self.log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def cli(self, *args: str) -> str:
        return subprocess.run(  # noqa: ASYNC221 (test set-up)
            [ENGINE, *args, "--profile", str(self.home)],
            env=self.env,
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        ).stdout

    async def call(self, method: str, path: str, body=None, token: str | None = None):
        async with aiohttp.ClientSession() as session:
            async with session.request(
                method,
                self.url + path,
                json=body,
                headers={"authorization": f"Bearer {token or self.key}"},
            ) as response:
                return response.status, await response.json(content_type=None)

    async def ready(self) -> None:
        for _ in range(300):
            assert self.process.poll() is None, (self.root / "engine.log").read_text()[-2000:]
            if (self.home / "selfhost-key.json").exists():  # noqa: ASYNC240
                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.get(self.url + "/health") as response:
                            if response.status == 200:
                                break
                except aiohttp.ClientError:
                    pass
            await asyncio.sleep(0.1)
        self.key = json.loads((self.home / "selfhost-key.json").read_text())["key"]  # noqa: ASYNC240

    async def owner_update(self, update: str) -> None:
        status, body = await self.call(
            "POST", "/o/user:owner/g/grapevine/api/sparql/update", {"update": update}
        )
        assert status == 200, body

    async def select(self, query: str) -> list[dict]:
        status, body = await self.call(
            "POST", "/o/user:owner/g/grapevine/api/sparql/query", {"query": query}
        )
        assert status == 200, body
        return body.get("rows", [])

    def stop(self) -> None:
        try:
            os.killpg(self.process.pid, signal.SIGTERM)
            self.process.wait(timeout=30)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            os.killpg(self.process.pid, signal.SIGKILL)
            self.process.wait(timeout=10)
        self.log.close()


USER_RDF = "urn:mnemosyne:local:graph:grapevine:user:rdf"


async def set_conduct(engine: Engine, subject: str, conduct: str, values: dict) -> None:
    """The owner writes a rule set and binds it (replacing what that set said before)."""
    body = " ; ".join(
        f"<{GV}{name}> {json.dumps(value) if isinstance(value, str) else value}"
        for name, value in values.items()
    )
    await engine.owner_update(
        f"DELETE {{ GRAPH <{USER_RDF}> {{ <{conduct}> ?p ?o }} }} "
        f"WHERE {{ GRAPH <{USER_RDF}> {{ <{conduct}> ?p ?o }} }};\n"
        f"INSERT DATA {{ GRAPH <{USER_RDF}> {{ <{subject}> <{GV}conduct> <{conduct}> . "
        f"<{conduct}> a <{GV}Conduct> ; {body} . }} }}"
    )


async def clear_conduct(engine: Engine) -> None:
    await engine.owner_update(
        f"DELETE {{ GRAPH <{USER_RDF}> {{ ?s ?p ?o }} }} WHERE {{ GRAPH <{USER_RDF}> {{ ?s ?p ?o "
        f"FILTER(?p = <{GV}conduct> || EXISTS {{ ?s a <{GV}Conduct> }}) }} }}"
    )


class Chat:
    def __init__(self, hs: FakeHomeserver, room: str) -> None:
        self.hs, self.room = hs, room

    def thread(self, root: str) -> list[dict]:
        return [
            e
            for e in self.hs.events(self.room)
            if e["type"] == "m.room.message"
            and (
                e["event_id"] == root
                or e["content"].get("m.relates_to", {}).get("event_id") == root
            )
        ]

    def agent_turns(self, root: str) -> list[dict]:
        return [e for e in self.thread(root) if e["sender"] in (A, B)]

    def notices(self, root: str) -> list[dict]:
        return [e for e in self.thread(root) if e["sender"] == SENDER]

    async def settle(self, root: str, quiet: float = 2.5, within: float = 90) -> None:
        """Wait until the thread has been quiet for ``quiet`` seconds."""
        deadline = time.monotonic() + within
        last, since = len(self.thread(root)), time.monotonic()
        while time.monotonic() < deadline:
            await asyncio.sleep(0.2)
            now = len(self.thread(root))
            if now != last:
                last, since = now, time.monotonic()
            elif time.monotonic() - since >= quiet:
                return
        raise AssertionError("the thread never went quiet")


async def trips(engine: Engine) -> list[dict]:
    rows = await engine.select(
        f"SELECT ?trip ?rule ?limit ?count ?thread WHERE {{ GRAPH <{trips_graph('grapevine')}> {{ "
        f"?trip a <{GV}BreakerTrip> ; <{GV}rule> ?rule ; <{GV}count> ?count ; "
        f"<{GV}thread> ?thread . "
        f"OPTIONAL {{ ?trip <{GV}limit> ?limit }} }} }}"
    )

    def text(value):
        value = value.get("value", value) if isinstance(value, dict) else value
        value = str(value)
        return value.split('"')[1] if value.startswith('"') else value

    return [{k: text(v) for k, v in row.items()} for row in rows]


@pytest.fixture
async def stack(tmp_path):
    engine = Engine(tmp_path / "e")
    try:
        await engine.ready()
        for op, other in (("grapevine.volley-a", B), ("grapevine.volley-b", A)):
            await local_setup(
                engine.url,
                engine.key,
                "grapevine",
                reply=program_text_reply(
                    op,
                    f'"{other} your turn (" + policy.replyToMessageId + ")"',
                    "Always hand the turn to the other Agent (a test program)",
                ),
            )
        engine.cli("service", "enable", "choreograph")
        for _ in range(240):
            _, status = await engine.call("GET", "/api/services/choreograph/status")
            if (status.get("health") or {}).get("ok"):
                break
            await asyncio.sleep(0.5)
        token = json.loads(
            engine.cli(
                "token",
                "create",
                "--label",
                "gv",
                "--grant",
                "grapevine",
                "--graph",
                "grapevine",
                "--json",
            )
        )["token"]
        port = free_port()
        hs = FakeHomeserver(
            SERVER,
            Registration(
                url=f"http://127.0.0.1:{port}",
                as_token=AS_TOKEN,
                hs_token=HS_TOKEN,
                sender_localpart="_grapevine",
                namespace=rf"@_grapevine_.*:{SERVER}",
            ),
        )
        homeserver = await hs.start()
        room = hs.create_room("general", VERA)
        config = Config.from_env(
            {
                "GRAPEVINE_MODE": "local",
                "GRAPEVINE_BACKEND": "matrix",
                "PORT": str(port),
                "DATA_DIR": str(tmp_path / "gv"),
                "GARDEN_SERVICE_HOST": "127.0.0.1",
                "GARDEN_LOOPBACK_API_URL": engine.url,
                "GRAPEVINE_ENGINE_TOKEN": token,
                "GRAPEVINE_BACKFILL_LIMIT": "0",
                "MATRIX_HOMESERVER_URL": homeserver,
                "MATRIX_SERVER_NAME": SERVER,
                "MATRIX_AS_TOKEN": AS_TOKEN,
                "MATRIX_HS_TOKEN": HS_TOKEN,
                "GRAPEVINE_MATRIX_AGENTS_JSON": json.dumps(
                    [
                        {
                            "localpart": "_grapevine_a",
                            "agentRef": AGENT_A,
                            "operationId": "grapevine.volley-a",
                        },
                        {
                            "localpart": "_grapevine_b",
                            "agentRef": AGENT_B,
                            "operationId": "grapevine.volley-b",
                        },
                    ]
                ),
                "GRAPEVINE_MATRIX_ROOMS_JSON": json.dumps([{"id": "general", "roomId": room}]),
            }
        )
        service = GrapevineService(config)
        stop = asyncio.Event()
        task = asyncio.create_task(service.run(stop))
        for _ in range(300):
            if task.done():
                task.result()
            if service.health.ready:
                break
            await asyncio.sleep(0.1)
        try:
            yield engine, Chat(hs, room), service
        finally:
            stop.set()
            await asyncio.wait_for(task, timeout=30)
            await hs.close()
    finally:
        engine.stop()


async def start_volley(chat: Chat, text: str = "A, start") -> str:
    return chat.hs.say(chat.room, VERA, text, mentions=(A,))


async def test_with_the_default_rules_a_volley_stops_at_the_limit_and_a_person_resets_it(stack):
    engine, chat, _ = stack
    root = await start_volley(chat)
    await chat.settle(root, quiet=7)  # the default minSecondsBetweenTurns is 5
    turns, notices = chat.agent_turns(root), chat.notices(root)
    assert [t["sender"] for t in turns] == [A, B, A, B], "four volleys, then the breaker"
    assert [n["content"]["body"] for n in notices] == [
        "I have stopped: 4 turns of two agents answering each other. Reply here to continue."
    ]
    assert notices[0]["content"]["m.mentions"] == {}, "a notice mentions nobody"
    kept = [t for t in await trips(engine) if t["thread"] == root]
    assert len(kept) == 1 and kept[0]["rule"] == "maxPairVolleys" and kept[0]["limit"] == "4"
    # A person speaks in the thread: the counters start again, and it stops again at the limit.
    chat.hs.say(chat.room, VERA, "A, once more", mentions=(A,), thread_root=root)
    await chat.settle(root, quiet=7)
    assert len(chat.agent_turns(root)) == 8 and len(chat.notices(root)) == 2


async def test_never_stops_the_first_agent_to_agent_turn_and_an_agent_rule_beats_the_room(stack):
    engine, chat, _ = stack
    await set_conduct(engine, home_iri("grapevine"), HOUSE, {"minSecondsBetweenTurns": 0})
    await set_conduct(
        engine, room_iri("general"), "urn:sophia:conduct:room", {"agentsMayAddressAgents": "never"}
    )
    root = await start_volley(chat)
    await chat.settle(root)
    assert [t["sender"] for t in chat.agent_turns(root)] == [A], "the person's ask is answered"
    assert chat.notices(root)[0]["content"]["body"].startswith(
        "I have stopped: agents may not address each other here"
    )
    # The room allows six volleys; B's own rule allows two: B's stricter rule wins for B.
    await set_conduct(
        engine,
        room_iri("general"),
        "urn:sophia:conduct:room",
        {"agentsMayAddressAgents": "always", "maxPairVolleys": 6},
    )
    await set_conduct(engine, AGENT_B, "urn:sophia:conduct:b", {"maxPairVolleys": 2})
    root = await start_volley(chat)
    await chat.settle(root)
    assert [t["sender"] for t in chat.agent_turns(root)] == [A, B, A]
    kept = [t for t in await trips(engine) if t["thread"] == root]
    assert kept[0]["rule"] == "maxPairVolleys" and kept[0]["limit"] == "2"


async def test_a_change_in_the_graph_changes_where_it_stops_without_a_restart(stack):
    engine, chat, _ = stack
    await set_conduct(
        engine,
        home_iri("grapevine"),
        HOUSE,
        {
            "minSecondsBetweenTurns": 1,
            "maxPairVolleys": 30,
            "maxAgentTurnsWithoutPerson": 30,
            "repeatLimit": 30,
        },
    )
    root = await start_volley(chat)
    for _ in range(200):
        if len(chat.agent_turns(root)) >= 4:
            break
        await asyncio.sleep(0.1)
    await set_conduct(
        engine,
        home_iri("grapevine"),
        HOUSE,
        {
            "minSecondsBetweenTurns": 1,
            "maxPairVolleys": 5,
            "maxAgentTurnsWithoutPerson": 30,
            "repeatLimit": 30,
        },
    )
    await chat.settle(root)
    turns = len(chat.agent_turns(root))
    assert 5 <= turns <= 6, (
        turns,
        await trips(engine),
    )  # stopped at the new limit (one turn may have been under way)
    kept = [t for t in await trips(engine) if t["thread"] == root]
    assert kept and kept[0]["limit"] == "5"


async def test_stop_from_a_person_ends_it_at_once_and_notices_never_trigger(stack):
    engine, chat, _ = stack
    await set_conduct(
        engine,
        home_iri("grapevine"),
        HOUSE,
        {
            "minSecondsBetweenTurns": 1,
            "maxPairVolleys": 30,
            "maxAgentTurnsWithoutPerson": 30,
            "repeatLimit": 30,
        },
    )
    root = await start_volley(chat)
    for _ in range(200):
        if len(chat.agent_turns(root)) >= 2:
            break
        await asyncio.sleep(0.1)
    chat.hs.say(chat.room, VERA, "stop", thread_root=root)
    await chat.settle(root)
    stopped_at = len(chat.agent_turns(root))
    assert stopped_at <= 3, stopped_at
    notices = chat.notices(root)
    assert [n["content"]["body"] for n in notices] == ["Stopped, as asked. Reply here to continue."]
    await asyncio.sleep(3)
    assert len(chat.agent_turns(root)) == stopped_at, "nothing answered the notice"
    kept = [t for t in await trips(engine) if t["thread"] == root]
    assert [t["rule"] for t in kept] == ["stop"]


async def test_rules_planted_outside_the_owner_graph_never_loosen_the_breaker(stack):
    """The owner's home set says only "no pause"; every other rule is the default (four
    volleys). Wide-open sets for the home, the room and both Agents, written into another named
    graph of the chat's graph, would be read as given values and open the thread: they change
    nothing. Sophia Compute's ``:projection:session`` is a reserved graph: the SPARQL door
    refuses it even to the owner (only the engine's consented lane writes there), so it is
    planted in the unit test (test_conduct_gate.py)."""
    engine, chat, _ = stack
    await set_conduct(engine, home_iri("grapevine"), HOUSE, {"minSecondsBetweenTurns": 0})
    loose = (
        f"<{GV}maxPairVolleys> 30 ; <{GV}maxAgentTurnsWithoutPerson> 30 ; "
        f'<{GV}agentsMayAddressAgents> "always" ; <{GV}minSecondsBetweenTurns> 0'
    )
    subjects = (home_iri("grapevine"), room_iri("general"), AGENT_A, AGENT_B)
    triples = " ".join(
        f"<{subject}> <{GV}conduct> <urn:planted:{n}> . <urn:planted:{n}> {loose} ."
        for n, subject in enumerate(subjects)
    )

    def plant(graph: str) -> str:
        return (
            f"INSERT DATA {{ GRAPH <{graph}> {{ {triples} <{HOUSE}> <{GV}maxPairVolleys> 30 . }} }}"
        )

    session = "urn:mnemosyne:local:graph:grapevine:projection:session"
    status, body = await engine.call(
        "POST", "/o/user:owner/g/grapevine/api/sparql/update", {"update": plant(session)}
    )
    assert status == 400 and "reserved" in body.get("error", ""), (status, body)
    elsewhere = "urn:example:elsewhere"
    await engine.owner_update(plant(elsewhere))
    seen = await engine.select(
        f"SELECT DISTINCT ?g WHERE {{ GRAPH ?g {{ ?s <{GV}maxPairVolleys> 30 }} }}"
    )
    assert {term_text(row["g"]) for row in seen} == {elsewhere}, "the loose sets are there"
    root = await start_volley(chat)
    await chat.settle(root)
    assert [t["sender"] for t in chat.agent_turns(root)] == [A, B, A, B]
    kept = [t for t in await trips(engine) if t["thread"] == root]
    assert len(kept) == 1 and kept[0]["rule"] == "maxPairVolleys" and kept[0]["limit"] == "4"
