"""The Matrix backend against the fake homeserver (written from the spec): transactions recorded
once, mentions become source events, an Agent answers as its own user in a thread, a bounded
backfill on first join, edits and redactions normalised, testimony in ``…:source:matrix``."""

from __future__ import annotations

import asyncio
import json
import socket
from pathlib import Path
from typing import Any

import pytest
from fake_homeserver import FakeHomeserver, Registration

from grapevine.config import Config
from grapevine.ledger import EventLedger
from grapevine.matrix_backend import normalize_matrix_event
from grapevine.projector import project
from grapevine.rdf import materialize, source_graph_iri
from grapevine.service import GrapevineService

SERVER = "sophia.localhost"
AS_TOKEN = "a" * 40
HS_TOKEN = "h" * 40
AGENT = "_grapevine_sophia"
PERSON = f"@vera:{SERVER}"
AGENT_ID = f"@{AGENT}:{SERVER}"


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def matrix_config(homeserver: str, room_id: str, data_dir: Path, port: int) -> Config:
    return Config.from_env(
        {
            "GRAPEVINE_MODE": "local",
            "GRAPEVINE_BACKEND": "matrix",
            "PORT": str(port),
            "DATA_DIR": str(data_dir),
            "GARDEN_SERVICE_HOST": "127.0.0.1",
            "GRAPEVINE_PUBLISH_ENABLED": "false",
            "GRAPEVINE_BACKFILL_LIMIT": "3",
            "MATRIX_HOMESERVER_URL": homeserver,
            "MATRIX_SERVER_NAME": SERVER,
            "MATRIX_AS_TOKEN": AS_TOKEN,
            "MATRIX_HS_TOKEN": HS_TOKEN,
            "GRAPEVINE_MATRIX_AGENTS_JSON": json.dumps(
                [{"localpart": AGENT, "agentRef": "urn:sophia:agent:sophia", "label": "Sophia"}]
            ),
            "GRAPEVINE_MATRIX_ROOMS_JSON": json.dumps(
                [{"id": "general", "roomId": room_id, "label": "General"}]
            ),
        }
    )


class StandInGarden:
    """A test double for the engine: publication is recorded, and the Operation's result is a
    fixed reply built from the request (no Compute, no model)."""

    def __init__(self) -> None:
        self.published: list[tuple[int, str]] = []
        self.invocations: list[dict[str, Any]] = []

    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def bind(self, *, minimum_role: str = "editor") -> str:
        return "owner"

    async def publish(self, events, packet, *, source: str = "zulip"):
        self.published.append((len(events), source))

    async def invoke_operation(self, operation_id: str, body: dict[str, Any]) -> Any:
        self.invocations.append(body)
        return {
            "response": {
                "schema": "sophia.grapevine.agent-reply.v1",
                "eventId": body["trigger"]["eventId"],
                "agentRef": body["trigger"]["agentRef"],
                "disposition": "responded",
                "targetId": body["replyPolicy"]["targetId"],
                "replyToMessageId": body["replyPolicy"]["replyToMessageId"],
                "text": "the fence is fine",
            }
        }


class World:
    async def start(self, tmp_path: Path, *, backfill_messages: int = 0) -> World:
        self.port = free_port()
        self.data_dir = tmp_path / "services" / "grapevine"
        self.hs = FakeHomeserver(
            SERVER,
            Registration(
                url=f"http://127.0.0.1:{self.port}",
                as_token=AS_TOKEN,
                hs_token=HS_TOKEN,
                sender_localpart="_grapevine",
                namespace=rf"@_grapevine_.*:{SERVER}",
            ),
        )
        self.homeserver = await self.hs.start()
        self.room = self.hs.create_room("general", PERSON)
        self.history = [
            self.hs.say(self.room, PERSON, f"earlier {n}") for n in range(backfill_messages)
        ]
        return self

    def service(self) -> GrapevineService:
        config = matrix_config(self.homeserver, self.room, self.data_dir, self.port)
        service = GrapevineService(config)
        self.garden = StandInGarden()
        service.garden = self.garden
        return service

    async def close(self) -> None:
        await self.hs.close()


async def until(predicate, within: float = 10.0) -> None:
    deadline = asyncio.get_running_loop().time() + within
    while not predicate():
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.05)


class Running:
    def __init__(self, service: GrapevineService) -> None:
        self.service = service
        self.stop = asyncio.Event()
        self.task = asyncio.create_task(service.run(self.stop))

    async def ready(self) -> None:
        await until(lambda: self.task.done() or self.service.health.ready)
        if self.task.done():
            self.task.result()

    async def close(self) -> None:
        self.stop.set()
        await asyncio.wait_for(self.task, timeout=10)


def kinds_for(data_dir: Path) -> list[tuple[str, str]]:
    ledger = EventLedger(data_dir / "grapevine.sqlite")
    try:
        return [(event.kind, event.payload["event"]["event_id"]) for event in ledger.events()]
    finally:
        ledger.close()


@pytest.fixture
async def world(tmp_path):
    w = await World().start(tmp_path, backfill_messages=5)
    yield w
    await w.close()


async def test_a_mention_is_recorded_once_and_the_agent_answers_in_a_thread(world):
    run = Running(world.service())
    await run.ready()
    # Start-up: the agent's user exists and is in the room; the bounded backfill took 3 of 5.
    assert AGENT_ID in world.hs.rooms[world.room].members
    # /messages counts events, membership included: the newest 3 events of the room, which here
    # are the last message and the two joins (Grapevine's sender and its agent).
    newest = [event["event_id"] for event in world.hs.events(world.room)][-3:]
    # (The ledger orders by origin_server_ts; events in the same millisecond have no order.)
    assert sorted(eid for _, eid in kinds_for(world.data_dir)) == sorted(newest)
    assert world.history[-1] in newest and world.history[-2] not in newest

    world.hs.lose_next_ack()  # the homeserver will push this transaction twice
    asked = world.hs.say(world.room, PERSON, "Sophia, look at the fence", mentions=(AGENT_ID,))
    await until(
        lambda: any(
            e["sender"] == AGENT_ID and e["type"] == "m.room.message"
            for e in world.hs.events(world.room)
        )
    )
    await until(
        lambda: (
            sum(1 for txn, ids, status in world.hs.pushed if asked in ids and status == 200) == 2
        )
    )
    await run.close()

    # The retried transaction was a no-op: the message is in the ledger once.
    assert [eid for kind, eid in kinds_for(world.data_dir)].count(asked) == 1
    # One Agent turn, and the reply went into a thread rooted on the message, as the agent's user.
    assert len(world.garden.invocations) == 1
    assert world.garden.invocations[0]["replyPolicy"]["replyToMessageId"] == asked
    reply = next(
        e
        for e in world.hs.events(world.room)
        if e["sender"] == AGENT_ID and e["type"] == "m.room.message"
    )
    assert reply["content"]["body"] == "the fence is fine"
    assert reply["content"]["m.relates_to"]["rel_type"] == "m.thread"
    assert reply["content"]["m.relates_to"]["event_id"] == asked
    assert reply["content"]["m.relates_to"]["m.in_reply_to"]["event_id"] == asked
    # The agent's own reply, pushed back, is testimony but never a new turn.
    await asyncio.sleep(0)
    assert len(world.garden.invocations) == 1
    assert world.garden.published and all(
        source == "matrix" for _, source in world.garden.published
    )


async def test_edits_and_redactions_are_normalised_and_a_restart_does_not_backfill_again(world):
    run = Running(world.service())
    await run.ready()
    said = world.hs.say(world.room, PERSON, "first words")
    edited = world.hs.edit(world.room, PERSON, said, "better words")
    gone = world.hs.redact(world.room, PERSON, said)
    await until(lambda: gone in [eid for _, eid in kinds_for(world.data_dir)])
    await run.close()
    kinds = dict((eid, kind) for kind, eid in kinds_for(world.data_dir))
    assert kinds[said] == "matrix.message.upsert"
    assert kinds[edited] == "matrix.message.edit"
    assert kinds[gone] == "matrix.message.redact"
    messages_calls = sum(1 for call in world.hs.calls if call.endswith("/messages"))

    # A restart: the room is not backfilled again, and nothing is recorded twice.
    before = kinds_for(world.data_dir)
    run = Running(world.service())
    await run.ready()
    await run.close()
    assert sum(1 for call in world.hs.calls if call.endswith("/messages")) == messages_calls
    assert kinds_for(world.data_dir) == before


async def test_a_message_without_a_mention_starts_no_turn_and_a_bad_hs_token_is_refused(world):
    run = Running(world.service())
    await run.ready()
    plain = world.hs.say(world.room, PERSON, "just talking")
    await until(lambda: plain in [eid for _, eid in kinds_for(world.data_dir)])
    import aiohttp

    async with aiohttp.ClientSession() as session:
        async with session.put(
            f"http://127.0.0.1:{world.port}/_matrix/app/v1/transactions/999",
            headers={"authorization": "Bearer wrong"},
            json={"events": []},
        ) as response:
            assert response.status == 403
            assert (await response.json())["errcode"] == "M_FORBIDDEN"
    await run.close()
    assert world.garden.invocations == []


def test_testimony_is_deterministic_and_lands_in_the_matrix_source_lane():
    raw = {
        "event_id": "$1fake",
        "type": "m.room.message",
        "room_id": f"!general:{SERVER}",
        "sender": PERSON,
        "origin_server_ts": 1_784_938_800_000,
        "content": {"msgtype": "m.text", "body": "hello"},
    }
    first = normalize_matrix_event(
        {**raw, "unsigned": {"age": 5}}, graph_id="grapevine", server_name=SERVER
    )
    again = normalize_matrix_event(
        {**raw, "unsigned": {"age": 900}}, graph_id="grapevine", server_name=SERVER
    )
    assert first is not None and again is not None
    assert first.digest == again.digest, "unsigned (age) must not change the testimony"
    assert (
        source_graph_iri("grapevine", "matrix")
        == "urn:mnemosyne:local:graph:grapevine:source:matrix"
    )

    bundle = materialize([first], project([first]), lane="matrix")
    assert bundle.source_graph_iri.endswith(":source:matrix")
    assert any("MatrixSourceEvent" in triple for triple in bundle.source)
    assert (
        normalize_matrix_event(
            {**raw, "type": "m.room.topic", "state_key": ""}, graph_id="g", server_name=SERVER
        )
        is None
    )


def test_the_matrix_settings_refuse_what_does_not_belong(tmp_path):
    good = matrix_config("http://127.0.0.1:1", f"!general:{SERVER}", tmp_path, 47012)
    assert good.backend == "matrix" and good.realm_id == SERVER and good.zulip_site == ""
    assert good.matrix is not None and good.matrix.agents[0].localpart == AGENT
    base = {
        "GRAPEVINE_MODE": "local",
        "GRAPEVINE_BACKEND": "matrix",
        "DATA_DIR": str(tmp_path),
        "GRAPEVINE_PUBLISH_ENABLED": "false",
        "MATRIX_HOMESERVER_URL": "http://127.0.0.1:1",
        "MATRIX_SERVER_NAME": SERVER,
        "MATRIX_AS_TOKEN": AS_TOKEN,
        "MATRIX_HS_TOKEN": HS_TOKEN,
    }
    with pytest.raises(ValueError, match="Zulip setting"):
        Config.from_env({**base, "ZULIP_SITE": "https://x.zulipchat.com"})
    with pytest.raises(ValueError, match="two different 32"):
        Config.from_env({**base, "MATRIX_HS_TOKEN": AS_TOKEN})
    outside = json.dumps([{"localpart": "sophia", "agentRef": "urn:sophia:agent:x"}])
    with pytest.raises(ValueError, match="namespace"):
        Config.from_env({**base, "GRAPEVINE_MATRIX_AGENTS_JSON": outside})


async def test_an_event_redacted_before_delivery_arrives_redacted_and_marked(world):
    run = Running(world.service())
    await run.ready()
    world.hs.pause_delivery()
    said = world.hs.say(world.room, PERSON, "soon gone")
    gone = world.hs.redact(world.room, PERSON, said)
    world.hs.resume_delivery()
    await until(lambda: gone in [eid for _, eid in kinds_for(world.data_dir)])
    await run.close()
    ledger = EventLedger(world.data_dir / "grapevine.sqlite")
    try:
        events = {e.payload["event"]["event_id"]: e for e in ledger.events()}
    finally:
        ledger.close()
    assert events[said].kind == "matrix.message.upsert"
    assert events[said].payload["event"]["content"] == {}
    assert events[said].payload["event"]["grapevine_redacted"] is True
    assert events[gone].kind == "matrix.message.redact"
