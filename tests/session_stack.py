"""A whole local Grapevine against fakes: the spec-written homeserver, the fake session host
(the engine's door to Sophia Compute's sessions), and an in-process garden (conduct rules as
quads; the Operation path scripted). Used by the session tests."""

from __future__ import annotations

import asyncio
import json
import socket
import time
from pathlib import Path
from typing import Any

from fake_homeserver import FakeHomeserver, Registration
from fake_session_host import FakeSessionHost
from test_conduct_gate import FakeGarden, rule_set

from grapevine.conduct_gate import home_iri, owner_graph
from grapevine.config import Config
from grapevine.garden import GardenClient
from grapevine.service import GrapevineService

SERVER = "sophia.localhost"
AS_TOKEN, HS_TOKEN = "a" * 40, "h" * 40
A, B = f"@_grapevine_a:{SERVER}", f"@_grapevine_b:{SERVER}"
AGENT_A, AGENT_B = "urn:sophia:agent:a", "urn:sophia:agent:b"
VERA, SAM = f"@vera:{SERVER}", f"@sam:{SERVER}"
SENDER = f"@_grapevine:{SERVER}"
TOKEN = "t" * 40
OWNER = owner_graph("grapevine")


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Garden(FakeGarden):
    """The engine as Grapevine's garden client sees it, in process."""

    route_prefix = "/o/user:owner/g/grapevine"

    def __init__(self) -> None:
        super().__init__()
        self.invocations: list[dict[str, Any]] = []
        self.operation_text = "the Operation answered"
        self.slow_rooms: set[str] = set()

    async def start(self) -> None: ...
    async def close(self) -> None: ...

    async def bind(self, *, minimum_role: str = "editor") -> str:
        return "viewer"

    async def publish(self, events, packet, *, source: str = "zulip"):
        return None

    async def invoke_operation(self, operation_id: str, body: dict[str, Any]) -> Any:
        self.invocations.append(body)
        if body["replyPolicy"]["targetId"] in self.slow_rooms:
            await asyncio.sleep(3.0)
        return {
            "response": {
                "schema": "sophia.grapevine.agent-reply.v1",
                "eventId": body["trigger"]["eventId"],
                "agentRef": body["trigger"]["agentRef"],
                "disposition": "responded",
                "targetId": body["replyPolicy"]["targetId"],
                "replyToMessageId": body["replyPolicy"]["replyToMessageId"],
                "text": self.operation_text,
            }
        }


class Stack:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.garden = Garden()
        self.host = FakeSessionHost(token=TOKEN, keepalive_seconds=0.3)
        self.hs: FakeHomeserver | None = None
        self.service: GrapevineService | None = None
        self.task: asyncio.Task | None = None
        self.stop_event: asyncio.Event | None = None
        self.rooms: dict[str, str] = {}
        self.port = free_port()

    def rules(self, **values: Any) -> None:
        """The owner's home rules (no pause between turns unless said)."""
        values.setdefault("minSecondsBetweenTurns", 0)
        self.garden.quads = {q for q in self.garden.quads if q[2] != "urn:sophia:conduct:house"}
        self.garden.quads = {q for q in self.garden.quads if q[1] != "urn:sophia:conduct:house"}
        rule_set(self.garden, OWNER, home_iri("grapevine"), "urn:sophia:conduct:house", **values)

    async def start_chat(self) -> None:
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
        for name in ("general", "kitchen"):
            self.rooms[name] = self.hs.create_room(name, VERA, SAM)
        await self.host.start()

    def config(self) -> Config:
        return Config.from_env(
            {
                "GRAPEVINE_MODE": "local",
                "GRAPEVINE_BACKEND": "matrix",
                "PORT": str(self.port),
                "DATA_DIR": str(self.root / "gv"),
                "GARDEN_SERVICE_HOST": "127.0.0.1",
                "GARDEN_LOOPBACK_API_URL": self.host.url,
                "GRAPEVINE_ENGINE_TOKEN": TOKEN,
                "GRAPEVINE_BACKFILL_LIMIT": "0",
                "MATRIX_HOMESERVER_URL": self.homeserver,
                "MATRIX_SERVER_NAME": SERVER,
                "MATRIX_AS_TOKEN": AS_TOKEN,
                "MATRIX_HS_TOKEN": HS_TOKEN,
                "GRAPEVINE_MATRIX_AGENTS_JSON": json.dumps(
                    [
                        {
                            "localpart": "_grapevine_a",
                            "agentRef": AGENT_A,
                            "definitionDocumentId": "agent-a",
                        },
                        {
                            "localpart": "_grapevine_b",
                            "agentRef": AGENT_B,
                            "definitionDocumentId": "agent-b",
                        },
                    ]
                ),
                "GRAPEVINE_MATRIX_ROOMS_JSON": json.dumps(
                    [{"id": name, "roomId": room} for name, room in self.rooms.items()]
                ),
            }
        )

    async def start_grapevine(self) -> GrapevineService:
        garden = self.garden

        class Service(GrapevineService):
            def _garden_client(self, owner: str):  # noqa: ARG002
                return garden

        async def local_owner(*_args, **_kwargs) -> str:
            return "user:owner"

        GardenClient.local_owner = staticmethod(local_owner)  # type: ignore[method-assign]
        self.service = Service(self.config())
        self.stop_event = asyncio.Event()
        self.task = asyncio.create_task(self.service.run(self.stop_event))
        for _ in range(300):
            if self.task.done():
                self.task.result()
            if self.service.health.ready:
                return self.service
            await asyncio.sleep(0.05)
        raise AssertionError("Grapevine did not become ready")

    async def stop_grapevine(self) -> None:
        if self.task is not None and self.stop_event is not None:
            self.stop_event.set()
            await asyncio.wait_for(self.task, timeout=30)
            self.task = None

    async def kill_grapevine(self) -> None:
        """As near a crash as one process allows: the service's task is cancelled where it is,
        nothing is flushed or said on the way out, and its ledger is closed."""
        assert self.task is not None and self.service is not None
        self.task.cancel()
        try:
            await self.task
        except BaseException:  # noqa: BLE001
            pass
        for worker in list(self.service._workers.values()):
            worker.cancel()
        if self.service.sessions is not None:
            for reader in list(self.service.sessions.readers.values()):
                reader.cancel()
            await self.service.sessions.host.close()
        await self.service._stop_health()
        try:
            self.service.ledger.close()
        except Exception:  # noqa: BLE001
            pass
        self.task = None

    async def close(self) -> None:
        if self.task is not None:
            await self.stop_grapevine()
        await self.host.close()
        if self.hs is not None:
            await self.hs.close()

    # ---- the chat, as seen in the homeserver
    def thread(self, room: str, root: str) -> list[dict[str, Any]]:
        assert self.hs is not None
        return [
            e
            for e in self.hs.events(self.rooms[room])
            if e["type"] == "m.room.message"
            and (
                e["event_id"] == root
                or e["content"].get("m.relates_to", {}).get("event_id") == root
            )
        ]

    def said_by(self, room: str, root: str, *who: str) -> list[dict[str, Any]]:
        return [e for e in self.thread(room, root) if e["sender"] in who]

    def say(self, room: str, text: str, *, who: str = VERA, mentions=(), thread=None) -> str:
        assert self.hs is not None
        return self.hs.say(self.rooms[room], who, text, mentions=mentions, thread_root=thread)

    async def until(self, what: str, check, within: float = 15.0):
        deadline = time.monotonic() + within
        while time.monotonic() < deadline:
            value = check()
            if value:
                return value
            await asyncio.sleep(0.05)
        raise AssertionError(f"timed out waiting for {what}")

    async def quiet(self, room: str, root: str, seconds: float = 1.0, within: float = 30.0):
        deadline = time.monotonic() + within
        last, since = len(self.thread(room, root)), time.monotonic()
        while time.monotonic() < deadline:
            await asyncio.sleep(0.05)
            now = len(self.thread(room, root))
            if now != last:
                last, since = now, time.monotonic()
            elif time.monotonic() - since >= seconds:
                return
        raise AssertionError("the thread never went quiet")
