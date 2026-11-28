"""The fake homeserver's scenarios against a real Tuwunel, when one is given.

    GRAPEVINE_TEST_TUWUNEL=/path/to/tuwunel uv run pytest tests/test_matrix_real.py

The homeserver runs as this user, on 127.0.0.1 and a free port, federation off, registration by
a generated token only, from a config written by ``matrix_provision`` into a temporary
directory, and is stopped (its whole process group) at the end. Without the variable the test
is skipped.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
from pathlib import Path
from typing import Any

import aiohttp
import pytest

from grapevine.config import Config
from grapevine.ledger import EventLedger
from grapevine.matrix_provision import (
    MatrixSecrets,
    grapevine_settings,
    provision,
    render_homeserver_config,
    write_owner_only,
)
from grapevine.service import GrapevineService

SERVER = "sophia.localhost"
AGENT = "_grapevine_sophia"
AGENT_ID = f"@{AGENT}:{SERVER}"
BINARY = os.environ.get("GRAPEVINE_TEST_TUWUNEL", "")

pytestmark = pytest.mark.skipif(
    not (BINARY and Path(BINARY).is_file()),
    reason="set GRAPEVINE_TEST_TUWUNEL to a Tuwunel binary to run against a real homeserver",
)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class StandInGarden:
    """Records publication; answers the Operation with a fixed reply (no Compute, no model)."""

    def __init__(self) -> None:
        self.invocations: list[dict[str, Any]] = []
        self.published: list[str] = []

    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def bind(self, *, minimum_role: str = "editor") -> str:
        return "owner"

    async def publish(self, events, packet, *, source: str = "zulip"):
        self.published.append(source)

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


async def until(predicate, within: float = 20.0) -> None:
    deadline = asyncio.get_running_loop().time() + within
    while not await predicate():
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.1)


@pytest.fixture
async def homeserver(tmp_path):
    hs_port, gv_port = free_port(), free_port()
    secrets = MatrixSecrets.generate()
    config = tmp_path / "matrix" / "tuwunel.toml"
    write_owner_only(
        config,
        render_homeserver_config(
            server_name=SERVER,
            database_path=tmp_path / "matrix" / "db",
            port=hs_port,
            appservice_url=f"http://127.0.0.1:{gv_port}",
            secrets=secrets,
        ),
    )
    log = open(tmp_path / "tuwunel.log", "wb")  # noqa: SIM115, ASYNC230 (test set-up)
    process = subprocess.Popen(  # noqa: ASYNC220 (test set-up: the homeserver under test)
        [BINARY, "-c", str(config)],
        env={"PATH": "/usr/bin:/bin", "HOME": str(tmp_path)},
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    url = f"http://127.0.0.1:{hs_port}"
    try:
        async with aiohttp.ClientSession() as session:

            async def up() -> bool:
                if process.poll() is not None:
                    raise AssertionError(
                        f"tuwunel exited: {(tmp_path / 'tuwunel.log').read_text()[-2000:]}"
                    )
                try:
                    async with session.get(f"{url}/_matrix/client/versions") as response:
                        return response.status == 200
                except aiohttp.ClientError:
                    return False

            await until(up, within=60)
        yield {
            "url": url,
            "secrets": secrets,
            "gv_port": gv_port,
            "pid": process.pid,
            "log": tmp_path / "tuwunel.log",
        }
    finally:
        try:
            os.killpg(process.pid, signal.SIGTERM)
            process.wait(timeout=20)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=10)
        log.close()


async def owner_call(url: str, token: str, method: str, path: str, body: Any = None) -> dict:
    async with aiohttp.ClientSession() as session:
        async with session.request(
            method,
            f"{url}{path}",
            headers={"authorization": f"Bearer {token}"},
            data=None if body is None else json.dumps(body),
        ) as response:
            payload = await response.json()
            assert response.status == 200, (path, response.status, payload)
            return payload


async def test_the_fake_homeserver_scenarios_hold_on_a_real_tuwunel(homeserver, tmp_path):
    url, secrets = homeserver["url"], homeserver["secrets"]
    done = await provision(url, server_name=SERVER, secrets=secrets, agents=[AGENT])
    owner = done.owner_access_token
    room = done.room_id
    quote = __import__("urllib.parse").parse.quote
    send = lambda txn, content: owner_call(  # noqa: E731
        url,
        owner,
        "PUT",
        f"/_matrix/client/v3/rooms/{quote(room, safe='')}/send/m.room.message/{txn}",
        content,
    )
    for n in range(5):
        await send(f"early-{n}", {"msgtype": "m.text", "body": f"earlier {n}"})

    settings = grapevine_settings(
        homeserver=url,
        server_name=SERVER,
        secrets=secrets,
        room_id=room,
        agents=[{"localpart": AGENT, "agentRef": "urn:sophia:agent:sophia", "label": "Sophia"}],
    )
    data_dir = tmp_path / "services" / "grapevine"
    config = Config.from_env(
        {
            **settings,
            "PORT": str(homeserver["gv_port"]),
            "DATA_DIR": str(data_dir),
            "GRAPEVINE_PUBLISH_ENABLED": "false",
            "GRAPEVINE_BACKFILL_LIMIT": "3",
        }
    )
    service = GrapevineService(config)
    garden = StandInGarden()
    service.garden = garden
    # Fault injection: the first delivery of each transaction is answered 500, so the real
    # homeserver must retry it with the same id.
    original = service.backend._transaction
    refused: dict[str, int] = {}
    seen: list[str] = []

    raw_bodies: list[Any] = []

    async def flaky(request):
        txn = request.match_info["txn_id"]
        seen.append(txn)
        raw_bodies.append(await request.json())
        if txn not in refused:
            refused[txn] = 1
            from aiohttp import web

            return web.json_response({"errcode": "M_UNKNOWN"}, status=500)
        return await original(request)

    service.backend._transaction = flaky
    stop = asyncio.Event()
    task = asyncio.create_task(service.run(stop))

    def ledger_rows():
        ledger = EventLedger(data_dir / "grapevine.sqlite")
        try:
            return [
                (e.kind, e.payload["event"]["event_id"], e.payload["event"])
                for e in ledger.events()
            ]
        finally:
            ledger.close()

    async def ready() -> bool:
        if task.done():
            task.result()
        return service.health.ready

    await until(ready, within=30)
    backfilled = ledger_rows()
    asked = (
        await send(
            "ask-1",
            {
                "msgtype": "m.text",
                "body": "Sophia, look at the fence",
                "m.mentions": {"user_ids": [AGENT_ID]},
            },
        )
    )["event_id"]

    async def replied() -> bool:
        page = await owner_call(
            url,
            owner,
            "GET",
            f"/_matrix/client/v3/rooms/{quote(room, safe='')}/messages?dir=b&limit=20",
        )
        return any(
            e.get("sender") == AGENT_ID and e.get("type") == "m.room.message" for e in page["chunk"]
        )

    await until(replied, within=30)
    edited = (
        await send(
            "edit-1",
            {
                "msgtype": "m.text",
                "body": "* Sophia, look at the gate",
                "m.new_content": {"msgtype": "m.text", "body": "Sophia, look at the gate"},
                "m.relates_to": {"rel_type": "m.replace", "event_id": asked},
            },
        )
    )["event_id"]

    async def edit_recorded() -> bool:
        return edited in [eid for _, eid, _ in ledger_rows()]

    # Wait for the edit to be recorded before redacting it: a transaction delivered after the
    # redaction carries the event already redacted (observed on Tuwunel 2.1.0).
    await until(edit_recorded, within=30)
    gone = (
        await owner_call(
            url,
            owner,
            "PUT",
            f"/_matrix/client/v3/rooms/{quote(room, safe='')}/redact/"
            f"{quote(edited, safe='')}/red-1",
            {"reason": "test"},
        )
    )["event_id"]

    async def recorded() -> bool:
        return gone in [eid for _, eid, _ in ledger_rows()]

    await until(recorded, within=30)
    stop.set()
    await asyncio.wait_for(task, timeout=15)

    # Probes of two more assumptions: registering an existing user, and a repeated send.
    from grapevine.matrix_api import MatrixClient, MatrixError

    probe = MatrixClient(url, as_token=secrets.as_token, server_name=SERVER)
    try:
        try:
            await probe._request(
                "POST",
                "/_matrix/client/v3/register",
                body={
                    "type": "m.login.application_service",
                    "username": AGENT,
                    "inhibit_login": True,
                },
            )
            register_again = "accepted"
        except MatrixError as error:
            register_again = f"{error.status} {error.errcode}"
        content = {"msgtype": "m.text", "body": "said once"}
        first = await probe.send(room, "probe-1", content, user_id=AGENT_ID)
        second = await probe.send(room, "probe-1", content, user_id=AGENT_ID)
    finally:
        await probe.close()

    rows = ledger_rows()
    kinds = {eid: kind for kind, eid, _ in rows}
    report = {
        "backfilled": [(kind, raw.get("type")) for kind, _, raw in backfilled],
        "transactions_seen": seen,
        "retried": sorted({t for t in seen if seen.count(t) > 1}),
        "asked_count": [eid for _, eid, _ in rows].count(asked),
        "kinds": {eid: kinds[eid] for eid in (asked, edited, gone)},
        "invocations": len(garden.invocations),
        "redaction_shape": next(raw for _, eid, raw in rows if eid == gone),
        "pushed_event_keys": sorted(
            {k for body in raw_bodies for e in body.get("events", []) for k in e}
        ),
        "pushed_top_level_keys": sorted({k for body in raw_bodies for k in body}),
        "pushed_unsigned_keys": sorted(
            {
                k
                for body in raw_bodies
                for e in body.get("events", [])
                for k in e.get("unsigned", {})
            }
        ),
        "events_per_transaction": [len(body.get("events", [])) for body in raw_bodies],
        "register_existing_user": register_again,
        "repeated_send_same_event": first == second,
    }
    (tmp_path.parent / "real-report.json").write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps(report, indent=2, default=str))
    assert len(backfilled) <= 3
    assert report["retried"], "the homeserver retried no transaction"
    assert report["asked_count"] == 1
    assert kinds[asked] == "matrix.message.upsert"
    assert kinds[edited] == "matrix.message.edit"
    assert kinds[gone] == "matrix.message.redact"
    assert len(garden.invocations) == 1
    page = await owner_call(
        url,
        owner,
        "GET",
        f"/_matrix/client/v3/rooms/{quote(room, safe='')}/messages?dir=b&limit=30",
    )
    reply = next(
        e
        for e in page["chunk"]
        if e.get("sender") == AGENT_ID and e.get("content", {}).get("body") == "the fence is fine"
    )
    relation = reply["content"]["m.relates_to"]
    assert relation["rel_type"] == "m.thread" and relation["event_id"] == asked
    assert relation["m.in_reply_to"]["event_id"] == asked
