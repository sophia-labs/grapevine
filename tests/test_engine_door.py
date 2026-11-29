"""Testimony through the engine's door, when ``GRAPEVINE_TEST_GARDEND`` names a local engine
whose door serves SPARQL under a bound address (gardend b38b22e or newer).

The engine runs on a temporary home and a free port with one graph, ``grapevine``; Grapevine,
in local mode with publication on, holds a token minted for that graph only. For each backend
(Matrix against the fake homeserver, Zulip against the fake Zulip) a message becomes source
testimony in its lane (``…:source:matrix``, ``…:source:zulip``), checked by a SPARQL query
through the same door, and absent from the other lane.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
from pathlib import Path

import aiohttp
import pytest
from fake_zulip import BOT_EMAIL, BOT_KEY, FakeZulip
from test_matrix import PERSON, World, matrix_config

from grapevine.config import Config
from grapevine.service import GrapevineService

ENGINE = os.environ.get("GRAPEVINE_TEST_GARDEND", "")
GV = "http://mnemosyne.dev/grapevine#"

pytestmark = pytest.mark.skipif(
    not (ENGINE and Path(ENGINE).is_file()),
    reason="set GRAPEVINE_TEST_GARDEND to a local engine with SPARQL under its door",
)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.fixture
async def engine(tmp_path):
    home = tmp_path / "home"
    port = free_port()
    log = open(tmp_path / "engine.log", "wb")  # noqa: SIM115, ASYNC230 (test set-up)
    process = subprocess.Popen(  # noqa: ASYNC220 (the engine under test)
        [ENGINE, "serve", "--profile", str(home), "--port", str(port)],
        env={"PATH": os.environ["PATH"], "HOME": str(tmp_path), "SOPHIA_HOME": str(home)},
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        async with aiohttp.ClientSession() as session:
            for _ in range(300):
                assert process.poll() is None, (tmp_path / "engine.log").read_text()[-2000:]
                try:
                    async with session.get(f"{url}/health") as response:
                        if response.status == 200 and (home / "selfhost-key.json").exists():  # noqa: ASYNC240
                            break
                except aiohttp.ClientError:
                    pass
                await asyncio.sleep(0.1)
            key = json.loads((home / "selfhost-key.json").read_text())["key"]  # noqa: ASYNC240
            headers = {"authorization": f"Bearer {key}"}
            async with session.post(
                f"{url}/graphs",
                headers=headers,
                json={"graph_id": "grapevine", "title": "Grapevine"},
            ) as response:
                assert response.status < 300, await response.text()
            for _ in range(100):
                async with session.post(
                    f"{url}/o/user:owner/g/grapevine/activate", headers=headers, json={}
                ) as response:
                    if response.status == 200:
                        break
                await asyncio.sleep(0.1)
        minted = subprocess.run(  # noqa: ASYNC221 (test set-up)
            [
                ENGINE,
                "token",
                "create",
                "--label",
                "grapevine",
                "--grant",
                "session-all",
                "--graph",
                "grapevine",
                "--json",
                "--profile",
                str(home),
            ],
            env={"PATH": os.environ["PATH"], "HOME": str(tmp_path)},
            capture_output=True,
            check=True,
        )
        token = json.loads(minted.stdout)["token"]
        yield {"url": url, "token": token, "key": key, "pid": process.pid}
    finally:
        try:
            os.killpg(process.pid, signal.SIGTERM)
            process.wait(timeout=30)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=10)
        log.close()


async def lane_events(url: str, token: str, lane: str) -> set[str]:
    """Source events in a lane, read through the door with Grapevine's own token."""
    graph = f"urn:mnemosyne:local:graph:grapevine:source:{lane}"
    kind = f"{GV}{lane.title()}SourceEvent"
    query = f"SELECT ?id WHERE {{ GRAPH <{graph}> {{ ?s a <{kind}> ; <{GV}eventId> ?id }} }}"
    async with aiohttp.ClientSession() as session:
        async with session.post(
            f"{url}/o/user:owner/g/grapevine/api/sparql/query",
            headers={"authorization": f"Bearer {token}"},
            json={"query": query},
        ) as response:
            body = await response.json()
            assert response.status == 200, body
    ids = set()
    for row in body.get("rows", []):
        value = row.get("id") if isinstance(row, dict) else None
        if isinstance(value, dict):
            value = value.get("value")
        if isinstance(value, str):
            ids.add(value.strip('"'))
    return ids


async def run_until(service: GrapevineService, predicate, within: float = 20.0) -> None:
    stop = asyncio.Event()
    task = asyncio.create_task(service.run(stop))
    try:
        deadline = asyncio.get_running_loop().time() + within
        while not await predicate():
            if task.done():
                task.result()
            assert asyncio.get_running_loop().time() < deadline, "timed out"
            await asyncio.sleep(0.2)
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=15)


async def test_matrix_testimony_lands_in_the_matrix_lane_through_the_door(engine, tmp_path):
    world = await World().start(tmp_path, backfill_messages=1)
    try:
        base = matrix_config(world.homeserver, world.room, world.data_dir, world.port)
        config = Config.from_env(
            {
                "GRAPEVINE_MODE": "local",
                "GRAPEVINE_BACKEND": "matrix",
                "PORT": str(world.port),
                "DATA_DIR": str(world.data_dir),
                "GARDEN_LOOPBACK_API_URL": engine["url"],
                "GRAPEVINE_ENGINE_TOKEN": engine["token"],
                "GRAPEVINE_BACKFILL_LIMIT": "3",
                "MATRIX_HOMESERVER_URL": world.homeserver,
                "MATRIX_SERVER_NAME": base.matrix.server_name,
                "MATRIX_AS_TOKEN": base.matrix.as_token,
                "MATRIX_HS_TOKEN": base.matrix.hs_token,
                "GRAPEVINE_MATRIX_AGENTS_JSON": json.dumps(
                    [{"localpart": "_grapevine_sophia", "agentRef": "urn:sophia:agent:sophia"}]
                ),
                "GRAPEVINE_MATRIX_ROOMS_JSON": json.dumps(
                    [{"id": "general", "roomId": world.room}]
                ),
            }
        )
        service = GrapevineService(config)
        said: list[str] = []

        async def published() -> bool:
            if service.health.ready and not said:
                said.append(world.hs.say(world.room, PERSON, "into the graph"))
            ledger_ids = {e.event_id for e in service.ledger.events()} if said else set()
            lane = await lane_events(engine["url"], engine["token"], "matrix")
            mine = [
                e.event_id
                for e in service.ledger.events()
                if said and e.payload.get("event", {}).get("event_id") == said[0]
            ]
            return bool(mine) and mine[0] in lane and ledger_ids <= lane

        await run_until(service, published, within=30)
        lane = await lane_events(engine["url"], engine["token"], "matrix")
        print(f"engine pid {engine['pid']}: matrix lane holds {len(lane)} events, said {said[0]}")
        assert not await lane_events(engine["url"], engine["token"], "zulip")
    finally:
        await world.close()


async def test_zulip_testimony_lands_in_the_zulip_lane_through_the_door(engine, tmp_path):
    zulip = FakeZulip(longpoll_seconds=0.3)
    site = await zulip.start()
    try:
        data_dir = tmp_path / "zulip-grapevine"
        config = Config.from_env(
            {
                "GRAPEVINE_MODE": "local",
                "PORT": str(free_port()),
                "DATA_DIR": str(data_dir),
                "GARDEN_LOOPBACK_API_URL": engine["url"],
                "GRAPEVINE_ENGINE_TOKEN": engine["token"],
                "ZULIP_SITE": site,
                "ZULIP_EMAIL": BOT_EMAIL,
                "ZULIP_API_KEY": BOT_KEY,
                "GRAPEVINE_BACKFILL_LIMIT": "3",
            }
        )
        service = GrapevineService(config)
        posted: list[int] = []

        async def published() -> bool:
            if service.health.zulip_connected and not posted:
                posted.append(
                    zulip.post(sender="vera@example.com", stream="agents", topic="t", content="hi")
                )
            if not posted:
                return False
            ledger = {e.event_id for e in service.ledger.events()}
            lane = await lane_events(engine["url"], engine["token"], "zulip")
            has_message = any(
                e.payload.get("message", {}).get("id") == posted[0] for e in service.ledger.events()
            )
            return has_message and ledger <= lane

        await run_until(service, published, within=30)
        lane = await lane_events(engine["url"], engine["token"], "zulip")
        print(f"engine pid {engine['pid']}: zulip lane holds {len(lane)} events")
        assert not await lane_events(engine["url"], engine["token"], "matrix")
    finally:
        await zulip.close()
