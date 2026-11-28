"""The first half of the local milestone, against the fake Zulip server.

A message in one stream that mentions the bot lands in the ledger as a source event, exactly once
across a restart of Grapevine, with a bounded backfill. Local mode, no publication (the engine half
comes later)."""

from __future__ import annotations

import asyncio
import socket
from pathlib import Path

import pytest
from fake_zulip import BOT_EMAIL, BOT_ID, BOT_KEY, FakeZulip

from grapevine.config import Config
from grapevine.ledger import EventLedger
from grapevine.projector import project
from grapevine.service import GrapevineService


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def local_config(site: str, data_dir: Path, *, backfill: int = 3) -> Config:
    return Config.from_env(
        {
            "GRAPEVINE_MODE": "local",
            "PORT": str(free_port()),
            "DATA_DIR": str(data_dir),
            "GARDEN_SERVICE_HOST": "127.0.0.1",
            "ZULIP_SITE": site,
            "ZULIP_EMAIL": BOT_EMAIL,
            "ZULIP_API_KEY": BOT_KEY,
            "GRAPEVINE_PUBLISH_ENABLED": "false",
            "GRAPEVINE_BACKFILL_LIMIT": str(backfill),
            "GRAPEVINE_ZULIP_NARROW": '[["stream", "agents"]]',
        }
    )


class Running:
    """Grapevine's service in a task, stopped the way the engine stops it (its stop event)."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.stop = asyncio.Event()
        self.service = GrapevineService(config)
        self.task = asyncio.create_task(self.service.run(self.stop))

    async def until(self, predicate, within: float = 10.0) -> None:
        deadline = asyncio.get_running_loop().time() + within
        while not predicate():
            if self.task.done():
                self.task.result()
            assert asyncio.get_running_loop().time() < deadline, "timed out"
            await asyncio.sleep(0.05)

    async def close(self) -> None:
        self.stop.set()
        await asyncio.wait_for(self.task, timeout=10)


def ledger_events(data_dir: Path):
    ledger = EventLedger(data_dir / "grapevine.sqlite")
    try:
        return ledger.events()
    finally:
        ledger.close()


def messages_in(events) -> list[int]:
    return [
        event.payload["message"]["id"]
        for event in events
        if event.kind == "zulip.message.upsert" and "message" in event.payload
    ]


@pytest.fixture
async def zulip():
    fake = FakeZulip(longpoll_seconds=0.3)
    site = await fake.start()
    fake.site = site
    yield fake
    await fake.close()


async def test_a_mention_lands_once_across_a_restart_with_a_bounded_backfill(zulip, tmp_path):
    data_dir = tmp_path / "services" / "grapevine"
    # History before Grapevine first starts: five messages; the backfill takes the newest three.
    older = [
        zulip.post(sender="vera@example.com", stream="agents", topic="t", content=f"earlier {n}")
        for n in range(5)
    ]
    run = Running(local_config(zulip.site, data_dir))
    await run.until(lambda: run.service.health.ready and run.service.health.zulip_connected)
    assert (data_dir / "grapevine.sqlite").exists(), "the ledger is in the engine's DATA_DIR"

    mention = zulip.post(
        sender="vera@example.com",
        stream="agents",
        topic="coordination",
        content=f"@**Sophia|{BOT_ID}** please look at the fence",
    )
    await run.until(lambda: mention in messages_in(run.service.ledger.events()))
    await run.close()

    events = ledger_events(data_dir)
    assert messages_in(events).count(mention) == 1
    assert sorted(set(messages_in(events)) & set(older)) == older[-3:], "a bounded backfill: 3 of 5"
    assert zulip.count("POST /api/v1/register") == 1

    # Grapevine restarts on the same ledger: the queue cursor is kept, nothing is registered again,
    # nothing is backfilled again, and a message posted while it was down arrives once.
    while_down = zulip.post(
        sender="vera@example.com", stream="agents", topic="t", content="while down"
    )
    run = Running(local_config(zulip.site, data_dir))
    await run.until(lambda: while_down in messages_in(run.service.ledger.events()))
    await run.close()
    events = ledger_events(data_dir)
    assert zulip.count("POST /api/v1/register") == 1
    assert zulip.count("GET /api/v1/messages") == 1
    assert messages_in(events).count(mention) == 1
    assert messages_in(events).count(while_down) == 1

    # The projection names the mention once, as a message addressed to the bot.
    records = project(events).as_dict()["records"]
    mention_records = [
        r for r in records if r.get("subject") == f"urn:sophia:grapevine:zulip-message:{mention}"
    ]
    assert len(mention_records) == 1
    assert BOT_ID in mention_records[0].get("mentioned_user_ids", [])


async def test_an_expired_queue_is_registered_again_and_backfilled_without_a_second_message(
    zulip, tmp_path
):
    data_dir = tmp_path / "services" / "grapevine"
    run = Running(local_config(zulip.site, data_dir, backfill=10))
    await run.until(lambda: run.service.health.zulip_connected)
    first = zulip.post(
        sender="vera@example.com", stream="agents", topic="t", content="before expiry"
    )
    await run.until(lambda: first in messages_in(run.service.ledger.events()))
    zulip.expire_queues()
    after = zulip.post(
        sender="vera@example.com", stream="agents", topic="t", content="after expiry"
    )
    # The new queue starts after `after` was posted: only the history backfill can find it.
    await run.until(lambda: zulip.count("POST /api/v1/register") == 2)
    await run.until(lambda: after in messages_in(run.service.ledger.events()))
    await run.close()

    events = ledger_events(data_dir)
    kinds = [event.kind for event in events]
    assert kinds.count("zulip.queue.reset") == 2, kinds
    # The first message is testified twice (live, then by the history backfill); the projection
    # folds the two into one message object.
    assert messages_in(events).count(first) == 2
    assert messages_in(events).count(after) == 1
    objects = [
        record
        for record in project(events).as_dict()["records"]
        if record.get("subject") == f"urn:sophia:grapevine:zulip-message:{first}"
    ]
    assert len(objects) == 1, "one message object for the twice-testified message"
    assert len(objects[0]["evidence"]["event_ids"]) == 2, "and it names both testimonies"


async def test_a_wrong_bot_key_fails_closed(zulip, tmp_path):
    config = local_config(zulip.site, tmp_path / "data")
    config = type(config)(**{**config.__dict__, "zulip_api_key": "wrong"})
    service = GrapevineService(config)
    try:
        with pytest.raises(Exception, match="UNAUTHORIZED"):
            await asyncio.wait_for(service.run(asyncio.Event()), timeout=10)
    finally:
        # run() refuses before its own cleanup is armed: the start-up checks come first.
        await service.zulip.close()
        await service._stop_health()
        service.ledger.close()
