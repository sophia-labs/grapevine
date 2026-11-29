"""A fake Zulip server for tests: the part of Zulip's REST API a Grapevine bot uses, in memory.

It answers, for one bot (HTTP basic auth with its email and API key; anything else is 401):

- ``POST /api/v1/register``: a new event queue (``queue_id``, ``last_event_id`` -1);
- ``GET /api/v1/events``: the events after ``last_event_id`` on that queue, long-polling up to
  ``longpoll_seconds`` when there are none; an unknown or expired queue is ``BAD_EVENT_QUEUE_ID``;
- ``GET /api/v1/messages``: history, newest first-limited by ``num_before`` (``anchor=newest``);
- ``GET /api/v1/users/me`` and ``GET /api/v1/users/{email}``;
- ``POST /api/v1/messages``: a message from the bot, which becomes a ``message`` event too.

Tests add messages from people with ``post(...)``, expire queues with ``expire_queues()`` and read
``sent`` (what the bot posted) and ``calls`` (every request, for counting). It is a test double: no
Markdown rendering, no permissions, no rate limits.
"""

from __future__ import annotations

import asyncio
import base64
import itertools
import json
import time
from dataclasses import dataclass, field
from typing import Any

from aiohttp import web
from aiohttp.test_utils import TestServer

BOT_ID = 42
BOT_EMAIL = "sophia-bot@example.zulipchat.com"
BOT_KEY = "fake-bot-api-key"
BOT_NAME = "Sophia"


@dataclass
class _Queue:
    events: list[dict[str, Any]] = field(default_factory=list)
    changed: asyncio.Event = field(default_factory=asyncio.Event)


class FakeZulip:
    def __init__(self, *, longpoll_seconds: float = 1.0) -> None:
        self.longpoll_seconds = longpoll_seconds
        self.messages: list[dict[str, Any]] = []
        self.sent: list[dict[str, Any]] = []
        self.calls: list[str] = []
        self.users = {
            BOT_EMAIL: {
                "user_id": BOT_ID,
                "email": BOT_EMAIL,
                "full_name": BOT_NAME,
                "is_bot": True,
            },
        }
        self._queues: dict[str, _Queue] = {}
        self._message_ids = itertools.count(9000)
        self._event_ids: dict[str, itertools.count] = {}
        self._queue_ids = itertools.count(1)
        self.server: TestServer | None = None

    # ---- the server
    async def start(self) -> str:
        app = web.Application()
        app.router.add_post("/api/v1/register", self._register)
        app.router.add_get("/api/v1/events", self._events)
        app.router.add_get("/api/v1/messages", self._history)
        app.router.add_post("/api/v1/messages", self._send)
        app.router.add_get("/api/v1/users/me", self._me)
        app.router.add_get("/api/v1/users/{email}", self._user)
        self.server = TestServer(app, host="127.0.0.1")
        await self.server.start_server()
        return str(self.server.make_url("")).rstrip("/")

    async def close(self) -> None:
        if self.server is not None:
            await self.server.close()

    # ---- what a test does
    def post(
        self, *, sender: str, stream: str, topic: str, content: str, sender_id: int = 7
    ) -> int:
        """A person posts a message in a stream: it is kept, and every open queue gets an event."""
        message = {
            "id": next(self._message_ids),
            "type": "stream",
            "stream_id": 17,
            "display_recipient": stream,
            "subject": topic,
            "sender_id": sender_id,
            "sender_email": sender,
            "sender_full_name": sender.split("@")[0].title(),
            "timestamp": int(time.time()),
            "content": content,
            "reactions": [],
        }
        self.messages.append(message)
        for queue_id, queue in self._queues.items():
            queue.events.append(
                {
                    "id": next(self._event_ids[queue_id]),
                    "type": "message",
                    "message": dict(message),
                    "flags": [],
                }
            )
            queue.changed.set()
        return message["id"]

    def expire_queues(self) -> None:
        """Zulip garbage-collects idle queues: the next poll on one is BAD_EVENT_QUEUE_ID."""
        for queue in self._queues.values():
            queue.changed.set()
        self._queues.clear()

    def count(self, path: str) -> int:
        return sum(1 for call in self.calls if call == path)

    # ---- handlers
    def _authorized(self, request: web.Request) -> bool:
        expected = "Basic " + base64.b64encode(f"{BOT_EMAIL}:{BOT_KEY}".encode()).decode()
        return request.headers.get("authorization") == expected

    def _error(self, status: int, code: str, msg: str) -> web.Response:
        return web.json_response({"result": "error", "code": code, "msg": msg}, status=status)

    def _guard(self, request: web.Request) -> web.Response | None:
        self.calls.append(f"{request.method} {request.path}")
        if not self._authorized(request):
            return self._error(401, "UNAUTHORIZED", "Invalid API key")
        return None

    async def _register(self, request: web.Request) -> web.Response:
        if refused := self._guard(request):
            return refused
        queue_id = f"fake-queue-{next(self._queue_ids)}"
        self._queues[queue_id] = _Queue()
        self._event_ids[queue_id] = itertools.count(0)
        return web.json_response(
            {
                "result": "success",
                "queue_id": queue_id,
                "last_event_id": -1,
                "zulip_feature_level": 400,
                "event_queue_longpoll_timeout_seconds": 90,
            }
        )

    async def _events(self, request: web.Request) -> web.Response:
        if refused := self._guard(request):
            return refused
        queue_id = request.query.get("queue_id", "")
        after = int(request.query.get("last_event_id", "-1"))
        queue = self._queues.get(queue_id)
        if queue is None:
            return self._error(400, "BAD_EVENT_QUEUE_ID", f"Bad event queue ID: {queue_id}")
        ready = [event for event in queue.events if event["id"] > after]
        if not ready:
            queue.changed.clear()
            try:
                await asyncio.wait_for(queue.changed.wait(), timeout=self.longpoll_seconds)
            except TimeoutError:
                pass
            if queue_id not in self._queues:
                return self._error(400, "BAD_EVENT_QUEUE_ID", f"Bad event queue ID: {queue_id}")
            ready = [event for event in queue.events if event["id"] > after]
        if not ready:
            # Zulip sends a heartbeat event here; a heartbeat with its own id is enough to show the
            # cursor moves over events Grapevine does not keep.
            ready = [{"id": next(self._event_ids[queue_id]), "type": "heartbeat"}]
            queue.events.extend(ready)
        return web.json_response({"result": "success", "events": ready, "queue_id": queue_id})

    async def _history(self, request: web.Request) -> web.Response:
        if refused := self._guard(request):
            return refused
        if request.query.get("anchor") != "newest":
            return self._error(400, "BAD_REQUEST", "the fake answers anchor=newest only")
        before = int(request.query.get("num_before", "0"))
        newest = self.messages[-before:] if before > 0 else []
        return web.json_response({"result": "success", "messages": newest, "found_newest": True})

    async def _send(self, request: web.Request) -> web.Response:
        if refused := self._guard(request):
            return refused
        form = await request.post()
        if form.get("type") not in {"stream", "channel"} or not form.get("content"):
            return self._error(400, "BAD_REQUEST", "a channel message with content")
        to = str(form.get("to"))
        message_id = self.post(
            sender=BOT_EMAIL,
            sender_id=BOT_ID,
            stream=json.loads(to) if to.startswith('"') else to,
            topic=str(form.get("topic", "")),
            content=str(form["content"]),
        )
        self.sent.append(
            {"id": message_id, "to": to, "topic": form.get("topic"), "content": form["content"]}
        )
        return web.json_response({"result": "success", "id": message_id})

    async def _me(self, request: web.Request) -> web.Response:
        if refused := self._guard(request):
            return refused
        return web.json_response({"result": "success", **self.users[BOT_EMAIL]})

    async def _user(self, request: web.Request) -> web.Response:
        if refused := self._guard(request):
            return refused
        user = self.users.get(request.match_info["email"])
        if user is None:
            return self._error(404, "BAD_REQUEST", "No such user")
        return web.json_response({"result": "success", "user": user, **user})
