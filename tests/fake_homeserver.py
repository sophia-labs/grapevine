"""A fake Matrix homeserver for tests, written from the Matrix specification text (the
application-service API and the client-server modules Grapevine uses), not from any server.

What it does, with the spec section each part follows:

- Application-service registration is given to it in code (the spec's registration file:
  ``as_token``, ``hs_token``, ``sender_localpart``, a user namespace regex, the service ``url``).
- **Pushing events** (AS API, "Pushing events"): every event in a room where a user of the
  service is joined is pushed to ``PUT {url}/_matrix/app/v1/transactions/{txnId}`` with
  ``Authorization: Bearer <hs_token>`` and body ``{"events": [...]}``; a transaction that is not
  answered 200 is retried with the same id and the same events, with exponential backoff.
  ``lose_next_ack()`` makes it ignore one 200 and resend, as the spec's "AS ACK Lost" case.
- **Identity assertion** (AS API, "Client-Server API Extensions"): client-server calls carry
  ``Authorization: Bearer <as_token>`` and optionally ``user_id``, which must be the sender or
  in the namespace.
- **User creation** (AS API, "Server admin style permissions"): ``POST /_matrix/client/v3/register``
  with ``type: m.login.application_service`` and ``username``; an existing user is
  ``M_USER_IN_USE``.
- ``GET /_matrix/client/v3/account/whoami``, ``POST /_matrix/client/v3/join/{roomIdOrAlias}``,
  ``PUT /_matrix/client/v3/rooms/{roomId}/send/{eventType}/{txnId}`` (idempotent per user and
  txnId), ``GET /_matrix/client/v3/rooms/{roomId}/messages`` with ``dir``, ``limit``, ``from``
  (``chunk`` newest-first for ``dir=b``; ``start``; ``end`` absent when there is nothing more).

Everything the spec text did not settle, and the fake had to assume, is in ``ASSUMPTIONS``; a
real homeserver judges those.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import re
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import unquote

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer

ASSUMPTIONS = [
    "A1 Events pushed to the service are those in rooms where its sender or a namespace user is "
    "joined, including the events those users send themselves.",
    "A2 A transaction carries the events in the order they were sent; one event per transaction "
    "unless several are queued while the service is unreachable.",
    "A3 Transaction ids are opaque strings; the fake uses increasing integers.",
    "A4 `register` with m.login.application_service accepts `inhibit_login: true` and answers "
    "`{user_id}`; an existing user is 400 M_USER_IN_USE.",
    "A5 The sender user exists without registering; `whoami` with no user_id names it.",
    "A6 `join` of a room the user is already in succeeds again (idempotent).",
    "A7 `send` with the same user and txnId returns the first event id and sends nothing new.",
    "A8 `/messages` with dir=b and no `from` starts at the newest event; `end` is absent at the "
    "start of the room; state events (membership) appear in the chunk.",
    "A9 Pushed events carry `unsigned` (with `age`), which differs between deliveries.",
    "A10 A redaction carries `redacts` both in `content` and at the top level.",
    "A11 Room ids are `!opaque:server`; event ids are `$opaque` (room version 4+ style).",
    "A12 The homeserver retries an un-acknowledged transaction until it is answered 200, "
    "without a limit, starting at 0.1 s and doubling to at most 2 s (the fake's backoff).",
]


@dataclass
class Registration:
    url: str
    as_token: str
    hs_token: str
    sender_localpart: str
    namespace: str  # a regex over user ids


@dataclass
class _Room:
    room_id: str
    events: list[dict[str, Any]] = field(default_factory=list)
    members: set[str] = field(default_factory=set)


class FakeHomeserver:
    def __init__(self, server_name: str, registration: Registration) -> None:
        self.server_name = server_name
        self.registration = registration
        self.users: set[str] = {self.user_id(registration.sender_localpart)}
        self.rooms: dict[str, _Room] = {}
        self.sent_by_txn: dict[tuple[str, str], str] = {}
        self.pushed: list[tuple[str, list[str], int]] = []  # (txnId, event ids, status)
        self.calls: list[str] = []
        self._event_ids = itertools.count(1)
        self._txn_ids = itertools.count(1)
        self._outbox: asyncio.Queue[tuple[str, list[dict[str, Any]]]] = asyncio.Queue()
        self._lose_acks = 0
        self._pusher: asyncio.Task | None = None
        self._session: aiohttp.ClientSession | None = None
        self.server: TestServer | None = None

    def user_id(self, localpart: str) -> str:
        return f"@{localpart}:{self.server_name}"

    # ---- lifecycle
    async def start(self) -> str:
        app = web.Application()
        app.router.add_post("/_matrix/client/v3/register", self._register)
        app.router.add_get("/_matrix/client/v3/account/whoami", self._whoami)
        app.router.add_post("/_matrix/client/v3/join/{room}", self._join)
        app.router.add_put("/_matrix/client/v3/rooms/{room}/send/{type}/{txn}", self._send)
        app.router.add_get("/_matrix/client/v3/rooms/{room}/messages", self._messages)
        self.server = TestServer(app, host="127.0.0.1")
        await self.server.start_server()
        self._session = aiohttp.ClientSession()
        self._pusher = asyncio.create_task(self._push_loop())
        return str(self.server.make_url("")).rstrip("/")

    async def close(self) -> None:
        if self._pusher is not None:
            self._pusher.cancel()
        if self._session is not None:
            await self._session.close()
        if self.server is not None:
            await self.server.close()

    # ---- what a test does (people in the room)
    def create_room(self, localpart: str, *members: str) -> str:
        room_id = f"!{localpart}:{self.server_name}"
        room = self.rooms.setdefault(room_id, _Room(room_id))
        for member in members:
            self.users.add(member)
            self._append(room, member, "m.room.member", {"membership": "join"}, state_key=member)
        return room_id

    def say(
        self,
        room_id: str,
        sender: str,
        body: str,
        *,
        mentions: tuple[str, ...] = (),
        thread_root: str | None = None,
    ) -> str:
        content: dict[str, Any] = {"msgtype": "m.text", "body": body}
        if mentions:
            content["m.mentions"] = {"user_ids": list(mentions)}
        if thread_root is not None:
            content["m.relates_to"] = {"rel_type": "m.thread", "event_id": thread_root}
        return self._append(self.rooms[room_id], sender, "m.room.message", content)["event_id"]

    def edit(self, room_id: str, sender: str, original: str, body: str) -> str:
        content = {
            "msgtype": "m.text",
            "body": f"* {body}",
            "m.new_content": {"msgtype": "m.text", "body": body},
            "m.relates_to": {"rel_type": "m.replace", "event_id": original},
        }
        return self._append(self.rooms[room_id], sender, "m.room.message", content)["event_id"]

    def redact(self, room_id: str, sender: str, target: str) -> str:
        event = self._append(
            self.rooms[room_id], sender, "m.room.redaction", {"redacts": target}, redacts=target
        )
        return event["event_id"]

    def lose_next_ack(self) -> None:
        self._lose_acks += 1

    def events(self, room_id: str) -> list[dict[str, Any]]:
        return list(self.rooms[room_id].events)

    # ---- internals
    def _interested(self, room: _Room) -> bool:
        pattern = re.compile(self.registration.namespace)
        sender = self.user_id(self.registration.sender_localpart)
        return any(member == sender or pattern.fullmatch(member) for member in room.members)

    def _append(
        self,
        room: _Room,
        sender: str,
        event_type: str,
        content: dict[str, Any],
        *,
        state_key: str | None = None,
        redacts: str | None = None,
    ) -> dict[str, Any]:
        event: dict[str, Any] = {
            "event_id": f"${next(self._event_ids)}fake",
            "type": event_type,
            "room_id": room.room_id,
            "sender": sender,
            "origin_server_ts": int(time.time() * 1000),
            "content": content,
        }
        if state_key is not None:
            event["state_key"] = state_key
            if content.get("membership") == "join":
                room.members.add(state_key)
        if redacts is not None:
            event["redacts"] = redacts
        room.events.append(event)
        if self._interested(room):
            self._outbox.put_nowait((str(next(self._txn_ids)), [event]))
        return event

    async def _push_loop(self) -> None:
        assert self._session is not None
        while True:
            txn_id, events = await self._outbox.get()
            delay = 0.1
            while True:
                status = 0
                try:
                    body = [
                        {
                            **event,
                            "unsigned": {
                                "age": int(time.time() * 1000) - event["origin_server_ts"]
                            },
                        }
                        for event in events
                    ]
                    async with self._session.put(
                        f"{self.registration.url}/_matrix/app/v1/transactions/{txn_id}",
                        headers={"authorization": f"Bearer {self.registration.hs_token}"},
                        data=json.dumps({"events": body}),
                    ) as response:
                        status = response.status
                        await response.read()
                except (aiohttp.ClientError, OSError):
                    status = 0
                self.pushed.append((txn_id, [event["event_id"] for event in events], status))
                if status == 200 and self._lose_acks > 0:
                    self._lose_acks -= 1  # the spec's "AS ACK lost": the same transaction again
                    continue
                if status == 200:
                    break
                await asyncio.sleep(delay)
                delay = min(delay * 2, 2.0)

    def _caller(self, request: web.Request) -> str | web.Response:
        self.calls.append(f"{request.method} {request.path}")
        if request.headers.get("authorization") != f"Bearer {self.registration.as_token}":
            return web.json_response(
                {"errcode": "M_UNKNOWN_TOKEN", "error": "bad token"}, status=401
            )
        sender = self.user_id(self.registration.sender_localpart)
        user_id = request.query.get("user_id", sender)
        if user_id != sender and not re.fullmatch(self.registration.namespace, user_id):
            return web.json_response(
                {"errcode": "M_EXCLUSIVE", "error": "not in namespace"}, status=403
            )
        if user_id not in self.users:
            return web.json_response(
                {"errcode": "M_FORBIDDEN", "error": "no such user"}, status=403
            )
        return user_id

    async def _register(self, request: web.Request) -> web.Response:
        self.calls.append(f"{request.method} {request.path}")
        if request.headers.get("authorization") != f"Bearer {self.registration.as_token}":
            return web.json_response(
                {"errcode": "M_UNKNOWN_TOKEN", "error": "bad token"}, status=401
            )
        body = await request.json()
        if body.get("type") != "m.login.application_service":
            return web.json_response({"errcode": "M_FORBIDDEN", "error": "type"}, status=403)
        user_id = self.user_id(str(body.get("username")))
        if not re.fullmatch(self.registration.namespace, user_id):
            return web.json_response({"errcode": "M_EXCLUSIVE", "error": "namespace"}, status=400)
        if user_id in self.users:
            return web.json_response({"errcode": "M_USER_IN_USE", "error": "taken"}, status=400)
        self.users.add(user_id)
        return web.json_response({"user_id": user_id})

    async def _whoami(self, request: web.Request) -> web.Response:
        caller = self._caller(request)
        if isinstance(caller, web.Response):
            return caller
        return web.json_response({"user_id": caller})

    async def _join(self, request: web.Request) -> web.Response:
        caller = self._caller(request)
        if isinstance(caller, web.Response):
            return caller
        room = self.rooms.get(unquote(request.match_info["room"]))
        if room is None:
            return web.json_response({"errcode": "M_NOT_FOUND", "error": "no room"}, status=404)
        if caller not in room.members:
            self._append(room, caller, "m.room.member", {"membership": "join"}, state_key=caller)
        return web.json_response({"room_id": room.room_id})

    async def _send(self, request: web.Request) -> web.Response:
        caller = self._caller(request)
        if isinstance(caller, web.Response):
            return caller
        room = self.rooms.get(unquote(request.match_info["room"]))
        if room is None or caller not in room.members:
            return web.json_response({"errcode": "M_FORBIDDEN", "error": "not joined"}, status=403)
        key = (caller, request.match_info["txn"])
        if key in self.sent_by_txn:
            return web.json_response({"event_id": self.sent_by_txn[key]})
        content = await request.json()
        event = self._append(room, caller, unquote(request.match_info["type"]), content)
        self.sent_by_txn[key] = event["event_id"]
        return web.json_response({"event_id": event["event_id"]})

    async def _messages(self, request: web.Request) -> web.Response:
        caller = self._caller(request)
        if isinstance(caller, web.Response):
            return caller
        room = self.rooms.get(unquote(request.match_info["room"]))
        if room is None or caller not in room.members:
            return web.json_response({"errcode": "M_FORBIDDEN", "error": "not joined"}, status=403)
        if request.query.get("dir") != "b":
            return web.json_response(
                {"errcode": "M_INVALID_PARAM", "error": "fake: dir=b only"}, status=400
            )
        limit = int(request.query.get("limit", "10"))
        start = int(request.query.get("from", str(len(room.events))))
        newest_first = list(reversed(room.events[:start]))[:limit]
        end = start - len(newest_first)
        body: dict[str, Any] = {"chunk": newest_first, "start": str(start)}
        if end > 0:
            body["end"] = str(end)
        return web.json_response(body)
