"""The Matrix conversation backend: Grapevine as an application service of one homeserver.

The homeserver pushes events in transactions (``PUT /_matrix/app/v1/transactions/{txnId}``,
authenticated with the registration's ``hs_token``) and retries a transaction until it gets a
200; Grapevine records each transaction id, so a retry is a no-op. Each Agent is its own user
in the service's namespace and answers in a thread rooted on the message that mentioned it.

Testimony is deterministic: an event's canonical form leaves out ``unsigned`` (which carries
delivery-dependent data such as ``age``), and its observation time is the homeserver's
``origin_server_ts``, so the same Matrix event is the same source event whether it arrives by
transaction or by the first-join backfill.
"""

from __future__ import annotations

import asyncio
import hmac
import logging
import re
from typing import Any

from aiohttp import web

from .agent_reply import AgentReplyError
from .canonical import canonical_json, sha256_bytes
from .conduct import COMMAND_KEY, NOTICE_KEY, Message
from .config import Config
from .conversation import OnCommit
from .events import SourceEvent
from .identity import MessageTarget
from .ledger import EventLedger, SourceConflict
from .matrix_api import MatrixClient, MatrixError
from .matrix_config import MatrixAgent

log = logging.getLogger(__name__)

TRANSACTION_ROUTE = "/_matrix/app/v1/transactions/{txn_id}"


def normalize_matrix_event(
    raw: dict[str, Any], *, graph_id: str, server_name: str
) -> SourceEvent | None:
    """A client-format Matrix event as testimony; None for what Grapevine does not keep."""
    event_id, event_type = raw.get("event_id"), raw.get("type")
    room_id, sender = raw.get("room_id"), raw.get("sender")
    timestamp, content = raw.get("origin_server_ts"), raw.get("content")
    if not (
        isinstance(event_id, str)
        and event_id.startswith("$")
        and isinstance(event_type, str)
        and isinstance(room_id, str)
        and isinstance(sender, str)
        and isinstance(timestamp, int)
        and not isinstance(timestamp, bool)
        and isinstance(content, dict)
    ):
        raise ValueError(
            "a Matrix event needs event_id, type, room_id, sender, origin_server_ts, content"
        )
    if "state_key" in raw:
        if event_type != "m.room.member":
            return None
        kind = "matrix.member.upsert"
    elif event_type == "m.room.message":
        relation = content.get("m.relates_to")
        is_edit = isinstance(relation, dict) and relation.get("rel_type") == "m.replace"
        kind = "matrix.message.edit" if is_edit else "matrix.message.upsert"
    elif event_type == "m.room.redaction":
        kind = "matrix.message.redact"
    else:
        return None
    event = {key: value for key, value in raw.items() if key != "unsigned"}
    unsigned = raw.get("unsigned")
    if isinstance(unsigned, dict) and "redacted_because" in unsigned:
        # Delivered already redacted (a transaction sent after the redaction, or a backfill):
        # keep the fact, not the delivery-dependent `unsigned` block.
        event["grapevine_redacted"] = True
    payload = {"event": event}
    native_cursor = f"matrix:{server_name}:event:{event_id}"
    identity = {
        "realm_id": server_name,
        "native_cursor": native_cursor,
        "kind": kind,
        "payload": payload,
    }
    source = SourceEvent(
        event_id=f"gv_{sha256_bytes(canonical_json(identity))}",
        observed_at_ms=timestamp,
        subject_at_ms=timestamp,
        witness=f"matrix:{server_name}",
        seq=timestamp,
        kind=kind,
        graph_id=graph_id,
        realm_id=server_name,
        native_cursor=native_cursor,
        payload=payload,
    )
    source.validate()
    return source


USER_ID_RE = re.compile(r"@[a-z0-9._=/+-]+:[A-Za-z0-9.-]+(?::[0-9]+)?")


def _event(source: SourceEvent) -> dict[str, Any]:
    value = source.payload.get("event")
    if not isinstance(value, dict):
        raise AgentReplyError("source-event-invalid")
    return value


def thread_root(source: SourceEvent) -> str:
    """The thread a reply joins: the message's own thread, or a new one rooted on the message."""
    event = _event(source)
    relation = event.get("content", {}).get("m.relates_to")
    if isinstance(relation, dict) and relation.get("rel_type") == "m.thread":
        root = relation.get("event_id")
        if isinstance(root, str) and root.startswith("$"):
            return root
    return str(event["event_id"])


class MatrixBackend:
    source = "matrix"

    def __init__(self, config: Config, ledger: EventLedger, health: Any) -> None:
        if config.matrix is None:
            raise ValueError("the Matrix backend needs Matrix settings")
        self.config = config
        self.settings = config.matrix
        self.ledger = ledger
        self.health = health
        self.client = MatrixClient(
            self.settings.homeserver,
            as_token=self.settings.as_token,
            server_name=self.settings.server_name,
        )
        self.sender_id = self.client.user_id(self.settings.sender_localpart)
        self.agent_ids = {
            self.client.user_id(agent.localpart): agent for agent in self.settings.agents
        }
        self._committed: asyncio.Queue[list[SourceEvent]] = asyncio.Queue()
        self.socket_path = self.settings.appservice_socket

    # ---- the push side: the homeserver's transactions
    def install(self, app: web.Application) -> None:
        app.router.add_put(TRANSACTION_ROUTE, self._transaction)
        app.router.add_post("/_matrix/app/v1/ping", self._ping)

    def _authorized(self, request: web.Request) -> bool:
        expected = f"Bearer {self.settings.hs_token}"
        given = request.headers.get("authorization", "")
        if hmac.compare_digest(given.encode(), expected.encode()):
            legacy = request.query.get("access_token")
            return legacy is None or hmac.compare_digest(
                legacy.encode(), self.settings.hs_token.encode()
            )
        return False

    @staticmethod
    def _forbidden() -> web.Response:
        return web.json_response({"errcode": "M_FORBIDDEN", "error": "bad hs_token"}, status=403)

    async def _ping(self, request: web.Request) -> web.Response:
        if not self._authorized(request):
            return self._forbidden()
        return web.json_response({})

    async def _transaction(self, request: web.Request) -> web.Response:
        if not self._authorized(request):
            return self._forbidden()
        txn_id = request.match_info["txn_id"]
        key = f"matrix_txn:{txn_id}"
        if await asyncio.to_thread(self.ledger.state, key) is not None:
            return web.json_response({})  # a retry: already recorded, nothing to do
        try:
            body = await request.json()
        except ValueError:
            return web.json_response({"errcode": "M_NOT_JSON", "error": "not JSON"}, status=400)
        events = body.get("events", []) if isinstance(body, dict) else None
        if not isinstance(events, list):
            return web.json_response({"errcode": "M_BAD_JSON", "error": "no events"}, status=400)
        committed: list[SourceEvent] = []
        try:
            for raw in events:
                if not isinstance(raw, dict):
                    continue
                try:
                    source = normalize_matrix_event(
                        raw, graph_id=self.config.graph_id, server_name=self.settings.server_name
                    )
                except ValueError:
                    log.warning("ignoring a malformed Matrix event in transaction %s", txn_id)
                    continue
                if source is None:
                    continue
                receipt = await asyncio.to_thread(self.ledger.append, source)
                if not receipt.replay:
                    committed.append(source)
        except SourceConflict:
            log.exception("Matrix transaction %s conflicts with recorded testimony", txn_id)
            # Not recorded: the homeserver retries, and the conflict stays visible.
            return web.json_response(
                {"errcode": "M_UNKNOWN", "error": "source conflict"}, status=500
            )
        await asyncio.to_thread(self.ledger.set_state, key, {"events": len(events)})
        self.health.last_event_id = None
        if committed:
            await self._committed.put(committed)
        return web.json_response({})

    # ---- the pull side: identities, rooms, the first-join backfill
    async def start(self) -> None:
        await self.client.start()
        if await self.client.whoami() != self.sender_id:
            raise RuntimeError("the application service token does not belong to its sender user")
        for agent in self.settings.agents:
            await self.client.register(agent.localpart)
        for room in self.settings.rooms:
            await self.client.join(room.channel)
            for agent_id in self.agent_ids:
                await self.client.join(room.channel, user_id=agent_id)
            await self._backfill(room.channel)
        self.health.zulip_connected = True  # the health field means "conversation connected"
        self.health.last_error_code = None

    async def _backfill(self, room_id: str) -> None:
        key = f"matrix_backfilled:{room_id}"
        if self.config.backfill_limit == 0 or await asyncio.to_thread(self.ledger.state, key):
            return
        page = await self.client.messages(room_id, limit=self.config.backfill_limit, direction="b")
        chunk = page.get("chunk", [])
        if not isinstance(chunk, list):
            raise MatrixError("M_BAD_JSON", 200, "messages returned no chunk")
        for raw in reversed(chunk[: self.config.backfill_limit]):  # dir=b: newest first
            if isinstance(raw, dict):
                source = normalize_matrix_event(
                    raw, graph_id=self.config.graph_id, server_name=self.settings.server_name
                )
                if source is not None:
                    await asyncio.to_thread(self.ledger.append, source)
        await asyncio.to_thread(self.ledger.set_state, key, {"limit": self.config.backfill_limit})
        self.health.ledger_events = self.ledger.count()

    async def close(self) -> None:
        await self.client.close()

    def check_bindings(self, bindings: tuple[Any, ...]) -> None:
        if any(not isinstance(binding, MatrixAgent) for binding in bindings):
            raise RuntimeError("the Matrix backend embodies Matrix agents only")

    async def run(self, stop: asyncio.Event, on_commit: OnCommit) -> None:
        await on_commit([], False)  # publish what the first-join backfill recorded
        stopping = asyncio.create_task(stop.wait())
        try:
            while not stop.is_set():
                getting = asyncio.create_task(self._committed.get())
                done, _ = await asyncio.wait(
                    {getting, stopping}, return_when=asyncio.FIRST_COMPLETED
                )
                if getting in done:
                    await on_commit(getting.result(), True)
                else:
                    getting.cancel()
        finally:
            stopping.cancel()

    # ---- addressing and replies
    def addressed(self, event: SourceEvent, bindings: tuple[Any, ...]) -> tuple[Any, ...]:
        if event.kind != "matrix.message.upsert":
            return ()
        raw = _event(event)
        sender = raw.get("sender")
        content = raw.get("content", {})
        # Grapevine's own notices and its sender never trigger a turn. An Agent's message may
        # address another Agent (conduct decides whether it gets a turn); never itself.
        if sender == self.sender_id or not isinstance(content, dict) or NOTICE_KEY in content:
            return ()
        mentions = content.get("m.mentions")
        user_ids = mentions.get("user_ids", []) if isinstance(mentions, dict) else []
        named = {user_id for user_id in user_ids if isinstance(user_id, str)}
        return tuple(
            binding
            for binding in bindings
            if isinstance(binding, MatrixAgent)
            and self.client.user_id(binding.localpart) in named
            and self.client.user_id(binding.localpart) != sender
        )

    def agent_user(self, binding: Any) -> str:
        return self.client.user_id(binding.localpart)

    def thread_messages(self, events: list[SourceEvent], event: SourceEvent) -> list[Message]:
        """The messages of ``event``'s thread, in order, as conduct sees them."""
        root = thread_root(event)
        room = _event(event).get("room_id")
        found: list[Message] = []
        for candidate in events:
            if candidate.kind != "matrix.message.upsert":
                continue
            raw = candidate.payload.get("event")
            if not isinstance(raw, dict) or raw.get("room_id") != room:
                continue
            if thread_root(candidate) != root:
                continue
            content = raw.get("content") if isinstance(raw.get("content"), dict) else {}
            mentions = content.get("m.mentions")
            user_ids = mentions.get("user_ids", []) if isinstance(mentions, dict) else []
            sender = str(raw.get("sender", ""))
            found.append(
                Message(
                    event_id=str(raw.get("event_id")),
                    sender=sender,
                    at_ms=int(raw.get("origin_server_ts") or 0),
                    text=str(content.get("body", "")),
                    is_agent=sender in self.agent_ids,
                    is_notice=sender == self.sender_id or NOTICE_KEY in content,
                    mentions=frozenset(u for u in user_ids if isinstance(u, str)),
                    command_id=content.get(COMMAND_KEY)
                    if isinstance(content.get(COMMAND_KEY), str)
                    else None,
                )
            )
        found.sort(key=lambda m: (m.at_ms, m.event_id))
        return found

    async def send_notice(
        self, target: MessageTarget, text: str, event: SourceEvent, key: str
    ) -> str:
        """One plain line of Grapevine's own in the thread, from Grapevine's sender, marked as a
        notice: it never counts as a turn and never triggers one."""
        content = {
            "msgtype": "m.notice",
            "body": text,
            NOTICE_KEY: key.split(":", 1)[0],
            "m.mentions": {},
            "m.relates_to": {
                "rel_type": "m.thread",
                "event_id": target.topic,
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": self.reply_to(event)},
            },
        }
        txn_id = "gv-notice-" + sha256_bytes(f"{event.event_id}\0{key}".encode())[:40]
        return await self.client.send(target.channel, txn_id, content)

    def reply_target(self, event: SourceEvent, targets: tuple[MessageTarget, ...]) -> MessageTarget:
        room_id = _event(event).get("room_id")
        matches = [target for target in targets if target.channel == room_id]
        if len(matches) != 1:
            raise AgentReplyError("source-target-not-allowlisted")
        room = matches[0]
        return MessageTarget(room.target_id, room.channel, thread_root(event), room.label)

    def resource(self, event: SourceEvent) -> str:
        raw = _event(event)
        return f"matrix:{self.settings.server_name}:room:{raw['room_id']}:event:{raw['event_id']}"

    def reply_to(self, event: SourceEvent) -> str:
        return str(_event(event)["event_id"])

    async def send_reply(
        self,
        target: MessageTarget,
        binding: Any,
        text: str,
        event: SourceEvent,
        *,
        txn_key: str | None = None,
        mention: tuple[str, ...] = (),
        command_id: str | None = None,
        notice: str | None = None,
    ) -> str:
        """The Agent's message in the thread. ``txn_key``: what makes a retried send the same
        send (default: the event and the Agent); ``mention``: users to mention besides those
        the text names; ``command_id``: the session command this message answers, marked on it
        so conduct counts the command, not the messages; ``notice``: a line about the turn
        (it failed), said by the Agent's user but marked as a notice, so it is never a turn and
        never triggers one."""
        agent_id = self.client.user_id(binding.localpart)
        # An Agent never mentions the whole room; the users it names in its text are mentioned
        # (so another Agent it addresses is addressed), never itself.
        text = re.sub(r"@room\b", "room", text)
        named = sorted(
            {
                u
                for u in [*USER_ID_RE.findall(text), *mention]
                if u != agent_id and u.endswith(f":{self.settings.server_name}")
            }
        )
        content = {
            "msgtype": "m.text",
            "body": text,
            "m.mentions": {"user_ids": named},
            "m.relates_to": {
                "rel_type": "m.thread",
                "event_id": target.topic,
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": self.reply_to(event)},
            },
        }
        if command_id is not None:
            content[COMMAND_KEY] = command_id
        if notice is not None:
            content[NOTICE_KEY] = notice
        # The same reply to the same event is the same transaction: a retried send is idempotent.
        key = txn_key if txn_key is not None else f"{event.event_id}\0{binding.localpart}"
        txn_id = "gv-" + sha256_bytes(key.encode())[:40]
        return await self.client.send(target.channel, txn_id, content, user_id=agent_id)
