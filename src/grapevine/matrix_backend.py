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
from typing import Any

from aiohttp import web

from .agent_reply import AgentReplyError
from .canonical import canonical_json, sha256_bytes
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
        if sender == self.sender_id or sender in self.agent_ids:
            return ()
        mentions = raw.get("content", {}).get("m.mentions")
        user_ids = mentions.get("user_ids", []) if isinstance(mentions, dict) else []
        named = {user_id for user_id in user_ids if isinstance(user_id, str)}
        return tuple(
            binding
            for binding in bindings
            if isinstance(binding, MatrixAgent) and self.client.user_id(binding.localpart) in named
        )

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
        self, target: MessageTarget, binding: Any, text: str, event: SourceEvent
    ) -> str:
        agent_id = self.client.user_id(binding.localpart)
        content = {
            "msgtype": "m.text",
            "body": text,
            "m.relates_to": {
                "rel_type": "m.thread",
                "event_id": target.topic,
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": self.reply_to(event)},
            },
        }
        # The same reply to the same event is the same transaction: a retried send is idempotent.
        txn_id = "gv-" + sha256_bytes(f"{event.event_id}\0{binding.localpart}".encode())[:40]
        return await self.client.send(target.channel, txn_id, content, user_id=agent_id)
