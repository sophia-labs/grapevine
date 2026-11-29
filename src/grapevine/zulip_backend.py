"""The Zulip conversation backend: one bot account, Zulip's event queue with a durable cursor, and a
bounded history backfill. Moved out of the service unchanged; see ``conversation`` for the seam."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from .agent_reply import target_for_event
from .canonical import sha256_bytes
from .config import Config
from .conversation import OnCommit
from .events import (
    SourceEvent,
    normalize_backfill_message,
    normalize_zulip_event,
    queue_reset_event,
)
from .identity import MessageTarget
from .ledger import EventLedger, QueueCursor
from .projector import AgentBinding, addressed_agent_bindings
from .zulip_api import RegisteredQueue, ZulipClient, ZulipError

log = logging.getLogger(__name__)

SUBSCRIBED = {
    "message",
    "update_message",
    "delete_message",
    "reaction",
    "realm_user",
    "subscription",
}


class ZulipBackend:
    source = "zulip"

    def __init__(self, config: Config, ledger: EventLedger, health: Any) -> None:
        self.config = config
        self.ledger = ledger
        self.health = health
        self.client = ZulipClient(
            config.zulip_site,
            email=config.zulip_email,
            api_key=config.zulip_api_key,
        )
        self.own_user_id: int | None = None

    async def start(self) -> None:
        await self.client.start()
        own_user = await self.client.get_own_user()
        self.own_user_id = own_user.get("user_id")

    async def close(self) -> None:
        await self.client.close()

    def check_bindings(self, bindings: tuple[AgentBinding, ...]) -> None:
        if bindings and any(binding.zulip_user_id != self.own_user_id for binding in bindings):
            raise RuntimeError("every v1 Agent binding must address the configured Zulip bot user")

    async def run(self, stop: asyncio.Event, on_commit: OnCommit) -> None:
        while not stop.is_set():
            try:
                await self._run_queue(stop, on_commit)
            except ZulipError as error:
                self.health.zulip_connected = False
                self.health.last_error_code = error.code
                if error.code == "BAD_EVENT_QUEUE_ID":
                    await asyncio.to_thread(self.ledger.clear_queue_cursor)
                if not error.retryable:
                    raise
                log.warning("Zulip loop retrying after %s", error.code)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=2)
                except TimeoutError:
                    pass

    async def _run_queue(self, stop: asyncio.Event, on_commit: OnCommit) -> None:
        cursor = await asyncio.to_thread(self.ledger.load_queue_cursor)
        if cursor is None:
            registered = await self.client.register_queue(
                all_public_streams=self.config.all_public_streams,
                narrow=self.config.narrow,
            )
            cursor = self._new_queue_cursor(registered)
            reset = queue_reset_event(
                graph_id=self.config.graph_id,
                realm_id=self.config.realm_id,
                queue_id=registered.queue_id,
                feature_level=registered.feature_level,
            )
            await asyncio.to_thread(self.ledger.append, reset)
            await asyncio.to_thread(self.ledger.save_queue_cursor, cursor)
            await self._backfill()
            await on_commit([], False)
        self.health.zulip_connected = True
        self.health.last_error_code = None
        while not stop.is_set():
            raw_events = await self.client.get_events(
                queue_id=cursor.queue_id,
                last_event_id=cursor.last_event_id,
            )
            committed: list[SourceEvent] = []
            for raw in raw_events:
                event_id = raw.get("id")
                if not isinstance(event_id, int) or isinstance(event_id, bool):
                    raise ZulipError("events-contract-invalid", retryable=False)
                try:
                    event = normalize_zulip_event(
                        raw,
                        graph_id=self.config.graph_id,
                        realm_id=self.config.realm_id,
                        witness=cursor.witness,
                    )
                except ValueError as error:
                    # Zulip explicitly asks long-lived clients to tolerate fields
                    # and event kinds added by newer servers. The queue cursor can
                    # advance, but subscribed semantic events still fail closed.
                    if str(raw.get("type", "")) in SUBSCRIBED:
                        raise ZulipError("subscribed-event-invalid", retryable=False) from error
                    log.info("Ignoring unknown Zulip event type %r", raw.get("type"))
                    event = None
                if event is not None:
                    await asyncio.to_thread(self.ledger.append, event)
                    committed.append(event)
                cursor = QueueCursor(
                    cursor.queue_id,
                    cursor.witness,
                    event_id,
                    cursor.feature_level,
                )
                await asyncio.to_thread(self.ledger.save_queue_cursor, cursor)
                self.health.last_event_id = event_id
            if committed:
                await on_commit(committed, True)

    def _new_queue_cursor(self, registered: RegisteredQueue) -> QueueCursor:
        witness = f"zulip-queue:{sha256_bytes(registered.queue_id.encode())[:20]}"
        return QueueCursor(
            registered.queue_id,
            witness,
            registered.last_event_id,
            registered.feature_level,
        )

    async def _backfill(self) -> None:
        if self.config.backfill_limit == 0:
            return
        messages = await self.client.get_messages(
            anchor="newest",
            num_before=self.config.backfill_limit,
            num_after=0,
        )
        observed = int(time.time() * 1000)
        for message in messages:
            event = normalize_backfill_message(
                message,
                graph_id=self.config.graph_id,
                realm_id=self.config.realm_id,
                observed_at_ms=observed,
            )
            await asyncio.to_thread(self.ledger.append, event)
        self.health.ledger_events = self.ledger.count()

    def addressed(
        self, event: SourceEvent, bindings: tuple[AgentBinding, ...]
    ) -> tuple[AgentBinding, ...]:
        return addressed_agent_bindings(event, bindings)

    def reply_target(self, event: SourceEvent, targets: tuple[MessageTarget, ...]) -> MessageTarget:
        return target_for_event(event, targets)

    def resource(self, event: SourceEvent) -> str:
        message = event.payload.get("message")
        if isinstance(message, dict) and isinstance(message.get("id"), int):
            return f"zulip:realm:{event.realm_id}:message:{message['id']}"
        return f"zulip:realm:{event.realm_id}:event:{event.event_id}"

    def reply_to(self, event: SourceEvent) -> int:
        message = event.payload.get("message")
        if isinstance(message, dict):
            message_id = message.get("id")
            if isinstance(message_id, int) and not isinstance(message_id, bool) and message_id > 0:
                return message_id
        raise ValueError("addressed Zulip event omitted its message ID")

    async def send_reply(
        self, target: MessageTarget, binding: AgentBinding, text: str, event: SourceEvent
    ) -> int:
        # v1: one Meaningful Agent embodied by the configured bot account.
        return await self.client.send_message(
            message_type="channel",
            to=target.channel,
            topic=target.topic,
            content=text,
        )
