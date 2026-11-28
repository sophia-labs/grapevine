from __future__ import annotations

import asyncio
import logging
import signal
import time
from dataclasses import dataclass, field
from typing import Any

from aiohttp import web

from .agent_reply import AgentReplyPlan, target_for_event
from .api import GrapevineApi
from .canonical import canonical_json, sha256_bytes
from .config import Config
from .events import (
    SourceEvent,
    normalize_backfill_message,
    normalize_zulip_event,
    queue_reset_event,
)
from .garden import GardenClient
from .ledger import EventLedger, QueueCursor
from .projector import addressed_agent_bindings, project
from .zulip_api import RegisteredQueue, ZulipClient, ZulipError

log = logging.getLogger(__name__)


@dataclass
class HealthState:
    started_at_ms: int = field(default_factory=lambda: int(time.time() * 1000))
    ready: bool = False
    zulip_connected: bool = False
    garden_bound: bool = False
    ledger_events: int = 0
    last_event_id: int | None = None
    last_projection_subject: str | None = None
    last_error_code: str | None = None

    def payload(self) -> dict[str, Any]:
        return {
            "ok": self.ready and self.zulip_connected and self.last_error_code is None,
            "ready": self.ready,
            "zulip_connected": self.zulip_connected,
            "garden_bound": self.garden_bound,
            "ledger_events": self.ledger_events,
            "last_event_id": self.last_event_id,
            "last_projection_subject": self.last_projection_subject,
            "last_error_code": self.last_error_code,
            "started_at_ms": self.started_at_ms,
        }


class GrapevineService:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.ledger = EventLedger(config.state_path)
        self.health = HealthState(ledger_events=self.ledger.count())
        self.zulip = ZulipClient(
            config.zulip_site,
            email=config.zulip_email,
            api_key=config.zulip_api_key,
        )
        # Hosted: the owner and on-behalf-of identity are configured. Local: the owner is
        # the engine's, read at start (run), and no on-behalf-of identity is sent.
        self.garden = (
            self._garden_client(config.graph_owner)
            if config.publish_enabled and config.mode == "hosted"
            else None
        )
        self._health_runner: web.AppRunner | None = None
        self.api = (
            GrapevineApi(config, self.ledger, on_source_commit=self._publish)
            if config.api_enabled
            else None
        )

    def _garden_client(self, owner: str) -> GardenClient:
        return GardenClient(
            self.config.gateway_base_url,
            service_token=self.config.gateway_service_token,
            on_behalf_of=self.config.on_behalf_of if self.config.mode == "hosted" else None,
            owner_principal=owner,
            graph_id=self.config.graph_id,
        )

    async def run(self, stop: asyncio.Event | None = None) -> None:
        stop = stop or asyncio.Event()
        await self._start_health()
        if self.config.publish_enabled and self.config.mode == "local":
            owner = await GardenClient.local_owner(
                self.config.gateway_base_url, token=self.config.gateway_service_token
            )
            self.garden = self._garden_client(owner)
        await self.zulip.start()
        own_user = await self.zulip.get_own_user()
        own_user_id = own_user.get("user_id")
        if self.config.agent_bindings and any(
            binding.zulip_user_id != own_user_id for binding in self.config.agent_bindings
        ):
            raise RuntimeError("every v1 Agent binding must address the configured Zulip bot user")
        if self.garden is not None:
            await self.garden.start()
            await self.garden.bind(minimum_role="editor")
            self.health.garden_bound = True
        self.health.ready = True
        try:
            while not stop.is_set():
                try:
                    await self._run_queue(stop)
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
        finally:
            self.health.ready = False
            await self.zulip.close()
            if self.garden is not None:
                await self.garden.close()
            await asyncio.to_thread(self.ledger.close)
            await self._stop_health()

    async def _run_queue(self, stop: asyncio.Event) -> None:
        cursor = await asyncio.to_thread(self.ledger.load_queue_cursor)
        if cursor is None:
            registered = await self.zulip.register_queue(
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
            await self._publish()
        self.health.zulip_connected = True
        self.health.last_error_code = None
        while not stop.is_set():
            raw_events = await self.zulip.get_events(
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
                    if str(raw.get("type", "")) in {
                        "message",
                        "update_message",
                        "delete_message",
                        "reaction",
                        "realm_user",
                        "subscription",
                    }:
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
                await self._publish()
                await self._invoke_agents(committed)

    def _new_queue_cursor(self, registered: RegisteredQueue) -> QueueCursor:
        from .canonical import sha256_bytes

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
        messages = await self.zulip.get_messages(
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

    async def _publish(self) -> None:
        events = await asyncio.to_thread(self.ledger.events)
        packet = await asyncio.to_thread(project, events, agent_bindings=self.config.agent_bindings)
        if self.garden is not None:
            await self.garden.publish(events, packet)
        self.health.ledger_events = len(events)
        self.health.last_projection_subject = packet.subject

    async def _invoke_agents(self, events: list[SourceEvent]) -> None:
        if self.garden is None:
            return
        for event in events:
            for binding in addressed_agent_bindings(event, self.config.agent_bindings):
                target = target_for_event(event, self.config.message_targets)
                request = {
                    "definitionDocumentId": binding.definition_document_id,
                    "trigger": {
                        "kind": "zulip.message.mention",
                        "eventId": event.event_id,
                        "resource": _event_resource(event),
                        "agentRef": binding.agent_ref,
                    },
                    "contextRefs": [event.source_ref],
                    "sourceCommit": {
                        "eventId": event.event_id,
                        "sourceRef": event.source_ref,
                        "digest": event.digest,
                    },
                    "replyPolicy": {
                        "schema": "sophia.grapevine.reply-policy.v1",
                        "targetId": target.target_id,
                        "replyToMessageId": _event_message_id(event),
                        "maxReplyChars": 10_000,
                        "replySchemaRef": "https://sophia.dev/grapevine/v1/agent-reply.schema.json",
                    },
                }
                request_sha256 = sha256_bytes(canonical_json(request))
                receipt, created = await asyncio.to_thread(
                    self.ledger.begin_agent_turn,
                    event_id=event.event_id,
                    agent_ref=binding.agent_ref,
                    request_sha256=request_sha256,
                )
                if not created:
                    if receipt.state in {"sent", "no_action", "needs_human"}:
                        continue
                    raise RuntimeError(
                        "agent turn has ambiguous prior delivery; refusing blind replay"
                    )
                result = await self.garden.invoke_operation(binding.operation_id, request)
                plan = AgentReplyPlan.from_operation_result(
                    result,
                    event=event,
                    binding=binding,
                    target=target,
                )
                await asyncio.to_thread(
                    self.ledger.record_agent_plan,
                    event_id=event.event_id,
                    agent_ref=binding.agent_ref,
                    plan=plan.as_dict(),
                )
                if plan.disposition != "responded":
                    continue
                assert plan.text is not None
                message_id = await self.zulip.send_message(
                    message_type="channel",
                    to=target.channel,
                    topic=target.topic,
                    content=plan.text,
                )
                await asyncio.to_thread(
                    self.ledger.commit_agent_delivery,
                    event_id=event.event_id,
                    agent_ref=binding.agent_ref,
                    zulip_message_id=message_id,
                )

    async def _start_health(self) -> None:
        app = web.Application(client_max_size=64 * 1024)

        async def health(_request: web.Request) -> web.Response:
            status = 200 if self.health.payload()["ok"] else 503
            return web.json_response(self.health.payload(), status=status)

        async def live(_request: web.Request) -> web.Response:
            return web.json_response({"ok": True, "started_at_ms": self.health.started_at_ms})

        app.router.add_get("/livez", live)
        app.router.add_get("/healthz", health)
        app.router.add_get("/readyz", health)
        if self.api is not None:
            self.api.install(app)
        self._health_runner = web.AppRunner(app, access_log=None)
        await self._health_runner.setup()
        site = web.TCPSite(self._health_runner, self.config.health_host, self.config.health_port)
        await site.start()

    async def _stop_health(self) -> None:
        if self._health_runner is not None:
            await self._health_runner.cleanup()
            self._health_runner = None


def _event_resource(event: SourceEvent) -> str:
    message = event.payload.get("message")
    if isinstance(message, dict) and isinstance(message.get("id"), int):
        return f"zulip:realm:{event.realm_id}:message:{message['id']}"
    return f"zulip:realm:{event.realm_id}:event:{event.event_id}"


def _event_message_id(event: SourceEvent) -> int:
    message = event.payload.get("message")
    if isinstance(message, dict):
        message_id = message.get("id")
        if isinstance(message_id, int) and not isinstance(message_id, bool) and message_id > 0:
            return message_id
    raise ValueError("addressed Zulip event omitted its message ID")


async def run_service(config: Config) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for value in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(value, stop.set)
            installed.append(value)
        except NotImplementedError:  # pragma: no cover
            pass
    try:
        await GrapevineService(config).run(stop)
    finally:
        for value in installed:
            loop.remove_signal_handler(value)
