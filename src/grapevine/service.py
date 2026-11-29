from __future__ import annotations

import asyncio
import logging
import os
import signal
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from aiohttp import web

from .agent_reply import AgentReplyError, AgentReplyPlan
from .api import GrapevineApi
from .canonical import canonical_json, sha256_bytes
from .conduct_gate import ConductGate
from .config import Config
from .conversation import ConversationBackend
from .events import SourceEvent
from .garden import GardenClient, GardenError
from .ledger import EventLedger
from .projector import project
from .session_turns import (
    Replies,
    SessionHost,
    SessionTurns,
    command_id_for,
    thread_key_for,
)
from .zulip_backend import ZulipBackend


def default_backend(config: Config, ledger: EventLedger, health: Any) -> ConversationBackend:
    if config.backend == "matrix":
        from .matrix_backend import MatrixBackend

        return MatrixBackend(config, ledger, health)
    return ZulipBackend(config, ledger, health)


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
    replies: Replies = field(default_factory=Replies)

    def payload(self) -> dict[str, Any]:
        return {
            "replies": self.replies.mode,
            "replies_reason": self.replies.reason,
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


def refusal_note(error: GardenError) -> str | None:
    """What the Agent's user says in the thread when its turn could not run: what happened and
    what the owner can do, never a stack trace."""
    if error.status in {502, 503}:
        return (
            "I can't answer right now: Sophia Compute, which runs my replies, is not running. "
            "The owner can start it with `gardend service enable choreograph`."
        )
    if error.code == "workflow_failed":
        return (
            "I couldn't answer: my reply workflow failed in Sophia Compute. If no model key is "
            "set yet, the owner sets one with `gardend chat key set` (it stays with Sophia "
            "Compute); Sophia Compute's log says more."
        )
    if error.code == "operation_not_found":
        return (
            "I can't answer yet: my reply is not set up in this graph. The owner runs "
            "`grapevine local-setup`."
        )
    return f"I couldn't answer this time (the engine said {error.code or error.status})."


class GrapevineService:
    def __init__(self, config: Config, backend: ConversationBackend | None = None) -> None:
        self.config = config
        self.ledger = EventLedger(config.state_path)
        self.health = HealthState(ledger_events=self.ledger.count())
        self.backend: ConversationBackend = backend or default_backend(
            config, self.ledger, self.health
        )
        # The Zulip client, for callers that reach it directly (the browser API's identity broker
        # keeps its own).
        self.zulip = getattr(self.backend, "client", None)
        # Hosted: the owner and on-behalf-of identity are configured. Local: the owner is
        # the engine's, read at start (run), and no on-behalf-of identity is sent.
        self.garden = (
            self._garden_client(config.graph_owner)
            if config.publish_enabled and config.mode == "hosted"
            else None
        )
        self._health_runner: web.AppRunner | None = None
        self.conduct: ConductGate | None = None
        self.sessions: SessionTurns | None = None
        # One worker per thread (Matrix): a slow turn in one thread holds up no other.
        self._threads: dict[str, asyncio.Queue] = {}
        self._workers: dict[str, asyncio.Task] = {}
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
            compute_wait_seconds=self.config.compute_wait_seconds,
        )

    async def run(self, stop: asyncio.Event | None = None) -> None:
        stop = stop or asyncio.Event()
        await self._start_health()
        if self.config.publish_enabled and self.config.mode == "local":
            owner = await GardenClient.local_owner(
                self.config.gateway_base_url, token=self.config.gateway_service_token
            )
            self.garden = self._garden_client(owner)
            if hasattr(self.backend, "thread_messages"):
                # Agents who may address each other: conduct, read from the graph.
                self.conduct = ConductGate(
                    garden=self.garden,
                    backend=self.backend,
                    ledger=self.ledger,
                    graph_id=self.config.graph_id,
                )
                # Session turns, when the engine's door serves them for this graph.
                self.sessions = SessionTurns(
                    host=SessionHost(
                        self.config.gateway_base_url,
                        self.garden.route_prefix,
                        self.config.gateway_service_token,
                    ),
                    backend=self.backend,
                    ledger=self.ledger,
                    bindings=self.config.agent_bindings,
                    targets=self.config.message_targets,
                    replies=self.health.replies,
                    conduct=self.conduct,
                )
        await self.backend.start()
        self.backend.check_bindings(self.config.agent_bindings)
        if self.garden is not None:
            await self.garden.start()
            # Hosted: the gateway's role for the graph is the authority, and Grapevine needs an
            # editor's. Local: the owner-consented grapevine grant is (RDF updates and operation
            # invoke on one graph), and the engine reports such a token's role as "viewer", since
            # it holds none of the authoring writes; seeing the graph is the check here.
            await self.garden.bind(
                minimum_role="viewer" if self.config.mode == "local" else "editor"
            )
            self.health.garden_bound = True
        if self.sessions is not None:
            resumed = await self.sessions.resume(self._redispatch)
            if any(resumed.values()):
                log.warning("resumed after a restart: %s", resumed)
        self.health.ready = True
        try:
            await self.backend.run(stop, self._on_commit)
        finally:
            self.health.ready = False
            workers = list(self._workers.values())
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            if self.sessions is not None:
                await self.sessions.close()
            await self.backend.close()
            if self.garden is not None:
                await self.garden.close()
            await asyncio.to_thread(self.ledger.close)
            await self._stop_health()

    async def _on_commit(self, committed: list[SourceEvent], invoke: bool) -> None:
        await self._publish()
        if invoke and committed and self.conduct is not None:
            for event in committed:
                try:
                    target = self.backend.reply_target(event, self.config.message_targets)
                except AgentReplyError:
                    continue
                if event.kind.endswith(".message.upsert"):
                    stopped = await self.conduct.on_message(event, target)
                    if stopped and self.sessions is not None:
                        await self.sessions.cancel_thread(
                            thread_key_for(target.channel, target.topic)
                        )
        if invoke and committed:
            await self._invoke_agents(committed)

    async def _publish(self) -> None:
        events = await asyncio.to_thread(self.ledger.events)
        if not events:
            return  # nothing testified yet (a Matrix room with no history): nothing to project
        # The Meaningful Object projection is Zulip's; Matrix testimony is published as source
        # testimony, its objects not yet derived.
        bindings = self.config.agent_bindings if self.backend.source == "zulip" else ()
        packet = await asyncio.to_thread(project, events, agent_bindings=bindings)
        if self.garden is not None:
            await self.garden.publish(events, packet, source=self.backend.source)
        self.health.ledger_events = len(events)
        self.health.last_projection_subject = packet.subject

    async def _invoke_agents(self, events: list[SourceEvent]) -> None:
        if self.garden is None:
            return
        for event in events:
            for binding in self.backend.addressed(event, self.config.agent_bindings):
                if self.conduct is None:
                    await self._operation_turn(event, binding)  # Zulip: in order, as before
                else:
                    await self._redispatch(event, binding)

    async def _redispatch(self, event: SourceEvent, binding: Any) -> None:
        """Queue a turn on its thread's worker: turns of one thread in order, threads apart."""
        target = self.backend.reply_target(event, self.config.message_targets)
        key = thread_key_for(target.channel, target.topic)
        await asyncio.to_thread(
            self.ledger.add_session_command,
            command_id=command_id_for(event.event_id, binding.agent_ref),
            event_id=event.event_id,
            agent_ref=binding.agent_ref,
            agent_user=self.backend.agent_user(binding),
            thread_key=key,
        )
        queue = self._threads.setdefault(key, asyncio.Queue())
        queue.put_nowait((event, binding))
        worker = self._workers.get(key)
        if worker is None or worker.done():
            self._workers[key] = asyncio.create_task(self._work(key, queue))

    async def _work(self, key: str, queue: asyncio.Queue) -> None:
        while not queue.empty():
            event, binding = queue.get_nowait()
            try:
                await self._turn(event, binding)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 (one turn's failure must not end the thread)
                log.exception("the Agent's turn for %s failed", event.event_id)

    async def _turn(self, event: SourceEvent, binding: Any) -> None:
        """One turn of a thread with conduct (Matrix): the rules, then a session command when
        the door serves sessions, else the Operation."""
        command_id = command_id_for(event.event_id, binding.agent_ref)
        command = await asyncio.to_thread(self.ledger.session_command, command_id)
        if command is not None and command["state"] != "pending":
            return  # decided already (a duplicate delivery, or before a restart)
        target = self.backend.reply_target(event, self.config.message_targets)
        assert self.conduct is not None
        if not await self.conduct.before(event, binding, target):
            await asyncio.to_thread(self.ledger.update_session_command, command_id, state="refused")
            return
        if self.sessions is not None:
            budget = await self.conduct.session_budget(target, binding.agent_ref)
            if await self.sessions.submit(event, binding, target, budget):
                return
        await asyncio.to_thread(self.ledger.update_session_command, command_id, state="operation")
        await self._operation_turn(event, binding, decided=True)

    async def _operation_turn(
        self, event: SourceEvent, binding: Any, *, decided: bool = False
    ) -> None:
        """The Agent's turn as a published Operation's run (the path without sessions)."""
        assert self.garden is not None
        target = self.backend.reply_target(event, self.config.message_targets)
        if (
            not decided
            and self.conduct is not None
            and not await self.conduct.before(event, binding, target)
        ):
            return
        request = {
            "definitionDocumentId": binding.definition_document_id,
            "trigger": {
                "kind": f"{self.backend.source}.message.mention",
                "eventId": event.event_id,
                "resource": self.backend.resource(event),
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
                "replyToMessageId": self.backend.reply_to(event),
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
                return
            raise RuntimeError("agent turn has ambiguous prior delivery; refusing blind replay")
        try:
            result = await self.garden.invoke_operation(binding.operation_id, request)
        except GardenError as error:
            # No reply was planned; the turn stays offered (never replayed blind). The
            # person who asked is told, plainly and in the thread, and the
            # conversation goes on.
            log.error(
                "the Agent's turn for %s was refused: %s (%s)",
                event.event_id,
                error,
                error.code or "no code",
            )
            note = refusal_note(error)
            if note and self.config.mode == "local":
                try:
                    await self.backend.send_reply(target, binding, note, event)
                except Exception as failed:  # noqa: BLE001 (the note is best effort)
                    log.error("could not tell the room the turn failed: %s", failed)
            return
        plan = AgentReplyPlan.from_operation_result(
            result,
            event=event,
            binding=binding,
            target=target,
            reply_to=self.backend.reply_to(event),
        )
        await asyncio.to_thread(
            self.ledger.record_agent_plan,
            event_id=event.event_id,
            agent_ref=binding.agent_ref,
            plan=plan.as_dict(),
        )
        if plan.disposition != "responded":
            return
        assert plan.text is not None
        if self.conduct is not None and not await self.conduct.after(
            event, binding, target, plan.text
        ):
            return
        message_id = await self.backend.send_reply(target, binding, plan.text, event)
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
        install = getattr(self.backend, "install", None)
        if install is not None:
            install(app)  # a backend the chat system pushes to (a Matrix application service)
        self._health_runner = web.AppRunner(app, access_log=None)
        await self._health_runner.setup()
        site = web.TCPSite(self._health_runner, self.config.health_host, self.config.health_port)
        await site.start()
        socket_path = getattr(self.backend, "socket_path", None)
        if socket_path:
            # A homeserver that reaches Grapevine over a Unix socket in the home (owner-only).
            path = Path(socket_path)
            path.unlink(missing_ok=True)  # noqa: ASYNC240 (once, at start)
            await web.UnixSite(self._health_runner, str(path)).start()
            os.chmod(path, 0o600)

    async def _stop_health(self) -> None:
        if self._health_runner is not None:
            await self._health_runner.cleanup()
            self._health_runner = None
        socket_path = getattr(self.backend, "socket_path", None)
        if socket_path:
            Path(socket_path).unlink(missing_ok=True)  # noqa: ASYNC240 (once, at stop)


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
