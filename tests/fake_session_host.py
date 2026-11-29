"""A fake of the engine's door to Sophia Compute's agent sessions, written from the session
contract alone (Choreograph ``docs/agent-session-contract.md``, sections 3 to 7 and 9).

Routes, under the door's graph address ``/o/{owner}/g/{graph}``:

- ``POST   …/agent-sessions``                       create or continue (3, 3.1, 3.2)
- ``GET    …/agent-sessions/thread``                the lookup (3.3)
- ``GET    …/agent-sessions/{id}``                  the session, with its budget (6)
- ``GET    …/agent-sessions/{id}/events``           JSON (``since``) or SSE (``Last-Event-ID``),
                                                    with ``:ok`` and ``:keepalive`` comments, and
                                                    410 ``resume_point_expired`` (7, 7.1)
- ``GET    …/agent-sessions/{id}/commands``         the stored command records
- ``POST   …/agent-sessions/{id}/commands``         prompt, follow_up, chime, cancel (4)

What the "agent" answers is scripted per test: ``host.answer`` is called with
``(session, command)`` and returns an :class:`Answer` (or a coroutine of one): the output, the
outcome, how long the turn takes, the usage, or a ``turn.failed`` code. ``host.refuse`` makes every
route answer one refusal (an older engine's 404, a door that refuses for want of the grant, a
Compute that is not running). ``host.prune`` drops old events, so a resume point expires.

Where the contract left a choice, this fake makes one and names it in ``CHOICES``.
"""

from __future__ import annotations

import asyncio
import inspect
import itertools
import json
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from aiohttp import web

CHOICES = [
    "Door path: the contract's section 9 names /g/{graph}/agent-sessions; the engine's other "
    "graph routes are also reached as /o/{owner}/g/{graph}/…, which this fake serves (and which "
    "Grapevine uses, as for operations).",
    "At most one message.completed per command; a command's turn ends with exactly one of "
    "message.completed, turn.failed or budget.exhausted (message_turns).",
    "budget.exhausted with dimension message_turns carries the turn's output and is the command's "
    "end (no message.completed follows); the command settles completed.",
    "A 410 resume is rebuilt from GET …/{id}/commands (the contract names a transcript in "
    "`document` without its shape); a command record's `result` is {output, outcome}.",
    "Settled by the amended contract: `driver` is named apart from the speaker, an Agent's "
    "message (`speaker.kind: agent`) is always a chime, and a create whose speaker is an Agent "
    "without `driver` is 400.",
    "A create refused with 409 budget_exhausted records no command: a retry is refused again, "
    "never answered as a duplicate.",
    "cancel's commandId and idempotencyKey are the same value; a cancel ends only the running "
    "turn, never a queued one.",
    "Usage against the token budget is inputTokens + outputTokens.",
    "Settled by the engine's door: its refusals are {ok:false, error, code} with stable codes "
    "(403 sessions_grant_required, 503 service_not_ready / service_not_installed / "
    "service_unavailable, 502 service_transport_failed); an older engine answers 404, empty.",
    "The opening message is not a command row: GET …/commands omits it, and GET …/{id} carries "
    "its answer as session.result {output, outcome, status} once answered.",
    "turn.failed with code cancelled is followed by command.failed for that command, and the "
    "cancel command itself by command.completed.",
]

CREATE_FIELDS = {
    "agent",
    "threadKey",
    "clientId",
    "commandId",
    "text",
    "speaker",
    "eventId",
    "context",
    "modeIri",
    "budget",
    "kind",
    "graphId",
    "driver",
}
RETRY_FIELDS = ("text", "kind", "speaker", "context", "eventId")


@dataclass
class Answer:
    output: str = ""
    outcome: str = "reply"  # reply | no_reply | needs_person
    delay: float = 0.0
    input_tokens: int = 10
    output_tokens: int = 10
    fail: str | None = None  # a turn.failed code
    message_turns_exhausted: bool = False


@dataclass
class Command:
    command_id: str
    session_id: str
    name: str
    client_id: str
    payload: dict[str, Any]
    request: dict[str, Any]
    state: str = "queued"
    result: dict[str, Any] | None = None
    error: str | None = None
    submitted_at: int = field(default_factory=lambda: int(time.time() * 1000))
    completed_at: int | None = None
    opening: bool = False  # the session's opening message: not a command row (contract 7.1)

    def record(self) -> dict[str, Any]:
        return {
            "command_id": self.command_id,
            "session_id": self.session_id,
            "idempotency_key": self.command_id,
            "name": self.name,
            "payload": self.payload,
            "client_id": self.client_id,
            "state": self.state,
            "result": self.result,
            "error": self.error,
            "submitted_at": self.submitted_at,
            "completed_at": self.completed_at,
        }


@dataclass
class Session:
    session_id: str
    graph: str
    agent_key: str
    agent_uri: str
    thread_key: str
    driver: str
    turns_limit: int | None
    tokens_limit: int | None
    previous: str | None = None
    state: str = "live"
    turns_used: int = 0
    tokens_spent: int = 0
    events: list[dict[str, Any]] = field(default_factory=list)
    oldest_kept: int = 1
    commands: dict[str, Command] = field(default_factory=dict)
    queue: asyncio.Queue = field(default_factory=asyncio.Queue)
    running: Command | None = None
    running_task: asyncio.Task | None = None
    worker: asyncio.Task | None = None
    changed: asyncio.Event = field(default_factory=asyncio.Event)

    def budget(self) -> dict[str, Any]:
        return {
            "turns": {"limit": self.turns_limit, "used": self.turns_used},
            "tokens": {"limit": self.tokens_limit, "spent": self.tokens_spent, "reserved": 0},
        }

    @property
    def head(self) -> int:
        return self.events[-1]["seq"] if self.events else 0


def _error(status: int, code: str, words: str = "", **extra: Any) -> web.Response:
    return web.json_response({"error": words or code, "code": code, **extra}, status=status)


class FakeSessionHost:
    def __init__(
        self,
        *,
        token: str | None = None,
        owner: str = "user:owner",
        graph: str = "grapevine",
        keepalive_seconds: float = 15.0,
    ) -> None:
        self.token = token
        self.owner = owner
        self.graph = graph
        self.keepalive_seconds = keepalive_seconds
        self.answer: Callable[[Session, Command], Any] = lambda s, c: Answer(
            output=f"heard: {c.payload.get('text', '')}"
        )
        self.refuse: tuple[int, str | None] | None = None
        # When set (and not yet open), a create waits for it before it is taken: a test can stop
        # the client while its POST is in flight.
        self.create_gate: asyncio.Event | None = None
        self.sessions: dict[str, Session] = {}
        self.threads: dict[tuple[str, str, str], str] = {}
        self.command_threads: dict[str, str] = {}
        self.requests: list[tuple[str, str, Any]] = []
        self.streams_opened: list[tuple[str, str | None]] = []
        self.expired: list[tuple[str, int]] = []  # (session, resume point) answered 410
        self._seq = itertools.count(1)
        self._runner: web.AppRunner | None = None
        self.url = ""

    # ---- lifecycle
    async def start(self) -> str:
        app = web.Application()
        base = "/o/{owner}/g/{graph}/agent-sessions"
        app.router.add_post(base, self._create)
        app.router.add_get(base + "/thread", self._lookup)
        app.router.add_get(base + "/{sid}", self._session)
        app.router.add_get(base + "/{sid}/events", self._events)
        app.router.add_get(base + "/{sid}/commands", self._commands_list)
        app.router.add_post(base + "/{sid}/commands", self._command)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
        self.url = f"http://127.0.0.1:{port}"
        return self.url

    async def close(self) -> None:
        for session in self.sessions.values():
            for task in (session.worker, session.running_task):
                if task is not None:
                    task.cancel()
        if self._runner is not None:
            await self._runner.cleanup()

    # ---- test controls
    def prune(self, session_id: str, keep_from_seq: int) -> None:
        """Retention: drop events before ``keep_from_seq`` (the newest is always kept)."""
        session = self.sessions[session_id]
        keep_from_seq = min(keep_from_seq, session.head)
        session.events = [e for e in session.events if e["seq"] >= keep_from_seq]
        session.oldest_kept = keep_from_seq

    def end(self, session_id: str) -> None:
        session = self.sessions[session_id]
        session.state = "ended"
        session.changed.set()

    def events_of(self, session_id: str, type_: str | None = None) -> list[dict[str, Any]]:
        return [e for e in self.sessions[session_id].events if type_ is None or e["type"] == type_]

    def commands_named(self, name: str) -> list[Command]:
        return [c for s in self.sessions.values() for c in s.commands.values() if c.name == name]

    # ---- helpers
    def _gate(self, request: web.Request) -> web.Response | None:
        self.requests.append((request.method, request.path, request.query_string))
        if self.refuse is not None:
            status, code = self.refuse
            if code is None:
                return web.Response(status=status)  # an older engine: an empty 404
            return web.json_response({"ok": False, "error": code, "code": code}, status=status)
        if self.token and request.headers.get("authorization") != f"Bearer {self.token}":
            return _error(401, "unauthenticated")
        if request.match_info["graph"] != self.graph or request.match_info["owner"] != self.owner:
            return _error(404, "graph_not_found")
        return None

    def _emit(self, session: Session, type_: str, command_id: str | None, payload: dict) -> None:
        session.events.append(
            {
                "sessionId": session.session_id,
                "seq": session.head + 1,
                "ts": int(time.time() * 1000),
                "type": type_,
                "commandId": command_id,
                "payload": payload,
            }
        )
        session.changed.set()

    def _answer(self, session: Session, command: Command, created: bool, duplicate: bool):
        return {
            "sessionId": session.session_id,
            "created": created,
            "duplicate": duplicate,
            "threadKey": session.thread_key,
            "command": {
                "commandId": command.command_id,
                "kind": command.name,
                "state": command.state,
            },
            "agent": {
                "agentId": session.agent_uri.rsplit(":", 1)[-1],
                "agentUri": session.agent_uri,
            },
            "mode": None,
            "driver": session.driver,
            "previousSessionId": session.previous,
            "budget": session.budget(),
        }

    def _accept(self, session: Session, command: Command) -> web.Response | None:
        """Queue a message (prompt, follow_up, chime), or refuse it for the turns budget."""
        if session.turns_limit is not None and session.turns_used >= session.turns_limit:
            self._emit(
                session,
                "budget.exhausted",
                command.command_id,
                {"commandId": command.command_id, "code": "budget_exhausted", "dimension": "turns"},
            )
            return _error(409, "budget_exhausted", "this thread's turns are spent")
        session.turns_used += 1
        session.commands[command.command_id] = command
        self.command_threads[command.command_id] = session.thread_key
        self._emit(
            session,
            "command.accepted",
            command.command_id,
            {"commandId": command.command_id, "name": command.name, "targetGeneration": 1},
        )
        session.queue.put_nowait(command)
        if session.worker is None or session.worker.done():
            session.worker = asyncio.create_task(self._work(session))
        return None

    # ---- the agent's side
    async def _work(self, session: Session) -> None:
        while session.state != "ended":
            command = await session.queue.get()
            session.running = command
            command.state = "delivered"
            self._emit(
                session,
                "input.follow_up" if command.name == "chime" else f"input.{command.name}",
                command.command_id,
                {"value": {**command.payload, "commandId": command.command_id}},
            )
            self._emit(
                session,
                "turn.started",
                command.command_id,
                {"value": {"turn": 1, "commandId": command.command_id, "model": "fake"}},
            )
            session.running_task = asyncio.create_task(self._turn(session, command))
            try:
                await session.running_task
            except asyncio.CancelledError:
                if session.state == "ended":
                    return
                self._fail(session, command, "cancelled", "stopped, as asked", 0)
            finally:
                session.running = None
                session.running_task = None

    async def _turn(self, session: Session, command: Command) -> None:
        answer = self.answer(session, command)
        if inspect.isawaitable(answer):
            answer = await answer
        if answer.delay:
            await asyncio.sleep(answer.delay)
        used = answer.input_tokens + answer.output_tokens
        usage = {
            "inputTokens": answer.input_tokens,
            "outputTokens": answer.output_tokens,
            "costUsdMicros": 0,
            "calls": 1,
        }
        if answer.fail:
            self._fail(session, command, answer.fail, f"failed: {answer.fail}", used, usage)
            return
        if session.tokens_limit is not None and session.tokens_spent + used > session.tokens_limit:
            self._fail(session, command, "budget_exhausted", "the tokens are spent", 0)
            return
        session.tokens_spent += used
        output = "" if answer.outcome == "no_reply" else answer.output
        if answer.message_turns_exhausted:
            self._emit(
                session,
                "budget.exhausted",
                command.command_id,
                {
                    "value": {
                        "commandId": command.command_id,
                        "dimension": "message_turns",
                        "output": output,
                        "turns": 24,
                        "usage": usage,
                    }
                },
            )
        else:
            for piece in _pieces(output):
                self._emit(
                    session, "message.delta", command.command_id, {"value": {"delta": piece}}
                )
            self._emit(
                session,
                "message.completed",
                command.command_id,
                {
                    "value": {
                        "output": output,
                        "outcome": answer.outcome,
                        "commandId": command.command_id,
                        "model": "fake",
                        "provider": "fake",
                        "usage": usage,
                    }
                },
            )
        self._emit(
            session,
            "turn.completed",
            command.command_id,
            {"value": {"turn": 1, "commandId": command.command_id, "model": "fake"}},
        )
        command.state = "completed"
        command.result = {"output": output, "outcome": answer.outcome}
        command.completed_at = int(time.time() * 1000)
        self._emit(
            session,
            "command.completed",
            command.command_id,
            {"commandId": command.command_id, "name": command.name, "generation": 1},
        )

    def _fail(self, session, command, code, words, used, usage=None) -> None:
        session.tokens_spent += used
        usage = usage or {"inputTokens": 0, "outputTokens": 0, "costUsdMicros": 0, "calls": 0}
        self._emit(
            session,
            "turn.failed",
            command.command_id,
            {
                "value": {
                    "message": words,
                    "code": code,
                    "commandId": command.command_id,
                    "usage": usage,
                }
            },
        )
        command.state = "failed"
        command.error = code
        command.completed_at = int(time.time() * 1000)
        self._emit(
            session,
            "command.failed",
            command.command_id,
            {"commandId": command.command_id, "name": command.name, "error": code},
        )

    # ---- routes
    async def _create(self, request: web.Request) -> web.Response:
        refused = self._gate(request)
        if refused is not None:
            return refused
        if self.create_gate is not None:
            await asyncio.shield(self.create_gate.wait())
        try:
            body = await request.json()
        except ValueError:
            return _error(400, "request_invalid", "not JSON")
        if not isinstance(body, dict) or set(body) - CREATE_FIELDS:
            return _error(
                400, "request_invalid", f"unknown fields {sorted(set(body) - CREATE_FIELDS)}"
            )
        for name in ("agent", "threadKey", "clientId", "commandId", "text"):
            if not body.get(name):
                return _error(400, "request_invalid", f"{name} is required")
        for name in ("threadKey", "clientId", "commandId"):
            value = body[name]
            if not isinstance(value, str) or len(value) > 256 or any(c.isspace() for c in value):
                return _error(400, "request_invalid", f"{name} is not an identifier")
        if (
            not isinstance(body["text"], str)
            or not body["text"].strip()
            or len(body["text"]) > 32000
        ):
            return _error(400, "request_invalid", "text")
        context = body.get("context", [])
        if not isinstance(context, list) or len(context) > 50:
            return _error(400, "request_invalid", "context")
        for item in context:
            if (
                not isinstance(item, dict)
                or set(item) != {"sender", "eventId", "text"}
                or not (1 <= len(item["text"]) <= 4000)
            ):
                return _error(400, "request_invalid", "context item")
        speaker = body.get("speaker", {"name": body["clientId"], "kind": "person"})
        if (
            not isinstance(speaker, dict)
            or set(speaker) - {"name", "kind", "agentUri"}
            or speaker.get("kind", "person") not in {"person", "agent"}
            or ("agentUri" in speaker and speaker.get("kind") != "agent")
        ):
            return _error(400, "request_invalid", "speaker")
        by_agent = speaker.get("kind") == "agent"
        agent = body["agent"]
        if not isinstance(agent, dict) or len(agent) != 1:
            return _error(400, "request_invalid", "agent")
        if "builtin" in agent:
            agent_key, agent_uri = "builtin:workspace-chat", "urn:sophia:agent:workspace-chat"
        elif "definitionDocumentId" in agent:
            agent_key = f"definition:{agent['definitionDocumentId']}"
            agent_uri = f"urn:sophia:agent:{agent['definitionDocumentId']}"
        else:
            return _error(400, "request_invalid", "agent")
        thread = body["threadKey"]
        command_id = body["commandId"]
        key = (self.graph, agent_key, thread)
        known_thread = self.command_threads.get(command_id)
        if known_thread is not None and known_thread != thread:
            return _error(409, "command_conflict", "commandId belongs to another thread")
        session = self.sessions.get(self.threads.get(key, ""))
        if session is not None and command_id in session.commands:
            command = session.commands[command_id]
            if any(command.request.get(n) != body.get(n) for n in RETRY_FIELDS):
                return _error(409, "command_conflict", "a different message under this commandId")
            created = command.request.get("_created", False)
            return web.json_response(self._answer(session, command, created, True), status=200)
        created = False
        previous = None
        if session is None or session.state == "ended":
            if by_agent and not body.get("driver"):
                return _error(400, "request_invalid", "an Agent's create names the driver")
            previous = session.session_id if session is not None else None
            budget = body.get("budget") or {}
            session = Session(
                session_id="ags_" + secrets.token_hex(10),
                graph=self.graph,
                agent_key=agent_key,
                agent_uri=agent_uri,
                thread_key=thread,
                driver=body.get("driver") or body["clientId"],
                turns_limit=budget.get("turns"),
                tokens_limit=budget.get("tokens"),
                previous=previous,
            )
            self.sessions[session.session_id] = session
            self.threads[key] = session.session_id
            created = True
        kind = body.get("kind")
        if kind is None:
            if by_agent:
                kind = "chime"  # an Agent never drives
            else:
                kind = "prompt" if body["clientId"] == session.driver else "chime"
        if kind == "prompt" and (by_agent or body["clientId"] != session.driver):
            return _error(409, "not_driver", "only the driver prompts")
        payload = {k: body[k] for k in ("text", "speaker", "context", "eventId") if k in body}
        if kind == "chime":
            payload["clientId"] = body["clientId"]
        command = Command(
            command_id,
            session.session_id,
            kind,
            body["clientId"],
            payload,
            {**{n: body.get(n) for n in RETRY_FIELDS}, "_created": created},
        )
        command.opening = created
        refused = self._accept(session, command)
        if refused is not None:
            if created:  # nothing was accepted: the session holds no message
                pass
            return refused
        return web.json_response(self._answer(session, command, created, False), status=202)

    async def _lookup(self, request: web.Request) -> web.Response:
        refused = self._gate(request)
        if refused is not None:
            return refused
        query = request.query
        if "builtin" in query:
            agent_key = "builtin:workspace-chat"
        elif "definitionDocumentId" in query:
            agent_key = f"definition:{query['definitionDocumentId']}"
        else:
            return _error(400, "request_invalid", "the agent")
        session = self.sessions.get(
            self.threads.get((self.graph, agent_key, query.get("threadKey", "")), "")
        )
        if session is None:
            return _error(404, "thread_not_found")
        return web.json_response(
            {
                "sessionId": session.session_id,
                "state": session.state,
                "threadKey": session.thread_key,
                "agent": {"agentUri": session.agent_uri},
                "mode": None,
                "driver": session.driver,
                "lastSeq": session.head,
                "budget": session.budget(),
            }
        )

    def _session_or_404(self, request: web.Request) -> Session | web.Response:
        refused = self._gate(request)
        if refused is not None:
            return refused
        session = self.sessions.get(request.match_info["sid"])
        if session is None or session.graph != request.match_info["graph"]:
            return _error(404, "session_not_found")
        return session

    async def _session(self, request: web.Request) -> web.Response:
        session = self._session_or_404(request)
        if isinstance(session, web.Response):
            return session
        opening = next((c for c in session.commands.values() if c.opening), None)
        result = None
        if opening is not None and opening.state in {"completed", "failed"}:
            result = {
                **(opening.result or {}),
                "status": opening.state,
                **({"code": opening.error} if opening.error else {}),
            }
        return web.json_response(
            {
                "session": {"sessionId": session.session_id, "result": result},
                "sessionId": session.session_id,
                "state": session.state,
                "driver": session.driver,
                "thread": {"turns": {"limit": session.turns_limit, "used": session.turns_used}},
                "budget": session.budget(),
            }
        )

    async def _commands_list(self, request: web.Request) -> web.Response:
        session = self._session_or_404(request)
        if isinstance(session, web.Response):
            return session
        return web.json_response(
            {"commands": [c.record() for c in session.commands.values() if not c.opening]}
        )

    async def _command(self, request: web.Request) -> web.Response:
        session = self._session_or_404(request)
        if isinstance(session, web.Response):
            return session
        body = await request.json()
        name, command_id = body.get("name"), body.get("commandId")
        client_id = body.get("clientId", "")
        if name not in {"prompt", "follow_up", "chime", "cancel"} or not command_id:
            return _error(400, "request_invalid", "name or commandId")
        if session.state == "ended":
            return _error(409, "agent_session_command_rejected", "session_ended: it has ended")
        existing = session.commands.get(command_id)
        if existing is not None:
            return web.json_response(
                {"command": existing.record(), "duplicate": True, "driver": session.driver}
            )
        if name in {"prompt", "follow_up"} and client_id != session.driver:
            return _error(409, "agent_session_command_rejected", "not_driver: only the driver")
        command = Command(
            command_id, session.session_id, name, client_id, body.get("payload", {}), body
        )
        if name == "cancel":
            running = session.running_task
            if running is None or running.done():
                return web.json_response(
                    {
                        "command": None,
                        "duplicate": False,
                        "nothingRunning": True,
                        "code": "nothing_running",
                    }
                )
            session.commands[command_id] = command
            running.cancel()
            command.state = "completed"
            self._emit(
                session,
                "command.completed",
                command_id,
                {"commandId": command_id, "name": "cancel", "generation": 1},
            )
            return web.json_response(
                {"command": command.record(), "duplicate": False, "driver": session.driver},
                status=202,
            )
        refused = self._accept(session, command)
        if refused is not None:
            return refused
        return web.json_response(
            {"command": command.record(), "duplicate": False, "driver": session.driver}, status=202
        )

    async def _events(self, request: web.Request) -> web.StreamResponse:
        session = self._session_or_404(request)
        if isinstance(session, web.Response):
            return session
        raw = request.headers.get("Last-Event-ID") or request.query.get("since")
        since = int(raw) if raw not in (None, "") else -1
        self.streams_opened.append((session.session_id, raw))
        if since >= 0 and since + 1 < session.oldest_kept:
            self.expired.append((session.session_id, since))
            return _error(
                410,
                "resume_point_expired",
                "the resume point has been pruned",
                oldestSeq=session.oldest_kept,
                headSeq=session.head,
                retentionMs=1000,
            )
        if "text/event-stream" not in request.headers.get("accept", ""):
            after = [e for e in session.events if e["seq"] > since]
            return web.json_response(after, headers={"X-Next-Since": str(session.head)})
        response = web.StreamResponse(
            headers={"content-type": "text/event-stream", "cache-control": "no-store"}
        )
        await response.prepare(request)
        await response.write(b":ok\n\n")
        sent = since
        try:
            while True:
                session.changed.clear()
                for event in [e for e in session.events if e["seq"] > sent]:
                    frame = (
                        f"event: {event['type']}\nid: {event['seq']}\ndata: {json.dumps(event)}\n\n"
                    )
                    await response.write(frame.encode())
                    sent = event["seq"]
                if session.state == "ended":
                    break
                try:
                    await asyncio.wait_for(session.changed.wait(), self.keepalive_seconds)
                except TimeoutError:
                    await response.write(b":keepalive\n\n")
        except (ConnectionResetError, asyncio.CancelledError):
            return response
        await response.write_eof()
        return response


def _pieces(text: str) -> list[str]:
    if not text:
        return []
    middle = max(1, len(text) // 2)
    return [text[:middle], text[middle:]] if len(text) > 1 else [text]
