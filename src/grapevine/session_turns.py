"""Session turns: a chat thread is one agent session in Sophia Compute, continued by each reply.

Grapevine is the session's client (never its driver: the person who started the thread is, by the
``clientId`` Grapevine sends for each message). For each message addressed to an Agent it sends
one command, create-or-continue (``POST …/agent-sessions``), keyed by
``sha256(event id, agent ref)``, and reads the session's event stream: one Matrix message per
``message.completed`` whose ``outcome`` is ``reply`` or ``needs_person``, nothing for
``no_reply``, one plain line for a ``turn.failed``. The ledger holds thread → session, the last
event seen, and every command with its state, so a restart resumes where it was and says nothing
twice. The contract is Choreograph's ``docs/agent-session-contract.md``.

When the door does not serve session routes for this graph (an older engine: 404; a door that
refuses for want of the sessions grant: 403; Sophia Compute not running: 502, 503 or no answer)
the turn goes the Operation path instead; :class:`Replies` keeps which one is in use, and why.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import aiohttp

from .canonical import sha256_bytes
from .events import SourceEvent

log = logging.getLogger(__name__)

# What the person reads in the thread for each turn.failed code (contract section 7). A
# cancelled turn says nothing: "stop" already said "Stopped, as asked."
FAILURE_LINES = {
    "model_key_missing": (
        "I couldn't answer: no model key is set up on this computer. The owner sets one with "
        "`gardend chat key set`."
    ),
    "model_refused": "I couldn't answer: the model would not answer this time. Try again later.",
    "budget_exhausted": (
        "I have stopped: this thread's budget is spent. Start a new thread to go on."
    ),
    "tool_not_served": "I couldn't answer: I need a tool this graph does not offer.",
    "session_ended": "This conversation has ended. A new message starts a new one.",
    "cancelled": "",
    "internal": ("I couldn't answer: something went wrong in Sophia Compute. Its log says more."),
}
UNSAID = {"no_reply"}
CONTEXT_LIMIT, CONTEXT_TEXT_LIMIT = 50, 4000
# Codes the contract gives the create route: these are answers from a host that serves sessions,
# never a reason to take the Operation path.
SESSION_CODES = {
    "request_invalid",
    "unauthenticated",
    "graph_binding_mismatch",
    "graph_role_required",
    "definition_not_found",
    "not_driver",
    "command_conflict",
    "budget_exhausted",
    "session_ended",
    "mode_denied",
    "session_start_failed",
    "owner_proof_required",
    "owner_proof_unavailable",
    "door_graph_mismatch",
    "door_request_invalid",
}


def command_id_for(event_id: str, agent_ref: str) -> str:
    return "gv-" + sha256_bytes(f"{event_id}\0{agent_ref}".encode())[:40]


def thread_key_for(room_id: str, root: str) -> str:
    return f"{room_id}/{root}"


class SessionHostError(Exception):
    def __init__(self, status: int, code: str | None, words: str, body: Any = None) -> None:
        super().__init__(f"{status} {code or ''} {words}".strip())
        self.status, self.code, self.words, self.body = status, code, words, body


class ResumeExpired(Exception):
    def __init__(self, head: int) -> None:
        super().__init__(f"resume point expired; head {head}")
        self.head = head


# The engine door's own refusals that mean "no sessions here": take the Operation path.
DOOR_FALLBACKS = {
    "sessions_grant_required": "Grapevine's grant does not include agent sessions",
    "service_not_ready": "Sophia Compute is starting",
    "service_not_installed": "Sophia Compute is not installed",
    "service_unavailable": "Sophia Compute is not running",
    "service_transport_failed": "the engine could not reach Sophia Compute",
}


def falls_back(error: SessionHostError) -> str | None:
    """Why this answer means "take the Operation path", or None when it is the host's own (or a
    refusal of the door's that the room must hear about, such as ``door_request_invalid``)."""
    if error.status == 0:
        return "the engine's session route did not answer"
    if error.code in DOOR_FALLBACKS:
        return DOOR_FALLBACKS[error.code]
    if error.status == 404 and error.code not in SESSION_CODES:
        # An older engine (an empty 404), or a Sophia Compute without the session routes.
        return "the engine or Sophia Compute has no session route"
    if error.status == 403 and error.code == "owner_proof_required":
        return "the engine's door did not give the owner's proof to Sophia Compute"
    if error.status == 503 and error.code == "owner_proof_unavailable":
        return "Sophia Compute is not set up to receive the owner's proof"
    if error.status == 401:
        return "the engine's door refused Grapevine's token for sessions"
    return None


class SessionHost:
    """The door's session routes for one graph, under ``route_prefix``."""

    def __init__(self, base_url: str, route_prefix: str, token: str) -> None:
        self.base = base_url.rstrip("/") + route_prefix + "/agent-sessions"
        self.headers = {"authorization": f"Bearer {token}", "accept": "application/json"}
        self._session: aiohttp.ClientSession | None = None

    def _client(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=None, sock_connect=10)
            )
        return self._session

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()

    async def _call(self, method: str, path: str, body: Any = None, params=None) -> Any:
        try:
            async with self._client().request(
                method,
                self.base + path,
                json=body,
                params=params,
                headers=self.headers,
                timeout=aiohttp.ClientTimeout(total=60),
            ) as response:
                raw = await response.read()
                try:
                    payload = json.loads(raw) if raw else None
                except ValueError:
                    payload = None
                if response.status >= 400:
                    code = payload.get("code") if isinstance(payload, dict) else None
                    if code is None and isinstance(payload, dict):
                        nested = payload.get("error")
                        if isinstance(nested, dict):
                            code = nested.get("code")
                    words = payload.get("error") if isinstance(payload, dict) else None
                    raise SessionHostError(response.status, code, str(words or raw[:200]), payload)
                return payload
        except (aiohttp.ClientError, OSError, TimeoutError) as error:
            raise SessionHostError(0, None, str(error)) from None

    async def create(self, body: dict[str, Any]) -> dict[str, Any]:
        return await self._call("POST", "", body)

    async def command(self, session_id: str, body: dict[str, Any]) -> dict[str, Any]:
        return await self._call("POST", f"/{quote(session_id, safe='')}/commands", body)

    async def session(self, session_id: str) -> dict[str, Any]:
        answer = await self._call("GET", f"/{quote(session_id, safe='')}")
        return answer if isinstance(answer, dict) else {}

    async def commands(self, session_id: str) -> list[dict[str, Any]]:
        answer = await self._call("GET", f"/{quote(session_id, safe='')}/commands")
        return list(answer.get("commands", [])) if isinstance(answer, dict) else []

    async def events(self, session_id: str, since: int) -> AsyncIterator[dict[str, Any]]:
        """The session's events after ``since``, as SSE, until the host ends the stream."""
        headers = {**self.headers, "accept": "text/event-stream"}
        if since > 0:
            headers["Last-Event-ID"] = str(since)
        url = f"{self.base}/{quote(session_id, safe='')}/events"
        try:
            async with self._client().get(url, headers=headers) as response:
                if response.status == 410:
                    body = await response.json(content_type=None)
                    raise ResumeExpired(int(body.get("headSeq", since)))
                if response.status >= 400:
                    raise SessionHostError(response.status, None, await response.text())
                data: list[str] = []
                async for raw in response.content:
                    line = raw.decode("utf-8").rstrip("\r\n")
                    if not line:
                        if data:
                            yield json.loads("\n".join(data))
                        data = []
                    elif line.startswith(":"):
                        continue  # :ok, :keepalive
                    elif line.startswith("data:"):
                        data.append(line[5:].lstrip())
        except (aiohttp.ClientError, OSError) as error:
            raise SessionHostError(0, None, str(error)) from None


@dataclass
class Replies:
    """Which path answers turns now, and why (``/healthz``: ``replies``)."""

    mode: str = "operations"
    reason: str = "no turn has been taken yet"

    def set(self, mode: str, reason: str) -> None:
        if (mode, reason) != (self.mode, self.reason):
            log.warning("replies: %s (%s)", mode, reason)
        self.mode, self.reason = mode, reason


class SessionTurns:
    def __init__(
        self,
        *,
        host: SessionHost,
        backend: Any,
        ledger: Any,
        bindings: tuple[Any, ...],
        targets: tuple[Any, ...],
        replies: Replies,
        conduct: Any = None,
    ) -> None:
        self.host = host
        self.backend = backend
        self.ledger = ledger
        self.bindings = {binding.agent_ref: binding for binding in bindings}
        self.targets = targets
        self.replies = replies
        self.conduct = conduct
        self.readers: dict[str, asyncio.Task] = {}
        self._said_uri_mismatch: set[str] = set()

    async def close(self) -> None:
        readers = list(self.readers.values())
        for reader in readers:
            reader.cancel()
        await asyncio.gather(*readers, return_exceptions=True)
        await self.host.close()

    # ---- sending
    def body_for(self, event: SourceEvent, binding: Any, target: Any) -> dict[str, Any]:
        raw = event.payload["event"]
        command_id = command_id_for(event.event_id, binding.agent_ref)
        history = self.backend.thread_messages(self.ledger.events(), event)
        responder = self.backend.agent_user(binding)
        since = 0
        for index, message in enumerate(history):
            if message.sender == responder:
                since = index + 1
        context = [
            {
                "sender": message.sender[:128],
                "eventId": message.event_id,
                "text": message.text[:CONTEXT_TEXT_LIMIT],
            }
            for message in history[since:]
            if message.event_id != raw["event_id"]
            and not message.is_notice
            and responder not in message.mentions
            and message.text.strip()
        ][-CONTEXT_LIMIT:]
        sender = str(raw.get("sender", ""))
        speaking = next((m for m in history if m.event_id == raw["event_id"]), None)
        builtin = getattr(binding, "builtin", None)
        body: dict[str, Any] = {
            "agent": {"builtin": builtin}
            if builtin
            else {"definitionDocumentId": binding.definition_document_id},
            "threadKey": thread_key_for(target.channel, target.topic),
            "clientId": sender,
            "commandId": command_id,
            "text": str(raw.get("content", {}).get("body", "")).strip()[:32000] or "(empty)",
            "eventId": str(raw["event_id"]),
        }
        if speaking is not None and speaking.is_agent:
            speaker: dict[str, Any] = {"name": sender[:128], "kind": "agent"}
            other = next(
                (b for b in self.bindings.values() if self.backend.agent_user(b) == sender), None
            )
            if other is not None:
                speaker["agentUri"] = other.agent_ref
            body["speaker"] = speaker
        else:
            body["speaker"] = {"name": sender[:128], "kind": "person"}
        # The thread's driver, on every session of the thread: the person who started it (the
        # root's sender when a person, else the first person who wrote in it).
        driver = driver_of(history, target.topic)
        if driver:
            body["driver"] = driver
        if context:
            body["context"] = context
        return body

    async def submit(
        self, event: SourceEvent, binding: Any, target: Any, budget: dict[str, int] | None = None
    ) -> bool:
        """Send this turn as a session command. False when the door does not serve sessions
        (take the Operation path); True when the session host has the turn, or has refused it
        and the room has been told."""
        command_id = command_id_for(event.event_id, binding.agent_ref)
        body = self.body_for(event, binding, target)
        if budget:
            body["budget"] = budget
        await asyncio.to_thread(
            self.ledger.update_session_command, command_id, state="unsent", body=body
        )
        return await self._send(command_id, body, event, binding, target)

    async def _send(
        self, command_id: str, body: dict[str, Any], event: SourceEvent, binding: Any, target: Any
    ) -> bool:
        try:
            answer = await self.host.create(body)
        except SessionHostError as error:
            reason = falls_back(error)
            if reason is not None:
                self.replies.set("operations", reason)
                await asyncio.to_thread(
                    self.ledger.update_session_command, command_id, state="operation"
                )
                return False
            self.replies.set("sessions", "the engine serves agent sessions for this graph")
            await asyncio.to_thread(
                self.ledger.update_session_command, command_id, state="rejected"
            )
            log.error("the session host refused the turn for %s: %s", event.event_id, error)
            line = refusal_line(error)
            if line:
                await self._say_line(target, binding, event, line, f"refused:{command_id}")
            return True
        self.replies.set("sessions", "the engine serves agent sessions for this graph")
        session_id = str(answer["sessionId"])
        agent_uri = (answer.get("agent") or {}).get("agentUri")
        if (
            agent_uri
            and agent_uri != binding.agent_ref
            and agent_uri not in self._said_uri_mismatch
        ):
            self._said_uri_mismatch.add(agent_uri)
            log.warning(
                "the session's agent is %s; Grapevine's settings name it %s",
                agent_uri,
                binding.agent_ref,
            )
        await asyncio.to_thread(
            self.ledger.save_session_thread,
            thread_key=body["threadKey"],
            agent_ref=binding.agent_ref,
            session_id=session_id,
            agent_uri=agent_uri,
            driver=answer.get("driver"),
        )
        await asyncio.to_thread(
            self.ledger.update_session_command,
            command_id,
            state="sent",
            session_id=session_id,
            opened=1 if answer.get("created") else 0,
        )
        self.read(session_id)
        return True

    async def cancel_thread(self, thread_key: str) -> int:
        """A person's "stop": cancel the running turn of every session in the thread."""
        sent = await asyncio.to_thread(
            self.ledger.session_commands, states=("sent",), thread_key=thread_key
        )
        cancelled = 0
        for session_id in sorted({c["session_id"] for c in sent if c["session_id"]}):
            key = f"gv-cancel-{sha256_bytes(f'{session_id}{time.time_ns()}'.encode())[:24]}"
            try:
                await self.host.command(
                    session_id,
                    {
                        "commandId": key,
                        "idempotencyKey": key,
                        "name": "cancel",
                        "clientId": "grapevine",
                        "payload": {"reason": "stop"},
                    },
                )
                cancelled += 1
            except SessionHostError as error:
                log.error("could not cancel the running turn of %s: %s", session_id, error)
        return cancelled

    # ---- reading
    def read(self, session_id: str) -> None:
        reader = self.readers.get(session_id)
        if reader is None or reader.done():
            self.readers[session_id] = asyncio.create_task(self._read(session_id))

    async def _open_commands(self, session_id: str) -> list[dict[str, Any]]:
        return await asyncio.to_thread(
            self.ledger.session_commands, states=("sent",), session_id=session_id
        )

    async def _read(self, session_id: str) -> None:
        delay = 0.5
        while await self._open_commands(session_id):
            thread = await asyncio.to_thread(self.ledger.session_thread, session_id)
            since = int(thread["last_seq"]) if thread else 0
            try:
                async for event in self.host.events(session_id, since):
                    await self.handle(session_id, event)
                    delay = 0.5
                    if not await self._open_commands(session_id):
                        return
                # The stream ended: the session has ended for good (contract section 7).
                await asyncio.to_thread(self.ledger.set_session_seq, session_id, 0, ended=True)
                for command in await self._open_commands(session_id):
                    await self._finish_failed(command, "session_ended", 0)
                return
            except ResumeExpired as expired:
                await self.recover(session_id, expired.head)
            except SessionHostError as error:
                log.warning("the event stream of %s broke (%s); reading again", session_id, error)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10.0)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 (one bad event must not end the thread's reader)
                log.exception("reading the events of %s failed; reading again", session_id)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10.0)

    async def recover(self, session_id: str, head: int) -> None:
        """The resume point was pruned: settle our open commands from their stored records (the
        session's opening message is not a command row: its answer is the session's
        ``result``), then read on from the head."""
        log.warning("the events of %s since the last one read were pruned; rebuilding", session_id)
        records = {c.get("command_id"): c for c in await self.host.commands(session_id)}
        for command in await self._open_commands(session_id):
            record = records.get(command["command_id"])
            if record is None and command.get("opened"):
                record = opening_record(await self.host.session(session_id))
            if record is None:
                continue
            result = record.get("result") if isinstance(record.get("result"), dict) else {}
            if record.get("state") == "completed":
                await self._finish_message(
                    command,
                    str(result.get("output") or ""),
                    str(result.get("outcome") or "reply"),
                    0,
                    key=f"{session_id}\0{command['command_id']}",
                )
            elif record.get("state") in {"failed", "rejected", "cancelled"}:
                await self._finish_failed(command, str(record.get("error") or "internal"), 0)
        await asyncio.to_thread(self.ledger.set_session_seq, session_id, head)

    async def handle(self, session_id: str, event: dict[str, Any]) -> None:
        seq = int(event.get("seq") or 0)
        command_id = event.get("commandId")
        command = (
            await asyncio.to_thread(self.ledger.session_command, command_id)
            if isinstance(command_id, str)
            else None
        )
        payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
        value = payload.get("value") if isinstance(payload.get("value"), dict) else payload
        kind = event.get("type")
        if command is not None and command["state"] == "sent":
            usage = value.get("usage") if isinstance(value.get("usage"), dict) else {}
            tokens = int(usage.get("inputTokens") or 0) + int(usage.get("outputTokens") or 0)
            key = f"{session_id}\0{command_id}"
            if kind == "message.completed":
                await self._finish_message(
                    command,
                    str(value.get("output") or ""),
                    str(value.get("outcome") or "reply"),
                    tokens,
                    key=key,
                )
            elif kind == "turn.failed":
                await self._finish_failed(command, str(value.get("code") or "internal"), tokens)
            elif kind == "budget.exhausted" and value.get("dimension") == "message_turns":
                await self._finish_message(
                    command, str(value.get("output") or ""), "reply", tokens, key=key
                )
            elif kind == "budget.exhausted":
                await self._finish_failed(command, "budget_exhausted", tokens)
            elif kind in {"command.rejected", "command.cancelled"}:
                await asyncio.to_thread(
                    self.ledger.update_session_command, command_id, state="rejected"
                )
        await asyncio.to_thread(self.ledger.set_session_seq, session_id, seq)

    async def _context(self, command: dict[str, Any]) -> tuple[SourceEvent, Any, Any] | None:
        event = await asyncio.to_thread(self.ledger.get, command["event_id"])
        binding = self.bindings.get(command["agent_ref"])
        if event is None or binding is None:
            return None
        return event, binding, self.backend.reply_target(event, self.targets)

    async def _finish_message(
        self, command: dict[str, Any], output: str, outcome: str, tokens: int, *, key: str
    ) -> None:
        found = await self._context(command)
        said: str | None = None
        if found is not None and outcome not in UNSAID and output.strip():
            event, binding, target = found
            allowed = True
            if self.conduct is not None:
                allowed = await self.conduct.after(event, binding, target, output)
            if allowed:
                mention: tuple[str, ...] = ()
                if outcome == "needs_person":
                    thread = await asyncio.to_thread(
                        self.ledger.session_thread, command["session_id"]
                    )
                    if thread and thread.get("driver"):
                        mention = (str(thread["driver"]),)
                said = await self.backend.send_reply(
                    target,
                    binding,
                    output,
                    event,
                    txn_key=key,
                    mention=mention,
                    command_id=command["command_id"],
                )
                if outcome == "needs_person" and self.conduct is not None:
                    await self.conduct.hold(event, target)
        await asyncio.to_thread(
            self.ledger.update_session_command,
            command["command_id"],
            state="completed",
            outcome=outcome,
            output=output,
            tokens=tokens,
            said_ref=said,
        )

    async def _finish_failed(self, command: dict[str, Any], code: str, tokens: int) -> None:
        line = FAILURE_LINES.get(code, FAILURE_LINES["internal"])
        found = await self._context(command)
        said = None
        if line and found is not None:
            event, binding, target = found
            said = await self._say_line(
                target, binding, event, line, f"{command['session_id']}\0{command['command_id']}"
            )
        await asyncio.to_thread(
            self.ledger.update_session_command,
            command["command_id"],
            state="failed",
            outcome=code,
            tokens=tokens,
            said_ref=said,
        )

    async def _say_line(self, target, binding, event, line: str, key: str) -> str | None:
        try:
            return await self.backend.send_reply(
                target, binding, line, event, txn_key=key, notice="turn-failed"
            )
        except Exception as failed:  # noqa: BLE001 (the line is best effort)
            log.error("could not tell the room the turn failed: %s", failed)
            return None

    # ---- restart
    async def resume(
        self, redispatch: Callable[[SourceEvent, Any], Awaitable[None]]
    ) -> dict[str, int]:
        """At start: turns recorded but not decided are taken again; commands not yet accepted
        are sent again with the same commandId; every session with an open command is read
        again from its last event."""
        seen = {"pending": 0, "unsent": 0, "sessions": 0}
        for command in await asyncio.to_thread(self.ledger.session_commands, states=("pending",)):
            event = await asyncio.to_thread(self.ledger.get, command["event_id"])
            binding = self.bindings.get(command["agent_ref"])
            if event is not None and binding is not None:
                seen["pending"] += 1
                await redispatch(event, binding)
        for command in await asyncio.to_thread(self.ledger.session_commands, states=("unsent",)):
            found = await self._context(command)
            if found is None or not command["body"]:
                continue
            seen["unsent"] += 1
            event, binding, target = found
            if not await self._send(command["command_id"], command["body"], event, binding, target):
                await redispatch(event, binding)  # the door no longer serves sessions
        sessions = {
            c["session_id"]
            for c in await asyncio.to_thread(self.ledger.session_commands, states=("sent",))
            if c["session_id"]
        }
        for session_id in sorted(sessions):
            seen["sessions"] += 1
            self.read(session_id)
        return seen


def driver_of(history: list[Any], root: str) -> str | None:
    """Who drives the thread's sessions: the root's sender when a person, else the first person
    who wrote in the thread (an Agent never drives)."""
    root_message = next((m for m in history if m.event_id == root), None)
    if root_message is not None and root_message.is_person:
        return root_message.sender
    first = next((m for m in history if m.is_person), None)
    return first.sender if first is not None else None


def opening_record(answer: dict[str, Any]) -> dict[str, Any] | None:
    """A session's opening message as a command record, from ``GET …/{id}``'s
    ``session.result`` (``{output, outcome, status}``), once it is answered."""
    session = answer.get("session") if isinstance(answer.get("session"), dict) else answer
    result = session.get("result") if isinstance(session, dict) else None
    if not isinstance(result, dict):
        return None
    status = str(result.get("status") or "completed")
    if status in {"failed", "error"}:
        return {"state": "failed", "error": result.get("code") or "internal"}
    return {"state": "completed", "result": result}


def refusal_line(error: SessionHostError) -> str:
    """What the room hears when the session host refuses a turn outright."""
    if error.code == "budget_exhausted":
        return FAILURE_LINES["budget_exhausted"]
    if error.code == "definition_not_found":
        return (
            "I can't answer yet: my definition is not in this graph. The owner runs "
            "`grapevine local-setup`."
        )
    if error.code in {"not_driver", "command_conflict"}:
        return ""
    if error.code == "mode_denied":
        return "I can't answer here: the mode this room asks for is not one I may use."
    return f"I couldn't answer this time (Sophia Compute said {error.code or error.status})."
