"""Conduct at run time: the rules read from the graph at each decision, the thread's history from
the ledger, and every trip said in the thread and kept as testimony in the graph."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import defaultdict
from typing import Any

from .canonical import sha256_bytes
from .conduct import (
    DEFAULTS,
    GV,
    Conduct,
    Message,
    Trip,
    after_turn,
    before_turn,
    by_command,
    conduct_from_pairs,
    stop_trip,
    strictest,
    token_trip,
    trip_active,
)
from .events import SourceEvent
from .identity import MessageTarget

log = logging.getLogger(__name__)
XSD = "http://www.w3.org/2001/XMLSchema#"


def home_iri(graph_id: str) -> str:
    return f"urn:mnemosyne:local:graph:{graph_id}"


def owner_graph(graph_id: str) -> str:
    """The owner's named graph of the chat's graph: the one place conduct rules are read from.
    Services write to graphs of their own (Grapevine's testimony, Sophia Compute's run records in
    ``:projection:session``); none of those may loosen a rule."""
    return f"urn:mnemosyne:local:graph:{graph_id}:user:rdf"


def room_iri(target_id: str) -> str:
    return f"urn:sophia:grapevine:room:{target_id}"


def trips_graph(graph_id: str) -> str:
    return f"urn:mnemosyne:local:graph:{graph_id}:grapevine:conduct"


def _literal(value: Any) -> str:
    if isinstance(value, bool):
        return f'"{str(value).lower()}"^^<{XSD}boolean>'
    if isinstance(value, int):
        return f'"{value}"^^<{XSD}integer>'
    if isinstance(value, float):
        return f'"{value}"^^<{XSD}decimal>'
    return json.dumps(str(value))


class ConductGate:
    def __init__(self, *, garden: Any, backend: Any, ledger: Any, graph_id: str) -> None:
        self.garden = garden
        self.backend = backend
        self.ledger = ledger
        self.graph_id = graph_id

    async def rules(self, target: MessageTarget, agent_ref: str) -> Conduct:
        """The rules for this Agent in this room, read from the owner's named graph now: the
        home's (else the built-in defaults), the room's and the Agent's own, strictest value of
        each. Both the ``gv:conduct`` links and the rule values come from that one graph: a rule
        set or a link anywhere else (a service's graph) is not read."""
        home, room = home_iri(self.graph_id), room_iri(target.target_id)
        rows = await self.garden.select(
            "SELECT ?subject ?p ?o WHERE { "
            f"VALUES ?subject {{ <{home}> <{room}> <{agent_ref}> }} "
            f"GRAPH <{owner_graph(self.graph_id)}> {{ ?subject <{GV}conduct> ?c . ?c ?p ?o }} }}"
        )
        pairs: dict[str, list[tuple[str, str]]] = defaultdict(list)
        for row in rows:
            pairs[row.get("subject", "")].append((row.get("p", ""), row.get("o", "")))
        home_set = conduct_from_pairs(pairs[home]) if home in pairs else DEFAULTS
        return strictest(
            home_set,
            conduct_from_pairs(pairs.get(room, [])),
            conduct_from_pairs(pairs.get(agent_ref, [])),
        )

    async def session_budget(self, target: MessageTarget, agent_ref: str) -> dict[str, int]:
        """The thread's budget for a new session, from the rules: ``maxAgentTurnsPerThread`` as
        turns, ``threadTokenBudget`` as tokens (Sophia Compute caps it by the Agent's own)."""
        rules = await self.rules(target, agent_ref)
        budget: dict[str, int] = {}
        if rules.max_agent_turns_per_thread and rules.max_agent_turns_per_thread >= 1:
            budget["turns"] = int(rules.max_agent_turns_per_thread)
        if rules.thread_token_budget and rules.thread_token_budget >= 1:
            budget["tokens"] = int(rules.thread_token_budget)
        return budget

    def _history(self, event: SourceEvent) -> tuple[list[Message], Message | None]:
        """The thread as the breakers count it: one Agent turn per command answered (session
        turns), whatever it said; a message per turn on the Operation path, which is one."""
        history = self.backend.thread_messages(self.ledger.events(), event)
        silent: list[Message] = []
        thread = _thread_key(event)
        if thread is not None and hasattr(self.ledger, "session_commands"):
            for command in self.ledger.session_commands(states=("completed",), thread_key=thread):
                if command.get("said_ref"):
                    continue
                silent.append(
                    Message(
                        event_id=f"command:{command['command_id']}",
                        sender=command["agent_user"],
                        at_ms=int(command["updated_at_ms"]),
                        text="",
                        is_agent=True,
                        is_notice=False,
                        command_id=command["command_id"],
                    )
                )
        history = by_command(history, silent)
        trigger = next((m for m in history if m.event_id == _event_id(event)), None)
        return history, trigger

    def _spent(self, event: SourceEvent, history: list[Message]) -> int:
        thread = _thread_key(event)
        if thread is None or not hasattr(self.ledger, "thread_tokens"):
            return 0
        return int(self.ledger.thread_tokens(thread))

    def _key(self, target: MessageTarget) -> str:
        return f"conduct_trips:{target.channel}:{target.topic}"

    def _trips(self, target: MessageTarget) -> list[dict[str, Any]]:
        value = self.ledger.state(self._key(target))
        return list(value) if isinstance(value, list) else []

    async def before(self, event: SourceEvent, binding: Any, target: MessageTarget) -> bool:
        """Whether this Agent may take this turn; a trip is said and kept when not."""
        history, trigger = await asyncio.to_thread(self._history, event)
        if trigger is None:
            return False
        responder = self.backend.agent_user(binding)
        upto = history[: history.index(trigger) + 1]
        rules = await self.rules(target, binding.agent_ref)
        tripped = trip_active(self._trips(target), upto)
        trip = before_turn(rules, upto, trigger, responder, tripped=tripped)
        if trip is None:
            spent = await asyncio.to_thread(self._spent, event, history)
            trip = token_trip(rules, spent)
        if trip is not None:
            if trip.line:
                await self.trip(trip, event, target, upto, responder)
            return False
        last = max((m.at_ms for m in upto if m.sender == responder), default=None)
        if last is not None and rules.min_seconds_between_turns:
            wait = rules.min_seconds_between_turns - (time.time() * 1000 - last) / 1000
            if wait > 0:
                await asyncio.sleep(wait)
        return True

    async def after(
        self, event: SourceEvent, binding: Any, target: MessageTarget, text: str
    ) -> bool:
        """Whether the reply may be said (no "stop" since the turn began, no near-repeat)."""
        history, trigger = await asyncio.to_thread(self._history, event)
        if trigger is None:
            return False
        responder = self.backend.agent_user(binding)
        rules = await self.rules(target, binding.agent_ref)
        trip = after_turn(rules, history, trigger, responder, text)
        if trip is None:
            return True
        if trip.rule != "stop":  # a stop has said so already, when it arrived
            await self.trip(trip, event, target, history, responder)
        return False

    async def on_message(self, event: SourceEvent, target: MessageTarget) -> bool:
        """A person's "stop" in a thread with Agents in it trips its breaker at once. True when
        it did (the caller then cancels the thread's running session turns)."""
        history, message = await asyncio.to_thread(self._history, event)
        if message is None or not message.is_stop:
            return False
        running = await asyncio.to_thread(self._running, event)
        if not running and not any(m.is_agent for m in history):
            return False
        await self.trip(stop_trip(), event, target, history, None)
        return True

    def _running(self, event: SourceEvent) -> bool:
        """Whether a session turn of this thread is under way (sent, not yet answered)."""
        thread = _thread_key(event)
        if thread is None or not hasattr(self.ledger, "session_commands"):
            return False
        return bool(self.ledger.session_commands(states=("sent",), thread_key=thread))

    async def hold(self, event: SourceEvent, target: MessageTarget) -> None:
        """An Agent asked for a person (``needs_person``): the thread waits for one, as after a
        trip, and nothing more is said (the Agent's own message said it)."""
        trips = self._trips(target)
        key = sha256_bytes(f"{target.channel}\0{target.topic}\0{_event_id(event)}\0hold".encode())
        if any(t.get("key") == key for t in trips):
            return
        now = int(time.time() * 1000)
        trips.append(
            {
                "key": key,
                "rule": "needsPerson",
                "limit": None,
                "count": 0,
                "at_ms": now,
                "recorded_at_ms": now,
                "event_id": _event_id(event),
                "agents": [],
            }
        )
        await asyncio.to_thread(self.ledger.set_state, self._key(target), trips)

    async def trip(
        self,
        trip: Trip,
        event: SourceEvent,
        target: MessageTarget,
        history: list[Message],
        responder: str | None,
    ) -> None:
        now = int(time.time() * 1000)
        at_ms = max((m.at_ms for m in history), default=now)
        agents = sorted(
            {m.sender for m in history if m.is_agent} | ({responder} if responder else set())
        )
        key = sha256_bytes(
            f"{target.channel}\0{target.topic}\0{_event_id(event)}\0{trip.rule}".encode()
        )
        trips = self._trips(target)
        if any(t.get("key") == key for t in trips):
            return  # this trip is said and kept already
        record = {
            "key": key,
            "rule": trip.rule,
            "limit": trip.limit,
            "count": trip.count,
            "at_ms": at_ms,
            "recorded_at_ms": now,
            "event_id": _event_id(event),
            "agents": agents,
        }
        trips.append(record)
        await asyncio.to_thread(self.ledger.set_state, self._key(target), trips)
        subject = f"urn:sophia:grapevine:trip:{key[:32]}"
        lines = [
            f"<{subject}> a <{GV}BreakerTrip>",
            f"<{GV}rule> {_literal(trip.rule)}",
            f"<{GV}count> {_literal(trip.count)}",
            f"<{GV}thread> {_literal(target.topic)}",
            f"<{GV}room> <{room_iri(target.target_id)}>",
            f"<{GV}triggerEvent> {_literal(_event_id(event))}",
            f"<{GV}trippedAtMs> {_literal(now)}",
        ]
        if trip.limit is not None:
            lines.append(f"<{GV}limit> {_literal(trip.limit)}")
        for agent in agents:
            lines.append(f"<{GV}agentUser> {_literal(agent)}")
        try:
            await self.garden.update(
                f"INSERT DATA {{ GRAPH <{trips_graph(self.graph_id)}> {{ "
                + " ;\n  ".join(lines)
                + " . } }"
            )
        except Exception as error:  # noqa: BLE001 (the trip holds; the testimony is retried never)
            log.error("could not keep the breaker trip in the graph: %s", error)
        log.warning(
            "conduct: %s tripped in %s (%s of %s)", trip.rule, target.topic, trip.count, trip.limit
        )
        await self.backend.send_notice(target, trip.line, event, key=f"trip:{key}")


def _event_id(event: SourceEvent) -> str:
    raw = event.payload.get("event")
    return str(raw.get("event_id")) if isinstance(raw, dict) else event.event_id


def _thread_key(event: SourceEvent) -> str | None:
    """The session thread key of a Matrix event (``<room id>/<thread root>``), or None."""
    raw = event.payload.get("event")
    if not isinstance(raw, dict) or not raw.get("room_id"):
        return None
    relation = (
        raw.get("content", {}).get("m.relates_to") if isinstance(raw.get("content"), dict) else None
    )
    root = raw.get("event_id")
    if isinstance(relation, dict) and relation.get("rel_type") == "m.thread":
        root = relation.get("event_id") or root
    return f"{raw['room_id']}/{root}"
