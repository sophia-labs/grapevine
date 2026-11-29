"""Conduct: when an Agent may take a turn in a chat thread, and the breakers that stop a thread.

Agents may address each other, under rules kept in the graph as RDF (Grapevine's namespace,
``http://mnemosyne.dev/grapevine#``), read when a decision is made. See ``docs/conduct.md``.

The decision is pure over the thread's history (``Message``) and the merged rules
(``Conduct``); ``ConductReader`` reads the rules from the graph, and the service records trips.
"""

from __future__ import annotations

import dataclasses
import difflib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

GV = "http://mnemosyne.dev/grapevine#"
RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"

# agentsMayAddressAgents, from the strictest to the widest.
ADDRESS_LEVELS = ("never", "in-person-threads", "always")
ON_TRIP = ("say-and-wait",)
RESET_BY = ("person",)
NOTICE_KEY = "org.sophia.grapevine.notice"
COMMAND_KEY = "org.sophia.grapevine.command"  # the session command an Agent's message answers
STOP_WORDS = {"stop", "stop.", "stop!"}


@dataclass(frozen=True)
class Conduct:
    """One rule set. ``None`` means "not said here" (the merge takes it from elsewhere)."""

    agents_may_address_agents: str | None = None
    max_agent_turns_without_person: int | None = None
    max_agent_turns_per_thread: int | None = None
    max_handoff_depth: int | None = None
    max_pair_volleys: int | None = None
    min_seconds_between_turns: float | None = None
    repeat_limit: int | None = None
    thread_token_budget: int | None = None
    on_trip: str | None = None
    reset_by: str | None = None


# With no rules in the graph: conservative.
DEFAULTS = Conduct(
    agents_may_address_agents="in-person-threads",
    max_agent_turns_without_person=6,
    max_agent_turns_per_thread=40,
    max_handoff_depth=3,
    max_pair_volleys=4,
    min_seconds_between_turns=5.0,
    repeat_limit=2,
    thread_token_budget=200_000,
    on_trip="say-and-wait",
    reset_by="person",
)

# The RDF predicate of each field (gv:<camelCase>).
PREDICATES = {
    "agents_may_address_agents": "agentsMayAddressAgents",
    "max_agent_turns_without_person": "maxAgentTurnsWithoutPerson",
    "max_agent_turns_per_thread": "maxAgentTurnsPerThread",
    "max_handoff_depth": "maxHandoffDepth",
    "max_pair_volleys": "maxPairVolleys",
    "min_seconds_between_turns": "minSecondsBetweenTurns",
    "repeat_limit": "repeatLimit",
    "thread_token_budget": "threadTokenBudget",
    "on_trip": "onTrip",
    "reset_by": "resetBy",
}
_BY_PREDICATE = {GV + name: field for field, name in PREDICATES.items()}
_NUMBERS = {
    "max_agent_turns_without_person",
    "max_agent_turns_per_thread",
    "max_handoff_depth",
    "max_pair_volleys",
    "repeat_limit",
    "thread_token_budget",
}


def strictest(*sets: Conduct) -> Conduct:
    """Where several rule sets apply (the home, the room, the Agent), the strictest value of each
    wins: the lowest limit, the most closed address level, the longest wait. A field no set
    says comes from ``DEFAULTS``."""
    merged: dict[str, Any] = {}
    for field in dataclasses.fields(Conduct):
        values = [getattr(s, field.name) for s in sets if getattr(s, field.name) is not None]
        if not values:
            merged[field.name] = getattr(DEFAULTS, field.name)
        elif field.name == "agents_may_address_agents":
            merged[field.name] = min(values, key=ADDRESS_LEVELS.index)
        elif field.name == "min_seconds_between_turns":
            merged[field.name] = max(values)
        elif field.name in _NUMBERS:
            merged[field.name] = min(values)
        else:  # on_trip, reset_by: one value each today
            merged[field.name] = values[0]
    return Conduct(**merged)


def parse_value(field: str, raw: str) -> Any:
    """One RDF object as a field's value; ValueError for what the field cannot be."""
    text = raw.strip()
    if field == "agents_may_address_agents":
        if text not in ADDRESS_LEVELS:
            raise ValueError(f"agentsMayAddressAgents must be one of {', '.join(ADDRESS_LEVELS)}")
        return text
    if field == "on_trip":
        if text not in ON_TRIP:
            raise ValueError(f"onTrip must be one of {', '.join(ON_TRIP)}")
        return text
    if field == "reset_by":
        if text not in RESET_BY:
            raise ValueError(f"resetBy must be one of {', '.join(RESET_BY)}")
        return text
    if field == "min_seconds_between_turns":
        value = float(text)
        if not 0 <= value <= 3600:
            raise ValueError("minSecondsBetweenTurns must be between 0 and 3600")
        return value
    value = int(float(text))
    if value < 0:
        raise ValueError(f"{PREDICATES[field]} must not be negative")
    return value


def conduct_from_pairs(pairs: Sequence[tuple[str, str]]) -> Conduct:
    """A rule set from (predicate IRI, object) pairs; unknown predicates and bad values are
    skipped (a typo must not open a thread wider than the defaults: the default stays)."""
    values: dict[str, Any] = {}
    for predicate, raw in pairs:
        field = _BY_PREDICATE.get(predicate)
        if field is None:
            continue
        try:
            value = parse_value(field, raw)
        except ValueError:
            continue
        if field in values:  # two values for one field in one set: the stricter
            values[field] = getattr(
                strictest(Conduct(**{field: values[field]}), Conduct(**{field: value})), field
            )
        else:
            values[field] = value
    return Conduct(**values)


@dataclass(frozen=True)
class Message:
    """One message of a thread, as conduct sees it."""

    event_id: str
    sender: str
    at_ms: int
    text: str
    is_agent: bool  # sent by an Agent's user
    is_notice: bool  # one of Grapevine's own notices (never counts, never triggers)
    mentions: frozenset[str] = frozenset()
    # The session command an Agent's message answers (session turns); None otherwise.
    command_id: str | None = None

    @property
    def is_person(self) -> bool:
        return not self.is_agent and not self.is_notice

    @property
    def is_stop(self) -> bool:
        return self.is_person and self.text.strip().lower() in STOP_WORDS


@dataclass(frozen=True)
class Trip:
    rule: str  # the gv: predicate name of the rule, or "stop" / "agentsMayAddressAgents"
    limit: Any
    count: int
    line: str  # the one plain line said in the thread


@dataclass(frozen=True)
class Counts:
    agent_turns_since_person: int
    agent_turns_in_thread: int
    pair_volleys: int
    handoff_depth: int
    person_spoke: bool


def since_last_person(history: Sequence[Message]) -> list[Message]:
    """The messages after the last person's message that is not a "stop"."""
    for index in range(len(history) - 1, -1, -1):
        message = history[index]
        if message.is_person and not message.is_stop:
            return list(history[index + 1 :])
    return list(history)


def counts(history: Sequence[Message], responder: str) -> Counts:
    """What the breakers count, for a prospective turn by ``responder`` after ``history``.

    - agent turns since a person: Agent messages after the last person's message;
    - agent turns in the thread: every Agent message in the thread;
    - pair volleys: the trailing run of Agent messages alternating between exactly two Agents,
      counting the prospective turn, when the responder continues it;
    - handoff depth: the distinct Agents in the trailing Agent chain since the person, with the
      responder, less one (person asks A: 0; A asks B: 1; B asks C: 2; A and B volleying: 1).
    """
    agent_messages = [m for m in history if m.is_agent and not m.is_notice]
    tail = [m for m in since_last_person(history) if m.is_agent and not m.is_notice]
    senders = [m.sender for m in tail] + [responder]
    run = 0
    if len(senders) >= 2 and senders[-1] != senders[-2]:
        pair = {senders[-1], senders[-2]}
        run = 2
        for index in range(len(senders) - 3, -1, -1):
            if senders[index] != senders[index + 2] or senders[index] not in pair:
                break
            run += 1
    chain = {m.sender for m in tail} | {responder}
    return Counts(
        agent_turns_since_person=len(tail),
        agent_turns_in_thread=len(agent_messages),
        pair_volleys=run,
        handoff_depth=max(0, len(chain) - 1) if tail else 0,
        person_spoke=any(m.is_person for m in history),
    )


def before_turn(
    rules: Conduct,
    history: Sequence[Message],
    trigger: Message,
    responder: str,
    *,
    tripped: bool,
) -> Trip | None:
    """Whether ``responder`` may take a turn answering ``trigger``; a Trip if not. ``tripped``:
    a breaker tripped in this thread and no person has spoken since."""
    if trigger.is_notice or trigger.sender == responder:
        return Trip("self", None, 0, "")  # never answers itself or a notice: silently, no turn
    if tripped and not trigger.is_person:
        return Trip("tripped", None, 0, "")  # waiting for a person: silent, it already said so
    if not trigger.is_agent:
        return None  # a person asked: their message reset the counters
    level = rules.agents_may_address_agents
    if level == "never":
        return Trip(
            "agentsMayAddressAgents",
            level,
            1,
            "I have stopped: agents may not address each other here. Reply here to continue.",
        )
    if level == "in-person-threads" and not any(m.is_person for m in history):
        return Trip(
            "agentsMayAddressAgents",
            level,
            1,
            "I have stopped: agents may address each other only in a thread a person is in.",
        )
    seen = counts(history, responder)
    checks = [
        (
            "maxAgentTurnsWithoutPerson",
            rules.max_agent_turns_without_person,
            seen.agent_turns_since_person + 1,
            "agent turns without a person",
        ),
        (
            "maxAgentTurnsPerThread",
            rules.max_agent_turns_per_thread,
            seen.agent_turns_in_thread + 1,
            "agent turns in this thread",
        ),
        (
            "maxHandoffDepth",
            rules.max_handoff_depth,
            seen.handoff_depth,
            "agents handing off to each other",
        ),
        (
            "maxPairVolleys",
            rules.max_pair_volleys,
            seen.pair_volleys,
            "turns of two agents answering each other",
        ),
    ]
    for rule, limit, count, words in checks:
        if limit is not None and count > limit:
            return Trip(
                rule, limit, count, f"I have stopped: {limit} {words}. Reply here to continue."
            )
    return None


_MENTION = re.compile(r"@[A-Za-z0-9._=/+-]+:[A-Za-z0-9.:-]+|@room\b")


def nearly_the_same(a: str, b: str) -> bool:
    """The same words, give or take mentions, case, spacing and punctuation."""

    def norm(text: str) -> str:
        text = _MENTION.sub(" ", text.lower())
        return " ".join(re.sub(r"[^\w\s]", " ", text).split())

    left, right = norm(a), norm(b)
    return left == right or difflib.SequenceMatcher(None, left, right).ratio() >= 0.95


def after_turn(
    rules: Conduct,
    history: Sequence[Message],
    trigger: Message,
    responder: str,
    text: str,
) -> Trip | None:
    """Before a reply is said: a person's "stop" since the turn's trigger ends the turn (its
    reply is never said), and the same Agent saying nearly the same thing more than
    ``repeatLimit`` times since a person spoke trips."""
    if any(
        m.is_stop and m.at_ms >= trigger.at_ms and m.event_id != trigger.event_id for m in history
    ):
        return stop_trip()
    if rules.repeat_limit is not None:
        tail = since_last_person(history)
        same = sum(
            1
            for m in tail
            if m.sender == responder and m.is_agent and nearly_the_same(m.text, text)
        )
        if same >= rules.repeat_limit:
            return Trip(
                "repeatLimit",
                rules.repeat_limit,
                same + 1,
                "I have stopped: the same agent was about to say the same thing again. "
                "Reply here to continue.",
            )
    return None


def token_trip(rules: Conduct, spent: int) -> Trip | None:
    """``threadTokenBudget``: the tokens the thread's turns have used (each session turn's usage,
    summed in the ledger) against the budget; checked before every turn, whoever asked."""
    limit = rules.thread_token_budget
    if limit is None or spent < limit:
        return None
    return Trip(
        "threadTokenBudget",
        limit,
        spent,
        f"I have stopped: this thread has used its budget of {limit} tokens. "
        "Start a new thread to go on.",
    )


def by_command(history: Sequence[Message], silent: Sequence[Message] = ()) -> list[Message]:
    """The thread as the breakers count it: one Agent turn per session command answered. The
    messages one command said are one turn (its first message's id, its last's time, all their
    text and mentions); ``silent`` are the commands answered without a word (``no_reply``)."""
    grouped: dict[str, list[Message]] = {}
    order: list[Message | str] = []
    for message in history:
        if message.command_id is None or not message.is_agent:
            order.append(message)
            continue
        if message.command_id not in grouped:
            grouped[message.command_id] = []
            order.append(message.command_id)
        grouped[message.command_id].append(message)
    collapsed: list[Message] = []
    for item in order:
        if isinstance(item, Message):
            collapsed.append(item)
            continue
        parts = grouped[item]
        collapsed.append(
            dataclasses.replace(
                parts[0],
                at_ms=parts[-1].at_ms,
                text="\n".join(p.text for p in parts),
                mentions=frozenset().union(*(p.mentions for p in parts)),
            )
        )
    known = {m.command_id for m in collapsed if m.command_id}
    collapsed.extend(m for m in silent if m.command_id not in known)
    collapsed.sort(key=lambda m: (m.at_ms, m.event_id))
    return collapsed


def stop_trip() -> Trip:
    return Trip("stop", None, 1, "Stopped, as asked. Reply here to continue.")


def trip_active(trips: Sequence[Mapping[str, Any]], history: Sequence[Message]) -> bool:
    """A trip holds until a person (not saying "stop") speaks after it."""
    if not trips:
        return False
    last = max(int(t.get("at_ms", 0)) for t in trips)
    return not any(m.is_person and not m.is_stop and m.at_ms > last for m in history)
