"""The conduct gate reads its rules from the owner's named graph only.

The fake garden below evaluates the gate's query over a set of quads the way the engine does:
``GRAPH <iri> { … }`` matches that named graph only, ``GRAPH ?g { … }`` matches every named graph.
A looser rule set planted in a service's graph (Sophia Compute's ``:projection:session``) or in
any other named graph must not change where the breaker trips.
"""

from __future__ import annotations

import re
from types import SimpleNamespace

from grapevine.conduct import GV, Message
from grapevine.conduct_gate import ConductGate, home_iri, owner_graph, room_iri
from grapevine.events import SourceEvent
from grapevine.identity import MessageTarget

GRAPH_ID = "grapevine"
OWNER = owner_graph(GRAPH_ID)
SESSION = f"urn:mnemosyne:local:graph:{GRAPH_ID}:projection:session"
ELSEWHERE = "urn:example:elsewhere"
A, B = "@_grapevine_a:sophia.localhost", "@_grapevine_b:sophia.localhost"
VERA = "@vera:sophia.localhost"
AGENT_A, AGENT_B = "urn:sophia:agent:a", "urn:sophia:agent:b"
TERM = r"<[^>]*>|\?\w+|\"[^\"]*\""


class FakeGarden:
    """Quads, and a SELECT over them for the shape the gate sends: an optional ``VALUES``, then
    ``GRAPH`` blocks of triple patterns, joined."""

    def __init__(self) -> None:
        self.quads: set[tuple[str, str, str, str]] = set()
        self.updates: list[str] = []

    def add(self, graph: str, s: str, p: str, o: str) -> None:
        self.quads.add((graph, s, p, o))

    async def select(self, query: str) -> list[dict[str, str]]:
        solutions: list[dict[str, str]] = [{}]
        values = re.search(r"VALUES \?(\w+) \{([^}]*)\}", query)
        if values:
            name, terms = values.group(1), re.findall(r"<([^>]*)>", values.group(2))
            solutions = [{name: term} for term in terms]
        for graph_term, body in re.findall(r"GRAPH (<[^>]*>|\?\w+) \{([^}]*)\}", query):
            for pattern in (p.strip() for p in body.split(" . ") if p.strip()):
                terms = re.findall(TERM, pattern)
                assert len(terms) == 3, pattern
                solutions = [
                    bound
                    for solution in solutions
                    for bound in self._match(solution, graph_term, terms)
                ]
        return solutions

    def _match(self, solution, graph_term, terms):
        for quad in self.quads:
            bound = dict(solution)
            if all(
                _unify(bound, term, value)
                for term, value in zip((graph_term, *terms), quad, strict=True)
            ):
                yield bound

    async def update(self, update: str) -> None:
        self.updates.append(update)


def _unify(bound: dict[str, str], term: str, value: str) -> bool:
    if term.startswith("?"):
        name = term[1:]
        if name in bound:
            return bound[name] == value
        bound[name] = value
        return True
    return term.strip('<>"') == value


class FakeBackend:
    def __init__(self, history: list[Message]) -> None:
        self.history = history
        self.notices: list[str] = []

    def thread_messages(self, _events, _event):
        return self.history

    def agent_user(self, binding):
        return binding.user

    async def send_notice(self, _target, text, _event, key):
        self.notices.append(text)
        return "$notice"


class FakeLedger:
    def __init__(self) -> None:
        self.values: dict = {}

    def events(self):
        return []

    def state(self, key):
        return self.values.get(key)

    def set_state(self, key, value):
        self.values[key] = value


def rule_set(garden: FakeGarden, graph: str, subject: str, conduct: str, **rules) -> None:
    garden.add(graph, subject, GV + "conduct", conduct)
    for name, value in rules.items():
        garden.add(graph, conduct, GV + name, str(value))


def volley(turns: int) -> list[Message]:
    history = [Message("$p0", VERA, 0, "A, start", is_agent=False, is_notice=False)]
    for i in range(1, turns + 1):
        who = A if i % 2 else B
        history.append(Message(f"$a{i}", who, i, f"turn {i}", is_agent=True, is_notice=False))
    return history


def plant_loose(garden: FakeGarden, graph: str) -> None:
    """Everything a writer of ``graph`` could try: a home set, a room set and an Agent's set,
    each wide open, and wide-open values added to the owner's own set."""
    loose = {
        "maxPairVolleys": 30,
        "maxAgentTurnsWithoutPerson": 30,
        "maxAgentTurnsPerThread": 300,
        "maxHandoffDepth": 30,
        "agentsMayAddressAgents": "always",
    }
    rule_set(garden, graph, home_iri(GRAPH_ID), f"urn:planted:{graph}:home", **loose)
    rule_set(garden, graph, room_iri("general"), f"urn:planted:{graph}:room", **loose)
    rule_set(garden, graph, AGENT_A, f"urn:planted:{graph}:a", **loose)
    garden.add(graph, "urn:sophia:conduct:house", GV + "maxPairVolleys", "30")


def gate_for(garden: FakeGarden, history: list[Message]):
    backend = FakeBackend(history)
    gate = ConductGate(garden=garden, backend=backend, ledger=FakeLedger(), graph_id=GRAPH_ID)
    event = SourceEvent(
        history[-1].event_id,
        0,
        0,
        "w",
        0,
        "matrix.message.upsert",
        GRAPH_ID,
        "r",
        "c",
        {"event": {"event_id": history[-1].event_id}},
    )
    target = MessageTarget("general", "!room:sophia.localhost", "$p0", "general")
    return gate, backend, event, target


async def test_rules_planted_outside_the_owner_graph_are_not_read():
    garden = FakeGarden()
    rule_set(garden, OWNER, home_iri(GRAPH_ID), "urn:sophia:conduct:house", maxPairVolleys=3)
    for graph in (SESSION, ELSEWHERE):
        plant_loose(garden, graph)
    gate, *_, target = gate_for(garden, volley(1))
    rules = await gate.rules(target, AGENT_A)
    assert rules.max_pair_volleys == 3
    assert rules.agents_may_address_agents == "in-person-threads"
    assert rules.max_agent_turns_without_person == 6


async def test_the_breaker_trips_at_the_strict_limit_whatever_a_service_graph_says():
    garden = FakeGarden()
    # The owner has written no home set: the built-in defaults (four volleys) hold. A home set
    # planted elsewhere would replace the defaults if it were read.
    for graph in (SESSION, ELSEWHERE):
        plant_loose(garden, graph)
    history = volley(4)  # A B A B: A's turn would be the fifth volley
    gate, backend, event, target = gate_for(garden, history)
    binding = SimpleNamespace(user=A, agent_ref=AGENT_A)
    assert await gate.before(event, binding, target) is False
    assert backend.notices == [
        "I have stopped: 4 turns of two agents answering each other. Reply here to continue."
    ]
    # The same quads read from every named graph (the old query) would have let it through.
    everywhere = await garden.select(
        "SELECT ?subject ?p ?o WHERE { "
        f"VALUES ?subject {{ <{home_iri(GRAPH_ID)}> }} "
        f"GRAPH ?g {{ ?subject <{GV}conduct> ?c . ?c ?p ?o }} }}"
    )
    assert any(row["o"] == "30" for row in everywhere), "the fake does see the planted sets"


async def test_the_owner_graph_rules_still_apply():
    garden = FakeGarden()
    rule_set(
        garden,
        OWNER,
        home_iri(GRAPH_ID),
        "urn:sophia:conduct:house",
        maxPairVolleys=8,
        minSecondsBetweenTurns=0,
    )
    rule_set(garden, OWNER, AGENT_A, "urn:sophia:conduct:a", maxPairVolleys=2)
    gate, *_, target = gate_for(garden, volley(1))
    assert (await gate.rules(target, AGENT_B)).max_pair_volleys == 8
    assert (await gate.rules(target, AGENT_A)).max_pair_volleys == 2
