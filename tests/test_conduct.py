"""Conduct, pure: the strictest-wins merge, what each breaker counts, and the norms."""

from __future__ import annotations

import pytest

from grapevine.conduct import (
    DEFAULTS,
    GV,
    Conduct,
    Message,
    after_turn,
    before_turn,
    conduct_from_pairs,
    counts,
    nearly_the_same,
    strictest,
    trip_active,
)

A, B, C, D = (f"@_grapevine_{x}:sophia.localhost" for x in "abcd")
VERA, SAM = "@vera:sophia.localhost", "@sam:sophia.localhost"


def person(text="hello", at=0, who=VERA):
    return Message(f"$p{at}", who, at, text, is_agent=False, is_notice=False)


def agent(who, at, text=None):
    return Message(f"$a{at}", who, at, text or f"turn {at}", is_agent=True, is_notice=False)


def notice(at):
    return Message(f"$n{at}", "@_grapevine:sophia.localhost", at, "I have stopped", False, True)


# (what each set says, the merged value): the strictest of what is said; the default otherwise.
MERGE_TABLE = [
    ("max_pair_volleys", [None, None, None], 4),
    ("max_pair_volleys", [8, None, None], 8),
    ("max_pair_volleys", [8, 6, None], 6),
    ("max_pair_volleys", [8, 6, 2], 2),
    ("max_pair_volleys", [2, 9, 9], 2),
    ("max_agent_turns_without_person", [None, 10, 3], 3),
    ("max_agent_turns_per_thread", [None, None, 0], 0),
    ("min_seconds_between_turns", [0.0, 2.0, None], 2.0),
    ("min_seconds_between_turns", [None, None, None], 5.0),
    ("agents_may_address_agents", ["always", "always", None], "always"),
    ("agents_may_address_agents", ["always", "in-person-threads", None], "in-person-threads"),
    ("agents_may_address_agents", ["always", None, "never"], "never"),
    ("agents_may_address_agents", [None, None, None], "in-person-threads"),
    ("thread_token_budget", [1000, 500000, None], 1000),
]


@pytest.mark.parametrize("field,values,expected", MERGE_TABLE)
def test_the_strictest_value_of_each_rule_wins(field, values, expected):
    sets = [Conduct(**({field: v} if v is not None else {})) for v in values]
    assert getattr(strictest(*sets), field) == expected


def test_rules_read_from_rdf_pairs_skip_what_they_cannot_be():
    rules = conduct_from_pairs(
        [
            (GV + "maxPairVolleys", "6"),
            (GV + "maxPairVolleys", "3"),  # two values in one set: the stricter
            (GV + "agentsMayAddressAgents", "sometimes"),  # not a level: skipped, default stays
            (GV + "minSecondsBetweenTurns", "0"),
            (GV + "repeatLimit", "-1"),  # negative: skipped
            ("http://example.org/other", "1"),
        ]
    )
    assert rules == Conduct(max_pair_volleys=3, min_seconds_between_turns=0.0)
    assert strictest(rules).agents_may_address_agents == DEFAULTS.agents_may_address_agents


def test_what_the_breakers_count():
    history = [person(at=0), agent(A, 1), agent(B, 2), agent(A, 3)]
    seen = counts(history, B)
    assert seen.agent_turns_since_person == 3 and seen.agent_turns_in_thread == 3
    assert seen.pair_volleys == 4  # A B A and the prospective B
    assert seen.handoff_depth == 1  # two Agents volleying: one hand-off
    chain = [person(at=0), agent(A, 1), agent(B, 2), agent(C, 3)]
    assert counts(chain, D).handoff_depth == 3 and counts(chain, D).pair_volleys == 2  # C, D
    after_person = [*history, person("go on", at=4), agent(A, 5)]
    assert counts(after_person, B).agent_turns_since_person == 1
    assert counts(after_person, B).agent_turns_in_thread == 4
    with_notice = [*history, notice(4)]
    assert counts(with_notice, B).pair_volleys == 4, "a notice never counts"


def volley(n):
    history = [person(at=0)]
    for i in range(1, n + 1):
        history.append(agent(A if i % 2 else B, i))
    return history


def test_the_pair_volley_breaker_trips_past_its_limit():
    rules = strictest(DEFAULTS)
    four = volley(3)  # A B A: B's turn would be the fourth volley
    assert before_turn(rules, four, four[-1], B, tripped=False) is None
    five = volley(4)
    trip = before_turn(rules, five, five[-1], A, tripped=False)
    assert trip.rule == "maxPairVolleys" and trip.limit == 4 and trip.count == 5
    assert (
        trip.line
        == "I have stopped: 4 turns of two agents answering each other. Reply here to continue."
    )


def test_without_a_person_and_never_agents_do_not_address_agents():
    rules = strictest(Conduct(agents_may_address_agents="never"))
    history = volley(1)
    trip = before_turn(rules, history, history[-1], B, tripped=False)
    assert trip.rule == "agentsMayAddressAgents" and trip.line
    loose = strictest(Conduct(agents_may_address_agents="in-person-threads"))
    alone = [agent(A, 1)]  # a thread an Agent started, no person in it
    assert before_turn(loose, alone, alone[0], B, tripped=False).rule == "agentsMayAddressAgents"
    assert before_turn(loose, history, history[-1], B, tripped=False) is None


def test_an_agent_never_answers_itself_or_a_notice_and_a_trip_waits_for_a_person():
    rules = strictest(DEFAULTS)
    history = volley(1)
    assert before_turn(rules, history, history[-1], A, tripped=False).line == ""
    assert before_turn(rules, [notice(1)], notice(1), A, tripped=False).line == ""
    assert before_turn(rules, history, history[-1], B, tripped=True).line == ""
    asked = [*history, person("again", at=9)]
    assert before_turn(rules, asked, asked[-1], A, tripped=True) is None


def test_a_trip_holds_until_a_person_speaks_and_stop_does_not_lift_it():
    trips = [{"at_ms": 5}]
    history = [*volley(4), person("stop", at=6)]
    assert trip_active(trips, history)
    assert not trip_active(trips, [*history, person("carry on", at=7)])


def test_stop_ends_the_running_turn_and_repeats_trip():
    rules = strictest(DEFAULTS)
    history = volley(2)
    trigger = history[-1]
    stopped = [*history, person("Stop", at=3, who=SAM)]
    assert after_turn(rules, stopped, trigger, A, "anything").rule == "stop"
    same = [person(at=0), agent(A, 1, "@x:s the fence"), agent(B, 2), agent(A, 3, "the fence!")]
    trip = after_turn(rules, same, same[-1], A, "The fence")
    assert trip.rule == "repeatLimit" and trip.count == 3
    assert after_turn(rules, same, same[-1], A, "something else entirely") is None


def test_nearly_the_same_ignores_mentions_case_and_punctuation():
    assert nearly_the_same("@_grapevine_b:sophia.localhost your turn!", "Your turn")
    assert not nearly_the_same("your turn ($abc)", "your turn ($xyz123)")


def test_the_breakers_count_commands_answered_not_messages_said():
    """Session turns: two messages of one command are one turn; a command answered with nothing
    said (no_reply) is a turn too."""
    from dataclasses import replace

    from grapevine.conduct import by_command

    history = [
        person(at=0),
        replace(agent(A, 1, f"{B} first part"), command_id="c1"),
        replace(agent(A, 2, "second part"), command_id="c1"),
        replace(agent(B, 3, f"{A} back to you"), command_id="c2"),
    ]
    silent = [replace(agent(A, 4, ""), event_id="command:c3", command_id="c3")]
    counted = by_command(history, silent)
    assert [m.sender for m in counted if m.is_agent] == [A, B, A]
    assert counted[1].event_id == "$a1" and counted[1].at_ms == 2 and B in counted[1].text
    seen = counts(counted, B)
    assert seen.agent_turns_in_thread == 3 and seen.pair_volleys == 4
    # Counted by message, the same thread would have been four Agent turns.
    assert counts(history + silent, B).agent_turns_in_thread == 4


def test_the_token_budget_trips_once_spent():
    from grapevine.conduct import token_trip

    rules = strictest(Conduct(thread_token_budget=60))
    assert token_trip(rules, 59) is None
    trip = token_trip(rules, 60)
    assert trip.rule == "threadTokenBudget" and trip.limit == 60 and trip.count == 60
    assert "budget of 60 tokens" in trip.line
