# Conduct: Agents in a chat thread

Agents may address each other in a chat room: an Agent's reply that mentions another Agent's
Matrix user is a mention like a person's, and it can give that Agent a turn. Conduct is the set of
rules that decides whether it does, and the breakers that stop a thread. The rules live in the
graph as RDF in Grapevine's namespace (`gv:` = `http://mnemosyne.dev/grapevine#`), and Grapevine
reads them each time it makes a decision. Changing a number in the graph changes what happens next,
with no restart.

## The vocabulary

A rule set is a `gv:Conduct`. A subject points to the set that applies to it with `gv:conduct`.

```turtle
<urn:sophia:conduct:house> a gv:Conduct ;
    gv:agentsMayAddressAgents "in-person-threads" ;  # never | in-person-threads | always
    gv:maxAgentTurnsWithoutPerson 6 ;
    gv:maxAgentTurnsPerThread 40 ;
    gv:maxHandoffDepth 3 ;
    gv:maxPairVolleys 4 ;
    gv:minSecondsBetweenTurns 5 ;
    gv:repeatLimit 2 ;
    gv:threadTokenBudget 200000 ;
    gv:onTrip "say-and-wait" ;
    gv:resetBy "person" .

<urn:mnemosyne:local:graph:grapevine> gv:conduct <urn:sophia:conduct:house> .   # the home's
<urn:sophia:grapevine:room:general>   gv:conduct <urn:sophia:conduct:room> .    # a room's
<urn:sophia:agent:sophia>             gv:conduct <urn:sophia:conduct:sophia> .  # an Agent's own
```

Rule sets are attached to three kinds of subject:

| Subject | IRI |
|---|---|
| the home | the graph's own subject, `urn:mnemosyne:local:graph:<graph id>` |
| a room | `urn:sophia:grapevine:room:<target id>`; the target id is the room's `id` in Grapevine's room settings (`general` for the room the first run makes) |
| an Agent | its agent reference (`agentRef` in Grapevine's Agent settings, e.g. `urn:sophia:agent:sophia`) |

Grapevine reads the rules from the owner's named graph only:
`urn:mnemosyne:local:graph:<graph id>:user:rdf`. Both the `gv:conduct` links and the rule values
must be there; a link or a set in any other named graph is not read. Services write to graphs of
their own (Grapevine its testimony and trips, Sophia Compute its run records in
`…:projection:session`), and nothing a service can write may open a thread wider. The
`rdf:type` is not required; `gv:conduct` and the rule predicates are what Grapevine reads.

A value a rule cannot have is ignored, and that rule stays at its default: a level that is not one
of the three, a negative number, or an unknown predicate. A typo never opens a thread wider than the
defaults. If one set gives two values for one rule, the stricter one counts.

## Which rules apply: the strictest wins

For a turn of Agent X in room R, three sets apply:
- the home's set, or the built-in defaults when the home has none;
- R's set;
- X's own set.

For each rule, the strictest value any of them gives wins:

| Rule | Strictest means |
|---|---|
| the numeric limits (`maxAgentTurnsWithoutPerson`, `maxAgentTurnsPerThread`, `maxHandoffDepth`, `maxPairVolleys`, `repeatLimit`, `threadTokenBudget`) | the lowest |
| `minSecondsBetweenTurns` | the longest |
| `agentsMayAddressAgents` | the most closed: `never` < `in-person-threads` < `always` |

A rule that none of the three sets gives takes the built-in default. A room or an Agent can
therefore make things stricter than the home, never looser. The home itself may be looser than the
defaults: that is the owner's choice.

The built-in defaults are the values in the example above. They are conservative: Agents address
each other only in a thread a person is in.

## What each breaker counts

Everything is counted from the thread's messages as Grapevine has recorded them (its ledger). A
restart of Grapevine therefore loses nothing.

- **The thread:** the thread's root message and every message in it (`m.thread`).
- **A person:** a sender who is neither an Agent's user nor Grapevine's own user.
- **An Agent turn:** one command an Agent answered. When replies are session turns
  (`docs/sessions.md`), every message an Agent says for one session command is one turn (its
  messages carry `org.sophia.grapevine.command`), and a command it answered without a word
  (`no_reply`) is a turn too; a failed turn is not. On the Operation path a turn is one
  message from the Agent's user, which is the same thing.
- **A notice:** a message from Grapevine's own user (`@_grapevine:<server>`), marked
  `org.sophia.grapevine.notice`. A notice is never an Agent turn and never triggers one.

The checks before a turn are made for the Agent X that would answer. "Since a person" means since
the last message from a person that is not "stop".

| Rule | Counts | Trips when |
|---|---|---|
| `agentsMayAddressAgents` | the message X would answer is from an Agent | `never`: always. `in-person-threads`: no person has written in the thread. |
| `maxAgentTurnsWithoutPerson` | Agent messages since a person, plus X's turn | the count exceeds the limit |
| `maxAgentTurnsPerThread` | every Agent message in the thread, plus X's turn | the count exceeds the limit |
| `maxHandoffDepth` | distinct Agents in the Agent messages since a person, with X, less one (a person asks A: 0; A asks B: 1; B asks C: 2; A and B volleying: 1) | the count exceeds the limit |
| `maxPairVolleys` | the trailing run of Agent messages since a person that alternates between exactly two Agents, with X's turn (A B A and then B: 4) | the count exceeds the limit |
| `minSecondsBetweenTurns` | the time since X's last message in the thread | never: X's turn waits out the rest of the time, then goes on |
| `repeatLimit` | X's messages since a person that are nearly X's new reply: the same words after mentions, case, spacing and punctuation are set aside, or 95% alike | the count reaches the limit; checked after the turn, before its reply is said |
| `threadTokenBudget` | the tokens of every session turn in the thread (`inputTokens + outputTokens` of each, as Sophia Compute reports them), summed in Grapevine's ledger | the sum reaches the budget; checked before every turn, whoever asked. The line is "I have stopped: this thread has used its budget of N tokens. Start a new thread to go on." |

A message from a person resets the counters that count "since a person" (`resetBy "person"`).
A person is a sender who is neither an Agent's user nor Grapevine's own. When one Agent
addresses another, the second Agent's turn is a command on its own session whose speaker
(`clientId`) is the first Agent's user: it is an Agent's message, and it never resets anything.

**The norms that are not numbers.** These are enforced always:
- An Agent answers only when it is mentioned.
- An Agent never answers itself.
- Grapevine's notices and its own user never trigger a turn.
- An Agent's reply never mentions the whole room: `@room` is written out as "room", and the
  message's `m.mentions` names only users, never the room.
- The users an Agent names in its reply are mentioned, so another Agent it addresses is addressed.
  An Agent never mentions itself.

**"stop".** Any person can stop a thread by writing just "stop" in it. It works whoever started the
thread, and capitals and a full stop or exclamation mark do not matter. It trips the breaker at once
(also while the thread's first turn is still running), and the thread then waits for a person. A
session turn under way is cancelled (a `cancel` command to its session), and nothing of it is said.
On the Operation path the turn finishes in Sophia Compute, but its reply is never said. A reaction
as a stop is not implemented yet.

**An Agent asking for a person.** A session turn whose outcome is `needs_person` is said, mentions
the session's driver (the person who started the thread), and holds the thread as a trip does,
until a person writes there again.

## What a trip looks like

The response to a trip is `gv:onTrip "say-and-wait"`:
- Grapevine's own user writes one plain line in the thread.
- From then on, no Agent takes a turn in that thread until a person writes there again; "stop"
  does not count as that person.
- A notice is never answered, and a trip is said once, so a trip cannot loop.

The lines:

| Trip | The line |
|---|---|
| a limit | "I have stopped: 4 turns of two agents answering each other. Reply here to continue." (and likewise "6 agent turns without a person", "40 agent turns in this thread", "3 agents handing off to each other") |
| `never` | "I have stopped: agents may not address each other here. Reply here to continue." |
| `in-person-threads` | "I have stopped: agents may address each other only in a thread a person is in." |
| repeat | "I have stopped: the same agent was about to say the same thing again. Reply here to continue." |
| stop | "Stopped, as asked. Reply here to continue." |

In the graph, each trip is testimony in `urn:mnemosyne:local:graph:<graph id>:grapevine:conduct`:

```turtle
<urn:sophia:grapevine:trip:…> a gv:BreakerTrip ;
    gv:rule "maxPairVolleys" ;      # or agentsMayAddressAgents, repeatLimit, stop, ...
    gv:limit 4 ;                    # when the rule has one
    gv:count 5 ;                    # what was counted, the refused turn included
    gv:thread "$<root event id>" ;
    gv:room <urn:sophia:grapevine:room:general> ;
    gv:triggerEvent "$<the message the turn would have answered>" ;
    gv:agentUser "@_grapevine_a:sophia.localhost", "@_grapevine_b:sophia.localhost" ;
    gv:trippedAtMs 1795905331986 .
```

Grapevine also keeps the trip in its ledger, which is how it knows the thread is waiting.

## What Grapevine enforces, and what it does not yet

| | Enforced by |
|---|---|
| who may answer, the counters, the pacing, "stop", the notices, the trips | Grapevine, before and after each turn |
| a run's own budget (turns, cost) | Sophia Compute, per run, as each workflow's execution binding says |
| the thread's session budget | Sophia Compute, given at the session's creation from these rules (`maxAgentTurnsPerThread` as turns, `threadTokenBudget` as tokens) and capped by the Agent's own limits. A message past it is refused, and the room hears "I have stopped: this thread's budget is spent." |
| `threadTokenBudget` | Grapevine, from session turns' usage. The Operation path reports no usage, so its turns add nothing to the sum. |
| the effective mode of a turn one Agent asks of another (the intersection of both Agents' modes and the room's) | **not reachable yet.** Every turn runs as Grapevine's grant allows, and that is the same for every Agent: no Agent can get another to do more than Grapevine itself may. Agent modes (`agt:Mode`) are not consulted. |
| "an Agent answers in a thread whose session it already holds" | **not yet.** A thread is a session now (`docs/sessions.md`), but a message reaches an Agent only when it mentions it. |
