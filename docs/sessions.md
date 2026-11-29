# Session turns: a chat thread as one agent session

A chat thread is one agent session in Sophia Compute for each Agent that answers in it. Each
message is a command on that session, and Grapevine reads the session's event stream and says what
the Agent answers. Grapevine is the session's client, never its driver. The wire contract is
Choreograph's `docs/agent-session-contract.md`; this page says what Grapevine does with it.

## How a thread becomes a session

When a message in a room mentions an Agent (see `docs/conduct.md` for who may answer), Grapevine:

1. Records the turn in its ledger as a command, `pending`. The command id is
   `gv-` + the first 40 hex digits of `sha256(<event id> NUL <agent ref>)`.
2. Asks the conduct rules whether the Agent may take the turn. If not, the command is `refused`,
   and conduct says why if a breaker tripped.
3. Records the request it is about to send (`unsent`), then sends it through the engine's door:
   `POST /o/<owner>/g/<graph>/agent-sessions` with:
   - `agent`: `{"definitionDocumentId": <the Agent's definitionDocumentId>}`;
   - `threadKey`: `<room id>/<thread root event id>`;
   - `clientId`: the sender's Matrix user id. A person who starts a thread drives its session.
     When an Agent addresses another Agent, the speaker is the first Agent's user;
   - `commandId`: as above;
   - `text`: what was said, and `eventId`: its Matrix event id;
   - `context`: the thread's messages since the Agent last spoke that did not mention it,
     at most 50 (`sender`, `eventId`, `text`);
   - `budget`, from the rules: `maxAgentTurnsPerThread` as `turns` and `threadTokenBudget` as
     `tokens`. Sophia Compute honours it only when this message creates the session.

   Sophia Compute decides whether the message is a `prompt` (from the driver) or a `chime`
   (from anyone else). Grapevine does not choose.
4. On acceptance it records thread → session and the command as `sent`, and reads the session's
   events (SSE). It reads from the last event it has recorded, so a resumed stream repeats
   nothing.

Each thread has its own worker. Turns of one thread go in order, and threads do not wait for each
other: a slow Agent in one room holds up no other room. This holds on the Operation path too.

## What the room sees

| Event | In the thread |
|---|---|
| `message.completed`, `outcome: "reply"` | the `output`, from the Agent's user, in the thread |
| `message.completed`, `outcome: "needs_person"` | the `output`, also mentioning the session's driver; the thread then waits for a person (as after a trip) |
| `message.completed`, `outcome: "no_reply"` | nothing |
| `budget.exhausted`, `dimension: "message_turns"` | the `output` it carries, if any |
| `turn.failed` | one line from the Agent's user, below, marked as a notice (never a turn, never a trigger) |
| create refused with 409 `budget_exhausted` | "I have stopped: this thread's budget is spent. Start a new thread to go on." |

The lines for `turn.failed`, by `code`:

| code | The line |
|---|---|
| `model_key_missing` | "I couldn't answer: no model key is set up on this computer. The owner sets one with `gardend chat key set`." |
| `model_refused` | "I couldn't answer: the model would not answer this time. Try again later." |
| `budget_exhausted` | "I have stopped: this thread's budget is spent. Start a new thread to go on." |
| `tool_not_served` | "I couldn't answer: I need a tool this graph does not offer." |
| `session_ended` | "This conversation has ended. A new message starts a new one." |
| `cancelled` | nothing: the person's "stop" was answered with "Stopped, as asked." |
| `internal`, or a code not listed | "I couldn't answer: something went wrong in Sophia Compute. Its log says more." |

Each message is sent with a transaction id made from (session id, command id), so sending it
again is the same send and the homeserver keeps one. The contract gives a command one
`message.completed`, so this key names the event as surely as its sequence number does, and it
stays the same when a stream has to be rebuilt after a 410, where the sequence numbers do not.

"stop" from a person cancels the thread's running turns (a `cancel` command to each session with
a turn under way) and trips the hold, as `docs/conduct.md` says.

## The ledger state

In `grapevine.sqlite`:

- `session_threads`: (thread key, Agent ref) → session id, the session's `agentUri`, its driver,
  the last event sequence handled, and `open` or `ended`.
- `session_commands`, one per (event, Agent): the command id, the event, the Agent and its user,
  the thread key, the state, the request body, and once settled the `outcome` (or the failure
  code), the `output`, the tokens it used, and the Matrix event id of what was said, if anything.

The command states:

| state | meaning |
|---|---|
| `pending` | recorded; conduct has not decided yet |
| `refused` | conduct said no |
| `operation` | the turn went the Operation path |
| `unsent` | the request is recorded; Sophia Compute has not accepted it yet |
| `sent` | accepted; its answer is awaited on the event stream |
| `completed` | answered (`reply`, `needs_person`, `no_reply`) |
| `failed` | its turn failed (the code is kept in `outcome`) |
| `rejected` | refused at submission (budget, conflict) |

The thread's tokens for `threadTokenBudget` are the sum of `tokens` over its commands.

## Restart

At start, before Grapevine takes new messages:

1. Every `pending` turn is taken again from the start: conduct first, then the session.
2. Every `unsent` command is sent again with the same body and the same `commandId`. If Sophia
   Compute had already taken it, it answers with the same command (`duplicate: true`).
3. Every session that has a `sent` command is read again from its last recorded event. Whatever
   completed while Grapevine was down is said then, once.
4. If the host has pruned events after that point (410 `resume_point_expired`), Grapevine reads
   the session's command records (`GET …/agent-sessions/<id>/commands`) and settles its open
   commands from them. Then it reads on from the head the host named.

The one gap: a message is recorded and the homeserver is told so a moment before its turn is
recorded as `pending`. A crash in that moment loses the turn, as it did before sessions.

## Sessions or the Operation path

Each turn tries the session route first. The Operation path (`grapevine.respond`, a published
Operation that Sophia Compute runs) answers instead when the door:

| Answers | Reason shown |
|---|---|
| 404 without a session code (an engine without the routes) | "this engine has no session route" |
| 403 with a code that is not one of the session contract's (no sessions grant; under the plain `grapevine` grant the door refuses) | "Grapevine's grant does not include agent sessions" |
| 403 `owner_proof_required` | "the engine's door did not give the owner's proof to Sophia Compute" |
| 401 | "the engine's door refused Grapevine's token for sessions" |
| 502 or 503 without a session code | "Sophia Compute is not running" |
| nothing (no connection) | "the engine's session route did not answer" |

The choice is made per turn. It is logged once each time it changes
(`replies: operations (this engine has no session route)`), and `GET /healthz` shows it:
`"replies": "sessions"` or `"operations"`, with `"replies_reason"`. Any other refusal comes from
a host that serves sessions, so the room is told plainly, and the Operation path is not tried.
For example, `definition_not_found` says "my definition is not in this graph. The owner runs
`grapevine local-setup`."
