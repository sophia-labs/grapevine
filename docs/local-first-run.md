# Local chat: the first run

This is the sequence a `sophia chat` first-run command performs to turn chat on for a local
Sophia: a Matrix homeserver (`matrix`), Grapevine (`grapevine`) and Sophia Compute
(`choreograph`), all services of one `gardend`. It is written so the command can be built from
this file alone. Every address is on 127.0.0.1; nothing is reachable from another computer, and
the homeserver has federation and every outbound lookup turned off.

Throughout, `P` is the Sophia profile folder (`gardend serve --profile P`), `gardend` is the engine
binary, and every `gardend` command below takes `--profile P`. `API` is the engine's address from
`P/loopback.json` (`apiUrl`), and `KEY` is the owner's key from `P/selfhost-key.json` (`key`).
Both files are owner-only. Read them, never print them.

## What must be there

| Need | Where | Check |
|---|---|---|
| A running `gardend` for `P` | `P/loopback.json` | `GET API/health` answers 200 |
| The three service folders | `services/<id>/service.json` beside `gardend`, or under `GARDEN_SERVICES_DIR` | `GET API/api/services/<id>/status` answers 200 with `"configured": true` |
| The homeserver program | `services/matrix/bin/tuwunel`, a file in the matrix folder | the matrix service checks it at start (below) |
| Python 3 on gardend's PATH | for `matrix` and `grapevine` (`requires.commands`) | the engine checks it at start; if it is missing, the state is `unavailable` with a `reason` |
| Node.js 22.19 or newer on gardend's PATH | for `choreograph` | the engine checks it at start; if it is missing, the state is `unavailable` with a `reason` |

Status answers carry `state` (`stopped`, `running`, `restarting`, `error` or `unavailable`),
`reason` (when unavailable), `health.ok`, `pid` and `lastError`. Service logs are at
`GET API/api/services/<id>/logs?tail=50`, and each `lines[].line` is one line. Every request below
sends `Authorization: Bearer KEY`.

## The chat server's status: what a first-run verb reads

    GET API/services/matrix/status        (Authorization: Bearer KEY)

This is the one thing a first-run verb (`sophia chat`, `grapevine status`, `setup`) reads about
the chat server. It does not read the matrix service's files. The answer holds nothing secret:
no password, no token, no file path.

```json
{
  "schema": "sophia.grapevine.matrix-status.v1",
  "serverName": "sophia.localhost",
  "provisioned": true,
  "ownerUserId": "@owner:sophia.localhost",
  "spaceId": "!…",
  "roomId": "!…",
  "client": {"address": "127.0.0.1", "port": 8008, "url": "http://127.0.0.1:8008", "stable": true},
  "federationOff": true,
  "homeserver": {"name": "tuwunel", "version": "2.1.0", "up": true}
}
```

- `provisioned` is false, and `ownerUserId`, `spaceId` and `roomId` are null, until the first
  run has finished. The route answers from the moment the service starts, before the homeserver
  is up (`homeserver.up` is false then).
- `client` is where a Matrix app on this computer connects. `stable` is false only when
  `MATRIX_CLIENT_PORT` is unset; the port then changes at each start.
- `federationOff` is read back from the homeserver configuration that this start wrote.
- The engine answers `503` while the matrix service is not running, and `403` to a caller
  without `services.manage`. The matrix manifest says `"memberAccess": "none"`, so a member's
  token never reaches the service.

Behind the route, the engine's port for the service (`PORT`) is a small front run by the matrix
service itself. `GET /status` answers only requests that carry the engine's per-start internal
secret (`X-Internal-Service`), so another user of the computer cannot read it from the loopback
port. Every other path is passed to the homeserver, which listens on a private loopback port of
its own and on the client port. `GET API/services/matrix/_matrix/client/versions` (the health
check) therefore still reaches the homeserver.

## The sequence

### 0. Choose what is permanent, before the first start

The Matrix server name is fixed at the first start of `matrix` and can never change: every user
id and room id embeds it. The default is `sophia.localhost`. If the person wants another, set it
before step 1, and never after:

    printf '%s\n' NAME | gardend service env set MATRIX_SERVER_NAME --service matrix

The command must say this plainly: **"The chat server's name is fixed forever at the first
start."** Once the matrix service has started once, the name is set: the status route (above)
gives it as `serverName`. Show it, and do not ask again.

The client port is the address a person's Matrix app uses. It defaults to 8008 and can be
changed at any time:

    printf '%s\n' PORT | gardend service env set MATRIX_CLIENT_PORT --service matrix

### 1. The chat server: `gardend service enable matrix`

Success:
- the status shows `state: running` and `health.ok: true`;
- then `GET API/services/matrix/status` says `"provisioned": true`. It can take a few seconds
  after health on the first run: wait up to 2 minutes.

On the first start the service makes the secrets, registers the owner, and creates a space
("Sophia") with one room ("General"). The Agent's Matrix user (`@_grapevine_sophia:<server
name>`) is in that room. Everything it writes is owner-only, in `P/services/matrix/`.

Failures, and what to say:

| Seen | Say |
|---|---|
| `state: unavailable` | the `reason`, as the engine wrote it (e.g. Python 3 is missing) |
| `state: stopped`, and a log line starting `matrix: ` | that line without the `matrix: ` prefix. It needs the owner: the homeserver program is missing, the client port is in use, or the socket folder cannot be used. The service exited cleanly, so the engine will not retry. Fix the cause and run this step again. |
| `state: restarting` or `error` | "The chat server keeps stopping", plus the last 20 log lines |
| not `"provisioned": true` after 2 minutes | "The chat server started but did not finish its first run", plus the last 20 log lines |

A home whose path is deep needs no special handling. The homeserver reaches Grapevine over a Unix
socket; when the path in `P/services/matrix/` is too long for one (over 100 bytes), the socket
lives in a short owner-only folder (`$XDG_RUNTIME_DIR/sophia-grapevine/`, or else
`<temp>/sophia-grapevine-<uid>/`). If even that is too long, the step fails with the plain line
"the Sophia home's path is too long for the chat socket …".

### 2. The model key, optional: `gardend chat key set`

This is only for a model-backed reply. The person pastes their own key; it is read from standard
input, never from the command line:

    gardend chat key set < key.txt

The key stays with Sophia Compute (`P/services.env`, owner-only). It is never in the graph and
never with Grapevine. To check whether one is set, by name only:
`gardend service env list --service choreograph` lists `OPENROUTER_API_KEY` when there is one.
Never read or print the value.

### 3. The owner's set-up: `grapevine local-setup`

    services/grapevine/bin/grapevine local-setup --profile P [--model MODEL_ID]

This is the owner's act: it reads `KEY` from the profile. It is safe to run again, and a second
run changes nothing. It:
1. creates the graph `grapevine` if it is missing;
2. writes the source of Grapevine's reply workflow (`grapevine.respond`) into a document of
   that graph;
3. publishes the Operation `grapevine.respond` and its binding.

Without `--model` the reply is a program: no model runs, and it says so. With `--model`, the
reply is an Agent's on that model, using the key from step 2. If no key is set, it keeps the
program reply and prints the line below to stderr. Show that line.

> A model key is needed for the model-backed reply, and Sophia Compute has none. Set yours with
> `gardend chat key set` …

Success: exit 0, and standard output is JSON with `"graph": "grapevine"`, `"reply": "program"`
or `"agent"`, and `"model_key_needed": true|false`.

Failures: a nonzero exit, with the error on stderr. Say "Setting up the chat graph failed:" and
that text.

### 4. Sophia Compute: `gardend service enable choreograph`

Success: `state: running` and `health.ok: true`. Wait up to 2 minutes.

Failures:
- `state: unavailable`: give the `reason`, which names Node.js.
- Anything else: "Sophia Compute did not start", plus the last 20 log lines.

Chat works without Compute: the Agent then answers each mention with "I can't answer right now:
Sophia Compute … is not running. The owner can start it with `gardend service enable
choreograph`." So a failure here is a warning, not the end of the run.

### 5. Grapevine, with the owner's consent

Ask, in these words or close to them: **"Grapevine will write the chat into the graph
`grapevine` and ask its Agents to answer. Allow?"**

On yes:

    gardend service enable grapevine --grant grapevine --graph grapevine

This consent is the only credential. No token is minted or stored. The engine gives Grapevine's
own token the narrow `grapevine` grant on that one graph and writes
`P/services/grapevine.grant.json`.

Success:
- `P/services/grapevine.grant.json` is `{"grant": "grapevine", "graphs": ["grapevine"]}`;
- the status shows `state: running`;
- `GET API/services/grapevine/healthz` answers 200 with `"ready": true`. Wait up to 2 minutes.

Failures, and what to say:

| Seen | Say |
|---|---|
| the command's output contains `grapevine starts after matrix, which is not healthy yet` | step 1 has not finished: wait for it, then run this step again |
| `state: stopped`, and the log says `Grapevine has not been given its grant` | the consent was not recorded: run the command above again |
| `state: unavailable` | the `reason` |
| not ready after 2 minutes | "Grapevine did not become ready", plus the last 20 log lines |

On no: `gardend service disable grapevine`. The chat server can still run, but nothing answers
in it and nothing is written into the graph.

### 6. Tell the person

From `GET API/services/matrix/status`:

- "Your chat user is **`<ownerUserId>`**." For example, `@owner:sophia.localhost`.
- "Its first password is kept in `P/services/matrix/owner.json`, which only you can read.
  Change it in your Matrix app." Never read or print the password: the verb names the file.
- "Point a Matrix app at **`<client.url>`** on this computer."
- "In the space **Sophia**, the room **General**: mention `@_grapevine_sophia:<server name>` to
  ask the Agent. It answers in a thread."
- "The server name `<serverName>` is fixed forever."
- "Chat is reachable from this computer only."

## Turning it off, and what stays

    gardend service disable grapevine     # also withdraws Grapevine's grant
    gardend service disable choreograph
    gardend service disable matrix

What stays on disk:

| Path | What it holds |
|---|---|
| `P/services/matrix/` | the homeserver's database, its secrets, `owner.json`, the configuration |
| `P/services/grapevine/grapevine.sqlite` | Grapevine's ledger of the conversation |
| `P/services/choreograph/` | Compute's run journal |
| `P/services/*.autostart`, `P/services/matrix.env`, `P/services.env` | the person's settings; the last one holds the model key |
| the graph `grapevine` | the conversation as testimony |

Turning chat back on is steps 1, 4 and 5 again. The server name and the owner are already
there; step 0 is skipped and step 3 changes nothing.

Removing chat entirely means deleting those folders, which deletes the conversation history. Ask
first, and say exactly that.

## Running again

Every step can be run again. `enable` of a running service leaves it running. `local-setup`
converges. Provisioning happens once (`provisioned.json`). A first-run command that finds
everything in place should only check each success condition and show step 6.
