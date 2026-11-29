"""Local chat, end to end, under the engine's own supervisor: what a person would have.

    uv run python scripts/local_chat_run.py --gardend /path/to/gardend --tuwunel /path/to/tuwunel

It makes a throwaway Sophia home, places the ``matrix`` and ``grapevine`` services in a services
folder, starts the engine on a free loopback port, turns both services on the way a person would
(``gardend service enable matrix``; ``gardend service enable grapevine --grant grapevine --graph
grapevine``, the owner's consent, after showing that without it Grapevine says what to run and
does not start; no token is minted), and then talks as the owner's Matrix client: signs in
with the first-run password, finds the space and its room, mentions the Agent,
and reads the thread. It checks that the message became testimony in the local graph (a SPARQL
query through the engine's door), crashes each service once and watches the engine restart it,
stops the engine and checks that nothing it started is left. Each step prints what it saw.

The Agent's Operation is answered by a stand-in (``scripts/operation_standin.py``): on engines
up to r8g an Operation the engine can execute cannot be published into a graph yet. The run says so.

Nothing listens beyond 127.0.0.1; the homeserver's federation and outbound lookups are off. The
home is deleted at the end unless ``--keep`` is given.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
# A model id Compute does not know as a mock: it needs a key, which the run never sets.
NEEDS_A_KEY = "example/needs-a-key"
AGENT_LOCALPART = "_grapevine_sophia"


class RunError(RuntimeError):
    def __init__(self, message: str, *, refused: str | None = None) -> None:
        super().__init__(message)
        self.refused = refused  # Grapevine's log line when the engine refused the Agent's turn


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def http(
    method: str, url: str, body: Any = None, token: str | None = None, timeout: float = 30
) -> tuple[int, Any]:
    headers = {"accept": "application/json"}
    data = None
    if body is not None:
        headers["content-type"] = "application/json"
        data = json.dumps(body).encode()
    if token:
        headers["authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with LOOPBACK.open(request, timeout=timeout) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            return error.code, json.loads(raw) if raw else None
        except ValueError:
            return error.code, raw.decode(errors="replace")
    except (urllib.error.URLError, OSError) as error:
        return 0, str(error)


# Every address here is on 127.0.0.1: never through a proxy from the environment.
LOOPBACK = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def until(what: str, check: Callable[[], Any], within: float = 60, every: float = 0.25) -> Any:
    deadline = time.monotonic() + within
    while True:
        value = check()
        if value:
            return value
        if time.monotonic() > deadline:
            raise RunError(f"timed out waiting for {what}")
        time.sleep(every)


def descendants(pid: int) -> list[int]:
    """Every live process below ``pid`` (Linux /proc)."""
    found: list[int] = []
    stack = [pid]
    while stack:
        current = stack.pop()
        for task in Path(f"/proc/{current}/task").glob("*"):
            try:
                children = (task / "children").read_text().split()
            except OSError:
                continue
            for child in map(int, children):
                found.append(child)
                stack.append(child)
    return found


def alive(pid: int) -> bool:
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except OSError:
        return False
    return state != "Z"


def processes_under(path: Path) -> list[str]:
    """Live processes whose command line names ``path`` (this run's own folder)."""
    lines = []
    needle = str(path).encode()
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            command = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        if needle in command and alive(int(entry.name)):
            lines.append(f"{entry.name} {command.replace(b'\0', b' ').decode(errors='replace')}")
    return lines


def lay_out_services(services: Path, tuwunel: Path, compute: Path | None) -> None:
    """The service folders a release would carry, with Grapevine run from this checkout, and
    Sophia Compute (``choreograph``) from a release archive's ``services/choreograph`` when
    given. Without Compute, Grapevine's Agent turn is answered by the stand-in."""
    python = sys.executable
    for service_id in ("matrix", "grapevine"):
        folder = services / service_id
        (folder / "bin").mkdir(parents=True)
        shutil.copy(ROOT / "services" / service_id / "service.json", folder / "service.json")
    launcher = services / "matrix" / "bin" / "grapevine"
    launcher.write_text(f'#!/bin/sh\nexec "{python}" -m grapevine.cli "$@"\n')
    grapevine = services / "grapevine" / "bin" / "grapevine"
    if compute is not None:
        grapevine.write_text(f'#!/bin/sh\nexec "{python}" -m grapevine.cli "$@"\n')
        (services / "choreograph").symlink_to(compute.resolve())
    else:
        grapevine.write_text(
            f'#!/bin/sh\nexec "{python}" "{ROOT / "scripts" / "operation_standin.py"}"\n'
        )
    for path in (launcher, grapevine):
        path.chmod(0o700)
    (services / "matrix" / "bin" / "tuwunel").symlink_to(tuwunel.resolve())


def run(
    gardend: Path,
    tuwunel: Path,
    workdir: Path,
    say: Callable[[str], None] = print,
    *,
    compute: Path | None = None,
    engine_token_override: bool = False,
    agent_model: str | None = None,
) -> dict[str, Any]:
    """The whole run; returns what it saw. Raises RunError on the first thing that fails.

    ``compute``: a release archive's ``services/choreograph``; the Agent's reply is then the
    published workflow's, through the engine's operation route. Without it, the stand-in.
    ``engine_token_override``: Grapevine uses a minted ``session-all`` token for the one graph
    through ``GRAPEVINE_ENGINE_TOKEN`` (the documented test override) instead of its grant.
    ``agent_model``: with Compute, the model-backed reply is published with this model id (a
    mock one: no key, no network), after the run has shown the two refusals a first-time user
    meets: no model key, and Compute not running."""
    if agent_model and compute is None:
        raise RunError("the model-backed reply needs Sophia Compute (--compute)")
    seen: dict[str, Any] = {"pids": {}, "compute": compute is not None}
    home = workdir / "home"
    services = workdir / "services"
    lay_out_services(services, tuwunel, compute)
    ids = ("matrix", "grapevine", "choreograph") if compute else ("matrix", "grapevine")
    say(f"1. services folder {services}: {', '.join(ids)}")

    port = free_port()
    engine_env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(workdir),
        "GARDEN_SERVICES_DIR": str(services),
    }
    log = open(workdir / "engine.log", "wb")  # noqa: SIM115 (closed in finally)
    engine = subprocess.Popen(
        [str(gardend), "serve", "--profile", str(home), "--port", str(port)],
        env=engine_env,
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    seen["pids"]["engine"] = engine.pid
    url = f"http://127.0.0.1:{port}"
    started: dict[str, set[int]] = {sid: set() for sid in ids}

    def cli(*args: str, stdin: str | None = None) -> str:
        done = subprocess.run(
            [str(gardend), *args, "--profile", str(home)],
            env=engine_env,
            input=stdin,
            capture_output=True,
            text=True,
            timeout=60,
        )
        if done.returncode != 0:
            raise RunError(f"gardend {' '.join(args)}: {done.stderr.strip()}")
        return done.stdout.strip()

    def cli_raw(*args: str) -> tuple[int, str]:
        done = subprocess.run(
            [str(gardend), *args, "--profile", str(home)],
            env=engine_env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        return done.returncode, (done.stdout + done.stderr).strip()

    key = ""
    try:
        until(
            "the engine",
            lambda: (
                (home / "selfhost-key.json").exists() and http("GET", f"{url}/health")[0] == 200
            ),
        )
        key = json.loads((home / "selfhost-key.json").read_text())["key"]
        say(f"2. engine pid {engine.pid} on {url}, profile {home}")

        def status(service_id: str) -> dict[str, Any]:
            code, body = http("GET", f"{url}/api/services/{service_id}/status", token=key)
            if code != 200:
                raise RunError(f"status of {service_id}: {code} {body}")
            if body.get("pid"):
                started[service_id].add(int(body["pid"]))
            return body

        def logs_say(needle: str, service_id: str = "grapevine") -> str | None:
            code, body = http("GET", f"{url}/api/services/{service_id}/logs?tail=200", token=key)
            for line in (body or {}).get("lines", []) if code == 200 else []:
                if needle in line.get("line", ""):
                    return line["line"]
            return None

        before = {sid: status(sid) for sid in ids}
        say(
            "3. configured, not started: "
            + ", ".join(f"{sid} {b.get('state')}" for sid, b in before.items())
        )

        # The owner's set-up: the graph and Grapevine's Operation (a program workflow), run
        # twice to show it converges.
        def setup(*extra: str) -> tuple[dict[str, Any], str]:
            done = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "grapevine.cli",
                    "local-setup",
                    "--profile",
                    str(home),
                    "--gardend",
                    str(gardend),
                    *extra,
                ],
                capture_output=True,
                text=True,
                timeout=120,
                env={**os.environ, "HOME": str(workdir)},
            )
            if done.returncode != 0:
                raise RunError(f"grapevine local-setup: {done.stderr.strip()[-800:]}")
            return json.loads(done.stdout), done.stderr.strip()

        for attempt in ("first", "again"):
            report, _ = setup()
            seen[f"setup_{attempt}"] = report
            say(
                f"4. grapevine local-setup ({attempt}): graph created {report['graph_created']}, "
                f"source written {report['source_written']}, workflow written "
                f"{report['workflow_written']}, ingest +{report['ingest'].get('rdfInsert')} "
                f"-{report['ingest'].get('rdfDelete')}, digest {report['digest'][:12]}"
            )
        if agent_model:
            # Refusal 1, at set-up: a model-backed reply with no model key set.
            report, said = setup("--model", NEEDS_A_KEY)
            seen["setup_without_key"] = {"reply": report["reply"], "said": said}
            say(
                f"   local-setup --model, no key set: publishes the {report['reply']} reply; "
                f"it said: {said}"
            )
            cli(
                "service",
                "env",
                "set",
                "GRAPEVINE_COMPUTE_WAIT_SECONDS",
                "--service",
                "grapevine",
                stdin="4\n",
            )
        if engine_token_override:
            minted = json.loads(
                cli(
                    "token",
                    "create",
                    "--label",
                    "grapevine-test",
                    "--grant",
                    "session-all",
                    "--graph",
                    "grapevine",
                    "--json",
                )
            )
            cli(
                "service",
                "env",
                "set",
                "GRAPEVINE_ENGINE_TOKEN",
                "--service",
                "grapevine",
                stdin=minted["token"] + "\n",
            )
            say("   TEST OVERRIDE: Grapevine uses a minted session-all token for the graph")
        client_port = free_port()
        cli(
            "service",
            "env",
            "set",
            "MATRIX_CLIENT_PORT",
            "--service",
            "matrix",
            stdin=f"{client_port}\n",
        )
        say(f"   the chat client port set to {client_port} (a free one)")

        # Start order: grapevine starts after matrix ("after" in its manifest); started by hand
        # before matrix is healthy, the engine refuses it and says why.
        early = cli_raw(
            "service", "enable", "grapevine", "--grant", "grapevine", "--graph", "grapevine"
        )
        refusal = next((line for line in early[1].splitlines() if "starts after" in line), None)
        seen["before_matrix"] = refusal
        say(f"5. enabled grapevine before matrix: the engine said: {refusal}")
        cli("service", "disable", "grapevine")

        def matrix_status() -> tuple[int, Any]:
            return http("GET", f"{url}/services/matrix/status", token=key)

        # The matrix service's status route, through the engine: not there before the service
        # runs, then answering while the homeserver starts and the first run provisions.
        seen["status_not_running"] = matrix_status()
        cli("service", "enable", "matrix")
        first = until(
            "the matrix status route",
            lambda: (lambda r: r[1] if r[0] == 200 else None)(matrix_status()),
            within=60,
            every=0.02,
        )
        seen["status_at_start"] = first
        say(
            f"   GET /services/matrix/status before the service ran: "
            f"{seen['status_not_running'][0]}; at its start: {json.dumps(first)}"
        )
        until(
            "the chat server healthy",
            lambda: (status("matrix").get("health") or {}).get("ok"),
            within=120,
        )
        provisioned = until(
            "the status to say provisioned",
            lambda: (lambda r: r[1] if r[0] == 200 and r[1].get("provisioned") else None)(
                matrix_status()
            ),
            within=120,
        )
        seen["status_provisioned"] = provisioned
        say(f"   status once provisioned: {json.dumps(provisioned)}")
        cli("service", "disable", "matrix")
        stopped = status("matrix").get("state")
        cli("service", "enable", "matrix")
        until(
            "the chat server healthy again",
            lambda: (status("matrix").get("health") or {}).get("ok"),
            within=120,
        )
        seen["status_restarted"] = until(
            "the status after a restart",
            lambda: (lambda r: r[1] if r[0] == 200 else None)(matrix_status()),
            within=60,
        )
        say(
            f"   disabled matrix ({stopped}) and enabled it again; status: "
            f"{json.dumps(seen['status_restarted'])}"
        )

        def enable_compute() -> None:
            cli("service", "enable", "choreograph")
            health = until(
                "Sophia Compute healthy",
                lambda: (status("choreograph").get("health") or {}).get("ok"),
                within=120,
            )
            say(f"   enabled choreograph (Sophia Compute): healthy {health}")

        if compute is not None and not agent_model:
            enable_compute()

        if not engine_token_override:
            # Without the owner's consent Grapevine says what to run and does not start.
            cli("service", "enable", "grapevine")
            said = until(
                "Grapevine to refuse without consent",
                lambda: logs_say("--grant grapevine"),
                within=30,
            )
            refused = until(
                "Grapevine stopped",
                lambda: (lambda s: s if s.get("state") == "stopped" else None)(status("grapevine")),
                within=30,
            )
            seen["without_consent"] = {"state": refused.get("state"), "said": said}
            say(f"6. enabled without consent: grapevine {refused.get('state')}; it said: {said}")

        cli("service", "enable", "grapevine", "--grant", "grapevine", "--graph", "grapevine")
        grant = json.loads((home / "services" / "grapevine.grant.json").read_text())
        seen["grant"] = grant
        say(f"   then with consent: grapevine.grant.json {grant}")
        matrix_dir = home / "services" / "matrix"
        running = until(
            "both services running",
            lambda: all(
                status(s).get("state") == "running"
                for s in ids
                if not (agent_model and s == "choreograph")
            ),
            within=120,
        )
        assert running
        grapevine_health = until(
            "Grapevine ready",
            lambda: (lambda r: r[1] if r[0] == 200 and (r[1] or {}).get("ready") else None)(
                http("GET", f"{url}/services/grapevine/healthz", token=key)
            ),
            within=120,
        )
        homeserver_health = http("GET", f"{url}/services/matrix/_matrix/client/versions", token=key)
        seen["pids"]["matrix"] = status("matrix")["pid"]
        seen["pids"]["grapevine"] = status("grapevine")["pid"]
        seen["pids"]["tuwunel"] = descendants(seen["pids"]["matrix"])
        say(
            f"7. enabled and running: matrix pid {seen['pids']['matrix']} (homeserver "
            f"{seen['pids']['tuwunel']}), grapevine pid {seen['pids']['grapevine']}; "
            f"health through the engine: matrix {homeserver_health[0]}, "
            f"grapevine ready={grapevine_health.get('ready')}"
        )

        # Who the owner is and where a Matrix app connects: from the status route. Only the
        # first-run password is read from owner.json, as the owner's own client would be told.
        chat = matrix_status()[1]
        owner = {
            "user_id": chat["ownerUserId"],
            "password": json.loads((matrix_dir / "owner.json").read_text())["password"],
        }
        client = chat["client"]["url"]
        if client != f"http://127.0.0.1:{client_port}":
            raise RunError(f"the status names {client}, not the client port {client_port}")
        code, login = http(
            "POST",
            f"{client}/_matrix/client/v3/login",
            {
                "type": "m.login.password",
                "identifier": {"type": "m.id.user", "user": owner["user_id"]},
                "password": owner["password"],
            },
        )
        if code != 200:
            raise RunError(f"owner login: {code} {login}")
        access = login["access_token"]
        server = owner["user_id"].split(":", 1)[1]
        agent = f"@{AGENT_LOCALPART}:{server}"
        rooms = http("GET", f"{client}/_matrix/client/v3/joined_rooms", token=access)[1]
        space = room = None
        for room_id in rooms["joined_rooms"]:
            state = http(
                "GET",
                f"{client}/_matrix/client/v3/rooms/{quote(room_id, safe='')}/state",
                token=access,
            )[1]
            for event in state:
                if event["type"] == "m.room.create" and event["content"].get("type") == "m.space":
                    space = room_id
                    children = [e["state_key"] for e in state if e["type"] == "m.space.child"]
                    room = children[0] if children else None
        if not (space and room):
            raise RunError(f"no space with a room among {rooms}")
        if (space, room) != (chat["spaceId"], chat["roomId"]):
            raise RunError(f"the status names {chat['spaceId']}, {chat['roomId']}; found {space}")
        members = http(
            "GET",
            f"{client}/_matrix/client/v3/rooms/{quote(room, safe='')}/joined_members",
            token=access,
        )[1]["joined"]
        say(
            f"8. signed in as {owner['user_id']} at {client}; space {space}, room {room}; "
            f"members {sorted(members)}"
        )

        def ask(text: str, txn: str) -> tuple[str, dict[str, Any]]:
            code, sent = http(
                "PUT",
                f"{client}/_matrix/client/v3/rooms/{quote(room, safe='')}"
                f"/send/m.room.message/{txn}",
                {"msgtype": "m.text", "body": text, "m.mentions": {"user_ids": [agent]}},
                token=access,
            )
            if code != 200:
                raise RunError(f"send: {code} {sent}")
            asked = sent["event_id"]

            def reply() -> dict[str, Any] | None:
                code, thread = http(
                    "GET",
                    f"{client}/_matrix/client/v1/rooms/{quote(room, safe='')}/relations/"
                    f"{quote(asked, safe='')}/m.thread",
                    token=access,
                )
                if code != 200:
                    return None
                return next((e for e in thread["chunk"] if e["sender"] == agent), None)

            try:
                return asked, until(f"the Agent's reply to {asked}", reply, within=90)
            except RunError as error:
                refused = logs_say("was refused")
                raise RunError(f"{error}; Grapevine said: {refused}", refused=refused) from None

        def grapevine_ready() -> None:
            until(
                "Grapevine ready",
                lambda: (lambda r: r[0] == 200 and (r[1] or {}).get("ready"))(
                    http("GET", f"{url}/services/grapevine/healthz", token=key)
                ),
                within=120,
            )

        if agent_model:
            # Refusal 2, at turn time: Sophia Compute not running.
            _, note = ask("Sophia, are you there? (Compute is off)", "ask-no-compute")
            seen["without_compute"] = note["content"]["body"]
            say(f"   Compute off: the Agent said in the thread: {seen['without_compute']!r}")
            cli(
                "service",
                "env",
                "set",
                "GRAPEVINE_COMPUTE_WAIT_SECONDS",
                "--service",
                "grapevine",
                stdin="120\n",
            )
            enable_compute()
            grapevine_ready()
            # Refusal 1, at turn time: the model-backed reply published, but no key set.
            setup("--model", NEEDS_A_KEY, "--no-key-check")
            _, note = ask("Sophia, are you there? (no key)", "ask-no-key")
            seen["without_key"] = note["content"]["body"]
            say(f"   no model key: the Agent said in the thread: {seen['without_key']!r}")
            report, _ = setup("--model", agent_model)
            seen["setup_agent"] = report
            say(f"   local-setup --model {agent_model}: publishes the {report['reply']} reply")

        asked, answer = ask("Sophia, is the fence holding?", "ask-1")
        seen["asked"], seen["reply"] = asked, answer
        say(
            f"9. sent {asked} mentioning {agent}; in its thread, from {answer['sender']}: "
            f"{answer['content']['body']!r}"
        )

        lane = "urn:mnemosyne:local:graph:grapevine:source:matrix"

        def testimony() -> list[str] | None:
            code, body = http(
                "POST",
                f"{url}/o/user:owner/g/grapevine/api/sparql/query",
                {
                    "query": "SELECT ?id WHERE { GRAPH <" + lane + "> { ?s "
                    "<http://mnemosyne.dev/grapevine#eventId> ?id ; "
                    "<http://mnemosyne.dev/grapevine#nativeCursor> ?cursor . "
                    f'FILTER(STRENDS(STR(?cursor), ":event:{asked}")) }} }}'
                },
                token=key,
            )
            return body["rows"] if code == 200 and body.get("rows") else None

        rows = until("the testimony", testimony, within=60)
        seen["testimony_rows"] = len(rows)
        say(f"10. through the door (the owner's key): {len(rows)} source event(s) in {lane}")

        seen["engine_operation_answer"] = logs_say("operation route answered")
        seen["compute_waits"] = logs_say("Sophia Compute is not ready")
        if compute is not None:
            seen["compute_runs"] = logs_say("grapevine.respond", "choreograph")
            say(
                "11. the reply is the published workflow's, through the engine's operation route "
                f"(no stand-in in this run: {seen['engine_operation_answer'] is None})"
            )
        else:
            say(
                "11. NO COMPUTE: the engine's operation route said (stand-in answered): "
                f"{seen['engine_operation_answer']}"
            )

        for victim in ids:
            old = status(victim)
            os.kill(int(old["pid"]), signal.SIGKILL)
            early = None
            if victim == "choreograph":
                # Ask at once, while Compute is down: Grapevine's turn waits for it (503, then
                # 502 while it starts) and is answered once it is back.
                early = ask("Sophia, are you there while Compute restarts?", "ask-during")
            fresh = until(
                f"{victim} restarted",
                lambda v=victim, o=old: (
                    lambda s: (
                        s if s.get("state") == "running" and s.get("pid") != o["pid"] else None
                    )
                )(status(v)),
                within=90,
            )
            if victim == "matrix":
                leftovers = [p for p in seen["pids"]["tuwunel"] if alive(p)]
                if leftovers:
                    raise RunError(f"the old homeserver outlived its service: {leftovers}")
                until(
                    "the homeserver back on the client port",
                    lambda: http("GET", f"{client}/_matrix/client/versions")[0] == 200,
                    within=90,
                )
                seen["pids"]["tuwunel"] = descendants(int(fresh["pid"]))
                seen["status_after_crash"] = until(
                    "the status after the crash",
                    lambda: (lambda r: r[1] if r[0] == 200 else None)(matrix_status()),
                    within=60,
                )
                say(f"   status after the crash: {json.dumps(seen['status_after_crash'])}")
            if early is not None:
                waited = logs_say("Sophia Compute is not ready")
                seen["during_compute_restart"] = {
                    "asked": early[0],
                    "reply": early[1]["content"]["body"],
                    "grapevine_said": waited,
                }
                say(f"   asked while Compute was down ({early[0]}): answered. Grapevine: {waited}")
            until(
                "Grapevine ready again",
                lambda: (lambda r: r[0] == 200 and (r[1] or {}).get("ready"))(
                    http("GET", f"{url}/services/grapevine/healthz", token=key)
                ),
                within=120,
            )
            again, answer = ask(f"Sophia, still there after the {victim} crash?", f"ask-{victim}")
            seen[f"after_{victim}_crash"] = {
                "old_pid": old["pid"],
                "new_pid": fresh["pid"],
                "restarts": fresh.get("restarts"),
                "reply": answer["content"]["body"],
            }
            say(
                f"12. killed {victim} (pid {old['pid']}, SIGKILL); the engine restarted it as pid "
                f"{fresh['pid']} (restarts {fresh.get('restarts')}); asked again ({again}), "
                f"the Agent answered in the thread"
            )
    except Exception:
        if key:
            for service_id in ("matrix", "grapevine"):
                code, body = http("GET", f"{url}/api/services/{service_id}/logs?tail=30", token=key)
                for line in (body or {}).get("lines", [])[-30:] if code == 200 else []:
                    say(f"   {service_id}: {line.get('line', '')[-300:]}")
        raise
    finally:
        engine_tree = [engine.pid, *descendants(engine.pid)] if engine.poll() is None else []
        if engine.poll() is None:
            engine.send_signal(signal.SIGTERM)
            try:
                engine.wait(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(engine.pid, signal.SIGKILL)
                engine.wait(timeout=10)
        log.close()
        seen["engine_exit"] = engine.returncode
        time.sleep(0.5)
        seen["left_running"] = [pid for pid in engine_tree if alive(pid)]
        seen["left_by_path"] = processes_under(workdir)
        seen["all_service_pids"] = {k: sorted(v) for k, v in started.items()}
        say(
            f"13. stopped the engine (SIGTERM, exit {engine.returncode}); of the "
            f"{len(engine_tree)} processes it ran, still alive: {seen['left_running'] or 'none'}; "
            f"processes naming this run's folder: {seen['left_by_path'] or 'none'}"
        )
    on_disk = sorted(
        str(path.relative_to(home))
        for path in (home / "services").rglob("*")
        if path.is_file() and "database" not in path.parts
    )
    seen["on_disk"] = on_disk
    say(f"14. left in the home (the homeserver's database aside): {on_disk}")
    return seen


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--gardend", type=Path, required=True)
    parser.add_argument("--tuwunel", type=Path, required=True)
    parser.add_argument(
        "--compute",
        type=Path,
        help="a release archive's services/choreograph (Sophia Compute); without it a stand-in "
        "answers the Agent's turn",
    )
    parser.add_argument(
        "--engine-token-override",
        action="store_true",
        help="test only: Grapevine uses a minted session-all token instead of its grant",
    )
    parser.add_argument(
        "--agent-model",
        help="with --compute: publish the model-backed reply with this model id (e.g. one of "
        "Compute's mock models), after showing the no-key and no-Compute refusals",
    )
    parser.add_argument("--keep", action="store_true", help="keep the throwaway home")
    args = parser.parse_args()
    workdir = Path(tempfile.mkdtemp(prefix="gv-chat-", dir="/tmp"))
    try:
        seen = run(
            args.gardend,
            args.tuwunel,
            workdir,
            compute=args.compute,
            engine_token_override=args.engine_token_override,
            agent_model=args.agent_model,
        )
    except Exception as error:
        print(f"FAILED: {error!r}; the run's folder is kept: {workdir}")
        return 1
    if not args.keep:
        shutil.rmtree(workdir, ignore_errors=True)
    ok = not seen["left_running"] and not seen["left_by_path"]
    print("OK" if ok else "FAILED: something outlived the engine")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
