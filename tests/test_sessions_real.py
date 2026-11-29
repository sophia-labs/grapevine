"""A chat thread continued through the engine's real door to a real Sophia Compute's sessions.

Gated: ``GRAPEVINE_TEST_GARDEND`` (an engine with the session door and the
``grapevine-sessions`` grant), ``GRAPEVINE_TEST_TUWUNEL``, and
``GRAPEVINE_TEST_COMPUTE_SESSIONS`` (a Sophia Compute service folder with the session routes).
Compute's built-in chat agent answers on its mock model (no key, no network). Grapevine runs
under the engine's supervisor; the owner's Matrix client is plain HTTP on the client port.
"""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

import pytest

from grapevine.garden import term_text

ENGINE = os.environ.get("GRAPEVINE_TEST_GARDEND", "")
TUWUNEL = os.environ.get("GRAPEVINE_TEST_TUWUNEL", "")
COMPUTE = os.environ.get("GRAPEVINE_TEST_COMPUTE_SESSIONS", "")
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
AGENT = "_grapevine_sophia"
DOOR = "/o/user:owner/g/grapevine/agent-sessions"

pytestmark = pytest.mark.skipif(
    not (
        ENGINE
        and Path(ENGINE).is_file()
        and TUWUNEL
        and Path(TUWUNEL).is_file()
        and COMPUTE
        and (Path(COMPUTE) / "service.json").is_file()
    ),
    reason="set GRAPEVINE_TEST_GARDEND, GRAPEVINE_TEST_TUWUNEL and "
    "GRAPEVINE_TEST_COMPUTE_SESSIONS to run session turns through the real door",
)


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


RUN = load("local_chat_run")
http, until = RUN.http, RUN.until


class Home:
    def __init__(self, workdir: Path) -> None:
        self.workdir = workdir
        self.home = workdir / "home"
        services = workdir / "services"
        RUN.lay_out_services(services, Path(TUWUNEL), Path(COMPUTE))
        self.env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(workdir),
            "GARDEN_SERVICES_DIR": str(services),
        }
        self.port = RUN.free_port()
        self.url = f"http://127.0.0.1:{self.port}"
        self.log = open(workdir / "engine.log", "wb")  # noqa: SIM115 (closed in stop)
        self.engine = subprocess.Popen(
            [ENGINE, "serve", "--profile", str(self.home), "--port", str(self.port)],
            env=self.env,
            stdin=subprocess.DEVNULL,
            stdout=self.log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        until(
            "the engine",
            lambda: (
                (self.home / "selfhost-key.json").exists()
                and http("GET", f"{self.url}/health")[0] == 200
            ),
        )
        self.key = json.loads((self.home / "selfhost-key.json").read_text())["key"]

    def cli(self, *args: str, stdin: str | None = None) -> str:
        done = subprocess.run(
            [ENGINE, *args, "--profile", str(self.home)],
            env=self.env,
            input=stdin,
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert done.returncode == 0, f"gardend {' '.join(args)}: {done.stderr}"
        return done.stdout

    def get(self, path: str) -> tuple[int, Any]:
        return http("GET", self.url + path, token=self.key)

    def status(self, service: str) -> dict[str, Any]:
        return self.get(f"/api/services/{service}/status")[1]

    def healthz(self) -> dict[str, Any] | None:
        code, body = self.get("/services/grapevine/healthz")
        return body if code == 200 and isinstance(body, dict) and body.get("ready") else None

    def logs(self, service: str) -> list[str]:
        code, body = self.get(f"/api/services/{service}/logs?tail=200")
        return (
            [line.get("line", "") for line in (body or {}).get("lines", [])] if code == 200 else []
        )

    def stop(self) -> list[int]:
        tree = [self.engine.pid, *RUN.descendants(self.engine.pid)]
        if self.engine.poll() is None:
            self.engine.send_signal(signal.SIGTERM)
            try:
                self.engine.wait(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(self.engine.pid, signal.SIGKILL)
                self.engine.wait(timeout=10)
        self.log.close()
        time.sleep(0.5)
        return [pid for pid in tree if RUN.alive(pid)]


class Client:
    """The owner's Matrix app."""

    def __init__(self, url: str, user_id: str, password: str) -> None:
        self.url = url
        code, login = http(
            "POST",
            f"{url}/_matrix/client/v3/login",
            {
                "type": "m.login.password",
                "identifier": {"type": "m.id.user", "user": user_id},
                "password": password,
            },
        )
        assert code == 200, login
        self.token = login["access_token"]
        self.txn = 0

    def say(self, room: str, text: str, mention: str, thread: str | None = None) -> str:
        self.txn += 1
        content: dict[str, Any] = {
            "msgtype": "m.text",
            "body": text,
            "m.mentions": {"user_ids": [mention]},
        }
        if thread:
            content["m.relates_to"] = {"rel_type": "m.thread", "event_id": thread}
        code, sent = http(
            "PUT",
            f"{self.url}/_matrix/client/v3/rooms/{quote(room, safe='')}"
            f"/send/m.room.message/real-{self.txn}",
            content,
            token=self.token,
        )
        assert code == 200, sent
        return sent["event_id"]

    def thread(self, room: str, root: str) -> list[dict[str, Any]]:
        code, body = http(
            "GET",
            f"{self.url}/_matrix/client/v1/rooms/{quote(room, safe='')}/relations/"
            f"{quote(root, safe='')}/m.thread?limit=100",
            token=self.token,
        )
        return list(reversed(body["chunk"])) if code == 200 else []

    def replies(self, room: str, root: str, sender: str) -> list[dict[str, Any]]:
        return [e for e in self.thread(room, root) if e["sender"] == sender]


def test_a_chat_thread_is_continued_through_the_real_door():
    workdir = Path(tempfile.mkdtemp(prefix="gv-sess-", dir="/tmp"))
    lines: list[str] = []
    say = lines.append
    home = Home(workdir)
    left: list[int] = []
    try:
        setup = subprocess.run(
            [
                sys.executable,
                "-m",
                "grapevine.cli",
                "local-setup",
                "--profile",
                str(home.home),
                "--gardend",
                ENGINE,
            ],
            capture_output=True,
            text=True,
            timeout=180,
            env={**os.environ, "HOME": str(workdir)},
        )
        assert setup.returncode == 0, setup.stderr
        client_port = RUN.free_port()
        home.cli(
            "service",
            "env",
            "set",
            "MATRIX_CLIENT_PORT",
            "--service",
            "matrix",
            stdin=f"{client_port}\n",
        )
        agents = [
            {
                "localpart": AGENT,
                "agentRef": "urn:sophia:agent:sophia",
                "label": "Sophia",
                "builtin": "workspace-chat",
            }
        ]
        home.cli(
            "service",
            "env",
            "set",
            "GRAPEVINE_MATRIX_AGENTS_JSON",
            "--service",
            "matrix",
            stdin=json.dumps(agents) + "\n",
        )
        home.cli(
            "service",
            "env",
            "set",
            "CHOREOGRAPH_WORKSPACE_CHAT_MODEL",
            "--service",
            "choreograph",
            stdin="mock:text\n",
        )
        home.cli("service", "enable", "matrix")
        chat = until(
            "the chat server provisioned",
            lambda: (lambda r: r[1] if r[0] == 200 and r[1].get("provisioned") else None)(
                home.get("/services/matrix/status")
            ),
            within=120,
        )
        home.cli("service", "enable", "choreograph", "--grant", "compute", "--graph", "grapevine")
        until(
            "Sophia Compute healthy",
            lambda: (home.status("choreograph").get("health") or {}).get("ok"),
            within=180,
        )
        home.cli(
            "service",
            "enable",
            "grapevine",
            "--grant",
            "grapevine-sessions",
            "--graph",
            "grapevine",
        )
        until("Grapevine ready", home.healthz, within=120)
        say(
            f"1. matrix, choreograph (compute grant) and grapevine (grapevine-sessions) running; "
            f"grant file {(home.home / 'services' / 'grapevine.grant.json').read_text().strip()}"
        )

        owner = json.loads((home.home / "services" / "matrix" / "owner.json").read_text())
        me = Client(chat["client"]["url"], chat["ownerUserId"], owner["password"])
        room = chat["roomId"]
        agent = f"@{AGENT}:{chat['serverName']}"

        def reply_count(root: str, n: int):
            return lambda: (lambda r: r if len(r) >= n else None)(me.replies(room, root, agent))

        root = me.say(room, "Sophia, what is the fence made of?", agent)
        first = until("the first reply", reply_count(root, 1), within=120)
        health = home.healthz()
        say(
            f"2. asked {root}; the Agent answered in the thread: {first[0]['content']['body']!r}; "
            f"healthz replies={health['replies']} ({health['replies_reason']})"
        )
        assert health["replies"] == "sessions"
        assert first[0]["content"].get("org.sophia.grapevine.command"), "a session turn's message"

        me.say(room, "Sophia, and the gate?", agent, thread=root)
        until("the second reply", reply_count(root, 2), within=120)
        key = f"{room}/{root}"

        def lookup(thread_key: str) -> dict[str, Any]:
            query = urlencode({"threadKey": thread_key, "builtin": "workspace-chat"})
            code, body = home.get(f"{DOOR}/thread?{query}")
            assert code == 200, body
            return body

        found = lookup(key)
        sid = found["sessionId"]
        code, commands = home.get(f"{DOOR}/{quote(sid, safe='')}/commands")
        assert code == 200, commands
        rows = commands.get("commands", [])
        code, session = home.get(f"{DOOR}/{quote(sid, safe='')}")
        opening = json.dumps((session.get("session") or {}).get("result"))
        say(
            f"3. second message in the thread: the door's lookup for {key} gives {sid} "
            f"(state {found['state']}, driver {found['driver']}); its commands list: "
            f"{[(c.get('name'), c.get('state'), c.get('client_id')) for c in rows]}; "
            f"the opening message's result: {opening[:200]}"
        )
        assert found["driver"] == chat["ownerUserId"]
        # The opening message is not a command row (contract 7.1): the list holds the second,
        # and the session's result holds the first's answer.
        assert [c.get("name") for c in rows] == ["prompt"] and rows[0]["state"] == "completed"
        assert (session.get("session") or {}).get("result", {}).get("output")

        other = me.say(room, "Sophia, a new subject: the roof", agent)
        until("the other thread's reply", reply_count(other, 1), within=120)
        other_sid = lookup(f"{room}/{other}")["sessionId"]
        say(f"4. another thread {other}: session {other_sid}")
        assert other_sid != sid

        home.cli("service", "disable", "grapevine")
        until("Grapevine stopped", lambda: home.status("grapevine").get("state") == "stopped")
        home.cli(
            "service",
            "enable",
            "grapevine",
            "--grant",
            "grapevine-sessions",
            "--graph",
            "grapevine",
        )
        until("Grapevine ready again", home.healthz, within=120)
        me.say(room, "Sophia, after the restart?", agent, thread=root)
        third = until("the third reply", reply_count(root, 3), within=120)
        again = lookup(key)["sessionId"]
        say(
            f"5. after Grapevine was stopped and started, a third message in the first thread: "
            f"session {again}; reply {third[-1]['content']['body']!r}"
        )
        assert again == sid

        home.cli("service", "disable", "grapevine")
        until("Grapevine stopped", lambda: home.status("grapevine").get("state") == "stopped")
        home.cli("service", "enable", "grapevine", "--grant", "grapevine", "--graph", "grapevine")
        until("Grapevine ready on the plain grant", home.healthz, within=120)
        plain = me.say(room, "Sophia, on the plain grant?", agent)
        answered = until("the Operation's reply", reply_count(plain, 1), within=120)
        health = home.healthz()
        said = [line for line in home.logs("grapevine") if "replies:" in line]
        say(
            f"6. plain grapevine grant: reply {answered[0]['content']['body']!r}; healthz "
            f"replies={health['replies']} ({health['replies_reason']}); Grapevine logged "
            f"{said[-1] if said else None!r}"
        )
        assert health["replies"] == "operations"
        assert health["replies_reason"] == "Grapevine's grant does not include agent sessions"
        assert "org.sophia.grapevine.command" not in answered[0]["content"]

        code, rows = http(
            "POST",
            f"{home.url}/o/user:owner/g/grapevine/api/sparql/query",
            {
                "query": "SELECT ?s ?t WHERE { GRAPH <urn:mnemosyne:local:graph:grapevine:"
                "projection:session> { ?s a ?t } }"
            },
            token=home.key,
        )
        kinds = (
            sorted({term_text(r.get("t")) for r in (rows or {}).get("rows", [])})
            if code == 200
            else rows
        )
        subjects = len({term_text(r.get("s")) for r in (rows or {}).get("rows", [])})
        say(f"7. records in :projection:session: {code}, {subjects} subjects, types {kinds}")
        assert "http://mnemosyne.dev/agent#Session" in kinds, "the session is on record"
    except Exception:
        for service in ("grapevine", "choreograph"):
            for line in home.logs(service)[-25:]:
                say(f"   {service}: {line[-300:]}")
        raise
    finally:
        left = home.stop()
        say(
            f"8. engine stopped; still alive: {left or 'none'}; "
            f"naming the folder: {RUN.processes_under(workdir) or 'none'}"
        )
        print("\n".join(lines))
        shutil.rmtree(workdir, ignore_errors=True)
    assert left == []
