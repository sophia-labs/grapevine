"""First-run provisioning and the ``matrix`` service: unit tests, and the service process
against a real Tuwunel when ``GRAPEVINE_TEST_TUWUNEL`` names one."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import stat
import subprocess
import sys
import tomllib
from pathlib import Path

import aiohttp
import pytest

from grapevine.config import Config
from grapevine.ledger import EventLedger
from grapevine.matrix_provision import (
    MatrixSecrets,
    env_file_text,
    load_or_create_secrets,
    render_homeserver_config,
    write_owner_only,
)
from grapevine.matrix_service import read_env_file, server_name_for
from grapevine.service import GrapevineService

BINARY = os.environ.get("GRAPEVINE_TEST_TUWUNEL", "")
SECRET = "s" * 32  # what the engine gives a service at start, to mark its own requests


def mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def test_secrets_are_owner_only_and_made_once(tmp_path):
    path = tmp_path / "matrix" / "secrets.json"
    first = load_or_create_secrets(path)
    assert mode(path) == 0o600 and mode(path.parent) == 0o700
    assert load_or_create_secrets(path) == first
    assert (
        len({first.as_token, first.hs_token, first.registration_token, first.owner_password}) == 4
    )


def test_the_homeserver_config_keeps_everything_on_the_machine(tmp_path):
    secrets = MatrixSecrets.generate()
    text = render_homeserver_config(
        server_name="sophia.localhost",
        database_path=tmp_path / "db",
        port=47100,
        client_port=8008,
        appservice_url=f"unix://{tmp_path}/appservice.sock",
        secrets=secrets,
    )
    config = tomllib.loads(text)["global"]
    assert config["server_name"] == "sophia.localhost"
    assert config["http"]["listen"] == {"address": ["127.0.0.1"], "port": [47100, 8008]}
    assert config["federation"]["enable"] is False
    assert config["federation"]["keys"]["trusted_servers"] == []
    assert config["media"]["url_preview"]["domain_contains_allowlist"] == []
    assert config["telemetry"]["sentry"]["enable"] is False
    assert config["registration"] == {
        "enable": True,
        "token": secrets.registration_token,
        "displayname_suffix": "",
    }
    service = config["appservice"]["grapevine"]
    assert service["url"].startswith("unix://") and service["sender_localpart"] == "_grapevine"
    assert service["as_token"] == secrets.as_token and service["hs_token"] == secrets.hs_token
    assert service["users"] == [{"exclusive": True, "regex": "^@_grapevine_.*:sophia[.]localhost$"}]


def test_the_server_name_is_fixed_at_the_first_start(tmp_path):
    assert server_name_for(tmp_path, None) == "sophia.localhost"
    assert server_name_for(tmp_path, "sophia.localhost") == "sophia.localhost"
    with pytest.raises(RuntimeError, match="cannot change"):
        server_name_for(tmp_path, "chat.example.org")


def test_env_files_round_trip_and_refuse_newlines(tmp_path):
    path = tmp_path / "grapevine.env"
    write_owner_only(path, env_file_text({"A": "1", "B": '[{"x":"y=z"}]'}))
    assert read_env_file(path) == {"A": "1", "B": '[{"x":"y=z"}]'}
    with pytest.raises(ValueError, match="one line"):
        env_file_text({"A": "two\nlines"})


def test_grapevine_reads_the_matrix_service_settings_from_the_home(tmp_path):
    home = tmp_path / "services"
    write_owner_only(
        home / "matrix" / "grapevine.env",
        env_file_text(
            {
                "MATRIX_HOMESERVER_URL": "http://127.0.0.1:47100",
                "MATRIX_SERVER_NAME": "sophia.localhost",
                "MATRIX_AS_TOKEN": "a" * 40,
                "MATRIX_HS_TOKEN": "h" * 40,
                "GRAPEVINE_MATRIX_ROOMS_JSON": '[{"id":"general","roomId":"!abc"}]',
                "GRAPEVINE_MATRIX_APPSERVICE_SOCKET": str(home / "matrix" / "appservice.sock"),
            }
        ),
    )
    config = Config.from_env(
        {
            "GRAPEVINE_MODE": "local",
            "GRAPEVINE_BACKEND": "matrix",
            "DATA_DIR": str(home / "grapevine"),
            "GRAPEVINE_PUBLISH_ENABLED": "false",
        }
    )
    assert config.matrix is not None
    assert config.matrix.homeserver == "http://127.0.0.1:47100"
    assert config.matrix.appservice_socket.endswith("appservice.sock")
    assert config.message_targets[0].channel == "!abc"


def test_the_service_manifests_are_what_the_engine_reads():
    root = Path(__file__).resolve().parents[1] / "services"
    matrix = json.loads((root / "matrix" / "service.json").read_text())
    grapevine = json.loads((root / "grapevine" / "service.json").read_text())
    assert matrix["serviceId"] == "matrix" and matrix["args"] == ["matrix-serve"]
    assert matrix["autostart"] is False and matrix["memberAccess"] == "none"
    assert matrix["healthPath"] == "/_matrix/client/versions"
    assert {e["name"] for e in matrix["env"]} == {"TUWUNEL_BIN", "MATRIX_CLIENT_PORT"}
    assert grapevine["serviceId"] == "grapevine" and grapevine["autostart"] is False
    assert grapevine["requestsGrant"] == "grapevine" and "requestsGrant" not in matrix
    assert grapevine["after"] == ["matrix"] and "after" not in matrix
    assert grapevine["requires"] == matrix["requires"] == {"commands": ["python3"]}
    assert {e["name"]: e["value"] for e in grapevine["env"]} == {
        "GRAPEVINE_MODE": "local",
        "GRAPEVINE_BACKEND": "matrix",
    }
    for manifest in (matrix, grapevine):
        text = json.dumps(manifest)
        assert "TOKEN" not in text and "PASSWORD" not in text, "no secret in a manifest"


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.mark.skipif(
    not (BINARY and Path(BINARY).is_file()),
    reason="set GRAPEVINE_TEST_TUWUNEL to run the matrix service against a real homeserver",
)
@pytest.mark.parametrize("depth", ["short", "deep"])
async def test_the_matrix_service_provisions_a_real_homeserver_and_grapevine_answers(
    tmp_path, depth
):
    # "deep": a home whose in-folder socket path would be over 108 bytes.
    base = tmp_path if depth == "short" else tmp_path / ("d" * 120)
    services = base / "services"
    matrix_dir, grapevine_dir = services / "matrix", services / "grapevine"
    port, client_port = free_port(), free_port()
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(tmp_path),
        "DATA_DIR": str(matrix_dir),
        "PORT": str(port),
        "MATRIX_CLIENT_PORT": str(client_port),
        "GARDEN_SERVICE_HOST": "127.0.0.1",
        "TUWUNEL_BIN": BINARY,
        "MNEMOSYNE_INTERNAL_SERVICE_SECRET": SECRET,
    }
    log = open(tmp_path / "matrix-serve.log", "wb")  # noqa: SIM115, ASYNC230 (test set-up)
    process = subprocess.Popen(  # noqa: ASYNC220 (the service under test)
        [sys.executable, "-m", "grapevine.cli", "matrix-serve"],
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    try:
        for _ in range(600):
            if (matrix_dir / "provisioned.json").exists():  # noqa: ASYNC240
                break
            assert process.poll() is None, (tmp_path / "matrix-serve.log").read_text()[-3000:]
            await asyncio.sleep(0.1)
        else:
            raise AssertionError("not provisioned within a minute")
        for name in ("secrets.json", "tuwunel.toml", "grapevine.env", "owner.json", "server_name"):
            assert mode(matrix_dir / name) == 0o600, name
        assert mode(matrix_dir) == 0o700
        owner = json.loads((matrix_dir / "owner.json").read_text())  # noqa: ASYNC240

        # The front on the engine's PORT: the status for the engine (its secret), the rest
        # passed to the homeserver.
        async with aiohttp.ClientSession() as session:
            front = f"http://127.0.0.1:{port}"
            async with session.get(f"{front}/status") as response:
                assert response.status == 403, "not without the engine's secret"
            async with session.get(
                f"{front}/status", headers={"X-Internal-Service": SECRET}
            ) as response:
                assert response.status == 200
                status = await response.json()
            async with session.get(f"{front}/_matrix/client/versions") as response:
                assert response.status == 200 and "versions" in await response.json()
        assert status["provisioned"] is True and status["ownerUserId"] == owner["user_id"]
        assert status["roomId"].startswith("!") and status["spaceId"].startswith("!")
        assert status["client"] == {
            "address": "127.0.0.1",
            "port": client_port,
            "url": f"http://127.0.0.1:{client_port}",
            "stable": True,
        }
        assert status["federationOff"] is True and status["homeserver"]["up"] is True
        assert status["homeserver"]["name"] == "tuwunel" and status["homeserver"]["version"]
        text = json.dumps(status)
        secrets = json.loads((matrix_dir / "secrets.json").read_text())  # noqa: ASYNC240
        for secret in [owner["password"], *secrets.values()]:
            assert str(secret) not in text, "nothing secret in the status"

        config = Config.from_env(
            {
                "GRAPEVINE_MODE": "local",
                "GRAPEVINE_BACKEND": "matrix",
                "DATA_DIR": str(grapevine_dir),
                "PORT": str(free_port()),
                "GRAPEVINE_PUBLISH_ENABLED": "false",
            }
        )
        from test_matrix_real import StandInGarden

        service = GrapevineService(config)
        garden = StandInGarden()
        service.garden = garden
        stop = asyncio.Event()
        task = asyncio.create_task(service.run(stop))
        for _ in range(300):
            if task.done():
                task.result()
            if service.health.ready:
                break
            await asyncio.sleep(0.1)
        assert service.health.ready

        # The owner signs in with the first-run password, on the stable client port.
        client_url = f"http://127.0.0.1:{client_port}"
        async with aiohttp.ClientSession() as session:
            async with session.post(
                f"{client_url}/_matrix/client/v3/login",
                json={
                    "type": "m.login.password",
                    "identifier": {"type": "m.id.user", "user": owner["user_id"]},
                    "password": owner["password"],
                },
            ) as response:
                assert response.status == 200, await response.text()
                token = (await response.json())["access_token"]
            room = config.message_targets[0].channel
            from urllib.parse import quote

            agent = f"@_grapevine_sophia:{config.matrix.server_name}"
            async with session.put(
                f"{client_url}/_matrix/client/v3/rooms/{quote(room, safe='')}"
                "/send/m.room.message/t1",
                headers={"authorization": f"Bearer {token}"},
                json={"msgtype": "m.text", "body": "hello", "m.mentions": {"user_ids": [agent]}},
            ) as response:
                assert response.status == 200
                asked = (await response.json())["event_id"]
            for _ in range(300):
                if garden.invocations:
                    break
                await asyncio.sleep(0.1)
        await asyncio.sleep(1)
        stop.set()
        await asyncio.wait_for(task, timeout=15)
        assert len(garden.invocations) == 1
        assert garden.invocations[0]["replyPolicy"]["replyToMessageId"] == asked
        ledger = EventLedger(grapevine_dir / "grapevine.sqlite")
        try:
            assert asked in [e.payload["event"]["event_id"] for e in ledger.events()]
        finally:
            ledger.close()
    finally:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        status = await asyncio.to_thread(process.wait, 30)
        log.close()
    assert status == 0, (tmp_path / "matrix-serve.log").read_text()[-3000:]


def test_a_home_too_deep_for_a_unix_socket_gets_a_short_owner_only_socket(tmp_path):
    from grapevine.matrix_service import prepare

    deep = tmp_path / ("d" * 120) / "services" / "matrix"
    assert len(str(deep / "appservice.sock").encode()) > 108
    fake_binary = tmp_path / "tuwunel"
    fake_binary.write_text("")
    env = {"DATA_DIR": str(deep), "PORT": "1", "TUWUNEL_BIN": str(fake_binary)}
    first = prepare(env).socket_path
    assert len(str(first).encode()) <= 100
    assert mode(first.parent) == 0o700 and first.parent.stat().st_uid == os.getuid()
    assert prepare(env).socket_path == first, "the same home keeps its socket"
    other = prepare({**env, "DATA_DIR": str(tmp_path / ("e" * 120))}).socket_path
    assert other != first and other.parent == first.parent
    toml = tomllib.loads((deep / "tuwunel.toml").read_text())
    assert toml["global"]["appservice"]["grapevine"]["url"] == f"unix://{first}"
    short = prepare({**env, "DATA_DIR": str(tmp_path / "m")}).socket_path
    assert short == tmp_path / "m" / "appservice.sock"


def test_what_only_the_owner_can_fix_is_one_plain_line_and_a_clean_exit(tmp_path):
    done = subprocess.run(
        [sys.executable, "-m", "grapevine.cli", "matrix-serve"],
        env={
            "PATH": os.environ["PATH"],
            "HOME": str(tmp_path),
            "DATA_DIR": str(tmp_path / "matrix"),
            "PORT": str(free_port()),
            "TUWUNEL_BIN": str(tmp_path / "missing"),
        },
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, "a clean exit: the engine does not restart it"
    assert "Traceback" not in done.stderr
    lines = [line for line in done.stderr.splitlines() if line.strip()]
    assert lines == [
        "matrix: the chat server's program (bin/tuwunel in the matrix service's folder) is "
        "missing. Reinstall the matrix service, then start it again."
    ]


def test_the_homeserver_runs_in_the_service_process_group(tmp_path):
    """The engine ends a service's whole process group; the homeserver must be in it, or a crash
    of the matrix service would leave it running (holding its ports and database)."""
    from grapevine.matrix_service import prepare, start_homeserver

    fake = tmp_path / "tuwunel"
    fake.write_text("#!/bin/sh\nexec sleep 30\n")
    fake.chmod(0o700)
    prepared = prepare({"DATA_DIR": str(tmp_path / "m"), "PORT": "1", "TUWUNEL_BIN": str(fake)})
    child = start_homeserver(prepared)
    try:
        assert os.getpgid(child.pid) == os.getpgid(0)
    finally:
        child.terminate()
        child.wait(timeout=10)


def test_grapevine_is_pointed_at_the_stable_client_port(tmp_path):
    from grapevine.matrix_service import grapevine_homeserver_url, prepare

    fake = tmp_path / "tuwunel"
    fake.write_text("")
    client = free_port()
    env = {"DATA_DIR": str(tmp_path / "m"), "PORT": "47001", "TUWUNEL_BIN": str(fake)}
    alone = prepare(env)
    assert alone.homeserver_port not in (0, 47001), "the homeserver has its own private port"
    assert grapevine_homeserver_url(alone) == f"http://127.0.0.1:{alone.homeserver_port}"
    env["MATRIX_CLIENT_PORT"] = str(client)
    assert grapevine_homeserver_url(prepare(env)) == f"http://127.0.0.1:{client}"


def test_a_busy_client_port_is_refused_plainly(tmp_path):
    from grapevine.matrix_service import prepare

    fake = tmp_path / "tuwunel"
    fake.write_text("")
    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        port = busy.getsockname()[1]
        with pytest.raises(RuntimeError, match=f"client port {port} is in use"):
            prepare(
                {
                    "DATA_DIR": str(tmp_path / "m"),
                    "PORT": "1",
                    "TUWUNEL_BIN": str(fake),
                    "MATRIX_CLIENT_PORT": str(port),
                }
            )


async def test_grapevine_waits_for_the_matrix_service_instead_of_crashing(tmp_path):
    from aiohttp import web

    from grapevine.matrix_service import wait_for_matrix

    data_dir = tmp_path / "services" / "grapevine"
    env = {"DATA_DIR": str(data_dir)}
    assert await wait_for_matrix(env, within=0.3, poll=0.05) is False

    async def versions(_request):
        return web.json_response({"versions": []})

    app = web.Application()
    app.router.add_get("/_matrix/client/versions", versions)
    runner = web.AppRunner(app)
    await runner.setup()
    port = free_port()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    try:

        async def provision_later() -> None:
            await asyncio.sleep(0.3)
            write_owner_only(
                tmp_path / "services" / "matrix" / "grapevine.env",
                env_file_text({"MATRIX_HOMESERVER_URL": f"http://127.0.0.1:{port}"}),
            )

        later = asyncio.create_task(provision_later())
        assert await wait_for_matrix(env, within=10, poll=0.05) is True
        await later
    finally:
        await runner.cleanup()


def test_a_local_service_keeps_its_folder_and_files_owner_only(tmp_path):
    from grapevine.config import keep_owner_only

    data_dir = tmp_path / "grapevine"
    data_dir.mkdir(mode=0o755)
    os.chmod(data_dir, 0o755)
    (data_dir / "grapevine.sqlite").write_text("")
    os.chmod(data_dir / "grapevine.sqlite", 0o644)
    previous = os.umask(0o022)
    try:
        keep_owner_only({"DATA_DIR": str(data_dir)})
        assert mode(data_dir) == 0o700 and mode(data_dir / "grapevine.sqlite") == 0o600
        (data_dir / "new").write_text("")
        assert mode(data_dir / "new") == 0o600
    finally:
        os.umask(previous)


def test_the_status_says_what_a_first_run_needs_and_nothing_secret(tmp_path):
    from grapevine.matrix_service import prepare, status_payload

    fake = tmp_path / "tuwunel"
    fake.write_text("")
    data_dir = tmp_path / "m"
    prepared = prepare({"DATA_DIR": str(data_dir), "PORT": "47001", "TUWUNEL_BIN": str(fake)})
    before = status_payload(prepared, version="tuwunel 2.1.0", up=False)
    assert before["provisioned"] is False and before["ownerUserId"] is None
    assert before["roomId"] is None and before["spaceId"] is None
    assert before["serverName"] == "sophia.localhost" and before["federationOff"] is True
    assert before["client"]["stable"] is False
    assert before["homeserver"] == {"name": "tuwunel", "version": "2.1.0", "up": False}
    # A home provisioned before the marker carried the owner: the user id from owner.json.
    write_owner_only(
        data_dir / "owner.json",
        json.dumps({"user_id": "@owner:sophia.localhost", "password": "p" * 24}),
    )
    write_owner_only(
        data_dir / "provisioned.json",
        json.dumps({"space_id": "!s", "room_id": "!r", "server": "sophia.localhost"}),
    )
    after = status_payload(prepared, version="tuwunel 2.1.0", up=True)
    assert after["provisioned"] is True and after["ownerUserId"] == "@owner:sophia.localhost"
    assert (after["spaceId"], after["roomId"]) == ("!s", "!r")
    text = json.dumps(after)
    held = json.loads((data_dir / "secrets.json").read_text())
    assert "p" * 24 not in text and not any(str(v) in text for v in held.values())
