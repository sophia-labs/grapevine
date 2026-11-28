"""``grapevine matrix-serve``: the engine's ``matrix`` service process.

The engine starts it with ``DATA_DIR`` (this service's folder in the home) and ``PORT`` (the
loopback port the homeserver must listen on). It:

1. keeps the secrets (``secrets.json``) and the server name (``server_name``) in ``DATA_DIR``,
   made once and owner-only;
2. writes the homeserver's config (``tuwunel.toml``, owner-only) for this start's port, with
   Grapevine registered as the application service at a Unix socket in ``DATA_DIR``
   (``appservice.sock``), so Grapevine needs no port the homeserver must know;
3. starts the homeserver (``TUWUNEL_BIN``) as its child, in the process group the engine gave
   this service (so the engine's stop, and its clean-up after a crash, end the homeserver too),
   and waits for it;
4. provisions once (``provisioned.json`` marks it): the owner, the space and room, the Agents;
   and writes ``grapevine.env`` (Grapevine's Matrix settings) and ``owner.json`` (the owner's
   user id and first-run password), both owner-only;
5. supervises the homeserver: SIGTERM or SIGINT stop it; its exit is ours (a crash of the
   homeserver is a crash of this service, which the engine restarts).

The engine's ``PORT`` (what it proxies as ``/services/matrix/…`` and health-checks) is this
process's own small front, not the homeserver's: ``GET /status`` answers what a first-run verb
needs to know (nothing secret, and only to the engine), and every other path is passed to the
homeserver, which listens on a private loopback port of its own and on the stable client port.

Grapevine reaches the homeserver at the stable client port (``MATRIX_CLIENT_PORT``) when there
is one, so a restart of this service, which gets new private ports, does not move it.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import signal
import socket
import stat
import subprocess
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web

from .matrix_provision import (
    MatrixSecrets,
    Provisioned,
    env_file_text,
    grapevine_settings,
    load_or_create_secrets,
    provision,
    render_homeserver_config,
    write_owner_only,
)

DEFAULT_SERVER_NAME = "sophia.localhost"
DEFAULT_AGENTS = [
    {"localpart": "_grapevine_sophia", "agentRef": "urn:sophia:agent:sophia", "label": "Sophia"}
]


def server_name_for(data_dir: Path, requested: str | None) -> str:
    """The home's Matrix server name, fixed at the first start: every user and room id embeds
    it, so it can never change afterwards."""
    path = data_dir / "server_name"
    if path.exists():
        fixed = path.read_text(encoding="utf-8").strip()
        if requested and requested != fixed:
            raise RuntimeError(
                f"this home's Matrix server name is {fixed!r} and cannot change to {requested!r}"
            )
        return fixed
    chosen = requested or DEFAULT_SERVER_NAME
    write_owner_only(path, chosen + "\n")
    return chosen


async def wait_until_up(url: str, process: subprocess.Popen, *, within: float = 60.0) -> None:
    deadline = asyncio.get_running_loop().time() + within
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3)) as session:
        while True:
            if process.poll() is not None:
                raise RuntimeError(f"the homeserver exited during start ({process.returncode})")
            try:
                async with session.get(f"{url}/_matrix/client/versions") as response:
                    if response.status == 200:
                        return
            except (aiohttp.ClientError, TimeoutError, OSError):
                pass
            if asyncio.get_running_loop().time() > deadline:
                raise RuntimeError("the homeserver did not answer within a minute")
            await asyncio.sleep(0.25)


@dataclass(frozen=True)
class _Prepared:
    data_dir: Path
    port: int
    secrets: MatrixSecrets
    server_name: str
    socket_path: Path
    config: Path
    binary: Path
    client_port: int | None = None
    # The homeserver's own private port; ``port`` (the engine's) is this process's front.
    homeserver_port: int = 0


SOCKET_PATH_LIMIT = 100  # a Unix socket path is at most 104 (macOS) to 108 (Linux) bytes


class NeedsTheOwner(RuntimeError):
    """A setting or file only the owner can fix: say it in one line and stop, so the engine does
    not restart the service into the same failure."""


def appservice_socket_path(data_dir: Path, env: Mapping[str, str]) -> Path:
    """Where the homeserver reaches Grapevine: a Unix socket, owner-only either way.

    In the matrix service's folder when that path fits a Unix socket address; for a home too
    deep for that, in a short owner-only folder of this user, named by a hash of the folder:
    ``$XDG_RUNTIME_DIR/sophia-grapevine/`` (owner-only by definition) or else
    ``<temp>/sophia-grapevine-<uid>/``, made 0700 and refused if another user owns it or it is a
    link. A loopback port instead would let any local user reach the endpoint (the hs_token
    still guards it); a socket in an owner-only folder keeps the file system's guard too."""
    in_home = data_dir / "appservice.sock"
    if len(str(in_home).encode()) <= SOCKET_PATH_LIMIT:
        return in_home
    name = hashlib.sha256(str(data_dir).encode()).hexdigest()[:16] + ".sock"
    runtime = env.get("XDG_RUNTIME_DIR", "")
    if runtime and Path(runtime).is_dir() and os.stat(runtime).st_uid == os.getuid():
        folder = Path(runtime) / "sophia-grapevine"
    else:
        folder = Path(tempfile.gettempdir()) / f"sophia-grapevine-{os.getuid()}"
    try:
        folder.mkdir(mode=0o700, exist_ok=True)
        status = os.lstat(folder)
    except OSError as error:
        raise NeedsTheOwner(
            f"cannot make the folder for the chat socket ({folder}): {error}"
        ) from None
    if stat.S_ISLNK(status.st_mode) or not stat.S_ISDIR(status.st_mode):
        raise NeedsTheOwner(f"{folder} is not a plain folder; remove it so chat can use it")
    if status.st_uid != os.getuid():
        raise NeedsTheOwner(f"{folder} belongs to another user; remove it so chat can use it")
    os.chmod(folder, 0o700)
    path = folder / name
    if len(str(path).encode()) > SOCKET_PATH_LIMIT:
        raise NeedsTheOwner(
            "the Sophia home's path is too long for the chat socket, and so is this computer's "
            "temporary folder; use a shorter Sophia home"
        )
    return path


def prepare(env: Mapping[str, str]) -> _Prepared:
    """Secrets, server name and this start's homeserver config, all owner-only in DATA_DIR."""
    data_dir = Path(env["DATA_DIR"]).resolve()
    port = int(env["PORT"])
    if env.get("GARDEN_SERVICE_HOST", "127.0.0.1") != "127.0.0.1":
        raise RuntimeError("the local homeserver listens on 127.0.0.1 only")
    binary = Path(env.get("TUWUNEL_BIN", "bin/tuwunel")).resolve()
    if not binary.is_file():
        # The engine's `requires.commands` checks programs on PATH; this one is a file in the
        # service's own folder, so the service checks it, in the same plain words.
        raise NeedsTheOwner(
            "the chat server's program (bin/tuwunel in the matrix service's folder) is missing. "
            "Reinstall the matrix service, then start it again."
        )
    data_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(data_dir, 0o700)
    secrets = load_or_create_secrets(data_dir / "secrets.json")
    server_name = server_name_for(data_dir, env.get("MATRIX_SERVER_NAME"))
    socket_path = appservice_socket_path(data_dir, env)
    client_port = int(env["MATRIX_CLIENT_PORT"]) if env.get("MATRIX_CLIENT_PORT") else None
    if client_port == port:
        raise RuntimeError("MATRIX_CLIENT_PORT must differ from the engine's PORT for this service")
    if client_port is not None and not port_is_free(client_port):
        raise NeedsTheOwner(
            f"the chat client port {client_port} is in use on this computer; set another with "
            "`gardend service env set MATRIX_CLIENT_PORT --service matrix`"
        )
    homeserver_port = free_port(avoid={port, client_port})
    config = data_dir / "tuwunel.toml"
    write_owner_only(
        config,
        render_homeserver_config(
            server_name=server_name,
            database_path=data_dir / "database",
            port=homeserver_port,
            client_port=client_port,
            appservice_url=f"unix://{socket_path}",
            secrets=secrets,
        ),
    )
    return _Prepared(
        data_dir,
        port,
        secrets,
        server_name,
        socket_path,
        config,
        binary,
        client_port,
        homeserver_port,
    )


def start_homeserver(prepared: _Prepared) -> subprocess.Popen:
    """The homeserver as this user, with a minimal environment, in this process's group: the
    engine ends a service's whole group, so the homeserver never outlives this service."""
    return subprocess.Popen(
        [str(prepared.binary), "-c", str(prepared.config)],
        env={"PATH": "/usr/bin:/bin", "HOME": str(prepared.data_dir)},
        stdin=subprocess.DEVNULL,
    )


def free_port(avoid: set[int | None]) -> int:
    """A free loopback port for the homeserver's private listener, none of ``avoid``."""
    while True:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        if port not in avoid:
            return port


def port_is_free(port: int) -> bool:
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def grapevine_homeserver_url(prepared: _Prepared) -> str:
    """Where Grapevine reaches the homeserver: the stable client port when there is one, else
    the homeserver's private port (never the front)."""
    port = prepared.client_port or prepared.homeserver_port
    return f"http://127.0.0.1:{port}"


def record_first_run(prepared: _Prepared, done: Provisioned, agents: list, url: str) -> None:
    settings = grapevine_settings(
        homeserver=url,
        server_name=prepared.server_name,
        secrets=prepared.secrets,
        room_id=done.room_id,
        agents=agents,
    )
    settings["GRAPEVINE_MATRIX_APPSERVICE_SOCKET"] = str(prepared.socket_path)
    data_dir = prepared.data_dir
    write_owner_only(data_dir / "grapevine.env", env_file_text(settings))
    owner = {"user_id": done.owner_user_id, "password": prepared.secrets.owner_password}
    write_owner_only(data_dir / "owner.json", json.dumps(owner, indent=2) + "\n")
    marker = {
        "space_id": done.space_id,
        "room_id": done.room_id,
        "server": prepared.server_name,
        "owner_user_id": done.owner_user_id,
    }
    write_owner_only(data_dir / "provisioned.json", json.dumps(marker, indent=2) + "\n")


def refresh_address(prepared: _Prepared, url: str) -> None:
    """The ports can change between starts: keep Grapevine's homeserver address current."""
    path = prepared.data_dir / "grapevine.env"
    if path.exists():
        values = read_env_file(path)
        values["MATRIX_HOMESERVER_URL"] = url
        values["GRAPEVINE_MATRIX_APPSERVICE_SOCKET"] = str(prepared.socket_path)
        write_owner_only(path, env_file_text(values))


STATUS_SCHEMA = "sophia.grapevine.matrix-status.v1"
HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
}


def homeserver_version(binary: Path) -> str | None:
    """The homeserver program's own version line (``tuwunel 2.1.0``), or None."""
    try:
        done = subprocess.run(
            [str(binary), "--version"],
            env={"PATH": "/usr/bin:/bin"},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    line = done.stdout.strip().splitlines()[0] if done.stdout.strip() else ""
    return line or None


def federation_off(config: Path) -> bool:
    """Whether the homeserver config this start wrote has federation off (read back, not
    assumed)."""
    import tomllib

    try:
        settings = tomllib.loads(config.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return settings.get("global", {}).get("federation", {}).get("enable") is False


def status_payload(prepared: _Prepared, *, version: str | None, up: bool) -> dict[str, Any]:
    """What the matrix service says about itself: nothing secret (no password, no token, no
    path), the same before and after the first run, with the ids once they exist."""
    marker: dict[str, Any] = {}
    path = prepared.data_dir / "provisioned.json"
    if path.is_file():
        try:
            marker = json.loads(path.read_text(encoding="utf-8"))
        except ValueError:
            marker = {}
    owner = marker.get("owner_user_id")
    if marker and not owner:
        # A home provisioned before the marker carried it: the user id from owner.json, whose
        # password is never read into the answer.
        try:
            owner = json.loads((prepared.data_dir / "owner.json").read_text()).get("user_id")
        except (OSError, ValueError):
            owner = None
    port = prepared.client_port or prepared.homeserver_port
    name, _, number = (version or "").partition(" ")
    return {
        "schema": STATUS_SCHEMA,
        "serverName": prepared.server_name,
        "provisioned": bool(marker),
        "ownerUserId": owner if marker else None,
        "spaceId": marker.get("space_id"),
        "roomId": marker.get("room_id"),
        "client": {
            "address": "127.0.0.1",
            "port": port,
            "url": f"http://127.0.0.1:{port}",
            # False: no MATRIX_CLIENT_PORT, so the port is this start's and moves on a restart.
            "stable": prepared.client_port is not None,
        },
        "federationOff": federation_off(prepared.config),
        "homeserver": {"name": name or None, "version": number or None, "up": up},
    }


def front_app(prepared: _Prepared, env: Mapping[str, str], version: str | None) -> web.Application:
    """The engine's PORT: ``GET /status`` for the engine, and every other path passed to the
    homeserver. The engine reaches a service only for a caller who holds ``services.manage``
    (``memberAccess`` is ``none``) and marks each request with this start's internal secret,
    which ``/status`` requires, so another local user cannot read it off the loopback port."""
    secret = env.get("MNEMOSYNE_INTERNAL_SERVICE_SECRET", "")
    upstream = f"http://127.0.0.1:{prepared.homeserver_port}"
    app = web.Application(client_max_size=64 * 1024 * 1024)

    async def startup(app: web.Application) -> None:
        app["client"] = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=5), auto_decompress=False
        )

    async def cleanup(app: web.Application) -> None:
        await app["client"].close()

    async def homeserver_up() -> bool:
        try:
            async with app["client"].get(
                f"{upstream}/_matrix/client/versions", timeout=aiohttp.ClientTimeout(total=3)
            ) as response:
                return response.status == 200
        except (aiohttp.ClientError, TimeoutError, OSError):
            return False

    async def status(request: web.Request) -> web.Response:
        given = request.headers.get("X-Internal-Service", "")
        if secret and not hmac.compare_digest(given.encode(), secret.encode()):
            return web.json_response({"error": "only through the engine"}, status=403)
        payload = await asyncio.to_thread(
            status_payload, prepared, version=version, up=await homeserver_up()
        )
        return web.json_response(payload, headers={"cache-control": "no-store"})

    async def passthrough(request: web.Request) -> web.StreamResponse:
        headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP_BY_HOP}
        body = await request.read()
        try:
            async with app["client"].request(
                request.method,
                upstream + request.rel_url.path_qs,
                headers=headers,
                data=body or None,
                allow_redirects=False,
            ) as answer:
                response = web.StreamResponse(
                    status=answer.status,
                    headers={
                        k: v for k, v in answer.headers.items() if k.lower() not in HOP_BY_HOP
                    },
                )
                await response.prepare(request)
                async for chunk in answer.content.iter_chunked(64 * 1024):
                    await response.write(chunk)
                await response.write_eof()
                return response
        except (aiohttp.ClientError, OSError):
            return web.json_response(
                {"errcode": "M_UNKNOWN", "error": "the chat server is not answering"},
                status=502,
            )

    app.on_startup.append(startup)
    app.on_cleanup.append(cleanup)
    app.router.add_get("/status", status)
    app.router.add_route("*", "/{tail:.*}", passthrough)
    return app


async def serve(env: Mapping[str, str]) -> int:
    prepared = await asyncio.to_thread(prepare, env)
    version = await asyncio.to_thread(homeserver_version, prepared.binary)
    # The front first: the engine can ask for the status while the homeserver starts and the
    # first run provisions.
    front = web.AppRunner(front_app(prepared, env, version), access_log=None)
    await front.setup()
    await web.TCPSite(front, "127.0.0.1", prepared.port).start()
    try:
        return await _run_homeserver(prepared, env)
    finally:
        await front.cleanup()


async def _run_homeserver(prepared: _Prepared, env: Mapping[str, str]) -> int:
    process = await asyncio.to_thread(start_homeserver, prepared)
    loop = asyncio.get_running_loop()
    stopping = asyncio.Event()

    def stop() -> None:
        stopping.set()
        if process.poll() is None:
            process.terminate()

    for value in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(value, stop)
    try:
        url = f"http://127.0.0.1:{prepared.homeserver_port}"
        await wait_until_up(url, process)
        address = grapevine_homeserver_url(prepared)
        provisioned = (prepared.data_dir / "provisioned.json").exists()  # noqa: ASYNC240
        if not provisioned and not stopping.is_set():
            agents = json.loads(env.get("GRAPEVINE_MATRIX_AGENTS_JSON", json.dumps(DEFAULT_AGENTS)))
            done = await provision(
                url,
                server_name=prepared.server_name,
                secrets=prepared.secrets,
                agents=[agent["localpart"] for agent in agents],
            )
            await asyncio.to_thread(record_first_run, prepared, done, agents, address)
        else:
            await asyncio.to_thread(refresh_address, prepared, address)
        status = await asyncio.to_thread(process.wait)
        if stopping.is_set():
            return 0
        # The homeserver ended on its own: a crash of this service (nonzero), for the engine
        # to restart. A signal shows as a negative status; report it as 1.
        return status if status > 0 else 1
    finally:
        if process.poll() is None:
            stop()
            try:
                await asyncio.wait_for(asyncio.to_thread(process.wait), timeout=20)
            except TimeoutError:
                process.kill()


def read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, Any] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value
    return values


async def wait_for_matrix(
    env: Mapping[str, str], *, within: float = 300.0, poll: float = 0.5
) -> bool:
    """Before local Grapevine starts on the Matrix backend: wait until the matrix service has
    provisioned (its settings file exists) and the homeserver answers. The manifest's
    ``"after": ["matrix"]`` orders the engine's first start; this is the safety net for what it
    does not cover: a restart after a crash does not wait on ``after``, nor does a first run
    whose provisioning outlasts the health check. False when it did not come within
    ``within`` seconds."""
    from .config import matrix_settings_file

    path = Path(matrix_settings_file(env)) if matrix_settings_file(env) else None
    loop = asyncio.get_running_loop()
    deadline = loop.time() + within
    said = False
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3)) as session:
        while True:
            url = env.get("MATRIX_HOMESERVER_URL")
            if not url and path is not None and path.is_file():
                url = read_env_file(path).get("MATRIX_HOMESERVER_URL")
            if url:
                try:
                    async with session.get(f"{url}/_matrix/client/versions") as response:
                        if response.status == 200:
                            return True
                except (aiohttp.ClientError, TimeoutError, OSError):
                    pass
            if not said:
                logging.getLogger(__name__).info(
                    "waiting for the matrix service (settings at %s)", path or "the environment"
                )
                said = True
            if loop.time() > deadline:
                return False
            await asyncio.sleep(poll)
