"""``grapevine matrix-serve``: the engine's ``matrix`` service process.

The engine starts it with ``DATA_DIR`` (this service's folder in the home) and ``PORT`` (the
loopback port the homeserver must listen on). It:

1. keeps the secrets (``secrets.json``) and the server name (``server_name``) in ``DATA_DIR``,
   made once and owner-only;
2. writes the homeserver's config (``tuwunel.toml``, owner-only) for this start's port, with
   Grapevine registered as the application service at a Unix socket in ``DATA_DIR``
   (``appservice.sock``), so Grapevine needs no port the homeserver must know;
3. starts the homeserver (``TUWUNEL_BIN``) in its own process group and waits for it;
4. provisions once (``provisioned.json`` marks it): the owner, the space and room, the Agents;
   and writes ``grapevine.env`` (Grapevine's Matrix settings) and ``owner.json`` (the owner's
   user id and first-run password), both owner-only;
5. supervises the homeserver: SIGTERM or SIGINT stop it (its whole group); its exit is ours.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import aiohttp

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


def prepare(env: Mapping[str, str]) -> _Prepared:
    """Secrets, server name and this start's homeserver config, all owner-only in DATA_DIR."""
    data_dir = Path(env["DATA_DIR"]).resolve()
    port = int(env["PORT"])
    if env.get("GARDEN_SERVICE_HOST", "127.0.0.1") != "127.0.0.1":
        raise RuntimeError("the local homeserver listens on 127.0.0.1 only")
    binary = Path(env.get("TUWUNEL_BIN", "bin/tuwunel")).resolve()
    if not binary.is_file():
        raise RuntimeError(f"the homeserver binary is missing: {binary}")
    data_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(data_dir, 0o700)
    secrets = load_or_create_secrets(data_dir / "secrets.json")
    server_name = server_name_for(data_dir, env.get("MATRIX_SERVER_NAME"))
    socket_path = data_dir / "appservice.sock"
    if len(str(socket_path).encode()) > 100:  # a Unix socket path is at most ~104-108 bytes
        raise RuntimeError(
            f"the home's path is too long for the Grapevine socket ({socket_path}); "
            "use a shorter Sophia home"
        )
    config = data_dir / "tuwunel.toml"
    write_owner_only(
        config,
        render_homeserver_config(
            server_name=server_name,
            database_path=data_dir / "database",
            port=port,
            client_port=int(env["MATRIX_CLIENT_PORT"]) if env.get("MATRIX_CLIENT_PORT") else None,
            appservice_url=f"unix://{socket_path}",
            secrets=secrets,
        ),
    )
    return _Prepared(data_dir, port, secrets, server_name, socket_path, config, binary)


def start_homeserver(prepared: _Prepared) -> subprocess.Popen:
    """The homeserver as this user, in its own process group, with a minimal environment."""
    return subprocess.Popen(
        [str(prepared.binary), "-c", str(prepared.config)],
        env={"PATH": "/usr/bin:/bin", "HOME": str(prepared.data_dir)},
        start_new_session=True,
    )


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
    marker = {"space_id": done.space_id, "room_id": done.room_id, "server": prepared.server_name}
    write_owner_only(data_dir / "provisioned.json", json.dumps(marker, indent=2) + "\n")


def refresh_address(prepared: _Prepared, url: str) -> None:
    """The port can change between starts: keep Grapevine's homeserver address current."""
    path = prepared.data_dir / "grapevine.env"
    if path.exists():
        values = read_env_file(path)
        values["MATRIX_HOMESERVER_URL"] = url
        write_owner_only(path, env_file_text(values))


async def serve(env: Mapping[str, str]) -> int:
    prepared = await asyncio.to_thread(prepare, env)
    process = await asyncio.to_thread(start_homeserver, prepared)
    loop = asyncio.get_running_loop()
    stopping = asyncio.Event()

    def stop() -> None:
        stopping.set()
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    for value in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(value, stop)
    try:
        url = f"http://127.0.0.1:{prepared.port}"
        await wait_until_up(url, process)
        provisioned = (prepared.data_dir / "provisioned.json").exists()  # noqa: ASYNC240
        if not provisioned and not stopping.is_set():
            agents = json.loads(env.get("GRAPEVINE_MATRIX_AGENTS_JSON", json.dumps(DEFAULT_AGENTS)))
            done = await provision(
                url,
                server_name=prepared.server_name,
                secrets=prepared.secrets,
                agents=[agent["localpart"] for agent in agents],
            )
            await asyncio.to_thread(record_first_run, prepared, done, agents, url)
        else:
            await asyncio.to_thread(refresh_address, prepared, url)
        status = await asyncio.to_thread(process.wait)
        return 0 if stopping.is_set() else status
    finally:
        if process.poll() is None:
            stop()
            try:
                await asyncio.wait_for(asyncio.to_thread(process.wait), timeout=20)
            except TimeoutError:
                os.killpg(process.pid, signal.SIGKILL)


def read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, Any] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value
    return values
