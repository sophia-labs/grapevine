"""First-run provisioning of a local Matrix homeserver (Tuwunel) for Grapevine.

What the ``matrix`` service runs once, before Grapevine starts, with nothing asked of the
person:

1. generate the secrets (the application service's ``as_token`` and ``hs_token``, a
   registration token, the owner's password) and keep them in owner-only files;
2. write the homeserver's config: loopback only, federation off, no outbound lookups, ordinary
   registration closed except by the token, and Grapevine registered inline as the application
   service;
3. once the homeserver answers: register the owner with the token, create a space and one room
   (the owner's), invite and join the Agents' users through the application service;
4. write Grapevine's settings (``MATRIX_*`` and ``GRAPEVINE_MATRIX_*``) for its service env.

Every file written here is owner-only (directories 0700, files 0600). Secrets never appear in
command lines or logs.
"""

from __future__ import annotations

import json
import os
import secrets as _secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote

import aiohttp

OWNER_ONLY_FILE = 0o600
OWNER_ONLY_DIR = 0o700


@dataclass(frozen=True)
class MatrixSecrets:
    as_token: str
    hs_token: str
    registration_token: str
    owner_password: str

    @classmethod
    def generate(cls) -> MatrixSecrets:
        return cls(*(_secrets.token_urlsafe(32) for _ in range(4)))

    def as_dict(self) -> dict[str, str]:
        return {
            "as_token": self.as_token,
            "hs_token": self.hs_token,
            "registration_token": self.registration_token,
            "owner_password": self.owner_password,
        }


def write_owner_only(path: Path, text: str) -> None:
    """Write ``text`` so that only the owner can read it, creating owner-only directories."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=OWNER_ONLY_DIR)
    os.chmod(path.parent, OWNER_ONLY_DIR)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, OWNER_ONLY_FILE)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(text)
    os.chmod(path, OWNER_ONLY_FILE)


def load_or_create_secrets(path: Path) -> MatrixSecrets:
    """The secrets of this home: read once made, made once (never regenerated under a running
    homeserver, whose database and registration depend on them)."""
    if path.exists():
        value = json.loads(path.read_text(encoding="utf-8"))
        return MatrixSecrets(**{key: str(value[key]) for key in MatrixSecrets.__annotations__})
    created = MatrixSecrets.generate()
    write_owner_only(path, json.dumps(created.as_dict(), indent=2) + "\n")
    return created


def _toml_string(value: str) -> str:
    return json.dumps(value)  # a JSON string is a valid TOML basic string


def render_homeserver_config(
    *,
    server_name: str,
    database_path: Path,
    port: int,
    appservice_url: str,
    client_port: int | None = None,
    secrets: MatrixSecrets,
    sender_localpart: str = "_grapevine",
    namespace_prefix: str = "_grapevine_",
) -> str:
    """Tuwunel's config for a one-person local homeserver with Grapevine as its application
    service. Every setting that would reach out of the machine is off or empty."""
    namespace = f"^@{namespace_prefix}.*:{server_name.replace('.', '[.]')}$"
    return "\n".join(
        [
            "# Written by Grapevine's first-run provisioning. Owner-only: it holds secrets.",
            "[global]",
            f"server_name = {_toml_string(server_name)}",
            f"database_path = {_toml_string(str(database_path))}",
            "",
            "[global.http.listen]",
            'address = ["127.0.0.1"]',
            # The engine's private port (health, Grapevine) and, when given, the stable port a
            # person's Matrix client is pointed at.
            "port = ["
            + ", ".join(str(int(p)) for p in ([port] + ([client_port] if client_port else [])))
            + "]",
            "",
            "# One machine: no federation, no key servers, no URL previews, no telemetry.",
            "[global.federation]",
            "enable = false",
            "",
            "[global.federation.keys]",
            "trusted_servers = []",
            "",
            "[global.media.url_preview]",
            "domain_contains_allowlist = []",
            "",
            "[global.telemetry.sentry]",
            "enable = false",
            "",
            "# Ordinary registration only with the token (the owner's first run uses it).",
            "[global.registration]",
            "enable = true",
            f"token = {_toml_string(secrets.registration_token)}",
            'displayname_suffix = ""',
            "",
            "[global.appservice.grapevine]",
            f"url = {_toml_string(appservice_url)}",
            f"as_token = {_toml_string(secrets.as_token)}",
            f"hs_token = {_toml_string(secrets.hs_token)}",
            f"sender_localpart = {_toml_string(sender_localpart)}",
            "rate_limited = false",
            "",
            "[[global.appservice.grapevine.users]]",
            "exclusive = true",
            f"regex = {_toml_string(namespace)}",
            "",
        ]
    )


class ProvisionError(RuntimeError):
    pass


class _Client:
    def __init__(self, homeserver: str, session: aiohttp.ClientSession) -> None:
        self.homeserver = homeserver.rstrip("/")
        self.session = session

    async def call(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        body: Mapping[str, Any] | None = None,
        params: Mapping[str, str] | None = None,
        accept: Sequence[int] = (200,),
    ) -> tuple[int, dict[str, Any]]:
        headers = {"content-type": "application/json", "accept": "application/json"}
        if token is not None:
            headers["authorization"] = f"Bearer {token}"
        async with self.session.request(
            method,
            f"{self.homeserver}{path}",
            headers=headers,
            params=dict(params or {}),
            data=None if body is None else json.dumps(body),
        ) as response:
            raw = await response.read()
            payload = json.loads(raw) if raw else {}
            if response.status not in accept:
                raise ProvisionError(
                    f"{method} {path}: HTTP {response.status} {payload.get('errcode', '')}"
                )
            return response.status, payload


async def register_with_token(
    client: _Client, localpart: str, password: str, token: str
) -> dict[str, Any]:
    """Register a user through user-interactive auth with a registration token."""
    path = "/_matrix/client/v3/register"
    body: dict[str, Any] = {"username": localpart, "password": password, "inhibit_login": False}
    status, challenge = await client.call("POST", path, body=body, accept=(200, 401))
    if status == 200:
        return challenge
    session = challenge.get("session")
    flows = [flow.get("stages", []) for flow in challenge.get("flows", [])]
    if not any("m.login.registration_token" in stages for stages in flows):
        raise ProvisionError(f"the homeserver offers no registration-token flow: {flows}")
    _, done = await client.call(
        "POST",
        path,
        body={
            **body,
            "auth": {"type": "m.login.registration_token", "token": token, "session": session},
        },
        accept=(200,),
    )
    return done


@dataclass(frozen=True)
class Provisioned:
    owner_user_id: str
    owner_access_token: str
    space_id: str
    room_id: str


async def provision(
    homeserver: str,
    *,
    server_name: str,
    secrets: MatrixSecrets,
    agents: Sequence[str],
    owner_localpart: str = "owner",
    room_name: str = "Sophia",
    sender_localpart: str = "_grapevine",
    session: aiohttp.ClientSession | None = None,
) -> Provisioned:
    """Owner, space, room, and the Agents' users in it. ``agents`` are localparts in the
    application service's namespace."""
    own = session is None
    http = session or aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60))
    try:
        client = _Client(homeserver, http)
        registered = await register_with_token(
            client, owner_localpart, secrets.owner_password, secrets.registration_token
        )
        owner_id = str(registered["user_id"])
        owner_token = str(registered["access_token"])
        sender_id = f"@{sender_localpart}:{server_name}"
        agent_ids = [f"@{agent}:{server_name}" for agent in agents]
        for agent in agents:
            await client.call(
                "POST",
                "/_matrix/client/v3/register",
                token=secrets.as_token,
                body={
                    "type": "m.login.application_service",
                    "username": agent,
                    "inhibit_login": True,
                },
                accept=(200, 400),  # 400 M_USER_IN_USE on a second run
            )
        _, space = await client.call(
            "POST",
            "/_matrix/client/v3/createRoom",
            token=owner_token,
            body={
                "name": room_name,
                "preset": "private_chat",
                "creation_content": {"type": "m.space"},
            },
        )
        _, room = await client.call(
            "POST",
            "/_matrix/client/v3/createRoom",
            token=owner_token,
            body={"name": "General", "preset": "private_chat", "invite": [sender_id, *agent_ids]},
        )
        room_id, space_id = str(room["room_id"]), str(space["room_id"])
        await client.call(
            "PUT",
            f"/_matrix/client/v3/rooms/{quote(space_id, safe='')}/state/m.space.child/"
            f"{quote(room_id, safe='')}",
            token=owner_token,
            body={"via": [server_name]},
        )
        for user_id in [sender_id, *agent_ids]:
            params = {} if user_id == sender_id else {"user_id": user_id}
            await client.call(
                "POST",
                f"/_matrix/client/v3/join/{quote(room_id, safe='')}",
                token=secrets.as_token,
                body={},
                params=params,
            )
        return Provisioned(owner_id, owner_token, space_id, room_id)
    finally:
        if own:
            await http.close()


def grapevine_settings(
    *,
    homeserver: str,
    server_name: str,
    secrets: MatrixSecrets,
    room_id: str,
    agents: Sequence[Mapping[str, str]],
) -> dict[str, str]:
    """Grapevine's service env for the Matrix backend (owner-only: it holds the tokens)."""
    return {
        "GRAPEVINE_MODE": "local",
        "GRAPEVINE_BACKEND": "matrix",
        "MATRIX_HOMESERVER_URL": homeserver,
        "MATRIX_SERVER_NAME": server_name,
        "MATRIX_AS_TOKEN": secrets.as_token,
        "MATRIX_HS_TOKEN": secrets.hs_token,
        "GRAPEVINE_MATRIX_AGENTS_JSON": json.dumps(list(agents), separators=(",", ":")),
        "GRAPEVINE_MATRIX_ROOMS_JSON": json.dumps(
            [{"id": "general", "roomId": room_id, "label": "General"}], separators=(",", ":")
        ),
    }


def env_file_text(settings: Mapping[str, str]) -> str:
    """``KEY=VALUE`` lines, as the engine's service env files hold them."""
    for key, value in settings.items():
        if "\n" in value or "\r" in value:
            raise ValueError(f"{key} must be one line")
    return "".join(f"{key}={value}\n" for key, value in settings.items())
