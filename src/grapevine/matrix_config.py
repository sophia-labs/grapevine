"""Settings for the Matrix backend: the homeserver, the application service's tokens, its
sender, the Agents (each its own Matrix user in the service's namespace) and the rooms it may
answer in."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .identity import MessageTarget

LOCALPART_RE = re.compile(r"^[a-z0-9._=/-]{1,200}$")  # the spec's historical-safe localpart set
# `!opaque:server` before room version 12; `!opaque` (no server) from room version 12 on.
ROOM_ID_RE = re.compile(r"^![^\s:]{1,255}(?::[^\s]{1,255})?$")
SERVER_NAME_RE = re.compile(r"^[A-Za-z0-9.-]{1,230}(?::[0-9]{1,5})?$")


@dataclass(frozen=True)
class MatrixAgent:
    """An Agent embodied by one Matrix user of the application service's namespace."""

    localpart: str
    agent_ref: str
    definition_document_id: str = "domain-agent-definition"
    operation_id: str = "grapevine.respond"
    label: str = "Agent"
    # Answered by Sophia Compute's built-in agent (``workspace-chat``) in session turns, instead
    # of the definition document.
    builtin: str | None = None
    # Not a Zulip user: Zulip-only code (the projector's bindings) skips it.
    zulip_user_id: None = None

    @classmethod
    def parse(cls, value: Mapping[str, Any], *, namespace_prefix: str) -> MatrixAgent:
        localpart = value.get("localpart")
        agent_ref = value.get("agentRef")
        if not isinstance(localpart, str) or not LOCALPART_RE.fullmatch(localpart):
            raise ValueError("a Matrix agent's localpart is lowercase letters, digits and ._=/-")
        if not localpart.startswith(namespace_prefix):
            raise ValueError(
                f"a Matrix agent's localpart must be in the namespace ({namespace_prefix}*)"
            )
        if not isinstance(agent_ref, str) or not agent_ref.startswith("urn:"):
            raise ValueError("a Matrix agent's agentRef must be an absolute URN")
        return cls(
            localpart,
            agent_ref,
            str(value.get("definitionDocumentId", "domain-agent-definition")),
            str(value.get("operationId", "grapevine.respond")),
            str(value.get("label", "Agent")).strip() or "Agent",
            builtin=_builtin(value.get("builtin")),
        )


def _builtin(value: Any) -> str | None:
    if value is None:
        return None
    if value != "workspace-chat":
        raise ValueError('a Matrix agent\'s builtin is "workspace-chat" or absent')
    return "workspace-chat"


@dataclass(frozen=True)
class MatrixSettings:
    homeserver: str
    server_name: str
    as_token: str
    hs_token: str
    sender_localpart: str
    namespace_prefix: str
    agents: tuple[MatrixAgent, ...]
    rooms: tuple[MessageTarget, ...]  # channel = room id; topic unused (threads are per message)
    # Where the homeserver reaches Grapevine (a Unix socket), when not over TCP.
    appservice_socket: str | None = None

    @classmethod
    def from_env(cls, values: Mapping[str, str]) -> MatrixSettings:
        def need(name: str) -> str:
            value = values.get(name, "")
            if not value:
                raise ValueError(f"{name} is required for the Matrix backend")
            return value

        homeserver = need("MATRIX_HOMESERVER_URL").rstrip("/")
        server_name = need("MATRIX_SERVER_NAME")
        if not SERVER_NAME_RE.fullmatch(server_name):
            raise ValueError("MATRIX_SERVER_NAME is not a server name")
        as_token, hs_token = need("MATRIX_AS_TOKEN"), need("MATRIX_HS_TOKEN")
        if len(as_token) < 32 or len(hs_token) < 32 or as_token == hs_token:
            raise ValueError("the application service tokens are two different 32+ byte secrets")
        sender = values.get("GRAPEVINE_MATRIX_SENDER_LOCALPART", "_grapevine")
        prefix = values.get("GRAPEVINE_MATRIX_NAMESPACE_PREFIX", "_grapevine_")
        if not LOCALPART_RE.fullmatch(sender):
            raise ValueError("GRAPEVINE_MATRIX_SENDER_LOCALPART is not a localpart")
        agents_value = json.loads(values.get("GRAPEVINE_MATRIX_AGENTS_JSON", "[]"))
        rooms_value = json.loads(values.get("GRAPEVINE_MATRIX_ROOMS_JSON", "[]"))
        if not isinstance(agents_value, list) or not isinstance(rooms_value, list):
            raise ValueError("GRAPEVINE_MATRIX_AGENTS_JSON and _ROOMS_JSON are JSON arrays")
        agents = tuple(MatrixAgent.parse(item, namespace_prefix=prefix) for item in agents_value)
        if len({agent.localpart for agent in agents}) != len(agents):
            raise ValueError("two Matrix agents share a localpart")
        rooms = []
        for item in rooms_value:
            if not isinstance(item, dict):
                raise ValueError("each Matrix room is an object")
            room_id, target_id = item.get("roomId"), item.get("id")
            if not isinstance(room_id, str) or not ROOM_ID_RE.fullmatch(room_id):
                raise ValueError("a Matrix room needs a room id (!opaque:server)")
            if not isinstance(target_id, str) or not target_id:
                raise ValueError("a Matrix room needs an id (the reply target name)")
            label = str(item.get("label", target_id))
            rooms.append(MessageTarget(target_id, room_id, "", label))
        if len({room.target_id for room in rooms}) != len(rooms):
            raise ValueError("two Matrix rooms share an id")
        socket = values.get("GRAPEVINE_MATRIX_APPSERVICE_SOCKET") or None
        return cls(
            homeserver,
            server_name,
            as_token,
            hs_token,
            sender,
            prefix,
            agents,
            tuple(rooms),
            appservice_socket=socket,
        )
