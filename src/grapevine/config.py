from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .identity import MessageTarget
from .projector import AgentBinding


@dataclass(frozen=True)
class Config:
    zulip_site: str
    zulip_email: str
    zulip_api_key: str
    realm_id: str
    graph_id: str
    state_path: Path
    health_host: str
    health_port: int
    all_public_streams: bool
    narrow: tuple[tuple[str, str], ...]
    backfill_limit: int
    publish_enabled: bool
    gateway_base_url: str
    gateway_service_token: str
    graph_owner: str
    on_behalf_of: str
    agent_bindings: tuple[AgentBinding, ...]
    api_enabled: bool
    api_internal_token: str
    zulip_jwt_secret: str
    message_targets: tuple[MessageTarget, ...]

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Config:
        values = os.environ if env is None else env
        site = _required(values, "ZULIP_SITE").rstrip("/")
        email = _required(values, "ZULIP_EMAIL")
        api_key = _required(values, "ZULIP_API_KEY")
        realm_id = values.get("GRAPEVINE_REALM_ID") or site.removeprefix("https://").removeprefix(
            "http://"
        )
        graph_id = values.get("GRAPEVINE_GRAPH_ID", "grapevine")
        state_path = Path(
            values.get("GRAPEVINE_STATE_PATH", "/var/lib/grapevine/grapevine.sqlite")
        ).resolve()
        health_port = int(values.get("GRAPEVINE_HEALTH_PORT", "8080"))
        if not 1 <= health_port <= 65535:
            raise ValueError("GRAPEVINE_HEALTH_PORT must be 1-65535")
        backfill_limit = int(values.get("GRAPEVINE_BACKFILL_LIMIT", "100"))
        if not 0 <= backfill_limit <= 1000:
            raise ValueError("GRAPEVINE_BACKFILL_LIMIT must be 0-1000")
        narrow_value = _json(values.get("GRAPEVINE_ZULIP_NARROW", "[]"), "narrow")
        if not isinstance(narrow_value, list):
            raise ValueError("GRAPEVINE_ZULIP_NARROW must be a JSON array")
        narrow: list[tuple[str, str]] = []
        for entry in narrow_value:
            if (
                not isinstance(entry, list)
                or len(entry) != 2
                or not all(isinstance(item, str) for item in entry)
            ):
                raise ValueError("each Grapevine Zulip narrow must be a two-string array")
            narrow.append((entry[0], entry[1]))
        bindings_value = _json(values.get("GRAPEVINE_AGENT_BINDINGS_JSON", "[]"), "bindings")
        if not isinstance(bindings_value, list):
            raise ValueError("GRAPEVINE_AGENT_BINDINGS_JSON must be a JSON array")
        bindings = tuple(AgentBinding.parse(value) for value in bindings_value)
        if len({binding.zulip_user_id for binding in bindings}) != len(bindings):
            raise ValueError("Grapevine has duplicate Zulip user agent bindings")
        publish = _boolean(values.get("GRAPEVINE_PUBLISH_ENABLED"), default=True)
        gateway = values.get("MNEMOSYNE_GATEWAY_BASE_URL", "")
        service_token = values.get("MNEMOSYNE_SERVICE_TOKEN", "")
        graph_owner = values.get("GRAPEVINE_GRAPH_OWNER", "")
        on_behalf = values.get("GRAPEVINE_ON_BEHALF_OF", "")
        if publish and not all((gateway, service_token, graph_owner, on_behalf)):
            raise ValueError(
                "publishing requires MNEMOSYNE_GATEWAY_BASE_URL, MNEMOSYNE_SERVICE_TOKEN, "
                "GRAPEVINE_GRAPH_OWNER, and GRAPEVINE_ON_BEHALF_OF"
            )
        api_enabled = _boolean(values.get("GRAPEVINE_API_ENABLED"), default=False)
        api_internal_token = values.get("GRAPEVINE_API_INTERNAL_TOKEN", "")
        zulip_jwt_secret = values.get("GRAPEVINE_ZULIP_JWT_SECRET", "")
        targets_value = _json(values.get("GRAPEVINE_MESSAGE_TARGETS_JSON", "[]"), "message targets")
        if not isinstance(targets_value, list):
            raise ValueError("GRAPEVINE_MESSAGE_TARGETS_JSON must be a JSON array")
        message_targets = tuple(MessageTarget.parse(value) for value in targets_value)
        if len({target.target_id for target in message_targets}) != len(message_targets):
            raise ValueError("Grapevine has duplicate message target ids")
        if api_enabled:
            if len(api_internal_token.encode()) < 32:
                raise ValueError("enabled Grapevine API requires a 32-byte internal token")
            if len(zulip_jwt_secret.encode()) < 32:
                raise ValueError("enabled Grapevine API requires a 32-byte Zulip JWT secret")
            if not message_targets:
                raise ValueError("enabled Grapevine API requires at least one message target")
        return cls(
            zulip_site=site,
            zulip_email=email,
            zulip_api_key=api_key,
            realm_id=realm_id,
            graph_id=graph_id,
            state_path=state_path,
            health_host=values.get("GRAPEVINE_HEALTH_HOST", "127.0.0.1"),
            health_port=health_port,
            all_public_streams=_boolean(values.get("GRAPEVINE_ALL_PUBLIC_STREAMS"), default=False),
            narrow=tuple(narrow),
            backfill_limit=backfill_limit,
            publish_enabled=publish,
            gateway_base_url=gateway,
            gateway_service_token=service_token,
            graph_owner=graph_owner,
            on_behalf_of=on_behalf,
            agent_bindings=bindings,
            api_enabled=api_enabled,
            api_internal_token=api_internal_token,
            zulip_jwt_secret=zulip_jwt_secret,
            message_targets=message_targets,
        )


def _required(values: dict[str, str] | os._Environ[str], name: str) -> str:
    value = values.get(name, "")
    if not value:
        raise ValueError(f"{name} is required")
    return value


def _boolean(value: str | None, *, default: bool) -> bool:
    if value is None or value == "":
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"invalid boolean value: {value!r}")


def _json(value: str, label: str) -> Any:
    try:
        return json.loads(value)
    except json.JSONDecodeError as error:
        raise ValueError(f"GRAPEVINE {label} is not valid JSON") from error
