from __future__ import annotations

import dataclasses
import json
import os
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .identity import MessageTarget
from .matrix_config import MatrixSettings
from .projector import AgentBinding

MODES = ("hosted", "local")
BACKENDS = ("zulip", "matrix")


@dataclass(frozen=True)
class Config:
    """Grapevine's settings.

    ``mode`` is ``hosted`` (the cloud-2 edge, the default) or ``local``: a service of one
    local engine, which starts it with ``PORT``, ``DATA_DIR`` and ``GARDEN_LOOPBACK_API_URL``.
    In local mode there is no Cognito, no account linking and no browser API; the graph's
    owner is read from the engine's ``/me/capabilities``; no on-behalf-of identity is sent.
    """

    mode: str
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
    # The conversation backend: Zulip (hosted and local) or, in local mode, a Matrix homeserver
    # reached as an application service (``matrix`` holds its settings).
    backend: str = "zulip"
    matrix: MatrixSettings | None = None
    # How long an Agent's turn waits for Sophia Compute (the engine answers 502/503 meanwhile).
    compute_wait_seconds: float = 120.0

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Config:
        values = os.environ if env is None else env
        mode = values.get("GRAPEVINE_MODE", "hosted") or "hosted"
        if mode not in MODES:
            raise ValueError("GRAPEVINE_MODE must be hosted or local")
        if mode == "local":
            return cls._local(values)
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
            mode="hosted",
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
            compute_wait_seconds=_compute_wait(values),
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

    @classmethod
    def _local(cls, values: Mapping[str, str]) -> Config:
        """Local mode: everything the engine injects is used, everything cloud-only is refused."""
        for name in (
            "GRAPEVINE_API_ENABLED",
            "GRAPEVINE_ZULIP_JWT_SECRET",
            "GRAPEVINE_API_INTERNAL_TOKEN",
            "GRAPEVINE_ON_BEHALF_OF",
            "MNEMOSYNE_GATEWAY_BASE_URL",
        ):
            if values.get(name) and not (
                name == "GRAPEVINE_API_ENABLED" and not _boolean(values.get(name), default=False)
            ):
                raise ValueError(f"{name} is a hosted setting; local Grapevine does not use it")
        hosted = {
            key: value
            for key, value in values.items()
            if key not in {"GRAPEVINE_MODE", "GRAPEVINE_PUBLISH_ENABLED"}
        }
        data_dir = values.get("DATA_DIR", "")
        if not values.get("GRAPEVINE_STATE_PATH"):
            if not data_dir:
                raise ValueError(
                    "local Grapevine needs DATA_DIR (the engine sets it) or GRAPEVINE_STATE_PATH"
                )
            hosted["GRAPEVINE_STATE_PATH"] = str(Path(data_dir) / "grapevine.sqlite")
        if values.get("PORT") and not values.get("GRAPEVINE_HEALTH_PORT"):
            hosted["GRAPEVINE_HEALTH_PORT"] = values["PORT"]
        if values.get("GARDEN_SERVICE_HOST") and not values.get("GRAPEVINE_HEALTH_HOST"):
            hosted["GRAPEVINE_HEALTH_HOST"] = values["GARDEN_SERVICE_HOST"]
        engine = values.get("GARDEN_LOOPBACK_API_URL", "")
        publish = _boolean(values.get("GRAPEVINE_PUBLISH_ENABLED"), default=True)
        if publish and not engine:
            raise ValueError(
                "local Grapevine publishes through GARDEN_LOOPBACK_API_URL (the engine sets it)"
            )
        token = ""
        if publish:
            token, graph = local_engine_credentials(values)
            hosted["GRAPEVINE_GRAPH_ID"] = graph
        hosted["GRAPEVINE_PUBLISH_ENABLED"] = "false"
        backend = values.get("GRAPEVINE_BACKEND", "zulip") or "zulip"
        if backend not in BACKENDS:
            raise ValueError("GRAPEVINE_BACKEND must be zulip or matrix")
        matrix = None
        if backend == "matrix":
            # The matrix service writes Grapevine's settings into its own folder of the home;
            # what the environment says wins.
            settings_file = matrix_settings_file(values)
            if settings_file and Path(settings_file).is_file():
                from .matrix_service import read_env_file

                values = {**read_env_file(Path(settings_file)), **values}
            matrix = MatrixSettings.from_env(values)
            for name in ("ZULIP_SITE", "ZULIP_EMAIL", "ZULIP_API_KEY"):
                if values.get(name):
                    raise ValueError(
                        f"{name} is a Zulip setting; the Matrix backend does not use it"
                    )
            # The shared settings parser wants a Zulip site; the Matrix backend never uses it.
            hosted.update(
                {
                    "ZULIP_SITE": "https://zulip.invalid",
                    "ZULIP_EMAIL": "unused@zulip.invalid",
                    "ZULIP_API_KEY": "unused",
                    "GRAPEVINE_REALM_ID": matrix.server_name,
                }
            )
            for name in ("GRAPEVINE_AGENT_BINDINGS_JSON", "GRAPEVINE_MESSAGE_TARGETS_JSON"):
                hosted.pop(name, None)
        base = cls.from_env(hosted)
        if matrix is not None:
            base = dataclasses.replace(
                base,
                zulip_site="",
                zulip_email="",
                zulip_api_key="",
                agent_bindings=matrix.agents,  # type: ignore[arg-type]
                message_targets=matrix.rooms,
                backend="matrix",
                matrix=matrix,
            )
        return dataclasses.replace(
            base,
            mode="local",
            publish_enabled=publish,
            gateway_base_url=engine,
            gateway_service_token=token,
            graph_owner="",
            on_behalf_of="",
            api_enabled=False,
        )


GRANT = "grapevine"
# The grants a local Grapevine runs on: the plain one (replies by Operation), and the one that
# also lets it drive agent sessions through the engine's door (``sessions.drive``).
GRANTS = {GRANT, "grapevine-sessions"}


class ConsentMissing(ValueError):
    """The owner has not given Grapevine its grant: nothing should run, and the message says
    what to run."""


def local_engine_credentials(values: Mapping[str, str]) -> tuple[str, str]:
    """The token and graph local Grapevine uses with the engine.

    The documented path: the owner consented (``gardend service enable grapevine --grant
    grapevine --graph <id>``), so the engine gives this service's own token
    (``MNEMOSYNE_MCP_ACCESS_TOKEN``) the ``grapevine`` grant on that one graph and says so in
    ``SOPHIA_SERVICE_GRANT`` and ``SOPHIA_SERVICE_GRAPHS``. ``GRAPEVINE_ENGINE_TOKEN`` (with
    ``GRAPEVINE_GRAPH_ID``) is an explicit override for tests and development only."""
    wanted = values.get("GRAPEVINE_GRAPH_ID", "")
    override = values.get("GRAPEVINE_ENGINE_TOKEN", "")
    if override:
        return override, wanted or "grapevine"
    grant = values.get("SOPHIA_SERVICE_GRANT", "")
    graphs = [g for g in values.get("SOPHIA_SERVICE_GRAPHS", "").split(",") if g.strip()]
    token = values.get("MNEMOSYNE_MCP_ACCESS_TOKEN", "")
    run = f"gardend service enable grapevine --grant {GRANT} --graph {wanted or 'grapevine'}"
    if grant not in GRANTS or not graphs or not token:
        raise ConsentMissing(
            "Grapevine has not been given its grant, so it does not start. To let it write "
            f"the conversation into one graph and ask its Agents, run: {run}"
        )
    if len(graphs) != 1:
        raise ConsentMissing(
            f"Grapevine works on one graph and was given {len(graphs)} ({', '.join(graphs)}). "
            f"Give it one: {run}"
        )
    graph = graphs[0].strip()
    if wanted and wanted != graph:
        raise ConsentMissing(
            f"GRAPEVINE_GRAPH_ID says {wanted!r} but the grant is for {graph!r}. Run: {run}"
        )
    return token, graph


def local_consent_given(env: Mapping[str, str]) -> bool:
    """Before local Grapevine starts: whether it may. If not, say what to run and exit cleanly
    (status 0), so the engine does not restart it into the same refusal."""
    if not _boolean(env.get("GRAPEVINE_PUBLISH_ENABLED"), default=True):
        return True
    try:
        local_engine_credentials(env)
    except ConsentMissing as missing:
        print(f"grapevine: {missing}", file=sys.stderr, flush=True)
        return False
    return True


def keep_owner_only(env: Mapping[str, str]) -> None:
    """Local services keep people's messages and secrets: everything this process writes is the
    owner's alone (umask 077), and so is the service's folder, which the engine makes 0755."""
    os.umask(0o077)
    data_dir = env.get("DATA_DIR")
    if data_dir and Path(data_dir).is_dir():
        os.chmod(data_dir, 0o700)
        for path in Path(data_dir).glob("grapevine.sqlite*"):
            os.chmod(path, 0o600)


def matrix_settings_file(values: Mapping[str, str]) -> str:
    """Where the matrix service keeps Grapevine's Matrix settings: its own folder of the home,
    beside Grapevine's (``<profile>/services/matrix/grapevine.env``), unless one is named."""
    data_dir = values.get("DATA_DIR", "")
    return values.get("GRAPEVINE_MATRIX_SETTINGS_FILE") or (
        str(Path(data_dir).parent / "matrix" / "grapevine.env") if data_dir else ""
    )


def _compute_wait(values: Mapping[str, str]) -> float:
    wait = float(values.get("GRAPEVINE_COMPUTE_WAIT_SECONDS", "120"))
    if not 0 <= wait <= 3600:
        raise ValueError("GRAPEVINE_COMPUTE_WAIT_SECONDS must be between 0 and 3600")
    return wait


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
