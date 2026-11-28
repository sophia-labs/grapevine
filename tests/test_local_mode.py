from __future__ import annotations

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from grapevine.config import Config
from grapevine.garden import GardenClient, GardenError


def engine_env(tmp_path, **extra):
    """What a local engine injects, plus what a person puts in the service env file."""
    env = {
        "GRAPEVINE_MODE": "local",
        "PORT": "47011",
        "DATA_DIR": str(tmp_path / "services" / "grapevine"),
        "GARDEN_LOOPBACK_API_URL": "http://127.0.0.1:47010",
        "GARDEN_SERVICE_HOST": "127.0.0.1",
        "ZULIP_SITE": "https://example.zulipchat.com",
        "ZULIP_EMAIL": "grapevine-bot@example.zulipchat.com",
        "ZULIP_API_KEY": "bot-key",
        "GRAPEVINE_ENGINE_TOKEN": "engine-token",
    }
    env.update(extra)
    return env


def test_local_mode_reads_what_the_engine_injects(tmp_path):
    config = Config.from_env(engine_env(tmp_path))
    assert config.mode == "local"
    assert config.state_path == (tmp_path / "services" / "grapevine" / "grapevine.sqlite").resolve()
    assert (config.health_host, config.health_port) == ("127.0.0.1", 47011)
    assert config.gateway_base_url == "http://127.0.0.1:47010"
    assert config.gateway_service_token == "engine-token"
    assert config.publish_enabled
    assert config.api_enabled is False
    assert config.graph_owner == "" and config.on_behalf_of == ""


def test_hosted_mode_is_the_default_and_unchanged(tmp_path):
    env = engine_env(tmp_path)
    del env["GRAPEVINE_MODE"]
    env["GRAPEVINE_PUBLISH_ENABLED"] = "false"
    env["GRAPEVINE_STATE_PATH"] = str(tmp_path / "state.sqlite")
    config = Config.from_env(env)
    assert config.mode == "hosted"
    assert config.health_port == 8080  # PORT means nothing to the hosted edge
    with pytest.raises(ValueError, match="GRAPEVINE_MODE"):
        Config.from_env({**env, "GRAPEVINE_MODE": "cloud"})


@pytest.mark.parametrize(
    "name,value",
    [
        ("GRAPEVINE_API_ENABLED", "true"),
        ("GRAPEVINE_ZULIP_JWT_SECRET", "x" * 32),
        ("GRAPEVINE_API_INTERNAL_TOKEN", "x" * 32),
        ("GRAPEVINE_ON_BEHALF_OF", "someone"),
        ("MNEMOSYNE_GATEWAY_BASE_URL", "https://api.example"),
    ],
)
def test_local_mode_refuses_hosted_settings(tmp_path, name, value):
    with pytest.raises(ValueError, match="hosted setting"):
        Config.from_env(engine_env(tmp_path, **{name: value}))


def test_local_mode_needs_its_engine_and_a_token_to_publish(tmp_path):
    env = engine_env(tmp_path)
    del env["GRAPEVINE_ENGINE_TOKEN"]
    with pytest.raises(ValueError, match="GRAPEVINE_ENGINE_TOKEN"):
        Config.from_env(env)
    del env["GARDEN_LOOPBACK_API_URL"]
    with pytest.raises(ValueError, match="GARDEN_LOOPBACK_API_URL"):
        Config.from_env(env)
    # Without publishing, neither is needed.
    config = Config.from_env({**env, "GRAPEVINE_PUBLISH_ENABLED": "false"})
    assert config.publish_enabled is False
    del env["DATA_DIR"]
    with pytest.raises(ValueError, match="DATA_DIR"):
        Config.from_env({**env, "GRAPEVINE_PUBLISH_ENABLED": "false"})


def test_a_local_client_sends_no_on_behalf_of_header():
    client = GardenClient(
        "http://127.0.0.1:47010",
        service_token="engine-token",
        on_behalf_of=None,
        owner_principal="user:owner",
        graph_id="grapevine",
    )
    assert "x-pn-on-behalf-of" not in client._headers
    assert client.route_prefix == "/o/user:owner/g/grapevine"


async def test_the_local_owner_comes_from_me_capabilities():
    seen = []

    async def capabilities(request: web.Request) -> web.Response:
        seen.append(request.headers.get("authorization"))
        return web.json_response(
            {
                "schema": "sophia.me.capabilities.v1",
                "subject": "user:owner",
                "engine": {"kind": "local"},
            }
        )

    app = web.Application()
    app.router.add_get("/me/capabilities", capabilities)
    async with TestServer(app, host="127.0.0.1") as server:
        base = str(server.make_url("")).rstrip("/")
        assert await GardenClient.local_owner(base, token="engine-token") == "user:owner"
    assert seen == ["Bearer engine-token"]


async def test_a_hosted_engine_is_not_taken_for_a_local_one():
    async def capabilities(_request: web.Request) -> web.Response:
        return web.json_response({"subject": "user:abc", "engine": {"kind": "hosted"}})

    app = web.Application()
    app.router.add_get("/me/capabilities", capabilities)
    async with TestServer(app, host="127.0.0.1") as server:
        with pytest.raises(GardenError, match="not a local engine"):
            await GardenClient.local_owner(str(server.make_url("")).rstrip("/"), token="t")
