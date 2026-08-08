from __future__ import annotations

import json

import pytest

from grapevine.config import Config


def base_env(tmp_path):
    return {
        "ZULIP_SITE": "https://example.zulipchat.com",
        "ZULIP_EMAIL": "grapevine-bot@example.com",
        "ZULIP_API_KEY": "secret",
        "GRAPEVINE_STATE_PATH": str(tmp_path / "state.sqlite"),
        "GRAPEVINE_PUBLISH_ENABLED": "false",
    }


def test_config_parses_agent_bindings_and_narrow(tmp_path):
    env = base_env(tmp_path)
    env["GRAPEVINE_AGENT_BINDINGS_JSON"] = json.dumps(
        [{"zulipUserId": 42, "agentRef": "urn:sophia:agent:sophia"}]
    )
    env["GRAPEVINE_ZULIP_NARROW"] = json.dumps([["stream", "agents"]])
    config = Config.from_env(env)
    assert config.realm_id == "example.zulipchat.com"
    assert config.agent_bindings[0].zulip_user_id == 42
    assert config.narrow == (("stream", "agents"),)


def test_publish_mode_fails_closed_without_owner_scoped_coordinates(tmp_path):
    env = base_env(tmp_path)
    env["GRAPEVINE_PUBLISH_ENABLED"] = "true"
    with pytest.raises(ValueError, match="publishing requires"):
        Config.from_env(env)
