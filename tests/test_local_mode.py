from __future__ import annotations

import json
import re

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from grapevine.config import Config, ConsentMissing, local_consent_given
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
        # The owner consented (gardend service enable grapevine --grant grapevine --graph
        # grapevine): the engine gives this service's own token the grant and says so.
        "MNEMOSYNE_MCP_ACCESS_TOKEN": "engine-token",
        "SOPHIA_SERVICE_GRANT": "grapevine",
        "SOPHIA_SERVICE_GRAPHS": "grapevine",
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


def test_local_mode_needs_its_engine_and_the_owners_consent_to_publish(tmp_path):
    env = engine_env(tmp_path)
    del env["SOPHIA_SERVICE_GRANT"], env["SOPHIA_SERVICE_GRAPHS"]
    run = "gardend service enable grapevine --grant grapevine --graph grapevine"
    with pytest.raises(ConsentMissing, match=re.escape(run)):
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


def test_the_consented_grant_names_the_graph_and_the_token(tmp_path):
    config = Config.from_env(engine_env(tmp_path, SOPHIA_SERVICE_GRAPHS="family"))
    assert config.graph_id == "family" and config.gateway_service_token == "engine-token"


def test_more_than_one_graph_or_another_graph_is_refused_plainly(tmp_path):
    with pytest.raises(ConsentMissing, match="one graph and was given 2 \\(a, b\\)"):
        Config.from_env(engine_env(tmp_path, SOPHIA_SERVICE_GRAPHS="a,b"))
    with pytest.raises(ConsentMissing, match="the grant is for 'a'"):
        Config.from_env(engine_env(tmp_path, SOPHIA_SERVICE_GRAPHS="a", GRAPEVINE_GRAPH_ID="b"))
    with pytest.raises(ConsentMissing, match="--grant grapevine"):
        Config.from_env(engine_env(tmp_path, SOPHIA_SERVICE_GRANT="member"))


def test_the_explicit_override_is_for_tests(tmp_path):
    env = engine_env(tmp_path, GRAPEVINE_ENGINE_TOKEN="minted", GRAPEVINE_GRAPH_ID="lab")
    del env["SOPHIA_SERVICE_GRANT"], env["SOPHIA_SERVICE_GRAPHS"]
    config = Config.from_env(env)
    assert config.gateway_service_token == "minted" and config.graph_id == "lab"


def test_without_consent_grapevine_says_what_to_run_and_does_not_start(tmp_path, capsys):
    env = engine_env(tmp_path)
    del env["SOPHIA_SERVICE_GRANT"]
    assert local_consent_given(env) is False
    assert "gardend service enable grapevine --grant grapevine --graph grapevine" in (
        capsys.readouterr().err
    )
    assert local_consent_given(engine_env(tmp_path)) is True


async def test_an_operation_waits_while_compute_is_not_ready():
    answers = [503, 502, 200]
    seen = []

    async def invoke(request):
        status = answers[len(seen)]
        seen.append(status)
        if status != 200:
            return web.json_response({"error": {"code": "not_yet"}}, status=status)
        return web.json_response({"response": {"ok": True}})

    app = web.Application()
    app.router.add_post("/o/user:owner/g/grapevine/operations/{op}/invoke", invoke)
    async with TestServer(app, host="127.0.0.1") as server:
        client = GardenClient(
            str(server.make_url("")),
            service_token="t",
            on_behalf_of=None,
            owner_principal="user:owner",
            graph_id="grapevine",
        )
        try:
            assert await client.invoke_operation("grapevine.respond", {}) == {
                "response": {"ok": True}
            }
        finally:
            await client.close()
    assert seen == [503, 502, 200]


async def test_an_operation_refused_otherwise_fails_at_once_with_its_code():
    async def invoke(request):
        return web.json_response({"error": {"code": "workflow_role_insufficient"}}, status=403)

    app = web.Application()
    app.router.add_post("/o/user:owner/g/grapevine/operations/{op}/invoke", invoke)
    async with TestServer(app, host="127.0.0.1") as server:
        client = GardenClient(
            str(server.make_url("")),
            service_token="t",
            on_behalf_of=None,
            owner_principal="user:owner",
            graph_id="grapevine",
            compute_wait_seconds=0.5,
        )
        try:
            with pytest.raises(GardenError) as raised:
                await client.invoke_operation("grapevine.respond", {})
        finally:
            await client.close()
    assert raised.value.status == 403 and raised.value.code == "workflow_role_insufficient"


def test_the_program_workflow_is_what_the_binding_pins():
    from grapevine.local_setup import (
        WORKFLOW_SOURCE,
        digest,
        ingest_records,
    )

    operation, binding = ingest_records("grapevine", digest())
    assert operation["operationId"] == binding["operationId"] == "grapevine.respond"
    assert binding["definitionDigest"] == digest(WORKFLOW_SOURCE)
    assert binding["controller"] == "program" and binding["modelUse"] == "none"
    assert binding["bindsOperation"].endswith(":projection:api:operation:grapevine.respond")
    assert 'controller: "program", modelUse: "none"' in WORKFLOW_SOURCE
    assert "not a model" in WORKFLOW_SOURCE


def test_the_model_backed_reply_names_only_a_model_and_keeps_its_face_in_step():
    from grapevine.local_setup import SetupError, agent_reply, digest, ingest_records

    reply = agent_reply("mock:done")
    assert '"mock:done"' in reply.source and "API_KEY" in reply.source
    assert "key" not in json.dumps(reply.execution).lower()
    _, binding = ingest_records("grapevine", digest(reply.source), reply)
    assert binding["controller"] == "composite" and binding["modelUse"] == "agentic"
    assert binding["capability"] == ["choreograph.agent", "garden.graph"]
    assert 'capabilities: ["choreograph.agent", "garden.graph"]' in reply.source
    for bad in ('a"b', "a\nb", "a\\b", ""):
        with pytest.raises(SetupError):
            agent_reply(bad)


@pytest.mark.parametrize(
    "status,code,says",
    [
        (503, "service_unavailable", "gardend service enable choreograph"),
        (502, "invocation_transport_failed", "gardend service enable choreograph"),
        (500, "workflow_failed", "gardend chat key set"),
        (404, "operation_not_found", "grapevine local-setup"),
        (409, "something_else", "something_else"),
    ],
)
def test_a_refused_turn_is_said_plainly_in_the_thread(status, code, says):
    from grapevine.service import refusal_note

    note = refusal_note(GardenError("POST ... returned HTTP", status=status, code=code))
    assert says in note and "Traceback" not in note and "POST" not in note
