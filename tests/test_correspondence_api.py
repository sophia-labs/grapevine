from __future__ import annotations

import json
from pathlib import Path

import pytest
from aiohttp import ClientSession, web
from jsonschema import Draft202012Validator

from grapevine.api import GrapevineApi
from grapevine.config import Config
from grapevine.correspondence import encode_envelope, envelope_digest
from grapevine.events import normalize_backfill_message
from grapevine.garden import GardenClient
from grapevine.identity import IdentityLink, MessageTarget, ResolvedZulipIdentity
from grapevine.ledger import EventLedger
from grapevine.projector import AgentBinding, addressed_agent_bindings, project
from grapevine.rdf import diff, materialize
from grapevine.service import GrapevineService
from grapevine.zulip_api import ZulipClient


def letter(message_id="question-1", **changes):
    return {
        "schema": "sophia.demi.correspondence.v1", "namespace": "demi-local",
        "epoch": "2026-09-04", "messageId": message_id, "conversationId": "one-question",
        "kind": "request", "fromSeat": "grapevine", "toSeat": "garden",
        "recipientZulipUserId": 8,
        "body": "  @**Garden|8** what did the source preserve?\n\n", **changes,
    }


def config_for(tmp_path):
    return Config.from_env({
        "ZULIP_SITE": "https://chat.example.test", "ZULIP_EMAIL": "bot@example.test",
        "ZULIP_API_KEY": "synthetic-bot-key", "GRAPEVINE_PUBLISH_ENABLED": "false",
        "GRAPEVINE_STATE_PATH": str(tmp_path / "ledger.sqlite"),
        "GRAPEVINE_GRAPH_OWNER": "user:fixture", "GRAPEVINE_API_ENABLED": "true",
        "GRAPEVINE_API_INTERNAL_TOKEN": "i" * 32, "GRAPEVINE_ZULIP_JWT_SECRET": "z" * 32,
        "GRAPEVINE_ZULIP_NARROW": json.dumps([["channel", "demi"], ["topic", "letters"]]),
        "GRAPEVINE_MESSAGE_TARGETS_JSON": json.dumps([
            {"id": "demi", "channel": "demi", "topic": "letters", "label": "Demi"}
        ]),
    })


@pytest.fixture
async def edge(tmp_path, unused_tcp_port_factory):
    """Real HTTP API/client; synthetic trusted headers and Zulip organization.

    This does not exercise Cognito, JWT exchange, gateway ACLs or a real realm.
    """
    config = config_for(tmp_path)
    ledger = EventLedger(config.state_path)
    messages, sends, clients, source_commits = [], [], [], []
    mode = {"fail": False, "zulipUserId": 7}
    zulip_app = web.Application()

    async def zulip_messages(request):
        assert request.headers.get("Authorization", "").startswith("Basic ")
        if request.method == "GET":
            assert request.query["apply_markdown"] == "false"
            assert json.loads(request.query["narrow"]) == [
                {"operator": "channel", "operand": "demi"},
                {"operator": "topic", "operand": "letters"},
            ]
            return web.json_response({"result": "success", "messages": messages})
        body = dict(await request.post())
        sends.append(body)
        if mode["fail"]:
            return web.json_response({"result": "error", "code": "SERVER_BUSY"}, status=503)
        message_id = 9000 + len(sends)
        messages.append({
            "id": message_id, "type": "stream", "stream_id": 17,
            "display_recipient": "demi", "subject": "letters",
            "sender_id": mode["zulipUserId"], "sender_full_name": "Fixture sender",
            "timestamp": 1_784_938_800 + len(sends),
            "content_type": "text/x-markdown", "content": body["content"],
        })
        return web.json_response({"result": "success", "id": message_id})

    zulip_app.router.add_route("*", "/api/v1/messages", zulip_messages)
    zulip_runner = web.AppRunner(zulip_app)
    await zulip_runner.setup()
    zulip_port = unused_tcp_port_factory()
    await web.TCPSite(zulip_runner, "127.0.0.1", zulip_port).start()

    class Broker:
        async def resolve(self, assertion):
            client = ZulipClient(
                f"http://127.0.0.1:{zulip_port}", email=assertion.cognito_email,
                api_key="synthetic-user-key",
            )
            clients.append(client)
            return ResolvedZulipIdentity(IdentityLink(
                assertion.cognito_sub, assertion.cognito_email, mode["zulipUserId"],
                assertion.cognito_email, 1_784_938_800_000,
            ), client)

    async def committed():
        source_commits.append(True)

    api = GrapevineApi(config, ledger, identity_broker=Broker(), on_source_commit=committed)
    app = web.Application(client_max_size=64 * 1024)
    api.install(app)
    runner = web.AppRunner(app)
    await runner.setup()
    port = unused_tcp_port_factory()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    headers = {
        "x-grapevine-internal-service": "i" * 32, "x-grapevine-user-id": "caller-7",
        "x-grapevine-user-email": "caller7@example.test", "x-grapevine-user-email-verified": "true",
        "x-grapevine-graph-owner": "user:fixture", "x-grapevine-graph-id": "grapevine",
    }
    ledger.link_identity(IdentityLink("caller-7", "caller7@example.test", 7,
                                     "caller7@example.test", 1_784_938_800_000))
    try:
        async with ClientSession(headers=headers) as client:
            yield client, f"http://127.0.0.1:{port}/api/v1", ledger, sends, messages, mode, config
        assert all(client._session is None for client in clients)
    finally:
        await runner.cleanup()
        await zulip_runner.cleanup()
        ledger.close()


async def test_request_delivery_then_authorized_read_and_source_projection(edge):
    client, base, ledger, sends, messages, _, config = edge
    envelope = letter()
    body = {"targetId": "demi", "clientNonce": "fixture_request_01", "envelope": envelope}
    response = await client.post(f"{base}/correspondence", json=body)
    assert response.status == 201
    receipt = await response.json()
    assert receipt["delivery"] == "zulip-accepted"
    assert receipt["gardenPersistence"] == "not-attested-by-this-receipt"
    assert receipt["recipientAcknowledgementRecorded"] is False
    assert receipt["runtimeLaunched"] is False
    assert ledger.count() == 0  # Sending and source ingestion are distinct.
    assert sends[0]["content"] == encode_envelope(envelope)
    response = await client.post(f"{base}/correspondence", json=body)
    assert response.status == 200 and len(sends) == 1
    response = await client.get(f"{base}/correspondence?targetId=demi")
    view = await response.json()
    assert response.status == 200
    assert view["records"][0]["envelope"] == envelope
    assert view["historyComplete"] is False and ledger.count() == 0
    event = normalize_backfill_message(messages[0], graph_id=config.graph_id,
                                       realm_id=config.realm_id, observed_at_ms=1_784_939_000_000)
    ledger.append_observation(event)
    packet = project(ledger.events())
    records = [r for r in packet.records if r["object_type"] == "GrapevineCorrespondence"]
    assert records[0]["envelope_sha256"] == envelope_digest(envelope)
    bundle = materialize(ledger.events(), packet)
    assert any("canonicalEvent" in triple and "Demi correspondence" in triple
               for triple in bundle.source)
    assert any("GrapevineCorrespondence" in triple for triple in bundle.derived)
    assert addressed_agent_bindings(event, (AgentBinding(8, "urn:sophia:agent:garden"),)) == ()


async def test_uncertain_send_refuses_blind_retry_and_changed_nonce(edge):
    client, base, _, sends, _, mode, _ = edge
    mode["fail"] = True
    body = {"targetId": "demi", "clientNonce": "fixture_request_02", "envelope": letter()}
    response = await client.post(f"{base}/correspondence", json=body)
    assert response.status == 503
    mode["fail"] = False
    response = await client.post(f"{base}/correspondence", json=body)
    assert response.status == 409
    assert (await response.json())["code"] == "outbound-delivery-ambiguous"
    body["envelope"] = letter(body="changed")
    response = await client.post(f"{base}/correspondence", json=body)
    assert response.status == 409
    assert (await response.json())["code"] == "outbound-intent-conflict"
    assert len(sends) == 1


@pytest.mark.parametrize("mutation", ["target", "field", "envelope", "principal"])
async def test_refused_requests_never_reach_zulip(edge, mutation):
    client, base, ledger, sends, _, _, _ = edge
    body = {"targetId": "demi", "clientNonce": "fixture_request_03", "envelope": letter()}
    kwargs = {"json": body}
    if mutation == "target":
        body["targetId"] = "unconfigured-private"
    elif mutation == "field":
        body["zulipUserId"] = 8
    elif mutation == "envelope":
        body["envelope"]["unknown"] = "field"
    else:
        kwargs["headers"] = {"x-grapevine-internal-service": "spoofed"}
    response = await client.post(f"{base}/correspondence", **kwargs)
    assert response.status in (400, 401)
    assert sends == [] and ledger.count() == 0


async def test_history_read_does_not_expose_bot_ledger_or_record_receipt(edge):
    client, base, ledger, sends, _, _, config = edge
    private = {
        "id": 42, "type": "stream", "stream_id": 99, "subject": "private",
        "sender_id": 9, "timestamp": 1_784_938_800, "content_type": "text/x-markdown",
        "content": encode_envelope(letter("private-question", body="private testimony")),
    }
    ledger.append_observation(normalize_backfill_message(
        private, graph_id=config.graph_id, realm_id=config.realm_id,
    ))
    before = ledger.snapshot_bytes()
    response = await client.get(f"{base}/correspondence?targetId=demi")
    assert response.status == 200
    assert (await response.json())["records"] == []
    assert sends == [] and ledger.snapshot_bytes() == before


async def test_backfill_preserves_narrow_and_does_not_invoke_agents(tmp_path, raw_message):
    service = GrapevineService(config_for(tmp_path))
    calls = []

    class History:
        async def get_messages(self, **kwargs):
            calls.append(kwargs)
            return [raw_message["message"]]

    service.zulip = History()
    try:
        await service._backfill()
        original = service.ledger.snapshot_bytes()
        await service._backfill()
        assert service.ledger.snapshot_bytes() == original
        assert service.ledger.count() == 1
        assert calls[0]["narrow"] == (
            {"operator": "channel", "operand": "demi"},
            {"operator": "topic", "operand": "letters"},
        )
    finally:
        service.ledger.close()


def test_agent_target_mapping_is_explicit_and_not_a_presence_claim():
    target = MessageTarget.parse({
        "id": "garden", "channel": "demi", "topic": "garden", "label": "Garden",
        "agentRef": "urn:sophia:agent:garden",
    })
    assert target.public_dict()["agentRef"] == "urn:sophia:agent:garden"
    assert "online" not in target.public_dict()
    with pytest.raises(ValueError):
        MessageTarget.parse({**target.public_dict(), "agentRef": "Garden Demi"})


async def test_real_http_thread_then_existing_garden_publisher(edge, unused_tcp_port):
    client, base, ledger, sends, messages, mode, config = edge
    request = letter("thread-request")
    target = {key: request[key] for key in ("namespace", "epoch", "messageId")}
    target["sha256"] = envelope_digest(request)
    reply = letter("thread-reply", kind="reply", fromSeat="garden", toSeat="grapevine",
                   recipientZulipUserId=7, replyTo=target, body="The original is retained.")
    receipt = letter("thread-receipt", kind="receipt", fromSeat="garden", toSeat="grapevine",
                     recipientZulipUserId=7, replyTo=target, body="I received this exact question.")
    ledger.link_identity(IdentityLink("caller-8", "caller8@example.test", 8,
                                     "caller8@example.test", 1_784_938_800_000))
    for index, envelope in enumerate((request, reply, receipt)):
        mode["zulipUserId"] = 7 if index == 0 else 8
        headers = {} if index == 0 else {
            "x-grapevine-user-id": "caller-8", "x-grapevine-user-email": "caller8@example.test",
        }
        response = await client.post(f"{base}/correspondence", json={
            "targetId": "demi", "clientNonce": f"fixture_thread_{index:03d}", "envelope": envelope,
        }, headers=headers)
        assert response.status == 201
    assert len(sends) == 3 and ledger.count() == 0
    for message in messages:
        ledger.append_observation(normalize_backfill_message(
            message, graph_id=config.graph_id, realm_id=config.realm_id,
            observed_at_ms=1_784_939_000_000,
        ))
    source = ledger.events()
    original = ledger.snapshot_bytes()
    packet = project(source)
    projection_schema = json.loads(
        (Path(__file__).parents[1] / "contracts/v1/projection.schema.json").read_text()
    )
    Draft202012Validator(projection_schema).validate(packet.as_dict())
    correspondence = {r["message_id"]: r for r in packet.records
                      if r["object_type"] == "GrapevineCorrespondence"}
    assert correspondence["thread-reply"]["relation_status"] == "linked"
    assert correspondence["thread-reply"]["receipt_status"] == "not-a-receipt"
    assert correspondence["thread-receipt"]["receipt_status"] == "addressed-zulip-user-receipt"
    assert all(r["seat_identity"] == "claimed" for r in correspondence.values())
    bundle = materialize(source, packet)
    assert any(
        "projectionDefinition" in triple and "demi_correspondence_v1" in triple
        for triple in bundle.derived
    )
    expected_update = diff(bundle).sparql_update(source_graph=bundle.source_graph_iri,
                                                derived_graph=bundle.derived_graph_iri)
    # The real Garden HTTP client talks to a deliberately limited synthetic
    # source/derived endpoint. This is not Garden's engine or durable storage.
    published = {"done": False, "updates": 0}
    garden_app = web.Application()

    async def query(request):
        assert request.headers["x-pn-on-behalf-of"] == "fixture-editor"
        body = await request.json()
        graph = (
            bundle.source_graph_iri if bundle.source_graph_iri in body["query"]
            else bundle.derived_graph_iri
        )
        triples = bundle.source if graph == bundle.source_graph_iri else bundle.derived
        return web.json_response({"graph": "\n".join(sorted(triples)) if published["done"] else ""})

    async def update(request):
        assert (await request.json())["update"] == expected_update
        published["updates"] += 1
        published["done"] = True
        return web.json_response({"ok": True})

    prefix = "/o/user:fixture/g/grapevine/api/sparql"
    garden_app.router.add_post(prefix + "/query", query)
    garden_app.router.add_post(prefix + "/update", update)
    runner = web.AppRunner(garden_app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", unused_tcp_port).start()
    garden = GardenClient(f"http://127.0.0.1:{unused_tcp_port}", service_token="fixture-service",
                          on_behalf_of="fixture-editor", owner_principal="user:fixture",
                          graph_id="grapevine")
    try:
        result = await garden.publish(source, packet)
        assert result.source_additions > 0 and result.derived_additions > 0
        replay = await garden.publish(source, packet)
        assert replay.source_additions == replay.derived_additions == replay.derived_removals == 0
        assert published["updates"] == 1 and ledger.snapshot_bytes() == original
    finally:
        await garden.close()
        await runner.cleanup()
