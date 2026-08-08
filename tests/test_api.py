from __future__ import annotations

import json

from aiohttp import ClientSession, web

from grapevine.api import GrapevineApi
from grapevine.config import Config
from grapevine.identity import IdentityLink, ResolvedZulipIdentity
from grapevine.ledger import EventLedger


class _FakeUserClient:
    def __init__(self):
        self.sent = []
        self.closed = False

    async def close(self):
        self.closed = True

    async def get_messages(self, **_kwargs):
        return [{"id": 1, "content": "hello", "sender_id": 7}]

    async def send_message(self, **kwargs):
        self.sent.append(kwargs)
        return 9001


class _FakeBroker:
    def __init__(self):
        self.clients = []

    async def resolve(self, assertion):
        client = _FakeUserClient()
        self.clients.append(client)
        return ResolvedZulipIdentity(
            IdentityLink(
                assertion.cognito_sub,
                assertion.cognito_email,
                7,
                assertion.cognito_email,
                1_786_170_000_000,
            ),
            client,
        )


async def test_authenticated_link_history_and_idempotent_send(tmp_path, unused_tcp_port):
    config = Config.from_env(
        {
            "ZULIP_SITE": "https://chat.example.test",
            "ZULIP_EMAIL": "bot@example.test",
            "ZULIP_API_KEY": "bot-key",
            "GRAPEVINE_PUBLISH_ENABLED": "false",
            "GRAPEVINE_STATE_PATH": str(tmp_path / "grapevine.sqlite"),
            "GRAPEVINE_GRAPH_OWNER": "user:owner-1",
            "GRAPEVINE_API_ENABLED": "true",
            "GRAPEVINE_API_INTERNAL_TOKEN": "i" * 32,
            "GRAPEVINE_ZULIP_JWT_SECRET": "z" * 32,
            "GRAPEVINE_MESSAGE_TARGETS_JSON": json.dumps(
                [
                    {
                        "id": "agents",
                        "channel": "agents",
                        "topic": "grapevine",
                        "label": "Agents",
                    }
                ]
            ),
            "GRAPEVINE_AGENT_BINDINGS_JSON": json.dumps(
                [
                    {
                        "zulipUserId": 42,
                        "agentRef": "urn:sophia:agent:sophia",
                        "label": "Sophia",
                    }
                ]
            ),
        }
    )
    ledger = EventLedger(config.state_path)
    broker = _FakeBroker()
    commits = []

    async def committed():
        commits.append(True)

    api = GrapevineApi(
        config,
        ledger,
        on_source_commit=committed,
        identity_broker=broker,
    )
    app = web.Application(client_max_size=64 * 1024)
    api.install(app)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", unused_tcp_port).start()
    headers = {
        "x-grapevine-internal-service": "i" * 32,
        "x-grapevine-user-id": "cognito-sub-1",
        "x-grapevine-user-email": "vera@example.test",
        "x-grapevine-user-email-verified": "true",
        "x-grapevine-graph-owner": "user:owner-1",
        "x-grapevine-graph-id": "grapevine",
    }
    base = f"http://127.0.0.1:{unused_tcp_port}/api/v1"
    try:
        async with ClientSession(headers=headers) as client:
            response = await client.post(f"{base}/link")
            assert response.status == 201
            assert (await response.json())["link"]["zulipUserId"] == 7

            response = await client.get(f"{base}/me")
            bootstrap = await response.json()
            assert bootstrap["identity"]["link"]["zulipUserId"] == 7
            assert bootstrap["agents"][0]["label"] == "Sophia"

            response = await client.get(f"{base}/messages?targetId=agents")
            assert response.status == 200
            assert (await response.json())["messages"][0]["id"] == 1

            body = {
                "targetId": "agents",
                "content": "@**Sophia|42** hello",
                "clientNonce": "nonce_abcdefghijkl",
            }
            response = await client.post(f"{base}/messages", json=body)
            assert response.status == 201
            assert (await response.json())["replay"] is False
            response = await client.post(f"{base}/messages", json=body)
            assert response.status == 200
            assert (await response.json())["replay"] is True

        assert commits == [True]
        assert sum(len(client.sent) for client in broker.clients) == 1
        assert all(client.closed for client in broker.clients)
    finally:
        await runner.cleanup()
        ledger.close()
