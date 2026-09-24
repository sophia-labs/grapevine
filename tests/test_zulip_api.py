from __future__ import annotations

import json

from aiohttp import web

from grapevine.zulip_api import ZulipClient


async def test_register_and_long_poll_use_zulip_documented_contract(unused_tcp_port):
    observed = {}

    async def register(request):
        observed["register"] = dict(await request.post())
        return web.json_response(
            {
                "result": "success",
                "queue_id": "queue-1",
                "last_event_id": -1,
                "zulip_feature_level": 481,
                "event_queue_longpoll_timeout_seconds": 150,
            }
        )

    async def events(request):
        observed["events"] = dict(request.query)
        return web.json_response({"result": "success", "events": [{"id": 1, "type": "heartbeat"}]})

    app = web.Application()
    app.router.add_post("/api/v1/register", register)
    app.router.add_get("/api/v1/events", events)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", unused_tcp_port).start()
    try:
        async with ZulipClient(
            f"http://127.0.0.1:{unused_tcp_port}",
            email="bot@example.com",
            api_key="key",
        ) as client:
            queue = await client.register_queue(narrow=(("stream", "agents"),))
            received = await client.get_events(
                queue_id=queue.queue_id, last_event_id=queue.last_event_id
            )
        assert received[0]["type"] == "heartbeat"
        assert observed["events"] == {"queue_id": "queue-1", "last_event_id": "-1"}
        assert "message" in observed["register"]["event_types"]
        assert observed["register"]["apply_markdown"] == "false"
        assert json.loads(observed["register"]["client_capabilities"])[
            "bulk_message_deletion"
        ] is False
    finally:
        await runner.cleanup()
