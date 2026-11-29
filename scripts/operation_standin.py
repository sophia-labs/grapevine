"""Grapevine as the engine's ``grapevine`` service, with the Agent's Operation answered by a
stand-in.

Everything is the real Grapevine (local mode, the Matrix backend, testimony published through the
engine's door) except one call: the Agent's turn. Grapevine first asks the engine's real
operation route (``{door}/operations/{id}/invoke``) and logs what the engine answers; when the
engine cannot run the Operation, a fixed reply stands in, labelled as such, so the rest of the
conversation (the reply in the thread, from the Agent's own user) can be seen working.

Why a stand-in: on engine r8e an Operation the route can execute cannot be published into a graph.
The route reads ``wf:Operation`` and a ``wf:WorkflowBinding`` with ``wf:bindsWorkflow`` and
``wf:definitionDigest`` from the graph's ``:projection:api``; SPARQL updates and RDF loads refuse
that graph (it is reserved), the generic ingest refuses the ``workflow`` vocabulary (it has no
write target), and the ``sophia-api`` vocabulary it accepts has no ``bindsWorkflow`` or
``definitionDigest``. Its Operation reaches the route and is refused there.

The engine starts it as the ``grapevine`` service's command; it takes the same environment as
``grapevine serve``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
from typing import Any
from urllib.parse import quote

import aiohttp

from grapevine.config import Config, keep_owner_only, local_consent_given
from grapevine.matrix_service import wait_for_matrix
from grapevine.service import GrapevineService

STANDIN_TEXT = "Heard you. (A stand-in answered: no Operation or model ran.)"
log = logging.getLogger("grapevine.operation-standin")


def standin_reply(body: dict[str, Any]) -> dict[str, Any]:
    return {
        "response": {
            "schema": "sophia.grapevine.agent-reply.v1",
            "eventId": body["trigger"]["eventId"],
            "agentRef": body["trigger"]["agentRef"],
            "disposition": "responded",
            "targetId": body["replyPolicy"]["targetId"],
            "replyToMessageId": body["replyPolicy"]["replyToMessageId"],
            "text": STANDIN_TEXT,
        }
    }


def install(service: GrapevineService) -> None:
    """Wrap the engine client Grapevine makes at start (local mode makes it in ``run``)."""
    make = service._garden_client

    def garden_client(owner: str) -> Any:
        garden = make(owner)
        standin(garden, service.config)
        return garden

    service._garden_client = garden_client  # type: ignore[method-assign]


def standin(garden: Any, config: Config) -> None:
    async def invoke_operation(operation_id: str, body: dict[str, Any]) -> Any:
        url = (
            f"{config.gateway_base_url.rstrip('/')}{garden.route_prefix}"
            f"/operations/{quote(operation_id, safe='.')}/invoke"
        )
        headers = {"authorization": f"Bearer {config.gateway_service_token}"}
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as session:
            async with session.post(url, json=body, headers=headers) as response:
                text = await response.text()
                if response.status == 200:
                    log.info("the engine ran operation %s", operation_id)
                    return json.loads(text)
        log.warning(
            "the engine's operation route answered %s %s; a stand-in answers instead",
            response.status,
            text[:300],
        )
        return standin_reply(body)

    garden.invoke_operation = invoke_operation  # type: ignore[method-assign]


async def main() -> int:
    env = dict(os.environ)
    keep_owner_only(env)
    if not local_consent_given(env):
        return 0
    if not await wait_for_matrix(env):
        log.error("the matrix service did not come up; is it enabled?")
        return 1
    service = GrapevineService(Config.from_env())
    install(service)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for value in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(value, stop.set)
    await service.run(stop)
    return 0


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    sys.exit(asyncio.run(main()))
