"""``grapevine local-setup``: the owner's set-up of a local Grapevine graph.

Publishing an Operation into a graph is the owner's act (the engine wants ``services.manage``
for it), so it belongs here, run once with the owner's key, and never to Grapevine at run time,
which keeps only its narrow grant. Given the owner's key, idempotently:

1. the graph, created if it is missing, and activated;
2. the ``grapevine.respond`` workflow's source, in a code block of the document
   ``grapevine-respond``;
3. its ``wf:Workflow`` in the graph's ``:user:rdf`` (name, the source block, the sha256 of the
   block's exact text);
4. the Operation ``grapevine.respond`` and its WorkflowBinding, through the engine's generic
   ingest (``vocab: workflow``), which converges: a second run changes nothing.

The workflow is a program, not an agent: no model runs. It answers a mention with a valid
``sophia.grapevine.agent-reply.v1`` naming the exact event, Agent, target and message, and says
plainly that a program answered.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import aiohttp

OPERATION_ID = "grapevine.respond"
WORKFLOW_NAME = "grapevine.respond"
DOCUMENT_ID = "grapevine-respond"
BLOCK_ID = "source"
WF = "http://mnemosyne.dev/workflow#"
OWNER = "user:owner"

WORKFLOW_SOURCE = """export const meta = {
\tname: "grapevine.respond",
\tdescription: "Grapevine's answer to a mention, from a program: no model runs.",
\tphases: [{ title: "reply" }],
\texecution: {
\t\tschema: "choreograph.execution-binding.v1",
\t\tcontroller: "program", modelUse: "none", isolation: "sandbox", effects: "pure",
\t\treproducibility: "pure", capabilities: [],
\t\tauthority: { minimumRole: "editor", dangerousOps: false }, mayInvokeChildren: false,
\t},
\tinputs: { type: "object", required: ["trigger", "replyPolicy"] },
}
phase("reply")
const trigger = args.trigger
const policy = args.replyPolicy
return {
\tresponse: {
\t\tschema: "sophia.grapevine.agent-reply.v1",
\t\teventId: trigger.eventId,
\t\tagentRef: trigger.agentRef,
\t\tdisposition: "responded",
\t\ttargetId: policy.targetId,
\t\treplyToMessageId: policy.replyToMessageId,
\t\ttext: "This is a program answering, not a model: I received your mention ("
\t\t\t+ policy.replyToMessageId + ") and it is recorded in your graph.",
\t},
}
"""
REPLY_PREFIX = "This is a program answering, not a model"


def digest(source: str = WORKFLOW_SOURCE) -> str:
    return hashlib.sha256(source.encode("utf-8")).hexdigest()


def workflow_uri(graph: str) -> str:
    return f"urn:sophia:wf:{graph}:{WORKFLOW_NAME}"


def ingest_records(graph: str, source_digest: str) -> list[dict[str, Any]]:
    operation = f"urn:mnemosyne:local:graph:{graph}:projection:api:operation:{OPERATION_ID}"
    return [
        {
            "kind": "Operation",
            "localId": OPERATION_ID,
            "operationId": OPERATION_ID,
            "method": "POST",
            "path": "/grapevine/respond",
            "summary": "Answer a Grapevine mention (a program; no model)",
        },
        {
            "kind": "WorkflowBinding",
            "localId": OPERATION_ID,
            "operationId": OPERATION_ID,
            "bindsOperation": operation,
            "bindsWorkflow": workflow_uri(graph),
            "workflowName": WORKFLOW_NAME,
            "definitionDigest": source_digest,
            "executor": "dumb",
            "controller": "program",
            "modelUse": "none",
            "isolation": "sandbox",
            "effects": "pure",
            "reproducibility": "pure",
            "runtimeKind": "node",
            "minimumRole": "editor",
            "dangerousOps": False,
            "mayInvokeChildren": False,
        },
    ]


class SetupError(RuntimeError):
    pass


@dataclass
class SetupReport:
    graph: str
    graph_created: bool
    source_written: bool
    workflow_written: bool
    ingest: dict[str, Any]
    digest: str


class _Engine:
    def __init__(self, url: str, key: str, session: aiohttp.ClientSession) -> None:
        if not url.startswith("http://127.0.0.1"):
            raise SetupError("local set-up talks to a local engine, on 127.0.0.1")
        self.url = url.rstrip("/")
        self.session = session
        self.headers = {"authorization": f"Bearer {key}", "accept": "application/json"}

    async def post(self, path: str, body: Any, accept: tuple[int, ...] = (200,)) -> Any:
        async with self.session.post(f"{self.url}{path}", json=body, headers=self.headers) as r:
            text = await r.text()
            if r.status not in accept:
                raise SetupError(f"POST {path}: HTTP {r.status} {text[:300]}")
            return json.loads(text) if text else None

    async def tool(self, name: str, arguments: dict[str, Any]) -> Any:
        reply = await self.post(
            "/mcp",
            {
                "jsonrpc": "2.0",
                "id": name,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            },
        )
        if reply.get("error"):
            raise SetupError(f"{name}: {reply['error']}")
        result = reply["result"]
        if result.get("isError"):
            raise SetupError(f"{name}: {json.dumps(result)[:300]}")
        if "structuredContent" in result:
            return result["structuredContent"]
        return json.loads(result["content"][0]["text"])

    async def sparql(self, graph: str, kind: str, text: str) -> Any:
        field = "query" if kind == "query" else "update"
        return await self.post(f"/o/{OWNER}/g/{graph}/api/sparql/{kind}", {field: text})


async def local_setup(
    engine_url: str, owner_key: str, graph: str = "grapevine", *, title: str = "Grapevine"
) -> SetupReport:
    """Everything the owner sets up for Grapevine in a local graph; safe to run again."""
    timeout = aiohttp.ClientTimeout(total=120)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        engine = _Engine(engine_url, owner_key, session)
        listed = await engine.tool("list_graphs", {})
        entries = listed if isinstance(listed, list) else listed.get("graphs", [])
        exists = any(e.get("graphId", e.get("graph_id")) == graph for e in entries)
        if not exists:
            await engine.tool("create_graph", {"graph_id": graph, "title": title})
        for _ in range(200):
            async with session.post(
                f"{engine.url}/o/{OWNER}/g/{graph}/activate", json={}, headers=engine.headers
            ) as response:
                if response.status == 200:
                    break
            await asyncio.sleep(0.1)
        else:
            raise SetupError(f"the graph {graph} did not become active")

        source_digest = digest()
        try:
            held = await engine.tool(
                "get_block",
                {
                    "graphId": graph,
                    "documentId": DOCUMENT_ID,
                    "blockId": BLOCK_ID,
                    "format": "text",
                },
            )
            current = held.get("block", {}).get("text")
        except SetupError:
            current = None
        source_written = current != WORKFLOW_SOURCE
        if source_written:
            await engine.tool(
                "write_document",
                {
                    "graphId": graph,
                    "document_id": DOCUMENT_ID,
                    "title": "grapevine.respond (workflow)",
                    "tiptapJson": {
                        "type": "doc",
                        "content": [
                            {
                                "type": "codeBlock",
                                "attrs": {"data-block-id": BLOCK_ID, "language": "javascript"},
                                "content": [{"type": "text", "text": WORKFLOW_SOURCE}],
                            }
                        ],
                    },
                },
            )
            back = await engine.tool(
                "get_block",
                {
                    "graphId": graph,
                    "documentId": DOCUMENT_ID,
                    "blockId": BLOCK_ID,
                    "format": "text",
                },
            )
            if back.get("block", {}).get("text") != WORKFLOW_SOURCE:
                raise SetupError("the workflow source did not read back byte for byte")

        user_rdf = f"urn:mnemosyne:local:graph:{graph}:user:rdf"
        subject = workflow_uri(graph)
        block = f"urn:mnemosyne:local:graph:{graph}:doc:{DOCUMENT_ID}#{BLOCK_ID}"
        wanted = {
            f"<{WF}name>": f'"{WORKFLOW_NAME}"',
            f"<{WF}scriptBlock>": f"<{block}>",
            f"<{WF}scriptSha256>": f'"{source_digest}"',
        }
        pattern = " ; ".join(f"{p} {o}" for p, o in wanted.items())
        held = await engine.sparql(
            graph,
            "query",
            f"ASK {{ GRAPH <{user_rdf}> {{ <{subject}> a <{WF}Workflow> ; {pattern} . "
            f"FILTER NOT EXISTS {{ <{subject}> <{WF}scriptSha256> ?other "
            f'FILTER(?other != "{source_digest}") }} }} }}',
        )
        workflow_written = not (held or {}).get("boolean")
        if workflow_written:
            await engine.sparql(
                graph,
                "update",
                f"DELETE {{ GRAPH <{user_rdf}> {{ <{subject}> ?p ?o }} }} "
                f"WHERE {{ GRAPH <{user_rdf}> {{ <{subject}> ?p ?o }} }};\n"
                f"INSERT DATA {{ GRAPH <{user_rdf}> {{ <{subject}> a <{WF}Workflow> ; "
                f"{pattern} . }} }}",
            )

        ingest = await engine.post(
            f"/emporium/ingest/{graph}",
            {
                "vocab": "workflow",
                "payload": {"kind": "generic", "records": ingest_records(graph, source_digest)},
            },
        )
        return SetupReport(
            graph=graph,
            graph_created=not exists,
            source_written=source_written,
            workflow_written=workflow_written,
            ingest=(ingest or {}).get("summary", ingest or {}),
            digest=source_digest,
        )


def engine_from_profile(profile: Path) -> tuple[str, str]:
    """The running engine's address and the owner's key, from the profile (owner-only files)."""
    loopback = json.loads((profile / "loopback.json").read_text(encoding="utf-8"))
    url = loopback.get("apiUrl") or loopback.get("api_url")
    key = json.loads((profile / "selfhost-key.json").read_text(encoding="utf-8"))["key"]
    if not url:
        raise SetupError("the profile's loopback.json names no engine address; is it running?")
    return str(url), str(key)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="grapevine local-setup", description=__doc__)
    parser.add_argument("--profile", type=Path, required=True, help="the Sophia profile folder")
    parser.add_argument("--graph", default="grapevine")
    args = parser.parse_args(argv)
    url, key = engine_from_profile(args.profile)
    report = asyncio.run(local_setup(url, key, args.graph))
    print(json.dumps(report.__dict__, indent=2))
    return 0
