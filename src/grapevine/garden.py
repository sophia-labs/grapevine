from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import aiohttp

from .events import SourceEvent
from .projector import ProjectionPacket
from .rdf import RdfBundle, diff, materialize, parse_construct_graph

OWNER_RE = re.compile(r"^(?:user|agent|service|organization):[^/\s]{1,256}$")
ON_BEHALF_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
ROLE_RANK = {"viewer": 0, "editor": 1, "owner": 2}


class GardenError(RuntimeError):
    def __init__(self, message: str, *, status: int | None = None, code: str | None = None):
        super().__init__(message)
        self.status = status
        self.code = code


# The engine's answer while Sophia Compute is not up: 503 (not running) or 502 (running, not yet
# answering). Grapevine waits for it, within a bound, instead of failing the turn.
COMPUTE_NOT_READY = {502, 503}
log = logging.getLogger(__name__)


@dataclass(frozen=True)
class PublishReceipt:
    source_additions: int
    derived_additions: int
    derived_removals: int
    projection_subject: str


class GardenClient:
    """Owner-scoped cloud-2 client; access never provisions a graph."""

    def __init__(
        self,
        base_url: str,
        *,
        service_token: str,
        on_behalf_of: str | None,
        owner_principal: str,
        graph_id: str,
        activation_timeout_seconds: float = 300,
        compute_wait_seconds: float = 120,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        if not base_url.startswith("https://") and not base_url.startswith("http://127.0.0.1"):
            raise ValueError("Garden gateway must use HTTPS outside loopback")
        if not service_token:
            raise ValueError("Garden service token is required")
        if not OWNER_RE.fullmatch(owner_principal):
            raise ValueError("graph owner principal is invalid")
        # None: a local engine. The bearer is the identity; no on-behalf-of header is sent.
        if on_behalf_of is not None and not ON_BEHALF_RE.fullmatch(on_behalf_of):
            raise ValueError("on-behalf-of identity is invalid")
        self.base_url = base_url.rstrip("/")
        self.owner_principal = owner_principal
        self.graph_id = graph_id
        self.route_prefix = f"/o/{quote(owner_principal, safe=':')}/g/{quote(graph_id, safe='')}"
        self.activation_timeout_seconds = activation_timeout_seconds
        self.compute_wait_seconds = compute_wait_seconds
        self._headers = {
            "authorization": f"Bearer {service_token}",
            "accept": "application/json",
            "content-type": "application/json",
            "user-agent": "Sophia-Grapevine/0.1",
        }
        if on_behalf_of is not None:
            self._headers["x-pn-on-behalf-of"] = on_behalf_of
        self._session = session
        self._owns_session = session is None

    @staticmethod
    async def local_owner(
        base_url: str, *, token: str, session: aiohttp.ClientSession | None = None
    ) -> str:
        """The owner of every graph on a local engine: ``subject`` of ``/me/capabilities``."""
        if not base_url.startswith("http://127.0.0.1"):
            raise ValueError("a local engine is reached on loopback")
        own = session is None
        client = session or aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30))
        try:
            async with client.get(
                f"{base_url.rstrip('/')}/me/capabilities",
                headers={"authorization": f"Bearer {token}", "accept": "application/json"},
            ) as response:
                payload = await _json_response(response)
                if response.status >= 400:
                    raise GardenError(f"GET /me/capabilities returned HTTP {response.status}")
        finally:
            if own:
                await client.close()
        subject = payload.get("subject") if isinstance(payload, Mapping) else None
        engine = payload.get("engine") if isinstance(payload, Mapping) else None
        if not isinstance(engine, Mapping) or engine.get("kind") != "local":
            raise GardenError("the engine at GARDEN_LOOPBACK_API_URL is not a local engine")
        if not isinstance(subject, str) or not OWNER_RE.fullmatch(subject):
            raise GardenError("the local engine named no owner principal")
        return subject

    async def __aenter__(self) -> GardenClient:
        await self.start()
        return self

    async def __aexit__(self, *_args: object) -> None:
        await self.close()

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60))

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def bind(self, *, minimum_role: str = "editor") -> str:
        if minimum_role not in {"viewer", "editor"}:
            raise ValueError("minimum role must be viewer or editor")
        response = await self._post(
            "/control/mcp",
            {
                "jsonrpc": "2.0",
                "id": f"grapevine-discover:{self.graph_id}",
                "method": "tools/call",
                "params": {"name": "list_graphs", "arguments": {}},
            },
            activation_retry=False,
        )
        graphs = _mcp_payload(response)
        entries = graphs if isinstance(graphs, list) else graphs.get("graphs", [])
        role: str | None = None
        for entry in entries:
            if not isinstance(entry, Mapping):
                continue
            entry_graph = entry.get("graphId", entry.get("graph_id", entry.get("id")))
            entry_owner = entry.get("ownerPrincipal", entry.get("owner_principal"))
            if entry_graph == self.graph_id and entry_owner == self.owner_principal:
                candidate = entry.get("role", entry.get("effectiveRole", "viewer"))
                if isinstance(candidate, str) and candidate.lower() in ROLE_RANK:
                    role = candidate.lower()
        if role is None:
            raise GardenError("the exact owner-scoped Grapevine graph is not visible")
        if ROLE_RANK[role] < ROLE_RANK[minimum_role]:
            raise GardenError(f"Grapevine graph requires {minimum_role} access; found {role}")
        await self._activate()
        return role

    async def publish(
        self,
        events: list[SourceEvent],
        packet: ProjectionPacket,
        *,
        dry_run: bool = False,
        source: str = "zulip",
    ) -> PublishReceipt:
        bundle = materialize(events, packet, lane=source)
        current_source = await self._survey(bundle.source_graph_iri)
        current_derived = await self._survey(bundle.derived_graph_iri)
        _assert_source_subjects_compatible(bundle, current_source)
        planned = diff(bundle, current_source=current_source, current_derived=current_derived)
        if not dry_run:
            update = planned.sparql_update(
                source_graph=bundle.source_graph_iri,
                derived_graph=bundle.derived_graph_iri,
            )
            if update:
                await self._post(
                    f"{self.route_prefix}/api/sparql/update",
                    {"update": update},
                )
            applied_source = await self._survey(bundle.source_graph_iri)
            applied_derived = await self._survey(bundle.derived_graph_iri)
            if not bundle.source.issubset(applied_source) or applied_derived != bundle.derived:
                raise GardenError("Garden projection reread did not match the published generation")
        return PublishReceipt(
            source_additions=len(planned.source_additions),
            derived_additions=len(planned.derived_additions),
            derived_removals=len(planned.derived_removals),
            projection_subject=packet.subject,
        )

    async def select(self, query: str) -> list[dict[str, str]]:
        """A SPARQL SELECT through the door; each row's terms as plain text (IRIs without their
        brackets, literals without quotes or datatype)."""
        response = await self._post(f"{self.route_prefix}/api/sparql/query", {"query": query})
        rows = response.get("rows", []) if isinstance(response, Mapping) else []
        return [
            {name: term_text(value) for name, value in row.items()}
            for row in rows
            if isinstance(row, Mapping)
        ]

    async def update(self, update: str) -> None:
        await self._post(f"{self.route_prefix}/api/sparql/update", {"update": update})

    async def invoke_operation(self, operation_id: str, body: Mapping[str, Any]) -> Any:
        """Run a graph Operation through the engine's door. While Sophia Compute is not ready
        (502 or 503) wait and try again, up to ``compute_wait_seconds``, saying so."""
        path = f"{self.route_prefix}/operations/{quote(operation_id, safe='.')}/invoke"
        deadline = time.monotonic() + self.compute_wait_seconds
        delay = 1.0
        while True:
            try:
                return await self._post(path, body)
            except GardenError as error:
                if error.status not in COMPUTE_NOT_READY or time.monotonic() + delay > deadline:
                    raise
                log.warning(
                    "operation %s: Sophia Compute is not ready (HTTP %s %s); trying again in %.0fs",
                    operation_id,
                    error.status,
                    error.code or "",
                    delay,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10.0)

    async def _survey(self, graph_iri: str) -> frozenset[str]:
        response = await self._post(
            f"{self.route_prefix}/api/sparql/query",
            {
                "query": "CONSTRUCT { ?subject ?predicate ?object } WHERE { "
                f"GRAPH <{graph_iri}> {{ ?subject ?predicate ?object }} }}"
            },
        )
        if not isinstance(response, Mapping) or response.get("warnings"):
            raise GardenError("Garden graph survey was truncated or invalid")
        graph = response.get("graph")
        if graph is not None and not isinstance(graph, str):
            raise GardenError("Garden graph survey omitted its graph text")
        return parse_construct_graph(graph)

    async def _activate(self) -> None:
        response = await self._post(
            f"{self.route_prefix}/activate", {}, activation_retry=False, allow_202=True
        )
        if isinstance(response, Mapping) and response.get("status") in {"active", "ready"}:
            return
        poll = _poll_path(response)
        if poll is None:
            return
        deadline = time.monotonic() + self.activation_timeout_seconds
        while time.monotonic() < deadline:
            status = await self._get(poll)
            if isinstance(status, Mapping) and status.get("status") in {"active", "ready"}:
                return
            if isinstance(status, Mapping) and status.get("status") in {"failed", "error"}:
                raise GardenError("Garden graph activation failed")
            await asyncio.sleep(0.25)
        raise GardenError("Garden graph activation timed out")

    async def _post(
        self,
        path: str,
        body: Mapping[str, Any],
        *,
        activation_retry: bool = True,
        allow_202: bool = False,
    ) -> Any:
        await self.start()
        assert self._session is not None
        deadline = time.monotonic() + self.activation_timeout_seconds
        while True:
            async with self._session.post(
                f"{self.base_url}{path}", headers=self._headers, json=body
            ) as response:
                payload = await _json_response(response)
                if response.status == 202 and activation_retry:
                    poll = _poll_path(payload)
                    if poll is None:
                        raise GardenError(f"POST {path} returned an unpollable activation response")
                    await self._wait_poll(poll, deadline)
                    continue
                if response.status == 202 and allow_202:
                    return payload
                if response.status >= 400:
                    raise GardenError(
                        f"POST {path} returned HTTP {response.status}",
                        status=response.status,
                        code=_error_code(payload),
                    )
                return payload

    async def _get(self, path: str) -> Any:
        await self.start()
        assert self._session is not None
        async with self._session.get(f"{self.base_url}{path}", headers=self._headers) as response:
            payload = await _json_response(response)
            if response.status >= 400:
                raise GardenError(f"GET {path} returned HTTP {response.status}")
            return payload

    async def _wait_poll(self, path: str, deadline: float) -> None:
        while time.monotonic() < deadline:
            result = await self._get(path)
            if isinstance(result, Mapping) and result.get("status") in {"active", "ready"}:
                return
            if isinstance(result, Mapping) and result.get("status") in {"failed", "error"}:
                raise GardenError("Garden graph activation failed")
            await asyncio.sleep(0.25)
        raise GardenError("Garden graph activation timed out")


def term_text(value: Any) -> str:
    """An RDF term from a SELECT row as plain text."""
    if isinstance(value, Mapping):
        value = value.get("value", "")
    text = str(value)
    if text.startswith("<") and text.endswith(">"):
        return text[1:-1]
    if text.startswith('"'):
        end = text.rfind('"')
        if end > 0:
            return json.loads(text[: end + 1]) if "\\" in text[: end + 1] else text[1:end]
    return text


def _error_code(payload: Any) -> str | None:
    error = payload.get("error") if isinstance(payload, Mapping) else None
    code = error.get("code") if isinstance(error, Mapping) else None
    return code if isinstance(code, str) else None


async def _json_response(response: aiohttp.ClientResponse) -> Any:
    raw = await response.content.read(2 * 1024 * 1024 + 1)
    if len(raw) > 2 * 1024 * 1024:
        raise GardenError("Garden response exceeded 2 MiB")
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise GardenError("Garden returned a non-JSON response") from error


def _mcp_payload(response: Any) -> Any:
    if not isinstance(response, Mapping):
        raise GardenError("Garden control MCP response is invalid")
    if response.get("error") is not None:
        raise GardenError("Garden control MCP returned an error")
    result = response.get("result")
    if not isinstance(result, Mapping) or result.get("isError") is True:
        raise GardenError("Garden list_graphs failed")
    structured = result.get("structuredContent")
    if structured is not None:
        return structured
    content = result.get("content")
    if not isinstance(content, list):
        raise GardenError("Garden list_graphs omitted content")
    text = "\n".join(
        str(item["text"])
        for item in content
        if isinstance(item, Mapping) and isinstance(item.get("text"), str)
    )
    try:
        return json.loads(text)
    except json.JSONDecodeError as error:
        raise GardenError("Garden list_graphs content is not JSON") from error


def _poll_path(value: Any) -> str | None:
    if not isinstance(value, Mapping):
        return None
    candidate = value.get("pollUrl", value.get("poll_url", value.get("statusUrl")))
    if not isinstance(candidate, str) or not candidate.startswith("/") or "\n" in candidate:
        return None
    return candidate


def _assert_source_subjects_compatible(bundle: RdfBundle, current: frozenset[str]) -> None:
    by_subject: dict[str, set[str]] = {}
    for triple in bundle.source:
        subject = triple.split(">", 1)[0] + ">"
        by_subject.setdefault(subject, set()).add(triple)
    for subject, expected in by_subject.items():
        observed = {triple for triple in current if triple.startswith(subject + " ")}
        if observed and observed != expected:
            raise GardenError("immutable Garden source-event subject has conflicting RDF")
