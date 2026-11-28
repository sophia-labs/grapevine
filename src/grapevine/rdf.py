from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from .canonical import canonical_json
from .events import SourceEvent
from .projector import PROJECTION_DEFINITION, ProjectionPacket

RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
PROV = "http://www.w3.org/ns/prov#"
GV = "http://mnemosyne.dev/grapevine#"
XSD = "http://www.w3.org/2001/XMLSchema#"


@dataclass(frozen=True)
class RdfBundle:
    source_graph_iri: str
    derived_graph_iri: str
    source: frozenset[str]
    derived: frozenset[str]


@dataclass(frozen=True)
class RdfDiff:
    source_additions: frozenset[str]
    derived_additions: frozenset[str]
    derived_removals: frozenset[str]

    def sparql_update(self, *, source_graph: str, derived_graph: str) -> str:
        sections: list[str] = []
        if self.derived_removals:
            sections.append(_data_block("DELETE DATA", derived_graph, self.derived_removals))
        if self.source_additions:
            sections.append(_data_block("INSERT DATA", source_graph, self.source_additions))
        if self.derived_additions:
            sections.append(_data_block("INSERT DATA", derived_graph, self.derived_additions))
        return ";\n".join(sections)


def source_graph_iri(graph_id: str, source: str = "zulip") -> str:
    """The append-only source lane: ``…:source:zulip``, or ``…:source:matrix`` for Matrix."""
    if source not in {"zulip", "matrix"}:
        raise ValueError(f"unknown Grapevine source lane: {source}")
    return f"urn:mnemosyne:local:graph:{graph_id}:source:{source}"


def derived_graph_iri(graph_id: str) -> str:
    return f"urn:mnemosyne:local:graph:{graph_id}:derived:grapevine"


def materialize(
    events: Iterable[SourceEvent], packet: ProjectionPacket, *, lane: str = "zulip"
) -> RdfBundle:
    ordered = list(events)
    graph_id = str(packet.packet["graph_id"])
    source: set[str] = set()
    for event in ordered:
        subject = event.source_ref
        source.update(
            {
                _triple(subject, RDF_TYPE, f"{GV}{lane.title()}SourceEvent", iri_object=True),
                _triple(subject, f"{GV}eventId", event.event_id),
                _triple(subject, f"{GV}kind", event.kind),
                _triple(subject, f"{GV}nativeCursor", event.native_cursor),
                _triple(subject, f"{GV}witness", event.witness),
                _typed_triple(subject, f"{GV}sequence", event.seq, "integer"),
                _typed_triple(subject, f"{GV}observedAtMs", event.observed_at_ms, "integer"),
                _triple(
                    subject,
                    f"{GV}canonicalEvent",
                    canonical_json(event.as_dict()).decode("utf-8"),
                ),
                _triple(subject, f"{GV}sha256", event.digest),
            }
        )

    derived: set[str] = set()
    snapshot = packet.packet["source_snapshot"]
    if not isinstance(snapshot, Mapping):
        raise TypeError("projection packet source_snapshot must be an object")
    derived.update(_object_triples(snapshot, packet.subject))
    derived.update(_object_triples(packet.packet, packet.subject))
    for record in packet.records:
        derived.update(_object_triples(record, packet.subject))
    return RdfBundle(
        source_graph_iri=source_graph_iri(graph_id, lane),
        derived_graph_iri=derived_graph_iri(graph_id),
        source=frozenset(source),
        derived=frozenset(derived),
    )


def diff(
    bundle: RdfBundle,
    *,
    current_source: Iterable[str] = (),
    current_derived: Iterable[str] = (),
) -> RdfDiff:
    source = frozenset(current_source)
    derived = frozenset(current_derived)
    source_conflicts = source - bundle.source
    # Existing immutable source triples are allowed to be a strict subset while
    # a batch is being appended. Any triple for one of this batch's subjects that
    # disagrees is caught by the caller's subject reread before this diff.
    _ = source_conflicts
    return RdfDiff(
        source_additions=bundle.source - source,
        derived_additions=bundle.derived - derived,
        derived_removals=derived - bundle.derived,
    )


def parse_construct_graph(value: str | None) -> frozenset[str]:
    if value is None or not value.strip():
        return frozenset()
    triples: set[str] = set()
    for raw in value.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or line.startswith("@prefix"):
            continue
        if not line.endswith("."):
            raise ValueError("Garden CONSTRUCT graph returned an unsupported serialization")
        triples.add(line)
    return frozenset(triples)


def _object_triples(value: Mapping[str, Any], evaluation_subject: str) -> set[str]:
    subject = value.get("subject")
    object_type = value.get("object_type")
    if not isinstance(subject, str) or not subject.startswith("urn:"):
        return set()
    if not isinstance(object_type, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9]*", object_type):
        raise ValueError("Meaningful Object object_type is invalid")
    triples = {
        _triple(subject, RDF_TYPE, f"{GV}{object_type}", iri_object=True),
        _typed_triple(
            subject,
            f"{GV}schemaVersion",
            int(value.get("schema_version", 1)),
            "integer",
        ),
        _triple(subject, f"{GV}projectionDefinition", PROJECTION_DEFINITION, iri_object=True),
        _triple(subject, f"{PROV}wasGeneratedBy", evaluation_subject, iri_object=True),
        _triple(subject, f"{GV}canonicalObject", canonical_json(value).decode("utf-8")),
    }
    evidence = value.get("evidence")
    if isinstance(evidence, Mapping):
        snapshot = evidence.get("source_snapshot")
        if isinstance(snapshot, str) and snapshot.startswith("urn:"):
            triples.add(_triple(subject, f"{PROV}wasDerivedFrom", snapshot, iri_object=True))
        for event_id in evidence.get("event_ids", []):
            if isinstance(event_id, str):
                triples.add(
                    _triple(
                        subject,
                        f"{PROV}wasDerivedFrom",
                        f"urn:sophia:grapevine:source-event:{event_id}",
                        iri_object=True,
                    )
                )
    for field in ("agent_ref", "sender_agent_ref"):
        agent_ref = value.get(field)
        if isinstance(agent_ref, str) and agent_ref.startswith("urn:"):
            predicate = "embodiesAgent" if field == "agent_ref" else "senderAgent"
            triples.add(_triple(subject, f"{GV}{predicate}", agent_ref, iri_object=True))
    for agent_ref in value.get("addressed_agent_refs", []):
        if isinstance(agent_ref, str) and agent_ref.startswith("urn:"):
            triples.add(_triple(subject, f"{GV}addressesAgent", agent_ref, iri_object=True))
    return triples


def _data_block(operation: str, graph: str, triples: Iterable[str]) -> str:
    return f"{operation} {{ GRAPH <{graph}> {{\n" + "\n".join(sorted(triples)) + "\n} }"


def _triple(subject: str, predicate: str, value: str, *, iri_object: bool = False) -> str:
    obj = f"<{value}>" if iri_object else _literal(value)
    return f"<{subject}> <{predicate}> {obj} ."


def _typed_triple(subject: str, predicate: str, value: int, datatype: str) -> str:
    return f'<{subject}> <{predicate}> "{value}"^^<{XSD}{datatype}> .'


def _literal(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)
