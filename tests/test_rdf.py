from __future__ import annotations

from grapevine.projector import AgentBinding, project
from grapevine.rdf import PROV, diff, materialize


def test_rdf_projection_has_source_provenance_and_agent_links(source_events):
    binding = AgentBinding(42, "urn:sophia:agent:sophia")
    packet = project(source_events, agent_bindings=[binding])
    bundle = materialize(source_events, packet)
    assert any("ZulipSourceEvent" in triple for triple in bundle.source)
    assert any(f"<{PROV}wasDerivedFrom>" in triple for triple in bundle.derived)
    assert any(
        "addressesAgent" in triple and binding.agent_ref in triple for triple in bundle.derived
    )
    first = diff(bundle)
    assert len(first.source_additions) == len(bundle.source)
    assert len(first.derived_additions) == len(bundle.derived)
    assert not first.derived_removals
    replay = diff(bundle, current_source=bundle.source, current_derived=bundle.derived)
    assert not replay.sparql_update(
        source_graph=bundle.source_graph_iri,
        derived_graph=bundle.derived_graph_iri,
    )
