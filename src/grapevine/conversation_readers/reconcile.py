"""Non-mutating overlap report; never select a winner or infer a deletion."""
from __future__ import annotations

from grapevine.canonical import canonical_json, sha256_bytes

from .core import SCHEMA, ReaderHold, decode, entity_id, identity, obj


def _identity(value: dict) -> dict:
    value = obj(value)
    if value != identity(value.get("instance"), value.get("nativeId"),
                         value.get("identityBasis"), namespace=value.get("namespace")):
        raise ReaderHold("reconcile-source-identity")
    return value


def compare_observations(left: bytes, right: bytes) -> dict:
    """Compare two already-authorized reader outputs in the EXACT same realm.

    Matching visible content is weaker than matching source revisions. Both raw
    archives/custody stay intact; owner mappings and arbitrary archive input still
    require native validation. Missing records are observations, never deletes.
    """
    a, b = obj(decode(left)), obj(decode(right))
    for value in (a, b):
        if value.get("schema") != SCHEMA:
            raise ReaderHold("reconcile-archive-schema")
        audience = obj(value.get("audience"))
        if not isinstance(audience.get("evidence"), list) or not audience["evidence"]:
            raise ReaderHold("reconcile-audience")
        if audience != {
            "kind": "owner-only", "ownerPrincipal": value.get("ownerPrincipal"),
            "evidence": audience["evidence"],
        }:
            raise ReaderHold("reconcile-audience")
        if value.get("conversationId") != entity_id("conversation", _identity(value.get("source"))):
            raise ReaderHold("reconcile-conversation-id")
    if any(a.get(key) != b.get(key) for key in (
        "source", "conversationId", "ownerPrincipal", "graphId"
    )):
        raise ReaderHold("reconcile-exact-source-and-owner-required")

    def messages(value):
        rows = value.get("messages")
        if not isinstance(rows, list):
            raise ReaderHold("reconcile-messages")
        result = {}
        for row in rows:
            row = obj(row)
            key = row.get("messageId")
            if not isinstance(key, str) or key in result or key != entity_id(
                "message", _identity(row.get("source"))
            ):
                raise ReaderHold("reconcile-message-id")
            if any(row["source"][field] != value["source"][field]
                   for field in ("namespace", "instance")):
                raise ReaderHold("reconcile-message-realm")
            result[key] = row
        return result

    def visible(row):
        # Keep order, content, role, observed timestamp, branch and deletion state.
        # Only custody addresses are excluded. Unknown parts/marks remain content.
        result = {key: value for key, value in row.items()
                  if key not in {"sourceRef", "deletionSourceRef", "parts"}}
        result["parts"] = [{key: value for key, value in part.items() if key != "sourceRef"}
                           for part in row.get("parts", [])]
        return sha256_bytes(canonical_json(result))

    first, second = messages(a), messages(b)
    overlaps = []
    for key in sorted(set(first) & set(second)):
        one, two = first[key], second[key]
        if canonical_json(one) == canonical_json(two):
            disposition = "same-projection-and-references"
        elif visible(one) == visible(two):
            disposition = "same-visible-content-distinct-custody"
        else:
            disposition = "different-observations-retain-both"
        overlaps.append({"messageId": key, "disposition": disposition})
    return {
        "schema": "sophia.conversation-overlap-report.v1",
        "conversationId": a["conversationId"],
        "leftArtifactSha256": sha256_bytes(left), "rightArtifactSha256": sha256_bytes(right),
        "overlaps": overlaps,
        "observedOnlyLeft": sorted(set(first) - set(second)),
        "observedOnlyRight": sorted(set(second) - set(first)),
        "messageOrderEqual": list(first) == list(second),
        "sourceRecordsEqual": a.get("revision") == b.get("revision"),
        "titleEqual": a.get("title") == b.get("title"),
        "parentConversationEqual": a.get("parentConversationId") == b.get("parentConversationId"),
        "automaticMerge": False, "absenceMeansDeletion": False,
        "authorOrAgentSynthesis": False,
    }
