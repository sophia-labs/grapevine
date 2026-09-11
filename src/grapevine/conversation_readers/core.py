from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from grapevine.canonical import canonical_json, sha256_bytes

MAX_ARTIFACT_BYTES = 16 * 1024 * 1024
MAX_RECORDS = 20_000
MAX_DEPTH = 64
SCHEMA = "sophia.conversation-archive.v1"
PRINCIPAL = re.compile(r"^(user|agent|service|organization):[A-Za-z0-9_.@:-]{1,192}$")
SECRET_KEYS = frozenset(
    {
        "authorization", "proxyauthorization", "apikey", "accesstoken", "refreshtoken",
        "idtoken", "sessiontoken", "clientsecret", "password", "secret", "cookie",
        "setcookie", "mcpauth", "llmauth",
    }
)
SECRET_TEXT = re.compile(r"(?i)(?:\bbearer\s+\S+|\bsk-[A-Za-z0-9_-]{12,})")


class ReaderHold(ValueError):
    """A bounded refusal; the code never includes source content or credentials."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise ReaderHold("duplicate-json-key")
        value[key] = item
    return value


def _nonfinite(_: str) -> None:
    raise ReaderHold("nonfinite-json-number")


def decode(raw: bytes) -> Any:
    if not isinstance(raw, bytes) or len(raw) > MAX_ARTIFACT_BYTES:
        raise ReaderHold("source-byte-budget")
    try:
        value = json.loads(raw, object_pairs_hook=_unique_object, parse_constant=_nonfinite)
        _depth(value)
        return value
    except ReaderHold:
        raise
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise ReaderHold("malformed-source-json") from exc


def _depth(value: Any, level: int = 0) -> None:
    if level > MAX_DEPTH:
        raise ReaderHold("source-depth-budget")
    if isinstance(value, dict):
        for item in value.values():
            _depth(item, level + 1)
    elif isinstance(value, list):
        for item in value:
            _depth(item, level + 1)


def obj(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ReaderHold("source-object-required")
    return value


def text(value: Any) -> str:
    if not isinstance(value, str) or not value or len(value) > 4096:
        raise ReaderHold("source-key-required")
    if any(ord(char) < 32 for char in value) or SECRET_TEXT.search(value):
        raise ReaderHold("unsafe-source-key")
    return value


def locator(value: Any) -> str:
    value = text(value)
    # An opaque relative custody address, not a URL, grant, or local absolute path.
    if value.startswith(("/", "\\")) or "://" in value or "?" in value:
        raise ReaderHold("unsafe-source-locator")
    if any(part in {".", ".."} for part in value.replace("\\", "/").split("/")):
        raise ReaderHold("unsafe-source-locator")
    return value


def source_ref(artifact: bytes, artifact_locator: str, record: bytes, record_locator: str) -> dict:
    return {
        "artifactSha256": sha256_bytes(artifact),
        "artifactLocator": locator(artifact_locator),
        "recordSha256": sha256_bytes(record),
        "recordLocator": locator(record_locator),
    }


def identity(
    instance: str, native_id: str, basis: str = "native-id", *, namespace: str = "opencode"
) -> dict:
    if basis not in {"native-id", "record-locator"}:
        raise ReaderHold("identity-basis")
    return {
        "namespace": text(namespace),
        "instance": text(instance),
        "identityBasis": basis,
        "nativeId": text(native_id),
    }


def entity_id(kind: str, source: dict) -> str:
    if kind not in {"conversation", "message", "part"}:
        raise ReaderHold("entity-kind")
    parts = [
        "sophia.conversation-id.v1", source["namespace"], source["instance"], kind,
        source["identityBasis"], source["nativeId"],
    ]
    return f"urn:sophia:conversation-archive:{kind}:{sha256_bytes(canonical_json(parts))}"


@dataclass(frozen=True)
class ScopeBinding:
    """Exact independently supplied source mapping, not authority discovered in a chat.

    Reading this mapping does not authenticate it. The native consumer must check
    the current caller and independently admitted mapping before any disclosure.
    """

    raw: bytes
    artifact_locator: str

    def validated(self, *, namespace: str = "opencode") -> tuple[dict, dict]:
        value = obj(decode(self.raw))
        if set(value) != {"schema", "source", "ownerPrincipal", "graphId", "audience"}:
            raise ReaderHold("scope-binding-shape")
        if value["schema"] != "sophia.conversation-source-binding.v1":
            raise ReaderHold("scope-binding-version")
        source = obj(value["source"])
        if source != identity(
            source.get("instance"), source.get("nativeId"), namespace=namespace
        ):
            raise ReaderHold("scope-source-identity")
        owner = text(value["ownerPrincipal"])
        if not PRINCIPAL.fullmatch(owner):
            raise ReaderHold("owner-principal-required")
        text(value["graphId"])
        if value["audience"] != {"kind": "owner-only", "ownerPrincipal": owner}:
            raise ReaderHold("unresolved-or-shared-audience")
        proof = source_ref(self.raw, self.artifact_locator, self.raw, "binding")
        return value, proof


def _secret_key(key: str) -> bool:
    return re.sub(r"[^a-z0-9]", "", key.lower()) in SECRET_KEYS


def _secret_string(value: str) -> bool:
    if SECRET_TEXT.search(value):
        return True
    if "://" not in value:
        return False
    try:
        parsed = urlsplit(value)
        return bool(parsed.username or parsed.password) or any(
            _secret_key(key) for key, _ in parse_qsl(parsed.query)
        )
    except ValueError:
        return True


def redact(value: Any, path: str = "") -> tuple[Any, list[dict]]:
    """Remove known credential containers/values; originals stay outside this output.

    This is a deterministic structural policy, not a claim to discover arbitrary
    secrets pasted into natural-language text. Corpus publication requires review.
    """
    redactions: list[dict] = []

    def marker(location: str) -> str:
        redactions.append({"reason": "credential-excluded", "sourceLocator": location or "/"})
        return "[credential excluded; retained in restricted source custody]"

    def visit(item: Any, current: str) -> Any:
        if isinstance(item, dict):
            out = {}
            for key, child in item.items():
                child_path = current + "/" + key.replace("~", "~0").replace("/", "~1")
                out[key] = marker(child_path) if _secret_key(key) else visit(child, child_path)
            return out
        if isinstance(item, list):
            return [visit(child, f"{current}/{index}") for index, child in enumerate(item)]
        if isinstance(item, str) and _secret_string(item):
            return marker(current)
        return item

    return visit(value, path), redactions


def canonical_archive_bytes(archive: dict) -> bytes:
    """Deterministic reader bytes. Digest these exact bytes, not reserialized floats."""
    return canonical_json(archive) + b"\n"
