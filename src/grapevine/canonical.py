from __future__ import annotations

import hashlib
import json
from typing import Any


def canonical_json(value: Any) -> bytes:
    """Encode JSON with the byte-stable contract used for identities and receipts."""

    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def content_subject(kind: str, value: Any) -> str:
    return f"urn:sophia:grapevine:{kind}:sha256:{sha256_bytes(canonical_json(value))}"


def milliseconds_to_rfc3339(value: int) -> str:
    from datetime import UTC, datetime

    return (
        datetime.fromtimestamp(value / 1000, tz=UTC)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )
