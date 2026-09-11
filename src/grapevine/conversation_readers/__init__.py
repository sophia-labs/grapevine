"""Effect-free, source-qualified historical conversation readers.

No provider, database, filesystem, graph, or runtime effect is performed here.
The caller retains the exact input bytes in private custody independently.
"""

from .core import ReaderHold, ScopeBinding, canonical_archive_bytes
from .opencode import read_legacy_json_export, read_sqlite_export, unsupported_flat_rdf
from .zulip import read_grapevine_snapshot

__all__ = [
    "ReaderHold",
    "ScopeBinding",
    "canonical_archive_bytes",
    "read_legacy_json_export",
    "read_grapevine_snapshot",
    "read_sqlite_export",
    "unsupported_flat_rdf",
]
