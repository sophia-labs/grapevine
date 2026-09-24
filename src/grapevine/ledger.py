from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

from .canonical import canonical_json, sha256_bytes
from .events import SourceEvent, subject_time_uses_observation
from .identity import IdentityLink


class SourceConflict(RuntimeError):
    """One native Zulip address was observed with different immutable bytes."""


@dataclass(frozen=True)
class CommitReceipt:
    event_id: str
    digest: str
    replay: bool


@dataclass(frozen=True)
class QueueCursor:
    queue_id: str
    witness: str
    last_event_id: int
    feature_level: int


@dataclass(frozen=True)
class OutboundReceipt:
    cognito_sub: str
    client_nonce: str
    request_sha256: str
    state: str
    zulip_message_id: int | None


@dataclass(frozen=True)
class AgentTurnReceipt:
    event_id: str
    agent_ref: str
    request_sha256: str
    state: str
    plan_sha256: str | None
    zulip_message_id: int | None


class EventLedger:
    """Crash-safe append-only source ledger plus transient Zulip queue cursor.

    The event table is authority. Queue state is only a resume hint: an expired
    queue is replaced and reconciled through bounded history backfill.
    """

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._connection = sqlite3.connect(path, check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        with self._connection:
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.execute("PRAGMA synchronous=FULL")
            self._connection.execute("PRAGMA foreign_keys=ON")
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS source_events (
                    event_id TEXT PRIMARY KEY,
                    native_cursor TEXT NOT NULL UNIQUE,
                    witness TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    subject_at_ms INTEGER NOT NULL,
                    observed_at_ms INTEGER NOT NULL,
                    canonical_json TEXT NOT NULL,
                    sha256 TEXT NOT NULL UNIQUE,
                    committed_at_ms INTEGER NOT NULL
                ) STRICT
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS identity_links (
                    cognito_sub TEXT PRIMARY KEY,
                    cognito_email TEXT NOT NULL,
                    zulip_user_id INTEGER NOT NULL UNIQUE,
                    zulip_api_email TEXT NOT NULL,
                    linked_at_ms INTEGER NOT NULL
                ) STRICT
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS outbound_messages (
                    cognito_sub TEXT NOT NULL,
                    client_nonce TEXT NOT NULL,
                    request_sha256 TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('pending', 'sent')),
                    zulip_message_id INTEGER,
                    created_at_ms INTEGER NOT NULL,
                    updated_at_ms INTEGER NOT NULL,
                    PRIMARY KEY (cognito_sub, client_nonce)
                ) STRICT
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS agent_turns (
                    event_id TEXT NOT NULL,
                    agent_ref TEXT NOT NULL,
                    request_sha256 TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN
                        ('offered', 'planned', 'sent', 'no_action', 'needs_human')),
                    plan_json TEXT,
                    plan_sha256 TEXT,
                    zulip_message_id INTEGER,
                    created_at_ms INTEGER NOT NULL,
                    updated_at_ms INTEGER NOT NULL,
                    PRIMARY KEY (event_id, agent_ref)
                ) STRICT
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS service_state (
                    key TEXT PRIMARY KEY,
                    value_json TEXT NOT NULL,
                    updated_at_ms INTEGER NOT NULL
                ) STRICT
                """
            )
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_source_order "
                "ON source_events(witness, seq, event_id)"
            )

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def append(self, event: SourceEvent, *, now_ms: int | None = None) -> CommitReceipt:
        event.validate()
        body = canonical_json(event.as_dict())
        digest = sha256_bytes(body)
        committed_at = now_ms or int(time.time() * 1000)
        with self._lock, self._connection:
            existing = self._connection.execute(
                "SELECT event_id, sha256 FROM source_events WHERE native_cursor = ?",
                (event.native_cursor,),
            ).fetchone()
            if existing is not None:
                if existing["event_id"] != event.event_id or existing["sha256"] != digest:
                    raise SourceConflict(
                        "immutable Zulip native cursor has conflicting source evidence"
                    )
                return CommitReceipt(event.event_id, digest, replay=True)
            by_identity = self._connection.execute(
                "SELECT native_cursor, sha256 FROM source_events WHERE event_id = ?",
                (event.event_id,),
            ).fetchone()
            if by_identity is not None:
                if (
                    by_identity["native_cursor"] != event.native_cursor
                    or by_identity["sha256"] != digest
                ):
                    raise SourceConflict("Grapevine event identity collision")
                return CommitReceipt(event.event_id, digest, replay=True)
            self._connection.execute(
                """
                INSERT INTO source_events
                    (event_id, native_cursor, witness, seq, kind, subject_at_ms,
                     observed_at_ms, canonical_json, sha256, committed_at_ms)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    event.native_cursor,
                    event.witness,
                    event.seq,
                    event.kind,
                    event.subject_at_ms,
                    event.observed_at_ms,
                    body.decode("utf-8"),
                    digest,
                    committed_at,
                ),
            )
        reread = self.get(event.event_id)
        if reread is None or reread.digest != digest:
            raise RuntimeError("source event did not survive its durable reread")
        return CommitReceipt(event.event_id, digest, replay=False)

    def append_all(self, events: Iterable[SourceEvent]) -> list[CommitReceipt]:
        return [self.append(event) for event in events]

    def append_observation(self, event: SourceEvent) -> CommitReceipt:
        """Keep the first observation when the same native testimony is seen again.

        Queue replay and bounded history reconciliation acquire a new local clock
        value. That is not a source edit. The strict append contract stays intact:
        only the locally assigned observation time (and its subject-time fallback)
        may differ; all source identity, payload and attribution must still match.
        The original bytes/digest are returned, never replaced by a replay.
        """
        event.validate()
        with self._lock:
            row = self._connection.execute(
                "SELECT canonical_json, sha256 FROM source_events WHERE native_cursor = ?",
                (event.native_cursor,),
            ).fetchone()
            if row is None:
                return self.append(event)
            original = SourceEvent.parse(json.loads(row["canonical_json"]))
            if original.digest != row["sha256"]:
                raise SourceConflict(
                    "stored source-event digest disagrees with its canonical bytes"
                )
            expected, incoming = original.as_dict(), event.as_dict()
            for value, observation in ((expected, original), (incoming, event)):
                if (subject_time_uses_observation(observation)
                        and value["subject_at_ms"] == value["observed_at_ms"]):
                    value["subject_at_ms"] = "local-observation-fallback"
                value.pop("observed_at_ms")
            if canonical_json(expected) != canonical_json(incoming):
                raise SourceConflict(
                    "immutable Zulip native cursor has conflicting source evidence"
                )
            return self.append(original)

    def get(self, event_id: str) -> SourceEvent | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT canonical_json, sha256 FROM source_events WHERE event_id = ?",
                (event_id,),
            ).fetchone()
        if row is None:
            return None
        event = SourceEvent.parse(json.loads(row["canonical_json"]))
        if event.digest != row["sha256"]:
            raise SourceConflict("stored source-event digest disagrees with its canonical bytes")
        return event

    def events(self) -> list[SourceEvent]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT canonical_json, sha256 FROM source_events ORDER BY witness, seq, event_id"
            ).fetchall()
        events: list[SourceEvent] = []
        for row in rows:
            event = SourceEvent.parse(json.loads(row["canonical_json"]))
            if event.digest != row["sha256"]:
                raise SourceConflict(
                    "stored source-event digest disagrees with its canonical bytes"
                )
            events.append(event)
        return events

    def count(self) -> int:
        with self._lock:
            row = self._connection.execute("SELECT COUNT(*) AS count FROM source_events").fetchone()
        return int(row["count"])

    def snapshot_bytes(self) -> bytes:
        events = self.events()
        if not events:
            return b""
        return b"\n".join(canonical_json(event.as_dict()) for event in events) + b"\n"

    def load_queue_cursor(self) -> QueueCursor | None:
        value = self._get_state("zulip_queue")
        if value is None:
            return None
        if not isinstance(value, dict):
            raise SourceConflict("stored queue cursor is not an object")
        queue_id = value.get("queue_id")
        witness = value.get("witness")
        last_event_id = value.get("last_event_id")
        feature_level = value.get("feature_level")
        if (
            not isinstance(queue_id, str)
            or not queue_id
            or not isinstance(witness, str)
            or not witness
            or not isinstance(last_event_id, int)
            or isinstance(last_event_id, bool)
            or last_event_id < -1
            or not isinstance(feature_level, int)
            or isinstance(feature_level, bool)
            or feature_level < 0
        ):
            raise SourceConflict("stored queue cursor is invalid")
        return QueueCursor(queue_id, witness, last_event_id, feature_level)

    def save_queue_cursor(self, cursor: QueueCursor, *, now_ms: int | None = None) -> None:
        self._put_state(
            "zulip_queue",
            {
                "queue_id": cursor.queue_id,
                "witness": cursor.witness,
                "last_event_id": cursor.last_event_id,
                "feature_level": cursor.feature_level,
            },
            now_ms=now_ms,
        )

    def clear_queue_cursor(self, *, now_ms: int | None = None) -> None:
        with self._lock, self._connection:
            self._connection.execute("DELETE FROM service_state WHERE key = 'zulip_queue'")

    def get_identity_link(self, cognito_sub: str) -> IdentityLink | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT cognito_sub, cognito_email, zulip_user_id, "
                "zulip_api_email, linked_at_ms FROM identity_links "
                "WHERE cognito_sub = ?",
                (cognito_sub,),
            ).fetchone()
        if row is None:
            return None
        return IdentityLink(
            row["cognito_sub"],
            row["cognito_email"],
            row["zulip_user_id"],
            row["zulip_api_email"],
            row["linked_at_ms"],
        )

    def link_identity(self, link: IdentityLink) -> IdentityLink:
        with self._lock, self._connection:
            existing_user = self._connection.execute(
                "SELECT cognito_sub FROM identity_links WHERE zulip_user_id = ?",
                (link.zulip_user_id,),
            ).fetchone()
            if existing_user is not None and existing_user["cognito_sub"] != link.cognito_sub:
                raise SourceConflict("Zulip user is already linked to another Cognito subject")
            existing = self.get_identity_link(link.cognito_sub)
            if existing is not None and existing.zulip_user_id != link.zulip_user_id:
                raise SourceConflict("Cognito subject is already linked to another Zulip user")
            self._connection.execute(
                """
                INSERT INTO identity_links
                    (cognito_sub, cognito_email, zulip_user_id,
                     zulip_api_email, linked_at_ms)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(cognito_sub) DO UPDATE SET
                    cognito_email = excluded.cognito_email,
                    zulip_api_email = excluded.zulip_api_email
                """,
                (
                    link.cognito_sub,
                    link.cognito_email,
                    link.zulip_user_id,
                    link.zulip_api_email,
                    link.linked_at_ms,
                ),
            )
        reread = self.get_identity_link(link.cognito_sub)
        if reread is None:
            raise RuntimeError("identity link did not survive its durable reread")
        return reread

    def begin_outbound(
        self,
        *,
        cognito_sub: str,
        client_nonce: str,
        request_sha256: str,
        now_ms: int | None = None,
    ) -> tuple[OutboundReceipt, bool]:
        timestamp = now_ms or int(time.time() * 1000)
        with self._lock, self._connection:
            row = self._connection.execute(
                "SELECT * FROM outbound_messages WHERE cognito_sub = ? AND client_nonce = ?",
                (cognito_sub, client_nonce),
            ).fetchone()
            if row is not None:
                if row["request_sha256"] != request_sha256:
                    raise SourceConflict("outbound client nonce was reused for different content")
                return _outbound_receipt(row), False
            self._connection.execute(
                """
                INSERT INTO outbound_messages
                    (cognito_sub, client_nonce, request_sha256, state,
                     zulip_message_id, created_at_ms, updated_at_ms)
                VALUES (?, ?, ?, 'pending', NULL, ?, ?)
                """,
                (cognito_sub, client_nonce, request_sha256, timestamp, timestamp),
            )
        receipt = self.get_outbound(cognito_sub, client_nonce)
        if receipt is None:
            raise RuntimeError("outbound intent did not survive its durable reread")
        return receipt, True

    def commit_outbound(
        self,
        *,
        cognito_sub: str,
        client_nonce: str,
        zulip_message_id: int,
        now_ms: int | None = None,
    ) -> OutboundReceipt:
        timestamp = now_ms or int(time.time() * 1000)
        with self._lock, self._connection:
            changed = self._connection.execute(
                """
                UPDATE outbound_messages
                SET state = 'sent', zulip_message_id = ?, updated_at_ms = ?
                WHERE cognito_sub = ? AND client_nonce = ? AND state = 'pending'
                """,
                (zulip_message_id, timestamp, cognito_sub, client_nonce),
            ).rowcount
            if changed != 1:
                existing = self.get_outbound(cognito_sub, client_nonce)
                if existing is None or existing.zulip_message_id != zulip_message_id:
                    raise SourceConflict("outbound intent cannot be committed")
        receipt = self.get_outbound(cognito_sub, client_nonce)
        assert receipt is not None
        return receipt

    def get_outbound(self, cognito_sub: str, client_nonce: str) -> OutboundReceipt | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM outbound_messages WHERE cognito_sub = ? AND client_nonce = ?",
                (cognito_sub, client_nonce),
            ).fetchone()
        return None if row is None else _outbound_receipt(row)

    def begin_agent_turn(
        self,
        *,
        event_id: str,
        agent_ref: str,
        request_sha256: str,
        now_ms: int | None = None,
    ) -> tuple[AgentTurnReceipt, bool]:
        timestamp = now_ms or int(time.time() * 1000)
        with self._lock, self._connection:
            row = self._connection.execute(
                "SELECT * FROM agent_turns WHERE event_id = ? AND agent_ref = ?",
                (event_id, agent_ref),
            ).fetchone()
            if row is not None:
                if row["request_sha256"] != request_sha256:
                    raise SourceConflict("agent turn was reused with a different host request")
                return _agent_turn_receipt(row), False
            self._connection.execute(
                """
                INSERT INTO agent_turns
                    (event_id, agent_ref, request_sha256, state, plan_json,
                     plan_sha256, zulip_message_id, created_at_ms, updated_at_ms)
                VALUES (?, ?, ?, 'offered', NULL, NULL, NULL, ?, ?)
                """,
                (event_id, agent_ref, request_sha256, timestamp, timestamp),
            )
        receipt = self.get_agent_turn(event_id, agent_ref)
        if receipt is None:
            raise RuntimeError("agent turn did not survive its durable reread")
        return receipt, True

    def record_agent_plan(
        self,
        *,
        event_id: str,
        agent_ref: str,
        plan: Mapping[str, object],
        now_ms: int | None = None,
    ) -> AgentTurnReceipt:
        plan_json = canonical_json(plan).decode("utf-8")
        plan_sha256 = sha256_bytes(plan_json.encode())
        disposition = plan.get("disposition")
        state = "planned" if disposition == "responded" else str(disposition)
        if state not in {"planned", "no_action", "needs_human"}:
            raise ValueError("agent plan disposition is invalid")
        timestamp = now_ms or int(time.time() * 1000)
        with self._lock, self._connection:
            changed = self._connection.execute(
                """
                UPDATE agent_turns
                SET state = ?, plan_json = ?, plan_sha256 = ?, updated_at_ms = ?
                WHERE event_id = ? AND agent_ref = ? AND state = 'offered'
                """,
                (state, plan_json, plan_sha256, timestamp, event_id, agent_ref),
            ).rowcount
            if changed != 1:
                existing = self.get_agent_turn(event_id, agent_ref)
                if existing is None or existing.plan_sha256 != plan_sha256:
                    raise SourceConflict("agent plan cannot be committed")
        receipt = self.get_agent_turn(event_id, agent_ref)
        assert receipt is not None
        return receipt

    def commit_agent_delivery(
        self,
        *,
        event_id: str,
        agent_ref: str,
        zulip_message_id: int,
        now_ms: int | None = None,
    ) -> AgentTurnReceipt:
        timestamp = now_ms or int(time.time() * 1000)
        with self._lock, self._connection:
            changed = self._connection.execute(
                """
                UPDATE agent_turns
                SET state = 'sent', zulip_message_id = ?, updated_at_ms = ?
                WHERE event_id = ? AND agent_ref = ? AND state = 'planned'
                """,
                (zulip_message_id, timestamp, event_id, agent_ref),
            ).rowcount
            if changed != 1:
                existing = self.get_agent_turn(event_id, agent_ref)
                if existing is None or existing.zulip_message_id != zulip_message_id:
                    raise SourceConflict("agent delivery cannot be committed")
        receipt = self.get_agent_turn(event_id, agent_ref)
        assert receipt is not None
        return receipt

    def get_agent_turn(self, event_id: str, agent_ref: str) -> AgentTurnReceipt | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM agent_turns WHERE event_id = ? AND agent_ref = ?",
                (event_id, agent_ref),
            ).fetchone()
        return None if row is None else _agent_turn_receipt(row)

    def _get_state(self, key: str) -> object | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT value_json FROM service_state WHERE key = ?", (key,)
            ).fetchone()
        return None if row is None else json.loads(row["value_json"])

    def _put_state(self, key: str, value: object, *, now_ms: int | None) -> None:
        encoded = canonical_json(value).decode("utf-8")
        timestamp = now_ms or int(time.time() * 1000)
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO service_state(key, value_json, updated_at_ms)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at_ms = excluded.updated_at_ms
                """,
                (key, encoded, timestamp),
            )


def _outbound_receipt(row: sqlite3.Row) -> OutboundReceipt:
    return OutboundReceipt(
        row["cognito_sub"],
        row["client_nonce"],
        row["request_sha256"],
        row["state"],
        row["zulip_message_id"],
    )


def _agent_turn_receipt(row: sqlite3.Row) -> AgentTurnReceipt:
    return AgentTurnReceipt(
        row["event_id"],
        row["agent_ref"],
        row["request_sha256"],
        row["state"],
        row["plan_sha256"],
        row["zulip_message_id"],
    )
