from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .canonical import canonical_json, sha256_bytes
from .events import SourceEvent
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
    zulip_message_id: int | str | None  # a Zulip message id, or another backend's message id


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
            # A reply's message id in a backend whose ids are not integers (a Matrix event id).
            columns = {
                row["name"] for row in self._connection.execute("PRAGMA table_info(agent_turns)")
            }
            if "delivered_message_ref" not in columns:
                self._connection.execute(
                    "ALTER TABLE agent_turns ADD COLUMN delivered_message_ref TEXT"
                )
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_source_order "
                "ON source_events(witness, seq, event_id)"
            )
            # Session turns: a chat thread is one agent session in Sophia Compute per Agent.
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS session_threads (
                    thread_key TEXT NOT NULL,
                    agent_ref TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    agent_uri TEXT,
                    driver TEXT,
                    last_seq INTEGER NOT NULL DEFAULT 0,
                    state TEXT NOT NULL CHECK(state IN ('open', 'ended')),
                    created_at_ms INTEGER NOT NULL,
                    updated_at_ms INTEGER NOT NULL,
                    PRIMARY KEY (thread_key, agent_ref)
                ) STRICT
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS session_commands (
                    command_id TEXT PRIMARY KEY,
                    event_id TEXT NOT NULL,
                    agent_ref TEXT NOT NULL,
                    agent_user TEXT NOT NULL,
                    thread_key TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('pending', 'refused', 'operation',
                        'unsent', 'sent', 'completed', 'failed', 'rejected')),
                    session_id TEXT,
                    body_json TEXT,
                    outcome TEXT,
                    output TEXT,
                    tokens INTEGER NOT NULL DEFAULT 0,
                    said_ref TEXT,
                    created_at_ms INTEGER NOT NULL,
                    updated_at_ms INTEGER NOT NULL
                ) STRICT
                """
            )
            # Whether the command opened its session (its answer is then the session's result).
            command_columns = {
                row["name"]
                for row in self._connection.execute("PRAGMA table_info(session_commands)")
            }
            if "opened" not in command_columns:
                self._connection.execute(
                    "ALTER TABLE session_commands ADD COLUMN opened INTEGER NOT NULL DEFAULT 0"
                )
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_session_commands_thread "
                "ON session_commands(thread_key, created_at_ms)"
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

    def state(self, key: str) -> object | None:
        """A backend's own durable state (for example an application-service transaction id)."""
        return self._get_state(key)

    def set_state(self, key: str, value: object, *, now_ms: int | None = None) -> None:
        self._put_state(key, value, now_ms=now_ms)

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
        zulip_message_id: int | str,
        now_ms: int | None = None,
    ) -> AgentTurnReceipt:
        timestamp = now_ms or int(time.time() * 1000)
        # A Zulip message id is an integer; another backend's (a Matrix event id) is text.
        number = zulip_message_id if isinstance(zulip_message_id, int) else None
        reference = None if isinstance(zulip_message_id, int) else str(zulip_message_id)
        with self._lock, self._connection:
            changed = self._connection.execute(
                """
                UPDATE agent_turns
                SET state = 'sent', zulip_message_id = ?, delivered_message_ref = ?,
                    updated_at_ms = ?
                WHERE event_id = ? AND agent_ref = ? AND state = 'planned'
                """,
                (number, reference, timestamp, event_id, agent_ref),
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

    # ---- session turns
    def add_session_command(
        self, *, command_id: str, event_id: str, agent_ref: str, agent_user: str, thread_key: str
    ) -> tuple[dict[str, Any], bool]:
        """The command for this (event, Agent): recorded once as ``pending``; True when new."""
        timestamp = int(time.time() * 1000)
        with self._lock, self._connection:
            created = self._connection.execute(
                """
                INSERT OR IGNORE INTO session_commands(command_id, event_id, agent_ref,
                    agent_user, thread_key, state, created_at_ms, updated_at_ms)
                VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)
                """,
                (command_id, event_id, agent_ref, agent_user, thread_key, timestamp, timestamp),
            ).rowcount
        command = self.session_command(command_id)
        assert command is not None
        return command, created == 1

    def session_command(self, command_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM session_commands WHERE command_id = ?", (command_id,)
            ).fetchone()
        return None if row is None else _session_command(row)

    def update_session_command(self, command_id: str, **fields: Any) -> None:
        allowed = {
            "state",
            "session_id",
            "body",
            "outcome",
            "output",
            "tokens",
            "said_ref",
            "opened",
        }
        if set(fields) - allowed:
            raise ValueError(f"unknown session command fields {sorted(set(fields) - allowed)}")
        if "body" in fields:
            fields["body_json"] = canonical_json(fields.pop("body")).decode("utf-8")
        assignments = ", ".join(f"{name} = ?" for name in fields)
        with self._lock, self._connection:
            self._connection.execute(
                f"UPDATE session_commands SET {assignments}, updated_at_ms = ? "
                "WHERE command_id = ?",
                (*fields.values(), int(time.time() * 1000), command_id),
            )

    def session_commands(
        self,
        *,
        states: Iterable[str] = (),
        thread_key: str | None = None,
        session_id: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses, values = [], []
        states = list(states)
        if states:
            clauses.append(f"state IN ({', '.join('?' for _ in states)})")
            values.extend(states)
        if thread_key is not None:
            clauses.append("thread_key = ?")
            values.append(thread_key)
        if session_id is not None:
            clauses.append("session_id = ?")
            values.append(session_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._connection.execute(
                f"SELECT * FROM session_commands {where} ORDER BY created_at_ms, command_id",
                values,
            ).fetchall()
        return [_session_command(row) for row in rows]

    def thread_tokens(self, thread_key: str) -> int:
        with self._lock:
            row = self._connection.execute(
                "SELECT COALESCE(SUM(tokens), 0) AS spent FROM session_commands "
                "WHERE thread_key = ?",
                (thread_key,),
            ).fetchone()
        return int(row["spent"])

    def save_session_thread(
        self,
        *,
        thread_key: str,
        agent_ref: str,
        session_id: str,
        agent_uri: str | None,
        driver: str | None,
    ) -> None:
        """The thread's session for this Agent (a new session, after an ended one, replaces it
        and starts its stream from the beginning)."""
        timestamp = int(time.time() * 1000)
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO session_threads(thread_key, agent_ref, session_id, agent_uri, driver,
                    last_seq, state, created_at_ms, updated_at_ms)
                VALUES (?, ?, ?, ?, ?, 0, 'open', ?, ?)
                ON CONFLICT(thread_key, agent_ref) DO UPDATE SET
                    last_seq = CASE WHEN session_threads.session_id = excluded.session_id
                        THEN session_threads.last_seq ELSE 0 END,
                    state = CASE WHEN session_threads.session_id = excluded.session_id
                        THEN session_threads.state ELSE 'open' END,
                    session_id = excluded.session_id,
                    agent_uri = excluded.agent_uri,
                    driver = excluded.driver,
                    updated_at_ms = excluded.updated_at_ms
                """,
                (thread_key, agent_ref, session_id, agent_uri, driver, timestamp, timestamp),
            )

    def session_thread(self, session_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM session_threads WHERE session_id = ?", (session_id,)
            ).fetchone()
        return None if row is None else dict(row)

    def set_session_seq(self, session_id: str, seq: int, *, ended: bool = False) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                "UPDATE session_threads SET last_seq = MAX(last_seq, ?), "
                "state = CASE WHEN ? THEN 'ended' ELSE state END, updated_at_ms = ? "
                "WHERE session_id = ?",
                (seq, 1 if ended else 0, int(time.time() * 1000), session_id),
            )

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
        row["zulip_message_id"]
        if row["zulip_message_id"] is not None
        else row["delivered_message_ref"],
    )


def _session_command(row: sqlite3.Row) -> dict[str, Any]:
    command = dict(row)
    body = command.pop("body_json")
    command["body"] = json.loads(body) if body else None
    return command
