"""The conversation-backend seam: what Grapevine needs from the chat system it is the edge of.

Grapevine's own laws (commit before cognition, credentials stay at the edge, immutable
source testimony, the Agent cannot pick a recipient) live in the service; a backend knows
one chat system's API and how its facts become ``SourceEvent`` testimony. Two
implementations: Zulip (``zulip_backend``) and a Matrix homeserver reached as an
application service (``matrix_backend``).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from .events import SourceEvent
from .identity import MessageTarget
from .projector import AgentBinding

# Called with the events a backend has just committed to the ledger. ``invoke`` is False for
# what a fresh start or a reconnection reconciled from history: it is published, but no Agent
# turn starts.
OnCommit = Callable[[list[SourceEvent], bool], Awaitable[None]]


class ConversationBackend(Protocol):
    """One chat system.

    The service owns the ledger, publication and Agent turns; the backend owns the
    connection, its durable cursor and its bounded backfill, and turns its facts into
    testimony."""

    #: The source lane this backend testifies to (``zulip`` → ``…:source:zulip``).
    source: str

    async def start(self) -> None:
        """Open connections and verify the backend's own identity (for example the bot user)."""

    async def close(self) -> None:
        """Close what ``start`` opened. Safe to call when ``start`` failed or never ran."""

    def check_bindings(self, bindings: tuple[AgentBinding, ...]) -> None:
        """Refuse Agent bindings this backend cannot embody (after ``start``)."""

    async def run(self, stop: Any, on_commit: OnCommit) -> None:
        """Follow the conversation until ``stop`` is set.

        Commit each fact to the ledger (durably, before anything acts on it), advance the
        durable cursor only after, and call ``on_commit``."""

    def addressed(
        self, event: SourceEvent, bindings: tuple[AgentBinding, ...]
    ) -> tuple[AgentBinding, ...]:
        """The Agents an event addresses (a mention, a direct room), never its own sender."""

    def reply_target(self, event: SourceEvent, targets: tuple[MessageTarget, ...]) -> MessageTarget:
        """Where a reply to ``event`` may go: chosen by the host, never by the Agent."""

    def resource(self, event: SourceEvent) -> str:
        """A stable name for the fact an Agent turn is about (its trigger resource)."""

    def reply_to(self, event: SourceEvent) -> int | str:
        """The backend's id of the message a reply answers."""

    async def send_reply(
        self, target: MessageTarget, binding: AgentBinding, text: str, event: SourceEvent
    ) -> int | str:
        """Deliver an Agent's validated reply; returns the backend's message id."""
