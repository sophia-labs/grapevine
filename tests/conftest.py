from __future__ import annotations

from typing import Any

import pytest

from grapevine.events import normalize_zulip_event, queue_reset_event


@pytest.fixture
def raw_message() -> dict[str, Any]:
    return {
        "id": 41,
        "type": "message",
        "message": {
            "id": 9001,
            "type": "stream",
            "stream_id": 17,
            "display_recipient": "agents",
            "subject": "coordination",
            "sender_id": 7,
            "sender_email": "vera@example.com",
            "sender_full_name": "Vera",
            "timestamp": 1_784_938_800,
            "content": "@**Sophia|42** please inspect the graph",
            "reactions": [
                {
                    "emoji_name": "eyes",
                    "emoji_code": "1f440",
                    "reaction_type": "unicode_emoji",
                    "user_id": 9,
                }
            ],
        },
    }


@pytest.fixture
def source_events(raw_message: dict[str, Any]):
    reset = queue_reset_event(
        graph_id="grapevine",
        realm_id="example.zulipchat.com",
        queue_id="queue-one",
        feature_level=481,
        observed_at_ms=1_784_938_799_000,
    )
    message = normalize_zulip_event(
        raw_message,
        graph_id="grapevine",
        realm_id="example.zulipchat.com",
        witness="zulip-queue:witness-one",
        observed_at_ms=1_784_938_800_500,
    )
    assert message is not None
    return [reset, message]
