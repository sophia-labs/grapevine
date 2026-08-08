from __future__ import annotations

import json

from jsonschema import Draft202012Validator

from grapevine.events import normalize_backfill_message, normalize_zulip_event


def test_live_and_backfill_message_identity_are_stable(raw_message):
    live = normalize_zulip_event(
        raw_message,
        graph_id="grapevine",
        realm_id="realm",
        witness="queue:witness",
        observed_at_ms=1000,
    )
    again = normalize_zulip_event(
        raw_message,
        graph_id="grapevine",
        realm_id="realm",
        witness="queue:witness",
        observed_at_ms=1000,
    )
    assert live == again
    assert live is not None
    backfill = normalize_backfill_message(
        raw_message["message"],
        graph_id="grapevine",
        realm_id="realm",
        observed_at_ms=2000,
    )
    assert backfill.event_id != live.event_id
    assert backfill.payload == live.payload


def test_source_event_matches_checked_in_contract(raw_message):
    event = normalize_zulip_event(
        raw_message,
        graph_id="grapevine",
        realm_id="realm",
        witness="queue:witness",
        observed_at_ms=1000,
    )
    schema = json.loads(open("contracts/v1/source-event.schema.json", encoding="utf-8").read())
    Draft202012Validator(schema).validate(event.as_dict())
