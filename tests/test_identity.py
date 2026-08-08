from __future__ import annotations

import json

from jsonschema import Draft202012Validator

from grapevine.events import identity_link_event
from grapevine.identity import IdentityLink
from grapevine.ledger import EventLedger, SourceConflict
from grapevine.projector import project


def test_identity_link_is_durable_projected_testimony(tmp_path):
    event = identity_link_event(
        graph_id="grapevine",
        realm_id="chat.example.test",
        cognito_sub="8d6db88e-b580-4ced-a39d-4eaa2b47a558",
        cognito_email="vera@example.test",
        zulip_user_id=42,
        zulip_api_email="vera@example.test",
        observed_at_ms=1_786_170_000_000,
    )
    schema = json.loads(open("contracts/v1/source-event.schema.json", encoding="utf-8").read())
    Draft202012Validator(schema).validate(event.as_dict())

    ledger = EventLedger(tmp_path / "grapevine.sqlite")
    try:
        ledger.append(event)
        link = IdentityLink(
            "8d6db88e-b580-4ced-a39d-4eaa2b47a558",
            "vera@example.test",
            42,
            "vera@example.test",
            1_786_170_000_000,
        )
        assert ledger.link_identity(link) == link
        assert ledger.get_identity_link(link.cognito_sub) == link
        packet = project(ledger.events())
    finally:
        ledger.close()

    projected = next(
        record for record in packet.records if record["object_type"] == "GrapevineIdentityLink"
    )
    assert projected["cognito_sub"] == link.cognito_sub
    assert projected["zulip_user_id"] == 42
    assert projected["evidence"]["event_ids"] == [event.event_id]


def test_outbound_nonce_is_one_content_address_and_delivery_receipt(tmp_path):
    ledger = EventLedger(tmp_path / "grapevine.sqlite")
    try:
        pending, created = ledger.begin_outbound(
            cognito_sub="subject-1",
            client_nonce="nonce_abcdefghijkl",
            request_sha256="a" * 64,
            now_ms=100,
        )
        assert created is True
        assert pending.state == "pending"
        replay, created = ledger.begin_outbound(
            cognito_sub="subject-1",
            client_nonce="nonce_abcdefghijkl",
            request_sha256="a" * 64,
            now_ms=101,
        )
        assert created is False
        assert replay == pending
        receipt = ledger.commit_outbound(
            cognito_sub="subject-1",
            client_nonce="nonce_abcdefghijkl",
            zulip_message_id=9001,
            now_ms=102,
        )
        assert receipt.state == "sent"
        assert receipt.zulip_message_id == 9001
        try:
            ledger.begin_outbound(
                cognito_sub="subject-1",
                client_nonce="nonce_abcdefghijkl",
                request_sha256="b" * 64,
            )
        except SourceConflict:
            pass
        else:  # pragma: no cover - safety assertion
            raise AssertionError("nonce reuse with different content was accepted")
    finally:
        ledger.close()
