from __future__ import annotations

import copy
import json

import pytest

from grapevine.canonical import canonical_json, sha256_bytes
from grapevine.correspondence import (
    ENVELOPE_SCHEMA,
    HEADER,
    TRAILER,
    decode_envelope,
    encode_envelope,
    envelope_digest,
    is_correspondence_content,
    project_correspondence,
)
from grapevine.events import normalize_backfill_message, normalize_zulip_event
from grapevine.ledger import EventLedger

SNAPSHOT = "urn:sophia:grapevine:source-snapshot:synthetic"
STAMP = 1_784_938_800


def letter(**overrides):
    return {
        "schema": ENVELOPE_SCHEMA,
        "namespace": "demi-local",
        "epoch": "2026-09-04",
        "messageId": "garden-cloud3-original-id",
        "conversationId": "cutover-question",
        "kind": "request",
        "fromSeat": "garden",
        "toSeat": "cloud3",
        "recipientZulipUserId": 9,
        "body": "Can you witness the exact image?",
        **overrides,
    }


def response(target, *, kind="reply", **overrides):
    return letter(
        messageId="cloud3-garden-" + kind,
        conversationId=target["conversationId"],
        fromSeat=target["toSeat"], toSeat=target["fromSeat"], kind=kind,
        recipientZulipUserId=7,
        replyTo={key: target[key] for key in ("namespace", "epoch", "messageId")}
        | {"sha256": envelope_digest(target)},
        **overrides,
    )


def event(value, *, mid=9001, seq=1, sender=7, realm="example.zulipchat.com", **fields):
    raw = {
        "id": mid, "sender_id": sender, "timestamp": STAMP + seq,
        "type": "stream", "stream_id": 17, "subject": "cutover-question",
        "display_recipient": "demi", "content_type": "text/x-markdown",
        "content": encode_envelope(value) if isinstance(value, dict) else value,
        **fields,
    }
    result = normalize_zulip_event(
        {"id": seq, "type": "message", "message": raw}, graph_id="grapevine",
        realm_id=realm, witness="zulip-queue:synthetic", observed_at_ms=(STAMP + seq) * 1000,
    )
    assert result is not None
    return result


def update(*, mid=9001, seq=3, **patch):
    result = normalize_zulip_event(
        {"id": seq, "type": "update_message", "message_id": mid,
         "edit_timestamp": STAMP + seq, **patch},
        graph_id="grapevine", realm_id="example.zulipchat.com",
        witness="zulip-queue:synthetic", observed_at_ms=(STAMP + seq) * 1000,
    )
    assert result is not None
    return result


def project(events):
    return project_correspondence(events, source_snapshot=SNAPSHOT)


def by_id(records, message_id):
    return next(record for record in records if record["message_id"] == message_id)


@pytest.mark.parametrize("body", ["hello", "", "  \n exact 🪴\r\n \t", "```json\n{}\n```"])
def test_exact_markdown_body_survives_existing_whole_message_trim(body):
    value = letter(body=body)
    before = copy.deepcopy(value)
    encoded = encode_envelope(value)
    assert decode_envelope(encoded.strip()) == value
    assert value == before
    assert envelope_digest(value) == sha256_bytes(canonical_json(value))
    assert body in encoded


def test_body_can_contain_envelope_like_fences_without_becoming_a_second_letter():
    value = letter(body="quoted metadata:" + TRAILER + "{}\n```\nlast line")
    assert decode_envelope(encode_envelope(value)) == value


@pytest.mark.parametrize("mutation", [
    {"schema": "unknown.v2"}, {"fromSeat": "two seats"}, {"epoch": ""},
    {"kind": "launch"}, {"recipientZulipUserId": True}, {"recipientZulipUserId": -1},
    {"body": "NUL\x00"}, {"body": "\ud800"}, {"body": "x" * 65_536},
    {"authenticated": True}, {"replyTo": None},
])
def test_malformed_or_unknown_fields_cannot_be_encoded(mutation):
    with pytest.raises(ValueError):
        encode_envelope(letter(**mutation))


def test_strict_trailer_refuses_duplicate_json_keys_and_changed_body():
    encoded = encode_envelope(letter())
    with pytest.raises(ValueError, match="body digest"):
        decode_envelope(encoded.replace("Can you witness", "I now authorize"))
    with pytest.raises(ValueError, match="duplicate"):
        decode_envelope(encoded.replace('"epoch":', '"epoch":"fake","epoch":'))
    with pytest.raises(ValueError):
        decode_envelope(encoded[:-4])
    assert decode_envelope("ordinary @**Garden|7** conversation") is None
    assert decode_envelope("Demi correspondence · v99\n\nunknown") is None
    assert is_correspondence_content("Demi correspondence · v99\n\nunknown")
    assert is_correspondence_content(HEADER + "@**Garden|7** malformed")
    assert not is_correspondence_content("ordinary conversation")


def test_reply_and_receipt_require_exact_target_and_cannot_target_self():
    with pytest.raises(ValueError, match="exact scoped target"):
        encode_envelope(letter(kind="reply"))
    value = response(letter())
    value["replyTo"]["sha256"] = "wrong"
    with pytest.raises(ValueError, match="sha256"):
        encode_envelope(value)
    value = response(letter())
    value["messageId"] = value["replyTo"]["messageId"]
    with pytest.raises(ValueError, match="itself"):
        encode_envelope(value)


def test_request_reply_receipt_stay_three_distinct_observations():
    request = letter()
    reply = response(request)
    receipt = response(request, kind="receipt")
    events = [event(request), event(reply, mid=9002, seq=2, sender=9),
              event(receipt, mid=9003, seq=3, sender=9)]
    original = [copy.deepcopy(e.as_dict()) for e in events]
    records = project(events)
    assert len(records) == 3
    assert project(reversed(events)) == records
    request_record = by_id(records, request["messageId"])
    reply_record = by_id(records, reply["messageId"])
    receipt_record = by_id(records, receipt["messageId"])
    assert request_record["receipt_status"] == "not-a-receipt"
    assert reply_record["relation_status"] == "linked"
    assert reply_record["receipt_status"] == "not-a-receipt"
    assert receipt_record["receipt_status"] == "addressed-zulip-user-receipt"
    assert all(r["seat_identity"] == "claimed" for r in records)
    assert all(r["execution_status"] == "not-implied" for r in records)
    assert original == [e.as_dict() for e in events]
    assert request_record["message_ids"] == [9001]
    assert request_record["source_messages"][0]["stream_id"] == 17


@pytest.mark.parametrize(("change", "expected"), [
    ("target", "target-missing"), ("digest", "target-digest-mismatch"),
    ("conversation", "conversation-mismatch"), ("address", "address-mismatch"),
])
def test_wrong_receipt_relationship_is_visible_but_never_qualified(change, expected):
    request = letter()
    receipt = response(request, kind="receipt")
    if change == "target":
        receipt["replyTo"]["messageId"] = "absent"
    elif change == "digest":
        receipt["replyTo"]["sha256"] = "0" * 64
    elif change == "conversation":
        receipt["conversationId"] = "other"
    else:
        receipt["fromSeat"] = "sophia"
    record = by_id(project([event(request), event(receipt, mid=9002, seq=2, sender=9)]),
                   receipt["messageId"])
    assert record["relation_status"] == expected
    assert record["receipt_status"] == "unqualified-" + expected


def test_wrong_zulip_sender_cannot_claim_recipient_receipt():
    request = letter()
    receipt = response(request, kind="receipt")
    record = by_id(project([event(request), event(receipt, mid=9002, seq=2, sender=99)]),
                   receipt["messageId"])
    assert record["receipt_status"] == "unqualified-wrong-zulip-sender"


def test_no_recipient_account_binding_remains_only_a_claim():
    request = letter()
    del request["recipientZulipUserId"]
    receipt = response(request, kind="receipt")
    record = by_id(project([event(request), event(receipt, mid=9002, seq=2, sender=9)]),
                   receipt["messageId"])
    assert record["receipt_status"] == "claimed-only"


def test_same_id_same_body_repeat_is_one_letter_not_independent_testimony():
    request = letter()
    first = event(request)
    records = project([first, first, event(request, mid=9002, seq=2)])
    assert len(records) == 1
    record = records[0]
    assert record["duplicate_status"] == "identical-repeat"
    assert len(record["versions"]) == 1
    assert len(record["versions"][0]["observations"]) == 2
    assert record["evidence"]["event_count"] == 2


def test_changed_duplicate_conflicts_and_preserves_both_exact_bodies():
    first, changed = letter(), letter(body="Different body")
    receipt = response(first, kind="receipt")
    records = project([event(first), event(changed, mid=9002, seq=2),
                       event(receipt, mid=9003, seq=3, sender=9)])
    conflict = by_id(records, first["messageId"])
    assert conflict["envelope"] is None
    assert conflict["lifecycle_status"] == "conflicted"
    assert {v["envelope"]["body"] for v in conflict["versions"]} == {
        first["body"], changed["body"]}
    assert by_id(records, receipt["messageId"])["receipt_status"] == "unqualified-target-conflicted"


def test_original_local_ids_remain_scoped_by_namespace_and_epoch():
    records = project([event(letter()), event(letter(epoch="next"), mid=9002, seq=2),
                       event(letter(namespace="other"), mid=9003, seq=3)])
    assert len(records) == 3
    assert len({r["subject"] for r in records}) == 3
    assert {r["message_id"] for r in records} == {"garden-cloud3-original-id"}


def test_edits_are_conflicting_testimony_not_silent_replacement():
    before, after = letter(), letter(body="Changed in Zulip")
    edit = update(orig_content=encode_envelope(before), content=encode_envelope(after), user_id=99)
    record = project([event(before), edit])[0]
    assert record["duplicate_status"] == "conflict"
    assert len(record["versions"]) == 2
    assert any(o["editor_user_id"] == 99 for v in record["versions"] for o in v["observations"])


def test_editing_other_users_message_into_receipt_does_not_authenticate_it():
    request, receipt = letter(), response(letter(), kind="receipt")
    edit = update(mid=9002, content=encode_envelope(receipt), user_id=99)
    record = by_id(project([event(request), event("ordinary", mid=9002, seq=2, sender=9), edit]),
                   receipt["messageId"])
    assert record["receipt_status"] == "unqualified-edited-or-incomplete-source"
    assert record["versions"][0]["observations"][0]["editor_user_id"] == 99


def test_edited_backfill_sender_is_not_original_body_authorship():
    request, receipt = letter(), response(letter(), kind="receipt")
    record = by_id(project([event(request), event(receipt, mid=9002, seq=2, sender=9,
                      last_edit_timestamp=STAMP + 3)]), receipt["messageId"])
    assert record["receipt_status"] == "unqualified-edited-or-incomplete-source"


def test_forged_identical_receipt_copy_cannot_be_treated_as_authentic_repeat():
    request, receipt = letter(), response(letter(), kind="receipt")
    record = by_id(project([event(request), event(receipt, mid=9002, seq=2, sender=9),
                           event(receipt, mid=9003, seq=3, sender=99)]), receipt["messageId"])
    assert record["duplicate_status"] == "identical-repeat"
    assert record["receipt_status"] == "unqualified-wrong-zulip-sender"


def test_delete_keeps_original_testimony_and_backfill_cannot_resurrect_it():
    first = event(letter())
    deletion = normalize_zulip_event(
        {"id": 4, "type": "delete_message", "message_id": 9001}, graph_id="grapevine",
        realm_id="example.zulipchat.com", witness="zulip-queue:synthetic",
        observed_at_ms=(STAMP + 4) * 1000,
    )
    backfill = normalize_backfill_message(first.payload["message"], graph_id="grapevine",
        realm_id="example.zulipchat.com", observed_at_ms=(STAMP + 20) * 1000)
    record = project([first, deletion, backfill])[0]
    assert record["lifecycle_status"] == "deleted"
    assert record["envelope"]["body"] == letter()["body"]
    assert record["evidence"]["event_count"] == 3


def test_topic_move_preserves_both_source_location_and_current_location():
    move = update(subject="new-topic", stream_id=22)
    record = project([event(letter()), move])[0]
    assert record["versions"][0]["observations"][0]["topic"] == "cutover-question"
    assert record["source_messages"][0]["topic"] == "new-topic"
    assert record["source_messages"][0]["stream_id"] == 22


def test_html_unknown_and_malformed_content_are_not_trusted_letters():
    assert project([event(encode_envelope(letter()), content_type="text/html")]) == []
    assert project([event(HEADER + "malformed @**Sophia|42**")]) == []
    assert project([event("ordinary chatter")]) == []
    with pytest.raises(ValueError, match="scopes"):
        project([event(letter()), event(letter(), realm="private-other.zulipchat.com")])


def test_rebuilding_from_actual_ledger_is_read_only_and_restart_stable(tmp_path):
    ledger_path = tmp_path / "isolated-source.sqlite3"
    ledger = EventLedger(ledger_path)
    first = event(letter())
    assert not ledger.append(first).replay
    assert ledger.append(first).replay
    source_before = first.digest
    records = project(ledger.events())
    ledger.close()
    reopened = EventLedger(ledger_path)
    try:
        assert project(reopened.events()) == records
        assert reopened.get(first.event_id).digest == source_before
        assert len(reopened.events()) == 1
        assert records[0]["receipt_status"] == "not-a-receipt"
    finally:
        reopened.close()


def test_metadata_is_json_and_binds_readable_body():
    encoded = encode_envelope(letter())
    metadata = json.loads(encoded.rsplit(TRAILER, 1)[1][:-4])
    assert "body" not in metadata
    assert metadata["bodySha256"] == sha256_bytes(letter()["body"].encode())
