from dataclasses import replace

import pytest

from grapevine.events import normalize_backfill_message, normalize_zulip_event, queue_reset_event
from grapevine.ledger import EventLedger, SourceConflict


def test_fresh_local_clock_reuses_original_queue_bytes(tmp_path, raw_message):
    ledger = EventLedger(tmp_path / "replay.sqlite")
    try:
        first = normalize_zulip_event(
            raw_message, graph_id="grapevine", realm_id="example.test", witness="queue:test",
            observed_at_ms=1_784_938_800_500,
        )
        later = normalize_zulip_event(
            raw_message, graph_id="grapevine", realm_id="example.test", witness="queue:test",
            observed_at_ms=1_784_938_900_500,
        )
        observe = getattr(ledger, "append_observation", ledger.append)
        saved = observe(first)
        original = ledger.snapshot_bytes()
        replay = observe(later)
        assert replay.replay and replay.digest == saved.digest
        assert ledger.snapshot_bytes() == original
        assert ledger.get(first.event_id) == first
        with pytest.raises(SourceConflict):
            ledger.append(later)  # The strict generic append contract remains strict.
        changed = replace(
            later, payload={"message": {**raw_message["message"], "content": "other"}}
        )
        with pytest.raises(SourceConflict):
            ledger.append_observation(changed)
        assert ledger.snapshot_bytes() == original
    finally:
        ledger.close()


def test_explicit_timestamp_equal_to_local_clock_is_not_a_fallback(tmp_path, raw_message):
    ledger = EventLedger(tmp_path / "equal-clock.sqlite")
    try:
        source_at = raw_message["message"]["timestamp"] * 1000
        first = normalize_backfill_message(
            raw_message["message"], graph_id="grapevine", realm_id="example.test",
            observed_at_ms=source_at,
        )
        later = normalize_backfill_message(
            raw_message["message"], graph_id="grapevine", realm_id="example.test",
            observed_at_ms=source_at + 9999,
        )
        saved = ledger.append_observation(first)
        assert ledger.append_observation(later).digest == saved.digest
        assert ledger.get(first.event_id) == first
    finally:
        ledger.close()


@pytest.mark.parametrize("kind", ["history", "queue-reset", "delete"])
def test_history_and_local_subject_fallback_replay_preserve_first_time(tmp_path, raw_message, kind):
    def event(at):
        if kind == "history":
            return normalize_backfill_message(
                raw_message["message"], graph_id="grapevine", realm_id="example.test",
                observed_at_ms=at,
            )
        if kind == "queue-reset":
            return queue_reset_event(
                graph_id="grapevine", realm_id="example.test", queue_id="queue-one",
                feature_level=481, observed_at_ms=at,
            )
        return normalize_zulip_event(
            {"id": 43, "type": "delete_message", "message_id": 9001},
            graph_id="grapevine", realm_id="example.test", witness="queue:test",
            observed_at_ms=at,
        )

    ledger = EventLedger(tmp_path / "replay.sqlite")
    try:
        first = event(1_784_938_800_500)
        observe = getattr(ledger, "append_observation", ledger.append)
        saved = observe(first)
        assert observe(event(1_784_939_000_500)).digest == saved.digest
        assert ledger.count() == 1
        assert ledger.get(first.event_id) == first
        with pytest.raises(SourceConflict):
            ledger.append_observation(replace(first, graph_id="other"))
    finally:
        ledger.close()
