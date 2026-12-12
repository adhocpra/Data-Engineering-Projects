"""Unit tests for the shared contract and fallback stream processor.

Standard library only — run with:
    python3 -m unittest discover -s tests -v
"""

import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(
    0,
    os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"
    ),
)

from event_generator import generate_batches  # noqa: E402
from event_schema import (  # noqa: E402
    INVALID_JSON,
    MISSING_EVENT_ID,
    NEGATIVE_AMOUNT,
    UNKNOWN_EVENT_TYPE,
    validate_event,
)
from fallback_demo import StreamProcessor  # noqa: E402

BASE_TS = datetime(2026, 12, 11, 9, 0, 0, tzinfo=timezone.utc)


def make_event(event_id="evt-1", minutes=0, schema_version=1, **overrides):
    event = {
        "event_id": event_id,
        "claim_id": "CLM-123456",
        "member_id": "MBR-12345",
        "provider_id": "PRV-1234",
        "event_type": "CLAIM_SUBMITTED",
        "event_timestamp": (BASE_TS + timedelta(minutes=minutes))
        .isoformat()
        .replace("+00:00", "Z"),
        "source_system": "claims_gateway",
        "amount_usd": 100.0,
        "schema_version": schema_version,
    }
    event.update(overrides)
    return event


class TestValidateEvent(unittest.TestCase):
    def test_valid_v1_event_gets_v2_fields_null_filled(self):
        event, code, _ = validate_event(json.dumps(make_event()))
        self.assertIsNone(code)
        self.assertIsNone(event["submission_channel"])
        self.assertIsNone(event["denial_reason_code"])

    def test_valid_v2_event_keeps_new_fields(self):
        payload = make_event(
            schema_version=2,
            event_type="CLAIM_DENIED",
            submission_channel="EDI",
            denial_reason_code="CO-11",
        )
        event, code, _ = validate_event(json.dumps(payload))
        self.assertIsNone(code)
        self.assertEqual(event["submission_channel"], "EDI")
        self.assertEqual(event["denial_reason_code"], "CO-11")

    def test_unknown_extra_field_is_tolerated(self):
        event, code, _ = validate_event(
            json.dumps(make_event(future_field="anything"))
        )
        self.assertIsNone(code)
        self.assertNotIn("future_field", event)  # typed layer ignores it; bronze keeps it

    def test_broken_json(self):
        _, code, _ = validate_event("{not json")
        self.assertEqual(code, INVALID_JSON)

    def test_missing_event_id(self):
        payload = make_event()
        del payload["event_id"]
        _, code, _ = validate_event(json.dumps(payload))
        self.assertEqual(code, MISSING_EVENT_ID)

    def test_negative_amount(self):
        _, code, _ = validate_event(json.dumps(make_event(amount_usd=-5.0)))
        self.assertEqual(code, NEGATIVE_AMOUNT)

    def test_unknown_event_type(self):
        _, code, _ = validate_event(
            json.dumps(make_event(event_type="CLAIM_TELEPORTED"))
        )
        self.assertEqual(code, UNKNOWN_EVENT_TYPE)


class TestStreamProcessor(unittest.TestCase):
    def test_duplicate_event_id_counted_once(self):
        processor = StreamProcessor()
        payload = json.dumps(make_event())
        processor.process_batch(1, [payload, payload])
        self.assertEqual(processor.stats["silver_rows"], 1)
        self.assertEqual(processor.stats["duplicates_dropped_stateful"], 1)

    def test_duplicate_after_state_pruning_still_dropped_by_merge(self):
        processor = StreamProcessor()
        early = json.dumps(make_event(event_id="evt-early", minutes=0))
        later = json.dumps(make_event(event_id="evt-later", minutes=60))
        processor.process_batch(1, [early])
        processor.process_batch(2, [later])  # watermark now 09:50; evt-early state pruned
        processor.process_batch(3, [early])  # replay of the early event
        self.assertEqual(processor.stats["silver_rows"], 2)
        self.assertEqual(processor.stats["duplicates_dropped_merge"], 1)

    def test_malformed_routed_to_dlq_with_reason(self):
        processor = StreamProcessor()
        processor.process_batch(1, ["{broken"])
        self.assertEqual(len(processor.dlq), 1)
        self.assertEqual(processor.dlq[0]["reason_code"], INVALID_JSON)
        self.assertEqual(len(processor.bronze), 1)  # bronze keeps everything

    def test_late_beyond_watermark_flagged_and_excluded_from_gold(self):
        processor = StreamProcessor()
        processor.process_batch(1, [json.dumps(make_event(event_id="a", minutes=30))])
        # watermark after batch 1 = 09:20; this event is from 09:00 -> beyond
        processor.process_batch(2, [json.dumps(make_event(event_id="b", minutes=0))])
        self.assertTrue(processor.silver["b"]["is_late_beyond_watermark"])
        gold_events = sum(g["event_count"] for g in processor.gold_hourly())
        self.assertEqual(gold_events, 1)  # only event "a" counted

    def test_same_batch_events_never_make_each_other_late(self):
        processor = StreamProcessor()
        processor.process_batch(
            1,
            [
                json.dumps(make_event(event_id="a", minutes=0)),
                json.dumps(make_event(event_id="b", minutes=14)),
            ],
        )
        self.assertFalse(processor.silver["a"]["is_late_beyond_watermark"])


class TestGeneratorGroundTruth(unittest.TestCase):
    def test_full_run_reconciles(self):
        batches, truth = generate_batches(num_batches=6, events_per_batch=100, seed=42)
        processor = StreamProcessor()
        for batch_id, payloads in enumerate(batches, start=1):
            processor.process_batch(batch_id, payloads)
        duplicates = (
            processor.stats["duplicates_dropped_stateful"]
            + processor.stats["duplicates_dropped_merge"]
        )
        self.assertEqual(duplicates, truth["planted_duplicates"])
        self.assertEqual(processor.stats["dlq_routed"], truth["planted_malformed"])
        self.assertEqual(
            processor.stats["silver_rows"]
            + processor.stats["dlq_routed"]
            + duplicates,
            truth["raw_deliveries"],
        )


if __name__ == "__main__":
    unittest.main()
