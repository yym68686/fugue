from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from scripts import verify_route_recovery_schedule_comparison as verify


def digest(char):
    return "sha256:" + char * 64


def preview():
    return {
        "binding": {
            "release_id": "release-1", "release_version": 2, "release_fence": 3,
            "policy_id": "policy-4", "policy_digest": digest("a"),
            "dns_policy_digest": digest("b"), "static_intent_digest": digest("c"),
        },
        "at": "2026-01-02T03:04:05.123456789Z",
        "schedule": {"declarations": 3, "due": 2, "input_digest": digest("d"), "due_digest": digest("e")},
    }


class ScheduleComparisonTest(unittest.TestCase):
    def test_only_a_nonempty_exact_match_yields_a_receipt(self):
        result = preview()
        receipt = verify.compare(result, deepcopy(result))
        self.assertEqual(receipt, {"schema": "fugue.route-recovery-schedule-comparison/v1", **result})
        result["schedule"]["due"] = 0
        with self.assertRaisesRegex(ValueError, "no due declarations"):
            verify.compare(result, deepcopy(result))

    def test_same_count_is_not_same_input_or_due_order(self):
        original = preview()
        for section, field, value, error in (
            ("binding", "release_fence", 4, "same release"),
            ("binding", "dns_policy_digest", digest("0"), "same release"),
            (None, "at", "2026-01-02T03:04:05.123456788Z", "evaluation time"),
            ("schedule", "declarations", 4, "checkpoint inputs"),
            ("schedule", "input_digest", digest("0"), "checkpoint inputs"),
            ("schedule", "due", 1, "decisions do not match"),
            ("schedule", "due_digest", digest("0"), "decisions do not match"),
        ):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, error):
                other = deepcopy(original)
                (other if section is None else other[section])[field] = value
                verify.compare(original, other)

    def test_malformed_results_never_yield_a_receipt(self):
        for section, field, value in (
            (None, "at", "2026-02-30T00:00:00Z"),
            (None, "at", "2026-01-02T03:04:05+00:00"),
            (None, "at", "0001-01-01T00:00:00.000000000Z"),
            (None, "extra", "not a receipt field"),
            ("binding", "release_id", "release\n1"),
            ("binding", "release_version", True),
            ("binding", "release_fence", 0),
            ("binding", "static_intent_digest", digest("G")),
            ("schedule", "due", 4),
            ("schedule", "due", True),
            ("schedule", "declarations", 3.0),
        ):
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                other = preview()
                (other if section is None else other[section])[field] = value
                verify.compare(preview(), other)

    def test_read_rejects_duplicate_keys_and_an_oversized_result(self):
        with TemporaryDirectory() as directory:
            result = Path(directory, "preview.json")
            result.write_text(json.dumps(preview()), encoding="utf-8")
            self.assertEqual(verify.read_result(result), preview())
            result.write_bytes(b'{"schedule":{"due":0,"due":1}}')
            with self.assertRaisesRegex(ValueError, "duplicate key"):
                verify.read_result(result)
            result.write_bytes(b" " * 8193)
            with self.assertRaisesRegex(ValueError, "exceeds its bound"):
                verify.read_result(result)
