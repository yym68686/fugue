"""Failure reports from the isolated capacity run."""

import gzip
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import tarfile
import tempfile
import unittest

from reconcile import reconcile


class TestCapacityReport(unittest.TestCase):
    def failed_report(self, *, event=None, row=None, code=0):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "input").mkdir()
            (root / "input/result").write_text('{"n":1,"post":0}')
            (root / "final").write_text(f"oom 0\noom_kill 0\n2048\n0\nfalse {code} false\n")
            with tarfile.open(root / "receipts.tar.gz", "w:gz"):
                pass
            if row:
                (root / "input/collected").write_text(json.dumps({"receipts": [row]}))
            with gzip.open(root / "edge.gz", "wt") as log:
                if event:
                    log.write(json.dumps(event) + "\n")
            output = io.StringIO()
            with redirect_stdout(output), self.assertRaises(ValueError):
                reconcile(root)
            return json.loads(output.getvalue())

    def test_withdrawal_is_neither_a_dispatch_nor_an_unresolved_grant(self):
        for phase, up, expected in (
            ("withdrawn", 0, ["rejected"]),
            ("withdrawn", 1, ["receipts", "request_count"]),
            ("pending", 0, ["receipts", "request_count"]),
        ):
            with self.subTest(phase=phase, up=up):
                row = {"transaction": "1" * 32, "phase": phase, "sequence": 2,
                       "request_forwarded": up, "response_forwarded": 0}
                report = self.failed_report(row=row)
                self.assertEqual(report["failures"], expected)
                self.assertEqual(report["accounting"]["transactions"], 0)

    def test_failed_journal_still_rejects_the_request_and_preserves_uncertainty(self):
        key = "1" * 32
        event = {"event_type": "edge_transfer_admission", "outcome": "journal_failed", "transaction": key}
        report = self.failed_report(event=event)
        self.assertEqual(report["failures"], ["rejected"])
        self.assertEqual(report["accounting"]["journalFailures"], 1)
        self.assertEqual(report["accounting"]["countGap"], 0)
        pending = {"transaction": key, "phase": "pending", "sequence": 1}
        report = self.failed_report(event=event, row=pending)
        self.assertEqual(report["failures"], ["receipts", "rejected"])

    def test_rejection_does_not_hide_proxy_exit(self):
        event = {"event_type": "request_fact", "status_code": 503}
        for code in (0, 1):
            with self.subTest(exit_code=code):
                report = self.failed_report(code=code, event=event)
                self.assertEqual(report["accounting"]["rejected"], 1)
                self.assertEqual(report["shutdown"], {
                    "exitCode": code, "oomKilled": False, "oomKills": 0, "running": False,
                })
                self.assertEqual(report["failures"], ["rejected", "shutdown"] if code else ["rejected"])

    def test_queue_deadline_reports_the_underlying_limit_without_raw_details(self):
        capacity = {"reason": "queue_deadline", "limit": "process_memory", "active": 42}
        event = {"event_type": "request_fact", "status_code": 503,
                 "summary_json": json.dumps({"edge_capacity": capacity})}
        report = self.failed_report(event=event)
        self.assertEqual(report["rejectionReasons"], {"queue_deadline": 1})
        self.assertEqual(report["rejectionLimits"], {"process_memory": 1})
        self.assertEqual(report["failures"], ["rejected"])
        capacity["limit"] = "unexpected free text"
        event["summary_json"] = json.dumps({"edge_capacity": capacity})
        report = self.failed_report(event=event)
        self.assertEqual(report["rejectionLimits"], {"unclassified": 1})

    def test_aborted_upload_counts_actual_bytes_and_fails_the_load_goal(self):
        event = {"event_type": "request_fact", "trace_id": "3" * 32, "status_code": 502,
                 "bytes_in": 1024, "bytes_out": 0, "summary_json": '{"request_body_read_bytes":64}'}
        row = {"transaction": event["trace_id"], "sequence": 2, "phase": "abort",
               "request_forwarded": 64, "response_forwarded": 0}
        report = self.failed_report(event=event, row=row)
        self.assertEqual(report["failures"], ["aborted"])
        self.assertEqual(report["accounting"]["aborted"], 1)
        self.assertEqual(report["accounting"]["mismatched"], 0)
        for invalid in (dict(row, request_forwarded=1024), dict(row, response_forwarded=1),
                        dict(row, http_status=200)):
            with self.subTest(receipt=invalid):
                report = self.failed_report(event=event, row=invalid)
                self.assertEqual(report["failures"], ["receipts", "aborted"])
        report = self.failed_report(event=dict(event, summary_json="{}"), row=dict(row, request_forwarded=0))
        self.assertEqual(report["failures"], ["receipts", "aborted"])

    def test_aborted_stream_preserves_the_received_status(self):
        for status in (200, 503):
            with self.subTest(status=status):
                event = {"event_type": "request_fact", "trace_id": "4" * 32, "status_code": status,
                         "bytes_in": 0, "bytes_out": 64, "summary_json": "{}"}
                row = {"transaction": event["trace_id"], "sequence": 3, "phase": "abort",
                       "http_status": status, "request_forwarded": 0, "response_forwarded": 64}
                report = self.failed_report(event=event, row=row)
                self.assertEqual(report["failures"], ["aborted"])
                self.assertEqual(report["accounting"]["rejected"], 0)
                self.assertEqual(report["rejectionReasons"], {})
                self.assertEqual(report["rejectionLimits"], {})


if __name__ == "__main__":
    unittest.main()
