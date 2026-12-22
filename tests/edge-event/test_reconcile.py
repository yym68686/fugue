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

    def test_service_joins_origin_by_edge_id_and_both_byte_counts(self):
        for case in ("ok", "wrong-id", "wrong-body", "wrong-reply", "no-write", "unexpected-receipt"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "input").mkdir()
                (root / "input/result").write_text('{"n":1,"post":1}')
                origins = {"read": [0, 24], "send": [1456108, 10]}
                if case == "wrong-id":
                    origins["unknown"] = origins.pop("read")
                if case == "wrong-body":
                    origins["send"][0] -= 1
                if case == "wrong-reply":
                    origins["read"][1] -= 1
                (root / "input/origin.json").write_text(json.dumps(origins))
                receipts = int(case == "unexpected-receipt")
                (root / "final").write_text(f"oom_kill 0\n2048\n{receipts}\nfalse 0 false\n")
                with gzip.open(root / "edge.gz", "wt") as log:
                    for key, method, sent, received in (("read", "GET", 0, 24), ("send", "POST", 1456108, 10)):
                        summary = {"edge_request_id": key, "origin_wrote_request": case != "no-write",
                                   "request_body_read_bytes": sent, "request_body_complete": True}
                        event = {"event_type": "request_fact", "method": method, "trace_id": "trace-" + key,
                                 "origin_connected": True, "bytes_in": sent, "bytes_out": received,
                                 "summary_json": json.dumps(summary), "status_code": 200}
                        log.write(json.dumps(event) + "\n")
                out = io.StringIO()
                with redirect_stdout(out):
                    if case == "ok":
                        reconcile(root, "service")
                    else:
                        with self.assertRaisesRegex(ValueError, "service_dispatch"):
                            reconcile(root, "service")
                report = json.loads(out.getvalue())
                self.assertEqual(report["accounting"]["transactions"], 2)
                self.assertEqual(report["failures"], [] if case == "ok" else ["service_dispatch"])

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

    def test_withdrawal_correlates_admission_without_exporting_identifiers(self):
        row = {"transaction": "9" * 32, "phase": "withdrawn", "sequence": 2,
               "request_forwarded": 0, "response_forwarded": 0,
               "started": "2026-01-01T00:00:00Z", "updated": "2026-01-01T00:00:03.200Z"}
        event = {"event_type": "edge_transfer_admission", "outcome": "withdrawn",
                 "transaction": row["transaction"], "acquire_ms": 1, "journal_ms": 3198,
                 "recheck_ms": "untrusted text", "detail": "untrusted text",
                 "observed_at": row["updated"]}
        expected = {"start_ms": 1767225600000, "elapsed_ms": 3200,
                    "withdrawn": True, "journal_failed": False}
        report = self.failed_report(row=row)
        self.assertEqual(report["admissionTimings"], [expected])
        report = self.failed_report(event=event, row=row)
        self.assertEqual(report["failures"], ["rejected"])
        self.assertEqual(report["admissionTimings"], [
            dict(expected, journal_ms=3198, acquire_ms=1, observed_ms=1767225603200)])
        self.assertNotIn(row["transaction"], json.dumps(report))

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
