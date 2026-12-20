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


if __name__ == "__main__":
    unittest.main()
