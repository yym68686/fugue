from contextlib import ExitStack
from datetime import datetime
import json
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlparse

from scripts import verify_observation_worker_recovery as recovery


WORKER = dict(deployment="observation", container="observation-worker",
              image="registry.test/worker@sha256:" + "a" * 64, revision="b" * 40, replicas=1)
CUTOFF = "2026-11-28T11:12:28+00:00"
BEFORE = dict(owner="worker", fence=True, transferAt="2026-11-26T10:00:00+00:00",
              completedAt="2026-11-28T11:13:00+00:00", completedPasses=7)
AFTER = dict(BEFORE, completedAt="2026-11-28T11:14:00+00:00", completedPasses=8)
LIVE = ("deployment", 2, [("observation", "new-pod")])


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.provision = Mock()
        self.provision.find_primary.return_value = ("primary", "uid")
        methods = ExitStack()
        self.addCleanup(methods.close)
        self.live = methods.enter_context(patch.object(recovery, "verify_workload", return_value=LIVE))
        self.rollback = methods.enter_context(patch.object(recovery, "checked_rollback", return_value=("previous", "image")))
        self.policy = methods.enter_context(patch.object(recovery, "verify_policy", return_value=("policy", "revision")))
        self.database = methods.enter_context(patch.object(
            recovery, "observe_database", return_value={"owner": "worker", "watermark": CUTOFF}))
        self.rollup = methods.enter_context(patch.object(
            recovery, "verify_committed_progress", return_value={"podUID": "new-pod"}))
        self.samples = methods.enter_context(patch.object(recovery, "sample_progress"))
        self.samples.side_effect = [{target: BEFORE for target in recovery_targets()},
                                    {target: AFTER for target in recovery_targets()}]
        self.evidence = methods.enter_context(patch.object(recovery, "evidence_progress", side_effect=[BEFORE, AFTER]))
        self.collector = methods.enter_context(patch.object(recovery, "verify_collector"))

    def verify(self):
        return recovery.verify_recovery(self.provision, WORKER, datetime.fromisoformat(CUTOFF), {}, {},
                                        retention_wait_seconds=0)

    def test_requires_fresh_progress_and_receipts(self):
        result = self.verify()
        self.assertIs(result["ownershipChanged"], False)
        self.assertEqual(result["qualityEvidence"]["after"]["completedPasses"], 8)
        self.assertEqual(self.collector.call_count, 3)
        self.assertEqual(self.rollback.call_count, 2)

    def test_fails_if_a_retention_lane_stalls(self):
        self.evidence.side_effect = [BEFORE, BEFORE]
        with self.assertRaisesRegex(recovery.ProvisionError, "not all retention lanes advanced"):
            self.verify()

    def test_fails_if_owner_changes(self):
        self.evidence.side_effect = [BEFORE, dict(AFTER, owner="api")]
        with self.assertRaisesRegex(recovery.ProvisionError, "ownership or retention fence changed"):
            self.verify()

    def test_fails_if_exact_pod_or_rollback_changes(self):
        self.rollback.side_effect = [("previous", "image"), ("changed", "image")]
        with self.assertRaisesRegex(recovery.ProvisionError, "rollback changed"):
            self.verify()

    def test_rejects_unpinned_image(self):
        with self.assertRaisesRegex(ValueError, "worker identity"):
            recovery.parse_request({"worker": dict(WORKER, image="registry.test/worker:latest"), "notBefore": CUTOFF})

    def test_rejects_convergence_start_earlier_than_the_pinned_cutoff(self):
        with self.assertRaisesRegex(ValueError, "version cutoff"):
            recovery.parse_request({"worker": WORKER, "notBefore": CUTOFF,
                                    "convergenceFrom": "2026-11-28T11:12:27+00:00", "convergenceSegment": 1})

    def test_requires_explicit_valid_segment(self):
        base = {"worker": WORKER, "notBefore": CUTOFF, "convergenceFrom": CUTOFF}
        with self.assertRaisesRegex(ValueError, "declaration"):
            recovery.parse_request(base)
        for value in (True, 0, -1, 3, "1"):
            with self.subTest(segment=value), self.assertRaisesRegex(ValueError, "invalid convergence segment"):
                recovery.parse_request(dict(base, convergenceSegment=value))
        self.assertEqual(recovery.parse_request(dict(base, convergenceSegment=2))[-1], 2)


class ConvergenceTests(unittest.TestCase):
    def setUp(self):
        self.provision = Mock()
        self.start = datetime.fromisoformat(CUTOFF)
        self.middle = int(self.start.timestamp()) + recovery.CONVERGENCE_SEGMENT_SECONDS
        self.end = int(self.start.timestamp()) + recovery.CONVERGENCE_SECONDS
        self.skip_second = False
        self.result_pod = "observation-verified"

        def metrics(_get, _raw, address):
            self.assertEqual(urlparse(address).path, "/metrics/query_range")
            params = parse_qs(urlparse(address).query)
            self.assertIn('pod="observation-verified"', params["query"][0])
            first, last, step = (int(params[key][0]) for key in ("start", "end", "step"))
            self.assertIn(last, (self.middle, self.end))
            self.assertEqual(last - first, 43_200)
            points = [[timestamp, "1"] for timestamp in range(first, last + step, step)]
            if self.skip_second:
                points[1][1] = "0"
            return json.dumps({"status": "success", "data": {"resultType": "matrix", "result": [
                {"metric": {"pod": self.result_pod}, "values": points},
            ]}})

        self.provision.kube.side_effect = metrics
        collectors = patch.object(recovery, "ready_collector_paths", return_value=["/metrics"])
        self.addCleanup(collectors.stop)
        collectors.start()

    def observe(self, now=None, segment=1):
        return recovery.verify_convergence(self.provision, {}, "observation-verified", self.start,
                                           segment, self.end if now is None else now)

    def test_requires_all_minute_samples_on_every_signal(self):
        receipt = self.observe()
        self.assertEqual(receipt["samplesPerCheck"], 721)
        self.assertEqual(len(receipt["checkedSignals"]), 8)
        self.assertEqual(self.provision.kube.call_count, 8)

    def test_rejects_a_nonconverged_signal(self):
        self.skip_second = True
        with self.assertRaisesRegex(recovery.ProvisionError, "gaps or unhealthy samples"):
            self.observe()

    def test_rejects_a_different_pod(self):
        self.result_pod = "other-observation"
        with self.assertRaisesRegex(recovery.ProvisionError, "gaps or unhealthy samples"):
            self.observe()

    def test_rejects_a_short_window_before_querying(self):
        with self.assertRaisesRegex(recovery.ProvisionError, "has not elapsed"):
            self.observe(now=self.middle - 1)
        self.provision.kube.assert_not_called()

    def full_receipt(self, segment, uid="pod-uid"):
        history = dict(self.observe(segment=segment), deploymentUID="deployment-uid", generation=2,
                       pod="observation-verified", podUID=uid)
        return {"worker": WORKER, "convergence": history, "rollup": {"after": {"podUID": uid}},
                "rollback": {"revision": "previous", "image": "image"}, "ownershipChanged": False}

    def test_combines_two_retention_safe_queries_without_double_counting(self):
        first = self.full_receipt(1)
        second = self.full_receipt(2)
        combined = recovery.combine_convergence_receipts(first, second)
        self.assertEqual(combined["samplesPerCheck"], 1441)
        self.assertEqual(combined["from"], CUTOFF)
        self.assertEqual(combined["through"], recovery.utc_time(self.end))

    def test_rejects_a_splice_from_another_pod_or_repeated_segment(self):
        first = self.full_receipt(1)
        with self.assertRaisesRegex(recovery.ProvisionError, "serving worker window"):
            recovery.combine_convergence_receipts(first, self.full_receipt(2, uid="next-pod-uid"))
        with self.assertRaisesRegex(recovery.ProvisionError, "invalid convergence segment"):
            recovery.combine_convergence_receipts(first, first)

    def test_rejects_a_gap_or_changed_signal(self):
        first = self.full_receipt(1)
        second = self.full_receipt(2)
        second["convergence"]["from"] = recovery.utc_time(self.middle + 60)
        with self.assertRaisesRegex(recovery.ProvisionError, "invalid convergence segment"):
            recovery.combine_convergence_receipts(first, second)
        second["convergence"]["from"] = recovery.utc_time(self.middle)
        second["convergence"]["checkedSignals"].pop()
        with self.assertRaisesRegex(recovery.ProvisionError, "invalid convergence segment"):
            recovery.combine_convergence_receipts(first, second)


def recovery_targets():
    return ("network", "performance", "resource-usage")
