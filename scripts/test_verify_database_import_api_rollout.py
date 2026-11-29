import unittest
from unittest.mock import Mock, patch

from scripts import verify_database_import_api_rollout as rollout
from scripts.provision_observation_worker_database import ProvisionError


class DatabaseImportCleanupContinuityTest(unittest.TestCase):
    def setUp(self):
        self.provision = Mock()
        self.primary = "primary", "primary-uid"
        self.provision.find_primary.return_value = self.primary
        self.prior = {"revision": "a" * 40, "image": "ghcr.io/example/api@sha256:" + "1" * 64}
        self.candidate = {"revision": "b" * 40, "image": "ghcr.io/example/api@sha256:" + "2" * 64}
        self.active = {"owner": "worker", "fenced": True, "transferUnix": 100}
        self.handoff = {"writerTransferred": True, "transferUnix": 100, "worker": {}, "lastQueuePoll": 103}
        self.before = {"primary": list(self.primary), "apiDeploymentUID": "api-deployment", "apiGeneration": 10,
                       "apiPods": [["old-1", "old-uid-1"], ["old-2", "old-uid-2"]],
                       "workerPodUID": "worker-uid", "workerRollback": {"revision": "c" * 40}, "lastQueuePoll": 110}
        self.poll = {"workerPodUID": "worker-uid", "workerRollback": self.before["workerRollback"], "lastQueuePoll": 120}
        self.serving = ("api-deployment", 11, [("new-1", "new-uid-1"), ("new-2", "new-uid-2")])

    def observe(self):
        with (patch.object(rollout, "api_target", side_effect=[self.candidate, self.prior]),
              patch.object(rollout, "checked_rollback", return_value=(self.prior["revision"], self.prior["image"])),
              patch.object(rollout, "verify_workload", return_value=self.serving),
              patch.object(rollout, "schema_replay_compatible", return_value=True),
              patch.object(rollout, "read_active_boundary", return_value=self.active),
              patch.object(rollout.time, "time", return_value=115),
              patch.object(rollout, "wait_for_active_poll", return_value=self.poll) as poll):
            receipt = {"topDigest": "sha256:" + "2" * 64}
            evidence = rollout.observe(self.provision, self.handoff, "d" * 40, {}, receipt, self.before)
            poll.assert_called_once_with(self.provision, self.handoff["worker"], self.primary, self.active, after_poll=115)
            return evidence

    def test_preserves_writer_and_requires_progress_after_api_baseline(self):
        evidence = self.observe()
        self.assertEqual(self.serving[2], evidence["apiPods"])
        self.assertEqual(self.before["workerPodUID"], evidence["workerPodUID"])
        self.assertEqual(120, evidence["lastQueuePoll"])

    def test_rejects_a_retained_api_replica(self):
        self.serving[2][0] = ("old-1", "old-uid-1")
        with self.assertRaisesRegex(ProvisionError, "disagrees with the baseline"):
            self.observe()

    def test_rejects_a_restarted_worker_or_different_transfer(self):
        self.poll["workerPodUID"] = "replacement-worker-uid"
        with self.assertRaisesRegex(ProvisionError, "worker or its rollback changed"):
            self.observe()
        self.active["transferUnix"] += 1
        with self.assertRaisesRegex(ProvisionError, "ownership disagrees"):
            self.observe()


if __name__ == "__main__":
    unittest.main()
