import unittest
from unittest.mock import Mock, patch

from scripts import database_import_rollout_drain as drain, verify_database_import_worker_rollout as rollout
from scripts.provision_observation_worker_database import ProvisionError


class ImportWorkerRolloutTest(unittest.TestCase):
    def setUp(self):
        self.provision = Mock()
        self.primary = "primary", "primary-uid"
        self.provision.find_primary.return_value = self.primary
        self.old_worker = {"revision": "old-revision", "image": "old-image", "runtimeDigests": ["old-image"]}
        self.new_worker = {"revision": "new-revision", "image": "new-image", "runtimeDigests": ["new-image"]}
        self.state = {"owner": "worker", "fenced": True, "transferUnix": 100}
        self.handoff = {**self.state, "writerTransferred": True, "worker": self.old_worker}
        self.before = {"primary": list(self.primary), "generation": 2, "deploymentUID": "deployment-uid",
                       "workerPodUID": "old-pod-uid", "lastQueuePoll": 150, "worker": self.old_worker}
        self.workload = "deployment-uid", 3, [("new-pod", "new-pod-uid")]
        self.progress = {**self.state, "workerPodUID": "new-pod-uid", "lastQueuePoll": 165,
                         "workerRollback": {"revision": "old-revision", "image": "old-image"}}

    def observe(self):
        with (patch.object(rollout, "verify_workload", return_value=self.workload),
              patch.object(rollout, "read_active_boundary", return_value=self.state),
              patch.object(rollout, "wait_for_active_poll", return_value=self.progress) as poll,
              patch.object(rollout.time, "time", return_value=160)):
            result = rollout.observe(self.provision, self.new_worker, self.handoff, self.before)
            poll.assert_called_once_with(self.provision, self.new_worker, self.primary, self.state, after_poll=160)
            return result

    def test_independent_worker_replacement_preserves_owner(self):
        result = self.observe()
        self.assertTrue(result["workerReplaced"])
        self.assertEqual(165, result["lastQueuePoll"])

    def test_rejects_old_pod_or_wrong_rollback(self):
        original = self.workload
        self.workload = ("deployment-uid", 3, [("old-pod", "old-pod-uid")])
        with self.assertRaisesRegex(ProvisionError, "was not replaced independently"):
            self.observe()
        self.workload = original
        self.progress["workerRollback"]["revision"] = "different"
        with self.assertRaisesRegex(ProvisionError, "verified predecessor"):
            self.observe()

    def test_rejects_changed_transfer_even_when_worker_appears_ready(self):
        self.state["transferUnix"] = 101
        with self.assertRaisesRegex(ProvisionError, "does not match its transfer receipt"):
            self.observe()

    def test_resume_confirms_claims_open_without_changing_owner(self):
        self.provision.identity_sql.return_value = "SELECT 1;"
        self.provision.sql.side_effect = ["1\nt", "1\nt"]
        with patch.object(drain, "read_active_boundary", return_value=self.state):
            result = drain.release_drain(self.provision, self.primary, "123456:1")
        self.assertEqual(result, {**self.state, "claimsPaused": False})
        statement = self.provision.sql.call_args.args[1]
        self.assertIn("WHERE release_id = '123456:1'", statement)
        self.assertIn("WHERE expires_at > clock_timestamp()", statement)

    def test_resume_rejects_another_rollout_pause(self):
        self.provision.identity_sql.return_value = "SELECT 1;"
        self.provision.sql.side_effect = ["1\nt", "1\nf"]
        with (patch.object(drain, "read_active_boundary", return_value=self.state),
              self.assertRaisesRegex(ProvisionError, "still paused by another rollout")):
            drain.release_drain(self.provision, self.primary, "123456:1")


if __name__ == "__main__":
    unittest.main()
