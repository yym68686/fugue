import json
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from scripts import verify_signed_heartbeat_retention_api_rollout as rollout
from scripts.provision_observation_worker_database import ProvisionError


class SignedHeartbeatAPIRolloutTest(TestCase):
    def setUp(self):
        self.primary = ("postgres", "postgres-uid")
        self.provision = Mock()
        self.provision.find_primary.return_value = self.primary
        self.worker = {"revision": "worker"}
        self.worker_pods = [("worker", "worker-uid")]
        self.previous_api = {"revision": "old", "image": "old-image"}
        self.api = {"revision": "new", "image": "new-image"}
        self.api_pods = [("api-new-a", "new-a"), ("api-new-b", "new-b")]
        self.progress = {"owner": "worker", "fence": True, "transferAt": "2026-12-02T00:01:00Z",
                         "completedPasses": 8, "integrityFailures": 0}
        self.before = {"primary": list(self.primary), "keys": ["keys"], "policy": ["policy"],
                       "worker": [list(pod) for pod in self.worker_pods], "api": [["api-old-a", "old-a"], ["api-old-b", "old-b"]],
                       "progress": {**self.progress, "completedPasses": 3}}

    def observe(self):
        def workload(_provision, target):
            return ("worker-deployment", 1, self.worker_pods) if target == self.worker else ("api-deployment", 2, self.api_pods)

        after = {**self.progress, "completedPasses": 9}
        with (patch.object(rollout, "verify_projected_keys", return_value=("keys",)),
              patch.object(rollout, "verify_policy", return_value=("policy",)),
              patch.object(rollout, "verify_workload", side_effect=workload),
              patch.object(rollout, "api_target", side_effect=[self.previous_api, self.api]),
              patch.object(rollout, "checked_rollback", return_value=("old", "old-image")),
              patch.object(rollout, "read_progress", return_value=self.progress),
              patch.object(rollout, "verify_collector"),
              patch.object(rollout, "wait_progress", return_value=after) as wait):
            result = rollout.continuity(self.provision, {"worker": self.worker}, {}, {}, {}, receipt={}, before=self.before)
            wait.assert_called_once_with(self.provision, self.primary, self.progress, 150)
            return result

    def test_requires_another_commit_after_both_api_pods_are_replaced(self):
        result = self.observe()
        self.assertEqual(result["afterReplacement"]["completedPasses"], 8)
        self.assertEqual(result["progress"]["completedPasses"], 9)

    def test_rejects_an_old_api_uid_or_a_regressed_checkpoint(self):
        self.api_pods[0] = ("changed-name", "old-a")
        with self.assertRaises(ProvisionError):
            self.observe()
        self.api_pods[0] = ("api-new-a", "new-a")
        self.progress["completedPasses"] = 2
        with self.assertRaises(ProvisionError):
            self.observe()

    def test_grants_only_view_read_on_the_observed_database(self):
        config = json.loads(Path("deploy/releases/storage-audit-worker/database.json").read_text())
        self.provision.config = {**config, "role": "fugue_observation_fixture"}
        rollout.grant_status_read(self.provision, config, list(self.primary))
        primary, sql = self.provision.sql.call_args.args
        self.assertEqual(primary, self.primary[0])
        self.assertIn("GRANT SELECT ON fugue_observation_maintenance.heartbeat_retention_worker_progress", sql)
        self.assertIn("SET LOCAL ROLE " + config["apiRole"], sql)
        self.assertIn("completed_passes > 0", sql)
        self.assertNotIn("GRANT EXECUTE", sql)
        self.provision.sql.reset_mock()
        with self.assertRaises(ProvisionError):
            rollout.grant_status_read(self.provision, {**config, "database": "wrong_fixture"}, list(self.primary))
        with self.assertRaises(ProvisionError):
            rollout.grant_status_read(self.provision, config, [self.primary[0], "replaced-pod"])
        self.provision.sql.assert_not_called()
