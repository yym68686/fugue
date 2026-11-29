import unittest
from unittest.mock import Mock, patch

from scripts import verify_tls_issuer_api_rollout as rollout
from scripts.provision_observation_worker_database import ProvisionError


class TLSIssuerContinuityTest(unittest.TestCase):
    def setUp(self):
        self.provision = Mock()
        self.primary = "database", "primary-uid"
        self.provision.find_primary.return_value = self.primary
        self.prior = {"revision": "previous", "image": "previous-image"}
        self.candidate = {"revision": "forward", "image": "forward-image"}
        self.worker = {"revision": "worker"}
        self.rollback = {"revision": "rollback"}
        self.persisted = {"owner": "worker", "fenced": True, "transferUnix": 100, "policyGeneration": 4}
        self.handoff = {**self.persisted, "writerTransferred": True, "activePassObserved": True,
                        "worker": self.worker, "workerRollback": self.rollback}
        self.declaration = {"workerRevision": "worker", "rollbackRevision": "rollback", "apiFloor": "floor"}
        self.before = {"primary": list(self.primary), "apiDeploymentUID": "api-uid", "apiGeneration": 3,
                       "apiPods": [["previous-one", "old-1"], ["previous-two", "old-2"]],
                       "pods": [["issuer", "issuer-uid"]], "lastActivePass": 120}
        self.active = {**self.persisted, "pods": [("issuer", "issuer-uid")], "lastActivePass": 160}
        self.serving = ("api-uid", 4, [("forward-one", "new-1"), ("forward-two", "new-2")])

    def observe(self):
        with (patch.object(rollout, "verify_api", return_value={**self.candidate, "rollback": self.prior}),
              patch.object(rollout, "api_target", side_effect=[self.candidate, self.prior]),
              patch.object(rollout, "verify_workload", return_value=self.serving),
              patch.object(rollout, "verify_worker_rollback"),
              patch.object(rollout, "observe_owner", return_value=self.persisted),
              patch.object(rollout.time, "time", return_value=150),
              patch.object(rollout, "observe_release", return_value=self.active) as observe):
            result = rollout.observe(self.provision, self.declaration, self.handoff, {}, {}, self.before)
            observe.assert_called_once_with(self.provision, self.worker, expected_owner="worker", after=150)
            return result

    def test_waits_for_the_same_worker_after_full_api_replacement(self):
        evidence = self.observe()
        self.assertEqual(evidence["lastActivePass"], 160)
        self.assertEqual(evidence["apiRollback"], self.prior)
        self.assertEqual(evidence["apiPods"], self.serving[2])

    def test_rejects_an_old_pod_or_a_replaced_worker(self):
        forward = self.serving[2][0]
        self.serving[2][0] = ("previous-one", "old-1")
        with self.assertRaisesRegex(ProvisionError, "did not replace both API Pods"):
            self.observe()
        self.serving[2][0] = forward
        self.active["pods"] = [("issuer", "replacement-uid")]
        with self.assertRaisesRegex(ProvisionError, "issuer Pod changed"):
            self.observe()

    def test_rejects_a_different_transfer(self):
        self.persisted["transferUnix"] += 1
        with self.assertRaisesRegex(ProvisionError, "ownership changed"):
            self.observe()


if __name__ == "__main__":
    unittest.main()
