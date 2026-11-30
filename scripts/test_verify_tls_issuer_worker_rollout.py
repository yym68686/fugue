import json
import unittest
from unittest.mock import Mock, patch

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_tls_issuer_worker_rollout import observe


class WorkerRolloutTest(unittest.TestCase):
    def test_replacement_verifies_pod_api_database_and_actual_rollback(self):
        old = {"image": "old-image", "revision": "old"}
        new = {"image": "new-image", "revision": "new"}
        rollback = {"image": "rollback-image", "revision": "rollback"}
        declaration = {"workerRevision": "old", "rollbackRevision": "rollback", "apiFloor": "api-floor"}
        state = {"owner": "worker", "fenced": True, "transferUnix": 42, "policyGeneration": 13}
        handoff = {**state, "policyGeneration": 1, "worker": old, "workerRollback": rollback,
                   "writerTransferred": True, "activePassObserved": True}
        api = {"image": "api-image", "revision": "api", "rollback": rollback, "pods": [("api", "api-uid")]}
        provision = Mock()
        provision.find_primary.return_value = ("primary", "primary-uid")
        module = "scripts.verify_tls_issuer_worker_rollout"
        with (patch(module + ".observe_owner", return_value=state), patch(module + ".verify_api", return_value=api),
              patch(module + ".verify_workload") as workload, patch(module + ".verify_worker_rollback") as verify_rollback,
              patch(module + ".observe_release") as active, patch(module + ".time.time", return_value=70)):
            old_pod = [("old-pod", "old-uid")]
            workload.return_value = ("deployment", 123, old_pod)
            active.return_value = {**state, "worker": old, "pods": old_pod, "lastActivePass": 60}
            before = json.loads(json.dumps(observe(provision, declaration, handoff, old)))
            self.assertFalse(before["workerReplaced"])
            with self.assertRaises(ProvisionError):
                observe(provision, declaration, handoff, new, before)
            new_pod = [("new-pod", "new-uid")]
            workload.return_value = ("deployment", 124, new_pod)
            active.return_value = {**state, "worker": new, "pods": new_pod, "lastActivePass": 71}
            previous = json.loads(json.dumps(observe(provision, declaration, handoff, new, before)))
            self.assertTrue(previous["workerReplaced"])
            active.assert_called_with(provision, new, expected_owner="worker", after=70)
            verify_rollback.assert_called_with(provision, new, old)
            self.assertFalse(observe(provision, declaration, handoff, new, predecessor=previous)["workerReplaced"])
            verify_rollback.assert_called_with(provision, new, old)
            wrong_pod = {**previous, "pods": [["replacement-pod", "different-uid"]]}
            with self.assertRaisesRegex(ProvisionError, "previous verified replacement"):
                observe(provision, declaration, handoff, new, predecessor=wrong_pod)
            with patch(module + ".verify_api", return_value={**api, "pods": [("other-api", "other-uid")]}):
                with self.assertRaises(ProvisionError):
                    observe(provision, declaration, handoff, new, before)
            with patch(module + ".observe_owner", return_value={**state, "policyGeneration": 14}):
                with self.assertRaises(ProvisionError):
                    observe(provision, declaration, handoff, new, before)
