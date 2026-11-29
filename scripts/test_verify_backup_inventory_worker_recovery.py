"""Worker replacement evidence must preserve the inventory writer and cursor."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import Mock, patch

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_inventory_worker_recovery import observe_recovery, recovery_targets


class BackupInventoryRecoveryTest(unittest.TestCase):
    def setUp(self):
        now = datetime.now(timezone.utc)
        self.state = {"owner": "worker", "transferAt": (now - timedelta(minutes=10)).isoformat(),
                      "progress": {"committed_pages": 4, "first_page_at": (now - timedelta(minutes=9)).isoformat(),
                                   "last_page_at": (now - timedelta(minutes=2)).isoformat()}}
        self.next_state = deepcopy(self.state)
        self.next_state["progress"].update(committed_pages=5, last_page_at=now.isoformat())
        self.worker = {"revision": "old-revision", "image": "old-image"}
        self.api_target = {"revision": "a" * 40, "image": "ghcr.io/example/api@sha256:" + "b" * 64}
        self.release = {"worker": self.worker, "api": self.api_target}
        api = {"workload": ["api-deployment", 42, [["api-pod", "api-uid"]]], "rollback": ["api-old", "api-image"]}
        self.api = {"workload": ("api-deployment", 42, [("api-pod", "api-uid")]), "rollback": ("api-old", "api-image")}
        old = {"workload": ["worker-deployment", 2, [["worker-old", "worker-uid"]]], "rollback": ["older", "older-image"]}
        handoff_api = {**api, "workload": ["api-deployment", 41, [["api-previous", "prior-uid"]]]}
        self.handoff = {"database": ["db", "db-uid"], "state": self.state, "executors": {"api": handoff_api, "worker": old}}
        self.before = {**self.handoff, "api": self.api_target, "worker": self.worker,
                       "executors": {"api": api, "worker": old}}
        self.provision = Mock()
        self.provision.find_primary.return_value = ("db", "db-uid")
        self.provision.kube.return_value = ("fugue_backup_inventory_store_available 1\n"
                                            "fugue_backup_inventory_owns_execution 1\n"
                                            f"fugue_backup_inventory_last_commit_timestamp_seconds {int(now.timestamp())}\n")

    def verify(self, state, workload, rollback=("old-revision", "old-image")):
        with (patch("scripts.verify_backup_inventory_worker_recovery.check_executors", return_value={"api": self.api}),
              patch("scripts.verify_backup_inventory_worker_recovery.verify_workload", return_value=workload),
              patch("scripts.verify_backup_inventory_worker_recovery.checked_rollback", return_value=rollback),
              patch("scripts.verify_backup_inventory_worker_recovery.observe", return_value=state),
              patch("scripts.verify_backup_inventory_worker_recovery.pod_proxy", return_value="/pod")):
            return observe_recovery(self.provision, self.release, self.handoff, {"revision": "new", "image": "new-image"},
                                    self.before, wait_seconds=0)

    def test_new_worker_proves_a_durable_page_and_keeps_its_rollback(self):
        result = self.verify(self.next_state, ("worker-deployment", 3, [("worker-new", "new-uid")]))
        self.assertTrue(result["workerReplaced"])
        self.assertEqual(result["state"], self.next_state)

    def test_recovery_rejects_no_progress_old_pod_epoch_change_and_wrong_rollback(self):
        new_workload = ("worker-deployment", 3, [("worker-new", "new-uid")])
        other_epoch = {**self.next_state, "transferAt": (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()}
        for case in ((self.state, new_workload, ("old-revision", "old-image")),
                     (self.next_state, ("worker-deployment", 3, [("worker-old", "worker-uid")]), ("old-revision", "old-image")),
                     (other_epoch, new_workload, ("old-revision", "old-image")),
                     (self.next_state, new_workload, ("older", "older-image"))):
            with self.subTest(case=case), self.assertRaises(ProvisionError):
                self.verify(*case)

    def test_recovery_rejects_api_pod_change_during_worker_replacement(self):
        self.api = {**self.api, "workload": ("api-deployment", 42, [("api-restarted", "new-api-uid")])}
        with self.assertRaisesRegex(ProvisionError, "not independently replaced"):
            self.verify(self.next_state, ("worker-deployment", 3, [("worker-new", "new-uid")]))

    def test_api_baseline_requires_the_prescribed_immutable_artifact(self):
        revision = "c" * 40
        digest = "sha256:" + "d" * 64
        receipt = {"apiVersion": "release.fugue.dev/v2", "kind": "ImmutableComponentArtifactReceipt",
                   "component": "api", "sourceSha": revision, "configSha": revision, "ociRevision": revision,
                   "topDigest": digest, "immutableRef": "ghcr.io/example/api@" + digest}
        self.assertEqual(recovery_targets(self.release, receipt, revision)["api"],
                         {"revision": revision, "image": receipt["immutableRef"]})
        for altered in ({"ociRevision": "e" * 40}, {"immutableRef": "ghcr.io/example/api:latest"},
                        {"component": "controller"}):
            with self.subTest(altered=altered), self.assertRaises(ProvisionError):
                recovery_targets(self.release, {**receipt, **altered}, revision)


if __name__ == "__main__":
    unittest.main()
