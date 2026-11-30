"""An active inventory worker may be replaced only with live continuity evidence."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import unittest
from unittest.mock import Mock, patch

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_inventory_active_rollout import verify


class BackupInventoryActiveRolloutTest(unittest.TestCase):
    def setUp(self):
        now = datetime.now(timezone.utc)
        self.state = {"owner": "worker", "transferAt": (now - timedelta(hours=1)).isoformat(),
                      "progress": {"committed_pages": 7, "first_page_at": (now - timedelta(minutes=59)).isoformat(),
                                   "last_page_at": (now - timedelta(minutes=1)).isoformat()}}
        self.next_state = deepcopy(self.state)
        self.next_state["progress"].update(committed_pages=8, last_page_at=now.isoformat())
        self.api = {"revision": "api", "image": "api-image"}
        self.previous = {"revision": "worker-old", "image": "worker-old-image"}
        self.worker = {"revision": "worker-new", "image": "worker-new-image"}
        self.api_executor = {"workload": ("api-deployment", 70, [("a", "a-old"), ("b", "b-old")]),
                             "rollback": ("previous-api", "previous-api-image")}
        self.previous_executor = {"workload": ("worker-deployment", 12, [("old", "old-id")]),
                                  "rollback": ("first-worker", "first-worker-image")}
        self.worker_executor = {"workload": ("worker-deployment", 13, [("new", "new-id")]),
                                "rollback": ("worker-old", "worker-old-image")}
        self.database = ("db-primary", "db-id")
        self.provision = Mock()
        self.provision.find_primary.return_value = self.database
        self.before = json.loads(json.dumps({"state": self.state, "api": self.api, "apiExecutor": self.api_executor,
                                              "database": self.database, "worker": self.previous,
                                              "workerExecutor": self.previous_executor}))

    def check(self, *, baseline=False, final_api=None, outstanding=0):
        module = "scripts.verify_backup_inventory_active_rollout."
        worker_executor = self.previous_executor if baseline else self.worker_executor
        endpoint_checks = iter((self.api_executor, worker_executor, final_api or self.api_executor, worker_executor))
        with (patch(module + "executor", side_effect=lambda *_: next(endpoint_checks)),
              patch(module + "observe", return_value=self.state),
              patch(module + "observe_credentials", return_value={"outstanding": outstanding}),
              patch(module + "observe_worker_page", return_value=(self.next_state, 123)) as witness):
            if baseline:
                result = verify(self.provision, self.api, self.previous, self.previous)
            else:
                result = verify(self.provision, self.api, self.worker, self.previous, self.before)
            witness.assert_called_once_with(self.provision, self.database, worker_executor["workload"], self.state,
                                            require_new=not baseline)
            return result

    def test_baseline_and_replacement_witness_keep_api_and_pin_rollback(self):
        self.assertEqual(self.check(baseline=True)["worker"], self.previous)
        result = self.check()
        self.assertEqual(result["apiExecutor"], self.api_executor)
        self.assertEqual(result["workerExecutor"], self.worker_executor)
        self.assertEqual(result["state"]["progress"]["committed_pages"], 8)

    def test_old_pod_or_different_rollback_cannot_satisfy_the_gate(self):
        original = self.worker_executor
        for changed in ({"workload": ("worker-deployment", 13, [("old", "old-id")])},
                        {"rollback": ("wrong", "wrong-image")}):
            self.worker_executor = {**original, **changed}
            with self.subTest(changed=changed), self.assertRaisesRegex(ProvisionError, "independently replaced"):
                self.check()

    def test_changed_epoch_or_regressed_progress_is_rejected(self):
        for key, value in (("first_page_at", self.state["progress"]["last_page_at"]), ("committed_pages", 2)):
            original = self.state["progress"][key]
            self.state["progress"][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(ProvisionError, "epoch changed or durable progress regressed"):
                self.check()
            self.state["progress"][key] = original

    def test_api_change_or_outstanding_credentials_fails_closed(self):
        moved_api = {**self.api_executor, "workload": ("api-deployment", 71, [("c", "c-new"), ("d", "d-new")])}
        with self.assertRaisesRegex(ProvisionError, "changed during"):
            self.check(final_api=moved_api)
        with self.assertRaisesRegex(ProvisionError, "migrated credentials"):
            self.check(outstanding=1)


if __name__ == "__main__":
    unittest.main()
