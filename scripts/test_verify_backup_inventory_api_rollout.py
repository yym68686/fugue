"""The backup inventory API release must preserve its independent writer."""

from contextlib import ExitStack
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import Mock, patch

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_inventory_api_rollout import verify


class BackupInventoryAPIRolloutTest(unittest.TestCase):
    def setUp(self):
        now = datetime.now(timezone.utc)
        self.state = {"owner": "worker", "transferAt": (now - timedelta(hours=1)).isoformat(), "progress": {
            "committed_pages": 9, "first_page_at": (now - timedelta(minutes=55)).isoformat(),
            "last_page_at": now.isoformat()}}
        self.prior = {"revision": "old-api", "image": "old-api-image"}
        self.current = {"revision": "new-api", "image": "new-api-image"}
        self.worker = {"revision": "current-worker", "image": "current-worker-image"}
        self.primary = ("db", "db-uid")
        self.worker_live = ("worker-deployment", 3, [("worker", "worker-uid")])
        self.worker_rollback = ("old-worker", "old-worker-image")
        self.api_old = {"workload": ["api-deployment", 70, [["api-a", "old-a"], ["api-b", "old-b"]]],
                        "rollback": ["older-api", "older-api-image"]}
        self.recovery = {"workerReplaced": True, "api": self.prior, "worker": self.worker,
                         "database": list(self.primary), "state": self.state,
                         "executors": {"api": self.api_old, "worker": {
                             "workload": ["worker-deployment", 3, [["worker", "worker-uid"]]],
                             "rollback": list(self.worker_rollback)}}}
        self.release = {"worker": dict(zip(("revision", "image"), self.worker_rollback))}
        self.before = {"api": self.api_old, "worker": self.worker, "database": list(self.primary), "state": self.state}
        self.service = Mock()
        self.service.find_primary.return_value = self.primary

    def check(self, api_live, api_rollback, worker_live=None, *, after=True, final_api=None):
        module = "scripts.verify_backup_inventory_api_rollout."
        worker_live = self.worker_live if worker_live is None else worker_live
        with ExitStack() as stack:
            api_checks = iter((api_live, final_api if final_api is not None else api_live))
            stack.enter_context(patch(module + "verify_workload", side_effect=lambda _provision, target, **_: (
                worker_live if target == self.worker else next(api_checks))))
            stack.enter_context(patch(module + "checked_rollback", side_effect=lambda _provision, component, *_args, **_: (
                api_rollback if component == "api" else self.worker_rollback)))
            stack.enter_context(patch(module + "api_target", side_effect=lambda _release, _intent, receipt: (
                self.current if receipt else self.prior)))
            source_check = stack.enter_context(patch(module + "check_api_predecessor"))
            stack.enter_context(patch(module + "observe_credentials", return_value={"outstanding": 0}))
            stack.enter_context(patch(module + "observe", return_value=self.state))
            next_state = deepcopy(self.state)
            next_state["progress"]["committed_pages"] += 1
            progress = stack.enter_context(patch(module + "observe_worker_page", return_value=(next_state, 123)))
            args = ({"receipt": True}, self.before) if after else ()
            result = verify(self.service, self.release, self.recovery, {}, *args)
            progress.assert_called_once_with(self.service, self.primary, self.worker_live, self.state, require_new=after)
            self.assertEqual(source_check.call_count, 0 if after else 2)
            return result

    def test_preflight_admits_a_newer_compatible_api_and_rejects_concurrent_change(self):
        api = ("api-deployment", 71, [("api-c", "new-c"), ("api-d", "new-d")])
        rollback = ("older-api", "older-api-image")
        self.assertEqual(self.check(api, rollback, after=False)["apiTarget"], self.prior)
        changed = (api[0], api[1], [("api-c", "other-c"), api[2][1]])
        with self.assertRaisesRegex(ProvisionError, "changed during rollout"):
            self.check(api, rollback, after=False, final_api=changed)

    def test_replacement_of_both_api_pods_checks_a_new_independent_page(self):
        api = ("api-deployment", 71, [("api-c", "new-c"), ("api-d", "new-d")])
        result = self.check(api, ("old-api", "old-api-image"))
        self.assertEqual(result["workerPods"], self.worker_live[2])
        self.assertEqual(result["state"]["progress"]["committed_pages"], 10)

    def test_missing_replacement_or_different_worker_or_rollback_refuses_cleanup_evidence(self):
        new_api = ("api-deployment", 71, [("api-c", "new-c"), ("api-d", "new-d")])
        partial_api = ("api-deployment", 71, [("api-a", "old-a"), ("api-d", "new-d")])
        replaced_worker = ("worker-deployment", 4, [("worker", "unexpected-worker")])
        expected = ("old-api", "old-api-image")
        for case in ((partial_api, expected, None), (new_api, expected, replaced_worker),
                     (new_api, ("older-api", "older-api-image"), None)):
            with self.subTest(case=case), self.assertRaises(ProvisionError):
                self.check(*case)


if __name__ == "__main__":
    unittest.main()
