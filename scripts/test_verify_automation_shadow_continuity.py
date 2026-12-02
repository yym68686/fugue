from copy import deepcopy
import unittest
from unittest.mock import Mock, patch

from scripts import verify_automation_shadow_continuity as continuity
from scripts.provision_observation_worker_database import ProvisionError


def release(component, revision, generation):
    return {"target": {"revision": revision, "image": f"image-{revision}"},
            "deployment": f"deployment-{component}", "generation": generation,
            "pods": [[f"{component}-pod-{generation}", f"{component}-uid-{generation}"]],
            "rollback": ["predecessor", "image-predecessor"]}


def database(completed, timestamp, holder="worker-uid-1", failed=0):
    return {"owner": "worker", "cursor": True, "gateReady": True, "completed": completed,
            "failed": failed, "lastSuccessfulAt": timestamp,
            "lockHolders": [{"owner": "worker", "uid": holder}]}


class ContinuityTests(unittest.TestCase):
    def setUp(self):
        self.original = {"api": release("api", "api-1", 1), "worker": release("worker", "worker-1", 1)}
        self.original_database = database(10, "2026-12-02T12:00:00+00:00")
        self.provision = Mock()
        self.provision.find_primary.return_value = ("pg", "pg-uid")

    def rollout(self, component):
        result = deepcopy(self.original)
        result[component] = release(component, f"{component}-2", 2)
        result[component]["rollback"] = [f"{component}-1", f"image-{component}-1"]
        return result

    def baseline(self, component):
        return {"schema": continuity.SCHEMA, "component": component, "revision": f"{component}-1",
                "primary": ["pg", "pg-uid"], "workloads": self.original, "database": self.original_database}

    def test_accepts_exact_api_rollout_and_rejects_old_pod_or_worker_replacement(self):
        new = self.rollout("api")
        continuity.verify_transition(self.original, new, "api", "api-1", "api-2")
        new["api"]["pods"] += self.original["api"]["pods"]
        with self.assertRaisesRegex(ProvisionError, "predecessor Pod"):
            continuity.verify_transition(self.original, new, "api", "api-1", "api-2")
        new = self.rollout("api")
        new["worker"]["pods"] = [["unexpected", "unexpected"]]
        with self.assertRaisesRegex(ProvisionError, "independent workload changed"):
            continuity.verify_transition(self.original, new, "api", "api-1", "api-2")

    def test_worker_replacement_must_keep_api_and_verified_rollback(self):
        new = self.rollout("worker")
        continuity.verify_transition(self.original, new, "worker", "worker-1", "worker-2")
        new["worker"]["rollback"][1] = "different-image"
        with self.assertRaisesRegex(ProvisionError, "target and rollback"):
            continuity.verify_transition(self.original, new, "worker", "worker-1", "worker-2")

    @patch.object(continuity, "api_metrics")
    def test_retirement_checks_both_pods_and_fails_closed(self, metrics):
        pods = [["api-a", "uid-a"], ["api-b", "uid-b"]]
        disabled = ("fugue_automation_shadow_loop_enabled 0.000000\n"
                    "fugue_automation_shadow_loop_active 0\n"
                    "fugue_automation_shadow_loop_leader 0\n")
        metrics.side_effect = [disabled, disabled]
        continuity.verify_retired_api_pods(self.provision, pods)
        self.assertEqual(["api-a", "api-b"], [call.args[1] for call in metrics.call_args_list])
        for bad in ("", disabled.replace("leader 0", "leader 1"), disabled + disabled,
                    disabled + 'fugue_automation_shadow_loop_active{extra="true"} 1\n'):
            with self.subTest(sample=bad):
                metrics.side_effect = [disabled, bad]
                with self.assertRaisesRegex(ProvisionError, "API Pod api-b"):
                    continuity.verify_retired_api_pods(self.provision, pods)

    def test_retirement_requires_api_rollout_baseline(self):
        with self.assertRaisesRegex(ProvisionError, "requires an API rollout baseline"):
            continuity.observe(self.provision, "api", "api-2", api_scheduler_disabled=True)
        with self.assertRaisesRegex(ProvisionError, "requires an API rollout baseline"):
            continuity.observe(self.provision, "worker", "worker-2", self.baseline("worker"),
                               api_scheduler_disabled=True)

    @patch.object(continuity.time, "sleep")
    @patch.object(continuity, "verify_retired_api_pods")
    @patch.object(continuity, "worker_status", return_value={"owns_writer": True, "leader": True})
    @patch.object(continuity, "bind_pod_addresses")
    @patch.object(continuity, "observe_database")
    @patch.object(continuity, "identify")
    def test_retirement_receipt_needs_worker_progress_and_disabled_api(self, identify, db, addresses,
                                                                     status, retired, sleep):
        identify.return_value = self.rollout("api")
        settled = database(11, "2026-12-02T12:00:30+00:00")
        advanced = database(12, "2026-12-02T12:01:00+00:00")
        db.side_effect = [settled, advanced, advanced]
        receipt = continuity.observe(self.provision, "api", "api-2", self.baseline("api"),
                                     api_scheduler_disabled=True)
        self.assertTrue(receipt["apiSchedulerDisabled"])
        self.assertEqual(advanced, receipt["database"])
        retired.assert_called_once_with(self.provision, identify.return_value["api"]["pods"])

    @patch.object(continuity.time, "sleep")
    @patch.object(continuity, "worker_status", return_value={"owns_writer": True, "leader": True})
    @patch.object(continuity, "bind_pod_addresses")
    @patch.object(continuity, "observe_database")
    @patch.object(continuity, "identify")
    def test_waits_for_new_committed_progress_on_replacement(self, identify, db, addresses, status, sleep):
        identify.return_value = self.rollout("worker")
        settled = database(11, "2026-12-02T12:00:30+00:00", holder="worker-uid-2")
        advanced = database(12, "2026-12-02T12:01:00+00:00", holder="worker-uid-2")
        db.side_effect = [settled, settled, advanced, advanced]
        receipt = continuity.observe(self.provision, "worker", "worker-2", self.baseline("worker"))
        self.assertEqual(settled, receipt["settled"])
        self.assertEqual(advanced, receipt["database"])
        self.assertEqual(3, status.call_count)
        self.assertEqual(2, sleep.call_count)

    @patch.object(continuity, "bind_pod_addresses")
    @patch.object(continuity, "observe_database")
    @patch.object(continuity, "identify")
    def test_rejects_a_stale_holder_or_progress_regression(self, identify, db, addresses):
        identify.return_value = self.rollout("worker")
        db.return_value = self.original_database
        with self.assertRaisesRegex(ProvisionError, "expected worker"):
            continuity.observe(self.provision, "worker", "worker-2", self.baseline("worker"))
        db.return_value = database(9, "2026-12-02T12:00:30+00:00", holder="worker-uid-2")
        with self.assertRaisesRegex(ProvisionError, "regressed"):
            continuity.observe(self.provision, "worker", "worker-2", self.baseline("worker"))


if __name__ == "__main__":
    unittest.main()
