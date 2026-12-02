import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts import apply_automation_shadow_handoff as handoff
from scripts.provision_observation_worker_database import ProvisionError


API = {"owner": "api", "pod": "api-a", "uid": "api-id"}
WORKER = {"owner": "worker", "pod": "worker-a", "uid": "worker-id"}
WORKLOAD = {"workerPods": [("worker-a", "worker-id")], "apiPods": [("api-a", "api-id")],
            "podAddresses": {"10.0.0.2": tuple(API.values()), "10.0.0.3": tuple(WORKER.values())}}


def snapshot(owner, holder=None, completed=4):
    return {"owner": owner, "lockHolders": [holder] if holder else [], "completed": completed, "failed": 0}


class HandoffTests(unittest.TestCase):
    def test_lock_requires_the_role_and_the_verified_pod(self):
        provision = Mock(config={"role": "fugue_automation_shadow_worker"})
        provision.identity_sql.return_value = "SELECT 1;"
        provision.sql.return_value = "1\n" + json.dumps({"owner": "api", "lockHolders": [
            {"address": "10.0.0.2", "role": "api"}, {"address": "10.0.0.3", "role": "api"},
            {"address": "10.0.0.9", "role": "worker"}, {"address": None, "role": "unknown"}]})
        report = handoff.observe_database(provision, "primary", WORKLOAD["podAddresses"])
        self.assertEqual([API, *[{"owner": "unknown"}] * 3], report["lockHolders"])
        self.assertIsNone(handoff.exclusive_holder(report, "api"))
        self.assertEqual(WORKER, handoff.exclusive_holder(snapshot("worker", WORKER), "worker"))

    def test_api_metrics_are_bound_to_the_pod_and_reject_duplicate_leader_series(self):
        provision = Mock(config={"namespace": "fugue-system"})
        leader = "fugue_automation_shadow_loop_leader 1.000000\n"
        success = "fugue_automation_shadow_loop_last_success_timestamp_seconds 1796200000.000000\n"
        active = "fugue_automation_shadow_loop_active 1.000000\n"
        provision.kube.return_value = leader + success + active
        self.assertEqual((True, 1796200000), handoff.api_progress(provision, "api-a"))
        provision.kube.assert_called_once_with("get", "--raw", "/api/v1/namespaces/fugue-system/pods/api-a:9090/proxy/metrics")
        provision.kube.return_value += leader
        with self.assertRaisesRegex(ProvisionError, "malformed"):
            handoff.api_progress(provision, "api-a")
        for sample in ("", active.replace("1.", "0."), active + active):
            with self.subTest(sample=sample):
                provision.kube.return_value = leader + success + sample
                with self.assertRaisesRegex(ProvisionError, "active scheduler"):
                    handoff.api_progress(provision, "api-a")

    def test_api_scheduler_requires_explicit_unambiguous_configuration(self):
        scheduler = {"name": "FUGUE_AUTOMATION_SHADOW_LOOP_ENABLED", "value": "true"}
        analytics = {"name": "FUGUE_OBSERVABILITY_ENABLED", "value": "true"}
        target = {"container": "api"}
        def template(env):
            return {"spec": {"containers": [{"name": "api", "env": env}]}}
        handoff.verify_api_scheduler_template(template([scheduler, analytics]), target)
        for env in ([analytics], [scheduler], [scheduler, analytics, scheduler],
                    [{**scheduler, "value": "false"}, analytics]):
            with self.subTest(env=env), self.assertRaisesRegex(ProvisionError, "explicitly enable"):
                handoff.verify_api_scheduler_template(template(env), target)

    @patch.object(handoff, "bind_pod_addresses", return_value={})
    @patch.object(handoff, "verify_floor")
    @patch.object(handoff, "checked_rollback", return_value=("rollback", "digest"))
    @patch.object(handoff, "verify_workload", return_value=("deployment-id", 1, [("api-a", "api-id")]))
    @patch.object(handoff, "read_live", return_value={"container": "api", "revision": "live"})
    def test_reverse_checks_live_and_rollback_templates(self, live, workload, rollback, floor, addresses):
        provision = Mock()
        handoff.admit_workloads(provision, {"to": "api", "apiRevision": "live", "apiRollbackRevision": "rollback"})
        self.assertIs(workload.call_args.kwargs["verify_template"], handoff.verify_api_scheduler_template)
        self.assertIs(rollback.call_args.kwargs["verify_template"], handoff.verify_api_scheduler_template)

    @patch.object(handoff, "admit_workloads", return_value=WORKLOAD)
    @patch.object(handoff, "observe_database", return_value=snapshot("worker"))
    def test_reverse_inactive_api_never_mutates_owner(self, observe, admit):
        provision = Mock(config={"namespace": "fugue-system"})
        provision.find_primary.return_value = ("primary", "uid")
        provision.kube.return_value = ("fugue_automation_shadow_loop_active 0\n"
                                       "fugue_automation_shadow_loop_leader 0\n")
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ProvisionError, "active scheduler"):
            boundary = Path(tmp) / "boundary"
            handoff.transfer(provision, {"from": "worker", "to": "api"}, boundary)
        provision.sql.assert_not_called()

    @patch.object(handoff, "admit_workloads", return_value=WORKLOAD)
    @patch.object(handoff, "observe_database", return_value=snapshot("api", {"owner": "unknown"}))
    def test_unidentified_legacy_lock_blocks_mutation(self, observe, admit):
        provision = Mock()
        provision.find_primary.return_value = ("primary", "uid")
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ProvisionError, "current scheduler"):
            handoff.transfer(provision, {"from": "api", "to": "worker"}, Path(tmp) / "boundary")
        provision.sql.assert_not_called()

    @patch.object(handoff.time, "sleep")
    @patch.object(handoff, "worker_status")
    @patch.object(handoff, "observe_database")
    @patch.object(handoff, "admit_workloads", return_value=WORKLOAD)
    def test_forward_requires_worker_lock_even_after_progress_increased(self, admit, observe, status, sleep):
        previous = snapshot("api", API)
        changed = snapshot("worker", API)
        progressed = snapshot("worker", WORKER, completed=5)
        observe.side_effect = [previous, changed, snapshot("worker", API, completed=5), progressed, progressed]
        status.side_effect = [{"owns_writer": False, "leader": False}, *[{"owns_writer": True, "leader": True}] * 2]
        provision = Mock()
        provision.find_primary.return_value = ("primary", "uid")
        with tempfile.TemporaryDirectory() as tmp:
            boundary = Path(tmp) / "boundary"
            report = handoff.transfer(provision, {"from": "api", "to": "worker"}, boundary)
            self.assertEqual(changed, json.loads(boundary.read_text())["after"])
        self.assertTrue(report["activePassObserved"])
        self.assertEqual(progressed, report["after"])
        sleep.assert_called_once_with(5)

    @patch.object(handoff.time, "sleep")
    @patch.object(handoff, "api_progress", side_effect=[(False, 100), (True, 100), (True, 130)])
    @patch.object(handoff, "worker_status")
    @patch.object(handoff, "observe_database")
    @patch.object(handoff, "admit_workloads", return_value=WORKLOAD)
    def test_reverse_requires_a_fresh_api_pass_even_when_worker_is_unavailable(self, admit, observe, status, api, sleep):
        admit.return_value = {"apiPods": WORKLOAD["apiPods"], "podAddresses": {"10.0.0.2": tuple(API.values())}}
        restored = snapshot("api", API)
        observe.side_effect = [snapshot("worker"), snapshot("api"), *[restored] * 3]
        status.side_effect = ProvisionError("worker unavailable")
        provision = Mock()
        provision.find_primary.return_value = ("primary", "uid")
        with tempfile.TemporaryDirectory() as tmp:
            report = handoff.transfer(provision, {"from": "worker", "to": "api"}, Path(tmp) / "boundary")
        self.assertTrue(report["apiLockRestored"])
        self.assertEqual(130, report["apiSuccessfulPassAt"])
        status.assert_not_called()
        sleep.assert_called_once_with(5)


if __name__ == "__main__":
    unittest.main()
