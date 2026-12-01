import copy
import unittest
from unittest.mock import Mock, patch

from scripts.prepare_backup_inventory_credentials import BACKUP_ENV
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_execution_continuity import (
    EMBEDDED_EXECUTION, EXTERNAL_MAINTENANCE, cleanup_targets, identity, maintenance_witness, observe_postgres_artifact,
    verify, verify_api_execution_disabled, verify_api_external_maintenance, verify_cleanup_witness, verify_replacement,
)


def workload(deployment, prefix, generation):
    return {"target": {"revision": f"revision-{prefix}", "image": f"image-{prefix}"},
            "rollback": ["prior-revision", "prior-image"], "deploymentUID": deployment,
            "generation": generation, "pods": [[f"pod-{prefix}", f"uid-{prefix}"]]}


class BackupExecutionContinuityTests(unittest.TestCase):
    def test_live_api_pod_must_explicitly_disable_the_embedded_executor(self):
        disabled = {"name": EMBEDDED_EXECUTION, "value": "false"}
        for env in ([], [{**disabled, "value": "true"}], [disabled, disabled],
                    [{"name": EMBEDDED_EXECUTION, "valueFrom": {"configMapKeyRef": {"name": "other", "key": "flag"}}}]):
            template = {"spec": {"containers": [{"name": "api", "env": [BACKUP_ENV, *env]}]}}
            with self.subTest(env=env), self.assertRaisesRegex(ProvisionError, "explicitly disable"):
                verify_api_execution_disabled(template, {"container": "api"})
        verify_api_execution_disabled({"spec": {"containers": [{"name": "api", "env": [BACKUP_ENV, disabled]}]}},
                                      {"container": "api"})

    def test_external_maintenance_requires_an_explicit_literal(self):
        disabled = {"name": EMBEDDED_EXECUTION, "value": "false"}
        external = {"name": EXTERNAL_MAINTENANCE, "value": "true"}
        pod = {"spec": {"containers": [{"name": "api", "env": [BACKUP_ENV, disabled, external]}]}}
        verify_api_external_maintenance(pod, {"container": "api"})
        for flags in ([], [external, external], [{**external, "value": "false"}]):
            pod["spec"]["containers"][0]["env"] = [BACKUP_ENV, disabled, *flags]
            with self.subTest(flags=flags), self.assertRaisesRegex(ProvisionError, "embedded backup maintenance"):
                verify_api_external_maintenance(pod, {"container": "api"})

    def test_maintenance_cleanup_rejects_pre_replacement_or_standby_evidence(self):
        epoch = "2026-01-01T00:00:00+00:00"
        ready = "2026-01-01T01:02:00+00:00"
        start = "2026-01-01T01:03:00+00:00"
        finished = "2026-01-01T01:04:00+00:00"
        before = {"maintenanceOwner": "worker", "maintenance": {"transferredAt": epoch, "observedAt": "2026-01-01T01:01:00+00:00"}}
        after = {"maintenanceOwner": "worker", "maintenanceObservationFloor": ready, "maintenance": {
            "transferredAt": epoch, "observedAt": finished, "handoffPreviewCompleted": True,
            "lastRetention": {"createdAt": start, "finishedAt": finished},
        }}
        self.assertEqual(tuple(stamp.isoformat() for stamp in maintenance_witness(before, after)), (epoch, finished))
        with self.assertRaisesRegex(ProvisionError, "retain backup maintenance ownership"):
            maintenance_witness({**before, "maintenanceOwner": "api"}, after)
        after["maintenance"]["lastRetention"]["createdAt"] = ready
        with self.assertRaisesRegex(ProvisionError, "complete fresh backup retention"):
            maintenance_witness(before, after)

    def setUp(self):
        self.before = {"api": workload("api", "api", 1), "worker": workload("worker", "old", 1)}
        self.after = copy.deepcopy(self.before)
        self.after["worker"] = workload("worker", "new", 2)
        self.after["worker"]["rollback"] = list(identity(self.before["worker"]["target"]))
        self.state = {"owner": "worker", "transferredAt": "2026-01-01T01:00:00+00:00",
                      "scanAt": "2026-01-01T01:01:00+00:00", "scanAfterTransfer": True, "scanPod": "uid-old"}
        self.provision = Mock()
        self.provision.find_primary.return_value = ("postgres-primary", "uid-postgres")

    def test_replacement_preserves_exact_other_workload_and_rollback(self):
        verify_replacement(self.before, self.after, "worker")
        for lane, change, message in (
            ("api", {"pods": [["replaced", "uid-other"]]}, "other backup workload"),
            ("worker", {"pods": self.before["worker"]["pods"]}, "replacement or its exact rollback"),
            ("worker", {"rollback": ["different-revision", "different-image"]}, "replacement or its exact rollback"),
        ):
            with self.subTest(lane=lane, change=change):
                after = copy.deepcopy(self.after)
                after[lane].update(change)
                with self.assertRaisesRegex(ProvisionError, message):
                    verify_replacement(self.before, after, "worker")

    def test_only_new_scan_from_expected_pod_in_same_epoch_counts(self):
        baseline = {"database": ["postgres-primary", "uid-postgres"], "executors": self.before, "state": self.state}
        advanced = {**self.state, "scanAt": "2026-01-01T01:02:00+00:00", "scanPod": "uid-new"}
        with (patch("scripts.verify_backup_execution_continuity.executors", return_value=self.after),
              patch("scripts.verify_backup_execution_continuity.observe", return_value=advanced)):
            self.assertEqual(verify(self.provision, {}, baseline, "worker", wait_seconds=0)["state"], advanced)
        for state, message in (
            ({**advanced, "scanPod": "uid-old"}, "no new durable backup scan"),
            ({**advanced, "scanAt": self.state["scanAt"]}, "no new durable backup scan"),
            ({**advanced, "transferredAt": advanced["scanAt"]}, "durable backup owner changed"),
            ({**advanced, "owner": "api"}, "durable backup owner changed"),
        ):
            with (self.subTest(state=state),
                  patch("scripts.verify_backup_execution_continuity.executors", return_value=self.after),
                  patch("scripts.verify_backup_execution_continuity.observe", return_value=state),
                  self.assertRaisesRegex(ProvisionError, message)):
                verify(self.provision, {}, baseline, "worker", wait_seconds=0)

    def test_scan_during_rollout_is_insufficient_for_cleanup(self):
        baseline = {"database": ["postgres-primary", "uid-postgres"], "executors": self.before, "state": self.state}
        advanced = {**self.state, "scanAt": "2026-01-01T01:02:00+00:00", "scanPod": "uid-new"}
        after_ready = {**advanced, "scanAt": "2026-01-01T01:03:00+00:00"}
        with (patch("scripts.verify_backup_execution_continuity.executors", return_value=self.after),
              patch("scripts.verify_backup_execution_continuity.observe", side_effect=[advanced, after_ready])):
            result = verify(self.provision, {}, baseline, "worker", wait_seconds=0, require_scan_after_ready=True)
        self.assertEqual(result["state"], after_ready)
        with (patch("scripts.verify_backup_execution_continuity.executors", return_value=self.after),
              patch("scripts.verify_backup_execution_continuity.observe", return_value=advanced),
              self.assertRaisesRegex(ProvisionError, "no new durable backup scan")):
            verify(self.provision, {}, baseline, "worker", wait_seconds=0, require_scan_after_ready=True)

    def test_cleanup_requires_a_managed_postgres_artifact_from_current_worker(self):
        self.provision.identity_sql.return_value = "SELECT 1;"
        self.provision.sql.return_value = '1\n{"finishedAt":"2026-01-01T01:00:10+00:00","artifactCount":1,"bytesWritten":4096}'
        with (patch("scripts.verify_backup_execution_continuity.executors", return_value=self.before),
              patch("scripts.verify_backup_execution_continuity.observe", return_value=self.state)):
            result = verify(self.provision, {}, require_postgres_artifact=True)
            self.assertEqual(result["postgresArtifact"]["bytesWritten"], 4096)
            self.assertEqual(self.provision.sql.call_args.args[0], "postgres-primary")
            query = self.provision.sql.call_args.args[1]
            self.assertIn("BEGIN READ ONLY", query)
            self.assertIn("fugue-backup-execution-worker/pod-old_", query)
            self.assertIn("a.run_id=r.id AND a.status='active' AND a.size_bytes>0", query)
            self.provision.sql.return_value = "1\nnull"
            with self.assertRaisesRegex(ProvisionError, "no recent managed PostgreSQL backup artifact"):
                verify(self.provision, {}, require_postgres_artifact=True)

    def test_cleanup_rejects_invalid_pod_and_pre_handoff_result(self):
        with self.assertRaisesRegex(ProvisionError, "invalid backup worker Pod name"):
            observe_postgres_artifact(self.provision, ["postgres-primary"], "bad'pod", self.state["transferredAt"])
        self.provision.sql.assert_not_called()
        self.provision.sql.return_value = '1\n{"finishedAt":"2026-01-01T00:59:59+00:00","artifactCount":1,"bytesWritten":4096}'
        with self.assertRaisesRegex(ProvisionError, "backup artifact evidence is invalid"):
            observe_postgres_artifact(self.provision, ["postgres-primary"], "pod-old", self.state["transferredAt"])

    def test_cleanup_preserves_the_witnessed_api_predecessor_rollback(self):
        result = {"executors": self.after, "state": self.state}
        worker = self.after["worker"]
        witness = {"api": {**self.after["api"]["target"], "rollback": self.after["api"]["rollback"]},
                   "worker": {"uid": worker["deploymentUID"], "generation": worker["generation"]},
                   "state": self.state}
        verify_cleanup_witness(result, witness, worker["rollback"], None)
        changed = copy.deepcopy(result)
        changed["executors"]["api"]["rollback"] = ["unwitnessed-revision", "unwitnessed-image"]
        with self.assertRaisesRegex(ProvisionError, "disconnected from the witnessed rollback chain"):
            verify_cleanup_witness(changed, witness, worker["rollback"], None)
        verify_cleanup_witness(changed, witness, worker["rollback"], result)
        with self.assertRaisesRegex(ProvisionError, "disconnected from the witnessed rollback chain"):
            verify_cleanup_witness(result, witness, worker["rollback"], changed)
        successor = copy.deepcopy(result)
        successor["executors"]["api"] = workload("api", "successor", 2)
        successor["executors"]["api"]["rollback"] = list(identity(witness["api"]))
        verify_cleanup_witness(successor, witness, worker["rollback"], None)
        successor["executors"]["api"]["rollback"][1] = "different-digest"
        with self.assertRaisesRegex(ProvisionError, "disconnected from the witnessed rollback chain"):
            verify_cleanup_witness(successor, witness, worker["rollback"], None)
        verify_cleanup_witness(successor, witness, worker["rollback"], None, maintenance_fence=True)
        with self.assertRaisesRegex(ProvisionError, "different worker release, rollback or ownership epoch"):
            verify_cleanup_witness(successor, witness, ["wrong", "rollback"], None, maintenance_fence=True)

    def test_cleanup_binds_worker_rollback_and_api_artifact(self):
        api_image = "ghcr.io/example/fugue-api@sha256:" + "a" * 64
        worker_image = "ghcr.io/example/fugue-backup-execution-worker@sha256:" + "b" * 64
        handoff = {
            "api": {"deployment": "fugue-api", "container": "api", "replicas": 2, "revision": "1" * 40, "image": api_image},
            "worker": {"deployment": "fugue-backup-execution-worker", "container": "worker", "replicas": 1, "revision": "2" * 40, "image": worker_image},
        }
        cleanup = {"schema": "fugue.backup-execution-api-cleanup/v2", "workerRevision": "3" * 40}
        intent = {"apiVersion": "release.fugue.dev/v2", "kind": "ProductionComponentIntent", "component": "api",
                  "expectedPreviousPresent": True, "expectedPreviousOciRevision": "1" * 40,
                  "expectedPreviousConfigSha": "1" * 40, "expectedPreviousManifestSha": "1" * 40,
                  "expectedPreviousImageDigest": api_image.split("@", 1)[1]}
        receipt = {"apiVersion": "release.fugue.dev/v2", "kind": "ImmutableComponentArtifactReceipt", "component": "api",
                   "sourceSha": "4" * 40, "configSha": "4" * 40, "ociRevision": "4" * 40,
                   "immutableRef": api_image.removesuffix("a" * 64) + "d" * 64}
        # The rollback of a later worker release need not be the handoff image.
        previous = {"revision": "5" * 40, "image": worker_image.removesuffix("b" * 64) + "e" * 64,
                    "uid": "deployment-worker", "generation": 1,
                    "pods": [["pod-old", "10000000-0000-0000-0000-000000000000"]]}
        replacement = {**previous, "revision": cleanup["workerRevision"],
                       "image": worker_image.removesuffix("b" * 64) + "c" * 64,
                       "rollback": list(identity(previous)), "generation": 2,
                       "pods": [["pod-new", "20000000-0000-0000-0000-000000000000"]]}
        old = {"schema": "fugue.backup-execution-worker-rollout/v1", "api": handoff["api"],
               "worker": previous, "database": ["postgres-primary", "uid-postgres"],
               "state": {**self.state, "scanPod": previous["pods"][0][1]}}
        new = {**old, "worker": replacement, "state": {**old["state"],
               "scanPod": replacement["pods"][0][1], "scanAt": "2026-01-01T01:02:00+00:00"}}
        baseline, _ = cleanup_targets(handoff, cleanup, intent, old, new)
        fence = {**cleanup, "schema": "fugue.backup-maintenance-api-fence/v1",
                 "apiPredecessor": intent["expectedPreviousOciRevision"]}
        self.assertEqual(cleanup_targets(handoff, fence, intent, old, new)[0], baseline)
        with self.assertRaisesRegex(ProvisionError, "invalid backup execution API cleanup observation"):
            cleanup_targets(handoff, {**fence, "apiPredecessor": "7" * 40}, intent, old, new)
        forward, rollback = cleanup_targets(handoff, cleanup, intent, old, new, receipt)
        self.assertEqual(baseline["api"], handoff["api"])
        self.assertEqual(forward["api"]["image"], receipt["immutableRef"])
        self.assertEqual(forward["worker"], baseline["worker"])
        self.assertEqual(rollback, list(identity(previous)))
        for evidence, message in (
            ({**new, "worker": {**replacement, "rollback": list(identity(handoff["worker"]))}}, "exact rollback target"),
            ({**new, "state": {**new["state"], "scanPod": previous["pods"][0][1]}}, "same durable owner"),
            ({**new, "state": {**new["state"], "transferredAt": new["state"]["scanAt"]}}, "same durable owner"),
            ({**new, "api": {**new["api"], "revision": "6" * 40}}, "other backup workload changed"),
        ):
            with self.subTest(message=message), self.assertRaisesRegex(ProvisionError, message):
                cleanup_targets(handoff, cleanup, intent, old, evidence)
        with self.assertRaisesRegex(ProvisionError, "outside the cleanup rollout"):
            cleanup_targets(handoff, cleanup, intent, old, new, {**receipt, "component": "controller"})


if __name__ == "__main__":
    unittest.main()
