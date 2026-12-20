from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import unittest
from unittest.mock import Mock, patch

from scripts import verify_backup_execution_rollout as rollout
from scripts.provision_observation_worker_database import ProvisionError


class BackupExecutionRolloutTest(unittest.TestCase):
    def test_phase_keeps_the_same_predecessor_and_requires_a_new_worker_receipt(self):
        selection = dict(selected="true", maintenance_standby="true", maintenance_active="false",
                         maintenance_rollback="true", previous="a" * 40, api_revision="b" * 40)
        env = dict(ROLLOUT_SELECTION=json.dumps(selection), RUNNER_TEMP="/artifacts", GITHUB_SHA="c" * 40)
        before = rollout.rollout_inputs("before", env)
        after = rollout.rollout_inputs("after", env)
        self.assertEqual(before.worker_receipt, before.predecessor_receipt)
        self.assertEqual(before.worker_revision, selection["previous"])
        self.assertIsNone(before.before)
        self.assertEqual(after.predecessor_receipt, before.predecessor_receipt)
        self.assertEqual(after.api_receipt, before.api_receipt)
        self.assertNotEqual(after.worker_receipt, before.worker_receipt)
        self.assertEqual(after.worker_revision, env["GITHUB_SHA"])
        self.assertEqual(after.before.name, "fugue-backup-execution-before-rollout.json")
        for args in (before, after):
            self.assertTrue(args.maintenance_standby)
            self.assertTrue(args.maintenance_rollback)
            self.assertFalse(args.maintenance_active)
        env["ROLLOUT_SELECTION"] = json.dumps(dict(selection, maintenance_active="unknown"))
        with self.assertRaises(ProvisionError):
            rollout.rollout_inputs("after", env)

    def test_retained_build_receipt_must_belong_to_the_successful_execution(self):
        revision = "b" * 40
        digest = "sha256:" + "1" * 64
        image = "ghcr.io/yym68686/fugue-backup-execution-worker@" + digest
        receipt = dict(apiVersion="release.fugue.dev/v2", kind="ImmutableComponentArtifactReceipt",
                       component=rollout.COMPONENT, sourceSha=revision, configSha=revision, ociRevision=revision,
                       immutableRef=image, topDigest=digest, platformManifestDigest=digest, configDigest=digest,
                       receiptDigest=digest, planDigest=digest, intentDigest=digest)
        forward = dict(present=True, configSha=revision, ociRevision=revision, imageRef=image)
        execution = dict(component=rollout.COMPONENT, configSha=revision, forward=forward, artifactDigest=digest,
                         releasePlanDigest=digest, intentDigest=digest)
        self.assertEqual(rollout.predecessor(receipt, execution, revision)["image"], image)
        for field in ("artifactDigest", "releasePlanDigest", "intentDigest", "component", "configSha"):
            with self.subTest(field=field), self.assertRaises(ProvisionError):
                rollout.predecessor(receipt, {**execution, field: "different"}, revision)
        with self.assertRaises(ProvisionError):
            rollout.predecessor(receipt, {**execution, "forward": {**forward, "present": False}}, revision)

    def setUp(self):
        self.primary = ("database-0", "00000000-0000-0000-0000-000000000000")
        self.old_pod = "11111111-1111-1111-1111-111111111111"
        self.new_pod = "22222222-2222-2222-2222-222222222222"
        self.api = {"revision": "a" * 40, "image": "api image"}
        self.previous = {"revision": "b" * 40, "image": "worker predecessor image"}
        self.worker = {"revision": "c" * 40, "image": "worker current image"}
        self.live_api = {**self.api, "pods": [["api-1", "unchanged"]]}
        self.old_worker = {**self.previous, "uid": "worker-deployment", "generation": 3, "pods": [["worker-3", self.old_pod]], "rollback": ["older revision", "older image"]}
        self.new_worker = {**self.worker, "uid": "worker-deployment", "generation": 4, "pods": [["worker-4", self.new_pod]], "rollback": [self.previous["revision"], self.previous["image"]]}
        now = datetime.now(timezone.utc)
        self.old_state = {"owner": "worker", "transferredAt": (now - timedelta(minutes=5)).isoformat(), "scanAt": (now - timedelta(minutes=2)).isoformat(), "scanPod": self.old_pod, "scanAfterTransfer": True}
        self.new_state = {**self.old_state, "scanAt": (now - timedelta(seconds=3)).isoformat(), "scanPod": self.new_pod}
        self.before = {"schema": "fugue.backup-execution-worker-rollout/v1", "database": list(self.primary), "api": self.live_api, "worker": self.old_worker, "state": self.old_state}
        self.provision = Mock()
        self.provision.find_primary.return_value = self.primary
        self.provision.enabled_state.return_value = "worker"

    def test_rollback_drain_waits_only_for_the_pinned_revision(self):
        target = {**self.previous, "deployment": "worker", "container": "executor", "replicas": 1}
        template = {"metadata": {"annotations": {"fugue.pro/oci-revision": target["revision"]}},
                    "spec": {"containers": [{"name": "executor", "image": target["image"]}]}}
        status = dict(observedGeneration=3, replicas=1, updatedReplicas=1, readyReplicas=1, availableReplicas=1)
        live = {"metadata": {"generation": 3}, "spec": {"template": template, "replicas": 1},
                "status": {**status, "replicas": 2}}
        self.provision.get.side_effect = [live, {**live, "status": {**status, "terminatingReplicas": 1}}, {**live, "status": status}]
        with patch.object(rollout.time, "sleep") as sleep:
            rollout.wait_for_worker_drain(self.provision, target)
        self.assertEqual(sleep.call_count, 2)
        self.provision.get.side_effect = [live, live]
        with self.assertRaisesRegex(ProvisionError, "still draining"):
            rollout.wait_for_worker_drain(self.provision, target, seconds=0)
        with self.assertRaisesRegex(ProvisionError, "changed"):
            rollout.wait_for_worker_drain(self.provision, {**target, "image": "other"})

    def test_baseline_and_rollout_wait_for_the_active_worker(self):
        with patch.object(rollout, "executor", side_effect=[self.live_api, self.old_worker] * 2), \
                patch.object(rollout, "observe", return_value=self.old_state):
            self.assertEqual(self.before, rollout.verify(self.provision, self.api, self.previous, self.previous))

        with patch.object(rollout, "executor", side_effect=[self.live_api, self.new_worker] * 2), \
                patch.object(rollout, "observe", side_effect=[self.old_state, self.new_state]), \
                patch.object(rollout.time, "sleep") as sleep:
            result = rollout.verify(self.provision, self.api, self.worker, self.previous, self.before)
        sleep.assert_called_once()
        self.assertEqual(result["state"], self.new_state)
        self.assertEqual(result["worker"], self.new_worker)

    def test_capability_upgrade_requires_both_owners_and_a_scan_from_the_new_pod(self):
        self.provision.maintenance_owner.return_value = "worker"
        with patch.object(rollout, "wait_for_worker_drain"), patch.object(rollout.time, "sleep") as sleep, \
                patch.object(rollout, "executor", return_value=self.new_worker) as executor, \
                patch.object(rollout, "observe", side_effect=[self.old_state, self.new_state]) as observe:
            result = rollout.verify_protection(self.provision, self.worker)
            sleep.assert_called_once()
            self.assertEqual(result, dict(revision=self.worker["revision"], executionOwner="worker",
                                         maintenanceOwner="worker", scanAt=self.new_state["scanAt"],
                                         scanFromCurrentPod=True))
            observe.side_effect = [self.old_state]
            with self.assertRaisesRegex(ProvisionError, "did not commit"):
                rollout.verify_protection(self.provision, self.worker, seconds=0)
            observe.side_effect = [dict(self.new_state, owner="api"), self.new_state, self.new_state]
            with self.assertRaisesRegex(ProvisionError, "not assigned"):
                rollout.verify_protection(self.provision, self.worker)
            self.provision.maintenance_owner.return_value = "api"
            with self.assertRaisesRegex(ProvisionError, "ownership"):
                rollout.verify_protection(self.provision, self.worker)
            self.provision.maintenance_owner.return_value = "worker"
            executor.side_effect = [self.new_worker, self.old_worker]
            with self.assertRaisesRegex(ProvisionError, "worker changed"):
                rollout.verify_protection(self.provision, self.worker)

    def test_rejects_another_api_restart_owner_epoch_or_worker_rollback(self):
        wrong_api = {**self.live_api, "pods": [["api-2", "restarted"]]}
        wrong_image = {**self.new_worker, "rollback": [self.previous["revision"], "different image"]}
        wrong_epoch = {**self.new_state, "transferredAt": self.new_state["scanAt"]}
        overlap = {**self.new_worker, "pods": [["worker-3", self.old_pod]]}
        for api, worker, state in ((wrong_api, self.new_worker, self.new_state), (self.live_api, wrong_image, self.new_state), (self.live_api, self.new_worker, wrong_epoch), (self.live_api, overlap, self.new_state)):
            with self.subTest(api=api, worker=worker, state=state), \
                    patch.object(rollout, "executor", side_effect=[api, worker]), \
                    patch.object(rollout, "observe", return_value=state), self.assertRaises(ProvisionError):
                rollout.verify(self.provision, self.api, self.worker, self.previous, self.before)

    def test_rejects_scan_replayed_from_the_replaced_worker(self):
        with patch.object(rollout, "executor", side_effect=[self.live_api, self.new_worker]), \
                patch.object(rollout, "observe", return_value=self.old_state), self.assertRaisesRegex(ProvisionError, "queue scan"):
            rollout.verify(self.provision, self.api, self.worker, self.previous, self.before, seconds=0)

    def test_maintenance_standby_requires_api_ownership_before_and_after_rollout(self):
        self.provision.maintenance_owner.return_value = "api"
        with patch.object(rollout, "executor", side_effect=[self.live_api, self.old_worker] * 2), \
                patch.object(rollout, "observe", return_value=self.old_state):
            before = rollout.verify(self.provision, self.api, self.previous, self.previous, maintenance_standby=True)
        self.assertEqual(before, {**self.before, "maintenanceOwner": "api"})

        self.provision.maintenance_owner.side_effect = ["api", "worker"]
        with patch.object(rollout, "executor", side_effect=[self.live_api, self.new_worker] * 2), \
                patch.object(rollout, "observe", return_value=self.new_state), \
                self.assertRaisesRegex(ProvisionError, "changed during the worker rollout"):
            rollout.verify(self.provision, self.api, self.worker, self.previous, before, maintenance_standby=True)

    def test_maintenance_rollback_requires_the_switch_on_the_pinned_predecessor(self):
        self.provision.maintenance_owner.return_value = "api"
        before = {**self.before, "maintenanceOwner": "api"}
        qualified = {"spec": {"containers": [{"env": [{"name": "FUGUE_BACKUP_MAINTENANCE_CAPABILITIES", "value": "true"}]}]}}
        legacy = {"spec": {"containers": [{"env": []}]}}

        def check(rollback_template):
            def executor(_provision, component, target, verify_template):
                if component == "api":
                    return self.live_api
                verify_template(qualified, target)
                verify_template(rollback_template, self.previous)
                return self.new_worker

            with patch.object(rollout, "executor", side_effect=executor), \
                    patch.object(rollout, "verify_worker_template"), \
                    patch.object(rollout, "observe", return_value=self.new_state):
                return rollout.verify(self.provision, self.api, self.worker, self.previous, before, maintenance_standby=True, maintenance_rollback=True)

        with self.assertRaisesRegex(ProvisionError, "lacks the backup maintenance capability"):
            check(legacy)
        self.assertEqual(check(qualified)["maintenanceRollback"], self.new_worker["rollback"])

    def test_active_maintenance_observes_a_job_created_after_the_worker_is_ready(self):
        self.provision.maintenance_owner.return_value = "worker"
        epoch = self.old_state["transferredAt"]
        ready = datetime.fromisoformat(self.new_state["scanAt"])
        baseline = {"observedAt": self.old_state["scanAt"], "transferredAt": epoch, "lastRetention": None, "handoffPreviewCompleted": False}
        before = {**self.before, "maintenanceOwner": "worker", "maintenance": baseline}
        at_ready = {**baseline, "observedAt": ready.isoformat()}
        stale = {**at_ready, "lastRetention": {"createdAt": baseline["observedAt"], "finishedAt": ready.isoformat()}}
        fresh = {**baseline, "observedAt": (ready + timedelta(seconds=2)).isoformat(), "handoffPreviewCompleted": True, "lastRetention": {"createdAt": (ready + timedelta(seconds=1)).isoformat(), "finishedAt": (ready + timedelta(seconds=2)).isoformat()}}
        with patch.object(rollout, "executor", side_effect=[self.live_api, self.new_worker] * 2), \
                patch.object(rollout, "observe", return_value=self.new_state), \
                patch.object(rollout, "observe_maintenance", side_effect=[at_ready, stale, {**fresh, "handoffPreviewCompleted": False}, fresh]), \
                patch.object(rollout.time, "sleep") as wait:
            result = rollout.verify(self.provision, self.api, self.worker, self.previous, before, maintenance_active=True)
        self.assertEqual(wait.call_count, 3)
        self.assertEqual(result["maintenance"], fresh)
        self.assertEqual(result["maintenanceObservationFloor"], at_ready["observedAt"])

        changed_epoch = {**fresh, "transferredAt": fresh["observedAt"]}
        with patch.object(rollout, "executor", side_effect=[self.live_api, self.new_worker]), \
                patch.object(rollout, "observe", return_value=self.new_state), \
                patch.object(rollout, "observe_maintenance", return_value=changed_epoch), \
                self.assertRaisesRegex(ProvisionError, "ownership changed"):
            rollout.verify(self.provision, self.api, self.worker, self.previous, before, maintenance_active=True)

    def test_rejects_artifact_that_disagrees_with_the_pinned_revision_or_digest(self):
        revision = self.worker["revision"]
        digest = "sha256:" + "a" * 64
        raw = {"apiVersion": "release.fugue.dev/v2", "kind": "ImmutableComponentArtifactReceipt", "component": rollout.COMPONENT, "sourceSha": revision, "configSha": revision, "ociRevision": revision, "immutableRef": f"ghcr.io/yym68686/fugue-{rollout.COMPONENT}@{digest}", "topDigest": digest, "platformManifestDigest": digest, "configDigest": digest}
        self.assertEqual(rollout.artifact(raw, rollout.COMPONENT, revision)["image"], raw["immutableRef"])
        mismatched = deepcopy(raw)
        mismatched["configSha"] = self.previous["revision"]
        with self.assertRaises(ProvisionError):
            rollout.artifact(mismatched, rollout.COMPONENT, revision)
        mismatched = {**raw, "topDigest": "sha256:" + "b" * 64}
        with self.assertRaises(ProvisionError):
            rollout.artifact(mismatched, rollout.COMPONENT, revision)
