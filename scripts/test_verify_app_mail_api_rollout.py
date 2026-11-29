import json
import unittest
from unittest.mock import MagicMock, patch

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_app_mail_api_rollout import controller_target, observe


class AppMailRolloutTest(unittest.TestCase):
    def setUp(self):
        self.api = {"deployment": "test-api", "replicas": 2, "container": "api",
                    "image": "ghcr.io/example/api@sha256:" + "d" * 64, "revision": "a" * 40}
        self.controller = {"deployment": "test-controller", "replicas": 2, "container": "controller"}
        self.provider = {"repository": "https://github.com/example/provider", "imageEvidence": "verified-build-receipt"}
        self.handoff = {"api": self.api, "controller": self.controller, "provider": self.provider,
                        "apiRollbackFloor": "a" * 40, "controllerRollbackFloor": "b" * 40,
                        "controllerForwardFloor": "c" * 40}
        self.state = {"owner": "controller", "activated": "2026-01-01T00:00:00Z",
                      "active": 2, "confirmed": 2, "missing": 0}
        self.receipt = {"database": self.state, "applied": True, "providerRuntime": self.provider}
        self.pods = [("api-1", "a1"), ("api-2", "a2")]
        self.controller_pods = [("controller-1", "c1"), ("controller-2", "c2")]
        self.api_snapshot = ("api", 8, self.pods)
        self.controller_snapshot = ("controller", 3, self.controller_pods)
        self.rollback = self.api["revision"], self.api["image"]
        self.controller_rollback = ("b" * 40, "sha256:" + "f" * 64)
        self.provision = MagicMock()
        self.provision.find_primary.return_value = ("db", "primary")
        names = ("api_target", "verify_workload", "checked_rollback", "verify_source", "read_progress",
                 "check_leader", "verify_provider")
        self.mock = {}
        for name in names:
            patcher = patch("scripts.verify_app_mail_api_rollout." + name)
            self.mock[name] = patcher.start()
            self.addCleanup(patcher.stop)
        self.mock["api_target"].return_value = self.api
        self.mock["verify_workload"].side_effect = lambda _, workload: (
            self.controller_snapshot if workload == self.controller else self.api_snapshot)
        self.mock["checked_rollback"].side_effect = lambda _, name, workload: (
            self.controller_rollback if name == "controller" else self.rollback)
        self.mock["read_progress"].return_value = self.state
        self.mock["check_leader"].return_value = ("lease", "controller-1", "c1")
        self.mock["verify_provider"].return_value = (self.provider, None)

    def observe(self, **kwargs):
        return observe(self.provision, self.handoff, self.receipt, {}, **kwargs)

    def test_waits_for_fresh_durable_receipt_after_both_pods_change(self):
        before = json.loads(json.dumps(self.observe()))
        self.api_snapshot = ("api", 9, [("api-3", "a3"), ("api-4", "a4")])
        with patch("scripts.verify_app_mail_api_rollout.time.time", return_value=100), \
                patch("scripts.verify_app_mail_api_rollout.time.sleep") as wait:
            self.mock["read_progress"].side_effect = [{**self.state, "confirmed": 1}, self.state]
            result = self.observe(before=before, api_receipt={"fixture": True})
        self.assertEqual(result["settledAfterUnix"], 101)
        self.assertEqual(result["apiPods"], self.api_snapshot[2])
        self.mock["read_progress"].assert_called_with(self.provision, "db", 101)
        wait.assert_called_once()

    def test_refuses_stale_api_pod_and_changed_writer(self):
        before = json.loads(json.dumps(self.observe()))
        self.api_snapshot = ("api", 9, [("api-1", "a1"), ("api-4", "a4")])
        with self.assertRaisesRegex(ProvisionError, "differs from the observed baseline"):
            self.observe(before=before, api_receipt={"fixture": True})
        self.api_snapshot = ("api", 9, [("api-3", "a3"), ("api-4", "a4")])
        self.mock["read_progress"].return_value = {**self.state, "activated": "2026-02-01T00:00:00Z"}
        with self.assertRaisesRegex(ProvisionError, "writer or activation epoch changed"):
            self.observe(before=before, api_receipt={"fixture": True})

    def test_newer_controller_uses_exact_artifact_and_unchanged_mail_source(self):
        revision = "e" * 40
        image = "ghcr.io/example/controller@sha256:" + "c" * 64
        previous = {**self.controller, "image": image, "revision": "d" * 40}
        receipt = {"sourceSha": revision, "configSha": revision, "ociRevision": revision, "immutableRef": image,
                   "apiVersion": "release.fugue.dev/v2", "kind": "ImmutableComponentArtifactReceipt",
                   "component": "controller"}
        controller = controller_target(previous, receipt, revision)
        self.mock["verify_workload"].side_effect = lambda _, workload: (
            self.controller_snapshot if workload == controller else self.api_snapshot)
        self.assertEqual(self.observe(observed_controller=controller)["controller"], controller)
        floor, actual, paths = self.mock["verify_source"].call_args_list[0].args
        self.assertEqual((floor, actual), (self.handoff["controllerForwardFloor"], revision))
        self.assertIn("internal/controller/app_mail.go", paths)
        with self.assertRaisesRegex(ProvisionError, "does not identify"):
            controller_target(previous, {**receipt, "ociRevision": "f" * 40}, revision)


if __name__ == "__main__":
    unittest.main()
