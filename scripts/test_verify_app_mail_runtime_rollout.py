import unittest
from unittest.mock import Mock, patch

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_app_mail_runtime_rollout import observe


class AppMailRuntimeRolloutTest(unittest.TestCase):
    def setUp(self):
        self.source = "d" * 40
        self.handoff = {component: self.target(component, "a") for component in ("api", "controller")}
        self.handoff["provider"] = {"imageDigest": "sha256:" + "e" * 64}
        self.api_intent = self.intent("api", "b")
        self.controller_intent = self.intent("controller", "c")
        self.provision = Mock()
        self.provision.find_primary.return_value = ("primary", "uid")
        self.progress = {"owner": "controller", "activated": "2026-01-01T00:00:00Z", "active": 2,
                         "confirmed": 2, "missing": 0}
        self.pods = {component: (component, 2, [(component + "-pod", "uid")])
                     for component in ("api", "controller")}
        self.rollback = {component: (target["revision"], target["image"]) for component, target in (
            ("api", self.target("api", "b")), ("controller", self.target("controller", "c")))}
        self.mocks = {}
        for name in ("verify_workload", "checked_rollback", "read_progress", "await_progress", "check_leader", "verify_provider"):
            patcher = patch("scripts.verify_app_mail_runtime_rollout." + name)
            self.mocks[name] = patcher.start()
            self.addCleanup(patcher.stop)
        self.mocks["verify_workload"].side_effect = lambda _, target: self.pods[target["container"]]
        self.mocks["checked_rollback"].side_effect = lambda _, name, __: self.rollback[name]
        self.mocks["read_progress"].return_value = self.progress
        self.mocks["await_progress"].return_value = self.progress
        self.mocks["verify_provider"].return_value = (self.handoff["provider"], {})

    def target(self, component, digit):
        return {"revision": digit * 40, "image": f"ghcr.io/example/{component}@sha256:" + digit * 64,
                "container": component, "deployment": component, "replicas": 2}

    def intent(self, component, digit):
        revision = digit * 40
        return {"apiVersion": "release.fugue.dev/v2", "kind": "ProductionComponentIntent",
                "component": component, "expectedPreviousPresent": True, "expectedPreviousConfigSha": revision,
                "expectedPreviousManifestSha": revision, "expectedPreviousOciRevision": revision,
                "expectedPreviousImageDigest": "sha256:" + digit * 64}

    def artifact(self, component, digit):
        target = self.target(component, digit)
        return {"apiVersion": "release.fugue.dev/v2", "kind": "ImmutableComponentArtifactReceipt",
                "component": component, "sourceSha": target["revision"], "configSha": target["revision"],
                "ociRevision": target["revision"], "immutableRef": target["image"]}

    def observe(self, api_digit="d"):
        return observe(self.provision, self.handoff, self.api_intent, self.controller_intent,
                       self.artifact("api", api_digit), self.artifact("controller", "d"), self.source)

    def test_binds_both_images_and_requires_new_progress(self):
        with patch("scripts.verify_app_mail_runtime_rollout.time.time", return_value=100):
            result = self.observe()
        self.assertEqual(result["api"], self.target("api", "d"))
        self.assertEqual(result["controller"], self.target("controller", "d"))
        self.assertEqual(result["database"], self.progress)
        self.assertEqual(result["controllerRollback"], self.rollback["controller"])
        self.mocks["await_progress"].assert_called_once_with(self.provision, "primary", self.progress["activated"], 101, 180)

    def test_rejects_wrong_artifact_rollback_or_owner(self):
        with self.assertRaisesRegex(ProvisionError, "rollout source"):
            self.observe(api_digit="e")
        expected = self.rollback["controller"]
        self.rollback["controller"] = self.rollback["api"]
        with self.assertRaisesRegex(ProvisionError, "release predecessors"):
            self.observe()
        self.rollback["controller"] = expected
        self.progress["owner"] = "api"
        with self.assertRaisesRegex(ProvisionError, "Controller-owned generation"):
            self.observe()
        self.mocks["await_progress"].assert_not_called()

    def test_discards_observation_if_primary_changes(self):
        self.provision.find_primary.side_effect = [("primary", "uid"), ("other", "uid2")]
        with self.assertRaisesRegex(ProvisionError, "changed during the mail observation"):
            self.observe()
