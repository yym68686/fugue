import json
import unittest
from unittest.mock import MagicMock, patch

from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_app_mail_controller_rollout import observe


class ControllerMailRolloutTest(unittest.TestCase):
    def setUp(self):
        image = "ghcr.io/example/controller@sha256:"
        self.previous = {"deployment": "controller", "container": "controller", "replicas": 2,
                         "revision": "b" * 40, "image": image + "b" * 64}
        self.live = {**self.previous, "revision": "e" * 40, "image": image + "e" * 64}
        self.api = {"deployment": "api", "container": "api", "replicas": 2, "revision": "c" * 40,
                    "image": "ghcr.io/example/api@sha256:" + "c" * 64}
        self.source = "d" * 40
        self.artifact = {"apiVersion": "release.fugue.dev/v2", "kind": "ImmutableComponentArtifactReceipt",
                         "component": "controller", "sourceSha": self.source, "configSha": self.source,
                         "ociRevision": self.source, "immutableRef": image + "d" * 64}
        self.handoff = {"api": {**self.api, "revision": "a" * 40}, "controller": self.previous, "provider": {},
                        "apiRollbackFloor": "a" * 40, "controllerRollbackFloor": "b" * 40,
                        "controllerForwardFloor": "b" * 40}
        self.state = {"owner": "controller", "activated": "2026-01-01T00:00:00Z",
                      "active": 2, "confirmed": 2, "missing": 0}
        self.api_state = ("api-uid", 4, [("api-1", "a1"), ("api-2", "a2")])
        self.controller_state = ("controller-uid", 7, [("ctrl-1", "c1"), ("ctrl-2", "c2")])
        self.api_rollback = self.handoff["api"]["revision"], self.handoff["api"]["image"]
        self.controller_rollback = "a" * 40, image + "a" * 64
        self.rollout = {"api": self.api, "controller": self.live, "database": self.state, "settledAfterUnix": 100,
                        "controllerRollback": list(self.controller_rollback)}
        self.provision = MagicMock()
        self.provision.find_primary.return_value = ("db", "primary")
        self.mocks = {}
        for name in ("verify_workload", "checked_rollback", "verify_source", "await_progress", "check_leader", "verify_provider"):
            patcher = patch("scripts.verify_app_mail_controller_rollout." + name)
            self.mocks[name] = patcher.start()
            self.addCleanup(patcher.stop)
        self.mocks["verify_workload"].side_effect = lambda _, workload: (
            self.api_state if workload["container"] == "api" else self.controller_state)
        self.mocks["checked_rollback"].side_effect = lambda _, name, target: (
            self.api_rollback if name == "api" else self.controller_rollback)
        self.mocks["await_progress"].return_value = self.state
        self.mocks["check_leader"].return_value = ("lease", "ctrl-1", "c1")
        self.mocks["verify_provider"].return_value = ({}, None)

    def observe(self, **kwargs):
        return observe(self.provision, self.handoff, self.rollout, self.source, **kwargs)

    def replace_controller(self):
        before = json.loads(json.dumps(self.observe()))
        self.controller_state = ("controller-uid", 8, [("ctrl-3", "c3"), ("ctrl-4", "c4")])
        self.controller_rollback = self.live["revision"], self.live["image"]
        return before

    def test_requires_durable_progress_after_independent_replacement(self):
        before = self.replace_controller()
        self.assertEqual(before["controller"], self.live)
        with patch("scripts.verify_app_mail_controller_rollout.time.time", return_value=200):
            result = self.observe(controller_receipt=self.artifact, before=before)
        self.assertTrue(result["controllerReplaced"])
        self.assertEqual(result["controllerPods"], self.controller_state[2])
        self.assertEqual(result["apiPods"], self.api_state[2])
        self.mocks["await_progress"].assert_called_with(self.provision, "db", self.state["activated"], 201, 180)

    def test_refuses_old_controller_or_concurrent_api_replacement(self):
        before = self.replace_controller()
        self.controller_state[2][0] = ("ctrl-1", "c1")
        with self.assertRaisesRegex(ProvisionError, "differs from the observed baseline"):
            self.observe(controller_receipt=self.artifact, before=before)
        self.controller_state[2][0] = ("ctrl-3", "c3")
        self.api_state[2][0] = ("api-3", "a3")
        with self.assertRaisesRegex(ProvisionError, "differs from the observed baseline"):
            self.observe(controller_receipt=self.artifact, before=before)

    def test_refuses_artifact_from_wrong_source(self):
        before = self.replace_controller()
        self.artifact["ociRevision"] = "e" * 40
        with self.assertRaisesRegex(ProvisionError, "does not identify the declared revision"):
            self.observe(controller_receipt=self.artifact, before=before)
