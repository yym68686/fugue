import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from scripts import select_passive_asn_trial_preflight as preflight
from scripts.provision_observation_worker_database import ProvisionError


class SelectPassiveASNTrialPreflightTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(temp.name)
        self.git("init", "-q")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.test")
        self.git("commit", "-qm", "stage worker", "--allow-empty")
        self.worker = self.git("rev-parse", "HEAD")
        self.binding = {"schema": "fugue.passive-asn-comparison-binding/v1",
                        "bindingName": "fugue-observation-identity-bindings-r1-worker-v2-compare-1",
                        "workerRevision": self.worker,
                        "workerImage": "ghcr.io/yym68686/fugue-observation-worker@sha256:" + "a" * 64,
                        "stageRun": "100001", "stageAttempt": "2"}
        self.write(preflight.BINDING, self.binding)
        self.before = self.commit("admit issuer")
        self.declaration = {"schema": "fugue.passive-asn-trial-preflight/v1", "issuerRevision": self.before,
                            "issuerRun": "100002", "attempt": 1}

    def git(self, *args):
        return subprocess.check_output(["git", *args], stderr=subprocess.PIPE, text=True).strip()

    def write(self, name, raw):
        path = Path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(raw))

    def commit(self, message):
        self.git("add", "--all")
        self.git("commit", "-qm", message, "--allow-empty")
        return self.git("rev-parse", "HEAD")

    def declare(self):
        self.write(preflight.DECLARATION, self.declaration)
        return self.commit("declare preflight")

    def test_only_reports_exact_historical_artifact_coordinates(self):
        revision = self.declare()
        self.git("update-ref", "refs/remotes/origin/main", revision)
        self.assertEqual(preflight.select(self.before, revision, latest="origin/main"),
                         {"issuerRun": "100002", "issuerRevision": self.before, "stageRun": "100001",
                          "stageAttempt": "2", "workerRevision": self.worker})
        self.assertEqual(preflight.select(self.worker, self.before), {})

    def test_rejects_declaration_bundled_with_other_change(self):
        self.write("other.json", {})
        revision = self.declare()
        with self.assertRaisesRegex(ProvisionError, "declaration-only"):
            preflight.select(self.before, revision)

    def test_rejects_unsafe_outputs_and_nonancestor_issuer(self):
        self.declaration["issuerRun"] = "100002\nworker=unreviewed"
        revision = self.declare()
        with self.assertRaisesRegex(ProvisionError, "invalid exact"):
            preflight.select(self.before, revision)
        self.git("switch", "--detach", self.worker)
        foreign = self.commit("not in main")
        self.git("switch", "--detach", self.before)
        self.declaration.update(issuerRun="100002", issuerRevision=foreign)
        revision = self.declare()
        with self.assertRaisesRegex(ProvisionError, "not in the prior main history"):
            preflight.select(self.before, revision)

    def test_current_main_may_advance_without_changing_trial_inputs(self):
        revision = self.declare()
        self.write("docs/notes.json", {})
        other = self.commit("unrelated docs")
        self.git("update-ref", "refs/remotes/origin/main", other)
        self.git("switch", "--detach", revision)
        self.assertEqual(preflight.select(self.before, revision, latest="origin/main")["issuerRun"], "100002")

    def test_refuses_stale_trial_after_a_worker_input_changes(self):
        revision = self.declare()
        self.write("deploy/releases/observation-worker/database.json", {})
        newer = self.commit("change worker")
        self.git("update-ref", "refs/remotes/origin/main", newer)
        self.git("switch", "--detach", revision)
        with self.assertRaisesRegex(ProvisionError, "inputs changed on main"):
            preflight.select(self.before, revision, latest="origin/main")

    def test_refuses_dirty_or_symbolic_local_declaration(self):
        revision = self.declare()
        self.write(preflight.DECLARATION, {**self.declaration, "attempt": 2})
        with self.assertRaisesRegex(ProvisionError, "invalid exact"):
            preflight.select(self.before, revision)
        declaration = Path(preflight.DECLARATION)
        declaration.rename("linked.json")
        declaration.symlink_to(Path("linked.json").resolve())
        with self.assertRaisesRegex(ProvisionError, "regular file"):
            preflight.select(self.before, revision)

    def test_comparison_is_opt_in_and_stale_comparison_cannot_start_after_recovery(self):
        self.write(preflight.COMPARISON, {**self.declaration, "schema": preflight.COMPARISON_SCHEMA})
        trial = self.commit("declare comparison")
        self.assertEqual(preflight.select(self.before, trial), {})
        self.assertEqual(preflight.select(self.before, trial, mode="comparison")["issuerRun"], "100002")
        self.write(preflight.RECOVERY, {"schema": "fugue.passive-asn-production-recovery/v1",
                                        "trialRevision": trial, "trialRun": "100003"})
        recover = self.commit("revoke prior comparison")
        self.assertEqual(preflight.select(trial, recover, mode="recovery"),
                         {"trialRevision": trial, "trialRun": "100003"})
        self.git("update-ref", "refs/remotes/origin/main", recover)
        self.git("switch", "--detach", trial)
        with self.assertRaisesRegex(ProvisionError, "inputs changed on main"):
            preflight.select(self.before, trial, mode="comparison", latest="origin/main")

    def test_cannot_combine_comparison_and_recovery_or_use_same_commit(self):
        self.write(preflight.COMPARISON, {**self.declaration, "schema": preflight.COMPARISON_SCHEMA})
        self.write(preflight.RECOVERY, {"schema": "fugue.passive-asn-production-recovery/v1",
                                       "trialRevision": self.before, "trialRun": "100003"})
        bundled = self.commit("bundle requests")
        for mode in ("comparison", "recovery"):
            with self.assertRaisesRegex(ProvisionError, "declaration-only"):
                preflight.select(self.before, bundled, mode=mode)
