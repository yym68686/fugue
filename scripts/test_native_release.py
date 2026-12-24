"""Local Git history and an isolated publisher directory. No cluster access."""
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from deploy.native import manager

TEST_ENVIRONMENT = "unit"


class NativeScopeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.enterContext(contextlib.chdir(self.repo))
        self.enterContext(patch.dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                                    GIT_ALLOW_PROTOCOL="file"))
        for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
            os.environ.pop(key, None)
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Local test")
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("remote", "add", "origin", str(self.repo))
        self.pointer = self.root / "cursor"
        components = [*manager.ORDER, "external-worker"]
        self.intents = {name: f"deploy/releases/{name}/intent.json" for name in components}
        self.write("deploy/releases/components.json", {
            "components": [dict(id=k, intentPath=v) for k, v in self.intents.items()]})
        self.base = self.commit()
        manager.atomic(self.pointer, self.base)
        self.enterContext(patch.object(manager, "ROOT", self.root))
        self.enterContext(patch.object(manager, "TOOL", self.root / "no-production-writer"))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))

    def git(self, *args):
        return subprocess.check_output(["git", *args], text=True).strip()

    def commit(self):
        self.git("add", ".")
        self.git("commit", "-qm", "synthetic intent")
        return self.git("rev-parse", "HEAD")

    def write(self, name, data):
        path = Path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data))

    def plan(self, *components, host=False):
        if host:
            self.write("deploy/edge-host/package.json", {"generation": 2})
        for name in components:
            self.write(self.intents[name], {"generation": 2})
        if not components and not host:
            self.write("docs/notes.json", {})
        head = self.commit()
        self.work = self.root / "records" / head
        plan = dict(baseSha=self.base, headSha=head, releases=[dict(component=c) for c in components])
        if host:
            plan["hostPublication"] = {"generation": 2, "arch": "amd64"}
        return plan

    def run_poll(self, plan, *, preview=False):
        # Only provide the planned input. All Git, state and cursor operations
        # run against the local fixture, and any attempt to publish is a failure.
        with patch.object(manager, "dispatch", return_value="local"), \
                patch.object(manager, "collect", side_effect=lambda job, work: self.write(work / "plan.json", plan)), \
                patch.object(manager, "gates", side_effect=AssertionError("unexpected writer")):
            manager.process_next(plan["headSha"] if preview else None)

    def test_external_worker_and_host_advance_without_verification_or_receipts(self):
        plan = self.plan("external-worker", host=True)
        self.run_poll(plan)
        self.assertEqual(self.pointer.read_text().strip(), plan["headSha"])
        self.assertEqual((self.work / "state").read_text().strip(), "skipped")
        self.assertEqual(sorted(x.name for x in self.work.iterdir()), ["plan.json", "state"])
        # A crash after the terminal write must not dispatch a second job.
        for terminal in ("skipped", "verified"):
            manager.atomic(self.pointer, self.base)
            manager.atomic(self.work / "state", terminal)
            with patch.object(manager, "dispatch", side_effect=AssertionError("duplicate dispatch")):
                manager.process_next(None)
            self.assertEqual(self.pointer.read_text().strip(), plan["headSha"])

    def test_host_alone_is_outside_the_native_publisher_even_in_preview(self):
        plan = self.plan(host=True)
        self.run_poll(plan, preview=True)
        folder = self.root / "previews" / plan["headSha"]
        self.assertEqual((folder / "state").read_text().strip(), "skipped")
        self.assertEqual(self.pointer.read_text().strip(), self.base)

    def test_validation_only_commit_cannot_claim_a_verified_release(self):
        plan = self.plan()
        plan["releases"] = None
        self.run_poll(plan)
        self.assertEqual((self.work / "state").read_text().strip(), "skipped")
        self.assertEqual(self.pointer.read_text().strip(), plan["headSha"])

    def test_scope_and_writer_both_reject_native_plus_host_before_preflight(self):
        plan = self.plan("api", host=True)
        path = self.root / "proposal.json"
        self.write(path, plan)
        # Inspection binds the intended revision independently of the working tree.
        (self.repo / "deploy/releases/components.json").unlink()
        output = subprocess.check_output([sys.executable, "-B", str(manager.HERE / "manager.py"),
                                          "--scope", str(path)], text=True)
        self.assertEqual(json.loads(output), dict(native=["api"], external=[], hostPublication=True,
                                                 splitRequired=True))
        self.assertFalse(self.work.exists())
        self.assertFalse((self.root / "poll.lock").exists())
        with self.assertRaisesRegex(ValueError, "split native"):
            self.run_poll(plan)
        self.assertEqual(self.pointer.read_text().strip(), self.base)
        self.assertFalse((self.work / "preflight").exists())
        manager.atomic(self.work / "state", "verified")
        with self.assertRaisesRegex(RuntimeError, "mixed"):
            manager.resume_cursor(self.work, plan["headSha"], self.base, self.pointer)
        self.assertEqual(self.pointer.read_text().strip(), self.base)

    def test_native_plan_reaches_preflight_in_order_and_cannot_skip_a_failed_gate(self):
        plan = self.plan("api", "schema")
        rev = plan["headSha"]
        self.assertEqual(manager.plan_scope(plan, rev, self.base)["native"], ["schema", "api"])
        with self.assertRaises(FileNotFoundError) as missing:
            self.run_poll(plan)
        self.assertEqual(Path(missing.exception.filename), manager.TOOL)
        self.assertEqual((self.work / "state").read_text().strip(), "validating")
        self.assertEqual(self.pointer.read_text().strip(), self.base)

    def test_external_plus_native_requires_separate_commits(self):
        plan = self.plan("api", "external-worker")
        with self.assertRaisesRegex(ValueError, "split native"):
            self.run_poll(plan)
        self.assertEqual(self.pointer.read_text().strip(), self.base)

    def test_missing_host_declaration_in_plan_cannot_hide_a_mixed_push(self):
        plan = self.plan("api", host=True)
        del plan["hostPublication"]
        with self.assertRaisesRegex(ValueError, "host publication"):
            self.run_poll(plan)
        self.assertEqual(self.pointer.read_text().strip(), self.base)

    def test_resume_requires_each_native_marker_from_the_same_revision(self):
        plan = self.plan("api", "schema")
        rev = plan["headSha"]
        self.write(self.work / "plan.json", plan)
        for name in ("api", "schema"):
            (self.work / name).mkdir()
        manager.atomic(self.work / "schema/verified", rev)
        manager.atomic(self.work / "api/verified", self.base)
        for state in ("validating", "preview", "skipped", "verified"):
            manager.atomic(self.work / "state", state)
            with self.assertRaises(RuntimeError):
                manager.resume_cursor(self.work, rev, self.base, self.pointer)
            self.assertEqual(self.pointer.read_text().strip(), self.base)
        manager.atomic(self.work / "api/verified", rev)
        manager.resume_cursor(self.work, rev, self.base, self.pointer)
        self.assertEqual(self.pointer.read_text().strip(), rev)

    def test_missing_native_intent_in_plan_still_blocks(self):
        plan = self.plan("api")
        plan["releases"] = []
        with self.assertRaisesRegex(ValueError, "Git intent"):
            self.run_poll(plan)
        self.assertEqual(self.pointer.read_text().strip(), self.base)
