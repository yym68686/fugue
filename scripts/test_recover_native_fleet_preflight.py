"""A real first-parent Git history and publisher exchange, no network or cluster."""
import contextlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import recover_native_fleet_preflight as repair
from scripts import reconcile_superseded_observation as observation
from deploy.native import manager, upgrade

TEST_ENVIRONMENT = "unit"


class NativePreflightRecovery(unittest.TestCase):
    def git(self, *args):
        return subprocess.check_output(["git", *args], text=True).strip()

    def write(self, path, value):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value) + "\n")

    def commit(self):
        self.git("add", ".")
        self.git("commit", "-qm", "fixture")
        return self.git("rev-parse", "HEAD")

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.home = self.root / "publisher"
        self.program = self.root / "source"
        self.enterContext(contextlib.chdir(self.repo))
        self.enterContext(patch.dict(os.environ, GIT_ALLOW_PROTOCOL="file",
                                    GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull))
        for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
            os.environ.pop(key, None)
        self.enterContext(patch.object(repair, "ROOT", self.root))
        self.enterContext(patch.object(manager, "ROOT", self.root))
        self.enterContext(patch.object(upgrade, "HOME", self.home))
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("config", "user.name", "Unit test")
        self.git("remote", "add", "origin", str(self.repo))
        package = Path("deploy/native")
        shutil.copytree(manager.HERE, package, ignore=shutil.ignore_patterns("__pycache__", "installed-commit"))
        for entry in package.iterdir():
            entry.chmod(0o644)
        source = Path(repair.MANAGER)
        original = source.read_bytes()
        source.write_bytes(original + b"\n# predecessor\n")
        intents = [dict(id=name, intentPath=f"deploy/releases/{name}/intent.json") for name in manager.ORDER]
        self.write("deploy/releases/components.json", dict(components=intents))
        self.write(repair.checkpoint.POLICY, {})
        digest = "a" * 64
        self.intent = dict(machine="standalone", action="verify-host", role="edge", engine="worker", generation=2,
                           detachment="a" * 40, revision="b" * 40, publication="sha256:" + digest,
                           fence=digest, bootHash=digest, manager=digest, manifest=digest, archive=digest,
                           gateway=digest, nodeUID="node", listen="192.0.2.1", core_ip="192.0.2.2")
        self.doc = dict(schema="fugue.edge-host-fleet/v1", generation=4, transition=self.intent)
        self.write(repair.HOSTS, self.doc)
        self.installed = self.commit()
        shutil.copytree(package, self.home)
        manager.atomic(self.home / "installed-commit", self.installed)
        self.write("internal/declarativerelease/example_test.go", {})
        self.base = self.commit()
        self.pointer = self.root / "cursor"
        manager.atomic(self.pointer, self.base)
        self.write(repair.HOSTS, dict(self.doc, generation=5))
        self.blocked = self.commit()
        self.work = self.root / "records" / self.blocked
        self.plan = dict(headSha=self.blocked, baseSha=self.base, releases=None)
        self.write(self.work / "plan.json", self.plan)
        for name in upgrade.TOOLS:
            (self.work / name).write_text("isolated build")
        for name in ("job-id", "build.log", "state"):
            (self.work / name).write_text("validating\n" if name == "state" else "fixture\n")
        sums = [upgrade.sha(self.work / n) + "  " + n for n in (*upgrade.TOOLS, "plan.json")]
        (self.work / "checksums").write_text("\n".join(sums) + "\n")
        self.schedule = self.root / "fleet-schedule.json"
        self.old = dict(status="running", policy=self.installed, invocation="d" * 32, after=1)
        self.write(self.schedule, self.old)
        (self.root / "publisher-upgrades").mkdir()
        source.write_bytes(original)
        self.write(repair.REPAIR, {})
        self.write(repair.HOSTS, dict(self.doc, generation=6))
        self.successor = self.commit()
        shutil.copytree(package, self.program)
        self.enterContext(patch.object(manager, "HERE", self.program))
        self.git("checkout", "-q", "--detach", self.blocked)

    def evidence(self):
        base, intent = repair.checked_history(self.installed, self.blocked, self.successor)
        self.assertEqual((base, intent), (self.base, self.intent))
        repair.check_position(base, self.blocked, self.successor)
        return dict(revision=self.successor, base=base, blocked=self.blocked, installed=self.installed,
                    schedule=repair.schedule_before(base),
                    build=repair.preflight_record(self.work, base, self.blocked))

    def test_supersedes_without_dispatch_or_fabricating_an_observation(self):
        evidence = self.evidence()
        with patch.object(manager.fleet, "run") as lane:
            repair.install(self.work, evidence)
        lane.assert_not_called()
        self.assertEqual(self.pointer.read_text().strip(), self.blocked)
        self.assertEqual((self.work / "state").read_text().strip(), repair.OUTCOME)
        self.assertFalse((self.work / "fleet").exists())
        self.assertFalse((self.work.parent / self.successor).exists())
        self.assertEqual(repair.host.read(self.schedule)["status"], "ready")
        backup = Path(repair.host.read(self.work / "superseded.json")["backup"])
        upgrade.release_tree(backup, self.installed, installed=True)
        upgrade.release_tree(self.home, self.successor, installed=True)
        with patch.object(manager, "HERE", self.home), \
                patch.object(manager, "dispatch", side_effect=RuntimeError("build reached")) as submit, \
                self.assertRaisesRegex(RuntimeError, "build reached"):
            manager.process_next(None)
        submit.assert_called_once_with(self.successor, self.blocked)
        self.assertEqual(self.pointer.read_text().strip(), self.blocked)

    def test_failure_after_install_restores_program_state_and_schedule(self):
        evidence = self.evidence()
        original = manager.atomic

        def interrupt(path, value):
            if path == self.pointer:
                raise OSError("before cursor commit")
            original(path, value)

        with patch.object(manager, "atomic", side_effect=interrupt), self.assertRaisesRegex(OSError, "before cursor"):
            repair.install(self.work, evidence)
        upgrade.release_tree(self.home, self.installed, installed=True)
        self.assertEqual(repair.host.read(self.schedule), self.old)
        self.assertEqual((self.work / "state").read_text().strip(), "validating")
        self.assertFalse((self.work / "superseded.json").exists())
        self.assertEqual(self.pointer.read_text().strip(), self.base)

    def test_expired_read_after_exchange_must_join_both_archives_and_the_live_checkpoint(self):
        snapshot = {"record": "test checkpoint"}
        predecessor = dict(head=self.installed, task="inspect", checkpoint=repair.host.digest(repair.canonical(snapshot)))
        repair.install(self.work, dict(self.evidence(), predecessor=predecessor))
        self.git("checkout", "-q", "--detach", self.successor)
        self.write(repair.HOSTS, dict(self.doc, generation=7))
        replacement = self.commit()
        self.git("update-ref", "refs/heads/main", replacement)
        self.git("checkout", "-q", "--detach", self.successor)

        work = self.root / "records" / self.successor
        lane = work / "fleet"
        stage = lane / "parent"
        self.write(work / "plan.json", dict(headSha=self.successor, baseSha=self.blocked, releases=[]))
        manager.atomic(work / "state", "executing fleet")
        self.write(lane / "attempt.json", dict(revision=self.successor, base=self.blocked,
                                                event="push", invocation="b" * 32))
        self.write(stage / "host-inventory.json", dict(revision=self.successor, checkpoint=snapshot))
        self.write(stage / "observations.json", dict(commit=self.successor, attempts={}))
        for name in ("summary.md", "plan.log", "enroll.log"):
            (lane / name).touch()
        manager.fleet.seal(stage)
        self.enterContext(patch.object(observation, "ROOT", self.root))
        self.enterContext(patch.object(observation, "os", wraps=os))
        observation.os.getuid.return_value = 0
        observed = dict(previousTask="inspect", checkpoint=predecessor["checkpoint"])
        check = self.enterContext(patch.object(observation, "check_live", return_value=observed))
        with patch.dict(observed, previousTask="new"):
            with self.assertRaisesRegex(ValueError, "changed preflight predecessor"):
                observation.settle(self.successor, replacement, True)
        with patch.dict(observed, checkpoint="different"):
            with self.assertRaisesRegex(ValueError, "changed preflight predecessor"):
                observation.settle(self.successor, replacement, True)
        original = (self.work / "superseded.json").read_bytes()
        self.write(self.work / "superseded.json", {})
        with self.assertRaisesRegex(ValueError, "different preflight archive"):
            observation.settle(self.successor, replacement, True)
        (self.work / "superseded.json").write_bytes(original)
        (self.work / "fleet").mkdir()
        with self.assertRaisesRegex(ValueError, "may have started"):
            observation.settle(self.successor, replacement, True)
        (self.work / "fleet").rmdir()
        self.assertFalse((work / "superseded.json").exists())
        self.assertEqual(self.pointer.read_text().strip(), self.blocked)
        observation.settle(self.successor, replacement, False)
        check.assert_called_with(str(self.repo), self.successor, self.installed, self.intent)
        self.assertEqual(self.pointer.read_text().strip(), self.blocked)
        observation.settle(self.successor, replacement, True)
        self.assertEqual(self.pointer.read_text().strip(), self.successor)
        self.assertEqual((work / "state").read_text().strip(), observation.TERMINAL)
        self.assertFalse((lane / "verified").exists())
        self.assertFalse((self.root / "records" / replacement).exists())
        self.assertEqual((self.work / "superseded.json").read_bytes(), original)

    def test_post_commit_interruption_never_restores_a_stale_publisher(self):
        evidence = self.evidence()
        original = manager.atomic

        def interrupt(path, value):
            original(path, value)
            if path == self.pointer:
                raise OSError("after cursor commit")

        with patch.object(manager, "atomic", side_effect=interrupt), self.assertRaisesRegex(OSError, "after cursor"):
            repair.install(self.work, evidence)
        upgrade.release_tree(self.home, self.successor, installed=True)
        self.assertEqual(self.pointer.read_text().strip(), self.blocked)
        self.assertTrue((self.work / "superseded.json").exists())

    def test_no_recovery_if_either_writer_may_have_dispatched(self):
        for path in (self.work / "fleet", self.root / "rounds" / self.old["invocation"]):
            with self.subTest(path=path):
                path.mkdir(parents=True)
                with self.assertRaisesRegex(ValueError, "may have started"):
                    self.evidence()
                path.rmdir()
        (self.work / "state").write_text("executing fleet\n")
        with self.assertRaisesRegex(ValueError, "may have started"):
            self.evidence()

    def test_wrong_binary_or_successor_stops_before_exchange(self):
        evidence = self.evidence()
        original = self.work / upgrade.TOOLS[0]
        original.write_text("modified")
        with self.assertRaisesRegex(ValueError, "no longer matches"):
            self.evidence()
        with self.assertRaisesRegex(ValueError, "no longer matches"):
            repair.install(self.work, evidence)
        upgrade.release_tree(self.home, self.installed, installed=True)
        original.write_text("isolated build")
        self.git("update-ref", "refs/heads/main", self.blocked, self.successor)
        with self.assertRaisesRegex(ValueError, "main changed"):
            repair.install(self.work, evidence)
        upgrade.release_tree(self.home, self.installed, installed=True)
        self.assertEqual(self.pointer.read_text().strip(), self.base)

    def test_no_recovery_with_different_host_operation_or_mixed_successor(self):
        self.git("checkout", "-q", "--detach", self.successor)
        self.write(repair.HOSTS, dict(self.doc, generation=6, transition=dict(self.intent, action="resume-host")))
        self.git("add", ".")
        self.git("commit", "-q", "--amend", "--no-edit")
        with self.assertRaisesRegex(ValueError, "same sender"):
            repair.checked_history(self.installed, self.blocked, self.git("rev-parse", "HEAD"))
        self.write("deploy/releases/api/intent.json", {})
        self.git("add", ".")
        self.git("commit", "-q", "--amend", "--no-edit")
        with self.assertRaisesRegex(ValueError, "unrelated"):
            repair.checked_history(self.installed, self.blocked, self.git("rev-parse", "HEAD"))

    def test_latest_completed_updater_task_must_match_the_signed_predecessor(self):
        revision = self.installed
        latest = dict(id="observation", status="completed")
        receipt = dict(head=revision, fence=self.intent["fence"], receipts=[dict(task=latest["id"])],
                       selected=dict(live=dict(invocation="active", current=dict(manifest=self.intent["manifest"]))))
        signed = dict(head=revision, receipts={revision: dict(run="run", receipt=receipt)})
        status = dict(hold="maintenance", invocation="active")
        envelope = dict(record=signed)
        host = repair.host
        files = {repair.checkpoint.POLICY: dict(namespace="test"), host.PAIRING: dict(pair=dict(sender="a", group="b")),
                 host.CONFIG.parent.parent / "node-resource-policy/targets.json": dict(origin="https://example.invalid")}
        for owner, name, value in (
                (host, "last_edit", revision), (host, "download_receipt", receipt), (host, "publication", "run"),
                (host, "registered_updater", {"id": "updater"}), (host, "credential", b""),
                (repair.checkpoint, "issuer", b""), (repair.checkpoint, "retained", envelope),
                (repair.checkpoint, "verify", signed), (repair.checkpoint, "verified_withdrawal", {}),
                (repair.traffic, "maintenance_status", status), (repair.traffic, "endpoint", {})):
            self.enterContext(patch.object(owner, name, return_value=value))
        self.enterContext(patch.object(host, "read", side_effect=files.__getitem__))

        def request(method, path):
            self.assertEqual(method, "GET")
            self.assertIn("node_updater_id=updater", path)
            return {"tasks": [latest]}

        self.enterContext(patch.object(host, "ArtifactAPI", return_value=request))
        self.assertEqual(repair.withdrawn_predecessor(self.base, self.intent)["task"], latest["id"])
        with patch.dict(status, invocation="restarted"), self.assertRaisesRegex(ValueError, "listener changed"):
            repair.withdrawn_predecessor(self.base, self.intent)
        with patch.dict(latest, id="later"), self.assertRaisesRegex(ValueError, "intervening"):
            repair.withdrawn_predecessor(self.base, self.intent)
        with patch.dict(latest, status="running"), self.assertRaisesRegex(ValueError, "intervening"):
            repair.withdrawn_predecessor(self.base, self.intent)
