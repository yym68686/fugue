import base64
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import reconcile_superseded_observation as recovery

TEST_ENVIRONMENT = "unit"


class WithdrawnObservation(unittest.TestCase):
    def test_only_the_unchanged_maintenance_read_can_expire(self):
        before = dict(receipts=[dict(task="old")], selected=dict(digest="same"))
        row = dict(bootID="boot", machine="machine", node="node")
        intent = dict(action="maintain", manager="a"*64, role="edge")
        expected = recovery.fields(intent, row, "updater", "c"*40)
        raw = recovery.canonical(dict(expected, issued=10, expires=90))
        task = dict(id="check", status="completed", type="operate-edge-host", machine_id="machine",
                    node_updater_id="updater", cluster_node_name="node",
                    payload=dict(statement=base64.b64encode(raw).decode()))
        history = [dict(id="check", status="completed"), dict(id="old", status="completed")]
        result = dict(action="maintain", machine="machine", boot="boot", head=expected["head"],
                      statement=recovery.e.digest(raw), result=dict(until=50, observed=before["selected"]))
        task["result_message"] = json.dumps(result)
        observed = recovery.expired_observation(history, task, expected, before, 51)
        self.assertEqual(observed["task"], "check")
        for now, tasks, body in ((50, history, result), (100, history[::-1], result),
                                 (100, [history[0]], result), (100, history, dict(result, action="apply")),
                                 (100, history, dict(result, result=dict(until=50, observed=dict(digest="other"))))):
            with self.subTest(now=now, tasks=tasks, body=body), self.assertRaises(ValueError):
                changed = dict(task, result_message=json.dumps(body))
                recovery.expired_observation(tasks, changed, expected, before, now)

    def test_changed_intent_cannot_replace_the_read(self):
        previous = dict(generation=2, transition=dict(action="withdraw-host", generation=8))
        interrupted = dict(generation=3, transition=dict(action="verify-host", generation=8))
        with patch.object(recovery, "transition", side_effect=lambda doc: doc["transition"]):
            for change in [dict(generation=9), dict(action="resume-host"), dict(manager="other")]:
                replacement = dict(generation=4, transition=dict(interrupted["transition"], **change))
                with self.subTest(change=change), self.assertRaises(ValueError):
                    recovery.unchanged_verification(previous, interrupted, replacement)

    def test_only_expired_read_is_closed_and_next_release_is_preserved(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder).resolve()
            repo = root / "repo"
            repo.mkdir()
            def git(*args):
                return subprocess.check_output(["git", *args], cwd=repo, text=True).strip()
            git("init", "-q", "-b", "fixture")
            git("config", "user.name", "Fixture")
            git("config", "user.email", "fixture@example.invalid")
            def commit(path, data):
                path = repo / path
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(recovery.canonical(data))
                git("add", ".")
                git("commit", "--no-gpg-sign", "-qm", "fixture")
                return git("rev-parse", "HEAD")
            attr = dict.fromkeys(("gateway", "archive", "manifest", "manager", "bootHash", "fence"), "b"*64)
            intent = dict(attr, action="withdraw-host", role="edge", machine="edge", engine="haproxy", generation=8,
                          bootHash="b"*64, nodeUID="node", core_ip="192.0.2.2", listen="192.0.2.1", revision="c"*40,
                          publication="sha256:"+"1"*64, detachment="f"*40)
            hosts = recovery.e.HOSTS
            doc = dict(schema="fugue.edge-host-fleet/v1", generation=1, transition=intent)
            from deploy.native.selection import ORDER
            components = [dict(id=name, intentPath="intent/" + name) for name in ORDER]
            commit("deploy/releases/components.json", dict(components=components))
            base = commit(hosts, doc)
            intent.update(action="verify-host")
            head = commit(hosts, dict(doc, generation=2))
            following = commit("another-release", {})
            successor = commit(hosts, dict(doc, generation=3))
            git("checkout", "--quiet", "--detach", head)
            git("remote", "add", "origin", str(repo))
            git("update-ref", "refs/heads/main", successor)
            work = root / "records" / head
            lane = work / "fleet"
            parent = lane / "parent"
            parent.mkdir(parents=True)
            (work / "state").write_text("executing fleet\n")
            (root / "cursor").write_text(base)
            (work / "plan.json").write_bytes(recovery.canonical(dict(headSha=head, baseSha=base, releases=[])))
            (lane / "attempt.json").write_bytes(recovery.canonical(dict(revision=head, base=base, event="push",
                                                                        invocation="c"*32)))
            for name in ["summary.md", "plan.log", "enroll.log"]:
                (lane / name).touch()
            (parent / "observations.json").write_bytes(recovery.canonical(dict(commit=head, attempts={})))
            (parent / "host-inventory.json").write_bytes(b"{}")
            recovery.fleet.seal(parent)
            with (patch.object(recovery, "ROOT", root), patch.object(recovery.os, "getuid", return_value=0),
                  patch.object(recovery, "check_live", return_value=dict(task="check"))):
                from contextlib import chdir
                with chdir(repo):
                    with self.assertRaises(ValueError):
                        recovery.settle(head, following, True)
                    for name in ("registration.json", "checkpoint.json", "result.json"):
                        (lane / name).touch()
                        with self.subTest(name=name), self.assertRaises(ValueError):
                            recovery.settle(head, successor, True)
                        (lane / name).unlink()
                    recovery.settle(head, successor, False)
                    self.assertFalse((work / "superseded.json").exists())
                    self.assertEqual((root / "cursor").read_text(), base)
                    recovery.settle(head, successor, True)
                    self.assertEqual((root / "cursor").read_text().strip(), head)
                    self.assertEqual((work / "state").read_text().strip(), recovery.TERMINAL)
                    self.assertFalse((lane / "verified").exists())
                    self.assertFalse((work / "verified").exists())
                    with self.assertRaises(ValueError):
                        recovery.settle(head, successor, True)
