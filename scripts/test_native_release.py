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
            self.write("deploy/edge-host/package.json", {"generation": 2, "arch": "amd64"})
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

    def test_external_worker_advances_without_verification_or_receipts(self):
        plan = self.plan("external-worker")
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

    def test_host_preview_qualifies_but_does_not_advance(self):
        plan = self.plan(host=True)
        with patch.object(manager, "publish_host") as qualify:
            self.run_poll(plan, preview=True)
        folder = self.root / "previews" / plan["headSha"]
        qualify.assert_called_once_with(folder, plan, preview=True)
        self.assertEqual((folder / "state").read_text().strip(), "preview")
        self.assertEqual(self.pointer.read_text().strip(), self.base)

    def install_fixture(self):
        home = self.root / "publisher"
        home.mkdir()
        manager.atomic(home / "installed-commit", self.base)
        self.enterContext(patch.object(manager, "HERE", home))
        self.enterContext(patch.dict(os.environ, INVOCATION_ID="c" * 32))

    def test_test_only_revision_preserves_schedule_and_checks_actual_fleet_result(self):
        self.install_fixture()
        for package in manager.FLEET_PACKAGES:
            self.write(package + "/contract_test.go", {})
        head = self.commit()
        manager.atomic(self.pointer, head)
        schedule = self.root / "fleet-schedule.json"
        self.write(schedule, dict(status="ready", after=1, policy=self.base))

        def finish(folder, rev, base, selected, image, *, event):
            state = json.loads(schedule.read_text())
            self.assertEqual(state["status"], "running")
            self.assertEqual((rev, base, event), (head, self.base, "schedule"))
            self.assertEqual(selected, {"action": "schedule"})
            result = dict(commit=rev, event=event, declaration=selected, invocation="native-" + state["invocation"])
            self.write(folder / "result.json", result)
            return result

        with patch.object(manager.fleet, "run", side_effect=finish) as lane:
            manager.scheduled_round(head)
        lane.assert_called_once()
        self.assertEqual(json.loads(schedule.read_text())["status"], "ready")
        self.assertEqual((self.root / "rounds" / ("c" * 32) / "verified").read_text().strip(), head)

    def test_test_only_change_cannot_hide_changed_code_embedded_data_or_nonregular_entries(self):
        self.install_fixture()
        package = manager.FLEET_PACKAGES[-1]
        self.write(package + "/validation_test.go", {})
        self.write(package + "/writer.go", {})
        self.write(package + "/assets.json", {})
        self.write(package + "/plugin/more_test.go", {})
        self.write("deploy/native/tool_test.go", {})
        self.write("deploy/native/manager.py", {})
        Path(package + "/link_test.go").symlink_to("writer.go")
        head = self.commit()
        schedule = self.root / "fleet-schedule.json"
        old = dict(status="ready", after=1, policy=self.base)
        self.write(schedule, old)
        with patch.object(manager.fleet, "run") as lane, self.assertRaises(RuntimeError) as blocked:
            manager.scheduled_round(head)
        lane.assert_not_called()
        reason = json.loads(str(blocked.exception))
        self.assertEqual(reason["reason"], "fleet_publisher_changed")
        self.assertEqual(reason["installed"], self.base)
        self.assertEqual(reason["head"], head)
        self.assertEqual(sorted(reason["changed"]), sorted([
            package + "/writer.go", package + "/assets.json", package + "/plugin/more_test.go",
            package + "/link_test.go", "deploy/native/tool_test.go", "deploy/native/manager.py",
        ]))
        self.assertEqual(json.loads(schedule.read_text()), old)
        self.assertFalse((self.root / "rounds").exists())

    def test_mismatched_push_never_builds_or_begins_a_fleet_attempt(self):
        self.install_fixture()
        self.write("deploy/environments/production/edge-fleet/hosts.json", {})
        self.write("cmd/fugue-edge-fleet-probe/probe.go", {})
        head = self.commit()
        with patch.object(manager, "dispatch") as build, self.assertRaisesRegex(RuntimeError, "fleet_publisher_changed"):
            manager.process_next(None)
        build.assert_not_called()
        self.assertFalse((self.root / "records" / head).exists())
        self.assertEqual(self.pointer.read_text().strip(), self.base)

    def test_recheck_after_build_keeps_identity_and_worktree_fences(self):
        self.install_fixture()
        path = manager.FLEET_PACKAGES[0] + "/helper_test.go"
        self.write(path, {})
        head = self.commit()
        manager.require_fleet_checkout(head)
        with self.assertRaisesRegex(RuntimeError, "checkout"):
            manager.require_fleet_checkout(self.base)
        self.write(path, {"uncommitted": True})
        with patch.object(manager.fleet, "run") as dispatch, self.assertRaises(subprocess.CalledProcessError):
            manager.run_fleet(self.root, head, self.base, {"action": "host"})
        dispatch.assert_not_called()

    def test_no_cursor_advance_for_unverified_host_or_fleet(self):
        plan = self.plan(host=True)
        self.write(self.work / "plan.json", plan)
        manager.atomic(self.work / "state", "verified")
        with self.assertRaisesRegex(RuntimeError, "edge-host"):
            manager.resume_cursor(self.work, plan["headSha"], self.base, self.pointer)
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


class NativeSafetyTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.rev = "e" * 40

    def test_upgrade_failure_after_both_renames_restores_every_predecessor(self):
        from deploy.native.upgrade import exchange
        for name in ("publisher", "bin"):
            for version in ("", ".new"):
                (self.root / (name + version)).mkdir()
                (self.root / (name + version) / "contents").write_text(version or "old")
        with self.assertRaisesRegex(RuntimeError, "late"):
            with contextlib.ExitStack() as rollback:
                for name in ("publisher", "bin"):
                    exchange(self.root / name, self.root / (name + ".new"), self.root / (name + ".lkg"), rollback)
                raise RuntimeError("late verification failure")
        for name in ("publisher", "bin"):
            self.assertEqual((self.root / name / "contents").read_text(), "old")
            self.assertFalse((self.root / (name + ".lkg")).exists())
            self.assertEqual((self.root / (name + ".new") / "contents").read_text(), ".new")

    def test_bad_staging_directory_cannot_move_current_out_of_service(self):
        from deploy.native.upgrade import exchange
        current = self.root / "current"
        current.mkdir()
        before = current.stat().st_ino
        with self.assertRaises(FileNotFoundError), contextlib.ExitStack() as rollback:
            exchange(current, self.root / "missing", self.root / "backup", rollback)
        self.assertEqual(current.stat().st_ino, before)

    def test_only_the_exact_historical_checkpoint_is_accepted_after_key_change(self):
        from deploy.native import upgrade
        from scripts import edge_host_checkpoint as cp
        from scripts import edge_host_enrollment as host
        from scripts.edge_gateway_pair import canonical
        retired = host.invoke("openssl", "genpkey", "-algorithm", "ed25519")
        old = host.invoke("openssl", "pkey", "-pubout", "-outform", "DER", data=retired)
        with patch.object(host, "ROOT", self.root), patch.object(upgrade, "anchored_history"):
            directory = self.root / "keys"
            prior = os.umask(0o077)
            try:
                upgrade.prepare_keys(directory, [])
            finally:
                os.umask(prior)
            (directory / "checkpoints").mkdir()
            upgrade.save(directory / "retired.der", old)
            (directory / "retired.der").chmod(0o600)
            public = (directory / "host.der").read_bytes()
            repo, machine = "owner/example", "testhost"
            def sign(sequence):
                doc = {"machine": machine, "repository": repo, "generation": sequence}
                return dict(record=doc, signature=host.sign_bytes(cp.DOMAIN + canonical(doc), retired))
            archived = sign(1)
            data = canonical(archived)
            path = directory / "checkpoints" / host.digest(data)
            path.write_bytes(data)
            path.chmod(0o600)
            self.assertEqual(cp.historical(archived, repo, machine, public), archived["record"])
            with self.assertRaisesRegex(ValueError, "signature"):
                cp.historical(sign(2), repo, machine, public)
            with self.assertRaisesRegex(ValueError, "signature"):
                cp.verify(archived, repo, machine, public)
            path.write_bytes(b"other")
            with self.assertRaisesRegex(ValueError, "different retired"):
                cp.historical(archived, repo, machine, public)

    def test_signature_binds_release_and_is_not_a_command_signature(self):
        from deploy.native import publication, upgrade
        directory = self.root / "keys"
        with patch.object(upgrade, "anchored_history"), \
                patch.object(publication, "KEY", directory / "publication.pem"), \
                patch.object(publication, "PUBLIC", directory / "publication.der"):
            prior = os.umask(0o077)
            try:
                upgrade.prepare_keys(directory, [])
            finally:
                os.umask(prior)
            doc = dict(revision=self.rev, schema="fugue.edge-host-publication/v1", assets={"manifest.json": {}})
            envelope = publication.sign(doc)
            self.assertEqual(publication.verify(envelope, self.rev, publication.PUBLIC), doc)
            with self.assertRaisesRegex(ValueError, "subject"):
                publication.verify(envelope, "c" * 40, publication.PUBLIC)
            with self.assertRaises(subprocess.CalledProcessError):
                publication.verify(envelope, self.rev, directory / "host.der")
            obj = json.loads(envelope)
            obj["signature"] = "0" * 128
            with self.assertRaises(subprocess.CalledProcessError):
                publication.verify(json.dumps(obj), self.rev, publication.PUBLIC)

    def test_missing_or_overlapping_network_policy_is_never_ignored(self):
        from deploy.native import isolation
        policies = [isolation.policy("qualification"), isolation.policy("public")]
        isolation.require_isolation("qualification", policies)
        with self.assertRaisesRegex(ValueError, "missing"):
            isolation.require_isolation("public", policies[:1])
        unexpected = dict(metadata={"name": "egress"}, spec={"podSelector": {}})
        with self.assertRaisesRegex(ValueError, "overlapping"):
            isolation.require_isolation("qualification", policies + [unexpected])
        for port in (None, 9443):
            selector = {"address": "8.8.8.8"}
            if port:
                selector["probePort"] = port
            rule, = isolation.policy("public", selector)["spec"]["egress"]
            self.assertEqual(rule["to"], [{"ipBlock": {"cidr": selector["address"] + "/32"}}])
            self.assertEqual([e["port"] for e in rule["ports"]], [port] if port else [80, 443])
        for bad in ("localhost", "169.254.1.1", "10.43.0.1", "127.0.0.1", "::1"):
            with self.assertRaises(ValueError):
                isolation.policy("public", {"address": bad})
        pod = isolation.pod_spec("public", "example.invalid/pinned")["spec"]
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertEqual([list(v) for v in pod["volumes"]], [["name", "emptyDir"]])
        self.assertTrue(pod["securityContext"]["runAsNonRoot"])

    def test_bad_external_result_still_finalizes_the_exact_local_attempt(self):
        from deploy.native import fleet
        phases = []
        def step(env, stage, phase):
            self.assertEqual(stage, self.root)
            phases.append((phase, env.get("EXTERNAL_RESULT")))
        with patch.object(fleet, "step", side_effect=step), \
                patch.object(fleet, "external_probe", side_effect=RuntimeError("unconfirmed route")), \
                self.assertRaisesRegex(RuntimeError, "unconfirmed"):
            fleet.settle({}, self.root, "image", {"dispatch", "selector"}, "execute")
        self.assertEqual(phases, [("execute", None), ("finish", "failure")])

    def test_frozen_evidence_cannot_be_swapped_for_another_target(self):
        from deploy.native import fleet
        stage = self.root / "parent"
        stage.mkdir()
        (stage / "selector.json").write_bytes(b"first")
        fleet.seal(stage)
        (stage / "selector.json").write_bytes(b"second")
        with self.assertRaisesRegex(ValueError, "changed before"):
            fleet.verify_seal(stage)
        (self.root / "parent-plan.tar").write_bytes(b"different")
        with self.assertRaisesRegex(ValueError, "archive changed"):
            fleet.verify_seal(stage)

    def test_idle_slot_health_is_not_inferred_from_controller_readiness(self):
        from deploy.native import image
        digest = image.digest(b"verified")
        receipt = dict(immutableRef="registry.example.org/worker@" + digest, topDigest=digest)
        target = dict(slot="b", node="node", nodeUID="physical")
        release = dict(workerTarget=target, workload=dict(name="controller", namespace="system"),
                       artifactTargets=[dict(container=k, containerType="init-container" if k == "identity" else "container")
                                        for k in ("worker", "proxy", "identity")])
        spec = dict(containers=[dict(name=n, image=receipt["immutableRef"]) for n in ("worker", "proxy")],
                    initContainers=[dict(name="identity", image=receipt["immutableRef"])], nodeName=target["node"])
        ds = dict(kind="DaemonSet", metadata=dict(uid="ds", generation=4, **release["workload"]),
                  spec=dict(template=dict(spec=spec)),
                  status=dict(observedGeneration=4, desiredNumberScheduled=1, numberReady=1,
                              updatedNumberScheduled=1, numberAvailable=1))
        init = dict(name="identity", state={"terminated": {"exitCode": 0}}, imageID=receipt["immutableRef"])
        procs = [dict(name=n, state={"running": {}}, ready=True, imageID=receipt["immutableRef"])
                 for n in ("worker", "proxy")]
        pod = dict(metadata=dict(uid="successor", ownerReferences=[dict(controller=True, uid="ds")],
                                 annotations={"fugue.pro/production-config-sha": self.rev}), spec=spec,
                   status=dict(phase="Running", conditions=[dict(type="Ready", status="True")],
                               initContainerStatuses=[init], containerStatuses=procs))
        def confirm():
            return manager.confirm_fixed(release, receipt, dict(status="verified"),
                                         dict(result="verified", new_uid="successor"), ds, [pod], self.rev)
        self.assertEqual(confirm()["stage"], "installed")
        for proc in procs + [init]:
            with patch.dict(proc, imageID="different"), self.assertRaisesRegex(RuntimeError, "runtime mismatch"):
                confirm()
        with patch.dict(pod["metadata"], uid="other"), self.assertRaisesRegex(RuntimeError, "identity"):
            confirm()
