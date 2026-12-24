"""Behavior at the fleet boundary. Use synthetic physical identities throughout."""
import datetime
import io
import json
import os
import subprocess
from pathlib import Path
import tempfile
import zipfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from scripts import edge_fleet as fleet
from scripts import edge_fleet_ingress as ingress
from scripts import edge_fleet_release as release
from scripts import edge_fleet_worker as worker
from scripts import reconcile_edge_fleet as loop

TEST_ENVIRONMENT = "unit"


def version(symbol="a"):
    return {"revision": symbol * 40, "digest": "sha256:" + symbol * 64}


def policy():
    return {"schema": "fugue.edge-fleet/v1", "namespace": "system", "generation": 2,
            "features": fleet.FEATURES.copy(), "probe": {"host": "probe.example.org", "path": "/healthz"},
            "target": {**version(), "repository": "registry.example.org/edge"},
            "compatible": {"front": [version("b")], "worker": [], "http3": []}}


def node(name="one"):
    labels = {fleet.GROUP: "group", "fugue.io/role.edge": "true", "fugue.io/schedulable": "true"}
    return {"metadata": {"uid": "uid-" + name, "labels": labels, "name": name}, "spec": {},
            "status": {"conditions": [{"type": "Ready", "status": "True"}], "allocatable": {"memory": "945Mi"}}}


def view():
    inventory = node()
    return {**fleet.node_key(inventory), "inventory": inventory, "versions": {"http3": version()},
            "active": {"generation": 3, "active_slot": "b", "worker_source_commit": version()["revision"],
                       "worker_image_digest": version()["digest"]}, "address": "192.0.2.4", "namespace": "system",
            "listener": {"spec": {"containers": [{"name": "http3", "resources": {"limits": {"memory": "96Mi"}}}]}}}


def capabilities():
    return {"fixedRotation": True, "http01Forwarding": True, "workerAuthorities": True,
            "followsActivation": True, "discoveryWorker": True}


class WorkerHealth(unittest.TestCase):
    def test_later_installation_requires_a_separate_non_serving_proof(self):
        v = view()
        v.update(local=[])
        v["active"]["updated_at"] = "2026-06-09T11:00:00Z"
        meta = {"uid": "new", "creationTimestamp": "2026-06-09T11:05:00Z",
                "labels": {worker.GROUP: v["group"], worker.NODE: v["node"]}}
        pod = {"metadata": meta, "spec": {}}
        archive = {"journalDigest": "previous"}
        journal = {"predecessor_worker_uid": "drained", "predecessor_process": "original",
                   "expected": {"active_slot": "a"}}
        with (patch.object(worker, "fixed_workers", return_value=[pod]),
              patch.object(worker.idle, "owns_fixed_ports", return_value=True),
              patch.object(worker, "release_of", return_value=version("c")),
              patch.object(worker.handoff, "worker_process", return_value="new-process"),
              patch.object(worker, "head", return_value=(archive, journal)) as head):
            slot = worker.slot_state(policy(), v, history=True)
            self.assertTrue(slot["checkUnprepared"])
            self.assertEqual(slot["drain"], archive)
            caps = {**capabilities(), "discoveryWorker": False}
            facts = dict(rolloutDeclared=True, listenerReady=True, listenerUnready=False, capabilities=caps,
                         probe={"follows": True}, staticStandby=False, witness={"altSvc": fleet.ANNOUNCEMENT},
                         idleSlot=slot, guard=None)
            decision = loop.planner.plan(facts)
            self.assertIn("unprepared_installation", decision["requiredProofs"])
            self.assertIn("no_slot_sockets", decision["requiredProofs"])
            for key, value in (("uid", "drained"), ("creationTimestamp", v["active"]["updated_at"])):
                with patch.dict(meta, {key: value}):
                    self.assertEqual(worker.slot_state(policy(), v, history=True)["waiting"], "predecessor_changed")
            head.return_value = None
            self.assertEqual(worker.slot_state(policy(), v, history=True)["waiting"], "drain_receipt_missing")

    def test_isolated_rotation_uses_local_observer_without_rewriting_the_receipt(self):
        prior = {"workload": {"namespace": "test", "name": "before"},
                 "health": [{"name": "before", "type": "daemonset"},
                            {"name": "before", "type": "pod-http", "path": "/livez",
                             "port": "health", "expected": "live"}]}
        api = {"kind": "Deployment", "name": "observer", "namespace": "test", "container": "server"}
        registry = {"components": [{"id": "api", "workload": api}]}
        with patch.object(Path, "read_bytes", return_value=json.dumps(registry).encode()):
            health = worker.isolated_health(prior, "next")
        self.assertEqual(health, [{"type": "daemonset", "name": "next"},
                                  {**prior["health"][1], "name": "next",
                                   "sourceWorkload": "observer", "sourceContainer": "server"}])
        self.assertNotIn("sourceWorkload", prior["health"][1])
        self.assertEqual(prior["health"][0]["name"], "before")
        prior["workload"]["namespace"] = "other"
        with patch.object(Path, "read_bytes", return_value=json.dumps(registry).encode()):
            with self.assertRaisesRegex(ValueError, "local Deployment"):
                worker.isolated_health(prior, "next")
        prior["health"][1].update(sourceWorkload="existing", sourceContainer="observer")
        self.assertEqual(worker.isolated_health(prior, "next")[1]["sourceWorkload"], "existing")


class FleetPolicy(unittest.TestCase):
    def test_default_front_requires_deadline_capability_and_no_natural_override(self):
        fields = [{"name": "FUGUE_EDGE_FRONT_WORKER_DRAIN_GRANT_PATH", "value": "/var/run/fugue-worker-drain/grant.json"},
                  {"name": "FUGUE_EDGE_FRONT_WORKER_DRAIN_FRONT_UID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}}]
        pod = {"spec": {"containers": [{"name": "edge-front", "env": fields}]}}
        self.assertTrue(fleet.bounded(pod))
        fields.append({"name": "FUGUE_EDGE_FRONT_WORKER_DRAIN_MODE", "value": "natural"})
        self.assertFalse(fleet.bounded(pod))
        del fields[1:]
        self.assertFalse(fleet.bounded(pod))

    def test_keep_a_verified_candidate_only_in_the_group_still_draining(self):
        p = policy()
        pinned = {**version("c"), "group": "draining"}
        p["compatible"]["worker"].append(pinned)
        fleet.validate(p)
        self.assertTrue(fleet.accepts(p, "worker", version("c"), group="draining"))
        self.assertFalse(fleet.accepts(p, "worker", version("c"), group="upgrading"))
        self.assertFalse(fleet.accepts(p, "worker", version("c")))
        self.assertFalse(fleet.accepts(p, "worker", {**pinned, "digest": version()["digest"]}, group="draining"))
        self.assertTrue(fleet.accepts(p, "worker", version(), group="upgrading"))
        self.assertTrue(fleet.accepts(p, "front", version("b"), group="draining"))
        for invalid in (None, "", "all *", ["draining"]):
            pinned["group"] = invalid
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                fleet.validate(p)

    def test_former_registry_is_accepted_only_for_the_pinned_role_group_and_digest(self):
        policy_data = policy()
        old = dict(version("c"), repository="old.example.org/group/edge", group="receiver")
        policy_data["compatible"]["worker"].append(old)
        fleet.validate(policy_data)
        meta = dict(labels={fleet.GROUP: old["group"]}, annotations={"fugue.pro/oci-revision": old["revision"],
                    "fugue.pro/production-config-sha": old["revision"]})
        proc = dict(name="edge", image=old["repository"] + "@" + old["digest"])
        pod = dict(metadata=meta, spec=dict(containers=[proc]))
        with patch.object(fleet.handoff, "pin_image") as pin:
            self.assertEqual(fleet.release_of(pod, "edge", policy_data), version("c"))
            pin.assert_called_once()
            for key, other in (("name", "edge-front"), ("image", "unknown.example.org/edge@" + old["digest"]),
                               ("image", old["repository"] + "@" + version()["digest"])):
                with patch.dict(proc, {key: other}), self.assertRaises(ValueError):
                    fleet.release_of(pod, proc["name"], policy_data)
            with patch.dict(meta["labels"], {fleet.GROUP: "other"}), self.assertRaises(ValueError):
                fleet.release_of(pod, "edge", policy_data)

    def test_current_contract_and_exact_compatibility(self):
        fleet.validate(json.loads(fleet.POLICY.read_text()))
        p = fleet.validate(policy())
        self.assertTrue(fleet.accepts(p, "front", version("b")))
        self.assertFalse(fleet.accepts(p, "worker", version("b")))
        self.assertFalse(fleet.accepts(p, "front", {**version("b"), "digest": version()["digest"]}))
        self.assertTrue(fleet.accepts(p, "worker", version()))
        for bad in ({"generation": 0}, {"generation": True}, {"features": {}},
                    {"probe": {"host": "https://bad.example.org", "path": "/"}},
                    {"target": {**p["target"], "digest": "latest"}}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                fleet.validate({**p, **bad})
        p["compatible"]["worker"].append(version())
        with self.assertRaises(ValueError):
            fleet.validate(p)

    def test_recovery_and_reused_node_name(self):
        n = node()
        n["status"]["conditions"][0]["status"] = "Unknown"
        self.assertEqual(fleet.eligibility(n), "offline")
        n["status"]["conditions"][0]["status"] = "True"
        self.assertEqual(fleet.eligibility(n), "")
        n["metadata"]["annotations"] = {fleet.participation.ANNOTATION: "operator-hold"}
        self.assertEqual(fleet.eligibility(n), "held")
        n["metadata"]["uid"] = "replacement"
        self.assertNotEqual(fleet.managed_name(n), fleet.managed_name(node()))
        n = node()
        n["status"]["conditions"].append({"type": "MemoryPressure", "status": "True"})
        self.assertEqual(fleet.eligibility(n), "resource_pressure")
        n = node()
        n["spec"]["unschedulable"] = True
        self.assertEqual(fleet.eligibility(n), "not_admitted")

    def test_memory_budget_respects_existing_contract_and_live_pressure(self):
        v = view()
        self.assertEqual(ingress.listener_budget(v)[0]["limits"]["memory"], "96Mi")
        v["listener"] = None
        self.assertEqual(ingress.listener_budget(v)[0]["limits"]["memory"], "64Mi")
        v["inventory"]["status"]["allocatable"]["memory"] = "16Gi"
        self.assertEqual(ingress.listener_budget(v)[0]["limits"]["memory"], "256Mi")
        sample = {"time": loop.utc(), "availableBytes": 150 << 20}
        with patch.object(loop.ingress, "kubectl", return_value={"node": {"nodeName": v["node"], "memory": sample}}):
            self.assertEqual(loop.planner.listener_decision(loop.listener_check(policy(), v, capabilities()))[0], "memory_pressure")
            sample["availableBytes"] = 480 << 20
            self.assertTrue(loop.memory_ready(v))
            sample["time"] = "2020-01-01T00:00:00Z"
            with self.assertRaises(ValueError):
                loop.memory_ready(v)

    def test_fresh_ready_requires_worker_slot_generation_and_authority(self):
        v = view()
        ready = {"status": "ready", "group": v["group"], "node": v["node"], "generation": 3, "slot": "b",
                 "worker": version()["revision"], "image": version()["digest"], "authorities": True,
                 "valid_until": (fleet.front.now() + datetime.timedelta(seconds=60)).isoformat()}
        self.assertTrue(fleet.ready_for(ready, v, v["active"]))
        for field, value in (("authorities", False), ("slot", "a"), ("generation", 2), ("node", "peer"),
                             ("worker", version("b")["revision"]), ("valid_until", "2020-01-01T00:00:00Z")):
            self.assertFalse(fleet.ready_for({**ready, field: value}, v, v["active"]))

    def test_pinned_changes_cannot_be_activated_by_timer(self):
        p = policy()
        self.assertIsNone(loop.load_state(p, None, "schedule", "commit", "engine"))
        s = loop.load_state(p, None, "push", "commit", "engine")
        s["attempts"]["one"] = {"phase": "applying"}
        s["nodes"]["one"] = {"frontDrain": {"pin": "live"}, "witness": {"at": "stale"}}
        cm = {"metadata": {"labels": loop.LABELS}, "data": {"state.json": json.dumps(s)}}
        self.assertEqual(loop.load_state(p, cm, "schedule", "later", "engine"), s)
        self.assertIsNone(loop.load_state(p, cm, "schedule", "later", "new-engine"))
        self.assertEqual(loop.load_state(p, cm, "push", "later", "new-engine")["attempts"], s["attempts"])
        with self.assertRaises(ValueError):
            loop.load_state({**p, "generation": 1}, cm, "push", "old", "engine")
        self.assertIsNone(loop.load_state({**p, "generation": 3}, cm, "schedule", "later", "engine"))
        advanced = loop.load_state({**p, "generation": 3}, cm, "push", "later", "engine")
        self.assertEqual(advanced["attempts"], s["attempts"])
        self.assertEqual(advanced["nodes"], {"one": {"frontDrain": {"pin": "live"}}})
        s["policyDigest"] = version("b")["digest"]
        cm["data"]["state.json"] = json.dumps(s)
        with self.assertRaises(ValueError):
            loop.load_state(p, cm, "push", "later", "engine")

    def test_superseded_plan_stops_before_observation_and_execution_still_fails(self):
        env = {"FUGUE_FLEET_REF": "refs/heads/main",
               "FUGUE_FLEET_EVENT": "push", "FUGUE_FLEET_COMMIT": "commit"}
        changed = ["scripts/edge_fleet.py", str(fleet.POLICY)]
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, env), patch("deploy.native.attempt.require_attempt", return_value="commit"), patch.object(
                release, "command") as command, patch.object(release, "read_config") as read, patch.object(
                loop, "store") as write:
            for step in ("plan", "continue-plan"):
                work = Path(tmp) / step
                summary = Path(tmp) / (step + ".md")
                with patch("sys.argv", ["loop", step, str(work), "tool", "probe"]), patch.dict(
                        os.environ, {"FUGUE_FLEET_SUMMARY": str(summary)}), patch("sys.stdout", io.StringIO()):
                    command.side_effect = ["commit", "", "", "", "\n".join(changed)]
                    loop.main()
                self.assertEqual(list(work.iterdir()), [work / "superseded.json"])
                receipt = json.loads((work / "superseded.json").read_text())
                self.assertEqual(receipt["changedInputs"], changed)
                self.assertEqual(receipt["writes"], 0)
                self.assertIn(step, summary.read_text())
            read.assert_not_called()
            write.assert_not_called()
            command.side_effect = ["commit", "", "", "", "\n".join(changed)]
            with self.assertRaisesRegex(ValueError, "release plan inputs advanced before execution"):
                loop.ensure_current("tool", "execute")
            command.side_effect = ["commit", "", "", "", subprocess.CalledProcessError(128, ["git", "diff"])]
            with self.assertRaises(subprocess.CalledProcessError):
                loop.ensure_current("tool", "plan")

    def test_compare_and_swap_and_no_writes_when_stable(self):
        s = {"nodes": {1: "held"}}
        cm = {"metadata": {"resourceVersion": "1", "uid": "uid", "labels": loop.LABELS},
              "data": {"state.json": fleet.front.canonical(s)}}
        with patch.object(loop.transport, "kubectl") as write:
            self.assertIs(loop.store("system", s, cm), cm)
            write.assert_not_called()
            write.side_effect = lambda *args, body: json.loads(body)
            saved = loop.store("system", {"nodes": {}}, cm)
            self.assertEqual(saved["metadata"]["resourceVersion"], "1")
            self.assertEqual(saved["metadata"]["uid"], "uid")
            self.assertEqual(write.call_args.args[0], "replace")

    def test_listener_drain_and_active_discovery_never_trigger_restart(self):
        caps = capabilities()
        v = view()
        with patch.object(loop, "listener_status", return_value="fugue_http3_connections 2\nfugue_http3_requests_active 0\n"):
            self.assertEqual(loop.planner.listener_decision(loop.listener_check(policy(), v, caps))[0], "announcement_active")
            caps["discoveryWorker"] = False
            self.assertEqual(loop.planner.listener_decision(loop.listener_check(policy(), v, caps))[0], "quic_draining")

    @patch.object(loop, "listener_pins", return_value={"uid": "p"})
    @patch.object(loop, "listener_status", return_value="{}")
    @patch.object(loop, "ready_for", return_value=True)
    @patch.object(loop, "remaining", return_value=None)
    def test_drain_and_discovery_recovery_without_reinstall(self, drain, ready, _, pins):
        caps, p, v = capabilities(), policy(), view()
        proof = {"at": loop.utc(), "altSvc": fleet.ANNOUNCEMENT}
        with patch.object(loop, "probe_public", return_value=proof) as observe:
            row = loop.decide(p, v, caps, {}, "probe")
            self.assertEqual(row["reason"], "verified")
            self.assertEqual(loop.decide(p, v, caps, row, "probe"), row)
            observe.assert_called_once()
            caps["fixedRotation"] = False
            with patch.object(loop, "remaining", return_value={"remaining": 1}):
                self.assertEqual(loop.decide(p, v, caps, {}, "probe")["reason"], "worker_retained")
            caps["fixedRotation"] = True
            observe.return_value = {**proof, "altSvc": ""}
            row = loop.decide(p, v, caps, {}, "probe")
            self.assertEqual(row["reason"], "announcement_pending")
            observe.return_value = proof
            self.assertEqual(loop.decide(p, v, caps, row, "probe")["reason"], "verified")
            ready.return_value = False
            self.assertEqual(loop.decide(p, v, caps, {}, "probe")["reason"], "listener_not_ready")

    def test_lost_execute_response_requires_verified_history_and_live_witness(self):
        row = {"capabilities": capabilities(), "reason": "verified", "next": "observe"}
        attempt = {"phase": "applying", "target": version()}
        v = view()
        with patch.object(release, "predecessor") as evidence:
            self.assertEqual(loop.resume(policy(), v, row, attempt)["reason"], "unresolved_attempt")
            evidence.assert_not_called()
            row["witness"] = {"at": loop.utc()}
            self.assertEqual(loop.resume(policy(), v, row, attempt), row)
            self.assertEqual(attempt["phase"], "verified")
            evidence.assert_called_once()

    def test_archived_expiry_requires_new_intent_and_exact_live_processes(self):
        v = view()
        v.update(tcp={"metadata": {"uid": "front"}}, worker={"metadata": {"uid": "previous"}})
        cfg = {"expected": v["active"], "group": v["group"], "guardian": {},
               "front": {"uid": "serving"}, "probeIngress": {"uid": "probe"},
               "candidate": {"component": "component", "releaseDigest": "release", "slot": "a",
                             "source": version()["revision"], "imageDigest": version()["digest"], "bundleGeneration": "bundle"},
               "evidenceProtocol": "independent_canary_v1"}
        pins = {"workerUID": "previous", "workerProcess": "previous-process"}
        candidate = {"podUID": "candidate", "process": "next-process"}
        attempt = {"action": "handoff_worker", "phase": "blocked", "config": cfg, "commit": version()["revision"],
                   "input": loop.transport.digest(cfg), "candidate": candidate, "before": pins}
        row = {"next": "handoff_worker", "idleSlot": candidate}
        digest = version("c")["digest"]
        plan = {"source_commit": attempt["commit"], "declaration_digest": attempt["input"], "journal_digest": digest,
                "probe_protocol": cfg["evidenceProtocol"], "scope": "node_local_keep_predecessor"}
        journal = {"digest": digest, "node_uid": v["nodeUID"], "fixed_rotation": True,
                   "recipient": {"node": v["node"], "group": v["group"], "pod_uid": "front"},
                   "service_uid": "serving", "probe_service_uid": "probe", "expected": v["active"],
                   "candidate_component": "component", "release_digest": "release",
                   "candidate": worker.handoff.candidate_wire(cfg["candidate"]),
                   "predecessor_worker_uid": "previous", "predecessor_process": "previous-process",
                   "candidate_worker_uid": "candidate", "candidate_process": "next-process"}
        result = {"outcome": "expired_without_cutover", "journal_digest": digest, "activation": v["active"]}
        status = {"phase": "archived", "result": result, "journal": journal, "journal_digest": digest, "plan": plan}
        recovery = {**policy(), "rollout": {"resumeExpired": [digest]}}
        with (patch.object(worker.handoff, "ActiveCluster") as cluster,
              patch.object(worker.handoff, "worker_process", return_value="previous-process") as process,
              patch.object(loop, "before", return_value=pins), patch.dict(os.environ, FUGUE_FLEET_COMMIT=attempt["commit"])):
            cluster.return_value.exec_guardian.side_effect = lambda *args: json.dumps(status)
            self.assertEqual(loop.resume(recovery, v, row, attempt)["next"], "wait_for_policy")
            os.environ["FUGUE_FLEET_COMMIT"] = version("d")["revision"]
            self.assertEqual(loop.resume(policy(), v, row, attempt)["next"], "wait_for_policy")
            self.assertEqual(loop.resume(recovery, v, row, attempt)["priorJournal"], digest)
            with patch.dict(status, phase="claimed"):
                self.assertEqual(loop.resume(recovery, v, row, attempt)["next"], "reconcile_release_record")
            with patch.dict(result, activation={"generation": 4}), self.assertRaisesRegex(ValueError, "expired handoff"):
                loop.resume(recovery, v, row, attempt)
            with patch.dict(status, front_drain={"generation": 4}), self.assertRaisesRegex(ValueError, "expired handoff"):
                loop.resume(recovery, v, row, attempt)
            with patch.dict(row, idleSlot={**candidate, "process": "other"}), self.assertRaisesRegex(ValueError, "changed"):
                loop.resume(recovery, v, row, attempt)
            process.return_value = "restarted"
            with self.assertRaisesRegex(ValueError, "expired handoff"):
                loop.resume(recovery, v, row, attempt)
            self.assertEqual(attempt["phase"], "blocked")

    def test_fleet_preflight_failure_preserves_prior_operation_and_stops_identical_plan(self):
        key = dict(nodeUID="uid", node="edge", group="region")
        row = dict(key, next="handoff_worker", reason="worker_ready")
        prior = {"phase": "blocked", "input": "prior"}
        attempt = dict(action="handoff_worker", fingerprint=loop.fingerprint(row), config={})
        # A new inventory returns fresh facts, never the mutated decision row.
        state = {"nodes": {"uid": dict(row)}, "attempts": {"uid": prior}, "rotation": []}
        with (tempfile.TemporaryDirectory() as folder, patch.object(loop, "recheck", return_value=attempt),
              patch.object(loop.handoff, "run_independent", side_effect=ValueError("unstable qualification")),
              patch.object(loop, "store") as persist, patch.object(loop, "report")):
            args = SimpleNamespace(phase="execute", work=Path(folder))
            loop.write(args.work / "dispatch.json", {"key": key})
            with self.assertRaisesRegex(ValueError, "unstable qualification"):
                loop.apply(policy(), state, None, args)
            persist.assert_called_once()
            failed = state["attempts"]["uid"]
            self.assertEqual(failed["phase"], "prepare_blocked")
            self.assertEqual(failed["predecessor"], prior)
            self.assertEqual(loop.resume(policy(), view(), row, failed)["next"], "wait_for_changed_inputs")
            self.assertEqual(state["rotation"], [])

    def test_first_publication_timeout_needs_a_new_protocol_witness_and_full_preparation(self):
        key = dict(nodeUID="uid", node="edge", group="region")
        witness = dict(at="2026-01-01T00:00:00+00:00", host=policy()["probe"]["host"],
                       proof=version()["digest"], body="b"*64, altSvc=fleet.ANNOUNCEMENT)
        row = dict(key, next="handoff_worker", reason="worker_ready", activation=7, selection="fixed",
                   capabilities=capabilities(), witness=witness)
        state = {"nodes": {"uid": dict(row)}, "attempts": {}, "rotation": []}
        args = SimpleNamespace(phase="execute")
        attempt = dict(action="handoff_worker", fingerprint=loop.fingerprint(row), config={})
        when = datetime.datetime(2026, 1, 1, 0, 0, 3, tzinfo=datetime.timezone.utc)
        with (tempfile.TemporaryDirectory() as folder, patch.object(loop, "recheck", return_value=attempt),
              patch.object(loop.handoff, "run_independent", side_effect=loop.handoff.PublicationTimeout()),
              patch.object(loop.front, "now", return_value=when), patch.object(loop, "store") as persist,
              patch.object(loop, "report")):
            args.work = Path(folder)
            loop.write(args.work / "dispatch.json", {"key": key})
            with self.assertRaises(TimeoutError):
                loop.apply(policy(), state, None, args)
            persist.assert_called_once()
            saved = state["attempts"]["uid"]
            self.assertEqual(saved["phase"], "prepare_blocked")
            self.assertNotIn("submittedJournal", saved)
            self.assertEqual(loop.resume(policy(), view(), row, saved)["next"], "wait_for_public_witness")
            refreshed = dict(witness, at="2026-01-01T00:00:07+00:00")
            with patch.object(loop, "probe_public", return_value=refreshed) as probe:
                proof = loop.public_state(policy(), view(), state["nodes"]["uid"], row, "probe")
                probe.assert_called_once()
            next_row = dict(row, witness=proof)
            self.assertEqual(loop.resume(policy(), view(), next_row, saved), next_row)
            loop.preparation_failed(state, "uid", dict(next_row), loop.handoff.PublicationTimeout())
            blocked = state["attempts"]["uid"]
            self.assertEqual(loop.resume(policy(), view(), next_row, blocked)["next"], "wait_for_changed_inputs")

    def test_a_transport_error_cannot_rearm_an_unconfirmed_write_or_unrelated_read(self):
        row = dict(nodeUID="uid", next="handoff_worker", reason="worker_ready")
        for prior, exc in (({}, TimeoutError()), ({}, ValueError("deadline")),
                           ({"phase": "blocked"}, loop.handoff.PublicationTimeout())):
            with self.subTest(prior=prior, error=type(exc).__name__):
                state = {"attempts": {"uid": prior}}
                loop.preparation_failed(state, "uid", dict(row), exc)
                failed = state["attempts"]["uid"]
                self.assertEqual(loop.resume(policy(), view(), row, failed)["next"], "wait_for_changed_inputs")
                if prior:
                    self.assertEqual(failed["predecessor"], prior)

    def test_uncertain_fleet_cas_never_dispatches_or_writes_a_second_status(self):
        key = dict(nodeUID="uid", node="edge", group="region")
        row = dict(key, next="handoff_worker", reason="worker_ready")
        attempt = dict(action="handoff_worker", before=dict(frontUID="front"), config={})
        state = {"nodes": {"uid": row}, "attempts": {}, "rotation": []}
        journal = dict(node_uid="uid", recipient=dict(node="edge", group="region", pod_uid="front"),
                       digest=version()["digest"])
        def submit(config, path, before_claim):
            before_claim(journal)
            self.fail("claim dispatched despite lost CAS response")
        with (tempfile.TemporaryDirectory() as folder, patch.object(loop, "recheck", return_value=attempt),
              patch.object(loop.handoff, "run_independent", side_effect=submit),
              patch.object(worker, "require_handoff_identity"),
              patch.object(loop, "store", side_effect=TimeoutError("lost CAS")) as persist):
            args = SimpleNamespace(phase="execute", work=Path(folder))
            loop.write(args.work / "dispatch.json", {"key": key})
            with self.assertRaises(TimeoutError):
                loop.apply(policy(), state, None, args)
            persist.assert_called_once()
            self.assertEqual(state["attempts"]["uid"]["submittedJournal"], journal["digest"])

    def test_unsubmitted_recovery_requires_exact_failed_artifact_and_live_absence(self):
        key = dict(nodeUID="uid", node="edge", group="region")
        cfg = dict(key, namespace="system", guardian={}, candidate={"bundleGeneration": "bundle.p4.r2"})
        delivery = dict(action="handoff_worker", run="12", runAttempt="2", config=cfg,
                        input=loop.transport.digest(cfg), commit=version()["revision"])
        old = dict(delivery, phase="blocked", at="then", detail="opaque")
        evidence = dict(schema="fugue.node-worker-handoff-evidence/v2", source_commit=old["commit"],
                        declaration_digest=old["input"], evidence_protocol="independent_canary_v1",
                        guardian=worker.handoff.NO_SUBMISSION, observation="querying_submission", observation_error="opaque")
        def archive():
            out = io.BytesIO()
            with zipfile.ZipFile(out, "w") as z:
                for name, obj in (("dispatch", dict(key=key, stateUID="state", attempt=delivery)),
                                  ("result", dict(generation=2, attempts={"uid": old})),
                                  ("guardian", evidence), ("handoff", cfg)):
                    z.writestr(name + ".json", json.dumps(obj))
            return out.getvalue()
        ref = dict(declaration=old["input"], artifactID=42)
        resolve = dict(recovery=ref, state_uid="state", generation=3)
        with (patch.dict(os.environ, FUGUE_FLEET_COMMIT=version("c")["revision"]),
              patch.object(worker.handoff, "ActiveCluster") as cluster,
              patch.object(worker, "submission_reserved", return_value=False) as reserved,
              patch.object(worker, "read_failed_handoff", side_effect=lambda *_: archive()) as download):
            read = cluster.return_value.exec_guardian
            read.return_value = json.dumps(worker.handoff.NO_SUBMISSION)
            self.assertIsNone(worker.outcome({}, old))
            with patch.dict(os.environ, FUGUE_FLEET_COMMIT=old["commit"]):
                self.assertIsNone(worker.outcome({}, old, **resolve))
            # Native delivery is persisted only after a sealed journal. A
            # missing status never lets an old Actions archive reopen it.
            native = dict(old, run="native-" + "a" * 32, runAttempt="1", submittedJournal=version("c")["digest"])
            for prior in (native, dict(old, submittedJournal=version("c")["digest"]),
                          dict(old, run=native["run"], runAttempt="1")):
                with self.subTest(run=prior["run"], sealed="submittedJournal" in prior):
                    self.assertIsNone(worker.outcome({}, prior, **resolve))
            download.assert_not_called()
            self.assertEqual(worker.outcome({}, old, **resolve), "unsubmitted")
            for change in (dict(qualification={}), dict(submitted_journal_digest=version()["digest"]),
                           dict(guardian={"phase": "reserved"}), dict(source_commit="foreign")):
                with self.subTest(change=change), patch.dict(evidence, change), self.assertRaises(ValueError):
                    worker.outcome({}, old, **resolve)
            for change in (dict(generation=2), dict(state_uid="changed")):
                with self.subTest(change=change), self.assertRaises(ValueError):
                    worker.outcome({}, old, **{**resolve, **change})
            read.return_value = json.dumps({"phase": "reserved"})
            self.assertIsNone(worker.outcome({}, old, **resolve))
            read.return_value = json.dumps(worker.handoff.NO_SUBMISSION)
            reserved.return_value = True
            with self.assertRaisesRegex(ValueError, "reservation"):
                worker.outcome({}, old, **resolve)

    def test_guardian_submission_key_is_scoped_to_group_and_commit(self):
        with patch.object(release, "read_config", side_effect=[{"immutable": True}, None, None]) as read:
            self.assertTrue(worker.submission_reserved("ns", "region", version()["revision"]))
            self.assertFalse(worker.submission_reserved("ns", "elsewhere", version()["revision"]))
            self.assertFalse(worker.submission_reserved("ns", "region", version("b")["revision"]))
        self.assertEqual(read.call_args_list[0].args[1], "fugue-node-worker-submit-ce46ea6ad965e5b6ab5e2b793907afe4")
        self.assertEqual(len({c.args[1] for c in read.call_args_list}), 3)

    def test_post_dispatch_timeout_reobserves_both_protocols_on_a_fresh_selection(self):
        first, second = view(), {**view(), "address": "192.0.2.9"}
        caps = capabilities()
        stale = json.dumps({"proof": "old", "body": "stale", "altSvc": ""})
        fresh = json.dumps({"proof": "new", "body": "hash", "altSvc": ""})
        deadline = subprocess.CalledProcessError(75, ["probe", "h3"])

        def observe(p, v, current_caps, previous, probe):
            self.assertEqual(previous, {})
            return {"witness": loop.probe_public(p, v, probe)}

        with (patch.object(loop, "current", side_effect=[(first, caps), (second, caps)]),
              patch.object(loop, "decide", side_effect=observe),
              patch.object(release, "command", side_effect=[stale, deadline, fresh, fresh]) as read):
            actual, row = loop.observe_dispatch(policy(), {}, "handoff_worker", "probe")
        self.assertIs(actual, second)
        self.assertEqual(row["witness"]["proof"], "new")
        self.assertEqual([(c.args[0][1], c.args[0][-1]) for c in read.call_args_list],
                         [(v["address"], protocol) for v in (first, second) for protocol in ("h2", "h3")])

    def test_post_dispatch_recheck_is_bounded_and_never_reissues_the_write(self):
        key = dict(nodeUID="uid", node="edge", group="region")
        row = dict(key, next="release_worker", reason="worker_ready")
        for error, reads in ((release.PublicProbeDeadline(), 2), (ValueError("wrong listener"), 1),
                             (subprocess.CalledProcessError(75, ["unrelated"]), 1)):
            state = {"nodes": {"uid": dict(row)}, "attempts": {}, "rotation": []}
            with (self.subTest(error=error), tempfile.TemporaryDirectory() as folder,
                  patch.object(loop, "recheck", return_value={"action": row["next"]}),
                  patch.object(loop, "dispatch") as write, patch.object(loop, "store"), patch.object(loop, "report"),
                  patch.object(loop, "current", return_value=(view(), capabilities())),
                  patch.object(loop, "decide", side_effect=error) as observe):
                args = SimpleNamespace(phase="execute", work=Path(folder), probe="probe")
                loop.write(args.work / "dispatch.json", {"key": key})
                with self.assertRaises(type(error)):
                    loop.apply(policy(), state, None, args)
                self.assertEqual(observe.call_count, reads)
                write.assert_called_once()
                self.assertEqual(state["attempts"]["uid"]["phase"], "blocked")

    def test_stale_or_inconsistent_public_read_cannot_confirm_dispatch(self):
        h2 = {"proof": "one", "body": "hash", "altSvc": fleet.ANNOUNCEMENT}
        h3 = {**h2, "altSvc": ""}
        with patch.object(release, "command") as command:
            for key, value in (("proof", "peer"), ("body", "error"), ("altSvc", fleet.ANNOUNCEMENT)):
                command.side_effect = [json.dumps(h2), json.dumps({**h3, key: value})]
                with self.assertRaises(ValueError):
                    loop.probe_public(policy(), view(), "probe")

    def test_compiled_release_changes_with_node_guard_or_predecessor(self):
        v, p = view(), policy()
        workload = {"container": "http3"}
        def declare(guard, previous=None, prior=None):
            return release.component_files(p, v, "edge-client-http3-test", workload, [], {"items": []}, guard, previous, prior)
        with patch.dict(os.environ, FUGUE_FLEET_COMMIT="a" * 40):
            _, d, files = declare({"node": "a"})
            self.assertEqual(d, declare({"node": "a"})[1])
            self.assertNotEqual(d, declare({"node": "b"})[1])
            self.assertEqual(files["guard.json"], files["ingress.json"])
            self.assertFalse(json.loads(files["intent.json"])["expectedPreviousPresent"])
            _, successor, files = declare({"node": "a"}, {"intentGeneration": 5, "artifact": {"repository": "old.example.org/global/edge"}}, version("b"))
            self.assertNotEqual(successor, d)
            self.assertEqual(json.loads(files["intent.json"])["expectedPreviousRepository"], "old.example.org/global/edge")
            self.assertEqual(json.loads(files["intent.json"])["generation"], 6)
            self.assertEqual(json.loads(files["intent.json"])["expectedPreviousImageDigest"], version("b")["digest"])
            self.assertEqual(next(iter(json.loads(files["components.json"])["components"]))["manifestPath"],
                             str(successor / "resources.json"))

    def test_compiled_release_orders_resources_before_hashing(self):
        service = {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": "front", "namespace": "test"}}
        policy_a = {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                    "metadata": {"name": "a", "namespace": "test"}}
        policy_b = {**policy_a, "metadata": {"name": "b", "namespace": "test"}}
        ordered = [policy_a, policy_b, service]

        def compile_front(items):
            return release.component_files(policy(), view(), "edge-client-test", {"container": "edge-front"},
                                           [], {"items": items}, {}, {"intentGeneration": 7, "artifact": {"repository": policy()["target"]["repository"]}}, version("b"))

        with patch.dict(os.environ, FUGUE_FLEET_COMMIT="a" * 40):
            _, directory, files = compile_front([service, policy_b, policy_a])
            self.assertEqual(json.loads(files["resources.json"])["items"], ordered)
            self.assertEqual(directory, compile_front(ordered)[1])
            _, duplicate, repeated = compile_front([service, policy_a, policy_a])
            self.assertNotEqual(directory, duplicate)
            self.assertEqual(json.loads(repeated["resources.json"])["items"], [policy_a, policy_a, service])

    def test_persist_never_overwrites_a_changed_declaration(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path.cwd()
            os.chdir(temp)
            self.addCleanup(os.chdir, root)
            d = release.ROOT / ("a" * 64)
            release.persist(d, {"guard.json": b"first"})
            with self.assertRaises(ValueError):
                release.persist(d, {"guard.json": b"second"})
            self.assertEqual((d / "guard.json").read_bytes(), b"first")
            os.chdir(root)



class FrontRetirement(unittest.TestCase):
    def setUp(self):
        self.cutover = datetime.datetime(2030, 1, 1, tzinfo=datetime.timezone.utc)
        clock = patch.object(fleet.front, "now", return_value=self.cutover)
        self.now = clock.start()
        self.addCleanup(clock.stop)
        self.policy = {**policy(), "rollout": {"frontDrainSeconds": 600,
                                              "routes": [{"host": "one.example.org", "path": "/"},
                                                         {"host": "two.example.org", "path": "/"}]}}
        self.scope = {"node": "one", "namespace": "system", "group": "group", "address": "192.0.2.1",
                      "oldUID": "old-uid", "daemonSet": "idle", "daemonSetUID": "owner",
                      "frontUID": "selected-uid"}
        self.pod = {"metadata": {"name": "old", "namespace": "system", "uid": "old-uid", "resourceVersion": "42",
                                 "ownerReferences": [{"controller": True, "kind": "DaemonSet", "name": "idle", "uid": "owner"}]}}
        self.drain = {"scope": self.scope, "start": self.cutover.isoformat(), "sessionsAtStart": 2,
                      "deadline": (self.cutover + datetime.timedelta(seconds=600)).isoformat()}
        self.conn = {"id": "opaque", "started_at": self.cutover.isoformat(), "elapsed_ms": 600000}

    def test_retirement_is_optional_and_cannot_reduce_the_grace_period(self):
        actor = {"deployment": "guardian", "proberDeployment": "probe",
                 "source": version()["revision"], "imageDigest": version()["digest"]}
        p = self.policy
        p["rollout"]["guardian"] = actor
        fleet.validate(p)
        for bad in (0, 1, 599, -1, True, "600", 600.0):
            with self.subTest(seconds=bad), self.assertRaisesRegex(ValueError, "ten-minute"):
                fleet.validate({**p, "rollout": {**p["rollout"], "frontDrainSeconds": bad}})
        p["rollout"]["resumeExpired"] = [version()["digest"]]
        fleet.validate(p)
        for bad in ([], ["partial"], [version()["digest"]] * 2, [None]):
            with self.subTest(journals=bad), self.assertRaisesRegex(ValueError, "unique expired"):
                fleet.validate({**p, "rollout": {**p["rollout"], "resumeExpired": bad}})
        del p["rollout"]["frontDrainSeconds"]
        fleet.validate(p)

    def test_durable_deadline_survives_sampling_but_does_not_transfer_to_another_process(self):
        retire = loop.retirement
        v = {**view(), "services": []}
        process = {"containerID": "old"}
        with (patch.object(retire.parking, "Cluster"), patch.object(loop.fronts, "isolation_guard", return_value=self.scope),
              patch.object(retire.standby, "validate", return_value=self.scope), patch.object(loop.fronts, "probe_service"),
              patch.object(fleet.front, "process_identity", return_value=process),
              patch.object(retire, "route_check") as routes, patch.object(retire, "snapshot") as check):
            first, due = retire.observe(self.policy, v, self.pod, None, {"worker": "a"}, 2)
            self.assertFalse(due)
            self.assertEqual(first["deadline"], self.drain["deadline"])
            for seconds in (599, 600, 7200):
                self.now.return_value = self.cutover + datetime.timedelta(seconds=seconds)
                saved, due = retire.observe(self.policy, v, self.pod, json.loads(json.dumps(first)), {"worker": "a"}, 1)
                self.assertEqual(saved, first)
                self.assertEqual(due, seconds >= 600)
            with self.assertRaisesRegex(ValueError, "deadline"):
                retire.observe(self.policy, v, self.pod, {**first, "deadline": first["start"]}, {"worker": "a"}, 1)
            self.assertEqual((check.call_count, routes.call_count), (1, 1))
            process["containerID"] = "replacement"
            fresh, due = retire.observe(self.policy, v, self.pod, first, {"worker": "a"}, 1)
            self.assertFalse(due)
            self.assertNotEqual(fresh["pin"], first["pin"])
            routes.side_effect = ValueError("successor changed")
            with self.assertRaisesRegex(ValueError, "successor"):
                retire.observe(self.policy, v, self.pod, fresh, {"worker": "b"}, 1)

    def test_front_and_kernel_must_agree_on_exclusively_old_connections(self):
        retire = loop.retirement
        later = (self.cutover + datetime.timedelta(seconds=1)).isoformat()
        def kernel_inventory(count):
            listeners = "sl local_address rem_address st\n0: 00000000:0050 00000000:0000 0A\n" \
                        "sl local_address rem_address st\n0: 00000000:01BB 00000000:0000 0A\n"
            return listeners + "".join(f"{n}: 00000000:01BB 0100007F:0001 01\n" for n in range(1, count + 1))

        with (patch.object(retire.front, "read_text", return_value=kernel_inventory(1)) as kernel,
              patch.object(retire.front, "read", return_value={"count": 1, "active": [self.conn]}) as read):
            saved = retire.remaining(view(), self.pod, self.drain)
            self.assertEqual(saved["count"], 1)
            self.assertNotIn("opaque", str(saved))
            for count, active in ((0, []), (1, []), (1, [dict(self.conn, elapsed_ms=599999)]),
                                  (1, [dict(self.conn, started_at=later)]), (2, [self.conn, self.conn]),
                                  (3, [dict(self.conn, id=str(i)) for i in range(3)])):
                kernel.return_value = kernel_inventory(count)
                read.return_value = {"count": count, "active": active}
                with self.subTest(count=count, active=active), self.assertRaises(ValueError):
                    retire.remaining(view(), self.pod, self.drain)

    def test_eviction_is_versioned_and_respects_pod_termination_and_refusal(self):
        retire = loop.retirement
        request = retire.eviction(self.pod)
        self.assertEqual(request["deleteOptions"], {"preconditions": {"uid": "old-uid", "resourceVersion": "42"}})
        with patch.object(retire.transport, "kubectl", return_value={"status": "Success"}) as call:
            retire.submit(request, preview=True)
            self.assertTrue(call.call_args.args[2].endswith("/eviction?dryRun=All"))
            call.return_value = {"status": "Failure"}
            with self.assertRaisesRegex(ValueError, "not accepted"):
                retire.submit(request, preview=False)
            self.assertEqual(call.call_args.args[2], "/api/v1/namespaces/system/pods/old/eviction")
            self.assertEqual(call.call_count, 2)
        self.pod["metadata"]["deletionTimestamp"] = self.cutover.isoformat()
        with self.assertRaisesRegex(ValueError, "unfenced"):
            retire.eviction(self.pod)

    def test_lost_response_requires_a_different_idle_pod_of_the_same_verified_release(self):
        retire = loop.retirement
        scope = {**self.scope, "serving": {"uid": "public"}, "probe": {"uid": "probe"}}
        cfg = {"drain": {**self.drain, "scope": scope}, "component": "edge-client-front-old", "version": version()}
        v = {**view(), "serving": scope["serving"], "services": [], "local": [self.pod]}
        attempt = {"action": retire.ACTION, "phase": "applying", "config": cfg}
        row = {"next": "release_front"}
        self.assertEqual(loop.resume(self.policy, v, row, attempt)["next"], "reconcile_release_record")
        pod = {"metadata": {**self.pod["metadata"], "uid": "new-uid", "labels": {fleet.COMPONENT: cfg["component"]}}}
        v["local"] = [pod]
        with (patch.object(retire.fronts, "standby_front", return_value=pod),
              patch.object(retire.fronts, "ready", return_value=True),
              patch.object(retire.fronts, "service_id", side_effect=lambda x: x),
              patch.object(retire.fronts, "probe_service", return_value=scope["probe"]),
              patch.object(retire, "release_of", return_value=version("b")) as image,
              patch.object(retire.release, "predecessor") as predecessor, patch.object(retire, "route_check"),
              patch.object(retire, "snapshot") as snapshot, patch.object(retire.fronts, "sessions", return_value=0),
              patch.object(retire, "submit") as submit):
            self.assertFalse(retire.observed(self.policy, v, cfg))
            predecessor.assert_not_called()
            image.return_value = version()
            self.assertEqual(loop.resume(self.policy, v, row, attempt), row)
            self.assertEqual(attempt["phase"], "verified")
            self.assertEqual(snapshot.call_args.args[2]["oldUID"], "new-uid")
            submit.assert_not_called()

    def test_execution_refuses_changed_subject_and_unhealthy_successor_and_releases_leases(self):
        retire = loop.retirement
        self.now.return_value = self.cutover + datetime.timedelta(seconds=600)
        request = retire.eviction(self.pod)
        proc = {"containerID": "same", "ready": True}
        cfg = {"drain": self.drain, "request": request, "component": "edge-client-front-old", "process": proc,
               "node": fleet.node_key(node()), "worker": "member"}
        digest = loop.transport.digest
        before = {"frontProcess": digest(proc), "activation": digest({"generation": 7}),
                  "workerUID": "uid-one", "workerProcess": "running"}
        with (patch.object(retire.parking, "Cluster") as client, patch.object(retire, "route_check") as route,
              patch.object(retire.standby, "snapshot", return_value=(self.pod, {})),
              patch.object(retire.handoff, "process", return_value=proc),
              patch.object(retire.handoff, "worker_process", return_value="running") as worker,
              patch.object(retire.front, "state", return_value={"generation": 7}) as activation,
              patch.object(retire.front, "process_identity", return_value=proc),
              patch.object(retire, "remaining", return_value={"count": 1}), patch.object(retire, "submit") as submit,
              patch.object(retire.release, "command")):
            client.return_value.lock.side_effect = lambda name, *_: name
            client.return_value.get.return_value = node()
            route.side_effect = ValueError("TLS failed")
            with self.assertRaisesRegex(ValueError, "TLS failed"):
                retire.execute(self.policy, cfg, before)
            self.assertEqual(client.return_value.unlock.call_count, 2)
            route.side_effect = None
            for key, value in (("uid", "other"), ("resourceVersion", "43")):
                with patch.dict(self.pod["metadata"], {key: value}), self.assertRaisesRegex(ValueError, "authority"):
                    retire.execute(self.policy, cfg, before)
            activation.return_value = {"generation": 8}
            with self.assertRaisesRegex(ValueError, "authority"):
                retire.execute(self.policy, cfg, before)
            submit.assert_not_called()
            activation.return_value = {"generation": 7}
            worker.return_value = "changed"
            with self.assertRaisesRegex(ValueError, "serving Worker"):
                retire.execute(self.policy, cfg, before)
            submit.assert_not_called()
            worker.return_value = "running"
            self.assertEqual(retire.execute(self.policy, cfg, before)["count"], 1)
            submit.assert_called_once_with(request, preview=False)
            self.assertEqual(client.return_value.unlock.call_count, 12)


class FleetTransitions(unittest.TestCase):
    def test_http_bootstrap_upgrades_only_the_front_and_follows_the_new_selection(self):
        caps = {**capabilities(), "http01Forwarding": False}
        facts = {"capabilities": caps, "rolloutDeclared": True, "guard": None, "listenerUnready": False,
                 "listenerReady": True, "probe": {"follows": True}, "staticStandby": False, "sessions": 0,
                 "standby": {"compatible": False, "ready": True}, "idleSlot": {"present": True},
                 "witness": {"altSvc": fleet.ANNOUNCEMENT}}
        self.assertEqual(loop.planner.plan(facts)["next"], "release_front")
        facts["standby"]["compatible"] = True
        facts["admission"] = {"installed": "candidate"}
        self.assertEqual(loop.planner.plan(facts)["next"], "wait_for_issuer_rotation")
        facts["admission"] = None
        self.assertEqual(loop.planner.plan(facts)["next"], "select_front")
        caps["http01Forwarding"] = True
        facts["probe"]["follows"] = False
        self.assertEqual(loop.planner.plan(facts)["next"], "follow_probe")
        facts["probe"]["follows"] = True
        facts["observedFeatures"] = fleet.observed_features(view(), caps, facts["witness"])
        self.assertEqual(loop.planner.plan(facts)["reason"], "verified")

    def test_front_bootstrap_can_advance_only_with_a_verified_fixed_rotation(self):
        v = view()
        v["tcp"] = {"metadata": {"name": "selected"}}
        transport = {"schema": fleet.FIXED, "node": v["node"], "group": v["group"]}
        v["binding"] = json.dumps({**transport, "bootstrap": v["active"]})
        initial = {"edge_group_id": v["group"], "generation": 2}
        env = {"FUGUE_HTTP3_WORKER_TRANSPORT": json.dumps({**transport, "bootstrap": initial}),
               "FUGUE_HTTP3_ACTIVATION": json.dumps(initial)}
        with patch.object(loop.handoff, "ActiveCluster") as actor:
            native = actor.return_value.native
            native.return_value = v["active"]
            self.assertTrue(fleet.follows_rotation(v, env))
            native.assert_called_once_with(v["tcp"], "--worker-fixed-rotation")
            for change in ({"node": "peer"}, {"group": "other"}, {"schema": "unknown"}):
                self.assertFalse(fleet.follows_rotation(v, {**env, "FUGUE_HTTP3_WORKER_TRANSPORT":
                                                           json.dumps({**transport, **change})}))
            for generation in (3, 4):
                self.assertFalse(fleet.follows_rotation(v, {**env, "FUGUE_HTTP3_ACTIVATION":
                                                           json.dumps({**initial, "generation": generation})}))
            native.return_value = initial
            self.assertFalse(fleet.follows_rotation(v, env))

    def test_redirect_only_or_foreign_standby_cannot_take_http(self):
        v = view()
        v["binding"] = json.dumps({"schema": fleet.FIXED, "node": v["node"], "group": v["group"]})
        server = {"name": "edge-front"}
        pod = {"spec": {"containers": [server]}, "status": {}, "metadata": {"uid": "candidate"}}
        fields = {"FUGUE_EDGE_FRONT_WORKER_TRANSPORT": v["binding"], "FUGUE_EDGE_FRONT_HTTP_LISTEN_ADDR": ":80",
                  "FUGUE_EDGE_FRONT_WORKER_DRAIN_GRANT_PATH": "/var/run/fugue-worker-drain/grant.json",
                  "FUGUE_EDGE_FRONT_WORKER_DRAIN_FRONT_UID": "candidate", "FUGUE_EDGE_FRONT_HTTP_MODE": "tcp"}
        with patch.object(loop.fronts, "release_of", return_value=version()), patch.object(loop.handoff, "obj_uid"):
            for key, value in (("FUGUE_EDGE_FRONT_HTTP_MODE", "redirect"), ("FUGUE_EDGE_FRONT_PROXY_PROTOCOL", "false"),
                               ("FUGUE_EDGE_FRONT_WORKER_TRANSPORT", json.dumps({"schema": fleet.FIXED, "node": "peer"}))):
                with self.subTest(key=key):
                    server["env"] = []
                    loop.fronts.set_env(server, fields)
                    self.assertTrue(loop.fronts.candidate(policy(), v, pod)["compatible"])
                    loop.fronts.set_env(server, {key: value})
                    self.assertFalse(loop.fronts.candidate(policy(), v, pod)["compatible"])

    def test_unknown_challenge_and_ordinary_redirect_are_both_checked_without_following(self):
        import http.client
        import http.server
        import threading
        host = "new.example.test"
        requests = []
        class Handler(http.server.BaseHTTPRequestHandler):
            challenge = 404
            def do_GET(self):
                requests.append((self.headers["Host"], self.path))
                if self.path.startswith("/.well-known/acme-challenge/"):
                    self.send_response(self.challenge)
                else:
                    self.send_response(308)
                    self.send_header("Location", "https://" + self.headers["Host"] + self.path)
                self.end_headers()
            def log_message(self, *_):
                pass
        with http.server.HTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            dial = http.client.HTTPConnection
            try:
                with patch.object(http.client, "HTTPConnection", side_effect=lambda address, port, timeout:
                                  dial(address, server.server_port, timeout=timeout)):
                    loop.fronts.verify_http("127.0.0.1", host)
                    self.assertEqual([r[0] for r in requests], [host, host])
                    self.assertIn("/.well-known/acme-challenge/", requests[0][1])
                    self.assertIn("/?http-check=", requests[1][1])
                    for status in (308, 503, 200):
                        Handler.challenge = status
                        with self.assertRaisesRegex(ValueError, "expected 404"):
                            loop.fronts.verify_http("127.0.0.1", host)
            finally:
                server.shutdown()
                thread.join()

    def test_front_requires_edge_independently_of_dns_and_preserves_hostname(self):
        spec = {"nodeSelector": {"kubernetes.io/hostname": "node"}}
        for _ in range(2):
            loop.fronts.require_edge_placement(spec, "node")
            self.assertEqual(spec["nodeSelector"], {"kubernetes.io/hostname": "node"})
            rule = spec["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
            self.assertEqual(rule["nodeSelectorTerms"], [{"matchExpressions": [
                {"key": "fugue.io/role.edge", "operator": "In", "values": ["true"]}]}])
        with self.assertRaisesRegex(ValueError, "enrolled node"):
            loop.fronts.require_edge_placement(spec, "other")
        rule["nodeSelectorTerms"][0]["matchExpressions"][0]["key"] = "fugue.io/role.dns"
        with self.assertRaisesRegex(ValueError, "constraint"):
            loop.fronts.require_edge_placement(spec, "node")

    def test_standby_health_checks_are_independent_of_old_worker_authority(self):
        server = {"name": "edge-front", "readinessProbe": {"httpGet": {"path": "/readyz", "port": "health"}}}
        pod = {"spec": {"containers": [server]}}
        for field in ("startupProbe", "livenessProbe"):
            server[field] = {"httpGet": {"path": "/healthz", "port": "health"}, "failureThreshold": 6}
        self.assertFalse(loop.fronts.process_probes(pod))
        for _ in range(2):
            loop.fronts.separate_liveness(server)
            self.assertTrue(loop.fronts.process_probes(pod))
            self.assertEqual(server["readinessProbe"]["httpGet"]["path"], "/readyz")
            self.assertEqual(server["livenessProbe"]["failureThreshold"], 6)
        server["livenessProbe"]["httpGet"]["port"] = "other"
        self.assertFalse(loop.fronts.process_probes(pod))
        with self.assertRaisesRegex(ValueError, "process probe"):
            loop.fronts.separate_liveness(server)

    def test_static_standby_is_drained_before_rotation_and_repaired_after_cutover(self):
        v = view()
        p = {**policy(), "rollout": {}}
        binding = {"name": "FUGUE_EDGE_FRONT_WORKER_TRANSPORT", "value": '{"schema":"fugue.worker-transport-fixed/v1"}'}
        pod = {"metadata": {"name": "old"}, "status": {},
               "spec": {"containers": [{"name": "edge-front", "env": [binding]}]}}
        ready = {"ready": True, "compatible": False}
        inventory = "sl local_address rem_address st\n0: 00000000:0050 00000000:0000 0A\n" \
                    "sl local_address rem_address st\n0: 00000000:01BB 00000000:0000 0A\n"
        with (patch.object(loop, "status", return_value={}), patch.object(loop, "listener_status", return_value="{}"),
              patch.object(loop, "ready_for", return_value=True), patch.object(loop, "remaining", return_value=None) as guard,
              patch.object(loop, "public_state", return_value={"altSvc": fleet.ANNOUNCEMENT}),
              patch.object(loop.fronts, "probe_state", return_value={"follows": True}),
              patch.object(loop.fronts, "standby_front", return_value=pod),
              patch.object(loop.fronts, "candidate", return_value=ready),
              patch.object(loop.workers, "slot_state", return_value={"slot": "b", "present": True, "compatible": True}),
              patch.object(loop.workers, "natural", return_value=False),
              patch.object(loop.paths, "missing", return_value=None),
              patch.object(loop.front, "read_text") as read):
            caps = {**capabilities(), "discoveryWorker": False}
            read.return_value = inventory + "1: 00000000:01BB 0100007F:0001 01\n"
            row = loop.decide(p, v, caps, {}, None)
            self.assertEqual((row["next"], row["sessions"]), ("wait_for_front_idle", 1))
            read.return_value = "sl local_address rem_address st"
            with self.assertRaisesRegex(ValueError, "complete TCP"):
                loop.decide(p, v, caps, {}, None)
            read.return_value = inventory
            self.assertEqual(loop.decide(p, v, caps, {}, None)["next"], "release_front")
            ready["ready"] = False
            self.assertEqual(loop.decide(p, v, capabilities(), {}, None)["next"], "release_front")
            guard.return_value = {"completed": True}
            self.assertEqual(loop.decide(p, v, capabilities(), {}, None)["next"], "wait_for_guardian_archive")
            guard.return_value = None
            binding["value"] = json.dumps({"schema": fleet.FIXED})
            read.reset_mock()
            self.assertEqual(loop.decide(p, v, caps, {}, None)["next"], "handoff_worker")
            read.assert_called_once()
            with patch.object(loop.private_access, "receiver_window") as window:
                for state in ("gateway_sender_not_withdrawn", "gateway_sender_cache_live",
                              "gateway_sender_draining", "gateway_selection_pending"):
                    window.return_value = {"state": state}
                    row = loop.decide(p, v, caps, {}, None)
                    self.assertEqual((row["reason"], row["next"]), (state, "wait_for_gateway"))
                    self.assertEqual(loop.planner.plan(row)["next"], "wait_for_gateway")
                    self.assertNotIn(row["next"], loop.planner.ACTIONS)
                window.return_value = {"state": "drained"}
                self.assertEqual(loop.decide(p, v, caps, {}, None)["next"], "handoff_worker")
            read.return_value = inventory + "1: 00000000:01BB 0100007F:0001 01\n"
            self.assertEqual(loop.decide(p, v, caps, {}, None)["next"], "wait_for_front_idle")
            read.reset_mock()
            self.assertEqual(loop.decide(p, v, capabilities(), {}, None)["next"], "observe")
            read.assert_not_called()

    def test_standby_preserves_existing_node_constraint_and_rejects_rule_drift(self):
        narrow = {"matchLabels": {"component": "ingress", fleet.NODE: "node-a"}}
        ds = {"metadata": {"name": "ingress", "namespace": "system"}, "spec": {"selector": narrow}}
        meta = {"namespace": "system", "name": "ingress-asn-observation", "uid": "policy"}
        live = {"kind": "NetworkPolicy", "metadata": meta, "spec": {"podSelector": narrow, "policyTypes": ["Ingress"]}}
        wide = {"matchLabels": {"component": "ingress"}}
        previous = {**live, "spec": {"podSelector": wide, "policyTypes": ["Ingress"]}}
        manifest = {"items": [previous]}
        loop.fronts.retain_diagnostic_selector(ds, manifest, [live], "node-a")
        self.assertEqual(previous["spec"], live["spec"])
        for change in ({"policyTypes": ["Egress"]}, {"podSelector": wide}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                loop.fronts.retain_diagnostic_selector(ds, manifest, [{**live, "spec": {**live["spec"], **change}}], "node-a")

    def test_drain_protects_both_selectors_and_worker_even_with_a_ready_standby(self):
        caps = {**capabilities(), "fixedRotation": False, "followsActivation": False, "discoveryWorker": False}
        guard = {"natural": True, "remaining": 1, "completed": False}
        probe = {"follows": True}
        slot = {"present": True, "compatible": False}
        standby = {"ready": True, "compatible": True}
        for count, completed in ((1, False), (0, False), (0, True)):
            guard.update(remaining=count, completed=completed)
            for follows in (True, False):
                probe["follows"] = follows
                self.assertEqual(loop.planner.transport_action(caps, probe, standby, slot, guard)[1],
                                 "wait_for_guardian_archive")
        probe["follows"] = True
        self.assertEqual(loop.planner.transport_action(caps, probe, standby, slot, None)[1], "check_worker_history")
        slot["drain"] = {"journalDigest": "exact"}
        self.assertEqual(loop.planner.transport_action(caps, probe, standby, slot, None)[1], "release_worker")
        slot["compatible"] = True
        self.assertEqual(loop.planner.transport_action(caps, probe, standby, slot, None)[1], "select_front")
        caps["fixedRotation"] = True
        self.assertEqual(loop.planner.transport_action(caps, {"follows": False}, None, slot, None)[1], "follow_probe")
        self.assertEqual(loop.planner.transport_action(caps, probe, None, slot, None)[1], "release_listener")
        caps["followsActivation"] = True
        self.assertEqual(loop.planner.transport_action(caps, probe, None, slot, None)[1], "handoff_worker")

    def test_selector_waits_for_the_exact_diagnostic_image_before_preparation(self):
        v = {**view(), "tcp": {"spec": {"containers": [{"name": "edge-front"}]}}}
        newer = "registry.example.org/edge@sha256:" + "1" * 64
        pending = {"name": "standby", "image": "registry.example.org/edge@sha256:" + "2" * 64}
        pod = {"spec": {"containers": [{"name": "edge-front", "image": newer},
                                      {"name": "diagnostic-renewer", "image": "helper"}],
                        "volumes": [{"name": "passive-asn-trust", "configMap": {"name": "trust"}}]}}
        self.assertIsNone(loop.fronts.pending_admission(v["tcp"]))
        for action in ("select_front", "follow_probe"):
            follows = action == "select_front"
            caps = {**capabilities(), "fixedRotation": not follows, "discoveryWorker": False}
            if not follows:
                v["tcp"] = pod
            with (self.subTest(action=action), patch.object(loop, "status", return_value={}),
                  patch.object(loop, "listener_status", return_value="{}"), patch.object(loop, "ready_for", return_value=True),
                  patch.object(loop, "public_state", return_value={"altSvc": ""}), patch.object(loop, "remaining", return_value=None),
                  patch.object(loop.fronts, "probe_state", return_value={"follows": follows}),
                  patch.object(loop.fronts, "standby_front", return_value=pod),
                  patch.object(loop.fronts, "candidate", return_value={"ready": True, "compatible": True}),
                  patch.object(loop.workers, "slot_state", return_value={"present": True, "compatible": True}),
                  patch.object(loop.fronts.enrollment, "candidate_binding", return_value=(pending, {}, "helper")),
                  patch.object(loop.fronts.enrollment, "released_image", return_value=pending["image"]) as released):
                row = loop.decide({"rollout": {}}, v, caps, {}, None)
                self.assertEqual(row["reason"], "diagnostic_image_pending")
                self.assertNotIn(row["next"], loop.ACTIONS)
                self.assertEqual(row["admission"]["installed"], newer)
                released.assert_not_called()
                with patch.dict(pending, image=newer):
                    waiting = loop.decide({"rollout": {}}, v, caps, {}, None)
                    self.assertEqual(waiting["next"], "wait_for_issuer_rotation")
                    self.assertEqual(waiting["admission"]["released"], released.return_value)
                    released.return_value = newer
                    self.assertEqual(loop.decide({"rollout": {}}, v, caps, {}, None)["next"], action)
                    released.side_effect = loop.fronts.enrollment.ProvisionError("identity changed")
                    with self.assertRaisesRegex(ValueError, "identity changed"):
                        loop.decide({"rollout": {}}, v, caps, {}, None)

    def test_vacant_slot_requires_the_specific_retained_overlap_and_drain_receipts(self):
        caps = {**capabilities(), "fixedRotation": False, "discoveryWorker": False}
        slot = {"present": False, "compatible": False}
        def action():
            return loop.planner.transport_action(caps, {"follows": True}, None, slot, None)[1]
        self.assertEqual(action(), "check_worker_topology")
        slot["overlap"] = "prior"
        self.assertEqual(action(), "check_worker_history")
        slot["drain"] = {"journalDigest": "exact"}
        self.assertEqual(action(), "release_worker")

    def test_held_node_never_enters_a_release_even_after_an_unknown_write(self):
        n = node()
        n["metadata"]["annotations"] = {loop.participation.ANNOTATION: "maintenance"}
        with patch.object(loop, "view_of") as observe, patch.object(loop, "release_observed") as resolve:
            row, v = loop.inspect(policy(), n, [], [], {}, None)
            self.assertEqual(loop.resume(policy(), v, row, {"phase": "applying"})["reason"], "held")
            observe.assert_not_called()
            resolve.assert_not_called()

    def test_newer_unlisted_listener_waits_for_activation_without_a_downgrade(self):
        v = view()
        v["versions"]["http3"] = version("c")
        with patch.object(release, "command", return_value=version()["revision"]), patch.object(loop, "listener_status") as wait:
            self.assertEqual(loop.planner.listener_decision(loop.listener_check(policy(), v, capabilities()))[1], "await_policy")
            wait.assert_not_called()
        with patch.object(release, "command", return_value="unrelated"), self.assertRaises(ValueError):
            release.require_upgrade(policy(), version("c"))
        with self.assertRaises(ValueError):
            release.require_upgrade(policy(), dict(version(), digest=version("c")["digest"]))

    def test_stale_worker_checkout_cannot_publish_a_plan_or_consume_a_turn(self):
        from types import SimpleNamespace
        target = node("a")
        row = {**fleet.node_key(target), "next": "release_worker", "reason": "worker_outdated"}
        state = {"nodes": {}, "commit": "engine", "attempts": {}, "rotation": []}
        with (tempfile.TemporaryDirectory() as tmp, patch.object(loop, "services", return_value=([], [])),
              patch.object(loop, "list_items", return_value=[target]),
              patch.object(loop, "inspect", return_value=(row, {"inventory": target})),
              patch.dict(os.environ, FUGUE_FLEET_COMMIT="older", FUGUE_FLEET_EVENT="push"),
              patch.object(loop.hosts, "snapshot") as host_snapshot,
              patch.object(loop, "report") as report, patch.object(release, "command", return_value="newer") as head,
              patch.object(loop, "store") as store, patch.object(loop, "prepare") as prepare,
              patch.object(loop, "emit") as emit):
            work = Path(tmp)
            loop.plan(policy(), state, None, SimpleNamespace(work=work, tool=None, probe=None))
            head.assert_called_once_with(["git", "rev-parse", "FETCH_HEAD"])
            receipt = json.loads((work / "superseded.json").read_text())
            self.assertEqual((receipt["commit"], receipt["main"], receipt["writes"]), ("older", "newer", 0))
            self.assertEqual(receipt["changedInputs"], ["refs/heads/main"])
            self.assertEqual(list(work.iterdir()), [work / "superseded.json"])
            host_snapshot.assert_not_called()
            report.assert_not_called()
            store.assert_not_called()
            prepare.assert_not_called()
            emit.assert_not_called()
            self.assertEqual(state["rotation"], [])

    def test_only_a_push_with_a_predecessor_can_admit_a_gateway(self):
        from types import SimpleNamespace
        state = {"commit": "engine", "nodes": {}, "attempts": {}, "rotation": []}
        with (tempfile.TemporaryDirectory() as tmp, patch.object(loop, "services", return_value=([], [])),
              patch.object(loop, "list_items", return_value=[]), patch.object(loop, "report"),
              patch.object(loop, "store") as store, patch.object(loop, "emit") as emit,
              patch.dict(os.environ, FUGUE_FLEET_COMMIT="a"*40, FUGUE_FLEET_EVENT="push"),
              patch.object(loop.edge_host_ssh, "plan", return_value=None),
              patch.object(loop.private_access, "prepare", return_value={"name":"private"}) as prepare):
            args = SimpleNamespace(work=Path(tmp), tool=None, probe=None)
            loop.plan(policy(), state, None, args)
            prepare.assert_not_called()
            store.assert_called_once()
            with self.assertRaisesRegex(ValueError,"predecessor"):
                loop.plan(policy(), state, None, args, push_base="")
            prepare.assert_not_called()
            loop.plan(policy(), state, None, args, push_base="b"*40)
            self.assertEqual(prepare.call_args.kwargs["base"], "b"*40)
            self.assertEqual(prepare.call_args.kwargs["head"], "a"*40)
            self.assertEqual(json.loads((args.work/"gateway-plan.json").read_text()), {"name":"private"})
            emit.assert_called_once_with("dispatch")
            store.assert_called_once()

    def test_cluster_ssh_plan_is_archived_separately_from_gateway_and_worker_movement(self):
        state = {"commit": "engine", "nodes": {}, "attempts": {}, "rotation": []}
        with (tempfile.TemporaryDirectory() as tmp, patch.object(loop, "services", return_value=([], [])),
              patch.object(loop, "list_items", return_value=[]), patch.object(loop, "report"),
              patch.object(loop, "store") as store, patch.object(loop, "emit") as emit,
              patch.dict(os.environ, FUGUE_FLEET_COMMIT="a"*40, FUGUE_FLEET_EVENT="push"),
              patch.object(loop.private_access, "prepare", return_value=None),
              patch.object(loop.hosts, "changed", return_value=False),
              patch.object(loop.edge_host_ssh, "plan", return_value={"action": "suspend"}) as ssh_plan):
            args = SimpleNamespace(work=Path(tmp), tool=None, probe=None)
            loop.plan(policy(), state, None, args, push_base="b"*40)
            ssh_plan.assert_called_once_with("b"*40, "a"*40, policy()["namespace"], loop.list_items)
            store.assert_called_once()
            self.assertEqual(json.loads((args.work / "cluster-ssh-plan.json").read_text()), {"action": "suspend"})
            self.assertFalse((args.work / "dispatch.json").exists())
            emit.assert_called_once_with("dispatch")

    def test_unrelated_samples_do_not_rearm_a_failed_plan_or_starve_another_node(self):
        from types import SimpleNamespace
        nodes = [node("a"), node("b")]
        def inspect(p, n, *args):
            row = {**fleet.node_key(n), "next": "release_worker", "reason": "worker_outdated",
                   "activation": 3, "witness": {"at": loop.utc()}, "idleSlot": {"podUID": "installed"}}
            return row, {"inventory": n}
        row, _ = inspect(None, nodes[0])
        row["witness"]["at"] = "earlier"
        state = {"commit": "earlier-engine", "nodes": {}, "attempts": {"uid-a": {"phase": "prepare_blocked", "at": "then",
                                                       "fingerprint": loop.fingerprint(row), "detail": "invalid"}}}
        cm = {"metadata": {"uid": "status", "resourceVersion": "42"}}
        with tempfile.TemporaryDirectory() as tmp, patch.object(loop, "services", return_value=([], [])), \
             patch.object(loop, "list_items", return_value=nodes), patch.object(loop, "inspect", side_effect=inspect), \
             patch.object(loop, "store", return_value=cm), patch.object(loop, "report"), patch.object(loop, "emit"), \
             patch.dict(os.environ, FUGUE_FLEET_COMMIT="revision"), patch.object(release, "command", return_value="revision"), \
             patch.object(loop, "prepare", return_value={"action": "release_worker"}) as prepare:
            loop.plan(policy(), state, cm, SimpleNamespace(work=Path(tmp), tool=None, probe=None))
            self.assertEqual(prepare.call_args.args[1]["inventory"], nodes[1])
            self.assertEqual(state["nodes"]["uid-a"]["reason"], "prepare_blocked")
            row["idleSlot"]["podUID"] = "replaced"
            self.assertEqual(loop.resume(policy(), view(), row, state["attempts"]["uid-a"]), row)

    def test_dispatch_loses_its_fence_before_reading_or_writing_a_changed_node(self):
        key = fleet.node_key(node())
        delivery = {"key": key, "attempt": {"action": "select_front"}, "stateUID": "status", "resourceVersion": "1"}
        cm = {"metadata": {"uid": "status", "resourceVersion": "2"}}
        with patch.object(loop, "current") as current, self.assertRaisesRegex(ValueError, "superseded"):
            loop.recheck(policy(), {}, cm, None, delivery)
        current.assert_not_called()

    def test_reopen_only_exact_unchanged_selector_for_fresh_preparation(self):
        v = view()
        row = {**fleet.node_key(v["inventory"]), "next": "select_front", "standby": {"podUID": "new"}}
        baseline = version("d")["digest"]
        p = {**policy(), "rollout": {"resumeUnchangedSelector": baseline}}
        previous = {"frontUID": "old", "serving": {"uid": "service", "generation": 8}}
        config = {"serviceUID": "service"}
        attempt = {"phase": "blocked", "action": "select_front", "baseline": baseline,
                   "fingerprint": loop.fingerprint(row), "recovery": "unchanged", "before": previous, "config": config}
        with patch.object(loop, "before", return_value=previous), patch.object(loop.fronts, "selection", return_value=config):
            self.assertEqual(loop.resume(p, v, row, attempt), {**row, "priorBaseline": baseline})
            for change in ({"recovery": None}, {"recovery": "compensated"}, {"phase": "applying"},
                           {"before": dict(previous, frontUID="changed")}, {"baseline": version("e")["digest"]},
                           {"config": {"serviceUID": "replaced"}}, {"fingerprint": version("b")["digest"]}):
                with self.subTest(change=change):
                    self.assertEqual(loop.resume(p, v, row, {**attempt, **change})["reason"], "unresolved_attempt")
            self.assertEqual(loop.resume(policy(), v, row, attempt)["reason"], "unresolved_attempt")
            changed = {**row, "standby": {"podUID": "another-pod"}}
            self.assertEqual(loop.resume(p, v, changed, attempt)["reason"], "unresolved_attempt")

    def test_lost_selector_finish_only_allows_one_read_only_review(self):
        from types import SimpleNamespace
        v = view()
        row = {**fleet.node_key(v["inventory"]), "reason": "probe_outdated", "next": "follow_probe"}
        a = {"action": "select_front", "phase": "external_pending", "at": loop.utc(), "localDigest": "local",
             "config": {"selector": "original"}}
        self.assertEqual(loop.resume(policy(), v, row, a)["next"], "wait_for_external_proof")
        a["at"] = "2021-01-01T00:00:00Z"
        state = {"nodes": {}, "attempts": {v["nodeUID"]: a}}
        cm = {"metadata": {"uid": "state"}}
        with tempfile.TemporaryDirectory() as tmp, patch.object(loop, "services", return_value=([], [])), \
             patch.object(loop, "list_items", return_value=[v["inventory"]]), patch.object(loop, "inspect", return_value=(row, v)), \
             patch.object(loop, "store", return_value=cm), patch.object(loop, "report"), patch.object(loop, "emit") as emit, \
             patch.object(loop, "unchanged", return_value=True), patch.object(loop.fronts, "verify_selection") as verify, \
             patch.object(loop, "prepare") as prepare, patch.dict(os.environ, FUGUE_FLEET_RUN="2", FUGUE_FLEET_ATTEMPT="1", FUGUE_FLEET_COMMIT="head"):
            loop.plan(policy(), state, cm, SimpleNamespace(work=Path(tmp), tool=None, probe=None))
            self.assertTrue(json.loads((Path(tmp) / "dispatch.json").read_text())["reviewOnly"])
            emit.assert_called_once_with("selector")
            verify.assert_called_once()
            prepare.assert_not_called()
            a["review"]["at"] = a["at"]
            self.assertEqual(loop.resume(policy(), v, row, a)["reason"], "unresolved_attempt")

    def test_external_samples_must_prove_the_exact_node_and_both_authorities(self):
        routes = [{"host": h + ".example.org", "path": "/"} for h in ("one", "two")]
        config = {"observation": {"probes": routes, "group": "group", "node": "one"}, "probePort": 15443}
        now = fleet.front.now()
        def earlier(seconds):
            return (now - datetime.timedelta(seconds=seconds)).isoformat()
        proof = {"edge": "one", "group": "group", "digest": version()["digest"]}
        samples = [{"at": earlier(i), "proofs": [{**r, "proof": dict(proof)} for r in routes]}
                   for i in [61, 46, 31, 16, 1]]
        receipt = {"schema": "fugue.front-executor-external-evidence/v1", "listener_port": 15443,
                   "declaration_digest": loop.transport.digest(config), "observations": samples}
        loop.fronts.verify_external(config, receipt, earlier(65))
        for obj, key, value in ((receipt, "listener_port", 443), (samples[1], "at", earlier(80)),
                                (samples[1]["proofs"][1]["proof"], "edge", "peer"),
                                (samples[2], "proofs", samples[2]["proofs"][:1])):
            with patch.dict(obj, {key: value}), self.assertRaises(ValueError):
                loop.fronts.verify_external(config, receipt, earlier(65))

    def test_worker_handoff_cannot_submit_an_identical_release(self):
        v = {"versions": {"worker": version()}}
        for same in (version(), dict(version("b"), digest=version()["digest"]), dict(version(), digest=version("b")["digest"])):
            with self.assertRaises(ValueError):
                loop.workers.require_distinct(v, same)
        loop.workers.require_distinct(v, version("c"))

    def test_announcement_requires_the_live_public_header(self):
        v, caps = view(), capabilities()
        self.assertEqual(fleet.observed_features(v, caps)["verifiedAltSvc"], 0)
        self.assertEqual(fleet.observed_features(v, caps, {"altSvc": ""})["verifiedAltSvc"], 0)
        caps["discoveryWorker"] = False
        self.assertEqual(fleet.observed_features(v, caps, {"altSvc": fleet.ANNOUNCEMENT})["verifiedAltSvc"], 0)

    def test_publication_cannot_regress_in_either_dimension(self):
        v = view()
        pin = "bundle.p10.r4"
        with patch.object(fleet.front, "proof") as observe:
            for version_id, allowed in (("new.p11.r4", True), ("bundle.p10.r5", True), ("new.p11.r3", False),
                                        ("other.p10.r4", False), ("old.p9.r4", False)):
                observe.return_value = {"edge": v["node"], "group": v["group"], "version": version_id}
                if allowed:
                    self.assertEqual(loop.workers.publication(v, "example.org", pin), pin)
                else:
                    with self.assertRaises(ValueError):
                        loop.workers.publication(v, "example.org", pin)

    def test_generated_installation_is_recovered_only_from_its_immutable_forward_record(self):
        idle = loop.workers.idle
        component = "edge-worker-fleet-sample"
        cfg = {"old": {"controller": "fugue-" + component}}
        proof = {"component": component, "source": "source", "releasePlanDigest": "plan"}
        raw = '{"node":"local"}\n'
        state = {"component": component, "recordDigest": "record", "consecutiveFailures": 0}
        pointer = {"data": {"recordName": "stored", "state.json": json.dumps(state)}}
        release = {"component": component, "workerTarget": {"idleSlotDigest": idle.handoff.sha(raw.encode())}}
        controller = {"kind": "DaemonSet", "metadata": {"name": cfg["old"]["controller"],
                                                          "annotations": {idle.INSTALLATION: raw}}}
        data = {"record.json": json.dumps({**state, "configSha": "source", "releasePlanDigest": "plan"}),
                "release-plan.json": json.dumps({"planDigest": "plan", "releases": [release]}),
                "forward.json": json.dumps({"items": [controller]})}
        record = {"immutable": True, "metadata": {}, "data": data}
        with patch.object(idle.parking, "Cluster") as cluster:
            cluster.return_value.get.side_effect = lambda kind, name: record if name == "stored" else pointer
            self.assertEqual(idle.installation_bytes(cfg, proof), raw.encode())
            for obj, key, value in ((record, "immutable", False), (proof, "releasePlanDigest", "changed"),
                                    (data, "forward.json", data["forward.json"].replace("local", "peer"))):
                with patch.dict(obj, {key: value}), self.assertRaises(ValueError):
                    idle.installation_bytes(cfg, proof)

    def test_slot_private_certificates_are_pinned_to_both_physical_workers(self):
        from scripts.check_http3_ingress import fixed_roots
        base = "/var/lib/fugue/edge-owned/group/"
        def member(slot):
            labels = {fleet.NODE: "node", fleet.GROUP: "group", fleet.SLOT: slot}
            volumes = [{"name": "caddy-data", "hostPath": {"path": base + "fixed-" + slot + "-caddy"}},
                       {"name": "activation-state", "hostPath": {"path": base + "front"}},
                       {"name": "caddy-static-tls", "secret": {"secretName": "certificate"}}]
            containers = [{"name": "edge", "env": [{"name": "FUGUE_EDGE_CADDY_TLS_MODE", "value": "shared-only"}]},
                          {"name": "caddy", "ports": [{"hostPort": p, "containerPort": p} for p in fleet.PORTS[slot]]}]
            return {"metadata": {"labels": labels}, "spec": {"nodeName": "node", "containers": containers, "volumes": volumes}}
        slots = {k: member(k) for k in ("a", "b")}
        activation = {"edge_group_id": "group"}
        roots = fixed_roots(activation, slots)
        self.assertNotEqual(roots["a"], roots["b"])
        spec = slots["b"]["spec"]
        for obj, key, value in ((spec["volumes"][0]["hostPath"], "path", base + "fixed-a-caddy"),
                                (spec, "nodeName", "other"), (spec["volumes"][2]["secret"], "secretName", "other")):
            with patch.dict(obj, {key: value}), self.assertRaises(ValueError):
                fixed_roots(activation, slots)


class OfflineUpgrade(unittest.TestCase):
    def test_hold_is_replayable_but_legacy_success_is_not_authority(self):
        rows = {"a": {"nodeUID": "a", "reason": "resource_pressure", "next": "wait_for_admission"},
                "b": {"nodeUID": "b", "reason": "verified", "next": "observe",
                      "rolloutDeclared": True, "capabilities": {"fixedRotation": True}}}
        self.assertEqual(loop.planner.replay({"nodes": rows}), {
            "a": {"reason": "resource_pressure", "next": "wait_for_admission"},
            "b": {"reason": "incomplete_snapshot", "next": "check_evidence"}})

    def test_static_standby_never_substitutes_for_public_discovery(self):
        facts = {"rolloutDeclared": True, "capabilities": capabilities(), "listenerUnready": False,
                 "listenerReady": True, "probe": {"follows": True}, "staticStandby": True, "guard": None,
                 "standby": {"compatible": True}, "idleSlot": {"present": True, "compatible": True},
                 "witness": {"altSvc": ""}, "observedFeatures": fleet.FEATURES}
        self.assertEqual(loop.planner.plan(facts)["next"], "observe_discovery")
        facts["witness"]["altSvc"] = fleet.ANNOUNCEMENT
        self.assertEqual(loop.planner.plan(facts)["reason"], "verified")

    def test_mixed_pair_until_archival_including_network_and_issuer_waits(self):
        caps = {key: False for key in capabilities()}
        facts = {"nodeUID": "physical", "rolloutDeclared": True, "capabilities": caps, "listenerUnready": False,
                 "listenerCheck": {"ahead": False, "announcing": False, "sessions": {}, "headroom": True}}
        def step(expected):
            decision = loop.planner.plan(facts)
            self.assertEqual(decision["next"], expected)
            self.assertEqual(bool(decision["requiredProofs"]), expected in loop.ACTIONS)
            snapshot = {"nodes": {"physical": {**facts, **decision}}}
            self.assertEqual(loop.planner.replay(json.loads(json.dumps(snapshot)))["physical"], decision)

        step("release_listener")
        caps["workerAuthorities"] = True
        facts.update(listenerReady=True, witness={"altSvc": ""}, staticStandby=False, guard=None, probe={"follows": True},
                     idleSlot={"present": True, "compatible": False}, standby={"compatible": False}, sessions=2)
        step("wait_for_front_idle")
        facts["sessions"] = 0
        step("release_front")
        facts["standby"].update(compatible=True, ready=True)
        step("check_worker_history")
        facts["idleSlot"]["drain"] = {"journal": "previous"}
        step("release_worker")
        facts["idleSlot"]["compatible"] = True
        facts["admission"] = {"installed": "other"}
        step("wait_for_issuer_rotation")
        facts["admission"] = None
        step("select_front")
        caps["fixedRotation"] = True
        caps["http01Forwarding"] = True
        facts["probe"]["follows"] = False
        step("follow_probe")
        facts["probe"]["follows"] = True
        facts.update(staticStandby=True, standby={"compatible": False}, sessions=1)
        step("wait_for_front_idle")
        facts.update(frontDrain={"pin": "same"}, frontDue=False)
        step("wait_for_front_idle")
        facts["frontDue"] = True
        step("retire_front")
        facts.update(frontDrain=None, sessions=0)
        step("release_front")
        facts.update(staticStandby=False, standby=None)
        step("release_listener")
        caps["followsActivation"] = True
        facts["path"] = {"reason": "worker_ingress_missing"}
        step("check_worker_ingress")
        facts["path"] = {"reason": "listener_egress_missing"}
        step("grant_listener_egress")
        facts["path"] = None
        step("handoff_worker")
        caps["discoveryWorker"] = True
        facts.update(witness={"altSvc": fleet.ANNOUNCEMENT}, observedFeatures=fleet.FEATURES.copy(),
                     guard={"journal": "bound", "remaining": 1})
        step("wait_for_guardian_archive")
        facts["guard"].update(remaining=0, completed=True)
        step("wait_for_guardian_archive")
        facts["guard"] = None
        step("observe")

    def test_each_interruption_requires_the_original_writer_outcome(self):
        for action in loop.ACTIONS:
            for phase in ("applying", "blocked"):
                with self.subTest(action=action, phase=phase):
                    attempt = {"action": action, "phase": phase, "config": {"node": "one"}, "before": {"workerUID": "original"}}
                    row = {"reason": "worker_ready", "next": "handoff_worker"}
                    with patch.object(loop, "unchanged", return_value=False), patch.object(loop, "dispatch") as dispatch:
                        stopped = loop.resume(policy(), view(), row, attempt)
                        self.assertEqual(stopped["next"], "reconcile_release_record")
                        self.assertEqual(attempt["phase"], phase)
                        dispatch.assert_not_called()
                    with (patch.object(loop, "unchanged", return_value=True),
                          patch.object(worker, "outcome", return_value="verified"),
                          patch.object(loop.retirement, "observed", return_value=True),
                          patch.object(loop.paths, "observed", return_value=True),
                          patch.object(loop, "release_observed", return_value=True)):
                        recovered = loop.resume(policy(), view(), row, attempt)
                        if action in loop.SELECTORS:
                            self.assertEqual(recovered["next"], "reconcile_release_record")
                        else:
                            self.assertEqual(attempt["phase"], "verified")
                            self.assertEqual(recovered, row)

    def test_timestamps_and_counters_do_not_reset_state_age(self):
        old = {"nodeUID": "physical", "changedAt": "then", "observedAt": "last",
               "reason": "worker_retained", "next": "wait_for_guardian_archive",
               "guard": {"journal": "same", "remaining": 4}, "witness": {"at": "yesterday"}}
        row = {**old, "witness": {"at": "today"}, "guard": {"journal": "same", "remaining": 0}}
        del row["changedAt"], row["observedAt"]
        sample = datetime.datetime(2030, 1, 1, 0, 0, 0, 321, tzinfo=datetime.timezone.utc)
        with patch.object(fleet.front, "now", return_value=sample):
            latest = loop.changed(old, row)
            self.assertEqual((latest["changedAt"], latest["observedAt"]), ("then", sample.isoformat()))
            self.assertIs(loop.changed(latest, row), latest)
            row["guard"]["journal"] = "new"
            self.assertEqual(loop.changed(old, row)["changedAt"], sample.isoformat())

    def test_projection_exact_cutover_and_sample_binding(self):
        v = {**view(), "tcp": {"metadata": {"uid": "front"}}, "worker": {"metadata": {"uid": "worker"}}}
        journal = {"node_uid": v["nodeUID"], "recipient": {"group": v["group"], "node": v["node"], "pod_uid": "front"},
                   "expected": {"generation": 2}, "candidate_worker_uid": "worker", "digest": "bound",
                   "created_at": "2026-01-01T00:00:00Z"}
        grant = {"schema": "edge-worker-bounded-drain/v1", "front_uid": "front", "node": v["node"],
                 "previous": journal["expected"], "serving": v["active"], "start": "2026-01-01T00:01:00Z",
                 "deadline": "2026-01-01T00:11:00Z", "healthy_at": "2026-01-01T00:01:00Z"}
        meta = {"name": loop.front.node_worker_drain_name(v["group"], v["node"]), "namespace": v["namespace"],
                "uid": "uid", "resourceVersion": "12", "annotations": {"fugue.io/edge-node": v["node"]},
                "labels": {"app.kubernetes.io/managed-by": "fugue-release-guardian", "fugue.pro/authority-store": "true",
                           "fugue.pro/authority-kind": "node-worker-drain", "fugue.pro/group": v["group"]}}
        def read(ns, name):
            if name == meta["name"]:
                return {"metadata": meta, "data": {"grant.json": json.dumps(grant)}}
            return {"data": {"journal.json": json.dumps(journal)}}
        deadline = loop.front.timestamp(grant["deadline"])
        self.assertEqual(worker.current_grant(grant, journal, v["active"], "front"), grant)
        self.assertEqual((deadline - loop.front.timestamp(grant["start"])).total_seconds(), fleet.CONTRACT["drainSeconds"])
        metrics = {"last_generation": 3, "last_deadline_seconds": int(deadline.timestamp()),
                   "last_forced": 0, "last_remaining": 1, "last_completed": 0}
        with (patch.object(release, "read_config", side_effect=read), patch.object(worker, "natural", return_value=False),
              patch.object(loop.handoff, "read_drain_metrics", return_value=metrics),
              patch.object(loop.front, "now", return_value=deadline) as now):
            result = loop.remaining(v)
            self.assertEqual(result["remaining"], 1)
            self.assertEqual(result["deadline"], grant["deadline"])
            self.assertEqual(result["healthyAt"], grant["start"])
            self.assertEqual(result["sampleAt"], deadline.isoformat())
            metrics["last_generation"] = 2
            self.assertNotIn("remaining", loop.remaining(v))
            metrics["last_generation"] = 3
            metrics["last_deadline_seconds"] += 1
            with self.assertRaisesRegex(ValueError, "deadline"):
                loop.remaining(v)
            grant["serving"] = {"generation": 2}
            self.assertNotIn("deadline", loop.remaining(v))
            grant["serving"] = v["active"]
            grant["front_uid"] = "other"
            with self.assertRaisesRegex(ValueError, "immutable cutover"):
                loop.remaining(v)

    def test_withdrawn_dedicated_binding_suspends_cluster_rotation(self):
        selected = node()
        selected["metadata"]["labels"]["fugue.io/machine-id"] = "machine-one"
        markers = {"transport.fugue.dev/phase":"serving", fleet.HOST_WITHDRAWAL:"machine-one/"+"a"*64}
        primary = {"metadata":dict(name="serving", annotations=markers),
                   "spec":dict(selector={fleet.NODE:"one"})}
        services, slices = fleet.FleetInventory([primary], []).for_node(selected)
        row, detail = loop.inspect({}, selected, services, slices, {}, None)
        self.assertEqual(row["reason"], "dedicated_host_handoff")
        self.assertEqual(row["next"], "wait_for_admission")
        self.assertIsNone(detail)
        markers[fleet.HOST_WITHDRAWAL] = "other/"+"a"*64
        with self.assertRaisesRegex(ValueError, "withdrawn"):
            fleet.FleetInventory([primary], []).for_node(selected)

    def test_inventory_keeps_ambiguous_public_and_health_services_and_slice_owners(self):
        def svc(name, selected, addresses=()):
            return {"metadata": {"name": name, "uid": name},
                    "spec": {"selector": {fleet.NODE: selected}, "externalIPs": addresses}}
        primary = svc("serving", "one", ["192.0.2.1"])
        primary["metadata"]["annotations"] = {"transport.fugue.dev/phase": "serving"}
        conflicting = svc("udp", "two", ["192.0.2.1"])
        health = svc("udp-health", "two")
        services = [primary, conflicting, health, svc("irrelevant", "two", ["192.0.2.2"])]
        endpoint = {"metadata": {"labels": {"kubernetes.io/service-name": "udp"}, "ownerReferences": [{"uid": "old"}]}}
        selected, slices = fleet.FleetInventory(services, [endpoint]).for_node(node())
        self.assertEqual(selected, [primary, conflicting, health])
        self.assertEqual(slices, [endpoint])
        with self.assertRaises(ValueError):
            fleet.service_endpoint(conflicting, slices, "worker")
        with self.assertRaisesRegex(ValueError, "Multiple serving"):
            fleet.FleetInventory([primary, primary], []).for_node(node())

    def test_second_step_is_bounded_by_fairness_budget_and_proof(self):
        first = {"phase": "verified", "action": "release_listener"}
        row = {"reason": "worker_ready", "next": "handoff_worker"}
        state = {"nodes": {"one": row}, "attempts": {"one": first}}
        self.assertTrue(loop.can_continue(state, "one", 10))
        for elapsed in (-1, 300, 900):
            self.assertFalse(loop.can_continue(state, "one", elapsed))
        for phase in ("external_pending", "applying", "blocked", "prepare_blocked"):
            with patch.dict(state["attempts"], two={"phase": phase}):
                self.assertFalse(loop.can_continue(state, "one", 10))
        for action in loop.ACTIONS:
            with patch.dict(row, next=action):
                self.assertEqual(loop.can_continue(state, "one", 10), action == "handoff_worker")
            with patch.dict(first, action=action):
                self.assertEqual(loop.can_continue(state, "one", 10), action in ("release_listener", loop.paths.ACTION))
        for other in (row, {"next": "observe", "reason": "verified", "guard": {"remaining": 1}},
                      {"reason": "observation_failed", "next": "check_evidence"}):
            with patch.dict(state["nodes"], two=other):
                self.assertFalse(loop.can_continue(state, "one", 10))

    def test_preparing_idle_worker_only_completes_its_exact_missing_path(self):
        version = {"digest": "image", "revision": "version"}
        first = {"phase": "verified", "action": "release_worker", "slot": "a", "target": version}
        path = {"slot": "a", "podUID": "candidate", "process": "process", "reason": "listener_egress_missing"}
        idle = dict(path, present=True, compatible=True, version=version)
        row = {"reason": "listener_egress_missing", "next": loop.paths.ACTION, "path": path, "idleSlot": idle}
        other = {"reason": "worker_ready", "next": "handoff_worker"}
        state = {"nodes": {"one": row, "two": other}, "attempts": {"one": first}}
        self.assertTrue(loop.can_continue(state, "one", 10))
        self.assertFalse(loop.can_continue(state, "two", 10))
        for field in ("slot", "podUID", "process", "reason"):
            with patch.dict(path, {field: "other"}):
                self.assertFalse(loop.can_continue(state, "one", 10), field)
        for field, value in (("version", {}), ("present", False), ("compatible", False)):
            with patch.dict(idle, {field: value}):
                self.assertFalse(loop.can_continue(state, "one", 10), field)
        with patch.dict(row, next="handoff_worker"):
            self.assertFalse(loop.can_continue(state, "one", 10))
        with patch.dict(other, guard={"remaining": 1}):
            self.assertFalse(loop.can_continue(state, "one", 10))
        self.assertFalse(loop.can_continue(state, "one", 300))

    def test_second_step_binds_saved_receipt_and_state_before_execution(self):
        key = fleet.node_key(node())
        uid, revision = key["nodeUID"], "d" * 40
        delivery = {"key": key, "stateUID": "stable", "attempt": {"action": "release_listener", "input": "original",
                    "run": "102", "runAttempt": "1", "commit": revision}}
        state = {"engineDigest": "engine", "policyDigest": "policy",
                 "attempts": {uid: {**delivery["attempt"], "phase": "verified", "observedAt": loop.utc()}}}
        cm = {"metadata": {"uid": "stable"}}
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, FUGUE_FLEET_RUN="102", FUGUE_FLEET_ATTEMPT="1",
                                                             FUGUE_FLEET_COMMIT=revision):
            work = Path(tmp)
            loop.write(work / "dispatch.json", delivery)
            loop.write(work / "result.json", state)
            self.assertEqual(loop.verified_previous(state, cm, work)["input"], "original")
            for item, field in ((state, "engineDigest"), (state, "policyDigest"), (state["attempts"][uid], "input"),
                                (cm["metadata"], "uid"), (os.environ, "FUGUE_FLEET_ATTEMPT")):
                with patch.dict(item, {field: "other"}), self.assertRaisesRegex(ValueError, "predecessor"):
                    loop.verified_previous(state, cm, work)


class FleetRotation(unittest.TestCase):
    def setUp(self):
        self.rows = {}
        for label in "abc":
            member = fleet.node_key(node(label))
            self.rows[member["nodeUID"]] = dict(member, next="release_worker", reason="worker_outdated")

    def test_primary_turn_survives_every_engine_change_and_revert_without_reusing_proofs(self):
        from types import SimpleNamespace

        nodes = [node(name) for name in "cba"]
        cm = None
        chosen = []
        def observe(p, n, *args):
            return self.rows[n["metadata"]["uid"]], {"inventory": n}
        def save(ns, state, old):
            return {"metadata": {"labels": loop.LABELS, "uid": "stable", "resourceVersion": "7"},
                    "data": {"state.json": json.dumps(state)}}
        for engine in ("first", "next", "first", "last"):
            state = loop.load_state(policy(), cm, "push", "revision", engine)
            self.assertFalse(state["attempts"])
            before = list(state["rotation"])
            with (tempfile.TemporaryDirectory() as tmp, patch.object(loop, "services", return_value=([], [])),
                  patch.object(loop, "list_items", return_value=nodes), patch.object(loop, "inspect", side_effect=observe),
                  patch.object(loop, "store", side_effect=save), patch.object(loop, "report"), patch.object(loop, "emit"),
                  patch.dict(os.environ, FUGUE_FLEET_COMMIT="revision"), patch.object(release, "command", return_value="revision"),
                  patch.object(loop, "prepare", return_value={"action": "release_worker"}),
                  patch.object(loop, "recheck", return_value={"action": "release_worker"}),
                  patch.object(loop, "dispatch", side_effect=TimeoutError("lost acknowledgement"))):
                args = SimpleNamespace(work=Path(tmp), tool=None, probe=None, phase="execute")
                loop.plan(policy(), state, cm, args)
                self.assertEqual(state["rotation"], before, "planning is not a turn")
                uid = json.loads((args.work / "dispatch.json").read_text())["key"]["nodeUID"]
                chosen.append(uid)
                with self.assertRaises(TimeoutError):
                    loop.apply(policy(), state, cm, args)
                cm = save(None, state, cm)
                replacement = loop.load_state(policy(), cm, "push", "other", engine + "-changed")
                self.assertEqual(replacement["attempts"][uid]["phase"], "blocked")
                self.assertEqual(replacement["rotation"], state["rotation"])
                state["attempts"][uid]["phase"] = "verified"
                cm = save(None, state, cm)
        self.assertEqual(chosen, ["uid-a", "uid-b", "uid-c", "uid-a"])

    def test_rank_is_bound_to_policy_and_physical_membership(self):
        state = loop.load_state(policy(), None, "push", "commit", "engine")
        state.pop("rotation")
        state.update(nodes=self.rows, attempts={"uid-a": {"at": loop.utc(), "phase": "verified"}})
        cm = {"metadata": {"labels": loop.LABELS}, "data": {"state.json": json.dumps(state)}}
        history = loop.load_state(policy(), cm, "push", "new", "other")["rotation"]
        self.assertEqual(loop.planner.schedule(self.rows, history)["selected"], "uid-b")
        advanced = loop.load_state(dict(policy(), generation=3), cm, "push", "new", "other")
        self.assertEqual(advanced["rotation"], [])
        self.assertFalse(advanced["attempts"])
        with patch.dict(self.rows["uid-a"], group="new-group"):
            self.assertFalse(loop.planner.retained(history, self.rows))
        prior = self.rows.pop("uid-a")
        self.rows["new"] = dict(prior, nodeUID="new")
        self.assertEqual(loop.planner.schedule(self.rows, history)["selected"], "new")
        with patch.dict(self.rows["new"], next="wait_for_admission"):
            self.assertEqual(loop.planner.schedule(self.rows, history)["selected"], "uid-b")
        with patch.dict(self.rows["uid-c"], next="review_selector"):
            self.assertEqual(loop.planner.schedule(self.rows, history)["selected"], "uid-c")

    def test_replay_uses_recorded_opportunities_not_predicted_actions(self):
        state = dict(generation=2, policyDigest="same", nodes=self.rows, attempts={})
        samples = [(dict(state, engineDigest=str(i)), turn) for i, turn in enumerate(
            ["uid-a", "uid-b", "uid-a", None, "uid-c"])]
        samples[-1][0].update(generation=3, policyDigest="next")
        self.assertEqual([d["selected"] for d in loop.planner.replay_rounds(samples)],
                         ["uid-a", "uid-b", "uid-c", "uid-c", "uid-a"])

    def test_extra_turn_requires_unchanged_archived_outcome_and_no_other_unsettled_work(self):
        from types import SimpleNamespace
        receipt = dict(phase="verified", action="release_worker", observedAt=loop.utc(), run="1", runAttempt="2", commit="head")
        state = dict(nodes=self.rows, rotation=loop.planner.after_turn([], self.rows["uid-a"]), attempts={"uid-a": receipt})
        cm = {"metadata": {"uid": "original", "resourceVersion": "5"}}
        with (tempfile.TemporaryDirectory() as temp, patch.object(loop, "round_age", return_value=40),
              patch.object(loop, "emit") as emit, patch.dict(os.environ, FUGUE_FLEET_RUN="1",
              FUGUE_FLEET_ATTEMPT="2", FUGUE_FLEET_COMMIT="head")):
            work = Path(temp)
            args = SimpleNamespace(phase="execute", work=work)
            loop.write(work / "result.json", state)
            loop.next_round(state, "uid-a", cm, args)
            emit.assert_called_once_with("extra")
            self.assertEqual(loop.extra_target(work, state, cm)["nodeUID"], "uid-b")
            with patch.dict(cm["metadata"], resourceVersion="6"):
                self.assertIsNone(loop.extra_target(work, state, cm))
            with patch.dict(os.environ, FUGUE_FLEET_ATTEMPT="3"), self.assertRaises(ValueError):
                loop.extra_target(work, state, cm)
            for change in ({"guard": True}, {"frontDrain": True}, {"reason": "observation_failed"},
                           {"next": "select_front"}, {"next": "handoff_worker"}):
                with patch.dict(self.rows["uid-b"], change):
                    self.assertIsNone(loop.independent_turn(state, "uid-a"))
            with patch.dict(self.rows["uid-c"], next="wait_for_guardian_archive"):
                self.assertIsNone(loop.independent_turn(state, "uid-a"))
            with patch.dict(receipt, phase="applying"):
                self.assertIsNone(loop.independent_turn(state, "uid-a"))
            args.phase = "extra-execute"
            emit.reset_mock()
            loop.next_round(state, "uid-a", cm, args)
            emit.assert_not_called()


class HostInventory(unittest.TestCase):
    def test_host_candidates_preserve_other_consumers_and_mixed_roles(self):
        n = node()
        n["metadata"]["labels"]["fugue.io/machine-id"] = "machine"
        n["status"]["nodeInfo"] = {"bootID": "boot"}
        pod = {"metadata": {"namespace": "system", "uid": "workload", "resourceVersion": "20"},
               "spec": {"nodeName": "one", "containers": [{"name": "edge", "env": [{"value": "private"}]}]}}
        row = loop.hosts.disposition(n, [pod], "system")
        self.assertEqual(row["state"], "candidate")
        self.assertNotIn("private", json.dumps(row))
        pod["spec"]["containers"].extend([{"name": "ssh-front"}, {"name": "dns"}])
        n["metadata"]["labels"]["fugue.io/role.dns"] = "true"
        row = loop.hosts.disposition(n, [pod], "system")
        self.assertEqual(row["dependencies"], ["dns_handoff", "ssh_handoff"])
        self.assertEqual(row["state"], "blocked")
        pod["spec"]["volumes"] = [{"persistentVolumeClaim": {"claimName": "data"}}]
        self.assertEqual(loop.hosts.disposition(n, [pod], "system")["next"], "retain_cluster")
        pod["spec"]["volumes"].clear()
        n["metadata"]["labels"]["fugue.io/role.builder"] = "true"
        self.assertEqual(loop.hosts.disposition(n, [pod], "system")["state"], "mixed")

    def test_held_or_unobservable_host_never_becomes_candidate(self):
        held = node("off")
        held["status"]["conditions"][0]["status"] = "Unknown"
        def denied(*args):
            self.assertEqual(args[-1], "spec.nodeName=one")
            raise subprocess.CalledProcessError(1, "get")
        result = loop.hosts.snapshot([node(), held], "system", denied, "now", "a" * 40)
        self.assertEqual({row["node"]: row["state"] for row in result["nodes"]}, {"off": "held", "one": "unknown"})
        stopped, = [row for row in result["nodes"] if row["node"] == "off"]
        self.assertEqual(stopped["runtime"], "unknown")
        self.assertNotIn("lastHostObservation", stopped)


class HostTransitionTests(unittest.TestCase):
    def setUp(self):
        self.live = {"machine": "machine-a", "role": "edge", "boot": "boot-a"}
        self.before = {"state": "unassigned", "digest": "1"*64, "live": self.live}
        self.version = {"generation": 4, "revision": "a"*40, "engine": "worker",
                        "manifest": "2"*64, "configuration": "3"*64}
        self.plan = {"transaction": "4"*64, "before": self.live, "after": self.version}
        self.after = {"transaction": self.plan["transaction"], "state": "awaiting_external_proof",
                      "digest": "5"*64, "live": {**self.live, "current": self.version}}
        self.intent = {**self.version, "action": "apply", "machine": "machine-a", "role": "edge",
                       "predecessor": self.before["digest"]}
        self.signed = {"release": {**self.intent}, "action": "apply"}
        self.history = {}
        self.calls = []

    def run_operation(self, rows, sequence):
        def send(command):
            self.calls.append(command["action"])
            response = sequence.pop(0)
            if isinstance(response, Exception):
                raise response
            return response
        loop.hosts.execute(self.intent, self.signed, rows, send, self.history.__setitem__)

    def test_no_mutation_on_unknown_outcome_or_active_dependencies(self):
        with self.assertRaises(subprocess.TimeoutExpired):
            self.run_operation([], [self.before, self.plan, subprocess.TimeoutExpired("apply", 5), self.after])
        self.assertEqual(self.calls, ["observe", "plan", "apply", "observe"])
        self.assertEqual(self.history["after"], self.after)
        self.calls.clear()
        for state in ("mixed", "blocked", "held", "unknown"):
            with self.assertRaises(ValueError):
                self.run_operation([{"machine": "machine-a", "state": state}], [])
        self.assertEqual(self.calls, [])

    def test_current_signature_receipt_and_public_verification_are_separate(self):
        self.run_operation([], [self.before, self.plan, {"transaction": self.plan["transaction"]}, self.after])
        self.assertEqual(self.history["after"]["state"], "awaiting_external_proof")
        self.intent = {"machine": "machine-a", "role": "edge", "action": "confirm",
                       "transaction": self.plan["transaction"], "observation": self.after["digest"]}
        self.signed = {"action": "resolve", "evidence": {**self.intent}}
        self.run_operation([], [self.after, self.plan, {**self.after, "state": "committed"}])
        self.assertEqual(self.calls[-3:], ["observe", "resolve", "observe"])
        with self.assertRaises(ValueError):
            self.run_operation([], [{**self.after, "digest": "6"*64}])

    def test_default_is_observation_only(self):
        self.assertIsNone(loop.hosts.transition({"schema": "fugue.edge-host-fleet/v1", "generation": 1, "transition": None}))
        with self.assertRaises(ValueError):
            loop.hosts.transition({"schema":"fugue.edge-host-fleet/v1", "generation":1,
                                   "transition": {**self.intent, "machine": "../untrusted"}})
