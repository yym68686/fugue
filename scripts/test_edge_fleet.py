"""Behavior at the fleet boundary. Use synthetic physical identities throughout."""
import datetime
import json
import os
import subprocess
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import edge_fleet as fleet
from scripts import edge_fleet_ingress as ingress
from scripts import edge_fleet_release as release
from scripts import reconcile_edge_fleet as loop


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
    return {"fixedRotation": True, "workerAuthorities": True, "followsActivation": True, "discoveryWorker": True}


class FleetPolicy(unittest.TestCase):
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
            self.assertEqual(loop.listener_wait(v, capabilities())[0], "memory_pressure")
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
        cm = {"metadata": {"labels": loop.LABELS}, "data": {"state.json": json.dumps(s)}}
        self.assertEqual(loop.load_state(p, cm, "schedule", "later", "engine"), s)
        self.assertIsNone(loop.load_state(p, cm, "schedule", "later", "new-engine"))
        self.assertEqual(loop.load_state(p, cm, "push", "later", "new-engine")["attempts"], s["attempts"])
        with self.assertRaises(ValueError):
            loop.load_state({**p, "generation": 1}, cm, "push", "old", "engine")
        self.assertIsNone(loop.load_state({**p, "generation": 3}, cm, "schedule", "later", "engine"))
        advanced = loop.load_state({**p, "generation": 3}, cm, "push", "later", "engine")
        self.assertEqual(advanced["attempts"], s["attempts"])
        s["policyDigest"] = version("b")["digest"]
        cm["data"]["state.json"] = json.dumps(s)
        with self.assertRaises(ValueError):
            loop.load_state(p, cm, "push", "later", "engine")

    def test_superseded_plan_stops_before_observation_and_execution_still_fails(self):
        env = {"GITHUB_ACTIONS": "true", "GITHUB_REF": "refs/heads/main",
               "GITHUB_EVENT_NAME": "push", "GITHUB_SHA": "commit"}
        changed = ["scripts/edge_fleet.py", str(fleet.POLICY)]
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, env), patch.object(
                release, "command") as command, patch.object(release, "read_config") as read, patch.object(
                loop, "store") as write:
            work = Path(tmp) / "plan"
            with patch("sys.argv", ["loop", "plan", str(work), "tool", "probe"]), patch("builtins.print"):
                command.side_effect = ["commit", "", "", "", "\n".join(changed)]
                loop.main()
            self.assertEqual(json.loads((work / "superseded.json").read_text())["changedInputs"], changed)
            self.assertFalse((work / "dispatch.json").exists())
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
            self.assertEqual(loop.listener_wait(v, caps)[0], "announcement_active")
            caps["discoveryWorker"] = False
            self.assertEqual(loop.listener_wait(v, caps)[0], "quic_draining")

    @patch.object(loop, "listener_pins", return_value={"uid": "p"})
    @patch.object(loop, "listener_status", return_value="{}")
    @patch.object(loop, "ready_for", return_value=True)
    def test_drain_and_discovery_recovery_without_reinstall(self, ready, _, pins):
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
            return release.component_files(p, v, "edge-client-http3-test", workload, [], {}, guard, previous, prior)
        with patch.dict(os.environ, GITHUB_SHA="a" * 40):
            _, d, files = declare({"node": "a"})
            self.assertEqual(d, declare({"node": "a"})[1])
            self.assertNotEqual(d, declare({"node": "b"})[1])
            self.assertEqual(files["guard.json"], files["ingress.json"])
            self.assertFalse(json.loads(files["intent.json"])["expectedPreviousPresent"])
            _, successor, files = declare({"node": "a"}, {"intentGeneration": 5}, version("b"))
            self.assertNotEqual(successor, d)
            self.assertEqual(json.loads(files["intent.json"])["generation"], 6)
            self.assertEqual(json.loads(files["intent.json"])["expectedPreviousImageDigest"], version("b")["digest"])
            self.assertEqual(next(iter(json.loads(files["components.json"])["components"]))["manifestPath"],
                             str(successor / "resources.json"))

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
