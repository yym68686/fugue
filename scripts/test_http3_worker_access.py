import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import http3_worker_access as access
from scripts import edge_fleet_access as paths
from scripts import reconcile_edge_fleet as loop
from scripts.http3_worker_access import COMPONENT, GROUP, NODE, SLOT, main, verify_access

TEST_ENVIRONMENT = "unit"


def policy(name, target, source, *ports):
    return {"kind": "NetworkPolicy", "metadata": {"name": name, "namespace": "ns"},
            "spec": {"podSelector": {"matchLabels": target}, "policyTypes": ["Ingress"],
                     "ingress": [{"from": [{"podSelector": {"matchLabels": source}}],
                                  "ports": [{"protocol": "TCP", "port": p} for p in ports]}]}}


class WorkerAccess(unittest.TestCase):
    def setUp(self):
        self.worker = {"app.kubernetes.io/component": "worker", "node": "one"}
        self.front = {"app.kubernetes.io/component": "front", "node": "one"}
        self.udp = policy("listener", self.worker, {"app.kubernetes.io/component": "udp"}, 8443)
        self.tcp = policy("tcp", self.worker, self.front, 8080, 8443)

    def check(self, existing, proposed):
        verify_access(existing, proposed, self.worker, self.front, [8080, 8443])

    def test_listener_cannot_be_the_first_policy_isolating_a_worker(self):
        with self.assertRaisesRegex(ValueError, "first"):
            self.check([], [self.udp])
        with self.assertRaisesRegex(ValueError, "first"):
            self.check([], [self.udp, self.tcp])

    def test_existing_independent_grants_are_additive(self):
        self.check([policy("http", self.worker, self.front, 8080),
                    policy("tls", self.worker, self.front, 8443)], [self.udp])

    def test_exact_repair_can_restore_front_access(self):
        repaired = policy("listener", self.worker, self.front, 8080, 8443)
        repaired["spec"]["ingress"].extend(self.udp["spec"]["ingress"])
        self.check([self.udp], [repaired])

    def test_replaced_policy_cannot_witness_its_own_old_permissions(self):
        self.udp["metadata"]["name"] = "tcp"
        with self.assertRaisesRegex(ValueError, "Front"):
            self.check([self.tcp], [self.udp])

    def test_ineligible_evidence_must_not_authorize_access(self):
        for reason in ["terminating", "wrong target", "wrong source", "wrong protocol", "egress", "foreign"]:
            with self.subTest(reason=reason), self.assertRaises(ValueError):
                claim = policy("tcp", self.worker, dict(self.front), 8080, 8443)
                spec = claim["spec"]
                if reason == "terminating":
                    claim["metadata"]["deletionTimestamp"] = "pending"
                if reason == "wrong target":
                    spec["podSelector"]["matchExpressions"] = [{"key": "node", "operator": "NotIn", "values": ["one"]}]
                if reason == "wrong source":
                    spec["ingress"][0]["from"][0]["podSelector"]["matchLabels"]["node"] = "two"
                if reason == "wrong protocol":
                    spec["ingress"][0]["ports"][0]["protocol"] = "UDP"
                if reason == "egress":
                    spec["policyTypes"] = ["Egress"]
                if reason == "foreign":
                    claim["metadata"]["namespace"] = "other"
                self.check([claim], [self.udp])

def fixed_slot(slot="a"):
    base = {"app.kubernetes.io/instance": "example", "app.kubernetes.io/name": "edge", NODE: "node", GROUP: "group"}
    worker = {**base, COMPONENT: "edge-worker-next-" + slot, SLOT: slot}
    front = {**base, COMPONENT: "edge-client-front-serving"}
    listener = {**base, COMPONENT: "edge-client-http3-local"}
    http, https = access.PORTS[slot]
    pod = {"metadata": {"uid": "w-" + slot, "labels": worker, "namespace": "ns"}, "spec": {
        "nodeName": "node", "containers": [{"name": "caddy", "ports": [
            {"hostPort": n, "containerPort": n} for n in (http, https)]}]}}
    incoming = policy("worker-" + slot, worker, listener, https)
    incoming["spec"]["ingress"].extend(policy("tcp", worker, front, http, https)["spec"]["ingress"])
    outgoing = {"kind": "NetworkPolicy", "metadata": {"namespace": "ns", "name": "udp"},
                "spec": {"podSelector": {"matchLabels": listener}, "policyTypes": ["Egress"],
                         "egress": [access.egress_rule(pod, slot, listener, "192.0.2.1")]}}
    return pod, front, listener, incoming, outgoing


class FixedRotation(unittest.TestCase):
    def test_same_port_and_host_address_do_not_authorize_a_replacement_worker(self):
        a, front, listener, entry, out = fixed_slot()
        b, _, _, other, egress = fixed_slot("b")
        out["spec"]["egress"].extend(egress["spec"]["egress"])
        existing = [entry, other, out]
        members = {"a": a, "b": b}
        access.require_paths(existing, [], members, front, listener)
        stale = copy.deepcopy(out)
        stale["spec"]["egress"][0]["to"][0]["podSelector"]["matchLabels"][COMPONENT] = "edge-worker-retired"
        with self.assertRaisesRegex(ValueError, "listener_egress_missing for Worker a"):
            access.require_paths(existing, [stale], members, front, listener)
        access.require_paths([entry, other, stale], [out], members, front, listener)
        with self.assertRaisesRegex(ValueError, "worker_ingress_missing for Worker b"):
            access.require_paths(existing, [policy("worker-b", b["metadata"]["labels"], front, 28080, 28443)],
                                 members, front, listener)

    def test_foreign_terminating_and_ambiguous_references_fail_closed(self):
        a, front, listener, incoming, out = fixed_slot()
        for field in ("node", "group", "namespace", "terminating", "udp", "port", "selector", "deleting_worker"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                member = copy.deepcopy(a)
                rule = copy.deepcopy(out)
                dest = rule["spec"]["egress"][0]
                if field == "node":
                    member["spec"]["nodeName"] = "wrong"
                if field == "group":
                    member["metadata"]["labels"][GROUP] = "wrong"
                if field == "namespace":
                    rule["metadata"]["namespace"] = "other"
                if field == "terminating":
                    rule["metadata"]["deletionTimestamp"] = "pending"
                if field == "udp":
                    dest["ports"][0]["protocol"] = "UDP"
                if field == "port":
                    dest["ports"][0]["port"] = 18080
                if field == "selector":
                    dest["to"][0]["namespaceSelector"] = {}
                if field == "deleting_worker":
                    member["metadata"]["deletionTimestamp"] = "pending"
                access.require_paths([incoming, rule], [], {"a": member}, front, listener)

    def test_live_check_requires_the_pinned_pair_and_complete_policy_inventory(self):
        worker, labels, listener, incoming, outgoing = fixed_slot()
        front = {"metadata": {"uid": "f", "labels": labels}}
        ds = {"kind": "DaemonSet", "spec": {"template": {"metadata": {"labels": listener}, "spec": {
            "nodeSelector": {"kubernetes.io/hostname": "node"}}}}}
        pods = {"items": [front, worker]}
        policies = {"metadata": {}, "items": [incoming]}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "ingress.json").write_text(json.dumps({"frontUID": "f", "workerUID": "w-a"}))
            (root / "resources.json").write_text(json.dumps({"items": [ds, outgoing]}))
            with patch("scripts.http3_worker_access.kubectl", side_effect=[pods, policies]):
                main(root, "ns")
            policies["metadata"]["continue"] = "next"
            with patch("scripts.http3_worker_access.kubectl", side_effect=[pods, policies]):
                with self.assertRaisesRegex(ValueError, "incomplete"):
                    main(root, "ns")
            worker["metadata"]["deletionTimestamp"] = "pending"
            with patch("scripts.http3_worker_access.kubectl", return_value=pods):
                with self.assertRaisesRegex(ValueError, "pinned"):
                    main(root, "ns")


def controller(pod, name, spec):
    ref = {"kind": "DaemonSet", "name": name, "uid": name + "-uid",
           "apiVersion": "apps/v1", "controller": True}
    pod["metadata"]["ownerReferences"] = [ref]
    annotations = {"fugue.pro/" + key: name + "-" + key for key in (
        "artifact-receipt-digest", "release-plan-digest", "production-config-sha")}
    pod["metadata"]["annotations"] = annotations
    # Worker releases have a spec selector and may have no metadata labels.
    recorded = {"kind": "NetworkPolicy", "metadata": {"namespace": "ns", "name": name,
                "annotations": annotations}, "spec": spec}
    ds = {"kind": "DaemonSet", "metadata": {"name": name}, "spec": {"selector": spec["podSelector"]}}
    live = copy.deepcopy(recorded)
    live["metadata"].update(uid=name + "-policy", generation=7, resourceVersion="42")
    return {"items": [ds, recorded]}, live


class FixedPathRecovery(unittest.TestCase):
    def setUp(self):
        self.worker, front, labels, inbound, outbound = fixed_slot()
        self.worker["status"] = {"hostIP": "192.0.2.1"}
        self.listener = {"metadata": {"namespace": "ns", "uid": "udp", "labels": labels},
                         "spec": {}, "status": {"hostIP": "192.0.2.1"}}
        outbound["spec"]["egress"][0]["to"][0]["podSelector"]["matchLabels"][COMPONENT] = "edge-worker-old"
        self.source, self.out = controller(self.listener, "udp", outbound["spec"])
        self.destination, self.entry = controller(self.worker, "fixed", inbound["spec"])
        self.services = [{"kind": "Service", "metadata": {"name": name, "uid": name + "-uid"},
                          "spec": {"selector": labels}} for name in ("udp", "udp-health")]
        self.source["items"].extend(copy.deepcopy(self.services))
        self.policies = [self.out, self.entry]
        self.v = {"workload": "udp", "address": "192.0.2.1", "listener": self.listener, "namespace": "ns",
                  "versions": {"http3": {}}, "local": [self.worker], "tcp": {"metadata": {"labels": front}},
                  "node": "node", "group": "group", "nodeUID": "node-uid", "services": self.services}
        self.target = {"workerTarget": {"scope": "node", "slot": "a", "node": "node",
                                        "group": "group", "nodeUID": "node-uid"}}
        for obj, name, value in (
                (access, "inventory", self.policies), (paths.handoff, "worker_process", "worker-process"),
                (paths.handoff, "process", {"ready": True}), (paths, "release_of", {}), (paths, "accepts", True),
                (paths.release, "predecessor", ({}, self.source)),
                (paths.workers, "verified_worker", (self.target, self.destination, {}))):
            active = patch.object(obj, name, return_value=value)
            active.start()
            self.addCleanup(active.stop)
        self.gap = paths.missing(self.v, "a")

    def declaration(self):
        return paths.declaration({}, self.v, self.gap, None)

    def test_missing_path_adds_one_https_peer_then_requires_a_fresh_public_read(self):
        original = copy.deepcopy(self.policies)
        self.assertEqual(self.gap["reason"], "listener_egress_missing")
        cfg = self.declaration()
        grant = cfg["grant"]
        self.assertEqual(self.policies, original)
        self.assertEqual(grant["spec"]["policyTypes"], ["Egress"])
        self.assertEqual(grant["spec"]["podSelector"], self.out["spec"]["podSelector"])
        self.assertEqual(grant["spec"]["egress"], [
            {"ports": [{"protocol": "TCP", "port": 18443}], "to": [{"podSelector": self.entry["spec"]["podSelector"]}]}])
        self.assertEqual(grant["metadata"]["ownerReferences"], [
            {"kind": "DaemonSet", "name": "fixed", "uid": "fixed-uid", "apiVersion": "apps/v1"}])
        live = copy.deepcopy(grant)
        live["metadata"]["uid"] = "observed-uid"
        self.policies.append(live)
        self.assertIsNone(paths.missing(self.v, "a"))
        attempt = {"config": cfg, "path": self.gap, "input": paths.transport.digest(cfg),
                   "action": paths.ACTION, "phase": "applying", "before": {}}
        with patch.object(paths, "create") as create, patch.object(loop, "unchanged", return_value=True):
            self.assertEqual(loop.resume({}, self.v, {}, attempt)["reason"], "unresolved_attempt")
            row = {"witness": {"altSvc": "verified"}, "reason": "verified"}
            self.assertEqual(loop.resume({}, self.v, row, attempt), row)
            self.assertEqual(attempt["phase"], "verified")
            self.assertEqual(attempt["grantUID"], "observed-uid")
            create.assert_not_called()
        live["metadata"]["uid"] = "another"
        with self.assertRaisesRegex(ValueError, "replaced"):
            paths.observed(self.v, row, attempt)

    def test_changed_ownership_or_authority_does_not_grant_access(self):
        with self.subTest("reused node"), patch.dict(self.target["workerTarget"], nodeUID="reused"):
            with self.assertRaisesRegex(ValueError, "physical node"):
                self.declaration()
        with self.subTest("changed service"), patch.dict(self.services[0]["spec"], selector={"new": "target"}):
            with self.assertRaisesRegex(ValueError, "Service changed"):
                self.declaration()
        with self.subTest("policy drift"), patch.dict(self.entry["spec"], extra="drift"):
            with self.assertRaisesRegex(ValueError, "differs"):
                self.declaration()
        with self.subTest("changed annotations"), patch.dict(self.entry["metadata"]["annotations"],
                                                               {"fugue.pro/release-plan-digest": "foreign"}):
            with self.assertRaisesRegex(ValueError, "release evidence"):
                self.declaration()
        with self.subTest("missing address"):
            for obj in (self.out, self.source["items"][1]):
                obj["spec"]["egress"][0]["to"].pop()
            with self.assertRaisesRegex(ValueError, "never authorized"):
                self.declaration()

    def test_dry_run_rejects_wider_access_or_a_different_owner(self):
        cfg = self.declaration()
        for issue in ("grant", "selector", "owner"):
            result = copy.deepcopy(cfg["grant"])
            if issue == "grant":
                result["spec"]["egress"].append({})
            if issue == "selector":
                result["spec"]["podSelector"] = {}
            if issue == "owner":
                result["metadata"]["ownerReferences"][0]["uid"] = "foreign"
            with self.subTest(issue=issue), patch.object(paths.transport, "kubectl", return_value=result) as send:
                with self.assertRaisesRegex(ValueError, "identity or scope"):
                    paths.create(cfg, preview=True)
                self.assertEqual(send.call_count, 1)
                self.assertIn("--dry-run=server", send.call_args.args)

    def test_one_ready_endpoint_cannot_complete_two_service_convergence(self):
        cfg = self.declaration()
        attempt = {"config": cfg, "listener": "udp", "before": {"listener": {"podUID": "udp"}}}
        def inventory(health):
            return {"metadata": {}, "items": [
                {"metadata": {"labels": {"kubernetes.io/service-name": name}, "ownerReferences": [{"uid": uid}]},
                 "endpoints": [{"targetRef": {"uid": "udp"}, "conditions": {"ready": health or name == "udp"}}]}
                for name, uid in cfg["services"].items()]}
        with patch.object(paths.release, "command") as wait, patch.object(paths.time, "sleep") as pause, \
                patch.object(paths.ingress, "kubectl", side_effect=[inventory(False), inventory(True)]):
            paths.wait_ready(attempt)
            wait.assert_called_once()
            pause.assert_called_once()
        with patch.object(paths.release, "command"), patch.object(paths.time, "sleep"), \
                patch.object(paths.ingress, "kubectl", return_value=inventory(False)) as read:
            with self.assertRaisesRegex(ValueError, "did not become ready"):
                paths.wait_ready(attempt)
            self.assertEqual(read.call_count, 4)

    def test_reused_port_fails_before_claim_and_reserved_submission_stays_read_only(self):
        b, _, _, b_inbound, b_egress = fixed_slot("b")
        self.policies.append(b_inbound)
        self.out["spec"]["egress"].extend(b_egress["spec"]["egress"])
        self.worker["spec"]["containers"].append({"name": "edge"})
        b["spec"]["containers"].append({"name": "edge"})
        front = self.v["tcp"]
        front["metadata"].update(uid="front", namespace="ns")
        front["spec"] = {"nodeName": "node", "containers": [{"name": "edge-front"}]}
        for pod in (front, self.listener, self.worker, b):
            pod.setdefault("status", {})["phase"] = "Running"
        self.listener["spec"].update(nodeName="node", containers=[{"name": "http3"}])
        svc = self.services[0]
        svc["metadata"]["namespace"] = "ns"
        svc["spec"].update(externalIPs=[self.v["address"]], externalTrafficPolicy="Local",
                           ports=[{"protocol": "UDP", "port": 443}])
        cfg = {"namespace": "ns", "node": "node", "group": "group",
               "candidate": {"daemonSet": "next", "slot": "a"},
               "expected": {"active_slot": "b"}, "front": {"address": self.v["address"]}}
        cfg.update(evidenceProtocol="independent_canary_v1", guardian={"deployment": "guardian"})
        local = [front, self.listener, self.worker, b]
        cluster = paths.handoff.ActiveCluster(cfg)
        with patch.object(access, "kubectl", return_value={"metadata": {}, "items": [svc]}), \
                patch.object(paths.handoff, "ActiveCluster", return_value=cluster), \
                patch.object(cluster, "pods", return_value=local), patch.object(cluster, "read_service"), \
                patch.object(cluster, "service_front", return_value=(front, {})), \
                patch.object(cluster, "deployment_actor", return_value={}), patch.object(cluster, "exec_guardian") as query:
            for phase in ("not_found", "reserved"):
                query.return_value = json.dumps({"phase": phase})
                with self.subTest(phase=phase), self.assertRaisesRegex(ValueError, "listener_egress_missing for Worker a"):
                    access.before_handoff(cfg, "a" * 40)
            self.assertEqual([call.args[1] for call in query.call_args_list], ["node-worker-status"] * 2)

    def test_explicit_handoff_requires_withdrawal_only_before_new_submission(self):
        cfg = {"namespace": "ns", "node": "node", "group": "group", "guardian": {"deployment": "guardian"},
               "evidenceProtocol": "independent_canary_v1", "candidate": {"daemonSet": "next"}}
        with (patch.object(access.handoff, "ActiveCluster") as factory,
              patch.object(loop, "require_handoff_window", side_effect=ValueError("waiting for drain")) as gate):
            cluster = factory.return_value
            for phase in ("not_found", "reserved"):
                cluster.exec_guardian.return_value = json.dumps({"phase": phase})
                with self.subTest(phase=phase), self.assertRaisesRegex(ValueError, "waiting for drain"):
                    access.before_handoff(cfg, "a" * 40)
            for phase in ("claimed", "archived"):
                cluster.exec_guardian.return_value = json.dumps({"phase": phase})
                access.before_handoff(cfg, "a" * 40)
            self.assertEqual(gate.call_count, 2)
            cluster.read_service.assert_not_called()
            self.assertEqual([call.args[1] for call in cluster.exec_guardian.call_args_list],
                             ["node-worker-status"] * 4)
            # A non-fixed candidate cannot bypass the receiver guard.
            with self.assertRaisesRegex(ValueError, "waiting for drain"):
                access.before_handoff(dict(cfg, candidate={}, evidenceProtocol=None), "b" * 40)

    def test_claimed_or_archived_operations_do_not_require_the_old_serving_path(self):
        cfg = {"namespace": "ns", "node": "node", "group": "group", "guardian": {"deployment": "guardian"},
               "evidenceProtocol": "independent_canary_v1", "candidate": {"daemonSet": "next"}}
        commit = "c" * 40
        with patch.object(paths.handoff, "ActiveCluster") as factory, patch.object(access, "check_handoff") as qualify:
            cluster = factory.return_value
            for phase in ("claimed", "archived"):
                cluster.exec_guardian.return_value = json.dumps({"phase": phase})
                access.before_handoff(cfg, commit)
                cluster.exec_guardian.assert_called_with(cluster.deployment_actor.return_value, "node-worker-status",
                                                          b"", "group", commit, paths.transport.digest(cfg))
            cluster.read_service.assert_not_called()
            cluster.pods.assert_not_called()
            qualify.assert_not_called()
            cluster.exec_guardian.return_value = json.dumps({"phase": "unknown"})
            with self.assertRaisesRegex(ValueError, "unknown Guardian"):
                access.before_handoff(cfg, commit)

    def test_unready_listener_cannot_trigger_release_or_handoff_without_a_known_gap(self):
        with patch.object(loop, "status", return_value={}), patch.object(loop, "listener_check") as replace:
            v = {**self.v, "listenerUnready": True, "active": {"active_slot": "a"}}
            with self.assertRaisesRegex(ValueError, "verified fixed transport"):
                loop.decide({}, v, {"followsActivation": False}, {}, None)
            self.assertEqual(loop.decide({}, v, {"followsActivation": True}, {}, None)["next"], paths.ACTION)
            self.policies.append(self.declaration()["grant"])
            with self.assertRaisesRegex(ValueError, "no repairable"):
                loop.decide({}, v, {"followsActivation": True}, {}, None)
            replace.assert_not_called()
