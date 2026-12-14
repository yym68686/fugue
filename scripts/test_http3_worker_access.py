import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts.http3_worker_access import main, verify_access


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

    def test_live_check_requires_the_pinned_pair_and_complete_policy_inventory(self):
        front = {"metadata": {"uid": "f", "labels": self.front}}
        worker = {"metadata": {"uid": "w", "labels": self.worker},
                  "spec": {"containers": [{"name": "caddy", "ports": [
                      {"hostPort": n, "containerPort": n} for n in (8080, 8443)]}]}}
        ds = {"kind": "DaemonSet", "spec": {"template": {"spec": {
            "nodeSelector": {"kubernetes.io/hostname": "one"}}}}}
        pods = {"items": [front, worker]}
        policies = {"metadata": {}, "items": [self.tcp]}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "ingress.json").write_text(json.dumps({"frontUID": "f", "workerUID": "w"}))
            (root / "resources.json").write_text(json.dumps({"items": [ds, self.udp]}))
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
