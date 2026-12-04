from copy import deepcopy
import json
from pathlib import Path
import unittest

from scripts import passive_asn_backend_policy as network
from scripts import prepare_passive_asn_server_diagnostics as wiring


class BackendPolicyTest(unittest.TestCase):
    def setUp(self):
        original = json.loads(Path("deploy/releases/edge-client-dns-de-h/resources.json").read_text())
        workload = next(obj for obj in original["items"] if obj["kind"] == "DaemonSet")
        meta = workload["metadata"]
        meta["uid"] = "disposable-backend-uid"
        result = wiring.prepare(original, kind="DaemonSet", workload=meta["name"], container="dns", role="dns",
                                account=meta["name"], renewer_image="registry.example/identity@sha256:" + "a" * 64,
                                trust="public-diagnostic-roots",
                                origin=f"https://fugue-observation-identity.{meta['namespace']}.svc:8443")
        self.forward = next(obj for obj in result["items"] if obj["kind"] == "DaemonSet")
        self.pod = {"metadata": {"namespace": meta["namespace"],
                                 "labels": dict(workload["spec"]["selector"]["matchLabels"]),
                                 "ownerReferences": [{"kind": "DaemonSet", "name": meta["name"],
                                                      "uid": meta["uid"], "controller": True}]},
                    "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}

    def plan(self, policies=(), pods=None, role="dns"):
        return network.plan(self.forward, policies, [self.pod] if pods is None else pods, role=role)

    def policy(self, selector, **spec):
        return {"metadata": {"namespace": self.pod["metadata"]["namespace"]},
                "spec": {"podSelector": selector, **spec}}

    def test_real_dns_template_retains_public_ports_and_restricts_only_diagnostics(self):
        spec = self.plan()["spec"]
        self.assertEqual(spec["policyTypes"], ["Ingress"])
        self.assertNotIn("egress", spec)
        self.assertEqual(spec["podSelector"], self.forward["spec"]["selector"])
        public, diagnostic = spec["ingress"]
        self.assertEqual(public, {"ports": [{"protocol": "TCP", "port": 53}, {"protocol": "TCP", "port": 7834},
                                            {"protocol": "UDP", "port": 53}]})
        self.assertEqual(diagnostic["ports"], [{"protocol": "TCP", "port": 9443}])
        self.assertIn("podSelector", diagnostic["from"][0])
        self.assertNotIn("namespaceSelector", diagnostic["from"][0])
        self.assertTrue(network.selects(diagnostic["from"][0]["podSelector"], network.WORKER_LABELS))
        self.assertFalse(network.selects(diagnostic["from"][0]["podSelector"], self.pod["metadata"]["labels"]))

    def test_front_contract_includes_health_and_both_public_ports(self):
        main = self.forward["spec"]["template"]["spec"]["containers"][0]
        main["ports"] = [{"containerPort": p} for p in (80, 443, 7831)] + [main["ports"][-1]]
        self.assertEqual(self.plan(role="front")["spec"]["ingress"][0]["ports"],
                         [{"protocol": "TCP", "port": number} for number in (80, 443, 7831)])
        with self.assertRaisesRegex(ValueError, "business listeners"):
            main["ports"].append({"containerPort": 9000})
            self.plan(role="front")

    def test_refuses_default_or_additive_ingress_even_if_only_current_pod_matches(self):
        self.pod["metadata"]["labels"]["runtime-only"] = "true"
        for selector in ({}, {"matchLabels": {"runtime-only": "true"}},
                         {"matchExpressions": [{"key": "missing", "operator": "NotIn", "values": ["other"]}]}):
            with self.subTest(selector=selector), self.assertRaisesRegex(ValueError, "additive ingress"):
                self.plan([self.policy(selector)])
        self.plan([self.policy({}, policyTypes=["Egress"]),
                   self.policy({"matchLabels": {"app.kubernetes.io/component": "other"}})])

    def test_refuses_missing_unready_or_misowned_backend(self):
        with self.assertRaisesRegex(ValueError, "single currently serving"):
            self.plan(pods=[])
        for field, replacement in (("status", {}), ("spec", {"hostNetwork": True})):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "unverified Pod"):
                self.plan(pods=[{**self.pod, field: replacement}])
        another = deepcopy(self.pod)
        another["metadata"]["ownerReferences"][0]["uid"] = "not-the-daemonset"
        with self.assertRaisesRegex(ValueError, "unverified Pod"):
            self.plan(pods=[another, self.pod])
