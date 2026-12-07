import json
from pathlib import Path
import subprocess
import unittest


ROOT = Path(__file__).resolve().parents[1]
LABEL = "fugue.pro/log-courier-probe"
NS = "fugue-log-courier-probe-1"


def objects(stage, direction):
    argv = ["jq", "-nc"]
    for name, value in dict(ns=NS, stage=stage, direction=direction, node="fixture-node",
                            image="fixture-image", address="10.42.1.8:19443",
                            serveScript="serve", fetchScript="fetch").items():
        argv += ["--arg", name, value]
    argv += ["--argjson", "args", '["fixture"]', "-f", "scripts/log_courier_probe_objects.jq"]
    return json.loads(subprocess.check_output(argv, cwd=ROOT))


class LogCourierProbeTests(unittest.TestCase):
    def test_fixture_has_bounded_resources_and_no_default_connectivity(self):
        quota, default = objects("base", "forward")
        self.assertEqual(quota["kind"], "ResourceQuota")
        for field in ("count/services", "persistentvolumeclaims", "count/jobs.batch"):
            self.assertEqual(quota["spec"]["hard"][field], "0")
        self.assertEqual(default["spec"], {"podSelector": {}, "policyTypes": ["Ingress", "Egress"]})

    def test_each_direction_has_a_separate_tokenless_private_pair(self):
        for direction in ("forward", "return"):
            with self.subTest(direction=direction):
                ingress, egress, sender = objects("serve", direction)
                receiver, = objects("fetch", direction)
                local, peer = f"serve-{direction}", f"fetch-{direction}"
                for resource in (ingress, egress, sender, receiver):
                    self.assertEqual(resource["metadata"]["namespace"], NS)
                self.assertEqual(ingress["spec"], {
                    "podSelector": {"matchLabels": {LABEL: local}}, "policyTypes": ["Ingress"],
                    "ingress": [{"from": [{"podSelector": {"matchLabels": {LABEL: peer}}}],
                                 "ports": [{"protocol": "TCP", "port": 19443}]}],
                })
                self.assertEqual(egress["spec"], {
                    "podSelector": {"matchLabels": {LABEL: peer}}, "policyTypes": ["Egress"],
                    "egress": [{"to": [{"podSelector": {"matchLabels": {LABEL: local}}}],
                                "ports": [{"protocol": "TCP", "port": 19443}]}],
                })
                for name, pod in ((local, sender), (peer, receiver)):
                    self.assertEqual(pod["kind"], "Pod")
                    spec = pod["spec"]
                    self.assertFalse(spec["automountServiceAccountToken"])
                    self.assertFalse(spec.get("hostNetwork", False))
                    self.assertNotIn("serviceAccountName", spec)
                    self.assertEqual(spec["activeDeadlineSeconds"], 150)
                    self.assertTrue(spec["securityContext"]["runAsNonRoot"])
                    self.assertEqual(pod["metadata"]["labels"], {LABEL: name})
                    self.assertEqual(spec["nodeSelector"]["kubernetes.io/hostname"], "fixture-node")
                    for vol in spec["volumes"]:
                        self.assertLessEqual(vol.keys(), {"name", "secret", "configMap", "emptyDir"})
                    self.assertEqual(spec["volumes"][0]["secret"]["secretName"], name)
                    self.assertTrue(spec["containers"][0]["securityContext"]["readOnlyRootFilesystem"])
                self.assertEqual(receiver["spec"]["containers"][0]["command"][-2:],
                                 ["10.42.1.8:19443", "fixture"])
