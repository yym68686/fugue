import json
from pathlib import Path
import subprocess
import unittest


ROOT = Path(__file__).resolve().parents[1]
NS = "fugue-cold-synthetic-1"
LABEL = "fugue.pro/cold-copy-synthetic"


class SyntheticColdCopyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        args = ["jq", "-nc"]
        for name, value in {"ns": NS, "source": "synthetic-node", "image": "synthetic-image",
                            "api": "10.43.0.1", "endpoint": "10.0.0.1"}.items():
            args += ["--arg", name, value]
        objects = subprocess.check_output(
            args + ["--rawfile", "prepare", "scripts/postgres_cold_synthetic_source.sh",
                    "-f", "scripts/postgres_cold_synthetic_objects.jq"],
            cwd=ROOT,
        )
        cls.objects = {(o["kind"], o["metadata"]["name"]): o for o in json.loads(objects)}

    def test_every_resource_is_local_and_no_service_or_ambient_grant(self):
        self.assertTrue(all(o["metadata"]["namespace"] == NS for o in self.objects.values()))
        self.assertEqual({kind for kind, _ in self.objects},
                         {"ResourceQuota", "NetworkPolicy", "ServiceAccount", "Role", "RoleBinding", "Pod"})
        q = self.objects["ResourceQuota", "synthetic-bound"]["spec"]["hard"]
        self.assertEqual((q["persistentvolumeclaims"], q["requests.storage"], q["count/services"]), ("1", "512Mi", "0"))
        for _, name in (key for key in self.objects if key[0] == "Pod"):
            pod = self.objects["Pod", name]["spec"]
            self.assertIn("activeDeadlineSeconds", pod)
            self.assertFalse(pod.get("hostNetwork", False))
            self.assertFalse(pod.get("hostPID", False))
            for vol in pod.get("volumes", []):
                self.assertNotIn("hostPath", vol)
                self.assertNotIn("persistentVolumeClaim", vol)
        source = self.objects["Pod", "cold-copy-source"]["spec"]
        self.assertFalse(source["automountServiceAccountToken"])
        self.assertEqual(source["volumes"], [{"name": "source-data", "emptyDir": {"sizeLimit": "128Mi"}}])
        self.assertIn("listen_addresses=''", source["containers"][0]["command"][2])

    def test_sender_and_receiver_only_share_the_direct_data_port(self):
        policy = lambda name: self.objects["NetworkPolicy", name]["spec"]
        self.assertEqual(policy("synthetic-deny"), {"podSelector": {}, "policyTypes": ["Ingress", "Egress"]})
        for name, direction, local, peer, key in (
            ("direct-copy-fixture", "egress", "source", "receiver", "to"),
            ("receive-copy-fixture", "ingress", "receiver", "source", "from"),
        ):
            self.assertEqual(policy(name), {
                "podSelector": {"matchLabels": {LABEL: local}},
                "policyTypes": [direction.title()],
                direction: [{key: [{"podSelector": {"matchLabels": {LABEL: peer}}}],
                             "ports": [{"port": 8730, "protocol": "TCP"}]}],
            })
        api = policy("fixture-runner-api")
        self.assertEqual(api["podSelector"], {"matchLabels": {LABEL: "runner"}})
        self.assertEqual(api["egress"][0]["to"],
                         [{"ipBlock": {"cidr": "10.0.0.1/32"}}, {"ipBlock": {"cidr": "10.43.0.1/32"}}])

    def test_runner_can_exec_only_the_source_and_not_read_credentials(self):
        rules = self.objects["Role", "synthetic-runner"]["rules"]
        self.assertEqual([rule for rule in rules if "pods/exec" in rule["resources"]], [{
            "apiGroups": [""], "resources": ["pods/exec"], "resourceNames": ["cold-copy-source"], "verbs": ["create"],
        }])
        self.assertEqual([rule["verbs"] for rule in rules if "secrets" in rule["resources"]], [["create", "delete"]])
        self.assertEqual(self.objects["RoleBinding", "synthetic-runner"]["subjects"],
                         [{"kind": "ServiceAccount", "name": "synthetic-runner", "namespace": NS}])
