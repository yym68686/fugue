import json
import subprocess
import unittest


class StandbyObjectsTest(unittest.TestCase):
    def test_no_log_source_service_or_backend_is_attached(self):
        values = {
            "system": "fixture-system", "receiver": "fixture-receiver",
            "scope": "fixture-app", "job": "fixture-receiver-idle",
            "selectorKey": "example.org/standby", "node": "fixture-node",
            "nodeUID": "node-uid", "pvcUID": "pvc-uid", "leaseUID": "lease-uid",
            "revision": "a" * 40, "image": "registry.example/agent@sha256:" + "a" * 64,
            "apiIP": "10.43.0.1", "endpointIP": "192.0.2.1",
        }
        args = [arg for key, value in values.items() for arg in ("--arg", key, value)]
        raw = subprocess.check_output(
            ["jq", "-nc", *args, "-f", "scripts/log_receiver_standby_objects.jq"], text=True
        )
        policy, job = map(json.loads, raw.splitlines())
        self.assertEqual((policy["kind"], job["kind"]), ("NetworkPolicy", "Job"))
        spec = job["spec"]["template"]["spec"]
        self.assertEqual(policy["spec"]["podSelector"]["matchLabels"], job["spec"]["template"]["metadata"]["labels"])
        self.assertEqual(set(policy["spec"]["policyTypes"]), {"Ingress", "Egress"})
        self.assertFalse(policy["spec"].get("ingress"))
        self.assertEqual(
            [(rule["to"][0]["ipBlock"]["cidr"], rule["ports"][0]["port"]) for rule in policy["spec"]["egress"]],
            [("10.43.0.1/32", 443), ("192.0.2.1/32", 6443)],
        )
        self.assertEqual(spec["serviceAccountName"], values["receiver"])
        self.assertEqual(spec["nodeSelector"], {"kubernetes.io/hostname": values["node"]})
        for flag in ("hostNetwork", "hostPID", "hostIPC"):
            self.assertFalse(spec.get(flag))
        self.assertEqual(job["spec"]["backoffLimit"], 0)
        self.assertLessEqual(job["spec"]["activeDeadlineSeconds"], 210)
        self.assertNotIn("hostPath", json.dumps(spec["volumes"]))
        self.assertEqual(len(spec["containers"]), 1)
        container = spec["containers"][0]
        self.assertEqual(container["image"], values["image"])
        self.assertEqual(container["securityContext"], {
            "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
            "capabilities": {"drop": ["ALL"]},
        })
        mounts = {item["name"]: item for item in container["volumeMounts"]}
        self.assertEqual(mounts["checkpoint"]["subPath"], values["job"])
        self.assertTrue(mounts["empty-cri"]["readOnly"])
        env = {item["name"]: item.get("value") for item in container["env"]}
        self.assertEqual(env["FUGUE_TELEMETRY_LOG_CHECKPOINT_NAME"], values["receiver"])
        self.assertIn("mkdir -m 0700 /checkpoint/cursor", container["command"][2])
        self.assertEqual(env["FUGUE_TELEMETRY_LOG_CHECKPOINT_DIRECTORY"], "/checkpoint/cursor")
        self.assertEqual(env["FUGUE_TELEMETRY_LOG_SPOOL_DIRECTORY"], "/checkpoint/cursor/spool")
        self.assertEqual(env["FUGUE_TELEMETRY_LOG_NODE_ROOT"], "/empty-cri")
        self.assertNotIn("FUGUE_TELEMETRY_LOG_OTHER_NODES_VIA_API", env)
        self.assertEqual(env["FUGUE_OBSERVABILITY_KUBERNETES_LOG_NAMESPACES"], values["scope"])
        self.assertEqual(env["FUGUE_TELEMETRY_AGENT_BIND_ADDR"], "127.0.0.1:7834")
        self.assertEqual(env["FUGUE_OBSERVABILITY_LOKI_URL"], "http://127.0.0.1:1")


if __name__ == "__main__":
    unittest.main()
