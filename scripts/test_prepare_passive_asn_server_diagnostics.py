from copy import deepcopy
import unittest

from scripts import prepare_passive_asn_server_diagnostics as wiring


def fixture():
    meta = {"name": "test-edge", "namespace": "test-system"}
    return {"apiVersion": "release.fugue.dev/v2", "kind": "ComponentResourceSet", "items": [
        {"apiVersion": "apps/v1", "kind": "DaemonSet", "metadata": dict(meta), "spec": {"selector": {"matchLabels": {"example": "edge"}},
         "template": {"metadata": {"labels": {"example": "edge"}}, "spec": {
            "serviceAccountName": "test-edge", "automountServiceAccountToken": False,
            "containers": [{"name": "dns", "image": "registry.example/edge:build-source",
                            "ports": [{"name": "dns-udp", "containerPort": 53, "protocol": "UDP"}],
                            "readinessProbe": {"tcpSocket": {"port": 53}},
                            "volumeMounts": [{"name": "data", "mountPath": "/var/lib/edge"}],
                            "securityContext": {"allowPrivilegeEscalation": False}}],
            "volumes": [{"name": "data", "hostPath": {"path": "/var/lib/edge"}}],
         }}}},
        {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": dict(meta), "automountServiceAccountToken": False},
        {"apiVersion": "v1", "kind": "Service", "metadata": dict(meta), "spec": {"selector": {"example": "edge"}, "ports": [{"port": 53}]}},
    ]}


class ServerDiagnosticWiringTest(unittest.TestCase):
    def setUp(self):
        self.options = dict(kind="DaemonSet", workload="test-edge", container="dns", role="dns", account="test-edge",
                            renewer_image="registry.example/diagnostics@sha256:" + "7" * 64,
                            trust="test-public-roots", origin="https://fugue-observation-identity.test-system.svc:8443")

    @staticmethod
    def spec(resources):
        return resources["items"][0]["spec"]["template"]["spec"]

    def test_only_sidecar_receives_audience_token_and_writes_private_volume(self):
        before = fixture()
        result = wiring.prepare(before, **self.options)
        old, new = self.spec(before), self.spec(result)
        self.assertEqual(before, fixture())
        self.assertEqual(before["items"][1:], result["items"][1:])
        self.assertEqual(before["items"][0]["spec"]["selector"], result["items"][0]["spec"]["selector"])
        self.assertEqual(old["containers"][0]["readinessProbe"], new["containers"][0]["readinessProbe"])
        self.assertEqual(old["containers"][0]["image"], new["containers"][0]["image"])
        self.assertEqual(old["volumes"], new["volumes"][:1])
        self.assertEqual(new["securityContext"]["fsGroup"], wiring.UID)
        main, helper = new["containers"]
        self.assertEqual(main["ports"][-1], {"name": wiring.PORT_NAME, "protocol": "TCP", "containerPort": wiring.PORT})
        self.assertEqual(helper["securityContext"]["runAsUser"], wiring.UID)
        self.assertIn("--share-server-bundle-with-pod-group", helper["args"])
        self.assertNotIn("readinessProbe", helper)
        self.assertNotIn("ports", helper)
        self.assertEqual([m["name"] for m in main["volumeMounts"]], ["data", "passive-asn-bundle", "passive-asn-trust"])
        self.assertTrue(main["volumeMounts"][-2]["readOnly"])
        self.assertEqual([m["name"] for m in helper["volumeMounts"]],
                         ["passive-asn-bundle", "passive-asn-trust", "passive-asn-enrollment"])
        self.assertFalse(helper["volumeMounts"][0]["readOnly"])
        token = new["volumes"][-1]["projected"]["sources"][0]["serviceAccountToken"]
        self.assertEqual(token, {"audience": wiring.AUDIENCE, "expirationSeconds": 600, "path": "token"})

    def test_rejects_default_account_host_network_conflicts_and_existing_group(self):
        base = fixture()
        for field, value in (("serviceAccountName", "default"), ("hostNetwork", True),
                             ("automountServiceAccountToken", True), ("securityContext", {"fsGroup": 1})):
            obj = deepcopy(base)
            self.spec(obj)[field] = value
            with self.assertRaises(ValueError):
                wiring.prepare(obj, **self.options)
        for key, addition in (("ports", {"containerPort": 80, "hostPort": wiring.PORT}),
                              ("volumeMounts", {"name": "other", "mountPath": "/var/run/fugue-passive-asn"}),
                              ("env", {"name": wiring.PREFIX + "PORT", "value": "12345"})):
            obj = deepcopy(base)
            self.spec(obj)["containers"][0].setdefault(key, []).append(addition)
            with self.assertRaises(ValueError):
                wiring.prepare(obj, **self.options)
        with self.assertRaises(ValueError):
            wiring.prepare(wiring.prepare(base, **self.options), **self.options)
