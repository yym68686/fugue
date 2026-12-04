from copy import deepcopy
from unittest import TestCase

from scripts import prepare_observation_worker_diagnostic_wiring as wiring


def standby_manifest():
    return {"apiVersion": "release.fugue.dev/v2", "kind": "ComponentResourceSet", "items": [
        {"kind": "Deployment", "metadata": {"name": wiring.WORKER, "namespace": "fugue-system"},
         "spec": {"template": {"spec": {
             "serviceAccountName": wiring.WORKER, "automountServiceAccountToken": False,
             "securityContext": {"runAsNonRoot": True, "runAsUser": wiring.UID, "runAsGroup": wiring.UID,
                                 "seccompProfile": {"type": "RuntimeDefault"}},
             "containers": [{"name": wiring.CONTAINER, "image": "registry.example/worker:build-placeholder",
                             "env": [{"name": "EXAMPLE_DSN", "valueFrom": {
                                 "secretKeyRef": {"name": "test-database", "key": "dsn"}}}],
                             "volumeMounts": [{"name": "worker-policy", "mountPath": "/etc/worker-policy", "readOnly": True}],
                             "readinessProbe": {"httpGet": {"path": "/readyz", "port": "metrics"}, "timeoutSeconds": 3},
                             "livenessProbe": {"httpGet": {"path": "/healthz", "port": "metrics"}, "timeoutSeconds": 3},
                             "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                                 "capabilities": {"drop": ["ALL"]}}}],
             "volumes": [{"name": "worker-policy", "configMap": {"name": "test-policy"}}],
         }}}},
        {"kind": "ServiceAccount", "metadata": {"name": wiring.WORKER, "namespace": "fugue-system"},
         "automountServiceAccountToken": False},
    ]}


class WorkerWiringTest(TestCase):
    def setUp(self):
        self.standby = standby_manifest()
        self.options = {
            "renewer_image": "registry.example/test-renewer@sha256:" + "f" * 64,
            "trust": "diagnostic-public-roots-r1",
            "origin": "https://fugue-observation-identity.fugue-system.svc:8443",
        }

    @staticmethod
    def spec(resource_set):
        return next(obj for obj in resource_set["items"] if obj["kind"] == "Deployment")["spec"]["template"]["spec"]

    def test_helper_has_no_database_or_inventory_auth_and_worker_has_no_enrollment_token(self):
        standby_spec = deepcopy(self.spec(self.standby))
        result = wiring.prepare(self.standby, **self.options)
        self.assertEqual(standby_spec, self.spec(self.standby))
        self.assertEqual([i["kind"] for i in self.standby["items"]], [i["kind"] for i in result["items"]])
        spec = self.spec(result)
        self.assertIs(spec["automountServiceAccountToken"], False)
        self.assertFalse(spec.get("initContainers"))
        self.assertEqual(spec["securityContext"]["fsGroup"], wiring.UID)
        worker, renewer = spec["containers"]
        self.assertEqual(worker["image"], standby_spec["containers"][0]["image"])
        self.assertEqual(worker["readinessProbe"], standby_spec["containers"][0]["readinessProbe"])
        self.assertEqual(worker["livenessProbe"], standby_spec["containers"][0]["livenessProbe"])
        self.assertEqual(worker["env"][:len(standby_spec["containers"][0]["env"])], standby_spec["containers"][0]["env"])
        self.assertNotIn("env", renewer)
        self.assertNotIn("envFrom", renewer)
        self.assertNotIn("readinessProbe", renewer)
        self.assertEqual(renewer["image"], self.options["renewer_image"])
        worker_mounts = {m["name"]: m for m in worker["volumeMounts"]}
        renewer_mounts = {m["name"]: m for m in renewer["volumeMounts"]}
        self.assertEqual(set(renewer_mounts), {"passive-asn-bundle", "passive-asn-enrollment", "passive-asn-trust"})
        self.assertNotIn("passive-asn-enrollment", worker_mounts)
        self.assertNotIn("passive-asn-inventory", worker_mounts)
        self.assertIs(worker_mounts["passive-asn-bundle"]["readOnly"], True)
        self.assertIs(renewer_mounts["passive-asn-bundle"]["readOnly"], False)
        self.assertTrue(all(mounts["passive-asn-trust"]["readOnly"] for mounts in (worker_mounts, renewer_mounts)))
        self.assertNotEqual(worker_mounts["passive-asn-trust"]["mountPath"], worker_mounts["passive-asn-bundle"]["mountPath"])
        projections = {v["name"]: v["projected"]["sources"][0]["serviceAccountToken"]
                       for v in spec["volumes"] if v.get("projected") and "serviceAccountToken" in v["projected"]["sources"][0]}
        self.assertEqual(projections["passive-asn-enrollment"]["audience"], wiring.AUDIENCE)
        self.assertEqual(set(projections), {"passive-asn-enrollment"})
        self.assertIn({"name": wiring.SHADOW + "MODE", "value": "enrollment-only"}, worker["env"])

    def test_comparison_opt_in_mounts_inventory_only_in_the_main_worker(self):
        spec = self.spec(wiring.prepare(self.standby, **self.options, with_inventory=True))
        worker, renewer = spec["containers"]
        inventory = next(v for v in spec["volumes"] if v["name"] == "passive-asn-inventory")
        self.assertNotIn("audience", inventory["projected"]["sources"][0]["serviceAccountToken"])
        self.assertIn(wiring.mount(inventory["name"], wiring.KUBE_DIR), worker["volumeMounts"])
        self.assertNotIn(inventory["name"], {m["name"] for m in renewer["volumeMounts"]})
        self.assertNotIn("passive-asn-enrollment", {m["name"] for m in worker["volumeMounts"]})
        self.assertIn({"name": wiring.SHADOW + "MODE", "value": "compare"}, worker["env"])

    def test_comparison_derives_from_the_exact_enrollment_predecessor(self):
        enrolled = wiring.prepare(self.standby, **self.options)
        original = deepcopy(enrolled)
        self.assertEqual(wiring.prepare_comparison(self.standby, enrolled, **self.options),
                         wiring.prepare(self.standby, with_inventory=True, **self.options))
        self.assertEqual(original, enrolled)
        for change in (
            lambda obj: obj["items"].append({"kind": "RoleBinding"}),
            lambda obj: self.spec(obj)["containers"][1]["args"].append("--extra"),
            lambda obj: self.spec(obj)["containers"][0]["env"].clear(),
        ):
            drift = deepcopy(enrolled)
            change(drift)
            with self.assertRaisesRegex(ValueError, "exact enrollment-only predecessor"):
                wiring.prepare_comparison(self.standby, drift, **self.options)

    def test_rejects_unbound_transport_and_inherited_token(self):
        for update in ({"renewer_image": "test-renewer:latest"}, {"trust": "../ca"},
                       {"origin": self.options["origin"] + "/"}, {"origin": "https://example.test:8443"}):
            with self.subTest(update=update), self.assertRaises(ValueError):
                wiring.prepare(self.standby, **{**self.options, **update})
        for change in (
            lambda s: s.update(automountServiceAccountToken=True),
            lambda s: s.update(shareProcessNamespace=True),
            lambda s: s.update(initContainers=[{"name": "init"}]),
            lambda s: s["volumes"].append({"name": "duplicate", "projected": {"sources": [{"serviceAccountToken": {}}]}}),
            lambda s: s["containers"][0]["volumeMounts"].append({"name": "outside", "mountPath": "/var/run"}),
            lambda s: s["containers"][0]["securityContext"].update(runAsUser=0),
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                resource_set = deepcopy(self.standby)
                change(self.spec(resource_set))
                wiring.prepare(resource_set, **self.options)
