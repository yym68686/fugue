from copy import deepcopy
import unittest

from scripts import check_passive_asn_backend_stage as stage
from scripts import test_prepare_passive_asn_server_diagnostics as fixture


class BackendStageTest(unittest.TestCase):
    def fixture(self, role):
        previous = fixture.fixture()
        base, account, _ = previous["items"]
        namespace = base["metadata"]["namespace"]
        labels = {"app.kubernetes.io/component": "test-edge"}
        spec = base["spec"]["template"]["spec"]
        base["spec"]["selector"] = {"matchLabels": labels}
        base["spec"]["template"]["metadata"]["labels"] = labels
        spec["containers"][0]["name"] = stage.CONTAINERS[role]
        spec["containers"][0]["ports"] = [{"protocol": protocol, "containerPort": port}
                                           for protocol, port in sorted(stage.network.BUSINESS_PORTS[role])]
        if role == "front":
            del spec["serviceAccountName"]
            previous["items"].remove(account)
            account = None
        else:
            account = deepcopy(account)
            account["metadata"]["uid"] = "fixture-account"
        daemonset = deepcopy(base)
        daemonset["metadata"].update(uid="fixture-daemonset", generation=4)
        daemonset["status"] = {"observedGeneration": 4, "desiredNumberScheduled": 1,
                               "numberReady": 1, "updatedNumberScheduled": 1}
        pods = [{"metadata": {"namespace": namespace, "labels": labels, "ownerReferences": [
                    {"kind": "DaemonSet", "name": base["metadata"]["name"], "uid": "fixture-daemonset", "controller": True}]},
                 "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}]
        revision = "a" * 40
        image = "ghcr.io/yym68686/fugue-observation-identity@sha256:" + "b" * 64
        issuer = {"kind": "Deployment", "metadata": {"name": stage.ISSUER, "namespace": namespace, "uid": "fixture-issuer", "generation": 2,
                               "annotations": {"fugue.pro/production-config-sha": revision}},
                  "status": {"observedGeneration": 2, "replicas": 1, "readyReplicas": 1, "updatedReplicas": 1},
                  "spec": {"template": {"spec": {
                      "containers": [{"name": "observation-identity", "image": image}],
                      "volumes": [{"name": "bindings", "configMap": {"name": stage.enrollment.WORKER_V2_BINDINGS}}],
                  }}}}
        trust = {"kind": "ConfigMap", "metadata": {"name": stage.TRUST, "namespace": namespace, "uid": "fixture-trust"},
                 "immutable": True, "data": {key: "-----BEGIN CERTIFICATE-----" for key in ("diagnostic-ca.crt", "issuer-tls-ca.crt")}}
        declaration = {"schema": "fugue.passive-asn-backend-stage/v1", "role": role,
                       "issuerRevision": revision, "renewerImage": image}
        return previous, declaration, daemonset, pods, [], account, issuer, trust

    def test_only_reviewed_wiring_and_the_private_ingress_policy_are_allowed(self):
        for role in ("dns", "front"):
            with self.subTest(role=role):
                previous, *state = self.fixture(role)
                desired, evidence = stage.plan(previous, *state)
                self.assertEqual(stage.verify(previous, desired, *state), evidence)
                self.assertEqual([obj for obj in previous["items"] if obj["kind"] == "Service"],
                                 [obj for obj in desired["items"] if obj["kind"] == "Service"])
                account = next(obj for obj in desired["items"] if obj["kind"] == "ServiceAccount")
                self.assertFalse(account["automountServiceAccountToken"])
                for kind in ("Service", "NetworkPolicy"):
                    bad = deepcopy(desired)
                    next(obj for obj in bad["items"] if obj["kind"] == kind)["spec"].clear()
                    with self.assertRaisesRegex(ValueError, "beyond the reviewed diagnostic wiring"):
                        stage.verify(previous, bad, *state)

    def test_rejects_a_stale_issuer_or_additive_policy(self):
        previous, declaration, daemonset, pods, _, account, issuer, trust = self.fixture("dns")
        bad = deepcopy(issuer)
        bad["status"]["updatedReplicas"] = 0
        with self.assertRaisesRegex(ValueError, "verified deployed issuer"):
            stage.plan(previous, declaration, daemonset, pods, [], account, bad, trust)
        existing = {"metadata": {"namespace": daemonset["metadata"]["namespace"]},
                    "spec": {"podSelector": {}}}
        with self.assertRaisesRegex(ValueError, "additive ingress"):
            stage.plan(previous, declaration, daemonset, pods, [existing], account, issuer, trust)

    def test_component_resource_set_is_strictly_identity_ordered(self):
        for role in ("dns", "front"):
            with self.subTest(role=role):
                previous, *state = self.fixture(role)
                previous["items"] = [obj for obj in previous["items"] if obj["kind"] != "Service"]
                desired, evidence = stage.plan(previous, *state)
                self.assertEqual([obj["kind"] for obj in desired["items"]],
                                 ["DaemonSet", "NetworkPolicy", "ServiceAccount"])
                self.assertEqual(stage.verify(previous, desired, *state), evidence)
                desired["items"][1:] = reversed(desired["items"][1:])
                with self.assertRaisesRegex(ValueError, "beyond the reviewed diagnostic wiring"):
                    stage.verify(previous, desired, *state)
