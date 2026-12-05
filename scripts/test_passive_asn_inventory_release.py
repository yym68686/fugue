from copy import deepcopy
import json
from uuid import UUID
import unittest
from unittest.mock import patch

from scripts import passive_asn_inventory_release as release
from scripts.provision_observation_worker_database import ProvisionError


def uid(value):
    return str(UUID(int=value))


ENROLLMENT = {
    "schema": "fugue.passive-asn-observer-enrollment/v1",
    "clusterUID": uid(1), "namespaceUID": uid(2),
    "worker": {"accountUID": uid(3), "workloadUID": uid(4), "revision": "1" * 40,
               "image": "ghcr.io/yym68686/fugue-observation-worker@sha256:" + "1" * 64},
    "rollback": {"revision": "2" * 40, "image": "ghcr.io/yym68686/fugue-observation-worker@sha256:" + "2" * 64},
}
NAMESPACE = release.gate.NAMESPACE


class Cluster:
    config = {"namespace": NAMESPACE}

    def __init__(self):
        self.objects = {}
        self.operations = []
        self.account_uid = uid(3)
        self.cluster_uid = uid(1)
        self.lose_response = ""
        self.racing_update = ""

    def get(self, kind, name, optional=False):
        if kind == "namespace":
            return {"metadata": {"name": name, "uid": self.cluster_uid if name == "kube-system" else uid(2)},
                    "status": {"phase": "Active"}}
        if kind == "serviceaccount":
            return {"kind": "ServiceAccount", "automountServiceAccountToken": False,
                    "metadata": {"name": name, "namespace": NAMESPACE, "uid": self.account_uid}}
        assert optional
        return deepcopy(self.objects.get((kind, name)))

    def kube(self, op, *args, body):
        body = json.loads(body)
        kind = body["kind"]
        if kind == "SubjectAccessReview":
            attrs = body["spec"]["resourceAttributes"]
            types = {key[0] for key in self.objects}
            listed = ("rolebinding" in types and attrs.get("namespace") == NAMESPACE and attrs["verb"] == "list"
                      and attrs["resource"] in {"services", "pods", "endpointslices"})
            node = ("clusterrolebinding" in types and attrs["verb"] == "get" and attrs["resource"] == "nodes"
                    and attrs.get("name") in {"test-east", "test-west"})
            return json.dumps({**body, "status": {"allowed": listed or node, "evaluationError": ""}})
        if op == "create":
            self.operations.append(("create", kind))
            assert args == ("-f", "-", "-o", "json")
            meta = body["metadata"]
            key = (kind.lower(), meta["name"])
            assert key not in self.objects
            meta.update(uid=uid(len(self.operations) + 10), resourceVersion="1")
            for subject in body.get("subjects", []):
                subject["apiGroup"] = ""
            self.objects[key] = body
            if kind == self.lose_response:
                raise ProvisionError("lost reply after create")
            return json.dumps(body)
        assert op == "delete" and args[0] == "--raw" and args[2:] == ("-f", "-")
        suffix = args[1].removeprefix(release.RBAC).split("/")
        name, plural = suffix[-1], suffix[-2]
        key = (plural.removesuffix("s"), name)
        old = self.objects[key]
        self.operations.append(("delete", old["kind"]))
        expected_path = (["", "namespaces", NAMESPACE, plural, name] if "namespace" in old["metadata"]
                         else ["", plural, name])
        assert suffix == expected_path
        if old["kind"] == self.racing_update:
            old["metadata"]["resourceVersion"] = "2"
        if body != {"apiVersion": "v1", "kind": "DeleteOptions",
                    "preconditions": {k: old["metadata"][k] for k in ("uid", "resourceVersion")}}:
            raise ProvisionError("conflict")
        del self.objects[key]
        return "{}"


class InventoryReleaseTest(unittest.TestCase):
    def setUp(self):
        self.cluster = Cluster()
        self.atom = release.InventoryRelease(self.cluster, ENROLLMENT, ["test-east", "test-west"], "3" * 40)

    def test_creates_and_rechecks_only_exact_resources_then_revokes_bindings_first(self):
        self.atom.grant()
        self.atom.verify(enabled=True)
        self.assertEqual(self.cluster.operations, [("create", k) for k in
                                                   ("Role", "ClusterRole", "RoleBinding", "ClusterRoleBinding")])
        for obj in self.cluster.objects.values():
            self.assertEqual(obj["metadata"]["annotations"][release.ATOM], "3" * 40 + "/" + uid(3))
        self.atom.compensate()
        self.assertEqual(self.cluster.operations[4:], [("delete", k) for k in
                                                       ("ClusterRoleBinding", "RoleBinding", "ClusterRole", "Role")])
        self.atom.compensate()
        self.assertEqual(self.cluster.objects, {})

    def test_lost_create_response_is_compensated_without_claiming_another_atom(self):
        self.cluster.lose_response = "RoleBinding"
        with self.assertRaisesRegex(ProvisionError, "immediate cleanup found no remaining grant"):
            self.atom.grant()
        self.assertEqual(self.cluster.objects, {})
        self.assertEqual(self.cluster.operations[-3:], [("delete", k) for k in ("RoleBinding", "ClusterRole", "Role")])

    def test_existing_objects_or_account_and_cluster_drift_never_grant(self):
        for change in (
            lambda c: setattr(c, "account_uid", uid(8)),
            lambda c: setattr(c, "cluster_uid", uid(8)),
            lambda c: c.objects.update({("role", self.atom.objects[0]["metadata"]["name"]): {}}),
        ):
            with self.subTest(change=change):
                cluster = Cluster()
                atom = release.InventoryRelease(cluster, ENROLLMENT, ["test-east"], "3" * 40)
                change(cluster)
                with self.assertRaises((ProvisionError, ValueError)):
                    atom.grant()
                self.assertEqual(cluster.operations, [])

    def test_rollback_revokes_own_objects_even_if_account_changes_but_does_not_certify(self):
        self.atom.grant()
        self.cluster.account_uid = uid(9)
        with self.assertRaisesRegex(ValueError, "dedicated"):
            self.atom.compensate()
        self.assertEqual(self.cluster.objects, {})

    def test_changed_resource_or_compare_and_swap_race_leaves_unproven_revocation(self):
        for change in ("owner", "rules", "race"):
            with self.subTest(change=change):
                cluster = Cluster()
                atom = release.InventoryRelease(cluster, ENROLLMENT, ["test-east", "test-west"], "3" * 40)
                atom.grant()
                key = next(key for key in cluster.objects if key[0] == "clusterrolebinding")
                target = cluster.objects[key]
                if change == "owner":
                    target["metadata"]["annotations"][release.ATOM] = "different"
                elif change == "rules":
                    target["subjects"].append({"kind": "User", "name": "somebody"})
                else:
                    cluster.racing_update = "ClusterRoleBinding"
                with self.assertRaisesRegex(ProvisionError, "unproven for ClusterRoleBinding"):
                    atom.compensate()
                self.assertEqual(cluster.objects, {key: target})

    def test_failed_effective_postflight_leaves_no_grants(self):
        check = self.atom.effective

        def reject_enabled(enabled):
            if enabled:
                raise ValueError("unexpected rights")
            return check(enabled)

        with patch.object(self.atom, "effective", side_effect=reject_enabled):
            with self.assertRaisesRegex(ProvisionError, "immediate cleanup found no remaining grant"):
                self.atom.grant()
        self.assertEqual(self.cluster.objects, {})
