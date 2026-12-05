from copy import deepcopy
import json
import os
import subprocess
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
JOURNAL_UID = uid(77)


class Cluster:
    config = {"namespace": NAMESPACE}

    def __init__(self):
        self.objects = {}
        self.operations = []
        self.account_uid = uid(3)
        self.cluster_uid = uid(1)
        self.lose_response = ""
        self.racing_update = ""
        self.next_version = 0
        self.delayed_patch = None
        self.delay_binding = False

    def get(self, kind, name, optional=False):
        if kind == "namespace":
            return {"metadata": {"name": name, "uid": self.cluster_uid if name == "kube-system" else uid(2)},
                    "status": {"phase": "Active"}}
        if kind == "serviceaccount":
            return {"kind": "ServiceAccount", "automountServiceAccountToken": False,
                    "metadata": {"name": name, "namespace": NAMESPACE, "uid": self.account_uid}}
        assert optional
        return deepcopy(self.objects.get((kind, name)))

    def kube(self, op, *args, body=None):
        if op == "patch":
            kind, name = args[:2]
            assert args[2:4] == ("--type=json", "-p") and args[5:] == ("-o", "json")
            body = json.loads(args[4])
            if kind == "rolebinding" and self.delay_binding:
                self.delay_binding = False
                self.delayed_patch = (op, args)
                raise ProvisionError("lost PATCH reply")
            obj = self.objects.get((kind, name))
            if obj is None or any(obj["metadata"][test["path"].rsplit("/", 1)[-1]] != test["value"]
                                  for test in body[:-1]):
                raise ProvisionError("binding patch CAS failed")
            assert body[-1]["op"] == "add" and body[-1]["path"] == "/subjects"
            self.next_version += 1
            obj["metadata"]["resourceVersion"] = str(self.next_version)
            obj["subjects"] = body[-1]["value"]
            return json.dumps(obj)
        body = json.loads(body)
        kind = body["kind"]
        if kind == "SubjectAccessReview":
            attrs = body["spec"]["resourceAttributes"]
            types = {key[0] for key, obj in self.objects.items() if obj.get("subjects")}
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
            self.next_version += 1
            meta.update(uid=uid(self.next_version + 10), resourceVersion=str(self.next_version))
            if "subjects" in body:
                assert body["subjects"] == [], "RBAC creates must not grant access"
                body.pop("subjects")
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
            old["metadata"]["resourceVersion"] += "1"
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
        self.atom.grant(JOURNAL_UID, lambda: None)
        self.atom.verify(enabled=True, journal_uid=JOURNAL_UID)
        self.assertEqual(self.cluster.operations, [("create", k) for k in
                                                   ("Role", "ClusterRole", "RoleBinding", "ClusterRoleBinding")])
        for obj in self.cluster.objects.values():
            self.assertEqual(obj["metadata"]["annotations"][release.ATOM], "3" * 40 + "/" + uid(3) + "/" + JOURNAL_UID)
        self.atom.compensate(JOURNAL_UID)
        self.assertEqual(self.cluster.operations[4:], [("delete", k) for k in
                                                       ("ClusterRoleBinding", "RoleBinding", "ClusterRole", "Role")])
        self.atom.compensate(JOURNAL_UID)
        self.assertEqual(self.cluster.objects, {})

    def test_lost_create_response_is_compensated_without_claiming_another_atom(self):
        self.cluster.lose_response = "RoleBinding"
        with self.assertRaisesRegex(ProvisionError, "inventory grant failed"):
            self.atom.grant(JOURNAL_UID, lambda: None)
        self.atom.effective(False)
        self.atom.compensate(JOURNAL_UID)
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
                    atom.grant(JOURNAL_UID, lambda: None)
                self.assertEqual(cluster.operations, [])

    def test_rollback_revokes_own_objects_even_if_account_changes_but_does_not_certify(self):
        self.atom.grant(JOURNAL_UID, lambda: None)
        self.cluster.account_uid = uid(9)
        with self.assertRaisesRegex(ValueError, "dedicated"):
            self.atom.compensate(JOURNAL_UID)
        self.assertEqual(self.cluster.objects, {})

    def test_changed_resource_or_compare_and_swap_race_leaves_unproven_revocation(self):
        for change in ("owner", "rules", "race"):
            with self.subTest(change=change):
                cluster = Cluster()
                atom = release.InventoryRelease(cluster, ENROLLMENT, ["test-east", "test-west"], "3" * 40)
                atom.grant(JOURNAL_UID, lambda: None)
                key = next(key for key in cluster.objects if key[0] == "clusterrolebinding")
                target = cluster.objects[key]
                if change == "owner":
                    target["metadata"]["annotations"][release.ATOM] = "different"
                elif change == "rules":
                    target["subjects"].append({"kind": "User", "name": "somebody"})
                else:
                    cluster.racing_update = "ClusterRoleBinding"
                with self.assertRaisesRegex(ProvisionError, "unproven for ClusterRoleBinding"):
                    atom.compensate(JOURNAL_UID)
                self.assertEqual(cluster.objects, {key: target})

    def test_failed_effective_postflight_leaves_no_grants(self):
        check = self.atom.effective

        def reject_enabled(enabled):
            if enabled:
                raise ValueError("unexpected rights")
            return check(enabled)

        with patch.object(self.atom, "effective", side_effect=reject_enabled):
            with self.assertRaisesRegex(ProvisionError, "inventory grant failed"):
                self.atom.grant(JOURNAL_UID, lambda: None)
            self.atom.compensate(JOURNAL_UID)
        self.assertEqual(self.cluster.objects, {})

    def test_delayed_patch_cannot_activate_recreated_binding_or_touch_a_later_attempt(self):
        self.cluster.delay_binding = True
        with self.assertRaisesRegex(ProvisionError, "inventory grant failed"):
            self.atom.grant(JOURNAL_UID, lambda: None)
        self.atom.effective(False)
        self.atom.compensate(JOURNAL_UID)
        inert = next(obj for obj in self.atom.objects_for(JOURNAL_UID) if obj["kind"] == "RoleBinding")
        self.cluster.kube("create", "-f", "-", "-o", "json", body=json.dumps(self.atom.inert(inert)))
        self.atom.effective(False)
        op, args = self.cluster.delayed_patch
        with self.assertRaisesRegex(ProvisionError, "CAS failed"):
            self.cluster.kube(op, *args)
        self.atom.effective(False)
        later = uid(78)
        self.atom.grant(later, lambda: None)
        with self.assertRaisesRegex(ValueError, "effective permissions"):
            self.atom.compensate(JOURNAL_UID)
        self.atom.verify(enabled=True, journal_uid=later)
        self.atom.compensate(later)


@unittest.skipUnless(os.environ.get("FUGUE_PASSIVE_ASN_RBAC_REHEARSAL_KUBECONFIG"),
                     "disposable Passive ASN Kubernetes API not configured")
class LocalAPITest(unittest.TestCase):
    def test_grant_and_close_against_actual_rbac_api(self):
        from scripts.passive_asn_trial_journal import TrialJournal

        class LocalCluster:
            config = {"namespace": NAMESPACE}
            binding = "a" * 64

            @staticmethod
            def kube(*args, body=None):
                config = os.environ["FUGUE_PASSIVE_ASN_RBAC_REHEARSAL_KUBECONFIG"]
                if (not os.path.isabs(config) or not config.endswith("/fugue-passive-asn-rbac-rehearsal.kubeconfig")):
                    raise ProvisionError("expected the dedicated disposable API kubeconfig")
                command = ["kubectl", "--kubeconfig", config, "--context", "fugue-asn-rbac-rehearsal"]
                context = subprocess.run([*command, "config", "view", "--minify", "-o", "json"],
                                         capture_output=True, text=True, check=True, timeout=5)
                clusters = json.loads(context.stdout)["clusters"]
                if (len(clusters) != 1 or clusters[0]["name"] != "fugue-asn-rbac-rehearsal"
                        or not clusters[0]["cluster"]["server"].startswith("https://127.0.0.1:")
                        or clusters[0]["cluster"].get("proxy-url")):
                    raise ProvisionError("rehearsal must target a loopback API server")
                result = subprocess.run([*command, "--request-timeout=5s", "-n", NAMESPACE, *args],
                                        input=body, capture_output=True, text=True, timeout=10)
                if result.returncode:
                    raise ProvisionError(f"local Kubernetes {args[0]} refused")
                return result.stdout.strip()

            def get(self, kind, name, optional=False):
                extra = ("--ignore-not-found",) if optional else ()
                raw = self.kube("get", kind, name, "-o", "json", *extra)
                return json.loads(raw) if raw else None

        cluster = LocalCluster()
        cluster.kube("create", "namespace", NAMESPACE)
        cluster.kube("create", "-f", "-", body=json.dumps({
            "apiVersion": "v1", "kind": "ServiceAccount", "automountServiceAccountToken": False,
            "metadata": {"name": release.access.WORKER, "namespace": NAMESPACE},
        }))
        enrollment = deepcopy(ENROLLMENT)
        enrollment["clusterUID"] = cluster.get("namespace", "kube-system")["metadata"]["uid"]
        enrollment["namespaceUID"] = cluster.get("namespace", NAMESPACE)["metadata"]["uid"]
        enrollment["worker"]["accountUID"] = cluster.get("serviceaccount", release.access.WORKER)["metadata"]["uid"]
        atom = release.InventoryRelease(cluster, enrollment, ["test-east"], "3" * 40)
        journal = TrialJournal(atom, "1234567/1")
        opened = journal.arm(uid(42))
        journal_uid = opened[1]["uid"]
        atom.grant(journal_uid, lambda: journal.require_open(opened))
        binding = next(obj for obj in atom.objects_for(journal_uid) if obj["kind"] == "RoleBinding")
        stale = atom.current(binding)
        stale_cas = [{"op": "test", "path": f"/metadata/{key}", "value": stale["metadata"][key]}
                     for key in ("uid", "resourceVersion")]
        stale_cas.append({"op": "add", "path": "/subjects", "value": binding["subjects"]})
        closed = journal.close(opened)
        with self.assertRaises(ProvisionError):
            journal.require_open(opened)
        atom.compensate(journal_uid)
        journal.clear(closed)
        # An already sent create can recreate only an inert binding. Its new
        # incarnation must reject the previously sent activation patch.
        cluster.kube("create", "-f", "-", body=json.dumps(atom.inert(binding)))
        with self.assertRaises(ProvisionError):
            cluster.kube("patch", "rolebinding", binding["metadata"]["name"], "--type=json",
                         "-p", json.dumps(stale_cas), "-o", "json")
        atom.effective(False)
        atom.compensate(journal_uid)
        self.assertIsNone(journal.current())
