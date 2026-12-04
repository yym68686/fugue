from copy import deepcopy
import subprocess
import unittest
from unittest.mock import Mock, patch

from scripts import prestage_passive_asn_front_accounts as accounts


NS = "test-system"
NS_UID, CLUSTER_UID, DS_UID, SVC_UID, POD_UID, SLICES_UID, SA_UID = (
    f"10000000-1000-1000-1000-{i:012d}" for i in range(7))
TARGET = {"workload": "front-test", "workloadUID": DS_UID, "service": "public-test",
          "serviceUID": SVC_UID, "image": "registry.example/front@sha256:" + "f" * 64}
CONFIG = {"schema": "fugue.passive-asn-front-accounts/v1", "request": 1, "namespace": NS,
          "namespaceUID": NS_UID, "clusterUID": CLUSTER_UID, "targets": [TARGET]}
REF = {"name": "pod-test", "uid": POD_UID, "namespace": NS, "kind": "Pod"}


def owner(kind, name, uid):
    return [{"kind": kind, "name": name, "uid": uid, "controller": True}]


class Cluster:
    def __init__(self):
        self.live = {
            "namespace": {NS: {"metadata": {"uid": NS_UID}}, "kube-system": {"metadata": {"uid": CLUSTER_UID}}},
            "service": {TARGET["service"]: {"metadata": {"uid": SVC_UID, "resourceVersion": "100"},
                                           "spec": {"selector": {"front": "test"}}}},
            "daemonset": {TARGET["workload"]: {
                "metadata": {"uid": DS_UID, "generation": 5},
                "status": {"desiredNumberScheduled": 1, "numberReady": 1, "updatedNumberScheduled": 1,
                           "observedGeneration": 5},
                "spec": {"template": {"spec": {"automountServiceAccountToken": False,
                         "containers": [{"name": "edge-front", "image": TARGET["image"]}]}}}}},
            "pod": {REF["name"]: {"metadata": {"uid": POD_UID, "labels": {"front": "test"},
                                              "ownerReferences": owner("DaemonSet", TARGET["workload"], DS_UID)},
                                 "spec": {"serviceAccountName": "default"},
                                 "status": {"podIP": "192.0.2.1", "containerStatuses": [
                                     {"name": "edge-front", "ready": True, "imageID": TARGET["image"],
                                      "containerID": "runtime://exact", "restartCount": 0}]}}},
            "serviceaccount": {},
        }
        self.endpoints = {"items": [{"metadata": {"uid": SLICES_UID,
                                                "ownerReferences": owner("Service", TARGET["service"], SVC_UID)},
                                     "endpoints": [{"targetRef": deepcopy(REF), "addresses": ["192.0.2.1"],
                                                    "conditions": {"ready": True, "serving": True, "terminating": False}}]}]}
        self.writes = []
        self.denials = []
        self.forbid = False

    def run(self, verb, *args, body=None):
        if verb == "get" and args[0] == "endpointslices":
            return deepcopy(self.endpoints)
        if verb == "get":
            return deepcopy(self.live[args[0]].get(args[1]))
        if verb == "create" and body["kind"] == "SubjectAccessReview":
            self.denials.append(body["spec"])
            return {**deepcopy(body), "status": {"allowed": self.forbid}}
        if verb == "create" and body["kind"] == "ServiceAccount":
            item = deepcopy(body)
            if "--dry-run=server" not in args:
                self.writes.append(item)
                item["metadata"]["uid"] = SA_UID
                self.live["serviceaccount"][item["metadata"]["name"]] = item
            return deepcopy(item)
        raise AssertionError((verb, args))


class FrontAccountPrestageTest(unittest.TestCase):
    def test_only_newer_unrelated_main_changes_are_accepted(self):
        revision, newer = "a" * 40, "b" * 40
        for drift in ("none", "related", "not-descendant"):
            commands = []

            def git(argv, **kwargs):
                commands.append(argv)
                operation = argv[1]
                if operation == "rev-parse":
                    return revision + "\n"
                if operation == "ls-remote":
                    return newer + "\trefs/heads/main\n"
                if ((drift == "related" and operation == "diff")
                        or (drift == "not-descendant" and operation == "merge-base")):
                    raise subprocess.CalledProcessError(1, argv)
                return ""

            with self.subTest(drift=drift):
                if drift == "none":
                    accounts.require_current_release(revision, git=git)
                    self.assertEqual(commands[-1], ["git", "diff", "--quiet", revision, newer, "--",
                                                    *accounts.RELEASE_INPUTS])
                else:
                    with self.assertRaises(subprocess.CalledProcessError):
                        accounts.require_current_release(revision, git=git)

    def test_non_mutating_plan_and_create_only_exact_account(self):
        cluster = Cluster()
        config = accounts.declaration(CONFIG)
        before = deepcopy(cluster.live)
        self.assertEqual(accounts.prestage(config, run=cluster.run)["mode"], "dry-run")
        self.assertEqual(cluster.live, before)
        self.assertEqual(cluster.writes, [])
        applied = accounts.prestage(config, apply=True, run=cluster.run, before_write=lambda: None)
        self.assertEqual(applied["created"], {TARGET["workload"]: SA_UID})
        self.assertEqual({**cluster.live, "serviceaccount": {}}, before)
        self.assertEqual(cluster.writes[0]["automountServiceAccountToken"], False)
        retried = accounts.prestage(config, apply=True, run=cluster.run, before_write=lambda: None)
        self.assertEqual(retried["existing"], applied["created"])
        self.assertEqual(len(cluster.writes), 1)
        self.assertTrue(any(check["resourceAttributes"].get("subresource") == "token" for check in cluster.denials))

    def test_effective_review_uses_exact_account_groups_and_scopes(self):
        cluster = Cluster()
        accounts.no_access(NS, TARGET["workload"], cluster.run)
        self.assertEqual(len(cluster.denials), 8)
        for check in cluster.denials:
            self.assertEqual(check["user"], f"system:serviceaccount:{NS}:{TARGET['workload']}")
            self.assertEqual(check["groups"], ["system:authenticated", "system:serviceaccounts", f"system:serviceaccounts:{NS}"])
        self.assertEqual(cluster.denials[3]["resourceAttributes"], {"verb": "list", "resource": "secrets"})
        self.assertEqual(cluster.denials[7]["resourceAttributes"], {"verb": "create", "resource": "tokenreviews",
                                                                  "group": "authentication.k8s.io"})

    def test_review_backend_error_or_indeterminate_is_not_denial(self):
        for status in ({}, {"allowed": 0}, {"allowed": True}, {"allowed": False, "evaluationError": "timeout"},
                       {"allowed": False, "denied": "false"}, None):
            def run(*_, body):
                return {**body, "status": status}
            with self.subTest(status=status), self.assertRaisesRegex(ValueError, "cannot prove effective permission denial"):
                accounts.no_access(NS, TARGET["workload"], run)
        with self.assertRaisesRegex(ValueError, "authorization review unavailable"):
            accounts.no_access(NS, TARGET["workload"], Mock(side_effect=ValueError("forbidden to review")))

    def test_kubectl_only_accepts_successful_api_reviews(self):
        response = '{"status":{"allowed":false}}'
        with patch.object(accounts.subprocess, "run", return_value=Mock(returncode=0, stdout=response, stderr="Warning: fixture")):
            self.assertEqual(accounts.kube("create", "-f", "-"), {"status": {"allowed": False}})
        with patch.object(accounts.subprocess, "run", return_value=Mock(returncode=1, stdout=response)):
            with self.assertRaisesRegex(ValueError, "Kubernetes create failed"):
                accounts.kube("create", "-f", "-")

    def test_refuses_drift_bare_apply_and_inherited_authority_before_writing(self):
        for change in ("endpoint", "daemonset", "account", "identity", "authority", "guard", "stale"):
            cluster = Cluster()
            guard = lambda: None
            if change == "endpoint":
                cluster.endpoints["items"][0]["endpoints"][0]["conditions"]["ready"] = False
            elif change == "daemonset":
                cluster.live["daemonset"][TARGET["workload"]]["status"]["numberReady"] = 0
            elif change == "account":
                account = accounts.resource(NS, TARGET)
                account["metadata"]["uid"] = SA_UID
                account["secrets"] = [{"name": "unexpected"}]
                cluster.live["serviceaccount"][TARGET["workload"]] = account
            elif change == "identity":
                cluster.live["namespace"][NS]["metadata"]["uid"] = CLUSTER_UID
            elif change == "authority":
                cluster.forbid = True
            elif change == "guard":
                guard = None
            elif change == "stale":
                def guard():
                    raise ValueError("new main")
            with self.subTest(change=change), self.assertRaises(ValueError):
                accounts.prestage(CONFIG, apply=True, run=cluster.run, before_write=guard)
            self.assertEqual(cluster.writes, [])

    def test_declaration_rejects_duplicates_and_non_digest_images(self):
        for targets in ([TARGET, TARGET], [{**TARGET, "image": "example/front:latest"}]):
            with self.assertRaises(ValueError):
                accounts.declaration({**CONFIG, "targets": targets})
