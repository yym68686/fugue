from copy import deepcopy
import json
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from scripts import deploy_passive_asn_enrollment as issuer
from scripts import prepare_passive_asn_comparison_issuer as comparison
from scripts import test_deploy_passive_asn_enrollment as fixtures
from scripts import verify_passive_asn_worker_binding as existing
from scripts.provision_observation_worker_database import ProvisionError


def backend(name, role, account_digit, owner_digit):
    binding = {"namespace": issuer.NAMESPACE, "serviceAccount": name, "serviceAccountUID": account_digit * 8 + "-1111-2222-3333-444444444444", "uid": owner_digit * 8 + "-1111-2222-3333-444444444444", "name": name, "kind": "DaemonSet", "container": comparison.CONTAINERS[role], "role": role, "image": f"registry.example/{role}@sha256:" + "4" * 64}
    return binding, {"matchLabels": {"app.kubernetes.io/component": name}}


class ComparisonIssuerTest(unittest.TestCase):
    def setUp(self):
        setup = fixtures.IssuerReleaseCase()
        setup.setUp()
        self.original, self.standby, self.network = setup.manifest, setup.release, setup.network
        self.admission = existing.load_declaration({"schema": "fugue.passive-asn-worker-binding/v1", "workerRevision": "f" * 40, "workerImage": "ghcr.io/yym68686/fugue-observation-worker@sha256:" + "e" * 64, "workerReleasePodUID": "11aa2222-3333-4444-5555-66667777aaaa"})
        self.previous = existing.render(self.original, self.standby, self.network, self.admission)
        self.name = issuer.WORKER_V2_BINDINGS + "-read-only"
        self.backends = [backend("test-front", "front", "a", "b"), backend("test-dns", "dns", "c", "d")]

    def render(self, backends=None):
        return comparison.render(self.previous, self.original, self.standby, self.network, self.admission, backends=self.backends if backends is None else backends, binding_name=self.name)

    def test_admits_exact_server_roles_without_changing_worker_or_rollback(self):
        old = deepcopy(self.previous)
        result = self.render()
        self.assertEqual(self.previous, old)
        self.assertEqual(result, self.render(list(reversed(self.backends))))
        by_key = {(item["kind"], item["metadata"]["name"]): item for item in result["items"]}
        binding = by_key["ConfigMap", self.name]
        self.assertIs(binding["immutable"], True)
        document = json.loads(binding["data"]["bindings.json"])
        worker, dns, front = document["bindings"]
        previous_binding = by_key["ConfigMap", issuer.WORKER_V2_BINDINGS]
        self.assertEqual([worker], json.loads(previous_binding["data"]["bindings.json"])["bindings"])
        self.assertNotIn("rollbackImage", worker)
        self.assertEqual([front, dns], [entry[0] for entry in self.backends])
        policy = by_key["NetworkPolicy", issuer.WORKLOAD]["spec"]
        self.assertEqual(policy["ingress"][0]["ports"], [{"protocol": "TCP", "port": 8443}])
        self.assertEqual(len(policy["ingress"][0]["from"]), 3)
        for obj in old["items"]:
            if obj["kind"] not in ("NetworkPolicy", "Deployment"):
                self.assertEqual(obj, by_key[obj["kind"], obj["metadata"]["name"]])
        issuer.active_template(by_key["Deployment", issuer.WORKLOAD]["spec"]["template"], None, binding_name=self.name)

    def test_rejects_wildcard_peers_and_identity_overlap(self):
        for mutate in (lambda pairs: pairs[0][0].update(serviceAccount="default"), lambda pairs: pairs[0][0].update(image="registry.example/test:latest"), lambda pairs: pairs[0][0].update(uid=pairs[1][0]["uid"]), lambda pairs: pairs[0][0].update(namespace="other"), lambda pairs: pairs[0][1]["matchLabels"].clear(), lambda pairs: pairs[0][1]["matchLabels"].update(pairs[1][1]["matchLabels"]),):
            invalid = deepcopy(self.backends)
            mutate(invalid)
            with self.assertRaises(ProvisionError):
                self.render(invalid)
        with self.assertRaises(ProvisionError):
            self.render([self.backends[0]])

    def test_incremental_admission_retains_previous_bytes_and_only_adds_identities(self):
        first = self.render()
        next_name = self.name + "-next"
        added = backend("test-extra-dns", "dns", "6", "7")
        complete = [*self.backends, added]

        def extend(entries, name=next_name):
            return comparison.add_backends(first, self.network, binding_name=name, backends=entries, retained=self.backends)

        forward = extend(complete)
        self.assertEqual(comparison.mounted_binding(first), self.name)
        self.assertEqual(comparison.mounted_binding(forward), next_name)
        prior, current = map(comparison.resource_index, (first, forward))
        for key, obj in prior.items():
            if key[0] not in {"Deployment", "NetworkPolicy"}:
                self.assertEqual(current[key], obj)
        self.assertEqual(len(current["NetworkPolicy", issuer.WORKLOAD]["spec"]["ingress"][0]["from"]), 4)
        self.assertEqual(json.loads(current["ConfigMap", next_name]["data"]["bindings.json"])["bindings"][-1], complete[0][0])
        with self.assertRaisesRegex(ProvisionError, "new immutable binding"):
            extend(complete, name=self.name)
        changed = deepcopy(complete)
        changed[0][0]["uid"] = "99999999-1111-2222-3333-444444444444"
        with self.assertRaisesRegex(ProvisionError, "retain existing"):
            extend(changed)
        with self.assertRaisesRegex(ProvisionError, "at least one"):
            extend(self.backends)

    def test_rotation_rechecks_release_on_workload_template_and_pod(self):
        binding, _ = self.backends[1]
        proof = {"name": binding["name"], "revision": "a" * 40, "generation": 3,
                 "receiptDigest": "sha256:" + "b" * 64, "planDigest": "sha256:" + "c" * 64}
        annotations = {"fugue.pro/" + key: value for key, value in {
            "production-config-sha": proof["revision"], "source-commit": proof["revision"],
            "oci-revision": proof["revision"], "artifact-image": binding["image"],
            "artifact-receipt-digest": proof["receiptDigest"], "release-plan-digest": proof["planDigest"]}.items()}
        template = {"metadata": {"annotations": dict(annotations)}}
        workload = {"metadata": {"generation": 3, "annotations": dict(annotations)}, "spec": {"template": template}}
        pod = {"metadata": {"uid": "target", "annotations": dict(annotations)}}

        def check():
            comparison.verify_rotation_release(proof, binding, workload, [pod], {"podUIDs": ["target"]})

        check()
        for obj in (template, pod, workload):
            with patch.dict(obj["metadata"]["annotations"], {"fugue.pro/artifact-receipt-digest": "changed"}), self.assertRaises(ProvisionError):
                check()
        with patch.dict(workload["metadata"], generation=4), self.assertRaises(ProvisionError):
            check()

    def test_rotation_only_changes_one_explicit_same_repository_image(self):
        previous = self.render()
        current = deepcopy(self.backends)
        current[1][0]["image"] = "registry.example/dns@sha256:" + "8" * 64
        rotation = {"component": "edge-client-backend", "name": current[1][0]["name"], "previousImage": self.backends[1][0]["image"],
                    "revision": "c" * 40, "receiptDigest": "sha256:" + "b" * 64,
                    "planDigest": "sha256:" + "a" * 64, "generation": 2}

        def rotate(entries, proof=rotation):
            return comparison.add_backends(previous, self.network, binding_name=self.name + "-next",
                                           backends=entries, retained=self.backends, rotation=proof)

        updated = rotate(current)
        prior, after = map(comparison.resource_index, (previous, updated))
        for key, item in prior.items():
            if key[0] != "Deployment":
                self.assertEqual(after[key], item)
        admitted = json.loads(after["ConfigMap", self.name + "-next"]["data"]["bindings.json"])["bindings"]
        self.assertEqual(admitted[1:], [current[1][0], current[0][0]])
        for proof in (None, {**rotation, "name": "other"}, {**rotation, "previousImage": current[1][0]["image"]},
                      {**rotation, "generation": True}, {**rotation, "revision": "main"},
                      {**rotation, "receiptDigest": ""}, {**rotation, "planDigest": ""}):
            with self.assertRaises(ProvisionError):
                rotate(current, proof)
        for mutate in (lambda rows: rows[1][0].update(uid=rows[0][0]["uid"]),
                       lambda rows: rows[1][0].update(serviceAccountUID=rows[0][0]["uid"]),
                       lambda rows: rows[1][1]["matchLabels"].update(extra="other"),
                       lambda rows: rows[1][0].update(image="registry.example/other@sha256:" + "3" * 64),
                       lambda rows: rows[0][0].update(image="registry.example/front@sha256:" + "3" * 64),
                       lambda rows: rows.append(rows[0]), lambda rows: rows.pop(0)):
            invalid = deepcopy(current)
            mutate(invalid)
            with self.assertRaises(ProvisionError):
                rotate(invalid)
        with self.assertRaises(ProvisionError):
            rotate(self.backends)

    def test_reconstructs_the_manifest_commit_instead_of_an_intent_only_retry(self):
        prior, installed, retry = "1" * 40, "2" * 40, "3" * 40
        base, first = self.previous, self.render()
        path = issuer.BASE / "resources.json"
        declaration = {"schema": "fugue.passive-asn-backend-admission/v1", "bindingName": self.name, "renewerImage": "ghcr.io/yym68686/fugue-observation-identity@sha256:" + "5" * 64, "backends": [{"binding": binding, "selector": selector} for binding, selector in self.backends]}
        files = {
            (prior, path): base, (installed, path): first, (retry, path): first,
            (installed, issuer.BASE / comparison.DECLARATION): declaration,
            (installed, issuer.BASE / "intent.json"): {"component": "observation-identity", "expectedPreviousPresent": True, "expectedPreviousOciRevision": prior, "expectedPreviousConfigSha": prior, "expectedPreviousManifestSha": prior, "expectedPreviousImageDigest": "sha256:" + "0" * 64, "generation": 5, "rollback": "previous-git-lkg"},
        }
        with (patch.object(comparison, "git_json", side_effect=lambda *key: files[key]),
              patch.object(comparison.subprocess, "check_output", return_value=installed + "\n") as source,
              patch.object(existing, "read_binding_origin", return_value=self.original) as origin):
            self.assertEqual(comparison.read_predecessor(retry, first, self.standby, self.network, self.admission), (self.backends, declaration["renewerImage"]))
            source.assert_called_once_with(["git", "log", "-1", "--format=%H", retry, "--", str(path)], text=True, timeout=10)
            origin.assert_called_once_with(prior)
            files[installed, issuer.BASE / comparison.DECLARATION] = {**declaration, "bindingName": self.name + "-bad"}
            with self.assertRaisesRegex(ProvisionError, "exceeds its exact declaration"):
                comparison.read_predecessor(retry, first, self.standby, self.network, self.admission)

    def test_validate_checks_resources_without_contacting_cluster(self):
        rollback = Path("rollback.json")
        files = {
            issuer.BASE / "enrollment-observation.json": self.standby,
            issuer.BASE / "enrollment-network.json": self.network,
            issuer.BASE / "worker-binding-v2.json": self.admission,
            issuer.BASE / comparison.DECLARATION: {"schema": "fugue.passive-asn-backend-admission/v1", "bindingName": self.name, "renewerImage": "ghcr.io/yym68686/fugue-observation-identity@sha256:" + "5" * 64, "backends": [{"binding": binding, "selector": selector} for binding, selector in self.backends]},
            issuer.BASE / "intent.json": {},
            issuer.BASE / "resources.json": self.render(),
            rollback: self.previous,
        }
        with (patch("sys.argv", ["comparison", "validate", "--rollback-manifest", str(rollback)]),
              patch.object(existing, "read", side_effect=lambda path: files[Path(path)]),
              patch.object(comparison.gate, "load_declaration", return_value=self.standby),
              patch.object(issuer, "standby_predecessor", return_value={"revision": "c" * 40}),
              patch.object(comparison, "git_json", return_value=self.previous),
              patch.object(existing, "read_binding_origin", return_value=self.original),
              patch.object(issuer, "EnrollmentProvision") as provision):
            comparison.main()
            files[issuer.BASE / "resources.json"] = self.previous
            with patch("sys.stderr"), self.assertRaises(SystemExit) as caught:
                comparison.main()
            self.assertEqual(caught.exception.code, 1)
            provision.assert_not_called()

    def test_live_admission_rejects_worker_binding_cleanup_peer_expansion_or_rbac(self):
        forward = self.render()
        objects = {(obj["kind"].lower(), obj["metadata"]["name"]): deepcopy(obj) for obj in forward["items"]}
        for i, obj in enumerate(objects.values()):
            obj["metadata"]["uid"] = f"fixture-{i}"
        deployment = objects["deployment", issuer.WORKLOAD]
        deployment["metadata"].update(generation=4, annotations={"fugue.pro/production-config-sha": "b" * 40})
        workload = {"revision": "b" * 40}
        provision = Mock()

        def verify(objects):
            provision.get.side_effect = lambda kind, name: objects[kind, name]
            uid = deployment["metadata"]["uid"]
            with (patch.object(issuer, "verify_network_peer"),
                  patch.object(issuer, "running_identity", return_value=(uid, 4, [("issuer", "issuer-pod")])),
                  patch.object(issuer, "verified_public_trust_object", return_value={"metadata": {"uid": "roots"}}),
                  patch.object(existing, "verify_service_endpoint", return_value="issuer-service")):
                return comparison.hydrate_live(provision, self.previous, forward, self.standby, self.network, self.admission, self.name, workload)

        self.assertEqual(verify(objects)["podUID"], "issuer-pod")
        self.assertEqual(verify(objects)["previousBindingUID"], objects["configmap", issuer.WORKER_V2_BINDINGS]["metadata"]["uid"])
        for edits in (lambda rows: rows["configmap", self.name]["data"].clear(), lambda rows: rows["configmap", issuer.WORKER_V2_BINDINGS]["data"].clear(), lambda rows: rows["networkpolicy", issuer.WORKLOAD]["spec"]["ingress"][0]["from"].append({"podSelector": {}}), lambda rows: rows["role", issuer.READ]["rules"].append({"verbs": ["*"]}),):
            bad = deepcopy(objects)
            edits(bad)
            with self.assertRaises(ProvisionError):
                verify(bad)

    def test_issuer_admission_checks_the_running_backend_and_account(self):
        for binding, selector in self.backends:
            with self.subTest(role=binding["role"]):
                self.verify_backend_inventory(binding, selector)

    def test_observer_requires_a_stable_complete_inventory(self):
        provision = Mock(config={"namespace": issuer.NAMESPACE})
        renewer = "registry.example/renewer@sha256:" + "5" * 64
        inventory = '{"metadata":{"continue":""},"items":[]}'
        provision.kube.side_effect = [inventory] * 4
        with patch.object(comparison.accounts, "no_access") as access, patch.object(comparison.gate, "verify_cluster") as cluster, patch.object(comparison, "verify_running_backend", side_effect=[{"generation": 3}, {"generation": 4}, {"generation": 3}, {"generation": 4}]), patch.object(comparison, "verify_backend_network", return_value="test-policy"):
            self.assertEqual(comparison.observe_backends(provision, self.standby, self.backends, renewer), {"test-front": {"generation": 3, "networkPolicyUID": "test-policy"}, "test-dns": {"generation": 4, "networkPolicyUID": "test-policy"}})
            self.assertEqual(cluster.call_count, 2)
            self.assertEqual(access.call_count, 2)

        provision.kube.side_effect = [inventory] * 4
        with patch.object(comparison.accounts, "no_access"), patch.object(comparison.gate, "verify_cluster"), patch.object(comparison, "verify_running_backend", side_effect=[{"generation": 3}] * 3 + [{"generation": 4}]), patch.object(comparison, "verify_backend_network", return_value="test-policy"), self.assertRaisesRegex(ProvisionError, "changed while"):
            comparison.observe_backends(provision, self.standby, self.backends, renewer)

        provision.kube.side_effect = [inventory, '{"metadata":{"continue":"next"},"items":[]}']
        with patch.object(comparison.accounts, "no_access"), patch.object(comparison.gate, "verify_cluster"), self.assertRaisesRegex(ProvisionError, "incomplete"):
            comparison.observe_backends(provision, self.standby, self.backends, renewer)

    def test_admitted_network_policy_must_be_exact(self):
        binding, _ = self.backends[0]
        namespace, name = binding["namespace"], binding["name"] + "-asn-observation"
        metadata = {"namespace": namespace, "name": name, "uid": "00aa2222-3333-4444-5555-66667777aaaa"}
        reviewed = {"metadata": metadata, "spec": {"podSelector": {"matchLabels": {"scope": "only-one"}}}}
        with patch.object(comparison.backend_network, "plan", return_value=reviewed) as planner:
            self.assertEqual(comparison.verify_backend_network(binding, {}, [], [reviewed]), metadata["uid"])
            planner.assert_called_once_with({}, [], [], role=binding["role"])
            with self.assertRaisesRegex(ProvisionError, "not installed"):
                comparison.verify_backend_network(binding, {}, [], [])
            with self.assertRaisesRegex(ProvisionError, "differs"):
                comparison.verify_backend_network(binding, {}, [], [{**reviewed, "spec": {"podSelector": {}}}])

    def verify_backend_inventory(self, binding, selector):
        namespace = binding["namespace"]
        name, uid = binding["name"], binding["uid"]
        renewer = "registry.example/renewer@sha256:" + "5" * 64
        images = {binding["container"]: binding["image"], comparison.RENEWER: renewer}
        account = {"kind": "ServiceAccount", "automountServiceAccountToken": False, "metadata": {"namespace": namespace, "name": name, "uid": binding["serviceAccountUID"]}}
        metadata = {"namespace": namespace, "labels": selector["matchLabels"]}
        template = {"metadata": metadata, "spec": {"serviceAccountName": name, "automountServiceAccountToken": False, "containers": [{"name": container, "image": image} for container, image in images.items()]}}
        daemonset = {"kind": "DaemonSet", "metadata": {"name": name, "uid": uid, "namespace": namespace, "generation": 2}, "spec": {"selector": selector, "template": deepcopy(template)}, "status": {"desiredNumberScheduled": 1, "numberReady": 1, "currentNumberScheduled": 1, "updatedNumberScheduled": 1, "observedGeneration": 2}}
        pod_uid = "aaaa1111-bbbb-cccc-dddd-222233334444"
        pod = {**deepcopy(template), "metadata": {**metadata, "uid": pod_uid, "ownerReferences": [{"apiVersion": "apps/v1", "kind": "DaemonSet", "name": name, "uid": uid, "controller": True}]},
            "status": {"phase": "Running", "containerStatuses": [{"name": container, "imageID": "docker-pullable://" + image, "ready": True, "containerID": "runtime://" + container, "state": {"running": {}}} for container, image in images.items()]}}

        def check(active_account, active_daemonset, active_pods):
            return comparison.verify_running_backend(binding, selector, namespace, active_account, active_daemonset, active_pods, renewer)

        self.assertEqual(check(account, daemonset, [pod])["podUIDs"], [pod_uid])
        for stage, mutate in {
            "account replaced": lambda a, d, p: a["metadata"].update(uid=pod_uid),
            "account automount": lambda a, d, p: a.update(automountServiceAccountToken=True),
            "rollout in progress": lambda a, d, p: d["status"].update(observedGeneration=1),
            "impersonating Pod": lambda a, d, p: p[0]["metadata"]["ownerReferences"][0].update(uid=pod_uid),
            "unexpected Pod account": lambda a, d, p: p[0]["spec"].update(serviceAccountName="default"),
            "Pod image drift": lambda a, d, p: p[0]["status"]["containerStatuses"][0].update(imageID=renewer),
            "missing Pod": lambda a, d, p: p.clear(),
        }.items():
            state = deepcopy((account, daemonset, [pod]))
            mutate(*state)
            with self.subTest(stage=stage), self.assertRaises(ProvisionError):
                check(*state)
