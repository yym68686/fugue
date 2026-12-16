import json
import re
from copy import deepcopy
from unittest import TestCase, mock

from scripts import deploy_passive_asn_enrollment as run


class IssuerReleaseCase(TestCase):
    def setUp(self):
        self.manifest = json.loads((run.BASE / "resources.json").read_text())
        self.release = run.gate.load_declaration(json.loads((run.BASE / "enrollment-observation.json").read_text()))
        self.network = run.load_network(json.loads((run.BASE / "enrollment-network.json").read_text()))
        # Reconstruct the original single-Worker fixture. New binding stages
        # have their own exact manifest validator; do not treat them here as
        # the initial enrollment release or let their peers leak into it.
        binding_file = run.BASE / "backend-admission.json"
        comparison_file = run.BASE / "comparison-worker-binding.json"
        later_bindings = {
            obj["metadata"]["name"] for obj in self.manifest["items"]
            if obj["kind"] == "ConfigMap" and (
                obj["metadata"]["name"] == run.WORKER_V2_BINDINGS
                or re.fullmatch(re.escape(run.WORKER_V2_BINDINGS) + r"-standby-[1-9][0-9]*", obj["metadata"]["name"])
            )
        }
        if binding_file.exists():
            later_bindings.add(json.loads(binding_file.read_text()).get("bindingName"))
        if comparison_file.exists():
            later_bindings.add(json.loads(comparison_file.read_text())["bindingName"])
        if any(obj["metadata"]["name"] in later_bindings for obj in self.manifest["items"]):
            self.manifest["items"] = [obj for obj in self.manifest["items"]
                                      if not (obj["kind"] == "ConfigMap" and obj["metadata"]["name"] in later_bindings)]
            template = next(obj for obj in self.manifest["items"] if obj["kind"] == "Deployment")["spec"]["template"]["spec"]
            if run.inline_binding(template) is not None:
                signer = template["containers"][0]
                signer["args"] = list(run.ARGS)
                signer["volumeMounts"].insert(0, {"name": "bindings", "mountPath": run.PATHS["bindings"], "readOnly": True})
                template["volumes"].insert(0, {"name": "bindings", "configMap": {"name": run.BINDINGS,
                    "items": [{"key": "bindings.json", "path": "bindings.json"}]}})
            else:
                next(obj for obj in template["volumes"] if obj["name"] == "bindings")["configMap"]["name"] = run.BINDINGS
            if binding_file.exists():
                policy = next(obj for obj in self.manifest["items"] if obj["kind"] == "NetworkPolicy")
                policy["spec"]["ingress"][0]["from"] = run.policy(self.network)["ingress"][0]["from"]

    def test_exact_manifest_and_scoped_rollback(self):
        run.check_manifest(self.manifest, self.release, self.network)
        resources = [deepcopy(obj) for obj in self.manifest["items"] if obj["kind"] in {"Deployment", "ServiceAccount", "NetworkPolicy"}]
        mapping = {obj["kind"]: obj for obj in resources}
        data = mapping["Deployment"]["spec"]["template"]
        data["spec"].pop("volumes")
        container = data["spec"]["containers"][0]
        container.pop("volumeMounts")
        container["args"] = ["issuer", "--deny-all", "--listen=:8443"]
        mapping["NetworkPolicy"]["spec"] = {"podSelector": {"matchLabels": run.standby.LABELS}, "policyTypes": ["Ingress", "Egress"]}
        run.verify_rollback_manifest({"items": resources})
        self.assertEqual("deny-all", run.predecessor_mode({"items": resources}, self.manifest))
        with self.assertRaises(run.ProvisionError):
            run.verify_rollback_manifest(self.manifest)

    def test_active_predecessor_does_not_allow_a_binding_or_policy_change(self):
        self.assertEqual("active", run.predecessor_mode(deepcopy(self.manifest), self.manifest))
        for kind, edit in (("NetworkPolicy", lambda obj: obj["spec"]["egress"].append({})), ("ConfigMap", lambda obj: obj["data"].update({"bindings.json": '{"bindings":[{"role":"dns"}]}'})), ("Deployment", lambda obj: obj["spec"].update(replicas=2)),):
            changed = deepcopy(self.manifest)
            edit(next(obj for obj in changed["items"] if obj["kind"] == kind))
            with self.subTest(kind=kind), self.assertRaises(run.ProvisionError):
                run.predecessor_mode(changed, self.manifest)

    def test_active_preflight_requires_the_live_predecessor_and_existing_public_roots(self):
        fixture = mock.Mock()
        intent = json.loads((run.BASE / "intent.json").read_text())
        accepted = run.standby_predecessor(intent)
        fixture.get.return_value = {"metadata": {"uid": "same-uid", "generation": 8, "annotations": {"fugue.pro/production-config-sha": accepted["revision"]}}}
        old = ("same-uid", 8, [("pod", "old-pod-uid")])
        with mock.patch.object(run, "verify_network_peer") as peers, mock.patch.object(run.gate, "observe", return_value={"custody": "api"}) as custody, mock.patch.object(run, "active_identity", return_value=old) as serving, mock.patch.object(run, "verified_public_trust") as trust:
            evidence = run.preflight(fixture, self.release, self.network, intent, "active")
            peers.assert_called_once_with(fixture, self.network)
            custody.assert_called_once_with(fixture, self.release)
            serving.assert_called_once_with(fixture, self.release, self.network, accepted)
            trust.assert_called_once_with(fixture)
            self.assertEqual(evidence["previousPodUID"], "old-pod-uid")
            trust.side_effect = run.ProvisionError("missing roots")
            with self.assertRaises(run.ProvisionError):
                run.preflight(fixture, self.release, self.network, intent, "active")

    def test_refuses_undeclared_role_mount_binding_or_network(self):
        for kind, mutate in (
            ("ClusterRole", lambda obj: obj["rules"][0]["verbs"].append("get")),
            ("ClusterRoleBinding", lambda obj: obj["subjects"].append({"kind": "Group", "name": "system:authenticated"})),
            ("Role", lambda obj: obj["rules"][0]["resources"].append("secrets")),
            ("Service", lambda obj: obj["spec"].update(type="LoadBalancer")),
            ("NetworkPolicy", lambda obj: obj["spec"]["egress"].append({})),
            ("Deployment", lambda obj: obj["spec"]["template"]["spec"]["containers"][0].update(envFrom=[{"secretRef": {"name": "other"}}])),
            ("Deployment", lambda obj: obj["spec"]["template"]["spec"]["volumes"][2]["projected"]["sources"][0]["serviceAccountToken"].update(expirationSeconds=3600)),
            ("ConfigMap", lambda obj: obj["data"].update({"bindings.json": '{"bindings":[{"role":"front"}]}'})),
        ):
            with self.subTest(kind=kind, mutate=mutate):
                altered = deepcopy(self.manifest)
                mutate(next(obj for obj in altered["items"] if obj["kind"] == kind))
                with self.assertRaises(run.ProvisionError):
                    run.check_manifest(altered, self.release, self.network)

    def test_api_peer_drift_is_rejected(self):
        service = {"metadata": {"uid": self.network["serviceUID"]}, "spec": {"clusterIPs": [self.network["serviceIP"]], "ports": [{"name": "https", "port": 443, "protocol": "TCP", "targetPort": 6443}]}}
        slice_data = {"items": [{"metadata": {"uid": self.network["endpointUID"]}, "addressType": "IPv4", "ports": [{"name": "https", "port": 6443, "protocol": "TCP"}], "endpoints": [{"conditions": {"ready": True}, "addresses": [self.network["endpointIP"]]}]}]}
        fixture = mock.Mock()
        fixture.kube.side_effect = lambda *args: json.dumps(service if args[1] == "service" else slice_data)
        run.verify_network_peer(fixture, self.network)
        slice_data["items"][0]["endpoints"][0]["addresses"].append("192.0.2.9")
        with self.assertRaises(run.ProvisionError):
            run.verify_network_peer(fixture, self.network)

    def test_preflight_retry_still_requires_the_exact_standby_predecessor(self):
        atom = json.loads((run.BASE / "intent.json").read_text())
        predecessor = run.standby_predecessor(atom)
        self.assertEqual(predecessor, run.standby_predecessor({**atom, "generation": atom["generation"] + 1}))
        for changed in ({"generation": True}, {"generation": 2}, {"expectedPreviousPresent": False}, {"expectedPreviousManifestSha": "9" * 40}, {"expectedPreviousImageDigest": "mutable"}):
            with self.subTest(changed=changed), self.assertRaises(run.ProvisionError):
                run.standby_predecessor({**atom, **changed})

    def new_provision(self):
        return run.EnrollmentProvision(json.loads(run.Path("deploy/releases/observation-worker/database.json").read_text()))

    def test_only_transient_gets_retry_without_changing_the_observed_resource(self):
        provision = self.new_provision()
        unavailable = run.subprocess.CompletedProcess([], 1, "", "Error from server (ServiceUnavailable): redacted")
        ok = run.subprocess.CompletedProcess([], 0, '{"immutable":true}\n', "")
        with mock.patch.object(run.subprocess, "run", side_effect=[unavailable, ok]) as command, mock.patch.object(run.time, "sleep") as delay:
            self.assertEqual(provision.get("configmap", run.TRUST), {"immutable": True})
            self.assertEqual(command.call_count, 2)
            self.assertEqual(command.call_args_list[0], command.call_args_list[1])
            delay.assert_called_once_with(1)

    def test_unavailable_and_denied_reads_never_report_a_secret_or_retry_writes(self):
        provision = self.new_provision()
        for reason, count, category in (("Forbidden: synthetic-private-content", 1, "not authorized"), ("NotFound: synthetic-private-content", 1, "not found"), ("ServiceUnavailable: synthetic-private-content", 3, "temporarily unavailable"), ("unrecognized synthetic-private-content", 1, "unclassified error"),):
            result = run.subprocess.CompletedProcess([], 1, "synthetic-private-content", reason)
            with self.subTest(category=category), mock.patch.object(run.subprocess, "run", return_value=result) as command, mock.patch.object(run.time, "sleep"):
                with self.assertRaisesRegex(run.ProvisionError, rf"configmap/{run.BINDINGS}.*{category}") as err:
                    provision.get("configmap", run.BINDINGS)
                self.assertEqual(command.call_count, count)
                self.assertNotIn("synthetic-private-content", str(err.exception))
        with mock.patch.object(run.Provision, "kube", side_effect=run.ProvisionError("denied mutation")) as fallback:
            with self.assertRaises(run.ProvisionError):
                provision.kube("create", "token", "fixture")
            fallback.assert_called_once()

    def test_subprocess_timeout_has_a_fixed_attempt_bound(self):
        provision = self.new_provision()
        timeout = run.subprocess.TimeoutExpired(["kubectl"], 13)
        with mock.patch.object(run.subprocess, "run", side_effect=timeout) as command, mock.patch.object(run.time, "sleep") as delay:
            with self.assertRaisesRegex(run.ProvisionError, "service.*timed out after 3"):
                provision.get("service", "fixture")
            self.assertEqual(command.call_count, 3)
            self.assertEqual(delay.call_args_list, [mock.call(1), mock.call(2)])
