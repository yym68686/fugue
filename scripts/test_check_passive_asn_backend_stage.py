from copy import deepcopy
import hashlib
import json
import unittest
from unittest.mock import patch

from scripts import check_passive_asn_backend_stage as stage
from scripts import test_prepare_passive_asn_server_diagnostics as fixture


ADMISSION_UID = "11111111-1111-1111-1111-111111111111"


class BackendStageTest(unittest.TestCase):
    def test_optional_signed_acme_projection_is_dns_only_and_does_not_change_the_network(self):
        previous, declaration, ds, pods, policies, account, issuer, trust, binding = self.admitted_fixture()
        args = (ds, pods, policies, account, issuer, trust, binding)
        baseline, _ = stage.plan(previous, declaration, *args)
        reader = {"configMap": "isolated-acme", "publicKey": "YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE="}
        with_reader = {**declaration, "platformACMEReader": reader}
        proposed, _ = stage.plan(previous, with_reader, *args)
        spec = next(obj for obj in proposed["items"] if obj["kind"] == "DaemonSet")["spec"]["template"]["spec"]
        dns, renewer = spec["containers"]
        self.assertIn({"name": "FUGUE_DNS_PLATFORM_ACME_PUBLIC_KEY", "value": reader["publicKey"]}, dns["env"])
        self.assertEqual([v["configMap"] for v in spec["volumes"] if v["name"] == stage.ACME_VOLUME], [{"name": reader["configMap"], "optional": True, "items": [{"key": stage.ACME_KEY, "path": stage.ACME_KEY}]}])
        self.assertNotIn(stage.ACME_VOLUME, {m["name"] for m in renewer["volumeMounts"]})
        self.assertEqual([o for o in baseline["items"] if o["kind"] != "DaemonSet"], [o for o in proposed["items"] if o["kind"] != "DaemonSet"])
        for invalid in ({**with_reader, "role": "front"}, {**with_reader, "platformACMEReader": {**reader, "publicKey": "not-a-key"}}):
            with self.assertRaisesRegex(ValueError, "isolated platform ACME"):
                stage.load_declaration(invalid)
        dns["env"].append({"name": "FUGUE_DNS_UNREVIEWED", "value": "true"})
        with self.assertRaisesRegex(ValueError, "beyond the reviewed diagnostic wiring"):
            stage.verify(previous, proposed, with_reader, *args)
        prior = previous["items"][0]["spec"]["template"]["spec"]
        prior["volumes"] = [{"name": "aliased", "projected": {"sources": [{"configMap": {"name": reader["configMap"]}}]}}]
        with self.assertRaisesRegex(ValueError, "conflicts"):
            stage.plan(previous, with_reader, *args)

    def test_acme_projection_must_not_share_active_objects_or_signer(self):
        reader = {"configMap": "standby-map", "publicKey": "public-key"}
        incumbent = {"workload": "current", "workload_uid": "current-uid", "config_map": "current-map"}
        config = {"schema": "fugue.platform-acme-readers/v1", "namespace": "system", "public_key": "public-key", "readers": [incumbent]}
        stage.verify_acme_standby(reader, config, "system", "standby", "other-uid", {"items": []})
        for row, active, existing in [({**reader, "publicKey": "other-key"}, config, {"items": []}), ({**reader, "configMap": incumbent["config_map"]}, config, {"items": []}), (reader, {**config, "readers": [{**incumbent, "workload_uid": "other-uid"}]}, {"items": []}), (reader, config, {"items": [{}]}), (reader, config, {"items": [], "metadata": {"continue": "token"}})]:
            with self.assertRaisesRegex(ValueError, "unused private projection"):
                stage.verify_acme_standby(row, active, "system", "standby", "other-uid", existing)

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
        daemonset["status"] = {"observedGeneration": 4, "desiredNumberScheduled": 1, "numberReady": 1, "updatedNumberScheduled": 1}
        pods = [{"metadata": {"namespace": namespace, "labels": labels, "ownerReferences": [{"kind": "DaemonSet", "name": base["metadata"]["name"], "uid": "fixture-daemonset", "controller": True}]}, "spec": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}]
        revision = "a" * 40
        image = "ghcr.io/yym68686/fugue-observation-identity@sha256:" + "b" * 64
        issuer = {"kind": "Deployment", "metadata": {"name": stage.ISSUER, "namespace": namespace, "uid": "fixture-issuer", "generation": 2, "annotations": {"fugue.pro/production-config-sha": revision}},
                  "status": {"observedGeneration": 2, "replicas": 1, "readyReplicas": 1, "updatedReplicas": 1},
                  "spec": {"template": {"spec": {"containers": [{"name": "observation-identity", "image": image}], "volumes": [{"name": "bindings", "configMap": {"name": stage.enrollment.WORKER_V2_BINDINGS}}]}}}}
        trust = {"kind": "ConfigMap", "metadata": {"name": stage.TRUST, "namespace": namespace, "uid": "fixture-trust"}, "immutable": True, "data": {key: "-----BEGIN CERTIFICATE-----" for key in ("diagnostic-ca.crt", "issuer-tls-ca.crt")}}
        declaration = {"schema": "fugue.passive-asn-backend-stage/v1", "role": role, "issuerRevision": revision, "renewerImage": image}
        return previous, declaration, daemonset, pods, [], account, issuer, trust

    def test_only_reviewed_wiring_and_the_private_ingress_policy_are_allowed(self):
        for role in ("dns", "front"):
            with self.subTest(role=role):
                previous, *state = self.fixture(role)
                desired, evidence = stage.plan(previous, *state)
                self.assertEqual(stage.verify(previous, desired, *state), evidence)
                self.assertEqual([obj for obj in previous["items"] if obj["kind"] == "Service"], [obj for obj in desired["items"] if obj["kind"] == "Service"])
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
        existing = {"metadata": {"namespace": daemonset["metadata"]["namespace"]}, "spec": {"podSelector": {}}}
        with self.assertRaisesRegex(ValueError, "additive ingress"):
            stage.plan(previous, declaration, daemonset, pods, [existing], account, issuer, trust)

    def test_prestaged_front_identity_stays_outside_the_component_rollback(self):
        previous, declaration, ds, pods, policies, _, issuer, trust, binding = self.admitted_fixture("front")
        meta = ds["metadata"]
        account = stage.accounts.resource(meta["namespace"], {"workload": meta["name"], "workloadUID": meta["uid"]})
        account["metadata"]["uid"] = ADMISSION_UID
        with self.assertRaisesRegex(ValueError, "unexpected diagnostic ServiceAccount"):
            stage.plan(previous, declaration, ds, pods, policies, account, issuer, trust, binding)
        declaration["prestageAccountUID"] = ADMISSION_UID
        with self.assertRaisesRegex(ValueError, "unexpected diagnostic ServiceAccount"):
            stage.plan(previous, declaration, ds, pods, policies, None, issuer, trust, binding)
        desired, evidence = stage.plan(previous, declaration, ds, pods, policies, account, issuer, trust, binding)
        self.assertEqual(evidence["accountUID"], ADMISSION_UID)
        self.assertFalse(any(item["kind"] == "ServiceAccount" for item in desired["items"]))
        target = next(item for item in desired["items"] if item["kind"] == "DaemonSet")
        self.assertEqual(target["spec"]["template"]["spec"]["serviceAccountName"], meta["name"])
        self.assertEqual(stage.verify(previous, desired, declaration, ds, pods, policies, account, issuer, trust, binding), evidence)
        takeover = {**desired, "items": [*desired["items"], account]}
        with self.assertRaisesRegex(ValueError, "beyond the reviewed diagnostic wiring"):
            stage.verify(previous, takeover, declaration, ds, pods, policies, account, issuer, trust, binding)
        for key, value in (("annotations", {"fugue.pro/front-workload-uid": "foreign"}), ("labels", {}), ("ownerReferences", [{}]), ("deletionTimestamp", "now")):
            foreign = deepcopy(account)
            foreign["metadata"][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "existing Front account"):
                stage.plan(previous, declaration, ds, pods, policies, foreign, issuer, trust, binding)
        for key, value in (("uid", "22222222-2222-2222-2222-222222222222"), ("finalizers", ["example.test/held"])):
            foreign = deepcopy(account)
            foreign["metadata"][key] = value
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "account incarnation changed"):
                stage.plan(previous, declaration, ds, pods, policies, foreign, issuer, trust, binding)

    def test_prestage_account_pin_requires_v2_front_and_uid(self):
        _, legacy, *_ = self.fixture("front")
        _, dns, *_ = self.admitted_fixture()
        _, front, *_ = self.admitted_fixture("front")
        for declaration, uid in ((legacy, ADMISSION_UID), (dns, ADMISSION_UID), (front, None), (front, "wrong")):
            with self.subTest(declaration=declaration["schema"], role=declaration["role"], uid=uid), self.assertRaises(ValueError):
                stage.load_declaration({**declaration, "prestageAccountUID": uid})

    def test_front_account_baseline_pins_only_the_live_identity(self):
        previous, _, ds, pods, _, _, _, _ = self.fixture("front")
        previous["items"] = previous["items"][:1]
        meta = ds["metadata"]
        ns, name = meta["namespace"], meta["name"]
        meta["uid"] = "22222222-2222-2222-2222-222222222222"
        account = stage.accounts.resource(ns, {"workload": name, "workloadUID": meta["uid"]})
        account["metadata"]["uid"] = ADMISSION_UID
        default = {"kind": "ServiceAccount", "metadata": {"namespace": ns, "name": "default", "uid": "default-uid"}}
        declaration = {"schema": stage.ACCOUNT_BASELINE, "workloadUID": meta["uid"], "prestageAccountUID": ADMISSION_UID}
        forward = deepcopy(previous)
        spec = forward["items"][0]["spec"]["template"]["spec"]
        spec["serviceAccountName"] = name
        ds["spec"]["template"]["spec"] = deepcopy(spec)
        pod = pods[0]
        pod["metadata"]["uid"] = "pod-uid"
        pod["metadata"]["ownerReferences"][0]["uid"] = meta["uid"]
        pod["spec"] = deepcopy(spec)

        def verify(**overrides):
            args = dict(previous=previous, forward=forward, declaration=declaration, daemonset=ds, pods=pods, account=account, default_account=default)
            return stage.verify_front_account_baseline(**{**args, **overrides})

        self.assertEqual(verify()["accountUID"], ADMISSION_UID)
        self.assertEqual(verify()["podUID"], "pod-uid")
        pod_queries = []

        def read(verb, kind, *args):
            self.assertEqual(verb, "get")
            if kind == "daemonset":
                return ds
            if kind == "pods":
                pod_queries.append(args[args.index("-l") + 1])
                return {"items": pods}
            self.assertEqual(kind, "serviceaccount")
            return default if args[0] == "default" else account

        with patch.object(stage.accounts, "no_access"):
            observed = stage.observe_front_account_baseline(previous, forward, declaration, ns, name, read=read)
        self.assertEqual(observed, verify())
        expected = ds["spec"]["selector"]["matchLabels"]
        self.assertEqual([dict(pair.split("=") for pair in query.split(",")) for query in pod_queries],
                         [expected, expected])
        with self.assertRaisesRegex(ValueError, "only pin"):
            verify(forward={**forward, "items": [*forward["items"], account]})
        with self.assertRaisesRegex(ValueError, "incarnation changed"):
            verify(declaration={**declaration, "prestageAccountUID": "33333333-3333-3333-3333-333333333333"})
        with self.assertRaisesRegex(ValueError, "default rollback account"):
            verify(default_account={**default, "imagePullSecrets": [{"name": "test-secret"}]})
        for overrides in ({"automountServiceAccountToken": True}, {"serviceAccountName": "different"}, {"volumes": [{"name": "token", "projected": {"sources": [{"serviceAccountToken": {}}]}}]}):
            with self.subTest(overrides=overrides):
                with self.assertRaisesRegex(ValueError, "not credential-free"):
                    verify(pods=[{**pod, "spec": {**pod["spec"], **overrides}}])

    def test_backend_staging_retains_the_prestaged_account_outside_rollback_custody(self):
        previous, declaration, ds, pods, policies, _, issuer, trust, binding = self.admitted_fixture("front")
        name, ns = ds["metadata"]["name"], ds["metadata"]["namespace"]
        account = stage.accounts.resource(ns, {"workload": name, "workloadUID": ds["metadata"]["uid"]})
        account["metadata"]["uid"] = ADMISSION_UID
        previous["items"][0]["spec"]["template"]["spec"]["serviceAccountName"] = name
        ds["spec"]["template"]["spec"]["serviceAccountName"] = name
        declaration["prestageAccountUID"] = ADMISSION_UID
        args = (declaration, ds, pods, policies, account, issuer, trust, binding)
        forward, evidence = stage.plan(previous, *args)
        self.assertEqual(stage.verify(previous, forward, *args), evidence)
        self.assertNotIn("ServiceAccount", {obj["kind"] for obj in forward["items"]})
        previous["items"].append(account)
        with self.assertRaisesRegex(ValueError, "already owned"):
            stage.plan(previous, *args)

    def admitted_fixture(self, role="dns"):
        previous, declaration, daemonset, pods, policies, account, issuer, trust = self.fixture(role)
        name = stage.enrollment.WORKER_V2_BINDINGS + "-standby-1"
        issuer_image = declaration["renewerImage"].rsplit(":", 1)[0] + ":" + "c" * 64
        spec = issuer["spec"]["template"]["spec"]
        spec["containers"][0]["image"] = issuer_image
        spec["volumes"][0]["configMap"]["name"] = name
        binding = {"kind": "ConfigMap", "immutable": True, "metadata": {"name": name, "namespace": daemonset["metadata"]["namespace"], "uid": ADMISSION_UID}}
        declaration.update(schema="fugue.passive-asn-backend-stage/v2", issuerImage=issuer_image)
        self.set_binding(binding, declaration, "other-dns", "other-daemonset")
        return previous, declaration, daemonset, pods, policies, account, issuer, trust, binding

    def set_binding(self, binding, declaration, workload, uid, service_account="other-dns"):
        raw = json.dumps({"schema": "fugue.passive-asn-diagnostic-binding/v1", "bindings": [{"namespace": binding["metadata"]["namespace"], "kind": "DaemonSet", "name": workload, "uid": uid, "serviceAccount": service_account}]})
        binding["data"] = {"bindings.json": raw}
        declaration["issuerBinding"] = {"name": binding["metadata"]["name"], "sha256": hashlib.sha256(raw.encode()).hexdigest()}

    def test_stage_with_pod_binding_pins_exact_document_and_forbids_shadow_projection(self):
        from scripts import test_deploy_passive_asn_enrollment as fixture
        previous, declaration, ds, pods, policies, account, issuer, trust, binding = self.admitted_fixture()
        enrollment = fixture.IssuerReleaseCase()
        enrollment.setUp()
        deploy = next(item for item in enrollment.manifest["items"] if item["kind"] == "Deployment")
        template = issuer["spec"]["template"] = deploy["spec"]["template"]
        spec = template["spec"]
        signer = spec["containers"][0]
        signer["image"] = declaration["issuerImage"]
        raw = json.dumps(json.loads(binding["data"]["bindings.json"]), sort_keys=True, separators=(",", ":"))
        signer["args"] = stage.enrollment.bound_args(raw)
        signer["volumeMounts"] = [m for m in signer["volumeMounts"] if m["name"] != "bindings"]
        spec["volumes"] = [v for v in spec["volumes"] if v["name"] != "bindings"]
        digest = hashlib.sha256(raw.encode()).hexdigest()
        declaration["issuerBinding"] = {"name": None, "sha256": digest}
        args = previous, declaration, ds, pods, policies, account, issuer, trust
        _, evidence = stage.plan(*args)
        self.assertEqual(evidence["issuerBindingDigest"], digest)
        self.assertNotIn("issuerBindingUID", evidence)
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            stage.plan(*args, binding)
        declaration["issuerBinding"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "exact reviewed immutable"):
            stage.plan(*args)

    def test_stage_after_an_exact_issuer_admission_keeps_the_reviewed_renewer(self):
        previous, *state = self.admitted_fixture()
        desired, evidence = stage.plan(previous, *state)
        self.assertEqual(evidence["issuerBindingUID"], ADMISSION_UID)
        self.assertEqual(stage.verify(previous, desired, *state), evidence)
        target = next(row for row in desired["items"] if row["kind"] == "DaemonSet")
        containers = target["spec"]["template"]["spec"]["containers"]
        self.assertEqual(next(c for c in containers if c["name"] == "diagnostic-renewer")["image"], state[0]["renewerImage"])

    def test_comparison_binding_does_not_change_the_reviewed_backend_helper(self):
        _, declaration, *_ = self.admitted_fixture()
        backends = {"schema": "fugue.passive-asn-backend-admission/v1", "bindingName": declaration["issuerBinding"]["name"], "renewerImage": declaration["renewerImage"]}
        stage.verify_reviewed_issuer(declaration, backends)
        name = stage.enrollment.WORKER_V2_BINDINGS + "-compare-1"
        declaration["issuerBinding"]["name"] = name
        comparison = {"schema": "fugue.passive-asn-comparison-binding/v1", "bindingName": name}
        stage.verify_reviewed_issuer(declaration, backends, comparison)
        for invalid in (None, {**comparison, "bindingName": name + "-other"}, {**comparison, "schema": "wrong"}):
            with self.subTest(comparison=invalid), self.assertRaisesRegex(ValueError, "reviewed issuer binding"):
                stage.verify_reviewed_issuer(declaration, backends, invalid)
        with self.assertRaisesRegex(ValueError, "reviewed backend admission"):
            stage.verify_reviewed_issuer(declaration, {**backends, "renewerImage": declaration["issuerImage"]}, comparison)

    def test_rejects_binding_drift_or_an_already_admitted_backend(self):
        previous, *state, binding = self.admitted_fixture()
        for invalid in (None, {**binding, "immutable": False}, {**binding, "data": {"bindings.json": binding["data"]["bindings.json"] + "\n"}}):
            with self.subTest(binding=invalid), self.assertRaisesRegex(ValueError, "binding"):
                stage.plan(previous, *state, invalid)
        for name, uid, account in ((state[1]["metadata"]["name"], "old-uid", "other-dns"), ("other-dns", state[1]["metadata"]["uid"], "other-dns"), ("other-dns", "old-uid", state[1]["metadata"]["name"])):
            self.set_binding(binding, state[0], name, uid, account)
            with self.assertRaisesRegex(ValueError, "already admitted"):
                stage.plan(previous, *state, binding)

    def test_component_resource_set_is_strictly_identity_ordered(self):
        for role in ("dns", "front"):
            with self.subTest(role=role):
                previous, *state = self.fixture(role)
                previous["items"] = [obj for obj in previous["items"] if obj["kind"] != "Service"]
                desired, evidence = stage.plan(previous, *state)
                self.assertEqual([obj["kind"] for obj in desired["items"]], ["DaemonSet", "NetworkPolicy", "ServiceAccount"])
                self.assertEqual(stage.verify(previous, desired, *state), evidence)
                desired["items"][1:] = reversed(desired["items"][1:])
                with self.assertRaisesRegex(ValueError, "beyond the reviewed diagnostic wiring"):
                    stage.verify(previous, desired, *state)
