import json
import unittest
from unittest.mock import Mock, patch

from scripts import verify_diagnostic_candidate as guard
from scripts.test_prepare_passive_asn_comparison_issuer import backend


class DiagnosticSelectionTest(unittest.TestCase):
    def setUp(self):
        self.binding, self.selector = backend("candidate", "dns", "1", "2")
        self.cluster = Mock()
        self.name = "binding-current"
        self.revision = "b" * 40
        self.image = "ghcr.io/yym68686/fugue-observation-identity@sha256:" + "1" * 64
        self.receipt = {"component": guard.issuer.standby.COMPONENT, "apiVersion": "release.fugue.dev/v2",
                        "kind": "ImmutableComponentArtifactReceipt", "immutableRef": self.image,
                        "topDigest": self.image.split("@")[1], "receiptDigest": "sha256:" + "2"*64,
                        "sourceSha": self.revision, "configSha": self.revision, "ociRevision": self.revision}
        self.objects = {"monitor": {"metadata": {"resourceVersion": "22"}}, guard.issuer.WORKLOAD: {}}
        self.cluster.get.side_effect = lambda _, name: self.objects[name]
        self.pod = {"spec": {"containers": [{"name": guard.admission.RENEWER}]},
                    "metadata": {"ownerReferences": [{"controller": True, "kind": "DaemonSet", "uid": self.binding["uid"]}]}}
        self.install([self.binding])

    def install(self, rows):
        self.config = {"kind": "ConfigMap", "metadata": {"name": self.name, "uid": "pinned"}, "immutable": True,
                       "data": {"bindings.json": json.dumps({"bindings": rows})}}
        self.objects[self.name] = self.config
        volumes = [{"name": "bindings", "configMap": {"name": self.name}}]
        deploy = {"kind": "Deployment", "metadata": {"name": guard.issuer.WORKLOAD},
                  "spec": {"template": {"spec": {"volumes": volumes}}}}
        manifest = json.dumps({"items": [deploy, self.config]})
        self.data = {"forward.json": manifest, "artifact-receipt.json": json.dumps(self.receipt)}
        self.record = {"artifactDigest": self.receipt["receiptDigest"], "forwardManifestDigest": guard.digest(manifest),
                       "configSha": self.revision}
        self.execution = {"forward": {"present": True, "imageRef": self.image, "ociRevision": self.revision,
                                      "manifestDigest": guard.digest(manifest)}}

    def verify(self):
        current = ("monitor", "22", self.data, self.record, self.execution)
        with (patch.object(guard, "verified_record", return_value=current),
              patch.object(guard.issuer, "running_identity", return_value=("deployment", 1, [("pod","uid")])),
              patch.object(guard.admission.existing, "verify_service_endpoint") as endpoint):
            result = guard.mounted_admission(self.cluster, self.binding)
            endpoint.assert_called_once_with(self.cluster, {}, ("pod", "uid"))
            return result

    def test_pod_binding_requires_exact_running_args_and_unchanged_pointer(self):
        from scripts import test_deploy_passive_asn_enrollment as fixture
        enrollment = fixture.IssuerReleaseCase()
        enrollment.setUp()
        deploy = next(item for item in enrollment.manifest["items"] if item["kind"] == "Deployment")
        spec = deploy["spec"]["template"]["spec"]
        raw = json.dumps({"schema": "fugue.passive-asn-diagnostic-binding/v1", "bindings": [self.binding]},
                         sort_keys=True, separators=(",", ":"))
        spec["volumes"] = [v for v in spec["volumes"] if v["name"] != "bindings"]
        signer = spec["containers"][0]
        signer["volumeMounts"] = [m for m in signer["volumeMounts"] if m["name"] != "bindings"]
        signer["args"] = guard.issuer.bound_args(raw)
        manifest = json.dumps({"items": [deploy, self.config]})
        self.data["forward.json"] = manifest
        self.execution["forward"]["manifestDigest"] = self.record["forwardManifestDigest"] = guard.digest(manifest)
        current = ("monitor", "22", self.data, self.record, self.execution)

        def running(_, identity, validate):
            validate(deploy["spec"]["template"], identity)
            return "deployment", 1, [("pod", "uid")]

        with (patch.object(guard, "verified_record", return_value=current),
              patch.object(guard.issuer, "running_identity", side_effect=running),
              patch.object(guard.admission.existing, "verify_service_endpoint")):
            self.assertEqual(guard.released_image(self.binding), self.binding["image"])
            guard.mounted_admission(self.cluster, self.binding)
            self.assertNotIn(self.name, [call.args[1] for call in self.cluster.get.call_args_list])
            with patch.dict(signer, args=guard.issuer.ARGS), self.assertRaises(guard.ProvisionError):
                guard.mounted_admission(self.cluster, self.binding)
            self.objects["monitor"]["metadata"]["resourceVersion"] = "23"
            with self.assertRaisesRegex(guard.ProvisionError, "changed"):
                guard.mounted_admission(self.cluster, self.binding)

    def test_binding_must_be_current_immutable_and_served(self):
        self.assertEqual(self.verify(), self.name)
        with patch.dict(self.config, immutable=False), self.assertRaisesRegex(guard.ProvisionError, "immutable"):
            self.verify()
        with patch.dict(self.config, data={}), self.assertRaisesRegex(guard.ProvisionError, "immutable"):
            self.verify()
        self.objects["monitor"]["metadata"]["resourceVersion"] = "23"
        with self.assertRaisesRegex(guard.ProvisionError, "changed"):
            self.verify()

    def test_declared_rotation_can_wait_for_a_verified_predecessor_but_never_select_it(self):
        old = dict(self.binding, image="registry.example/dns@sha256:" + "3" * 64)
        self.install([old])
        current = ("monitor", "22", self.data, self.record, self.execution)
        with patch.object(guard, "verified_record", return_value=current):
            self.assertEqual(guard.released_image(self.binding), old["image"])
            with self.assertRaisesRegex(guard.ProvisionError, "unique"):
                guard.mounted_admission(self.cluster, self.binding)
            with self.assertRaisesRegex(guard.ProvisionError, "unique"):
                guard.released_image(dict(self.binding, uid="other"))
            with patch.dict(self.record, forwardManifestDigest="stale"), self.assertRaisesRegex(guard.ProvisionError, "manifest"):
                guard.released_image(self.binding)

    def test_stale_image_uid_or_duplicate_in_valid_release_cannot_authorize_selection(self):
        for rows in ([], [dict(self.binding, image=self.image)], [dict(self.binding, uid="stale")],
                     [dict(self.binding, serviceAccountUID="replaced")], [self.binding, self.binding]):
            self.install(rows)
            with self.subTest(count=len(rows)), self.assertRaisesRegex(guard.ProvisionError, "unique"):
                self.verify()

    def test_role_owner_and_running_images_precede_issuer_check(self):
        with (patch.object(guard.issuer.standby, "Cluster", return_value=self.cluster),
              patch.object(guard.admission, "load_declaration", return_value=(self.name, self.image, [(self.binding,self.selector)])),
              patch.object(guard.admission, "verify_running_backend") as verify,
              patch.object(guard, "mounted_admission") as mounted):
            guard.require_admission({"spec":{"containers":[{"name":"dns"}]}}, "dns")
            self.cluster.get.assert_not_called()
            with self.assertRaisesRegex(ValueError, "role"):
                guard.require_admission(self.pod, "front")
            self.objects[self.binding["name"]] = {}
            verify.side_effect = guard.ProvisionError("backend image drift")
            with self.assertRaisesRegex(ValueError, "image drift"):
                guard.require_admission(self.pod, "dns")
            mounted.assert_not_called()
            verify.side_effect = None
            guard.require_admission(self.pod, "dns")
            mounted.assert_called_once_with(self.cluster, self.binding)
