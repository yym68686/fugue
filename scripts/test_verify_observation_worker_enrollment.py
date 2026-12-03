from copy import deepcopy
from hashlib import sha256
import json
from unittest import TestCase

from scripts import prepare_observation_worker_diagnostic_wiring as wiring
from scripts.test_prepare_observation_worker_diagnostic_wiring import standby_manifest
from scripts import verify_observation_worker_enrollment as verify
from scripts.provision_observation_worker_database import ProvisionError


class EnrollmentOnlyVerificationTest(TestCase):
    def setUp(self):
        self.standby = standby_manifest()
        self.helper_image = "ghcr.io/yym68686/fugue-observation-identity@sha256:" + "a" * 64
        self.options = {"renewer_image": self.helper_image, "trust": "fugue-observation-identity-r1",
                        "origin": "https://fugue-observation-identity.fugue-system.svc:8443"}
        self.rendered = wiring.prepare(self.standby, **self.options)
        self.template = next(obj for obj in self.rendered["items"] if obj["kind"] == "Deployment")["spec"]["template"]

    def test_manifest_changes_only_the_declared_enrollment_wiring(self):
        self.assertEqual(verify.verify_manifest(self.standby, self.rendered, self.helper_image), self.template)
        for changed in (
            wiring.prepare(self.standby, **self.options, with_inventory=True),
            wiring.prepare(self.standby, **{**self.options, "trust": "outside-roots"}),
            {**self.rendered, "items": self.rendered["items"] + [{"kind": "Role"}]},
        ):
            with self.assertRaises(ProvisionError):
                verify.verify_manifest(self.standby, changed, self.helper_image)
        with self.assertRaises(ProvisionError):
            verify.verify_manifest(self.standby, self.rendered, "registry.example/unrelated@sha256:" + "a" * 64)

    def test_rollout_only_enrollment_uses_declared_credential_ports(self):
        pod = deepcopy(self.template)
        next(m for m in pod["spec"]["containers"][1]["volumeMounts"] if m["name"] == "passive-asn-bundle").pop("readOnly")
        pod["spec"]["volumes"][0]["configMap"]["defaultMode"] = 420
        for probe_name in ("readinessProbe", "livenessProbe"):
            probe = pod["spec"]["containers"][0][probe_name]
            probe.update(failureThreshold=3, successThreshold=1)
            probe["httpGet"]["scheme"] = "HTTP"
        verify.verify_template(pod, self.template)
        self.assertNotIn("passive-asn-inventory", {v["name"] for v in pod["spec"]["volumes"]})
        for change in (
            lambda s: s.update(automountServiceAccountToken=True),
            lambda s: s.update(shareProcessNamespace=True),
            lambda s: s.update(imagePullSecrets=[{"name": "unapproved"}]),
            lambda s: s["containers"][0]["volumeMounts"].append(s["containers"][1]["volumeMounts"][-1]),
            lambda s: s["containers"][1].update(envFrom=[{"secretRef": {"name": "db"}}]),
            lambda s: s["containers"][1].update(image="example.test/unapproved:latest"),
            lambda s: s["containers"][0]["readinessProbe"]["httpGet"].update(path="/other"),
            lambda s: s["containers"][0]["env"][-1].update(value="compare"),
            lambda s: s["volumes"][-1]["projected"]["sources"][0]["serviceAccountToken"].pop("audience"),
            lambda s: s["volumes"][0]["configMap"].update(name="unapproved"),
            lambda s: s["volumes"].append({"name": "ambient", "projected": {"sources": [{"serviceAccountToken": {}}]}}),
        ):
            with self.subTest(change=change), self.assertRaises(ProvisionError):
                pod = deepcopy(self.template)
                change(pod["spec"])
                verify.verify_template(pod, self.template)

    def test_pod_status_requires_actual_digest_for_each_running_container(self):
        main_image = "registry.example/worker@sha256:" + "b" * 64
        def status(name, image):
            return {"name": name, "ready": True, "containerID": "runtime://id", "imageID": image, "state": {"running": {}}}
        pod = {"status": {"containerStatuses": [status(wiring.CONTAINER, main_image), status(wiring.RENEWER, self.helper_image)]}}
        verify.verify_running_images(pod, main_image, self.helper_image)
        pod["status"]["containerStatuses"][1]["imageID"] = main_image
        with self.assertRaises(ProvisionError):
            verify.verify_running_images(pod, main_image, self.helper_image)

    def test_recovery_binds_the_failed_actions_atom_and_preserves_its_original_lkg(self):
        def image(char):
            return "ghcr.io/yym68686/fugue-observation-worker@sha256:" + char * 64

        def target(char):
            return {"present": True, "configSha": char * 40, "ociRevision": char * 40,
                    "manifestSha": char * 40, "imageRef": image(char)}

        intent = {"supersedesFailedConfigSha": "f" * 40, "expectedPreviousPresent": True,
                  "expectedPreviousConfigSha": "a" * 40, "expectedPreviousManifestSha": "a" * 40,
                  "expectedPreviousOciRevision": "a" * 40, "expectedPreviousImageDigest": image("a").split("@")[1]}
        release = {"worker": {"revision": "a" * 40, "image": image("a"), "workloadUID": "worker-uid"}}
        common = {"apiVersion": "release.fugue.dev/v2", "component": "observation-worker", "configSha": "f" * 40}
        plan_digest = "sha256:" + "c" * 64
        execution = {**common, "kind": "DeclarativeComponentExecutionPlan", "planDigest": plan_digest,
                     "forward": target("f"), "lkg": target("a"), "prewrite": {"uid": "worker-uid"}}
        terminal = {**common, "kind": "DeclarativeComponentExecutionResult", "executionPlanDigest": plan_digest,
                    "status": "recovery-required", "reason": "lkg-unproven", "failureClass": "forward_convergence",
                    "forwardApplyCount": 1, "lkgApplyCount": 1}

        def load(prepared, outcome, *, altered=False):
            prepared_raw, outcome_raw = (json.dumps(v).encode() for v in (prepared, outcome))
            recovery = {"schema": "fugue.observation-worker.enrollment-recovery/v1",
                        "failedRun": "123456", "failedAttempt": "1",
                        "executionArtifactSha256": sha256(prepared_raw).hexdigest(),
                        "terminalArtifactSha256": sha256(outcome_raw).hexdigest()}
            if altered:
                outcome_raw += b"\n"
            return verify.failed_worker_from_receipts(recovery, prepared_raw, outcome_raw, intent, release)

        self.assertEqual(load(execution, terminal)["image"], image("f"))
        for rejected in (
            ({**execution, "lkg": target("f")}, terminal),
            ({**execution, "prewrite": {"uid": "other"}}, terminal),
            (execution, {**terminal, "executionPlanDigest": "sha256:" + "d" * 64}),
            (execution, {**terminal, "status": "verified"}),
            (execution, {**terminal, "forwardApplyCount": 0}),
        ):
            with self.assertRaises(ProvisionError):
                load(*rejected)
        with self.assertRaisesRegex(ProvisionError, "reviewed Actions artifacts"):
            load(execution, terminal, altered=True)

    def test_only_fresh_exact_metrics_count_as_enrollment_only(self):
        raw = '''fugue_passive_asn_shadow_status{status="enrollment_only"} 1.000000
fugue_passive_asn_shadow_classification{status="not_compared"} 1.000000
fugue_passive_asn_shadow_last_complete_timestamp_seconds 0.000000
fugue_passive_asn_shadow_reference_timestamp_seconds 0.000000
fugue_passive_asn_shadow_credential_usable 0.000000
fugue_passive_asn_shadow_credential_checked_timestamp_seconds 100.000000
fugue_passive_asn_shadow_backends{role="front",state="expected"} 0.000000
fugue_passive_asn_shadow_backends{role="front",state="read"} 0.000000
fugue_passive_asn_shadow_backends{role="dns",state="expected"} 0.000000
fugue_passive_asn_shadow_backends{role="dns",state="read"} 0.000000
fugue_passive_asn_shadow_backends{role="dns",state="wire_verified"} 0.000000
fugue_passive_asn_shadow_backends{role="dns",state="asn_verified"} 0.000000
'''
        self.assertEqual(verify.read_enrollment_metrics(raw, 131, expect_usable=False),
                         {"credentialUsable": False, "checkedAt": 100, "collectionEnabled": False})
        self.assertTrue(verify.read_enrollment_metrics(raw.replace("credential_usable 0", "credential_usable 1"), 101,
                                                       expect_usable=True)["credentialUsable"])
        for unsafe, now in (
            (raw, 166), (raw, 94), (raw + raw, 131), (raw.replace("enrollment_only", "complete"), 131),
            (raw.replace('state="expected"} 0', 'state="expected"} 1'), 131),
            (raw.replace("credential_usable 0", "credential_usable 1"), 131),
        ):
            with self.subTest(now=now), self.assertRaises(ProvisionError):
                verify.read_enrollment_metrics(unsafe, now, expect_usable=False)
