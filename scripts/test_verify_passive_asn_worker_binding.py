from copy import deepcopy
import json
from unittest import TestCase
from unittest.mock import Mock, patch

from scripts import test_deploy_passive_asn_enrollment as fixtures
from scripts import verify_passive_asn_worker_binding as binding


class WorkerBindingTest(TestCase):
    declaration = {
        "schema": "fugue.passive-asn-worker-binding/v1", "workerRevision": "f" * 40,
        "workerImage": "ghcr.io/yym68686/fugue-observation-worker@sha256:" + "e" * 64,
        "workerReleasePodUID": "11aa2222-3333-4444-5555-66667777aaaa",
    }

    def test_continuous_observation_is_required_without_an_explicit_skip(self):
        self.assertTrue(binding.requires_continuous_renewal(binding.load_declaration(self.declaration)))
        for mode in ("required", "skipped"):
            admission = binding.load_declaration({**self.declaration, "continuousRenewalObservation": mode})
            self.assertEqual(binding.requires_continuous_renewal(admission), mode == "required")
        for invalid in (False, None, "", "passed"):
            with self.subTest(mode=invalid), self.assertRaises(binding.ProvisionError):
                binding.load_declaration({**self.declaration, "continuousRenewalObservation": invalid})

    def test_skip_refuses_to_start_continuous_observation(self):
        admission = binding.load_declaration({**self.declaration, "continuousRenewalObservation": "skipped"})
        with patch.object(binding, "wait_for_renewal") as poll:
            with self.assertRaisesRegex(binding.ProvisionError, "skipped"):
                binding.continue_after(None, None, None, admission, None, None, None, None)
            poll.assert_not_called()

    def test_binding_proof_records_skip_without_claiming_renewal(self):
        prior = {"deploymentUID": "issuer", "originalBindingUID": "original", "trustUID": "trust",
                 "serviceUID": "service", "generation": 1, "podUID": "previous", "activeBindingUID": "original"}
        active = {**prior, "generation": 2, "podUID": "new", "activeBindingUID": "new-binding"}
        worker = {"podUID": "worker-pod", "deploymentUID": "worker", "workerRevision": "worker-revision",
                  "workerImage": "worker-image", "renewerImage": "renewer", "runtimeFingerprint": "worker-process",
                  "credentialUsable": True, "collectionEnabled": False}
        before = {"issuer": prior, "worker": worker, "issuerRollback": ["revision", "image"]}
        with (patch.object(binding, "verify_active", return_value=active),
              patch.object(binding, "observe_worker", return_value=worker),
              patch.object(binding, "check_issuer_rollback") as rollback,
              patch.object(binding, "wait_for_renewal") as poll):
            for mode, expected in (("required", "not_checked"), ("skipped", "skipped")):
                admission = binding.load_declaration({**self.declaration, "continuousRenewalObservation": mode})
                result = binding.verify_after(None, None, None, admission, None, None, None, before)
                self.assertEqual(result["continuousCredentialRenewal"], expected)
                self.assertNotIn("renewal", result)
                self.assertFalse(result["worker"]["collectionEnabled"])
            self.assertEqual(rollback.call_count, 2)
            poll.assert_not_called()

    def test_render_pins_only_the_new_worker_and_preserves_the_original_configmap(self):
        setup = fixtures.IssuerReleaseCase()
        setup.setUp()
        previous, standby, network = setup.manifest, setup.release, setup.network
        declaration = binding.load_declaration(self.declaration)
        forward = binding.render(previous, standby, network, declaration)
        binding.verify_manifest(previous, forward, standby, network, declaration)
        original = next(obj for obj in previous["items"] if obj["metadata"]["name"] == binding.issuer.BINDINGS)
        self.assertIn(original, forward["items"])
        work = binding.binding_release(standby, declaration)
        self.assertEqual(work["worker"]["image"], declaration["workerImage"])
        self.assertEqual(work["worker"]["accountUID"], standby["worker"]["accountUID"])
        self.assertEqual(work["worker"]["workloadUID"], standby["worker"]["workloadUID"])
        for mutation in (
                lambda f: f["items"].remove(original),
                lambda f: next(obj for obj in f["items"] if obj["kind"] == "NetworkPolicy")["spec"]["egress"].clear(),
                lambda f: next(obj for obj in f["items"] if obj["metadata"]["name"] == binding.issuer.WORKER_V2_BINDINGS).update(immutable=False),
        ):
            unsafe = deepcopy(forward)
            mutation(unsafe)
            with self.assertRaises(binding.ProvisionError):
                binding.verify_manifest(previous, unsafe, standby, network, declaration)
        with self.assertRaises(binding.ProvisionError):
            binding.render(previous, standby, network, {**declaration, "workerImage": standby["worker"]["image"]})

    def test_renewal_proof_requires_more_than_one_leaf_lifetime(self):
        elapsed = 0
        def sleep(seconds):
            nonlocal elapsed
            elapsed += seconds
        def read():
            return {"credentialUsable": elapsed >= 12, "checkedAt": 1000 + elapsed // 30 * 30}
        result = binding.wait_for_renewal(read, clock=lambda: elapsed, sleep=sleep)
        self.assertGreater(result["renewedUsableCheckAt"] - result["initialUsableCheckAt"], 600)

    def test_binary_only_transition_must_retain_the_installed_binding(self):
        setup = fixtures.IssuerReleaseCase()
        setup.setUp()
        origin, standby, network = setup.manifest, setup.release, setup.network
        retained = binding.render(origin, standby, network, self.declaration)
        self.assertFalse(binding.verify_transition(origin, retained, standby, network, self.declaration))
        self.assertTrue(binding.verify_transition(retained, retained, standby, network, self.declaration, origin))
        changed = deepcopy(retained)
        next(obj for obj in changed["items"] if obj["metadata"]["name"] == binding.issuer.WORKER_V2_BINDINGS)["data"].clear()
        with self.assertRaises(binding.ProvisionError):
            binding.verify_transition(retained, changed, standby, network, self.declaration, origin)
        with self.assertRaises(binding.ProvisionError):
            binding.verify_transition(changed, changed, standby, network, self.declaration, origin)

    def test_binary_only_transition_needs_current_credential_and_retains_both_bindings(self):
        prior = {"deploymentUID": "issuer", "originalBindingUID": "original", "trustUID": "trust",
                 "serviceUID": "service", "generation": 1, "podUID": "previous", "activeBindingUID": "active"}
        active = {**prior, "generation": 2, "podUID": "new"}
        worker = {k: k for k in ("podUID", "deploymentUID", "workerRevision", "workerImage",
                                "renewerImage", "runtimeFingerprint")}
        worker.update(credentialUsable=True, collectionEnabled=False)
        predecessor = {"revision": "revision", "image": "image"}
        admission = {**self.declaration, "continuousRenewalObservation": "skipped"}
        provision = Mock()
        with (patch.object(binding, "verify_active", side_effect=[prior, prior, active, {**active, "activeBindingUID": "replacement"}]) as live,
              patch.object(binding, "observe_worker", return_value=worker) as observe,
              patch.object(binding, "check_issuer_rollback") as rollback,
              patch.object(binding, "wait_for_renewal") as poll):
            before = binding.preflight(provision, None, None, admission, predecessor, None, None, retained=True)
            provision.get.assert_not_called()
            result = binding.verify_after(provision, None, None, admission, None, None, None, before, retained=True)
            self.assertEqual(result["continuousCredentialRenewal"], "skipped")
            self.assertTrue(all(call.kwargs == {"new": True} for call in live.call_args_list))
            self.assertEqual([call.kwargs for call in observe.call_args_list], [{"usable": True}, {"usable": True}])
            rollback.assert_called_once_with(provision, None, ["revision", "image"], retained=True)
            poll.assert_not_called()
            with self.assertRaises(binding.ProvisionError):
                binding.verify_after(provision, None, None, admission, None, None, None, before, retained=True)

    def test_renewal_refuses_interruption_or_stale_checks(self):
        for state in ("lost leaf", "gap", "clock regress", "frozen"):
            with self.subTest(state=state), self.assertRaises(binding.ProvisionError):
                elapsed = 0
                def sleep(seconds):
                    nonlocal elapsed
                    elapsed += seconds
                def read():
                    checked = 1000 + elapsed
                    if state == "gap" and elapsed > 80:
                        checked += 65
                    elif state == "clock regress" and elapsed > 80:
                        checked -= 30
                    elif state == "frozen":
                        checked = 1000
                    return {"credentialUsable": state != "lost leaf" or elapsed <= 80, "checkedAt": checked}
                binding.wait_for_renewal(read, clock=lambda: elapsed, sleep=sleep)

    def test_same_pod_with_a_restarted_process_cannot_count_as_renewal(self):
        images = {binding.worker.wiring.CONTAINER: "worker", binding.worker.wiring.RENEWER: "renewer"}
        states = [{"name": name, "imageID": image, "containerID": "runtime://" + name, "restartCount": 0,
                   "ready": True, "state": {"running": {}}} for name, image in images.items()]
        pod = {"metadata": {"uid": "same-pod"}, "status": {"containerStatuses": states}}
        before = {"podUID": "same-pod", "podName": "pod", "workerImage": "worker", "renewerImage": "renewer",
                  "runtimeFingerprint": binding.runtime_fingerprint(pod)}
        states.reverse()
        self.assertEqual(binding.runtime_fingerprint(pod), before["runtimeFingerprint"])
        for field, value in (("containerID", "runtime://new-instance"), ("restartCount", 1), ("restartCount", None)):
            with self.subTest(field=field, value=value), self.assertRaises(binding.ProvisionError):
                changed = deepcopy(pod)
                changed["status"]["containerStatuses"][0][field] = value
                provision = Mock()
                provision.get.return_value = changed
                try:
                    binding.worker_metrics(provision, before)
                finally:
                    provision.kube.assert_not_called()

    def test_issuer_service_cannot_route_around_the_bound_ready_pod(self):
        endpoint = {"conditions": {"ready": True, "serving": True, "terminating": False},
                    "addresses": ["192.0.2.1"], "targetRef": {"kind": "Pod", "namespace": binding.gate.NAMESPACE,
                                                             "name": "example-pod", "uid": "exact-pod"}}
        slice_ = {"metadata": {"ownerReferences": [{"kind": "Service", "uid": "service", "controller": True}]},
                  "addressType": "IPv4", "ports": [{"name": "https", "port": 8443, "protocol": "TCP"}],
                  "endpoints": [endpoint]}
        provision = Mock()
        service = {"metadata": {"uid": "service"}}
        provision.get.return_value = {"metadata": {"uid": "exact-pod"}, "status": {"podIP": "192.0.2.1"}}
        provision.kube.return_value = json.dumps({"items": [slice_]})
        self.assertEqual(binding.verify_service_endpoint(provision, service, ("example-pod", "exact-pod")), "service")
        for mutate in (lambda s: s["endpoints"].append(endpoint),
                       lambda s: s["endpoints"][0]["targetRef"].update(uid="another-pod"),
                       lambda s: s["endpoints"][0].update(addresses=["192.0.2.2"]),
                       lambda s: s["endpoints"][0]["conditions"].update(terminating=True),
                       lambda s: s["metadata"]["ownerReferences"][0].update(uid="another-service")):
            wrong = deepcopy(slice_)
            mutate(wrong)
            provision.kube.return_value = json.dumps({"items": [wrong]})
            with self.assertRaises(binding.ProvisionError):
                binding.verify_service_endpoint(provision, service, ("example-pod", "exact-pod"))
