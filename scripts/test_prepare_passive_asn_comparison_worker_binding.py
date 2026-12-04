from copy import deepcopy
import json
from unittest import TestCase
from unittest.mock import Mock, patch

from scripts import prepare_passive_asn_comparison_issuer as backend_admission
from scripts import prepare_passive_asn_comparison_worker_binding as worker_admission
from scripts import test_prepare_passive_asn_comparison_issuer as fixtures
from scripts import test_verify_passive_asn_comparison as stage_fixtures
from scripts import verify_passive_asn_worker_binding as enrolled
from scripts.provision_observation_worker_database import ProvisionError


class ComparisonWorkerBindingTest(TestCase):
    def setUp(self):
        setup = fixtures.ComparisonIssuerTest()
        setup.setUp()
        self.previous = setup.render()
        self.release = enrolled.binding_release(setup.standby, setup.admission)
        self.backends = setup.backends
        self.name = worker_admission.SUFFIX + "1"
        self.image = self.release["worker"]["image"].split("@")[0] + "@sha256:" + "a" * 64

    def render(self, previous=None, **options):
        return worker_admission.render(self.previous if previous is None else previous, self.release, self.backends,
                                       **({"name": self.name, "image": self.image} | options))

    def test_preserves_existing_binding_bytes_and_admits_only_candidate_and_incumbent(self):
        original = deepcopy(self.previous)
        updated = self.render()
        self.assertEqual(self.previous, original)
        self.assertEqual(backend_admission.mounted_binding(updated), self.name)
        before, after = map(backend_admission.resource_index, (original, updated))
        deployment = ("Deployment", worker_admission.issuer.WORKLOAD)
        old_binding = ("ConfigMap", backend_admission.mounted_binding(original))
        self.assertEqual(after.keys() - before.keys(), {("ConfigMap", self.name)})
        for key in before.keys() - {deployment}:
            self.assertEqual(after[key], before[key])
        old = json.loads(before[old_binding]["data"]["bindings.json"])
        new = json.loads(after["ConfigMap", self.name]["data"]["bindings.json"])
        self.assertEqual(new["bindings"][0], {**old["bindings"][0], "image": self.image,
                                             "rollbackImage": self.release["worker"]["image"]})
        self.assertEqual(new["bindings"][1:], old["bindings"][1:])

    def test_refuses_old_non_pinned_or_foreign_image_and_changed_predecessor(self):
        for image in (self.release["worker"]["image"], self.release["rollback"]["image"],
                      "registry.example/worker:latest", "registry.example/worker@sha256:" + "a" * 64):
            with self.subTest(image=image), self.assertRaises(ProvisionError):
                self.render(image=image)
        with self.assertRaises(ProvisionError):
            self.render(self.render(), name=worker_admission.SUFFIX + "2")
        changed = deepcopy(self.previous)
        name = backend_admission.mounted_binding(changed)
        binding = backend_admission.resource_index(changed)["ConfigMap", name]
        body = json.loads(binding["data"]["bindings.json"])
        body["bindings"].pop()
        binding["data"]["bindings.json"] = json.dumps(body)
        with self.assertRaisesRegex(ProvisionError, "does not match"):
            self.render(changed)

    def test_pins_the_stage_evidence_artifact_and_unchanged_api_writer(self):
        setup = stage_fixtures.StagedComparisonTest()
        setup.setUp()
        image, rev = setup.receipt['immutableRef'], setup.receipt['ociRevision']
        prior = {'revision': setup.admission['workerRevision'], 'image': setup.admission['workerImage']}
        declaration = {'schema': 'fugue.passive-asn-comparison-binding/v1', 'bindingName': self.name,
                       'workerRevision': rev, 'workerImage': image, 'stageRun': '123456', 'stageAttempt': '1'}
        result = {'owner': 'api', 'revision': rev, 'image': image, 'rollbackRevision': prior['revision'],
                  'rollbackImage': prior['image'], 'continuousCredentialRenewal': 'not_checked',
                  'credentialUsable': False, 'comparisonRead': False, 'checkpointWrite': False,
                  'podUID': setup.admission['workerReleasePodUID'], 'generation': 6}
        self.assertEqual(worker_admission.staged_target(declaration, setup.receipt, result, prior)['image'], image)
        for changed in ({'owner': 'worker'}, {'image': prior['image']}, {'checkpointWrite': True},
                        {'comparisonRead': True}, {'credentialUsable': True},
                        {'continuousCredentialRenewal': 'verified'}, {'generation': True}, {'podUID': ''}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ProvisionError, 'exact verified no-grant'):
                worker_admission.staged_target(declaration, setup.receipt, {**result, **changed}, prior)

    @patch.object(worker_admission.stage, 'observe_denied_current', return_value={'credentialUsable': True})
    @patch.object(worker_admission.stage, 'worker_metrics', side_effect=('unavailable', 'current'))
    @patch.object(worker_admission.stage, 'verify_denied_snapshot',
                  side_effect=({'credentialUsable': False}, {'credentialUsable': True}))
    @patch.object(worker_admission.stage, 'parse_passive_metrics', side_effect=({'credential_usable': 0}, {'credential_usable': 1}))
    @patch.object(worker_admission.stage, 'worker_snapshot', return_value=(('deploy', 6, [('pod', 'uid')]), {'worker': ('container', 0, 'start')}))
    def test_initial_acquisition_does_not_require_continuous_renewal(self, snapshot, parse, check, metrics, observe):
        options = dict(template={}, rollback_template={}, release={}, candidate={}, incumbent={}, helper='helper',
                       dns_nodes=('dns',), evidence={'podUID': 'uid', 'generation': 6}, usable=True,
                       clock=lambda: 1000, monotonic=lambda: 0, sleep=Mock())
        result = worker_admission.observe_worker(Mock(), **options)
        self.assertEqual(result['continuousCredentialRenewal'], 'skipped')
        self.assertFalse(result['comparisonRead'])
        self.assertFalse(result['checkpointWrite'])
        self.assertEqual(result['runtime'], {'worker': ['container', 0, 'start']})
        self.assertEqual(metrics.call_count, 2)
        self.assertEqual(snapshot.call_count, 2)
        options['sleep'].assert_called_once_with(5)
        self.assertTrue(observe.call_args.kwargs['expect_usable'])

    def test_issuer_replacement_preserves_trust_service_and_retained_binding(self):
        before = dict(deploymentUID='deployment', originalBindingUID='original', trustUID='trust',
                      serviceUID='service', previousBindingUID='original', activeBindingUID='prior',
                      bindingUIDs={'old': 'prior'}, generation=1, podUID='first')
        after = {**before, 'previousBindingUID': 'prior', 'activeBindingUID': 'new',
                 'bindingUIDs': {'old': 'prior', self.name: 'new'}, 'generation': 2, 'podUID': 'second'}
        worker_admission.verify_issuer_replacement(before, after, self.name)
        for changed in ({'trustUID': 'other'}, {'bindingUIDs': {self.name: 'new'}}, {'podUID': 'first'},
                        {'previousBindingUID': 'unknown'}, {'generation': 1}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ProvisionError, 'changed the issuer lineage'):
                worker_admission.verify_issuer_replacement(before, {**after, **changed}, self.name)
