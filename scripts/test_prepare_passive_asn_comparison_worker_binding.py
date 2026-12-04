from copy import deepcopy
import json
from unittest import TestCase

from scripts import prepare_passive_asn_comparison_issuer as backend_admission
from scripts import prepare_passive_asn_comparison_worker_binding as worker_admission
from scripts import test_prepare_passive_asn_comparison_issuer as fixtures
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
